"""superagent 测试。运行：python -m pytest tests -q"""
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService
from superagent.store import Store
from superagent import transcript as transcript_mod

FAKE_SERVER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fake_acp_server.py")


def _read_log(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out


def _wait_until(pred, timeout: float = 12.0, interval: float = 0.05, desc: str = "condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for {desc}; last={last!r}")


def _make_service(tmp_path, monkeypatch, **overrides):
    log_path = tmp_path / "acp_log.jsonl"
    monkeypatch.setenv("FAKE_ACP_LOG", str(log_path))
    acp_cli = json.dumps([sys.executable, FAKE_SERVER])
    kwargs = dict(
        data_dir=str(tmp_path / "state"),
        cwd=str(tmp_path),
        acp_cli=acp_cli,
        auto_wake=True,
        wake_debounce_sec=0.1,
        poll_interval_sec=0.05,
        approval_policy="auto",
        feishu_adapter_enabled=False,
        meegle_adapter_enabled=False,
        dispatcher_enabled=False,
    )
    kwargs.update(overrides)
    cfg = Config.from_env(**kwargs)
    svc = SuperagentService(cfg)
    svc.start()
    return svc, log_path


def _create(tmp_path, monkeypatch, **overrides):
    svc, log_path = _make_service(tmp_path, monkeypatch, **overrides)
    sup = svc.create_superagent("main")
    return svc, log_path, sup


def _write_transcript(home, conv_id: str, records: list[dict], project: str = "recovery") -> str:
    proj = os.path.join(str(home), "projects", project)
    os.makedirs(proj, exist_ok=True)
    path = os.path.join(proj, f"{conv_id}.jsonl")
    with open(path, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return path


def _append_transcript(home, conv_id: str, records: list[dict],
                       project: str = "recovery") -> str:
    proj = os.path.join(str(home), "projects", project)
    path = os.path.join(proj, f"{conv_id}.jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return path


def _write_codebuddy_db(home, rows: list[dict]) -> str:
    os.makedirs(str(home), exist_ok=True)
    path = os.path.join(str(home), "codebuddy.db")
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE IF NOT EXISTS conversations (id TEXT PRIMARY KEY, title TEXT, "
        "custom_title TEXT, workspace TEXT, created_at INTEGER, last_message_at INTEGER, "
        "status TEXT, deleted_at TEXT)")
    for row in rows:
        con.execute(
            "INSERT OR REPLACE INTO conversations VALUES (?,?,?,?,?,?,?,?)",
            (row["id"], row.get("title", ""), row.get("custom_title"),
             row.get("workspace", ""), int(row.get("created_at", 0)),
             int(row.get("last_message_at", 0)), row.get("status", ""),
             row.get("deleted_at")))
    con.commit()
    con.close()
    return path


def _seed_state(tmp_path, workers: list[dict], super_id: str = "s-test-1",
                conversation_id: str = "conv-super-test"):
    db_path = str(tmp_path / "state" / "superagent.db")
    st = Store(db_path)
    st.create_super(super_id=super_id, name="main", conversation_id=conversation_id,
                    cwd=str(tmp_path), acp_cli="buddycn", auto_wake=False)
    for spec in workers:
        data = dict(spec)
        wid = data.pop("worker_id")
        status = data.pop("status", "running")
        st.create_worker(
            worker_id=wid, super_id=super_id, title=data.pop("title", wid),
            prompt=data.pop("prompt", "task"), backend=data.pop("backend", "buddycn"),
            cwd=data.pop("cwd", str(tmp_path)),
            conversation_id=data.pop("conversation_id", None), status="queued")
        update = dict(data)
        update["status"] = status
        st.update_worker(wid, **update)
    st.close()
    return db_path


# ----------------------------------------------------------------------


def test_create_super_spawn_worker_and_wake_superagent(tmp_path, monkeypatch):
    svc, log_path, sup = _create(tmp_path, monkeypatch)
    try:
        assert sup["conversation_id"].startswith("conv-")
        assert "Superagent 已就绪" in sup.get("bootstrap_reply", "")

        worker = svc.spawn_worker(sup["super_id"], "simple task")
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed", desc="worker complete")
        w = svc.get_worker(wid)
        assert "done: simple task" in w["result"]
        assert w["conversation_id"].startswith("conv-")

        # worker 完成事件应已入队并在唤醒 superagent 时被投递
        def digest_delivered():
            logs = _read_log(str(log_path))
            return [r for r in logs if r.get("type") == "prompt"
                    and r.get("sessionId") == sup["conversation_id"]
                    and r.get("text", "").startswith("[Superagent event digest]")
                    and "done: simple task" in r.get("text", "")]

        digest_prompts = _wait_until(digest_delivered, desc="wake digest prompt to superagent")
        assert digest_prompts
        events = svc.list_events(sup["super_id"])
        assert any(e["type"] == "worker_completed" and e["worker_id"] == wid for e in events)
        _wait_until(lambda: all(e.get("delivered_at") for e in svc.list_events(sup["super_id"])),
                    desc="events delivered")
        assert svc.get_superagent(sup["super_id"])["pending_events"] == 0
    finally:
        svc.close()


def test_ask_policy_interaction_suspends_and_resolves(tmp_path, monkeypatch):
    svc, log_path = _make_service(tmp_path, monkeypatch, approval_policy="ask")
    try:
        sup = svc.create_superagent("main")
        worker = svc.spawn_worker(sup["super_id"], "NEED_APPROVAL please")
        wid = worker["worker_id"]

        def pending():
            w = svc.get_worker(wid)
            if w["status"] == "needs_attention" and w.get("pending_interactions"):
                return w
            return None

        w = _wait_until(pending, desc="worker pending approval")
        rid = w["pending_interactions"][0]["request_id"]
        events = svc.list_events(sup["super_id"])
        assert any(e["type"] == "interaction_request" and e["payload"].get("request_id") == rid
                   for e in events)

        svc.resolve_interaction(wid, rid, decision="allow")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed", desc="worker complete")
        w = svc.get_worker(wid)
        assert "approved:allow" in w["result"]
        assert w["pending_interactions"] == []
        logs = _read_log(str(log_path))
        perm = [r for r in logs if r.get("type") == "permission_result"]
        assert perm and perm[-1]["optionId"] == "allow"
    finally:
        svc.close()


def test_continue_and_stop_worker(tmp_path, monkeypatch):
    svc, log_path, sup = _create(tmp_path, monkeypatch)
    try:
        worker = svc.spawn_worker(sup["super_id"], "first task")
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed", desc="first complete")
        conv = svc.get_worker(wid)["conversation_id"]
        assert "done: first task" in svc.get_worker(wid)["result"]

        svc.continue_worker(wid, "second turn")
        _wait_until(lambda: ("done: second turn" in svc.get_worker(wid)["result"]
                             and svc.get_worker(wid)["status"] == "completed"),
                    desc="second turn complete")
        assert svc.get_worker(wid)["conversation_id"] == conv
        logs = _read_log(str(log_path))
        loads = [r for r in logs if r.get("type") == "load_session" and r.get("sessionId") == conv]
        second_prompts = [r for r in logs if r.get("type") == "prompt"
                          and r.get("sessionId") == conv and "second turn" in r.get("text", "")]
        assert loads and second_prompts

        slow = svc.spawn_worker(sup["super_id"], "slow task")
        sid2 = slow["worker_id"]
        _wait_until(lambda: svc.get_worker(sid2)["status"] == "running", desc="slow running")
        svc.stop_worker(sid2)
        _wait_until(lambda: svc.get_worker(sid2)["status"] == "stopped", desc="slow stopped")
        _wait_until(lambda: any(e["type"] == "worker_stopped" and e["worker_id"] == sid2
                                for e in svc.list_events(sup["super_id"])),
                    desc="stopped event enqueued")
    finally:
        svc.close()


def test_adopt_external_session_via_hook_and_dedupe(tmp_path, monkeypatch):
    transcript_home = tmp_path / "codebuddy"
    projects = transcript_home / "projects" / "demo"
    projects.mkdir(parents=True)
    transcript_file = projects / "ext-conv-1.jsonl"
    lines = [
        {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]},
        {"type": "message", "role": "assistant",
         "content": [{"type": "output_text", "text": "external result from transcript"}]},
    ]
    transcript_file.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in lines) + "\n",
                               encoding="utf-8")

    svc, log_path = _make_service(tmp_path, monkeypatch, transcript_home=str(transcript_home))
    try:
        sup = svc.create_superagent("main")
        w = svc.adopt_session(sup["super_id"], "ext-conv-1", title="external")
        wid = w["worker_id"]
        assert w["external"] is True and w["status"] == "idle"

        # 不带 result 的 Stop 事件：服务按需从 transcript 读取最后 assistant 文本
        res = svc.hook_event({"session_id": "ext-conv-1", "event": "Stop"})
        assert res.get("ok") and not res.get("ignored")
        got = svc.get_worker(wid)
        assert got["status"] == "completed"
        assert got["result"] == "external result from transcript"

        # 紧随其后的 SessionEnd 同结果应去重，不产生第二个事件
        res2 = svc.hook_event({"session_id": "ext-conv-1", "event": "SessionEnd",
                               "result": "external result from transcript"})
        assert res2.get("deduped") is True
        completed_events = [e for e in svc.list_events(sup["super_id"])
                            if e["type"] == "worker_completed" and e["worker_id"] == wid]
        assert len(completed_events) == 1

        # 未绑定会话的 hook 事件被忽略
        ignored = svc.hook_event({"session_id": "unknown-conv", "event": "Stop"})
        assert ignored.get("ignored") is True

        _wait_until(lambda: any(r.get("type") == "prompt"
                                and r.get("sessionId") == sup["conversation_id"]
                                and "external result from transcript" in r.get("text", "")
                                for r in _read_log(str(log_path))),
                    desc="wake digest with external result")
    finally:
        svc.close()


def test_transcript_reader(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    proj = home / "projects" / "p1"
    proj.mkdir(parents=True)
    path = proj / "abc.jsonl"
    records = [
        {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "first"}]},
        {"type": "function_call", "name": "Bash"},
        {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "final answer"}]},
    ]
    path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
    monkeypatch.setenv("SUPERAGENT_TRANSCRIPT_HOME", str(home))
    assert transcript_mod.last_assistant_text("abc") == "final answer"
    assert transcript_mod.last_assistant_text("missing") == ""


def test_http_api_and_mcp_tools(tmp_path, monkeypatch):
    svc, log_path = _make_service(tmp_path, monkeypatch)
    server = create_server(svc, "127.0.0.1", 0)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"

    def http(method, path, payload=None):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            base + path, data=data, method=method,
            headers={"Content-Type": "application/json"} if data else {})
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    try:
        assert http("GET", "/health")["service"] == "superagent"
        # 绑定已有会话作为 superagent，避免触发 bootstrap 回合
        sup_res = http("POST", "/api/superagents",
                       {"name": "http-main", "bind_conversation_id": "conv-http-super"})
        assert sup_res["ok"] and sup_res["superagent"]["conversation_id"] == "conv-http-super"
        super_id = sup_res["superagent"]["super_id"]

        workers_res = http("POST", "/api/workers", {"task": "http task"})
        wid = workers_res["worker"]["worker_id"]
        _wait_until(lambda: http("GET", f"/api/workers/{wid}")["worker"]["status"] == "completed",
                    desc="http worker complete")
        assert "done: http task" in http("GET", f"/api/workers/{wid}")["worker"]["result"]
        assert len(http("GET", "/api/workers")["workers"]) == 1
        state = http("GET", "/api/state")
        assert state["workers"] == 1 and state["superagents"][0]["super_id"] == super_id

        adopt = http("POST", "/api/sessions/adopt",
                     {"super_id": super_id, "conversation_id": "conv-hook-1", "title": "ext"})
        assert adopt["ok"]
        hook = http("POST", "/api/hooks/event",
                    {"session_id": "conv-hook-1", "event": "Stop", "result": "hooked done"})
        assert hook["ok"] and hook["worker"]["status"] == "completed"
        events = http("GET", f"/api/events?super_id={super_id}")["events"]
        assert any(e["type"] == "worker_completed" for e in events)

        # MCP 工具（直接调用 FastMCP 注册的 tool 函数）
        os.environ["SUPERAGENT_URL"] = base
        from superagent import mcp_server
        mcp_server.BASE_URL = base
        mcp_server._READY_URL = ""
        mcp_server._READY_AT = 0.0
        # FastMCP 装饰器返回原始函数或可在 _tool_manager 中取到
        lw = mcp_server.list_workers()
        parsed = json.loads(lw)
        assert parsed.get("ok") and len(parsed.get("workers", [])) >= 1
        gw = json.loads(mcp_server.get_worker(wid))
        assert gw.get("ok") and gw["worker"]["worker_id"] == wid

        # MCP promote_superagent：显式 conversation_id 绑定并返回职责说明
        promo = json.loads(mcp_server.promote_superagent("conv-mcp-promoted", "mcp-promo"))
        assert promo.get("ok") and not promo.get("already")
        assert promo["superagent"]["conversation_id"] == "conv-mcp-promoted"
        assert "[Superagent 已激活]" in promo.get("instructions", "")
        promo2 = json.loads(mcp_server.promote_superagent("conv-mcp-promoted"))
        assert promo2.get("ok") and promo2.get("already") is True
        # /api/superagents/promote 路由：重复绑定幂等
        again = http("POST", "/api/superagents/promote",
                     {"conversation_id": "conv-mcp-promoted", "name": "x"})
        assert again.get("ok") and again.get("already") is True
        # SessionEnd（切换/清空会话也会触发）不应把 idle worker 误判为已完成
        ext = http("POST", "/api/sessions/adopt",
                   {"super_id": super_id, "conversation_id": "conv-session-end"})
        assert ext["ok"]
        se = http("POST", "/api/hooks/event",
                  {"session_id": "conv-session-end", "event": "SessionEnd"})
        assert se.get("ignored") is True
        assert http("GET", "/api/workers/" + ext["worker"]["worker_id"])["worker"]["status"] == "idle"
    finally:
        try:
            server.shutdown()
            server.server_close()
        except Exception:
            pass
        svc.close()


def test_autostart_service_and_promote_self_script(tmp_path):
    import signal
    import socket
    import subprocess

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env.update({
        "SUPERAGENT_URL": url,
        "SUPERAGENT_DATA_DIR": str(tmp_path / "state"),
        "SUPERAGENT_CWD": str(tmp_path),
        "SUPERAGENT_ACP_CLI": "buddycn",
        "CODEBUDDY_SESSION_ID": "conv-self-1",
        "CODEBUDDY_PROJECT_DIR": str(tmp_path),
        "PYTHONIOENCODING": "utf-8",
    })
    paths = [ROOT] + [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
    env["PYTHONPATH"] = os.pathsep.join(paths)

    def post(path, payload=None):
        data = json.dumps(payload or {}).encode("utf-8")
        req = urllib.request.Request(url + path, data=data, method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def get(path):
        with urllib.request.urlopen(url + path, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    pid = None
    try:
        # 仅靠 promote_self.py（模拟会话 Bash 中执行），自动拉起服务并升级当前会话
        proc = subprocess.run(
            [sys.executable, os.path.join(ROOT, "promote_self.py")],
            env=env, capture_output=True, text=True, encoding="utf-8",
            errors="replace", timeout=90)
        assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
        assert "已升级当前会话" in proc.stdout
        assert "[Superagent 已激活]" in proc.stdout

        health = get("/health")
        assert health["ok"] and health["pid"]
        pid = health["pid"]
        supers = get("/api/superagents")["superagents"]
        assert len(supers) == 1
        assert supers[0]["conversation_id"] == "conv-self-1"

        # 再执行一次（读 env 同一会话）应幂等复用，不新建第二个 superagent
        proc2 = subprocess.run(
            [sys.executable, os.path.join(ROOT, "promote_self.py")],
            env=env, capture_output=True, text=True, encoding="utf-8",
            errors="replace", timeout=60)
        assert proc2.returncode == 0, proc2.stderr
        assert "已绑定过" in proc2.stdout
        assert len(get("/api/superagents")["superagents"]) == 1
    finally:
        if pid:
            try:
                os.kill(int(pid), signal.SIGTERM)
            except Exception:
                pass
            time.sleep(0.4)


def test_recent_sessions_and_detail(tmp_path, monkeypatch):
    import sqlite3
    home = tmp_path / "codebuddy"
    proj = home / "projects" / "demo"
    proj.mkdir(parents=True)
    workspace = str(tmp_path)
    other_workspace = str(tmp_path / "other")

    def write_transcript(conv_id: str, title: str, user_text: str, reply: str):
        lines = [
            {"type": "message", "role": "user", "timestamp": "1797383700000",
             "cwd": workspace,
             "content": [{"type": "input_text", "text": "<system-reminder>ctx</system-reminder>"},
                         {"type": "input_text", "text": user_text}]},
            {"type": "ai-title", "aiTitle": title},
            {"type": "message", "role": "assistant", "timestamp": "1797383800000",
             "content": [{"type": "output_text", "text": reply}]},
        ]
        (proj / f"{conv_id}.jsonl").write_text(
            "\n".join(json.dumps(x, ensure_ascii=False) for x in lines) + "\n",
            encoding="utf-8")

    write_transcript("conv-a", "会话 A", "帮我看下 A 需求", "A 已完成")
    write_transcript("conv-b", "会话 B", "帮我看下 B 需求", "B 做到一半")

    db = home / "codebuddy.db"
    con = sqlite3.connect(str(db))
    con.execute(
        "CREATE TABLE conversations (id TEXT PRIMARY KEY, title TEXT, custom_title TEXT, "
        "workspace TEXT, created_at INTEGER, last_message_at INTEGER, status TEXT, deleted_at TEXT)")
    con.executemany(
        "INSERT INTO conversations VALUES (?,?,?,?,?,?,?,?)",
        [("conv-a", "会话 A", None, workspace, 1797383700000, 1797383800000, "Completed", None),
         ("conv-b", "会话 B（最近）", None, workspace, 1797383600000, 1797383900000, "Completed", None),
         ("conv-other", "别的项目", None, other_workspace, 1797383630000, 1797383910000, "Completed", None),
         ("conv-deleted", "已删除", None, workspace, 1797383630000, 1797383990000, "Completed", "x")])
    con.commit()
    con.close()

    svc, log_path = _make_service(tmp_path, monkeypatch, transcript_home=str(home))
    server = None
    try:
        sup = svc.create_superagent("main")
        # 默认只看当前工作区，按最近活动倒序，过滤已删除
        recent = svc.list_recent_sessions()
        ids = [s["conversation_id"] for s in recent]
        assert ids == ["conv-b", "conv-a"]
        first = recent[0]
        assert first["title"] == "会话 B（最近）"
        assert first["first_user_message"] == "帮我看下 B 需求"
        assert first["last_assistant_message"] == "B 做到一半"
        assert first["last_message_role"] == "assistant"
        assert first["managed_as"] == ""

        # 跨工作区 + 接管后标注 managed_as/managed_id
        adopted = svc.adopt_session(sup["super_id"], "conv-other", title="别的")
        all_recent = svc.list_recent_sessions(include_all_workspaces=True)
        assert [s["conversation_id"] for s in all_recent] == ["conv-other", "conv-b", "conv-a"]
        managed = [s for s in all_recent if s["conversation_id"] == "conv-other"][0]
        assert managed["managed_as"] == "worker" and managed["managed_id"] == adopted["worker_id"]

        detail = svc.get_session_detail("conv-a")
        assert detail["first_user_message"] == "帮我看下 A 需求"
        assert detail["last_assistant_message"] == "A 已完成"
        assert detail["has_transcript"] is True and detail["transcript_path"]
        assert "managed_as" in detail
        try:
            svc.get_session_detail("missing-conv")
            raise AssertionError("expected NotFound")
        except Exception as e:
            assert "session not found" in str(e)

        server = create_server(svc, "127.0.0.1", 0)
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{port}"

        def get(path):
            with urllib.request.urlopen(base + path, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))

        res = get("/api/sessions/recent?limit=5")
        assert res["ok"] and [s["conversation_id"] for s in res["sessions"]] == ["conv-b", "conv-a"]
        res_all = get("/api/sessions/recent?all_workspaces=1&limit=10")
        assert [s["conversation_id"] for s in res_all["sessions"]] == ["conv-other", "conv-b", "conv-a"]
        detail_http = get("/api/sessions/conv-b")
        assert detail_http["ok"] and detail_http["session"]["title"] == "会话 B（最近）"

        os.environ["SUPERAGENT_URL"] = base
        from superagent import mcp_server
        mcp_server.BASE_URL = base
        mcp_server._READY_URL = ""
        mcp_server._READY_AT = 0.0
        parsed = json.loads(mcp_server.list_recent_sessions(limit=3))
        assert parsed.get("ok") and parsed["sessions"][0]["conversation_id"] == "conv-b"
        det = json.loads(mcp_server.get_session_detail("conv-a"))
        assert det.get("ok") and det["session"]["last_assistant_message"] == "A 已完成"
    finally:
        try:
            if server is not None:
                server.shutdown()
                server.server_close()
        except Exception:
            pass
        svc.close()


def test_unbind_worker_and_superagent(tmp_path, monkeypatch):
    svc, log_path = _make_service(tmp_path, monkeypatch)
    try:
        sup = svc.create_superagent("main")
        sid = sup["super_id"]
        w = svc.adopt_session(sid, "ext-1", title="ext1")
        wid = w["worker_id"]
        svc.hook_event({"session_id": "ext-1", "event": "Stop", "result": "done1"})
        assert svc.get_worker(wid)["status"] == "completed"
        assert svc.list_events(sid)

        out = svc.unbind_worker(wid)
        assert out.get("ok") and out.get("unbound") is True
        assert svc.list_workers() == []
        assert svc.list_events(sid) == []
        # 解绑后该会话的 hook 事件被忽略，且不再出现在绑定列表
        ignored = svc.hook_event({"session_id": "ext-1", "event": "Stop", "result": "late"})
        assert ignored.get("ignored") is True

        w2 = svc.adopt_session(sid, "ext-2", title="ext2")
        assert w2["worker_id"]
        # 支持用 conversation_id 解绑 superagent，并连带释放 workers
        out2 = svc.unbind_superagent(sup["conversation_id"])
        assert out2.get("ok") and out2.get("unbound_workers") == 1
        assert svc.list_superagents() == []
        assert svc.list_workers() == []
        assert svc.list_events() == []
    finally:
        svc.close()


def test_cli_help_and_parser():
    from superagent.cli import build_parser
    p = build_parser()
    args = p.parse_args(["serve", "--port", "9999", "--no-auto-wake"])
    assert args.command == "serve" and args.port == 9999 and args.no_auto_wake is True
    args2 = p.parse_args(["spawn", "do something", "--model", "m1"])
    assert args2.command == "spawn" and args2.task == "do something"


def test_spawn_worker_uses_requested_cwd(tmp_path, monkeypatch):
    svc, log_path, sup = _create(tmp_path, monkeypatch, auto_wake=False)
    try:
        requested = tmp_path / "requested" / "sub"
        requested.mkdir(parents=True)
        worker = svc.spawn_worker(sup["super_id"], "cwd check", cwd=str(requested))
        wid = worker["worker_id"]
        assert os.path.normcase(worker["cwd"]) == os.path.normcase(str(requested))
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed", desc="worker complete")
        conv = svc.get_worker(wid)["conversation_id"]
        assert conv

        logs = _read_log(str(log_path))
        starts = [r for r in logs if r.get("type") == "process_start"]
        assert any(os.path.normcase(r["cwd"]) == os.path.normcase(str(requested))
                   for r in starts)
        news = [r for r in logs if r.get("type") == "new_session"]
        assert news and os.path.normcase(news[-1]["cwd"]) == os.path.normcase(str(requested))
        assert os.path.normcase(news[-1]["process_cwd"]) == os.path.normcase(str(requested))

        svc.continue_worker(wid, "second turn")
        _wait_until(lambda: ("done: second turn" in svc.get_worker(wid)["result"]
                             and svc.get_worker(wid)["status"] == "completed"),
                    desc="continue complete")
        logs = _read_log(str(log_path))
        loads = [r for r in logs if r.get("type") == "load_session"
                 and r.get("sessionId") == conv]
        assert loads and os.path.normcase(loads[-1]["cwd"]) == os.path.normcase(str(requested))
        assert os.path.normcase(loads[-1]["process_cwd"]) == os.path.normcase(str(requested))
    finally:
        svc.close()


def test_buddycn_acp_command_passes_workspace_dir(tmp_path, monkeypatch):
    from superagent import acp_runner, bridge

    root = tmp_path / "CodeBuddy CN"
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True)
    cmd = bin_dir / "buddycn.cmd"
    cmd.write_text("@echo off\n", encoding="utf-8")
    exe = root / "CodeBuddy CN.exe"
    cli_js = root / "resources" / "app" / "out" / "cli.js"
    cli_js.parent.mkdir(parents=True)
    exe.write_text("", encoding="utf-8")
    cli_js.write_text("", encoding="utf-8")

    work_dir = tmp_path / "project"
    work_dir.mkdir()
    registered_raw = "g:\\project" if os.name == "nt" else str(work_dir)

    monkeypatch.delenv("SUPERAGENT_ACP_CMD", raising=False)
    monkeypatch.setattr(acp_runner.shutil, "which",
                        lambda name: str(cmd) if name == "buddycn"
                        else ("node" if name == "node" else None))
    monkeypatch.setattr(bridge, "_registry_endpoints",
                        lambda cwd=None: [{"cwd": registered_raw}])

    argv, env = acp_runner.resolve_acp_command("buddycn", cwd=str(work_dir))
    assert argv == [str(exe), str(cli_js), "--acp", registered_raw]
    assert env == {"ELECTRON_RUN_AS_NODE": "1"}

    # 没有注册端点时回退为传入目录本身（Windows 盘符对齐小写）
    monkeypatch.setattr(bridge, "_registry_endpoints", lambda cwd=None: [])
    argv2, _ = acp_runner.resolve_acp_command("buddycn", cwd=str(work_dir))
    expected = str(work_dir)
    if os.name == "nt" and len(expected) >= 2 and expected[1] == ":" and expected[0].isupper():
        expected = expected[0].lower() + expected[1:]
    assert argv2[-1] == expected

    # 多 token 自定义命令（测试/外部 CLI）不追加目录参数
    custom = json.dumps([sys.executable, FAKE_SERVER])
    argv3, env3 = acp_runner.resolve_acp_command(custom, cwd=str(work_dir))
    assert str(work_dir) not in argv3 and env3 == {}


# ----------------------------------------------------------------------
# daemon 重启后遗留 worker 恢复
# ----------------------------------------------------------------------


def test_recovery_completed_worker_from_session_and_transcript(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-done"
    now_ms = int(time.time() * 1000)
    _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": now_ms - 5000,
         "content": [{"type": "input_text", "text": "do the task"}]},
        {"type": "message", "role": "assistant", "timestamp": now_ms,
         "content": [{"type": "output_text", "text": "recovered final answer"}]},
        {"type": "acp-terminal-state", "timestamp": now_ms + 10, "stopReason": "end_turn"},
    ])
    _write_codebuddy_db(home, [{
        "id": conv, "title": "T", "workspace": str(tmp_path),
        "created_at": now_ms - 5000, "last_message_at": now_ms + 10, "status": "Completed",
    }])
    _seed_state(tmp_path, [{"worker_id": "w-rec1", "conversation_id": conv, "status": "running"}])

    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home))
    try:
        w = svc.get_worker("w-rec1")
        assert w["status"] == "completed"
        assert "recovered final answer" in w["result"]
        assert w["completed_at"]
        events = [e for e in svc.list_events("s-test-1")
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-rec1"]
        assert len(events) == 1
        assert "recovered final answer" in events[0]["payload"]["result_excerpt"]
        # 再次 reconcile 不重复写状态/事件
        summary = svc.recover_orphaned_workers()
        assert summary["recovered"] == []
        assert len([e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-rec1"]) == 1
    finally:
        svc.close()

    # 新服务实例再次启动也不重复补发
    svc2, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                            transcript_home=str(home))
    try:
        assert len([e for e in svc2.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-rec1"]) == 1
    finally:
        svc2.close()


def test_recovery_transcript_only_completed(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-transcript"
    _write_transcript(home, conv, [
        {"type": "message", "role": "user",
         "content": [{"type": "input_text", "text": "hi"}]},
        {"type": "message", "role": "assistant",
         "content": [{"type": "output_text", "text": "transcript only result"}]},
    ])
    _seed_state(tmp_path, [{"worker_id": "w-rec2", "conversation_id": conv, "status": "running"}])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home))
    try:
        w = svc.get_worker("w-rec2")
        assert w["status"] == "completed"
        assert w["result"] == "transcript only result"
        events = [e for e in svc.list_events("s-test-1")
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-rec2"]
        assert len(events) == 1
    finally:
        svc.close()


def test_recovery_waits_for_running_session_then_completes_once(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-live"
    now_ms = int(time.time() * 1000)
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": now_ms - 1000, "last_message_at": now_ms, "status": "Pending",
    }])
    _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": now_ms - 1000,
         "content": [{"type": "input_text", "text": "work"}]},
        {"type": "reasoning", "timestamp": now_ms, "content": "thinking"},
        {"type": "function_call", "timestamp": now_ms + 10, "name": "Bash"},
    ])
    _seed_state(tmp_path, [{"worker_id": "w-live", "conversation_id": conv, "status": "running"}])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        w = svc.get_worker("w-live")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-live"]

        later_ms = int(time.time() * 1000) + 2000
        _append_transcript(home, conv, [
            {"type": "message", "role": "assistant", "timestamp": later_ms,
             "content": [{"type": "output_text", "text": "late final result"}]},
            {"type": "acp-terminal-state", "timestamp": later_ms + 10, "stopReason": "end_turn"},
        ])
        _write_codebuddy_db(home, [{
            "id": conv, "workspace": str(tmp_path),
            "created_at": now_ms - 1000, "last_message_at": later_ms + 10,
            "status": "Completed",
        }])
        _wait_until(lambda: svc.get_worker("w-live")["status"] == "completed",
                    desc="recovered running worker complete")
        w = svc.get_worker("w-live")
        assert "late final result" in w["result"]
        assert w["phase"] == "done"
        time.sleep(0.2)
        events = [e for e in svc.list_events("s-test-1")
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-live"]
        assert len(events) == 1
    finally:
        svc.close()


def test_recovery_does_not_reuse_old_completion_for_new_turn(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-stale"
    old_sec = time.time() - 3600
    old_ms = int(old_sec * 1000)
    path = _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": old_ms - 1000,
         "content": [{"type": "input_text", "text": "old turn"}]},
        {"type": "message", "role": "assistant", "timestamp": old_ms,
         "content": [{"type": "output_text", "text": "old answer"}]},
        {"type": "acp-terminal-state", "timestamp": old_ms + 10, "stopReason": "end_turn"},
    ])
    os.utime(path, (old_sec, old_sec))
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": old_ms - 1000, "last_message_at": old_ms + 10, "status": "Completed",
    }])
    _seed_state(tmp_path, [{"worker_id": "w-stale", "conversation_id": conv, "status": "running"}])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        w = svc.get_worker("w-stale")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-stale"]

        new_ms = int(time.time() * 1000) + 100
        _append_transcript(home, conv, [
            {"type": "message", "role": "assistant", "timestamp": new_ms,
             "content": [{"type": "output_text", "text": "new answer"}]},
            {"type": "acp-terminal-state", "timestamp": new_ms + 10, "stopReason": "end_turn"},
        ])
        _write_codebuddy_db(home, [{
            "id": conv, "workspace": str(tmp_path),
            "created_at": old_ms - 1000, "last_message_at": new_ms + 10, "status": "Completed",
        }])
        _wait_until(lambda: svc.get_worker("w-stale")["status"] == "completed",
                    desc="stale worker complete with new turn")
        assert "new answer" in svc.get_worker("w-stale")["result"]
        assert len([e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-stale"]) == 1
    finally:
        svc.close()


def test_recovery_failed_missing_and_no_result_boundaries(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv_fail = "conv-rec-fail"
    conv_empty = "conv-rec-empty"
    now_ms = int(time.time() * 1000)
    _write_codebuddy_db(home, [
        {"id": conv_fail, "workspace": str(tmp_path), "created_at": now_ms - 1000,
         "last_message_at": now_ms, "status": "Failed"},
        {"id": conv_empty, "workspace": str(tmp_path), "created_at": now_ms - 1000,
         "last_message_at": now_ms, "status": "Completed"},
    ])
    _write_transcript(home, conv_fail, [
        {"type": "message", "role": "user", "timestamp": now_ms - 1000,
         "content": [{"type": "input_text", "text": "x"}]},
        {"type": "message", "role": "assistant", "timestamp": now_ms,
         "content": [{"type": "output_text", "text": "partial"}]},
    ])
    _seed_state(tmp_path, [
        {"worker_id": "w-fail", "conversation_id": conv_fail, "status": "running"},
        {"worker_id": "w-missing", "conversation_id": "conv-rec-missing", "status": "running"},
        {"worker_id": "w-noconv", "conversation_id": None, "status": "starting"},
        {"worker_id": "w-empty", "conversation_id": conv_empty, "status": "running"},
    ])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home))
    try:
        wf = svc.get_worker("w-fail")
        assert wf["status"] == "failed" and "Failed" in wf["error"]
        wm = svc.get_worker("w-missing")
        assert wm["status"] == "failed" and "not found" in wm["error"]
        wn = svc.get_worker("w-noconv")
        assert wn["status"] == "failed" and "session id" in wn["error"]
        we = svc.get_worker("w-empty")
        assert we["status"] == "completed" and we["result"] == "" and we["completed_at"]

        events = svc.list_events("s-test-1")
        for wid in ("w-fail", "w-missing", "w-noconv"):
            assert len([e for e in events
                        if e["type"] == "worker_failed" and e["worker_id"] == wid]) == 1
        assert len([e for e in events
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-empty"]) == 1
    finally:
        svc.close()


def test_recovery_event_dedupe_and_terminal_event_repair(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-dedup"
    now_ms = int(time.time() * 1000)
    _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": now_ms - 1000,
         "content": [{"type": "input_text", "text": "hi"}]},
        {"type": "message", "role": "assistant", "timestamp": now_ms,
         "content": [{"type": "output_text", "text": "dedup result"}]},
        {"type": "acp-terminal-state", "timestamp": now_ms + 10, "stopReason": "end_turn"},
    ])
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": now_ms - 1000, "last_message_at": now_ms + 10, "status": "Completed",
    }])
    db_path = str(tmp_path / "state" / "superagent.db")
    st = Store(db_path)
    st.create_super(super_id="s-test-1", name="main",
                    conversation_id="conv-super-test", cwd=str(tmp_path),
                    acp_cli="buddycn", auto_wake=False)
    st.create_worker(worker_id="w-dedup", super_id="s-test-1", title="dedup",
                     prompt="task", backend="buddycn", cwd=str(tmp_path),
                     conversation_id=conv, status="queued")
    st.update_worker("w-dedup", status="running")
    st.add_event("s-test-1", "w-dedup", "worker_completed", "already emitted",
                 {"worker_id": "w-dedup", "status": "completed"})
    st.create_worker(worker_id="w-repair", super_id="s-test-1", title="repair",
                     prompt="task", backend="buddycn", cwd=str(tmp_path),
                     status="queued")
    st.update_worker("w-repair", status="completed", result="already done",
                     completed_at=datetime.now().isoformat())
    st.close()

    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home))
    try:
        assert svc.get_worker("w-dedup")["status"] == "completed"
        assert svc.get_worker("w-dedup")["result"] == "dedup result"
        dedup_events = [e for e in svc.list_events("s-test-1")
                        if e["worker_id"] == "w-dedup" and e["type"] == "worker_completed"]
        assert len(dedup_events) == 1
        assert dedup_events[0]["summary"] == "already emitted"

        repair_events = [e for e in svc.list_events("s-test-1")
                         if e["worker_id"] == "w-repair" and e["type"] == "worker_completed"]
        assert len(repair_events) == 1
        assert repair_events[0]["payload"]["result_excerpt"] == "already done"
    finally:
        svc.close()


def test_recovery_stale_pending_tool_call_finalizes_completed(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-stale-call"
    old_sec = time.time() - 3600
    old_ms = int(old_sec * 1000)
    path = _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": old_ms - 1000,
         "content": [{"type": "input_text", "text": "run pipeline"}]},
        {"type": "message", "role": "assistant", "timestamp": old_ms,
         "content": [{"type": "output_text", "text": "pipeline finished"}]},
        {"type": "function_call", "timestamp": old_ms + 10, "name": "Agent",
         "callId": "call-stale-1", "arguments": "{}"},
    ])
    os.utime(path, (old_sec, old_sec))
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": old_ms - 1000, "last_message_at": old_ms + 10, "status": "Completed",
    }])
    _seed_state(tmp_path, [{"worker_id": "w-stale-call", "conversation_id": conv,
                            "status": "running",
                            "turn_started_at": datetime.fromtimestamp(old_sec).isoformat()}])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home))
    try:
        w = svc.get_worker("w-stale-call")
        assert w["status"] == "completed"
        assert w["result"] == "pipeline finished"
        assert w["completed_at"]
        events = [e for e in svc.list_events("s-test-1")
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-stale-call"]
        assert len(events) == 1
    finally:
        svc.close()


def test_recovery_fresh_pending_tool_call_waits(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-fresh-call"
    now_ms = int(time.time() * 1000)
    _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": now_ms - 1000,
         "content": [{"type": "input_text", "text": "run pipeline"}]},
        {"type": "message", "role": "assistant", "timestamp": now_ms,
         "content": [{"type": "output_text", "text": "still working"}]},
        {"type": "function_call", "timestamp": now_ms + 10, "name": "Agent",
         "callId": "call-fresh-1", "arguments": "{}"},
    ])
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": now_ms - 1000, "last_message_at": now_ms + 10, "status": "Completed",
    }])
    _seed_state(tmp_path, [{"worker_id": "w-fresh-call", "conversation_id": conv,
                            "status": "running"}])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        w = svc.get_worker("w-fresh-call")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-fresh-call"]
    finally:
        svc.close()


def test_recovery_stale_session_status_midturn_tool_result_waits(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-midturn"
    now_ms = int(time.time() * 1000)
    turn_ms = now_ms - 60000
    prev_ms = turn_ms - 30000
    _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": prev_ms - 1000,
         "content": [{"type": "input_text", "text": "old turn"}]},
        {"type": "message", "role": "assistant", "timestamp": prev_ms,
         "content": [{"type": "output_text", "text": "early progress"}]},
        {"type": "acp-terminal-state", "timestamp": prev_ms + 10, "stopReason": "end_turn"},
        {"type": "function_call_result", "timestamp": now_ms,
         "callId": "call-1", "output": {"type": "text", "text": "subagent result"}},
    ])
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": prev_ms - 1000, "last_message_at": now_ms, "status": "Completed",
    }])
    _seed_state(tmp_path, [{
        "worker_id": "w-midturn", "conversation_id": conv, "status": "running",
        "turn_started_at": datetime.fromtimestamp(turn_ms / 1000).isoformat(),
    }])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        w = svc.get_worker("w-midturn")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-midturn"]

        final_ms = now_ms + 2000
        _append_transcript(home, conv, [
            {"type": "message", "role": "assistant", "timestamp": final_ms,
             "content": [{"type": "output_text", "text": "final answer after rerun"}]},
            {"type": "acp-terminal-state", "timestamp": final_ms + 10,
             "stopReason": "end_turn"},
        ])
        _write_codebuddy_db(home, [{
            "id": conv, "workspace": str(tmp_path),
            "created_at": prev_ms - 1000, "last_message_at": final_ms + 10,
            "status": "Completed",
        }])
        _wait_until(lambda: svc.get_worker("w-midturn")["status"] == "completed",
                    desc="mid-turn worker completes after terminal state")
        w = svc.get_worker("w-midturn")
        assert w["result"] == "final answer after rerun"
        time.sleep(0.2)
        events = [e for e in svc.list_events("s-test-1")
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-midturn"]
        assert len(events) == 1
        assert "final answer after rerun" in events[0]["payload"]["result_excerpt"]
    finally:
        svc.close()


def test_recovery_old_terminal_with_long_pending_task_waits(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-long-pending"
    now_ms = int(time.time() * 1000)
    turn_ms = now_ms - 600000
    prev_ms = turn_ms - 3600000
    path = _write_transcript(home, conv, [
        {"type": "message", "role": "user", "timestamp": prev_ms - 1000,
         "content": [{"type": "input_text", "text": "old"}]},
        {"type": "message", "role": "assistant", "timestamp": prev_ms,
         "content": [{"type": "output_text", "text": "old answer"}]},
        {"type": "acp-terminal-state", "timestamp": prev_ms + 10, "stopReason": "end_turn"},
        {"type": "message", "role": "assistant", "timestamp": turn_ms,
         "content": [{"type": "output_text", "text": "progress before long task"}]},
        {"type": "function_call", "timestamp": turn_ms + 1000, "name": "Agent",
         "callId": "call-long-1", "arguments": "{}"},
    ])
    os.utime(path, ((turn_ms + 1000) / 1000, (turn_ms + 1000) / 1000))
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": prev_ms - 1000, "last_message_at": turn_ms + 1000,
        "status": "Completed",
    }])
    _seed_state(tmp_path, [{
        "worker_id": "w-long-pending", "conversation_id": conv, "status": "running",
        "turn_started_at": datetime.fromtimestamp(turn_ms / 1000).isoformat(),
    }])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        time.sleep(0.3)
        w = svc.get_worker("w-long-pending")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-long-pending"]
    finally:
        svc.close()


def test_recovery_finds_terminal_state_beyond_tail_window(tmp_path, monkeypatch):
    home = tmp_path / "cb"
    conv = "conv-rec-big-tail"
    now_ms = int(time.time() * 1000)
    turn_ms = now_ms - 600000
    prev_ms = turn_ms - 3600000
    path = _write_transcript(home, conv, [
        {"type": "message", "role": "assistant", "timestamp": prev_ms,
         "content": [{"type": "output_text", "text": "old answer"}]},
        {"type": "acp-terminal-state", "timestamp": prev_ms + 10, "stopReason": "end_turn"},
        {"type": "function_call_result", "timestamp": turn_ms - 1000,
         "callId": "call-big", "output": {"type": "text", "text": "x" * 1200000}},
        {"type": "message", "role": "assistant", "timestamp": turn_ms,
         "content": [{"type": "output_text", "text": "progress before long task"}]},
        {"type": "function_call", "timestamp": turn_ms + 1000, "name": "Agent",
         "callId": "call-long-2", "arguments": "{}"},
    ])
    os.utime(path, ((turn_ms + 1000) / 1000, (turn_ms + 1000) / 1000))
    _write_codebuddy_db(home, [{
        "id": conv, "workspace": str(tmp_path),
        "created_at": prev_ms - 1000, "last_message_at": turn_ms + 1000,
        "status": "Completed",
    }])
    _seed_state(tmp_path, [{
        "worker_id": "w-big-tail", "conversation_id": conv, "status": "running",
        "turn_started_at": datetime.fromtimestamp(turn_ms / 1000).isoformat(),
    }])
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False,
                           transcript_home=str(home), recovery_poll_interval_sec=0.05)
    try:
        time.sleep(0.3)
        w = svc.get_worker("w-big-tail")
        assert w["status"] == "running"
        assert w["phase"] == "recovering"
        assert not [e for e in svc.list_events("s-test-1")
                    if e["type"] == "worker_completed" and e["worker_id"] == "w-big-tail"]
    finally:
        svc.close()


def test_turn_and_approval_have_no_default_timeout(tmp_path, monkeypatch):
    from superagent.acp_runner import run_turn as run_turn_direct
    from superagent.acp_client import AcpClient

    for name in ("SUPERAGENT_TURN_TIMEOUT_SEC", "SUPERAGENT_APPROVAL_TIMEOUT_SEC",
                 "SUPERAGENT_RECOVERY_TIMEOUT_SEC"):
        monkeypatch.delenv(name, raising=False)
    cfg = Config.from_env()
    assert cfg.turn_timeout_sec == 0.0
    assert cfg.approval_timeout_sec == 0.0
    assert cfg.recovery_timeout_sec == 0.0
    svc, _ = _make_service(tmp_path, monkeypatch, auto_wake=False)
    try:
        assert svc._turn_timeout() is None
        svc.cfg.turn_timeout_sec = 30.0
        assert svc._turn_timeout() == 30.0
    finally:
        svc.close()

    # run_turn 默认没有超时：慢响应会一直等到结果返回
    argv = [sys.executable, FAKE_SERVER]
    res = run_turn_direct(prompt="DELAYED task", conversation_id=None, cwd=str(tmp_path),
                          acp_cli=json.dumps(argv), timeout=None)
    assert res["stop_reason"] == "end_turn"
    assert "delayed working" in res["result"]

    # AcpClient.request(timeout=None) 同样无超时
    client = AcpClient(argv, cwd=str(tmp_path))
    try:
        init = client.request("initialize", {"protocolVersion": 1, "clientCapabilities": {}},
                              timeout=None)
        assert init and init.get("protocolVersion") == 1
    finally:
        client.close()


def test_continue_worker_rejects_while_stopping_turn_tracked(tmp_path, monkeypatch):
    from superagent.acp_runner import AcpTurn

    svc, _, sup = _create(tmp_path, monkeypatch)
    try:
        worker = svc.spawn_worker(sup["super_id"], "first task")
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed", desc="first complete")
        stale = AcpTurn()
        stale.cancel()
        with svc._lock:
            svc._turns[wid] = stale
        try:
            svc.continue_worker(wid, "second turn")
            raise AssertionError("expected busy error")
        except Exception as e:
            assert "busy" in str(e)
    finally:
        svc.close()


def test_service_shutdown_keeps_inflight_worker_running_for_recovery(tmp_path, monkeypatch):
    svc, _, sup = _create(tmp_path, monkeypatch)
    try:
        worker = svc.spawn_worker(sup["super_id"], "slow task")
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "running", desc="slow running")
        svc.stop()
        saved = svc.store.get_worker(wid)
        assert saved["status"] == "running"
        assert saved["completed_at"] is None
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["worker_id"] == wid and e["type"] in ("worker_stopped", "worker_failed")]
        assert not events
    finally:
        svc.close()


def test_ticket_lifecycle_with_workers_and_external_refs(tmp_path, monkeypatch):
    svc, _, sup = _create(tmp_path, monkeypatch)
    try:
        ref = {"type": "meegle_story", "id": "7212973023",
               "url": "https://project.feishu.cn/dragon_heir/story/detail/7212973023",
               "relation": "source"}
        ticket = svc.create_ticket(
            sup["super_id"], title="实现 Story 7212973023 服务端活动", kind="requirement",
            summary="按需求完成服务端活动实现并通过验收",
            external_refs=[ref], deliverables=[{"type": "text", "text": "初版说明"}])
        tid = ticket["ticket_id"]
        assert ticket["status"] == "open"
        assert ticket["kind"] == "requirement"
        assert ticket["external_refs"] == [ref]
        assert ticket["deliverables"][0]["text"] == "初版说明"
        assert ticket["history"][0]["kind"] == "created"

        # 绑定已有工单派发 worker
        w = svc.spawn_worker(sup["super_id"], "DELAYED work", title="实现活动",
                             ticket_id=tid)
        wid = w["worker_id"]
        assert w["ticket_id"] == tid
        t = svc.get_ticket(tid)
        assert t["status"] == "working"
        assert t["active_worker_id"] == wid
        assert t["waiting_on"] == "worker"
        assert [x["worker_id"] for x in t["workers"]] == [wid]

        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="ticket worker complete")
        t = svc.get_ticket(tid)
        assert t["status"] == "ready"
        assert t["active_worker_id"] == ""
        assert t["waiting_on"] == "human"
        assert any(d.get("type") == "worker_result" and d.get("worker_id") == wid
                   for d in t["deliverables"])

        # 同一工单继续一轮：重新进入 working，完成后回到 ready
        svc.continue_worker(wid, "DELAYED second turn")
        t = svc.get_ticket(tid)
        assert t["status"] == "working" and t["active_worker_id"] == wid
        _wait_until(lambda: ("done" in (svc.get_worker(wid)["result"] or "").lower()
                             or "delayed working" in (svc.get_worker(wid)["result"] or ""))
                    and svc.get_worker(wid)["status"] == "completed",
                    desc="second ticket turn complete")
        t = svc.get_ticket(tid)
        assert t["status"] == "ready"
        assert len([d for d in t["deliverables"] if d.get("type") == "worker_result"]) >= 1
        assert any(h["kind"] == "worker_started" for h in t["history"])
        assert any(h["kind"] == "worker_finished" for h in t["history"])

        # 无外部需求单的“任意事”也能自动建工单（0 个 external_refs）
        w2 = svc.spawn_worker(sup["super_id"], "simple task", title="排查一个问题",
                              kind="research")
        assert w2["ticket_id"]
        _wait_until(lambda: svc.get_worker(w2["worker_id"])["status"] == "completed",
                    desc="auto ticket worker complete")
        t2 = svc.get_ticket(w2["ticket_id"])
        assert t2["kind"] == "research"
        assert t2["external_refs"] == []
        assert t2["status"] == "ready"
        assert t2["title"] == "排查一个问题"

        # 失败 worker -> 工单 failed + 待人处理
        w3 = svc.spawn_worker(sup["super_id"], "FAIL_PROMPT task", title="会失败的事")
        _wait_until(lambda: svc.get_worker(w3["worker_id"])["status"] == "failed",
                    desc="failing worker failed")
        t3 = svc.get_ticket(w3["ticket_id"])
        assert t3["status"] == "failed"
        assert t3["waiting_on"] == "human"
        assert t3["open_question"]

        # 手工等待人回答、备注、关闭、重开
        t4 = svc.update_ticket(t3["ticket_id"], status="waiting_human",
                               open_question="请确认用哪个配置项", waiting_on="human",
                               note="等待策划回复")
        assert t4["status"] == "waiting_human"
        assert t4["open_question"] == "请确认用哪个配置项"
        assert any(h["kind"] == "note" and "等待策划回复" in h["content"]
                   for h in t4["history"])
        t5 = svc.close_ticket(t3["ticket_id"], status="done", note="已解决")
        assert t5["status"] == "done" and t5["closed_at"]
        t6 = svc.update_ticket(t3["ticket_id"], status="working", note="重新打开")
        assert t6["status"] == "working" and t6["closed_at"] is None

        # 校验：非法状态、非法 external_refs 被拒绝
        try:
            svc.update_ticket(tid, status="bad_status")
            raise AssertionError("expected invalid status error")
        except Exception as e:
            assert "invalid ticket status" in str(e)
        try:
            svc.update_ticket(tid, external_refs=[{}])
            raise AssertionError("expected invalid ref error")
        except Exception as e:
            assert "external_ref" in str(e)

        listed = svc.list_tickets(sup["super_id"])
        assert {x["ticket_id"] for x in listed} >= {tid, t2["ticket_id"], t3["ticket_id"]}
        assert svc.list_tickets(sup["super_id"], status="working")
    finally:
        svc.close()


def test_ticket_http_api_and_spawn_with_ticket(tmp_path, monkeypatch):
    svc, _, sup = _create(tmp_path, monkeypatch)
    server = create_server(svc, "127.0.0.1", 0)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{port}"

    def call(method, path, payload=None):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return json.loads(e.read().decode("utf-8"))

    try:
        created = call("POST", "/api/tickets", {
            "super_id": sup["super_id"], "title": "修复登录报错", "kind": "bug",
            "summary": "登录接口 500", "source": "chat", "requester": "tester",
            "external_refs": [{"type": "meegle_bug", "id": "9001"}]})
        assert created["ok"]
        tid = created["ticket"]["ticket_id"]
        assert created["ticket"]["external_refs"][0]["id"] == "9001"

        spawned = call("POST", "/api/workers", {
            "super_id": sup["super_id"], "task": "simple task", "ticket_id": tid})
        assert spawned["ok"] and spawned["worker"]["ticket_id"] == tid
        _wait_until(lambda: call("GET", f"/api/workers/{spawned['worker']['worker_id']}")
                    ["worker"]["status"] == "completed", desc="http ticket worker done")
        fetched = call("GET", f"/api/tickets/{tid}")
        assert fetched["ok"] and fetched["ticket"]["status"] == "ready"
        assert fetched["ticket"]["workers"][0]["worker_id"] == spawned["worker"]["worker_id"]

        updated = call("POST", f"/api/tickets/{tid}/update", {
            "status": "waiting_human", "open_question": "确认口径？",
            "waiting_on": "human", "note": "等回复"})
        assert updated["ok"] and updated["ticket"]["status"] == "waiting_human"
        closed = call("POST", f"/api/tickets/{tid}/close", {"status": "done", "note": "ok"})
        assert closed["ok"] and closed["ticket"]["status"] == "done"
        listed = call("GET", f"/api/tickets?super_id={sup['super_id']}&status=done")
        assert any(x["ticket_id"] == tid for x in listed["tickets"])
    finally:
        try:
            server.shutdown()
            server.server_close()
        except Exception:
            pass
        svc.close()


def test_threads_multi_thread_ticket_and_message_routing(tmp_path, monkeypatch):
    svc, _, sup = _create(tmp_path, monkeypatch)
    try:
        th1 = svc.register_thread(
            sup["super_id"], "feishu", "chat1:topic1", title="活动讨论",
            channel_ref={"chat_id": "chat1", "thread_root": "topic1"})
        th1_again = svc.register_thread(sup["super_id"], "feishu", "chat1:topic1")
        assert th1_again["thread_id"] == th1["thread_id"]
        assert th1["channel_ref"]["chat_id"] == "chat1"

        # 一张工单挂一个外部单据，但可以关联 N 个话题
        ref = {"type": "meegle_story", "id": "7212973023", "relation": "source"}
        ticket = svc.create_ticket(
            sup["super_id"], title="实现 7212973023", kind="requirement",
            source="feishu", requester="alice", external_refs=[ref],
            thread_id=th1["thread_id"])
        tid = ticket["ticket_id"]
        assert ticket["origin_thread_id"] == th1["thread_id"]
        assert [t["thread_id"] for t in ticket["threads"]] == [th1["thread_id"]]
        th2 = svc.register_thread(sup["super_id"], "feishu", "chat2:topic2")
        svc.subscribe_thread(th2["thread_id"], tid, mode="active")
        t = svc.get_ticket(tid)
        assert {x["thread_id"] for x in t["threads"]} == {th1["thread_id"], th2["thread_id"]}

        found = svc.find_tickets_by_external_ref(
            "meegle_story", "7212973023", sup["super_id"])
        assert [x["ticket_id"] for x in found] == [tid]

        # 单工单话题：消息直接路由到该工单并追加 input
        r1 = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="参数改成 30",
            sender="alice", external_msg_id="om_1")
        assert r1["disposition"] == "routed" and r1["target_ticket_id"] == tid
        assert len(svc.get_ticket(tid)["inputs"]) == 1
        # 幂等：同一消息重复投递不重复追加
        dup = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="参数改成 30",
            sender="alice", external_msg_id="om_1")
        assert dup["duplicate"] is True and len(svc.get_ticket(tid)["inputs"]) == 1
        # 第二个话题同样路由到同一工单
        r2 = svc.ingest_thread_message(
            sup["super_id"], thread_id=th2["thread_id"], text="另一个群补充说明",
            sender="bob", external_msg_id="om_2")
        assert r2["disposition"] == "routed" and r2["target_ticket_id"] == tid
        assert len(svc.get_ticket(tid)["inputs"]) == 2

        # 消息中明确带工单号：新话题自动订阅
        r3 = svc.ingest_thread_message(
            sup["super_id"], source="feishu", external_id="chat3:topic3",
            text=f"看下 {tid} 的进度", sender="carol", external_msg_id="om_3")
        assert r3["disposition"] == "routed" and r3["target_ticket_id"] == tid
        th3 = svc.get_thread(r3["thread_id"])
        assert any(x["ticket_id"] == tid for x in th3["tickets"])

        # 已关闭工单被话题消息重新打开；waiting_human 被回答后恢复
        svc.close_ticket(tid, status="done", note="关闭")
        reopened = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="还有个问题",
            sender="alice", external_msg_id="om_4")
        assert reopened["disposition"] == "routed" and reopened["reopened"] is True
        assert svc.get_ticket(tid)["status"] == "open"
        svc.update_ticket(tid, status="waiting_human", open_question="确认口径？")
        resumed = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="口径选 A",
            sender="alice", external_msg_id="om_5")
        assert resumed["resumed"] is True
        t = svc.get_ticket(tid)
        assert t["status"] == "open" and t["open_question"] == ""

        # 同一话题多张活跃工单：返回 needs_routing，等研判后再路由/新建
        other = svc.create_ticket(
            sup["super_id"], title="修登录 bug", kind="bug", source="feishu",
            thread_id=th1["thread_id"])
        oid = other["ticket_id"]
        amb = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="这个怎么样了",
            sender="alice", external_msg_id="om_6")
        assert amb["disposition"] == "needs_routing"
        assert {c["ticket_id"] for c in amb["candidates"]} >= {tid, oid}
        routed = svc.route_thread_message(
            th1["thread_id"], "om_6", ticket_id=tid)
        assert routed["disposition"] == "routed" and routed["target_ticket_id"] == tid
        assert routed["message"]["disposition"] == "routed"

        # 研判后新建工单并订阅当前话题
        amb2 = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="顺便加个日志",
            sender="alice", external_msg_id="om_7")
        assert amb2["disposition"] == "needs_routing"
        created_route = svc.route_thread_message(
            th1["thread_id"], "om_7",
            new_ticket={"title": "补充日志埋点", "kind": "task", "source": "feishu"})
        assert created_route["disposition"] == "routed"
        new_tid = created_route["target_ticket_id"]
        new_ticket = svc.get_ticket(new_tid)
        assert new_ticket["origin_thread_id"] == th1["thread_id"]
        assert any(x["thread_id"] == th1["thread_id"] for x in new_ticket["threads"])
        assert new_ticket["inputs"][-1]["text"] == "顺便加个日志"

        # context 订阅不自动驱动工单
        th_ctx = svc.register_thread(sup["super_id"], "feishu", "chat9:topic9")
        svc.subscribe_thread(th_ctx["thread_id"], tid, mode="context")
        ctx_msg = svc.ingest_thread_message(
            sup["super_id"], thread_id=th_ctx["thread_id"], text="旁观一句",
            sender="dave", external_msg_id="om_8")
        assert ctx_msg["disposition"] == "needs_routing"

        # 我自发的任务：无外部单据、无外部话题也能建单并派 worker
        manual = svc.create_ticket(
            sup["super_id"], title="我自己想做的事", kind="research",
            source="manual", requester="me", summary="无单据无话题")
        assert manual["external_refs"] == []
        assert manual["origin_thread_id"] == "" and manual["threads"] == []
        proactive = svc.create_ticket(
            sup["super_id"], title="每日巡检", kind="ops",
            source="proactive", requester="rule:daily-check")
        assert proactive["external_refs"] == []
        w = svc.spawn_worker(sup["super_id"], "simple task", title="聊天里派的事",
                             kind="task", source="manual", thread_id=th1["thread_id"])
        assert w["ticket_id"]
        wt = svc.get_ticket(w["ticket_id"])
        assert wt["origin_thread_id"] == th1["thread_id"]
        assert wt["source"] == "manual"

        threads = svc.list_threads(sup["super_id"])
        assert {x["thread_id"] for x in threads} >= {th1["thread_id"], th2["thread_id"]}
    finally:
        svc.close()


def test_ticket_inputs_added_and_consumed_by_continue(tmp_path, monkeypatch):
    svc, log_path, sup = _create(tmp_path, monkeypatch)
    try:
        ticket = svc.create_ticket(
            sup["super_id"], title="通用自发任务", kind="task",
            source="manual", requester="me")
        tid = ticket["ticket_id"]
        w = svc.spawn_worker(sup["super_id"], "simple task", ticket_id=tid)
        wid = w["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="initial ticket worker complete")

        # 建单后随时追加信息（不依赖外部单据/话题）
        added = svc.add_ticket_input(tid, "补充：注意边界条件", sender="me")
        assert added["ok"] and added["input"]["status"] == "pending"
        assert any(h["kind"] == "input_added" for h in svc.get_ticket(tid)["history"])

        # prompt 留空，仅消费 pending inputs 继续同一 worker
        svc.continue_worker(wid, "")
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "补充：注意边界条件" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="input delivered to worker prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="continue with input complete")
        t = svc.get_ticket(tid)
        assert any(i["text"] == "补充：注意边界条件" and i["status"] == "delivered"
                   for i in t["inputs"])

        # 话题消息进入 inputs，continue_ticket 自动选该工单最近的 worker
        th = svc.register_thread(sup["super_id"], "feishu", "chat:topic-input")
        svc.subscribe_thread(th["thread_id"], tid)
        svc.ingest_thread_message(
            sup["super_id"], thread_id=th["thread_id"], text="话题补充：加日志",
            sender="alice", external_msg_id="om_ticket_input_1")
        svc.continue_ticket(tid)
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "话题补充：加日志" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="thread input delivered to worker prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="continue from thread input complete")

        # 显式 prompt + pending input 一起投递
        svc.add_ticket_input(tid, "另一条补充", sender="me")
        svc.continue_worker(wid, "主指令")
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "主指令" in (r.get("text") or "")
            and "另一条补充" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="prompt and input delivered together")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="continue with prompt+input complete")

        # 无 prompt 且无 pending input 时拒绝
        try:
            svc.continue_worker(wid, "")
            raise AssertionError("expected prompt required error")
        except Exception as e:
            assert "prompt is required" in str(e)

        # 建单后还可追加备注/外部引用/产出
        t = svc.update_ticket(
            tid, note="追加备注",
            external_refs=[{"type": "doc", "url": "https://example.com/doc"}],
            add_deliverable={"type": "link", "url": "https://example.com/out"})
        assert any(h["kind"] == "note" and "追加备注" in h["content"] for h in t["history"])
        assert any(r.get("url") == "https://example.com/doc" for r in t["external_refs"])
        assert any(d.get("url") == "https://example.com/out" for d in t["deliverables"])
    finally:
        svc.close()


def test_store_migrates_legacy_workers_and_tickets_schema(tmp_path):
    db_path = tmp_path / "legacy" / "superagent.db"
    os.makedirs(str(db_path.parent), exist_ok=True)
    con = sqlite3.connect(str(db_path))
    con.executescript("""
        CREATE TABLE workers (
            worker_id TEXT PRIMARY KEY, super_id TEXT NOT NULL, conversation_id TEXT,
            title TEXT NOT NULL DEFAULT '', prompt TEXT NOT NULL DEFAULT '',
            backend TEXT NOT NULL DEFAULT '', cwd TEXT NOT NULL DEFAULT '',
            model TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'queued',
            result TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
            external INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL, completed_at TEXT);
        CREATE TABLE tickets (
            ticket_id TEXT PRIMARY KEY, super_id TEXT NOT NULL,
            title TEXT NOT NULL DEFAULT '', kind TEXT NOT NULL DEFAULT 'task',
            status TEXT NOT NULL DEFAULT 'open', priority INTEGER NOT NULL DEFAULT 0,
            summary TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT 'superagent',
            requester TEXT NOT NULL DEFAULT '', cwd TEXT NOT NULL DEFAULT '',
            external_refs TEXT NOT NULL DEFAULT '[]', deliverables TEXT NOT NULL DEFAULT '[]',
            open_question TEXT NOT NULL DEFAULT '', waiting_on TEXT NOT NULL DEFAULT '',
            active_worker_id TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL, closed_at TEXT);
    """)
    con.commit()
    con.close()

    st = Store(str(db_path))
    try:
        worker_cols = {r[1] for r in st._conn.execute("PRAGMA table_info(workers)").fetchall()}
        ticket_cols = {r[1] for r in st._conn.execute("PRAGMA table_info(tickets)").fetchall()}
        assert "ticket_id" in worker_cols
        assert "origin_thread_id" in ticket_cols
        st.create_super(super_id="s-1", name="m", conversation_id="c-1",
                        cwd=str(tmp_path), acp_cli="x")
        t = st.create_ticket(ticket_id="t-1", super_id="s-1", title="T", kind="task",
                             summary="", source="manual", requester="me", cwd=str(tmp_path))
        assert t["origin_thread_id"] == ""
        w = st.create_worker(worker_id="w-1", super_id="s-1", title="W", prompt="p",
                             backend="x", cwd=str(tmp_path), ticket_id="t-1")
        assert w["ticket_id"] == "t-1"
    finally:
        st.close()


def test_dispatcher_auto_dispatch_confirm_policy_and_followup(tmp_path, monkeypatch):
    svc, log_path, sup = _create(tmp_path, monkeypatch, dispatcher_enabled=False)
    try:
        ticket = svc.create_ticket(
            sup["super_id"], title="实现活动接口", kind="requirement",
            summary="实现活动接口并产出报告",
            workflow="sgr-lite-adversarial-pipeline",
            instructions="按流水线完成实现、门禁与报告",
            dispatch_policy="auto",
            external_refs=[{"type": "meegle_story", "id": "7001"}])
        tid = ticket["ticket_id"]
        assert ticket["workflow"] == "sgr-lite-adversarial-pipeline"
        assert ticket["dispatch_policy"] == "auto"
        stats = svc._dispatcher_once(force=True)
        assert len(stats["dispatched"]) == 1
        assert stats["dispatched"][0]["ticket_id"] == tid
        wid = stats["dispatched"][0]["worker_id"]
        _wait_until(lambda: any(
            r.get("type") == "prompt"
            and "sgr-lite-adversarial-pipeline" in (r.get("text") or "")
            and "按流水线完成实现、门禁与报告" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="dispatch prompt has workflow/instructions")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="auto dispatched worker complete")
        t = svc.get_ticket(tid)
        assert t["status"] == "ready" and t["dispatch_attempts"] == 1
        # 无新输入时不会重复派发
        stats2 = svc._dispatcher_once(force=True)
        assert stats2["dispatched"] == []
        # 追加输入后自动续跑同一个 worker，且把 inputs 注入 prompt
        svc.add_ticket_input(tid, "把参数改成 30", sender="me")
        stats3 = svc._dispatcher_once(force=True)
        assert len(stats3["dispatched"]) == 1
        assert stats3["dispatched"][0]["worker_id"] == wid
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "把参数改成 30" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="followup input delivered")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="auto followup complete")
        t = svc.get_ticket(tid)
        assert t["dispatch_attempts"] == 2
        assert any(h["kind"] == "dispatched" for h in t["history"])

        # confirm 策略：先置 waiting_human 发事件，确认后（改 auto/status open）才派发
        c = svc.create_ticket(sup["super_id"], title="需要确认的任务", kind="research",
                              workflow="research", dispatch_policy="confirm")
        cid = c["ticket_id"]
        s = svc._dispatcher_once(force=True)
        assert cid in s["waiting_confirmation"]
        c = svc.get_ticket(cid)
        assert c["status"] == "waiting_human" and "确认执行工单" in c["open_question"]
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_attention" and e["payload"].get("ticket_id") == cid]
        assert len(events) == 1
        svc._dispatcher_once(force=True)
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_attention" and e["payload"].get("ticket_id") == cid]
        assert len(events) == 1
        assert not svc.store.list_ticket_workers(cid)
        svc.update_ticket(cid, status="open", dispatch_policy="auto")
        s2 = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == cid for x in s2["dispatched"])
        wcid = svc.store.list_ticket_workers(cid)[0]["worker_id"]
        _wait_until(lambda: svc.get_worker(wcid)["status"] == "completed",
                    desc="confirmed ticket worker complete")

        # manual 策略不会自动派发
        m = svc.create_ticket(sup["super_id"], title="手动任务", kind="research",
                              dispatch_policy="manual")
        svc._dispatcher_once(force=True)
        assert not svc.store.list_ticket_workers(m["ticket_id"])
        assert svc.get_ticket(m["ticket_id"])["status"] == "open"

        try:
            svc.create_ticket(sup["super_id"], title="bad", dispatch_policy="whatever")
            raise AssertionError("expected invalid dispatch_policy")
        except Exception as e:
            assert "invalid dispatch_policy" in str(e)
    finally:
        svc.close()


def test_feishu_larkbridge_adapter_polls_all_chats_and_routes(tmp_path, monkeypatch):
    fake_cli = tmp_path / "fake_larkbridge.py"
    fixture = tmp_path / "feishu_bridge_fixture.json"
    fake_cli.write_text(
        "import json, os, sys\n"
        "d = json.load(open(os.environ['FAKE_FEISHU_FIXTURE'], encoding='utf-8'))\n"
        "a = sys.argv[1:]\n"
        "if a[:1] == ['status']:\n"
        "    print(json.dumps({'ok': True, 'consentRequired': False,\n"
        "        'consent': {'accepted': True}, 'logged_in': True, 'selfId': 'ou_self'}))\n"
        "    sys.exit(0)\n"
        "if a[:1] == ['events']:\n"
        "    items = d.get('items', [])\n"
        "    print(json.dumps({'items': items, 'nextSince': d.get('nextSince', 2000),\n"
        "        'hasMore': False}))\n"
        "    sys.exit(0)\n"
        "print(json.dumps({'error': 'unsupported ' + ' '.join(a)})); sys.exit(1)\n",
        encoding="utf-8")
    monkeypatch.setenv("FAKE_FEISHU_FIXTURE", str(fixture))
    monkeypatch.setenv("MSYS_NO_PATHCONV", "1")
    cli = json.dumps([sys.executable, str(fake_cli)])
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        feishu_adapter_ignore_self=True, adapter_aggregate_window_sec=0)

    def msg(mid, chat_id, chat_name, from_id, from_name, content, thread_id=None,
            chat_type=2, is_at_me=False, reply_to_id=None, texts=None):
        return {"messageId": mid, "chatId": chat_id, "chatName": chat_name,
                "chatType": chat_type, "fromId": from_id, "fromName": from_name,
                "text": content, "textFull": content, "kind": "text",
                "threadId": thread_id, "replyToId": reply_to_id,
                "isAtMe": is_at_me, "texts": texts, "deleted": False}

    try:
        fixture.write_text(json.dumps({"nextSince": 2000, "items": [
            msg("m1", "c1", "研发群", "u_alice", "alice", "第一条需求消息", is_at_me=True),
            msg("m_self", "c1", "研发群", "ou_self", "me", "我自己发的"),
            msg("m_bot", "c1", "研发群", "u_bot", "SGRA_Bot", "机器人消息"),
            msg("m_wh", "c1", "研发群", "u_wh", "WorkHub", "Agent 任务完成卡片"),
            msg("m2", "c2", "私聊", "u_bob", "bob", "私聊内容", thread_id="t9",
                chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["mode"] == "larkbridge", r1
        assert r1["messages"] == 2 and r1["needs_routing"] == 2, r1
        assert not r1["errors"]
        threads = {t["external_id"]: t for t in svc.list_threads(sup["super_id"])}
        assert set(threads) == {"c1:m1", "c2:t9"}
        th1 = threads["c1:m1"]
        assert th1["source"] == "feishu"
        th1_full = svc.get_thread(th1["thread_id"])
        assert th1_full["messages"][0]["sender"] == "alice"
        assert th1_full["messages"][0]["text"] == "第一条需求消息"
        events = [e for e in svc.list_events(sup["super_id"]) if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["count"] == 2
        assert set(payload["thread_ids"]) == {th1["thread_id"],
                                              threads["c2:t9"]["thread_id"]}
        assert {m["external_msg_id"] for m in payload["messages"]} == {"m1", "m2"}
        assert "第一条需求消息" in payload["text"] and "私聊内容" in payload["text"]
        assert "m1" in payload["details"] and "m2" in payload["details"]

        ticket = svc.create_ticket(
            sup["super_id"], title="实现需求", kind="requirement",
            workflow="dev-workflow", instructions="完成需求并自测",
            dispatch_policy="auto", thread_id=th1["thread_id"])
        tid = ticket["ticket_id"]
        svc.subscribe_thread(threads["c2:t9"]["thread_id"], tid, mode="active")
        fixture.write_text(json.dumps({"nextSince": 2010, "items": [
            msg("m1", "c1", "研发群", "u_alice", "alice", "第一条需求消息", is_at_me=True),
            msg("m3", "c1", "研发群", "u_alice", "alice", "补充说明A",
                reply_to_id="m1"),
            msg("m2", "c2", "私聊", "u_bob", "bob", "私聊内容", thread_id="t9",
                chat_type=1),
            msg("m4", "c2", "私聊", "u_bob", "bob", "补充说明B", thread_id="t9",
                chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["routed"] == 2 and r2["duplicates"] == 2, r2
        t = svc.get_ticket(tid)
        assert len([i for i in t["inputs"] if i["status"] == "pending"]) == 2
        stats = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == tid for x in stats["dispatched"])
        wid = svc.store.list_ticket_workers(tid)[0]["worker_id"]
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "补充说明A" in (r.get("text") or "")
            and "补充说明B" in (r.get("text") or "")
            and "dev-workflow" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="feishu inputs in dispatch prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="feishu dispatched worker complete")
    finally:
        svc.close()


def test_superagent_uses_agent_md_and_selects_agent_config(tmp_path, monkeypatch):
    md_dir = tmp_path / ".codebuddy" / "agents"
    md_dir.mkdir(parents=True)
    (md_dir / "superagent.md").write_text(
        "---\nname: superagent\ndescription: test agent\n---\n"
        "CUSTOM_SUPERAGENT_MD_RULES\n\n"
        "遇到 routing_request 时先加载 `{router_skill}` 技能。\n",
        encoding="utf-8")
    svc, log_path = _make_service(tmp_path, monkeypatch, auto_wake=False)
    try:
        sup = svc.create_superagent("main")
        assert sup["bootstrap_reply"] == "Superagent 已就绪"
        records = _read_log(str(log_path))
        assert any(r.get("type") == "set_config" and r.get("configId") == "agent"
                   and r.get("value") == "superagent" for r in records)
        prompts = [r.get("text") or "" for r in records if r.get("type") == "prompt"]
        assert any("CUSTOM_SUPERAGENT_MD_RULES" in t and "`superagent-router`" in t
                   and "{router_skill}" not in t for t in prompts)
    finally:
        svc.close()


def test_promote_existing_conversation_injects_superagent_rules_once(tmp_path, monkeypatch):
    svc, log_path = _make_service(
        tmp_path, monkeypatch, auto_wake=True, wake_debounce_sec=0.05,
        poll_interval_sec=0.05)
    try:
        sup = svc.promote_superagent("conv-existing", name="promoted")
        assert not sup.get("prompt_injected_at")
        svc._emit_ticket_event(
            sup["super_id"], "ticket_attention", "first-event",
            {"details": "first-event-details"})
        _wait_until(lambda: any(
            r.get("type") == "prompt" and r.get("sessionId") == "conv-existing"
            and "Superagent 会话规则" in (r.get("text") or "")
            and "first-event-details" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="rules injected in first wake")
        _wait_until(lambda: svc.store.get_super(sup["super_id"]).get("prompt_injected_at"),
                    desc="prompt_injected_at persisted")
        row = svc.store.get_super(sup["super_id"])
        assert row.get("prompt_injected_at")
        svc._emit_ticket_event(
            sup["super_id"], "ticket_attention", "second-event",
            {"details": "second-event-details"})
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "second-event-details" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="second wake delivered")
        prompts = [r.get("text", "") for r in _read_log(str(log_path))
                   if r.get("type") == "prompt" and r.get("sessionId") == "conv-existing"]
        assert sum(1 for t in prompts if "Superagent 会话规则" in t) == 1
    finally:
        svc.close()


def test_meegle_adapter_baseline_change_and_existing_ticket(tmp_path, monkeypatch):
    fake_cli = tmp_path / "fake_meegle.py"
    fixture = tmp_path / "meegle_fixture.json"
    fake_cli.write_text(
        "import json, os, sys\n"
        "d = json.load(open(os.environ['FAKE_MEEGLE_FIXTURE'], encoding='utf-8'))\n"
        "a = sys.argv[1:]\n"
        "if a[:2] == ['mywork', 'todo']:\n"
        "    page = a[a.index('--page-num') + 1] if '--page-num' in a else '1'\n"
        "    items = d.get('pages', {}).get(page, [])\n"
        "    print(json.dumps({'list': items, 'total': len(items)}, ensure_ascii=False)); sys.exit(0)\n"
        "print(json.dumps({'error': 'unsupported ' + ' '.join(a)})); sys.exit(1)\n",
        encoding="utf-8")
    monkeypatch.setenv("FAKE_MEEGLE_FIXTURE", str(fixture))
    cli = json.dumps([sys.executable, str(fake_cli)])
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False,
        meegle_adapter_cli=cli, meegle_adapter_enabled=False,
        meegle_adapter_notify_existing=False)
    try:
        def item(node_name, node_state):
            return {
                "project_key": "p1", "project_name": "Dragon",
                "node_info": {"node_name": node_name, "node_state_key": node_state},
                "work_item_info": {"work_item_id": 1001, "work_item_name": "商队活动",
                                   "work_item_type_key": "story"},
            }
        fixture.write_text(json.dumps({"pages": {"1": [item("服务器开发", "n1")]}},
                                      ensure_ascii=False), encoding="utf-8")
        # 第一次只建立基线，不把存量待办全部当新事件
        r1 = svc.poll_meegle_once()
        assert r1["baselined"] == 1 and r1["events"] == 0, r1
        assert not [e for e in svc.list_events(sup["super_id"]) if e["type"] == "routing_request"]

        # 节点变化 -> 产生待研判事件（带 external_refs 供 Superagent 建单）
        fixture.write_text(json.dumps({"pages": {"1": [item("测试中", "n2")]}},
                                      ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_meegle_once()
        assert r2["events"] == 1 and r2["needs_routing"] == 1, r2
        events = [e for e in svc.list_events(sup["super_id"]) if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["external_refs"][0]["type"] == "meegle_workitem"
        assert payload["external_refs"][0]["id"] == "1001"
        assert "商队活动" in payload["text"] and "测试中" in payload["text"]

        # 同样的节点状态不重复产生事件
        r2b = svc.poll_meegle_once()
        assert r2b["events"] == 0

        # Superagent 按 event 建单并路由该消息
        ticket = svc.create_ticket(
            sup["super_id"], title="实现商队活动", kind="requirement",
            external_refs=payload["external_refs"], workflow="sgr-lite",
            instructions="按流水线实现并测试", dispatch_policy="auto")
        tid = ticket["ticket_id"]
        routed = svc.route_thread_message(
            payload["thread_id"], payload["external_msg_id"], ticket_id=tid)
        assert routed["disposition"] == "routed" and routed["target_ticket_id"] == tid
        t = svc.get_ticket(tid)
        assert any(x["thread_id"] == payload["thread_id"] for x in t["threads"])
        assert any("商队活动" in (i["text"] or "") and "测试中" in (i["text"] or "")
                   for i in t["inputs"])

        # 后续节点变化通过 external_ref 找到已有工单，直接 routed 成追加输入
        fixture.write_text(json.dumps({"pages": {"1": [item("merge回trunk", "n3")]}},
                                      ensure_ascii=False), encoding="utf-8")
        r3 = svc.poll_meegle_once()
        assert r3["events"] == 1 and r3["routed"] == 1 and r3["needs_routing"] == 0, r3
        t = svc.get_ticket(tid)
        assert any("merge回trunk" in (i["text"] or "") for i in t["inputs"])
        # dispatcher 自动派发，prompt 带 workflow/instructions 与所有 pending inputs
        stats = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == tid for x in stats["dispatched"])
        wid = svc.store.list_ticket_workers(tid)[0]["worker_id"]
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "sgr-lite" in (r.get("text") or "")
            and "按流水线实现并测试" in (r.get("text") or "")
            and "merge回trunk" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="meegle dispatch prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="meegle dispatched worker complete")
    finally:
        svc.close()


def test_agent_routing_flow_candidates_and_route_thread_message(tmp_path, monkeypatch):
    changes_dir = tmp_path / "openspec" / "changes"
    (changes_dir / "my-caravan-feature").mkdir(parents=True)
    (changes_dir / "my-caravan-feature" / "proposal.md").write_text(
        "# 商队贸易活动改造\n商队贸易活动：估价、买前鉴定、好友回收。\n", encoding="utf-8")
    (changes_dir / "daily-reward").mkdir(parents=True)
    (changes_dir / "daily-reward" / "proposal.md").write_text(
        "# 每日在线奖励\n每日在线时长奖励，跨天重置。\n", encoding="utf-8")
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False,
        changes_dir=str(changes_dir))
    try:
        # 无活跃工单 -> needs_routing + 事件唤醒 Router Agent（不自动建单）
        r1 = svc.handle_source_message(
            sup["super_id"], source="feishu", external_id="oc_auto_a",
            title="研发群", text="商队贸易活动需要改一下", sender="alice",
            external_msg_id="om_auto_1")
        assert r1["disposition"] == "needs_routing", r1
        assert not svc.list_tickets(sup["super_id"])
        events = [e for e in svc.list_events(sup["super_id"]) if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["thread_id"] == r1["thread_id"]
        assert payload["external_msg_id"] == "om_auto_1"
        digest = svc._build_digest(sup, events)
        assert "superagent-router" in digest and "sgr-review" in digest

        # Router Agent 通过工具查看候选（由 agent 判断，不是机械自动决策）
        changes = svc.list_openspec_changes()
        assert {c["name"] for c in changes} == {"my-caravan-feature", "daily-reward"}
        assert changes[0]["title"]
        cands = svc.search_openspec_changes("商队贸易活动需要改一下")
        assert cands and cands[0]["name"] == "my-caravan-feature"
        assert cands[0]["score"] > 0
        assert svc.search_openspec_changes("今天天气不错") == [] or \
            svc.search_openspec_changes("今天天气不错")[0]["score"] < 3

        # Agent 判断命中变更 -> route new_ticket workflow=sgr-review auto -> Dispatcher 派发
        change_path = str(changes_dir / "my-caravan-feature")
        routed = svc.route_thread_message(
            r1["thread_id"], "om_auto_1",
            new_ticket={
                "title": "[sgr-review] my-caravan-feature", "kind": "review",
                "summary": "商队贸易活动需要改一下",
                "workflow": "sgr-review",
                "instructions": "使用 sgr-review 技能对 openspec 变更 `my-caravan-feature` 进行评审/纠正。\n"
                                f"变更目录: {change_path}\n话题消息: 商队贸易活动需要改一下",
                "dispatch_policy": "auto",
                "external_refs": [{"type": "openspec_change", "id": "my-caravan-feature",
                                   "path": change_path}],
                "source": "feishu", "requester": "alice"})
        assert routed["disposition"] == "routed", routed
        tid = routed["target_ticket_id"]
        t = svc.get_ticket(tid)
        assert t["workflow"] == "sgr-review" and t["dispatch_policy"] == "auto"
        assert t["kind"] == "review"
        assert any(x.get("type") == "openspec_change"
                   and x.get("id") == "my-caravan-feature" for x in t["external_refs"])
        assert any("商队贸易活动需要改一下" in (i["text"] or "") for i in t["inputs"])
        stats = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == tid for x in stats["dispatched"])
        wid = svc.store.list_ticket_workers(tid)[0]["worker_id"]
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "sgr-review" in (r.get("text") or "")
            and "my-caravan-feature" in (r.get("text") or "")
            and "商队贸易活动需要改一下" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="sgr-review dispatch prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="sgr-review worker complete")

        # 无对应变更 -> Agent 建 confirm 人工确认工单；Dispatcher 转 waiting_human + 事件
        r2 = svc.handle_source_message(
            sup["super_id"], source="feishu", external_id="oc_auto_b",
            title="闲聊群", text="今天天气不错，随便聊聊", sender="bob",
            external_msg_id="om_auto_2")
        assert r2["disposition"] == "needs_routing", r2
        routed2 = svc.route_thread_message(
            r2["thread_id"], "om_auto_2",
            new_ticket={
                "title": "[待确认] 今天天气不错", "kind": "task",
                "summary": "今天天气不错，随便聊聊",
                "workflow": "sgr-review",
                "instructions": "未匹配到已有 openspec 变更，请人工确认目标变更后再执行。\n话题消息: 今天天气不错，随便聊聊",
                "dispatch_policy": "confirm",
                "source": "feishu", "requester": "bob"})
        assert routed2["disposition"] == "routed", routed2
        cid = routed2["target_ticket_id"]
        ct = svc.get_ticket(cid)
        assert ct["dispatch_policy"] == "confirm" and ct["workflow"] == "sgr-review"
        assert not svc.store.list_ticket_workers(cid)
        stats2 = svc._dispatcher_once(force=True)
        assert cid in stats2["waiting_confirmation"]
        ct = svc.get_ticket(cid)
        assert ct["status"] == "waiting_human" and "确认执行工单" in ct["open_question"]
        assert [e for e in svc.list_events(sup["super_id"])
                if e["type"] == "ticket_attention" and e["payload"].get("ticket_id") == cid]

        # 后续话题再讨论同一变更：Agent 按 external_ref 找到已有工单并追加输入
        r3 = svc.handle_source_message(
            sup["super_id"], source="feishu", external_id="oc_auto_c",
            title="研发群2", text="请再评审该变更的估价逻辑", sender="carol",
            external_msg_id="om_auto_3")
        assert r3["disposition"] == "needs_routing", r3
        existing = svc.find_tickets_by_external_ref(
            "openspec_change", "my-caravan-feature", sup["super_id"], include_closed=False)
        assert [x["ticket_id"] for x in existing] == [tid]
        routed3 = svc.route_thread_message(r3["thread_id"], "om_auto_3", ticket_id=tid)
        assert routed3["disposition"] == "routed" and routed3["target_ticket_id"] == tid
        t = svc.get_ticket(tid)
        assert any("请再评审该变更的估价逻辑" in (i["text"] or "") for i in t["inputs"])
        assert any(th["external_id"] == "oc_auto_c" for th in t["threads"])
    finally:
        svc.close()


def test_configured_data_dir_prefers_env_and_mcp_config(tmp_path, monkeypatch):
    from superagent import autostart

    monkeypatch.delenv("SUPERAGENT_DATA_DIR", raising=False)
    monkeypatch.setenv("SUPERAGENT_CWD", str(tmp_path / "cwd"))
    mcp_path = tmp_path / "mcp.json"
    mcp_path.write_text(json.dumps({
        "mcpServers": {"superagent": {"env": {"SUPERAGENT_DATA_DIR": str(tmp_path / "mcp-data")}}}
    }), encoding="utf-8")
    monkeypatch.setenv("SUPERAGENT_MCP_CONFIG", str(mcp_path))
    assert os.path.normcase(autostart.configured_data_dir(str(tmp_path / "cwd"))) == \
        os.path.normcase(os.path.abspath(str(tmp_path / "mcp-data")))

    monkeypatch.setenv("SUPERAGENT_DATA_DIR", str(tmp_path / "env-data"))
    assert os.path.normcase(autostart.configured_data_dir(str(tmp_path / "cwd"))) == \
        os.path.normcase(os.path.abspath(str(tmp_path / "env-data")))

    ok = autostart._check_health_data_dir(
        {"ok": True, "data_dir": str(tmp_path / "mcp-data")},
        str(tmp_path / "mcp-data"), "http://127.0.0.1:8765")
    assert ok["ok"] is True
    bad = autostart._check_health_data_dir(
        {"ok": True, "data_dir": str(tmp_path / "mcp-data")},
        str(tmp_path / "env-data"), "http://127.0.0.1:8765")
    assert bad["ok"] is False and "another data_dir" in bad["error"]


def test_adapter_poll_and_urgent_config_defaults(monkeypatch):
    keys = (
        "SUPERAGENT_FEISHU_POLL_INTERVAL_SEC",
        "SUPERAGENT_MEEGLE_POLL_INTERVAL_SEC",
        "SUPERAGENT_ADAPTER_AGGREGATE_WINDOW_SEC",
        "SUPERAGENT_ADAPTER_URGENT_SENDERS",
        "SUPERAGENT_ADAPTER_URGENT_CHATS",
        "SUPERAGENT_ADAPTER_URGENT_KEYWORDS",
    )
    for key in keys:
        monkeypatch.delenv(key, raising=False)
    defaults = Config()
    assert defaults.feishu_adapter_poll_interval_sec == 60.0
    assert defaults.meegle_adapter_poll_interval_sec == 300.0
    assert defaults.adapter_aggregate_window_sec == 300.0
    assert defaults.urgent_senders == ""
    assert defaults.urgent_chat_patterns == ""
    assert defaults.urgent_text_patterns == "P0-,【紧急】,【P0】,紧急求助,线上故障"
    cfg = Config.from_env()
    assert cfg.feishu_adapter_poll_interval_sec == 60.0
    assert cfg.meegle_adapter_poll_interval_sec == 300.0
    assert cfg.adapter_aggregate_window_sec == 300.0
    assert cfg.urgent_senders == ""
    assert cfg.urgent_chat_patterns == ""
    assert cfg.urgent_text_patterns == "P0-,【紧急】,【P0】,紧急求助,线上故障"
    monkeypatch.setenv("SUPERAGENT_FEISHU_POLL_INTERVAL_SEC", "12")
    monkeypatch.setenv("SUPERAGENT_MEEGLE_POLL_INTERVAL_SEC", "34")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_AGGREGATE_WINDOW_SEC", "120")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_SENDERS", "Ops,Arks平台")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_CHATS", "告警群,值班")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_KEYWORDS", "P2-,紧急")
    cfg2 = Config.from_env()
    assert cfg2.feishu_adapter_poll_interval_sec == 12.0
    assert cfg2.meegle_adapter_poll_interval_sec == 34.0
    assert cfg2.adapter_aggregate_window_sec == 120.0
    assert cfg2.urgent_senders == "Ops,Arks平台"
    assert cfg2.urgent_chat_patterns == "告警群,值班"
    assert cfg2.urgent_text_patterns == "P2-,紧急"


def test_feishu_poll_aggregates_messages_and_keeps_per_message_routing(tmp_path, monkeypatch):
    fake_cli = tmp_path / "fake_larkbridge_agg.py"
    fixture = tmp_path / "feishu_agg_fixture.json"
    fake_cli.write_text(
        "import json, os, sys\n"
        "d = json.load(open(os.environ['FAKE_FEISHU_AGG_FIXTURE'], encoding='utf-8'))\n"
        "a = sys.argv[1:]\n"
        "if a[:1] == ['status']:\n"
        "    print(json.dumps({'ok': True, 'consentRequired': False,\n"
        "        'consent': {'accepted': True}, 'logged_in': True, 'selfId': 'ou_self'}))\n"
        "    sys.exit(0)\n"
        "if a[:1] == ['events']:\n"
        "    print(json.dumps({'items': d.get('items', []), 'nextSince': d.get('nextSince', 3000),\n"
        "        'hasMore': False}))\n"
        "    sys.exit(0)\n"
        "print(json.dumps({'error': 'unsupported ' + ' '.join(a)})); sys.exit(1)\n",
        encoding="utf-8")
    monkeypatch.setenv("FAKE_FEISHU_AGG_FIXTURE", str(fixture))
    monkeypatch.setenv("MSYS_NO_PATHCONV", "1")
    cli = json.dumps([sys.executable, str(fake_cli)])
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=0)

    def msg(mid, chat_id, chat_name, from_id, from_name, content, thread_id=None,
            chat_type=2, is_at_me=False, reply_to_id=None):
        return {"messageId": mid, "chatId": chat_id, "chatName": chat_name,
                "chatType": chat_type, "fromId": from_id, "fromName": from_name,
                "text": content, "textFull": content, "kind": "text",
                "threadId": thread_id, "replyToId": reply_to_id,
                "isAtMe": is_at_me, "deleted": False}

    try:
        items = [
            msg("m1", "c1", "研发群", "u_alice", "alice", "需求A", is_at_me=True),
            msg("m2", "c1", "研发群", "u_alice", "alice", "需求A补充",
                thread_id="m1", reply_to_id="m1"),
            msg("m3", "c2", "私聊", "u_bob", "bob", "需求B", thread_id="t1",
                chat_type=1),
        ]
        fixture.write_text(json.dumps({"nextSince": 3000, "items": items},
                                      ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 3 and r1["needs_routing"] == 3 and not r1["errors"], r1
        threads = {t["external_id"]: t for t in svc.list_threads(sup["super_id"])}
        assert set(threads) == {"c1:m1", "c2:t1"}
        th1 = threads["c1:m1"]["thread_id"]
        assert len(svc.get_thread(th1)["messages"]) == 2

        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["count"] == 3
        assert set(payload["thread_ids"]) == {th1, threads["c2:t1"]["thread_id"]}
        assert {m["external_msg_id"] for m in payload["messages"]} == {"m1", "m2", "m3"}
        assert all(m.get("thread_id") and m.get("message_seq") is not None
                   for m in payload["messages"])

        # 聚合事件里的每条消息仍可按 route_thread_message 独立路由
        ticket = svc.create_ticket(sup["super_id"], title="聚合处理",
                                   dispatch_policy="manual", thread_id=th1)
        tid = ticket["ticket_id"]
        for msg_item in payload["messages"]:
            routed = svc.route_thread_message(
                msg_item["thread_id"], msg_item["external_msg_id"], ticket_id=tid)
            assert routed["disposition"] == "routed"
            assert routed["target_ticket_id"] == tid
        t = svc.get_ticket(tid)
        input_texts = [i["text"] for i in t["inputs"]]
        assert any("需求A" == x for x in input_texts)
        assert any("需求A补充" == x for x in input_texts)
        assert any("需求B" == x for x in input_texts)

        # 同一批消息再次轮询只计重复，不新增 routing_request 事件
        r2 = svc.poll_feishu_once()
        assert r2["duplicates"] == 3 and r2["needs_routing"] == 0, r2
        events2 = [e for e in svc.list_events(sup["super_id"])
                   if e["type"] == "routing_request"]
        assert len(events2) == 1
    finally:
        svc.close()


def test_meegle_poll_aggregates_changed_workitems_into_single_event(tmp_path, monkeypatch):
    fake_cli = tmp_path / "fake_meegle_agg.py"
    fixture = tmp_path / "meegle_agg_fixture.json"
    fake_cli.write_text(
        "import json, os, sys\n"
        "d = json.load(open(os.environ['FAKE_MEEGLE_AGG_FIXTURE'], encoding='utf-8'))\n"
        "a = sys.argv[1:]\n"
        "if a[:2] == ['mywork', 'todo']:\n"
        "    page = a[a.index('--page-num') + 1] if '--page-num' in a else '1'\n"
        "    items = d.get('pages', {}).get(page, [])\n"
        "    print(json.dumps({'list': items, 'total': len(items)}, ensure_ascii=False)); sys.exit(0)\n"
        "print(json.dumps({'error': 'unsupported ' + ' '.join(a)})); sys.exit(1)\n",
        encoding="utf-8")
    monkeypatch.setenv("FAKE_MEEGLE_AGG_FIXTURE", str(fixture))
    cli = json.dumps([sys.executable, str(fake_cli)])
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False,
        meegle_adapter_cli=cli, meegle_adapter_enabled=False,
        meegle_adapter_notify_existing=False)

    def item(wid, name, node_name, node_state):
        return {
            "project_key": "p1", "project_name": "Dragon",
            "node_info": {"node_name": node_name, "node_state_key": node_state},
            "work_item_info": {"work_item_id": wid, "work_item_name": name,
                               "work_item_type_key": "story"},
        }

    try:
        fixture.write_text(json.dumps({"pages": {"1": [
            item(1001, "商队活动", "服务器开发", "n1"),
            item(1002, "每日奖励", "服务器开发", "n1"),
        ]}}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_meegle_once()
        assert r1["baselined"] == 2 and r1["events"] == 0, r1

        fixture.write_text(json.dumps({"pages": {"1": [
            item(1001, "商队活动", "测试中", "n2"),
            item(1002, "每日奖励", "测试中", "n2"),
        ]}}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_meegle_once()
        assert r2["events"] == 2 and r2["needs_routing"] == 2, r2
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["count"] == 2
        assert {m["external_refs"][0]["id"] for m in payload["messages"]} == {"1001", "1002"}
        assert "商队活动" in payload["details"] and "每日奖励" in payload["details"]
    finally:
        svc.close()


def _write_larkbridge_test_cli(tmp_path, monkeypatch):
    fake_cli = tmp_path / "fake_larkbridge_urgent.py"
    fixture = tmp_path / "feishu_urgent_fixture.json"
    fake_cli.write_text(
        "import json, os, sys\n"
        "d = json.load(open(os.environ['FAKE_FEISHU_URGENT_FIXTURE'], encoding='utf-8'))\n"
        "a = sys.argv[1:]\n"
        "if a[:1] == ['status']:\n"
        "    print(json.dumps({'ok': True, 'consentRequired': False,\n"
        "        'consent': {'accepted': True}, 'logged_in': True, 'selfId': 'ou_self'}))\n"
        "    sys.exit(0)\n"
        "if a[:1] == ['events']:\n"
        "    print(json.dumps({'items': d.get('items', []), 'nextSince': d.get('nextSince', 4000),\n"
        "        'hasMore': False}))\n"
        "    sys.exit(0)\n"
        "print(json.dumps({'error': 'unsupported ' + ' '.join(a)})); sys.exit(1)\n",
        encoding="utf-8")
    monkeypatch.setenv("FAKE_FEISHU_URGENT_FIXTURE", str(fixture))
    monkeypatch.setenv("MSYS_NO_PATHCONV", "1")
    return json.dumps([sys.executable, str(fake_cli)]), fixture


def _feishu_msg(mid, chat_id, chat_name, from_id, from_name, content, thread_id=None,
                chat_type=2, is_at_me=False, reply_to_id=None, texts=None):
    return {"messageId": mid, "chatId": chat_id, "chatName": chat_name,
            "chatType": chat_type, "fromId": from_id, "fromName": from_name,
            "text": content, "textFull": content, "kind": "text",
            "threadId": thread_id, "replyToId": reply_to_id, "isAtMe": is_at_me,
            "texts": texts, "deleted": False}


def _pending_state(svc):
    return svc.store.get_adapter_state("feishu", "pending:routing") or {}


def _pending_topics(svc):
    return _pending_state(svc).get("topics") or {}


def _pending_items(svc):
    items = []
    for topic in _pending_topics(svc).values():
        items.extend((topic or {}).get("items") or [])
    return items


def _age_pending_topics(svc, seconds=301):
    state = _pending_state(svc)
    for topic in (state.get("topics") or {}).values():
        topic["last_active_at"] = time.time() - seconds
    svc.store.set_adapter_state("feishu", "pending:routing", state)


def test_feishu_normal_messages_wait_for_aggregate_window(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m1", "c1", "研发群", "u_alice", "alice", "需求A",
                        is_at_me=True),
            _feishu_msg("m2", "c1", "研发群", "u_bob", "bob", "需求B"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 2 and r1["needs_routing"] == 2 and not r1["errors"], r1
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        topics = _pending_topics(svc)
        assert len(topics) == 1
        topic = list(topics.values())[0]
        assert topic["external_id"] == "c1:m1"
        assert len(topic["items"]) == 2
        assert topic["last_active_at"] > 0

        r2 = svc.poll_feishu_once()
        assert r2["duplicates"] == 2 and not r2["errors"], r2
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        assert len(_pending_items(svc)) == 2

        _age_pending_topics(svc)
        r3 = svc.poll_feishu_once()
        assert r3["flushed"] == 2 and not r3["errors"], r3
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["urgent"] is False
        assert payload["count"] == 2
        assert {m["external_msg_id"] for m in payload["messages"]} == {"m1", "m2"}
        assert "【紧急】" not in events[0]["summary"]
        assert _pending_items(svc) == []
        svc.poll_feishu_once()
        assert len([e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]) == 1
    finally:
        svc.close()


def test_feishu_urgent_messages_deliver_immediately_and_stay_separate(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m_norm", "c1", "研发群", "u_alice", "alice", "普通需求",
                        is_at_me=True),
            _feishu_msg("m_sender", "c2", "研发群", "u_arks", "Arks平台", "请尽快看下"),
            _feishu_msg("m_chat", "c3", "日志告警群", "u_bob", "bob", "磁盘要满了"),
            _feishu_msg("m_kw", "c4", "研发群", "u_carol", "carol", "P0-登录失败"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 2 and r1["needs_routing"] == 2, r1
        assert r1["urgent"] == 1 and r1["ignored"] == 2 and not r1["errors"], r1
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        urgent_ev = events[0]
        payload = urgent_ev["payload"]
        assert payload["urgent"] is True
        assert urgent_ev["summary"].startswith("【紧急】")
        assert payload["external_msg_id"] == "m_kw"
        assert "P0-登录失败" in payload["text"]
        topics = _pending_topics(svc)
        assert list(topics) == ["c1:m_norm"]
        assert [x["external_msg_id"] for x in topics["c1:m_norm"]["items"]] == ["m_norm"]
        digest = svc._build_digest(sup, events)
        urgent_line = [ln for ln in digest.splitlines()
                       if f"event#{urgent_ev['seq']}" in ln][0]
        assert "紧急" in urgent_line

        _age_pending_topics(svc)
        r2 = svc.poll_feishu_once()
        assert r2["flushed"] == 1 and not r2["errors"], r2
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 2
        normal_ev = [e for e in events if not e["payload"].get("urgent")][0]
        assert normal_ev["payload"]["urgent"] is False
        assert normal_ev["payload"]["external_msg_id"] == "m_norm"
        assert "普通需求" in normal_ev["payload"]["text"]
        assert not normal_ev["payload"].get("messages")
        assert "【紧急】" not in normal_ev["summary"]
        digest2 = svc._build_digest(sup, events)
        normal_line = [ln for ln in digest2.splitlines()
                       if f"event#{normal_ev['seq']}" in ln][0]
        assert "紧急" not in normal_line
    finally:
        svc.close()


def test_feishu_pending_buffer_persists_across_restart(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    fixture.write_text(json.dumps({"nextSince": 4000, "items": [
        _feishu_msg("m_persist", "c1", "研发群", "u_alice", "alice", "重启前普通消息",
                    is_at_me=True),
    ]}, ensure_ascii=False), encoding="utf-8")
    svc1, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        r1 = svc1.poll_feishu_once()
        assert r1["messages"] == 1 and not r1["errors"], r1
        assert not [e for e in svc1.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        assert [x["external_msg_id"] for x in _pending_items(svc1)] == ["m_persist"]
    finally:
        svc1.close()

    svc2, _log_path2 = _make_service(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        sup2 = svc2.store.list_supers()[0]
        assert sup2["super_id"] == sup["super_id"]
        svc2.poll_feishu_once(sup["super_id"])
        assert not [e for e in svc2.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        assert [x["external_msg_id"] for x in _pending_items(svc2)] == ["m_persist"]
        _age_pending_topics(svc2)
        svc2.poll_feishu_once(sup["super_id"])
        events = [e for e in svc2.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["urgent"] is False
        assert payload["external_msg_id"] == "m_persist"
        assert "重启前普通消息" in payload["text"]
    finally:
        svc2.close()


def test_urgent_rules_are_configurable(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0,
        urgent_senders="值班小助手", urgent_chat_patterns="值班群",
        urgent_text_patterns="火警")
    try:
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m_custom_sender", "c1", "研发群", "u1", "值班小助手", "看下"),
            _feishu_msg("m_custom_chat", "c2", "值班群", "u2", "bob", "有人吗"),
            _feishu_msg("m_custom_kw", "c3", "研发群", "u3", "carol", "火警演练"),
            _feishu_msg("m_default", "c4", "研发群", "u4", "dave", "普通待研判",
                        is_at_me=True),
        ]}, ensure_ascii=False), encoding="utf-8")
        r = svc.poll_feishu_once()
        assert r["urgent"] == 3 and r["messages"] == 4, r
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["urgent"] is True
        assert {m["external_msg_id"] for m in payload["messages"]} == \
            {"m_custom_sender", "m_custom_chat", "m_custom_kw"}
        assert [x["external_msg_id"] for x in _pending_items(svc)] == ["m_default"]
    finally:
        svc.close()


def test_build_digest_marks_urgent_events(tmp_path, monkeypatch):
    svc, _log_path = _make_service(tmp_path, monkeypatch, auto_wake=False)
    try:
        events = [
            {"seq": 1, "type": "routing_request", "worker_id": None,
             "summary": "【紧急】来源 feishu 收到待研判消息（话题 th1）",
             "payload": {"urgent": True, "details": "urgent-detail"}},
            {"seq": 2, "type": "routing_request", "worker_id": None,
             "summary": "来源 feishu 收到待研判消息（话题 th2）",
             "payload": {"urgent": False, "details": "normal-detail"}},
        ]
        digest = svc._build_digest({}, events)
        lines = digest.splitlines()
        urgent_line = [ln for ln in lines if "event#1" in ln][0]
        normal_line = [ln for ln in lines if "event#2" in ln][0]
        assert "[紧急]" in urgent_line and "【紧急】" in urgent_line
        assert "[紧急]" not in normal_line and "【紧急】" not in normal_line
        assert "优先处理" in digest
    finally:
        svc.close()


def test_feishu_ticket_inputs_aggregate_by_window(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        th = svc.register_thread(sup["super_id"], "feishu", "c1:m1", title="研发群")
        ticket = svc.create_ticket(
            sup["super_id"], title="手动工单", dispatch_policy="manual",
            thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m1", "c1", "研发群", "u_alice", "alice", "第一条补充",
                        is_at_me=True),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["routed"] == 1 and not r1["errors"], r1
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]
        items = _pending_items(svc)
        assert len(items) == 1
        assert items[0]["kind"] == "ticket_input"
        assert items[0]["silent"] is False

        fixture.write_text(json.dumps({"nextSince": 4010, "items": [
            _feishu_msg("m1", "c1", "研发群", "u_alice", "alice", "第一条补充",
                        is_at_me=True),
            _feishu_msg("m2", "c1", "研发群", "u_bob", "bob", "第二条补充"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["routed"] == 1 and r2["duplicates"] == 1, r2
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]
        items = _pending_items(svc)
        assert len(items) == 2
        assert {x["external_msg_id"] for x in items} == {"m1", "m2"}
        t = svc.get_ticket(tid)
        assert {i["text"] for i in t["inputs"]} == {"第一条补充", "第二条补充"}
        assert len([h for h in t["history"] if h["kind"] == "thread_input"]) == 2

        r3 = svc.poll_feishu_once()
        assert r3["duplicates"] == 2, r3
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]

        _age_pending_topics(svc)
        r4 = svc.poll_feishu_once()
        assert r4["flushed"] == 2 and not r4["errors"], r4
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_input"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["urgent"] is False
        assert payload["ticket_id"] == tid and payload["ticket_ids"] == [tid]
        assert payload["count"] == 2
        assert {m["external_msg_id"] for m in payload["messages"]} == {"m1", "m2"}
        assert payload["items"] and payload["details"]
        assert "第一条补充" in payload["details"] and "第二条补充" in payload["details"]
        assert payload["thread_ids"] == [th["thread_id"]]
        assert _pending_items(svc) == []
        digest = svc._build_digest(sup, events)
        assert "第一条补充" in digest and "第二条补充" in digest
        svc.poll_feishu_once()
        assert len([e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]) == 1
    finally:
        svc.close()


def test_feishu_waiting_confirmation_aggregates_without_attention_flood(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        th = svc.register_thread(sup["super_id"], "feishu", "c2:m1", title="确认群")
        ticket = svc.create_ticket(
            sup["super_id"], title="等待确认任务", dispatch_policy="confirm",
            workflow="research", instructions="先确认再执行",
            thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        question = "确认执行工单「等待确认任务」？"
        svc.update_ticket(tid, status="waiting_human", waiting_on="human",
                          open_question=question)
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m1", "c2", "确认群", "u_alice", "alice", "补充口径A",
                        is_at_me=True),
            _feishu_msg("m2", "c2", "确认群", "u_bob", "bob", "补充口径B"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["routed"] == 2 and not r1["errors"], r1
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_attention"]
        t = svc.get_ticket(tid)
        assert t["status"] == "waiting_human"
        assert t["waiting_on"] == "human" and t["open_question"] == question
        assert len(t["inputs"]) == 2
        assert len([h for h in t["history"] if h["kind"] == "thread_input"]) == 2
        items = _pending_items(svc)
        assert len(items) == 2
        assert all(x["kind"] == "ticket_attention" and x["silent"] for x in items)

        r2 = svc.poll_feishu_once()
        assert r2["duplicates"] == 2, r2
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_attention"]
        stats = svc._dispatcher_once(force=True)
        assert tid not in stats["waiting_confirmation"]
        assert svc.get_ticket(tid)["status"] == "waiting_human"

        _age_pending_topics(svc)
        r3 = svc.poll_feishu_once()
        assert r3["flushed"] == 2 and r3["silenced"] == 2 and not r3["errors"], r3
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_attention"]
        t = svc.get_ticket(tid)
        assert t["status"] == "waiting_human" and t["open_question"] == question
        assert {i["text"] for i in t["inputs"]} == {"补充口径A", "补充口径B"}
        assert _pending_items(svc) == []
    finally:
        svc.close()


def test_feishu_urgent_message_into_subscribed_ticket_notifies_immediately(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        th_confirm = svc.register_thread(
            sup["super_id"], "feishu", "c3:m_trig", title="确认群")
        confirm_ticket = svc.create_ticket(
            sup["super_id"], title="紧急确认任务", dispatch_policy="confirm",
            thread_id=th_confirm["thread_id"])
        cid = confirm_ticket["ticket_id"]
        svc.update_ticket(cid, status="waiting_human", waiting_on="human",
                          open_question="确认执行工单「紧急确认任务」？")
        th_manual = svc.register_thread(
            sup["super_id"], "feishu", "c4:m_urgent_manual", title="手动群")
        manual_ticket = svc.create_ticket(
            sup["super_id"], title="紧急手动任务", dispatch_policy="manual",
            thread_id=th_manual["thread_id"])
        mid = manual_ticket["ticket_id"]
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m_trig", "c3", "确认群", "u_alice", "alice", "普通补充",
                        is_at_me=True),
            _feishu_msg("m_urgent_confirm", "c3", "确认群", "u_bob", "bob",
                        "P0-确认群故障"),
            _feishu_msg("m_urgent_manual", "c4", "手动群", "u_carol", "carol",
                        "P0-手动群故障"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["routed"] == 3 and r1["urgent"] == 2 and not r1["errors"], r1
        attention = [e for e in svc.list_events(sup["super_id"])
                     if e["type"] == "ticket_attention"]
        assert len(attention) == 1
        assert attention[0]["payload"]["urgent"] is True
        assert attention[0]["payload"]["ticket_id"] == cid
        assert attention[0]["summary"].startswith("【紧急】")
        assert {m["external_msg_id"] for m in attention[0]["payload"]["messages"]} == \
            {"m_urgent_confirm"}
        inputs_ev = [e for e in svc.list_events(sup["super_id"])
                     if e["type"] == "ticket_input"]
        assert len(inputs_ev) == 1
        assert inputs_ev[0]["payload"]["urgent"] is True
        assert inputs_ev[0]["payload"]["ticket_id"] == mid
        assert inputs_ev[0]["summary"].startswith("【紧急】")
        assert svc.get_ticket(cid)["status"] == "waiting_human"
        assert {i["text"] for i in svc.get_ticket(cid)["inputs"]} == {
            "普通补充", "P0-确认群故障"}
        assert _pending_items(svc) == []
    finally:
        svc.close()


def test_feishu_ticket_buffer_persists_across_restart(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    fixture.write_text(json.dumps({"nextSince": 4000, "items": [
        _feishu_msg("m_manual_persist", "c5", "手动群", "u_alice", "alice",
                    "重启前手动补充", is_at_me=True),
        _feishu_msg("m_confirm_persist", "c6", "确认群", "u_bob", "bob",
                    "重启前确认补充", is_at_me=True),
    ]}, ensure_ascii=False), encoding="utf-8")
    svc1, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        th_manual = svc1.register_thread(
            sup["super_id"], "feishu", "c5:m_manual_persist", title="手动群")
        manual_ticket = svc1.create_ticket(
            sup["super_id"], title="持久化手动", dispatch_policy="manual",
            thread_id=th_manual["thread_id"])
        th_confirm = svc1.register_thread(
            sup["super_id"], "feishu", "c6:m_confirm_persist", title="确认群")
        confirm_ticket = svc1.create_ticket(
            sup["super_id"], title="持久化确认", dispatch_policy="confirm",
            thread_id=th_confirm["thread_id"])
        svc1.update_ticket(confirm_ticket["ticket_id"], status="waiting_human",
                           waiting_on="human", open_question="确认执行工单「持久化确认」？")
        r1 = svc1.poll_feishu_once()
        assert r1["routed"] == 2 and not r1["errors"], r1
        assert not [e for e in svc1.list_events(sup["super_id"])
                    if e["type"] in ("ticket_input", "ticket_attention")]
        items = _pending_items(svc1)
        assert {x["kind"] for x in items} == {"ticket_input", "ticket_attention"}
        assert {x.get("silent") for x in items} == {True, False}
    finally:
        svc1.close()

    svc2, _log_path2 = _make_service(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        svc2.poll_feishu_once(sup["super_id"])
        assert not [e for e in svc2.list_events(sup["super_id"])
                    if e["type"] in ("ticket_input", "ticket_attention")]
        assert len(_pending_items(svc2)) == 2
        _age_pending_topics(svc2)
        svc2.poll_feishu_once(sup["super_id"])
        input_events = [e for e in svc2.list_events(sup["super_id"])
                        if e["type"] == "ticket_input"]
        attention_events = [e for e in svc2.list_events(sup["super_id"])
                            if e["type"] == "ticket_attention"]
        assert len(input_events) == 1 and len(attention_events) == 0
        assert input_events[0]["payload"]["ticket_id"] == manual_ticket["ticket_id"]
        assert "重启前手动补充" in input_events[0]["payload"]["details"]
        confirm = svc2.get_ticket(confirm_ticket["ticket_id"])
        assert confirm["status"] == "waiting_human"
        assert "重启前确认补充" in {i["text"] for i in confirm["inputs"]}
    finally:
        svc2.close()


def test_feishu_auto_ticket_inputs_wait_for_window_before_dispatch(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        th = svc.register_thread(sup["super_id"], "feishu", "c7:m_auto_1",
                                 title="自动群")
        ticket = svc.create_ticket(
            sup["super_id"], title="自动聚合任务", summary="自动聚合",
            dispatch_policy="auto", thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        stats = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == tid for x in stats["dispatched"]), stats
        wid = svc.store.list_ticket_workers(tid)[0]["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="initial auto ticket worker complete")
        assert svc.get_ticket(tid)["dispatch_attempts"] == 1

        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m_auto_1", "c7", "自动群", "u_alice", "alice", "补充一",
                        is_at_me=True),
            _feishu_msg("m_auto_2", "c7", "自动群", "u_bob", "bob", "补充二"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["routed"] == 2 and not r1["errors"], r1
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]
        stats2 = svc._dispatcher_once(force=True)
        assert not stats2["dispatched"], stats2
        assert svc.get_ticket(tid)["dispatch_attempts"] == 1

        _age_pending_topics(svc)
        r2 = svc.poll_feishu_once()
        assert r2["flushed"] == 2 and not r2["errors"], r2
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_input"]
        assert len(events) == 1
        assert events[0]["payload"]["count"] == 2
        stats3 = svc._dispatcher_once(force=True)
        assert len(stats3["dispatched"]) == 1
        _wait_until(lambda: svc.get_ticket(tid)["dispatch_attempts"] == 2,
                    desc="followup auto dispatch counted")
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "补充一" in (r.get("text") or "")
            and "补充二" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="merged auto inputs delivered")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="followup auto ticket worker complete")
    finally:
        svc.close()


def test_feishu_topic_triggers_and_same_topic_aggregation(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 5000, "items": [
            _feishu_msg("n1", "g1", "研发群", "u_a", "alice", "普通闲聊"),
            _feishu_msg("s1", "g1", "研发群", "ou_self", "me", "@bob 看下这个需求",
                        texts=["@bob", " 看下这个需求"]),
            _feishu_msg("s2", "g1", "研发群", "u_b", "bob", "好的，我看下"),
            _feishu_msg("s3", "g1", "研发群", "u_c", "carol", "我补充一点",
                        thread_id="s1", reply_to_id="s1"),
            _feishu_msg("n2", "g2", "运维通知群", "u_d", "dave", "在线 group1"),
            _feishu_msg("d1", "dm1", "张三", "u_zhang", "张三", "帮我看个问题",
                        chat_type=1),
            _feishu_msg("d2", "dm1", "张三", "ou_self", "me", "发我看看",
                        chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 5 and r1["needs_routing"] == 5, r1
        assert r1["ignored"] == 2 and not r1["errors"], r1
        topics = _pending_topics(svc)
        assert set(topics) == {"g1:s1", "dm1:d1"}
        assert topics["g1:s1"]["trigger"] == "self_at"
        assert [x["external_msg_id"] for x in topics["g1:s1"]["items"]] == \
            ["s1", "s2", "s3"]
        assert [x["external_msg_id"] for x in topics["dm1:d1"]["items"]] == \
            ["d1", "d2"]
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        threads = {t["external_id"]: t for t in svc.list_threads(sup["super_id"])}
        assert set(threads) == {"g1:s1", "dm1:d1"}
        assert len(svc.get_thread(threads["g1:s1"]["thread_id"])["messages"]) == 3
        assert len(svc.get_thread(threads["dm1:d1"]["thread_id"])["messages"]) == 2

        _age_pending_topics(svc)
        fixture.write_text(json.dumps({"nextSince": 5010, "items": [
            _feishu_msg("s1", "g1", "研发群", "ou_self", "me", "@bob 看下这个需求",
                        texts=["@bob", " 看下这个需求"]),
            _feishu_msg("s2", "g1", "研发群", "u_b", "bob", "好的，我看下"),
            _feishu_msg("s3", "g1", "研发群", "u_c", "carol", "我补充一点",
                        thread_id="s1", reply_to_id="s1"),
            _feishu_msg("d1", "dm1", "张三", "u_zhang", "张三", "帮我看个问题",
                        chat_type=1),
            _feishu_msg("d2", "dm1", "张三", "ou_self", "me", "发我看看",
                        chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["duplicates"] == 5, r2
        assert r2["flushed"] == 5 and not r2["errors"], r2
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["count"] == 5
        assert {m["external_msg_id"] for m in payload["messages"]} == \
            {"s1", "s2", "s3", "d1", "d2"}
    finally:
        svc.close()


def test_feishu_dm_session_continues_appending_then_resets(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0,
        feishu_adapter_dm_session_idle_sec=1800.0)
    try:
        th = svc.register_thread(sup["super_id"], "feishu", "dm1:d1", title="张三")
        ticket = svc.create_ticket(
            sup["super_id"], title="私聊工单", dispatch_policy="manual",
            thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        fixture.write_text(json.dumps({"nextSince": 5000, "items": [
            _feishu_msg("d1", "dm1", "张三", "u_zhang", "张三", "问题描述",
                        chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["routed"] == 1 and not r1["errors"], r1
        _age_pending_topics(svc)
        svc.poll_feishu_once()
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_input"]
        assert len(events) == 1 and events[0]["payload"]["count"] == 1

        fixture.write_text(json.dumps({"nextSince": 5010, "items": [
            _feishu_msg("d2", "dm1", "张三", "u_zhang", "张三", "补充说明",
                        chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["routed"] == 1 and not r2["errors"], r2
        topic_keys = set(_pending_topics(svc))
        assert topic_keys == {"dm1:d1"}
        _age_pending_topics(svc)
        svc.poll_feishu_once()
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "ticket_input"]
        assert len(events) == 2
        assert events[-1]["payload"]["ticket_id"] == tid
        assert {i["text"] for i in svc.get_ticket(tid)["inputs"]} == \
            {"问题描述", "补充说明"}

        state = _pending_state(svc)
        state["dm_sessions"]["dm1"]["last_active_at"] = time.time() - 2000
        svc.store.set_adapter_state("feishu", "pending:routing", state)
        fixture.write_text(json.dumps({"nextSince": 5020, "items": [
            _feishu_msg("d3", "dm1", "张三", "u_zhang", "张三", "新话题",
                        chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r3 = svc.poll_feishu_once()
        assert r3["needs_routing"] == 1 and not r3["errors"], r3
        assert set(_pending_topics(svc)) == {"dm1:d3"}
    finally:
        svc.close()


def test_feishu_topic_idle_resets_on_new_message(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 6000, "items": [
            _feishu_msg("m1", "c1", "研发群", "u_alice", "alice", "开个话题",
                        is_at_me=True),
        ]}, ensure_ascii=False), encoding="utf-8")
        svc.poll_feishu_once()
        state = _pending_state(svc)
        state["topics"]["c1:m1"]["last_active_at"] = time.time() - 200
        svc.store.set_adapter_state("feishu", "pending:routing", state)

        fixture.write_text(json.dumps({"nextSince": 6010, "items": [
            _feishu_msg("m2", "c1", "研发群", "u_bob", "bob", "继续补充"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["needs_routing"] == 1 and not r2["errors"], r2
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "routing_request"]
        topic = _pending_topics(svc)["c1:m1"]
        assert [x["external_msg_id"] for x in topic["items"]] == ["m1", "m2"]
        assert time.time() - topic["last_active_at"] < 10

        _age_pending_topics(svc)
        r3 = svc.poll_feishu_once()
        assert r3["flushed"] == 2 and not r3["errors"], r3
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        assert events[0]["payload"]["count"] == 2
    finally:
        svc.close()
