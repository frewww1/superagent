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
from superagent.adapters import is_outbound_echo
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
        topic_agent_enabled=False,
        outbound_enabled=False,
        feishu_topic_batch_size=1,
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
                    and f"type=worker_completed" in r.get("text", "")
                    and wid in r.get("text", "")]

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


def test_elicitation_forwarded_to_superagent_and_resolved(tmp_path, monkeypatch):
    svc, log_path = _make_service(tmp_path, monkeypatch, auto_wake=False)
    try:
        sup = svc.create_superagent("main")
        worker = svc.spawn_worker(
            sup["super_id"], "ELICIT_PROMPT choose plan", title="询问方案")
        wid = worker["worker_id"]
        tid = svc.store.list_ticket_workers(worker["ticket_id"])[0]["ticket_id"]

        def pending():
            w = svc.get_worker(wid)
            if w["status"] == "needs_attention" and w.get("pending_interactions"):
                return w
            return None

        w = _wait_until(pending, desc="worker elicitation pending")
        interaction = w["pending_interactions"][0]
        assert interaction["kind"] == "elicitation"
        assert interaction["message"] == "请选择方案 A 还是 B"
        assert interaction["requested_schema"]["required"] == ["plan"]
        rid = interaction["request_id"]

        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "interaction_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["worker_id"] == wid and payload["request_id"] == rid
        assert payload["kind"] == "elicitation" and payload["ticket_id"] == tid
        digest = svc._build_digest(sup, events)
        assert f"worker={wid}" in digest and f"ticket={tid}" in digest
        ticket = svc.get_ticket(tid)
        assert ticket["status"] == "waiting_human"
        assert ticket["waiting_on"] == "human"
        assert "请选择方案" in ticket["open_question"]

        svc.resolve_interaction(wid, rid, action="accept", content={"plan": "B"})
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="worker complete after elicitation accept")
        result = svc.get_worker(wid)["result"]
        assert 'answered:{"action": "accept"' in result
        assert '"plan": "B"' in result
        assert svc.get_worker(wid)["pending_interactions"] == []
        logs = _read_log(str(log_path))
        elicit = [r for r in logs if r.get("type") == "elicitation_result"]
        assert elicit and elicit[-1]["action"] == "accept"
        assert elicit[-1]["content"] == {"plan": "B"}
        assert svc.get_ticket(tid)["status"] == "ready"
    finally:
        svc.close()


def test_elicitation_accepts_decline_and_rejects_invalid_action(tmp_path, monkeypatch):
    svc, log_path = _make_service(tmp_path, monkeypatch, auto_wake=False)
    try:
        sup = svc.create_superagent("main")
        worker = svc.spawn_worker(sup["super_id"], "ELICIT_PROMPT decline case")
        wid = worker["worker_id"]
        w = _wait_until(
            lambda: (svc.get_worker(wid)
                     if svc.get_worker(wid)["status"] == "needs_attention"
                     and svc.get_worker(wid).get("pending_interactions") else None),
            desc="worker elicitation pending")
        rid = w["pending_interactions"][0]["request_id"]
        with pytest.raises(Exception) as exc:
            svc.resolve_interaction(wid, rid, action="whatever")
        assert "invalid elicitation action" in str(exc.value)
        svc.resolve_interaction(wid, rid, decision="decline")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="worker complete after decline")
        assert 'answered:{"action": "decline"' in svc.get_worker(wid)["result"]
        logs = _read_log(str(log_path))
        elicit = [r for r in logs if r.get("type") == "elicitation_result"]
        assert elicit and elicit[-1]["action"] == "decline"
    finally:
        svc.close()


def test_user_reply_while_worker_waits_emits_ticket_input(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        th = svc.register_thread(sid, "feishu", "c-ask:m1", title="询问群")
        ticket = svc.create_ticket(
            sid, title="等待用户回答的任务", dispatch_policy="manual",
            thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        worker = svc.spawn_worker(sid, "ELICIT_PROMPT need user", ticket_id=tid)
        wid = worker["worker_id"]
        w = _wait_until(
            lambda: (svc.get_worker(wid)
                     if svc.get_worker(wid)["status"] == "needs_attention"
                     and svc.get_worker(wid).get("pending_interactions") else None),
            desc="worker elicitation pending")
        rid = w["pending_interactions"][0]["request_id"]

        svc.create_ticket_outbound(tid, "ask_user", "请回复方案 A 或 B")
        assert svc.get_ticket(tid)["waiting_on"] == "user"

        svc.submit_closed_topics(sid, [_topic_bundle(
            sid, "c-ask:m1",
            [("u-reply-1", "刘伟傑", "选 B 吧")],
            chat_name="询问群", trigger="dm")])
        ticket_after = svc.get_ticket(tid)
        assert ticket_after["status"] == "waiting_human"
        assert ticket_after["waiting_on"] == "user"
        inputs = [e for e in svc.list_events(sid)
                  if e["type"] == "ticket_input" and e["payload"].get("ticket_id") == tid]
        assert len(inputs) == 1
        assert inputs[0]["payload"]["messages"][0]["text"] == "选 B 吧"
        assert inputs[0]["payload"]["thread_id"] == th["thread_id"]

        svc.resolve_interaction(wid, rid, decision="accept", content={"plan": "B"})
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="worker complete after user reply")
        assert '"plan": "B"' in svc.get_worker(wid)["result"]
        assert svc.get_ticket(tid)["status"] == "ready"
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
                                and "type=worker_completed" in r.get("text", "")
                                and wid in r.get("text", "")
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
        # 绑定/升级已有会话被拒绝：Superagent 必须新建会话以获得系统规则
        try:
            http("POST", "/api/superagents",
                 {"name": "bad", "bind_conversation_id": "conv-http-super"})
            raise AssertionError("expected bind rejection")
        except urllib.error.HTTPError as e:
            body = json.loads(e.read().decode("utf-8"))
            assert e.code == 400 and "not supported" in body["error"], body
        sup_res = http("POST", "/api/superagents",
                       {"name": "http-main", "cwd": str(tmp_path)})
        assert sup_res["ok"] and sup_res["superagent"]["conversation_id"].startswith("conv-")
        assert sup_res["superagent"]["bootstrap_reply"] == "Superagent 已就绪"
        assert sup_res["superagent"]["prompt_injected_at"]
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

        # 旧的 promote 入口已移除；MCP 只提供创建
        assert not hasattr(mcp_server, "promote_superagent")
        # SessionEnd（切换/清空会话也会触发）不应把 idle worker 误判为已完成
        ext = http("POST", "/api/sessions/adopt",
                   {"super_id": super_id, "conversation_id": "conv-session-end"})
        assert ext["ok"]
        se = http("POST", "/api/hooks/event",
                  {"session_id": "conv-session-end", "event": "SessionEnd"})
        assert se.get("ignored") is True
        assert http("GET", "/api/workers/" + ext["worker"]["worker_id"])["worker"]["status"] == "idle"
        # MCP create_superagent：创建全新会话（bootstrap 规则 + agent 配置）
        created = json.loads(mcp_server.create_superagent(
            "mcp-created", cwd=str(tmp_path), auto_wake=False))
        assert created.get("ok") and created["superagent"]["bootstrap_reply"] == "Superagent 已就绪"
        assert created["superagent"]["prompt_injected_at"]
        assert len(http("GET", "/api/superagents")["superagents"]) == 2
    finally:
        try:
            server.shutdown()
            server.server_close()
        except Exception:
            pass
        svc.close()


def test_autostart_service_and_mcp_create_superagent(tmp_path):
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
        "SUPERAGENT_ACP_CLI": json.dumps([sys.executable, FAKE_SERVER]),
        "SUPERAGENT_AUTO_START": "1",
        "FAKE_ACP_LOG": str(tmp_path / "acp_create.jsonl"),
        "PYTHONIOENCODING": "utf-8",
    })
    paths = [ROOT] + [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
    env["PYTHONPATH"] = os.pathsep.join(paths)

    def get(path):
        with urllib.request.urlopen(url + path, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    pid = None
    try:
        code = (
            "import json; from superagent import mcp_server; "
            f"print(mcp_server.create_superagent('auto-main', cwd={str(tmp_path)!r}, auto_wake=False))"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code], cwd=ROOT, env=env,
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            timeout=90)
        assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
        lines = [x for x in proc.stdout.splitlines() if x.strip()]
        res = json.loads(lines[-1])
        assert res.get("ok"), res
        sup = res["superagent"]
        assert sup["bootstrap_reply"] == "Superagent 已就绪"
        assert sup["conversation_id"].startswith("conv-")
        assert sup["prompt_injected_at"]

        health = get("/health")
        assert health["ok"] and health["pid"]
        pid = health["pid"]
        supers = get("/api/superagents")["superagents"]
        assert len(supers) == 1 and supers[0]["conversation_id"] == sup["conversation_id"]
    finally:
        if pid:
            try:
                if os.name == "nt":
                    subprocess.run(["taskkill", "/PID", str(pid), "/F"],
                                   capture_output=True)
                else:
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

    # "buddycn --cli"：独立 CLI 模式，附加 --cli 并保留 ELECTRON_RUN_AS_NODE
    argv_cli, env_cli = acp_runner.resolve_acp_command("buddycn --cli", cwd=str(work_dir))
    assert argv_cli == [str(exe), str(cli_js), "--cli", "--acp", registered_raw]
    assert env_cli == {"ELECTRON_RUN_AS_NODE": "1"}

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

        # 已关闭工单不再自动续跑：话题消息进入待研判（交主 Superagent 决定新建/忽略）
        svc.close_ticket(tid, status="done", note="关闭")
        closed_msg = svc.ingest_thread_message(
            sup["super_id"], thread_id=th1["thread_id"], text="还有个问题",
            sender="alice", external_msg_id="om_4")
        assert closed_msg["disposition"] == "needs_routing"
        assert svc.get_ticket(tid)["status"] == "done"
        assert "还有个问题" not in {i["text"] for i in svc.get_ticket(tid)["inputs"]}
        # waiting_human 被回答后恢复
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
    con.execute("INSERT INTO tickets(ticket_id,super_id,source,created_at,updated_at) "
                "VALUES('old-ticket','s-1','feishu','old','old')")
    con.commit()
    con.close()

    st = Store(str(db_path))
    try:
        worker_cols = {r[1] for r in st._conn.execute("PRAGMA table_info(workers)").fetchall()}
        ticket_cols = {r[1] for r in st._conn.execute("PRAGMA table_info(tickets)").fetchall()}
        assert "ticket_id" in worker_cols
        assert "origin_thread_id" in ticket_cols
        assert st.get_ticket("old-ticket")["workhub_card_id"] == ""
        st.register_codex_run("run-migration", "parent", "child", str(tmp_path), "test")
        assert st.codex_run("run-migration", "parent")["delivery"] == "waiting"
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


def test_feishu_larkbridge_adapter_polls_and_manages_topics(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m1", "c1", "研发群", "u_alice", "alice", "新需求A",
                        is_at_me=True),
            _feishu_msg("m2", "c1", "研发群", "u_bob", "bob", "补充A"),
            _feishu_msg("m3", "c2", "私聊", "u_bob", "bob", "私聊问题", chat_type=1),
            _feishu_msg("m_bot", "c1", "研发群", "u_bot", "SGRA_Bot", "机器人消息"),
            _feishu_msg("m_self", "c1", "研发群", "ou_self", "me", "我自己发的"),
            _feishu_msg("m_self_at", "c1", "研发群", "ou_self", "me",
                        "@bob 看下这个需求", texts=["@bob"]),
            _feishu_msg("m_self_dm", "c2", "私聊", "ou_self", "me",
                        "我跟别人说的话", chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 6 and r1["created"] == 2 and r1["merged"] == 4, r1
        assert not r1["errors"]
        topics = _all_topics(svc, sup["super_id"])
        assert len(topics) == 2
        by_chat = {t["chat_id"]: t for t in topics}
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(by_chat["c1"]["topic_id"])] == [
                    "m1", "m2", "m_self", "m_self_at"]
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(by_chat["c2"]["topic_id"])] == [
                    "m3", "m_self_dm"]
        assert by_chat["c2"]["trigger"] == "dm"
        assert svc.list_threads(sup["super_id"]) == []

        r2 = svc.poll_feishu_once()
        assert r2["duplicates"] == 6 and r2["messages"] == 0, r2
        for topic in topics:
            svc.store.update_topic(topic["topic_id"], last_active_at="2000-01-01T00:00:00")
        r3 = svc.poll_feishu_once()
        assert r3["handed"] == 6, r3
        threads = svc.list_threads(sup["super_id"])
        assert len(threads) == 2
        assert {t["source"] for t in threads} == {"feishu"}
        req_events = [e for e in svc.list_events(sup["super_id"])
                      if e["type"] == "routing_request"]
        assert len(req_events) == 2
        assert {e["payload"].get("thread_id") for e in req_events} == {
            t["thread_id"] for t in threads}
        thread_for_c1 = next(t for t in threads
                             if (t.get("channel_ref") or {}).get("chat_id") == "c1")
        msgs = svc.get_thread(thread_for_c1["thread_id"])["messages"]
        assert {m["disposition"] for m in msgs} == {"needs_routing"}
        assert {m["external_msg_id"] for m in msgs} == {
            "m1", "m2", "m_self", "m_self_at"}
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


def test_superagent_created_with_bootstrap_rules_and_no_promote(tmp_path, monkeypatch):
    svc, log_path = _make_service(
        tmp_path, monkeypatch, auto_wake=True, wake_debounce_sec=0.05,
        poll_interval_sec=0.05)
    try:
        assert not hasattr(svc, "promote_superagent")
        sup = svc.create_superagent("main")
        assert sup["bootstrap_reply"] == "Superagent 已就绪"
        assert sup["prompt_injected_at"]
        logs = _read_log(str(log_path))
        boot = [r for r in logs if r.get("type") == "prompt"
                and (r.get("text") or "").startswith("[Superagent bootstrap]")]
        assert len(boot) == 1
        assert "Superagent 会话规则" in boot[0]["text"]
        assert any(r.get("type") == "set_config" and r.get("configId") == "agent"
                   and r.get("value") == "superagent" for r in logs)

        svc._emit_ticket_event(
            sup["super_id"], "ticket_attention", "first-event",
            {"details": "first-event-details"})
        _wait_until(lambda: any(
            r.get("type") == "prompt" and r.get("sessionId") == sup["conversation_id"]
            and "type=ticket_attention" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="event wake delivered")
        prompts = [r.get("text", "") for r in _read_log(str(log_path))
                   if r.get("type") == "prompt"
                   and r.get("sessionId") == sup["conversation_id"]]
        assert sum(1 for t in prompts if t.startswith("[Superagent bootstrap]")) == 1
        assert all("first-event-details" not in t for t in prompts)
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
        assert "type=routing_request" in digest and payload["thread_id"] in digest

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
        assert t["workflow"] == "sgr-review" and t["dispatch_policy"] == "confirm"
        assert t["kind"] == "review"
        assert any(x.get("type") == "openspec_change"
                   and x.get("id") == "my-caravan-feature" for x in t["external_refs"])
        assert any("商队贸易活动需要改一下" in (i["text"] or "") for i in t["inputs"])
        stats = svc._dispatcher_once(force=True)
        assert tid in stats["waiting_confirmation"] and not stats["dispatched"]
        # 批准后才派发
        svc.update_ticket(tid, dispatch_policy="auto", status="open")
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
        "SUPERAGENT_FEISHU_TOPIC_BATCH_MAX_WAIT_SEC",
        "SUPERAGENT_WORKHUB_CARDS",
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
    assert defaults.adapter_aggregate_window_sec == 120.0
    assert defaults.feishu_topic_batch_max_wait_sec == 120.0
    assert defaults.workhub_cards_enabled
    assert defaults.urgent_senders == ""
    assert defaults.urgent_chat_patterns == ""
    assert defaults.urgent_text_patterns == "P0-,【紧急】,【P0】,紧急求助,线上故障"
    cfg = Config.from_env()
    assert cfg.feishu_adapter_poll_interval_sec == 60.0
    assert cfg.meegle_adapter_poll_interval_sec == 300.0
    assert cfg.adapter_aggregate_window_sec == 120.0
    assert cfg.feishu_topic_batch_max_wait_sec == 120.0
    assert cfg.workhub_cards_enabled
    assert cfg.urgent_senders == ""
    assert cfg.urgent_chat_patterns == ""
    assert cfg.urgent_text_patterns == "P0-,【紧急】,【P0】,紧急求助,线上故障"
    monkeypatch.setenv("SUPERAGENT_FEISHU_TOPIC_BATCH_MAX_WAIT_SEC", "8")
    monkeypatch.setenv("SUPERAGENT_WORKHUB_CARDS", "0")
    monkeypatch.setenv("SUPERAGENT_FEISHU_POLL_INTERVAL_SEC", "12")
    monkeypatch.setenv("SUPERAGENT_MEEGLE_POLL_INTERVAL_SEC", "34")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_AGGREGATE_WINDOW_SEC", "90")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_SENDERS", "Ops,Arks平台")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_CHATS", "告警群,值班")
    monkeypatch.setenv("SUPERAGENT_ADAPTER_URGENT_KEYWORDS", "P2-,紧急")
    cfg2 = Config.from_env()
    assert cfg2.feishu_adapter_poll_interval_sec == 12.0
    assert cfg2.feishu_topic_batch_max_wait_sec == 8.0
    assert not cfg2.workhub_cards_enabled
    assert cfg2.meegle_adapter_poll_interval_sec == 34.0
    assert cfg2.adapter_aggregate_window_sec == 90.0
    assert cfg2.urgent_senders == "Ops,Arks平台"
    assert cfg2.urgent_chat_patterns == "告警群,值班"
    assert cfg2.urgent_text_patterns == "P2-,紧急"


def test_feishu_poll_llm_decisions_and_explicit_thread_merge(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True)
    try:
        sid = sup["super_id"]
        svc.store.create_topic(
            "tp-old", sid, chat_id="g1", chat_name="研发群", chat_type=2,
            title="旧话题", summary="旧摘要")
        svc.store.add_topic_message("tp-old", "old1", sender="alice", text="历史消息")
        calls = []

        def fake_agent(super_id, messages, candidates):
            calls.append(([m["message_id"] for m in messages], candidates))
            return {
                "m1": {"action": "merge", "topic_id": "tp-old"},
                "m2": {"action": "new", "title": "新话题", "summary": "新摘要"},
                "m3": {"action": "ignore"},
            }

        monkeypatch.setattr(svc, "_run_topic_agent", fake_agent)
        msgs = [
            {"message_id": "m1", "chat_id": "g1", "chat_name": "研发群",
             "sender": "bob", "text": "继续旧话题", "trigger": ""},
            {"message_id": "m2", "chat_id": "g1", "chat_name": "研发群",
             "sender": "carol", "text": "开个新需求", "trigger": ""},
            {"message_id": "m3", "chat_id": "g1", "chat_name": "研发群",
             "sender": "dave", "text": "随便聊聊", "trigger": ""},
            {"message_id": "m4", "chat_id": "g1", "chat_name": "研发群",
             "sender": "erin", "text": "线程回复", "thread_id": "old1", "trigger": ""},
        ]
        res = svc.process_topic_messages(sid, msgs, now=time.time())
        assert res["merged"] == 2 and res["created"] == 1 and res["ignored"] == 1, res
        assert calls and calls[0][0] == ["m1", "m2", "m3"]
        assert any(c["topic_id"] == "tp-old" for c in calls[0][1])
        old_msgs = svc.store.list_topic_messages("tp-old")
        assert [m["message_id"] for m in old_msgs] == ["old1", "m1", "m4"]
        new_topics = [t for t in _all_topics(svc, sid) if t["title"] == "新话题"]
        assert len(new_topics) == 1 and new_topics[0]["summary"] == "新摘要"
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(new_topics[0]["topic_id"])] == ["m2"]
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


def _pending_messages(svc):
    messages = []
    for topic in _pending_topics(svc).values():
        messages.extend((topic or {}).get("messages") or [])
    return messages


def _all_topics(svc, super_id):
    return svc.store.list_topics(super_id=super_id, limit=5000)


def _topic_bundle(super_id, topic_key, messages, *, chat_name="", chat_id="c1",
                  trigger="at_me", urgent=False, title=None, thread_id=""):
    msgs = []
    for item in messages:
        if isinstance(item, dict):
            msgs.append(dict(item))
            continue
        mid, sender, text = item[0], item[1], item[2]
        is_urgent = bool(item[3]) if len(item) > 3 else bool(urgent)
        msgs.append({
            "message_id": mid, "sender": sender, "text": text,
            "thread_id": thread_id, "reply_to_id": "", "create_time": "",
            "urgent": is_urgent, "is_self": False, "trigger": trigger,
        })
    return {
        "bundle_id": f"{topic_key}:{time.time_ns()}",
        "super_id": super_id, "source": "feishu", "topic_key": topic_key,
        "external_id": topic_key, "title": title or chat_name or topic_key,
        "chat_id": chat_id, "chat_name": chat_name,
        "chat_type": 1 if chat_id.startswith("dm") else 2,
        "thread_id": thread_id, "trigger": trigger, "urgent": urgent,
        "channel_ref": {"type": "feishu", "topic_key": topic_key,
                        "chat_id": chat_id, "chat_name": chat_name},
        "messages": msgs,
    }


def _age_pending_topics(svc, seconds=301):
    state = _pending_state(svc)
    for topic in (state.get("topics") or {}).values():
        topic["last_active_at"] = time.time() - seconds
    svc.store.set_adapter_state("feishu", "pending:routing", state)


def test_feishu_normal_messages_wait_for_aggregate_window(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        base = time.time() - 1000.0
        m1 = {"message_id": "m1", "chat_id": "c1", "chat_name": "研发群",
              "sender": "alice", "text": "需求A", "trigger": "at_me"}
        res1 = svc.process_topic_messages(sid, [m1], now=base)
        assert res1["created"] == 1 and res1["handed"] == 0, res1
        assert svc.list_threads(sid) == []
        assert not svc.list_events(sid)
        assert svc.flush_topic_handoffs(sid, now=base + 200.0)["handed"] == 0
        assert svc.list_threads(sid) == []
        assert svc.flush_topic_handoffs(sid, now=base + 310.0)["handed"] == 1
        threads = svc.list_threads(sid)
        assert len(threads) == 1
        assert (threads[0].get("channel_ref") or {}).get("chat_id") == "c1"
        events = [e for e in svc.list_events(sid) if e["type"] == "routing_request"]
        assert len(events) == 1
        assert events[0]["payload"]["thread_id"] == threads[0]["thread_id"]
        assert "需求A" in events[0]["payload"]["text"]
    finally:
        svc.close()



def test_feishu_urgent_messages_close_immediately_and_stay_separate(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 4000, "items": [
            _feishu_msg("m_norm", "c1", "研发群", "u_alice", "alice", "普通需求",
                        is_at_me=True),
            _feishu_msg("m_sender", "c2", "研发群", "u_arks", "Arks平台", "请尽快看下"),
            _feishu_msg("m_chat", "c3", "日志告警群", "u_bob", "bob", "磁盘要满了"),
            _feishu_msg("m_kw", "c4", "研发群", "u_carol", "carol", "P0-登录失败"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 4 and r1["created"] == 2 and r1["ignored"] == 2, r1
        assert r1["handed"] == 1 and not r1["errors"], r1
        topics = _all_topics(svc, sup["super_id"])
        assert {t["chat_id"] for t in topics} == {"c1", "c4"}
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1 and events[0]["payload"]["urgent"] is True
        assert events[0]["summary"].startswith("【紧急】")
        assert events[0]["payload"]["external_msg_id"] == "m_kw"
        assert "P0-登录失败" in events[0]["payload"]["text"]
    finally:
        svc.close()



def test_feishu_pending_buffer_persists_across_restart(tmp_path, monkeypatch):
    svc1, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        base = time.time() - 1000.0
        m1 = {"message_id": "m_persist", "chat_id": "c1", "chat_name": "研发群",
              "sender": "alice", "text": "重启前普通消息", "trigger": "at_me"}
        svc1.process_topic_messages(sid, [m1], now=base)
        assert len(_all_topics(svc1, sid)) == 1
    finally:
        svc1.close()

    svc2, _log_path2 = _make_service(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        topics = _all_topics(svc2, sid)
        assert len(topics) == 1 and topics[0]["title"].startswith("研发群")
        dup = svc2.process_topic_messages(sid, [{
            "message_id": "m_persist", "chat_id": "c1", "chat_name": "研发群",
            "sender": "alice", "text": "重启前普通消息", "trigger": "at_me"}], now=base + 50.0)
        assert dup["duplicates"] == 1, dup
        assert svc2.flush_topic_handoffs(sid, base + 320.0)["handed"] == 1
        threads = svc2.list_threads(sid)
        assert len(threads) == 1
        msgs = svc2.get_thread(threads[0]["thread_id"])["messages"]
        assert len(msgs) == 1 and msgs[0]["text"] == "重启前普通消息"
        assert msgs[0]["disposition"] == "needs_routing"
        events = [e for e in svc2.list_events(sid) if e["type"] == "routing_request"]
        assert len(events) == 1
    finally:
        svc2.close()



def test_urgent_rules_are_configurable(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0,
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
        assert r["messages"] == 4 and r["created"] == 4 and r["handed"] == 3, r
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 3
        assert all(e["payload"]["urgent"] for e in events)
        assert {e["payload"]["external_msg_id"] for e in events} == {
            "m_custom_sender", "m_custom_chat", "m_custom_kw"}
        assert len(_all_topics(svc, sup["super_id"])) == 4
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
        assert "type=routing_request" in urgent_line and "[紧急]" in urgent_line
        assert "type=routing_request" in normal_line and "[紧急]" not in normal_line
        assert "urgent-detail" not in digest and "normal-detail" not in digest
        assert len(lines) == 3
    finally:
        svc.close()


def test_closed_topic_deterministic_appends_to_existing_ticket(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        th = svc.register_thread(sup["super_id"], "feishu", "c1:m1", title="研发群")
        ticket = svc.create_ticket(
            sup["super_id"], title="手动工单", dispatch_policy="manual",
            thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        n = svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c1:m1",
            [("m1", "alice", "第一条补充", True), ("m2", "bob", "第二条补充")],
            chat_name="研发群")])
        assert n == 1
        t = svc.get_ticket(tid)
        assert {i["text"] for i in t["inputs"]} == {"第一条补充", "第二条补充"}
        assert len([h for h in t["history"] if h["kind"] == "thread_input"]) == 2
        assert len(svc.get_thread(th["thread_id"])["messages"]) == 2
        assert not svc.list_events(sup["super_id"])

        svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c1:m1",
            [("m1", "alice", "第一条补充", True), ("m2", "bob", "第二条补充")],
            chat_name="研发群")])
        assert len(svc.get_ticket(tid)["inputs"]) == 2
        assert len(svc.get_thread(th["thread_id"])["messages"]) == 2
        assert not svc.list_events(sup["super_id"])
    finally:
        svc.close()

def test_closed_topic_waiting_confirmation_appends_silently(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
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
        svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c2:m1",
            [("m1", "alice", "补充口径A", True), ("m2", "bob", "补充口径B")],
            chat_name="确认群")])
        t = svc.get_ticket(tid)
        assert t["status"] == "waiting_human"
        assert t["waiting_on"] == "human" and t["open_question"] == question
        assert {i["text"] for i in t["inputs"]} == {"补充口径A", "补充口径B"}
        assert len([h for h in t["history"] if h["kind"] == "thread_input"]) == 2
        assert not svc.list_events(sup["super_id"])

        svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c2:m1", [("m3", "carol", "补充口径C", True)],
            chat_name="确认群")])
        t = svc.get_ticket(tid)
        assert t["status"] == "waiting_human" and t["open_question"] == question
        assert {i["text"] for i in t["inputs"]} == {
            "补充口径A", "补充口径B", "补充口径C"}
        assert not svc.list_events(sup["super_id"])
    finally:
        svc.close()

def test_closed_topic_urgent_bundle_appends_without_superagent_events(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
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
        svc.submit_closed_topics(sup["super_id"], [
            _topic_bundle(sup["super_id"], "c3:m_trig", [
                {"message_id": "m_trig", "sender": "alice", "text": "普通补充",
                 "urgent": False, "trigger": "at_me"},
                {"message_id": "m_urgent_confirm", "sender": "bob",
                 "text": "P0-确认群故障", "urgent": True, "trigger": "urgent"},
            ], chat_name="确认群", urgent=True),
            _topic_bundle(sup["super_id"], "c4:m_urgent_manual", [
                {"message_id": "m_urgent_manual", "sender": "carol",
                 "text": "P0-手动群故障", "urgent": True, "trigger": "urgent"},
            ], chat_name="手动群", urgent=True),
        ])
        confirm = svc.get_ticket(cid)
        assert confirm["status"] == "waiting_human"
        assert {i["text"] for i in confirm["inputs"]} == {
            "普通补充", "P0-确认群故障"}
        manual = svc.get_ticket(mid)
        assert {i["text"] for i in manual["inputs"]} == {"P0-手动群故障"}
        assert not svc.list_events(sup["super_id"])
    finally:
        svc.close()

def test_routing_request_persists_across_restart(tmp_path, monkeypatch):
    svc1, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        svc1.submit_closed_topics(sup["super_id"], [
            _topic_bundle(sup["super_id"], "c5:m_manual_persist",
                          [("m_manual_persist", "alice", "重启前问题A", True)],
                          chat_name="手动群"),
            _topic_bundle(sup["super_id"], "c6:m_confirm_persist",
                          [("m_confirm_persist", "bob", "重启前问题B", True)],
                          chat_name="确认群"),
        ])
        events = [e for e in svc1.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 2
        assert len(svc1.list_threads(sup["super_id"])) == 2
    finally:
        svc1.close()

    svc2, _log_path2 = _make_service(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        events = [e for e in svc2.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 2
        threads = svc2.list_threads(sup["super_id"])
        assert len(threads) == 2
        th = next(t for t in threads if t["external_id"] == "c5:m_manual_persist")
        msgs = svc2.get_thread(th["thread_id"])["messages"]
        assert len(msgs) == 1 and msgs[0]["disposition"] == "needs_routing"
        routed = svc2.route_thread_message(
            th["thread_id"], "m_manual_persist",
            new_ticket={"title": "[待确认] 重启前问题A", "kind": "task",
                        "summary": "重启前问题A", "dispatch_policy": "confirm"})
        assert routed["disposition"] == "routed"
        tid = routed["target_ticket_id"]
        assert svc2.get_ticket(tid)["inputs"][0]["text"] == "重启前问题A"
        assert svc2.get_thread(th["thread_id"])["messages"][0]["disposition"] == "routed"
    finally:
        svc2.close()

def test_closed_topic_auto_ticket_inputs_dispatch_to_same_worker(tmp_path, monkeypatch):
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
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

        svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c7:m_auto_1",
            [("m_auto_1", "alice", "补充一", True), ("m_auto_2", "bob", "补充二")],
            chat_name="自动群")])
        assert not [e for e in svc.list_events(sup["super_id"])
                    if e["type"] == "ticket_input"]
        stats2 = svc._dispatcher_once(force=True)
        assert len(stats2["dispatched"]) == 1
        assert stats2["dispatched"][0]["worker_id"] == wid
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
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        msgs = [
            {"message_id": "n1", "chat_id": "g1", "chat_name": "研发群",
             "sender": "alice", "text": "普通闲聊", "trigger": ""},
            {"message_id": "s1", "chat_id": "g1", "chat_name": "研发群",
             "sender": "me", "text": "@bob 看下这个需求", "trigger": "self_at",
             "has_mention": True, "is_self": True},
            {"message_id": "s2", "chat_id": "g1", "chat_name": "研发群",
             "sender": "bob", "text": "好的，我看下", "trigger": ""},
            {"message_id": "s3", "chat_id": "g1", "chat_name": "研发群",
             "sender": "carol", "text": "我补充一点", "thread_id": "s1", "trigger": ""},
            {"message_id": "d1", "chat_id": "dm1", "chat_name": "张三",
             "sender": "zhang", "text": "帮我看个问题", "trigger": "dm", "chat_type": 1},
            {"message_id": "d2", "chat_id": "dm1", "chat_name": "张三",
             "sender": "me", "text": "发我看看", "trigger": "dm", "chat_type": 1,
             "is_self": True},
        ]
        res = svc.process_topic_messages(sid, msgs, now=time.time())
        assert res["created"] == 1 and res["merged"] == 1 and res["ignored"] == 4, res
        assert res["self_messages"] == 2, res
        topics = {t["chat_id"]: t for t in _all_topics(svc, sid)}
        assert set(topics) == {"dm1"}
        assert topics["dm1"]["trigger"] == "dm"
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(topics["dm1"]["topic_id"])] == ["d1", "d2"]
    finally:
        svc.close()



def test_self_message_cannot_anchor_new_topic_but_kept_as_context(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True)
    try:
        sid = sup["super_id"]
        msg = {"message_id": "self-dm-1", "chat_id": "dm-zhu", "chat_name": "朱毅坤",
               "chat_type": 1, "sender": "刘伟傑", "from_id": "ou_self",
               "text": "你说，工具到底要mcp化还是skill化呢", "trigger": "dm",
               "is_self": True, "create_time": int(time.time())}

        def fake_agent(super_id, messages, candidates):
            return {str(m.get("message_id")): {
                "action": "new", "title": "不应建话题", "summary": "x"}
                for m in messages}

        monkeypatch.setattr(svc, "_run_topic_agent", fake_agent)
        res = svc.process_topic_messages(sid, [msg], now=time.time())
        assert res["created"] == 0 and res["ignored"] == 1, res
        assert res["self_messages"] == 1, res
        assert _all_topics(svc, sid) == []
        recent = svc.store.list_recent_messages(sid, "dm-zhu", status="unassigned")
        assert any(r["message_id"] == "self-dm-1" and r["text"] == msg["text"]
                   for r in recent)
    finally:
        svc.close()


def test_self_message_can_be_backfill_context_for_later_topic(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True)
    try:
        sid = sup["super_id"]
        base = int(time.time())
        self_msg = {"message_id": "self-ctx-1", "chat_id": "dm-zhu",
                    "chat_name": "朱毅坤", "chat_type": 1, "sender": "刘伟傑",
                    "from_id": "ou_self", "text": "我这边已经在看 MCP 和 skill 的差别了",
                    "trigger": "", "is_self": True, "create_time": base}

        def fake_ignore(super_id, messages, candidates):
            return {str(m.get("message_id")): {"action": "ignore"} for m in messages}

        monkeypatch.setattr(svc, "_run_topic_agent", fake_ignore)
        svc.process_topic_messages(sid, [self_msg], now=base)

        seen_prompts = []

        def fake_topic(super_id, messages, candidates):
            for m in messages:
                seen_prompts.append(("batch", m))
            return {str(m.get("message_id")): {
                "action": "new", "title": "工具选型讨论", "summary": "上下文含我之前的说明",
                "backfill_message_ids": ["self-ctx-1"]}
                for m in messages if not m.get("is_self")}

        monkeypatch.setattr(svc, "_run_topic_agent", fake_topic)
        colleague = {"message_id": "colleague-1", "chat_id": "dm-zhu",
                     "chat_name": "朱毅坤", "chat_type": 1, "sender": "朱毅坤",
                     "from_id": "u_zhu", "text": "那你觉得 MCP 难分发怎么办",
                     "trigger": "dm", "is_self": False, "create_time": base + 60}
        res = svc.process_topic_messages(sid, [colleague], now=base + 60)
        assert res["created"] == 1, res
        topic = _all_topics(svc, sid)[0]
        msgs = svc.store.list_topic_messages(topic["topic_id"])
        assert [m["message_id"] for m in msgs] == ["self-ctx-1", "colleague-1"]
    finally:
        svc.close()


def test_closed_ticket_topic_excluded_from_candidates(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True)
    try:
        sid = sup["super_id"]
        th = svc.register_thread(sid, "feishu", "dm-zhu", title="朱毅坤")
        ticket = svc.create_ticket(sid, title="已完成旧工单", dispatch_policy="auto",
                                   thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        svc.update_ticket(tid, status="done")
        svc.store.create_topic("tp-done", sid, chat_id="dm-zhu", chat_name="朱毅坤",
                               title="旧话题", status="handed")
        svc.store.update_topic("tp-done", ticket_id=tid, thread_ref_id=th["thread_id"])
        svc.store.add_topic_message("tp-done", "old-1", sender="刘伟傑",
                                    text="旧问题", dispatched=True)
        seen_candidates = []

        def fake_agent(super_id, messages, candidates):
            seen_candidates.extend(candidates)
            return {str(m.get("message_id")): {"action": "ignore"} for m in messages}

        monkeypatch.setattr(svc, "_run_topic_agent", fake_agent)
        res = svc.process_topic_messages(sid, [{
            "message_id": "zhu-1", "chat_id": "dm-zhu", "chat_name": "朱毅坤",
            "chat_type": 1, "sender": "朱毅坤", "from_id": "u_zhu",
            "text": "我感觉都行吧，很难分发", "trigger": "dm",
            "create_time": int(time.time())}], now=time.time())
        assert res["created"] == 0 and res["ignored"] == 1, res
        assert not any(c.get("topic_id") == "tp-done" for c in seen_candidates)
    finally:
        svc.close()


def test_topic_cleanup_deletes_closed_ticket_and_overflow_oldest(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, topic_resolved_retention_sec=0.0)
    try:
        sid = sup["super_id"]
        done_ticket = svc.create_ticket(sid, title="已完成", dispatch_policy="manual")
        open_ticket = svc.create_ticket(sid, title="进行中", dispatch_policy="manual")
        svc.update_ticket(done_ticket["ticket_id"], status="done")
        svc.store.create_topic(
            "tp-done", sid, chat_id="c1", title="完成话题",
            last_active_at="2026-01-01T00:00:00", created_at="2026-01-01T00:00:00")
        svc.store.update_topic("tp-done", ticket_id=done_ticket["ticket_id"])
        svc.store.add_topic_message("tp-done", "dm1", sender="alice", text="已完成消息")
        svc.store.create_topic(
            "tp-open", sid, chat_id="c1", title="进行中话题",
            last_active_at="2026-01-05T00:00:00", created_at="2026-01-05T00:00:00")
        svc.store.update_topic("tp-open", ticket_id=open_ticket["ticket_id"])
        svc.store.create_topic(
            "tp-old", sid, chat_id="c2", title="最早待处理",
            last_active_at="2026-01-03T00:00:00", created_at="2026-01-01T00:00:00")
        svc.store.create_topic(
            "tp-new", sid, chat_id="c2", title="最新待处理",
            last_active_at="2026-01-04T00:00:00", created_at="2026-01-04T00:00:00")
        res = svc.cleanup_topics(sid, max_pending=2)
        assert res["closed_ticket"] == 1 and res["overflow"] == 1, res
        assert res["remaining"] == 2
        assert svc.store.get_topic("tp-done") is None
        assert svc.store.get_topic("tp-old") is None
        assert svc.store.list_topic_messages("tp-done") == []
        assert svc.store.get_topic("tp-open") is not None
        assert svc.store.get_topic("tp-new") is not None

        th = svc.register_thread(sid, "feishu", "tp-linked", title="待路由")
        ticket = svc.create_ticket(
            sid, title="路由工单", dispatch_policy="manual",
            thread_id=th["thread_id"])
        svc.store.create_topic("tp-linked", sid, source="feishu",
                               chat_id="c9", chat_name="群", title="待路由")
        svc.store.add_topic_message("tp-linked", "mt", sender="alice", text="消息mt")
        svc.submit_closed_topics(sid, [{
            "bundle_id": "tp-linked:1", "super_id": sid, "source": "feishu",
            "topic_id": "tp-linked", "topic_key": "tp-linked",
            "external_id": "tp-linked", "title": "待路由",
            "chat_id": "c9", "chat_name": "群", "trigger": "at_me", "urgent": False,
            "channel_ref": {"type": "feishu", "topic_key": "tp-linked", "chat_id": "c9"},
            "messages": [{"message_id": "mt", "sender": "alice", "text": "消息mt",
                          "urgent": False, "trigger": "at_me"}],
        }])
        linked = svc.store.get_topic("tp-linked")
        assert linked["ticket_id"] == ticket["ticket_id"]
        assert linked["thread_ref_id"] == th["thread_id"]
        svc.update_ticket(ticket["ticket_id"], status="cancelled")
        res2 = svc.cleanup_topics(sid, max_pending=10)
        assert res2["closed_ticket"] == 1, res2
        assert svc.store.get_topic("tp-linked") is None
    finally:
        svc.close()



def test_feishu_topic_idle_resets_on_new_message(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        base = time.time() - 1000.0
        m1 = {"message_id": "m1", "chat_id": "c1", "chat_name": "研发群",
              "sender": "alice", "text": "开个话题", "trigger": "at_me"}
        res1 = svc.process_topic_messages(sid, [m1], now=base)
        assert res1["created"] == 1 and res1["handed"] == 0, res1
        topic = _all_topics(svc, sid)[0]
        tid = topic["topic_id"]
        m2 = {"message_id": "m2", "chat_id": "c1", "chat_name": "研发群",
              "sender": "bob", "text": "继续补充", "trigger": ""}
        res2 = svc.process_topic_messages(sid, [m2], now=base + 200.0)
        assert res2["merged"] == 1 and res2["handed"] == 0, res2
        assert [m["message_id"] for m in svc.store.list_topic_messages(tid)] == ["m1", "m2"]
        assert svc.flush_topic_handoffs(sid, now=base + 499.0)["handed"] == 0
        flush = svc.flush_topic_handoffs(sid, now=base + 510.0)
        assert flush["handed"] == 2, flush
        events = [e for e in svc.list_events(sid) if e["type"] == "routing_request"]
        assert len(events) == 1
        threads = svc.list_threads(sid)
        assert len(threads) == 1
        msgs = svc.get_thread(threads[0]["thread_id"])["messages"]
        assert [m["external_msg_id"] for m in msgs] == ["m1", "m2"]
    finally:
        svc.close()



def test_closed_topic_new_topic_routes_via_main_superagent_and_dispatcher(tmp_path, monkeypatch):
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        assert not svc.list_events(sup["super_id"])
        svc.submit_closed_topics(sup["super_id"], [_topic_bundle(
            sup["super_id"], "c9:m_new1",
            [("m_new1", "alice", "新话题一", True),
             ("m_new2", "bob", "补充说明")],
            chat_name="研发群", trigger="at_me")])
        thread = svc.store.find_thread_by_external(
            sup["super_id"], "feishu", "c9:m_new1")
        assert thread is not None
        msgs = svc.store.list_thread_messages(thread["thread_id"])
        assert [m["external_msg_id"] for m in msgs] == ["m_new1", "m_new2"]
        assert {m["disposition"] for m in msgs} == {"needs_routing"}
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        payload = events[0]["payload"]
        assert payload["thread_id"] == thread["thread_id"]
        assert set(payload["external_msg_ids"]) == {"m_new1", "m_new2"}
        digest = svc._build_digest(sup, events)
        assert "type=routing_request" in digest and thread["thread_id"] in digest

        # 主 Superagent 执行路由：咨询建 auto 工单，同话题其余消息追加到同一工单
        routed = svc.route_thread_message(
            thread["thread_id"], "m_new1",
            new_ticket={"title": "[咨询] 新话题一", "kind": "question",
                        "summary": "新话题一", "workflow": "",
                        "instructions": "只查证并回答，不要修改代码或文档。",
                        "dispatch_policy": "auto", "source": "feishu",
                        "requester": "alice"})
        tid = routed["target_ticket_id"]
        routed2 = svc.route_thread_message(
            thread["thread_id"], "m_new2", ticket_id=tid)
        assert routed2["target_ticket_id"] == tid
        t = svc.get_ticket(tid)
        assert t["dispatch_policy"] == "auto"
        assert {i["text"] for i in t["inputs"]} == {"新话题一", "补充说明"}

        # 进程 Dispatcher 取到工单直接派给 worker
        stats = svc._dispatcher_once(force=True)
        assert any(x["ticket_id"] == tid for x in stats["dispatched"]), stats
        wid = svc.store.list_ticket_workers(tid)[0]["worker_id"]
        _wait_until(lambda: any(
            r.get("type") == "prompt" and "新话题一" in (r.get("text") or "")
            and "补充说明" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="consultation worker prompt")
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="consultation worker complete")
        assert not any("[Topic Router Task]" in (r.get("text") or "")
                       for r in _read_log(str(log_path)) if r.get("type") == "prompt")
    finally:
        svc.close()

def test_routing_request_not_duplicated_on_resubmit(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        bundle = _topic_bundle(
            sup["super_id"], "c8:m_fail",
            [("m_fail", "alice", "FAIL_PROMPT 无法自动路由", True)],
            chat_name="问题群", trigger="at_me")
        svc.submit_closed_topics(sup["super_id"], [bundle])
        svc.submit_closed_topics(sup["super_id"], [bundle])
        events = [e for e in svc.list_events(sup["super_id"])
                  if e["type"] == "routing_request"]
        assert len(events) == 1
        threads = svc.list_threads(sup["super_id"])
        assert len(threads) == 1
        msgs = svc.get_thread(threads[0]["thread_id"])["messages"]
        assert len(msgs) == 1 and msgs[0]["disposition"] == "needs_routing"
    finally:
        svc.close()

def test_topic_agent_output_parsing(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        text = ('```json\n{"decisions":['
                '{"message_id":"m1","action":"merge","topic_id":"tp1"},'
                '{"message_id":"m2","action":"new","title":"T","summary":"S"},'
                '{"message_id":"x","action":"ignore"}]}\n```')
        decisions = svc._parse_topic_agent_decisions(text, ["m1", "m2", "m3"])
        assert decisions["m1"]["action"] == "merge"
        assert decisions["m1"]["topic_id"] == "tp1"
        assert decisions["m2"]["title"] == "T" and decisions["m2"]["summary"] == "S"
        assert "m3" not in decisions and "x" not in decisions
        with pytest.raises(ValueError):
            svc._parse_topic_agent_decisions("not a json output", ["m1"])
    finally:
        svc.close()


def test_list_pending_actions_summary(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        ticket = svc.create_ticket(sid, title="等确认工单", dispatch_policy="confirm")
        svc.update_ticket(ticket["ticket_id"], status="waiting_human",
                          waiting_on="human", open_question="确认执行？")
        svc.store.create_worker("w-attn", sid, "待审批任务", "prompt", "fake",
                                str(tmp_path), conversation_id="conv-a",
                                status="needs_attention")
        svc.store.create_worker("w-fail", sid, "失败任务", "prompt", "fake",
                                str(tmp_path), status="failed")
        pending = svc.list_pending_actions(sid)
        assert pending["count"] == 2, pending
        assert pending["tickets"][0]["ticket_id"] == ticket["ticket_id"]
        assert pending["tickets"][0]["open_question"] == "确认执行？"
        assert [w["worker_id"] for w in pending["workers"]] == ["w-attn"]
        assert [w["worker_id"] for w in pending["failed_workers"]] == ["w-fail"]
    finally:
        svc.close()

def test_worker_completion_finalizes_ticket_and_emits_event(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        ticket = svc.create_ticket(sid, title="问答任务", instructions="回答 A",
                                   dispatch_policy="manual")
        tid = ticket["ticket_id"]
        svc.store.create_worker(
            "w-det1", sid, "问答任务", "请回答 A", "fake", str(tmp_path),
            conversation_id="conv-d1", status="completed", ticket_id=tid)
        svc.store.update_ticket(tid, status="working", active_worker_id="w-det1")
        emitted = svc._on_worker_finalized("w-det1", "completed", "答案完整", "", "ref1")
        assert emitted is True
        t = svc.get_ticket(tid)
        assert t["status"] == "ready" and t["waiting_on"] == "human"
        assert t["active_worker_id"] == ""
        assert any(d.get("type") == "worker_result" and d.get("worker_id") == "w-det1"
                   for d in t["deliverables"])
        events = [e for e in svc.list_events(sid)
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-det1"]
        assert len(events) == 1
        assert events[0]["payload"]["ticket_id"] == tid

        t2 = svc.create_ticket(sid, title="失败任务", dispatch_policy="manual")
        tid2 = t2["ticket_id"]
        svc.store.create_worker(
            "w-det2", sid, "失败任务", "FAIL_PROMPT", "fake", str(tmp_path),
            conversation_id="conv-d2", status="failed", ticket_id=tid2)
        svc.store.update_ticket(tid2, status="working", active_worker_id="w-det2")
        svc._on_worker_finalized("w-det2", "failed", "", "boom", "ref2")
        t2_after = svc.get_ticket(tid2)
        assert t2_after["status"] == "failed" and t2_after["waiting_on"] == "human"
        assert "boom" in t2_after["open_question"]
        failed_events = [e for e in svc.list_events(sid)
                         if e["type"] == "worker_failed" and e["worker_id"] == "w-det2"]
        assert len(failed_events) == 1
        assert failed_events[0]["payload"]["ticket_id"] == tid2
    finally:
        svc.close()


def _write_fake_send_cli(tmp_path, monkeypatch, log_name="send_log.jsonl"):
    script = tmp_path / "fake_lark_send.py"
    log_path = tmp_path / log_name
    lines = [
        "import json, os, sys",
        "args = sys.argv[1:]",
        "with open(os.environ['FAKE_SEND_LOG'], 'a', encoding='utf-8') as f:",
        "    f.write(json.dumps(args, ensure_ascii=False))",
        "    f.write(chr(10))",
        "if os.environ.get('FAKE_SEND_FAIL') == '1':",
        "    print('send failed', file=sys.stderr)",
        "    sys.exit(2)",
        "print(json.dumps({'ok': True, 'data': {'message_id': 'om_fake_1'}}))",
    ]
    script.write_text("\n".join(lines), encoding="utf-8")
    monkeypatch.setenv("FAKE_SEND_LOG", str(log_path))
    return json.dumps([sys.executable, str(script)]), log_path



def test_ticket_outbound_actions_sent_by_feishu_adapter(tmp_path, monkeypatch):
    send_cli, log_path = _write_fake_send_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        outbound_enabled=True, feishu_send_cli=send_cli)
    try:
        sid = sup["super_id"]
        svc.cfg.feishu_owner_chat_id = "oc_owner"
        monkeypatch.setenv("SUPERAGENT_FEISHU_CHAT_MAP", json.dumps({"7526": "oc_test"}))
        th = svc.register_thread(
            sid, "feishu", "tp-out", title="测试群",
            channel_ref={"chat_id": "7526", "chat_name": "测试群",
                         "message_id": "m-origin"})
        ticket = svc.create_ticket(sid, title="回复工单", dispatch_policy="manual",
                                   thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        svc.store.update_ticket(tid, reply_target={
            "chat_id": "7526", "chat_name": "测试群", "message_id": "m-origin"})
        r1 = svc.create_ticket_outbound(tid, "reply_other", "答案在这里")
        assert r1["action"]["target"]["chat_id"] == "7526"
        r2 = svc.create_ticket_outbound(tid, "notify_user", "请查看处理结果")
        assert r2["action"]["target"]["open_chat_id"] == "oc_owner"
        stats = svc.process_outbound_once()
        assert stats["sent"] == 2 and not stats["errors"], stats
        lines = [json.loads(x) for x in
                 log_path.read_text(encoding="utf-8").splitlines() if x.strip()]
        assert len(lines) == 2
        assert "--chat-id" in lines[0] and "oc_test" in lines[0]
        assert any("答案在这里" in str(x) for x in lines[0])
        assert "--chat-id" in lines[1] and "oc_owner" in lines[1]
        c0 = lines[0][lines[0].index("--text") + 1]
        c1 = lines[1][lines[1].index("--text") + 1]
        assert c0 == "【AI回复】答案在这里"
        assert c1 == "【AI回复】请查看处理结果"
        ticket_after = svc.get_ticket(tid)
        assert ticket_after["outbound_pending"] == 0
        assert all(a["status"] == "sent" and a["provider_message_id"] == "om_fake_1"
                   for a in ticket_after["outbound"])
        assert any(h["kind"] == "outbound_sent" for h in ticket_after["history"])
        assert is_outbound_echo(svc, "答案在这里")
        assert is_outbound_echo(svc, "【AI回复】答案在这里")

        monkeypatch.setenv("FAKE_SEND_FAIL", "1")
        svc.cfg.outbound_max_attempts = 1
        svc.create_ticket_outbound(tid, "ask_user", "需要你确认一下")
        stats2 = svc.process_outbound_once()
        assert stats2["dead"] == 1, stats2
        dead_events = [e for e in svc.list_events(sid) if e["type"] == "outbound_dead"]
        assert len(dead_events) == 1
        assert svc.get_ticket(tid)["outbound"][-1]["status"] == "dead"
    finally:
        svc.close()


def test_outbound_messages_marked_ai_reply_and_idempotent(tmp_path, monkeypatch):
    send_cli, log_path = _write_fake_send_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        outbound_enabled=True, feishu_send_cli=send_cli)
    try:
        sid = sup["super_id"]
        monkeypatch.setenv("SUPERAGENT_FEISHU_CHAT_MAP", json.dumps({"7526": "oc_test"}))
        ticket = svc.create_ticket(sid, title="外发标识", dispatch_policy="manual")
        tid = ticket["ticket_id"]
        svc.store.update_ticket(tid, reply_target={"chat_id": "7526"})
        svc.create_ticket_outbound(tid, "reply_other", "普通文本")
        svc.create_ticket_outbound(tid, "reply_other", markdown="**粗体内容**")
        svc.create_ticket_outbound(tid, "reply_other", "【AI回复】已带标识")
        stats = svc.process_outbound_once()
        assert stats["sent"] == 3 and not stats["errors"], stats
        lines = [json.loads(x) for x in
                 log_path.read_text(encoding="utf-8").splitlines() if x.strip()]
        contents = []
        for args in lines:
            flag = "--markdown" if "--markdown" in args else "--text"
            contents.append(args[args.index(flag) + 1])
        assert contents == [
            "【AI回复】普通文本",
            "【AI回复】**粗体内容**",
            "【AI回复】已带标识",
        ]
    finally:
        svc.close()


def test_topic_retention_and_closed_ticket_new_input_goes_routing_request(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False,
        adapter_aggregate_window_sec=0.0, topic_resolved_retention_sec=3600.0)
    try:
        sid = sup["super_id"]
        th = svc.register_thread(sid, "feishu", "tp-reopen", title="续聊话题")
        ticket = svc.create_ticket(sid, title="原任务", dispatch_policy="auto",
                                   thread_id=th["thread_id"])
        tid = ticket["ticket_id"]
        svc.store.create_worker(
            "w-re1", sid, "原任务", "prompt", "fake", str(tmp_path),
            conversation_id="conv-re1", status="completed", ticket_id=tid)
        svc.store.create_topic("tp-reopen", sid, chat_id="c9", chat_name="群",
                               title="续聊话题", status="handed")
        svc.store.update_topic("tp-reopen", ticket_id=tid, thread_ref_id=th["thread_id"])
        svc.store.add_topic_message("tp-reopen", "old-m", sender="alice",
                                    text="旧消息", dispatched=True)
        svc.store.update_ticket(tid, status="done", closed_at="2026-12-18T10:00:00")

        # 已完成工单的话题在保留期内不删
        res = svc.cleanup_topics(sid)
        assert res["closed_ticket"] == 0 and res["retained_closed"] == 1, res
        assert svc.store.get_topic("tp-reopen") is not None

        svc.store.add_topic_message("tp-reopen", "new-m", sender="alice",
                                    text="继续问一下", trigger="at_me",
                                    dispatched=False)
        svc.store.update_topic("tp-reopen", status="active",
                               last_active_at=time.strftime("%Y-%m-%dT%H:%M:%S"))
        flush = svc.flush_topic_handoffs(sid)
        assert flush["handed"] == 1, flush
        ticket_after = svc.get_ticket(tid)
        assert ticket_after["status"] == "done"
        assert "继续问一下" not in {i["text"] for i in ticket_after["inputs"]}
        thread_after = svc.get_thread(th["thread_id"])
        pending_msgs = [m for m in thread_after["messages"]
                        if m["text"] == "继续问一下"]
        assert pending_msgs and pending_msgs[0]["disposition"] == "needs_routing"
        events = [e for e in svc.list_events(sid) if e["type"] == "routing_request"]
        assert len(events) == 1

        continued = []
        monkeypatch.setattr(
            svc, "continue_worker",
            lambda wid, prompt="": (continued.append((wid, prompt)) or
                                    {"ok": True, "worker_id": wid}))
        stats = svc._dispatcher_once(force=True)
        assert not stats["dispatched"]
        assert not continued
    finally:
        svc.close()

def test_cleanup_keeps_topic_while_outbound_pending(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, outbound_enabled=True,
        topic_resolved_retention_sec=0.0)
    try:
        sid = sup["super_id"]
        ticket = svc.create_ticket(sid, title="待发工单", dispatch_policy="manual")
        tid = ticket["ticket_id"]
        svc.store.update_ticket(tid, status="done", closed_at="2020-01-01T00:00:00")
        svc.store.create_topic("tp-wait-out", sid, chat_id="c1", title="待发话题")
        svc.store.update_topic("tp-wait-out", ticket_id=tid)
        svc.create_ticket_outbound(tid, "reply_other", "回复内容",
                                   target={"open_chat_id": "oc_x"})
        res = svc.cleanup_topics(sid)
        assert res["closed_ticket"] == 0 and res["retained_closed"] == 1, res
        assert svc.store.get_topic("tp-wait-out") is not None
    finally:
        svc.close()


def test_topic_backfill_prior_same_sender_messages_into_new_topic(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, topic_backfill_enabled=True,
        topic_backfill_window_sec=7200.0, topic_backfill_gap_sec=1800.0)
    try:
        sid = sup["super_id"]
        base = time.time() - 1000.0

        def msg(mid, sender, text, trigger="", ct=0):
            return {"message_id": mid, "chat_id": "g1", "chat_name": "研发群",
                    "sender": sender, "from_id": sender, "text": text,
                    "trigger": trigger, "create_time": ct, "chat_type": 2}

        for mid, text in (("b1", "先同步下背景"), ("b2", "现在有个问题"),
                          ("b3", "具体情况是这样的")):
            res = svc.process_topic_messages(sid, [msg(mid, "alice", text)], now=base)
            assert res["ignored"] == 1, res
        anchor = msg("a1", "alice", "@我 帮我看下刚才的问题", trigger="at_me",
                     ct=int(base + 10))
        res2 = svc.process_topic_messages(sid, [anchor], now=base + 10)
        assert res2["created"] == 1 and res2["backfilled"] == 3, res2
        topic = _all_topics(svc, sid)[0]
        assert topic["title"]
        msgs = svc.store.list_topic_messages(topic["topic_id"])
        assert [m["message_id"] for m in msgs] == ["b1", "b2", "b3", "a1"]
        for mid in ("b1", "b2", "b3"):
            row = svc.store.get_recent_message(mid)
            assert row["status"] == "assigned" and row["topic_id"] == topic["topic_id"]
        assert not svc.store.get_recent_message("b1")["status"] == "unassigned"
    finally:
        svc.close()


def test_topic_backfill_llm_explicit_ids(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True, topic_backfill_enabled=True)
    try:
        sid = sup["super_id"]
        base = time.time() - 500.0
        svc.process_topic_messages(sid, [{
            "message_id": "b1", "chat_id": "g1", "chat_name": "研发群",
            "sender": "bob", "from_id": "bob", "text": "这是前提背景",
            "trigger": "", "create_time": int(base), "chat_type": 2}], now=base)
        monkeypatch.setattr(svc, "_run_topic_agent", lambda super_id, messages, candidates: {
            "a1": {"action": "new", "title": "带上下文的话题", "summary": "摘要",
                   "backfill_message_ids": ["b1", "missing-id"]}})
        res = svc.process_topic_messages(sid, [{
            "message_id": "a1", "chat_id": "g1", "chat_name": "研发群",
            "sender": "alice", "from_id": "alice", "text": "接着这个说",
            "trigger": "at_me", "create_time": int(base + 5), "chat_type": 2}],
            now=base + 5)
        assert res["created"] == 1 and res["backfilled"] == 1, res
        topic = _all_topics(svc, sid)[0]
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(topic["topic_id"])] == ["b1", "a1"]
        assert svc.store.get_recent_message("b1")["status"] == "assigned"
    finally:
        svc.close()


def test_feishu_adapter_buffers_messages_and_flushes_by_batch_size_or_wait(tmp_path, monkeypatch):
    cli, fixture = _write_larkbridge_test_cli(tmp_path, monkeypatch)
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        feishu_adapter_cli=cli, feishu_adapter_enabled=False,
        topic_agent_enabled=False, feishu_topic_batch_size=3,
        feishu_topic_batch_max_wait_sec=120.0)
    try:
        fixture.write_text(json.dumps({"nextSince": 5000, "items": [
            _feishu_msg("b1", "c1", "研发群", "u_a", "alice", "背景1", is_at_me=True),
            _feishu_msg("b2", "c1", "研发群", "u_a", "alice", "背景2"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r1 = svc.poll_feishu_once()
        assert r1["messages"] == 0 and r1["buffered"] == 2 and r1["flushed"] == 0, r1
        assert _all_topics(svc, sup["super_id"]) == []
        batch = svc.store.get_adapter_state("feishu", "topic_batch")
        assert [m["message_id"] for m in batch["items"]] == ["b1", "b2"]
        assert batch["first_at"] > 0

        fixture.write_text(json.dumps({"nextSince": 5010, "items": [
            _feishu_msg("b3", "c1", "研发群", "u_a", "alice", "背景3"),
        ]}, ensure_ascii=False), encoding="utf-8")
        r2 = svc.poll_feishu_once()
        assert r2["flushed"] == 3 and r2["messages"] == 3, r2
        assert r2["created"] == 1 and r2["merged"] == 2, r2
        assert r2["buffered"] == 0, r2
        topic = _all_topics(svc, sup["super_id"])[0]
        assert [m["message_id"] for m in
                svc.store.list_topic_messages(topic["topic_id"])] == ["b1", "b2", "b3"]
        assert svc.store.get_adapter_state("feishu", "topic_batch")["items"] == []

        # 不足条数但等待超时也会归类
        fixture.write_text(json.dumps({"nextSince": 5020, "items": [
            _feishu_msg("b4", "c2", "私聊", "u_b", "bob", "单独消息", chat_type=1),
        ]}, ensure_ascii=False), encoding="utf-8")
        r3 = svc.poll_feishu_once()
        assert r3["buffered"] == 1 and r3["flushed"] == 0, r3
        batch = svc.store.get_adapter_state("feishu", "topic_batch")
        batch["first_at"] = time.time() - 200
        svc.store.set_adapter_state("feishu", "topic_batch", batch)
        r4 = svc.poll_feishu_once()
        assert r4["flushed"] == 1 and r4["messages"] == 1, r4
        assert len(_all_topics(svc, sup["super_id"])) == 2
    finally:
        svc.close()


def test_topic_merges_across_chat_sources(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=False, adapter_aggregate_window_sec=300.0)
    try:
        sid = sup["super_id"]
        base = time.time() - 100.0
        msgs = [
            {"message_id": "m-dm", "chat_id": "dm1", "chat_name": "朱毅坤",
             "chat_type": 1, "sender": "朱毅坤", "from_id": "u_zhu",
             "text": "帮我看看 邮件超过数量是怎么处理的", "trigger": "dm",
             "create_time": int(base)},
            {"message_id": "m-grp-at", "chat_id": "g1", "chat_name": "总裁该吃饭了",
             "chat_type": 2, "sender": "朱毅坤", "from_id": "u_zhu",
             "text": "@刘伟傑 | 帮我看看 邮件超过数量是怎么处理的", "trigger": "at_me",
             "is_at_me": True, "create_time": int(base + 5)},
        ]
        res = svc.process_topic_messages(sid, msgs, now=base + 5)
        assert res["created"] == 1 and res["merged"] == 1, res
        topics = _all_topics(svc, sid)
        assert len(topics) == 1
        ms = svc.store.list_topic_messages(topics[0]["topic_id"])
        assert [m["message_id"] for m in ms] == ["m-dm", "m-grp-at"]
        assert {m["chat_id"] for m in ms} == {"dm1", "g1"}
    finally:
        svc.close()


def test_topic_llm_can_merge_different_chat_topic(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        topic_agent_enabled=True)
    try:
        sid = sup["super_id"]
        svc.store.create_topic(
            "tp-global", sid, chat_id="g1", chat_name="群", title="跨来源话题")
        svc.store.add_topic_message("tp-global", "old-g", sender="alice",
                                    text="历史消息", chat_id="g1", chat_name="群")
        seen_candidates = []

        def fake_agent(super_id, messages, candidates):
            seen_candidates.extend(candidates)
            return {"m-dm": {"action": "merge", "topic_id": "tp-global"}}

        monkeypatch.setattr(svc, "_run_topic_agent", fake_agent)
        res = svc.process_topic_messages(sid, [{
            "message_id": "m-dm", "chat_id": "dm1", "chat_name": "alice",
            "chat_type": 1, "sender": "alice", "from_id": "alice",
            "text": "继续这个话题", "trigger": "dm",
            "create_time": int(time.time())}])
        assert res["merged"] == 1 and res["created"] == 0, res
        assert any(c["topic_id"] == "tp-global" for c in seen_candidates)
        ms = svc.store.list_topic_messages("tp-global")
        assert [m["message_id"] for m in ms] == ["old-g", "m-dm"]
        assert len(_all_topics(svc, sid)) == 1
    finally:
        svc.close()


def test_hook_idle_notification_ignored_and_terminal_worker_not_flipped(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        transcript_home=str(tmp_path / "cb"))
    try:
        sid = sup["super_id"]
        ticket = svc.create_ticket(sid, title="已完成工单", dispatch_policy="manual")
        tid = ticket["ticket_id"]
        svc.store.create_worker(
            "w-b1", sid, "已完成任务", "p", "fake", str(tmp_path),
            conversation_id="conv-b1", status="completed", ticket_id=tid)
        completed_at = "2026-12-22T00:00:00"
        svc.store.update_worker("w-b1", status="completed", result="all done",
                                completed_at=completed_at)
        svc.store.update_ticket(tid, status="ready", waiting_on="human", open_question="")

        res = svc.hook_event({"session_id": "conv-b1", "event": "Notification",
                              "message": "CodeBuddy is waiting for your input",
                              "notification_type": "idle"})
        assert res["ok"] and res["ignored"] is True and not res.get("deduped")
        assert svc.get_worker("w-b1")["status"] == "completed"
        assert svc.get_worker("w-b1")["completed_at"] == completed_at
        assert svc.get_ticket(tid)["status"] == "ready"
        assert svc.get_ticket(tid)["waiting_on"] == "human"
        assert not any(e["type"] == "worker_needs_attention"
                       for e in svc.list_events(sid))

        res_cn = svc.hook_event({"session_id": "conv-b1", "event": "Notification",
                                 "message": "CodeBuddy 等待你的输入"})
        assert res_cn["ignored"] is True

        res_perm = svc.hook_event({
            "session_id": "conv-b1", "event": "Notification",
            "notification_type": "permission_request",
            "message": "CodeBuddy needs your permission"})
        assert res_perm["ok"] and res_perm["ignored"] is True
        assert svc.get_worker("w-b1")["status"] == "completed"
        assert svc.get_worker("w-b1")["completed_at"] == completed_at
        assert svc.get_ticket(tid)["status"] == "ready"
        events = svc.list_events(sid)
        assert not any(e["type"] == "worker_needs_attention" for e in events)
        assert any(e["type"] == "worker_event" and e["worker_id"] == "w-b1"
                   and e["payload"].get("notification_type") == "permission_request"
                   for e in events)
        res_approval = svc.hook_event({"session_id": "conv-b1", "event": "approval",
                                       "message": "approve?"})
        assert res_approval["ignored"] is True
        assert svc.get_worker("w-b1")["status"] == "completed"

        t2 = svc.create_ticket(sid, title="活跃工单", dispatch_policy="manual")
        tid2 = t2["ticket_id"]
        svc.store.create_worker(
            "w-b1b", sid, "活跃任务", "p", "fake", str(tmp_path),
            conversation_id="conv-b1b", status="running", ticket_id=tid2)
        svc.store.update_ticket(tid2, status="working", active_worker_id="w-b1b",
                                waiting_on="worker")
        res_active = svc.hook_event({
            "session_id": "conv-b1b", "event": "Notification",
            "notification_type": "permission_request",
            "message": "CodeBuddy needs your permission"})
        assert res_active["ok"] and not res_active.get("ignored")
        assert svc.get_worker("w-b1b")["status"] == "needs_attention"
        t2_after = svc.get_ticket(tid2)
        assert t2_after["status"] == "waiting_human"
        assert t2_after["waiting_on"] == "human"
        assert any(e["type"] == "worker_needs_attention" and e["worker_id"] == "w-b1b"
                   for e in svc.list_events(sid))
    finally:
        svc.close()


def test_closed_ticket_not_reopened_by_worker_lifecycle(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        ticket = svc.create_ticket(sid, title="关闭工单", dispatch_policy="manual")
        tid = ticket["ticket_id"]
        worker = svc.spawn_worker(sid, "first turn", ticket_id=tid)
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                    desc="first turn complete")
        assert svc.get_ticket(tid)["status"] == "ready"
        closed = svc.update_ticket(tid, status="done", note="closed")
        assert closed["status"] == "done"
        assert closed["waiting_on"] == "" and closed["open_question"] == ""
        closed_at = closed["closed_at"]
        events = [e for e in svc.list_events(sid)
                  if e["type"] == "worker_completed" and e["worker_id"] == wid]
        assert len(events) == 1

        svc.continue_worker(wid, "second turn")
        _wait_until(lambda: ("done: second turn" in svc.get_worker(wid)["result"]
                             and svc.get_worker(wid)["status"] == "completed"),
                    desc="second turn complete")
        after = svc.get_ticket(tid)
        assert after["status"] == "done"
        assert after["waiting_on"] == "" and after["open_question"] == ""
        assert after["closed_at"] == closed_at
        events = [e for e in svc.list_events(sid)
                  if e["type"] == "worker_completed" and e["worker_id"] == wid]
        assert len(events) == 2

        svc._ticket_on_worker_attention(wid, "needs help")
        assert svc.get_ticket(tid)["status"] == "done"

        cancelled_ticket = svc.create_ticket(sid, title="取消工单", dispatch_policy="manual")
        cid = cancelled_ticket["ticket_id"]
        svc.store.create_worker(
            "w-c2", sid, "c", "p", "fake", str(tmp_path), status="completed",
            ticket_id=cid)
        svc.update_ticket(cid, status="cancelled")
        svc._ticket_on_worker_started("w-c2")
        svc._ticket_on_worker_finalized("w-c2", "completed", "x", "")
        assert svc.get_ticket(cid)["status"] == "cancelled"
    finally:
        svc.close()


def test_hook_duplicate_stop_results_deduped(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        transcript_home=str(tmp_path / "cb"))
    try:
        sid = sup["super_id"]
        svc.store.create_worker(
            "w-b3", sid, "重复 Stop", "p", "fake", str(tmp_path),
            conversation_id="conv-b3", status="running")
        res = svc.hook_event({"session_id": "conv-b3", "event": "Stop",
                              "result": "最终结果：完成 A 和 B"})
        assert res["ok"] and not res.get("deduped")
        done = svc.get_worker("w-b3")
        assert done["status"] == "completed"
        completed_at = done["completed_at"]

        for ev, text in (("SubagentStop", "最终结果：完成 A 和 B  "),
                         ("Stop", "最终结果：完成 A 和 B"),
                         ("subagent_stop", "   ")):
            dup = svc.hook_event({"session_id": "conv-b3", "event": ev,
                                  "result": text})
            assert dup["deduped"] is True, (ev, text, dup)
        prefix_dup = svc.hook_event({"session_id": "conv-b3",
                                     "event": "SubagentStop",
                                     "result": "最终结果：完成 A"})
        assert prefix_dup["deduped"] is True
        assert svc.get_worker("w-b3")["completed_at"] == completed_at
        events = [e for e in svc.list_events(sid)
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-b3"]
        assert len(events) == 1

        svc.store.update_worker("w-b3", completed_at="2026-12-22T00:00:00")
        fresh = svc.hook_event({"session_id": "conv-b3", "event": "Stop",
                                "result": "全新的回合结果：完成 C 和 D 并提交"})
        assert fresh["ok"] and not fresh.get("deduped")
        events = [e for e in svc.list_events(sid)
                  if e["type"] == "worker_completed" and e["worker_id"] == "w-b3"]
        assert len(events) == 2
        assert svc.get_worker("w-b3")["completed_at"] != "2026-12-22T00:00:00"
    finally:
        svc.close()


def test_list_pending_actions_skips_stale_completed_attention(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        svc.store.create_worker(
            "w-stale", sid, "陈旧", "p", "fake", str(tmp_path),
            conversation_id="conv-stale", status="completed")
        svc.store.update_worker("w-stale", status="needs_attention",
                                completed_at="2026-12-22T00:00:00")
        svc.store.create_worker(
            "w-active", sid, "活跃", "p", "fake", str(tmp_path),
            conversation_id="conv-active", status="needs_attention")
        svc.store.create_worker(
            "w-inter", sid, "交互", "p", "fake", str(tmp_path),
            conversation_id="conv-inter", status="completed")
        svc.store.update_worker("w-inter", status="needs_attention",
                                completed_at="2026-12-22T00:00:00")
        svc._open_interaction("w-inter", "elicitation",
                              {"title": "选哪个", "kind": "elicitation"})

        pending = svc.list_pending_actions(sid)
        ids = [w["worker_id"] for w in pending["workers"]]
        assert "w-stale" not in ids
        assert "w-active" in ids
        assert "w-inter" in ids
        inter = next(w for w in pending["workers"] if w["worker_id"] == "w-inter")
        assert inter["pending_interactions"][0]["kind"] == "elicitation"
    finally:
        svc.close()


def test_update_ticket_closed_clears_waiting_fields(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False)
    try:
        sid = sup["super_id"]
        t = svc.create_ticket(sid, title="关闭清字段", dispatch_policy="manual")
        tid = t["ticket_id"]
        svc.update_ticket(tid, status="waiting_human", waiting_on="human",
                          open_question="确认？")
        done = svc.update_ticket(tid, status="done")
        assert done["status"] == "done"
        assert done["waiting_on"] == "" and done["open_question"] == ""

        t2 = svc.create_ticket(sid, title="取消清字段", dispatch_policy="manual")
        tid2 = t2["ticket_id"]
        svc.update_ticket(tid2, status="waiting_human", waiting_on="human",
                          open_question="卡住")
        cancelled = svc.update_ticket(tid2, status="cancelled", waiting_on="owner",
                                      open_question="显式保留")
        assert cancelled["status"] == "cancelled"
        assert cancelled["waiting_on"] == "owner"
        assert cancelled["open_question"] == "显式保留"

        t3 = svc.create_ticket(sid, title="close_ticket 清字段", dispatch_policy="manual")
        tid3 = t3["ticket_id"]
        svc.update_ticket(tid3, status="waiting_human", waiting_on="human",
                          open_question="q")
        closed = svc.close_ticket(tid3, status="done")
        assert closed["waiting_on"] == "" and closed["open_question"] == ""
    finally:
        svc.close()


def test_spawn_worker_retries_transient_errors(tmp_path, monkeypatch):
    import superagent.service as service_mod
    for idx, error in enumerate((
            "CodeBuddy IDE did not answer conversation/create",
            "Sandbox startup failed: exit 1")):
        with monkeypatch.context() as mp:
            case_dir = tmp_path / f"case{idx}"
            case_dir.mkdir()
            svc, _log_path = _make_service(
                case_dir, mp, dispatcher_enabled=False, auto_wake=False,
                worker_spawn_retries=1, worker_spawn_retry_backoff_sec=0.01)
            try:
                sup = svc.create_superagent("main")
                calls = []

                def fake_run_turn(**kwargs):
                    calls.append(kwargs)
                    if len(calls) == 1:
                        raise RuntimeError(error)
                    return {"result": "retry success", "session_id": "conv-retry-1",
                            "is_error": False, "cancelled": False}

                mp.setattr(service_mod, "run_turn", fake_run_turn)
                worker = svc.spawn_worker(sup["super_id"], "retry task")
                wid = worker["worker_id"]
                _wait_until(lambda: svc.get_worker(wid)["status"] == "completed",
                            desc="retried worker complete")
                w = svc.get_worker(wid)
                assert "retry success" in w["result"]
                assert len(calls) == 2
                events = svc.list_events(sup["super_id"])
                assert len([e for e in events
                            if e["type"] == "worker_completed" and e["worker_id"] == wid]) == 1
                assert not any(e["type"] == "worker_failed" and e["worker_id"] == wid
                               for e in events)
                assert svc.get_ticket(w["ticket_id"])["status"] == "ready"
            finally:
                svc.close()


def test_spawn_worker_does_not_retry_deterministic_error(tmp_path, monkeypatch):
    import superagent.service as service_mod
    svc, _log_path = _make_service(
        tmp_path, monkeypatch, dispatcher_enabled=False, auto_wake=False,
        worker_spawn_retries=1, worker_spawn_retry_backoff_sec=0.01)
    try:
        sup = svc.create_superagent("main")
        calls = []

        def fake_run_turn(**kwargs):
            calls.append(kwargs)
            raise RuntimeError("invalid model name")

        monkeypatch.setattr(service_mod, "run_turn", fake_run_turn)
        worker = svc.spawn_worker(sup["super_id"], "fail task")
        wid = worker["worker_id"]
        _wait_until(lambda: svc.get_worker(wid)["status"] == "failed",
                    desc="worker failed")
        assert len(calls) == 1
        assert "invalid model name" in svc.get_worker(wid)["error"]
    finally:
        svc.close()


def test_hook_script_forwards_notification_type(monkeypatch):
    import io
    from superagent import hook as hook_mod
    captured = {}

    class FakeResponse:
        def read(self):
            return b'{"ok": true}'

    def fake_urlopen(req, timeout=2):
        captured["url"] = req.full_url
        captured["payload"] = json.loads(req.data.decode("utf-8"))
        return FakeResponse()

    monkeypatch.setattr(hook_mod.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "session_id": "conv-hook-1",
        "hook_event_name": "Notification",
        "message": "CodeBuddy is waiting for your input",
        "notificationType": "idle",
    })))
    monkeypatch.setattr(sys, "argv", ["hook.py", "--url=http://127.0.0.1:9"])
    with pytest.raises(SystemExit) as exc:
        hook_mod.main()
    assert exc.value.code == 0
    assert captured["payload"]["conversation_id"] == "conv-hook-1"
    assert captured["payload"]["event"] == "Notification"
    assert captured["payload"]["notification_type"] == "idle"
    assert captured["url"].endswith("/api/hooks/event")


def _seed_stall_ticket(svc, sup, *, status="working", waiting_on="worker",
                       worker_status="running"):
    sid = sup["super_id"]
    svc.store.create_ticket(
        "t-stall-1", sid, "stall task", "task", "", "superagent", "",
        str(svc.default_cwd), status=status, dispatch_policy="manual")
    svc.store.update_ticket("t-stall-1", status=status, waiting_on=waiting_on,
                            active_worker_id="w-stall-1")
    svc.store.create_worker(
        "w-stall-1", sid, "stall worker", "task", "buddycn", str(svc.default_cwd),
        status="queued", ticket_id="t-stall-1")
    svc.store.update_worker("w-stall-1", status=worker_status)
    ticket = svc.store.get_ticket("t-stall-1")
    worker = svc.store.get_worker("w-stall-1")
    stamps = [ticket["updated_at"], ticket["created_at"],
              worker["updated_at"], worker["created_at"]]
    last_ts = max(datetime.fromisoformat(str(v)).timestamp() for v in stamps if v)
    return ticket, worker, last_ts


def test_stall_watchdog_alerts_once_and_wakes_superagent(tmp_path, monkeypatch):
    svc, log_path, sup = _create(
        tmp_path, monkeypatch, wake_debounce_sec=0.05, poll_interval_sec=0.05,
        stall_watchdog_sec=600, stall_alert_interval_sec=1800)
    try:
        _ticket, _worker, last_ts = _seed_stall_ticket(svc, sup)
        assert svc._stall_watchdog_once(now=last_ts + 599) == []
        now = last_ts + 700
        emitted = svc._stall_watchdog_once(now=now)
        assert len(emitted) == 1
        alerts = [e for e in svc.store.list_events(sup["super_id"])
                  if e["type"] == "stall_alert"]
        assert len(alerts) == 1
        payload = alerts[0]["payload"]
        assert payload["ticket_id"] == "t-stall-1"
        assert payload["worker_id"] == "w-stall-1"
        assert payload["worker_status"] == "running"
        assert payload["inactive_sec"] >= 600
        assert payload["last_activity_at"]
        assert "teammate" in payload["hint"]
        # 同一 stall episode 在 stall_alert_interval_sec 内只提醒一次
        assert svc._stall_watchdog_once(now=now) == []
        assert svc._stall_watchdog_once(now=now + 60) == []
        alerts = [e for e in svc.store.list_events(sup["super_id"])
                  if e["type"] == "stall_alert"]
        assert len(alerts) == 1
        # 经现有 digest 唤醒机制送达主 superagent
        _wait_until(lambda: any(
            r.get("type") == "prompt" and r.get("sessionId") == sup["conversation_id"]
            and "type=stall_alert" in (r.get("text") or "")
            and "ticket=t-stall-1" in (r.get("text") or "")
            for r in _read_log(str(log_path))), desc="stall_alert wake digest")
    finally:
        svc.close()


def test_stall_watchdog_resets_after_new_event_and_ticket_close(tmp_path, monkeypatch):
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, auto_wake=False, wake_debounce_sec=3600,
        stall_watchdog_sec=600, stall_alert_interval_sec=1800)
    try:
        svc.store.update_super(sup["super_id"], auto_wake=1)
        _ticket, _worker, last_ts = _seed_stall_ticket(svc, sup)
        now1 = last_ts + 700
        assert len(svc._stall_watchdog_once(now=now1)) == 1
        # 新事件推进活动基线：即使离上次告警不足 interval 也视为新 episode
        svc.store.add_event(sup["super_id"], "w-stall-1", "worker_event", "activity", {})
        last_ev = svc.store.last_event_at(sup["super_id"], exclude_types=("stall_alert",))
        assert last_ev
        ev_ts = datetime.fromisoformat(last_ev).timestamp()
        now2 = ev_ts + 700
        assert len(svc._stall_watchdog_once(now=now2)) == 1
        alerts = [e for e in svc.store.list_events(sup["super_id"])
                  if e["type"] == "stall_alert"]
        assert len(alerts) == 2
        assert alerts[-1]["payload"]["last_activity_at"] == last_ev
        # 关闭工单后重置且不再告警
        svc.store.update_ticket("t-stall-1", status="done")
        assert svc._stall_watchdog_once(now=now2 + 700) == []
        assert len([e for e in svc.store.list_events(sup["super_id"])
                    if e["type"] == "stall_alert"]) == 2
    finally:
        svc.close()


def test_stall_watchdog_ignores_waiting_human_and_active_turn(tmp_path, monkeypatch):
    from superagent.acp_runner import AcpTurn
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, auto_wake=False, wake_debounce_sec=3600,
        stall_watchdog_sec=600)
    try:
        svc.store.update_super(sup["super_id"], auto_wake=1)
        _ticket, _worker, last_ts = _seed_stall_ticket(
            svc, sup, status="waiting_human", waiting_on="human", worker_status="idle")
        now = last_ts + 700
        assert svc._stall_watchdog_once(now=now) == []
        # waiting_on=human 不告警
        svc.store.update_ticket("t-stall-1", status="working", waiting_on="human")
        svc.store.update_worker("w-stall-1", status="idle")
        assert svc._stall_watchdog_once(now=now + 700) == []
        # service._turns 中正在驱动的 worker 不算停滞
        svc.store.update_ticket("t-stall-1", status="working", waiting_on="worker")
        svc.store.update_worker("w-stall-1", status="running")
        svc._turns["w-stall-1"] = AcpTurn()
        try:
            assert svc._stall_watchdog_once(now=now + 700) == []
        finally:
            svc._turns.pop("w-stall-1", None)
        # 关闭工单 / 无活跃工单不告警
        svc.store.update_ticket("t-stall-1", status="done")
        assert svc._stall_watchdog_once(now=now + 700) == []
        svc.store.update_worker("w-stall-1", status="completed")
        assert svc._stall_watchdog_once(now=now + 1400) == []
        assert not [e for e in svc.store.list_events(sup["super_id"])
                    if e["type"] == "stall_alert"]
    finally:
        svc.close()


def test_stall_watchdog_disabled_and_config_defaults(tmp_path, monkeypatch):
    monkeypatch.delenv("SUPERAGENT_STALL_WATCHDOG_SEC", raising=False)
    monkeypatch.delenv("SUPERAGENT_STALL_ALERT_INTERVAL_SEC", raising=False)
    cfg = Config.from_env(data_dir=str(tmp_path / "d"), cwd=str(tmp_path))
    assert cfg.stall_watchdog_sec == 600.0
    assert cfg.stall_alert_interval_sec == 1800.0
    monkeypatch.setenv("SUPERAGENT_STALL_WATCHDOG_SEC", "0")
    monkeypatch.setenv("SUPERAGENT_STALL_ALERT_INTERVAL_SEC", "60")
    cfg = Config.from_env(data_dir=str(tmp_path / "d"), cwd=str(tmp_path))
    assert cfg.stall_watchdog_sec == 0.0
    assert cfg.stall_alert_interval_sec == 60.0
    svc, _log_path, sup = _create(
        tmp_path, monkeypatch, auto_wake=False, wake_debounce_sec=3600,
        stall_watchdog_sec=0, stall_alert_interval_sec=1800)
    try:
        svc.store.update_super(sup["super_id"], auto_wake=1)
        _ticket, _worker, last_ts = _seed_stall_ticket(svc, sup)
        assert svc._stall_watchdog_once(now=last_ts + 5000) == []
        assert not [e for e in svc.store.list_events(sup["super_id"])
                    if e["type"] == "stall_alert"]
    finally:
        svc.close()
