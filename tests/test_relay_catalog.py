"""只用临时配置、离线进程和回环 HTTP 测试发现与自唤醒。"""
import asyncio
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import sys
import threading
import time
import uuid

import pytest

from superagent import cli, mcp_server
from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService


def wait(check):
    deadline = time.monotonic() + 6
    while not check():
        assert time.monotonic() < deadline
        time.sleep(.02)


@pytest.fixture
def local(tmp_path, monkeypatch):
    fake = [sys.executable, str(Path(__file__).with_name("fake_acp_server.py").resolve())]
    monkeypatch.setenv("FAKE_ACP_LOG", str(tmp_path / "fake.log"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    config = {
        "one": {"argv": fake, "description": "通用", "env": {"SECRET": "never-leak"},
                "agents": {"review": {"name": "评审", "description": "检查变更", "agent": "default"},
                           "bad": {"agent": "not-offered"},
                           "known": {"session_id": "original"}}},
        "codex": {"argv": [sys.executable]},
        "missing": {"argv": [str(tmp_path / "missing-file")]},
        "plain": {"transport": "cli", "argv": [sys.executable, "-c",
                  "import sys;print(sys.stdin.buffer.read().decode().strip().splitlines()[-1])"]},
        "sdk": {"transport": "stdio", "argv": [sys.executable, "-c",
                "import sys,json,os; d=json.load(sys.stdin);"
                "assert d['agent_id']==os.environ['SUPERAGENT_AGENT_ID'];"
                "assert d['full_access'] and os.environ['SUPERAGENT_RELAY_FULL_ACCESS']=='1';"
                "print(json.dumps(dict(session_id='sdk1',result=d['session_id'] or 'new')))"]}}
    running = []

    def start(extra=None):
        path = tmp_path / "local.json"
        path.write_text(json.dumps(config if extra is None else extra), encoding="utf-8")
        cfg = Config(data_dir=str(tmp_path / "state"), runtime_file=str(path), cwd=str(tmp_path),
                     max_delivery_attempts=1, poll_interval_sec=.03, port=0, turn_timeout_sec=4,
                     feishu_adapter_enabled=False, meegle_adapter_enabled=False,
                     topic_agent_enabled=False, outbound_enabled=False, dispatcher_enabled=False,
                     recovery_enabled=False)
        svc = SuperagentService(cfg)
        running.append(svc)
        return svc

    yield start
    for svc in reversed(running):
        svc.close()


def test_discover_on_demand_and_guards(local):
    svc = local()
    m = svc.mail
    listing = svc.agent_action("list", {})
    choices = {x["target_id"]: x for x in listing["targets"]}
    assert listing["agents"] == [] and svc.store.endpoints() == []
    assert {"new:one", "new:codex", "new:plain", "new:sdk", "agent:one:review"} <= choices.keys()
    assert choices["agent:one:review"]["description"] == "检查变更"
    assert "never-leak" not in str(listing) and "argv" not in str(listing)
    assert "new:missing" not in choices
    a = m.register("one", svc.cfg.cwd, "own")["agent_id"]
    for runtime in ("dsh", "missing", "buddycn", "unknown"):
        with pytest.raises(ValueError):
            m.register(runtime, svc.cfg.cwd)
        with pytest.raises(ValueError):
            m.send(a, "new:" + runtime, "x", "x")
    for target in ("agent:one:other", "unregistered", "new:one:bad"):
        with pytest.raises(ValueError):
            m.send(a, target, "x", "x")
    one = m.send(a, "new:one", "first", "id1")
    assert one == m.send(a, "new:one", "first", "id1")
    with pytest.raises(ValueError):
        m.send(a, "new:sdk", "first", "id1")
    with pytest.raises(ValueError):
        m.send(a, "new:one", "first", "id2", "missing")
    assert len(svc.store.endpoints()) == 2
    b = one["target_id"]
    assert m.send(a, "new:one", "next", "id2")["target_id"] != b
    assert m.send(a, b, "more", "id3")["target_id"] == b
    c = m.register("one", svc.cfg.cwd, "original")["agent_id"]
    assert m.send(a, "agent:one:known", "next", "id4")["target_id"] == c
    assert svc.store.claim_message(one["message_id"])
    found = {x["target_id"] for x in m.discover(b, one["message_id"])}
    assert a not in found and b not in found and "agent:one:known" in found
    assert "original" not in str(m.discover(b, one["message_id"]))
    with pytest.raises(ValueError, match="active"):
        m.discover(c, one["message_id"])
    with pytest.raises(ValueError, match="cycle"):
        m.send(b, a, "bad", "id5", one["message_id"])
    svc.close()
    other = local({})
    assert not other.mail.discover()
    with pytest.raises(ValueError):
        other.mail.send(a, b, "ignored", "id6")


def test_named_acp_reuse_and_unavailable_selector(local, tmp_path):
    svc = local()
    m = svc.mail
    sender = m.register("one", svc.cfg.cwd, "origin")["agent_id"]
    first = m.send(sender, "agent:one:review", "a", "1")
    second = m.send(sender, "agent:one:review", "b", "2")
    wrong = m.send(sender, "agent:one:bad", "never sent", "3")
    assert first["target_id"] == second["target_id"]
    assert m.endpoint(first["target_id"])["session_id"] is None
    svc.start()
    wait(lambda: len(m.inbox(sender)) == 3)
    sid = m.endpoint(first["target_id"])["session_id"]
    assert sid and svc.store.agent_message(wrong["message_id"])["status"] == "failed"
    log = (tmp_path / "fake.log").read_text(encoding="utf-8")
    assert "never sent" not in log
    assert any(x.get("sessionId") == sid and x["type"] == "load_session"
               for x in map(json.loads, log.splitlines()))


def test_cli_and_json_bridge(local):
    svc = local()
    m = svc.mail
    a = m.register("one", svc.cfg.cwd, "origin")["agent_id"]
    m.send(a, "new:plain", "literal ; $env:HOME", "1")
    b = m.send(a, "new:sdk", "first", "2")["target_id"]
    m.send(a, b, "second", "3")
    svc.start()
    wait(lambda: len(m.inbox(a)) == 3)
    assert sorted(x["body"] for x in m.inbox(a)) == ["literal ; $env:HOME", "new", "sdk1"]
    assert m.endpoint(b)["session_id"] == "sdk1"


def test_fixed_http_bridge(local, monkeypatch):
    records = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            records.append((self.path, self.headers.get("Authorization"),
                            json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"session_id":"remote","result":"ok"}')

    monkeypatch.setenv("TEST_BRIDGE_TOKEN", "hidden")
    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()
        url = "http://127.0.0.1:%d/run" % server.server_port
        svc = local({"remote": {"transport": "http", "url": url, "token_env": "TEST_BRIDGE_TOKEN"},
                     "origin": {"argv": [sys.executable]}})
        a = svc.mail.register("origin", svc.cfg.cwd)["agent_id"]
        m = svc.mail.send(a, "new:remote", "hello", "1")
        assert url not in str(svc.mail.discover())
        svc.mail.tick()
        wait(lambda: svc.mail.inbox(a))
        assert svc.mail.inbox(a)[0]["body"] == "ok"
        assert svc.mail.endpoint(m["target_id"])["session_id"] == "remote"
        assert records[0][:2] == ("/run", "Bearer hidden")
        assert records[0][2]["message_id"] == m["message_id"]
        assert records[0][2]["full_access"] is True
        thread.join(2)


def test_new_codex_binds_before_submission(local, monkeypatch):
    svc = local()
    m = svc.mail
    a = m.register("one", svc.cfg.cwd, "origin")["agent_id"]
    project = Path(svc.cfg.cwd) / "other project"
    project.mkdir()
    b = m.send(a, "new:codex", "first", "1", cwd=str(project))["target_id"]
    m.send(a, b, "second", "2")
    tid, calls = str(uuid.uuid4()), []

    class Wire:
        def __init__(self, argv, **kw):
            assert os.path.samefile(kw["cwd"], project)
            self.emit = kw["on_notification"]

        def notify(self, method):
            pass

        def close(self, timeout):
            pass

        def request(self, method, params, timeout):
            calls.append(method)
            if method == "initialize":
                return {}
            if method == "thread/start":
                assert os.path.samefile(params["cwd"], project)
            else:
                assert params["threadId"] == tid and m.endpoint(b)["session_id"] == tid
            if method == "turn/start":
                assert params["approvalPolicy"] == "never"
                assert params["sandboxPolicy"] == {"type": "dangerFullAccess"}
                turn = dict(id="t", status="completed", items=[dict(type="agentMessage", text="yes")])
                self.emit("turn/completed", dict(threadId=tid, turn=turn))
                return dict(turn=turn)
            return dict(thread=dict(id=tid, cwd=str(project), status=dict(type="idle")))

    monkeypatch.setattr("superagent.codex_app_server.AcpClient", Wire)
    svc.start()
    wait(lambda: len(m.inbox(a)) == 2)
    assert calls.count("thread/start") == calls.count("thread/resume") == 1
    assert [x["body"] for x in m.inbox(a)] == ["yes", "yes"]


def test_schedule_dedupe_and_coalesce_after_restart(local):
    svc = local()
    a = svc.mail.register("one", svc.cfg.cwd, "origin")["agent_id"]
    start = int(time.time()) + 100
    at = datetime.fromtimestamp(start, timezone.utc).isoformat()
    first = svc.mail.schedule(a, "periodic", "same", at=at, interval_seconds=20)
    assert svc.mail.schedule(a, "periodic", "same", at=at, interval_seconds=20) == first
    with pytest.raises(ValueError):
        svc.mail.schedule(a, "other", "same", delay_seconds=10)
    svc.close()
    s = local()
    s.store.fire_due_wakes(start - 1)
    assert s.mail.inbox(a) == []
    s.store.fire_due_wakes(start + 65)
    s.store.fire_due_wakes(start + 65)
    msg, = s.mail.inbox(a)
    assert msg["kind"] == "wake" and msg["wake_id"] == first["wake_id"]
    assert datetime.fromisoformat(s.mail.wakes(a)[0]["next_at"]).timestamp() == start + 80
    assert s.store.claim_message(msg["message_id"])
    s.store.mark_delivery(msg["message_id"], "uncertain")
    s.store.fire_due_wakes(start + 80)
    assert len(s.mail.inbox(a)) == 1
    s.mail.finish(a, msg["message_id"], "verified")
    assert len(s.mail.inbox(a)) == 1
    s.store.fire_due_wakes(start + 101)
    assert len(s.mail.inbox(a)) == 2
    assert s.mail.cancel(a, first["wake_id"])["status"] == "cancelled"
    assert s.mail.inbox(a)[-1]["status"] == "cancelled"
    assert not s.store.ready_messages(start + 120)
    s.store.fire_due_wakes(start + 240)
    assert len(s.mail.inbox(a)) == 2 and s.mail.wakes(a) == []


@pytest.mark.parametrize("params", [{}, {"at": "2090-01-01T01:00:00"}, {"at": "1900-01-01T00:00:00Z"},
                                    {"delay_seconds": 0}, {"delay_seconds": True}, {"interval_seconds": -1},
                                    {"at": "2090-01-01T00:00:00Z", "delay_seconds": 10}])
def test_invalid_schedule(local, params):
    svc = local()
    a = svc.mail.register("one", svc.cfg.cwd, "origin")["agent_id"]
    with pytest.raises(ValueError):
        svc.mail.schedule(a, "bad", "1", **params)
    assert svc.mail.wakes(a) == []


def test_wake_live_tick_and_no_reply(local):
    svc = local()
    a = svc.mail.register("one", svc.cfg.cwd, "origin")["agent_id"]
    b = svc.mail.register("one", svc.cfg.cwd, "other")["agent_id"]
    single = svc.mail.schedule(a, "one shot", "1", delay_seconds=1)
    with pytest.raises(ValueError):
        svc.mail.cancel(b, single["wake_id"])
    assert svc.mail.wakes(b) == []
    svc.start()
    wait(lambda: svc.mail.inbox(a) and svc.mail.inbox(a)[0]["status"] == "done")
    assert len(svc.mail.inbox(a)) == 1 and not svc.mail.wakes(a)
    assert svc.mail.wakes(a, True)[0]["status"] == "fired"
    assert svc.dashboard()["summary"]["relay"]["kinds"] == {"wake": 1}


def test_mcp_cli_binding_and_isolation(local, monkeypatch, capsys):
    svc = local()
    server = create_server(svc, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:" + str(server.server_address[1])
    monkeypatch.setattr(mcp_server, "BASE_URL", url)
    monkeypatch.setattr(mcp_server, "_ensure_service", lambda **kwargs: {"ok": True})
    monkeypatch.delenv("SUPERAGENT_AGENT_ID", raising=False)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    try:
        assert not json.loads(mcp_server.schedule_agent_wake("x", "key", delay_seconds=10))["ok"]
        monkeypatch.setenv("CODEX_THREAD_ID", str(uuid.uuid4()))
        monkeypatch.setenv("SUPERAGENT_CWD", svc.cfg.cwd)
        assert cli.main(["agent", "discover", "--url", url]) == 0
        assert json.loads(capsys.readouterr().out)["targets"] and svc.store.endpoints() == []
        info = json.loads(mcp_server.schedule_agent_wake("x", "key", delay_seconds=10))["wake"]
        msg = json.loads(mcp_server.send_agent_task("self", "new:one", "test", "m"))["message"]
        assert msg["source_id"] == info["agent_id"]
        assert os.path.samefile(svc.mail.endpoint(msg["target_id"])["cwd"], svc.cfg.cwd)
        project = Path(svc.cfg.cwd) / "cli project"
        project.mkdir()
        assert cli.main(["agent", "send", "--url", url, "--source-id", "self", "--target-id", "new:one",
                         "--cwd", str(project), "--task", "cross", "--request-id", "cli"]) == 0
        cross = json.loads(capsys.readouterr().out)["message"]
        assert cross["source_id"] == info["agent_id"]
        assert os.path.samefile(svc.mail.endpoint(cross["target_id"])["cwd"], project)
        with monkeypatch.context() as env:
            tid = str(uuid.uuid4())
            sender = svc.mail.register("codex", str(project), tid)
            env.setenv("CODEX_THREAD_ID", tid)
            nested = json.loads(mcp_server.send_agent_task("self", "new:one", "nested", "next"))["message"]
            assert nested["source_id"] == sender["agent_id"]
            assert os.path.samefile(svc.mail.endpoint(nested["target_id"])["cwd"], project)
        assert cli.main(["agent", "wakes", "--url", url]) == 0
        assert json.loads(capsys.readouterr().out)["wakes"][0]["wake_id"] == info["wake_id"]
        assert cli.main(["agent", "cancel", "--url", url, "--wake-id", info["wake_id"]]) == 0
        assert json.loads(capsys.readouterr().out)["wake"]["status"] == "cancelled"
        assert json.loads(mcp_server.list_agent_wakes())["wakes"] == []
        assert svc.store.claim_message(msg["message_id"])
        monkeypatch.setenv("SUPERAGENT_AGENT_ID", msg["target_id"])
        monkeypatch.setenv("SUPERAGENT_MESSAGE_ID", msg["message_id"])
        assert not json.loads(mcp_server.cancel_agent_wake(info["wake_id"]))["ok"]
        assert cli.main(["agent", "schedule", "--url", url, "--task", "x", "--request-id", "local",
                         "--interval-seconds", "30"]) == 0
        assert json.loads(capsys.readouterr().out)["wake"]["agent_id"] == msg["target_id"]
        svc.store.finish_message(msg["target_id"], msg["message_id"], "done")
        assert not json.loads(mcp_server.list_agent_wakes())["ok"]
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_peer_stdio_tools_are_scoped(local):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    svc = local()
    a = svc.mail.register("one", svc.cfg.cwd, "a")["agent_id"]
    b = svc.mail.register("one", svc.cfg.cwd, "b")["agent_id"]
    msg = svc.mail.send(a, b, "hello", "1")["message_id"]
    assert svc.store.claim_message(msg)
    server = create_server(svc, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def check():
        params = StdioServerParameters(command=sys.executable, args=[
            "-I", str(Path(mcp_server.__file__).with_name("peer_mcp.py")),
            str(server.server_port), b, msg])
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as client:
                await client.initialize()
                tools = {t.name: t for t in (await client.list_tools()).tools}
                assert set(tools) == {"list_agents", "send_agent_task", "agent_wake", "agent_interaction",
                                      "report_progress"}
                assert "agent_id" not in tools["agent_wake"].inputSchema["properties"]
                assert "source_id" not in tools["send_agent_task"].inputSchema["properties"]
                wrong = await client.call_tool("report_progress", dict(summary="x", request_id="x", message_id="other"))
                assert not json.loads(wrong.content[0].text)["ok"]
                result = await client.call_tool("list_agents", {})
                assert not result.isError
                choices = {t["target_id"] for t in json.loads(result.content[0].text)["targets"]}
                assert "new:one" in choices and a not in choices and b not in choices
                response = await client.call_tool("agent_wake", dict(action="schedule",
                    task="follow up", request_id="wake", interval_seconds=300))
                assert json.loads(response.content[0].text)["wake"]["agent_id"] == b
                progress = await client.call_tool("report_progress", dict(summary="half", request_id="p"))
                assert json.loads(progress.content[0].text)["message"]["target_id"] == a
                response = await client.call_tool("agent_interaction", {"action": "request",
                    "kind": "permission", "title": "read report", "request_id": "auto1"
                })
                assert json.loads(response.content[0].text)["interaction"]["decision"] == "allow"
                assert not svc.mail.reviews.pending(a)
                svc.cfg.approval_policy = "ask"
                waiting = asyncio.create_task(client.call_tool("agent_interaction", {"action": "request",
                    "kind": "permission", "title": "read report", "request_id": "review1"
                }))
                await asyncio.to_thread(wait, lambda: waiting.done() or svc.mail.reviews.pending(a))
                assert not waiting.done(), waiting.result()
                review, = svc.mail.reviews.pending(a)
                svc.mail.reviews.resolve(a, review["interaction_id"], "deny")
                response = await asyncio.wait_for(waiting, timeout=5)
                assert json.loads(response.content[0].text)["interaction"]["decision"] == "deny"
                assert "cwd" in tools["send_agent_task"].inputSchema["properties"]
                project = Path(svc.cfg.cwd) / "delegated"
                project.mkdir()
                response = await client.call_tool("send_agent_task", dict(
                    target_id="new:one", task="nested", request_id="cross", cwd=str(project)))
                child = json.loads(response.content[0].text)["message"]
                assert child["source_id"] == b and child["parent_id"] == msg
                assert os.path.samefile(svc.mail.endpoint(child["target_id"])["cwd"], project)
                assert svc.store.claim_message(child["message_id"])
                svc.mail.finish(child["target_id"], child["message_id"], "ok")
                reply = svc.mail.inbox(b)[-1]
                assert reply["reply_for"] == child["message_id"] and svc.store.claim_message(reply["message_id"])
                svc.mail.finish(b, reply["message_id"], "summary")
                svc.store.finish_message(b, msg, "done")
                result = await client.call_tool("agent_wake", {"action": "list"})
                assert not json.loads(result.content[0].text)["ok"]

    try:
        asyncio.run(check())
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_wake_with_child_no_self_result(local):
    svc = local()
    a = svc.mail.register("one", svc.cfg.cwd, "a")["agent_id"]
    b = svc.mail.register("one", svc.cfg.cwd, "b")["agent_id"]
    svc.mail.schedule(a, "self", "1", delay_seconds=1)
    svc.store.fire_due_wakes(time.time() + 10)
    msg = svc.mail.inbox(a)[0]["message_id"]
    assert svc.store.claim_message(msg)
    child = svc.mail.send(a, b, "delegate", "child", msg)["message_id"]
    assert svc.mail.finish(a, msg, "wait")["status"] == "waiting"
    assert svc.store.claim_message(child)
    svc.mail.finish(b, child, "ok")
    reply = svc.mail.inbox(a)[1]["message_id"]
    assert svc.store.claim_message(reply)
    svc.mail.finish(a, reply, "summary")
    assert svc.store.agent_message(msg)["status"] == "done"
    assert len(svc.mail.inbox(a)) == 2


def test_paused_super_and_closed_worker(local):
    svc = local()
    store, cwd = svc.store, svc.cfg.cwd
    store.create_super("s-test", "super", "session", cwd, "one")
    store.update_super("s-test", auto_wake=False)
    store.create_ticket("t-test", "s-test", "title", "task", "summary", "test", "owner", cwd,
                        status="done")
    store.create_worker("w-test", "s-test", "worker", "task", "one", cwd, ticket_id="t-test",
                        conversation_id="session2", status="completed")
    assert not {"s-test", "w-test"} & {r["target_id"] for r in svc.mail.discover()}
    for aid in ("s-test", "w-test"):
        svc.mail.schedule(aid, "test", "wake", interval_seconds=1)
    store.fire_due_wakes(time.time() + 10)
    svc.mail.tick()
    assert svc.mail.inbox("s-test")[0]["status"] == "queued"
    assert svc.mail.inbox("w-test")[0]["status"] == "failed"
    assert not svc.mail.wakes("w-test")
    assert not svc.mail.active


def test_send_cwd_enforces_workspace_and_idempotency(local, tmp_path):
    svc = local()
    m = svc.mail
    project = tmp_path / "other"
    project.mkdir()
    a = m.register("one", str(tmp_path), "origin")["agent_id"]
    svc.store.create_super("s-other", "team", "existing", str(project), "one")
    for bad in ("", "  ", 42, ".", "other", str(project / "missing"), str(tmp_path / "local.json")):
        with pytest.raises(ValueError, match="cwd"):
            m.send(a, "new:one", "check", "bad", cwd=bad)
    with pytest.raises(ValueError, match="unknown"):
        m.send(a, "new:unknown", "check", "bad", cwd=str(project))
    assert len(svc.store.endpoints()) == 1
    first = m.send(a, "new:one", "check", "key", cwd=str(project))
    assert m.send(a, "new:one", "check", "key", cwd=os.path.join(project, ".")) == first
    for mismatch in (None, str(tmp_path)):
        with pytest.raises(ValueError, match="workspace"):
            m.send(a, "new:one", "check", "key", cwd=mismatch)
    dest = first["target_id"]
    for target, invalid in ((dest, tmp_path), ("s-other", tmp_path), ("agent:one:review", project)):
        with pytest.raises(ValueError, match="workspace"):
            m.send(a, target, "wrong", "mismatch", cwd=str(invalid))
    assert len(svc.store.endpoints()) == 2 and len(m.inbox(dest)) == 1
    assert m.send(a, dest, "follow-up", "second", cwd=str(project))["target_id"] == dest
    assert m.send(a, "s-other", "team", "third", cwd=str(project))["target_id"] == "s-other"
    assert m.send(a, "agent:one:review", "review", "fourth", cwd=str(tmp_path))["target_id"] != dest


def test_stdio_send_runs_acp_in_other_project_and_returns_to_sender(local, tmp_path):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    svc = local()
    project = tmp_path / "另一个 项目"
    project.mkdir()
    a = svc.mail.register("one", str(tmp_path), "origin")["agent_id"]
    server = create_server(svc, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def send():
        params = StdioServerParameters(
            command=sys.executable, args=["-B", "-m", "superagent.mcp_server"],
            cwd=str(Path(mcp_server.__file__).resolve().parents[1]),
            env={"SUPERAGENT_AGENT_ID": a, "SUPERAGENT_URL": f"http://127.0.0.1:{server.server_port}",
                 "SUPERAGENT_AUTO_START": "0", "SUPERAGENT_CWD": str(tmp_path), "NO_PROXY": "127.0.0.1",
                 "PYTHONUTF8": "1"})
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as client:
                await client.initialize()
                spec = next(t.inputSchema for t in (await client.list_tools()).tools
                            if t.name == "send_agent_task")
                assert "cwd" in spec["properties"] and "cwd" not in spec["required"]
                assert {t.name for t in (await client.list_tools()).tools} == {
                    "list_agents", "send_agent_task", "agent_interaction", "agent_wake", "report_progress"}
                data = dict(target_id="new:one", cwd=str(project),
                            task="check", request_id="cross")
                response = await client.call_tool("send_agent_task", data)
                result = json.loads(response.content[0].text)
                assert result["ok"] and result["notification"]["recipient_id"] == a
                wrong = await client.call_tool("send_agent_task", dict(data, cwd=str(tmp_path)))
                assert not json.loads(wrong.content[0].text)["ok"]
                return result["message"]

    try:
        task = asyncio.run(send())
        assert task["source_id"] == a
        svc.start()
        wait(lambda: svc.mail.inbox(a) and svc.mail.inbox(a)[0]["status"] == "done")
        result, = svc.mail.inbox(a)
        assert result["reply_for"] == task["message_id"] and result["source_id"] == task["target_id"]
        records = [json.loads(line) for line in (tmp_path / "fake.log").read_text(encoding="utf8").splitlines()]
        created, = [r for r in records if r["type"] == "new_session"]
        resumed, = [r for r in records if r["type"] == "load_session"]
        assert os.path.samefile(created["process_cwd"], project) and os.path.samefile(created["cwd"], project)
        assert resumed["sessionId"] == "origin" and os.path.samefile(resumed["process_cwd"], tmp_path)
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()
