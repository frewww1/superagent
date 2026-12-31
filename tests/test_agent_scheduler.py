"""Local-only tests for agent routing. No installed runtime or user service is called."""
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import pytest

from superagent import cli
from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService


def wait_for(check):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(.025)
    raise AssertionError("delivery did not reach expected state")


@pytest.fixture
def svc(tmp_path, monkeypatch):
    fake = [sys.executable, str(Path(__file__).resolve().with_name("fake_acp_server.py"))]
    monkeypatch.setenv("SUPERAGENT_ACP_CMD", json.dumps(fake))
    monkeypatch.setenv("FAKE_ACP_LOG", str(tmp_path / "fake.log"))
    runtimes = tmp_path / "runtimes.json"
    runtimes.write_text(json.dumps({name: {"argv": fake} for name in ("dsh", "codebuddy", "custom")}))
    cfg = Config(data_dir=str(tmp_path / "state"), cwd=str(tmp_path), port=0,
                 runtime_file=str(runtimes), acp_cli=json.dumps(fake),
                 codex_transport="queue", codex_bin=sys.executable, max_delivery_attempts=1,
                 poll_interval_sec=.025, wake_debounce_sec=.02, recovery_enabled=False,
                 dispatcher_enabled=False, topic_agent_enabled=False,
                 feishu_adapter_enabled=False, meegle_adapter_enabled=False, outbound_enabled=False)
    service = SuperagentService(cfg)
    try:
        yield service
    finally:
        service.close()


def reg(svc, runtime="codex", sid=None):
    if sid is None:
        sid = str(uuid.uuid4()) if runtime == "codex" else ""
    return svc.mail.register(runtime, svc.cfg.cwd, sid)["agent_id"]


def events(svc, name):
    lines = (Path(svc.cfg.cwd) / "fake.log").read_text(encoding="utf-8").splitlines()
    return [e for e in map(json.loads, lines) if e["type"] == name]


def status(svc, msg):
    return svc.store.agent_message(msg["message_id"])["status"]


def test_registration_and_idempotent_submit(svc, tmp_path):
    a, b = reg(svc), reg(svc, "custom", "test-session")
    assert b == reg(svc, "custom", "test-session")
    assert svc.store.list_supers() == []
    with pytest.raises(ValueError, match="another workspace"):
        svc.mail.register("custom", str(tmp_path.parent), "test-session")
    for runtime, sid in (("other", ""), ("codex", ""), ("codex", "--bad"), ("dsh", "a b")):
        with pytest.raises(ValueError):
            reg(svc, runtime, sid)
    m = svc.mail.send(a, b, "test", "one")
    assert svc.mail.send(a, b, "test", "one") == m
    assert len(svc.mail.inbox(b)) == 1
    with pytest.raises(ValueError, match="already used"):
        svc.mail.send(a, b, "different", "one")
    with pytest.raises(ValueError, match="self"):
        svc.mail.send(a, a, "test", "self")
    with pytest.raises(ValueError, match="dispatched"):
        svc.mail.finish(b, m["message_id"], "too early")
    with pytest.raises(ValueError, match="recipient"):
        svc.mail.finish(a, m["message_id"], "wrong target")
    assert not svc.mail.inbox(a, m["message_id"])


def test_acp_to_codex_callback_resume_and_ack(svc, monkeypatch):
    a, b = reg(svc), reg(svc, "codebuddy")
    queued = []

    def fake_queue(argv, **kwargs):
        queued.append(argv)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr("superagent.agent_scheduler.subprocess.run", fake_queue)
    one = svc.mail.send(a, b, "first marker", "1")
    two = svc.mail.send(a, b, "second marker", "2")
    svc.start()
    wait_for(lambda: len(svc.mail.inbox(a)) == 2 and
             all(m["status"] == "delivered" for m in svc.mail.inbox(a)))
    assert status(svc, one) == status(svc, two) == "done"
    sid = svc.mail.endpoint(b)["session_id"]
    assert sid and [p["sessionId"] for p in events(svc, "prompt")] == [sid, sid]
    assert len(events(svc, "new_session")) == len(events(svc, "load_session")) == 1
    assert [e["value"] for e in events(svc, "set_config")] == [
        "fullAccess", "default", "fullAccess", "default"]
    first, second = svc.mail.inbox(a)
    assert first["reply_for"] == one["message_id"] and first["task_status"] == "done"
    assert svc.mail.inbox(a, after=first["seq"]) == [second]
    assert queued[0][1:5] == ["queue", "--thread", svc.mail.endpoint(a)["session_id"], "--message"]
    assert first["message_id"] in queued[0][-1] and first["body"] not in queued[0][-1]
    for _ in range(2):
        assert svc.mail.finish(a, first["message_id"], "seen")["status"] == "done"
    assert len(svc.mail.inbox(b)) == 2 and status(svc, second) == "delivered"


def test_nested_return_and_cycles(svc):
    a, b, c, d = [reg(svc) for _ in range(4)]
    parent = svc.mail.send(a, b, "root", "1")["message_id"]
    assert svc.store.claim_message(parent)
    svc.store.mark_delivery(parent, "delivered")
    with pytest.raises(ValueError, match="cycle"):
        svc.mail.send(b, a, "bad", "2", parent)
    with pytest.raises(ValueError, match="active task"):
        svc.mail.send(c, d, "bad", "2", parent)
    child = svc.mail.send(b, c, "nested", "2", parent)["message_id"]
    assert svc.store.claim_message(child)
    with pytest.raises(ValueError, match="cycle"):
        svc.mail.send(c, a, "bad", "3", child)
    svc.cfg.delegation_depth = 2
    with pytest.raises(ValueError, match="depth"):
        svc.mail.send(c, d, "deep", "4", child)
    assert svc.mail.finish(b, parent, "waiting")["status"] == "waiting"
    svc.mail.finish(c, child, "child result")
    assert not svc.mail.inbox(a)
    reply = svc.mail.inbox(b)[-1]
    assert reply["reply_for"] == child
    assert svc.store.claim_message(reply["message_id"])
    svc.mail.finish(b, reply["message_id"], "summary")
    svc.mail.finish(b, parent, "duplicate")
    result, = svc.mail.inbox(a)
    assert result["body"] == "summary" and result["reply_for"] == parent


def test_recovery_blocks_fifo_and_allows_other_recipients(svc):
    a, b, c = reg(svc), reg(svc), reg(svc)
    one = svc.mail.send(a, b, "uncertain", "1")
    two = svc.mail.send(a, b, "next", "2")
    three = svc.mail.send(a, c, "parallel", "3")
    assert svc.store.claim_message(one["message_id"])
    svc.store.recover_messages()
    assert status(svc, one) == "uncertain"
    notice, = svc.mail.inbox(a)
    assert notice["kind"] == "progress" and notice["progress_for"] == one["message_id"]
    assert svc.store.ready_messages(time.time()) == [three, notice]
    svc.mail.finish(b, one["message_id"], "verified")
    assert svc.store.ready_messages(time.time())[0] == two


def test_preflight_retries_and_ambiguous_queue(svc, monkeypatch):
    a, b = reg(svc), reg(svc)
    svc.cfg.max_delivery_attempts = 2
    m = svc.mail.send(a, b, "marker", "1")
    errors = [FileNotFoundError("missing"), subprocess.TimeoutExpired("codex", 1)]

    def fail(*args):
        raise errors.pop(0)

    monkeypatch.setattr(svc.mail, "_queue_codex", fail)
    svc.start()
    wait_for(lambda: status(svc, m) == "uncertain")
    assert not errors
    alert, = svc.mail.inbox(a)
    assert alert["kind"] == "progress" and alert["progress_for"] == m["message_id"]
    assert "待核实" in alert["body"] and "hello" not in alert["body"]
    assert svc.store.agent_message(m["message_id"])["attempts"] == 2


def test_managed_routing_and_ticket_guards(svc):
    a = reg(svc)
    db, cwd = svc.store, svc.cfg.cwd
    db.create_super("s-main", "main", "super-session", cwd, svc.cfg.acp_cli, auto_wake=False)
    db.create_ticket("t-test", "s-main", "name", "task", "summary", "manual", "user", cwd, status="done")
    db.create_worker("w-test", "s-main", "name", "original", svc.cfg.acp_cli, cwd,
                     conversation_id="worker-session", status="completed", ticket_id="t-test")
    for sid in ("super-session", "worker-session"):
        with pytest.raises(ValueError, match="managed"):
            reg(svc, "codebuddy", sid)
    assert all(svc.cfg.acp_cli != e["runtime"] for e in svc.mail.agents())
    assert {e["role"] for e in svc.mail.agents()} == {"peer", "super", "worker"}
    blocked = svc.mail.send(a, "w-test", "forbidden", "1")
    paused = svc.mail.send(a, "s-main", "main", "2")
    db.ack_events("s-main", 999)
    svc.mail.tick()
    assert status(svc, blocked) == "failed" and status(svc, paused) == "queued"
    assert db.get_ticket("t-test")["status"] == "done"
    assert db.get_worker("w-test")["status"] == "completed"
    db.update_super("s-main", auto_wake=True)
    svc.start()
    wait_for(lambda: status(svc, paused) == "done")
    assert all("forbidden" not in e["text"] for e in events(svc, "prompt"))
    assert any(e["sessionId"] == "super-session" for e in events(svc, "load_session"))


@pytest.mark.parametrize("state,expected", [
    ("running", "执行中"), ("waiting", "等待子任务"), ("delivered", "finish_agent_task"),
    ("uncertain", "核实"), ("failed", "回执已生成"),
])
def test_mcp_dispatch_hint_for_existing_task(state, expected):
    from superagent.peer_mcp import with_notification
    task = {"status": state, "source_id": "a-source", "message_id": "m-original"}
    original = {"ok": True, "message": task}
    result = with_notification(original)
    assert expected in result["notification"]["guidance"]
    assert "notification" not in original and result["message"] == task


def test_http_cli_and_mcp(svc, monkeypatch, capsys):
    from superagent import mcp_server
    server = create_server(svc, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:" + str(server.server_address[1])
    monkeypatch.setattr(mcp_server, "BASE_URL", url)
    monkeypatch.setattr(mcp_server, "_ensure_service", lambda **kw: {"ok": True})
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    try:
        assert cli.main(["agent", "register", "--url", url, "--runtime", "dsh", "--cwd", svc.cfg.cwd]) == 0
        a = json.loads(capsys.readouterr().out)["agent"]["agent_id"]
        b = json.loads(mcp_server.register_agent("codebuddy", svc.cfg.cwd))["agent"]["agent_id"]
        assert {a, b} <= {t["target_id"] for t in json.loads(mcp_server.list_agents())["targets"]}
        def dispatch():
            return json.loads(mcp_server.send_agent_task(a, b, "hello", "r"))

        queued = dispatch()
        msg, notice = queued["message"], queued["notification"]
        assert msg["status"] == "queued"
        assert notice["recipient_id"] == a and notice["reply_for"] == msg["message_id"]
        assert notice["poll_required"] is False
        assert "结束本轮" in notice["guidance"] and "唤醒" in notice["guidance"]
        conflict = json.loads(mcp_server.send_agent_task(a, b, "other", "r"))
        assert not conflict["ok"] and "notification" not in conflict
        assert json.loads(mcp_server.agent_inbox(b))["messages"] == [msg]
        assert not json.loads(mcp_server.finish_agent_task(a, msg["message_id"], "wrong"))["ok"]
        svc.start()
        wait_for(lambda: len(svc.mail.inbox(a)) == 1 and svc.mail.inbox(a)[0]["status"] == "done")
        result, = svc.mail.inbox(a)
        assert result["reply_for"] == notice["reply_for"] and result["kind"] == "result"
        assert any("[Agent result]" in item["text"] for item in events(svc, "prompt"))
        retried = dispatch()
        assert retried["message"]["status"] == "done"
        assert "不会重复" in retried["notification"]["guidance"]
        assert len(svc.mail.inbox(a)) == len(svc.mail.inbox(b)) == 1
        req = urllib.request.Request(url + "/api/agents/list", b"{}",
                                     {"Origin": "https://example.invalid", "Content-Type": "application/json"})
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(req, timeout=2)
        assert err.value.code == 403
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


@pytest.mark.parametrize("policy", ["auto", "ask"])
def test_worker_keeps_ticket_and_respects_dispatch_policy(svc, monkeypatch, policy):
    svc.cfg.approval_policy = policy
    db, cwd = svc.store, svc.cfg.cwd
    monkeypatch.setattr(svc.mail, "_queue_codex", lambda *args: None)
    a = reg(svc)
    db.create_super("s-main", "main", "super-session", cwd, svc.cfg.acp_cli, auto_wake=False)
    db.create_ticket("t-one", "s-main", "task", "task", "summary", "manual", "user", cwd,
                     status="waiting_human")
    db.create_worker("w-one", "s-main", "name", "original", svc.cfg.acp_cli, cwd,
                     conversation_id="worker-session", status="completed", ticket_id="t-one")
    m = svc.mail.send(a, "w-one", "NEED_APPROVAL", "one")
    svc.mail.tick()
    assert status(svc, m) == "queued"
    db.update_ticket("t-one", status="open")
    svc.start()
    if policy == "ask":
        wait_for(lambda: svc.mail.reviews.pending(a))
        assert status(svc, m) == "running"
        review, = svc.mail.reviews.pending(a)
        svc.mail.reviews.resolve(a, review["interaction_id"], "deny")
    wait_for(lambda: status(svc, m) == "done")
    assert db.get_worker("w-one")["ticket_id"] == "t-one"
    assert svc.mail.inbox(a)[-1]["reply_for"] == m["message_id"]
    if policy == "ask":
        assert events(svc, "permission_result")[0]["optionId"] == "deny"
        assert not events(svc, "set_config")
        assert svc.mail.inbox(a)[0]["kind"] == "interaction_request"
    else:
        assert events(svc, "permission_result")[0]["optionId"] == "allow"
        assert [e["value"] for e in events(svc, "set_config")] == ["fullAccess", "default"]
        assert len(svc.mail.inbox(a)) == 1


def test_unknown_delivery_cannot_silently_replay_or_leak(svc, monkeypatch):
    a, b = reg(svc), reg(svc, "dsh")
    m = svc.mail.send(a, b, "hello", "1")

    def disconnected(**kwargs):
        kwargs["before_prompt"]("fresh-session")
        raise RuntimeError("private diagnostic details")

    svc.cfg.relay_detached = False  # in-process transport fault injection
    monkeypatch.setattr("superagent.agent_scheduler.run_turn", disconnected)
    svc.start()
    wait_for(lambda: status(svc, m) == "uncertain")
    assert svc.mail.endpoint(b)["session_id"] == "fresh-session"
    alert, = svc.mail.inbox(a)
    assert alert["kind"] == "progress" and alert["progress_for"] == m["message_id"]
    assert "private" not in str(alert) and "private" not in svc.mail.inbox(b)[0]["error"]
    assert svc.mail.finish(b, m["message_id"], "verified")["status"] == "done"


def test_two_recipients_run_in_parallel_and_same_recipient_is_serial(svc, monkeypatch):
    a, b, c = reg(svc), reg(svc, "dsh"), reg(svc, "codebuddy")
    one = svc.mail.send(a, b, "first", "1")
    two = svc.mail.send(a, b, "second", "2")
    three = svc.mail.send(a, c, "third", "3")
    gate = threading.Event()

    def delayed(**kwargs):
        sid = kwargs["conversation_id"] or str(uuid.uuid4())
        kwargs["before_prompt"](sid)
        gate.wait(5)
        return {"result": "ok"}

    svc.cfg.relay_detached = False  # shared threading.Event in this transport stub
    monkeypatch.setattr("superagent.agent_scheduler.run_turn", delayed)
    monkeypatch.setattr(svc.mail, "_queue_codex", lambda *args: None)
    svc.start()
    try:
        wait_for(lambda: status(svc, one) == status(svc, three) == "running")
        assert status(svc, two) == "queued"
    finally:
        gate.set()
    wait_for(lambda: status(svc, two) == "done")
    assert status(svc, one) == "done"


def test_peer_cannot_bypass_confirm_or_promote(svc):
    a, b = reg(svc), reg(svc, "custom", "peer-id")
    db, cwd = svc.store, svc.cfg.cwd
    db.create_super("s-main", "main", "super-session", cwd, svc.cfg.acp_cli)
    db.create_ticket("t-one", "s-main", "task", "task", "summary", "manual", "user", cwd,
                     dispatch_policy="confirm")
    db.create_worker("w-one", "s-main", "name", "original", svc.cfg.acp_cli, cwd,
                     conversation_id="worker-session", status="completed", ticket_id="t-one")
    m = svc.mail.send(a, "w-one", "blocked", "confirm")
    svc.mail.tick()
    assert status(svc, m) == "failed"
    parent = svc.mail.send(a, b, "hello", "1")["message_id"]
    assert db.claim_message(parent)
    with pytest.raises(ValueError, match="managed"):
        svc.mail.send(b, "s-main", "confirm", "approve", parent)
    from superagent.service import ServiceError
    with pytest.raises(ServiceError, match="already registered"):
        svc.adopt_session("s-main", "peer-id")


def test_real_database_restart_preserves_pending_deliveries(svc, monkeypatch):
    a, b, c = reg(svc), reg(svc), reg(svc)
    delivered = svc.mail.send(a, b, "arrived", "1")
    interrupted = svc.mail.send(a, c, "in flight", "2")
    pending = svc.mail.send(b, a, "awaiting service", "3")
    assert svc.store.claim_message(delivered["message_id"])
    svc.store.mark_delivery(delivered["message_id"], "delivered")
    assert svc.store.claim_message(interrupted["message_id"])
    cfg = svc.cfg
    svc.close()
    restarted = SuperagentService(cfg)
    called = []
    monkeypatch.setattr(restarted.mail, "_queue_codex", lambda ep, m: called.append(m["message_id"]))
    try:
        restarted.start()
        wait_for(lambda: status(restarted, pending) == "delivered")
        alert, = [row for row in restarted.mail.inbox(a) if row["kind"] == "progress"]
        wait_for(lambda: status(restarted, alert) == "delivered")
        assert called == [pending["message_id"], alert["message_id"]]
        assert restarted.get_state()["agent_messages"] == {"delivered": 3, "uncertain": 1}
        assert status(restarted, interrupted) == "uncertain"
        assert status(restarted, delivered) == "delivered"
        assert restarted.mail.send(a, b, "arrived", "1")["message_id"] == delivered["message_id"]
        restarted.mail.finish(b, delivered["message_id"], "verified")
        wait_for(lambda: len(called) == 3)
        assert len([m for m in restarted.mail.inbox(a) if m["reply_for"]]) == 1
    finally:
        restarted.close()


def _write_stop(svc, task, sid, variant="limit"):
    cfg = svc.cfg
    cfg.transcript_home = str(Path(cfg.cwd) / "history")
    folder = Path(cfg.transcript_home, "projects", "test")
    folder.mkdir(parents=True, exist_ok=True)
    base = dict(type="message", cwd=cfg.cwd, sessionId=sid, timestamp=int(time.time()*1000)+5)
    req = dict(conversationRequestId="request-123")
    text = svc.mail._prompt(task)
    user = dict(base, role="user", content=[{"type":"input_text", "text":text}],
                providerData=dict(req, startsNewUserRequest=True))
    meta = dict(base, role="user", content=[{"type":"input_text", "text":"<task-notification>"}],
                providerData=dict(req, isMeta=True, startsNewUserRequest=False,
                                  __codebuddyInteractionType="notification"))
    msg = "Max turns (500) exceeded"
    end = dict(base, role="assistant", status="incomplete", content=[{"type":"output_text","text":msg}],
               providerData=dict(req, skipRun=True, error={"message":msg, "extra":"private diagnostic"}))
    records = [user, meta, end, {"type":"summary"}, {"type":"context-usage"}]
    if variant == "other_request":
        end["providerData"]["conversationRequestId"] = "different"
    elif variant == "foreign":
        end["sessionId"] = "another-session"
    elif variant == "stale":
        user["timestamp"] = 1
    elif variant == "wrong_dir":
        user["cwd"] = str(folder)
    elif variant == "wrong_prompt":
        user["content"][0]["text"] = text + " changed"
    elif variant == "text_only":
        end["providerData"].pop("error")
    elif variant == "another_user":
        meta["providerData"].pop("isMeta")
    elif variant == "other_error":
        end["providerData"]["error"]["message"] = "unknown private diagnostic"
    elif variant == "later_tool":
        records.append({"type":"function_call"})
    elif variant == "cancelled":
        end["status"] = "cancelled"
    elif variant == "failed":
        end["status"] = "failed"
    path = folder / (sid + ".jsonl")
    path.write_text("\n".join(json.dumps(r) for r in records), encoding="utf8")


@pytest.mark.parametrize("variant", ["limit", "cancelled", "failed", "other_request", "foreign", "stale",
                                      "wrong_dir", "wrong_prompt", "text_only", "another_user",
                                      "other_error", "later_tool"])
def test_terminated_codebuddy_correlates_only_current_turn(svc, monkeypatch, variant):
    from superagent.acp_runner import AcpTurn
    from superagent.acp_client import AcpError
    a, b = reg(svc), reg(svc, "codebuddy")
    sid = str(uuid.uuid4())
    task = svc.mail.send(a, b, "sensitive task", "terminal")
    mid = task["message_id"]
    rid = uuid.uuid4().hex
    assert svc.store.claim_message(mid, rid)

    def interrupted(**kw):
        kw["before_prompt"](sid)
        _write_stop(svc, task, sid, variant)
        raise AcpError("Internal error: private diagnostic")

    monkeypatch.setattr("superagent.agent_scheduler.run_turn", interrupted)
    svc.mail._deliver(svc.mail.endpoint(b), svc.store.agent_message(mid), AcpTurn(), run_id=rid)
    svc.store.retire_relay(rid, 1)
    svc.store.recover_messages()
    event, = svc.mail.inbox(a)
    assert "sensitive task" not in event["body"] and "private diagnostic" not in str(event)
    if variant in ("limit", "cancelled", "failed"):
        assert status(svc, task) == "failed" and event["reply_for"] == mid
        assert event["kind"] == "result" and event["task_status"] == "failed"
        assert {"limit":"500", "cancelled":"取消", "failed":"失败"}[variant] in event["body"]
        assert svc.mail.finish(b, mid, "duplicate")["status"] == "failed"
    else:
        assert status(svc, task) == "uncertain" and not event["reply_for"]
        assert event["kind"] == "progress" and event["progress_for"] == mid
        assert "status=uncertain" in svc.mail._prompt(event, relay=True)
        assert not svc.store.claim_message(mid)
    assert svc.mail.inbox(a) == [event] and svc.store.agent_message(mid)["attempts"] == 1


def test_late_failure_before_warning_is_delivered(svc):
    a, b = reg(svc), reg(svc, "codebuddy", "late-session")
    task = svc.mail.send(a, b, "test", "late")
    mid = task["message_id"]
    rid = uuid.uuid4().hex
    assert svc.store.claim_message(mid, rid)
    svc.store.submit_relay(mid, rid)
    svc.store.retire_relay(rid, 1)
    assert status(svc, task) == "uncertain"
    _write_stop(svc, task, "late-session")
    svc.mail.tick()
    assert status(svc, task) == "failed"
    alert, result = svc.mail.inbox(a)
    assert alert["status"] == "done" and alert["attempts"] == 0
    assert result["kind"] == "result" and "500" in result["body"]
    assert [m["message_id"] for m in svc.store.ready_messages(time.time())] == [result["message_id"]]


def test_uncertainty_alert_delivered_once_without_recursive_messages(svc):
    a, b = reg(svc), reg(svc)
    task = svc.mail.send(a, b, "private", "origin")
    mid = task["message_id"]
    assert svc.store.claim_message(mid)
    svc.store.mark_delivery(mid, "uncertain", "internal")
    svc.store.recover_messages()
    alert, = svc.mail.inbox(a)
    assert alert["progress_for"] == mid and "待核实" in alert["body"]
    assert svc.store.claim_message(alert["message_id"])
    svc.store.mark_delivery(alert["message_id"], "uncertain")
    svc.store.recover_messages()
    assert len(svc.mail.inbox(a)) == len(svc.mail.inbox(b)) == 1
    assert svc.mail.finish(b, mid, "verified", failed=True)["status"] == "failed"
    result, = svc.store.ready_messages(time.time())
    assert result["reply_for"] == mid
    assert svc.store.claim_message(result["message_id"])
    svc.store.mark_delivery(result["message_id"], "uncertain")
    svc.store.recover_messages()
    assert len(svc.mail.inbox(b)) == 1 and len(svc.mail.inbox(a)) == 2


def test_real_acp_limit_is_failure_even_after_partial_output(svc, monkeypatch):
    a, b = reg(svc), reg(svc, "codebuddy")
    task = svc.mail.send(a, b, "SIMULATE_LIMIT_STOP", "limit")
    monkeypatch.setattr(svc.mail, "_queue_codex", lambda *_: None)
    svc.start()
    wait_for(lambda: status(svc, task) == "failed")
    result, = svc.mail.inbox(a)
    assert "上限" in result["body"] and "partial output" not in result["body"]
    assert result["reply_for"] == task["message_id"]
