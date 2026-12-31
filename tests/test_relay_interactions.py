"""隔离验证 Relay 审批、级联、WorkHub 回答与回合归属。"""
import json
import sys
import threading
import time
from pathlib import Path

import pytest

from superagent import cli, mcp_server, workhub
from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService


def wait(check):
    end = time.monotonic() + 10
    while not check():
        assert time.monotonic() < end
        time.sleep(.03)


@pytest.fixture
def relay(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_ACP_LOG", str(tmp_path / "fake.log"))
    fake = [sys.executable, str(Path(__file__).with_name("fake_acp_server.py").resolve())]
    (tmp_path / "agent_runtimes.json").write_text(json.dumps({"test": {"argv": fake}}))
    svc = SuperagentService(Config(data_dir=str(tmp_path), cwd=str(tmp_path), port=0, approval_policy="ask",
                                   poll_interval_sec=.02, max_delivery_attempts=1, feishu_adapter_enabled=False,
                                   meegle_adapter_enabled=False, topic_agent_enabled=False, turn_timeout_sec=8,
                                   dispatcher_enabled=False, outbound_enabled=False, recovery_enabled=False))
    ids = [svc.mail.register("test", str(tmp_path), sid)["agent_id"] for sid in ("a", "b", "c")]
    try:
        yield svc, *ids
    finally:
        svc.close()


@pytest.mark.parametrize(("marker", "choice", "content", "expected"), [
    ("NEED_APPROVAL", "allow", None, "approved:allow"),
    ("NEED_APPROVAL", "deny", None, "approved:deny"),
    ("ELICIT_PROMPT", "answer", {"plan": "B"}, '"plan": "B"'),
])
def test_live_acp_blocks_notifies_resumes_once(relay, marker, choice, content, expected):
    svc, a, b, c = relay
    if marker == "ELICIT_PROMPT":
        svc.cfg.approval_policy = "auto"
    r = svc.mail.reviews
    mid = svc.mail.send(a, b, marker, "1")["message_id"]
    svc.start()
    wait(lambda: r.pending(a) and svc.mail.inbox(a)[0]["status"] == "done")
    row, = r.pending(a)
    iid = row["interaction_id"]
    notice, = svc.mail.inbox(a)
    assert notice["kind"] == "interaction_request" and notice["interaction_id"] == iid
    assert not notice["reply_for"] and svc.store.agent_message(mid)["status"] == "running"
    assert svc.dashboard()["summary"]["relay"]["kinds"]["interaction_request"] == 1
    for other in (b, c):
        assert r.pending(other) == []
        with pytest.raises(ValueError):
            r.resolve(other, iid, "allow")
    with pytest.raises(ValueError):
        r.resolve(a, iid, "allow_always")
    if marker == "ELICIT_PROMPT":
        with pytest.raises(ValueError):
            r.resolve(a, iid, "answer", {"bad": "field"})
    else:
        with pytest.raises(ValueError):
            r.resolve(a, iid, "answer", {"answer": "allow"})
    r.resolve(a, iid, choice, content)
    with pytest.raises(ValueError):
        r.resolve(a, iid, choice, content)
    wait(lambda: len(svc.mail.inbox(a)) == 2 and svc.mail.inbox(a)[1]["status"] == "done")
    result = svc.mail.inbox(a)[1]
    assert expected in result["body"] and result["reply_for"] == mid
    assert len(svc.mail.inbox(b)) == 1 and not r.pending(a)


def open_manual(svc, a, b, kind="permission", schema=None):
    msg = svc.mail.send(a, b, "task", "1")["message_id"]
    assert svc.store.claim_message(msg)
    params = dict(agent_id=b, message_id=msg, request_id="r", title="操作请求", kind=kind, schema=schema)
    review = svc.mail.reviews.request(**params)
    return params, review["interaction_id"]


def test_escalate_only_to_actual_parent(relay):
    svc, a, b, c = relay
    r = svc.mail.reviews
    parent = svc.mail.send(a, b, "parent", "p")["message_id"]
    assert svc.store.claim_message(parent)
    child = svc.mail.send(b, c, "child", "c", parent)["message_id"]
    assert svc.store.claim_message(child)
    assert svc.mail.finish(b, parent, "waiting")["status"] == "waiting"
    params = dict(agent_id=c, message_id=child, request_id="r", kind="permission", title="一次权限")
    review = r.request(**params)
    assert review == r.request(**params)
    iid = review["interaction_id"]
    with pytest.raises(ValueError):
        r.request(**dict(params, title="other"))
    assert not r.pending(a)
    notice = r.pending(b)[0]["notice_id"]
    assert svc.store.claim_message(notice)
    with pytest.raises(ValueError):
        r.resolve(b, iid, "allow", message_id=parent)
    r.resolve(b, iid, "escalate", message_id=notice)
    assert not r.pending(b)
    with pytest.raises(ValueError):
        r.resolve(b, iid, "allow", message_id=notice)
    with pytest.raises(ValueError):
        r.resolve(a, iid, "escalate")
    svc.mail.finish(b, notice, "not a decision")
    assert r.request(**params)["state"] == "waiting"
    r.resolve(a, iid, "allow")
    assert r.request(**params)["decision"] == "allow"
    assert svc.mail.finish(c, child, "finished")["status"] == "done"
    result = svc.mail.inbox(b)[-1]
    assert result["reply_for"] == child
    assert svc.store.claim_message(result["message_id"])
    svc.mail.finish(b, result["message_id"], "summary")
    assert svc.store.agent_message(parent)["status"] == "done"
    assert [m["kind"] for m in svc.mail.inbox(a)] == ["interaction_request", "result"]


def test_expiration_cancellation_and_restart(relay):
    svc, a, b, c = relay
    svc.cfg.approval_timeout_sec = 1
    params, iid = open_manual(svc, a, b)
    svc.store.expire_reviews(time.time() + 2)
    assert svc.mail.reviews.request(**params)["decision"] == "deny"
    with pytest.raises(ValueError):
        svc.mail.reviews.resolve(a, iid, "allow")
    other = svc.mail.reviews.request(**dict(params, request_id="next"))
    svc.store.recover_messages()
    assert svc.store.interaction(other["interaction_id"])["state"] == "expired"
    notice, = svc.store.ready_messages(time.time())
    assert notice["kind"] == "progress" and notice["progress_for"] == params["message_id"]
    assert svc.store.agent_message(params["message_id"])["status"] == "uncertain"
    with pytest.raises(ValueError):
        svc.mail.reviews.resolve(a, other["interaction_id"], "allow")


def test_native_timeout_denies_under_ask_policy(relay):
    svc, a, b, c = relay
    svc.cfg.approval_timeout_sec = .4
    svc.mail.send(a, b, "NEED_APPROVAL", "1")
    svc.start()
    wait(lambda: len(svc.mail.inbox(a)) == 2)
    assert "approved:deny" in svc.mail.inbox(a)[1]["body"]
    assert not svc.mail.reviews.pending(a)


def test_no_session_permission_or_self_approval(relay):
    svc, a, b, c = relay
    task = svc.mail.send(a, b, "task", "1")
    assert svc.store.claim_message(task["message_id"])
    result = []
    from superagent.acp_runner import AcpTurn
    thread = threading.Thread(target=lambda: result.append(svc.mail.reviews.acp(
        task, AcpTurn(), "permission", {"options": [{"kind": "allow_always", "optionId": "perm"}]})))
    thread.start()
    wait(lambda: svc.mail.reviews.pending(a))
    review, = svc.mail.reviews.pending(a)
    assert not review["details"]["can_allow"]
    with pytest.raises(ValueError):
        svc.mail.reviews.resolve(a, review["interaction_id"], "allow")
    svc.mail.reviews.resolve(a, review["interaction_id"], "deny")
    thread.join(2)
    assert result == [{"outcome": {"outcome": "cancelled"}}]
    with pytest.raises(ValueError):
        svc.mail.reviews.request(b, review["notice_id"], "bad", "permission", "x")


@pytest.mark.parametrize("question", [True, False])
def test_owner_card_choice_is_exclusive_and_idempotent(relay, monkeypatch, question):
    svc, a, b, c = relay
    r = svc.mail.reviews
    schema = {"properties": {"plan": {"type": "string", "enum": ["A", "B"]}}, "required": ["plan"]}
    params, iid = open_manual(svc, a, b, "elicitation" if question else "permission", schema if question else None)
    with pytest.raises(ValueError):
        r.resolve(a, iid, "ask_user")
    svc.cfg.outbound_enabled = svc.cfg.feishu_adapter_enabled = True
    cards, inbox, reported = [], [], []

    def request(path, body=None, timeout=4):
        if path == "/seat/register":
            return dict(ok=True, seat=body, caps=["ask_card", "seat_channel", "per_owner_receiver"])
        if path.endswith("/inbox?since=0"):
            return dict(ok=True, messages=list(inbox))
        if path.endswith("/ack"):
            inbox.clear()
            return dict(ok=True)
        if body["kind"] == "ask":
            cards.append(body)
            return dict(ok=True, message_id="original")
        reported.append(body)
        return dict(ok=True)

    monkeypatch.setattr(workhub, "_request", request)
    r.resolve(a, iid, "ask_user")
    svc.process_outbound_once()
    svc.process_outbound_once()
    assert len(cards) == 1 and workhub.is_confirmation_card(cards[0]["title"])
    assert "chat_id" not in cards[0] and "receive_id" not in cards[0]
    with pytest.raises(ValueError):
        r.resolve(a, iid, "deny")
    call_id = cards[0]["ask"]["tool_call_id"]
    assert call_id == "relay:" + iid
    answer = dict(questionIndex=0, optionIndexes=[1 if question else 0])
    payload = dict(tool_call_id=call_id, answers=[answer])
    invalid = dict(payload, answers=[dict(questionIndex=0, optionIndexes=[False])])
    assert svc.apply_workhub_answer(call_id, invalid, 1)[1] == "invalid_answer"
    assert svc.apply_workhub_answer("relay:wrong", payload, 1)[1] == "invalid_answer"
    assert r.request(**params)["state"] == "waiting"
    inbox.append(dict(seq=2, kind="ask_answer", source="feishu", payload=payload))
    svc.process_outbound_once()
    assert len(reported) == 1 and reported[0]["ask_result"]["ok"]
    assert svc.apply_workhub_answer(call_id, payload, 2) == ("original", "")
    assert svc.apply_workhub_answer(call_id, payload, 3)[1] == "not_found"
    final = r.request(**params)
    assert final["decision"] == ("answer" if question else "allow")
    assert final["content"] == ({"plan": "B"} if question else None)


def test_unknown_card_does_not_resend_or_authorize(relay, monkeypatch):
    svc, a, b, c = relay
    params, iid = open_manual(svc, a, b)
    svc.cfg.outbound_enabled = svc.cfg.feishu_adapter_enabled = True
    calls = []

    def send(row):
        calls.append(row["interaction_id"])
        raise workhub.DeliveryUnknown("offline")

    monkeypatch.setattr(svc.workhub, "send_review", send)
    svc.mail.reviews.resolve(a, iid, "ask_user")
    svc.process_outbound_once()
    svc.process_outbound_once()
    assert calls == [iid]
    assert svc.mail.reviews.request(**params)["decision"] == "deny"


def test_cli_and_mcp_review_use_bound_identity(relay, monkeypatch, capsys):
    svc, a, b, c = relay
    _, iid = open_manual(svc, a, b)
    server = create_server(svc, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:" + str(server.server_port)
    monkeypatch.setattr(mcp_server, "BASE_URL", url)
    monkeypatch.setattr(mcp_server, "_ensure_service", lambda **kwargs: {"ok": True})
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("SUPERAGENT_AGENT_ID", b)
    monkeypatch.delenv("SUPERAGENT_MESSAGE_ID", raising=False)
    try:
        assert not json.loads(mcp_server.resolve_agent_interaction(iid, "allow"))["ok"]
        monkeypatch.setenv("SUPERAGENT_AGENT_ID", a)
        assert json.loads(mcp_server.list_agent_interactions())["interactions"][0]["interaction_id"] == iid
        assert cli.main(["agent", "resolve", "--url", url, "--interaction-id", iid, "--decision", "deny"]) == 0
        assert json.loads(capsys.readouterr().out)["interaction"]["state"] == "resolved"
        assert not json.loads(mcp_server.list_agent_interactions())["interactions"]
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_progress_does_not_settle_task_or_send_reply(relay):
    svc, a, b, c = relay
    mid = svc.mail.send(a, b, "task", "r")["message_id"]
    assert svc.store.claim_message(mid)
    r = svc.mail.reviews
    with pytest.raises(ValueError):
        r.progress(c, mid, "1", "foreign")
    p = r.progress(b, mid, "1", "half done")
    assert r.progress(b, mid, "1", "half done") == p
    assert p["kind"] == "progress" and p["target_id"] == a and p["progress_for"] == mid
    assert svc.store.claim_message(p["message_id"])
    svc.mail.finish(a, p["message_id"], "ok")
    assert len(svc.mail.inbox(b)) == 1
    assert svc.store.agent_message(mid)["status"] == "running"
    svc.mail.finish(b, mid, "final")
    assert [m["kind"] for m in svc.mail.inbox(a)] == ["progress", "result"]
    with pytest.raises(ValueError):
        r.progress(b, mid, "2", "late")


def test_failure_of_parent_notice_releases_waiter(relay):
    svc, a, b, c = relay
    params, iid = open_manual(svc, a, b)
    notice = svc.store.interaction(iid)["notice_id"]
    assert svc.store.claim_message(notice)
    svc.mail.finish(a, notice, "unavailable", True)
    assert svc.mail.reviews.request(**params)["decision"] == "deny"
    assert len(svc.mail.inbox(b)) == 1


@pytest.mark.parametrize("kind", ["permission", "elicitation"])
def test_worker_pending_query_waits_for_corresponding_event(relay, monkeypatch, kind):
    svc, *_ = relay
    svc.cfg.approval_policy = "ask"
    svc.cfg.approval_timeout_sec = 4
    svc.store.create_super("s-test", "main", "super", svc.cfg.cwd, "test")
    svc.store.create_worker("w-test", "s-test", "worker", "test", "test", svc.cfg.cwd, status="running")
    emitting, release, observed = threading.Event(), threading.Event(), threading.Event()
    original = svc._emit_interaction_event
    results = []

    def delayed(*args, **kwargs):
        emitting.set()
        release.wait(3)
        original(*args, **kwargs)

    def read():
        results.append(svc.get_worker("w-test"))
        observed.set()

    monkeypatch.setattr(svc, "_emit_interaction_event", delayed)
    task = threading.Thread(target=svc._handle_interaction, args=("w-test", kind, {}), daemon=True)
    task.start()
    assert emitting.wait(2)
    query = threading.Thread(target=read, daemon=True)
    query.start()
    try:
        assert not observed.wait(.1)
    finally:
        release.set()
    query.join(2)
    request = results[0]["pending_interactions"][0]["request_id"]
    assert any(e["payload"].get("request_id") == request for e in svc.list_events("s-test"))
    svc.resolve_interaction("w-test", request, decision="deny")
    task.join(2)
    assert not task.is_alive()


def test_auto_native_and_explicit_permissions_skip_reviews(relay, monkeypatch):
    svc, a, b, c = relay
    svc.cfg.approval_policy = "auto"
    monkeypatch.setattr(workhub, "_request", lambda *args, **kwargs: pytest.fail("unexpected approval card"))
    svc.mail.send(a, b, "NEED_APPROVAL", "1")
    svc.start()
    wait(lambda: svc.mail.inbox(a) and svc.mail.inbox(a)[0]["status"] == "done")
    result, = svc.mail.inbox(a)
    assert result["kind"] == "result" and result["body"] == "approved:allow"
    assert not svc.mail.reviews.pending(a)
    assert svc.store.claim_review_card() is None


def test_auto_nested_request_is_bound_and_idempotent(relay):
    svc, a, b, c = relay
    svc.cfg.approval_policy = "auto"
    r = svc.mail.reviews
    parent = svc.mail.send(a, b, "root", "p")["message_id"]
    assert svc.store.claim_message(parent)
    child = svc.mail.send(b, c, "nested", "t", parent)["message_id"]
    args = (c, child, "req", "permission", "tool")
    with pytest.raises(ValueError):
        r.request(*args)
    assert svc.store.claim_message(child)
    with pytest.raises(ValueError):
        r.request(b, *args[1:])
    reply = r.request(*args)
    assert reply["state"] == "resolved" and reply["decision"] == "allow"
    assert r.request(*args) == reply
    with pytest.raises(ValueError):
        r.request(*args, operation="different")
    assert not r.pending(b) and not svc.mail.inbox(a) and len(svc.mail.inbox(b)) == 1
    svc.mail.finish(c, child, "ok")
    with pytest.raises(ValueError):
        r.request(*args)


def test_auto_access_is_limited_to_delegated_task(relay):
    svc, a, b, c = relay
    svc.cfg.approval_policy = "auto"
    assert svc.mail.reviews.full_access({"kind": "task"})
    for kind in ("result", "progress", "wake", "interaction_request"):
        assert not svc.mail.reviews.full_access({"kind": kind})
    svc.cfg.approval_policy = "ask"
    assert not svc.mail.reviews.full_access({"kind": "task"})


def test_dispatch_cli_and_acp_approval_options():
    from superagent.acp_runner import _dispatch_argv, auto_permission_response

    cmd = ["node", "/opt/codebuddy/bin/codebuddy", "--acp"]
    assert _dispatch_argv(cmd) == cmd + ["--permission-mode", "bypassPermissions"]
    assert _dispatch_argv(["other", "--acp"]) == ["other", "--acp"]
    assert _dispatch_argv(cmd + ["--permission-mode=default"]) == cmd + ["--permission-mode=default"]
    choices = [{"optionId": "reject-once", "kind": "reject_once"},
               {"optionId": "allow-once", "kind": "allow_once"}]
    assert auto_permission_response(choices)["outcome"]["optionId"] == "allow-once"
    assert auto_permission_response(choices[:1])["outcome"]["outcome"] == "cancelled"
