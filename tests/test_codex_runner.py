"""Offline Codex App Server contract tests. Never resolve a user binary."""
import json
from pathlib import Path
import sys
import time
import threading
import uuid

import pytest

from superagent.acp_client import AcpError
from superagent.codex_app_server import _decline
from superagent.config import Config
from superagent.service import SuperagentService


def wait_for(check):
    end = time.monotonic() + 7
    while time.monotonic() < end:
        if check():
            return
        time.sleep(.025)
    raise AssertionError("delivery timed out")


@pytest.fixture
def relay(tmp_path, monkeypatch):
    runtimes = tmp_path / "runtimes.json"
    fake = str(Path(__file__).resolve().with_name("fake_acp_server.py"))
    runtimes.write_text(json.dumps({"dsh": {"argv": [sys.executable, fake]}}))
    cfg = Config(data_dir=str(tmp_path / "db"), cwd=str(tmp_path), port=0,
                 runtime_file=str(runtimes), codex_bin=sys.executable,
                 poll_interval_sec=.02, max_delivery_attempts=2, turn_timeout_sec=4,
                 feishu_adapter_enabled=False, meegle_adapter_enabled=False,
                 dispatcher_enabled=False, recovery_enabled=False,
                 topic_agent_enabled=False, outbound_enabled=False)
    svc = SuperagentService(cfg)
    a = svc.mail.register("dsh", cfg.cwd)["agent_id"]
    tid = str(uuid.uuid4())
    b = svc.mail.register("codex", cfg.cwd, tid)["agent_id"]
    m = svc.mail.send(a, b, "local test marker", "r1")
    mid = m["message_id"]

    class Wire:
        mode = "direct"
        calls = []
        snapshots = 0

        def __init__(self, argv, **kw):
            assert argv == [cfg.codex_bin, "app-server", "--listen", "stdio://"]
            assert Path(kw["cwd"]).samefile(tmp_path)
            self.emit = kw["on_notification"]
            self.reverse = kw["on_request"]
            self.disconnect = kw["on_disconnect"]

        def notify(self, method, params=None):
            assert method == "initialized"

        def close(self, timeout=1):
            self.disconnect()

        def request(self, method, p, timeout):
            self.calls.append(method)
            assert 0 < timeout <= 4
            if method == "initialize":
                return {}
            assert p.get("threadId", tid) == tid
            thread = dict(id=tid, cwd=cfg.cwd, status={"type": "idle"}, path=str(tmp_path / "rollout"))
            user = dict(type="userMessage", clientId=mid)
            answer = dict(type="agentMessage", phase="final_answer", text="correct")
            if method == "thread/read":
                if self.mode == "wrong-dir":
                    thread["cwd"] = str(tmp_path.parent)
                if self.mode == "wrong-thread":
                    thread["id"] = "another-thread"
                return {"thread": thread}
            if method == "thread/resume":
                if self.mode in ("owner", "mixed", "lost"):
                    raise AcpError("thread already has an active writer", -32600)
                if self.mode == "provider":
                    raise AcpError("provider mismatch", -32600)
                return {"thread": thread}
            if method == "fs/watch":
                assert p["path"] == thread["path"] and p["watchId"] == mid
                return {}
            if method in ("turn/start", "thread/queue/add"):
                assert p["clientUserMessageId"] == mid
                keys = {"clientUserMessageId", "input", "threadId"}
                if method == "turn/start" and cfg.approval_policy == "auto":
                    assert p["approvalPolicy"] == "never"
                    assert p["sandboxPolicy"] == {"type": "dangerFullAccess"}
                    keys.update({"approvalPolicy", "sandboxPolicy"})
                assert set(p) == keys
                assert "local test marker" in p["input"][0]["text"]
                assert "[Agent Relay task]" in p["input"][0]["text"]
                assert "finish_agent_task" not in p["input"][0]["text"]
            if method == "thread/queue/add":
                assert "fs/watch" in self.calls
                if self.mode == "lost":
                    raise AcpError("connection dropped after send")
                return dict(queuedSubmission=dict(clientUserMessageId=mid))
            if method == "thread/turns/list":
                type(self).snapshots += 1
                other = dict(id="foreign", status="completed", completedAt=4, items=[
                    dict(type="userMessage", clientId="other"), dict(type="agentMessage", text="private")])
                if self.mode == "absent":
                    return {"data": [other]}
                record = dict(id="t1", status="completed", completedAt=8, items=[user, answer])
                if self.mode == "owner" and self.snapshots == 1:
                    record.update(status="interrupted", completedAt=None, items=[user])
                    self.emit("fs/changed", {"watchId": "other"})
                    self.emit("fs/changed", {"watchId": mid})
                if self.mode == "mixed":
                    record["items"].append(dict(type="userMessage", clientId="steering"))
                return {"data": [other, record]}
            assert method == "turn/start"
            if self.mode in ("approval", "approval-mixed"):
                def ask():
                    method = "item/commandExecution/requestApproval"
                    data = dict(threadId=tid, turnId="t1", itemId="op", command="pwd")
                    type(self).other = self.reverse(method, dict(data, turnId="other"))
                    if self.mode == "approval-mixed":
                        self.emit("item/completed", dict(threadId=tid, turnId="t1",
                                  item=dict(type="userMessage", clientId="foreign")))
                    type(self).choice = self.reverse(method, data)
                    self.emit("turn/completed", dict(threadId=tid, turn=dict(
                        id="t1", status="completed", items=[user, answer])))
                threading.Thread(target=ask, daemon=True).start()
                return {"turn": {"id": "t1"}}
            if self.mode == "disconnect":
                self.disconnect()
                return {"turn": {"id": "t1"}}
            self.emit("turn/completed", dict(threadId="other", turn=dict(id="t1", status="failed")))
            self.emit("turn/completed", dict(threadId=tid, turn=dict(id="other", status="failed")))
            for item in [user, answer, dict(type="agentMessage", phase="commentary", text="not final")]:
                self.emit("item/completed", dict(threadId=tid, turnId="t1", item=item))
            if self.mode == "steered":
                self.emit("item/completed", dict(threadId=tid, turnId="t1",
                                                  item=dict(type="userMessage", clientId="another")))
            status = self.mode if self.mode in ("interrupted", "failed") else "completed"
            self.emit("turn/completed", dict(threadId=tid, turn=dict(id="t1", status=status)))
            return {"turn": {"id": "t1"}}

    monkeypatch.setattr("superagent.codex_app_server.AcpClient", Wire)
    try:
        yield svc, Wire, a, b, mid
    finally:
        svc.close()


@pytest.mark.parametrize("mode", ["direct", "owner"])
def test_auto_completion_is_correlated_and_once_only(relay, mode):
    svc, wire, a, b, mid = relay
    wire.mode = mode
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    result, = svc.mail.inbox(a)
    assert result["reply_for"] == mid and result["body"] == "correct"
    assert wire.calls.count("turn/start") == int(mode == "direct")
    assert wire.calls.count("thread/queue/add") == int(mode == "owner")
    assert wire.snapshots == (2 if mode == "owner" else 0)
    svc.mail.finish(b, mid, "duplicate")
    assert len(svc.mail.inbox(a)) == 1


@pytest.mark.parametrize("mode", ["interrupted", "failed"])
def test_terminal_error_is_not_success(relay, mode):
    svc, wire, a, b, mid = relay
    wire.mode = mode
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "failed")
    result, = svc.mail.inbox(a)
    assert mode in result["body"] and result["task_status"] == "failed"
    assert wire.calls.count("turn/start") == 1


@pytest.mark.parametrize("mode", ["wrong-dir", "wrong-thread", "provider"])
def test_no_submission_on_unverified_thread(relay, mode):
    svc, wire, a, b, mid = relay
    wire.mode = mode
    svc.cfg.max_delivery_attempts = 1
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "failed")
    assert "turn/start" not in wire.calls and "thread/queue/add" not in wire.calls


@pytest.mark.parametrize("mode", ["disconnect", "mixed", "steered", "lost"])
def test_ambiguous_delivery_is_never_replayed_or_forwarded(relay, mode):
    svc, wire, a, b, mid = relay
    wire.mode = mode
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "uncertain")
    alert, = svc.mail.inbox(a)
    assert alert["kind"] == "progress" and alert["progress_for"] == mid
    assert "待核实" in alert["body"] and "correct" not in alert["body"]
    assert wire.calls.count("turn/start") + wire.calls.count("thread/queue/add") == 1
    recovered, = svc.store.codex_recoveries()
    assert recovered["message_id"] == mid


@pytest.mark.parametrize("route", ["owner", "direct"])
def test_restart_only_observes_exact_original_turn(relay, route):
    svc, wire, a, b, mid = relay
    assert svc.store.claim_message(mid)
    svc.store.record_codex_submission(mid, route)
    if route == "direct":
        svc.store.bind_codex_turn(mid, "t1")
    svc.close()
    reopened = SuperagentService(svc.cfg)
    try:
        reopened.start()
        wait_for(lambda: reopened.store.agent_message(mid)["status"] == "done")
        receipt, = [m for m in reopened.mail.inbox(a) if m["kind"] == "result"]
        assert receipt["body"] == "correct"
        assert not set(wire.calls).intersection({"thread/resume", "turn/start", "thread/queue/add"})
        assert not reopened.store.codex_recoveries()
    finally:
        reopened.close()


def test_direct_approval_requires_exact_thread_turn_and_parent(relay):
    svc, wire, a, b, mid = relay
    wire.mode = "approval"
    svc.cfg.approval_policy = "ask"
    svc.start()
    wait_for(lambda: svc.mail.reviews.pending(a))
    review, = svc.mail.reviews.pending(a)
    assert review["task_id"] == mid and "pwd" in review["details"]["operation"]
    assert wire.other == {"decision": "decline"}
    svc.mail.reviews.resolve(a, review["interaction_id"], "allow")
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert wire.choice == {"decision": "accept"}
    assert wire.calls.count("turn/start") == 1


def test_direct_auto_permission_no_parent_notice(relay):
    svc, wire, a, b, mid = relay
    wire.mode = "approval"
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert wire.other == {"decision": "decline"}
    assert wire.choice == {"decision": "accept"}
    assert [m["kind"] for m in svc.mail.inbox(a)] == ["result"]
    assert not svc.mail.reviews.pending(a)


def test_auto_codex_turn_permissions_do_not_swallow_questions():
    from superagent.codex_app_server import _review

    def ask(kind, title, **kwargs):
        assert kind == "elicitation"
        return "answer", {"plan": "B"}

    perms = {"fileSystem": {"read": ["/workspace"]}, "network": {"enabled": True}}
    assert _review("item/permissions/requestApproval", {"permissions": perms}, ask, full_access=True) == {
        "permissions": perms, "scope": "turn"}
    assert _review("item/fileChange/requestApproval", {}, ask, full_access=True) == {"decision": "accept"}
    assert _review("item/tool/requestUserInput", {"questions": [{"id": "plan", "question": "Plan?"}]},
                   ask, full_access=True) == {"answers": {"plan": {"answers": ["B"]}}}


def test_mixed_turn_cannot_request_approval(relay):
    svc, wire, a, b, mid = relay
    wire.mode = "approval-mixed"
    svc.start()
    wait_for(lambda: hasattr(wire, "choice"))
    assert wire.choice == {"decision": "decline"}
    assert not svc.mail.reviews.pending(a)
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "uncertain")


def test_codex_question_and_non_single_use_decisions():
    from superagent.codex_app_server import _review

    def ask(kind, title, **params):
        if kind == "permission":
            assert not params["can_allow"]
            return "allow", None
        assert params["schema"]["required"] == ["plan"]
        return "answer", {"plan": "B"}

    assert _review("item/tool/requestUserInput", {"questions": [
        {"id": "plan", "question": "Plan?", "options": [{"label": "B"}]}]}, ask) == {
        "answers": {"plan": {"answers": ["B"]}}}
    assert _review("item/commandExecution/requestApproval", {
        "availableDecisions": ["acceptForSession"]}, ask) == {"decision": "decline"}
    assert _review("item/permissions/requestApproval", {"permissions": {"network": {}}}, ask)[
        "permissions"] == {}


def test_unbound_approvals_are_never_granted():
    assert _decline("item/commandExecution/requestApproval", {})["decision"] == "decline"
    assert _decline("item/permissions/requestApproval", {})["permissions"] == {}
    assert _decline("mcpServer/elicitation/request", {})["action"] == "decline"
    with pytest.raises(RuntimeError):
        _decline("item/tool/requestUserInput", {})


def test_unmatched_restart_does_not_block_verified_resolution(relay):
    svc, wire, a, b, mid = relay
    wire.mode = "absent"
    assert svc.store.claim_message(mid)
    svc.store.record_codex_submission(mid, "owner")
    with pytest.raises(ValueError, match="tracking"):
        svc.mail.finish(b, mid, "too soon")
    svc.start()
    wait_for(lambda: wire.snapshots > 0)
    notice, = svc.mail.inbox(a)
    assert notice["kind"] == "progress" and notice["progress_for"] == mid
    assert svc.mail.finish(b, mid, "verified")["status"] == "done"
    wait_for(lambda: b not in svc.mail.active)
    result, = [m for m in svc.mail.inbox(a) if m["kind"] == "result"]
    assert result["body"] == "verified"
    assert not set(wire.calls).intersection({"thread/resume", "turn/start", "thread/queue/add"})


def test_unlimited_turn_and_bounded_rpc(relay, monkeypatch):
    """模拟经过了两个小时，配置为 0 时回合仍可完成。"""
    from superagent import codex_app_server
    svc, wire, a, b, mid = relay
    svc.cfg.turn_timeout_sec = 0
    svc.cfg.queue_timeout_sec = 3
    clock = type("Clock", (), {"t": 1, "monotonic": staticmethod(lambda: clock.t)})
    monkeypatch.setattr(codex_app_server, "time", clock)
    request = wire.request

    def delayed(self, method, params, timeout):
        response = request(self, method, params, timeout)
        if method == "turn/start":
            clock.t += 7800
        return response

    monkeypatch.setattr(wire, "request", delayed)
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert svc.mail.inbox(a)[0]["body"] == "correct"


def test_owner_lost_notification_and_explicit_timeout(relay, monkeypatch):
    svc, wire, a, b, mid = relay
    svc.cfg.codex_recheck_sec = .05
    svc.cfg.turn_timeout_sec = .025
    wire.mode = "owner"
    request = wire.request

    def delayed(self, method, params, timeout):
        if method == "thread/turns/list" and not wire.snapshots:
            wire.snapshots += 1
            return {"data": [dict(id="t1", status="inProgress", completedAt=None,
                                  items=[dict(type="userMessage", clientId=mid)])]}
        return request(self, method, params, timeout)

    monkeypatch.setattr(wire, "request", delayed)
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert wire.calls.count("thread/queue/add") == 1
    assert wire.calls.count("thread/resume") == 1
    assert len([r for r in svc.mail.inbox(a) if r["kind"] == "result"]) == 1


def test_owner_rechecks_quiet_turn_without_ending_it(relay, monkeypatch):
    svc, wire, a, b, mid = relay
    svc.cfg.codex_recheck_sec = .05
    wire.mode = "owner"
    request = wire.request

    def quiet(self, method, params, timeout):
        if method == "thread/turns/list" and not wire.snapshots:
            wire.snapshots += 1
            return {"data": [dict(id="t1", status="inProgress", completedAt=None,
                                  items=[dict(type="userMessage", clientId=mid)])]}
        return request(self, method, params, timeout)

    monkeypatch.setattr(wire, "request", quiet)
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert wire.calls.count("thread/queue/add") == 1
    assert [r["kind"] for r in svc.mail.inbox(a)] == ["result"]


def test_direct_missing_event_checks_bound_turn(relay, monkeypatch):
    svc, wire, a, b, mid = relay
    svc.cfg.codex_recheck_sec = .03
    request = wire.request

    def dropped(self, method, params, timeout):
        if method == "turn/start":
            self.calls.append(method)
            return {"turn": {"id": "t1"}}
        return request(self, method, params, timeout)

    monkeypatch.setattr(wire, "request", dropped)
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert wire.calls.count("turn/start") == wire.snapshots == 1
    result, = svc.mail.inbox(a)
    assert result["body"] == "correct"


def test_queued_receipt_missing_from_history_releases_watcher(relay, monkeypatch):
    from superagent.acp_runner import AcpTurn
    from superagent.codex_app_server import run_codex, CodexProtocolError
    svc, wire, a, b, mid = relay
    wire.mode = "owner"
    request = wire.request

    def missing(self, method, params, timeout):
        if method == "thread/turns/list":
            wire.snapshots += 1
            return {"data": []}
        return request(self, method, params, timeout)

    monkeypatch.setattr(wire, "request", missing)
    prompt = svc.mail._prompt(svc.store.agent_message(mid), relay=True)
    with pytest.raises(CodexProtocolError, match="queued receipt"):
        run_codex(svc.cfg.codex_bin, svc.mail.endpoint(b), mid, prompt, AcpTurn(),
                  lambda route: None, lambda tid: pytest.fail("unexpected binding"),
                  receipt=True, recheck_sec=.03, timeout=2, rpc_timeout=1)
    assert wire.calls.count("thread/queue/add") == 1 and wire.snapshots >= 2


def test_codex_monitor_config(monkeypatch):
    monkeypatch.setenv("SUPERAGENT_CODEX_RECHECK_SEC", "75")
    monkeypatch.setenv("SUPERAGENT_CODEX_HISTORY_PAGES", "21")
    cfg = Config.from_env()
    assert (cfg.codex_recheck_sec, cfg.codex_history_pages) == (75, 21)


def test_reconcile_beyond_first_page_once(relay, monkeypatch):
    svc, wire, a, b, mid = relay
    assert svc.store.claim_message(mid)
    svc.store.record_codex_submission(mid, "owner")
    svc.store.bind_codex_turn(mid, "t1")
    request = wire.request
    cursors = []

    def pages(self, method, params, timeout):
        if method == "thread/turns/list":
            cursors.append(params.get("cursor"))
            if not params.get("cursor"):
                return {"data": [], "nextCursor": "page-2"}
        return request(self, method, params, timeout)

    monkeypatch.setattr(wire, "request", pages)
    svc.start()
    wait_for(lambda: svc.store.agent_message(mid)["status"] == "done")
    assert cursors == [None, "page-2"]
    assert not set(wire.calls) & {"fs/watch", "thread/resume", "thread/queue/add", "turn/start"}
    assert len([m for m in svc.mail.inbox(a) if m["kind"] == "result"]) == 1


def test_recovery_paging_is_finite_and_rejects_steering():
    from superagent.codex_app_server import _find_turn, CodexProtocolError
    calls = []

    def repeated(method, **params):
        calls.append(params)
        return {"data": [], "nextCursor": "repeat"}

    assert _find_turn(repeated, "id", "msg", "turn", 16) is None
    assert len(calls) == 2
    assert _find_turn(repeated, "id", "msg", "turn", 1) is None
    assert len(calls) == 3

    def mixed(method, **params):
        if not params.get("cursor"):
            return {"data": [], "nextCursor": "more"}
        return {"data": [dict(id="turn", items=[dict(type="userMessage", clientId="msg"),
                                               dict(type="userMessage", clientId="other")])]}

    with pytest.raises(CodexProtocolError):
        _find_turn(mixed, "id", "msg", "turn", 2)


def test_uncertain_codex_receipt_does_not_starve_followup(relay):
    svc, wire, a, b, mid = relay
    assert svc.store.claim_message(mid)
    svc.store.finish_message(b, mid, "orig")
    other = svc.mail.send(b, a, "test", "child")
    assert svc.store.claim_message(other["message_id"])
    svc.store.finish_message(a, other["message_id"], "old")
    receipt = svc.mail.inbox(b)[-1]
    assert receipt["kind"] == "result" and svc.store.claim_message(receipt["message_id"])
    svc.store.record_codex_submission(receipt["message_id"], "owner")
    svc.store.bind_codex_turn(receipt["message_id"], "late")
    svc.store.mark_delivery(receipt["message_id"], "uncertain")
    svc.mail.schedule(b, "check", "followup", delay_seconds=2)
    svc.store.fire_due_wakes(time.time()+3)
    ready, = [m for m in svc.store.ready_messages(time.time()) if m["target_id"] == b]
    assert ready["kind"] == "wake"
    assert svc.store.agent_message(receipt["message_id"])["status"] == "uncertain"
    assert svc.store.claim_message(ready["message_id"])
    svc.store.mark_delivery(ready["message_id"], "uncertain")
    svc.mail.send(a, b, "still blocked", "guard")
    assert not any(m["target_id"] == b for m in svc.store.ready_messages(time.time()))


def test_silent_wake_migration_does_not_change_task_or_cancellation(relay):
    from superagent.codex_app_server import _outcome
    svc, wire, a, b, mid = relay
    terminal = dict(status="completed")
    items = [dict(type="agentMessage", phase="final_answer", text="")]
    assert _outcome(terminal, items, allow_silent=True) == ("", False)
    msg, failed = _outcome(terminal, items)
    assert failed and _outcome(dict(status="interrupted"), [], allow_silent=True)[1]
    assert svc.store.claim_message(mid)
    svc.store.record_codex_submission(mid, "owner")
    svc.store.bind_codex_turn(mid, "task")
    svc.store.finish_message(b, mid, msg, failed)
    for i in range(3):
        svc.mail.schedule(b, "follow", "wake" + str(i), delay_seconds=1)
        svc.store.fire_due_wakes(time.time()+3)
        wid = svc.mail.inbox(b)[-1]["message_id"]
        assert svc.store.claim_message(wid)
        if i != 2:
            svc.store.record_codex_submission(wid, "owner")
            svc.store.bind_codex_turn(wid, "wake" + str(i))
        svc.store.finish_message(b, wid, "Codex turn interrupted" if i == 1 else msg, True)
    for _ in range(2):
        svc.store.recover_messages()
        assert [m["status"] for m in svc.mail.inbox(b)] == ["failed", "done", "failed", "failed"]
        assert len(svc.mail.inbox(a)) == 1
