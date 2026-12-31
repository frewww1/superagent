"""Restart the coordinator while a real, isolated ACP subprocess owns the turn."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

import pytest

from superagent import relay_runner
from superagent.config import Config
from superagent.service import SuperagentService
from superagent.store import Store


def wait(check):
    end = time.monotonic() + 15
    while not check():
        assert time.monotonic() < end
        time.sleep(.03)


@pytest.fixture
def local(tmp_path, monkeypatch):
    log = tmp_path / "fake.log"
    monkeypatch.setenv("FAKE_ACP_LOG", str(log))
    fake = [sys.executable, str(Path(__file__).with_name("fake_acp_server.py").resolve())]
    (tmp_path / "agent_runtimes.json").write_text(json.dumps({"codebuddy": {"argv": fake}}))
    cfg = Config(data_dir=str(tmp_path), cwd=str(tmp_path), port=0, poll_interval_sec=.03,
                 approval_policy="ask", approval_timeout_sec=20, turn_timeout_sec=25,
                 dispatcher_enabled=False, recovery_enabled=False, topic_agent_enabled=False,
                 feishu_adapter_enabled=False, meegle_adapter_enabled=False, outbound_enabled=False)
    svc = SuperagentService(cfg)
    a = svc.mail.register("codebuddy", cfg.cwd, "parent")["agent_id"]
    b = svc.mail.register("codebuddy", cfg.cwd)["agent_id"]
    try:
        yield svc, a, b
    finally:
        svc.close()


def prompts(cfg, mid):
    path = Path(cfg.cwd, "fake.log")
    if not path.exists():
        return []
    return [row for row in map(json.loads, path.read_text(encoding="utf8").splitlines())
            if row["type"] == "prompt" and f"message_id={mid} " in row["text"]]


def test_crash_in_question_then_graceful_restart_preserves_fifo_and_single_result(local):
    first, a, b = local
    cfg = first.cfg
    mid = first.mail.send(a, b, "ELICIT_PROMPT", "first")["message_id"]
    follow = first.mail.send(a, b, "next", "second")["message_id"]
    # Kill only this isolated temporary coordinator. Its fake ACP session must stay alive.
    script = """
import json, sys, time
from superagent.config import Config
from superagent.service import SuperagentService
svc = SuperagentService(Config(**json.loads(sys.argv[1])))
svc.start()
time.sleep(60)
"""
    proc = subprocess.Popen([sys.executable, "-c", script, json.dumps(vars(cfg))],
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        wait(lambda: first.mail.reviews.pending(a) and first.mail.inbox(a)[0]["status"] == "done")
        review, = first.mail.reviews.pending(a)
        sid = first.mail.endpoint(b)["session_id"]
        assert sid
        wait(lambda: len(first.store.relay_runs()) == 1)
        run, = first.store.relay_runs()
        assert run["submitted"] and run["message_id"] == mid
    finally:
        proc.kill()
        proc.wait(timeout=8)
    first.close()

    for _ in range(2):
        svc = SuperagentService(cfg)
        try:
            svc.start()
            assert svc.store.relay_runs() == [run]
            assert svc.mail.reviews.pending(a) == [review]
            assert svc.store.agent_message(mid)["status"] == "running"
            with pytest.raises(ValueError, match="tracking"):
                svc.mail.finish(b, mid, "stale manual answer")
            assert svc.store.agent_message(follow)["status"] == "queued"
            assert next(x for x in svc.dashboard()["peers"] if x["id"] == b)["busy"]
        finally:
            svc.close()

    last = SuperagentService(cfg)
    try:
        last.start()
        last.mail.reviews.resolve(a, review["interaction_id"], "answer", {"plan": "B"})
        wait(lambda: len(last.mail.inbox(a)) == 3 and not last.store.relay_runs()
             and all(m["status"] == "done" for m in last.mail.inbox(a)))
        notice, answer, second = last.mail.inbox(a)
        assert notice["interaction_id"] == review["interaction_id"]
        assert answer["reply_for"] == mid and '"plan": "B"' in answer["body"]
        assert second["reply_for"] == follow
        assert last.mail.endpoint(b)["session_id"] == sid
        assert len(prompts(cfg, mid)) == len(prompts(cfg, follow)) == 1
        assert last.store.agent_message(mid)["attempts"] == 1
    finally:
        last.close()


def test_completes_offline_and_resumes_original_result(local):
    svc, a, b = local
    cfg = svc.cfg
    mid = svc.mail.send(a, b, "DELAYED", "offline")["message_id"]
    svc.start()
    wait(lambda: prompts(cfg, mid))
    svc.close()
    db = Store(os.path.join(cfg.data_dir, "superagent.db"))
    try:
        wait(lambda: db.agent_message(mid)["status"] == "done" and not db.relay_runs())
        reply, = db.inbox(a)
        assert reply["reply_for"] == mid and reply["status"] == "queued"
    finally:
        db.close()
    new = SuperagentService(cfg)
    try:
        new.start()
        wait(lambda: new.mail.inbox(a)[0]["status"] == "done" and not new.store.relay_runs())
        assert len(new.mail.inbox(a)) == len(prompts(cfg, mid)) == 1
        assert len(prompts(cfg, reply["message_id"])) == 1
    finally:
        new.close()


@pytest.mark.parametrize("submitted", [False, True])
def test_runner_itself_lost_never_replays_a_submitted_attempt(local, submitted):
    svc, a, b = local
    mid = svc.mail.send(a, b, "never replay", "id")["message_id"]
    rid = uuid.uuid4().hex
    assert svc.store.claim_message(mid, rid)
    if submitted:
        svc.store.submit_relay(mid, rid)
        with pytest.raises(ValueError):
            svc.store.submit_relay(mid, rid)
    svc.store.recover_messages()
    relay_runner.reconcile(svc.mail)
    assert svc.store.agent_message(mid)["status"] == ("uncertain" if submitted else "queued")
    assert not svc.store.relay_runs()
    if submitted:
        alert, = svc.mail.inbox(a)
        assert alert["progress_for"] == mid and "待核实" in alert["body"]
        svc.store.recover_messages()
        assert svc.mail.inbox(a) == [alert]
    else:
        assert not svc.mail.inbox(a)
        new = uuid.uuid4().hex
        assert svc.store.claim_message(mid, new)
        assert not svc.store.relay_job(rid)
        with pytest.raises(ValueError):
            svc.store.submit_relay(mid, rid)
        svc.store.retire_relay(rid, 1)
        assert svc.store.relay_job(new)["message_id"] == mid
        relay_runner.reconcile(svc.mail)


def test_runner_spawn_failure_is_bounded(local, monkeypatch):
    svc, a, b = local
    svc.cfg.max_delivery_attempts = 1
    mid = svc.mail.send(a, b, "not started", "id")["message_id"]

    def fail(*args):
        raise OSError("private launch diagnostics")

    monkeypatch.setattr(relay_runner, "launch", fail)
    svc.mail.tick()
    relay_runner.reconcile(svc.mail)
    assert not svc.store.relay_runs()
    assert svc.store.agent_message(mid)["status"] == "failed"
    reply, = svc.mail.inbox(a)
    assert "private" not in reply["body"] and reply["reply_for"] == mid


def test_peer_mcp_reconnects_only_before_submission(monkeypatch):
    import io
    from urllib.error import URLError
    from unittest.mock import Mock
    from superagent.peer_mcp import _during_restart

    opener = Mock()
    monkeypatch.setattr(time, "sleep", lambda _: None)
    opener.open.side_effect = [URLError(ConnectionRefusedError()), io.BytesIO(b'{"ok":true}')]
    assert _during_restart(opener, "request") == {"ok": True}
    assert opener.open.call_count == 2
    opener.open.side_effect = URLError(ConnectionResetError())
    with pytest.raises(URLError):
        _during_restart(opener, "request")
    assert opener.open.call_count == 3
