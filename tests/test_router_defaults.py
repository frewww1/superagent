"""The router chooses a target. Existing managed sessions keep their binding."""
import json
import os
from pathlib import Path
import sys
import time

import pytest

from superagent import cli, mcp_server
from superagent.config import Config
from superagent.service import ServiceError, SuperagentService


@pytest.fixture
def router(tmp_path, monkeypatch):
    fake = [sys.executable, str(Path(__file__).with_name("fake_acp_server.py").resolve())]
    monkeypatch.setenv("SUPERAGENT_ACP_CMD", json.dumps(fake))
    monkeypatch.setenv("FAKE_ACP_LOG", str(tmp_path / "acp.log"))
    (tmp_path / "agent_runtimes.json").write_text(json.dumps({
        "codebuddy": {"argv": fake},
        "alt": {"argv": fake, "agents": {"router": {"agent": "superagent"},
                                         "fixed": {"session_id": "do-not-adopt"}}},
        "plain": {"transport": "cli", "argv": fake},
    }))
    svc = SuperagentService(Config(
        data_dir=str(tmp_path), cwd=str(tmp_path), port=0, auto_wake=False,
        dispatcher_enabled=False, recovery_enabled=False, topic_agent_enabled=False,
        feishu_adapter_enabled=False, meegle_adapter_enabled=False, outbound_enabled=False))
    try:
        yield svc
    finally:
        svc.close()


def wait_worker(svc, wid):
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        worker = svc.store.get_worker(wid)
        if wid not in svc._turns and worker["status"] not in ("queued", "starting", "running"):
            assert worker["status"] == "completed", worker["error"]
            return worker
        time.sleep(.03)
    raise AssertionError("worker timed out")


def test_default_main_and_worker_from_existing_ide(router, monkeypatch):
    monkeypatch.delenv("SUPERAGENT_ACP_CLI", raising=False)
    assert Config.from_env().acp_cli == "codebuddy"
    assert router.create_superagent()["acp_cli"] == "codebuddy"
    router.store.create_super("s-legacy", "legacy", "old", router.cfg.cwd, "buddycn")
    worker = router.spawn_worker("s-legacy", "worker task")
    done = wait_worker(router, worker["worker_id"])
    assert done["backend"] == "codebuddy"
    assert router.store.get_super("s-legacy")["acp_cli"] == "buddycn"
    router.cfg.worker_agent = "new:alt"
    router.continue_worker(done["worker_id"], "same binding")
    resumed = wait_worker(router, done["worker_id"])
    assert resumed["backend"] == done["backend"]
    assert resumed["conversation_id"] == done["conversation_id"]


def test_named_router_and_explicit_ticket_choice(router):
    choice = "agent:alt:router"
    main = router.create_superagent(router_agent=choice)
    assert main["acp_cli"] == choice
    sid = main["super_id"]
    router.cfg.worker_agent = "new:codebuddy"
    ticket = router.create_ticket(sid, "explicit", dispatch_policy="auto", worker_agent="alt")
    assert ticket["worker_agent"] == "new:alt"
    with pytest.raises(ServiceError, match="does not match"):
        router.spawn_worker(sid, "wrong", ticket_id=ticket["ticket_id"], worker_agent="codebuddy")
    router._dispatcher_once(force=True)
    worker, = router.store.list_ticket_workers(ticket["ticket_id"])
    assert wait_worker(router, worker["worker_id"])["backend"] == "new:alt"
    assert "[Superagent bootstrap]" in Path(router.cfg.cwd, "acp.log").read_text(encoding="utf8")


@pytest.mark.parametrize("choice", ["unknown", "new:plain", "agent:alt:fixed", "agent:alt:missing"])
def test_managed_sessions_do_not_adopt_or_fallback(router, choice):
    with pytest.raises(ServiceError):
        router.create_superagent(router_agent=choice)
    assert not router.list_superagents()


def test_relay_defaults_and_explicit_cross_project_override(router, tmp_path):
    m = router.mail
    owner = m.register("alt", router.cfg.cwd, "existing")["agent_id"]
    msg = router.agent_action("send", dict(source_id=owner, task="work", request_id="once"))["message"]
    assert m.endpoint(msg["target_id"])["runtime"] == "codebuddy"
    assert msg == m.send(owner, "new:codebuddy", "work", "once")
    project = tmp_path / "elsewhere"
    project.mkdir()
    other = m.send(owner, "new:alt", "another", "override", cwd=str(project))
    ep = m.endpoint(other["target_id"])
    assert ep["runtime"] == "alt" and ep["cwd"] == os.path.normcase(str(project.resolve()))
    router.cfg.relay_default_target = "new:unknown"
    with pytest.raises(ValueError):
        m.send(owner, task="fail closed", request_id="missing")


def test_cli_mcp_agent_parameters(monkeypatch):
    calls = []

    def record(method, path, payload, **kwargs):
        calls.append(payload)
        return {"ok": True}

    monkeypatch.setattr(cli, "_call", lambda args, *a, **kw: record(*a, **kw))
    monkeypatch.setattr(mcp_server, "_request", record)
    mcp_server.create_superagent(router_agent="new:alt")
    mcp_server.spawn_worker("x", worker_agent="alt")
    mcp_server.create_ticket("x", worker_agent="alt")
    assert cli.main(["create-super", "--router-agent", "new:alt"]) == 0
    assert cli.main(["spawn", "task", "--worker-agent", "alt"]) == 0
    assert calls[0]["router_agent"] == calls[3]["router_agent"] == "new:alt"
    assert all(calls[i]["worker_agent"] == "alt" for i in (1, 2, 4))
    schema = mcp_server.mcp._tool_manager.get_tool("send_agent_task").parameters
    assert set(schema["required"]) == {"task", "request_id"}
    assert schema["properties"]["source_id"]["default"] == "self"
