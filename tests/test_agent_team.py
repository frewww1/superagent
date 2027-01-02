"""只用临时目录、模拟 ACP 和本地 HTTP，覆盖团队协作与受限 MCP。"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import threading
import time

import pytest

from superagent import cli, mcp_server
from superagent.agent_team import AgentTeam
from superagent.config import Config
from superagent.http_api import create_server
from superagent.service import SuperagentService


@pytest.fixture
def team(tmp_path, monkeypatch):
    fake = [sys.executable, str(Path(__file__).with_name("fake_acp_server.py").resolve())]
    monkeypatch.setenv("FAKE_ACP_LOG", str(tmp_path / "acp.log"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    (tmp_path / "agent_runtimes.json").write_text(json.dumps({
        "codebuddy": {"argv": fake, "agents": {"infra": {}, "qa": {}, "dev": {}}},
        "other": {"argv": fake}
    }), encoding="utf8")
    cfg = Config(cwd=str(tmp_path), data_dir=str(tmp_path), feishu_adapter_enabled=False,
                 meegle_adapter_enabled=False, dispatcher_enabled=False, outbound_enabled=False,
                 recovery_enabled=False, topic_agent_enabled=False, poll_interval_sec=.03,
                 turn_timeout_sec=10, port=0)
    svc = SuperagentService(cfg)
    src = svc.mail.register("other", cfg.cwd, "sender")["agent_id"]
    dev = svc.mail.register("codebuddy", cfg.cwd, "dev")["agent_id"]
    cfg.team_file = str(tmp_path / "agent_team.json")
    try:
        yield svc, src, dev
    finally:
        svc.close()


def configure(svc, watches=None):
    config = dict(name="test", interval_seconds=60, members=[
        dict(target="agent:codebuddy:" + name, goal="降低重复成本", watch=watch)
        for name, watch in (watches or {"infra": ["new:codebuddy"]}).items()])
    Path(svc.cfg.team_file).write_text(json.dumps(config), encoding="utf8")
    svc.team = AgentTeam(svc.mail)
    svc.team.start()
    return list(svc.team.members)


def finish(svc, src, dev, request, label="", failed=False, parent=""):
    task = svc.mail.send(src, dev, "private user text", request, activity=label, parent_id=parent)
    assert svc.store.claim_message(task["message_id"])
    svc.store.finish_message(task["target_id"], task["message_id"], "private conclusion", failed)
    return task


def respond(svc, agent, answer, now):
    mid = svc.store.team_watch(agent)["last_mid"]
    assert svc.store.claim_message(mid)
    svc.store.finish_message(agent, mid, json.dumps(answer))
    svc.team.tick(now)
    assert svc.store.team_watch(agent)["answer"] is None


def test_activity_scoped_coalesced_and_restarts(team, tmp_path):
    svc, src, dev = team
    finish(svc, src, dev, "old", "old-tag")
    member, = configure(svc)
    assert not svc.store.endpoint(member)
    svc.team.tick(100)
    cross = tmp_path / "elsewhere"
    cross.mkdir()
    remote = svc.mail.register("codebuddy", str(cross), "remote")["agent_id"]
    finish(svc, src, remote, "elsewhere", "foreign")
    finish(svc, src, "agent:codebuddy:dev", "named", "private-named")
    finish(svc, src, dev, "a", "准备测试")
    finish(svc, src, dev, "b", "准备测试", failed=True)
    svc.team.tick(159)
    assert not svc.store.endpoint(member)
    svc.team.tick(160)
    msg, = svc.mail.inbox(member)
    assert msg["kind"] == "wake" and msg["target_id"] == msg["source_id"] == member
    assert not svc.mail.reviews.full_access(msg)
    assert not any(term in msg["body"] for term in ("foreign", "private", "old-tag", str(tmp_path)))
    data = json.loads(msg["body"].splitlines()[-1])
    assert list(data["metrics"]) == [dev]
    metric = data["metrics"][dev]
    assert metric["labels"] == {"准备测试": 2} and metric["done"] == metric["failed"] == 1
    finish(svc, src, dev, "c", "new-tag")
    configure(svc)
    svc.team.tick(221)
    assert len(svc.mail.inbox(member)) == 1
    assert svc.store.claim_message(msg["message_id"])
    svc.store.finish_message(member, msg["message_id"], '{"op":"propose","key":"test","note":"cap"}')
    configure(svc)
    svc.team.tick(222)
    assert len(svc.team.status()["proposals"]) == 1
    assert "new-tag" in svc.mail.inbox(member)[-1]["body"]
    respond(svc, member, {"op": "skip"}, 223)
    configure(svc)
    svc.team.tick(350)
    assert len(svc.mail.inbox(member)) == 2
    assert len(svc.team.status()["proposals"]) == 1
    # Team 从未投递自己的回执，也没消费原派发者的结果。
    assert len(svc.mail.inbox(src)) == 6
    assert all(m["kind"] == "result" and m["status"] == "queued" for m in svc.mail.inbox(src))


def test_named_scope_nested_and_revoked(team):
    svc, src, dev = team
    member, = configure(svc, {"infra": ["agent:codebuddy:dev"]})
    finish(svc, src, dev, "anonymous")
    first = finish(svc, src, "agent:codebuddy:dev", "named", "named-only")
    svc.team.tick(100)
    assert "named-only" in svc.mail.inbox(member)[0]["body"]
    configure(svc, {"infra": [dev]})
    assert svc.mail.inbox(member)[0]["status"] == "failed"
    root = svc.mail.send(src, first["target_id"], "new", "parent")
    assert svc.store.claim_message(root["message_id"])
    finish(svc, root["target_id"], dev, "child", parent=root["message_id"])
    svc.team.tick(200)
    assert len(svc.mail.inbox(member)) == 2
    Path(svc.cfg.team_file).write_text('{"members":[]}')
    svc.team = AgentTeam(svc.mail)
    svc.team.start()
    assert not svc.team.status()["enabled"] and svc.team.status()["error"]
    assert all(m["status"] == "failed" for m in svc.mail.inbox(member))
    assert not svc.store.team_watch(member)
    with pytest.raises(ValueError):
        svc.team.action(member, "claim", "secret")


def test_ignore_wake_descendants_and_invalid_answers(team):
    svc, src, dev = team
    member, = configure(svc)
    svc.mail.schedule(src, "check", "wake", delay_seconds=1)
    svc.store.fire_due_wakes(time.time() + 2)
    wake, = svc.mail.inbox(src)
    assert svc.store.claim_message(wake["message_id"])
    finish(svc, src, dev, "from-wake", parent=wake["message_id"])
    svc.team.tick(100)
    assert not svc.store.endpoint(member)
    finish(svc, src, dev, "user")
    svc.team.tick(160)
    respond(svc, member, {"op": "propose", "key": "x", "note": "x", "command": "bad"}, 162)
    assert svc.team.status()["members"][0]["outcome"] == "invalid"
    assert not svc.team.status()["proposals"]
    svc.team.tick(300)
    assert len(svc.mail.inbox(member)) == 1


def test_proposal_notification_no_loop_and_claim_race(team):
    svc, src, dev = team
    one, two = configure(svc, {"infra": [dev], "qa": [src]})
    finish(svc, src, dev, "new")
    svc.team.tick(100)
    respond(svc, one, {"op": "propose", "key": "Test", "note": "infra"}, 101)
    assert svc.team.action(one, "propose", "test", "same idea")["proposal"] == "infra"
    svc.team.tick(160)
    assert "infra" in svc.mail.inbox(two)[0]["body"]
    respond(svc, two, {"op": "propose", "key": "loop", "note": "bad"}, 161)
    svc.team.tick(300)
    assert len(svc.mail.inbox(one)) == len(svc.mail.inbox(two)) == 1
    assert len(svc.team.status()["proposals"]) == 1

    def claim(aid):
        try:
            return svc.team.action(aid, "claim", "test")["owner"]
        except ValueError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(claim, (one, two)))
    assert claims.count(None) == 1
    owner, = filter(None, claims)
    other = next(aid for aid in (one, two) if aid != owner)
    with pytest.raises(ValueError):
        svc.team.action(other, "complete", "test", "wrong")
    assert svc.team.action(owner, "release", "test")["status"] == "open"
    assert svc.team.action(other, "claim", "test")["owner"] == other
    assert svc.team.action(other, "complete", "test", "landed")["status"] == "done"
    assert svc.team.action(other, "review", "test", "20% faster")["status"] == "reviewed"
    assert svc.team.action(one, "status")["proposals"][0]["review"] == "20% faster"
    with pytest.raises(ValueError):
        svc.team.action(dev, "status")


def test_claim_creates_one_non_delegating_followup(team):
    svc, src, dev = team
    one, two = configure(svc, {"infra": [dev], "qa": [src]})
    finish(svc, src, dev, "work")
    svc.team.tick(100)
    respond(svc, one, {"op": "propose", "key": "reuse", "note": "检查准备流程"}, 101)
    svc.team.tick(160)
    respond(svc, two, {"op": "claim", "key": "reuse"}, 161)
    svc.team.tick(220)
    focus = svc.store.team_watch(two)
    assert focus["focus"] == "reuse"
    assert svc.store.claim_message(focus["last_mid"])
    with pytest.raises(ValueError, match="cannot delegate"):
        svc.mail.send(two, dev, "escalate", "nested", focus["last_mid"])
    svc.store.finish_message(two, focus["last_mid"], '```json\n{"op":"complete","key":"reuse","note":"验收方案"}\n```')
    svc.team.tick(221)
    assert svc.team.status()["proposals"][0]["result"] == "验收方案"
    svc.team.tick(350)
    assert len(svc.mail.inbox(two)) == 2
    assert len(svc.mail.inbox(one)) == 1


def test_config_defaults_and_offline_guards(team, monkeypatch):
    svc, src, dev = team
    monkeypatch.setenv("SUPERAGENT_TEAM_FILE", svc.cfg.team_file)
    monkeypatch.setenv("SUPERAGENT_MCP_MODE", "router")
    assert Config.from_env().team_file == svc.cfg.team_file
    assert Config.from_env().mcp_mode == "router"
    team_file = svc.cfg.team_file
    svc.cfg.team_file = ""
    svc.team.start()
    assert not svc.team.status()["enabled"] and not svc.team.status()["error"]
    svc.cfg.team_file = team_file
    assert configure(svc, {"infra": ["new:unknown"]}) == []
    assert configure(svc, {"infra": ["agent:codebuddy:infra"]}) == []
    monkeypatch.setenv("SUPERAGENT_AGENT_ID", dev)
    monkeypatch.setenv("SUPERAGENT_MESSAGE_ID", "current")
    assert not json.loads(mcp_server.send_agent_task(src, dev, "override", "x"))["ok"]
    assert not json.loads(mcp_server.report_agent_progress("override", "x", "wrong"))["ok"]


def test_real_fake_acp_and_cli(team, monkeypatch, capsys):
    svc, src, dev = team
    member, = configure(svc)
    finish(svc, src, dev, "trigger", "build")
    svc.start()
    assert svc.team.status()['enabled']
    until = time.monotonic() + 15
    while not svc.team.status()["proposals"] or svc.store.relay_runs():
        assert time.monotonic() < until, svc.team.status()
        time.sleep(.05)
    assert svc.mail.inbox(src)[0]["status"] == "done"
    assert len(svc.mail.inbox(member)) == 1
    server = create_server(svc, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:" + str(server.server_port)
    try:
        monkeypatch.setenv("SUPERAGENT_AGENT_ID", member)
        monkeypatch.delenv("SUPERAGENT_MESSAGE_ID", raising=False)
        assert cli.main(["team", "--url", url]) == 0
        assert json.loads(capsys.readouterr().out)["team"]["proposals"][0]["topic"] == "tools"
        assert cli.main(["agent", "team", "--url", url, "--op", "claim", "--key", "tools"]) == 0
        assert json.loads(capsys.readouterr().out)["team"]["owner"] == member
    finally:
        server.shutdown()
        thread.join(3)
        server.server_close()


def test_mcp_role_profiles_and_validation():
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def check(mode):
        params = StdioServerParameters(command=sys.executable, args=["-B", "-m", "superagent.mcp_server"],
            cwd=str(Path(mcp_server.__file__).resolve().parents[1]),
            env={"SUPERAGENT_MCP_MODE": mode, "SUPERAGENT_AUTO_START": "0", "PYTHONUTF8": "1"})
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as client:
                await client.initialize()
                tools = {t.name for t in (await client.list_tools()).tools}
                if mode == "relay":
                    bad = await client.call_tool("agent_wake", {"action": "list", "wake_id": "other"})
                    assert not json.loads(bad.content[0].text)["ok"]
                    bad = await client.call_tool("agent_interaction", {"action": "resolve", "kind": "bad"})
                    assert not json.loads(bad.content[0].text)["ok"]
                return tools

    relay = asyncio.run(check("relay"))
    assert relay == {"list_agents", "send_agent_task", "report_progress", "agent_wake", "agent_interaction"}
    router = asyncio.run(check("router"))
    assert relay | {"agent_inbox", "create_ticket", "get_agent_dashboard"} <= router
    assert "finish_agent_task" not in router
    legacy = asyncio.run(check("legacy"))
    assert router | {"finish_agent_task", "register_agent", "schedule_agent_wake"} <= legacy


def test_team_workspace_patterns_extend_unused_scope_only(team, tmp_path):
    svc, src, dev = team
    member, = configure(svc)
    base = tmp_path / "isolated"
    others = []
    for name, runtime in (("lane-15", "codebuddy"), ("lane-x", "codebuddy"), ("lane-17", "other")):
        directory = base / name / "dragon" / "game"
        directory.mkdir(parents=True)
        target = svc.mail.register(runtime, str(directory), name)["agent_id"]
        others.append(target)
        finish(svc, src, target, name, name)
    assert not svc.team.status()["members"][0]["metrics"]
    path = Path(svc.cfg.team_file)
    config = json.loads(path.read_text(encoding="utf8"))
    config["members"][0]["workspace_patterns"] = [str(base / "lane-{n}" / "dragon" / "game")]
    path.write_text(json.dumps(config), encoding="utf8")
    svc.team.start()
    assert list(svc.team.status()["members"][0]["metrics"]) == [others[0]]
    svc.team.tick(100)
    wake, = svc.mail.inbox(member)
    assert "lane-15" in wake["body"] and "lane-x" not in wake["body"] and "lane-17" not in wake["body"]
    assert str(base) not in wake["body"]
    respond(svc, member, {"op":"skip"}, 101)
    svc.team.start()
    svc.team.tick(300)
    assert len(svc.mail.inbox(member)) == 1
    config["members"][0]["workspace_patterns"] = [str(base / "*" / "dragon" / "game")]
    path.write_text(json.dumps(config), encoding="utf8")
    svc.team.start()
    assert not svc.team.status()["enabled"]


@pytest.mark.parametrize("pattern", ["../lane-{n}", "lane-{n}", "*/lane-{n}", "lane-{n}-{n}", "lane-x"])
def test_workspace_template_is_explicit(pattern, tmp_path):
    from superagent.agent_team import _workspace_pattern
    with pytest.raises(ValueError):
        _workspace_pattern(pattern if pattern == "lane-{n}" else str(tmp_path / pattern))
