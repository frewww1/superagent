"""WorkHub 本人确认卡。隔离数据库、ACP 和飞书通道。"""
import json
import time

import pytest

from superagent import workhub
from superagent.acp_client import AcpError
from superagent.adapters import FeishuWorkHubAdapter
from superagent.config import Config
from superagent.service import ServiceError, SuperagentService


class WorkHubStub:
    def __init__(self):
        self.calls = []
        self.inbox = []
        self.cards = []
        self.results = []
        self.caps = ["ask_card", "seat_channel", "per_owner_receiver"]
        self.thread = ""
        self.failure = None
        self.ack_fail = False
        self.reactions = {}

    def reaction_api(self, args):
        if args == ["whoami"]:
            return {"onBehalfOf": {"openId": "ou_self"}}
        if args[:2] == ["im", "+messages-mget"] and args[3].startswith("om_") and args[3][3:].isdigit():
            return {"data": {"messages": [{"message_id": args[3], "msg_type": "interactive",
                    "sender": {"sender_type": "app", "id": "cli_owner"}, "chat_id": "oc_owner",
                    "deleted": False, "content": "已提交",
                    "message_app_link": "https://applink.feishu.cn/client/chat/open?openChatId=oc_owner&position=7"}]}}
        if args[:2] != ["im", "reactions"]:
            pytest.fail(f"未知飞书动作 {args[:3]}")
        mid = args[4]
        if args[2] == "list":
            return {"data": {"items": [item for (message, emoji), item in self.reactions.items()
                                       if message == mid and emoji == args[-1]], "has_more": False}}
        assert args[2] == "create" and args[5] == "--data"
        emoji = json.loads(args[6])["reaction_type"]["emoji_type"]
        assert (mid, emoji) not in self.reactions
        item = {"operator": {"operator_id": "ou_self", "operator_type": "user"},
                "reaction_type": {"emoji_type": emoji}, "reaction_id": "r-" + mid}
        self.reactions[mid, emoji] = item
        return {"data": item}

    def request(self, path, body=None, timeout=4):
        self.calls.append((path, body))
        if path == "/seat/register":
            return {"ok": True, "caps": self.caps, "seat": {"thread_key": self.thread, "seat_id": body["seat_id"]}}
        if path.endswith("/notify"):
            if body["kind"] == "ask_result":
                self.results.append(body)
                return {"ok": True}
            self.cards.append(body)
            if isinstance(self.failure, dict):
                return self.failure
            if self.failure:
                raise self.failure
            return {"ok": True, "message_id": f"om_{len(self.cards)}"}
        if path.endswith("/inbox?since=0"):
            return {"ok": True, "messages": list(self.inbox)}
        if path.endswith("/ack"):
            if self.ack_fail:
                raise TimeoutError()
            self.inbox = [msg for msg in self.inbox if msg["seq"] > body["seq"]]
            return {"ok": True}
        assert path.endswith("/heartbeat")
        return {"ok": True}

    def choose(self, index, seq=1, source="feishu", kind="ask_answer", **fields):
        call_id = self.cards[-1]["ask"]["tool_call_id"]
        self.inbox.append({"seq": seq, "kind": kind, "source": source,
                           "payload": {"tool_call_id": call_id,
                                       "answers": [{"questionIndex": 0, "optionIndexes": [index]}],
                                       **fields}})


@pytest.fixture
def setup_service(tmp_path, monkeypatch):
    stub = WorkHubStub()
    monkeypatch.setattr(workhub, "_request", stub.request)
    monkeypatch.setattr("superagent.adapters._run_cli", lambda cli, args, **kw: stub.reaction_api(args))
    svc = SuperagentService(Config(data_dir=str(tmp_path), cwd=str(tmp_path), auto_wake=False,
                                  topic_agent_enabled=False, meegle_adapter_enabled=False))
    svc.store.create_super("s-1", "main", "conv", str(tmp_path), "fake")
    try:
        yield svc, stub
    finally:
        svc.close()


def new_ticket(svc, source="feishu", policy="confirm", workflow=""):
    return svc.create_ticket("s-1", "活动预览", summary="检查预览页面", requester="小林",
                             source=source, dispatch_policy=policy, workflow=workflow,
                             instructions="不发送内部指令")["ticket_id"]


def send_card(svc):
    tid = new_ticket(svc)
    assert svc._dispatcher_once()["waiting_confirmation"] == [tid]
    assert svc.process_outbound_once()["sent"] == 1
    return tid


def test_new_feishu_review_only_and_no_duplicate_approval(setup_service, monkeypatch):
    svc, stub = setup_service
    svc.cfg.workhub_cards_enabled = False
    old = new_ticket(svc)
    svc.cfg.workhub_cards_enabled = True
    other = new_ticket(svc, "meegle")
    manual = new_ticket(svc, policy="manual")
    consult = new_ticket(svc, policy="auto")
    review = new_ticket(svc, policy="auto", workflow="sgr-review")
    started = []

    def spawn(*args, ticket_id, **kwargs):
        started.append(ticket_id)
        svc.store.update_ticket(ticket_id, status="working")
        return {"worker_id": "w-1"}

    monkeypatch.setattr(svc, "spawn_worker", spawn)
    snapshot = svc.store.get_ticket(review)
    assert set(svc._dispatcher_once()["waiting_confirmation"]) == {review, other, old}
    assert started == [consult]
    assert not svc._request_ticket_confirmation(snapshot)
    assert not svc._dispatcher_once()["waiting_confirmation"]
    for tid in (old, other, manual, consult):
        assert not svc.get_ticket(tid)["outbound"]
    for kind in ("ask_user", "notify_user"):
        with pytest.raises(ServiceError, match="WorkHub"):
            svc.create_ticket_outbound(review, kind, text="请确认", target={"chat_id": "群"})
    assert svc.process_outbound_once()["sent"] == 1
    assert svc.process_outbound_once()["sent"] == 0
    assert len(stub.cards) == 1
    card = stub.cards[0]
    assert card["kind"] == "ask" and review in card["title"]
    assert card["title"].startswith("【AI回复】")
    assert "receive_id" not in card and "chat_id" not in card
    assert "不发送内部指令" not in json.dumps(card, ensure_ascii=False)
    q, = card["ask"]["questions"]
    assert all(x in q["question"] for x in ("小林", "活动预览", "检查预览页面", "sgr-review"))
    assert [o["label"] for o in q["options"]] == ["执行", "暂缓", "取消"]
    assert not q["multiSelect"]
    assert not FeishuWorkHubAdapter(svc, "s-1", svc.cfg)._normalize_item(
        {"messageId": "1", "chatId": "2", "text": card["title"], "chatType": 1})
    svc.add_ticket_input(review, "执行", sender="来源群")
    svc._dispatcher_once()
    assert started == [consult]
    stub.choose(0)
    svc.process_outbound_once()
    svc._dispatcher_once()
    assert started == [consult, review]


@pytest.mark.parametrize("index,status,policy", [
    (0, "open", "auto"), (1, "waiting_human", "confirm"), (2, "cancelled", "confirm"),
])
def test_choice_after_restart_and_ack_lost(setup_service, index, status, policy):
    svc, stub = setup_service
    tid = send_card(svc)
    seat = svc.workhub.seat_id
    svc.close()
    restarted = SuperagentService(svc.cfg)
    try:
        assert restarted.workhub.seat_id == seat
        stub.choose(index)
        stub.ack_fail = True
        restarted.process_outbound_once()
        assert stub.inbox
        stub.ack_fail = False
        restarted.workhub.next_poll = 0
        stub.choose((index + 1) % 3, seq=2)
        restarted.process_outbound_once()
        assert not stub.inbox
        assert len(stub.cards) == 1
        assert all(r["message_id"] == "om_1" and r["ask_result"]["ok"] for r in stub.results)
        assert len(stub.results) == 2
        ticket = restarted.get_ticket(tid)
        assert (ticket["status"], ticket["dispatch_policy"]) == (status, policy)
        assert bool(ticket["closed_at"]) == (index == 2)
        assert bool(ticket["open_question"]) == (index == 1)
        assert ticket["waiting_on"] == ("human" if index == 1 else "")
        assert len([x for x in ticket["history"] if x["kind"] == "workhub_choice"]) == 1
        assert ticket["outbound"][0]["choice"] == ("执行", "暂缓", "取消")[index]
        if index == 1:
            assert not restarted._dispatcher_once()["waiting_confirmation"]
    finally:
        restarted.close()


def test_only_owner_structured_single_choice(setup_service):
    svc, stub = setup_service
    tid = send_card(svc)
    stub.choose(0, source="panel")
    stub.choose(0, seq=2, kind="prompt")
    stub.choose(0, seq=3, tool_call_id=tid + ":wrong")
    stub.choose(0, seq=4, cancel=True)
    stub.choose(False, seq=5)
    stub.choose(-1, seq=6)
    stub.choose(0, seq=7, answers=[{"questionIndex": 0, "optionIndexes": [0, 1]}])
    stub.choose(0, seq=8, answers=[{"questionIndex": 0, "text": "执行"}])
    stub.choose(0, seq=9, answers=[])
    svc.process_outbound_once()
    assert not stub.inbox
    assert all(not result["ask_result"]["ok"] for result in stub.results)
    assert svc.get_ticket(tid)["status"] == "waiting_human"
    svc.close_ticket(tid)
    svc.update_ticket(tid, status="open")
    svc._dispatcher_once()
    stub.choose(0, seq=10)
    svc.process_outbound_once()
    assert stub.results[-1]["ask_result"]["code"] == "not_found"
    assert svc.get_ticket(tid)["status"] == "waiting_human"
    assert len(stub.cards) == 1


def test_no_fallback_on_unavailable_workhub_or_cancelled_ticket(setup_service):
    svc, stub = setup_service
    tid = new_ticket(svc)
    svc._dispatcher_once()
    stub.caps.clear()
    assert svc.process_outbound_once(now=1)["failed"] == 1
    stub.caps.extend(["ask_card", "seat_channel", "per_owner_receiver"])
    stub.thread = "non-private"
    assert svc.process_outbound_once(now=20)["failed"] == 1
    assert not stub.cards
    svc.close_ticket(tid, "done")
    assert svc.process_outbound_once(now=100)["cancelled"] == 1
    assert not stub.cards


@pytest.mark.parametrize("failure", [TimeoutError(), {"ok": False, "error": "服务端响应超时"},
                                     {"ok": True, "message_id": ""}])
def test_unconfirmed_delivery_never_resends(setup_service, failure):
    svc, stub = setup_service
    tid = new_ticket(svc)
    svc._dispatcher_once()
    stub.failure = failure
    assert svc.process_outbound_once(now=10)["dead"] == 1
    assert svc.process_outbound_once(now=400)["sent"] == 0
    assert len(stub.cards) == 1
    assert svc.get_ticket(tid)["status"] == "waiting_human"
    assert any(e["type"] == "outbound_dead" for e in svc.list_events("s-1"))
    tid2 = new_ticket(svc)
    svc._dispatcher_once()
    assert svc.store.claim_due_ticket_outbound(500)["ticket_id"] == tid2
    assert svc.process_outbound_once(now=600)["dead"] == 1
    assert len(stub.cards) == 1


def test_topic_deadline_and_reload_only_missing_session(setup_service, monkeypatch):
    svc, _ = setup_service
    svc.cfg.topic_agent_enabled = True
    svc.store.set_adapter_state("topic_agent", "session", {
        "conversation_id": "lost", "prompt_injected_at": "old",
        "rules_version": svc._TOPIC_AGENT_RULES_VERSION})
    calls = []

    def classify(**kw):
        calls.append(kw)
        if kw["conversation_id"] == "lost":
            raise AcpError("session/load: Conversation not found")
        if kw["conversation_id"] == "fresh":
            raise AcpError("session/prompt: timed out")
        return {"session_id": "fresh", "result": json.dumps(
            {"decisions": [{"message_id": "m1", "action": "new"}]})}

    monkeypatch.setattr("superagent.service.run_turn", classify)
    msg = {"message_id": "m1", "chat_id": "c1", "sender": "Alice", "trigger": "dm", "text": "请查一下"}
    base = int(time.time()) - 120
    assert svc.process_topic_messages("s-1", [msg], now=base)["created"] == 1
    assert [c["conversation_id"] for c in calls] == ["lost", None]
    assert svc._TOPIC_AGENT_RULES in calls[1]["prompt"]
    assert svc.store.get_adapter_state("topic_agent", "session")["conversation_id"] == "fresh"
    assert not svc.flush_topic_handoffs("s-1", now=base + 119)["handed"]
    assert svc.flush_topic_handoffs("s-1", now=base + 120)["handed"] == 1
    with pytest.raises(AcpError, match="timed out"):
        svc._run_topic_agent("s-1", [msg], [])
    assert len(calls) == 3


@pytest.fixture
def dispatch_group(setup_service, monkeypatch):
    svc, stub = setup_service
    svc.cfg.feishu_dispatch_chat_id = "oc_dispatch"
    svc.cfg.feishu_owner_chat_id = "oc_unrelated"
    info = dict(owner_id="ou_self", user_count="1", bot_count="0", chat_type="private", external=False)
    sent = []

    def run(command, args, **kwargs):
        if args == ["whoami"]:
            return {"onBehalfOf": {"openId": "ou_self"}}
        if args[:3] == ["im", "chats", "get"]:
            assert args[3:] == ["--chat-id", "oc_dispatch"]
            return {"data": info}
        if args[:2] == ["im", "reactions"]:
            return stub.reaction_api(args)
        if args[:2] == ["im", "+messages-mget"]:
            if not args[3].startswith("om_group"):
                return stub.reaction_api(args)
            card = json.loads(sent[int(args[3].removeprefix("om_group"))-1])
            return {"data": {"messages": [{"message_id": args[3], "msg_type": "interactive",
                    "deleted": False, "chat_id": "oc_dispatch", "content": json.dumps(
                        [e for e in card["elements"] if e["tag"] == "note"]),
                    "sender": {"sender_type": "user", "id": "ou_self"}}]}}
        if args[:3] == ["im", "messages", "patch"]:
            assert args[3] == "--message-id" and args[4].startswith("om_group")
            assert args[5] == "--data"
            sent.append(json.loads(args[6])["content"])
            return {"ok": True, "data": {}}
        assert args[:7] == ["im", "+messages-send", "--chat-id", "oc_dispatch",
                            "--msg-type", "interactive", "--content"]
        assert args[8] == "--idempotency-key" and len(args[9]) <= 50
        sent.append(args[7])
        return {"ok": True, "data": {"message_id": f"om_group{len(sent)}"}}

    monkeypatch.setattr("superagent.adapters._run_cli", run)
    return svc, stub, info, sent


def test_dispatch_chat_configuration(monkeypatch, tmp_path):
    monkeypatch.delenv("SUPERAGENT_FEISHU_DISPATCH_CHAT_ID", raising=False)
    assert not Config.from_env(data_dir=str(tmp_path)).feishu_dispatch_chat_id
    (tmp_path / "dispatch_chat_id").write_text("oc_local\n", encoding="utf-8-sig")
    assert Config.from_env(data_dir=str(tmp_path)).feishu_dispatch_chat_id == "oc_local"
    monkeypatch.setenv("SUPERAGENT_FEISHU_DISPATCH_CHAT_ID", "oc_override")
    assert Config.from_env(data_dir=str(tmp_path)).feishu_dispatch_chat_id == "oc_override"
    monkeypatch.setenv("SUPERAGENT_FEISHU_DISPATCH_CHAT_ID", "")
    assert not Config.from_env(data_dir=str(tmp_path)).feishu_dispatch_chat_id


@pytest.mark.parametrize("choice,phrase", [(0, "已派发"), (1, "已暂缓"), (2, "已取消")])
def test_dispatch_group_and_workhub_are_independent(dispatch_group, choice, phrase):
    svc, stub, _, sent = dispatch_group
    tid = new_ticket(svc)
    svc.store.update_ticket(tid, reply_target={"open_chat_id": "oc_source", "open_message_id": "om_origin"})
    svc._dispatcher_once()
    assert svc.process_outbound_once()["sent"] == 2
    assert len(stub.cards) == len(sent) == 1
    assert "待确认" in sent[0] and tid in sent[0] and "WorkHub" in sent[0]
    assert all(s not in sent[0] for s in ("小林", "不发送内部指令", "检查预览页面"))
    content = json.loads(sent[0])
    assert content["header"]["template"] == "orange"
    buttons = content["elements"][-1]["actions"]
    assert buttons[0]["url"].endswith("openChatId=oc_owner&position=7")
    assert buttons[1]["url"].endswith("/ui/tickets?ticket=" + tid)
    assert all("value" not in b for b in buttons)
    assert not FeishuWorkHubAdapter(svc, "s-1", svc.cfg)._normalize_item(
        {"messageId": "1", "chatId": "local", "text": sent[0], "isAtMe": True})
    svc._dispatcher_once()
    stub.choose(choice)
    svc.process_outbound_once()
    if choice == 0:
        assert len(sent) == 1 and svc.get_ticket(tid)["status"] == "open"
        svc.store.create_worker("w-a", "s-1", "title", "task", "fake", svc.cfg.cwd, ticket_id=tid)
        svc._ticket_on_worker_started("w-a")
        svc.process_outbound_once()
        svc._ticket_on_worker_started("w-a")
    assert len(stub.cards) == 1 and len(sent) == 2 and phrase in sent[-1]
    emoji = ("CheckMark", "Alarm", "CrossMark")[choice]
    assert set(stub.reactions) == {("om_group1", emoji), ("om_1", emoji)}
    assert ("✅ 通过", "⏰ 暂缓", "❌ 拒绝")[choice] in sent[-1]
    assert "去 WorkHub 确认" not in sent[-1]
    notices = [a for a in svc.get_ticket(tid)["outbound"] if a["kind"] == "dispatch_notice"]
    assert [a["provider_message_id"] for a in notices] == ["om_group1", "om_group1"]
    assert svc.process_outbound_once()["sent"] == 0
    assert not svc.store.get_ticket(tid)["outbound_pending"]


@pytest.mark.parametrize("changed", [dict(user_count="2"), dict(bot_count=1), dict(owner_id="ou_other"),
                                     dict(chat_type="public"), dict(external=True)])
def test_dispatch_group_private_target_and_stale_retry(dispatch_group, changed):
    svc, stub, info, sent = dispatch_group
    tid = new_ticket(svc)
    svc._dispatcher_once()
    safe = dict(info)
    info.update(changed)
    stats = svc.process_outbound_once(now=1)
    assert stats["failed"] == stats["sent"] == 1 and not sent and len(stub.cards) == 1
    info.update(safe)
    svc.close_ticket(tid)
    assert svc.process_outbound_once(now=50)["sent"] == 1
    assert len(sent) == 1 and "已关闭 · 未派发" in sent[0]
    assert [a["status"] for a in svc.get_ticket(tid)["outbound"]] == ["sent", "cancelled", "sent"]


def test_dispatch_group_manual_auto_failure_restart_and_retarget(dispatch_group, monkeypatch):
    svc, stub, info, sent = dispatch_group
    manual = new_ticket(svc, policy="manual")
    svc.process_outbound_once()
    assert "待手动派发" in sent[-1] and manual in sent[-1]
    tid = new_ticket(svc, policy="auto")

    def fail(*args, **kwargs):
        raise ValueError("sensitive details")

    monkeypatch.setattr(svc, "spawn_worker", fail)
    svc._dispatcher_once()
    svc._dispatcher_once()
    svc.process_outbound_once()
    assert len(sent) == 2 and "派发失败" in sent[-1] and "sensitive" not in sent[-1]
    svc.store.create_worker("w-new", "s-1", "title", "task", "fake", svc.cfg.cwd, ticket_id=tid)
    svc._ticket_on_worker_started("w-new")
    svc._ticket_on_worker_finalized("w-new", "completed", "result", "")
    svc.close_ticket(tid)
    assert not stub.cards
    svc.close()
    restarted = SuperagentService(svc.cfg)
    try:
        assert restarted.process_outbound_once()["sent"] == 1
        assert len(sent) == 3 and "已结单" in sent[-1] and tid in sent[-1]
        assert restarted.store.get_ticket(tid)["outbound"][-1]["provider_message_id"] == "om_group2"
        assert restarted.process_outbound_once()["sent"] == 0
        new_ticket(restarted, source="meegle")
        restarted._dispatcher_once()
        restarted.cfg.feishu_dispatch_chat_id = "oc_changed"
        assert restarted.process_outbound_once()["cancelled"] == 1
        assert len(sent) == 3 and not stub.cards
    finally:
        restarted.close()


def test_waiting_capacity_and_race_during_membership_check(dispatch_group, monkeypatch):
    svc, stub, _, sent = dispatch_group
    svc.cfg.dispatcher_max_concurrency = 1
    svc.store.create_worker("w-busy", "s-1", "running", "task", "fake", svc.cfg.cwd, status="running")
    tid = new_ticket(svc, policy="auto")
    svc._dispatcher_once()
    svc._dispatcher_once()
    assert svc.process_outbound_once()["sent"] == 1
    assert "并发已满" in sent[0] and tid in sent[0]
    other = new_ticket(svc, policy="manual")

    def check(cfg):
        if svc.store.get_ticket(other)["status"] == "open":
            svc.store.create_worker("w-b", "s-1", "title", "task", "fake", svc.cfg.cwd, ticket_id=other)
            svc._ticket_on_worker_started("w-b")

    monkeypatch.setattr("superagent.adapters._verify_dispatch_chat", check)
    stats = svc.process_outbound_once()
    assert stats["cancelled"] == stats["sent"] == 1
    assert len(sent) == 2 and "已派发" in sent[-1] and other in sent[-1]
    assert not stub.cards


def test_dispatch_group_retry_keeps_key_and_only_new_transitions(dispatch_group, monkeypatch):
    svc, stub, info, sent = dispatch_group
    svc.cfg.feishu_dispatch_chat_id = ""
    old = new_ticket(svc, source="meegle")
    svc._dispatcher_once()
    svc.cfg.feishu_dispatch_chat_id = "oc_dispatch"
    svc._dispatcher_once()
    assert not svc.get_ticket(old)["outbound"]
    tid = new_ticket(svc, source="meegle")
    svc._dispatcher_once()
    info["user_count"] = 2
    assert svc.process_outbound_once(now=10)["failed"] == 1
    key = svc.get_ticket(tid)["outbound"][0]["idempotency_key"]
    info["user_count"] = 1
    assert not svc.process_outbound_once(now=11)["sent"]
    assert svc.process_outbound_once(now=30)["sent"] == 1
    action, = svc.get_ticket(tid)["outbound"]
    assert action["idempotency_key"] == key and action["attempts"] == 2
    assert not stub.cards and len(sent) == 1 and "/confirm#" in sent[0]


def test_group_card_patch_failure_does_not_duplicate_and_deletion_can_replace(dispatch_group, monkeypatch):
    from superagent import adapters

    svc, _, _, sent = dispatch_group
    tid = new_ticket(svc, policy="manual")
    assert svc.process_outbound_once(now=1)["sent"] == 1
    original = adapters._run_cli
    deleted = False
    patches = []

    def run(cli, args, **kwargs):
        if args[:3] == ["im", "messages", "patch"]:
            patches.append(args[4])
            raise adapters.AdapterError("temporary")
        if args[:2] == ["im", "+messages-mget"]:
            return {"data": {"messages": [{"message_id": args[3], "chat_id": "oc_dispatch", "deleted": deleted}]}}
        return original(cli, args, **kwargs)

    monkeypatch.setattr(adapters, "_run_cli", run)
    svc.close_ticket(tid, "cancelled")
    assert svc.process_outbound_once(now=2)["failed"] == 1
    assert len(sent) == 1 and patches == ["om_group1"]
    deleted = True
    assert svc.process_outbound_once(now=20)["sent"] == 1
    assert len(sent) == 2 and patches == ["om_group1", "om_group1"]
    assert svc.store.get_ticket(tid)["outbound"][-1]["provider_message_id"] == "om_group2"


def test_group_card_scoped_by_ticket_and_chat(dispatch_group, monkeypatch):
    from superagent import adapters

    svc, _, info, sent = dispatch_group
    a, b = new_ticket(svc, policy="manual"), new_ticket(svc, policy="manual")
    assert svc.process_outbound_once()["sent"] == 2
    t = svc.get_ticket(a)
    first = t["outbound"][0]
    reply = adapters._send_outbound_action(svc, t, first, svc.cfg)
    assert reply["message_id"] == first["provider_message_id"] and len(sent) == 2
    svc.close_ticket(b)
    assert svc.process_outbound_once()["sent"] == 1
    second = svc.store.get_ticket(b)["outbound"][-1]
    assert second["provider_message_id"] != reply["message_id"]
    assert "已关闭" in sent[-1] and b in sent[-1] and a not in sent[-1]
    svc.cfg.feishu_dispatch_chat_id = "oc_new"
    with pytest.raises(adapters.AdapterError):
        adapters._send_outbound_action(svc, t, first, svc.cfg)
    args_seen = []
    monkeypatch.setattr(adapters, "_run_cli", lambda cli, args, **kw: (
        args_seen.append(args) or {"data": {"message_id": "om_new"}}))
    fresh = svc._dispatch_notice(t, "manual")
    assert adapters._send_outbound_action(svc, t, fresh, svc.cfg)["message_id"] == "om_new"
    assert args_seen[0][:4] == ["im", "+messages-send", "--chat-id", "oc_new"]


def test_group_card_lifecycle_and_private_link_rules(dispatch_group):
    from superagent.dispatch_cards import _confirmation_url

    svc, stub, _, sent = dispatch_group
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    t = svc.get_ticket(tid)
    mid = t["outbound"][0]["provider_message_id"]
    for link in ("javascript:alert(1)", "https://example.org", "https://applink.feishu.cn/client/chat/open?bad"):
        assert not _confirmation_url(t, lambda *a, **k: {"data": {"messages": [{
            "message_id": mid, "msg_type": "interactive", "message_app_link": link}]}})
    stub.choose(0)
    svc.process_outbound_once()
    svc.store.create_worker("w-life", "s-1", "title", "task", "fake", svc.cfg.cwd, ticket_id=tid)
    svc._ticket_on_worker_started("w-life")
    svc.process_outbound_once()
    svc._ticket_on_worker_finalized("w-life", "completed", "sensitive result", "")
    svc.process_outbound_once()
    assert "待收尾" in sent[-1] and "sensitive result" not in sent[-1]
    svc.close_ticket(tid)
    svc.process_outbound_once()
    assert "已结单" in sent[-1]
    assert len({a["provider_message_id"] for a in svc.get_ticket(tid)["outbound"]
                if a["kind"] == "dispatch_notice"}) == 1


def _pending_group(dispatch_group, source="feishu"):
    svc, stub, _, sent = dispatch_group
    tid = new_ticket(svc, source=source)
    svc._dispatcher_once()
    svc.process_outbound_once()
    card = json.loads(sent[-1])
    buttons = card["elements"][-2]["actions"]
    assert [b["text"]["content"] for b in buttons] == ["执行", "暂缓", "取消"]
    token = buttons[0]["url"].split("/")[-1]
    for b, op in zip(buttons, ["execute", "defer", "cancel"]):
        assert b["url"] == f"http://127.0.0.1:{svc.cfg.feishu_confirm_port}/confirm#{tid}/{op}/{token}"
    return tid, token


@pytest.mark.parametrize("action,status,policy,phase", [
    ("execute", "open", "auto", "approved"),
    ("defer", "waiting_human", "confirm", "deferred"),
    ("cancel", "cancelled", "confirm", "cancelled")])
@pytest.mark.parametrize("source", ["feishu", "meegle"])
def test_group_decision_once(dispatch_group, monkeypatch, action, status, policy, phase, source):
    from superagent import dispatch_confirm as dc
    svc, stub, _, sent = dispatch_group
    tid, token = _pending_group(dispatch_group, source)
    before = svc.get_ticket(tid)
    mid = before["outbound"][-1]["provider_message_id"]
    assert dc.decide(svc, tid, action, token)["ticket_id"] == tid
    assert svc.get_ticket(tid) == before
    checked = []
    monkeypatch.setattr(dc, "_check_original", lambda cfg, msg, nonce: checked.append((msg, nonce)))
    svc._dispatch_wakeup.clear()
    assert dc.decide(svc, tid, action, token, submit=True)["phase"] == phase
    assert checked == [(mid, token)] and svc._dispatch_wakeup.is_set() == (action == "execute")
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token, submit=True)
    if source == "feishu":
        stub.choose(0)
    svc.process_outbound_once()
    if source == "feishu":
        assert stub.results[-1]["ask_result"]["code"] == "not_found"
    result = svc.get_ticket(tid)
    assert (result["status"], result["dispatch_policy"]) == (status, policy)
    assert len([h for h in result["history"] if h["kind"] == "group_choice"]) == 1
    assert result["outbound"][-1]["provider_message_id"] == mid
    assert result["outbound"][-1]["phase"] == phase
    emoji = {"execute": "CheckMark", "defer": "Alarm", "cancel": "CrossMark"}[action]
    assert set(stub.reactions) == ({(mid, emoji), ("om_1", emoji)} if source == "feishu" else {(mid, emoji)})
    assert "/confirm#" not in sent[-1]
    if action == "execute":
        started = []
        def spawn(*args, ticket_id, **kwargs):
            started.append(ticket_id)
            svc.store.update_ticket(ticket_id, status="working")
            return {"worker_id": "w-test"}
        monkeypatch.setattr(svc, "spawn_worker", spawn)
        svc._dispatcher_once()
        svc._dispatcher_once()
        assert started == [tid]


def test_group_choice_rejects_obsolete_and_foreign(dispatch_group, monkeypatch):
    from superagent import dispatch_confirm as dc
    svc, stub, info, sent = dispatch_group
    tid, token = _pending_group(dispatch_group)
    for args in ((tid, "other", token), (tid, "execute", "a"*32), ("t-other", "defer", token)):
        with pytest.raises(dc.StaleDecision):
            dc.decide(svc, *args, submit=True)
    info["user_count"] = 2
    with pytest.raises(dc.adapters.AdapterError):
        dc.decide(svc, tid, "execute", token, submit=True)
    info["user_count"] = 1
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token, submit=True)
    svc.cfg.feishu_dispatch_chat_id = "oc_other"
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token)
    svc.cfg.feishu_dispatch_chat_id = "oc_dispatch"
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"
    svc.store.update_ticket(tid, instructions="another request")
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token)
    svc.close_ticket(tid)
    svc.update_ticket(tid, status="open", instructions="不发送内部指令")
    svc._dispatcher_once()
    svc.process_outbound_once()
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token)
    assert token not in sent[-1]


def test_group_choice_racing_with_workhub_and_active_worker(dispatch_group, monkeypatch):
    from superagent import dispatch_confirm as dc
    svc, stub, info, sent = dispatch_group
    tid, token = _pending_group(dispatch_group)
    monkeypatch.setattr(dc, "_check_original", lambda *args: None)
    svc.store.create_worker("w-live", "s-1", "test", "task", "fake", svc.cfg.cwd, status="running", ticket_id=tid)
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "cancel", token, submit=True)
    svc.store.update_worker("w-live", status="completed")
    def concurrent(*args):
        stub.choose(1)
        svc.process_outbound_once()
    monkeypatch.setattr(dc, "_check_original", concurrent)
    with pytest.raises(dc.StaleDecision):
        dc.decide(svc, tid, "execute", token, submit=True)
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"
    assert "已暂缓" in sent[-1]


def test_group_local_server_and_preview(dispatch_group, monkeypatch):
    import http.client
    from superagent import dispatch_confirm as dc
    svc, stub, info, sent = dispatch_group
    svc.cfg.feishu_confirm_port = 0
    server = dc.ConfirmServer(svc)
    svc.cfg.feishu_confirm_port = server.server_port
    server.start()
    try:
        tid, token = _pending_group(dispatch_group, "meegle")
        port = server.server_port
        def call(method, path, **extra):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
            try:
                body = json.dumps({"tid":tid, "token":token, "action":"execute"}) if method=="POST" else None
                headers = {"Content-Type":"application/json", "Origin": f"http://127.0.0.1:{port}",
                           "X-Superagent-Confirm": "1", **extra}
                conn.request(method, path, body, headers)
                resp = conn.getresponse()
                return resp.status, resp.read()
            finally:
                conn.close()
        assert call("GET", "/confirm")[0] == 200
        assert call("GET", "/decide")[0] == 404
        assert call("POST", "/decide", Origin="https://other.example")[0] == 403
        assert call("POST", "/decide", Host="other.example")[0] == 403
        assert call("POST", "/preview")[0] == 200
        assert svc.store.get_ticket(tid)["status"] == "waiting_human"
        monkeypatch.setattr(dc, "_check_original", lambda *a: None)
        assert call("POST", "/decide")[0] == 200
        assert call("POST", "/decide")[0] == 409
        assert svc.store.get_ticket(tid)["status"] == "open"
    finally:
        server.close()


def test_pending_card_upgrade_only_patches_bound_messages_and_survives_retry(dispatch_group, monkeypatch):
    from superagent import adapters
    svc, stub, info, sent = dispatch_group
    svc.cfg.feishu_confirm_port = 0
    a = new_ticket(svc, source="meegle")
    svc._dispatcher_once()
    svc.process_outbound_once()
    assert "/confirm#" not in sent[0]
    svc.cfg.feishu_dispatch_chat_id = ""
    b = new_ticket(svc, source="meegle")
    svc._dispatcher_once()
    svc.cfg.feishu_dispatch_chat_id = "oc_dispatch"
    svc.cfg.feishu_confirm_port = 8766
    svc._upgrade_confirmation_cards()
    svc._upgrade_confirmation_cards()
    assert not svc.store.get_ticket(b)["outbound"]
    assert len(svc.store.get_ticket(a)["outbound"]) == 2
    assert svc.process_outbound_once()["sent"] == 1
    assert "/confirm#" in sent[-1] and not stub.cards
    assert {x["provider_message_id"] for x in svc.store.get_ticket(a)["outbound"]} == {"om_group1"}
    svc._upgrade_confirmation_cards()
    assert svc.process_outbound_once()["sent"] == 0
    svc.cfg.feishu_confirm_port = 8767
    svc._upgrade_confirmation_cards()
    old = adapters._run_cli
    def unavailable(cli, args, **kw):
        if args[:3] == ["im", "messages", "patch"]:
            raise adapters.AdapterError("exceeded update time limit")
        return old(cli, args, **kw)
    monkeypatch.setattr(adapters, "_run_cli", unavailable)
    assert svc.process_outbound_once()["failed"] == 1
    assert len(sent) == 2


def test_confirm_readback_requires_owner_message_and_live_card(dispatch_group, monkeypatch):
    from superagent import dispatch_confirm as dc
    svc, _, info, sent = dispatch_group
    tid, token = _pending_group(dispatch_group, "meegle")
    orig = dc.adapters._run_cli
    message = {"sender": {"id":"ou_self", "sender_type":"user"}, "chat_id":"oc_dispatch",
               "message_id":"om_group1", "msg_type":"interactive", "content":sent[-1], "deleted":False}
    def mock(cli, args, **kwargs):
        if args[:2] == ["im","+messages-mget"]:
            return {"data":{"messages":[message]}}
        return orig(cli, args, **kwargs)
    monkeypatch.setattr(dc.adapters,"_run_cli",mock)
    for k,v in (("deleted",True),("chat_id","oc_other"),("message_id","om_other"),
                ("sender",{"id":"ou_other","sender_type":"user"}),("content","unrelated")):
        before = message[k]
        message[k]=v
        with pytest.raises(dc.StaleDecision):
            dc.decide(svc,tid,"execute",token,submit=True)
        message[k]=before
    assert dc.decide(svc,tid,"defer",token,submit=True)["phase"]=="deferred"


def _mobile(dispatch_group, monkeypatch):
    svc, stub, info, sent = dispatch_group
    from superagent import adapters
    svc.cfg.feishu_mobile = True
    previous = adapters._run_cli

    def run(command, args, **kwargs):
        if args[:2] == ["im", "+messages-mget"] and args[3][3:].isdigit():
            tid = stub.cards[int(args[3].split("_")[-1])-1]["ask"]["questions"][0]["header"]
            return {"data":{"messages":[{"message_id":args[3],"msg_type":"interactive","deleted":False,
                    "sender":{"sender_type":"app","id":"cli_owner"},"chat_id":"oc_owner",
                    "content":tid+" 执行 暂缓 取消",
                    "message_app_link":"https://applink.feishu.cn/client/chat/open?openChatId=oc_owner&position=7"}]}}
        if args[:2] == ["im", "+chat-members-list"]:
            return {"data":{"chat_id":"oc_dispatch","bots":[{"app_id":"cli_superagent"}]}}
        return previous(command,args,**kwargs)

    monkeypatch.setattr(adapters, "_run_cli", run)
    return svc, stub, info, sent


@pytest.mark.parametrize("source", ["feishu","meegle"])
@pytest.mark.parametrize("index,status", [(0, "open"), (1, "waiting_human"), (2, "cancelled")])
def test_cross_device_choice(dispatch_group, monkeypatch, source, index, status):
    svc, stub, _, sent = _mobile(dispatch_group, monkeypatch)
    tid = new_ticket(svc, source=source)
    svc._dispatcher_once()
    assert svc.process_outbound_once()["sent"] == 2
    assert len(sent) == len(stub.cards) == 1
    assert "127.0.0.1" not in sent[0] and "/confirm#" not in sent[0]
    action, = json.loads(sent[0])["elements"][-1]["actions"]
    assert action["url"].endswith("openChatId=oc_owner&position=7")
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"
    svc._upgrade_confirmation_cards()
    assert not svc.process_outbound_once()["sent"]
    stub.choose(index)
    svc.process_outbound_once()
    assert svc.store.get_ticket(tid)["status"] == status
    assert len([e for e in svc.store.list_ticket_history(tid) if e["kind"] == "workhub_choice"]) == 1
    emoji = ("CheckMark", "Alarm", "CrossMark")[index]
    assert set(stub.reactions) == {("om_group1", emoji), ("om_1", emoji)}
    stub.choose(index, seq=2)
    svc.process_outbound_once()
    assert len([e for e in svc.store.list_ticket_history(tid) if e["kind"] == "workhub_choice"]) == 1


def test_mobile_explicit_upgrade_is_bound_once(dispatch_group, monkeypatch):
    svc, stub, _, sent = dispatch_group
    svc.cfg.workhub_cards_enabled = False
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    assert len(sent)==1 and "/confirm#" in sent[0]
    svc.cfg.workhub_cards_enabled = True
    _mobile(dispatch_group, monkeypatch)
    svc._upgrade_confirmation_cards()
    assert svc.process_outbound_once()["sent"] == 1 and not stub.cards
    assert "领卡" in sent[-1] and "127.0.0.1" not in sent[-1]
    assert not svc.attach_mobile_choice(tid, "om_wrong")
    assert svc.attach_mobile_choice(tid, "om_group1")
    assert not svc.attach_mobile_choice(tid, "om_group1")
    assert svc.process_outbound_once()["sent"] == 2
    assert len(stub.cards)==1 and "127.0.0.1" not in sent[-1]
    assert "applink.feishu.cn" in sent[-1]
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"
    svc._upgrade_confirmation_cards()
    assert not svc.process_outbound_once()["sent"]


def test_webhook_binding_and_idempotent_readback(dispatch_group, monkeypatch):
    from superagent import adapters, dispatch_bot
    svc, stub, info, sent = _mobile(dispatch_group, monkeypatch)
    info["bot_count"] = "1"
    cli = adapters._run_cli
    posts = []
    visible = [True]
    hook = "https://open.feishu.cn/open-apis/bot/v2/hook/" + "b"*36

    def post(bot, payload):
        posts.append(payload)
        if payload["msg_type"] == "interactive":
            raise workhub.DeliveryUnknown("lost response")

    def run(command, args, **kwargs):
        if args[:2] == ["im", "+chat-messages-list"] or (
                args[:2] == ["im", "+messages-mget"] and args[3].startswith("om_bot")):
            msgs = [{"chat_id":"oc_dispatch", "message_id":f"om_bot{i}", "deleted":False,
                     "msg_type":msg["msg_type"], "content":json.dumps(msg),
                     "sender":{"id":"cli_bot","sender_type":"app"}} for i,msg in enumerate(posts)]
            return {"data":{"messages":msgs if visible[0] else []}}
        return cli(command, args, **kwargs)

    monkeypatch.setattr(adapters, "_run_cli", run)
    monkeypatch.setattr(dispatch_bot, "_post", post)
    monkeypatch.setattr(dispatch_bot.time, "sleep", lambda _:None)
    dispatch_bot.bind(svc.cfg, hook)
    assert len(posts)==1 and "活动" not in str(posts)
    assert dispatch_bot.configured(svc.cfg)["sender"]=="cli_bot"
    visible[0] = False
    tid = new_ticket(svc)
    svc._dispatcher_once()
    result = svc.process_outbound_once(now=1)
    assert result["sent"]==1 and result["failed"]==1 and not sent
    assert len(posts)==2 and "card" in posts[1] and hook not in str(posts)
    assert "127.0.0.1" not in str(posts) and "applink.feishu.cn" in str(posts)
    visible[0] = True
    assert svc.process_outbound_once(now=100)["sent"]==1
    assert len(posts)==2 and not sent
    assert svc.store.get_adapter_state("dispatch_cards", "oc_dispatch:"+tid)["message_id"]=="om_bot1"
    stub.choose(2)
    svc.process_outbound_once()
    assert len(posts)==3 and "已取消" in str(posts[-1]) and not sent
    assert set(stub.reactions) == {("om_bot1", "CrossMark"), ("om_1", "CrossMark")}
    assert "❌ 拒绝" in str(posts[-1])
    assert hook not in str(svc.store.get_ticket(tid))
    info["bot_count"]="2"
    with pytest.raises(adapters.AdapterError):
        adapters._verify_dispatch_chat(svc.cfg)
    svc.cfg.feishu_dispatch_chat_id="oc_another"
    with pytest.raises(ValueError):
        dispatch_bot.configured(svc.cfg)


def test_webhook_rejects_redirect_and_invalid_addresses(monkeypatch):
    from superagent import dispatch_bot
    from unittest.mock import MagicMock
    for bad in ("http://open.feishu.cn/open-apis/bot/v2/hook/secret", "https://other.example/",
                "https://open.feishu.cn@other.invalid/open-apis/bot/v2/hook/"+"c"*30):
        with pytest.raises(ValueError):
            dispatch_bot._path(bad)
    http = MagicMock()
    conn = http.return_value
    conn.getresponse.return_value.status=302
    conn.getresponse.return_value.read.return_value=b'{"code":0}'
    monkeypatch.setattr(dispatch_bot.http.client, "HTTPSConnection", http)
    bot = {"webhook":"https://open.feishu.cn/open-apis/bot/v2/hook/"+"z"*32, "secret":"private"}
    with pytest.raises(workhub.DeliveryUnknown):
        dispatch_bot._post(bot, {"msg_type":"text"})
    assert http.call_count==1 and http.call_args.args==("open.feishu.cn",)
    payload=json.loads(conn.request.call_args.args[2])
    assert payload["sign"] and "private" not in str(payload)


@pytest.mark.parametrize("by_reaction", [False, True])
def test_mobile_claim_only_requests_own_choice_once(dispatch_group, monkeypatch, by_reaction):
    from superagent import adapters
    svc, stub, info, sent = dispatch_group
    svc.cfg.workhub_cards_enabled = False
    tid = new_ticket(svc, source="meegle")
    svc._dispatcher_once()
    svc.process_outbound_once()
    _mobile(dispatch_group, monkeypatch)
    svc.cfg.workhub_cards_enabled = True
    svc._upgrade_confirmation_cards()
    svc.process_outbound_once()
    card = svc.store.get_adapter_state("dispatch_cards", "oc_dispatch:"+tid)
    command = "领卡 " + card["claim"]
    assert command in sent[-1]
    run = adapters._run_cli
    owner = {"sender_type": "user", "id": "ou_self"}
    other = {"sender_type": "user", "id": "ou_other"}
    message = {"message_id": "om_group1", "chat_id": "oc_dispatch", "msg_type": "interactive",
               "message_position": "50", "content": sent[-1], "sender": owner, "deleted": False}
    incoming = dict(message, message_id="om_text", msg_type="text", message_position="51", content="执行")
    reaction = {"operator": {"operator_type": "user", "operator_id": "ou_other"},
                "reaction_type": {"emoji_type": "THUMBSUP"}, "action_time": str(card["claim_since"]+1000)}

    def mock(cli, args, **kwargs):
        if args[:2] == ["im", "+chat-messages-list"]:
            return {"data": {"messages": [incoming]}}
        if args[:4] == ["im", "+messages-mget", "--message-ids", "om_group1"]:
            return {"data": {"messages": [message]}}
        if args[:3] == ["im", "reactions", "list"]:
            return {"data": {"items": [reaction]}}
        return run(cli, args, **kwargs)

    monkeypatch.setattr(adapters, "_run_cli", mock)
    poll = lambda: adapters._mobile_requests(svc, svc.cfg)
    poll()
    if by_reaction:
        message["reactions"] = [{"count": 1}]
        poll()
        reaction["operator"]["operator_id"] = "ou_self"
        reaction["action_time"] = str(card["claim_since"]-1)
        poll()
        reaction["action_time"] = str(card["claim_since"]+2000)
    else:
        incoming.update(content=command, sender=other)
        poll()
        incoming.update(sender=owner, message_position="49")
        poll()
        incoming.update(message_position="51", content=json.dumps({"text": command}))
    message["deleted"] = True
    poll()
    message.update(deleted=False, sender=other)
    poll()
    message.update(sender=owner)
    assert not svc.store.get_ticket(tid)["workhub_card_id"]
    assert not svc.process_outbound_once()["sent"]
    poll()
    poll()
    assert svc.process_outbound_once()["sent"] == 2
    assert len(stub.cards) == 1 and "applink.feishu.cn" in sent[-1]
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"
    poll()
    assert not svc.process_outbound_once()["sent"]
    stub.choose(0)
    svc.process_outbound_once()
    assert svc.store.get_ticket(tid)["status"] == "open"


def test_mobile_link_checks_original_and_retries_only_group(dispatch_group, monkeypatch):
    from superagent import adapters
    svc, stub, _, sent = _mobile(dispatch_group, monkeypatch)
    run = adapters._run_cli
    faults = [{"deleted": True}, {"chat_id": "oc_other"}, {"content": "unrelated"},
              {"message_app_link": "https://example.com/fake"}, {"sender": {"sender_type": "user"}}]

    def mock(cli, args, **kwargs):
        response = run(cli, args, **kwargs)
        if args[:2] == ["im", "+messages-mget"] and faults:
            response["data"]["messages"][0].update(faults.pop())
        return response

    monkeypatch.setattr(adapters, "_run_cli", mock)
    svc.cfg.outbound_max_attempts = 7
    tid = new_ticket(svc)
    svc._dispatcher_once()
    for i in range(5):
        assert svc.process_outbound_once(now=i*1000+1)["failed"] == 1
        assert len(stub.cards) == 1 and not sent
    assert svc.process_outbound_once(now=6000)["sent"] == 1
    assert len(stub.cards) == len(sent) == 1
    assert svc.store.get_ticket(tid)["status"] == "waiting_human"


def test_webhook_verification_failure_never_enables_bot(dispatch_group, monkeypatch):
    from superagent import adapters, dispatch_bot
    svc, _, info, sent = _mobile(dispatch_group, monkeypatch)
    old = adapters._run_cli
    info["bot_count"] = "1"

    def mock(cli, args, **kwargs):
        if args[:2] == ["im", "+chat-messages-list"]:
            return {"data": {"messages": []}}
        return old(cli, args, **kwargs)

    monkeypatch.setattr(adapters, "_run_cli", mock)
    monkeypatch.setattr(dispatch_bot, "_post", lambda *_: None)
    monkeypatch.setattr(dispatch_bot.time, "sleep", lambda _: None)
    with pytest.raises(workhub.DeliveryUnknown):
        dispatch_bot.bind(svc.cfg, "https://open.feishu.cn/open-apis/bot/v2/hook/" + "b"*36)
    assert dispatch_bot.configured(svc.cfg) is None
    with pytest.raises(adapters.AdapterError):
        adapters._verify_dispatch_chat(svc.cfg)
    assert not sent


def test_reaction_timeout_restart_and_duplicate_answers(dispatch_group, monkeypatch):
    from superagent import adapters
    svc, stub, _, sent = _mobile(dispatch_group, monkeypatch)
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    run = adapters._run_cli
    creates = []

    def lose_reply(cli, args, **kwargs):
        if args[:3] == ["im", "reactions", "create"]:
            creates.append(args[4])
            result = run(cli, args, **kwargs)
            if args[4] == "om_group1":
                raise TimeoutError()
            return result
        return run(cli, args, **kwargs)

    monkeypatch.setattr(adapters, "_run_cli", lose_reply)
    stub.choose(2)
    stub.ack_fail = True
    result = svc.process_outbound_once(now=10)
    assert result["failed"] == 1 and result["sent"] == 2
    assert svc.store.get_ticket(tid)["status"] == "cancelled"
    assert len(sent) == 2 and "❌ 拒绝" in sent[-1]
    svc.close()
    stub.ack_fail = False
    restarted = SuperagentService(svc.cfg)
    try:
        stub.choose(0, seq=2)
        assert restarted.process_outbound_once(now=40)["sent"] == 1
        assert restarted.process_outbound_once(now=80)["sent"] == 0
        assert creates == ["om_group1", "om_1"]
        ticket = restarted.store.get_ticket(tid)
        markers = [a for a in ticket["outbound"] if a["kind"] == "dispatch_reaction"]
        assert len(markers) == 2 and all(m["reaction_id"] and m["status"] == "sent" for m in markers)
        assert not ticket["outbound_pending"] and ticket["status"] == "cancelled"
        assert not restarted._dispatcher_once()["dispatched"]
        assert len([h for h in restarted.store.list_ticket_history(tid) if h["kind"] == "workhub_choice"]) == 1
    finally:
        restarted.close()


@pytest.mark.parametrize("change", ["wrong_sender", "deleted", "changed_group", "wrong_ticket"])
def test_reaction_checks_original_even_after_commit(dispatch_group, monkeypatch, change):
    from superagent import adapters
    svc, stub, info, sent = _mobile(dispatch_group, monkeypatch)
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    aid = svc.store.get_ticket(tid)["workhub_card_id"]
    assert svc.apply_workhub_answer(f"{tid}:{aid}", "执行", 1) == ("om_1", "")
    old = adapters._run_cli

    def change_card(cli, args, **kwargs):
        r = old(cli, args, **kwargs)
        if args[:4] == ["im", "+messages-mget", "--message-ids", "om_group1"]:
            m = r["data"]["messages"][0]
            if change == "wrong_sender":
                m["sender"]["id"] = "ou_other"
            if change == "deleted":
                m["deleted"] = True
            if change == "wrong_ticket":
                m["content"] = "t-another"
        return r

    if change == "changed_group":
        info["user_count"] = "2"
    monkeypatch.setattr(adapters, "_run_cli", change_card)
    assert svc.process_outbound_once(now=1)["failed"] == 1
    assert set(stub.reactions) == {("om_1", "CheckMark")}
    assert svc.store.get_ticket(tid)["status"] == "open"
    assert len(sent) == len(stub.cards) == 1


def test_reaction_never_for_invalid_or_non_card_decision(dispatch_group):
    svc, stub, _, sent = dispatch_group
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    stub.choose(0, cancel=True)
    stub.choose(0, seq=2, answers=[{"questionIndex": 0, "text": "执行"}])
    svc.process_outbound_once()
    assert not stub.reactions and svc.store.get_ticket(tid)["status"] == "waiting_human"
    svc.close_ticket(tid)
    stub.choose(0, seq=3)
    svc.process_outbound_once()
    assert not stub.reactions and "我的选择" not in sent[-1]
    assert not any(a["kind"] == "dispatch_reaction" for a in svc.store.get_ticket(tid)["outbound"])


def test_choice_reactions_survive_worker_failure(dispatch_group):
    svc, stub, _, sent = dispatch_group
    tid = new_ticket(svc)
    svc._dispatcher_once()
    svc.process_outbound_once()
    stub.choose(0)
    svc.process_outbound_once()
    svc.store.create_worker("w-fail", "s-1", "title", "task", "fake", svc.cfg.cwd, ticket_id=tid)
    svc._ticket_on_worker_started("w-fail")
    svc._ticket_on_worker_finalized("w-fail", "failed", "", "failure")
    svc.process_outbound_once()
    assert set(stub.reactions) == {("om_group1", "CheckMark"), ("om_1", "CheckMark")}
    assert "✅ 通过" in sent[-1] and "失败" in sent[-1]
