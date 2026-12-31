"""本人群工单卡与选择表情。普通群消息和表情不授予权限。"""
import hashlib
import json
import re
import secrets
import time
import uuid
from urllib.parse import quote

from .workhub import DeliveryUnknown
from . import dispatch_bot

CARD_PREFIX = "【AI回复】Superagent · 工单派发"
PHASES = {
    "confirm": ("待确认 · 未派发", "orange"),
    "approved": ("已确认 · 等待派发", "blue"),
    "manual": ("待手动派发", "orange"),
    "queued": ("等待派发 · 并发已满", "yellow"),
    "sent": ("已派发", "blue"),
    "failed": ("派发失败", "red"),
    "deferred": ("已暂缓 · 未派发", "grey"),
    "cancelled": ("已取消", "grey"),
    "closed": ("已关闭 · 未派发", "grey"),
    "done": ("已派发 · 已结单", "green"),
    "ready": ("已派发 · 待收尾", "turquoise"),
    "stopped": ("已派发 · 已取消", "grey"),
    "error": ("已派发 · 执行失败", "red"),
    "idle": ("已派发 · 已停止", "grey"),
    "attention": ("已派发 · 等待处理", "orange"),
}


CHOICES = {"execute": "执行", "defer": "暂缓", "cancel": "取消"}


REACTIONS = {"执行": ("CheckMark", "✅ 通过"), "取消": ("CrossMark", "❌ 拒绝"),
             "暂缓": ("Alarm", "⏰ 暂缓")}


def decision_scope(store, ticket):
    """状态展示、外发进度等变化不影响授权。仅绑定当前等待的任务及本次确认。"""
    if (not ticket or ticket["status"] != "waiting_human" or ticket["waiting_on"] != "human"
            or ticket["dispatch_policy"] != "confirm" or ticket.get("active_worker_id")):
        return ""
    seq = store.confirmation_seq(ticket["ticket_id"])
    if not seq:
        return ""
    fields = ("ticket_id", "super_id", "source", "cwd", "kind", "title", "summary", "workflow",
              "instructions", "workhub_card_id", "open_question", "requester", "origin_thread_id")
    snapshot = [seq] + [ticket.get(k) for k in fields]
    if ticket.get("worker_agent"):
        snapshot.append(ticket["worker_agent"])
    return hashlib.sha256(json.dumps(snapshot, ensure_ascii=False).encode()).hexdigest()


def dispatch_card(ticket, phase, port, confirmation_url="", *, decision_id="", confirm_port=0, mobile=False, claim=""):
    label, color = PHASES[phase]
    tid = ticket["ticket_id"]
    title = " ".join(ticket["title"].split()).removeprefix("[待确认]").strip()[:120]
    source = {"feishu": "飞书", "meegle": "Meegle"}.get(ticket.get("source"), "Superagent")
    created = str(ticket.get("created_at") or "")[:16].replace("T", " ")
    elements = [{"tag": "div", "text": {"tag": "plain_text", "content": title or tid}}]
    if phase == "confirm":
        hint = "请在 WorkHub 本人确认卡或主会话处理。" if ticket.get("workhub_card_id") else "请在主会话按工单号确认。"
        if mobile and claim:
            hint = f"请给这张卡点「赞」，或在本群发送「领卡 {claim}」。WorkHub 会私发选择卡，领卡不会派发。"
        elif mobile and confirmation_url:
            hint = "打开本人选择卡，选择执行、暂缓或取消，然后提交。"
        elif decision_id and confirm_port:
            hint = "在本机选择并确认。打开链接不会自动执行。"
        elements.append({"tag": "div", "text": {"tag": "plain_text", "content": hint}})
    else:
        choice = next((a.get("decision") for a in reversed(ticket.get("outbound", []))
                       if a.get("kind") == "dispatch_reaction"), None)
        if choice in REACTIONS:
            elements.append({"tag": "div", "text": {"tag": "plain_text",
                             "content": "我的选择  " + REACTIONS[choice][1]}})
    elements.extend([
        {"tag": "note", "elements": [{"tag": "plain_text", "content":
            "  ·  ".join(x for x in (source, tid, created) if x)}]},
        {"tag": "action", "actions": [
            {"tag": "button", "type": "default",
             "text": {"tag": "plain_text", "content": "查看工单（本机）"},
             "url": f"http://127.0.0.1:{int(port)}/ui/tickets?ticket={quote(tid, safe='')}"}]},
    ])
    if mobile:
        elements.pop()  # Never send a loopback URL or a local action token to a phone.
        if phase == "confirm" and confirmation_url:
            elements.append({"tag": "action", "actions": [{
                "tag": "button", "type": "primary",
                "text": {"tag": "plain_text", "content": "确认派发 · 打开选择卡"}, "url": confirmation_url}]})
    if not mobile and phase == "confirm" and decision_id and confirm_port:
        buttons = []
        for action, name in CHOICES.items():
            url = (f"http://127.0.0.1:{int(confirm_port)}/confirm#"
                   f"{quote(tid, safe='')}/{action}/{decision_id}")
            buttons.append({"tag": "button", "type": {"execute": "primary", "cancel": "danger"}.get(action, "default"),
                            "text": {"tag": "plain_text", "content": name}, "url": url})
        elements.insert(-1, {"tag": "action", "actions": buttons})
    if not mobile and phase == "confirm" and confirmation_url:
        elements[-1]["actions"].insert(0, {
            "tag": "button", "type": "primary",
            "text": {"tag": "plain_text", "content": "去 WorkHub 确认"},
            "url": confirmation_url})
    return {"config": {"wide_screen_mode": True, "update_multi": True, "enable_forward": False},
            "header": {"template": color, "title": {"tag": "plain_text", "content": f"{CARD_PREFIX}｜{label}"}},
            "elements": elements}


def _message(run, mid):
    data = run(["im", "+messages-mget", "--message-ids", mid, "--no-reactions"], timeout=6)
    messages = (data.get("data") or {}).get("messages") or []
    return next((m for m in messages if m.get("message_id") == mid), {})


def deliver_reaction(ticket, action, cfg, owner, run):
    """只给本人的原卡加表情。重试先回读，绝不将表情解释为工单输入。"""
    target = action["target"]
    mid = target["open_message_id"]
    label = action["decision"]
    emoji = REACTIONS[label][0]
    if not owner or not mid:
        raise ValueError("缺少本人身份或原卡消息 ID")
    msg = _message(run, mid)
    sender = msg.get("sender") or {}
    if (msg.get("deleted") is not False or msg.get("msg_type") != "interactive"
            or not msg.get("chat_id") or not sender.get("id")):
        raise ValueError("无法核实选择原卡")
    if target["channel"] == "feishu":
        bot = dispatch_bot.configured(cfg) if target.get("bot") else None
        if (msg["chat_id"] != target["open_chat_id"] or msg["chat_id"] != cfg.feishu_dispatch_chat_id
                or ticket["ticket_id"] not in (msg.get("content") or "")
                or (target.get("bot") and (not bot or sender.get("sender_type") not in ("bot", "app")
                                           or sender["id"] != bot["sender"]))
                or (not target.get("bot") and (sender.get("sender_type") != "user" or sender["id"] != owner))):
            raise ValueError("无法核实群卡归属")
    elif target["channel"] == "workhub" and target.get("is_owner"):
        # WorkHub 回写提交结果后卡片正文可能被替换，以原始本人发送回执核验。
        if sender.get("sender_type") != "app" or not any(
                a.get("kind") == "dispatch_confirm" and a.get("action_id") == action["confirmation_id"]
                and a.get("status") == "sent" and a.get("provider_message_id") == mid
                and a.get("choice") == label and a.get("target", {}).get("is_owner")
                for a in ticket["outbound"]):
            raise ValueError("无法核实 WorkHub 本人卡归属")
    else:
        raise ValueError("未知的选择卡来源")

    def matches(item):
        actor = item.get("operator") or {}
        return (actor.get("operator_type") == "user" and actor.get("operator_id") == owner
                and (item.get("reaction_type") or {}).get("emoji_type") == emoji
                and item.get("reaction_id"))

    data = run(["im", "reactions", "list", "--message-id", mid, "--user-id-type",
                "open_id", "--reaction-type", emoji], timeout=8)["data"]
    for item in data.get("items") or []:
        if matches(item):
            return {"message_id": mid, "reaction_id": item["reaction_id"]}
    if data.get("has_more") or "items" not in data:
        raise RuntimeError("选择表情列表不完整")
    payload = json.dumps({"reaction_type": {"emoji_type": emoji}})
    result = run(["im", "reactions", "create", "--message-id", mid, "--data", payload], timeout=10)["data"]
    if not matches(result):
        raise RuntimeError("选择表情等待核实")
    return {"message_id": mid, "reaction_id": result["reaction_id"]}


def _confirmation_url(ticket, run, *, strict=False):
    """从已投递的本人原卡读取飞书定位链接，不接受工单文字里的链接。"""
    aid = ticket.get("workhub_card_id")
    if not aid:
        return ""
    for action in ticket.get("outbound", []):
        if (action.get("kind") != "dispatch_confirm" or action.get("action_id") != aid
                or action.get("status") != "sent" or action.get("choice")):
            continue
        try:
            msg = _message(run, action["provider_message_id"])
        except Exception:
            return ""
        url = msg.get("message_app_link") or ""
        if strict and (msg.get("deleted") is not False or (msg.get("sender") or {}).get("sender_type") != "app"
                       or ticket["ticket_id"] not in (msg.get("content") or "")
                       or not msg.get("chat_id") or f"openChatId={msg['chat_id']}&" not in url
                       or not all(label in msg["content"] for label in CHOICES.values())):
            return ""
        if (not msg.get("deleted") and msg.get("msg_type") == "interactive"
                and re.fullmatch(r"https://applink\.feishu\.cn/client/chat/open\?openChatId=oc_[\w-]+&position=\d+", url)):
            return url
    return ""


def _expired(run, mid, chat, error):
    # 未明确过期、撤回或删除时，临时的权限、网络等问题只能重试原卡。
    if re.search(r"exceed.*(?:update time limit|14 days)|超过.*(?:更新时限|14 天)", str(error), re.I):
        return True
    msg = _message(run, mid)
    return msg.get("chat_id") == chat and msg.get("deleted") is True


def deliver_dispatch_card(store, cfg, ticket, phase, run, extract_id, *, refresh_mid="", action_id=""):
    """调用方已核实群归属。回填与常规出站共用群和工单的消息绑定。"""
    chat, tid = cfg.feishu_dispatch_chat_id, ticket["ticket_id"]
    key = f"{chat}:{tid}"
    previous = store.get_adapter_state("dispatch_cards", key, {})
    mid = previous.get("message_id", "")
    if refresh_mid and (mid != refresh_mid or previous.get("phase") != "confirm"):
        raise DeliveryUnknown("派发卡已更换，跳过旧卡升级")
    bot = dispatch_bot.configured(cfg)
    mobile = cfg.mobile_dispatch()
    url = _confirmation_url(ticket, run, strict=mobile) if phase == "confirm" else ""
    if mobile and phase == "confirm" and ticket.get("workhub_card_id") and not url:
        raise RuntimeError("尚未核实 WorkHub 本人选择卡，等待原卡可用")
    scope = decision_scope(store, ticket) if phase == "confirm" and cfg.feishu_confirm_port and not mobile else ""
    decision_id = ""
    if scope:
        if previous.get("scope") == scope and previous.get("phase") == phase:
            decision_id = previous.get("decision_id", "")
        decision_id = decision_id or secrets.token_urlsafe(24)
    claim = ""
    if (mobile and phase == "confirm" and not url and cfg.workhub_cards_enabled
            and ticket["source"] in ("feishu", "meegle")
            and not any(a.get("kind") == "dispatch_confirm" for a in ticket["outbound"])):
        scope = decision_scope(store, ticket)
        if scope:
            claim = previous.get("claim") if previous.get("scope") == scope else ""
            claim = claim or secrets.token_hex(4)
    card = dispatch_card(ticket, phase, cfg.port, url, decision_id=decision_id,
                         confirm_port=cfg.feishu_confirm_port, mobile=mobile, claim=claim)
    content = json.dumps(card, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(content.encode()).hexdigest()
    if mid and previous.get("digest") == digest:
        return {"message_id": mid}
    extra = {"mobile": True} if mobile else {}
    if claim:
        extra.update(claim=claim, scope=scope, claim_since=int(time.time() * 1000))
    if bot and (not refresh_mid or previous.get("bot")):
        mid = dispatch_bot.deliver(store, bot, run, card, action_id)
        store.set_adapter_state("dispatch_cards", key, {
            "message_id": mid, "digest": digest, "phase": phase, "bot": True, **extra})
        return {"message_id": mid}
    if previous.get("bot"):
        raise DeliveryUnknown("原卡属于机器人，请恢复派发群机器人绑定")
    if mid:
        try:
            run(["im", "messages", "patch", "--message-id", mid, "--data",
                 json.dumps({"content": content}, ensure_ascii=False)], timeout=20)
        except Exception as exc:
            if refresh_mid or not _expired(run, mid, chat, exc):
                raise
            mid = ""
    if not mid:
        nonce = uuid.uuid5(uuid.NAMESPACE_URL, key + ":" + previous.get("message_id", "")).hex
        data = run(["im", "+messages-send", "--chat-id", chat, "--msg-type", "interactive",
                    "--content", content, "--idempotency-key", "sa-card-" + nonce], timeout=25)
        mid = extract_id(data)
        if not mid:
            raise DeliveryUnknown("飞书未返回卡片消息编号，请核实通知群")
    state = {"message_id": mid, "digest": digest, "phase": phase}
    state.update(extra)
    if decision_id:
        state.update(decision_id=decision_id, scope=scope, confirm_port=cfg.feishu_confirm_port)
    store.set_adapter_state("dispatch_cards", key, state)
    return {"message_id": mid}
