"""专用群工单卡。只生成查看入口，不接收群内决策。"""
import hashlib
import json
import re
import uuid
from urllib.parse import quote

from .workhub import DeliveryUnknown

CARD_PREFIX = "【AI回复】Superagent · 工单派发"
PHASES = {
    "confirm": ("待确认 · 未派发", "orange"),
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


def dispatch_card(ticket, phase, port, confirmation_url=""):
    label, color = PHASES[phase]
    tid = ticket["ticket_id"]
    title = " ".join(ticket["title"].split()).removeprefix("[待确认]").strip()[:120]
    source = {"feishu": "飞书", "meegle": "Meegle"}.get(ticket.get("source"), "Superagent")
    created = str(ticket.get("created_at") or "")[:16].replace("T", " ")
    elements = [{"tag": "div", "text": {"tag": "plain_text", "content": title or tid}}]
    if phase == "confirm":
        hint = "请在 WorkHub 本人确认卡或主会话处理。" if ticket.get("workhub_card_id") else "请在主会话按工单号确认。"
        elements.append({"tag": "div", "text": {"tag": "plain_text", "content": hint}})
    elements.extend([
        {"tag": "note", "elements": [{"tag": "plain_text", "content":
            "  ·  ".join(x for x in (source, tid, created) if x)}]},
        {"tag": "action", "actions": [
            {"tag": "button", "type": "default",
             "text": {"tag": "plain_text", "content": "查看工单（本机）"},
             "url": f"http://127.0.0.1:{int(port)}/ui/tickets?ticket={quote(tid, safe='')}"}]},
    ])
    if phase == "confirm" and confirmation_url:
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


def _confirmation_url(ticket, run):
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


def deliver_dispatch_card(store, cfg, ticket, phase, run, extract_id):
    """调用方已核实群归属。回填与常规出站共用群和工单的消息绑定。"""
    chat, tid = cfg.feishu_dispatch_chat_id, ticket["ticket_id"]
    key = f"{chat}:{tid}"
    previous = store.get_adapter_state("dispatch_cards", key, {})
    mid = previous.get("message_id", "")
    url = _confirmation_url(ticket, run) if phase == "confirm" else ""
    card = dispatch_card(ticket, phase, cfg.port, url)
    content = json.dumps(card, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(content.encode()).hexdigest()
    if mid and previous.get("digest") == digest:
        return {"message_id": mid}
    if mid:
        try:
            run(["im", "messages", "patch", "--message-id", mid, "--data",
                 json.dumps({"content": content}, ensure_ascii=False)], timeout=20)
        except Exception as exc:
            if not _expired(run, mid, chat, exc):
                raise
            mid = ""
    if not mid:
        nonce = uuid.uuid5(uuid.NAMESPACE_URL, key + ":" + previous.get("message_id", "")).hex
        data = run(["im", "+messages-send", "--chat-id", chat, "--msg-type", "interactive",
                    "--content", content, "--idempotency-key", "sa-card-" + nonce], timeout=25)
        mid = extract_id(data)
        if not mid:
            raise DeliveryUnknown("飞书未返回卡片消息编号，请核实通知群")
    store.set_adapter_state("dispatch_cards", key, {"message_id": mid, "digest": digest, "phase": phase})
    return {"message_id": mid}
