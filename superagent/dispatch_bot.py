"""Bind and send a single private group's custom Feishu webhook. Never log a URL or payload."""
import base64
import getpass
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import time

from .workhub import DeliveryUnknown

_HOST = "open.feishu.cn"
_PREFIX = "【AI回复】Superagent · 工单派发"


def _path(url):
    match = re.fullmatch(r"https://open\.feishu\.cn(/open-apis/bot/v2/hook/[a-zA-Z0-9_-]{20,100})", url)
    if not match:
        raise ValueError("只接受飞书自定义机器人 HTTPS Webhook")
    return match[1]


def configured(cfg):
    path = Path(cfg.data_dir) / "dispatch_bot.json"
    if not path.is_file():
        return None
    try:
        bot = json.loads(path.read_text(encoding="utf-8-sig"))
        _path(bot["webhook"])
        if (bot["chat_id"] == cfg.feishu_dispatch_chat_id and bot["owner"] and bot["sender"]
                and bot["member"] and isinstance(bot.get("secret", ""), str)):
            return bot
    except (KeyError, ValueError, TypeError, OSError):
        pass
    raise ValueError("通知机器人配置无效或与当前群不一致，请重新绑定")


def verify_member(run, chat, expected=""):
    data = run(["im", "+chat-members-list", "--chat-id", chat, "--member-types", "bot"],
               timeout=12)["data"]
    bots = data.get("bots") or []
    if (data.get("chat_id") != chat or data.get("has_more") or data.get("truncations")
            or len(bots) != 1):
        raise ValueError("派发群必须只有一个指定的通知机器人")
    member = next((bots[0].get(k) for k in ("app_id", "bot_id", "member_id", "id", "open_id")
                   if bots[0].get(k)), "")
    if not member or (expected and member != expected):
        raise ValueError("派发群机器人身份已变更")
    return member


def _post(bot, body):
    path = _path(bot["webhook"])
    payload = dict(body)
    if bot.get("secret"):
        stamp = str(int(time.time()))
        key = (stamp + "\n" + bot["secret"]).encode()
        payload.update(timestamp=stamp, sign=base64.b64encode(
            hmac.new(key, b"", hashlib.sha256).digest()).decode())
    conn = http.client.HTTPSConnection(_HOST, timeout=10)
    try:
        conn.request("POST", path, json.dumps(payload, ensure_ascii=False).encode(),
                     {"Content-Type": "application/json; charset=utf-8"})
        response = conn.getresponse()
        data = json.loads(response.read(16384))
        if response.status != 200 or not isinstance(data, dict):
            raise ValueError()
    except (OSError, ValueError, http.client.HTTPException):
        raise DeliveryUnknown("飞书机器人投递结果不明，需核对群消息") from None
    finally:
        conn.close()
    code = data.get("code", data.get("StatusCode"))
    if type(code) is not int:
        raise DeliveryUnknown("机器人响应缺少状态码")
    if code:
        raise RuntimeError(f"飞书机器人拒绝投递，错误码 {code}")


def _receipt(run, bot, marker, kind):
    for delay in (0, .7, 1.5):
        if delay:
            time.sleep(delay)
        data = run(["im", "+chat-messages-list", "--chat-id", bot["chat_id"], "--page-size", "50",
                    "--order", "desc", "--no-reactions"], timeout=10)["data"]
        found = []
        for msg in data.get("messages", []):
            sender = msg.get("sender") or {}
            if (msg.get("chat_id") == bot["chat_id"] and msg.get("msg_type") == kind
                    and msg.get("deleted") is False and msg.get("message_id")
                    and sender.get("sender_type") in ("app", "bot") and sender.get("id")
                    and (not bot.get("sender") or sender["id"] == bot["sender"])
                    and marker in (msg.get("content") or "")):
                found.append((msg["message_id"], sender["id"]))
        if len(found) == 1:
            return found[0]
        if len(found) > 1:
            break
    raise DeliveryUnknown("尚未在指定私有群唯一匹配机器人回执，请核实原消息")


def bind(cfg, webhook, secret=""):
    from .adapters import _run_cli, _verify_dispatch_chat

    _path(webhook)
    owner = _verify_dispatch_chat(cfg, binding=True)
    chat = cfg.feishu_dispatch_chat_id

    def run(args, timeout):
        return _run_cli(cfg.feishu_send_cli, args, timeout=timeout)

    bot = {"chat_id": chat, "owner": owner, "webhook": webhook, "secret": secret,
           "member": verify_member(run, chat)}
    marker = secrets.token_hex(12)
    _post(bot, {"msg_type": "text", "content": {"text": f"{_PREFIX} · 通知连接校验 {marker}"}})
    _, bot["sender"] = _receipt(run, bot, marker, "text")
    path = Path(cfg.data_dir) / "dispatch_bot.json"
    temp = path.with_suffix("." + marker + ".tmp")
    try:
        with os.fdopen(os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w",
                       encoding="utf-8") as output:
            json.dump(bot, output)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def deliver(store, bot, run, card, action_id):
    """Persist the send boundary. Retrying a lost response only looks for the original message."""
    if not action_id:
        raise ValueError("缺少群通知动作号")
    key = bot["chat_id"] + ":" + action_id
    attempt = store.get_adapter_state("dispatch_bot_attempts", key, {})
    if attempt.get("message_id"):
        return attempt["message_id"]
    marker = attempt.get("marker")
    if not marker:
        marker = secrets.token_hex(8)
        attempt = {"marker": marker}
        store.set_adapter_state("dispatch_bot_attempts", key, attempt)
        note = {"tag": "note", "elements": [{"tag": "plain_text", "content": "通知编号 " + marker}]}
        try:
            _post(bot, {"msg_type": "interactive", "card": dict(card, elements=card["elements"] + [note])})
        except DeliveryUnknown:
            pass
        except RuntimeError:
            # An explicit Feishu rejection is the only safe reason to retry the POST.
            store.delete_adapter_state("dispatch_bot_attempts", key)
            raise
    try:
        mid, _ = _receipt(run, bot, marker, "interactive")
    except DeliveryUnknown as exc:
        raise RuntimeError("等待原通知回执，未重复发送") from exc
    store.set_adapter_state("dispatch_bot_attempts", key, dict(attempt, message_id=mid))
    return mid


def main():
    from .config import Config
    cfg = Config.from_env()
    if not cfg.feishu_dispatch_chat_id:
        raise SystemExit("请先配置本人派发群")
    webhook = getpass.getpass("Webhook（隐藏输入） ").strip()
    secret = getpass.getpass("签名密钥（未启用则直接回车） ").strip()
    bind(cfg, webhook, secret)
    print("已回读指定群的校验消息，后续群通知使用自定义机器人。")


if __name__ == "__main__":
    main()
