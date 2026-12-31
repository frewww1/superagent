"""专用群确认。只在本机提供一个静态预览页和同源提交入口。"""
import json
import re
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files

from . import adapters
from .dispatch_cards import CHOICES, decision_scope


class StaleDecision(Exception):
    pass


def _pending(service, tid, action, token):
    cfg, store = service.cfg, service.store
    chat = cfg.feishu_dispatch_chat_id
    if not (chat and cfg.feishu_confirm_port and cfg.feishu_adapter_enabled and cfg.outbound_enabled
            and isinstance(tid, str) and re.fullmatch(r"t-[a-zA-Z0-9_-]{1,80}", tid)
            and isinstance(action, str) and action in CHOICES
            and isinstance(token, str) and re.fullmatch(r"[a-zA-Z0-9_-]{32}", token)):
        raise StaleDecision()
    key = f"{chat}:{tid}"
    binding = store.get_adapter_state("dispatch_cards", key, {})
    ticket = store.get_ticket(tid)
    if (binding.get("phase") != "confirm" or not binding.get("message_id")
            or not secrets.compare_digest(binding.get("decision_id", ""), token)
            or not binding.get("scope") or binding["scope"] != decision_scope(store, ticket)):
        raise StaleDecision()
    return ticket, key, binding


def _check_original(cfg, mid, token):
    owner = adapters._verify_dispatch_chat(cfg)
    reply = adapters._run_cli(cfg.feishu_send_cli, [
        "im", "+messages-mget", "--message-ids", mid, "--no-reactions"], timeout=8)
    messages = reply.get("data", {}).get("messages") or []
    msg = messages[0] if len(messages) == 1 else {}
    sender = msg.get("sender") or {}
    if (not owner or sender.get("id") != owner or sender.get("sender_type") != "user"
            or msg.get("chat_id") != cfg.feishu_dispatch_chat_id or msg.get("message_id") != mid
            or msg.get("msg_type") != "interactive" or msg.get("deleted") is not False
            or token not in (msg.get("content") or "")):
        raise StaleDecision()


def decide(service, tid, action, token, *, submit=False):
    ticket, key, binding = _pending(service, tid, action, token)
    if not submit:
        return {"title": ticket["title"], "summary": ticket["summary"][:400],
                "ticket_id": tid, "label": CHOICES[action]}
    _check_original(service.cfg, binding["message_id"], token)
    # 飞书查询期间可能已从另一端处理。重读状态并以同一条群消息提交。
    ticket, key, current = _pending(service, tid, action, token)
    if binding != current:
        raise StaleDecision()
    status, policy, phase = {
        "execute": ("open", "auto", "approved"),
        "defer": ("waiting_human", "confirm", "deferred"),
        "cancel": ("cancelled", "confirm", "cancelled"),
    }[action]
    aid = ticket["workhub_card_id"]
    label = CHOICES[action]
    for item in ticket["outbound"]:
        if aid and item.get("action_id") == aid and item.get("kind") == "dispatch_confirm":
            if item.get("choice"):
                raise StaleDecision()
            item.update(choice=label, answer_channel="dispatch_group")
    notice = service._dispatch_notice(ticket, phase)
    reactions = service._choice_reactions(ticket, label, aid, current)
    if not service.store.commit_ticket_choice(ticket, aid, status, policy, label, notice, reactions=reactions,
                                              group_key=key, binding=current):
        raise StaleDecision()
    if status == "open":
        service._wake_dispatcher()
    return {"phase": phase, "ticket_id": tid}


class _ConfirmHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _reply(self, status, value, html=False):
        raw = value if html else json.dumps(value, ensure_ascii=False).encode("utf8")
        self.send_response(status)
        self.send_header("Content-Type", ("text/html" if html else "application/json") + "; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; "
                         "script-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(raw)

    def _local(self):
        host = f"127.0.0.1:{self.server.server_port}"
        return self.client_address[0] == "127.0.0.1" and self.headers.get("Host") == host

    def do_GET(self):
        if self.path != "/confirm" or not self._local():
            return self._reply(404, {})
        self._reply(200, files("superagent").joinpath("confirm.html").read_bytes(), html=True)

    def do_POST(self):
        if (self.path not in ("/preview", "/decide") or not self._local()
                or self.headers.get("Origin") != "http://" + self.headers["Host"]
                or self.headers.get_content_type() != "application/json"
                or self.headers.get("X-Superagent-Confirm") != "1"):
            return self._reply(403, {})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size < 1024:
                raise ValueError()
            data = json.loads(self.rfile.read(size))
            if not isinstance(data, dict) or set(data) != {"tid", "action", "token"}:
                raise ValueError()
        except (TypeError, ValueError):
            return self._reply(400, {})
        with self.server.guard:
            try:
                result = decide(self.server.service, **data, submit=self.path == "/decide")
            except StaleDecision:
                return self._reply(409, {"error": "该确认已失效或已处理，请查看群内最新卡片。"})
            except Exception:
                return self._reply(503, {"error": "暂时无法核对本人群或工单，请检查 WorkHub 和最新工单状态。"})
        self._reply(200, result)


class ConfirmServer(ThreadingHTTPServer):
    allow_reuse_address = False
    daemon_threads = True

    def __init__(self, service):
        self.service = service
        self.guard = threading.Lock()
        super().__init__(("127.0.0.1", service.cfg.feishu_confirm_port), _ConfirmHandler)

    def start(self):
        threading.Thread(target=self.serve_forever, name="dispatch-confirm", daemon=True).start()

    def close(self):
        self.shutdown()
        with self.guard:
            self.server_close()
