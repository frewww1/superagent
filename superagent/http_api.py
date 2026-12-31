"""HTTP JSON API（纯标准库 ThreadingHTTPServer），供 MCP 工具 / CLI / Hook 调用。"""
from importlib.resources import files
import json
import logging
import os
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .service import NotFound, ServiceError

logger = logging.getLogger("superagent")


class SuperagentHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    # Windows SO_REUSEADDR lets a second server take the same port and run startup recovery.
    allow_reuse_address = os.name != "nt"

    def __init__(self, server_address, service):
        self.service = service
        super().__init__(server_address, SuperagentHandler)


class SuperagentHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        logger.debug("%s - " + fmt, self.address_string(), *args)

    # ---------------- helpers ----------------
    def _send_json(self, status: int, obj: dict) -> None:
        body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def _send_html(self, status: int, html: str) -> None:
        body = str(html or "").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def _read_json(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0:
            return {}
        raw = self.rfile.read(min(length, 2 * 1024 * 1024))
        if not raw.strip():
            return {}
        try:
            data = json.loads(raw.decode("utf-8", errors="replace"))
            return data if isinstance(data, dict) else {"value": data}
        except Exception as e:
            raise ServiceError(f"invalid JSON body: {e}") from e

    @property
    def service(self):
        return self.server.service  # type: ignore[attr-defined]

    # ---------------- dispatch ----------------
    def do_GET(self):
        try:
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            if path in ("/ui", "/ui/superagent", "/ui/relay"):
                self._send_html(200, files("superagent").joinpath("console.html").read_text(encoding="utf-8"))
                return
            if path == "/ui/tickets":
                from .dashboard import TICKET_UI_HTML
                self._send_html(200, TICKET_UI_HTML)
                return
        except Exception:
            pass
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def _handle(self, method: str) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = {k: v[-1] for k, v in parse_qs(parsed.query).items()}
        parts = [unquote(p) for p in path.split("/") if p]
        try:
            body = self._read_json() if method == "POST" else {}
            status, payload = self._route(method, parts, query, body)
            self._send_json(status, payload)
        except ServiceError as e:
            self._send_json(e.status, {"ok": False, "error": str(e)})
        except NotFound as e:
            self._send_json(404, {"ok": False, "error": str(e)})
        except Exception as e:
            logger.error("HTTP %s %s failed: %s\n%s", method, self.path, e, traceback.format_exc())
            self._send_json(500, {"ok": False, "error": str(e)})

    def _route(self, method: str, parts: list[str], query: dict, body: dict):
        svc = self.service
        if method == "GET" and parts == ["health"]:
            return 200, {"ok": True, "service": "superagent", "version": __version__,
                         "pid": __import__("os").getpid(), "data_dir": svc.cfg.data_dir}
        if method == "POST" and len(parts) == 3 and parts[:2] == ["api", "agents"]:
            if (self.client_address[0] not in ("127.0.0.1", "::1") or self.headers.get("Origin")
                    or self.headers.get_content_type() != "application/json"):
                raise ServiceError("local JSON clients only", status=403)
            return 200, svc.agent_action(parts[2], body)
        if method == "GET" and parts == ["api", "dashboard"]:
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "").lower()
            if (self.client_address[0] not in ("127.0.0.1", "::1")
                    or urlparse("//" + host).hostname not in ("localhost", "127.0.0.1", "::1")
                    or (origin and origin.lower() != "http://" + host)):
                raise ServiceError("local dashboard only", status=403)
            if set(query) - {"summary"} or query.get("summary", "0") not in ("0", "1"):
                raise ServiceError("expected summary=0 or 1")
            return 200, svc.dashboard(summary_only=query.get("summary") == "1")
        if method == "GET" and parts == ["api", "state"]:
            return 200, {"ok": True, **svc.get_state()}
        if method == "GET" and parts == ["api", "pending_actions"]:
            return 200, {"ok": True, **svc.list_pending_actions(
                query.get("super_id") or None)}
        if method == "GET" and parts == ["api", "topics"]:
            try:
                limit = int(query.get("limit", "500") or 500)
            except ValueError:
                limit = 500
            return 200, {"ok": True, "topics": svc.list_topics(
                super_id=query.get("super_id") or None,
                status=query.get("status") or None,
                chat_id=query.get("chat_id") or None,
                limit=limit)}

        if len(parts) >= 2 and parts[:2] == ["api", "superagents"]:
            if method == "GET" and len(parts) == 2:
                return 200, {"ok": True, "superagents": svc.list_superagents()}
            if method == "POST" and len(parts) == 2:
                if body.get("bind_conversation_id") or body.get("conversation_id"):
                    raise ServiceError(
                        "superagent must be created as a new conversation with its system "
                        "prompt; binding/promoting an existing conversation is not supported")
                sup = svc.create_superagent(
                    name=str(body.get("name") or "main"),
                    cwd=body.get("cwd"),
                    acp_cli=body.get("acp_cli"),
                    router_agent=body.get("router_agent") or "",
                    auto_wake=body.get("auto_wake"),
                )
                return 200, {"ok": True, "superagent": sup}
            if len(parts) == 3 and method == "GET":
                return 200, {"ok": True, "superagent": svc.get_superagent(parts[2])}
            if len(parts) == 4 and parts[3] == "auto-wake" and method == "POST":
                enabled = body.get("enabled")
                if enabled is None:
                    enabled = True
                sup = svc.set_auto_wake(parts[2], bool(enabled))
                return 200, {"ok": True, "superagent": sup}
            if len(parts) == 4 and parts[3] == "unbind" and method == "POST":
                return 200, svc.unbind_superagent(parts[2])

        if len(parts) >= 2 and parts[:2] == ["api", "threads"]:
            if method == "GET" and len(parts) == 2:
                return 200, {"ok": True, "threads": svc.list_threads(
                    super_id=query.get("super_id") or None)}
            if method == "POST" and len(parts) == 2:
                thread = svc.register_thread(
                    super_id=body.get("super_id"),
                    source=str(body.get("source") or ""),
                    external_id=str(body.get("external_id") or ""),
                    title=str(body.get("title") or ""),
                    summary=str(body.get("summary") or ""),
                    channel_ref=body.get("channel_ref"))
                return 200, {"ok": True, "thread": thread}
            if method == "POST" and parts == ["api", "threads", "messages"]:
                result = svc.ingest_thread_message(
                    super_id=body.get("super_id"),
                    source=str(body.get("source") or ""),
                    external_id=str(body.get("external_id") or ""),
                    thread_id=str(body.get("thread_id") or ""),
                    text=str(body.get("text") or ""),
                    sender=str(body.get("sender") or ""),
                    external_msg_id=str(body.get("external_msg_id") or ""),
                    channel_ref=body.get("channel_ref"),
                    ticket_id=str(body.get("ticket_id") or ""),
                    title=str(body.get("title") or ""))
                return 200, result
            if method == "POST" and parts == ["api", "threads", "messages", "route"]:
                result = svc.route_thread_message(
                    thread_id=str(body.get("thread_id") or ""),
                    external_msg_id=str(body.get("external_msg_id") or ""),
                    ticket_id=str(body.get("ticket_id") or ""),
                    new_ticket=body.get("new_ticket"))
                return 200, result
            if method == "GET" and len(parts) == 3:
                return 200, {"ok": True, "thread": svc.get_thread(parts[2])}
            if method == "POST" and len(parts) == 4 and parts[3] == "subscribe":
                thread = svc.subscribe_thread(
                    thread_id=parts[2], ticket_id=str(body.get("ticket_id") or ""),
                    mode=str(body.get("mode") or "active"))
                return 200, {"ok": True, "thread": thread}
            if method == "POST" and len(parts) == 4 and parts[3] == "unsubscribe":
                thread = svc.unsubscribe_thread(
                    thread_id=parts[2], ticket_id=str(body.get("ticket_id") or ""))
                return 200, {"ok": True, "thread": thread}

        if len(parts) >= 2 and parts[:2] == ["api", "tickets"]:
            if method == "GET" and len(parts) == 2:
                ref_type = query.get("ref_type") or ""
                ref_id = query.get("ref_id") or ""
                if ref_type and ref_id:
                    include_closed = str(query.get("include_closed", "0")).lower() not in ("0", "false", "no")
                    tickets = svc.find_tickets_by_external_ref(
                        ref_type=ref_type, ref_id=ref_id,
                        super_id=query.get("super_id") or None,
                        include_closed=include_closed)
                    return 200, {"ok": True, "tickets": tickets}
                try:
                    limit = int(query.get("limit", "100") or 100)
                except ValueError:
                    limit = 100
                include_closed = str(query.get("include_closed", "1")).lower() not in ("0", "false", "no")
                tickets = svc.list_tickets(
                    super_id=query.get("super_id") or None,
                    status=query.get("status") or None,
                    include_closed=include_closed, limit=limit)
                return 200, {"ok": True, "tickets": tickets}
            if method == "POST" and len(parts) == 2:
                ticket = svc.create_ticket(
                    super_id=body.get("super_id"),
                    title=str(body.get("title") or ""),
                    kind=str(body.get("kind") or "task"),
                    summary=str(body.get("summary") or ""),
                    priority=int(body.get("priority") or 0),
                    source=str(body.get("source") or "superagent"),
                    requester=str(body.get("requester") or ""),
                    cwd=body.get("cwd"),
                    external_refs=body.get("external_refs"),
                    deliverables=body.get("deliverables"),
                    thread_id=str(body.get("thread_id") or ""),
                    workflow=str(body.get("workflow") or ""),
                    instructions=str(body.get("instructions") or ""),
                    worker_agent=body.get("worker_agent") or "",
                    dispatch_policy=str(body.get("dispatch_policy") or "manual"))
                return 200, {"ok": True, "ticket": ticket}
            if method == "GET" and len(parts) == 3:
                return 200, {"ok": True, "ticket": svc.get_ticket(parts[2])}
            if method == "POST" and len(parts) == 4 and parts[3] == "update":
                kwargs = {}
                for key in ("title", "kind", "summary", "priority", "status",
                            "external_refs", "deliverables", "open_question",
                            "waiting_on", "note", "workflow", "instructions",
                            "dispatch_policy"):
                    if key in body and body[key] is not None:
                        kwargs[key] = body[key]
                if "add_deliverable" in body and body["add_deliverable"] is not None:
                    kwargs["add_deliverable"] = body["add_deliverable"]
                if "add_deliverables" in body and body["add_deliverables"] is not None:
                    kwargs["add_deliverable"] = body["add_deliverables"]
                ticket = svc.update_ticket(parts[2], **kwargs)
                return 200, {"ok": True, "ticket": ticket}
            if method == "POST" and len(parts) == 4 and parts[3] == "close":
                ticket = svc.close_ticket(
                    parts[2], status=str(body.get("status") or "done"),
                    note=str(body.get("note") or ""))
                return 200, {"ok": True, "ticket": ticket}
            if method == "POST" and len(parts) == 4 and parts[3] == "inputs":
                result = svc.add_ticket_input(
                    ticket_id=parts[2], text=str(body.get("text") or ""),
                    sender=str(body.get("sender") or ""),
                    source=str(body.get("source") or "manual"),
                    external_msg_id=str(body.get("external_msg_id") or ""),
                    thread_id=str(body.get("thread_id") or ""))
                return 200, result
            if method == "POST" and len(parts) == 4 and parts[3] == "continue":
                ticket = svc.continue_ticket(
                    ticket_id=parts[2], prompt=str(body.get("prompt") or ""),
                    worker_id=str(body.get("worker_id") or ""))
                return 200, {"ok": True, "ticket": ticket}
            if method == "POST" and len(parts) == 4 and parts[3] == "outbound":
                target = body.get("target") if isinstance(body.get("target"), dict) else {}
                if not target:
                    for key in ("channel", "chat_id", "open_chat_id", "user_id",
                                "chat_name", "thread_id", "message_id",
                                "open_message_id", "reply_in_thread", "topic_key"):
                        if body.get(key) not in (None, ""):
                            target[key] = body.get(key)
                result = svc.create_ticket_outbound(
                    parts[2], str(body.get("kind") or ""),
                    text=str(body.get("text") or ""),
                    markdown=str(body.get("markdown") or ""),
                    target=target)
                return 200, result

        if len(parts) >= 2 and parts[:2] == ["api", "workers"]:
            if method == "GET" and len(parts) == 2:
                super_id = query.get("super_id") or None
                return 200, {"ok": True, "workers": svc.list_workers(super_id)}
            if method == "POST" and len(parts) == 2:
                worker = svc.spawn_worker(
                    super_id=body.get("super_id"),
                    task=str(body.get("task") or ""),
                    title=str(body.get("title") or ""),
                    cwd=body.get("cwd"),
                    model=str(body.get("model") or ""),
                    acp_cli=body.get("acp_cli"),
                    ticket_id=body.get("ticket_id"),
                    kind=str(body.get("kind") or "task"),
                    summary=str(body.get("summary") or ""),
                    external_refs=body.get("external_refs"),
                    deliverables=body.get("deliverables"),
                    source=str(body.get("source") or "superagent"),
                    thread_id=str(body.get("thread_id") or ""),
                    workflow=str(body.get("workflow") or ""),
                    instructions=str(body.get("instructions") or ""),
                    worker_agent=body.get("worker_agent") or "",
                    dispatch_policy=str(body.get("dispatch_policy") or "manual"),
                )
                return 200, {"ok": True, "worker": worker}
            if len(parts) == 3 and method == "GET":
                return 200, {"ok": True, "worker": svc.get_worker(parts[2])}
            if len(parts) == 4 and parts[3] == "continue" and method == "POST":
                worker = svc.continue_worker(parts[2], str(body.get("prompt") or ""))
                return 200, {"ok": True, "worker": worker}
            if len(parts) == 4 and parts[3] == "stop" and method == "POST":
                result = svc.stop_worker(parts[2])
                return 200, result
            if len(parts) == 4 and parts[3] == "unbind" and method == "POST":
                result = svc.unbind_worker(parts[2])
                return 200, result
            if len(parts) == 5 and parts[3] == "interactions" and method == "POST":
                result = svc.resolve_interaction(
                    worker_id=parts[2], request_id=parts[4],
                    decision=str(body.get("decision") or ""),
                    option_id=str(body.get("option_id") or body.get("optionId") or ""),
                    action=str(body.get("action") or ""),
                    content=body.get("content"))
                return 200, result

        if parts[:2] == ["api", "sessions"]:
            if method == "GET" and parts == ["api", "sessions", "recent"]:
                all_ws = str(query.get("all_workspaces", "0")).lower() in ("1", "true", "yes")
                try:
                    limit = int(query.get("limit", "20") or 20)
                except ValueError:
                    limit = 20
                sessions = svc.list_recent_sessions(
                    cwd=query.get("cwd") or None, limit=limit, include_all_workspaces=all_ws)
                return 200, {"ok": True, "sessions": sessions}
            if method == "GET" and len(parts) == 3:
                return 200, {"ok": True, "session": svc.get_session_detail(parts[2])}
        if method == "POST" and parts == ["api", "sessions", "adopt"]:
            worker = svc.adopt_session(
                super_id=body.get("super_id"),
                conversation_id=str(body.get("conversation_id") or body.get("session_id") or ""),
                title=str(body.get("title") or ""),
                cwd=body.get("cwd"))
            return 200, {"ok": True, "worker": worker}

        if method == "GET" and parts == ["api", "openspec", "changes"]:
            try:
                limit = int(query.get("limit", "100") or 100)
            except ValueError:
                limit = 100
            return 200, {"ok": True, "changes": svc.list_openspec_changes(limit=limit)}
        if method == "GET" and parts == ["api", "openspec", "changes", "search"]:
            try:
                limit = int(query.get("limit", "10") or 10)
            except ValueError:
                limit = 10
            return 200, {"ok": True, "candidates": svc.search_openspec_changes(
                query.get("query") or "", limit=limit)}

        if method == "POST" and parts == ["api", "hooks", "event"]:
            result = svc.hook_event(body)
            return 200, result

        if method == "POST" and parts == ["api", "adapters", "feishu", "poll"]:
            return 200, {"ok": True, "result": svc.poll_feishu_once(body.get("super_id"))}
        if method == "POST" and parts == ["api", "adapters", "meegle", "poll"]:
            return 200, {"ok": True, "result": svc.poll_meegle_once(body.get("super_id"))}
        if method == "GET" and parts == ["api", "adapters"]:
            return 200, {"ok": True,
                         "feishu": svc.store.list_adapter_state("feishu"),
                         "meegle": svc.store.list_adapter_state("meegle")}

        if len(parts) == 2 and parts[:2] == ["api", "events"] and method == "GET":
            include = str(query.get("include_delivered", "1")).lower() not in ("0", "false", "no")
            limit = int(query.get("limit", "200") or 200)
            events = svc.list_events(super_id=query.get("super_id") or None,
                                     include_delivered=include, limit=limit)
            return 200, {"ok": True, "events": events}

        if method == "POST" and parts == ["api", "events", "ack"]:
            result = svc.ack_events(str(body.get("super_id") or ""),
                                    int(body.get("up_to_seq") or 0))
            return 200, result

        return 404, {"ok": False, "error": f"not found: {method} /{'/'.join(parts)}"}


def create_server(service, host: str = "127.0.0.1", port: int = 8765) -> SuperagentHTTPServer:
    return SuperagentHTTPServer((host, int(port)), service)
