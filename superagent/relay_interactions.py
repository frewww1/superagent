"""Relay 子任务交互。原回合持有执行权，审核通知永远不充当执行结果。"""
import json
import logging
import time
import uuid

from .acp_runner import auto_permission_response
from .relay_catalog import safe_id, text

log = logging.getLogger("superagent")


def _details(kind, title, schema=None, operation="", can_allow=True):
    if kind not in ("permission", "elicitation"):
        raise ValueError("invalid interaction kind")
    details = {"title": text(title, "title", 1000)}
    if kind == "permission":
        details["can_allow"] = bool(can_allow)
        if operation:
            details["operation"] = text(operation, "operation", 8192)
    else:
        if schema and (not isinstance(schema, dict) or schema.get("type", "object") != "object"):
            raise ValueError("expected an object schema")
        schema = schema or {}
        props = schema.get("properties", {})
        required = schema.get("required", [])
        if (not isinstance(props, dict) or not isinstance(required, list)
                or not all(isinstance(k, str) for k in required)
                or not all(isinstance(f, dict) and isinstance(f.get("type", "string"), str)
                           and isinstance(f.get("enum", []), list) for f in props.values())):
            raise ValueError("unsupported question schema")
        details["schema"] = schema
    if len(json.dumps(details, ensure_ascii=False)) > 12000:
        raise ValueError("interaction too large")
    return details


def _check_answer(schema, content):
    if not isinstance(content, dict) or len(json.dumps(content, ensure_ascii=False)) > 12000:
        raise ValueError("answer must be a JSON object of at most 12000 characters")
    props = schema.get("properties") or {}
    if not set(schema.get("required") or []).issubset(content):
        raise ValueError("required answer field missing")
    for key, value in content.items():
        if key not in props and (props or schema.get("additionalProperties") is False):
            raise ValueError("unexpected answer field")
        field = props.get(key, {})
        types = {"string": (str,), "number": (float, int), "integer": (int,), "boolean": (bool,),
                 "array": (list,), "object": (dict,)}
        if field.get("type") in types and type(value) not in types[field["type"]]:
            raise ValueError("invalid answer type")
        if "enum" in field and value not in field["enum"]:
            raise ValueError("invalid answer option")


def _public(row):
    return {key: row[key] for key in (
        "interaction_id", "task_id", "child_id", "kind", "details", "reviewer_id",
        "route_id", "notice_id", "state", "deadline", "created_at")}


class RelayInteractions:
    def __init__(self, mail):
        self.mail = mail
        self.store = mail.store
        self.cfg = mail.cfg

    def full_access(self, message):
        """仅派发任务继承自动执行策略。回执、进度、交互及自唤醒沿用原权限。"""
        return self.cfg.approval_policy == "auto" and message["kind"] == "task"

    def _open(self, agent_id, message_id, request_id, kind, details):
        if self.mail.service._shutting_down:
            raise ValueError("service shutting down")
        timeout = self.cfg.approval_timeout_sec
        mid = safe_id(message_id, "message_id")
        agent_id = safe_id(agent_id, "agent_id")
        auto = kind == "permission" and self.cfg.approval_policy == "auto"
        if auto:
            self._check_worker(agent_id)
        return self.store.open_review(mid, agent_id,
                                      safe_id(request_id, "request_id"), kind, details,
                                      time.time() + timeout if timeout > 0 else 0, auto_allow=auto)

    def progress(self, agent_id, message_id, request_id, summary):
        return self.store.report_progress(safe_id(agent_id, "agent_id"), safe_id(message_id, "message_id"),
                                          safe_id(request_id, "request_id"), text(summary, "summary", 2000))

    def request(self, agent_id, message_id, request_id, kind, title, schema=None, operation=""):
        """外部客户端在原任务内用相同的 request_id 等待，HTTP 重试不会重新发起审批。"""
        row = self._open(agent_id, message_id, request_id, kind, _details(kind, title, schema, operation))
        if row["state"] not in ("resolved", "expired"):
            return {"interaction_id": row["interaction_id"], "state": "waiting"}
        return {"interaction_id": row["interaction_id"], "state": row["state"],
                "decision": row["decision"] or "deny", "content": row["content"]}

    def wait(self, message, turn, kind, title, *, schema=None, operation="", can_allow=True):
        """ACP/Codex 反向请求线程等待，绝不阻塞协调循环。"""
        if message["kind"] != "task" or turn.cancelled:
            return "deny", None
        try:
            row = self._open(message["target_id"], message["message_id"], uuid.uuid4().hex, kind,
                             _details(kind, title, schema, operation, can_allow))
            while not self.mail.service._shutting_down and not turn.cancelled:
                if row["state"] == "resolved":
                    return row["decision"], row["content"]
                if row["state"] == "expired" or (row["deadline"] and time.time() >= row["deadline"]):
                    break
                time.sleep(.15)
                if self.mail.service._shutting_down:
                    break
                row = self.store.interaction(row["interaction_id"])
        except (TypeError, ValueError, KeyError):
            log.warning("invalid or inactive Relay interaction for %s", message["message_id"])
        return "deny", None

    def acp(self, message, turn, kind, payload):
        title = payload.get("title") or kind
        if kind == "permission":
            options = payload.get("options", [])
            if self.full_access(message):
                active = self.store.agent_message(message["message_id"])
                if (not active or active["status"] != "running" or turn.cancelled
                        or self.mail.service._shutting_down):
                    return {"outcome": {"outcome": "cancelled"}}
                try:
                    self._check_worker(active["target_id"])
                except ValueError:
                    return {"outcome": {"outcome": "cancelled"}}
                return auto_permission_response(options)

            def unique_option(kind):
                ids = [o["optionId"] for o in options if o.get("kind") == kind and o.get("optionId")]
                if len(ids) != 1 or sum(o.get("optionId") == ids[0] for o in options) != 1:
                    return ""
                return ids[0]

            once, reject = unique_option("allow_once"), unique_option("reject_once")
            call = payload.get("tool_call") or {}
            raw = call.get("rawInput") if isinstance(call, dict) else None
            action = ""
            if isinstance(raw, dict):
                action = next((raw[k] for k in ("command", "cmd", "file_path", "path") if raw.get(k)), "")
            decision, _ = self.wait(message, turn, kind, title, operation=str(action), can_allow=bool(once))
            chosen = once if decision == "allow" else reject
            if not chosen:
                return {"outcome": {"outcome": "cancelled"}}
            return {"outcome": {"outcome": "selected", "optionId": chosen}}
        if kind == "elicitation":
            req = payload.get("request") or {}
            if req.get("mode") == "url":
                return {"action": "decline"}
            decision, answer = self.wait(message, turn, kind, title,
                                         schema=req.get("requestedSchema") or req.get("requested_schema"))
            if decision == "answer":
                return {"action": "accept", "content": answer}
        return {"action": "decline"}

    def pending(self, agent_id, message_id=""):
        owner = self.mail._owner(agent_id, message_id)
        return [_public(r) for r in self.store.pending_reviews(owner["agent_id"])
                if not message_id or r["notice_id"] == message_id]

    def resolve(self, agent_id, interaction_id, decision, content=None, message_id=""):
        owner = self.mail._owner(agent_id, message_id)
        row = self.store.interaction(safe_id(interaction_id, "interaction_id"))
        if (not row or row["reviewer_id"] != owner["agent_id"] or row["state"] != "pending"
                or (message_id and message_id != row["notice_id"])):
            raise ValueError("not a pending interaction for this reviewer")
        if decision == "ask_user" and not (self.cfg.feishu_adapter_enabled and self.cfg.workhub_cards_enabled
                                           and self.cfg.outbound_enabled):
            raise ValueError("WorkHub cards disabled")
        return _public(self._decide(row, decision, content))

    def _decide(self, row, decision, content, seq=None):
        if decision not in ("allow", "deny", "answer", "escalate", "ask_user"):
            raise ValueError("unsupported decision")
        details = row["details"]
        if decision == "answer":
            if row["kind"] != "elicitation":
                raise ValueError("only questions accept answers")
            _check_answer(details["schema"], content)
        elif content is not None:
            raise ValueError("unexpected answer")
        if decision in ("allow", "ask_user") and row["kind"] == "permission" and not details["can_allow"]:
            raise ValueError("no single-use permission available")
        if decision == "allow" and row["kind"] != "permission":
            raise ValueError("questions require a structured answer")
        if decision in ("allow", "answer", "ask_user"):
            self._check_chain(row)
        return self.store.decide_review(row, decision, content, seq=seq)

    def _check_chain(self, row):
        self._check_worker(row["child_id"])
        mid = row["task_id"]
        while mid:
            msg = self.store.agent_message(mid)
            if not msg or msg["status"] not in ("running", "waiting", "delivered"):
                raise ValueError("delegation chain no longer active")
            self._check_worker(msg["source_id"])
            mid = msg["parent_id"]

    def _check_worker(self, aid):
        if not aid.startswith("w-"):
            return
        worker = self.store.get_worker(aid)
        if not worker or worker["status"] == "stopped":
            raise ValueError("worker stopped")
        if worker.get("ticket_id"):
            tid = worker["ticket_id"]
            ticket = self.store.get_ticket(tid)
            if (not ticket or ticket["status"] in ("done", "blocked", "cancelled", "waiting_human")
                    or ticket["dispatch_policy"] == "confirm"
                    or ticket.get("active_worker_id") not in (None, "", aid)
                    or self.mail.service._ticket_waits_for_human_input(tid)):
                raise ValueError("ticket does not permit this decision")

    def process_card(self):
        row = self.store.claim_review_card()
        if not row:
            return
        iid = row["interaction_id"]
        try:
            self._check_chain(row)
            data = self.mail.service.workhub.send_review(row)
        except Exception as exc:
            # 发送异常不重发、不回退来源聊天，也不放行原调用。
            log.warning("Relay card %s unavailable (%s)", iid, type(exc).__name__)
            self.store.sent_review_card(iid, "expired")
            return
        self.store.sent_review_card(iid, "sent", data["message_id"])

    def card_answer(self, iid, payload, seq):
        from .workhub import review_choice
        row = self.store.interaction(iid)
        if not row or not row["provider_id"]:
            return "", "not_found"
        mid = row["provider_id"]
        if row["state"] not in ("sent", "resolved"):
            return mid, "not_found"
        try:
            decision, content = review_choice(row, payload)
            if row["state"] == "resolved":
                same = row["answer_seq"] == seq and row["decision"] == decision and row["content"] == content
                return mid, "" if same else "not_found"
            self._decide(row, decision, content, seq=seq)
            return mid, ""
        except (ValueError, TypeError, KeyError):
            return mid, "invalid_answer"
