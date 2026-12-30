"""WorkHub Agent Dispatch 本人提问卡。只使用本机席位，不接收外部 HTTP 回调。"""
import http.client
import json
import logging
import os
import time
import uuid

logger = logging.getLogger("superagent")

_OPTIONS = (
    ("执行", "批准并派发给 Worker"),
    ("暂缓", "保留待确认，稍后在主会话处理"),
    ("取消", "关闭这张工单，不派发"),
)
_PREFIX = "/api/link-agent/agent-dispatch"
_CARD_TITLE = "【AI回复】Superagent · 工单待确认"


_REVIEW_TITLE = "【AI回复】Superagent · 子任务待决策"


def is_confirmation_card(text: str) -> bool:
    return _CARD_TITLE in text or _REVIEW_TITLE in text


class DeliveryUnknown(Exception):
    """WorkHub 可能已接收，不能安全重发。"""


def _request(path: str, body: dict | None = None, timeout: float = 4.0) -> dict:
    # 直连本机，不经系统代理或重定向。收件人由 WorkHub 当前账号确定。
    conn = http.client.HTTPConnection("127.0.0.1", 19860, timeout=timeout)
    try:
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        conn.request("GET" if data is None else "POST", _PREFIX + path, data,
                     {"Content-Type": "application/json"})
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"WorkHub HTTP {response.status}")
        result = json.loads(response.read())
        if not isinstance(result, dict) or not isinstance(result.get("ok"), bool):
            raise RuntimeError("WorkHub 返回格式异常")
        return result
    finally:
        conn.close()


def _choice(payload: dict) -> str:
    """WorkHub 转发的单选答案使用从零起算的下标，文本和关闭表单均不能授权。"""
    answers = payload.get("answers")
    if (payload.get("cancel") or not isinstance(answers, list) or len(answers) != 1
            or not isinstance(answers[0], dict)):
        return ""
    answer = answers[0]
    indexes = answer.get("optionIndexes")
    if (type(answer.get("questionIndex")) is not int or answer["questionIndex"] != 0
            or answer.get("text") or not isinstance(indexes, list) or len(indexes) != 1
            or type(indexes[0]) is not int or not 0 <= indexes[0] < len(_OPTIONS)):
        return ""
    return _OPTIONS[indexes[0]][0]


def _card(ticket: dict, action: dict) -> dict:
    def plain(value, limit):
        return " ".join(str(value or "").split())[:limit]

    tid = ticket["ticket_id"]
    title = plain(ticket["title"], 120)
    requester = plain(ticket.get("requester"), 50)
    chat = plain(ticket.get("reply_target", {}).get("chat_name"), 60)
    summary = plain(ticket.get("summary"), 350)
    source = " · ".join(x for x in (requester, chat, plain(ticket.get("workflow"), 50)) if x)
    lines = [title, source, summary if summary != title else "", "请选择工单处理方式并提交。"]
    question = "\n".join(line for line in lines if line)
    return {
        "title": f"{_CARD_TITLE} {tid}", "text": question, "kind": "ask", "fresh": True,
        "ask": {
            "tool_call_id": f"{tid}:{action['action_id']}",
            "questions": [{
                "header": tid, "question": question, "multiSelect": False,
                "options": [{"label": label, "description": desc, "hasPreview": False}
                            for label, desc in _OPTIONS],
            }],
        },
    }


def _review_options(row):
    if row["kind"] == "permission":
        return [("仅本次允许", "allow", None), ("拒绝", "deny", None)]
    props = row["details"]["schema"].get("properties") or {}
    options = []
    if len(props) == 1:
        key, field = next(iter(props.items()))
        values = field.get("enum") or ([True, False] if field.get("type") == "boolean" else [])
        if 0 < len(values) <= 8 and all(len(str(v)) <= 60 for v in values):
            options = [(str(v), "answer", {key: v}) for v in values]
    return options + [("拒绝回答", "deny", None)]


def _review_card(row):
    details = row["details"]
    options = _review_options(row)
    fields = [f"子任务 {row['task_id']} · {row['child_id']}", details["title"]]
    if details.get("operation"):
        fields.append(details["operation"])
    if row["kind"] == "elicitation" and len(options) == 1:
        props = details["schema"].get("properties") or {}
        fields.append("请在其他答案中输入" + ("回答" if len(props) == 1 else " JSON 对象"))
        fields.append(json.dumps(props, ensure_ascii=False))
    question = "\n".join(fields)
    if len(question) > 3000:
        raise ValueError("request too long for a review card")
    return {"title": _REVIEW_TITLE, "text": question, "kind": "ask", "fresh": True,
            "ask": {"tool_call_id": "relay:" + row["interaction_id"], "questions": [{
                "header": "子任务审批" if row["kind"] == "permission" else "子任务提问",
                "question": question, "multiSelect": False,
                "options": [{"label": label, "description": "", "hasPreview": False}
                            for label, _, _ in options]}]}}


def review_choice(row, payload):
    answers = payload.get("answers")
    if (payload.get("cancel") or not isinstance(answers, list) or len(answers) != 1
            or not isinstance(answers[0], dict)):
        raise ValueError("no single decision")
    answer = answers[0]
    if type(answer.get("questionIndex")) is not int or answer["questionIndex"] != 0:
        raise ValueError("wrong question")
    indexes = answer.get("optionIndexes", [])
    options = _review_options(row)
    if answer.get("text"):
        if indexes != [] or row["kind"] != "elicitation" or not isinstance(answer["text"], str):
            raise ValueError("unexpected text")
        props = row["details"]["schema"].get("properties") or {}
        value = answer["text"].strip()
        if not value:
            raise ValueError("empty answer")
        if len(props) == 1:
            key, field = next(iter(props.items()))
            return "answer", {key: value if field.get("type", "string") == "string" else json.loads(value)}
        return "answer", json.loads(value)
    if (not isinstance(indexes, list) or len(indexes) != 1 or type(indexes[0]) is not int
            or not 0 <= indexes[0] < len(options)):
        raise ValueError("invalid choice")
    return options[indexes[0]][1:]


class WorkHubCards:
    """与 outbox 共用单个轮询线程。首次发卡时注册，服务重启后沿用原席位。"""

    def __init__(self, store):
        self.store = store
        self.seat_id = store.get_adapter_state("workhub", "seat_id", "")
        self.heartbeat_at = 0.0
        self.next_poll = 0.0

    def _seat(self, path, body=None):
        data = _request(f"/seat/{self.seat_id}/{path}", body,
                        timeout=25.0 if path == "notify" else 4.0)
        if not data["ok"]:
            raise RuntimeError("WorkHub " + str(data.get("error") or "席位请求失败")[:160])
        return data

    def _register(self):
        if not self.seat_id:
            self.seat_id = "superagent-" + uuid.uuid4().hex
            self.store.set_adapter_state("workhub", "seat_id", self.seat_id)
        # 使用 Agent Dispatch 的收件箱协议，不绑定终端或任务话题。
        data = _request("/seat/register", {
            "seat_id": self.seat_id, "name": "Superagent 工单", "pid": os.getpid(),
            "source": "terminal", "agent": "pi", "state": "idle",
        })
        seat = data.get("seat") or {}
        if not data["ok"] or seat.get("seat_id") != self.seat_id or seat.get("thread_key"):
            raise RuntimeError("WorkHub 本人席位不可用")
        if not {"seat_channel", "per_owner_receiver", "ask_card"}.issubset(data.get("caps") or []):
            raise RuntimeError("WorkHub 未连接或不支持本人提问卡")
        self.heartbeat_at = time.monotonic() + 30

    def send(self, ticket: dict, action: dict) -> dict:
        return self._send(_card(ticket, action))

    def send_review(self, row):
        return self._send(_review_card(row))

    def _send(self, body):
        self._register()
        try:
            data = _request(f"/seat/{self.seat_id}/notify", body, timeout=25.0)
        except (OSError, http.client.HTTPException, ValueError, RuntimeError) as exc:
            raise DeliveryUnknown("WorkHub 发送结果不明，请核实原卡") from exc
        if not data["ok"]:
            error = str(data.get("error") or "发卡失败")[:160]
            # 本地转发器会把上游响应超时包装成 HTTP 200 / ok=false。
            if any(s in error.lower() for s in ("超时", "timeout", "timed out", "断开", "connection closed")):
                raise DeliveryUnknown("WorkHub 响应中断，请核实原卡")
            raise RuntimeError("WorkHub " + error)
        if not isinstance(data.get("message_id"), str) or not data["message_id"].strip():
            raise DeliveryUnknown("WorkHub 未返回原卡消息 ID，请核实投递状态")
        return data

    def poll(self, apply_answer):
        if not self.seat_id or time.monotonic() < self.next_poll:
            return
        try:
            if not self.heartbeat_at:
                self._register()
            elif time.monotonic() >= self.heartbeat_at:
                self._seat("heartbeat", {"state": "idle", "name": "Superagent 工单"})
                self.heartbeat_at = time.monotonic() + 30
            messages = self._seat("inbox?since=0")["messages"]
            for msg in messages:
                seq = msg["seq"]
                if type(seq) is not int or seq <= 0:
                    raise RuntimeError("WorkHub 消息序号异常")
                if msg.get("source") == "feishu" and msg.get("kind") == "ask_answer":
                    self._answer(msg.get("payload"), seq, apply_answer)
                self._seat("ack", {"seq": seq})
        except Exception as exc:
            self.heartbeat_at = 0.0
            self.next_poll = time.monotonic() + 10
            logger.warning("WorkHub 工单卡收件失败，将重试：%s", exc)

    def _answer(self, payload, seq, apply_answer):
        if not isinstance(payload, dict) or not isinstance(payload.get("tool_call_id"), str):
            return
        call_id = payload["tool_call_id"]
        message_id, code = apply_answer(call_id, payload if call_id.startswith("relay:") else _choice(payload), seq)
        if not message_id:
            return
        # 决策已经落库。原卡被撤回等原因导致回写失败时，不能堵住其他工单的答案。
        try:
            self._report(message_id, code)
        except (OSError, http.client.HTTPException, ValueError, RuntimeError) as exc:
            logger.warning("WorkHub 原卡回写失败 seq=%s：%s", seq, exc)

    def _report(self, message_id: str, code: str):
        reasons = {"invalid_answer": "请核对原问题和选项，未执行任何操作",
                   "not_found": "请求状态已变化，本次选择未生效"}
        self._seat("notify", {
            "kind": "ask_result", "message_id": message_id,
            "ask_result": {"ok": not code, "code": code, "reason": reasons.get(code, "")},
        })
