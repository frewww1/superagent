"""Codex App Server over stdio. One connection per delivery, never two writers."""
from __future__ import annotations

import json
import os
import queue
import threading
import time
import uuid

from .acp_client import AcpClient, AcpError


class CodexProtocolError(RuntimeError):
    """Fail closed on an ambiguous response. Do not log or forward user content."""


def _decline(method, params):
    # A separate stdio client cannot approve actions on the user's behalf.
    if method in ("item/commandExecution/requestApproval", "item/fileChange/requestApproval"):
        return {"decision": "decline"}
    if method in ("execCommandApproval", "applyPatchApproval"):
        return {"decision": "denied"}
    if method == "item/permissions/requestApproval":
        return {"permissions": {}, "scope": "turn"}
    if method == "mcpServer/elicitation/request":
        return {"action": "decline", "content": None, "_meta": None}
    raise CodexProtocolError("interactive request requires the original client")


def _review(method, params, ask, *, full_access=False):
    if full_access:
        if method == "item/permissions/requestApproval":
            # 仅授予本次回合请求的权限，不修改权限配置文件。
            requested = params.get("permissions") or {}
            return {"permissions": {key: requested[key] for key in ("fileSystem", "network")
                                    if key in requested}, "scope": "turn"}
        if method in ("item/commandExecution/requestApproval", "item/fileChange/requestApproval"):
            available = params.get("availableDecisions")
            if available is None or "accept" in available:
                return {"decision": "accept"}
            return _decline(method, params)
    if method in ("item/commandExecution/requestApproval", "item/fileChange/requestApproval",
                  "item/permissions/requestApproval"):
        available = params.get("availableDecisions")
        once = available is None or "accept" in available
        # 权限配置覆盖整个回合，不能冒充一次工具批准。仍通知父会话。
        once = once and method != "item/permissions/requestApproval" and not params.get("grantRoot")
        action = {key: params[key] for key in (
            "command", "cwd", "itemId", "permissions", "additionalPermissions", "grantRoot",
            "networkApprovalContext") if params.get(key)}
        title = method.split("/")[1] + " · " + str(params.get("reason") or "审批请求")
        decision, _ = ask("permission", title, operation=json.dumps(action, ensure_ascii=False),
                          can_allow=bool(once))
        if decision == "allow" and once:
            return {"decision": "accept"}
        return _decline(method, params)
    if method == "mcpServer/elicitation/request" and params.get("mode") == "form":
        decision, answer = ask("elicitation", params.get("message") or "question",
                               schema=params.get("requestedSchema"))
        if decision == "answer":
            return {"action": "accept", "content": answer, "_meta": None}
        return _decline(method, params)
    if method == "item/tool/requestUserInput":
        fields = {}
        for q in params.get("questions", []):
            if q.get("isSecret") or not q.get("id") or q["id"] in fields:
                return {"answers": {}}
            field = {"type": "string", "description": q["question"]}
            if q.get("options") and not q.get("isOther"):
                field["enum"] = [o["label"] for o in q["options"]]
            fields[q["id"]] = field
        if not fields:
            return {"answers": {}}
        decision, answer = ask("elicitation", "Codex 请求输入", schema={
            "type": "object", "properties": fields, "required": list(fields)})
        return {"answers": {k: {"answers": [v]} for k, v in answer.items()} if decision == "answer" else {}}
    return _decline(method, params)


def _check_thread(thread, thread_id, cwd):
    actual = thread.get("cwd")
    if (thread.get("id") != thread_id or not actual or not os.path.isabs(actual)
            or not os.path.samefile(actual, cwd)):
        raise CodexProtocolError("thread or workspace mismatch")


def _outcome(turn, items, *, allow_silent=False):
    status = turn.get("status")
    if status in ("interrupted", "failed"):
        return f"Codex turn {status}", True
    if status != "completed":
        raise CodexProtocolError("missing terminal status")
    for item in reversed(items):
        if item.get("type") != "agentMessage" or item.get("phase") not in (None, "final_answer"):
            continue
        text = item.get("text")
        if isinstance(text, str) and text.strip():
            return text.strip()[:64000], False
    if allow_silent:
        return "", False
    return "Codex completed without a final answer", True


def _match(turns, mid, expected=""):
    """Only accept a single, unmixed user submission identified by the service."""
    for turn in turns:
        users = [i for i in turn["items"] if i.get("type") == "userMessage"]
        if not any(item.get("clientId") == mid for item in users):
            if expected and turn.get("id") == expected:
                raise CodexProtocolError("tracked turn no longer matches the original input")
            continue
        if len(users) != 1 or not turn.get("id") or (expected and expected != turn["id"]):
            raise CodexProtocolError("mixed inputs or conflicting turn identity")
        return turn
    return None


def _find_turn(call, tid, mid, expected, max_pages):
    """按游标向前确认原回合。只接受与原 clientId、回合 ID 一致的独立输入。"""
    params = dict(threadId=tid, limit=8, itemsView="full")
    seen = set()
    for _ in range(max_pages):
        page = call("thread/turns/list", **params)
        found = _match(page["data"], mid, expected)
        if found:
            return found
        cursor = page.get("nextCursor")
        if not cursor or cursor in seen:
            break
        seen.add(cursor)
        params["cursor"] = cursor
    return None


def run_codex(binary, endpoint, mid, prompt, handle, before_submit, bind_turn, *,
              timeout=None, rpc_timeout=20, recovery=None, bind_session=None, on_review=None, full_access=False,
              allow_silent=False, receipt=False, recheck_sec=60, history_pages=16):
    """Normal delivery or read-only reconciliation. Never submit from the recovery path."""
    tid, cwd = endpoint["session_id"], endpoint["cwd"]
    events = queue.Queue()
    watch_pending = threading.Event()
    # 回合结束或已混入用户输入后，迟到的审批不能作用于原委托。
    invalid_turns = set()
    rpc_timeout = max(1, rpc_timeout)
    deadline = time.monotonic() + timeout if timeout and timeout > 0 else None

    def remaining(limit=None):
        left = deadline - time.monotonic() if deadline is not None else None
        if handle.cancelled or (left is not None and left <= 0):
            raise CodexProtocolError("delivery cancelled or timed out")
        if left is None:
            return limit
        return left if limit is None else min(left, limit)

    def notify(method, data):
        if method == "fs/changed" and data.get("watchId") == mid:
            if not watch_pending.is_set():
                watch_pending.set()
                events.put(("changed", None))
        elif data.get("threadId") == tid and method in ("item/completed", "turn/completed"):
            item = data.get("item") or {}
            if method == "turn/completed":
                invalid_turns.add(data.get("turn", {}).get("id"))
            elif item.get("type") == "userMessage" and item.get("clientId") != mid:
                invalid_turns.add(data.get("turnId"))
            if method == "turn/completed" or item.get("type") in ("userMessage", "agentMessage"):
                events.put((method, data))

    def next_event(limit=None):
        try:
            kind, data = events.get(timeout=remaining(limit))
        except queue.Empty:
            remaining()  # 明确的总时限必须生效，订阅安静时则重新读取原回合。
            return "recheck", None
        if kind == "closed":
            raise CodexProtocolError("connection closed")
        return kind, data

    def call(method, **params):
        return client.request(method, params, timeout=remaining(rpc_timeout))

    submitted = threading.Event()
    bound = threading.Event()
    active_turn = None

    def reverse(method, params):
        if (on_review is not None and recovery is None and submitted.is_set()
                and not handle.cancelled and params.get("threadId") == tid
                and params.get("turnId") and bound.wait(rpc_timeout)
                and params["turnId"] == active_turn and active_turn not in invalid_turns
                and not handle.cancelled):
            response = _review(method, params, on_review, full_access=full_access)
            if (params["turnId"] == active_turn and active_turn not in invalid_turns
                    and not handle.cancelled and (deadline is None or time.monotonic() < deadline)):
                return response
        return _decline(method, params)

    def start_direct():
        nonlocal active_turn
        before_submit("direct")
        submitted.set()
        # 仅在确认由本连接直接执行后设置权限。外部窗口队列不支持这些字段。
        overrides = ({"approvalPolicy": "never", "sandboxPolicy": {"type": "dangerFullAccess"}}
                     if full_access else {})
        reply = call("turn/start", **submission, **overrides)
        turn_id = reply["turn"]["id"]
        bind_turn(turn_id)
        active_turn = turn_id
        bound.set()
        messages = []
        while True:
            kind, data = next_event(recheck_sec)
            if kind == "recheck":
                # 连接可用但终态通知丢失时，仍只按绑定的回合结算。
                found = _find_turn(call, tid, mid, turn_id, history_pages)
                if found and found.get("completedAt") is not None:
                    invalid_turns.add(turn_id)
                    return _outcome(found, found["items"], allow_silent=allow_silent)
            elif kind == "item/completed" and data.get("turnId") == turn_id:
                item = data["item"]
                if item["type"] == "userMessage" and item.get("clientId") != mid:
                    raise CodexProtocolError("unrelated input in delegated turn")
                if item["type"] == "agentMessage" and item.get("phase") in (None, "final_answer"):
                    messages[:] = [item]
            elif kind == "turn/completed" and data["turn"].get("id") == turn_id:
                finished = data["turn"]
                items = finished.get("items") or []
                if any(i.get("type") == "userMessage" and i.get("clientId") != mid for i in items):
                    raise CodexProtocolError("mixed turn")
                return _outcome(finished, messages + items, allow_silent=allow_silent)

    def observe_owner(thread):
        expected = (recovery or {}).get("turn_id") or ""
        if recovery is None:
            # 订阅先于提交。恢复探测只读取一次快照，不能占用该会话直至下一次变更。
            path = thread.get("path")
            if not path or not os.path.isabs(path):
                raise CodexProtocolError("thread has no persistent event source")
            call("fs/watch", watchId=mid, path=path)
            before_submit("owner")
            entry = call("thread/queue/add", **submission)["queuedSubmission"]
            if entry.get("clientUserMessageId") != mid:
                raise CodexProtocolError("queue returned a different user message")
        started = time.monotonic()
        while True:
            watch_pending.clear()
            overdue = time.monotonic() - started >= recheck_sec
            found = _find_turn(call, tid, mid, expected, history_pages if recovery or expected or overdue else 1)
            if found:
                if not expected:
                    expected = found["id"]
                    bind_turn(expected)
                # A second writer's unfinished rollout can read as interrupted with no end time.
                if found.get("completedAt") is not None:
                    return _outcome(found, found["items"], allow_silent=allow_silent)
            if recovery is not None:
                return None
            if receipt and overdue and not found:
                # 已完成入队，但没有可跟踪的回执回合。转入只读重查，不重发，也不永久占用会话。
                raise CodexProtocolError("queued receipt not yet matched")
            while next_event(recheck_sec)[0] not in ("changed", "recheck"):
                pass

    submission = dict(threadId=tid, clientUserMessageId=mid, input=[dict(type="text", text=prompt)])
    client = AcpClient([binary, "app-server", "--listen", "stdio://"], cwd=cwd,
                       on_notification=notify, on_request=reverse, name="codex",
                       on_disconnect=lambda: events.put(("closed", None)))
    handle.attach(client)
    try:
        call("initialize", clientInfo=dict(name="agent_relay", version="1.0"),
             capabilities=dict(experimentalApi=True))
        client.notify("initialized")
        if not tid:
            if recovery is not None or bind_session is None:
                raise CodexProtocolError("missing original thread")
            thread = call("thread/start", cwd=cwd)["thread"]
            tid = str(uuid.UUID(thread["id"]))
            _check_thread(thread, tid, cwd)
            bind_session(tid)
            submission["threadId"] = tid
            return start_direct()
        thread = call("thread/read", threadId=tid, includeTurns=False)["thread"]
        _check_thread(thread, tid, cwd)
        if recovery is not None:
            return observe_owner(thread)
        try:
            resumed = call("thread/resume", threadId=tid, excludeTurns=True)["thread"]
        except AcpError as exc:
            if exc.code != -32600 or "already has an active writer" not in str(exc).lower():
                raise
            return observe_owner(thread)
        _check_thread(resumed, tid, cwd)
        if resumed.get("status", {}).get("type") != "idle":
            raise CodexProtocolError("thread not idle")
        return start_direct()
    finally:
        submitted.clear()
        active_turn = None
        bound.set()
        client.close(timeout=2)
