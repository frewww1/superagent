"""MCP 与 CLI 从宿主读取自己的地址，计划工具不接受任意收件人。"""
import os
import time


def current_agent(call, *, discover=False):
    aid = os.environ.get("SUPERAGENT_AGENT_ID")
    if aid:
        return {"ok": True, "agent_id": aid, "message_id": os.environ.get("SUPERAGENT_MESSAGE_ID", "")}
    tid = os.environ.get("CODEX_THREAD_ID")
    if tid:
        # 新建的跨项目 Codex 线程已绑定目标工作区，MCP 宿主的默认目录可能仍是发件项目。
        listing = call("list", {})
        if not listing.get("ok"):
            return listing
        for row in listing["agents"]:
            if row["runtime"] == "codex" and row["session_id"] == tid:
                return {"ok": True, "agent_id": row["agent_id"], "message_id": ""}
    if discover:
        return {"ok": True, "agent_id": "", "message_id": ""}
    if not tid:
        return {"ok": False, "error": "缺少当前会话标识。请由宿主设置 SUPERAGENT_AGENT_ID 或在当前 Codex 线程的 CLI 中调用。"}
    result = call("register", {"runtime": "codex", "session_id": tid,
                               "cwd": os.environ.get("SUPERAGENT_CWD") or os.getcwd()})
    if not result.get("ok"):
        return result
    return {"ok": True, "agent_id": result["agent"]["agent_id"], "message_id": ""}


def agent_call(call, action, data):
    if action in ("team", "schedule", "wakes", "cancel", "discover", "request", "interactions", "resolve", "progress") or (
            action == "send" and (data.get("source_id") == "self" or os.environ.get("SUPERAGENT_AGENT_ID"))):
        owner = current_agent(call, discover=action == "discover")
        if not owner.get("ok"):
            return owner
        if action == "send":
            if data.get("source_id") not in ("self", owner["agent_id"]):
                return {"ok": False, "error": "wrong source_id for this host"}
            data = dict(data, source_id=owner["agent_id"])
            if owner["message_id"]:
                data["parent_id"] = owner["message_id"]
        else:
            if owner["message_id"] and data.get("message_id") not in (None, "", owner["message_id"]):
                return {"ok": False, "error": "wrong message_id for this turn"}
            mid = owner["message_id"] or data.get("message_id", "")
            data = dict(data, agent_id=owner["agent_id"], message_id=mid)
    if action == "request":
        while True:
            response = call(action, data)
            if not response.get("ok") or response["interaction"]["state"] != "waiting":
                return response
            time.sleep(1)
    return call(action, data)
