"""MCP 与 CLI 从宿主读取自己的地址，计划工具不接受任意收件人。"""
import os
import time


def current_agent(call):
    aid = os.environ.get("SUPERAGENT_AGENT_ID")
    if aid:
        return {"ok": True, "agent_id": aid, "message_id": os.environ.get("SUPERAGENT_MESSAGE_ID", "")}
    tid = os.environ.get("CODEX_THREAD_ID")
    if not tid:
        return {"ok": False, "error": "缺少当前会话标识。请由宿主设置 SUPERAGENT_AGENT_ID 或在当前 Codex 线程的 CLI 中调用。"}
    result = call("register", {"runtime": "codex", "session_id": tid,
                               "cwd": os.environ.get("SUPERAGENT_CWD") or os.getcwd()})
    if not result.get("ok"):
        return result
    return {"ok": True, "agent_id": result["agent"]["agent_id"], "message_id": ""}


def agent_call(call, action, data):
    if action == "discover" and not os.environ.get("SUPERAGENT_AGENT_ID"):
        # 查询不得隐式登记当前 Codex 地址。
        tid = os.environ.get("CODEX_THREAD_ID")
        if tid:
            listing = call("list", {})
            if not listing.get("ok"):
                return listing
            for row in listing["agents"]:
                if row["runtime"] == "codex" and row["session_id"] == tid:
                    return call("discover", {"agent_id": row["agent_id"]})
        return call("discover", {})
    if action in ("schedule", "wakes", "cancel", "discover", "request", "interactions", "resolve", "progress") or (
            action == "send" and data.get("source_id") == "self"):
        owner = current_agent(call)
        if not owner.get("ok"):
            return owner
        if action == "send":
            data = dict(data, source_id=owner["agent_id"])
            if owner["message_id"]:
                data["parent_id"] = owner["message_id"]
        else:
            mid = owner["message_id"] or data.get("message_id", "")
            data = dict(data, agent_id=owner["agent_id"], message_id=mid)
    if action == "request":
        while True:
            response = call(action, data)
            if not response.get("ok") or response["interaction"]["state"] != "waiting":
                return response
            time.sleep(1)
    return call(action, data)
