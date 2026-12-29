"""Per-turn MCP entrypoint. No admin, shell, messaging or approval tools."""
import json
import sys
import urllib.request

from mcp.server.fastmcp import FastMCP


def with_notification(response: dict) -> dict:
    """Explain a dispatch without modifying the stored message or promising delivery."""
    if not response.get("ok"):
        return response
    task = response["message"]
    # Reusing request_id can return a task in any state, including a terminal one.
    state = task["status"]
    if state in ("queued", "running", "waiting"):
        phase = {"queued": "任务已排队", "running": "任务执行中", "waiting": "任务正在等待子任务"}[state]
        hint = (phase + "，可以结束本轮，无需轮询。任务完成或确定失败后，"
                "Agent Relay 会自动向发件会话投递 result 并尝试唤醒。")
    elif state == "delivered":
        hint = "旧版队列摘要已投递，等待接收方用 finish_agent_task 确认后自动回传。无需轮询。"
    elif state in ("done", "failed"):
        hint = "原任务已结束，回执已生成。重试不会重复派发或再次通知。请按 reply_for 核对回执。"
    else:
        hint = "投递结果待核实，暂不能确认是否会自动回传。请核实原回合，不要重复派发。"
    return {**response, "notification": {
        "recipient_id": task["source_id"], "reply_for": task["message_id"],
        "poll_required": False, "guidance": hint,
    }}


def main(port: int, recipient: str, current: str):
    mcp = FastMCP("agent_mail", instructions=(
        "请在本轮直接给出结论，调度器会自动回传。经授权转派后可结束本轮，无需轮询。"
        "子任务结束后调度器会尝试唤醒本会话，收到结果后结合原任务汇总。"
    ))
    local = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(operation, **data):
        url = f"http://127.0.0.1:{port}/api/agents/{operation}"
        req = urllib.request.Request(url, json.dumps(data).encode(),
                                     {"Content-Type": "application/json"})
        with local.open(req, timeout=10) as response:
            return json.load(response)

    @mcp.tool()
    def my_message() -> dict:
        """Read the message addressed to this turn."""
        return call("inbox", agent_id=recipient, message_id=current)

    @mcp.tool()
    def delegate(target_id: str, task: str, request_id: str) -> dict:
        """仅在明确授权时异步转派子任务。重试同一任务复用 request_id。
        已排队即可结束本轮，无需轮询。完成或确定失败后自动回传并尝试唤醒本会话。
        收到回执时汇总结论，不要再转派回执。"""
        result = call("send", source_id=recipient, target_id=target_id, task=task,
                      request_id=current + ":" + request_id, parent_id=current)
        return with_notification(result)

    mcp.run(transport="stdio")


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2], sys.argv[3])
