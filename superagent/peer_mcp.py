"""Per-turn MCP entrypoint. No admin, shell, messaging or approval tools."""
import json
import sys
import time
import urllib.request
import urllib.error

from mcp.server.fastmcp import FastMCP
from pydantic import Field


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
                "Agent Relay 会自动向发件会话投递 result 并尝试唤醒。状态不明时会报告待核实进度。")
    elif state == "delivered":
        hint = "旧版队列摘要已投递，等待接收方用 finish_agent_task 确认后自动回传。无需轮询。"
    elif state in ("done", "failed"):
        hint = "原任务已结束，回执已生成。重试不会重复派发或再次通知。请按 reply_for 核对回执。"
    else:
        hint = "已向派发方收件箱写入待核实提醒。请核实原回合，不要重复派发。"
    return {**response, "notification": {
        "recipient_id": task["source_id"], "reply_for": task["message_id"],
        "poll_required": False, "guidance": hint,
    }}


def _during_restart(local, req, timeout=20):
    # A refused connection sent no request. Never replay a POST after an ambiguous read error.
    until = time.monotonic() + timeout
    while True:
        try:
            with local.open(req, timeout=10) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            return {"ok": False, "error": exc.read().decode("utf-8", errors="replace")}
        except urllib.error.URLError as exc:
            if not isinstance(exc.reason, ConnectionRefusedError) or time.monotonic() >= until:
                raise
            time.sleep(.25)


def main(port: int, recipient: str, current: str):
    mcp = FastMCP("agent_mail", instructions=(
        "子任务需审批时调用 request_agent_interaction。收到 interaction_request 必须核实后"
        "调用 resolve_agent_interaction 处理，文字回复不能授权。"
        "list_agents 查看当前可选目标。schedule_agent_wake 为本会话安排一次或周期唤醒。"
        "请在本轮直接给出结论，调度器会自动回传。经授权转派后可结束本轮，无需轮询。"
        "子任务结束后调度器会尝试唤醒本会话，收到结果后结合原任务汇总。"
    ))
    local = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(route, **data):
        url = f"http://127.0.0.1:{port}/api/agents/{route}"
        req = urllib.request.Request(url, json.dumps(data).encode(),
                                     {"Content-Type": "application/json"})
        return _during_restart(local, req)

    def bound(route, **kwargs):
        return call(route, agent_id=recipient, message_id=current, **kwargs)

    @mcp.tool()
    def list_agents() -> dict:
        """查看本轮可供 delegate 选择的 target_id，包括新建、具名和已登记的会话。"""
        return bound("discover")

    @mcp.tool()
    def report_agent_progress(summary: str, request_id: str) -> dict:
        """向直接父会话报告当前任务的重要进度。重试复用 request_id，不结束任务。"""
        return bound("progress", summary=summary, request_id=request_id)

    @mcp.tool()
    def list_agent_interactions() -> dict:
        """查看本回合待处理的子任务审批与提问。"""
        return bound("interactions")

    @mcp.tool()
    def resolve_agent_interaction(interaction_id: str, decision: str, content: dict | None = None) -> dict:
        """在原授权内单次 allow，越权 deny，回答用 answer 和 content 对象。
        转上级用 escalate，确需本人决定用 ask_user 发 WorkHub 选择卡。"""
        return bound("resolve", interaction_id=interaction_id, decision=decision, content=content)

    @mcp.tool()
    def request_agent_interaction(kind: str, title: str, request_id: str, operation: str = "",
                                  schema: dict | None = None) -> dict:
        """暂停当前委托请求父 Agent 决策。permission 附 operation 或 elicitation 附 schema。
        重试用同一 request_id。只有明确 allow 才能执行该次操作。"""
        while True:
            response = bound("request", kind=kind, title=title, request_id=request_id,
                             operation=operation, schema=schema)
            if not response.get("ok") or response["interaction"]["state"] != "waiting":
                return response
            time.sleep(1)

    @mcp.tool()
    def schedule_agent_wake(task: str, request_id: str, at: str = "", delay_seconds: int | None = None,
                            interval_seconds: int | None = None) -> dict:
        """为自己安排唤醒。首次指定带时区 ISO 时间 at 或延迟 delay_seconds。
        加 interval_seconds 周期执行，只填间隔则一个间隔后首次唤醒。重试复用 request_id。"""
        return bound("schedule", task=task, request_id=request_id, at=at, delay_seconds=delay_seconds,
                     interval_seconds=interval_seconds)

    @mcp.tool()
    def list_agent_wakes(include_inactive: bool = False) -> dict:
        """查看本会话计划。include_inactive 也返回已触发和取消的计划。"""
        return bound("wakes", include_inactive=include_inactive)

    @mcp.tool()
    def cancel_agent_wake(wake_id: str) -> dict:
        """取消本会话的计划，不撤回已开始的回合。"""
        return bound("cancel", wake_id=wake_id)

    @mcp.tool()
    def my_message() -> dict:
        """Read the message addressed to this turn."""
        if not current:
            return {"ok": False, "error": "当前回合没有定向消息"}
        return bound("inbox")

    @mcp.tool()
    def delegate(target_id: str = "", task: str = Field(...), request_id: str = Field(...),
                 cwd: str | None = None) -> dict:
        """仅在明确授权时异步转派子任务。省略 target_id 默认 new:codebuddy。重试同一任务复用 request_id。
        new:运行时 可用 cwd 指定目标项目的已有绝对目录，省略时继承当前工作区。
        已有会话和具名 Agent 的目录不可改绑。重试保持目录一致。
        已排队即可结束本轮，无需轮询。完成或确定失败后自动回传并尝试唤醒本会话。
        收到回执时汇总结论，不要再转派回执。"""
        result = call("send", source_id=recipient, target_id=target_id, task=task, cwd=cwd,
                      request_id=(current + ":" if current else "") + request_id, parent_id=current)
        return with_notification(result)

    mcp.run(transport="stdio")


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2], sys.argv[3])
