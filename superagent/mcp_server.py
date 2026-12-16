"""MCP stdio server：把协调服务的 API 暴露成 tools 给 superagent 调用。

特点：
  - 首次调用服务类工具时，若协调服务未运行，自动 detachment 拉起 `python -m superagent serve`
    （不需要用户手动先启动服务；`SUPERAGENT_AUTO_START=0` 可关闭）。
  - 提供 promote_superagent 工具：把当前会话绑定升级为 superagent。

启动方式（加入 CodeBuddy / Claude 等 MCP 配置）：
    python -m superagent.mcp_server
环境变量：
    SUPERAGENT_URL        服务地址，默认 http://127.0.0.1:8765
    SUPERAGENT_ID         默认 superagent id（单 superagent 时可留空）
    SUPERAGENT_AUTO_START 是否自动拉起服务，默认 1
    SUPERAGENT_CWD        自动拉起服务时的默认工作目录（建议设为项目根目录）
    SUPERAGENT_ACP_CLI    自动拉起服务的 ACP CLI（buddycn=IDE / codebuddy=独立 CLI）
"""
import json
import os
import time
import urllib.error
import urllib.request
from urllib.parse import quote, urlencode

from mcp.server.fastmcp import FastMCP

from .autostart import ensure_service

BASE_URL = os.environ.get("SUPERAGENT_URL", "http://127.0.0.1:8765").rstrip("/")
DEFAULT_SUPER_ID = os.environ.get("SUPERAGENT_ID", "").strip()

_READY_LOCK = None
_READY_URL = ""
_READY_AT = 0.0
_READY_TTL = 15.0

mcp = FastMCP(
    "superagent",
    instructions=(
        "Superagent 协调工具：管理后台 worker 会话（spawn/continue/stop/adopt/list/get）、"
        "查看最近会话及内容（list_recent_sessions/get_session_detail）、"
        "读取事件与审批挂起。收到 [Superagent event digest] 时据此决定继续/停止/忽略。"
        "可在任意会话调用 promote_superagent（或运行 promote_self.py）把当前会话升级为 superagent。"
    ),
)


def _raw_http(method: str, path: str, payload: dict | None = None,
              timeout: float = 60.0) -> tuple[bool, dict]:
    """返回 (connected, data)。connected=False 表示连接级失败（可尝试自动拉起服务重试）。"""
    url = BASE_URL + path
    data = None
    headers = {}
    if method != "GET":
        data = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return True, json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body)
            if isinstance(parsed, dict):
                parsed.setdefault("ok", False)
                return True, parsed
            return True, {"ok": False, "error": str(parsed)[:300]}
        except Exception:
            return True, {"ok": False, "error": f"HTTP {e.code}: {body[:300]}"}
    except Exception as e:
        return False, {"ok": False, "error": str(e)}


def _ensure_service(force: bool = False) -> dict:
    global _READY_URL, _READY_AT
    now = time.time()
    if not force and _READY_URL == BASE_URL and _READY_AT and (now - _READY_AT) < _READY_TTL:
        return {"ok": True}
    res = ensure_service(BASE_URL)
    if res.get("ok"):
        _READY_URL = BASE_URL
        _READY_AT = time.time()
    return res


def _request(method: str, path: str, payload: dict | None = None,
             timeout: float = 60.0) -> dict:
    ens = _ensure_service()
    if not ens.get("ok"):
        # 允许测试场景/显式关闭自动启动时直接尝试一次 HTTP（服务可能刚好被拉起）
        if os.environ.get("SUPERAGENT_AUTO_START", "1").strip().lower() in ("0", "false", "no", "off"):
            connected, data = _raw_http(method, path, payload, timeout)
            if connected:
                return data
            return {"ok": False, "error": data.get("error", "service unreachable")}
        return {"ok": False, "error": ens.get("error", "superagent service unavailable"),
                "detail": ens}
    connected, data = _raw_http(method, path, payload, timeout)
    if connected:
        return data
    # 可能服务刚退出：强制重新拉起并重试一次
    ens = _ensure_service(force=True)
    if ens.get("ok"):
        connected, data = _raw_http(method, path, payload, timeout)
        if connected:
            return data
    return {"ok": False, "error": data.get("error", "cannot reach superagent service"),
            "detail": ens}


def _sid(super_id: str) -> str:
    return (super_id or DEFAULT_SUPER_ID).strip()


@mcp.tool()
def list_workers(super_id: str = "") -> str:
    """列出所有受管 worker 会话（id/状态/结果摘要/会话 id/待审批数）。"""
    sid = _sid(super_id)
    path = f"/api/workers?super_id={sid}" if sid else "/api/workers"
    return json.dumps(_request("GET", path), ensure_ascii=False)


@mcp.tool()
def get_worker(worker_id: str) -> str:
    """获取单个 worker 的完整状态与结果（含待审批交互）。"""
    return json.dumps(_request("GET", f"/api/workers/{worker_id}"), ensure_ascii=False)


@mcp.tool()
def spawn_worker(task: str, title: str = "", cwd: str = "", model: str = "",
                 super_id: str = "") -> str:
    """派发一个新的后台 worker 会话执行任务。"""
    payload = {"super_id": _sid(super_id) or None, "task": task,
               "title": title, "cwd": cwd, "model": model}
    return json.dumps(_request("POST", "/api/workers", payload, timeout=120), ensure_ascii=False)


@mcp.tool()
def continue_worker(worker_id: str, prompt: str) -> str:
    """让已有 worker 会话继续一轮（追问/补充要求）。"""
    return json.dumps(_request("POST", f"/api/workers/{worker_id}/continue",
                               {"prompt": prompt}, timeout=120), ensure_ascii=False)


@mcp.tool()
def stop_worker(worker_id: str) -> str:
    """停止正在运行或挂起的 worker 会话。"""
    return json.dumps(_request("POST", f"/api/workers/{worker_id}/stop", {}, timeout=60),
                      ensure_ascii=False)


@mcp.tool()
def list_recent_sessions(limit: int = 20, cwd: str = "", all_workspaces: bool = False) -> str:
    """列出最近的对话会话（标题/状态/最后活动时间/首条用户诉求/最近回复摘要/是否已被托管）。

    默认只列当前工作区；用于挑选要用 adopt_session 接管的目标会话。
    """
    params = {"limit": int(limit), "all_workspaces": "1" if all_workspaces else "0"}
    if cwd:
        params["cwd"] = cwd
    path = "/api/sessions/recent?" + urlencode(params)
    return json.dumps(_request("GET", path), ensure_ascii=False)


@mcp.tool()
def get_session_detail(conversation_id: str) -> str:
    """查看单个会话在做什么：标题、状态、首条用户诉求、最近用户消息与最近 assistant 回复。"""
    return json.dumps(
        _request("GET", f"/api/sessions/{quote(conversation_id, safe='')}"),
        ensure_ascii=False)


@mcp.tool()
def unbind_worker(worker_id: str) -> str:
    """解绑一个 worker：停止进行中的回合并移除受管关系/事件（会话本身保留在 IDE）。"""
    return json.dumps(_request("POST", f"/api/workers/{worker_id}/unbind", {}, timeout=60),
                      ensure_ascii=False)


@mcp.tool()
def unbind_superagent(super_id: str = "") -> str:
    """解绑 superagent（传 super_id 或 conversation_id），并释放其管理的所有 workers。"""
    sid = _sid(super_id)
    if not sid:
        data = _request("GET", "/api/superagents")
        supers = data.get("superagents") or []
        if len(supers) == 1:
            sid = str(supers[0].get("super_id") or "")
    if not sid:
        return json.dumps({"ok": False, "error": "super_id is required"}, ensure_ascii=False)
    return json.dumps(_request("POST", f"/api/superagents/{sid}/unbind", {}, timeout=120),
                      ensure_ascii=False)


@mcp.tool()
def adopt_session(conversation_id: str, title: str = "", cwd: str = "",
                  super_id: str = "") -> str:
    """接管一个已存在的会话（conversation_id），后续由 hook 事件感知其完成。"""
    payload = {"super_id": _sid(super_id) or None, "conversation_id": conversation_id,
               "title": title, "cwd": cwd}
    return json.dumps(_request("POST", "/api/sessions/adopt", payload), ensure_ascii=False)


@mcp.tool()
def resolve_interaction(worker_id: str, request_id: str, decision: str = "allow",
                        option_id: str = "") -> str:
    """决策 worker 挂起的审批请求（decision: allow | deny | cancel，或传 option_id）。"""
    payload = {"decision": decision, "option_id": option_id}
    return json.dumps(_request(
        "POST", f"/api/workers/{worker_id}/interactions/{request_id}", payload),
        ensure_ascii=False)


@mcp.tool()
def list_events(super_id: str = "", include_delivered: bool = True, limit: int = 100) -> str:
    """查看事件收件箱（worker 完成/失败/待审批等）。"""
    sid = _sid(super_id)
    inc = "1" if include_delivered else "0"
    path = f"/api/events?include_delivered={inc}&limit={int(limit)}"
    if sid:
        path += f"&super_id={sid}"
    return json.dumps(_request("GET", path), ensure_ascii=False)


@mcp.tool()
def ack_events(up_to_seq: int, super_id: str = "") -> str:
    """确认（标记已读）某序号及之前的事件。"""
    sid = _sid(super_id)
    return json.dumps(_request("POST", "/api/events/ack",
                               {"super_id": sid, "up_to_seq": int(up_to_seq)}),
                      ensure_ascii=False)


@mcp.tool()
def promote_superagent(conversation_id: str = "", name: str = "") -> str:
    """把当前会话升级（绑定）为 superagent，返回职责说明 instructions。

    conversation_id 可留空：会优先从环境变量 CODEBUDDY_SESSION_ID / CLAUDE_SESSION_ID 读取，
    否则通过 IDE 会话列表取当前活跃会话。推荐在会话里运行 promote_self.py 以获得精确会话 ID。
    """
    cid = (conversation_id or "").strip()
    if not cid:
        for key in ("CODEBUDDY_SESSION_ID", "CLAUDE_SESSION_ID", "CODEBUDDY_CONVERSATION_ID"):
            val = (os.environ.get(key) or "").strip()
            if val:
                cid = val
                break
    if not cid:
        try:
            from .bridge import active_conversation
            cwd = (os.environ.get("SUPERAGENT_CWD") or os.environ.get("CODEBUDDY_PROJECT_DIR")
                   or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd())
            cid = active_conversation(cwd) or ""
        except Exception:
            cid = ""
    if not cid:
        return json.dumps({
            "ok": False,
            "error": "无法确定当前会话 ID；请在会话 Bash 中运行 promote_self.py，"
                     "或显式传 conversation_id",
        }, ensure_ascii=False)
    cwd = (os.environ.get("SUPERAGENT_CWD") or os.environ.get("CODEBUDDY_PROJECT_DIR")
           or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd())
    payload = {"conversation_id": cid, "name": name or "", "cwd": cwd}
    return json.dumps(_request("POST", "/api/superagents/promote", payload, timeout=120),
                      ensure_ascii=False)


@mcp.tool()
def noop(reason: str = "") -> str:
    """声明本次事件无需动作（显式结束本次决策）。"""
    return json.dumps({"ok": True, "noop": True, "reason": reason}, ensure_ascii=False)


def run() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    run()
