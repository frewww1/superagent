"""只读探测 CodeBuddy IDE 窗口的命名管道：列出会话 / 取当前活跃会话。

用于 MCP 工具在拿不到对话身份时（MCP 进程环境与对话无绑定）推断当前 IDE 标签页。
会话内 Bash 工具可通过 CODEBUDDY_SESSION_ID 精确取自身会话，优先用那个。
"""
import glob
import json
import os
import queue
import threading
import time


def _alive(pid: int) -> bool:
    try:
        pid = int(pid)
    except Exception:
        return False
    if pid <= 0:
        return False
    if os.name != "nt":
        try:
            os.kill(pid, 0)
            return True
        except PermissionError:
            return True
        except Exception:
            return False
    # Windows：不能用 os.kill(pid, 0)（对跨权限进程会抛 WinError 87）；
    # 用 OpenProcess + GetExitCodeProcess 查询存活。
    try:
        import ctypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            # 无权限查询时保守判活，由后续管道连接失败兜底
            return ctypes.get_last_error() == 5
        try:
            code = ctypes.c_ulong()
            ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
            return bool(ok) and code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    except Exception:
        return True


def _registry_endpoints(cwd: str | None = None) -> list[dict]:
    base = os.path.expanduser("~/.codebuddy/ide-acp")
    entries = []
    for path in glob.glob(os.path.join(base, "*.json")):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            continue
        if not isinstance(data, dict):
            continue
        if not isinstance(data.get("socket"), str) or not isinstance(data.get("token"), str):
            continue
        pid = data.get("pid")
        if isinstance(pid, int) and not _alive(pid):
            continue
        if cwd:
            try:
                if os.path.normcase(os.path.abspath(data.get("cwd") or "")) != \
                        os.path.normcase(os.path.abspath(cwd)):
                    continue
            except Exception:
                continue
        data["_file"] = path
        entries.append(data)
    entries.sort(key=lambda d: d.get("updatedAt") or 0, reverse=True)
    return entries


def _pipe_conversations(endpoint: dict, pid: int | None = None,
                        limit: int = 50, timeout: float = 2.5) -> dict:
    f = open(endpoint["socket"], "r+b", buffering=0)
    q: queue.Queue = queue.Queue()

    def reader():
        buf = b""
        try:
            while True:
                chunk = f.read(65536)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        q.put(json.loads(line.decode("utf-8", errors="replace")))
                    except Exception:
                        continue
        except Exception:
            pass
        q.put(None)

    threading.Thread(target=reader, daemon=True, name="bridge-reader").start()

    def send(obj: dict) -> None:
        f.write((json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))

    def wait_response(req_id: int, wait: float) -> dict:
        deadline = time.time() + wait
        while True:
            remain = deadline - time.time()
            if remain <= 0:
                raise TimeoutError("bridge timeout")
            item = q.get(timeout=remain)
            if item is None:
                raise RuntimeError("bridge closed")
            if isinstance(item, dict) and item.get("id") == req_id:
                if "error" in item:
                    err = item.get("error") or {}
                    raise RuntimeError(str(err.get("message") if isinstance(err, dict) else err))
                return item.get("result") if isinstance(item.get("result"), dict) else {}

    try:
        send({"jsonrpc": "2.0", "id": 1, "method": "bridge/initialize",
              "params": {"token": endpoint["token"], "protocolVersion": 1,
                         "client": {"name": "superagent-promote", "version": "0.1"}}})
        wait_response(1, timeout)
        send({"jsonrpc": "2.0", "id": 2, "method": "conversation/list",
              "params": {"limit": limit}})
        res = wait_response(2, timeout)
        return res
    finally:
        try:
            f.close()
        except Exception:
            pass


def list_conversations(cwd: str | None = None, limit: int = 50) -> dict:
    """返回 {"activeConversationId": str, "conversations": [...], "cwd": ...}。"""
    entries = _registry_endpoints(cwd)
    last_error = ""
    for ep in entries[:5]:
        try:
            data = _pipe_conversations(ep, limit=limit)
            convs = [c for c in (data.get("conversations") or [])
                     if isinstance(c, dict) and isinstance(c.get("conversationId"), str)]
            active = data.get("activeConversationId")
            if not isinstance(active, str):
                active = ""
            if not active and convs:
                convs_sorted = sorted(convs, key=lambda c: c.get("updatedAt") or 0, reverse=True)
                active = convs_sorted[0]["conversationId"]
            return {"conversations": convs, "activeConversationId": active,
                    "cwd": ep.get("cwd") or ""}
        except Exception as e:
            last_error = str(e)
            continue
    if last_error:
        raise RuntimeError(f"cannot connect to IDE bridge: {last_error}")
    raise RuntimeError("no live CodeBuddy IDE window found for this workspace")


def active_conversation(cwd: str | None = None) -> str:
    data = list_conversations(cwd)
    return str(data.get("activeConversationId") or "")


def registered_cwd(cwd: str) -> str:
    """返回与 cwd 等价的存活 IDE ACP 端点的 cwd 原文；没有匹配端点返回空串。"""
    if not cwd:
        return ""
    for ep in _registry_endpoints(cwd):
        value = ep.get("cwd")
        if isinstance(value, str) and value:
            return value
    return ""
