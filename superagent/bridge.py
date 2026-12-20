"""只读探测 CodeBuddy IDE 窗口的命名管道：解析已注册的工作区 cwd。

buddycn ACP 需要传入 IDE 已注册的工作区路径（盘符大小写/分隔符可能不同），
由 `registered_cwd` 从 IDE ACP 注册端点中匹配等价 cwd。
"""
import glob
import json
import os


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


def registered_cwd(cwd: str) -> str:
    """返回与 cwd 等价的存活 IDE ACP 端点的 cwd 原文；没有匹配端点返回空串。"""
    if not cwd:
        return ""
    for ep in _registry_endpoints(cwd):
        value = ep.get("cwd")
        if isinstance(value, str) and value:
            return value
    return ""
