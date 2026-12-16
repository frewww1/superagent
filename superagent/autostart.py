"""按需自动拉起 superagent 协调服务（detached 后台进程）。

供 MCP server / promote 脚本 / CLI 使用：健康检查失败时自动 `python -m superagent serve`
以脱离父进程的方式启动，然后等待 /health 就绪。已运行则直接复用。
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
from urllib.parse import urlparse

_LOCK = threading.Lock()


def default_base_url() -> str:
    return (os.environ.get("SUPERAGENT_URL") or "http://127.0.0.1:8765").rstrip("/")


def health(url: str, timeout: float = 0.6) -> dict | None:
    try:
        with urllib.request.urlopen(url.rstrip("/") + "/health", timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
            if isinstance(data, dict) and data.get("ok"):
                return data
    except Exception:
        pass
    return None


def auto_start_enabled() -> bool:
    raw = os.environ.get("SUPERAGENT_AUTO_START", "1").strip().lower()
    return raw not in ("0", "false", "no", "off")


def ensure_service(base_url: str | None = None, timeout: float = 20.0,
                   auto_start: bool | None = None) -> dict:
    """确保服务在 base_url 可用；必要时拉起后台服务。返回 {"ok", "started", ...}。"""
    url = (base_url or default_base_url()).rstrip("/")
    h = health(url)
    if h:
        return {"ok": True, "started": False, "url": url, "health": h}
    enabled = auto_start_enabled() if auto_start is None else bool(auto_start)
    if not enabled:
        return {"ok": False, "error": "superagent service is not running and auto-start is disabled",
                "url": url}

    with _LOCK:
        h = health(url)
        if h:
            return {"ok": True, "started": False, "url": url, "health": h}

        parsed = urlparse(url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or 8765
        cwd = os.environ.get("SUPERAGENT_CWD") or os.getcwd()
        cwd = os.path.abspath(cwd)
        data_dir = os.environ.get("SUPERAGENT_DATA_DIR") or os.path.join(cwd, "superagent_data")
        data_dir = os.path.abspath(data_dir)
        try:
            os.makedirs(data_dir, exist_ok=True)
        except Exception as e:
            return {"ok": False, "error": f"cannot create data dir {data_dir}: {e}", "url": url}
        log_path = os.path.join(data_dir, "service.log")

        env = os.environ.copy()
        pkg_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        paths = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p]
        if pkg_root not in paths:
            paths.insert(0, pkg_root)
        env["PYTHONPATH"] = os.pathsep.join(paths)
        env["SUPERAGENT_DATA_DIR"] = data_dir
        env["SUPERAGENT_CWD"] = cwd
        env["SUPERAGENT_HOST"] = host
        env["SUPERAGENT_PORT"] = str(port)

        cmd = [sys.executable, "-m", "superagent", "serve",
               "--host", host, "--port", str(port),
               "--cwd", cwd, "--data-dir", data_dir]
        try:
            logf = open(log_path, "ab")
            kwargs = {
                "cwd": cwd, "env": env, "stdin": subprocess.DEVNULL,
                "stdout": logf, "stderr": subprocess.STDOUT, "close_fds": True,
            }
            if os.name == "nt":
                kwargs["creationflags"] = (
                    getattr(subprocess, "DETACHED_PROCESS", 0)
                    | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
            else:
                kwargs["start_new_session"] = True
            proc = subprocess.Popen(cmd, **kwargs)
            try:
                logf.close()
            except Exception:
                pass
        except Exception as e:
            return {"ok": False, "error": f"failed to launch superagent service: {e}",
                    "url": url, "log": log_path}

        deadline = time.time() + max(1.0, timeout)
        while time.time() < deadline:
            h = health(url, timeout=0.5)
            if h:
                return {"ok": True, "started": True, "url": url, "pid": proc.pid,
                        "health": h, "log": log_path}
            if proc.poll() is not None:
                # 可能是并发启动时另一个实例抢到了端口：再探一次健康
                h = health(url, timeout=0.5)
                if h:
                    return {"ok": True, "started": False, "url": url,
                            "health": h, "log": log_path}
                break
            time.sleep(0.2)

        tail = ""
        try:
            with open(log_path, "r", encoding="utf-8", errors="replace") as f:
                tail = f.read()[-1500:]
        except Exception:
            pass
        return {"ok": False, "error": "superagent service did not become healthy in time",
                "url": url, "log": log_path, "log_tail": tail}
