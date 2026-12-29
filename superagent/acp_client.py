"""Minimal ACP (Agent Client Protocol) stdio JSON-RPC client.

只依赖标准库：按行收发 JSON-RPC 2.0 帧，同时处理请求/响应、通知、反向请求。
"""
import json
import logging
import os
import queue
import subprocess
import threading
from typing import Any, Callable, Optional

logger = logging.getLogger("superagent")


class AcpError(Exception):
    def __init__(self, message: str, code: Any = None, data: Any = None):
        super().__init__(message)
        self.code = code
        self.data = data


class AcpClient:
    def __init__(self, argv: list[str], cwd: str, env: dict | None = None,
                 on_notification: Optional[Callable[[str, dict], None]] = None,
                 on_request: Optional[Callable[[str, dict], Any]] = None,
                 name: str = "acp", on_disconnect: Optional[Callable[[], None]] = None):
        self.name = name
        popen_kwargs = {
            "stdin": subprocess.PIPE, "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE, "cwd": cwd, "env": env, "bufsize": 1,
            "text": True, "encoding": "utf-8", "errors": "replace",
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= getattr(subprocess, "STARTF_USESHOWWINDOW", 0)
            startupinfo.wShowWindow = getattr(subprocess, "SW_HIDE", 0)
            popen_kwargs["startupinfo"] = startupinfo
        self._proc = subprocess.Popen(argv, **popen_kwargs)
        self.pid = self._proc.pid
        self._write_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending: dict[int, tuple[threading.Event, dict]] = {}
        self._next_id = 1
        self._closed = False
        self._on_notification = on_notification
        self._on_request = on_request
        self._on_disconnect = on_disconnect
        self._stderr_tail: queue.deque = queue.deque(maxlen=80)
        self._reader = threading.Thread(
            target=self._read_stdout, daemon=True, name=f"acp-reader-{self.pid}")
        self._err_reader = threading.Thread(
            target=self._drain_stderr, daemon=True, name=f"acp-stderr-{self.pid}")
        self._reader.start()
        self._err_reader.start()

    def _send(self, obj: dict) -> None:
        line = json.dumps(obj, ensure_ascii=False) + "\n"
        with self._write_lock:
            if self._closed or not self._proc.stdin:
                raise AcpError("ACP process is closed")
            try:
                self._proc.stdin.write(line)
                self._proc.stdin.flush()
            except Exception as e:
                self._closed = True
                raise AcpError(f"ACP write failed: {e}") from e

    def notify(self, method: str, params: dict | None = None) -> None:
        self._send({"jsonrpc": "2.0", "method": method, "params": params or {}})

    def request(self, method: str, params: dict | None = None,
                timeout: Optional[float] = 60.0) -> Any:
        with self._pending_lock:
            req_id = self._next_id
            self._next_id += 1
            ev = threading.Event()
            box: dict = {}
            self._pending[req_id] = (ev, box)
        try:
            self._send({"jsonrpc": "2.0", "id": req_id,
                        "method": method, "params": params or {}})
            if timeout is None or timeout <= 0:
                answered = ev.wait()
            else:
                answered = ev.wait(timeout)
            if not answered:
                raise AcpError(f"ACP request '{method}' timed out after {timeout}s")
            if "error" in box:
                err = box["error"] or {}
                if isinstance(err, dict):
                    raise AcpError(str(err.get("message") or f"{method} failed"),
                                   code=err.get("code"), data=err.get("data"))
                raise AcpError(str(err))
            return box.get("result")
        finally:
            with self._pending_lock:
                self._pending.pop(req_id, None)

    def _read_stdout(self) -> None:
        try:
            for line in self._proc.stdout:
                line = (line or "").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    logger.debug("[%s] ignore non-json line: %s", self.name, line[:200])
                    continue
                if not isinstance(msg, dict):
                    continue
                self._dispatch(msg)
        except Exception as e:
            logger.debug("[%s] stdout reader ended: %s", self.name, e)
        finally:
            self._fail_pending("ACP connection closed")
            self._closed = True
            if self._on_disconnect is not None:
                self._on_disconnect()

    def _dispatch(self, msg: dict) -> None:
        has_id = msg.get("id") is not None
        if has_id and ("result" in msg or "error" in msg):
            with self._pending_lock:
                entry = self._pending.pop(msg["id"], None)
            if entry is not None:
                ev, box = entry
                if "error" in msg:
                    box["error"] = msg["error"]
                else:
                    box["result"] = msg.get("result")
                ev.set()
            return
        method = msg.get("method")
        if not isinstance(method, str) or not method:
            return
        params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
        if has_id:
            threading.Thread(
                target=self._handle_reverse_request,
                args=(msg["id"], method, params), daemon=True,
                name=f"acp-req-{self.pid}").start()
            return
        cb = self._on_notification
        if cb is not None:
            try:
                cb(method, params)
            except Exception as e:
                logger.warning("[%s] notification handler error (%s): %s",
                               self.name, method, e)

    def _handle_reverse_request(self, req_id: Any, method: str, params: dict) -> None:
        try:
            handler = self._on_request
            result = handler(method, params) if handler is not None else {}
            if result is None:
                result = {}
            self._send({"jsonrpc": "2.0", "id": req_id, "result": result})
        except Exception as e:
            logger.warning("[%s] reverse request '%s' failed: %s", self.name, method, e)
            try:
                self._send({"jsonrpc": "2.0", "id": req_id,
                            "error": {"code": -32603, "message": str(e)}})
            except Exception:
                pass

    def _drain_stderr(self) -> None:
        try:
            for line in self._proc.stderr:
                line = (line or "").rstrip()
                if line:
                    self._stderr_tail.append(line)
        except Exception:
            pass

    def _fail_pending(self, message: str) -> None:
        with self._pending_lock:
            entries = list(self._pending.values())
            self._pending.clear()
        for ev, box in entries:
            box.setdefault("error", {"code": -32000, "message": message})
            ev.set()

    @property
    def last_stderr(self) -> str:
        return "\n".join(list(self._stderr_tail)[-10:])

    def poll(self) -> Optional[int]:
        return self._proc.poll()

    def close(self, timeout: float = 3.0) -> None:
        self._closed = True
        try:
            if self._proc.stdin and not self._proc.stdin.closed:
                self._proc.stdin.close()
        except Exception:
            pass
        try:
            self._proc.wait(timeout=timeout)
        except Exception:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=2)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
        self._fail_pending("ACP process closed")
