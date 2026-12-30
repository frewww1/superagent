"""非 ACP 的受信任进程与 HTTP 适配器。正文始终走标准输入或 POST。"""
import http.client
import json
import os
import subprocess
import tempfile
from urllib.parse import urlsplit


class _Connection:
    def __init__(self, connection):
        self.connection = connection

    def close(self, timeout=None):
        if isinstance(self.connection, subprocess.Popen):
            if self.connection.poll() is None:
                self.connection.kill()
        else:
            self.connection.close()


def _post(spec, data, turn, submit, timeout):
    url = urlsplit(spec["url"])
    constructor = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    connection = constructor(url.hostname, url.port, timeout=timeout)
    turn.attach(_Connection(connection))
    try:
        headers = {"Content-Type": "application/json"}
        if spec.get("token_env"):
            headers["Authorization"] = "Bearer " + os.environ[spec["token_env"]]
        connection.connect()
        submit()
        path = (url.path or "/") + ("?" + url.query if url.query else "")
        connection.request("POST", path, data, headers)
        response = connection.getresponse()
        if not 200 <= response.status < 300:
            raise ValueError("unverified HTTP delivery")
        return response.read(1024 * 1024 + 1)
    finally:
        connection.close()


def run_bridge(spec, ep, message, prompt, turn, submit, bind_session, timeout, port, *, full_access=False):
    kind = spec["transport"]
    envelope = dict(agent_id=ep["agent_id"], message_id=message["message_id"], kind=message["kind"],
                    profile=ep.get("profile"), session_id=ep["session_id"], cwd=ep["cwd"], prompt=prompt)
    if message["kind"] == "task":
        envelope["full_access"] = full_access
    data = (prompt if kind == "cli" else json.dumps(envelope, ensure_ascii=False)).encode("utf-8") + b"\n"
    if kind == "http":
        raw = _post(spec, data, turn, submit, timeout)
    else:
        env = {**os.environ, **spec.get("env", {}), "SUPERAGENT_AGENT_ID": ep["agent_id"],
               "SUPERAGENT_MESSAGE_ID": message["message_id"], "SUPERAGENT_PROFILE": ep.get("profile") or "",
               "SUPERAGENT_SESSION_ID": ep["session_id"] or ""}
        env["SUPERAGENT_RELAY_FULL_ACCESS"] = "1" if full_access else "0"
        if port:
            env["SUPERAGENT_URL"] = f"http://127.0.0.1:{port}"
        with tempfile.TemporaryFile() as output, subprocess.Popen(
                spec["argv"], env=env, cwd=ep["cwd"], stdin=subprocess.PIPE,
                stdout=output, stderr=subprocess.DEVNULL,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as child:
            turn.attach(_Connection(child))
            try:
                submit()
                child.communicate(data, timeout=timeout)
                output.seek(0)
                raw = output.read(1024 * 1024 + 1)
            except BaseException:
                child.kill()
                raise
            if child.returncode:
                return f"Agent exited with code {child.returncode}", True
    if len(raw) > 1024 * 1024:
        raise ValueError("oversized response")
    if kind == "cli":
        return raw.decode("utf-8").strip()[:64000], False
    reply = json.loads(raw)
    if (not isinstance(reply, dict) or not isinstance(reply.get("result"), str)
            or not isinstance(reply.get("failed", False), bool)):
        raise ValueError("invalid bridge response")
    if reply.get("session_id"):
        bind_session(reply["session_id"])
    return reply["result"][:64000], reply.get("failed", False)
