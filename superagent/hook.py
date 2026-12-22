"""CodeBuddy/Claude Stop/SessionEnd/Notification hook 转发脚本。

从 stdin 读取 hook JSON，POST 给 superagent 协调服务；任何失败静默退出 0，
绝不阻塞或影响 worker 会话本身。
"""
import json
import os
import sys
import urllib.request

DEFAULT_URL = os.environ.get("SUPERAGENT_URL", "http://127.0.0.1:8765").rstrip("/")


def main() -> None:
    try:
        raw = sys.stdin.read()
    except Exception:
        raw = ""
    try:
        data = json.loads(raw) if raw.strip() else {}
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    conv = (data.get("conversation_id") or data.get("session_id")
            or data.get("sessionId") or data.get("conversationId") or "")
    event = (data.get("event") or data.get("hook_event_name")
             or data.get("hookEventName") or "event")
    payload = {"conversation_id": conv, "event": event}
    for key in ("result", "message", "last_message", "text", "error",
                "transcript_path", "transcriptPath", "cwd", "title"):
        if key in data and data[key] is not None:
            payload[key] = data[key]
    notification_type = data.get("notification_type") or data.get("notificationType")
    if notification_type is not None:
        payload["notification_type"] = notification_type
    base = DEFAULT_URL
    if len(sys.argv) > 1 and sys.argv[1].startswith("--url="):
        base = sys.argv[1].split("=", 1)[1].rstrip("/")
    try:
        req = urllib.request.Request(
            base + "/api/hooks/event",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=2).read()
    except Exception:
        pass
    sys.exit(0)


if __name__ == "__main__":
    main()
