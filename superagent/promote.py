"""会话内升级脚本逻辑：把当前会话绑定为 superagent（一键升级）。

优先从会话 Bash 环境变量读取 CODEBUDDY_SESSION_ID / CLAUDE_SESSION_ID（精确）；
读不到时尝试通过 IDE 命名管道取当前活跃会话。
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request

from .autostart import default_base_url, ensure_service, health


def _post(base: str, path: str, payload: dict, timeout: float = 120.0) -> dict:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(base.rstrip("/") + path, data=data,
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        try:
            return json.loads(body)
        except Exception:
            return {"ok": False, "error": f"HTTP {e.code}: {body[:300]}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def resolve_conversation_id(args_cid: str = "", cwd: str | None = None) -> str:
    if args_cid and args_cid.strip():
        return args_cid.strip()
    for key in ("CODEBUDDY_SESSION_ID", "CLAUDE_SESSION_ID", "CODEBUDDY_CONVERSATION_ID"):
        val = (os.environ.get(key) or "").strip()
        if val:
            return val
    try:
        from .bridge import active_conversation
        return active_conversation(cwd) or ""
    except Exception:
        return ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Promote the current conversation to a Superagent")
    parser.add_argument("--conversation-id", default="", help="对话/会话 id（默认从会话环境变量读取）")
    parser.add_argument("--name", default="", help="superagent 名称（可选）")
    parser.add_argument("--cwd", default="", help="项目工作目录（默认取会话环境/当前目录）")
    parser.add_argument("--url", default="", help="服务地址（默认 SUPERAGENT_URL 或 127.0.0.1:8765）")
    parser.add_argument("--json", action="store_true", help="输出 JSON")
    args = parser.parse_args(argv)

    cwd = (args.cwd or os.environ.get("CODEBUDDY_PROJECT_DIR")
           or os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd())
    cwd = os.path.abspath(cwd)
    conv = resolve_conversation_id(args.conversation_id, cwd)
    if not conv:
        msg = ("[Superagent] 无法确定当前会话 id：环境变量里没有 CODEBUDDY_SESSION_ID，"
               "也无法从 IDE 会话列表读取。请显式传 --conversation-id。")
        if args.json:
            print(json.dumps({"ok": False, "error": msg}, ensure_ascii=False))
        else:
            print(msg, file=sys.stderr)
        return 1

    base = (args.url or default_base_url()).rstrip("/")
    os.environ.setdefault("SUPERAGENT_CWD", cwd)
    ens = ensure_service(base)
    if not ens.get("ok"):
        res = {"ok": False, "error": ens.get("error") or "service unavailable",
               "detail": ens}
        if args.json:
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"[Superagent] 启动/连接服务失败: {res['error']}", file=sys.stderr)
            if ens.get("log_tail"):
                print(ens["log_tail"], file=sys.stderr)
        return 1

    res = _post(base, "/api/superagents/promote", {
        "conversation_id": conv, "name": args.name or "", "cwd": cwd,
    })
    if args.json:
        print(json.dumps(res, ensure_ascii=False))
        return 0 if res.get("ok") else 1
    if not res.get("ok"):
        print(f"[Superagent] 升级失败: {res.get('error')}", file=sys.stderr)
        return 1
    sup = res.get("superagent") or {}
    print(f"[Superagent] 已升级当前会话为 Superagent：super_id={sup.get('super_id')} "
          f"conversation_id={sup.get('conversation_id')}"
          + ("（已绑定过，复用现有 superagent）" if res.get("already") else ""))
    print("")
    print(res.get("instructions") or "")
    return 0


if __name__ == "__main__":
    sys.exit(main())
