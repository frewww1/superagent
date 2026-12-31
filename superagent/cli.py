"""superagent 命令行入口：serve（协调服务）与客户端操作命令。"""
import argparse
import json
import os
import sqlite3
import sys
import urllib.error
import urllib.request

from . import __version__
from .config import Config
from .codex_runner import caller
from .http_api import create_server
from .service import SuperagentService
from .relay_identity import agent_call


def _base_url(args) -> str:
    if getattr(args, "url", ""):
        return args.url.rstrip("/")
    return os.environ.get("SUPERAGENT_URL", "http://127.0.0.1:8765").rstrip("/")


def _call(args, method: str, path: str, payload: dict | None = None,
          timeout: float = 60.0) -> dict:
    url = _base_url(args) + path
    data = None
    headers = {}
    if method != "GET":
        data = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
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
        return {"ok": False, "error": f"cannot reach superagent service at {url}: {e}"}


def _print(obj) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str))


def _cmd_agent(args) -> int:
    payload = {k: v for k, v in vars(args).items()
               if k not in ("url", "func", "command", "action") and v is not None}
    result = agent_call(lambda op, data: _call(args, "POST", "/api/agents/" + op, data),
                        args.action, payload)
    _print(result)
    return 0 if result.get("ok") else 1


def _cmd_serve(args) -> int:
    cfg = Config.from_env(
        data_dir=args.data_dir,
        host=args.host,
        port=args.port,
        acp_cli=args.acp_cli,
        cwd=args.cwd,
        auto_wake=False if args.no_auto_wake else None,
        wake_debounce_sec=args.wake_debounce,
        approval_policy=args.approval_policy,
        approval_timeout_sec=args.approval_timeout,
        turn_timeout_sec=args.turn_timeout,
    )
    service = SuperagentService(cfg)
    server = create_server(service, cfg.host, cfg.port)
    service.start()
    host, port = server.server_address[0], server.server_address[1]
    _print({
        "ok": True, "service": "superagent", "version": __version__,
        "url": f"http://{host}:{port}", "data_dir": cfg.data_dir,
        "acp_cli": cfg.acp_cli, "cwd": cfg.cwd,
        "auto_wake": cfg.auto_wake, "approval_policy": cfg.approval_policy,
    })
    sys.stdout.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        try:
            server.server_close()
        except Exception:
            pass
        service.close()
    return 0


def _cmd_create_super(args) -> int:
    payload = {
        "name": args.name, "cwd": args.cwd, "acp_cli": args.acp_cli,
        "router_agent": args.router_agent,
        "auto_wake": False if args.no_auto_wake else None,
    }
    res = _call(args, "POST", "/api/superagents", payload, timeout=None)
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_dashboard(args) -> int:
    res = _call(args, "GET", "/api/dashboard?summary=1")
    if res.get("ok"):
        res["views"] = {k: _base_url(args) + "/ui/" + k for k in ("superagent", "relay")}
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_state(args) -> int:
    res = _call(args, "GET", "/api/state")
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_spawn(args) -> int:
    payload = {"super_id": args.super_id, "task": args.task, "title": args.title,
               "cwd": args.cwd, "model": args.model, "acp_cli": args.acp_cli,
               "worker_agent": args.worker_agent, "ticket_id": args.ticket_id or None, "kind": args.kind,
               "summary": args.summary}
    res = _call(args, "POST", "/api/workers", payload, timeout=120)
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_continue(args) -> int:
    res = _call(args, "POST", f"/api/workers/{args.worker_id}/continue",
                {"prompt": args.prompt}, timeout=120)
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_stop(args) -> int:
    res = _call(args, "POST", f"/api/workers/{args.worker_id}/stop", {})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_unbind_worker(args) -> int:
    res = _call(args, "POST", f"/api/workers/{args.worker_id}/unbind", {})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_unbind_super(args) -> int:
    res = _call(args, "POST", f"/api/superagents/{args.super_id}/unbind", {})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_adopt(args) -> int:
    res = _call(args, "POST", "/api/sessions/adopt", {
        "super_id": args.super_id, "conversation_id": args.conversation_id,
        "title": args.title, "cwd": args.cwd})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_recent(args) -> int:
    from urllib.parse import urlencode
    params = {"limit": int(args.limit), "all_workspaces": "1" if args.all_workspaces else "0"}
    if args.cwd:
        params["cwd"] = args.cwd
    res = _call(args, "GET", "/api/sessions/recent?" + urlencode(params))
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_session(args) -> int:
    from urllib.parse import quote
    res = _call(args, "GET", f"/api/sessions/{quote(args.conversation_id, safe='')}")
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_workers(args) -> int:
    path = "/api/workers" + (f"?super_id={args.super_id}" if args.super_id else "")
    res = _call(args, "GET", path)
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_worker(args) -> int:
    res = _call(args, "GET", f"/api/workers/{args.worker_id}")
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_events(args) -> int:
    path = f"/api/events?include_delivered={'0' if args.undelivered else '1'}&limit={args.limit}"
    if args.super_id:
        path += f"&super_id={args.super_id}"
    res = _call(args, "GET", path)
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_ack(args) -> int:
    res = _call(args, "POST", "/api/events/ack",
                {"super_id": args.super_id, "up_to_seq": args.up_to_seq})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_resolve(args) -> int:
    res = _call(args, "POST",
                f"/api/workers/{args.worker_id}/interactions/{args.request_id}",
                {"decision": args.decision, "option_id": args.option_id})
    _print(res)
    return 0 if res.get("ok") else 1


def _cmd_mcp(args) -> int:
    from .mcp_server import run
    run()
    return 0


def _cmd_hook(args) -> int:
    from . import hook
    if args.url:
        os.environ["SUPERAGENT_URL"] = args.url.rstrip("/")
    hook.main()
    return 0


def _cmd_codex(args) -> int:
    """本机模式只打开状态库，不启动 ACP、HTTP、IM 适配器或旧工单。"""
    cfg = Config.from_env(data_dir=args.data_dir, codex_cli=args.codex)
    try:
        parent = caller(cfg, args.parent_thread)
        svc = SuperagentService(cfg)
        try:
            if args.command == "codex-run":
                task = sys.stdin.buffer.read().decode("utf-8-sig") if args.task == "-" else args.task
                row = svc.codex.launch(task, args.cwd, args.model, args.resume, parent, args.background)
            elif args.command == "codex-retry":
                row = svc.codex.deliver(parent, args.run_id)
            elif args.run_id:
                row = svc.codex.status(parent, args.run_id)
            else:
                _print({"ok": True, "runs": svc.store.codex_runs(parent)})
                return 0
        finally:
            svc.close()
    except (ValueError, OSError, sqlite3.Error) as exc:
        _print({"ok": False, "error": str(exc)})
        return 1
    ok = args.command == "codex-status" or row["delivery"] == "queued"
    if args.command == "codex-run":
        ok = row["status"] != "failed" and (ok or args.background)
    _print({"ok": ok, "run": row})
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="superagent",
                                description="Superagent coordinator (headless) + MCP tools")
    p.add_argument("--version", action="version", version=f"superagent {__version__}")
    sub = p.add_subparsers(dest="command")

    dash = sub.add_parser("dashboard", help="双层看板汇总和本机实时入口")
    dash.add_argument("--url", default="")
    dash.set_defaults(func=_cmd_dashboard)

    board = sub.add_parser("team", help="查看团队目标、观察指标和协作提案")
    board.add_argument("--url", default="")
    board.set_defaults(func=_cmd_agent, action="team_status")

    group = sub.add_parser("agent", help="按会话派发、接收及确认任务")
    actions = group.add_subparsers(dest="action", required=True)
    for action, required, optional in (
        ("register", ("runtime", "cwd"), ("session_id", "name")),
        ("list", (), ()),
        ("discover", (), ()),
        ("team", ("op",), ("key", "note")),
        ("interactions", (), ()),
        ("progress", ("request_id", "summary"), ("message_id",)),
        ("resolve", ("interaction_id", "decision"), ("content",)),
        ("request", ("kind", "title", "request_id"), ("message_id", "schema", "operation")),
        ("schedule", ("task", "request_id"), ("at", "delay_seconds", "interval_seconds")),
        ("wakes", (), ("include_inactive",)),
        ("cancel", ("wake_id",), ()),
        ("send", ("source_id", "task", "request_id"), ("target_id", "parent_id", "cwd", "activity")),
        ("inbox", ("agent_id",), ("message_id", "after")),
        ("finish", ("agent_id", "message_id", "result"), ("failed",)),
    ):
        operation = actions.add_parser(action)
        operation.add_argument("--url", default="")
        for key in required + optional:
            flag = "--" + key.replace("_", "-")
            if action == "send" and key == "cwd":
                operation.add_argument(flag, help="目标项目的已有绝对目录，new: 默认继承来源，已有会话仅校验")
            elif key in ("content", "schema"):
                operation.add_argument(flag, type=json.loads)
            elif key in ("failed", "include_inactive"):
                operation.add_argument(flag, action="store_true")
            else:
                number = key in ("after", "delay_seconds", "interval_seconds")
                operation.add_argument(flag, required=key in required, type=int if number else str)
        operation.set_defaults(func=_cmd_agent)

    sp = sub.add_parser("serve", help="启动协调服务（HTTP API + 唤醒循环）")
    sp.add_argument("--host", default=None)
    sp.add_argument("--port", type=int, default=None)
    sp.add_argument("--data-dir", default=None)
    sp.add_argument("--cwd", default=None)
    sp.add_argument("--acp-cli", default=None, help="buddycn (IDE) / codebuddy (standalone CLI) / 自定义命令")
    sp.add_argument("--no-auto-wake", action="store_true")
    sp.add_argument("--wake-debounce", type=float, default=None)
    sp.add_argument("--approval-policy", choices=["auto", "ask"], default=None)
    sp.add_argument("--approval-timeout", type=float, default=None)
    sp.add_argument("--turn-timeout", type=float, default=None)
    sp.set_defaults(func=_cmd_serve)

    for name, help_text in (("codex-run", "用 Codex CLI 执行并回投发起线程"),
                            ("codex-status", "查看本线程的 Codex 任务与回投状态"),
                            ("codex-retry", "补投未入队的 Codex 终态，不重新执行任务")):
        c = sub.add_parser(name, help=help_text)
        c.add_argument("--data-dir", default=None, help="本机 Superagent 数据目录")
        c.add_argument("--parent-thread", default="", help="缺少 CODEX_THREAD_ID 时指定父线程 UUID")
        c.add_argument("--codex", default=None, help="Codex 可执行文件路径")
        if name == "codex-run":
            c.add_argument("task", help="任务文本，- 表示从 stdin 读取 UTF-8")
            c.add_argument("--cwd", default="", help="worker 工作目录")
            c.add_argument("--resume", default="", metavar="THREAD_UUID")
            c.add_argument("--background", action="store_true", help="后台监控，立即返回运行编号")
            c.add_argument("--model", default="gpt-6.3-astra")
        elif name == "codex-retry":
            c.add_argument("run_id")
        else:
            c.add_argument("run_id", nargs="?")
        c.set_defaults(func=_cmd_codex)

    for name, func in (("state", _cmd_state),):
        c = sub.add_parser(name, help="查看服务状态")
        c.add_argument("--url", default="")
        c.set_defaults(func=func)

    c = sub.add_parser("create-super", help="创建全新的 superagent 会话（新 ACP 会话 + 系统规则）")
    c.add_argument("--url", default="")
    c.add_argument("--name", default="main")
    c.add_argument("--cwd", default="")
    c.add_argument("--acp-cli", default="")
    c.add_argument("--router-agent", default="", help="已配置 ACP 路由目标，默认 CodeBuddy")
    c.add_argument("--no-auto-wake", action="store_true")
    c.set_defaults(func=_cmd_create_super)

    # 客户端通用 --url
    for name, help_text, func in (("spawn", "派发 worker 会话", _cmd_spawn),
                                  ("continue", "让 worker 继续一轮", _cmd_continue),
                                  ("stop", "停止 worker", _cmd_stop),
                                  ("unbind-worker", "解绑 worker（会话保留在 IDE）", _cmd_unbind_worker),
                                  ("unbind-super", "解绑 superagent 及其 workers", _cmd_unbind_super),
                                  ("adopt", "接管已有会话", _cmd_adopt),
                                  ("workers", "列出 worker", _cmd_workers),
                                  ("worker", "查看单个 worker", _cmd_worker),
                                  ("events", "查看事件收件箱", _cmd_events),
                                  ("ack", "确认事件已读", _cmd_ack),
                                  ("resolve", "决策 worker 挂起的审批", _cmd_resolve)):
        c = sub.add_parser(name, help=help_text)
        c.add_argument("--url", default="")
        if name == "spawn":
            c.add_argument("task")
            c.add_argument("--super-id", default="")
            c.add_argument("--title", default="")
            c.add_argument("--cwd", default="")
            c.add_argument("--model", default="")
            c.add_argument("--acp-cli", default="")
            c.add_argument("--worker-agent", default="", help="已配置 ACP 执行目标，默认 CodeBuddy")
            c.add_argument("--ticket-id", default="")
            c.add_argument("--kind", default="task")
            c.add_argument("--summary", default="")
        elif name == "continue":
            c.add_argument("worker_id")
            c.add_argument("prompt")
        elif name == "stop":
            c.add_argument("worker_id")
        elif name == "unbind-worker":
            c.add_argument("worker_id", help="worker_id")
        elif name == "unbind-super":
            c.add_argument("super_id", help="super_id 或 conversation_id")
        elif name == "adopt":
            c.add_argument("conversation_id")
            c.add_argument("--super-id", default="")
            c.add_argument("--title", default="")
            c.add_argument("--cwd", default="")
        elif name == "workers":
            c.add_argument("--super-id", default="")
        elif name == "worker":
            c.add_argument("worker_id")
        elif name == "events":
            c.add_argument("--super-id", default="")
            c.add_argument("--undelivered", action="store_true")
            c.add_argument("--limit", type=int, default=200)
        elif name == "ack":
            c.add_argument("super_id")
            c.add_argument("up_to_seq", type=int)
        elif name == "resolve":
            c.add_argument("worker_id")
            c.add_argument("request_id")
            c.add_argument("--decision", default="allow", choices=["allow", "deny", "cancel"])
            c.add_argument("--option-id", default="")
        c.set_defaults(func=func)

    c = sub.add_parser("recent", help="列出最近会话（标题/状态/在做什么）")
    c.add_argument("--url", default="")
    c.add_argument("--cwd", default="")
    c.add_argument("--limit", type=int, default=20)
    c.add_argument("--all-workspaces", action="store_true")
    c.set_defaults(func=_cmd_recent)

    c = sub.add_parser("session", help="查看单个会话详情（在做什么）")
    c.add_argument("--url", default="")
    c.add_argument("conversation_id")
    c.set_defaults(func=_cmd_session)

    c = sub.add_parser("mcp", help="以 MCP stdio server 启动")
    c.set_defaults(func=_cmd_mcp)

    c = sub.add_parser("hook", help="从 stdin 读取 hook 事件并上报服务")
    c.add_argument("--url", default="")
    c.set_defaults(func=_cmd_hook)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "command", None):
        parser.print_help()
        return 0
    return int(args.func(args) or 0)


if __name__ == "__main__":
    sys.exit(main())
