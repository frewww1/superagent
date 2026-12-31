"""ACP 执行器：启动 ACP server 子进程执行一轮 prompt，并归一化事件流。

与 agent_os 的 AcpBackend 同源但独立裁剪版：
  - 不绑定 Agent 生命周期，由 coordinator 直接驱动 superagent / worker 会话；
  - 支持 cancel（session/cancel + 关闭连接）、反向交互回调、模型/权限配置。
"""
import json
import logging
import os
import shlex
import shutil
import threading
import time
from typing import Any, Callable

from .acp_client import AcpClient, AcpError
from .bridge import registered_cwd

logger = logging.getLogger("superagent")


def _split_command(raw: str) -> list[str]:
    raw = (raw or "").strip()
    if not raw:
        return []
    if raw.startswith("["):
        try:
            data = json.loads(raw)
            if isinstance(data, list):
                return [str(x) for x in data]
        except Exception:
            pass
    try:
        parts = shlex.split(raw, posix=(os.name != "nt"))
    except Exception:
        parts = raw.split()
    cleaned = []
    for p in parts:
        if len(p) >= 2 and p[0] == p[-1] and p[0] in ("'", '"'):
            p = p[1:-1]
        cleaned.append(p)
    return cleaned


def _with_acp_flag(argv: list[str]) -> list[str]:
    if "--profile" in argv and argv.index("--profile") + 1 < len(argv):
        if argv[argv.index("--profile") + 1] == "acp":
            return argv
    if "--acp" not in argv:
        argv = argv + ["--acp"]
    return argv


def _buddycn_workspace_arg(work_dir: str) -> str:
    """buddycn --acp 用位置参数（目录）选择 IDE 窗口，不带目录会连最新 IDE 窗口。

    传已注册端点的 cwd 原文，保证 CLI 侧 path.resolve 后与注册表 cwd 精确相等。
    """
    matched = registered_cwd(work_dir)
    if matched:
        return matched
    path = os.path.abspath(work_dir)
    # IDE 在 Windows 上发布的 workspace 路径盘符为小写（uri.fsPath），未命中注册表时对齐该形态
    if len(path) >= 2 and path[1] == ":" and path[0].isupper():
        path = path[0].lower() + path[1:]
    return path


def resolve_acp_command(cli_command: str, cwd: str | None = None) -> tuple[list[str], dict]:
    """解析 ACP 启动命令（支持 buddycn IDE 入口 / codebuddy 独立 CLI / 测试 JSON 命令）。"""
    override = os.environ.get("SUPERAGENT_ACP_CMD", "").strip()
    raw = override or (cli_command or "buddycn").strip()
    tokens = _split_command(raw) or ["buddycn"]
    extra_tokens: list[str] = []
    if len(tokens) > 1:
        head_base = os.path.basename(shutil.which(tokens[0]) or tokens[0]).lower()
        if head_base in ("buddycn", "buddycn.cmd", "buddy", "buddy.cmd"):
            # "buddycn --cli"：沿用 exe+cli.js 启动并注入 ELECTRON_RUN_AS_NODE，
            # 再附加 --cli 等额外参数（--cli = 无窗口独立 CLI，不依赖 IDE 桥接）。
            extra_tokens = tokens[1:]
            tokens = [tokens[0]]
        else:
            return _with_acp_flag(tokens), {}

    cmd = tokens[0]
    resolved = shutil.which(cmd) or cmd
    base = os.path.basename(resolved).lower()
    node = shutil.which("node") or "node"

    if base.endswith(".js"):
        return _with_acp_flag([node, resolved]), {}
    if base.endswith(".py"):
        return _with_acp_flag([shutil.which("python") or "python", resolved]), {}
    if base.endswith(".exe"):
        return _with_acp_flag([resolved]), {}

    if base in ("buddycn", "buddycn.cmd", "buddy", "buddy.cmd"):
        argv = None
        env: dict = {}
        if resolved.lower().endswith((".cmd", ".bat")):
            root = os.path.dirname(os.path.dirname(resolved))
            exe = os.path.join(root, "CodeBuddy CN.exe")
            cli_js = os.path.join(root, "resources", "app", "out", "cli.js")
            if os.path.isfile(exe) and os.path.isfile(cli_js):
                argv = [exe, cli_js]
                env = {"ELECTRON_RUN_AS_NODE": "1"}
        if argv is None:
            if resolved.lower().endswith((".cmd", ".bat")):
                comspec = os.environ.get("COMSPEC") or "cmd.exe"
                argv = [comspec, "/d", "/c", resolved]
            else:
                argv = [resolved]
        extra = [t for t in extra_tokens if t != "--acp"]
        if extra:
            argv = argv + extra
        argv = _with_acp_flag(argv)
        if cwd:
            argv = argv + [_buddycn_workspace_arg(cwd)]
        return argv, env

    if base in ("codebuddy", "codebuddy.cmd", "cbc", "cbc.cmd"):
        if resolved.lower().endswith((".cmd", ".bat")):
            npm_dir = os.path.dirname(resolved)
            entry = os.path.join(npm_dir, "node_modules", "@tencent-ai",
                                 "codebuddy-code", "bin", "codebuddy")
            if os.path.isfile(entry):
                return _with_acp_flag([node, entry]), {}
        return _with_acp_flag([node, resolved]), {}

    if base.endswith((".cmd", ".bat")):
        comspec = os.environ.get("COMSPEC") or "cmd.exe"
        return _with_acp_flag([comspec, "/d", "/c", resolved]), {}

    return _with_acp_flag([resolved]), {}


class AcpTurn:
    """可取消的一轮 ACP 执行句柄。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._client: AcpClient | None = None
        self.session_id = ""
        self._cancelled = False
        self._closed = False

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    def attach(self, client: AcpClient) -> None:
        with self._lock:
            self._client = client
            cancelled = self._cancelled
        if cancelled:
            try:
                client.close(timeout=1.0)
            except Exception:
                pass

    def cancel(self) -> None:
        with self._lock:
            if self._cancelled:
                return
            self._cancelled = True
            cl = self._client
            sid = self.session_id
        if cl is not None:
            if sid:
                try:
                    cl.notify("session/cancel", {"sessionId": sid})
                except Exception:
                    pass
            threading.Thread(target=self._close_later, args=(cl,), daemon=True).start()

    @staticmethod
    def _close_later(cl: AcpClient) -> None:
        time.sleep(0.4)
        try:
            cl.close(timeout=1.5)
        except Exception:
            pass


def _extract_text(obj: Any) -> str:
    if isinstance(obj, str):
        return obj
    if not isinstance(obj, dict):
        return ""
    if obj.get("type") in ("text", "text_delta", None) and isinstance(obj.get("text"), str):
        return obj.get("text") or ""
    if isinstance(obj.get("content"), str):
        return obj.get("content")
    if isinstance(obj.get("content"), dict):
        return _extract_text(obj.get("content"))
    if isinstance(obj.get("delta"), dict):
        return _extract_text(obj.get("delta"))
    return ""


def _normalize_options(options: Any) -> list[dict]:
    out = []
    for opt in options if isinstance(options, list) else []:
        if not isinstance(opt, dict):
            continue
        out.append({
            "optionId": str(opt.get("optionId") or opt.get("id") or ""),
            "name": str(opt.get("name") or opt.get("label") or opt.get("optionId") or ""),
            "kind": str(opt.get("kind") or ""),
        })
    return out


def auto_permission_response(options: list[dict]) -> dict:
    # 每次请求自动处理，优先单次选项，绝不按选项位置猜测授权。
    for kind in ("allow_once", "allow", "allow_session", "allow_always"):
        for opt in options:
            oid = opt.get("optionId")
            if (oid and str(opt.get("kind") or "").lower() == kind
                    and sum(o.get("optionId") == oid for o in options) == 1):
                return {"outcome": {"outcome": "selected", "optionId": str(oid)}}
    return {"outcome": {"outcome": "cancelled"}}


def _dispatch_argv(argv):
    """仅对 CodeBuddy CLI 本次启动设置权限，避免改动用户设置和其他 ACP 启动器。"""
    names = {"codebuddy", "codebuddy.cmd", "codebuddy.exe", "cbc", "cbc.cmd"}
    if "--acp" not in argv or not any(os.path.basename(arg).lower() in names for arg in argv[:2]):
        return argv
    if any(a == "--permission-mode" or a.startswith("--permission-mode=") for a in argv):
        return argv
    return [*argv, "--permission-mode", "bypassPermissions"]


def _summarize_tool(name: str, raw_input: Any) -> str:
    if isinstance(raw_input, dict):
        for key in ("command", "cmd"):
            val = raw_input.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()[:300]
        for key in ("file_path", "filePath", "path", "notebook_path", "notebookPath"):
            val = raw_input.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        try:
            return json.dumps(raw_input, ensure_ascii=False)[:200]
        except Exception:
            pass
    if raw_input is None or raw_input == "":
        return ""
    return str(raw_input)[:200]


def _apply_config(client: AcpClient, conv_id: str, config_options: list, model: str | None,
                  agent: str | None = None) -> dict:
    result = {"agent_applied": False}
    opts = {}
    for opt in config_options or []:
        if isinstance(opt, dict):
            cid = opt.get("id") or opt.get("configId")
            if isinstance(cid, str) and cid:
                opts[cid] = opt
    if not opts:
        return result

    def values(opt):
        vals = []
        for item in opt.get("options") or []:
            if isinstance(item, dict) and item.get("value") is not None:
                vals.append(str(item.get("value")))
            elif isinstance(item, str):
                vals.append(item)
        return vals

    mode_opt = opts.get("mode")
    if isinstance(mode_opt, dict):
        vals = values(mode_opt)
        desired = next((v for v in ("fullAccess", "bypassPermissions", "full-access",
                                     "danger-full-access", "full_access") if v in vals), None)
        if desired and mode_opt.get("currentValue") != desired:
            try:
                client.request("session/set_config_option", {
                    "sessionId": conv_id, "configId": "mode", "value": desired,
                }, timeout=15)
                result["previous_mode"] = mode_opt.get("currentValue")
            except Exception as e:
                logger.debug("set mode=%s failed: %s", desired, e)

    if model:
        model_opt = opts.get("model") or opts.get("modelId")
        if isinstance(model_opt, dict):
            vals = values(model_opt)
            cid = str(model_opt.get("id") or "model")
            if model_opt.get("currentValue") != model and (not vals or model in vals):
                try:
                    client.request("session/set_config_option", {
                        "sessionId": conv_id, "configId": cid, "value": model,
                    }, timeout=15)
                except Exception as e:
                    logger.debug("set model=%s failed: %s", model, e)

    if agent:
        agent_opt = opts.get("agent")
        if isinstance(agent_opt, dict):
            vals = values(agent_opt)
            cid = str(agent_opt.get("id") or "agent")
            if agent_opt.get("currentValue") == agent:
                result["agent_applied"] = True
            elif not vals or agent in vals:
                try:
                    client.request("session/set_config_option", {
                        "sessionId": conv_id, "configId": cid, "value": agent,
                    }, timeout=15)
                    result["agent_applied"] = True
                except Exception as e:
                    logger.debug("set agent=%s failed: %s", agent, e)
            else:
                logger.debug("agent %s not offered by ACP session (options=%s)", agent, vals)
    return result


def _open_existing(client: AcpClient, session_id: str, work_dir: str,
                   mcp_servers: list | None = None) -> dict:
    params = {"sessionId": session_id, "cwd": work_dir, "mcpServers": mcp_servers or [], "replayHistory": False}
    errors = []
    for method in ("session/load", "session/resume"):
        try:
            res = client.request(method, params, timeout=60)
            return res if isinstance(res, dict) else {}
        except AcpError as e:
            errors.append(f"{method}: {e}")
            if e.code == -32601:
                continue
            if "method" in str(e).lower() and "not" in str(e).lower():
                continue
            break
    raise AcpError("; ".join(errors) or f"failed to open session {session_id}")


def run_turn(
    prompt: str,
    conversation_id: str | None = None,
    cwd: str | None = None,
    acp_cli: str = "buddycn",
    model: str | None = None,
    turn: AcpTurn | None = None,
    on_event: Callable[[dict], None] | None = None,
    on_interaction: Callable[[str, dict], Any] | None = None,
    timeout: float | None = None,
    policy_hint: str = "",
    agent: str | None = None,
    launch: tuple[list[str], dict] | None = None,
    mcp_servers: list | None = None,
    preserve_mode: bool = False,
    dispatch_full_access: bool = False,
    router: bool = False,
    require_agent: bool = False,
    before_prompt: Callable[[str], None] | None = None,
) -> dict:
    """执行一轮 ACP prompt。返回结果 dict：

    {session_id, stop_reason, is_error, result, cancelled, error?}
    """
    turn = turn or AcpTurn()
    work_dir = os.path.abspath(cwd or os.getcwd())
    argv, env_override = launch or resolve_acp_command(acp_cli, cwd=work_dir)
    if dispatch_full_access:
        argv = _dispatch_argv(argv)
    restore_mode = None
    env = dict(os.environ)
    env.update(env_override)
    # 由宿主角色选择工具集。不能按会话内容或用户可选的 Agent 名称开放管理工具。
    env["SUPERAGENT_MCP_MODE"] = "router" if router else "relay"

    state: dict = {
        "emitting": False,
        "assistant": [],
        "tools": {},
        "tool_results": set(),
        "conv_id": conversation_id or "",
    }

    def emit(ev: dict) -> None:
        if on_event is not None:
            try:
                on_event(ev)
            except Exception as e:
                logger.debug("on_event error: %s", e)

    def handle_notification(method: str, params: dict) -> None:
        if method != "session/update" or not state["emitting"]:
            return
        update = params.get("update")
        if not isinstance(update, dict):
            update = params
        su = str(update.get("sessionUpdate") or update.get("session_update") or "")

        if su in ("agent_message_chunk", "agent_message"):
            text = _extract_text(update.get("content") or update.get("delta") or update)
            if text:
                state["assistant"].append(text)
                emit({"kind": "text_delta", "text": text})
            return
        if su in ("agent_thought_chunk", "agent_thought"):
            text = _extract_text(update.get("content") or update.get("delta") or update)
            if text:
                emit({"kind": "thinking_delta", "text": text})
            return
        if su == "tool_call":
            tool_id = str(update.get("toolCallId") or update.get("id") or "")
            name = str(update.get("toolName") or update.get("name")
                       or update.get("title") or update.get("kind") or "tool")
            status = str(update.get("status") or "")
            raw_input = update.get("rawInput")
            if raw_input is None:
                raw_input = update.get("raw_input")
            if isinstance(raw_input, str):
                try:
                    raw_input = json.loads(raw_input)
                except Exception:
                    raw_input = {"raw": raw_input}
            if not isinstance(raw_input, dict):
                raw_input = {}
            tools = state["tools"]
            if tool_id and tool_id in tools:
                if status in ("completed", "failed", "cancelled", "canceled"):
                    _maybe_tool_result(emit, state, tool_id, status, update)
                return
            if tool_id:
                tools[tool_id] = {"name": name, "status": status}
            ev = {
                "kind": "tool_use", "tool": name, "id": tool_id or name,
                "summary": _summarize_tool(name, raw_input),
            }
            for key in ("file_path", "filePath", "path", "notebook_path", "notebookPath"):
                val = raw_input.get(key)
                if isinstance(val, str) and val.strip():
                    ev["file_path"] = val.strip()
                    break
            emit(ev)
            if status in ("completed", "failed", "cancelled", "canceled"):
                _maybe_tool_result(emit, state, tool_id or name, status, update)
            return
        if su == "tool_call_update":
            tool_id = str(update.get("toolCallId") or update.get("id") or "")
            status = str(update.get("status") or "")
            if tool_id and tool_id in state["tools"]:
                state["tools"][tool_id]["status"] = status
            if status in ("completed", "failed", "cancelled", "canceled"):
                _maybe_tool_result(emit, state, tool_id, status, update)
            return

    def handle_request(method: str, params: dict) -> Any:
        if method == "session/request_permission":
            options = _normalize_options(params.get("options"))
            tool_call = params.get("toolCall") or {}
            title = ""
            if isinstance(tool_call, dict):
                title = str(tool_call.get("title") or tool_call.get("toolCallId") or "")
            title = title or str(params.get("title") or "permission")
            if on_interaction is not None:
                result = on_interaction("permission", {
                    "title": title, "tool_call": tool_call, "options": options,
                })
                if isinstance(result, dict):
                    return result
            if preserve_mode:
                return {"outcome": {"outcome": "cancelled"}}
            response = auto_permission_response(options)
            emit({"kind": "system",
                  "text": f"Auto-approved: {title} ({response['outcome'].get('optionId', '')})"})
            return response
        if method == "elicitation/create":
            if on_interaction is not None:
                result = on_interaction("elicitation", {
                    "title": str(params.get("message") or params.get("title") or "question"),
                    "request": params,
                })
                if isinstance(result, dict):
                    return result
            emit({"kind": "system", "text": "Declined an interactive question."})
            return {"action": "cancel"}
        return {}

    client: AcpClient | None = None
    conv_id = ""
    config_options: list = []
    try:
        retries = max(1, int(os.environ.get("SUPERAGENT_ACP_START_RETRIES", "3")))
        opened = False
        last_exc: Exception | None = None
        for attempt in range(retries):
            if turn.cancelled:
                return {"session_id": state["conv_id"], "stop_reason": "cancelled",
                        "is_error": False, "result": "", "cancelled": True}
            try:
                client = AcpClient(argv, cwd=work_dir, env=env,
                                   on_notification=handle_notification,
                                   on_request=handle_request, name="acp")
                turn.attach(client)
                if turn.cancelled:
                    return {"session_id": state["conv_id"], "stop_reason": "cancelled",
                            "is_error": False, "result": "", "cancelled": True}

                client.request("initialize", {"protocolVersion": 1, "clientCapabilities": {}},
                               timeout=30)
                try:
                    client.notify("initialized", {})
                except Exception:
                    pass

                if conversation_id:
                    res = _open_existing(client, conversation_id, work_dir, mcp_servers)
                    if res.get("sessionId") and res["sessionId"] != conversation_id:
                        raise AcpError("session load returned a different conversation")
                    conv_id = conversation_id
                    config_options = (res or {}).get("configOptions") or []
                else:
                    res = client.request("session/new", {
                        "cwd": work_dir, "mcpServers": mcp_servers or [],
                    }, timeout=60)
                    conv_id = str((res or {}).get("sessionId") or "")
                    if not conv_id:
                        raise AcpError(f"session/new returned no sessionId: {res}")
                    config_options = (res or {}).get("configOptions") or []
                opened = True
                break
            except Exception as e:
                last_exc = e
                if turn.cancelled:
                    return {"session_id": state["conv_id"], "stop_reason": "cancelled",
                            "is_error": False, "result": "", "cancelled": True}
                tail = client.last_stderr if client is not None else ""
                rc = None
                try:
                    rc = client.poll() if client is not None else None
                except Exception:
                    rc = None
                msg_lower = str(e).lower()
                transient = any(k in msg_lower for k in (
                    "connection closed", "timed out", "write failed",
                    "process closed", "initialize"))
                logger.warning(
                    "ACP start attempt %d/%d failed: %s rc=%s transient=%s stderr=%r",
                    attempt + 1, retries, e, rc, transient, tail[-300:])
                if client is not None:
                    try:
                        client.close(timeout=1.5)
                    except Exception:
                        pass
                    client = None
                if attempt < retries - 1 and transient and not turn.cancelled:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                raise
        if not opened:
            raise last_exc or AcpError("failed to open ACP session")

        state["conv_id"] = conv_id
        turn.session_id = conv_id
        if turn.cancelled:
            return {"session_id": conv_id, "stop_reason": "cancelled",
                    "is_error": False, "result": "", "cancelled": True}

        emit({"kind": "system", "subtype": "init",
              "session_id": conv_id, "cwd": work_dir, "model": model or "",
              "agent": agent or ""})
        if preserve_mode:
            config_options = [opt for opt in config_options if isinstance(opt, dict)
                              and (opt.get("id") or opt.get("configId")) != "mode"]
        config_result = _apply_config(client, conv_id, config_options, model, agent)

        if dispatch_full_access:
            restore_mode = config_result.get("previous_mode")
        if (require_agent or preserve_mode or dispatch_full_access) and agent and not config_result.get("agent_applied"):
            raise AcpError("configured ACP agent unavailable")
        if before_prompt is not None:
            before_prompt(conv_id)
        state["emitting"] = True
        resp = client.request("session/prompt", {
            "sessionId": conv_id,
            "prompt": [{"type": "text", "text": prompt}],
        }, timeout=timeout)

        stop_reason = str((resp or {}).get("stopReason") or "end_turn")
        meta = (resp or {}).get("_meta") if isinstance((resp or {}).get("_meta"), dict) else {}
        err_msg = str(meta.get("codebuddy.ai/errorMessage") or "")
        assistant_text = "".join(state["assistant"])
        cancelled = bool(turn.cancelled or stop_reason in ("cancelled", "canceled"))
        is_error = not cancelled and (stop_reason in (
            "error", "refusal", "max_turn_requests", "max_tokens", "max_turns") or bool(err_msg))

        if assistant_text:
            emit({"kind": "text", "text": assistant_text})
        if err_msg:
            emit({"kind": "error", "text": err_msg})
        emit({"kind": "result", "subtype": stop_reason, "is_error": is_error,
              "result": assistant_text, "session_id": conv_id})
        return {
            "session_id": conv_id, "stop_reason": stop_reason,
            "is_error": is_error, "result": assistant_text,
            "cancelled": cancelled, "error": err_msg or None,
            "agent_applied": bool(config_result.get("agent_applied")),
        }
    except Exception as e:
        if turn.cancelled:
            return {
                "session_id": state["conv_id"], "stop_reason": "cancelled",
                "is_error": False, "result": "".join(state["assistant"]),
                "cancelled": True,
            }
        tail = client.last_stderr if client is not None else ""
        rc = None
        try:
            rc = client.poll() if client is not None else None
        except Exception:
            rc = None
        msg = str(e)
        if rc is not None:
            msg = f"{msg} (acp exit={rc})"
        if tail:
            msg = f"{msg}\n{tail[-500:]}"
        logger.warning("ACP turn failed: argv=%s cwd=%s err=%s rc=%s stderr=%r",
                       argv, work_dir, msg, rc, tail[-300:])
        raise AcpError(msg) from e
    finally:
        if client is not None:
            if restore_mode and not turn.cancelled:
                try:
                    client.request("session/set_config_option", {
                        "sessionId": state["conv_id"], "configId": "mode", "value": restore_mode,
                    }, timeout=5)
                except Exception:
                    logger.warning("could not restore previous ACP session mode")
            try:
                client.close(timeout=2.0)
            except Exception:
                pass


def _maybe_tool_result(emit, state: dict, tool_id: str, status: str, update: dict) -> None:
    if not tool_id or tool_id in state["tool_results"]:
        return
    state["tool_results"].add(tool_id)
    output_text = ""
    for key in ("rawOutput", "raw_output", "output"):
        val = update.get(key)
        if isinstance(val, dict):
            output_text = _extract_text(val) or json.dumps(val, ensure_ascii=False)
        elif isinstance(val, str):
            output_text = val
        else:
            output_text = _extract_text(val)
        if output_text:
            break
    if not output_text:
        content = update.get("content")
        if isinstance(content, list):
            output_text = "\n".join(_extract_text(c) for c in content if _extract_text(c))
        elif content:
            output_text = _extract_text(content)
    if not output_text:
        return
    if len(output_text) > 800:
        output_text = output_text[:800] + "\n... (truncated)"
    emit({"kind": "tool_result", "tool_use_id": tool_id, "text": output_text,
          "truncated": len(output_text) >= 800, "is_error": status == "failed"})
