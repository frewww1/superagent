"""Fake ACP server used by tests. Behaves like an ACP agent over stdio (newline JSON-RPC)."""
import json
import os
import sys
import threading
import time
import uuid

sys.stdin.reconfigure(encoding="utf-8")
sys.stdout.reconfigure(encoding="utf-8")

_LOG = os.environ.get("FAKE_ACP_LOG", "")
_WRITE_LOCK = threading.Lock()


def log(obj):
    if not _LOG:
        return
    try:
        # Windows 多个模拟 ACP 进程同时追加会覆盖彼此的半行，按整条记录串行写入。
        with _WRITE_LOCK, open(_LOG + ".lock", "a+b") as guard:
            if os.name == "nt":
                import msvcrt
                guard.seek(0)
                for _ in range(300):
                    try:
                        msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
                        break
                    except OSError:
                        time.sleep(.005)
                else:
                    raise TimeoutError("log lock")
            with open(_LOG, "a", encoding="utf-8") as f:
                f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    except Exception:
        pass


def send(obj):
    with _WRITE_LOCK:
        sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
        sys.stdout.flush()


CONFIG_OPTIONS = [
    {"id": "mode", "name": "mode", "category": "mode", "type": "select",
     "currentValue": "default",
     "options": [{"value": "default"}, {"value": "fullAccess"}]},
    {"id": "model", "name": "model", "category": "model", "type": "select",
     "currentValue": "old-model",
     "options": [{"value": "old-model"}, {"value": "m1"}]},
    {"id": "agent", "name": "agent", "category": "agent", "type": "select",
     "currentValue": "default",
     "options": [{"value": "default"}, {"value": "superagent"}]},
]

state = {
    "session_id": "",
    "prompt_id": None,
    "cancel_event": None,
    "perm_event": None,
    "perm_option": None,
    "elicit_event": None,
    "elicit_result": None,
}


def emit_update(update):
    sid = state["session_id"]
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": sid, "update": update}})


def finish_prompt(stop_reason="end_turn"):
    pid = state.get("prompt_id")
    state["prompt_id"] = None
    state["perm_event"] = None
    state["elicit_event"] = None
    if pid is not None:
        send({"jsonrpc": "2.0", "id": pid, "result": {"stopReason": stop_reason}})


def prompt_worker(sid, prompt_text, prompt_id):
    state["session_id"] = sid
    state["prompt_id"] = prompt_id
    cancel_ev = threading.Event()
    state["cancel_event"] = cancel_ev

    if prompt_text.startswith("[Agent wake]") and "[Agent Team]" in prompt_text:
        result = {"op": "propose", "key": "tools", "note": "提取共用测试工具"}
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": json.dumps(result)}})
        finish_prompt("end_turn")
        return

    if "Superagent bootstrap" in prompt_text:
        emit_update({"sessionUpdate": "agent_thought_chunk",
                     "content": {"type": "text", "text": "boot"}})
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "Superagent 已就绪"}})
        finish_prompt("end_turn")
        return

    if prompt_text.startswith("[Superagent event digest]"):
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "收到事件摘要"}})
        finish_prompt("end_turn")
        return

    if "SIMULATE_LIMIT_STOP" in prompt_text:
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "partial output"}})
        finish_prompt("max_turn_requests")
        return

    if "NEED_APPROVAL" in prompt_text:
        emit_update({"sessionUpdate": "agent_thought_chunk",
                     "content": {"type": "text", "text": "need approval"}})
        perm_ev = threading.Event()
        state["perm_event"] = perm_ev
        state["perm_option"] = None
        send({"jsonrpc": "2.0", "id": "srv-perm-1",
              "method": "session/request_permission",
              "params": {
                  "sessionId": sid,
                  "toolCall": {"toolCallId": "perm-1", "title": "Need approval"},
                  "options": [
                      {"optionId": "deny", "name": "Deny", "kind": "reject_once"},
                      {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                      {"optionId": "allow_always", "name": "Always", "kind": "allow_always"},
                  ],
              }})
        while not perm_ev.is_set() and not cancel_ev.is_set():
            time.sleep(0.05)
        if cancel_ev.is_set():
            finish_prompt("cancelled")
            return
        chosen = state.get("perm_option") or ""
        log({"type": "permission_result", "optionId": chosen, "sessionId": sid})
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": f"approved:{chosen}"}})
        finish_prompt("end_turn")
        return

    if "ELICIT_PROMPT" in prompt_text:
        emit_update({"sessionUpdate": "agent_thought_chunk",
                     "content": {"type": "text", "text": "need answer"}})
        elicit_ev = threading.Event()
        state["elicit_event"] = elicit_ev
        state["elicit_result"] = None
        send({"jsonrpc": "2.0", "id": "srv-elicit-1",
              "method": "elicitation/create",
              "params": {
                  "sessionId": sid,
                  "message": "请选择方案 A 还是 B",
                  "requestedSchema": {
                      "type": "object",
                      "properties": {"plan": {"type": "string", "description": "方案"}},
                      "required": ["plan"],
                  },
              }})
        while not elicit_ev.is_set() and not cancel_ev.is_set():
            time.sleep(0.05)
        if cancel_ev.is_set():
            finish_prompt("cancelled")
            return
        result = state.get("elicit_result") or {}
        log({"type": "elicitation_result",
             "action": (result or {}).get("action") if isinstance(result, dict) else "",
             "content": (result or {}).get("content") if isinstance(result, dict) else None,
             "sessionId": sid})
        action = result.get("action") if isinstance(result, dict) else ""
        content = result.get("content") if isinstance(result, dict) else None
        answer = json.dumps({"action": action, "content": content}, ensure_ascii=False)
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": f"answered:{answer}"}})
        finish_prompt("end_turn")
        return

    if "FAIL_PROMPT" in prompt_text:
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "will fail"}})
        finish_prompt("error")
        return

    if "DELAYED" in prompt_text:
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "delayed working"}})
        for _ in range(16):
            if cancel_ev.wait(0.05):
                finish_prompt("cancelled")
                return
        finish_prompt("end_turn")
        return

    if "slow" in prompt_text.lower():
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "working"}})
        for _ in range(200):
            if cancel_ev.wait(0.05):
                finish_prompt("cancelled")
                return
        emit_update({"sessionUpdate": "agent_message_chunk",
                     "content": {"type": "text", "text": "slow done"}})
        finish_prompt("end_turn")
        return

    summary = prompt_text.strip().splitlines()[0][:60]
    emit_update({"sessionUpdate": "agent_thought_chunk",
                 "content": {"type": "text", "text": "think"}})
    emit_update({"sessionUpdate": "agent_message_chunk",
                 "content": {"type": "text", "text": f"done: {summary}"}})
    finish_prompt("end_turn")


log({"type": "process_start", "pid": os.getpid(), "cwd": os.getcwd()})
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    try:
        msg = json.loads(raw)
    except Exception:
        continue
    method = msg.get("method")
    mid = msg.get("id")
    params = msg.get("params") or {}

    # reverse request response
    if method is None and mid == "srv-perm-1":
        result = msg.get("result") or {}
        log({"type": "reverse_response", "result": result})
        outcome = (result.get("outcome") or {}) if isinstance(result, dict) else {}
        state["perm_option"] = outcome.get("optionId") or ""
        ev = state.get("perm_event")
        if ev is not None:
            ev.set()
        continue
    if method is None and mid == "srv-elicit-1":
        result = msg.get("result") or {}
        log({"type": "elicitation_response", "result": result})
        state["elicit_result"] = result
        ev = state.get("elicit_event")
        if ev is not None:
            ev.set()
        continue
    if mid is not None and method is None:
        continue

    if method == "initialize":
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocolVersion": 1, "authMethods": [],
            "agentCapabilities": {"loadSession": True},
        }})
    elif method == "initialized":
        continue
    elif method == "session/new":
        sid = "conv-" + uuid.uuid4().hex[:8]
        state["session_id"] = sid
        log({"type": "new_session", "sessionId": sid, "cwd": params.get("cwd"),
             "process_cwd": os.getcwd()})
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "sessionId": sid, "configOptions": CONFIG_OPTIONS,
        }})
    elif method in ("session/load", "session/resume"):
        sid = params.get("sessionId") or state.get("session_id") or ""
        state["session_id"] = sid
        log({"type": "load_session", "sessionId": sid, "cwd": params.get("cwd"),
             "process_cwd": os.getcwd()})
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "sessionId": sid, "configOptions": CONFIG_OPTIONS,
        }})
    elif method == "session/set_config_option":
        log({"type": "set_config", "configId": params.get("configId"), "value": params.get("value")})
        send({"jsonrpc": "2.0", "id": mid, "result": {"sessionId": state["session_id"]}})
    elif method == "session/prompt":
        sid = params.get("sessionId") or state.get("session_id") or ""
        text = ""
        for block in params.get("prompt") or []:
            if isinstance(block, dict) and block.get("type") == "text":
                text += block.get("text") or ""
        log({"type": "prompt", "sessionId": sid, "text": text})
        threading.Thread(target=prompt_worker, args=(sid, text, mid), daemon=True).start()
    elif method == "session/cancel":
        ev = state.get("cancel_event")
        if ev is not None:
            ev.set()
        if mid is not None:
            send({"jsonrpc": "2.0", "id": mid, "result": None})
    elif method == "shutdown":
        if mid is not None:
            send({"jsonrpc": "2.0", "id": mid, "result": None})
        break
    else:
        if mid is not None:
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32601, "message": f"method not found: {method}"}})
