"""按需读取 CodeBuddy 会话 transcript 与会话库。

调度层不复制对话记录；需要结果或会话列表时从会话源文件 / codebuddy.db 读取。
"""
import json
import os
import re
import sqlite3
from datetime import datetime
from typing import Optional

_SYSTEM_REMINDER_RE = re.compile(r"<system-reminder\b[^>]*>.*?</system-reminder>", re.S)
_INTERNAL_PROMPT_PREFIXES = ("[Superagent event digest]", "[Superagent bootstrap]")
_SESSION_COLUMNS = "id, title, custom_title, workspace, created_at, last_message_at, status"


def _candidate_roots(transcript_home: str = "") -> list[str]:
    roots = []
    if transcript_home:
        roots.append(transcript_home)
    env_home = os.environ.get("SUPERAGENT_TRANSCRIPT_HOME", "").strip()
    if env_home and env_home not in roots:
        roots.append(env_home)
    for name in (".codebuddy", ".workbuddy"):
        p = os.path.join(os.path.expanduser("~"), name)
        if os.path.isdir(p) and p not in roots:
            roots.append(p)
    return roots


def find_transcript(session_id: str, transcript_home: str = "") -> Optional[str]:
    if not session_id:
        return None
    filename = f"{session_id}.jsonl"
    for root in _candidate_roots(transcript_home):
        projects = os.path.join(root, "projects")
        if not os.path.isdir(projects):
            continue
        try:
            entries = os.listdir(projects)
        except OSError:
            continue
        for entry in entries:
            candidate = os.path.join(projects, entry, filename)
            if os.path.isfile(candidate):
                return candidate
    return None


def codebuddy_task_failure(session_id, cwd, prompt, created_at, transcript_home=""):
    """只认本轮派发对应的结构化终态。即使读到错误也不转发原始诊断或正文。"""
    if not session_id or not re.fullmatch(r"[A-Za-z0-9_][\w.:-]{0,199}", session_id):
        return ""
    try:
        path = find_transcript(session_id, transcript_home)
        if not path:
            return ""
        start_ms = int(datetime.fromisoformat(created_at).timestamp() * 1000)
        root = os.path.normcase(os.path.abspath(cwd))
        request_id = None
        terminal = None
        with open(path, encoding="utf-8") as stream:
            for line in stream:
                record = json.loads(line)
                kind = record.get("type")
                if kind in ("summary", "context-usage"):
                    continue
                if kind != "message":
                    if request_id:
                        terminal = None
                    continue
                meta = record.get("providerData") or {}
                content = record.get("content")
                user = record.get("role") == "user"
                match = user and content == [{"type": "input_text", "text": prompt}]
                if not request_id and not match:
                    continue
                timestamp = record.get("timestamp")
                if (record.get("sessionId") != session_id or not record.get("cwd")
                        or os.path.normcase(os.path.abspath(record["cwd"])) != root
                        or type(timestamp) is not int or timestamp < start_ms):
                    return ""
                if match:
                    if request_id or meta.get("startsNewUserRequest") is not True:
                        return ""
                    request_id = meta.get("conversationRequestId")
                    if not isinstance(request_id, str) or not request_id:
                        return ""
                    start_ms = timestamp
                    continue
                if user and not (meta.get("isMeta") is True and meta.get("startsNewUserRequest") is False
                                 and meta.get("__codebuddyInteractionType") == "notification"
                                 and meta.get("conversationRequestId") == request_id):
                    return ""
                terminal = record
        if not terminal or terminal.get("role") != "assistant":
            return ""
        meta = terminal.get("providerData") or {}
        if meta.get("conversationRequestId") != request_id:
            return ""
        status = terminal.get("status")
        if status in ("cancelled", "canceled", "aborted", "interrupted"):
            return "CodeBuddy 本轮已取消或中断，任务未完成。"
        if status == "failed":
            return "CodeBuddy 本轮执行失败。"
        if status == "incomplete" and meta.get("skipRun") is True:
            error = meta.get("error") or {}
            message = error.get("message", "")
            limit = re.fullmatch(r"Max turns \(([1-9][0-9]{0,8})\) exceeded", message)
            if limit and terminal.get("content") == [{"type": "output_text", "text": message}]:
                return f"CodeBuddy 达到 {limit[1]} 轮上限，任务异常停止。可能已有部分改动，请核实验收结果。"
    except (OSError, ValueError, AttributeError, TypeError, OverflowError, RecursionError):
        pass
    return ""


def _tail_text(path: str, max_bytes: int = 1024 * 1024) -> str:
    with open(path, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        start = max(0, size - max_bytes)
        f.seek(start)
        data = f.read()
    return data.decode("utf-8", errors="replace")


def _head_lines(path: str, max_bytes: int = 512 * 1024) -> list[str]:
    try:
        with open(path, "rb") as f:
            data = f.read(max_bytes)
    except Exception:
        return []
    return data.decode("utf-8", errors="replace").splitlines()


def _assistant_text_from_obj(obj: dict) -> str:
    if obj.get("type") != "message" or obj.get("role") != "assistant":
        return ""
    content = obj.get("content")
    parts = []
    if isinstance(content, str):
        parts.append(content)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            btype = block.get("type")
            if btype in ("output_text", "text"):
                text = block.get("text") or ""
                if text:
                    parts.append(text)
    return "".join(parts).strip()


def _clean_text(text: str) -> str:
    return " ".join((text or "").split())


def _user_text_from_obj(obj: dict) -> str:
    """提取用户真实输入：剥掉 system-reminder 注入块与 superagent 内部提示。"""
    if obj.get("type") != "message" or obj.get("role") != "user":
        return ""
    content = obj.get("content")
    parts = []
    if isinstance(content, str):
        parts.append(content)
    elif isinstance(content, list):
        for block in content:
            if isinstance(block, dict):
                if block.get("type") in ("input_text", "text"):
                    parts.append(block.get("text") or "")
            elif isinstance(block, str):
                parts.append(block)
    text = _SYSTEM_REMINDER_RE.sub("", "\n".join(parts)).strip()
    if not text or text.startswith(_INTERNAL_PROMPT_PREFIXES):
        return ""
    return _clean_text(text)


def last_assistant_text(session_id: str, transcript_home: str = "",
                        transcript_path: str = "") -> str:
    """读取指定会话最后一条 assistant 文本；找不到/无内容返回空串。"""
    path = transcript_path if transcript_path and os.path.isfile(transcript_path) \
        else find_transcript(session_id, transcript_home)
    if not path or not os.path.isfile(path):
        return ""
    try:
        raw = _tail_text(path)
    except Exception:
        return ""
    # 截断可能切到首行中间：丢弃第一行残片
    lines = raw.splitlines()
    if lines and not raw.startswith("\n"):
        lines = lines[1:] if len(lines) > 1 else []
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if not isinstance(obj, dict):
            continue
        text = _assistant_text_from_obj(obj)
        if text:
            return text
    return ""


# ----------------------------------------------------------------------
# 会话活动探测（列表：首条诉求 / 最近用户消息 / 最近回复 / 最后发言角色）
# ----------------------------------------------------------------------

def _iter_json_objects(lines: list[str]):
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if isinstance(obj, dict):
            yield obj


def _tail_lines(path: str, max_bytes: int = 256 * 1024) -> list[str]:
    try:
        raw = _tail_text(path, max_bytes)
    except Exception:
        return []
    lines = raw.splitlines()
    if lines and not raw.startswith("\n"):
        lines = lines[1:] if len(lines) > 1 else []
    return lines


def _transcript_activity(path: str) -> dict:
    """从 transcript 提取：标题线索、cwd、首条用户诉求、最后用户消息、最后回复、最后发言角色。"""
    activity = {
        "title": "", "cwd": "", "first_user_message": "",
        "last_user_message": "", "last_assistant_message": "",
        "last_message_role": "", "last_record_type": "", "updated_at_ms": 0,
        "last_assistant_raw": "", "last_assistant_at_ms": 0,
        "terminal_stop_reason": "", "terminal_at_ms": 0,
    }
    for obj in _iter_json_objects(_head_lines(path)):
        if not activity["cwd"] and obj.get("cwd"):
            activity["cwd"] = str(obj.get("cwd"))
        if obj.get("type") == "ai-title" and obj.get("aiTitle") and not activity["title"]:
            activity["title"] = str(obj.get("aiTitle"))
        if not activity["first_user_message"]:
            text = _user_text_from_obj(obj)
            if text:
                activity["first_user_message"] = text
        if activity["cwd"] and activity["title"] and activity["first_user_message"]:
            break

    last_user = ""
    last_assistant = ""
    last_role = ""
    last_record_type = ""
    # 先读尾部 256KB；工作中会话尾部可能全是工具调用，再扩大窗口重试一次
    for max_bytes in (256 * 1024, 1024 * 1024):
        for obj in _iter_json_objects(list(reversed(_tail_lines(path, max_bytes)))):
            if not last_record_type and obj.get("type"):
                last_record_type = str(obj.get("type"))
            if not activity["updated_at_ms"] and obj.get("timestamp"):
                try:
                    activity["updated_at_ms"] = int(str(obj.get("timestamp")))
                except Exception:
                    activity["updated_at_ms"] = 0
            if not last_role and obj.get("type") == "message" and obj.get("role") in ("user", "assistant"):
                last_role = str(obj.get("role"))
            if not last_assistant:
                text = _assistant_text_from_obj(obj)
                if text:
                    last_assistant = _clean_text(text)
                    activity["last_assistant_raw"] = text.strip()
                    try:
                        activity["last_assistant_at_ms"] = int(str(obj.get("timestamp") or 0))
                    except Exception:
                        activity["last_assistant_at_ms"] = 0
            if not last_user:
                text = _user_text_from_obj(obj)
                if text:
                    last_user = text
            if obj.get("type") == "acp-terminal-state":
                stop_reason = str(obj.get("stopReason") or obj.get("stop_reason") or "")
                if stop_reason and not activity["terminal_stop_reason"]:
                    activity["terminal_stop_reason"] = stop_reason
                    try:
                        activity["terminal_at_ms"] = int(str(obj.get("timestamp") or 0))
                    except Exception:
                        activity["terminal_at_ms"] = 0
            if last_user and last_assistant and last_role and activity["updated_at_ms"]:
                break
        if last_role and last_assistant and activity["updated_at_ms"]:
            break
    if not last_user:
        last_user = activity["first_user_message"]
    activity["last_user_message"] = last_user
    activity["last_assistant_message"] = last_assistant
    activity["last_message_role"] = last_role
    activity["last_record_type"] = last_record_type
    return activity


def _iso_from_ms(ms: int) -> str:
    try:
        return datetime.fromtimestamp(int(ms) / 1000.0).isoformat(timespec="seconds")
    except Exception:
        return ""


def _excerpt(text: str, limit: int) -> str:
    text = text or ""
    if limit > 0 and len(text) > limit:
        return text[:limit] + "…"
    return text


def _norm_cwd(value: str) -> str:
    text = (value or "").strip()
    if not text:
        return ""
    try:
        text = os.path.abspath(text)
    except Exception:
        pass
    text = text.replace("\\", "/").rstrip("/")
    return text.lower()


# ----------------------------------------------------------------------
# 会话库（~/.codebuddy/codebuddy.db -> conversations 表）
# ----------------------------------------------------------------------

def _codebuddy_db_paths(transcript_home: str = "") -> list[str]:
    paths = []
    for root in _candidate_roots(transcript_home):
        candidate = os.path.join(root, "codebuddy.db")
        if os.path.isfile(candidate) and candidate not in paths:
            paths.append(candidate)
    return paths


def _open_db_ro(db_path: str) -> sqlite3.Connection:
    uri = "file:" + db_path.replace("\\", "/") + "?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=2.0)
    con.row_factory = sqlite3.Row
    return con


def _db_recent_rows(db_path: str, limit: int = 2000) -> list[dict]:
    con = _open_db_ro(db_path)
    try:
        rows = con.execute(
            f"SELECT {_SESSION_COLUMNS} FROM conversations WHERE deleted_at IS NULL "
            "ORDER BY last_message_at DESC LIMIT ?", (int(limit),)).fetchall()
        return [dict(r) for r in rows]
    finally:
        con.close()


def _db_row_by_id(db_path: str, conversation_id: str) -> Optional[dict]:
    con = _open_db_ro(db_path)
    try:
        row = con.execute(
            f"SELECT {_SESSION_COLUMNS} FROM conversations WHERE id=? AND deleted_at IS NULL",
            (conversation_id,)).fetchone()
        return dict(row) if row is not None else None
    finally:
        con.close()


# ----------------------------------------------------------------------
# 最近会话列表 / 单个会话详情
# ----------------------------------------------------------------------

def _scan_transcript_entries(transcript_home: str = "", max_items: int = 200) -> list[dict]:
    """无会话库时的回退：按 mtime 倒序扫描 transcript 文件。"""
    entries = []
    for root in _candidate_roots(transcript_home):
        projects = os.path.join(root, "projects")
        if not os.path.isdir(projects):
            continue
        try:
            project_dirs = os.listdir(projects)
        except OSError:
            continue
        for proj in project_dirs:
            proj_dir = os.path.join(projects, proj)
            if not os.path.isdir(proj_dir):
                continue
            try:
                names = os.listdir(proj_dir)
            except OSError:
                continue
            for name in names:
                if not name.endswith(".jsonl"):
                    continue
                path = os.path.join(proj_dir, name)
                try:
                    mtime_ms = int(os.path.getmtime(path) * 1000)
                except OSError:
                    continue
                entries.append({
                    "conversation_id": name[:-len(".jsonl")],
                    "path": path,
                    "updated_at_ms": mtime_ms,
                })
    entries.sort(key=lambda e: e["updated_at_ms"], reverse=True)
    return entries[:max_items]


def _build_session(conversation_id: str, row: Optional[dict], path: Optional[str],
                   excerpt_len: int) -> Optional[dict]:
    activity = _transcript_activity(path) if path else {
        "title": "", "cwd": "", "first_user_message": "",
        "last_user_message": "", "last_assistant_message": "",
        "last_message_role": "", "last_record_type": "", "updated_at_ms": 0,
    }
    row = row or {}
    title = str(row.get("custom_title") or row.get("title") or "") or activity.get("title", "")
    if not title and not path:
        return None
    updated_ms = int(row.get("last_message_at") or 0) or int(activity.get("updated_at_ms") or 0)
    if not updated_ms and path:
        try:
            updated_ms = int(os.path.getmtime(path) * 1000)
        except OSError:
            updated_ms = 0
    created_ms = int(row.get("created_at") or 0)
    return {
        "conversation_id": conversation_id,
        "title": title[:200],
        "status": str(row.get("status") or ""),
        "cwd": str(row.get("workspace") or activity.get("cwd") or ""),
        "created_at": _iso_from_ms(created_ms) if created_ms else "",
        "updated_at": _iso_from_ms(updated_ms) if updated_ms else "",
        "updated_at_ms": updated_ms,
        "last_message_role": activity.get("last_message_role", ""),
        "last_record_type": activity.get("last_record_type", ""),
        "first_user_message": _excerpt(activity.get("first_user_message", ""), excerpt_len),
        "last_user_message": _excerpt(activity.get("last_user_message", ""), excerpt_len),
        "last_assistant_message": _excerpt(activity.get("last_assistant_message", ""), excerpt_len),
        "transcript_path": path or "",
    }


def recent_sessions(cwd: str = "", limit: int = 20, transcript_home: str = "",
                    include_all_workspaces: bool = False,
                    excerpt_len: int = 300) -> list[dict]:
    """列出最近会话（标题/状态/时间/在做什么），按最后活动时间倒序。

    cwd 非空且未指定 include_all_workspaces 时只保留该工作区的会话。
    """
    limit = max(1, min(int(limit or 20), 100))
    want_cwd = "" if include_all_workspaces else _norm_cwd(cwd)
    items: list[dict] = []
    seen: set[str] = set()

    for db_path in _codebuddy_db_paths(transcript_home):
        try:
            rows = _db_recent_rows(db_path)
        except Exception:
            rows = []
        for row in rows:
            conv_id = str(row.get("id") or "").strip()
            if not conv_id or conv_id in seen:
                continue
            if want_cwd and _norm_cwd(str(row.get("workspace") or "")) != want_cwd:
                continue
            path = find_transcript(conv_id, transcript_home)
            item = _build_session(conv_id, row, path, excerpt_len)
            if item is None:
                continue
            seen.add(conv_id)
            items.append(item)
            if len(items) >= limit:
                return items
        if items:
            return items

    for entry in _scan_transcript_entries(transcript_home):
        conv_id = entry["conversation_id"]
        if conv_id in seen:
            continue
        activity = _transcript_activity(entry["path"])
        if want_cwd and _norm_cwd(activity.get("cwd", "")) != want_cwd:
            continue
        item = _build_session(conv_id, None, entry["path"], excerpt_len)
        if item is None:
            continue
        if not item.get("updated_at_ms"):
            item["updated_at_ms"] = entry["updated_at_ms"]
            item["updated_at"] = _iso_from_ms(entry["updated_at_ms"])
        seen.add(conv_id)
        items.append(item)
        if len(items) >= limit:
            break
    return items


def session_detail(conversation_id: str, transcript_home: str = "",
                   excerpt_len: int = 4000) -> Optional[dict]:
    """单个会话详情：元数据 + 首条诉求 / 最近用户消息 / 最近回复。找不到返回 None。"""
    conv_id = str(conversation_id or "").strip()
    if not conv_id:
        return None
    row = None
    for db_path in _codebuddy_db_paths(transcript_home):
        try:
            row = _db_row_by_id(db_path, conv_id)
        except Exception:
            row = None
        if row:
            break
    path = find_transcript(conv_id, transcript_home)
    if not row and not path:
        return None
    item = _build_session(conv_id, row, path, excerpt_len)
    if item is None:
        return None
    item["has_transcript"] = bool(path)
    return item


def _last_terminal_state(path: str, max_bytes: int = 16 * 1024 * 1024) -> tuple[str, int]:
    """从文件尾部向前分块查找最近一条 acp-terminal-state（不受 tail 窗口大小限制）。"""
    try:
        size = os.path.getsize(path)
    except OSError:
        return "", 0
    chunk_size = 256 * 1024
    pos = size
    read_total = 0
    buf = b""

    def parse_line(raw: bytes) -> Optional[dict]:
        text = raw.decode("utf-8", errors="replace").strip()
        if not text or "acp-terminal-state" not in text:
            return None
        try:
            obj = json.loads(text)
        except Exception:
            return None
        if not isinstance(obj, dict) or obj.get("type") != "acp-terminal-state":
            return None
        return obj

    while pos > 0 and read_total < max_bytes:
        start = max(0, pos - chunk_size)
        try:
            with open(path, "rb") as f:
                f.seek(start)
                data = f.read(pos - start)
        except Exception:
            return "", 0
        buf = data + buf
        read_total += len(data)
        pos = start
        lines = buf.split(b"\n")
        partial = lines[0]
        for raw_line in reversed(lines[1:]):
            obj = parse_line(raw_line)
            if obj:
                reason = str(obj.get("stopReason") or obj.get("stop_reason") or "")
                if reason:
                    try:
                        ts = int(str(obj.get("timestamp") or 0))
                    except Exception:
                        ts = 0
                    return reason, ts
        buf = partial
    if buf:
        obj = parse_line(buf)
        if obj:
            reason = str(obj.get("stopReason") or obj.get("stop_reason") or "")
            if reason:
                try:
                    ts = int(str(obj.get("timestamp") or 0))
                except Exception:
                    ts = 0
                return reason, ts
    return "", 0


def _pending_tool_call(path: str) -> str:
    """transcript 尾部是否还有未返回的 function_call（tool 执行中）→ 返回 tool 名，否则空串。"""
    pending: dict[str, str] = {}
    for obj in _iter_json_objects(_tail_lines(path, 4 * 1024 * 1024)):
        typ = obj.get("type")
        if typ not in ("function_call", "function_call_result"):
            continue
        call_id = str(obj.get("callId") or obj.get("call_id") or "")
        if not call_id:
            continue
        if typ == "function_call":
            pending[call_id] = str(obj.get("name") or "tool")
        else:
            pending.pop(call_id, None)
    return next(iter(pending.values()), "")


def session_recovery_info(conversation_id: str, transcript_home: str = "") -> dict:
    """汇总恢复残留 worker 所需的会话状态（会话库状态 + transcript 终态/最后回复/时间）。

    只读探测，不修改任何会话源文件；会话不存在时 found=False。
    """
    conv_id = str(conversation_id or "").strip()
    info = {
        "conversation_id": conv_id,
        "found": False,
        "status": "",
        "has_transcript": False,
        "transcript_path": "",
        "transcript_mtime_ms": 0,
        "last_message_at_ms": 0,
        "updated_at_ms": 0,
        "last_message_role": "",
        "last_record_type": "",
        "last_assistant_text": "",
        "last_assistant_at_ms": 0,
        "terminal_stop_reason": "",
        "terminal_at_ms": 0,
        "pending_tool_call": "",
    }
    if not conv_id:
        return info
    row = None
    for db_path in _codebuddy_db_paths(transcript_home):
        try:
            row = _db_row_by_id(db_path, conv_id)
        except Exception:
            row = None
        if row:
            break
    path = find_transcript(conv_id, transcript_home)
    if row:
        info["found"] = True
        info["status"] = str(row.get("status") or "")
        try:
            info["last_message_at_ms"] = int(row.get("last_message_at") or 0)
        except Exception:
            info["last_message_at_ms"] = 0
    if path:
        info["found"] = True
        info["has_transcript"] = True
        info["transcript_path"] = path
        activity = _transcript_activity(path)
        info["last_message_role"] = activity.get("last_message_role", "")
        info["last_record_type"] = activity.get("last_record_type", "")
        info["last_assistant_text"] = (activity.get("last_assistant_raw")
                                       or activity.get("last_assistant_message", ""))
        info["last_assistant_at_ms"] = int(activity.get("last_assistant_at_ms") or 0)
        info["terminal_stop_reason"] = activity.get("terminal_stop_reason", "")
        info["terminal_at_ms"] = int(activity.get("terminal_at_ms") or 0)
        try:
            term_reason, term_at_ms = _last_terminal_state(path)
        except Exception:
            term_reason, term_at_ms = "", 0
        if term_reason:
            info["terminal_stop_reason"] = term_reason
            info["terminal_at_ms"] = term_at_ms
        info["pending_tool_call"] = _pending_tool_call(path)
        try:
            info["transcript_mtime_ms"] = int(os.path.getmtime(path) * 1000)
        except OSError:
            info["transcript_mtime_ms"] = 0
        info["updated_at_ms"] = max(int(activity.get("updated_at_ms") or 0),
                                    info["transcript_mtime_ms"])
    elif row:
        info["updated_at_ms"] = info["last_message_at_ms"]
    return info
