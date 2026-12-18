"""通用 Source 适配器（轮询式）：外部渠道消息/单据 → 话题/工单。

分层约定：
- 飞书适配器只负责话题聚合管理：取数、游标、去重、触发识别、同话题归并、
  5 分钟静默关闭，并通过 service.submit_closed_topics 把关闭的话题包移交给下一层；
- 适配器不创建工单、不判定路由事件、不直接唤醒主 superagent；
- Topic Router 层（service 内部独立后台 agent 会话）负责话题的路由规则与建单/追加；
- 工单派发由 daemon 内的 Dispatcher 循环负责。
"""
import hashlib
import json
import logging
import os
import shlex
import subprocess
import time
from datetime import datetime, timedelta

logger = logging.getLogger("superagent")


class AdapterError(Exception):
    pass


def _parse_cli(command: str) -> list[str]:
    raw = str(command or "").strip()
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
        return shlex.split(raw, posix=(os.name != "nt"))
    except Exception:
        return raw.split()


def _parse_json_output(text: str):
    text = (text or "").strip()
    if not text:
        raise AdapterError("empty CLI output")
    try:
        return json.loads(text)
    except Exception:
        pass
    # 有些 CLI 会混入提示行：从第一个 '{' 尝试 raw_decode
    idx = text.find("{")
    while idx >= 0:
        try:
            obj, _ = json.JSONDecoder().raw_decode(text[idx:])
            return obj
        except Exception:
            idx = text.find("{", idx + 1)
    raise AdapterError(f"cannot parse JSON output: {text[:300]}")


def _run_cli(command: str, args: list[str], timeout: float = 120.0,
             extra_env: dict | None = None) -> dict:
    base = _parse_cli(command)
    if not base:
        raise AdapterError("adapter CLI command is empty")
    env = os.environ.copy()
    env["MSYS_NO_PATHCONV"] = "1"
    if extra_env:
        env.update(extra_env)
    run_kwargs = {
        "capture_output": True, "text": True,
        "encoding": "utf-8", "errors": "replace", "timeout": timeout, "env": env,
    }
    if os.name == "nt":
        run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        startupinfo = subprocess.STARTUPINFO()
        startupinfo.dwFlags |= getattr(subprocess, "STARTF_USESHOWWINDOW", 0)
        startupinfo.wShowWindow = getattr(subprocess, "SW_HIDE", 0)
        run_kwargs["startupinfo"] = startupinfo
    try:
        proc = subprocess.run(base + list(args), **run_kwargs)
    except Exception as e:
        raise AdapterError(f"run CLI failed: {e}") from e
    stdout = proc.stdout or ""
    stderr = proc.stderr or ""
    if proc.returncode != 0:
        raise AdapterError(
            f"CLI exited {proc.returncode}: {(stderr or stdout).strip()[:500]}")
    data = _parse_json_output(stdout)
    if isinstance(data, dict) and data.get("ok") is False:
        err = data.get("error")
        if isinstance(err, dict):
            err = err.get("message") or json.dumps(err, ensure_ascii=False)
        raise AdapterError(str(err or "CLI returned ok=false"))
    return data if isinstance(data, dict) else {"data": data}


def _iso_local(dt: datetime) -> str:
    return dt.astimezone().isoformat(timespec="seconds")


def _split_matcher_list(raw, lower: bool = False) -> list[str]:
    out = []
    for part in str(raw or "").split(","):
        token = part.strip()
        if not token:
            continue
        out.append(token.lower() if lower else token)
    return out


class FeishuWorkHubAdapter:
    """飞书适配器：只负责话题聚合管理（触发识别、同话题归并、5 分钟静默关闭、移交）。

    路由规则属于另一层（Topic Router 层，通过 service.submit_closed_topics 移交）；
    适配器不创建工单、不判定 routing_request/ticket_input，也不向主 superagent 发事件。
    """

    name = "feishu"
    _PENDING_KEY = "pending:routing"
    _KNOWN_TOPIC_LIMIT = 500
    _MESSAGE_TOPIC_LIMIT = 5000

    def __init__(self, service, super_id: str, cfg):
        self.service = service
        self.store = service.store
        self.super_id = super_id
        self.cfg = cfg
        self.cli = getattr(cfg, "feishu_adapter_cli", "larkbridge") or "larkbridge"
        self.initial_lookback = float(
            getattr(cfg, "feishu_adapter_initial_lookback_sec", 600.0) or 600.0)
        self.overlap = max(2.0, float(
            getattr(cfg, "feishu_adapter_overlap_sec", 2.0) or 2.0))
        self.ignore_self = bool(getattr(cfg, "feishu_adapter_ignore_self", True))
        ignore_raw = str(getattr(cfg, "feishu_adapter_ignore_names", "workhub") or "")
        self.ignore_names = {x.strip().lower() for x in ignore_raw.split(",") if x.strip()}
        try:
            aggregate_window = float(
                getattr(cfg, "adapter_aggregate_window_sec", 300.0))
        except (TypeError, ValueError):
            aggregate_window = 300.0
        self.aggregate_window = max(0.0, aggregate_window)
        # 话题静默关闭窗口复用 adapter_aggregate_window_sec（默认 5 分钟）
        self.topic_idle_sec = self.aggregate_window
        try:
            dm_idle = float(
                getattr(cfg, "feishu_adapter_dm_session_idle_sec", 1800.0))
        except (TypeError, ValueError):
            dm_idle = 1800.0
        self.dm_session_idle_sec = max(0.0, dm_idle)
        self.urgent_senders = set(_split_matcher_list(
            getattr(cfg, "urgent_senders", ""), lower=False))
        self.urgent_chat_patterns = _split_matcher_list(
            getattr(cfg, "urgent_chat_patterns", ""), lower=True)
        self.urgent_text_patterns = _split_matcher_list(
            getattr(cfg, "urgent_text_patterns",
                    "P0-,【紧急】,【P0】,紧急求助,线上故障"), lower=True)
        self._self_id = ""
        self._status_cache = {"at": 0.0, "data": {}}

    def _get_status(self, force: bool = False) -> dict:
        now = time.time()
        if not force and now - self._status_cache["at"] < 30.0:
            return self._status_cache["data"]
        data = _run_cli(self.cli, ["status", "--json"], timeout=60)
        data = data if isinstance(data, dict) else {}
        self._status_cache = {"at": now, "data": data}
        return data

    def _is_ignored_sender(self, from_id: str, from_name: str) -> bool:
        name = str(from_name or "").strip()
        low = name.lower()
        if not name:
            return False
        if low in self.ignore_names or low in ("workhub", "系统消息", "system"):
            return True
        if low.endswith("bot") or low.endswith("robot") or low.endswith("机器人"):
            return True
        return False

    def _load_cursor(self):
        state = self.store.get_adapter_state(self.name, "cursor:events")
        if isinstance(state, dict) and state.get("since") is not None:
            try:
                return int(state["since"])
            except Exception:
                pass
        return None

    def _save_cursor(self, since: int) -> None:
        self.store.set_adapter_state(self.name, "cursor:events", {
            "since": int(since),
            "last_poll_at": _iso_local(datetime.now().astimezone()),
        })

    def _is_urgent(self, sender: str, chat_name: str, thread_title: str,
                   text: str) -> bool:
        if sender and sender.strip() in self.urgent_senders:
            return True
        chat_blob = f"{chat_name or ''}\n{thread_title or ''}".lower()
        for pattern in self.urgent_chat_patterns:
            if pattern in chat_blob:
                return True
        text_low = (text or "").lower()
        for pattern in self.urgent_text_patterns:
            if pattern in text_low:
                return True
        return False

    # ------------------------------------------------------------------
    # 话题聚合状态（持久化在 adapter_state）
    # ------------------------------------------------------------------
    @staticmethod
    def _empty_state() -> dict:
        return {"version": 3, "topics": {}, "chat_topics": {},
                "dm_sessions": {}, "known_topics": {}, "message_topics": {}}

    @staticmethod
    def _migrate_topic_messages(topic: dict) -> list[dict]:
        messages: list[dict] = []
        for item in topic.get("items") or []:
            if not isinstance(item, dict):
                continue
            result = item.get("result") if isinstance(item.get("result"), dict) else {}
            result = dict(result)
            msg_obj = result.get("message") if isinstance(result.get("message"), dict) else {}
            msg_id = str(msg_obj.get("external_msg_id")
                         or item.get("external_msg_id") or "").strip()
            text = str(item.get("text") or msg_obj.get("text") or "").strip()
            if not msg_id or not text:
                continue
            messages.append({
                "message_id": msg_id,
                "sender": str(item.get("sender") or msg_obj.get("sender") or "feishu"),
                "text": text,
                "thread_id": "",
                "reply_to_id": "",
                "create_time": "",
                "urgent": bool(item.get("urgent")),
                "is_self": False,
                "trigger": "",
            })
        return messages

    def _load_state(self) -> dict:
        raw = self.store.get_adapter_state(self.name, self._PENDING_KEY)
        if not isinstance(raw, dict):
            return self._empty_state()
        if not isinstance(raw.get("topics"), dict):
            state = self._empty_state()
            try:
                window_start = float(raw.get("window_start") or 0.0)
            except (TypeError, ValueError):
                window_start = 0.0
            if window_start <= 0:
                window_start = time.time()
            for item in raw.get("items") or []:
                if not isinstance(item, dict):
                    continue
                result = item.get("result") if isinstance(item.get("result"), dict) else {}
                msg_obj = result.get("message") if isinstance(result.get("message"), dict) else {}
                msg_id = str(msg_obj.get("external_msg_id")
                             or item.get("external_msg_id") or "").strip()
                text = str(item.get("text") or msg_obj.get("text") or "").strip()
                if not msg_id or not text:
                    continue
                key = str(result.get("thread_id") or "") or f"legacy:{msg_id}"
                topic = state["topics"].get(key)
                if topic is None:
                    topic = {
                        "topic_key": key, "external_id": key, "chat_id": "",
                        "chat_name": "", "chat_type": 0, "thread_id": "",
                        "title": "", "trigger": "legacy",
                        "first_at": window_start, "last_active_at": window_start,
                        "urgent": bool(item.get("urgent")), "messages": [],
                    }
                    state["topics"][key] = topic
                topic["messages"].append({
                    "message_id": msg_id,
                    "sender": str(item.get("sender") or msg_obj.get("sender") or "feishu"),
                    "text": text, "thread_id": "", "reply_to_id": "",
                    "create_time": "", "urgent": bool(item.get("urgent")),
                    "is_self": False, "trigger": "",
                })
                state["message_topics"][msg_id] = {
                    "topic_key": key, "chat_id": "", "at": window_start}
                topic["urgent"] = bool(topic.get("urgent") or item.get("urgent"))
            return state
        state = dict(raw)
        for key in ("topics", "chat_topics", "dm_sessions", "known_topics",
                    "message_topics"):
            if not isinstance(state.get(key), dict):
                state[key] = {}
        for topic_key, topic in list(state["topics"].items()):
            if not isinstance(topic, dict):
                state["topics"].pop(topic_key, None)
                continue
            if not isinstance(topic.get("messages"), list):
                topic["messages"] = self._migrate_topic_messages(topic)
                topic.pop("items", None)
                for msg in topic["messages"]:
                    mid = str(msg.get("message_id") or "")
                    if mid and mid not in state["message_topics"]:
                        state["message_topics"][mid] = {
                            "topic_key": topic_key,
                            "chat_id": str(topic.get("chat_id") or ""),
                            "at": float(topic.get("last_active_at") or 0.0),
                        }
        state["version"] = 3
        return state

    def _save_state(self, state: dict) -> None:
        self.store.set_adapter_state(self.name, self._PENDING_KEY, {
            "version": 3,
            "topics": state.get("topics") or {},
            "chat_topics": state.get("chat_topics") or {},
            "dm_sessions": state.get("dm_sessions") or {},
            "known_topics": state.get("known_topics") or {},
            "message_topics": state.get("message_topics") or {},
            "updated_at": _iso_local(datetime.now().astimezone()),
        })

    @staticmethod
    def _is_topic_known(state: dict, topic_key: str) -> bool:
        if not topic_key:
            return False
        return (topic_key in (state.get("topics") or {})
                or topic_key in (state.get("known_topics") or {}))

    @staticmethod
    def _remember_topic(state: dict, topic_key: str, chat_id: str,
                        title: str, trigger: str) -> None:
        known = state.setdefault("known_topics", {})
        now = time.time()
        old = known.get(topic_key) if isinstance(known.get(topic_key), dict) else {}
        known[topic_key] = {
            "chat_id": chat_id,
            "title": title,
            "trigger": trigger or old.get("trigger") or "",
            "opened_at": old.get("opened_at") or now,
            "last_seen_at": now,
        }
        if len(known) > FeishuWorkHubAdapter._KNOWN_TOPIC_LIMIT:
            ordered = sorted(
                known.items(),
                key=lambda kv: float((kv[1] or {}).get("last_seen_at") or 0))
            overflow = len(known) - FeishuWorkHubAdapter._KNOWN_TOPIC_LIMIT
            for key, _value in ordered[:overflow]:
                known.pop(key, None)

    def _remember_message_topic(self, state: dict, message_id: str,
                                topic_key: str, chat_id: str, ts: float) -> None:
        mapping = state.setdefault("message_topics", {})
        mapping[message_id] = {"topic_key": topic_key, "chat_id": chat_id, "at": ts}
        if len(mapping) > self._MESSAGE_TOPIC_LIMIT:
            ordered = sorted(
                mapping.items(),
                key=lambda kv: float((kv[1] or {}).get("at") or 0))
            overflow = len(mapping) - self._MESSAGE_TOPIC_LIMIT
            for key, _value in ordered[:overflow]:
                mapping.pop(key, None)

    @staticmethod
    def _message_topic(state: dict, message_id: str, chat_id: str) -> str:
        entry = (state.get("message_topics") or {}).get(message_id)
        if not isinstance(entry, dict):
            return ""
        ref_chat = str(entry.get("chat_id") or "")
        if chat_id and ref_chat and ref_chat != chat_id:
            return ""
        return str(entry.get("topic_key") or "")

    @staticmethod
    def _has_mention(item: dict, text: str) -> bool:
        texts = item.get("texts")
        if isinstance(texts, list) and texts:
            for token in texts:
                if isinstance(token, str) and token.strip().startswith("@"):
                    return True
            return False
        return "@" in str(text or "")

    def _build_topic_bundle(self, topic_key: str, topic: dict, now: float) -> dict:
        messages = [dict(m) for m in (topic.get("messages") or [])
                    if isinstance(m, dict)]
        channel_ref = {
            "type": "feishu",
            "topic_key": topic_key,
            "chat_id": str(topic.get("chat_id") or ""),
            "chat_name": str(topic.get("chat_name") or ""),
            "trigger": str(topic.get("trigger") or "followup"),
        }
        if topic.get("thread_id"):
            channel_ref["thread_id"] = str(topic.get("thread_id"))
        return {
            "bundle_id": f"{topic_key}:{int(float(topic.get('first_at') or 0) * 1000)}",
            "super_id": self.super_id,
            "source": "feishu",
            "topic_key": topic_key,
            "external_id": topic_key,
            "title": str(topic.get("title") or ""),
            "chat_id": str(topic.get("chat_id") or ""),
            "chat_name": str(topic.get("chat_name") or ""),
            "chat_type": int(topic.get("chat_type") or 0),
            "thread_id": str(topic.get("thread_id") or ""),
            "trigger": str(topic.get("trigger") or "followup"),
            "urgent": bool(topic.get("urgent")),
            "first_at": float(topic.get("first_at") or 0.0),
            "last_active_at": float(topic.get("last_active_at") or 0.0),
            "closed_at": now,
            "channel_ref": channel_ref,
            "messages": messages,
        }

    def _flush_topics(self, stats: dict, state: dict) -> int:
        now = time.time()
        ready: list[tuple[str, dict]] = []
        for key, topic in list((state.get("topics") or {}).items()):
            if not isinstance(topic, dict):
                state["topics"].pop(key, None)
                continue
            messages = [x for x in (topic.get("messages") or []) if isinstance(x, dict)]
            if not messages:
                state["topics"].pop(key, None)
                continue
            try:
                last = float(topic.get("last_active_at") or 0.0)
            except (TypeError, ValueError):
                last = 0.0
            is_urgent = bool(topic.get("urgent"))
            if (not is_urgent and self.topic_idle_sec > 0
                    and now - last < self.topic_idle_sec):
                continue
            ready.append((key, topic))
        if not ready:
            return 0
        bundles = [self._build_topic_bundle(key, topic, now) for key, topic in ready]
        self.service.submit_closed_topics(self.super_id, bundles)
        closed_keys = {key for key, _ in ready}
        handed_messages = 0
        for key, topic in ready:
            state["topics"].pop(key, None)
            handed_messages += len(topic.get("messages") or [])
        for cid, ck in list((state.get("chat_topics") or {}).items()):
            if ck in closed_keys and ck not in state["topics"]:
                state["chat_topics"].pop(cid, None)
        self._save_state(state)
        stats["flushed"] = int(stats.get("flushed") or 0) + handed_messages
        return len(ready)

    # ------------------------------------------------------------------
    # 消息 -> 话题规整
    # ------------------------------------------------------------------
    def _ingest_item(self, item: dict, stats: dict, state: dict) -> None:
        if not isinstance(item, dict):
            return
        if item.get("deleted"):
            return
        if str(item.get("kind") or "") == "system":
            return
        message_id = str(item.get("messageId") or item.get("message_id") or "").strip()
        chat_id = str(item.get("chatId") or item.get("chat_id") or "").strip()
        text = str(item.get("textFull") or item.get("text") or "").strip()
        if not message_id or not chat_id or not text:
            return
        from_id = str(item.get("fromId") or "")
        from_name = str(item.get("fromName") or "")
        chat_name = str(item.get("chatName") or chat_id)
        is_self = bool(self._self_id and from_id == self._self_id)
        if self._is_ignored_sender(from_id, from_name):
            return
        if chat_name.strip().lower() in self.ignore_names:
            return
        try:
            chat_type = int(item.get("chatType") or 2)
        except (TypeError, ValueError):
            chat_type = 2
        is_dm = chat_type == 1
        thread_id = str(item.get("threadId") or "").strip()
        reply_to_id = str(item.get("replyToId") or "").strip()
        is_at_me = bool(item.get("isAtMe"))
        has_mention = self._has_mention(item, text)
        if is_self and not is_dm and not has_mention and self.ignore_self:
            return
        existing_entry = (state.get("message_topics") or {}).get(message_id)
        if isinstance(existing_entry, dict):
            stats["messages"] = int(stats.get("messages") or 0) + 1
            stats["duplicates"] = int(stats.get("duplicates") or 0) + 1
            return
        sender = from_name or from_id or "feishu"
        if thread_id and not is_dm:
            thread_title = f"{chat_name} · {thread_id}"
        else:
            thread_title = chat_name
        urgent = (not is_self) and self._is_urgent(
            sender, chat_name, thread_title, text)
        trigger = ""
        if is_dm:
            trigger = "dm"
        elif is_at_me:
            trigger = "at_me"
        elif is_self and has_mention:
            trigger = "self_at"
        elif urgent:
            trigger = "urgent"

        explicit_key = ""
        if thread_id:
            explicit_key = f"{chat_id}:{thread_id}"
        elif reply_to_id:
            candidate = self._message_topic(state, reply_to_id, chat_id)
            if candidate:
                explicit_key = candidate
        explicit_bound = bool(thread_id or reply_to_id)
        now = time.time()
        topic_key = ""
        if is_dm:
            session = state["dm_sessions"].get(chat_id)
            session_key = ""
            if isinstance(session, dict):
                try:
                    session_last = float(session.get("last_active_at") or 0.0)
                except (TypeError, ValueError):
                    session_last = 0.0
                if (self.dm_session_idle_sec <= 0
                        or now - session_last <= self.dm_session_idle_sec):
                    session_key = str(session.get("topic_key") or "")
            if explicit_key and not session_key:
                if self._is_topic_known(state, explicit_key) or trigger:
                    topic_key = explicit_key
            elif session_key and (not explicit_key or explicit_key == session_key):
                topic_key = session_key
            elif explicit_key and (self._is_topic_known(state, explicit_key) or trigger):
                topic_key = explicit_key
            elif trigger:
                topic_key = f"{chat_id}:{message_id}"
        else:
            if explicit_key and (self._is_topic_known(state, explicit_key) or trigger):
                topic_key = explicit_key
            elif explicit_key and not trigger:
                topic_key = ""
            else:
                open_key = str(state["chat_topics"].get(chat_id) or "")
                open_topic = state["topics"].get(open_key) if open_key else None
                if trigger:
                    if open_topic is not None:
                        topic_key = open_key
                    else:
                        topic_key = f"{chat_id}:{message_id}"
                elif not explicit_bound and open_topic is not None:
                    topic_key = open_key
        if not topic_key:
            stats["ignored"] = int(stats.get("ignored") or 0) + 1
            return

        topic = state["topics"].get(topic_key)
        if topic is None:
            topic = {
                "topic_key": topic_key, "external_id": topic_key,
                "chat_id": chat_id, "chat_name": chat_name,
                "chat_type": chat_type, "thread_id": thread_id,
                "title": thread_title, "trigger": trigger or "followup",
                "first_at": now, "last_active_at": now,
                "urgent": bool(urgent), "messages": [],
            }
            state["topics"][topic_key] = topic
        else:
            topic["last_active_at"] = now
            topic["urgent"] = bool(topic.get("urgent") or urgent)
            if trigger and not topic.get("trigger"):
                topic["trigger"] = trigger
        topic["messages"].append({
            "message_id": message_id,
            "sender": sender,
            "from_id": from_id,
            "from_name": from_name,
            "text": text,
            "thread_id": thread_id,
            "reply_to_id": reply_to_id,
            "create_time": item.get("createTime") or "",
            "urgent": urgent,
            "is_self": is_self,
            "trigger": trigger,
        })
        state["chat_topics"][chat_id] = topic_key
        if is_dm:
            state["dm_sessions"][chat_id] = {
                "topic_key": topic_key, "last_active_at": now}
        if trigger or topic_key in (state.get("known_topics") or {}):
            self._remember_topic(state, topic_key, chat_id, thread_title,
                                 trigger or topic.get("trigger") or "followup")
        self._remember_message_topic(state, message_id, topic_key, chat_id, now)
        stats["messages"] = int(stats.get("messages") or 0) + 1
        if urgent:
            stats["urgent"] = int(stats.get("urgent") or 0) + 1

    def _poll_events(self, stats: dict, state: dict) -> int:
        status = self._get_status()
        consent = status.get("consent") if isinstance(status.get("consent"), dict) else {}
        if status.get("consentRequired") or not consent.get("accepted", False):
            raise AdapterError(
                "Lark Bridge 未启用：请在 WorkHub → LinkAgent → Lark Bridge 确认只读说明并点击启用")
        if status.get("logged_in") is False:
            raise AdapterError("飞书未运行/未登录，Lark Bridge 暂不可读")
        self._self_id = str(status.get("selfId") or "")
        now_s = int(time.time())
        saved = self._load_cursor()
        if saved is None:
            since = max(0, now_s - int(self.initial_lookback))
        else:
            since = max(0, int(saved) - int(self.overlap))
        next_since = since
        for _ in range(100):
            res = _run_cli(self.cli, [
                "events", "--since", str(int(since)), "--limit", "200", "--json",
            ], timeout=120)
            payload = res.get("data") if isinstance(res.get("data"), dict) else res
            items = payload.get("items") or payload.get("messages") or []
            has_more = bool(payload.get("hasMore") or payload.get("has_more"))
            page_next_raw = payload.get("nextSince")
            if page_next_raw is None:
                page_next_raw = payload.get("next_since")
            try:
                page_next = int(page_next_raw) if page_next_raw is not None else int(next_since)
            except Exception:
                page_next = int(next_since)
            for item in items:
                self._ingest_item(item, stats, state)
            if page_next > next_since:
                next_since = page_next
            if not has_more or not items or page_next <= since:
                break
            since = page_next
        self._save_cursor(next_since)
        return next_since

    def poll_once(self) -> dict:
        stats = {"mode": "larkbridge", "messages": 0, "duplicates": 0,
                 "ignored": 0, "urgent": 0, "flushed": 0, "topics": 0,
                 "errors": []}
        state = self._load_state()
        try:
            self._poll_events(stats, state)
        except Exception as e:
            stats["errors"].append({"stage": "events", "error": str(e)})
            logger.warning("feishu larkbridge poll failed: %s", e)
        try:
            self._flush_topics(stats, state)
        except Exception as e:
            stats["errors"].append({"stage": "flush", "error": str(e)})
            logger.warning("feishu larkbridge flush failed: %s", e)
        try:
            self._save_state(state)
        except Exception as e:
            stats["errors"].append({"stage": "save", "error": str(e)})
            logger.warning("feishu larkbridge save state failed: %s", e)
        pending_count = sum(
            len(t.get("messages") or [])
            for t in (state.get("topics") or {}).values()
            if isinstance(t, dict))
        stats["topics"] = len(state.get("topics") or {})
        self.store.set_adapter_state(self.name, "__status__", {
            "mode": "larkbridge",
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "messages": stats["messages"],
            "duplicates": stats["duplicates"],
            "ignored": stats["ignored"],
            "urgent": stats["urgent"],
            "flushed": stats["flushed"],
            "pending": pending_count,
            "topics_open": stats["topics"],
            "errors": len(stats["errors"]),
        })
        return stats


class MeegleAdapter:
    """通过 meegle CLI 轮询“我的待办”工单；新建/节点变化时转成话题消息进入路由。"""

    name = "meegle"

    def __init__(self, service, super_id: str, cfg):
        self.service = service
        self.store = service.store
        self.super_id = super_id
        self.cfg = cfg
        self.cli = getattr(cfg, "meegle_adapter_cli", "meegle") or "meegle"
        self.action = str(getattr(cfg, "meegle_adapter_action", "todo") or "todo")
        self.todo_scope = str(getattr(cfg, "meegle_adapter_todo_scope", "all") or "all")
        self.max_pages = max(1, int(getattr(cfg, "meegle_adapter_max_pages", 10) or 10))
        self.notify_existing = bool(getattr(cfg, "meegle_adapter_notify_existing", False))

    def _fetch_items(self) -> list[dict]:
        collected: list[dict] = []
        total = None
        for page in range(1, self.max_pages + 1):
            res = _run_cli(self.cli, [
                "mywork", "todo", "--action", self.action,
                "--todo-scope", self.todo_scope, "--page-num", str(page),
            ], timeout=120)
            if isinstance(res.get("data"), dict):
                payload = res["data"]
            else:
                payload = res
            items = payload.get("list")
            if not isinstance(items, list):
                items = []
            if isinstance(payload.get("total"), int):
                total = payload["total"]
            collected.extend([x for x in items if isinstance(x, dict)])
            if not items:
                break
            if total is not None and len(collected) >= total:
                break
            if len(items) < 50:
                break
        return collected

    @staticmethod
    def _group_workitems(items: list[dict]) -> list[dict]:
        grouped: dict[tuple[str, str], dict] = {}
        for item in items:
            wi = item.get("work_item_info") if isinstance(item.get("work_item_info"), dict) else {}
            wid = str(wi.get("work_item_id") or "").strip()
            if not wid:
                continue
            project_key = str(item.get("project_key") or "")
            key = (project_key, wid)
            entry = grouped.get(key)
            node = item.get("node_info") if isinstance(item.get("node_info"), dict) else {}
            node_tuple = (str(node.get("node_name") or ""), str(node.get("node_state_key") or ""))
            if entry is None:
                entry = {
                    "project_key": project_key,
                    "project_name": str(item.get("project_name") or ""),
                    "work_item_id": wid,
                    "name": str(wi.get("work_item_name") or wid),
                    "work_item_type_key": str(wi.get("work_item_type_key") or ""),
                    "nodes": [],
                }
                grouped[key] = entry
            if node_tuple not in entry["nodes"]:
                entry["nodes"].append(node_tuple)
        out = list(grouped.values())
        for entry in out:
            entry["nodes"].sort()
        return out

    @staticmethod
    def _signature(entry: dict) -> str:
        blob = json.dumps({
            "project": entry.get("project_key") or "",
            "id": entry.get("work_item_id") or "",
            "name": entry.get("name") or "",
            "type": entry.get("work_item_type_key") or "",
            "nodes": entry.get("nodes") or [],
        }, ensure_ascii=False, sort_keys=True)
        return hashlib.sha1(blob.encode("utf-8")).hexdigest()

    def poll_once(self) -> dict:
        stats = {"items": 0, "events": 0, "routed": 0, "needs_routing": 0,
                 "duplicates": 0, "baselined": 0, "errors": []}
        try:
            raw_items = self._fetch_items()
        except Exception as e:
            stats["errors"].append({"stage": "fetch", "error": str(e)})
            logger.warning("meegle adapter fetch failed: %s", e)
            return stats
        entries = self._group_workitems(raw_items)
        stats["items"] = len(entries)
        pending_events: list[dict] = []
        for entry in entries:
            project_key = entry["project_key"]
            wid = entry["work_item_id"]
            sig = self._signature(entry)
            key = f"workitem:{project_key}:{wid}"
            old = self.store.get_adapter_state(self.name, key)
            if isinstance(old, dict) and old.get("signature") == sig:
                continue
            if not isinstance(old, dict) and not self.notify_existing:
                # 首次运行只建立基线，不把存量待办全部当新事件
                self.store.set_adapter_state(self.name, key, {
                    "signature": sig, "name": entry["name"],
                    "nodes": [n[0] for n in entry["nodes"]],
                    "baselined_at": _iso_local(datetime.now().astimezone()),
                })
                stats["baselined"] += 1
                continue
            node_names = [n[0] or "-" for n in entry["nodes"]]
            node_text = ", ".join(node_names) if node_names else "-"
            name = entry["name"]
            text = (f"[Meegle] {name}\n"
                    f"项目: {entry.get('project_name') or project_key} | "
                    f"类型: {entry.get('work_item_type_key') or '-'} | "
                    f"节点: {node_text}\n"
                    f"单据ID: {wid} | 空间: {project_key}")
            refs = [{"type": "meegle_workitem", "id": wid, "title": name,
                     "work_item_type": entry.get("work_item_type_key") or "",
                     "project": entry.get("project_name") or project_key}]
            existing_ticket_id = ""
            try:
                existing = self.service.find_tickets_by_external_ref(
                    "meegle_workitem", wid, super_id=self.super_id,
                    include_closed=False)
                if existing:
                    existing_ticket_id = existing[0]["ticket_id"]
            except Exception:
                existing_ticket_id = ""
            external_id = f"workitem:{project_key}:{wid}"
            external_msg_id = f"meegle:{project_key}:{wid}:{sig[:16]}"
            try:
                result = self.service.handle_source_message(
                    super_id=self.super_id, source="meegle",
                    external_id=external_id, title=f"{name} ({wid})",
                    channel_ref={"type": "meegle", "project_key": project_key,
                                 "work_item_id": wid},
                    text=text, sender="meegle",
                    external_msg_id=external_msg_id,
                    ticket_id=existing_ticket_id, external_refs=refs,
                    emit_events=False)
                if not result.get("duplicate"):
                    pending_events.append({
                        "result": result, "source": "meegle", "sender": "meegle",
                        "text": text, "external_msg_id": external_msg_id,
                        "external_refs": refs,
                    })
                stats["events"] += 1
                if result.get("duplicate"):
                    stats["duplicates"] += 1
                elif result.get("disposition") == "routed":
                    stats["routed"] += 1
                elif result.get("disposition") == "needs_routing":
                    stats["needs_routing"] += 1
                self.store.set_adapter_state(self.name, key, {
                    "signature": sig, "name": name, "nodes": node_names,
                    "last_event_at": _iso_local(datetime.now().astimezone()),
                })
            except Exception as e:
                stats["errors"].append({"work_item_id": wid, "error": str(e)})
                logger.warning("meegle adapter ingest failed (%s): %s", wid, e)
        if pending_events:
            try:
                self.service.emit_source_events(self.super_id, pending_events)
            except Exception as e:
                stats["errors"].append({"stage": "events", "error": str(e)})
                logger.warning("meegle adapter emit events failed: %s", e)
        self.store.set_adapter_state(self.name, "__status__", {
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "items": stats["items"], "events": stats["events"],
            "routed": stats["routed"], "needs_routing": stats["needs_routing"],
            "baselined": stats["baselined"], "errors": len(stats["errors"]),
        })
        return stats


def start_adapter_threads(service) -> list:
    """按配置启动适配器后台轮询线程（由 SuperagentService.start() 调用）。

    superagent 在线程内按轮次惰性解析：daemon 启动时还没有 superagent 也不会永久禁用适配器，
    等 promote/create 后下一次轮询自动绑定并开始工作。
    """
    import threading

    cfg = service.cfg
    threads = []

    def _resolve_super(configured: str, env_key: str) -> str:
        sid = (configured or os.environ.get(env_key, "").strip()
               or os.environ.get("SUPERAGENT_ADAPTER_SUPER_ID", "").strip())
        if sid:
            return service._require_super(sid)["super_id"]
        try:
            return service._require_super(None)["super_id"]
        except Exception:
            supers = service.store.list_supers()
            if not supers:
                raise
            # 多个 superagent 时默认绑定到最新创建的那个，可用环境变量显式指定
            return supers[-1]["super_id"]

    def _start_loop(name: str, adapter_cls, enabled: bool, configured: str,
                    env_key: str, interval_attr: str, default_interval: float,
                    min_interval: float, attr_name: str):
        if not enabled:
            return None
        holder = {"sid": "", "adapter": None}

        def _loop():
            while not service._stop_event.is_set():
                try:
                    super_id = _resolve_super(configured, env_key)
                except Exception as e:
                    logger.warning("%s adapter waiting for a superagent: %s", name, e)
                    service._stop_event.wait(max(min_interval, 5.0))
                    continue
                try:
                    if holder["adapter"] is None or holder["sid"] != super_id:
                        adapter = adapter_cls(service, super_id, cfg)
                        holder["adapter"] = adapter
                        holder["sid"] = super_id
                        setattr(service, attr_name, adapter)
                    holder["adapter"].poll_once()
                except Exception:
                    logger.exception("%s adapter poll failed", name)
                interval = max(min_interval, float(
                    getattr(cfg, interval_attr, default_interval) or default_interval))
                service._stop_event.wait(interval)

        t = threading.Thread(target=_loop, daemon=True, name=f"adapter-{name}")
        t.start()
        return t

    for name, cls, enabled, configured, env_key, interval_attr, default_interval, \
            min_interval, attr_name in (
        ("feishu", FeishuWorkHubAdapter,
         getattr(cfg, "feishu_adapter_enabled", False),
         getattr(cfg, "feishu_adapter_super_id", ""), "SUPERAGENT_FEISHU_SUPER_ID",
         "feishu_adapter_poll_interval_sec", 60.0, 1.0, "_feishu_adapter"),
        ("meegle", MeegleAdapter,
         getattr(cfg, "meegle_adapter_enabled", False),
         getattr(cfg, "meegle_adapter_super_id", ""), "SUPERAGENT_MEEGLE_SUPER_ID",
         "meegle_adapter_poll_interval_sec", 300.0, 5.0, "_meegle_adapter"),
    ):
        t = _start_loop(name, cls, enabled, configured, env_key, interval_attr,
                        default_interval, min_interval, attr_name)
        if t is not None:
            threads.append(t)
    return threads
