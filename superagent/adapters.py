"""通用 Source 适配器（轮询式）：外部渠道消息/单据 → superagent 话题/工单。

设计约定（与 router/dispatcher 分工一致）：
- 适配器只做“取数、协议解析、游标、去重、归一化成话题消息”，不做语义归因；
- 通过 service.handle_source_message 进入话题/工单路由；
- 外部语义研判（needs_routing）由事件唤醒 Superagent 完成；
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
    try:
        proc = subprocess.run(
            base + list(args), capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=timeout, env=env)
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


class FeishuWorkHubAdapter:
    """通过 WorkHub 的 larkcli-plus（用户身份）轮询所有会话（群聊 + 私聊）的新消息。"""

    name = "feishu"

    def __init__(self, service, super_id: str, cfg):
        self.service = service
        self.store = service.store
        self.super_id = super_id
        self.cfg = cfg
        self.cli = getattr(cfg, "feishu_adapter_cli", "larkcli-plus") or "larkcli-plus"
        self.initial_lookback = float(
            getattr(cfg, "feishu_adapter_initial_lookback_sec", 600.0) or 600.0)
        self.overlap = max(0.0, float(getattr(cfg, "feishu_adapter_overlap_sec", 120.0) or 0.0))
        self.chat_refresh_sec = float(
            getattr(cfg, "feishu_adapter_chat_refresh_sec", 600.0) or 600.0)
        self.ignore_self = bool(getattr(cfg, "feishu_adapter_ignore_self", True))
        self.max_chats = int(getattr(cfg, "feishu_adapter_max_chats", 0) or 0)
        self.mode = str(getattr(cfg, "feishu_adapter_mode", "search") or "search").strip().lower()
        if self.mode not in ("search", "chats"):
            self.mode = "search"
        self._chats: list[dict] = []
        self._chats_at = 0.0
        self._self_open_id: str | None = None

    def _get_self_open_id(self) -> str:
        if self._self_open_id is not None:
            return self._self_open_id
        try:
            data = _run_cli(self.cli, ["whoami"], timeout=60)
            on_behalf = data.get("onBehalfOf") if isinstance(data.get("onBehalfOf"), dict) else {}
            self._self_open_id = str(on_behalf.get("openId") or "").strip()
        except Exception as e:
            logger.warning("feishu adapter whoami failed: %s", e)
            self._self_open_id = ""
        return self._self_open_id

    def list_chats(self, force: bool = False) -> list[dict]:
        now = time.time()
        if not force and self._chats and now - self._chats_at < self.chat_refresh_sec:
            return self._chats
        chats: list[dict] = []
        token = ""
        seen_tokens = set()
        for _ in range(50):
            args = ["im", "+chat-list", "--types=group,p2p", "--sort", "active_time",
                    "--page-size", "100", "--format", "json"]
            if token:
                args += ["--page-token", token]
            res = _run_cli(self.cli, args, timeout=120)
            data = res.get("data") if isinstance(res.get("data"), dict) else res
            page = data.get("chats") or []
            chats.extend([c for c in page if isinstance(c, dict) and c.get("chat_id")])
            if self.max_chats and len(chats) >= self.max_chats:
                chats = chats[:self.max_chats]
                break
            token = str(data.get("page_token") or "")
            if not data.get("has_more") or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
        self._chats = chats
        self._chats_at = now
        return chats

    def _cursor(self, chat_id: str):
        key = f"cursor:{chat_id}"
        state = self.store.get_adapter_state(self.name, key)
        return state if isinstance(state, dict) else {}

    def _set_cursor(self, chat_id: str, end_dt: datetime, chat: dict, processed: int):
        key = f"cursor:{chat_id}"
        self.store.set_adapter_state(self.name, key, {
            "last_end": _iso_local(end_dt),
            "chat_id": chat_id,
            "chat_name": chat.get("name") or "",
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "processed": processed,
        })

    def _list_chat_messages(self, chat_id: str, start_dt: datetime,
                            end_dt: datetime) -> list[dict]:
        messages: list[dict] = []
        token = ""
        seen_tokens = set()
        for _ in range(50):
            args = ["im", "+chat-messages-list", "--chat-id", chat_id,
                    "--start", _iso_local(start_dt), "--end", _iso_local(end_dt),
                    "--order", "asc", "--page-size", "50", "--no-reactions",
                    "--format", "json"]
            if token:
                args += ["--page-token", token]
            res = _run_cli(self.cli, args, timeout=120)
            data = res.get("data") if isinstance(res.get("data"), dict) else res
            page = data.get("messages") or []
            messages.extend([m for m in page if isinstance(m, dict)])
            token = str(data.get("page_token") or "")
            if not data.get("has_more") or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
        return messages

    def poll_chat(self, chat: dict, stats: dict) -> int:
        chat_id = str(chat.get("chat_id") or "")
        chat_name = str(chat.get("name") or chat_id)
        now = datetime.now().astimezone()
        cursor = self._cursor(chat_id)
        last_end_raw = cursor.get("last_end") or ""
        try:
            last_end = datetime.fromisoformat(last_end_raw) if last_end_raw else None
        except Exception:
            last_end = None
        if last_end is None:
            start_dt = now - timedelta(seconds=self.initial_lookback)
        else:
            start_dt = last_end - timedelta(seconds=self.overlap)
        if start_dt >= now:
            start_dt = now - timedelta(seconds=max(1.0, self.overlap))
        messages = self._list_chat_messages(chat_id, start_dt, now)
        processed = 0
        self_open_id = self._get_self_open_id() if self.ignore_self else ""
        for msg in messages:
            if msg.get("deleted"):
                continue
            sender = msg.get("sender") if isinstance(msg.get("sender"), dict) else {}
            sender_type = str(sender.get("sender_type") or "user")
            if sender_type != "user" or sender.get("is_agent"):
                continue
            sender_id = str(sender.get("id") or "")
            if self.ignore_self and self_open_id and sender_id == self_open_id:
                continue
            message_id = str(msg.get("message_id") or "").strip()
            text = str(msg.get("content") or "").strip()
            if not message_id or not text:
                continue
            thread_ref = str(msg.get("thread_id") or msg.get("root_id")
                             or msg.get("parent_id") or "").strip()
            if thread_ref:
                external_id = f"{chat_id}:{thread_ref}"
                thread_title = f"{chat_name} · {thread_ref}"
            else:
                external_id = chat_id
                thread_title = chat_name
            channel_ref = {
                "type": "feishu",
                "chat_id": chat_id,
                "chat_name": chat_name,
                "message_id": message_id,
            }
            if thread_ref:
                channel_ref["thread_root"] = thread_ref
            sender_name = str(sender.get("name") or sender_id or "feishu")
            try:
                result = self.service.handle_source_message(
                    super_id=self.super_id, source="feishu",
                    external_id=external_id, title=thread_title,
                    channel_ref=channel_ref, text=text, sender=sender_name,
                    external_msg_id=message_id)
                processed += 1
                if result.get("duplicate"):
                    stats["duplicates"] += 1
                elif result.get("disposition") == "routed":
                    stats["routed"] += 1
                elif result.get("disposition") == "needs_routing":
                    stats["needs_routing"] += 1
            except Exception as e:
                stats["errors"].append({"chat_id": chat_id, "message_id": message_id,
                                        "error": str(e)})
                logger.warning("feishu adapter ingest failed (%s/%s): %s",
                               chat_id, message_id, e)
        self._set_cursor(chat_id, now, chat, processed)
        return processed

    def _list_search_messages(self, start_dt: datetime, end_dt: datetime) -> list[dict]:
        messages: list[dict] = []
        token = ""
        seen_tokens = set()
        for _ in range(100):
            args = ["im", "+messages-search", "--start", _iso_local(start_dt),
                    "--end", _iso_local(end_dt), "--page-size", "50", "--format", "json"]
            if token:
                args += ["--page-token", token]
            res = _run_cli(self.cli, args, timeout=120)
            data = res.get("data") if isinstance(res.get("data"), dict) else res
            page = data.get("messages") or []
            messages.extend([m for m in page if isinstance(m, dict)])
            token = str(data.get("page_token") or "")
            if not data.get("has_more") or not token or token in seen_tokens:
                break
            seen_tokens.add(token)
        return messages

    def poll_search(self, stats: dict) -> None:
        cursor_key = "cursor:search"
        state = self.store.get_adapter_state(self.name, cursor_key)
        now = datetime.now().astimezone()
        last_end = None
        if isinstance(state, dict) and state.get("last_end"):
            try:
                last_end = datetime.fromisoformat(str(state["last_end"]))
            except Exception:
                last_end = None
        if last_end is None:
            start_dt = now - timedelta(seconds=self.initial_lookback)
        else:
            start_dt = last_end - timedelta(seconds=self.overlap)
        if start_dt >= now:
            start_dt = now - timedelta(seconds=max(1.0, self.overlap))
        messages = self._list_search_messages(start_dt, now)
        self_open_id = self._get_self_open_id() if self.ignore_self else ""
        for msg in messages:
            if msg.get("deleted"):
                continue
            sender = msg.get("sender") if isinstance(msg.get("sender"), dict) else {}
            if str(sender.get("sender_type") or "user") != "user" or sender.get("is_agent"):
                continue
            sender_id = str(sender.get("id") or "")
            if self.ignore_self and self_open_id and sender_id == self_open_id:
                continue
            message_id = str(msg.get("message_id") or "").strip()
            text = str(msg.get("content") or "").strip()
            chat_id = str(msg.get("chat_id") or "").strip()
            if not message_id or not text or not chat_id:
                continue
            thread_ref = str(msg.get("thread_id") or msg.get("root_id")
                             or msg.get("parent_id") or "").strip()
            if thread_ref:
                external_id = f"{chat_id}:{thread_ref}"
            else:
                external_id = chat_id
            channel_ref = {
                "type": "feishu",
                "chat_id": chat_id,
                "message_id": message_id,
                "chat_type": str(msg.get("chat_type") or ""),
            }
            if thread_ref:
                channel_ref["thread_root"] = thread_ref
            sender_name = str(sender.get("name") or sender_id or "feishu")
            try:
                result = self.service.handle_source_message(
                    super_id=self.super_id, source="feishu",
                    external_id=external_id, title=chat_id,
                    channel_ref=channel_ref, text=text, sender=sender_name,
                    external_msg_id=message_id)
                stats["messages"] += 1
                if result.get("duplicate"):
                    stats["duplicates"] += 1
                elif result.get("disposition") == "routed":
                    stats["routed"] += 1
                elif result.get("disposition") == "needs_routing":
                    stats["needs_routing"] += 1
            except Exception as e:
                stats["errors"].append({"chat_id": chat_id, "message_id": message_id,
                                        "error": str(e)})
                logger.warning("feishu adapter ingest failed (%s/%s): %s",
                               chat_id, message_id, e)
        self.store.set_adapter_state(self.name, cursor_key, {
            "last_end": _iso_local(now),
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "messages": len(messages),
        })

    def poll_once(self) -> dict:
        stats = {"mode": self.mode, "chats": 0, "messages": 0, "routed": 0,
                 "needs_routing": 0, "duplicates": 0, "errors": []}
        if self.mode != "chats":
            try:
                self.poll_search(stats)
            except Exception as e:
                stats["errors"].append({"stage": "search", "error": str(e)})
                logger.warning("feishu adapter search poll failed: %s", e)
        else:
            chats = self.list_chats()
            stats["chats"] = len(chats)
            for chat in chats:
                try:
                    stats["messages"] += self.poll_chat(chat, stats)
                except Exception as e:
                    stats["errors"].append({"chat_id": chat.get("chat_id"), "error": str(e)})
                    logger.warning("feishu adapter poll chat %s failed: %s",
                                   chat.get("chat_id"), e)
        self.store.set_adapter_state(self.name, "__status__", {
            "mode": self.mode,
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "chats": stats["chats"], "messages": stats["messages"],
            "routed": stats["routed"], "needs_routing": stats["needs_routing"],
            "duplicates": stats["duplicates"], "errors": len(stats["errors"]),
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
            try:
                result = self.service.handle_source_message(
                    super_id=self.super_id, source="meegle",
                    external_id=external_id, title=f"{name} ({wid})",
                    channel_ref={"type": "meegle", "project_key": project_key,
                                 "work_item_id": wid},
                    text=text, sender="meegle",
                    external_msg_id=f"meegle:{project_key}:{wid}:{sig[:16]}",
                    ticket_id=existing_ticket_id, external_refs=refs)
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
         "meegle_adapter_poll_interval_sec", 120.0, 5.0, "_meegle_adapter"),
    ):
        t = _start_loop(name, cls, enabled, configured, env_key, interval_attr,
                        default_interval, min_interval, attr_name)
        if t is not None:
            threads.append(t)
    return threads
