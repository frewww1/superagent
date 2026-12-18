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
    """通过 WorkHub 的 larkbridge（本机只读飞书消息库）拉取所有会话的新消息。"""

    name = "feishu"
    _PENDING_KEY = "pending:routing"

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
        self.urgent_senders = set(_split_matcher_list(
            getattr(cfg, "urgent_senders", "Arks平台"), lower=False))
        self.urgent_chat_patterns = _split_matcher_list(
            getattr(cfg, "urgent_chat_patterns", "日志告警"), lower=True)
        self.urgent_text_patterns = _split_matcher_list(
            getattr(cfg, "urgent_text_patterns",
                    "P0-,P1-,【紧急】,【P0】,【P1】,紧急求助,线上故障"), lower=True)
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
        fid = str(from_id or "").strip()
        name = str(from_name or "").strip()
        low = name.lower()
        if self.ignore_self and fid and self._self_id and fid == self._self_id:
            return True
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

    def _load_pending(self) -> dict:
        state = self.store.get_adapter_state(self.name, self._PENDING_KEY)
        if not isinstance(state, dict):
            return {"window_start": 0.0, "items": []}
        items = state.get("items")
        if not isinstance(items, list):
            items = []
        try:
            window_start = float(state.get("window_start") or 0.0)
        except (TypeError, ValueError):
            window_start = 0.0
        return {"window_start": window_start,
                "items": [x for x in items if isinstance(x, dict)]}

    def _save_pending(self, state: dict) -> None:
        self.store.set_adapter_state(self.name, self._PENDING_KEY, {
            "window_start": float(state.get("window_start") or 0.0),
            "items": [x for x in (state.get("items") or [])
                      if isinstance(x, dict)],
            "updated_at": _iso_local(datetime.now().astimezone()),
        })

    @staticmethod
    def _item_msg_id(item: dict) -> str:
        result = item.get("result") if isinstance(item.get("result"), dict) else {}
        msg = result.get("message") if isinstance(result.get("message"), dict) else {}
        return str(msg.get("external_msg_id") or item.get("external_msg_id") or "")

    def _queue_pending(self, items: list[dict]) -> int:
        if not items:
            return 0
        state = self._load_pending()
        existing = state["items"]
        seen = {self._item_msg_id(x) for x in existing if self._item_msg_id(x)}
        added = 0
        for item in items:
            if not isinstance(item, dict):
                continue
            msg_id = self._item_msg_id(item)
            if msg_id and msg_id in seen:
                continue
            existing.append(item)
            if msg_id:
                seen.add(msg_id)
            added += 1
        if not added:
            return 0
        if not state.get("window_start") or state["window_start"] <= 0:
            state["window_start"] = time.time()
        self._save_pending(state)
        return added

    def _flush_pending(self, stats: dict) -> int:
        state = self._load_pending()
        items = state["items"]
        if not items:
            return 0
        now = time.time()
        window_start = float(state.get("window_start") or 0.0)
        if (window_start > 0 and self.aggregate_window > 0
                and now - window_start < self.aggregate_window):
            return 0
        had_routed = any(
            isinstance(item.get("result"), dict)
            and item["result"].get("disposition") == "routed"
            for item in items)
        self.service.emit_source_events(self.super_id, items)
        self._save_pending({"window_start": 0.0, "items": []})
        if had_routed:
            # 缓冲已清空后再唤醒一次，确保 dispatcher 不会因仍看到 pending hold 而跳过
            self.service._wake_dispatcher()
        stats["flushed"] = int(stats.get("flushed") or 0) + len(items)
        return len(items)

    def _ingest_item(self, item: dict, stats: dict,
                     pending_events: list[dict]) -> None:
        if not isinstance(item, dict):
            return
        if item.get("deleted"):
            return
        if str(item.get("kind") or "") == "system":
            return
        from_id = str(item.get("fromId") or "")
        from_name = str(item.get("fromName") or "")
        if self._is_ignored_sender(from_id, from_name):
            return
        message_id = str(item.get("messageId") or item.get("message_id") or "").strip()
        chat_id = str(item.get("chatId") or item.get("chat_id") or "").strip()
        text = str(item.get("textFull") or item.get("text") or "").strip()
        if not message_id or not chat_id or not text:
            return
        chat_name = str(item.get("chatName") or chat_id)
        thread_id = str(item.get("threadId") or "").strip()
        if thread_id:
            external_id = f"{chat_id}:{thread_id}"
            thread_title = f"{chat_name} · {thread_id}"
        else:
            external_id = chat_id
            thread_title = chat_name
        channel_ref = {
            "type": "feishu",
            "chat_id": chat_id,
            "chat_name": chat_name,
            "message_id": message_id,
        }
        if thread_id:
            channel_ref["thread_id"] = thread_id
        sender = from_name or from_id or "feishu"
        urgent = self._is_urgent(sender, chat_name, thread_title, text)
        try:
            result = self.service.handle_source_message(
                super_id=self.super_id, source="feishu",
                external_id=external_id, title=thread_title,
                channel_ref=channel_ref, text=text,
                sender=sender,
                external_msg_id=message_id, emit_events=False,
                urgent=urgent, defer_dispatch=not urgent)
            if not result.get("duplicate"):
                disposition = str(result.get("disposition") or "")
                if disposition == "needs_routing":
                    kind = "routing_request"
                else:
                    ticket = (result.get("ticket")
                              if isinstance(result.get("ticket"), dict) else {})
                    policy = str(ticket.get("dispatch_policy") or "")
                    status = str(ticket.get("status") or "")
                    kind = ("ticket_attention" if policy == "confirm"
                            and status in ("waiting_human", "open")
                            else "ticket_input")
                pending_events.append({
                    "kind": kind,
                    "result": result, "source": "feishu", "sender": sender,
                    "text": text, "external_msg_id": message_id,
                    "external_refs": None, "urgent": urgent,
                })
                if urgent:
                    stats["urgent"] = int(stats.get("urgent") or 0) + 1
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

    def _poll_events(self, stats: dict) -> int:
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
        pending_events: list[dict] = []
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
                self._ingest_item(item, stats, pending_events)
            if page_next > next_since:
                next_since = page_next
            if not has_more or not items or page_next <= since:
                break
            since = page_next
        if pending_events:
            self._dispatch_pending_events(pending_events, stats)
        self._save_cursor(next_since)
        return next_since

    def _dispatch_pending_events(self, pending_events: list[dict],
                                 stats: dict) -> None:
        urgent_items: list[dict] = []
        normal_items: list[dict] = []
        for item in pending_events:
            if not isinstance(item, dict):
                continue
            result = item.get("result") if isinstance(item.get("result"), dict) else {}
            if result.get("duplicate"):
                continue
            if item.get("urgent"):
                urgent_items.append(item)
            else:
                normal_items.append(item)
        if urgent_items:
            self.service.emit_source_events(self.super_id, urgent_items, urgent=True)
        if normal_items:
            self._queue_pending(normal_items)

    def poll_once(self) -> dict:
        stats = {"mode": "larkbridge", "messages": 0, "routed": 0,
                 "needs_routing": 0, "duplicates": 0, "urgent": 0,
                 "flushed": 0, "errors": []}
        try:
            self._poll_events(stats)
        except Exception as e:
            stats["errors"].append({"stage": "events", "error": str(e)})
            logger.warning("feishu larkbridge poll failed: %s", e)
        try:
            self._flush_pending(stats)
        except Exception as e:
            stats["errors"].append({"stage": "flush", "error": str(e)})
            logger.warning("feishu larkbridge flush pending failed: %s", e)
        pending_count = len(self._load_pending()["items"])
        self.store.set_adapter_state(self.name, "__status__", {
            "mode": "larkbridge",
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "messages": stats["messages"], "routed": stats["routed"],
            "needs_routing": stats["needs_routing"],
            "duplicates": stats["duplicates"], "urgent": stats["urgent"],
            "flushed": stats["flushed"], "pending": pending_count,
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
