"""通用 Source 适配器（轮询式）：外部渠道消息/单据 → 话题/工单。

分层约定：
- 飞书适配器只负责话题聚合管理：取数、游标、去重、触发识别、同话题归并、
  按配置静默关闭，并通过 service.submit_closed_topics 把关闭的话题包移交给下一层；
- 适配器不创建工单、不判定路由事件、不直接唤醒主 superagent；
- 主 Superagent 收到 routing_request 事件后按技能执行话题路由（建单/追加）；
- 工单派发由 daemon 内的 Dispatcher 循环负责，直接交给 worker 执行。
"""
import hashlib
import json
import logging
import os
import re
import shlex
import subprocess
import time
from datetime import datetime, timedelta

from .config import Config
from . import dispatch_bot
from .dispatch_cards import CARD_PREFIX, deliver_dispatch_card, deliver_reaction
from .workhub import DeliveryUnknown, is_confirmation_card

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


def _echo_hash(text: str) -> str:
    norm = " ".join(str(text or "").split())
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()


def _echo_items(store) -> dict:
    state = store.get_adapter_state("outbound", "echo")
    if not isinstance(state, dict):
        return {}
    items = state.get("items")
    return dict(items) if isinstance(items, dict) else {}


def record_outbound_echo(store, text: str, cfg) -> None:
    if not str(text or "").strip():
        return
    ttl = float(getattr(cfg, "outbound_echo_ttl_sec", 600.0) or 600.0)
    now = time.time()
    items = {k: v for k, v in _echo_items(store).items()
             if float(v or 0) > now}
    items[_echo_hash(text)] = now + ttl
    if len(items) > 500:
        keep = sorted(items.items(), key=lambda kv: float(kv[1] or 0))[-500:]
        items = dict(keep)
    store.set_adapter_state("outbound", "echo", {"items": items})


def is_outbound_echo(service, text: str) -> bool:
    try:
        items = _echo_items(service.store)
    except Exception:
        return False
    exp = float(items.get(_echo_hash(text)) or 0)
    return exp > time.time()


def _larkcli_chat_list(cfg) -> list[dict]:
    cli = str(getattr(cfg, "feishu_send_cli", "larkcli-plus") or "larkcli-plus")
    data = _run_cli(cli, [
        "im", "+chat-list", "--types=p2p,group", "--page-all",
        "--page-limit", "10", "--page-size", "100", "--json",
    ], timeout=60)
    payload = data.get("data") if isinstance(data.get("data"), dict) else data
    items = payload.get("items") or payload.get("chats") or []
    return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []


def _load_chat_map(service, cfg, force: bool = False) -> dict:
    store = service.store
    state = store.get_adapter_state("outbound", "chat_map")
    now = time.time()
    if (isinstance(state, dict) and not force
            and now - float(state.get("updated_at") or 0) < 600.0):
        return state
    by_id: dict[str, str] = {}
    by_name: dict[str, list[str]] = {}
    local_chats: dict[str, dict] = {}
    try:
        data = _run_cli(
            getattr(cfg, "feishu_adapter_cli", "larkbridge") or "larkbridge",
            ["chats", "--json"], timeout=30)
        items = data.get("items") or data.get("chats") or []
        for item in items:
            if not isinstance(item, dict):
                continue
            local = str(item.get("chatId") or item.get("chat_id") or "").strip()
            open_id = str(item.get("openChatId") or item.get("open_chat_id") or "").strip()
            name = str(item.get("name") or item.get("chatName") or "").strip()
            if local:
                try:
                    chat_type = int(item.get("type") or item.get("chat_type") or 2)
                except (TypeError, ValueError):
                    chat_type = 2
                try:
                    last_time = int(item.get("lastTime") or item.get("last_time") or 0)
                except (TypeError, ValueError):
                    last_time = 0
                local_chats[local] = {
                    "name": name, "type": chat_type,
                    "last_preview": str(item.get("lastPreview") or item.get("last_preview") or ""),
                    "last_time": last_time, "open_chat_id": open_id,
                }
            if local and open_id:
                by_id[local] = open_id
            if name and open_id:
                by_name.setdefault(name, []).append(open_id)
    except Exception as e:
        logger.debug("load chat map failed: %s", e)
    name_map = {name: ids[0] for name, ids in by_name.items() if len(set(ids)) == 1}
    state = {"updated_at": now, "by_chat_id": by_id, "by_name": name_map,
             "local_chats": local_chats}
    try:
        store.set_adapter_state("outbound", "chat_map", state)
    except Exception:
        pass
    return state


def _resolve_chat_open_id(service, cfg, local_chat: str, chat_name: str) -> str:
    cmap = _load_chat_map(service, cfg)
    by_id = cmap.get("by_chat_id") if isinstance(cmap.get("by_chat_id"), dict) else {}
    by_name = cmap.get("by_name") if isinstance(cmap.get("by_name"), dict) else {}
    if local_chat and by_id.get(local_chat):
        return str(by_id.get(local_chat) or "")
    if chat_name and by_name.get(chat_name):
        return str(by_name.get(chat_name) or "")
    local_chats = cmap.get("local_chats") if isinstance(cmap.get("local_chats"), dict) else {}
    meta = local_chats.get(local_chat) if local_chat else None
    if not isinstance(meta, dict):
        meta = {}
    name = str(chat_name or meta.get("name") or "").strip()
    if not name:
        return ""
    chat_type = int(meta.get("type") or 0)
    try:
        chats = _larkcli_chat_list(cfg)
    except Exception as e:
        logger.warning("feishu chat list resolve failed: %s", e)
        return ""
    candidates: list[dict] = []
    for item in chats:
        if str(item.get("name") or "").strip() != name:
            continue
        cid = str(item.get("chat_id") or item.get("chatId") or "").strip()
        if not cid:
            continue
        mode = str(item.get("chat_mode") or "").strip()
        if chat_type == 1 and mode and mode != "p2p":
            continue
        if chat_type == 2 and mode and mode != "group":
            continue
        candidates.append({"chat_id": cid, "user_id": str(item.get("p2p_target_id") or "")})
    resolved = ""
    if len(candidates) == 1:
        resolved = candidates[0]["chat_id"]
    elif len(candidates) > 1:
        preview = str(meta.get("last_preview") or "").strip()
        last_time = int(meta.get("last_time") or 0)
        matched: list[str] = []
        cli = str(getattr(cfg, "feishu_send_cli", "larkcli-plus") or "larkcli-plus")
        for cand in candidates:
            try:
                data = _run_cli(cli, [
                    "im", "+chat-messages-list", "--chat-id", cand["chat_id"],
                    "--page-size", "1", "--order", "desc", "--json",
                ], timeout=30)
            except Exception:
                continue
            payload = data.get("data") if isinstance(data.get("data"), dict) else data
            messages = payload.get("messages") or payload.get("items") or []
            if not isinstance(messages, list) or not messages:
                continue
            msg = messages[0] if isinstance(messages[0], dict) else {}
            content = str(msg.get("content") or "").strip()
            if not content:
                continue
            if not (preview == content or preview.endswith(content)
                    or preview.endswith(": " + content) or content in preview):
                continue
            ts_raw = str(msg.get("create_time") or "").strip()
            if last_time > 0 and ts_raw:
                try:
                    parsed = datetime.strptime(ts_raw[:16], "%Y-%m-%d %H:%M").timestamp()
                    if abs(parsed - last_time) > 7200:
                        continue
                except ValueError:
                    pass
            matched.append(cand["chat_id"])
        if len(matched) == 1:
            resolved = matched[0]
    if resolved:
        state = dict(cmap)
        state["by_chat_id"] = dict(by_id)
        if local_chat:
            state["by_chat_id"][local_chat] = resolved
        try:
            service.store.set_adapter_state("outbound", "chat_map", state)
        except Exception:
            pass
        return resolved
    logger.warning("feishu chat target unresolved: local=%s name=%s candidates=%d",
                   local_chat, name, len(candidates))
    return ""


AI_REPLY_PREFIX = "【AI回复】"


def _mark_ai_reply(content: str) -> str:
    text = str(content or "")
    if not text.strip():
        return text
    stripped = text.lstrip()
    if stripped.startswith(AI_REPLY_PREFIX) or stripped.startswith("[AI回复]"):
        return text
    return AI_REPLY_PREFIX + text


def _outbound_content(action: dict) -> tuple[str, str]:
    text = str(action.get("text") or "")
    markdown = str(action.get("markdown") or "")
    if markdown:
        return _mark_ai_reply(markdown), "markdown"
    return _mark_ai_reply(text), "text"


def _extract_provider_message_id(data) -> str:
    if isinstance(data, dict):
        for key in ("message_id", "messageId", "msg_id", "msgId"):
            val = data.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        for val in data.values():
            found = _extract_provider_message_id(val)
            if found:
                return found
    elif isinstance(data, list):
        for item in data:
            found = _extract_provider_message_id(item)
            if found:
                return found
    return ""


def _current_dispatch_notice(ticket: dict, action: dict, cfg) -> bool:
    """重试前再检查派发状态和目标。改群后不重放旧群的消息。"""
    chat = cfg.feishu_dispatch_chat_id
    if not chat or action["target"].get("open_chat_id") != chat:
        return False
    latest = next((a for a in reversed(ticket["outbound"]) if a.get("kind") == "dispatch_notice"), {})
    if latest.get("action_id") != action["action_id"]:
        return False
    phase, status = action["phase"], ticket["status"]
    if phase in ("confirm", "deferred"):
        return status == "waiting_human" and ticket["dispatch_policy"] == "confirm"
    if phase == "approved":
        return status == "open" and ticket["dispatch_policy"] == "auto"
    if phase == "manual":
        return status == "open" and ticket["dispatch_policy"] == "manual"
    if phase in ("queued", "failed"):
        return status in ("open", "ready", "failed") and ticket["dispatch_policy"] == "auto"
    if phase == "sent":
        return status not in ("cancelled", "done")
    expected = {"cancelled": "cancelled", "stopped": "cancelled", "closed": "done",
                "done": "done", "ready": "ready", "error": "failed",
                "attention": "waiting_human", "idle": "idle"}
    return phase in expected and expected[phase] == status


def _verify_dispatch_chat(cfg, *, binding=False) -> str:
    """群成员可能变化，发出工单标题前核实只有当前账号。"""
    chat = cfg.feishu_dispatch_chat_id
    if not chat.startswith("oc_"):
        raise AdapterError("无效的工单派发通知群")
    cli = cfg.feishu_send_cli
    identity = _run_cli(cli, ["whoami"], timeout=8)
    owner = (identity.get("onBehalfOf") or {}).get("openId")
    info = _run_cli(cli, ["im", "chats", "get", "--chat-id", chat], timeout=10).get("data") or {}
    bot = None if binding else dispatch_bot.configured(cfg)
    if (not owner or info.get("owner_id") != owner or info.get("chat_type") != "private"
            or info.get("external") is not False or str(info.get("user_count")) != "1"
            or str(info.get("bot_count")) != ("1" if bot or binding else "0")
            or (bot and bot["owner"] != owner)):
        raise AdapterError("派发通知只允许当前账号的私有群和已核验的通知机器人")
    if bot:
        dispatch_bot.verify_member(lambda args, timeout: _run_cli(cli, args, timeout=timeout),
                                   chat, bot["member"])
    return owner


def _send_outbound_action(service, ticket: dict, action: dict, cfg) -> dict:
    target = action.get("target") if isinstance(action.get("target"), dict) else {}
    kind = str(action.get("kind") or "")
    if kind == "dispatch_reaction":
        cli = cfg.feishu_send_cli
        if target.get("channel") == "feishu":
            if target.get("open_chat_id") != cfg.feishu_dispatch_chat_id:
                raise AdapterError("选择原卡所属群已变更")
            owner = _verify_dispatch_chat(cfg)
        else:
            owner = (_run_cli(cli, ["whoami"], timeout=8).get("onBehalfOf") or {}).get("openId")
        return deliver_reaction(ticket, action, cfg, owner,
                                lambda args, timeout: _run_cli(cli, args, timeout=timeout))
    if kind == "dispatch_notice":
        if not cfg.feishu_dispatch_chat_id or target.get("open_chat_id") != cfg.feishu_dispatch_chat_id:
            raise AdapterError("工单通知群已变更")
        return deliver_dispatch_card(
            service.store, cfg, ticket, action["phase"],
            lambda args, timeout: _run_cli(cfg.feishu_send_cli, args, timeout=timeout),
            _extract_provider_message_id, refresh_mid=action.get("refresh_message_id", ""),
            action_id=action.get("action_id", ""))
    if kind == "dispatch_confirm":
        if action.get("delivery_uncertain"):
            raise DeliveryUnknown("上次发送中断，请核实 WorkHub 原卡")
        if not cfg.workhub_cards_enabled:
            raise AdapterError("WorkHub 确认卡已停用")
        return service.workhub.send(ticket, action)
    open_chat = str(target.get("open_chat_id") or "").strip()
    user_id = str(target.get("user_id") or "").strip()
    local_chat = str(target.get("chat_id") or "").strip()
    chat_name = str(target.get("chat_name") or "").strip()
    open_message = str(target.get("open_message_id") or "").strip()
    env_map: dict = {}
    raw_map = os.environ.get("SUPERAGENT_FEISHU_CHAT_MAP", "").strip()
    if raw_map:
        try:
            parsed = json.loads(raw_map)
            if isinstance(parsed, dict):
                env_map = parsed
        except Exception:
            env_map = {}
    if not open_chat and local_chat:
        open_chat = str(env_map.get(local_chat) or "").strip()
    if not open_chat and chat_name:
        open_chat = str(env_map.get(chat_name) or "").strip()
    if not open_chat and not user_id:
        open_chat = _resolve_chat_open_id(service, cfg, local_chat, chat_name)
    if kind == "notify_user":
        if not open_chat and not user_id:
            open_chat = str(getattr(cfg, "feishu_owner_chat_id", "") or "").strip()
            user_id = str(getattr(cfg, "feishu_owner_open_id", "") or "").strip()
    content, content_format = _outbound_content(action)
    flag = "--markdown" if content_format == "markdown" else "--text"
    cli = str(getattr(cfg, "feishu_send_cli", "larkcli-plus") or "larkcli-plus")
    args: list[str] = []
    if open_message:
        args = ["im", "+messages-reply", "--message-id", open_message, flag, content]
        if target.get("reply_in_thread"):
            args.append("--reply-in-thread")
    else:
        if not open_chat and not user_id:
            raise AdapterError("missing feishu send target (open_chat_id/user_id)")
        args = ["im", "+messages-send"]
        if open_chat:
            args += ["--chat-id", open_chat]
        else:
            args += ["--user-id", user_id]
        args += [flag, content]
    idem = str(action.get("idempotency_key") or "").strip()
    if idem:
        args += ["--idempotency-key", idem]
    return _run_cli(cli, args, timeout=30)


def process_outbound_once(service, cfg, now: float | None = None) -> dict:
    """飞书适配器出站轮询：消费工单上的 pending 外发动作，发送并回写状态。"""
    stats = {"sent": 0, "failed": 0, "dead": 0, "cancelled": 0, "errors": []}
    if not getattr(cfg, "outbound_enabled", True):
        return stats
    if cfg.workhub_cards_enabled:
        service.workhub.poll(service.apply_workhub_answer)
        service.mail.reviews.process_card()
    now_ts = float(now if now is not None else time.time())
    max_attempts = max(1, int(getattr(cfg, "outbound_max_attempts", 5) or 5))
    store = service.store
    for _ in range(20):
        claim = store.claim_due_ticket_outbound(now_ts, lease_sec=60.0)
        if not claim:
            break
        tid = str(claim.get("ticket_id") or "")
        ticket = claim.get("ticket") or {}
        action = claim.get("action") or {}
        aid = str(action.get("action_id") or "")
        is_card = action.get("kind") == "dispatch_confirm"
        is_reaction = action.get("kind") == "dispatch_reaction"
        stale_card = is_card and (
            ticket["workhub_card_id"] != aid or (ticket["source"] != "feishu"
            and not (ticket["source"] == "meegle" and action.get("mobile_owner")))
            or ticket["status"] != "waiting_human" or ticket["waiting_on"] != "human"
            or ticket["dispatch_policy"] != "confirm")
        if action.get("kind") == "dispatch_notice":
            skip = "" if _current_dispatch_notice(ticket, action, cfg) else "stale dispatch notice"
        else:
            skip = "stale confirmation" if stale_card else ""
            if ticket["status"] == "cancelled" and not is_reaction:
                skip = "ticket cancelled"
        if skip:
            store.finish_ticket_outbound(tid, aid, status="cancelled", last_error=skip, lease_until=0)
            stats["cancelled"] += 1
            continue
        try:
            if action.get("kind") == "dispatch_notice":
                _verify_dispatch_chat(cfg)
                # 查询成员期间 Worker 可能已经开始工作，避免发送过时的待派发状态。
                current = store.get_ticket(tid)
                if not current or not _current_dispatch_notice(current, action, cfg):
                    store.finish_ticket_outbound(tid, aid, status="cancelled",
                                                 last_error="superseded", lease_until=0)
                    stats["cancelled"] += 1
                    continue
                ticket = current
            data = _send_outbound_action(service, ticket, action, cfg)
        except Exception as e:
            err = str(e)
            attempts = int(action.get("attempts") or 1)
            if attempts >= max_attempts or isinstance(e, DeliveryUnknown):
                store.finish_ticket_outbound(tid, aid, status="dead",
                                             last_error=err[:500], lease_until=0)
                store.add_ticket_history(tid, "outbound_dead",
                                         f"{action.get('kind')} dead: {err[:300]}")
                store.add_event(
                    str(ticket.get("super_id") or ""), None, "outbound_dead",
                    f"飞书外发失败（工单 {tid}）：{err[:300]}",
                    {"ticket_id": tid, "action_id": aid,
                     "kind": action.get("kind"), "error": err[:500]})
                stats["dead"] += 1
            else:
                backoff = min(300.0, 10.0 * (2 ** min(attempts - 1, 4)))
                store.finish_ticket_outbound(
                    tid, aid, status="pending", next_retry_at=now_ts + backoff,
                    lease_until=0, last_error=err[:500])
                store.add_ticket_history(
                    tid, "outbound_failed",
                    f"{action.get('kind')} attempt {attempts}: {err[:300]}")
                stats["failed"] += 1
            stats["errors"].append({"ticket_id": tid, "action_id": aid, "error": err[:300]})
            continue
        msg_id = _extract_provider_message_id(data)
        store.finish_ticket_outbound(
            tid, aid, status="sent", provider_message_id=msg_id,
            lease_until=0, last_error="",
            sent_at=_iso_local(datetime.now().astimezone()),
            **({"reaction_id": data["reaction_id"]} if is_reaction else {}))
        if is_reaction:
            stats["sent"] += 1
            store.add_ticket_history(tid, "outbound_sent", f"dispatch_reaction {action['decision']} msg={msg_id}")
            continue
        raw_echo = str(action.get("markdown") or action.get("text") or "")
        marked_echo, _ = _outbound_content(action)
        if raw_echo and not is_card:
            record_outbound_echo(store, raw_echo, cfg)
        if not is_card and marked_echo and marked_echo != raw_echo:
            record_outbound_echo(store, marked_echo, cfg)
        store.add_ticket_history(tid, "outbound_sent",
                                 f"{action.get('kind')} msg={msg_id}")
        stats["sent"] += 1
    return stats


class FeishuWorkHubAdapter:
    """飞书适配器（取数/过滤/协议解析）：把新消息交给 Topic 层做话题归属管理。

    话题聚合、LLM 归属判定、持久化、按配置静默交主 Superagent、清理都在 Topic 层完成；
    适配器不持有话题状态，也不产生工单/事件。
    """

    name = "feishu"
    _BATCH_KEY = "topic_batch"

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

    @staticmethod
    def _has_mention(item: dict, text: str) -> bool:
        texts = item.get("texts")
        if isinstance(texts, list) and texts:
            for token in texts:
                if isinstance(token, str) and token.strip().startswith("@"):
                    return True
            return False
        return "@" in str(text or "")

    def _normalize_item(self, item: dict) -> dict | None:
        if not isinstance(item, dict):
            return None
        if item.get("deleted") or str(item.get("kind") or "") == "system":
            return None
        message_id = str(item.get("messageId") or item.get("message_id") or "").strip()
        chat_id = str(item.get("chatId") or item.get("chat_id") or "").strip()
        text = str(item.get("textFull") or item.get("text") or "").strip()
        if not message_id or not chat_id or not text:
            return None
        from_id = str(item.get("fromId") or "")
        from_name = str(item.get("fromName") or "")
        chat_name = str(item.get("chatName") or chat_id)
        if CARD_PREFIX in text or re.fullmatch(r'领卡 [0-9a-f]{8}', text):
            return None
        if self._is_ignored_sender(from_id, from_name) or is_confirmation_card(text):
            return None
        if chat_name.strip().lower() in self.ignore_names:
            return None
        try:
            chat_type = int(item.get("chatType") or 2)
        except (TypeError, ValueError):
            chat_type = 2
        is_dm = chat_type == 1
        is_self = bool(self._self_id and from_id == self._self_id)
        if is_self and is_outbound_echo(self.service, text):
            return None
        has_mention = self._has_mention(item, text)
        thread_id = str(item.get("threadId") or "").strip()
        reply_to_id = str(item.get("replyToId") or "").strip()
        is_at_me = bool(item.get("isAtMe"))
        sender = from_name or from_id or "feishu"
        thread_title = chat_name
        urgent = (not is_self) and self._is_urgent(
            sender, chat_name, thread_title, text)
        trigger = ""
        if is_self:
            # 账号本人发给别人的消息只作为上下文，不作为触发触发诉求的 trigger
            if not self.ignore_self:
                if is_dm:
                    trigger = "dm"
                elif has_mention:
                    trigger = "self_at"
        elif is_dm:
            trigger = "dm"
        elif is_at_me:
            trigger = "at_me"
        elif urgent:
            trigger = "urgent"
        try:
            create_time = int(item.get("createTime") or 0)
        except (TypeError, ValueError):
            create_time = 0
        return {
            "message_id": message_id,
            "chat_id": chat_id,
            "chat_name": chat_name,
            "chat_type": chat_type,
            "from_id": from_id,
            "from_name": from_name,
            "sender": sender,
            "text": text,
            "thread_id": thread_id,
            "reply_to_id": reply_to_id,
            "is_at_me": is_at_me,
            "has_mention": has_mention,
            "is_self": is_self,
            "trigger": trigger,
            "urgent": urgent,
            "create_time": create_time,
        }

    def _load_batch(self) -> dict:
        state = self.store.get_adapter_state(self.name, self._BATCH_KEY)
        if not isinstance(state, dict):
            return {"items": [], "first_at": 0.0}
        items = [x for x in (state.get("items") or []) if isinstance(x, dict)]
        try:
            first_at = float(state.get("first_at") or 0.0)
        except (TypeError, ValueError):
            first_at = 0.0
        return {"items": items, "first_at": first_at}

    def _save_batch(self, items: list[dict], first_at: float) -> None:
        self.store.set_adapter_state(self.name, self._BATCH_KEY, {
            "items": [x for x in (items or []) if isinstance(x, dict)],
            "first_at": float(first_at or 0.0),
            "updated_at": _iso_local(datetime.now().astimezone()),
        })

    def _fetch_events(self, stats: dict) -> tuple[int, list[dict]]:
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
        messages: list[dict] = []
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
                msg = self._normalize_item(item)
                if msg is not None:
                    messages.append(msg)
            if page_next > next_since:
                next_since = page_next
            if not has_more or not items or page_next <= since:
                break
            since = page_next
        return next_since, messages

    def poll_once(self) -> dict:
        stats = {"mode": "larkbridge", "messages": 0, "duplicates": 0,
                 "merged": 0, "created": 0, "ignored": 0, "handed": 0,
                 "backfilled": 0, "flushed": 0, "buffered": 0, "errors": []}
        next_since = None
        messages: list[dict] = []
        fetched = False
        try:
            next_since, messages = self._fetch_events(stats)
            fetched = True
        except Exception as e:
            stats["errors"].append({"stage": "events", "error": str(e)})
            logger.warning("feishu larkbridge poll failed: %s", e)
        batch = self._load_batch()
        items = list(batch["items"])
        first_at = float(batch["first_at"] or 0.0)
        if messages:
            try:
                existing_ids = {str(m.get("message_id") or "") for m in items}
                added = 0
                for msg in messages:
                    mid = str(msg.get("message_id") or "")
                    if mid and mid in existing_ids:
                        continue
                    items.append(msg)
                    if mid:
                        existing_ids.add(mid)
                    added += 1
                if added:
                    if not first_at:
                        first_at = time.time()
                    self._save_batch(items, first_at)
                if fetched and next_since is not None:
                    self._save_cursor(next_since)
                fetched = False
            except Exception as e:
                stats["errors"].append({"stage": "batch", "error": str(e)})
                logger.warning("feishu adapter batch save failed: %s", e)
        if fetched and next_since is not None:
            try:
                self._save_cursor(next_since)
            except Exception as e:
                stats["errors"].append({"stage": "cursor", "error": str(e)})
        now = time.time()
        try:
            batch_size = max(1, int(
                getattr(self.cfg, "feishu_topic_batch_size", 20) or 1))
        except (TypeError, ValueError):
            batch_size = 20
        try:
            max_wait = float(
                getattr(self.cfg, "feishu_topic_batch_max_wait_sec", Config.feishu_topic_batch_max_wait_sec) or 0.0)
        except (TypeError, ValueError):
            max_wait = Config.feishu_topic_batch_max_wait_sec
        urgent_any = any(bool(m.get("urgent")) for m in items)
        due = bool(items) and (
            urgent_any or len(items) >= batch_size
            or (max_wait <= 0) or (first_at > 0 and now - first_at >= max_wait))
        try:
            if due:
                res = self.service.process_topic_messages(self.super_id, items)
                for key in ("messages", "duplicates", "merged", "created",
                            "ignored", "handed"):
                    src_key = "received" if key == "messages" else key
                    stats[key] = int(res.get(src_key) or 0)
                stats["backfilled"] = int(res.get("backfilled") or 0)
                for err in res.get("errors") or []:
                    stats["errors"].append(err)
                stats["flushed"] = len(items)
                self._save_batch([], 0.0)
                items = []
                first_at = 0.0
            else:
                # 没有到批次条件也触发一次空消息处理，让静默话题/清理按时推进
                res = self.service.process_topic_messages(self.super_id, [])
                for key in ("duplicates", "handed", "ignored"):
                    if key == "ignored":
                        continue
                    stats[key] = int(res.get(key) or 0)
                for err in res.get("errors") or []:
                    stats["errors"].append(err)
        except Exception as e:
            stats["errors"].append({"stage": "topics", "error": str(e)})
            logger.warning("feishu adapter process_topic_messages failed: %s", e)
        stats["buffered"] = len(items)
        self.store.set_adapter_state(self.name, "__status__", {
            "mode": "larkbridge",
            "last_poll_at": _iso_local(datetime.now().astimezone()),
            "messages": stats["messages"],
            "duplicates": stats["duplicates"],
            "merged": stats["merged"],
            "created": stats["created"],
            "ignored": stats["ignored"],
            "handed": stats["handed"],
            "backfilled": stats["backfilled"],
            "flushed": stats["flushed"],
            "buffered": stats["buffered"],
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


def _mobile_requests(service, cfg):
    """Only request a WorkHub choice. A group message or reaction can never decide a ticket."""
    prefix = cfg.feishu_dispatch_chat_id + ":"
    eligible = {}
    for entry in service.store.list_adapter_state("dispatch_cards"):
        key, card = entry["state_key"], entry["value"]
        if (not key.startswith(prefix) or not isinstance(card, dict) or not card.get("claim")
                or not card.get("message_id")
                or card.get("phase") != "confirm" or not card.get("claim_since")):
            continue
        tid = key[len(prefix):]
        ticket = service.store.get_ticket(tid)
        if (ticket and not ticket.get("workhub_card_id") and ticket["status"] == "waiting_human"
                and ticket["dispatch_policy"] == "confirm"):
            eligible[card["message_id"]] = tid, card
    if not eligible:
        return

    def read(args):
        return _run_cli(cfg.feishu_send_cli, args, timeout=25)["data"]

    chat = cfg.feishu_dispatch_chat_id
    incoming = read(["im", "+chat-messages-list", "--chat-id", chat, "--order", "desc",
                     "--page-size", "50", "--no-reactions"]).get("messages", [])
    candidates = []
    for m in incoming:
        if m.get("chat_id") != chat or m.get("deleted") is not False or m.get("msg_type") != "text":
            continue
        raw = str(m.get("content") or "").strip()
        if raw.startswith("{"):
            try:
                raw = str(json.loads(raw).get("text") or "").strip()
            except (ValueError, AttributeError):
                continue
        sender = m.get("sender") or {}
        pos = str(m.get("message_position") or "")
        if sender.get("sender_type") == "user" and pos.isdecimal() and re.fullmatch(r"领卡 [0-9a-f]{8}", raw):
            candidates.append((sender.get("id"), raw, int(pos)))
    mids = list(eligible)
    for i in range(0, len(mids), 50):
        msgs = read(["im", "+messages-mget", "--message-ids", ",".join(mids[i:i+50])])["messages"]
        for msg in msgs:
            mid = msg.get("message_id")
            if (mid not in eligible or msg.get("deleted") is not False or msg.get("chat_id") != chat
                    or msg.get("msg_type") != "interactive"):
                continue
            tid, card = eligible[mid]
            content = msg.get("content") or ""
            command = "领卡 " + card["claim"]
            if tid not in content or command not in content:
                continue
            position = str(msg.get("message_position") or "")
            matched = [s for s, raw, pos in candidates
                       if raw == command and position.isdecimal() and pos > int(position)]
            if not (matched or msg.get("reactions") or msg.get("reaction_list")):
                continue
            owner = _verify_dispatch_chat(cfg)
            bot = dispatch_bot.configured(cfg) if card.get("bot") else None
            author = msg.get("sender") or {}
            if card.get("bot"):
                if not bot or author.get("id") != bot["sender"] or author.get("sender_type") not in ("app", "bot"):
                    continue
            elif author.get("sender_type") != "user" or author.get("id") != owner:
                continue
            requested = owner in matched
            if not requested:
                reactions = read(["im", "reactions", "list", "--message-id", mid,
                                  "--user-id-type", "open_id", "--reaction-type", "THUMBSUP"])
                requested = any(
                    (r.get("operator") or {}).get("operator_type") == "user"
                    and r["operator"].get("operator_id") == owner
                    and (r.get("reaction_type") or {}).get("emoji_type") == "THUMBSUP"
                    and str(r.get("action_time")).isdecimal() and int(r["action_time"]) >= card["claim_since"]
                    for r in reactions.get("items", []))
            if requested:
                service.attach_mobile_choice(tid, mid)


def start_adapter_threads(service) -> list:
    """按配置启动适配器后台轮询线程（由 SuperagentService.start() 调用）。

    superagent 在线程内按轮次惰性解析：daemon 启动时还没有 superagent 也不会永久禁用适配器，
    等 create 后下一次轮询自动绑定并开始工作。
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
         "feishu_adapter_poll_interval_sec", Config.feishu_adapter_poll_interval_sec, 1.0, "_feishu_adapter"),
        ("meegle", MeegleAdapter,
         getattr(cfg, "meegle_adapter_enabled", False),
         getattr(cfg, "meegle_adapter_super_id", ""), "SUPERAGENT_MEEGLE_SUPER_ID",
         "meegle_adapter_poll_interval_sec", 300.0, 5.0, "_meegle_adapter"),
    ):
        t = _start_loop(name, cls, enabled, configured, env_key, interval_attr,
                        default_interval, min_interval, attr_name)
        if t is not None:
            threads.append(t)
    if getattr(cfg, "feishu_adapter_enabled", False) and getattr(cfg, "outbound_enabled", True):
        if cfg.feishu_dispatch_chat_id and cfg.mobile_dispatch() and cfg.workhub_cards_enabled:
            def _claims_loop():
                while not service._stop_event.is_set():
                    try:
                        _mobile_requests(service, cfg)
                    except Exception as exc:
                        logger.warning("移动领卡读取失败，将重试 (%s)", type(exc).__name__)
                    service._stop_event.wait(max(5, cfg.feishu_adapter_poll_interval_sec))
            claims = threading.Thread(target=_claims_loop, daemon=True, name="dispatch-mobile-claims")
            claims.start()
            threads.append(claims)

        def _outbound_loop():
            interval = max(0.05, float(
                getattr(cfg, "outbound_poll_interval_sec", 2.0) or 2.0))
            while not service._stop_event.is_set():
                try:
                    process_outbound_once(service, cfg)
                except Exception:
                    logger.exception("feishu outbound tick failed")
                if service._stop_event.is_set():
                    break
                service._stop_event.wait(interval)
        t_out = threading.Thread(target=_outbound_loop, daemon=True,
                                 name="adapter-feishu-outbound")
        t_out.start()
        threads.append(t_out)
    return threads
