"""Superagent 协调服务：会话注册、worker 生命周期、事件收件箱、合并唤醒与审批挂起。"""
import json
import logging
import os
import re
import threading
import time
import uuid
from collections import Counter
from datetime import datetime
from difflib import SequenceMatcher

from .acp_client import AcpError
from .acp_runner import AcpTurn, auto_permission_response, run_turn
from . import relay_runner
from .agent_scheduler import AgentScheduler
from .agent_team import AgentTeam
from .config import Config
from .dispatch_cards import PHASES, decision_scope
from .codex_runner import CodexCoordinator
from .store import Store
from .transcript import last_assistant_text, recent_sessions, session_detail, session_recovery_info
from .workhub import WorkHubCards

logger = logging.getLogger("superagent")


class ServiceError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class NotFound(ServiceError):
    def __init__(self, message: str = "not found"):
        super().__init__(message, status=404)


SUPERAGENT_BOOTSTRAP_SUFFIX = "请回复“Superagent 已就绪”，然后等待用户或事件。"


def _now() -> str:
    return datetime.now().isoformat()


def _iso_ts(ts: float) -> str:
    return datetime.fromtimestamp(float(ts)).isoformat()


def _parse_iso(value: str) -> float:
    try:
        return datetime.fromisoformat(value).timestamp()
    except Exception:
        return 0.0


_ACTIVE_WORKER_STATUSES = ("queued", "starting", "running", "needs_attention")
_TERMINAL_WORKER_STATUSES = ("completed", "failed", "stopped")
_TERMINAL_EVENT_TYPES = ("worker_completed", "worker_failed", "worker_stopped")
_SESSION_COMPLETED_STATUSES = ("completed", "complete", "done", "finished", "success", "succeeded")
_SESSION_FAILED_STATUSES = ("failed", "error", "errored")
_SESSION_STOPPED_STATUSES = ("cancelled", "canceled", "stopped", "aborted")
_SESSION_RUNNING_STATUSES = ("pending", "running", "in_progress", "processing",
                             "generating", "queued", "starting")
_STOP_COMPLETED_REASONS = ("end_turn", "stop", "completed", "done",
                           "max_tokens", "max_turn_requests")
_STOP_FAILED_REASONS = ("error", "refusal")
_STOP_STOPPED_REASONS = ("cancelled", "canceled", "interrupted")
_IN_FLIGHT_RECORD_TYPES = ("function_call", "function_call_result", "reasoning",
                           "tool_call", "tool_call_update", "tool_result", "tool_use")
_TICKET_STATUSES = ("open", "working", "waiting_human", "ready", "blocked", "failed",
                    "idle", "done", "cancelled")
_TICKET_CLOSED_STATUSES = ("done", "cancelled")
_WORKER_ACTIVE_STATUSES = ("queued", "starting", "running", "idle", "needs_attention")
_IDLE_NOTIFICATION_TYPES = ("idle", "idle_waiting", "waiting_input", "waiting_for_input")
_IDLE_NOTIFICATION_RE = re.compile(
    r"(waiting for (your )?input|waiting for your response|等待你的输入|等待输入)", re.I)
_TRANSIENT_SPAWN_ERROR_PATTERNS = (
    "codebuddy ide did not answer conversation/create",
    "sandbox startup failed",
)
_RESULT_DEDUPE_WINDOW_SEC = 120.0
_STALL_WATCHDOG_SCAN_INTERVAL_SEC = 15.0
_STALL_ACTIVE_WORKER_STATUSES = ("running", "queued", "starting")
_STALL_ALERT_HINT = "检查 teammate 是否被唤醒/是否需改派或直接执行"


def _normalize_result_text(text: str) -> str:
    """归一结果文本：压缩空白并去首尾，用于判断重复的 Stop/SubagentStop 上报。"""
    return re.sub(r"\s+", " ", str(text or "")).strip()


def _is_idle_notification(message: str, notification_type: str = "") -> bool:
    """判断是否为空闲等待提示（不是真正需要人工处理的通知）。"""
    nt = str(notification_type or "").strip().lower()
    if nt in _IDLE_NOTIFICATION_TYPES:
        return True
    return bool(_IDLE_NOTIFICATION_RE.search(str(message or "")))


def _is_transient_spawn_error(error_text: str) -> bool:
    """仅识别已知的并发 spawn 瞬态错误；确定性错误不重试。"""
    msg = str(error_text or "").lower()
    return any(pattern in msg for pattern in _TRANSIENT_SPAWN_ERROR_PATTERNS)


SUPERAGENT_SESSION_RULES = """[Superagent 会话规则 / ACP session rules]

你是 Superagent，负责路由、跟踪和验收。按任务选择已配置的 Agent，省略目标默认使用 CodeBuddy。工单执行走 Worker 和原确认流程，其他授权委托可通过 Relay 定向派发。
1. 用户提出需求时用 MCP 工具派发/管理后台 worker，不自己做耗时/编码任务（除非用户明确要求）。
2. 事件以 [Superagent event digest] 发到本会话，只含事件类型与 id；需要详情自己用 MCP 工具拉取（get_ticket / get_worker / get_thread / list_events / list_pending_actions 等）。
3. 按 `{router_skill}` 技能处理事件：routing_request 先 get_thread 读待路由消息，再用 route_thread_message 建单/追加（咨询→auto 咨询工单；sgr-review→confirm 等批准；无匹配→confirm 待确认）；工单事件用 add_ticket_outbound / close_ticket / continue_ticket 等操作工单；confirm 工单必须等用户批准后才 update_ticket(dispatch_policy="auto", status="open") 派发；worker 询问（interaction_request）优先自己查证并用 resolve_interaction 回答，只有确实需要用户提供信息/决策才用 ask_user 问用户。
4. 每次决策简短中文汇报，不编造未发生的工具调用；处理完 ack_events。"""


def _strip_frontmatter(text: str) -> str:
    if text.startswith("\ufeff"):
        text = text[1:]
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        return text
    for idx in range(1, len(lines)):
        if lines[idx].strip() == "---":
            return "".join(lines[idx + 1:])
    return text


def load_superagent_rules(cwd: str, agent_name: str = "superagent",
                          router_skill: str = "superagent-router",
                          super_id: str = "") -> str:
    """读取工作区 `.codebuddy/agents/<agent_name>.md` 作为 Superagent 规则定义，缺失时回退内置规则。"""
    agent_file = os.path.join(os.path.abspath(cwd or os.getcwd()), ".codebuddy",
                              "agents", f"{agent_name}.md")
    body = ""
    try:
        with open(agent_file, "r", encoding="utf-8") as f:
            body = _strip_frontmatter(f.read()).strip()
    except OSError:
        logger.warning("superagent agent md not found: %s; using built-in rules", agent_file)
    if body:
        rules = "[Superagent 会话规则 / ACP session rules]\n\n" + body
    else:
        rules = SUPERAGENT_SESSION_RULES
    rules = rules.replace("{router_skill}", router_skill)
    if super_id:
        rules += (
            f"\n\n[当前 Superagent ID]\n你的 super_id 是 `{super_id}`。"
            "调用需要 super_id 的 MCP 工具（spawn_worker / create_ticket / list_tickets / "
            "list_workers / list_threads / list_events / ack_events 等）时必须使用这个值；"
            "不要使用列表里看到的其他 superagent 的 super_id。"
        )
    return rules


class SuperagentService:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.default_cwd = os.path.abspath(cfg.cwd or os.getcwd())
        self.store = Store(os.path.join(os.path.abspath(cfg.data_dir), "superagent.db"))
        self.workhub = WorkHubCards(self.store)
        self._confirm_server = None
        self.codex = CodexCoordinator(self.store, cfg)
        self._lock = threading.RLock()
        self._turns: dict[str, AcpTurn] = {}
        self._live: dict[str, dict] = {}
        self._interactions: dict[tuple[str, str], dict] = {}
        self._waking: set[str] = set()
        self._wake_threads: dict[str, threading.Thread] = {}
        self._wake_turns: dict[str, AcpTurn] = {}
        self._worker_threads: dict[str, threading.Thread] = {}
        self._recovery_threads: dict[str, threading.Thread] = {}
        self._last_wake_error: dict[str, str] = {}
        self._stall_alerts: dict[tuple[str, str], dict] = {}
        self._last_stall_scan_at: float = 0.0
        self._stop_event = threading.Event()
        self._shutting_down = False
        self._coordinator_thread: threading.Thread | None = None
        self._dispatcher_thread: threading.Thread | None = None
        self._dispatch_wakeup = threading.Event()
        self._dispatch_errors: dict[str, str] = {}
        self._feishu_adapter = None
        self._meegle_adapter = None
        self._topic_turn: AcpTurn | None = None
        self.mail = AgentScheduler(self)
        self.team = AgentTeam(self.mail)

    def agent_action(self, action: str, payload: dict) -> dict:
        """Shared validation and response contract for the local HTTP/MCP/CLI clients."""
        actions = {
            "team_status": (self.team.status, "team"),
            "team": (self.team.action, "team"),
            "progress": (self.mail.reviews.progress, "message"),
            "request": (self.mail.reviews.request, "interaction"),
            "interactions": (self.mail.reviews.pending, "interactions"),
            "resolve": (self.mail.reviews.resolve, "interaction"),
            "register": (self.mail.register, "agent"),
            "list": (self.mail.agents, "agents"),
            "discover": (self.mail.discover, "targets"),
            "schedule": (self.mail.schedule, "wake"),
            "wakes": (self.mail.wakes, "wakes"),
            "cancel": (self.mail.cancel, "wake"),
            "send": (self.mail.send, "message"),
            "inbox": (self.mail.inbox, "messages"),
            "finish": (self.mail.finish, "message"),
        }
        if action not in actions:
            raise NotFound("unknown agent operation")
        fn, key = actions[action]
        try:
            response = {"ok": True, key: fn(**payload)}
            if action == "list":
                response["targets"] = self.mail.discover()
            return response
        except (TypeError, ValueError) as exc:
            raise ServiceError(str(exc)) from exc

    def _turn_timeout(self) -> float | None:
        value = float(getattr(self.cfg, "turn_timeout_sec", 0.0) or 0.0)
        return value if value > 0 else None

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self._coordinator_thread and self._coordinator_thread.is_alive():
            return
        self._stop_event.clear()
        self._shutting_down = False
        if (self.cfg.feishu_dispatch_chat_id and self.cfg.mobile_dispatch()
                and self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled):
            self._upgrade_confirmation_cards()
        if (self.cfg.feishu_dispatch_chat_id and self.cfg.feishu_confirm_port
                and self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled):
            from .dispatch_confirm import ConfirmServer
            try:
                self._confirm_server = ConfirmServer(self)
                self._confirm_server.start()
            except (OSError, OverflowError):
                self.cfg.feishu_confirm_port = 0
                logger.exception("本机群卡确认端口不可用，停用本机确认按钮")
            else:
                if not self.cfg.mobile_dispatch():
                    self._upgrade_confirmation_cards()
        self.store.recover_messages()
        self.team.start()
        relay_runner.reconcile(self.mail)
        self.mail.resume_codex_watchers()
        try:
            summary = self.recover_orphaned_workers()
            if summary.get("recovered") or summary.get("watching") or summary.get("repaired_events"):
                logger.info("startup worker recovery: %s", summary)
        except Exception:
            logger.exception("startup worker recovery failed")
        self._coordinator_thread = threading.Thread(
            target=self._coordinator_loop, daemon=True, name="superagent-coordinator")
        self._coordinator_thread.start()
        if getattr(self.cfg, "dispatcher_enabled", True):
            self._dispatcher_thread = threading.Thread(
                target=self._dispatcher_loop, daemon=True, name="superagent-dispatcher")
            self._dispatcher_thread.start()
        try:
            from .adapters import start_adapter_threads
            start_adapter_threads(self)
        except Exception:
            logger.exception("start adapters failed")

    def stop(self) -> None:
        self._shutting_down = True
        self._stop_event.set()
        if self._confirm_server:
            self._confirm_server.close()
            self._confirm_server = None
        self._dispatch_wakeup.set()
        with self._lock:
            turns = (list(self._turns.values()) + list(self._wake_turns.values())
                     + list(self.mail.active.values()))
            if self._topic_turn is not None:
                turns.append(self._topic_turn)
            keys = list(self._interactions.keys())
            threads = (list(self._wake_threads.values()) + list(self.mail.threads.values())
                       + list(self._worker_threads.values())
                       + list(self._recovery_threads.values()))
        for turn in turns:
            try:
                turn.cancel()
            except Exception:
                pass
        for key in keys:
            self._release_interaction(key, cancelled=True)
        if self._coordinator_thread and self._coordinator_thread.is_alive():
            self._coordinator_thread.join(timeout=2.0)
        if self._dispatcher_thread and self._dispatcher_thread.is_alive():
            self._dispatcher_thread.join(timeout=2.0)
        current = threading.current_thread()
        for t in threads:
            if t is not current and t.is_alive():
                t.join(timeout=6.0)

    def close(self) -> None:
        self.stop()
        self.store.close()

    # ------------------------------------------------------------------
    # superagent
    # ------------------------------------------------------------------
    def _managed_backend(self, choice, legacy, cwd):
        if choice and legacy:
            raise ServiceError("use one of an Agent selector or acp_cli")
        if not choice:
            return legacy or self.cfg.acp_cli
        if not isinstance(choice, str):
            raise ServiceError("expected a configured ACP target")
        key = choice if choice.startswith(("new:", "agent:")) else "new:" + choice
        try:
            self.mail.managed_launch(key, cwd)
        except ValueError as exc:
            raise ServiceError(str(exc)) from exc
        return key

    def create_superagent(self, name: str = "main", cwd: str | None = None,
                          acp_cli: str | None = None,
                          auto_wake: bool | None = None, router_agent: str = "") -> dict:
        """创建全新的 Superagent ACP 会话（强制 bootstrap 系统规则 + agent 配置）。

        Superagent 必须通过创建得到（新 ACP 会话 + agent 配置 + 引导规则），
        不支持把已有会话升级/绑定为 Superagent。
        """
        work_cwd = os.path.abspath(cwd or self.default_cwd)
        choice = router_agent or ("" if acp_cli else self.cfg.router_agent)
        backend = self._managed_backend(choice, acp_cli, work_cwd)
        launch = self.mail.managed_launch(backend, work_cwd)
        super_id = "s-" + uuid.uuid4().hex[:9]
        agent_name = str(getattr(self.cfg, "superagent_agent", "") or "superagent")
        router_skill = str(getattr(self.cfg, "router_skill", "") or "superagent-router")
        rules = load_superagent_rules(work_cwd, agent_name, router_skill, super_id=super_id)
        bootstrap_prompt = ("[Superagent bootstrap]\n\n" + rules + "\n\n"
                            + SUPERAGENT_BOOTSTRAP_SUFFIX)
        res = run_turn(
            prompt=bootstrap_prompt, router=True,
            conversation_id=None,
            cwd=work_cwd,
            acp_cli=backend,
            timeout=self._turn_timeout(),
            **{"agent": agent_name, **launch},
        )
        if res.get("cancelled") or res.get("is_error"):
            raise ServiceError(f"failed to create superagent conversation: "
                               f"{res.get('error') or res.get('stop_reason')}")
        conversation_id = str(res.get("session_id") or "").strip()
        if not conversation_id:
            raise ServiceError("ACP session/new returned no sessionId")
        if not res.get("agent_applied"):
            logger.warning("superagent agent config %r was not applied by ACP session %s; "
                           "bootstrap rules are still injected", agent_name, conversation_id)
        bootstrap_reply = (res.get("result") or "").strip()
        sup = self.store.create_super(
            super_id=super_id, name=name or conversation_id[:8],
            conversation_id=conversation_id, cwd=work_cwd, acp_cli=backend,
            auto_wake=self.cfg.auto_wake if auto_wake is None else bool(auto_wake))
        # 新建会话已用 bootstrap prompt 启动，后续唤醒只发事件摘要
        self.store.update_super(super_id, prompt_injected_at=_now())
        sup = self.store.get_super(super_id) or sup
        out = self._super_view(sup)
        out["bootstrap_reply"] = bootstrap_reply
        return out

    def _require_super(self, super_id: str | None) -> dict:
        if super_id:
            sup = self.store.get_super(super_id)
            if not sup:
                raise NotFound(f"superagent not found: {super_id}")
            return sup
        supers = self.store.list_supers()
        if len(supers) == 1:
            return supers[0]
        if not supers:
            raise NotFound("no superagent exists; create one first")
        raise ServiceError("super_id is required when multiple superagents exist")

    def list_superagents(self) -> list[dict]:
        return [self._super_view(s) for s in self.store.list_supers()]

    def get_superagent(self, super_id: str) -> dict:
        sup = self.store.get_super(super_id)
        if not sup:
            raise NotFound(f"superagent not found: {super_id}")
        return self._super_view(sup)

    def _super_view(self, sup: dict) -> dict:
        out = dict(sup)
        out["auto_wake"] = bool(out.get("auto_wake"))
        out["pending_events"] = self.store.count_pending(sup["super_id"])
        out["waking"] = sup["super_id"] in self._waking
        out["last_wake_error"] = self._last_wake_error.get(sup["super_id"], "")
        return out

    def set_auto_wake(self, super_id: str, enabled: bool) -> dict:
        if not self.store.get_super(super_id):
            raise NotFound(f"superagent not found: {super_id}")
        self.store.update_super(super_id, auto_wake=1 if enabled else 0)
        return self.get_superagent(super_id)

    # ------------------------------------------------------------------
    # 工单（Ticket）：一件事的持久容器，外部需求单只是 external_refs
    # ------------------------------------------------------------------
    @staticmethod
    def _normalize_external_refs(refs) -> list:
        if refs is None:
            return []
        if not isinstance(refs, list):
            raise ServiceError("external_refs must be a list")
        out = []
        for item in refs:
            if isinstance(item, str):
                item = {"type": "ref", "url": item}
            if not isinstance(item, dict):
                raise ServiceError("external_ref item must be object or url string")
            if not any(str(item.get(k) or "").strip() for k in ("id", "url", "title")):
                raise ServiceError("external_ref item requires id/url/title")
            out.append(dict(item))
        return out

    @staticmethod
    def _normalize_deliverables(items) -> list:
        if items is None:
            return []
        if not isinstance(items, list):
            raise ServiceError("deliverables must be a list")
        out = []
        for item in items:
            if isinstance(item, str):
                item = {"type": "text", "text": item}
            if not isinstance(item, dict):
                raise ServiceError("deliverable item must be object or text string")
            out.append(dict(item))
        return out

    _TICKET_DISPATCH_POLICIES = ("auto", "confirm", "manual")

    def create_ticket(self, super_id: str | None, title: str, kind: str = "task",
                      summary: str = "", priority: int = 0, source: str = "superagent",
                      requester: str = "", cwd: str | None = None,
                      external_refs=None, deliverables=None,
                      thread_id: str = "", workflow: str = "",
                      instructions: str = "", dispatch_policy: str = "manual",
                      worker_agent: str = "") -> dict:
        sup = self._require_super(super_id)
        title = str(title or "").strip()
        if not title:
            raise ServiceError("title is required")
        policy = str(dispatch_policy or "manual").strip() or "manual"
        if policy not in self._TICKET_DISPATCH_POLICIES:
            raise ServiceError(f"invalid dispatch_policy: {dispatch_policy}")
        workflow = str(workflow or "").strip()
        kind_value = str(kind or "task").strip() or "task"
        review_workflow = str(getattr(self.cfg, "review_workflow", "sgr-review") or "sgr-review")
        if workflow == review_workflow and policy == "auto":
            policy = "confirm"
        if kind_value == "question" and workflow == review_workflow:
            workflow = ""
        work_cwd = os.path.abspath(cwd or sup.get("cwd") or self.default_cwd)
        if worker_agent:
            worker_agent = self._managed_backend(worker_agent, None, work_cwd)
        refs = self._normalize_external_refs(external_refs)
        dels = self._normalize_deliverables(deliverables)
        origin_thread_id = str(thread_id or "").strip()
        thread_reply_target: dict = {}
        if origin_thread_id:
            thread = self.store.get_thread(origin_thread_id)
            if not thread:
                raise NotFound(f"thread not found: {origin_thread_id}")
            if thread.get("super_id") != sup["super_id"]:
                raise ServiceError("thread belongs to another superagent")
            cref = thread.get("channel_ref") if isinstance(thread.get("channel_ref"), dict) else {}
            rt = cref.get("reply_target") if isinstance(cref.get("reply_target"), dict) else {}
            candidate = rt or {k: cref.get(k) for k in
                               ("channel", "chat_id", "open_chat_id", "user_id",
                                "chat_name", "thread_id", "message_id", "topic_key",
                                "targets") if cref.get(k)}
            if candidate:
                thread_reply_target = {
                    k: candidate.get(k) for k in
                    ("channel", "chat_id", "open_chat_id", "user_id", "chat_name",
                     "thread_id", "message_id", "topic_key", "targets")
                    if candidate.get(k)}
                thread_reply_target.setdefault("channel", cref.get("type") or "feishu")
        ticket_id = "t-" + uuid.uuid4().hex[:9]
        eligible = source == "feishu" or (source == "meegle" and self.cfg.mobile_dispatch()
                                           and self.cfg.feishu_dispatch_chat_id)
        use_card = (eligible and policy == "confirm" and self.cfg.workhub_cards_enabled
                    and self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled)
        self.store.create_ticket(
            ticket_id=ticket_id, super_id=sup["super_id"], title=title,
            kind=kind_value, summary=str(summary or ""),
            source=str(source or "superagent"), requester=str(requester or ""),
            cwd=work_cwd, priority=int(priority or 0), external_refs=refs, deliverables=dels,
            origin_thread_id=origin_thread_id, workflow=workflow,
            instructions=str(instructions or ""), dispatch_policy=policy,
            worker_agent=worker_agent, workhub_card_id="wh-" + uuid.uuid4().hex if use_card else "")
        if thread_reply_target:
            self.store.update_ticket(ticket_id, reply_target=thread_reply_target)
        if policy == "manual" and source != "adopted" and self.cfg.feishu_dispatch_chat_id:
            notice = self._dispatch_notice({"ticket_id": ticket_id, "title": title}, "manual")
            self.store.update_ticket(ticket_id, dispatch_notice=notice)
        self.store.add_ticket_history(
            ticket_id, "created",
            f"created kind={kind_value} source={source or 'superagent'} policy={policy}"
            + (f" workflow={workflow}" if workflow else "")
            + (f" thread={origin_thread_id}" if origin_thread_id else ""))
        if origin_thread_id:
            self.store.subscribe_thread(origin_thread_id, ticket_id, mode="active")
            self.store.add_ticket_history(
                ticket_id, "thread_subscribed",
                f"thread {origin_thread_id} subscribed mode=active (origin)")
        self._wake_dispatcher()
        return self.get_ticket(ticket_id)

    def _ticket_view(self, ticket: dict, include_workers: bool = True,
                     history_limit: int = 100) -> dict:
        out = dict(ticket)
        out["external_refs"] = list(out.get("external_refs") or [])
        out["deliverables"] = list(out.get("deliverables") or [])
        if include_workers:
            workers = []
            for w in self.store.list_ticket_workers(out["ticket_id"]):
                with self._lock:
                    live = dict(self._live.get(w["worker_id"], {}))
                workers.append({
                    "worker_id": w["worker_id"],
                    "title": w.get("title") or "",
                    "status": w.get("status") or "",
                    "phase": live.get("phase") or w.get("status") or "",
                    "conversation_id": w.get("conversation_id") or "",
                    "created_at": w.get("created_at"),
                    "completed_at": w.get("completed_at"),
                })
            out["workers"] = workers
            out["history"] = self.store.list_ticket_history(out["ticket_id"], limit=history_limit)
            out["threads"] = self.store.list_ticket_threads(out["ticket_id"])
            out["inputs"] = self.store.list_ticket_inputs(out["ticket_id"], limit=50)
        return out

    def get_ticket(self, ticket_id: str) -> dict:
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        return self._ticket_view(ticket, include_workers=True)

    def list_tickets(self, super_id: str | None = None, status: str | None = None,
                     include_closed: bool = True, limit: int = 200) -> list[dict]:
        if super_id:
            self._require_super(super_id)
        if status and status not in _TICKET_STATUSES:
            raise ServiceError(f"invalid ticket status: {status}")
        rows = self.store.list_tickets(super_id=super_id or None, status=status or None,
                                       include_closed=include_closed, limit=limit)
        return [self._ticket_view(t, include_workers=False) for t in rows]

    def update_ticket(self, ticket_id: str, title=None, kind=None, summary=None,
                      priority=None, status=None, external_refs=None,
                      deliverables=None, open_question=None, waiting_on=None,
                      note: str = "", add_deliverable=None, workflow=None,
                      instructions=None, dispatch_policy=None) -> dict:
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        update = {}
        if title is not None:
            text = str(title).strip()
            if not text:
                raise ServiceError("title cannot be empty")
            update["title"] = text
        if kind is not None:
            update["kind"] = str(kind).strip() or "task"
        if summary is not None:
            update["summary"] = str(summary)
        if priority is not None:
            update["priority"] = int(priority)
        if external_refs is not None:
            update["external_refs"] = self._normalize_external_refs(external_refs)
        if deliverables is not None:
            update["deliverables"] = self._normalize_deliverables(deliverables)
        if open_question is not None:
            update["open_question"] = str(open_question)
        if waiting_on is not None:
            update["waiting_on"] = str(waiting_on)
        if workflow is not None:
            update["workflow"] = str(workflow).strip()
        if instructions is not None:
            update["instructions"] = str(instructions)
        if dispatch_policy is not None:
            policy = str(dispatch_policy).strip() or "manual"
            if policy not in self._TICKET_DISPATCH_POLICIES:
                raise ServiceError(f"invalid dispatch_policy: {dispatch_policy}")
            update["dispatch_policy"] = policy
        old_status = ticket.get("status") or ""
        if status is not None:
            new_status = str(status).strip()
            if new_status not in _TICKET_STATUSES:
                raise ServiceError(f"invalid ticket status: {status}")
            update["status"] = new_status
            update["closed_at"] = _now() if new_status in _TICKET_CLOSED_STATUSES else None
            if new_status in _TICKET_CLOSED_STATUSES:
                if waiting_on is None:
                    update["waiting_on"] = ""
                if open_question is None:
                    update["open_question"] = ""
            if new_status != old_status:
                self.store.add_ticket_history(
                    ticket["ticket_id"], "status", f"{old_status} -> {new_status}")
        if add_deliverable is not None:
            extra = self._normalize_deliverables(
                add_deliverable if isinstance(add_deliverable, list) else [add_deliverable])
            if extra:
                merged = list(ticket.get("deliverables") or [])
                existing = {(str(d.get("type")), str(d.get("worker_id")),
                             str(d.get("text") or d.get("url") or d.get("summary")))
                            for d in merged if isinstance(d, dict)}
                for d in extra:
                    key = (str(d.get("type")), str(d.get("worker_id")),
                           str(d.get("text") or d.get("url") or d.get("summary")))
                    if key not in existing:
                        merged.append(d)
                        existing.add(key)
                update["deliverables"] = merged
        if update:
            phase = ""
            if self.cfg.feishu_dispatch_chat_id and old_status not in _TICKET_CLOSED_STATUSES:
                if update.get("status") in _TICKET_CLOSED_STATUSES:
                    dispatched = ticket["last_dispatched_at"] or self.store.ticket_was_dispatched(ticket["ticket_id"])
                    if update["status"] == "cancelled":
                        phase = "stopped" if dispatched else "cancelled"
                    else:
                        phase = "done" if dispatched else "closed"
                elif (update.get("dispatch_policy", ticket["dispatch_policy"]) == "manual"
                      and update.get("status", old_status) == "open"
                      and (old_status != "open" or ticket["dispatch_policy"] != "manual")):
                    phase = "manual"
            self.store.update_ticket(ticket["ticket_id"], **update,
                                     dispatch_notice=self._dispatch_notice({**ticket, **update}, phase))
        if note:
            self.store.add_ticket_history(ticket["ticket_id"], "note", str(note))
        if any(k in update for k in ("status", "workflow", "instructions", "dispatch_policy")) \
                or "deliverables" in update:
            self._wake_dispatcher()
        return self.get_ticket(ticket["ticket_id"])

    def close_ticket(self, ticket_id: str, status: str = "done", note: str = "") -> dict:
        final_status = str(status or "done").strip()
        if final_status not in _TICKET_CLOSED_STATUSES:
            raise ServiceError("close status must be done or cancelled")
        return self.update_ticket(ticket_id, status=final_status, note=note)

    def _ticket_id_for_worker(self, worker_id: str) -> str:
        worker = self.store.get_worker(worker_id) or {}
        return str(worker.get("ticket_id") or "").strip()

    def _ticket_on_worker_started(self, worker_id: str) -> None:
        tid = self._ticket_id_for_worker(worker_id)
        if not tid:
            return
        ticket = self.store.get_ticket(tid)
        if not ticket:
            return
        old_status = ticket.get("status") or ""
        if old_status in _TICKET_CLOSED_STATUSES:
            self.store.add_ticket_history(
                tid, "worker_started",
                f"worker {worker_id} started (ticket already {old_status})")
            return
        self.store.update_ticket(
            tid, status="working", active_worker_id=worker_id, waiting_on="worker",
            open_question="", closed_at=None, dispatch_notice=self._dispatch_notice(ticket, "sent"))
        self.store.add_ticket_history(
            tid, "worker_started", f"worker {worker_id} started (prev={old_status})")

    def _ticket_on_worker_finalized(self, worker_id: str, status: str,
                                    result_text: str, error_text: str) -> None:
        tid = self._ticket_id_for_worker(worker_id)
        if not tid:
            return
        ticket = self.store.get_ticket(tid)
        if not ticket:
            return
        cur_status = ticket.get("status") or ""
        if cur_status in _TICKET_CLOSED_STATUSES:
            self.store.add_ticket_history(
                tid, "worker_finished",
                f"worker {worker_id} {status} (ticket already {cur_status})")
            return
        if status == "completed":
            new_status, waiting = "ready", "human"
            question = ticket.get("open_question") or ""
            hist = f"worker {worker_id} completed -> ready"
        elif status == "failed":
            new_status, waiting = "failed", "human"
            question = (error_text or result_text or "worker failed")[:500]
            hist = f"worker {worker_id} failed: {(error_text or '')[:300]}"
        else:
            new_status, waiting = "idle", ""
            question = ""
            hist = f"worker {worker_id} stopped: {(error_text or '')[:200]}"
        changed = (cur_status != new_status
                   or (ticket.get("active_worker_id") or "") != "")
        if changed:
            phase = {"ready": "ready", "failed": "error", "idle": "idle"}[new_status]
            self.store.update_ticket(
                tid, status=new_status, active_worker_id="",
                waiting_on=waiting, open_question=question, closed_at=None,
                dispatch_notice=self._dispatch_notice(ticket, phase))
            self.store.add_ticket_history(tid, "worker_finished", hist)
        if status == "completed" and result_text and changed:
            self.update_ticket(
                tid,
                add_deliverable={"type": "worker_result", "worker_id": worker_id,
                                 "summary": result_text[:500]})
        self._wake_dispatcher()

    def _ticket_on_worker_attention(self, worker_id: str, message: str) -> None:
        tid = self._ticket_id_for_worker(worker_id)
        if not tid:
            return
        ticket = self.store.get_ticket(tid)
        if not ticket or ticket.get("status") in _TICKET_CLOSED_STATUSES:
            return
        self.store.update_ticket(
            tid, status="waiting_human", waiting_on="human",
            open_question=str(message or "")[:500], active_worker_id=worker_id,
            dispatch_notice=self._dispatch_notice(ticket, "attention"))
        self.store.add_ticket_history(
            tid, "worker_attention", f"worker {worker_id} needs attention: {str(message or '')[:300]}")

    # ------------------------------------------------------------------
    # 外部话题（Thread）、话题↔工单订阅与消息路由
    # ------------------------------------------------------------------
    @staticmethod
    def _ticket_brief(ticket: dict) -> dict:
        return {
            "ticket_id": ticket.get("ticket_id") or "",
            "title": ticket.get("title") or "",
            "kind": ticket.get("kind") or "",
            "status": ticket.get("status") or "",
            "summary": ticket.get("summary") or "",
            "origin_thread_id": ticket.get("origin_thread_id") or "",
        }

    def register_thread(self, super_id: str | None, source: str, external_id: str,
                        title: str = "", summary: str = "",
                        channel_ref: dict | None = None) -> dict:
        sup = self._require_super(super_id)
        source = str(source or "").strip()
        external_id = str(external_id or "").strip()
        if not source:
            raise ServiceError("source is required")
        if not external_id:
            raise ServiceError("external_id is required")
        if channel_ref is not None and not isinstance(channel_ref, dict):
            raise ServiceError("channel_ref must be an object")
        existing = self.store.find_thread_by_external(sup["super_id"], source, external_id)
        if existing:
            update = {}
            if title:
                update["title"] = str(title)
            if summary:
                update["summary"] = str(summary)
            if channel_ref is not None:
                update["channel_ref"] = channel_ref
            if update:
                self.store.update_thread(existing["thread_id"], **update)
            return self.get_thread(existing["thread_id"])
        thread_id = "th-" + uuid.uuid4().hex[:9]
        self.store.create_thread(
            thread_id=thread_id, super_id=sup["super_id"], source=source,
            external_id=external_id, channel_ref=channel_ref or {},
            title=str(title or ""), summary=str(summary or ""))
        return self.get_thread(thread_id)

    def _thread_view(self, thread: dict, include_messages: bool = True,
                     message_limit: int = 50) -> dict:
        out = dict(thread)
        out["channel_ref"] = dict(out.get("channel_ref") or {})
        tickets = []
        for sub in self.store.list_thread_subscriptions(out["thread_id"]):
            ticket = self.store.get_ticket(sub["ticket_id"])
            if not ticket:
                continue
            brief = self._ticket_brief(ticket)
            brief["mode"] = sub.get("mode") or "active"
            brief["active"] = bool(sub.get("active"))
            brief["subscribed_at"] = sub.get("created_at")
            tickets.append(brief)
        out["tickets"] = tickets
        if include_messages:
            out["messages"] = self.store.list_thread_messages(
                out["thread_id"], limit=message_limit)
        return out

    def _consume_ticket_inputs(self, ticket_id: str) -> str:
        """取出工单未投递的补充输入并标记 delivered；返回可拼进 prompt 的通用文本块。"""
        tid = str(ticket_id or "").strip()
        if not tid:
            return ""
        inputs = self.store.list_ticket_inputs(tid, pending_only=True)
        if not inputs:
            return ""
        lines = ["[Ticket inputs] 以下为此工单新增的补充信息："]
        for item in inputs:
            origin = str(item.get("sender") or "unknown")
            if item.get("thread_id"):
                origin += f" @ {item.get('thread_id')}"
            lines.append(f"- ({origin}) {str(item.get('text') or '').strip()}")
        self.store.mark_ticket_inputs_delivered(tid)
        self.store.add_ticket_history(
            tid, "inputs_delivered", f"{len(inputs)} input(s) delivered")
        return "\n".join(lines)

    def _ticket_waits_for_human_input(self, ticket_id: str) -> bool:
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket or str(ticket.get("status") or "") in _TICKET_CLOSED_STATUSES:
            return False
        if (str(ticket.get("status") or "") == "waiting_human"
                and str(ticket.get("waiting_on") or "") == "user"):
            return True
        for worker in self.store.list_ticket_workers(ticket["ticket_id"]):
            if self._pending_interactions_for(worker["worker_id"]):
                return True
        return False

    def _resume_or_reopen_ticket_for_input(self, ticket_id: str,
                                           reason: str = "thread message") -> tuple[bool, bool]:
        """按新输入恢复工单状态；waiting_human 的 confirm 工单保持等待人工确认。"""
        tid = str(ticket_id or "").strip()
        if not tid:
            return False, False
        ticket = self.store.get_ticket(tid)
        if not ticket:
            return False, False
        if self._ticket_waits_for_human_input(tid):
            return False, False
        old_status = str(ticket.get("status") or "")
        policy = str(ticket.get("dispatch_policy") or "manual")
        if old_status in _TICKET_CLOSED_STATUSES:
            self.store.update_ticket(tid, status="open", closed_at=None,
                                     waiting_on="", open_question="")
            self.store.add_ticket_history(
                tid, "status", f"{old_status} -> open (reopened by {reason})")
            return True, False
        if old_status == "waiting_human" and policy == "confirm":
            return False, False
        if old_status in ("waiting_human", "idle"):
            self.store.update_ticket(tid, status="open",
                                     waiting_on="", open_question="")
            self.store.add_ticket_history(
                tid, "status", f"{old_status} -> open (resumed by {reason})")
            return False, True
        return False, False

    def add_ticket_input(self, ticket_id: str, text: str, sender: str = "",
                         source: str = "manual", external_msg_id: str = "",
                         thread_id: str = "") -> dict:
        """建单后随时给工单加一条补充信息（不依赖话题/单据，通用入口）。"""
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        text = str(text or "").strip()
        if not text:
            raise ServiceError("text is required")
        ticket_input = self.store.add_ticket_input(
            ticket["ticket_id"], str(thread_id or ""), str(external_msg_id or ""),
            str(sender or ""), text, status="pending")
        old_status = ticket.get("status") or ""
        policy = str(ticket.get("dispatch_policy") or "manual")
        if old_status in _TICKET_CLOSED_STATUSES or old_status in ("waiting_human", "idle"):
            self._resume_or_reopen_ticket_for_input(ticket["ticket_id"], "input")
        self.store.add_ticket_history(
            ticket["ticket_id"], "input_added",
            f"source={source or 'manual'} sender={sender or '-'}: {text[:300]}")
        if not (old_status == "waiting_human" and policy == "confirm"):
            self._wake_dispatcher()
        return {"ok": True, "ticket_id": ticket["ticket_id"], "input": ticket_input}

    # ------------------------------------------------------------------
    # 工单内嵌外发动作（superagent 写入工单，飞书适配器轮询发送）
    # ------------------------------------------------------------------
    _OUTBOUND_KINDS = ("reply_other", "notify_user", "ask_user")

    def _resolve_outbound_target(self, ticket: dict, kind: str,
                                 override: dict | None = None) -> dict:
        target: dict = {}
        rt = ticket.get("reply_target") if isinstance(ticket.get("reply_target"), dict) else {}
        for key in ("channel", "chat_id", "open_chat_id", "user_id", "chat_name",
                    "thread_id", "message_id", "topic_key"):
            if rt.get(key):
                target[key] = rt[key]
        if not target.get("chat_id") and ticket.get("origin_thread_id"):
            thread = self.store.get_thread(str(ticket.get("origin_thread_id") or ""))
            cref = (thread or {}).get("channel_ref") or {}
            if isinstance(cref, dict):
                for key in ("chat_id", "open_chat_id", "chat_name", "thread_id",
                            "message_id", "topic_key"):
                    if cref.get(key) and not target.get(key):
                        target[key] = cref[key]
        if kind == "notify_user":
            owner_chat = str(getattr(self.cfg, "feishu_owner_chat_id", "") or "").strip()
            owner_user = str(getattr(self.cfg, "feishu_owner_open_id", "") or "").strip()
            if owner_chat:
                target["open_chat_id"] = owner_chat
                target.pop("chat_id", None)
            if owner_user:
                target["user_id"] = owner_user
                target.pop("chat_id", None)
            target["is_owner"] = True
        if isinstance(override, dict):
            for key in ("channel", "chat_id", "open_chat_id", "user_id", "chat_name",
                        "thread_id", "message_id", "topic_key", "open_message_id",
                        "reply_in_thread", "is_owner"):
                val = override.get(key)
                if val not in (None, ""):
                    target[key] = val
        target.setdefault("channel", "feishu")
        if kind == "notify_user":
            target["is_owner"] = True
        return target

    @staticmethod
    def _new_outbound_action(ticket: dict, kind: str, target: dict, text: str,
                             markdown: str = "", action_id: str = "") -> dict:
        aid = action_id or "oa-" + uuid.uuid4().hex[:9]
        return {
            "action_id": aid, "kind": kind, "status": "pending", "target": target,
            "text": text, "markdown": markdown,
            "idempotency_key": f"ticket:{ticket['ticket_id']}:{aid}"[:50],
            "attempts": 0, "next_retry_at": 0.0, "lease_until": 0.0,
            "last_error": "", "provider_message_id": "", "created_at": _now(), "sent_at": "",
        }

    def _dispatch_notice(self, ticket: dict, phase: str) -> dict | None:
        """独立的状态通知，不接受调用方传入的收件目标或审批内容。"""
        chat = self.cfg.feishu_dispatch_chat_id
        if not (phase and chat and self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled):
            return None
        text = f"Superagent · 工单派发｜{PHASES[phase][0]} {ticket['ticket_id']}"
        action = self._new_outbound_action(
            ticket, "dispatch_notice", {"channel": "feishu", "open_chat_id": chat}, text)
        return dict(action, phase=phase)

    def _choice_reactions(self, ticket, label, aid, binding=None):
        """在选择事务中固定原卡，避免状态通知更换消息 ID 后标到另一张卡。"""
        if not (self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled):
            return []
        targets = []
        chat = self.cfg.feishu_dispatch_chat_id
        if chat:
            if binding is None:
                key = chat + ":" + ticket["ticket_id"]
                binding = self.store.get_adapter_state("dispatch_cards", key, {})
            if binding.get("phase") == "confirm" and binding.get("message_id"):
                targets.append({"channel": "feishu", "open_chat_id": chat,
                                "open_message_id": binding["message_id"], "bot": bool(binding.get("bot"))})
        for item in ticket["outbound"]:
            if (aid and item.get("action_id") == aid and item.get("kind") == "dispatch_confirm"
                    and item.get("status") == "sent" and item.get("provider_message_id")
                    and item.get("choice") == label):
                targets.append({"channel": "workhub", "is_owner": True,
                                "open_message_id": item["provider_message_id"]})
                break
        return [dict(self._new_outbound_action(ticket, "dispatch_reaction", target, ""),
                     decision=label, confirmation_id=aid) for target in targets]

    def _upgrade_confirmation_cards(self):
        """只更新已经送达本群、仍在等待派发确认且缺按钮的原卡。"""
        prefix = self.cfg.feishu_dispatch_chat_id + ":"
        for row in self.store.list_adapter_state("dispatch_cards"):
            key, binding = row["state_key"], row["value"]
            if (not key.startswith(prefix) or not isinstance(binding, dict)
                    or binding.get("phase") != "confirm" or not binding.get("message_id")):
                continue
            ticket = self.store.get_ticket(key[len(prefix):])
            scope = decision_scope(self.store, ticket)
            if not scope:
                continue
            if self.cfg.mobile_dispatch():
                # Startup can upgrade an already-issued choice. Never create a private approval here.
                if binding.get("mobile") and (not binding.get("claim") or (
                        not ticket["workhub_card_id"] and binding.get("scope") == scope)):
                    continue
            elif (binding.get("scope") == scope and binding.get("decision_id")
                  and binding.get("confirm_port") == self.cfg.feishu_confirm_port):
                continue
            notice = self._dispatch_notice(ticket, "confirm")
            if notice:
                notice["refresh_message_id"] = binding["message_id"]
                self.store.update_ticket(ticket["ticket_id"], dispatch_notice=notice)

    def attach_mobile_choice(self, tid, expected_mid):
        """Explicit migration for one verified pending group message. Not invoked on startup."""
        chat = self.cfg.feishu_dispatch_chat_id
        if not (chat and self.cfg.mobile_dispatch() and self.cfg.workhub_cards_enabled
                and self.cfg.feishu_adapter_enabled and self.cfg.outbound_enabled):
            raise ServiceError("需要启用本人群和 WorkHub 移动确认")
        key = chat + ":" + tid
        binding = self.store.get_adapter_state("dispatch_cards", key, {})
        ticket = self.store.get_ticket(tid)
        scope = decision_scope(self.store, ticket)
        if (not scope or not expected_mid or binding.get("message_id") != expected_mid
                or binding.get("phase") != "confirm" or binding.get("scope") != scope
                or ticket["source"] not in ("feishu", "meegle") or ticket["workhub_card_id"]
                or any(a.get("kind") == "dispatch_confirm" for a in ticket["outbound"])):
            return False
        card = self._new_outbound_action(
            ticket, "dispatch_confirm", {"channel": "workhub", "is_owner": True},
            ticket["open_question"], action_id="wh-" + uuid.uuid4().hex)
        card["mobile_owner"] = True
        notice = self._dispatch_notice(ticket, "confirm")
        notice["refresh_message_id"] = expected_mid
        return self.store.attach_mobile_choice(ticket, key, binding, card, notice)

    def _request_ticket_confirmation(self, ticket: dict) -> str:
        question = f"确认执行工单「{ticket.get('title') or ticket['ticket_id']}」？"
        card = None
        if ticket["workhub_card_id"]:
            card = self._new_outbound_action(
                ticket, "dispatch_confirm", {"channel": "workhub", "is_owner": True},
                question, action_id=ticket["workhub_card_id"])
            if self.cfg.mobile_dispatch():
                card["mobile_owner"] = True
        notice = self._dispatch_notice(ticket, "confirm")
        if not self.store.request_ticket_confirmation(ticket, question, card, notice):
            return ""
        return question

    def apply_workhub_answer(self, call_id: str, choice: str | dict, seq: int) -> tuple[str, str]:
        """只由 WorkHub 本人席位调用。返回原卡消息 ID 和回执错误码。"""
        if call_id.startswith("relay:"):
            if not isinstance(choice, dict) or choice.get("tool_call_id") != call_id:
                return "", "invalid_answer"
            return self.mail.reviews.card_answer(call_id[6:], choice, seq)
        tid, _, aid = call_id.partition(":")
        ticket = self.store.get_ticket(tid)
        if not ticket or not aid:
            return "", "not_found"
        action = next((a for a in ticket["outbound"]
                       if a.get("action_id") == aid and a.get("kind") == "dispatch_confirm"), None)
        if not action or action["status"] != "sent":
            return "", "not_found"
        message_id = action["provider_message_id"]
        if ticket["source"] != "feishu" and not (ticket["source"] == "meegle" and action.get("mobile_owner")):
            return "", "not_found"
        if action.get("answer_channel") == "dispatch_group":
            return message_id, "not_found"
        if action.get("choice"):
            # ack 丢失时可重复回写同一份成功回执，不重复派发或覆盖已生效的选择。
            if action.get("answer_seq") == seq and action["choice"] == choice:
                return message_id, ""
            return "", "not_found"
        if (ticket["workhub_card_id"] != aid or ticket["status"] != "waiting_human"
                or ticket["dispatch_policy"] != "confirm" or ticket["waiting_on"] != "human"):
            return message_id, "not_found"
        transitions = {"执行": ("open", "auto"), "暂缓": ("waiting_human", "confirm"),
                       "取消": ("cancelled", "confirm")}
        if choice not in transitions:
            return message_id, "invalid_answer"
        status, policy = transitions[choice]
        action.update(choice=choice, answer_seq=seq, answered_at=_now())
        # “执行”只打开门禁，等实际启动 Worker 后才通知已派发。
        phase = {"暂缓": "deferred", "取消": "cancelled"}.get(choice, "")
        notice = self._dispatch_notice(ticket, phase)
        reactions = self._choice_reactions(ticket, choice, aid)
        if not self.store.commit_ticket_choice(ticket, aid, status, policy, choice, notice, reactions=reactions):
            return message_id, "not_found"
        if status == "open":
            self._wake_dispatcher()
        return message_id, ""

    def create_ticket_outbound(self, ticket_id: str, kind: str, text: str = "",
                               markdown: str = "",
                               target: dict | None = None) -> dict:
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        kind = str(kind or "").strip()
        if kind not in self._OUTBOUND_KINDS:
            raise ServiceError(f"invalid outbound kind: {kind}")
        text = str(text or "").strip()
        markdown = str(markdown or "").strip()
        if not text and not markdown:
            raise ServiceError("text or markdown is required")
        if (kind in ("ask_user", "notify_user") and ticket["workhub_card_id"]
                and ticket["dispatch_policy"] == "confirm"):
            raise ServiceError("该工单由 WorkHub 本人确认卡处理，请勿重复发送审批消息")
        resolved_target = self._resolve_outbound_target(ticket, kind, target or {})
        action = self._new_outbound_action(ticket, kind, resolved_target, text, markdown)
        self.store.add_ticket_outbound(ticket["ticket_id"], action)
        self.store.add_ticket_history(
            ticket["ticket_id"], "outbound_queued",
            f"{kind} -> {resolved_target.get('chat_name') or resolved_target.get('chat_id') or resolved_target.get('open_chat_id') or resolved_target.get('user_id') or '-'}: {(text or markdown)[:200]}")
        if kind == "ask_user" and str(ticket.get("status") or "") not in _TICKET_CLOSED_STATUSES:
            cur = self.store.get_ticket(ticket["ticket_id"]) or ticket
            self.store.update_ticket(
                ticket["ticket_id"], status="waiting_human", waiting_on="user",
                open_question=text[:500] or markdown[:500])
            self.store.add_ticket_history(
                ticket["ticket_id"], "status", "waiting_human (ask_user outbound)")
        return {"ok": True, "action": action,
                "ticket": self.get_ticket(ticket["ticket_id"])}

    def process_outbound_once(self, now: float | None = None) -> dict:
        from .adapters import process_outbound_once
        return process_outbound_once(self, self.cfg, now=now)

    def get_thread(self, thread_id: str) -> dict:
        thread = self.store.get_thread(str(thread_id or "").strip())
        if not thread:
            raise NotFound(f"thread not found: {thread_id}")
        return self._thread_view(thread, include_messages=True)

    def list_threads(self, super_id: str | None = None) -> list[dict]:
        if super_id:
            self._require_super(super_id)
        rows = self.store.list_threads(super_id=super_id or None)
        return [self._thread_view(t, include_messages=False) for t in rows]

    def subscribe_thread(self, thread_id: str, ticket_id: str, mode: str = "active") -> dict:
        mode = str(mode or "active").strip() or "active"
        if mode not in ("active", "context"):
            raise ServiceError("subscription mode must be active or context")
        thread = self.store.get_thread(str(thread_id or "").strip())
        if not thread:
            raise NotFound(f"thread not found: {thread_id}")
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        if ticket.get("super_id") != thread.get("super_id"):
            raise ServiceError("thread and ticket belong to different superagents")
        self.store.subscribe_thread(thread["thread_id"], ticket["ticket_id"], mode=mode)
        update = {}
        if not (ticket.get("origin_thread_id") or ""):
            update["origin_thread_id"] = thread["thread_id"]
        if update:
            self.store.update_ticket(ticket["ticket_id"], **update)
        self.store.add_ticket_history(
            ticket["ticket_id"], "thread_subscribed",
            f"thread {thread['thread_id']} subscribed mode={mode}")
        return self.get_thread(thread["thread_id"])

    def unsubscribe_thread(self, thread_id: str, ticket_id: str) -> dict:
        thread = self.store.get_thread(str(thread_id or "").strip())
        if not thread:
            raise NotFound(f"thread not found: {thread_id}")
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        self.store.unsubscribe_thread(thread["thread_id"], str(ticket_id or "").strip())
        if ticket:
            self.store.add_ticket_history(
                ticket["ticket_id"], "thread_unsubscribed",
                f"thread {thread['thread_id']} unsubscribed")
        return self.get_thread(thread["thread_id"])

    def find_tickets_by_external_ref(self, ref_type: str, ref_id: str,
                                     super_id: str | None = None,
                                     include_closed: bool = False) -> list[dict]:
        ref_type = str(ref_type or "").strip()
        ref_id = str(ref_id or "").strip()
        if not ref_type or not ref_id:
            raise ServiceError("ref_type and ref_id are required")
        if super_id:
            self._require_super(super_id)
        rows = self.store.list_tickets(super_id=super_id or None, include_closed=include_closed,
                                       limit=500)
        out = []
        for ticket in rows:
            for ref in ticket.get("external_refs") or []:
                if not isinstance(ref, dict):
                    continue
                if (str(ref.get("type") or "") == ref_type
                        and str(ref.get("id") or "") == ref_id):
                    out.append(self._ticket_view(ticket, include_workers=False))
                    break
        return out

    def _apply_thread_input(self, ticket: dict, thread_id: str, external_msg_id: str,
                            sender: str, text: str, urgent: bool = False,
                            defer_dispatch: bool = False) -> tuple[dict, bool, bool, bool, bool]:
        tid = ticket["ticket_id"]
        ticket_input = self.store.add_ticket_input(
            tid, thread_id, external_msg_id, sender, text, status="pending")
        self.store.update_thread(thread_id, last_active_at=_now())
        self.store.add_ticket_history(
            tid, "thread_input",
            f"from {thread_id} {sender or '-'}: {str(text or '')[:300]}")
        old_status = ticket.get("status") or ""
        policy = str(ticket.get("dispatch_policy") or "manual")
        waiting_confirmation = (old_status == "waiting_human"
                                and policy == "confirm")
        reopened = False
        resumed = False
        pending_transition = False
        if waiting_confirmation:
            # confirm 工单等待人工确认期间收到新消息：只记录，不回到 open 触发反复 attention
            pass
        elif defer_dispatch and not urgent:
            if (old_status in _TICKET_CLOSED_STATUSES
                    or old_status in ("waiting_human", "idle")):
                pending_transition = True
        else:
            reopened, resumed = self._resume_or_reopen_ticket_for_input(
                tid, "thread message")
        if not defer_dispatch and not waiting_confirmation:
            self._wake_dispatcher()
        return ticket_input, reopened, resumed, pending_transition, waiting_confirmation

    def ingest_thread_message(self, super_id: str | None = None, source: str = "",
                              external_id: str = "", thread_id: str = "",
                              text: str = "", sender: str = "",
                              external_msg_id: str = "", channel_ref: dict | None = None,
                              ticket_id: str = "", title: str = "",
                              urgent: bool = False,
                              defer_dispatch: bool = False) -> dict:
        """话题消息入口：幂等记录 -> 明确指向/单工单直投 -> 否则返回 needs_routing 待研判。"""
        sup = self._require_super(super_id)
        if thread_id:
            thread = self.store.get_thread(str(thread_id).strip())
            if not thread:
                raise NotFound(f"thread not found: {thread_id}")
            if thread.get("super_id") != sup["super_id"]:
                raise ServiceError("thread belongs to another superagent")
        else:
            thread = self.register_thread(
                sup["super_id"], source=source, external_id=external_id,
                title=title, channel_ref=channel_ref)
        tid = thread["thread_id"]
        msg_id = str(external_msg_id or "").strip() or ("local-" + uuid.uuid4().hex)
        existing_msg = self.store.find_thread_message(tid, msg_id)
        if existing_msg:
            routed = str(existing_msg.get("routed_ticket_id") or "")
            return {
                "ok": True, "duplicate": True, "disposition": existing_msg.get("disposition") or "",
                "thread_id": tid, "message": existing_msg,
                "message_seq": existing_msg.get("seq"),
                "target_ticket_id": routed,
            }

        target = None
        explicit_tid = str(ticket_id or "").strip()
        if not explicit_tid:
            m = re.search(r"\b(t-[0-9a-f]{9})\b", str(text or ""))
            if m:
                explicit_tid = m.group(1)
        if explicit_tid:
            target = self.store.get_ticket(explicit_tid)
            if not target:
                raise NotFound(f"ticket not found: {explicit_tid}")
            if target.get("super_id") != sup["super_id"]:
                raise ServiceError("ticket belongs to another superagent")
            sub = self.store.get_subscription(tid, explicit_tid)
            if not sub or not sub.get("active"):
                self.subscribe_thread(tid, explicit_tid, mode="active")
        else:
            active_tickets = []
            for sub in self.store.list_thread_subscriptions(tid):
                if not sub.get("active"):
                    continue
                if (sub.get("mode") or "active") != "active":
                    continue
                ticket = self.store.get_ticket(sub["ticket_id"])
                if ticket and str(ticket.get("status") or "") not in _TICKET_CLOSED_STATUSES:
                    active_tickets.append(ticket)
            if len(active_tickets) == 1:
                target = active_tickets[0]
            else:
                message = self.store.add_thread_message(
                    tid, msg_id, sender, text, "needs_routing", "")
                self.store.update_thread(tid, last_active_at=_now())
                return {
                    "ok": True, "duplicate": False, "disposition": "needs_routing",
                    "thread_id": tid, "message": message, "message_seq": message.get("seq"),
                    "target_ticket_id": "",
                    "candidates": [self._ticket_brief(t) for t in active_tickets],
                }

        ticket_input, reopened, resumed, pending_transition, waiting_confirmation = \
            self._apply_thread_input(target, tid, msg_id, sender, text,
                                     urgent=urgent, defer_dispatch=defer_dispatch)
        message = self.store.add_thread_message(
            tid, msg_id, sender, text, "routed", target["ticket_id"])
        return {
            "ok": True, "duplicate": False, "disposition": "routed",
            "thread_id": tid, "message": message, "message_seq": message.get("seq"),
            "target_ticket_id": target["ticket_id"],
            "ticket": self.get_ticket(target["ticket_id"]),
            "input": ticket_input, "reopened": reopened, "resumed": resumed,
            "pending_transition": pending_transition,
            "waiting_confirmation": waiting_confirmation,
        }

    def route_thread_message(self, thread_id: str, external_msg_id: str,
                             ticket_id: str = "", new_ticket: dict | None = None) -> dict:
        thread = self.store.get_thread(str(thread_id or "").strip())
        if not thread:
            raise NotFound(f"thread not found: {thread_id}")
        tid = thread["thread_id"]
        msg = self.store.find_thread_message(tid, str(external_msg_id or "").strip())
        if not msg:
            raise NotFound(f"thread message not found: {external_msg_id}")
        if msg.get("disposition") == "routed" and msg.get("routed_ticket_id"):
            return {
                "ok": True, "duplicate": True, "disposition": "routed",
                "thread_id": tid, "message": msg, "message_seq": msg.get("seq"),
                "target_ticket_id": msg.get("routed_ticket_id"),
            }
        target = None
        if isinstance(new_ticket, dict) and new_ticket:
            title = str(new_ticket.get("title") or "").strip()
            if not title:
                raise ServiceError("new_ticket.title is required")
            target = self.create_ticket(
                super_id=thread["super_id"], title=title,
                kind=str(new_ticket.get("kind") or "task"),
                summary=str(new_ticket.get("summary") or ""),
                priority=int(new_ticket.get("priority") or 0),
                source=str(new_ticket.get("source") or thread.get("source") or "superagent"),
                requester=str(new_ticket.get("requester") or ""),
                cwd=new_ticket.get("cwd"),
                external_refs=new_ticket.get("external_refs"),
                deliverables=new_ticket.get("deliverables"),
                thread_id=tid,
                workflow=str(new_ticket.get("workflow") or ""),
                worker_agent=new_ticket.get("worker_agent") or "",
                instructions=str(new_ticket.get("instructions") or ""),
                dispatch_policy=str(new_ticket.get("dispatch_policy") or "manual"))
        elif ticket_id:
            target = self.store.get_ticket(str(ticket_id).strip())
            if not target:
                raise NotFound(f"ticket not found: {ticket_id}")
            if target.get("super_id") != thread.get("super_id"):
                raise ServiceError("ticket belongs to another superagent")
            sub = self.store.get_subscription(tid, target["ticket_id"])
            if not sub or not sub.get("active"):
                self.subscribe_thread(tid, target["ticket_id"], mode="active")
        else:
            raise ServiceError("ticket_id or new_ticket is required")
        ticket_input, reopened, resumed, pending_transition, waiting_confirmation = \
            self._apply_thread_input(
                target, tid, msg.get("external_msg_id") or "", msg.get("sender") or "",
                msg.get("text") or "")
        self.store.update_thread_message(
            msg["seq"], disposition="routed", routed_ticket_id=target["ticket_id"])
        updated_msg = self.store.get_thread_message(msg["seq"]) or msg
        return {
            "ok": True, "duplicate": False, "disposition": "routed",
            "thread_id": tid, "message": updated_msg, "message_seq": updated_msg.get("seq"),
            "target_ticket_id": target["ticket_id"],
            "ticket": self.get_ticket(target["ticket_id"]),
            "input": ticket_input, "reopened": reopened, "resumed": resumed,
            "pending_transition": pending_transition,
            "waiting_confirmation": waiting_confirmation,
        }

    # ------------------------------------------------------------------
    # worker 生命周期
    # ------------------------------------------------------------------
    def spawn_worker(self, super_id: str | None, task: str, title: str = "",
                     cwd: str | None = None, model: str = "",
                     acp_cli: str | None = None, ticket_id: str | None = None,
                     kind: str = "task", summary: str = "", external_refs=None,
                     deliverables=None, source: str = "superagent",
                     thread_id: str = "", workflow: str = "",
                     instructions: str = "", dispatch_policy: str = "manual",
                     worker_agent: str = "") -> dict:
        if not task or not task.strip():
            raise ServiceError("task is required")
        sup = self._require_super(super_id)
        worker_id = "w-" + uuid.uuid4().hex[:9]
        work_cwd = os.path.abspath(cwd or sup.get("cwd") or self.default_cwd)
        task_text = task.strip()
        worker_title = (title or task_text.splitlines()[0])[:100]
        ticket = None
        if ticket_id:
            ticket = self.store.get_ticket(str(ticket_id).strip())
            if not ticket:
                raise NotFound(f"ticket not found: {ticket_id}")
            if ticket.get("super_id") != sup["super_id"]:
                raise ServiceError("ticket belongs to another superagent")
            if not cwd and ticket.get("cwd"):
                work_cwd = os.path.abspath(ticket["cwd"])
            if ticket.get("worker_agent"):
                if acp_cli or (worker_agent and self._managed_backend(worker_agent, None, work_cwd)
                               != ticket["worker_agent"]):
                    raise ServiceError("worker_agent does not match the ticket")
                worker_agent = ticket["worker_agent"]
        choice = worker_agent or ("" if acp_cli else self.cfg.worker_agent)
        backend = self._managed_backend(choice, acp_cli, work_cwd)
        if ticket:
            if thread_id:
                self.subscribe_thread(thread_id, ticket["ticket_id"], mode="active")
        else:
            ticket = self.create_ticket(
                super_id=sup["super_id"], title=worker_title, kind=kind or "task",
                summary=summary or task_text[:500], source=source or "superagent",
                cwd=work_cwd, external_refs=external_refs, deliverables=deliverables,
                thread_id=thread_id, workflow=workflow, instructions=instructions,
                dispatch_policy=dispatch_policy, worker_agent=choice)
        self.store.create_worker(
            worker_id=worker_id, super_id=sup["super_id"], title=worker_title,
            prompt=task_text, backend=backend, cwd=work_cwd, model=model or "",
            status="queued", ticket_id=ticket["ticket_id"])
        extra_inputs = self._consume_ticket_inputs(ticket["ticket_id"])
        final_prompt = task_text + ("\n\n" + extra_inputs if extra_inputs else "")
        self._start_worker_turn(worker_id, final_prompt, is_new=True)
        return self.get_worker(worker_id)

    def continue_worker(self, worker_id: str, prompt: str = "") -> dict:
        worker = self.store.get_worker(worker_id)
        if not worker:
            raise NotFound(f"worker not found: {worker_id}")
        prompt = str(prompt or "").strip()
        with self._lock:
            turn = self._turns.get(worker_id)
        if turn is not None:
            raise ServiceError("worker is busy")
        if not worker.get("conversation_id"):
            raise ServiceError("worker has no conversation_id yet")
        tid = str(worker.get("ticket_id") or "").strip()
        extra_inputs = self._consume_ticket_inputs(tid) if tid else ""
        if not prompt and not extra_inputs:
            raise ServiceError("prompt is required")
        final_prompt = "\n\n".join(p for p in (prompt, extra_inputs) if p)
        self._start_worker_turn(worker_id, final_prompt, is_new=False)
        return self.get_worker(worker_id)

    def continue_ticket(self, ticket_id: str, prompt: str = "",
                        worker_id: str = "") -> dict:
        """用已有 worker 继续工单；prompt 留空时自动消费工单 pending inputs。"""
        ticket = self.store.get_ticket(str(ticket_id or "").strip())
        if not ticket:
            raise NotFound(f"ticket not found: {ticket_id}")
        workers = self.store.list_ticket_workers(ticket["ticket_id"])
        chosen = None
        if worker_id:
            for w in workers:
                if w["worker_id"] == worker_id:
                    chosen = w
                    break
            if not chosen:
                raise NotFound(f"worker {worker_id} not found on ticket {ticket_id}")
        elif workers:
            chosen = workers[-1]
        if not chosen:
            raise ServiceError("ticket has no worker yet; use spawn_worker with ticket_id")
        self.continue_worker(chosen["worker_id"], prompt)
        return self.get_ticket(ticket["ticket_id"])

    def stop_worker(self, worker_id: str) -> dict:
        worker = self.store.get_worker(worker_id)
        if not worker:
            raise NotFound(f"worker not found: {worker_id}")
        with self._lock:
            turn = self._turns.get(worker_id)
        self._release_worker_interactions(worker_id)
        if turn is not None and not turn.cancelled:
            turn.cancel()
            return {"ok": True, "worker_id": worker_id, "status": "stopping"}
        status = worker.get("status") or ""
        if status not in ("stopped", "completed", "failed"):
            self._finalize_worker(worker_id, "stopped", worker.get("result") or "",
                                  "stopped by request", source="turn")
        return self.get_worker(worker_id)

    def adopt_session(self, super_id: str | None, conversation_id: str,
                      title: str = "", cwd: str | None = None) -> dict:
        if not conversation_id or not conversation_id.strip():
            raise ServiceError("conversation_id is required")
        sup = self._require_super(super_id)
        conv = conversation_id.strip()
        if any(ep.get("session_id") == conv for ep in self.store.endpoints()):
            raise ServiceError("session already registered for peer delivery")
        existing = self.store.find_worker_by_conversation(conv)
        if existing:
            return self.get_worker(existing["worker_id"])
        worker_id = "w-" + uuid.uuid4().hex[:9]
        work_cwd = os.path.abspath(cwd or sup.get("cwd") or self.default_cwd)
        worker_title = title or conv[:12]
        ticket = self.create_ticket(
            super_id=sup["super_id"], title=worker_title, kind="task",
            summary="adopted external session", source="adopted", cwd=work_cwd)
        self.store.update_ticket(ticket["ticket_id"], status="idle",
                                 active_worker_id=worker_id, waiting_on="")
        self.store.add_ticket_history(
            ticket["ticket_id"], "worker_adopted", f"adopted session {conv} as worker {worker_id}")
        self.store.create_worker(
            worker_id=worker_id, super_id=sup["super_id"], title=worker_title,
            prompt="", backend=sup.get("acp_cli") or self.cfg.acp_cli,
            cwd=work_cwd, conversation_id=conv, status="idle", external=True,
            ticket_id=ticket["ticket_id"])
        return self.get_worker(worker_id)

    def unbind_worker(self, worker_id: str) -> dict:
        """解绑一个 worker：取消进行中的回合并移除受管关系/事件（会话本身保留在 IDE）。"""
        worker = self.store.get_worker(worker_id)
        if not worker:
            raise NotFound(f"worker not found: {worker_id}")
        with self._lock:
            turn = self._turns.get(worker_id)
        self._release_worker_interactions(worker_id)
        stopped = False
        if turn is not None and not turn.cancelled:
            try:
                turn.cancel()
                stopped = True
            except Exception:
                pass
        self.store.delete_events_for_worker(worker_id)
        self.store.delete_worker(worker_id)
        tid = str(worker.get("ticket_id") or "")
        if tid:
            ticket = self.store.get_ticket(tid)
            if ticket and ticket.get("active_worker_id") == worker_id:
                self.store.update_ticket(
                    tid, active_worker_id="",
                    status="open" if ticket.get("status") == "working" else ticket.get("status"),
                    waiting_on="")
                self.store.add_ticket_history(
                    tid, "worker_unbound", f"worker {worker_id} unbound")
        with self._lock:
            self._live.pop(worker_id, None)
        return {
            "ok": True, "unbound": True, "worker_id": worker_id,
            "conversation_id": worker.get("conversation_id"),
            "cancelled_running": stopped,
        }

    def unbind_superagent(self, super_id: str) -> dict:
        """解绑 superagent（可传 super_id 或 conversation_id）：解除其绑定并释放受管 workers。"""
        sup = self.store.get_super(super_id) or self.store.get_super_by_conversation(super_id)
        if not sup:
            raise NotFound(f"superagent not found: {super_id}")
        sid = sup["super_id"]
        with self._lock:
            wake_turn = self._wake_turns.get(sid)
        if wake_turn is not None and not wake_turn.cancelled:
            try:
                wake_turn.cancel()
            except Exception:
                pass
        workers = self.store.list_workers(sid)
        for w in workers:
            wid = w["worker_id"]
            self._release_worker_interactions(wid)
            with self._lock:
                turn = self._turns.get(wid)
            if turn is not None and not turn.cancelled:
                try:
                    turn.cancel()
                except Exception:
                    pass
            self.store.delete_events_for_worker(wid)
            self.store.delete_worker(wid)
            with self._lock:
                self._live.pop(wid, None)
        self.store.delete_events_for_super(sid)
        self.store.delete_tickets_for_super(sid)
        self.store.delete_super(sid)
        with self._lock:
            self._last_wake_error.pop(sid, None)
        return {
            "ok": True, "unbound": True, "super_id": sid,
            "conversation_id": sup.get("conversation_id"),
            "unbound_workers": len(workers),
        }

    def list_recent_sessions(self, cwd: str | None = None, limit: int = 20,
                             include_all_workspaces: bool = False) -> list[dict]:
        """列出最近的 CodeBuddy 会话并标注是否已被本服务托管（superagent/worker）。"""
        work_cwd = "" if include_all_workspaces else os.path.abspath(cwd or self.default_cwd)
        sessions = recent_sessions(
            cwd=work_cwd, limit=limit, transcript_home=self.cfg.transcript_home,
            include_all_workspaces=include_all_workspaces)
        for item in sessions:
            self._annotate_session(item)
        return sessions

    def get_session_detail(self, conversation_id: str) -> dict:
        conv = str(conversation_id or "").strip()
        if not conv:
            raise ServiceError("conversation_id is required")
        detail = session_detail(conv, transcript_home=self.cfg.transcript_home)
        if not detail:
            raise NotFound(f"session not found: {conv}")
        self._annotate_session(detail)
        return detail

    def _annotate_session(self, item: dict) -> None:
        conv = str(item.get("conversation_id") or "")
        sup = self.store.get_super_by_conversation(conv) if conv else None
        worker = self.store.find_worker_by_conversation(conv) if conv else None
        if sup:
            item["managed_as"] = "superagent"
            item["managed_id"] = sup["super_id"]
        elif worker:
            item["managed_as"] = "worker"
            item["managed_id"] = worker["worker_id"]
            with self._lock:
                live_phase = self._live.get(worker["worker_id"], {}).get("phase") or ""
            item["worker_status"] = live_phase or worker.get("status") or ""
        else:
            item["managed_as"] = ""
            item["managed_id"] = ""

    def _start_worker_turn(self, worker_id: str, prompt: str, is_new: bool,
                           mail_id: str = "") -> None:
        with self._lock:
            existing = self._turns.get(worker_id)
            if existing is not None:
                raise ServiceError("worker is busy")
            turn = AcpTurn()
            self._turns[worker_id] = turn
            self._live[worker_id] = {"phase": "starting", "current_tool": ""}
        self.store.update_worker(worker_id, status="starting", error="",
                                 completed_at=None, turn_started_at=_now())
        self._ticket_on_worker_started(worker_id)
        t = threading.Thread(
            target=self._worker_turn_main, args=(worker_id, prompt, is_new, turn, mail_id),
            daemon=True, name=f"worker-{worker_id[:8]}")
        with self._lock:
            self._worker_threads[worker_id] = t
        t.start()

    def _worker_turn_main(self, worker_id: str, prompt: str, is_new: bool,
                          turn: AcpTurn, mail_id: str = "") -> None:
        live = self._live.setdefault(worker_id, {"phase": "starting", "current_tool": ""})

        def on_event(ev: dict) -> None:
            kind = ev.get("kind")
            if kind == "system" and ev.get("subtype") == "init":
                sid = ev.get("session_id")
                if sid:
                    w = self.store.get_worker(worker_id)
                    if w and not w.get("conversation_id"):
                        self.store.update_worker(worker_id, conversation_id=sid)
                    live["conversation_id"] = sid
                live["phase"] = "running"
            elif kind == "thinking_delta":
                live["phase"] = "thinking"
            elif kind in ("text_delta", "text"):
                live["phase"] = "responding"
                live["current_tool"] = ""
            elif kind == "tool_use":
                live["phase"] = "tool"
                live["current_tool"] = str(ev.get("tool") or "")
            elif kind == "tool_result":
                live["phase"] = "running"
                live["current_tool"] = ""
            elif kind == "result":
                live["phase"] = "finishing"

        message = self.store.agent_message(mail_id) if mail_id else None
        full_access = self.mail.reviews.full_access(message) if message else False

        def on_interaction(kind: str, payload: dict):
            if message:
                if message["kind"] == "task":
                    return self.mail.reviews.acp(message, turn, kind, payload)
                if kind == "permission" and self.cfg.approval_policy != "ask":
                    return {"outcome": {"outcome": "cancelled"}}
            return self._handle_interaction(worker_id, kind, payload)

        worker = self.store.get_worker(worker_id) or {}
        conv_id = None if is_new else worker.get("conversation_id")
        retry_limit = 0
        backoff = 0.0
        if is_new:
            retry_limit = max(0, int(getattr(self.cfg, "worker_spawn_retries", 1) or 0))
            backoff = max(0.0, float(
                getattr(self.cfg, "worker_spawn_retry_backoff_sec", 1.5) or 0.0))
        attempt = 0
        status = "failed"
        result_text = ""
        error_text = ""
        while True:
            attempt += 1
            status = "failed"
            result_text = ""
            error_text = ""
            try:
                self.store.update_worker(worker_id, status="running")
                live["phase"] = "running"
                live["current_tool"] = ""
                res = run_turn(
                    prompt=prompt,
                    conversation_id=conv_id,
                    cwd=worker.get("cwd") or self.default_cwd,
                    acp_cli=worker.get("backend") or self.cfg.acp_cli,
                    **self.mail.managed_launch(worker.get("backend") or self.cfg.acp_cli,
                                               worker.get("cwd") or self.default_cwd),
                    model=worker.get("model") or None,
                    turn=turn,
                    on_event=on_event,
                    on_interaction=on_interaction,
                    preserve_mode=bool(mail_id) and not full_access,
                    dispatch_full_access=full_access,
                    mcp_servers=self.mail.peer_tools(worker_id, mail_id),
                    timeout=self._turn_timeout(),
                )
                final_sid = str(res.get("session_id") or conv_id or "")
                if is_new and final_sid:
                    self.store.update_worker(worker_id, conversation_id=final_sid)
                result_text = (res.get("result") or "").strip()
                if not mail_id and not result_text and final_sid:
                    try:
                        result_text = last_assistant_text(
                            final_sid, self.cfg.transcript_home)
                    except Exception:
                        result_text = ""
                cancelled = bool(res.get("cancelled"))
                if cancelled:
                    status = "stopped"
                    error_text = "cancelled"
                elif res.get("is_error"):
                    status = "failed"
                    error_text = str(res.get("error") or res.get("stop_reason") or "failed")
                else:
                    status = "completed"
            except Exception as e:
                if turn.cancelled:
                    status = "stopped"
                    error_text = "cancelled"
                else:
                    status = "failed"
                    error_text = str(e)
                    logger.warning("worker %s turn failed: %s", worker_id, error_text)
            if (status == "failed" and attempt <= retry_limit
                    and not turn.cancelled
                    and _is_transient_spawn_error(error_text)):
                logger.warning(
                    "worker %s transient spawn failure (attempt %d/%d), retry in %.1fs: %s",
                    worker_id, attempt, retry_limit + 1, backoff, error_text)
                self.store.update_worker(
                    worker_id, status="starting", error="", completed_at=None)
                live["phase"] = "starting"
                live["current_tool"] = ""
                if not self._retry_wait(backoff, turn):
                    if turn.cancelled:
                        status = "stopped"
                        error_text = "cancelled"
                    break
                continue
            break

        with self._lock:
            still_current = self._turns.get(worker_id) is turn
            shutting_down = self._shutting_down
        # 服务停止时取消的在途回合不算 worker 终态，保留 running 交给下次启动的恢复器接管
        if still_current and not (shutting_down and turn.cancelled):
            self._finalize_worker(worker_id, status, result_text, error_text or "",
                                  source="turn")
            if mail_id:
                summary = (result_text or status) if status == "completed" else f"worker {status}"
                self.store.finish_message(worker_id, mail_id, summary[:64000], status != "completed")
        with self._lock:
            if self._turns.get(worker_id) is turn:
                self._turns.pop(worker_id, None)
            if self._worker_threads.get(worker_id) is threading.current_thread():
                self._worker_threads.pop(worker_id, None)

    def _retry_wait(self, seconds: float, turn: AcpTurn) -> bool:
        """退避等待并响应 turn 取消；返回 False 表示应中止重试。"""
        deadline = time.time() + max(0.0, float(seconds or 0.0))
        while True:
            if turn.cancelled or self._stop_event.is_set():
                return False
            remaining = deadline - time.time()
            if remaining <= 0:
                return True
            time.sleep(min(0.05, remaining))

    def _finalize_worker(self, worker_id: str, status: str, result_text: str,
                         error_text: str, since: str | None = None,
                         source: str = "") -> bool:
        """幂等写回 worker 终态并补发一次终态事件。返回是否新产生了事件。"""
        with self._lock:
            worker = self.store.get_worker(worker_id)
            if not worker:
                return False
            if source == "recovery":
                turn = self._turns.get(worker_id)
                if turn is not None and not turn.cancelled:
                    return False
            ref = since or worker.get("turn_started_at") or worker.get("updated_at")
            update = dict(status=status, result=result_text,
                          error=error_text or "", completed_at=_now())
            if ref and not worker.get("turn_started_at"):
                update["turn_started_at"] = ref
            self.store.update_worker(worker_id, **update)
            live = self._live.setdefault(worker_id, {"phase": "", "current_tool": ""})
            live["phase"] = {"completed": "done", "failed": "failed"}.get(status, "stopped")
            live["current_tool"] = ""
            live.pop("recovery", None)
            self._release_worker_interactions(worker_id)
            return self._on_worker_finalized(
                worker_id, status, result_text, error_text or "", ref, source)

    def _on_worker_finalized(self, worker_id: str, status: str, result_text: str,
                             error_text: str, ref: str | None, source: str = "") -> bool:
        self._ticket_on_worker_finalized(worker_id, status, result_text, error_text)
        return self._emit_worker_event(worker_id, status, result_text, error_text,
                                       since=ref, source=source)

    def _emit_worker_event(self, worker_id: str, status: str,
                           result_text: str, error_text: str,
                           since: str | None = None,
                           source: str = "") -> bool:
        worker = self.store.get_worker(worker_id)
        if not worker:
            return False
        event_type = {
            "completed": "worker_completed",
            "failed": "worker_failed",
            "stopped": "worker_stopped",
        }.get(status, "worker_event")
        if since and event_type in _TERMINAL_EVENT_TYPES:
            if self.store.has_worker_event_since(worker_id, _TERMINAL_EVENT_TYPES, since):
                logger.info("skip duplicate %s event for worker %s", event_type, worker_id)
                return False
        title = (worker.get("title") or "")[:80]
        head = f"worker {worker_id} ({title}) {status}"
        if status == "completed":
            excerpt = (result_text or "(无文本输出)")[:1500]
            summary = f"{head}: {excerpt}"
        elif status == "failed":
            summary = f"{head}: {(error_text or result_text or 'failed')[:1000]}"
        else:
            summary = f"{head}: {error_text or 'stopped'}"
        payload = {
            "worker_id": worker_id,
            "conversation_id": worker.get("conversation_id"),
            "ticket_id": worker.get("ticket_id") or "",
            "status": status,
            "result_excerpt": (result_text or "")[:3000],
            "error": (error_text or "")[:1000],
        }
        if source:
            payload["source"] = source
        self.store.add_event(worker["super_id"], worker_id, event_type, summary, payload)
        return True

    def _wake_dispatcher(self) -> None:
        try:
            self._dispatch_wakeup.set()
        except Exception:
            pass

    def _emit_ticket_event(self, super_id: str, event_type: str, summary: str,
                           payload: dict | None = None) -> int:
        body = dict(payload or {})
        body.setdefault("details", summary)
        return self.store.add_event(super_id, None, event_type, summary, body)

    def _ticket_has_active_worker(self, workers: list[dict]) -> bool:
        for w in workers:
            wid = w.get("worker_id")
            with self._lock:
                tracked = wid in self._turns
            if tracked:
                return True
            if (w.get("status") or "") in ("queued", "starting", "running", "needs_attention"):
                return True
        return False

    def _build_dispatch_prompt(self, ticket: dict) -> str:
        lines = [
            "[Ticket Dispatch]",
            f"工单: {ticket.get('ticket_id') or ''} | {ticket.get('title') or ''}",
        ]
        if ticket.get("kind"):
            lines.append(f"类型: {ticket.get('kind')}")
        summary = str(ticket.get("summary") or "").strip()
        if summary:
            lines.append(f"任务: {summary}")
        workflow = str(ticket.get("workflow") or "").strip()
        if workflow:
            lines.append(f"工作流/技能: {workflow}")
        instructions = str(ticket.get("instructions") or "").strip()
        if instructions:
            lines.append(f"要求:\n{instructions}")
        refs = ticket.get("external_refs") or []
        if refs:
            lines.append("外部单据/引用:")
            for ref in refs:
                if not isinstance(ref, dict):
                    continue
                bits = [str(ref.get(k)) for k in ("type", "id", "title", "url", "path")
                        if ref.get(k)]
                if bits:
                    lines.append("- " + " | ".join(bits))
        return "\n".join(lines)

    def _dispatcher_loop(self) -> None:
        interval = max(0.05, float(getattr(self.cfg, "dispatcher_poll_interval_sec", 2.0) or 2.0))
        while not self._stop_event.is_set():
            self._dispatch_wakeup.clear()
            try:
                self._dispatcher_once()
            except Exception:
                logger.exception("dispatcher tick failed")
            if self._stop_event.is_set():
                break
            self._dispatch_wakeup.wait(interval)
            if self._stop_event.is_set():
                break

    def _adapter_held_ticket_ids(self) -> set[str]:
        """读取适配器持久化缓冲中尚未 flush 的工单输入，窗口内暂缓 dispatcher 派发。"""
        held: set[str] = set()
        try:
            states = self.store.list_adapter_state("feishu")
        except Exception:
            return held
        for row in states:
            key = str(row.get("state_key") or "")
            if not key.startswith("pending:"):
                continue
            value = row.get("value")
            if not isinstance(value, dict):
                continue
            pending_items = [x for x in (value.get("items") or []) if isinstance(x, dict)]
            topics = value.get("topics")
            if isinstance(topics, dict):
                for topic in topics.values():
                    if isinstance(topic, dict):
                        pending_items.extend(
                            x for x in (topic.get("items") or []) if isinstance(x, dict))
            for item in pending_items:
                result = item.get("result") if isinstance(item.get("result"), dict) else {}
                if result.get("disposition") == "routed":
                    tid = str(result.get("target_ticket_id") or "")
                    if not tid:
                        ticket = (result.get("ticket")
                                  if isinstance(result.get("ticket"), dict) else {})
                        tid = str(ticket.get("ticket_id") or "")
                    if tid:
                        held.add(tid)
                elif item.get("ticket_id"):
                    held.add(str(item.get("ticket_id")))
        return held

    def _dispatcher_once(self, force: bool = False) -> dict:
        """消费工单的确定性派发循环：只按工单状态/策略/workflow 派发，不做语义判断。"""
        stats: dict = {"dispatched": [], "waiting_confirmation": [], "skipped": 0}
        if not force and not getattr(self.cfg, "dispatcher_enabled", True):
            return stats
        limit = int(getattr(self.cfg, "dispatcher_max_concurrency", 0) or 0)
        active_count = 0
        if limit > 0:
            for w in self.store.list_workers():
                with self._lock:
                    tracked = w["worker_id"] in self._turns
                if tracked or (w.get("status") or "") in (
                        "queued", "starting", "running", "needs_attention"):
                    active_count += 1
        held_tickets = self._adapter_held_ticket_ids()
        tickets = self.store.list_tickets(include_closed=False, limit=500)
        for ticket in reversed(tickets):
            tid = ticket["ticket_id"]
            if tid in held_tickets:
                stats["skipped"] += 1
                continue
            policy = str(ticket.get("dispatch_policy") or "manual")
            if policy not in ("auto", "confirm"):
                continue
            status = str(ticket.get("status") or "")
            if status in ("working", "blocked", "waiting_human"):
                continue
            workers = self.store.list_ticket_workers(tid)
            if self._ticket_has_active_worker(workers):
                continue
            pending = self.store.list_ticket_inputs(tid, pending_only=True, limit=10)
            needs = (status == "open") or (status in ("ready", "failed") and bool(pending))
            if not needs:
                continue
            if policy == "confirm":
                question = self._request_ticket_confirmation(ticket)
                if not question:
                    stats["skipped"] += 1
                    continue
                self._emit_ticket_event(
                    ticket["super_id"], "ticket_attention",
                    f"工单 {tid} ({ticket.get('title') or ''}) 等待确认是否派发",
                    {"ticket_id": tid, "title": ticket.get("title") or "",
                     "workflow": ticket.get("workflow") or "",
                     "instructions": ticket.get("instructions") or "",
                     "details": question})
                stats["waiting_confirmation"].append(tid)
                continue
            if limit > 0 and active_count >= limit:
                if self.cfg.feishu_dispatch_chat_id:
                    self.store.update_ticket(tid, dispatch_notice=self._dispatch_notice(ticket, "queued"))
                stats["skipped"] += 1
                continue
            prompt = self._build_dispatch_prompt(ticket)
            existing_worker = None
            for w in reversed(workers):
                if w.get("conversation_id"):
                    existing_worker = w
                    break
            try:
                if existing_worker is not None:
                    self.continue_worker(existing_worker["worker_id"], prompt)
                    dispatched_worker = existing_worker["worker_id"]
                else:
                    res = self.spawn_worker(
                        ticket["super_id"], prompt,
                        title=ticket.get("title") or "",
                        cwd=ticket.get("cwd") or None, ticket_id=tid)
                    dispatched_worker = res["worker_id"]
                self.store.update_ticket(
                    tid, dispatch_attempts=int(ticket.get("dispatch_attempts") or 0) + 1,
                    last_dispatched_at=_now())
                self.store.add_ticket_history(
                    tid, "dispatched",
                    f"policy=auto worker={dispatched_worker} "
                    f"workflow={ticket.get('workflow') or '-'} attempts="
                    f"{int(ticket.get('dispatch_attempts') or 0) + 1}")
                self._dispatch_errors.pop(tid, None)
                stats["dispatched"].append({"ticket_id": tid,
                                            "worker_id": dispatched_worker})
                active_count += 1
            except Exception as e:
                err = str(e)
                logger.warning("dispatch ticket %s failed: %s", tid, err)
                if self._dispatch_errors.get(tid) != err:
                    self._dispatch_errors[tid] = err
                    self.store.add_ticket_history(tid, "dispatch_failed", err[:500])
                    self.store.update_ticket(tid, dispatch_notice=self._dispatch_notice(ticket, "failed"))
        return stats

    def poll_feishu_once(self, super_id: str | None = None) -> dict:
        from .adapters import FeishuWorkHubAdapter
        adapter = self._feishu_adapter
        if adapter is None:
            sid = (super_id or getattr(self.cfg, "feishu_adapter_super_id", "")
                   or self._require_super(None)["super_id"])
            adapter = FeishuWorkHubAdapter(self, sid, self.cfg)
            self._feishu_adapter = adapter
        return adapter.poll_once()

    def poll_meegle_once(self, super_id: str | None = None) -> dict:
        from .adapters import MeegleAdapter
        adapter = self._meegle_adapter
        if adapter is None:
            sid = (super_id or getattr(self.cfg, "meegle_adapter_super_id", "")
                   or self._require_super(None)["super_id"])
            adapter = MeegleAdapter(self, sid, self.cfg)
            self._meegle_adapter = adapter
        return adapter.poll_once()

    def _changes_base_dir(self) -> str:
        base = str(getattr(self.cfg, "changes_dir", "") or "").strip()
        if not base:
            base = os.path.join(self.default_cwd, "openspec", "changes")
        return os.path.abspath(base)

    @staticmethod
    def _extract_change_title(proposal_text: str, fallback: str) -> str:
        m = re.search(r"<title>(.*?)</title>", proposal_text, flags=re.S | re.I)
        if m:
            title = re.sub(r"\s+", " ", m.group(1)).strip()
            if title:
                return title[:200]
        for line in proposal_text.splitlines():
            s = line.strip()
            if s.startswith("#"):
                title = s.lstrip("#").strip()
                if title:
                    return title[:200]
            elif s and not s.startswith("<"):
                return s[:200]
        return fallback

    def _load_changes_index(self) -> list[dict]:
        base = self._changes_base_dir()
        now = time.time()
        cache = getattr(self, "_changes_cache", None)
        if isinstance(cache, dict) and cache.get("base") == base and now - cache.get("at", 0.0) < 30.0:
            return cache.get("entries") or []
        entries: list[dict] = []
        if os.path.isdir(base):
            try:
                names = sorted(os.listdir(base))
            except Exception:
                names = []
            for name in names:
                if name.startswith(".") or name == "archive":
                    continue
                path = os.path.join(base, name)
                if not os.path.isdir(path):
                    continue
                parts = [name, name.replace("-", " ")]
                proposal_text = ""
                for fname in ("proposal.md", "design.md", "tasks.md"):
                    fp = os.path.join(path, fname)
                    if not os.path.isfile(fp):
                        continue
                    try:
                        with open(fp, "r", encoding="utf-8", errors="replace") as f:
                            content = f.read(20000)
                        if fname == "proposal.md":
                            proposal_text = content
                        parts.append(content)
                    except Exception:
                        pass
                full_text = "\n".join(parts)
                entries.append({
                    "name": name, "path": path,
                    "title": self._extract_change_title(proposal_text, name),
                    "snippet": re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", proposal_text)).strip()[:300],
                    "text": full_text.lower(),
                })
        self._changes_cache = {"base": base, "at": now, "entries": entries}
        return entries

    def list_openspec_changes(self, limit: int = 100) -> list[dict]:
        """列出 openspec/changes 下的变更（供 Superagent 参考判断，不做自动决策）。"""
        entries = self._load_changes_index()
        limit = max(1, min(int(limit or 100), 500))
        return [{"name": e["name"], "path": e["path"], "title": e.get("title") or e["name"],
                 "snippet": e.get("snippet") or ""} for e in entries[:limit]]

    def search_openspec_changes(self, query: str, limit: int = 10) -> list[dict]:
        """按关键词给 openspec 变更候选打分（仅作 Superagent 参考，最终是否匹配由 agent 判断）。"""
        q = str(query or "").lower()
        entries = self._load_changes_index()
        if not q.strip() or not entries:
            return []
        limit = max(1, min(int(limit or 10), 50))
        compact_query = re.sub(r"\s+", "", q)
        tokens = set(re.findall(r"[a-z0-9]{3,}", q))
        bigrams: set[str] = set()
        for seg in re.findall(r"[\u4e00-\u9fff]+", q):
            for i in range(len(seg) - 1):
                bigrams.add(seg[i:i + 2])
        scored = []
        for entry in entries:
            text = entry["text"]
            score = 0.0
            matched = []
            name = entry["name"].lower()
            compact_name = re.sub(r"[^a-z0-9\u4e00-\u9fff]", "", name)
            if len(name) >= 4 and name in q:
                score += 100.0
                matched.append(name)
            elif len(compact_name) >= 6 and compact_name in compact_query:
                score += 100.0
                matched.append(name)
            for tok in tokens:
                if tok in text:
                    score += 3.0 if len(tok) >= 6 else 1.0
                    matched.append(tok)
            for bg in bigrams:
                if bg in text:
                    score += 1.0
                    matched.append(bg)
            scored.append((score, entry, matched))
        scored.sort(key=lambda x: x[0], reverse=True)
        out = []
        for score, entry, matched in scored[:limit]:
            out.append({
                "name": entry["name"], "path": entry["path"],
                "title": entry.get("title") or entry["name"],
                "score": score, "matched": sorted(set(matched)),
                "snippet": entry.get("snippet") or "",
            })
        return out

    def handle_source_message(self, super_id: str | None = None, source: str = "",
                              external_id: str = "", thread_id: str = "",
                              text: str = "", sender: str = "",
                              external_msg_id: str = "", channel_ref: dict | None = None,
                              ticket_id: str = "", title: str = "",
                              external_refs=None, emit_events: bool = True,
                              urgent: bool = False,
                              defer_dispatch: bool = False) -> dict:
        """适配器入口：幂等入库并按规则路由；needs_routing/手动单会发事件唤醒 Superagent。

        emit_events=False 供适配器批量聚合时使用：先逐条落库路由，再调用
        emit_source_events 将整轮消息合并成尽可能少的事件。
        defer_dispatch=True 供非紧急聚合窗口使用：只落库记录输入，不立刻唤醒
        dispatcher，也不立刻修改工单状态，等窗口 flush 时合并处理。
        """
        sup = self._require_super(super_id or None)
        result = self.ingest_thread_message(
            super_id=sup["super_id"], source=source, external_id=external_id,
            thread_id=thread_id, text=text, sender=sender,
            external_msg_id=external_msg_id, channel_ref=channel_ref,
            ticket_id=ticket_id, title=title,
            urgent=urgent, defer_dispatch=defer_dispatch)
        result["super_id"] = sup["super_id"]
        if emit_events:
            self._emit_source_events(sup["super_id"], [{
                "result": result, "source": source, "sender": sender,
                "text": text, "external_msg_id": external_msg_id,
                "external_refs": external_refs, "urgent": urgent,
            }], urgent=urgent)
        elif (not result.get("duplicate")
              and result.get("disposition") == "routed"
              and not defer_dispatch
              and not result.get("waiting_confirmation")):
            self._wake_dispatcher()
        return result

    def emit_source_events(self, super_id: str | None, items: list[dict],
                           urgent: bool = False) -> None:
        """将一批 handle_source_message(emit_events=False) 结果合并后发出事件。"""
        sup = self._require_super(super_id or None)
        self._emit_source_events(sup["super_id"], items, urgent=urgent)

    # ------------------------------------------------------------------
    # Topic Agent 层：飞书话题持久化管理（LLM 归属判定/新建/忽略 + 按配置静默交主 Superagent + 清理）
    # ------------------------------------------------------------------
    _TOPIC_AGENT_ADAPTER = "topic_agent"
    _TOPIC_AGENT_SESSION_KEY = "session"
    _TOPIC_AGENT_CLEANUP_KEY = "last_cleanup_at"
    _TOPIC_AGENT_RULES_VERSION = 8

    _TOPIC_AGENT_RULES = """你是后台独立的 Topic Agent，负责飞书消息的话题归属判定。输入是一批飞书消息，已按会话整理为 conversation_contexts（每个会话包含本批 messages 和同会话更早的 earlier_unassigned_messages），并给出全局 candidate_topics（可跨会话的已有话题）。
核心原则：是否新话题要判断「消息所在的上下文合起来是否构成一个值得跟进的新话题」，不能逐条看，也不能只凭是否私聊、@我、我@别人或紧急。
话题定义：上下文里明确出现一个需要我（或我的助手）了解、跟进、处理或答复的诉求/问题/任务/事项，并具备可理解的前因后果；或是对某个已有候选话题的延续。只是别人之间讨论某个业务事项、同步工作信息或通知，不是需要我答复/处理的诉求。
最重要红线：is_self=true 的消息是账号本人发给别人的话（包括私聊里我向对方提问/安排工作、群里我 @ 别人），不是别人向我提出的诉求，绝不能作为新话题锚点，也不能单独触发回复；但它可以是重要参考上下文：若与已有话题或同批新话题相关，应 merge 进该话题，或放进 new 的 backfill_message_ids 作为上下文；与任何话题无关时才 ignore（ignore 的消息会保留为后续话题的回填上下文）。
判定规则：
1. merge：属于某个已有候选话题（可跨私聊/群/来源，只要内容确实是同一件事）；topic_id 只能选 candidate_topics 中已有 topic_id，或本批 action=new 锚点的 "pending:<锚点 message_id>"（同一件事跨会话也可合并，但不要跨会话硬并无关消息）。
2. new：该会话的上下文合起来确实构成一个新话题。
   - 同一会话上下文里多条消息合起来是同一个新话题时，只选一条最能代表该诉求/触发跟进的锚点消息输出 new；同批其余属于该话题的消息输出 merge 到 "pending:<锚点 message_id>"；更早的上下文消息放进锚点 new 的 backfill_message_ids（只能选同会话 earlier_unassigned_messages 中的消息）。绝不允许同一上下文拆出多个 new。
   - 同一会话确实存在两件互不相关、各自完整的新诉求时才分别 new，且每件仍只选一个锚点；判断不了是否算一个新话题时 ignore，不要 new。
   - 群内其他人的普通聊天、通知、状态同步、文档分享、别人的反馈/补偿/排期讨论、转述他人反馈/数值讨论等，只要上下文里没有形成明确需要我处理或答复的诉求，一律 ignore（或归入相关已有话题）；不要因为出现“需求/问题/方案/反馈/bug”等词就 new。
   - 群聊里没有 trigger 的上下文，只有明确是在向我或替我做某件具体事（出现明确的问句求答复，或请求确认/处理/决策）时才可 new；单纯的信息同步、文档链接分享、别人的工作事项讨论、其他人之间互相 @ 的分工安排（如“@某人 记得更新配表”）即使看起来像工作内容也一律 ignore。拿不准就 ignore。
   - 私聊（dm）里对方对我的观点、附和、回答、追问式吐槽（如“我感觉都行吧”“都可以写脚本”“啥玩意”“发消息就触发吗”）不是向我提出的处理/答复诉求，不要 new，ignore；只有明确向我提问求助/请求处理（如“帮我看看…”“这个怎么解决”）才 new。
   - trigger（dm/at_me/self_at/urgent）只是线索不是判据：私聊、@我、我@别人、紧急消息如果只是闲聊、附和、通知或已有话题内的内容，应 ignore 或 merge；私聊里我（is_self=true）对别人说的话、向别人提问也一律 ignore；不带 trigger 的消息如果与该会话上下文合起来清晰构成一个新话题，可以参与该话题（作为锚点或 pending merge），但不要给每条普通群消息各建话题。
3. ignore：无意义闲聊、通知、刷屏、他人之间与我没有明确处理关系的讨论，或与已有话题无关且不构成新话题的消息。
回溯（backfill）：仅 action=new 或 merge 时可附加 backfill_message_ids，只能选同会话 earlier_unassigned_messages 中构成前因/上下文的更早消息（按时间顺序），不要选无关闲聊/已属于其他话题的消息；没有合适填 []。
不要调用任何工具，只输出严格 JSON（不要 markdown 代码块、不要额外说明）：
{"decisions":[
  {"message_id":"...","action":"merge","topic_id":"tp-...","backfill_message_ids":["..."]},
  {"message_id":"...","action":"merge","topic_id":"pending:m-anchor"},
  {"message_id":"...","action":"new","title":"...","summary":"...","backfill_message_ids":["..."]},
  {"message_id":"...","action":"ignore"}
]}
每条输入消息都必须有且仅有一条 decision。"""

    def process_topic_messages(self, super_id: str | None, messages: list[dict],
                               now: float | None = None) -> dict:
        """飞书适配器每轮 poll 的入口：LLM 判定话题归属 -> 持久化话题 -> 静默交主 Superagent -> 清理。"""
        sup = self._require_super(super_id)
        sid = sup["super_id"]
        now_ts = float(now if now is not None else time.time())
        stats = {"received": 0, "duplicates": 0, "merged": 0, "created": 0,
                 "ignored": 0, "self_messages": 0, "handed": 0, "errors": []}
        msgs: list[dict] = []
        seen_now: set[str] = set()
        for raw in messages or []:
            if not isinstance(raw, dict):
                continue
            mid = str(raw.get("message_id") or "").strip()
            if not mid or mid in seen_now:
                continue
            if self.store.is_message_seen(mid):
                stats["duplicates"] += 1
                continue
            seen_now.add(mid)
            msgs.append(raw)
        stats["received"] = len(msgs)
        self_ids = {str(m.get("message_id") or "") for m in msgs if m.get("is_self")}
        stats["self_messages"] = len(self_ids)
        stats["backfilled"] = 0
        explicit_map: dict[str, dict] = {}
        pending: list[dict] = []
        for msg in msgs:
            mid = str(msg.get("message_id") or "")
            try:
                topic = self._find_explicit_topic(sid, msg)
                if topic is not None:
                    explicit_map[mid] = topic
                    continue
                pending.append(msg)
            except Exception as e:
                stats["errors"].append({"message_id": mid, "stage": "explicit", "error": str(e)})
                logger.warning("topic explicit merge failed (%s): %s", mid, e)
        decisions_all: dict[str, dict] = {}
        max_batch = max(1, int(getattr(self.cfg, "topic_agent_max_batch", 30) or 30))
        for start in range(0, len(pending), max_batch):
            chunk = pending[start:start + max_batch]
            try:
                decisions = self._decide_topic_assignments(sid, chunk, now_ts)
            except Exception as e:
                stats["errors"].append({"stage": "topic_agent", "error": str(e)})
                logger.warning("topic agent decide failed: %s", e)
                decisions = self._fallback_topic_decisions(chunk, {}, now_ts)
            if isinstance(decisions, dict):
                decisions_all.update(decisions)
        for mid in list(decisions_all.keys()):
            decision = decisions_all.get(mid)
            if mid in self_ids and isinstance(decision, dict):
                if str(decision.get("action") or "").strip().lower() == "new":
                    decisions_all[mid] = {"action": "ignore"}
        for mid, decision in list(decisions_all.items()):
            if mid in self_ids or not isinstance(decision, dict):
                continue
            if str(decision.get("action") or "").strip().lower() != "merge":
                continue
            topic_id = str(decision.get("topic_id") or "")
            if not topic_id.startswith("pending:"):
                continue
            if topic_id.split(":", 1)[1] not in self_ids:
                continue
            text = next((str(m.get("text") or "") for m in msgs
                         if str(m.get("message_id") or "") == mid), "").strip()
            decisions_all[mid] = {"action": "new",
                                  "title": (text[:40] or "话题"),
                                  "summary": text[:300]}
        self._coalesce_topic_new_decisions(msgs, decisions_all)
        self._record_recent_messages(sid, msgs)
        batch_ids = {str(m.get("message_id") or "") for m in msgs}
        pending_new_topics: dict[str, str] = {}
        handled: set[str] = set()
        for msg in msgs:
            mid = str(msg.get("message_id") or "")
            if mid in handled:
                continue
            decision = decisions_all.get(mid)
            if not isinstance(decision, dict):
                continue
            if str(decision.get("action") or "").strip().lower() != "new":
                continue
            try:
                members = []
                for other in msgs:
                    other_id = str(other.get("message_id") or "")
                    if other_id == mid or other_id in handled or other_id in explicit_map:
                        continue
                    other_decision = decisions_all.get(other_id)
                    if not isinstance(other_decision, dict):
                        continue
                    if str(other_decision.get("action") or "").strip().lower() != "merge":
                        continue
                    if str(other_decision.get("topic_id") or "") != f"pending:{mid}":
                        continue
                    members.append(other)
                member_ids = {str(m.get("message_id") or "") for m in members}
                ordered_batch = [
                    m for m in msgs
                    if str(m.get("message_id") or "") == mid
                    or str(m.get("message_id") or "") in member_ids]
                backfill_rows = self._resolve_backfill_messages(
                    sid, msg, decision, exclude_ids=batch_ids)
                topic = self._create_topic_from_message(
                    sid, msg, decision, now_ts, backfill_rows=backfill_rows,
                    batch_msgs=ordered_batch)
                topic_id = str(topic["topic_id"])
                pending_new_topics[mid] = topic_id
                self.store.claim_recent_message(mid, topic_id)
                self.store.mark_message_seen(mid, sid, topic_id, "new")
                stats["created"] += 1
                stats["backfilled"] += len(backfill_rows)
                handled.add(mid)
                for member in members:
                    member_id = str(member.get("message_id") or "")
                    self.store.claim_recent_message(member_id, topic_id)
                    self.store.mark_message_seen(member_id, sid, topic_id, "merge")
                    stats["merged"] += 1
                    handled.add(member_id)
            except Exception as e:
                stats["errors"].append({"message_id": mid, "stage": "apply", "error": str(e)})
                logger.warning("topic apply failed (%s): %s", mid, e)
        for msg in msgs:
            mid = str(msg.get("message_id") or "")
            if mid in handled:
                continue
            try:
                if mid in explicit_map:
                    topic = explicit_map[mid]
                    self._merge_message_into_topic(topic, msg, now_ts)
                    self.store.mark_message_seen(mid, sid, topic["topic_id"], "merge")
                    self.store.claim_recent_message(mid, topic["topic_id"])
                    stats["merged"] += 1
                    continue
                decision = decisions_all.get(mid)
                if not isinstance(decision, dict):
                    decision = {"action": "ignore"}
                action = str(decision.get("action") or "ignore").strip().lower()
                if action == "new":
                    continue
                if action == "merge":
                    topic_id = str(decision.get("topic_id") or "")
                    if topic_id.startswith("pending:"):
                        anchor_id = topic_id.split(":", 1)[1]
                        topic_id = pending_new_topics.get(anchor_id, "")
                    topic = self.store.get_topic(topic_id) if topic_id else None
                    if topic and topic.get("super_id") == sid:
                        backfill_rows = self._resolve_backfill_messages(
                            sid, msg, decision, exclude_ids=batch_ids)
                        self._merge_message_into_topic(
                            topic, msg, now_ts, summary=decision.get("summary"),
                            backfill_rows=backfill_rows)
                        self.store.claim_recent_message(mid, topic_id)
                        self.store.mark_message_seen(mid, sid, topic_id, "merge")
                        stats["merged"] += 1
                        stats["backfilled"] += len(backfill_rows)
                        continue
                    action = "ignore"
                self.store.mark_message_seen(mid, sid, "", "ignore")
                stats["ignored"] += 1
            except Exception as e:
                stats["errors"].append({"message_id": mid, "stage": "apply", "error": str(e)})
                logger.warning("topic apply failed (%s): %s", mid, e)
        try:
            flush = self.flush_topic_handoffs(sid, now_ts)
            stats["handed"] = int(flush.get("handed") or 0)
        except Exception as e:
            stats["errors"].append({"stage": "flush_topics", "error": str(e)})
            logger.warning("flush topic handoffs failed: %s", e)
        try:
            cleanup = self._maybe_cleanup_topics(sid, now_ts)
            if cleanup is not None:
                stats["cleanup"] = cleanup
        except Exception as e:
            stats["errors"].append({"stage": "cleanup_topics", "error": str(e)})
            logger.warning("cleanup topics failed: %s", e)
        return stats

    def _find_explicit_topic(self, super_id: str, msg: dict) -> dict | None:
        chat_id = str(msg.get("chat_id") or "")
        thread_id = str(msg.get("thread_id") or "")
        if thread_id:
            topic = self.store.find_topic_by_thread_id(super_id, chat_id, thread_id)
            if topic:
                return topic
            topic = self.store.find_topic_by_message_id(super_id, thread_id)
            if topic:
                return topic
        reply_to = str(msg.get("reply_to_id") or "")
        if reply_to:
            topic = self.store.find_topic_by_message_id(super_id, reply_to)
            if topic:
                return topic
        return None

    def _merge_message_into_topic(self, topic: dict, msg: dict, now_ts: float,
                                  summary=None, backfill_rows: list[dict] | None = None) -> None:
        tid = str(topic["topic_id"])
        self._attach_backfill_messages(tid, backfill_rows or [])
        self.store.add_topic_message(
            tid, str(msg.get("message_id") or ""),
            sender=str(msg.get("sender") or ""),
            text=str(msg.get("text") or ""),
            trigger=str(msg.get("trigger") or ""),
            thread_id=str(msg.get("thread_id") or ""),
            reply_to_id=str(msg.get("reply_to_id") or ""),
            is_at_me=bool(msg.get("is_at_me")),
            is_urgent=bool(msg.get("urgent")),
            create_time=int(msg.get("create_time") or 0),
            dispatched=False,
            chat_id=str(msg.get("chat_id") or ""),
            chat_name=str(msg.get("chat_name") or ""))
        update = {"status": "active", "last_active_at": _iso_ts(now_ts)}
        if summary:
            update["summary"] = str(summary)[:500]
        if not topic.get("trigger") and msg.get("trigger"):
            update["trigger"] = str(msg.get("trigger"))
        self.store.update_topic(tid, **update)

    def _create_topic_from_message(self, super_id: str, msg: dict,
                                   decision: dict, now_ts: float,
                                   backfill_rows: list[dict] | None = None,
                                   batch_msgs: list[dict] | None = None) -> dict:
        topic_id = "tp-" + uuid.uuid4().hex[:9]
        text = str(msg.get("text") or "")
        chat_name = str(msg.get("chat_name") or "")
        title = str(decision.get("title") or "").strip() or             f"{chat_name or '话题'}：{text[:30]}"
        summary = str(decision.get("summary") or "").strip() or text[:300]
        topic = self.store.create_topic(
            topic_id=topic_id, super_id=super_id, source="feishu",
            chat_id=str(msg.get("chat_id") or ""), chat_name=chat_name,
            chat_type=int(msg.get("chat_type") or 0),
            title=title[:120], summary=summary[:500], status="active",
            trigger=str(msg.get("trigger") or ""),
            created_at=_iso_ts(now_ts), last_active_at=_iso_ts(now_ts))
        self._attach_backfill_messages(topic_id, backfill_rows or [])
        ordered = list(batch_msgs) if batch_msgs else [msg]
        seen_ids: set[str] = set()
        for item in ordered:
            item_id = str(item.get("message_id") or "")
            if not item_id or item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            self.store.add_topic_message(
                topic_id, item_id,
                sender=str(item.get("sender") or ""), text=str(item.get("text") or ""),
                trigger=str(item.get("trigger") or ""),
                thread_id=str(item.get("thread_id") or ""),
                reply_to_id=str(item.get("reply_to_id") or ""),
                is_at_me=bool(item.get("is_at_me")),
                is_urgent=bool(item.get("urgent") or item.get("is_urgent")),
                create_time=int(item.get("create_time") or 0),
                dispatched=False,
                chat_id=str(item.get("chat_id") or ""),
                chat_name=str(item.get("chat_name") or ""))
        return topic

    def _record_recent_messages(self, super_id: str, msgs: list[dict]) -> None:
        if not getattr(self.cfg, "topic_backfill_enabled", True):
            return
        for msg in msgs:
            mid = str(msg.get("message_id") or "").strip()
            chat_id = str(msg.get("chat_id") or "").strip()
            if not mid or not chat_id:
                continue
            self.store.add_recent_message(
                message_id=mid, super_id=super_id, chat_id=chat_id,
                chat_name=str(msg.get("chat_name") or ""),
                from_id=str(msg.get("from_id") or msg.get("from_name") or ""),
                sender=str(msg.get("sender") or ""),
                text=str(msg.get("text") or ""),
                trigger=str(msg.get("trigger") or ""),
                thread_id=str(msg.get("thread_id") or ""),
                reply_to_id=str(msg.get("reply_to_id") or ""),
                is_at_me=bool(msg.get("is_at_me")),
                is_urgent=bool(msg.get("urgent")),
                create_time=int(msg.get("create_time") or 0))

    def _attach_backfill_messages(self, topic_id: str,
                                  rows: list[dict]) -> None:
        for row in rows or []:
            mid = str(row.get("message_id") or "")
            if not mid:
                continue
            if not self.store.claim_recent_message(mid, topic_id):
                continue
            self.store.add_topic_message(
                topic_id, mid, sender=str(row.get("sender") or ""),
                text=str(row.get("text") or ""),
                trigger=str(row.get("trigger") or ""),
                thread_id=str(row.get("thread_id") or ""),
                reply_to_id=str(row.get("reply_to_id") or ""),
                is_at_me=bool(row.get("is_at_me")),
                is_urgent=bool(row.get("is_urgent")),
                create_time=int(row.get("create_time") or 0),
                dispatched=False,
                chat_id=str(row.get("chat_id") or ""),
                chat_name=str(row.get("chat_name") or ""))
            self.store.update_message_seen_owner(mid, topic_id, "backfill")

    def _resolve_backfill_messages(self, super_id: str, msg: dict,
                                   decision: dict,
                                   exclude_ids: set[str] | None = None) -> list[dict]:
        if not getattr(self.cfg, "topic_backfill_enabled", True):
            return []
        anchor_id = str(msg.get("message_id") or "")
        chat_id = str(msg.get("chat_id") or "")
        anchor_row = self.store.get_recent_message(anchor_id) or {}
        anchor_seq = int(anchor_row.get("seq") or 0)
        max_messages = max(1, int(
            getattr(self.cfg, "topic_backfill_max_messages", 30) or 30))
        candidates = self.store.list_recent_messages(
            super_id, chat_id, status="unassigned", limit=max(500, max_messages * 4))
        by_id = {str(r.get("message_id") or ""): r for r in candidates}
        explicit = None
        if isinstance(decision, dict) and "backfill_message_ids" in decision:
            raw_ids = decision.get("backfill_message_ids")
            if isinstance(raw_ids, list):
                explicit = [str(x) for x in raw_ids if str(x)]
        selected: list[dict] = []
        if explicit is not None:
            seen: set[str] = set()
            for mid in explicit:
                if mid in seen or mid == anchor_id or len(selected) >= max_messages:
                    continue
                if exclude_ids and mid in exclude_ids:
                    continue
                row = by_id.get(mid)
                if not row:
                    continue
                if str(row.get("chat_id") or "") != chat_id:
                    continue
                if int(row.get("seq") or 0) >= anchor_seq and anchor_seq > 0:
                    continue
                if self.store.get_topic_message(mid):
                    continue
                if self._backfill_time_ok(row, msg, anchor_row):
                    seen.add(mid)
                    selected.append(row)
            selected.sort(key=lambda r: (int(r.get("create_time") or 0),
                                         int(r.get("seq") or 0)))
            return selected
        # 确定性 fallback：同发件人、连续（不被其他话题/他人打断）、窗口/间隔限制
        anchor_from = str(msg.get("from_id") or msg.get("from_name") or "")
        anchor_sender = str(msg.get("sender") or "")
        rows = sorted(candidates, key=lambda r: int(r.get("seq") or 0), reverse=True)
        picked: list[dict] = []
        last_ts = int(msg.get("create_time") or 0)
        window = float(getattr(self.cfg, "topic_backfill_window_sec", 7200.0) or 0.0)
        gap = float(getattr(self.cfg, "topic_backfill_gap_sec", 1800.0) or 0.0)
        for row in rows:
            mid = str(row.get("message_id") or "")
            if not mid or mid == anchor_id or len(picked) >= max_messages:
                continue
            if exclude_ids and mid in exclude_ids:
                continue
            if anchor_seq > 0 and int(row.get("seq") or 0) >= anchor_seq:
                continue
            if self.store.get_topic_message(mid):
                continue
            row_from = str(row.get("from_id") or row.get("sender") or "")
            row_sender = str(row.get("sender") or "")
            same_sender = (row_from == anchor_from if (row_from and anchor_from)
                           else row_sender == anchor_sender)
            if not same_sender:
                break
            ts = int(row.get("create_time") or 0)
            if last_ts > 0 and ts > 0:
                if last_ts - ts > gap or last_ts - ts > window:
                    break
            if not self._backfill_time_ok(row, msg, anchor_row):
                continue
            picked.append(row)
            if ts > 0:
                last_ts = ts
        picked.reverse()
        return picked

    def _backfill_time_ok(self, row: dict, msg: dict, anchor_row: dict) -> bool:
        window = float(getattr(self.cfg, "topic_backfill_window_sec", 7200.0) or 0.0)
        row_ts = int(row.get("create_time") or 0)
        anchor_ts = int(msg.get("create_time") or 0) or int(
            anchor_row.get("create_time") or 0)
        if window > 0 and row_ts > 0 and anchor_ts > 0:
            if anchor_ts - row_ts > window:
                return False
        # 如果两条都有 received_at，且 create_time 缺失，用接收时间粗判
        if row_ts <= 0 or anchor_ts <= 0:
            rt = _parse_iso(str(row.get("received_at") or ""))
            at = _parse_iso(str(anchor_row.get("received_at") or ""))
            if window > 0 and rt and at and at - rt > window:
                return False
        return True

    def _topic_candidates(self, super_id: str, messages: list[dict],
                          now_ts: float) -> list[dict]:
        """全局候选话题（不按来源/chat 过滤，跨私聊/群/来源可合并同一话题）。"""
        max_age = float(getattr(self.cfg, "topic_candidate_max_age_sec", 86400.0) or 0.0)
        limit = max(1, int(getattr(self.cfg, "topic_candidate_limit", 100) or 100))
        out: list[dict] = []
        for topic in self.store.list_topics(super_id=super_id, limit=5000):
            last_ts = _parse_iso(str(topic.get("last_active_at") or ""))
            if max_age > 0 and last_ts and now_ts - last_ts > max_age:
                continue
            if self._topic_ticket_closed(topic):
                continue
            if len(out) >= limit:
                break
            recent = self.store.list_topic_messages(topic["topic_id"], limit=5)
            out.append({
                "topic_id": topic["topic_id"],
                "chat_id": str(topic.get("chat_id") or ""),
                "chat_name": str(topic.get("chat_name") or ""),
                "title": topic.get("title") or "",
                "summary": topic.get("summary") or "",
                "status": topic.get("status") or "",
                "last_active_at": topic.get("last_active_at") or "",
                "recent_messages": [
                    {"sender": m.get("sender") or "",
                     "chat_name": str(m.get("chat_name") or topic.get("chat_name") or ""),
                     "text": str(m.get("text") or "")[:300]}
                    for m in recent],
            })
        return out

    @staticmethod
    def _norm_topic_text(text: str) -> str:
        raw = str(text or "")
        raw = re.sub(r"@[^\s|｜]+", "", raw)
        return re.sub(r"[^0-9a-zA-Z\u4e00-\u9fff]+", "", raw).lower()

    def _decide_topic_assignments(self, super_id: str, messages: list[dict],
                                  now_ts: float) -> dict:
        candidates = self._topic_candidates(super_id, messages, now_ts)
        if not getattr(self.cfg, "topic_agent_enabled", True):
            return self._fallback_topic_decisions(messages, candidates, now_ts)
        try:
            return self._run_topic_agent(super_id, messages, candidates)
        except Exception as e:
            logger.warning("topic agent failed, fallback to rules: %s", e)
            return self._fallback_topic_decisions(messages, candidates, now_ts)

    def _fallback_topic_decisions(self, messages: list[dict], candidates: list,
                                  now_ts: float) -> dict:
        decisions: dict[str, dict] = {}
        idle_sec = self._topic_idle_seconds()
        recent_by_chat: dict[str, str] = {}
        text_topics: dict[tuple[str, str], str] = {}
        for cand in candidates or []:
            if not isinstance(cand, dict):
                continue
            ts = _parse_iso(str(cand.get("last_active_at") or ""))
            if ts and now_ts - ts > idle_sec:
                continue
            tid = str(cand.get("topic_id") or "")
            cid = str(cand.get("chat_id") or "")
            if tid and cid and cid not in recent_by_chat:
                recent_by_chat[cid] = tid
            for rm in cand.get("recent_messages") or []:
                if not isinstance(rm, dict) or not tid:
                    continue
                key = (str(rm.get("sender") or ""),
                       self._norm_topic_text(str(rm.get("text") or "")))
                if key[1]:
                    text_topics.setdefault(key, tid)
        for msg in messages:
            mid = str(msg.get("message_id") or "")
            cid = str(msg.get("chat_id") or "")
            is_self = bool(msg.get("is_self"))
            trigger = "" if is_self else (
                str(msg.get("trigger") or "") or ("urgent" if msg.get("urgent") else ""))
            sender = str(msg.get("sender") or msg.get("from_id") or "")
            text_key = self._norm_topic_text(str(msg.get("text") or ""))
            matched = text_topics.get((sender, text_key)) if text_key else None
            if not matched:
                matched = recent_by_chat.get(cid) or None
            if matched:
                decisions[mid] = {"action": "merge", "topic_id": matched}
                continue
            if trigger and not is_self:
                text = str(msg.get("text") or "")
                decisions[mid] = {
                    "action": "new",
                    "title": f"{msg.get('chat_name') or '话题'}：{text[:30]}",
                    "summary": text[:300]}
                pending_id = "pending:" + mid
                recent_by_chat[cid] = pending_id
                if text_key:
                    text_topics.setdefault((sender, text_key), pending_id)
            else:
                decisions[mid] = {"action": "ignore"}
        return decisions

    @staticmethod
    def _extract_json_object(text: str) -> dict | None:
        raw = str(text or "")
        idx = raw.find("{")
        while idx >= 0:
            try:
                obj, _ = json.JSONDecoder().raw_decode(raw[idx:])
                if isinstance(obj, dict):
                    return obj
            except Exception:
                pass
            idx = raw.find("{", idx + 1)
        return None

    def _parse_topic_agent_decisions(self, text: str,
                                     expected_ids: list[str]) -> dict:
        payload = self._extract_json_object(text)
        if not isinstance(payload, dict):
            raise ValueError("topic agent output is not a JSON object")
        decisions_raw = payload.get("decisions")
        if not isinstance(decisions_raw, list):
            raise ValueError("topic agent output missing decisions list")
        valid_ids = set(expected_ids)
        out: dict[str, dict] = {}
        for item in decisions_raw:
            if not isinstance(item, dict):
                continue
            mid = str(item.get("message_id") or "")
            if mid not in valid_ids:
                continue
            action = str(item.get("action") or "ignore").strip().lower()
            if action not in ("merge", "new", "ignore"):
                action = "ignore"
            decision = {"action": action}
            if action == "merge":
                decision["topic_id"] = str(item.get("topic_id") or "")
            elif action == "new":
                decision["title"] = str(item.get("title") or "")
                decision["summary"] = str(item.get("summary") or "")
            if action in ("merge", "new") and isinstance(item.get("backfill_message_ids"), list):
                decision["backfill_message_ids"] = [
                    str(x) for x in item.get("backfill_message_ids") if str(x)]
            out[mid] = decision
        if not out:
            raise ValueError("topic agent output has no valid decisions")
        return out

    def _coalesce_topic_new_decisions(self, messages: list[dict],
                                      decisions: dict[str, dict]) -> None:
        """同一会话上下文内只保留一个 new 锚点，其余 new 归并到该锚点，避免同一上下文拆成多个话题。"""
        by_id = {str(m.get("message_id") or ""): m for m in messages}
        new_by_chat: dict[str, list[str]] = {}
        for msg in messages:
            mid = str(msg.get("message_id") or "")
            decision = decisions.get(mid)
            if not isinstance(decision, dict):
                continue
            if str(decision.get("action") or "").strip().lower() != "new":
                continue
            chat_id = str(msg.get("chat_id") or "")
            new_by_chat.setdefault(chat_id, []).append(mid)
        for mids in new_by_chat.values():
            if len(mids) <= 1:
                continue
            anchor = next(
                (mid for mid in mids
                 if str(by_id.get(mid, {}).get("trigger") or "")
                 or by_id.get(mid, {}).get("urgent")),
                mids[0])
            for mid in mids:
                if mid == anchor:
                    continue
                decisions[mid] = {"action": "merge", "topic_id": f"pending:{anchor}"}

    def _build_topic_agent_prompt(self, messages: list[dict], candidates: dict,
                                  rules_text: str, inject_rules: bool,
                                  backfill_candidates: dict | None = None) -> str:
        contexts: dict[str, dict] = {}
        for msg in messages:
            chat_id = str(msg.get("chat_id") or "")
            context = contexts.get(chat_id)
            if context is None:
                context = {
                    "chat_id": chat_id,
                    "chat_name": str(msg.get("chat_name") or ""),
                    "chat_type": int(msg.get("chat_type") or 0),
                    "messages": [],
                }
                contexts[chat_id] = context
            context["messages"].append({
                "message_id": str(msg.get("message_id") or ""),
                "sender": str(msg.get("sender") or ""),
                "text": str(msg.get("text") or "")[:1000],
                "is_at_me": bool(msg.get("is_at_me")),
                "has_mention": bool(msg.get("has_mention")),
                "is_self": bool(msg.get("is_self")),
                "trigger": str(msg.get("trigger") or ""),
                "urgent": bool(msg.get("urgent")),
                "thread_id": str(msg.get("thread_id") or ""),
                "reply_to_id": str(msg.get("reply_to_id") or ""),
                "create_time": msg.get("create_time") or 0,
            })
        for chat_id, context in contexts.items():
            earlier = (backfill_candidates or {}).get(chat_id) or []
            if earlier:
                context["earlier_unassigned_messages"] = earlier
        payload = {
            "conversation_contexts": list(contexts.values()),
            "candidate_topics": candidates,
        }
        if inject_rules:
            return ("[Topic Agent 会话规则 / 飞书话题归属判定]\n" + rules_text + "\n\n"
                    "[Topic Agent Task]\n" + json.dumps(payload, ensure_ascii=False))
        return ("[Topic Agent 规则提醒] 继续严格按飞书话题归属判定规则输出严格 JSON。\n"
                "[Topic Agent Task]\n" + json.dumps(payload, ensure_ascii=False))

    def _run_topic_agent(self, super_id: str, messages: list[dict],
                         candidates: dict) -> dict:
        sup = self._require_super(super_id)
        cwd = os.path.abspath(sup.get("cwd") or self.default_cwd)
        session = self.store.get_adapter_state(
            self._TOPIC_AGENT_ADAPTER, self._TOPIC_AGENT_SESSION_KEY)
        if not isinstance(session, dict):
            session = {}
        conversation_id = str(session.get("conversation_id") or "").strip()
        # Pre-R30 topic sessions followed the IDE default. Preserve their original workspace runtime.
        prior = session.get("acp_cli") if conversation_id else ""
        legacy = sup.get("acp_cli") if conversation_id and not prior else ""
        acp_cli = prior or self.cfg.topic_agent_acp_cli or legacy or self.cfg.acp_cli
        rules_version = int(session.get("rules_version") or 0)
        inject_rules = (
            not (conversation_id and session.get("prompt_injected_at"))
            or rules_version != self._TOPIC_AGENT_RULES_VERSION)
        backfill_candidates: dict[str, list[dict]] = {}
        if getattr(self.cfg, "topic_backfill_enabled", True):
            batch_ids = {str(m.get("message_id") or "") for m in messages}
            chats = {str(m.get("chat_id") or "") for m in messages}
            for chat_id in chats:
                rows = self.store.list_recent_messages(
                    super_id, chat_id, status="unassigned", limit=50)
                compact = [{
                    "message_id": str(r.get("message_id") or ""),
                    "sender": str(r.get("sender") or ""),
                    "text": str(r.get("text") or "")[:300],
                    "create_time": int(r.get("create_time") or 0),
                    "thread_id": str(r.get("thread_id") or ""),
                    "reply_to_id": str(r.get("reply_to_id") or ""),
                } for r in rows if str(r.get("message_id") or "") not in batch_ids]
                if compact:
                    backfill_candidates[chat_id] = compact

        def classify(sid, inject):
            prompt = self._build_topic_agent_prompt(
                messages, candidates, self._TOPIC_AGENT_RULES, inject,
                backfill_candidates=backfill_candidates)
            turn = AcpTurn()
            self._topic_turn = turn
            try:
                return run_turn(prompt=prompt, conversation_id=sid or None, cwd=cwd,
                                acp_cli=acp_cli, turn=turn, timeout=self._turn_timeout())
            finally:
                if self._topic_turn is turn:
                    self._topic_turn = None

        try:
            res = classify(conversation_id, inject_rules)
        except AcpError as exc:
            # 加载阶段报会话不存在时，当前批尚未投递。其他错误不可重放。
            if (not conversation_id or self._stop_event.is_set()
                    or not re.match(r"session/(load|resume): Conversation not found\b", str(exc), re.I)):
                raise
            logger.warning("Topic Agent 原会话已失效，重新创建并注入规则")
            self.store.delete_adapter_state(self._TOPIC_AGENT_ADAPTER, self._TOPIC_AGENT_SESSION_KEY)
            session, conversation_id = {}, ""
            res = classify("", True)
        if res.get("cancelled") or res.get("is_error"):
            raise RuntimeError(str(
                res.get("error") or res.get("stop_reason") or "topic agent turn failed"))
        decisions = self._parse_topic_agent_decisions(
            str(res.get("result") or ""),
            [str(m.get("message_id") or "") for m in messages])
        new_sid = str(res.get("session_id") or conversation_id or "").strip()
        self.store.set_adapter_state(self._TOPIC_AGENT_ADAPTER, self._TOPIC_AGENT_SESSION_KEY, {
            "conversation_id": new_sid, "acp_cli": acp_cli,
            "prompt_injected_at": session.get("prompt_injected_at") or _now(),
            "rules_version": self._TOPIC_AGENT_RULES_VERSION,
            "last_used_at": _now(),
        })
        return decisions

    def _topic_bundle_from_topic(self, super_id: str, topic: dict,
                                 msgs: list[dict], now_ts: float,
                                 urgent_any: bool) -> dict:
        tid = str(topic["topic_id"])
        anchor_msg = next((m for m in msgs if str(m.get("trigger") or "")),
                          msgs[-1] if msgs else {})
        thread_id = ""
        for m in msgs:
            if m.get("thread_id"):
                thread_id = str(m.get("thread_id"))
                break
        anchor_chat_id = str(anchor_msg.get("chat_id") or topic.get("chat_id") or "")
        anchor_chat_name = str(anchor_msg.get("chat_name") or topic.get("chat_name") or "")
        channel_ref = {
            "type": "feishu",
            "topic_key": tid,
            "chat_id": anchor_chat_id,
            "chat_name": anchor_chat_name,
            "trigger": str(topic.get("trigger") or "followup"),
        }
        if thread_id:
            channel_ref["thread_id"] = thread_id
        if anchor_msg.get("message_id"):
            channel_ref["message_id"] = str(anchor_msg.get("message_id"))
        reply_target = {
            "channel": "feishu",
            "chat_id": anchor_chat_id,
            "chat_name": anchor_chat_name,
            "thread_id": thread_id,
            "message_id": str(anchor_msg.get("message_id") or ""),
        }
        targets: list[dict] = []
        seen_chats: set[str] = set()
        for m in msgs:
            cid = str(m.get("chat_id") or "")
            if not cid or cid in seen_chats:
                continue
            seen_chats.add(cid)
            targets.append({
                "chat_id": cid,
                "chat_name": str(m.get("chat_name") or ""),
                "message_id": str(m.get("message_id") or ""),
            })
        if targets:
            reply_target["targets"] = targets
        return {
            "bundle_id": f"{tid}:{int(now_ts * 1000)}",
            "super_id": super_id,
            "source": "feishu",
            "topic_id": tid,
            "topic_key": tid,
            "external_id": tid,
            "title": str(topic.get("title") or ""),
            "chat_id": str(topic.get("chat_id") or ""),
            "chat_name": str(topic.get("chat_name") or ""),
            "chat_type": int(topic.get("chat_type") or 0),
            "trigger": str(topic.get("trigger") or "followup"),
            "urgent": bool(urgent_any),
            "channel_ref": channel_ref,
            "reply_target": reply_target,
            "messages": [{
                "message_id": str(m.get("message_id") or ""),
                "sender": str(m.get("sender") or ""),
                "text": str(m.get("text") or ""),
                "chat_id": str(m.get("chat_id") or ""),
                "chat_name": str(m.get("chat_name") or ""),
                "thread_id": str(m.get("thread_id") or ""),
                "reply_to_id": str(m.get("reply_to_id") or ""),
                "create_time": int(m.get("create_time") or 0),
                "urgent": bool(m.get("is_urgent")),
                "trigger": str(m.get("trigger") or ""),
            } for m in msgs],
        }

    def _topic_idle_seconds(self) -> float:
        try:
            return max(0.0, float(self.cfg.adapter_aggregate_window_sec))
        except (TypeError, ValueError):
            return Config.adapter_aggregate_window_sec

    def flush_topic_handoffs(self, super_id: str, now: float | None = None) -> dict:
        """把静默满窗口（或含紧急消息）的话题未派发消息打包入库并交主 Superagent 路由。"""
        self._require_super(super_id)
        now_ts = float(now if now is not None else time.time())
        idle_sec = self._topic_idle_seconds()
        stats = {"handed": 0, "topics": 0}
        topics = self.store.list_topics(super_id=super_id, limit=5000)
        bundles: list[dict] = []
        updates: list[tuple[str, list[dict]]] = []
        for topic in topics:
            tid = str(topic["topic_id"])
            msgs = self.store.list_topic_messages(
                tid, limit=2000, undispatched_only=True)
            if not msgs:
                continue
            urgent_any = any(bool(m.get("is_urgent")) for m in msgs)
            last_ts = _parse_iso(str(topic.get("last_active_at") or "")) or 0.0
            if not urgent_any and idle_sec > 0 and now_ts - last_ts < idle_sec:
                continue
            bundles.append(self._topic_bundle_from_topic(
                super_id, topic, msgs, now_ts, urgent_any))
            updates.append((tid, msgs))
        if not bundles:
            return stats
        self.submit_closed_topics(super_id, bundles)
        handed = 0
        for tid, msgs in updates:
            self.store.mark_topic_messages_dispatched(tid)
            self.store.update_topic(tid, status="handed", handed_at=_now())
            handed += len(msgs)
            stats["topics"] += 1
        stats["handed"] = handed
        return stats

    def _topic_ticket_closed(self, topic: dict) -> bool:
        ticket_ids: set[str] = set()
        tid = str(topic.get("ticket_id") or "")
        if tid:
            ticket_ids.add(tid)
        thread_ref = str(topic.get("thread_ref_id") or "")
        if thread_ref:
            for x in self.store.list_ticket_ids_for_thread(thread_ref):
                ticket_ids.add(x)
        if not ticket_ids:
            return False
        for ticket_id in ticket_ids:
            ticket = self.store.get_ticket(ticket_id)
            if not ticket:
                return False
            if str(ticket.get("status") or "") not in _TICKET_CLOSED_STATUSES:
                return False
        return True

    def _topic_retention_elapsed(self, topic: dict, retention: float,
                                 now_ts: float) -> bool:
        time_rule = retention > 0
        ticket_ids: set[str] = set()
        tid = str(topic.get("ticket_id") or "")
        if tid:
            ticket_ids.add(tid)
        thread_ref = str(topic.get("thread_ref_id") or "")
        if thread_ref:
            for x in self.store.list_ticket_ids_for_thread(thread_ref):
                ticket_ids.add(x)
        ref_ts = _parse_iso(str(topic.get("last_active_at") or ""))
        for ticket_id in ticket_ids:
            ticket = self.store.get_ticket(ticket_id)
            if not ticket:
                continue
            if int(ticket.get("outbound_pending") or 0):
                return False
            ref_ts = max(ref_ts,
                         _parse_iso(str(ticket.get("updated_at") or "")),
                         _parse_iso(str(ticket.get("closed_at") or "")))
        if not time_rule:
            return True
        return now_ts - ref_ts >= retention

    def cleanup_topics(self, super_id: str | None = None,
                       max_pending: int | None = None) -> dict:
        """清理话题：已完成工单的话题保留续聊期后再删；待处理话题超上限删最早。"""
        if super_id:
            self._require_super(super_id)
        now_ts = time.time()
        retention = float(getattr(self.cfg, "topic_resolved_retention_sec", 86400.0) or 0.0)
        topics = self.store.list_topics(super_id=super_id, limit=10000)
        pending_topics: list[dict] = []
        deleted_closed = 0
        kept_closed = 0
        for topic in topics:
            if self._topic_ticket_closed(topic):
                if self._topic_retention_elapsed(topic, retention, now_ts):
                    self.store.delete_topic(topic["topic_id"])
                    deleted_closed += 1
                else:
                    kept_closed += 1
            else:
                pending_topics.append(topic)
        cap = int(max_pending if max_pending is not None
                  else getattr(self.cfg, "topic_max_pending", 500) or 500)
        overflow = 0
        if cap >= 0 and len(pending_topics) > cap:
            pending_topics.sort(key=lambda t: (
                str(t.get("last_active_at") or ""), str(t.get("created_at") or "")))
            drop_count = len(pending_topics) - cap
            for topic in pending_topics[:drop_count]:
                self.store.delete_topic(topic["topic_id"])
                overflow += 1
            pending_topics = pending_topics[drop_count:]
        self.store.prune_topic_seen(20000)
        try:
            self.store.prune_recent_messages(
                super_id=super_id,
                keep_per_chat=int(getattr(self.cfg, "topic_backfill_keep_per_chat", 200) or 200),
                retention_sec=float(getattr(self.cfg, "topic_backfill_retention_sec", 86400.0) or 0.0),
                max_total=int(getattr(self.cfg, "topic_backfill_max_total", 10000) or 10000))
        except Exception:
            logger.exception("prune recent messages failed")
        return {"closed_ticket": deleted_closed, "overflow": overflow,
                "retained_closed": kept_closed,
                "remaining": len(pending_topics) + kept_closed}

    def _maybe_cleanup_topics(self, super_id: str, now_ts: float) -> dict | None:
        interval = float(getattr(self.cfg, "topic_cleanup_interval_sec", 3600.0) or 0.0)
        state = self.store.get_adapter_state(
            self._TOPIC_AGENT_ADAPTER, self._TOPIC_AGENT_CLEANUP_KEY)
        last = 0.0
        if isinstance(state, dict):
            try:
                last = float(state.get("at") or 0.0)
            except (TypeError, ValueError):
                last = 0.0
        if interval > 0 and last > 0 and now_ts - last < interval:
            return None
        res = self.cleanup_topics(super_id)
        self.store.set_adapter_state(
            self._TOPIC_AGENT_ADAPTER, self._TOPIC_AGENT_CLEANUP_KEY, {"at": now_ts})
        return res

    def _link_topic_bundle(self, bundle: dict, thread_id: str,
                           routed_ticket_ids: list[str]) -> None:
        topic_id = str(bundle.get("topic_id") or "")
        if not topic_id or not self.store.get_topic(topic_id):
            return
        ticket_ids = [str(x) for x in (routed_ticket_ids or []) if x]
        if thread_id:
            for x in self.store.list_ticket_ids_for_thread(thread_id):
                if x not in ticket_ids:
                    ticket_ids.append(x)
        update: dict = {}
        if thread_id:
            update["thread_ref_id"] = thread_id
        if ticket_ids:
            update["ticket_id"] = ticket_ids[0]
        if update:
            self.store.update_topic(topic_id, **update)
        reply_target = bundle.get("reply_target")
        if ticket_ids and isinstance(reply_target, dict):
            rt = {k: reply_target.get(k) for k in
                  ("channel", "chat_id", "open_chat_id", "user_id", "chat_name",
                   "thread_id", "message_id", "topic_key", "targets") if reply_target.get(k)}
            if rt.get("chat_id") or rt.get("open_chat_id") or rt.get("user_id"):
                for ticket_id in ticket_ids:
                    ticket = self.store.get_ticket(ticket_id)
                    if ticket and not any((ticket.get("reply_target") or {}).values()):
                        self.store.update_ticket(ticket_id, reply_target=rt)

    def submit_closed_topics(self, super_id: str | None, bundles: list[dict]) -> int:
        """适配器话题静默关闭后的唯一入口：消息入库并确定性路由；
        needs_routing 的消息发 routing_request 事件，由主 Superagent 执行话题路由。"""
        sup = self._require_super(super_id)
        sid = sup["super_id"]
        processed = 0
        for bundle in bundles or []:
            if not isinstance(bundle, dict):
                continue
            external_id = str(bundle.get("external_id") or bundle.get("topic_key") or "").strip()
            messages = [m for m in (bundle.get("messages") or []) if isinstance(m, dict)]
            if not external_id or not messages:
                continue
            thread_id, results = self._ingest_closed_topic_bundle(
                sid, bundle, external_id, messages)
            if not thread_id:
                continue
            routed_ids: list[str] = []
            routed_entries: dict[str, list[tuple[dict, dict]]] = {}
            needs: list[tuple[dict, dict]] = []
            for msg, res in results:
                if res.get("duplicate"):
                    continue
                if res.get("disposition") == "routed":
                    tid = str(res.get("target_ticket_id") or "")
                    if not tid:
                        snap = res.get("ticket") if isinstance(res.get("ticket"), dict) else {}
                        tid = str(snap.get("ticket_id") or "")
                    if tid:
                        routed_entries.setdefault(tid, []).append((msg, res))
                        if tid not in routed_ids:
                            routed_ids.append(tid)
                elif res.get("disposition") == "needs_routing":
                    needs.append((msg, res))
            awaiting_ids: list[str] = []
            for tid in routed_ids:
                if self._ticket_waits_for_human_input(tid):
                    awaiting_ids.append(tid)
                self._resume_or_reopen_ticket_for_input(tid, "thread message")
            self._link_topic_bundle(bundle, thread_id, routed_ids)
            for tid in awaiting_ids:
                entries = routed_entries.get(tid) or []
                urgent_any = any(bool(m.get("urgent")) for m, _r in entries)
                self._emit_awaiting_ticket_input_event(sid, tid, thread_id, entries,
                                                       urgent=urgent_any)
            payloads = self._pending_routing_payloads(sid, thread_id, needs)
            if payloads:
                urgent_any = bool(bundle.get("urgent")) or any(
                    bool(m.get("urgent")) for m in messages)
                self._emit_routing_requests(sid, payloads, urgent=urgent_any)
            if routed_ids:
                self._wake_dispatcher()
            processed += 1
        return processed

    def _emit_awaiting_ticket_input_event(self, super_id: str, ticket_id: str,
                                          thread_id: str,
                                          entries: list[tuple[dict, dict]],
                                          urgent: bool = False) -> None:
        ticket = self.store.get_ticket(ticket_id) or {}
        messages: list[dict] = []
        details: list[str] = []
        for msg, res in entries:
            msg_obj = res.get("message") if isinstance(res.get("message"), dict) else {}
            mid = str(msg_obj.get("external_msg_id") or msg.get("message_id")
                      or msg.get("external_msg_id") or "")
            sender = str(msg.get("sender") or "")
            text = str(msg.get("text") or "")
            detail = (f"来自话题 {thread_id or '-'} 发送者 {sender or '-'}: "
                      f"{text[:400]}")
            messages.append({
                "ticket_id": ticket_id, "thread_id": thread_id,
                "external_msg_id": mid, "sender": sender, "text": text[:2000],
                "details": detail, "urgent": bool(msg.get("urgent")),
            })
            details.append(detail)
        payload = {
            "ticket_id": ticket_id, "ticket_title": ticket.get("title") or "",
            "title": ticket.get("title") or "", "thread_id": thread_id,
            "thread_ids": [thread_id] if thread_id else [],
            "count": len(messages), "messages": messages, "items": messages,
            "details": "\n".join(details), "urgent": bool(urgent),
        }
        self._emit_ticket_event(
            super_id, "ticket_input",
            f"工单 {ticket_id} ({ticket.get('title') or ''}) 等待回答期间收到 "
            f"{len(messages)} 条新输入", payload)

    def _ingest_closed_topic_bundle(self, sid: str, bundle: dict, external_id: str,
                                    messages: list[dict]) -> tuple[str, list[tuple[dict, dict]]]:
        title = str(bundle.get("title") or "")
        bundle_reply_target = (bundle.get("reply_target")
                               if isinstance(bundle.get("reply_target"), dict) else {})
        channel_ref = dict(bundle.get("channel_ref") or {})
        channel_ref.setdefault("type", "feishu")
        channel_ref["topic_key"] = external_id
        for key in ("chat_id", "chat_name", "thread_id"):
            if bundle.get(key):
                channel_ref.setdefault(key, str(bundle.get(key)))
        if bundle_reply_target:
            channel_ref["reply_target"] = dict(bundle_reply_target)
        results: list[tuple[dict, dict]] = []
        thread_id = ""
        for msg in messages:
            msg_id = str(msg.get("message_id") or msg.get("external_msg_id") or "").strip()
            text = str(msg.get("text") or "").strip()
            if not msg_id or not text:
                continue
            msg_ref = dict(channel_ref)
            msg_ref["message_id"] = msg_id
            if msg.get("thread_id"):
                msg_ref["thread_id"] = str(msg.get("thread_id"))
            if msg.get("reply_to_id"):
                msg_ref["reply_to_id"] = str(msg.get("reply_to_id"))
            if msg.get("trigger"):
                msg_ref["trigger"] = str(msg.get("trigger"))
            res = self.handle_source_message(
                super_id=sid, source="feishu", external_id=external_id,
                title=title, channel_ref=msg_ref, text=text,
                sender=str(msg.get("sender") or "feishu"),
                external_msg_id=msg_id, emit_events=False,
                urgent=bool(msg.get("urgent")), defer_dispatch=True)
            results.append((msg, res))
            if res.get("thread_id"):
                thread_id = str(res.get("thread_id"))
        if not thread_id:
            thread = self.store.find_thread_by_external(sid, "feishu", external_id)
            if thread:
                thread_id = str(thread["thread_id"])
        return thread_id, results

    def _routing_request_seen_ids(self, sid: str) -> set[str]:
        seen: set[str] = set()
        try:
            events = self.store.list_events(super_id=sid, include_delivered=True,
                                            limit=500)
        except Exception:
            return seen
        for ev in events:
            if ev.get("type") != "routing_request":
                continue
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            if payload.get("external_msg_id"):
                seen.add(str(payload["external_msg_id"]))
            for key in ("external_msg_ids",):
                for item in payload.get(key) or []:
                    if item:
                        seen.add(str(item))
            for item in payload.get("messages") or []:
                if isinstance(item, dict) and item.get("external_msg_id"):
                    seen.add(str(item["external_msg_id"]))
        return seen

    def _pending_routing_payloads(self, sid: str, thread_id: str,
                                  needs: list[tuple[dict, dict]]) -> list[dict]:
        payloads: list[dict] = []
        seen = self._routing_request_seen_ids(sid)
        handled_ids: set[str] = set()
        for msg, res in needs:
            msg_obj = res.get("message") if isinstance(res.get("message"), dict) else {}
            stored_id = str(msg_obj.get("external_msg_id")
                            or msg.get("message_id") or msg.get("external_msg_id") or "")
            if stored_id:
                handled_ids.add(stored_id)
            if stored_id and stored_id in seen:
                continue
            payloads.append({
                "source": "feishu",
                "thread_id": str(res.get("thread_id") or thread_id or ""),
                "message_seq": res.get("message_seq"),
                "external_msg_id": stored_id,
                "sender": str(msg.get("sender") or ""),
                "text": str(msg.get("text") or "")[:2000],
                "candidates": res.get("candidates") or [],
                "external_refs": [],
                "details": (f"来源=feishu 话题={res.get('thread_id') or thread_id or '-'} "
                            f"发送者={msg.get('sender') or '-'}: "
                            f"{str(msg.get('text') or '')[:400]}"),
            })
        for row in self.store.list_thread_messages(thread_id, limit=200):
            if row.get("disposition") != "needs_routing":
                continue
            rid = str(row.get("external_msg_id") or "")
            if not rid or rid in handled_ids or rid in seen:
                continue
            handled_ids.add(rid)
            payloads.append({
                "source": "feishu",
                "thread_id": thread_id,
                "message_seq": row.get("seq"),
                "external_msg_id": rid,
                "sender": str(row.get("sender") or ""),
                "text": str(row.get("text") or "")[:2000],
                "candidates": [],
                "external_refs": [],
                "details": (f"来源=feishu 话题={thread_id} "
                            f"发送者={row.get('sender') or '-'}: "
                            f"{str(row.get('text') or '')[:400]}"),
            })
        return payloads

    @staticmethod
    def _ticket_policy_label(policy: str) -> str:
        return {"manual": "手动派发", "auto": "自动派发",
                "confirm": "等待确认"}.get(policy, policy or "手动派发")

    def _build_ticket_message_entry(self, item: dict, result: dict,
                                    ticket: dict) -> dict:
        thread_id = str(result.get("thread_id") or ticket.get("origin_thread_id") or "")
        msg_obj = result.get("message") if isinstance(result.get("message"), dict) else {}
        input_obj = result.get("input") if isinstance(result.get("input"), dict) else {}
        external_msg_id = str(msg_obj.get("external_msg_id")
                              or item.get("external_msg_id") or "")
        message_seq = result.get("message_seq")
        if message_seq is None:
            message_seq = msg_obj.get("seq")
        sender = str(item.get("sender") or "")
        text = str(item.get("text") or "")
        details = (f"来自话题 {thread_id or '-'} 发送者 {sender or '-'}: "
                   f"{text[:400]}")
        return {
            "thread_id": thread_id,
            "external_msg_id": external_msg_id,
            "message_seq": message_seq,
            "input_seq": input_obj.get("seq"),
            "sender": sender,
            "text": text[:2000],
            "details": details,
            "urgent": bool(item.get("urgent")),
        }

    def _emit_source_events(self, super_id: str, items: list,
                            urgent: bool = False) -> None:
        routing_payloads: list[dict] = []
        routing_urgent = False
        routed_records: list[tuple[dict, dict, str]] = []
        routed_ticket_ids: list[str] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            if item.get("silent"):
                continue
            result = item.get("result") if isinstance(item.get("result"), dict) else {}
            if result.get("duplicate"):
                continue
            source = str(item.get("source") or "")
            sender = str(item.get("sender") or "")
            text = str(item.get("text") or "")
            external_msg_id = str(item.get("external_msg_id") or "")
            if item.get("urgent"):
                routing_urgent = True
            if result.get("disposition") == "needs_routing":
                raw_refs = item.get("external_refs")
                refs = self._normalize_external_refs(raw_refs) if raw_refs else []
                detail_text = (f"来源={source or '-'} 话题={result.get('thread_id') or '-'} "
                               f"发送者={sender or '-'}: {text[:400]}")
                msg_obj = result.get("message") if isinstance(result.get("message"), dict) else {}
                stored_msg_id = str(msg_obj.get("external_msg_id") or external_msg_id or "")
                routing_payloads.append({
                    "source": source, "thread_id": result.get("thread_id"),
                    "message_seq": result.get("message_seq"),
                    "external_msg_id": stored_msg_id, "sender": sender,
                    "text": text[:2000],
                    "candidates": result.get("candidates") or [],
                    "external_refs": refs,
                    "details": detail_text,
                })
            elif result.get("disposition") == "routed":
                tid = str(result.get("target_ticket_id") or "")
                if not tid:
                    ticket_snap = (result.get("ticket")
                                   if isinstance(result.get("ticket"), dict) else {})
                    tid = str(ticket_snap.get("ticket_id") or "")
                if tid:
                    routed_records.append((item, result, tid))
                    if tid not in routed_ticket_ids:
                        routed_ticket_ids.append(tid)
        # 窗口 flush 时补做非紧急消息延迟的工单状态恢复（幂等）
        for tid in routed_ticket_ids:
            self._resume_or_reopen_ticket_for_input(tid, "thread message")
        groups: dict[tuple[str, str], dict] = {}
        group_order: list[tuple[str, str]] = []
        for item, result, tid in routed_records:
            ticket = self.store.get_ticket(tid)
            if not ticket:
                ticket = result.get("ticket") if isinstance(result.get("ticket"), dict) else {}
            policy = str(ticket.get("dispatch_policy") or "manual")
            status = str(ticket.get("status") or "")
            kind = ("ticket_attention" if policy == "confirm"
                    and status in ("waiting_human", "open") else "ticket_input")
            key = (kind, tid)
            if key not in groups:
                groups[key] = {
                    "kind": kind, "ticket_id": tid, "ticket": ticket,
                    "ticket_title": str(ticket.get("title") or ""),
                    "dispatch_policy": policy,
                    "workflow": str(ticket.get("workflow") or ""),
                    "instructions": str(ticket.get("instructions") or ""),
                    "waiting_human": status == "waiting_human",
                    "open_question": str(ticket.get("open_question") or ""),
                    "thread_ids": [], "external_msg_ids": [],
                    "messages": [], "seen": set(),
                    "urgent": bool(item.get("urgent")),
                }
                group_order.append(key)
            group = groups[key]
            entry = self._build_ticket_message_entry(item, result, ticket)
            dedupe_key = (entry["thread_id"], entry["external_msg_id"],
                          entry.get("input_seq"), entry.get("text"))
            if dedupe_key in group["seen"]:
                continue
            group["seen"].add(dedupe_key)
            group["messages"].append(entry)
            group["urgent"] = bool(group["urgent"] or entry.get("urgent"))
            if entry["thread_id"] and entry["thread_id"] not in group["thread_ids"]:
                group["thread_ids"].append(entry["thread_id"])
            if (entry["external_msg_id"]
                    and entry["external_msg_id"] not in group["external_msg_ids"]):
                group["external_msg_ids"].append(entry["external_msg_id"])
        input_groups = [groups[k] for k in group_order
                        if groups[k]["kind"] == "ticket_input"]
        attention_groups = [groups[k] for k in group_order
                            if groups[k]["kind"] == "ticket_attention"]
        for group in attention_groups:
            tid = group["ticket_id"]
            ticket = self.store.get_ticket(tid) or group.get("ticket") or {}
            policy = str(ticket.get("dispatch_policy")
                         or group.get("dispatch_policy") or "manual")
            status = str(ticket.get("status") or "")
            group["ticket_title"] = str(ticket.get("title")
                                        or group.get("ticket_title") or "")
            group["dispatch_policy"] = policy
            group["workflow"] = str(ticket.get("workflow") or "")
            group["instructions"] = str(ticket.get("instructions") or "")
            if policy == "confirm" and status == "open":
                question = self._request_ticket_confirmation(ticket)
                if not question:
                    continue
                group["open_question"] = question
                group["waiting_human"] = True
                group["confirmation_requested"] = True
            else:
                group["open_question"] = str(
                    ticket.get("open_question") or group.get("open_question") or "")
        if routing_payloads:
            self._emit_routing_requests(
                super_id, routing_payloads, urgent=bool(urgent or routing_urgent))
        if input_groups:
            self._emit_ticket_notification_event(super_id, "ticket_input",
                                                 input_groups, urgent=urgent)
        if attention_groups:
            self._emit_ticket_notification_event(super_id, "ticket_attention",
                                                 attention_groups, urgent=urgent)
        if routed_ticket_ids:
            self._wake_dispatcher()

    def _emit_ticket_notification_event(self, super_id: str, kind: str,
                                        groups: list[dict], urgent: bool = False) -> None:
        urgent = bool(urgent or any(g.get("urgent") for g in groups))
        prefix = "【紧急】" if urgent else ""
        ticket_ids: list[str] = []
        items_payload: list[dict] = []
        all_messages: list[dict] = []
        detail_parts: list[str] = []
        total_messages = 0
        for idx, group in enumerate(groups, 1):
            tid = group.get("ticket_id") or ""
            if tid and tid not in ticket_ids:
                ticket_ids.append(tid)
            messages = list(group.get("messages") or [])
            total_messages += len(messages)
            enriched = []
            for msg in messages:
                msg_copy = dict(msg)
                msg_copy.setdefault("ticket_id", tid)
                enriched.append(msg_copy)
            all_messages.extend(enriched)
            details = "\n".join(
                f"#{m_index} {str(msg.get('details') or '').strip()}"
                for m_index, msg in enumerate(messages, 1))
            item_payload = {
                "ticket_id": tid,
                "title": group.get("ticket_title") or "",
                "ticket_title": group.get("ticket_title") or "",
                "dispatch_policy": group.get("dispatch_policy") or "",
                "count": len(messages),
                "thread_ids": list(group.get("thread_ids") or []),
                "external_msg_ids": list(group.get("external_msg_ids") or []),
                "messages": enriched,
                "items": enriched,
                "details": details,
                "urgent": bool(group.get("urgent")),
            }
            if kind == "ticket_attention":
                item_payload["waiting_confirmation"] = True
                item_payload["waiting_human"] = bool(group.get("waiting_human"))
                item_payload["open_question"] = group.get("open_question") or ""
                item_payload["workflow"] = group.get("workflow") or ""
                item_payload["instructions"] = group.get("instructions") or ""
                if group.get("confirmation_requested"):
                    item_payload["confirmation_requested"] = True
            items_payload.append(item_payload)
            detail_parts.append(
                f"[{tid} | {group.get('ticket_title') or '-'} | "
                f"{len(messages)} 条]\n{details}")
        payload: dict = {
            "urgent": urgent,
            "count": total_messages,
            "ticket_ids": ticket_ids,
            "ticket_id": ticket_ids[0] if ticket_ids else "",
            "items": items_payload,
            "messages": all_messages,
            "details": "\n".join(detail_parts),
        }
        if len(items_payload) == 1:
            only = items_payload[0]
            for key in ("title", "ticket_title", "dispatch_policy", "thread_ids",
                        "external_msg_ids", "open_question", "workflow",
                        "instructions", "waiting_confirmation", "waiting_human",
                        "confirmation_requested"):
                if key in only:
                    payload[key] = only[key]
            thread_ids = only.get("thread_ids") or []
            payload["thread_id"] = thread_ids[0] if thread_ids else ""
            if len(only["messages"]) == 1:
                only_msg = only["messages"][0]
                payload["external_msg_id"] = only_msg.get("external_msg_id") or ""
                payload["sender"] = only_msg.get("sender") or ""
                payload["text"] = only_msg.get("text") or ""
        if kind == "ticket_attention":
            if len(groups) == 1:
                group = groups[0]
                title = group.get("ticket_title") or "-"
                if group.get("confirmation_requested"):
                    summary = (f"{prefix}工单 {group.get('ticket_id') or '-'} ({title}) "
                               f"等待确认是否派发（窗口聚合 {total_messages} 条新消息）")
                else:
                    summary = (f"{prefix}工单 {group.get('ticket_id') or '-'} ({title}) "
                               f"等待确认期间收到 {total_messages} 条新消息")
            else:
                summary = (f"{prefix}{len(groups)} 张等待确认工单聚合收到 "
                           f"{total_messages} 条新消息")
            self._emit_ticket_event(super_id, "ticket_attention", summary, payload)
            return
        if len(groups) == 1:
            group = groups[0]
            policy_label = self._ticket_policy_label(
                str(group.get("dispatch_policy") or "manual"))
            tid = group.get("ticket_id") or "-"
            if total_messages == 1:
                summary = f"{prefix}工单 {tid} 收到新输入（{policy_label}）"
            else:
                summary = (f"{prefix}工单 {tid} 聚合收到 {total_messages} 条新输入"
                           f"（{policy_label}）")
        else:
            summary = (f"{prefix}{len(groups)} 张工单聚合收到 "
                       f"{total_messages} 条新输入")
        self._emit_ticket_event(super_id, "ticket_input", summary, payload)

    def _emit_routing_requests(self, super_id: str, payloads: list[dict],
                               urgent: bool = False) -> None:
        urgent = bool(urgent)
        prefix = "【紧急】" if urgent else ""
        if len(payloads) == 1:
            payload = dict(payloads[0])
            payload["urgent"] = urgent
            source = payload.get("source") or ""
            self._emit_ticket_event(
                super_id, "routing_request",
                f"{prefix}来源 {source or '-'} 收到待研判消息（话题 {payload.get('thread_id') or '-'}）",
                payload)
            return
        source = str(payloads[0].get("source") or "")
        thread_ids: list[str] = []
        combined_refs: list = []
        combined_candidates: list = []
        detail_lines: list[str] = []
        for idx, payload in enumerate(payloads, 1):
            thread_id = str(payload.get("thread_id") or "")
            if thread_id and thread_id not in thread_ids:
                thread_ids.append(thread_id)
            for ref in payload.get("external_refs") or []:
                if ref not in combined_refs:
                    combined_refs.append(ref)
            for cand in payload.get("candidates") or []:
                if cand not in combined_candidates:
                    combined_candidates.append(cand)
            msg_seq = payload.get("message_seq")
            detail_lines.append(
                f"#{idx} {payload.get('details') or ''} "
                f"[thread={thread_id or '-'} "
                f"msg={payload.get('external_msg_id') or '-'} "
                f"seq={msg_seq if msg_seq is not None else '-'}]")
        combined_text = "\n".join(
            f"- [{p.get('thread_id') or '-'}/{p.get('external_msg_id') or '-'}] "
            f"{p.get('sender') or '-'}: {p.get('text') or ''}"
            for p in payloads)
        payload = {
            "urgent": urgent,
            "source": source,
            "count": len(payloads),
            "thread_ids": thread_ids,
            "thread_id": thread_ids[0] if len(thread_ids) == 1 else "",
            "external_msg_ids": [p.get("external_msg_id") or "" for p in payloads],
            "messages": payloads,
            "text": combined_text[:4000],
            "details": "\n".join(detail_lines),
            "candidates": combined_candidates,
            "external_refs": combined_refs,
        }
        self._emit_ticket_event(
            super_id, "routing_request",
            f"{prefix}来源 {source or '-'} 收到 {len(payloads)} 条待研判消息"
            f"（话题 {', '.join(thread_ids) or '-'}）",
            payload)

    # ------------------------------------------------------------------
    # 启动恢复：daemon 重启后接管 DB 中残留的在途 worker
    # ------------------------------------------------------------------
    def recover_orphaned_workers(self) -> dict:
        summary = {"recovered": [], "watching": [], "repaired_events": []}
        if not getattr(self.cfg, "recovery_enabled", True):
            return summary
        for worker in self.store.list_workers():
            wid = worker["worker_id"]
            if worker.get("status") not in _ACTIVE_WORKER_STATUSES:
                continue
            result = self._recover_worker_once(wid)
            action = result.get("action")
            if action == "finalized":
                summary["recovered"].append({
                    "worker_id": wid, "status": result.get("status"),
                    "emitted": bool(result.get("emitted")),
                })
            elif action == "watching":
                summary["watching"].append(wid)
                self._start_recovery_watch(wid)
        summary["repaired_events"] = self._repair_terminal_events()
        return summary

    def _recover_worker_once(self, worker_id: str) -> dict:
        worker = self.store.get_worker(worker_id)
        if not worker:
            return {"action": "skipped", "reason": "worker not found"}
        with self._lock:
            turn = self._turns.get(worker_id)
            if turn is not None and not turn.cancelled:
                return {"action": "skipped", "reason": "active turn tracked"}
        if worker.get("status") not in _ACTIVE_WORKER_STATUSES:
            return {"action": "skipped", "reason": f"status={worker.get('status')}"}
        conv = str(worker.get("conversation_id") or "").strip()
        info: dict = {"found": False}
        if not conv:
            decision, result_text, error_text = (
                "failed", "",
                "daemon restarted before ACP session id was captured; in-flight turn lost")
        else:
            try:
                info = session_recovery_info(conv, self.cfg.transcript_home)
            except Exception as e:
                logger.warning("recovery probe failed for worker %s (%s): %s", worker_id, conv, e)
                info = {"found": False}
            if not info.get("found"):
                decision, result_text, error_text = (
                    "failed", "",
                    f"session {conv} not found in transcripts/session db after daemon restart; "
                    "cannot recover result")
            else:
                decision, result_text, error_text = self._classify_session_state(info, worker)
        if decision in ("completed", "failed", "stopped"):
            ref = worker.get("turn_started_at") or worker.get("updated_at")
            emitted = self._finalize_worker(
                worker_id, decision, result_text, error_text,
                since=ref, source="recovery")
            return {"action": "finalized", "status": decision, "emitted": emitted}
        with self._lock:
            if worker_id not in self._turns:
                live = self._live.setdefault(worker_id, {"phase": "recovering", "current_tool": ""})
                live["phase"] = "recovering"
                live["current_tool"] = ""
                live["recovery"] = (info.get("status") or "waiting") if conv else "unknown"
        return {"action": "watching", "status": worker.get("status")}

    def _classify_session_state(self, info: dict, worker: dict) -> tuple[str, str, str]:
        """根据会话库状态与 transcript 证据判定残留 worker 的终态/仍在运行。"""
        conv = str(info.get("conversation_id") or worker.get("conversation_id") or "")
        status_raw = str(info.get("status") or "").strip()
        status = status_raw.lower()
        result_text = str(info.get("last_assistant_text") or "").strip()
        pending = str(info.get("pending_tool_call") or "")
        mtime_ms = int(info.get("transcript_mtime_ms") or 0)
        stale_sec = float(getattr(self.cfg, "recovery_pending_stale_sec", 120.0) or 0.0)
        pending_stale = bool(pending) and stale_sec > 0 and mtime_ms > 0 \
            and int(time.time() * 1000) - mtime_ms > stale_sec * 1000
        if pending and not pending_stale:
            return "running", "", ""
        ref_iso = worker.get("turn_started_at") or worker.get("updated_at") or ""
        turn_ref_ms = int(_parse_iso(ref_iso) * 1000) if ref_iso else 0
        last_msg_ms = max(int(info.get("last_message_at_ms") or 0),
                          int(info.get("last_assistant_at_ms") or 0),
                          int(info.get("terminal_at_ms") or 0))
        both_older = (
            turn_ref_ms > 0 and last_msg_ms > 0
            and last_msg_ms + 5000 < turn_ref_ms
            and (mtime_ms == 0 or mtime_ms + 5000 < turn_ref_ms)
        )
        stop_reason = str(info.get("terminal_stop_reason") or "").strip().lower()
        term_ms = int(info.get("terminal_at_ms") or 0)
        # 本轮（turn_ref 之后）的 transcript 终态优先于会话库 status（手动续跑时会话库 status 可能一直是 Completed）
        terminal_fresh = bool(stop_reason) and (
            turn_ref_ms <= 0 or (term_ms > 0 and term_ms + 1000 >= turn_ref_ms))
        if terminal_fresh:
            if stop_reason in _STOP_COMPLETED_REASONS:
                return "completed", result_text, ""
            if stop_reason in _STOP_FAILED_REASONS:
                return "failed", result_text, \
                    f"session {conv} stopped with reason {stop_reason}"
            if stop_reason in _STOP_STOPPED_REASONS:
                return "stopped", result_text, \
                    f"session {conv} stopped with reason {stop_reason}"
        if stop_reason:
            # 会话用 acp-terminal-state 标记回合结束：现有终态属于本轮之前，说明新回合仍在进行
            # （即使工具/子任务调用很久未返回、transcript 暂时无写入，也不能当作完成）
            return "running", "", ""
        if status in _SESSION_COMPLETED_STATUSES:
            if both_older:
                return "running", "", ""
            last_type = str(info.get("last_record_type") or "").strip().lower()
            # 本轮已有 transcript 活动且停在工具结果等中间态，说明会话仍在继续（如刚返回子任务结果）
            if (info.get("has_transcript") and last_type in _IN_FLIGHT_RECORD_TYPES
                    and not pending_stale):
                return "running", result_text, ""
            return "completed", result_text, ""
        if status in _SESSION_FAILED_STATUSES:
            return "failed", result_text, f"session {conv} ended with status {status_raw}"
        if status in _SESSION_STOPPED_STATUSES:
            return "stopped", result_text, f"session {conv} ended with status {status_raw}"
        if status in _SESSION_RUNNING_STATUSES:
            return "running", result_text, ""
        if info.get("has_transcript"):
            last_role = str(info.get("last_message_role") or "").strip().lower()
            last_type = str(info.get("last_record_type") or "").strip().lower()
            if last_role == "assistant" and result_text:
                if last_type in _IN_FLIGHT_RECORD_TYPES and not pending_stale:
                    return "running", result_text, ""
                if both_older:
                    return "running", "", ""
                return "completed", result_text, ""
            if (last_role == "user" or last_type in _IN_FLIGHT_RECORD_TYPES) and not pending_stale:
                return "running", "", ""
            if last_role == "assistant" and not result_text:
                return "failed", "", f"session {conv} transcript assistant message has no text"
            return "failed", "", f"cannot determine result from transcript of session {conv}"
        if status:
            return "failed", "", \
                f"session {conv} has unrecognized status {status_raw!r} and no transcript"
        return "failed", "", \
            f"session {conv} has no usable status or transcript after daemon restart"

    def _start_recovery_watch(self, worker_id: str) -> None:
        with self._lock:
            existing = self._recovery_threads.get(worker_id)
            if existing is not None and existing.is_alive():
                return
            t = threading.Thread(target=self._recovery_watch_main, args=(worker_id,),
                                 daemon=True, name=f"recover-{worker_id[:8]}")
            self._recovery_threads[worker_id] = t
            t.start()

    def _recovery_watch_main(self, worker_id: str) -> None:
        timeout = float(getattr(self.cfg, "recovery_timeout_sec", 0.0) or 0.0)
        deadline = time.time() + timeout if timeout > 0 else 0.0
        interval = max(0.02, float(getattr(self.cfg, "recovery_poll_interval_sec", 2.0) or 2.0))
        try:
            while not self._stop_event.is_set():
                try:
                    res = self._recover_worker_once(worker_id)
                except Exception:
                    logger.exception("recovery watch failed for worker %s", worker_id)
                    res = {"action": "skipped"}
                action = res.get("action")
                if action in ("finalized", "skipped"):
                    return
                if deadline and time.time() >= deadline:
                    worker = self.store.get_worker(worker_id) or {}
                    if worker.get("status") in _ACTIVE_WORKER_STATUSES:
                        self._finalize_worker(
                            worker_id, "failed", "",
                            f"recovery timed out after {timeout:g}s waiting for session "
                            f"{worker.get('conversation_id') or '-'} to finish",
                            source="recovery")
                    return
                if self._stop_event.wait(interval):
                    return
        finally:
            with self._lock:
                if self._recovery_threads.get(worker_id) is threading.current_thread():
                    self._recovery_threads.pop(worker_id, None)

    def _repair_terminal_events(self) -> list[dict]:
        """启动时补发“状态已写回但事件丢失”的终态事件（已存在则跳过）。"""
        repaired = []
        for worker in self.store.list_workers():
            status = worker.get("status")
            if status not in _TERMINAL_WORKER_STATUSES:
                continue
            wid = worker["worker_id"]
            turn_ref = worker.get("turn_started_at")
            ref = turn_ref or worker.get("completed_at") or worker.get("updated_at")
            # 无 turn 标记的历史终态 worker 只要已有终态事件就跳过，避免重复补发
            if self.store.has_worker_event_since(
                    wid, _TERMINAL_EVENT_TYPES, turn_ref if turn_ref else None):
                continue
            emitted = self._emit_worker_event(
                wid, status, worker.get("result") or "", worker.get("error") or "",
                since=ref, source="startup_repair")
            if emitted:
                repaired.append({"worker_id": wid, "status": status})
        return repaired

    # ------------------------------------------------------------------
    # 交互挂起（ask 策略）
    # ------------------------------------------------------------------
    @staticmethod
    def _permission_response(mode: str, options: list[dict]) -> dict:
        if mode == "allow":
            return auto_permission_response(options)
        chosen = None
        for opt in options:
            kind = str(opt.get("kind") or "").lower()
            if kind.startswith("reject") or kind.startswith("deny"):
                chosen = opt
                break
        if chosen is None:
            return {"outcome": {"outcome": "cancelled"}}
        return {"outcome": {"outcome": "selected",
                            "optionId": str(chosen.get("optionId") or "")}}

    def _handle_interaction(self, worker_id: str, kind: str, payload: dict):
        if kind == "elicitation":
            return self._handle_elicitation(worker_id, payload)
        if kind != "permission":
            return {}
        options = list(payload.get("options") or [])
        title = str(payload.get("title") or "Approval")
        if self.cfg.approval_policy != "ask":
            return auto_permission_response(options)
        # 先发布对应事件，再让查询方看到待决请求。等待决议时不持锁。
        with self._lock:
            waiter, request_id = self._open_interaction(
                worker_id, "permission",
                {"request_id": "", "kind": "permission", "title": title,
                 "options": options, "created_at": _now()})
            self._emit_interaction_event(worker_id, request_id, kind="permission",
                                         title=title,
                                         summary=f"worker {worker_id} 等待审批: {title}")
        result = self._wait_interaction(worker_id, request_id, waiter)
        if not isinstance(result, dict):
            return self._permission_response("deny", options)
        return result

    def _handle_elicitation(self, worker_id: str, payload: dict):
        request = payload.get("request") if isinstance(payload.get("request"), dict) else {}
        message = str(payload.get("title") or payload.get("message")
                      or request.get("message") or "question")
        schema = (request.get("requestedSchema") or request.get("requested_schema")
                  or {})
        mode = str(request.get("mode") or "")
        record = {
            "request_id": "", "kind": "elicitation", "title": message,
            "message": message, "mode": mode,
            "requested_schema": schema if isinstance(schema, dict) else {},
            "request": request, "created_at": _now(),
        }
        # 先发布对应事件，再让查询方看到待决请求。等待决议时不持锁。
        with self._lock:
            waiter, request_id = self._open_interaction(worker_id, "elicitation", record)
            self._emit_interaction_event(
                worker_id, request_id, kind="elicitation", title=message,
                summary=f"worker {worker_id} 需要回答: {message[:200]}",
                extra={"message": message, "mode": mode,
                       "requested_schema": record["requested_schema"]})
        result = self._wait_interaction(worker_id, request_id, waiter)
        if not isinstance(result, dict):
            return {"action": "cancel"}
        return result

    def _open_interaction(self, worker_id: str, kind: str, record: dict) -> tuple[dict, str]:
        request_id = uuid.uuid4().hex[:8]
        record = dict(record)
        record["request_id"] = request_id
        record.setdefault("kind", kind)
        record.setdefault("created_at", _now())
        waiter = {"event": threading.Event(), "result": None, "record": record}
        with self._lock:
            self._interactions[(worker_id, request_id)] = waiter
        self.store.update_worker(worker_id, status="needs_attention")
        self._live.setdefault(worker_id, {})["phase"] = "needs_attention"
        self._ticket_on_worker_attention(worker_id, str(record.get("title") or kind))
        return waiter, request_id

    def _emit_interaction_event(self, worker_id: str, request_id: str, *,
                                kind: str, title: str, summary: str,
                                extra: dict | None = None) -> None:
        worker = self.store.get_worker(worker_id) or {}
        ticket_id = str(worker.get("ticket_id") or self._ticket_id_for_worker(worker_id) or "")
        payload = {"worker_id": worker_id, "request_id": request_id,
                   "kind": kind, "title": title}
        if ticket_id:
            payload["ticket_id"] = ticket_id
        if extra:
            payload.update(extra)
        self.store.add_event(worker.get("super_id", ""), worker_id,
                             "interaction_request", summary[:2000], payload)

    def _wait_interaction(self, worker_id: str, request_id: str,
                          waiter: dict) -> dict | None:
        timeout = self.cfg.approval_timeout_sec
        answered = waiter["event"].wait(timeout=timeout if timeout > 0 else None)
        if not answered:
            with self._lock:
                self._interactions.pop((worker_id, request_id), None)
            return None
        with self._lock:
            result = waiter.get("result")
            self._interactions.pop((worker_id, request_id), None)
        current = self.store.get_worker(worker_id) or {}
        if current.get("status") == "needs_attention":
            self.store.update_worker(worker_id, status="running")
        live = self._live.setdefault(worker_id, {})
        if live.get("phase") == "needs_attention":
            live["phase"] = "running"
        tid = self._ticket_id_for_worker(worker_id)
        if tid:
            ticket = self.store.get_ticket(tid)
            if (ticket and ticket.get("status") in ("waiting_human", "open")
                    and (ticket.get("active_worker_id") or "") == worker_id):
                self.store.update_ticket(tid, status="working", waiting_on="worker",
                                         open_question="")
                self.store.add_ticket_history(
                    tid, "note", f"worker {worker_id} interaction resolved")
        return result if isinstance(result, dict) else None

    def resolve_interaction(self, worker_id: str, request_id: str,
                            decision: str = "", option_id: str = "",
                            action: str = "", content=None) -> dict:
        key = (worker_id, request_id)
        with self._lock:
            waiter = self._interactions.get(key)
        if not waiter:
            raise NotFound("interaction not found")
        record = waiter["record"]
        kind = str(record.get("kind") or "permission")
        if kind == "elicitation":
            response = self._elicitation_response(decision, action, content)
        else:
            options = list(record.get("options") or [])
            if option_id:
                response = {"outcome": {"outcome": "selected", "optionId": option_id}}
            else:
                mode = "deny" if str(decision or "").lower() in (
                    "deny", "reject", "cancel", "cancelled") else "allow"
                response = self._permission_response(mode, options)
        waiter["result"] = response
        waiter["event"].set()
        return {"ok": True, "worker_id": worker_id,
                "request_id": request_id, "response": response}

    @staticmethod
    def _elicitation_response(decision: str, action: str, content) -> dict:
        raw = str(action or decision or "").strip().lower()
        if not raw:
            raw = "accept" if content is not None else "cancel"
        if raw in ("accept", "allow", "approve", "yes", "ok", "answer", "submit"):
            resolved = "accept"
        elif raw in ("decline", "deny", "reject", "no"):
            resolved = "decline"
        elif raw in ("cancel", "cancelled", "canceled", "abort"):
            resolved = "cancel"
        else:
            raise ServiceError(f"invalid elicitation action: {raw}")
        if resolved != "accept":
            return {"action": resolved}
        if content is None:
            payload = {}
        elif isinstance(content, dict):
            payload = content
        elif isinstance(content, str):
            try:
                parsed = json.loads(content)
                payload = parsed if isinstance(parsed, dict) else {"answer": content}
            except Exception:
                payload = {"answer": content}
        else:
            raise ServiceError("elicitation content must be an object or string")
        return {"action": "accept", "content": payload}

    def _release_interaction(self, key: tuple[str, str], cancelled: bool = True) -> None:
        with self._lock:
            waiter = self._interactions.get(key)
        if not waiter:
            return
        record = waiter.get("record") or {}
        if record.get("kind") == "permission":
            waiter["result"] = {"outcome": {"outcome": "cancelled"}}
        else:
            waiter["result"] = {"action": "cancel"}
        waiter["event"].set()

    def _release_worker_interactions(self, worker_id: str) -> None:
        with self._lock:
            keys = [k for k in self._interactions if k[0] == worker_id]
        for key in keys:
            self._release_interaction(key, cancelled=True)

    def _pending_interactions_for(self, worker_id: str) -> list[dict]:
        with self._lock:
            return [dict(w["record"]) for (wid, _), w in self._interactions.items()
                    if wid == worker_id]

    # ------------------------------------------------------------------
    # hook 事件入口（external/adopted 会话完成感知）
    # ------------------------------------------------------------------
    @staticmethod
    def _is_duplicate_completed_result(worker: dict, result_text: str) -> bool:
        """判断已 completed worker 的重复 Stop/SubagentStop 上报是否同一结果。"""
        incoming = _normalize_result_text(result_text)
        if not incoming:
            return True
        existing = _normalize_result_text(worker.get("result") or "")
        if incoming == existing:
            return True
        if not existing:
            return False
        completed_ts = _parse_iso(str(worker.get("completed_at") or ""))
        if completed_ts <= 0 or time.time() - completed_ts >= _RESULT_DEDUPE_WINDOW_SEC:
            return False
        if incoming.startswith(existing) or existing.startswith(incoming):
            return True
        head = min(len(incoming), len(existing), 240)
        if head >= 40 and incoming[:head] == existing[:head]:
            return True
        return SequenceMatcher(None, existing[:4000], incoming[:4000]).ratio() >= 0.9

    def hook_event(self, payload: dict) -> dict:
        payload = payload if isinstance(payload, dict) else {}
        conv = str(payload.get("conversation_id") or payload.get("session_id")
                   or payload.get("sessionId") or payload.get("conversationId") or "")
        raw_event = str(payload.get("event") or payload.get("hook_event_name")
                        or payload.get("hookEventName") or "event")
        ev = raw_event.strip().lower()
        if not conv:
            return {"ok": True, "ignored": True, "reason": "missing conversation_id/session_id"}
        worker = self.store.find_worker_by_conversation(conv)
        if not worker:
            return {"ok": True, "ignored": True,
                    "reason": "no worker bound to conversation", "conversation_id": conv}
        worker_id = worker["worker_id"]
        with self._lock:
            active_turn = self._turns.get(worker_id)
        if active_turn is not None and not active_turn.cancelled:
            # 由本服务驱动的 turn 会通过 ACP 响应自行上报完成，忽略 hook 避免重复事件
            return {"ok": True, "ignored": True,
                    "reason": "service-driven worker turn is tracked by ACP", "worker_id": worker_id}

        result_text = str(payload.get("result") or payload.get("message")
                          or payload.get("last_message") or payload.get("text") or "").strip()
        transcript_path = str(payload.get("transcript_path") or payload.get("transcriptPath") or "")
        # Stop = Agent 完成响应（每轮）；SessionEnd 会在切换/清空会话时也触发，
        # 不能当作完成信号（否则切换标签页会误判 worker 完成）。
        terminal_events = ("stop", "subagentstop", "subagent_stop", "completed", "done")
        if ev in ("sessionend", "session_end"):
            if worker.get("status") == "completed" and \
                    self._is_duplicate_completed_result(worker, result_text):
                return {"ok": True, "deduped": True, "worker_id": worker_id,
                        "worker": self.get_worker(worker_id)}
            return {"ok": True, "ignored": True, "worker_id": worker_id,
                    "reason": "SessionEnd fires on session switch/clear; use Stop for completion"}
        if not result_text and ev in terminal_events:
            try:
                result_text = last_assistant_text(
                    conv, self.cfg.transcript_home, transcript_path)
            except Exception:
                result_text = ""

        if ev in terminal_events:
            if worker.get("status") == "completed" and \
                    self._is_duplicate_completed_result(worker, result_text):
                return {"ok": True, "deduped": True, "worker_id": worker_id,
                        "worker": self.get_worker(worker_id)}
            if worker.get("status") == "stopped" and not result_text:
                return {"ok": True, "deduped": True, "worker_id": worker_id,
                        "worker": self.get_worker(worker_id)}
            self.store.update_worker(worker_id, status="completed",
                                     result=result_text or worker.get("result") or "",
                                     error="", completed_at=_now())
            self._live.setdefault(worker_id, {})["phase"] = "done"
            self._ticket_on_worker_finalized(worker_id, "completed", result_text or "", "")
            self._emit_worker_event(worker_id, "completed", result_text, "")
            return {"ok": True, "worker_id": worker_id, "worker": self.get_worker(worker_id)}

        if ev in ("failed", "error"):
            err = str(payload.get("error") or result_text or "hook reported failure")
            self.store.update_worker(worker_id, status="failed", error=err,
                                     completed_at=_now())
            self._live.setdefault(worker_id, {})["phase"] = "failed"
            self._ticket_on_worker_finalized(worker_id, "failed", "", err)
            self._emit_worker_event(worker_id, "failed", "", err)
            return {"ok": True, "worker_id": worker_id, "worker": self.get_worker(worker_id)}

        if ev in ("notification", "needs_attention", "approval", "ask", "permission_request"):
            msg = str(payload.get("message") or result_text or raw_event)
            notification_type = str(payload.get("notification_type")
                                    or payload.get("notificationType") or "")
            if _is_idle_notification(msg, notification_type):
                return {"ok": True, "ignored": True, "reason": "idle notification",
                        "worker_id": worker_id}
            current = self.store.get_worker(worker_id) or worker
            status_now = str(current.get("status") or "")
            if status_now in _TERMINAL_WORKER_STATUSES:
                self.store.add_event(
                    worker["super_id"], worker_id, "worker_event",
                    f"worker {worker_id} hook event={raw_event} ignored "
                    f"(worker already {status_now}): {msg[:500]}",
                    {"worker_id": worker_id, "event": raw_event, "message": msg[:3000],
                     "notification_type": notification_type,
                     "worker_status": status_now})
                return {"ok": True, "ignored": True,
                        "reason": f"worker already {status_now}",
                        "worker_id": worker_id, "worker": self.get_worker(worker_id)}
            has_waiter = bool(self._pending_interactions_for(worker_id))
            if not has_waiter and status_now not in _WORKER_ACTIVE_STATUSES:
                self.store.add_event(
                    worker["super_id"], worker_id, "worker_event",
                    f"worker {worker_id} hook event={raw_event} ignored "
                    f"(worker status {status_now or 'unknown'}): {msg[:500]}",
                    {"worker_id": worker_id, "event": raw_event, "message": msg[:3000],
                     "notification_type": notification_type,
                     "worker_status": status_now})
                return {"ok": True, "ignored": True,
                        "reason": f"worker not active ({status_now or 'unknown'})",
                        "worker_id": worker_id}
            self.store.update_worker(worker_id, status="needs_attention")
            self._live.setdefault(worker_id, {})["phase"] = "needs_attention"
            self._ticket_on_worker_attention(worker_id, msg)
            self.store.add_event(
                worker["super_id"], worker_id, "worker_needs_attention",
                f"worker {worker_id} ({worker.get('title', '')[:60]}) 需要关注: {msg[:1500]}",
                {"worker_id": worker_id, "message": msg[:3000],
                 "notification_type": notification_type})
            return {"ok": True, "worker_id": worker_id, "worker": self.get_worker(worker_id)}

        msg = str(payload.get("message") or result_text or raw_event)
        self.store.add_event(
            worker["super_id"], worker_id, "worker_event",
            f"worker {worker_id} hook event={raw_event}: {msg[:500]}",
            {"worker_id": worker_id, "event": raw_event, "message": msg[:3000]})
        return {"ok": True, "worker_id": worker_id, "worker": self.get_worker(worker_id)}

    # ------------------------------------------------------------------
    # 事件 / 查询
    # ------------------------------------------------------------------
    def list_events(self, super_id: str | None = None, include_delivered: bool = True,
                    limit: int = 200) -> list[dict]:
        if super_id:
            self._require_super(super_id)
        return self.store.list_events(super_id=super_id,
                                      include_delivered=include_delivered, limit=limit)

    def ack_events(self, super_id: str, up_to_seq: int) -> dict:
        sup = self._require_super(super_id)
        count = self.store.ack_events(sup["super_id"], up_to_seq)
        return {"ok": True, "super_id": sup["super_id"], "acked": count}

    def get_worker(self, worker_id: str) -> dict:
        worker = self.store.get_worker(worker_id)
        if not worker:
            raise NotFound(f"worker not found: {worker_id}")
        out = dict(worker)
        out["external"] = bool(out.get("external"))
        with self._lock:
            live = dict(self._live.get(worker_id, {}))
        out["phase"] = live.get("phase") or out.get("status")
        out["current_tool"] = live.get("current_tool") or ""
        out["recovery"] = live.get("recovery") or ""
        out["pending_interactions"] = self._pending_interactions_for(worker_id)
        if (not out.get("result") and out.get("status") in ("completed", "idle")
                and out.get("conversation_id")):
            try:
                fallback = last_assistant_text(
                    out["conversation_id"], self.cfg.transcript_home)
                if fallback:
                    out["result"] = fallback
            except Exception:
                pass
        return out

    def list_workers(self, super_id: str | None = None) -> list[dict]:
        workers = self.store.list_workers(super_id)
        out = []
        with self._lock:
            live_map = {k: dict(v) for k, v in self._live.items()}
            pending = {}
            for (wid, _), w in self._interactions.items():
                pending[wid] = pending.get(wid, 0) + 1
        for w in workers:
            live = live_map.get(w["worker_id"], {})
            item = dict(w)
            item["external"] = bool(item.get("external"))
            item["phase"] = live.get("phase") or item.get("status")
            item["current_tool"] = live.get("current_tool") or ""
            item["recovery"] = live.get("recovery") or ""
            item["pending_interactions"] = pending.get(w["worker_id"], 0)
            result = item.get("result") or ""
            if len(result) > 500:
                item["result"] = result[:500] + "…"
            out.append(item)
        return out

    def list_topics(self, super_id: str | None = None, status: str | None = None,
                    chat_id: str | None = None, limit: int = 500) -> list[dict]:
        if super_id:
            self._require_super(super_id)
        return self.store.list_topics(
            super_id=super_id, status=status, chat_id=chat_id, limit=limit)

    def list_pending_actions(self, super_id: str | None = None) -> dict:
        """汇总需要用户处理的事项：待确认工单、待审批 worker、失败 worker。"""
        supers = [self._require_super(super_id)] if super_id else self.store.list_supers()
        tickets_out: list[dict] = []
        workers_out: list[dict] = []
        failed_out: list[dict] = []
        for sup in supers:
            sid = sup["super_id"]
            for ticket in self.store.list_tickets(
                    super_id=sid, include_closed=False, limit=500):
                if str(ticket.get("status") or "") != "waiting_human":
                    continue
                inputs = self.store.list_ticket_inputs(
                    ticket["ticket_id"], pending_only=True, limit=20)
                tickets_out.append({
                    "ticket_id": ticket["ticket_id"],
                    "title": ticket.get("title") or "",
                    "kind": ticket.get("kind") or "",
                    "status": ticket.get("status") or "",
                    "dispatch_policy": ticket.get("dispatch_policy") or "",
                    "open_question": ticket.get("open_question") or "",
                    "source": ticket.get("source") or "",
                    "requester": ticket.get("requester") or "",
                    "origin_thread_id": ticket.get("origin_thread_id") or "",
                    "pending_inputs": len(inputs),
                    "updated_at": ticket.get("updated_at") or "",
                    "created_at": ticket.get("created_at") or "",
                })
            for worker in self.list_workers(sid):
                status = str(worker.get("status") or "").strip()
                if status == "needs_attention":
                    full = self.get_worker(worker["worker_id"])
                    pending = full.get("pending_interactions") or []
                    # 只列有真实待回交互或仍活跃（未完成）的 attention worker；
                    # 已完成但被历史误标 needs_attention 的 worker 不再当待处理噪音。
                    if not pending and worker.get("completed_at"):
                        continue
                    workers_out.append({
                        "worker_id": worker["worker_id"],
                        "title": worker.get("title") or "",
                        "ticket_id": worker.get("ticket_id") or "",
                        "status": status,
                        "pending_interactions": pending,
                    })
                elif status == "failed":
                    failed_out.append({
                        "worker_id": worker["worker_id"],
                        "title": worker.get("title") or "",
                        "ticket_id": worker.get("ticket_id") or "",
                        "error": str(worker.get("error") or "")[:300],
                        "updated_at": worker.get("updated_at") or "",
                    })
        tickets_out.sort(key=lambda x: str(x.get("updated_at") or ""))
        return {
            "tickets": tickets_out,
            "workers": workers_out,
            "failed_workers": failed_out,
            "count": len(tickets_out) + len(workers_out),
        }

    def dashboard(self, summary_only=False) -> dict:
        """Read-only business and transport projections share the same sample."""
        with self._lock:
            view = self.store.dashboard_projection()
            active = set(self.mail.active) | {r["target_id"] for r in self.store.relay_runs()}
            waking = set(self._waking)
            recovering = len(self.mail.recovering)
            interactions = {wid for wid, _ in self._interactions}
            phases = {wid: live.get("phase") for wid, live in self._live.items()}

        workers, supers, peers = view["workers"], view["supervisors"], view["peers"]
        for w in workers:
            w["phase"] = phases.get(w["id"]) or w["status"]
            w["needs_input"] = (w["status"] == "needs_attention"
                                and (w["id"] in interactions or not w["completed_at"]))
        for sup in supers:
            sup["waking"] = sup["id"] in waking
        for peer in peers:
            peer["busy"] = peer["id"] in active

        routes = set(self.mail.runtimes)
        addresses = supers + workers + peers
        routes.update(x["runtime"] for x in addresses)
        runtimes = [{"name": key, "configured": self.mail.runtimes.get(key, {}).get("available", False),
                     "count": sum(x["runtime"] == key for x in addresses),
                     "transport": self.cfg.codex_transport if key == "codex" else
                                  self.mail.runtimes.get(key, {}).get("transport", "acp")}
                    for key in sorted(routes)]
        summary = {
            "as_of": _now(),
            "business": {
                "tickets": view.pop("ticket_counts"), "topics": view.pop("topic_counts"),
                "workers": dict(Counter(w["status"] for w in workers)),
                "awaiting_workers": sum(w["needs_input"] for w in workers),
                "supervisors": len(supers), "waking": len(waking),
            },
            "relay": {
                "addresses": len(addresses), "peers": len(peers), "runtimes": runtimes,
                "recovering": recovering, "messages": view.pop("mail_counts"),
                "kinds": view.pop("mail_kinds"), "events": view.pop("event_counts"),
            },
        }
        return {"ok": True, "summary": summary, **({} if summary_only else view)}

    def get_state(self) -> dict:
        supers = self.list_superagents()
        workers = self.store.list_workers()
        counts: dict[str, int] = {}
        for w in workers:
            counts[w["status"]] = counts.get(w["status"], 0) + 1
        return {
            "superagents": supers,
            "workers": len(workers),
            "worker_status": counts,
            "agent_messages": self.store.agent_message_counts(),
            "waking": sorted(self._waking),
            "pending_events_total": sum(s["pending_events"] for s in supers),
        }

    # ------------------------------------------------------------------
    # 协调循环：事件合并 + 唤醒 superagent
    # ------------------------------------------------------------------
    def _coordinator_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._coordinator_once()
            except Exception:
                logger.exception("coordinator tick failed")
            self._stop_event.wait(self.cfg.poll_interval_sec)

    def _coordinator_once(self) -> None:
        now = time.time()
        for sup in self.store.list_supers():
            if not bool(sup.get("auto_wake")):
                continue
            sid = sup["super_id"]
            if sid in self._waking:
                continue
            if not sup.get("conversation_id"):
                continue
            events = self.store.pending_events(sid, self.cfg.max_delivery_attempts)
            if not events:
                continue
            # 失败重试退避：base * 2^attempts（避免 IDE/ACP 瞬时不可用把重试瞬间耗尽）
            def _due(ev: dict) -> bool:
                last_at = _parse_iso(ev.get("last_attempt_at") or "")
                if not last_at:
                    return True
                delay = max(1.0, self.cfg.wake_debounce_sec) * (
                    2 ** min(int(ev.get("attempts") or 0), 4))
                return now - last_at >= delay

            events = [e for e in events if _due(e)]
            if not events:
                continue
            oldest = _parse_iso(events[0].get("created_at") or "") or now
            if now - oldest < self.cfg.wake_debounce_sec:
                continue
            seqs = [e["seq"] for e in events]
            self.store.claim_events(seqs)
            digest = self._build_digest(sup, events)
            with self._lock:
                self._waking.add(sid)
            t = threading.Thread(
                target=self._wake_super_main,
                args=(sid, sup["conversation_id"], digest, seqs),
                daemon=True, name=f"wake-{sid}")
            with self._lock:
                self._wake_threads[sid] = t
            t.start()
        self._maybe_stall_watchdog(now)
        self.mail.tick()
        self.team.tick()

    def _maybe_stall_watchdog(self, now: float) -> None:
        """按固定间隔节流触发停滞巡检（由 Coordinator 每 poll 周期调用）。"""
        threshold = float(getattr(self.cfg, "stall_watchdog_sec", 0.0) or 0.0)
        if threshold <= 0:
            self._stall_alerts.clear()
            return
        scan_interval = min(_STALL_WATCHDOG_SCAN_INTERVAL_SEC, max(0.05, threshold))
        if now - self._last_stall_scan_at < scan_interval:
            return
        self._last_stall_scan_at = now
        self._stall_watchdog_once(now=now)

    def _stall_watchdog_once(self, now: float | None = None) -> list[int]:
        """扫描各 auto_wake super 的活跃工单/worker，超时无新活动则写 stall_alert 事件。"""
        threshold = float(getattr(self.cfg, "stall_watchdog_sec", 0.0) or 0.0)
        if threshold <= 0:
            self._stall_alerts.clear()
            return []
        now = time.time() if now is None else float(now)
        interval = max(0.0, float(getattr(self.cfg, "stall_alert_interval_sec", 1800.0) or 0.0))
        active_keys: set[tuple[str, str]] = set()
        emitted: list[int] = []
        for sup in self.store.list_supers():
            if not bool(sup.get("auto_wake")) or not sup.get("conversation_id"):
                continue
            emitted.extend(self._scan_super_stalls(
                sup["super_id"], now, threshold, interval, active_keys))
        for key in list(self._stall_alerts.keys()):
            if key not in active_keys:
                self._stall_alerts.pop(key, None)
        return emitted

    def _scan_super_stalls(self, super_id: str, now: float, threshold: float,
                           interval: float, active_keys: set[tuple[str, str]]) -> list[int]:
        tickets = self.store.list_tickets(super_id=super_id, include_closed=True, limit=500)
        workers = self.store.list_workers(super_id)
        workers_by_id = {w["worker_id"]: w for w in workers}
        workers_by_ticket: dict[str, list[dict]] = {}
        for w in workers:
            ticket_id = str(w.get("ticket_id") or "")
            if ticket_id:
                workers_by_ticket.setdefault(ticket_id, []).append(w)
        last_event_at = self.store.last_event_at(super_id, exclude_types=("stall_alert",))
        emitted: list[int] = []
        for ticket in tickets:
            if str(ticket.get("status") or "") in _TICKET_CLOSED_STATUSES:
                continue
            ticket_id = str(ticket.get("ticket_id") or "")
            related = list(workers_by_ticket.get(ticket_id, []))
            active_wid = str(ticket.get("active_worker_id") or "")
            if active_wid and active_wid in workers_by_id and all(
                    w["worker_id"] != active_wid for w in related):
                related.append(workers_by_id[active_wid])
            if any(self._service_turn_active(w["worker_id"]) for w in related):
                continue
            if not self._ticket_is_stall_active(ticket, related):
                continue
            worker = self._pick_stall_worker(ticket, related)
            seq = self._emit_stall_alert_if_due(
                super_id, f"ticket:{ticket_id}", ticket_id=ticket_id, worker=worker,
                ticket=ticket, related=related, last_event_at=last_event_at,
                now=now, threshold=threshold, interval=interval, active_keys=active_keys)
            if seq is not None:
                emitted.append(seq)
        return emitted

    def _service_turn_active(self, worker_id: str) -> bool:
        with self._lock:
            turn = self._turns.get(worker_id)
        return turn is not None and not bool(getattr(turn, "cancelled", False))

    @staticmethod
    def _ticket_is_stall_active(ticket: dict, related: list[dict]) -> bool:
        status = str(ticket.get("status") or "")
        if status in _TICKET_CLOSED_STATUSES or status == "waiting_human":
            return False
        if str(ticket.get("waiting_on") or "").strip().lower() == "human":
            return False
        if status in ("working", "ready"):
            return True
        return any(str(w.get("status") or "") in _STALL_ACTIVE_WORKER_STATUSES
                   for w in related)

    @staticmethod
    def _pick_stall_worker(ticket: dict, related: list[dict]) -> dict | None:
        if not related:
            return None
        active_wid = str(ticket.get("active_worker_id") or "")
        for w in related:
            if active_wid and w.get("worker_id") == active_wid:
                return w
        for w in reversed(related):
            if str(w.get("status") or "") in _STALL_ACTIVE_WORKER_STATUSES:
                return w
        return related[-1]

    def _emit_stall_alert_if_due(self, super_id: str, target_key: str, *,
                                 ticket_id: str, worker: dict | None, ticket: dict | None,
                                 related: list[dict], last_event_at: str | None,
                                 now: float, threshold: float, interval: float,
                                 active_keys: set[tuple[str, str]]) -> int | None:
        key = (super_id, target_key)
        active_keys.add(key)
        activity_values = [last_event_at]
        if ticket:
            activity_values.extend([ticket.get("updated_at"), ticket.get("created_at")])
        for w in ([worker] if worker else []) + related:
            if not w:
                continue
            activity_values.extend([w.get("updated_at"), w.get("turn_started_at"),
                                    w.get("created_at")])
        last_ts, last_iso = 0.0, ""
        for value in activity_values:
            ts = _parse_iso(str(value or ""))
            if ts > last_ts:
                last_ts, last_iso = ts, str(value)
        if last_ts <= 0:
            last_ts, last_iso = now, _iso_ts(now)
        inactive_sec = max(0.0, now - last_ts)
        state = self._stall_alerts.get(key)
        if state and state.get("last_activity_at") != last_iso:
            self._stall_alerts.pop(key, None)
            state = None
        if state is None:
            if inactive_sec < threshold:
                return None
        elif interval > 0 and now - float(state.get("alerted_at") or 0.0) < interval:
            return None
        worker_id = str((worker or {}).get("worker_id") or "")
        worker_status = str((worker or {}).get("status") or "")
        summary = (f"stall: ticket {ticket_id or '-'} worker {worker_id or '-'} "
                   f"status={worker_status or '-'} inactive={int(inactive_sec)}s")
        payload = {
            "ticket_id": ticket_id,
            "worker_id": worker_id,
            "worker_status": worker_status,
            "last_activity_at": last_iso,
            "inactive_sec": round(inactive_sec, 1),
            "hint": _STALL_ALERT_HINT,
        }
        seq = self.store.add_event(super_id, worker_id or None, "stall_alert",
                                   summary, payload)
        self._stall_alerts[key] = {
            "last_activity_at": last_iso,
            "alerted_at": now,
            "seq": seq,
            "ticket_id": ticket_id,
            "worker_id": worker_id,
        }
        logger.warning("stall alert for superagent %s: %s", super_id, summary)
        return seq

    def _build_digest(self, sup: dict, events: list[dict]) -> str:
        lines = ["[Superagent event digest]"]
        for ev in events:
            payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
            summary = str(ev.get("summary", ""))
            urgent = bool(payload.get("urgent")) or summary.startswith("【紧急】")
            parts = [f"event#{ev['seq']}", f"type={ev['type']}"]
            ticket_id = str(payload.get("ticket_id") or "").strip()
            if not ticket_id and isinstance(payload.get("ticket_ids"), list):
                ticket_id = str(next((x for x in payload["ticket_ids"] if x), "") or "")
            if ticket_id:
                parts.append(f"ticket={ticket_id}")
            worker_id = str(payload.get("worker_id") or ev.get("worker_id") or "").strip()
            if worker_id:
                parts.append(f"worker={worker_id}")
            thread_id = str(payload.get("thread_id") or "").strip()
            if not thread_id and isinstance(payload.get("thread_ids"), list):
                thread_id = str(next((x for x in payload["thread_ids"] if x), "") or "")
            if thread_id:
                parts.append(f"thread={thread_id}")
            line = "- " + " ".join(parts)
            if urgent:
                line += " [紧急]"
            lines.append(line)
        return "\n".join(lines)

    def _wake_super_main(self, super_id: str, conversation_id: str,
                         digest: str, seqs: list[int]) -> None:
        turn = AcpTurn()
        with self._lock:
            self._wake_turns[super_id] = turn
        try:
            sup = self.store.get_super(super_id) or {}
            prompt = digest
            inject_rules = not bool(sup.get("prompt_injected_at"))
            if inject_rules:
                router_skill = str(getattr(self.cfg, "router_skill", "superagent-router")
                                   or "superagent-router")
                agent_name = str(getattr(self.cfg, "superagent_agent", "superagent")
                                 or "superagent")
                rules = load_superagent_rules(sup.get("cwd") or self.default_cwd,
                                              agent_name, router_skill, super_id=super_id)
                prompt = rules + "\n\n" + digest
            res = run_turn(
                prompt=prompt,
                conversation_id=conversation_id,
                cwd=sup.get("cwd") or self.default_cwd,
                acp_cli=sup.get("acp_cli") or self.cfg.acp_cli,
                **self.mail.managed_launch(sup.get("acp_cli") or self.cfg.acp_cli,
                                           sup.get("cwd") or self.default_cwd),
                mcp_servers=self.mail.peer_tools(super_id), router=True,
                turn=turn,
                timeout=self._turn_timeout(),
            )
            if res.get("cancelled") or res.get("is_error"):
                raise RuntimeError(str(res.get("error") or res.get("stop_reason") or "wake turn failed"))
            update = {"last_wake_at": _now()}
            if inject_rules:
                update["prompt_injected_at"] = _now()
            self.store.update_super(super_id, **update)
            with self._lock:
                self._last_wake_error.pop(super_id, None)
            logger.info("woke superagent %s with %d event(s)", super_id, len(seqs))
        except Exception as e:
            logger.warning("wake superagent %s failed: %s", super_id, e)
            with self._lock:
                self._last_wake_error[super_id] = str(e)
            try:
                self.store.release_events(seqs)
            except Exception:
                pass
        finally:
            with self._lock:
                self._waking.discard(super_id)
                self._wake_threads.pop(super_id, None)
                if self._wake_turns.get(super_id) is turn:
                    self._wake_turns.pop(super_id, None)
