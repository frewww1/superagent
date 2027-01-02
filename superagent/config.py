"""配置读取（环境变量 + 显式参数覆盖）。"""
import os
from dataclasses import dataclass
from pathlib import Path


def _codex_cli() -> str:
    """优先显式指定的程序，再查 Windows 桌面版，最后才使用 PATH。"""
    configured = os.environ.get("SUPERAGENT_CODEX_CLI", "").strip()
    if configured:
        return configured
    local = os.environ.get("LOCALAPPDATA")
    if os.name == "nt" and local:
        desktop = Path(local) / "OpenAI" / "Codex" / "bin"
        try:
            installs = [p for p in desktop.glob("*/codex.exe") if p.is_file()]
            if installs:
                return str(max(installs, key=lambda p: p.stat().st_mtime_ns))
        except OSError:
            pass
    return "codex"


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@dataclass
class Config:
    data_dir: str = ""
    host: str = "127.0.0.1"
    port: int = 8765
    acp_cli: str = "codebuddy"
    router_agent: str = ""
    worker_agent: str = ""
    relay_default_target: str = "new:codebuddy"
    mcp_mode: str = "relay"
    team_file: str = ""
    runtime_file: str = ""
    codex_bin: str = "codex"
    codex_transport: str = "app-server"
    codex_recheck_sec: float = 60.0
    codex_history_pages: int = 16
    relay_detached: bool = True
    queue_timeout_sec: float = 20.0
    delegation_depth: int = 8
    cwd: str = ""
    auto_wake: bool = True
    wake_debounce_sec: float = 1.0
    stall_watchdog_sec: float = 600.0
    stall_alert_interval_sec: float = 1800.0
    approval_policy: str = "auto"
    approval_timeout_sec: float = 0.0
    turn_timeout_sec: float = 0.0
    max_delivery_attempts: int = 5
    poll_interval_sec: float = 0.15
    transcript_home: str = ""
    recovery_enabled: bool = True
    recovery_poll_interval_sec: float = 2.0
    recovery_timeout_sec: float = 0.0
    recovery_pending_stale_sec: float = 120.0
    dispatcher_enabled: bool = True
    dispatcher_poll_interval_sec: float = 2.0
    dispatcher_max_concurrency: int = 0
    worker_spawn_retries: int = 1
    worker_spawn_retry_backoff_sec: float = 1.5
    review_workflow: str = "sgr-review"
    changes_dir: str = ""
    router_skill: str = "superagent-router"
    superagent_agent: str = "superagent"
    topic_agent_enabled: bool = True
    topic_agent_acp_cli: str = ""
    topic_agent_max_batch: int = 30
    topic_candidate_limit_per_chat: int = 20
    topic_candidate_limit: int = 100
    topic_candidate_max_age_sec: float = 86400.0
    topic_max_pending: int = 500
    topic_cleanup_interval_sec: float = 3600.0
    topic_resolved_retention_sec: float = 86400.0
    topic_backfill_enabled: bool = True
    topic_backfill_window_sec: float = 7200.0
    topic_backfill_gap_sec: float = 1800.0
    topic_backfill_max_messages: int = 30
    topic_backfill_keep_per_chat: int = 200
    topic_backfill_retention_sec: float = 86400.0
    topic_backfill_max_total: int = 10000
    outbound_enabled: bool = True
    outbound_poll_interval_sec: float = 2.0
    feishu_send_cli: str = "larkcli-plus"
    feishu_owner_open_id: str = ""
    feishu_owner_chat_id: str = ""
    feishu_dispatch_chat_id: str = ""
    feishu_confirm_port: int = 8766
    feishu_mobile: bool = False
    outbound_max_attempts: int = 5
    outbound_echo_ttl_sec: float = 600.0
    feishu_adapter_enabled: bool = True
    workhub_cards_enabled: bool = True
    feishu_adapter_poll_interval_sec: float = 60.0
    adapter_aggregate_window_sec: float = 120.0
    urgent_senders: str = ""
    urgent_chat_patterns: str = ""
    urgent_text_patterns: str = "P0-,【紧急】,【P0】,紧急求助,线上故障"
    feishu_adapter_initial_lookback_sec: float = 600.0
    feishu_adapter_overlap_sec: float = 2.0
    feishu_adapter_dm_session_idle_sec: float = 1800.0
    feishu_topic_batch_size: int = 20
    feishu_topic_batch_max_wait_sec: float = 120.0
    feishu_adapter_chat_refresh_sec: float = 600.0
    feishu_adapter_cli: str = "larkbridge"
    feishu_adapter_super_id: str = ""
    feishu_adapter_ignore_self: bool = True
    feishu_adapter_ignore_names: str = "workhub"
    feishu_adapter_max_chats: int = 0
    meegle_adapter_enabled: bool = True
    meegle_adapter_poll_interval_sec: float = 300.0
    meegle_adapter_cli: str = "meegle"
    meegle_adapter_super_id: str = ""
    meegle_adapter_action: str = "todo"
    meegle_adapter_todo_scope: str = "all"
    meegle_adapter_max_pages: int = 10
    meegle_adapter_notify_existing: bool = False

    codex_cli: str = "codex"
    codex_thread_id: str = ""

    @classmethod
    def from_env(cls, **overrides) -> "Config":
        cwd = os.environ.get("SUPERAGENT_CWD") or os.getcwd()
        data_dir = os.environ.get("SUPERAGENT_DATA_DIR") or os.path.join(cwd, "superagent_data")
        cfg = cls(
            data_dir=os.path.abspath(data_dir),
            host=os.environ.get("SUPERAGENT_HOST", "127.0.0.1"),
            port=_env_int("SUPERAGENT_PORT", 8765),
            acp_cli=os.environ.get("SUPERAGENT_ACP_CLI", "").strip() or "codebuddy",
            router_agent=os.environ.get("SUPERAGENT_ROUTER_AGENT", "").strip(),
            worker_agent=os.environ.get("SUPERAGENT_WORKER_AGENT", "").strip(),
            relay_default_target=os.environ.get("SUPERAGENT_RELAY_DEFAULT_TARGET", "").strip() or "new:codebuddy",
            mcp_mode=os.environ.get("SUPERAGENT_MCP_MODE", "relay").strip(),
            team_file=os.environ.get("SUPERAGENT_TEAM_FILE", "").strip(),
            runtime_file=os.environ.get("SUPERAGENT_RUNTIME_FILE", ""),
            codex_bin=os.environ.get("SUPERAGENT_CODEX_BIN", "codex"),
            codex_transport=os.environ.get("SUPERAGENT_CODEX_TRANSPORT", "app-server"),
            codex_recheck_sec=max(1.0, _env_float("SUPERAGENT_CODEX_RECHECK_SEC", cls.codex_recheck_sec)),
            codex_history_pages=max(1, _env_int("SUPERAGENT_CODEX_HISTORY_PAGES", cls.codex_history_pages)),
            relay_detached=_env_bool("SUPERAGENT_RELAY_DETACHED", True),
            queue_timeout_sec=_env_float("SUPERAGENT_QUEUE_TIMEOUT_SEC", 20.0),
            delegation_depth=_env_int("SUPERAGENT_DELEGATION_DEPTH", 8),
            codex_cli=_codex_cli(),
            codex_thread_id=os.environ.get("CODEX_THREAD_ID", "").strip(),
            cwd=os.path.abspath(cwd),
            auto_wake=_env_bool("SUPERAGENT_AUTO_WAKE", True),
            wake_debounce_sec=_env_float("SUPERAGENT_WAKE_DEBOUNCE_SEC", 1.0),
            stall_watchdog_sec=_env_float("SUPERAGENT_STALL_WATCHDOG_SEC", 600.0),
            stall_alert_interval_sec=_env_float(
                "SUPERAGENT_STALL_ALERT_INTERVAL_SEC", 1800.0),
            approval_policy=os.environ.get("SUPERAGENT_APPROVAL_POLICY", "auto").strip().lower() or "auto",
            approval_timeout_sec=_env_float("SUPERAGENT_APPROVAL_TIMEOUT_SEC", 0.0),
            turn_timeout_sec=_env_float("SUPERAGENT_TURN_TIMEOUT_SEC", 0.0),
            max_delivery_attempts=_env_int("SUPERAGENT_MAX_DELIVERY_ATTEMPTS", 5),
            poll_interval_sec=_env_float("SUPERAGENT_POLL_INTERVAL_SEC", 0.15),
            transcript_home=os.environ.get("SUPERAGENT_TRANSCRIPT_HOME", ""),
            recovery_enabled=_env_bool("SUPERAGENT_RECOVERY", True),
            recovery_poll_interval_sec=_env_float("SUPERAGENT_RECOVERY_POLL_INTERVAL_SEC", 2.0),
            recovery_timeout_sec=_env_float("SUPERAGENT_RECOVERY_TIMEOUT_SEC", 0.0),
            recovery_pending_stale_sec=_env_float(
                "SUPERAGENT_RECOVERY_PENDING_STALE_SEC", 120.0),
            dispatcher_enabled=_env_bool("SUPERAGENT_DISPATCHER", True),
            dispatcher_poll_interval_sec=_env_float(
                "SUPERAGENT_DISPATCHER_POLL_INTERVAL_SEC", 2.0),
            dispatcher_max_concurrency=_env_int(
                "SUPERAGENT_DISPATCHER_MAX_CONCURRENCY", 0),
            worker_spawn_retries=_env_int("SUPERAGENT_WORKER_SPAWN_RETRIES", 1),
            worker_spawn_retry_backoff_sec=_env_float(
                "SUPERAGENT_WORKER_SPAWN_RETRY_BACKOFF_SEC", 1.5),
            review_workflow=os.environ.get(
                "SUPERAGENT_REVIEW_WORKFLOW", "sgr-review").strip() or "sgr-review",
            changes_dir=os.environ.get("SUPERAGENT_OPENSPEC_CHANGES_DIR", "").strip(),
            router_skill=os.environ.get(
                "SUPERAGENT_ROUTER_SKILL", "superagent-router").strip() or "superagent-router",
            superagent_agent=os.environ.get(
                "SUPERAGENT_AGENT", "superagent").strip() or "superagent",
            topic_agent_enabled=_env_bool("SUPERAGENT_TOPIC_AGENT", True),
            topic_agent_acp_cli=os.environ.get(
                "SUPERAGENT_TOPIC_AGENT_ACP_CLI", "").strip(),
            topic_agent_max_batch=_env_int("SUPERAGENT_TOPIC_AGENT_MAX_BATCH", 30),
            topic_candidate_limit_per_chat=_env_int(
                "SUPERAGENT_TOPIC_CANDIDATE_PER_CHAT", 20),
            topic_candidate_limit=_env_int(
                "SUPERAGENT_TOPIC_CANDIDATE_LIMIT", 100),
            topic_candidate_max_age_sec=_env_float(
                "SUPERAGENT_TOPIC_CANDIDATE_MAX_AGE_SEC", 86400.0),
            topic_max_pending=_env_int("SUPERAGENT_TOPIC_MAX_PENDING", 500),
            topic_cleanup_interval_sec=_env_float(
                "SUPERAGENT_TOPIC_CLEANUP_INTERVAL_SEC", 3600.0),
            topic_resolved_retention_sec=_env_float(
                "SUPERAGENT_TOPIC_RESOLVED_RETENTION_SEC", 86400.0),
            topic_backfill_enabled=_env_bool("SUPERAGENT_TOPIC_BACKFILL", True),
            topic_backfill_window_sec=_env_float(
                "SUPERAGENT_TOPIC_BACKFILL_WINDOW_SEC", 7200.0),
            topic_backfill_gap_sec=_env_float(
                "SUPERAGENT_TOPIC_BACKFILL_GAP_SEC", 1800.0),
            topic_backfill_max_messages=_env_int(
                "SUPERAGENT_TOPIC_BACKFILL_MAX_MESSAGES", 30),
            topic_backfill_keep_per_chat=_env_int(
                "SUPERAGENT_TOPIC_BACKFILL_KEEP_PER_CHAT", 200),
            topic_backfill_retention_sec=_env_float(
                "SUPERAGENT_TOPIC_BACKFILL_RETENTION_SEC", 86400.0),
            topic_backfill_max_total=_env_int(
                "SUPERAGENT_TOPIC_BACKFILL_MAX_TOTAL", 10000),
            outbound_enabled=_env_bool("SUPERAGENT_OUTBOUND", True),
            outbound_poll_interval_sec=_env_float(
                "SUPERAGENT_OUTBOUND_POLL_INTERVAL_SEC", 2.0),
            feishu_send_cli=os.environ.get(
                "SUPERAGENT_FEISHU_SEND_CLI", "larkcli-plus").strip() or "larkcli-plus",
            feishu_owner_open_id=os.environ.get(
                "SUPERAGENT_OWNER_FEISHU_OPEN_ID", "").strip(),
            feishu_owner_chat_id=os.environ.get(
                "SUPERAGENT_OWNER_FEISHU_CHAT_ID", "").strip(),
            feishu_confirm_port=_env_int("SUPERAGENT_FEISHU_CONFIRM_PORT", cls.feishu_confirm_port),
            outbound_max_attempts=_env_int("SUPERAGENT_OUTBOUND_MAX_ATTEMPTS", 5),
            outbound_echo_ttl_sec=_env_float(
                "SUPERAGENT_OUTBOUND_ECHO_TTL_SEC", 600.0),
            feishu_adapter_enabled=_env_bool("SUPERAGENT_FEISHU_ADAPTER", True),
            workhub_cards_enabled=_env_bool("SUPERAGENT_WORKHUB_CARDS", cls.workhub_cards_enabled),
            feishu_adapter_poll_interval_sec=_env_float(
                "SUPERAGENT_FEISHU_POLL_INTERVAL_SEC", cls.feishu_adapter_poll_interval_sec),
            adapter_aggregate_window_sec=_env_float(
                "SUPERAGENT_ADAPTER_AGGREGATE_WINDOW_SEC", cls.adapter_aggregate_window_sec),
            urgent_senders=os.environ.get(
                "SUPERAGENT_ADAPTER_URGENT_SENDERS", ""),
            urgent_chat_patterns=os.environ.get(
                "SUPERAGENT_ADAPTER_URGENT_CHATS", ""),
            urgent_text_patterns=os.environ.get(
                "SUPERAGENT_ADAPTER_URGENT_KEYWORDS",
                "P0-,【紧急】,【P0】,紧急求助,线上故障"),
            feishu_adapter_initial_lookback_sec=_env_float(
                "SUPERAGENT_FEISHU_INITIAL_LOOKBACK_SEC", 600.0),
            feishu_adapter_overlap_sec=_env_float(
                "SUPERAGENT_FEISHU_OVERLAP_SEC", 2.0),
            feishu_adapter_dm_session_idle_sec=_env_float(
                "SUPERAGENT_FEISHU_DM_SESSION_IDLE_SEC", 1800.0),
            feishu_topic_batch_size=_env_int(
                "SUPERAGENT_FEISHU_TOPIC_BATCH_SIZE", 20),
            feishu_topic_batch_max_wait_sec=_env_float(
                "SUPERAGENT_FEISHU_TOPIC_BATCH_MAX_WAIT_SEC", cls.feishu_topic_batch_max_wait_sec),
            feishu_adapter_chat_refresh_sec=_env_float(
                "SUPERAGENT_FEISHU_CHAT_REFRESH_SEC", 600.0),
            feishu_adapter_cli=os.environ.get("SUPERAGENT_FEISHU_CLI", "larkbridge"),
            feishu_adapter_super_id=os.environ.get("SUPERAGENT_FEISHU_SUPER_ID", "").strip(),
            feishu_adapter_ignore_self=_env_bool("SUPERAGENT_FEISHU_IGNORE_SELF", True),
            feishu_adapter_ignore_names=os.environ.get(
                "SUPERAGENT_FEISHU_IGNORE_NAMES", "workhub"),
            feishu_adapter_max_chats=_env_int("SUPERAGENT_FEISHU_MAX_CHATS", 0),
            meegle_adapter_enabled=_env_bool("SUPERAGENT_MEEGLE_ADAPTER", True),
            meegle_adapter_poll_interval_sec=_env_float(
                "SUPERAGENT_MEEGLE_POLL_INTERVAL_SEC", 300.0),
            meegle_adapter_cli=os.environ.get("SUPERAGENT_MEEGLE_CLI", "meegle"),
            meegle_adapter_super_id=os.environ.get("SUPERAGENT_MEEGLE_SUPER_ID", "").strip(),
            meegle_adapter_action=os.environ.get("SUPERAGENT_MEEGLE_ACTION", "todo").strip() or "todo",
            meegle_adapter_todo_scope=os.environ.get(
                "SUPERAGENT_MEEGLE_TODO_SCOPE", "all").strip() or "all",
            meegle_adapter_max_pages=_env_int("SUPERAGENT_MEEGLE_MAX_PAGES", 10),
            meegle_adapter_notify_existing=_env_bool(
                "SUPERAGENT_MEEGLE_NOTIFY_EXISTING", False),
        )
        for key, value in overrides.items():
            if value is not None and hasattr(cfg, key):
                setattr(cfg, key, value)
        if "feishu_dispatch_chat_id" not in overrides:
            # 由服务数据目录持久化，避免各 MCP 宿主自动启动时丢失目标群。
            chat = os.environ.get("SUPERAGENT_FEISHU_DISPATCH_CHAT_ID")
            if chat is None:
                path = Path(cfg.data_dir) / "dispatch_chat_id"
                chat = path.read_text(encoding="utf-8-sig") if path.is_file() else ""
            cfg.feishu_dispatch_chat_id = chat.strip()
        if "feishu_mobile" not in overrides:
            path = Path(cfg.data_dir) / "dispatch_mobile"
            enabled = bool(cfg.feishu_dispatch_chat_id and path.is_file()
                           and path.read_text(encoding="utf-8-sig").strip() == cfg.feishu_dispatch_chat_id)
            cfg.feishu_mobile = _env_bool("SUPERAGENT_FEISHU_MOBILE", enabled)
        return cfg

    def mobile_dispatch(self):
        return self.feishu_mobile or (Path(self.data_dir) / "dispatch_bot.json").is_file()
