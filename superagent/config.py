"""配置读取（环境变量 + 显式参数覆盖）。"""
import os
from dataclasses import dataclass, field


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
    acp_cli: str = "buddycn"
    cwd: str = ""
    auto_wake: bool = True
    wake_debounce_sec: float = 1.0
    approval_policy: str = "auto"
    approval_timeout_sec: float = 1800.0
    turn_timeout_sec: float = 7200.0
    max_delivery_attempts: int = 5
    poll_interval_sec: float = 0.15
    transcript_home: str = ""
    recovery_enabled: bool = True
    recovery_poll_interval_sec: float = 2.0
    recovery_timeout_sec: float = 0.0
    recovery_pending_stale_sec: float = 120.0

    @classmethod
    def from_env(cls, **overrides) -> "Config":
        cwd = os.environ.get("SUPERAGENT_CWD") or os.getcwd()
        data_dir = os.environ.get("SUPERAGENT_DATA_DIR") or os.path.join(cwd, "superagent_data")
        cfg = cls(
            data_dir=os.path.abspath(data_dir),
            host=os.environ.get("SUPERAGENT_HOST", "127.0.0.1"),
            port=_env_int("SUPERAGENT_PORT", 8765),
            acp_cli=os.environ.get("SUPERAGENT_ACP_CLI", "buddycn"),
            cwd=os.path.abspath(cwd),
            auto_wake=_env_bool("SUPERAGENT_AUTO_WAKE", True),
            wake_debounce_sec=_env_float("SUPERAGENT_WAKE_DEBOUNCE_SEC", 1.0),
            approval_policy=os.environ.get("SUPERAGENT_APPROVAL_POLICY", "auto").strip().lower() or "auto",
            approval_timeout_sec=_env_float("SUPERAGENT_APPROVAL_TIMEOUT_SEC", 1800.0),
            turn_timeout_sec=_env_float("SUPERAGENT_TURN_TIMEOUT_SEC", 7200.0),
            max_delivery_attempts=_env_int("SUPERAGENT_MAX_DELIVERY_ATTEMPTS", 5),
            poll_interval_sec=_env_float("SUPERAGENT_POLL_INTERVAL_SEC", 0.15),
            transcript_home=os.environ.get("SUPERAGENT_TRANSCRIPT_HOME", ""),
            recovery_enabled=_env_bool("SUPERAGENT_RECOVERY", True),
            recovery_poll_interval_sec=_env_float("SUPERAGENT_RECOVERY_POLL_INTERVAL_SEC", 2.0),
            recovery_timeout_sec=_env_float("SUPERAGENT_RECOVERY_TIMEOUT_SEC", 0.0),
            recovery_pending_stale_sec=_env_float(
                "SUPERAGENT_RECOVERY_PENDING_STALE_SEC", 120.0),
        )
        for key, value in overrides.items():
            if value is not None and hasattr(cfg, key):
                setattr(cfg, key, value)
        return cfg
