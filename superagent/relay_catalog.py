"""本机受信任的运行时与具名 Agent。发现阶段不启动进程、不探测网络。"""
import json
import os
from pathlib import Path
import re
import shutil
from urllib.parse import urlsplit
import uuid


def text(value, field, limit=256):
    if not isinstance(value, str) or not value.strip() or len(value) > limit or "\0" in value:
        raise ValueError(f"invalid {field}")
    return value.strip()


def safe_id(value, field):
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.:-]{0,199}", text(value, field)):
        raise ValueError(f"invalid {field}")
    return value.strip()


def workspace(cwd):
    cwd = text(cwd, "cwd", 4096)
    if not os.path.isabs(cwd) or not os.path.isdir(cwd):
        raise ValueError("cwd must be an existing absolute directory")
    return os.path.normcase(os.path.realpath(cwd))


def session(runtime, sid):
    if not isinstance(sid, str):
        raise ValueError("invalid session_id")
    if runtime == "codex":
        try:
            return str(uuid.UUID(sid))
        except ValueError as exc:
            raise ValueError("Codex requires the original thread UUID") from exc
    return safe_id(sid, "session_id") if sid else ""


def _label(value):
    if safe_id(value, "runtime or agent key") != value or ":" in value:
        raise ValueError("invalid runtime or agent key")
    return value


def _transport(key, spec):
    if key == "codex":
        argv = spec.get("argv")
        if (not isinstance(argv, list) or len(argv) != 1 or not isinstance(argv[0], str)
                or not os.path.isabs(argv[0]) or spec.get("env") or "transport" in spec):
            raise ValueError("codex accepts only an absolute executable path")
        return "codex"
    kind = spec.get("transport", "acp")
    if kind == "http":
        url = urlsplit(text(spec.get("url"), "url", 4096))
        if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
                or url.fragment or url.port == 0 or "argv" in spec or "env" in spec):
            raise ValueError("invalid HTTP runtime")
        if "token_env" in spec:
            text(spec["token_env"], "token_env")
    elif kind not in ("cli", "stdio", "acp"):
        raise ValueError(f"unknown transport for {key}")
    return kind


def load_catalog(cfg, default_cwd):
    path = Path(cfg.runtime_file or os.path.join(cfg.data_dir, "agent_runtimes.json"))
    data = json.loads(path.read_text(encoding="utf-8-sig")) if cfg.runtime_file or path.exists() else {}
    if not isinstance(data, dict):
        raise ValueError("runtime file must contain an object")
    if cfg.codex_bin != "codex":
        if not isinstance(data.setdefault("codex", {}), dict):
            raise ValueError("invalid runtime codex")
        data["codex"]["argv"] = [cfg.codex_bin]
    profiles = {}
    for key, spec in data.items():
        _label(key)
        safe_id(f"new:{key}", "runtime target")
        if not isinstance(spec, dict) or not isinstance(spec.get("agents", {}), dict):
            raise ValueError(f"invalid runtime {key}")
        kind = spec["transport"] = _transport(key, spec)
        if kind != "http":
            argv, env = spec.get("argv"), spec.get("env", {})
            if not isinstance(argv, list) or not argv or not all(isinstance(x, str) and x for x in argv):
                raise ValueError(f"invalid argv for {key}")
            if not isinstance(env, dict) or not all(isinstance(v, str) for v in env.values()):
                raise ValueError(f"invalid env for {key}")
            # 仅解析已配置的可执行文件，避免在任务工作区重新查找同名程序。
            binary = shutil.which(argv[0])
            if binary:
                argv[0] = os.path.abspath(binary)
            spec["available"] = bool(binary)
        else:
            spec["available"] = not spec.get("token_env") or bool(os.environ.get(spec["token_env"]))
        if "description" in spec:
            spec["description"] = text(spec["description"], "description", 1024)
        for alias, profile in spec.get("agents", {}).items():
            target = safe_id(f"agent:{key}:{_label(alias)}", "profile")
            if not isinstance(profile, dict) or set(profile) - {"name", "description", "cwd", "session_id", "agent"}:
                raise ValueError(f"invalid profile {target}")
            if "agent" in profile and kind != "acp":
                raise ValueError("ACP agent selector requires ACP transport")
            sid = profile.get("session_id", "")
            if not isinstance(sid, str):
                raise ValueError("invalid session_id")
            profiles[target] = dict(
                runtime=key, profile=target, name=text(profile.get("name", alias), "name", 128),
                description=text(profile["description"], "description", 1024) if "description" in profile else "",
                cwd=workspace(profile.get("cwd", default_cwd)),
                session_id=session(key, sid) if sid else None,
                agent=text(profile["agent"], "agent") if "agent" in profile else None)
    return data, profiles
