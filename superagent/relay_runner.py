"""One owned peer turn per process. No listener, coordinator loop or adapter threads."""
from contextlib import contextmanager
import errno
import hashlib
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import uuid

from .config import Config

log = logging.getLogger("superagent")


@contextmanager
def execution_lock(data_dir, run_id):
    """A kernel lock survives the coordinator and disappears with the runner, even after a crash."""
    name = uuid.UUID(hex=run_id).hex
    folder = Path(data_dir).resolve() / "relay_locks"
    folder.mkdir(exist_ok=True)
    path = folder / (name + ".lock")
    with path.open("a+b") as f:
        try:
            if os.name == "nt":
                import msvcrt
                f.seek(0)
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
            yield False
            return
        yield True
    # Run IDs are never reused. The owner has already retired the record before releasing.
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass  # Windows may still have a concurrent probe's handle open.


def _signature(mail, ep):
    # A config edit during startup must not silently change the runtime for this attempt.
    identity = [ep, mail.runtimes[ep["runtime"]], mail.profiles.get(ep.get("profile"))]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def launch(mail, ep, run_id):
    cfg = mail.cfg
    settings = {k: getattr(cfg, k) for k in (
        "port", "approval_policy", "approval_timeout_sec", "turn_timeout_sec", "transcript_home",
        "max_delivery_attempts", "wake_debounce_sec", "codex_bin", "codex_transport")}
    settings.update(data_dir=os.path.abspath(cfg.data_dir), cwd=mail.service.default_cwd,
                    runtime_file=os.path.abspath(cfg.runtime_file) if cfg.runtime_file else "")
    payload = json.dumps([settings, run_id, _signature(mail, ep)]).encode()
    kwargs = {}
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    # Keep task content, launch commands and credentials out of the OS command line.
    child = subprocess.Popen(
        [sys.executable, "-m", "superagent.relay_runner"], cwd=Path(__file__).resolve().parents[1],
        stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        close_fds=True, **kwargs)
    with child.stdin:
        child.stdin.write(payload)
    return child


def reconcile(mail):
    """Only an unlocked, still matching run can be recovered. Never infer death from elapsed time."""
    for rid, child in list(mail.runners.items()):
        if child.poll() is not None:
            del mail.runners[rid]
    for run in mail.store.relay_runs():
        rid = run["run_id"]
        if rid in mail.runners:
            continue  # includes local launches before their interpreter has started
        try:
            with execution_lock(mail.cfg.data_dir, rid) as owned:
                if owned:
                    mail.store.retire_relay(rid, mail.cfg.max_delivery_attempts)
        except (OSError, ValueError):
            log.warning("Unable to check Relay execution lock for %s", run["message_id"])


def main():
    from .acp_runner import AcpTurn
    from .service import SuperagentService

    settings, rid, signature = json.load(sys.stdin.buffer)
    cfg = Config(**settings)
    with execution_lock(cfg.data_dir, rid) as owned:
        if not owned:
            return
        # Construct only. start() would run startup recovery and consume unrelated work.
        svc = SuperagentService(cfg)
        try:
            m = svc.store.relay_job(rid)
            if m is None:
                return
            ep = svc.mail.endpoint(m["target_id"])
            if ep["role"] != "peer" or ep["runtime"] == "codex" or _signature(svc.mail, ep) != signature:
                raise ValueError("Relay target changed")
            svc.mail._deliver(ep, m, AcpTurn(), run_id=rid)
        finally:
            try:
                svc.store.retire_relay(rid, cfg.max_delivery_attempts)
            finally:
                svc.store.close()


if __name__ == "__main__":
    main()
