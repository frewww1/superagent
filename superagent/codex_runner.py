"""本地 Codex CLI 执行及回投。与 ACP 的会话身份和事件队列隔离。"""
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid

from .config import Config
from .store import Store


def thread_id(value: str) -> str:
    try:
        ident = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        raise ValueError("expected a Codex thread UUID") from None
    if not ident.int or str(ident) != value.lower():
        raise ValueError("expected a nonzero canonical Codex thread UUID")
    return str(ident)


def caller(cfg: Config, explicit: str = "") -> str:
    if not (cfg.codex_thread_id or explicit):
        raise ValueError("missing CODEX_THREAD_ID or --parent-thread")
    parent = thread_id(cfg.codex_thread_id or explicit)
    if explicit and thread_id(explicit) != parent:
        raise ValueError("--parent-thread conflicts with CODEX_THREAD_ID")
    return parent


class CodexCoordinator:
    """协调一次本机 CLI 运行，父线程取自发起端，绝不从模型输出推断。"""

    def __init__(self, store: Store, cfg: Config):
        self.store = store
        self.cfg = cfg
        self.base = Path(store.db_path).resolve().parent / "codex-runs"

    def _command(self) -> list[str]:
        # 同 ACP 配置兼容 JSON argv，便于使用 node + codex.js，始终不用 shell。
        raw = self.cfg.codex_cli
        argv = json.loads(raw) if raw.startswith("[") else [raw]
        if not isinstance(argv, list) or not argv or not all(isinstance(s, str) and s for s in argv):
            raise ValueError("expected Codex path or a nonempty JSON command array")
        path = shutil.which(argv[0])
        if not path:
            raise ValueError("Codex executable not found, configure SUPERAGENT_CODEX_CLI")
        return [str(Path(path).absolute()), *argv[1:]]

    def status(self, parent: str, run_id: str) -> dict:
        row = self.store.codex_run(run_id, parent)
        folder = self.base / row["run_id"]
        return dict(row, result_path=str(folder / "result.md"), log_path=str(folder / "worker.log"),
                    monitor_log_path=str(folder / "monitor.log"))

    def launch(self, task: str, cwd: str, model: str, resume: str = "",
               parent_thread: str = "", background: bool = False) -> dict:
        parent = caller(self.cfg, parent_thread)
        child = thread_id(resume) if resume else None
        if child == parent:
            raise ValueError("cannot resume the calling thread as a worker")
        if not task.strip() or not model.strip() or model.startswith("-"):
            raise ValueError("task and model are required")
        work = Path(cwd or self.cfg.cwd).resolve()
        if not work.is_dir():
            raise ValueError("worker cwd must be an existing directory")
        command = self._command()
        run_id = str(uuid.uuid4())
        try:
            self.store.register_codex_run(run_id, parent, child, str(work), model)
        except sqlite3.IntegrityError as exc:
            raise ValueError("worker already running") from exc
        try:
            (self.base / run_id).mkdir(mode=0o700, parents=True)
            if background:
                self._detach(parent, run_id, task, command)
                return self.status(parent, run_id)
        except OSError as exc:
            self.store.finish_codex_run(run_id, None, f"cannot launch monitor: {exc}")
            return self.deliver(parent, run_id)
        return self.execute(parent, run_id, task, command)

    def _detach(self, parent: str, run_id: str, task: str, command: list[str]) -> None:
        """仅将任务放入 stdin，命令行、队列、状态库均不含任务正文。"""
        spec = dict(data_dir=str(self.base.parent), codex_cli=json.dumps(command), codex_thread_id=parent,
                    max_delivery_attempts=self.cfg.max_delivery_attempts)
        payload = json.dumps(dict(config=spec, run_id=run_id, task=task)).encode()
        opts = (dict(creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP)
                if os.name == "nt" else dict(start_new_session=True))
        with (self.base / run_id / "monitor.log").open("ab") as log:
            monitor = subprocess.Popen(
                [sys.executable, "-m", "superagent.codex_runner"], cwd=Path(__file__).resolve().parents[1],
                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=log, **opts)
        with monitor.stdin:
            monitor.stdin.write(payload)
        # 只等监控进程打开工作日志，不等待模型首包或运行结束。
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if (self.base / run_id / "worker.log").exists():
                return
            if monitor.poll() is not None:
                if monitor.returncode:
                    raise OSError("Codex monitor did not start")
                return
            time.sleep(.05)

    def execute(self, parent: str, run_id: str, task: str, command: list[str]) -> dict:
        row = self.status(parent, run_id)
        if row["status"] != "starting":
            raise ValueError("run has already started")
        args = [*command, "exec", "-s", "workspace-write", "-C", row["cwd"]]
        expected = row["child_thread"]
        if expected:
            args.append("resume")
        else:
            args.append("--no-subagents")
        args.extend(["-m", row["model"], "--json", "-o", row["result_path"]])
        if expected:
            args.append(expected)
        args.append("-")
        code = None
        error = ""
        try:
            with open(row["log_path"], "ab") as log:
                with subprocess.Popen(args, cwd=row["cwd"], stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=log) as worker:
                    try:
                        with worker.stdin:
                            worker.stdin.write(task.encode("utf-8"))
                        error = self._consume(worker.stdout, run_id)
                    except BaseException:
                        if worker.poll() is None:
                            worker.terminate()
                        raise
                    code = worker.wait()
            if code != 0:
                error = f"codex exec exited {code}" + (f" ({error})" if error else "")
            elif not error:
                result = Path(row["result_path"])
                if not result.is_file() or not result.stat().st_size:
                    error = "Codex completed without a result file"
        except (OSError, ValueError, sqlite3.IntegrityError) as exc:
            error = str(exc)
        except KeyboardInterrupt:
            error = "worker interrupted"
        self.store.finish_codex_run(run_id, code, error)
        return self.deliver(parent, run_id)

    def _consume(self, stream, run_id: str) -> str:
        """流式校验本轮事件，终态重复不重复投递。瞬态 error 后可能正常恢复。"""
        child = None
        started = completed = failed = False
        for line in stream:
            if not line.strip():
                continue
            event = json.loads(line)
            if not isinstance(event, dict):
                raise ValueError("invalid Codex JSONL event")
            kind = event.get("type")
            if kind == "thread.started":
                found = thread_id(event.get("thread_id"))
                if child is None:
                    self.store.bind_codex_thread(run_id, found)
                    child = found
                elif child != found:
                    raise ValueError("Codex worker thread changed during run")
            elif kind == "turn.started":
                if child is None or started:
                    raise ValueError("unexpected turn.started")
                started = True
            elif kind == "turn.completed":
                if not started:
                    raise ValueError("turn.completed without turn.started")
                completed = True
            elif kind == "turn.failed":
                failed = True
        if failed:
            return "turn.failed"
        return "" if completed else "missing turn.completed"

    def _queue(self, row: dict) -> tuple[str, str]:
        """退出 0 仅表示队列接收，恢复警告不可当成投递失败重发。"""
        notice = (f"[Superagent] codex_run={row['run_id']} status={row['status']} "
                  f"worker_thread={row['child_thread'] or '-'}")
        try:
            args = [*self._command(), "queue", "--thread", thread_id(row["parent_thread"]),
                    "--message", notice, "--resume"]
            result = subprocess.run(args, capture_output=True, timeout=30, stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return "unknown", "queue timed out, check parent before resending"
        except (OSError, ValueError) as exc:
            return "failed", str(exc)
        diagnostic = result.stderr.decode("utf-8", errors="replace").strip()[-1000:]
        if result.returncode < 0:
            return "unknown", diagnostic or "queue interrupted, check parent before resending"
        if result.returncode:
            return "failed", diagnostic or f"codex queue exited {result.returncode}"
        return "queued", diagnostic

    def deliver(self, parent: str, run_id: str) -> dict:
        row = self.status(parent, run_id)
        if row["delivery"] not in ("pending", "failed"):
            return row
        attempts = max(1, self.cfg.max_delivery_attempts)
        for attempt in range(attempts):
            if not self.store.claim_codex_notice(run_id, parent):
                break
            state, diagnostic = self._queue(row)
            self.store.end_codex_notice(run_id, state, diagnostic)
            if state != "failed" or attempt + 1 == attempts:
                break
            time.sleep(2 ** min(attempt, 4))
        return self.status(parent, run_id)


def _monitor() -> None:
    payload = json.load(sys.stdin.buffer)
    cfg = Config.from_env(**payload["config"])
    store = Store(str(Path(cfg.data_dir) / "superagent.db"))
    try:
        coordinator = CodexCoordinator(store, cfg)
        coordinator.execute(cfg.codex_thread_id, payload["run_id"], payload["task"], coordinator._command())
    finally:
        store.close()


if __name__ == "__main__":
    _monitor()
