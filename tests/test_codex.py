"""本地 Codex 运行、回投、去重和隔离。"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid

import pytest

from superagent.cli import main
from superagent.codex_runner import CodexCoordinator
from superagent.config import Config
from superagent.store import Store


def ident():
    return str(uuid.uuid4())


def config(tmp_path, parent):
    fake = str(Path(__file__).with_name("fake_codex.py").resolve())
    return Config(cwd=str(tmp_path), data_dir=str(tmp_path), codex_thread_id=parent,
                  codex_cli=json.dumps([sys.executable, "-B", fake, str(tmp_path)]),
                  max_delivery_attempts=1)


@pytest.fixture
def coordinator(tmp_path):
    store = Store(str(tmp_path / "superagent.db"))
    try:
        yield CodexCoordinator(store, config(tmp_path, ident()))
    finally:
        store.close()


def notices(tmp_path, parent):
    return [json.loads(line) for line in
            (tmp_path / (parent + ".jsonl")).read_text(encoding="utf-8").splitlines()]


def test_two_callers_background_and_foreground(coordinator, tmp_path):
    other = CodexCoordinator(coordinator.store, config(tmp_path, ident()))
    a = coordinator.launch("私有任务", "", "gpt-6.3-astra", background=True)
    b = other.launch("independent", "", "gpt-6.3-astra")
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline and a["delivery"] != "queued":
        time.sleep(.05)
        a = coordinator.status(a["parent_thread"], a["run_id"])
    for run, task in ((a, "私有任务"), (b, "independent")):
        assert run["delivery"] == "queued" and run["status"] == "completed"
        assert run["attempts"] == 1 and run["exit_code"] == 0
        assert Path(run["result_path"]).read_text(encoding="utf-8") == "private result " + task
        args = json.loads(Path(run["result_path"]).with_name("argv.json").read_text())
        assert "--no-subagents" in args and "gpt-6.3-astra" in args and task not in args
        msg, = notices(tmp_path, run["parent_thread"])
        assert run["run_id"] in msg and run["child_thread"] in msg
        assert task not in msg and "private" not in msg
    with pytest.raises(ValueError):
        coordinator.deliver(a["parent_thread"], b["run_id"])
    with pytest.raises(ValueError, match="another"):
        coordinator.launch("bad", "", "test", resume=b["child_thread"])


def test_resume_two_runs_and_duplicate_completion(coordinator, tmp_path):
    parent = coordinator.cfg.codex_thread_id
    child = ident()
    a, b = [coordinator.launch(text, "", "gpt-6.3-astra", resume=child)
            for text in ("first", "next")]
    assert a["child_thread"] == b["child_thread"] == child
    assert a["result_path"] != b["result_path"]
    assert not coordinator.store.finish_codex_run(a["run_id"], 1, "late")
    assert coordinator.deliver(parent, a["run_id"])["attempts"] == 1
    assert len(notices(tmp_path, parent)) == 2
    argv = json.loads(Path(a["result_path"]).with_name("argv.json").read_text())
    assert "resume" in argv and "--no-subagents" not in argv and argv[-2] == child


@pytest.mark.parametrize("case", ["fail", "bad-exit", "truncated", "missing", "malformed",
                                  "wrong", "no-result"])
def test_no_false_success(coordinator, tmp_path, case):
    run = coordinator.launch(case, "", "test", resume=ident())
    assert run["status"] == "failed" and run["error"] and run["delivery"] == "queued"
    msg, = notices(tmp_path, coordinator.cfg.codex_thread_id)
    assert "status=failed" in msg and "private" not in msg


def test_invalid_parent_and_active_duplicates(coordinator):
    parent = coordinator.cfg.codex_thread_id
    worker = ident()
    coordinator.store.register_codex_run(ident(), parent, worker, ".", "test")
    with pytest.raises(ValueError, match="already running"):
        coordinator.launch("task", "", "test", resume=worker)
    for args in (dict(resume=parent), dict(resume="--last"), dict(parent_thread=ident())):
        with pytest.raises(ValueError):
            coordinator.launch("task", "", "test", **args)
    coordinator.cfg.codex_thread_id = ""
    with pytest.raises(ValueError, match="missing"):
        coordinator.launch("task", "", "test")


def test_reopen_retry_only_once_and_resume_warning(coordinator, tmp_path):
    reject = tmp_path / "reject"
    reject.touch()
    run = coordinator.launch("first", "", "test")
    assert run["delivery"] == "failed" and run["status"] == "completed"
    reject.unlink()
    (tmp_path / "warn").touch()
    second_store = Store(coordinator.store.db_path)
    try:
        other = CodexCoordinator(second_store, coordinator.cfg)
        key = (run["parent_thread"], run["run_id"])
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(lambda c: c.deliver(*key), (coordinator, other)))
        final = other.deliver(*key)
        assert final["delivery"] == "queued" and "failed to resume" in final["delivery_note"]
        assert final["attempts"] == 2 and len(notices(tmp_path, key[0])) == 2
    finally:
        second_store.close()


def test_ambiguous_timeout_is_not_retried(coordinator, monkeypatch):
    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("queue", 30)
    monkeypatch.setattr(subprocess, "run", timeout)
    coordinator.cfg.max_delivery_attempts = 5
    row = coordinator.launch("task", "", "test")
    again = coordinator.deliver(row["parent_thread"], row["run_id"])
    assert again["attempts"] == 1 and again["delivery"] == "unknown"


def test_retry_after_definite_failure_does_not_run_model_again(coordinator, tmp_path):
    (tmp_path / "retry-once").touch()
    coordinator.cfg.max_delivery_attempts = 2
    row = coordinator.launch("hello", "", "test")
    assert row["attempts"] == 2 and row["delivery"] == "queued"
    first, retry = notices(tmp_path, row["parent_thread"])
    assert first == retry
    assert len(coordinator.store.codex_runs(row["parent_thread"])) == 1


def test_cli_round_trip_no_acp(tmp_path, monkeypatch, capsys):
    parent = ident()
    cfg = config(tmp_path, parent)
    monkeypatch.setenv("CODEX_THREAD_ID", parent)
    monkeypatch.setenv("SUPERAGENT_CODEX_CLI", cfg.codex_cli)
    monkeypatch.setenv("SUPERAGENT_DATA_DIR", str(tmp_path))
    assert main(["codex-run", "demo", "--cwd", str(tmp_path)]) == 0
    first = json.loads(capsys.readouterr().out)["run"]
    assert main(["codex-status", first["run_id"]]) == 0
    assert json.loads(capsys.readouterr().out)["run"]["model"] == "gpt-6.3-astra"
    assert main(["codex-retry", first["run_id"]]) == 0
    assert len(notices(tmp_path, parent)) == 1
    db = Store(str(tmp_path / "superagent.db"))
    try:
        assert db.list_supers() == [] and db.list_workers() == []
    finally:
        db.close()
