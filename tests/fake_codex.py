"""隔离测试用 Codex。只与临时目录交互，不打开任何模型或桌面会话。"""
import json
from pathlib import Path
import sys
import uuid

base = Path(sys.argv[1])
cmd = sys.argv[2]
args = sys.argv[3:]


def emit(kind, **fields):
    print(json.dumps(dict(type=kind, **fields)), flush=True)


if cmd == "exec":
    prompt = sys.stdin.buffer.read().decode("utf-8")
    result = Path(args[args.index("-o") + 1])
    (result.parent / "argv.json").write_text(json.dumps(args), encoding="utf-8")
    assert args[-1] == "-" and args[args.index("-C") + 1] == str(Path.cwd())
    assert "--json" in args and args[args.index("-s") + 1] == "workspace-write"
    child = args[-2] if "resume" in args else str(uuid.uuid4())
    if prompt == "wrong":
        child = str(uuid.uuid4())
    if prompt == "malformed":
        print("{")
        sys.exit(0)
    if prompt == "missing":
        emit("turn.completed")
        sys.exit(0)
    emit("thread.started", thread_id=child)
    emit("turn.started")
    if prompt == "fail":
        emit("turn.failed", error={"message": "private error text"})
    elif prompt != "truncated":
        if prompt != "no-result":
            result.write_text("private result " + prompt, encoding="utf-8")
        emit("turn.completed")
        emit("turn.completed")
    sys.exit(7 if prompt == "bad-exit" else 0)

assert cmd == "queue" and "--resume" in args
thread = args[args.index("--thread") + 1]
notice = args[args.index("--message") + 1]
log = base / (thread + ".jsonl")
with log.open("a", encoding="utf-8") as out:
    out.write(json.dumps(notice) + "\n")
if (base / "reject").exists():
    sys.exit(2)
if (base / "retry-once").exists() and len(log.read_text().splitlines()) == 1:
    sys.exit(3)
if (base / "warn").exists():
    print("warning: failed to resume", file=sys.stderr)
