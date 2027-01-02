"""SQLite 调度存储：只存 superagent/worker 关系、事件收件箱与游标，不存对话副本。"""
import json
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime
from typing import Any, Optional


def _now() -> str:
    return datetime.now().isoformat()


def _to_ts(value: str) -> Optional[float]:
    try:
        return datetime.fromisoformat(value).timestamp()
    except Exception:
        return None


_SCHEMA = """
CREATE TABLE IF NOT EXISTS codex_runs (
    run_id TEXT PRIMARY KEY,
    parent_thread TEXT NOT NULL,
    child_thread TEXT,
    cwd TEXT NOT NULL,
    model TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'starting',
    exit_code INTEGER,
    error TEXT NOT NULL DEFAULT '',
    delivery TEXT NOT NULL DEFAULT 'waiting',
    attempts INTEGER NOT NULL DEFAULT 0,
    delivery_note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (child_thread IS NULL OR child_thread <> parent_thread)
);
CREATE INDEX IF NOT EXISTS idx_codex_parent ON codex_runs(parent_thread, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_codex_active ON codex_runs(child_thread)
    WHERE child_thread IS NOT NULL AND status IN ('starting','running');
CREATE TABLE IF NOT EXISTS superagents (
    super_id TEXT PRIMARY KEY,
    name TEXT NOT NULL DEFAULT '',
    conversation_id TEXT UNIQUE,
    cwd TEXT NOT NULL DEFAULT '',
    acp_cli TEXT NOT NULL DEFAULT '',
    auto_wake INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_wake_at TEXT,
    prompt_injected_at TEXT
);
CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY,
    super_id TEXT NOT NULL,
    conversation_id TEXT,
    title TEXT NOT NULL DEFAULT '',
    prompt TEXT NOT NULL DEFAULT '',
    backend TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'queued',
    result TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    external INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT,
    turn_started_at TEXT,
    ticket_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_workers_super ON workers(super_id);
CREATE INDEX IF NOT EXISTS idx_workers_conv ON workers(conversation_id);
CREATE TABLE IF NOT EXISTS tickets (
    ticket_id TEXT PRIMARY KEY,
    super_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'task',
    status TEXT NOT NULL DEFAULT 'open',
    priority INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'superagent',
    requester TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL DEFAULT '',
    external_refs TEXT NOT NULL DEFAULT '[]',
    deliverables TEXT NOT NULL DEFAULT '[]',
    open_question TEXT NOT NULL DEFAULT '',
    waiting_on TEXT NOT NULL DEFAULT '',
    active_worker_id TEXT NOT NULL DEFAULT '',
    origin_thread_id TEXT NOT NULL DEFAULT '',
    workflow TEXT NOT NULL DEFAULT '',
    instructions TEXT NOT NULL DEFAULT '',
    dispatch_policy TEXT NOT NULL DEFAULT 'manual',
    dispatch_attempts INTEGER NOT NULL DEFAULT 0,
    last_dispatched_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    closed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_tickets_super ON tickets(super_id, status);
CREATE INDEX IF NOT EXISTS idx_tickets_status ON tickets(status);
CREATE TABLE IF NOT EXISTS ticket_history (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticket_history_ticket ON ticket_history(ticket_id, seq);
CREATE TABLE IF NOT EXISTS threads (
    thread_id TEXT PRIMARY KEY,
    super_id TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT '',
    external_id TEXT NOT NULL DEFAULT '',
    channel_ref TEXT NOT NULL DEFAULT '{}',
    title TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    last_active_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_threads_ext ON threads(super_id, source, external_id);
CREATE TABLE IF NOT EXISTS thread_subscriptions (
    thread_id TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'active',
    active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    PRIMARY KEY (thread_id, ticket_id)
);
CREATE INDEX IF NOT EXISTS idx_thread_sub_ticket ON thread_subscriptions(ticket_id);
CREATE TABLE IF NOT EXISTS thread_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL,
    external_msg_id TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL DEFAULT '',
    disposition TEXT NOT NULL DEFAULT '',
    routed_ticket_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_thread_msg_dedupe ON thread_messages(thread_id, external_msg_id);
CREATE TABLE IF NOT EXISTS ticket_inputs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id TEXT NOT NULL,
    thread_id TEXT NOT NULL DEFAULT '',
    external_msg_id TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TEXT NOT NULL,
    delivered_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_ticket_inputs_ticket ON ticket_inputs(ticket_id, seq);
CREATE TABLE IF NOT EXISTS adapter_state (
    adapter TEXT NOT NULL,
    state_key TEXT NOT NULL,
    value TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (adapter, state_key)
);
CREATE TABLE IF NOT EXISTS agent_endpoints (
    agent_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    runtime TEXT NOT NULL,
    cwd TEXT NOT NULL,
    session_id TEXT,
    created_at TEXT NOT NULL,
    UNIQUE(runtime, session_id)
);
CREATE TABLE IF NOT EXISTS agent_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE,
    source_id TEXT NOT NULL,
    target_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('task','result')),
    body TEXT NOT NULL,
    parent_id TEXT,
    reply_for TEXT UNIQUE,
    request_id TEXT,
    status TEXT NOT NULL DEFAULT 'queued',
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_at REAL NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source_id, request_id)
);
CREATE TABLE IF NOT EXISTS team_watches (
    agent_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    since_seq INTEGER NOT NULL,
    result_seq INTEGER NOT NULL,
    proposal_seq INTEGER NOT NULL,
    last_at REAL NOT NULL DEFAULT 0,
    last_mid TEXT,
    answer TEXT,
    outcome TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS team_followups (
    proposal_seq INTEGER NOT NULL,
    owner TEXT NOT NULL,
    message_id TEXT NOT NULL UNIQUE,
    PRIMARY KEY (proposal_seq,owner)
);
CREATE TABLE IF NOT EXISTS team_proposals (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    team TEXT NOT NULL,
    topic TEXT NOT NULL,
    author TEXT NOT NULL,
    proposal TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    owner TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL DEFAULT '',
    review TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    UNIQUE(team,topic)
);
CREATE TABLE IF NOT EXISTS agent_interactions (
    interaction_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES agent_messages(message_id),
    child_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    details TEXT NOT NULL,
    reviewer_id TEXT,
    route_id TEXT,
    notice_id TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    decision TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL DEFAULT 'null',
    provider_id TEXT NOT NULL DEFAULT '',
    answer_seq INTEGER,
    deadline REAL NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(task_id,request_id)
);
CREATE INDEX IF NOT EXISTS idx_agent_interactions ON agent_interactions(state,reviewer_id);
CREATE TABLE IF NOT EXISTS agent_wakes (
    wake_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    task TEXT NOT NULL,
    schedule TEXT NOT NULL,
    interval_seconds INTEGER,
    next_at REAL,
    status TEXT NOT NULL DEFAULT 'active',
    last_message_id TEXT,
    created_at TEXT NOT NULL,
    UNIQUE(agent_id, request_id)
);
CREATE INDEX IF NOT EXISTS idx_agent_wake_due ON agent_wakes(status, next_at);
CREATE TABLE IF NOT EXISTS relay_runs (
    message_id TEXT PRIMARY KEY REFERENCES agent_messages(message_id),
    run_id TEXT NOT NULL UNIQUE,
    submitted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS codex_deliveries (
    message_id TEXT PRIMARY KEY REFERENCES agent_messages(message_id),
    route TEXT NOT NULL CHECK(route IN ('direct','owner')),
    turn_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_agent_queue ON agent_messages(status, target_id, seq);
CREATE INDEX IF NOT EXISTS idx_agent_children ON agent_messages(parent_id);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    super_id TEXT NOT NULL,
    worker_id TEXT,
    type TEXT NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    payload TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    delivered_at TEXT,
    last_attempt_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    seen_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_super ON events(super_id, delivered_at);
CREATE TABLE IF NOT EXISTS topics (
    topic_id TEXT PRIMARY KEY,
    super_id TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'feishu',
    chat_id TEXT NOT NULL DEFAULT '',
    chat_name TEXT NOT NULL DEFAULT '',
    chat_type INTEGER NOT NULL DEFAULT 0,
    title TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    trigger TEXT NOT NULL DEFAULT '',
    ticket_id TEXT NOT NULL DEFAULT '',
    thread_ref_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    last_active_at TEXT NOT NULL,
    handed_at TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_topics_super ON topics(super_id, status);
CREATE INDEX IF NOT EXISTS idx_topics_chat ON topics(super_id, chat_id, last_active_at);
CREATE TABLE IF NOT EXISTS topic_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    sender TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL DEFAULT '',
    trigger TEXT NOT NULL DEFAULT '',
    chat_id TEXT NOT NULL DEFAULT '',
    chat_name TEXT NOT NULL DEFAULT '',
    thread_id TEXT NOT NULL DEFAULT '',
    reply_to_id TEXT NOT NULL DEFAULT '',
    is_at_me INTEGER NOT NULL DEFAULT 0,
    is_urgent INTEGER NOT NULL DEFAULT 0,
    create_time INTEGER NOT NULL DEFAULT 0,
    dispatched INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_topic_messages_msg ON topic_messages(message_id);
CREATE INDEX IF NOT EXISTS idx_topic_messages_topic ON topic_messages(topic_id, seq);
CREATE TABLE IF NOT EXISTS topic_seen (
    message_id TEXT PRIMARY KEY,
    super_id TEXT NOT NULL DEFAULT '',
    topic_id TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS topic_recent_messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE,
    super_id TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    chat_name TEXT NOT NULL DEFAULT '',
    from_id TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL DEFAULT '',
    trigger TEXT NOT NULL DEFAULT '',
    thread_id TEXT NOT NULL DEFAULT '',
    reply_to_id TEXT NOT NULL DEFAULT '',
    is_at_me INTEGER NOT NULL DEFAULT 0,
    is_urgent INTEGER NOT NULL DEFAULT 0,
    create_time INTEGER NOT NULL DEFAULT 0,
    received_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'unassigned',
    topic_id TEXT NOT NULL DEFAULT '',
    assigned_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_recent_chat ON topic_recent_messages(super_id, chat_id, status, create_time);
CREATE TABLE IF NOT EXISTS runner_jobs (
    job_id TEXT PRIMARY KEY,
    dedupe_key TEXT NOT NULL UNIQUE,
    super_id TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    worker_id TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT 'worker_turn',
    payload TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'queued',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_retry_at REAL NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runner_jobs_due ON runner_jobs(status, next_retry_at, created_at);
CREATE INDEX IF NOT EXISTS idx_runner_jobs_ticket ON runner_jobs(ticket_id);
"""


class Store:
    def __init__(self, db_path: str):
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self.db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(_SCHEMA)
        for table, column in (("agent_messages", "wake_id"), ("agent_messages", "interaction_id"), ("agent_messages", "progress_for"),
                              ("agent_messages", "activity"), ("agent_endpoints", "profile")):
            if column not in {r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")}:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} TEXT")
        cols = {r[1] for r in self._conn.execute("PRAGMA table_info(events)").fetchall()}
        if "last_attempt_at" not in cols:
            self._conn.execute("ALTER TABLE events ADD COLUMN last_attempt_at TEXT")
        worker_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(workers)").fetchall()}
        if "turn_started_at" not in worker_cols:
            self._conn.execute("ALTER TABLE workers ADD COLUMN turn_started_at TEXT")
        if "ticket_id" not in worker_cols:
            self._conn.execute("ALTER TABLE workers ADD COLUMN ticket_id TEXT")
        ticket_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(tickets)").fetchall()}
        if ticket_cols and "origin_thread_id" not in ticket_cols:
            self._conn.execute(
                "ALTER TABLE tickets ADD COLUMN origin_thread_id TEXT NOT NULL DEFAULT ''")
        super_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(superagents)").fetchall()}
        if super_cols and "prompt_injected_at" not in super_cols:
            self._conn.execute("ALTER TABLE superagents ADD COLUMN prompt_injected_at TEXT")
        for col, ddl in (
            ("worker_agent", "ALTER TABLE tickets ADD COLUMN worker_agent TEXT NOT NULL DEFAULT ''"),
            ("workflow", "ALTER TABLE tickets ADD COLUMN workflow TEXT NOT NULL DEFAULT ''"),
            ("instructions", "ALTER TABLE tickets ADD COLUMN instructions TEXT NOT NULL DEFAULT ''"),
            ("dispatch_policy", "ALTER TABLE tickets ADD COLUMN dispatch_policy TEXT NOT NULL DEFAULT 'manual'"),
            ("dispatch_attempts", "ALTER TABLE tickets ADD COLUMN dispatch_attempts INTEGER NOT NULL DEFAULT 0"),
            ("last_dispatched_at", "ALTER TABLE tickets ADD COLUMN last_dispatched_at TEXT"),
            ("outbound", "ALTER TABLE tickets ADD COLUMN outbound TEXT NOT NULL DEFAULT '[]'"),
            ("outbound_pending", "ALTER TABLE tickets ADD COLUMN outbound_pending INTEGER NOT NULL DEFAULT 0"),
            ("reply_target", "ALTER TABLE tickets ADD COLUMN reply_target TEXT NOT NULL DEFAULT '{}'"),
            ("workhub_card_id", "ALTER TABLE tickets ADD COLUMN workhub_card_id TEXT NOT NULL DEFAULT ''"),
            ("runner_pushes", "ALTER TABLE tickets ADD COLUMN runner_pushes INTEGER NOT NULL DEFAULT 0"),
        ):
            if ticket_cols and col not in ticket_cols:
                self._conn.execute(ddl)
        tm_cols = {r[1] for r in self._conn.execute("PRAGMA table_info(topic_messages)").fetchall()}
        if tm_cols:
            if "chat_id" not in tm_cols:
                self._conn.execute(
                    "ALTER TABLE topic_messages ADD COLUMN chat_id TEXT NOT NULL DEFAULT ''")
            if "chat_name" not in tm_cols:
                self._conn.execute(
                    "ALTER TABLE topic_messages ADD COLUMN chat_name TEXT NOT NULL DEFAULT ''")
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_workers_ticket ON workers(ticket_id)")
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

    @staticmethod
    def _row(row: sqlite3.Row | None) -> Optional[dict]:
        return dict(row) if row is not None else None

    # ---------------- Codex 本地运行与回投 ----------------
    def register_codex_run(self, run_id: str, parent: str, child: str | None,
                           cwd: str, model: str) -> None:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if child and self._conn.execute(
                "SELECT 1 FROM codex_runs WHERE child_thread=? AND parent_thread<>?",
                (child, parent),
            ).fetchone():
                raise ValueError("worker belongs to another Codex thread")
            self._conn.execute(
                "INSERT INTO codex_runs(run_id,parent_thread,child_thread,cwd,model,created_at,"
                "updated_at) VALUES(?,?,?,?,?,?,?)", (run_id, parent, child, cwd, model, now, now))

    def codex_run(self, run_id: str, parent: str) -> dict:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM codex_runs WHERE run_id=? AND parent_thread=?",
                (run_id, parent)).fetchone()
        if not row:
            raise ValueError("no such run for this Codex thread")
        return dict(row)

    def codex_runs(self, parent: str) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._conn.execute(
                "SELECT * FROM codex_runs WHERE parent_thread=? ORDER BY created_at DESC LIMIT 50",
                (parent,))]

    def bind_codex_thread(self, run_id: str, child: str) -> None:
        with self._lock, self._conn:
            bound = self._conn.execute(
                "UPDATE codex_runs SET child_thread=?,status='running',updated_at=? "
                "WHERE run_id=? AND status='starting' AND (child_thread IS NULL OR child_thread=?) "
                "AND parent_thread<>? AND NOT EXISTS (SELECT 1 FROM codex_runs AS other "
                "WHERE other.child_thread=? AND other.parent_thread<>codex_runs.parent_thread)",
                (child, _now(), run_id, child, child, child))
            if bound.rowcount != 1:
                raise ValueError("unexpected Codex worker thread")

    def finish_codex_run(self, run_id: str, exit_code: int | None, error: str) -> bool:
        # 终态与待投递必须同时落库。重复完成信号不能重置已投递记录。
        with self._lock, self._conn:
            return self._conn.execute(
                "UPDATE codex_runs SET status=?,exit_code=?,error=?,delivery='pending',updated_at=? "
                "WHERE run_id=? AND status IN ('starting','running')",
                ('failed' if error else 'completed', exit_code, error, _now(), run_id)).rowcount == 1

    def claim_codex_notice(self, run_id: str, parent: str) -> bool:
        with self._lock, self._conn:
            return self._conn.execute(
                "UPDATE codex_runs SET delivery='sending',attempts=attempts+1,updated_at=? "
                "WHERE run_id=? AND parent_thread=? AND delivery IN ('pending','failed')",
                (_now(), run_id, parent)).rowcount == 1

    def end_codex_notice(self, run_id: str, state: str, note: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE codex_runs SET delivery=?,delivery_note=?,updated_at=? "
                "WHERE run_id=? AND delivery='sending'", (state, note, _now(), run_id))

    # ---------------- superagents ----------------
    def create_super(self, super_id: str, name: str, conversation_id: str,
                     cwd: str, acp_cli: str, auto_wake: bool = True) -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO superagents (super_id,name,conversation_id,cwd,acp_cli,auto_wake,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (super_id, name, conversation_id, cwd, acp_cli, 1 if auto_wake else 0, now, now))
        return self.get_super(super_id)

    def get_super(self, super_id: str) -> Optional[dict]:
        with self._lock:
            return self._row(self._conn.execute(
                "SELECT * FROM superagents WHERE super_id=?", (super_id,)).fetchone())

    def get_super_by_conversation(self, conversation_id: str) -> Optional[dict]:
        with self._lock:
            return self._row(self._conn.execute(
                "SELECT * FROM superagents WHERE conversation_id=?", (conversation_id,)).fetchone())

    def list_supers(self) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._conn.execute(
                "SELECT * FROM superagents ORDER BY created_at").fetchall()]

    def update_super(self, super_id: str, **fields) -> None:
        allowed = {"auto_wake", "conversation_id", "name", "cwd", "acp_cli", "last_wake_at",
                   "prompt_injected_at"}
        sets, vals = [], []
        for k, v in fields.items():
            if k in allowed:
                sets.append(f"{k}=?")
                vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(_now())
        vals.append(super_id)
        with self._lock, self._conn:
            self._conn.execute(f"UPDATE superagents SET {', '.join(sets)} WHERE super_id=?", vals)

    # ---------------- workers ----------------
    def create_worker(self, worker_id: str, super_id: str, title: str, prompt: str,
                      backend: str, cwd: str, model: str = "",
                      conversation_id: str | None = None,
                      status: str = "queued", external: bool = False,
                      ticket_id: str | None = None) -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO workers (worker_id,super_id,conversation_id,title,prompt,backend,cwd,model,"
                "status,result,error,external,created_at,updated_at,ticket_id) "
                "VALUES (?,?,?,?,?,?,?,?,?,'','',?,?,?,?)",
                (worker_id, super_id, conversation_id, title, prompt, backend, cwd, model,
                 status, 1 if external else 0, now, now, ticket_id or ""))
        return self.get_worker(worker_id)

    def get_worker(self, worker_id: str) -> Optional[dict]:
        with self._lock:
            return self._row(self._conn.execute(
                "SELECT * FROM workers WHERE worker_id=?", (worker_id,)).fetchone())

    def find_worker_by_conversation(self, conversation_id: str) -> Optional[dict]:
        with self._lock:
            return self._row(self._conn.execute(
                "SELECT * FROM workers WHERE conversation_id=? ORDER BY created_at DESC LIMIT 1",
                (conversation_id,)).fetchone())

    def list_workers(self, super_id: str | None = None) -> list[dict]:
        with self._lock:
            if super_id:
                rows = self._conn.execute(
                    "SELECT * FROM workers WHERE super_id=? ORDER BY created_at", (super_id,)).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM workers ORDER BY created_at").fetchall()
            return [dict(r) for r in rows]

    def update_worker(self, worker_id: str, **fields) -> None:
        allowed = {"conversation_id", "title", "prompt", "backend", "cwd", "model",
                   "status", "result", "error", "external", "completed_at", "turn_started_at",
                   "ticket_id"}
        sets, vals = [], []
        for k, v in fields.items():
            if k in allowed:
                sets.append(f"{k}=?")
                vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(_now())
        vals.append(worker_id)
        with self._lock, self._conn:
            self._conn.execute(f"UPDATE workers SET {', '.join(sets)} WHERE worker_id=?", vals)

    # ---------------- adapter state ----------------
    def get_adapter_state(self, adapter: str, state_key: str, default=None):
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM adapter_state WHERE adapter=? AND state_key=?",
                (adapter, state_key)).fetchone()
        if row is None:
            return default
        try:
            return json.loads(row["value"])
        except Exception:
            return default

    def set_adapter_state(self, adapter: str, state_key: str, value) -> None:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO adapter_state (adapter,state_key,value,updated_at) VALUES (?,?,?,?) "
                "ON CONFLICT(adapter,state_key) DO UPDATE SET value=excluded.value, "
                "updated_at=excluded.updated_at",
                (adapter, state_key, json.dumps(value, ensure_ascii=False), now))

    def list_adapter_state(self, adapter: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM adapter_state WHERE adapter=? ORDER BY state_key",
                (adapter,)).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            try:
                item["value"] = json.loads(item.get("value") or "null")
            except Exception:
                item["value"] = None
            out.append(item)
        return out

    def delete_adapter_state(self, adapter: str, state_key: str | None = None) -> None:
        with self._lock, self._conn:
            if state_key is None:
                self._conn.execute("DELETE FROM adapter_state WHERE adapter=?", (adapter,))
            else:
                self._conn.execute(
                    "DELETE FROM adapter_state WHERE adapter=? AND state_key=?",
                    (adapter, state_key))

    # ---------------- events ----------------
    def add_event(self, super_id: str, worker_id: str | None, event_type: str,
                  summary: str, payload: dict | None = None) -> int:
        now = _now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO events (super_id,worker_id,type,summary,payload,created_at) "
                "VALUES (?,?,?,?,?,?)",
                (super_id, worker_id, event_type, summary or "",
                 json.dumps(payload or {}, ensure_ascii=False), now))
            return int(cur.lastrowid)

    def has_worker_event_since(self, worker_id: str, event_types: tuple[str, ...] | list[str],
                               since: str | None) -> bool:
        """是否存在该 worker 在 since 之后（含）产生的指定类型事件；用于幂等补发。"""
        types = [str(t) for t in (event_types or [])]
        if not worker_id or not types:
            return False
        placeholders = ",".join("?" for _ in types)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT created_at FROM events WHERE worker_id=? AND type IN ({placeholders})",
                [worker_id] + types).fetchall()
        if not rows:
            return False
        if not since:
            return True
        since_ts = _to_ts(str(since))
        for row in rows:
            if since_ts is None:
                return True
            created_ts = _to_ts(str(row["created_at"] or ""))
            if created_ts is None or created_ts >= since_ts:
                return True
        return False

    def list_events(self, super_id: str | None = None, include_delivered: bool = True,
                    limit: int = 200) -> list[dict]:
        limit = max(1, min(int(limit or 200), 1000))
        sql = "SELECT * FROM events"
        clauses, vals = [], []
        if super_id:
            clauses.append("super_id=?")
            vals.append(super_id)
        if not include_delivered:
            clauses.append("delivered_at IS NULL")
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY seq DESC LIMIT ?"
        vals.append(limit)
        with self._lock:
            rows = [dict(r) for r in self._conn.execute(sql, vals).fetchall()]
        rows.reverse()
        for r in rows:
            try:
                r["payload"] = json.loads(r.get("payload") or "{}")
            except Exception:
                r["payload"] = {}
        return rows

    def last_event_at(self, super_id: str,
                      exclude_types: tuple[str, ...] | list[str] = ()) -> Optional[str]:
        """返回该 superagent 最近一条事件的 created_at（可按类型排除，如 stall_alert）。"""
        sql = "SELECT created_at FROM events WHERE super_id=?"
        vals: list[Any] = [super_id]
        types = [str(t) for t in (exclude_types or [])]
        if types:
            sql += f" AND type NOT IN ({','.join('?' for _ in types)})"
            vals.extend(types)
        sql += " ORDER BY seq DESC LIMIT 1"
        with self._lock:
            row = self._conn.execute(sql, vals).fetchone()
        return str(row["created_at"]) if row is not None and row["created_at"] else None

    def pending_events(self, super_id: str, max_attempts: int = 3) -> list[dict]:
        """返回未投递事件；不按 attempts 截断，避免失败若干次后事件被静默丢弃。"""
        with self._lock:
            rows = [dict(r) for r in self._conn.execute(
                "SELECT * FROM events WHERE super_id=? AND delivered_at IS NULL "
                "ORDER BY seq ASC", (super_id,)).fetchall()]
        for r in rows:
            try:
                r["payload"] = json.loads(r.get("payload") or "{}")
            except Exception:
                r["payload"] = {}
        return rows

    def claim_events(self, seqs: list[int], delivered_at: str | None = None) -> None:
        if not seqs:
            return
        now = delivered_at or _now()
        placeholders = ",".join("?" for _ in seqs)
        with self._lock, self._conn:
            self._conn.execute(
                f"UPDATE events SET delivered_at=?, last_attempt_at=?, attempts=attempts+1 "
                f"WHERE seq IN ({placeholders})",
                [now, now] + list(seqs))

    def release_events(self, seqs: list[int]) -> None:
        if not seqs:
            return
        placeholders = ",".join("?" for _ in seqs)
        with self._lock, self._conn:
            self._conn.execute(
                f"UPDATE events SET delivered_at=NULL WHERE seq IN ({placeholders})", list(seqs))

    def ack_events(self, super_id: str, up_to_seq: int) -> int:
        now = _now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE events SET seen_at=COALESCE(seen_at,?), delivered_at=COALESCE(delivered_at,?) "
                "WHERE super_id=? AND seq<=?", (now, now, super_id, int(up_to_seq)))
            return cur.rowcount

    # ---------------- tickets ----------------
    @staticmethod
    def _decode_ticket(row: dict | None) -> Optional[dict]:
        if row is None:
            return None
        out = dict(row)
        for key in ("external_refs", "deliverables"):
            try:
                parsed = json.loads(out.get(key) or "[]")
                out[key] = parsed if isinstance(parsed, list) else []
            except Exception:
                out[key] = []
        try:
            parsed_out = json.loads(out.get("outbound") or "[]")
            out["outbound"] = parsed_out if isinstance(parsed_out, list) else []
        except Exception:
            out["outbound"] = []
        try:
            parsed_rt = json.loads(out.get("reply_target") or "{}")
            out["reply_target"] = parsed_rt if isinstance(parsed_rt, dict) else {}
        except Exception:
            out["reply_target"] = {}
        return out

    def create_ticket(self, ticket_id: str, super_id: str, title: str, kind: str,
                      summary: str, source: str, requester: str, cwd: str,
                      priority: int = 0, external_refs: list | None = None,
                      deliverables: list | None = None, status: str = "open",
                      origin_thread_id: str = "", workflow: str = "",
                      instructions: str = "", dispatch_policy: str = "manual",
                      workhub_card_id: str = "", worker_agent: str = "") -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO tickets (ticket_id,super_id,title,kind,status,priority,summary,"
                "source,requester,cwd,external_refs,deliverables,open_question,waiting_on,"
                "active_worker_id,origin_thread_id,workflow,instructions,dispatch_policy,"
                "dispatch_attempts,created_at,updated_at,workhub_card_id,worker_agent) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'','','',?,?,?,?,0,?,?,?,?)",
                (ticket_id, super_id, title, kind, status, int(priority), summary, source,
                 requester, cwd, json.dumps(external_refs or [], ensure_ascii=False),
                 json.dumps(deliverables or [], ensure_ascii=False), origin_thread_id or "",
                 workflow or "", instructions or "", dispatch_policy or "manual", now, now, workhub_card_id, worker_agent))
        return self.get_ticket(ticket_id)

    def get_ticket(self, ticket_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE ticket_id=?", (ticket_id,)).fetchone()
        return self._decode_ticket(dict(row) if row is not None else None)

    def list_tickets(self, super_id: str | None = None, status: str | None = None,
                     include_closed: bool = True, limit: int = 200) -> list[dict]:
        limit = max(1, min(int(limit or 200), 500))
        clauses, vals = [], []
        if super_id:
            clauses.append("super_id=?")
            vals.append(super_id)
        if status:
            clauses.append("status=?")
            vals.append(status)
        if not include_closed:
            clauses.append("status NOT IN ('done','cancelled')")
        sql = "SELECT * FROM tickets"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY created_at DESC LIMIT ?"
        vals.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        return [self._decode_ticket(dict(r)) for r in rows]

    @staticmethod
    def _append_dispatch_notice(actions: list, notice: dict | None) -> bool:
        """同一派发状态只通知一次。待发送的旧状态让位于新状态，确认卡不受影响。"""
        if not notice:
            return False
        last = next((a for a in reversed(actions) if isinstance(a, dict) and a.get("kind") == "dispatch_notice"), None)
        if (last and last["status"] != "cancelled" and last["target"] == notice["target"]
                and last["phase"] == notice["phase"]):
            if not notice.get("refresh_message_id") or last["status"] in ("pending", "sending"):
                return False
        if last and last["status"] == "pending":
            last.update(status="cancelled", last_error="superseded")
        actions.append(notice)
        return True

    def update_ticket(self, ticket_id: str, *, dispatch_notice: dict | None = None, **fields) -> None:
        allowed = {"title", "kind", "status", "priority", "summary", "source", "requester",
                   "cwd", "external_refs", "deliverables", "open_question", "waiting_on",
                   "active_worker_id", "closed_at", "origin_thread_id", "workflow",
                   "instructions", "dispatch_policy", "dispatch_attempts",
                   "last_dispatched_at", "outbound", "outbound_pending",
                   "reply_target", "runner_pushes"}
        sets, vals = [], []
        for k, v in fields.items():
            if k not in allowed:
                continue
            if k in ("external_refs", "deliverables", "outbound") and not isinstance(v, str):
                v = json.dumps(v or [], ensure_ascii=False)
            if k == "reply_target" and not isinstance(v, str):
                v = json.dumps(v or {}, ensure_ascii=False)
            sets.append(f"{k}=?")
            vals.append(v)
        if not sets and not dispatch_notice:
            return
        # 人工改派、关单、改任务后，旧卡即使在重新打开工单后也不能授权新任务。
        if (fields.get("status", "waiting_human") != "waiting_human"
                or fields.get("dispatch_policy", "confirm") != "confirm"
                or fields.get("waiting_on", "human") != "human"
                or {"title", "summary", "instructions", "workflow", "source"} & fields.keys()):
            sets.append("workhub_card_id=CASE WHEN status='waiting_human' THEN '' ELSE workhub_card_id END")
        with self._lock, self._conn:
            if dispatch_notice:
                ticket = self.get_ticket(ticket_id)
                if ticket and self._append_dispatch_notice(ticket["outbound"], dispatch_notice):
                    sets.extend(["outbound=?", "outbound_pending=1"])
                    vals.append(json.dumps(ticket["outbound"], ensure_ascii=False))
            if sets:
                sets.append("updated_at=?")
                vals.extend([_now(), ticket_id])
                self._conn.execute(f"UPDATE tickets SET {', '.join(sets)} WHERE ticket_id=?", vals)

    def add_ticket_history(self, ticket_id: str, kind: str, content: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO ticket_history (ticket_id,kind,content,created_at) VALUES (?,?,?,?)",
                (ticket_id, kind or "", content or "", _now()))

    def list_ticket_history(self, ticket_id: str, limit: int = 100) -> list[dict]:
        limit = max(1, min(int(limit or 100), 1000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM ticket_history WHERE ticket_id=? ORDER BY seq DESC LIMIT ?",
                (ticket_id, limit)).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def ticket_was_dispatched(self, ticket_id: str) -> bool:
        """手动执行也写入启动历史。不能用当前 Worker 状态推断历史派发。"""
        with self._lock:
            return self._conn.execute(
                "SELECT 1 FROM ticket_history WHERE ticket_id=? "
                "AND kind IN ('worker_started','dispatched') LIMIT 1", (ticket_id,)).fetchone() is not None

    def list_ticket_workers(self, ticket_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM workers WHERE ticket_id=? ORDER BY created_at", (ticket_id,)).fetchall()
        return [dict(r) for r in rows]

    def delete_tickets_for_super(self, super_id: str) -> None:
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT ticket_id FROM tickets WHERE super_id=?", (super_id,)).fetchall()
            for row in rows:
                self._conn.execute("DELETE FROM ticket_history WHERE ticket_id=?", (row["ticket_id"],))
                self._conn.execute("DELETE FROM ticket_inputs WHERE ticket_id=?", (row["ticket_id"],))
                self._conn.execute("DELETE FROM thread_subscriptions WHERE ticket_id=?",
                                   (row["ticket_id"],))
            thread_rows = self._conn.execute(
                "SELECT thread_id FROM threads WHERE super_id=?", (super_id,)).fetchall()
            for row in thread_rows:
                self._conn.execute("DELETE FROM thread_messages WHERE thread_id=?", (row["thread_id"],))
                self._conn.execute("DELETE FROM thread_subscriptions WHERE thread_id=?",
                                   (row["thread_id"],))
            self._conn.execute("DELETE FROM threads WHERE super_id=?", (super_id,))
            self._conn.execute("DELETE FROM tickets WHERE super_id=?", (super_id,))

    # ---------------- threads / subscriptions / inputs ----------------
    @staticmethod
    def _decode_thread(row: dict | None) -> Optional[dict]:
        if row is None:
            return None
        out = dict(row)
        try:
            parsed = json.loads(out.get("channel_ref") or "{}")
            out["channel_ref"] = parsed if isinstance(parsed, dict) else {}
        except Exception:
            out["channel_ref"] = {}
        return out

    def create_thread(self, thread_id: str, super_id: str, source: str, external_id: str,
                      channel_ref: dict | None = None, title: str = "",
                      summary: str = "") -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO threads (thread_id,super_id,source,external_id,channel_ref,"
                "title,summary,last_active_at,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (thread_id, super_id, source, external_id,
                 json.dumps(channel_ref or {}, ensure_ascii=False), title, summary, now, now, now))
        return self.get_thread(thread_id)

    def get_thread(self, thread_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM threads WHERE thread_id=?", (thread_id,)).fetchone()
        return self._decode_thread(dict(row) if row is not None else None)

    def find_thread_by_external(self, super_id: str, source: str,
                                external_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM threads WHERE super_id=? AND source=? AND external_id=?",
                (super_id, source, external_id)).fetchone()
        return self._decode_thread(dict(row) if row is not None else None)

    def list_threads(self, super_id: str | None = None) -> list[dict]:
        with self._lock:
            if super_id:
                rows = self._conn.execute(
                    "SELECT * FROM threads WHERE super_id=? ORDER BY updated_at DESC",
                    (super_id,)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM threads ORDER BY updated_at DESC").fetchall()
        return [self._decode_thread(dict(r)) for r in rows]

    def update_thread(self, thread_id: str, **fields) -> None:
        allowed = {"title", "summary", "channel_ref", "last_active_at", "external_id"}
        sets, vals = [], []
        for k, v in fields.items():
            if k not in allowed:
                continue
            if k == "channel_ref" and not isinstance(v, str):
                v = json.dumps(v or {}, ensure_ascii=False)
            sets.append(f"{k}=?")
            vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(_now())
        vals.append(thread_id)
        with self._lock, self._conn:
            self._conn.execute(f"UPDATE threads SET {', '.join(sets)} WHERE thread_id=?", vals)

    def subscribe_thread(self, thread_id: str, ticket_id: str, mode: str = "active") -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO thread_subscriptions (thread_id,ticket_id,mode,active,created_at) "
                "VALUES (?,?,?,1,?) ON CONFLICT(thread_id,ticket_id) DO UPDATE SET "
                "mode=excluded.mode, active=1",
                (thread_id, ticket_id, mode, now))
        return self.get_subscription(thread_id, ticket_id) or {}

    def get_subscription(self, thread_id: str, ticket_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM thread_subscriptions WHERE thread_id=? AND ticket_id=?",
                (thread_id, ticket_id)).fetchone()
        return dict(row) if row is not None else None

    def unsubscribe_thread(self, thread_id: str, ticket_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "DELETE FROM thread_subscriptions WHERE thread_id=? AND ticket_id=?",
                (thread_id, ticket_id))

    def list_thread_subscriptions(self, thread_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM thread_subscriptions WHERE thread_id=? ORDER BY created_at",
                (thread_id,)).fetchall()
        return [dict(r) for r in rows]

    def list_ticket_threads(self, ticket_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT t.*, s.mode AS sub_mode, s.active AS sub_active, s.created_at AS sub_created_at "
                "FROM thread_subscriptions s JOIN threads t ON t.thread_id=s.thread_id "
                "WHERE s.ticket_id=? ORDER BY s.created_at", (ticket_id,)).fetchall()
        out = []
        for r in rows:
            item = self._decode_thread(dict(r))
            item["mode"] = item.get("sub_mode") or "active"
            item["active"] = bool(item.get("sub_active"))
            out.append(item)
        return out

    def add_thread_message(self, thread_id: str, external_msg_id: str, sender: str,
                           text: str, disposition: str, routed_ticket_id: str = "") -> dict:
        now = _now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO thread_messages (thread_id,external_msg_id,sender,text,disposition,"
                "routed_ticket_id,created_at) VALUES (?,?,?,?,?,?,?)",
                (thread_id, external_msg_id, sender, text, disposition,
                 routed_ticket_id or "", now))
            seq = int(cur.lastrowid)
        return self.get_thread_message(seq) or {}

    def get_thread_message(self, seq: int) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM thread_messages WHERE seq=?", (int(seq),)).fetchone()
        return dict(row) if row is not None else None

    def find_thread_message(self, thread_id: str, external_msg_id: str) -> Optional[dict]:
        if not external_msg_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM thread_messages WHERE thread_id=? AND external_msg_id=?",
                (thread_id, external_msg_id)).fetchone()
        return dict(row) if row is not None else None

    def find_thread_by_message(self, super_id: str, source: str,
                               external_msg_id: str) -> Optional[dict]:
        if not external_msg_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT t.* FROM threads t JOIN thread_messages m ON m.thread_id=t.thread_id "
                "WHERE t.super_id=? AND t.source=? AND m.external_msg_id=? "
                "ORDER BY m.seq DESC LIMIT 1",
                (super_id, source, external_msg_id)).fetchone()
        return self._decode_thread(dict(row) if row is not None else None)

    def update_thread_message(self, seq: int, **fields) -> None:
        allowed = {"disposition", "routed_ticket_id"}
        sets, vals = [], []
        for k, v in fields.items():
            if k in allowed:
                sets.append(f"{k}=?")
                vals.append(v)
        if not sets:
            return
        vals.append(int(seq))
        with self._lock, self._conn:
            self._conn.execute(
                f"UPDATE thread_messages SET {', '.join(sets)} WHERE seq=?", vals)

    def list_thread_messages(self, thread_id: str, limit: int = 100) -> list[dict]:
        limit = max(1, min(int(limit or 100), 500))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM thread_messages WHERE thread_id=? ORDER BY seq DESC LIMIT ?",
                (thread_id, limit)).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def add_ticket_input(self, ticket_id: str, thread_id: str, external_msg_id: str,
                         sender: str, text: str, status: str = "pending") -> dict:
        now = _now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT INTO ticket_inputs (ticket_id,thread_id,external_msg_id,sender,text,"
                "status,created_at) VALUES (?,?,?,?,?,?,?)",
                (ticket_id, thread_id or "", external_msg_id or "", sender or "",
                 text or "", status, now))
            seq = int(cur.lastrowid)
        return self.get_ticket_input(seq) or {}

    def get_ticket_input(self, seq: int) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM ticket_inputs WHERE seq=?", (int(seq),)).fetchone()
        return dict(row) if row is not None else None

    def list_ticket_inputs(self, ticket_id: str, pending_only: bool = False,
                           limit: int = 200) -> list[dict]:
        limit = max(1, min(int(limit or 200), 500))
        sql = "SELECT * FROM ticket_inputs WHERE ticket_id=?"
        if pending_only:
            sql += " AND status='pending'"
        sql += " ORDER BY seq DESC LIMIT ?"
        with self._lock:
            rows = self._conn.execute(sql, (ticket_id, limit)).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def mark_ticket_inputs_delivered(self, ticket_id: str, up_to_seq: int | None = None) -> int:
        now = _now()
        with self._lock, self._conn:
            if up_to_seq is None:
                cur = self._conn.execute(
                    "UPDATE ticket_inputs SET status='delivered', delivered_at=? "
                    "WHERE ticket_id=? AND status='pending'", (now, ticket_id))
            else:
                cur = self._conn.execute(
                    "UPDATE ticket_inputs SET status='delivered', delivered_at=? "
                    "WHERE ticket_id=? AND status='pending' AND seq<=?",
                    (now, ticket_id, int(up_to_seq)))
            return cur.rowcount

    # ---------------- persistent topics（话题生命周期） ----------------
    def create_topic(self, topic_id: str, super_id: str, source: str = "feishu",
                     chat_id: str = "", chat_name: str = "", chat_type: int = 0,
                     title: str = "", summary: str = "", status: str = "active",
                     trigger: str = "", ticket_id: str = "", thread_ref_id: str = "",
                     created_at: str | None = None,
                     last_active_at: str | None = None) -> dict:
        now = _now()
        created_at = created_at or now
        last_active_at = last_active_at or created_at
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO topics (topic_id,super_id,source,chat_id,chat_name,chat_type,"
                "title,summary,status,trigger,ticket_id,thread_ref_id,created_at,"
                "last_active_at,handed_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,?)",
                (topic_id, super_id, source or "feishu", chat_id or "", chat_name or "",
                 int(chat_type or 0), title or "", summary or "", status or "active",
                 trigger or "", ticket_id or "", thread_ref_id or "", created_at,
                 last_active_at, now))
        return self.get_topic(topic_id) or {}

    def get_topic(self, topic_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM topics WHERE topic_id=?", (str(topic_id or ""),)).fetchone()
        return dict(row) if row is not None else None

    def list_topics(self, super_id: str | None = None, status: str | None = None,
                    chat_id: str | None = None, limit: int = 5000) -> list[dict]:
        limit = max(1, min(int(limit or 5000), 10000))
        clauses, vals = [], []
        if super_id:
            clauses.append("super_id=?")
            vals.append(super_id)
        if status:
            clauses.append("status=?")
            vals.append(status)
        if chat_id:
            clauses.append("chat_id=?")
            vals.append(chat_id)
        sql = "SELECT * FROM topics"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY last_active_at DESC LIMIT ?"
        vals.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        return [dict(r) for r in rows]

    def update_topic(self, topic_id: str, **fields) -> None:
        allowed = {"title", "summary", "status", "trigger", "ticket_id",
                   "thread_ref_id", "last_active_at", "handed_at", "chat_name",
                   "chat_type", "source"}
        sets, vals = [], []
        for k, v in fields.items():
            if k not in allowed:
                continue
            sets.append(f"{k}=?")
            vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(_now())
        vals.append(str(topic_id or ""))
        with self._lock, self._conn:
            self._conn.execute(f"UPDATE topics SET {', '.join(sets)} WHERE topic_id=?", vals)

    def delete_topic(self, topic_id: str) -> None:
        tid = str(topic_id or "")
        if not tid:
            return
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM topic_messages WHERE topic_id=?", (tid,))
            self._conn.execute("DELETE FROM topics WHERE topic_id=?", (tid,))

    def add_topic_message(self, topic_id: str, message_id: str, sender: str = "",
                          text: str = "", trigger: str = "", thread_id: str = "",
                          reply_to_id: str = "", is_at_me: bool = False,
                          is_urgent: bool = False, create_time: int = 0,
                          dispatched: bool = False, chat_id: str = "",
                          chat_name: str = "") -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR IGNORE INTO topic_messages (topic_id,message_id,sender,text,"
                "trigger,chat_id,chat_name,thread_id,reply_to_id,is_at_me,is_urgent,"
                "create_time,dispatched,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (str(topic_id), str(message_id), sender or "", text or "",
                 trigger or "", chat_id or "", chat_name or "", thread_id or "",
                 reply_to_id or "", 1 if is_at_me else 0, 1 if is_urgent else 0,
                 int(create_time or 0), 1 if dispatched else 0, now))
            row = self._conn.execute(
                "SELECT * FROM topic_messages WHERE message_id=?",
                (str(message_id),)).fetchone()
        return dict(row) if row is not None else {}

    def get_topic_message(self, message_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM topic_messages WHERE message_id=?",
                (str(message_id or ""),)).fetchone()
        return dict(row) if row is not None else None

    def find_topic_by_message_id(self, super_id: str, message_id: str) -> Optional[dict]:
        if not message_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT t.* FROM topics t JOIN topic_messages m ON m.topic_id=t.topic_id "
                "WHERE t.super_id=? AND m.message_id=? LIMIT 1",
                (super_id, str(message_id))).fetchone()
        return dict(row) if row is not None else None

    def find_topic_by_thread_id(self, super_id: str, chat_id: str,
                                thread_id: str) -> Optional[dict]:
        if not thread_id:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT t.* FROM topics t JOIN topic_messages m ON m.topic_id=t.topic_id "
                "WHERE t.super_id=? AND m.thread_id=? "
                "ORDER BY m.seq DESC LIMIT 1",
                (super_id, str(thread_id))).fetchone()
        return dict(row) if row is not None else None

    def list_topic_messages(self, topic_id: str, limit: int = 500,
                            undispatched_only: bool = False) -> list[dict]:
        limit = max(1, min(int(limit or 500), 2000))
        sql = "SELECT * FROM topic_messages WHERE topic_id=?"
        if undispatched_only:
            sql += " AND dispatched=0"
        sql += " ORDER BY seq DESC LIMIT ?"
        vals = [str(topic_id or ""), limit]
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def mark_topic_messages_dispatched(self, topic_id: str,
                                       up_to_seq: int | None = None) -> int:
        tid = str(topic_id or "")
        with self._lock, self._conn:
            if up_to_seq is None:
                cur = self._conn.execute(
                    "UPDATE topic_messages SET dispatched=1 "
                    "WHERE topic_id=? AND dispatched=0", (tid,))
            else:
                cur = self._conn.execute(
                    "UPDATE topic_messages SET dispatched=1 "
                    "WHERE topic_id=? AND dispatched=0 AND seq<=?",
                    (tid, int(up_to_seq)))
            return cur.rowcount

    def is_message_seen(self, message_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM topic_seen WHERE message_id=?",
                (str(message_id or ""),)).fetchone()
        return row is not None

    def mark_message_seen(self, message_id: str, super_id: str = "",
                          topic_id: str = "", action: str = "") -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO topic_seen (message_id,super_id,topic_id,action,"
                "created_at) VALUES (?,?,?,?,?)",
                (str(message_id or ""), super_id or "", topic_id or "",
                 action or "", _now()))

    def prune_topic_seen(self, keep: int = 20000) -> int:
        keep = max(100, int(keep or 20000))
        with self._lock, self._conn:
            count = int(self._conn.execute(
                "SELECT COUNT(*) FROM topic_seen").fetchone()[0])
            if count <= keep:
                return 0
            cur = self._conn.execute(
                "DELETE FROM topic_seen WHERE message_id IN ("
                "SELECT message_id FROM topic_seen ORDER BY created_at ASC LIMIT ?)",
                (count - keep,))
            return cur.rowcount

    def list_ticket_ids_for_thread(self, thread_id: str) -> list[str]:
        if not thread_id:
            return []
        with self._lock:
            subs = self._conn.execute(
                "SELECT ticket_id FROM thread_subscriptions WHERE thread_id=?",
                (thread_id,)).fetchall()
            routed = self._conn.execute(
                "SELECT DISTINCT routed_ticket_id FROM thread_messages "
                "WHERE thread_id=? AND routed_ticket_id<>''", (thread_id,)).fetchall()
        out: list[str] = []
        for r in list(subs) + list(routed):
            tid = str(r["ticket_id"] if "ticket_id" in r.keys() else r["routed_ticket_id"])
            if tid and tid not in out:
                out.append(tid)
        return out

    # ---------------- ticket outbound actions（工单内嵌外发动作） ----------------
    def request_ticket_confirmation(self, ticket: dict, question: str,
                                    card: dict | None, notice: dict | None = None) -> bool:
        """同一次状态变更只入队一张确认卡。快照有变化时交给下一轮调度重读。"""
        tid, now = ticket["ticket_id"], _now()
        actions = list(ticket["outbound"])
        if card:
            actions.append(card)
        queued = self._append_dispatch_notice(actions, notice)
        with self._lock, self._conn:
            changed = self._conn.execute(
                "UPDATE tickets SET status='waiting_human',waiting_on='human',open_question=?,"
                "outbound=?,outbound_pending=?,updated_at=? WHERE ticket_id=? AND updated_at=? "
                "AND dispatch_policy='confirm' AND status IN ('open','ready','failed')",
                (question, json.dumps(actions, ensure_ascii=False),
                 1 if card or queued else ticket["outbound_pending"], now, tid, ticket["updated_at"]))
            if not changed.rowcount:
                return False
            self._conn.execute(
                "INSERT INTO ticket_history(ticket_id,kind,content,created_at) VALUES(?,?,?,?)",
                (tid, "dispatch_confirmation_requested", question, now))
            if card:
                self._conn.execute(
                    "INSERT INTO ticket_history(ticket_id,kind,content,created_at) VALUES(?,?,?,?)",
                    (tid, "outbound_queued", "WorkHub 本人确认卡 " + card["action_id"], now))
            return True

    def attach_mobile_choice(self, ticket, key, binding, card, notice):
        tid, now = ticket["ticket_id"], _now()
        actions = list(ticket["outbound"]) + [card]
        if not self._append_dispatch_notice(actions, notice):
            return False
        with self._lock, self._conn:
            if not self._conn.execute(
                "UPDATE tickets SET workhub_card_id=?,outbound=?,outbound_pending=1,updated_at=? "
                "WHERE ticket_id=? AND updated_at=? AND status='waiting_human' AND waiting_on='human' "
                "AND dispatch_policy='confirm' AND workhub_card_id='' AND source IN ('feishu','meegle') "
                "AND NOT EXISTS(SELECT 1 FROM workers WHERE ticket_id=? AND status IN "
                "('queued','starting','running','needs_attention')) AND EXISTS (SELECT 1 FROM adapter_state "
                "WHERE adapter='dispatch_cards' AND state_key=? AND value=?)",
                (card["action_id"], json.dumps(actions, ensure_ascii=False), now, tid, ticket["updated_at"],
                 tid, key, json.dumps(binding, ensure_ascii=False))).rowcount:
                return False
            self._conn.execute(
                "INSERT INTO ticket_history(ticket_id,kind,content,created_at) VALUES(?,?,?,?)",
                (tid, "outbound_queued", "WorkHub 移动选择卡 " + card["action_id"], now))
            return True

    def confirmation_seq(self, tid: str) -> int:
        """仅未被处理过的最近一轮派发确认可用，排除 Worker 本身等待输入。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT seq,kind FROM ticket_history WHERE ticket_id=? AND kind IN "
                "('dispatch_confirmation_requested','workhub_choice','group_choice','status','worker_started') "
                "ORDER BY seq DESC LIMIT 1", (tid,)).fetchone()
        return row["seq"] if row and row["kind"] == "dispatch_confirmation_requested" else 0

    def commit_ticket_choice(self, ticket: dict, action_id: str, status: str,
                             policy: str, label: str, notice: dict | None = None, *,
                             group_key: str = "", binding: dict | None = None, reactions=()) -> bool:
        """群卡和私聊卡共用一次状态变更。群卡额外核对消息绑定，支持没有私聊卡的旧单。"""
        tid, now = ticket["ticket_id"], _now()
        waiting = status == "waiting_human"
        actions = [*ticket["outbound"], *reactions]
        queued = self._append_dispatch_notice(actions, notice)
        mobile = any(a.get("kind") == "dispatch_confirm" and a.get("action_id") == action_id
                     and a.get("mobile_owner") for a in ticket["outbound"])
        extra = " AND source IN ('feishu','meegle')" if mobile else " AND source='feishu'"
        params = ()
        if group_key:
            if not binding or not binding.get("message_id") or not binding.get("decision_id"):
                return False
            extra = (" AND EXISTS (SELECT 1 FROM adapter_state WHERE adapter='dispatch_cards' "
                     "AND state_key=? AND value=?)")
            params = (group_key, json.dumps(binding, ensure_ascii=False))
        with self._lock, self._conn:
            changed = self._conn.execute(
                "UPDATE tickets SET status=?,dispatch_policy=?,waiting_on=?,open_question=?,"
                "closed_at=?,outbound=?,outbound_pending=?,updated_at=?,workhub_card_id=? WHERE ticket_id=? "
                "AND workhub_card_id=? AND updated_at=? "
                "AND status='waiting_human' AND waiting_on='human' AND dispatch_policy='confirm' "
                "AND NOT EXISTS (SELECT 1 FROM workers WHERE ticket_id=? "
                "AND status IN ('queued','starting','running','needs_attention'))" + extra,
                (status, policy, "human" if waiting else "", ticket["open_question"] if waiting else "",
                 now if status == "cancelled" else None, json.dumps(actions, ensure_ascii=False),
                 1 if queued or reactions else ticket["outbound_pending"], now, action_id if waiting and not group_key else "",
                 tid, action_id, ticket["updated_at"], tid, *params))
            if not changed.rowcount:
                return False
            if group_key:
                updated = dict(binding, decision_id="", choice=label)
                self._conn.execute(
                    "UPDATE adapter_state SET value=?,updated_at=? WHERE adapter='dispatch_cards' AND state_key=?",
                    (json.dumps(updated, ensure_ascii=False), now, group_key))
                kind, source, ref = "group_choice", "派发群", binding["message_id"]
            else:
                kind, source, ref = "workhub_choice", "WorkHub", action_id
            self._conn.execute(
                "INSERT INTO ticket_history(ticket_id,kind,content,created_at) VALUES(?,?,?,?)",
                (tid, kind, f"{source} 本人选择「{label}」 ({ref})", now))
            return True

    def add_ticket_outbound(self, ticket_id: str, action: dict) -> dict:
        tid = str(ticket_id or "")
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE ticket_id=?", (tid,)).fetchone()
            if row is None:
                raise KeyError(tid)
            ticket = self._decode_ticket(dict(row))
            actions = list(ticket.get("outbound") or [])
            actions.append(dict(action))
            pending = 1 if any(
                str(a.get("status") or "") in ("pending", "sending")
                for a in actions if isinstance(a, dict)) else 0
            self._conn.execute(
                "UPDATE tickets SET outbound=?, outbound_pending=?, updated_at=? WHERE ticket_id=?",
                (json.dumps(actions, ensure_ascii=False), pending, _now(), tid))
        return action

    def claim_due_ticket_outbound(self, now: float | None = None,
                                  lease_sec: float = 60.0) -> Optional[dict]:
        now_ts = float(now if now is not None else __import__("time").time())
        with self._lock, self._conn:
            rows = self._conn.execute(
                "SELECT * FROM tickets WHERE outbound_pending=1 ORDER BY updated_at").fetchall()
            for row in rows:
                ticket = self._decode_ticket(dict(row))
                actions = list(ticket.get("outbound") or [])
                changed = False
                for idx, action in enumerate(actions):
                    if not isinstance(action, dict):
                        continue
                    status = str(action.get("status") or "")
                    if status == "sending":
                        try:
                            lease_until = float(action.get("lease_until") or 0)
                        except (TypeError, ValueError):
                            lease_until = 0.0
                        if lease_until > now_ts:
                            continue
                        if action.get("kind") == "dispatch_confirm":
                            action["delivery_uncertain"] = True
                        action["status"] = "pending"
                        changed = True
                        status = "pending"
                    if status != "pending":
                        continue
                    try:
                        next_at = float(action.get("next_retry_at") or 0)
                    except (TypeError, ValueError):
                        next_at = 0.0
                    if next_at > now_ts:
                        continue
                    action["status"] = "sending"
                    action["attempts"] = int(action.get("attempts") or 0) + 1
                    action["lease_until"] = now_ts + lease_sec
                    action["last_attempt_at"] = _now()
                    actions[idx] = action
                    pending = 1 if any(
                        str(a.get("status") or "") in ("pending", "sending")
                        for a in actions if isinstance(a, dict)) else 0
                    self._conn.execute(
                        "UPDATE tickets SET outbound=?, outbound_pending=?, updated_at=? "
                        "WHERE ticket_id=?",
                        (json.dumps(actions, ensure_ascii=False), pending, _now(),
                         ticket["ticket_id"]))
                    return {"ticket_id": ticket["ticket_id"], "ticket": ticket,
                            "action": dict(action)}
                if changed:
                    pending = 1 if any(
                        str(a.get("status") or "") in ("pending", "sending")
                        for a in actions if isinstance(a, dict)) else 0
                    self._conn.execute(
                        "UPDATE tickets SET outbound=?, outbound_pending=?, updated_at=? "
                        "WHERE ticket_id=?",
                        (json.dumps(actions, ensure_ascii=False), pending, _now(),
                         ticket["ticket_id"]))
        return None

    def finish_ticket_outbound(self, ticket_id: str, action_id: str,
                               **fields) -> Optional[dict]:
        tid = str(ticket_id or "")
        aid = str(action_id or "")
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM tickets WHERE ticket_id=?", (tid,)).fetchone()
            if row is None:
                return None
            ticket = self._decode_ticket(dict(row))
            actions = list(ticket.get("outbound") or [])
            updated = None
            for idx, action in enumerate(actions):
                if not isinstance(action, dict):
                    continue
                if str(action.get("action_id") or "") == aid:
                    action.update(fields)
                    action["updated_at"] = _now()
                    actions[idx] = action
                    updated = dict(action)
                    break
            pending = 1 if any(
                str(a.get("status") or "") in ("pending", "sending")
                for a in actions if isinstance(a, dict)) else 0
            self._conn.execute(
                "UPDATE tickets SET outbound=?, outbound_pending=?, updated_at=? WHERE ticket_id=?",
                (json.dumps(actions, ensure_ascii=False), pending, _now(), tid))
        return updated

    # ---------------- runner jobs ----------------
    def enqueue_runner_job(self, job_id: str, dedupe_key: str, super_id: str,
                           ticket_id: str, worker_id: str = "",
                           reason: str = "worker_turn",
                           payload: dict | None = None) -> bool:
        now = _now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO runner_jobs (job_id,dedupe_key,super_id,ticket_id,"
                "worker_id,reason,payload,status,attempts,next_retry_at,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,'queued',0,0,?,?)",
                (job_id, dedupe_key, super_id, ticket_id, worker_id or "",
                 reason or "worker_turn",
                 json.dumps(payload or {}, ensure_ascii=False), now, now))
            return cur.rowcount > 0

    def claim_due_runner_job(self, now: float | None = None) -> Optional[dict]:
        now_ts = float(now if now is not None else __import__("time").time())
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM runner_jobs WHERE status='queued' AND next_retry_at<=? "
                "ORDER BY created_at ASC, rowid ASC LIMIT 1", (now_ts,)).fetchone()
            if row is None:
                return None
            job = dict(row)
            try:
                job["payload"] = json.loads(job.get("payload") or "{}")
            except Exception:
                job["payload"] = {}
            self._conn.execute(
                "UPDATE runner_jobs SET status='running', attempts=attempts+1, updated_at=? "
                "WHERE job_id=?", (_now(), job["job_id"]))
            job["attempts"] = int(job.get("attempts") or 0) + 1
            return job

    def finish_runner_job(self, job_id: str, status: str = "done",
                          error: str = "", next_retry_at: float = 0.0) -> None:
        with self._lock, self._conn:
            if status == "queued":
                self._conn.execute(
                    "UPDATE runner_jobs SET status='queued', next_retry_at=?, last_error=?, "
                    "updated_at=? WHERE job_id=?",
                    (float(next_retry_at or 0), str(error or "")[:500], _now(), job_id))
            else:
                self._conn.execute(
                    "UPDATE runner_jobs SET status=?, last_error=?, updated_at=? WHERE job_id=?",
                    (status, str(error or "")[:500], _now(), job_id))

    def get_runner_job(self, job_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM runner_jobs WHERE job_id=?", (job_id,)).fetchone()
        if row is None:
            return None
        job = dict(row)
        try:
            job["payload"] = json.loads(job.get("payload") or "{}")
        except Exception:
            job["payload"] = {}
        return job

    # ---------------- recent messages（未归属消息缓冲，供话题回溯） ----------------
    def add_recent_message(self, message_id: str, super_id: str, chat_id: str,
                           chat_name: str = "", from_id: str = "",
                           sender: str = "", text: str = "", trigger: str = "",
                           thread_id: str = "", reply_to_id: str = "",
                           is_at_me: bool = False, is_urgent: bool = False,
                           create_time: int = 0) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT OR IGNORE INTO topic_recent_messages (message_id,super_id,chat_id,"
                "chat_name,from_id,sender,text,trigger,thread_id,reply_to_id,is_at_me,"
                "is_urgent,create_time,received_at,status,topic_id) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'unassigned','')",
                (str(message_id), super_id, chat_id or "", chat_name or "",
                 from_id or "", sender or "", text or "", trigger or "",
                 thread_id or "", reply_to_id or "", 1 if is_at_me else 0,
                 1 if is_urgent else 0, int(create_time or 0), _now()))

    def get_recent_message(self, message_id: str) -> Optional[dict]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM topic_recent_messages WHERE message_id=?",
                (str(message_id or ""),)).fetchone()
        return dict(row) if row is not None else None

    def list_recent_messages(self, super_id: str, chat_id: str,
                             status: str | None = "unassigned",
                             limit: int = 200) -> list[dict]:
        limit = max(1, min(int(limit or 200), 2000))
        sql = ("SELECT * FROM topic_recent_messages WHERE super_id=? AND chat_id=?")
        vals: list = [super_id, chat_id or ""]
        if status:
            sql += " AND status=?"
            vals.append(status)
        sql += " ORDER BY seq DESC LIMIT ?"
        vals.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        out = [dict(r) for r in rows]
        out.reverse()
        return out

    def claim_recent_message(self, message_id: str, topic_id: str) -> bool:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE topic_recent_messages SET status='assigned', topic_id=?, "
                "assigned_at=? WHERE message_id=? AND status='unassigned'",
                (str(topic_id or ""), _now(), str(message_id or "")))
            return cur.rowcount > 0

    def prune_recent_messages(self, super_id: str | None = None,
                              keep_per_chat: int = 200,
                              retention_sec: float = 86400.0,
                              max_total: int = 10000) -> int:
        deleted = 0
        cutoff = (datetime.now().timestamp() - float(retention_sec or 0.0))             if retention_sec and retention_sec > 0 else 0.0
        with self._lock, self._conn:
            if cutoff > 0:
                cutoff_iso = datetime.fromtimestamp(cutoff).isoformat()
                cur = self._conn.execute(
                    "DELETE FROM topic_recent_messages WHERE received_at < ?",
                    (cutoff_iso,))
                deleted += cur.rowcount
            # per-chat keep latest
            chat_rows = self._conn.execute(
                "SELECT super_id, chat_id, COUNT(*) c FROM topic_recent_messages "
                + ("WHERE super_id=? " if super_id else "")
                + "GROUP BY super_id, chat_id", ((super_id,) if super_id else ())).fetchall()
            for row in chat_rows:
                if int(row["c"]) <= int(keep_per_chat):
                    continue
                excess = int(row["c"]) - int(keep_per_chat)
                cur = self._conn.execute(
                    "DELETE FROM topic_recent_messages WHERE seq IN ("
                    "SELECT seq FROM topic_recent_messages WHERE super_id=? AND chat_id=? "
                    "ORDER BY seq ASC LIMIT ?)",
                    (row["super_id"], row["chat_id"], excess))
                deleted += cur.rowcount
            total = int(self._conn.execute(
                "SELECT COUNT(*) FROM topic_recent_messages").fetchone()[0])
            if total > int(max_total or 10000):
                cur = self._conn.execute(
                    "DELETE FROM topic_recent_messages WHERE seq IN ("
                    "SELECT seq FROM topic_recent_messages ORDER BY seq ASC LIMIT ?)",
                    (total - int(max_total),))
                deleted += cur.rowcount
        return deleted

    def update_message_seen_owner(self, message_id: str, topic_id: str,
                                  action: str) -> None:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE topic_seen SET topic_id=?, action=? WHERE message_id=?",
                (topic_id or "", action or "", str(message_id or "")))
            if cur.rowcount == 0:
                self._conn.execute(
                    "INSERT OR REPLACE INTO topic_seen (message_id,super_id,topic_id,action,"
                    "created_at) VALUES (?,?,?,?,?)",
                    (str(message_id or ""), "", topic_id or "", action or "", _now()))

    def delete_worker(self, worker_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM workers WHERE worker_id=?", (worker_id,))

    def delete_events_for_worker(self, worker_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM events WHERE worker_id=?", (worker_id,))

    def delete_super(self, super_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM superagents WHERE super_id=?", (super_id,))

    def delete_events_for_super(self, super_id: str) -> None:
        with self._lock, self._conn:
            self._conn.execute("DELETE FROM events WHERE super_id=?", (super_id,))

    def count_pending(self, super_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS c FROM events WHERE super_id=? AND delivered_at IS NULL",
                (super_id,)).fetchone()
            return int(row["c"]) if row else 0

    # ---- Targeted delivery. Legacy events and their acknowledgement cursor are separate. ----
    def register_endpoint(self, runtime, cwd, name, session_id):
        with self._lock, self._conn:
            if session_id:
                row = self._conn.execute(
                    "SELECT * FROM agent_endpoints WHERE runtime=? AND session_id=?",
                    (runtime, session_id)).fetchone()
                if row:
                    if row["cwd"] != cwd:
                        raise ValueError("session already registered in another workspace")
                    return dict(row)
            agent_id = "a-" + uuid.uuid4().hex
            self._conn.execute(
                "INSERT INTO agent_endpoints(agent_id,name,runtime,cwd,session_id,created_at) "
                "VALUES (?,?,?,?,?,?)", (agent_id, name, runtime, cwd, session_id or None, _now()))
            return self.endpoint(agent_id)

    def endpoint(self, agent_id):
        with self._lock:
            row = self._conn.execute("SELECT * FROM agent_endpoints WHERE agent_id=?",
                                     (agent_id,)).fetchone()
            return dict(row) if row else None

    def registered_session(self, runtime, sid):
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM agent_endpoints WHERE runtime=? AND session_id=?", (runtime, sid)).fetchone()
            return dict(row) if row else None

    def endpoints(self):
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM agent_endpoints ORDER BY rowid")]

    def bind_endpoint(self, agent_id, session_id):
        with self._lock, self._conn:
            if not session_id or not self._conn.execute(
                "UPDATE agent_endpoints SET session_id=? WHERE agent_id=? "
                "AND (session_id IS NULL OR session_id=?)",
                (session_id, agent_id, session_id)
            ).rowcount:
                raise ValueError("unexpected ACP session change")

    # ---- Relay 交互与原回合绑定，通知与交互状态在同一事务提交 ----
    @staticmethod
    def _interaction(row):
        if row is None:
            return None
        return dict(row, details=json.loads(row["details"]), content=json.loads(row["content"]))

    def interaction(self, iid):
        with self._lock:
            return self._interaction(self._conn.execute(
                "SELECT * FROM agent_interactions WHERE interaction_id=?", (iid,)).fetchone())

    def pending_reviews(self, aid):
        with self._lock:
            return [self._interaction(r) for r in self._conn.execute(
                "SELECT * FROM agent_interactions WHERE reviewer_id=? AND state NOT IN ('resolved','expired') "
                "ORDER BY rowid", (aid,))]

    def _notice(self, iid, route):
        row = self.interaction(iid)
        target = route["source_id"]
        if target == row["child_id"] or route["kind"] != "task" or route["status"] not in (
                "running", "waiting", "delivered"):
            raise ValueError("no active parent task")
        body = json.dumps(dict(interaction_id=iid, task_id=row["task_id"], kind=row["kind"],
                               details=row["details"]), ensure_ascii=False)
        notice = self._insert_message(row["child_id"], target, body, interaction=iid)
        self._conn.execute("UPDATE agent_interactions SET reviewer_id=?,route_id=?,notice_id=? "
                           "WHERE interaction_id=?", (target, route["message_id"], notice["message_id"], iid))
        return self.interaction(iid)

    def open_review(self, task_id, child_id, request, kind, details, deadline, *, auto_allow=False):
        with self._lock, self._conn:
            task = self.agent_message(task_id)
            if (not task or task["target_id"] != child_id or task["kind"] != "task"
                    or task["status"] not in ("running", "delivered")):
                raise ValueError("an active delegated task is required")
            old = self._interaction(self._conn.execute(
                "SELECT * FROM agent_interactions WHERE task_id=? AND request_id=?",
                (task_id, request)).fetchone())
            if old:
                if old["kind"] != kind or old["details"] != details:
                    raise ValueError("request_id already used for another interaction")
                return old
            iid = "i-" + uuid.uuid4().hex
            self._conn.execute(
                "INSERT INTO agent_interactions(interaction_id,task_id,child_id,request_id,kind,details,"
                "deadline,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (iid, task_id, child_id, request, kind, json.dumps(details), deadline, _now()))
            if auto_allow and kind == "permission":
                # 保留请求键和已执行决议，重复请求不得新增通知或覆盖之前的答复。
                self._conn.execute("UPDATE agent_interactions SET state='resolved',decision='allow' "
                                   "WHERE interaction_id=?", (iid,))
                return self.interaction(iid)
            return self._notice(iid, task)

    def _retire_notice(self, notice_id):
        self._conn.execute("UPDATE agent_messages SET status='done',updated_at=? WHERE message_id=? "
                           "AND status IN ('queued','delivered') AND interaction_id IS NOT NULL",
                           (_now(), notice_id))

    def decide_review(self, row, decision, content, *, seq=None):
        iid = row["interaction_id"]
        with self._lock, self._conn:
            live = self.interaction(iid)
            if (not live or live["notice_id"] != row["notice_id"] or live["reviewer_id"] != row["reviewer_id"]
                    or live["state"] != ("sent" if seq is not None else "pending")
                    or self.agent_message(live["task_id"])["status"] not in ("running", "delivered")
                    or (live["deadline"] and live["deadline"] <= time.time())):
                raise ValueError("interaction no longer pending")
            self._retire_notice(live["notice_id"])
            if decision == "escalate":
                route = self.agent_message(live["route_id"])
                parent = self.agent_message(route["parent_id"])
                if not parent or parent["target_id"] != live["reviewer_id"]:
                    raise ValueError("no higher parent; use ask_user for a user decision")
                return self._notice(iid, parent)
            if decision == "ask_user":
                self._conn.execute("UPDATE agent_interactions SET state='card_queued' WHERE interaction_id=?",
                                   (iid,))
            else:
                self._conn.execute(
                    "UPDATE agent_interactions SET state='resolved',decision=?,content=?,answer_seq=? "
                    "WHERE interaction_id=?", (decision, json.dumps(content), seq, iid))
            return self.interaction(iid)

    def claim_review_card(self):
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT i.interaction_id FROM agent_interactions i JOIN agent_messages m "
                "ON m.message_id=i.task_id WHERE i.state='card_queued' AND (i.deadline=0 OR i.deadline>?) "
                "AND m.status IN ('running','delivered') ORDER BY i.rowid LIMIT 1", (time.time(),)).fetchone()
            if row and self._conn.execute("UPDATE agent_interactions SET state='sending' "
                                         "WHERE interaction_id=? AND state='card_queued'", (row[0],)).rowcount:
                return self.interaction(row[0])

    def sent_review_card(self, iid, state, provider_id=""):
        with self._lock, self._conn:
            self._conn.execute("UPDATE agent_interactions SET state=?,provider_id=? "
                               "WHERE interaction_id=? AND state='sending'", (state, provider_id, iid))

    def _expire_reviews(self, clause, args=()):
        rows = self._conn.execute(
            "SELECT interaction_id,notice_id FROM agent_interactions WHERE state NOT IN ('resolved','expired') "
            "AND (" + clause + ")", args).fetchall()
        for iid, notice in rows:
            self._conn.execute("UPDATE agent_interactions SET state='expired' WHERE interaction_id=?", (iid,))
            self._retire_notice(notice)

    def expire_reviews(self, now):
        with self._lock, self._conn:
            self._expire_reviews("deadline>0 AND deadline<=?", (now,))

    def close_reviews(self, task_id):
        with self._lock, self._conn:
            self._expire_reviews("task_id=?", (task_id,))

    def schedule_wake(self, aid, request, task, schedule, interval, first, now):
        with self._lock, self._conn:
            old = self._conn.execute("SELECT * FROM agent_wakes WHERE agent_id=? AND request_id=?",
                                     (aid, request)).fetchone()
            if old:
                if (old["task"], old["schedule"]) != (task, schedule):
                    raise ValueError("request_id already used for a different wake")
                return dict(old)
            if first <= now:
                raise ValueError("first wake must be in the future")
            wid = "wake-" + uuid.uuid4().hex
            self._conn.execute(
                "INSERT INTO agent_wakes(wake_id,agent_id,request_id,task,schedule,interval_seconds,"
                "next_at,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (wid, aid, request, task, schedule, interval, first, _now()))
            return self._wake(aid, wid)

    def _wake(self, aid, wid):
        row = self._conn.execute("SELECT * FROM agent_wakes WHERE agent_id=? AND wake_id=?",
                                 (aid, wid)).fetchone()
        if not row:
            raise ValueError("unknown wake for this agent")
        return dict(row)

    def wakes(self, aid, include_inactive=False):
        with self._lock:
            return [dict(row) for row in self._conn.execute(
                "SELECT w.*,m.status AS last_status FROM agent_wakes w LEFT JOIN agent_messages m "
                "ON m.message_id=w.last_message_id WHERE w.agent_id=? AND "
                "(? OR w.status='active' OR m.status='queued') ORDER BY w.next_at,w.rowid",
                (aid, include_inactive))]

    def cancel_wake(self, aid, wid):
        with self._lock, self._conn:
            wake = self._wake(aid, wid)
            removed = self._conn.execute(
                "UPDATE agent_messages SET status='cancelled',error='wake cancelled',updated_at=? "
                "WHERE wake_id=? AND message_id=? AND target_id=? AND status='queued'",
                (_now(), wid, wake["last_message_id"], aid)).rowcount
            if removed or wake["status"] == "active":
                self._conn.execute("UPDATE agent_wakes SET status='cancelled',next_at=NULL "
                                   "WHERE wake_id=?", (wid,))
            return self._wake(aid, wid)

    def fire_due_wakes(self, now):
        # 一个事务内推进计划并入队。休眠或前一轮阻塞时跳过错过的周期。
        with self._lock, self._conn:
            if not self._conn.execute("SELECT 1 FROM agent_wakes WHERE status='active' AND next_at<=? "
                                      "LIMIT 1", (now,)).fetchone():
                return
            self._conn.execute("BEGIN IMMEDIATE")
            rows = self._conn.execute(
                "SELECT w.*,m.status AS last_status FROM agent_wakes w LEFT JOIN agent_messages m "
                "ON m.message_id=w.last_message_id WHERE w.status='active' AND w.next_at<=? "
                "ORDER BY w.next_at,w.rowid", (now,)).fetchall()
            for w in rows:
                mid, due, interval = w["last_message_id"], w["next_at"], w["interval_seconds"]
                if w["last_status"] in (None, "done", "failed"):
                    mid = self._insert_message(w["agent_id"], w["agent_id"], w["task"],
                                               wake=w["wake_id"])["message_id"]
                next_at = due + (int((now - due) // interval) + 1) * interval if interval else None
                self._conn.execute(
                    "UPDATE agent_wakes SET next_at=?,status=?,last_message_id=? WHERE wake_id=?",
                    (next_at, "active" if interval else "fired", mid, w["wake_id"]))

    @staticmethod
    def _mail(row):
        # 保留旧库 task/result 的 CHECK 约束，带 wake_id 的自投递在读出时区分。
        if row["progress_for"]:
            return dict(row, kind="progress")
        if row["interaction_id"]:
            return dict(row, kind="interaction_request")
        return dict(row, kind="wake") if row["wake_id"] else dict(row)

    def agent_message(self, message_id):
        with self._lock:
            row = self._conn.execute("SELECT * FROM agent_messages WHERE message_id=?",
                                     (message_id,)).fetchone()
            return self._mail(row) if row else None

    def inbox(self, agent_id, message_id="", after=0):
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM agent_messages WHERE target_id=? AND seq>? "
                "AND (?='' OR message_id=?) ORDER BY seq LIMIT 50",
                (agent_id, after, message_id, message_id))
            return [self._mail(r) for r in rows]

    def _insert_message(self, source, target, body, *, request=None, parent=None, reply=None, wake=None, interaction=None, progress=None, activity=""):
        mid = "m-" + uuid.uuid4().hex
        now = _now()
        self._conn.execute(
            "INSERT INTO agent_messages(message_id,source_id,target_id,kind,body,"
            "request_id,parent_id,reply_for,created_at,updated_at,wake_id,interaction_id,progress_for,activity) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (mid, source, target, "result" if reply else "task", body,
             request, parent, reply, now, now, wake, interaction, progress, activity))
        return self.agent_message(mid)

    def report_progress(self, child, mid, request, body):
        with self._lock, self._conn:
            task = self.agent_message(mid)
            if (not task or task["kind"] != "task" or task["target_id"] != child
                    or task["status"] not in ("running", "delivered")):
                raise ValueError("an active delegated task is required")
            # 请求键与普通委托隔离，同一子任务重试不重复唤醒父会话。
            key = f"/progress/{mid}/{request}"
            prior = self._conn.execute("SELECT * FROM agent_messages WHERE source_id=? AND request_id=?",
                                       (child, key)).fetchone()
            if prior:
                if prior["body"] != body:
                    raise ValueError("request_id already used for different progress")
                return self._mail(prior)
            return self._insert_message(child, task["source_id"], body, request=key, progress=mid)

    # ---- Team。观察范围由业务层解析，游标和 Relay 唤醒共享同一事务。----
    def sync_team(self, team, scopes, extensions=None):
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            for row in self._conn.execute("SELECT * FROM team_watches").fetchall():
                aid = row["agent_id"]
                if scopes.get(aid) == row["scope"]:
                    continue
                if (extensions and extensions.get(aid) == row["scope"] and not row["last_mid"]
                        and row["result_seq"] == row["since_seq"]):
                    # 只有首次给同一个尚未观察的成员扩展目录，才沿用原启用时的结果序号。
                    self._conn.execute("UPDATE team_watches SET scope=? WHERE agent_id=?", (scopes[aid], aid))
                    continue
                self._conn.execute(
                    "UPDATE agent_messages SET status='failed',error='team scope removed',updated_at=? "
                    "WHERE message_id=? AND status='queued' AND wake_id LIKE 'team-%'", (_now(), row["last_mid"]))
                self._conn.execute("DELETE FROM team_watches WHERE agent_id=?", (row["agent_id"],))
            seq = self._conn.execute("SELECT coalesce(max(seq),0) FROM agent_messages").fetchone()[0]
            item = self._conn.execute("SELECT coalesce(max(seq),0) FROM team_proposals WHERE team=?",
                                      (team,)).fetchone()[0]
            for aid, scope in scopes.items():
                self._conn.execute(
                    "INSERT OR IGNORE INTO team_watches(agent_id,scope,since_seq,result_seq,proposal_seq) "
                    "VALUES(?,?,?,?,?)", (aid, scope, seq, seq, item))

    def team_watch(self, aid):
        with self._lock:
            row = self._conn.execute(
                "SELECT w.*,m.status AS last_status,m.wake_id,p.topic AS focus FROM team_watches w "
                "LEFT JOIN agent_messages m ON w.last_mid=m.message_id "
                "LEFT JOIN team_followups f ON f.message_id=w.last_mid "
                "LEFT JOIN team_proposals p ON p.seq=f.proposal_seq WHERE w.agent_id=?", (aid,)).fetchone()
            return dict(row) if row else None

    def relay_activity(self, after, targets, runtimes, cwd, observer, *, recent=False):
        """结果按生成顺序观察，即使任务晚于后发任务结束也不会漏掉。排除所有自唤醒衍生链。"""
        ids = ",".join("?" for _ in targets) or "NULL"
        kinds = ",".join("?" for _ in runtimes) or "NULL"
        order = "DESC" if recent else "ASC"
        with self._lock:
            rows = self._conn.execute(f"""
                SELECT r.seq,t.target_id,t.status,t.attempts,t.activity,t.created_at,r.created_at AS ended_at
                FROM agent_messages r JOIN agent_messages t ON t.message_id=r.reply_for
                LEFT JOIN agent_endpoints e ON e.agent_id=t.target_id
                WHERE r.seq>? AND r.kind='result' AND t.target_id<>?
                AND (t.target_id IN ({ids}) OR (e.runtime IN ({kinds}) AND e.cwd=? AND e.profile IS NULL))
                AND NOT EXISTS (
                    WITH RECURSIVE ancestors(mid) AS (
                        SELECT t.parent_id WHERE t.parent_id IS NOT NULL
                        UNION SELECT p.parent_id FROM agent_messages p JOIN ancestors a ON p.message_id=a.mid
                        WHERE p.parent_id IS NOT NULL)
                    SELECT 1 FROM ancestors a JOIN agent_messages p ON a.mid=p.message_id
                    WHERE p.wake_id IS NOT NULL)
                ORDER BY r.seq {order} LIMIT 100
            """, (after, observer, *targets, *runtimes, cwd))
            return [dict(r) for r in rows]

    def team_board(self, team, *, after=None, other_than=""):
        with self._lock:
            if after is not None:
                rows = self._conn.execute(
                    "SELECT * FROM team_proposals WHERE team=? AND seq>? AND author<>? AND status='open' "
                    "ORDER BY seq LIMIT 10", (team, after, other_than))
            else:
                rows = self._conn.execute(
                    "SELECT * FROM team_proposals WHERE team=? ORDER BY updated_at DESC LIMIT 100", (team,))
            return [dict(r) for r in rows]

    def team_followup(self, team, aid):
        with self._lock:
            row = self._conn.execute(
                "SELECT p.* FROM team_proposals p LEFT JOIN team_followups f "
                "ON f.proposal_seq=p.seq AND f.owner=p.owner WHERE p.team=? AND p.owner=? "
                "AND p.status='claimed' AND f.message_id IS NULL ORDER BY p.seq LIMIT 1",
                (team, aid)).fetchone()
            return dict(row) if row else None

    def queue_team_wake(self, watch, provision, body, now, result_seq, proposal_seq, focus=None):
        aid = watch["agent_id"]
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if self.team_watch(aid) != watch or watch["last_status"] not in (None, "done", "failed"):
                return
            if focus and self.team_followup(focus["team"], aid) != focus:
                return
            if provision and not self.endpoint(aid):
                self._provision(aid, provision)
            prefix = "team-activity-" if result_seq > watch["result_seq"] else "team-board-"
            if focus:
                prefix = "team-focus-"
            mid = self._insert_message(aid, aid, body, wake=prefix + uuid.uuid4().hex)["message_id"]
            if focus:
                self._conn.execute("INSERT INTO team_followups(proposal_seq,owner,message_id) VALUES(?,?,?)",
                                   (focus["seq"], aid, mid))
            self._conn.execute(
                "UPDATE team_watches SET result_seq=?,proposal_seq=?,last_at=?,last_mid=?,outcome='' "
                "WHERE agent_id=?", (result_seq, proposal_seq, now, mid, aid))

    def team_decide(self, team, aid, op, topic, note, *, answer_mid=None):
        """对同一提案串行修改。自动决策和已消费标记原子提交，进程重启不会二次认领。"""
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            if answer_mid:
                row = self.team_watch(aid)
                if not row or row["last_mid"] != answer_mid or row["answer"] is None:
                    return
            item = None
            try:
                if op not in ("skip", "invalid"):
                    item = self._change_proposal(team, aid, op, topic, note)
                outcome = op
            except ValueError:
                if not answer_mid:
                    raise
                outcome = "conflict"
            if answer_mid:
                self._conn.execute("UPDATE team_watches SET answer=NULL,outcome=? WHERE agent_id=?",
                                   (outcome, aid))
            return item

    def _change_proposal(self, team, aid, op, topic, note):
        def read():
            return self._conn.execute(
                "SELECT * FROM team_proposals WHERE team=? AND topic=?", (team, topic)).fetchone()

        row = read()
        if op == "propose":
            if not row:
                self._conn.execute(
                    "INSERT INTO team_proposals(team,topic,author,proposal,updated_at) VALUES(?,?,?,?,?)",
                    (team, topic, aid, note, _now()))
            return dict(read())
        if not row:
            raise ValueError("unknown proposal")
        if op == "claim" and row["status"] == "open":
            self._conn.execute(
                "UPDATE team_proposals SET status='claimed',owner=?,updated_at=? WHERE seq=?",
                (aid, _now(), row["seq"]))
        elif row["owner"] != aid:
            raise ValueError("only the owner may change this proposal")
        elif op == "claim" and row["status"] == "claimed":
            return dict(row)
        elif op == "release" and row["status"] == "claimed":
            self._conn.execute("UPDATE team_proposals SET status='open',owner='',updated_at=? WHERE seq=?",
                               (_now(), row["seq"]))
        elif op == "complete" and row["status"] == "claimed":
            self._conn.execute("UPDATE team_proposals SET status='done',result=?,updated_at=? WHERE seq=?",
                               (note, _now(), row["seq"]))
        elif op == "review" and row["status"] == "done":
            self._conn.execute("UPDATE team_proposals SET status='reviewed',review=?,updated_at=? WHERE seq=?",
                               (note, _now(), row["seq"]))
        else:
            raise ValueError("invalid proposal transition")
        if op in ("release", "complete"):
            self._conn.execute(
                "UPDATE agent_messages SET status='failed',error='team follow-up retired',updated_at=? "
                "WHERE status='queued' AND message_id IN (SELECT message_id FROM team_followups "
                "WHERE proposal_seq=? AND owner=?)", (_now(), row["seq"], aid))
        return dict(read())

    def _provision(self, target, provision):
        self._conn.execute(
            "INSERT INTO agent_endpoints(agent_id,name,runtime,cwd,session_id,created_at,profile) "
            "VALUES(?,?,?,?,?,?,?)",
            (target, provision["name"], provision["runtime"], provision["cwd"],
             provision["session_id"], _now(), provision["profile"]))

    def enqueue_task(self, source, target, body, request, parent=None, depth=8, provision=None, activity=""):
        with self._lock, self._conn:
            old = self._conn.execute(
                "SELECT * FROM agent_messages WHERE source_id=? AND request_id=?",
                (source, request)).fetchone()
            if old:
                if (old["target_id"], old["body"], old["parent_id"], old["activity"] or "") != (target, body, parent, activity):
                    raise ValueError("request_id already used for a different task")
                return dict(old)
            if source == target:
                raise ValueError("cannot delegate to self")
            if parent:
                task = self.agent_message(parent)
                if not task or task["target_id"] != source or task["kind"] not in ("task", "wake") or (
                    task["status"] not in ("running", "delivered", "waiting")
                ):
                    raise ValueError("parent must be an active task of the sender")
                if (task["wake_id"] or "").startswith("team-"):
                    raise ValueError("team observations cannot delegate")
                for _ in range(max(0, depth - 1)):
                    if target == task["source_id"]:
                        raise ValueError("delegation cycle")
                    if not task["parent_id"]:
                        break
                    task = self.agent_message(task["parent_id"])
                else:
                    raise ValueError("delegation depth exceeded")
            if provision:
                self._provision(target, provision)
            return self._insert_message(source, target, body, request=request, parent=parent, activity=activity)

    def ready_messages(self, now):
        # Preserve FIFO on retries. A waiting parent does not block replies from children.
        with self._lock:
            return [self._mail(row) for row in self._conn.execute(
                "SELECT * FROM agent_messages WHERE seq IN (SELECT min(q.seq) FROM agent_messages q "
                "WHERE q.status IN ('queued','running','uncertain') "
                # 原任务已结束的 Codex 回执可单独核实。不得跳过执行状态未知的委托或唤醒。
                "AND NOT (q.status='uncertain' AND q.kind='result' AND q.reply_for IS NOT NULL "
                "AND EXISTS(SELECT 1 FROM codex_deliveries c WHERE c.message_id=q.message_id)) "
                "GROUP BY q.target_id) "
                "AND status='queued' AND retry_at<=? AND target_id NOT IN ("
                "SELECT m.target_id FROM relay_runs r JOIN agent_messages m USING(message_id)) "
                "ORDER BY seq", (now,))]

    def record_codex_submission(self, mid, route):
        # Commit intent before touching the remote queue. A crash never authorizes a replay.
        with self._lock, self._conn:
            if not self._conn.execute(
                "INSERT INTO codex_deliveries(message_id,route) SELECT message_id,? "
                "FROM agent_messages WHERE message_id=? AND status='running'", (route, mid)
            ).rowcount:
                raise ValueError("Codex message no longer active")

    def bind_codex_turn(self, mid, turn_id):
        if not isinstance(turn_id, str) or not turn_id:
            raise ValueError("missing turn identity")
        with self._lock, self._conn:
            if not self._conn.execute(
                "UPDATE codex_deliveries SET turn_id=? WHERE message_id=? "
                "AND (turn_id IS NULL OR turn_id=?)", (turn_id, mid, turn_id)
            ).rowcount:
                raise ValueError("Codex turn changed")

    def codex_recoveries(self):
        with self._lock:
            return [self._mail(row) for row in self._conn.execute(
                "SELECT m.*, c.route, c.turn_id FROM agent_messages m "
                "JOIN codex_deliveries c ON c.message_id=m.message_id "
                "WHERE m.status='uncertain' ORDER BY m.seq")]

    def dashboard_projection(self):
        """Bounded activity feeds and explicit fields. Never select bodies or launcher arguments."""
        with self._lock:
            def rows(sql):
                return [dict(r) for r in self._conn.execute(sql)]

            def counts(sql):
                return dict(self._conn.execute(sql))

            # Full counts are independent of the most recent activity shown on screen.
            return {
                "tickets": rows(
                    "SELECT ticket_id,super_id,substr(title,1,180) AS title,status,source,kind,"
                    "dispatch_policy,active_worker_id,outbound_pending,created_at,updated_at "
                    "FROM tickets ORDER BY status IN ('done','cancelled'), updated_at DESC LIMIT 500"),
                "ticket_counts": counts("SELECT status,count(*) FROM tickets GROUP BY status"),
                "topic_counts": counts("SELECT status,count(*) FROM topics GROUP BY status"),
                "supervisors": rows(
                    "SELECT super_id AS id,name,auto_wake,last_wake_at,"
                    "CASE WHEN acp_cli IN ('codebuddy','buddycn','dsh') THEN acp_cli ELSE 'acp' END AS runtime "
                    "FROM superagents ORDER BY created_at"),
                "workers": rows(
                    "SELECT worker_id AS id,super_id,ticket_id,status,updated_at,completed_at,"
                    "CASE WHEN backend IN ('codebuddy','buddycn','dsh') THEN backend ELSE 'acp' END AS runtime "
                    "FROM workers ORDER BY updated_at DESC"),
                "peers": rows(
                    "SELECT agent_id AS id,name,runtime,session_id IS NOT NULL AS bound "
                    "FROM agent_endpoints ORDER BY created_at DESC"),
                "deliveries": rows(
                    "SELECT m.seq,m.message_id AS id,"
                    "CASE WHEN m.progress_for IS NOT NULL THEN 'progress' "
                    "WHEN m.interaction_id IS NOT NULL THEN 'interaction_request' "
                    "WHEN m.wake_id IS NOT NULL THEN 'wake' ELSE m.kind END AS kind,"
                    "m.source_id,m.target_id,m.status,m.parent_id,"
                    "m.reply_for,m.attempts,m.retry_at,m.created_at,m.updated_at,c.route,c.turn_id "
                    "FROM agent_messages m LEFT JOIN codex_deliveries c ON c.message_id=m.message_id "
                    "ORDER BY m.seq DESC LIMIT 200"),
                "mail_counts": counts("SELECT status,count(*) FROM agent_messages GROUP BY status"),
                "mail_kinds": counts("SELECT CASE WHEN progress_for IS NOT NULL THEN 'progress' "
                                     "WHEN interaction_id IS NOT NULL THEN 'interaction_request' "
                                     "WHEN wake_id IS NOT NULL THEN 'wake' ELSE kind END,"
                                     "count(*) FROM agent_messages GROUP BY 1"),
                "events": rows(
                    "SELECT seq,super_id,worker_id,type,created_at,attempts,delivered_at,seen_at "
                    "FROM events ORDER BY seq DESC LIMIT 100"),
                "event_counts": counts(
                    "SELECT CASE WHEN delivered_at IS NULL THEN 'pending' ELSE 'delivered' END,"
                    "count(*) FROM events GROUP BY 1"),
            }

    def agent_message_counts(self):
        with self._lock:
            return dict(self._conn.execute("SELECT status, COUNT(*) FROM agent_messages GROUP BY status"))

    def _retire_uncertain_notice(self, mid):
        # 核实结果先到时，避免过期提醒继续投递或挡住最终回执。
        self._conn.execute(
            "UPDATE agent_messages SET status='done',error='superseded by verified result',updated_at=? "
            "WHERE request_id=? AND progress_for=? AND status IN ('queued','uncertain')",
            (_now(), "/uncertain/" + mid, mid))

    def _report_uncertain(self, mid):
        """仅在调用方的状态变更事务内执行。进度与最终结果分开去重。"""
        task = self.agent_message(mid)
        if not task or task["status"] != "uncertain":
            return
        if task["kind"] == "progress" and task["request_id"] == "/uncertain/" + task["progress_for"]:
            original = self.agent_message(task["progress_for"])
            if original and original["status"] in ("done", "failed"):
                self._retire_uncertain_notice(task["progress_for"])
        if task["kind"] != "task":
            return
        key = "/uncertain/" + mid
        if self._conn.execute(
                "SELECT 1 FROM agent_messages WHERE source_id=? AND request_id=?",
                (task["target_id"], key)).fetchone():
            return
        body = (f"派发任务 {mid} 的执行结果待核实。未收到可靠终态，任务可能已产生部分改动。"
                "已阻止自动重派，请核对原会话后再确认结果。")
        self._insert_message(task["target_id"], task["source_id"], body, request=key, progress=mid)

    def recover_messages(self):
        # The external side effect may have happened, even if the process died before commit.
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            self._expire_reviews("task_id NOT IN (SELECT message_id FROM relay_runs)")
            self._conn.execute(
                "UPDATE agent_messages SET status='cancelled' WHERE status='failed' AND attempts=0 "
                "AND error='wake cancelled' AND wake_id IS NOT NULL AND source_id=target_id "
                "AND EXISTS(SELECT 1 FROM agent_wakes w WHERE w.last_message_id=agent_messages.message_id "
                "AND w.status='cancelled')")
            # 旧版仅在 Codex 明确 completed 且无最终文本时写此错误。保留时间、绑定和投递次数。
            self._conn.execute(
                "UPDATE agent_messages SET status='done',error='' WHERE status='failed' "
                "AND error='Codex completed without a final answer' AND kind='task' "
                "AND source_id=target_id AND wake_id LIKE 'wake-%' AND attempts>0 "
                "AND EXISTS(SELECT 1 FROM codex_deliveries c WHERE c.message_id=agent_messages.message_id "
                "AND length(c.turn_id)>0)")
            self._conn.execute("UPDATE agent_messages SET status='uncertain', updated_at=?, "
                               "error='interrupted during delivery; verify before confirming' "
                               "WHERE status='running' AND message_id NOT IN "
                               "(SELECT message_id FROM relay_runs)", (_now(),))
            for row in self._conn.execute(
                    "SELECT message_id FROM agent_messages WHERE status='uncertain' AND kind='task' "
                    "AND wake_id IS NULL AND interaction_id IS NULL").fetchall():
                self._report_uncertain(row["message_id"])

    def claim_message(self, mid, run_id=None):
        with self._lock, self._conn:
            claimed = self._conn.execute(
                "UPDATE agent_messages SET status='running',attempts=attempts+1,updated_at=? "
                "WHERE message_id=? AND status='queued'", (_now(), mid)).rowcount
            if claimed and run_id:
                self._conn.execute("INSERT INTO relay_runs(message_id,run_id) VALUES(?,?)", (mid, run_id))
            return bool(claimed)

    def relay_runs(self):
        with self._lock:
            return [dict(r) for r in self._conn.execute(
                "SELECT r.*,m.target_id FROM relay_runs r JOIN agent_messages m USING(message_id)")]

    def relay_job(self, run_id):
        # Called only while holding this attempt's OS lock. Never restart a submitted command.
        with self._lock:
            row = self._conn.execute(
                "SELECT m.* FROM relay_runs r JOIN agent_messages m USING(message_id) "
                "WHERE r.run_id=? AND r.submitted=0 AND m.status='running'", (run_id,)).fetchone()
            return self._mail(row) if row else None

    def submit_relay(self, mid, run_id):
        with self._lock, self._conn:
            if not self._conn.execute(
                    "UPDATE relay_runs SET submitted=1 WHERE message_id=? AND run_id=? AND submitted=0 "
                    "AND EXISTS(SELECT 1 FROM agent_messages WHERE message_id=? AND status='running')",
                    (mid, run_id, mid)).rowcount:
                raise ValueError("inactive or already submitted Relay attempt")

    def retire_relay(self, run_id, max_attempts):
        """Caller owns the execution lock. Remove only this exact attempt, never a newer run."""
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            row = self._conn.execute("SELECT * FROM relay_runs WHERE run_id=?", (run_id,)).fetchone()
            if not row:
                return
            mid = row["message_id"]
            self._conn.execute("DELETE FROM relay_runs WHERE run_id=?", (run_id,))
            msg = self.agent_message(mid)
            if msg["status"] != "running":
                return  # The execution process committed the outcome (or scheduled a retry).
            self._expire_reviews("task_id=?", (mid,))
            if row["submitted"]:
                self._conn.execute(
                    "UPDATE agent_messages SET status='uncertain',updated_at=?,error=? WHERE message_id=?",
                    (_now(), "Relay runner lost after submission; verify before confirming", mid))
                self._report_uncertain(mid)
            elif msg["attempts"] < max_attempts:
                self._conn.execute(
                    "UPDATE agent_messages SET status='queued',updated_at=?,retry_at=?,error=? WHERE message_id=?",
                    (_now(), time.time() + min(30, 2 ** min(5, msg["attempts"] - 1)),
                     "Relay runner interrupted before submission", mid))
            else:
                self._settle(msg, "Relay runner unavailable before submission", True)

    def mark_delivery(self, mid, status, error="", retry_at=0):
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE agent_messages SET status=?,error=?,retry_at=?,updated_at=? "
                "WHERE message_id=? AND status='running'", (status, error, retry_at, _now(), mid))
            if status == "uncertain":
                self._report_uncertain(mid)

    def finish_message(self, target, mid, text, failed=False, *, manual=False):
        # Serialize result/child settlement with writers in detached execution processes.
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            msg = self.agent_message(mid)
            if not msg or msg["target_id"] != target:
                raise ValueError("unknown message for recipient")
            if msg["status"] in ("done", "failed"):
                return msg
            if manual and msg["status"] == "running" and self._conn.execute(
                    "SELECT 1 FROM relay_runs WHERE message_id=?", (mid,)).fetchone():
                raise ValueError("Relay runner is tracking this turn")
            if msg["status"] not in ("running", "delivered", "uncertain", "waiting"):
                raise ValueError("message has not been dispatched")
            self._settle(msg, text, failed)
            return self.agent_message(mid)

    def _settle(self, msg, text, failed):
        mid = msg["message_id"]
        if msg["kind"] == "task":
            self._expire_reviews("task_id=?", (mid,))
        if msg["kind"] == "interaction_request" and failed:
            self._expire_reviews("notice_id=? AND state='pending'", (mid,))
        if msg["kind"] in ("task", "wake") and not failed:
            outstanding = self._conn.execute(
                "SELECT 1 FROM agent_messages t LEFT JOIN agent_messages r ON r.reply_for=t.message_id "
                "WHERE t.parent_id=? AND (r.status IS NULL OR r.status NOT IN ('done','failed')) LIMIT 1",
                (mid,)).fetchone()
            if outstanding:
                self._conn.execute("UPDATE agent_messages SET status='waiting',updated_at=? "
                                   "WHERE message_id=?", (_now(), mid))
                return
        self._conn.execute("UPDATE agent_messages SET status=?,error=?,updated_at=? WHERE message_id=?",
                           ("failed" if failed else "done", text if failed else "", _now(), mid))
        if msg["kind"] == "wake" and msg["wake_id"].startswith("team-") and not failed:
            # 仅该订阅的当前回合可留下有界结构化答复，业务操作在协调进程中解析。
            self._conn.execute("UPDATE team_watches SET answer=? WHERE last_mid=? AND agent_id=?",
                               (text if len(text) <= 4096 else "", mid, msg["target_id"]))
        if msg["kind"] == "task":
            self._retire_uncertain_notice(mid)
            self._insert_message(msg["target_id"], msg["source_id"], text, reply=mid)
        elif msg["reply_for"]:
            parent = self.agent_message(msg["reply_for"])["parent_id"]
            if parent:
                task = self.agent_message(parent)
                if task["status"] == "waiting":
                    self._settle(task, text, failed)
