"""SQLite 调度存储：只存 superagent/worker 关系、事件收件箱与游标，不存对话副本。"""
import json
import os
import sqlite3
import threading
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
            ("workflow", "ALTER TABLE tickets ADD COLUMN workflow TEXT NOT NULL DEFAULT ''"),
            ("instructions", "ALTER TABLE tickets ADD COLUMN instructions TEXT NOT NULL DEFAULT ''"),
            ("dispatch_policy", "ALTER TABLE tickets ADD COLUMN dispatch_policy TEXT NOT NULL DEFAULT 'manual'"),
            ("dispatch_attempts", "ALTER TABLE tickets ADD COLUMN dispatch_attempts INTEGER NOT NULL DEFAULT 0"),
            ("last_dispatched_at", "ALTER TABLE tickets ADD COLUMN last_dispatched_at TEXT"),
        ):
            if ticket_cols and col not in ticket_cols:
                self._conn.execute(ddl)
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
        return out

    def create_ticket(self, ticket_id: str, super_id: str, title: str, kind: str,
                      summary: str, source: str, requester: str, cwd: str,
                      priority: int = 0, external_refs: list | None = None,
                      deliverables: list | None = None, status: str = "open",
                      origin_thread_id: str = "", workflow: str = "",
                      instructions: str = "", dispatch_policy: str = "manual") -> dict:
        now = _now()
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO tickets (ticket_id,super_id,title,kind,status,priority,summary,"
                "source,requester,cwd,external_refs,deliverables,open_question,waiting_on,"
                "active_worker_id,origin_thread_id,workflow,instructions,dispatch_policy,"
                "dispatch_attempts,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'','','',?,?,?,?,0,?,?)",
                (ticket_id, super_id, title, kind, status, int(priority), summary, source,
                 requester, cwd, json.dumps(external_refs or [], ensure_ascii=False),
                 json.dumps(deliverables or [], ensure_ascii=False), origin_thread_id or "",
                 workflow or "", instructions or "", dispatch_policy or "manual", now, now))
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

    def update_ticket(self, ticket_id: str, **fields) -> None:
        allowed = {"title", "kind", "status", "priority", "summary", "source", "requester",
                   "cwd", "external_refs", "deliverables", "open_question", "waiting_on",
                   "active_worker_id", "closed_at", "origin_thread_id", "workflow",
                   "instructions", "dispatch_policy", "dispatch_attempts",
                   "last_dispatched_at"}
        sets, vals = [], []
        for k, v in fields.items():
            if k not in allowed:
                continue
            if k in ("external_refs", "deliverables") and not isinstance(v, str):
                v = json.dumps(v or [], ensure_ascii=False)
            sets.append(f"{k}=?")
            vals.append(v)
        if not sets:
            return
        sets.append("updated_at=?")
        vals.append(_now())
        vals.append(ticket_id)
        with self._lock, self._conn:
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
