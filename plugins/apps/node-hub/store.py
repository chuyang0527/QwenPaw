# -*- coding: utf-8 -*-
"""SQLite persistence for Node Hub nodes, tasks and task events.

The hub keeps one small SQLite file under ``<WORKING_DIR>/node-hub``.  All
methods are synchronous and guarded by a process-wide lock: the workload is a
handful of rows per task, so the extra thread hop would cost more than it
saves.  Callers that need to avoid blocking the event loop for large reads
(``list_events``) can wrap the call in ``asyncio.to_thread``.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from qwenpaw.constant import WORKING_DIR

_SCHEMA = """
CREATE TABLE IF NOT EXISTS nodes (
    node_id     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    token_hash  TEXT NOT NULL,
    caps        TEXT NOT NULL DEFAULT '{}',
    created_at  REAL NOT NULL,
    last_seen   REAL,
    status      TEXT NOT NULL DEFAULT 'offline'
);

CREATE TABLE IF NOT EXISTS tasks (
    task_id     TEXT PRIMARY KEY,
    node_id     TEXT NOT NULL,
    prompt      TEXT NOT NULL,
    session_id  TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'queued',
    created_at  REAL NOT NULL,
    started_at  REAL,
    finished_at REAL,
    result      TEXT NOT NULL DEFAULT '',
    error       TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_tasks_node ON tasks(node_id, status);
CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at DESC);

CREATE TABLE IF NOT EXISTS events (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id  TEXT NOT NULL,
    ts       REAL NOT NULL,
    kind     TEXT NOT NULL,
    payload  TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id, id);
"""

# Columns that ``update_task`` is allowed to touch.  Keeping this explicit
# prevents an accidental ``update_task(task_id, node_id=...)`` from
# re-assigning a task to another machine.
_TASK_FIELDS = {
    "status",
    "started_at",
    "finished_at",
    "result",
    "error",
}

_TERMINAL_STATUSES = {"done", "failed", "cancelled"}


def default_db_path() -> Path:
    """Return the hub database path, honouring ``QWENPAW_NODE_HUB_DB``."""
    override = os.environ.get("QWENPAW_NODE_HUB_DB", "").strip()
    if override:
        return Path(override).expanduser()
    return Path(WORKING_DIR) / "node-hub" / "node-hub.db"


def _now() -> float:
    return time.time()


class Store:
    """Thread-safe SQLite wrapper for the Node Hub."""

    def __init__(self, db_path: Path | str | None = None) -> None:
        self.path = Path(db_path) if db_path else default_db_path()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.path),
            check_same_thread=False,
            timeout=15.0,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.executescript(_SCHEMA)
            self._conn.commit()

    # ------------------------------------------------------------------
    # Nodes
    # ------------------------------------------------------------------
    def create_node(
        self,
        node_id: str,
        name: str,
        token_hash: str,
        caps: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Insert a node; raises ``sqlite3.IntegrityError`` on duplicates."""
        with self._lock:
            self._conn.execute(
                "INSERT INTO nodes (node_id, name, token_hash, caps, "
                "created_at, status) VALUES (?, ?, ?, ?, ?, 'offline')",
                (
                    node_id,
                    name,
                    token_hash,
                    json.dumps(caps or {}, ensure_ascii=False),
                    _now(),
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM nodes WHERE node_id = ?",
                (node_id,),
            ).fetchone()
        return _node_row(row)

    def get_node(self, node_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM nodes WHERE node_id = ?",
                (node_id,),
            ).fetchone()
        return _node_row(row) if row else None

    def list_nodes(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM nodes ORDER BY created_at ASC",
            ).fetchall()
        return [_node_row(row) for row in rows]

    def delete_node(self, node_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM nodes WHERE node_id = ?",
                (node_id,),
            )
            self._conn.commit()
        return cur.rowcount > 0

    def rotate_token(self, node_id: str, token_hash: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE nodes SET token_hash = ? WHERE node_id = ?",
                (token_hash, node_id),
            )
            self._conn.commit()
        return cur.rowcount > 0

    def touch_node(
        self,
        node_id: str,
        *,
        status: str | None = None,
        name: str | None = None,
        caps: dict[str, Any] | None = None,
    ) -> None:
        """Update liveness / identity fields for a node."""
        sets = ["last_seen = ?"]
        args: list[Any] = [_now()]
        if status is not None:
            sets.append("status = ?")
            args.append(status)
        if name:
            sets.append("name = ?")
            args.append(name)
        if caps is not None:
            sets.append("caps = ?")
            args.append(json.dumps(caps, ensure_ascii=False))
        args.append(node_id)
        with self._lock:
            self._conn.execute(
                f"UPDATE nodes SET {', '.join(sets)} WHERE node_id = ?",
                args,
            )
            self._conn.commit()

    def mark_all_offline(self) -> None:
        with self._lock:
            self._conn.execute("UPDATE nodes SET status = 'offline'")
            self._conn.commit()

    def fail_interrupted(self, reason: str) -> int:
        """Fail tasks that were in flight when the hub process stopped."""
        with self._lock:
            cur = self._conn.execute(
                "UPDATE tasks SET status = 'failed', error = ?, "
                "finished_at = ? WHERE status IN ('sent', 'running')",
                (reason, _now()),
            )
            self._conn.commit()
        return cur.rowcount

    # ------------------------------------------------------------------
    # Tasks
    # ------------------------------------------------------------------
    def create_task(
        self,
        task_id: str,
        node_id: str,
        prompt: str,
        session_id: str = "",
    ) -> dict[str, Any]:
        with self._lock:
            self._conn.execute(
                "INSERT INTO tasks (task_id, node_id, prompt, session_id, "
                "status, created_at) VALUES (?, ?, ?, ?, 'queued', ?)",
                (task_id, node_id, prompt, session_id, _now()),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
        return _task_row(row)

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
        return _task_row(row) if row else None

    def list_tasks(self, limit: int = 50) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [_task_row(row) for row in rows]

    def list_active_tasks(self, node_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE node_id = ? AND status IN "
                "('queued', 'sent', 'running') ORDER BY created_at ASC",
                (node_id,),
            ).fetchall()
        return [_task_row(row) for row in rows]

    def update_task(self, task_id: str, **fields: Any) -> dict[str, Any] | None:
        unknown = set(fields) - _TASK_FIELDS
        if unknown:
            raise ValueError(f"Unsupported task fields: {sorted(unknown)}")
        if not fields:
            return self.get_task(task_id)
        sets = ", ".join(f"{key} = ?" for key in fields)
        with self._lock:
            self._conn.execute(
                f"UPDATE tasks SET {sets} WHERE task_id = ?",
                [*fields.values(), task_id],
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
        return _task_row(row) if row else None

    def finish_task(
        self,
        task_id: str,
        status: str,
        *,
        result: str = "",
        error: str = "",
    ) -> dict[str, Any] | None:
        """Finalise a task unless it already reached a terminal state."""
        current = self.get_task(task_id)
        if current is None:
            return None
        if current["status"] in _TERMINAL_STATUSES:
            return current
        return self.update_task(
            task_id,
            status=status,
            result=result,
            error=error,
            finished_at=_now(),
        )

    # ------------------------------------------------------------------
    # Events
    # ------------------------------------------------------------------
    def add_event(
        self,
        task_id: str,
        kind: str,
        payload: dict[str, Any],
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO events (task_id, ts, kind, payload) "
                "VALUES (?, ?, ?, ?)",
                (
                    task_id,
                    _now(),
                    kind,
                    json.dumps(payload, ensure_ascii=False, default=str),
                ),
            )
            self._conn.commit()
            return int(cur.lastrowid or 0)

    def list_events(
        self,
        task_id: str,
        after: int = 0,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 5000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, task_id, ts, kind, payload FROM events "
                "WHERE task_id = ? AND id > ? ORDER BY id ASC LIMIT ?",
                (task_id, int(after), limit),
            ).fetchall()
        events = []
        for row in rows:
            try:
                payload = json.loads(row["payload"])
            except ValueError:
                payload = {"raw": row["payload"]}
            events.append(
                {
                    "id": row["id"],
                    "task_id": row["task_id"],
                    "ts": row["ts"],
                    "kind": row["kind"],
                    "payload": payload,
                },
            )
        return events

    def prune(self, days: int = 7) -> int:
        """Drop events older than *days*; tasks are kept for audit."""
        cutoff = _now() - days * 86400
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM events WHERE ts < ?",
                (cutoff,),
            )
            self._conn.commit()
        return cur.rowcount

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def _node_row(row: sqlite3.Row) -> dict[str, Any]:
    try:
        caps = json.loads(row["caps"] or "{}")
    except ValueError:
        caps = {}
    return {
        "node_id": row["node_id"],
        "name": row["name"],
        "token_hash": row["token_hash"],
        "caps": caps,
        "created_at": row["created_at"],
        "last_seen": row["last_seen"],
        "status": row["status"],
    }


def _task_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "task_id": row["task_id"],
        "node_id": row["node_id"],
        "prompt": row["prompt"],
        "session_id": row["session_id"],
        "status": row["status"],
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "result": row["result"],
        "error": row["error"],
    }
