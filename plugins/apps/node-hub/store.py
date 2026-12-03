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
    user_id     TEXT NOT NULL DEFAULT '',
    channel     TEXT NOT NULL DEFAULT '',
    agent_id    TEXT NOT NULL DEFAULT '',
    approval_level TEXT NOT NULL DEFAULT '',
    group_id    TEXT NOT NULL DEFAULT '',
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

CREATE TABLE IF NOT EXISTS groups (
    group_id   TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    session_id TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id TEXT NOT NULL,
    node_id  TEXT NOT NULL,
    position INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, node_id)
);

CREATE TABLE IF NOT EXISTS device_chats (
    node_id       TEXT NOT NULL,
    chat_id       TEXT NOT NULL,
    name          TEXT NOT NULL DEFAULT '',
    session_id    TEXT NOT NULL DEFAULT '',
    user_id       TEXT NOT NULL DEFAULT '',
    channel       TEXT NOT NULL DEFAULT '',
    agent_id      TEXT NOT NULL DEFAULT '',
    status        TEXT NOT NULL DEFAULT '',
    source        TEXT NOT NULL DEFAULT 'chat',
    created_at    TEXT,
    updated_at    TEXT,
    message_count INTEGER NOT NULL DEFAULT 0,
    synced_at     REAL NOT NULL,
    PRIMARY KEY (node_id, chat_id)
);
CREATE INDEX IF NOT EXISTS idx_device_chats
    ON device_chats(node_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS device_messages (
    node_id    TEXT NOT NULL,
    chat_id    TEXT NOT NULL,
    message_id TEXT NOT NULL,
    seq        INTEGER NOT NULL DEFAULT 0,
    role       TEXT NOT NULL DEFAULT '',
    type       TEXT NOT NULL DEFAULT '',
    text       TEXT NOT NULL DEFAULT '',
    created_at TEXT,
    PRIMARY KEY (node_id, chat_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_device_messages
    ON device_messages(node_id, chat_id, seq);

CREATE TABLE IF NOT EXISTS artifact_cache (
    node_id      TEXT NOT NULL,
    chat_id      TEXT NOT NULL DEFAULT '',
    path         TEXT NOT NULL,
    filename     TEXT NOT NULL DEFAULT '',
    content_type TEXT NOT NULL DEFAULT '',
    data         BLOB NOT NULL,
    size         INTEGER NOT NULL DEFAULT 0,
    updated_at   REAL NOT NULL,
    PRIMARY KEY (node_id, chat_id, path)
);
CREATE INDEX IF NOT EXISTS idx_artifact_cache_updated
    ON artifact_cache(updated_at DESC);

CREATE TABLE IF NOT EXISTS device_cron_jobs (
    node_id       TEXT NOT NULL,
    job_id        TEXT NOT NULL,
    name          TEXT NOT NULL DEFAULT '',
    enabled       INTEGER NOT NULL DEFAULT 1,
    schedule_json TEXT NOT NULL DEFAULT '{}',
    spec_json     TEXT NOT NULL DEFAULT '{}',
    synced_at     REAL NOT NULL,
    PRIMARY KEY (node_id, job_id)
);

CREATE TABLE IF NOT EXISTS device_cron_runs (
    node_id TEXT NOT NULL,
    job_id  TEXT NOT NULL,
    run_at  TEXT NOT NULL,
    status  TEXT NOT NULL DEFAULT '',
    error   TEXT NOT NULL DEFAULT '',
    trigger TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (node_id, job_id, run_at)
);
CREATE INDEX IF NOT EXISTS idx_device_cron_runs
    ON device_cron_runs(node_id, run_at DESC);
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
            self._migrate_device_cron_spec()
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
    # Collaboration groups (cloud lead agent + member nodes)
    # ------------------------------------------------------------------
    def create_group(
        self,
        group_id: str,
        name: str,
        session_id: str,
        node_ids: list[str],
    ) -> dict[str, Any]:
        now = _now()
        with self._lock:
            self._conn.execute(
                "INSERT INTO groups (group_id, name, session_id, created_at) "
                "VALUES (?, ?, ?, ?)",
                (group_id, name, session_id, now),
            )
            for position, node_id in enumerate(node_ids):
                self._conn.execute(
                    "INSERT OR IGNORE INTO group_members "
                    "(group_id, node_id, position) VALUES (?, ?, ?)",
                    (group_id, node_id, position),
                )
            self._conn.commit()
        return self.get_group(group_id) or {}

    def get_group(self, group_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM groups WHERE group_id = ?",
                (group_id,),
            ).fetchone()
            if row is None:
                return None
            members = self._conn.execute(
                "SELECT node_id FROM group_members WHERE group_id = ? "
                "ORDER BY position ASC",
                (group_id,),
            ).fetchall()
        return {
            "group_id": row["group_id"],
            "name": row["name"],
            "session_id": row["session_id"],
            "created_at": row["created_at"],
            "node_ids": [member["node_id"] for member in members],
        }

    def list_groups(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT group_id FROM groups ORDER BY created_at ASC",
            ).fetchall()
        return [
            group
            for group in (self.get_group(row["group_id"]) for row in rows)
            if group
        ]

    def delete_group(self, group_id: str) -> bool:
        with self._lock:
            self._conn.execute(
                "DELETE FROM group_members WHERE group_id = ?",
                (group_id,),
            )
            cur = self._conn.execute(
                "DELETE FROM groups WHERE group_id = ?",
                (group_id,),
            )
            self._conn.commit()
        return cur.rowcount > 0

    def update_group(
        self,
        group_id: str,
        name: str,
        node_ids: list[str],
    ) -> dict[str, Any] | None:
        with self._lock:
            self._conn.execute(
                "UPDATE groups SET name = ? WHERE group_id = ?",
                (name, group_id),
            )
            self._conn.execute(
                "DELETE FROM group_members WHERE group_id = ?",
                (group_id,),
            )
            for position, node_id in enumerate(node_ids):
                self._conn.execute(
                    "INSERT OR IGNORE INTO group_members "
                    "(group_id, node_id, position) VALUES (?, ?, ?)",
                    (group_id, node_id, position),
                )
            self._conn.commit()
        return self.get_group(group_id)

    # ------------------------------------------------------------------
    # Tasks
    # ------------------------------------------------------------------
    def create_task(
        self,
        task_id: str,
        node_id: str,
        prompt: str,
        session_id: str = "",
        user_id: str = "",
        channel: str = "",
        agent_id: str = "",
        approval_level: str = "",
        group_id: str = "",
    ) -> dict[str, Any]:
        with self._lock:
            self._conn.execute(
                "INSERT INTO tasks (task_id, node_id, prompt, session_id, "
                "user_id, channel, agent_id, approval_level, group_id, "
                "status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, "
                "'queued', ?)",
                (
                    task_id,
                    node_id,
                    prompt,
                    session_id,
                    user_id,
                    channel,
                    agent_id,
                    approval_level,
                    group_id,
                    _now(),
                ),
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

    # ------------------------------------------------------------------
    # Device mirror (chats / cron uploaded by node agents)
    # ------------------------------------------------------------------
    def delete_device_chat(self, node_id: str, chat_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM device_messages WHERE node_id=? AND chat_id=?",
                (node_id, chat_id),
            )
            self._conn.execute(
                "DELETE FROM device_chats WHERE node_id=? AND chat_id=?",
                (node_id, chat_id),
            )
            self._conn.execute(
                "DELETE FROM artifact_cache WHERE node_id=? AND chat_id=?",
                (node_id, chat_id),
            )
            self._conn.commit()

    def put_artifact_cache(
        self,
        node_id: str,
        chat_id: str,
        path: str,
        filename: str,
        content_type: str,
        data: bytes,
    ) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO artifact_cache (node_id, chat_id, path, filename, "
                "content_type, data, size, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(node_id, chat_id, path) DO UPDATE SET "
                "filename=excluded.filename, content_type=excluded.content_type, "
                "data=excluded.data, size=excluded.size, updated_at=excluded.updated_at",
                (
                    node_id,
                    chat_id or "",
                    path,
                    filename,
                    content_type,
                    sqlite3.Binary(data),
                    len(data),
                    _now(),
                ),
            )
            self._conn.execute(
                "DELETE FROM artifact_cache WHERE rowid IN ("
                "SELECT rowid FROM artifact_cache ORDER BY updated_at DESC "
                "LIMIT -1 OFFSET 400)"
            )
            self._conn.commit()

    def get_artifact_cache(
        self,
        node_id: str,
        chat_id: str,
        path: str,
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM artifact_cache WHERE node_id=? AND chat_id=? "
                "AND path=?",
                (node_id, chat_id or "", path),
            ).fetchone()
        if row is None:
            return None
        return {
            "data": bytes(row["data"]),
            "content_type": row["content_type"] or "application/octet-stream",
            "filename": row["filename"] or path.rsplit("/", 1)[-1],
        }

    def upsert_device_chats(
        self,
        node_id: str,
        chats: list[dict[str, Any]],
    ) -> None:
        now = _now()
        with self._lock:
            for chat in chats:
                chat_id = str(chat.get("id") or "").strip()
                if not chat_id:
                    continue
                self._conn.execute(
                    "INSERT INTO device_chats (node_id, chat_id, name, "
                    "session_id, user_id, channel, agent_id, status, source, "
                    "created_at, updated_at, message_count, synced_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(node_id, chat_id) DO UPDATE SET "
                    "name=excluded.name, session_id=excluded.session_id, "
                    "user_id=excluded.user_id, channel=excluded.channel, "
                    "agent_id=excluded.agent_id, "
                    "status=excluded.status, source=excluded.source, "
                    "created_at=excluded.created_at, "
                    "updated_at=excluded.updated_at, "
                    "synced_at=excluded.synced_at",
                    (
                        node_id,
                        chat_id,
                        str(chat.get("name") or ""),
                        str(chat.get("session_id") or ""),
                        str(chat.get("user_id") or ""),
                        str(chat.get("channel") or ""),
                        str(chat.get("agent_id") or ""),
                        str(chat.get("status") or ""),
                        str(chat.get("source") or "chat"),
                        str(chat.get("created_at") or ""),
                        str(chat.get("updated_at") or ""),
                        int(chat.get("message_count") or 0),
                        now,
                    ),
                )
            self._conn.commit()

    def upsert_device_messages(
        self,
        node_id: str,
        chat_id: str,
        messages: list[dict[str, Any]],
    ) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM device_messages WHERE node_id = ? AND chat_id = ?",
                (node_id, chat_id),
            )
            for index, message in enumerate(messages):
                message_id = str(message.get("id") or f"seq-{index}")
                self._conn.execute(
                    "INSERT OR REPLACE INTO device_messages "
                    "(node_id, chat_id, message_id, seq, role, type, text, "
                    "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        node_id,
                        chat_id,
                        message_id,
                        index,
                        str(message.get("role") or ""),
                        str(message.get("type") or ""),
                        str(message.get("text") or ""),
                        str(message.get("created_at") or ""),
                    ),
                )
            self._conn.execute(
                "UPDATE device_chats SET message_count = ? "
                "WHERE node_id = ? AND chat_id = ?",
                (len(messages), node_id, chat_id),
            )
            self._conn.commit()

    def replace_device_cron(
        self,
        node_id: str,
        jobs: list[dict[str, Any]],
        runs: list[dict[str, Any]],
    ) -> None:
        now = _now()
        with self._lock:
            self._conn.execute(
                "DELETE FROM device_cron_jobs WHERE node_id = ?",
                (node_id,),
            )
            self._conn.execute(
                "DELETE FROM device_cron_runs WHERE node_id = ?",
                (node_id,),
            )
            for job in jobs:
                job_id = str(job.get("id") or "").strip()
                if not job_id:
                    continue
                self._conn.execute(
                    "INSERT OR REPLACE INTO device_cron_jobs "
                    "(node_id, job_id, name, enabled, schedule_json, "
                    "spec_json, synced_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        node_id,
                        job_id,
                        str(job.get("name") or ""),
                        1 if job.get("enabled", True) else 0,
                        json.dumps(job.get("schedule") or {}, ensure_ascii=False),
                        json.dumps(job, ensure_ascii=False),
                        now,
                    ),
                )
            for run in runs:
                job_id = str(run.get("job_id") or "").strip()
                run_at = str(run.get("run_at") or "").strip()
                if not job_id or not run_at:
                    continue
                self._conn.execute(
                    "INSERT OR REPLACE INTO device_cron_runs "
                    "(node_id, job_id, run_at, status, error, trigger) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        node_id,
                        job_id,
                        run_at,
                        str(run.get("status") or ""),
                        str(run.get("error") or ""),
                        str(run.get("trigger") or ""),
                    ),
                )
            self._conn.commit()

    def list_device_chats(
        self,
        node_id: str,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM device_chats WHERE node_id = ? "
                "ORDER BY updated_at DESC LIMIT ?",
                (node_id, limit),
            ).fetchall()
        return [
            {
                "chat_id": row["chat_id"],
                "name": row["name"],
                "session_id": row["session_id"],
                "user_id": row["user_id"],
                "channel": row["channel"],
                "agent_id": row["agent_id"],
                "status": row["status"],
                "source": row["source"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "message_count": row["message_count"],
                "synced_at": row["synced_at"],
            }
            for row in rows
        ]

    def get_device_messages(
        self,
        node_id: str,
        chat_id: str,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM device_messages WHERE node_id = ? AND chat_id = ? "
                "ORDER BY seq ASC LIMIT ?",
                (node_id, chat_id, limit),
            ).fetchall()
        return [
            {
                "id": row["message_id"],
                "role": row["role"],
                "type": row["type"],
                "text": row["text"],
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def get_device_cron(self, node_id: str) -> dict[str, Any]:
        with self._lock:
            jobs = self._conn.execute(
                "SELECT * FROM device_cron_jobs WHERE node_id = ? "
                "ORDER BY name ASC",
                (node_id,),
            ).fetchall()
            runs = self._conn.execute(
                "SELECT * FROM device_cron_runs WHERE node_id = ? "
                "ORDER BY run_at DESC LIMIT 200",
                (node_id,),
            ).fetchall()
        return {
            "jobs": [
                {
                    "id": row["job_id"],
                    "name": row["name"],
                    "enabled": bool(row["enabled"]),
                    "schedule": json.loads(row["schedule_json"] or "{}"),
                    "spec": json.loads(row["spec_json"] or "{}"),
                    "synced_at": row["synced_at"],
                }
                for row in jobs
            ],
            "runs": [
                {
                    "job_id": row["job_id"],
                    "run_at": row["run_at"],
                    "status": row["status"],
                    "error": row["error"],
                    "trigger": row["trigger"],
                }
                for row in runs
            ],
        }

    def prune_device_data(self, days: int = 90) -> int:
        from datetime import date, timedelta

        cutoff = (date.today() - timedelta(days=max(1, int(days)))).isoformat()
        with self._lock:
            self._conn.execute(
                "DELETE FROM device_messages WHERE EXISTS ("
                "SELECT 1 FROM device_chats c WHERE "
                "c.node_id = device_messages.node_id AND "
                "c.chat_id = device_messages.chat_id AND "
                "substr(c.updated_at, 1, 10) < ?)",
                (cutoff,),
            )
            chats = self._conn.execute(
                "DELETE FROM device_chats WHERE substr(updated_at, 1, 10) < ?",
                (cutoff,),
            ).rowcount
            self._conn.execute(
                "DELETE FROM device_cron_runs WHERE substr(run_at, 1, 10) < ?",
                (cutoff,),
            )
            self._conn.commit()
        return int(chats)

    def _migrate_device_cron_spec(self) -> None:
        columns = {
            row["name"]
            for row in self._conn.execute(
                "PRAGMA table_info(device_cron_jobs)",
            ).fetchall()
        }
        if "spec_json" not in columns:
            self._conn.execute(
                "ALTER TABLE device_cron_jobs ADD COLUMN "
                "spec_json TEXT NOT NULL DEFAULT '{}'",
            )
        task_columns = {
            row["name"]
            for row in self._conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        if "user_id" not in task_columns:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN user_id TEXT NOT NULL DEFAULT ''",
            )
        if "channel" not in task_columns:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN channel TEXT NOT NULL DEFAULT ''",
            )
        if "agent_id" not in task_columns:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN "
                "agent_id TEXT NOT NULL DEFAULT ''",
            )
        if "approval_level" not in task_columns:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN "
                "approval_level TEXT NOT NULL DEFAULT ''",
            )
        if "group_id" not in task_columns:
            self._conn.execute(
                "ALTER TABLE tasks ADD COLUMN "
                "group_id TEXT NOT NULL DEFAULT ''",
            )
        chat_columns = {
            row["name"]
            for row in self._conn.execute(
                "PRAGMA table_info(device_chats)",
            ).fetchall()
        }
        if "user_id" not in chat_columns:
            self._conn.execute(
                "ALTER TABLE device_chats ADD COLUMN "
                "user_id TEXT NOT NULL DEFAULT ''",
            )
        if "source" not in chat_columns:
            self._conn.execute(
                "ALTER TABLE device_chats ADD COLUMN "
                "source TEXT NOT NULL DEFAULT 'chat'",
            )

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
        "user_id": row["user_id"],
        "channel": row["channel"],
        "agent_id": row["agent_id"],
        "approval_level": row["approval_level"],
        "group_id": row["group_id"],
        "status": row["status"],
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "result": row["result"],
        "error": row["error"],
    }
