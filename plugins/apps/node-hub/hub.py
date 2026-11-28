# -*- coding: utf-8 -*-
"""WebSocket hub that routes tasks to remote QwenPaw nodes.

The hub never listens on the node side.  Each remote computer keeps an
*outbound* WebSocket to the hub, which means a node behind NAT only needs an
outbound connection (Tailscale or any reverse proxy) and never exposes its
local QwenPaw port.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import secrets
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from store import Store, default_db_path

logger = logging.getLogger(__name__)

# A node that disappears is only failed after this grace period, so a short
# network blip or a hub restart does not destroy a running task.
OFFLINE_GRACE_SECONDS = 20.0
# Frames must arrive at least this often (the node agent sends a heartbeat
# every 15 s); otherwise the socket is considered dead.
FRAME_TIMEOUT_SECONDS = 60.0

_TERMINAL = {"done", "failed", "cancelled"}


def hash_token(token: str) -> str:
    """Return the stable digest stored in the database."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def new_token() -> str:
    """Generate a node token (shown to the user exactly once)."""
    return secrets.token_urlsafe(32)


@dataclass
class _Connection:
    websocket: Any
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class NodeHub:
    """Owns live node connections, task routing and UI fan-out."""

    def __init__(self, store: Store) -> None:
        self.store = store
        self._connections: dict[str, _Connection] = {}
        self._subscribers: set[asyncio.Queue] = set()
        self._waiters: dict[str, list[asyncio.Future]] = {}
        self._offline_timers: dict[str, asyncio.Task] = {}

    # ------------------------------------------------------------------
    # Node authentication / presence
    # ------------------------------------------------------------------
    def authorize(self, node_id: str, token: str) -> bool:
        """Validate a node token without timing leaks."""
        node = self.store.get_node(node_id)
        if node is None or not token:
            return False
        return hmac.compare_digest(node["token_hash"], hash_token(token))

    def is_online(self, node_id: str) -> bool:
        return node_id in self._connections

    def node_view(self, node_id: str) -> dict[str, Any]:
        """Public projection used by the HTTP API and tools."""
        return self._node_view(node_id)

    def resolve_node(self, value: str) -> str | None:
        """Resolve a node id, exact name or unique id prefix."""
        value = (value or "").strip()
        if not value:
            return None
        nodes = self.store.list_nodes()
        for node in nodes:
            if node["node_id"] == value:
                return node["node_id"]
        lowered = value.lower()
        for node in nodes:
            if node["name"].lower() == lowered:
                return node["node_id"]
        matches = [node for node in nodes if node["node_id"].startswith(value)]
        if len(matches) == 1:
            return matches[0]["node_id"]
        return None

    def online_nodes(self) -> list[str]:
        return sorted(self._connections)

    async def attach(self, node_id: str, websocket: Any) -> None:
        """Register a live socket, replacing any previous one."""
        old = self._connections.get(node_id)
        if old is not None:
            logger.info("Node %s reconnected; closing previous socket", node_id)
            await self._close_quietly(old.websocket)

        self._connections[node_id] = _Connection(websocket)
        timer = self._offline_timers.pop(node_id, None)
        if timer is not None:
            timer.cancel()

        self.store.touch_node(node_id, status="online")
        logger.info("Node connected: %s", node_id)
        await self._publish({"type": "node", "node": self._node_view(node_id)})
        await self._flush_queue(node_id)

    async def detach(self, node_id: str, websocket: Any) -> None:
        """Drop a socket and schedule failure of its unfinished tasks."""
        current = self._connections.get(node_id)
        if current is None or current.websocket is not websocket:
            return
        self._connections.pop(node_id, None)
        self.store.touch_node(node_id, status="offline")
        logger.info("Node disconnected: %s", node_id)
        await self._publish({"type": "node", "node": self._node_view(node_id)})
        self._schedule_offline_failure(node_id)

    def _schedule_offline_failure(self, node_id: str) -> None:
        previous = self._offline_timers.pop(node_id, None)
        if previous is not None:
            previous.cancel()
        self._offline_timers[node_id] = asyncio.create_task(
            self._fail_if_still_offline(node_id),
        )

    async def _fail_if_still_offline(self, node_id: str) -> None:
        try:
            await asyncio.sleep(OFFLINE_GRACE_SECONDS)
        except asyncio.CancelledError:
            return
        self._offline_timers.pop(node_id, None)
        if self.is_online(node_id):
            return
        for task in self.store.list_active_tasks(node_id):
            if task["status"] == "queued":
                continue
            updated = self.store.finish_task(
                task["task_id"],
                "failed",
                error="节点在任务执行期间离线",
            )
            logger.warning(
                "Task %s failed: node %s went offline",
                task["task_id"],
                node_id,
            )
            self._publish_task(updated)
            self._resolve(task["task_id"], updated)

    # ------------------------------------------------------------------
    # Task lifecycle
    # ------------------------------------------------------------------
    async def dispatch(
        self,
        node_id: str,
        prompt: str,
        session_id: str = "",
    ) -> dict[str, Any]:
        """Create a task and push it to the node when it is online."""
        task_id = "t-" + uuid.uuid4().hex[:12]
        task = self.store.create_task(
            task_id=task_id,
            node_id=node_id,
            prompt=prompt,
            session_id=session_id,
        )
        self._publish_task(task)
        await self._deliver(task)
        return self.store.get_task(task_id) or task

    async def _deliver(self, task: dict[str, Any]) -> None:
        if not self.is_online(task["node_id"]):
            logger.info(
                "Task %s queued: node %s is offline",
                task["task_id"],
                task["node_id"],
            )
            return
        sent = await self._send(
            task["node_id"],
            {
                "type": "task",
                "task_id": task["task_id"],
                "prompt": task["prompt"],
                "session_id": task["session_id"],
                "created_at": task["created_at"],
            },
        )
        if sent:
            updated = self.store.update_task(task["task_id"], status="sent")
            self._publish_task(updated)

    async def _flush_queue(self, node_id: str) -> None:
        """Re-deliver tasks that were queued while the node was away."""
        for task in self.store.list_active_tasks(node_id):
            if task["status"] != "queued":
                continue
            await self._deliver(task)

    async def cancel(self, task_id: str) -> bool:
        task = self.store.get_task(task_id)
        if task is None or task["status"] in _TERMINAL:
            return False
        if self.is_online(task["node_id"]):
            await self._send(
                task["node_id"],
                {"type": "cancel", "task_id": task_id},
            )
        updated = self.store.finish_task(
            task_id,
            "cancelled",
            error="已取消",
        )
        self._publish_task(updated)
        self._resolve(task_id, updated)
        return True

    async def handle_frame(self, node_id: str, raw: str) -> None:
        """Process one JSON frame sent by a node."""
        try:
            frame = json.loads(raw)
        except ValueError:
            logger.warning("Node %s sent invalid JSON", node_id)
            return
        if not isinstance(frame, dict):
            return

        kind = frame.get("type")
        if kind == "hello":
            self.store.touch_node(
                node_id,
                status="online",
                name=str(frame.get("name") or "")[:80] or None,
                caps=frame.get("caps") if isinstance(frame.get("caps"), dict) else None,
            )
            await self._publish(
                {"type": "node", "node": self._node_view(node_id)},
            )
            await self._flush_queue(node_id)
            return

        if kind == "heartbeat":
            self.store.touch_node(node_id, status="online")
            return

        task_id = str(frame.get("task_id") or "")
        if not task_id:
            return

        # A node may only report on its own tasks.
        task = self.store.get_task(task_id)
        if task is None or task["node_id"] != node_id:
            logger.warning(
                "Node %s sent a frame for unknown task %s",
                node_id,
                task_id,
            )
            return

        if kind == "task_started":
            updated = self.store.update_task(
                task_id,
                status="running",
                started_at=time.time(),
            )
            if updated is not None:
                self._publish_task(updated)
            return

        if kind == "event":
            data = frame.get("data")
            if not isinstance(data, dict):
                data = {"raw": data}
            event_id = self.store.add_event(task_id, "event", data)
            await self._publish(
                {
                    "type": "event",
                    "task_id": task_id,
                    "event_id": event_id,
                    "data": data,
                },
            )
            return

        if kind == "approval":
            data = frame.get("data")
            if not isinstance(data, dict):
                data = {"raw": data}
            self.store.add_event(task_id, "approval", data)
            await self._publish(
                {"type": "approval", "task_id": task_id, "data": data},
            )
            return

        if kind == "done":
            status = "done" if frame.get("status") == "ok" else "failed"
            updated = self.store.finish_task(
                task_id,
                status,
                result=str(frame.get("text") or ""),
                error=str(frame.get("error") or ""),
            )
            if updated is None:
                return
            self._publish_task(updated)
            self._resolve(task_id, updated)
            logger.info("Task %s finished with status %s", task_id, status)

    # ------------------------------------------------------------------
    # Transport helpers
    # ------------------------------------------------------------------
    async def _send(self, node_id: str, payload: dict[str, Any]) -> bool:
        conn = self._connections.get(node_id)
        if conn is None:
            return False
        try:
            async with conn.lock:
                await conn.websocket.send_text(
                    json.dumps(payload, ensure_ascii=False),
                )
            return True
        except Exception as exc:  # noqa: BLE001 - socket failures are expected
            logger.warning("Failed to send frame to node %s: %s", node_id, exc)
            return False

    @staticmethod
    async def _close_quietly(websocket: Any) -> None:
        try:
            await websocket.close()
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------
    # UI fan-out
    # ------------------------------------------------------------------
    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=500)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        self._subscribers.discard(queue)

    async def _publish(self, event: dict[str, Any]) -> None:
        for queue in tuple(self._subscribers):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                # Slow browser: drop the oldest frame instead of stalling
                # every other subscriber.
                try:
                    queue.get_nowait()
                    queue.put_nowait(event)
                except (asyncio.QueueEmpty, asyncio.QueueFull):
                    pass

    def _publish_task(self, task: dict[str, Any] | None) -> None:
        if task is not None:
            self._publish_nowait({"type": "task", "task": task})

    def _publish_nowait(self, event: dict[str, Any]) -> None:
        for queue in tuple(self._subscribers):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                pass

    # ------------------------------------------------------------------
    # Waiting / snapshots
    # ------------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        nodes = [self._node_view(node["node_id"]) for node in self.store.list_nodes()]
        return {
            "type": "snapshot",
            "nodes": nodes,
            "tasks": self.store.list_tasks(50),
            "server_time": time.time(),
        }

    async def wait_task(
        self,
        task_id: str,
        timeout: float,
    ) -> dict[str, Any] | None:
        """Wait for a task to finish; ``None`` means it is still running."""
        task = self.store.get_task(task_id)
        if task is None:
            return None
        if task["status"] in _TERMINAL:
            return task

        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        waiters = self._waiters.setdefault(task_id, [])
        waiters.append(future)
        try:
            await asyncio.wait_for(future, timeout=max(1.0, timeout))
        except asyncio.TimeoutError:
            return None
        finally:
            waiters.remove(future)
            if not waiters:
                self._waiters.pop(task_id, None)
        return self.store.get_task(task_id)

    def _resolve(self, task_id: str, task: dict[str, Any] | None) -> None:
        for future in self._waiters.get(task_id, []):
            if not future.done():
                future.set_result(task)

    def _node_view(self, node_id: str) -> dict[str, Any]:
        node = self.store.get_node(node_id) or {
            "node_id": node_id,
            "name": node_id,
            "caps": {},
            "last_seen": None,
            "created_at": None,
        }
        return {
            "node_id": node["node_id"],
            "name": node["name"],
            "online": self.is_online(node["node_id"]),
            "caps": node.get("caps") or {},
            "last_seen": node.get("last_seen"),
            "created_at": node.get("created_at"),
        }


# ----------------------------------------------------------------------
# Process-wide singleton
# ----------------------------------------------------------------------
_hub: NodeHub | None = None
_hub_lock = asyncio.Lock()


def get_hub() -> NodeHub:
    """Return the hub bound to this process, creating it on first use."""
    global _hub
    if _hub is None:
        _hub = NodeHub(Store(default_db_path()))
    return _hub


async def get_hub_async() -> NodeHub:
    """Async accessor that avoids racing two first-time constructions."""
    async with _hub_lock:
        return get_hub()


def reset_hub() -> None:
    """Test helper: drop the singleton and close its database."""
    global _hub
    if _hub is not None:
        try:
            _hub.store.close()
        except Exception:  # noqa: BLE001
            pass
    _hub = None


def close_hub() -> None:
    """Close the hub database when the host shuts down."""
    reset_hub()
