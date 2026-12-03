# -*- coding: utf-8 -*-
"""WebSocket hub that routes tasks to remote QwenPaw nodes.

The hub never listens on the node side.  Each remote computer keeps an
*outbound* WebSocket to the hub, which means a node behind NAT only needs an
outbound connection (Tailscale or any reverse proxy) and never exposes its
local QwenPaw port.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import mimetypes
import os
import platform
import re
import secrets
import socket
import time
import uuid
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import httpx

from store import Store, default_db_path
from weknora import (
    WeKnoraError,
    agent_prompt,
    load_config as load_weknora_config,
    resolve_mode,
    upload_artifact as upload_to_weknora,
)

logger = logging.getLogger(__name__)

# A node that disappears is only failed after this grace period, so a short
# network blip or a hub restart does not destroy a running task.
OFFLINE_GRACE_SECONDS = 20.0
# Frames must arrive at least this often (the node agent sends a heartbeat
# every 15 s); otherwise the socket is considered dead.
FRAME_TIMEOUT_SECONDS = 60.0
# How often a locally-executed task checks for tool approvals.
APPROVAL_POLL_SECONDS = 4.0
# Artifact relay limits (the hub forwards files from the owning device).
ARTIFACT_TIMEOUT_SECONDS = 60.0
MAX_ARTIFACT_BYTES = 25 * 1024 * 1024
CRON_TIMEOUT_SECONDS = 30.0

# The hub's own QwenPaw is always reachable from the hub process, so it is
# exposed as a synthetic node instead of requiring a second agent process.
LOCAL_NODE_ID = "cloud"
LOCAL_NODE_NAME = "云端（本机）"
_LOCAL_ALIASES = {
    LOCAL_NODE_ID,
    LOCAL_NODE_NAME,
    "local",
    "hub",
    "云端",
    "本机",
}
LOCAL_AGENT_ENV = "NODE_HUB_LOCAL_AGENT"
LOCAL_TOKEN_ENV = "NODE_HUB_LOCAL_TOKEN"
LOCAL_AUTO_APPROVE_ENV = "NODE_HUB_LOCAL_AUTO_APPROVE"

_TERMINAL = {"done", "failed", "cancelled"}
_ARTIFACT_EXTENSIONS = (
    "html?|md|markdown|pdf|png|jpe?g|gif|webp|svg|csv|xlsx?|docx?|pptx?|"
    "txt|zip|tar|gz|tgz|mp4|webm|mov|mp3|wav|m4a"
)
_ARTIFACT_PATH_RE = re.compile(
    r"(?<![\w:/])([A-Za-z0-9_.\\\-\u4e00-\u9fa5/]+\."
    r"(?:" + _ARTIFACT_EXTENSIONS + r"))",
    re.IGNORECASE,
)


def _artifact_paths(text: str, limit: int = 20) -> list[str]:
    found: list[str] = []
    seen: set[str] = set()
    for match in _ARTIFACT_PATH_RE.finditer(text or ""):
        path = match.group(1).strip().strip("`'\"")
        if not path or path in seen or ".." in path:
            continue
        if re.match(r"^[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+/", path):
            continue
        seen.add(path)
        found.append(path)
        if len(found) >= limit:
            break
    return found


def hash_token(token: str) -> str:
    """Return the stable digest stored in the database."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def new_token() -> str:
    """Generate a node token (shown to the user exactly once)."""
    return secrets.token_urlsafe(32)


def _local_caps() -> dict[str, Any]:
    try:
        from qwenpaw.__version__ import __version__
    except Exception:  # noqa: BLE001 - version is decorative
        __version__ = ""
    return {
        "hostname": socket.gethostname(),
        "platform": f"{platform.system()}-{platform.release()}-{platform.machine()}",
        "agent_id": os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default",
        "version": __version__,
        "role": "hub",
    }


def _local_base_url() -> str:
    """Loopback endpoint of the QwenPaw instance hosting this plugin."""
    port = (os.environ.get("QWENPAW_INTERNAL_HOST_API_PORT") or "").strip()
    if not port:
        try:
            from qwenpaw.config.utils import read_last_api

            api = read_last_api()
            if api:
                port = str(api[1])
        except Exception:  # noqa: BLE001 - best-effort discovery
            port = ""
    return f"http://127.0.0.1:{port or 8088}"


def _local_headers(agent: str) -> dict[str, str]:
    headers = {"Content-Type": "application/json", "X-Agent-Id": agent}
    runtime_token = os.environ.get("QWENPAW_RUNTIME_INTERNAL_TOKEN", "")
    if runtime_token:
        headers["X-QwenPaw-Runtime-Token"] = runtime_token
    local_token = os.environ.get(LOCAL_TOKEN_ENV, "").strip()
    if local_token:
        headers["Authorization"] = "Bearer " + local_token
    return headers


def _assistant_text(data: dict[str, Any]) -> str:
    """Extract the latest full assistant text from one console SSE event."""
    messages: list[Any] = []
    output = data.get("output")
    if isinstance(output, list):
        messages.extend(output)
    if isinstance(data.get("content"), list):
        messages.insert(
            0,
            {
                "role": data.get("role"),
                "content": data["content"],
            },
        )
    lines: list[str] = []
    for message in messages:
        if not isinstance(message, dict) or message.get("role") != "assistant":
            continue
        for block in message.get("content") or []:
            if isinstance(block, dict) and block.get("type") == "text":
                text = block.get("text")
                if text:
                    lines.append(str(text))
    return "\n".join(lines).strip()


def _reply_failed(reply: str) -> bool:
    """Best-effort detection of an agent reply that reports a failure."""
    text = (reply or "").strip()
    if not text:
        return True
    lowered = text.lower()
    markers = ("失败", "无法", "未找到", "没有找到", "不存在", "not found", "failed")
    return any(marker in lowered for marker in markers)


def _is_absolute_artifact_path(path: str) -> bool:
    normalized = path.replace("\\", "/")
    return normalized.startswith(("/", "~")) or bool(
        re.match(r"^[A-Za-z]:/", normalized),
    )


def _artifact_url(base: str, path: str, root: str = "project") -> str:
    normalized = path.replace("\\", "/")
    if _is_absolute_artifact_path(normalized):
        return (
            base
            + "/api/files/preview/"
            + quote(normalized.lstrip("/"), safe="/:")
        )
    return (
        base
        + "/api/workspace/file-download?path="
        + quote(normalized, safe="")
        + "&root="
        + root
    )


def _artifact_filename(path: str) -> str:
    return path.replace("\\", "/").rstrip("/").split("/")[-1] or "artifact"


def _json_or_text(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return response.text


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
        self._local_tasks: dict[str, asyncio.Task] = {}
        self._artifact_waiters: dict[str, asyncio.Future] = {}
        self._cron_waiters: dict[str, asyncio.Future] = {}
        self._chat_action_waiters: dict[str, asyncio.Future] = {}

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
        return node_id == LOCAL_NODE_ID or node_id in self._connections

    def node_view(self, node_id: str) -> dict[str, Any]:
        """Public projection used by the HTTP API and tools."""
        return self._node_view(node_id)

    def node_views(self) -> list[dict[str, Any]]:
        """Every dispatch target, with the always-on local hub first."""
        views = [self._node_view(LOCAL_NODE_ID)]
        views.extend(
            self._node_view(node["node_id"]) for node in self.store.list_nodes()
        )
        return views

    def resolve_node(self, value: str) -> str | None:
        """Resolve a node id, exact name or unique id prefix."""
        value = (value or "").strip()
        if not value:
            return None
        if value.lower() in _LOCAL_ALIASES:
            return LOCAL_NODE_ID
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

    def group_prompt(self, group_id: str, prompt: str) -> str | None:
        """Wrap a user task with the group's lead-agent instructions."""
        group = self.store.get_group(group_id)
        if group is None:
            return None
        members = []
        for node_id in group["node_ids"]:
            node = self.store.get_node(node_id)
            name = node["name"] if node else node_id
            members.append(f"- {node_id}（{name}）")
        listing = "\n".join(members) or "- （暂无成员）"
        return (
            f"【多端协作群组：{group['name']}】\n"
            "你是这个群组的主 Agent，运行在云端，负责接收用户任务、拆解并协调成员执行。\n"
            "可用成员节点（作为 dispatch_node_task 的 node 参数）：\n"
            f"{listing}\n\n"
            "规则：\n"
            "1. 能自己完成的就直接完成，不必强行派发；\n"
            "2. 需要成员执行时，用 dispatch_node_task 派给最合适的成员，"
            "把路径、目标和约束写清楚；\n"
            "3. 多个成员可以并行时，先分别派发，再汇总结果；\n"
            "4. 最后用中文汇总：每个成员做了什么、成功还是失败、关键结果；\n"
            "5. 只使用上面列出的成员节点。\n\n"
            f"用户任务：\n{prompt}"
        )

    def online_nodes(self) -> list[str]:
        return sorted({LOCAL_NODE_ID, *self._connections})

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
        *,
        user_id: str = "",
        channel: str = "",
        agent_id: str = "",
        approval_level: str = "",
        group_id: str = "",
    ) -> dict[str, Any]:
        """Create a task and run it locally or push it to a remote node."""
        task_id = "t-" + uuid.uuid4().hex[:12]
        task = self.store.create_task(
            task_id=task_id,
            node_id=node_id,
            prompt=prompt,
            session_id=session_id,
            user_id=user_id,
            channel=channel,
            agent_id=agent_id,
            approval_level=approval_level,
            group_id=group_id,
        )
        self._publish_task(task)
        if node_id == LOCAL_NODE_ID:
            # One run per chat: a message sent while the chat is busy waits
            # as a normal queued task instead of colliding with the runner.
            if session_id and self._local_session_busy(session_id):
                return task
            self._start_local(task)
            return self.store.get_task(task_id) or task
        await self._deliver(task)
        return self.store.get_task(task_id) or task

    def _local_session_busy(self, session_id: str) -> bool:
        for task in self.store.list_active_tasks(LOCAL_NODE_ID):
            if (
                task["session_id"] == session_id
                and task["status"] in ("sent", "running")
            ):
                return True
        return False

    def _start_local(self, task: dict[str, Any]) -> None:
        task_id = task["task_id"]
        # Mark running synchronously so a second dispatch in the same tick
        # cannot start a parallel run for the same chat.
        started = self.store.update_task(
            task_id,
            status="running",
            started_at=time.time(),
        )
        if started is not None:
            self._publish_task(started)
        self._local_tasks[task_id] = asyncio.create_task(
            self._run_local(started or task),
        )

    def _start_next_local(self, session_id: str) -> None:
        """Start the oldest queued task for a chat after the current one ends."""
        if not session_id:
            return
        for task in self.store.list_active_tasks(LOCAL_NODE_ID):
            if task["session_id"] != session_id:
                continue
            if task["status"] != "queued":
                continue
            if self._local_session_busy(session_id):
                return
            self._start_local(task)
            return

    async def _run_local(self, task: dict[str, Any]) -> None:
        """Execute one task against the QwenPaw instance hosting this hub."""
        task_id = task["task_id"]
        session_id = (task.get("session_id") or "").strip() or (
            f"node-hub-{task_id}"
        )
        prompt = task["prompt"]
        if task.get("group_id"):
            prompt = self.group_prompt(task["group_id"], prompt) or prompt
        agent = (
            (task.get("agent_id") or "").strip()
            or os.environ.get(LOCAL_AGENT_ENV, "default").strip()
            or "default"
        )
        approval_level = (task.get("approval_level") or "").strip()
        base = _local_base_url()
        headers = _local_headers(agent)
        payload = {
            "input": [
                {
                    "role": "user",
                    "content": [{"type": "text", "text": prompt}],
                },
            ],
            "session_id": session_id,
            "user_id": task.get("user_id") or f"node-hub:{LOCAL_NODE_ID}",
            "channel": task.get("channel") or "console",
        }
        if approval_level:
            payload["request_context"] = {"approval_level": approval_level}

        started = self.store.update_task(
            task_id,
            status="running",
            started_at=time.time(),
        )
        if started is not None:
            self._publish_task(started)

        final_text = ""
        client = httpx.AsyncClient(timeout=None)
        approval_watch: asyncio.Task | None = None
        try:
            async with client.stream(
                "POST",
                base + "/api/console/chat",
                json=payload,
                headers=headers,
            ) as response:
                if response.status_code != 200:
                    body = (await response.aread()).decode("utf-8", "replace")
                    raise RuntimeError(
                        f"本机 QwenPaw 返回 HTTP {response.status_code}: "
                        f"{body[:400]}",
                    )
                approval_watch = asyncio.create_task(
                    self._watch_local_approvals(
                        client,
                        task_id,
                        session_id,
                        agent,
                    ),
                )
                async for line in response.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    chunk = line[5:].strip()
                    if not chunk:
                        continue
                    try:
                        data = json.loads(chunk)
                    except ValueError:
                        continue
                    text = _assistant_text(data)
                    if text:
                        final_text = text
                    event_id = self.store.add_event(task_id, "event", data)
                    await self._publish(
                        {
                            "type": "event",
                            "task_id": task_id,
                            "event_id": event_id,
                            "data": data,
                        },
                    )
        except asyncio.CancelledError:
            updated = self.store.finish_task(
                task_id,
                "cancelled",
                error="已取消",
            )
            self._publish_task(updated)
            self._resolve(task_id, updated)
            raise
        except Exception as exc:  # noqa: BLE001 - report to the hub UI
            logger.exception("Local task %s failed", task_id)
            updated = self.store.finish_task(
                task_id,
                "failed",
                error=str(exc),
            )
            self._publish_task(updated)
            self._resolve(task_id, updated)
        else:
            updated = self.store.finish_task(
                task_id,
                "done",
                result=final_text,
            )
            self._publish_task(updated)
            self._resolve(task_id, updated)
        finally:
            if approval_watch is not None:
                approval_watch.cancel()
                await asyncio.gather(approval_watch, return_exceptions=True)
            await client.aclose()
            self._local_tasks.pop(task_id, None)
            self._start_next_local(session_id)

    async def _watch_local_approvals(
        self,
        client: httpx.AsyncClient,
        task_id: str,
        session_id: str,
        agent: str,
    ) -> None:
        """Surface (or auto-resolve) tool approvals raised locally."""
        seen: set[str] = set()
        headers = _local_headers(agent)
        base = _local_base_url()
        auto_approve = (
            os.environ.get(LOCAL_AUTO_APPROVE_ENV, "").strip().lower()
            in {"1", "true", "yes"}
        )
        while True:
            await asyncio.sleep(APPROVAL_POLL_SECONDS)
            try:
                response = await client.get(
                    base + "/api/approval/list",
                    params={"session_id": session_id},
                    headers=headers,
                )
                if response.status_code != 200:
                    continue
                pending = response.json().get("pending_approvals") or []
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - best effort only
                continue

            current: set[str] = set()
            for item in pending:
                request_id = str(item.get("request_id") or "")
                if not request_id:
                    continue
                current.add(request_id)
                if request_id in seen:
                    continue
                seen.add(request_id)
                if not auto_approve:
                    self.store.add_event(task_id, "approval", item)
                    await self._publish(
                        {
                            "type": "approval",
                            "task_id": task_id,
                            "data": item,
                        },
                    )
                    continue

                logger.warning(
                    "Auto-approving %s on %s (%s)",
                    item.get("tool_name"),
                    LOCAL_NODE_ID,
                    LOCAL_AUTO_APPROVE_ENV,
                )
                try:
                    await client.post(
                        base + "/api/approval/approve",
                        json={
                            "request_id": request_id,
                            "session_id": item.get("root_session_id") or item.get("session_id") or session_id,
                        },
                        headers=headers,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception(
                        "Auto-approve failed for %s",
                        request_id,
                    )

            # A request can also be resolved in the Console; keep every
            # connected phone in sync when it disappears from the list.
            for request_id in list(seen - current):
                seen.discard(request_id)
                data = {
                    "request_id": request_id,
                    "decision": "resolved",
                    "ok": True,
                }
                self.store.add_event(task_id, "approval_resolved", data)
                await self._publish(
                    {"type": "approval_resolved", "task_id": task_id, **data},
                )

    async def decide_approval(
        self,
        task_id: str,
        request_id: str,
        decision: str,
        session_id: str = "",
        reason: str = "",
        scope: str | None = None,
    ) -> bool:
        """Approve or deny a pending tool call on the task's device."""
        task = self.store.get_task(task_id)
        if task is None or task["status"] in _TERMINAL:
            return False
        decision = (decision or "").strip().lower()
        if decision not in {"approve", "deny"}:
            return False
        if task["node_id"] == LOCAL_NODE_ID:
            return await self._decide_local_approval(
                task,
                request_id,
                decision,
                session_id,
                reason,
                scope,
            )
        return await self._send(
            task["node_id"],
            {
                "type": "approval_decision",
                "task_id": task_id,
                "request_id": request_id,
                "session_id": session_id or task.get("session_id") or "",
                "decision": decision,
                "reason": reason or "",
                "scope": scope,
            },
        )

    async def _decide_local_approval(
        self,
        task: dict[str, Any],
        request_id: str,
        decision: str,
        session_id: str,
        reason: str,
        scope: str | None,
    ) -> bool:
        path = (
            "/api/approval/approve"
            if decision == "approve"
            else "/api/approval/deny"
        )
        body: dict[str, Any] = {
            "request_id": request_id,
            "session_id": session_id
            or task.get("session_id")
            or task["task_id"],
        }
        if reason:
            body["reason"] = reason
        if decision == "approve" and scope:
            body["scope"] = scope
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                response = await client.post(
                    _local_base_url() + path,
                    json=body,
                    headers=_local_headers(agent),
                )
        except Exception:  # noqa: BLE001 - surfaced to the caller as failure
            logger.exception("Local approval decision failed")
            return False
        if response.status_code != 200:
            logger.warning(
                "Local approval decision returned HTTP %s: %s",
                response.status_code,
                response.text[:300],
            )
            return False
        data = {
            "request_id": request_id,
            "decision": decision,
            "ok": True,
        }
        self.store.add_event(task["task_id"], "approval_resolved", data)
        await self._publish(
            {"type": "approval_resolved", "task_id": task["task_id"], **data},
        )
        return True

    async def request_cron(
        self,
        node_id: str,
        method: str,
        path: str,
        body: Any = None,
    ) -> dict[str, Any]:
        """Call a cron endpoint on the selected device."""
        method = (method or "").upper()
        if method not in {"GET", "POST", "PUT", "DELETE"}:
            raise RuntimeError("不支持的 cron 方法")
        if not path.startswith("/cron/") or ".." in path:
            raise RuntimeError("不支持的 cron 路径")
        if node_id == LOCAL_NODE_ID:
            return await self._local_cron(method, path, body)
        request_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        self._cron_waiters[request_id] = future
        sent = await self._send(
            node_id,
            {
                "type": "cron_request",
                "request_id": request_id,
                "method": method,
                "path": path,
                "body": body,
            },
        )
        if not sent:
            self._cron_waiters.pop(request_id, None)
            raise RuntimeError("设备离线，无法读取定时任务")
        try:
            response = await asyncio.wait_for(
                future,
                timeout=CRON_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError("定时任务请求超时") from exc
        finally:
            self._cron_waiters.pop(request_id, None)
        return response

    async def _local_cron(
        self,
        method: str,
        path: str,
        body: Any,
    ) -> dict[str, Any]:
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        headers = _local_headers(agent)
        url = _local_base_url() + "/api" + path
        try:
            async with httpx.AsyncClient(
                timeout=CRON_TIMEOUT_SECONDS,
                follow_redirects=True,
            ) as client:
                response = await client.request(
                    method,
                    url,
                    json=body if body is not None and method != "GET" else None,
                    headers=headers,
                )
        except Exception as exc:  # noqa: BLE001 - surfaced to the phone
            raise RuntimeError(
                f"定时任务请求失败：{type(exc).__name__}",
            ) from exc
        return {
            "status": response.status_code,
            "body": _json_or_text(response),
        }

    async def device_chat_action(
        self,
        node_id: str,
        chat_id: str,
        action: str,
        pinned: bool = False,
    ) -> dict[str, Any]:
        """Pin or delete one chat on the owning device."""
        if action not in {"pin", "delete"}:
            raise RuntimeError("不支持的会话操作")
        if node_id == LOCAL_NODE_ID:
            return await self._local_chat_action(chat_id, action, pinned)
        request_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        self._chat_action_waiters[request_id] = future
        sent = await self._send(
            node_id,
            {
                "type": "chat_action",
                "request_id": request_id,
                "chat_id": chat_id,
                "action": action,
                "pinned": bool(pinned),
            },
        )
        if not sent:
            self._chat_action_waiters.pop(request_id, None)
            raise RuntimeError("设备离线，无法操作会话")
        try:
            response = await asyncio.wait_for(
                future,
                timeout=CRON_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError("会话操作超时") from exc
        finally:
            self._chat_action_waiters.pop(request_id, None)
        if not response.get("ok"):
            raise RuntimeError(response.get("error") or "会话操作失败")
        if action == "delete":
            self.store.delete_device_chat(node_id, chat_id)
        return {"ok": True}

    async def _local_chat_action(
        self,
        chat_id: str,
        action: str,
        pinned: bool = False,
    ) -> dict[str, Any]:
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        headers = _local_headers(agent)
        method = "DELETE" if action == "delete" else "PUT"
        body = None if action == "delete" else {"pinned": bool(pinned)}
        url = _local_base_url() + "/api/chats/" + quote(chat_id)
        try:
            async with httpx.AsyncClient(
                timeout=CRON_TIMEOUT_SECONDS,
                follow_redirects=True,
            ) as client:
                response = await client.request(
                    method,
                    url,
                    json=body,
                    headers=headers,
                )
        except Exception as exc:  # noqa: BLE001 - surfaced to the phone
            raise RuntimeError(
                f"会话操作失败：{type(exc).__name__}",
            ) from exc
        if response.status_code >= 400:
            raise RuntimeError(
                f"会话操作失败（HTTP {response.status_code}）",
            )
        if action == "delete":
            self.store.delete_device_chat(LOCAL_NODE_ID, chat_id)
        return {"ok": True}

    async def resolve_device_chat_id(
        self,
        node_id: str,
        session_id: str,
    ) -> str:
        """Map a QwenPaw session id to the chat UUID used by file APIs."""
        if not session_id:
            return ""
        if node_id == LOCAL_NODE_ID:
            agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
            try:
                async with httpx.AsyncClient(
                    timeout=CRON_TIMEOUT_SECONDS,
                    follow_redirects=True,
                ) as client:
                    response = await client.get(
                        _local_base_url() + "/api/chats",
                        params={"include_app_owned": "false"},
                        headers=_local_headers(agent),
                    )
                if response.status_code == 200:
                    chats = response.json()
                    for chat in chats if isinstance(chats, list) else []:
                        if not isinstance(chat, dict):
                            continue
                        if str(chat.get("session_id") or "") == session_id:
                            return str(chat.get("id") or "")
            except Exception:  # noqa: BLE001 - fall back to the raw id
                return ""
            return ""
        for chat in self.store.list_device_chats(node_id, 200):
            if str(chat.get("session_id") or "") == session_id:
                return str(chat.get("chat_id") or "")
        return ""

    async def request_device_artifact(
        self,
        node_id: str,
        path: str,
        mode: str = "preview",
        session_id: str = "",
        chat_id: str = "",
    ) -> dict[str, Any]:
        """Fetch one file from a device, falling back to the hub cache."""
        cache_chat_id = chat_id or session_id or ""
        try:
            artifact = await self._read_device_artifact(
                node_id,
                path,
                mode,
                session_id,
                chat_id,
            )
        except RuntimeError:
            cached = self.store.get_artifact_cache(node_id, cache_chat_id, path)
            if cached is not None:
                return cached
            raise
        self.store.put_artifact_cache(
            node_id,
            cache_chat_id,
            path,
            str(artifact.get("filename") or _artifact_filename(path)),
            str(artifact.get("content_type") or "application/octet-stream"),
            artifact["data"],
        )
        return artifact

    async def _read_device_artifact(
        self,
        node_id: str,
        path: str,
        mode: str = "preview",
        session_id: str = "",
        chat_id: str = "",
    ) -> dict[str, Any]:
        """Read one file from a device without consulting the hub cache."""
        if node_id == LOCAL_NODE_ID:
            return await self._local_artifact_data(path, session_id, chat_id)
        request_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future = loop.create_future()
        self._artifact_waiters[request_id] = future
        sent = await self._send(
            node_id,
            {
                "type": "artifact_request",
                "request_id": request_id,
                "task_id": "",
                "session_id": session_id or "",
                "chat_id": chat_id or "",
                "path": path,
                "mode": mode,
            },
        )
        if not sent:
            self._artifact_waiters.pop(request_id, None)
            raise RuntimeError("设备离线，无法读取产物")
        try:
            response = await asyncio.wait_for(
                future,
                timeout=ARTIFACT_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError("读取产物超时") from exc
        finally:
            self._artifact_waiters.pop(request_id, None)
        if not response.get("ok"):
            raise RuntimeError(response.get("error") or "读取产物失败")
        try:
            data = base64.b64decode(response.get("data") or "")
        except (ValueError, TypeError) as exc:
            raise RuntimeError("产物数据损坏") from exc
        return {
            "data": data,
            "content_type": response.get("content_type")
            or mimetypes.guess_type(path)[0]
            or "application/octet-stream",
            "filename": response.get("filename") or _artifact_filename(path),
        }

    async def _cache_task_artifacts(self, task: dict[str, Any]) -> None:
        for path in _artifact_paths(str(task.get("result") or ""), 12):
            try:
                await self.request_artifact(task["task_id"], path, "download")
            except Exception:  # noqa: BLE001 - best-effort persistence
                continue

    async def _cache_chat_artifacts(
        self,
        node_id: str,
        chat_id: str,
        messages: list[dict[str, Any]],
    ) -> None:
        text = json.dumps(messages, ensure_ascii=False)
        for path in _artifact_paths(text, 8):
            if self.store.get_artifact_cache(node_id, chat_id, path):
                continue
            try:
                await self.request_device_artifact(
                    node_id,
                    path,
                    "download",
                    "",
                    chat_id,
                )
            except Exception:  # noqa: BLE001 - best-effort persistence
                continue

    async def request_artifact(
        self,
        task_id: str,
        path: str,
        mode: str = "preview",
    ) -> dict[str, Any]:
        """Fetch one generated file from the device that owns the task."""
        task = self.store.get_task(task_id)
        if task is None:
            raise RuntimeError("任务不存在")
        session_id = task.get("session_id") or ""
        chat_id = await self.resolve_device_chat_id(
            task["node_id"],
            session_id,
        )
        return await self.request_device_artifact(
            task["node_id"],
            path,
            mode,
            session_id,
            chat_id,
        )

    async def _local_artifact_data(
        self,
        path: str,
        session_id: str = "",
        chat_id: str = "",
    ) -> dict[str, Any]:
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        headers = _local_headers(agent)
        resolved_chat_id = chat_id or session_id
        if resolved_chat_id:
            headers["X-Chat-Id"] = str(resolved_chat_id)
        base = _local_base_url()
        roots = ["project"] if _is_absolute_artifact_path(path) else [
            "project",
            "workspace",
        ]
        response = None
        artifact_path = path
        try:
            async with httpx.AsyncClient(
                timeout=ARTIFACT_TIMEOUT_SECONDS,
                follow_redirects=True,
            ) as client:
                for root in roots:
                    response = await client.get(
                        _artifact_url(base, path, root),
                        headers=headers,
                    )
                    if response.status_code == 200:
                        break
                if response is None or response.status_code != 200:
                    found = await self._search_local_artifact(
                        client,
                        base,
                        path,
                        headers,
                    )
                    if found:
                        artifact_path = found
                        for root in ("project", "workspace"):
                            response = await client.get(
                                _artifact_url(base, found, root),
                                headers=headers,
                            )
                            if response.status_code == 200:
                                break
        except Exception as exc:  # noqa: BLE001 - surfaced as a 404/409
            raise RuntimeError(f"读取产物失败：{type(exc).__name__}") from exc
        if response is None or response.status_code != 200:
            status = response.status_code if response is not None else "?"
            raise RuntimeError(f"产物不存在或不可读取（HTTP {status}）")
        data = response.content
        if len(data) > MAX_ARTIFACT_BYTES:
            raise RuntimeError("产物超过 25 MB，暂不支持手机预览")
        return {
            "data": data,
            "content_type": response.headers.get("content-type")
            or mimetypes.guess_type(artifact_path)[0]
            or "application/octet-stream",
            "filename": _artifact_filename(artifact_path),
        }

    async def _search_local_artifact(
        self,
        client: httpx.AsyncClient,
        base: str,
        path: str,
        headers: dict[str, str],
    ) -> str:
        """Find a file by basename when the message path is stale."""
        name = _artifact_filename(path)
        if not name:
            return ""
        wanted = name.casefold()
        for root in ("project", "workspace"):
            queue = [""]
            visited = 0
            seen = 0
            while queue and visited < 120 and seen < 5000:
                directory = queue.pop(0)
                visited += 1
                try:
                    response = await client.get(
                        base + "/api/workspace/tree",
                        params={
                            "root": root,
                            "path": directory,
                            "limit": 500,
                        },
                        headers=headers,
                    )
                except Exception:  # noqa: BLE001 - try the next root
                    continue
                if response.status_code != 200:
                    continue
                try:
                    data = response.json()
                except ValueError:
                    continue
                entries = data.get("entries") if isinstance(data, dict) else None
                if not isinstance(entries, list):
                    continue
                for entry in entries:
                    if not isinstance(entry, dict):
                        continue
                    seen += 1
                    entry_path = str(entry.get("path") or "")
                    if not entry_path:
                        continue
                    if entry.get("kind") == "directory":
                        queue.append(entry_path)
                        continue
                    if entry.get("kind") != "file":
                        continue
                    entry_name = str(entry.get("name") or "")
                    if entry_name == name or entry_name.casefold() == wanted:
                        return entry_path
        return ""

    async def upload_device_artifact_to_library(
        self,
        node_id: str,
        path: str,
        session_id: str = "",
        user_id: str = "",
        channel: str = "",
    ) -> dict[str, Any]:
        """Upload one device artifact (single-file compatibility wrapper)."""
        return await self.upload_device_artifacts_to_library(
            node_id,
            [path],
            session_id,
            user_id=user_id,
            channel=channel,
        )

    async def upload_device_artifacts_to_library(
        self,
        node_id: str,
        paths: list[str],
        session_id: str = "",
        *,
        user_id: str = "",
        channel: str = "",
    ) -> dict[str, Any]:
        """Upload artifacts to WeKnora through the owning node's agent or MCP.

        Behaviour depends on ``weknora.resolve_mode``:

        * ``task`` – dispatch the instruction to the **same node and chat**
          that produced the artifacts, so the user message and the agent's
          reply appear in the current conversation.  No token needed.
        * ``mcp`` – call the configured MCP endpoint directly.
        * ``local`` – keep the old copy-to-workspace behaviour.
        """
        if not paths:
            raise RuntimeError("没有选择文件")

        config = load_weknora_config()
        mode = resolve_mode(config)

        if mode in {"task", "agent"}:
            files = [
                {"name": _artifact_filename(path), "path": path}
                for path in paths
            ]
            prompt = agent_prompt(
                config,
                [{"path": item["path"], "title": item["name"]} for item in files],
            )
            # Same node + same session as the current chat: the instruction is
            # appended to that conversation and runs there.
            task = await self.dispatch(
                node_id,
                prompt,
                session_id=(
                    session_id
                    or f"node-hub-library-{uuid.uuid4().hex[:8]}"
                ),
                user_id=user_id,
                channel=channel,
            )
            return {
                "ok": True,
                "target": "task",
                "node_id": node_id,
                "task_id": task["task_id"],
                "files": files,
                "prompt": prompt,
            }

        chat_id = await self.resolve_device_chat_id(node_id, session_id)
        saved: list[dict[str, Any]] = []
        for path in paths:
            artifact = await self.request_device_artifact(
                node_id,
                path,
                "download",
                session_id,
                chat_id,
            )
            filename = str(artifact.get("filename") or "artifact")
            content_type = str(
                artifact.get("content_type") or "application/octet-stream",
            )
            workspace_path = await self._save_artifact_to_workspace(
                filename,
                content_type,
                artifact["data"],
            )
            saved.append(
                {
                    "name": filename,
                    "path": workspace_path,
                    "content_type": content_type,
                    "data": artifact["data"],
                },
            )

        public_files = [
            {"name": item["name"], "path": item["path"]} for item in saved
        ]

        if mode == "mcp":
            knowledge = []
            for item in saved:
                try:
                    knowledge.append(
                        await upload_to_weknora(
                            config,
                            item["name"],
                            item["content_type"],
                            item["data"],
                        ),
                    )
                except WeKnoraError as exc:
                    raise RuntimeError(
                        f"上传到 WeKnora 失败（{item['name']}）：{exc}",
                    ) from exc
            return {
                "ok": True,
                "target": "mcp",
                "files": public_files,
                "knowledge": knowledge,
            }

        return {"ok": True, "target": "local", "files": public_files}

    async def _save_artifact_to_workspace(
        self,
        filename: str,
        content_type: str,
        data: bytes,
    ) -> str:
        """Copy one artifact into the agent workspace and return its path."""
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        headers = _local_headers(agent)
        headers.pop("Content-Type", None)
        try:
            async with httpx.AsyncClient(
                timeout=ARTIFACT_TIMEOUT_SECONDS,
                follow_redirects=True,
            ) as client:
                response = await client.post(
                    _local_base_url() + "/api/workspace/file-upload",
                    params={
                        "path": "",
                        "root": "workspace",
                        "conflict": "rename",
                    },
                    headers=headers,
                    files={
                        "files": (filename, data, content_type),
                    },
                )
        except Exception as exc:  # noqa: BLE001 - surfaced to the phone
            raise RuntimeError(
                f"写入工作区失败：{type(exc).__name__}",
            ) from exc
        if response.status_code not in (200, 201):
            detail = _json_or_text(response)
            raise RuntimeError(
                f"写入工作区失败（HTTP {response.status_code}）"
                + (f"：{detail}" if detail else ""),
            )
        body = response.json() if response.content else {}
        files = body.get("files") if isinstance(body, dict) else None
        if isinstance(files, list) and files:
            return str(files[0].get("path") or filename)
        return filename

    async def _ask_local_agent(
        self,
        prompt: str,
        session_id: str,
        timeout: float = 300.0,
    ) -> str:
        """Run one instruction against the local agent and return its reply."""
        agent = os.environ.get(LOCAL_AGENT_ENV, "default").strip() or "default"
        payload = {
            "input": [
                {
                    "role": "user",
                    "content": [{"type": "text", "text": prompt}],
                },
            ],
            "session_id": session_id,
            "user_id": f"node-hub:{LOCAL_NODE_ID}",
            "channel": "console",
        }
        final_text = ""
        try:
            timeout_config = httpx.Timeout(30.0, read=timeout)
            async with httpx.AsyncClient(timeout=timeout_config) as client:
                async with client.stream(
                    "POST",
                    _local_base_url() + "/api/console/chat",
                    json=payload,
                    headers=_local_headers(agent),
                ) as response:
                    if response.status_code != 200:
                        body = (await response.aread()).decode(
                            "utf-8",
                            "replace",
                        )
                        raise RuntimeError(
                            "调用本机 Agent 失败"
                            f"（HTTP {response.status_code}）：{body[:300]}",
                        )
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        chunk = line[5:].strip()
                        if not chunk:
                            continue
                        try:
                            data = json.loads(chunk)
                        except ValueError:
                            continue
                        text = _assistant_text(data)
                        if text:
                            final_text = text
        except httpx.HTTPError as exc:
            raise RuntimeError(
                f"调用本机 Agent 失败：{type(exc).__name__}",
            ) from exc
        return final_text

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
                "prompt": (
                    self.group_prompt(task["group_id"], task["prompt"])
                    or task["prompt"]
                )
                if task.get("group_id")
                else task["prompt"],
                "session_id": task["session_id"],
                "user_id": task.get("user_id") or "",
                "channel": task.get("channel") or "",
                "agent_id": task.get("agent_id") or "",
                "approval_level": task.get("approval_level") or "",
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
        if task["node_id"] == LOCAL_NODE_ID:
            running = self._local_tasks.pop(task_id, None)
            if running is not None:
                running.cancel()
        elif self.is_online(task["node_id"]):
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

    def cancel_local_tasks(self) -> None:
        """Stop in-process tasks when the host begins shutting down."""
        for task in list(self._local_tasks.values()):
            task.cancel()
        self._local_tasks.clear()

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

        if kind == "cron_response":
            request_id = str(frame.get("request_id") or "")
            future = self._cron_waiters.pop(request_id, None)
            if future is not None and not future.done():
                future.set_result(
                    {
                        "status": int(frame.get("status") or 0),
                        "body": frame.get("body"),
                    },
                )
            return

        if kind == "sync_chats":
            chats = frame.get("chats")
            if isinstance(chats, list):
                self.store.upsert_device_chats(
                    node_id,
                    [item for item in chats[:200] if isinstance(item, dict)],
                )
                await self._publish(
                    {"type": "device_sync", "node_id": node_id, "kind": "chats"},
                )
            return

        if kind == "sync_messages":
            chat_id = str(frame.get("chat_id") or "")
            messages = frame.get("messages")
            if chat_id and isinstance(messages, list):
                self.store.upsert_device_messages(
                    node_id,
                    chat_id,
                    [item for item in messages[:500] if isinstance(item, dict)],
                )
                await self._publish(
                    {
                        "type": "device_sync",
                        "node_id": node_id,
                        "kind": "messages",
                        "chat_id": chat_id,
                    },
                )
                if isinstance(messages, list):
                    asyncio.create_task(
                        self._cache_chat_artifacts(
                            node_id,
                            chat_id,
                            messages[:500],
                        ),
                    )
            return

        if kind == "sync_cron":
            jobs = frame.get("jobs")
            runs = frame.get("runs")
            self.store.replace_device_cron(
                node_id,
                [item for item in (jobs or [])[:200] if isinstance(item, dict)],
                [item for item in (runs or [])[:2000] if isinstance(item, dict)],
            )
            await self._publish(
                {"type": "device_sync", "node_id": node_id, "kind": "cron"},
            )
            return

        if kind == "chat_action_response":
            request_id = str(frame.get("request_id") or "")
            future = self._chat_action_waiters.pop(request_id, None)
            if future is not None and not future.done():
                future.set_result(frame)
            return

        if kind == "artifact_response":
            request_id = str(frame.get("request_id") or "")
            future = self._artifact_waiters.pop(request_id, None)
            if future is not None and not future.done():
                future.set_result(frame)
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

        if kind == "approval_resolved":
            data = {
                "request_id": str(frame.get("request_id") or ""),
                "decision": str(frame.get("decision") or ""),
                "ok": bool(frame.get("ok", True)),
            }
            self.store.add_event(task_id, "approval_resolved", data)
            await self._publish(
                {
                    "type": "approval_resolved",
                    "task_id": task_id,
                    **data,
                },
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
            if status == "done":
                asyncio.create_task(self._cache_task_artifacts(updated))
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
        return {
            "type": "snapshot",
            "nodes": self.node_views(),
            "tasks": self.store.list_tasks(200),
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
        if node_id == LOCAL_NODE_ID:
            return {
                "node_id": LOCAL_NODE_ID,
                "name": LOCAL_NODE_NAME,
                "online": True,
                "caps": _local_caps(),
                "last_seen": time.time(),
                "created_at": None,
            }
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
    hub = _hub
    if hub is not None:
        hub.cancel_local_tasks()
    reset_hub()
