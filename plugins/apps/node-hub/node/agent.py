#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Node Hub agent：把本机 QwenPaw 接入 NAS 上的调度中心。

设计要点：

* 只建立**出站** WebSocket，本机 QwenPaw 仍然只监听 127.0.0.1，不需要在
  路由器或 Tailscale 上额外暴露端口；
* 收到任务后调用本机 ``POST /api/console/chat``（SSE），把每个事件原样回传，
  Agent 的沙箱、工具守卫、记忆全部沿用本机配置；
* 同一时刻只执行一个任务，其余在本地排队，避免多个任务争抢同一个会话；
* 任务执行期间轮询本机审批列表：默认只上报「需要审批」，加上
  ``--auto-approve`` 才会自动批准（适合完全可信的机器）。

用法::

    python agent.py --hub ws://nas:8088 --token <TOKEN> \
        --node-id study-pc --name "书房电脑"
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import logging
import mimetypes
import os
import platform
import re
import socket
import sys
import time
from typing import Any
from urllib.parse import quote, urlencode, urlsplit, urlunsplit

import httpx
import websockets

logger = logging.getLogger("node-hub-agent")

HEARTBEAT_SECONDS = 15.0
APPROVAL_POLL_SECONDS = 4.0
MAX_ARTIFACT_BYTES = 25 * 1024 * 1024
SYNC_INTERVAL_SECONDS = 300.0
SYNC_CHAT_LIMIT = 200
SYNC_MESSAGE_LIMIT = 200
SYNC_CRON_HISTORY = 50
SYNC_MAX_TEXT = 20000


def _default_node_id() -> str:
    raw = socket.gethostname().lower()
    clean = "".join(ch if ch.isalnum() or ch in "._-" else "-" for ch in raw)
    return clean.strip("-")[:64] or "node"


def _qwenpaw_version() -> str:
    try:
        from qwenpaw.__version__ import __version__

        return __version__
    except Exception:  # noqa: BLE001 - standalone agent may run outside a host
        return "0.1.0"


def _hub_ws_url(value: str) -> str:
    """Accept ``host:port``, ``http(s)://`` or a full WebSocket URL."""
    value = value.strip()
    if not value:
        raise SystemExit("--hub is required")
    if "://" not in value:
        value = "ws://" + value
    parts = urlsplit(value)
    scheme = {"http": "ws", "https": "wss", "ws": "ws", "wss": "wss"}.get(parts.scheme)
    if scheme is None:
        raise SystemExit(f"Unsupported hub scheme: {parts.scheme}")
    path = parts.path.rstrip("/")
    if not path.endswith("/api/node-hub/ws"):
        path = path + "/api/node-hub/ws"
    return urlunsplit((scheme, parts.netloc, path, "", ""))


def _local_base(value: str) -> str:
    value = value.strip().rstrip("/")
    if not value:
        raise SystemExit("--local is required")
    if "://" not in value:
        value = "http://" + value
    return value


def _is_absolute_artifact_path(path: str) -> bool:
    normalized = path.replace("\\", "/")
    return normalized.startswith(("/", "~")) or bool(
        re.match(r"^[A-Za-z]:/", normalized),
    )


def _artifact_url(local: str, path: str, root: str = "project") -> str:
    normalized = path.replace("\\", "/")
    if _is_absolute_artifact_path(normalized):
        return (
            local
            + "/api/files/preview/"
            + quote(normalized.lstrip("/"), safe="/:")
        )
    return (
        local
        + "/api/workspace/file-download?path="
        + quote(normalized, safe="")
        + "&root="
        + root
    )


def _artifact_filename(path: str) -> str:
    return path.replace("\\", "/").rstrip("/").split("/")[-1] or "artifact"


class NodeAgent:
    def __init__(self, args: argparse.Namespace, on_state: Any = None) -> None:
        self.args = args
        self.hub_url = _hub_ws_url(args.hub)
        self.local = _local_base(args.local)
        self.node_id = args.node_id or _default_node_id()
        self.name = args.name or socket.gethostname()
        self._send_lock = asyncio.Lock()
        self._queue: asyncio.Queue = asyncio.Queue()
        self._running: dict[str, asyncio.Task] = {}
        self._synced_chats: dict[str, str] = {}
        self._on_state = on_state

    def _notify(self, state: str, **extra: Any) -> None:
        """Report connection state to an embedder (the Hub plugin)."""
        if self._on_state is None:
            return
        try:
            self._on_state(state, extra)
        except Exception:  # noqa: BLE001 - status callbacks must not break I/O
            logger.exception("Node agent state callback failed")

    # ------------------------------------------------------------------
    # Connection loop
    # ------------------------------------------------------------------
    async def run(self) -> None:
        backoff = 1.0
        while True:
            url = self.hub_url + "?" + urlencode(
                {"token": self.args.token, "node_id": self.node_id},
            )
            try:
                self._notify("connecting", hub=self.hub_url)
                logger.info("Connecting to %s as %s", self.hub_url, self.node_id)
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=20,
                    open_timeout=15,
                    max_size=16 * 1024 * 1024,
                ) as ws:
                    backoff = 1.0
                    logger.info("Connected to hub")
                    self._notify("online", hub=self.hub_url)
                    await self._session(ws)
                    self._notify("offline", error="连接已关闭")
            except asyncio.CancelledError:
                self._notify("stopped")
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on any failure
                logger.warning("Hub connection lost: %s", exc)
                self._notify("offline", error=str(exc))
            delay = backoff
            backoff = min(backoff * 2, 30.0)
            logger.info("Reconnecting in %.0fs", delay)
            self._notify("reconnecting", delay=delay)
            await asyncio.sleep(delay)

    async def _session(self, ws: Any) -> None:
        await self._send(
            ws,
            {
                "type": "hello",
                "node_id": self.node_id,
                "name": self.name,
                "caps": {
                    "hostname": socket.gethostname(),
                    "platform": platform.platform(),
                    "agent_id": self.args.agent,
                    "version": _qwenpaw_version(),
                    "local": self.local,
                },
            },
        )

        self._synced_chats.clear()
        worker = asyncio.create_task(self._worker(ws))
        sync_task = asyncio.create_task(self._sync_loop(ws))
        try:
            await asyncio.gather(
                self._heartbeat(ws),
                self._receive(ws),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.info("Session ended: %s", exc)
        finally:
            sync_task.cancel()
            worker.cancel()
            for task in list(self._running.values()):
                task.cancel()
            await asyncio.gather(
                sync_task,
                worker,
                *self._running.values(),
                return_exceptions=True,
            )
            self._running.clear()
            # Tasks accepted by this connection are not persisted locally;
            # the hub will fail them after its offline grace period.
            while not self._queue.empty():
                self._queue.get_nowait()

    async def _heartbeat(self, ws: Any) -> None:
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            await self._send(ws, {"type": "heartbeat", "ts": time.time()})

    async def _receive(self, ws: Any) -> None:
        async for raw in ws:
            try:
                frame = json.loads(raw)
            except ValueError:
                logger.warning("Ignoring invalid frame from hub")
                continue
            kind = frame.get("type")
            if kind == "task":
                logger.info("Task queued: %s", frame.get("task_id"))
                self._queue.put_nowait(frame)
            elif kind == "cancel":
                task_id = frame.get("task_id")
                running = self._running.get(task_id)
                if running is not None:
                    logger.info("Cancelling task %s", task_id)
                    running.cancel()
            elif kind == "approval_decision":
                asyncio.create_task(self._decide_approval(ws, frame))
            elif kind == "artifact_request":
                asyncio.create_task(self._serve_artifact(ws, frame))
            elif kind == "cron_request":
                asyncio.create_task(self._serve_cron(ws, frame))
            elif kind == "chat_action":
                asyncio.create_task(self._serve_chat_action(ws, frame))
            elif kind == "ping":
                await self._send(ws, {"type": "pong"})

    async def _worker(self, ws: Any) -> None:
        """Execute tasks sequentially so they never share one chat at once."""
        while True:
            frame = await self._queue.get()
            task_id = frame["task_id"]
            task = asyncio.create_task(self._execute(ws, frame))
            self._running[task_id] = task
            try:
                await task
            except asyncio.CancelledError:
                logger.info("Task cancelled: %s", task_id)
            except Exception as exc:  # noqa: BLE001
                logger.exception("Task failed: %s", task_id)
                await self._send(
                    ws,
                    {
                        "type": "done",
                        "task_id": task_id,
                        "status": "error",
                        "error": str(exc),
                    },
                )
            finally:
                self._running.pop(task_id, None)

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------
    async def _execute(self, ws: Any, frame: dict[str, Any]) -> None:
        task_id = frame["task_id"]
        session_id = (frame.get("session_id") or "").strip() or f"node-hub-{task_id}"
        prompt = frame["prompt"]
        agent_id = (frame.get("agent_id") or "").strip() or self.args.agent
        approval_level = (frame.get("approval_level") or "").strip()

        await self._send(ws, {"type": "task_started", "task_id": task_id})
        logger.info("Running task %s in session %s", task_id, session_id)

        payload = {
            "input": [
                {
                    "role": "user",
                    "content": [{"type": "text", "text": prompt}],
                },
            ],
            "session_id": session_id,
            "user_id": frame.get("user_id") or f"node-hub:{self.node_id}",
            "channel": frame.get("channel") or "console",
        }
        if approval_level:
            payload["request_context"] = {"approval_level": approval_level}
        headers = {"Content-Type": "application/json", "X-Agent-Id": agent_id}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token

        final_text = ""
        async with httpx.AsyncClient(timeout=None) as client:
            url = self.local + "/api/console/chat"
            try:
                async with client.stream(
                    "POST",
                    url,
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
                        self._watch_approvals(
                            client,
                            ws,
                            task_id,
                            session_id,
                            agent_id,
                        ),
                    )
                    try:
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
                            await self._send(
                                ws,
                                {"type": "event", "task_id": task_id, "data": data},
                            )
                    finally:
                        approval_watch.cancel()
                        await asyncio.gather(approval_watch, return_exceptions=True)
            except httpx.ConnectError as exc:
                raise RuntimeError(
                    f"连不上本机 QwenPaw（{self.local}），请确认它已经启动",
                ) from exc

        await self._send(
            ws,
            {
                "type": "done",
                "task_id": task_id,
                "status": "ok",
                "text": final_text,
            },
        )
        logger.info("Task finished: %s", task_id)

    async def _watch_approvals(
        self,
        client: httpx.AsyncClient,
        ws: Any,
        task_id: str,
        session_id: str,
        agent_id: str = "",
    ) -> None:
        """Surface (or auto-resolve) tool approvals raised on this machine."""
        seen: set[str] = set()
        auto_decided: set[str] = set()
        headers = {"X-Agent-Id": agent_id or self.args.agent}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        while True:
            await asyncio.sleep(APPROVAL_POLL_SECONDS)
            try:
                response = await client.get(
                    self.local + "/api/approval/list",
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
                if not self.args.auto_approve:
                    await self._send(
                        ws,
                        {"type": "approval", "task_id": task_id, "data": item},
                    )
                    continue

                auto_decided.add(request_id)
                logger.warning(
                    "Auto-approving %s on %s (--auto-approve)",
                    item.get("tool_name"),
                    self.node_id,
                )
                try:
                    await client.post(
                        self.local + "/api/approval/approve",
                        json={
                            "request_id": request_id,
                            "session_id": item.get("root_session_id") or item.get("session_id") or session_id,
                        },
                        headers=headers,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("Auto-approve failed for %s", request_id)

            # Approval can also happen in the device's own Console; tell the
            # Hub so phones do not keep showing a stale card.
            for request_id in list(seen - current):
                seen.discard(request_id)
                await self._send(
                    ws,
                    {
                        "type": "approval_resolved",
                        "task_id": task_id,
                        "request_id": request_id,
                        "decision": (
                            "approve" if request_id in auto_decided else "resolved"
                        ),
                        "ok": True,
                    },
                )
                auto_decided.discard(request_id)

    # ------------------------------------------------------------------
    async def _decide_approval(self, ws: Any, frame: dict[str, Any]) -> None:
        """Resolve one approval requested from the Hub UI."""
        request_id = str(frame.get("request_id") or "")
        decision = str(frame.get("decision") or "").strip().lower()
        task_id = frame.get("task_id")
        if not request_id or decision not in {"approve", "deny"}:
            return
        path = (
            "/api/approval/approve"
            if decision == "approve"
            else "/api/approval/deny"
        )
        payload = {
            "request_id": request_id,
            "session_id": frame.get("session_id") or "",
        }
        if frame.get("reason"):
            payload["reason"] = frame["reason"]
        if decision == "approve" and frame.get("scope"):
            payload["scope"] = frame["scope"]
        headers = {"X-Agent-Id": self.args.agent}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        ok = False
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                response = await client.post(
                    self.local + path,
                    json=payload,
                    headers=headers,
                )
            ok = response.status_code == 200
            if not ok:
                logger.warning(
                    "Approval decision returned HTTP %s: %s",
                    response.status_code,
                    response.text[:300],
                )
        except Exception:  # noqa: BLE001 - reported back to the Hub
            logger.exception("Approval decision failed for %s", request_id)
        await self._send(
            ws,
            {
                "type": "approval_resolved",
                "task_id": task_id,
                "request_id": request_id,
                "decision": decision,
                "ok": ok,
            },
        )

    # ------------------------------------------------------------------
    async def _serve_artifact(self, ws: Any, frame: dict[str, Any]) -> None:
        """Read one generated file locally and send it back to the Hub."""
        request_id = str(frame.get("request_id") or "")
        task_id = frame.get("task_id")
        path = str(frame.get("path") or "").strip()
        if not request_id or not path:
            return
        headers = {"X-Agent-Id": self.args.agent}
        chat_id = str(frame.get("chat_id") or frame.get("session_id") or "")
        if chat_id:
            headers["X-Chat-Id"] = chat_id
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        roots = ["project"] if _is_absolute_artifact_path(path) else [
            "project",
            "workspace",
        ]
        response = None
        artifact_path = path
        try:
            async with httpx.AsyncClient(
                timeout=60,
                follow_redirects=True,
            ) as client:
                for root in roots:
                    response = await client.get(
                        _artifact_url(self.local, path, root),
                        headers=headers,
                    )
                    if response.status_code == 200:
                        break
                if response is None or response.status_code != 200:
                    found = await self._search_artifact_path(
                        client,
                        path,
                        headers,
                    )
                    if found:
                        artifact_path = found
                        for root in ("project", "workspace"):
                            response = await client.get(
                                _artifact_url(self.local, found, root),
                                headers=headers,
                            )
                            if response.status_code == 200:
                                break
        except Exception as exc:  # noqa: BLE001 - reported to the Hub
            logger.exception("Artifact fetch failed for %s", path)
            response = None
            error = f"读取产物失败：{type(exc).__name__}"
        else:
            error = ""

        if response is None or response.status_code != 200:
            status = response.status_code if response is not None else "?"
            await self._send(
                ws,
                {
                    "type": "artifact_response",
                    "request_id": request_id,
                    "task_id": task_id,
                    "ok": False,
                    "error": error or f"产物不存在或不可读取（HTTP {status}）",
                },
            )
            return
        data = response.content
        if len(data) > MAX_ARTIFACT_BYTES:
            await self._send(
                ws,
                {
                    "type": "artifact_response",
                    "request_id": request_id,
                    "task_id": task_id,
                    "ok": False,
                    "error": "产物超过 25 MB，暂不支持手机预览",
                },
            )
            return
        await self._send(
            ws,
            {
                "type": "artifact_response",
                "request_id": request_id,
                "task_id": task_id,
                "ok": True,
                "content_type": response.headers.get("content-type")
                or mimetypes.guess_type(artifact_path)[0]
                or "application/octet-stream",
                "filename": _artifact_filename(artifact_path),
                "data": base64.b64encode(data).decode("ascii"),
            },
        )

    async def _serve_chat_action(
        self,
        ws: Any,
        frame: dict[str, Any],
    ) -> None:
        """Pin or delete one local chat on behalf of the Hub."""
        request_id = str(frame.get("request_id") or "")
        chat_id = str(frame.get("chat_id") or "")
        action = str(frame.get("action") or "")
        if not request_id:
            return
        if action not in {"pin", "delete"} or not chat_id:
            await self._send(
                ws,
                {
                    "type": "chat_action_response",
                    "request_id": request_id,
                    "ok": False,
                    "error": "unsupported chat action",
                },
            )
            return
        headers = {"X-Agent-Id": self.args.agent}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        method = "DELETE" if action == "delete" else "PUT"
        body = None if action == "delete" else {"pinned": bool(frame.get("pinned"))}
        try:
            async with httpx.AsyncClient(
                timeout=30,
                follow_redirects=True,
            ) as client:
                response = await client.request(
                    method,
                    self.local + "/api/chats/" + quote(chat_id),
                    json=body,
                    headers=headers,
                )
            if response.status_code >= 400:
                raise RuntimeError(f"HTTP {response.status_code}")
        except Exception as exc:  # noqa: BLE001 - reported to the Hub
            logger.exception("Chat action failed: %s %s", action, chat_id)
            await self._send(
                ws,
                {
                    "type": "chat_action_response",
                    "request_id": request_id,
                    "ok": False,
                    "error": f"{type(exc).__name__}: {exc}",
                },
            )
            return
        if action == "delete":
            self._synced_chats.pop(chat_id, None)
        await self._send(
            ws,
            {
                "type": "chat_action_response",
                "request_id": request_id,
                "ok": True,
            },
        )

    async def _search_artifact_path(
        self,
        client: httpx.AsyncClient,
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
                        self.local + "/api/workspace/tree",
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

    async def _serve_cron(self, ws: Any, frame: dict[str, Any]) -> None:
        """Forward a cron API call from the Hub to this local QwenPaw."""
        request_id = str(frame.get("request_id") or "")
        method = str(frame.get("method") or "").upper()
        path = str(frame.get("path") or "")
        if not request_id:
            return
        if (
            method not in {"GET", "POST", "PUT", "DELETE"}
            or not path.startswith("/cron/")
            or ".." in path
        ):
            await self._send(
                ws,
                {
                    "type": "cron_response",
                    "request_id": request_id,
                    "status": 400,
                    "body": {"detail": "unsupported cron request"},
                },
            )
            return
        headers = {"X-Agent-Id": self.args.agent}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        body = frame.get("body")
        try:
            async with httpx.AsyncClient(
                timeout=30,
                follow_redirects=True,
            ) as client:
                response = await client.request(
                    method,
                    self.local + "/api" + path,
                    json=body if body is not None and method != "GET" else None,
                    headers=headers,
                )
            content_type = response.headers.get("content-type", "")
            if "json" in content_type.lower():
                payload: Any = response.json()
            else:
                payload = response.text
            status = response.status_code
        except Exception as exc:  # noqa: BLE001 - reported to the Hub
            logger.exception("Cron request failed: %s %s", method, path)
            status = 502
            payload = {"detail": f"{type(exc).__name__}: {exc}"}
        await self._send(
            ws,
            {
                "type": "cron_response",
                "request_id": request_id,
                "status": status,
                "body": payload,
            },
        )

    # ------------------------------------------------------------------
    # Device mirror sync
    # ------------------------------------------------------------------
    async def _sync_loop(self, ws: Any) -> None:
        await asyncio.sleep(3)
        while True:
            try:
                await self._sync_once(ws)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - sync must never kill the node
                logger.exception("Device mirror sync failed")
            await asyncio.sleep(SYNC_INTERVAL_SECONDS)

    def _local_headers(self) -> dict[str, str]:
        headers = {"X-Agent-Id": self.args.agent}
        if self.args.local_token:
            headers["Authorization"] = "Bearer " + self.args.local_token
        return headers

    async def _local_json(
        self,
        client: httpx.AsyncClient,
        path: str,
        params: dict[str, Any] | None = None,
    ) -> Any:
        response = await client.get(
            self.local + path,
            params=params,
            headers=self._local_headers(),
        )
        if response.status_code != 200:
            return None
        try:
            return response.json()
        except ValueError:
            return None

    async def _fetch_messages(
        self,
        client: httpx.AsyncClient,
        chat_id: str,
    ) -> list[dict[str, Any]]:
        messages: list[dict[str, Any]] = []
        before: str | None = None
        for _ in range(2):
            params: dict[str, Any] = {
                "limit": 100,
                "include_app_owned": "false",
            }
            if before:
                params["before"] = before
            page = await self._local_json(
                client,
                "/api/chats/" + quote(chat_id) + "/messages",
                params=params,
            )
            if not isinstance(page, dict):
                break
            batch = page.get("messages") or []
            if isinstance(batch, list):
                messages = batch + messages
            before = page.get("next_before")
            if not page.get("has_more") or not before:
                break
        if messages:
            return messages[-SYNC_MESSAGE_LIMIT:]
        # Older QwenPaw builds do not expose /chats/{id}/messages; the chat
        # detail endpoint still returns the bounded history.
        detail = await self._local_json(
            client,
            "/api/chats/" + quote(chat_id),
            params={
                "full_history": "false",
                "include_app_owned": "false",
            },
        )
        if isinstance(detail, dict):
            batch = detail.get("messages") or []
            if isinstance(batch, list):
                return batch[-SYNC_MESSAGE_LIMIT:]
        return []

    @staticmethod
    def _content_blocks(message: dict[str, Any]) -> list[Any]:
        content = message.get("content")
        return content if isinstance(content, list) else []

    @classmethod
    def _message_text(cls, message: dict[str, Any]) -> str:
        parts: list[str] = []
        for block in cls._content_blocks(message):
            if not isinstance(block, dict):
                continue
            block_type = str(block.get("type") or "").lower()
            if block_type == "text" and block.get("text"):
                parts.append(str(block["text"]))
            elif block_type in {"thinking", "reasoning"}:
                text = block.get("thinking") or block.get("text")
                if text:
                    parts.append(str(text))
        return "\n".join(parts).strip()

    @classmethod
    def _tool_call_text(cls, message: dict[str, Any]) -> str:
        parts: list[str] = []
        for block in cls._content_blocks(message):
            if not isinstance(block, dict):
                continue
            block_type = str(block.get("type") or "").lower()
            data = block.get("data") if isinstance(block.get("data"), dict) else {}
            name = data.get("name") or block.get("name") or ""
            args = data.get("arguments")
            if args is None:
                args = block.get("input", block.get("raw_input"))
            if name or args is not None:
                label = str(name or "tool")
                if args is not None:
                    label += " " + str(args)
                parts.append(label.strip())
        return "\n".join(parts).strip()

    @classmethod
    def _tool_output_text(cls, message: dict[str, Any]) -> str:
        parts: list[str] = []
        for block in cls._content_blocks(message):
            if not isinstance(block, dict):
                continue
            data = block.get("data") if isinstance(block.get("data"), dict) else {}
            output = data.get("output")
            if output is None:
                output = block.get("output")
            if output is not None:
                parts.append(str(output))
        return "\n".join(parts).strip()

    @classmethod
    def _normalize_messages(
        cls,
        messages: list[Any],
    ) -> list[dict[str, Any]]:
        reasoning_types = {"reasoning"}
        tool_call_types = {"plugin_call", "function_call", "mcp_tool_call"}
        tool_output_types = {
            "plugin_call_output",
            "function_call_output",
            "mcp_tool_call_output",
        }
        normalized: list[dict[str, Any]] = []
        for message in messages:
            if not isinstance(message, dict):
                continue
            role = str(message.get("role") or "")
            message_type = str(message.get("type") or "message").lower()
            kind = ""
            text = ""
            if message_type in reasoning_types:
                kind = "reasoning"
                text = cls._message_text(message)
            elif message_type in tool_call_types:
                kind = "tool"
                text = cls._tool_call_text(message)
            elif message_type in tool_output_types:
                kind = "tool_output"
                text = cls._tool_output_text(message)
                role = "tool"
            elif role in {"user", "assistant"} and message_type in {"", "message"}:
                kind = "message"
                text = cls._message_text(message)
            if not kind or not text:
                continue
            if len(text) > SYNC_MAX_TEXT:
                text = text[:SYNC_MAX_TEXT] + "…"
            normalized.append(
                {
                    "id": str(message.get("id") or ""),
                    "role": role or "assistant",
                    "type": kind,
                    "text": text,
                },
            )
        return normalized

    async def _sync_once(self, ws: Any) -> None:
        async with httpx.AsyncClient(timeout=90) as client:
            chats = await self._local_json(
                client,
                "/api/chats",
                params={"include_app_owned": "false"},
            )
            if isinstance(chats, list):
                chats = sorted(
                    chats,
                    key=lambda chat: str(chat.get("updated_at") or ""),
                    reverse=True,
                )[:SYNC_CHAT_LIMIT]
                payload: list[dict[str, Any]] = []
                changed: list[dict[str, Any]] = []
                for chat in chats:
                    if not isinstance(chat, dict):
                        continue
                    chat_id = str(chat.get("id") or "").strip()
                    if not chat_id:
                        continue
                    updated_at = str(chat.get("updated_at") or "")
                    payload.append(
                        {
                            "id": chat_id,
                            "name": str(chat.get("name") or ""),
                            "session_id": str(chat.get("session_id") or ""),
                            "user_id": str(chat.get("user_id") or ""),
                            "channel": str(chat.get("channel") or ""),
                            "agent_id": self.args.agent,
                            "status": str(chat.get("status") or ""),
                            "source": str(chat.get("source") or "chat"),
                            "created_at": str(chat.get("created_at") or ""),
                            "updated_at": updated_at,
                            "message_count": 0,
                        },
                    )
                    if self._synced_chats.get(chat_id) != updated_at:
                        changed.append({"id": chat_id, "updated_at": updated_at})
                await self._send(ws, {"type": "sync_chats", "chats": payload})

                for chat in changed:
                    chat_id = chat["id"]
                    try:
                        raw = await self._fetch_messages(client, chat_id)
                        messages = self._normalize_messages(raw)
                        await self._send(
                            ws,
                            {
                                "type": "sync_messages",
                                "chat_id": chat_id,
                                "messages": messages,
                            },
                        )
                        self._synced_chats[chat_id] = chat["updated_at"]
                    except asyncio.CancelledError:
                        raise
                    except Exception:  # noqa: BLE001 - retry next cycle
                        logger.exception(
                            "Device mirror: chat %s sync failed",
                            chat_id,
                        )

            jobs = await self._local_json(client, "/api/cron/jobs")
            if isinstance(jobs, list):
                jobs = [job for job in jobs[:50] if isinstance(job, dict)]
                runs: list[dict[str, Any]] = []
                for job in jobs:
                    job_id = str(job.get("id") or "").strip()
                    if not job_id:
                        continue
                    history = await self._local_json(
                        client,
                        "/api/cron/jobs/" + quote(job_id) + "/history",
                    )
                    if not isinstance(history, list):
                        continue
                    for record in history[:SYNC_CRON_HISTORY]:
                        if not isinstance(record, dict):
                            continue
                        runs.append(
                            {
                                "job_id": job_id,
                                "run_at": str(record.get("run_at") or ""),
                                "status": str(record.get("status") or ""),
                                "error": str(record.get("error") or ""),
                                "trigger": str(record.get("trigger") or ""),
                            },
                        )
                await self._send(
                    ws,
                    {"type": "sync_cron", "jobs": jobs, "runs": runs},
                )

    # ------------------------------------------------------------------
    async def _send(self, ws: Any, payload: dict[str, Any]) -> None:
        async with self._send_lock:
            await ws.send(json.dumps(payload, ensure_ascii=False, default=str))


def _assistant_text(data: dict[str, Any]) -> str:
    """Extract the latest full assistant text from one console SSE event."""
    output = data.get("output")
    if not isinstance(output, list):
        return ""
    lines: list[str] = []
    for message in output:
        if not isinstance(message, dict) or message.get("role") != "assistant":
            continue
        if message.get("type") not in (None, "", "message"):
            continue
        for block in message.get("content") or []:
            if isinstance(block, dict) and block.get("type") == "text":
                text = block.get("text")
                if text:
                    lines.append(str(text))
    return "\n".join(lines).strip()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Connect this computer's QwenPaw to a Node Hub.",
    )
    parser.add_argument(
        "--hub",
        default=os.environ.get("NODE_HUB_URL", ""),
        help="Hub address, e.g. ws://nas:8088 (env NODE_HUB_URL)",
    )
    parser.add_argument(
        "--token",
        default=os.environ.get("NODE_HUB_TOKEN", ""),
        help="Node token created in the hub UI (env NODE_HUB_TOKEN)",
    )
    parser.add_argument(
        "--node-id",
        default=os.environ.get("NODE_HUB_ID", ""),
        help="Stable node id (env NODE_HUB_ID, default: hostname)",
    )
    parser.add_argument(
        "--name",
        default=os.environ.get("NODE_HUB_NAME", ""),
        help="Display name shown in the hub (env NODE_HUB_NAME)",
    )
    parser.add_argument(
        "--local",
        default=os.environ.get("QWENPAW_LOCAL_URL", "http://127.0.0.1:8088"),
        help="Local QwenPaw base URL (env QWENPAW_LOCAL_URL)",
    )
    parser.add_argument(
        "--agent",
        default=os.environ.get("QWENPAW_AGENT_ID", "default"),
        help="Agent id used for local chats (env QWENPAW_AGENT_ID)",
    )
    parser.add_argument(
        "--local-token",
        default=os.environ.get("QWENPAW_LOCAL_TOKEN", ""),
        help="Bearer token if local auth is enabled (env QWENPAW_LOCAL_TOKEN)",
    )
    parser.add_argument(
        "--auto-approve",
        action="store_true",
        default=os.environ.get("NODE_HUB_AUTO_APPROVE", "").lower()
        in {"1", "true", "yes"},
        help="Approve tool approvals automatically on this machine",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("NODE_HUB_LOG_LEVEL", "INFO"),
        help="DEBUG / INFO / WARNING",
    )
    args = parser.parse_args(argv)
    if not args.hub:
        parser.error("--hub (or NODE_HUB_URL) is required")
    if not args.token:
        parser.error("--token (or NODE_HUB_TOKEN) is required")
    return args


def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    agent = NodeAgent(args)
    try:
        asyncio.run(agent.run())
    except KeyboardInterrupt:
        logger.info("Stopped by user")
        sys.exit(0)


if __name__ == "__main__":
    main()