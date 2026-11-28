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
import json
import logging
import os
import platform
import socket
import sys
import time
from typing import Any
from urllib.parse import urlencode, urlsplit, urlunsplit

import httpx
import websockets

logger = logging.getLogger("node-hub-agent")

HEARTBEAT_SECONDS = 15.0
APPROVAL_POLL_SECONDS = 4.0


def _default_node_id() -> str:
    raw = socket.gethostname().lower()
    clean = "".join(ch if ch.isalnum() or ch in "._-" else "-" for ch in raw)
    return clean.strip("-")[:64] or "node"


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


class NodeAgent:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.hub_url = _hub_ws_url(args.hub)
        self.local = _local_base(args.local)
        self.node_id = args.node_id or _default_node_id()
        self.name = args.name or socket.gethostname()
        self._send_lock = asyncio.Lock()
        self._queue: asyncio.Queue = asyncio.Queue()
        self._running: dict[str, asyncio.Task] = {}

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
                    await self._session(ws)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on any failure
                logger.warning("Hub connection lost: %s", exc)
            delay = backoff
            backoff = min(backoff * 2, 30.0)
            logger.info("Reconnecting in %.0fs", delay)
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
                    "version": "0.1.0",
                    "local": self.local,
                },
            },
        )

        worker = asyncio.create_task(self._worker(ws))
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
            worker.cancel()
            for task in list(self._running.values()):
                task.cancel()
            await asyncio.gather(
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
            "user_id": f"node-hub:{self.node_id}",
            "channel": "console",
        }
        headers = {"Content-Type": "application/json", "X-Agent-Id": self.args.agent}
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
                        self._watch_approvals(client, ws, task_id, session_id),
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
    ) -> None:
        """Surface (or auto-resolve) tool approvals raised on this machine."""
        seen: set[str] = set()
        headers = {"X-Agent-Id": self.args.agent}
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

            for item in pending:
                request_id = str(item.get("request_id") or "")
                if not request_id or request_id in seen:
                    continue
                seen.add(request_id)
                if not self.args.auto_approve:
                    await self._send(
                        ws,
                        {"type": "approval", "task_id": task_id, "data": item},
                    )
                    continue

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
                            "session_id": item.get("session_id") or session_id,
                        },
                        headers=headers,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception("Auto-approve failed for %s", request_id)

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