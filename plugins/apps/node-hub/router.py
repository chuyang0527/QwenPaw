# -*- coding: utf-8 -*-
"""HTTP + WebSocket surface for the Node Hub plugin."""

from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from pydantic import BaseModel, Field

from hub import (
    FRAME_TIMEOUT_SECONDS,
    get_hub,
    hash_token,
    new_token,
)

router = APIRouter()

_UI_FILE = Path(__file__).resolve().parent / "ui" / "index.html"
_NODE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


# ----------------------------------------------------------------------
# Request bodies
# ----------------------------------------------------------------------
class NodeCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=80)
    node_id: str = Field(default="", max_length=64)


class TaskCreateRequest(BaseModel):
    node: str = Field(..., min_length=1, max_length=64)
    prompt: str = Field(..., min_length=1, max_length=200_000)
    session_id: str = Field(default="", max_length=200)


# ----------------------------------------------------------------------
# UI
# ----------------------------------------------------------------------
@router.get("/", include_in_schema=False)
async def index() -> RedirectResponse:
    return RedirectResponse(url="ui")


@router.get("/ui", response_class=HTMLResponse, include_in_schema=False)
async def ui() -> HTMLResponse:
    html = _UI_FILE.read_text(encoding="utf-8")
    return HTMLResponse(
        html,
        headers={"Cache-Control": "no-store"},
    )


# ----------------------------------------------------------------------
# Nodes
# ----------------------------------------------------------------------
@router.get("/nodes")
async def list_nodes() -> dict[str, Any]:
    hub = get_hub()
    nodes = [hub.node_view(node["node_id"]) for node in hub.store.list_nodes()]
    return {"nodes": nodes, "online": hub.online_nodes()}


@router.post("/nodes")
async def create_node(body: NodeCreateRequest) -> dict[str, Any]:
    hub = get_hub()
    node_id = body.node_id.strip() or _slugify(body.name)
    if not _NODE_ID_RE.match(node_id):
        raise HTTPException(
            400,
            "node_id 只能包含字母、数字、点、下划线和短横线，且以字母或数字开头",
        )
    if hub.store.get_node(node_id) is not None:
        raise HTTPException(409, f"节点 {node_id} 已存在")

    token = new_token()
    hub.store.create_node(
        node_id=node_id,
        name=body.name.strip(),
        token_hash=hash_token(token),
    )
    return {
        "node": hub.node_view(node_id),
        # The plaintext token is deliberately returned only once.
        "token": token,
    }


@router.post("/nodes/{node_id}/rotate")
async def rotate_token(node_id: str) -> dict[str, Any]:
    hub = get_hub()
    if hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    token = new_token()
    hub.store.rotate_token(node_id, hash_token(token))
    return {"node_id": node_id, "token": token}


@router.delete("/nodes/{node_id}")
async def delete_node(node_id: str) -> dict[str, Any]:
    hub = get_hub()
    if not hub.store.delete_node(node_id):
        raise HTTPException(404, "节点不存在")
    return {"deleted": node_id}


# ----------------------------------------------------------------------
# Tasks
# ----------------------------------------------------------------------
@router.get("/tasks")
async def list_tasks(limit: int = Query(50, ge=1, le=500)) -> dict[str, Any]:
    hub = get_hub()
    return {"tasks": hub.store.list_tasks(limit)}


@router.post("/tasks")
async def create_task(body: TaskCreateRequest) -> dict[str, Any]:
    hub = get_hub()
    node_id = hub.resolve_node(body.node)
    if node_id is None:
        raise HTTPException(404, f"节点不存在：{body.node}")
    task = await hub.dispatch(node_id, body.prompt, body.session_id.strip())
    return {"task": task}


@router.get("/tasks/{task_id}")
async def get_task(task_id: str) -> dict[str, Any]:
    hub = get_hub()
    task = hub.store.get_task(task_id)
    if task is None:
        raise HTTPException(404, "任务不存在")
    return {"task": task}


@router.get("/tasks/{task_id}/events")
async def task_events(
    task_id: str,
    after: int = Query(0, ge=0),
    limit: int = Query(1000, ge=1, le=5000),
) -> dict[str, Any]:
    hub = get_hub()
    if hub.store.get_task(task_id) is None:
        raise HTTPException(404, "任务不存在")
    return {"events": hub.store.list_events(task_id, after=after, limit=limit)}


@router.post("/tasks/{task_id}/cancel")
async def cancel_task(task_id: str) -> dict[str, Any]:
    hub = get_hub()
    if not await hub.cancel(task_id):
        raise HTTPException(409, "任务不存在或已结束")
    return {"cancelled": task_id}


# ----------------------------------------------------------------------
# Live event stream (Server-Sent Events for the browser UI)
# ----------------------------------------------------------------------
@router.get("/events")
async def event_stream() -> StreamingResponse:
    hub = get_hub()

    async def generate():
        queue = hub.subscribe()
        try:
            yield f"data: {json.dumps(hub.snapshot(), ensure_ascii=False)}\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                yield f"data: {json.dumps(event, ensure_ascii=False, default=str)}\n\n"
        finally:
            hub.unsubscribe(queue)

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ----------------------------------------------------------------------
# Node WebSocket
# ----------------------------------------------------------------------
@router.websocket("/ws")
async def node_socket(
    websocket: WebSocket,
    token: str = Query(""),
    node_id: str = Query(""),
) -> None:
    hub = get_hub()
    if not node_id or not hub.authorize(node_id, token):
        # Reject before the handshake completes so a bad token never
        # becomes a live connection.
        await websocket.close(code=4401)
        return

    await websocket.accept()
    await hub.attach(node_id, websocket)
    try:
        while True:
            raw = await asyncio.wait_for(
                websocket.receive_text(),
                timeout=FRAME_TIMEOUT_SECONDS,
            )
            await hub.handle_frame(node_id, raw)
    except asyncio.TimeoutError:
        try:
            await websocket.close(code=4408)
        except Exception:  # noqa: BLE001
            pass
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa: BLE001
        pass
    finally:
        await hub.detach(node_id, websocket)


# ----------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------
def _slugify(name: str) -> str:
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", name.strip()).strip("-")
    return slug[:64] or ("node-" + str(int(time.time())))