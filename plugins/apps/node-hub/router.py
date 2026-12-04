# -*- coding: utf-8 -*-
"""HTTP + WebSocket surface for the Node Hub plugin."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import time
import uuid
import zipfile
from pathlib import Path
from typing import Any
from urllib.parse import quote, urljoin

import httpx
from fastapi import APIRouter, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import (
    HTMLResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from pydantic import BaseModel, Field

from qwenpaw.constant import WORKING_DIR

from hub import (
    FRAME_TIMEOUT_SECONDS,
    LOCAL_NODE_ID,
    get_hub,
    hash_token,
    new_token,
)
from embedded_node import NodeConfig, get_embedded, public_config
from weknora import (
    WeKnoraConfig,
    WeKnoraError,
    load_config as load_library_config,
    public_config as library_public_config,
    probe as probe_library,
    save_config as save_library_config,
)

router = APIRouter()

_UI_FILE = Path(__file__).resolve().parent / "ui" / "index.html"
_MOBILE_UI_FILE = Path(__file__).resolve().parent / "ui" / "mobile.html"
_NODE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_UPDATE_MANIFEST_URLS = tuple(
    url
    for url in (
        os.environ.get("NODE_HUB_UPDATE_URL", "").strip(),
        "https://raw.githubusercontent.com/chuyang0527/QwenPaw/main/"
        "plugins/apps/node-hub/release/version.json",
        "https://cdn.jsdelivr.net/gh/chuyang0527/QwenPaw@main/"
        "plugins/apps/node-hub/release/version.json",
    )
    if url
)


def _current_version() -> str:
    try:
        manifest = json.loads(
            (Path(__file__).resolve().parent / "plugin.json").read_text(
                encoding="utf-8",
            ),
        )
        return str(manifest.get("version") or "0.0.0")
    except (OSError, ValueError):
        return "0.0.0"


def _version_key(value: str) -> tuple[int, ...]:
    parts = [int(part) for part in re.findall(r"\d+", str(value))[:4]]
    return tuple(parts) or (0,)


def _release_root() -> Path:
    override = os.environ.get("NODE_HUB_RELEASE_DIR", "").strip()
    if override:
        return Path(override).expanduser()
    return Path(WORKING_DIR) / "node-hub" / "release"


def _update_settings() -> dict[str, Any]:
    path = Path(WORKING_DIR) / "node-hub" / "update.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _release_from_dir(root_value: str) -> dict[str, Any] | None:
    """Read ``version.json`` + source from a local/UNC/mounted directory."""
    if not root_value:
        return None
    root = Path(root_value).expanduser()
    manifest = root / "version.json"
    if not manifest.is_file():
        return None
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    version = str(data.get("version") or "")
    if not version:
        return None
    source = root / "node-hub"
    if not (source / "plugin.json").is_file():
        zip_name = str(data.get("zip") or "")
        zip_path = (root / zip_name) if zip_name else None
        if zip_path is None or not zip_path.is_file():
            return None
        staging = Path(WORKING_DIR) / "node-hub" / "release-staging"
        try:
            if staging.exists():
                shutil.rmtree(staging)
            staging.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(zip_path) as archive:
                archive.extractall(staging)
            candidate = staging / "node-hub"
            source = candidate if candidate.is_dir() else staging
        except (OSError, zipfile.BadZipFile):
            return None
    if not (source / "plugin.json").is_file():
        return None
    return {
        "version": version,
        "notes": str(data.get("notes") or ""),
        "source": str(source),
        "manifest": str(manifest),
    }


def _local_release() -> dict[str, Any] | None:
    return _release_from_dir(str(_release_root()))


def _shared_release() -> dict[str, Any] | None:
    settings = _update_settings()
    root = os.environ.get("NODE_HUB_UPDATE_DIR", "").strip() or str(
        settings.get("dir") or "",
    ).strip()
    return _release_from_dir(root)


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
    user_id: str = Field(default="", max_length=200)
    channel: str = Field(default="", max_length=64)
    agent_id: str = Field(default="", max_length=100)
    approval_level: str = Field(default="", max_length=32)
    group_id: str = Field(default="", max_length=64)


class GroupCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=80)
    node_ids: list[str] = Field(default_factory=list, max_length=50)


class GroupUpdateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=80)
    node_ids: list[str] = Field(default_factory=list, max_length=50)


class ApprovalDecisionRequest(BaseModel):
    request_id: str = Field(..., min_length=1, max_length=200)
    decision: str = Field(..., pattern="^(approve|deny)$")
    session_id: str = Field(default="", max_length=200)
    reason: str = Field(default="", max_length=2000)
    scope: str | None = Field(default=None, max_length=32)


class NodeConfigRequest(BaseModel):
    enabled: bool = False
    hub_url: str = Field(default="", max_length=500)
    node_id: str = Field(default="", max_length=64)
    name: str = Field(default="", max_length=80)
    token: str | None = Field(default=None, max_length=500)
    auto_approve: bool = False
    agent: str = Field(default="default", max_length=64)


class CronProxyRequest(BaseModel):
    node: str = Field(..., min_length=1, max_length=64)
    method: str = Field(..., pattern="^(GET|POST|PUT|DELETE)$")
    path: str = Field(..., min_length=1, max_length=300)
    body: Any = None


class LibraryUploadRequest(BaseModel):
    node: str = Field(..., min_length=1, max_length=64)
    path: str = Field(..., min_length=1, max_length=1024)
    session_id: str = Field(default="", max_length=200)
    user_id: str = Field(default="", max_length=200)
    channel: str = Field(default="", max_length=64)


class LibraryBatchUploadRequest(BaseModel):
    node: str = Field(..., min_length=1, max_length=64)
    paths: list[str] = Field(..., min_length=1, max_length=200)
    session_id: str = Field(default="", max_length=200)
    user_id: str = Field(default="", max_length=200)
    channel: str = Field(default="", max_length=64)


class LibraryConfigRequest(BaseModel):
    """WeKnora MCP endpoint used by the "upload to library" button."""

    url: str = Field(default="", max_length=1000)
    token: str | None = Field(default=None, max_length=1000)
    clear_token: bool = False
    knowledge_base_id: str = Field(default="", max_length=300)
    tool: str = Field(default="", max_length=100)
    publish: bool = True
    enabled: bool = True
    mode: str = Field(default="auto", max_length=20)
    mcp_name: str = Field(default="", max_length=200)


class ChatActionRequest(BaseModel):
    action: str = Field(..., pattern="^(pin|delete)$")
    pinned: bool = False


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


@router.get("/m", response_class=HTMLResponse, include_in_schema=False)
async def mobile_ui() -> HTMLResponse:
    """Phone-first chat UI: cloud by default, switchable devices."""
    html = _MOBILE_UI_FILE.read_text(encoding="utf-8")
    return HTMLResponse(
        html,
        headers={"Cache-Control": "no-store"},
    )


# ----------------------------------------------------------------------
# Online update
# ----------------------------------------------------------------------
async def _github_head_url(client: httpx.AsyncClient, url: str) -> str:
    """Pin a raw GitHub ``main`` URL to its current commit to bypass CDN cache."""
    marker = "raw.githubusercontent.com/"
    if marker not in url or "/main/" not in url:
        return ""
    try:
        tail = url.split(marker, 1)[1]
        owner_repo, rest = tail.split("/main/", 1)
        api = f"https://api.github.com/repos/{owner_repo}/commits/main"
        response = await client.get(
            api,
            headers={"Accept": "application/vnd.github+json"},
        )
        response.raise_for_status()
        sha = str(response.json().get("sha") or "")
        if sha:
            return f"https://raw.githubusercontent.com/{owner_repo}/{sha}/{rest}"
    except Exception:  # noqa: BLE001 - fall back to the branch URL
        return ""
    return ""


@router.get("/update")
async def check_update() -> dict[str, Any]:
    """Compare the installed version with the local or online manifest."""
    current = _current_version()
    settings = _update_settings()
    shared = _shared_release()
    if shared and shared["version"]:
        newer = _version_key(shared["version"]) > _version_key(current)
        return {
            "current": current,
            "latest": shared["version"],
            "has_update": newer,
            "zip": "",
            "source": shared["source"] if newer else "",
            "notes": shared["notes"],
            "manifest_url": shared["manifest"],
            "local": True,
            "shared": True,
        }

    custom_url = os.environ.get("NODE_HUB_UPDATE_URL", "").strip() or str(
        settings.get("url") or "",
    ).strip()
    if not custom_url:
        local = _local_release()
        if local and local["version"]:
            newer = _version_key(local["version"]) > _version_key(current)
            return {
                "current": current,
                "latest": local["version"],
                "has_update": newer,
                "zip": "",
                "source": local["source"] if newer else "",
                "notes": local["notes"],
                "manifest_url": local["manifest"],
                "local": True,
                "shared": False,
            }

    manifest = None
    manifest_url = ""
    last_error: Exception | None = None
    async with httpx.AsyncClient(
        timeout=15,
        follow_redirects=True,
    ) as client:
        candidates: list[str] = []
        urls: list[str] = []
        if custom_url:
            urls.append(custom_url)
        for value in _UPDATE_MANIFEST_URLS:
            if value not in urls:
                urls.append(value)
        for url in urls:
            pinned = await _github_head_url(client, url)
            if pinned:
                candidates.append(pinned)
            candidates.append(url)
        for url in candidates:
            try:
                response = await client.get(
                    url,
                    headers={"Cache-Control": "no-cache"},
                )
                response.raise_for_status()
                manifest = response.json()
                manifest_url = url
                break
            except Exception as exc:  # noqa: BLE001 - try the next mirror
                last_error = exc
    if manifest is None:
        raise HTTPException(
            502,
            "检查更新失败："
            + (type(last_error).__name__ if last_error else "无法访问更新源"),
        )

    latest = str(manifest.get("version") or "")
    zip_url = str(manifest.get("zip") or "")
    if zip_url:
        zip_url = urljoin(manifest_url, zip_url)
    return {
        "current": current,
        "latest": latest,
        "has_update": bool(latest) and _version_key(latest) > _version_key(current),
        "zip": zip_url,
        "source": "",
        "notes": str(manifest.get("notes") or ""),
        "manifest_url": manifest_url,
        "local": False,
        "shared": False,
    }


# ----------------------------------------------------------------------
# This QwenPaw as a node of another Hub
# ----------------------------------------------------------------------
@router.get("/node/config")
async def get_node_config() -> dict[str, Any]:
    embedded = get_embedded()
    return public_config(embedded.config(), embedded.status())


@router.put("/node/config")
async def put_node_config(body: NodeConfigRequest) -> dict[str, Any]:
    embedded = get_embedded()
    current = embedded.config()
    token = (body.token or "").strip() or current.token
    config = NodeConfig(
        enabled=body.enabled,
        hub_url=body.hub_url.strip(),
        node_id=body.node_id.strip(),
        name=body.name.strip(),
        token=token,
        auto_approve=body.auto_approve,
        agent=(body.agent or "default").strip() or "default",
    )
    await embedded.restart(config)
    return public_config(config, embedded.status())


@router.post("/node/stop")
async def stop_node() -> dict[str, Any]:
    embedded = get_embedded()
    config = embedded.disable()
    await embedded.restart(config)
    return public_config(config, embedded.status())


# ----------------------------------------------------------------------
# Nodes
# ----------------------------------------------------------------------
@router.get("/nodes")
async def list_nodes() -> dict[str, Any]:
    hub = get_hub()
    return {"nodes": hub.node_views(), "online": hub.online_nodes()}


@router.post("/nodes")
async def create_node(body: NodeCreateRequest) -> dict[str, Any]:
    hub = get_hub()
    node_id = body.node_id.strip() or _slugify(body.name)
    if node_id == LOCAL_NODE_ID:
        raise HTTPException(409, "cloud 是内置云端节点，请换一个 ID")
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
    if node_id == LOCAL_NODE_ID:
        raise HTTPException(400, "内置云端节点不需要令牌")
    hub = get_hub()
    if hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    token = new_token()
    hub.store.rotate_token(node_id, hash_token(token))
    return {"node_id": node_id, "token": token}


@router.delete("/nodes/{node_id}")
async def delete_node(node_id: str) -> dict[str, Any]:
    if node_id == LOCAL_NODE_ID:
        raise HTTPException(400, "内置云端节点不能删除")
    hub = get_hub()
    if not hub.store.delete_node(node_id):
        raise HTTPException(404, "节点不存在")
    return {"deleted": node_id}


# ----------------------------------------------------------------------
# Collaboration groups
# ----------------------------------------------------------------------
def _group_view(hub: Any, group: dict[str, Any]) -> dict[str, Any]:
    return {
        **group,
        "members": [
            hub.node_view(node_id) for node_id in group["node_ids"]
        ],
    }


@router.get("/groups")
async def list_groups() -> dict[str, Any]:
    hub = get_hub()
    return {
        "groups": [
            _group_view(hub, group) for group in hub.store.list_groups()
        ],
    }


@router.post("/groups")
async def create_group(body: GroupCreateRequest) -> dict[str, Any]:
    hub = get_hub()
    node_ids = [
        node_id
        for node_id in dict.fromkeys(body.node_ids)
        if node_id and node_id != LOCAL_NODE_ID
    ]
    if not node_ids:
        raise HTTPException(400, "请至少选择一个成员节点")
    for node_id in node_ids:
        if hub.store.get_node(node_id) is None:
            raise HTTPException(404, f"节点不存在：{node_id}")
    group = hub.store.create_group(
        group_id="g-" + uuid.uuid4().hex[:10],
        name=body.name.strip(),
        session_id="group-" + uuid.uuid4().hex[:12],
        node_ids=node_ids,
    )
    return {"group": _group_view(hub, group)}


@router.delete("/groups/{group_id}")
async def delete_group(group_id: str) -> dict[str, Any]:
    hub = get_hub()
    if not hub.store.delete_group(group_id):
        raise HTTPException(404, "群组不存在")
    return {"deleted": group_id}


@router.put("/groups/{group_id}")
async def update_group(
    group_id: str,
    body: GroupUpdateRequest,
) -> dict[str, Any]:
    hub = get_hub()
    if hub.store.get_group(group_id) is None:
        raise HTTPException(404, "群组不存在")
    node_ids = [
        node_id
        for node_id in dict.fromkeys(body.node_ids)
        if node_id and node_id != LOCAL_NODE_ID
    ]
    if not node_ids:
        raise HTTPException(400, "请至少选择一个成员节点")
    for node_id in node_ids:
        if hub.store.get_node(node_id) is None:
            raise HTTPException(404, f"节点不存在：{node_id}")
    group = hub.store.update_group(group_id, body.name.strip(), node_ids)
    if group is None:
        raise HTTPException(404, "群组不存在")
    return {"group": _group_view(hub, group)}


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
    if body.group_id:
        if hub.store.get_group(body.group_id) is None:
            raise HTTPException(404, "群组不存在")
        # A group task is always handled by the cloud lead agent.
        node_id = LOCAL_NODE_ID
    else:
        node_id = hub.resolve_node(body.node)
        if node_id is None:
            raise HTTPException(404, f"节点不存在：{body.node}")
    task = await hub.dispatch(
        node_id,
        body.prompt,
        body.session_id.strip(),
        user_id=body.user_id.strip(),
        channel=body.channel.strip(),
        agent_id=body.agent_id.strip(),
        approval_level=body.approval_level.strip().upper(),
        group_id=body.group_id.strip(),
    )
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


@router.post("/tasks/{task_id}/approval")
async def decide_approval(
    task_id: str,
    body: ApprovalDecisionRequest,
) -> dict[str, Any]:
    hub = get_hub()
    ok = await hub.decide_approval(
        task_id,
        body.request_id,
        body.decision,
        session_id=body.session_id,
        reason=body.reason,
        scope=body.scope,
    )
    if not ok:
        raise HTTPException(409, "审批失败：任务不存在、已结束或设备离线")
    return {"ok": True, "request_id": body.request_id}


@router.get("/tasks/{task_id}/artifact")
async def get_artifact(
    task_id: str,
    path: str = Query(..., min_length=1, max_length=1024),
    mode: str = Query("preview", pattern="^(preview|download)$"),
) -> Response:
    """Relay a file produced by the task's device to the phone."""
    hub = get_hub()
    try:
        artifact = await hub.request_artifact(task_id, path, mode)
    except RuntimeError as exc:
        status = 404 if "不存在" in str(exc) else 409
        raise HTTPException(status, str(exc)) from exc
    filename = str(artifact.get("filename") or "artifact").replace('"', "")
    disposition = "inline" if mode == "preview" else "attachment"
    quoted = quote(filename)
    if quoted == filename:
        content_disposition = f'{disposition}; filename="{filename}"'
    else:
        content_disposition = (
            f"{disposition}; filename*=utf-8''{quoted}"
        )
    return Response(
        content=artifact["data"],
        media_type=artifact.get("content_type") or "application/octet-stream",
        headers={
            "Content-Disposition": content_disposition,
            "Cache-Control": "no-store",
        },
    )


@router.get("/devices/{node_id}/artifact")
async def get_device_artifact(
    node_id: str,
    path: str = Query(..., min_length=1, max_length=1024),
    mode: str = Query("preview", pattern="^(preview|download)$"),
    session_id: str = Query("", max_length=200),
    chat_id: str = Query("", max_length=200),
) -> Response:
    """Relay a file from one device (cron results, chat history, ...)."""
    hub = get_hub()
    if node_id != LOCAL_NODE_ID and hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    try:
        artifact = await hub.request_device_artifact(
            node_id,
            path,
            mode,
            session_id,
            chat_id,
        )
    except RuntimeError as exc:
        status = 404 if "不存在" in str(exc) else 409
        raise HTTPException(status, str(exc)) from exc
    filename = str(artifact.get("filename") or "artifact").replace('"', "")
    disposition = "inline" if mode == "preview" else "attachment"
    quoted = quote(filename)
    if quoted == filename:
        content_disposition = f'{disposition}; filename="{filename}"'
    else:
        content_disposition = f"{disposition}; filename*=utf-8''{quoted}"
    return Response(
        content=artifact["data"],
        media_type=artifact.get("content_type") or "application/octet-stream",
        headers={
            "Content-Disposition": content_disposition,
            "Cache-Control": "no-store",
        },
    )


@router.post("/devices/{node_id}/library")
async def upload_device_library(
    node_id: str,
    body: LibraryUploadRequest,
) -> dict[str, Any]:
    """Upload one artifact to WeKnora (agent call or direct MCP)."""
    hub = get_hub()
    if node_id != LOCAL_NODE_ID and hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    try:
        return await hub.upload_device_artifacts_to_library(
            node_id,
            [body.path],
            body.session_id,
            user_id=body.user_id,
            channel=body.channel,
        )
    except RuntimeError as exc:
        status = 404 if "不存在" in str(exc) else 409
        raise HTTPException(status, str(exc)) from exc


@router.post("/devices/{node_id}/library/batch")
async def upload_device_library_batch(
    node_id: str,
    body: LibraryBatchUploadRequest,
) -> dict[str, Any]:
    """Upload several artifacts in one agent turn."""
    hub = get_hub()
    if node_id != LOCAL_NODE_ID and hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    try:
        return await hub.upload_device_artifacts_to_library(
            node_id,
            body.paths,
            body.session_id,
            user_id=body.user_id,
            channel=body.channel,
        )
    except RuntimeError as exc:
        status = 404 if "不存在" in str(exc) else 409
        raise HTTPException(status, str(exc)) from exc


# ----------------------------------------------------------------------
# Knowledge library (WeKnora MCP)
# ----------------------------------------------------------------------
@router.get("/library/config")
async def get_library_config() -> dict[str, Any]:
    """Return the saved WeKnora MCP configuration (token masked)."""
    return library_public_config(load_library_config())


@router.put("/library/config")
async def put_library_config(body: LibraryConfigRequest) -> dict[str, Any]:
    """Save the WeKnora MCP endpoint used by the upload button."""
    current = load_library_config()
    token = current.token
    if body.clear_token:
        token = ""
    elif body.token is not None and body.token.strip():
        token = body.token.strip()

    config = WeKnoraConfig(
        url=body.url.strip(),
        token=token,
        knowledge_base_id=body.knowledge_base_id.strip(),
        tool=body.tool.strip(),
        publish=body.publish,
        enabled=body.enabled,
        mode=(body.mode or "auto").strip().lower(),
        mcp_name=body.mcp_name.strip(),
    )
    save_library_config(config)
    return library_public_config(config)


@router.post("/library/test")
async def test_library() -> dict[str, Any]:
    """Initialize the configured endpoint and list its tools."""
    config = load_library_config()
    if not config.url:
        raise HTTPException(400, "请先填写 WeKnora MCP 地址")
    try:
        result = await probe_library(config.url, config.token)
    except WeKnoraError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {**result, "ready": config.ready}


@router.post("/cron/proxy")
async def cron_proxy(body: CronProxyRequest) -> dict[str, Any]:
    """Relay one allowlisted cron API call to the selected device."""
    hub = get_hub()
    node_id = hub.resolve_node(body.node)
    if node_id is None:
        raise HTTPException(404, f"节点不存在：{body.node}")
    try:
        return await hub.request_cron(
            node_id,
            body.method,
            body.path,
            body.body,
        )
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.get("/devices/{node_id}/chats")
async def device_chats(
    node_id: str,
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, Any]:
    """List chats mirrored from one device."""
    hub = get_hub()
    if hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    return {"chats": hub.store.list_device_chats(node_id, limit)}


@router.post("/devices/{node_id}/chats/{chat_id}/action")
async def device_chat_action(
    node_id: str,
    chat_id: str,
    body: ChatActionRequest,
) -> dict[str, Any]:
    """Pin or delete one chat on a device."""
    hub = get_hub()
    if node_id != LOCAL_NODE_ID and hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    try:
        return await hub.device_chat_action(
            node_id,
            chat_id,
            body.action,
            body.pinned,
        )
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.get("/devices/{node_id}/chats/{chat_id}/messages")
async def device_messages(
    node_id: str,
    chat_id: str,
    limit: int = Query(200, ge=1, le=500),
) -> dict[str, Any]:
    """Read mirrored messages for one device chat."""
    hub = get_hub()
    if hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    return {
        "messages": hub.store.get_device_messages(node_id, chat_id, limit),
    }


@router.get("/devices/{node_id}/cron")
async def device_cron(node_id: str) -> dict[str, Any]:
    """Read mirrored cron jobs and run records for one device."""
    hub = get_hub()
    if hub.store.get_node(node_id) is None:
        raise HTTPException(404, "节点不存在")
    return hub.store.get_device_cron(node_id)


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