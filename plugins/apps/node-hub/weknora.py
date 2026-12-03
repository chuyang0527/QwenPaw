# -*- coding: utf-8 -*-
"""WeKnora uploads over a Streamable HTTP MCP endpoint.

The hub does not depend on QwenPaw's internal MCP registry: the phone button
must work even when no agent is running.  This module implements just enough
of the MCP client protocol for a one-shot tool call:

1. ``initialize`` (captures ``Mcp-Session-Id``),
2. ``notifications/initialized``,
3. ``tools/list`` to discover the document tool,
4. ``tools/call`` with the document content.

Both the built-in WeKnora MCP server (``add_document``) and the legacy Python
server (``create_knowledge_from_text``) are supported; the tool and its
argument names are adapted automatically.
"""

from __future__ import annotations

import html
import json
import logging
import os
import re
from dataclasses import asdict, dataclass
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import httpx

from qwenpaw.constant import WORKING_DIR

from store import default_db_path

logger = logging.getLogger(__name__)

PROTOCOL_VERSIONS = (
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2024-11-05",
)
MAX_TEXT_CHARS = 2_000_000
DEFAULT_KNOWLEDGE_BASE = "初阳的知识库"


def plugin_version() -> str:
    """Read the version from the manifest so clientInfo stays in sync."""
    try:
        manifest = json.loads(
            (Path(__file__).resolve().parent / "plugin.json").read_text(
                encoding="utf-8",
            ),
        )
        return str(manifest.get("version") or "0.0.0")
    except (OSError, ValueError):
        return "0.0.0"

TEXT_EXTENSIONS = {
    ".md",
    ".markdown",
    ".txt",
    ".html",
    ".htm",
    ".json",
    ".csv",
    ".xml",
    ".yaml",
    ".yml",
    ".log",
    ".rst",
    ".adoc",
}


class WeKnoraError(RuntimeError):
    """A configuration or MCP error that should reach the phone verbatim."""


@dataclass
class WeKnoraConfig:
    url: str = ""
    token: str = ""
    knowledge_base_id: str = ""
    tool: str = ""
    publish: bool = True
    enabled: bool = True
    # auto: use the local agent when a WeKnora MCP is configured in QwenPaw,
    # otherwise fall back to a direct MCP call (when url+token are saved),
    # otherwise keep the local workspace copy.
    mode: str = "auto"
    mcp_name: str = ""

    @property
    def ready(self) -> bool:
        return bool(self.enabled and self.url and self.knowledge_base_id)


def list_mcp_clients() -> list[dict[str, Any]]:
    """Return the MCP clients QwenPaw has configured (no secrets)."""
    clients_out: list[dict[str, Any]] = []
    try:
        config_file = Path(WORKING_DIR) / "config.json"
        data = json.loads(config_file.read_text(encoding="utf-8"))
        clients = (data.get("mcp") or {}).get("clients") or {}
        for key, client in clients.items():
            if not isinstance(client, dict):
                continue
            name = str(client.get("name") or key)
            url = str(client.get("url") or "")
            enabled = bool(client.get("enabled", True))
            clients_out.append(
                {
                    "key": str(key),
                    "name": name,
                    "enabled": enabled,
                    "url": url,
                    "matches": enabled
                    and "weknora" in (name + " " + url).lower(),
                },
            )
    except (OSError, ValueError):
        pass
    return clients_out


def detect_weknora_mcp() -> str:
    """Return the QwenPaw MCP client name that points at WeKnora, if any."""
    for client in list_mcp_clients():
        if client["matches"]:
            return str(client["name"])
    return ""


def resolve_mode(config: WeKnoraConfig) -> str:
    """Decide how this hub should reach WeKnora: task, mcp or local.

    ``task`` is the default: the hub creates a visible task whose prompt
    tells the local agent to use the MCP.  It needs no token because it
    reuses whatever MCP connection QwenPaw already has.
    """
    mode = (config.mode or "auto").strip().lower()
    if mode == "agent":  # legacy name of the task mode
        mode = "task"
    if mode in {"task", "mcp", "local"}:
        return mode
    if config.ready:
        return "mcp"
    return "task"


def config_path() -> Path:
    override = os.environ.get("WEKNORA_MCP_CONFIG", "").strip()
    if override:
        return Path(override).expanduser()
    return default_db_path().parent / "weknora.json"


def load_config() -> WeKnoraConfig:
    """Read the saved config and apply ``WEKNORA_*`` environment overrides."""
    data: dict[str, Any] = {}
    path = config_path()
    if path.exists():
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                data = raw
        except (OSError, ValueError):
            logger.warning("Ignoring unreadable WeKnora config: %s", path)

    config = WeKnoraConfig(
        url=str(data.get("url") or ""),
        token=str(data.get("token") or ""),
        knowledge_base_id=str(data.get("knowledge_base_id") or ""),
        tool=str(data.get("tool") or ""),
        publish=bool(data.get("publish", True)),
        enabled=bool(data.get("enabled", True)),
        mode=str(data.get("mode") or "auto"),
        mcp_name=str(data.get("mcp_name") or ""),
    )
    config.url = os.environ.get("WEKNORA_MCP_URL", "").strip() or config.url
    config.token = os.environ.get("WEKNORA_MCP_TOKEN", "").strip() or config.token
    config.knowledge_base_id = (
        os.environ.get("WEKNORA_KB_ID", "").strip()
        or config.knowledge_base_id
    )
    config.tool = os.environ.get("WEKNORA_MCP_TOOL", "").strip() or config.tool
    config.mode = (
        os.environ.get("WEKNORA_UPLOAD_MODE", "").strip() or config.mode
    )
    config.mcp_name = (
        os.environ.get("WEKNORA_MCP_NAME", "").strip() or config.mcp_name
    )
    return config


def save_config(config: WeKnoraConfig) -> WeKnoraConfig:
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(asdict(config), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return config


def public_config(config: WeKnoraConfig) -> dict[str, Any]:
    """Config view for the UI with the token reduced to a hint."""
    token = config.token
    clients = list_mcp_clients()
    detected = next(
        (str(item["name"]) for item in clients if item["matches"]),
        "",
    )
    return {
        "url": config.url,
        "token_set": bool(token),
        "token_hint": ("…" + token[-4:]) if len(token) >= 4 else "",
        "knowledge_base_id": config.knowledge_base_id,
        "tool": config.tool,
        "publish": config.publish,
        "enabled": config.enabled,
        "ready": config.ready,
        "mode": config.mode,
        "mcp_name": config.mcp_name or detected,
        "detected_mcp": detected,
        "resolved_mode": resolve_mode(config),
        "mcp_clients": clients,
    }


# ----------------------------------------------------------------------
# MCP transport
# ----------------------------------------------------------------------
class MCPClient:
    """Minimal Streamable HTTP MCP client (JSON-RPC 2.0 over POST)."""

    def __init__(self, url: str, token: str = "", timeout: float = 60.0) -> None:
        self.url = url
        self.token = token
        self.timeout = timeout
        self.session_id = ""
        self._next_id = 0

    def _headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        return headers

    def _request_id(self) -> int:
        self._next_id += 1
        return self._next_id

    async def _post(
        self,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any] | None, httpx.Response]:
        async with httpx.AsyncClient(
            timeout=self.timeout,
            follow_redirects=True,
        ) as client:
            response = await client.post(
                self.url,
                json=payload,
                headers=self._headers(),
            )
        session = response.headers.get("mcp-session-id", "")
        if session:
            self.session_id = session

        if response.status_code == 401:
            raise WeKnoraError("WeKnora MCP 认证失败（401），请检查令牌")
        if response.status_code == 403:
            raise WeKnoraError("WeKnora MCP 拒绝访问（403），请检查端点权限")
        if response.status_code == 404:
            raise WeKnoraError("WeKnora MCP 地址不存在（404），请检查 URL")
        if response.status_code >= 400:
            detail = response.text[:300].strip()
            raise WeKnoraError(
                f"WeKnora MCP 返回 HTTP {response.status_code}"
                + (f"：{detail}" if detail else ""),
            )

        body = _decode_body(response)
        return body, response

    async def initialize(self) -> None:
        for index, version in enumerate(PROTOCOL_VERSIONS):
            payload = {
                "jsonrpc": "2.0",
                "id": self._request_id(),
                "method": "initialize",
                "params": {
                    "protocolVersion": version,
                    "capabilities": {},
                    "clientInfo": {
                        "name": "qwenpaw-node-hub",
                        "version": plugin_version(),
                    },
                },
            }
            try:
                body, _ = await self._post(payload)
            except WeKnoraError as exc:
                message = str(exc).lower()
                is_last = index == len(PROTOCOL_VERSIONS) - 1
                if not is_last and ("protocol" in message or "version" in message):
                    continue
                raise
            if body and body.get("error"):
                message = str(body["error"].get("message") or body["error"])
                lowered = message.lower()
                is_last = index == len(PROTOCOL_VERSIONS) - 1
                if not is_last and ("protocol" in lowered or "version" in lowered):
                    continue
                raise WeKnoraError(f"MCP 初始化失败：{message}")
            break

        # Notification: no id, servers answer 202.
        try:
            await self._post(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized",
                },
            )
        except WeKnoraError:
            # Some gateways reject notifications; the following call will
            # still tell us whether the session is usable.
            logger.debug("MCP initialized notification was rejected")

    async def list_tools(self) -> list[dict[str, Any]]:
        body, _ = await self._post(
            {
                "jsonrpc": "2.0",
                "id": self._request_id(),
                "method": "tools/list",
                "params": {},
            },
        )
        if body is None:
            raise WeKnoraError("MCP 返回了空响应")
        if body.get("error"):
            raise WeKnoraError(
                f"MCP tools/list 失败：{body['error'].get('message') or body['error']}",
            )
        result = body.get("result") or {}
        tools = result.get("tools") or []
        return [tool for tool in tools if isinstance(tool, dict)]

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        body, _ = await self._post(
            {
                "jsonrpc": "2.0",
                "id": self._request_id(),
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )
        if body is None:
            raise WeKnoraError("MCP 返回了空响应")
        if body.get("error"):
            raise WeKnoraError(
                f"MCP 调用失败：{body['error'].get('message') or body['error']}",
            )
        result = body.get("result") or {}
        if result.get("isError"):
            text = _result_text(result) or "工具返回错误"
            raise WeKnoraError(f"WeKnora 拒绝写入：{text}")
        return result


def _decode_body(response: httpx.Response) -> dict[str, Any] | None:
    """Return the first JSON-RPC message, decoding SSE when needed."""
    content_type = response.headers.get("content-type", "")
    if "text/event-stream" in content_type:
        for line in response.text.splitlines():
            line = line.strip()
            if not line.startswith("data:"):
                continue
            chunk = line[5:].strip()
            if not chunk:
                continue
            try:
                message = json.loads(chunk)
            except ValueError:
                continue
            if isinstance(message, dict) and (
                "result" in message or "error" in message
            ):
                return message
        return None
    if not response.content:
        return None
    try:
        data = response.json()
    except ValueError as exc:
        raise WeKnoraError("MCP 返回的不是 JSON") from exc
    return data if isinstance(data, dict) else None


def _result_text(result: dict[str, Any]) -> str:
    parts = []
    for block in result.get("content") or []:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(str(block.get("text") or ""))
    return "\n".join(part for part in parts if part).strip()


# ----------------------------------------------------------------------
# Artifact -> knowledge
# ----------------------------------------------------------------------
class _HTMLText(HTMLParser):
    """Very small HTML-to-text converter for report artifacts."""

    BLOCK = {
        "p",
        "div",
        "br",
        "li",
        "tr",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "section",
        "article",
        "table",
        "pre",
        "blockquote",
    }

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"script", "style", "noscript"}:
            self._skip += 1
        elif tag in self.BLOCK:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style", "noscript"} and self._skip:
            self._skip -= 1
        elif tag in self.BLOCK:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data)


def html_to_text(markup: str) -> str:
    parser = _HTMLText()
    try:
        parser.feed(markup)
        text = "".join(parser.parts)
    except Exception:  # noqa: BLE001 - malformed HTML still needs a fallback
        text = re.sub(r"<[^>]+>", " ", markup)
        text = html.unescape(text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n\s*\n+", "\n\n", text)
    return text.strip()


def artifact_text(
    filename: str,
    content_type: str,
    data: bytes,
) -> str:
    """Decode one artifact into the text the MCP document tool expects."""
    suffix = Path(filename).suffix.lower()
    is_text = (
        content_type.startswith("text/")
        or content_type in {"application/json", "application/xml"}
        or suffix in TEXT_EXTENSIONS
    )
    if not is_text:
        raise WeKnoraError(
            "云端 MCP 只支持文本类产物（.md / .html / .txt 等）；"
            f"{filename} 需要走 WeKnora 的文件上传接口",
        )
    text = data.decode("utf-8", errors="replace")
    if suffix in {".html", ".htm"} or content_type == "text/html":
        text = html_to_text(text)
    if len(text) > MAX_TEXT_CHARS:
        raise WeKnoraError(
            f"文档过大（{len(text)} 字符），超过 {MAX_TEXT_CHARS} 上限",
        )
    if not text.strip():
        raise WeKnoraError("文档内容为空，无法上传")
    return text


def agent_prompt(
    config: WeKnoraConfig,
    files: list[dict[str, str]],
) -> str:
    """Build the natural-language instruction for the local agent.

    ``files`` contains ``{"path": <workspace path>, "title": <display name>}``.
    """
    mcp_name = config.mcp_name or detect_weknora_mcp() or "WeKnora MCP"
    kb = config.knowledge_base_id.strip() or DEFAULT_KNOWLEDGE_BASE
    kb_line = (
        f"- knowledge_base_id 参数使用：{kb}"
        "（如果这个名称不存在，先调用 list_knowledge_bases 找最接近的库）"
    )

    listing = "\n".join(
        f"{index}. 路径：{item['path']}\n   标题：{item['title']}"
        for index, item in enumerate(files, start=1)
    )
    return (
        f"请使用本机已启用的 MCP 服务「{mcp_name}」里的文档写入工具"
        f"（通常是 add_document），把下面 {len(files)} 个文件上传到 WeKnora 知识库。\n\n"
        f"文件：\n{listing}\n\n"
        "要求：\n"
        "- 逐个上传，不要跳过；\n"
        "- 如果文件是 .html，先转成纯文本或 Markdown，再作为 content 传入；\n"
        f"{kb_line}；\n"
        "- 不要修改、删除或移动原文件；\n"
        "- 全部完成后只回复一段简短结果，每个文件一行："
        "「文件名：成功（文档 ID）」或「文件名：失败（原因）」。"
    )


def _pick_tool(tools: list[dict[str, Any]], configured: str) -> str:
    names = [str(tool.get("name") or "") for tool in tools]
    if configured:
        if configured not in names:
            raise WeKnoraError(
                f"配置的工具 {configured} 不在端点工具列表中：{', '.join(names)}",
            )
        return configured
    for candidate in ("add_document", "create_knowledge_from_text"):
        if candidate in names:
            return candidate
    raise WeKnoraError(
        "WeKnora MCP 没有可用于上传文档的工具"
        f"（当前：{', '.join(names) or '空'}），"
        "请在配置里指定工具名",
    )


def _tool_arguments(
    tool: str,
    config: WeKnoraConfig,
    title: str,
    content: str,
) -> dict[str, Any]:
    if tool == "add_document":
        return {
            "knowledge_base_id": config.knowledge_base_id,
            "title": title,
            "content": content,
            "publish": config.publish,
        }
    if tool == "create_knowledge_from_text":
        return {
            "kb_id": config.knowledge_base_id,
            "title": title,
            "content": content,
            "status": "publish" if config.publish else "draft",
        }
    # Custom tool: send both spellings so either server convention works.
    return {
        "knowledge_base_id": config.knowledge_base_id,
        "kb_id": config.knowledge_base_id,
        "title": title,
        "content": content,
        "publish": config.publish,
    }


async def upload_artifact(
    config: WeKnoraConfig,
    filename: str,
    content_type: str,
    data: bytes,
) -> dict[str, Any]:
    """Upload one artifact to WeKnora and return a display summary."""
    if not config.url:
        raise WeKnoraError("还没有配置 WeKnora MCP 地址")
    if not config.knowledge_base_id:
        raise WeKnoraError("还没有配置 WeKnora 知识库 ID")

    content = artifact_text(filename, content_type, data)
    client = MCPClient(config.url, config.token)
    await client.initialize()
    tools = await client.list_tools()
    tool = _pick_tool(tools, config.tool)
    arguments = _tool_arguments(tool, config, filename, content)
    result = await client.call_tool(tool, arguments)
    text = _result_text(result)
    logger.info(
        "Uploaded %s to WeKnora via %s (%d chars)",
        filename,
        tool,
        len(content),
    )
    return {
        "tool": tool,
        "knowledge_base_id": config.knowledge_base_id,
        "title": filename,
        "chars": len(content),
        "result": text[:1000],
    }


async def probe(url: str, token: str) -> dict[str, Any]:
    """Initialize the endpoint and list its tools (for the UI test button)."""
    client = MCPClient(url, token, timeout=30.0)
    await client.initialize()
    tools = await client.list_tools()
    return {
        "tools": [
            {
                "name": str(tool.get("name") or ""),
                "description": str(tool.get("description") or "")[:200],
            }
            for tool in tools
        ],
        "session": bool(client.session_id),
    }