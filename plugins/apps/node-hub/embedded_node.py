# -*- coding: utf-8 -*-
"""Run this QwenPaw as a Node Hub node from inside the plugin process.

The standalone ``node/agent.py`` remains available for machines that do not
run the plugin.  This module embeds the same agent so the desktop app can be
connected with no second process:

* configuration lives next to the hub database (``node-config.json``, 0600);
* the connection runs as an asyncio task in the host application;
* the plugin UI can start / stop / reconfigure it at runtime.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import logging
import os
import socket
import time
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

from qwenpaw.constant import WORKING_DIR

logger = logging.getLogger(__name__)

CONFIG_PATH = Path(WORKING_DIR) / "node-hub" / "node-config.json"
START_DELAY_SECONDS = 2.0


@dataclass
class NodeConfig:
    enabled: bool = False
    hub_url: str = ""
    node_id: str = ""
    name: str = ""
    token: str = ""
    auto_approve: bool = False
    agent: str = "default"


def load_config() -> NodeConfig:
    try:
        payload = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return NodeConfig()
    if not isinstance(payload, dict):
        return NodeConfig()
    return NodeConfig(
        enabled=bool(payload.get("enabled")),
        hub_url=str(payload.get("hub_url") or ""),
        node_id=str(payload.get("node_id") or ""),
        name=str(payload.get("name") or ""),
        token=str(payload.get("token") or ""),
        auto_approve=bool(payload.get("auto_approve")),
        agent=str(payload.get("agent") or "default"),
    )


def save_config(config: NodeConfig) -> None:
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary = CONFIG_PATH.with_name(CONFIG_PATH.name + ".tmp")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(asdict(config), stream, ensure_ascii=False, indent=2)
        os.replace(temporary, CONFIG_PATH)
    finally:
        try:
            os.chmod(CONFIG_PATH, 0o600)
        except OSError:
            pass


def public_config(config: NodeConfig, status: dict[str, Any]) -> dict[str, Any]:
    return {
        "enabled": config.enabled,
        "hub_url": config.hub_url,
        "node_id": config.node_id,
        "name": config.name,
        "agent": config.agent,
        "auto_approve": config.auto_approve,
        "has_token": bool(config.token),
        **status,
    }


def _local_base_url() -> str:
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


def _default_node_id() -> str:
    raw = socket.gethostname().lower()
    clean = "".join(ch if ch.isalnum() or ch in "._-" else "-" for ch in raw)
    return clean.strip("-")[:64] or "node"


def _load_agent_class() -> Any:
    path = Path(__file__).resolve().parent / "node" / "agent.py"
    spec = importlib.util.spec_from_file_location(
        "qwenpaw_node_hub_agent",
        path,
    )
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load node agent from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.NodeAgent


class EmbeddedNode:
    """Own one in-process Node Hub connection."""

    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._config = load_config()
        self._status: dict[str, Any] = {
            "status": "disabled" if not self._config.enabled else "stopped",
            "error": "",
            "since": None,
            "local": _local_base_url(),
        }

    def config(self) -> NodeConfig:
        return self._config

    def status(self) -> dict[str, Any]:
        return dict(self._status)

    def _set_status(self, status: str, error: str = "") -> None:
        self._status.update(
            {"status": status, "error": error, "since": time.time()},
        )

    def _on_state(self, state: str, extra: dict[str, Any]) -> None:
        if state == "online":
            self._set_status("online")
        elif state == "connecting":
            self._set_status("connecting")
        elif state == "reconnecting":
            self._set_status(
                "reconnecting",
                f"{int(extra.get('delay') or 0)} 秒后重试",
            )
        elif state == "offline":
            self._set_status("offline", str(extra.get("error") or ""))
        elif state == "stopped":
            self._set_status("stopped")

    def start_if_configured(self) -> None:
        config = self._config
        if not config.enabled:
            self._set_status("disabled")
            return
        if not config.hub_url or not config.token:
            self._set_status("incomplete", "请填写 Hub 地址和接入令牌")
            return
        self._start(config)

    def _start(self, config: NodeConfig) -> None:
        self._stop_task()
        self._config = config
        self._status["node_id"] = config.node_id or _default_node_id()
        self._set_status("starting")
        self._task = asyncio.create_task(
            self._run(config),
            name="node-hub-embedded-node",
        )

    def _stop_task(self) -> None:
        if self._task is not None:
            self._task.cancel()
            self._task = None
        self._set_status("stopped")

    def stop(self) -> None:
        self._stop_task()

    async def restart(self, config: NodeConfig) -> None:
        self._stop_task()
        await asyncio.sleep(0.1)
        self._config = config
        save_config(config)
        self._status["node_id"] = config.node_id or _default_node_id()
        if not config.enabled:
            self._set_status("disabled")
            return
        if not config.hub_url or not config.token:
            self._set_status("incomplete", "请填写 Hub 地址和接入令牌")
            return
        self._set_status("starting")
        self._task = asyncio.create_task(
            self._run(config),
            name="node-hub-embedded-node",
        )

    async def _run(self, config: NodeConfig) -> None:
        await asyncio.sleep(START_DELAY_SECONDS)
        try:
            agent_class = _load_agent_class()
        except Exception as exc:  # noqa: BLE001 - shown in the plugin UI
            logger.exception("Cannot load the embedded Node Hub agent")
            self._set_status("error", str(exc))
            return

        args = argparse.Namespace(
            hub=config.hub_url,
            token=config.token,
            node_id=config.node_id or _default_node_id(),
            name=config.name or socket.gethostname(),
            local=_local_base_url(),
            agent=config.agent or "default",
            local_token=os.environ.get("NODE_HUB_LOCAL_TOKEN", "").strip(),
            auto_approve=config.auto_approve,
            log_level="INFO",
        )
        agent = agent_class(args, on_state=self._on_state)
        try:
            await agent.run()
        except asyncio.CancelledError:
            self._set_status("stopped")
            raise
        except Exception as exc:  # noqa: BLE001 - shown in the plugin UI
            logger.exception("Embedded Node Hub agent stopped")
            self._set_status("error", str(exc))

    def disable(self) -> NodeConfig:
        return replace(self._config, enabled=False)


_embedded: EmbeddedNode | None = None


def get_embedded() -> EmbeddedNode:
    global _embedded
    if _embedded is None:
        _embedded = EmbeddedNode()
    return _embedded