# -*- coding: utf-8 -*-
"""Node Hub plugin entry point.

The plugin exposes three things to the host:

* ``/api/node-hub`` HTTP + WebSocket routes (dashboard, REST, node channel);
* the ``dispatch_node_task`` / ``list_node_hub_nodes`` agent tools;
* startup/shutdown hooks that own the SQLite lifecycle.
"""

# pylint: disable=wrong-import-position,wrong-import-order

import logging
import os
import sys
from pathlib import Path

# ``qwenpaw plugin install`` execs this file as a plain module (no package),
# so sibling modules are only importable once the plugin directory is on
# ``sys.path``.
_plugin_dir = str(Path(__file__).resolve().parent)
if _plugin_dir not in sys.path:
    sys.path.insert(0, _plugin_dir)

# Drop stale sibling modules so a hot reinstall picks up new code instead of
# the previous version lingering in ``sys.modules``.
for _sib in ("store", "hub", "router", "tools", "embedded_node"):
    _cached = sys.modules.get(_sib)
    if _cached is None:
        continue
    _cached_file = getattr(_cached, "__file__", None) or ""
    if _cached_file and os.path.realpath(_cached_file).startswith(
        os.path.realpath(_plugin_dir) + os.sep,
    ):
        sys.modules.pop(_sib, None)

from qwenpaw.plugins.api import PluginApi  # noqa: E402

import tools as node_tools  # noqa: E402
from hub import close_hub, get_hub  # noqa: E402
from embedded_node import get_embedded  # noqa: E402
from router import router as node_hub_router  # noqa: E402

logger = logging.getLogger(__name__)


class NodeHubPlugin:
    """Register the hub routes, tools and lifecycle hooks."""

    def register(self, api: PluginApi) -> None:
        logger.info("Registering Node Hub plugin")

        api.register_startup_hook(
            hook_name="node_hub_startup",
            callback=self._startup,
            priority=90,
        )
        api.register_shutdown_hook(
            hook_name="node_hub_shutdown",
            callback=self._shutdown,
            priority=110,
        )
        api.register_http_router(
            node_hub_router,
            prefix="/node-hub",
            tags=["node-hub"],
        )

        api.register_tool(
            tool_name="dispatch_node_task",
            tool_func=node_tools.dispatch_node_task,
            description=(
                "把任务派发到远程电脑上的 QwenPaw 执行并回传结果；"
                "离线节点的任务会自动排队。"
            ),
            icon="🖥️",
            enabled=True,
            tool_type="network",
            target_param="node",
        )
        api.register_tool(
            tool_name="list_node_hub_nodes",
            tool_func=node_tools.list_node_hub_nodes,
            description="列出 Node Hub 中已注册的远程节点及在线状态。",
            icon="🗂️",
            enabled=True,
            tool_type="internal",
        )

        logger.info("Node Hub plugin registered")

    def _startup(self) -> None:
        try:
            hub = get_hub()
            # No socket can survive a process restart, so every node starts
            # offline until its agent reconnects.
            hub.store.mark_all_offline()
            interrupted = hub.store.fail_interrupted("调度中心重启，任务已中断")
            removed = hub.store.prune(days=7)
            pruned_chats = hub.store.prune_device_data(days=90)
            logger.info(
                "Node Hub ready: db=%s interrupted=%d pruned_events=%d "
                "pruned_device_chats=%d",
                hub.store.path,
                interrupted,
                removed,
                pruned_chats,
            )
        except Exception:
            logger.exception("Node Hub failed to initialise its database")
        try:
            get_embedded().start_if_configured()
        except Exception:
            logger.exception("Node Hub embedded node failed to start")

    def _shutdown(self) -> None:
        try:
            get_embedded().stop()
        except Exception:
            logger.exception("Node Hub embedded node failed to stop")
        try:
            close_hub()
            logger.info("Node Hub closed")
        except Exception:
            logger.exception("Node Hub shutdown failed")


plugin = NodeHubPlugin()