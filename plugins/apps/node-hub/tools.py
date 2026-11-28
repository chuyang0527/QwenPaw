# -*- coding: utf-8 -*-
"""Agent tools exposed by the Node Hub plugin.

Both tools are thin wrappers around :class:`hub.NodeHub`.  They are registered
through the legacy ``PluginApi.register_tool`` bridge, so the functions follow
the AgentScope tool convention: typed parameters, a docstring that doubles as
the model-facing description, and a ``ToolChunk`` return value.
"""

from __future__ import annotations

import logging

from agentscope.message import TextBlock, ToolResultState
from agentscope.tool import ToolChunk

from hub import get_hub

logger = logging.getLogger(__name__)

_MAX_WAIT = 600


def _text(text: str, *, error: bool = False) -> ToolChunk:
    return ToolChunk(
        state=ToolResultState.ERROR if error else ToolResultState.SUCCESS,
        content=[TextBlock(type="text", text=text)],
    )


def _node_line(node: dict) -> str:
    status = "在线" if node["online"] else "离线"
    caps = node.get("caps") or {}
    extra = []
    if caps.get("hostname"):
        extra.append(str(caps["hostname"]))
    if caps.get("platform"):
        extra.append(str(caps["platform"]))
    if caps.get("agent_id"):
        extra.append("agent=" + str(caps["agent_id"]))
    suffix = f"（{', '.join(extra)}）" if extra else ""
    return f"- {node['node_id']} · {node['name']} · {status}{suffix}"


async def dispatch_node_task(
    node: str,
    prompt: str,
    session_id: str = "",
    wait_seconds: int = 60,
) -> ToolChunk:
    """把一条任务派发到远程电脑上的 QwenPaw 执行，并等待/回传结果。

    远程电脑通过出站 WebSocket 连接到本机 Node Hub。节点离线时任务会进入
    队列，节点重新上线后自动投递。适合「用书房电脑整理 D 盘报表」「在客厅
    主机上跑一遍测试」这类需要在本机文件系统或本机环境执行的任务。

    Args:
        node (str): 目标节点，可填节点 ID、节点名称，或唯一的 ID 前缀。
            不确定时先调用 list_node_hub_nodes 查看。
        prompt (str): 要交给远程 QwenPaw 执行的完整指令。远程节点没有当前
            对话的上下文，请把路径、目标、约束写清楚。
        session_id (str, optional): 远程会话 ID。留空表示每次新建会话；
            需要连续多轮操作同一批文件时，传同一个 session_id。
        wait_seconds (int, optional): 等待执行完成的最长秒数，默认 60，
            最大 600。设为 0 表示只派发不等待。

    Returns:
        ToolChunk: 执行结果文本；超时未完成时返回任务 ID 供稍后查询。
    """
    hub = get_hub()
    node_id = hub.resolve_node(node)
    if node_id is None:
        nodes = [hub.node_view(item["node_id"]) for item in hub.store.list_nodes()]
        if not nodes:
            return _text(
                "目前还没有注册任何节点。请先在 NAS 的 /api/node-hub/ui 页面"
                "添加节点，并在那台电脑上启动 node agent。",
                error=True,
            )
        listing = "\n".join(_node_line(item) for item in nodes)
        return _text(f"找不到节点「{node}」。可用节点：\n{listing}", error=True)

    task = await hub.dispatch(node_id, prompt, session_id.strip())
    wait = max(0, min(int(wait_seconds or 0), _MAX_WAIT))
    name = hub.node_view(node_id)["name"]

    if wait == 0:
        return _text(
            f"任务已派发到「{name}」（任务 ID：{task['task_id']}）。"
            "可以在 Node Hub 页面查看实时日志。",
        )

    finished = await hub.wait_task(task["task_id"], wait)
    if finished is None:
        current = hub.store.get_task(task["task_id"]) or task
        hint = (
            "节点当前离线，任务已排队，上线后会自动执行。"
            if not hub.is_online(node_id)
            else "任务仍在执行。"
        )
        return _text(
            f"「{name}」上的任务尚未完成（状态：{current['status']}，"
            f"任务 ID：{task['task_id']}）。{hint}",
        )

    if finished["status"] == "done":
        body = (finished.get("result") or "").strip() or "（远程没有返回文本输出）"
        return _text(f"「{name}」执行完成：\n\n{body}")
    if finished["status"] == "cancelled":
        return _text(f"「{name}」上的任务已取消。", error=True)
    reason = (finished.get("error") or "未知错误").strip()
    return _text(f"「{name}」执行失败：{reason}", error=True)


async def list_node_hub_nodes() -> ToolChunk:
    """列出 Node Hub 中已注册的远程节点及其在线状态。

    派发任务前先用它确认目标节点名称；离线节点仍可接收任务，任务会排队到
    节点重新上线。

    Returns:
        ToolChunk: 节点清单。
    """
    hub = get_hub()
    nodes = [hub.node_view(item["node_id"]) for item in hub.store.list_nodes()]
    if not nodes:
        return _text(
            "还没有注册节点。在 NAS 上打开 /api/node-hub/ui 添加节点，"
            "然后在对应电脑上启动 node agent。",
        )
    lines = [_node_line(node) for node in nodes]
    online = sum(1 for node in nodes if node["online"])
    return _text(f"共 {len(nodes)} 个节点，{online} 个在线：\n" + "\n".join(lines))