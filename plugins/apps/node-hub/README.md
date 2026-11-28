# Node Hub · QwenPaw 多节点调度

在 NAS 上的 QwenPaw 里装一个插件，就能把任务派发到家里其它电脑上的 QwenPaw 执行，
并把执行日志和结果实时回传到 NAS 页面（或手机）。

```
        手机 / 浏览器
             │  HTTPS（Tailscale）
             ▼
┌──────────────────────────────┐
│ NAS · QwenPaw + node-hub 插件 │
│  · 节点注册 / 令牌校验         │
│  · 任务队列（离线自动排队）     │
│  · 日志与结果持久化（SQLite）   │
└──────────────┬───────────────┘
               │ 出站 WebSocket（节点主动连 NAS）
     ┌─────────┴─────────┐
     ▼                   ▼
┌─────────────┐     ┌─────────────┐
│ 书房电脑     │     │ 客厅主机     │
│ node agent  │     │ node agent  │
│ QwenPaw:8088│     │ QwenPaw:8088│
│ 仅监听本机   │     │ 仅监听本机   │
└─────────────┘     └─────────────┘
```

PC 端的 QwenPaw **不需要对外开放端口**：node agent 只发起出站连接，任务在本机执行，
沙箱、工具守卫、审批、记忆、Skills 全部沿用本机配置。

## 一、NAS 上安装插件

把整个 `plugins/apps/node-hub` 目录复制到 NAS 的 QwenPaw 插件目录，然后重启：

```bash
# 方式 1：命令行安装（推荐）
qwenpaw plugin install ./node-hub

# 方式 2：直接复制
cp -r node-hub ~/.qwenpaw/plugins/node-hub
```

重启后打开：

```
http://<NAS地址>:8088/api/node-hub/ui
```

如果开启了 Web 登录认证，先登录控制台，或访问
`http://<NAS地址>:8088/api/node-hub/ui?token=<你的 Bearer Token>`。

### Docker / Tailscale 注意

- QwenPaw 跑在 Docker 里时，把插件目录放进**挂载出来的** `~/.qwenpaw/plugins`
  （容器内路径通常是 `/root/.qwenpaw/plugins`），然后重启容器。
- 电脑端的 agent 必须能访问到 NAS 的 8088 端口：
  - 端口映射不要只绑 `127.0.0.1`，可以绑 NAS 的 Tailscale IP：
    `-p 100.x.y.z:8088:8088`；
  - 或者用 `tailscale serve --bg 8088` 暴露 HTTPS，电脑端改填
    `--hub wss://<nas>.<tailnet>.ts.net`（WebSocket 会走同一条代理）。
- 手机访问同一个地址即可，不需要额外 App。

## 二、创建节点

在页面点「＋ 添加节点」，填一个名字（例如 `书房电脑`），会生成：

- 节点 ID（例如 `study-pc`）
- **只显示一次的接入令牌**

页面同时给出可以直接复制的启动命令。

## 三、在电脑上启动 node agent

node agent 是一个独立小脚本，只需要 Python 3.10+ 以及 `websockets`、`httpx`
（QwenPaw 的依赖里已经包含）。推荐直接用 QwenPaw 的虚拟环境运行。

### Windows

```powershell
cd plugins\apps\node-hub\node
& "C:\path\to\qwenpaw\.venv\Scripts\python.exe" agent.py `
  --hub ws://nas:8088 `
  --token <TOKEN> `
  --node-id study-pc `
  --name "书房电脑"
```

### Linux / macOS

```bash
python agent.py --hub ws://nas:8088 --token <TOKEN> --node-id study-pc --name "书房电脑"
```

### 用环境变量（适合写进服务）

| 变量 | 说明 |
| --- | --- |
| `NODE_HUB_URL` | `ws://nas:8088` |
| `NODE_HUB_TOKEN` | 节点令牌 |
| `NODE_HUB_ID` | 节点 ID，默认主机名 |
| `NODE_HUB_NAME` | 显示名称 |
| `QWENPAW_LOCAL_URL` | 本机 QwenPaw 地址，默认 `http://127.0.0.1:8088` |
| `QWENPAW_AGENT_ID` | 使用哪个 Agent，默认 `default` |
| `QWENPAW_LOCAL_TOKEN` | 本机开启认证时填 Bearer Token |
| `NODE_HUB_AUTO_APPROVE` | `1` 表示自动批准本机工具审批（谨慎） |

### 开机自启

**Windows**：任务计划程序 → 创建任务 → 触发器「登录时」→ 操作填
`python.exe`，参数填 `agent.py --hub ... --token ...`。

**Linux（systemd）**：

```ini
# /etc/systemd/system/qwenpaw-node.service
[Unit]
Description=QwenPaw Node Hub agent
After=network-online.target

[Service]
Environment=NODE_HUB_URL=ws://nas:8088
Environment=NODE_HUB_TOKEN=<TOKEN>
Environment=NODE_HUB_ID=study-pc
Environment=NODE_HUB_NAME=书房电脑
ExecStart=/opt/qwenpaw/.venv/bin/python /opt/qwenpaw/plugins/node-hub/node/agent.py
Restart=always

[Install]
WantedBy=multi-user.target
```

## 四、怎么用

### 1. 页面直接派发

打开 `/api/node-hub/ui`，选节点、填任务、点「派发」，下方能看到实时日志。
任务结束后会显示最终回复。

### 2. 让主控 Agent 自己派发

插件注册了两个工具：

- `list_node_hub_nodes`：查看节点和在线状态
- `dispatch_node_task(node, prompt, session_id?, wait_seconds?)`：派发并等待结果

所以可以直接对 NAS 上的 QwenPaw 说：

> 让书房电脑统计 D:\work\报表 下本月的 Excel 行数，汇总后告诉我。

Agent 会调用 `dispatch_node_task`，默认最多等 60 秒；超时会返回任务 ID，
日志仍然在页面上继续刷新。

### 3. REST API

```bash
# 节点列表
curl http://nas:8088/api/node-hub/nodes

# 派发
curl -X POST http://nas:8088/api/node-hub/tasks \
  -H "Content-Type: application/json" \
  -d '{"node":"study-pc","prompt":"把 D:/work/out 里的图片按日期分文件夹"}'

# 任务详情 / 日志
curl http://nas:8088/api/node-hub/tasks/<task_id>
curl "http://nas:8088/api/node-hub/tasks/<task_id>/events?after=0"

# 取消
curl -X POST http://nas:8088/api/node-hub/tasks/<task_id>/cancel
```

## 五、安全边界

1. **节点令牌**只存 SHA-256 摘要，明文只在创建/重置时显示一次。泄漏后在页面
   「重置令牌」即可，旧令牌立即失效。
2. **NAS 暴露到 Tailscale 之外时务必开启 QwenPaw 登录认证**：
   `QWENPAW_AUTH_ENABLED=true`，并为 `allow_no_auth_hosts` 只保留 `127.0.0.1`。
   node agent 的 WebSocket 有独立令牌，不依赖 Web 登录态。
3. **PC 端 QwenPaw 保持 `127.0.0.1` 监听**，不要绑定 `0.0.0.0`。
4. **审批默认留在本机**：任务需要高危工具审批时，页面只显示「需要审批」，
   要批准得在那台电脑上操作。确实可信的机器可以加 `--auto-approve`。
5. 远程节点的输出按文本回传；涉及大文件时，让 Agent 把结果写到共享目录
   （NAS 挂载/SMB）而不是从对话里传。

## 六、当前限制

- 同一节点串行执行任务（避免多个任务争抢同一个会话）。
- 节点在执行过程中掉线，任务会在 20 秒宽限期后标记失败；离线期间派发的任务
  会排队，节点上线后自动投递。
- 不做跨节点文件同步，也不做多节点并行拆分——需要并行时，建多个节点分别派发。
- 事件保留 7 天（启动时清理），任务记录长期保留。

## 七、排障

| 现象 | 排查 |
| --- | --- |
| 页面 404 | 插件没加载：`qwenpaw plugin list` 看是否有 `node-hub`，重启后再看日志 |
| 节点一直离线 | agent 日志里的连接错误；确认 `ws://nas:8088` 在 PC 上可访问（`curl`/浏览器打开 NAS 页面） |
| 任务报「连不上本机 QwenPaw」 | PC 上 QwenPaw 没启动，或端口不是 8088 |
| 任务一直「执行中」 | 本机在等审批；去那台电脑的 Console 批准，或使用 `--auto-approve` |
| 401 | NAS 开了认证，页面用 `?token=` 或在控制台登录后再打开 |