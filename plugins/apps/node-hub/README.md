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
│ Windows PC  │     │ macOS       │
│ 插件内置节点 │     │ 插件内置节点 │
│ 仅监听本机   │     │ 仅监听本机   │
└─────────────┘     └─────────────┘
```

PC 端的 QwenPaw **不需要对外开放端口**：节点只发起出站连接，任务在本机执行，
沙箱、工具守卫、审批、记忆、Skills 全部沿用本机配置。

推荐使用 **插件内置节点模式**（Windows / macOS 桌面 App 安装同一个 node-hub 插件，
在「本机节点」卡片里配置即可），也可以继续用独立 `agent.py`。

| 角色 | 装在哪 | 关键配置 |
| --- | --- | --- |
| NAS / 云端 | NAS 上的 QwenPaw | 安装插件，作为 Hub；手机访问 `/api/node-hub/m` |
| Windows | Windows 上的 QwenPaw App | 安装同一插件 → 本机节点卡片 → Hub 地址 + 令牌 |
| macOS | macOS 上的 QwenPaw App | 同上；端口看 `~/.qwenpaw/desktop_port` |
| 手机 | 浏览器 | 打开 NAS 的 `/api/node-hub/m?token=<Bearer Token>` |

> 插件版本：**0.9.50**（内置节点、设备数据镜像、审批、产物、定时任务）。
> 旧版本没有「本机节点」卡片，也没有设备历史同步。

## 一、NAS 云端（Hub）配置

NAS 作为 Hub，只需要安装插件并保持 QwenPaw 运行。

**安装方式**

1. 扩展 → 插件 →「安装插件」，上传 `node-hub-0.9.50.zip`（推荐）
2. 或命令行：
   ```bash
   qwenpaw plugin install ./node-hub
   ```
3. 或直接复制：
   ```bash
   # 非 Docker
   cp -r node-hub ~/.qwenpaw/plugins/node-hub
   # Docker（插件目录在挂载卷里）
   cp -r node-hub /path/to/qwenpaw-data/plugins/node-hub
   ```

Docker 镜像的默认路径：
- 工作目录：`/app/working`
- 插件目录：`/app/working/plugins/node-hub`
- 对应宿主机挂载卷：`qwenpaw-data`

**打开页面**

```
http://<NAS地址>:8088/api/node-hub/ui
```

如果开启了 Web 登录认证，先登录控制台，或访问
`http://<NAS地址>:8088/api/node-hub/ui?token=<你的 Bearer Token>`。

手机端使用精简的聊天界面（默认进入「云电脑」，左上角菜单切换设备、新建任务、
查看历史；执行过程会以步骤列表展开，最终总结流式输出）：

```
http://<NAS地址>:8088/api/node-hub/m?token=<你的 Bearer Token>
```

建议在手机浏览器里「添加到主屏幕」，用起来和 App 一样。

手机端还支持：

- Markdown 渲染（标题、列表、代码块、表格、链接、图片）
- 工具审批卡片：任务需要审批时，直接点「允许 / 拒绝」；云端任务立即生效，
  远程任务会转发到对应设备执行。审批在设备 Console 里被处理时，手机端也会
  自动收起卡片。
- 产物卡片：生成的文件会显示在对话里，点击预览，右侧按钮下载。云端和远程
  设备的产物都通过 Hub 中转；支持图片、PDF、Markdown/文本、音视频预览，
  其他类型直接下载，单文件上限 25 MB。
- 定时任务：可按「所有设备 / 云电脑 / 绑定设备」筛选，任务与结果两个标签，
  支持运行、暂停/启用、删除；「＋」可以自定义新建（周期/间隔/单次）或切到
  对话让 Agent 帮你创建。结果条目可以点开，复用任务执行界面查看命令/提示词、步骤、执行结果和错误；
执行过程中生成的文件会显示成可预览/下载的产物卡片。
- 设备数据镜像：节点上线时及每 5 分钟把最近 200 个会话（每个会话最近 200 条
  文本消息）和定时任务/最近 50 次运行结果同步到 Hub；手机端任务列表会合并
  设备同步的全部会话（云图标表示来自云端镜像，点击查看历史），离线定时任务
  也直接读云端镜像，默认保留 90 天。附件/图片/音频不会同步。云电脑会直接读取
  NAS 上 QwenPaw 的全部会话，名称与 NAS 侧一致；列表每 15 秒刷新，打开的会话
  每 5 秒刷新。
- 发现页：资料库、专家、技能、连接器、项目；技能和连接器默认从 NAS 云端读取。
- 我的页：主题色、偏好设置、存储空间、智能设备，以及头像管理、外观、消息展示、
  设置、教程、更新日志、常见问题、功能演示、GitHub、关于 QwenPaw。

### NAS 侧检查清单

- QwenPaw 版本 ≥ 2.2，node-hub 插件 **0.9.50**
- 端口映射不要只绑 `127.0.0.1`，否则 Windows / Mac 连不进来
  （绑 NAS 的 Tailscale IP，或 `0.0.0.0` + 防火墙限制）
- 开启 Web 登录认证时，记好 Bearer Token；手机和页面都要带 `?token=`
- 云端节点 `cloud` 会自动显示「在线」，不需要额外 agent
- 保持 NAS 常开；手机、Windows、Mac 在同一个 Tailscale 网络

### Docker / Tailscale 注意

- QwenPaw 跑在 Docker 里时，把插件目录放进**挂载出来的工作目录**：
  官方镜像的容器内路径是 `/app/working/plugins/node-hub`，对应宿主机
  `qwenpaw-data` 卷；旧版/自定义镜像才可能是 `/root/.qwenpaw/plugins`。
- Windows / Mac 节点必须能访问到 NAS 的 8088 端口：
  - 端口映射不要只绑 `127.0.0.1`，可以绑 NAS 的 Tailscale IP：
    `-p 100.x.y.z:8088:8088`；
  - 或者用 `tailscale serve --bg 8088` 暴露 HTTPS，电脑端改填
    `--hub wss://<nas>.<tailnet>.ts.net`（WebSocket 会走同一条代理）。
- 手机访问 `/api/node-hub/m` 即可，不需要额外 App；建议添加到主屏幕。

## 二、创建节点

在页面点「＋ 添加节点」，填一个名字（例如 `书房电脑`），会生成：

- 节点 ID（例如 `study-pc`）
- **只显示一次的接入令牌**

页面同时给出可以直接复制的启动命令。

### 云端（本机）节点

调度中心自己的 QwenPaw 会作为一个内置节点 `cloud`（显示为「云端（本机）」）
自动出现在节点列表里，**始终在线，无需额外启动 agent**。派发到它时，任务直接在
NAS 上的 QwenPaw 里执行。

可选环境变量：

| 变量 | 说明 |
| --- | --- |
| `NODE_HUB_LOCAL_AGENT` | 本机执行使用的 Agent，默认 `default` |
| `NODE_HUB_LOCAL_AUTO_APPROVE` | `1` 时自动批准本机工具审批（谨慎） |
| `NODE_HUB_LOCAL_TOKEN` | 本机开启认证且需要 Bearer 时填写 |

本机任务的审批会转发到手机/Hub 页面；也可以直接在 NAS 的 Console 里处理。

### 用桌面 App 自己当节点（插件内置模式，推荐）

macOS / Windows 的 QwenPaw 桌面 App 安装同一个 `node-hub` 插件后，由 App 自己
作为节点连到 NAS，**不需要再运行 `agent.py`**。

通用步骤：

1. 在 App 的「扩展 → 插件 → 安装插件」上传 `node-hub-0.9.50.zip`
2. 在 NAS 的 Hub 页面「＋ 添加节点」，填名称（如 `Windows`），复制一次性令牌
3. 在节点电脑打开插件页：`http://127.0.0.1:<App端口>/api/node-hub/ui`
4. 在「本机节点」卡片填：
   - Hub 地址：`ws://100.x.y.z:8088`
   - 节点 ID：例如 `win-pc` / `mac`（必须唯一，不能用 `cloud`）
   - 显示名称：`Windows` / `MacBook`
   - 接入令牌：第 2 步的令牌
   - Agent：`default`
5. 勾选「启用本机节点」→「保存并连接」
6. 回到 NAS Hub 页面确认节点显示「在线」

配置保存在 `~/.qwenpaw/node-hub/node-config.json`（权限 0600），由 App 内的插件
维护；App 退出时节点自动离线，重新打开会自动重连。

#### Windows 端

1. 启动 Windows 上的 QwenPaw Desktop App
2. 安装 node-hub 0.9.50 插件
3. 查 App 的后端端口（PowerShell）：
   ```powershell
   Get-Content "$env:USERPROFILE\.qwenpaw\desktop_port"
   ```
   如果用的是 pip/服务版，默认 `8088`。
4. 打开插件页：
   ```
   http://127.0.0.1:<端口>/api/node-hub/ui
   ```
5. 按通用步骤填「本机节点」卡片，节点 ID 建议 `win-pc`
6. 在 NAS Hub 看到 `win-pc` 在线后，用手机选择该节点测试任务/审批

Windows 端注意事项：
- Windows 防火墙通常不拦截出站连接；不需要给 Windows 开入站端口
- 如果 App 端口是随机端口，以 `desktop_port` 文件为准
- 不要同时运行旧的 `agent.py`，否则同一个节点 ID 会互相顶掉
- 端口只监听 `127.0.0.1` 是正常的，节点通过出站 WebSocket 连 NAS

#### macOS 端

1. 启动 `QwenPaw Desktop.app`
2. 安装 node-hub 0.9.50 插件
3. 查 App 后端端口并打开插件页：
   ```bash
   cat ~/.qwenpaw/desktop_port
   open "http://127.0.0.1:$(cat ~/.qwenpaw/desktop_port)/api/node-hub/ui"
   ```
4. 按通用步骤填「本机节点」卡片，节点 ID 建议 `mac`
5. NAS Hub 显示 `mac` 在线即可

macOS 端注意事项：
- 如果之前用独立 connector，先停掉它：`pkill -f "agent.py --hub"`
- 插件模式下不需要 App 自带的 Python 路径，也不需要 `PYTHONPATH`
- Mac 合盖休眠时节点会离线；需要常开时在「电池/电源」里允许不休眠

## 三、独立 node agent（可选）

> 优先使用上面的「插件内置节点模式」。这一节适合无法安装插件、或没有桌面 App
> 的 Linux / 服务器环境。独立 agent 和插件内置模式**不要同时运行**。

node agent 是一个独立小脚本，只需要 Python 3.10+ 以及 `websockets`、`httpx`
（QwenPaw 的依赖里已经包含）。

### Windows

```powershell
cd plugins\apps\node-hub\node
& "C:\path\to\qwenpaw\.venv\Scripts\python.exe" agent.py `
  --hub ws://100.x.y.z:8088 `
  --token <TOKEN> `
  --node-id win-pc `
  --name "Windows" `
  --local "http://127.0.0.1:<QwenPaw端口>"
```
`<QwenPaw端口>` 用 `%USERPROFILE%\.qwenpaw\desktop_port` 里的值；服务版默认 `8088`。

### Linux

```bash
python agent.py --hub ws://100.x.y.z:8088 --token <TOKEN> \
  --node-id study-pc --name "书房电脑" --local http://127.0.0.1:8088
```

### macOS（使用 App 自带的 Python）

如果不想装系统 Python，可以直接用桌面 App 内置的解释器：

```bash
cd ~/QwenPawNode
PYTHONPATH="/Applications/QwenPaw Desktop.app/Contents/Resources/binaries/channel-runtime/site" \
"/Applications/QwenPaw Desktop.app/Contents/Resources/binaries/python-runtime/python/bin/python3" \
agent.py --hub ws://100.x.y.z:8088 --token <TOKEN> \
  --node-id mac --name "MacBook" \
  --local "http://127.0.0.1:$(cat ~/.qwenpaw/desktop_port)"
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

### 4. 设备数据镜像

节点上线时立即同步一次，之后每 5 分钟增量同步：

- 最近 **200 个会话**，每个会话最近 **200 条文本消息**
- 全部定时任务 + 最近 **50 次运行结果**
- 数据存到 NAS 的 `~/.qwenpaw/node-hub/node-hub.db`（Docker 为
  `/app/working/node-hub/node-hub.db`），默认保留 **90 天**
- 附件、图片、音频不会同步，只同步文本

手机端行为：

- 任务列表会合并「Hub 派发的任务」和「设备已同步的全部会话」；云端镜像
  会话带云图标，点击查看完整历史
- 定时任务离线时自动读云端镜像，只读展示任务和运行结果
- 新装节点或刚重连时，等 3 秒左右会完成第一次同步；之后最多滞后 5 分钟

如果想立即刷新，重启节点连接（App 重开或重启 agent）即可。

### 5. 产物上传到 WeKnora（复用已有的 MCP 连接）

手机端「全部产物」里的 ↑ 按钮，默认行为是**自动生成一条任务**，直接出现在
任务列表里：

> 使用本机已启用的 MCP 服务「chuyang-weknora-mcp」里的 `add_document`，
> 把工作区文件 `uploads/xxx.md` 上传到 WeKnora 知识库。

也就是说，**不需要在 node-hub 里再配一遍令牌**。只要 NAS 上的 QwenPaw 已经
启用了一个 WeKnora MCP 连接（工具箱 → MCP 服务），插件会自动发现它：

- 读取 `~/.qwenpaw/config.json` 的 `mcp.clients`，找 `name` 或 `url` 里带
  `weknora`、且 `enabled=true` 的客户端，把显示名（例如
  `chuyang-weknora-mcp`）写进指令；检测不到时也可以手动填写服务名；
- 指令直接派发给**产出这些产物的同一个节点、同一个会话**（也就是手机当前
  聊天），用户消息和 Agent 回复会出现在当前对话里，不新建任务。

「全选 → 上传到资料库」只发**一次请求、一条指令**，指令里列出所有文件，
Agent 逐个上传后返回每个文件的结果。手机提示会显示「已发送上传指令
（N 个文件）」。

需要在 WeKnora 端点里做两件事：

1. 勾选**写入**工具组（`add_document` / `update_document` /
   `delete_document`，默认关闭）；
2. 如果 QwenPaw 侧给 MCP 工具开了「调用需审批」，先在 NAS 上允许一次，
   否则 Agent 会停在审批上。

知识库默认是 `初阳的知识库`：不填时指令里会直接写
`knowledge_base_id = 初阳的知识库`；要换库就在「资料库」里填对应的 ID 或名称。

#### 可选模式

「资料库」设置里保存的 `mode` 控制上传路径：

| mode | 行为 |
| --- | --- |
| `auto`（默认） | 有直连配置 → 直连；否则生成上传任务（复用已有 MCP） |
| `task` | 强制生成上传任务，由 Agent 调用已有 MCP（`agent` 是它的旧名） |
| `mcp` | 直连 MCP 端点（需要地址 + 令牌 + 知识库） |
| `local` | 只复制到本地工作区（旧行为） |

直连模式仍然保留：填了 MCP 地址、令牌和知识库后，也可以在设置里点
「测试连接」拉取工具列表，之后由 Hub 直接调 `add_document`，不经过模型，
速度更快、结果更确定。配置保存在 `~/.qwenpaw/node-hub/weknora.json`
（权限 0600），环境变量可覆盖：`WEKNORA_UPLOAD_MODE`、`WEKNORA_MCP_NAME`、
`WEKNORA_KB_ID`、`WEKNORA_MCP_URL`、`WEKNORA_MCP_TOKEN`。

限制：WeKnora 内置端点的 `add_document` 接收 Markdown 文本或 URL，
**PDF / Word / 图片等二进制产物无法直接写入**；这类文件目前只会留在工作区。

## 五、安全边界

1. **节点令牌**只存 SHA-256 摘要，明文只在创建/重置时显示一次。泄漏后在页面
   「重置令牌」即可，旧令牌立即失效。
2. **NAS 暴露到 Tailscale 之外时务必开启 QwenPaw 登录认证**：
   `QWENPAW_AUTH_ENABLED=true`，并为 `allow_no_auth_hosts` 只保留 `127.0.0.1`。
   node agent 的 WebSocket 有独立令牌，不依赖 Web 登录态。
3. **PC 端 QwenPaw 保持 `127.0.0.1` 监听**，不要绑定 `0.0.0.0`。
4. **审批会转发到手机**：任务需要高危工具审批时，手机/Hub 页面会出现审批卡片，
   点「允许/拒绝」即可；也可以在那台电脑的 Console 里处理。确实可信的机器
   可以在「本机节点」卡片勾选「自动批准审批」，独立 agent 则用
   `--auto-approve` / `NODE_HUB_AUTO_APPROVE=1`。
5. 远程节点的输出按文本回传；涉及大文件时，让 Agent 把结果写到共享目录
   （NAS 挂载/SMB）而不是从对话里传。

## 六、当前限制

- 同一节点串行执行任务（避免多个任务争抢同一个会话）。
- 节点在执行过程中掉线，任务会在 20 秒宽限期后标记失败；离线期间派发的任务
  会排队，节点上线后自动投递。
- 不做跨节点文件同步，也不做多节点并行拆分——需要并行时，建多个节点分别派发。
- 事件保留 7 天（启动时清理），任务记录长期保留。
- 设备数据镜像默认同步最近 200 个会话、每个会话最近 200 条文本消息、
  定时任务最近 50 次结果，保留 90 天；附件/图片/音频不同步。
- 设备离线时，手机看到的是最近一次同步的只读镜像；运行/暂停/删除等操作
  需要设备在线。

## 七、排障

| 现象 | 排查 |
| --- | --- |
| 页面 404 | 插件没加载：`qwenpaw plugin list` 看是否有 `node-hub`，重启后再看日志 |
| 没有「本机节点」卡片 | 插件版本低于 0.8.0；安装 `node-hub-0.9.50.zip` |
| Windows / Mac 插件页打不开 | 先确认 App 在运行；端口看 `~/.qwenpaw/desktop_port`（Windows 是 `%USERPROFILE%\.qwenpaw\desktop_port`） |
| 节点一直离线 | 检查 Hub 地址、Tailscale、NAS 端口；在节点电脑执行 `curl http://100.x.y.z:8088/api/version` |
| 两个节点互相顶掉 | 同一个节点 ID 同时跑了插件内置模式和独立 `agent.py`；停掉其中一个 |
| 任务报「连不上本机 QwenPaw」 | 节点电脑上的 QwenPaw 没启动，或 `--local` / `desktop_port` 不对 |
| 任务一直「执行中」 | 本机在等审批；在手机或那台电脑的 Console 批准 |
| 手机看不到全部会话 | 等第一次同步（约 3 秒~5 分钟）；附件/图片不会同步；确认节点版本 0.9.50 |
| 切到 Mac 却显示云端定时任务 | 0.7.1 之前的问题；升级到 0.9.50 |
| 离线定时任务是只读 | 预期行为；运行/暂停/删除需要设备在线 |
| 401 | NAS 开了认证，页面用 `?token=` 或在控制台登录后再打开 |