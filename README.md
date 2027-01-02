# Superagent

调度层 **Agent Relay** 负责在 Codex、CodeBuddy、DSH 和其他 ACP 会话之间派发任务并回传结果。**SuperAgent** 是负责工单和审批的主调角色。普通会话可以互相委托，不会因注册获得主调权限。原有 `superagent` 包名、命令、MCP 服务名、HTTP 地址及数据目录保持不变。

与 agent_os 的 DAG/supervisor/dashboard 无耦合；只复用 ACP 协议与按需读取会话 transcript 的思路，不复制整段历史对话，定向任务和回执正文保存在本机 SQLite。

## Codex CLI 回投

本机 CLI 任务使用独立的 codex_runs 记录。Agent Relay 定向委托沿用 agent_messages 和原会话回传流程。

在发起任务的 Codex 线程内，从本仓库根目录运行。安装后也可将 `python -m superagent` 换成 `superagent`。从 ai-game 根目录调用内嵌仓库时，用 `python -m Tools.superagent.superagent`，保持同一个工作目录或显式指定相同的 `--data-dir`。

```powershell
python -m superagent codex-run --background --cwd C:/git/ai-game/CharacterLab/ParametricHuman "检查着装模型的接地情况"
python -m superagent codex-status
python -m superagent codex-status <run_id>
python -m superagent codex-run --background --resume <子线程UUID> --cwd <工作目录> "继续处理上次结果"
python -m superagent codex-retry <run_id>
```

- 省略 `--background` 时等到执行和回投结束。任务传 `-` 可从标准输入读取 UTF-8。默认模型为 `gpt-6.3-astra`，沙箱为 workspace-write。用 `--model` 选择其他模型。由本命令启动或续跑的任务才会登记，直接从 shell 启动的其他 CLI 不会被扫描。
- 父线程默认取 `CODEX_THREAD_ID`。环境缺失时可显式传 `--parent-thread`。只接收完整 UUID，拒绝覆盖当前父线程。前后台均无需运行 `serve`。不要把 ACP 的 super_id 作为 Codex 线程编号。
- 程序查找顺序为 `--codex`、`SUPERAGENT_CODEX_CLI`、Windows 用户目录下最近更新的 OpenAI Codex 桌面版程序、PATH。支持可执行文件路径和 JSON 命令数组。需要支持 `exec --json` 及 `queue --thread … --resume` 的版本。
- 终态由 CLI 事件和退出码共同决定。只向发起者投递 run_id、执行状态与子线程编号。收到消息后用 `codex-status <run_id>` 查询本机 `result_path` 与 `log_path`，检查交付结果。结果文件可能包含项目内容，保留在数据目录中。
- `delivery=queued` 表示 CLI 接收入队，唤醒警告见 `delivery_note`，不代表用户已读。明确失败按 `SUPERAGENT_MAX_DELIVERY_ATTEMPTS` 有限退避，`failed` 和 `pending` 可补投。超时为 `unknown`，投递中断可能停在 `sending`，两者均先人工核实。补投不重跑模型。强行结束监控进程或关机可能留下未结束的记录。

协议见 [CLI 命令](https://developers.openai.com/codex/cli/reference/) 和 [非交互式事件](https://developers.openai.com/codex/noninteractive/)。

## 架构

```
用户 ──(IDE 原生对话)──► superagent 会话 (conversationId)
                              │ MCP tools
                              ▼
   superagent service（HTTP API + SQLite 调度关系 + 唤醒循环）
     ├─ AcpRunner：buddycn --acp（IDE 会话）/ codebuddy --acp（独立 CLI）
     ├─ 三个 ACP agent：主 Superagent（事件/router/工单操作）、Topic Agent（话题归属）、Worker（执行）
     ├─ Dispatcher：按工单状态确定性派发/续跑 worker；worker 终态直接回写工单并通知 Superagent
     ├─ workers / events / superagents（只存关系、状态、结果标量、事件与游标）
     ├─ Inbox + WakeScheduler：事件入队 → debounce 合并 → 注入 superagent 会话
     ├─ Interaction(ask)：worker 权限/计划审批挂起，等 API/MCP 决议后继续
     └─ Hook 入口：外部/被接管会话的 Stop / SessionEnd / Notification → 事件
```

## 工单派发通知群

用飞书创建一个只有本人的内部私有群。将群的 `oc_…` ID 写入服务数据目录的 `dispatch_chat_id` 纯文本文件，或设置 `SUPERAGENT_FEISHU_DISPATCH_CHAT_ID` 后重启服务。环境变量优先，显式设为空可关闭。未配置时默认关闭。

启用飞书适配器和外发后，专用群按工单发送飞书原生卡片。每张卡显示状态、标题、来源、编号、创建时间和本机详情入口。实际启动 Worker 才算派发。待确认、排队、派发、暂缓、待收尾、失败、取消和结单都优先更新原卡。同状态续跑不重复发，启动时不回放旧工单。原卡已撤回或超出可更新时间才会重新建卡。

- 在运行 Superagent 的电脑上点击待确认卡的“执行”“暂缓”或“取消”，核对工单并再点一次确认。打开页面、预览链接和群里回复文字都不会执行。确认执行后进入原派发队列。暂缓后可在主会话继续处理。
- 本机确认页只绑定 127.0.0.1，默认端口 8766。可以通过 SUPERAGENT_FEISHU_CONFIRM_PORT 修改，设为 0 可关闭。服务成功启动确认页后，仅升级已经绑定在专用群、仍待确认且缺少入口的原卡，不补发旧审批。
- 群卡提交需要本机 WorkHub 在线，服务会核对本人账号、原消息、任务内容和本次等待。新飞书工单继续发 WorkHub 私聊卡，两个入口共享一次决定。手机上可以通过已有的“去 WorkHub 确认”打开私聊原卡。
- 出站使用 WorkHub 的 `larkcli-plus`。消息以本人身份发出，飞书可能不会弹出提醒。发送前核对本人群主、私有属性、成员数和机器人数。校验失败按外发策略重试，绝不改投来源群。
- 历史工单统计请结合关联 Worker 和派发记录。工单已关闭不代表派发过，手动启动也可能没有自动派发次数。

## 项目工件

- [`AGENTS.md`](./AGENTS.md)：Agent 手册（工件管理、命令、分层、核心机制、修改约定、坑位、配置）
- [`overview.md`](./overview.md)：设计文档（架构、数据模型、链路、并发与边界）
- [`doc/需求.md`](./doc/需求.md)：需求与验收标准（R1~R13）
- [`doc/技术抉择.md`](./doc/技术抉择.md)：ADR 索引 → [`notes/implemented/decision/`](./notes/implemented/decision/)

## 安装与依赖

- Python 3.10+（核心服务仅标准库）
- MCP 工具需要 `mcp` 包：`pip install -r requirements.txt`（或 `pip install -e .` 安装 `superagent` 命令）
- 测试：`python -m pytest tests -q`

## 快速开始（无需手动启动服务）

### 1. 配置 MCP 工具

工单管理端使用 `SUPERAGENT_MCP_MODE=router`。普通会话省略此项只加载五个 Relay 工具。由服务拉起的 ACP 主路由自动传入 router，其他 ACP 回合默认传入 relay。把 `mcp.example.json` 中的 `superagent` 条目合并到你的 `~/.codebuddy/mcp.json`（或项目 `.mcp.json`），调整 `PYTHONPATH` 为当前 `superagent` 目录；建议在 `env` 里加上项目根目录：

```json
{
  "mcpServers": {
    "superagent": {
      "command": "python",
      "args": ["-m", "superagent.mcp_server"],
      "env": {
        "SUPERAGENT_URL": "http://127.0.0.1:8765",
        "SUPERAGENT_MCP_MODE": "router",
        "SUPERAGENT_CWD": "<你的项目根目录>",
        "SUPERAGENT_ACP_CLI": "buddycn",
        "PYTHONPATH": "<abs-path-to>/superagent"
      }
    }
  }
}
```

**MCP 服务会自动拉起协调进程**：首次调用服务类工具时，若 `SUPERAGENT_URL` 不健康，MCP server 会自动以脱离父进程的方式（detached）启动 `python -m superagent serve` 并等待就绪，IDE 退出后协调服务仍常驻。`SUPERAGENT_AUTO_START=0` 可关闭自动启动（需要自己手动 `python -m superagent serve`）。`SUPERAGENT_ACP_CLI`：`buddycn`=通过 IDE 窗口运行会话（默认），`codebuddy`=独立 CLI 会话。

### 2. 创建 Superagent 会话

**Superagent 必须通过创建得到**：创建时会新建一个 ACP 会话，设置 `agent=superagent` 配置并注入 `superagent.md` 中的系统规则（bootstrap 提示词）。**不支持把已有会话“升级”或绑定为 Superagent**（那样缺少系统提示词/agent 配置）。

方式 A（推荐，MCP）：在任意会话让模型调用 MCP 工具：

```
create_superagent(name="main", cwd="<项目目录>")
```

会自动拉起协调服务并创建新的 Superagent 会话，返回 `conversation_id` 与 `bootstrap_reply`；之后打开该 Superagent 会话对话。

方式 B（命令行，需协调服务已启动）：

```bash
python -m superagent serve --host 127.0.0.1 --port 8765 --cwd <项目目录> --data-dir <数据目录>
python -m superagent create-super --name main --cwd <项目目录>
```

> `POST /api/superagents` 传入 `bind_conversation_id`/`conversation_id` 会被拒绝；旧的 `promote_superagent` / `promote_self.py` / `/api/superagents/promote` / CLI `promote` 已移除。

### 3. 体验完整闭环

在 Superagent 会话里直接说需求，它会调用 `spawn_worker` 派发后台 worker；worker 完成后服务把 `[Superagent event digest]` 注入回该会话，superagent 调用 `continue_worker` / `stop_worker` / `spawn_worker` / `noop` 做决定。

也可以命令行模拟：

```bash
python -m superagent spawn --super-id <id> "只回复 superagent-ok"
python -m superagent workers
python -m superagent worker <worker_id>
python -m superagent events --super-id <id>
```

## 双层协作看板

服务启动后访问 [业务看板](http://127.0.0.1:8765/ui/superagent) 或 [调度看板](http://127.0.0.1:8765/ui/relay)。非默认端口以 `python -m superagent dashboard` 返回的 views 为准。

- **SuperAgent** 显示工单分布、主调和执行者。选择主调会话或状态筛选，打开工单查看关联 Worker，点击会话进入调度层。[工单详情与话题](http://127.0.0.1:8765/ui/tickets) 保留原有输入、交付物、历史与外发详情。
- **Agent Relay** 展示运行时配置、会话归属、工作状态和投递记录。选择 Worker 可以回到原工单。定向消息按父委托、原任务和回执互相定位，Codex 投递显示回合和处理路径。原主调事件单独计数，地址数不代表在线进程数。
- 工单窗口最多 500 条，未关闭优先。最近 200 条定向消息和 100 条主调事件可供定位。顶部汇总为全量。页面可见时每 5 秒刷新，输入、查看详情或切到后台时暂停自动刷新。服务不可用时保留最近数据并提示断连。
- **Codex** 管理端可允许 superagent MCP 的 `get_agent_dashboard`，普通模式使用 CLI dashboard。将 [agent-dashboard](integrations/codex/agent-dashboard/SKILL.md) 所在目录安装到 Codex 的 skills 目录。说“打开协作看板”或“查看 Agent Relay 调度”，可在侧栏加载实时页面。对话内的统计是采样快照。
- 本机只读接口 `GET /api/dashboard` 返回页面所需元数据。`GET /api/dashboard?summary=1`、MCP 和 CLI 仅返回汇总，不传消息正文、工单内容、启动命令或会话路径。看板不派发或确认任务。

## Agent Relay 跨会话委托与主动回传

发件人和收件人可分别使用 Codex、CodeBuddy、DSH 或配置的 ACP 运行时。原主会话和 Worker 直接用已有的 `s-` / `w-` ID。普通注册只创建地址，不给主调权限。按授权选择工作区和接收方。

在包根目录用 PowerShell 演示从当前 Codex 线程派发到新 DSH 会话。服务使用同一个数据目录，示例需要已启动服务、有效的线程 UUID 和已配置的 DSH。

```powershell
$project = (Get-Location).Path
$source = python -m superagent agent register --runtime codex --cwd $project --session-id $env:CODEX_THREAD_ID | ConvertFrom-Json
python -m superagent agent list
$request = [guid]::NewGuid().ToString()
python -m superagent agent send --source-id $source.agent.agent_id --target-id new:dsh --request-id $request --task "只读检查 README 中的启动步骤，返回结论"
```

`agent list` 查看已有地址。复用返回的 agent_id 即可续问。已有 ACP 会话传原工作区和 `--session-id`，新会话在首个任务到达时才启动。同一发件人重试同一任务要复用 request_id。任务已入队即可结束调用方本轮，无需循环查询。除了 MCP 还有 CLI 和本机 JSON HTTP 接口。仅信任同一台机器上的调用方，地址与消息 ID 仅用于路由，不能充当身份认证。

使用 MCP 派发时，source_id 默认 self。宿主已绑定地址或提供 Codex 线程标识时自动解析来源。send_agent_task 成功后读取 message.status 和 notification。若为 queued，可以结束本轮；服务在任务完成或确定失败后排队发送 result，尝试唤醒 notification.recipient_id。按 reply_for 关联原任务，无需轮询。重试返回原任务，遇到 uncertain 先核实执行结果，不要盲目重发。

| 接收方式 | 何时完成 |
|---|---|
| CodeBuddy、DSH、其他托管 ACP | 由调度器读取本轮结果，自动向发件人回传。不用逐个装 MCP 或 Stop Hook。受限的 agent_mail 提供目标选择、转派、进度、交互与自唤醒工具。 |
| Codex，默认 `app-server` | 收到 `[Agent Relay task]` 或 `[Agent Relay result]` 时直接在本轮作答。调度器自动关联回合与消息，回传最终答复。无需 Stop Hook、主动查收或调用 finish。 |
| Codex，兼容模式 `queue` | `codex queue` 仅入队。使用 `agent_inbox` 读取摘要对应的正文，处理后用 `finish_agent_task` 或下面的 CLI 确认。 |
| 外部自管的 Agent | 可通过 `POST /api/agents/finish` 对已派发消息报告完成。若使用结束 Hook，必须能关联到原回合的 agent_id、message_id。普通会话结束事件不自动匹配定向任务。原 Worker Hook 仍走 `/api/hooks/event`。 |

```powershell
python -m superagent agent inbox --agent-id $recipient --message-id $message
python -m superagent agent finish --agent-id $recipient --message-id $message --result "核实后的结论"
```

失败时在 finish 增加 `--failed`。task 完成仅生成一次反向 result，确认 result 不再产生回执。转派用 `--parent-id` 关联当前 task。上游先提交等待，等所有子任务的回执处理完，再用最后一轮的汇总回传。多子任务由接收方合并结果。禁止转回祖先会话，普通端点的嵌套委托只能发给普通端点。

### 发现、选择和复用目标

用 `list_agents` 或 `python -m superagent agent list` 读取 `targets`。`agents` 保留原始地址簿，含暂停或已结束的托管会话。受限调用方的 `list_agents` 只返回本轮可选目标。服务不会为了列出目标创建会话、遍历历史或探测远端。

| target_id 示例 | 选择依据 |
|---|---|
| `new:dsh`、`new:codex` | 按需新建会话，可用 `cwd` 指定项目，省略时使用发件工作区。不同 request_id 创建独立地址，重复请求返回同一任务。Codex 仅 App Server 支持新建。 |
| `agent:codebuddy:review` | 复用配置指定的会话，未指定 session_id 时在首次使用后绑定。可配置说明和独立工作区。 |
| `a-…`、`s-…`、`w-…` | 复用已登记的普通、主调或 Worker 会话。可以直接使用上次派发返回的 `message.target_id`。 |

MCP `send_agent_task` 或 CLI `agent send` 可用 `source_id=self` 自动识别当前会话。受限的 `agent_mail.send_agent_task` 自动填写来源和父任务，不能将普通委托转入工单流程。请求不接受命令、任意 URL 或凭据。

### 跨项目派发

`send_agent_task`、`agent_mail.send_agent_task` 和 `POST /api/agents/send` 都接受可选 `cwd`，CLI 对应 `agent send --cwd`。要在另一个项目里新建会话，选择已配置的 `new:运行时` 并传入协调服务所在机器上已有的绝对目录。目录不会自动创建，回执仍发给原会话。

```json
{
  "source_id": "self",
  "target_id": "new:codex",
  "cwd": "G:/git/other-project",
  "task": "只读检查 README 的启动步骤，返回结论",
  "request_id": "check-readme-001"
}
```

复用地址或具名 Agent 时可省略 `cwd`。如果传入，目录必须与目标绑定的工作区一致。重试原请求时保持 `cwd` 一致，切换项目请用新的 `request_id`。工作目录只指定启动位置，权限仍按下文的策略执行。

### 派发任务的权限

服务默认使用 `SUPERAGENT_APPROVAL_POLICY=auto`。Relay 派发的 `task` 直接使用执行端可用的最高工具权限，包含读写文件和运行命令。只向可信目标派发。原生权限请求和主动发起的 `permission` 自动处理，不向父 Agent 或 WorkHub 发审批。需要业务信息的 `elicitation` 提问仍暂停并通知父会话。设置 `SUPERAGENT_APPROVAL_POLICY=ask` 后重启服务，可恢复下文的逐级审批。

- CodeBuddy 进程使用 `bypassPermissions`，ACP 优先选择运行时提供的全权限模式，并自动应答单次许可。DSH 使用其 ACP 单次许可。自定义启动器已有的显式命令行配置保留。
- Codex 直连派发使用 `approvalPolicy=never` 与 `dangerFullAccess`。外部窗口消费的队列没有权限字段，仍按该窗口设置运行。
- 通用 CLI 和 stdio 进程通过 `SUPERAGENT_RELAY_FULL_ACCESS=1` 得知当前任务授权。JSON stdio 和 HTTP 的 task 包含 `full_access` 布尔值，桥接程序负责应用。执行端自身限制和操作系统权限仍生效。
- 在进入任务前仍校验工单、工作区和目标。回执、进度、审批通知及自唤醒不继承该策略。

### 子任务审批、提问和进度

收到 `[Agent interaction_request]` 或 `[Agent Relay interaction_request]` 表示子任务正在等决定。用 `agent_interaction(action="list")` 核对原任务、实际操作和待决编号，再用 `agent_interaction(action="resolve", interaction_id=…, decision=…, content=…)` 处理。普通文字回复、通知投递完成、任务回执和原工单确认都不能批准这次操作。

| decision | 适用情况 |
|---|---|
| `allow` | 原委托已明确授权且运行时提供单次许可。不能授予会话级或永久权限。 |
| `deny` | 超出授权、无法核验或拒绝回答。 |
| `answer` | 用 `content` 对象回答问题，按 schema 填写必需字段。 |
| `escalate` | 沿原始任务链向上转交一级。旧审核方立即失去决策权。 |
| `ask_user` | 确需本人判断时通过 WorkHub 发选择卡。此后仅原卡的本人席位答案有效。 |

子任务可用 `agent_interaction(action="request", kind=…, title=…, request_id=…)` 主动暂停。`permission` 附 `operation` 说明具体操作，`elicitation` 附对象 `schema`。auto 模式下权限申请直接返回，提问及 ask 模式下的权限申请等待到答复或失效。只在收到明确 `allow` 后执行该次操作，遇到连接错误不得推定同意。用 `report_progress(summary, request_id)` 主动报告重要进度，不会结算任务。普通任务完成或失败仍只产生一次 `result`。这些消息单独进入 Relay 收件箱，不用 `ack_events`。

```powershell
python -m superagent agent interactions
python -m superagent agent resolve --interaction-id $id --decision escalate
python -m superagent agent resolve --interaction-id $id --decision answer --content '{"plan":"B"}'
python -m superagent agent request --kind permission --title "读取构建报告" --operation "读取 build/report.txt" --request-id read-report
python -m superagent agent progress --summary "已完成检查" --request-id check-done
```

- 受限 MCP 自动绑定当前回合。CLI 和通用 MCP 使用下文的宿主标识，未注入消息 ID 时，主动申请和报告进度需带当前委托的 `message_id`。仅限可信本机的 `POST /api/agents/{request,interactions,resolve,progress}` 使用同一参数及 `agent_id`。HTTP 的 `request` 在等待时返回 `waiting`，重试必须复用同一请求键和内容，CLI/MCP 自动等待。
- Relay 托管的 ACP 任务与 Codex App Server 直接执行的已核验回合可拦截原生请求。Codex 由其他窗口持有的回合、旧队列及通用 CLI、JSON 和 HTTP 桥接需主动调用工具或接口。外部窗口原生审批继续由原窗口处理。普通工单 Worker 沿用原审批策略和 `resolve_interaction`，不会因 Relay 授权改变派单权限。
- WorkHub 需启用飞书适配器、出站和本人卡片。权限卡只能单选本次允许或拒绝。单字段枚举可直接点选，复杂回答需按字段提交。发卡失败或结果不明时终止请求，不回退群聊、不重复发送。
- 等待沿用 `SUPERAGENT_APPROVAL_TIMEOUT_SEC`（0 表示不单设审批时限），还受原运行时和回合超时限制。原任务终止、超时或服务重启后旧决议失效，不能恢复已中断的进程请求。服务重启后需核实 uncertain 消息。

### 为当前会话安排唤醒

`agent_wake(action="schedule", …)` 的 `task` 是唤醒时要处理的内容。`request_id` 在本会话内唯一，重试复用。`at` 必须是带时区的未来 ISO 时间，如 `2030-01-02T09:00:00+08:00`。也可以用 `delay_seconds`。`interval_seconds` 表示固定重复间隔，未指定起点时首次在一个间隔后执行。时长均为正整数秒。

`agent_wake(action="list")` 列出当前会话的活动计划及待投递的单次唤醒，`include_inactive=true` 包含历史。`agent_wake(action="cancel", wake_id=…)` 取消未来和仍在排队的唤醒，不中断已开始的回合。下一次时间按 UTC 返回。CLI 对应操作如下。

```powershell
python -m superagent agent schedule --task "复查构建" --delay-seconds 600 --request-id build-check
python -m superagent agent schedule --task "汇总未结事项" --at "2030-01-02T09:00:00+08:00" --interval-seconds 86400 --request-id daily
python -m superagent agent wakes
python -m superagent agent cancel --wake-id $wakeId
```

受限 ACP 工具由服务绑定本会话。其他宿主为 MCP 或 CLI 设置已登记的 `SUPERAGENT_AGENT_ID`。Relay 启动的 CLI/stdio 子进程还会收到 `SUPERAGENT_MESSAGE_ID`。Codex 可使用宿主提供的 `CODEX_THREAD_ID` 及 `SUPERAGENT_CWD`（默认当前目录）。若 MCP 宿主未传线程 ID，可在当前 Codex 线程中使用 CLI。没有宿主身份时自唤醒工具返回错误，不猜测最近会话。

本机 HTTP 调用 `POST /api/agents/{discover,schedule,wakes,cancel}` 时传入本人的 `agent_id`，受限回合同时传入 `message_id`。接口仍是受信任的本机控制面。按原授权处理 `[Agent wake]` 或 `[Agent Relay wake]`，自动收尾后不向自己发回执。旧版 Codex queue 仍需确认。定时计划依赖服务运行，停机错过多次只补一次，前一次未结束时跳过该周期。目标已移除、关联工单关闭或不再允许派发时，停止后续周期。

### Codex 的两条投递路径

- 服务端核对线程 UUID 和工作目录，无其他写入方时使用 `thread/resume` 和 `turn/start`。按线程及回合 ID 接收 `turn/completed`，不自动批准交互请求。
- 桌面端或其他客户端持有写入权时，先用 `fs/watch` 订阅目标线程的变更通知，再用 `thread/queue/add` 入队。原客户端负责消费任务。调度器通过 `thread/turns/list` 分页核对绑定的回合，每页 8 轮，按 `clientUserMessageId` 与回合 ID 核对。无结束时间的中间记录不能判定为失败。接收方不用轮询。
- 两条通道都使用标准输入传递正文。调度器只回传对应回合的最终答复，遇到用户插话、失联、超时或无法核实的结果，保留 `uncertain` 等待核对。接收人应核实工具执行结果，回合结束本身不保证业务验收通过。
- 默认使用支持这些接口的本机 Codex 版本，部分接口为实验功能。需要兼容旧客户端时，在启动服务前显式配置 `SUPERAGENT_CODEX_TRANSPORT=queue`。同一条任务不会自动换通道重发。

### 重启与接入配置

共用原 SQLite 数据目录。重启后 queued 继续派发，delivered 等接收方确认，waiting 继续等子任务。提交后丢失终态会进入 uncertain，原委托保留队列保护。Codex 启动时及运行中按原线程、目录、消息 ID 和回合 ID 只读核对。待核实的 Codex 结果通知允许后续独立消息继续投递。超过历史页数上限或有混入输入时，先核对原会话再用原消息 ID 确认。完成状态明确的静默自唤醒无需返回正文，普通委托仍需最终结论。不要在不确定时重发。完成通知与任务终态在同一事务中写入。服务重启不会复活已关闭的第三方窗口，也不能接回中断的 stdio 流。

`agent_runtimes.json` 由本机服务管理员维护。示例用启动命令数组，按实际安装位置替换。可添加其他支持 ACP stdio 和恢复会话的运行时。Codex 只接受一个绝对程序路径。不要把密钥或用户任务写成启动参数。

```json
{
  "codebuddy": {
    "argv": ["node", "/opt/codebuddy/bin/codebuddy", "--acp"],
    "description": "通用开发",
    "agents": {
      "review": {"name": "评审", "description": "检查变更", "agent": "review"},
      "existing": {"session_id": "existing-session-id", "cwd": "/work/project"}
    }
  },
  "dsh": {"argv": ["dsh", "--profile", "acp"], "env": {"DSH_HOME": "/path/to/dsh-home"}},
  "codex": {"argv": ["/opt/codex/bin/codex"]},
  "local": {"transport": "cli", "argv": ["/opt/assistant", "--print"]},
  "sdk": {"transport": "stdio", "argv": ["/opt/agent-bridge"]},
  "remote": {"transport": "http", "url": "https://example.org/relay", "token_env": "RELAY_TOKEN"}
}
```

服务启动时加载配置，改动后重启。Windows 上用 Node 的 `--import` 预加载模块时，绝对路径需写成文件 URI，例如 `file:///C:/tools/dsh-acp.mjs`。仅可用的已配置启动器、带绝对路径的 `SUPERAGENT_CODEX_BIN` 及已有托管地址可调度。没有配置时不会自动启用 PATH 上的客户端。`agents` 按运行时定义，默认使用服务工作区。ACP 的 `agent` 指定运行时支持的选项，若未能选中则不投递正文。

- `acp` 是默认协议。支持 ACP stdio 和恢复会话的客户端直接配置 `argv`。
- `cli` 通过 UTF-8 标准输入传入完整提示，读取标准输出。会话上下文由命令自行管理。进程还会收到 `SUPERAGENT_PROFILE` 与 `SUPERAGENT_SESSION_ID`。
- `stdio` 在标准输入读取一条 JSON，`http` 接收相同的 POST JSON。字段为 `agent_id, message_id, kind, profile, session_id, cwd, prompt`。返回 `{"result":"结论","session_id":"可选的会话ID","failed":false}`。绑定后不能变更会话 ID。HTTP 只访问固定 URL，不跟随重定向。可选 `token_env` 指定保存 Bearer 凭据的服务端环境变量。远端必须受信任且获准接收工作区与任务内容。
- `cli`、`stdio`、`http` 遵循服务回合超时，未配置时默认 600 秒。协议不匹配时需先实现对应桥接。未能确认提交结果时按 uncertain 处理。

## 外部 / 已存在会话的完成感知（Hook）

`adopt_session` 可接管一个已有 conversationId 的会话。它的完成通过 CodeBuddy/Claude 风格的 hook 事件通知服务：

- 把 `hooks.example.json` 的配置合并到 `.codebuddy/settings.json`（把命令里的路径改成绝对路径）。
- hook 脚本 `superagent/hook.py` 从 stdin 读入事件 JSON，POST 到 `http://127.0.0.1:8765/api/hooks/event`，失败静默退出 0，不阻塞会话。
- Hook 输入里的 `session_id`（即 conversationId）用于匹配 worker；`Stop` 事件表示 Agent 完成一轮响应，是完成信号；`SessionEnd` 在切换/清空会话时也会触发，因此不作为完成信号（被忽略）。若事件没带结果，服务会按需读取该会话 transcript 的最后 assistant 文本（`transcript_path` 或自动定位）。
- 重复的 `Stop` 同结果会自动去重；由本服务驱动的 worker 完成以 ACP 响应为准，hook 事件会被忽略避免重复。
- 不配置 hook 时，服务驱动的 worker 依然能正常上报完成事件。

## 审批策略（自动执行 vs 停下来等人工）

- `SUPERAGENT_APPROVAL_POLICY=auto`（默认）适用于 Relay 派发的任务和普通 Worker。收到 ACP `session/request_permission` 时自动选 allow 选项，继续执行。
- `SUPERAGENT_APPROVAL_POLICY=ask`：挂起 worker（状态 `needs_attention`），写入 `interaction_request` 事件并唤醒 superagent；通过 MCP `resolve_interaction(worker_id, request_id, decision=allow|deny|cancel)` 或 HTTP/CLI 决议后继续；超时自动拒绝（`SUPERAGENT_APPROVAL_TIMEOUT_SEC`，默认 0，等待时限沿用回合设置）。
  - CLI：`python -m superagent resolve <worker_id> <request_id> --decision allow`

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `SUPERAGENT_DATA_DIR` | `<cwd>/superagent_data` | SQLite 状态与数据目录 |
| `SUPERAGENT_PORT` / `SUPERAGENT_HOST` | `8765` / `127.0.0.1` | HTTP API 监听 |
| `SUPERAGENT_ACP_CLI` | `buddycn` | `buddycn`（IDE）/ `codebuddy`（独立 CLI）/ 自定义命令 |
| `SUPERAGENT_CWD` | 当前目录 | 默认会话工作目录 |
| `SUPERAGENT_AUTO_WAKE` | `1` | 事件是否自动唤醒 superagent |
| `SUPERAGENT_WAKE_DEBOUNCE_SEC` | `1.0` | 事件合并等待时间 |
| `SUPERAGENT_APPROVAL_POLICY` | `auto` | `auto` / `ask` |
| `SUPERAGENT_APPROVAL_TIMEOUT_SEC` | `1800` | ask 挂起超时（秒，`0` 为不限） |
| `SUPERAGENT_TURN_TIMEOUT_SEC` | `0` | ACP 与 Codex 回合时限，0 表示不限总时长 |
| `SUPERAGENT_CODEX_RECHECK_SEC` | `60` | Codex 安静订阅和中断投递的核实间隔（秒） |
| `SUPERAGENT_CODEX_HISTORY_PAGES` | `16` | 每次核实的历史页数上限，每页 8 轮 |
| `SUPERAGENT_MAX_DELIVERY_ATTEMPTS` | `3` | 唤醒投递失败最多重试次数 |
| `SUPERAGENT_TRANSCRIPT_HOME` | `~/.codebuddy` | transcript 读取根目录 |
| `SUPERAGENT_RUNTIME_FILE` | 数据目录下的 agent_runtimes.json | 服务端可信启动配置 |
| `SUPERAGENT_CODEX_TRANSPORT` | `app-server` | 默认自动回传，`queue` 仅投递摘要 |
| `SUPERAGENT_CODEX_BIN` | `codex` | 指定 Codex 程序，非默认值优先于文件配置 |
| `SUPERAGENT_QUEUE_TIMEOUT_SEC` / `SUPERAGENT_DELEGATION_DEPTH` | `20` / `8` | 入队超时（秒）与最大任务层数 |
| `SUPERAGENT_ACP_CMD` | 空 | 覆盖 ACP 启动命令（可传 JSON 数组） |
| `SUPERAGENT_AUTO_START` | `1` | MCP/脚本在服务不可达时是否自动拉起 detached 协调服务 |

## Agent Team 主动协作

Team 和工单路由共用 Relay。每个成员有自己的目标、观察范围和持久化游标。成员可以发现重复工作、提出改进、认领和复盘。提案不会自动变成全权限委托、飞书消息或工单。

1. 在已有的 `agent_runtimes.json` 的 `codebuddy.agents` 中加入 `"infra": {}` 和 `"qa": {}`。成员也可以直接引用已登记的普通会话 ID。建议使用专门的会话。旧版 Codex queue 不能充当成员。
2. 把 [agent_team.example.json](agent_team.example.json) 复制到数据目录的 `agent_team.json`，按需调整目标和选择器。也可以用 `SUPERAGENT_TEAM_FILE` 指定路径。重启协调服务生效。移除配置后重启会撤销排队中的观察。
3. 用 `python -m superagent team` 查看成员、最近 100 个匹配结果的指标和最近 100 个提案。未配置时关闭。首次启用、重新加入或更改目标和观察范围时从当前结果序号开始。相同配置重启保留游标。

| watch 选择器 | 范围 |
|---|---|
| `agent:codebuddy:dev` | 指定的具名 Agent |
| `a-...`、`s-...`、`w-...` | 指定的已登记地址，仅观察其经 Relay 接收的委托 |
| `new:codebuddy` | 与成员同工作区、该运行时下未绑定具名配置的普通会话，含已登记会话 |

对 `new:运行时` 的观察，还可以在成员配置加 `"workspace_patterns": ["G:/project/.replay/lane-{n}/game"]`。只匹配已登记的同运行时、非具名会话。模板必须使用绝对路径和已有的固定根目录，单个 `{n}` 只匹配正整数，不扫描文件系统。首次添加模板时，尚未唤醒过的相同成员保留原启用序号。

`interval_seconds` 默认 1800 秒，范围 60 到 604800 秒。合并期间没有新的匹配结果、队友的待认领提案或待跟进的认领，就不会调用模型。一个成员同时最多有一轮观察。每次最多消费 100 个结果、10 个新提案，积压留到下轮。只观察成功和确认失败的委托。自唤醒派生的委托、进度、审批均不会触发观察。

派发可选填 `activity`（CLI 用 `--activity`），例如“搭建战斗验收环境”。仅填写可共享的短标签，最多 120 字。Team 只统计次数、结果、重试、含排队的总耗时和高频标签，不转发任务和回执原文。未提供标签时，成员无法凭指标还原具体工作。

成员通过普通回合返回一条 JSON 决策，无需新增 MCP。可用 `{"op":"skip"}` 放弃本轮。只收到同伴提案时不能再提出新提案。稳定键 key 用英文短名，团队内忽略大小写。认领后系统会在下一个观察周期安排一次专门分析，可交付设计或验收方案。每个负责人对同一提案最多自动跟进一次，需要实际操作的工作仍按原授权进行。后续有新信号时可以复盘。已绑定的成员也可主动使用以下命令。

```powershell
python -m superagent agent team --op status
python -m superagent agent team --op propose --key test-setup --note "三次重复准备测试环境，建议复用脚本并对比耗时"
python -m superagent agent team --op claim --key test-setup
python -m superagent agent team --op complete --key test-setup --note "已交付脚本和测试"
python -m superagent agent team --op review --key test-setup --note "后续五次准备耗时下降，继续观察"
```

认领者可在完成前使用 `release` 释放。只有负责人能提交完成结果与复盘。团队共享提案和复盘记录，勿填写敏感信息。本机可信客户端使用 `POST /api/agents/team_status` 查看概况，`POST /api/agents/team` 传入成员 agent_id、op、key 和 note。地址用于路由，本机控制面只供可信调用者使用。

## MCP 工具

默认 `SUPERAGENT_MCP_MODE=relay` 和受限的 `agent_mail` 只提供以下五项。更新宿主白名单并重新连接 MCP 后生效。

| 工具 | 作用 |
|---|---|
| `list_agents` | 发现可派发目标 |
| `send_agent_task` | 异步派发，结果由服务自动回传 |
| `report_progress` | 报告重要进度 |
| `agent_interaction` | 用 action 选择 request、list、resolve |
| `agent_wake` | 用 action 选择 schedule、list、cancel |

管理端设为 `router`，增加工单、会话、看板和摘要查询。旧版集成设为 `legacy`，同时保留登记、手工确认及原来的分项工具。旧版 Codex queue 宿主需要开启 legacy 或同步配置 `SUPERAGENT_CODEX_TRANSPORT=queue`，也可以使用 CLI 查收和确认。

| 管理工具 | 作用 |
|---|---|
| `get_agent_dashboard` | 只读双层汇总及本机看板地址 |
| `agent_inbox` | 按摘要 ID 查收定向消息 |
| `list_workers(super_id?)` | 列出 worker（状态/结果摘要/会话 id/待审批数） |
| `get_worker(worker_id)` | 单个 worker 完整状态、结果、待审批交互 |
| `spawn_worker(task, title?, cwd?, model?, super_id?)` | 派发新 worker（后台运行，立即返回） |
| `continue_worker(worker_id, prompt)` | 让 worker 继续一轮 |
| `stop_worker(worker_id)` | 停止 worker（ACP `session/cancel`） |
| `adopt_session(conversation_id, title?, cwd?, super_id?)` | 接管已有会话 |
| `list_recent_sessions(limit?, cwd?, all_workspaces?)` | 列出最近会话（标题/状态/最后活动/首条诉求/最近回复摘要/是否已被托管），用于挑选接管目标 |
| `get_session_detail(conversation_id)` | 查看单个会话在做什么（标题、状态、首条诉求、最近用户消息与回复） |
| `unbind_worker(worker_id)` | 解绑 worker（取消进行中回合并移除受管关系/事件；会话保留在 IDE） |
| `unbind_superagent(super_id or conversation_id)` | 解绑 superagent 并释放其所有受管 workers（会话保留在 IDE） |
| `resolve_interaction(worker_id, request_id, decision?, option_id?, action?, content?)` | 决策挂起的 permission/elicitation 交互 |
| `list_events(super_id?, include_delivered?, limit?)` | 查看事件收件箱 |
| `ack_events(up_to_seq, super_id?)` | 标记事件已读 |
| `noop(reason?)` | 声明本次事件无需动作 |
| `create_superagent(name?, cwd?, acp_cli?, auto_wake?)` | 创建全新 Superagent 会话（新 ACP 会话 + agent 配置 + bootstrap 系统规则） |

## HTTP API（供 MCP/CLI/Hook 共用）

- `GET /health`、`GET /api/state`
- `POST /api/agents/{register,list,send,inbox,finish}`，本地 JSON 客户端，list 传空对象。
- `GET/POST /api/superagents`（仅创建新会话；拒绝 bind/promote）、`GET /api/superagents/{id}`、`POST /api/superagents/{id}/auto-wake`、`POST /api/superagents/{id}/unbind`
- `GET/POST /api/workers`、`GET /api/workers/{id}`、`POST /api/workers/{id}/continue`、`POST /api/workers/{id}/stop`、`POST /api/workers/{id}/unbind`
- `POST /api/workers/{id}/interactions/{request_id}`
- `GET /api/sessions/recent?cwd=&limit=&all_workspaces=0|1`、`GET /api/sessions/{conversation_id}`
- `POST /api/sessions/adopt`
- `POST /api/hooks/event`
- `GET /api/events`、`POST /api/events/ack`

响应统一 JSON：`{"ok": true, ...}` / `{"ok": false, "error": "..."}`。

## 设计要点 / 限制

- **不复制对话记录**：`superagent.db` 只存 superagent/worker 关系、状态、结果标量、事件收件箱与游标；完整结果缺省时按需读会话 transcript（`~/.codebuddy/projects/*/<conversation_id>.jsonl`）。
- **唤醒投递**：事件入队后按 debounce 合并，单 superagent 串行投递；投递失败释放事件并按 `attempts` 限制重试。若用户正在该 superagent 对话里输入，ACP 服务端的 queue 语义会让摘要排队而不打断用户（依赖 ACP server 实现）。
- **Ask 挂起是内存态**：服务重启会丢失挂起中的审批（对应 worker 轮次也会随子进程终止）；业务上可重新发起。
- **superagent 自身不存回复**：superagent 会话历史由 IDE/CLI 自身保存；服务只记录 `last_wake_at`。
- **每个 ACP turn 起一个 ACP server 子进程**（与 agent_os 的 AcpBackend 一致的简单模型）；会话本身持久化在 IDE/harness 侧，续轮通过 `session/load` 重新挂接。
