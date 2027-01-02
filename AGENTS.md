# AGENTS.md — Superagent 项目手册

Superagent 是一个**无界面的常驻协调服务**：用户在 IDE 里只和一个 Superagent 会话对话，服务通过 ACP 管理后台 worker 会话，并把发生的事件汇总后唤醒 Superagent。项目含话题聚合、工单、飞书/Meegle 适配器与工单内嵌外发。

在本目录工作前先读本文件；架构与链路的深度说明见 [`overview.md`](./overview.md)，需求见 [`doc/需求.md`](./doc/需求.md)，技术决策索引见 [`doc/技术抉择.md`](./doc/技术抉择.md)。

---

## 1. 工件管理（强制）

**改代码的顺序：先落工件，再动代码，工件与代码同批提交。**

| 改什么 | 落在哪 | 格式 |
|---|---|---|
| 需求新增/变更 | `doc/需求.md` | 条目（背景 + 验收标准），实现后勾验收 |
| 技术决策（怎么定/为什么） | `notes/implemented/decision/<日期>-<标题>.md` | ADR：Problem / Decision / Alternatives considered / Consequences / Related；`Status: implemented` |
| 决策登记 | `doc/技术抉择.md` | 索引表加一行（编号 + 一句话结论 + ADR 链接） |
| 设计/架构变化 | `overview.md` | 对应章节更新 |
| 功能实现记录（可选） | `notes/implemented/feature/` | 仅当实现细节不适合放 ADR 时 |

- ADR 废弃不删除：标 `[已废弃 → 指向新条目]` 保留判断脉络。
- 决策编号：`doc/技术抉择.md` 索引表的 `#` 列递增（当前 D-001~D-038）。
- 判断口诀：这次改动会不会让一个**新会话的 Agent** 对系统行为的理解出错？会 → 必须落工件。
- `AGENTS.md` 只写「怎么干活」与「红线」，不重复 ADR 的决策内容。

## 2. 常用命令

```bash
# 全量测试（测试用 fake_acp_server 模拟 ACP）
python -m pytest tests -q

# 语法检查
python -m py_compile superagent/*.py tests/*.py

# 本地启动协调服务（HTTP API +  Coordinator + Dispatcher + 适配器线程）
python -m superagent serve --host 127.0.0.1 --port 8765 \
  --cwd <项目根目录> --data-dir <数据目录>

# 状态 / 命令行操作
python -m superagent state
python -m superagent workers
python -m superagent events --super-id <super_id>

# MCP stdio server（通常由 IDE 配置拉起）
python -m superagent mcp
```

- 当前仓库的本地数据在 `superagent_data/`（`.gitignore` 已忽略，勿提交）。
- 测试里的 ACP 由 `tests/fake_acp_server.py` 扮演；不要为测试连真实 IDE 窗口。

## 3. 目录结构与分层

```
superagent/
  service.py     ★协调核心：superagent/worker/ticket/thread/topic/event 生命周期、
                 Topic Agent 调用、Dispatcher 派发、外发动作、恢复、事件摘要与唤醒
  relay_runner.py  普通 peer 独立回合、执行锁和协调服务重启接管
  agent_team.py  团队成员观察范围、主动唤醒与提案协作
  agent_scheduler.py  Agent Relay 定向投递，peer_mcp.py 限定本轮转派
  relay_interactions.py 子任务审批、提问、逐级转交和 WorkHub 决策
  relay_catalog.py 可信配置与具名 Agent，relay_bridge.py CLI、stdio、HTTP 桥接
  relay_identity.py MCP 与 CLI 的当前会话解析
  codex_runner.py 本地 Codex CLI 任务执行、查询和回投
  codex_app_server.py Codex App Server 恢复、排队、回合归属及自动回传
  store.py       SQLite schema、迁移与 DAO（唯一 SQL 驻地）
  dispatch_bot.py  群机器人校验、Webhook 投递与回读，禁止打印密钥
  dispatch_cards.py  本人通知群的工单卡片渲染、定位、更新和本人选择表情
  dispatch_confirm.py / confirm.html  独立本机确认页与一次性选择，GET 不执行决定
  workhub.py     WorkHub Agent Dispatch 的本人确认卡和结构化回传
  adapters.py    Feishu(larkbridge) / Meegle 适配器、话题批次缓冲、
                 outbound 发送（larkcli-plus）、chat_map、echo 去重、AI 回复前缀
  acp_runner.py  ACP server 子进程启动与单轮 turn / permission 交互
  acp_client.py  ACP 协议客户端
  config.py      Config dataclass + 环境变量读取（唯一配置入口）
  http_api.py    HTTP API（MCP/CLI/Hook/测试共用）
  mcp_server.py  MCP stdio 工具表（调 HTTP API，不直接碰 Store）
  cli.py         命令行入口（serve / 操作命令 / mcp / hook）
  console.html   SuperAgent 业务与 Agent Relay 调度双层只读看板
  dashboard.py   原工单详情和持久化话题列表
  transcript.py  读取 IDE/CLI 会话 transcript，恢复状态并核实 CodeBuddy 本轮终止证据
  hook.py        Hook stdin → HTTP /api/hooks/event
  autostart.py   按需拉起 detached 协调服务（MCP/CLI 共用）
  bridge.py      外部会话桥接辅助
tests/
  fake_acp_server.py   假 ACP server（测试用）
  test_superagent.py   全量行为测试（service/store/adapters/http/mcp/cli）
doc/                  需求.md / 技术抉择.md（索引）
notes/                implemented/decision/*.md（ADR）、implemented/feature/
```

工作区侧的 ACP 规则/技能**不在本仓库内**，由运行时的 `SUPERAGENT_CWD` 指向的目录加载：

- `.codebuddy/agents/superagent.md`（主 Superagent 会话规则；缺失回退内置 `SUPERAGENT_SESSION_RULES`）
- `.codebuddy/skills/superagent-router/SKILL.md`（主 Superagent 事件处理/路由/工单操作技能）
- 此外 Topic Agent 规则当前内置在 `service.py` 的 `_TOPIC_AGENT_RULES` 常量中（见第 6 节坑位）。

分层约束（单向）：

```
http_api / mcp_server / cli / hook
  → SuperagentService（service.py）
      → store.py（SQLite） / adapters.py / acp_runner.py / transcript.py
          → config.py（配置）
```

- `mcp_server.py` 一律通过 HTTP API 操作服务，不直接 import `service.py`/`store.py` 做业务。
- 所有 SQL 只能出现在 `store.py`；`service.py` 通过 Store 方法读写。
- `adapters.py` 不创建工单、不判定路由；只做外部取数、话题批次缓冲、确定性过滤与 outbox 发送。

## 4. 核心机制（改代码前必读，细节见 overview.md）

### 4.1 三个 ACP agent + 进程确定性组件

**只有三个 ACP agent**：

| Agent | 职责 | 触发 |
|---|---|---|
| 主 Superagent | 收事件摘要，按 `superagent-router` 技能执行话题路由与工单操作（外发/关闭/继续/批准） | 事件入队后由 Coordinator 唤醒 |
| Topic Agent | 飞书消息话题归属判定（merge/new/ignore/backfill） | 适配器批次到达 `process_topic_messages` |
| Worker | 执行工单任务（编码/查证/评审等） | Dispatcher 按工单状态派发/续跑 |

进程侧确定性逻辑（非 agent）：Dispatcher（工单派发/确认门禁）、Coordinator（事件合并唤醒/重试）、Feishu/Meegle 适配器与 outbox 发送、启动恢复。**不要再引入独立的 Topic Router agent / Runner agent**（见 ADR D-001）；路由判断放技能，worker 终态直接由进程回写工单。

### 4.2 事件摘要与唤醒

- 事件入 `events` 表 → Coordinator 按 `wake_debounce_sec` 合并 → `_build_digest` 生成 `[Superagent event digest]`，**只含事件 id/类型与关联 id（ticket/worker/thread、紧急标记）**，不含详情摘要 → 注入主 Superagent ACP 会话。
- 主 Superagent 需要详情时自己调 MCP 工具（`get_ticket` / `get_worker` / `get_thread` / `list_events` / `list_pending_actions` 等）。
- 创建会话时通过 bootstrap prompt 注入 `superagent.md` 规则并设置 `prompt_injected_at`；正常唤醒只发摘要（`prompt_injected_at` 为空的旧/异常记录首次唤醒会补注规则）。成功唤醒推进 `last_wake_at`，失败释放事件按退避重试。
- 主 Superagent 处理完事件需 `ack_events`。

R25 / D-027 的 send.cwd 只决定新会话的工作区，不改变发件地址、既有会话或具名 Agent 的配置。

R24 / D-026 的默认 auto 只对已派发的 Relay task 开全权限。不要更改原窗口全局配置或把提问当成权限请求。ask 模式沿用 R23 / D-025，必须核对当前审核会话，不得自动允许。

R22 / D-024 只从服务配置和登记地址发现目标，不扫描历史或接受调用方指定的命令与 URL。自唤醒绑定会话，禁止生成自回执。

R29 / D-031 的独立执行进程必须先持有对应执行锁再核对执行号。协调服务重启不可取消它或过期其交互。已提交后执行者消失禁止自动重投。

Agent Relay 定向任务见 R16 / D-019、R17 / D-020。Codex 默认走 App Server，已有写入方用订阅和队列，codex_deliveries 记录提交路径与回合 ID。未匹配委托或夹杂其他用户输入时禁止自动回传。普通会话地址在 agent_endpoints，任务和回执在 agent_messages，按接收者和消息 ID 确认。原 ack_events 不处理定向消息。运行中断后 uncertain 必须核实，禁止自动重放。已有工单的归属、审批、关闭、人工等待与外发规则继续生效。

### 4.3 话题 → 路由 → 工单链路

```
larkbridge 飞书事件
  → FeishuWorkHubAdapter 过滤（删除/系统/忽略名字/机器人/自身 echo）与归一
  → 批次缓冲 topic_batch（普通消息按 batch_size 或 max_wait；紧急立即）
  → process_topic_messages：Topic Agent 判定 merge/new/ignore + 回溯上下文；
    确定性护栏：is_self 消息不可作 new 锚点/触发回复，仅可 merge/backfill/ignore
  → 话题静默满 aggregate_window（默认 120s）或含紧急 → flush_topic_handoffs
  → submit_closed_topics：消息入库到 thread，已订阅且未关闭的单工单确定性追加输入；
    其余消息 needs_routing → 发 routing_request 事件
  → 主 Superagent：get_thread → route_thread_message(已有工单/新建工单) → 路由完成
  → Dispatcher 按 dispatch_policy(auto/confirm/manual) 派发/等待确认
  → Worker 执行完成 → 进程确定性回写工单 ready/failed + 发 worker_completed/failed 事件
  → 主 Superagent：get_ticket → add_ticket_outbound(reply_other/notify_user/ask_user) / close / continue
  → Outbound 线程用 larkcli-plus 发送（正文加【AI回复】前缀；echo 记录原文+加前缀文本防回流）
```

### 4.4 安全护栏（已踩过坑，保持）

- **自己发的消息（`is_self=true`）是上下文不是诉求**：不能作为新话题 `new` 锚点/单独触发回复；可以 merge 进相关话题或作为 backfill 上下文；无关时 ignore 并留在 `topic_recent_messages`。
- **私聊里的闲聊/观点/附和/吐槽**（即使 trigger=dm）不建话题；只有明确求助/请求处理才 new；拿不准 → `confirm`。
- **已完成/已取消工单**：其关联话题**不进 Topic Agent 候选**；其 thread 消息不再自动路由到已关闭工单，改为 `needs_routing` 交主 Superagent 判断新建/忽略。禁止重新打开旧工单自动续跑（ADR D-005）。
- **sgr-review 审批门禁**：`create_ticket` 时 `workflow == review_workflow` 且 `dispatch_policy == "auto"` 强制降级为 `confirm`；`confirm` 工单由 Dispatcher 置 `waiting_human` 并丢 `ticket_attention` 事件，用户批准后才 `update_ticket(dispatch_policy="auto", status="open")`。
- **外发标识**：所有飞书外发在发送时加 `【AI回复】` 前缀（已带则不重复）；echo 同时登记原始与加前缀内容。

### 4.5 Dispatcher 与工单状态

工单状态：`open / working / waiting_human / ready / blocked / failed / idle / done / cancelled`；关闭态 `done/cancelled`。派发策略：`manual / auto / confirm`。

Dispatcher 循环只看工单状态与策略，不做语义判断：

- `auto` 且 `open`（或 `ready/failed` 且有 pending 输入），无活跃 worker → `spawn_worker` 或 `continue_worker`（复用最近有 conversation 的 worker，并把 pending inputs 注入 prompt）；
- `confirm` 且 `open` → 置 `waiting_human`、写 `open_question`、发 `ticket_attention` 事件，等待人工批准；
- 适配器持久化缓冲中尚未 flush 的工单输入会先暂缓派发（`_adapter_held_ticket_ids`）。

### 4.6 ACP 会话、恢复与 Hook

- 每个 ACP turn 起一个 `acp_runner` 子进程；worker 会话状态由 IDE/CLI 持久化，按 `conversation_id` 续轮。
- 启动时 `recover_orphaned_workers` 扫描 DB 中在途 worker：能判定终态则补终态与事件，不能则派 recovery watch 线程轮询；`_repair_terminal_events` 修复终态事件。
- `hook_event` 支持外部/被接管会话的 `Stop / SessionEnd / Notification` 上报；服务驱动的 worker turn 忽略 hook 防重复；`SessionEnd` 不作为完成信号；空闲通知与终态 worker 的通知类事件不改状态；closed 工单不受 worker 生命周期影响；重复 Stop 归一/前缀/高相似（120s 内）去重；spawn 瞬态错误按配置退避重试（D-016）。
- 审批/交互策略：`approval_policy=auto` 对 Worker 和 Relay 派发任务的 permission 自动放行，`ask` 时挂起 worker 为 `needs_attention`，发 `interaction_request` 事件，`resolve_interaction` 决议；ACP `elicitation/create`（worker 提问）不自动取消，始终挂起并转发 `interaction_request`（kind=elicitation），主 Superagent 优先自行查证后 `resolve_interaction(action="accept", content={...})`，确实需要用户时才 `ask_user`。

## 5. 修改代码的强制约定

### 5.0 工件先行

按第 1 节写 `doc/需求.md` / ADR / `doc/技术抉择.md` / `overview.md`，然后才动代码。

### 5.1 Agent 边界与创建约束

- **Superagent 只能创建，不能升级/绑定已有会话**：必须经 `create_superagent`（CLI/HTTP/MCP）新建 ACP 会话，设置 `agent=superagent` 并 bootstrap 系统规则；`POST /api/superagents` 传 `bind_conversation_id`/`conversation_id` 会被拒绝；不要恢复 `promote_superagent`/`promote_self.py`。
- 新增/修改 ACP agent 角色、提示词注入、事件摘要字段、模型配置 → 先写 ADR。
- 主 Superagent 契约保持「digest 只给 id + 技能详情自取」；不要往 digest 塞长摘要/详情（会重新引入提示词膨胀与漂移）。
- 进程确定性逻辑优先放 service/adapters，不要为了判断状态多加一个后台 ACP agent。
- 修改 `.codebuddy/skills/superagent-router/SKILL.md` 或 `superagent.md` 时，同步检查 `overview.md` 第 4 节与相关 ADR。

### 5.2 话题/话题安全改动

- 修改 `_TOPIC_AGENT_RULES` 必须 bump `_TOPIC_AGENT_RULES_VERSION`（让现有 Topic Agent 会话重新注入规则）；必要时清 `topic_agent.session` 状态重启新会话。
- 不得把 `is_self` 消息过滤成「直接丢弃」——它要保留为上下文/回溯；但必须在 `process_topic_messages`、`_fallback_topic_decisions`、`_coalesce_topic_new_decisions` 前强制「self 不可为 new 锚点」。
- `_topic_candidates` 必须继续排除关联工单已关闭的话题；`ingest_thread_message` 不得把消息自动路由到已关闭工单订阅。
- 改话题表结构走 `store.py` 的迁移（`store.py` 初始化内 `PRAGMA table_info` + 幂等 `ALTER TABLE`），同步更新 `test_store_migrates_legacy_workers_and_tickets_schema` 与相关话题测试。

### 5.3 工单/派发/外发改动

- 工单关闭态、确认策略、输入恢复语义是红线，改动前检查 `test_dispatcher_auto_dispatch_confirm_policy_and_followup`、`test_threads_multi_thread_ticket_and_message_routing`、`test_topic_retention_and_closed_ticket_new_input_goes_routing_request` 等。
- 新飞书 confirm 工单按 R21 / D-023 走 WorkHub 本人选择卡，禁止重复外发审批文字或回退来源会话。旧单不补卡。
- 外发必须走 `create_ticket_outbound` / `_send_outbound_action`，不要在其他地方直接调 larkcli-plus。
- 外发前缀 `【AI回复】` 在发送层统一加；若改 echo 回收逻辑，确保原始文本与加前缀文本都能匹配，防止自己的回复被适配器重新当新消息。
- 回复目标解析顺序：显式 target > 工单 `reply_target` > `origin_thread_id` 的 `channel_ref`；`notify_user` 有 owner 配置时覆盖为目标 owner chat/user；`ask_user` 会把工单置 `waiting_human`。

### 5.4 新增/修改 MCP / HTTP / CLI 能力

1. 先在 `doc/需求.md` 立条目；涉及接口契约/取舍写 ADR。
2. `service.py` 实现；HTTP 路由在 `http_api.py`；MCP 工具在 `mcp_server.py`（经 HTTP 调服务）；CLI 在 `cli.py`。
3. 对外返回统一 `{"ok": true, ...}` / `{"ok": false, "error": "..."}`；缺参/非法值显式报错，不静默放行。
4. 同步 `superagent-router` 技能中可用的工具说明与 `overview.md` 的接口清单。

看板变更遵守 R18 / D-021。dashboard_projection 只选白名单字段。get_agent_dashboard 和 CLI dashboard 仅返回汇总和 URL，禁止加入正文、启动参数或会话凭据。主调 events 与定向 agent_messages 分开计数。改动看板时同步检查 Codex 入口 integrations/codex/agent-dashboard 与 /ui/tickets 的兼容性。

### 5.5 改完之后的验证

```bash
python -m py_compile superagent/*.py tests/*.py
python -m pytest tests -q          # 全量通过
```

- 改动涉及正在运行的正式服务时，需重启服务（如 `python -c "import sys; sys.path.insert(0,'.'); from superagent.autostart import ensure_service; print(ensure_service())"` 前先确认/停止旧进程），并核对 `/api/state` 与 `service.log` 无异常；不要只热更 Python 文件就认为生效。
- 手工验证涉及真实 Feishu/ACP 时优先用已有配置；不要用 `buddycn` 指向临时目录 cwd（会多开 IDE 窗口），也不要把模拟消息发到真实外部群。

### 5.6 代码风格

- 核心服务仅标准库；`mcp` 只在 `mcp_server.py` 使用；配置只从 `Config.from_env` 读取，不要在业务代码散落 `os.environ`。
- 中文注释/docstring 说明职责；变量命名完整表意；方法单一职责，嵌套不超过 2 层优先提前 return。
- 测试基于 `tmp_path` + `fake_acp_server.py`；不要测试真实网络/真实 IDE。

## 6. 易踩的坑

- **Topic 规则改完没生效**：`_TOPIC_AGENT_RULES` 在代码常量里，Topic Agent 会话会保留旧 prompt；必须 bump `_TOPIC_AGENT_RULES_VERSION`，旧会话被污染时清 `adapter_state` 中 `topic_agent/session`。技能文件在运行时工作区 `.codebuddy`，不在本仓库内，改完需确认 workspace 路径。
- **自己消息处理不能一刀切**：过滤掉会丢上下文（用户说过自己的话是参考信息）；完全放行会把「我和别人聊天」误判成需求并自动回复。正确做法：保留、清 trigger、self 不可 new、可 merge/backfill。
- **已关闭工单话题回流**：旧误建 topic 若不删/不排除，会持续吸走同一 DM 的新消息并触发 auto 工单续跑。清理污染时同时删 topic、thread 订阅与 thread_messages；仅删一条消息不够。
- **外部回复回显**：发送时加 `【AI回复】` 前缀，但 `record_outbound_echo` 要同时登记原文与加前缀文本；否则 larkbridge 再次读到自己的消息会生成新话题（死循环）。
- **`topic_messages` 没有 `is_self` 列**：self 标记只在原始批次里有；持久化后会丢失，所以「self 不可作 new 锚点」必须在 service 层用原始 mid 集合强制，不能只靠 Prompt。
- **`runner_jobs` 表与 `tickets.runner_pushes` 是旧 Runner 遗留 schema**：三 agent 架构后无代码路径使用；新功能不要接回 runner_jobs。
- **`topic_router` 旧 adapter_state 行**：已废弃；清理 state 时勿误删 `topic_agent` 会话与 `feishu` 游标。
- **Feishu cursor 重叠 2s**：`feishu_adapter_overlap_sec` 会重复拉到旧消息，靠 `topic_seen` / `thread_messages` 唯一键幂等去重；改去重逻辑别破坏幂等。
- **测试里 superagent 规则文件缺失**：测试 cwd 是 tmp_path，会回退 `SUPERAGENT_SESSION_RULES`；测 `.codebuddy/agents/superagent.md` 要自己写临时文件。
- **elicitation 响应格式**：worker 的 `elicitation/create` 期望 `{"action":"accept","content":{...}}`（或 decline/cancel）；主 Superagent 用 `resolve_interaction(action="accept", content={...})` 回填，`content` 需按 `get_worker` 里 `pending_interactions[].requested_schema` 字段组织。若只 `allow` 不填 `content` 会提交空对象，worker 可能继续追问。
- **等待回答时保留 waiter**：elicitation/permission 挂起后工单为 `waiting_human`；用户在该工单话题回复不会自动 resume（`_ticket_waits_for_human_input` 拦住），只会发 `ticket_input` 事件让主 Superagent 把回复转成 `resolve_interaction`；不要直接 `resolve_interaction` 之外强行改状态。
- **`SUPERAGENT_OWNER_FEISHU_*` 未配置**：`notify_user`/`ask_user` 会回退到来源话题的 `reply_target`；若希望只通知 owner 不打扰来源群，必须显式配置 owner，否则审批提示可能发到同事 DM。
- **Superagent 不能升级已有会话**：普通会话没有 `agent=superagent` 配置且缺少 bootstrap 系统规则；绑定已有会话已移除，尝试通过 `bind_conversation_id` 会报错。需要新 Superagent 时调用 `create_superagent` 创建新会话。
- **真实 ACP 慢/依赖 IDE**：`test_superagent.py` 的 ACP 调用全走 fake server；不要把测试改成连真实 `buddycn`。

## 7. 配置体系

配置唯一入口 `superagent/config.py::Config.from_env(**overrides)`，优先级：显式 override > 环境变量 > 默认值。`SUPERAGENT_DATA_DIR` / `SUPERAGENT_CWD` 决定状态与工作区。

| 组 | 环境变量（主要） | 默认 | 说明 |
|---|---|---|---|
| 服务 | `SUPERAGENT_HOST` / `SUPERAGENT_PORT` | `127.0.0.1` / `8765` | HTTP API 监听 |
| 工作区/数据 | `SUPERAGENT_CWD` / `SUPERAGENT_DATA_DIR` | 当前目录 / `<cwd>/superagent_data` | 规则加载 cwd 与 SQLite 数据目录 |
| Codex 核实 | SUPERAGENT_CODEX_RECHECK_SEC / SUPERAGENT_CODEX_HISTORY_PAGES | 60 / 16 | 重查间隔秒数与最多页数，每页 8 轮 |
| Codex | `SUPERAGENT_CODEX_TRANSPORT` | app-server | 自动回传，queue 用于旧版手动确认 |
| 本会话标识 | `SUPERAGENT_AGENT_ID` / `SUPERAGENT_MESSAGE_ID` | 空 | 由宿主绑定，非服务启动配置 |
| Relay 独立执行 | SUPERAGENT_RELAY_DETACHED | 1 | 普通 peer 独立进程跨协调服务重启，0 使用进程内执行。已在执行的独立回合仍受保护 |
| 定向唤醒 | `SUPERAGENT_RUNTIME_FILE` / `SUPERAGENT_CODEX_BIN` | 数据目录 agent_runtimes.json / codex | 可信启动配置与 Codex 程序 |
| 定向委托 | `SUPERAGENT_QUEUE_TIMEOUT_SEC` / `SUPERAGENT_DELEGATION_DEPTH` | 20 / 8 | 入队超时（秒）和最大层数 |
| 托管选择 | SUPERAGENT_ROUTER_AGENT / SUPERAGENT_WORKER_AGENT | 空 | 分别为新主路由和新 Worker 指定已配置 ACP 目标，缺省用 ACP 入口。保留历史绑定 |
| MCP 工具 | SUPERAGENT_MCP_MODE | relay | router 开放工单管理，legacy 兼容旧工具 |
| 团队 | SUPERAGENT_TEAM_FILE | 数据目录 agent_team.json | 缺省无文件时关闭，interval_seconds 控制观察合并间隔 |
| 定向目标 | SUPERAGENT_RELAY_DEFAULT_TARGET | new:codebuddy | 省略 target_id 时使用，仍需配置并通过目录校验 |
| ACP | `SUPERAGENT_ACP_CLI` | `codebuddy` | `buddycn`(IDE) / `codebuddy`(独立 CLI) / JSON 命令数组 |
| Codex | `SUPERAGENT_CODEX_CLI` / `CODEX_THREAD_ID` | Windows 桌面版或 PATH / 调用线程 | 本地 codex-run、codex-status、codex-retry。显式 --codex 优先，父线程只做通知地址，见 D-018 |
| 唤醒 | `SUPERAGENT_AUTO_WAKE` / `SUPERAGENT_WAKE_DEBOUNCE_SEC` / `SUPERAGENT_MAX_DELIVERY_ATTEMPTS` | `1` / `1.0` / `5` | 事件合并与重试 |
| 停滞看门狗 | `SUPERAGENT_STALL_WATCHDOG_SEC` / `SUPERAGENT_STALL_ALERT_INTERVAL_SEC` | `600` / `1800` | 活跃工单/worker 超时无新事件写 `stall_alert` 并唤醒主 Superagent；0=关闭 |
| 审批 | `SUPERAGENT_APPROVAL_POLICY` / `SUPERAGENT_APPROVAL_TIMEOUT_SEC` / `SUPERAGENT_TURN_TIMEOUT_SEC` | `auto` / `0` / `0` | `0` 表示不限时 |
| 恢复 | `SUPERAGENT_RECOVERY` 等 | `1` | 启动恢复/轮询 |
| 派发 | `SUPERAGENT_DISPATCHER` / `_POLL_INTERVAL_SEC` / `_MAX_CONCURRENCY` / `SUPERAGENT_WORKER_SPAWN_RETRIES` / `_WORKER_SPAWN_RETRY_BACKOFF_SEC` | `1` / `2.0` / `0` / `1` / `1.5` | 工单派发循环与 spawn 瞬态失败退避重试 |
| 路由/openspec | `SUPERAGENT_ROUTER_SKILL` / `SUPERAGENT_AGENT` / `SUPERAGENT_REVIEW_WORKFLOW` / `SUPERAGENT_OPENSPEC_CHANGES_DIR` | `superagent-router` / `superagent` / `sgr-review` / 空 | 技能名、agent md 名、评审工作流、变更目录 |
| Topic | `SUPERAGENT_TOPIC_AGENT` / `_MAX_BATCH` / `SUPERAGENT_ADAPTER_AGGREGATE_WINDOW_SEC` / `SUPERAGENT_TOPIC_CANDIDATE_*` / `SUPERAGENT_TOPIC_MAX_PENDING` / `SUPERAGENT_TOPIC_CLEANUP_INTERVAL_SEC` / `SUPERAGENT_TOPIC_RESOLVED_RETENTION_SEC` / `SUPERAGENT_TOPIC_BACKFILL_*` | 开启 / 30 / 120s / … / 500 / 3600 / 86400 / 开启 | 话题归属、静默交接、清理与回溯 |
| 外发 | `SUPERAGENT_OUTBOUND` / `_POLL_INTERVAL_SEC` / `SUPERAGENT_FEISHU_SEND_CLI` / `SUPERAGENT_OWNER_FEISHU_OPEN_ID` / `_OWNER_FEISHU_CHAT_ID` / `_MAX_ATTEMPTS` / `_ECHO_TTL_SEC` | `1` / 2.0 / `larkcli-plus` / 空 / 空 / 5 / 600 | 工单 outbound 发送与目标解析 |
| 跨设备确认 | SUPERAGENT_FEISHU_MOBILE | 数据目录 dispatch_mobile 文件指定当前群 | 跳转到飞书内 WorkHub 原卡，已绑定群机器人始终使用移动卡 |
| 群通知机器人 | 数据目录 dispatch_bot.json | 未绑定 | 仅限校验过的专用群，绑定命令 python -m superagent.dispatch_bot |
| 群卡本机确认 | SUPERAGENT_FEISHU_CONFIRM_PORT | 8766 | 只监听 127.0.0.1，0 关闭。链接预览不能执行工单 |
| 派发通知群 | `SUPERAGENT_FEISHU_DISPATCH_CHAT_ID` | 数据目录 dispatch_chat_id 文件，缺省关闭 | 仅本人私有群，禁止回退来源群，确认仅限 R28 本人操作 |
| 工单确认卡 | `SUPERAGENT_WORKHUB_CARDS` | `1` | 新飞书 confirm 工单由 WorkHub 私聊确认 |
| 飞书适配器 | `SUPERAGENT_FEISHU_ADAPTER` / `_POLL_INTERVAL_SEC` / `SUPERAGENT_FEISHU_CLI` / `SUPERAGENT_FEISHU_INITIAL_LOOKBACK_SEC` / `_OVERLAP_SEC` / `_TOPIC_BATCH_SIZE` / `_TOPIC_BATCH_MAX_WAIT_SEC` / `_IGNORE_SELF` / `_IGNORE_NAMES` / `SUPERAGENT_ADAPTER_URGENT_*` | `1` / 60 / `larkbridge` / 600 / 2 / 20 / 120 / `1` / `workhub` / P0 等 | 取数、过滤、批次、紧急规则 |
| Meegle 适配器 | `SUPERAGENT_MEEGLE_ADAPTER` / `_POLL_INTERVAL_SEC` / `SUPERAGENT_MEEGLE_CLI` / `_ACTION` / `_TODO_SCOPE` / `_MAX_PAGES` / `_NOTIFY_EXISTING` | `1` / 300 / `meegle` / `todo` / `all` / 10 / `0` | 待办变更 → 话题/工单事件 |
| 启动 | `SUPERAGENT_AUTO_START` / `SUPERAGENT_URL` | `1` / `http://127.0.0.1:8765` | MCP/CLI 自动拉起服务 |

> 新增配置项同步 `config.py` 的 `Config` 字段、`from_env`、本表与相关测试；时间/重试逻辑不要写死在业务代码里。
