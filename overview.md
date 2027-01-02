# Superagent 项目结构与设计文档

> 本文件是 Superagent 的**设计文档**（比 `AGENTS.md` 深一层）。操作约束看 `AGENTS.md`，
> 决策脉络看 `doc/技术抉择.md` 索引 → `notes/implemented/decision/` 的 ADR。

## 一、项目概述

常驻服务内的 Agent Relay 负责跨运行时派发与回传，SuperAgent 主调角色负责工单与审批。服务通过 ACP 协议管理后台 worker 会话，并把 worker 完成/失败、工单待确认/新输入、外部话题待路由等事件汇总后主动注入主 Superagent 会话。

核心闭环：

1. 用户与主 Superagent 对话，提出需求或让主 Superagent 处理外部事件；
2. 主 Superagent 通过 MCP 工具建工单/派发 worker；Dispatcher 按工单状态确定性派发；
3. 飞书/Meegle 适配器把外部消息/单据变成话题/事件，经 Topic Agent 分类后交主 Superagent 路由成工单；
4. Worker 完成后进程确定性回写工单并发事件，主 Superagent 通过工单外发（飞书）回复或继续/关闭；
5. 服务不保存对话全文，只存关系、状态、结果标量、事件与游标；完整结果按需读 transcript 或 worker 结果字段。

技术栈：Python 3.10+；核心服务仅标准库；MCP 工具依赖 `mcp>=1.0.0`；测试用 `pytest`；存储为 SQLite；外部交互通过 `larkbridge`（飞书取数）、`larkcli-plus`（飞书外发）、`meegle`（飞书项目待办）CLI 与 ACP CLI（默认 `buddycn`）完成。

## 二、目录结构

```
superagent/
  __init__.py / __main__.py
  config.py      Config dataclass + from_env（唯一配置入口）
  store.py       SQLite schema/迁移/DAO：superagents、workers、tickets、
                 ticket_history、ticket_inputs、threads、thread_subscriptions、
                 thread_messages、adapter_state、events、topics、topic_messages、
                 topic_seen、topic_recent_messages（+ 遗留 runner_jobs）
  agent_scheduler.py  定向收件箱、投递驱动与角色检查
  codex_runner.py   本机 CLI 执行和原线程回投
  codex_app_server.py   App Server 的独立回合、原窗口队列与恢复核对
  console.html   业务、会话拓扑、调度记录与跨层查看
  agent_team.py  独立的团队目标、观察和提案业务
  peer_mcp.py    限定本轮地址的委托工具
  service.py     SuperagentService：协调核心（约 3900 行）
  acp_runner.py  ACP server 子进程启动、run_turn、permission 交互、超时取消
  acp_client.py  ACP JSON-RPC 客户端
  adapters.py    FeishuWorkHubAdapter、MeegleAdapter、outbound 发送、echo/chat_map、
                 AI 回复前缀、适配器线程启动
  transcript.py  读取 ~/.codebuddy/projects 会话记录（recovery/结果兜底）
  hook.py        外部 hook stdin → HTTP /api/hooks/event
  autostart.py   健康检查 + detached 启动协调服务
  bridge.py      会话桥接辅助
  http_api.py    ThreadingHTTPServer + 路由分发（health/state/superagents/
                 tickets/threads/workers/sessions/openspec/hooks/adapters/events）
  mcp_server.py  FastMCP stdio 工具表（全部经 HTTP API 调服务）
  cli.py         命令行（serve/state/create-super/spawn/continue/stop/
                 unbind-*/adopt/workers/worker/events/ack/resolve/recent/session/mcp/hook）
  dashboard.py   内置只读 HTML Dashboard（工单/待办/话题）
tests/
  fake_acp_server.py  假 ACP server（按 prompt 返回 canned 响应）
  test_superagent.py  原有服务行为测试
  test_agent_scheduler.py  跨运行时派发、恢复、回传和审批边界测试
  test_codex_runner.py   Codex 两种写入权路径、回合关联及失败隔离
doc/
  需求.md / 技术抉择.md
notes/
  implemented/decision/*.md（ADR）
  implemented/feature/
AGENTS.md / overview.md / README.md
```

工作区侧（`SUPERAGENT_CWD` 下，不属于本 git 仓库）：

- `.codebuddy/agents/superagent.md`：主 Superagent 会话规则（`load_superagent_rules` 读取，缺失回退 `SUPERAGENT_SESSION_RULES`）
- `.codebuddy/skills/superagent-router/SKILL.md`：事件处理/话题路由/工单操作技能

## 三、架构设计

### 3.1 三个 ACP agent + 进程确定性组件

```
                    ┌──────────────────────────────┐
                    │   主 Superagent ACP 会话      │
                    │  按 superagent-router 技能：   │
                    │  routing_request → 路由建单/追加│
                    │  工单/worker 事件 → 外发/关闭/继续│
                    └───────────────┬──────────────┘
                                    │ MCP（HTTP API）
                                    ▼
  ┌──────────────── SuperagentService（常驻 daemon）────────────────┐
  │  Coordinator 线程：事件入队 → debounce → digest(id-only) → 唤醒  │
  │  Dispatcher 线程：工单状态/策略 → spawn/continue worker          │
  │  Feishu/Meegle 适配器线程：取数 → 过滤 → 批次缓冲 → 话题 → 事件   │
  │  Outbound 线程：工单 pending 外发 → larkcli-plus 发送 → echo 登记  │
  │  Recovery 线程：启动扫描孤儿 worker / 轮询 transcript 终态       │
  └───────┬──────────────────────────────┬─────────────────────────┘
          │ ACP                          │ SQLite（store.py）
          ▼                              ▼
  ┌────────────────┐             ┌──────────────────────────────┐
  │ Topic Agent    │             │ superagents / workers /       │
  │ （话题归属判定）│             │ tickets / threads / topics /  │
  │ Worker（任务）  │             │ events / adapter_state        │
  └────────────────┘             └──────────────────────────────┘
```

三种 ACP agent 之外的组件全是确定性进程逻辑，不使用 LLM。**独立 Topic Router agent 与 Runner agent 已于 2026-12-18 收敛移除**（ADR D-001）。

### 3.2 数据模型（SQLite）

| 表 | 承载 |
|---|---|
| `superagents` | 主 Superagent：`super_id / name / conversation_id / cwd / acp_cli / auto_wake / prompt_injected_at / last_wake_at` |
| `workers` | 受管 worker：`worker_id / super_id / ticket_id / conversation_id / status / result / error / backend / cwd / model` |
| `tickets` | 工单：状态 `open/working/waiting_human/ready/blocked/failed/idle/done/cancelled`；`kind/summary/workflow/instructions/dispatch_policy(auto|confirm|manual)/external_refs/deliverables/origin_thread_id/reply_target/outbound/deliverables/active_worker_id` |
| `ticket_history` | 工单审计历史（created/dispatched/status/thread_input/worker_started/worker_finished/outbound_queued/outbound_sent/note…） |
| `ticket_inputs` | 工单补充输入队列（pending/delivered；`continue_worker`/Dispatcher 自动消费并拼进 prompt） |
| `threads` / `thread_subscriptions` / `thread_messages` | 外部话题（飞书/Meegle）及与工单的 active/context 订阅关系、消息级路由结果（needs_routing/routed） |
| `topics` / `topic_messages` / `topic_seen` / `topic_recent_messages` | Topic Agent 话题实体、消息归属、去重 seen、回溯上下文 recent（unassigned/assigned） |
| `relay_runs` | 普通会话单回合执行号和提交标记，跨协调服务重启保留 |
| `codex_deliveries` | Codex 提交路径与回合 ID，重启后只读恢复依据 |
| `agent_interactions` | 子任务交互、审核会话、通知、卡片及决议状态 |
| `team_watches`、`team_proposals` | 成员观察游标、待消费决策、团队提案与复盘 |
| `agent_wakes` | 自唤醒计划、所有者、请求键、下一触发时间及上一次消息 |
| `agent_endpoints` / `agent_messages` | 普通会话地址、请求键、任务与回执状态、父任务关系、退避和恢复 |
| `events` | 发往主 Superagent 的事件收件箱：`seq/type/worker_id/summary/payload/delivered_at/attempts/last_attempt_at` |
| `adapter_state` | 适配器/话题/外发/echo/chat_map 等键值状态（`adapter,state_key,value JSON`） |
| `runner_jobs` | 旧 Runner 遗留表（无活跃代码路径） |

### 3.3 配置与启动

- 配置由 `Config.from_env(**overrides)` 统一生成；环境变量前缀 `SUPERAGENT_`。
- `python -m superagent serve` 启动 daemon：`SuperagentService.start()` 启动 Coordinator、Dispatcher、adapter threads（Feishu、Meegle、outbound），再启动 HTTP server。
- `autostart.ensure_service()`：MCP/CLI 在服务不可达时按 `SUPERAGENT_DATA_DIR` / `SUPERAGENT_CWD` detached 拉起 `python -m superagent serve`，并校验运行中 data_dir 一致；健康检查 `/health`。
- `mcp_server.py` 每个工具经 `_request` 调 HTTP API；不直接操作 Store。

## 四、核心设计模式与机制

### 4.1 三 agent 职责边界

| 角色 | 负责 | 不负责 |
|---|---|---|
| 主 Superagent | 事件处理（routing_request 路由、工单事件外发/关闭/继续/批准确认）；使用 MCP 工具 | 不做耗时编码；不直接查 DB；不用它轮询状态（事件驱动） |
| Topic Agent | 只判定飞书消息归属：`merge` 已有话题 / `new` 新话题 / `ignore`；按会话上下文合并与 backfill | 不建工单、不发外发、不决定回复 |
| Worker | 执行工单任务（查证/编码/评审/调研），产出一段结果文本 | 不路由工单、不自动外发消息 |

### 4.2 事件摘要与唤醒

- 事件写入 `events`，Coordinator 每 `poll_interval_sec` 扫描 `pending_events`。
- 过滤 retry 退避（`wake_debounce_sec * 2^attempts`）与整体 debounce 后 `claim_events`，`_build_digest` 生成摘要：
  ```
  [Superagent event digest]
  - event#12 type=routing_request thread=th-xxx
  - event#13 type=worker_completed worker=w-xxx ticket=t-xxx
  ```
  最多带 `ticket/ticket_id`、`worker/worker_id`、`thread/thread_id` 与 `[紧急]` 标记；**不带 summary/details**。
- 创建 Superagent 时通过 bootstrap prompt 注入工作区 `superagent.md` 规则并设置 `agent=superagent`、写入 `prompt_injected_at`；正常唤醒只发 digest（`prompt_injected_at` 为空的旧/异常记录首次唤醒会补注规则）。Superagent 只能创建，不支持升级/绑定已有会话（`POST /api/superagents` 拒绝 `bind_conversation_id`/`conversation_id`）。
- 唤醒失败 `release_events(seqs)` 释放回队列按 attempts 重试；成功 `last_wake_at` 更新。
- 停滞看门狗：Coordinator 按 ≤30s 节流巡检 `auto_wake` super；存在活跃工单（`working/ready` 且 `waiting_on != human`，或非关闭/非 `waiting_human` 工单关联 worker 为 `running/queued/starting`），且自 `max(最后非 stall_alert 事件时间, 工单/worker updated_at)` 起超过 `stall_watchdog_sec`（默认 600，0=关）无新活动时，写一条 `stall_alert` 事件（payload：`ticket_id/worker_id/worker_status/last_activity_at/inactive_sec/hint`）走同一 digest 唤醒；同一停滞 episode 在 `stall_alert_interval_sec`（默认 1800）内不重复，新事件/关闭工单/转 `waiting_human` 重置；`_turns` 中运行中的 worker 不算停滞。
- 事件语义类型：`routing_request`（待路由消息/话题）、`ticket_input`、`ticket_attention`（confirm 待批准/等待确认期间新消息）、`worker_completed/worker_failed/worker_stopped`、`worker_needs_attention`、`interaction_request`、`outbound_dead`、`ticket_completed/ticket_failed`（历史 Runner 遗留事件类型，当前主路径为 worker_* 事件 + 进程写工单）。

### 4.3 Topic 话题管理

飞书适配器默认每 60 秒执行一轮 `poll_once`：

1. `larkbridge events --since --limit --json` 分页取事件（游标 `adapter_state feishu/cursor:events`，重叠 `feishu_adapter_overlap_sec` 2s 防漏）。
2. `_normalize_item` 过滤：删除/系统消息、忽略名字（默认 workhub/系统消息/机器人/bot/robot）、outbound echo；`is_self=true` 保留但 **trigger 清空**（仅当 `ignore_self=false` 才给 dm/self_at）；非 self 按 `dm → at_me → urgent` 赋 trigger；`urgent` 含关键字/发送人/群名配置。
3. 消息进入 `topic_batch` 缓冲（默认 batch_size=20 或 max_wait=120s，或含紧急立即触发）→ `process_topic_messages`。
4. `process_topic_messages`：
   - 去重：`topic_seen`（已处理消息跳过）；
   - 显式锚点：`thread_id` / `reply_to_id` 命中已有话题直接 merge；
   - 其余按 `topic_agent_max_batch` 分批交 `_decide_topic_assignments`：Topic Agent（ACP 会话，`adapter_state topic_agent/session`）或 fallback 规则产生 `merge/new/ignore`；
   - Topic Agent 加载旧会话时若明确返回 Conversation not found，在同一批次重建一次并重新注入规则，其他异常走原有 fallback。
   - **self 护栏**：`is_self` 消息的 `new` 决策强制降级 `ignore`；其他消息若 merge 到 `pending:<self_id>`，把该消息升为 new 锚点；`_fallback_topic_decisions` 中 self 可 merge 到已有话题但绝不 new；
   - `new` 合并同批 `pending:` merge 成员与 `backfill_message_ids`（只能从同会话 `topic_recent_messages` unassigned 里选），创建 topic + topic_messages；`merge` 追加到已有话题；其余 `ignore` 标 seen 保留在 recent unassigned 供后续 backfill；
   - 记录 `_record_recent_messages`（topic_backfill 开启时所有批次消息 unassigned；被 new/merge 的 claim 为 assigned）。
5. `flush_topic_handoffs`：对每个 topic 取 undispatched 消息；含紧急或静默 ≥ `adapter_aggregate_window_sec`（默认 120s）时打包 `_topic_bundle_from_topic`（topic/messages/channel_ref/reply_target/chat 信息）→ `submit_closed_topics`；消息标 dispatched、topic 标 handed。
6. `submit_closed_topics`（确定性 ingest + 路由）：
   - 每条消息调用 `handle_source_message(..., emit_events=False, defer_dispatch=True)` 入库 thread；
   - 若 thread 订阅的 **未关闭** 单工单 → 路由为该工单 input（defer 窗口）；
   - 其余 `disposition=needs_routing`；对 routed 工单 `_resume_or_reopen_ticket_for_input`（但 active 订阅已排除关闭工单）并 `_wake_dispatcher`；
   - `_link_topic_bundle` 记录 topic 的 `thread_ref_id/ticket_id` 并给缺 reply_target 的工单补来源目标；
   - `_pending_routing_payloads` 汇总本批/线程残留 needs_routing（已出现在 routing_request 事件里的 external_msg_id 去重）→ `_emit_routing_requests` 发 `routing_request` 事件（单话题多消息合并为一个事件，payload 含 thread_id/messages/details）。
7. `cleanup_topics`：清理已关闭工单对应 topic（`topic_resolved_retention_sec` 默认 24h 且无 pending outbound 才删）、待处理 topic 超 `topic_max_pending` 删最早，剪枝 seen/recent。
8. `_topic_candidates`：全局候选话题（可跨会话/来源），跳过超过 `topic_candidate_max_age_sec` 的、以及**关联工单已全部关闭**（`_topic_ticket_closed`）的话题。

### 4.4 Thread、订阅与消息路由

- `register_thread(source, external_id, ...)` 幂等登记外部话题（飞书 topic id 或 Meegle workitem id）。
- `subscribe_thread(thread_id, ticket_id, mode=active|context)`：active 参与消息自动驱动，context 仅上下文。
- `ingest_thread_message`：幂等查 `thread_messages`；显式 `ticket_id` 或文本中 `t-xxxxxxxxx` 指向 → 订阅并投递；否则统计 active 订阅中**未关闭**工单：
  - 恰好 1 张 → `_apply_thread_input` 投递该工单（`ticket_inputs` + 状态恢复/延后策略）；
  - 0 或 ≥2 张 → 记录 `thread_messages(disposition=needs_routing)`，返回 `needs_routing` + 候选工单 brief。
- `route_thread_message(thread_id, external_msg_id, ticket_id= | new_ticket={...})`：主 Superagent 研判后路由；new_ticket 走 `create_ticket(thread_id=...)` 并订阅；旧消息 disposition 更新为 routed；`_apply_thread_input` 幂等防重复。
- `_resume_or_reopen_ticket_for_input`：closed → reopen open（但已关闭工单的自动订阅路由已被过滤，见安全护栏）；waiting_human + confirm 保持等待；工单 `waiting_on=user` 或 worker 有 pending interaction 时保持等待（`_ticket_waits_for_human_input`）；waiting_human/idle → open 清问题。等待中工单收到路由输入时 `submit_closed_topics` 发 `ticket_input` 事件唤醒主 Superagent。

### 4.5 工单与 Dispatcher

- `create_ticket`：校验 title/dispatch_policy；`workflow == review_workflow`（默认 `sgr-review`）且 `auto` **强制降级 `confirm`**；`kind=="question"` 且 `workflow==review_workflow` 清 workflow；从 origin thread 的 `channel_ref.reply_target` 继承 `reply_target`；建单后 wake Dispatcher。
- `update_ticket` / `close_ticket` / `add_ticket_input` / `continue_ticket` / `find_tickets_by_external_ref`（按 external_refs type+id 查重）。
- `Dispatcher._dispatcher_once`（线程每 2s，可强制）：
  - 跳过 adapter pending 缓冲中尚未 flush 的工单；
  - 处理 `dispatch_policy in (auto, confirm)` 且非 `working/blocked/waiting_human` 且无活跃 worker 的工单；
  - 需要派发：`status == open`，或 `ready/failed` 且存在 pending ticket_inputs；
  - `confirm`：置 `waiting_human` + `waiting_on=human` + `open_question` → 发 `ticket_attention` 事件（幂等：等待确认期间新消息聚合不再重复 attention）；
  - `auto`：构造 `[Ticket Dispatch]` prompt（工单/类型/任务/工作流/要求/外部引用），复用最近有 conversation 的 worker `continue_worker`，否则 `spawn_worker`；更新 `dispatch_attempts/last_dispatched_at/history`。
- Worker 完成：`_finalize_worker`→`_on_worker_finalized` → `_ticket_on_worker_finalized`：completed → 工单 `ready/waiting_on=human` 并追加 worker_result deliverable；failed → `failed` + open_question；stopped → `idle`；然后 `_emit_worker_event` 发 `worker_completed/worker_failed/worker_stopped`。已 `done/cancelled` 工单不因 worker 开始/完成/attention 生命周期改状态（保留 closed，终态事件照发）；`update_ticket` 置关闭态且未显式给 `waiting_on/open_question` 时清空两者。新 spawn worker 遇到 `CodeBuddy IDE did not answer conversation/create` / `Sandbox startup failed` 瞬态错误按 `worker_spawn_retries`（默认 1）与 `worker_spawn_retry_backoff_sec`（默认 1.5s）退避重试，确定性错误不重试。
- `list_pending_actions` 只列有 `pending_interactions` 或仍活跃（无 `completed_at`）的 `needs_attention` worker，过滤已完成但被历史误标的陈旧 attention。
- 工单事件流：`_emit_ticket_notification_event` 聚合同工单消息为 `ticket_input` 或 `ticket_attention`；`_emit_ticket_event` 统一写入 events。

### 4.6 外发（Outbound）与回声

- 新飞书 confirm 工单（R21 / D-023）创建时登记 `workhub_card_id`，旧单为空。首次请求确认时将 `dispatch_confirm` 写入工单 outbound，目标固定为 WorkHub 本人席位。此时主会话只核对状态，不再用 ask_user/notify_user 重复提问。普通咨询、Meegle 和 worker 交互沿用原路径。
- `workhub.py` 通过本机 Agent Dispatch 注册独立席位，席位 ID 持久化在 adapter_state。发卡前检查 per_owner_receiver、seat_channel、ask_card，消费飞书 ask_answer，按工单号和动作 ID 校验，确认状态与选择同事务保存。回写 ask_result 后 ack。发送结果不明时记录异常等待核实，不把确认内容转发到源会话。
- `create_ticket_outbound(ticket_id, kind, text/markdown, target)`：`kind in reply_other/notify_user/ask_user`；解析目标：`reply_target` → origin thread `channel_ref` → `notify_user` 用 owner 配置（`feishu_owner_chat_id/open_id`）覆盖；`ask_user` 把工单置 `waiting_human/waiting_on=user`；动作写入 ticket.outbound，`outbound_pending=1`。
- `adapters.process_outbound_once`（线程每 2s）：claim due action（lease/retry/backoff）；`_send_outbound_action`：
  - `larkcli-plus im +messages-send --chat-id/--user-id` 或 `im +messages-reply --message-id`（支持 `--reply-in-thread`），附 `--idempotency-key`；
  - 正文统一经 `_outbound_content` 加 `【AI回复】` 前缀（已有 `【AI回复】`/`[AI回复]` 不重复）；
  - chat_open_id 解析：env `SUPERAGENT_FEISHU_CHAT_MAP` → `larkbridge chats` 缓存 `outbound/chat_map` → `larkcli-plus im +chat-list` + 最近消息预览匹配；
  - 成功 -> `outbound_sent`、记录 echo（原文与加前缀文本都登记，TTL `outbound_echo_ttl_sec`）；失败重试到 `outbound_max_attempts` -> `dead` + `outbound_dead` 事件。
- 适配器读取时 `is_outbound_echo` 过滤自身近期外发，避免回路。

### 4.7 ACP、恢复与 Hook

- `acp_runner.run_turn`：每轮起 ACP server（`buddycn`/`codebuddy` 或 JSON 命令），按 `session/load` 续会话；处理 permission：`approval_policy=auto` 自动 allow，`ask` 挂起 `_handle_interaction` 写 `interaction_request` 事件并等 `resolve_interaction`，超时按配置；处理 `elicitation/create`（worker 提问）：不自动取消，挂起 worker（`needs_attention`）、工单 `waiting_human`、写 `interaction_request`（kind=elicitation，含 message/requested_schema/ticket_id），等 `resolve_interaction(action="accept|decline|cancel", content=...)` 回填 ACP `{"action":"accept","content":{...}}`；主 Superagent 优先自行查证/决策回答，只有确实需要用户时才 `ask_user`。支持 `turn_timeout_sec`（0=不限）。
- `acp_runner` 也用于 Topic Agent 与主 Superagent 唤醒；所有 turn 可通过 `AcpTurn.cancel()` 取消（service.stop）。
- `recover_orphaned_workers`：启动扫描 queued/starting/running/needs_attention worker；通过 `session_detail`、transcript 状态、`acp-terminal-state`、pending tool call staleness 判定 completed/failed/running/watch；补终态或起 recovery watch 线程；`_repair_terminal_events` 补缺失终态事件（幂等 since 检查）。
- `hook_event`：`adopt_session` 接管的外部会话通过 Stop/SessionEnd/Notification hook 上报；服务驱动的活跃 turn 忽略 hook；`SessionEnd` 用于去重/忽略不当完成。空闲通知（`waiting for your input`/`等待你的输入` 或 `notification_type=idle`）直接 `ignored: True` 不改状态；终态 worker 的通知/审批类 hook 只记 `worker_event` 信息事件不迁移状态或置工单等待；仅存在挂起 interaction waiter 或活跃（非终态）worker 的非空闲通知才置 `needs_attention`。completed worker 上重复 Stop/SubagentStop 结果为空、空白归一相等、或前缀/高相似且距 `completed_at` < 120s 时 `deduped: True`（不发事件、不改 `completed_at`）；明显不同的新回合仍发 `worker_completed`。`hook.py` 透传 `notification_type`/`notificationType`。

### 4.8 接口面

- 协作看板使用 `GET /api/dashboard`。MCP `get_agent_dashboard` 与 CLI `dashboard` 均获取 `summary=1` 汇总，附业务与调度层 URL。

- 定向委托使用 `POST /api/agents/{register,list,discover,send,inbox,finish,schedule,wakes,cancel,request,interactions,resolve,progress}`，普通 MCP 对应 `list_agents/send_agent_task/agent_wake/report_progress/agent_interaction`，CLI 使用 `agent` 子命令。

- HTTP（`http_api.py`）：`GET /health`、`/api/state`、`/api/pending_actions`、`/api/topics`；`/api/superagents`（仅创建新会话）+ auto-wake/unbind；`/api/threads` + messages/route/subscribe/unsubscribe；`/api/tickets` + update/close/inputs/continue/outbound；`/api/workers` + continue/stop/unbind/interactions；`/api/sessions/recent|detail|adopt`；`/api/openspec/changes` + search；`/api/hooks/event`；`/api/adapters` + feishu/meegle poll；`/api/events` + ack；Dashboard。
- MCP（`mcp_server.py`）：`list_workers/get_worker/spawn_worker/continue_worker/stop_worker`；`create_ticket/list_tickets/get_ticket/update_ticket/add_ticket_input/continue_ticket/close_ticket/find_tickets_by_external_ref`；`register_thread/list_threads/get_thread/subscribe_thread/ingest_thread_message/route_thread_message`；`list_openspec_changes/search_openspec_changes`；`add_ticket_outbound`；`list_recent_sessions/get_session_detail/adopt_session/unbind_worker/unbind_superagent/resolve_interaction`；`create_superagent/list_events/ack_events/noop/list_pending_actions`。
- CLI（`cli.py`）：`serve`、`state`、`create-super`、`spawn/continue/stop`、`unbind-worker/unbind-super`、`adopt`、`workers/worker/events/ack/resolve/recent/session`、`mcp`、`hook`。

### 4.9 Codex CLI 回投（D-018）

`codex-run` → 本地 Codex 协调器 → Store 登记运行及原线程 → `codex exec --json` → 捕获子线程与终态 → 持久化 → `codex queue --thread … --resume`。同一父线程可发多路，每轮独立认领回投。`codex-status` 查询执行状态、投递状态与结果路径，`codex-retry` 仅补投明确未送达的记录。三个命令走本地 CLI，保持 ACP 的 HTTP、MCP 及 bootstrap 协议不变。

## 五、端到端链路

### 5.1 飞书话题 → 咨询自动问答 → 外发

```
larkbridge 新消息（DM/群）
  → FeishuWorkHubAdapter._normalize_item（过滤/trigger/batch）
  → process_topic_messages（Topic Agent merge/new/ignore；self 护栏）
  → 静默 120 秒/紧急 → flush_topic_handoffs → submit_closed_topics
  → thread + needs_routing → routing_request 事件
  → Coordinator 唤醒主 Superagent（digest event# id, thread id）
  → 主 Superagent get_thread → route_thread_message(new_ticket={kind:question, workflow:"", dispatch_policy:"auto"})
  → Dispatcher 派 worker → Worker 回答
  → worker_completed 事件 → 主 Superagent get_ticket/worker
  → add_ticket_outbound(reply_other) → Outbound 发送（正文【AI回复】前缀）
  → 主 Superagent close_ticket(done) 并 ack_events
```

### 5.2 sgr-review 评审（人工批准门禁）

```
routing_request（变更评审类消息）
  → 主 Superagent list_openspec_changes/search_openspec_changes 匹配变更
  → route_thread_message(new_ticket={workflow:"sgr-review", dispatch_policy:"confirm", external_refs:[openspec_change]})
  → Dispatcher: confirm → waiting_human + ticket_attention 事件
  → 新飞书工单经 WorkHub 发给本人，暂缓保持等待，取消关闭
  → 本人选择执行并提交后，原子切换到 auto/open
  → Dispatcher 派 worker（prompt 带 workflow/instructions/inputs）
  → 完成后 worker_completed → 主 Superagent reply_other/notify_user/close
```

### 5.3 Meegle 待办变更

```
MeegleAdapter.poll_once（meegle mywork todo）
  → 首次只建基线；workitem signature 变化才算事件
  → 已有未关闭工单按 external_ref 直接 routed 追加 input；否则 needs_routing
  → emit_source_events → routing_request 事件 → 主 Superagent 建单/追加
  → Dispatcher 派 worker
```

### 5.4 主 Superagent 直接派发（用户对话）

```
用户 → 主 Superagent（create_superagent 创建新 ACP 会话 + bootstrap 系统规则）
  → spawn_worker/ticket 创建（自动建 ticket）
  → Worker 执行完成 → worker_completed 事件 → digest 唤醒 → 主 Superagent 决策
```

## 六、并发与生命周期

- daemon 内线程：Coordinator（事件唤醒）、Dispatcher（工单派发）、Feishu adapter loop、Meegle adapter loop、Outbound loop（凡 enabled）、每 worker turn 线程、recovery watch 线程、每 superagent 唤醒线程、Topic Agent turn 在主线程/适配器调用路径中同步执行（有 `_topic_turn` 可取消）。
- `SuperagentService.stop()`：置 `_shutting_down/_stop_event`，取消 `_turns/_wake_turns/_topic_turn`，释放挂起 interaction，join 协调/派发/适配器线程，保持 DB 关闭（`close()`）。
- SQLite 访问全部经 `Store` 内部 `RLock`；schema 初始化含旧库列迁移（`PRAGMA table_info` + 幂等 `ALTER TABLE` 列迁移）。
- 外发/适配器状态均落 `adapter_state` JSON，重启不丢队列（pending topic_batch、outbound echo/chat_map、topic_agent session、feishu cursor 等）。
- 主 Superagent 会话历史由 IDE/CLI 保存；服务只记录 `last_wake_at` 与 `prompt_injected_at`。

## 七、验证与当前边界

- 测试：`python -m pytest tests -q`。覆盖 service、store 迁移、HTTP API、MCP tools、CLI、Feishu/Meegle 适配器（fake CLI）、话题/回溯/清理、路由/工单/派发、外发与 echo、ACP fake 流程、恢复/hook、配置/自动拉起。
- 真实 ACP smoke 可用 `buddycn` 连真实 IDE 窗口验证，但测试套件不依赖真实 ACP/网络。
- 当前限制/未决：
  - 非卡片流程的 `ask_user`/`notify_user` 在未配置 `SUPERAGENT_OWNER_FEISHU_*` 时回退来源话题 `reply_target`，审批提示可能发到来源会话；
  - worker 的 ACP `elicitation/create` 现已转发为 `interaction_request` 并等待主 Superagent 回答；主 Superagent 需加载最新技能规则（自答优先，只有确实需要用户才 ask_user），长等待可配置 `approval_timeout_sec` 或在合适时 `cancel`；
  - Topic Agent 规则仍作为 `service.py` 常量维护，未外置为 workspace skill；
  - `runner_jobs` 表、`tickets.runner_pushes` 字段与 `topic_router` 状态是已废弃兼容遗留；
  - 所有外发都带 `【AI回复】` 前缀，若对接不同 IM/渠道需在发送层按渠道适配。
- 当前正式服务：`superagent_data/superagent.db`；运行状态通过 `GET /health` / `GET /api/state` 查看；变更 service 后需重启 daemon 生效。

## 长回合核实和关联工作区（R36）

Codex 默认不限制回合时长，单次调用仍受 RPC 时限约束。外部写入方通过订阅和定期核对获取回合终态。恢复按页只读核实原委托，缺少可信终态时等待下一轮。待核实的 Codex 回执不占用后续独立消息的投递位置，原始委托仍有顺序保护。已完成的静默自唤醒正常收尾。Team 成员可用 workspace_patterns 扩展 new:运行时 的范围，只匹配已登记的绝对路径，{n} 代表正整数。详见 D-038。

## 精简委托与主动团队（R34、R35）

普通 MCP 和 agent_mail 共享五个入口。list_agents 发现目标，send_agent_task 异步发送，agent_wake 合并 schedule/list/cancel，report_progress 报进度，agent_interaction 合并 request/list/resolve。默认 self 自动使用宿主身份。受限入口由服务绑定当前任务，拒绝覆盖收发上下文。router 模式保留工单、看板和摘要查询，legacy 兼容旧队列。下文历史工具名指兼容模式。

Team 和 SuperAgent 是独立业务。Team 通过 agent_team.json 为每个成员绑定长期目标和观察范围，按 interval_seconds 合并新增的 Relay 终态和同伴提案。只按结果入队序号读取脱敏活动，派发者可选填 activity 工作标签。首次启用从当前游标起步。观察回合以 Relay wake 投递，消费结构化提案操作，提案键在团队内唯一。team_followups 记录每个认领者对同一提案的一次主动分析，释放后重新认领不会重复跟进。POST /api/agents/team 与 CLI agent team 用于成员操作，CLI team 读取本机团队概况。详情见 D-036、D-037 和 README。

## 派发中断回报（R33）

Relay 的 task 一定有回报路径。完成、明确失败和取消通过 result 返回。CodeBuddy 在提交后抛出 ACP 异常时，只接受同目录、同会话、原始派发全文及同一请求 ID 对应的结构化停止证据，回传固定原因。不能确认最终状态时，任务保留 uncertain，同事务生成发往直接派发方的 progress。派发方可查 agent_inbox，核实后使用 finish_agent_task 补记。回执、进度、自唤醒和审批均不触发反向通知。详见 D-035。

## 本人选择表情（R32）

本人通过 WorkHub 或本机入口提交后，已生效的选择与原卡表情一起落库。派发群原卡和已发送的本人选择卡分别使用 CheckMark（执行）、CrossMark（取消）、Alarm（暂缓）。WorkHub 当前账号通过飞书表情接口标记，不依赖群机器人。后续状态卡同时显示本人的选择与实际处理进度。标记失败只重试表情。详见 D-034。

## 移动端与群机器人（R31）

移动端使用飞书消息定位链接进入 WorkHub 本人选择卡，免去跨设备访问服务主机。私有群的自定义机器人负责提醒。打开链接不会授权。Webhook 只传递通知卡，不能接收选择或请求派发。尚无本人卡的旧单可对专用群原卡点赞，或按卡片提示发送领卡码，仅请求本人卡。原有本人群卡升级时仍按原消息 ID 更新，机器人通知在状态改变时独立投递。详见 D-033。

## 主路由与派发选择（R30）

Superagent 汇总事件、选择执行者、跟踪和验收。创建主路由用 `create_superagent(router_agent="new:codebuddy")`，创建工单或 Worker 用 `worker_agent="agent:运行时:别名"`。也可由 `route_thread_message` 的 new_ticket 指定。CLI 的 create-super 与 spawn 分别提供 --router-agent 和 --worker-agent。托管会话只接受可新建的 ACP 目标。新主会话、工单 Worker 省略时默认 codebuddy，现有会话续用保存的入口。Relay 的 `send_agent_task` 和 `delegate` 省略 target_id 默认选择 `new:codebuddy`，仍需服务已配置该运行时。可用 `list_agents` 查询各目标。

## Agent Relay 跨运行时调度（R16、R17、R22、R23、R24、R25、R29）

D-029 专用群中的一张派发卡只对应一个工单，使用群和工单共同定位原消息。D-030 增加待确认卡的本人操作，保留 WorkHub 本人决策通道。同一确认只允许一个决定生效。派发按钮的链接片段包含本次选择凭据，仅交给本机确认页。默认 127.0.0.1:8766 的 GET /confirm 只返回静态页面，POST /preview 只预览。同源 POST /decide 校验当前私有群与原卡后提交。启动时仅在确认服务已就绪后为仍在等待的已绑定消息更新入口。

D-028 的 dispatch_notice 只由进程按派发状态入队，复用工单出站租约、重试和幂等键。通知以实际 Worker 启动为准，同状态续跑不刷屏。目标固定为配置的本人飞书私有群，投递前校验成员。决策仍由 WorkHub 本人席位接收，不从通知群解析。

D-027 的 MCP send_agent_task、agent_mail.send_agent_task、CLI agent send 和 HTTP send 接受可选 cwd。new: 使用指定绝对目录，省略时继承发件工作区。已登记、具名和托管会话按原地址执行。目录不一致时在入队前报错，重试不得变更项目。回执按原 source_id 返回。

D-026 在派发 task 时读取服务的 SUPERAGENT_APPROVAL_POLICY。auto 默认直接使用全权限，权限申请无需通知，主动申请沿用请求键幂等。ask 仍按 D-025。仅直接可控的回合可以设置运行时权限，外部窗口不改变。飞书派单确认以及所有业务提问保持原流程。

D-025 由 relay_interactions.py 处理审批与提问。子任务的交互与父会话定向通知同事务落库，等待方保留原协议请求。父会话可答复、向上转交一级或交给 WorkHub 本人，只有当前审核方的结构化决议生效。可通过 report_progress 向直接父会话报告进度。通知完成不结算原委托。发卡复用 outbox 线程和本人席位，回传按独立前缀分流，异常中断作废待决交互。

D-024 扩展 list.targets。运行时来自 agent_runtimes.json 或显式 Codex 路径，具名 Agent 来自各运行时的 agents。调用方选择 new:<runtime>、agent:<runtime>:<name> 或已登记的地址。受限 MCP 通过 discover 只看本轮可选目标。投递时按服务端配置走 ACP、Codex、文本 CLI 或 JSON 进程/HTTP 桥接。

agent_wake 的 schedule、list、cancel 由宿主绑定会话。协调器扫描 agent_wakes，事务内更新下一触发时间并向原会话插入带 wake_id 的消息。对外类型为 wake，允许转派子任务，不生成反向回执。暂停、人工等待和不确定投递照常阻止运行。

定向消息与工单事件共用协调进程。agent_endpoints 记录普通会话的运行时、目录与会话 ID，已有 Superagent 和 Worker 从原表投影。agent_messages 持久化 task/result/wake、发件人、收件人、父任务、请求键和处理状态。原 events 与 ack_events 的序号互不影响。控制面为 POST /api/agents/{register,list,discover,send,inbox,finish,schedule,wakes,cancel,request,interactions,resolve,progress}，旧工具名由 legacy 模式提供。CLI 入口为 python -m superagent agent。调用示例见 README。

发送任务 → 目标空闲时取件 → ACP 回合或 Codex App Server → 明确完成或失败 → 同一事务将结果加入发件人收件箱。回执不自动产生新任务。进程重启后继续处理 queued，delivered 和 waiting 不重投。无法确认是否已提交的 running 转为 uncertain，核实后逐条确认。`/api/state` 中 agent_messages 给出各阶段数量。Worker 续跑仍受工单与人工等待条件约束。注册普通会话不会更换其角色。

普通 peer（ACP、CLI、stdio、HTTP）默认由独立执行进程持有原回合。协调服务重启保留活跃执行号及交互，同一会话后续任务继续排队。服务离线时也可结算并生成唯一回执。仅当执行进程本身退出且无结果时，根据提交标记重试或转 uncertain。旧版已经发出的在途回合要先排空，详见 D-031。

Codex 适配器按线程写入权选择直接恢复或由原窗口消费队列，提交后的回合使用 clientUserMessageId 对应 message_id。只把本次委托的终态写回 agent_messages。详见 D-020。

## 双层看板（R18）

SuperAgent 业务视图 /ui/superagent 与 Agent Relay 调度视图 /ui/relay 共用 GET /api/dashboard。/ui 默认为业务视图，/ui/tickets 保留原始工单详情、交付物和话题。get_agent_dashboard 与 CLI dashboard 只读取 summary=1 汇总，供 Codex 显示采样时间与实时入口。详见 D-021。

### 看板布局（R19）

调度层使用同一份快照绘制会话归属图与可检索的地址列表。图中的连线只表示归属，独立会话与未匹配的 Worker 单独展示。业务层的状态环与主调列表联动工单队列。主题和视图切换仅影响本机显示，数据窗口、刷新策略和 API 延续 R18。

图中同名主调按创建顺序编号，定位和跳转仍使用完整的会话 ID。每组最多展开 10 个节点，超出时优先显示已选节点，点击剩余数量可查看列表。Worker 状态条在 22 个以内逐个标记，更多时显示状态占比。

安装 Playwright 和 Chromium 后，`python -m pytest tests/test_dashboard.py -k dashboard_browser -q` 可检查两层页面在不同宽度下的布局、键盘筛选和工单跳转。该用例只使用临时服务与测试数据库，未安装浏览器工具时自动跳过。

### MCP 派发回传提示（R20）

send_agent_task 与受限的 agent_mail.send_agent_task 在成功响应中保留 message，另给出 notification。recipient_id 指向任务的 source_id，reply_for 是原 message_id，poll_required 为 false，guidance 按当前任务状态提示下一步。通知计划与送达状态分开，回执消息的实际状态仍在 Agent Relay 查看。此扩展只影响 MCP 客户端，详见 D-022。
