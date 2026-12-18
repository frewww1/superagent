# Agent Note: ACP Worker 生命周期、恢复与 Hook

Status: implemented

## Problem

主 Superagent 需要派发后台长任务 worker，但 worker 的 ACP 会话生命周期、权限审批、服务重启时的在途任务、外部会话完成感知都需要统一管理。早期曾出现服务重启后 worker 状态卡在 running、旧 completion 被误用、turn/审批默认超时导致任务中断等问题。

## Decision

2026-12-17/18 定稿（commit `91b94c1`、`8166c1e`、`f257bac` 等）：

1. **ACP 执行模型**：`acp_runner.run_turn` 每个 turn 起一个 ACP server 子进程（`acp_cli` 可为 `buddycn`/`codebuddy`/JSON 命令），通过 `session/load` 续已有 conversation_id；支持 `set_config` 选择 agent（如 `superagent`）；permission 交互由 `approval_policy`（auto/ask）处理；`turn_timeout_sec` 默认 0（不限时），`approval_timeout_sec` 默认 0（不限时）。
2. **Worker 生命周期**：`spawn_worker`（可带 ticket_id 或自动建 ticket）→ `_start_worker_turn` 起线程执行 → 事件回调更新 `_live` phase/current_tool；`_finalize_worker` 幂等写终态（completed/failed/stopped）→ `_on_worker_finalized` 确定性回写工单 + `_emit_worker_event`。`continue_worker` 要求 worker 非 busy 且有 conversation_id；`stop_worker` 取消进行中 turn 或直接 finalize stopped；`unbind_worker`/`unbind_superagent` 解除关系并释放事件。
3. **启动恢复**：`recover_orphaned_workers` 扫描 `_ACTIVE_WORKER_STATUSES` 的 worker，`_classify_session_state` 综合 session detail / `acp-terminal-state` 记录（要求 fresh，防止旧终态误判新 turn）/ transcript 末条活动 / pending tool call 新鲜度（`recovery_pending_stale_sec` 120s）判定 finalized/running/watch；可判定终态则补终态与事件，否则 `_start_recovery_watch` 线程按 `recovery_poll_interval_sec` 轮询；`_repair_terminal_events` 补缺失终态事件并去重。
4. **Hook 接管**：`adopt_session` 绑定已有 conversation_id；`hook_event` 处理 `Stop`（完成信号；无 result 时从 transcript 读取最后 assistant 文本）、`Notification/needs_attention/approval/permission_request` → `needs_attention` 事件、`failed/error` → failed；`SessionEnd` 在切换/清空会话时也触发，不作为完成信号（忽略/去重）；服务驱动的活跃 turn 忽略 hook 防重复。
5. **交互挂起**：`_handle_interaction` 将 ask/permission 挂起写入 `_interactions` + `interaction_request` 事件，`resolve_interaction` 决议并唤醒 worker；挂起为内存态，服务重启丢失（文档已明示）。

## Alternatives considered

- **每 worker 专门一个常驻 ACP 进程**：进程管理复杂、IDE 会话本身可持久化；按 turn 起子进程 + session/load 更简单，否决常驻。
- **turn/审批默认加超时**：长任务会被默认超时误杀；改为默认 0（不限）由调用方/配置显式设，否决默认超时。
- **只用 hook 感知完成**：hook 依赖用户配置，且服务驱动 turn 自身可拿到 ACP 响应；两者结合并去重，否决二选一。
- **重启后直接把在途 worker 标 failed**：可能误杀仍在运行的会话；用 session/transcript 判定 + watch，否决粗暴失败。

## Consequences

- 恢复判定较复杂但已在 `test_recovery_*` 系列覆盖多种状态（completed/failed/running/stale pending/old terminal/long tail 等）。
- 服务重启时 ask 挂起丢失；worker 是否继续由 recovery 判定；需注意 `_live` 内存态与 DB 状态一致性。
- 真实 ACP 行为依赖 IDE/CLI；测试统一 fake_acp_server，真实 smoke 需耐心等待对话完成。

## Related

`superagent/acp_runner.py`、`superagent/acp_client.py`、`superagent/transcript.py`、`superagent/service.py`（worker 生命周期、`recover_orphaned_workers`、`hook_event`、`resolve_interaction`）；`doc/需求.md` R2/R3
