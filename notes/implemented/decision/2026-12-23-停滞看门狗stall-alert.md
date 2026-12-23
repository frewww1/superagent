# 停滞看门狗（stall watchdog）与 stall_alert 事件

Status: implemented

## Problem

Coordinator 只在 `pending_events` 非空时唤醒主 Superagent。team-lead 向 teammate 派单后若目标长期休眠（in-process 软暂停后 SendMessage 只写 inbox、不 respawn），既没有新事件也没有心跳，9 小时内不会产生任何唤醒；worker/工单静默卡住同理。

## Decision

- 配置：`stall_watchdog_sec`（默认 600，0=关闭，`SUPERAGENT_STALL_WATCHDOG_SEC`）、`stall_alert_interval_sec`（默认 1800，`SUPERAGENT_STALL_ALERT_INTERVAL_SEC`）。
- Coordinator 内节流巡检（≤30s 一次；测试可直接调 `_stall_watchdog_once(now=...)`）：遍历 `auto_wake` 且有 conversation 的 super。
- 活跃目标（仅按工单判定）：非关闭/非 `waiting_human` 工单，且（`status in working/ready` 且 `waiting_on != human`，或关联 worker 状态为 `running/queued/starting`）；无活跃工单即不告警。关联 worker 正在内存 `_turns` 中驱动 turn 时不算停滞。
- 活动基线 = `max(最后非 stall_alert 事件时间, 工单 updated_at, 关联 worker updated_at/turn_started_at)`；`now - 基线 > stall_watchdog_sec` 即停滞。
- 停滞时写 `stall_alert` 事件（`ticket_id/worker_id/worker_status/last_activity_at/inactive_sec/hint`），走现有 claim + digest 唤醒机制；内存中按 `(super_id, ticket:<id>|worker:<id>)` 记录 episode：同一基线在 `stall_alert_interval_sec` 内不重复，间隔到后可重提醒；基线前进、工单关闭或转 `waiting_human` 后清理/重置。
- `stall_alert` 事件不计入活动基线（避免自己刷新自己）；新增 `Store.last_event_at(super_id, exclude_types=...)`。

## Alternatives considered

- 独立后台线程定时唤醒主 Superagent：与 Coordinator 重复，且不共享 `_waking`/`_turns` 状态；放 Coordinator 节流即可。
- 每次巡检都写事件：会刷屏且破坏现有 debounce/digest 语义；用 episode + `stall_alert_interval_sec` 节流。
- 把等候人工的 `waiting_human` 也算活跃：用户未回复不是故障，否决。

## Consequences

- 活跃任务长时间无事件会最多延迟一个 `stall_watchdog_sec` + 巡检间隔产生一次 `stall_alert`，唤醒主 Superagent 检查 teammate 是否被唤醒、是否改派或直接执行。
- 默认阈值 600s / 1800s 对正常长任务影响小；设 `stall_watchdog_sec=0` 可完全关闭。
- 告警状态为内存态，重启后重新计时（可接受，首轮巡检会重新发现停滞）。

## Related

- `superagent/service.py`（`_coordinator_once`、`_maybe_stall_watchdog`、`_stall_watchdog_once`、`_scan_super_stalls`）
- `superagent/store.py`（`last_event_at`）
- `superagent/config.py`（`stall_watchdog_sec` / `stall_alert_interval_sec`）
- `tests/test_superagent.py`
- `doc/需求.md` R15；`doc/技术抉择.md` D-017
