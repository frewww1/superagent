# Agent Note: 话题路由与 sgr-review 审批门禁

Status: implemented

## Problem

主 Superagent 收到 `routing_request` 后需要把外部话题路由到：咨询工单（明确查证/问现状，可直接自动回复）、`sgr-review` 评审工单（会修改代码/工件，必须用户批准后才能派发 worker）、待确认工单（无匹配/拿不准）。早期 `create_ticket` 对 `sgr-review` 的 auto 策略未强制拦截，且「拿不准按咨询处理」可能把闲聊/误判自动外发；用户要求 sgr-review 必须批准、咨询/查代码类可直接查证回复，且事件提示词精简（详情自取）。

## Decision

2026-12-18 定稿（commit `9c9409b`、`a104737` 等）：

1. **硬门禁在 service**：`create_ticket` 当 `workflow == cfg.review_workflow`（默认 `sgr-review`）且 `dispatch_policy == "auto"` 时强制改为 `confirm`；`kind=="question"` 且 `workflow==review_workflow` 清空 workflow。
2. **confirm 流程**：Dispatcher 对 `confirm` 工单不派发，置 `waiting_human` + `open_question` + 发 `ticket_attention`；等待确认期间收到新消息只聚合记录、不重复 attention；用户批准需 `update_ticket(ticket_id, dispatch_policy="auto", status="open")`，拒绝则 `close_ticket(status="cancelled")`。
3. **routing_request 分类（技能层）**：
   - 先看是否真需要我答复：话题里只有账号本人（自己聊天/向别人提问）或别人之间讨论/同步/闲聊 → 不建单；拿不准 → `[待确认]` `confirm`，不建 auto 咨询工单。
   - 明确别人向我提出的咨询/查代码/问现状 → 咨询工单 `kind=question, workflow="", dispatch_policy=auto`（可自动查证回复）。
   - 变更评审/修改/实现/修复 → 结合 `list_openspec_changes/search_openspec_changes` 判断明确对应变更才建 `sgr-review` 工单（`dispatch_policy=confirm`、`external_refs=[{type:openspec_change,id,path}]`）。
   - 无匹配/拿不准 → `[待确认]` `confirm`。
   - 先查未关闭工单复用（`find_tickets_by_external_ref` / 同话题追问）；已完成/已取消工单不自动续跑（D-005）。
4. **技能位置**：规则在 `.codebuddy/skills/superagent-router/SKILL.md`，不在 daemon prompt 内；主 Superagent 首次唤醒注入 `superagent.md` 引导加载该技能。

## Alternatives considered

- **仅靠 prompt 约束 sgr-review 不 auto**：模型/调用方可能绕过直接 create auto，必须在 `create_ticket` 硬降级，否决仅 prompt。
- **所有咨询也走 confirm**：用户明确咨询/查代码类可直接查证回复；用「拿不准→confirm」与 Topic 层护栏兜底，不必全部确认，否决全 confirm。
- **把路由类型/openspec 匹配写成确定性规则**：语义匹配需要判断，且无匹配兜底需人类确认；`search_openspec_changes` 只给候选分数供参考，否决纯规则。

## Consequences

- `sgr-review` 工单不会在无用户批准下派 worker；测试覆盖 `test_agent_routing_flow_candidates_and_route_thread_message`、`test_dispatcher_auto_dispatch_confirm_policy_and_followup`。
- 主 Superagent 处理 `routing_request` 必须调用 `route_thread_message` 将 thread 中全部剩余 needs_routing 消息路由（含上下文消息），避免漏消息；拿不准用 confirm 而不是自动外发。
- 咨询 auto 工单完成后主 Superagent 可能根据 worker 结果 `reply_other`；因此 Topic 层对 self/闲聊的过滤是避免误回的第一道防线（D-004/D-005）。

## Related

`superagent/service.py`（`create_ticket`、`_dispatcher_once`、`_emit_routing_requests`、`route_thread_message`）；`.codebuddy/skills/superagent-router/SKILL.md`；`doc/需求.md` R7；`doc/技术抉择.md` D-007
