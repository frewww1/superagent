---
name: Superagent: 升级当前会话
description: "把当前会话升级为 Superagent 协调者，通过 MCP 管理其他 worker 会话"
argument-hint: "[可选名称]"
---

把当前这个会话升级为 Superagent（常驻协调者）：

1. 在 Bash 中执行：
   ```bash
   python "G:/svn/trunk_cn/tools/AI-for-Coding/server/server_act_workspace/superagent/promote_self.py"
   ```
   （如需指定名称可加 `--name <名称>`；脚本会读取当前会话 ID、自动拉起协调服务并绑定本会话）
2. 若上一步失败，改为调用 MCP 工具 `promote_superagent`。
3. 严格遵循命令输出中的 `[Superagent 已激活]` 职责说明：之后用户提出需求时，用 MCP 工具（`spawn_worker` / `continue_worker` / `stop_worker` / `list_workers` / `get_worker` / `resolve_interaction` / `adopt_session` / `noop`）管理其他 worker 会话。
4. 向用户回复：“已升级为 Superagent，请告诉我需要安排的任务”。
