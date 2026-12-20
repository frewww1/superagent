# Agent Note: Superagent 只能创建不能升级

Status: implemented

## Problem

早期为降低上手成本提供 `promote_superagent` / `promote_self.py` / `/api/superagents/promote` / CLI `promote` 与 `create_superagent(bind_conversation_id=...)`，把任意已有普通会话绑定为 Superagent，并依赖首次唤醒时把 `superagent.md` 规则拼在事件摘要前注入。用户指出：Superagent 必须要有那段系统提示词（`.codebuddy/agents/superagent.md` 对应的 agent 配置与规则），而「升级已有会话」得到的只是普通会话临时注入规则，缺少 `agent=superagent` 配置/agentMode 系统提示词与干净上下文，行为不可靠。

## Decision

2026-12-20 定稿：

1. **Superagent 只能通过创建得到**：`create_superagent` 固定走新建 ACP 会话流程 —— `run_turn(prompt=[Superagent bootstrap] + load_superagent_rules(...) + BOOTSTRAP_SUFFIX, conversation_id=None, agent=agent_name)`，成功后立即写 `prompt_injected_at=_now()`；若 ACP 未应用 `agent` 配置则记录 warning（bootstrap 规则仍在 prompt 中）。
2. **移除升级/绑定入口**：
   - 删除 `service.promote_superagent`、`PROMOTE_INSTRUCTIONS`；
   - 删除 HTTP `POST /api/superagents/promote`；
   - 删除 MCP `promote_superagent`，新增 `create_superagent(name?, cwd?, acp_cli?, auto_wake?)`（经 HTTP 创建，自动拉起服务，timeout 300s）；
   - 删除 CLI `promote`、`create-super --bind-conversation-id`；删除 `superagent/promote.py`、`promote_self.py`、`commands/superagent.md`；
   - `POST /api/superagents` 收到 `bind_conversation_id`/`conversation_id` 显式返回 400 错误；
   - `bridge.py` 移除只服务 promote 的 `active_conversation/list_conversations/_pipe_conversations`，保留 `registered_cwd` 供 `buddycn` 定位工作区。
3. **兼容**：历史 DB 中已存在的 superagent 记录继续可用（不自动删除/迁移）；`_wake_super_main` 仍保留「`prompt_injected_at` 为空时补注规则」的兜底以兼容异常旧记录，但新建 Superagent 永远带 bootstrap 规则。需要新的系统提示词会话时创建新 Superagent，解绑旧的。

## Alternatives considered

- **保留 promote 但改为创建新会话**：语义上已是 create，保留 promote 名称会误导且仍可能被用作绑定入口；直接移除，否决。
- **让 promote 更完整地注入规则（首次唤醒改为 system prompt）**：给已有会话改系统提示词的 ACP 支持不确定且上下文已污染；不如直接新建会话，否决。
- **保留 bind_conversation_id 用于恢复已有 Superagent 会话**：Superagent 丢失 DB 后重新绑定可恢复，但无法保证 agent 配置与干净规则；当前没有该刚需，且用户明确要求必须创建，否决（如未来需要恢复，可设计校验已有会话带 agent 配置的显式恢复接口并登记新 ADR）。

## Consequences

- 启动 Superagent 方式变为 `create_superagent`（MCP/HTTP/CLI `create-super`），会实际执行一轮 bootstrap ACP turn（耗时/需可用 ACP）；`create-super` CLI 需协调服务已启动（MCP `create_superagent` 会自动拉起）。
- 旧文档/技能里提到 promote 的入口已清理；历史 ADR D-013 的 promote 描述由本 ADR 覆盖，D-002 的首次注入规则改为兼容异常记录的兜底。
- 现有正式库中已绑定的 promoted superagent 不会自动失效；若需其获得完整系统提示词，应创建新 Superagent 后 `unbind` 旧记录。

## Related

`superagent/service.py`（`create_superagent`、`_wake_super_main`）；`superagent/http_api.py`；`superagent/mcp_server.py`；`superagent/cli.py`；`superagent/bridge.py`；`doc/需求.md` R13；`doc/技术抉择.md` D-015
