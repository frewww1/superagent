# Superagent

一个独立的、无界面的 **Superagent 协调服务**：用户只需要和 IDE 里的一个 superagent 对话会话聊天；superagent 通过 MCP 工具派发/追问/停止后台 worker 会话；worker 完成、失败或待审批时，服务把事件汇总后主动注入回 superagent 会话，由 superagent 决定**继续 / 停止 / 忽略**。

本机 Codex CLI 可直接执行并回投原线程。与 agent_os 的 DAG/supervisor/dashboard 无耦合，不复制保存对话记录。

## Codex CLI 回投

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

把 `mcp.example.json` 中的 `superagent` 条目合并到你的 `~/.codebuddy/mcp.json`（或项目 `.mcp.json`），调整 `PYTHONPATH` 为当前 `superagent` 目录；建议在 `env` 里加上项目根目录：

```json
{
  "mcpServers": {
    "superagent": {
      "command": "python",
      "args": ["-m", "superagent.mcp_server"],
      "env": {
        "SUPERAGENT_URL": "http://127.0.0.1:8765",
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

## 外部 / 已存在会话的完成感知（Hook）

`adopt_session` 可接管一个已有 conversationId 的会话。它的完成通过 CodeBuddy/Claude 风格的 hook 事件通知服务：

- 把 `hooks.example.json` 的配置合并到 `.codebuddy/settings.json`（把命令里的路径改成绝对路径）。
- hook 脚本 `superagent/hook.py` 从 stdin 读入事件 JSON，POST 到 `http://127.0.0.1:8765/api/hooks/event`，失败静默退出 0，不阻塞会话。
- Hook 输入里的 `session_id`（即 conversationId）用于匹配 worker；`Stop` 事件表示 Agent 完成一轮响应，是完成信号；`SessionEnd` 在切换/清空会话时也会触发，因此不作为完成信号（被忽略）。若事件没带结果，服务会按需读取该会话 transcript 的最后 assistant 文本（`transcript_path` 或自动定位）。
- 重复的 `Stop` 同结果会自动去重；由本服务驱动的 worker 完成以 ACP 响应为准，hook 事件会被忽略避免重复。
- 不配置 hook 时，服务驱动的 worker 依然能正常上报完成事件。

## 审批策略（自动执行 vs 停下来等人工）

- `SUPERAGENT_APPROVAL_POLICY=auto`（默认）：worker 收到 ACP `session/request_permission` 时自动选 allow 选项，继续执行。
- `SUPERAGENT_APPROVAL_POLICY=ask`：挂起 worker（状态 `needs_attention`），写入 `interaction_request` 事件并唤醒 superagent；通过 MCP `resolve_interaction(worker_id, request_id, decision=allow|deny|cancel)` 或 HTTP/CLI 决议后继续；超时自动拒绝（`SUPERAGENT_APPROVAL_TIMEOUT_SEC`，默认 1800s）。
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
| `SUPERAGENT_TURN_TIMEOUT_SEC` | `7200` | 单轮 ACP prompt 超时 |
| `SUPERAGENT_MAX_DELIVERY_ATTEMPTS` | `3` | 唤醒投递失败最多重试次数 |
| `SUPERAGENT_TRANSCRIPT_HOME` | `~/.codebuddy` | transcript 读取根目录 |
| `SUPERAGENT_ACP_CMD` | 空 | 覆盖 ACP 启动命令（可传 JSON 数组） |
| `SUPERAGENT_AUTO_START` | `1` | MCP/脚本在服务不可达时是否自动拉起 detached 协调服务 |

## MCP 工具

| 工具 | 作用 |
|---|---|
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
