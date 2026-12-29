---
name: agent-dashboard
description: 在 Codex 中打开或查看 SuperAgent 工单看板、Agent Relay 调度看板、主调会话与 Worker 拓扑，或查询协作看板的实时汇总。只读查看，不派发任务。
---

# 协作看板

1. 用 superagent MCP 的 `get_agent_dashboard` 获取 `summary` 和 `views`。当前会话未发现工具时，使用已配置的本机 SuperAgent 服务，调用只读的 `GET /api/dashboard?summary=1` 或在包目录运行 `python -m superagent dashboard`。默认地址为 `http://127.0.0.1:8765`。失败时明确标记连接状态，避免把旧数据报为当前数据。
2. 要打开或看实时可视化时，用 Codex 的 `open_in_codex` 在当前线程右侧打开 browser 目标。仅打开本机回环地址。业务默认用 `views.superagent`（/ui/superagent），基础设施、运行时、投递和会话拓扑用 `views.relay`（/ui/relay）。页面顶部可切换两层，默认只开一页。只有用户指定既有 ID 时才用 URL 编码追加业务参数 ticket、super 或调度参数 agent。没有侧栏能力时提供两个可点链接。
3. 用户需要对话内看板时，基于最新汇总使用 visualize 生成带 `as_of` 的双层快照。只显示统计值。Worker 地址按登记计，不推断进程在线。主调事件和定向消息分开，投递成功与处理完成分开。按新请求重新获取快照。
4. 查看操作不触发派单、消息确认、审批、重启或外发。未获授权时不读取正文。不得把会话、工单或本机数据发到外部站点。
