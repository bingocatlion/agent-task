## Why

Mantis Go MVP 已签收原稿的 16 个核心场景。当前实现仍使用 SQLite，并保留了接力、派发、MCP 工具和界面的简化路径。后续研发需要补齐可观察的业务差距，同时让同一 Go Hub 在 PostgreSQL、MongoDB 和 ScyllaDB 上保持任务、租约、审核、权限和迁移语义。

## What Changes

- 完善 OpenSpec 导入及回写、任务批量管理、指定领单、恢复认领、工具契约和接入向导。
- 引入资源级 Token 授权、限定角色、待批准注册、审计与通知。补齐 SSE、任务看板、规则覆盖和记忆同步。
- 为绑定的 Git 仓库维护分支清单和提交级代码图谱。默认分支发布全量图谱，开发分支通过 MCP 查询自身版本或明确选择主分支基线。
- 提取按业务命令定义的存储合同。保留 SQLite 本地运行，交付 PostgreSQL 团队后端，再交付具备同等业务能力的 MongoDB 和 ScyllaDB 适配器。
- 定义四种后端的迁移账本、备份恢复、数据切换、故障复验和同一套生产发布门槛。

## Capabilities

### New Capabilities

- `hub-planning-and-work-controls`：OpenSpec 与协作任务的完整操作。
- `hub-mcp-access-and-identity`：MCP 契约、Agent 接入与角色凭证。
- `hub-realtime-knowledge-and-desktop`：实时状态、规则、文档、记忆与桌面。
- `hub-storage-contract`：跨数据库的命令、读一致性和授权合同。
- `hub-storage-engines-and-upgrades`：数据库实现与迁移、备份和切换。
- `hub-release-and-tenant-operations`：租户隔离、运维和发布验收。

## Impact

涉及 `mantis/hub/`、Hub CLI、Mantis Web/Tauri、TypeScript SDK、Rust SDK 和 Hub 验收工具。执行平台继续通过既有 API 和 Runner 关联。本变更的源码规划针对 Go Hub，沿用现有 Mantis 许可证和已签收的执行平台状态。
