## Why

Mantis 已经验证独立 Go Hub 的任务协作和一次真实 Runner 派发。MVP 需要把这些能力交付为一个明确命名的产品，补足派发恢复、管理入口、升级运维与外部接入。

## What Changes

- 将 Mantis 作为产品总名，交付 Mantis Hub 与 Mantis 执行平台。复用已验收的 Go 基线和上游工作流实现。
- 发布本地 Tauri + Go sidecar 和可信团队自托管。为工作台补齐派发、进度、证据、审核和对账。
- 复验原案 US-01 至 US-16，补齐审核轮次、人工角色边界及回写冲突展示。
- 让派发具备持久查询、去重、重启恢复、取消和旧结果隔离。自动模式按项目显式启用。
- 验收 SQLite 升级审计、备份恢复和一个 ZYMI HTTP 测试项目。

## Capabilities

### New Capabilities

- `mantis-release-surfaces`: 产品入口、桌面安装和团队任务管理。
- `mantis-hub-release-contract`: Hub 发布回归、审核并发与安全回写。
- `mantis-dispatch-recovery`: 执行目标绑定、持久派发、故障恢复与取消。
- `mantis-database-operations`: 独立迁移、版本记录、备份与恢复。
- `mantis-zymi-integration`: 外部 HTTP 项目映射、运行和证据对账。

### Modified Capabilities

None. 现有两个独立变更尚未归档进 specs。它们作为 MVP 的已验收基线，继续保留原有规格和记录。新能力覆盖本次的发布合同和增量要求。

## Impact

涉及 Hub、MUI、Tauri、根 Go 平台、Runner API、SQL 迁移、SDK 契约及 ZYMI 接入。首版使用 Hub SQLite 与执行平台标准 MySQL。完整执行端 UI 迁移、PostgreSQL、多租户 SaaS 与 cgo 单进程部署按后续项目建设。
