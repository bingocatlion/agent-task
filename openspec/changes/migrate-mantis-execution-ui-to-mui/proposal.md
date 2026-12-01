## Why

现有 Mantis Hub 已用 MUI，继承的执行管理页和聊天工作台仍分布在不同界面。Mantis 需要统一的用户界面和分批切换计划，覆盖所有已支持的执行平台页面。

## What Changes

- 使用 React、TypeScript 和 Material UI 交付执行平台的统一页面、主题、导航与状态反馈。
- 迁移运行、日志、产物、审批、LOOP 设计、聊天、项目、凭证、Runner 与管理页面。
- 保留认证回调、深链、当前权限和已有的 API、Worker、Runner 与执行行为。
- 建立按路由验收、回退及退役的切换流程。
- 复用现有 MVP 第 4 组的 MUI 派发、运行摘要与审批入口。

## Capabilities

### New Capabilities

- `mantis-mui-shell`: 共享主题、导航及经验证的会话和路由边界。
- `mantis-mui-execution-surfaces`: 操作完整的工作流、运行、聊天与管理页面。
- `mantis-mui-cutover`: 路由验收、兼容深链、分批启用和回滚。

### Modified Capabilities

None. Go MVP 的发布入口规范在独立变更中维护，本变更补齐完整执行平台的前端迁移。

## Impact

涉及 `mantis/web/`、`web/`、`chatbot/` 和 `packages/mantis-sdk/`。前端页面迁移沿用现有 Go 服务边界。不含工作流引擎重写或数据库移植。
