## Why

本地开发者在 Codex 或 Claude Code 控制台打开对话就要能使用 Hub。项目任务可以先入队，启动执行时才需要可审计的身份和租约。

## What Changes

- 在独立 SQLite Hub 增加可选的账户接入凭证交换。一个账户能启动多个 stdio 会话。
- 使用现有 MCP 批量建单、任务依赖、指定领取、快照与审核接口，验证同一会话并行委托和第二台机器接力。
- 原型支持本地客户端配置、拆分任务、模拟租约超时、接手和过期写入反馈。

## Capabilities

### New Capabilities
- console-task-session

## Impact

新增可选配置 MANTIS_CONSOLE_ACCOUNTS_FILE 与 stdio -account。原有 MANTIS_TOKEN 直连方式继续可用。本次以 Hub 运行时身份表示控制台会话，以父任务依赖两个子任务表示聚合。真实客户端拥有独立子生命周期钩子时，再提供子实例级审计。
