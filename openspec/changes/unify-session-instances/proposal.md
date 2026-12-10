## Why
平台角色和本地客户端都需要将实际执行者归入同一会话，任务和执行者生命周期各自独立。

## What Changes
SQLite Hub 持久登记归属、会话、父实例、来源及退出时间。平台角色绑定与控制台共用 stdio MCP 接入。看板按账户和会话筛选；运行和历史状态分开展示。

## Capabilities
- hub-session-instances
