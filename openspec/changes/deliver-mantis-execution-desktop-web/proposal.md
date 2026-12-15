## Why

迁移后的 Mantis 执行工作台已能进入 Tauri 主窗口，独立 Web 入口可运行。团队仍需要一套统一的浏览器工作台，本地用户需要安装后直接启动 Hub 和执行服务。两条发布路径要按同一项目、任务和执行契约验收。

## What Changes

- 交付本地 Tauri、连接团队服务的 Tauri、团队 Web 三种运行模式。
- 复用 MUI 执行页面、共享项目导航、深链接和 Rust SDK。Tauri 走原生调用，Web 走 WASM 绑定。
- 为本地安装打包 Hub、执行服务和 Runner。以独立 SQLite 文件落盘，通过启动器检查两套数据库版本。
- 为团队 Web 提供同源统一入口、用户与项目权限桥接、反向代理配置和部署回退。

## Capabilities

### New Capabilities

- `mantis-execution-desktop-web`

## Impact

- `integrate-hub-execution-workbench` 负责已有同窗逻辑和真实 WKWebView 集成验收。
- `port-execution-storage-and-sdk` 负责数据库 adapter、迁移工具和 Rust SDK 能力。
- 本变更负责安装、Web 部署、接线、双端验收和发布。Runner 和服务端仍使用现有执行协议。
