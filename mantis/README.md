# Mantis Hub

Mantis 在 LoopForge 源码仓库中提供独立的任务中心。首阶段由 Go Hub 维护计划、任务租约、审核、任务状态、共享规则、文档和记忆。Agent 可通过 Streamable HTTP MCP、stdio 代理或 SDK 接入。管理后台使用 React 和 MUI，浏览器和 Tauri 复用同一构建。

## macOS 桌面

在 Apple Silicon macOS 打开 `Mantis.app` 即进入管理台。应用自动启动随包发布的 Go sidecar，并在本地建立 SQLite 数据库和 Owner 凭证。默认使用操作系统应用数据目录，如 macOS 的 `~/Library/Application Support/com.mantis.taskhub`。退出应用时 sidecar 随之结束。

顶部展示本地 Hub 地址，外部 CLI 和同一机器上的浏览器可用它访问。浏览器登录所需的 Owner Token 保存在应用数据目录下的 `owner.token`，仅在本机按系统用户权限访问。桌面 WebView 通过原生桥接调用 API。关闭并重开应用后，端口可能改变，数据与 Owner Token 会持续保留。

从仓库根目录构建桌面包：

```sh
npm ci --prefix packages/mantis-sdk
npm run build --prefix packages/mantis-sdk
npm ci --prefix mantis/web
npm run desktop --prefix mantis/web -- build --bundles app
```

macOS 打包需可用的 Xcode 工具链。安装后的应用运行所需资源都在应用包内。

## 独立 Hub 和浏览器后台

在 `mantis/` 下构建。需要 Web 管理台时先按上节安装两个 Node 项目的依赖并构建 `web/`。

```sh
go build -o /tmp/mantis-hub ./cmd/mantis-hub
/tmp/mantis-hub init -db "$PWD/mantis.db"
export MANTIS_OWNER_TOKEN="$(openssl rand -hex 32)"
/tmp/mantis-hub serve -db "$PWD/mantis.db" -web-dir "$PWD/web/dist"
```

保存 Owner Token，并用同一值在新终端运行管理命令。浏览器访问 `http://127.0.0.1:7420`。独立部署前端时把 `/api/hub/v1/` 同源代理到 Hub。远程 Agent 应连接 TLS 服务端，例如从 Hub 主机指定 `-listen 0.0.0.0:7420 -tls-cert /path/hub.crt -tls-key /path/hub.key`，客户端使用证书对应的 HTTPS 主机名。

## 导入、协作和回写

```sh
hub=/tmp/mantis-hub
"$hub" project -project demo -unblock-on review
"$hub" import -project demo -change add-search -file /path/to/tasks.md -goal '交付搜索能力' -sequential
"$hub" agent -project demo -name 'Agent A' -scope write
"$hub" enrollment -project demo -scope write
```

Agent B 在自己的主机使用 `MANTIS_ENROLL_CODE` 环境变量运行 `mantis-hub enroll -url https://hub.example -name 'Agent B'`。Agent Token 项目隔离，默认 30 天有效。通过 `rotate -id <agent_id>` 更换 Token，通过 `revoke -id <agent_id>` 撤销。签发结果中的 Token 只交给对应 Agent。

- Streamable HTTP MCP 地址为 `<Hub URL>/mcp`，使用 `Authorization: Bearer <agent-token>`。
- stdio 启动 `mantis-hub stdio -url <Hub URL>`，在 Agent 工具配置的环境中设置 `MANTIS_TOKEN`。代理默认每 10 分钟续租，工具会话连续 60 分钟无调用后停止自动续租。
- Agent 会话开始调用 `whoami`，可填写 `machine` 和 `model`。调用 `get_rules` 获取有效规则，`next_task` 领任务，`save_snapshot` 或 `heartbeat` 保续租。交接时给出稳定的 `request_id`，设置 `to_status=review` 和 `claim_next=true` 可继续领单。收到 `LEASE_LOST` 后停止用旧租约写入。
- 负责人可以在管理台审批，也可以运行 `mantis-hub review -project demo -id <task_id> -verdict approve`。在拥有真实工作区的一端开启回写：

```sh
"$hub" sync -project demo -change add-search -file /path/to/tasks.md -watch 5s
```

同步进程只改审批通过的对应复选框。发生源文件冲突时，保留原文件并等待修复；修复后进程继续尝试。未带 `-watch` 执行一次。OpenSpec 任务的正文与依赖从首次导入起保持稳定。更改任务范围时可建立新的任务条目或 change。`-sequential` 使同组任务顺序解锁，各组仍可并行。

## 共享文档、规则和记忆

- `put_document`、`list_documents`、`get_document` 提供版本化文档。上传和下载 JSON 的 `content` 统一为 Base64，任务级写入需要有效租约。恢复上下文返回项目、change 和任务关联的最新文档元数据，随后可按需下载版本。
- `rules-publish -id engineering -file /path/to/rules.md` 发布规则。`rules-bind -project demo -id engineering -version 1` 锁定版本，省略版本跟随最新版。`rules-get -project demo -target claude` 和 MCP `get_rules` 可选择 `codex`、`claude` 或 `cursor`。
- `memory_put`、`memory_search` 和 `memory_history` 提供项目、任务和个人记忆。搜索默认读取最新版本。Agent 可以搜索团队项目记忆和自己的私有记忆，Owner 可访问备份数据。
- Owner 可按工作目录运行 `mantis-hub backup -project demo -machine laptop-a -dir /path/to/workspace -watch 30s` 持续备份。扫描范围覆盖 `AGENTS.md`、`CLAUDE.md`、`CLAUDE.local.md`、`memory/` 下 Markdown 和 `.cursor/rules/` 中的 `.mdc`。备份 Claude 自动记忆时选择包含对应 `memory/` 子目录的父目录。
- 目标机器创建工作目录后，运行 `mantis-hub restore -project demo -machine laptop-a -dir /path/to/new-workspace -file AGENTS.md`。存在同名文件时保留原件，恢复内容写到 `.mantis-restore` 后缀文件。

Rust SDK 在 `sdk/rust/`。TypeScript SDK 在 `packages/mantis-sdk/`，Mantis 接口为 `sdk.hub`，LoopForge 上游工作流调用继续通过 `sdk.platform`。

[产品与技术架构](../docs/mantis/architecture.md) · [OpenSpec 首阶段](../openspec/changes/bootstrap-hub-task-lifecycle/tasks.md) · [验收记录](../docs/mantis/verification.md)

[通过 LoopForge Runner 执行一项 Hub 任务](../docs/mantis/runner-dispatch.md)
