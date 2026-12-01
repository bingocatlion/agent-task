# Mantis Hub

Mantis 是 Go 实现的 Agent 协作与工作流执行平台。Mantis Hub 是它的独立任务中心，维护计划、任务租约、审核、任务状态、共享规则、文档和记忆。Mantis 执行平台复用上游工作流和 Runner。Agent 可通过 Streamable HTTP MCP、stdio 代理或 SDK 接入。管理后台使用 React 和 MUI，浏览器和 Tauri 复用同一构建。

## macOS 桌面

在 Apple Silicon macOS 打开 `Mantis.app` 即进入管理台。应用自动启动随包发布的 Go sidecar，并在本地建立 SQLite 数据库和 Owner 凭证。默认使用操作系统应用数据目录，如 macOS 的 `~/Library/Application Support/com.mantis.taskhub`。退出应用时 sidecar 随之结束。

顶部展示本地 Hub 地址，外部 CLI 和同一机器上的浏览器可用它访问。浏览器登录所需的 Owner Token 保存在应用数据目录下的 `owner.token`，仅在本机按系统用户权限访问。桌面 WebView 通过原生桥接调用 API。关闭并重开应用后，端口可能改变，数据与 Owner Token 会持续保留。

从仓库根目录运行 `make mantis-package-desktop`。macOS 默认生成 `mantis/web/src-tauri/target/release/bundle/macos/Mantis.app`，构建需要可用的 Xcode 工具链。使用其他 Tauri 打包目标时可覆盖 `MANTIS_TAURI_FLAGS`。安装后的应用运行所需资源都在应用包内。

## 外观

在顶栏打开「外观」，可选浅色、深色、跟随系统和预设皮肤。Mantis 绿为默认，另有海蓝、暮紫和石墨。浅色和深色各自记忆所选皮肤。同源浏览器页面共享设置，独立站点和桌面 WebView 分别保存。点击「恢复默认」可重新启用跟随系统和 Mantis 绿。

## 构建、安装与数据库管理

从仓库根目录执行这些命令：

| 命令 | 用途 |
| --- | --- |
| `make mantis-build` | 构建 Hub 二进制和 Web 管理台。 |
| `make mantis-package` | 打包独立 Hub、Web 资源、使用说明和许可证。默认输出 `bin/mantis/mantis-hub.tar.gz`。 |
| `make mantis-package-desktop` | 构建 Tauri 桌面安装包。 |
| `make mantis-install` | 构建 Hub 和 Web，初始化默认本地数据库。 |
| `make mantis-db-init` | 初始化指定 SQLite 文件。执行已存在的数据库时，会校验历史并应用尚未执行的迁移。 |
| `make mantis-db-upgrade` | 对现有 SQLite 文件显式执行版本校验与升级。 |
| `make mantis-db-status` | 查询当前版本、目标版本和已审计 SQL 历史，不应用迁移。 |
| `make mantis-run` | 启动 Hub 与 Web 管理台，自动检查并升级数据库。 |

`MANTIS_OUT` 默认是 `bin/mantis`。可用 `MANTIS_DB` 指定数据库文件，默认是 `$(MANTIS_OUT)/data/mantis.db`。例如：

```sh
make mantis-db-upgrade MANTIS_DB="/path/to/Mantis Data/mantis.db"
make -s mantis-db-status MANTIS_DB="/path/to/Mantis Data/mantis.db"
```

Hub 打开监听端口前，会核对数据库版本与审计历史，并按顺序执行待应用的内嵌 SQL。迁移、版本号和审计记录在同一个 SQLite 事务内提交。校验出错、数据库版本比程序新，或迁移 SQL 失败时，程序会报错并退出。

每条 `schema_migrations` 记录包含 SQL 版本、文件名、SHA-256、记录时间和来源。旧版数据库通过结构核对后以 `legacy` 补录，记录时间是补录时间。新执行的 SQL 以 `applied` 记录。已发布的 SQL 需要原样保留，新的 schema 变更以连续编号添加到 `mantis/hub/migrations/`。

## 独立 Hub 和浏览器后台

启动 Hub 前，设置并保存自己的 `MANTIS_OWNER_TOKEN`：

```sh
export MANTIS_OWNER_TOKEN="$(openssl rand -hex 32)"
make mantis-run
```

如果使用独立压缩包，从解压目录运行：

```sh
./mantis-hub serve -db ./mantis.db -web-dir ./web
./mantis-hub db-status -db ./mantis.db
```

浏览器访问 `http://127.0.0.1:7420`。独立部署前端时把 `/api/hub/v1/` 同源代理到 Hub。远程 Agent 应连接 TLS 服务端，例如从 Hub 主机指定 `-listen 0.0.0.0:7420 -tls-cert /path/hub.crt -tls-key /path/hub.key`，客户端使用证书对应的 HTTPS 主机名。

## 导入、协作和回写

在管理员终端沿用已保存的 `MANTIS_OWNER_TOKEN`，使用 `make mantis-hub` 构建的 CLI。

```sh
hub="$PWD/bin/mantis/mantis-hub"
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

Go CLI 默认读取当前任务代次后提交审核。自动化或重试时传入已查看的 `-expected-submission-revision` 和固定的 `-review-request-id`，以便核对原决定。

同步进程只改审批通过的对应复选框。发生源文件冲突时，保留原文件并等待修复；修复后进程继续尝试。未带 `-watch` 执行一次。OpenSpec 任务的正文与依赖从首次导入起保持稳定。更改任务范围时可建立新的任务条目或 change。`-sequential` 使同组任务顺序解锁，各组仍可并行。

## 共享文档、规则和记忆

- `put_document`、`list_documents`、`get_document` 提供版本化文档。上传和下载 JSON 的 `content` 统一为 Base64，任务级写入需要有效租约。恢复上下文返回项目、change 和任务关联的最新文档元数据，随后可按需下载版本。
- `rules-publish -id engineering -file /path/to/rules.md` 发布规则。`rules-bind -project demo -id engineering -version 1` 锁定版本，省略版本跟随最新版。`rules-get -project demo -target claude` 和 MCP `get_rules` 可选择 `codex`、`claude` 或 `cursor`。
- `memory_put`、`memory_search` 和 `memory_history` 提供项目、任务和个人记忆。搜索默认读取最新版本。Agent 可以搜索团队项目记忆和自己的私有记忆，Owner 可访问备份数据。
- Owner 可按工作目录运行 `mantis-hub backup -project demo -machine laptop-a -dir /path/to/workspace -watch 30s` 持续备份。扫描范围覆盖 `AGENTS.md`、`CLAUDE.md`、`CLAUDE.local.md`、`memory/` 下 Markdown 和 `.cursor/rules/` 中的 `.mdc`。备份 Claude 自动记忆时选择包含对应 `memory/` 子目录的父目录。
- 目标机器创建工作目录后，运行 `mantis-hub restore -project demo -machine laptop-a -dir /path/to/new-workspace -file AGENTS.md`。存在同名文件时保留原件，恢复内容写到 `.mantis-restore` 后缀文件。

Rust SDK 在 `sdk/rust/`。TypeScript SDK 在 `packages/mantis-sdk/`，Mantis Hub 接口为 `sdk.hub`，Mantis 执行平台沿用上游工作流接口，通过 `sdk.platform` 调用。

[Go 产品与技术架构](../docs/mantis/architecture.md) · [Go 开发指南](../docs/mantis/development.md) · [OpenSpec 首阶段](../openspec/changes/bootstrap-hub-task-lifecycle/tasks.md) · [验收记录](../docs/mantis/verification.md)

[通过 Mantis Runner 执行一项 Hub 任务](../docs/mantis/runner-dispatch.md)
