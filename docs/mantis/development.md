# Mantis Go 开发指南

开发指南 v1.2 · 更新于 2026 年 12 月 1 日

Mantis 包含协作任务中心与执行平台。Mantis Hub 管理 Agent 协作任务，Mantis 执行平台管理 LOOP 运行。Go MVP 提供独立 Hub、Tauri 本地版和项目级派发。自动派发必须由项目负责人启用。完整产品边界见 [Go 产品与技术架构](architecture.md)。

## 1 开发目录和运行入口

| 路径 | 负责的代码 |
| --- | --- |
| `mantis/cmd/mantis-hub/` | Hub CLI、服务启动、stdio MCP 代理与工作流派发适配 |
| `mantis/hub/` | 任务、权限、存储、HTTP、MCP、租约和审核。版本化 SQL 位于 `mantis/hub/migrations/` |
| `mantis/openspecfile/` | 工作区 Markdown 任务解析与回写 |
| `cmd/agentflow/`、`internal/` | 执行平台入口、工作流引擎和 Runner 实现 |
| `mantis/web/` | MUI 管理台。Tauri 桌面壳位于 `src-tauri/` |
| `sdk/rust/`、`packages/mantis-sdk/` | 现有 Rust 及 TypeScript HTTP 客户端。TypeScript 使用 `sdk.hub` 和 `sdk.platform` 分别访问两套 API |
| `openspec/changes/` | Hub 协作和真实 Runner 派发的变更规格、任务与验收 |

根目录与 `mantis/` 分别是独立的 Go module。根模块依赖版本以 [go.mod](../../go.mod) 为准，Hub 模块以 [mantis/go.mod](../../mantis/go.mod) 为准。MUI、SDK 和桌面构建使用各自锁文件。进入执行平台前，按上游目录约定阅读仓库规则和 AI-TDD。

### 扩展预设皮肤

在 [皮肤注册表](../../mantis/web/src/skins.ts) 添加稳定 ID、中英文名称及两种模式的调色盘。检查按钮文字、正文、次级文字在页面和面板上的对比度。预览卡和 MUI 组件使用同一份调色盘。保留已发布 ID，或在解析旧偏好时映射到替代皮肤。执行 [浏览器复验](execution-ui-migration.md#复验命令) 核对主题、导航、运行详情和可达性。

## 2 构建 打包和启动

在仓库根目录执行。安装包和独立服务的启动、Agent 配置、导入与审核操作见 [Hub 快速开始](../../mantis/README.md)。

| 命令 | 交付内容 |
| --- | --- |
| `make mantis-hub` | 构建 `bin/mantis/mantis-hub`，适合 API 和 CLI 开发 |
| `make mantis-build` | 构建 Hub、TypeScript SDK 和 MUI 前端 |
| `make mantis-execution-web` | 构建将嵌入执行平台的 MUI 前端 |
| `make build` | 构建执行平台、Runner 和内嵌的聊天与 MUI 执行界面 |
| `make mantis-package` | 生成 `bin/mantis/mantis-hub.tar.gz`，包含 Hub 与 Web 文件 |
| `make mantis-package-desktop` | 构建 Tauri 包。macOS 默认使用 app bundle，可用 `MANTIS_TAURI_FLAGS` 选择安装包目标 |
| `make mantis-install` | 构建 Hub 和 Web 文件并初始化本地数据库 |
| `make mantis-run` | 使用 `MANTIS_OWNER_TOKEN` 启动本地 Hub 和浏览器后台，默认监听 `127.0.0.1:7420` |

解压后用 `./mantis-hub --version` 核对服务版本。独立归档与桌面应用资源均包含 README、Mantis GPLv3、上游 MIT 原文及第三方声明。macOS 本地验收可用 `make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'` 构建，正式分发需要自己的签名和公证流程。

当前本地验收版本为 **0.1.0**。创建 macOS 安装映像时，把 `mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app` 和指向 `/Applications` 的链接放进独立目录，再用 `hdiutil create -volname 'Mantis 0.1.0' -srcfolder <目录> -format UDZO <输出映像>` 创建 DMG。用 `hdiutil verify` 校验映像，并从映像实际复制应用做启动验证。归档、ZIP 和 DMG 的 SHA-256 及验证条件见 [打包与验收记录](verification.md#go-mvp-当前构建打包和发布验收)。

Windows x64 的安装验收由 GitHub Actions 的 `Mantis Windows installation` 工作流执行。工作流构建 NSIS 安装包，在临时目录安装并启动桌面应用，核对原生 WebView、随包 Hub、SQL 009 升级、重启和账本校验。可在专用 Windows 测试账号下用 `python e2e/mantis/desktop-windows.py <setup.exe>` 复验同一安装包。工作流核对当次安装包的 SHA-256 后上传 JSON 验收记录。

在验收对应的源码版本检出后，可用提交 SHA 和 Windows 工作流的运行 ID 复核下载的报告。有安装包时，在命令末尾附上路径可同时校验文件字节。

```sh
MANTIS_EXPECTED_SOURCE_SHA="$SOURCE_SHA" MANTIS_EXPECTED_RUN_ID="$WINDOWS_RUN_ID" \
  python3 e2e/mantis/desktop-windows.py --verify-report mantis-windows-install.json
```

Hub 与执行平台可独立调试。需要完整工作流时按 [执行平台部署说明](../deployment.md) 启动平台和 Runner，再使用 [单项任务派发指南](runner-dispatch.md)。当前本地桌面包启动的是 Go Hub sidecar。执行平台的标准部署有自己的 MySQL 与执行环境。

### 执行平台入口发布和回退

发布前构建执行平台和桌面包，保留发布前构建的 SHA 或镜像摘要。Tauri 的「团队工作台」接收团队站点 HTTPS 地址，在独立窗口使用团队账号登录。回环团队测试地址也可使用 HTTP。本地 Hub 窗口继续通过随包安装的 sidecar 工作。

包含执行界面的平台构建默认接管核心、LOOP 和管理入口。高级操作按 [默认入口映射](execution-ui-migration.md#默认入口映射) 进入兼容页。升级应用二进制及已嵌入前端时，沿用当前平台数据库及会话配置，核对同一个运行的详情、日志和审批状态。

需要逐批启用或实时回退时，在启动服务前配置 `MANTIS_EXECUTION_ROLLOUT_FILE`。如用 Compose，挂载整个配置目录并传入容器内的文件路径。可按下面的方式打开待验收批次或恢复旧默认入口。文件替换后刷新入口，Runner 与平台服务继续运行。

```sh
# rollout 指向已配置的本机文件路径
printf '%s\n' 'core,workbench,admin' > "${rollout}.next"
mv "${rollout}.next" "$rollout"

# 回退默认入口，同时保留 /execution/ 供排查
printf '%s\n' 'legacy' > "${rollout}.next"
mv "${rollout}.next" "$rollout"
```

新版默认模板加载独立客户端路由和当前 MUI 资源。部署健康检查使用 `/api/health`。打包许可和发布验证见 [验收记录](verification.md)。

## 3 数据库初始化 升级和核对

```sh
db="$PWD/bin/mantis/data/mantis.db"
make mantis-db-init MANTIS_DB="$db"
make -s mantis-db-status MANTIS_DB="$db"
```

初始化可以重复运行。已有数据库可在 Hub 停止写入且已保存一致备份后执行 `make mantis-db-upgrade MANTIS_DB="$db"`。正常启动时 Hub 会自动执行同一版本校验和迁移逻辑。在校验和迁移成功后才开始监听。检测到数据库版本超前、审计记录不符或 SQL 执行失败时，进程退出。

`db-status` 读取当前版本、目标版本和审计历史。核对 `schema_migrations` 中的版本、SQL 文件名、SHA-256、记录时间和来源。已验证的历史版本以 `legacy` 补录，新执行的版本以 `applied` 记录。升级 SQL、版本及成功记录在同一个 SQLite 事务提交。当前 SQLite 目录到 **SQL 060**，已实测从 SQL 009 升级，确认原数据与历史账本可读。已发布的 SQL 保留原字节，后续用新序号递增。 [SQL 060 安装与升级](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-060-macos-安装与-postgresql-验收夹具复验)

升级验证至少覆盖空库、重复初始化、上一版数据保留、篡改历史、失败事务回滚。部署备份应覆盖数据库与对应文件。优先在隔离目录演练恢复，核对版本、凭证、任务和文件引用，再切换服务。执行平台继续遵循自己的 SQL 迁移与发布流程。PostgreSQL 适配器已通过 SQL 058 至 059 升级、分权备份、恢复与网桥容量复验。物理双机容量仍须按部署拓扑验收。 [数据库支持范围](architecture.md#支持范围与升级路径)

### 恢复演练

使用 SQLite 的备份命令获取一致性副本。恢复文件必须是私有常规文件，Hub 启动前会核对权限。示例在独立目录演练：

```sh
umask 077
source_db="/path/to/running-hub/mantis.db"
restore_dir="$(mktemp -d)"
(
  cd "$restore_dir"
  sqlite3 "$source_db" '.backup restored.sqlite'
  chmod 600 restored.sqlite
  sqlite3 restored.sqlite 'PRAGMA integrity_check;'
)
make -s mantis-db-status MANTIS_DB="$restore_dir/restored.sqlite"
```

在隔离回环端口启动副本，验证项目访问、已审核任务、派发关联及文档内容。在相同权限模型下提供独立保管的 Owner 凭证。核对 SQLite 内保存的文档和备份文件版本，如部署另有外部文件引用，与数据库备份一起核对内容和访问条件。

## 4 开发验证与验收证据

在仓库根目录从隔离工作区执行。以下命令覆盖本轮常用的验证边界。

```sh
openspec validate bootstrap-hub-task-lifecycle --strict
openspec validate dispatch-hub-task-to-runner --strict
openspec validate complete-mantis-go-mvp --strict
openspec validate migrate-mantis-execution-ui-to-mui --strict
(cd mantis && go test -race -count=1 ./... && go vet ./...)
cargo fmt --manifest-path sdk/rust/Cargo.toml --check
cargo test --locked --manifest-path sdk/rust/Cargo.toml
cargo clippy --locked --manifest-path sdk/rust/Cargo.toml --all-targets -- -D warnings
npm --prefix packages/mantis-sdk test
```

变更编译依赖后按各包更新锁文件。修改执行平台 API 或 Runner 时，按 [派发验收命令](runner-dispatch.md#repeat-the-integration-acceptance) 运行真实 Runner 测试。修改 Hub schema 时执行真实临时库的初始化、升级和状态检查。修改 Web 或桌面时，在浏览器或安装后的应用中运行实际流程。历史验收、计时配置、适用范围和已知基线问题见 [验收记录](verification.md)。

SDK 协议验收复用真实 Runner 测试。准备好 TypeScript SDK 依赖及 Rust 工具链后，从根目录运行以下命令。测试生成隔离的项目、Hub 凭证、过期凭证和派发记录，同时运行两套 SDK 的 HTTP 验收。

```sh
make mantis-build
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_SDK_CONTRACT=1 \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
```

ZYMI HTTP 试点使用同一验收入口。先构建含 004 至 006 号迁移的 `zymi-workspace`，并准备名称以 `mantis_pilot_` 开头的空本机 PostgreSQL 数据库。测试通过本地 Console 会话夹具注入身份，实际启动 ZYMI 服务、Go Hub、执行平台和 Runner。测试会在数据库中保留样本与迁移记录。

```sh
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" \
MANTIS_ZYMI_WORKSPACE_BIN="/path/to/zymi-workspace" \
MANTIS_ZYMI_TEST_DB="postgresql://127.0.0.1:5432/mantis_pilot_example" \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
```

正式测试验收同时设置 `MANTIS_ZYMI_WORKSPACE_RUNNER_BIN` 和 `MANTIS_ZYMI_PLAYWRIGHT_SCRIPT`，分别指向 ZYMI Runner 与 Console 的 `workspace-web-smoke.mjs`。可通过 `MANTIS_ZYMI_CHROMIUM` 指定 Chrome 或 Chromium。再设置 `MANTIS_ZYMI_CONSOLE_COMPONENT` 指向 Console 的 `workspace-runs.vue`，即可验证运行详情与负责人审批。脚本使用 Console 已安装的 Vite、Vue、Element Plus 和 Playwright。

### 双机发布复验

使用当前构建的 CLI，连接已经配置主机信任和 SSH 登录的第二台机器。两台机器需能运行同一份验收二进制。脚本核对两机身份和二进制 SHA-256，在本机回环启动独立 Hub，并通过 SSH 加密转发让远端 MCP 进程访问同一 Hub。测试使用临时数据库、项目和凭证，正常退出后清理测试目录与转发。

```sh
node e2e/mantis/hub-collaboration.mjs /path/to/mantis-hub tester@peer-host
```

用 `--local` 替代 SSH 目标可以彩排。输出 `scope` 为 `same-host` 时，只记录本机验收。SSH 模式拒绝与本机相同的机器身份。两种模式均使用 20 秒租约、1 秒回收扫描和 5 秒 stdio 心跳。

SSH 默认使用批处理模式。环境已配置标准 `SSH_ASKPASS` 凭证提供器时，可设置 `SSH_ASKPASS_REQUIRE=force` 完成一次交互认证。验收入口使用已信任的主机密钥，并通过同一个 SSH 连接完成剩余传输。

1. 导入一份含 `1.1`、依赖 `1.1` 的 `1.2` 和独立 `2.1` 的测试 `tasks.md`。两机并发运行 MCP `next_task`，应分别领取 `1.1` 和 `2.1`。
2. 持有 `1.1` 的进程写快照、上传两版文档后退出。另一机依靠续租保有 `2.1`，在租约回收后领到 `1.1` 的新代次，能读取快照、回收说明和两版文档。对照旧租约写入返回 409 `LEASE_LOST`。
3. 第二台机器提交 `1.1` 待审核。Owner 针对本轮提交批准，由保有原始工作区的一端执行 `sync`。`git diff -- tasks.md` 应只显示 `1.1` 从 `[ ]` 变为 `[x]`。
4. 让一台机器运行 `backup -watch` 备份测试文件。在另一台机器执行 `restore`，比较源文件与恢复件的 SHA-256。预先创建同名文件以检验冲突副本，并检查日志中的测试凭证和敏感字段。

成功时，脚本输出包含配置、接手耗时、审核代次、Git diff、恢复哈希和作用域的 JSON。将实际双机结果更新到 [验收记录](verification.md) 及 OpenSpec 第 2.9、7.1、7.5 项。历史双机验收基线和当前构建分别记录。[验收脚本](../../e2e/mantis/hub-collaboration.mjs) · [CLI 与 MCP 命令](../../mantis/README.md)

## 5 下一阶段实施顺序

以 [OpenSpec MVP 开发任务](../../openspec/changes/complete-mantis-go-mvp/tasks.md) 的分组和验收前置为执行清单。下表包含 MVP 及后续方向。

| 里程碑 | 研发任务 | 可验收结果 |
| --- | --- | --- |
| A MVP 双机签收 | 两台独立 Apple Silicon Mac 已用同一归档通过发布验收。后续构建可复用此入口 | 已核对唯一认领、旧租约 409、最新快照、第 2 代审批、`tasks.md` diff 和五项恢复哈希 |
| B ZYMI 目标环境 | 将已在隔离环境验证的项目 HTTP 绑定接入目标环境。用真实 Console 身份和项目成员验证 | 原任务关联运行及取证，固定候选修订产生正式测试证据，最终签收留在 ZYMI |
| C Hub PostgreSQL | 提取以业务事务为单位的存储边界，补 PostgreSQL 驱动、独立 SQL 迁移与双后端契约测试。建立迁移、备份和恢复记录 | 两个后端验证并发领单、租约拒写、交接原子性、事件与版本审计。演练从 SQLite 切换并核对完整性 |
| D 团队统一入口 | 对接登录和项目映射，依 [执行平台 MUI 迁移计划](execution-ui-migration.md) 分批迁移页面。多租户与资源配额单独验收 | 用户通过统一入口访问授权项目、任务和运行。测试查询、订阅、产物和执行资源的隔离 |

更新外部 API 时保留调用方已使用的字段和错误码。在新增或变更行为前创建对应 OpenSpec change，以场景表达预期、故障和退出条件。运行测试后再记录已验收项。Mantis 品牌、Hub 业务和上游同步按 [架构中的命名约定](architecture.md#上游基线与品牌) 识别。

## 6 单机单进程预研

本地默认交付 Tauri 与 Go Hub sidecar。如果交付明确要求应用宿主与 Hub 同进程，再验证 cgo 路径。先把 Go Hub 的装配从 CLI 中分出可调用入口，封装有版本的 C ABI。宿主负责启动、停止和路由，Go 侧管理任务、数据库和租约。

预研以单个本地任务流程为范围，验证初始化、迁移、调用和正常关闭，明确错误码、缓冲区分配与释放、并发限制、线程阻塞和应用崩溃行为。分别验证目标平台的链接、签名或发布包。现有 HTTP API 作为外部 Agent 与远端部署的兼容入口。Runner 与沙箱仍由执行平台部署。

[Go 的 C 共享库与静态归档](https://pkg.go.dev/cmd/go#hdr-Build_modes)
