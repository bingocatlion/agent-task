# Mantis 团队部署包

在源码仓库根目录运行 `make mantis-team-package` 生成 `bin/mantis/mantis-team.tar.gz`。归档包含团队门户、Go Hub、执行服务、Runner 和审批 MCP 工具。门户静态资源在 `web/`，Hub 单独提供的看板资源在 `hub-web/`。执行服务自带执行工作台和聊天资源。用 `version.json` 核对目标平台与构建修订。

```sh
tar -xzf mantis-team.tar.gz
cd mantis-team
shasum -a 256 -c SHA256SUMS
```

团队门户使用子路径时，知识源 OAuth 的 `LOOPFORGE_PUBLIC_BASE_URL` 应包含完整的公开地址和门户前缀，例如 `https://mantis.example.com/team/mantis`。工蜂的回调地址在同一前缀下使用 `/api/auth/gongfeng/callback`。提供方回跳与完成页均通过团队门户。

## 数据库支持矩阵

Hub 与执行服务各自管理连接、迁移历史和恢复。MySQL 和 PostgreSQL 团队执行路径均使用独立的 Hub SQLite 文件完成发行包联验。MongoDB 和 ScyllaDB 的专项结果按下表记录适用拓扑。

| 部署方式 | Hub 与执行存储 | 已核验版本和拓扑 | 实测合同及恢复 |
| --- | --- | --- | --- |
| 本地 Tauri | 两个独立 SQLite 文件 | macOS arm64 安装包，Hub SQL 062、执行 SQL 001 | 无 Docker 冷启动。真实 Runner、审批、Hub 回写与重启恢复。Hub 从旧版本恢复原任务。执行 SQLite 的在线快照恢复原运行、审批事件和产物。 |
| 团队 Web | SQLite Hub 与 MySQL 执行库 | 原生单实例 MySQL 8.4.13，执行 SQL 002 | 旧版项目、运行、审批、派发、Runner 租约及产物。历史备份升级、DDL 中断后续跑、逻辑恢复和迁移审计。 |
| 团队 Web | SQLite Hub 与 PostgreSQL 执行库 | 原生单实例 PostgreSQL 16.15，TLS `verify-full`，执行 SQL 003 | 初始化与并发写入、Runner 接力、网页审批、产物和 Hub 回写。迁移、运行与备份角色分离。历史备份在空目标重放并核对原运行。 |
| 专项执行库 | MongoDB 执行库 | MongoDB 7.0.34。单机 TLS 三投票节点验证 v17 写入容量。隔离副本集验证 v22 到 v23 的审计、索引和历史读取。 | 真实 Runner 审批退回、Hub 回写、需求删除及固定 Runner 定时派发联验通过。v21 项目调度已在团队 Web 和真实 WKWebView 验证管理操作。两轮各 100 项、并发 20 的新派发服务端 p95 为 90.089 ms 和 87.378 ms，重放均低于 100 ms。跨物理机容量与完整报表继续验收。[容量回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-execution-rf3-controlled-abba-receipt.json) · [退回回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-fixed-gate-rejection-http-receipt.json) · [v19 删除回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v19-issue-deletion-receipt.json) · [v20 定时派发回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v20-project-issue-calendar-receipt.json) · [v21 双端回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v21-tauri-wkwebview-schedule-verification-receipt.json) · [v23 读取与升级回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-business-evidence-verification-receipt.json) |
| 专项执行库 | ScyllaDB 执行库 | ScyllaDB 2025.1.17 的容量样本使用 v16 目录及单机 TLS 三副本。正式回切专项使用 ScyllaDB 2026.2.12 TLS 单节点、专用 v29 目录及两套独立 MySQL 8.4.13。 | 两轮各 100 项、并发 20 的新派发服务端 p95 为 76.433 ms 和 89.360 ms，重放均低于 100 ms。v29 已验证两套 MySQL 保持停写时由普通 API 与 Worker 接管，真实 Runner 执行、审批、双进程重启和原历史查询通过。跨物理机容量和通用工作流继续验收。[容量回执](../../openspec/changes/port-execution-storage-and-sdk/scylladb-execution-middle-authority-capacity-receipt.json) · [容量复测](../../openspec/changes/port-execution-storage-and-sdk/scylladb-execution-middle-authority-capacity-repeat-receipt.json) · [三库回切回执](../../openspec/changes/port-execution-storage-and-sdk/scylladb-worker-workload-v28-live-receipt.json) |

团队发布容量按 OpenSpec 7.5 使用同一候选团队归档的 Hub 与 PostgreSQL 单独验收。执行库切换和跨引擎迁移按各自的写入冻结与对账流程执行。

## Hub 发布容量验收

使用授权的远程验收机和独立 PostgreSQL 测试库。准备同一候选团队归档的 `mantis-hub` 和 `hub-web/`，用归档内的 `SHA256SUMS` 核对二进制及页面资源。按 `version.json` 的 `sourceRevision` 检出构建修订，从源码仓库根目录运行以下命令。`sourceModified` 为 `true` 时使用原构建的源码快照。以下例子使用已约定的 Docker 网桥拓扑，两个 Hub 位于独立网络命名空间，PostgreSQL 连接使用 TLS `verify-full`。远程夹具需要 PostgreSQL 16 客户端及服务端工具、Docker、已经缓存的 `node:22-bookworm-slim`、`e2e` 依赖及 Playwright Chromium。

GitHub Actions 的候选发布容量工作流支持 `codex/mantis-release-capacity/**` 分支触发。工作流从该次提交构建完整 Linux 团队包，验证归档后使用包内 Hub 与页面运行同一夹具。检查结束时保存提交、归档摘要、脱敏输出及生成的容量报告。手动运行入口需要工作流先登记在默认分支。[工作流](../../.github/workflows/mantis-team-release-capacity.yml) · [GitHub 分支触发说明](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax) · [GitHub 手动运行说明](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)

```sh
export MANTIS_CAPACITY_PREBUILT_BINARY=/path/to/mantis-team/mantis-hub
export MANTIS_CAPACITY_WEB_DIR=/path/to/mantis-team/hub-web
export MANTIS_EXPECTED_BINARY_SHA256="$(awk '$2 == "mantis-hub" {print $1}' /path/to/mantis-team/SHA256SUMS)"
export MANTIS_CAPACITY_REPORT=/path/to/new-capacity-report.json
MANTIS_CAPACITY_POSTGRES_POOL_MAX_CONNS=4 \
MANTIS_CAPACITY_POSTGRES_POOL_TIMING=1 \
MANTIS_CAPACITY_POSTGRES_CLAIM_TIMING=1 \
MANTIS_CAPACITY_POSTGRES_HEARTBEAT_TIMING=1 \
  bash e2e/mantis/postgres-docker-capacity.sh
bash scripts/verify-mantis-postgres-capacity.sh --postgres-docker --release-timing "$MANTIS_CAPACITY_REPORT"
```

20 个 Agent 在 1 万任务夹具中执行 1,280 笔标准写入。报告核对所有提交、两端各 160 份交接回执在对端原样重放和两个看板。整体与每个 Hub 的服务端写入 p95 均须小于 100 ms，两端看板首屏 p95 均须小于 500 ms。

Linux amd64 候选 `4732f424` 已在 PostgreSQL 16.16 Docker 网桥拓扑通过发布容量门槛。1,280 笔写入均通过，整体服务端 p95 为 53.989 ms，两个 Hub 分别为 54.251 ms 和 52.646 ms。客户端往返 p95 为 56.7 ms。 [CI 验收记录](https://github.com/bingocatlion/agent-task/actions/runs/49494789681/job/152369964084)。

`hub-processing-v1` 的服务端样本覆盖鉴权、业务与数据库处理和 JSON 回执编码。读取请求体的耗时和客户端往返各自登记。服务端计时在写出响应前结束。连接获取可能发生在鉴权或数据库事务内部，各段用于定位瓶颈。物理双机、三机和 Docker 网桥各自使用对应拓扑校验。

## 执行服务与 Runner

先在 MySQL 创建独立的执行库。通过受保护的环境变量 `AGENTFLOW_MYSQL_DSN` 提供连接信息。运行安装或升级时使用具备 DDL 权限的连接。已有库升级前先备份并停止执行服务。

```sh
./mantis-execution -db-driver mysql -db-action status
./mantis-execution -db-driver mysql -db-action init     # 新库
./mantis-execution -db-driver mysql -db-action upgrade  # 已有库
```

状态输出包含版本、SQL 文件名、SHA-256 和每次安装尝试的批次与状态。从当前空库初始化时，安装器先建立执行平台表，再执行发布 SQL。已有版本 001 的兼容生成列和版本 042 的兼容产物列可直接登记。两者分别对应执行发行版的 SQL 版本 1 和 2。其他历史数据迁移仍按源版本与目标版本选择 `deploy/mysql/migrations/` 中的脚本。

MySQL DDL 会独立提交。若升级进程中断，先运行 `status` 核对未完成批次，再运行 `upgrade`。升级会识别已经生效的 DDL，从下一条尚未生效的语句继续。遇到摘要不符、无法识别的版本或与已成功登记的 schema 不一致时，根据备份和审计结果恢复。

可用下列只读查询定位 `run_telemetry.adapter`、`run_logs.level` 和 `run_artifacts.content` 的物理状态。前两列为存储生成列，供分析和运行筛选使用。产物列支持 `MEDIUMTEXT` 以及既有的 `LONGTEXT`。

```sql
SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, EXTRA
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = DATABASE()
  AND (TABLE_NAME, COLUMN_NAME) IN
    (('run_telemetry', 'adapter'), ('run_logs', 'level'), ('run_artifacts', 'content'));
```

服务环境提供 `AGENTFLOW_MYSQL_DSN`、`AGENTFLOW_SESSION_SECRET` 和 Runner 登记所用的 `AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN`。执行服务在监听端口前校验迁移记录、必要表列、生成列和索引。SQLite 环境使用同一组命令并指定 `-db-driver sqlite -sqlite-path <文件>`。

```sh
AGENTFLOW_AUTH_REQUIRED=true ./mantis-execution -db-driver mysql -role all -addr 127.0.0.1:8080
```

对于团队 MySQL 联调，使用项目成员的执行 API Token 配置 Hub 的执行凭证。该成员可在执行工作台生成一次性 Runner 接入码，并将注册后的 Runner 共享给实际执行项目。复验旧库兼容时，从对应源码仓库的根目录运行 [门户验收脚本](../../e2e/mantis/portal-browser.py) 的 `--dispatch-links`，通过 `MANTIS_PORTAL_TEST_MYSQL_DSN` 使用全新的本机 `mantis_test_*` 库。通过 `MANTIS_PORTAL_TEST_LEGACY_EXECUTION` 指向旧版二进制，可在升级前创建历史审批、分页记录和可重放的派发键。

### PostgreSQL 执行库

创建独立的空数据库和三个登录角色。迁移角色拥有这个数据库及其中的执行 schema。运行角色只读迁移账本，按业务操作读写执行表。备份角色只读。运行与备份角色无需成为迁移角色的成员。执行库由安装器建立 `mantis_execution` schema。Hub 可以连接同一个 PostgreSQL 集群中的另一数据库，并继续使用 Hub 自己的 DSN、角色和迁移记录。

通过服务管理器或受保护的 libpq service 配置提供连接参数。执行运行账号使用 `MANTIS_EXECUTION_POSTGRES_DSN`。安装或升级命令使用 `MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN`。连接必须用 `sslmode=verify-full` 并配置受信 CA。以下命令使用分别配置好的 `mantis_execution_migrate`、`mantis_execution_app` 和 `mantis_execution_backup` 连接名。替换 `-v` 后的角色名，使其与实际角色相符。

```sh
MANTIS_EXECUTION_POSTGRES_MIGRATION_DSN='service=mantis_execution_migrate' \
  ./mantis-execution -db-driver postgres -db-action init

PGSERVICE=mantis_execution_migrate psql -X \
  -v runtime_role=mantis_execution_app -v backup_role=mantis_execution_backup \
  -f deploy/execution/postgres/roles.sql

MANTIS_EXECUTION_POSTGRES_DSN='service=mantis_execution_app' \
  ./mantis-execution -db-driver postgres -db-action status

MANTIS_EXECUTION_POSTGRES_DSN='service=mantis_execution_app' \
  ./mantis-execution -db-driver postgres -role all -addr 127.0.0.1:8080
```

首次发布包含三个 SQL 版本。状态命令返回文件名、摘要、批次和应用时间。启动在就绪前检查账本、表、列类型、主键、索引和运行账号权限。团队服务暂停后，用迁移角色运行 `-db-action upgrade`，再重新应用角色授权并检查 `status`。发布 SQL 与账本在同一事务提交。中断后先查版本，再重跑显式升级命令。

备份前保存运行所需的外部文件、配置和加密密钥。数据库备份只包含执行 schema。使用 `pg_restore` 把它恢复到由迁移角色拥有的另一个空数据库，随后在目标库重新应用角色授权。让运行账号对目标库执行 `status`，再核对运行与派发键、审批和产物引用。[PostgreSQL 16 备份文档](https://www.postgresql.org/docs/16/app-pgdump.html)

```sh
PGSERVICE=mantis_execution_backup pg_dump --schema=mantis_execution \
  --format=custom --file execution.dump

PGSERVICE=mantis_execution_restore pg_restore --single-transaction \
  --exit-on-error --no-owner --no-acl execution.dump
```

### MongoDB 执行启动与目录管理

为执行工作台配置独立的 MongoDB 数据库。通过 `MANTIS_EXECUTION_MONGODB_DATABASE` 指定库名。若 URI 包含数据库路径，路径必须与该名称相同。认证库通过 URI 的 `authSource` 指定。若执行库和 Hub 同名，两端 URI 必须显式指定不同的副本集名称。库内若已有 Hub 或其他应用的集合，目录管理命令会拒绝操作。

`status` 使用 `MANTIS_EXECUTION_MONGODB_URI`，只读取副本集和目录。`init`、`upgrade` 使用 `MANTIS_EXECUTION_MONGODB_MIGRATION_URI`。把连接串配置在受保护的环境中。远程连接使用能校验服务器证书与主机名的 TLS。明文仅用于成员地址均为环回的本地副本集。

```sh
./mantis-execution -db-driver mongodb -db-action status
./mantis-execution -db-driver mongodb -db-action init
./mantis-execution -db-driver mongodb -db-action upgrade
```

也可在仓库中使用 `make mantis-execution-db-status MANTIS_EXECUTION_DB_DRIVER=mongodb`。初始化和升级对应 `mantis-execution-db-init` 与 `mantis-execution-db-upgrade`，使用相同驱动参数。

`init` 用于空库，`upgrade` 要求已有执行版本。状态 JSON 返回已核验的版本、目标版本、已应用和待应用的清单、SHA-256 及登记时间。中断后先核对状态，再重跑对应命令。摘要或索引审计失败时，命令返回失败并保留已核验的历史前缀。

升级已有目录时，在停写后用候选包的 `status` 保存升级前回执，再用迁移连接执行 `upgrade`。最后换回运行连接，以 `status` 核对待应用清单已清空、实际版本等于目标版本、原清单的摘要与登记时间一致。v23 新增 `execution_project_run_history` 索引，无需重写运行记录。已签发的离线迁移回执绑定原目录，沿该批次的专用迁移指南核对后再决定升级时机。 [v23 实库证据](../../openspec/changes/port-execution-storage-and-sdk/mongodb-business-evidence-verification-receipt.json)

MongoDB v25 可通过 `/api/insights/v1/sources` 管理项目外部执行数据源，并用来源凭证向 `/api/insights/v1/ingest` 提交终态执行统计。创建返回的来源凭证只在创建响应展示。撤销阻止后续提交，既有历史仍供项目统计。先核对反向迁移覆盖范围，现有 MySQL 逆向导出遇到非空的外部来源或执行集合会拒绝继续。 [v25 实库证据](../../openspec/changes/port-execution-storage-and-sdk/mongodb-business-evidence-verification-receipt.json)

目录通过审计后，可用运行连接和 `AGENTFLOW_SESSION_SECRET` 启动固定 Runner 模式。服务在绑定监听端口前核对副本集、迁移记录和索引。缺少版本时根据日志使用迁移连接运行 `init` 或 `upgrade`。执行状态、账户、工作区和 Runner 任务使用选定的 MongoDB 数据库。

```sh
./mantis-execution -db-driver mongodb -role all -addr 127.0.0.1:8080
```

`all` 提供执行 API 并启动 Worker。分离部署时，`api` 进程接收会话和 Runner 连接，`worker` 进程使用同一执行库。为 Worker 配置 `AGENTFLOW_API_URL`。需要向 Worker 发送即时控制时，两端使用相同的 `AGENTFLOW_CONTROL_TOKEN`，并通过 `AGENTFLOW_CONTROL_URL` 指定 API 可达的 Worker 地址。子进程仍使用数据库租约确认实际执行权。

通过执行工作台生成 Runner 绑定码，为已绑定的机器授予项目执行权限。固定模式支持指定 Runner 的派发、脚本运行、人工审批、运行详情和产物。未迁移的执行能力返回明确状态。MongoDB 版本的队列、工作区、Hub 回写和正式启动验收见 [交付计划](../../openspec/changes/port-execution-storage-and-sdk/delivery-plan.md)。

#### 固定 Runner 的工作区恢复

多个 API 实例读取同一个 MongoDB 执行目录。Runner 与某一个实例保持控制连接时，其他实例可将 `AGENTFLOW_RUNNER_WORKSPACE_PEER_URL` 配成该实例的 HTTP 或 HTTPS 源地址。两个实例使用一致的 `AGENTFLOW_CONTROL_TOKEN`。请求优先使用本地 Runner 连接，缺少本地连接时才转发到配置的单个节点。

已保存检查点的运行可以通过 `POST /api/runs/:id/workspace/restore` 恢复。发送 `Prefer: respond-async` 后，可通过任一 API 查询同路径的 GET 结果。恢复开始后返回 `202`，Runner 确认恢复及绑定后状态为 `ready`。工作区文件和目录沿用原运行的项目读权限。恢复的工作区进入空闲保留期，可继续查看原文件。

#### 项目 Runner 自动分配

将 MongoDB 执行目录显式升级到 v16，再通过 `status` 核对迁移记录和项目队列索引。在执行工作台启动项目工作流时，Runner 选项支持「项目自动分配」。从 Hub 派发时，Owner 在项目派发绑定中选择「项目自动分配」，或为 `mantis-hub dispatch-bind` 指定 `-runner project-auto`。需要指定机器时使用实际 Runner ID。

Worker 从项目内在线、已获授权且能力匹配的 Runner 中选择空余名额。机器全部占满或暂时下线时，任务保留原派发键和队列位置。较早指定到同一台机器的可执行任务保持优先。首次执行租约生效后，运行保留选定的 Runner 和工作区。可在执行工作台查看运行状态，在 Hub 查看同一任务的执行结果和审核状态。

#### 子 LOOP 与父工作区

MongoDB 执行目录 v17 记录子运行和父节点尝试的关联。切换到此版本前，使用迁移连接执行 `-db-action upgrade`，再用运行连接执行 `status` 核对版本。部署多个执行进程时，API 和 Worker 使用同一执行目录。

在 LOOP 设计器添加子 LOOP 节点并选择项目可用的工作流。子运行使用父运行的 Runner 和工作区。审批人在父运行的节点中打开子运行，可从子运行返回原节点。子运行成功后，父流程接收声明的产物并继续。由 Hub 派发时，仍在原 Hub 任务查看父运行的最终结果和审核状态。

#### 需求派发目录 v18

使用 v18 候选执行服务时，先通过迁移连接执行 `-db-action upgrade`，再通过运行连接执行 `-db-action status`。核对旧目录记录和摘要仍在，目标版本为 18，待应用清单为空。v18 为需求请求键、首次派发和 Task、Run 对应关系增加物理约束。需求派发存储已通过同键重放、写权限撤销、原记录保留与事务回滚验证。[目录和存储回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v18-issue-dispatch-storage-receipt.json)

项目写入人在需求详情选择「启动 LOOP」和已授权的固定 Runner。首次提交已进入执行库但网页未收到响应时，可刷新需求并恢复上次派发回执。原请求重载后仍关联同一 Task 和 Run。具有项目读权限的成员可在需求和关联运行之间切换。运行完成并通过节点审批后，当前关联 Task 进入已完成，需求进入待审核。同键重放仍恢复原派发回执。[打包工作台与真实 Runner 回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v18-manual-issue-dispatch-receipt.json) · [Task 与需求状态回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v18-issue-task-progress-receipt.json)

部署使用 `-role=worker` 或包含 Worker 的组合角色时，后台按页修复现有 v18 库中与终态 Run 不一致的历史 Task 进度。该进程依照原 Run、Task 和需求项目核对身份，每页扫描受限。单独启动 API 时，运行对账由已部署的 Worker 完成。真库重启联验确认独立 API 可在回填后读回原需求待审核，原 Run 修订及派发回执保持原值。[历史 Task 进度回填回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v18-issue-task-history-reconciliation-receipt.json)

需求关联执行已结算后，项目写入人可在原需求关闭或重新打开。关闭遇到仍活跃的关联执行时返回冲突。重新打开后仍可读原 Task 和 Run。由外部跟踪器关闭的需求需在跟踪器处理。[需求关闭与重开回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v18-issue-closure-receipt.json)

#### 需求删除目录 v19

升级前停止连接到这个执行目录的 API 和 Worker。使用迁移账号运行 `-db-driver mongodb -db-action upgrade`，再通过运行账号执行 `status`，核对版本为 19、待应用清单为空及原迁移记录。目录仍有活跃执行实例时，升级会被拒绝。

有执行历史的需求需要项目写入人确认强制删除。等待原 Runner 的工作区清理回执时，页面保留删除进度。可以从原需求继续删除，重试使用原参数。原项目归属或清理无法核对的运行会阻止删除。[需求删除回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v19-issue-deletion-receipt.json)

#### 项目需求定时派发 v20

升级前停止连接到该目录的 API 和 Worker，通过迁移账号显式执行 `-db-driver mongodb -db-action upgrade`，随后通过运行账号执行 `status` 核对发行二进制的目标版本已应用、待应用清单为空。需求日历从目录 v20 开始提供。跨版本升级时，服务会先检查待应用清单中的停机要求。

项目写入人可用 `PUT /api/projects/{id}/issue-schedules/{scheduleId}` 创建和修改计划。配置包含当前项目的需求、已发布 LOOP、指定 Runner、Cron 表达式及版本号。首次创建用版本 0。Cron 以北京时间、分钟粒度计算。项目成员可从 `GET /api/projects/{id}/issue-schedules/{scheduleId}/occurrences` 读取原 Task 和 Run 的触发回执。已经派发过的需求在后续触发中记为跳过。修改和禁用前先读取当前版本。通用调度管理界面和其他调度类型继续按 4.1 接入。[项目需求定时派发回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-v20-project-issue-calendar-receipt.json)

#### 项目定时触发 v21 候选

候选版安装 v21 前须停止所有连接该执行库的 API 和 Worker。升级后通过 `status` 核对保留的旧版本及新目录记录，待应用清单应为空。以同一候选发行启动 API 和 Worker。

启用该能力时，`/api/capabilities` 返回 `projectSchedulesEnabled: true`。计划引用项目内已发布的 LOOP 和共享 Runner，Cron 沿用北京时间及分钟粒度。触发时最多派发一条本项目待处理需求。成员可查阅原触发的 Task、Run 或跳过原因。现有的按需求定时入口继续可用。真实副本集升级、双 Worker 去重、两 API 审批和原工作区清理都已通过。Web 和 Tauri 管理入口仍需独立验收。

#### 固定 Runner 的 Git HTTPS 检出

先将独立执行目录升级到当前版本，并将 Runner 升级到 0.13.3 或更新版本。Runner 主机的 `git help --config` 需列出 `http.curloptResolve`，以便将域名绑定到已校验地址。由项目 Owner 或平台管理员保存 HTTPS 克隆地址及默认分支，再绑定到项目设置。派发时会冻结这次检出使用的仓库和分支。重发同一派发键会取回原运行。

私有仓库使用派发账户在个人设置中保存的 Git HTTPS 凭据。执行 API 副本共享 `AGENTFLOW_CREDENTIAL_KEYS`。配置内网 Git 时，平台管理员为该 HTTPS 主机和端口登记 Runner 可达的地址。Runner 自己校验证书和主机名。自建 CA 应在 Runner 主机的 Git 信任配置中登记。

检出使用任务自己的工作区和本地工作分支。当前固定 Runner 路径的 Git 能力覆盖 HTTPS 检出。推送、合并请求、SSH 和个人 OAuth 各按原计划接入。

#### 固定 Runner 的工作流通知

执行库升级到当前版本后，`all` 或 `worker` 进程从同一库处理通知。如果配置了 `AGENTFLOW_BOT_WORKERS_ENABLED=false`，进程暂停接收和发送通知。API 副本读取同一项目的通知记录。配置和 Worker 副本共享 `AGENTFLOW_CREDENTIAL_KEYS`，通过 `AGENTFLOW_PUBLIC_URL` 设置通知中返回原运行的地址。

在通知机器人中配置钉钉或飞书应用，为已完成企业确认和试发核验的成员选择接收人。然后在 LOOP 编辑器绑定机器人，保存并发布。发送前会复查绑定、凭据版本和项目归属。回执状态区分渠道受理、明确未送达和结果未知。结果未知时让项目管理员核实接收人是否收到，再对原记录作确认。

#### 绑定新的通知接收人

执行库完成 v15 升级后，在机器人设置中启用账号绑定。Stream 由 Worker 主动连接钉钉或飞书。`AGENTFLOW_PUBLIC_URL` 用于生成成员可打开的 Mantis 绑定链接。同一局域网的成员可以使用可达的内部地址。多个 Worker 使用同一执行库时，以接收租约确认当前实例。

1. 成员在钉钉或飞书的机器人单聊发送「绑定账号」。企业首次接入时按机器人页的当前状态核对归属。
2. 成员打开收到的链接，登录自己的 Mantis 账号，将浏览器显示的确认指令发回原单聊。
3. 管理员在机器人「目标会话」中试发。这次发送获得渠道回执后，才能在机器人设置选择该接收人。

成员可在「我的通知账号」解除绑定，也可从原单聊发送「解除绑定」。已绑定成员、凭据版本和项目权限会在发出工作流通知前再次检查。钉钉与飞书的接收当前覆盖账号绑定。对话执行、企业微信和模型生成的通知报告仍按原计划接入。

### ScyllaDB 执行目录管理

ScyllaDB 执行库使用单独的 keyspace。先使用集群管理员预建 keyspace，并根据目标拓扑设置写入数据中心和副本因子。当前验收配置使用 `NetworkTopologyStrategy`、`durable_writes` 和 vnodes。以下 CQL 仅用于本机单节点测试。 [ScyllaDB CQL 数据定义](https://docs.scylladb.com/manual/stable/cql/ddl.html)

```sql
CREATE KEYSPACE mantis_execution_check
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
AND durable_writes = true AND tablets = {'enabled': false};
```

设置 `MANTIS_EXECUTION_SCYLLADB_HOSTS`、`MANTIS_EXECUTION_SCYLLADB_PORT`、`MANTIS_EXECUTION_SCYLLADB_DATACENTER` 和 `MANTIS_EXECUTION_SCYLLADB_KEYSPACE`。团队环境用 `MANTIS_EXECUTION_SCYLLADB_TLS_SERVER_NAME` 校验证书名称，自签 CA 可用 `MANTIS_EXECUTION_SCYLLADB_CA_FILE` 指定。`MANTIS_EXECUTION_SCYLLADB_DEVELOPMENT=true` 仅适用于监听回环地址的隔离测试实例。

`status` 使用 `MANTIS_EXECUTION_SCYLLADB_USERNAME` 和 `MANTIS_EXECUTION_SCYLLADB_PASSWORD`。`init` 与 `upgrade` 使用 `MANTIS_EXECUTION_SCYLLADB_MIGRATION_USERNAME` 和 `MANTIS_EXECUTION_SCYLLADB_MIGRATION_PASSWORD`。连接信息应配置在服务环境中。

```sh
make mantis-execution-db-status MANTIS_EXECUTION_DB_DRIVER=scylladb
make mantis-execution-db-init MANTIS_EXECUTION_DB_DRIVER=scylladb
make mantis-execution-db-upgrade MANTIS_EXECUTION_DB_DRIVER=scylladb
```

当前开发构建的 ScyllaDB 执行目录目标为 v25。已验收的独立 Worker 写入交接要求 v24 或更高目录。v10 为有效 Runner 名额回填查找记录并增加首次 Worker 领取与授权记录。v11 新增 Worker 接手、交还和原生脚本证据三列。v12 新增可空的原生工作区清理证据列。v13 新增需求内容与 Worker 心跳表。v14 新增资产目录和资产文件分块表。v15 新增可空的原生运行审批证据列。v16 新增检查点分块表，以及原运行上的检查点与租约截止时间两列。v17 在需求权威分区记录原运行关联和待核验数量，并从原运行权威记录补登记旧历史。v18 增加需求派发预订标记和恢复索引，回填已有需求使用过的工作流。v19 为需求增加可空的删除状态，并为运行增加可空的删除操作 ID。v20 增加需求日历、到期索引和项目索引。v21 增加项目自动分配的待入队索引，Worker 按有界批次续扫并恢复尚未入队的原派发。v22 增加历史运行 ID 映射和项目发布凭证。v23 增加离线 MySQL 项目暂存证明与候选围栏。v24 增加独立 Worker 写入交接和唯一终态回执。认证 TLS 单成员真库导入和独立核验已通过。[v23 双库暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-scylladb-v23-offline-stage-receipt.json)。升级 v10 的迁移账户需要读取原名额账本并写入查找记录。若升级中断，使用同一命令继续。历史运行、名额票据和派发回执原样保留。

#### MySQL 项目离线暂存到 ScyllaDB

1. 准备独立的单节点候选，预先安装 v23 执行目录。配置候选库的 CQL 主机、keyspace、TLS 主机名和 CA。使用 `MANTIS_EXECUTION_SCYLLADB_OFFLINE_` 前缀设置 `ADMIN_USERNAME`、`ADMIN_PASSWORD`、`STAGE_USERNAME` 和 `VERIFY_USERNAME`。暂存与独立核验分别提供 `STAGE_PASSWORD` 和 `VERIFY_PASSWORD`，账户相互独立。
2. 设置 `MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID`。使用 `MANTIS_EXECUTION_MYSQL_SCYLLADB_SOURCE_DSN` 指定源连接，执行 `make mantis-execution-db-scylladb-plan` 获取项目摘要及源库身份。执行 `make mantis-execution-db-scylladb-identity` 获取候选身份。
3. 使用相同环境前缀设置 `BATCH_ID`、`SOURCE_SHA256`、`SOURCE_IDENTITY_SHA256` 和 `CANDIDATE_IDENTITY_SHA256`。停掉原 API 和 Worker。源实例须已持久设置 `super_read_only`，启用 `performance_schema`，且无复制通道。暂存用的源连接须可读取导出范围并有 `FLUSH_TABLES` 权限。确认停写后执行 `make mantis-execution-db-scylladb-stage`。保留原 JSON 回执，使用同一项目、批次和摘要重试。
4. 保留候选审计用的 DBA 配置，提供独立只读核验凭据后运行 `make mantis-execution-db-scylladb-verify`，逐字节比较输出与暂存回执。四个入口都可以通过 `MANTIS_EXECUTION_SCYLLADB_OFFLINE_BINARY` 使用同一发行二进制。

团队归档解包后也可以直接调用内置的 `mantis-execution`，凭据继续从环境读取。先生成两个预检回执。

```sh
./mantis-execution -db-driver mysql -db-action migration-scylladb-plan \
  -db-project "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID"
./mantis-execution -db-driver scylladb -db-action migration-scylladb-identity
```

填好批次和预检摘要后，用同一参数执行暂存与独立复核。将末尾的 `stage` 参数改为 `verify` 即执行独立复核。

```sh
scylladb_offline() {
  ./mantis-execution -db-driver scylladb -db-action "migration-scylladb-$1" \
    -db-project "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_PROJECT_ID" \
    -db-migration-batch "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_BATCH_ID" \
    -db-migration-source-sha256 "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_SHA256" \
    -db-scylladb-source-identity-sha256 "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_SOURCE_IDENTITY_SHA256" \
    -db-scylladb-candidate-identity-sha256 "$MANTIS_EXECUTION_SCYLLADB_OFFLINE_CANDIDATE_IDENTITY_SHA256"
}

scylladb_offline stage
```

候选在离线阶段保持启动围栏。部署启写须经过单独授权。[v23 双库运维命令回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-scylladb-v23-offline-operator-cli-receipt.json)。

#### ScyllaDB v24 隔离 Worker 写入交接

使用同一发行二进制将独立候选库升级至 v24。保留原 MySQL 的持久停写，确认源实例中的唯一候选绑定与项目、批次、源和候选摘要一致。候选须启用密码认证和角色授权，禁用权限缓存，禁用并排空暂存登录并撤销其权限。候选现有数据须通过单项目范围检查。

使用 `migration-scylladb-authorize` 或 `migration-scylladb-abort`，沿用暂存命令的五项身份参数，另外传入 `-db-scylladb-verified-stage-sha256` 和 `-db-scylladb-runtime-role`。暂存摘要取独立核验 JSON 的原始输出字节，包含末尾换行。独立执行 `migration-scylladb-handoff-verify` 核对同一决定。

授权后按专用 Worker 受限角色发放权限。设置 `MANTIS_EXECUTION_SCYLLADB_HANDOFF_WORKER_USERNAME`、`MANTIS_EXECUTION_SCYLLADB_HANDOFF_WORKER_PASSWORD`、`MANTIS_EXECUTION_SCYLLADB_HANDOFF_WORKER_CANDIDATE_SHA256` 和 `MANTIS_EXECUTION_SCYLLADB_HANDOFF_WORKER_AUTHORIZATION_SHA256`，继续保留候选审计凭据和原 MySQL 的专用源连接。授权摘要取独立核验的终态原始输出字节。Worker 首次发布心跳前会核对原 MySQL 停写。普通 API 继续拒绝在该候选启动。

独立确认终态为中止后可按原运维流程恢复 MySQL。在授权后恢复原写入需要先对账目标新增业务数据。该发布路径仍待端到端验证。[真实双库交接回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-scylladb-v24-guarded-worker-handoff-receipt.json)。

#### ScyllaDB 导入 MySQL Issue 派发账本

预检返回 v2 导出时，在专用候选库停运 Worker 后先执行 `make mantis-execution-db-upgrade-scylladb-issue-dispatch`。该命令使用现有迁移凭据，为 Issue 账本写入独立的 v26 目录记录。用 `-db-action status` 核对版本、文件名、摘要与应用时间，再向暂存角色授予 `mantis_execution_mysql_issue_dispatch_imports` 的 MODIFY 权限。复核角色和授权后的 Worker 通过既有 keyspace SELECT 读取账本。

暂存前需准备与冻结源匹配的 Issue 原始记录和索引。授权前撤销暂存角色对账本及其他暂存表的写权限。v26 派发账本导入与 v26 项目恢复各使用独立目录，同一候选库只能选择其中一项。v2 已通过认证 TLS 隔离双库的前向核验及受限 Worker 交接。生产切换和 v2 反向回迁继续验收。[认证 TLS 双库交接回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-scylladb-issue-dispatch-handoff-live-verification-receipt.json)。

新建的无仓库单 Shell 任务需要 Runner 0.13.4 或更高版本。独立执行 Worker 使用 `mantis-execution -db-driver scylladb -role worker`，共享执行目录和原有 Runner 队列。进程启动时审计目录并发布 TTL 心跳，然后轮询队列。常用配置中的 `AGENTFLOW_INSTANCE_ID` 作为实例前缀，每次启动生成唯一的执行身份。

升级至 v24 前停止旧 API 和 Worker，并确认没有旧执行服务继续写入。写入迁移前会核对实例登记，有活跃登记时拒绝升级。v16 API 没有实例心跳，需核查 API 进程或部署状态。从较旧目录补应用 v17 和 v18 时，迁移账户需要读取原 Run、Runner 任务与需求历史，并写入需求分区的历史凭证和已使用工作流记录。用同一升级命令恢复未结算的迁移批次。用运行账户执行 `status`，确认当前构建的目标版已应用、历史账本保留且待应用清单为空，再使用同一发行构建启动 API 和 Worker。各进程使用同一执行 keyspace，多 API 实例使用同一会话密钥。

```sh
mantis-execution -db-driver scylladb -role api -addr 127.0.0.1:8080
mantis-execution -db-driver scylladb -role worker
```

v25 增加受保护 Git HTTPS 仓库检出。API 持有凭据密钥环。平台管理员授权 Git 主机，项目成员保存账号凭据。Runner 需要信任 Git 源的 TLS CA。已入队任务保留原分支，领取时复核当前授权。[真实 Runner 验收回执](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v25-protected-git-https-receipt.json)。

创建原生沙箱，发布无仓库的单 Shell 工作流，或在 Shell 后加一个末尾人工审批节点。向项目共享 Runner。在项目工作台选择「自动分配」，或在 Hub 项目中选择 `project-auto`。运行使用原派发键排队，首个取得执行租约的兼容 Runner 会成为该运行的固定 Runner。持续等待审批的运行会保留名额。Worker 核对原工作区的清理回执后才结算原票，Hub 随后收到可审核的执行结果。[v21 项目自动分配验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v21-project-auto-runner-receipt.json)。

启用原生清理接力时，API 和 Worker 使用同一含此能力的发行版，原 Runner 登记为 Linux 或 macOS 且版本至少为 0.13.5。重启时沿用同一 Runner 状态文件和工作区根目录。根目录下的私有清理记录用于重放成功回执。存在未结算清理任务时，须保留目录和记录。旧的一次性清理证据或无凭证的中断继续由运维确认。见 [清理接力验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-execution-native-cleanup-recovery-receipt.json)。

无仓库的原生 Shell 跑到末尾审批后，项目成员可发送 `POST /api/runs/{runId}/workspace/checkpoint`。用 `GET` 查询保存状态，待检查点就绪后提交审批。Worker 核对清理回执并释放原有名额后，项目成员可使用 `POST /api/runs/{runId}/workspace/restore` 恢复。任意连接同一执行库的 API 实例可查询状态。恢复后的工作区提供只读浏览。

Runner 与 API A 保持控制连接时，另一个 API B 可将 `AGENTFLOW_RUNNER_WORKSPACE_PEER_URL` 配成 API A 的固定 HTTP 或 HTTPS 源地址。两个实例配置同一非空 `AGENTFLOW_CONTROL_TOKEN`。A 接收转发，B 仅在本地无对应 Runner 连接时转发。接收方根据原运行与当前租约检查账户、Runner 会话和项目共享。转发中断时，可从原运行查看保存或恢复状态。控制令牌由部署环境提供。

v17 API 支持项目内需求的手动关闭和重新打开。提交前核对当前项目写权限和原运行证据。需求仍在澄清、原运行排队或证据不足时返回冲突。原始运行坐标与任务身份保留，已核实结束的记录按批移出待核验集合。[v17 需求历史验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v17-issue-execution-closure-receipt.json)。

v18 支持通过 `POST /api/issues/{issueId}/dispatch` 派发无仓库的已发布单 Shell 工作流，可带末尾人工审批。提交 `runnerId` 和 `dispatchKey`，需要覆盖默认 LOOP 时提供 `workflowId`。请求超时后沿用原键和入参，API 返回原 Task 和 Run。同一工作流已完成首次派发时，显式重跑需要新键和 `rerun: true`。若 API 或 Worker 在派发中途重启，替换 Worker 按原请求恢复并核对当前权限与已提交的回执。[v18 需求派发验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v18-issue-dispatch-receipt.json)。

v19 的项目写入成员可通过 `DELETE /api/issues/{issueId}` 删除没有运行历史的需求。若有关联独立原生运行，需该运行已结算并提供 `force=true`。原 Runner 工作区尚未清理或名额尚未结算时，调用返回 409。若返回 202 或连接中断，重试时使用同一个需求 ID 和原参数。完成后返回 204，普通查询隐藏原运行和产物入口，保留原派发、任务及 Runner 回执。子运行族及运行产物的物理清扫仍在 4.2 的范围内。[v19 需求删除验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v19-issue-deletion-receipt.json)。

v20 支持通过 `PUT /api/projects/{projectId}/issue-schedules/{scheduleId}` 为本项目需求设置到期计划。v21 的需求日历继续按 v20 验收范围运行，计划引用已发布的原生 LOOP 和显式共享的 Runner。使用同路径的 `occurrences` 子资源查询触发和原 Task、Run。同一到期实例在 Worker 换手时保留原身份，已开始的需求不会因为再次到期而创建另一个首跑。定时派发使用独立 Worker，继续沿用上述单 Shell 和末尾审批能力。[v20 原生定时派发验收](../../openspec/changes/port-execution-storage-and-sdk/scylladb-v20-native-issue-calendar-receipt.json)。

ScyllaDB 的 `all` 角色仍受执行能力门禁控制。通用工作流、跨 Runner 恢复、通用空闲归档和完整团队部署在 OpenSpec 4.2 内继续联验。

#### ScyllaDB 到 MySQL 离线反向暂存与对账

从 ScyllaDB v25 源封存开始，依次执行类型化导出、SQL 053 候选暂存、只读预检，以及 SQL 054 和 055 的 Runner 历史安装、写入与独立复核。SQL 056 绑定独立候选并记录受限 Worker 的授权或中止。回到 ScyllaDB 时，按同一指南执行 v27 恢复、v28 受限 Worker 接管和专用 v29 正式回切。v29 的三库专项验证普通 API 与 Worker、真实 Runner 和历史重读。实际操作前核对指南列出的发行目录、角色和停写条件。 [反向暂存、受限启写与回切指南](../../openspec/changes/port-execution-storage-and-sdk/scylladb-mysql-reverse-candidate.md) · [056 真库回执](../../openspec/changes/port-execution-storage-and-sdk/scylladb-return-056-worker-process-verification-receipt.json)

### Runner 接入

Runner 连接它能够访问的执行地址。将登记凭证和获授权的 CLI 配置放在 Runner 运行环境中。

```sh
AGENTFLOW_GATE_MCP_BINARY="$PWD/mantis-gate-mcp" ./mantis-runner -server http://127.0.0.1:8080
```

## 数据库恢复和启动审计

恢复前暂停写入，保留现有数据库以及与备份对应的服务版本、配置、加密密钥和外部产物。将备份导入新的库或目录。对照历史审计与业务记录后再切换服务连接。

| 存储 | 恢复入口 | 恢复后检查 |
| --- | --- | --- |
| Hub SQLite | `mantis-hub db-restore -backup <备份目录> -out <新目录>` | 用 `db-status` 核对版本，比较每条 SQL 的文件名、摘要、来源和时间，按任务 ID 读回原任务。 |
| 执行 MySQL | 将一致性逻辑备份导入新库。若源版本低于当前版本，使用安装连接显式运行 `-db-action upgrade`。 | 对照 SQL 摘要、批次、应用时间及中断状态。使用原派发键核对运行、审批和产物。 |
| 执行 PostgreSQL | 对空目标库执行 `pg_restore`，随后由迁移角色应用角色授权。 | 通过 `verify-full` 的运行连接检查账本，再核对原运行和派发键、审批及产物。 |

启动审计失败时保留错误和当前账本。MySQL 批次中断按上文流程续跑。遇到摘要或版本异常，使用完整性通过的备份和对应版本重新恢复，再核对业务记录。

### MySQL 到 MongoDB 离线暂存

在启用认证的专用 MongoDB 副本集准备执行库和独立账本数据库。执行库通过发布版 MongoDB `init` 初始化。账本数据库预先创建普通集合 `execution_mysql_migration_v1`。项目权限、操作人员、关联 Issue 归属、工作流及原修订须预置并匹配 MySQL。空派发账本沿用 v1 范围，覆盖单个项目内一个已结算且有派发键的根运行，以及该项目原有的封存和删除派发回执。

含需求派发账本的项目使用 v2 证明。该能力自 MongoDB 目录 022 提供，新暂存使用当前候选二进制完整审计的目录。源账号需要读取 `issue_dispatch_attempts` 和 `tasks`。把有关 Issue 的业务数据、当前 Task 指针和项目编号计数预置到候选。暂存账号对 `execution_issue_dispatch_attempts` 和 `execution_issue_dispatch_tasks` 增加逐集合插入权限。结算或放弃活动预约后再执行计划。v2 可保留同一项目的多个独立根运行，包括没有派发键的普通需求 Run。存在子运行、外部执行依赖、其他项目数据或超出原有 Run 时间精度时，迁移预检会阻止交接。

DBA、暂存和核验使用三个独立登录。暂停 API 和 Worker，并保持副本集无其他应用数据库或登录。暂存和核验账号只读执行和账本数据库中的数据，并核对集合与索引。定义在 `admin` 的自定义角色须在 `{ cluster: true }` 上具备 `getCmdLineOpts`、`listDatabases` 及全库 `usersInfo` 所需的 `viewUser`。该用户清单查询关闭凭据和自定义数据返回。暂存账号另外只能插入两个派发集合、运行快照与条目、产物及分块，以及独立账本集合。MongoDB 连接沿用执行库的 TLS 校验规则。[MongoDB 7.0.34 全库用户查询的授权源码](https://github.com/mongodb/mongo/blob/r7.0.34/src/mongo/db/commands/user_management_commands_common.cpp#L312-L328)

通过受保护的环境提供 `MANTIS_EXECUTION_MYSQL_MONGODB_SOURCE_DSN`、`MANTIS_EXECUTION_MONGODB_OFFLINE_STAGING_URI` 和 `MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI`。MySQL 源账号具有源数据及围栏状态的读取权限和取得全局读锁的 `FLUSH_TABLES` 权限。只读计划返回 `sourceSha256` 和 `sourceIdentitySha256`，候选身份命令绑定执行库和账本集合并返回 `candidateIdentitySha256`。取得候选摘要后，DBA 在执行库预建 `execution_mysql_migration_runtime_fence_v1`，插入 `_id: "candidate"`、`candidate_identity_sha256` 和 `journal_database` 组成的唯一控制文档。值使用候选身份命令返回的摘要与账本库名，以 `{w:"majority",j:true}` 提交。普通启动会拒绝配置了围栏的候选库。完成准备后，暂停原 MySQL 写入并保持持久 `super_read_only`，再执行暂存。

```bash
./mantis-execution -db-driver mysql -db-action migration-mongodb-plan -db-project "$PROJECT_ID"
./mantis-execution -db-driver mongodb -db-action migration-mongodb-identity \
  -db-mongodb-candidate-database "$CANDIDATE_DATABASE" -db-mongodb-journal-database "$JOURNAL_DATABASE"

mongo_args=(
  -db-driver mongodb
  -db-project "$PROJECT_ID" -db-migration-batch "$BATCH_ID"
  -db-migration-source-sha256 "$SOURCE_SHA256" -db-mongodb-source-identity-sha256 "$SOURCE_IDENTITY_SHA256"
  -db-mongodb-candidate-database "$CANDIDATE_DATABASE" -db-mongodb-journal-database "$JOURNAL_DATABASE"
  -db-mongodb-candidate-identity-sha256 "$CANDIDATE_IDENTITY_SHA256"
  -db-mongodb-candidate-admin-account "$ADMIN_USER_AT_AUTH_DB"
  -db-mongodb-candidate-stage-account "$STAGE_USER_AT_AUTH_DB"
  -db-mongodb-candidate-reader-account "$VERIFY_USER_AT_AUTH_DB"
)
./mantis-execution -db-action migration-mongodb-stage "${mongo_args[@]}"
./mantis-execution -db-action migration-mongodb-verify "${mongo_args[@]}"
```

暂存数据和回执在同一事务提交。原请求重试可只从候选库读回原回执。复核使用独立只读账号重新核对原类型证明和目标执行数据。两条命令的回执均为 `targetWriteAuthorized: false`，继续保持源写入冻结和目标运行登录隔离。

Make 对应目标为 `mantis-execution-db-mongodb-plan`、`mantis-execution-db-mongodb-identity`、`mantis-execution-db-mongodb-stage` 和 `mantis-execution-db-mongodb-verify`。以下变量均使用 `MANTIS_EXECUTION_MONGODB_OFFLINE_` 前缀。计划使用 `PROJECT_ID`，身份命令使用 `CANDIDATE_DATABASE` 和 `JOURNAL_DATABASE`。暂存和复核传入这三项以及 `BATCH_ID`、`SOURCE_SHA256`、`SOURCE_IDENTITY_SHA256`、`CANDIDATE_IDENTITY_SHA256`、`ADMIN_ACCOUNT`、`STAGE_ACCOUNT` 和 `READER_ACCOUNT`。每项操作的标准输出仅含一行 JSON，构建和诊断写入标准错误。

### MongoDB 隔离 Worker 写入交接

本流程覆盖专用 MySQL 实例中已通过 v1 或 v2 范围核对的单项目。候选启动使用独立 Worker。原库 DBA 在冻结写入前建立 `execution_mongodb_handoff_source_v1`，填入唯一 `slot=1` 记录，绑定 `project_id`、`batch_id`、`source_identity_sha256`、`export_sha256` 和 `candidate_sha256`。只读源账号需能读取原记录、核对数据库名称并取得全局读锁。授权期间原库保持持久 `super_read_only`。其他项目、组织或业务域的数据需要独立迁移。

以独立核验返回的整行暂存 JSON（含末尾换行）计算 SHA-256。DBA 将暂存账号缩减为必要的只读权限和独立账本集合的插入权限。用 `MANTIS_EXECUTION_MONGODB_HANDOFF_URI` 提供该登录，交接核验只用 `MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI`。沿用前节的 `mongo_args`，并传入待授权的运行账号与暂存摘要。

```bash
handoff_args=("${mongo_args[@]}"
  -db-mongodb-candidate-runtime-account "$RUNTIME_USER_AT_AUTH_DB"
  -db-mongodb-verified-receipt-sha256 "$VERIFIED_STAGE_SHA256"
)
./mantis-execution -db-action migration-mongodb-authorize "${handoff_args[@]}"
./mantis-execution -db-action migration-mongodb-handoff-verify "${handoff_args[@]}"
```

独立核验确认授权后，DBA 才创建专用运行账号。仅对所需业务集合授予写入权限，目录、围栏和交接账本保持只读。设置 `MANTIS_EXECUTION_MONGODB_HANDOFF_RUNTIME_URI`、`MANTIS_EXECUTION_MONGODB_RUNTIME_JOURNAL_DATABASE`、`MANTIS_EXECUTION_MONGODB_RUNTIME_CANDIDATE_SHA256` 和 `MANTIS_EXECUTION_MONGODB_RUNTIME_AUTHORIZATION_SHA256`。授权摘要使用独立核验返回的整行 JSON。设置执行库名，使用 `-db-driver mongodb -role worker` 启动，并通过受保护的 `AGENTFLOW_CONTROL_TOKEN` 启用 Worker 控制和心跳。原 MySQL 持续停写。

授权前可用相同参数执行 `migration-mongodb-abort`。独立核验读到中止终态后，原 MySQL 可以恢复写入，MongoDB 候选仍受启动围栏限制。发生超时先用原批次重放或独立核验。登记授权后的回退需要重新对账。较早未安装启动围栏的候选保持原迁移账号隔离，安装围栏后才进入交接。[隔离写入交接验收回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-mongodb-guarded-worker-handoff-receipt.json)。

### MongoDB 到 MySQL 隔离反向迁移

反向流程支持 v1、v2 和 v3。v2 保留原 Task、派发尝试和关联 Run。v3 可回迁已封存原项目 Issue 的已结算手动首发和重跑，包含复用原 Task 和新建 MongoDB Task。v3 执行前在不同 UUID 的候选上安装 SQL 058，并保留原生 BSON 回执及纳秒时间证据。定时启动、未结算的运行及无法通过任务操作复核的需求变更会阻止预检。运行账号对导入的派发证据保持只读。

此流程适用于已有正向授权的单项目。原 MySQL 保持持久 `super_read_only`。准备 UUID 与原库不同的隔离 MySQL 8.4 候选实例，从团队包的解压目录按顺序执行。

1. 按 [源封存与只读反向预检](../../openspec/changes/port-execution-storage-and-sdk/mongodb-mysql-reverse-stage-input.md) 停止旧 Worker 并封存 MongoDB，保留独立复核确认的围栏回执和预检 `sourceSha256`。
2. 按 [MySQL 候选暂存与独立复核](../../openspec/changes/port-execution-storage-and-sdk/mongodb-mysql-reverse-candidate.md) 导入有界历史。保留独立复核的原始 JSON，以包含末尾换行的文件计算 SHA-256。[暂存验证回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-mysql-reverse-candidate-verification-receipt.json)
3. 按 [隔离 Worker 启写交接](../../openspec/changes/port-execution-storage-and-sdk/mongodb-mysql-reverse-runtime-handoff.md) 固定唯一候选并核对 MongoDB 原生停写。提交授权或启写前中止，再独立核验终态。授权后只启动绑定的受限 Worker。中止后保持两端源围栏和候选停写。[交接验证回执](../../openspec/changes/port-execution-storage-and-sdk/mongodb-mysql-reverse-runtime-handoff-verification-receipt.json)

隔离真库联验覆盖授权 Worker 心跳、受限项目名称写入、终态重放和中止后拒绝启动。生产流量切换、启写后反向恢复和 OpenSpec 4.4 的完整验收仍待完成。

### MySQL 到 PostgreSQL 离线暂存

使用 `-db-driver mysql -db-action migration-source-evidence -db-project <项目 ID>` 可从只读快照生成 MySQL 源端证据。需要同时核对目标时，将 `PROJECT_ID` 设为源项目的精确 ID，`AGENTFLOW_MYSQL_DSN` 设为源库只读连接，并将 `MANTIS_EXECUTION_POSTGRES_DSN` 设为目标执行库的 TLS `verify-full` 只读连接。

```sh
./mantis-execution -db-driver mysql -db-action migration-plan -db-project "$PROJECT_ID"
```

预检核对已结算的运行族、目标账户及工作流锚点、历史冲突和受支持的运行条目。成功回执包含版号、作用域、计数与源数据摘要。它使用两个独立只读事务。正式暂存前需要独立执行源端停写，目标启写前需要核对暂存结果并完成回退演练。[双库只读预检回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-readonly-migration-plan-receipt.json)

暂存需要与当前执行服务匹配的 PostgreSQL 发布目录。提前在隔离的目标库准备项目、账户、权限、关联需求和工作流锚点，再用 `MANTIS_EXECUTION_POSTGRES_STAGING_DSN` 指定独立、校验证书与主机名的 PostgreSQL 暂存登录。该登录需要读取发布目录和相关业务表、写入指定运行历史，以及在检查和写入范围内取得 `SHARE ROW EXCLUSIVE` 表锁。`execution_migration_batches` 只授予该登录 `SELECT` 和 `INSERT`，v5 的 `execution_migration_cutover` 只授予该登录 `SELECT`。运行角色无权访问这两张表。普通运行账号、备份账号等其他普通登录此时均须撤销目标库 `CONNECT`，包括 `PUBLIC` 的连接权限，并由运维清退已有连接和停用逻辑订阅。暂存只接受开启 `fsync` 的 PostgreSQL 主库。维护期间的超级用户操作由运维控制。[PostgreSQL 连接权限](https://www.postgresql.org/docs/16/ddl-priv.html) · [PostgreSQL 表锁](https://www.postgresql.org/docs/16/sql-lock.html)

源端需要整台 MySQL 实例的维护窗口。启用 `super_read_only` 和 `performance_schema`，停止复制应用线程，并为只读数据账号授予读取复制状态和执行 `FLUSH_TABLES` 所需的权限。命令在同一个 MySQL 会话中持有 `FLUSH TABLES WITH READ LOCK`，直至确认 PostgreSQL 事务结果或完成回滚。使用预检回执中原样的 `projectId` 和 `sourceSha256`，为该项目选定一个批次 ID。[MySQL 全局读锁](https://dev.mysql.com/doc/refman/8.4/en/flush.html) · [MySQL 只读变量](https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html#sysvar_super_read_only)

普通需求派发账本的迁移目标须应用 PostgreSQL v6。源账号需要读取 `issue_dispatch_attempts` 和 `tasks`。目标预检和核验登录也需要读取这两张表，暂存登录额外需要插入和取得表锁的权限。为账本涉及且仍存在的需求预置与源库一致的目标行，保留当前 Task 指针。仍存在预约的项目须先在源端结算或放弃预约。带账本的批次在 `counts` 中记录 `issueDispatchAttempts` 和 `issueDispatchTasks`，读回摘要涵盖原代次、处置、关联 Task 和需求锚点。现有空账本批次仍使用 v1 摘要。 需要回迁时，按下节验证 PostgreSQL 停写和原 MySQL 持久只读，再向独立候选 MySQL 暂存。

```bash
./mantis-execution -db-driver mysql -db-action migration-stage -db-project "$PROJECT_ID" \
  -db-migration-batch "$BATCH_ID" -db-migration-source-sha256 "$SOURCE_SHA256"
./mantis-execution -db-driver mysql -db-action migration-verify -db-project "$PROJECT_ID" \
  -db-migration-batch "$BATCH_ID" -db-migration-source-sha256 "$SOURCE_SHA256"
```

暂存数据与回执共同提交。若提交应答丢失，原样重试可从目标核对已提交的回执。独立的 `migration-verify` 只读目标数据，可以通过同一变量切换到拥有相关表读取权限的核验登录。它按当前发布目录的 PostgreSQL 表结构复算摘要，覆盖复制的运行行、节点、事件、日志、遥测、产物及原派发身份和处置。真库复验核对了产物两个分块的原字节，并拒绝末块单字节的变更。这个摘要适用于目标启写前和相同发布目录下的核对。数据库切换、目标启写、源端复写和回退由运维另行执行。[持久暂存批次回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-durable-migration-batch-receipt.json)

#### 运行写入交接

交接目录 v5 需要一个目标项目和一个暂存批次。用 v5 暂存会记录原 MySQL 实例及数据库的身份摘要，以及目标账户、项目成员、需求范围和工作流锚点的摘要。v4 暂存数据和核验回执经升级后保留，缺少这些来源证据的批次没有启写资格。

交接前停止源 MySQL 的执行入口、API、Worker 和调度任务。运维须持续停用原写入凭据或隔离其访问，并持久化 `super_read_only=ON`。源连接需要读取 `performance_schema.persisted_variables` 和 `performance_schema.replication_connection_configuration`，确认启动时会加载持久配置且实例无复制通道。此停写状态跨越目标启写窗口，数据库管理员负责维护设置及访问边界。

目标用 `roles.sql` 配置运行登录，并通过 `-v cutover_role=...` 指定独立的交接登录。用 `MANTIS_EXECUTION_POSTGRES_CUTOVER_DSN` 提供该登录的 TLS 连接。将普通目标连接权由暂存登录转交给交接登录，保持应用登录的 `CONNECT` 撤销且无存活会话。用同一批次身份、源摘要以及目标实际运行登录准备和授权写入。

```bash
./mantis-execution -db-driver mysql -db-action migration-prepare-activation -db-project "$PROJECT_ID" \
  -db-migration-batch "$BATCH_ID" -db-migration-source-sha256 "$SOURCE_SHA256" -db-cutover-runtime-role "$POSTGRES_RUNTIME_ROLE"
./mantis-execution -db-driver mysql -db-action migration-activate -db-project "$PROJECT_ID" \
  -db-migration-batch "$BATCH_ID" -db-migration-source-sha256 "$SOURCE_SHA256" -db-cutover-runtime-role "$POSTGRES_RUNTIME_ROLE"
```

两个步骤都在数据库写入围栏内重新核对源快照、目标锚点及暂存内容。只有看到确切批次的 `activated` 回执后，运维才向该运行登录授予目标库 `CONNECT` 并切换执行入口。授权与该运行登录的数据库身份绑定。命令应答丢失时用完全相同的动作和参数重试，确认已提交状态后再继续切换。

在记录为 `prepared` 时，可以用同一参数执行 `migration-abort`。确认 `aborted` 回执且保留目标运行登录隔离后，运维可解除原 MySQL 停写并恢复源执行入口。`activated` 已构成目标写入授权，此后恢复源端写入须经过独立反向迁移与核验。 隔离真库已复验启写、中止和 v4 到 v5 账本兼容。见 [受控切换验收](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-v5-execution-cutover-receipt.json)。

#### PostgreSQL 只读反向预检

启写后需要准备反向迁移时，先停止 PostgreSQL 执行入口、API、Worker 与调度任务，撤销普通运行登录的目标库连接权并清退旧连接。使用独立 TLS 只读登录，通过 `MANTIS_EXECUTION_POSTGRES_REVERSE_DSN` 提供连接。登录需要读取暂存、启写账本和预检范围的业务表。命令复用正向启写的批次、原源摘要和原 PostgreSQL 运行登录。

```bash
./mantis-execution -db-driver postgres -db-action migration-reverse-plan -db-project "$PROJECT_ID" \
  -db-migration-batch "$BATCH_ID" -db-migration-source-sha256 "$SOURCE_SHA256" -db-cutover-runtime-role "$POSTGRES_RUNTIME_ROLE"
```

保存只读清单作为反向迁移前的对账依据。见 [反向预检回执](../../openspec/changes/port-execution-storage-and-sdk/postgres-mysql-readonly-reverse-plan-receipt.json)。

#### 独立 MySQL 候选库暂存与复核

为同一项目准备单独的 MySQL 8.4 候选实例，实例 UUID 必须与原 MySQL 不同。运维先使用候选实例的安装账号执行正常的执行库初始化，再按反向清单核对原生表结构。该清单中的时间列使用 `DATETIME(6)` 保留 PostgreSQL 的微秒精度。精度调整应保持现有的列可空性、默认值和索引。初始化后，运维在候选目录建立下表。暂存程序在自己的事务中写入这张表和业务记录。

```sql
CREATE TABLE execution_reverse_migration_batches (
  slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
```

记录候选库的 `@@GLOBAL.server_uuid` 和 `DATABASE()`，以及暂存和复核账号各自返回的 `CURRENT_USER()`。在独立维护窗口开启 `performance_schema`，关闭事件调度及复制通道，清退其他客户端会话。候选运行账号须保持锁定。暂存时使用独立写入账号，复核时关闭并锁定该账号，再启用独立的只读复核账号。两种账号都需要读取候选目录、`performance_schema.threads`、`performance_schema.replication_connection_configuration` 和 `mysql.user` 的 `User`、`Host`、`account_locked`、`Super_priv`、`Create_user_priv`、`Grant_priv` 列。暂存账号额外获得预检回执 `counts` 中各表及候选回执表的逐表 `INSERT` 权限。保持 InnoDB 每次提交刷盘，启用二进制日志时同时开启其每次提交同步。

含有需求派发账本时，预检使用 `sha256/sql-settled-history-manifest-v2`。候选 MySQL 应用 SQL 057 后，为暂存账号授予 `issue_dispatch_attempts` 的逐表 `INSERT` 权限，并为暂存、复核和交接账号授予该表的 `SELECT` 权限。预检要求活动预约先在 PostgreSQL 结算或放弃。暂存和交接会与原 MySQL 的冻结快照比较历史尝试，核对其代次、关联、处置与回执未丢失，允许保留 PostgreSQL 新增的有效尝试。空账本继续使用 v1。

新暂存使用 `MANTIS_EXECUTION_MYSQL_REVERSE_STAGING_DSN` 连接候选写入账号，使用 `MANTIS_EXECUTION_POSTGRES_REVERSE_DSN` 提供 PostgreSQL 的 TLS 只读导出连接，并使用 `MANTIS_EXECUTION_MYSQL_REVERSE_ORIGINAL_DSN` 连接原 MySQL 的维护读取账号。原 MySQL 继续持久启用 `super_read_only`。其维护读取账号需要读取原数据及复制和持久设置，并具备执行全局读锁所需的 `FLUSH_TABLES` 权限。独立复核只读取 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN` 指定的候选只读账号。将连接串保存在受保护的环境配置中。

下面两个 SHA-256 分别取自反向预检中的 `originalSourceSha256` 和 `sourceSha256`。复用原正向批次和实际 PostgreSQL 运行账号。

```bash
reverse_args=(
  -db-driver postgres
  -db-project "$PROJECT_ID"
  -db-migration-batch "$BATCH_ID"
  -db-migration-source-sha256 "$FORWARD_MYSQL_SOURCE_SHA256"
  -db-cutover-runtime-role "$POSTGRES_RUNTIME_ROLE"
  -db-reverse-source-sha256 "$REVERSE_POSTGRES_SOURCE_SHA256"
  -db-reverse-candidate-server-uuid "$CANDIDATE_UUID"
  -db-reverse-candidate-database "$CANDIDATE_DATABASE"
  -db-reverse-candidate-writer-account "$CANDIDATE_WRITER_ACCOUNT"
  -db-reverse-candidate-reader-account "$CANDIDATE_READER_ACCOUNT"
)
./mantis-execution -db-action migration-reverse-stage "${reverse_args[@]}"
# 运维关闭并锁定候选写入账号，再启用独立的候选复核账号。
./mantis-execution -db-action migration-reverse-verify "${reverse_args[@]}"
```

暂存回执输出失败时，使用完全相同的参数重试，已提交批次可直接从候选库核对，即使两个源端已不可达。独立复核按相同清单重算候选库内容摘要。候选库运行接管按下节执行。仓库也提供 `make mantis-execution-db-reverse-stage` 和 `make mantis-execution-db-reverse-verify`，其非凭据参数通过 Makefile 的 `MANTIS_EXECUTION_REVERSE_*` 变量传入。

#### MySQL 候选库运行账号交接

保存独立复核的标准输出，保留末尾换行。运维为候选目录准备一张 InnoDB 决定表。此表与前面的暂存回执表各自只有一个槽位。

```sql
CREATE TABLE execution_reverse_handoff (
  slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
```

保持原 MySQL 的持久只读状态。清退 PostgreSQL 执行会话，保留原运行账号的 `NOLOGIN` 和已撤销的数据库 `CONNECT`，同时撤销该账号对 `mantis_execution` 的有效 `USAGE`。锁定候选暂存、复核和运行账号，交接期间只启用候选交接账号。通过 `MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN` 提供此账号。它读取候选目录与前面列出的维护元数据，只对 `execution_reverse_handoff` 拥有 `INSERT` 权限。新决定仍需要 PostgreSQL 导出和原 MySQL 维护连接。

```bash
handoff_args=(
  "${reverse_args[@]}"
  -db-reverse-verified-receipt-sha256 "$VERIFIED_STAGE_RECEIPT_SHA256"
  -db-reverse-candidate-handoff-account "$CANDIDATE_HANDOFF_ACCOUNT"
  -db-reverse-candidate-runtime-account "$CANDIDATE_RUNTIME_ACCOUNT"
)
./mantis-execution -db-action migration-reverse-authorize "${handoff_args[@]}" > reverse-authorization.json
```

`VERIFIED_STAGE_RECEIPT_SHA256` 是独立复核输出文件的 SHA-256。授权命令在同一个候选事务中按已暂存摘要复核业务行，核对两边源库的停写条件后提交决定。收到 `authorized` 回执后，由运维锁定交接账号，再解锁回执绑定的唯一候选运行账号。该账号需要读取候选表和回执，业务表的写权限逐表授予。发布目录账本、暂存回执和交接决定表仅授予它读取权限。

启动 API 或 Worker 使用 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN`、`MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256` 和 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256`。候选身份 SHA-256 取自授权回执的 `candidateIdentitySha256`，授权 SHA-256 取自保留末尾换行的授权输出文件。常规入口在启动前核对实际数据库、运行账号和已提交决定。原 PostgreSQL 的运行账号和原 MySQL 的持久停写继续保持。

授权前可以用同一组参数执行 `migration-reverse-abort`。确认 `aborted` 回执后，运维保持候选账号锁定，再按原 PostgreSQL 运行账号的配置恢复其 schema `USAGE`、数据库 `CONNECT` 和 `LOGIN`。授权和中止各自可按原参数重试并恢复已提交回执。授权后若需切回，须先迁移或对账候选库期间新增的写入。[三库写入交接验收](../../openspec/changes/port-execution-storage-and-sdk/postgres-mysql-reverse-runtime-handoff-receipt.json)。

#### 正向暂存的已验收范围

单运行暂存已在已结算且独立的根运行上通过验证。MySQL 以只读快照提供原派发、冻结工作流、审批、遥测、日志和产物。PostgreSQL 先核对目标已预置的账户、项目权限和原工作流修订，再暂存这些记录，源快照核对完成后提交。日志保留原序号和高水位，分页独立于遥测游标。源审计失败和目标产物写入失败均已用独立真库验证回滚。[双数据库离线暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-offline-stage-receipt.json) · [日志与游标回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-log-cursor-stage-receipt.json)

冻结项目中归属明确且已结算的独立根运行可整批暂存。真库联验保留了原封存和删除回执的标识、指纹、时间与历史语义，并按原 ID 写入没有派发键的旧运行。无键运行沿用原项目或关联需求归属，目标派发登记保持原记录。原责任人字段缺失、为 JSON `null` 或为数值 `0` 时原样保留，项目成员权限仍适用。目标晚期写入失败或源快照最终审计失败时，目标整批回滚。[项目派发历史暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-frozen-keyed-project-stage-receipt.json) · [无派发键运行暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-unkeyed-project-stage-receipt.json) · [原责任人为空的运行暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-ownerless-project-stage-receipt.json)

已有清理证据的已结算父子 LOOP 支持按实际依赖一起暂存。原父子、孙运行、返工留下的旧子运行、根派发键和审批产物可从目标读回。旧布局使用独立工作区时需要各自的 Runner 清理回执。仍有未清理的绑定、悬空历史关系或保留检查点时，需要继续按 4.4 完成相应数据核对和现场切换验收。[父子 LOOP 运行暂存回执](../../openspec/changes/port-execution-storage-and-sdk/mysql-postgres-nested-run-families-stage-receipt.json)

## Hub 初始化与启动

在升级之前按 [Hub 数据库运维手册](../../mantis/database-operations.md) 保存备份并复查迁移记录。使用独立的 schema Owner、运行角色和只读备份角色。从团队包解压目录执行以下命令，连接使用 TLS `verify-full`。迁移 DSN 指向专用数据库并使用数据库 Owner。初始化或升级后，用同一 DSN 应用角色权限。

```sh
MANTIS_POSTGRES_DSN="$MANTIS_PG_MIGRATION_DSN" ./mantis-hub init -driver postgres
psql "$MANTIS_PG_MIGRATION_DSN" -X -v ON_ERROR_STOP=1 \
  -v runtime_role=mantis_runtime -v backup_role=mantis_backup -f deploy/postgres/roles.sql
MANTIS_POSTGRES_DSN="$MANTIS_PG_RUNTIME_DSN" ./mantis-hub db-status -driver postgres
MANTIS_POSTGRES_DSN="$MANTIS_PG_RUNTIME_DSN" MANTIS_POSTGRES_SCHEMA_MODE=audit \
  ./mantis-hub serve -driver postgres -listen 127.0.0.1:7420 -web-dir ./hub-web
```

在服务管理器配置 `MANTIS_POSTGRES_DSN`、`MANTIS_TENANT_ID`、`MANTIS_OWNER_TOKEN`。启用执行派发时同时配置 `MANTIS_LOOPFORGE_URL` 和执行身份的 `MANTIS_LOOPFORGE_TOKEN`。

## 发布门户

```sh
./mantis-portal \
  -listen 127.0.0.1:7440 \
  -mount /team/mantis \
  -public-origin https://mantis.example.com \
  -hub http://127.0.0.1:7420 \
  -execution http://127.0.0.1:8080 \
  -execution-site https://execution.example.com \
  -team-members /etc/mantis/team-members.json \
  -web-dir ./web
```

TLS 反向代理保留请求前缀并关闭实时响应的代理缓冲。 门户先校验外部浏览器 Origin，再为已授权的团队项目换用 Hub 服务端凭证。这个已鉴权的内部请求可通过 HTTP 连接 Hub，保留外部浏览器的 HTTPS 同源保护。将 `-execution-site` 设为 Hub 派发绑定中保存的执行基地址。门户从该基地址确认运行属于同一个执行实例。

成员文件使用以下结构。为每个成员配置执行用户 ID 和用户名，再关联项目级 Hub 凭证。

```json
{
  "members": [{
    "execution_user_id": 42,
    "execution_login": "reviewer",
    "projects": [{
      "hub_project": "demo",
      "execution_project": "execution-demo",
      "hub_token_file": "secrets/demo-reviewer.token"
    }]
  }]
}
```

切换流量前核对 Hub 健康、执行服务就绪和门户的 `/api/mantis-portal` 响应。通过浏览器登录、派发并检查回执。保留上一份归档的版本记录，按数据库操作指南演练写入冻结与恢复。

## 门户兼容与灰度回退

团队门户发布协议为 `protocol_version=1`，执行 OpenAPI 的 `info.version` 为 `1.0.0`。兼容性按门户协议和下列已验证的制品配对确认。执行 OpenAPI 的版本号相同，文件摘要仍随操作合同变化。

| 客户端 | 已验证服务 |
| --- | --- |
| 上一份团队门户静态制品 | 当前团队门户和执行服务的兼容入口。使用原 HttpOnly 会话读取原任务、运行和产物，带节点版本的审批记录结构化审批人。 |
| 当前团队门户静态制品 | 当前发行服务，以及通过本轮兼容实测的上一份 MySQL 执行服务。门户配置需公布协议 1。旧执行服务保留审批事件与产物，结构化审批人字段由当前服务提供。 |
| 199ce4dc 团队 Web 归档 | macOS arm64 的 Chrome、包内门户、SQLite 执行服务和 Shell Runner。协议 1，网页审批后原 Hub 任务进入待审核。 |
| 199ce4dc 本地 Tauri 安装 | macOS arm64 自签应用，随包 Hub 和执行服务使用各自 SQLite 文件。无 Docker 的 Terminal Runner 通过实装复验。 |
| 当前 Tauri 团队连接 | 原生预检接受通过 TLS 验证、前缀匹配且启用团队会话的协议 1 门户。网页和 Tauri 在不兼容时提示核对服务端版本。 |

1. 验证候选归档与上一份归档的 `SHA256SUMS`。从各自的静态目录启动门户实例，通过反向代理切换同一个公开地址和部署前缀。门户在启动时读取入口 HTML。保留两版内容寻址的静态文件，确保已打开的页面仍可请求原资源。
2. 保持执行会话签名配置、Hub 凭证映射及执行站点标识。灰度期间核对 `/api/mantis-portal`，再检查原登录会话、原 Hub 任务、批准节点、执行产物及独立 `/execution/` 入口。使用归档中的版本与摘要核对当前加载的网页和 API。
3. 回退时将流量切回上一份门户实例。需要同时回退独立执行服务的默认入口时，原子替换 `MANTIS_EXECUTION_ROLLOUT_FILE` 指向的文件，内容为 `legacy`。恢复灰度时改为 `core,workbench,admin`。在原会话打开同一运行，确认两个入口仍可访问。
4. 前端回退继续使用当前数据库。需要回退执行服务或数据库时，先按上文暂停写入，再使用与目标服务兼容的历史备份恢复到独立库，核对迁移账本与停写后的业务回执。

迁移顺序如下。

1. 新增业务页面先使用 Rust SDK。发布分发的兼容页也使用同一操作清单。移除已经迁移入口的裸 HTTP、默认 EventSource 和旧通用转发。
2. 灰度新版默认入口时保留兼容页的 Rust 绑定、历史书签和回退开关。复验原 HttpOnly 登录和运行 ID、审批会话及产物。缺少发布用绑定时，运行页仍可通过已注册的 Rust 轮询恢复，评测页提示绑定缺失。
3. 当目标部署退出对该旧入口的支持且无需回退到该入口时，再移除对应静态入口与专用开关。仍在支持清单中的独立执行、聊天和旧书签继续使用现有路径。开发调试专用的无 SDK 传输只在无发布元数据的本机调试会话可用。

浏览器显示协议不兼容时，切到受支持的门户和执行服务组合后点击「重试」。桌面端重新连接经验证的团队地址。
