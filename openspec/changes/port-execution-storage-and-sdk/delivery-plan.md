# 执行工作台存储与 Rust SDK 交付计划

执行平台沿用 Go 服务和 Runner 协议。Hub 与执行平台独立选择存储、维护 schema、审计和备份。平台前端由共享 Rust SDK 提供业务 API，通过 Tauri 原生绑定和 Web WASM 接入。[执行平台双端验收](../deliver-mantis-execution-desktop-web/verification.md) 记录 SQLite 实包和团队 MySQL、PostgreSQL 安装结果。通用存储合同和 SDK 调用迁移按下表验收。

领域接口、后端事务、迁移终态与最终制品验收边界见 [执行存储与 Rust SDK 技术设计](design.md)。

## MVP 0 兼容清单

| 编号 | 交付物 | 验收 |
| --- | --- | --- |
| 1.1 | 基于现有 MySQL 数据库的结构及脱敏旧数据夹具。盘点项目、权限、工作流版本、Runner、租约、运行、审批、事件和产物引用。 | 在原 Go 服务和新版兼容适配器上执行相同夹具。核对历史 ID、分页排序、重复派发、节点修改和 Runner 接力。 |
| 1.2 | 以 MUI 工作台、聊天、管理及仍发布的旧版界面为入口，盘点调用者、请求方式、会话、分页和功能开关。 | 用静态清单对照浏览器业务请求，逐项登记遗漏。每项操作关联页面、方法、路由和替换批次。 |
| 1.3 | 补齐 Go OpenAPI 的操作 ID、错误码和流式传输契约。分别标识会话回跳、SSE、上传、下载及预览所需能力。 | 1.2 清单中的每个业务调用均可定位类型化操作或明确的浏览器会话引导协议。保证操作 ID 唯一，记录生成输入版本。 |

### MySQL 兼容合同与旧数据夹具

1.1 已在真实 MySQL 8.4.13.1 arm64、InnoDB 和 `utf8mb4_unicode_ci` 上通过。基线服务来自提交 `5a8fe29039686aa5b9631a0c459713775ef373d0`。基线从空的隔离数据库建立旧 schema，并用正常 HTTP 写入项目、成员、带版本的 LOOP、需求及已审批运行。目标为 2026-12-13 的团队归档。两套服务依次使用同一个执行库。Hub 使用另一个 SQLite 文件。夹具完全由测试生成。

| 存储合同 | 旧库表 | 对照结果 |
| --- | --- | --- |
| 项目权限与分页 | `projects`、`project_members`、`issues` | 保留项目负责人、成员授权和两页需求顺序。团队只读和跨项目写入返回 403。 |
| LOOP 与既有运行 | `workflows`、`definition_revisions`、`runs`、`run_nodes` | 同一 LOOP 版本、运行 ID、节点状态和尝试次数在新版可读。六项仓储合同测试分别在基线和新版通过，包括并发发布。 |
| 派发和接力 | `run_dispatch_keys`、`runners`、`runner_tasks`、`runner_task_events` | 重放键 `legacy-mysql-dispatch` 返回同一运行 `run-1797092481061264000`。新版实测过期旧租约、尝试切换、日志重放及旧产物引用拒绝。大负载领单、授权撤销和凭证清理在基线及新版均通过。 |
| 审批和产物 | `run_telemetry`、`run_logs`、`run_artifacts`、`run_artifact_blobs`、`run_artifact_blob_chunks` | 原审批遥测 `obs-1797092481350328000` 和附件 `artifact-1797092481350326000-2` 在新版可读。下载 SHA-256 仍为 `d1e76a1467ef5575266727f0d608ca714a6e047b8e85fe1af09b4618a7be2b96`。 |

发行包内的执行服务与真实 Shell Runner 完成浏览器派发和两节点审批。Hub 原任务进入 `review`。同一 MySQL 实例内用 `mysqldump --single-transaction` 恢复到新库，逐行核对主键、节点载荷摘要、派发关联及事件顺序。完整运行 ID 和包摘要见 [双端验收记录](../deliver-mantis-execution-desktop-web/verification.md#2026-12-13-团队归档连接旧-mysql-执行库)。

首轮缺少原版 SQL 001 时，基线和新版都读到运行数，却缺少按日志级别及来源的统计。应用 `001_run_obs_generated_columns.sql` 和 `042_run_artifacts_content_mediumtext.sql` 后仓储合同通过。当前安装器同时核对这两个脚本的效果和 SQL 历史。团队 PostgreSQL 执行库验收见下方 2.3。

### 执行会话与运行契约

执行服务的 [OpenAPI](../../../docs/api/openapi.yaml) 已登记查询会话、密码登录、退出、初始化状态和注册的操作 ID。登录与登记由浏览器的同源请求建立 HttpOnly 会话。会话查询在凭证过期后返回访客，访问受保护接口返回 401。登录和注册的请求预算由服务端共用。门户的会话发现、项目映射与 OAuth 引导由门户服务负责。

执行批准请求可携带节点状态、尝试次数和重做次数。服务端在同一状态写入中记录审批人和节点版本。SSE 的事件 ID 是运行版本，日志与遥测使用各自的查询游标恢复。Rust 绑定接入时可从该契约生成对应操作。聊天、管理、兼容入口和传输清单仍按 1.2 与 1.3 全量核对。

### 第一方前端调用盘点

[前端 API 清单](frontend-api-inventory.json) 由现有生产入口生成，覆盖 MUI 源码、聊天、嵌入的旧 Studio、独立登录及 IDE 工作区扩展。登记了 406 种调用形态、475 处调用、222 项 OpenAPI 合同和 158 项生成的 Rust 操作。每项合同记录方法、路径、请求和成功响应媒体类型、会话认证及 Cookie 更新。动态表达式、网关自身的会话路径和缺少 OpenAPI 操作的请求保留原调用位置，便于逐页补齐。

平台 CI 执行 `npm --prefix packages/mantis-sdk run check:execution`。检查生成的 Rust 路由与 OpenAPI 一致，同时拒绝 MUI 执行目录的裸请求和直接传输别名。桌面聊天的旧通用转发已移除。旧页面和聊天新增的未登记调用也会使检查失败。更新清单前需核对操作和当前绑定，正常迁移后由 `node packages/mantis-sdk/scripts/check-execution-frontend.mjs --write` 重新生成。该检查识别调用语法，动态拼接和跨模块传递的路由继续按 1.2、1.3 和 3.5 核对。

2026-12-13 已登记按键派发 `dispatchRun`、回执查询 `getRunByDispatchKey` 和封存 `sealRunDispatchKey`。三项共用派发键约束，查询和封存回执包含 `dispatchSettled`。使用当前本地 OpenAPI 生成类型并核对这三个操作。Go 合同测试逐项检查 HTTP 操作的 ID 是否存在且唯一。对应接口复验覆盖原请求重放、不同入参冲突和未创建运行时封存。1.2 与 1.3 待补齐浏览器调用清单和其余业务操作契约。

## MVP 1 与 MVP 2 关系数据库

| 编号 | 开始条件 | 交付物 | 验收 |
| --- | --- | --- | --- |
| 2.1 | 1.1 | 在已有领域仓库边界定义持久化命令和读取契约。把事务、锁和查询方言放进各自的 adapter，保留 MySQL 基线实现。 | 使用同一测试套件执行鉴权、幂等键、租约 fencing、版本冲突和审批收敛。与基线对比 API 响应及已有数据。 |
| 2.2 | 2.1 契约稳定 | 扩展现有执行库迁移清单及 Makefile。每个库单独记录编号、摘要、状态、批次与时间。启动审计在服务就绪前结束。 | 空库初始化、重复运行和并发升级只应用各版本一次。更改历史脚本摘要、发现未知新版本或中断升级时，核对拒绝就绪和恢复路径。 |
| 2.3 | 2.1–2.2 | 将已有 SQLite 交付纳入共享合同，补齐 PostgreSQL adapter、部署选项与备份恢复。 | 用独立 SQLite 文件、既有 MySQL 和真实 PostgreSQL 运行相同业务合同。SQLite 验证并发事务和启停。PostgreSQL 验证并发、独立迁移角色与恢复。 |
| 2.4 | 本地 SQLite、双端变更 6.1 | 复用真实 WKWebView 与本机 Codex 的本地验收。 | 两套 SQLite、实际窗口和审批回写的证据已登记。发布包升级后按双端变更 7.1–7.2 复跑。 |

### 数据库边界

- Go 执行服务按配置打开自己的连接。项目授权、运行状态、任务租约、审批、幂等回执由领域命令约束，每个 adapter 实现对应的原子更新和读取一致性。
- 启动统一执行只读版本审计。本地启动器先调用独立迁移命令应用发布批准的兼容 SQLite 脚本。团队模式通过显式升级命令执行已审阅迁移，执行服务在就绪前重新核对。
- 同引擎升级与跨引擎切换各用独立演练。跨引擎先冻结源写入，再导出、导入并校验；目标才接受写入。回退时先确定唯一写入方。目标已有新写入时，按演练确认的对账或逆向迁移恢复，保存源、目标和回执的证据。

### 2.2 执行库迁移审计

SQLite 和 MySQL 共享 `make mantis-execution-db-init`、`mantis-execution-db-status` 与 `mantis-execution-db-upgrade`。各引擎使用自己的发布 SQL 和历史账本。MySQL 发布 SQL 1 对应历史脚本 001 的生成列，SQL 2 对应历史脚本 042 的产物列。账本保留每个批次的文件摘要、开始时间、状态和完成时间。启动读取账本并检查当前模型要求的表列和索引。

在 MySQL 8.4.13.1 上，两个初始化命令返回同一份历史。使用数据库锁在第一条 DDL 提交后阻塞第二条，并终止实际升级进程。服务拒绝就绪，后续两个并行升级只产生一份成功历史。重复升级保留批次和时间。修改 SHA-256、写入未知版本和删除索引均被拒绝。原有 `TEXT` 产物列恢复到 `MEDIUMTEXT`。对旧库再执行一次门户联验，核对历史审批摘要、同一派发键和真实 Runner 新任务回写。

SQLite 的发布测试验证了空库预检、并行初始化、未知版本、摘要检测及自动回滚。团队发布脚本的 73 项测试通过，包含安装前登记 SQL 以及审计失败时禁止启动。PostgreSQL 发行清单已接入相同命令。MongoDB 和 ScyllaDB 使用各自未来的发行清单。

### 2.1 与 2.3 PostgreSQL 执行仓储复验

2026-12-13 在本机原生 PostgreSQL 16.15 上，以 `sslmode=verify-full` 连接独立的执行测试库。`pg_stat_ssl` 确认连接启用 TLS。各测试使用独立的空库，执行平台连接 PostgreSQL，派发联验中的 Hub 使用另一份 SQLite 文件。

| 验收项目 | 实测结果 |
| --- | --- |
| 同键并发派发 | 两个执行控制面实例同时提交，收到同一运行 ID。数据库中只保留一条运行。 |
| 租约与掉线接力 | 关闭 Runner 的 HTTP 连接后，按其原租约到期时间触发服务端扫描。同一个 Runner 在第 2 次尝试读取原工作区的标记文件并写入新输出。继续校验过期和前次尝试的写入被拒、事件游标可查询、产物引用与尝试匹配。 |
| 审批与 Hub 回写 | Hub 派发给真实 Shell Runner。运行 `run-1797095413391087000` 成功，输出回写到原 Hub 任务 `t_ef2b1cfd67081ccf5bce795f64ee13b37b4fef69e55f92463e4af9a54038186f` 并进入待审核。通过 Hub CLI 提交审批后，原任务变为 `done`，保留运行 ID 和证据。执行平台拒绝旧审批尝试的行为另行验证。 |
| 日志和遥测 | 在数据库侧按游标和节点查询 250 条日志，核对分页边界。遥测按来源筛选，返回对应来源的事件。 |
| 仓库合入锁 | 两个独立连接池使用同一仓库锁。验证第二个连接即时拒绝及数据库等待超时。不同仓库可以并行，原事务回滚后同一仓库可重新加锁。 |
| 聊天历史兼容 | 复验旧会话参与者、分支、定时会话改名、使用量与历史列表投影。列表只读元数据。补写聊天记录时校验版本，拒绝覆盖较新的记录。 |

首批执行 8 个 PostgreSQL 顶层用例和 9 个 SQLite 对照用例。随后以发行 SQL 建立执行库并复跑上述 PostgreSQL 业务合同。新增的运营看板测试核对交付分类、工具成功与失败、日志级别和遥测来源统计。2.1 的领域接口抽取及完整后端合同仍开放。

### 2.3 PostgreSQL 发布库初始化、恢复与团队联验

2.3 通过。团队服务可选择 `-db-driver postgres`，连接独立的 `mantis_execution` schema。三个发布 SQL 文件覆盖 109 张业务表及独立账本，初始化与升级由迁移账号执行。运行账号与备份账号单独授权。SQL 与版本、摘要、批次和时间在同一事务提交。服务启动执行只读审计，核对表、列类型、主键、索引和运行角色授权。

- 原生 PostgreSQL 16.15 `verify-full` 真库通过并行初始化、重复升级、回滚、修改摘要和未知版本。锁持有期间其他安装等待。验证故障注入后 catalog 和账本一起回滚。使用独立运行账号验证正常业务写入，修改账本与创建表均被拒绝。撤除索引后服务拒绝打开。
- 备份账号将执行 schema 导出为 `pg_dump` 自定义归档。迁移账号恢复到新库并重新应用角色授权。逐表对照账本、原运行、节点、派发键、Runner 任务和事件、产物元数据、文件及分块。恢复后的执行 API 按原派发键读回 `run-1797096093206247000`，状态为 `succeeded`。
- macOS arm64 团队归档解包后由 Chromium 复验。Hub 使用独立 SQLite。执行数据由分权运行账号写入 PostgreSQL。浏览器派发、下载产物和两节点审批均通过，原 Hub 任务进入 `review`。完整标识和归档指纹在 [团队部署记录](../deliver-mantis-execution-desktop-web/verification.md#2026-12-13-团队归档连接-postgresql-执行库)。
- 发布环境变量、角色脚本和恢复命令见 [团队部署说明](../../../docs/mantis/team-deployment.md#postgresql-执行库)。从 MySQL 导入不同数据库、真实拓扑的容量回归和生产回退按相关 OpenSpec 继续验收。

### 2.1 派发登记与运行状态持久化接口

执行 API 的派发查询和封存使用 `runstore.DispatchRegistry`。执行引擎经 `runstore.Lifecycle` 创建带派发键的运行、读写运行快照、续租并提交带版本的审批。两条路径都注入原有关系库实现。派发请求类型与 GORM 行模型分离，原表主键和索引保持一致。租约状态转换使用同一份业务规则，锁和原子提交仍由数据库适配器负责。

SQLite 独立文件、MySQL 8.4.13 和 PostgreSQL 16.15 使用同一组合同。每库通过重复请求只创建一条运行、失败事务不留下派发键、封存与派发并发只有一个结果、旧持有者不能续租或覆写和旧审批版本被拒绝的核验。PostgreSQL 使用 `verify-full` TLS。另复跑 MySQL 历史表升级、PostgreSQL 两实例派发与审批、MySQL 和 PostgreSQL 拒绝旧 Runner 写入，以及 SQLite 的项目级读取权限。

2.1 的其余领域接口仍开放。MongoDB 和 ScyllaDB 的固定 Runner 接入进度见本计划的专项交付。见 [执行存储接口三库验收回执](run-store-contract-receipt.json)。

普通 `GET /api/runs` 通过选定执行存储的摘要接口读取列表。没有项目字段的历史运行只按实际关联的需求 ID 批量查询归属，已有项目字段仍优先。保持项目授权、个人工作区隔离、历史无归属的负责人回退及返回顺序。需求归属查询出错时返回 503。普通路由的 SQLite 竞态用例通过存储注入、跨项目隔离、需求去重、故障及空列表。2.1 的 MySQL 和其余领域合同继续复验。

### 2.1 Runner 任务持久化与并发领单

执行引擎和 Runner API 通过存储接口访问任务队列、租约、事件游标和完成回执。过期接力及终态凭证清理共用同一份规则。WebSocket 重连只读取控制字段。排队取消若无法读取待清理的载荷，数据库回滚该次取消。

并发用例在 MySQL 8.4.13 复现 1213 死锁。修复将领单事务设为 `READ COMMITTED`，仅重试数据库明确回滚的死锁事务。MySQL 的 20 个独立测试库均返回一次 HTTP 200 和一次 HTTP 204。SQLite 发布库、MySQL 和 PostgreSQL 验证旧尝试不能续租、写事件、上传或完成。新尝试保留独立事件序号和产物引用。MySQL 另复验 2 MiB 任务载荷的列表与领单。

真实 Shell Runner 和团队门户通过 SQLite 完成派发、取消回执、替换派发、运行审批和原 Hub 任务回写。原任务进入待审核，产物摘要已核对。Runner 机器注册及产物分块继续由现有仓库负责。2.1 的其余领域仍开放。见 [Runner 任务存储验收回执](runner-task-store-receipt.json)。

### 2.1 项目和成员持久化接口

执行平台项目管理通过 `projectstore.Store` 读取项目、更新成员、归档和恢复、审批入组申请及管理业务域归属。关系库适配器负责事务、行锁和查询。业务域归属的冲突、权限和资源不存在通过领域错误返回。

成员版本沿用旧版摘要。替换名单时在同一事务中校验版本并提交项目和成员。仅保存项目设置时直接保留成员记录。入组批准和新增成员一起提交。聊天与运行下载的权限元数据查询在一个 SQL 语句中读取负责人和成员 ID，不读取项目设置或凭据。

SQLite 发布库、MySQL 8.4.13 和 PostgreSQL 16.15 各通过 12 轮并发替换。每轮一个更新提交，另一个返回冲突。三库也通过入组后拒绝旧名单、只修改设置时保留成员版本，以及归档和恢复后保留名单。自带的 SQLite 与 PostgreSQL 测试使用版本化发布脚本，PostgreSQL 连接验证 TLS 证书。项目写入时的需求责任人回填继续由关系库事务保证。

带部署前缀的团队门户用实际 Chromium 复验。通过 Rust WASM 保存项目说明时请求省略成员，随后用旧版本保存成员得到 409。真实 Shell Runner 通过网页审批，Hub 原任务进入待审核。撤销项目成员后，旧流关闭，重新连接和范围下载返回 403。见 [项目持久化验收回执](project-store-contract-receipt.json)。

HTTP 和仓储全量回归通过。成员查询故障时，共享聊天列表返回 500 并停止读取。故障测试已随查询切换到合并后的语句。

### 2.1 LOOP 定义、发布与历史存储

执行工作台通过 `workflowstore.Store` 读取和更新普通 LOOP、通用模板及其历史。保存时先锁定当前定义，再校验提交版本。旧定义快照和新定义同事务提交。普通 LOOP 的同时创建由主键约束处理。已经删除的 LOOP 不能从旧编辑器重新创建。存储层以领域错误返回版本冲突，工作台保存沿用 HTTP 409，复制入口沿用原有响应。

通用模板的工作流保存、角色编辑与发布共用同一行锁。恢复版本保留已经更新的角色、规则与 Skills。通用模板历史过滤同 ID 的旧项目快照。恢复通用模板要求平台管理员。通知绑定验证使用当前保存事务的连接，SQLite 单连接配置也能保存和发布带通知的 LOOP。

SQLite 发布库、MySQL 8.4.13 和 PostgreSQL 16.15 TLS 各有八个并发请求提交相同版本，普通 LOOP 的创建、编辑与通用模板编辑均仅一个写入成功。普通及通用 LOOP 的八个并发发布请求各自返回同一版本。三库还验证写入失败时历史回滚、恢复原定义、通知绑定及隔离旧项目同名快照。

团队 Web 通过实际 Chromium 及 Rust WASM 保存、读取历史、恢复、发布和复制。旧版本保存返回 409。真实 Runner 执行发布的修订 6，网页审批后 Hub 原任务进入待审核。见 [LOOP 存储验收回执](workflow-store-contract-receipt.json)。

HTTP、仓储、服务启动和执行引擎回归通过。工作区恢复测试使用其配套的本机 Chromium 夹具，另行核对旧运行仍解析到 Docker 沙箱。通用 LOOP 执行器测试使用正常构造流程注入运行存储。执行引擎复跑时仅在测试进程内屏蔽了本机 Git 全局忽略规则，保证夹具中的 `main.go` 会被提交。

### 2.1 角色、规则、Skills 与 MCP 资源

资产管理入口使用 `assetstore` 保存角色、规则、Skills、SkillHub 安装包和自定义 MCP。角色定义、历史快照以及其绑定的规则和技能共享变更一次提交。规则与角色保存核对授权时读取的项目归属。

技能元数据保存从写事务读取当前文件清单和安装来源。SkillHub 版本更新在同一个事务中核对安装来源并替换文件和清单，同时保留最新的名称与共享状态。Skills 和 MCP 的附件上传、删除及定义编辑按同一个资源行锁串行提交。MCP 批量导入核对每个条目的作用域和归属，任一条失败时整批回滚。

MCP 定义编辑保留数据库中的当前附件清单。三库并发验证刻意向编辑提交旧清单，保存仍保留刚上传的文件和清单。

SQLite 发布库、MySQL 8.4.13 与 PostgreSQL 16.15 TLS 使用相同验收用例。三库均通过角色共享失败回滚、技能包与元数据并发更新、旧技能来源拒写、MCP 定义与文件并发变更、批量失败回滚及附件清理。同一 MCP 标识的六个并发创建请求均只提交一次。

真实 Chromium 经团队门户和 Rust WASM 上传并下载 8 MiB 的 Skills 附件及 768 KiB 的 MCP 附件。核对文件与子目录内容的 SHA-256，删除后返回 404。取消 Skills 上传后原文件仍可读取。只读账号上传两类附件都返回 403。真实 Runner 完成网页审批后，Hub 原任务进入待审核。见 [资产存储验收回执](asset-store-contract-receipt.json)。

### 2.1 项目、需求与运行授权查询

执行 API 通过领域接口读取当前项目成员角色和可见项目。聊天、执行任务、运行和附件复用这些查询。适配器只返回授权所需字段，读取失败时拒绝访问。运行仅保存需求 ID 的历史记录从该需求恢复项目归属。个人工作区使用责任人校验。受项目限制的账户无法从任务列表或详情读取同时指向两个不同项目的记录。

SQLite 发布库、MySQL 8.4.13 和 PostgreSQL 16.15 TLS 均使用同一组合同验证成员撤销、归档列表、旧项目和运行归属。MySQL 额外验证大小写不同的项目标识仍服从实际成员角色。HTTP 与仓储全量回归通过。

带部署前缀的团队门户用 Chromium 和真实 Shell Runner 验证派发及审核。撤销执行平台项目成员后，旧日志流关闭，重连、产物范围下载和旧审批页面写入返回 403，刷新深链后仍拒绝访问。Hub 原任务进入待审核。见 [授权查询验收回执](access-store-contract-receipt.json)。

### 2.1 需求、评论、图片与派发预约

`bc11fd7c` 将定时派发的需求筛选、仓库、负责人及基线对齐接到选定执行库。双 SQLite 的 8 项测试通过。PostgreSQL/MySQL 连续性 24 项通过，含 PostgreSQL 两项新增回归。首次复验缺少原生沙箱，补齐后验证了回放和夹具清理。 [定时派发回执](mantis-scheduled-dispatch-52481677522-receipt.json) [真库复验](https://github.com/bingocatlion/agent-task/actions/runs/52481677522)

需求 API 和派发入口注入 `issuestore.Store`。需求、评论、图片、派发预约与删除判定使用普通 Go 类型。GORM 行定义、查询和事务由关系库 adapter 管理。图片缺失由 adapter 转成领域错误，HTTP 保留原 404 响应。既有图片表主键、元数据和二进制内容保持兼容。

评论提交与派发预约共用需求行锁，删除在同一个需求锁下清理附件、评论和任务。需求先删除时，迟到评论返回领域的未找到错误，API 映射为 404。需求和图片创建共享事务，图片写入失败时不会留下需求或部分图片。

SQLite 发布库、MySQL 8.4.13 与 PostgreSQL 16.15 使用相同合同。每种数据库以两个独立连接池验证图片顺序及回滚、派发预约重放、进行中任务阻止关闭及强制删除、历史任务要求强制确认。每库 12 轮评论与删除并发，删除后残留评论为 0。PostgreSQL 两个连接均使用独立运行账号与 `verify-full` TLS。真实 Chromium 与 Shell Runner 复跑需求创建、编辑、派发和审批。Go 仓储和 HTTP API 全量回归通过。见 [需求存储三库验收回执](issue-store-contract-receipt.json)。

### 2.1 运行评测存储与并发隔离

运行评测及进化页面的评测读取使用 `runstore.Evaluations`。启动时在同一事务校验运行已结束、检查现有评测并插入新尝试。过期尝试先落账为中断。事实与终态只更新作用域内已存在的运行中评测，运行删除与评测更新使用同一父运行锁。有效的评分和失败回执均保留已采集的事实。

评测 SSE 重连先读持久化结果。超过期限的评测在事务中标为中断，已提交的终态优先。建议结果按建议 ID 合并，已应用的回执保持原值。该合同覆盖结果持久化。建议触发的外部资产写入有自己的生命周期。

SQLite 发布库、MySQL 8.4.13 和 PostgreSQL 16.15 各用两个独立连接池提交 8 个并发启动请求，每库只提交一个新评测。三库均验证旧尝试拒写、事实保留、不同建议回执并发合并和运行删除后拒写。MySQL 另通过 10 轮 8 路启动竞态。Chromium 复验从另一实例持久化状态恢复评测结果，真实 Codex CLI 通过隔离模型端点复验实际评分与解析。见 [运行评测三库验收回执](run-eval-store-contract-receipt.json)。

复验命令为 `go test ./internal/repo -run '^Test(SQLite|MySQL|Postgres)RunEvalStoreContract$' -count=1 -v`。SQLite 自动初始化临时发布库。MySQL 和 PostgreSQL 分别通过 `MANTIS_EXECUTION_TEST_MYSQL_RUNEVAL_DSN` 和 `MANTIS_EXECUTION_TEST_POSTGRES_RUNEVAL_DSN` 连接本机 `mantis_test_*` 测试库。PostgreSQL 先按团队部署手册初始化，再用运行角色执行合同。

### 2.1 执行账号 API Token 与 Runner 注册

执行服务的 Bearer 身份验证及个人 Token 写入、查询和撤销通过 `tokenstore.Store` 注入。Runner 的机器读取、注册、会话查找、心跳、离线与注销通过 `runnerstore.Registry` 注入。关系库 adapter 保留原表和原状态更新规则。

SQLite 发布库、PostgreSQL 16 TLS 真库及 MySQL 8.4.13 通过同一合同。跨账号撤销和跨归属续签被拒绝，Token 到期与撤销后不能再鉴权，仍可查原审计记录。Runner 断开时保留原会话，换新会话或注销后原会话失效。另运行原 HTTP 的 REST、MCP、Runner 绑定、领单及退出回归。MySQL 独立空库复验覆盖 Token 生命周期、Runner 属主与会话、项目成员及历史运行归属。其余领域接口仍按 2.1 验收。

Runner 属主调整并发上限的 HTTP 入口使用选定存储的 `runnerstore.OwnedRunLimitWriter`。关系库在原入队锁事务内核对当前属主，并以属主限定更新。SQLite 发布库、经 `verify-full` TLS 校验的 PostgreSQL 16.15、MySQL 8.4.13 和 HTTP 竞态测试覆盖旧属主写入被拒、移除后返回 404、默认上限、零值不限和选定存储返回的错误。该合同已通过三库复验，2.1 的其余领域仍保持开放。见 [Runner 并发上限与存储权限验收回执](execution-owner-run-limit-and-access-contract-receipt.json)。

候选 `7bbd81f8` 把 CLI 启用状态与认证方式合并为选定 Runner 仓储的归属校验事务。普通和固定 HTTP 入口共用命令。双 SQLite 验证同 ID 主库隔离、外账户拒绝、错误组合不部分落库及心跳保留配置。隔离 MongoDB 7.0.34 副本集和 ScyllaDB 2025.1.17 分别以事务和注册代次条件写入通过实库回归。共 5 项 Go race 用例通过，无跳过，夹具均清理。9 个文件逐项核对后合入 `4ee69f86`。后续候选 `6ecce0e4` 在 SQLite、MySQL 8.4.13 与经过 TLS `verify-full` 的 PostgreSQL 16.15 上使用两组连接测试心跳与配置并发更新。三个后端均保留两项配置、CLI 版本和沙箱能力，跨账号及无效组合均拒绝。3 项顶层和 6 项子用例通过，无跳过。合同已合入 `be415966`。 [Runner 权限与偏好回执](runner-runtime-preferences-verification-receipt.json)。

候选 `4f9fb872` 把 Codex 和 Claude Code 的账号模型目录接到普通及固定执行 API。归属人可保存、读取和清空各提供方目录，事务内重新核对账号登录模式。固定执行的实时探测校验本 API 上的 Runner 连接归属与会话，轮换后的旧结果被拒绝。现有跨 API 工作区转发没有这组授权凭证，实时模型发现需要 Runner 连接在处理请求的 API。MongoDB、ScyllaDB 和 MySQL 真库及 HTTP 竞态共通过 8 项顶层和 4 项子用例，无跳过。12 个文件核对后合入 `9f1529b6`。PostgreSQL TLS 和 SQLite、MySQL 的模型目录已通过仓储合同复验。 [模型目录三库回执](mantis-runner-model-catalog-51913939525-receipt.json)。 [Runner 模型目录回执](runner-login-model-catalog-verification-receipt.json)。

固定执行模式已接入 Runner 和 CLI 维护路由。主库和执行库出现同名机器时按选定注册库核对归属，发送更新请求前复核已连接会话，外部账号和旧连接无法发送更新。MongoDB 真实 HTTP 入口通过权限用例，ScyllaDB 完整执行 API 通过新构建 Runner 的维护状态查询与终端输出回归。首轮 ScyllaDB 夹具只挂载机器领单路由，维护请求返回 404，改用完整服务后两项复跑通过。共 7 项顶层用例通过，无跳过，已合入 `d4689687`。真机仅查询维护状态，未执行实际升级。 [固定维护验收回执](runner-fixed-maintenance-verification-receipt.json)。

MongoDB 固定执行版已接通个人及项目默认 Runner。选定库拒绝越权项目写入，撤销共享后该机器不再作为项目默认。真实 Chrome 在 MUI 发起运行时预填已保存的机器，手动选择仍优先。模拟只有默认偏好接口返回 501 时，机器列表仍可用，未支持的默认设置入口隐藏。固定执行前端构建与 MongoDB 7.0.34 的真库竞态、浏览器验证均通过，现有 WASM 操作无需重建。8 个文件核对后合入 `1404b419`。 [默认 Runner 验收回执](runner-fixed-defaults-verification-receipt.json)。

ScyllaDB 固定执行版接通同一偏好 API。个人默认和按项目设置的机器或自动分配保存在私有账户档案，用账户修订号做条件写入，沿用现有 CQL 目录。并发更新保留独立项目偏好及身份资料。读取按当前项目成员角色、机器共享和归属人权限筛选有效默认。撤销共享或降级后，仍有权使用的个人机器可以接替。候选 `dccfa066` 在 ScyllaDB 2025.1.17 通过 4 项顶层及 3 项子用例，覆盖完整 HTTP 派发、审批和实时输出，已合入 `de3fe991`。旧版进程重写账户档案会丢弃新增偏好字段，跨库迁移与降级保留按 4.4 核对。 [ScyllaDB 默认 Runner 验收回执](runner-fixed-defaults-verification-receipt.json)。

同一候选在 MongoDB 7.0.34 真库复跑固定执行默认选择、团队共享权限及关系型 Runner 离线、旧版本拒绝用例，共 3 项顶层及 4 项子用例通过。两个数据库夹具均已清理。 [共享 API 回归回执](runner-fixed-defaults-verification-receipt.json)。

### 2.1 聊天生成和工具审批存储

聊天生成的启动、运行快照、心跳、可见状态、诊断、取消、引导、回复提交及工具审批通过 `assistantstore.Generations` 注入。关系库继续在事务内核对会话归属和当前生成 ID。回收超时生成时，只有确认提交中断状态的调用才返回关联工作区租约。模拟事务回滚时，原生成和租约保持可用，重试后正常收敛。

SQLite 通过生成生命周期、回滚故障注入、SSE、工具审批和诊断 HTTP 回归。PostgreSQL 16.15 经 `verify-full` 校验并发引导只接受一次、取消后的回复被拒以及旧生成无法覆盖新回复。MySQL 8.4.13 在两个隔离空库中复跑并发引导、取消及替换后的旧回复拒写。两个连接池还核对工具审批可跨 API 读取、生成快照不会覆盖已提交决定、取消后撤销原审批资格。2.1 的其余领域合同保持开放。见 [MySQL 聊天生成和工具审批回执](mysql-assistant-generation-approval-parity-receipt.json)。

复验并发引导和回复写入可用 `go test ./internal/repo -run '^TestAssistantGeneration(CoordinatesSteering|ReplyRejectsCancelledAndReplacedWriters)$' -count=1 -v`。PostgreSQL 子项分别使用 `MANTIS_EXECUTION_TEST_POSTGRES_GENERATION_STEER_DSN` 和 `MANTIS_EXECUTION_TEST_POSTGRES_GENERATION_REPLY_DSN` 指向独立空库。若需复验回滚路径，可单跑 `TestReapAssistantGenerationRetainsLeaseWhenCommitFails`。

团队候选归档校验 95 个文件。解包后用 Chromium 和真实 Codex Runner `runner-wLaztvwDA8T8OhdJ` 完成生成 `afdnjmbavo6xdk`，刷新恢复原回复，切换项目隔离会话，退出后原会话失效。该归档为当前源码树的 macOS arm64 候选包。见[聊天生成存储验收回执](execution-generation-storage-receipt.json)。

### 2.1 聊天会话历史存储

聊天会话详情、历史尾部、摘要、共享会话、分支、改名和删除通过 `assistantstore.History` 接入现有 SQL 仓储。会话或分支的旧版本提交继续按原规则拒绝。运行绑定会话的共享权限和普通项目会话的链接只读规则保留。生成租约和生成提交沿用已有 `assistantstore.Generations` 合同。此次改动无需迁移数据库。

SQLite、MySQL 8.4.13 与 PostgreSQL 16.15 各用两个连接验证旧会话字段、原作者、共享根会话、过期回执、分支版本和隔离删除。PostgreSQL 使用版本 5 的发布库，运行账号通过 `verify-full` 与 TLS 1.3 连接。实际 HTTP 路由验证读和改名均命中注入的仓储，私聊对其他账号返回 404，普通项目链接只读访问通过，越权改名返回 403。三库、路由及 15 项兼容回归均通过。完整 2.1 仍开放。[聊天历史三库验收回执](assistant-history-sql-contract-receipt.json)

### 2.1 聊天定时任务存储

手动执行和后台定时扫描共用选定的任务仓储。仓储在数据库中核对当前任务并提交唯一认领，结果与通知待发记录在一个事务中保存。旧尝试无法覆盖新认领或清理新会话。旧格式的运行中记录沿用 4 分钟接管规则。新认领使用原 JSON 字段保存 31 分钟租约，覆盖 30 分钟执行超时，无需迁移。已发出的外部调用仍可能自行完成。

SQLite、MySQL 8.4.13 及校验 TLS 主机名的 PostgreSQL 16.15 通过同一竞态合同。HTTP 通过手动与定时仓储注入、旧结果拒绝、任务读回与到期判断、旧计划任务清理。首轮有两个旧清理调用未找到方法，恢复兼容入口后完成三库与四项 HTTP 复验。完整 2.1 仍开放。[聊天定时任务三库验收回执](assistant-scheduled-task-store-receipt.json)。

### 2.1 会话 MR 交付存储

聊天结束后的合并请求查询、认领和需求写回通过执行存储接口调用。关系库在同一事务内保留原归属和首位登记者，更新需求交付列表。SQLite、MySQL 8.4.13、TLS PostgreSQL 16.15 各通过旧记录和项目范围、并发唯一认领以及写入失败回滚三项合同。首次 HTTP 测试发现已绑定需求的共享会话返回 409，修复后继续核对数据库中的当前关联，拒绝迟到的旧会话写入。真实 HTTP 路由的成员请求返回 200，跨项目账号返回 403。选定存储接收变更，主连接保持原数据。11 项 HTTP 回归与 17 项交付回归通过。 其余执行领域继续按 2.1 验收。[三库与 HTTP 验收回执](conversation-mr-storage-contract-receipt.json)。

### 2.1 工作区租约、检查点与恢复

执行引擎与 HTTP 入口共同注入 `runstore.Workspaces`。前台租约、后台保存和异步恢复使用同一存储接口。关系库 adapter 保留原表和写入规则。检查点元数据与归档流分开读取，HTTP 响应隐藏租约令牌和存储标识。

恢复、准备状态、工作区详情、文件与目录读取已通过领域接口接入 MongoDB 独立固定执行 API。SQL 与 MongoDB 共用这些 HTTP 路由。固定执行工作区的文件编辑、终端及带仓库的准备后续接入。MySQL 的这批 HTTP 路由仍需对照既有迁移库复验。ScyllaDB 的工作区检查点 adapter 在 4.2 继续交付。

本机两个真实 API、独立 Worker 和 Runner 通过一个 MongoDB 副本集恢复工作区。Runner 连接 API A，并在原运行审批前保存由真实文件生成的检查点。原终态工作区清理成功后，API B 通过配置的对端向同一个 Runner 发起异步恢复。API A 查询到已就绪，API B 读回原文件。小文件与 6 MiB 文件的 SHA-256 和原始内容一致。只读成员可以读取，恢复需要项目写权限。跨项目请求被拒绝，恢复响应隐藏存储标识。

对端在发出恢复请求前核对 Runner 会话、原运行绑定和当前租约。发送后的响应不确定时，保留原操作的边界。成功恢复的工作区按空闲保留期回收。普通运行完成后的首次清理沿用原路径。版本库使用原 MongoDB 目录和审计历史。见 [MongoDB 工作区 HTTP 验收回执](mongo-workspace-http-portability-receipt.json)。

双 API、独立 Worker 和真实 Runner 的端到端竞态复验连续三轮通过，最终二进制也重新通过。最终档案通过七个 MongoDB 分块写入。工作区仓储的保留期、释放、租约及历史数据定向用例通过三轮。单节点 MongoDB 仓储回归通过 97 项，大文件技能包、提交响应故障和多成员主节点切换共 6 项选测留待对应环境。SQLite 的工作区权限、异步恢复重连和运行订阅复验通过。

SQLite 定向复验覆盖租约冲突、过期恢复后拒绝旧完成请求、回收和 HTTP 权限。SQLite 与 PostgreSQL 16.15 使用同一归档合同。大归档分块读回成功，中断保存保留旧归档，旧令牌不能写入，损坏分块能被检测，重新发布及删除运行会清理旧分块。PostgreSQL 使用 `verify-full` TLS 和实际发布迁移。

macOS arm64 团队候选归档校验 95 个文件。Chromium 和实际 Runner 在站点根路径及团队前缀复验文件读写、Git 历史、终端、只读权限、版本冲突和关闭后释放。MySQL 8.4.13 隔离实例补验分块归档与跨连接退避。2.1 的其余领域验收保持开放。见 [工作区存储验收回执](workspace-store-contract-receipt.json)。

复验可用 `go test ./internal/repo -run '^Test(PostgresWorkspaceCheckpointChunks|WorkspaceCheckpointChunksAtomicRoundTrip)$' -count=1 -v`。PostgreSQL 子项通过 `MANTIS_EXECUTION_TEST_POSTGRES_WORKSPACE_DSN` 指向独立空库。

### 2.1 运行产物和 Runner 文件传输

执行引擎的节点输入、工作区恢复和提示词读取，以及 HTTP 的 Runner 文件传输和浏览器下载，统一使用 `runstore.Artifacts`。兼容知识库读取使用同一产物读取合同。关系库继续按运行 ID 隔离文件，上传完成后提交不可变清单。重传以原清单应答，客户端无法用重放覆盖已提交文件。旧版内联产物和跨分块的字节范围继续可用。

SQLite 发布库和 PostgreSQL 16.15 通过同一合同。中断上传没有留下已提交清单，随后可用同一 ID 重传。测试读取二进制内容、跨分块范围及旧内联数据，拒绝跨运行读取。MySQL 8.4.13 隔离实例通过相同产物合同，并验收旧产物列兼容和提交回滚。定向 HTTP 用例通过，HTTP 全量回归在 240 秒超时前完成了 1,492 个顶层用例。

校验 macOS arm64 团队候选包 95 个文件。解包后从旧工作台复验审批、产物预览和下载，下载的 SHA-256 与服务端一致。只读成员写入返回 403，退出后访问接口返回 401。见 [运行产物存储验收回执](run-artifact-storage-receipt.json)。

### 2.1 运行日志、遥测和事件游标

引擎订阅、遥测事件 ID 去重、运行页的日志和遥测查询、日志导出与 SOP 建议读取共用 `runstore.Timeline`。运行状态与新增观测仍一起交给原运行事务提交。保留原有 API 字段、SSE 帧、数据表和版本化迁移。SQLite 在数据库内按序号分页和筛选，无需把整个运行历史读入 Go 进程。

SQLite 发布库、PostgreSQL 16.15 和 MySQL 8.4.13 验证 250 条日志的正向和反向游标、只读 80 条的订阅快照、观测 ID 的运行范围，以及旧版和当前 Hooks、OTLP 来源。SQLite 另验缺少来源的旧记录和损坏行。真实 Chromium 复验 Rust WASM 同时恢复日志与遥测游标、过滤重复帧和撤销权限。HTTP 全回归拆为 8 个进程，1,506 个顶层用例通过，26 个按用例条件跳过。

本机 Apple M4 Pro 上对 8,000 条日志读取 100 条。3 轮各 12 次的每轮平均耗时中位数为 91.1 ms 和 2.5 ms，对应此前的全量加载和当前数据库分页。这份测量用于比较本地仓储实现。团队服务端容量门槛按 7.5 单独验收。见 [日志与遥测存储验收回执](run-timeline-storage-receipt.json)。

### 2.1 运行控制决定与实例注册

运行暂停、取消及队列取消进入运行生命周期存储接口。审批、继续、打回和重试提交时核对读取到的运行版本。运行快照、决定、产物引用和控制标记在同一事务提交。旧版调用未传节点预期时同样核对运行版本。旧 Worker 写回不能回退版本。已经提交的取消优先于后到的暂停和继续请求。

执行实例注册通过独立接口读写心跳和控制地址。过期实例及仅提供 API 的进程不会接收 Worker 唤醒。SQLite 发布库、PostgreSQL 16.15 TLS 与 MySQL 8.4.13 验证旧版本拒写、取消保持、实例过期和租约接手。SQLite 故障注入确认审批回滚时保留暂停标记及旧工作区编辑记录，重试后一次提交。HTTP 复验在取消等待期间返回 409。

校验 macOS arm64 团队候选包 95 个文件。Chromium 中成员从 Hub 派发，真实 Codex Runner 产出 42，管理员完成执行节点审批和 Hub 审核，原任务变为 `done` 并回写原 `tasks.md`。只读与跨团队权限复验通过。见 [运行控制与接力验收回执](run-control-store-receipt.json)。

### 2.1 名额预留、恢复扫描和工作区绑定

执行引擎的名额预留、等候队列、自动分配和释放名额，以及控制面的 Runner 负载读取，使用独立的存储合同。工作区编辑、首次绑定、迁移绑定和清理使用同一工作区合同。恢复扫描只列出可恢复状态的运行头，需要判断或恢复节点时再读运行图。

SQLite 发布库、PostgreSQL 16.15 和 MySQL 8.4.13 各用两个独立连接池竞争单个名额。释放名额后只有队首任务进入运行，其余保留排队。MySQL 另通过跨目标自动分配和工作区编辑写入串行化复验。

运行租约到期后，续租、迁移绑定和清理标记复位一并拒写。同一实例必须重新取得新一代租约，旧一代仍不能改写。执行服务确认真实 Runner 后，从已校验的 macOS arm64 候选包复验站点根路径和团队前缀下的工作区读写、权限、旧保存冲突和关闭释放。见 [运行名额与工作区绑定验收回执](admission-workspace-store-receipt.json)。

### 2.1 预览归档与访问会话存储

预览服务显式注入 `previewstore.Store` 和运行读取接口。数据库 adapter 管理归档记录、内容寻址对象、工作区保留和访问会话。HTTP 的预览查询复用同一服务和存储接口。

本地归档在一个事务内取得租约及对应快照。发布、失败和跳过按原租约及令牌验证当前持有者。接手后旧 Worker 无法覆盖新归档。Runner 上传开始后发生令牌轮换时，迟到请求也无法发布。发布只更新归档字段，并发保存的后端地址保持原值。

SQLite、MySQL 8.4.13 和 PostgreSQL 16.15 各用两个连接池同时提出 8 个归档请求，每库只取得一份租约。三库验证租约到期接力、旧令牌拒绝、归档内容读回和删除预览后清理会话。Chromium 使用既有归档夹具复验同源会话和 ZIP 下载，原生引擎复验删除运行后撤销会话。Docker 路径曾出现守护进程超时，原生路径在没有 Docker CLI 的进程环境完成。见 [预览归档三库验收回执](preview-store-contract-receipt.json)。

复验命令为 `go test ./internal/repo -run '^Test(SQLite|MySQL|Postgres)PreviewStoreContract$' -count=1 -v`。MySQL 和 PostgreSQL 分别通过 `MANTIS_EXECUTION_TEST_MYSQL_PREVIEWSTORE_DSN` 和 `MANTIS_EXECUTION_TEST_POSTGRES_PREVIEWSTORE_DSN` 连接本机隔离测试库。

#### 共享归档的发布和回收

内置数据库归档发布在同一事务中更新预览引用与内容对象。回收时先锁定摘要对应的对象，再核对当前有效引用。回收先提交时，仍有效的发布请求会在同一事务补回对象；发布先提交时，回收保留对象。过期和删除从数据库读回实际脱离的摘要。只记录内容摘要的历史行也参与引用检查。

三库各复验 12 轮同摘要发布与回收并发、共享对象保留、最后引用移除和失败回滚。服务层复验替换一项预览后另一项仍可读取。旧租约发布及对象写入失败均未留下半成品。会话创建与回收锁定同一预览，删除后的迟到请求无法创建会话。Chromium 在无 Docker 的原生环境核对 ZIP 内容和摘要。历史孤儿对象的批量清扫和混合服务版本并发仍需单独复验。见 [共享归档回收验收回执](preview-blob-gc-receipt.json)。

### 2.1 Git 主机信任存储接口

`b4e66677` 将个人 Runner 沙箱权限和 Git SSH 主机公钥预览接入选定 Runner 仓储。双 SQLite 通过 12 个测试事件，核对同 ID 异归属、写后会话读回、重新绑定和旧连接拒绝。 [Runner 管理回执](mantis-runner-admin-authority-52504615565-receipt.json)

`b5fd4b21` 修正工作流解析 Git 提交身份时的 HTTPS 主机授权来源。双 SQLite、PostgreSQL 和 MySQL 8.4.13 均通过同一主机配置不同授权地址的回归。两项真库专项分别验证实际选库、项目范围和旧库隔离。 [SQLite 与 PostgreSQL 回执](mantis-workflow-git-authority-52488843687-receipt.json) [MySQL 回执](mantis-workflow-git-authority-mysql-52491084044-receipt.json)

`b9f2fe0c` 将已有通知卡片、答复和审批的运行状态读取接到选定执行库。双 SQLite 复验答复、审批、已关闭需求、跨项目请求和运行引擎选库不一致。HTTP 66 个通过事件，通知服务和机器人交互 242 个通过事件，其中四项独立故障夹具条件跳过。本次验证范围为已有通知回执和运行控制。 [专项回执](mantis-bot-run-authority-52493574574-receipt.json)

执行 API 通过 Git 主机信任接口读写 SSH 信任和明文 HTTP 授权。Runner 按主机与端口读取同一信任存储的 `known_hosts`。原 SQL 记录、管理员权限和修订号格式沿用既有合同。PostgreSQL 16.15 真库在修正前返回 `42883`。新谓词按 UTF-8 字节对照主机和修订号，SQLite 与 MySQL 沿用原比较。见 [PostgreSQL 字节函数](https://www.postgresql.org/docs/16/functions-binarystring.html)。

SQLite、MySQL 8.4.13 和 TLS PostgreSQL 16.15 通过 SSH、HTTP、HTTPS 九种组合。两套连接竞争同一修订号时只有一次提交。旧 SSH 修订号、明文 HTTP 授权端口和 Runner 作用域保留。HTTP、Runner 和 Engine 定向回归共 15 项通过。 更改无需新增执行目录版本。见 [三库验收回执](git-host-trust-storage-contract-receipt.json)。

## MVP 3 Rust SDK 与双端绑定

| 编号 | 开始条件 | 交付物 | 验收 |
| --- | --- | --- | --- |
| 3.1 | 1.2–1.3 | 扩展 `sdk/rust` 的 `PlatformClient`，从固定的 OpenAPI 输入生成类型化操作。共用标识、分页、命令 ID 和错误模型。 | Cargo 合同测试用同一夹具验证请求体、路由和响应解码。重复生成结果一致。生成差异可由 CI 检出。 |
| 3.2 | 3.1 基础操作 | Tauri 原生会话和 Web WASM 传输。覆盖取消、SSE 恢复、重连、流终止及二进制上传下载。 | 原生侧使用系统安全存储。Web 使用同源 HttpOnly 会话，保留前缀及写请求防护。两端核对相同操作的响应与错误。 |
| 3.3 | 3.1–3.2，双端变更 3.5、4.2 | 把第一方 MUI 的运行闭环和管理操作逐批接到两个 Rust 绑定。React 保留 UI 状态和交互。 | 真实 WKWebView 和浏览器分别走项目、LOOP 发布、派发、审批、日志与产物。再核对管理页权限和操作清单。 |
| 3.4 | 3.1–3.2 | 迁移聊天及仍在支持范围内的旧入口。接续既有 OAuth 会话与助理事件。 | 打开已有会话并启动实际对话。模型加载、事件流、取消及旧书签均通过。用同一退出动作核对两端的会话失效。 |
| 3.5 | 3.3–3.4 | CI 比较业务调用清单与 Rust 绑定，隔离显式的传输层和会话引导入口。 | 用新增直调及漏掉生成操作的改动验证 CI 会失败。对照桌面原生、Web WASM 和受支持旧入口的真实合同用例。 |

### 2026-12-13 首批运行与审批接入

从 `docs/api/openapi.yaml` 生成 17 项执行操作的 HTTP 方法和路径。包括按项目列出运行、启动、详情、节点审批与打回、暂停与恢复、工作区恢复查询，以及带幂等键的派发、查询和封存。审批保留节点状态、尝试次数和重做次数。原生调用复用当前 Tauri 会话，浏览器由 Rust WASM 同源发起请求，继续使用 HttpOnly Cookie。

团队门户在真实 Chromium 加载 `/team/mantis/assets/mantis_execution_bg-CdG6gySp.wasm`。执行库使用 PostgreSQL 16.15 和 `verify-full`，Hub 使用独立 SQLite。真实 Shell Runner `runner-xax5NgWnThVEVuC5` 执行网页派发 `runner-dispatch-9f316bd247ebeff61497b30378979be5`。下载产物并审批两个节点后，原运行 `run-1797097451960288000` 的 Hub 任务 `t_7ff251c8d9950fba328ad216e0b711b8868946f3a20f0ef14eb3eee79622f630` 进入 `review`。同轮核对登录退出、OAuth 回跳重放、只读写入、跨项目写入和撤权。产物 SHA-256 为 `9dfaf6495f4a60fb8adc3e6b9c07269ab4fd493ad7dddceaa913061343561bc5`。

本地自签 macOS WKWebView 使用两套 SQLite 与当前工作树构建的 sidecar。通过 Tauri 原生 Rust 绑定读运行并批准节点。真实 Codex Runner `runner-Xp0o04Yo9sAlR6V6` 返回 42，Hub 原任务 `t_668553e81139ec4097e8ad38c9d84f0fba441d45e819cfe5c625f3cf13267ab4` 审核至 `done`。运行 `run-1797098318825801000` 和节点 `review` 重启后可恢复，`tasks.md` 回写摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。

清单保留 3.1–3.5 的完整验收条件。二进制上传、聊天、管理及旧入口待继续迁移。

### 2026-12-13 执行身份与项目设置

已生成 25 项操作，新增执行身份查询、密码登录、注册、退出及项目列表、详情、创建和更新。网页通过 WASM 使用原会话 Cookie；本地 Tauri 通过同一操作表构建登录和注册请求，原生进程继续管理本机会话。项目设置请求沿用已有字段，省略成员名单时保留原名单。明确提交空名单和 `membersVersion` 才会尝试清空名单。

- 团队 Chromium 在 `/team/mantis/` 通过 WASM 登录和退出，核对 HttpOnly Cookie 的作用范围。成功保存 `portal-first` 的项目描述，成员名单保持一致，使用旧成员版本的请求返回 409。原任务 `t_268a7224474b98621fcbb33449a91ad6fc5eed4dc1ff736ed76c658771a82067` 由真实 Shell Runner 执行，网页批准两个节点后进入 `review`，运行 `run-1797098931127703000`。
- 独立 `/execution/` 使用 Chromium 从 MUI 创建项目 `project-45750d2b8d7d38689d4b8ed690f356dc`。请求携带对话框生命周期内稳定的项目 ID。创建成功并跳转到详情，刷新后读回原 ID。
- 真实 WKWebView 使用原生 Rust 操作注册本机账号、创建同名项目、读取详情和保存项目描述。Codex Runner `runner-tHlJJDpHOMZYNnTd` 执行 `run-1797099361185424000`，节点经桌面审核，Hub 任务 `t_27222e60de81622fd435f67e22ec57efc82187b0de695e2ceddda8c507c0e425` 进入 `done` 并回写原清单。关闭窗口重开后，原账号、描述、绑定、运行和审批均可核对。复验包在锁屏环境启用验收用 `backgroundThrottling: disabled`。正式构建沿用系统默认策略。

### 2026-12-13 Hub 派发、审核与清单回写

Tauri 原生绑定和 Web WASM 共用九项 Hub 操作，覆盖派发、恢复、对账、派发回执读取及审核。桌面的派发 Token 保存在原生凭证存储，绑定当前项目及 Agent，只能读取任务派发、提交和恢复。网页团队入口用同源 Cookie，并通过原项目路径访问 Hub。单项及批量审核保留原提交版本和审核请求编号。

- Chromium 向 Hub 派发后丢弃已提交响应。重试携带同一请求和绑定，`runner-dispatch-58f7dd69e4d75c28a5fa03bb58c8961b` 只产生 `run-1797099954607636000`。原任务进入 `review`，历史尝试和新尝试仍指向各自回执。
- PostgreSQL 16.15 Hub 使用验证 TLS 的团队复验中，真实 Codex Runner `runner-Lo3lHYamrmyYuGHa` 返回 42。管理员批准节点，再对运行 `run-1797099953098589000` 的原任务审核。丢弃已提交审核响应后，浏览器重试 `review-750458b2ee5d005fc15a82b1391b1b6b`，仅留一条批准记录。只读和跨团队的相应写请求仍被拒绝。
- Rust `HubClient` 读取待回写条目，保留仓库、路径、指纹和提交版本，并校验确认编号、文件摘要及条目数量。团队验收用 Rust 测试驱动更新隔离 Git 仓库中的 `openspec/changes/team-codex/tasks.md`，只勾选 1.1。用同一确认向真实 Hub 提交两次，回执一致，待回写列表清空。桌面复验使用现有 Go `mantis-hub sync` 写入文件。

### 2026-12-13 Hub 看板启动和任务详情

原生 Rust、团队 WASM 共用身份、项目列表与创建、看板聚合启动、任务详情五项 Hub 操作。原有聚合启动保留一次请求返回身份、项目和首屏的行为，兼容旧 Hub 的分步请求路径继续可用。任务详情根据当前连接的项目范围构建路径，委托执行凭证的授权范围保持限定。

团队 Chromium 复验登录 401、撤权 403、成员冲突 409、派发超时提示和原请求重试。浏览器在原节点审批后可打开同一 Hub 任务，具有工作区权限的 Rust SDK 进程确认原清单回写。原生 WKWebView 在该轮使用既有 CLI 写入本地清单。见[首批团队 SDK 验收记录](../deliver-mantis-execution-desktop-web/verification.md#52-团队-web-首批-rust-sdk-验收)。

后续本地 Tauri 回写通过 SDK 查询当前获批条目，调用原有文件校验与原子写入，再确认仓库相对路径、提交版本和文件摘要。确认响应丢失时，SDK 用同一确认编号重试。见[原生 SDK 验收记录](../deliver-mantis-execution-desktop-web/verification.md#51-本地-tauri-首批-rust-sdk-验收)。

### 2026-12-13 运行日志、SSE 和产物下载

OpenAPI 路由新增日志分页、遥测分页、运行 SSE、完整日志导出和产物读取五项。SSE 使用独立的遥测与日志游标。MUI 按序号合并事件，收到截断的增量时通过分页补齐缺口。Web WASM 同源读取。桌面通过三条原生操作打开、读取和关闭流，每次最多返回 128 KiB。取消、退出和切换执行会话会关闭本地流并中断上游读取。

产物接口按 HTTP 范围读取。数据库中的产物按存储分块定位，避免从文件开头读取到请求偏移。旧内联产物也支持范围读取。浏览器保存文件使用原生下载能力，Rust SDK 生成相同部署前缀下的路径。

- Chromium 第一次运行 SSE 请求被中止，使用原 `after=11` 和 `logsAfter=11` 重连。真实 Runner `runner-1ErL-eJQlJ7XLyhx` 的运行 `run-1797100926825502000` 写出 8 MiB 文件，SHA-256 为 `45ed7ee7c7cb0955ad4f3392129b2e71fa9b67e95fcd0b69f95319780adc2ab4`。WASM 请求跨 4 MiB 存储块的 `bytes=4194300-4194307`，服务返回 `206` 和精确的原字节。
- 真实 WKWebView 读取 Codex 运行 `run-1797100668896850000` 的首个 SSE 事件并取消。服务日志确认该流先于节点审批结束。随后完成 Hub 审核、清单回写和重启恢复。验收使用锁屏环境的测试用 Tauri 配置。
- 真实 WKWebView 的第二次运行 `run-1797101124175981000` 也完成 8 MiB 产物的全文摘要和跨分块读取校验。审批完成后，Hub 原任务为 `done`，重启恢复该运行的审批入口。
- 执行服务对已打开的运行 SSE 与产物传输定期重新校验会话和项目权限。存储按块查询，客户端停顿时及时归还数据库连接，SQLite 单连接配置下仍可写入成员变更。产物保留精确字节范围与长度，并禁止缓存，客户端可识别因撤权中断的文件。
- 团队 Web 撤销只读成员之后，运行 `run-1797101794698344000` 的旧流结束，WASM 重连和范围下载均返回 `403`。实际 HTTP 测试覆盖进行中的下载中断，以及 API Token 撤销后的流关闭和 `401` 重连。
- 自签 WKWebView 切换至同一版执行服务后复验真实 Codex 运行 `run-1797101870991783000`。流取消、全文 SHA-256、范围下载、Hub 回写和重启恢复通过。
- `uploadSkillFiles` 和 `uploadMcpFiles` 统一使用 OpenAPI 生成的 Rust 路由。WASM 发送同源 multipart，Tauri 通过受会话约束的二进制 IPC 分块写入原生 multipart。关闭当前执行连接时取消该连接的上传。
- 真实 Chromium 和 WKWebView 均写入并读回 8 MiB 的 Skills 附件与 768 KiB 的 MCP 附件。双端的文件长度、SHA-256 和零字节文件清单一致。桌面中途取消上传后原文件摘要保持一致。团队 Web 只读账号上传两类附件均为 `403`。参见 [双端上传验收记录](../deliver-mantis-execution-desktop-web/verification.md#skills-和-mcp-附件上传)。
- 两个运行游标分别前进。客户端过滤已交付序号，旧运行版本不能覆盖较新的状态。Web 退出及原生执行连接变更都会终止旧传输。双端传输用例已通过 5.4，范围见 [重放与身份切换验收](../deliver-mantis-execution-desktop-web/verification.md#54-断线重放和身份切换)。各发布入口的绑定覆盖继续在 3.3–3.5 验收。

### 2026-12-13 LOOP 设计器迁移

Rust 新增基于 OpenAPI 的 11 个操作。列表和详情使用 `listWorkflows`、`getWorkflow`。保存、复制、发布使用 `upsertWorkflow`、`cloneWorkflow`、`publishWorkflow`。修订历史使用 `listWorkflowRevisions`、`getWorkflowRevision`、`restoreWorkflowRevision`。角色和沙箱使用 `listAgents`、`listSandboxProfiles`、`listWorkflowTemplateAgents`。

设计器、运行和需求的 LOOP 选择器、本机绑定及调度表单共用这组操作。Rust 保留定义的附加字段、节点脚本、画布位置及连线参数。团队 Web 实测旧修订保存返回 `409`。真实 Runner 和本地 Codex Runner 均执行了从设计器发布的修订 6。见 [LOOP 设计器双端验收](../deliver-mantis-execution-desktop-web/verification.md#53-loop-设计器)。

### 2026-12-13 聊天工作台 SDK 迁移

聊天工作台通过 OpenAPI 生成的 12 个 Rust 操作加载模型、读写会话并管理生成。SSE 与轮询使用同一生成资源，分别保留事件订阅和消息游标。发起生成保留原客户端请求 ID、模型及执行机器参数、会话上下文和消息附件引用。保存会话保留原来提交的字段。

独立执行服务的 Chromium 验收覆盖真实 Codex 回复、页面刷新后恢复和第二轮取消。团队门户使用同一组 Rust WASM 操作，带前缀的 Chromium 验收覆盖真实回复、刷新恢复、项目隔离和注销。Tauri 主窗口复用聊天渲染器，经现有执行连接调用 Rust 原生绑定，真实 WKWebView 完成回复和原会话链接恢复。见 [聊天工作台验收](../deliver-mantis-execution-desktop-web/verification.md#53-团队门户内的聊天工作台)。

聊天附件新增 OpenAPI 上传和读取操作。WASM 使用浏览器 multipart，Tauri 复用现有二进制上传和预览传输。桌面下载通过 Rust 写入临时文件，成功后以无覆盖方式保存。Chromium 和 WKWebView 实测上传、图片和文本预览、下载后的文件内容。见 [聊天附件验收](../deliver-mantis-execution-desktop-web/verification.md#53-聊天附件)。

嵌入的 LOOP 助手从共享 Rust 模型接口读取项目默认执行机器和可用模型，复用会话、生成与 SSE 绑定。两个客户端均由真实 Codex 生成建议，在用户确认后保存画布。团队门户已验证发布及跨 LOOP 会话拒绝。3.4 继续覆盖其余旧入口与共享 OAuth 会话验证。见 [LOOP 编排助手验收](../deliver-mantis-execution-desktop-web/verification.md#53-嵌入的-loop-编排助手)。

旧工作台身份、项目、LOOP、运行、审批、模型、日志和产物操作已复用 Web WASM。Chromium 使用真实执行服务验证旧书签和发布开关回退，并比对审批后读取的产物字节。网络失败测试校验已迁移的审批操作只提交一次。运行流复用了 MUI 的续读和去重，评测流实测可从已持久化的运行中记录恢复到完成结果。平台 CI 已配置复验。部分上传下载、高级管理操作及独立协议页面继续按 3.4 验证。见 [兼容工作台验收](../deliver-mantis-execution-desktop-web/verification.md#53-兼容工作台的共享-rust-sdk)。

### 2026-12-13 兼容工作台 Runner 与资产文件

兼容工作台沿用共享 Rust WASM 的执行机器和资产调用。原有个人筛选、带提供方的维护状态、部分运行时更新及项目默认模式都进入 Rust 请求合同。账号模型的探测和保存在 OpenAPI 中登记，生成路由覆盖响应权限。Skills 和 MCP 的文件正文沿用原附件服务，浏览器通过 Rust 绑定构建 multipart、预览和下载路径。

真实浏览器验收记录 Runner 并发与角色权限、含中文和特殊字符的附件路径、零字节文件、取消替换及旧书签回退。静态检查拒绝兼容资产页新增裸调用和传输别名。其余仍发布的旧入口继续按 3.4、3.5 验收。见[兼容工作台验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-兼容工作台的-runner-与资产文件)。

### 2026-12-13 聊天引用与运行工作区

共享 SDK 使用同一查询合同读取需求引用、分段遥测、工作区概要及文件差异。团队和独立聊天的 WASM 与本地 Tauri 的原生调用均实测读取项目引用。兼容工作台通过真实 Git 工作区验证完整及单文件差异。前端清单记录从 URL 构造函数解析出的三个工作区调用形态，并限制已迁移聊天页面的直接浏览器传输。见[聊天运行上下文验收](../deliver-mantis-execution-desktop-web/verification.md#53-聊天引用运行遥测与工作区差异)。

### 2026-12-13 聊天启动和兼容登录

聊天的启动读取使用共享原生和 WASM 绑定。项目及 Runner 的作用域沿用会话上下文。兼容登录页通过同一版本化 WASM 读取注册状态并办理密码登录与注册，旧源构建可走既有浏览器传输。CI 以真实 Runner 核对启动读取、团队项目切换、刷新和独立聊天。见[聊天启动与兼容登录复验](../deliver-mantis-execution-desktop-web/verification.md#53-聊天启动和兼容登录页)。

### 2026-12-13 项目目录、仓库和快速接入

新增 13 个生成路由，覆盖仓库维护、Git 主机选项、项目加入与审核及项目归档。旧项目目录及聊天快速接入共用 Rust 绑定，保留原有所有者、只读权限、项目成员版本及 HTTP 状态。聊天快速接入的补建流程经原生沙箱、默认角色和 LOOP 的既有类型化绑定执行。

前端清单现在跟踪聊天的 `write` 包装调用，并展开嵌入路径的条件分支。共 454 种调用形态、231 份操作合同与 177 个 Rust 路由。浏览器和静态回归见[项目目录与快速接入](../deliver-mantis-execution-desktop-web/verification.md#53-项目目录和聊天快速接入)。这批证据用于 1.2、1.3、3.4 和 3.5 的覆盖率复查。

### 2026-12-13 兼容资产进化与 RSI

预算、策略、问题、回放、灰度、资产版本、样本和反馈按同一 Rust 请求类型接入。补齐原有 OpenAPI 未登记的十一项 RSI 操作。结构化产物的读取沿用已有二进制操作，保留超时、大小限制和旧结果隔离。清单共 455 种调用形态、245 份操作合同、211 个生成路由。见[浏览器验收与权限回执](../deliver-mantis-execution-desktop-web/verification.md#53-兼容资产进化与-rsi-工作台)。

### 2026-12-13 技能市场与共享计划任务

兼容工作台及独立聊天复用计划任务的 Rust 绑定，技能市场新增列表、分类、详情、版本、安全评测、文件预览和安装更新的绑定。前端清单现含 455 种调用形态、246 份操作合同及 224 个 Rust 路由。三个兼容市场与计划任务模块加入 CI 检查，浏览器合同与权限结果见[技能市场与共享计划任务验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-技能市场与共享计划任务)。

### 2026-12-13 角色、执行任务与模型目录

兼容入口接入角色详情、修订、复制、任务列表与详情、模型目录。聊天角色和 LOOP 预览使用相同的 Rust 绑定。项目私有角色的可见性由 Go 服务统一执行。CI 清单含 455 种调用形态、248 份操作合同及 230 个生成的 Rust 路由。见[角色与执行任务验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-角色定义执行任务与模型目录)。

### 2026-12-13 需求澄清与断线接回

既有需求的模型、澄清、接回、停止和保存统一绑定到 Rust SDK。清单含 457 种调用形态、249 份操作合同及 235 个生成的 Rust 路由。验收覆盖同一任务的 JSON、SSE、断线、原连接撤权和保存，见[需求澄清验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-需求澄清与断线接回)。

### 2026-12-13 外部工单导入、同步与回写

需求抽屉和同步设置改用生成的 Rust 绑定。真实服务核对多仓库分支、项目权限、工单回读和评论回写，请求经本机 TAPD、工蜂替身。CI 清单共 457 种调用形态、252 份操作合同及 241 个生成路由。见[外部工单验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-外部工单导入同步与回写)。

### 2026-12-13 机器人通知、确认与账号绑定

兼容工作台、通知编辑器和独立 Bot 确认、身份绑定页使用共享 Rust SDK。真实浏览器核对项目权限、发送代次、人工回执重放和绑定账号隔离。CI 清单含 463 种调用形态、268 份操作合同及 263 个 Rust 路由。见[通知与机器人管理验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-机器人通知确认与账号绑定)。

### 2026-12-13 批量导入 MCP、共享凭据与预览归档

MCP JSON 导入、CodeBuddy 平台共享配置及运行预览走 Rust SDK。直接核对存储回读、角色权限、重复导入拒绝和 ZIP 内容。CI 清单现记录 VS Code 插件包装器调用，共 472 种调用形态、275 份操作合同及 271 个生成的 Rust 路由。见[兼容工作台验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-批量导入-mcp共享凭据与预览归档)。

### 2026-12-13 VS Code 工作区编辑与终端

VS Code 扩展使用当前运行限定的同源通道访问 Rust SDK。独立入口与团队网关前缀在同一 Runner 工作区复验保存、版本冲突、Git 历史、搜索、终端和退出释放。CI 清单现登记 475 种调用形态、283 份操作合同和 283 个生成路由。71 种未与清单操作匹配的 API 调用仍需逐条归属。见[VS Code 工作区验收记录](../deliver-mantis-execution-desktop-web/verification.md#53-vs-code-工作区编辑与终端)。

### 2026-12-13 需求阶段与会话审批控制

兼容需求页及聊天工作台新增 12 项 Rust SDK 操作。真实 Go 和 SQLite 服务在 Chromium 验证需求阶段顺序、会话项目隔离、个人引用保护、审批人范围及冲突拒绝。引导使用活跃生成样本复验。清单登记 475 种调用形态、295 项 OpenAPI 操作和 295 个 Rust 路由，58 种调用形态待核对。见[需求与会话验收回执](../deliver-mantis-execution-desktop-web/requirement-conversation-sdk-receipt.json)。

### 2026-12-13 个人知识连接器与引用

个人连接器表单与共用知识引用选择器迁移八项操作。Chromium 通过真实 Go 服务验证探测、保存、来源选择、独立账号隔离和局部更新。调用清单登记 475 种形态、303 项 OpenAPI 操作和 303 个 Rust 路由，仍有 51 种 API 调用形态待归属。见[个人知识连接器验收回执](../deliver-mantis-execution-desktop-web/personal-knowledge-sdk-receipt.json)。

### 2026-12-13 个人 Git 凭证与快速接入

共享 SDK 新增十项个人 Git 凭证与 GitHub 仓库操作。真实 Chromium、Go 与 SQLite 复验 SSH 和 HTTP 凭证管理、账号隔离及聊天快速接入。隔离 Git 接口收到两次授权读取。调用清单登记 473 种形态及 313 个 Rust 路由，仍有 44 种路径待归属。见[个人 Git 凭证验收回执](../deliver-mantis-execution-desktop-web/personal-git-credential-sdk-receipt.json)。

### 2026-12-13 模型配置与 CLI 安装

旧工作台模型探测和聊天 CLI 管理新增四项共享 SDK 操作。Chromium 复验模型服务范围、配置保留、审批凭证隔离和 CLI 安装恢复。安装使用隔离替身。调用清单登记 317 项生成路由，41 种 API 调用形态待核对。见[模型配置与 CLI 验收回执](../deliver-mantis-execution-desktop-web/model-configuration-sdk-receipt.json)。

### 2026-12-13 运行暂停、恢复与重试

共享 SDK 纳入运行控制和等待接口，兼容同步与异步继续请求。通过真实 Runner 验证暂停、继续、失败、重试和工作区文件保留。控制状态会区分远端任务仍在退出的阶段。清单登记 319 项生成路由，仍有 39 种路径待归属。见[运行控制验收回执](../deliver-mantis-execution-desktop-web/run-controls-sdk-receipt.json)。

### 2026-12-13 MCP 目录与自定义上传恢复

旧工作台的 MCP 市场搜索、安装和自定义配置创建纳入共享 Rust SDK。Chromium 复验项目角色和个人资产隔离。损坏的 ZIP 不影响已保存的配置，换包后在同一条记录完成上传及下载哈希校验。清单登记 322 个生成路由，36 种 API 调用形态待核对。见 [MCP 目录与上传恢复验收回执](../deliver-mantis-execution-desktop-web/mcp-market-sdk-receipt.json)。

### 2026-12-13 共享知识库兼容接口与审核队列

保留的共享知识库接口新增 14 项 Rust SDK 操作，覆盖连接设置、项目检索、原文、候选产物和投稿审核。Chromium 验证项目内读取、项目外拒绝和角色权限。真实运行的 `knowledge.md` 在隔离 MCP 服务完成一次写回，重复发布返回 409。调用清单登记 336 个生成路由，22 种 API 调用形态待核对。见 [共享知识库兼容接口验收回执](../deliver-mantis-execution-desktop-web/legacy-knowledge-sdk-receipt.json)。

### 2026-12-13 运营概览、外部上报与通用 LOOP

旧工作台的统计视图、上报凭据管理、LOOP 指标、模板角色保存以及执行器检查使用生成的 Rust SDK 绑定。Chromium 复验项目角色、上报重放与撤销、统计筛选、模板版本冲突及执行器查询的禁缓存合同。调用清单登记 342 个生成路由，15 种 API 调用形态待核对。见 [运营概览与通用 LOOP 验收回执](../deliver-mantis-execution-desktop-web/observability-workflow-sdk-receipt.json)。

### 2026-12-13 团队入口、兼容登录与资产管理

团队门户协议预检、会话读取和原生桌面连接使用生成的 Rust 路由。旧工作台授权码兑换改为 SDK 的 POST 操作，Runner、资产编辑和聊天 LOOP 动态查询进入调用清单。浏览器在真实网关验证协议错误阻断、会话和项目权限，本地旧页面验证规则编辑与授权码清理。清单当前登记 344 个生成路由，剩余三种调用形态涉及聊天浏览器交互和执行平台 MCP。见 [团队入口与兼容管理验收回执](../deliver-mantis-execution-desktop-web/portal-entry-sdk-receipt.json)。

### 2026-12-13 聊天确认工具与运行浏览器

聊天确认操作通过 Rust SDK 绑定会话和 MCP 路径，运行浏览器的 HTTP 请求及 WebSocket 地址按部署前缀生成。Chromium 复验只读权限、项目隔离、JSON-RPC 回执和原会话关联。新增四项生成路由。明确路径均已匹配操作，仍需逐条核对 50 种动态调用形态及其真实传输。见 [聊天 MCP 与运行浏览器验收回执](../deliver-mantis-execution-desktop-web/chat-interactions-sdk-receipt.json)。

### 2026-12-13 旧工作台管理、定时执行与需求删除

已迁移 Git 主机信任、外部地址、项目凭据、定时执行统计和强制删除。Rust 保留 `If-Match` 条件写入、项目凭据可选项以及筛选分页参数。浏览器复验角色权限和过期版本，Go 复验历史执行的删除规则。CI 解析这些页面的动态路径并拒绝裸调用。清单当前登记 363 个生成路由，30 种动态调用形态待核对。见 [旧执行工作台管理验收回执](../deliver-mantis-execution-desktop-web/legacy-admin-sdk-receipt.json)。

### 2026-12-13 聊天诊断与运行文件

聊天诊断报告、运行产物预览与下载使用同一套 Rust SDK。旧页面的产物地址和日志下载也复用绑定。真实 Chrome 在独立入口和带前缀的团队网关核对下载摘要、禁用缓存以及项目隔离。Tauri 复用了原生落盘，实装仍待复验。清单登记 364 个生成路由，剩余 27 种动态调用形态。见 [聊天诊断与产物验收回执](../deliver-mantis-execution-desktop-web/chat-files-sdk-receipt.json)。

### 2026-12-13 前端调用清单复核

个人 Git HTTP 凭据和 SSH 密钥的四处页面事件调用已从请求清单移除，底层 SDK 请求仍由原规则检查。清单保留 364 项生成操作，未归类调用从 27 处减到 23 处。旧工作台实际 Chromium 复验凭据保存、删除、跨账号拒绝和凭据脱敏。Rust 生成结果与调用清单均通过 `check:execution`。

### 2026-12-13 兼容入口与聊天生成事件

带执行 SDK 的发布页面统一通过 SDK 处理密码登录、注册、机器人确认与绑定、模型目录与需求澄清模型查询。不支持的请求在页面返回错误，不发送原始 HTTP 请求。独立运行且缺少 WASM 资产的旧调试模式保留兼容传输，由同一入口处理。

Chromium 连接真实 Go 服务、SQLite 和本地 Runner。注册和登录验证 HttpOnly 会话；错误密码返回 401。机器人绑定仍需发送者确认，确认和权限校验使用隔离夹具。模型刷新保留 `refresh=1`。CI 拦截登录页裸请求和聊天未经过 Rust 生成地址的 EventSource。

调用清单把两个动态聊天会话读取和模型刷新解析到具体操作，也记录了 Rust 生成的聊天事件流。现有 479 种调用形态及 364 项 Rust 操作。未匹配表达式从 23 种降至 17 种，包括公共传输包装器和仍需检查的旧入口。1.2、1.3、3.4 和 3.5 继续开放。见 [兼容入口验收回执](../deliver-mantis-execution-desktop-web/legacy-entry-transport-receipt.json)。

### 2026-12-13 聊天操作与附件预览路由

聊天通过已生成的 Rust 操作创建和派发需求、重试失败节点、探测 Runner 模型和读取工蜂授权状态。原生聊天前端移除通用路径转发，未知操作在客户端返回错误。重试保留节点版本、尝试次数和原同步语义。聊天缩略图和原图经 SDK 读取，两种尺寸保留当前会话标识，切换预览时取消旧请求。

真实 Chromium 在 `/team/mantis/` 下通过实际 Codex Runner 完成对话，重开会话后核对图像原图、缩略图和附件摘要。另验证单独部署入口、跨项目会话筛选、访客可见的只读对话附件，以及未记录附件和退出后的拒绝行为。587 项聊天测试、96 项 Rust 单测、桌面前端构建与 Go 定向回归通过。桌面实装仍待复验。

CI 命令拒绝聊天中的裸请求和桌面前端通用转发。477 种调用形态对应 365 项已登记 OpenAPI 操作，其中 364 项已生成 Rust 绑定。14 种动态表达式待继续核对。清单从 JSX 图片地址发现 `getEmployeePhoto` 仍需迁移。见 [聊天 SDK 路由验收回执](../deliver-mantis-execution-desktop-web/chat-strict-routing-receipt.json)。

### 2026-12-13 头像接口与桌面自签包

此前登记的 `getEmployeePhoto` 已接入 Rust。团队 Web 和兼容工作台使用 SDK 生成同源地址，保留部署前缀和浏览器懒加载。Tauri 聊天接入原生流式读取，按图片类型处理响应。头像失败仍显示首字。OpenAPI 记录 PNG、SVG 及其他图片响应。

Chromium 通过团队网关和隔离 SSO 夹具解码头像 PNG，真实 Codex 对话、附件上传和预览同时通过。旧工作台用真实 Go 服务解码 150 规格的头像，注入 404 后验证显示首字。CI 拒绝直接写在 JSX 中的头像地址。当前清单共 478 种调用形态和 365 项 Rust 操作，余下 14 种动态表达式继续核对。

macOS 构建采用自签名。本地包在独立数据目录中从 Hub 版本 9 升级到 62，执行库版本为 1。实际启动、重启与 SQL 账本审计通过。无 Docker 环境中，内置 Terminal Runner 派发、审批、回写和重启恢复通过。桌面头像的实际显示与余下双端发布验收继续开放。见 [头像 SDK 与桌面包验收回执](../deliver-mantis-execution-desktop-web/avatar-sdk-desktop-receipt.json)。

### 2026-12-13 技能附件和知识库兼容入口

旧工作台的技能附件上传、预览、下载、删除，及个人知识库、项目知识中心和引用选择器复用发布版 SDK。文件树和预览菜单都从 Rust 获取下载地址，保留嵌套路径与百分号编码。已打包 WASM 的服务拒绝不受支持的技能附件、MCP 附件与知识库请求。没有打包 WASM 的独立调试环境沿用共用兼容入口。

Chromium 连接真实 Go 服务、SQLite 与 Runner。只读成员从文件树下载 `ref/版本 +100%.md`，确认原文件名和内容，写操作返回 403。知识库通过隔离提供方复验连接、检索、带编码的文档路径、权限和审核。个人连接器的跨账号读写返回 404，密钥响应脱敏。两类不支持的查询均在客户端拒绝，CI 拦截注入的裸调用。

485 项旧 Web 测试通过。清单当前为 477 种调用形态、365 项 Rust 操作，动态表达式从 14 种降到 11 种。剩余共享兼容转发及工作区入口继续核对。见 [技能附件和知识库验收回执](../deliver-mantis-execution-desktop-web/asset-knowledge-transport-receipt.json)。

### 2026-12-13 工作区与旧工作台通用请求

VS Code 的 Web 扩展始终使用父页面的工作区连接。读取、保存、搜索、Git 历史和终端共用该连接。发布版父页面经 Rust WASM 发请求，保留部署前缀。未打包 WASM 的调试模式仍可使用工作区，只有父页面在统一兼容入口发 HTTP 请求。旧工作台的通用 API 包装器也在此入口拒绝发布版中没有绑定的请求。

真实 Chromium 通过独立入口和团队网关读写 `上下文 +100% #1.txt`，打开历史版本、搜索当前内容和执行本地 Runner 终端。只读写入、终端打开和跨运行请求均返回 403。旧版本写入返回 409。不受支持的查询返回 503，且未到达服务端。离页释放保留 WASM keepalive 语义。另用隔离网页夹具移除 WASM 配置，核对旧调试模式仍通过父页面的连接读取文件。

工作台 Chromium 回归通过，未绑定的启动查询未发起 HTTP。CI 拦截工作区页面、扩展和旧工作台中的裸调用。清单当前记录 473 种调用形态与 365 项生成操作，动态表达式从 11 种降至 7 种。剩余导航入口、事件流在缺失绑定时的行为及双端发布门禁继续按 OpenSpec 核对。见 [工作区与旧工作台传输验收回执](../deliver-mantis-execution-desktop-web/workspace-workbench-transport-receipt.json)。

### 2026-12-13 旧工作台授权导航、运行事件流和产物地址

个人配置通过 Rust WASM 查询工蜂授权可用性。启用时用 Rust 生成同源授权地址，由浏览器访问 Go 服务。隔离 OAuth 配置下，实际接口返回 302，回调验证通过签名校验并因缺少授权码停止。OpenAPI 登记可用性字段、授权回跳参数、重定向地址和未配置错误。

运行遥测和日志分别按游标恢复，评测重连后继续读取原结果。人为移除页面的事件流资产时，运行页仍通过 Rust WASM 轮询，评测报告缺少绑定。两条路径均未创建原生 EventSource。产物预览和下载复用同一 SDK 地址，浏览器下载文件与服务端 SHA-256 一致。

前端清单记录 483 种调用形态和 365 项生成操作。8 种动态行包含调试传输、Hub MCP、公共包装器和预览探测，需按实际入口复核。CI 反向检查拦截硬编码的工蜂授权链接、运行页直接建立的 EventSource 和旧编排页的裸 HTTP。真实 Chromium、Go Web 测试与 485 项旧 Web 测试均通过。见 [授权与事件流验收回执](../deliver-mantis-execution-desktop-web/legacy-navigation-stream-receipt.json)。

### 2026-12-13 聊天文件与传输合同

聊天识别同源附件和运行产物的绝对、相对和带部署前缀地址。Markdown 下载、缩略图、原图和文件预览进入现有 Rust 文件绑定。保留工作区文件在 Agent 浏览器中打开。无法识别的同源 API 与 MCP 链接显示为文本。公共文件读取禁止自动跟随重定向。旧工作台仅对预览会话地址做无凭证 HTTPS 探测。

前端清单记录 487 种路由调用形态、115 种 MUI 类型化调用形态、366 项生成操作及 44 项传输合同。MUI 调用记载实际入口文件、函数及可选操作。传输合同记录分页游标、会话参数、上传格式、文件范围响应、SSE、WebSocket 握手、授权跳转及各响应状态的头字段。七种公共转发、调试或探测调用各有明确用途。

团队单点登录入口由 Rust WASM 生成带部署前缀的导航地址。OpenAPI 记录入口 302、回调 303、作用域 Cookie 以及无效回调状态。用实际 Go 网关和隔离身份提供方验证深链恢复及回调重放拒绝。注入新的未绑定路径、改变范围下载头、替换 MUI 会话操作、写入 SSO 裸链接，均触发 CI 检查失败。

团队 Chromium 和自签桌面包的复验范围见 [聊天文件和传输合同回执](../deliver-mantis-execution-desktop-web/chat-file-url-sdk-receipt.json)。

### 2026-12-13 执行 API 清单与 OpenAPI 合同验收

1.2 和 1.3 已通过。MUI 的 115 种类型化调用包含 128 个 SDK 选择项。CI 使用 144 个夹具实际执行 Rust 请求编译，从生成的方法和路径匹配 OpenAPI 操作。独立 Runner 与平台 Runner、各类目录资源、技能与 MCP 附件分别覆盖。18 项旧工作台兼容操作先经现有 JavaScript 请求桥解析，再用同一 Rust 编译校验。

清单登记 487 种路径调用与 363 项前端及兼容桥操作。另登记团队登录回调和三项服务端派发操作，共 367 项合同，包含 44 项特殊传输合同。回调由身份提供方发起。派发、按键查询及封存由 Hub 服务端使用。清单中的入口文件可定位页面，MUI 对应 3.3，聊天与旧工作台对应 3.4。

Chromium 对照旧工作台、团队门户、团队聊天和独立聊天请求，对照发现的团队 `/execution/mcp` 和 12 项旧兼容桥遗漏已登记。真实 Runner 的团队回归包含派发、审批进入 Hub 待审核、范围下载、超时恢复和权限撤销。修改平台 Runner 夹具或移除旧待办通知路由会使 CI 失败。完整运行时迁移和双端发布按 3.2、3.4、3.5、5.3 与 5.5 继续验收。见 [执行 API 清单验收回执](execution-api-inventory-receipt.json)。

`PlatformClient` 的产物读取也使用生成的 Rust 操作。读取前先验证原运行属于当前项目，并核对产物列在运行结果中。HTTP 合同夹具验证部署前缀、运行和产物 ID 转义、授权头和原始下载字节。

### 2026-12-13 Rust 客户端共享合同与桌面请求取消

3.1 已通过。`PlatformClient` 与 Web WASM、Tauri 共用 Rust 运行查询、产物和日志请求。Rust 客户端按项目核对原运行，按日志游标分页并校验响应的运行 ID。HTTP 错误保留状态、业务错误码和请求 ID。带部署前缀的合同夹具覆盖原命令 ID、日志游标和节点过滤、文件字节及错误响应。用真实 Hub、执行服务和 Terminal Runner 复验 TypeScript 与 Rust 客户端读取同一份运行日志及归档。单独的 SQLite Hub 与临时 Git 仓库复验 Rust 清单回写和确认重放。

Tauri 的 JSON 请求支持前端取消和会话切换。原生 socket 夹具在服务端发出响应头且正文未结束时触发取消，核对连接关闭、旧会话无法取消当前请求，以及切换会话释放连接。前端 IPC 夹具覆盖取消早于 Rust 注册及晚于注册的顺序。见 [Rust 共享合同与桌面取消回执](rust-platform-contract-receipt.json)。

### 2026-12-13 双端会话、事件和二进制传输

Chromium 通过 Rust WASM、macOS WKWebView 通过 Tauri 原生 Rust IPC，连接行为相同的本地隔离 HTTP 夹具。两端核对同一 HTTP 409 的业务错误码及请求 ID，读取带特殊字符名称的产物范围，确认 HTTP 206、范围头及原字节，并验证包含 307,200 字节原始文件的 multipart 上传。SSE 第一次断开后从遥测游标 8 和日志游标 12 续读，各自保留新序号并过滤重复事件。

Tauri 的流注册后会通知前端。若取消早于注册，前端收到通知后重新发送关闭指令。两端实测 JSON 正文未完成时取消、SSE 首个响应头未返回时超时，以及 SSE 已建立后关闭。服务端观察到相应连接关闭，随后两端均能继续请求。桌面替换会话时终止旧 JSON 请求。浏览器在 `/team/mantis/` 下经同源绑定登录并写入，退出后原请求返回 401。Go 执行服务及门户测试均验证跨源请求被拒绝。

无验收夹具的 Mantis 自签应用包重新构建并启动。随包 WebView 读到升级后的项目，原凭证迁入 Keychain 并可在重启后使用。禁用 Docker 后，随包 Terminal Runner 执行 `run-1797164037960577000`，Hub 审核完成，原清单回写，并在重启后恢复记录。

3.2 验收通过。真实服务的中途撤权、Skills 与 MCP 大文件、Runner 产物和原生凭证轮换参见[双端断线与身份切换验收](../deliver-mantis-execution-desktop-web/verification.md#54-断线重放和身份切换)。本轮双端超时使用 650 ms 测试值。见 [双端传输验收回执](execution-transport-webview-receipt.json)。

### 2026-12-13 MUI 工作台双端复验

3.3 验收通过。使用最新构建分别复验本地 WKWebView 和带 `/team/mantis/` 前缀的团队 Chromium。两者使用同一 OpenAPI 生成的 Rust 操作。CI 核对了 MUI 的 115 种类型化调用和 128 个操作选择项。

- 本地真实 Codex Runner `runner-TiPqFqa72Zvm3ce6` 执行设计器发布的修订 6，运行 `run-1797164325172818000`。WKWebView 实读日志、SSE 和 8 MiB 产物，校验跨存储分块的范围字节。原节点审批和 Hub 审核完成，原任务进入 `done`。Rust SDK 只勾选原清单获批条目，重启恢复运行、审批和回写。桌面采用独立的自签验收包。
- 团队 Web 的设计器保存修订 3 后发布修订 4，重开保持原节点和新节点。独立派发用例由 Runner `runner-vWbF6j3VjEKC8Q4n` 执行 `run-1797164217805615000`，节点审批后原 Hub 任务进入 `review`。浏览器同时核对日志、流、完整产物和范围读取。撤权后原连接、下载和审批遵守现有权限。
- 团队 MUI 管理页核对 Runner、沙箱、角色修订、规则、Skills、MCP、凭证、令牌、调度、通知和知识库等入口。以管理员、成员和只读用户验证实际读写权限，并核对同一权限下的拒绝响应。调度由真实 Runner 执行。外部知识库和 OAuth 入口用隔离配置验收。本轮记录见 [MUI 工作台双端验收回执](mui-execution-workbench-receipt.json)。

### 2026-12-13 聊天、兼容入口及 CI 检查复验

团队 Chromium 使用 Rust WASM 加载模型和会话，真实 Codex Runner `runner-v9ubij0lqGE_j_5i` 完成生成 `afdnjlmvduvvds`。刷新保留回复，切换项目隔离历史，退出后原生成地址失效。独立聊天入口也通过启动和来源审计。

兼容工作台 Chromium 记录 1,729 次请求及 253 项操作。旧书签、兼容登录及退出 401、原审批、日志和范围下载通过。需求澄清通过独立模型协议夹具验证断线和取消。兼容页面的管理、对话关联和附件等明细已存入回执。

本机运行与 CI 相同的检查命令。在隔离副本分别加入 MUI 裸请求、添加未登记的旧页请求，并删除一个生成的 Rust 操作，三种变更均以退出码 1 被拒绝。正向检查确认 487 种调用、115 种 MUI 类型化调用和 366 项生成操作。见 [聊天与入口合同回执](execution-entrypoints-receipt.json)。

项目派发机器共享到当前项目后可以执行工作流。要使用机器上的 CLI 登录态发起聊天，账户还需要拥有该机器。最初在 WKWebView 读取模型和项目 Runner 均返回 200，项目派发机器没有提供聊天账号可用的 CLI 选项。

独立桌面验收包为登录账号通过正式绑定码注册真实 Codex Runner `runner-DywwwmBQTqWcjW2G`，确认机器归属并设为该账号默认。原生 Rust 绑定在 WKWebView 加载模型、发送消息并接收回复。离开后通过原链接读回 `chat-d7ed3ef4ec8edb05816e87c8bdf4b013`。第二轮生成 `afdnjlytgmh2ww` 点击停止后，执行服务读回 `cancelled`。点击「退出执行账号」卸载聊天 iframe，旧原生传输再次请求被拒绝。团队 Web 用原退出入口确认 Cookie 清除。旧版授权码兑换、书签及授权回跳另见[双端验证记录](../deliver-mantis-execution-desktop-web/verification.md)。

3.4 和 3.5 验收通过。旧发布配置使用相同登录继续打开原运行和审批，缺少 WASM 流资源时发布入口拒绝裸连接。兼容入口退出顺序和回退矩阵见[门户部署说明](../../../docs/mantis/team-deployment.md#门户兼容与灰度回退)。

## MVP 4 后的专项数据库交付

MongoDB 与 ScyllaDB 的 adapter 可以在关系库合同稳定后编写。两套引擎的真实环境验收安排在本地和团队双端主交付之后。既有 Hub adapter 的实现与压测可以作为参考，执行工作台仍用自己的数据模型和真实证据确认发布支持。

| 编号 | 开始条件 | 交付物 | 验收 |
| --- | --- | --- | --- |
| 4.1 | 2.1、2.2 | MongoDB 命令事务、唯一索引、应用日志与持久化投影。 | 在副本集用真实写入验证重复请求、事务中断、主节点变更和投影重建。 |
| 4.2 | 2.1、2.2 | ScyllaDB 按任务及运行访问模式建模。以条件写实现租约、版本和幂等。通过分区分布、批大小和延迟数据确定配置。 | 真库核对同一命令的并发冲突、过期租约、重复回执和单分区热点。记录批大小、分区分布、冲突重试和服务端耗时。 |
| 4.3 | 4.1 或 4.2 对应引擎具备功能 | 按引擎登记目标拓扑、驱动与版本、可重放负载、恢复和容量证据。 | 核对实际拓扑、故障注入与业务结果。分别记录服务端指标及客户端网络往返。按适用的既有容量合同验收。 |
| 4.4 | 对应引擎通过 4.3 | 在 MySQL 脱敏源数据上试运行导出、导入、校验和回退。 | 核对项目权限、工作流版本、运行结果、审批和产物引用。确认写入方切换顺序、原回执重放及备份恢复。 |

### 4.1 MongoDB 派发与租约的真库复验

MongoDB 执行仓储在同一事务内保存项目派发命令、派发索引、运行快照、节点和初始事件。封存与创建竞争同一个项目派发键。事务回滚后原键可重试。派发索引可以从已提交命令重建，重建期间回查仍能找到原运行。

固定 Runner 派发按平台或个人机器名额排队。运行租约沿用关系库的代次规则。续租、释放和工作区改绑核对当前持有者和代次，续租与改绑同时核对租约到期时间。显式安装登记迁移版本和 SHA-256。连接仓储时审计历史、集合和索引。

本机 MongoDB 7.0.34 单成员副本集重复执行了三轮竞态检测。每轮 24 个并发请求只创建一条运行，16 轮封存和派发竞争均只提交一种结果。12 个固定机器派发中 2 个占用名额、10 个进入队列。16 个候选实例竞争已过期租约，仅一个接手。提交连接中断后，原事务重试提交，业务命令只执行一次。

同一主机上的三成员副本集执行主节点切换。已经提交的派发仍返回原运行，切换时正在执行的派发在新主节点提交一次。见 [MongoDB 派发与租约复验回执](mongodb-execution-dispatch-receipt.json)。

### 4.1 MongoDB 审批、运行恢复与队首放行

审批按已读取的运行版本提交。节点结果、审批人、事件、观测和内联决策文件在同一事务写入。12 个请求并发提交同一版本时，只有一个审批成功。故意让产物写入失败后，运行版本和已写入的节点及事件一起回滚。取消提交后，暂停和审批都无法清除取消标记。新一代租约接手后，旧实例无法提交节点决定或终态。 本机三成员副本集在节点更新后、事件写入前切换主节点。新主节点先读到原待审批状态，重试后只提交一份审批和决策文件。

恢复扫描使用运行状态索引，只读取运行中的和等待中的运行头。固定 Runner 调度有空位时按队列时间放行队首。8 个并发调度只放行一项。另做 4 轮取消与放行竞争，每轮均只占用一个名额。已删除的运行保留原派发回执，重复请求会返回已删除状态。

显式升级从 MongoDB 执行目录 v1 增至 v2，保留 v1 的登记时间和 SHA-256。原运行、派发键和事件可读，旧队列记录仍参与顺序比较。见 [MongoDB 审批与恢复复验回执](mongodb-execution-transitions-receipt.json)。

### 4.1 MongoDB 执行日志与分块产物

日志和观测按节点、适配器和序号查询。分页结果按正序返回，同时提供原运行的最新序号。运行流只读取最近 80 条日志与最近 80 条观测。运行耗时继续使用公共领域计算，产物正文由下载接口读取。

产物使用 4 MiB 分块。上传写入暂存分块，完成时在同一事务提交清单并清除暂存标记。读取按分块核对 SHA-256，支持跨分块的 Range 下载。重复上传返回先前的清单。运行删除后，派发命令仍保留原运行 ID 的占用，避免未结束的上传写入另一次运行。

MongoDB 执行目录 v3 增加运行读取索引、产物清单与分块集合。升级前停止旧版执行写入。显式迁移回填旧运行的查询字段，保留原事件正文及 v1、v2 的迁移历史。仓储打开时核对账本、集合和索引。

本机 MongoDB 7.0.34 通过三轮竞态检测。207 条日志和 207 条观测验证了分页、过滤和运行流，节点执行耗时读回 2,000 ms。16 MiB 加 37 字节的文件逐块读回，仓储的跨块范围读取与完整 SHA-256 核对一致。并发上传同一标识只提交一份清单，断流、空读及上传期间删除运行均未留下可读取的不完整产物。

v2 的回填故障发生时，v3 尚未登记，仓储拒绝打开。恢复原载荷后重复运行迁移，旧日志和观测可读，原载荷和 v1、v2 账本未改写。本机三成员副本集再次通过派发与审批主节点切换。见 [MongoDB 日志与产物验收回执](mongodb-execution-timeline-artifacts-receipt.json)。

### 4.1 MongoDB Runner 队列与结果回执

执行目录 v4 单独保存任务索引字段、载荷分块和尝试事件。领单按目标机器、执行器类型和创建时间选取最早的合格任务。续租和控制轮询读取任务头。超过 1 MiB 的载荷按块暂存。发布事务核对当前租约或队列状态，只提交任务头和载荷清单。提交结果时一并更新状态、完成时间及产物引用。原清单撤下后清理旧分块，过期扫描回收放弃的暂存载荷。

Runner 每次领单获取新的尝试号。续租、事件与完成提交核对当前持有者、尝试号及截止时间。重复发送同一次尝试的事件只保存一份，迟到的新事件仍能从已返回的游标之后读到。复用已结束的任务 ID 时保留递增的尝试号，这类任务由支持尝试号的 Runner 接手。

排队任务可以直接取消。已领任务在续租时收到取消请求。到达终态后，清除任务所持的临时执行凭据和仓库认证信息。因失联耗尽重试的任务保留未收到 Runner 确认的状态，以便 Hub 对账。

原实现在 0.25 GiB WiredTiger 缓存的 MongoDB 7.0.34 里，用单个事务写入 18 MiB 技能文件时触发错误 -31800。回归将大载荷拆成独立暂存事务，在同一配置下复验通过。64 MiB 技能文件完整入队并领回，编码后的 89,480,063 字节分成 86 块。控制轮询只读任务头。过期暂存和已经退役的分块均可回收。

Runner HTTP 用例复验了真实会话认证、领单、启动、事件重放、文件上传和完成提交。身份夹具使用独立 SQLite 库，任务和产物写入 MongoDB。错误持有者无法写入，篡改产物摘要也无法提交结果。同一主机的三成员副本集在完成事务提交前切换主节点。切换期间原租约与事件游标仍可读，重试只发布一份终态及产物回执。见 [MongoDB Runner 队列验收回执](mongodb-execution-runner-queue-receipt.json)。

### 4.1 MongoDB Runner 注册、会话与注销

执行目录 v5 增加 Runner 注册表及会话索引。服务保存会话的 SHA-256 摘要和有效期。注册续期核对机器归属并轮换摘要。普通断开只记录离线状态，心跳恢复在线，同时保留服务端管理的运行时禁用和凭据模式。

注销先撤销会话并永久封存旧机器 ID，防止旧会话和并发请求继续领单。系统分批清理该机器的排队任务及临时凭据，清理中断时由后续扫描继续。已经领取的任务仍受原尝试号和截止时间约束。固定到旧机器的任务在失联过期后保留未确认失败，供 Hub 对账。

本机 MongoDB 7.0.34 的三轮竞态测试通过归属、会话轮换和过期、心跳偏好及注销后中断恢复。HTTP 注册、领单、事件重放、产物上传和完成回执在同一个 MongoDB 测试库完成。

实际 Runner 守护进程通过回环 HTTP 和 WebSocket 连接。它先注册，再领取绑定到自身 ID 的终端任务，执行固定命令并上传真实输出文件。MongoDB 中核对了输出事件、完成时间、产物字节及 SHA-256。守护进程退出后，机器保留注册并进入离线状态。该验收使用内置终端和本地测试路由。见 [MongoDB Runner 注册与终端验收回执](mongodb-execution-runner-registry-receipt.json)。

### 4.1 MongoDB 执行项目、成员与入组

执行目录 v6 写入项目、入组申请、业务域和归属审计。查询权限时只读取项目标识、归属人和成员角色。更新名单需要提交 `MembersVersion`，只修改设置时保留名单。归档和恢复独立更新，旧的设置请求无法恢复已归档项目。

每人对同一项目同时只能有一条待审入组申请。审批在项目事务中重查评审人权限，并原子提交决定和新角色。审批与撤回并发时仅一方成功。业务域归属更新验证目标仍启用，并同事务写入审计历史。

MongoDB 7.0.34 单成员副本集上的五项项目测试通过三轮竞态检测。覆盖名单竞争、归档恢复、入组决定、业务域权限及归属版本。v5 升级到 v6 保留既有账本和 Runner 注册数据。

真实 HTTP 入组与评审处理器验证只读成员无法审批。Owner 审批后，申请人能读项目内原运行，仍无权审批运行。移除成员后即失去读取权限。测试账号和 Token 存于独立 SQLite 夹具，运行范围通过测试适配器从 MongoDB 派发记录读取。见 [MongoDB 项目成员验收回执](mongodb-execution-projects-receipt.json)。

### 4.1 MongoDB 运行访问和团队 Runner

执行目录 v7 回填既有运行的权限字段。正常授权查询只读取运行标识、项目、需求引用、类别和责任人。旧运行缺少直接归属时，在同一数据库快照读取关联需求的项目。个人工作区始终按责任人限制访问。需求的基本写入、更新和同步保存复用关系库的生命周期规则。

开启认证时，没有项目归属的运行也会校验交互用户的写入权限。责任人和平台管理员可以操作，其他交互账号无法修改。旧版本测试中的单运行查询夹具已替换成 MongoDB 生产仓储接口。HTTP 权限回归在真实 MongoDB 上通过三轮竞态测试，覆盖直接归属、需求归属、缺失需求和个人工作区。

项目成员只有在本人和机器归属人都拥有项目写权限时，才能将共享 Runner 选为项目默认。撤销共享时，同一事务移除受影响的项目默认值。机器注销同时撤销会话和默认选择。桌面 Hub 服务账号的成员授权与机器共享在同一事务提交。

真实 MongoDB 副本集验证了归属回填中断后重试、需求移动后的运行归属、成员降级、并发撤销与选择、归档及桌面授权回滚。Runner HTTP 用生产共享与默认选择处理器复验权限。账户、Token 和平台负载使用隔离的 SQL 夹具。见 [MongoDB 运行与团队 Runner 验收回执](mongodb-execution-run-access-team-receipt.json)。

### 4.1 MongoDB 固定 Runner 派发与队列授权

派发和队首晋升按同一顺序锁定配额桶、项目、Runner 和运行记录。仓储在分配名额前检查责任人权限、机器共享与归属人权限。私有机器使用已保存的配额，平台机器使用服务端配置的配额和允许列表。拒绝新派发时不登记派发键、运行或配额占用。项目仍授权时，重复请求返回原派发回执。

成员失去权限、项目归档或 Runner 撤销共享时，尚未开始的队首记录失败事件，再检查下一项。已经取得租约的任务按原尝试号提交结果。临时离线或权限查询错误时保留队首和原回执。测试在两个并行数据库事务中复验撤权与晋升的顺序，确保旧授权快照无法抢占名额。

真实 Runner 守护进程在授权派发写入运行后领取测试显式入队的任务。它执行终端命令，经 HTTP 和 WebSocket 上传日志与文件。三轮均在 MongoDB 读回第一尝试的成功回执，核对了产物内容和摘要。

### 4.1 MongoDB 执行目录操作

实际 `mantis-execution` 二进制和 Makefile 已接入 MongoDB `status`、`init` 和 `upgrade`。状态命令只读。迁移使用独立连接，按已有的 v1 至 v7 清单显式初始化或升级。摘要、索引或版本不符时，保留最后通过核验的历史前缀并拒绝操作。含有 Hub 或其他应用集合的数据库会被拒绝。

真实 MongoDB 7.0.34 单成员副本集复验旧目录续升、重复升级、审计失败和独立 Hub 库。见 [执行目录操作说明](../../../docs/mantis/team-deployment.md#mongodb-执行目录管理)和 [MongoDB 固定派发与目录验收回执](mongodb-execution-secure-dispatch-ops-receipt.json)。

### 4.1 MongoDB 执行账户和 API Token

执行目录 v8 将账户资料、本地密码哈希和 API Token 哈希存到不同集合。账户按规范化登录名保证唯一。首次注册在事务中检查引导管理员资格，两个执行实例不能同时把各自的首次注册提升为管理员。

会话签名用于验证登录来源。请求仍读取账户的当前角色，拒绝会话中的账户 ID 与真实账户不一致。Token 查询按所有者、过期与撤销状态决定访问。既有项目权限、桌面服务账号和运行下载复用账户身份接口。

真实 MongoDB 上，两个独立客户端发起八次并发注册，只产生一位初始管理员。HTTP 验证原会话在账户降权后立即失去管理员权限。使用个人 Token 注册 Runner 后，机器归属与发出 Token 的账户一致。此联测的账户、Token、项目和 Runner 均存于 MongoDB。

### 4.1 MongoDB LOOP 定义、发布与历史

执行目录 v8 将普通 LOOP 与通用模板按类型存储。同名时使用通用模板。普通定义的版本检查、历史快照和新定义在一个事务内提交。发布重放返回之前的版本。恢复时校验工作流类型、当前归属和记录代次。模板编辑继续保留绑定的角色、规则和技能。

工作流读取接口已供派发 HTTP 和引擎加载定义。自定义沙箱及项目通知依赖已配置的目录。缺少该依赖时，带相应引用的定义不能保存。

并发编辑和发布、历史写入故障回滚、同名模板隔离以及恢复均通过真库测试。另将 SQLite 生成的历史 ID 和快照存入 MongoDB，并用原 ID 读取和恢复。工作流 HTTP 联测的账户、Token、项目和定义使用 MongoDB，既有资产读取使用隔离 SQL 夹具。SQLite 和 PostgreSQL 16.15 TLS 通过账户与工作流回归。MySQL 合同保留待有独立测试库后复跑。见 [MongoDB 账户与工作流验收回执](mongodb-execution-accounts-workflows-receipt.json)。

### 4.1 MongoDB 运行角色、规则、技能和 MCP 附件

执行目录 v9 存储角色、规则、角色历史、沙箱、技能和 MCP 定义。角色共享时，同一事务更新符合归属条件的规则、技能和角色历史。角色历史按项目及记录代次核对，恢复时保留原有历史 ID 的读取入口。

技能包和 MCP 附件按 1 MiB 分块写入暂存。发布时，短事务核对每个文件都写入完成，再切换清单和元数据。读取按清单逐文件校验字节数与 SHA-256。旧文件和过期暂存由后续资产写入触发有界回收。

MongoDB 的附件下载按请求授权时的定义核对项目、范围和归属。引擎只装配仍与授权定义和文件清单一致的资产。单成员副本集在 0.25 GiB WiredTiger 缓存下写入并完整读回 64 MiB 技能包。见 [MongoDB 运行资产验收回执](mongodb-execution-assets-receipt.json)。

引擎联测通过真实启动入口读取 MongoDB 工作流、项目角色、规则、技能、MCP 和沙箱。测试验证私有资产的项目隔离和通用模板资产优先级。修改沙箱后，既有运行仍使用先前固定的快照。缺少沙箱快照的旧运行从当前目录读取配置。该联测用 SQLite 保存运行状态。

同一轮 HTTP 复验通过生产的沙箱和工作流处理器。项目所有者可保存、绑定或删除项目沙箱，只读成员可见但无法修改，其他项目成员不能接管或引用它。平台管理员可以更新保留的默认沙箱。工作流、沙箱、项目和身份均从 MongoDB 读取。

两个项目并发创建同一个沙箱标识时，只提交一项。删除操作核对办理权限检查时的沙箱版本。原沙箱被删除后用同一标识新建，旧请求不能删除新配置。新增的并发归属和删除场景，以及最终沙箱 HTTP 用例，都通过三轮竞态测试。

### 4.1 MongoDB 仓库配置与项目凭据

执行目录 v10 增加仓库配置和项目凭据。仓库变更核对项目归属。删除或转移仓库时，同一事务清除原项目的默认引用。派发从同一快照核对默认引用和仓库记录。仓库配置对外只提供无凭据的地址。

项目凭据继续使用既有 AES-GCM 密文格式和项目、凭据标识作为关联数据。配置接口只返回变量名和状态。运行时按当前权限、归档状态和所选凭据读取密文，检查停用和变量冲突，再解密给具备相应能力的 Runner。工作流只保存所选凭据的标识。

真库复验并发仓库占用、转移及默认引用清理。将 SQLite 产生的原始密文导入 MongoDB 后，以原项目和凭据标识解密成功。其他项目、停用凭据和变量冲突均无法获得明文。HTTP 使用实际仓库与凭据处理器。引擎解析默认仓库和凭据时，由 MongoDB 提供配置，运行状态仍写入隔离的 SQLite 测试库。

工作流保存和发布直接核验凭据引用。运行时在同一数据库快照核验责任人的当前角色及凭据状态。原有平台管理员降权后，即使用降权前获得的授权上下文，也无法读取项目凭据。

### 4.1 MongoDB 工作流通知绑定

执行目录 v10 保存通知配置、企业范围及接收人验证记录。配置与凭据轮换各有独立版本。接收人资格和验证回执按当前 Bot、项目和凭据版本核对。应用端无法通过提交配置伪造接收人验证状态。工作流保存和发布使用实际的 MongoDB 验证入口。

真库复验同一个渠道应用的并发配置、密钥加密、企业范围校验及角色权限。撤销和重新绑定接收人都会使旧试发回执失效。试发凭据来自隔离的本地测试适配器。见 [MongoDB 仓库凭据与通知验收回执](mongodb-execution-repositories-credentials-notifications-receipt.json)。

### 4.1 MongoDB 执行实例、固定派发和需求内容

执行目录 v11 新增实例心跳与需求评论集合。实例注册使用数据库时间计算心跳期限。控制面在读取时过滤过期实例，数据库随后回收过期记录。工作区所属实例的查询失败时保留原绑定。旧运行的父运行标识从已保存的快照显式回填，写入历史沿用原版本，子运行查询可找到已从父节点界面移除引用的运行。

固定机器派发通过实际 Go 引擎写入 MongoDB，并使用原派发键重放。联测将实际运行置为待审核后，复验审批人、决定文件、人工说明和旧版本写入保护。控制面向持有运行租约的执行实例发送已认证的暂停请求，接收者检查到请求发出前 MongoDB 已提交暂停。该用例以 SQLite 提供当前尚未迁移的历史域。

Runner 注册、任务队列和事件通过同一适配器供 Go 引擎和执行 HTTP 路由使用。真实 Runner 通过正常服务路由运行内置终端任务，MongoDB 保留日志事件、结果回执、上传文件及其摘要。此用例向队列显式写入测试任务，网页派发、节点自动流转和 Hub 回写将单独验收。

主机 Runner 收到会话拒绝后先回收子进程，再上报失败及会话拒绝原因。取消或丢失租约沿用各自的处理。定向回归和实际 Runner HTTP 联测均通过三轮竞态检测。

需求图片沿用分块文件存储。创建需求时，正式发布在同一事务内核对附件并提交需求编号与有序引用。真实 MongoDB 验证 18 MiB 图片集合，注入异常后未留下部分需求或已占用编号。需求图片和评论读取核对实际项目，HTTP 验证编辑者写入、只读角色拒写、外部项目拒绝访问及责任人查询。

见 [MongoDB 实例、固定派发与需求内容验收回执](mongodb-execution-instances-issue-content-receipt.json)。

### 4.1 MongoDB 固定队列、工作区与 Hub 审核回写

执行目录 v12 新增固定队列和工作区消费者索引。显式升级从原运行快照回填工作区引用。引擎启动及唤醒时从 MongoDB 查找固定机器队列。晋升和首次领取运行租约重新核对当前项目权限、Runner 会话以及租约代次。撤权的任务结束等待，短期掉线的任务保留队列位置。失败或取消的运行在清理条件成立后释放名额，释放前检查活动 Runner 任务及当前工作区租约。

引擎使用同一 MongoDB 记录工作区归属、租约和检查点。检查点分块写入并校验摘要，发布时切换引用，读取中的归档继续有效。提交失败保持此前可恢复的版本。过期持有者无法完成新一代恢复、重新绑定或重置清理标记。真库场景覆盖超过 16 MiB 的归档、保存被抢占、旧代次拒写及工作区清理竞态。

本机集成环境运行实际 Hub 进程、MongoDB 执行库和真实终端 Runner。Hub 从独立 SQLite 任务库导入清单，以原任务标识派发。Runner 执行脚本后自动进入人工节点。第二个 API 实例通过工作台的会话与权限入口批准，项目只读成员可读取并下载决定文件，无法审批。重复审批返回冲突。

Hub 接收同一运行的执行结果，原任务转入 `review`。Hub 审核通过后执行同步，确认原文件仅勾选该条任务。证据覆盖浏览器使用的正式 HTTP 路由、服务端工作者以及 Hub 命令回写。见 [MongoDB 队列、工作区和 Hub 回写验收回执](mongodb-execution-workspaces-hub-writeback-receipt.json)。

### 4.1 MongoDB 固定 Runner 正式启动与浏览器审批

正式 `mantis-execution` 接受 `-db-driver mongodb`。运行连接做版本、摘要、集合及索引审计，随后装配同一数据库的账户、项目、流程、运行、工作区及 Runner 存储。未安装的数据库通过显式 `-db-action init` 初始化。测试修改已安装版本的摘要，执行进程在监听前拒绝启动，恢复原值后可启动。Hub 使用独立的任务数据库。

真实执行二进制、Runner 和 Hub 分别启动。组合部署和独立 API/Worker 部署均验证从实际账户创建项目、工作流、API Token 和 Runner 绑定。Hub 派发，Runner 执行脚本，第二个执行 API 中完成审批。真实 Chrome 加载二进制内置 MUI 和 Rust SDK，项目只读成员看到原运行及待审核节点，拥有审批资格的成员经同源 SDK 请求通过关卡。Hub 只更新原 `tasks.md` 的已审核条目。

工作台发起固定派发时要求选择在线且获授权的 Runner。首次创建已提交但响应丢失时，Chrome 刷新后使用原派发键重发，同一运行 ID 返回。浏览器只保存选择与输入的校验摘要和派发键。两个请求均通过 Rust SDK。

MongoDB 引擎定向复验暂停、取消和工作区清理。角色与规则可以下发给报告本机登录方式的 Runner，相关模型回执由测试适配器提供。运行列表按项目授权读取。尚未移植的功能明确返回不可用，参见 [固定 Runner 正式启动验收回执](mongodb-execution-startup-receipt.json)。

### 4.1 MongoDB 固定 Runner 审批退回

退回请求带当前待审批节点的尝试和返工版本。写事务核对运行版本、节点、冻结工作流指定的上游目标和项目权限。原运行、派发键、Runner、工作区和名额继续使用，同一事务记录审核人、原尝试、模型及退回事件。

MongoDB 7.0.34 真库竞态测试通过。两个 API 实例复验只读成员返回 403，旧尝试和重复请求返回 409，并发审批与退回只提交一项决定。原冻结前置节点恢复待执行状态。存储层另复验了工作区已清理、名额已释放和借用父运行工作区的子运行，均保持原状态。

真实执行 API、独立 Worker、原生 Runner 和 Hub 启动后，Chrome 通过 MUI 和 Rust SDK 退回第 1 次尝试。原 Runner 在同一工作区读取第一次留下的文件并完成第 2 次执行。Chrome 批准新尝试后，Hub 审核并更新原 `tasks.md` 对应条目。独立 MongoDB 读取确认原运行保留、两项 Runner 任务成功且只持久化一条退回事件。见 [MongoDB 审批退回端到端回执](mongodb-fixed-gate-rejection-http-receipt.json)。

### 4.1 MongoDB 需求派发存储与 v18 升级

v18 增加需求派发回执、首次派发唯一约束及 Task 和 Run 身份索引。需求更新、Task、Run 和派发回执在同一个多数派事务提交。相同派发键回查原 Task 和 Run，写事务同时校验原需求内容和当前项目写权限。

MongoDB 7.0.34 真库竞态测试通过，覆盖需求变化、权限撤回、提交前失败回滚和重试。显式从 v17 升级后保留旧记录、派发身份及历史。需求入口、关闭、删除和真实 Runner 全流程继续验收。见 [MongoDB v18 需求派发存储回执](mongodb-v18-issue-dispatch-storage-receipt.json)。

### 4.1 MongoDB 工作台手动需求派发

需求派发入口使用认证后的项目写入人和需求责任人，分别核对项目及 Runner 权限。客户端提交已选择的 Runner 和稳定派发键。需求标题或默认工作流变化后，同键同请求仍返回原 Task 和 Run。授权成员可通过原需求读取关联运行。

MongoDB 7.0.34 双 API 真库竞态测试通过，同键并发只产生一组持久 Task 和 Run。只读成员不能派发，改变请求内容后的同键重放冲突。Rust 请求编解码和 MUI 类型检查通过。

打包的 MUI 在真实 Chrome 通过 Rust WASM 派发。首次请求已提交，浏览器丢弃 201 响应，刷新后用原派发键、Runner 和首次派发模式重放，返回同一 Task 和 Run。只读用户可进入关联运行并返回需求。原生 Runner 完成实际脚本，独立 MongoDB 读取只查到一条派发、一条派发人审计和一次成功的脚本任务。Task 与需求的后续状态联动、关闭、删除和计划触发继续验收。见 [MongoDB 手动需求派发回执](mongodb-v18-manual-issue-dispatch-receipt.json)。

### 4.1 MongoDB 运行、Task 与需求的状态联动

运行图提交、排队取消和目标校验失败时，同一个 MongoDB 多数派事务更新原 Task 的当前进度。只有仍指向该 Task 且处于原项目的需求会更新状态。等待执行节点审批时需求保持进行中。运行成功结算后需求进入待审核。重放原派发键时仍返回首次提交的回执。

真库竞态测试通过旧运行晚于重跑结束、移项后的旧项目写入、排队取消和撤权、最后活跃节点结束前的失败状态及事务失败回滚。HTTP 测试确认并发派发后的旧编辑返回 409，旧客户端的状态字段不会覆写新 Task 的状态，正常标题编辑及审计继续有效。打包 Chrome 从原派发回执打开同一运行，真实 Runner 完成脚本后网页审批成功。另一个 API 读回原需求为待审核，独立 MongoDB 读取同一个 Task 的当前进度为已完成，首次派发回执仍保留原始状态。终态后再次重放仍返回原 Task 与 Run。历史进度修复和手动关闭见下节。见 [MongoDB Task 与需求状态回执](mongodb-v18-issue-task-progress-receipt.json)。

### 4.1 MongoDB v18 历史 Task 进度回填

独立 Worker 后台按原派发记录的主键分页扫描。每页最多 32 条，受超时和取消约束。对进度缺失或与终态运行不一致的记录，先锁定原 Run，再核对原 Task、工作流和需求所属项目。需求仍指向该 Task 时才更新当前状态。原派发回执保持原样，已经缺失的 Run 保留历史回执。

MongoDB 7.0.34 真库通过三项历史回填及四项既有状态联动竞态。两个 Worker 同时处理旧记录时只收敛到同一终态。需求已移项、仍有活跃节点、记录缺失和分页被取消均有对应校验。

生产入口另用打包 Chrome、原生 Runner 和隔离副本集联验。原运行执行及网页审批完成后停止原 Worker，写入测试用的滞后状态。独立 API 启动后持续读到滞后状态，重启 Worker 后由该 API 读回同一需求待审核，原 Task 进度为已完成。原 Run 修订、审批和派发回执保持原值，同键仍可重放。见 [MongoDB 历史 Task 进度回填回执](mongodb-v18-issue-task-history-reconciliation-receipt.json)。

### 4.1 MongoDB 需求关闭与重开

关闭和派发使用同一个需求写入锁。关闭在同一个多数派事务中核对项目写权限、原 Task、关联运行及子运行。仍有执行或引用不完整时返回冲突。已经结束的执行可以在工作区清理任务等待期间关闭。关闭和重开各记录一次当前操作者。关闭后同键重放仍返回原 Task 和 Run，新派发被拒绝。重开恢复待处理和自动化资格。跟踪器已经关闭的需求遵循原跟踪器状态。

三项 MongoDB 7.0.34 真库竞态验证关闭与派发的并发、旧运行重启拒绝和历史不完整时拒绝。四项 HTTP 回归同时覆盖 MongoDB 和 SQLite。打包 Chrome 通过 MUI 和 Rust SDK 派发需求，由真实 Runner 执行并网页审批。项目写入人在原需求关闭与重开均返回 200，查看者看不到操作按钮并收到 403。独立读取核对原运行、审批、派发回执及两条原需求审计。见 [需求关闭与重开回执](mongodb-v18-issue-closure-receipt.json)。

### 4.1 MongoDB v19 需求删除与接续

v19 在同一事务确认项目写权限，锁住原需求并登记删除命令及运行清单。存在历史执行时要求显式确认强制删除，活跃或移项后归属不一致的历史拒绝删除。已提交删除命令的需求禁止重新派发、编辑与追加内容。关联运行按子节点在前的顺序处理，清理以原 Runner 和原工作区回执为准。等待清理时返回 202，授权用户可用相同参数从另一 API 实例继续。完成后返回 204，保留受权限限制的删除和原派发身份，防止原 ID 重新创建。

MongoDB 7.0.34 真库与独立 API 联验通过。使用实际 v18 Worker 时，v19 升级被拦下。正常停止旧 Worker 后显式升级成功，原需求及 18 条迁移记录保留。

打包 Chrome 中的真实 Runner 已执行并通过节点审批。运行中删除及缺少强制确认的请求返回 409，只读成员返回 403。项目写入人通过 Rust SDK 确认后先收到 202，刷新并在另一个 API 实例用原参数重试得到 204。真库确认清理来自原 Runner，并保留原 Task 派发回执及终态、Run 删除记录。缺少可验证原项目的旧运行及移项后的历史仍拒绝删除。见 [MongoDB v19 需求删除回执](mongodb-v19-issue-deletion-receipt.json)。

### 4.1 MongoDB v20 项目需求定时派发

v20 持久化项目需求定时配置和每次触发记录。存储按原定触发时间和租约代次裁决接手。已有派发事务一并提交需求、Task、Run 和触发回执。改动配置、禁用计划、撤销当前写入人或 Runner 权限、归档项目或删除需求时，尚未提交的触发需重新通过权限和版本校验。同一个需求的后续触发保留跳过记录。项目 API 按当前项目成员权限读取计划和结果。

MongoDB 7.0.34 隔离副本集通过存储与 API 竞态测试。两个正式 Worker 进程竞争同一条已到期的测试触发，真实 Runner 执行原任务并通过审批与清理，只留下一个 Task、Run 和派发回执。后续触发跳过，禁用后清理触发游标。权限撤销、需求删除、项目归档和过期租约写入均通过拒绝用例。

真实 v17 目录有活跃 Worker 心跳时，升级在写入任何中间迁移前返回拒绝，原目录清单和迁移账本保持原值。另用实际 v19 Worker 和原生 CLI 复验，正常停止后显式升级到 v20，原需求和 19 条登记保留。通用调度管理界面与其他调度类型继续验收。见 [v20 项目需求定时派发回执](mongodb-v20-project-issue-calendar-receipt.json)。

### 4.1 MongoDB 固定 Runner 私有 Git HTTPS 检出

执行目录 v13 增加个人 HTTPS Git 凭据和平台 Git 主机授权。可从 v12 显式升级。启动审计拒绝缺失版本。管理员为具体 HTTPS 主机和端口登记可达地址，更新与删除核验授权版本。个人凭据按账户及主机端口隔离，加密保存。领取任务时才解析派发账户对该运行所需的授权和凭据。

项目 Owner 可绑定默认仓库。派发将 HTTPS 地址、仓库标识和基础分支固定到运行，并生成任务内的本地工作分支。Runner 校验证书和已批准地址，下载代码后才运行工作流。队列保存检出意图，工作流进程取不到这次检出的 Token。

本机真库验收使用带认证的 Git Smart HTTPS 源站，仓库默认 HEAD 与项目设置的基础分支不同。实际 Runner 下载 Git pack，提交号、本地工作分支和证据文件一致。组合进程和独立 API/Worker 各实测两轮私有仓库检出。组合模式通过打包的 MUI 与 Rust SDK 审批。Hub 原任务进入待审，审核和同步仅勾选原 `tasks.md` 条目。参见 [Git HTTPS 检出验收回执](mongodb-execution-git-checkout-receipt.json)。

### 4.1 MongoDB 固定 Runner 工作流出站通知

执行目录 v14 增加通知队列和人工处置回执。运行事件与通知记录同事务提交。发送者领取任务后会复查接收成员权限、已验证的绑定、企业范围和凭据版本，然后持久化本次发送意图。明确未送达可重试。网络中断或结果未知时保留该代次。已提交发送意图的任务恢复后不会自动重发。人工确认按项目、操作者和请求键记录回执。

MUI 通知页使用 Rust SDK 加载送达记录，支持回到原运行。项目只读成员可查看，管理者可确认结果待核对的记录。LOOP 编辑器可选择已核验接收人的机器人。实际 Runner 进入审批时产生一条已获渠道回执的通知。浏览器审批后的完成消息由本地钉钉接口夹具模拟不明确应答，两名发送者未发送重复消息。Hub 审核后更新原 `tasks.md` 条目。见 [工作流出站通知验收回执](mongodb-execution-notification-receipt.json)。

### 4.1 MongoDB 固定 Runner 通知账号绑定与试发

执行目录 v15 增加接收租约、绑定挑战、接收人绑定、事件回执及试发记录。同一通知应用由一个有效租约接收事件。仅受信任的私聊发送人能够触发自身绑定。浏览器登录的项目成员认领限时链接，再由原发送人在聊天中确认。重新投递同一事件不会产生新的绑定。解绑让原接收资格失效。

机器人管理页可启动绑定接收、查看接收人并试发。试发先提交发送意图，获得有效渠道回执后才验证接收人。重放同一请求键读取原回执。MUI 操作经过 Rust SDK，成员可在个人通知账号列表解除绑定。

本机验收使用实际钉钉 Stream 适配器与 TLS WebSocket 测试端点，从未绑定状态开始。Chrome 登录后完成认领，其他发送人和项目外账号被拒绝。原发送人确认后，管理员从 MUI 试发，重放返回原回执。新接收人的工作流通知获得接口测试回执。真实 Runner 执行后在 Chrome 审批，Hub 审核并回写原任务清单。场景连续通过三轮，最终构建再复验一轮。参见 [账号绑定与试发验收回执](mongodb-execution-notification-binding-receipt.json)。

v15 在发布前修正了两个索引参数。未绑定发送人可并行发起挑战，已发放的公开标识继续保持唯一，挑战到清理时间后可由 TTL 索引回收。旧验收回执保留当时使用的摘要，并补记发布前修正后的摘要和复验入口。

### 4.1 MongoDB 项目 Runner 自动分配

执行目录 v16 增加项目自动队列索引。MUI 通过 Rust SDK 提交 `assignment: "auto"` 和派发键。Hub 项目可把派发目标设为 `project-auto`。两种入口先在 MongoDB 保存同一个可重放的派发回执，等待项目内在线、授权有效且能力匹配的 Runner。

独立 Worker 优先查看并发占用较少的 Runner，并合并同一台机器的自动和固定队列。运行获得首次执行租约前，丢失原 Runner 会话或授权时可重新排队，保留原顺序和派发键。首次租约确认后，运行绑定已选机器和工作区。

本机实际启动两个 Runner 进程、独立 API 和可重启的 Worker。Chrome 刷新后重发首次响应丢失的自动派发，返回原运行。两个 Runner 同时满载时，Hub 任务以原键排队。重启 Worker 后，较早的固定任务优先，随后自动任务由另一台空闲 Runner 执行。执行审批保留原运行，Hub 审核仅回写原 `tasks.md` 条目。端到端通过两轮，队列并发和迁移审计通过三轮竞态测试。见 [项目自动分配验收回执](mongodb-execution-project-auto-receipt.json)。

### 4.1 MongoDB 子 LOOP 调度与产物交接

执行目录 v17 将子运行、父节点尝试和原共享工作区写入同一事务。固定和项目自动分配的根运行均可调用可见的子 LOOP。子运行共用根运行的 Runner 名额、工作区和沙箱快照。Worker 重启后从已保存的子运行继续。旧租约或旧节点尝试无法创建子运行或下发 Runner 任务。父节点已解除关联的待审子运行进入正常取消流程，仍关联的审批保持待审。

本机以每个 Runner 一个运行名额启动实际执行 API、独立 Worker、Runner 和 Hub。浏览器从父节点进入子运行，替换 Worker 后仍可完成原审批并返回原节点。父流程的脚本核对原工作区文件及传递的产物。Hub 以同一父运行回执送审并仅勾选原 `tasks.md` 条目。引擎在真库复验两层子运行，删除已启动的共享流程定义并替换 Worker 后，父任务仍能接收原审批产物。参见 [子 LOOP 验收回执](mongodb-execution-nested-loop-receipt.json)。

自动派发回归发现，审批关卡已发布与 Worker 释放租约之间会短暂返回冲突。MongoDB 现在接受原节点版本和相同租约代次的审批，并保留已释放的租约状态。运行取消、节点变更或租约换代后，旧决定仍会被拒绝。

4.1 保持开放。其余工作台功能、需求完整生命周期和外部同步、通知对话执行、企业微信、模型生成报告、Git 推送和合并请求、SSH 及个人 OAuth 仍待接入。真实企业通知渠道、飞书整体验收、真实模型和跨主机工作区恢复、团队发布归档和 Tauri 整体验收、4.2 ScyllaDB、4.3 目标拓扑及容量、4.4 MySQL 切换保留原验收条件。

### 4.1 MongoDB 业务域与项目归属

固定执行 API 接通既有 MongoDB 业务域目录、项目归属和归属历史。读取和写入沿用当前版本、唯一名称与事务约束。Rust SDK 承载四项业务域操作，MUI 复用当前会话能力显示目录和项目归属。平台管理员可创建、编辑和调整归属。项目 Owner 可以设置首次归属并查看历史。业务域管理员编辑时保留平台管理员维护的状态和管理员名单。

MongoDB 7.0.34 实际副本集通过双 API 连接的竞态测试。同一原归属上的两个并发请求只提交一条历史，第二个连接读回原操作者、变更原因和当前值。真实 Chrome 加载编译后的 WASM，验证平台管理员创建、项目 Owner 写入并读历史、只读成员查看归属。4.1 的其余执行功能和 4.4 跨库数据范围继续验收。 [业务域与取消验收回执](fixed-execution-business-domain-and-cancellation-receipt.json)。

### 4.1 业务域报表的数据源与口径

报表沿用 `GET /api/business-domain-report`。请求先加载业务域权限和当前项目归属，再将允许读取的项目列表交给同一执行库的聚合读取器。业务域查看权限覆盖汇总数据。运行详情和日志继续由各自的项目权限控制。项目集合为空时，响应的统计范围也为空。

| 数据 | 适配要求 |
| --- | --- |
| 项目与业务域 | 使用当前归属、状态及项目名称。转移项目后，该项目历史用量随当前归属重算。 |
| 需求生命周期 | 读取完成时间、关闭与重开操作和澄清开始时间。旧数据的估算完成时间和缺失计数沿用现行规则。 |
| 运行和事件 | 按已授权项目读取原运行、子运行、节点计时、代次事件和 Token。交付完成窗口内的需求仍计入更早的尝试。报表查询的范围独立于运行列表的分页。 |
| 合并请求 | 读取所选项目需求的合并状态、实际合并时间及每一轮执行关联的 MR。区分时间缺失和先合并后完成。 |
| 概览用量 | 对齐现有报表的运行、需求、用量、会话和外部导入数据。外部数据依照现有账户及项目归属进行筛选。 |

MongoDB 已有项目、业务域、需求和运行的权威记录。报表接入还需可验证的事件和合并请求投影、完整概览数据源，以及与 SQL 回执同口径的验收。已抽取共用交付指标计算及 HTTP 存储接口。HTTP 回归通过八项，交付指标和现有统计共通过四十三项定向回归，SQL 仓储包全量测试通过。回归覆盖排除越权项目、空范围、跨日时区、历史完成时间估算、多个 MR、缺少 MR 时间和子流程重试。后续实库对照应覆盖跨域调整、未分类项目、无访问权限用户、跨时间窗口的多次执行、多个 MR 及缺时间证据。 [报表存储和计算验收回执](business-domain-report-portability-receipt.json)。

#### MongoDB 项目和计时数据复验

候选 `83be37d0` 将实际需求列表接入项目范围查询。查询保留原排序和删除中的记录，排除图片数据。项目外的坏记录不影响授权需求列表，授权项目内无法解析的数据通过接口返回错误。运行详情与实时流共用计时投影。按 Run ID 分批读取完整计时历史并保留持久游标顺序，包含同一时刻的多次启动与重试。

隔离 MongoDB 7.0.34 副本集上的五项仓储测试和一项实际 HTTP 测试通过竞态检测。验收覆盖分批 Run ID、长时间线、异常计时记录及权限隔离。容器和数据卷已清理。

`5c8f9eb2` 将同一计时投影接入需求运行历史。读操作保留原项目校验和运行排序。旧运行缺少有效开始事件时才取精简节点时间。真实 MongoDB 的历史计时测试和已挂载 HTTP 的权限、派发重放与列表回归通过竞态检测。合并请求和概览数据源按 4.1 继续接入。 [实库读取回执](mongodb-business-evidence-verification-receipt.json)。

`db92e4ab` 增加授权项目的报表运行历史读取。MongoDB 在同一快照取完整的尝试、精简节点和持久排序的计时事件。项目范围为空时返回空结果。没有项目标记的旧运行仅沿已获准需求回补，已标记运行按原项目读取。目录 023 通过新增项目历史索引支持两条查询，原 001 至 022 的迁移历史和校验和保持一致。

MongoDB 7.0.34 副本集通过十二项定向测试，无跳过。测试核对索引提示、跨项目排除、选中记录损坏时拒绝返回部分结果，以及 v22 到 v23 的目录升级和原 v21 受控目录。该候选的普通启动门槛为 v23。完整合并请求数据、报表装配和新目录上的认证跨库接管复验继续验收。 [MongoDB v23 读取与升级回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v24 合并请求原始证据

目录 024 新增以代码托管项目和 MR 编号为键的账本。登记命令在同一事务修改账本和关联需求。两个项目竞争同一个 MR 时只有一处登记成功，重放保留原操作者。托管端状态单独记录，每个 MR 按原纳秒时间保存合并证据。较旧的轮询结果不能覆盖较新的状态。报表取数在同一快照以需求的当前项目归属限定 MR 记录。

候选 `38b6bb7a` 在 MongoDB 7.0.34 实际副本集通过十二项定向测试。覆盖跨项目竞争、无部分提交、合并时间、晚到结果、v23 升级及迁移覆盖检查。现有 MySQL 反向导出遇到非空 MR 账本会明确拒绝。后续接入真实 tracker 轮询、交付对账和报表 API，并补齐账本反向迁移。 [MongoDB v24 真库回执](mongodb-business-evidence-verification-receipt.json)。

首轮全包竞态测试有 153 项通过，6 项需要大载荷、故障注入或多成员夹具而跳过，1 条旧测试因预期已绑定运行可改绑而失败。`011dc0c1` 更正测试预期并保留原快照屏障。真实副本集复验验证图状态写入保留原需求关联、对开放需求的首次绑定更新授权、关闭需求拒绝首绑，两个用例均通过竞态检测。全包首轮及复跑的原始日志在同一回执登记。

在干净候选 `1fd92106` 上使用独立 MongoDB 7.0.34 单成员副本集复跑全包竞态测试，耗时 206.485 秒。155 项通过，6 项按夹具条件跳过，退出码为 0。跳过项分别为两项 64 MiB 载荷、一项提交响应丢失注入和三项多成员故障切换。两项需求关联复验均在全包运行中通过，容器和两个匿名卷已清理。 [全包复跑回执](mongodb-business-evidence-verification-receipt.json)。

#### 共享交付指标组装与 MongoDB 授权快照

候选 `7c1ecaa6` 让现有 SQL 报表复用项目分组和交付指标计算。MongoDB 在同一副本集快照内复核业务域查看权或未分类项目所有权，读取当前归属、需求、完整运行计时、合并请求状态和候选运行的原始产物。交付完成窗口仍包含更早的贡献尝试。项目转到另一个业务域后，原业务域的用户无法按旧归属读取。

MongoDB 7.0.34 和 SQLite 的定向竞态回归通过 17 项顶层用例，另跳过 1 个未配置 MySQL 连接的子用例。实际 SQL 报表 HTTP 另通过 7 项，覆盖授权读取、拒绝越权和未认证请求、筛选参数错误。MongoDB 固定执行的完整报表还需接入外部用量、计价及交互证据、目标分支分类和交付状态对账。 [报表组装回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 外部执行用量来源

`775d0b23` 抽取外部执行用量的存储接口。固定 MongoDB 执行平台沿用 `/api/insights/v1/sources` 和 `/api/insights/v1/ingest`，项目管理员创建或撤销上报来源，来源凭证只授权提交所属项目的执行事实。导入与来源撤销使用同一事务边界，系统从已存来源确认项目和用户映射。同一来源的记录 ID 和执行 ID 都参与幂等检查。查询依照授权项目、映射用户和时间范围读取，撤销来源后历史事实仍可用于统计。

MongoDB 7.0.34 副本集加 SQLite 对照通过 13 项竞态回归，无跳过。实际 HTTP 路由覆盖来源管理权限、跨项目限制、重复导入、冲突及撤销。真库升级验证 v24 到 v25 保留历史目录，旧有已审计批次按原前缀识别。反向导出会拒绝暂未覆盖的非空来源或执行集合。CLI 已编译，依赖双库隔离连接的反向用例仍待验收。外部事实可通过已授权范围读取，继续接入完整业务域报表的计价、交互趋势和交付对账。 [v25 真库回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 执行概览与计价

候选 4560a7c7 将执行摘要、趋势、项目归属、计价与汇率转换交由 SQL 和 MongoDB 共用。MongoDB 以同一快照读回项目归属、原运行和外部执行事实。已撤销来源的旧记录继续参与统计。项目换域后按当前权限读取，运行用量时间窗与交付历史尝试保持各自原有口径。

MongoDB 7.0.34 单成员副本集与 SQLite 对照的四包竞态复跑通过 76 项顶层用例。同一源码另用官方固定摘要的独立 MySQL 8.4.13 ARM64 复跑此前跳过的定价、跨仓库 MR 计数及交付指标三项，全部通过竞态检查。首次 HTTP 编译缺生成的原生聊天资源，补齐同源资源后四包复跑退出 0。固定报表入口继续等待 MR tracker 发现与轮询、目标分支分类、交互事实、交付对账和每周吞吐。 [执行概览回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 固定 Worker 的合并请求发现与轮询

候选 70562e0a 从已完成的手动 Runner 派发读取原操作者、冻结仓库与工作分支，并核对成功 MR 节点的规范产物。Worker 用原登记账户的托管凭证查询 GitHub、GitHub Enterprise 或 GitLab。根据托管侧的实际源仓库与分支确认归属。写回前复核项目、仓库和需求，使用项目与需求的写入锁，撤权或迁移后重新核验。绑定项目的账本不会随需求转移到另一个项目的报表。

真实 MongoDB 7.0.34 副本集七项和受控托管端三项竞态测试通过，均无跳过。两轮执行服务构建通过，回执绑定最终源码及二进制。真实托管账号和随包 Worker 的联验、多仓库及工蜂识别、分支分类和交付对账仍需验收。固定后端的完整报表入口待相关证据齐全后启用。 [真库与 Worker 回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 合并观测与需求交付对账

候选 13f882e9 在同一事务保存托管端状态和更新原需求。先读取原仓库声明的默认分支与集成分支，核对冻结版本和当前授权。仅合入集成分支时，需求继续等待主干证据。多个已关联的 MR 需分别核验，不能用一个结果替代其他仓库。缺凭据、旧观测、仓库迁移及人工关闭或重开均保留原有业务结果。

MongoDB 7.0.34 真库 13 项和受控托管端 3 项通过竞态检测，无跳过。故障注入证明需求更新被拒时合并状态一同回滚，执行服务构建与资源清理通过。原生多仓库发现、基线提升后的提交可达性、真实托管端联验及交付吞吐统计仍需验收。 [真库与 Worker 回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 已核验交付的归因与周吞吐

候选 5371c113 在已授权的 MongoDB 快照中纳入已核验的原生交付，并按需求当前业务域归因。SQL 路径和 MongoDB 共用 TAPD 需求归组、执行人回退和周统计口径。旧来源缺乏主干证明时不计入已交付。内部报表分别记录未核实的需求分组、缺失结束时间和缺失执行人的样本数。当前仍待补全对话和多仓库归因，以及基线提升后的提交可达性证明。

纯计算 17 项、SQLite 仓储 6 项和 MongoDB 7.0.34 真库 12 项通过竞态检测。覆盖原派发、分支证据变化、未核实导入、主从运行归组及周窗口边界。执行服务构建通过，测试夹具已清理。固定 MongoDB 的完整业务报表入口继续按完整数据范围验收。 [交付指标回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 用 GitLab 历史确认进入主干

候选 c3accb23 复用固定 Worker 的 GitLab 访问权限，读取同仓库普通合并的原始提交、两条父提交和默认分支头。仅当共同祖先等于原合并提交时认定该提交确实在核验的主干历史内。分支头在读取期间变化时保留原结果。明确的非祖先结果或授权版本失效会排除已核实统计，历史需求状态保留原记录。 [GitLab 共同祖先查询](https://docs.gitlab.com/api/repositories/#get-merge-base) · [GitLab 提交对象](https://docs.gitlab.com/api/commits/#retrieve-a-commit)。

受控托管端三项和真实 MongoDB 7.0.34 仓储十一项通过竞态检测，无跳过。验收覆盖第二父节点核对、错提交、错目标、分支头变动、授权撤销、旧结果和回滚。实际托管环境验证、GitHub 提升、压缩和快进合并、缺少原始 SHA 的历史及完整报表仍待验收。 [主干证明回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB v25 用 GitHub 和获批准的 GitHub Enterprise 历史确认进入主干

候选 `9cf28f82` 在固定 Worker 中读取原 PR、同仓库双亲合并和默认分支头，用不可变提交摘要核对共同祖先。复核后默认分支或分支头发生变化时保留原证据。确认合并提交已离开主干历史，或原账户凭据和站点授权失效时，已核实统计排除该记录，原需求历史保留。 [GitHub 拉取请求](https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request) · [GitHub 提交比较](https://docs.github.com/en/rest/commits/commits#compare-two-commits)。

受控托管端十项及五十八个子测试通过，真实 MongoDB 7.0.34 单节点副本集十二项及十三个子测试通过。两组均开启竞态检测，执行服务 macOS arm64 构建通过。真实 GitHub 写入用例因需要专用仓库与授权跳过。托管端整体验收、压缩与快进合并、多仓库和对话归因、完整报表仍按 4.1 验收。 [主干证明回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB 多仓库交付对账

候选 `ecf16010` 在手动派发时冻结每个仓库的检出身份和交付分支。只有末次成功的节点产物可以作为对应仓库的候选。固定 Worker 校验原帐号和原运行权限。全部可写仓库的证据齐全后，原需求才能按合并结果完成并计入交付。旧多仓回执缺少逐仓绑定、产物目录不一致、跨运行已有引用或撤销授权时，保留历史并停止相应归因。

真实 MongoDB 7.0.34 副本集通过 14 项必测和 5 项兼容测试，受控托管端通过 5 项竞态测试。执行服务构建通过，无测试跳过。真实托管写入、完整对话归因和报表 HTTP 继续按 4.1 验收。 [多仓库验收回执](mongodb-business-evidence-verification-receipt.json)。

#### MongoDB 对话与工作流交付归因

候选 `9e7fdb3a` 在原需求作用域复核会话关联的合并请求。纯对话按工作区和需求历史归因，混合组沿用 SQL 口径优先使用工作流派发。对话绑定不能替代同次派发缺失的仓库证明。MongoDB 真库、SQLite 报表对照与 HTTP 门禁共通过 11 项竞态测试，无跳过。完整业务域报表仍需接入全部尝试、阶段、分类和成本统计，现有 HTTP 保持 501。 [对话归因回执](mongodb-business-evidence-verification-receipt.json)。

候选 `db613742` 复用 SQL 报表聚合，MongoDB 真库已能核对尝试、阶段、分类、成本和分组统计。41 项竞态测试通过，其中 MongoDB 与 SQLite 的真库结果对照耗时 1.44 秒。两项可选的 MySQL 报表子测试跳过。剩余 HTTP 验收覆盖托管端归因证明、跨项目合并记录、读权限和缓存权限，完整报表路由保持 501。 [聚合验收回执](mongodb-business-evidence-verification-receipt.json)。

候选 `5c0bef32` 在 MongoDB 同一主节点快照内核对账号、平台角色、业务域权限和项目归属，再读取报表数据。共享报表范围内其他项目的运行、其他需求的 MR 状态和分支规则不能用于当前需求。真库和 HTTP 门禁合计八项竞态测试通过，无跳过。托管端产物链接识别、确认默认分支的归因和完整报表 HTTP 仍按 4.1 验收。 [权限快照回执](mongodb-business-evidence-verification-receipt.json)。

候选 `b8d1e4ea` 从冻结派发的仓库、执行尝试和需求归属读取提供商证据。在本机 arm64 MongoDB 7.0.34 副本集中，两条 GitHub PR 和一条 GitLab MR 覆盖多仓库交付，重复链接及错绑观测无法替代原仓库，集成分支合入与默认分支交付分别计数。工蜂能识别对应仓库，缺少可信观测时交付保持未确认。13 项竞态测试通过，无跳过，原生数据库进程已清理。历史归档、会话归因和完整报表 HTTP 继续按 4.1 验收。 [多提供商真库回执](mongodb-business-evidence-verification-receipt.json)。

候选 `a7a0e652` 接通 MongoDB 的 `/api/business-domain-report`。在一个授权快照内核验当前成员、项目归属和交付证据，完整范围返回 200，缺少可核验的历史或交付数据返回明确的 503。原生副本集 4 项竞态回归验证直接会话交付、多仓库归因、第二个 API 连接转移项目、撤权和证据撤回，无跳过。缺少源账本的迁移档案及托管端、浏览器专项继续验收。 [报表 HTTP 真库回执](mongodb-business-evidence-verification-receipt.json)。

### 4.1 MongoDB TAPD 导入与重新同步

提交 `bc222f78` 将原始 TAPD 工作项、当前项目权限校验和操作审计接到同一 MongoDB 事务。v26 离线迁移为工作空间、类型和外部 ID 建立有界索引，保留原始归档和历史需求编号。重复或来源不明的记录只阻断对应工作项。原生 MongoDB 7.0.34 独立竞态复验覆盖 v25 升级、拒绝运行中的 Worker、并发导入、跨项目冲突、读取过程中撤权及原记录更新。

提交 `3bd10735` 通过 Rust SDK WASM 接通 MUI 导入和重新同步。真实 Chrome 以当前项目、仓库、LOOP 和工作分支完成两次操作，第二个 MongoDB 连接读回原需求和两条审计记录。只读成员与未配置 TAPD 的项目不会显示操作入口。测试使用受控 TAPD MCP，托管 TAPD、生产配置和 Tauri 专项仍待验收。 [TAPD 迁移与 Chrome 验收回执](mongodb-tapd-identity-verification-receipt.json)。

### 4.2 ScyllaDB 执行目录与运行命令

执行库使用独立的 keyspace，在指定写入数据中心使用 `LOCAL_QUORUM` 和 `LOCAL_SERIAL`。管理工具从预建 keyspace 初始化执行目录。CQL 版本、文件摘要、迁移批次、开始和完成时间均进入账本。显式升级需通过已有账本及物理表结构审计。 [ScyllaDB 一致性级别](https://docs.scylladb.com/manual/stable/cql/consistency.html)

每个项目和派发键经长度编码后计算 SHA-256，用完整摘要生成运行标识和分区地址。创建、封存、重放和租约换代使用同一条权威记录。运行修订和命令修订分开维护。运行状态和租约单独存列，续租或释放无需重写运行图。审批校验当前运行修订和租约代次，写入响应丢失时从原分区读取操作回执。仅确认已提交的命令才返回成功。业务对象可在后续增加读取投影，条件写范围始终限于本次命令的权威分区。 [ScyllaDB 条件写](https://docs.scylladb.com/manual/stable/features/lwt.html)

此适配覆盖精确键运行命令和有界运行快照。Runner 注册与队列、项目和成员授权、按项目和状态查询、日志和产物分块、运行恢复与 Web/Tauri 入口仍需接线。此阶段的 `scylladb` 正常启动会审计目录并保持服务关闭。4.2、目标环境容量和跨引擎迁移保持原验收条件。

本机真实 ScyllaDB 2025.1.17 上，从空 keyspace 初始化执行目录。两个并发初始化进程均返回同一版本和迁移批次。普通启动、空库升级与误用其他业务 keyspace 均按条件退出，外部表的原记录完整保留。独立连接验证派发重放、不同请求冲突、封存、审批、续租和过期接管。真库读取 `WRITETIME` 确认续租和接管未改写运行图字段。隔离运行的整包竞态测试连续通过三轮。见 [ScyllaDB 执行目录与命令验收回执](scylladb-execution-catalog-run-commands-receipt.json)。

### 4.2 ScyllaDB 账户、个人 Token 和项目权限

执行目录 v2 新增账户、初始化授权、个人 Token 和项目成员记录。账户按规范化登录名定位稳定 ID，读取时核对原登录名和当前角色。首次本地管理员只有一个，以持久化的初始化记录恢复中断的注册。平台角色变更不会由旧会话或身份刷新覆盖。

个人 Token 先保留唯一 ID 和归属索引，再启用哈希记录。鉴权只读可用的原哈希记录。列表和撤销都核对原用户、Token ID 和哈希记录。项目列表先按用户查项目索引，再核实项目当前 Owner 和成员名单。项目名单编辑用版本条件提交，旧名单无法恢复已经撤销的权限。

已有 v1 运行和迁移批次应在显式升级后继续可用。此阶段仍需接入完整执行服务、Runner 注册与领取、业务操作和正式部署门禁。项目入组审批、业务域和仓库绑定沿用独立的后续适配任务。

本机真库使用正式二进制并发将已登记的 v1 CQL 目录升级到 v2。两个升级进程返回同一批次。核对 v1 摘要、批次、应用时间和原运行的产物元数据。原运行快照字节及 CQL 的写入时间一致。两个执行连接复验注册、登录、Token 签发与撤销，以及项目成员、只读用户和撤权。存储和真实 HTTP 处理器的专项竞态分别通过三轮。见 [ScyllaDB 身份与项目权限验收回执](scylladb-execution-identity-project-authority-receipt.json)。

### 4.2 ScyllaDB Runner 会话、终端任务和文件产物

执行目录 v3 新增 Runner 注册、项目授权引用、固定目标队列和分块产物。会话摘要索引只用于找到原机器，心跳、断开和注销写入核对当前会话。领取按 Runner 的队列候选定位任务，在任务主记录递增尝试号。日志事件和幂等序列随当前尝试写入，租约续期只修改任务头。完成回执保留终态和属于本次尝试的文件引用。

上传为每次尝试分配独立的分块版本。收到完整文件后才发布不可变清单。重试返回原清单，读回单块时校验摘要。原运行记录保留文件引用供后续读取。完整工作流服务、后台清理、其他 Runner 执行模式及目标环境容量仍按原验收条件推进。

本机 ScyllaDB 2025.1.17 真库从 v2 并发升级到 v3。两次升级和后续重放共享同一批次，前两版账本和原运行、账户、项目数据及写入时间均保留。真实 Runner 用一次性绑定码注册，在 macOS 沙箱里完成终端任务。另一个 CQL 连接读取到原任务的日志、成功回执和文件产物。到期接管回到原任务，旧凭证返回 401，旧尝试提交返回 409。分块验收覆盖上传中断、跨块读取、完整性检查及跨运行访问拒绝。

真库整包、HTTP 专项和最终队列专项分别通过三轮竞态测试。队列专项验证跨过 65 条失效候选后仍能领取原任务。见 [ScyllaDB Runner 和产物验收回执](scylladb-execution-runner-task-receipt.json)。

### 4.2 ScyllaDB LOOP 定义、发布与历史

执行目录 v4 增加 LOOP 定义和目录候选。每个 LOOP ID 使用一个分区，通用与项目定义各有当前记录。编辑时在同一个条件批次保存旧图和新版本，并用行版本判定竞争写入。发布同一版本可重试。删除后保留版本边界，防止旧编辑和历史记录进入新建的 LOOP。候选索引按桶分散，目录先定位候选，再核对当前定义及模板优先级。

历史权限以当前定义及所属项目为准。网页授权读取原项目后，如果定义在查询、恢复或发布前改变归属，存储将拒绝旧请求。通用模板和项目定义保留独立历史，恢复图时保留当前模板内的角色、规则和技能。执行服务接线和后端容量继续按原门槛验收。

本机真库通过 v3 到 v4 的并发升级，原运行、账户、项目、Runner 和前三版账本原样保留。两个连接复验并发保存胜者、历史恢复、发布重放、删除重建隔离和通用模板优先级。执行平台现有 HTTP 处理器核对项目成员、只读成员、其他项目成员和平台管理员。当另一个连接在授权期间转移 LOOP，历史读取和发布返回 409。见 [ScyllaDB LOOP 验收回执](scylladb-execution-workflow-receipt.json)。

整包 32 个用例和 HTTP 4 个用例分别通过三轮竞态测试。HTTP 回归包含已交付的身份认证、真实 Runner、租约接管和产物回传。真库还验证了 1.5 MiB 工作流的新旧内容完整落库，以及拒绝超出 4 MiB 的写入时不改变版本或历史。

### 4.2 ScyllaDB 项目加入审批与加密凭据

执行目录 v5 在已有项目分区中追加加入申请、凭据元数据和凭据密文列，保留 v1 到 v4 的 CQL 和审计账本。迁移只有在登记匹配的准备回执后才允许逐列更新，重启时从已完成的合法前缀继续。项目申请与凭据定位表存放唯一标识和项目 ID，查询仍核对项目原记录。

审批通过在同一项目行条件写入申请决定、成员清单和版本。凭据读写也核对当前成员和归档状态。凭据沿用已有的 AES-GCM 封装，并绑定项目和凭据 ID。列表和 LOOP 校验只投影元数据，解析运行环境变量时才读取密文。当前项目申请记录上限 4 MiB，元数据上限 256 KiB，密文列上限 4 MiB。账户级平台管理员角色通过独立账户分区读取，项目侧写入用项目版本校验成员或归档变化。

真库使用正式 CLI 并发从 v4 升级到 v5，重放沿用原批次。运行、账户、项目、Runner 和 LOOP 抽样数据及原写入时间都保留。迁移部分完成后恢复成功，缺少准备回执或物理列变更顺序不符时拒绝升级。固定执行 HTTP 路由验证申请、审批、成员凭据可见性和 LOOP 绑定及发布。停用凭据阻止后续发布，授权检查期间撤销成员也会阻止凭据读取。见 [ScyllaDB 项目与凭据验收回执](scylladb-execution-project-access-receipt.json)。

真库整包 40 项和 HTTP 5 项分别通过三轮竞态测试，包含旧版登录、真实 Runner 执行与接力、产物回传和 LOOP 历史回归。仓库绑定、业务域和完整执行服务接线继续按 OpenSpec 4.2 验收。

### 4.2 ScyllaDB 仓库归属与项目默认绑定

执行目录 v6 增加仓库目录、项目仓库定义和转移标记。仓库目录登记仓库 ID 的唯一可见归属。读取时同时核对项目定义、目录归属和本次归属标识。默认绑定更新与仓库修改共用项目条件写入。删除当前默认仓库时，同时清除默认指针。仓库地址继续复用现有校验与凭据隔离规则。

跨项目移动为源项目和目标项目分别登记转移标记，先检查两边归属权限，再准备目标定义。切换时在同一个仓库分区条件写入新归属和转移回执。发布前的恢复可以撤销暂存，保留原归属。发布后的恢复清除源项目旧定义和默认指针，并释放项目标记。归属切换后，派发以目录和归属标识为准，源项目的旧绑定无法解析到已迁移仓库。

正式 CLI 已在真库从 v5 并发升级到 v6，保留原账本、入组、凭据、LOOP、Runner 和运行样本及其写入时间。现有执行 HTTP 路由已验证仓库创建、默认绑定、跨项目转移、源权限失效、目标默认设置和删除清理。派发解析器复验了旧绑定拒绝和新项目默认解析。见 [ScyllaDB 仓库绑定验收回执](scylladb-execution-repository-receipt.json)。

两条独立连接在发布前后制造中断。发布前由普通仓库保存重试完成恢复和重新转移，发布后由普通项目更新清除旧绑定。并发恢复与发布共用同一份回执，只有一个终态生效。部分列迁移恢复后，旧项目加入申请仍通过原 ID 读取。

真库整包 48 项和 HTTP 6 项均通过三轮竞态测试，包含前序的登录、项目权限、工作流、真实 Runner、接力与产物回归。真实 Runner 的 `-h` 输出使用 Mantis 品牌。完整 Git 检出、执行服务接线、多节点故障和生产容量继续按原条件验收。

### 4.2 ScyllaDB 沙箱配置与 Runner 凭据交付

执行目录 v7 按沙箱 ID 存储定义、归属和版本。保存和删除使用授权时读取的同一修订。读列表时逐条核对目录候选的权威记录。删除平台管理员维护的默认覆盖后恢复内置默认配置。单条配置限制为 4 MiB。Docker 配方及限制可保存和回读。本轮执行验证覆盖 Native 终端任务。

固定 Runner 的终端任务保存沙箱快照和项目凭据 ID。新字段在无凭据时省略，旧任务的编码可以按原样重放。Runner 领单时读取当前可用凭据，并将解析出的值放入禁止缓存的响应。启用了当前 Native 沙箱无法执行的网络隔离或只读根文件系统选项时，入队会被拒绝。等待中的请求重新查询和交付任务前都会复核 Runner 会话。若轮换发生在已取得租约但还未交付的窗口，任务仍沿用原租约的过期接力流程。

本机真实 ScyllaDB 2025.1.17 使用正式 CLI 从 v6 并发升级到 v7。两次升级和重放共享原批次。10 条原始锚点及旧账本的内容和 CQL 写入时间一致。目录审计前后的普通启动均保持关闭。两个数据库连接复验并发修改、默认沙箱覆盖和失效候选。真实 Runner 读取派发时的环境快照和轮换后的凭据，输出脱敏，停用凭据的任务在交付前失败。已等待的旧会话在轮换后返回 401，新会话领取同一任务的第一次尝试。

真库整包 54 项和 HTTP 8 项各通过三轮竞态测试。共享逻辑复验同时通过 MongoDB 真库 3 项与 SQLite 11 项。两项 OpenSpec 通过严格校验，Chrome 核对 HTML 中的记录与回执链接。

ScyllaDB Docker 执行、Git 检出、正式 API 和 Worker 装配、多节点故障恢复及容量验收仍在计划内。见 [ScyllaDB 沙箱与 Runner 凭据验收回执](scylladb-execution-native-sandbox-receipt.json)。

### 4.2 ScyllaDB 运行头、列表和恢复审计

v8 在既有运行命令分区增加轻量运行头。创建和修改运行图时，运行头与状态、图快照一起条件写入。续租保留原有热字段更新。项目列表按项目、月份和 4 个分片查找候选，平台列表及恢复审计用各自的 32 个分片。每个候选回查原命令，核对标识、项目、创建时间与可见状态，再按创建时间及运行 ID 排序。负责人的筛选在列表达到 250 条上限前执行。

显式升级按页扫描既有命令，为有效运行补齐运行头和候选，再签收迁移批次。可重跑准备中的批次，已正确写入的运行头无需更新。封存或删除的命令保留原回执并排除在列表外。恢复审计可以查看当前运行中和等待中的候选。Worker 的执行许可继续依赖后续的调度回执与租约。

固定执行的列表、详情和等待接口复用权限检查。只读成员可查看授权项目，撤销成员后直接访问被拒绝。权限查询遇到尚未提交的运行时返回 404，避免该运行并发出现后被原请求读取或修改。正式 API 和 Worker 仍由现有启动门禁控制。

正式 CLI 在独立的本机 ScyllaDB 2025.1.17 真库将 v7 并发升级到 v8，重放沿用同一批次。14 条样本的原始内容和 CQL 写入时间一致，旧账本完整保留。固定 HTTP 测试覆盖项目列表、运行详情、等待查询、撤权及并发创建。58 项存储测试和 10 项 HTTP 测试各通过三轮竞态检查，MongoDB 真库 3 项与 SQLite 8 项回归通过。两项 OpenSpec 严格校验和 Chrome 检查通过。见 [ScyllaDB 运行读取与恢复审计验收回执](scylladb-execution-run-index-receipt.json)。

### 4.2 ScyllaDB 固定 Runner 排队和名额回执

v9 以 Runner ID 为权威分区。条件批次同时记录递增排队号、队首变更、名额计数和本次操作回执。每批最多五行，所有条件写入位于同一分区。已提交的操作可以按原 ID 对账。Runner 离线时保留原顺序，永久撤销项目执行权限时结算原队首，再检查下一项。

运行分区先创建带明确调度标记的原任务。另一连接可以找到已提交但尚未入队的运行，并为原 ID 补齐排队票据。名额已写入但尚未回传时，下一次推进会读取待确认回执。取消先在运行分区落库，后到的名额回执只能释放同一个未启动的名额。项目的运行 ID、派发键和指纹保持稳定。旧版活跃运行继续可读，不会得到新的调度标记。

项目成员、Runner 归属、共享、会话和原生运行能力由现有仓储提供。名额确认与 Worker 首次执行授权分属两步。正式运行仍需完成首次领取时的权限与租约校验、任务回执恢复、工作区清理与名额释放的集成。

真实 Native Runner 已验证原生清理命令。运行终态后，由原 Runner 删除该项运行的工作区，并保留兄弟目录。同一 Runner 进程使用排他锁清理，持有工作区读锁的任务结束后再执行。重复提交沿用原清理回执。已运行任务的名额释放仍需接入正式 Worker 的清理回执。

本机真库通过 v8 到 v9 的并发升级与重跑。28 条原始样本的内容、适用的 CQL 写入时间和索引键一致。定向验证覆盖两个连接的抢占、队首撤权、离线保留队序、取消竞态，以及删除运行后的回执补确认。68 项存储和 11 项 HTTP 各通过三轮竞态检查，真实 MongoDB 5 项和 SQLite 8 项定向回归通过。旧 Runner 退出标记用例在混合运行中失败一次，独立复验连续通过三轮，原日志已保留。见 [ScyllaDB 固定 Runner 排队、名额和清理验收回执](scylladb-execution-fixed-admission-receipt.json)。

### 4.2 ScyllaDB 首次 Worker 领取与授权

Worker 只从原 Runner 已持有的名额发现运行。v10 升级为有效旧名额建立查找索引，保留原排队、名额、派发与任务数据。原运行仍需通过当前授权才能取得租约。

首次领取先在原运行写入操作 ID、尝试代次、Worker 和数据库时钟截止。项目和 Runner 再分别登记对应的短期领取保护。项目写权限、归属、共享、会话或必需能力变化时，在原运行分区裁决该领取后再更新授权。相同会话和能力下的正常心跳可以续期。授予 Worker 时，运行分区一次条件写入授权回执和第 1 代租约。旧操作无法清除较新的保护。

中断恢复只能中止已过期且尚未取得租约的领取。已授予的操作可以按原 ID 重读，同一 Worker 需要校验当前租约后才能使用。已获授的运行会被执行前取消和释放入口拒绝，后续须由正式 Worker 验证任务排空与清理回执。

本机真库 CLI 并发升级和重放保留 9 条旧账本与 47 条历史样本，仅为原有效占位增加查找记录。首次领取 8 项定向测试通过三轮竞态检查，覆盖并发领取、撤权、会话轮换、健康心跳、过期准备和丢失响应恢复。整包 76 项存储与 11 项 HTTP 回归通过。通用释放拦截补齐后通过三轮独立复验。MongoDB 真库 4 项与 SQLite 6 项定向回归通过。见 [ScyllaDB 首次 Worker 领取验收回执](scylladb-execution-worker-claim-receipt.json)。

### 4.2 ScyllaDB Worker 接力与原生脚本回写

v11 扩展原运行分区，保存 Worker 接手和交还回执，以及原生脚本的派发与完成证据。续租使用数据库时间和上一次观察到的截止时间。接手只推进当前已过期或已交还的代次，保留首次授权、原运行和 Runner 占位。原代次无法再续租、交还或回写。

Worker 在排队前持久化原生 Shell 脚本的固定输入和 Runner 任务 ID。ID 取决于原运行、节点和尝试次数。Runner 的开始与完成回执都绑定同一个任务与尝试。Worker 中断只停止自身协调，Runner 仍按自己的租约执行。新 Worker 从原任务读取结果、事件游标和产物清单，持有当前代次才能更新原运行。

本机验收使用真实 ScyllaDB、一个原生 Runner、两个独立 Worker 进程和真实 HTTP Runner 接口。分别在脚本执行中、Runner 回执入库后终止第一个 Worker，核对第二个 Worker 接回同一运行与任务、脚本仅启动一次、原代次提交被拒绝、日志和产物字节可读取。两种中断时点各通过三次，六项租约与队列定向用例也各通过三轮竞态检测。CLI 并发从 v10 升级到 v11 并重跑，保留原有的十条版本账本和 52 条历史证据样本。见 [ScyllaDB Worker 接力验收回执](scylladb-execution-fixed-worker-lease-receipt.json)。

完整复验通过 81 项 ScyllaDB 仓储用例与 11 项既有 Runner HTTP 用例。首轮仓储回归发现一项历史用例通过现已受限的通用入口释放测试租约，修正测试准备方式后全量通过。

正式 API 和 Worker 进程装配、审批、原工作区清理与精确名额释放、跨节点故障恢复及服务端容量仍需验收。单次 Runner 尝试过期时应记录结果不确定，等待对原进程和工作区的确认。

v11 时，带文件产物的完成请求先走在线租约校验。若数据库已提交结果但 HTTP 响应丢失，Worker 可以接回已落库的回执。Runner 重复确认完成请求的能力由 v12 阶段补齐。

### 4.2 ScyllaDB 已执行任务的工作区清理与名额释放

v12 在原运行分区增加可空的清理证据列。新建的单 Shell 任务要求 Runner 0.13.4 或更高版本。Runner 把工作区身份与实际运行目录、工作目录和受沙箱保护的随机标记绑定。清理前再次核对身份，确认删除的是同一个工作区，完成回执返回同一身份。

Worker 先用原脚本的任务 ID、尝试次数和确切终态回执建立清理意图。成功清理后，运行分区持久化针对原票的释放授权，Runner 队列按固定操作 ID 只结算一次，再将同一票写回原运行。可在清理结果入库后或队列释放后重新接手。只有 v11 无工作区身份的回执、原任务租约过期而无明确结果，或清理回执缺失时，原名额仍保留。

本机验收使用真实 ScyllaDB、原生 Runner 和独立 Worker 进程。核对脚本读不到身份标记，原工作目录被删除，兄弟目录和已上传产物仍可读取，后续 FIFO 任务只占用一次空出的名额。v11 到 v12 的 CLI 并发升级和重跑保留 11 条版本账本、52 条既有历史样本和两个专用于迁移的旧格式样本。见 [ScyllaDB 原生清理与释放验收回执](scylladb-execution-native-workspace-cleanup-receipt.json)。

带文件产物的完成请求也通过了真实 ScyllaDB HTTP 联验。Runner 当前会话仍有效时，可以重放同一尝试的完整终态回执，服务端仅确认已提交的回执。两个相同请求并发时，只有一次提交通知。更改回执内容、使用旧尝试或失效会话均失败，直接传输文件仍要求在线租约。清理与过期场景各通过三轮，终态回执重放也通过三轮。完整 v12 存储回归共通过 83 项。

旧的一次性清理意图若在物理删除后、成功回执落库前中断，仍需人工确认，名额继续保留。

#### 4.2 ScyllaDB 原生 Runner 清理接力

同一发行版的 API 和 Worker 为登记为 Linux 或 macOS、版本至少为 0.13.5 的原 Runner 建立最多两次尝试的清理意图。重试沿用原运行代次、任务 ID、Runner 及工作区身份。Runner 先将经过核对的原目录移入沙箱之外的私有目录并落盘记录，再删除原目录。原 Runner 重启后可接续部分清理或提交同一凭证。原目录缺失且没有记录、身份不符或出现替换目录时，原名额继续保留。

隔离 ScyllaDB 2025.1.17 RF1、正式 Worker 二进制和真实 macOS arm64 Runner 完成中断测试。代理在物理删除后拦截成功回执，原清理仍显示运行中，名额保留。终止原进程后，仅将原测试租约置为过期。Worker 重新排队，同一 Runner 用第二次尝试提交原凭证。名额只释放一次，原脚本未重跑，后续 FIFO 任务完成。另有五项 Runner 竞态和四项真库竞态通过。通用工作流、需求生命周期和目标拓扑仍按 4.2 和 4.3 验收。见 [清理接力回执](scylladb-execution-native-cleanup-recovery-receipt.json)。

### 4.2 ScyllaDB 独立 Worker 与需求内容存储

v13 增加 Worker 心跳表和五张需求内容表。正式二进制的 `-role worker` 启动时审计目录，使用独立进程身份登记 TTL 心跳，并按已登记的 Runner 分页查找排队和占位记录。接手仍由数据库租约决定。原生脚本结果回写后，Worker 继续处理原工作区清理和名额释放。当前可执行范围为不绑定仓库的单 Shell 节点。超出范围的工作流保留原队列位置。

需求列表按当前项目范围读取候选，并复核需求的实际归属。更新需求与写入评论使用同一需求分区的版本条件。图片先写入独立的不可变分块，需求记录一次发布完整清单。需求关闭、删除和派发等依赖执行历史的状态变更仍由后续生命周期适配负责。

本机真实 ScyllaDB 和原生 Runner 连续三轮验证独立可执行 Worker 进程接手、原尝试回写、清理、FIFO 后续任务及超出运行范围的工作流保留。接任 Worker 正常退出后删除了自身心跳。需求 HTTP 连续三轮验证列表和分页、写权限、跨项目迁移后的权限撤回、原评论和图片保留。v12 到 v13 的真实 CLI 并发升级和重放保留 12 条版本账本与 55 条旧样本，其中 3 条合成旧证据只用于检验原始数据和写入时间的保留。见 [ScyllaDB 独立 Worker 与需求内容验收回执](scylladb-execution-worker-and-issue-content-receipt.json)。

全量 ScyllaDB 仓储竞态回归通过 87 项。需求列表和图片的两项旧版 SQLite HTTP 回归通过。

本轮 Runner HTTP 使用正式处理器的隔离测试服务。整套执行 API、审批、角色与资产目录、需求生命周期、团队部署及服务端容量门槛继续验收。

### 4.2 ScyllaDB v17 需求历史与关闭重开

v17 在目录启用前分批扫描原运行权威记录。原项目、需求、任务、运行和派发坐标按需求分区留存。已核实结算的旧运行直接记录，其余进入待核验集合。同一需求的回填写入按顺序提交，不同需求仍可并行。运行时只核对原需求分区中有限批次的待核验项。每批最多核对八条关联，条件更新与待处理项移除在同一需求分区一并提交。见 [ScyllaDB 轻量事务分区约束](https://docs.scylladb.com/manual/stable/features/lwt.html)。

关闭和重开复核当前项目写权限以及需求项目归属和修订号。排队、运行未结算、澄清中或关联无法核实的需求仍保留原状态。关闭重放沿用原审计。

隔离 ScyllaDB RF1 从 v16 升级到 v17 保留 16 条旧账本记录和 33 条原运行关联。升级在回填之后中断，同一批次继续。抽样原运行数据、版本、写入时间和已删除回执一致。九条排队原运行先阻止关闭，结算后按批复验并完成关闭与重开。两个正式 API 进程核对成员命令、对端读取与只读、跨项目权限。真实 Worker、Runner 和 Hub 同轮验证原运行审批及 `tasks.md` 回写。见 [v17 需求历史验收回执](scylladb-v17-issue-execution-closure-receipt.json)。

### 4.2 ScyllaDB v18 原生需求派发

v18 在同一需求分区登记派发请求、原 Task、原 Run 和操作审计。首次接收冻结执行人、工作流和输入，重新读取项目写权限和 Runner 共享后确认派发。恢复索引按桶分页，替换 Worker 可在请求中断后继续发布原记录。正式 Worker 核对需求派发已发布后才向 Runner 队列送入该运行。旧运行历史在升级时补录工作流占用，保留原版本和派发回执。首次选择新工作流只在原默认工作流未执行、绑定仍与预订时一致时调整默认项。

隔离 ScyllaDB RF1 的四项仓储竞态用例通过，包括请求中断后的恢复、撤销权限后的拒绝、默认工作流变更和 v16 经 v17 到 v18 的历史保留。首次真实二进制测试收到空 HTTP 200。修复执行 API 的 Runner 仓库依赖后，两个 API 的并发派发均返回 HTTP 201 和同一个 Task、Run。原生 Runner 完成一次脚本并上传产物。经对端 API 审批后，替换 Worker 将需求推进到待审核并保留原 Task。另一个原生进程用例验证原 Hub 任务审批和 `tasks.md` 回写。见 [v18 需求派发验收回执](scylladb-v18-issue-dispatch-receipt.json)。

该派发路径适用于显式指定 Runner、无仓库的已发布单 Shell 工作流，可配置末尾人工审批。通用工作流和完整团队部署继续按 4.2 验收。目标拓扑的恢复与容量继续按 4.3 验收。

### 4.2 ScyllaDB v19 需求与已结算原生运行删除

需求分区用当前修订号将删除与派发、评论、附件和范围变更互斥。权限核对沿用当前项目写权限。无运行历史的需求可以删除；有关联运行时需要显式强制，并按原关联逐项核对。已启动的原生运行须有原工作区清理和 Runner 名额结算回执。未启动的运行须证明原入队状态和未执行。审计和应用按关联游标推进；在 Run 写入墓碑后中断，替换请求按原删除标识推进 Issue 游标。

真实 ScyllaDB RF1 通过四项仓储竞态用例，包含 v16 经 v17、v18 升级到 v19、派发中断恢复、无运行历史的内容删除，以及写入 Run 墓碑后恢复。两个正式 API、独立 Worker 和原生 Runner 验证运行未清理时强制删除返回 409。原清理和名额结算后，项目写入成员提交强制删除，两端返回 204。普通查询隐藏需求、原 Run 和产物入口。无关任务仍可读取，原派发、Task、Runner 尝试和名额回执保持一致。需求派发和独立 Hub 审批回写继续通过。[v19 需求删除验收回执](scylladb-v19-issue-deletion-receipt.json)。

当前运行删除范围为已结算的独立原生运行。子运行族、保留的运行产物物理清扫及通用工作流继续按 4.2 验收。

### 4.2 ScyllaDB v20 需求日历存储

日历按计划维护权威记录和原到期实例。到期索引用于分桶扫描，索引目标需复核计划版本与操作标识。并发领取由同一计划分区的条件写裁决。租约跨进程接手时保留原到期时间、准备参数与触发身份。已过时刻按原日历语义折叠，旧代次不得写回。

RF1 真库竞态测试验证两个存储会话争抢、过期接手、旧代次拒写、日历编辑后旧租约取消、已过时刻折叠、遗留索引的修复与下一页有界扫描，以及撤回 Runner 共享和跨项目操作被拒。升级到 v20 后 v16 原运行历史继续可核对。[日历存储验收回执](scylladb-v20-issue-calendar-storage-receipt.json)。

### 4.2 ScyllaDB v20 原生日历定时派发

项目日历将每次到期触发交给现有需求派发和 Runner 准入流程。Worker 在处理已准备的触发时复核日历代次、原需求、工作流和 Runner 授权。原派发已发布时，接任 Worker 先沿用原回执，再推进触发记录。取消的触发不会分配 Run。升级至 v20 前检查活跃实例登记，旧 Worker 在线时在任何新目录写入前拒绝。

七项 ScyllaDB RF1 仓储竞态测试通过。两个正式 API 和两个初始 Worker 核对同一到期触发，Runner 离线时只持久化准备记录。停止初始 Worker 后，测试仅推进该条夹具租约至过期，原 Runner 从保存的身份重连，替换 Worker 将触发从代次 1 接至 2，完成同一 Task 和 Run。原生 Runner 执行、审批和工作区清理通过，旧代次和跨项目请求被拒。首次编译因测试有未使用的导入失败，首次原生进程复验因夹具重连漏传原初始配置失败，修正测试后通过。通用工作流调度、跨 Runner 的不同工作区接力和目标发布拓扑继续按 4.2 与 4.3 验收。[v20 原生定时派发回执](scylladb-v20-native-issue-calendar-receipt.json)。

### 4.2 ScyllaDB v21 项目 Runner 自动分配

项目派发允许用稳定派发键提交自动分配。Runner 未空闲时保留原 Run 和入队时间。Worker 复核项目成员、共享范围、Runner 在线会话及并发名额。较早的固定派发优先。首次执行租约前，撤回旧分配时先封存原票据并释放名额，再沿用原键和顺序重排。取得首次租约后，原运行固定到已选 Runner。v21 增加项目队列和分桶恢复索引。清理遗留索引前先对照运行分区的权威状态，延迟提交无法恢复已经封存的旧候选。

ScyllaDB 2025.1.17 单成员真库的五项存储用例各通过三轮，另有 25 项定时派发、固定准入及 Worker 回归通过。独立运行的进程内辅助测试自行跳过，实际跨进程主测试通过。真实 Chrome 通过嵌入的 MUI 和 Rust SDK 丢弃首次响应，再用原键回到同一个 Run。两个真实 Runner 进程及接任 Worker 验证固定队首、自动任务释放后的接手、原产物、审批与原 Hub `tasks.md` 回写。首次原生验收的夹具把匿名访问预期写成 200，改为核对匿名 401 和登录后 200，在原二进制上通过复验。完整执行目录容量和其他工作流路径继续验收。[项目 Runner 自动分配回执](scylladb-v21-project-auto-runner-receipt.json)。

### 4.2 ScyllaDB v21 自动分配的执行前取消

运行协调器在 Run 分区先登记取消意图并使未确认的首次领取失效。Runner 分区随后封存尚未完成的名额操作，或释放实际发生过的原票据。协调器中断后，接任 Worker 沿用原 Run、派发键和原票据继续结算。执行租约已发放时，执行前取消返回冲突，原工作区、Runner 和清理职责继续归属原运行。旧放置撤回与取消并发时，以 Run 分区已提交的取消意图收敛。首轮先在存储与协调器验证。

四项真实 ScyllaDB 2025.1.17 单副本竞态测试各通过三轮。较广的 34 项仓储回归通过，其中跨进程主测试通过，直接单跑的辅助入口跳过。新编译的 Execution 与既有 Runner、Hub 和嵌入 MUI 资源复验三项原生场景。普通 Chrome 自动派发、审批、Hub 原任务和 `tasks.md` 回写均通过。临时容器与网络已清理。[自动分配取消验收回执](scylladb-v21-project-auto-cancellation-receipt.json)。

固定和项目自动分配的执行前取消已接到普通 `POST /api/runs/:id/cancel`。项目写入成员通过已有 SDK 操作发起取消，MUI 从 Run 控制状态读取当前可用性。首次 Worker 租约发放后拒绝执行前取消，租约随后过期也不能撤回。相同派发键在重复请求后保留原 Run、已取消状态和结算结果。单节点真库竞态测试覆盖固定排队、固定占位、未分配自动队列和自动占位。Chrome 实测成员通过「取消排队」完成操作，只读成员看不到该入口。此回执覆盖执行前取消。 [业务域与取消验收回执](fixed-execution-business-domain-and-cancellation-receipt.json)。

提交 `5b791815` 的认证三库回归通过。v29 正常 API 与 Worker、真实 Runner、审批、重启读回、两套 MySQL 停写检查和额外裁决表权限拒绝均复跑通过。真库普通运行时用例耗时 61.61 秒，夹具清理退出码为 0。 [三库回归](https://github.com/bingocatlion/agent-task/actions/runs/49573827389)。

### 4.2 ScyllaDB 原生运行取消与名额结算

项目写入成员通过执行工作台和 Hub 的原派发键发起取消。运行记录先在 ScyllaDB 条件写中保存取消请求，现有或接班 Worker 再停止原 Runner 任务。执行工作台从 Run 控制接口读取操作权限和可用性，等待期间显示「取消处理中」。

已领取的原生脚本要求 Runner 0.13.7 或以上版本回报工作区身份。Worker 校验原任务、原尝试及其回执，清理对应工作区后释放原名额。Runner 租约过期时保留待取消及占位状态。发布前或排队中的任务以零尝试终态封住延迟发布，再按原票据释放名额。未领取的返工仍要清理前一轮留下的工作区。等待审批时可以取消待决节点并保留脚本产物，后送达的审批失效。进行中的检查点操作需先完成或恢复。

Hub 只在名额结算后阻塞原任务，可继续追踪其派发记录与原运行。`tasks.md` 保留原有勾选状态。普通原生执行拓扑与既有 CQL 目录继续适用。无工作区取消的反向迁移按 4.4 单独验收。

`b6829f16` 在单节点 ScyllaDB 2025.1.17 通过两项 HTTP 与独立进程复验。真实 Runner 及 Hub 保留原任务关系，替换 Worker 收取终止回执并确认工作区清理后完成结算。Chrome 检查项目成员、只读成员和取消中状态。存储层另用竞态检测验证取消早于发布、接力、返工、晚到结果、租约过期、缺少工作区身份及旧 Runner 的版本限制。7.6 的最终发行包继续按实际安装与部署验收。 [验收回执](scylladb-active-native-cancellation-verification-receipt.json)。

`fb7dbffa` 保留既有会话字段并通过独立能力字段启用运行中取消。真实 ScyllaDB、Chrome 和执行进程重新通过排队及运行中取消。认证 v29 回切夹具新增运行中取消、清理与重启后按原派发键重放的检查，编译与切换命令范围测试通过。


两轮认证三库回归通过。最终候选 `fb7dbffa` 的日志记录 `RECOMMISSION_CUTOVER_ACTIVE_CANCEL`，确认普通 API 在 Runner 实际开始后取消原运行，工作区清理后完成结算，重启 API 和 Worker 后原派发键与运行版本一致。归档 Runner、审批和两套 MySQL 停写继续通过，测试、夹具和清理退出码均为 0。 [基础回归](https://github.com/bingocatlion/agent-task/actions/runs/49585163326) · [新增取消复验](https://github.com/bingocatlion/agent-task/actions/runs/49587509334)。

### 4.2 ScyllaDB 资产目录与运行读取

v14 新增资产目录和文件分块两张表。角色、规则、Skills 和 MCP 的元数据写入由执行 keyspace 内的目录版本裁决。保存角色、保存原版本和共享同项目依赖在一个条件提交中完成。角色历史以当前项目与角色代次为边界。Skills 与 MCP 先写入不可变文件块，再与资产定义一并发布完整清单。归属变化后旧快照失效，旧文件块的自动回收留待验证安全保留规则后实现。

运行读取接口沿用真实 Runner 任务的事件分区。在当前游标范围内按序读取日志与观测事件，终态核对原任务回执版本和尝试。观测事件的运行、节点与租户取自原运行。Runner 负载以原队列名额和当前运行状态计算，保留待执行的占位和结束待清理的占位。目录单分区条件写和按类型读取时间线的服务端延迟仍待按 4.3 的负载验证。

本机真实 ScyllaDB 验证 v13 到 v14 两个并发升级进程和升级重放，保留 13 条版本账本与 60 条历史证据样本的原值和写入时间。资产和运行读取七项定向用例各通过三轮竞态检测。真实账号 Token 调用正式角色历史 HTTP 处理器也通过三轮，覆盖授权后角色移动返回 `409`、旧项目后续请求返回 `403`、新项目只能读取自己的历史。真实 Runner 与独立 Worker 的接力、清理和原名额释放通过回归。见 [ScyllaDB 资产目录与运行读取回执](scylladb-execution-asset-catalog-and-run-reads-receipt.json)。

完整仓储竞态回归通过 94 项，用时 6 分 43 秒。实时订阅补充读取原 Runner 的事件游标，运行图版本保持不变时也能推送增量。真库游标、两项订阅竞态测试和既有 SSE HTTP 测试各通过三轮。最终执行二进制重新验证迁移、独立 Worker 接力和角色历史授权。

v14 验收时，正式 `api` 和 `all` 启动受能力门禁控制。

### 4.2 ScyllaDB 原生固定 Runner 审批与 Hub 回写

v15 在原运行分区增加可空的审批证据列。无仓库的原生 Shell 支持末尾接一个审批节点。脚本完成时，原 Runner 尝试、事件游标、产物引用和待审批关卡一次提交。Worker 交还自身租约，Runner 的原名额继续占用。审批校验项目写权限及关卡状态、尝试和返工版本。并发请求通过运行版本条件裁决，获胜的审批保留真实审批人和原始评语。

独立 `api` 进程和 `worker` 进程使用同一个执行 keyspace。原生固定 Runner API 使用现有的账号、项目、Runner、执行资产与运行读取接口。Hub 继续用原派发键确认运行。运行通过审批后，Worker 核对真实的原工作区清理回执，再结算 Runner 名额。Hub 在结果结算后让同一任务进入待审核。Hub 审核后同步原 `tasks.md`。

本机用两个实际 API 进程、独立 Worker、真实原生 Runner、独立 Hub 和 ScyllaDB 完成端到端。第二个 API 读取并批准原运行，核对只读和跨项目权限、重复审批冲突、原产物与审批评语。原名额释放后，Hub 原任务进入待审核，人工审核只勾选原 `tasks.md` 的对应项。v14 到 v15 的并发升级与重放保留 14 条版本记录、62 条旧样本及旧运行的空审批列。见 [ScyllaDB 原生审批与 Hub 回写回执](scylladb-execution-native-approval-and-hub-return-receipt.json)。

真库仓储与 API 定向测试各通过三轮竞态检测。独立进程链路的三次复验分别保留了运行、派发和 Hub 任务标识。单个 API 实例的真实路由用例包含运行版本不变时的 Runner 日志、失效的审批尝试，以及 Runner 离线后的原派发重读。超出支持范围的工作流在写入前被拒，队列中没有遗留该请求的派发票据。

另在待审批期间重启独立 Worker。替换进程读到原运行和同一待审批版本。审批及清理后，原 Runner 脚本的尝试号和开始时间保持一致。Hub 仍审核同一任务并回写原清单。

全量 ScyllaDB 仓储竞态回归通过 97 项，用时 8 分 2 秒。既有单 Shell 原生 Runner 接力、清理与 FIFO 回归通过。SQLite 的既有运行订阅 HTTP 测试也通过。

该路径适用显式指定 Runner 和已发布原生工作流的项目。通用多节点、Agent 执行、Git 检出、执行通知、`all` 角色以及多节点恢复和 100 ms 服务端容量仍有独立验收。

### 4.2 ScyllaDB 原生 Runner 工作区检查点

v16 将归档元数据和服务端租约保存在原运行的条件写入记录中。项目成员在末尾审批打开后保存检查点。Runner 在工作区锁内核对原执行目录身份，再分块返回归档。ScyllaDB 校验每块的 SHA-256 和整包摘要，按归档 ID 与分桶保存数据，每个分区最多存放 8 MiB 归档数据。归档完整后才提交原运行的引用，每个运行只能发布一个归档。活跃保存期间审批返回冲突，过期保存可由新租约接手或由审批结束。原租约不能提交检查点或恢复结果。

通过审批并确认原 Runner 完成清理和名额释放后，项目成员可请求恢复。API 检查当前 Runner 会话、项目共享和 Runner 所有人的项目写权限。真实 Runner 核对归档大小与摘要，随恢复文件发布原归档的本地回执。相同归档在响应丢失后可以重复核对，新的归档无法覆盖该回执。Rust SDK 增加保存和状态查询，执行工作台的兼容请求通过同一 SDK 发送。`Prefer: respond-async` 返回恢复已受理，其他 API 可查询持久状态。只读成员可查询状态和浏览当前恢复文件，外部项目成员的访问被拒。

本机真实 ScyllaDB 的 v15 到 v16 双并发升级与重跑保留 15 条版本记录及 64 条历史样本，原审批和清理证据的值和写入时间一致。最终构建用两个 API 进程、独立 Worker 与原生 Runner 完成三轮竞态检测，每轮恢复 10 MiB 文件并核对物理 SHA-256。第二个 API 读取异步恢复结果，原审批及已释放名额保持一致。撤销 Runner 的项目共享后文件读取被拒，项目内仍可查到原回执。见 [ScyllaDB 原生 Runner 工作区检查点回执](scylladb-execution-native-workspace-checkpoint-receipt.json)。

四项真实 ScyllaDB 仓储测试各通过三轮，覆盖跨桶归档、断流重放、互斥租约和旧代次拒写。全量仓储竞态回归通过 101 项，用时 8 分 51 秒。Runner 与归档运行时测试核对目录替换、错误归档拒绝和恢复回执重放。Rust SDK、OpenAPI 与浏览器打开的 HTML 记录通过校验。

当前恢复范围为无仓库单 Shell、末尾审批及原 Runner。恢复沿用原运行和名额结算记录。跨 Runner 或跨主机恢复、通用空闲清理、已完成孤立归档回收与 4.3 目标拓扑容量继续验收。

#### 4.2 多 API 实例访问原 Runner

多 API 实例复用已配置的固定可信 API 对端和 Runner 控制连接。本机连接可用时直接发送。只有发送前确认本机没有该 Runner 的连接时，才将操作转发给固定对端一次。接收方从原运行和当前租约读取项目、Runner、工作区身份和归档摘要。请求方只带发起账户、运行 ID、操作、当前租约坐标与操作所需的分块参数。接收方逐次核对发起账户、项目权限、Runner 会话及当前共享状态，再将标准操作发送给本地 Runner。Runner 传输句柄绑定原运行和租约代次，旧代次无法使用新句柄。已发送的操作依靠现有归档回执和租约收敛。过期租约对应的临时传输由 Runner 清理。

验收使用独立 API A、API B、Worker 和真实 Runner，沿用 v16 执行目录。Runner 只连接 API A，项目成员从 API B 保存检查点、发起异步恢复并查看恢复后的文件，API A 可查询持久恢复状态。三轮跨 API 与三轮原入口均通过竞态检测，核对了 10 MiB 多桶归档、恢复前后的文件 SHA-256、原审批及名额释放回执。

真库测试覆盖错误服务凭证、未知字段、已撤销的 Runner 共享、只读与项目外账户写入及旧租约拒绝。Runner 拒绝不同租约代次混用传输句柄。定向测试分别模拟本地 Runner socket 和对端 HTTP 的提交响应丢失，验证原请求只发送一次。见 [ScyllaDB 检查点跨 API 验收回执](scylladb-execution-native-workspace-peer-receipt.json)。

### 4.2 ScyllaDB v25 受保护 Git HTTPS 检出

派发冻结仓库和基线分支。Runner 领取时复核项目权限与主机授权，解密凭据经领取响应交付。两项仓储竞态通过，真实 API、Worker 和原生 Runner 从本地私有 TLS Git 检出指定提交及工作分支。任务入队后更改仓库默认分支，原执行与同键重放均沿用冻结分支。公开凭据接口及持久任务无明文。排队后撤销主机授权，领取拒绝检出，Git 源未收到新请求。首次复验修正夹具广播地址及管理员初始化，执行服务和 Runner 沿用同一构建。 [真实 Runner 验收回执](scylladb-v25-protected-git-https-receipt.json)。

两阶段 Shell 链只在首阶段取源。Runner 使用冻结分支和原工作区身份接续，避免后续节点再次索要 Git 凭据。若 ScyllaDB 拒绝可选的仓库补丁清单，HTTP 400 触发 Runner 原有重试，保留成功终态、产物和工作区身份。集成提交 `c1858301` 的真实 ScyllaDB 和两份新构建二进制通过三项竞态测试。撤销私有 Git 授权后，审批和后续执行从代次 1 接到 2，Git 认证传输保持 2 次。原产物、派发重放和工作区清理均通过。 [原生链验收回执](scylladb-native-chain-verification-receipt.json)。

集成提交 `3d6b829b` 使用真实 ScyllaDB 2025.1.17 和新构建的 Execution、Runner，通过 8 项 HTTP 和 4 项存储竞态测试。原 Runner 在 Shell 后续跑固定的 Codex 角色，校验归属、会话、已启动租约与原工作区，审批后保持原 Run。Shell 和私有 Git 基线也通过。Codex 使用确定性的本地 CLI 测试进程。真实模型、Linux Runner 和通用 DAG 仍待验收。 [原生链验收回执](scylladb-native-chain-verification-receipt.json)。

候选 `1fad12bd` 按同一流程重新构建 Execution 与 Runner。确定性 Codex 测试 15.40 秒通过。真实 Codex 0.170.0 领单、启动、续租并提交事件，但 120 秒内未提交产物或完成回执，工作区清理也未确认。两轮使用真实 ScyllaDB，夹具已清理。运行日志保留 HTTP 状态，后续需要从结构化事件识别 CLI 进程或模型服务的失败原因。 [Agent 接续回执](scylladb-native-chain-verification-receipt.json)。

修订夹具 `3605e114` 在独立沙箱补齐固定系统工具，并验证实际 Codex 子进程找到了这些工具。复验沿用已核验的 Execution 与 Runner 二进制。真实 Codex 已开始模型回合，收到 42 条事件，随后记录传输重试、服务超时及认证相关诊断分类，仍未写入产物或完成回执。分类无法确定是否收到 HTTP 401。诊断测试已合入 `52fe7f5a`，集成快照的 4 项离线竞态通过。 [真实模型复验记录](scylladb-native-chain-verification-receipt.json)。

无凭据探测单独对比宿主和同等 Seatbelt 路径。两者均能访问本机模拟中继，直接连接 ChatGPT 公共入口均超时。探测未使用已配置代理、真实账号或模型 API，也不支持把上游公开元数据的响应归因于账号凭证。后续通过中继阶段日志区分本地拦截、上游 HTTP 状态与传输超时。 [直连探测回执](scylladb-native-chain-verification-receipt.json)。

集成提交 `74c6e873` 为原生 Codex 接续添加脱敏的刷新中继阶段事件。模拟签发方三轮竞态均验证了中继就绪、本地拒绝、签发方实际 HTTP 状态、传输超时及成功。客户端失败仍收到相同脱敏响应。真实账号的有效代理路径和实际模型终态仍待核对。 [中继诊断回执](scylladb-native-chain-verification-receipt.json)。

### 2.1 与 4.2 固定 ScyllaDB 工作流指标

固定 ScyllaDB 执行 API 接通原 `/api/workflow-metrics`。与普通 SQL 路径共用指标计算。普通用户只读取已授权项目的运行索引，再用权威运行记录验证索引和作用域。运行历史按小批读取并汇总，响应保留最近五项，超时返回 503。已移出目录的工作流仍可按原项目查统计。

`77d1dbc2` 在实际 ScyllaDB 2025.1.17 上跑通原派发、审批、两项目共享工作流及权限隔离。指标子用例确认审批后运行耗时、各项目 Token 与最近运行、显式越权拒绝及无项目授权时的零样本。单节点拓扑上的四个包共十二项通过，无跳过。4.3 写入容量继续按目标部署拓扑验收。 [固定 ScyllaDB 指标真库回执](scylladb-fixed-workflow-metrics-verification-receipt.json)。

### 4.2 ScyllaDB 正式执行接线顺序

1. 实现运行头、详情授权和按项目读取。项目及时间索引只负责发现候选，以同一条运行权威记录核对项目、运行 ID 和可见状态。覆盖候选先于提交、并发封存和删除后的读取。迁移保留旧命令、运行图和回执。
2. 派发建图前从项目和派发键确定运行 ID。运行先持久化，再凭已确认的 Runner 槽位领取执行租约。按 Runner 在同一分区记录队列顺序、槽位与释放回执。分区间推进依靠可恢复的持久回执。旧版本只有运行状态、缺少调度回执的记录继续可读。恢复执行需要明确的调度授权。
3. 按运行、节点和尝试保存固定任务 ID。Worker 重启时查询原尝试并接回结果。Worker 执行租约换代时，原 Worker 停止等待，已交付的 Runner 尝试继续由原任务回执核对。日志、事件、产物和执行状态的可见版本要能从已提交回执恢复。接力验收分别在真实 Runner 启动脚本后、提交终态回执后停止首个 Worker，再用新代次接回同一次尝试并核对产物。真实链路需覆盖部署的 API 和 Worker、脚本输出、文件产物、审批及工作区清理。
4. 补齐固定执行路由需要的角色、规则、Skills、MCP 与需求适配。角色历史和关联资产共享需要同一提交边界。先验证存储与授权，再接入实际 Runner 能兑现的执行能力。正式启动前逐项核对启用的路由和能力。
5. 将固定 Runner 的人工审批接入原运行分区。已完成的脚本任务、事件游标和产物继续挂在原运行，等待审批时保留原票。审批按项目授权和节点版本确认，最终清理回执落库后再释放名额。核对 Hub 通过原派发键读到同一运行与审批记录。
6. 补齐工作区的归属、租约、检查点与共享消费者校验。工作区状态与运行代次在同一分区内裁决。先写入完整归档，再由当前租约发布可恢复的引用。清理前核对任务、工作区身份和仍在使用该工作区的运行。正式 API 启用后对 Web 和 Tauri 联验，并执行跨节点故障和服务端容量验收。

已启动运行的清理和释放需要两份可恢复的回执。运行分区先核对 Runner 的原任务终态、尝试次数、回执版本和工作区身份，再持久化固定清理任务。Runner 要核对自己执行时使用的工作区身份与规范路径，防止配置目录改变后把另一个目录的清理当成成功。原尝试在租约过期后仍可能存活，需要先取得该进程已经退出的独立证据。

取得同一清理任务的成功回执后，运行分区先持久化释放授权，再由 Runner 队列按原占位和固定操作 ID 释放。后继 Worker 需要能在清理回执、队列释放及运行状态回写之间的任一中断点重放。验收时核对原产物仍可读取、原工作区已清理、兄弟工作区仍在，以及后续排队运行只获得一次空出的名额。

### 4.2 ScyllaDB 固定 Runner 顺序脚本工作流

候选 `c2f3e530` 支持无仓库、固定 Runner 的 2 至 16 个顺序 Shell 节点。后续节点核对原工作区身份，前一节点回执与下一节点意图随同一次运行条件写提交。Linux 和 macOS Runner 最低版本为 0.13.8。节点失败或取消时停止后续派发，末次清理回执确认后释放原占位。

ScyllaDB 2025.1.17 单节点和生产 Execution、Runner 构建通过 16 项回归，无跳过。真实 HTTP 用例在第二个节点运行时停止 Worker 并由继任进程接手，核对原运行、任务尝试、工作区、两个有序日志来源和两份产物，清理后再次派发仍返回原运行。该用例耗时 18.73 秒。通用工作流、多节点审批与返工、自动调度、反向迁移和目标拓扑继续验收。 [原生顺序执行回执](scylladb-native-chain-verification-receipt.json)。

候选 `51fdbd6a` 将末尾审批接到顺序 Shell 工作流。ScyllaDB 单节点及真实 Hub、Execution、Runner 验证批准、拒绝、取消三个分支，合计 40.56 秒。Worker 重启后仍能从原审批恢复，结果回到原 Hub 任务，批准路径写回 tasks.md，运行证据保留。通用工作流图和多阶段审批与返工继续按 4.2 验收。 [末尾审批回执](scylladb-native-chain-verification-receipt.json)。

候选分支 `c5a57394` 增加顺序 Shell 工作流的一次中间审批。批准依赖原审批证据和新 Worker 代次，保留原 Runner 工作区；拒绝或取消后由原清理流程处理，后继节点不执行。Execution、Runner、Hub 三个二进制构建和两项 Go race 单测通过。Docker Desktop 处于停止过程中，ScyllaDB 仓储及六项真实流程尚未执行。候选仍按 4.2 等待真库验收。 [候选验证记录](scylladb-native-chain-verification-receipt.json)。

本机 Docker 日志确认 Resource Saver 在空闲五分钟后停止虚拟机，随后状态停在 `stopping`。正常启动未拉起接口，独立重启命令在 35 秒内未返回。此前授权的验收服务器单次 SSH 连接超时。ScyllaDB 中间审批继续等待真库，MongoDB 与 PostgreSQL 可直接走本机原生夹具。 [运行环境诊断](scylladb-native-chain-verification-receipt.json)。

中间审批候选在 Linux ARM64 验收分支上重建，使用固定 ScyllaDB 2025.1.17 镜像和真实 Execution、Runner、Hub。首轮容器内 CQL 查询成功，宿主侧回环驱动无法建立会话，六项审批用例未运行，夹具清理退出码为 0。修订将广播 RPC 固定到宿主发布的回环地址，并在测试前检查 CQL 元数据和宿主 TCP 连通。

修订复验的仓储竞态测试通过，原生中间和末尾审批的批准、拒绝及取消共六项通过，无跳过。批准由新 Worker 代次恢复原 Runner 工作区，保留原派发和 Hub 任务。拒绝与取消不执行后继节点。测试和清理退出码均为 0。11 个源码和夹具文件逐项核对后合入 `b5ba791`。通用工作流、更多审批形态和目标容量继续验收。 [首轮作业](https://github.com/bingocatlion/agent-task/actions/runs/49747719728) · [通过的真库复验](https://github.com/bingocatlion/agent-task/actions/runs/49748935887)。

候选 `a2481644` 支持顺序 Shell 链的多道审批，保留每次决议、审批角色、Worker 代次、原工作区与历史尝试。新持久化格式用于两道及以上审批，旧零门禁和单门禁数据继续沿用原格式。Linux ARM64 单节点真库通过六项原审批用例，以及多道批准、第二道拒绝和第二道取消三项新增用例。测试和清理均退出 0，代码已合入 `b340ba5d`。通用工作流与返工仍按原范围验收。 [多阶段审批作业](https://github.com/bingocatlion/agent-task/actions/runs/49755150990)。

### 4.3 执行 API 的服务端容量测量

执行 API 的派发、审批、运行读取和派发键查询返回 `Server-Timing`。`execution_system` 从身份认证前计时到首次写出响应，包含权限校验、数据库访问、业务处理和响应编码。请求体读取单独记录为 `execution_request_body_read`。压缩、向客户端发送响应及客户端网络往返分别留在服务端处理指标之外。

`e2e/mantis/execution-capacity.mjs` 使用独立测试项目、已发布工作流、已授予项目访问的 Runner 和唯一批次标识。压测先确认派发键未使用，再按并发批次提交和重放请求，逐项核对原运行与派发回执。结果分别记录新派发、重放及读取的服务端与客户端分布。新派发与重放分别评估服务端写入 p95 是否低于 100 ms。缺失样本、业务回执异常或计时缺失时，该轮无法给出通过结论。目标部署的故障恢复、拓扑、吞吐和容量仍需独立验收。

本机单节点单副本 ScyllaDB 以并发 2 派发 20 个真实运行。运行查询、幂等重放及派发键查询均返回原运行。新派发和重放的服务端 p95 分别为 29.338 ms 和 4.991 ms，对应客户端往返 p95 分别为 30.187 ms 和 5.843 ms。每条样本均保留服务端、请求体读取与客户端计时。本轮数据记录本机测量链路和写入门槛结果。见 [执行 API 本机容量验收回执](execution-capacity-rf1-smoke-receipt.json)。

### 2.1 和 4.3 关系数据库执行连续性与本机容量

候选 `6e9014fd` 修正事务锁下的查询作用域。真实 PostgreSQL 首次共享 Runner 返回 500，成员查询继承了项目表名和查询条件。修正后，同一进程用独立的项目查询与成员查询保留原事务锁，正式路由返回 200。三库共用 HTTP 竞态测试通过，覆盖共享授权、派发幂等、旧租约、节点版本及并发审批。MySQL 从旧版打开方式升级至当前审计目录后保留原 API 数据和运行关联。

单机原生 Runner 容量回归各以并发 20 创建 100 个运行。SQLite 新派发和重放服务端 p95 为 36.722 ms 和 10.374 ms。PostgreSQL 16.15 服务端 p95 为 87.894 ms 和 40.498 ms，客户端往返 p95 分别为 90.742 ms 和 44.882 ms。两库四类请求各验证 100 项。SQLite 重启执行进程后读回全部原运行，PostgreSQL 停止数据库时拒绝读取，重启后也读回全部原运行。停库期间 PostgreSQL API 返回 401，故障错误分类和目标拓扑仍按 4.3 验收。 [三库连续性及容量回执](relational-execution-continuity-capacity-receipt.json)。

#### PostgreSQL 停库后的认证与派发回执

候选 `1526c1c0` 将 SQL 凭证存储故障通过共用认证入口返回 503。六项竞态回归通过。真实 PostgreSQL 16.15 停库时，原回执读取和新派发均返回 `credential_lookup_unavailable`。重启后核对全部 100 条原回执。故障期间的探针键仍不存在，恢复后首次派发与重放返回同一运行，伪造的令牌继续返回 401。

同一候选的完整容量轮次验证了四类各 100 项，新派发服务端 p95 为 102.031 ms，重放为 26.438 ms，客户端往返分别为 117.493 ms 和 28.549 ms。后续两轮各有一次新派发返回 HTTP 400，因业务样本不足无法判断容量。诊断轮捕获了新运行 ID 已存在的错误，继续修复并发 ID 分配并复测。门槛仍为服务端 p95 严格低于 100 ms。 [SQL 初始与停库复验回执](relational-execution-continuity-capacity-receipt.json)。

#### PostgreSQL 同时派发的运行编号与容量复测

候选 `72ce2180` 为新运行的毫秒时间前缀增添随机数字，并保留旧编号及派发重放。两个 API 的不同派发键各建立一个运行，同键重放始终返回原运行。五项竞态测试各执行五轮，包括同一时刻分配和 Runner 下线后的原回执重放。

同一个构建在 PostgreSQL 16.15、独立 TLS 运行账号和真实 Runner 上连续完成两轮。每轮以并发 20 派发 100 项，四类操作均验证 100 项。新派发服务端 p95 为 47.388 ms 和 77.609 ms，重放为 26.248 ms 和 24.995 ms。新派发客户端往返 p95 为 48.846 ms 和 79.031 ms。停库拒绝读写，恢复后核对各轮全部原回执和探针只创建一次。结果适用于单台物理主机，目标部署拓扑继续按 4.3 验收。 [完整复验回执](relational-execution-continuity-capacity-receipt.json)。

#### MySQL 同时启动、本地注册与停库回执

候选 `cacfb542` 让普通启动审计在原有锁上短暂等待，并保持本地注册授权与事务同一 MySQL 会话。加锁查询使用独立语句状态，避免其目标进入账号读写事务。两个真实执行进程可同时通过审计并启动。普通注册、Runner 共享与派发通过。SQLite 和 MySQL 账户契约两项竞态测试确认并发注册只产生一位初始管理员。

本机 MySQL 8.4.13 ARM64 和真实原生 Runner 以并发 20 派发 100 项，四类操作各核对 100 项。新派发和重放服务端 p95 分别为 171.472 ms、25.425 ms，客户端往返分别为 172.702 ms、27.195 ms。停库拒绝读写并返回 503，服务端恢复后从独立 API 读回全部 100 条原回执，探针只创建一次。新派发仍高于 100 ms，启动和故障恢复结果已通过本机专项。 [MySQL 验收回执](relational-execution-continuity-capacity-receipt.json)。

另用关闭原生 AIO 的隔离 MySQL 实例对新派发分段计时，诊断配置与上轮验收分别记录。并发 20 的 100 个新派发中，服务端 p95 为 196.162 ms，客户端往返为 197.654 ms，存储命令为 152.944 ms，准备为 19.686 ms，认证为 5.396 ms。停库恢复读回 100 个原运行。这轮把主要耗时缩小到服务端存储命令，数据库内部的锁、SQL 执行及提交各需继续测量。 [分段计时回执](relational-execution-continuity-capacity-receipt.json)。

候选 `38ea8e56` 将事务开始、准入锁、派发准备、项目封存锁、持久化和事务结束纳入执行 API 分段计时。MySQL 默认 AIO 下，以并发 20 派发 100 项。基线的新派发服务端 p95 为 367.621 ms，客户端往返为 374.183 ms，准入锁阶段为 260.168 ms，项目封存锁为 1.625 ms，持久化为 5.372 ms。三项存储竞态回归和 PostgreSQL TLS 下同键并发派发通过。停库后基线及候选都读回 100 个原运行。

减少派发重试和锁内查询的候选通过五项真 MySQL 仓储回归，并在独立的 TLS PostgreSQL 库通过同键并发验证。候选新派发服务端 p95 为 611.246 ms，运行前宿主机一分钟负载由基线的 8.55 升至 13.09，读取和重放也同时变慢。该轮无法判定改动的性能收益，候选保留在隔离分支。容量验收仍使用 100 ms 服务端门槛，准入锁是新派发的下一处优化目标。 [真实计时和仓储回执](relational-execution-continuity-capacity-receipt.json)。

#### MySQL 同项目同 Runner 的批量派发

候选 `58fad590` 在同项目、同 Runner 的有界批次内复用准入锁和项目封存锁。每批在一个事务中保存派发键、运行、节点和事件，沿用原 Runner 名额，保持先排队的任务顺序。重复或封存键在确认回滚后按单条规则处理，提交结果不明确时等客户端按原键对账。真 MySQL 的五项竞态测试覆盖普通 HTTP 批派发、顺序和名额、重复键、归档拒绝和提交响应丢失，无跳过。

单台物理主机、默认 AIO、真实 Runner 下，100 项并发 20 的三轮新派发服务端 p95 为 93.093 ms、84.313 ms、150.744 ms，重放均低于 100 ms。对照的新派发为 352.945 ms。三轮各有 95 项确实进入多项事务，准入锁阶段最高 p95 为 5.033 ms，对照为 219.735 ms。四轮停库恢复都读回 100 条原回执，探针首次创建与重放对应同一 Run。第三轮执行引擎和存储命令阶段 p95 分别为 116.827 ms 和 57.517 ms，继续细分调用路径与提交后的读取，并复验容量稳定性和目标拓扑。 [批量派发真库与容量回执](relational-execution-continuity-capacity-receipt.json)。

候选 `39d9c750` 跳过无人订阅时仅供广播的运行快照读取，保留派发的持久化结果和订阅注册期间的更新。引擎竞态两项与 PostgreSQL TLS 同键并发测试通过。另用真实 Runner 在本机 PostgreSQL 上完成 100 项并发 20 的分段诊断。新派发和重放服务端 p95 为 244.041 ms、160.540 ms，写入门禁未过，重启后读回 100 个原运行。派发引擎准备和提交后处理 p95 为 16.453 ms、7.800 ms；12 个逻辑 CPU 的宿主机一分钟负载为 21.02–23.98。这一轮属于同机诊断，MySQL 上的复测和目标拓扑容量继续验收。 [引擎与真库诊断回执](relational-execution-continuity-capacity-receipt.json)。

候选 `dff48923` 对单次项目写入授权检查，只读取一次当前平台角色。同一项目被请求和私有工作流同时引用时只查询一次成员关系，不同项目仍逐一校验。本机 Go race 验证不同项目的只读成员拒绝、管理员授权和幂等重放。PostgreSQL 本机单机真库两轮以并发 20 验证 100 次新派发，新派发服务端 p95 为 48.189 ms 和 97.806 ms，均通过门槛并各恢复 100 条原回执。同期主机负载和读取延迟有变化，仍需在同等条件下复核减少查询的性能收益。 [权限查询回归](relational-execution-continuity-capacity-receipt.json)。

候选 `607eb962` 在原生 macOS ARM64 MySQL 8.4.13 上进行了单机容量对照。两个 API 与实际 Runner 以并发 20 派发 100 项，四类操作各核对 100 项。新派发和重放的服务端 p95 为 26.741 ms 和 4.969 ms。停库期间读写返回 503，恢复后找回全部 100 个原运行及原回执，探针只创建一次。Linux 默认 AIO 的稳定性与目标部署容量继续验收。 [原生 MySQL 容量与恢复回执](relational-execution-continuity-capacity-receipt.json)。

Linux ARM64 默认 InnoDB AIO 验收候选 `17fcdaef` 在当前集成树附加独立夹具。三个连续轮次各以并发 20 派发 100 项，逐轮验证原生 Runner 结算及创建、重放、查询身份。停库验证拒绝读写，恢复后核对原 300 个派发键和 Run，并验证探针重放。以服务端创建和重放 p95 严格低于 100 ms 且回执齐全为通过条件。托管单机作业已启动，目标物理部署继续按 4.3 验收。 [Linux MySQL AIO 作业](https://github.com/bingocatlion/agent-task/actions/runs/49752793864)。

首轮作业确认 MySQL 8.4.13 的默认 AIO 已启用，并取得预热派发 HTTP 201。Python 夹具只读取首条 `Server-Timing`，遗漏独立响应头中的 `execution_system`，所以预热核对失败，未进入三轮采样。API、Runner 和数据库均已清理。修订 `6bd69c7c` 合并重复响应头，并继续要求唯一且有效的服务端计时和原身份。8 项 Python 与 7 项 Node 回归通过，Linux 作业重新执行原门槛。 [默认 AIO 首轮作业](https://github.com/bingocatlion/agent-task/actions/runs/49752793864) · [响应头修订复验](https://github.com/bingocatlion/agent-task/actions/runs/49754166050)。

修订复验完成三轮，每轮并发 20，100 项真实 Runner 工作均已结算。新派发服务端 p95 分别为 98.335、101.502、95.095 ms，第二轮超过 100 ms。重放服务端 p95 分别为 35.631、34.387、30.949 ms。停库试验拒绝读写，重启后恢复 300 条原回执，新探针和重放返回同一运行，清理通过。第二轮引擎准备、收尾与 SQL 批等待的分段 p95 分别为 25.500、19.167 和 20.506 ms。继续核对尾延迟样本并复验，目标物理拓扑仍待验收。 [完整容量与故障恢复作业](https://github.com/bingocatlion/agent-task/actions/runs/49754166050)。

候选 `6bead1806` 移除纯脚本派发重复读取的执行器资料，并分别记录 HTTP 准备、批等待和事务内部阶段。实测三轮引擎准备 p95 从 22.028 / 25.500 / 21.020 ms 降到 11.252 / 13.404 / 14.460 ms。相同负载的新派发服务端 p95 为 99.139 / 144.389 / 198.361 ms，只有第一轮达标。重放 p95 为 34.557 / 43.285 / 54.251 ms。第三轮批等待 p95 达 98.201 ms，批量持久化达 39.170 ms，普通读请求在后两轮也变慢。不同 CI 实例的对照可定位退化时段，代码与宿主的因果关系仍需同机对照。实际 Runner 三轮各完成 100 项，停库拒绝读写、重启找回全部 300 条原始回执，资源清理通过。当前容量门槛及目标拓扑保持开放。 [分段复验作业](https://github.com/bingocatlion/agent-task/actions/runs/49764010879) · [容量回执](relational-execution-continuity-capacity-receipt.json)。

逐请求核对显示第三轮序号 62 的单项事务提交耗时 78.413 ms，随后两批的最长等待分别为 101.360 和 114.291 ms。受控作业 `200d8ba1` 计划在同一 hosted Linux ARM64 Runner 上依次执行前版、候选、候选、前版。每组使用独立的同镜像 MySQL，沿用三轮各 100 项、并发 20、真实 Runner 结算和停库后的原回执检查。首轮作业在压测前中止，Go 的链接工作树构建未写入 VCS 元数据，二进制身份核验拒绝执行。 [同机容量对照首轮](https://github.com/bingocatlion/agent-task/actions/runs/49769133492)。

`ff0f05fe` 改用独立 Git clone 构建，同一 Linux ARM64 Runner 按 A、B、B、A 完成四组。每组三轮各有 100 项由真实 Runner 结算，停库读写返回 503，重启恢复各组全部 300 条原回执，四组清理通过。MySQL 8.4.13 保持默认 AIO 和提交持久性，无 Redis。 [同机对照作业](https://github.com/bingocatlion/agent-task/actions/runs/49771812312)。

原版六轮新派发服务端 p95 有一轮严格低于 100 ms。优化版六轮有四轮通过，超线两轮为 102.583 和 100.826 ms。十二轮重放均达标，p95 为 28.858 至 39.463 ms。原版第二组的尖峰达到 288.452 ms，同轮 SQL 批等待 p95 为 216.408 ms，持久化 p95 为 9.237 ms，请求体读取 p95 为 0.009 ms。优化版两次超线的批等待 p95 分别为 20.409 和 23.163 ms，持久化 p95 分别为 32.580 和 32.396 ms。当前样本可区分排队、持久化与网络往返，仍需相关请求的分段证据定位优化版尾延迟。容量门槛及目标物理拓扑继续开放。 [容量回执](relational-execution-continuity-capacity-receipt.json)。

逐请求对齐两个优化版样本的第三轮，均出现 1、16、3 的先后分批，随后三条各等待约 41 至 45 ms。新候选 `0393226b` 按原有快照字节、节点行数与事件行数上限选取已排队的连续请求，最多 32 条，沿用原事务和幂等回执。真实 MySQL 的 24 并发回归以两次回执插入完成，全部原键复现同一 Run。已启动独立同机四组对照，继续沿用原服务端指标、负载、持久性和故障恢复门槛。 [容量对照作业](https://github.com/bingocatlion/agent-task/actions/runs/49779526571)。

新同机四组均完成。旧策略六轮通过五轮，新策略六轮通过四轮，两个超线 p95 分别为 122.981 和 100.311 ms。四组均找回 300 条原回执，真实 Runner 全部完成，十二轮重放达标。新策略第三轮的批等待 p95 降至 17.560 和 15.249 ms，SQL 持久化阶段仍为 35.700 和 33.347 ms。首组超线的派发准备 p95 同轮为 39.652 ms。旧策略尾轮另观察到事务结束 p95 69.915 ms，单个慢批次同时抬高同组请求延迟。现有日志能分辨事务等待和持久化，不能把多个独立 p95 相加证明根因。容量目标保留严格低于 100 ms，无 Redis。 [完成的对照作业](https://github.com/bingocatlion/agent-task/actions/runs/49779526571) · [容量回执](relational-execution-continuity-capacity-receipt.json)。

候选 `25e3c989` 在准入事务外编码不变的运行头和节点。已存在的名额锁直接按行锁定，首次使用仍走原创建流程。批次事务内继续核对动态名额、项目状态和原派发回执。独立 MySQL 8.4.13 的七项竞态用例通过，无跳过，原生 AIO 与提交持久性开启。新同机对照分别观测准备、逐表写入与提交，沿用原定负载和门槛。 [逐阶段同机对照作业](https://github.com/bingocatlion/agent-task/actions/runs/49785996474)。

同一 Linux ARM64 主机的四组对照已结束。基线六轮通过五轮，最慢 105.776 ms。候选六轮通过四轮，两轮超线分别为 101.225 和 101.338 ms。四组各有 300 项由真实 Runner 结算并在停库后找回全部原回执。十二轮重放 p95 为 29.672 至 41.508 ms。两轮超线的行准备 p95 为 0.472 和 0.425 ms，提交 p95 为 1.331 和 2.109 ms，Run 头写入 p95 为 8.498 和 14.252 ms，应用准备与引擎收尾也占用服务端时间。继续关联逐请求时间和并发写入。100 ms 门槛及目标部署拓扑继续开放。 [同机对照作业](https://github.com/bingocatlion/agent-task/actions/runs/49785996474) · [容量回执](relational-execution-continuity-capacity-receipt.json)。

两轮超线样本中，派发后读回阶段 p95 为 21.372 和 22.038 ms，提交为 1.331 和 2.109 ms。候选 `d2566426` 把当前初始运行头、节点和有序事件放到同一 SQL 语句读取。若 Worker 已接管或已有产物，继续完整读回。独立 MySQL 的真实 HTTP 派发、旧数据迁移、旧读回对照和安全回退用例通过。新同机 A/B/B/A 作业已启动，继续执行原 100 ms 服务端门槛和故障恢复检查。 [同机作业](https://github.com/bingocatlion/agent-task/actions/runs/49796127449)。

同机复验全部完成。基线 `0393226b` 六轮新派发均严格低于 100 ms，最慢 94.255 ms。候选六轮过四轮，两轮超线为 100.753 和 101.176 ms。候选轻量读回命中 600 次，无回退，六对派发读回阶段 p95 均下降，但有一轮超线请求共享 33.794 ms 的持久化批次，另一轮最高两项还伴随约 20 至 26 ms 的排队。四组均恢复 300 条原回执，十二轮重放达标。保留基线批处理方案作为集成候选，严格容量门槛及目标部署拓扑继续验收。 [同机作业](https://github.com/bingocatlion/agent-task/actions/runs/49796127449) · [容量回执](relational-execution-continuity-capacity-receipt.json)。

将已测基线的有界 FIFO 批处理移入集成候选 `2c85f732`。同一项目和固定 Runner 的待处理队列按数量、快照字节、节点与事件行数取连续前缀。纯脚本或审批工作流省去 Agent 默认配置查询。普通 SQL 065 受限运行仍使用原逐项写入。独立 MySQL 8.4.13 的 5 项真库竞态通过，无跳过，包括 24 路派发、原回执重放和丢失提交响应后的安全回退。另通过 10 项本地竞态、4 项子用例及 7 项测量解析测试。11 个文件核对后合入 `99de49b8`。集成版本的完整容量门槛仍需单独复验。 [集成候选回执](relational-execution-continuity-capacity-receipt.json)。

集成提交 `99de49b8` 在同一托管 Linux ARM64 主机完成严格验收。三轮新派发的服务端 p95 为 82.343、97.695 和 86.367 ms，重放为 35.672、38.283 和 31.615 ms。停库读写均返回 503，重启恢复全部 300 条原回执，探针重放保持同一 Run，清理通过。两份实际二进制均带有精确干净版本，重启前后原生 AIO 与持久化设置均核验。目标部署拓扑继续验收。 [集成容量作业](https://github.com/bingocatlion/agent-task/actions/runs/49804500646)。

集成提交 `cb4642d5` 的七项定向 Go race 回归通过，无跳过。覆盖 ScyllaDB 链形状及检查点时间投影、MySQL 候选启写围栏和原返回绑定，以及 SQLite 选定存储的进化预算与 SOP 检测。 [集成冒烟回执](relational-execution-continuity-capacity-receipt.json)。

### 4.3 ScyllaDB 三副本故障恢复与容量诊断

在一台物理主机上部署三机架三副本、启用 CQL TLS 的 ScyllaDB 2025.1.17。两个 API、独立 Worker 和真实原生 Runner 使用 v16 执行库。三节点与两节点在线时，各以并发 20 派发 100 个运行并读回原 ID。仅剩一个节点时，数据库报告 `LOCAL_QUORUM` 需要两个副本、当前仅一个副本存活。API 进程继续运行，针对读写提交返回带 `credential_lookup_unavailable` 的 HTTP 503。此前会把认证存储不可用当作凭据无效；现在只有已确认无效的凭据返回认证挑战。恢复后两个批次的 200 个原运行与派发键可查询。未受理的探针键创建一次并重放到同一个运行，随后由原生 Runner 执行成功，派发回执显示已结算。

三节点在线和两节点在线时，新派发的服务端 p95 分别为 709.395 ms 和 319.469 ms，重放分别为 89.307 ms 和 38.268 ms。首轮新派发客户端往返 p95 为 712.674 ms，请求体读取 p95 为 0.019 ms。恢复三节点并复测并发 20 时，新派发服务端 p95 为 622.139 ms。Runner 排队阶段 p95 为 453.374 ms，目标校验阶段为 104.276 ms，100 次请求中 96 次以排队阶段耗时最长。最慢的一次新派发总耗时 655.707 ms，其中排队耗时 481.593 ms。并发 2 对照的排队阶段 p95 为 13.784 ms，新派发服务端 p95 为 52.684 ms。

同一 Runner 的队列头版本、FIFO 记录、票据和操作回执在一个条件批次中写入。并发入队争用同一版本，条件失败时重读并重试。基线见 [ScyllaDB RF3 故障恢复与容量验收回执](scylladb-execution-rf3-capacity-recovery-receipt.json)。

API 在执行运行持久化后，按 Runner 分开合并新入队请求。每个 API 进程在各 Runner 上最多等待 1 ms 凑批，单批最多三项，由 ScyllaDB 在同一 Runner 分区内分配连续 FIFO 序号。每批提交一次队列头更新和每项三条写入，最多十条语句，沿用原有一致性级别。提交被明确拒绝时，先核对操作回执，再重试仍需入队的请求。结果不明确时，逐项核对不可变回执，只确认精确匹配的项。匹配原派发键的 POST 重放若遇到已建运行但尚未绑定队列票据，会先补齐原票据，再返回原运行。客户端取消可独立结束等待，Worker 仍可从持久化提交指令恢复。

以同样的一台物理主机、三机架 TLS 三副本和并发 20 测量 100 个新派发。API B 和 Worker 使用批量入队版本，原生 Runner 继续连接 API A。100 个派发、重放、运行查询和派发键查询均返回预期运行，首个运行由真实 Runner 执行成功并结算。真库竞态测试覆盖跨进程条件竞争、重复与冲突、FIFO 及重放补齐原票据。

同分区合并将入队阶段 p95 从 453.374 ms 降至 17.390 ms。新派发服务端 p95 从 622.139 ms 降至 219.254 ms，客户端往返 p95 为 220.885 ms。重放服务端 p95 为 127.367 ms。新派发准备与目标校验阶段 p95 分别为 126.498 ms 和 91.995 ms，重放准备阶段为 110.387 ms。两类服务端写入均超过 100 ms，4.3 保持开放，继续测量权限、重放查询、项目、工作流和沙箱，并验收跨物理主机隔离及约定吞吐。见 [ScyllaDB 同分区入队优化回执](scylladb-execution-fixed-admission-batch-receipt.json)。

### 4.3 原生派发存储故障回归

`29e6f22f` 在原生派发读取项目快照超时时返回 503 和 `dispatch_association_unavailable`。ScyllaDB 单节点专项通过 14 项测试。注入读超时后未留下运行或派发键，恢复后原请求成功创建预期 Run。专项也复验归档项目只能重放原运行。 [验收回执](mantis-native-dispatch-storage-refusal-52496955933-receipt.json)

`e58093ff` 让按派发键查询与封存复用一次项目成员读取。ScyllaDB 专项通过 14 项，核对读取超时、原键恢复和只读用户封存拒绝。普通派发回归通过 26 个测试事件。已校验制品、夹具清理与主机设置恢复。 [查询与封存回执](mantis-dispatch-lookup-authority-52498528878-receipt.json)

### 4.3 ScyllaDB 派发授权分段复验

已有项目写权限的请求在该权限分支通过后可以继续派发，需要平台管理员权限的请求仍实时核对平台角色。目标校验在两次 `LOCAL_SERIAL` Runner 权威读取之间并行核对项目权限和账户状态。相同发起人与属主只读一次账户，仍核对两次 Runner 的版本及操作 ID。真实 ScyllaDB 竞态用例通过权限拒绝、冲突与恢复，HTTP 用例通过成员、只读身份和外部用户访问边界及原运行重放。

确认上一批 100 项已执行并结算后，同一拓扑、同一 Runner 按原负载以新派发键复跑。每类请求 100 项均核对成功，首个运行由真实 Runner 执行成功并结算。新派发和重放服务端 p95 分别为 350.656 ms 和 114.089 ms，客户端往返 p95 分别为 352.743 ms 和 122.005 ms。新派发的写权限、项目读取和目标校验 p95 分别为 89.137 ms、81.343 ms 和 101.618 ms。重放的准备阶段 p95 为 10.373 ms，鉴权阶段为 106.952 ms，原派发回查为 5.313 ms。两轮为独立负载，服务端容量仍未达标。后续优先减少并发读取同一账户及项目权威分区的争用，继续执行 100 ms 门槛。见 [ScyllaDB 派发授权分段回执](scylladb-execution-dispatch-authority-receipt.json)。

### 4.3 ScyllaDB 账户和项目权威读取合并

按账户 ID、项目成员和项目详情分别合并并发的同键读取。每个读取组最多接收八个请求，收集窗口为 1 ms，发往数据库之前关闭。新请求只能加入下一组。读取仍使用 `LOCAL_SERIAL`，每个请求单独构造用户和项目数据，账户令牌校验、权限决定和写入校验仍按原流程执行。四项读取合并竞态测试与六项真实 ScyllaDB 账户及项目测试通过，覆盖晚到请求、取消、过载回退和跨组撤权、归档。

同一拓扑和 Runner 复测 100 个运行、并发 20。四类请求均核对 100 项，首个运行由原生 Runner 执行成功并结算。重放服务端 p95 为 14.612 ms，低于 100 ms。新派发服务端 p95 为 176.845 ms，客户端往返 p95 为 178.593 ms。新派发的鉴权、写权限和项目读取 p95 分别为 12.274 ms、9.845 ms 和 17.489 ms。新派发中工作流读取 p95 为 46.459 ms，目标校验为 64.594 ms，入队为 78.610 ms。全量写入门槛仍未通过，继续优化新派发并验收目标部署。见 [ScyllaDB 账户和项目读取合并回执](scylladb-execution-authority-read-cohort-receipt.json)。

### 4.3 ScyllaDB 工作流与 Runner 末次校验

当前工作流按 ID 合并权威读取，每个调用方独立解码工作流。派发 API 将末次 Runner 权威读取独立成组，调用方仍分别读取首次快照、检查项目和账户权限，并用原版本与操作 ID 校验末次结果。Worker 继续直接读取。真实 ScyllaDB 竞态测试覆盖发布变化、数据隔离、撤销 Runner 共享和恢复后的独立提交。

上一批 100 项执行结算后，继续使用相同三副本拓扑、同一 Runner 和 100 项并发 20 的负载。四类请求均核对 100 项，首个运行由原生 Runner 执行成功并结算。工作流读取 p95 从 46.459 ms 降至 3.316 ms。重放服务端 p95 为 13.575 ms，新派发为 190.440 ms，新派发客户端往返 p95 为 193.793 ms。新派发的沙箱读取、目标校验和入队 p95 分别为 46.060 ms、80.796 ms 和 86.117 ms。最慢的十次新派发均以目标校验耗时最长。独立整轮的新派发仍超过门槛，继续验收新派发与目标部署。见 [ScyllaDB 工作流与 Runner 校验回执](scylladb-execution-workflow-runner-fence-receipt.json)。

### 4.3 ScyllaDB 沙箱与 Runner 首次校验

原生派发的沙箱配置和首次 Runner 权威读取各自合并同键请求。两者仍使用 `LOCAL_SERIAL`，沙箱配置逐请求解码，Runner 共享项目列表逐请求复制。两次 Runner 读取继续校验同一版本与操作 ID，权限判定独立执行。真库竞态测试核对沙箱改为私有、删除与别名变更、Runner 读组内角色差异和撤权后的重新读取。

上一批 100 项结算后复测同一三副本拓扑、同一 Runner 和并发 20。新派发、重放及两类查询各核对 100 项，首个运行由真实 Runner 执行成功并结算。新派发服务端 p95 为 189.046 ms，客户端往返为 194.232 ms，重放服务端 p95 为 16.288 ms。沙箱读取 p95 从 46.060 ms 降至 4.979 ms。目标校验的首次读取、项目与账户校验、末次读取 p95 分别为 34.667 ms、54.885 ms 和 49.999 ms。最慢的十次新派发均以目标校验耗时最长。继续缩短新派发，沿用 100 ms 门槛。见 [ScyllaDB 沙箱与 Runner 首次校验回执](scylladb-execution-sandbox-runner-opening-receipt.json)。

### 4.3 ScyllaDB 单机三副本写入容量通过

派发目标校验在两次 Runner 权威读取之间，复用同键项目成员和账户状态的 `LOCAL_SERIAL` 读取组。请求各自校验项目写权限、Runner 共享和账户状态，并使用原版本及操作 ID 检查末次 Runner 结果。Worker 保持独立读取。真实 ScyllaDB 竞态测试覆盖同组不同身份、下一组读取前撤销项目成员或账户、以及主动触发的 Runner 版本不匹配。重试诊断只累加因版本或操作 ID 改变而被丢弃的校验耗时。

单台物理主机的 TLS 三副本、三个机架及同一 Runner 完成 100 项并发 20 的测量。新派发服务端 p95 为 76.433 ms，客户端往返 p95 为 80.400 ms。重放服务端 p95 为 15.425 ms，客户端往返 p95 为 20.931 ms。两类写入均低于 100 ms，四类请求各核对 100 项，首个运行由真实 Runner 执行成功并结算。目标校验 p95 为 15.090 ms，首次读取、项目与账户校验、末次读取分别为 5.837 ms、5.623 ms、5.923 ms。100 项中均未记录丢弃的 Runner 校验。已记录本机拓扑的容量结果，继续复验同一候选和跨物理主机的目标部署。见 [ScyllaDB 项目与账户权威读取容量回执](scylladb-execution-middle-authority-capacity-receipt.json)。

保持同一二进制、服务进程、Runner、项目、工作流和三副本拓扑。确认前一批 100 项均已执行结算后，以新派发键重复并发 20 的负载。新派发和重放服务端 p95 分别为 89.360 ms 和 17.015 ms，连续两轮均低于 100 ms。四类请求各核对 100 项，首个真实 Runner 运行结算且原派发键返回同一运行 ID。100 项均未记录丢弃的 Runner 校验。目标物理拓扑和其余后端的容量与故障恢复仍按 4.3 验收。见 [相同构建容量复测回执](scylladb-execution-middle-authority-capacity-repeat-receipt.json)。

### 4.3 MongoDB 三副本写入容量基线

单台物理主机运行 MongoDB 7.0.34 的三个有投票权的数据节点，以多数派确认写入并校验 TLS 证书与主机名。迁移与运行账户分离。执行库目录审计为 v17，两个真实 API、独立 Worker 和宿主机原生 Runner 通过正式入口装配。并发 20 提交 100 个固定 Runner 运行，100 个派发键的预检均确认未使用。新派发、重放及两类查询分别核对全部 100 个原运行身份。真实 Runner 执行首个脚本，输出、终态和原回执均验证成功；结束后确认全部 100 个原派发均已结算。

新派发服务端 p95 为 414.652 ms，客户端往返 p95 为 416.986 ms，请求体读取 p95 为 0.003 ms。重放服务端 p95 为 13.435 ms，运行查询和派发键查询分别为 8.204 ms、6.998 ms。重放低于 100 ms，新派发超过门槛。下一轮记录服务端准备、运行创建和 MongoDB 事务的分段，继续验证主节点变更及失去多数派的行为。见 [MongoDB 三副本写入容量基线回执](mongodb-execution-rf3-capacity-baseline-receipt.json)。

### 4.3 MongoDB 固定派发事务重试诊断

固定执行入口新增认证、HTTP 准备、引擎和事务的诊断计时。MongoDB 事务每次进入新尝试时累加此前被放弃的尝试耗时，包含回滚和重试等待。计时沿用完整服务端指标判断容量。重试前的 Token 存储故障由已接入的错误接口传回认证层，真实存储测试覆盖无效、到期、撤销、更新受阻和取消。健康的真实 API 对伪造 Token 返回 HTTP 401。

相同三副本和 Runner 的并发 20 复测中，四类请求各核对 100 项。新派发服务端 p95 为 759.739 ms，重放为 27.462 ms。100 次新派发中有 90 次记录到事务重试。最慢的十次请求中，重试耗时均超过对应请求服务端耗时的一半。最慢请求共耗时 956.552 ms，其中事务重试为 906.756 ms。后续对同一个 Runner 的固定派发在进入事务前有界排队，授权、名额、幂等和多数派写入仍由原事务裁决。见 [MongoDB 派发事务重试诊断回执](mongodb-execution-rf3-dispatch-retry-receipt.json)。

### 4.3 整仓与专项 Go 覆盖复验

`017ce65f` 的 103 项前置作业全部通过。整仓原始覆盖归档经逐块复算为 84.6560%（145,847 / 172,282），距 84.8% 门槛还差 249 条语句。较上一轮缺口缩小 64 条。Linux amd64 Execution 和 Runner 制品通过独立校验。该提交的物理容量复验尚未执行。 [整仓回执](mantis-platform-go-coverage-52553867186-receipt.json) [Linux 制品回执](mantis-linux-amd64-build-52553866818-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52553867186)

发布证据现在要求故障与恢复样本绑定同一种数据库，并核对四个多数派拒绝请求的服务端耗时与客户端往返耗时。沿用 MongoDB 45 秒和 ScyllaDB 8 秒的故障探针期限。历史 `bb4ca27a` 的发布制品和两库四轮原始证据已通过离线复核。每库保留 400 项原运行及一个恢复探针。 [归档复核回执](mantis-rf3-quorum-deadline-archive-replay-receipt.json)

MySQL 8.4.13 的完整适配器复验通过。已核对 48 项既有仓储合同、19 项应用仓储、21 项应用 HTTP 和 4 项引擎测试。新纳入的 7 项工作区用例均在完整适配器中通过。独立核对了应用测试清单、合并覆盖摘要、两个夹具清理和主机配置恢复。 [MySQL 适配器回执](mantis-mysql-adapter-52543239750-receipt.json)

SQLite 与 MongoDB 8.0.32 的通知目录恢复用例分别通过 4 和 21 个测试事件，无跳过。目录读取失败返回可重试的 503，Bot 确认缺失时返回 404。恢复后，同一个 Hub 事件只生成一份投递回执。MongoDB 固定执行保留原已发送回执及代次。首轮专项因新增子用例未登记被门禁拒绝，后续补齐清单及固定执行夹具。 [通知恢复回执](mantis-notification-catalog-outage-52544027767-receipt.json)

`38ab7f82` 在渠道校验后、保存 Bot 配置前复核选定项目的成员和管理权限。MongoDB 真库验证成员降为只读后无法新建 Bot，维护者降为成员后无法轮换他人的凭据。两次拒绝均保留原配置、凭据和版本。旧实现的同一夹具分别返回了 200。SQLite 通知回归和 MongoDB HTTP 夹具均通过，夹具已清理。 [通知写入权限回执](mantis-notification-save-authority-52557447619-receipt.json)

ScyllaDB 的角色列表、规则删除、附件目录及个人 Git HTTPS 凭据删除通过三项真库兼容性用例，无跳过。已核对角色顺序、附件清单损坏时拒绝部分结果、凭据删除后其他账户授权有效。三批专项与 `4386c6ed` 逐块比对，在未改动的源码上共新增 44 条命中，其中 ScyllaDB 专项新增 43 条。正式整仓结果仍为 84.6183%。 [ScyllaDB 兼容性回执](mantis-scylla-catalog-contract-52545165589-receipt.json)

进化复评保持原样本清单。原样本缺失或权限变化时停止复评并保留原回放。候选写入与旧回放清理在同一事务中提交。SQLite、MySQL 8.4.13 真库回滚和 HTTP 专项均通过，无跳过。首轮 MySQL 夹具的触发器需要额外权限，复验改用仓储回调注入清理失败，并由独立数据库连接核对原回放。 [复评原子性回执](mantis-evolution-refinement-52549324900-receipt.json)

`4f6b7d52` 将手动 LOOP 优化的休眠状态变更放进提案或排队记录的提交事务。SQLite HTTP 验证缺凭据、缺样本和写入失败均保留原休眠策略，并核对接受排队后才解除退避。MySQL 8.4.13 使用独立数据库连接验证拒绝过期策略、写入回滚及原请求重试。旧实现复现了缺凭据时提前唤醒。专项对照 `017ce65f` 命中 3 条额外的未改动语句。 [优化入队回执](mantis-evolution-sop-admission-52566068277-receipt.json)

`29fef8f4` 在 ScyllaDB 领单后、发回任务前发现会话轮换时，按本次租约写入标识回收尚未交付的任务。真实 ScyllaDB 验证旧会话收到 401，新会话立即领取原任务的唯一尝试，旧标识无法回收新租约。3 项 HTTP 用例和 1 项仓储用例通过。旧实现复现了拒绝请求后租约仍被占用。 [Runner 租约回执](mantis-scylla-unissued-claim-52570430519-receipt.json)

完整 ScyllaDB HTTP 分片已用正式 Platform 脚本复验。15 项全部通过，无跳过。已核对源码提交、制品摘要和夹具清理，三个 Runner 会话接力用例均在同一分片通过。 [ScyllaDB HTTP 分片回执](mantis-scylla-http-claim-gate-52572547032-receipt.json)

`9dde0d24` 保留 CLI 在终态前异常退出的错误。Linux 原生沙箱和真实门禁 MCP 的五个场景各通过两轮。旧版在退出码 23 时仍通过并执行下游。修复后阻止下游，零退出且门禁已提交时仍可完成。 [CLI 进程终态回执](mantis-native-cli-partial-output-52577037960-receipt.json)

真实 MongoDB 引擎复验的八项测试全部通过，无跳过。Runner 失败后，原任务保留退出码 23，工作流终止且下游审批未启动。首轮有一项断言遗漏了执行范围前缀。修正后复验通过，夹具已清理。 [MongoDB Runner 失败回执](mantis-mongodb-runner-failure-52579496674-receipt.json)

`ab2a6f43` 在仓库恢复后校验实际检出的源、分支和已准备的本地快照。原生 Linux 沙箱中，五个 Git 场景各通过两轮。已核对下游产物保留原分支文件、新草稿和本地快照。旧版在两个缺本地快照的场景中仍启动了下游。 [Git 恢复回执](mantis-native-git-fallback-52581482453-receipt.json)

`942b05c5` 在服务启动恢复和 SSE 重连时，重放原来等待处理的用户消息。双 SQLite 专项的三个场景各通过两轮。已核对原问题、原开始时间和历史保留，并只写入选定的业务库。旧版两条恢复路径均重复发送开场消息。 [澄清恢复回执](mantis-clarification-recovery-52582179403-receipt.json)

`ca7a09a1` 在选定业务库内复核被接手的澄清状态和历史。服务启动与 SSE 重连均保留旧实例的已保存结论，过期快照无法覆盖更新的进行中轮次。三个场景各通过两轮。首轮因测试夹具未包含需求生命周期接口收到 501，已补齐后复验。 [验收回执](mantis-clarification-handoff-52585758837-receipt.json)

`576f6d81` 在 Runner 验证恢复的 Git 仓库并冻结基线后，才收集变更清单。完成回执同时保留声明的文件和新改动。旧版复现了成功回执遗漏变更清单。四个场景各通过两轮，已恢复主机沙箱设置。 [验收回执](mantis-runner-fallback-patch-52585466527-receipt.json)

`785be110` 将需求日历和项目排程纳入 Platform 的 MongoDB 原生分片。真实 MongoDB 和同提交 Linux 制品的八项用例通过。双 Worker 保留原派发，第二个 API 区分旧审批和当前审批，并核对工作区清理、名额释放、跳过触发和停用。 [排程验收回执](mantis-mongodb-native-schedules-52586622860-receipt.json)

`5864c83f` 将 ScyllaDB 原生 Agent 接力纳入 Platform。真实 ScyllaDB 和同提交 Linux Execution、Runner 专项通过。审批前 Agent 未启动，审批后继承原工作区和冻结角色，写入预期产物，清理工作区后释放原名额。Codex 由确定性 CLI 协议夹具模拟。与上次整仓归档对比，该专项新增 4 条未改动语句命中。 [Agent 接力验收回执](mantis-scylla-agent-chain-52588035512-receipt.json)

`a5e507be` 在 SQL 仓储交付最后一块快照之前核验整份归档。SQLite、MySQL 8.4.13、启用 TLS 的 PostgreSQL 和 HTTP Worker 共五项通过。旧版两项复现定长读取丢失校验错误。修复后损坏归档无法恢复，原回收时间保留，修正归档后可恢复原始文件。 [检查点验收回执](mantis-relational-checkpoint-52638451086-receipt.json)

`b07556b8` 让 TAPD 同编号的需求和缺陷各自保留并可重复派发。分页到上限、响应异常或写入失败时保留本地历史，下一次完整同步可继续清理。旧版复现八个场景。修正首轮夹具后，真实 SQLite 和环回 MCP 共 272 个通过事件，两个外部账号用例按配置跳过。 [TAPD 验收回执](mantis-tapd-pool-integrity-52641340195-receipt.json)

`65b29366` 在模型返回后复核初始提案的选定权限与草稿版本。成员降级或 LOOP 移除后不会启动回放，旧请求的成功和失败也不会覆盖新草稿。双 SQLite 和原生 Linux 沙箱共 17 个通过事件，旧版复现四个场景。首轮发现的项目版本和沙箱夹具问题已修正。 [进化提案验收回执](mantis-evolution-provider-return-52642755163-receipt.json)

`7d1cb681` 的交付恢复在同一事务核对需求项目、当前任务和 Run 代次后写入。SQLite 有 97 个通过事件，旧版复现 11 个场景。MySQL 与 TLS PostgreSQL 各通过一个用例，核对旧结果拒绝、登记回滚和原任务重试，并已纳入 Platform 的必跑清单。 [SQLite 回执](mantis-delivery-recovery-52645677268-receipt.json) [MySQL 与 PostgreSQL 回执](mantis-delivery-dialects-52646080604-receipt.json)

`17de8932` 将实时 MR 回调和 SOP 交付写入同一事务。旧 SOP 结果不能撤销人工重开，需求写入失败会回滚 MR 登记。SQLite 有 101 个通过事件并复现三个旧版失败，同源码的 MySQL 与 TLS PostgreSQL 交付恢复复验也通过。 [实时交付验收回执](mantis-delivery-callback-52647110277-receipt.json)

`cc23187c` 的原生 Linux Runner 在任务排队期间收到取消后释放执行槽位。产物准备取消时保留当前输入和审批回执。新候选通过 29 个测试事件，占用与取消路径的竞态检测通过 12 个事件，另在前一版本复现全部 7 个问题。结果接收和模型使用测试夹具。 [Runner 验收回执](mantis-runner-workspace-cancel-52650765177-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52650765177/job/162935193947)

对 `cc23187c` 的非浏览器 Go 作业复算覆盖明细。56 个包通过，8,201 个测试事件通过，893 个事件跳过。该作业命中 98,909 / 172,446 条语句。与上一轮整仓归档相比，新增命中 78 条源码块未变化的语句。正式 84.8% 门禁仍由整套 Platform 作业判定。 [覆盖率诊断回执](mantis-platform-core-diagnostic-52651135191-receipt.json) [诊断 CI](https://github.com/bingocatlion/agent-task/actions/runs/52651135191/job/162936410859)

`f444cab6` 将 SOP 自动修正绑定到入队时的草稿版本。Agent 角色在入队后或模型返回前转为共享时，修正停止并保留原回放记录。专项通过 22 个测试事件，无跳过，覆盖正常自动修正流程，并在前一版本复现三个异常。验证使用选定的 SQLite 仓储和受控模型响应。 [自动修正验收回执](mantis-sop-refinement-52654386681-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52654386681/job/162947154706)

`2711505e` 在真实 ScyllaDB 上用同提交 Execution、Runner 和 Hub 完成 19 个测试事件。子 LOOP 首个脚本以 23 退出后，原 Run 保留失败输出，Runner 持证清理原工作区，随后用同一个名额接下一项任务。原 Hub 任务进入阻塞，tasks.md 保持原勾选状态。该专项使用单节点夹具。 [原生执行回执](mantis-scylla-family-first-failure-52657310357-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52657310357/job/162956769243)

`d3d87b0d` 在两个独立 ScyllaDB 仓储连接上通过 10 个测试事件。确认首次脚本失败会绑定原工作区。旧版缺少绑定时，可从唯一且已应用的 Runner 回执恢复原工作区，收到清理回执后释放原名额。前一版本复现了两个问题。 [仓储恢复回执](mantis-scylla-family-legacy-cleanup-52659569535-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52659569535/job/162964203401)

`08453c85` 在真实 macOS Seatbelt 通过 9 项测试，在 Linux Bubblewrap 通过 4 项，核对会话路径、仓库缓存、宿主写入和取消。与此前专项去重后，多覆盖 3 条源码未变的语句。该结果用于判断后续补测范围。 [原生沙箱诊断回执](mantis-native-runtime-sandbox-52661856311-receipt.json) [双平台 CI](https://github.com/bingocatlion/agent-task/actions/runs/52661856311)

`c7151d9f` 在查询企业信息后重新核对项目权限与配置版本。SQLite HTTP 专项通过 9 个测试事件，MongoDB 真库的目录事务通过。轮换凭据前后的三个异常场景在前一版本复现。验证使用受控渠道响应。 [通知企业信息回执](mantis-notification-tenant-metadata-52666155264-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52666155264/job/162986136774)

`467be3ac` 的 Linux amd64 Execution 和 Runner 发布制品通过独立校验。已核对 Git 源码树、归档摘要、实际 ELF 和无覆盖率插桩的 Go 构建信息。MongoDB、ScyllaDB 的六张 TLS 节点证书及四个 WireGuard SSH 别名已在本机核对。两套派发前置脚本在离线演练中接收同提交制品，并拒绝错误提交或源码树。本轮完整 Platform 已结束。2.1、4.3 及最终物理复验子项仍待验收。完整 Platform 通过后，才启动该提交的物理复验。 [Linux 制品及离线预检回执](mantis-linux-amd64-build-52667170693-receipt.json) [Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52667170693) [整仓 Platform](https://github.com/bingocatlion/agent-task/actions/runs/52667171172)

`467be3ac` 整仓 CI 的 103 项前置作业通过。MySQL 真库专项提交了 49 项用例的回执，整仓汇总仍要求 48 项，导致 Go 汇总和最终放行作业退出。本轮没有生成合并覆盖率制品。修复后，运行端与汇总端共用同一份用例清单。已验证此次真实回执可通过新断言，错误来源、遗漏、替换及重复用例仍被拒绝。 [汇总失败回执](mantis-platform-52667171172-admission-receipt.json) [失败作业](https://github.com/bingocatlion/agent-task/actions/runs/52667171172/job/163005453092) [同批产物重放](https://github.com/bingocatlion/agent-task/actions/runs/52673770586)

重放 `467be3ac` 同一轮整仓 CI 的全部覆盖率输入。独立复算为 **84.7156%**（146,115 / 172,477），距 84.8% 还差 146 条语句。正式 Platform 仍待新候选通过。 [覆盖率重放回执](mantis-platform-52673770586-coverage-replay-receipt.json) [重放作业](https://github.com/bingocatlion/agent-task/actions/runs/52673770586/job/163011027129)

`c910a281` 的工作台知识库与通知配置专项通过 12 个测试事件，无跳过。用本地 MCP 夹具核对账号归属、只读工具发布和取消发现，用 SQLite 核对非法渠道、身份变更和维护状态下保留原配置。与 `467be3ac` 的重放合并明细逐块比较，新增命中 28 条源码未变化的语句。按当前明细估算还差 118 条，需由下一轮完整 Platform 确认。 [专项回执](mantis-workbench-notification-52675245521-receipt.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/52675245521/job/163015890806)

`e571884c` 的 Linux 综合专项通过 25 个测试事件，无跳过。旧版对照复现了历史重放被拦截后仍保留租约的问题。修复后节点尚未启动，任务已失败并释放了本次租约。专项也覆盖了托管 CLI 更新、任务恢复、会话记录保护和选定存储权限。 [综合回执](mantis-integrated-guards-52681633278-receipt.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/52681633278/job/163036856165)

Git CLI 子进程凭证专项通过 4 项。把综合专项与已校验的整仓重放输入按源码覆盖块合并后，估算为 146,269 / 172,473（84.8069%），比 84.8% 门槛多 11 条语句。正式门禁以冻结提交的完整 Platform 结果为准。 [Git CLI 回执](mantis-git-cli-scope-52680647177-receipt.json) [Linux CI](https://github.com/bingocatlion/agent-task/actions/runs/52680647177/job/163033650377)

`32307f28` 的完整 MySQL 8.4.13 适配器复验通过。核对 48 项既有合同、21 项应用仓储、21 项应用 HTTP 和 4 项引擎测试。已独立重算 12 份覆盖配置并确认两套隔离夹具已清理与主机设置已恢复。 [MySQL 适配器回执](mantis-mysql-adapter-52568446851-receipt.json)

共享计划在工作区准备之后、脚本或命令执行之前复核选定执行库的授权。原生 Linux 沙箱与双 SQLite 专项通过，核对合法脚本执行、共享授权撤销后停止、目录故障后停止，旧实现已复现撤权后执行。两批专项与 `4386c6ed` 对照新增命中 4 条未改动语句。正式整仓上次结果为 84.6183%。 [共享计划执行回执](mantis-shared-schedule-script-52549635833-receipt.json)

MySQL 8.4.13 的工作区恢复专项通过 7 项顶层用例和 11 个测试事件，无跳过。已验证切换工作区保存检查点、保存失败后的切换、取消不等待后台保存和空闲工作区回收后的原文件恢复。已核对夹具清理和主机设置恢复。对照 `4386c6ed`，本专项在未改动源码上未确认新增覆盖语句。 `b697b32a` 将这些用例接入 MySQL 的 Platform 作业，完整适配器复验已通过。 [MySQL 专项回执](mantis-mysql-workspace-recovery-52541816698-receipt.json) [适配器复验](https://github.com/bingocatlion/agent-task/actions/runs/52543239750)

`3a27b075` 的 SQLite 回归覆盖 TAPD 全量同步清理。保留未配置项目和旧工作区的历史，分别依据各项目抓取结果清理过期项。两轮共 526 个通过事件，4 个外部服务事件按配置跳过。旧版复现了未查询项目的记录被删除。 [TAPD 全量同步回执](mantis-tapd-project-reconcile-52538538776-receipt.json)

`4386c6ed` 的 Linux amd64 Execution 和 Runner 已通过独立校验。已核对源码树、归档与实际 ELF 文件，确认使用未插桩的发布构建。新三机夹具的六张 TLS 节点证书已在本机验证。执行脚本拒绝缺失或过期的覆盖回执。103 项前置作业通过。整仓 Go 覆盖率独立复算为 84.6183%（145,733 / 172,224），距 84.8% 门槛还差 313 条语句。该候选的正式三机复验未启动。 [整仓覆盖回执](mantis-platform-go-coverage-52531008581-receipt.json) [Linux 制品回执](mantis-linux-amd64-build-52531110117-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52531008581) [Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52531110117)

`0514fcf1` 的真实 ScyllaDB 回归通过 14 项和 23 个测试事件。项目设置、已固定的 LOOP 或项目访问权限读取失败时返回相应的 503。恢复后原派发键可用，查看权限恢复。测试无跳过，夹具与主机设置已复查。 [ScyllaDB 派发回执](mantis-native-dispatch-dependency-52532877130-receipt.json)

`9b1f424a` 限定 TAPD 自动刷新和重复项清理的项目范围。SQLite 回归确认原项目仍可刷新，另一个项目的历史同源记录保留。旧实现复现了越界刷新。整包两轮共 524 个通过事件，另外两项外部服务用例在两轮中均按配置跳过。 [TAPD 项目隔离回执](mantis-tracker-project-scope-52533629244-receipt.json)

`993094c0` 修复原生 CLI 成功输出中引用会话错误时重复执行节点的问题。变更前复现同一次 Run 尝试启动节点两次。修复后成功输出只执行一次。CLI 返回结构化会话丢失时，仍在原 Run 与原尝试继续，并核对实际 Gate MCP 回执、产物与下游只执行一次。两轮取得 16 个通过事件。 [原生会话回执](mantis-native-cli-session-outcome-52527771661-receipt.json)

`c490c954` 的 Docker 扩展验收通过 29 项与 65 个测试事件，含 16 条 Docker 和原生沙箱的 CLI 凭据路径。已核对 cgroup v2、容器清理和主机配置恢复。对照上一整仓明细，未确认新增覆盖语句。 [扩展 Docker 回执](mantis-expanded-docker-workspace-52503246139-receipt.json)

MySQL 8.4.13 的钉钉和飞书故障复验通过 11 个场景。受控提供方与真实接收进程验证重复投递、数据库阻塞、断线、进程退出、接力和发送结果不确定。首轮夹具权限不足，复验仅为临时 MySQL 账号补齐 `FLUSH_TABLES`，夹具已清理。 [MySQL 机器人回执](mantis-bot-mysql-fault-52502508926-receipt.json)

`a9857934` 在真实 Docker 中用受控 CLI 夹具验证 Codex、Claude Code、Cursor 与 Antigravity 的对话和 LOOP 凭据，8 条路径全部通过，容器和主机设置已恢复。对照 `b5f77860` 未确认新增覆盖语句。Platform 将在同提交验证 Docker 和原生沙箱的 16 条路径。 [Runner 凭据回执](mantis-runner-docker-cli-52501141446-receipt.json)

`288af976` 的 103 项前置作业通过。整仓 Go 覆盖率独立复算为 84.5754%（145,594 / 172,147）。距 84.8% 门槛还差 387 条。对应 Linux 制品已核验，正式三机负载尚未启动。 [整仓覆盖回执](mantis-platform-go-coverage-52473157767-receipt.json) [覆盖率作业](https://github.com/bingocatlion/agent-task/actions/runs/52473157767/job/162349163699)

`5f251c93` 的 SQLite Hub 与真实 Runner 联调通过 8 项和 3 个子场景。验证派发、待审通知、回执丢失、失败、取消、迟到结果与重启恢复。与 `288af976` 的逐块明细比对，Runner 维护和 Docker 专项在未改动源码上去重新增 58 条。此次 Hub 联调覆盖的语句已存在于整仓基线。`b5f77860` 将 Hub 联调纳入整仓门槛。 [联调回执](mantis-hub-runner-lifecycle-52481443332-receipt.json) [整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/52483744189) [同提交 Linux 构建](https://github.com/bingocatlion/agent-task/actions/runs/52483858519)

`b5f77860` 的 Linux amd64 Execution 和 Runner 制品已通过独立校验。核对了源码树、实际二进制、归档摘要和非插桩构建信息。新三机夹具已验证六张节点证书，并核对上一轮两库使用同一制品的回执。本轮制品用于发布前复核。 [制品回执](mantis-linux-amd64-build-52483858519-receipt.json) [构建 CI](https://github.com/bingocatlion/agent-task/actions/runs/52483858519)

`b5f77860` 的 103 项前置作业通过。以原始覆盖归档逐块复算，整仓覆盖率为 84.5921%（145,632 / 172,158），距 84.8% 门槛还差 358 条语句。正式三机容量复验尚未启动。 [整仓回执](mantis-platform-go-coverage-52483744189-receipt.json) [覆盖率 CI](https://github.com/bingocatlion/agent-task/actions/runs/52483744189/job/162384081467)

`41112a07` 在真 ScyllaDB 的两个 API 实例上验证六类拒绝请求，包括草稿 LOOP、无权限 Runner 和首次执行前请求重跑。被拒绝时原需求与派发键保持可用。后续并发派发取得同一 Task 和 Run，真实 Runner 执行并通过审批。夹具已清理。 [回执](mantis-scylla-issue-preflight-52485679080-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52485679080)

`9ba70caf` 的真实 ScyllaDB 与 Runner 通过工作区异步中继恢复和返工后的同步恢复。HTTP 验证恢复前不能读取文件，恢复后保留原检查点时间及只读状态。两种场景均核对大文件摘要、原审批和执行槽释放。 [验收回执](mantis-scylla-workspace-restore-52486902359-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52486902359)

`5f251c93` 的扩展 Docker 工作区套件通过 27 项。已核对原生与 Docker 的只读 Git 助手凭据隔离、容器清理和主机设置恢复。原始覆盖归档符合 Platform 的当前准入规则。 [完整回执](mantis-expanded-docker-workspace-52478357376-receipt.json) [真实 Docker CI](https://github.com/bingocatlion/agent-task/actions/runs/52478357376)

真实 Docker 专项验证了只读 Git 助手、无 Git 镜像首次使用凭据、旧容器空闲后修复。三项通过并清理容器。相对 Runner 专项去重后新增 24 条命中。已加入 Docker 工作区门禁，等待整套复测。 [专项回执](mantis-docker-git-coverage-52476833589-receipt.json) [CI](https://github.com/bingocatlion/agent-task/actions/runs/52476833589)

`06f63721` 的 Runner 更新和 Git 助手专项四个用例均通过，含八个测试事件。对照 `cc9a7896` 的不变源码，专项新增 33 条语句命中。整仓覆盖率仍以同提交 Platform 汇总为准。 [专项回执](mantis-runner-git-coverage-52475570792-receipt.json) [CI](https://github.com/bingocatlion/agent-task/actions/runs/52475570792)

`cc9a7896` 的 103 项前置作业通过，覆盖率汇总已产出归档。独立复算为 84.5741%（145,591 / 172,146），距 84.8% 门槛还差 389 条。 [整仓覆盖回执](mantis-platform-go-coverage-52467208212-receipt.json) [覆盖率作业](https://github.com/bingocatlion/agent-task/actions/runs/52467208212/job/162329083907)

`e814ab8c` 的 103 项前置作业通过。用同次归档逐语句复算为 84.5297%（145,430 / 172,046），距 84.8% 门槛还差 466 条。[整仓覆盖回执](mantis-platform-go-coverage-52454784652-receipt.json)

`82ae4ca3` 的 103 项前置作业通过，空间登记专项完成 15 项，但汇总仍要求 12 项，退出于覆盖率计算之前。`cc9a7896` 按具体测试名校验 15 项空间登记，并核对四个旧 MySQL 兼容用例。以原归档验证新校验接受完整结果，并拒绝漏测、重复或跳过。[汇总诊断回执](mantis-platform-admission-52459649104-receipt.json) [整仓复验](https://github.com/bingocatlion/agent-task/actions/runs/52467208212)

`82ae4ca3` 的正式模式 Linux amd64 Execution 和 Runner 构建通过。已核对源码树、两层归档及两份二进制的摘要和构建信息，确认没有覆盖率插桩。三机复验继续等待整仓通过的最终提交及其对应制品。[Linux 构建回执](mantis-linux-amd64-build-52459710335-receipt.json) [制品 CI](https://github.com/bingocatlion/agent-task/actions/runs/52459710335)

`b7c3d215` 的 103 项上游作业均通过。独立复算整仓 Go 覆盖率为 84.4569%，命中 145,276 / 172,012 条，距固定门槛还差 591 条。`b71872ed` 的运行评分、问题归并和 ScyllaDB 启动配置专项通过。相同源码与上一整仓明细逐条对照，可确认新增 101 条命中。该轮核心 CI 的工作区测试夹具缺少账号记录。 [正式覆盖回执](mantis-platform-go-coverage-52443903414-receipt.json) [专项回执](mantis-sop-storage-focused-52450303050-receipt.json) [当前集成 CI](https://github.com/bingocatlion/agent-task/actions/runs/52451451962)

`b71872ed` 的核心 CI 在工作区凭据测试失败。旧夹具只有凭据行，缺少对应账号。`e814ab8c` 补齐账号，核心作业的普通 Go 测试与真实浏览器测试均通过。 [原失败作业](https://github.com/bingocatlion/agent-task/actions/runs/52451451962/job/162258302382) [核心作业](https://github.com/bingocatlion/agent-task/actions/runs/52454784652/job/162269229672) [整仓复验](https://github.com/bingocatlion/agent-task/actions/runs/52454784652)

`5cc1aa56` 在 Linux AMD64 和 ARM64 均通过固定 WASM 工具链和内嵌前端构建。已核对两个归档及二进制哈希。 [双架构回执](mantis-pinned-wasm-52452516779-receipt.json) [构建记录](https://github.com/bingocatlion/agent-task/actions/runs/52452516779)

### 4.3 MongoDB Linux 制品的物理 RF3 容量复验

使用 `bb4ca27a` 的未插桩 Linux amd64 Execution 和 Runner。MongoDB 8.0.32 在三台物理机启用 TLS 与多数派写入。四轮使用同一 Runner 和原 Run ID 结算 400 个正式样本，另外结算 24 个预热样本。两轮候选的服务端新建派发 p95 为 67.756 和 66.006 ms，重放 p95 为 13.400 和 16.921 ms。客户端往返另行统计。SSH 连接中断后恢复原夹具，保留原样本和同一 Writer。Server3 故障后由 Server2 当选。四类操作在少数派时返回结构化 503。恢复后同一 Writer 和真实 Runner 核对 400 个原 Run 并结算 1 个恢复探针。Runner 凭证已撤销，三机隔离夹具和防火墙条目均已复查清理。 [故障恢复回执](mantis-mongodb-bb4ca27a-rf3-recovery-receipt.json) [容量复验回执](mantis-mongodb-bb4ca27a-rf3-capacity-retry-receipt.json)

### 4.3 MongoDB 主节点切换与多数派恢复

在单机 TLS 三副本夹具中停止当前主节点，剩余两个投票节点选出新的可写主节点。API 回查此前两轮的 200 个运行及派发键。新主节点以多数派确认一项新派发，原请求重放返回相同运行 ID，修改指纹返回 HTTP 409，真实 Runner 执行并结算。

再停止新的主节点后，只剩一个健康从节点，数据库要求两个投票节点且当前没有可写主节点。查询旧运行、查询新探针、重放和首次提交四类请求均返回 `503 credential_lookup_unavailable`，没有认证挑战或成功回执。重启两个节点后，三个投票节点恢复健康。再次核对原 200 个运行与派发键，先确认新探针没有受理，再提交一次并以同一请求重放。探针由原 Runner 执行成功并结算。恢复证明覆盖本机副本集；物理隔离、目标部署及写入容量仍按 4.3 复验。见 [MongoDB 主节点切换与多数派恢复回执](mongodb-execution-rf3-quorum-recovery-receipt.json)。

### 4.3 MongoDB 固定 Runner 派发有界排队

显式指定 Runner 的请求按准入桶在本进程排队，取得顺序后才开启 MongoDB 事务。事务原有的项目权限、Runner 共享、派发键与指纹、名额裁决和多数派写入均继续适用。等待取消时释放对应位置，达到本地队列上限时沿原事务路径处理并记录。真库双连接测试核对队列等待期间由另一连接提交原派发键仍可精确重放，并覆盖 FIFO、取消竞态、上限回退和撤权。

同一 Runner 在三副本恢复健康且此前 202 项均结算后，以并发 20 再派发 100 项。四类请求各核对 100 项，全部新运行执行结算。本地队列无上限回退。有事务重试的请求从 90 项降至 10 项。新派发服务端 p95 从 759.739 ms 降至 115.717 ms，重放 p95 为 18.741 ms。事务阶段 p95 为 9.399 ms，进入事务前的等待 p95 为 87.553 ms。新派发仍超过 100 ms，下一步减少同一准入桶提交事务的次数。见 [MongoDB 固定派发有界排队回执](mongodb-execution-rf3-bounded-admission-receipt.json)。

### 4.3 MongoDB 固定派发合并查询复测

在同一事务快照合并按派发键和拟用运行 ID 的查询。原派发键优先，创建新运行仍先核对权限再处理已占用的运行 ID。私有 Runner 以一个查询确认固定队列或共享项目的自动队列存在。真实 MongoDB 竞态测试覆盖原键与拟用 ID 分属不同记录、拒绝未授权 Actor、运行 ID 冲突和固定与自动队列顺序。

相同 Runner 和单机 TLS 三副本再次执行 100 项并发 20 的测试，四类请求均核对 100 项，首个真实运行已结算。新派发服务端 p95 为 153.500 ms，重放为 18.802 ms。事务前等待 p95 为 118.972 ms，所有十个最慢请求的等待均超过对应服务端耗时的一半。该轮 12 个请求发生事务重试，未触发本地排队上限回退。后续以小批事务减少多数派提交次数，继续执行原 100 ms 门槛。见 [MongoDB 合并查询复测回执](mongodb-execution-rf3-combined-reads-capacity-receipt.json)。

### 4.3 MongoDB 固定派发小批事务

同一准入桶按 FIFO 合并最多三项兼容请求。每项仍在事务内校验项目、Runner、派发键与运行 ID，多数派提交成功后才返回对应回执。已确认的业务回滚允许有效请求独立重试，提交响应丢失继续重试原提交。单副本真库竞态测试通过 40 项，另单独启用丢失提交响应的用例通过。测试覆盖提交前等待、回滚、已接纳请求取消、跨连接重放和队列顺序。

在同一台物理主机的 MongoDB 7.0.34 TLS 三副本上复跑 100 项、并发 20。四类请求各核对 100 项，原生 Runner 执行首项并核对日志后，100 项均执行成功并结算。新派发与重放的服务端 p95 分别为 520.132 ms 和 171.158 ms，均超过 100 ms。92 项新派发记录了批事务耗时，等待与事务阶段 p95 分别为 279.042 ms 和 86.421 ms。运行和派发键查询的服务端 p95 同时从 10.942 ms 与 12.414 ms 升至 65.643 ms 与 129.317 ms。全部结算后的快照显示，12 个逻辑 CPU 的宿主机一分钟平均负载为 17.72，已使用交换空间约 811 MiB。六个容器的 CPU 节流计数和三个 MongoDB 节点的缓存等待超时均为零。快照采集晚于压测，该轮无法区分分组逻辑与当时资源条件各自的影响，需在可比环境下复测。目标部署容量仍保持开放。见 [MongoDB 小批事务复测回执](mongodb-execution-rf3-grouped-majority-capacity-receipt.json)。

### 4.3 MongoDB 单机三副本受控写入容量通过

按合并查询、小批事务、小批事务、合并查询的顺序轮换承压 API。使用同一物理主机、MongoDB 7.0.34 TLS 三投票节点、同一主节点与多数派写入。Runner 所连接的 API、独立 Worker、项目和工作流固定。每轮以 20 项预热，预热运行结算后再以并发 20 正式派发 100 项。四轮共 400 个不同的原运行 ID，四类操作逐轮各核对 100 项，全部正式和预热运行均实际成功并结算。

| 候选与轮次 | 新派发服务端 p95 | 重放服务端 p95 | 按运行 ID 查询 p95 | 按派发键查询 p95 |
| --- | ---: | ---: | ---: | ---: |
| 合并查询 1 | 131.190 ms | 14.040 ms | 9.266 ms | 8.878 ms |
| 小批事务 1 | 90.089 ms | 14.067 ms | 9.786 ms | 10.767 ms |
| 小批事务 2 | 87.378 ms | 13.856 ms | 8.624 ms | 6.919 ms |
| 合并查询 2 | 104.980 ms | 11.814 ms | 8.811 ms | 7.523 ms |

小批事务连续两轮满足新派发和重放服务端 p95 严格低于 100 ms 的门槛。四轮事务前等待 p95 依次为 100.049 ms、56.051 ms、53.358 ms、79.519 ms。每轮均留存测量期间资源采样以及数据库前后计数。单机三副本写入容量通过，跨物理主机部署及其余 4.3 验收保持开放。见 [MongoDB 受控写入容量回执](mongodb-execution-rf3-controlled-abba-receipt.json)。

### 4.4 MySQL 源派发身份审计

执行库管理命令新增 `dispatch-migration-audit`。以既有 `AGENTFLOW_MYSQL_DSN` 连接源库，指定 `-db-project` 后，在单个只读 `REPEATABLE READ` 快照中核对一个项目的独立顶层派发。JSON 版本 1 保留原键、运行 ID、指纹、封存与删除状态，以及能够从源运行确认的冻结工作流和负责人 ID。命令遇到活动执行、未清理租约、身份冲突、跨项目引用或不完整输出时返回错误。

MySQL 8.4.13 真库竞态测试用独立的脱敏合成项目复现原键、封存、删除、高位数值账户和旧运行按需求回查项目。测试同时覆盖其他项目隔离，确认输出没有运行输入、节点输出或账号登录名。该审计检查源派发身份。完整导出、目标导入、真实旧库停写与切回仍按 4.4 验收。见 [MySQL 源派发身份审计回执](mysql-dispatch-migration-source-audit-receipt.json)。

`migration-source-evidence` 使用同一个只读一致性快照，补充项目所有者、成员角色、项目绑定及历史工作流证据，同时保留原派发审计格式和状态。回执用十进制字符串保留大于 JavaScript 安全整数范围的账户 ID。版本、原修订 ID、来源字段和数据库渲染的 UTF-8 JSON SHA-256 可独立复核。归入项目的旧无归属工作流保留其历史修订和冻结运行的原归属；存在关联的已删除工作流仍保留可读取的修订。跨项目或不一致的引用会使审计失败。回执只包含核对所需的身份与摘要。

两个独立的 MySQL 8.4.13 空测试库分别验证源清单和原派发审计。确认在真实数据库上保留项目角色、旧版通用工作流、版本历史和原派发，回执没有测试工作流正文、运行输入、凭据或其他项目的数据。该清单用于源端对账。真实旧库停写、完整数据导出、目标导入及回退仍属 4.4。见 [MySQL 项目与工作流源清单回执](mysql-migration-project-workflow-source-evidence-receipt.json)。

### 4.4 MySQL 运行审批与产物源清单

沿用同一项目的只读一致性快照，保留历史批准、拒绝及手动通过的原事件和遥测 ID。源库存在结构化记录时，附上实际审批人 ID、节点尝试和返工次数。只有旧事件记录时，沿用原来源和身份。产物清单记录原 ID、节点、尝试、字节数和 SHA-256，并按顺序校验实际分块。回执省略审批正文、账户登录名和产物内容。

独立的 MySQL 8.4.13 真库竞态测试覆盖旧事件与结构化审批、空和 UTF-8 内联产物、包含任意二进制字节的多块产物，以及缺块、多块、摘要不符或孤立引用的拒绝；原派发身份审计一并通过。使用脱敏合成项目，实际旧库停写、数据导出、目标导入和恢复写入仍待专项验收。见 [MySQL 运行审批与产物源清单回执](mysql-migration-run-evidence-receipt.json)。

### 4.4 MySQL 已结算根运行源读取

在同一个只读一致性快照中按项目和原派发键选择独立已结算的顶层运行。核对原运行、指纹、冻结工作流和原始审批事件。按块校验并流式交付产物字节，数据只在内部回调期间可访问。发现同项目未结算工作、未清理工作区、子运行、日志及暂未覆盖的关联数据时拒绝读取。

官方 MySQL 8.4.13 真库竞态测试通过，覆盖原运行及关联证据精确读取、非本项目隔离、异常状态拒绝和回调结束后的访问限制。另验证 PostgreSQL 不能接受的文本或 JSON 值，原公开源证据命令也通过回归。目标暂存、源真实数据迁移及切换回退仍在 4.4 范围。见 [MySQL 已结算根运行源读取回执](mysql-migration-settled-root-source-receipt.json)。

### 4.4 MySQL 到 PostgreSQL 单运行离线暂存

一个明确选定的已结算根运行可以暂存到已初始化的 PostgreSQL 执行库。先核对目标账户、项目权限、需求归属和原工作流修订，再在可序列化事务中暂存原派发与运行、节点、审批、事件、遥测、日志和产物。源端只读快照确认完成后，目标事务才提交。存在身份冲突、游标异常或暂未覆盖的关联数据时拒绝暂存。

独立 MySQL 8.4.13 与 PostgreSQL 16.15 真库通过竞态测试。PostgreSQL 使用校验主机名的 TLS 和分离的迁移、运行账号。目标末块失败和源快照结束前的审计失败均使目标回滚。通过正常读取复验原派发键和指纹、结构化审批、历史事件、遥测 ID 与游标，以及分块产物的全文和跨块范围。见 [双数据库离线暂存回执](mysql-postgres-offline-stage-receipt.json)。

日志在同一 MySQL 快照内逐条校验，在同一个 PostgreSQL 事务中保留原内容、序号和独立高水位。真库复测保留了旧日志序号 3、17、24 和日志高水位 31，遥测高水位仍为 13。普通双向分页、过滤和末页查询均返回预期结果。源日志范围或序号异常会拒绝暂存。源端审计和目标末块失败均无残留日志行。实际旧库整项目迁移、切换和回退继续验收。见 [日志与游标暂存回执](mysql-postgres-log-cursor-stage-receipt.json)。

### 4.4 冻结项目的派发历史暂存

对一个已停写的项目，可在同一个 MySQL 只读一致性快照中读取带派发键的已结算根运行、封存回执和已删除运行的回执。PostgreSQL 在同一个可序列化事务内核对预置账户、项目角色和工作流修订，保留原派发键、运行 ID、指纹、时间、日志与游标。封存和已删除回执各自保持原语义。

官方 MySQL 8.4.13 与 PostgreSQL 16.15 真库通过竞态测试。两条原运行和两条历史回执保持原身份和时间。目标晚期写入失败、所有回执已经暂存后源端审计失败，两种情况下均完整回滚。目标中无关项目的历史仍可读取。此轮回执覆盖带派发键的项目历史。无派发键运行的扩展结果见下节。子运行、其他关联记录及真实旧库切换、启写后对账和回退继续验收。见 [项目派发历史暂存回执](mysql-postgres-frozen-keyed-project-stage-receipt.json)。

### 4.4 无派发键的原运行暂存

项目暂存支持已结算的独立旧运行。只有实际运行存在、项目由原运行或关联需求确定且原运行没有任何派发登记时，才按原 ID 写入。源运行的原负责人、时间、状态、工作流、审批、日志、遥测和产物一并保留。目标库的正常项目查询仍可读取原运行，派发登记表不为这些旧运行生成记录。

MySQL 8.4.13 与 PostgreSQL 16.15 真库竞态测试覆盖原运行直接归属和从需求恢复归属两种情况。其他项目的既有派发登记、项目归属冲突、缺少可核对归属及子运行均被拒绝。第二条无键运行的日志写入失败时，前一条运行与原四条派发记录全部回滚。原责任人为空的旧运行见下节。见 [无派发键运行暂存回执](mysql-postgres-unkeyed-project-stage-receipt.json)。

### 4.4 原责任人为空的项目运行暂存

冻结项目中已结算、无派发登记且归属可核对的旧运行，按原样保留责任人字段缺失、JSON `null` 或数值 `0`。目标正常读取仍由原项目或关联需求及项目成员权限决定。既有项目所有者和派发登记保持原值。无主的个人工作区、格式错误或负数的账户值，以及找不到源账户的正数 ID 均拒绝暂存。

MySQL 8.4.13 与校验主机名的 TLS PostgreSQL 16.15 已通过真库竞态联验。正常运行读取和日志查询均读回原 ID、状态及日志游标。最后一条无责任人旧运行的日志写入失败时，前面已暂存的运行、日志和四条派发回执均回滚。已结算子运行的后续结果见下节。见 [原责任人为空的运行暂存回执](mysql-postgres-ownerless-project-stage-receipt.json)。

### 4.4 已结算的父子 LOOP 运行暂存

冻结项目可暂存父、子、孙运行，以及原父节点后来改指向其他尝试的旧子运行。源端按原始父节点、运行和工作区身份核对完整关系。目标按父子依赖写入，保留原 ID、追踪标识、项目归属、审批、日志及产物。原派发键仅对应原根运行。工作区需有足以核对的释放记录，旧布局的独立工作目录需各自核对原清理回执。

MySQL 8.4.13 与 TLS PostgreSQL 16.15 双库竞态通过。正常读取可反查旧子运行，原派发仍能重放，旧子运行仍受根运行派发封存约束。跨项目引用、循环、活跃任务租约或错误的工作区清理回执均阻止暂存。后置兄弟运行写入失败时整批回滚。归档角色组、悬空父子关系、保留的检查点及其他关联记录继续验收。正式切换仍需执行源端停写、目标启写对账和回退。见 [父子 LOOP 运行暂存回执](mysql-postgres-nested-run-families-stage-receipt.json)。

### 4.4 MySQL 到 PostgreSQL 的只读迁移预检

运维命令 `migration-plan` 接受精确项目 ID。MySQL 和 PostgreSQL 分别使用只读事务，复用冻结项目暂存的运行族、权限锚点、工作流及目标冲突检查。回执只提供范围、原始记录计数和确定性的 SHA-256。相同记录数下，改变日志正文会改变摘要。实际写入冻结与目标启写由独立步骤执行。

MySQL 8.4.13 与 TLS PostgreSQL 16.15 真库竞态测试核对只读账户拒绝写入、不使用迁移账号、交叉项目引用及目标冲突拒绝、原封存和删除回执计数。重复执行输出一致，拒绝时两个库均保留原状态。旧冻结项目暂存、父子运行暂存及公开审计参数检查均通过回归。见 [跨库只读迁移预检回执](mysql-postgres-readonly-migration-plan-receipt.json)。

### 4.4 PostgreSQL v4 暂存批次与独立复核

运维命令 `migration-stage` 使用精确项目、批次和预检源摘要。暂存会话在 MySQL 维持全局读锁，并核对 PostgreSQL 目标库的连接隔离。业务记录和只追加的批次回执在同一 PostgreSQL 事务提交。独立命令 `migration-verify` 从目标重算当前发布目录下的暂存数据与原派发身份摘要。

隔离 MySQL 8.4.13 与 TLS PostgreSQL 16.15 的真库竞态验证了残留目标会话拒绝、源摘要变化拒绝、晚期回执写入失败整批回滚，以及提交后输出失败再按原批次重试。重试期间源连接不可用，仍从目标读回原回执。保持行数或字节长度时更改日志正文、派发指纹或产物分块中的一个字节均被拒绝。恢复原数据后，同一回执可由仅有读取权限的连接独立核验。

PostgreSQL 从 v3 显式升级至 v4 时保留原有迁移记录及运行账户。无责任人、嵌套运行和只读预检旧路径均通过回归。该核验适用于目标启写前。生产启写、源端重新接写和反向回退仍需演练。见 [暂存批次和独立核验回执](mysql-postgres-durable-migration-batch-receipt.json)。

## Hub 阶段映射

| 任务编号 | 阶段键 | 阶段 |
| --- | --- | --- |
| 1.1–1.3、2.1 | `mvp-0` | 部署基线 |
| 2.2、2.4 | `mvp-1` | 本地桌面 |
| 2.3 | `mvp-2` | 团队双入口 |
| 3.1–3.5 | `mvp-3` | 全量 SDK |
| 4.1–4.4 | `post-mvp-storage` | MongoDB 和 ScyllaDB 专项 |

按 `port-execution-storage-and-sdk` 导入现有 [tasks.md](tasks.md)，使用 `mvp-0` 作为默认阶段，再设置任务级覆盖。复用目标 Hub 项目内已有阶段的 ID 和显示名称。给 4.1–4.4 首次设置 `post-mvp-storage` 时，Hub 将登记该阶段。两个变更的任务编号各自稳定，已有勾选和业务回执按变更 ID 和编号保留。

### 4.4 PostgreSQL v5 受控启写与中止

v5 暂存记录原 MySQL 实例和库的身份摘要，以及目标项目、账户、权限、需求与工作流锚点摘要。启写日志绑定批次、数据库名及 OID、运行账户及 OID。准备和启写会验证 MySQL 的实时与持久停写状态，并复核源快照、目标复制数据和权限锚点。运维在收到授权回执后才授予目标运行账户连接权限。已启写批次保留可重放回执，即使原 MySQL 已不可达。

MySQL 8.4.13 和验证 TLS 的 PostgreSQL 16.15 在两套全新环境复验。隔离的真实 Worker 在已暂存、已准备、错误运行账户和错误目标数据库身份下拒绝启动。启写后授予连接权限，原运行账户的 Worker 成功登记心跳，MySQL 写入仍被拒。独立的中止演练确认目标持续封锁，原 MySQL 恢复项目写入。v4→v5 保留旧迁移账本和核验回执。已启写后的生产反向迁移和回退继续按 4.4 验收。见 [受控启写与中止回执](mysql-postgres-v5-execution-cutover-receipt.json)。

### 4.4 PostgreSQL 到 MySQL 的只读反向预检

命令 `migration-reverse-plan` 绑定已启写的原 PostgreSQL 数据库、运行账户和正向批次。独立只读连接在可重复读快照中核对当前运行族、项目锚点、派发回执和产物。退出该快照后在同一连接重新核对当前停写条件。输出保留版本化范围、稳定标识与内容摘要。见 [PostgreSQL 可重复读](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-REPEATABLE-READ)。

真实 MySQL 8.4.13 和验证 TLS 的 PostgreSQL 16.15 完成正向激活，再由原运行账号写入一个已结算的父子运行和完成的 Issue Task。撤销运行账号连接权后，独立只读登录生成反向清单，覆盖三条运行和两个产物。错误数据库身份、仍有连接权限的运行账号及未结算的租约均阻断。重复生成得到同一摘要，保持日志行数的修改改变摘要，等长的产物变更被内容校验拒绝。 MySQL 数据写回、目标复核及生产交接继续按 4.4 验收。见 [只读反向预检回执](postgres-mysql-readonly-reverse-plan-receipt.json)。

### 4.4 反向暂存设计

将 PostgreSQL 启写后的项目历史复制到隔离的 MySQL 候选实例。原 MySQL 继续停写，作为正向迁移批次的校验基线。暂存前核对原批次、当前 PostgreSQL 停写状态、反向清单摘要和候选实例身份。候选库须隔离普通运行账户与其他写入方。遇到未覆盖的项目关联记录、缺少原运行或无法证明归属的目标键冲突时，先阻断导入并核对数据。

PostgreSQL 清单按微秒记录时间，现有 MySQL 派发键表的 `created_at` 使用 `DATETIME(3)`。较窄的时间精度可能被自动舍入。候选库须预先准备可容纳原值的列，并在写入前校验精度、长度、唯一键、排序规则及 JSON 数值。产物按原序号复制并校验每块和整包摘要，保留 SQL 空值、JSON 空值和原派发键的封存或删除状态。[MySQL 小数秒存储规则](https://dev.mysql.com/doc/refman/8.4/en/fractional-seconds.html)。

业务行与暂存回执须在同一个 MySQL 事务提交。提交前用候选库回读结果重算摘要，并复核两端写入隔离。重试沿用原批次，独立核验用只读账号重算原摘要。验收需覆盖真实正向启写后的新数据、目标冲突、最后一块或回执提交失败时的整批回滚，以及提交成功后响应丢失的原批次重放。完成暂存和独立核验后，仍需另行演练候选库接管写入。

### 4.4 PostgreSQL 反向暂存输入 v1

暂存输入在同一 PostgreSQL 只读快照内复算审核过的反向清单摘要，再将类型化行提供给接收方。真库夹具核对 17 个关系的行数、原派发键的微秒时间、超过 JavaScript 安全整数范围的用户 ID、SQL 空值与 JSON 空值，以及两个原始产物分块。遇到摘要变化、越界时间、不支持的 JSON 小数、未纳入范围的业务记录、原运行缺失、游标或产物不一致时，在接收数据前拒绝。数据交付后再检查源端停写，期间重新授权连接会阻断后续提交。

真实 MySQL 8.4.13 与验证 TLS 的 PostgreSQL 16.15 完成正向启写、运行写入、旧预检和新增暂存输入复验。首测的夹具读取池留下了空闲会话，触发停写围栏。夹具改为及时关闭连接后，真库竞态、CLI 参数和 JSON 数值测试均通过。暂存输入当前限于已结算的项目执行历史，存在需求评论、终态 Runner 清理回执或其他未纳入范围的记录时拒绝交付。MySQL 候选库导入、独立目标复核和写入接管继续开放。[反向暂存输入验收回执](postgres-mysql-reverse-stage-input-receipt.json)。

### 4.4 MySQL 反向暂存行写入与回读

候选行写入按原列顺序使用普通 `INSERT`，在写入前检查 InnoDB、主键、列类型、时间精度、连接字符集和严格 SQL 模式。回读按字节次序排列标识并复用 PostgreSQL v1 摘要格式。原始分块参与内容校验，SQL 空值、JSON 空值和原数值分别保留。

隔离 MySQL 8.4.13 真库验收拒绝了 `DATETIME(3)`，换为 `DATETIME(6)` 后保留原微秒、整数、Unicode 标识和分块内容。目标排序规则把两个原标识判为同键时，插入失败并回滚。行数保持不变时，修改一个分块字节、空值类型或一个微秒都会改变回读摘要。该夹具验证候选行读写，正向激活批次到隔离 MySQL 的反向导入、持久暂存回执和启写继续开放。[MySQL 暂存行验收回执](mysql-reverse-stage-row-codec-receipt.json)。

### 4.4 MySQL 反向候选库围栏与暂存账本

候选暂存与只读复核分别校验实例、数据库和操作账户。候选行与回执使用同一事务。已提交批次可在两侧源连接不可用时按原批次重放，独立只读连接重算实际候选数据的摘要。新暂存要求原 MySQL 停写证据和原派发回执，源端未满足条件时拒绝导入。

隔离 MySQL 8.4.13 验证真实管理员连接、普通运行账户未锁定、错误实例及冲突批次会被拒。初测将 MySQL 的 GTID 压缩线程视为其他前台会话。对同一实例核验线程名、空用户、空主机及 `Daemon` 命令后，候选围栏只排除此精确签名。真库复验确认该线程仍存在时账本测试可完成，真实管理员连接仍会阻断。独立夹具验证候选事务回滚、原回执重放、只读复核及目标数据变化拒绝。[MySQL GTID 存储规则](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-concepts.html) · [候选账本验收回执](mysql-reverse-candidate-journal-receipt.json)。

### 4.4 PostgreSQL 到 MySQL 三库反向暂存

原 MySQL 8.4.13 完成正向迁移后保持持久停写。启用 TLS 主机校验的 PostgreSQL 16.15 由原运行账户写入父子运行和 Issue Task，随后再次撤销运行账户连接权。另一个 UUID 的 MySQL 8.4.13 候选实例使用发布安装器初始化，暂存前显式准备微秒列和候选账本。三库联验通过 Go 暂存及复核入口，候选运行账户保持锁定。

候选账本写入的末步故障让业务行和回执整批回滚。按批准的原摘要重试后，候选库回读匹配 3 条运行、4 条派发回执和 2 个产物。两个源连接均不可用时仍可重放同一批次。独立只读账户核对整份回执，拒绝同条数的目标日志改写，恢复原文后得到原结果。普通执行仓储读回项目归属、运行族、工作流、原日志游标和跨分块产物内容。原 MySQL 的持久停写及 PostgreSQL 连接围栏复验通过。首测因夹具复用了正向重放的无效连接字符串，传入原读连接后通过。[三库反向暂存回执](postgres-mysql-three-store-reverse-stage-receipt.json)。

### 4.4 反向暂存运维命令与构建入口

`migration-reverse-stage` 和 `migration-reverse-verify` 校验正向启写批次、前向和反向摘要、候选实例及操作账户。已有暂存回执时，暂存命令先核对当前候选内容，两个源连接的配置缺失或无效也可按原批次重放。独立复核只使用候选只读账号。两项命令均以 JSON 输出回执。Make 入口保留标准输出供回执解析，构建日志发送到标准错误。[运维命令与候选准备](../../../docs/mantis/team-deployment.md#独立-mysql-候选库暂存与复核)。

隔离的两套 MySQL 8.4.13 与验证 TLS 的 PostgreSQL 16.15 通过真实 CLI 联验。候选账本末步故障触发整批回滚，正常暂存后回读 3 条运行、4 条派发回执和 2 个产物。缺失或无效的源连接均返回逐字节一致的原回执，独立复核识别目标变更并在恢复后返回同一回执。构建产物通过真实 Make 校验，缺少项目范围时两个目标均拒绝且标准输出为空。[运维命令验收回执](postgres-mysql-reverse-operator-cli-receipt.json)。


### 4.4 候选 MySQL 写入交接与授权前中止

交接命令用已复核的暂存回执、原正向批次、候选身份及运行账号确定操作范围。在同一候选事务内重新核对当前数据与原摘要，确认原 MySQL 持久只读、PostgreSQL 运行账号已排空并失去连接和执行 schema 访问后，写入唯一授权或中止决定。候选运行账号在授权前保持锁定。执行 API 和 Worker 启动时核对实际数据库、当前账号及授权回执摘要。重复同一决定返回原回执，授权后的返回路径需要另行对账。

独立授权夹具中，目标数据变更、错误摘要和缺少授权的普通启动路径均被拒。受控启用候选运行账号后，真实 ARM64 Worker 提交心跳，候选运行账号完成项目写入，原 MySQL 与 PostgreSQL 仍维持写入隔离。另一个全新三库夹具在授权前中止，原 PostgreSQL 运行账号恢复并提交项目写入，两个 MySQL 写入端保持封锁。两轮相同决定重放、源端围栏检查和资源清理均通过。此证据覆盖已结算项目执行历史的隔离拓扑；正式部署和其他引擎的数据导入仍按 4.4 验收。[反向写入交接回执](postgres-mysql-reverse-runtime-handoff-receipt.json)。

### 4.4 MySQL 到 MongoDB 离线暂存

暂存绑定冻结的 MySQL 源身份、项目摘要、MongoDB 候选身份和批次。在认证隔离副本集核对项目成员、账户、Issue 归属与工作流锚点。原生运行、派发回执、产物、源数据证明和批次回执通过一次多数派事务提交。写入前确认 MySQL 的持久停写和原全局读锁，核对候选无活动 API 或 Worker，且只有登记的三个迁移账号。独立核验账号重算目标原生数据和源证明摘要。完全相同的重放可在无 MySQL 连接时返回原回执。

隔离 MySQL 8.4.13 和经认证的 MongoDB 7.0.34 单成员副本集复验一个项目的单个已结算根运行、三条派发记录和两个产物。首轮因全库用户查询使用库通配权限而返回 `Unauthorized`。改用集群级 `viewUser` 元数据权限，复验拒绝另一认证库的第四个账号。故意使末步回执失败时，已写入的候选记录与凭证整批回滚。并发不同批次仅一个提交。独立只读账号拒绝同长度产物字节变化。目标启写、运行后的回退和发布拓扑验收保持开放。[MongoDB 7.0.34 权限实现](https://github.com/mongodb/mongo/blob/r7.0.34/src/mongo/db/commands/user_management_commands_common.cpp#L312-L328) · [离线暂存回执](mysql-mongodb-offline-project-stage-receipt.json)。

### 4.4 MySQL 到 MongoDB 离线迁移命令

`migration-mongodb-plan` 读取专用 MySQL 源账号的范围摘要。`migration-mongodb-identity` 用 MongoDB 核验账号读取候选身份。暂存与核验分别使用独立账号，并要求精确的项目、批次及源、候选摘要。已有候选回执先在目标核对，源连接未配置或无效时仍可重放原结果。四个 Make 目标沿用相同参数。构建和错误输出进入标准错误，成功时标准输出包含一份 JSON。

隔离 MySQL 8.4.13 和 MongoDB 7.0.34 认证单成员副本集通过真实 ARM64 CLI 的四个入口，以及 Make 的暂存和核验。命令复验覆盖末步失败回滚、竞争批次、无效或缺失源连接的重放、同长度产物篡改拒绝。CLI 与两个实际 Make 入口读回逐字节相同的 JSON。另通过三组命令守卫和仓储精度、读写权限回归。本条覆盖离线暂存。隔离 Worker 写入交接见后续验收项。[迁移命令验收回执](mysql-mongodb-offline-operator-cli-receipt.json)。

### 4.4 ScyllaDB v22 历史运行标识

v22 增加历史 Run ID 映射和项目发布记录，并在原派发命令分区保留来源。原 Run ID、项目、派发键和来源摘要需要相互匹配。发布前，历史运行和产物在正常读取入口保持隐藏，原派发键也无法被普通派发占用。发布后，适配器沿用原 ID、审批图、已封存及已删除回执，拒绝对历史运行执行普通写入。

ScyllaDB 2025.1.17 单成员真库通过四项竞态测试。实际从 v21 升至 v22 保留迁移历史和旧原生运行；使用隔离 CQL 夹具验证历史运行详情、审批、产物原始字节、原派发回执和访问范围，拒绝错配别名及变动的派发证据。本条覆盖存储读取基础，真实 MySQL 源复制和独立核验见 v23 真库证据。[历史运行标识验收回执](scylladb-v22-mysql-historical-identity-receipt.json)。

### 4.4 MongoDB 隔离写入交接

新暂存前在执行库登记启动围栏。MySQL 保存唯一的项目、批次、源摘要和候选身份绑定。授权期间保持原 MySQL 持久停写和同一全局读锁，候选在同一事务内复核独立暂存回执、原生数据及账户、项目范围，并以多数确认提交唯一终态。运维在独立核验授权后单独创建运行账号。启动核对候选身份、授权摘要和账号，允许范围限于独立 Worker。授权后的回退需要重新对账。

MySQL 8.4.13 和 MongoDB 7.0.34 认证单成员副本集分别用全新夹具验证授权、中止和并发决策。实际 Worker 写入心跳，独立运行账号写入隔离项目，原 MySQL 继续拒绝写入。授权前中止后原 MySQL 恢复写入，候选继续封锁。并发授权和中止只提交一个决定。首次心跳测试因夹具漏传控制令牌失败，补齐配置后沿用同一产品二进制通过。此证据覆盖单项目、单已结算根运行的隔离 Worker 交接。通用 API、授权后回退及发布拓扑继续验收。[隔离写入交接验收回执](mysql-mongodb-guarded-worker-handoff-receipt.json)。

### 4.4 MySQL 到 ScyllaDB v23 离线暂存

v23 在候选库登记唯一批次，并按确定性地址写入暂存行。项目的最终记录提交前，运行、派发和产物保持隐藏。接任进程可按原批次读回已写行。写入期间核对原 MySQL 持久停写和全局读锁，并复核目标账户、目录和活跃实例。原始数据证明、原生记录、日志和产物核对一致后，才在项目分区提交发布及回执。普通执行入口继续拒绝离线候选。

MySQL 8.4.13 和 ScyllaDB 2025.1.17 认证 TLS 单成员副本集通过单项目已结算运行的真实导入。正常存储接口读回原 Run ID、派发回执、审批、日志游标、遥测和产物字节。两个并发批次只发布一次，无源连接重试读回原回执，独立核验账号无权改写证明，等长日志篡改被拒。三项仓储回归覆盖暂存续跑、历史标识及原生时间线。[离线暂存验收回执](mysql-scylladb-v23-offline-stage-receipt.json)。

### 4.4 MySQL 到 ScyllaDB v23 运维命令

同一份 macOS arm64 原生二进制通过真实 MySQL 8.4.13 和认证 TLS ScyllaDB 2025.1.17 联验。CLI 先执行实际暂存，随后独立复核和无源重放读回原始 JSON。四个 Make 入口使用同一预构建二进制，标准输出与各自的 CLI 回执逐字节一致。空项目范围被拒，离线候选的普通 API 和 Worker 仍拒绝启动。目标启写、启写后的回退和发布拓扑继续验收。 [运维命令验收回执](mysql-scylladb-v23-offline-operator-cli-receipt.json)。

### 4.4 MySQL 到 ScyllaDB v24 隔离写入交接

v24 在同一候选库写入唯一终态。决定前核对精确源批次与独立暂存回执，禁用并排空暂存登录，确认无待落库写入。MySQL 全局读锁在决定期间保留。候选专用 Worker 启动时核对角色和授权摘要，首次心跳再次确认源库的持久冻结。

MySQL 8.4.13 和 ScyllaDB 2025.1.17 认证 TLS RF1 分别使用全新夹具复验。授权用例通过 11.27 秒，中止用例 6.46 秒，竞争用例 6.48 秒。授权后真实 Worker 写入心跳、同项目新运行认领和 Runner 任务，退出后注销心跳。原 MySQL 在该场景保持冻结。授权前中止恢复原库写入，同一项目通过原库完成更新。两项竞争请求仅有一项成功，独立复核及精确重放读回原回执，普通 API 和 Worker 仍被候选围栏拒绝。首轮测试编译修正了未使用导入，正式执行二进制沿用原构建。通用 API、启写后的反向对账和跨物理机发布继续验收。 [MySQL 到 ScyllaDB v24 隔离写入交接回执](mysql-scylladb-v24-guarded-worker-handoff-receipt.json)。

### 4.4 MongoDB 反向迁移源围栏

真实 MySQL 8.4.13 与认证 MongoDB 7.0.34 单成员副本集中，已授权 Worker 先启动并由候选运行账号提交项目更新。下线 Worker、撤销运行账号后封存 MongoDB 当前数据，独立账号复核原 MySQL 停写、复制集身份与 BSON 指纹。原运行账号复建后，旧授权仍无法启动 Worker。用例验证启写后的数据漂移、活跃会话、未结束事务、项目范围和精确回执重放。MongoDB 7.0.34 的运行状态检查使用主节点本地读取，业务快照和多数派回执独立校验。双库用例在 8.59 秒内通过。MySQL 行转换、反向暂存、对账和接写继续验收。 [真实双库复核回执](mongodb-mysql-reverse-source-fence-receipt.json) · [MongoDB 7.0.34 运行状态查询实现](https://github.com/mongodb/mongo/blob/r7.0.34/src/mongo/db/pipeline/document_source_current_op.h#L62-L89)。

### 4.4 合并候选 ScyllaDB v25 写入交接回归

同一候选包含 ScyllaDB v25 受保护 Git 与 MongoDB 反向源围栏。5 项数据库 CLI 与配置竞态回归通过。真实 MySQL 8.4.13 与认证 TLS ScyllaDB 2025.1.17 RF1 再次通过授权写入和 Worker 领单。独立读取版本账本确认 v25 迁移已应用，摘要与当前 CQL 文件一致。首个夹具停在宿主机证书检查，改用 OpenSSL 3 后沿用同一组二进制，在全新夹具通过。源码清单在测试前后一致。 [合并候选验收回执](combined-execution-storage-handoff-regression-receipt.json)。

### 4.4 ScyllaDB v25 反向迁移源封存

真实 Worker 先在 ScyllaDB v25 写入。封存命令核对原 MySQL 持久停写、Worker 权限已撤销、登录已禁用且连接已排空，再以 LWT 记录精确快照。独立核验可识别原生任务篡改，封存回执可精确重放。仍带 TTL 的数据单元或主键行标记会阻断封存。重建旧角色后，原授权仍不能启动 Worker。MySQL 8.4.13 与认证 TLS ScyllaDB 2025.1.17 RF1 真库用例在 13.62 秒内通过。首轮夹具停在磁盘门槛，换用全新夹具后通过。类型化导出、事务导入与回切继续验收。 [真实双库封存回执](scylladb-mysql-reverse-source-fence-receipt.json)。

### 4.4 MongoDB 到 MySQL 反向预检与类型化导出

导出绑定冻结的 MySQL 基线、MongoDB 封存回执及快照摘要。新运行由 MongoDB 原生仓储写入。双库用例保留稀疏事件序号 0、2、6、SQL NULL 与 JSON null、审批状态、日志与遥测游标及二进制产物。预检两次返回逐字节相同的 JSON，核对两条运行、四条派发键和三个产物。未知原生变更、悬空派发及无法精确落入 MySQL 的时间值都被拒绝。MySQL 候选库的事务导入、目标对账与启写继续验收。 [双库类型化导出回执](mongodb-mysql-reverse-stage-input-receipt.json)。

### 4.4 MongoDB 到 MySQL 反向事务暂存

真实原 MySQL 8.4.13、认证 MongoDB 7.0.34 和独立候选 MySQL 8.4.13 通过三库联验。暂存提交前进行真实源复核，再注入末步拒绝，业务行与回执整批回滚。目标库实际拒绝回执写入时也完整回滚。成功后用目标 SQL 读回稀疏事件、SQL NULL 和 JSON null、游标与产物字节。首次暂存、无源重放、独立复核和还原篡改后的核验均返回逐字节相同的回执。原 MySQL 持续冻结，普通候选运行时拒绝启动。真库用例在 10.01 秒内通过。候选启写和实际回切继续验收。 [真实三库暂存回执](mongodb-mysql-reverse-candidate-verification-receipt.json)。

### 4.4 MongoDB 到 MySQL 隔离启写与中止

两套隔离三库夹具分别通过启写授权 14.44 秒和中止 10.90 秒。授权后真实 Worker 写入心跳并完成受限项目更新。中止保持原暂存数据及停写。每个终态的首次决策、无源重放和独立复核逐字节相同。旧 MongoDB 登录重建后仍被原生停写拦截。正式流量切换和启写后再次回退继续验收。 [真实三库验收回执](mongodb-mysql-reverse-runtime-handoff-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 类型化反向导出

在原 MySQL 8.4.13 与认证 TLS ScyllaDB v25 中，已结算场景通过 13.31 秒。两次 CLI 计划逐字节一致，API 按原摘要读回 2 条运行、4 个产物及原生 Runner 回执。审批产物 ID 与 Blob ID 分别保留 92 与 80 字符，稀疏游标、审批、二进制字节和原生纳秒事件均核对通过。未结算及错误索引分别在 6.22 秒和 7.69 秒通过拒绝复验，CLI 标准输出为空。候选暂存、对账和启写继续验收。 [真库导出验收回执](scylladb-mysql-reverse-typed-rows-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 候选事务暂存

真库使用原 MySQL 8.4.13、认证 TLS ScyllaDB v25 和独立 MySQL 8.4.13 候选实例。SQL 053 记录版本、摘要与应用时间，候选列核对 191 字符及 DATETIME(6)。业务行、102 条原生记录和 1 条回执同一事务提交。真实源末步拒绝和候选回执写入失败均让整批回滚。首次暂存、无源重放和独立无源核验回执逐字节一致。窄主键、原生归档篡改及普通运行登录启动均被拒绝。真库竞态用例通过 21.30 秒。继续对账原生执行记录及验收启写。 [真实三库暂存回执](scylladb-mysql-reverse-candidate-verification-receipt.json) · [运维手册](scylladb-mysql-reverse-candidate.md)。

### 4.4 ScyllaDB 原生执行记录对账预检

真库预检以已独立核验的候选暂存回执为输入，仅使用候选只读账号，在两端源连接均缺席时复核终态运行、租约代数、审批、稀疏事件游标、清理及名额释放。首次复验识别到运行 JSON 省略租约代数，改用原生列后以 21.50 秒通过。错误回执退出码为 1，标准输出为空。预检列出清理载荷读回、纳秒时间精度、Runner 历史写入、标识列宽和旧会话退役五项。核对后候选仍保留 2 条运行、102 条归档及 1 条暂存回执，三张 Runner 历史表均为空。 [真实三库只读预检回执](scylladb-mysql-reconciliation-preflight-verification-receipt.json)。

### 2.1 普通项目定时调度存储

普通项目调度使用选定存储完成路由、认领、执行记录及共享发布。认领与执行历史同一事务提交，完成状态、统计和通知发件箱一同写入。SQLite、MySQL 8.4.13、PostgreSQL 16.15 三库竞态合同通过。8 项 HTTP、42 项调度与 Cron、19 项仓储及 5 项引擎回归通过。另有 6 项旧 MySQL 子用例因单独连接变量未配置而跳过。 [三库及路由验收回执](project-schedule-storage-contract-verification-receipt.json)。

### 4.4 ScyllaDB 反向候选 Runner 历史目录 054

候选 MySQL 的独立 SQL 054 在真实三库中完成安装、审计和逐字节重放。Runner 任务及事件标识列扩至 191 字符，保留 DATETIME(6) 与精确 UTC 纳秒时间列。常规 SQL 读取通过旧日期列回退、精确时间读取与清理载荷两项竞态测试。三库用例在 23.36 秒通过，核对 DDL 中断续跑、错误回执、未锁账号和时钟列篡改拒绝。原暂存回执仍可复核，Runner 历史表仍为空。产品用例退出码为 0。Docker 首次清理短暂断连使外层脚本退出 1，随后补验容器、网络与 RAM 卷全部清理。 [054 真实三库验收回执](scylladb-mysql-runner-history-catalog-054-verification-receipt.json)。

另起独立 MySQL 8.4.13 测试库补跑此前跳过的 6 项调度回归。执行统计、搜索转义、使用量、历史保留及删除、派发上限与共享版本全部通过竞态测试，总用时 15.798 秒。本次无跳过。测试容器和 RAM 卷已清理。 [MySQL 调度补验回执](project-schedule-legacy-mysql-regression-receipt.json)。

### 4.4 ScyllaDB 反向候选 Runner 历史写入 055

真实原 MySQL 8.4.13、认证 TLS ScyllaDB 2025.1.17 和独立 MySQL 8.4.13 候选库通过竞态用例，耗时 30.70 秒。SQL 055 在离线候选库提交一条休眠 Runner、两条终态任务、两条稀疏事件和对账回执。普通 SQL 仓储读回清理见证和纳秒时间，旧会话已退役。暂存和独立无源复核回执逐字节一致，最后一次源检查失败及回执插入失败均触发整批回滚。测试资源已清理，候选启写和切换后的回退继续验收。 [055 三库验收回执](scylladb-mysql-runner-history-055-verification-receipt.json)。

### 4.1 MongoDB v21 项目定时派发

当前候选新增 MongoDB 原生项目定时触发。每次触发在本项目按有界窗口检索需求，最多派发一条符合条件的待处理需求。Worker 接手沿用原触发身份，提交前复核租约、需求与工作流版本及权限。Task、Run 和触发回执在同一事务提交。v20 需求日历沿用原入口。

列表、版本化保存和触发历史已接入共用 Rust SDK。MUI 调度页按执行实例能力显示原生项目调度，SQL 调度沿用现有入口。WASM 门户与 Tauri 原生绑定仍需各自核对已登录项目和权限。

真实 MongoDB 7.0.34 单成员副本集通过 7 项顶层竞态用例和 12 项子用例，总耗时 15.875 秒。核对 v17 活跃库拒绝升级且账本不变、v20 至 v21 停机升级、到期接力拒绝旧租约，以及配置、权限、需求和仓库变更拒绝提交。测试夹具修正了 v17 的待应用版本断言，并通过正常入口预置同项目仓库。签名 DMG 的生产二进制保持原样。

首轮签名二进制用例中，v20 需求日历通过。v21 项目触发到达审批后，第二个 API 提交返回 409。复验观察到门禁在 Run 仍运行时已可见，随后 Run 才进入等待状态并释放 Worker 租约。最终夹具等待两 API 和 MongoDB 的相同持久状态，再分别验证旧尝试和正确尝试。后续历史查询每次解码到新切片，避免旧响应中的可选 ID 污染跳过记录。 [真实副本集与首轮签名二进制回执](mongodb-v21-project-schedule-storage-verification-receipt.json)。

最终用同一 macOS 自签 DMG 的执行服务和 Runner 复验，v20 双 Worker 用例通过 6.66 秒，v21 项目派发用例通过 4.04 秒。只有一条派发回执。等待中的第 10 版 Run 在两 API 与 MongoDB 一致，旧审批尝试返回 409，当前尝试返回 200。原 Run 成功结算，工作区清理并释放名额。下一次触发记为跳过，三个业务 ID 均为空。停用后不保留下一次到期时间。隔离源码 18 项哈希一致，测试退出 0。共享源码在冻结后推进 ScyllaDB 返工接口，外层脚本据此返回 1。WASM 和 Tauri 联验继续开放。 [双 Worker 最终真库回执](mongodb-v21-project-schedule-dual-worker-verification-receipt.json)。

新的 Go Hub、Go Portal 和团队门户前端已从冻结源码完成 macOS arm64 候选构建。复核两份原生可执行文件与八份静态资源，包括 Rust SDK 的 WASM。首次构建在 `rust-lld` 装载本机 LLVM 动态库时中断。隔离构建通过私有启动脚本指向同一 Rust 工具链的库路径，源码保持原样。Chromium 项目定时行为与 Tauri 界面仍需分别复验。 [团队门户 WASM 构建回执](mongodb-v21-project-schedule-portal-build-verification-receipt.json)。

首轮浏览器验收使用真实 MongoDB、副本集上的两套 API、实际 Worker 和 Runner。原项目运行到达相同的持久待审第 10 版。Chromium 登录后，测试等待 `GET /api/capabilities` 超时。Rust SDK 的 `SchedulerBootstrap` 实际发出 `GET /api/bootstrap`，项目调度页面从该响应读取能力。首轮在界面写入前结束，保留同一候选的构建产物供复验。

修正监听路径后，Chromium 测试通过实际加载 WASM 摘要、三个调度能力标志及进入项目定时页面的断言，点击了「新建调度」。该轮停在测试定位弹窗中的名称字段，尚未提交定义。

修正 MUI 必填字段定位后，用相同的门户和 WASM 候选在新的 MongoDB 副本集通过 Chromium 真实操作，耗时 12.59 秒。写入账号创建停用定义，返回版本 1，独立执行 API 读回同一记录。只读成员看到原派发和跳过历史，经已加载的 WASM 写入返回 403。请求继续使用项目调度 API。受测执行服务和 Runner 来自同一已核验自签 DMG，Tauri 窗口仍需专项复验。 [MongoDB v21 Chromium 真库回执](mongodb-v21-portal-chromium-verification-receipt.json)。

Tauri 原生 IPC 合同的 1 项测试通过，核对带已认证会话的项目调度列表、保存载荷和原历史路径。独立构建的 macOS arm64 验收应用通过严格签名校验，复验可复用同一应用副本。首轮 IPC 构建缺暂存的 `dist`，补齐原签名包的前端输入后通过。团队 WKWebView 曾因 macOS 分配约 1 GiB 交换空间触发磁盘门槛，停在 Go 编译。已释放闲置构建产物并以较低并发续跑。 [Tauri 原生 IPC 阶段回执](tauri-native-ipc-r2-verification-receipt.json)。

复用了已验签的 arm64 验收应用。在新的 MongoDB 副本集上使用两套 API、两个 Worker 和正式 Runner，原运行到达相同的持久待审第 10 版。团队页实际进入同一个 Tauri 窗口，管理者阶段超时，未取得保存和独立读回回执。测试驱动每轮检查背景退出控件和标题，MUI 编辑器打开时会将这些背景元素标为 `aria-hidden`，使驱动无法处理弹窗。已修正测试驱动，只在进入编辑前核对这些前置条件。独立 DOM 用例复现旧阻塞并通过新驱动的弹窗操作。等待真实 WKWebView 复验。 [Tauri 团队窗口 R3 回执](tauri-wkwebview-r3-verification-receipt.json)。

R4 对修正测试驱动重新编译并验签。使用新的 MongoDB 副本集实际进入同一 Tauri 团队窗口，管理员会话、WASM 摘要和真实编辑器均已确认。真实弹窗打开后在定位已发布 LOOP 和共享 Runner 时超时，尚未保存。当前版 MUI 非原生 Select 通过 `aria-labelledby` 引用 `div` 标签，旧测试驱动只按 HTML `label` 搜索。下一轮按控件的无障碍标签关联定位。 [Tauri 团队窗口 R4 回执](tauri-wkwebview-r4-verification-receipt.json)。

R5 测试驱动按 `aria-labelledby` 限定当前调度弹窗的真实控件，独立验证修复并重新编译、验签。首次预编译因磁盘余量接近 5 GiB 门槛提前停下，尚未启动库或窗口。清理四个闲置且可重建的 Runner 工具副本，物理可用空间从 6,153,011,200 字节增至 7,294,234,624 字节。复验沿用同一份已验签 R5 副本。 [R5 资源回执](tauri-wkwebview-r5-resource-stop-receipt.json)。

R5 沿用同一已验签的验收应用，真实团队 WKWebView 在新 MongoDB 副本集通过，竞态用例耗时 14.55 秒。管理员保存一条停用定义，版本为 1，第二套 API 独立读回。只读成员看到原派发和跳过记录，写入经对应 WASM 返回 403。两套 API 核对同一运行的第 10 版待审状态和已释放租约。R5 为针对界面的验收构建，执行和 Runner 二进制沿用已核验签名包。 [Tauri R5 真库回执](mongodb-v21-tauri-wkwebview-schedule-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 受控启写候选 056

当前候选新增 056 决策账本、唯一候选绑定和独立源审计。决定前复核原 MySQL 持久停写、ScyllaDB 旧登录和连接排空，以及历史回执摘要。授权范围覆盖受限 Worker 仓储启动、心跳、原历史读回和项目名称更新。

首轮两套真实三库在候选绑定处停止。旧快照检查拒绝新增控制记录，修复后独立校验绑定，同时保留历史摘要和旧路径的范围限制。第二轮到达末步故障注入，隔离 MySQL 账号因缺少 `PERSIST_RO_VARIABLES_ADMIN` 无法执行 `SET PERSIST_ONLY`。只补充一次性源库测试权限，继续使用同一候选二进制。 [授权与中止首轮回执](scylladb-mysql-return-056-first-validation-receipt.json) · [MySQL 8.4 系统变量权限](https://dev.mysql.com/doc/refman/8.4/en/system-variable-privileges.html)。

修正后的两套真实三库授权 39.69 秒通过，中止 39.57 秒通过。撤销原库持久停写的注入触发候选事务回滚，恢复后才提交终态。首次决定、无源重放和独立复核逐字节一致。授权候选保留原历史和纳秒事件，并持久写入受限心跳与项目名称。中止候选即使解锁运行账号也拒绝写入。通用执行 API 和启写后的回退继续验收。 [056 受限启写与中止验收回执](scylladb-mysql-return-056-guarded-runtime-verification-receipt.json)。

两个新建隔离 TLS 三库完成 056 正式 `mantis-execution` 进程验收。授权模式通过 42.92 秒。实际 Worker 对外报告正确角色，独立 MySQL 连接验证对应 PID 的心跳续期和 SIGTERM 退出后的删除。中止模式通过 38.52 秒。即使测试解锁候选账号，实际进程仍在监听及提交心跳前拒绝。两档均核对普通 DSN、缺失摘要和错误服务角色。授权档另核对错误回执摘要，两档清理后的心跳条目均为零。通用执行 API 和启写后的回退仍在 4.4 开放。 [056 原生 Worker 真库回执](scylladb-return-056-worker-process-verification-receipt.json)。

下一候选增加 `migration-scylladb-return-post-write-audit`。Worker 停止、候选账号锁定、三个库的围栏复核后，在同一候选只读快照中核对授权项目名称的净变化、过期心跳摘要、原生资料及 055 历史。失效围栏、活心跳和授权范围外的业务变化均应导致审计失败。056 授权没有写前事务日志锚点，报告只证明审计时可见的已提交状态。

授权及中止两套隔离三库的 Go 竞态验收分别通过 53.58 秒与 41.51 秒。授权档由原生 Worker 续租、优雅退出，然后独立审计复核候选 `projects.name` 的净变化并逐字节核对同一结果。越界字段、活心跳、失效围栏以及中止回执都被拒绝。首轮核验账号缺复制应用器状态的精确读取授权，补齐后通过。外层证据收集器沿用旧拒绝条目数，未保留正向 JSON 文件，Go 子测试、拒绝日志及 SQL 读回记录保留。原列值的实际迁回与恢复写入继续按 4.4 验收。 [056 写后真库回执](scylladb-056-post-write-r2-verification-receipt.json)。

### 4.2 ScyllaDB 原生审批退回

候选已接入原生 `/reject` 路由。无仓库的单 Shell 工作流可从末尾人工关卡退回已发布版本指定的原上游节点。同一 Run、派发键和 Runner 名额保持原身份，新的脚本尝试使用独立任务标识。运行分区条件写记录拒绝人、拒绝理由、旧任务及产物。日志游标串接旧尝试，新尝试完成后进入下一次待审批。

Runner 至少为 0.13.6。准备、开始及报告阶段核对原工作区身份。检查点与返工在后续候选进一步完成联验。原生多尝试历史的反向暂存和对账按 4.4 独立验收。

Runner 工作区用例通过竞态测试。在原工作区写入返工意见时以文件替换旧符号链接，链接目标保持原值。原工作区缺失或被替换时，Runner 拒绝执行且未创建新目录。此用例覆盖本机文件系统，实际 ScyllaDB 双 Worker 和网页退回由独立用例验收。 [Runner 工作区验收回执](scylladb-native-rework-runner-workspace-verification-receipt.json)。

两套隔离 ScyllaDB 2025.1.17 分别运行既有审批和新退回用例。既有回归用独立 API、Worker、Runner 和 Hub 通过，耗时 11.49 秒，原任务和 `tasks.md` 均收到回写。新退回用例中，两次并发退回分别返回 200 和 409，同一 Run 完成第二次 Shell 执行。测试篡改旧 Runner Task 证据后，日志接口返回 400 并拒绝读取。夹具原预期 500，首轮因此停在再次审批之前。 [真库审批及退回首轮回执](scylladb-native-approval-and-rework-r3-verification-receipt.json)。

修正 HTTP 断言后，在新建隔离库中以测试挂载的 HTTP 路由和同一批生产 Worker、Runner 二进制复验通过，耗时 13.76 秒。第二个 Worker 接手同一 Run，Runner 在原工作区读取返工理由。两次尝试的日志身份、游标与产物均保留。旧审批和超过次数的退回返回 409，当前尝试批准后释放原名额。用原派发键重放返回同一已成功 Run。ScyllaDB 通用工作流、团队 Web/Tauri 的退回操作与目标拓扑继续按原合同验收。 [原生审批退回最终真库回执](scylladb-native-gate-rework-live-verification-receipt.json)。

#### ScyllaDB 检查点与审批退回

候选 882a575e 把已保存或已终止的检查点绑定到被退回的原尝试。原 Run、派发键、Runner 名额及物理工作区保持原身份。活跃捕获拒绝退回，过期租约无法上报。命令在同一条件写入中记录旧归档并清除其当前恢复权限。后续审批只能恢复新尝试发布的归档。

两包在 ScyllaDB 2025.1.17 隔离单节点的定向竞态复验通过 13 项顶层用例。双 API 与真实 Runner 通过保存、退回、再次执行、审批、清理和恢复，核对 10 MiB 原文件 SHA-256。首轮仓储夹具遗漏可恢复清理要求的见证，补齐同一租约的回执后通过，同时核对缺凭证拒绝释放。新版证据沿用现有列，旧执行二进制拒绝处理其中含检查点返工的运行。启用前先升级 API 与 Worker。MySQL 反向迁移仍拒绝不能完整转换的检查点历史。 [真库与生产 Runner 回执](scylladb-native-checkpoint-rework-verification-receipt.json)。

### 4.4 ScyllaDB 已结算返工历史的反向暂存

当前候选将同一 Run 的各次 Shell 任务纳入类型化导出、053 暂存和 055 对账。保留任务 ID、局部稀疏事件、纳秒时间、Run 全局日志游标及各次产物。旧拒绝以冻结账号、Run 审计和返工正文摘要共同核对。最终审批、清理和 Runner 名额依原凭据核对。单尝试旧历史、迁移 053–056 的 SQL 字节和既有回执格式继续沿用。

真库返工历史在三套隔离实例中通过 30.36 秒的竞态验收。普通 MySQL 读回两次 Shell 任务和一次清理任务，共三条任务、五条事件。暂存、独立核验和重放的 055 回执原字节一致。篡改旧任务版本后，独立夹具拒绝导出，耗时 8.55 秒。旧单尝试真库回归通过 28.67 秒。稀疏全局游标测试也通过。此次范围止于 055 离线对账。多尝试候选的 056 运行时与启写后回退仍按 4.4 验收。 [055 多尝试真库回执](scylladb-multi-rework-055-verification-receipt.json)。

#### ScyllaDB 检查点历史的 MySQL 离线归档

候选 7b903314 在固定 Linux ARM64 镜像中与认证 TLS ScyllaDB 2026.2.12、两套独立 MySQL 8.4.13 完成实测。SQL 053 暂存一份被退回尝试的检查点和一份当前检查点，保存原运行及尝试关系、分块和整包摘要。断开源连接后，以候选 MySQL 独立账号重放核验并检查原始字节。专项耗时 24.18 秒，测试、夹具和清理退出码均为 0。

MySQL 当前的工作区模型只保存单个现行检查点。对账报告单列两份归档并返回阻塞原因。尝试执行 SQL 055 物化被拒，未写入 Runner 历史运行表或签发启写。按尝试保存历史并选择当前恢复检查点的 SQL 运行时路径继续开发，启写和写后回退仍按 4.4 验收。 [认证三库回执](scylladb-checkpoint-return-verification-receipt.json)。

#### SQL 060 按尝试物化检查点历史

候选 4968d2e0 在已核验 053 归档的候选 MySQL 上追加 SQL 060。055 的离线事务同时保存 Runner 原流水、两份检查点历史、四个原始分块和一个当前指针。指针仅对应获批尝试，退回尝试仅作为历史保留。认证三库用例在 ScyllaDB 2026.2.12 和两套独立 MySQL 8.4.13 上通过，耗时 38.48 秒，测试、夹具和清理均退出 0。

额外写权限、最终源端复查失败及账本写入失败时，独立目标确认没有残留历史行。修改指针、归档分块、Runner 归属或迁移摘要会被源外复核拒绝，复原证据后逐字节重现 v2 回执。九项存储与四项 ScyllaDB 真库回归通过竞态检测。普通工作区表仍为空，运行时恢复和允许 056 启写仍需后续验收。 [SQL 060 三库回执](scylladb-checkpoint-return-verification-receipt.json)。

#### SQL 060 独立读取并解包获批检查点

候选 `887f39f0` 从已复核的 053 和 055 回执重建检查点证据，在只读快照中绑定项目、原运行、Runner、归属人和最终获批尝试。解包沿用普通执行的归档读取与恢复逻辑。测试在独立工作区读回文件，核对分块和整包摘要，并拒绝旧尝试、权限漂移和快照范围外访问。

ScyllaDB 2026.2.12 与两套隔离 MySQL 8.4.13 的认证用例在 56.54 秒内通过，三组竞态测试共 22 项通过。测试、夹具和清理退出码均为 0。真实 Runner 重新注册、工作区租约、恢复回执和启写后的回切仍按 4.4 验收。 [独立读取回执](scylladb-checkpoint-return-verification-receipt.json)。

#### SQL 060 原 Runner 恢复协议

候选 `b428c188` 将已复核的归档和原清理凭据绑定到指定恢复会话。Runner 核对原机器目录的物理标识，经认证控制连接接收分块，在同一文件系统提交新工作区与原操作回执，拒绝覆盖已有目录。竞态测试使用真实 Runner Daemon 和测试授权端，认证三库另行核验恢复坐标和归档，耗时 62.40 秒。独立 ScyllaDB 测试有八个用例或子用例因缺少另用 CQL 端点跳过。生产重注册、租约签发、服务端回执收敛及普通启写仍按 4.4 验收。 [恢复授权设计](scylladb-checkpoint-runner-recovery.md) · [三库与 Runner 回执](scylladb-checkpoint-return-verification-receipt.json)。

#### SQL 061 原 Runner 一次性恢复授权

候选 `63a3db16` 由操作员为获批检查点和原 Runner 签发一次性恢复授权，收回签名回执。认证 ScyllaDB 和独立源、候选 MySQL 用例通过，耗时 73.64 秒。三库用例使用模拟的旧清理状态，真实 Runner 的原工作区和清理见证由独立进程测试核对。普通启写、完整真实迁移链和启写后回切继续按 4.4 验收。 [SQL 061 验收回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `f5adb6f6` 增加 `migration-scylladb-recovery-verify`。在两套 MySQL 保持持久停写、ScyllaDB 保持封存时，独立只读账号重建获批检查点，核对原 Runner 一次性授权及签名发布回执。认证三库用例耗时 236.78 秒。发布缺失、候选可写、来源缺失、尝试或公钥不匹配、持久停写撤除及签名篡改都被拒绝，复核逐字节复现原回执。普通执行入口和受限 Worker 都继续要求独立写入授权。测试、夹具和清理退出码均为 0。 [独立复核回执](scylladb-checkpoint-return-verification-receipt.json)。

候选分支 `c9d55185` 增加 SQL 062 启写前基线账本。账本把已独立核验的 SQL 061 恢复回执、两套 MySQL 与 ScyllaDB 的封存证据、候选目录和一个独立锁定的预备运行账号绑定在一起。操作员只追加账本，独立账号在持久停写状态下复核。两项 Go race 测试通过。

认证三库 CI 的原恢复流程和隔离取消通过。检查点专项在追加 SQL 062 前拒绝对账，因为正式流程生成的 ScyllaDB Run 时间戳含有 MySQL `DATETIME(6)` 无法直接表示的亚微秒精度。测试和夹具退出码均为 1，清理退出码为 0。修复需要从通过摘要核验的原生运行重建投影，并保留原时间。修复后再验收基线追加、独立复核、普通写入和完整业务回切。 [SQL 062 三库作业](https://github.com/bingocatlion/agent-task/actions/runs/49745419267) · [启写前候选记录](scylladb-checkpoint-return-verification-receipt.json)。

修订 `ca65db05` 在已核验的 SQL 060 归档里保留纳秒时间，只允许逐字段和计数均能重建的 MySQL 时间投影。单测覆盖缺少检查点、引入无关运行的精度差异，以及 SQL 回读偏离原投影。认证三库用例通过，耗时 81.25 秒。独立账号核对派发键创建时间、Run 创建时间和入队时间的精确原值及 MySQL 投影，并复现 SQL 062 追加回执。测试、夹具和清理均退出 0，启写围栏继续生效。代码和复验入口已合入 `4e87ce88`。 [SQL 062 三库通过作业](https://github.com/bingocatlion/agent-task/actions/runs/49748134406)。

隔离候选 `50b974e4` 增加 SQL 063 启写准备决议。它把独立验证的 SQL 062 基线与仍锁定的 API 和 Worker 两个不同账号绑定。操作员写入独立账本，只读账号复验同一决议。定向竞态测试和原生 MySQL 8.4.13 授权探针通过。首次认证三库作业中，新增围栏在 SQL 062 的反向检查拒绝了 Worker 启动。测试预期旧的账本错误，因断言失败而未执行 SQL 063 的独立复核。夹具清理退出码为 0。准备决议仍需真库复验，普通运行仍需两类账号的最小授权，以及正式写入、重启和回退证据。 [SQL 063 首轮认证作业](https://github.com/bingocatlion/agent-task/actions/runs/49750682071)。

修订 `d254ef4e` 通过共享的错误类型核对 SQL 062 和 SQL 063 的启动拒绝。API 和 Worker 的定向竞态回归通过。认证三库实测在 94.74 秒内提交并独立复现 SQL 062 和 SQL 063 回执。API 与 Worker 用不同的锁定账号，准备决议保留写入围栏。测试、夹具和清理均退出 0。20 个源码和测试文件逐项核对后合入 `f5bc617e`。两类账户的正式授权、实际派发、重启与回退继续验收。 [SQL 063 认证复验](https://github.com/bingocatlion/agent-task/actions/runs/49752456589)。

候选 `61ba79e6` 增加 SQL 064 授权核验。两个锁定登录分别绑定 API 和 Worker 表权限及 TLS 要求。原生 MySQL 8.4.13 探针拒绝跨角色写入、账本写入、缺少必要的运行权限和移除 TLS 要求。认证三库同时通过 SQL 062、063 和 064 的断言，用例耗时 103.09 秒，测试、夹具和清理均退出 0。21 个代码与测试文件逐项核对后合入 `97b991e8`。普通运行时仍保持停写，后续须证明会话身份、项目作用域、正式派发、审批回写、重启与回退。 [SQL 064 认证作业](https://github.com/bingocatlion/agent-task/actions/runs/49754872322)。

#### SQL 065 正式运行授权与首次派发

隔离候选 `681ee53e` 在本机认证 ScyllaDB 和两套独立 MySQL 上追加 SQL 065，保持两个普通账号锁定时独立复验授权回执。测试耗时 126.96 秒，清理后两套 MySQL 容器与网络均为零。Go 测试和清理退出 0，外层启动脚本退出 1。

`7a5a1062` 的真实运行用例确认 API 和 Worker 带验证过的会话配置启动。两个越界派发请求返回 403，范围内任务返回 201，真实 Runner 领取后提交失败结果。`fdc5f6e6` 采集到节点与任务的同一错误，隔离夹具缺少 Docker MCP 辅助进程所需的 Linux ARM64 Runner。补齐同版本辅助二进制后重新联验。正式审批回写、运行重启后原身份与幂等回执、回退继续验收。 [授权与运行测试回执](scylladb-checkpoint-return-verification-receipt.json)。

补齐同版本 Linux ARM64 辅助 Runner，并按原 Dockerfile 预构建同一镜像后，`fdc5f6e6` 在两套独立 MySQL 和认证 TLS ScyllaDB 上通过实际业务用例。普通角色通过 TLS 启动，真实 Runner 执行，审批持久化。API 与 Worker 重启后，原键复现同一已审批 Run，首次派发回执逐字节一致，未新增派发。用例耗时 130.03 秒，测试、夹具及清理均退出 0。写后数据还需经独立审计恢复到 ScyllaDB，并验证恢复后的写入权。 [认证三库验收回执](scylladb-checkpoint-return-verification-receipt.json)。

普通运行链路已合入 `8df0c49d`，集成回归通过项目隔离与派发。写后审计已纳入普通派发使用的入场锁和资产固定记录，并按 MySQL 基线保留普通表的毫秒精度。三轮实库复验均重现审批与重启回放。最新一轮审计因执行或清理尚未排空而拒绝候选。下一轮等待真实 Runner 清理成功和释放名额，再核对原产物字节、冻结状态和独立快照。 [写后审计记录](scylladb-checkpoint-return-verification-receipt.json)。

修订 `26f28aba` 按真实 Run 列出的产物 ID 下载文件，实际字节与原 Runner 输出一致。名额已释放，但清理任务一直未入队。代码复核发现 SQL 064 的 Worker 账号没有普通检查点写权限，SQL 065 API 的项目白名单也缺少内部检查点传输。候选 `f96f2395` 追加可选、经摘要绑定的 Worker 权限，仅允许同项目、同租约的 Runner 归档操作。既有授权回执摘要保持兼容。普通检查点与分块原数据进入停写审计，范围与权限竞态用例通过，认证三库仍在复验。 [三库与写后审计记录](scylladb-checkpoint-return-verification-receipt.json)。

认证三库实测在 `f96f2395` 通过。原 Runner 的工作区归档并完成实际清理，名额释放，原产物字节校验一致。普通服务重启后按原键回放已审批运行，首次派发回执保持不变。冻结后的候选只读审计验证首次派发与已结算数据，并在两个原始数据源都保持围栏时逐字节复现报告。测试、夹具和清理退出码均为 0，未留下 Runner 工作区容器。源码已合入 `e5d9425e`，扩展授权由 `-db-scylladb-first-write-workspace-checkpoints` 显式写入新角色清单。回写 ScyllaDB、独立读回及重新启写仍需真库验收。 [写后审计回执](scylladb-checkpoint-return-verification-receipt.json)。

回切计划首次在 `b6504950` 认证三库运行。普通 Runner 工作、审批、重放和写后只读审计再次通过。计划核对发现候选 Worker 清理扫到了已导入的历史 Run，随即以历史摘要不符拒绝回切，未向 ScyllaDB 执行回写。修复将依据封存清单和原派发回执限定可修改运行，再复测历史行与新运行。 [三库与写后审计回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `02c11ff9` 按封存历史和原派发回执约束候选 Worker 后，在认证三库复跑通过，耗时 183.29 秒。原终态运行与派发回执仍可读取，没有触发历史工作区清理。新运行原 ID、派发回执、审批、产物及工作区归档字节均绑定到可复现的回切计划。测试、夹具和清理退出码均为 0。ScyllaDB 条件回写、独立读回和恢复启写仍待验收。 [回切计划复验回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `4dfea7e3` 在隔离 ScyllaDB 运行两条独立 CQL 会话，真实条件写用例在 5.97 秒通过。测试拒绝占用坐标，在首笔写入成功后模拟响应丢失，独立读回拒绝不完整结果，然后只补写缺失项，最终逐行校验封存与新增数据。整组 6 项竞态用例无跳过，容器已清理。正式回切入口、Runner 和资产映射、受限角色、历史发布与恢复启写继续验收。 [条件写和读回回执](scylladb-checkpoint-return-verification-receipt.json)。

同一候选随后通过认证三库的新版回切计划，耗时 155.46 秒。真实 Runner 执行、审批、产物、工作区归档、候选重启和冻结审计再次通过。v2 计划绑定原始物理行摘要，核验一个新的运行命令和至少两个原工作区分块，并明确列出仍需映射的 SQL 证据。计划保持只读，原 ScyllaDB 尚未回写，两个 MySQL 保持围栏。测试、夹具和清理退出码均为 0。 [认证三库计划回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `1417ec8c` 在认证三库通过 v3 计划，耗时 162.32 秒。真实 Runner 任务和工作区检查点进入类型化历史，原 SQL060 账本与已导入 Run 保持可读，源、审计行与原生物理行摘要一致。计划重放逐字节相同。候选的专用回切权限在定向测试验证，三库用例仍止于只读计划。实际归档写入、批次公开与恢复启写继续验收。 [类型化历史计划回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `d544e7a5` 的真实 Runner、审批、产物归档、冻结审计和 v3 计划再次通过。恢复校验命令在既有 v25 封存格式上过早拒绝，尚未触达预期的未准备围栏。候选库未向 ScyllaDB 写入，测试夹具清理通过。后续修订沿用现有已核验的旧目录格式，再复验原计划重建与只读拒绝。 [归档恢复首轮回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `6573826b` 在认证三库复验通过，耗时 154.11 秒。真实 Runner、审批、原产物和工作区检查点字节、原终态运行、同一 Run ID 重放及独立冻结审计均已核对。恢复命令从认证的 v25 封存归档重建原计划，并按预期拒绝尚未准备的历史目标。测试、夹具和清理退出码均为 0。ScyllaDB 条件回写、独立读回、批次发布和恢复启写仍待验收。 [旧格式复验回执](scylladb-checkpoint-return-verification-receipt.json)。

候选 `8de1fe83` 在认证三库通过隔离历史回切，耗时 193.07 秒。真实 MySQL Runner 的派发、审批、产物和工作区检查点已写回原 ScyllaDB 夹具，重放返回同一回执。锁定恢复角色后，审计账号两次独立读回原历史和新增记录。仅有证明表写权限的角色完成发布和重放，随后移除该角色并独立核对发布、原派发及流式读取的产物字节。测试、夹具和清理退出码均为 0。MySQL 和 ScyllaDB 的常规写入角色在本轮均保持围栏，正式 API 和 Worker 的独占切换及重启后写入仍待验收。 [历史回写和发布回执](scylladb-checkpoint-return-verification-receipt.json)。

合并提交 `30c4e9c5` 上的认证三库全流程通过，耗时 192.73 秒。普通 MySQL API 和 Worker 先完成真实 Runner 派发、审批和写后审计，随后执行 ScyllaDB 目录安装、历史回切、独立审计、Worker 接管、越权授权拒绝及重启后的普通 API、Worker 和 Runner 运行。测试、夹具和清理退出码均为 0。该回执收口 SQL 065 的独占接管场景，其他迁移数据集和目标拓扑仍按 4.4 保持开放。 [合并提交全流程回执](scylladb-checkpoint-return-verification-receipt.json)。

### 4.4 ScyllaDB 零尝试取消的 MySQL 反向暂存

接纳首次 Worker 授权后、Runner 领取前取消的固定运行。封存后按同一 Run 的原派发键、取消事件、零尝试终态及确定性名额释放票据核对。任务发布前取消允许缺少尚未写入的目录索引。存在的索引必须与原任务匹配。已发布再取消时同时核对两个完整索引。候选 MySQL 保留原任务和派发键，清理时间写入 SQL `NULL`。对账单列零尝试取消及其原任务，原有时间精度和启写门禁继续执行。

候选 `c0ea6ec9` 在 ARM64 认证三库 CI 通过。真实 Worker 发布任务后，API 在 Runner 首次领单前取消。独立 MySQL 候选保留原 Run、派发键和零尝试取消任务，工作区清理时间为 SQL `NULL`，对账核对一份释放票据和零份清理回执。无源复核逐字节复现暂存回执，源 MySQL 保持停写。专项耗时 10.71 秒，测试、夹具和清理退出码均为 0。常规 v3 恢复与运行中取消也在同一作业通过。该类写入的最终对账、候选启写和启写后回退继续按 4.4 验收。 [真库回执](scylladb-zero-attempt-reverse-verification-receipt.json) · [三库 CI](https://github.com/bingocatlion/agent-task/actions/runs/49594266919)。

候选 `b6725304` 将同一真库用例推进到 SQL 054 目录、055 历史写入与无源复核，以及 056 守卫下的真实 Worker。时间精度例外只允许原始归档能够逐列核实的零尝试取消历史，保留原纳秒证据及既有写入围栏。本地回归和 ARM64 认证三库 CI 均通过。专项耗时 28.07 秒，独立 Worker 进程耗时 3.55 秒。三套夹具正常清理。056 守卫只允许受限 Worker，通用 API 启写和启写后回退继续按 4.4 验收。 [055 和 056 验收回执](scylladb-zero-attempt-reverse-verification-receipt.json) · [认证三库作业](https://github.com/bingocatlion/agent-task/actions/runs/49604319099)。

### 4.4 ScyllaDB v26 将已审计项目数据迁回

候选新增独立 v26 恢复账本，将 056 后已审计的 `projects.name` 净变化迁回同一 ScyllaDB 项目的原生设置。已编写准备、条件更新和独立复核命令。项目更新比对原设置、项目版本、成员版本、操作标识和更新时间。恢复账号只具备项目表与新增账本的对应权限，旧 handoff 表不授予写权限。两端 MySQL 在此流程继续停写。隔离 ScyllaDB 的真实 CQL 竞态用例通过，4.22 秒。并发条件写只更新一次版本，原 handoff 围栏保持不变。完整三库恢复、独立端到端读回及普通 Worker 重新接管继续验收。 [ScyllaDB v26 CQL 条件写回执](mantis-scylla-v26-cas-live-verification-receipt.json)。

单独的 TLS 权限组件已启动隔离 ScyllaDB，控制器在前置核验阶段拒绝，尚未进入账号授权、条件写入和独立读回。该轮保留原单机 CQL 通过记录。 [v26 TLS 权限组件首轮回执](mantis-scylla-v26-tls-cql-r1-verification-receipt.json)。

R2 保留原有权限检查，定位到 Docker Desktop 挂载来源核对。认证 TLS 节点已启动，控制器在核对只读配置与证书挂载时拒绝。组件尚未授权恢复账号，三个库的回退继续开放。 [v26 TLS 权限组件 R2 回执](mantis-scylla-v26-tls-cql-r2-verification-receipt.json)。 R3 分别核对容器创建与运行两态。运行态仅为两个预期只读绑定的完整路径增加 `/host_mnt` 前缀，其余类型、目的地和只读属性不变。下一轮在受控夹具比较这两种完整路径，同时保留证书、容器身份与权限核验。 [v26 TLS 权限组件 R3 回执](mantis-scylla-v26-tls-r3-verification-receipt.json)。

R4 在真实 TLS 节点通过持久目录与挂载核验，恢复阶段停在精确逐表授权的读取。对应版本的 `LIST ALL PERMISSIONS` 返回四列，其中前两列分别为 `role` 与 `username`。测试控制器改按完整列名核对主体一致与两张表各两条授权，待同一夹具复验。 [v26 TLS 权限组件 R4 回执](mantis-scylla-v26-tls-r4-verification-receipt.json)。 [2025.1.17 权限列表源码](https://github.com/scylladb/scylladb/blob/scylla-2025.1.17/cql3/statements/list_permissions_statement.cc#L80-L125)。

R5 在真实单节点 ScyllaDB 的认证 TLS 组件通过，耗时 11.85 秒。保留预检、目录、应用和独立核验四份回执。恢复账号权限限定到指定两张表，原 handoff 围栏保持，角色退役后再次登录被拒绝。独立核对原项目版本及恢复账本。夹具使用预先存在的试验管理员。原 056 封存角色重新受理、完整三库迁回和原 Worker 接管继续验收。 [v26 TLS 权限组件真库回执](mantis-scylla-v26-tls-r5-verification-receipt.json)。

三库回退还需解决封存后的角色启用。当前验收镜像 ScyllaDB 2025.1.17 的维护套接字拒绝 `ALTER ROLE`，该版本文档的密码恢复流程会删除已有授权数据。2026.2 手册已记载通过维护套接字修改角色密码。选择该路径时仍须用固定镜像复验角色恢复登录、维护入口退出及旧 Worker 持续拒写，再执行三库恢复。 [2025.1.17 角色管理源码](https://github.com/scylladb/scylladb/blob/scylla-2025.1.17/auth/maintenance_socket_role_manager.cc#L46-L67) · [2025.1 恢复文档](https://docs.scylladb.com/manual/branch-2025.1/troubleshooting/password-reset.html) · [2026.2 恢复文档](https://docs.scylladb.com/manual/branch-2026.2/troubleshooting/password-reset.html)。

### 2.1 普通运行评测的存储选择

候选已将启动、列表、详情、SSE 和应用建议接到选定的关系库领域接口。评测加载原日志与遥测，按原运行核对历史评测 ID。应用建议时核对目标归属与版本，共享对象通过项目副本修改。独立目录之间继续使用逐项回执和稳定副本标识。验收须通过双 SQLite HTTP 入口与 SQLite、MySQL、PostgreSQL 既有评测合同，核对授权隔离、版本处理和原有评测记录。

普通 HTTP 的 18 项评测竞态回归通过，总耗时 12.857 秒。双独立 SQLite 用例核对了评测实际读取的账号、项目政策、日志遥测和原历史 ID，验证跨项目权限、建议目标版本冲突及重放。首次编译中的 StaffID 类型修正只涉及测试夹具。[运行评测 HTTP 回执](run-eval-selected-storage-http-verification-receipt.json)。

SQLite、MySQL 8.4.13 和 TLS PostgreSQL 16.15 均通过同一仓储竞态合同，覆盖并发启动、旧 Worker 策略、结果与建议回执、运行删除后的评测拒绝。PostgreSQL 以独立运行角色核对。 [运行评测三库回执](mantis-runeval-three-relational-store-verification-receipt.json)。

### 2.1 运行预览的存储选择

候选将预览查询、下载、会话及后台恢复接到已选定的运行和预览领域接口。恢复候选继续使用已有的 SQL 缺失归档查询。撤销会话在一次更新中限定预览 ID 和会话 ID，避免跨预览写入。已补充双独立 SQLite 的 HTTP 和引擎回归，以及现有三库合同的撤销用例，待执行复验。

首轮竞态执行中，SQLite、TLS PostgreSQL 和 MySQL 仓储合同、预览服务及选定存储的引擎恢复用例通过。双 SQLite HTTP 用例中的项目外用户读取预览返回 200，预期 403。普通 HTTP 套件退出 1。原因是夹具首次创建 Run 时缺项目归属，后续写入不能改动准入时已经固定的归属，因而触发旧的无项目预览规则。 [运行预览首轮回执](run-preview-selected-storage-first-verification-receipt.json)。

修正夹具后，双 SQLite HTTP 及引擎恢复竞态通过。项目外用户查询预览和下载均返回 403。只读成员可下载，修改设置和删除被拒绝。跨运行撤销不改变另一条会话，事件与操作只写入选定存储。真实 MySQL 8.4.13 的旧版 ZIP 路由验证了完整下载和 Range 206。SQLite、MySQL 和 TLS PostgreSQL 16.15 预览合同均再次通过。 [预览最终真库回执](mantis-preview-2.1-selected-storage-live-verification-receipt.json)。

### 2.1 项目归档的存储选择

普通项目归档使用选定 Run 的活跃轻量投影，旧运行再经选定 Issue 查询归属。双 SQLite 的选定存储用例与历史归档恢复用例均通过竞态测试，覆盖同 ID 干扰、终态过滤、项目权限、定时任务阻止及读取故障 409。归档仍在检查后单独提交，并发启动或启用任务可能在其间写入。常规执行进程使用同一个选定关系库。拟复用库内项目事务边界，覆盖运行提交、需求首跑预留及手动和自动定时任务的开始、启用和恢复。在同一 SQLite 文件上的双执行 API 竞态试验确认，新派发、启用已有定时以及保存启用定义这三类操作均可与归档同时提交。该证据确认一致性问题，事务修复及回归继续开放。 [归档并发一致性回执](mantis-project-archive-concurrent-write-verification-receipt.json)。

独立 SQL 仓储候选通过两项竞态回归。项目事务可识别持久的活跃运行、需求预留与调度记录。两个普通 SQLite 连接核对归档与启用调度的串行结果。HTTP 和普通派发入口仍待合入与验收。 [归档 SQL 仓储回执](project-archive-sql-boundary-verification-receipt.json)。

叠加运行与需求首跑围栏后，四项仓储竞态回归通过。归档先提交时仍能保留原派发键和需求首跑资格。新运行或需求预留先提交时会阻止归档。已有运行继续推进和收尾。普通 HTTP 入口及旧 Issue 变更项目仍待接入。 [运行与需求预留仓储回执](project-archive-dispatch-boundary-verification-receipt.json)。

普通 HTTP 入口和旧 Issue 的项目范围检查已进入同一候选。首轮 HTTP 九项竞态回归通过，包括两个 API 的归档与派发、启用调度互斥，以及恢复项目后保留首次派发资格。仓储包的六处旧分析测试依赖原夹具写入方法，组合命令以退出码 1 结束。修正测试夹具兼容后仍需组合复验。 [归档 HTTP 首轮回执](project-archive-four-batches-verification-receipt.json)。

R2 增加仅供分析测试使用的既有夹具兼容方法。组合预编译因物理磁盘余量低于 5 GiB 中止。已清理闲置 Runner 缓存，将可用物理磁盘恢复到 6,832,152,576 字节。改用同一隔离缓存串行复验仓储与 HTTP。 [归档 R2 资源回执](project-archive-r2-resource-stop-receipt.json)。

R3 串行执行五批补丁的组合回归。仓储 11 项、历史分析 2 项、普通 HTTP 9 项共 22 项顶层测试均通过 Go 竞态检测。双 API 共用同一个 SQLite 文件，验证归档与新派发、启用调度、保存启用定义互斥，恢复后被拒绝的首次派发仍可使用原任务标识。五批补丁合入时逐文件核对通过，清单 SHA-256 为 `c587e3fd27d1ceae77794e5b4875f0e684931d3a9dc42db88eda4b4262e1f6bd`。本轮没有运行 MySQL 或 PostgreSQL 真库并发用例。[归档 R3 回执](project-archive-r3-verification-receipt.json)。

#### 中断预约的处理边界

旧进程可能在已经提交 Issue 首跑预约后中断，留下无 Run 关联的排队 Task。这类历史记录会阻止归档。现有任务读接口与自动对账无法恢复这类预约。仍需在选定 SQL 库中基于持久预约代次，区分补联已经提交的 Run 和有证据的放弃预约，保留 Task 身份、首跑资格及审计记录。 [项目归档与旧 MCP 回归回执](mantis-project-archive-selected-storage-verification-receipt.json)。

第一步仅补联已提交的原运行。项目 Owner 或平台管理员使用 `POST /api/issues/:id/tasks/:taskId/recover-dispatch`，服务端从原需求确定项目，在同一个关系库事务内重新核对项目归属、需求、任务和原运行。客户端不能指定目标 Run。保留原任务、原运行和历史，重复请求不得新增运行。无证据、存在歧义或状态冲突时保留现场，不得推断可以重派。正常派发迟到时须避免覆盖已补联的状态。

2026-12-15 已接通普通 SQL 的 HTTP 路由。处理时先锁项目、需求和预约，按任务标识读取至多两个顶层运行 ID，只有一个候选时再锁该主键并复核归属、工作流和运行状态。子运行不参与补联。返回的任务会裁剪仓库内部字段。普通派发按主键绑定，迟到的同一运行写入返回现有记录，任务被删除后不得重建。旧数据的运行缺少直接项目字段时沿用原需求归属。查询仍可能扫描运行表，未做大数据量性能验收。

双 API 和两个独立连接共享 SQLite 文件。项目 Owner 和管理员并发请求均返回 200，重放保留任务更新时间，已完成运行恢复关联后允许归档。匿名 401、越权 403、错误方法 405、无候选或多个候选 409、混合存储 501。仓储与历史分析 17 项、HTTP 15 项顶层竞态测试通过，包含 R3 的 22 项。该结果只覆盖当前 SQL 路径，不证明固定后端、真实双机或生产容量。

OpenAPI 的 `recoverIssueTaskDispatch` 与 Rust `IssueCall::RecoverDispatch`、TypeScript `platform.issues.recoverDispatch(issueId, taskId)` 共用无请求体的 POST。OpenAPI 3 项、Rust 需求模块 6 项和 TypeScript 25 项通过。隔离环境补齐 Web 类型依赖和三条项目定时请求示例后，生成清单与前端检查通过，覆盖 138 个选择器和 372 个 Rust 操作。本轮跳过 4 个 MySQL 或 PostgreSQL 子用例、3 个需要在线 Hub 的 TypeScript 用例。未新增前端按钮。[中断派发补联与 SDK 验收回执](issue-dispatch-follow-up-final-verification-receipt.json)。

第二步处理从未创建运行的历史预约。项目 Owner 或平台管理员使用 `POST /api/issues/:id/tasks/:taskId/abandon-dispatch`，提交 `expectedGeneration` 与 `reason`。代次 0 代表旧版预约。执行该操作前，运维先停止旧版 API 与 Worker，核对数据库无旧版写入连接，再以 `legacyWritersDrained: true` 确认。该字段记录操作人的确认，服务进程无法根据 HTTP 参数判断所有旧版实例是否已退出。对已升级的普通 SQL 写入，新版以数据库中的预约代次判定旧请求是否仍可创建运行。

释放操作检查原运行缺失并保留审计回执。无运行的预约可释放，同一预约重放返回原回执，首次派发沿用原 Task ID 和创建时间。新代次在同一事务验证项目、需求、Task 和代次，再提交运行、任务关联及需求状态。若原运行已提交，释放返回冲突，使用补联入口保留原运行。预约账本由 SQLite SQL v2、PostgreSQL SQL v6、MySQL SQL 文件 057（执行审计计划 v3）创建。PostgreSQL 升级后重新应用部署角色授权脚本。数据库切换按后文的账本迁移范围执行。本轮通过 17 项仓储竞态、1 项引擎、24 项 HTTP 和 13 项 OpenAPI 与数据库契约测试。SQLite v2 启动拒绝缺失的账本和索引。两套 API 同时重新派发时只生成一个 Run，另一请求收到 409。Rust 需求模块 7 项和 TypeScript 27 项通过，前端检查覆盖 138 个选择器与 373 个 Rust 操作。3 项在线 Hub 的 TypeScript 用例未运行。[SQLite、HTTP 与 SDK 回执](issue-dispatch-abandon-formal-verification-receipt.json)。

PostgreSQL 16.15 在本机通过 loopback TLS 独立账号验收。使用两套独立数据库验证 v4 到 v6 升级、物理账本及权限缺失拒绝启动，以及运行角色的双连接预约释放和新代次提交。MySQL 和跨库结果见后续回执。真实团队部署保持开放。[PostgreSQL 验收回执](issue-dispatch-abandon-postgres-verification-receipt.json)。

MySQL 8.4.13 arm64 的 R3 真库回归通过。普通 SQL 的历史预约释放、同一 Task ID 的代次接续、旧 Run 拒绝和旧释放条件再次核对通过。审计用例从 v2 恢复并真实执行 SQL 057，保留旧审计记录和原项目。旧 Task 表和新账本的排序规则可能不同，MySQL 清理旧预约时以二进制比较持久 ID，避免驱动报错和错误放行。R3 后新增的旧状态更新断言在当前 SQLite 回归通过。[MySQL R3 发布和预约验收](issue-dispatch-abandon-mysql-r3-verification-receipt.json)。

#### 派发账本的跨库迁移

MySQL 到 PostgreSQL 的全项目已结算历史阶段候选支持把预约账本和关联 Task 一起写入目标。源端读取活动预约会拒绝暂存，匹配需求与审计人锚点后才提交批次。目标保留原任务标识、代次、时间与释放回执。带账本的数据使用 v2 摘要，已有空账本的批次保持 v1。单运行暂存拒绝有账本的来源。MongoDB 和 ScyllaDB 前向交接使用下文的 v2 证明。

MySQL 8.4.13 到 PostgreSQL 16.15 的隔离双库 R3 实测提交 4 条派发尝试与 2 条原 Task。目标表插入时修改任务时间、拒绝批次回执这两类故障均整批回滚。提交后模拟丢失响应，源库不可用时重放与只读核验返回相同回执。更改释放原因、任务时间或需求 Task 指针会被目标核验拒绝。R3 的 Worker 在读取启动围栏前因测试会话密钥缺失退出，暂存回执仍可独立核验。[双库暂存回执](postgres-forward-issue-dispatch-staged-receipt.json)。

修正测试进程的独立会话密钥之后，双库 R4 完整通过，包含真实 Worker 启写。核验阶段仍验证 4 条派发尝试和 2 条 Task。审批式激活与精确重放返回同一回执。PostgreSQL Worker 在显式授予 CONNECT 后启动，MySQL 持续拒绝写入。运行账号核对已关联 Task 的原 Run、已放弃预约的原回执与原 Task ID 的下一代预约。激活后的反向导入在后续三库单独验收。[最终暂存回执](postgres-forward-issue-dispatch-final-stage-receipt.json) · [激活回执](postgres-forward-issue-dispatch-activated-receipt.json)。

另用一套全新双库复验没有预约账本的旧批次。源摘要与目标摘要继续使用 v1，事务回滚、提交重试和只读核验均通过。[旧批次兼容回执](pre-ledger-compatibility-final-verification-receipt.json)。

#### PostgreSQL 到独立 MySQL 候选库的回迁

空账本继续沿用 v1。含账本时使用 v2 清单，追加完整的预约表列。预检拒绝未结算预约和不一致的 Task、Issue 或 Run。暂存与启写授权都会从原 MySQL 的冻结快照重新核对不可变尝试，保留 PostgreSQL 后续新增的合法代次。MySQL 候选库把账本、Task、运行历史和暂存回执写入同一事务，提交前独立读回核对。授权之前继续锁定候选运行账号，授权时核对 PostgreSQL 原账号已撤销 LOGIN、CONNECT 和执行 schema USAGE。

三库真库竞态验收通过。原 MySQL 与候选 MySQL 均为 8.4.13 arm64，使用不同服务器 UUID。PostgreSQL 16.15 使用验证 TLS 登录。回迁暂存独立读回 5 条派发尝试与 3 条 Task，拒绝篡改候选账本，晚期失败完整回滚。切换授权后，真实候选 Worker 持久化心跳并执行项目写入，旧释放回执可重放，原 Task ID 继续预约到第 3 代。候选库读回 6 条尝试与 3 条 Task，PostgreSQL 旧运行账号无法连接。两份 OpenSpec 严格校验通过，三套隔离实例均已清理。[三库回迁验收](issue-dispatch-roundtrip-verification-receipt.json)。

#### MySQL 到 MongoDB 的派发账本与 Worker 交接

MySQL 8.4.13 与 MongoDB 7.0.34 认证 TLS 副本集使用 v2 证明和 MongoDB 目录 022 暂存。真库验收核对同一项目的 2 条独立根运行、4 条派发尝试、2 条当前 Task，涵盖没有派发键的需求 Run 和已删除需求的历史。独立核验及授权均拒绝 1 ns 的历史篡改。还原后授权的真实 Worker 上线并完成受限写入，运行账号读回任务且无法改写导入账本。源 MySQL 保持停写。

独立 MongoDB 副本集验证已释放和已放弃的首发接续，保留原 Task ID 和创建时间，并递增代次。重复请求只提交一条 Run，旧代次和错误项目无法覆盖结果。兼容测试覆盖 v1 离线暂存及 v21 候选的既有围栏。[MongoDB 派发账本验收](mysql-mongodb-issue-dispatch-handoff-verification-receipt.json)。

#### MongoDB v2 原派发账本回迁

MySQL 8.4.13、认证 TLS MongoDB 7.0.34 和不同 UUID 的候选 MySQL 8.4.13 通过三库联验。反向暂存保留 4 条原派发尝试、2 条原 Task 和 3 条已结算 Run，其中一条普通运行由 MongoDB 接管后新增。前向暂存在同一事务保存原 Issue BSON 和摘要。反向核对冻结基线、原生账本和完整 Run 清单。篡改 BSON 归档、候选账本时间和产物均被拒绝。源检查末步失败和回执提交失败均整批回滚。无源重放和独立核验返回原回执。授权的候选 Worker 实际写入心跳，原 MySQL 和旧 MongoDB 运行账号继续受停写保护。[MongoDB v2 回迁验收](mongodb-mysql-issue-dispatch-roundtrip-verification-receipt.json)。

#### MongoDB v3 原生 Issue 派发回迁

真实隔离三库验证 MongoDB 接管后发起的手动首发接续和显式重跑。两项通过执行仓储的派发、Runner 租约和 Run 结算，再进行回迁。候选读回 6 条尝试、3 条 Task 和 5 条 Run。SQL 058 审计版本、摘要与应用时间，并容纳原生的 75 字符 Task ID。接续在 MySQL 保持原 Task ID 和第 2 代。新 Task 按 SQL 第 1 代记录，BSON 回执精确保留 MongoDB 的第 0 代。独立校验逐字节核对原始 Run 与原生回执，微秒 SQL 时间列的精确纳秒可从归档读回。失败回滚、档案篡改拒绝、核验重放和真实 MySQL Worker 授权均通过。[MongoDB v3 三库回迁验收](mongodb-mysql-native-issue-roundtrip-verification-receipt.json)。

当前覆盖可核验已结算的手动派发。定时账本、未结算运行、无法解释的 Issue 变更和超出原工作流证据的运行仍由预检拒绝。MySQL 隔离模式允许受限 Worker 启动。原生回执通过归档核验，完整平台 API 回切、ScyllaDB 派发账本及最终发布门禁继续验收。

#### MySQL 到 ScyllaDB 的派发账本与审计目录

隔离 ScyllaDB 2025.1.17 通过四项真库回归，耗时 16.762 秒。v25 目录保留原历史，Worker 在线时升级被拒绝，已准备的 v26 迁移可续跑。派发账本和项目恢复的 v26 记录不能混用。已释放任务可用原 Task ID 和下一代次接续，历史失败只占用原工作流的首发资格。[目录与派发真库回执](scylladb-issue-dispatch-catalog-live-verification-receipt.json)。

R3 的只读取证发现账本和 Run 已暂存，发布记录为零。v2 证明在日志和遥测的原始元组中增加了 Run ID。修正后，暂存和复核同时检查元组内 Run ID 与外层坐标，并保留 v1 格式。

R4 在真实 MySQL 8.4.13 与认证 TLS ScyllaDB 2025.1.17 上通过，耗时 13.47 秒。两条历史 Run 分别有键和无键，保留 4 条派发尝试和 2 条 Task。两个 Run 的日志与遥测序号重叠，各自的内容和游标仍准确。篡改 1 ns 时，复核、授权和 Worker 启动均拒绝。还原证据后，实际 Worker 上线并领取 Runner Task。运行角色能读回原任务和运行，账本写入被拒绝，源 MySQL 保持停写。同一二进制在全新双库上通过 v1 授权交接，耗时 9.09 秒。原始账本回迁见下节。普通 API 回切与生产切换继续验收。[认证 TLS 双库交接回执](mysql-scylladb-issue-dispatch-handoff-live-verification-receipt.json)。

#### ScyllaDB v26 原始派发账本回迁

MySQL 8.4.13、认证 TLS ScyllaDB 2025.1.17 和独立 MySQL 8.4.13 通过 v2 原始账本联验，耗时 15.42 秒。封存前会拒绝未退役的 Worker 和残缺的 Issue 索引。候选保留 4 条原派发尝试、2 条 Task、2 条 Run 和 6 条原生账本行。无键 Run 保留原 ID，候选未新增对应派发键。回执写入失败时整批回滚，独立核验拒绝 1 ns 的账本变更。暂存重放和只读核验可在两端源连接缺席时返回相同回执。同一二进制在全新三库通过旧版 v1 结算回迁，耗时 30.24 秒。ScyllaDB 接管后新产生的 Issue 派发和关联的需求变更仍需回迁。SQL 候选运行账号继续锁定。[v2 原始账本三库回执](scylladb-issue-dispatch-baseline-reverse-verification-receipt.json)。

#### ScyllaDB v3 原生续跑与重跑回迁

隔离三库 R2 在 20.13 秒内通过 v3 原生派发回迁。测试经过正常仓储入口发起 Issue 派发。实际授权 Worker 处理两条 Run，测试夹具提交 Runner 回执、审批和工作区清理证据。未结算时拒绝封存。结算后回迁保留 6 条派发尝试、3 条 Task 和 4 条 Run。旧 Task 保留 ID 并进入第 2 代。新 Task 保留 75 字符 ID，SQL 记为第 1 代，原生证据保留第 0 代。

R1 在封存前发现两条 Run 的审批产物内容相同，导致原 SQL 全局主键冲突。SQL 059 在 v3 候选使用 `(run_id, id)`，两个原 ID 均保留。独立核验拒绝被修改的原生回执。还原后，无源核验返回原暂存回执。全新三库通过 v2 兼容回归，保留原产物主键和目录，耗时 13.76 秒。 [v3 离线三库验收回执](scylladb-mysql-native-issue-reverse-live-verification-receipt.json)。

#### ScyllaDB v3 Runner 对账与受限启写

054/055 在候选库读回一名 Runner、四条已结算任务和四条保留原精度的事件，原 Runner 会话已退役。对账核对两个私有 Issue 派发的原生回执、Run 定位、SQL 尝试及 Task，并确认私有派发键未写入公开派发键索引。056 绑定两个已核验摘要、SQL 059 发行版及独立 ScyllaDB 只读审计账号。

授权用例在隔离三库通过，耗时 55.81 秒。故障注入先撤销原 MySQL 的持久停写配置，终态决定没有写入。恢复源围栏后，独立核验逐字节复现 056 回执。实际 MySQL Worker 上线、续期并在 SIGTERM 后删除自身心跳。仓储测试核对原 Runner 历史、两个 Run 各自的产物及 `projects.name` 受限更新。写后审计核对名称净变化和过期心跳，拒绝活动心跳、失效围栏与越界写入。首轮的 3630 来自临时原库测试账号缺少 `PERSIST_RO_VARIABLES_ADMIN`。复验仅为测试故障注入补齐该权限。普通 API 回切和实际迁回 ScyllaDB 后恢复执行继续按 4.4 验收。

在全新三库中，中止用例通过，耗时 41.09 秒。即使测试解锁候选账号，进程在监听或提交心跳前仍被拒绝。独立读回复现中止回执，候选的 `engine_instances` 保持空表。同一二进制在第三套隔离三库通过 v1 授权兼容回归，耗时 39.11 秒。 [v3 授权、中止与写后审计回执](scylladb-mysql-native-issue-return-live-verification-receipt.json)。

#### ScyllaDB v3 写后变更恢复目录

027 将项目恢复账本追加到原生 Issue v26 目录。SQL 侧使用带 Run 坐标的产物键及精确的 Issue 派发代次重建基线，核对 053、055、056 和 059 后，只接受已审计的项目名称变更。旧 v25 恢复仍采用原 026 发行版。

ScyllaDB 2025.1.17 回环开发节点通过 v27 CQL 组件用例，耗时 4.74 秒。组件核对 DDL 前后续跑、原 v26 目录和 Issue 归档、封存与回迁绑定的原始字节，并验证普通运行时拒绝恢复目录。该节点未启用认证和 TLS。原 056 终态的短时权限受理、三库实际回写、原 Worker 接管及普通 API 回切继续验收。 [v27 CQL 组件回执](scylladb-native-issue-project-restore-v27-component-receipt.json)。

GitHub Actions 在 ARM64 Runner 用 ScyllaDB 2026.2.12 和两套独立 MySQL 8.4.13 完成认证三库用例，耗时 122.25 秒，其中 v27 恢复用时 66.02 秒。同一 ScyllaDB 节点在三次受控角色切换中保留原数据卷和 TLS 身份。两个 MySQL 在每次切换前后均通过即时和持久停写检查。项目名称按审计结果回写，项目版本增加一次，原生历史复核保持一致。独立只读核验逐字节复现恢复回执。原管理员和临时恢复账号均已退役，原 ScyllaDB Worker 仍受封存约束。普通 API 回切和原 ScyllaDB 的新写入方授权及 Worker 接管继续按 4.4 验收。 [v27 三库真库回执](scylladb-native-issue-project-restore-v27-live-receipt.json)。

#### ScyllaDB v27 写入接管预检

提交 `3093ac90` 在 ARM64 GitHub Actions 通过认证 ScyllaDB 2026.2.12 和两套隔离 MySQL 8.4.13 的用例。主用例耗时 113.50 秒，恢复段耗时 59.07 秒，接管预检耗时 3.59 秒。预检绑定已独立核验的恢复回执、退役角色和待建角色。重复执行逐字节复现回执，缺少末尾换行的摘要和旧 Worker 角色均被拒绝，拒绝时没有输出回执。两个 MySQL 仍持久停写，旧 Worker 启动门禁继续拒绝。夹具的测试、运行器及资源清理退出码均为 0。预检保持 `runtimeWriterAuthorized=false`。新角色的终态授权、授权后 Worker 重启和普通 API 回切仍按 4.4 验收。 [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49501908493) · [验收归档](https://github.com/bingocatlion/agent-task/actions/runs/49501908493/artifacts/16861471168)。

#### ScyllaDB v28 写入接管终态授权

提交 `4fcf7956` 在 ARM64 GitHub Actions 完成认证 ScyllaDB 2026.2.12 和两套独立 MySQL 8.4.13 的三库验收。主用例耗时 193.56 秒，终态授权用例耗时 71.64 秒。三个维护阶段确认同一节点与 TLS 身份，两端 MySQL 持久停写。专用决策账号只能访问 v28 授权表。目录安装和终态决定均可逐字节重放。错误方案摘要、冲突的新 Worker 角色和过早独立复核均被拒绝。删除决策账号后，只读审计逐字节复现终态回执，v27 恢复账本保持原样，原 Worker 仍受启动围栏约束。测试、夹具与清理退出码均为 0。 [v28 三库回执](scylladb-worker-recommission-v28-live-receipt.json) · [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49505770395)。

接管部署下一步由专用 Worker 启动入口读取已独立核验的 v28 决定，并校验角色、目录、项目和两套 MySQL 围栏。Worker 仅处理授权项目的固定 Runner 队列。重启时从 053 归档重建并核对原 v26 历史，单独验证新增运行、任务尝试和清理回执。业务写入后的重启、旧入口拒绝和普通 API 回切继续按 4.4 验收。

#### ScyllaDB v28 的新 Worker 角色准入

ARM64 GitHub Actions 用提交 `5fb15d8e` 在认证 ScyllaDB 和两套 MySQL 上通过准入用例，耗时 25.29 秒。用已独立核验的 v28 决定校验新角色登录和限权，按物理表 ID 从 053 归档重建 v26 历史摘要，再两次核对恢复后的项目和原生行。角色未创建、决定摘要错误或候选 MySQL 失去持久停写时均拒绝并且不产生回执。新角色修改授权表被拒绝，普通运行入口仍受围栏约束。准入回执逐字节重放，测试与清理退出码均为 0。实际 Worker 进程首个心跳、固定 Runner 执行、清理和业务写入后的重启继续验收。 [Worker 准入三库回执](scylladb-worker-activation-v28-live-receipt.json) · [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49513773738)。

受限 Worker 的晋升、挂接恢复和过期任务回收现按固定 Runner 范围执行。队列回收核对原生脚本或清理任务的原始输入与权威 Run，自动调度及仓库作业由各自执行入口处理。定向单测通过，两项回环数据库测试因连接未配置而跳过。这组调度变更独立于上一轮准入 CI，后续与实际 Worker 执行同跑。

#### ScyllaDB v28 真实 Worker 启动与干净重启

提交 `24fc9a34` 在 ARM64 GitHub Actions 的三库夹具中启动真实执行二进制。进程用例耗时 18.45 秒。普通入口与错误决策摘要在发布心跳前被拒绝。专用进程发布并续期单条心跳，并发启动被拒绝。SIGTERM 后心跳在租约自然过期前清除。同一决定再次启动时取得不同的进程标识，退出后重新核验的准入回执逐字节一致。测试、夹具及清理退出码均为 0。后续提交 `d7e456f6` 补充首次心跳时限和迟到续期拒绝，六项本地心跳测试通过。固定 Runner 业务执行和结果持久化、业务写入后的重启、普通 API 回切继续按 4.4 验收。 [真实 Worker 进程回执](scylladb-worker-process-v28-live-receipt.json) · [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49517173872)。

#### ScyllaDB v28 固定 Runner 执行与结果读回

提交 `29189c81` 在 ARM64 GitHub Actions 的三库夹具通过，作业总耗时 8 分 43 秒，业务子用例耗时 53.29 秒。隔离夹具通过固定 Runner 的既有接收接口准备一项无仓库依赖的 shell Run，封存后启动真实 Worker，核对两端 MySQL 写入围栏和恢复历史。真实 Worker 晋升这项 Run。测试驱动通过原生任务仓储模拟 Runner 传输，领取任务、执行 shell、提交结果并移除工作区。Worker 持久化终态并释放 Runner 名额。重启发布新实例身份，已完成的运行、脚本任务、清理与接收证据逐字节读回一致。测试、夹具和清理退出码均为 0。 [固定工作负载三库回执](scylladb-worker-workload-v28-live-receipt.json) · [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49521627849)。

后续提交 `26fe8ee5` 将晋升、恢复、过期回收和共享锁清理限制于已核验的 Run。无工作负载输入时，Worker 只发布与续期心跳。ARM64 CI 同一三库夹具复验通过，作业耗时 7 分 39 秒，业务用例耗时 54.44 秒。真库核对脚本输出和清理事件随任务持久化并在 Worker 重启后保持一致。定向单测验证其他 Run 的共享锁保持原状。普通执行 API、Runner 守护进程和接管后的持续运行仍按 4.4 验收。 [范围复验](https://github.com/bingocatlion/agent-task/actions/runs/49523575130)。

#### ScyllaDB 真实 Runner HTTP 验收

首轮候选 `384bd25b` 在三库夹具完成恢复、固定工作暂存和封存，并启动现有 Runner HTTP 处理器。`http-complete` 子进程在外层 55 秒截止时间到达时被终止。检查实际 Runner CLI 发现，加载已有会话之前仍要求提供非空的启动 Token，夹具遗漏了该参数。修订候选 `5eb24c38` 补齐配置，仍通过已归档的独立 Runner 会话认证，并在等候作业结算前验证首个 HTTP 心跳。若 Runner 提前退出或心跳失败，测试保留脱敏进程日志和各路由 HTTP 状态。首次验收的资源清理退出码为 0。 [首轮三库验收](https://github.com/bingocatlion/agent-task/actions/runs/49527458316) · [修订候选复验](https://github.com/bingocatlion/agent-task/actions/runs/49529773335)。

`5eb24c38` 和 `bdad43b4` 的真实 Linux ARM64 Runner 均通过原会话续期，分别完成脚本任务和清理任务的领单、续租、事件上报、结果提交和正常断开。夹具核对运行终态与原工作区删除。两轮随后停在领单响应断言。Runner 退出时，Gin 完成已取消的长轮询并写出默认 HTTP 200，正文没有任务。`b6fdfdab` 增加该行为的专项回归，仍逐一核对两个实际租约的 Runner ID、Run ID、任务 ID、尝试代数和 HTTP 写入。随后 ARM64 三库 CI 复验通过，业务用例耗时 68.93 秒。真实 Runner 执行、结果回写和清理通过，Worker 重启后读回已完成的业务记录。只读计划两次执行一致，绑定 52 张原物理表、SQL 029 摘要及两种拟用角色权限。错误授权摘要、旧角色和在线 Worker 均被拒绝。测试、夹具与清理退出码均为 0。SQL 029 安装、正式裁决和普通执行入口继续按 4.4 验收。 [三库回执](scylladb-worker-workload-v28-live-receipt.json)。 [首次真实任务证据](https://github.com/bingocatlion/agent-task/actions/runs/49529773335) · [任务响应复验](https://github.com/bingocatlion/agent-task/actions/runs/49531880670) · [取消长轮询回归](https://github.com/bingocatlion/agent-task/actions/runs/49534793303)。

#### ScyllaDB 正式执行服务回切与重启

4.4 的最后一段由恢复后的 ScyllaDB 提供普通执行 API。当前 v28 决定授权固定 Worker，普通 API 仍会因专用目录和 `mysql_stage_claim` 拒绝启动。恢复后新增的任务和 Runner 心跳也会改变业务表，持续运行后的重启需要核验独立的正式写入授权。

1. 使用独立的 v29 迁移和裁决表记录正式回切。首次回切在普通写入未开放且两个 MySQL 持久停写时执行。复用 v28 的两次历史扫描和原生证据核对，绑定已核验的 v28 决定摘要、ScyllaDB keyspace、物理表标识、目录版本和校验和、两份 MySQL 实例与迁移边界、回切范围及 API 和 Worker 的角色权限。裁决只允许一个终态，重复操作返回同一回执。
2. 普通 API 与 Worker 读取经独立核验的正式回切摘要，走显式授权入口，共用现有路由和仓储。写入角色仅具备其业务表所需权限，迁移账本和导入锁受独立维护角色保护。启动失败需要留下明确诊断，实例尚未通过核验时保持不可用。既有普通部署和未正式回切的历史 keyspace 保持各自的启动行为。
3. 授权后重启继续核对正式裁决、目录和物理表身份、角色权限，以及两套 MySQL 的持久围栏。从持久业务记录恢复正常服务。初次回切留存的全量比对属于迁移证据，后续由实际落库的 Run、任务、索引和幂等回执证明新增业务状态一致。
4. 验收用正常 HTTP 路由创建并执行两个 Run，核对 Runner 会话、节点结果、审批、清理、状态和幂等重放。重启执行 API 与 Worker 后读回两次运行，再派一项新任务。分别撤销每个 MySQL 的持久冻结、使用旧角色、传入错误授权摘要和模拟角色越权，核对服务拒绝发布心跳或监听。恢复后验证原 Run 与项目历史仍可查询。

已实现 `migration-scylladb-return-cutover-plan` 只读规划入口。它复用专用 Worker 的独立 v28 核验摘要与两套 MySQL 读连接，要求指定两个新角色名。回执绑定原库、回迁库、ScyllaDB、已确认快照及物理表 UUID，`runtimeWriterAuthorized` 保持为 `false`。新三库用例还会检查重复执行的回执一致性、旧角色和错误授权摘要拒绝，以及有 Worker 仍在线时拒绝输出计划。

规划回执另包含专用 SQL 029 的文件名、版本和 SHA-256，以及 API 和 Worker 各自拟用的权限。两者读取同一 keyspace，API 拟获 41 张业务表的写权限，Worker 拟获 18 张。10 张目录及迁移证据表保持只读。专用目录核验区分已应用 v28、已应用 v29 和中途停留的准备记录。SQL 029 定义正式写入裁决表，准备记录不能作为运行授权。目录、权限范围和只读回执的定向单测已通过。实际角色联调将在普通入口切换时验收。 [定向单测作业](https://github.com/bingocatlion/agent-task/actions/runs/49531880670)。

`e78f2e83` 的 ARM64 三库复验再次通过真实 Runner 与只读规划。SQL 029 安装子用例在旧离线清单处提前拒绝，因为该清单要求所有管理账号停用，安装阶段需要已指定的 DBA。SQL 029 未验收通过，夹具清理退出码为 0。 [安装首轮日志](https://github.com/bingocatlion/agent-task/actions/runs/49539531818)。

`1a566082` 令外层与嵌套重读使用同一个阶段角色清单。真实三库复验通过 SQL 029 安装、签发、签发者停用后的独立重放，以及两个 MySQL 停写配置的反向检查。普通 API 和 Worker 带精确权限启动并各自发布心跳。首轮登录请求遗漏同源 `Origin`，API 返回 403。第二轮验证通过同源检查后，回环登录返回 404。用于历史数据的原操作者标识仍可对账，该夹具的普通账号目录没有对应登录记录。修订夹具使用公开注册入口创建测试操作者，再通过环境白名单授权其读取恢复项目。4.4 仍待通过普通 HTTP 派发、真实 Runner、审批、持久重启与幂等重放。 [普通运行时首轮日志](https://github.com/bingocatlion/agent-task/actions/runs/49544849007) · [历史账号诊断](https://github.com/bingocatlion/agent-task/actions/runs/49553676176)。

`e67cc321` 的认证三库 CI 通过。普通运行时子用例耗时 65.35 秒。真实 Runner 通过已有 HTTP 路由执行两个派发，保留脚本输出、审批结果、产物及清理回执。API 与 Worker 停止后清除心跳，重启获得新进程身份，两条派发按原键读回及重放一致，并完成第三条派发。原项目名称和原运行状态与版本保持一致。错误裁决摘要、退役登录和分别撤除各 MySQL 的持久停写均在就绪前拒绝。测试、夹具和清理退出码均为 0。 [三库通过作业](https://github.com/bingocatlion/agent-task/actions/runs/49556930021) · [授权和运行回执](scylladb-worker-workload-v28-live-receipt.json)。

`ba21fea2` 在同一认证三库拓扑复验通过。给 API 临时多授予 v29 裁决表的 `MODIFY` 后，进程在监听和发布心跳前退出。只撤回该权限后，正常派发、审批和重启全部复跑通过。过度授权用例耗时 30.45 秒，普通运行时用例耗时 65.45 秒，测试及资源清理退出码均为 0。ScyllaDB 单节点 v29 回切专项已验收。4.4 仍按目标拓扑和完整的跨库迁移范围收口。 [越权拒绝与普通入口复验](https://github.com/bingocatlion/agent-task/actions/runs/49562081963)。

#### v46 普通运行与家族运行的联合回迁校验

1. 在 ScyllaDB 停写且两套 MySQL 前置库冻结后，运行 `plan-scylladb-cutover-execution-return` 和 `archive-scylladb-cutover-execution-return`。复核原生行、两个运行范围的项目成员、负责人和审批人，并把校验值绑定同一份经审核的私有归档。
2. 使用 `plan-scylladb-cutover-execution-mysql` 绑定普通行、家族行及谱系，按 SQL 059 的 `(run_id, id)` 保留原产物。旧运行以已归档的冻结快照为准，保留原遥测字段。原生内联工作流保存在 Run 快照中。
3. 在隔离 MySQL 用独立只读账号运行 `verify-scylladb-cutover-execution-mysql-authority`。核对项目成员和历史账号、原工作流修订及联合清单的摘要。删除一个普通运行引用的旧修订时，联合核验应拒绝，家族范围的核验仍可独立重放。
4. `verify-scylladb-cutover-execution-mysql-authority` 返回联合清单的 `projectionSha256` 和目标权限的 `authoritySha256`。用两者分别核对 `FAMILY_RETURN_PROJECTION_SHA256` 和 `FAMILY_TARGET_AUTHORITY_SHA256`。源端 `seal-scylladb-cutover-family-return` 在原不可逆停写凭证中登记联合清单范围，独立核验按原计划、归档和清单重放。已经按家族清单封存的源库会拒绝改用联合摘要。
5. 继续使用 SQL 066 暂存、独立核验和中止，使用 SQL 067 事务写入、仓储读回和精确回滚。每一步重算联合清单并核对独立 MySQL 权限、源端停写和目标账本。联合写入仍要求普通 Run 和 Runner 历史完整。需要原生 Issue 锚点或检查点的运行，以及没有对应 SQL 历史的派发预留状态，应先补齐源证据及目标表示。
6. 原生封存派发键按实际 CQL 微秒写入时间落库。普通已删除 Run 保留原派发键和 Run ID，并保留绑定原任务的终态 Runner 历史。目标仓储重放时返回原封存或删除结果。目标校验和回滚按复合键定位，保持其他项目的同名键。原生需求删除和自动放弃状态继续按各自的源端证据处理。
7. 从冻结前置 MySQL 恢复历史后，将 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_FAMILY_TARGET_PRESERVE_PREDECESSOR` 设为 `1`，再运行 SQL 067 的应用、核验和回滚命令。应用前比对整批前置历史。同一个物理键只有在完整字段一致时才可共用。字段冲突、缺行、额外行及已删除 Run 的历史图冲突均阻止写入。SQL 067 回执记录前置历史摘要，回滚仅移除本次新增行。
8. 使用 `verify-scylladb-cutover-execution-mysql-history` 复核 SQL 067 写入回执、前置历史和新迁回记录。独立只读事务生成目标身份和完整数据摘要，供启写授权核对。
9. 在 API 和 Worker 两个专用 MySQL 账号仍锁定时，运行 `authorize-scylladb-cutover-execution-mysql-runtime`。命令须收到上一步的历史回执摘要、目标 TLS 身份摘要和两个账号。只允许授权账号向 SQL 067 账本追加记录。核验逐表权限及 TLS 要求，拒绝全局、继承或代理权限。`verify-scylladb-cutover-execution-mysql-runtime` 可由独立只读账号重查并返回同一裁决。
10. 启写裁决和离线回滚共用 SQL 067 账本的终态槽及目标锁。源端复核失败时回滚整个授权事务。任一终态提交后拒绝进入另一条路径。旧二进制遇到未知终态也必须拒绝离线操作。
11. 使用专用 `MANTIS_EXECUTION_MYSQL_SCYLLA_RUNTIME_DSN`、`TLS_CA_FILE`、`AUTHORITY_SHA256` 和 `FAMILY_SOURCE_BINDING_FILE` 配置 SQL 067 运行时。这些设置使用同一 `MANTIS_EXECUTION_MYSQL_SCYLLA_RUNTIME_` 前缀。API 和 Worker 分别使用裁决指定的账号。绑定文件使用私有权限，包含原生归档位置、源库回执摘要及审核账号名。常规 MySQL 启动继续检查离线迁移标记。
12. 进程启动须独立重核不可逆的源停写凭证和两套冻结 MySQL。每次建立目标 MySQL 连接时，通过 TLS 验证服务端，并核对物理库身份、终态裁决、账号及逐表权限。重启继续依据不可变裁决，保留首次恢复后正常写入的状态。
13. 验收两个真实服务进程。核对迁回的原历史、Run ID、派发与审批证据，再执行新派发和 Runner 结算。重启后复核新旧记录。行为验收、精确回滚、整仓覆盖率及物理容量均需最终提交的证据。

首轮双库夹具复制 `run_logs` 时直接写入了 MySQL 自动生成列，数据库返回 3105。测试没有进入 SQL 067 写入，已按原制品核对资源清理。修订夹具复制原可写字段并由 MySQL 从 `payload` 重新生成日志级别与遥测来源。随后从同一提交并行验收原历史保护回滚和目标启写后的真实进程。 [首轮回执](https://github.com/bingocatlion/agent-task/actions/runs/52277682074/job/161670423135) · [复验运行](https://github.com/bingocatlion/agent-task/actions/runs/52282376327)

`71c8e3fe` 的双库回滚专项通过 31 项证据，确认两套历史合并、漂移拒绝、精确重放及回滚后原行仍在。配对启写试验确认联合历史及独立裁决，停在真实服务验收阶段。Platform 已登记原生回归、回滚和真实进程三项。相同提交的 ARM64 覆盖制品须绑定各自的通过结果与三套 MySQL 容器和 ScyllaDB 资源清理。 [认证双库验收回执](mantis-combined-mysql-predecessor-52282376327-receipt.json) · [CI 矩阵复验](https://github.com/bingocatlion/agent-task/actions/runs/52287755516)

`94e62e06` 的隔离 TLS MySQL 验收已核对 Worker 的检查点租约、分块写入和释放。API 账号不能写入，重开后可读回相同字节。原历史 Run 不能取得新租约。接管验收还须以真实 API、Worker 和 Runner 完成新派发、审批、清理及重启。新版专项已启动。 [权限回执](mantis-sql067-checkpoint-52299605480-receipt.json) · [真实进程复验](https://github.com/bingocatlion/agent-task/actions/runs/52302434931)

### 4.1 与 4.2 固定执行配置的 MCP 路由

当前候选把 MongoDB 和 ScyllaDB 的 MCP 定义列表、保存、删除、批量导入与附件接到原有 HTTP 路由。列表按项目成员与个人归属裁剪，原有脱敏继续适用。删除在各后端同时核对已授权的定义快照。固定执行 MCP 的市场入口、Runner 工具运行与 Agent 网关仍按各自的能力范围推进。MongoDB 7.0.34 单成员副本集通过 2.96 秒，ScyllaDB 2025.1.17 单节点开发库通过 7.30 秒。两套真实 HTTP 用例覆盖项目、个人与平台配置，核对脱敏、批量导入回滚、附件字节、跨项目拒绝及陈旧快照删除。旧 SQL HTTP 的六项 MCP 竞态回归通过。实际工具执行仍按各自的能力范围验收。 [MCP 双后端真库回执](mantis-mcp-compound-configuration-live-verification-receipt.json)。

候选 `45acc592` 把市场浏览、项目安装与自定义 MCP 接到相同的 MongoDB、ScyllaDB 存储。真实 HTTP 验证两次并发安装只创建一条配置，另一次返回 409。已有的外项目同名配置不被覆盖，只读成员和项目外账号被拒绝安装。个人配置由当前账号持有，公开响应继续脱敏。13 项 Go race 测试通过，无跳过，两个测试容器均已清理。逐文件核对后合入 `bdcca053`。现有 Rust SDK 路由生成与前端检查通过。Runner 中的实际 MCP 工具执行仍按阶段验收。 [市场与自定义安装回执](mantis-mcp-compound-configuration-live-verification-receipt.json)。

### 2.1 Hub 通知入队与回执存储接口

入队与回执查询由 HTTP 层通过 `notificationstore.HubNotices` 调用。普通部署将通知存储和项目授权绑定在同一主库，固定执行后端继续沿用现有通知工作进程门禁。原 MySQL 入队事务与回执重放沿用现有仓储实现。

独立原生 MySQL 8.4.13 复跑之前跳过的锁竞争用例。机器人配置被锁时，已接受通知依然读回同一投递 ID、状态和原时间。同键篡改被拒，新事件仍等待配置锁，已删除配置无法重放旧回执。事务提交、回滚、提交后取消和两套 SQLite 的授权隔离均通过。仓储与 HTTP 共四项 Go race 回归通过，无跳过，临时 MySQL 正常关闭。2.1 的其余存储接口继续验收。 [Hub 通知真库回执](hub-notice-storage-verification-receipt.json)。

### 2.1 Runner 遥测的需求与任务归属

运行日志和遥测通过选定的需求存储读取历史任务关系。已记录的运行项目和任务字段优先。旧运行通过 Run ID 索引补齐最近任务，核对需求项目后再写入遥测上下文。MySQL 在排序前按字节排除仅大小写或空格不同的标识。个人工作区和不一致的项目关系保持原作用域。

双独立 SQLite 的 Worker 回执摄取验证遥测与日志均写入选定运行库，保留原项目、任务与需求编号，并覆盖共享工作流及同 ID 主库记录。三项引擎测试和 SQLite 需求存储合同通过竞态检测。独立 PostgreSQL 16.15 以 `verify-full` TLS 和发布目录 v6，用独立运行账号通过相同的四项合同。MySQL 8.4.13 arm64 使用发布目录 v3，也通过四项竞态合同。两套隔离实例均已清理。

### 2.1 平台 Runner 准入设置

普通执行 API 和 Engine 通过所选准入仓储查询运行名额与特权沙箱设置。修改名额沿用对应 SQL 库的队列锁和事务。项目或个人 Runner 自有设置继续从所属 Runner 记录读取。

两套独立 SQLite 库分开保存主库与执行库的数据。HTTP 验证默认设置、负载和管理员保存都使用所选执行库，自动分配依据同一执行库的名额，并将运行写入该库。六项定向测试通过，覆盖无限额、权限和跨项目并发预留。2.1 按完整存储接口清单继续验收。

### 2.1 共享工作流指标的项目范围

`/api/workflow-metrics` 通过选定运行仓储读取，并在汇总前限定获准项目。双项目共享同一工作流时，各项目成员只读到自己的运行计数、Token 和最近运行。没有项目授权的读者拿到零个运行样本，已从目录删除的工作流仍保留获准项目的历史统计。普通 `/api/analytics` 通过注入的原 SQL 读取器提供现有结果。

候选 `0c798bf2` 的 HTTP 与 SQL 仓储定向复验通过七项。首轮关闭仓库的测试在 Cookie 查询时提前返回 401。夹具改为在关闭前验证签名 Cookie，随后验证已认证用户遇到写入失败时仍返回 500。固定后端接入和 MySQL、PostgreSQL 独立实库复验按 2.1 继续推进。 [范围复验回执](workflow-metrics-project-scope-verification-receipt.json)。

MongoDB 固定执行入口已接通同一报表。报表先按项目查询，在同一个快照按批读取运行和节点，缺失投影或损坏目录时拒绝输出部分数据。独立副本集验证 253 条运行都进入统计，保留运行耗时、节点重试及最近样本；共享目录也不会泄露其他项目的执行记录，已删除工作流的原项目历史可以读取。首次测试夹具使共享 LOOP 继续使用私有沙箱，被产品规则拒绝。改用自动沙箱后复验通过 3 项顶层及 1 项子用例，无跳过，已合入 `06d18c24`。 [MongoDB 工作流指标回执](mongodb-workflow-metrics-verification-receipt.json)。

### 2.1 原生需求回迁 Worker 复验

`86613a51` 的真实 MySQL 和 MongoDB 回迁授权专项通过。独立验证读取原 Worker 心跳和此 Worker 身份提交的业务写入。受保护的交接日志拒绝修改，源仍处于停写围栏下。已核对六个阶段、Worker 正常退出和夹具清理。该回执绑定本次专项提交，集成提交仍需通过同一检查。 [回迁授权回执](mantis-mongodb-native-issue-authorize-52448815455-receipt.json)

### 2.1 协作群和空间的关系库选型

`8d969cf2` 将取消共享和版本恢复时的任务引用核对接到选定调度库。双 SQLite 的三项 HTTP 回归通过。旧实现允许解除仍被引用的角色。修复后选定库的引用返回 409，主库同 ID 的引用也不会误拦截。 [专项回执](mantis-shared-schedule-guard-52470264334-receipt.json) [CI](https://github.com/bingocatlion/agent-task/actions/runs/52470264334)

`fde28caa` 补齐主库项目的协作目录隔离。资产、LOOP 或沙箱来自另一库时，群与空间接口返回 503 并保留原消息。SQLite、MySQL 8.4.13 和 PostgreSQL 16.15 的 15 项专项全部通过。已核对 PostgreSQL 五种角色的证书验证及夹具清理。 [三库回执](mantis-primary-collaboration-52469584373-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52469584373)

`ea2c7fab` 将旧群消息接口的写入与最后活动时间放在选定库的同一事务。SQLite、MySQL 8.4.13 和 PostgreSQL 16.15 的专项共五项通过。实际 HTTP 回归核对时间写入失败后整笔回滚，成功重试只留一条消息，空间时间线可读回。[三库回执](mantis-room-timeline-52465170505-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52465170505)

`d12c20ca` 的 MySQL 8.4.13 专项通过 48 项既有仓储、19 项应用仓储、14 项 HTTP 和四项引擎契约。独立旧库夹具覆盖机器人字符集、助手会话并发、沙箱编号分配和技能正文迁移。已核对四项通过及夹具清理。[MySQL 回执](mantis-legacy-mysql-52460774380-receipt.json) [兼容性 CI](https://github.com/bingocatlion/agent-task/actions/runs/52460774380)

`7d353f5a` 补齐回放读取最高尝试号产物和确定性规则的回归。本地 evolution 整包通过 49 项。以 `b7c3d215` 的正式覆盖明细对照不变源码，断言模块新增 33 条语句命中。整仓覆盖率以同提交 Platform 汇总为准。

`9ac7219d` 将协作群和空间接到同一关系库。项目权限、成员资料、需求、运行投影、消息和产物使用选定数据库。混合账号、令牌或执行存储配置会返回 503。SQLite、MySQL 8.4.13 和 PostgreSQL 16.15 专项通过 15 项。已核对同 ID 隔离、五种 PostgreSQL 角色的证书验证和夹具清理。 [隔离回执](mantis-collaboration-52456233689-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52456233689)

`c0be45a0` 将空间建需求、会话关联和里程碑放在同一事务。三个关系库均核对两连接并发建单、只读成员拒绝和失败后重试。里程碑写入冲突时，需求与会话改动一起回滚。独立 HTTP 夹具复现末笔写入失败，成功重试只留下一个需求和一条里程碑。 [事务回执](mantis-collaboration-52458349576-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/52458349576)

`86613a51` 的 ScyllaDB 原生回迁三项专项通过。已核对真实运行进程、旧版和历史报表、回滚及夹具清理。 [专项回执](mantis-scylla-native-return-52448815693-receipt.json) [回迁 CI](https://github.com/bingocatlion/agent-task/actions/runs/52448815693)

### 2.1 Git SSH 密钥、Runner 凭据和后台澄清

`b71872ed` 的普通执行准备、Runner 领单、工作区和澄清分析从选定账号读取个人凭据。默认未显式替换账号仓储时继续使用当前关系库的凭据。仅提供身份的适配器不提供个人模型或 Git 凭据。后台机器人按登录名核对原发起者，身份失效时停止分析。

同一候选的 MySQL 真库通过五个个人 Git 场景、四个澄清场景和旧版执行引擎合同。PostgreSQL 的 24 项连续性及 47 个子场景均通过。已独立核对四份归档摘要、TLS 绑定和夹具清理。 [MySQL 回执](mantis-mysql-application-52450253816-receipt.json) [PostgreSQL 回执](mantis-relational-continuity-52450254424-receipt.json)

### 2.1 个人 Git HTTPS 凭据和授权的选定账号

修订 `be6d18d5` 将个人 Git HTTPS 凭据和工作区凭据绑定到选定关系库。GitHub 设备授权登记登录身份，异步授权完成后复核同一账户。工蜂回调在事务内验证登录身份并更新授权字段，保留其他模型配置。授权升级前发出的工蜂请求需重新授权。

Linux MySQL 8.4.13 与 PostgreSQL 16.15 通过四个个人凭据场景。核对了四份 CI 归档、测试清单、五个 PostgreSQL 角色的证书验证和夹具清理。阶段 2.1 仍需完整验收。 [MySQL 回执](mantis-mysql-application-52443242688-receipt.json) [PostgreSQL 回执](mantis-relational-continuity-52443242906-receipt.json)

### 2.1 关系数据库共享接口复验

候选 9e7eb06d 在独立 SQLite、MySQL 8.4.13 和 PostgreSQL 16.15 上复跑同一组项目、工作流和助理定时任务的存储合同。三个引擎均验证项目成员并发更新、工作流发布和恢复、失败事务回滚、项目通知设置及助理定时任务。MySQL 另验证通知在配置行锁期间重放原回执、重试串行化、两套仓储的并发准入和队列顺序。

仓储 12 项、SQLite HTTP 2 项通过竞态检测，无跳过。HTTP 复验覆盖选定库读取、历史项目归属、范围隔离和读取故障时返回 503。两套独立实库均已正常清理。完整领域存储合同和目标部署容量继续按 2.1 与 4.3 验收。 [三库共享接口回执](relational-storage-contract-9e7eb06d-verification-receipt.json)。

### 2.1 进化预算的选定存储

候选 1c8fdf64 让进化预算配置、两个回放用量窗口和后台预算检查使用所选执行存储。预算写入按选定项目权限校验。混合概览仍同时检查原库和选定库的读取权限。选定用量库不可用时，HTTP 返回 503 并阻断写入，后台暂停预算相关执行。

两个独立 SQLite 库的真实 HTTP 回归与既有进化测试共四项通过竞态检测，覆盖权限拒绝、原库与选定库隔离、用量过滤、故障处理、预算休眠唤醒及回滚。SOP 策略和作业数据继续使用原库。预算写入沿用原归档校验，事务内成员复核仍属于后续权限工作。 [实库回执](evolution-budget-storage-verification-receipt.json)。

候选 `c592548b` 在所选项目数据库的预算事务内锁定项目并重新读取当前成员角色。HTTP 专项验证预检后被降为只读的维护者无法写入，归档项目也拒绝修改原预算。SQLite、MySQL 8.4.13 与 TLS PostgreSQL 16 的三个项目存储合同均通过，均执行当前角色与预算归属断言。2.1 仍需完成其余领域接口。 [预算授权三库回执](evolution-budget-storage-verification-receipt.json)。

### 2.1 SOP 检测的选定存储

候选 `ed4016e4` 将 SOP 检测配置、调度扫描、领取、证据和评测结果接到选定执行存储。问题发现写回主库时，在事务中复核当前项目角色。独立首轮竞态测试发现 SOP 监视器早于共享依赖初始化。调整启动顺序后，HTTP、SQLite 与 TLS PostgreSQL 共八项竞态测试通过，无跳过。独立原生 macOS ARM64 MySQL 8.4.13 通过项目存储竞态契约，包括 SOP 检测、成员并发替换和预算权限。候选的 19 个文件逐项核对后合入 `53528b3`。选定运行的回放启动和历史分析指标仍有存储依赖。 [SOP 检测与复测回执](evolution-budget-storage-verification-receipt.json)。

提交 `f8167ddf` 将 SOP 回放启动的工作流、角色和沙箱解析接到选定执行目录。启动使用同一份已验证的工作流定义，节点接力继续按原执行范围核验。HTTP 对比从选定运行库读取节点状态，旧运行的项目归属沿用选定库的需求关联。双库回归验证主库同名记录隔离、跨项目拒绝和运行库故障返回 503。定向 11 项和较广 56 项 Go race 顶层用例通过，无跳过。完整回放调度、监控及历史分析仍待迁移和真库验证。 [回放存储验收回执](evolution-budget-storage-verification-receipt.json)。

提交 `fe25ba07` 将回放样本、监控结算及历史回放指标接到选定的运行快照接口。选定库读取失败会阻止生成部分样本的提案。监控遇到读取故障时保留原验证状态，恢复后按原运行和提案结算。双 SQLite 用现有 mock 执行器跑通从选样、启动到进入提案待审核，期间验证原库同名数据隔离和两种快照读取故障。应用层竞态测试 59 项顶层和 13 项子用例通过，无跳过。存储回归中 27 项顶层和 107 项子用例通过，另有 49 项因真实数据库夹具或故障注入未启用而跳过。选定 MySQL、PostgreSQL、MongoDB 和 ScyllaDB 的回放实库验收仍开放。 [选定运行验收回执](evolution-budget-storage-verification-receipt.json)。

`0cb13a0d` 补齐待审批回放的故障处理。原样本快照暂时不可读时保留实际审批节点及等待时间，避免把存储故障当成审批超时。独立复跑三项竞态用例通过，无跳过，仍能自动通过原运行已通过的审批节点。 [选定运行验收回执](evolution-budget-storage-verification-receipt.json)。

`f941f248` 将相同回放合同加入三库连续性测试。SQLite 发布库、使用独立运行角色与 `verify-full` TLS 的 PostgreSQL 16.15、经旧目录升级后重开的 MySQL 8.4.13 均通过。原库中的同名运行不会成为选定回放证据。三个后端都验证按原 Run 结算、暂时读取不到源或回放时保留状态、恢复后进入审核。全部 2 项顶层和 6 项子用例通过竞态检测，无跳过。MongoDB 和 ScyllaDB 的回放实库验收与 2.1 的其余领域继续开放。 [三库回放验收回执](evolution-budget-storage-verification-receipt.json)。

候选 `4f49253f` 使用正确的 `mantis/cmd/mantis-hub` 二进制完成 ScyllaDB 2025.1.17 真实链路复验。存储层 6 项顶层及 15 项子用例通过，HTTP 二进制链 3 项顶层及 9 项子用例通过，无跳过。覆盖终态审批的批准、拒绝、取消，中间审批，三阶段审批，原 Hub 任务关联、`tasks.md` 回写、Worker 重启和原生 Runner 接力。ScyllaDB 容器、测试和清理退出码均为 0。 [当前原生链回执](scylladb-native-chain-verification-receipt.json)

候选 `c36ca457` 在 MongoDB 7.0.34 单成员副本集直连夹具上通过 7 项执行仓储顶层用例和 2 项 HTTP 顶层用例。覆盖派发重放、并发封存、准入投影、投影重建、批量事务、租约、固定 HTTP 审批、Runner 默认值、团队共享和工作流指标。仓储中两个需要多成员主节点切换的用例因夹具为单成员而跳过，未计入通过。 [MongoDB 仓储日志](../../output/mantis-mongodb-41-real-direct/test.log) · [HTTP 日志](../../output/mantis-mongodb-41-real-direct/httpapi.log)

GitHub Actions 运行 50445873327 在 Ubuntu 三成员 TLS MongoDB 8.0.32 夹具上通过 MongoDB 存储和认证多数派任务。7 项存储合同全部通过，无跳过。主节点切换、错误凭证和证书拒绝、503 存储围栏、恢复读取和派发重放均有回执。该工作流的浏览器和核心并行任务另有失败，不能把整条工作流标成通过，但 MongoDB 两个目标任务均成功。 [MongoDB 存储回执](mongodb-execution-dispatch-receipt.json)

GitHub Actions 运行 50445873327 的 ScyllaDB 存储任务通过。单节点合同和三机架 TLS RF3 合同各有 7 项通过且无跳过。三机架回执确认 3 个成员、3 个机架、RF3、schema agreement 和 TLS。失去多数派时 HTTP 返回 503，恢复后原回执重放和新事件均成功。4.3 的专用服务端 p95 容量和跨物理主机拓扑仍开放。 [ScyllaDB 存储回执](scylladb-execution-rf3-capacity-recovery-receipt.json)

本机隔离三机架 TLS RF3 ScyllaDB 热点容量合同通过。20 个并发 Agent 完成 80 次写入，80 次确认和提交，服务端 p95 为 40.98225 ms，阶段总 p95 为 40.964458 ms，单 Agent 基线 p95 为 14.874583 ms。条件节点批次 143 次全部应用，没有拒绝、不确定批次或同桶重叠。服务端 p95 低于 100 ms 门禁。 [容量日志](../../output/mantis-scylla-capacity-local/hotspot.log)

### 4.4 同提交认证迁移与执行恢复复验

Platform 候选 `83062412186470ac0d0f38e5e4135fff78fe858b` 的九份独立回执均已核对提交、测试结果及夹具清理。SQL 065 覆盖普通 MySQL Run、写后审计、历史导入、独立读回与发布。检查点对账覆盖最终源围栏与日志写入拒绝后的回滚、精确重放、SQL 060 和 SQL 062 读回。原生需求回切验证 Runner HTTP、限定授权、越权拒绝及重启。原生 Worker 接手复现原 Runner 执行并释放 FIFO，检查点返工使用同提交的独立进程。PostgreSQL v2 迁移暂存通过四个测试事件，回切授权及撤销各通过五个事件并取得一份原生 CLI 回执。MongoDB 冻结 Issue v2 在认证双库上验证原归属、生命周期、冻结回放和目标复核。这些托管回执证明对应迁移或恢复场景。整仓发布准入和物理三节点容量继续按原门槛执行。 [认证复验回执](platform-83062412-authenticated-recovery-receipt.json) [Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/51242972723)

### 4.4 MongoDB 已结算父子运行的迁移范围

候选 `2035b418` 在真实 MySQL 和 MongoDB 上核对了现有正向归档边界。夹具构造两层子运行、共享 Runner 工作区与旧版父运行列为空的情况。悬空和出现在其他项目中的子引用均被拒绝。恢复有效父子链并持久冻结源库后，现有 v1 暂存拒绝这组运行，独立连接确认候选库没有留下回执和执行写入。原有的普通派发档案仍可暂存、独立校验和离线重放。 [认证双库作业](https://github.com/bingocatlion/agent-task/actions/runs/51277293920/job/158396124208)

正向移植需增加独立版本的冻结清单及证明。清单保留原 Run ID、父运行和节点身份、当前子尝试与历史尝试、共享工作区身份、原派发键和清理回执。已发布的归档版本及回执格式保持兼容。MongoDB 投影按原身份读取父子链，并把全量子运行纳入暂存、源库断开后的重放检查和候选端篡改检查。反向导出仍需独立核对全部原子运行与工作区关系。验收覆盖别的项目引用、历史尝试、同工作区读取、产物与时间线、独立核验和受控回退。

### 4.2 ScyllaDB 需求历史专项复验

候选 18cb1b86 的专项通过 8 项，原需求双尝试用例失败，夹具清理成功。定位到派发夹具继承了一条没有时间戳的启动事件。e711ae1e 改用带时间戳的排队事件，并核对报表保留事件与脱敏结果。原报表校验保持严格，修订候选 e711ae1e 的九项单节点用例均通过，无跳过，已清理夹具。 [首次回执](scylladb-18cb1b86-native-issue-test-result.json) [专项复验](https://github.com/bingocatlion/agent-task/actions/runs/51247530325) [九项通过回执](scylladb-e711ae1e-native-issue-candidate-receipt.json)

候选 1196f5ff 增加按项目分桶的需求完整性账本。可选数据库升级会离线回填原需求并独立核验数量。新建与移动时先写候选，再发布需求。读取复核范围、原记录版本和删除状态。中断的创建需以同一 ID 重试。公共报表仍等待 MR 与 Insight 的归因。

同一候选的 11 项单节点 ScyllaDB 专项通过，完整清单覆盖普通与历史导入两条升级链。 [专项回执](platform-1196f5ff-domain-and-replay-receipt.json)

已新增可选的冻结 Insight v2 离线导出。它沿用独立批准的冻结归档，校验原范围和两个原始标识，并提供逐条可复算的业务数据摘要。v1 维持原校验。跨来源统计仍需独立的别名授权。

有数据的归档在 MySQL 与 MongoDB 双库通过，并核对真实 CLI 执行 v2 导出和摘要生成。空归档也通过同候选双库复验，附带两项参数与审批校验回执。 [空归档复验](https://github.com/bingocatlion/agent-task/actions/runs/51250117133) [专项回执](platform-1196f5ff-domain-and-replay-receipt.json)

候选 83062412 的 ScyllaDB 首分片完成了全部用例。51 项通过，3 项均失败于专用键空间清理，容器清理成功。3b946b28 对可恢复的 DROP 短故障仅重试一次，并复查键空间消失。回执增加脱敏故障类别。修订后的真库首分片 56 项均通过，清理无异常。新候选真库复验待结果。 [修订分片回执](scylladb-65552eb7-storage-shard-pass-receipt.json) [原分片回执](scylladb-83062412-storage-shard-cleanup-result.json)

Platform 候选 83062412 在 Hub MongoDB 联测中遇到 PostgreSQL 激活锁冲突。用例当时尚未执行篡改检查。65552eb7 只在夹具中重试该错误，仍要求实际失败码与两份并发成功回执匹配。65552eb7 已通过两套三成员 Hub 联测，各七项。 [原失败作业](https://github.com/bingocatlion/agent-task/actions/runs/51242972723/job/158283627611) [整仓复验](https://github.com/bingocatlion/agent-task/actions/runs/51250212335)

旧制品的两轮物理测试中，第一轮 12 项达到或超过 150 ms，均触发 Runner 版本变化重读。第二轮有 13 项，其中 12 项触发重读。候选 65552eb7 将更新后的 Runner 快照用于下一轮派发授权检查。每轮仍重新校验项目、账户和 Runner 版本，关闭阶段读取完整 Runner 投影。四项授权竞态和匹配制品的三机对照均已通过。 [逐请求统计](scylladb-physical-dispatch-retry-tail-receipt.json) [授权竞态与对照制品](https://github.com/bingocatlion/agent-task/actions/runs/51250297812) [物理容量和恢复](scylladb-65552eb7-physical-capacity-and-recovery-receipt.json)

候选 a73883d8 加入项目级原生执行证据读取。它复核需求清单、权限和执行版本。证据不完整或超出单次核验范围时，整次读取失败。MR 与 Insight 的交付归因仍待补齐。ScyllaDB 单节点专项通过 12 项，无跳过，已清理夹具。 [项目证据回执](scylladb-a73883d8-native-project-evidence-receipt.json)

候选 a73883d8 在同一 MongoDB 派发事务复用已加锁的项目权限记录。三个兼容请求最多少写两次项目锁。每项仍复核写权限，每次新派发仍校验 Runner 会话。事务重试重新读取原权限。MongoDB 单成员专项通过三项，覆盖权限撤销、混合重放和事务回滚。 [专项回执](mongodb-a73883d8-fixed-dispatch-fence-receipt.json) [容量制品](https://github.com/bingocatlion/agent-task/actions/runs/51253214086)

原生 Issue 反向迁移授权在候选 65552eb7 首次复验失败。添加脱敏定位后，6a9827c2 的专项通过，并取得真实 Worker 授权回执。 [双库复验回执](mongodb-65552eb7-6a9827c2-authorization-rechecks.json)

候选 d0f94678 加入 ScyllaDB Insight 来源登记。凭据仅存摘要，撤销后保留来源历史。两种目录迁移均通过，单节点专项合计 13 项，无跳过。 [来源登记回执](scylladb-d0f94678-insight-source-registry-receipt.json)

候选 848ebd2e 在同一来源分区写入执行事实和两个幂等凭据。写入同步核验撤销状态和数据库时间。两种迁移路径与原 HTTP 校验已通过 CI。项目级计数、分页与公开上报仍待完成。 [执行写入回执](scylladb-848ebd2e-insight-execution-write-receipt.json)

### 4.3 新派发容量与故障恢复复验

候选 65552eb7 通过三台物理 ScyllaDB RF3 对照。两轮新建派发 p95 为 116.978 和 127.734 ms，p99 为 119.909 和 130.603 ms。四轮 400 项原运行均由真实 Runner 结算。故障恢复读回并结算 201 项，原节点身份和 Writer 进程一致。测试令牌已撤销，三机夹具已清理。 [容量和恢复回执](scylladb-65552eb7-physical-capacity-and-recovery-receipt.json)

候选 d0f94678 同次 Go 汇总为 83.1262%，覆盖 130,317 / 156,770 条语句。距 84.8% 门槛差 2,624 条。 [同次覆盖回执](platform-d0f94678-go-coverage-83-1262-receipt.json)

### 原生执行 Runner 工作区接力与返工

ScyllaDB 在单节点真库通过连续脚本接力、审批驳回返工和清理后释放执行槽。三项各核对 Execution 与 Runner 的四份进程计数，返工覆盖实际原生拒绝处理器，临时夹具全部清理。相对 554ec628 的整仓基线，ScyllaDB 专项新增 22 条覆盖语句，与 MongoDB 网页专项去重后合计新增 49 条。整仓同提交汇总与物理三节点验收继续开放。 [真库复验](https://github.com/bingocatlion/agent-task/actions/runs/51901074523/job/160464454209) [专项回执](mantis-scylladb-workspace-continuity-51901074523-receipt.json)


### 4.2 ScyllaDB LOOP 删除与新引用互斥

已接入的只读查询遍历恢复索引中的有效月份与分片，并从运行权威记录重新核对项目、原时间和状态。它包含排队 Run。普通运行列表的 250 项上限继续用于展示。需求引用按全局索引逐页回读权威记录，覆盖主 LOOP 和次级绑定，只返回未关闭需求的编号。已增加覆盖窗口之外和跨项目绑定的真库回归。

删除的判定不能由跨分区的先读后写单独承担。ScyllaDB 的流程头、派发命令和需求分别位于不同分区。写入阶段按现有工作流代次引入可审计的分片门闩。每条会增加引用的命令使用原请求标识取得持久预留，与所选分片的开放状态在同一分区条件提交。正常派发重放继续读已有收据。待发布预留覆盖固定与自动派发、已有支持的子流程、日历、需求新绑定和重开。发布或拒绝有确定结果后才能释放预留。连接丢失时按原命令核对，超时后的未知提交需保留预留。

删除操作先以已授权版本和原操作 ID 进入冻结阶段，关闭该代次的全部分片。旧代次的命令无法在关闭的分片重新取得预留。确认没有待核对的写入后，才执行完整的 Run 和需求引用查询。有活动引用时，返回冲突并由同一删除操作恢复开放状态。全部无引用时，在工作流权威分区用条件写记录删除与操作终态，保留历史快照。崩溃恢复重用原操作和代次。目录升级与新旧 Writer 切换完成前，HTTP 删除保持关闭。

写入点和可核对的终态按以下路径落实。正常的编辑与重放继续复用原命令。

| 新引用写入点 | 持久预留与恢复依据 |
| --- | --- |
| 普通派发、固定 Runner 派发和项目自动队列 | 已在 `reserveAuthorizedCommandOnce` 的 Run 条件写入前取得预留，按项目、派发键和预期写入版本定位原命令。已有命令的精确重放直接回查原记录。冻结恢复只能条件封存预留对应的版本，已发布的原 Run 继续参与冲突检查。经需求触发的定时派发沿用下列需求回执路径。 |
| 需求与日历派发、已支持的子流程 | 需求工作流发布经过 `beginIssueDispatch` 和 `publishIssueDispatch`。恢复操作同时核对需求派发回执与原 Run。仅看到未发布的 Run 行不足以释放预留。子流程按自己的原节点执行键及可见运行记录核对。 |
| 新建、更改、转移或重开需求绑定 | `writeIssue` 负责普通保存及附件初建，`commitIssueClosure` 负责重开。只为新增有效绑定取得预留，项目转移按新的引用范围校验。原需求分区的代次、版本和操作 ID 用来确认写入已发生或已被拒绝。 |
| 导入及回切 | 部署期只有经审计的受控导入可在停写窗口生成权威记录。启用删除前，完成引用索引回填和校验，撤销旧 Writer 凭证或通过审计后的存储代次拒绝旧 Writer。 |

同一代次的关闭与恢复开放使用递增的冻结操作序号。更新分片时同时核对该序号，防止上一轮延迟重试关闭已重新开放的分片。读不到命令不能证明写入没有生效。无法凭原回执确认时保持该项预留，由相应命令的恢复流程核对或封存，再继续删除。跨项目引用参与冲突判定，用户只看到当前项目的需求编号。

分片实现按工作流 ID、代次和命令键散列到 64 个分区。每个分区一条开放状态，另外保留命令回执和待确认索引。预留在同一个分区的条件批次核对开放序号、写命令回执并加入待确认索引。确认原权威记录已发布或已封存后，条件批次更新回执并移出待确认索引。已确认的旧请求保留原结果，后续删除检查只读待确认索引。同一个冻结操作才能恢复开放，重新冻结需要新的操作 ID。初始化只能写缺失的分片状态。

分片表作为单独的审计迁移追加到现有 Native MR Tracker 目录，已安装目录继续识别此前能力。内部协调器已把工作流代次、已授权修订、项目、共享状态和原操作 ID 写入工作流权威分区。冻结状态与编辑、发布及通用模板导入在同一个分区条件提交，普通读和历史读沿用原行键。每个删除凭据还记录冻结前的偶数序号，全部分片都会通过同一次操作推进至对应的冻结序号。重启可以继续关闭剩余分片，旧操作无法关闭后来重新开放的分片。

待确认写入保留原冻结凭据，恢复过程在认定排空前不会发出删除。排空后重新读取运行及需求引用。有引用时先持久记录中止，再恢复分片；没有引用时在工作流权威分区同时写入删除标记、最后修订快照和终态回执。终态回执可以在同 ID 工作流重建后按旧凭据读取。普通、固定 Runner 和项目自动派发已在内部 v39 目录接入。恢复时逐项读取冻结分片的 Run 预留。已写入的原命令可直接结算预留。缺少写入结果时，恢复仅能条件封存原命令的那个写入版本。若原写入先完成，按原 Run 判断是否阻止删除。未使用过的分片只可初始化为零序号，不能重新开放以前已冻结的代次。子流程挂接预留已接入内部目录。生产 Runner、部署升级及 HTTP 删除仍需接入。64 分片与实际写入路径仍需随最终候选完成容量复验。

需求新增绑定、转移和重开已使用原需求分区中的操作回执辨别未提交写入。项目未安装默认 LOOP 时仍可创建普通需求，系统将初始绑定留空。显式选择不存在的 LOOP 会被拒绝。一次保存或重开使用一个操作 ID，并为新增的每个 LOOP 引用预留。需求头更新和已写入回执在同一条件批次提交。冻结恢复可以对相同操作 ID 条件写入拒绝回执，迟到的需求写入因此无法通过同一条件。该拒绝只封存本次修改，需求与后续修改的权限保持独立。需求与日历派发已接入。未提交时只封存原预留操作。需求已预留但尚未进入可执行状态时，冻结恢复使用原有同分区条件写拒绝操作。已进入可执行状态时核对原 Run，补齐原需求发布，再结算引用。日历恢复还核对原发生项和日历授权版本。日历完成操作继续校验当前租约。若冻结时已登记日历授权而原需求尚未进入可执行状态，需求拒绝回执允许日历以不符合执行条件结算。不同终态原因不能覆盖原回执。

ScyllaDB 的固定 Runner 生命周期目前未实现 `runstore.ChildLifecycle`。执行引擎据此拒绝含子 LOOP 的 ScyllaDB 派发。MongoDB 在事务中挂接子 Run 的实现提供行为对照。ScyllaDB 现有 `mantis_execution_run_commands` 以单个派发命令为分区，父节点与独立子 Run 分别写入时无法满足一次条件提交的要求。

ScyllaDB 子流程沿用根 Run 的租约与工作区。新一版存储目录将有子流程的 Run 家族集中到根 Run 分区，分区内分别记录根与子 Run 的运行状态、节点执行轮次及挂接回执。启动前核对根租约代次、父节点的当前轮次、祖先链、目标工作流修订、项目和 Runner。父节点的挂接、子 Run 初始状态及原命令回执在一个条件批次发布。子 ID 查询使用可重建索引，命中后再核对根分区中的挂接。Runner 任务、审批及产物继续保留独立投影，并以根代次与实际挂接验证写入权限。

内部运行家族目录在工作流引用目录之后追加一张权威表。每个根 Run 的控制行保存家族版本与执行租约，根和子 Run 各存图快照，挂接回执按原节点轮次产生的子 Run ID 持久保存。每次家族修改校验所读家族版本，避免祖先被断开后依据旧快照继续写入。已有运行图存储仅在家族目录中接受与节点轮次一致的子 Run ID。其他图写入继续沿用已有规则。

子流程先登记可重建索引，再在目标工作流代次上取得预留。按子 Run ID 读取时，在同一项目的根分区复核发布回执和原父节点身份。冻结时，活动子 Run 使删除操作中止。历史子 Run 保留自己的发布回执。挂接已提交时保留活动引用供删除复查。挂接尚未提交时在同一根分区封存原尝试，下一轮次可独立执行。部署时先审计目录和索引，再启用子流程与删除入口。真库覆盖两层子流程的接手、旧租约写入拒绝、原审批与产物，以及删除和挂接同时发生时的两个提交顺序。单根运行的派发与续跑继续使用已有路径，并与新目录一起做性能对照。

接入 Runner 时，先在家族分区用当前租约、子节点轮次和任务内容摘要记录任务授权。Runner 队列只保存可重建的候选项。领单时仍在原家族分区核对挂接、租约及任务身份并提交领取回执，避免在挂接被移除后仅凭旧队列项开始执行。Runner 回传与审批须把原节点轮次、租约代次及该回执带回同一权威分区，持久库才能接收结果。家族存储专项先核对挂接与租约，真实 Runner 验收需覆盖队列、领取、审批和回传。

内部 v42 的第一段 Runner 执行协议使用冻结图生成工作目录、脚本、产物声明和任务摘要，目前覆盖无需检出仓库的 shell 节点。授权绑定项目、Runner、原根 Run、活动挂接、当前节点轮次及家族租约代次。领取时以已认证的 Runner 身份重新核对这些坐标；领取回执与家族版本在同一条件批次提交。相同领取操作可在当前授权下重放。接手后未领取任务可用原任务 ID 重新登记，旧候选立即失效。已领取任务须由接手者先核对实际 Runner 尝试及其结果。默认 Runner 队列拒绝此类任务 ID。

内部 v42 在领取回执行保存独立 Runner 截止时间。开始、续租和结果结算同时按 ScyllaDB 时间校验根 Worker 租约与 Runner 租约，且继续验证当前挂接和节点轮次。开始回执保留原时间。Runner 在准备工作区时可续租并报告准备失败。心跳带上一次截止时间，重试只返回原续租结果。成功结果必须在开始后提交，并带退出码和合法工作区标识。已提交报告经原领取凭据可精确确认，修改后的迟到结果被拒绝。新 Worker 可通过同一节点轮次从根分区恢复报告，原 Runner 和工作区记录保持可追溯。Runner 仍用子 Run 标识上报任务与产物，冻结调用参数另带根工作区所有者以复用根目录和工作区锁。子脚本独占该工作区锁，并为当前任务创建可单独释放的沙箱。声明产物的校验、节点状态投影与审批仍在正式接入范围。

内置固定执行 API 已接入独立的家族任务协议。暂存任务时，在根分区的条件批次同时登记待领取坐标。扫描从当前 Runner 的原有执行槽定位家族，再核对活跃租约、挂接和任务轮次。待领取响应只有原根 Run、任务 ID 和租约代次。Runner 后续提交原操作 ID，服务端将其绑定当前已授权的 Runner 会话和原任务。跨 API 连接重试可恢复同一领取、开始和终态回执。领取会移除待领取坐标，普通 Runner 轮询仍使用原任务队列。家族路由支持进度查询、续租、日志、产物写入和完成回报。Runner 主循环会在原轮询声明家族协议能力。主轮询只返回可领取坐标，Runner 再用原操作 ID 领取，同一进程下一轮可继续重试未确认的领取。任务开始后持续使用返回的 Runner 截止时间续租，在相同作用域上报日志和产物。日志以任务 ID 和序列持久化，写入时同时检查家族代次及 Runner 截止时间，相同日志批次可重试，终态拒绝追加。原完成响应未返回时只重试原结果。公开派发入口、真实 Runner 重启后的继续执行、人工审批决策及 Hub 回写仍需闭环。

候选实现将含子 LOOP 的原生固定派发纳入首个 Worker 授权。Runner 通过注册申报家族任务能力，派发与首个授权分别读取当前注册信息。Worker 沿用原派发键、原执行槽及首个授权建立根家族，在家族分区逐节点结算 shell、子 LOOP 和审批等待。Runner 领取后尚未开始便失去租约时，按同一节点推进轮次并重新暂存。开始后失去租约且没有终态报告时，保留原尝试并记为执行结果未确认，避免自动重复脚本。家族接手与 Runner 领取各自使用数据库时钟，拒绝旧尝试在新轮次开始。父流程在子审批等待期间持续持有原执行槽，后续节点保持等待。

固定执行接口以家族分区读取根与子 Run，并以原根派发和挂接回执核对审批范围。审批要求当前项目写权限和原节点的等待状态、轮次及返工次数。一个家族条件提交同时写入决定、审计事件及不可变产物引用，落选的暂存内容不对外可读。人工决定不依赖活跃 Worker 租约。批准后新 Worker 沿用原子 Run 和父流程继续；无返工目标的拒绝朝原父流程传播失败。当前项目授权在提交前复核，审批和项目权限分属不同的权威分区。正式验收还需将真实浏览器、Runner、清理凭证和 Hub 原任务连成一条链路。

家族终态先核对根分区中的子流程及历史 Runner 领取，仍可能执行的尝试会阻止清理。已有工作区的家族向原 Runner 发布可恢复清理任务，绑定原执行槽、工作区标识及清理代次。校验 Runner 原任务与持久清理凭证后，根分区保存允许释放的回执。队列分区按同一操作释放原执行槽，Worker 再从队列待确认列表补齐根分区的释放状态。Hub 结算查询同时核对终态图、根分区确认与原队列回执。只有从未领取脚本且没有工作区标识的家族可直接释放。已领取且没有可信工作区证据的家族保留执行槽，等待恢复。

已审计至 v42 的 ScyllaDB 在正式固定 Runner 派发入口接受含子 LOOP 的受支持流程。发布的父流程和子流程在创建前检查项目可见性、原生沙箱以及支持的节点和连线。v42 从已完成 Native MR Tracker 的目录离线升级，可用 make mantis-execution-db-upgrade-scylladb-run-family 执行，服务启动继续核对已应用版本和审计记录。独立进程验收以真实 Hub 任务派发，验证子流程审批、保留 Runner 注册会话的重启、原工作区清理凭证、执行槽释放以及任务清单回写。根 Run 的取消先在家族版本上落库，后续派发、领单、启动和审批会复核该版本。原 Runner 停止后可提交绑定原领取与工作区的回执，即使 Worker 已更换或 Runner 原租约已失效。新 Worker 逐级终结子流程，核对清理凭证后才释放原名额。Hub 此时才将原任务转为阻塞，任务清单维持原勾选状态。项目自动分配复用原队列，核验 Runner 会话、项目共享、家族任务能力和可恢复清理后才占用名额。自动派发和工作台直接派发沿用原 Run 与队列顺序。原命令转交后可按封存的授权证据退役自动队列投影，已固定的工作区和执行槽由家族继续持有。已用两个真实 Runner 进程验证第一台占满由第二台执行、独立 Worker 和 Runner 重启、审批与 Hub 原任务回写。真实浏览器和最终发行制品继续验收。

正式接入时，Runner 队列索引只投影任务坐标和摘要。HTTP 领取操作要绑定 Runner 会话并在请求重试中沿用同一个 ID，使响应丢失后仍可恢复原领取回执。开始、续租、超时取消、结果与审批回写需要校验该领取及当前节点轮次，并在根分区结算；先处理已领取任务的恢复，再启用真实派发。集成验收覆盖领取响应丢失、领取后进程退出，以及旧代次迟到的心跳和结果。

ScyllaDB Worker 通过 `scyllaworker.Service` 持有 Runner 执行槽和首个 Worker 授权。包含子流程的根 Run 在首次派发时固定执行路径，沿用原派发键、执行槽与 Worker 授权。普通命令进入家族执行前，在原命令分区留下不可逆的权威转交回执，并拒绝此后旧路径的执行写入。家族分区只接受对应这份回执的唯一初始租约。转交中断后按原回执补齐家族根节点，家族开始接收写入前旧路径保持封存。派发和排队查询继续由原命令确认，执行状态、续租、接手和结算读写由家族分区确认。内部目录已验证原命令交接落库后进程中断的窗口、独立调用者并发恢复，以及恢复后沿用同一个执行槽和原租约截止时间。默认 Worker 可根据原命令的转交状态恢复已交接的 Run。Runner 队列派发、真实领单与审批继续接入。部署验收须覆盖转交前后中断，并核对执行槽未重复占用或提前释放。

生产 Worker 在扫描已占用的 Runner 槽时，可认领已经转交的运行家族。它先用原始回执复核槽位，处理尚未确认的队列投影，再按数据库时钟接手续租。首个成功的 Runner 报告绑定根工作区标识。后续任务必须报告同一工作区。提交产物时先核对当前 Runner 领取凭据和冻结路径，再以原子 Run 及任务轮次暂存内容。Worker 对照产物声明读取不可变内容清单，在一次根分区条件提交中写节点状态、事件、产物和消费修订。重复扫描沿用原回执，结果仍归属原子 Run 和节点轮次。根 Run 读接口返回转交后的图，不暴露 Worker 租约。已转交的 Run 保留原执行槽，直到后续家族结算和工作区清理完成。

真库验收需核对关闭分片前后的并发新引用、少数派期间的未知提交、恢复后的原请求回查、重删、重建同 ID 的新代次和历史回执。容量复验仍使用最终 Linux 归档与现有三节点门槛。

### 4.3 Windows 单机三容器正式验收

本轮使用 Windows Docker Desktop 的 Linux 引擎。两个数据库分别配置三个独立容器、卷及成员身份，保留四轮容量、真实 Runner 结算、降级、多数派拒绝、恢复和清理门槛。正式回执单列单宿主机拓扑。 [验收要求](windows-single-host-rf3-acceptance.md)
