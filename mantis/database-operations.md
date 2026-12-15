# Mantis Hub 数据库运维手册

## 部署与角色

| 环境 | 数据库和部署 | 证据边界 |
| --- | --- | --- |
| 单机 | Tauri 随包启动 Hub 和本机 SQLite。默认在用户数据目录读写，升级时自动审计 SQL。SQLite 文件、图谱目录、配置与密钥由运行用户控制。 | 已验收本机安装启动、备份恢复和单项目容量。 |
| 团队 | Hub 和 PostgreSQL 分别部署。相同租户的 Hub 实例使用同一数据库、租户值与权威内容密钥配置。为图谱配置所有节点可见的受控共享目录。 | 隔离 TLS 真库、独立角色和同机容量门槛已通过。双主机写入均成功，两台 Hub 通过共享 SMB 图谱读写及备份恢复。实际网络容量继续由 OpenSpec 5.5 跟踪。 |
| 数据库扩展 | MongoDB 与 ScyllaDB 使用独立适配和发布门禁。 | 真实拓扑及负载验收列在 OpenSpec 6、7 和 8.6。 |

团队安装和发布使用独立的数据库 schema Owner、运行角色与只读备份角色。数据库连接使用 TLS `verify-full`。在[安装指南](README.md#分离数据库角色)按顺序执行 `init`、应用随包的 `deploy/postgres/roles.sql`、以运行角色启动 `audit` 模式。为各 Hub 设置可区分的 `MANTIS_INSTANCE_ID`。将团队 HTTP 入口置于 TLS 反向代理后。检查每个节点的项目查询和 SSE 重连。

SQLite 安装和升级使用 `make mantis-install` 或 `make mantis-db-upgrade`。团队发布使用数据库 Owner 执行迁移。源码构建可用 `make mantis-db-status MANTIS_DB_DRIVER=<driver>` 核对当前版本、目标版本和 SQL 账本。解包部署从安装目录执行 `./mantis-hub db-status -driver postgres`。启动日志记录 SQL 版本、校验和、批次与阶段。账本异常、未完成阶段和新于二进制的数据库版本会阻止启动。保留迁移前的备份，按实际版本核对兼容性。先用隔离恢复库复验同一套升级命令。

`/healthz` 用于探活。接流量之前，通过已授权的 `GET /api/hub/v1/storage/identity`、项目快照和 SSE 检查实际库、预期 schema、项目归属与事件续读。对恢复环境核对活跃租约、待审核、未决派发及待回写清单。

ScyllaDB 的候选管理入口可用同一组 Makefile 目标初始化、升级与审计 CQL 账本。初始化按固定写入数据中心创建 vnode keyspace，状态查询可检查 `prepared` 和 `applied`。具体连接参数和调试命令见 [ScyllaDB 调试说明](deploy/scylladb/README.md#初始化升级和状态)。

## 冻结、启用与接写后回退

该演练使用专用单租户数据库，生产运行需保留原路径、本机身份材料、两端密钥和完整回执。每个步骤引用前一次状态命令返回的实际切换 ID、冻结代次、目标 ID 与摘要。详细命令在[数据库切换指南](README.md#sqlite-切换前冻结)。

| 检查点 | 操作 | 继续条件 |
| --- | --- | --- |
| 切换前 | 暂停新写与自动派单，完成或归还现有租约，核对未决 Runner 和待回写项。保存预演时的耗时和备份大小。 | 切换状态允许冻结，原库和目标数据目录已确认。 |
| SQLite 冻结并暂存 | 冻结源库，备份 SQLite 及图谱，向专用 PostgreSQL 空库暂存。 | 两端源摘要与冻结代次一致。核对 `copied` 和 `reconciled`，`deferred` 为空，旧进程写入被拒。 |
| 正向启用 | 原 SQLite 主机先封存原库，再以同一组参数激活 PostgreSQL。 | 目标为 `active`，源为封存，抽检原任务、审核、Agent、计划、图谱与待写回。原生 Runner 按原运行标识核对。 |
| 接写后返回 | 停止新派单并结算，生成 PostgreSQL 返回冻结快照。用 `stage-return` 生成 SQLite，核对源摘要、目标摘要与全部导入类别。 | 目标为 `return-staged`，原 Owner 可读。封存原 PostgreSQL 前可取消此次冻结。 |
| 独占接写 | 在目标 SQLite 最终主机封存原 PostgreSQL，然后使用同一最终路径激活 SQLite。 | PostgreSQL 为 `return-sealed`，SQLite 为 `writable`。重放历史请求、复验审批、回写与新增任务，核对唯一写入权。 |
| 备份恢复 | 对当前权威库制作新备份，恢复到隔离环境验证数据库、图谱和所需独立密钥。 | 账本、文件摘要、凭证、未完成任务、审核与外部运行对账通过。需要复位 SQLite 时，停止写入并恢复到持有本机激活凭证的原绑定路径。 |

封存前用相应的 `abort` 或 `abort-return` 回到当前源，后续从新代次开始。封存后使用相同目标和参数重试激活。接写后回退采用反向冻结和暂存，以带回接写期间新增的状态。将演练的回执、摘要和结果与当期构建绑定。跨环境恢复应使用受控的密钥传递和独立的恢复环境。

## 容量与费用

完整复现命令和历史记录可在构建对应的源码仓库中查阅。团队包的 `version.json` 记录 `sourceRevision`，如果 `sourceModified` 为 `true`，使用原构建的源码快照。

容量参考来自 OpenSpec 8.4 的同机双 Hub 测试。单项目 10,000 条任务和 20 个活跃 Agent 下，PostgreSQL 混合写入 p95 为 40.6–45.7 ms，首屏为 99–119 ms，连续五轮共 6,400 次写入成功。SQLite 写入 p95 18.6 ms、首屏 127 ms，1,280 次写入成功。上线前在实际网络、任务分布和并发下复验。分别记录命令及首屏 p95、错误率、活跃 Agent、项目任务规模与 SSE 重连。

2026-12-08 的局域网直连 TLS 复验使用两台物理主机和 SQL 058。1,280 笔写入全部成功，320 项任务的领单、检查点与交接逐项对账。混合写入 p95 为 515.6 ms，两个 Hub 分别为 275.9 ms 和 555.9 ms，首屏分别为 115 ms 和 777 ms。同一构建在单机双 Hub 环境的混合写入 p95 为 59.4 ms、首屏 p95 为 99 ms。 [跨主机样本](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#恢复连接后的双机协作与容量复验) · [同机样本](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-续租规则读取合批)

2026-12-10 使用同一 Linux 安装包，在 Ubuntu ECS 的两个独立网络命名空间部署 Hub。对端经网桥直连 PostgreSQL TLS。两轮整体服务端写入 p95 为 93.5 和 93.1 ms，各 Hub 和两个看板均通过。与上面的真实双机记录分别保留。 [安装包与网桥验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-独立安装包与网桥容量复验)

团队拓扑当前要求整体及每个 Hub 的写入 p95 小于 100 ms，两侧看板首屏 p95 小于 500 ms。还需核对计划写入数、已提交事件和各实例结果。生产等效网络上的容量由 OpenSpec 5.5 签收。 [当前指标](../openspec/changes/complete-mantis-hub-capabilities-and-storage/design.md#8-性能门槛验收与发布) · [双机复现命令](../docs/mantis/verification.md#postgresql-跨主机容量复验)

两台 Hub 可在不同本地路径挂载同一个受控共享卷，各自通过 `MANTIS_GRAPH_BLOB_DIR` 指向本机挂载目录。双机 PostgreSQL 已在临时 SMB 夹具通过跨机读写、权限撤销、数据库维护锁、备份和远端读回。依赖共享文件锁的适配器另验共享读锁和排他锁。 [共享图谱复验](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-双-hub-共享图谱与恢复)

PostgreSQL 连接数按每处租户实例的连接池上限累加，再预留迁移、备份、恢复和运维连接。存储按数据库、WAL 保留、共享图谱、本地临时投影、目标恢复库与备份保留分别计量。切换演练需同时预留源、目标、备份和校验临时空间。以完整备份落盘大小乘保留份数估算初始备份用量，再用实际压缩率和增长量更新。

在与 8 核 ECS 网桥验收相近的短链路部署中，可先在每个 Hub 的 `MANTIS_POSTGRES_DSN` 查询参数里设置 `pool_max_conns=4`，再用实际项目负载决定上限。安装版网桥复验中，上限 4 和 16 的整体服务端写入 p95 分别为 41.8 和 114.7 ms。观察逐 Hub 的服务端 p95、逐命令 p95、连接获取和数据库项目写锁等待。跨主机配置以实际网络上的复验为准。 [安装版连接池证据](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-安装版连接获取分段复验)

月费用由固定 Hub 实例、数据库实例、数据库和图谱存储、备份保留、网络流量及 Runner 运行组成。模型和 Runner 消耗按各项目的运行记录核算。单机部署使用本机计算、磁盘和单独保留的备份空间。备份频次决定仅靠已完成备份恢复的最大可能数据缺口。恢复耗时从下载、校验、恢复、原凭证登录及运行对账实测得到。为部署单独记录恢复点和恢复时间目标。

[容量与运维验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-检查点优化后的容量验收) · [封存与独占接写](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-封存与-sqlite-独占接写) · [数据库角色](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-数据库角色与权限验收)
