# MySQL Insight 历史用量归档

`migration-mongodb-plan` 和 `migration-mongodb-stage` 均支持 `-db-mongodb-include-insight-history`。两步须使用相同的历史选项。该选项可与 `-db-mongodb-include-mr-history` 一起使用。未指定选项时，原导出计划与同批回执的编码保持兼容。

导出从项目的 InnoDB 事务快照读取外部执行。归档核对原记录键、执行键、源项目、原用户映射及执行结束时间。MySQL 会调整 JSON 的空白与键顺序，采集器按原 Go 类型重新编码后校验原记录的内容摘要。归档保留执行和用量、来源和实际使用的用户映射。执行 URL 被省略，源凭证列、凭证摘要、源前缀和其他用户映射不进入归档。

暂存将历史证据和原迁移证明写入同一隔离账本。独立读者运行现有 `migration-mongodb-verify`，按原摘要验证归档范围、版本、标识及字段类型。旧验收命令沿用原参数。传入 Insight 选项时，即使该项目没有历史记录，仍会记录明确的零条覆盖。线上报表与回切开关沿用现有权限与完整性要求，待接入已验证的历史证据后再启用。

计划和暂存命令可同时使用 `-db-mongodb-include-issue-roster`。选项记录同一 MySQL 快照中的原项目和需求标识，包括从未派发或没有 MR 的需求。关系行与原内容的标识或项目不一致时停止归档。独立读者沿用原 `migration-mongodb-verify`，核对完整证明及明确的空清单覆盖。该记录用于保持需求移动后的历史来源，线上历史汇总仍需可信 MR 关联和 Insight 去重证据。 [需求清单验收回执](mongodb-execution-issue-roster-verification-receipt.json)

## MySQL MR 原始仓库关系

计划和暂存命令均可使用 `-db-mongodb-include-mr-lineage`，将原 MR 台账升级为第二版归档。两步使用同一选项和计划摘要。继续使用 `-db-mongodb-include-mr-history` 会生成原第一版证明。独立账号通过 `migration-mongodb-verify -db-mongodb-verify-frozen-source` 按暂存回执中的版本重读冻结源。第二版也记录明确的空归档，并可继续使用现有历史台账统计选项。

第二版在同一 MySQL 快照中核对台账、需求与仓库归属。仅使用需求结构化 `deliveryMrs` 中完全匹配的托管项目键、编号和明确仓库 ID。仓库须在该原项目中具有一致的关系行和载荷标识。缺失、重复或仓库归属未经核对时，证明保留原因且省略仓库 ID。托管提供商与主机只从明确编码了这些信息的台账键读取。仓库名称、链接和当前托管配置不参与关联。

旧台账没有保存原运行 ID、交付节点尝试、执行代次、工作分支或提供商的不可变仓库 ID。源归档中的仓库关系不能作为这些字段的证据。未来线上去重须另有可信的原始尝试关系和托管仓库身份。现有线上报表的迁移历史门槛继续生效。

## 正式交接中的版本重读

`migration-mongodb-authorize` 使用 `-db-mongodb-verified-receipt-sha256` 绑定的独立暂存回执，在冻结锁内按证明版本重读 MySQL，检查总摘要、各归档版本和条数。原命令参数和授权回执格式保持一致。反向封存和只读核验按原授权绑定的暂存版本重放。明确空的 MR 与 Insight 归档可以随现有范围内的需求清单一起进入 Worker 授权。

空归档路径仍按原有单项目整库规则校验台账及仓库行数。源端存在无对应迁移锚点的需求、未关联的 MR 或未产生执行的 Insight 来源时，均会阻止授权。目标端仍执行原有围栏、权限和完整性检查。

## 第三版 MR 仓库坐标证明

计划和暂存命令可使用 `-db-mongodb-include-mr-repository-anchors`。该选项同时纳入原需求清单。冻结 MySQL 快照必须覆盖整个 MR 台账及仓库清单。每条 MR 都须有精确的原需求仓库引用，仓库归属与其载荷须一致。第三版只接受台账键明确编码的 GitHub 或 GitLab 坐标以及与之完全相同的规范 HTTPS 克隆地址。重复仓库身份、孤立台账记录、未被原需求引用的仓库及无法核实的坐标会阻止导出。旧版计划和证明格式保持兼容。

候选 DBA 须事先配置完全相同的仓库标识、项目归属、目录提供商和托管坐标。暂存和独立核验在各自的候选快照中核对整张仓库清单，并要求原生 MR 台账为空。源冻结重读继续使用 `migration-mongodb-verify -db-mongodb-verify-frozen-source`。暂存账号与独立核验账号沿用现有授权，均没有修改候选仓库或 MR 台账的权限。命令回执仅输出覆盖数量及摘要。

原表缺少托管端不可变仓库 ID 和原执行尝试，证明将托管端 ID 保持为空。坐标匹配只用于候选核对，不提供跨来源去重、线上汇总或回迁所需的完整业务数据。第三版证明本身仍是离线审计输入。

认证双库用例 `TestMySQLMongoMRRepositoryAnchorsOffline` 使用 `MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MR_REPOSITORY_ANCHORS=empty` 或 `populated`。每种情况使用独立的空夹具。


## 非空历史的限定 Worker 交接与 MySQL 还原

`migration-mongodb-authorize` 可处理已验证的非空第三版 MR 归档，前提是原项目也有完整的需求派发证明，且整库范围仅包含已覆盖的关系。授权在原冻结锁内校验两张完整 SQL 表的类型及所有原始行，并在同一候选事务核对仓库 BSON 和 MySQL 的完整定义。授权回执保存原始 SQL 交付行和 MongoDB 仓库 BSON 各自的摘要。候选的原生 MR 台账必须为空。源端继续持有原冻结围栏，线上业务域报表的证据门槛继续生效。

限定 Worker 的运行登录可读仓库，并须缺少对仓库、原生 MR 台账和新的原生需求派发回执的写权限。原 MR 历史保留在迁移账本，原始合并时间与空值保持为历史行。反向恢复仍要求能够读取原冻结 MySQL。若仓库内容漂移或出现原生 MR 记录，独立读回、运行启动及反向操作会停止。原始仓库的本地路径、流水线配置、含凭据的 URL 或其他未支持字段同样会阻止授权。跨项目数据和 Insight 表继续服从原有整库范围检查。

反向封存和计划重新核对两端摘要。专用反向格式 v4 将两张原 SQL 表的原始值随需求派发和运行数据转入单独的 MySQL 候选，旧反向格式及其权限保持兼容。暂存账号仅在 v4 可获这两张表的单表 INSERT。独立暂存核验按同一类型化清单读回，包含 SQL NULL、原始精度和完整仓库定义。

使用隔离三库夹具运行 `MANTIS_EXECUTION_TEST_MYSQL_MONGODB_REVERSE_STAGE=mr-original-delivery go test ./cmd/agentflow -run '^TestMySQLMongoReverseCandidateCLI$' -count=1`。

## 只读历史 MR HTTP 接口

迁移候选经正式交接授权后，可单独运行 `mantis-execution -db-driver mongodb -role api -addr 127.0.0.1:18091`。设置 `MANTIS_EXECUTION_MONGODB_HISTORICAL_REPORT_URI` 为已声明的独立核验账号连接，使用目标执行库名称、原 Worker 交接的账本库和候选及授权摘要。变量与正式交接一致。

- `MANTIS_EXECUTION_MONGODB_DATABASE`
- `MANTIS_EXECUTION_MONGODB_RUNTIME_JOURNAL_DATABASE`
- `MANTIS_EXECUTION_MONGODB_RUNTIME_CANDIDATE_SHA256`
- `MANTIS_EXECUTION_MONGODB_RUNTIME_AUTHORIZATION_SHA256`

使用现有签名会话发行服务的 `AGENTFLOW_SESSION_SECRET` 或 `SESSION_SECRET`。可由同源反向代理仅转发下列读取路由。监听非回环地址时使用现有 `-tls-cert` 和 `-tls-key`。此进程要求候选独立核验账号，不启动引擎，也无需 MySQL 连接或运行写账号。

`GET /api/business-domain-report/historical-mr?projectId=<原项目>` 接受恰好一个项目 ID，支持 `from`、`to`、`grain`（day、week、month）和 `timeZone`。使用既有签名登录态和当前报表权限。未分类项目由当前所有者或平台管理员读取，分类项目使用当前业务域授权。权限不足返回 403，证据或围栏发生漂移返回 503。完整业务域报表继续由原有 API 提供。

成功响应的 `scope` 为 `frozen-source-project-issue-linked-mr-ledger`。`issueCount` 是冻结时原项目需求清单的总数。`mergedMrs` 和 `trend` 使用包含边界的原始合并时间窗口，`mergedMrsMissingTime` 记录原台账已合并但缺少合并时间的条数。响应还含 `projectId`、`from`、`to`、`grain` 和 `timeZone`。`trend` 的各项只有 `date` 与 `mergedMrs`。此范围只提供原始历史台账聚合。托管端不可变仓库 ID、执行尝试、原生历史合并与完整交付归因仍需各自的证据。

使用隔离认证双库夹具运行 `MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HISTORICAL_REPORT_HTTP=empty go test ./cmd/agentflow -run '^TestMySQLMongoHistoricalMRReportHTTP$' -count=1`。`populated` 与 `older` 分别使用新的夹具。后者核验当前入口会拒绝缺少完整范围证明的第二版归档。
