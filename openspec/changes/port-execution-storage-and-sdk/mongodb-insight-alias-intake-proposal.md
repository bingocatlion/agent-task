# MongoDB Insight — 来源别名候选清单

## 当前交接约束

暂存支持独立验证有版本的 Insight 归档。归档保留原项目、原来源、记录键、执行键和实际用户归属。目标数据源创建时分配新 ID，现有记录缺少新旧来源的关系字段。 [类型化归档](../../../internal/executionstorage/mysql_mongodb_report_history.go) · [目标来源创建](../../../internal/httpapi/insights.go)

交接授权在 MySQL 保持冻结时按独立批准的暂存证明版本重读原快照，并要求摘要完全一致。明确的零条归档仍产生覆盖证明。默认交接仍将两张 Insight 表的允许行数设为零，包括尚未产生执行的来源。要授权保留冻结归档的单项目交接，需附上经独立批准的覆盖证明。当前授权运行入口仅启动 Worker，目标 Insight 来源须另有受控的配置入口。 [授权](../../../internal/runstore/mongodb/mysql_migration_handoff.go) · [源快照和范围](../../../internal/executionstorage/mysql_mongodb_handoff_source.go) · [归档覆盖行](../../../internal/executionstorage/mysql_mongodb_insight_history.go) · [运行约定](../../../docs/mantis/team-deployment.md)

离线 `migration-mongodb-verify` 也使用独立账号，验证阶段要求候选没有活动 API 或 Worker，并检查精确的原生暂存摘要。该流程没有配置目标 Insight 来源的步骤。当前暂存权限无法写入 Insight 集合，运行 API 创建来源又超出这一步的边界。仅用夹具 DBA 插入目标来源可以构造技术对照，无法验证现有运维入口。 [离线核验](../../../internal/runstore/mongodb/mysql_migration_stage.go) · [暂存权限](../../../internal/runstore/mongodb/mysql_migration_candidate.go)

## 源快照重读与范围

正式授权与独立核验共用暂存回执中的历史版本和条数。授权在原 MySQL 冻结锁内重建全量摘要，再执行单项目整库范围检查。原需求清单中的地址须落在原有目标锚点范围内。带明确空归档的证明可以进入同一个 Worker 授权流程。附带批准的冻结 Insight 证明后，源范围以核验过的两表计数为界，目标两张原生表仍必须存在且为空。Insight 来源和执行记录的原生移交、目标来源的配置与候选核验、线上统计仍需各自的证据。

## 授权保留冻结 Insight 归档

在候选仍停写且尚无交接决定时，以独立读账号运行
`migration-mongodb-verify -db-mongodb-verify-frozen-insight-coverage`。
保存原始 JSON 行（包括换行），独立批准其 SHA-256。
按现有交接命令保留精确项目、批次、候选、原库、独立暂存回执、
预装围栏和交接账号参数。授予交接账号的权限照旧。

```sh
./mantis-execution -db-action migration-mongodb-authorize "${handoff_args[@]}" \
  -db-mongodb-handoff-frozen-insight-coverage "$coverage_receipt" \
  -db-mongodb-handoff-frozen-insight-sha256 "$approved_coverage_sha256"
./mantis-execution -db-action migration-mongodb-handoff-verify "${handoff_args[@]}" \
  -db-mongodb-handoff-frozen-insight-sha256 "$approved_coverage_sha256"
```

授权在同一原 MySQL 冻结锁内重新核对来源清单、原执行归档、全库范围及
交接绑定。独立读回校验回执中 `intent.frozenInsightSha256` 与预先批准的值；
省略可选项的交接回执保持原格式。批准文件仅用于授权，阶段核验和中止命令
拒绝这组参数。此交接只批准原有 Worker 范围。来源凭据不进入批准证明或交接回执，
目标来源开通与原 ID 到目标 ID 的连续性批准仍需另外的受控操作。

## 拟议的只读入口

待归档版本进入正式交接范围且目标来源有受控配置入口后，由 `migration-mongodb-handoff-verify` 接收可选文件参数 `-db-mongodb-insight-alias-proposal <path>`。文件最多 64 KiB，包含一个 JSON 对象和 1 至 100 个来源对。解析要求版本、字段及类型精确，拒绝重复字段、未知字段和尾随值。此参数仅用于独立核验。原命令在省略参数时仍输出原回执的精确 JSON 行，供摘要校验。

```json
{
  "version": 1,
  "projectId": "example-project",
  "handoffSha256": "<独立读回的授权回执整行 SHA-256，包含换行>",
  "pairs": [
    {"archivedSourceId": "src-example-old", "liveSourceId": "src-example-new"}
  ]
}
```

核验在同一个只读候选快照中重新读取精确的授权回执、与其绑定的原项目证明、目标来源及重叠执行。回执摘要绑定项目、批次、MySQL 源身份、冻结源摘要、MongoDB 目标身份和暂存回执摘要。每对须有原归档中的精确来源 ID 和同项目的目标来源 ID。拒绝多重映射、重复映射、目标来源与另一原来源身份冲突，以及一个原来源同时有同 ID 和新 ID 两个目标的情形。

在目标项目内使用目标来源限定的记录键和执行键查询候选重叠，覆盖所有归档键，避免按报表时间窗筛选而遗漏时钟冲突。两个键须指向同一个实时执行，时间、任务状态、工作流 ID、用户归属和用量须一致。名称、URL、凭据值及凭据摘要不作为关系或去重证据。回执只给出 `status: "candidate"`、项目、交接及提案摘要、映射和重叠计数。来源所有者对身份连续性的独立批准须另行取得。

## 读取权限与验收

复用 `MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI` 和现有独立账号。该流程需在账本库现有的 `execution_mysql_migration_v1` 以及执行库的 `execution_mysql_migration_runtime_fence_v1`、`execution_insight_sources`、`execution_insight_executions` 上具有 `find`。原核验使用的执行及账本目录读取、集合与索引检查和集群身份检查同样适用。现有部署约定的库级只读权限与夹具角色覆盖这些读取。检查不需要 MySQL 连接、写权限或新的数据库角色。 [候选账号检查](../../../internal/runstore/mongodb/mysql_migration_candidate.go) · [既有核验角色](../../../cmd/agentflow/execution_migration_mongodb_handoff_test.go)

验收覆盖有效候选回执、缺项目或错误交接摘要、重复或歧义来源映射、其他项目中的同 ID、只命中一个执行键、归档和实时证据一致或冲突，以及未传参数时原回执逐字节一致。正式交接范围变更另行验收，候选清单核验不启用线上统计或回迁。

## 已接入的交接前历史 Insight 读取

独立账号可在 `migration-mongodb-verify` 上选择 `-db-mongodb-verify-frozen-insight-coverage`。核验在原 MySQL 冻结锁内重放版本化执行归档，核对整张执行表，并生成包含未使用来源的整张来源清单摘要。来源必须都有精确的原项目归属。清单取原 ID、项目及原生命周期字段。名称、地址、令牌和映射凭据不进入清单摘要或 HTTP 输出。该命令要求独立核验账号、精确暂存及候选停写，并在目标同一读快照确认两张原生 Insight 表为空。原核验命令回执格式保持兼容。

保存核验命令的完整回执行，包括换行，单独批准该文件的 SHA-256。运行独立 `mantis-execution -db-driver mongodb -role api -addr 127.0.0.1:18091`，按下列设置启动历史读取进程。

- `MANTIS_EXECUTION_MONGODB_DATABASE` 为已核验的候选执行库。
- `MANTIS_EXECUTION_MONGODB_HISTORICAL_REPORT_URI` 为原独立核验账号连接。
- `MANTIS_EXECUTION_MYSQL_MONGODB_SOURCE_DSN` 为原冻结 MySQL 的专用读取连接。
- `MANTIS_EXECUTION_MONGODB_HISTORICAL_INSIGHT_PREFLIGHT_FILE` 为核验回执本地文件。
- `MANTIS_EXECUTION_MONGODB_HISTORICAL_INSIGHT_PREFLIGHT_SHA256` 为独立批准的原回执行摘要。
- `AGENTFLOW_SESSION_SECRET` 或 `SESSION_SECRET` 复用当前签名登录会话的发行配置。

`GET /api/business-domain-report/historical-insight?projectId=<原项目>` 仅提供冻结源的外部执行聚合。接口使用当前有权查看该项目汇总的签名会话。它支持 `from`、`to`、`grain` 和 `timeZone`，执行按原结束时间落入包含两端的窗口。响应的 `scope` 为 `frozen-source-project-insight-executions`，含完整原来源数 `sourceCount`、窗口内执行数 `executionCount`、包含式输入与输出令牌合计 `totalTokens` 和按请求时区分桶的 `trend`。趋势点只含 `date`、`executions`、`tokens`。仓储重新检查源冻结、两表覆盖、当前权限、精确暂存、候选身份及原生表为空。漂移或出现交接决议时停止发布。

当前入口使用冻结源支持原始归档统计。源 ID 与未来目标 ID 的连续性批准、原生来源配置、交接写入和混合报表仍需完整独立证据，业务域完整汇总继续使用原有范围保护。认证双库用例为 `MANTIS_EXECUTION_TEST_MYSQL_MONGODB_FROZEN_INSIGHT_HTTP=empty go test ./cmd/agentflow -run '^TestMySQLMongoFrozenInsightCoverageHTTP$' -count=1`。`populated` 模式需使用另一套新库。

## 交接前原始身份导出

使用原 `migration-mongodb-verify` 的候选、账本、批次和原项目参数，继续使用冻结 MySQL 与独立 MongoDB 核验账号。提供下列两个参数以读取已批准的原始身份。

```text
-db-mongodb-export-frozen-insight-identities=<预检回执文件>
-db-mongodb-approved-frozen-insight-coverage-sha256=<回执整行 SHA-256>
```

文件须为 `-db-mongodb-verify-frozen-insight-coverage` 原始输出，包含尾随换行。提供文件及批准摘要时，使用当前冻结原库重验两表完整范围和原生集合为空。同一核验内检查候选停写、原项目、原证明与原账号。结果为一行 JSON，`kind` 为 `mysql-mongodb-frozen-insight-identities`，`version` 为 1。记录原项目、批次、源与候选摘要、批准预检摘要及覆盖计数。成功重放的输出一致。

`sources` 按原来源 ID 排列，包含全部来源的 `sourceId`、`expiresAt` 与 `revokedAt`，保留空时间和未使用来源。`executions` 按原记录键排列，每条包含原 `sourceId`、`recordId`、`externalExecutionId` 及原来源限定的 `recordKey` 和 `executionKey`。空归档输出空数组。导出省略名称、链接、提供商、用户身份、令牌、用量和原载荷摘要。

此清单提供来源所有者申请身份连续性批准所需的原始标识。配置目标来源需要受控入口、明确的目标项目和身份、独立保管的目标凭据及停写期间的独立核验。正式交接还需扩大两张 Insight 表的批准范围，核对原生目标证明，并验证跨库回退。导出回执中的 `targetWriteAuthorized` 固定为 `false`。
