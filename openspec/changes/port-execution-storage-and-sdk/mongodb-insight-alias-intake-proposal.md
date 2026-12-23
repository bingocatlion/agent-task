# MongoDB Insight — 来源别名候选清单

## 当前交接约束

暂存支持独立验证有版本的 Insight 归档。归档保留原项目、原来源、记录键、执行键和实际用户归属。目标数据源创建时分配新 ID，现有记录缺少新旧来源的关系字段。 [类型化归档](../../../internal/executionstorage/mysql_mongodb_report_history.go) · [目标来源创建](../../../internal/httpapi/insights.go)

交接授权在 MySQL 保持冻结时按独立批准的暂存证明版本重读原快照，并要求摘要完全一致。明确的零条归档仍产生覆盖证明。默认交接仍将两张 Insight 表的允许行数设为零，包括尚未产生执行的来源。要授权保留冻结归档的单项目交接，需附上经独立批准的覆盖证明。当前授权运行入口仅启动 Worker，目标 Insight 来源通过单独的受控入口配置。 [授权](../../../internal/runstore/mongodb/mysql_migration_handoff.go) · [源快照和范围](../../../internal/executionstorage/mysql_mongodb_handoff_source.go) · [归档覆盖行](../../../internal/executionstorage/mysql_mongodb_insight_history.go) · [运行约定](../../../docs/mantis/team-deployment.md)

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

## 配置已批准的 MongoDB Insight 目标来源

在授权仍指向同一原库、执行库和账本，且原库仍冻结时，保存独立
`migration-mongodb-handoff-verify` 的完整输出行和批准摘要。
保留先前批准的冻结 Insight 覆盖回执。由原来源所有者独立批准一个精确
映射文件的 SHA-256。文件中的所有者 ID 须同时匹配冻结原项目和当前目标项目；
目标项目须未归档，目标所有者账号须存在。文件使用以下字段顺序，保存为一行 JSON
加末尾换行，每份文件对应一个来源。有效期使用 RFC3339 时间，首次写入时须在未来 365 天内。

```json
{"kind":"mysql-mongodb-insight-source-approval","version":1,"projectId":"example-project","ownerUserId":123,"handoffSha256":"<授权回执摘要>","frozenInsightSha256":"<覆盖回执摘要>","archivedSourceId":"src-original","targetSourceId":"src-<派生键>","name":"Example Insight source","expiresAt":"<RFC3339 时间>","targetCredentialSha256":"<新凭据的 SHA-256>"}
```

目标 ID 为 `src-` 加下列字节的 SHA-256 小写十六进制前 48 字符。使用原
项目 ID 和已批准的原来源 ID。

```sh
printf 'mantis-mysql-mongodb-insight-source-v1\000%s\000%s\000%s' \
  "$handoff_sha256" "$project_id" "$archived_source_id" | sha256sum | cut -c1-48
```

通过独立受保护的凭据交付渠道生成和保管新 `afi_` 凭据，在映射文件中填写
完整凭据的 SHA-256。不向命令、日志或回执提供明文。原库同一个冻结连接只检查
摘要是否重复，不返回原始凭据或摘要。开通命令不会迁移旧用户映射。

运行账号必须是交接回执中指定的账号。临时保持现有候选审计读取权限，仅在
执行库 `execution_insight_sources` 上加 `insert` 权限。此角色无法启动
Worker，任何已有活动 API 或 Worker 都会阻止开通。写入使用
`MANTIS_EXECUTION_MONGODB_INSIGHT_PROVISION_URI`，独立读回使用
`MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI`。二者都重读已冻结 MySQL，
使用 `MANTIS_EXECUTION_MYSQL_MONGODB_SOURCE_DSN`。

复用上一节的 `handoff_args`。将下列参数分别用于
`migration-mongodb-provision-insight-source` 和
`migration-mongodb-verify-insight-source-provision`。

```sh
provision_proofs=(
  -db-mongodb-handoff-frozen-insight-coverage "$coverage_receipt"
  -db-mongodb-handoff-frozen-insight-sha256 "$approved_coverage_sha256"
  -db-mongodb-insight-provision-handoff "$handoff_receipt"
  -db-mongodb-insight-provision-handoff-sha256 "$handoff_sha256"
  -db-mongodb-insight-provision-approval "$owner_approval"
  -db-mongodb-insight-provision-approval-sha256 "$owner_approval_sha256"
)
./mantis-execution -db-action migration-mongodb-provision-insight-source "${handoff_args[@]}" "${provision_proofs[@]}"
./mantis-execution -db-action migration-mongodb-verify-insight-source-provision "${handoff_args[@]}" "${provision_proofs[@]}"
```

首次开通和重放都在原库锁内重新核对交接、批次、候选、源覆盖、项目归属、
原生凭据唯一约束和目标身份。目标身份与授权证明一起写入单个原生来源记录，
迁移账本不增加记录。精确重放和独立读回返回相同回执。任何无法解释的原生
来源或已有原生执行都会阻止此阶段继续。已撤销目标不能通过重放重新启用。
回执只包含来源标识、时间和批准文件摘要。普通 API 仍受交接围栏限制，
跨新旧来源的执行合并和报表需要后续独立验证。

## 候选别名只读核验

使用原 `migration-mongodb-handoff-verify` 的候选、账本、批次、项目、账号和已批准冻结 Insight 摘要参数，附上下列三个参数。省略三个参数时，输出与原交接回执逐字节一致。

```text
-db-mongodb-insight-alias-proposal=<来源对提案文件>
-db-mongodb-insight-alias-evidence=<独立证据文件>
-db-mongodb-insight-alias-evidence-sha256=<已独立批准的证据文件 SHA-256，包含换行>
```

提案最多 64 KiB，包含一个 JSON 对象和 1 至 100 个来源对。字段名、版本及类型须精确，重复字段、未知字段和尾随值会被拒绝。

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

证据文件使用紧凑 Go JSON 编码并保留一个尾随换行，最多 32 MiB。按以下顺序组装对象字段，原回执作为原始 JSON 对象嵌入，保留其字段顺序及数值精度。

- `version` 为 `1`。
- `coverage` 是交接绑定的独立冻结覆盖回执。
- `originalIdentities` 是交接前独立导出的完整 v2 身份及重放证据。生成时需要 `-db-mongodb-include-frozen-insight-replay-evidence`。
- `provisions` 每对来源都有一个对象，按 `receipt`、`receiptSha256` 顺序。前者来自独立执行 `migration-mongodb-verify-insight-source-provision` 的回执，后者为其原回执行含换行的 SHA-256。保存后独立批准整份证据的摘要。证据无需提供来源凭据或其摘要。

核验在同一个只读候选快照中重新读取精确授权回执、批次归档和目标项目。它用冻结覆盖摘要重算包含未使用来源的完整原始来源承诺，用暂存归档重算全部原执行身份和重放事实。候选原生来源清单须与本次提交的已开通目标来源逐条匹配，来源 ID、项目及原来源关联须与各自的独立读回证据一致。拒绝其他项目、缺失、重复、歧义来源及原 ID 在原生来源中的冲突。集合身份变更、反向围栏、活跃 API/Worker 租约和核验前后的租约状态漂移都会使核验失败。

核验查询完整归档的原记录键和原执行键，也为每个映射来源查询目标来源限定的两个新键。查询跨越整个归档时间范围，按键检查其他项目的冲突。原键进入原生表、只命中一个新键、两键指向不同记录、来源或项目不符、重放事实冲突时都会拒绝。两个新键都不存在时计为零重叠。两个新键均指向同一原生记录时，时间、状态、工作流 ID、用户归属和用量须与冻结证据一致。名称、URL 和凭据不参与重放事实比较。当前来源开通不建立用户映射，带用户归属的原记录与匿名原生记录不能通过重叠核验。

回执只包含 `status: "candidate"`、项目、交接及证据和提案摘要、映射和重叠计数，以及固定为 `false` 的 `targetWriteAuthorized`。成功重放输出相同。来源所有者对身份连续性的独立批准仍须另行取得。

## 读取权限与验收

复用 `MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI` 和现有独立账号。该流程需在账本库现有的 `execution_mysql_migration_v1` 以及执行库的 `execution_mysql_migration_runtime_fence_v1`、`execution_insight_sources`、`execution_insight_executions` 上具有 `find`。原核验使用的执行及账本目录读取、集合与索引检查和集群身份检查同样适用。现有部署约定的库级只读权限与夹具角色覆盖这些读取。检查不需要 MySQL 连接、写权限或新的数据库角色。 [候选账号检查](../../../internal/runstore/mongodb/mysql_migration_candidate.go) · [既有核验角色](../../../cmd/agentflow/execution_migration_mongodb_handoff_test.go)

认证夹具使用 `e2e/mantis/execution-mysql-mongodb-migration-coverage-ci.sh <evidence-directory> insight-alias-verify`。夹具在隔离候选中放入原生执行样例，验证零重叠、匹配重放、完整证据、错误账号、跨项目碰撞、单键碰撞、事实冲突、原键冲突、活跃租约，以及无提案时原回执逐字节一致。夹具保留 Worker 围栏。此入口不会合并执行历史，也不会启用线上统计或回迁。

## 记录独立批准的别名关系

在候选停写期间，用独立核验账号和同一份提案及证据运行下列命令。保存包含尾随换行的原始 JSON 行。资格回执绑定暂存、候选、交接、提案、完整来源证据和去重后的对账结果。原生快照指纹还覆盖来源及执行集合身份、两种原生键、接收时间和逐条类型化事实。总数相同的记录替换会改变指纹。原有不带 `-db-mongodb-insight-reconcile-proof` 的回执格式维持原样。

```sh
./mantis-execution -db-action migration-mongodb-handoff-verify "${handoff_args[@]}" "${alias_args[@]}" \
  -db-mongodb-insight-reconcile -db-mongodb-insight-reconcile-proof
```

由原项目所有者单独批准精确 JSON 行的 SHA-256。按顺序写入 `kind`、`version`、`ownerUserId`、`handoff`、`handoffSha256`、`qualification`、`qualificationSha256`。其中 `kind` 是 `mysql-mongodb-insight-alias-owner-approval`，`version` 为 1。嵌入独立读回的授权回执和资格回执原对象，并分别计算原行含换行的 SHA-256。保留原字段顺序及数字精度。

下列命令都使用同一套候选范围参数、冻结覆盖摘要、来源对提案及独立证据。两个命令均要求原 MySQL 仍由专用读取账号持有可核验的冻结。批准使用 `MANTIS_EXECUTION_MONGODB_HANDOFF_URI` 的现有交接专员，其唯一写权限是既有账本的追加。读回使用 `MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI` 的独立只读账号。

```sh
./mantis-execution -db-action migration-mongodb-approve-insight-alias "${handoff_args[@]}" "${alias_args[@]}" \
  -db-mongodb-insight-alias-approval "$owner_approval" \
  -db-mongodb-insight-alias-approval-sha256 "$approved_owner_approval_sha256"
./mantis-execution -db-action migration-mongodb-verify-insight-alias-approval "${handoff_args[@]}" "${alias_args[@]}" \
  -db-mongodb-insight-alias-approval "$owner_approval" \
  -db-mongodb-insight-alias-approval-sha256 "$approved_owner_approval_sha256"
```

提交前，在原源全局读锁及同一会话的终态决策锁内核对来源、项目所有者、独立交接和暂存。MongoDB 在追加账本的同一快照中重算资格与映射。反向封存共用终态决策锁，已存在反向围栏或活跃租约时拒绝批准和读回。每个隔离交接账本仅追加一个别名批准记录。精确重放和独立读回产生字节相同的批准回执。记录不含凭据、原执行载荷或对账汇总，`targetWriteAuthorized` 固定为 `false`。该步骤不会开启线上报表、原生写入或反向回迁。

认证夹具使用 `e2e/mantis/execution-mysql-mongodb-migration-coverage-ci.sh <evidence-directory> insight-alias-approve`。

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
