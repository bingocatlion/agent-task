# MongoDB Insight — 来源别名候选清单

## 当前交接约束

暂存支持独立验证有版本的 Insight 归档。归档保留原项目、原来源、记录键、执行键和实际用户归属。目标数据源创建时分配新 ID，现有记录缺少新旧来源的关系字段。 [类型化归档](../../../internal/executionstorage/mysql_mongodb_report_history.go) · [目标来源创建](../../../internal/httpapi/insights.go)

现有交接授权在 MySQL 保持冻结时重读源快照。重读使用未启用离线归档选项的编码，要求源摘要与暂存意图完全一致。Insight 覆盖行即使声明零条也计入证明摘要，因此带归档的暂存无法通过这项检查。交接范围检查也将两张 Insight 表的允许行数视为零。当前授权运行入口仅启动 Worker，候选中的目标 Insight 来源须另有受控的配置入口。 [授权](../../../internal/runstore/mongodb/mysql_migration_handoff.go) · [源快照和范围](../../../internal/executionstorage/mysql_mongodb_handoff_source.go) · [归档覆盖行](../../../internal/executionstorage/mysql_mongodb_insight_history.go) · [运行约定](../../../docs/mantis/team-deployment.md)

离线 `migration-mongodb-verify` 也使用独立账号，验证阶段要求候选没有活动 API 或 Worker，并检查精确的原生暂存摘要。该流程没有配置目标 Insight 来源的步骤。当前暂存权限无法写入 Insight 集合，运行 API 创建来源又超出这一步的边界。仅用夹具 DBA 插入目标来源可以构造技术对照，无法验证现有运维入口。 [离线核验](../../../internal/runstore/mongodb/mysql_migration_stage.go) · [暂存权限](../../../internal/runstore/mongodb/mysql_migration_candidate.go)

## 最小独立前置改动

先实现历史证明在 MySQL 冻结锁内精确重读这一项。由 `verifyMySQLMongoHandoffStage` 核对绑定的独立暂存回执，从已验证的 MR、Insight、Issue 清单版本提取历史选项，再由 `WithMySQLMongoHandoffSourceWithIssueDispatch` 在现有锁内调用 `readMySQLMongoProjectSnapshotWithHistory`。继续比较原源摘要。把该重读做成独立验收步骤，先保留 `checkMySQLMongoHandoffScope` 的现有拒绝边界，后续单独审批并验证 Insight 来源与执行表的完整覆盖。原归档仅保留执行用到的来源，未用到的来源也不能被计为已覆盖。

真库夹具沿用 `migration-mongodb-plan` 和 `migration-mongodb-stage` 的同组选项 `-db-mongodb-include-insight-history`、`-db-mongodb-include-mr-history`、`-db-mongodb-include-issue-roster`。以同批、同项目和同冻结源作为基线，覆盖无选项、明确零条、包含历史、错误选项及额外关系数据。证明重读成功后仍须通过原暂存摘要、源围栏、候选启动围栏、独立账号和单项目范围检查。目标来源的受控配置入口、候选核验、线上统计及回迁分别验收。 [源重读入口](../../../internal/executionstorage/mysql_mongodb_project_export.go) · [历史归档真库夹具](../../../cmd/agentflow/execution_migration_mongodb_insight_history_test.go)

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
