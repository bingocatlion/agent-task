# ScyllaDB 到 MySQL 的隔离反向暂存

适用于已经从 MySQL 迁入 ScyllaDB 的单项目结算历史。原 MySQL 保持停写，已经授权执行过的 ScyllaDB 保存源数据。使用新建的独立 MySQL 实例暂存。保留原正向批次、项目及三个实例各自的身份。候选暂存完成后仍保持离线，启写前需要核对原生 Runner 状态和独立的启写决定。

## 封存 ScyllaDB 并核对源计划

停止该项目的执行入口，等待 Runner 任务、名额及工作区清理结算。停掉原 ScyllaDB Worker，撤销其角色授权并禁用登录，排空原连接。原 MySQL 继续持久启用 `super_read_only`。在受保护的环境中配置 ScyllaDB TLS 连接、管理与核验账号。通过 `MANTIS_EXECUTION_MYSQL_SCYLLADB_SOURCE_DSN` 提供原 MySQL 的读取和全局读锁连接。源账号和目标账号按各自的实例区分。

`FORWARD_MYSQL_SHA256` 与 `FORWARD_MYSQL_IDENTITY_SHA256` 分别来自正向 MySQL 导出计划的 `sourceSha256` 和 `sourceIdentitySha256`。ScyllaDB 候选身份取自正向身份命令。暂存及授权摘要使用各自已核验的完整 JSON 文件计算，保留末尾换行。

```bash
reverse_format=()
# v2 使用 -db-scylladb-reverse-format=2。v3 使用下列参数。
# reverse_format=(-db-scylladb-reverse-format=3)
source_args=(
  -db-project "$PROJECT_ID" -db-migration-batch "$FORWARD_BATCH_ID"
  -db-migration-source-sha256 "$FORWARD_MYSQL_SHA256"
  -db-scylladb-source-identity-sha256 "$FORWARD_MYSQL_IDENTITY_SHA256"
  -db-scylladb-candidate-identity-sha256 "$SCYLLA_IDENTITY_SHA256"
  -db-scylladb-verified-stage-sha256 "$FORWARD_STAGE_SHA256"
  -db-scylladb-runtime-role "$RETIRED_SCYLLA_WORKER_ROLE"
  -db-scylladb-authorization-sha256 "$SCYLLA_AUTHORIZATION_SHA256"
)
./mantis-execution -db-driver scylladb -db-action migration-scylladb-reverse-seal \
  "${source_args[@]}" "${reverse_format[@]}" > scylla-source-fence.json
FENCE_SHA256=$(shasum -a 256 scylla-source-fence.json | awk '{print $1}')
fenced_args=("${source_args[@]}" -db-scylladb-reverse-fence-sha256 "$FENCE_SHA256")
./mantis-execution -db-driver scylladb -db-action migration-scylladb-reverse-verify \
  "${fenced_args[@]}" > scylla-source-fence-verified.json
cmp scylla-source-fence.json scylla-source-fence-verified.json
./mantis-execution -db-driver scylladb -db-action migration-scylladb-reverse-plan \
  "${fenced_args[@]}" > scylla-reverse-plan.json
```

先核对封存回执与独立复核结果一致。[源封存与停写验收回执](scylladb-mysql-reverse-source-fence-receipt.json)

检查计划的 `mysqlRows`、`requiredNativeRows`、`requiredMySqlTextWidths` 和 `requiredMySqlDateTimeScale`。计划报告 SQL 可表示的数据和必须保留的原生证据。出现待结算记录、错误索引坐标、源漂移或目标精度不足时，保留停写状态并核对失败项。[类型化导出验收回执](scylladb-mysql-reverse-typed-rows-verification-receipt.json)

### v26 导入的原始 Issue 派发历史

v2 路径已通过原 MySQL 派发账本的隔离三库验收。使用 `-db-scylladb-reverse-format=2` 显式选择封存。封存前核验完整 SQL 投影、原历史归档、Issue 头记录和索引。源计划返回 `version: 2`，列出各原始 Run 和须保留的 ScyllaDB 原生行。已有的源核验和计划命令从封存回执识别该版本。[v2 原始账本回迁验收](scylladb-issue-dispatch-baseline-reverse-verification-receipt.json)

候选仍使用现有 SQL 053 和普通执行库的 SQL 057 账本。仅额外向暂存账号授予 `issue_dispatch_attempts` 的 `INSERT`，并给候选暂存及独立核验命令附加 `-db-scylladb-reverse-format=2`。该路径止于独立只读核验。ScyllaDB 新产生的 Issue 派发见下节。

### v3 接管后产生的 Issue 派发

源封存和候选安装使用 `-db-scylladb-reverse-format=3`。在候选命令中通过 `candidate_args` 继承同一版本，包括候选暂存、独立核验、Runner 对账、启写决定和写后审计。源核验和源计划命令从已验证的封存回执识别版本。候选目录查询 `execution_scylladb_return_issue_schema` 核对 SQL 059 的文件、摘要、状态和时间。059 将两个 Task 标识字段扩展到 75 字符，并将产物主键设为 `(run_id, id)`。内容相同的产物可在不同 Run 下保留各自的记录。

v3 已通过隔离三库离线暂存和独立复核。续跑保留原 Task ID 和后续代次。ScyllaDB 新 Task 的第 0 代在 SQL 中记为第 1 代，原生代次和回执留在已有原生档案中。候选运行账号一直锁定到独立核验 056 授权并准备启动受限 Worker 时。普通 API 回切和 v3 启写后的实际回迁仍按 4.4 验收。 [v3 原生派发回迁验收](scylladb-mysql-native-issue-reverse-live-verification-receipt.json)

## 初始化并核对独立候选目录

为候选库使用不同于原 MySQL 的实例 UUID，仅建立一个执行数据库，并先通过普通 `-db-driver mysql -db-action init` 初始化完整空目录。在独立维护窗口关闭事件调度和复制，开启 `performance_schema`，清退其他前台连接，并锁住非当前操作的普通账号。保持 InnoDB 每次提交刷盘。若启用二进制日志，同时启用每次提交同步。

将候选安装账号的连接交给 `MANTIS_EXECUTION_MYSQL_SCYLLADB_REVERSE_CANDIDATE_ADMIN_DSN`。安装命令针对 `CANDIDATE_UUID` 和 `CANDIDATE_DATABASE` 应用独立的 SQL 053，返回发布摘要。运行后由维护账号核对版本、摘要和时间。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-reverse-candidate-init \
  "${reverse_format[@]}" \
  -db-scylladb-reverse-candidate-server-uuid "$CANDIDATE_UUID" \
  -db-scylladb-reverse-candidate-database "$CANDIDATE_DATABASE" > mysql-candidate-catalog.json
```

```sql
SELECT version, release_sha256, applied_at
FROM execution_scylladb_reverse_schema
WHERE version = 53;
```

SQL 053 包含独立提交的 DDL。中途失败时保持候选离线，核对当前库结构。空库可按同一实例、数据库和发行 SQL 重试安装，已登记时会复核目录结构和原摘要。

## 暂存与独立复核

准备两个不同的候选登录，账号名使用各自实际返回的 `CURRENT_USER()`。两者需要候选库的 `SELECT`、`SHOW DATABASES`，以及 `performance_schema.threads`、`performance_schema.replication_connection_configuration` 和 `mysql.user` 的围栏读取权限。`mysql.user` 仅授权 `User`、`Host`、`account_locked`、`Super_priv`、`Create_user_priv`、`Grant_priv` 列。暂存账号另外获得清单关系、`execution_scylladb_reverse_migration_batches` 和 `execution_scylladb_reverse_native_rows` 的逐表 `INSERT`。暂存和独立核验分别通过 `MANTIS_EXECUTION_MYSQL_REVERSE_STAGING_DSN`、`MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN` 登录。运行账号继续锁定。

```bash
candidate_args=(
  "${fenced_args[@]}"
  "${reverse_format[@]}"
  -db-scylladb-reverse-source-keyspace "$(jq -er .keyspace scylla-reverse-plan.json)"
  -db-scylladb-reverse-source-sha256 "$(jq -er .sourceSha256 scylla-reverse-plan.json)"
  -db-scylladb-reverse-native-evidence-sha256 "$(jq -er .nativeEvidenceSha256 scylla-reverse-plan.json)"
  -db-scylladb-reverse-candidate-server-uuid "$CANDIDATE_UUID"
  -db-scylladb-reverse-candidate-database "$CANDIDATE_DATABASE"
  -db-scylladb-reverse-candidate-writer-account "$CANDIDATE_WRITER_ACCOUNT"
  -db-scylladb-reverse-candidate-reader-account "$CANDIDATE_READER_ACCOUNT"
)
./mantis-execution -db-driver mysql -db-action migration-scylladb-reverse-stage \
  "${candidate_args[@]}" > mysql-candidate-stage.json
# 锁定暂存账号并排空其连接后，解锁独立核验账号。
./mantis-execution -db-driver mysql -db-action migration-scylladb-reverse-candidate-verify \
  "${candidate_args[@]}" > mysql-candidate-stage-verified.json
cmp mysql-candidate-stage.json mysql-candidate-stage-verified.json
```

首次暂存读取两端源库，在同一事务提交 SQL 行、按序原生证据和回执。提交前重新检查两端源围栏。已提交批次的精确重放仅需暂存账号连接。独立核验仅需候选只读账号连接，并重新核对实际数据和原生档案摘要。丢失回执时先重试同一批次和参数，再转交核验账号。

归档原生证据可能含执行及账号数据，按迁移备份的权限管理。保存含 `requiresReconciliation: true` 的回执，保持候选和两端原库的停写边界。 [候选事务暂存验收回执](scylladb-mysql-reverse-candidate-verification-receipt.json)

## 运行原生状态对账预检

使用同一个独立候选只读账号。预检按核验回执的精确字节核对候选已暂存的 SQL 行及原生档案。两端源连接可以缺席。

```bash
VERIFIED_CANDIDATE_SHA256=$(shasum -a 256 mysql-candidate-stage-verified.json | awk '{print $1}')
./mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-plan \
  "${candidate_args[@]}" \
  -db-scylladb-reverse-verified-candidate-sha256 "$VERIFIED_CANDIDATE_SHA256" \
  > mysql-candidate-reconciliation-preflight.json
```

保留预检的 `planSha256` 和 `blockedBy`。按报告核对 Runner 标识宽度、事件时间、历史、清理载荷和旧会话。预检期间候选保持离线。 [只读对账预检验收回执](scylladb-mysql-reconciliation-preflight-verification-receipt.json)

### Runner 首次领取前取消的运行

[首次领取前取消的反向暂存验收回执](scylladb-zero-attempt-reverse-verification-receipt.json)记录了 CI `49594266919` 在启用 TLS 认证的 ScyllaDB v25、原 MySQL 和独立候选 MySQL 上的验证。封存源库并暂存后，锁定暂存账号，断开两端源连接。仅用候选只读账号复核，确认回执与暂存回执逐字节一致，再执行上述对账预检。原 MySQL 全程保持停写。

核对原派发键仍指向同一运行，运行状态为 `cancelled`，准入状态为 `released`，`workspace_cleaned_at` 为 `NULL`。该用例只有一条已取消的 Runner 任务，领取次数为零，无 Runner 事件和工作区清理回执。按原运行确定的唯一队列票据已释放。

后续 CI `49604319099` 在同类隔离拓扑继续完成 054 目录、055 历史写入与无源复核，以及 056 受限 Worker 心跳和读回。演练按下文的分角色授权流程进行，并核对原始派发指纹、零尝试终态和原生纳秒证据。通用 API 启写和启写后恢复继续按 4.4 验收。 [055 与 056 认证三库作业](https://github.com/bingocatlion/agent-task/actions/runs/49604319099)。

## 安装候选库 Runner 历史目录 054

锁定暂存、核验和运行账号，排空连接。使用候选库独立安装账号，通过 `MANTIS_EXECUTION_MYSQL_SCYLLADB_REVERSE_CANDIDATE_ADMIN_DSN` 接入。保留之前独立核验的暂存回执及其摘要。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-catalog \
  "${candidate_args[@]}" \
  -db-scylladb-reverse-verified-candidate-sha256 "$VERIFIED_CANDIDATE_SHA256" \
  > mysql-candidate-runner-history-catalog.json
```

核对回执版本为 54，并与 `execution_scylladb_runner_history_schema` 的摘要和时间一致。相同参数可恢复已提交回执。DDL 中断时保持离线，用原参数继续安装，再核验暂存回执和目标目录。SQL 054 准备精确事件时间与历史列。 [054 三库验收回执](scylladb-mysql-runner-history-catalog-054-verification-receipt.json)

## 写入并独立核验 Runner 历史 055

沿用同一批次、候选和已独立核验的暂存回执。确认 SQL 054 已完成。安装 SQL 055 时锁定暂存、核验和运行账号并排空连接。通过候选库安装账号运行初始化，核对回执版本 55 和发布摘要。

```bash
reconcile_args=(
  "${candidate_args[@]}"
  -db-scylladb-reverse-verified-candidate-sha256 "$VERIFIED_CANDIDATE_SHA256"
)
./mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-init \
  "${reconcile_args[@]}" > mysql-candidate-reconciliation-catalog.json
```

给暂存账号追加 `runners`、`runner_tasks`、`runner_task_events` 和 `execution_scylladb_reverse_reconciliation` 的逐表 `INSERT` 权限。仅解锁暂存账号。首次写入通过原连接核对冻结的 MySQL 和封存的 ScyllaDB。历史和回执在同一事务提交。重复执行同一命令可取回既有回执，已提交批次可以断开两端源连接后重放。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-stage \
  "${reconcile_args[@]}" > mysql-candidate-reconciliation.json
# 锁定暂存账号并排空其连接后，解锁独立核验账号。
./mantis-execution -db-driver mysql -db-action migration-scylladb-reconcile-verify \
  "${reconcile_args[@]}" > mysql-candidate-reconciliation-verified.json
cmp mysql-candidate-reconciliation.json mysql-candidate-reconciliation-verified.json
```

独立核验只需候选只读连接。对账报告保留行数、已退役会话数量、原生快照及 Runner 历史摘要。核对后锁回只读账号。候选运行账号和两端源写入保持锁定，等待独立的启写决策。 [055 三库验收回执](scylladb-mysql-runner-history-055-verification-receipt.json)

## 056 受限 Worker 启写演练

沿用 055 已核验的批次与候选库。依次用候选安装账号执行 `migration-scylladb-return-init`、独立核验账号执行 `migration-scylladb-return-bind`，再由交接账号执行 `migration-scylladb-return-authorize` 或 `migration-scylladb-return-abort`。绑定须同时连接冻结的原 MySQL 和现有 ScyllaDB 核验与管理账号，由管理账号写入唯一绑定。完成绑定后才关闭并清退 ScyllaDB 管理账号。各步骤切换候选账号时锁回前一账号并排空连接。交接账号使用 `MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN`，在围栏读取权限之外，只在 `execution_scylladb_reverse_handoff` 表上授予 `INSERT`。

首次决定前保持原 MySQL 的持久 `super_read_only`，清退 ScyllaDB 上包括 DBA 在内的非审计连接并禁用其登录。独立 ScyllaDB 只读审计账号使用 `MANTIS_EXECUTION_SCYLLADB_RETURN_AUDITOR_PASSWORD`，无继承角色，具有执行 keyspace 的 `SELECT`、全部角色的 `DESCRIBE` 和审计所用 `system.config`、`system.clients`、`system.batchlog`、`system.paxos` 的 `SELECT`。同参数重放读取原决定。用独立只读账号执行 `migration-scylladb-return-verify` 并逐字节核对终态。

首次决定核对 `maintenance_socket=ignore`、`alternator_port=0`、`alternator_https_port=0`、`permissions_validity_in_ms=0` 和 ScyllaDB 精确角色清单。清单包括原管理员、暂存账号、核验账号、仍存在的已退役 Worker 账号及新审计账号。仅新审计账号可登录。

```bash
return_args=(
  "${reconcile_args[@]}"
  -db-scylladb-return-verified-reconciliation-sha256 "$(shasum -a 256 mysql-candidate-reconciliation-verified.json | awk '{print $1}')"
  -db-scylladb-return-operator-account "$CANDIDATE_OPERATOR_ACCOUNT"
  -db-scylladb-return-runtime-account "$CANDIDATE_RUNTIME_ACCOUNT"
  -db-scylladb-return-source-auditor "$SCYLLA_RETURN_AUDITOR"
)
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-init "${return_args[@]}" > mysql-candidate-return-catalog.json
# 按步骤启用候选核验账号和 ScyllaDB 管理连接。
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-bind "${return_args[@]}" > mysql-candidate-return-binding.json
# 清退 ScyllaDB 非审计账号并切换候选交接账号。独立中止演练使用 migration-scylladb-return-abort。
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-authorize "${return_args[@]}" > mysql-candidate-return.json
# 锁回候选交接账号，再启用独立核验账号。
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-verify "${return_args[@]}" > mysql-candidate-return-verified.json
cmp mysql-candidate-return.json mysql-candidate-return-verified.json
```

中止时保持候选运行账号锁定。授权时仅在独立演练中启用回执指定的候选运行账号。通过 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN` 提供专用连接，将已核验回执的 `.binding.candidateIdentitySha256` 和完整文件 SHA-256 分别作为 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256` 与 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256`。保留回执末尾换行，清除普通 MySQL DSN。运行 `mantis-execution -db-driver mysql -role worker` 后核对 `/api/health` 的 Worker 角色、对应 PID 的 `engine_instances` 心跳续期及 SIGTERM 后清除。该账号只可写入心跳与 `projects.name`，API 和 `all` 角色在监听前被拒绝。通用执行切换和候选新写入的回退继续按 4.4 验收。 [056 真库回执](scylladb-return-056-worker-process-verification-receipt.json)

### 停止候选 Worker 后核对此次已提交的状态

停止并排空候选 Worker，锁定候选运行、暂存和交接账号，再由候选维护账号启用持久 `super_read_only`。原 MySQL 和 ScyllaDB 保持 056 封存状态。候选只读核验账号使用 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN`。它需要既有独立核验权限，另授 `FLUSH_TABLES` 以及 `performance_schema.replication_applier_status` 和 `performance_schema.persisted_variables` 的精确 `SELECT`。

```bash
RETURN_AUTHORIZATION_SHA256=$(shasum -a 256 mysql-candidate-return-verified.json | awk '{print $1}')
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-post-write-audit \
  "${return_args[@]}" -db-scylladb-return-verified-authorization-sha256 "$RETURN_AUTHORIZATION_SHA256" \
  > mysql-candidate-post-write-audit.json
```

命令在同一候选只读快照内核对 055 历史、项目名称净变化和已过期心跳。存在活心跳、非授权业务变化、失效围栏或中止回执时拒绝出具报告。报告记录现有状态及摘要。056 没有写前事务日志锚点，已被覆盖的写入和已删除的心跳不在报告中。保留三个库的围栏，实际迁回和恢复写入按原回退验收执行。

v3 在隔离三库通过 054/055 对账、056 授权及写后审计，耗时 55.81 秒。另一套全新三库通过 056 中止，耗时 41.09 秒。源库持久围栏和原 ScyllaDB 登录退役均在决定前复核。 [v3 三库启写与审计回执](scylladb-mysql-native-issue-return-live-verification-receipt.json)。

### 原 ScyllaDB 恢复权限验收门槛

v25 反向源封存会禁用原 Worker 写入并清退其连接。随后执行 056 时，最后一个管理连接也会退出，所有可写登录均禁用，只有精确绑定的只读审计账号可登录，维护 socket 必须关闭。已发布的封存与授权检查继续要求这些条件。候选 MySQL 完成写后审计和持久停写后，如何从这个终态受理原 ScyllaDB 的短时恢复权限，仍需单独验收。

原生 Issue v3 使用已封存的 v26 Issue 目录和独立的 027 恢复发行版。027 新增专用项目恢复账本，原 Issue 派发目录和记录仍纳入原快照复核。旧 v25 源继续使用原 026 恢复发行版。两条路径都要求精确绑定原 MySQL、候选 MySQL、056 授权及写后审计。候选只读账号必须具备写后审计所需的读取和锁权限。恢复期间两个 MySQL 保持持久停写。

通过隔离管理连接受理恢复角色后，依次运行以下命令。v3 从 `return_args` 继承 `-db-scylladb-reverse-format=3`。只有安装目录阶段使用原绑定管理员。安装后清退管理员，启用仅能操作项目表和恢复账本的独立恢复账号。应用使用 `MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD`。完成后禁用该账号并排空连接，再用原审计账号独立复核。

```bash
restore_args=(
  "${return_args[@]}"
  -db-scylladb-return-verified-authorization-sha256 "$RETURN_AUTHORIZATION_SHA256"
  -db-scylladb-return-post-write-audit-sha256 "$(jq -er .auditSha256 mysql-candidate-post-write-audit.json)"
  -db-scylladb-return-restorer "$SCYLLA_RESTORER"
)
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-restore-catalog \
  "${restore_args[@]}" > scylla-restore-catalog.json
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-restore-project \
  "${restore_args[@]}" > scylla-restore-project.json
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-restore-verify \
  "${restore_args[@]}" > scylla-restore-project-verified.json
cmp scylla-restore-project.json scylla-restore-project-verified.json
```

核对目录回执版本、发行摘要和恢复账本表 ID，核对恢复回执中的项目版本只增加一次。恢复范围是本次已审计的项目名称变更。独立复核后原 Worker 继续封存，恢复接管需单独的终态决定。

v27 在回环开发节点通过目录续跑、Issue 资料保全和普通运行时拒绝等组件用例。随后在 ARM64 CI 通过认证三库的权限受理、实际回写和独立只读复核。三库用例耗时 122.25 秒，恢复步骤耗时 66.02 秒。恢复后两个 MySQL 保持停写，ScyllaDB 临时恢复账号和原管理员均已退役。原 Worker 重新接管继续按 4.4 验收。 [v27 组件回执](scylladb-native-issue-project-restore-v27-component-receipt.json) · [v27 三库真库回执](scylladb-native-issue-project-restore-v27-live-receipt.json)。

当前单机隔离组件使用已验证的 2025.1.17 TLS 镜像和一个预先存在的夹具管理员。组件用独立的账号复核 v26 安装后的项目版本 CAS、恢复账本与旧围栏，实际恢复账号只有项目表和 v26 账本的 `SELECT`、`MODIFY`，验证前退役。该组件已在隔离认证 TLS 单节点通过，耗时 11.85 秒，同时核对原围栏和角色退役后的拒登。 [v26 TLS 组件回执](mantis-scylla-v26-tls-r5-verification-receipt.json)。056 的真实回执只覆盖候选 Worker 的授权与中止，原 056 终态到 v26 的权限受理、三库恢复和原 Worker 重启仍须验收。

2025.1.17 的维护 socket 实现拒绝角色管理，重启也不会重新启用已经持久禁用的管理员。维持现有封存记录、角色状态和备份，原库恢复可沿以下任一路径另行取证。 [2025.1.17 维护 socket 角色实现](https://github.com/scylladb/scylladb/blob/scylla-2025.1.17/auth/maintenance_socket_role_manager.cc) [2025.1.17 默认角色初始化](https://github.com/scylladb/scylladb/blob/scylla-2025.1.17/auth/standard_role_manager.cc)

- 验证受支持的维护控制面。从新的一次性隔离卷验证版本 2026.2.12 的官方镜像，arm64/v8 使用 `scylladb/scylla@sha256:8b053780fac7864c5609109f1b4624427b48dd2a07884bfac0e7cf4d4c8aac5e`。在正常集群模式中启用私有 Unix socket。该版本仅在加入集群后启用角色操作，维护模式中的 socket 仍拒绝角色操作。测试使用受控本机管理员、私有 socket 目录和单独连接的审计端，逐阶段验证业务网络关闭、旧账号和 Worker 会话不能复用、原 MySQL 及候选 MySQL 持久停写。通过 `ALTER ROLE ... WITH LOGIN` 验证同一绑定测试管理员的短时登录、版本与证书不变、仅恢复两张表的权限，完成后退役恢复账号、清退管理员、关闭 socket，再由独立审计账号复核。失败时保留两端写入围栏和原收据。固定镜像的 socket、同卷重启和 v3 三库恢复已在上述隔离验收中通过。 [官方镜像清单](https://hub.docker.com/v2/repositories/scylladb/scylla/tags/2026.2.12) [2026.2 维护 socket](https://docs.scylladb.com/manual/branch-2026.2/operating-scylla/admin-tools/maintenance-socket.html) [2026.2.12 角色操作源码](https://github.com/scylladb/scylladb/blob/scylla-2026.2.12/auth/maintenance_socket_role_manager.cc#L72-L112) [2026.2.12 入群前后控制面](https://github.com/scylladb/scylladb/blob/scylla-2026.2.12/main.cc#L2174-L2193)
- 如果部署需要保留受审计的恢复控制面，应在 056 决定前通过未来明确版本登记它。绑定库身份、允许操作、审计者、触发条件和退役条件。控制面必须从候选启写到停写读回之间持续隔离，不能替任何运行账号获取 ScyllaDB 写权限。仅在原 MySQL 与候选 MySQL 的持久停写及最后一次 056 回执复核后受理 v26。分别测试错误身份、并发或重放、授权中断、旧进程恢复和事后证明。现有 056 照常只接受当前审计账号清单。

两条路径均需独立核对恢复前后的原历史、项目版本与账本，证实普通 Worker 和旧凭据仍关闭。最终运行写入接管进一步依赖单写入方的独立终态决定。

### v27 恢复后的 Worker 接管预检

继续使用独立 ScyllaDB 审计连接和两端 MySQL 的只读连接。选择一个 ScyllaDB 上尚未创建的新角色。预检重新复核恢复后的项目、原生历史和两套 MySQL 的停写状态，并绑定已单独核验的恢复回执与新角色。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-recommission-plan \
  "${restore_args[@]}" \
  -db-scylladb-return-recommission-role "$NEW_SCYLLA_WORKER" \
  -db-scylladb-return-verified-restore-sha256 "$(shasum -a 256 scylla-restore-project-verified.json | awk '{print $1}')" \
  > scylla-recommission-plan.json
```

报告中的 `runtimeWriterAuthorized` 保持为 `false`。授权阶段须再次核验同一范围及围栏，写入 Worker 无法修改的独立终态记录。旧凭据保持退役。首次启写和业务写入后的重启分别验收，后者依据独立授权和允许变化的业务状态复核。普通 API 回切继续按 4.4 验收。

### v28 写入接管终态记录

由只读审计方独立重放预检并核对回执。两个 MySQL 保持持久停写，原 Worker 和 v27 恢复账号维持停用。通过已隔离的短时维护操作启用原绑定管理员，安装专用 v28 目录。该发行版追加独立授权表，保留 v27 恢复账本，继续使用原两套数据库的只读凭据复核。

```bash
recommission_args=(
  "${restore_args[@]}"
  -db-scylladb-return-recommission-role "$NEW_SCYLLA_WORKER"
  -db-scylladb-return-verified-restore-sha256 "$(shasum -a 256 scylla-restore-project-verified.json | awk '{print $1}')"
  -db-scylladb-return-verified-recommission-plan-sha256 "$(shasum -a 256 scylla-recommission-plan.json | awk '{print $1}')"
)
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-recommission-catalog \
  "${recommission_args[@]}" > scylla-recommission-catalog.json
```

再次隔离 ScyllaDB，退役管理员和管理连接，创建独立决策角色，仅授予 `mantis_execution_mysql_worker_recommission` 的 `SELECT` 和 `MODIFY`。这时拟用 Worker 角色须尚未创建。恢复受控监听后，以只读审计账号复核目录、历史、项目快照和两端 MySQL 围栏，同时通过 `MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_DECISION_PASSWORD` 注入决策角色凭据。终态采用条件写入，同一决定可重放，另一个决定被拒绝。

```bash
decision_args=("${recommission_args[@]}" -db-scylladb-return-recommission-decision-role "$SCYLLA_DECISION_ROLE")
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-recommission-authorize \
  "${decision_args[@]}" > scylla-recommission-decision.json
```

隔离节点，删除决策角色并清退会话。恢复受控监听后，仅用原审计账号复核行内容、目录标识和两个停写围栏。独立核验应逐字节复现终态回执。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-recommission-verify \
  "${decision_args[@]}" > scylla-recommission-decision-verified.json
cmp scylla-recommission-decision.json scylla-recommission-decision-verified.json
```

终态回执绑定待接管角色。后续的角色启用、Worker 首次心跳和业务写入后重启需要单独的启动门禁与验收。普通 API 回切继续按 4.4 验收。 [ScyllaDB 条件写入](https://docs.scylladb.com/manual/stable/features/lwt.html) · [ScyllaDB CQL 权限](https://docs.scylladb.com/manual/stable/operating-scylla/security/authorization.html)。

### 新 Worker 角色准入核验

独立确认 v28 终态回执后，使用隔离维护操作创建回执中的新 Worker 角色。授予该角色对专用密钥空间的读取权限，以及 `MySQLScyllaWorkerGrantTables()` 定义的固定 Runner 写权限。原管理员、原 Worker 和恢复账号保持停用，决策角色保持删除。将新 Worker 密码注入 `MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_WORKER_PASSWORD`，保留既有审计与两个 MySQL 的只读凭据。

```bash
./mantis-execution -db-driver mysql -db-action migration-scylladb-return-recommission-worker-check \
  "${decision_args[@]}" \
  -db-scylladb-return-verified-recommission-decision-sha256 "$(shasum -a 256 scylla-recommission-decision-verified.json | awk '{print $1}')" \
  > scylla-recommission-worker-check.json
```

准入核验验证实际登录、有效权限、退役角色清单和两个 MySQL 围栏。它从 053 归档按物理表 ID 重建 v26 封存摘要，再对比恢复后的项目与原生历史。回执中的 `workerLoginVerified` 表示该角色通过首次启动前的只读核验。首次心跳、固定 Runner 执行以及新增业务记录后的重启继续按 4.4 验收。

### 启动已授权的 Worker 进程

在恢复后的项目仍与已验收的历史一致时，用独立验证的 v28 终态文件设置启动摘要。使用同一个审计角色、新 Worker 密码与两个 MySQL 只读连接。启动时从 ScyllaDB 终态记录和原围栏重建交接范围，核对两套 MySQL 持久停写，再在持锁期间发布第一个心跳。

```bash
export MANTIS_EXECUTION_SCYLLADB_RECOMMISSION_WORKER_AUTHORIZATION_SHA256
MANTIS_EXECUTION_SCYLLADB_RECOMMISSION_WORKER_AUTHORIZATION_SHA256="$(shasum -a 256 scylla-recommission-decision-verified.json | awk '{print $1}')"
export MANTIS_EXECUTION_SCYLLADB_RECOMMISSION_WORKER_AUDITOR_USERNAME="$SCYLLA_RETURN_AUDITOR"
./mantis-execution -db-driver scylladb -role worker -worker-concurrency 1
```

日志中的 `schema_version=28` 和持久心跳确认进入专用 Worker 入口。Worker 在首个心跳的启动窗口内就绪，定期核对续期窗口，发现心跳失效时停止排程。退出时清除自身心跳。恢复基线的正常启动、并发拒绝和干净重启已通过三库验收。工作负载输入为空时，专用 Worker 只发布与续期心跳。 [Worker 进程验收回执](scylladb-worker-process-v28-live-receipt.json)。

### 已暂存的单项固定 Runner 工作

三库验收夹具在隔离维护窗口中通过既有接收接口暂存一项固定 Runner 工作，保存提交返回的 Run ID 和派发指纹。关闭暂存会话并恢复封存的角色清单后，把两个准确值一同提供给专用 Worker。

```bash
export MANTIS_EXECUTION_SCYLLADB_RECOMMISSION_WORKER_WORKLOAD_RUN_ID="$STAGED_RUN_ID"
export MANTIS_EXECUTION_SCYLLADB_RECOMMISSION_WORKER_WORKLOAD_FINGERPRINT="$STAGED_DISPATCH_FINGERPRINT"
./mantis-execution -db-driver scylladb -role worker -worker-concurrency 1
```

该门禁接受原有 Runner 上的一项排队工作，或同一项成功执行并清理后的持久状态。核验时对照全部原生归档行，并逐项验证该 Run 的派发、授权、任务、清理、队列和索引。隔离三库中，真实 Runner 通过原有会话领单，执行 shell、回写结果并清理工作区。Worker 重启后读回原结果。普通 API 回切、多任务与中断恢复按 4.3 和 4.4 继续验收。 [固定工作负载验收回执](scylladb-worker-workload-v28-live-receipt.json)。

### v29 普通执行服务回切

先停止 v28 Worker 并确认它的心跳已移除。原 MySQL 与回迁 MySQL 均保持持久停写。用现有 v28 审计与 Worker 凭据生成只读计划，指定两个此前未创建的角色。保留计划文件原始字节，摘要包括末尾换行。

```bash
cutover() {
  local action="$1"
  shift
  ./mantis-execution -db-driver scylladb -db-action "$action" \
    -db-scylladb-cutover-api-role "$SCYLLA_CUTOVER_API_ROLE" \
    -db-scylladb-cutover-worker-role "$SCYLLA_CUTOVER_WORKER_ROLE" "$@"
}
cutover migration-scylladb-return-cutover-plan > scylla-cutover-plan.json
cutover_plan_sha="$(shasum -a 256 scylla-cutover-plan.json | awk '{print $1}')"
```

复核报告中的两个 MySQL 身份、ScyllaDB keyspace、物理表身份和拟用角色表级权限。隔离节点并退役 v28 Worker 登录。安装阶段保留原两库只读连接、v28 授权摘要、审计账号及固定工作负载参数。通过既有密钥注入提供安装 DBA 密码，移除 v28 Worker 密码。

```bash
cutover migration-scylladb-return-cutover-catalog \
  -db-scylladb-cutover-verified-plan-sha256 "$cutover_plan_sha" > scylla-cutover-install.json
cutover_install_sha="$(shasum -a 256 scylla-cutover-install.json | awk '{print $1}')"
```

安装完成后清退 DBA 会话并停用登录。建立独立签发角色，只授予 `SELECT` 和 `MODIFY` 于 `mantis_execution_mysql_runtime_cutover`，不授予继承角色。通过 `MANTIS_EXECUTION_SCYLLADB_RETURN_CUTOVER_DECISION_PASSWORD` 提供签发密码。两个正式写入角色继续保持未创建。

```bash
cutover_authority() {
  cutover "$1" \
    -db-scylladb-cutover-verified-plan-sha256 "$cutover_plan_sha" \
    -db-scylladb-cutover-verified-install-sha256 "$cutover_install_sha" \
    -db-scylladb-cutover-decision-role "$SCYLLA_CUTOVER_DECISION_ROLE"
}
cutover_authority migration-scylladb-return-cutover-authorize > scylla-cutover-decision.json
```

签发后停用签发角色、清退其会话并移除签发密码。独立审计会话应逐字节复现终态回执。核对通过后，按回执内的 `apiGrants` 和 `workerGrants` 分别授予 keyspace 读取权限及列明的数据表写权限。两者均无迁移账本和授权表的写权限。

```bash
cutover_authority migration-scylladb-return-cutover-verify > scylla-cutover-verified.json
cmp scylla-cutover-decision.json scylla-cutover-verified.json
shasum -a 256 scylla-cutover-verified.json
```

API 和 Worker 各用独立进程环境。提供已有 ScyllaDB TLS 连接配置、保留的审计账号和两套只读 MySQL 连接，并按下表注入 v29 配置。

| 环境变量 | 值 |
| --- | --- |
| `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_USERNAME` | 该进程绑定的 API 或 Worker 角色 |
| `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_PASSWORD` | 该进程的角色密码 |
| `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_AUTHORIZATION_SHA256` | 独立核验回执的 SHA-256 |
| `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_AUDITOR_USERNAME` | 原 ScyllaDB 审计角色 |
| `MANTIS_EXECUTION_SCYLLADB_RETURN_AUDITOR_PASSWORD` | 原审计角色密码 |
| `MANTIS_EXECUTION_MYSQL_SCYLLADB_SOURCE_DSN` | 原 MySQL 只读连接 |
| `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN` | 回迁 MySQL 只读连接 |

移除该进程环境中的 v28 Worker、迁移、DBA 和通用 CQL 登录密码。分别执行 `./mantis-execution -db-driver scylladb -role api` 和 `./mantis-execution -db-driver scylladb -role worker`。检查日志中的 `schema_version=29`、两个独立的进程心跳和 API 响应。正式写入后需要回退时，先停止并清退两个运行角色，保持两套 MySQL 停写，保留新的 ScyllaDB 运行、任务及审批证据，再对账并依次验证唯一写入方。保留对应快照与核验回执。

### v3 三库恢复验收夹具

`e2e/mantis/scylladb-restore-socket-fixture.py` 管理一次性 ScyllaDB 节点。它要求本机预缓存上述固定摘要的 arm64 镜像。分别准备绑定回环端口的原 MySQL 和候选 MySQL，确认实例 UUID 不同。原库夹具账号额外获得 `PERSIST_RO_VARIABLES_ADMIN`，供故障注入验证失去持久围栏时拒绝写入。候选只读账号使用写后审计所需权限。

ScyllaDB 2026.2.12 夹具先在无网络的节点中检查角色列表为空，再通过维护 socket 创建首个测试管理员。公开仓库的 `Mantis ScyllaDB v27 restore` 工作流可通过 `codex/mantis-scylla-restore/**` 验收分支启动同一三库测试，记录被测提交、二进制摘要和脱敏日志。 [ScyllaDB 首个管理员创建文档](https://docs.scylladb.com/manual/branch-2026.2/operating-scylla/security/create-superuser.html)。

在 `/private/tmp` 下创建权限为 `0700`、名称以 `mantis-scylla-restore-socket.` 开头的独立目录，通过 `MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_SCRATCH` 指定路径。其中的 `tls/ca.crt`、`tls/node.crt` 和 `tls/node.key` 供节点使用，证书必须验证 `localhost`，私钥用 `0600` 保存。`MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_PORT` 使用可用的宿主回环端口。

在日常注入测试凭据的环境中设置下列选项。其余连接和密码通过现有 `MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_*` 夹具环境变量传入。`MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_CLI` 指向从同一版本构建的原生 `mantis-execution` 可执行文件。ScyllaDB 主机用 `127.0.0.1`，端口与控制器一致，数据中心为 `datacenter1`，TLS 服务器名用 `localhost`。固定 keyspace 和登录名见下列命令。管理员、暂存和复核分别使用随机生成的独立 48 位十六进制密码。

```bash
controller="$(pwd)/e2e/mantis/scylladb-restore-socket-fixture.py"
trap '"$controller" cleanup' EXIT
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_KEYSPACE=mantis_test_mysql_scylla_stage
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_ADMIN_USERNAME=cassandra
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_STAGE_USERNAME=fixture_stage
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_VERIFY_USERNAME=fixture_verify
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_NATIVE_ISSUE_DISPATCH=1
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_NATIVE_ISSUE_RETURN=authorize
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_POST_WRITE_AUDIT=1
export MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_RESTORE_CONTROL="$controller"
"$controller" bootstrap
go test -p 1 -ldflags='-s -w' -count=1 -timeout=9m -v ./cmd/agentflow -run '^TestMySQLScyllaReverseNativeIssueDispatch$'
```

Go 用例在每次角色切换前后复核两个 MySQL 的持久停写。控制器只操作该次验收创建的带所有权标签的容器、网桥和数据卷。控制阶段使用无网络的容器，业务 TLS 端口关闭。回到产品阶段前关闭私有 socket，保留同一数据卷和节点身份。最后逐字节核对恢复提交和独立复核回执，验证恢复账号与原管理员已退役。
