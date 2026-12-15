# MongoDB 到 MySQL 的隔离 Worker 启写交接

基于 [MySQL 隔离候选暂存与复核](mongodb-mysql-reverse-candidate.md) 完成操作。保留独立核验的暂存 JSON 和包含末尾换行符的 SHA-256。始终保持原 MySQL 的持久 `super_read_only`，并保持源 MongoDB 旧运行账号撤销和 Worker 停止。

## 固定唯一目的地和 MongoDB 原生停写

在同一隔离 MongoDB 复制集，由可信 DBA 一次性向原执行围栏集合追加目的地记录。`candidate_server_uuid` 和 `candidate_database` 来自已复核的 MySQL 候选。其余字段分别来自原 MongoDB 授权、源封存、反向预检和 MySQL 暂存核验。若记录已经存在，只核对原绑定。改变绑定需另行批准恢复计划。

```javascript
const e = process.env
const proof = {
  _id: 'reverse-target',
  candidate_server_uuid: e.CANDIDATE_UUID,
  candidate_database: e.CANDIDATE_DATABASE,
  authorization_sha256: e.MONGODB_AUTHORIZATION_SHA256,
  fence_sha256: e.REVERSE_FENCE_SHA256,
  reverse_source_sha256: e.REVERSE_PLAN_SOURCE_SHA256,
  verified_stage_sha256: e.REVERSE_VERIFIED_STAGE_SHA256
}
db.getSiblingDB(e.MONGODB_CANDIDATE_DATABASE)
  .getCollection('execution_mysql_migration_runtime_fence_v1')
  .insertOne(proof, {writeConcern: {w: 'majority', j: true}})
```

MongoDB DBA 为独立复核账号增加 `config.user_writes_critical_sections` 单集合 `find` 权限。保持其他源账号和应用角色无 `bypassWriteBlockingMode` 权限，在有权限的同一隔离复制集主节点运行 MongoDB 原生用户停写命令。该命令等待多数派确认。反向交接只读核查全局停写状态。底层版本无法作出确证时，交接失败并保留围栏。能解除原生写阻断或绕过它的可信 DBA 保持在维护契约内。

```javascript
db.getSiblingDB('admin').runCommand({setUserWriteBlockMode: 1, global: true})
```

## 决策与独立复核

在隔离 MySQL 候选库建立终态账本。保持 Worker、暂存与核验账号锁定，只开放独立交接操作账号。该账号需要候选暂存核验的只读权限、`SHOW DATABASES`、同样的运行隔离元数据读取权限，以及下表的单表 `INSERT`。使用 `MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN` 提供连接。新决策沿用封存 MongoDB 的只读连接和原冻结 MySQL 的维护读取连接。

```sql
CREATE TABLE execution_mongodb_reverse_handoff (
  slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
```

沿用反向暂存命令的全部参数，再附加精确的交接操作、Worker 运行账号及独立暂存核验回执 SHA-256。下例提交启写授权。需要在启写前中止时执行 `migration-mongodb-reverse-abort`，两种决策共用一个终态位置。重放精确终态只需要隔离候选库。

```sh
set -- "$@" \
  -db-mongodb-reverse-mysql-operator-account="$CANDIDATE_OPERATOR_ACCOUNT" \
  -db-mongodb-reverse-mysql-runtime-account="$CANDIDATE_RUNTIME_ACCOUNT" \
  -db-mongodb-reverse-verified-stage-sha256="$REVERSE_VERIFIED_STAGE_SHA256"

mantis-execution -db-action=migration-mongodb-reverse-authorize "$@" > mongodb-mysql-reverse-handoff.json
```

提交终态后关闭并锁定交接账号，解锁独立核验账号，用 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN` 执行 `migration-mongodb-reverse-handoff-verify`。比较两个完整 JSON，并在启动 Worker 前重新锁定核验账号。核验命令检查独立候选原生数据和确定的终态，不连接旧库。

## 启写或中止后的状态

对已核实的 `authorized` 终态，只启用绑定的隔离 Worker 账号。该账号使用 `SELECT` 读取候选执行目录，具有 `SHOW DATABASES` 和与暂存核验相同的隔离元数据读取权限。业务权限为 `engine_instances` 的 `INSERT, UPDATE, DELETE` 和 `projects` 的 `UPDATE (name)`。积压执行、通用 API 和正式拓扑上线仍需另外验收。

仅通过 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN` 提供 Worker 连接，并将候选身份和精确终态回执哈希分别传给 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_CANDIDATE_SHA256` 和 `MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_AUTHORIZATION_SHA256`。以 `-db-driver mysql -role worker` 启动。普通连接、不同登录、其他进程角色和扩大写范围的权限都会被拒绝。

`aborted` 终态保留原 MySQL 持久停写、MongoDB 原生停写和旧 Worker 围栏，以及候选 MySQL 运行账号停写。后续恢复先选择并核对需要继续承载业务的完整数据快照，再在新的维护操作中明确授权。当前操作不会恢复旧 MongoDB 或重新绑定另一候选。已授权目标产生新写入后，再迁回源端须重新对账。生产回退及发布验收保持开放。
