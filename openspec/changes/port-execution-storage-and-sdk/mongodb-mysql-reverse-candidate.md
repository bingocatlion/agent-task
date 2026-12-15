# MongoDB 到 MySQL 的隔离候选暂存

使用 [MongoDB 封存及类型化反向预检](mongodb-mysql-reverse-stage-input.md) 的精确围栏和 `sourceSha256`。目标使用与原 MySQL 不同 UUID 的隔离 MySQL 8.4 实例，按执行库正常流程初始化空发布目录。暂存行的时间列需支持 `DATETIME(6)`，调整精度时保留现有的列可空性、默认值和索引。候选库使用 MongoDB 专用账本。

v2 预检的候选必须应用 SQL 057。在独立暂存账号上为 `issue_dispatch_attempts` 增加逐表 `INSERT`，核验和运行账号按原流程只读派发账本。使用相同的 CLI 命令和源摘要。候选从已封存的来源选定 v2 清单，并把版本和作用域记录在暂存回执。后续复核和启写核对该回执及完整行摘要。空账本的 v1 批次沿用原格式和逐表授权。

v3 需要额外应用 SQL 058。初始化空候选的常规 SQL 目录后，保持暂存、核验和运行账号锁定，以维护账号运行下面的命令。维护连接通过受保护的 `MANTIS_EXECUTION_MYSQL_MONGODB_REVERSE_CANDIDATE_ADMIN_DSN` 提供。

```sh
mantis-execution -db-driver mongodb -db-action migration-mongodb-reverse-candidate-init \
  -db-mongodb-reverse-mysql-server-uuid "$CANDIDATE_UUID" \
  -db-mongodb-reverse-mysql-database "$CANDIDATE_DATABASE"
```

Make 对应目标为 `mantis-execution-db-mongodb-reverse-candidate-init`。通过 `MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_SERVER_UUID` 和 `MANTIS_EXECUTION_MONGODB_REVERSE_MYSQL_DATABASE` 提供候选身份。SQL 058 扩到完整的原 Task ID 列宽，并在 `execution_mongodb_return_issue_evidence` 保存原生派发回执和 BSON 证据。只对独立暂存账号增加该表的逐表 `INSERT` 权限。发布版本、SQL 摘要和应用时间随候选保留。后续暂存、核验和启动会重新审计已安装目录及回执。

```sql
CREATE TABLE execution_mongodb_reverse_migration_batches (
  slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
  receipt JSON NOT NULL
) ENGINE=InnoDB;
```

准备单独的暂存和核验账号。两者需要 `SHOW DATABASES`、执行目录的读取权限、`performance_schema.threads` 和 `performance_schema.replication_connection_configuration` 的读取权限，以及只读 `mysql.user` 的 `User`、`Host`、`account_locked`、`Super_priv`、`Create_user_priv`、`Grant_priv` 列。暂存账号额外获得清单关系和上述候选库账本的逐表 `INSERT` 权限。暂存期间锁定其他普通账号并清退连接，关闭事件与复制，确保 InnoDB 及已启用的二进制日志每次提交持久化。复核前锁定暂存账号并解锁独立核验账号。

沿用 MongoDB 反向预检的所有项目、批次、连接候选身份和回执绑定参数，并为下列命令补充目标参数。暂存账号连接串使用 `MANTIS_EXECUTION_MYSQL_REVERSE_STAGING_DSN`，核验账号使用 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN`。首次暂存保留原 MySQL 和 MongoDB 只读连接配置。原 MySQL 仍需保持持久 `super_read_only`，MongoDB 继续使用原封存的独立核验账号。

```sh
set -- "$@" \
  -db-mongodb-reverse-fence-sha256="$REVERSE_FENCE_SHA256" \
  -db-mongodb-reverse-source-sha256="$REVERSE_PLAN_SOURCE_SHA256" \
  -db-mongodb-reverse-mysql-server-uuid="$CANDIDATE_UUID" \
  -db-mongodb-reverse-mysql-database="$CANDIDATE_DATABASE" \
  -db-mongodb-reverse-mysql-writer-account="$CANDIDATE_WRITER_ACCOUNT" \
  -db-mongodb-reverse-mysql-reader-account="$CANDIDATE_READER_ACCOUNT"

mantis-execution -db-action=migration-mongodb-reverse-stage "$@" > mongodb-mysql-reverse-stage.json
mantis-execution -db-action=migration-mongodb-reverse-verify "$@" > mongodb-mysql-reverse-stage-verified.json
cmp mongodb-mysql-reverse-stage.json mongodb-mysql-reverse-stage-verified.json
```

事务先写入业务行和暂存回执，再读回全部列重算摘要。提交前再次校验 MongoDB 的封存快照、账户与复制集边界，以及仍持有全局读锁的原 MySQL 维护状态。非空目标、异源回执、闭包外的记录、行内容或来源状态漂移均会阻断。暂存应答丢失后可用同一参数重试，已提交的精确回执重放与独立核验均只需候选库连接。

候选标记保持执行进程处于离线暂存状态。后续运行账号授权、流量交接、生产回退及 4.4 的完整验收继续开放。
