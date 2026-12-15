# MongoDB 反向迁移源围栏

本流程适用于已有 `mysql-mongodb-project-handoff` 授权回执的隔离 MongoDB 执行候选库。封存把当前执行内容绑定到原项目、批次、MySQL 源身份、MongoDB 候选身份、复制集 ID 与精确授权回执。独立复核重新读取原 MySQL 源绑定和运行后 MongoDB 数据，并返回与封存逐字节相同的 JSON。

## 封存前

1. 保留原 MySQL 的持久 `super_read_only`。沿用正向交接时的专用 MySQL 读取账号。两个命令均在操作期间获取并检查 MySQL 全局读锁。
2. 停止并排空候选 Worker。用多数派写关注和日志持久化删除已授权的 MongoDB 运行账号。确认原有会话和事务都已结束。原 DBA 在两个围栏命令执行期间保持离线维护窗口，不进行并发管理写入。
3. 独立记录原候选复制集的 `rs.conf().settings.replicaSetId`。保留正向 `migration-mongodb-verify` 输出及授权输出，计算各自包含末尾换行符的原始文件 SHA-256。
4. 只保留候选 DBA、独立核验账号和封存执行账号。核验账号保留原正向核验权限，额外授予集群级 `inprog` 与 `replSetGetConfig`。把原暂存账号的原生数据及日志写权限替换为 `execution_mysql_migration_runtime_fence_v1` 单集合的 `insert`，保留读取权限和新增的集群审计权限，同时授予核验账号认证库上的 `viewUser`。命令会独立检查核验账号的继承权限。账号变更使用 `{w: "majority", j: true}`。

## 运维命令

使用环境提供角色专用连接。`MANTIS_EXECUTION_MYSQL_MONGODB_SOURCE_DSN` 用于原冻结 MySQL，`MANTIS_EXECUTION_MONGODB_REVERSE_FENCE_URI` 用于封存执行账号，`MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI` 用于独立复核账号。两个动作共用下列参数。

```sh
set -- \
  -db-driver=mongodb \
  -db-project="$PROJECT_ID" \
  -db-migration-batch="$FORWARD_BATCH_ID" \
  -db-migration-source-sha256="$FORWARD_SOURCE_SHA256" \
  -db-mongodb-source-identity-sha256="$MYSQL_SOURCE_IDENTITY_SHA256" \
  -db-mongodb-candidate-database="$MONGODB_CANDIDATE_DATABASE" \
  -db-mongodb-journal-database="$MONGODB_JOURNAL_DATABASE" \
  -db-mongodb-candidate-identity-sha256="$MONGODB_CANDIDATE_IDENTITY_SHA256" \
  -db-mongodb-candidate-admin-account="$DBA_ACCOUNT" \
  -db-mongodb-candidate-stage-account="$STAGER_ACCOUNT" \
  -db-mongodb-candidate-reader-account="$READER_ACCOUNT" \
  -db-mongodb-candidate-runtime-account="$RUNTIME_ACCOUNT" \
  -db-mongodb-verified-receipt-sha256="$VERIFIED_FORWARD_STAGE_SHA256" \
  -db-mongodb-reverse-authorization-sha256="$FORWARD_AUTHORIZATION_SHA256" \
  -db-mongodb-reverse-replica-set-id="$MONGODB_REPLICA_SET_ID"

mantis-execution -db-action=migration-mongodb-reverse-fence "$@" > mongodb-reverse-source-fence.json
```

封存提交多数派持久标记。保留返回的文件，计算包含末尾换行符的 SHA-256。在提供后续复核前，用多数派写关注和日志持久化删除封存执行账号。

```sh
mantis-execution -db-action=migration-mongodb-reverse-fence-verify "$@" \
  -db-mongodb-reverse-fence-sha256="$REVERSE_FENCE_SHA256" > mongodb-reverse-source-fence-verified.json
cmp mongodb-reverse-source-fence.json mongodb-reverse-source-fence-verified.json
```

如果封存命令因提交回执丢失或提交后复核失败退出，先排除阻断条件，再用相同参数重放封存。提交的围栏已经阻止旧 Worker 授权启动。复核拒绝仍存在的运行账号或封存账号、活跃 Worker、未结束的事务、可被 TTL 删除的数据、意外执行集合、授权项目范围变动及已封存内容漂移。

封存回执只记录源围栏和 BSON 内容指纹。运行后 MongoDB 记录仍需逐项验证项目和运行关系，并实现精确的 MySQL 行转换、事务暂存、独立对账和目标写入交接。正式切换及 4.4 回退验收继续保持开放。
