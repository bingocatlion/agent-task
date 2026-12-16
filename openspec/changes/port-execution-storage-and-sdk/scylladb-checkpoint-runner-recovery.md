# SQL 060 原 Runner 恢复的授权边界

## 已实现的两段能力

`VerifyScyllaMySQLRecoveryHead` 在独立读取账户的事务结束后才返回同一条获批指针、053 与 055 的摘要、归属人、尝试、归档以及清理任务与物理凭据。旧版清理缺少本机凭据时拒绝恢复。读取结果本身没有启写权。

`Daemon.RecoverCheckpoint` 要求本地调用方提供 `RecoveryFence` 和限时授权。操作摘要、当前会话摘要、截止时间与上述全部信息共同确定控制帧的范围。Daemon 持有注册锁、运行目录互斥锁和原清理凭据的进程锁。独立连接沿用 Runner 出站认证和分块协议，仅接受这次上传、追加、提交和关闭。提交前再次核对有效期和目录，连同新物理身份和 `.mantis-recovery.json` 原子发布到 `runs/<原 Run>`，禁止替换已有目录。回执只包含授权范围摘要和新目录身份。失去确认时保留本地结果，重试不得覆盖。

## SQL 061 受信本机恢复控制器

仅适用于原 Runner 主机上可隔离执行迁移控制器、且运行负责人就是 Runner 所有人的场景。先停止常规 Daemon 和其他本机写者。该控制器需要访问两端只读证据和候选库完整历史，不能将这些凭据下发给普通 Runner、任务容器或用户进程。核对原主机和所有人后，在受信环境生成独立的一次性 Ed25519 密钥对，通过受信运维渠道核对公钥。这里依赖运维登记公钥，不提供硬件身份认证。普通注册令牌、历史会话与工作区控制帧都不能替代此密钥。

维护账户手动执行 `migrations/061_mantis_execution_mysql_scylla_runner_recovery.sql`。复用回切命令的项目、源库、候选库、053 和 055 核验摘要及账户参数，操作员和运行账户必须使用独立的恢复专用账户。两者均需原候选 reader 的盘点和只读权限，额外分别只允许 INSERT 到 `execution_scylladb_recovery_grant` 和 `execution_scylladb_recovery_receipt`。每步只解锁本步所用普通账户，排空其他连接。三个命令都要传入 `-db-recovery-run`、`-db-recovery-runner`、`-db-recovery-owner`、`-db-recovery-attempt` 和 `-db-recovery-public-key`（32 字节公钥的十六进制）。

1. `migration-scylladb-recovery-bind` 使用独立 reader（`MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN`）完整核验 SQL 060，使用已有 ScyllaDB 维护流程在封存记录旁对唯一目的地做条件插入。此操作占用原回切绑定槽，固定业务坐标、密钥摘要、候选和角色，无法更换。绑定前确认该候选只需恢复一个工作区。
2. 禁用并排空 ScyllaDB 所有非 auditor 登录，包括 DBA。后续两个命令沿用 056 的原 MySQL 持久停写检查及只读 auditor。用 `MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN` 执行 `migration-scylladb-recovery-issue`，指定固定的 `-db-recovery-until-ms`（Unix 毫秒，签发时最多 15 分钟）。仅原所有人仍有项目写权限、所有历史 Runner 离线、任务均已终结时，写入唯一授权。
3. 只在原主机受信控制器中向 `migration-scylladb-recovery-apply` 提供 `MANTIS_EXECUTION_RECOVERY_RUNTIME_DSN`、`MANTIS_EXECUTION_RECOVERY_ED25519_SEED`（32 字节种子的十六进制）、相同截止时间及 `-db-recovery-root`（原工作区绝对路径）。控制器在迁移锁内通过 `RecoveryTransaction` 持有租约，调用 Runner 包的 `RecoverOnHost`，直接流式读取当前归档，无需常规注册或网络控制帧。签名涵盖授权范围和新目录身份。核验时可用已留存授权、公钥及回执调用 `SignedRunnerRecovery.ValidFor`，无需私钥。

同一命令丢失结果时按原参数重试。发布前在清理凭据目录独占写入并同步 `publication.json`，再原子发布。已经发布时即使过期也仅核验两份签名记录和物理目录，补记同一回执。若存在发布标记但目录缺失、密钥丢失或过期前未完成发布，保持关闭并保留证据，不自动接管、删除或续期。现有 056、一般 Worker 和回切后写入仍不支持该候选。

## SQL 061 独立核验

完成恢复后锁定候选写账户、签发账户和恢复账户并排空连接。在候选 MySQL 持久设置 `super_read_only=ON`，再用独立 reader 执行 `migration-scylladb-recovery-verify`。沿用原存储、项目、核验摘要、账户和恢复坐标，公钥仍经受信渠道核对。候选 reader 使用 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN`，需要 `FLUSH_TABLES` 以及 `performance_schema.persisted_variables` 和 `performance_schema.replication_applier_status` 的 `SELECT` 权限。原 MySQL 保持持久停写，ScyllaDB 只保留已登记 auditor 的登录。核验从已提交授权读出原截止时间，只需公钥，允许在截止后独立执行。

候选在全局读锁和只读事务中重新对账，核对 053 和 055、完整获批归档、唯一目标绑定、一次性授权和签名回执。签名证明已经记录的发布结果。原目录当前状态由受信原主机的 `migration-scylladb-recovery-apply` 原参数重放另行核对。成功核验输出 `runtimeWriterAuthorized: false`。该回执可作为启写前证据，生产启写仍需独立裁决及覆盖后续业务写入的回退路径。

## 验收范围

`TestRunnerCheckpointRecoveryOnHost` 以真实本机清理和模拟权限验证发布、故障及重放。`TestMySQLScyllaProjectReverseRows` 的 `MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_ROWS=checkpoint-rework` 搭配 `MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_REVERSE_RETURN=recovery` 使用三库真实认证和本机发布，但先前清理凭据由夹具模拟。以上为测试设计，实际通过情况以独立验收记录为准。
