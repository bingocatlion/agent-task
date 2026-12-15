# MongoDB 到 MySQL 的反向暂存输入

先完成 [MongoDB 源围栏](mongodb-mysql-reverse-source-fence.md)，并保留封存回执的精确 SHA-256。使用相同的核验账号、原 MySQL 读取账号及参数运行只读反向预检。

```sh
mantis-execution -db-action=migration-mongodb-reverse-plan "$@" \
  -db-mongodb-reverse-fence-sha256="$REVERSE_FENCE_SHA256" > mongodb-mysql-reverse-plan.json
```

预检在 MongoDB 同一份多数派快照内重验围栏和授权，并持有原 MySQL 全局读锁直到复核结束。报告包含原项目、批次、运行、授权和围栏绑定、各 MySQL 表行数及暂存输入摘要。程序内的 `ReadMongoMySQLReverseStageInput` 需要精确摘要，返回与 PostgreSQL 反向暂存共享的 MySQL 类型化行。预检不输出记录正文或产物字节。

原生前向证明使用已有暂存回执校验。原 MySQL 行保留派发封存和删除回执、稀疏事件序号、SQL NULL、JSON null、历史版本和产物字节。MongoDB 原有锚点和运行发生无法证明的变更时禁止导出。已授权项目名称变更可以进入 MySQL 项目行，条件是在副本中恢复原冻结 MySQL 名称或旧 BSON 中缺省的名称字段后，精确重算出原生暂存摘要。无法重建的历史 BSON 不接受推测。

前向回执为 v2 时，反向预检读取冻结的 MySQL v2 快照，按完整原 Run 清单核对历史。`originalRunIds` 列出原根运行，`counts.issue_dispatch_attempts` 与 `counts.tasks` 记录派发账本和 Task 的候选行数。源端读取原始关系行并核对 MongoDB 原生账本的精确字节和绑定。新前向批次在同一事务中保存原 Issue BSON 和摘要，反向预检会重算原有证据。

当封存快照包含可核验的原项目 Issue 手动首发或重跑时，使用 v3 反向清单。预检核对 Issue 的持久派发顺序、当前 Task、原回执和相关 Run。已导入 Task 的接续沿用原 ID 和派发代次。新建 Task 的原生代次 0 保留在 BSON 回执中，MySQL 任务账本从代次 1 开始。可查询的 SQL 时间列采用微秒精度，BSON 或 JSON 证据保留精确纳秒。已变更的 Issue 必须能由封存的派发记录解释，Runner 必须保留已完成撤销的最小标记。未结算派发、定时派发和无法证明的修改会阻止导出。

新增范围覆盖已释放名额且无租约的固定 Runner 根运行、原项目的新派发键、审批节点、事件、日志与遥测游标、原生附件及二进制分块。审批仍需关联原有账号与节点尝试。运行与事件的 SQL 时间列要求可精确写入 `DATETIME(6)`。运行照管的 MongoDB 锁计数和命令标识经过形状校验，MySQL 使用自己的锁实现。没有 MySQL 位置列的附件集合要求其原生顺序与 MySQL 暂存主键顺序相符。

新增或变更的 Runner 注册、任务、工作区、通知和未知记录需要各自的反向契约，遇到时预检失败。新增父子运行、未结算状态、未确认的运行删除、变动的原生历史、项目名称以外无法复原的业务元数据和超出 MySQL 精度的值同样会阻断预检。原 MySQL 继续作为冻结基线。预检成功后按[候选暂存与复核](mongodb-mysql-reverse-candidate.md)完成候选事务导入。
