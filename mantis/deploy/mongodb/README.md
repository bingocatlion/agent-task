# Mantis Hub MongoDB 探测与测试夹具

`db-probe -driver mongodb` 选择已初始化副本集的当前主节点，检查拓扑和逻辑会话，再通过 `snapshot` 读关注级别执行只读事务。事务使用 `majority` 提交选项。报告包含副本集名、主节点报告的数据成员与仲裁成员数、Wire 协议版本、TLS 校验和快照读取结果。成员数来自主节点的 `hello` 响应。[MongoDB `hello`](https://www.mongodb.com/docs/manual/reference/command/hello/) · [MongoDB Go 事务](https://www.mongodb.com/docs/drivers/go/current/crud/transactions/)

连接读取 `MANTIS_MONGODB_URI` 与可选的 `MANTIS_MONGODB_DATABASE`。目标库默认为 `mantis`。远程地址须使用验证证书和主机名的 TLS。未加密连接仅适用于环回测试，发现的成员也必须通过环回地址连接。探测使用现有应用库的迁移集合名称进行读取。它可以查空库，不创建集合或记录。业务运行需要后续的集合、事务和迁移验收。

Hub 启动时若探测到主节点支持 MongoDB 8.0 的跨集合 `bulkWrite`，可在允许整笔重试的任务租约事务中合并项目游标更新和事件插入。若主节点返回命令不存在、不受支持，或旧版解析器拒绝 `bulkWrite.errorsOnly` 字段，Hub 会中止本次事务，关闭当前存储实例的合批，并以两条原写入命令重跑整笔事务。进程重启时会重新探测。合批复用当前 BSON 迁移版本和存储凭证。 [MongoDB 8.0 事务操作](https://www.mongodb.com/docs/v8.0/core/transactions-operations/)

## 版本初始化与审计

配置副本集连接后，可以用仓库的数据库管理目标执行或审计迁移。初始化和升级共用迁移入口。只读审计报告已经确认的版本和待执行版本。中断后重新执行升级会继续核对已有集合、索引和账本，从 `prepared` 继续。

并发升级靠账本上的版本租约协调。持有者每 5 秒续租，停止续租后，其他实例可在 30 秒租期届满时接手。`db-status` 的 `attempts` 列出实例、尝试批次、起止时间与结果。运行中的尝试还显示租约截止时间。设置 `MANTIS_INSTANCE_ID` 可提供稳定的部署实例名。升级期间使用支持租约的版本执行迁移。

当前目标为 BSON 迁移 030。001 至 025 保留原校验和。006 增加 Agent 凭证和项目授权索引。007 增加 Runner 绑定和派发集合，以及按目标、任务尝试、派发键和到期时间查询的索引。008 增加启用自动派发的项目索引和项目内待处理派发索引。009 增加按仓库绑定保存的分支清单和分支权限集合。010 增加图谱构建、分支指针、提交快照及项目密钥校验标签。011 增加邀请、注册审批和到期查询目录。012 增加 OpenSpec 暂存、预览、密文分块及项目内容密钥标签。013 增加加密文档修订集合和版本查询索引。014 增加加密计划冲突队列和待审索引。015 增加记忆头、加密修订及作用域内的版本索引。016 增加记忆目录混合方向分页索引和检索词元索引。017 增加加密工作区文件冲突集合及按项目和机器分页的待审索引。018 增加精确版本固定集合和按文件年龄筛选的索引。019 增加租户、项目、仓库和密文摘要组成的快照引用索引。020 增加旧式规则的版本计数、不可变正文及项目绑定。021 增加新版规则集和不可变文件草稿版本。022 增加规则集发布回执、冻结清单和项目或仓库绑定。023 增加项目和仓库规则覆盖的集合及唯一索引。024 增加 Planner 规则委托和当前主凭证检索索引。025 增加工作区规则回执和按项目与主体的查询索引。旧版首枚凭证缺少代次和凭证 ID 时，兼容读取为代次 1 和 Agent ID。迁移状态报告列出每一版的校验和和确认状态。

026 增加按租户管理的写入栅栏。027 绑定源库冻结与原集合身份。028 保存源库封存证明。029 登记 PostgreSQL 回迁预约。030 保存回迁激活证明与写入代次。升级后可用 `mantis-db-status` 核对版本 030 和历史账本。

```sh
make mantis-db-init MANTIS_DB_DRIVER=mongodb
make mantis-db-status MANTIS_DB_DRIVER=mongodb
make mantis-db-upgrade MANTIS_DB_DRIVER=mongodb
```

Hub 业务服务可选择 MongoDB 驱动。启动前配置 `MANTIS_MONGODB_URI`、`MANTIS_TENANT_ID` 和 `MANTIS_OWNER_TOKEN`，再执行下列命令。

```sh
bin/mantis/mantis-hub serve -driver mongodb
```

默认模式 `MANTIS_MONGODB_SCHEMA_MODE=auto` 迁移并审计结构后才开放监听。若单独管理升级，先用迁移角色执行 `make mantis-db-upgrade MANTIS_DB_DRIVER=mongodb`，再用 `MANTIS_MONGODB_SCHEMA_MODE=audit` 启动。只审计模式在有待迁移或结构漂移时拒绝启动。应用服务仍需要读写业务集合及读取账本的权限。真实副本集、故障恢复和跨库往返的结果在第 6 节登记。

原生图谱接口通过 `mongodb.OpenWithOptions` 接收共享保护密钥文件和私有图谱对象目录。发布首先持久化已加密对象，随后提交 MongoDB 元数据。实际回收按项目独占图谱目录中的持久锁。发布、读取和预览使用共享锁。各实例需使用同一物理目录、支持跨实例互斥的文件系统和兼容的项目历史密钥。不同数据库各自使用独立目录。启用实际回收前，应升级所有写入实例并验收目标卷上的跨实例互斥。工作期间保留图谱锁文件。Hub 入口、共享卷故障及备份恢复仍在第 6 节跟踪。[Linux 文件锁](https://man7.org/linux/man-pages/man2/flock.2.html) · [Windows 文件锁](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-lockfileex)

执行组合知识清理时可提供稳定的 `request_id`。收到 `COMMIT_UNKNOWN` 或清理中途断开时，用原请求 ID 和参数续跑。后续重放返回原批次结果。存在未结算批次时，原生备份与恢复会拒绝继续。

服务通过 `MANTIS_CONTENT_KEY_FILE` 读取共享密钥文件，并通过 `MANTIS_GRAPH_BLOB_DIR` 配置图谱目录。OpenSpec 暂存文件和预览正文按项目隔离加密保存。单个文件至多一 MiB，分段包继续使用 32 MiB 的总量限制。

## 加密备份

备份覆盖配置的 MongoDB 应用库及该库引用的历史和当前图谱。为备份配置专用 keyring，并继续使用源 Hub 的内容密钥及图谱目录。备份目录由命令创建。

```sh
export MANTIS_MONGODB_BACKUP_KEY_FILE=/path/to/backup-keyring.json
make mantis-db-backup MANTIS_DB_DRIVER=mongodb MANTIS_BACKUP_DIR=/path/to/new-backup
```

命令分块加密 BSON，按清单认证所有文件，并保留图谱的原始密文。备份密钥和源内容密钥单独保存。

## 恢复到独立目标

将 URI 与库名指向尚未初始化的目标，并设置独立的目标图谱目录。使用该备份的原备份密钥和源内容密钥。恢复会先离线验证备份包和内容密钥，再连接目标库。

```sh
export MANTIS_MONGODB_DATABASE=mantis_recovered
export MANTIS_GRAPH_BLOB_DIR=/path/to/recovered-graphs
make mantis-db-restore MANTIS_DB_DRIVER=mongodb MANTIS_BACKUP_DIR=/path/to/backup
```

中断后保留目标库和图谱目录，使用同一包和同一配置重复命令。部分恢复期间 Hub 启动与普通迁移会被阻止。恢复成功后可以用 `MANTIS_MONGODB_SCHEMA_MODE=audit` 启动 Hub，并用归档原有的凭证登录。

真实库复验从仓库根目录执行。使用隔离副本集和当前构建的 Hub。

```sh
make mantis-hub
MANTIS_MONGODB_TEST_URI='mongodb://localhost:27018/?replicaSet=mantis-dev' \
MANTIS_MONGODB_TEST_HUB_BINARY="$PWD/bin/mantis/mantis-hub" \
  go -C mantis test -tags=mongodb_integration ./hub/storage/mongodb -run '^(TestMongoNativeRestore|TestMongoMigrationLease)' -v
```

## 单成员开发夹具

从仓库根目录执行。等待容器日志出现 `MongoDB fixture primary ready` 再运行探测。

```sh
make mantis-hub
docker compose -f mantis/deploy/mongodb/compose.yml --profile dev up -d development
docker compose -f mantis/deploy/mongodb/compose.yml logs development
MANTIS_MONGODB_URI='mongodb://localhost:27018/?replicaSet=mantis-dev' \
  bin/mantis/mantis-hub db-probe -driver mongodb
```

## 双 Hub 存储合同

在隔离库配置两个 Hub 实例使用相同的 MongoDB URI、库名、租户、Owner Token 和内容密钥。先以 `auto` 启动首个实例，再以 `audit` 启动第二个实例。为两个 Hub 分配独立环回端口。以下示例从仓库根目录运行。

```sh
MANTIS_CONTRACT_ENGINE=mongodb \
MANTIS_CONTRACT_TOPOLOGY=mongodb-one-member-two-hub-processes \
MANTIS_CONTRACT_OWNER_TOKEN="$MANTIS_OWNER_TOKEN" \
MANTIS_CONTRACT_BINARY_SHA256="$(shasum -a 256 bin/mantis/mantis-hub | cut -d' ' -f1)" \
MANTIS_CONTRACT_REPORT=/tmp/mantis-mongodb-contract.json \
  node e2e/mantis/storage-contract.mjs --endpoints http://127.0.0.1:18080 http://127.0.0.1:18081
```

## 三成员选举夹具

三个投票成员运行于同一隔离容器。脚本使原主节点降级，并确认另一成员当选。真实团队验收另需在声明的多主机拓扑复验 TLS、故障域、写入和回执。[MongoDB 主节点降级与选举](https://www.mongodb.com/docs/manual/reference/method/rs.stepdown/)

```sh
docker compose -f mantis/deploy/mongodb/compose.yml --profile election up -d election
docker compose -f mantis/deploy/mongodb/compose.yml logs election
bash mantis/deploy/mongodb/step-down.sh
MANTIS_MONGODB_URI='mongodb://localhost:27117,localhost:27118,localhost:27119/?replicaSet=mantis-election' \
  bin/mantis/mantis-hub db-probe -driver mongodb
```

两个夹具只向主机环回接口发布端口，运行数据放在 `tmpfs` 中。结束夹具后数据自动释放。
成员意外退出时，容器记录端口和退出状态，以非零状态退出，并停止其余成员。正常降级选主时，三个成员继续运行。

```sh
docker compose -f mantis/deploy/mongodb/compose.yml --profile dev --profile election down
```


## 三成员 TLS 与进程故障夹具

准备本机的 MongoDB 8.0 `mongod`、Go、Node.js、OpenSSL 和已构建的 Hub。夹具生成临时 CA，启动三个要求 TLS 的环回成员及两个 Hub，验证错误 TLS 配置被拒绝。它仅强制结束自己启动的主节点进程，并在其余成员完成选举后运行双 Hub 合同。成功后移除临时数据，失败时打印保留日志的目录。

从仓库根目录运行。设置报告路径时应使用尚未存在的文件名，合同脚本会以独占方式写入结果。

```sh
MANTIS_CONTRACT_REPORT=/tmp/mantis-mongodb-tls-failover.json \
  node e2e/mantis/mongodb-tls-fault.mjs "$(command -v mongod)" bin/mantis/mantis-hub
```

该验收覆盖同主机成员进程故障及 TLS 服务端证书验证。分布式团队部署另需在目标多主机拓扑验证故障域及数据库账号权限。[MongoDB 8.0 TLS 配置](https://www.mongodb.com/docs/v8.0/tutorial/configure-ssl/)

## 7.0 与 8.0 混合版本切主

提供 MongoDB 7.0 和 8.0 的 `mongod`。夹具从三个 7.0 成员开始，滚动替换一个从节点并将其选为主节点，保持功能兼容版本（FCV）为 7.0。两个 Hub 连到 8.0 主节点后，夹具验证合批领单，再强制终止这个 8.0 成员。原 Hub 连接到当选的 7.0 主节点，验证事务回退、后续领单以及对端 Hub 的回执重放。 [MongoDB 副本集滚动升级](https://www.mongodb.com/docs/manual/release-notes/8.0-upgrade-replica-set/)

```sh
MANTIS_MONGO_MIXED_LEGACY_BINARY=/path/to/mongodb-7.0/bin/mongod \
MANTIS_CONTRACT_REPORT=/tmp/mantis-mongodb-mixed-failover.json \
  node e2e/mantis/mongodb-tls-fault.mjs /path/to/mongodb-8.0/bin/mongod bin/mantis/mantis-hub
```

## 双 Hub 容量基线

从仓库根目录运行，使用已构建的 Hub Web 资源和已安装 Chromium 的 Playwright。设置新的报告路径。夹具复用三个环回 TLS 成员和两个 Hub，在原主节点退出并重选成功后执行标准容量负载。

```sh
MANTIS_MONGO_CAPACITY_REPORT=/tmp/mantis-mongodb-capacity.json \
MANTIS_CAPACITY_WEB_DIR=mantis/web/dist \
  node e2e/mantis/mongodb-tls-fault.mjs "$(command -v mongod)" bin/mantis/mantis-hub
```

同一项目包含一万项任务，20 个 Agent 共执行 1,280 笔领单、续租、检查点和送审请求。报告记录成功数、逐类写入延迟、浏览器首屏、数据分布和主节点重选结果。容量门槛为整体与各 Hub 的服务端写入 p95 小于 100 ms、看板首屏 p95 小于 500 ms。服务端写入包含鉴权、业务处理和数据库提交，客户端端到端耗时单列。测量完成后写入报告，未达标时退出码为非零。跨主机容量按 OpenSpec 6.5 另行验收。

启用 `MANTIS_MONGO_AUTH_QUORUM=1` 可让同一容量负载在 X.509、SCRAM、真实切主和多数派恢复之后执行。两个 Hub 以运行账号启动，临时 `clusterMonitor` 账号只读采集刷盘设置和写入计数。报告附带同一轮的七项存储合同和成员位置证据。[MongoDB 内置角色](https://www.mongodb.com/docs/manual/reference/built-in-roles/)

```sh
MANTIS_MONGO_AUTH_QUORUM=1 \
MANTIS_MONGO_CAPACITY_REPORT=/tmp/mantis-mongodb-auth-capacity.json \
  node e2e/mantis/mongodb-tls-fault.mjs "$(command -v mongod)" bin/mantis/mantis-hub

bash scripts/verify-mantis-postgres-capacity.sh --mongodb-auth-local /tmp/mantis-mongodb-auth-capacity.json
```

同时配置下一节的 `MANTIS_MONGO_SSH_PEERS` 可生成两或三台物理主机经 SSH 转发的容量报告。相应校验选项为 `--mongodb-auth-quorum-ssh-2-hosts` 和 `--mongodb-auth-quorum-ssh-3-hosts`。两种报告都在主机 A 运行两个 Hub 和压测客户端。报告记录 SSH 承载，团队目标私网直连需独立实测。

## X.509、SCRAM 和多数派故障夹具

复用本机的 MongoDB 8.0 `mongod`、Go、Node.js、OpenSSL 和已构建的 Hub。三个进程使用独立证书和数据目录，成员间使用 X.509。夹具生成两个数据库级 SCRAM 账号。迁移以 `dbOwner` 执行，两个 Hub 使用 `readWrite` 并以审计模式启动。[MongoDB X.509 成员认证](https://www.mongodb.com/docs/manual/tutorial/configure-x509-member-authentication/)

```sh
MANTIS_MONGO_AUTH_QUORUM=1 \
MANTIS_CONTRACT_REPORT=/tmp/mantis-mongodb-auth-quorum.json \
  node e2e/mantis/mongodb-tls-fault.mjs "$(command -v mongod)" bin/mantis/mantis-hub
```

夹具拒绝错误证书主机名、缺少账号、错误密码、明文和跳过 TLS 校验的连接。杀掉主节点后，其余两员选举并继续写入。随后暂停另一个成员，验证探测失败，Hub 在客户端截止前返回 HTTP 503 `STORAGE_UNAVAILABLE`。恢复三成员后，在每个成员直连读取项目、请求回执及创建事件。重试前以 `local` 读取确认三种记录均为零。使用原请求 ID 写入并从另一 Hub 重放后，每个成员以 `majority` 读到三种记录各一条。两个原 Hub 实例还会运行七项存储合同。目标集群的跨主机网络和容量继续按 OpenSpec 6.5 验收。[MongoDB 读取关注级别](https://www.mongodb.com/docs/manual/reference/read-concern/)

在已授权的 macOS 或 Linux 主机上，可通过 SSH 复跑同一合同。给出一个 SSH 主机时，该主机运行两个成员。给出两个不同主机时，每个主机各运行一个成员。测试机须允许非交互 SSH 登录、主机密钥验证和环回端口转发。

```sh
MANTIS_MONGO_AUTH_QUORUM=1 \
MANTIS_MONGO_SSH_PEERS='mongo-fixture-b mongo-fixture-c' \
MANTIS_CONTRACT_REPORT=/tmp/mantis-mongodb-ssh-quorum.json \
  node e2e/mantis/mongodb-tls-fault.mjs "$(command -v mongod)" bin/mantis/mantis-hub
```

测试机与发起端平台相同时，复用本地 `mongod`。混合平台通过 `MANTIS_MONGO_SSH_BINARIES` 指定本机保存的其他平台二进制。键使用对端 `uname -sm` 的结果，例如 `'{"Linux x86_64":"/opt/fixtures/linux-x64/mongod"}'`。适配二进制需在对应测试机上可运行，并与本地 `mongod` 使用同一发布版本。夹具向各测试机的私有临时目录传输压缩后二进制，解压后复核 SHA-256 和 `mongod --version`，随后传输成员证书。

对端已有经过校验的 `mongod` 时，可用 `MANTIS_MONGO_SSH_REMOTE_BINARIES` 按 SSH 对端提供二进制的绝对路径与预先核对的 SHA-256。键与 `MANTIS_MONGO_SSH_PEERS` 中的目标一致，值为包含 `path` 和 `sha256` 的对象。该对端优先使用已有文件。夹具先复制到本次私有临时目录，校验副本摘要后再执行并核对发布版本。已有文件由原部署保管。

可以在 `MANTIS_MONGO_SSH_CONTROL_SOCKETS` 中按 SSH 对端指定已连接的 OpenSSH 控制套接字，例如 `'{"mongo-fixture-b":"/tmp/fixture-b.sock"}'`。原 `MANTIS_MONGO_SSH_CONTROL_SOCKET` 继续支持单个 SSH 对端。复用的主连接由使用者管理，夹具退出时清理测试数据和本次端口转发。

两个 Hub 均在发起端运行。MongoDB 使用 TLS，主机之间通过 SSH 转发。报告包含成员与 Hub 放置、操作系统与 CPU 架构和 MongoDB 发布版本。夹具从各主机读取系统标识，报告只保留每轮随机密钥生成的指纹。恢复多数派后，夹具等待两个原 Hub 在 15 秒内恢复读取并记录实际耗时，随后验证原请求只执行一次。目标部署网络和故障域隔离仍需直接验收。

指定一个 SSH 对端时使用双机校验配置。指定两个 SSH 对端时使用三机校验配置。

```sh
bash scripts/verify-mantis-storage-contract.sh mongodb-auth-quorum-ssh-2-hosts /tmp/mantis-mongodb-ssh-quorum.json
bash scripts/verify-mantis-storage-contract.sh mongodb-auth-quorum-ssh-3-hosts /tmp/mantis-mongodb-ssh-quorum.json
```

### 三数据库主机私网验收

私网夹具使用两条预先固定主机密钥的 SSH 连接管理远端 MongoDB。数据库成员直接通过私网地址互通。为测试端和两台 SSH 主机按顺序设置 `MANTIS_MONGO_PRIVATE_HOSTS`，使用逗号分隔三个 RFC 1918 地址。设置三端一致的空闲 `MANTIS_MONGO_PRIVATE_PORT`，并把该端口的访问范围限制到验收机私网。保留 `MANTIS_MONGO_AUTH_QUORUM=1` 和现有的两个 SSH 对端设置。

容量与故障报告用私网配置校验。跨库迁移可在相同设置下运行 `e2e/mantis/postgres-schema.sh --mongodb-stage <mongod> <mantis-hub>`。该入口创建隔离的 PostgreSQL TLS 数据库，再执行 MongoDB 的冻结、暂存、封存、接写和回迁。夹具为迁移生成专用账号，授予本次临时库的权限。

```sh
bash scripts/verify-mantis-storage-contract.sh mongodb-auth-quorum-private-3-hosts /tmp/mantis-mongodb-private-contract.json
bash scripts/verify-mantis-postgres-capacity.sh --mongodb-auth-quorum-private-3-hosts /tmp/mantis-mongodb-private-capacity.json
```

校验器检查成员与 Hub 放置、主机指纹、成员平台及发布版本。认证多数派报告还须包含被暂停成员、主节点探测失败、HTTP 503 的实测用时、两个原 Hub 的读取恢复计时，以及三个成员在重试前和重放后的逐项直连读数。HTTP 请求与恢复探测沿用夹具现有的 8 秒和 15 秒时限。旧报告可用其对应提交的校验器复核，当前验收使用新生成的报告。GitHub 托管 CI 继续使用同机认证与多数派报告。

Hub 接受 URI 中小于 10 秒的正数 `serverSelectionTimeoutMS`。默认值和上限均为 10 秒。共享事务用同一个截止时间控制执行与提交，回滚和会话清理另有短时预算。请求在提交前因 MongoDB 不可用而失败时，可用同一请求 ID 在恢复后重试。收到 `COMMIT_UNKNOWN` 时，用原 ID 和参数取回已提交回执或在原操作未提交时重新执行。 [MongoDB Go 驱动超时](https://www.mongodb.com/docs/drivers/go/current/context/)

可独立复核已保存的同机切主容量报告。容量模式从逐笔服务端样本复算 p95，功能模式也接受只含汇总的历史报告。

```sh
bash scripts/verify-mantis-postgres-capacity.sh --mongodb-local /tmp/mantis-mongodb-capacity.json
bash scripts/verify-mantis-postgres-capacity.sh --mongodb-local --functional-only /tmp/mantis-mongodb-capacity.json
```
