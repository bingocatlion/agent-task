# Mantis Hub ScyllaDB 探测与单节点调试

`mantis-hub db-probe -driver scylladb` 读取 ScyllaDB 的系统目录，核对固定写入数据中心、成员和机架、schema agreement，以及已存在应用 keyspace 的副本配置。应用 keyspace 尚未创建时报告 `keyspace_replication_verified=false`。探测不创建 keyspace，也不写入业务数据。成员数量代表本次拓扑元数据，发布验收仍需验证实际存活、故障域和本地 quorum 写入。 [ScyllaDB 系统表](https://operator.docs.scylladb.com/v1.22/troubleshoot/collect-debugging-information/system-tables.html)

`engine_version` 来自所探测节点的 `system.versions`。数据库账户需要能够读取这个 ScyllaDB 虚拟表。无法确认原生版本时，探测和启动审计均返回错误。 [ScyllaDB 版本虚拟表](https://github.com/scylladb/scylladb/blob/master/docs/dev/system_keyspace.md#systemversions)

远端候选采用单数据中心并要求至少三个成员。若配置 keyspace 已存在，则要求 vnodes、`NetworkTopologyStrategy`、只在固定写入数据中心复制、`durable_writes=true`，且 RF 在 3 到已报告成员数之间。设置 `MANTIS_SCYLLADB_HOSTS`、`MANTIS_SCYLLADB_DATACENTER` 和 `MANTIS_SCYLLADB_TLS_SERVER_NAME`。可选配置为 `MANTIS_SCYLLADB_PORT`、`MANTIS_SCYLLADB_KEYSPACE` 和 `MANTIS_SCYLLADB_CA_FILE`。私有 CA 以 PEM 文件提供。启用密码认证时成对提供 `MANTIS_SCYLLADB_USERNAME` 和 `MANTIS_SCYLLADB_PASSWORD`。证书必须匹配配置的服务名。 [GoCQL TLS](https://gocql-driver.docs.scylladb.com/stable/connecting/tls.html) · [CQL Keyspace](https://docs.scylladb.com/manual/branch-2025.1/cql/ddl.html) · [LWT 限制](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

## 初始化、升级和状态

配置连接后，`init` 会创建尚未存在的 keyspace，开发 RF 为 1，团队 RF 为 3。新 keyspace 显式关闭 tablets。迁移角色需要创建 keyspace、创建表和写入迁移账本的权限。若运维已经创建合规 keyspace，可使用权限限于该 keyspace 的迁移角色。重复执行升级可继续待确认阶段。状态查询只读，报告当前版本、目标版本、摘要和执行阶段。

```sh
make mantis-db-init MANTIS_DB_DRIVER=scylladb
make mantis-db-status MANTIS_DB_DRIVER=scylladb
make mantis-db-upgrade MANTIS_DB_DRIVER=scylladb
```

已有 keyspace 如启用了 tablets，探测和迁移会拒绝使用。可以为 Mantis 配置另一个专用 vnode keyspace。ScyllaDB 2025.1 的架构限制见 [Tablets](https://docs.scylladb.com/manual/branch-2025.1/architecture/tablets.html)。

CQL 004 将迁移所有权保存到 `schema_migration_ownership`。每版由单个批次推进。实例可设置 `MANTIS_INSTANCE_ID` 便于核对。租约为 60 秒，执行每条 DDL 前会重新确认并延长。接手只在数据库判断旧租约已过期后发生。`db-status` 显示批次、持有者及进行中、失败、中断或完成的尝试。升级已有 CQL 001 至 003 的库时，会保留原账本记录。

如果 DDL 已确认而旧账本尚未封存，下一次 `init` 会核对表结构，再确认同一条历史。启动审计要求 CQL 004 的完成记录与目录摘要一致。执行升级前应停用旧版本迁移进程，确保迁移角色遵守同一套所有权流程。

建单事件分块和单任务回执内联使用 CQL 004 的现有表。首次发布这类记录时，租户提交根切换到带逻辑版本的格式。滚动升级时，先升级同一租户的所有读取和写入 Hub，再开放建单。旧 Hub 遇到新根时拒绝读取，升级前的条件写无法越过新根。兼容 Hub 可读取旧事件及旧回执。

升级前保留一份原格式备份。使用新格式的租户备份采用格式 3，包含代码图谱密文的备份采用格式 4。旧版本的恢复与检查入口拒绝这些备份。必须回退到旧 Hub 时，在独立目标库恢复升级前的备份。按升级前后的切换点核对任务及事件，避免覆盖升级后的写入。

## 启动 Hub 任务服务

设置 `MANTIS_TENANT_ID`、`MANTIS_OWNER_TOKEN` 及当前 keyspace 的连接参数后启动。默认 `auto` 模式在监听前执行 CQL 迁移并核对历史。运行账户使用只读目录审计时，设置 `MANTIS_SCYLLADB_SCHEMA_MODE=audit`。待迁移时退出，由有权限的迁移角色先执行 `init -driver scylladb`。

```sh
mantis-hub serve -driver scylladb -listen 127.0.0.1:7420
```

此入口提供项目、任务看板、SSE、Agent 签发和撤销、领单与回收、检查点、审核、单清单导入及工作区回写。配置 `MANTIS_CONTENT_KEY_FILE` 后可通过 REST 或 MCP 保存和查询加密文档与记忆版本，并使用记忆分页、搜索、JSONL 或 Markdown 导出。同一 keyspace 的 Hub 进程使用相同密钥环。轮换检索密钥时保留旧正文读取密钥，Owner 可通过 `POST /api/hub/v1/memory/search/rebuild` 或 `rebuild_memory_search` 重建项目索引。另设 `MANTIS_GRAPH_BLOB_DIR` 可发布和查询图谱。Owner 可用 `mantis-hub memory-sync` 备份及恢复支持的工作区文本，或通过 REST 和 MCP 检查并解决版本冲突。分阶段计划、管理规则、公开注册及知识跨库映射由 OpenSpec 跟踪。

Owner 可在 `/api/hub/v1/agents/{id}/credentials` 签发、分页查询和撤销独立凭证，也可以调用 MCP 的 `admin_issue_credential`、`admin_list_credentials` 和 `admin_revoke_credential`。签发时带稳定的 `request_id`，断线后沿用原请求。列表只返回凭证元数据。单枚撤销后，仍有效的同 Agent 其他凭证可继续使用。

`last_used_at` 记录该枚凭证最近一次持久化的身份活动。REST `whoami` 和 MCP `whoami` 每 30 秒最多写入一次。在写入冻结期间，纯身份查询继续使用固定快照。已撤销的凭证仍显示历史活动。建议在同一 keyspace 的所有写入 Hub 升级后使用该字段，早期版本重写凭证时可能丢失该可选字段。

主凭证使用 `/api/hub/v1/agents/{id}/credentials/rotate` 与 `/api/hub/v1/agents/{id}/credentials/renew`，也可以通过 MCP 调用 `admin_rotate_credential` 和 `admin_renew_credential`。轮换可为现有主凭证设置 `grace_seconds`。续期只返回元数据。断线后保留原 `request_id`。轮换回执只为当前有效的新主凭证返回 Token。

Owner 使用 `GET /api/hub/v1/agents/{id}/project-grants` 读取当前与已撤销的项目授权。通过 `PUT` 或 `DELETE /api/hub/v1/agents/{id}/project-grants/{project}` 变更授权，或调用 MCP 的 `admin_list_project_grants`、`admin_put_project_grant` 和 `admin_revoke_project_grant`。把列表中该授权的 `version` 作为请求的 `expected_version`，首次授权用 0。并发变更收到 `CONFLICT` 时先刷新。撤销次级项目后，重新授予项目访问需要签发该项目的新凭证。需要访问受限分支时再由 Owner 更新对应仓库的分支授权。

Owner 可通过 `memory_file_pin` 固定版本，通过 `prune_memory_files` 或 `mantis-hub prune-memory-files` 预览旧版本清理。使用 `-apply` 才提交清理。先升级所有读取该 keyspace 的 Hub 实例。文件清理更新权威根，历史快照可继续读取其旧根，过龄不可达节点由节点回收释放。

项目级保留通过 `POST /api/hub/v1/knowledge/retention`、MCP `prune_project_knowledge` 或 CLI `prune-knowledge` 预览文件版本和未引用图谱对象。项目有仓库时须配置共享图谱目录。应用清理时携带稳定请求 ID，以便断开后用原参数继续。部署该能力前升级同一 keyspace 上的全部 Hub 实例。

```sh
mantis-hub prune-knowledge -project demo -retention-request-id prune-demo-01 -apply
```

用本机 Docker、Node.js、Go、Git 和 CodeGraph 复验两个真实 Hub 进程及独立 CQL 会话。脚本启动临时单节点，测试结束后清理其测试卷。租约提前到期通过专用真库夹具模拟，存活进程仍按正常回收逻辑处理。

```sh
bash e2e/mantis/scylladb-runtime.sh
```

使用同一开发夹具复验双 Hub 七项黑盒合同。指定新报告路径，报告记录实际版本、构建摘要和各项结果。

```sh
MANTIS_CONTRACT_REPORT=/tmp/mantis-scylladb-contract.json bash e2e/mantis/scylladb-runtime.sh --storage-contract
```

### Runner 派发

同一 keyspace 的 Hub 进程使用支持 Runner 占用的版本后，再配置 `MANTIS_LOOPFORGE_URL` 及 `MANTIS_LOOPFORGE_TOKEN`。Owner 创建启用的项目绑定，由项目 Worker 使用现有 `dispatch` 入口提交。任务租约、占用、派发键和待处理记录在同一提交发布。旧进程退出后，另一个 Hub 可按原派发键恢复对账。迟到结果保留证据，Owner 需核对平台终态后才能释放原尝试。

自动派发默认关闭。同一 keyspace 的 Hub 进程全部升级到支持自动派发策略版本的版本后，Owner 可通过 `POST /api/hub/v1/dispatches/auto-policy` 设置项目、绑定和 Agent，通过 `GET /api/hub/v1/projects/{project}/dispatch-auto` 查询。绑定版本随策略保存。若 Runner 离线、绑定更新或 Agent 失去写权限，调度器会跳过预占。更新绑定后由 Owner 重新确认自动派发。停用策略后，Hub 继续对账已存在的运行。

真实 Runner 复验覆盖原生终端执行、断回执、失败、取消、撤权、创建前封存和自动派发重启。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
```

跨库切换到 PostgreSQL 可保留 Runner 绑定、自动派发策略和已结算执行。切换前须对账原运行，并释放所有待确认的任务占用。团队容量继续由 OpenSpec 跟踪。

## 恢复中断的发布

使用与探测相同的 `MANTIS_SCYLLADB_*` 配置。命令接入原生租户存储，先核对 CQL 账本和目录。只提供租户时，命令列出该租户的在途记录。核对输出中 `pin.ID` 和 `pin.Generation` 后，再指定同一组参数恢复一条记录。

```sh
bin/mantis/mantis-hub db-scylla-publications -tenant team-a
bin/mantis/mantis-hub db-scylla-publications -tenant team-a -pin stage_example -generation 42
```

| 阶段 | 恢复规则 |
| --- | --- |
| `staging` | 可以撤销尚未登记发布的新版写入。该写入即使恢复运行，也无法发布。 |
| `prepared` | 核对旧头和拟发布头。仍处于旧头时推进存储代次，已发布数据会保留。 |
| `legacy-unprepared` | 早期记录缺少可证明的发布条件。命令报告错误并保留保护。 |

恢复命令可能终止仍在运行的目标写入。用原任务或归档的既有重试入口继续。若命令的回执未收到，使用相同租户、ID 和代次重试。记录已确认的恢复会返回原回执。暂存撤销的回执为 `aborted-before-publication`，其 `Head` 位置为空。并发准备抢先落盘时，重新执行会按 `prepared` 路径恢复。启用此流程前升级同一 keyspace 的写入和维护实例。

## 加密备份和同引擎恢复

用 `MANTIS_SCYLLADB_BACKUP_KEY_FILE` 或 `-backup-key-file` 指向单独保管的私有 keyring。格式与 Hub 内容密钥文件一致。文件包含 `active` 与 `keys`，每份密钥使用 Base64 编码的 32 字节随机材料。保留历史密钥直到对应备份完成轮换。备份目录包含 `manifest.json` 和加密的 `tenant.archive`，归档上限为 1 GiB。

```sh
bin/mantis/mantis-hub db-backup -driver scylladb -tenant team-a -operation backup-20261202 -out /secure/backups/team-a
bin/mantis/mantis-hub db-scylla-freeze -tenant team-a
bin/mantis/mantis-hub db-scylla-freeze -tenant team-a -operation backup-20261202 -generation 42
```

备份会冻结该租户的新写入，读取仍可继续。备份成功或导出失败后都会保留已经取得的冻结。查询实际代次，再按原操作 ID 和代次解除。失败时核对冻结状态后可用同一操作 ID 及一个新目录重试。

恢复前将 `MANTIS_SCYLLADB_*` 指向预先初始化并核对过的目标 keyspace。恢复命令检查包的租户、内容摘要和认证加密，再调用原生存储逐节点校验并写入空租户。重复恢复同一原始归档会确认原结果。已有且不匹配的目标租户会被拒绝。

```sh
bin/mantis/mantis-hub db-restore -driver scylladb -tenant team-a -backup /secure/backups/team-a
```

使用 Makefile 时，另设 `MANTIS_DB_DRIVER=scylladb`、`MANTIS_SCYLLADB_TENANT` 和 `MANTIS_BACKUP_DIR`。备份再设 `MANTIS_SCYLLADB_BACKUP_OPERATION`。备份目录与密钥文件分开保存。

## 跨引擎恢复预检

指定备份目录、租户与备份 keyring，在离线环境读取预检报告。

```sh
bin/mantis/mantis-hub db-scylla-inspect -tenant team-a -backup /secure/backups/team-a
```

报告包含根摘要、版本、项目和业务记录数量。 Agent、授权、凭证及撤销凭证也有独立计数。 当前租约、恢复票据、加密领单回执、待回写条目和已确认回执也单独计数。 另列建单、检查点、交接和审核的回执总数，以及检查点版本、提交和 OpenSpec 条目数量。Agent 活动、返工记录及快照时有效的返工优先权也单独计数。`indexes` 按任务目录、到期桶、仓库坐标报告一致、缺失及陈旧数量。预检从业务记录重建这些索引，保留权威状态。用 `unmapped` 核对尚未识别的记录。源端封存支持按原冻结代次核对目标身份及归档摘要。封存后，查询源端冻结会显示 `cutover-sealed`，原解冻令牌失效，当前版本仍可读取源数据。

`runner_bindings`、`runner_policies` 和 `settled_runner_dispatches` 统计可导入的记录。若 `unmapped.runner-unsettled` 大于 0，请在源端完成运行对账或处理待释放的占用，再以新冻结点归档。

## 暂存到 PostgreSQL

将 `MANTIS_POSTGRES_DSN` 指向专用空目标库。先应用当前 PostgreSQL 迁移，再使用备份时登记的源冻结操作 ID 暂存。

```sh
make mantis-db-init MANTIS_DB_DRIVER=postgres
bin/mantis/mantis-hub db-scylla-stage -tenant team-a -operation backup-a \
  -backup /secure/backups/team-a
bin/mantis/mantis-hub db-cutover target-status
```

命令先认证加密备份，再连接目标库。暂存回执记录目标 ID、源根、归档摘要、修订、存储代次和已导入行数。用相同备份和操作 ID 重跑可补齐领单、任务命令、回写、恢复票据以及提交和返工凭证来源。暂存事务同时安装数据库写入栅栏，检查 `deferred` 为空才可交接写权。

已结算 Runner 记录保留原派发键、尝试、绑定快照及任务时间线证据。暂存仅复制历史和策略，导入产生的出站和占用记录数均为零。目标激活后，仍会按照当前授权和绑定版本核对自动派发策略。

## 封存并交接写权

让 `MANTIS_SCYLLADB_*` 继续指向冻结的原服务，`MANTIS_POSTGRES_DSN` 使用暂存库的数据库所有者连接。通过 `MANTIS_OWNER_TOKEN` 提供原租户 Owner 凭证。从冻结及暂存回执取得 `freeze_generation` 和 `target_id` 后执行。

```sh
bin/mantis/mantis-hub db-scylla-cutover seal -tenant team-a -operation backup-a \
  -generation "$freeze_generation" -target-id "$target_id"
bin/mantis/mantis-hub db-scylla-cutover activate -tenant team-a -operation backup-a \
  -generation "$freeze_generation" -target-id "$target_id"
bin/mantis/mantis-hub db-cutover target-status
```

封存先核对目标身份、数据库栅栏、内容和原 Owner，再持久化源端写保护。激活实时读取原 ScyllaDB 的持久封存回执，在同一 PostgreSQL 事务解除目标栅栏并登记激活回执。源端继续保持只读。激活应答丢失时可用同一组参数重试。真实 ScyllaDB 集群切换和副本故障演练由 OpenSpec 7.5 验收。

## 单节点夹具

从仓库根目录运行。夹具只绑定环回地址，数据保存在此 Compose 项目的专用卷中。开发探测必须显式启用 `MANTIS_SCYLLADB_DEV_MODE=true`，接受一个环回节点和 RF 1。下方第一次探测适用于空库。

```sh
make mantis-hub
docker compose -f mantis/deploy/scylladb/compose.yml --profile dev up -d --wait
export MANTIS_SCYLLADB_HOSTS=127.0.0.1
export MANTIS_SCYLLADB_DATACENTER=datacenter1
export MANTIS_SCYLLADB_DEV_MODE=true
bin/mantis/mantis-hub db-probe -driver scylladb
```

在这个隔离夹具内执行 Mantis 初始化，然后读取版本账本并再次探测。

```sh
make mantis-db-init MANTIS_DB_DRIVER=scylladb
make mantis-db-status MANTIS_DB_DRIVER=scylladb
bin/mantis/mantis-hub db-probe -driver scylladb
docker compose -f mantis/deploy/scylladb/compose.yml --profile dev down
```

若需要清空夹具的数据，在执行 `down` 时加 `--volumes`。

夹具用于开发与最终的功能验收。业务运行时和生产多节点验证继续由 OpenSpec 第 7 节跟踪。 [官方 Docker 调试说明](https://docs.scylladb.com/manual/stable/getting-started/install-scylla/run-in-docker.html)

## CQL 迁移复验

在单节点开发夹具通过健康检查后，从仓库根目录运行。脚本为每轮创建独立的测试 keyspace，并在结束时清理。复验包含空库只读探测、错误数据中心、双进程初始化、已有 CQL 002 历史的 CQL 003 续跑、结构漂移及重复审计。

```sh
make mantis-hub
node e2e/mantis/scylladb-catalog.mjs bin/mantis/mantis-hub \
  "$(docker compose -f mantis/deploy/scylladb/compose.yml --profile dev ps -q development)"
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveMigrationOwnershipFencesExpiredWriter$' -v
```

## 租户提交与授权复验

开发夹具可以用两个独立 CQL 会话复验发布前读屏障、同请求竞争、不可变节点和跨项目撤权。任务编辑、依赖和排序用例分别复验并发版本、环检测和锚点变化。分支权限用例在暂存阶段提交撤权，核对旧授权不会覆盖后来的撤权。图谱用例复验分支头变更后拒绝旧构建预约。套件还覆盖领单和带请求键心跳的未知提交回读、时钟检查、租约代次及节点回收。健康检查通过后，从仓库根目录运行。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveScyllaTenant' -v
```

实际 CodeGraph 产物复验需要本机 CodeGraph 1.5.0。用例创建两个独立 Git 提交，生成真实索引，使用共享临时对象目录及测试密钥，通过两个原生 CQL 会话发布和读取。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveScyllaCodeGraphPublishesEncryptedCommits$' -count=1 -v
```

嵌入式调用使用 `OpenTenantsWithGraphStorage` 提供共享 BlobStore 和内容密钥。包含图谱的备份和同引擎恢复需要设置 `MANTIS_GRAPH_BLOB_DIR` 和 `MANTIS_CONTENT_KEY_FILE`。备份包使用 `-backup-key-file` 或 `MANTIS_SCYLLADB_BACKUP_KEY_FILE` 指定的密钥加密。恢复在目标使用独立的对象目录，并保留读取原图谱所需的内容密钥。

用例在独立 keyspace 和空对象目录，经 CLI 复验原 CodeGraph 字节及快照身份。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveScyllaCodeGraphBackupCLI$' -count=1 -v
```

### 回收图谱对象

用 `MANTIS_OWNER_TOKEN` 指定租户 Owner，沿用当前 keyspace 对应的 `MANTIS_GRAPH_BLOB_DIR` 和 `MANTIS_CONTENT_KEY_FILE`。同一 keyspace 的实例使用同一个支持共享文件锁的对象目录。不同 keyspace 或 PostgreSQL 目标各用独立目录。执行回收前将同一 keyspace 的维护实例升级到支持图谱回收的版本。

```sh
mantis-hub db-scylla-prune-graphs -tenant "$tenant" -project "$project"
mantis-hub db-scylla-prune-graphs -tenant "$tenant" -project "$project" \
  -apply -operation "$operation"
```

默认预览列出候选数量，默认水位为 ScyllaDB 核验时钟前 24 小时。需要复用预览的候选水位时，将其 `before` 作为 `-before` 传给执行命令。`-limit` 限制一次处理的对象数，范围为 1 至 64。当前和历史图谱引用、已固定的旧根以及水位内文件均保留。实际执行期间暂停该租户的新写入和新快照，已固定的根仍受保护。

进程中断后，用同一个项目、`-operation` 和 `-limit` 重试。已有回收代次会保留原水位，重试重新扫描剩余候选并报告本次确认删除数。旧根缺失、冻结备份或仍在发布时停止回收。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveScyllaCodeGraphPrunesOnlyUnreferencedObjects$' -count=1 -v
```

三成员夹具在私有 Docker 网络内启动同一版本的 ScyllaDB，使用三个机架标签、固定写入数据中心、TLS 证书验证和 RF3。原生套件分别在租约接力、归档恢复、图谱回收、记忆目录、文件保留和知识保留期间停掉一个成员。每次演练恢复第三成员，再清理临时 keyspace。脚本结束后清理临时容器和数据。

```sh
bash e2e/mantis/scylladb-team-atomicity.sh
```

使用 `--storage-contract` 在相同拓扑运行两个独立 Hub 进程的七项共享 HTTP 合同。首个进程应用 CQL 迁移，第二个以审计模式启动。报告验证实际成员数、机架数、TLS、schema 一致性和 RF3，并记录版本和通过、失败、跳过数。报告路径须指向新文件。

```sh
MANTIS_CONTRACT_REPORT=/tmp/mantis-scylladb-team-contract.json \
  bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
bash scripts/verify-mantis-storage-contract.sh scylladb-team /tmp/mantis-scylladb-team-contract.json
```

GitHub Actions 单独运行三成员合同并上传 `mantis-scylladb-team-storage-contract`。存储及发布门禁同时要求单节点报告与三成员报告，核对同次运行、提交、当前 CQL 版本、七项用例和实际拓扑。团队部署支持范围还取决于跨主机故障域和容量验收。

同机三成员 TLS/RF3 已通过双 Hub 热点写入的服务端 100 ms 门槛。使用 `--protection-receipts` 复验分块节点回收、旧格式写入栅栏和一员停机时的格式 4 归档恢复。跨物理主机部署继续分别验收。 [容量记录](../../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-建单首批入队与格式隔离复验) · [回收与恢复记录](../../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-分块事件回收与归档恢复)

使用 `--browser-board` 在同一拓扑验证一万任务的 MUI 看板。浏览器只访问本机回环的 HTTPS Hub，CQL 保持在私有网络。夹具核对三个机架、TLS 和 RF3，再通过正常 API 导入 8,000 条完成任务和 2,000 条待办。以只读凭证打开五个新浏览器页面，测量点击连接至首张任务卡可见的耗时。最后一轮复验已完成列翻页和全量搜索。命令先保存报告，再判断 p95 是否小于 500 ms。

```sh
npm --prefix mantis/web run build
MANTIS_CAPACITY_REPORT=/tmp/mantis-scylladb-browser-board.json \
  bash e2e/mantis/scylladb-team-atomicity.sh --browser-board
```

跨库切换需要一个空的 PostgreSQL TLS 测试库，库名以 `mantis_test_` 开头。通过 `MANTIS_POSTGRES_SCYLLA_LIVE_TEST_DSN` 传入测试连接，启动本地 ScyllaDB 开发夹具后运行以下用例。用例模拟任务编辑、备注、释放和任务排序提交后的应答丢失，使用独立会话恢复在途发布记录。暂存归档、封存源租户并激活目标后，核对原始回执、已停用的 OpenSpec 边、队列顺序、分支清单、权限和图谱构建状态。在目标复验按排序领单及新建任务。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race \
  -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
  -run '^TestLiveScyllaPostgresTransfersFrozenTenant$' -count=1 -v
```

Runner 历史验收使用另一个空 TLS 测试库，通过 `MANTIS_POSTGRES_SCYLLA_RUNNER_TEST_DSN` 提供连接。用例对比活动执行、待释放占用和已结算历史，激活后核对原派发回执、证据及失败任务的重试限制。它还在激活后创建一项符合原空选择条件的任务，验证旧请求保持空结果、改参返回冲突，并用新请求领到该任务。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race \
  -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
  -run '^TestLiveScyllaPostgresTransfersRunnerHistory$' -count=1 -v
```

### 含代码图谱和知识数据的 PostgreSQL 切换

在 PostgreSQL 目标设置 `MANTIS_POSTGRES_DSN`、`MANTIS_INSTANCE_ID`、目标 `MANTIS_CONTENT_KEY_FILE` 和目标 `MANTIS_GRAPH_BLOB_DIR`。`db-scylla-stage` 还通过 `-source-content-key-file` 读取 ScyllaDB 原内容密钥。备份包密钥继续通过 `-backup-key-file` 单独提供。

```sh
mantis-hub db-scylla-stage -tenant "$tenant" -operation "$operation" \
  -backup "$bundle" -backup-key-file "$backup_key" \
  -source-content-key-file "$scylla_content_key"
```

可用同一个 `-source-content-key-file` 运行 `db-scylla-inspect`，离线获取通过验证的文档、记忆版本、删除水位、文件冲突、固定版本和回执计数。先在源端完成待执行的项目知识清理。暂存以目标密钥重封正文并重建搜索。使用以下命令复验隔离的真实 ScyllaDB 和 PostgreSQL TLS 目标。

```sh
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
```

暂存先重封图谱对象并持久化，再在同一 PostgreSQL 事务写入快照、构建、分支指针及写入栅栏。封存和激活前都复核目标对象。真实 CLI 复验需要 `codegraph` 和一个新的空 PostgreSQL TLS 测试库。复用相同连接变量时，每个跨库用例需要自己的空库。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race \
  -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
  -run '^TestLiveScyllaPostgresTransfersCodeGraphCLI$' -count=1 -v
```

模拟热点租户时，设置 `MANTIS_SCYLLADB_TEST_HOTSPOT=1` 在三成员脚本中追加压测，或设置为 `only` 单独运行两个负载用例。低争用用例由一个 Agent 顺序执行 40 次建单。热点用例使用 20 个 Agent、两个原生会话和一个项目，每个 Agent 并发进入后连续提交四次建单。日志记录写入成功数、成功写入的 p95、保护记录与提交头各自的 CAS 争用以及节点读写。热点用例另记录回收候选。完整服务容量以 OpenSpec 的业务合同为准。

在三成员夹具运行双 Hub HTTP 写入容量检查时，为 `--storage-contract` 设置 `MANTIS_SCYLLADB_HTTP_HOTSPOT=1`。七项共享合同按原规则执行。另由 20 个有独立凭证的 Agent 向两个真实 Hub 进程发送 80 次建单。报告的 `write_capacity` 记录成功应答、原始持久任务、对端回执、错误分布和 HTTP p95。夹具先读取原任务及唯一事件，再在对端重放已提交请求。写入全部确认且 p95 小于 100 ms 才通过该容量门槛。

```sh
MANTIS_SCYLLADB_HTTP_HOTSPOT=1 MANTIS_CONTRACT_REPORT=/tmp/mantis-scylla-http-hotspot.json \
  bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
```

比较已知 Linux Hub 构建和当前源码时，可以在同一组三成员数据库上按基线、候选、候选、基线顺序运行。每轮启动两个独立 Hub，使用新 keyspace，并保存包含构建摘要和容量结果的报告。两轮候选都要通过共享 HTTP 合同和 100 ms 写入门槛。基线容量供对照，基线的共享合同和负载仍须完整执行。

```sh
report_dir=$(mktemp -d)
bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot /path/to/linux-baseline-hub "$report_dir"
```

单项目一万任务的存储层快照需要单独运行。用例通过五份 OpenSpec 清单导入任务，在另一个原生会话中读取任务、依赖与游标。耗时统计从读取开始计算。

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -tags=scylladb_integration \
  ./hub/storage/scylladb -run '^TestLiveScyllaBoardTenThousandTasks$' -count=1 -timeout=5m30s -v
```

三成员 TLS、RF3 使用同一组数据与断言。

```sh
MANTIS_SCYLLADB_TEST_BOARD=only bash e2e/mantis/scylladb-team-atomicity.sh
```

### 业务提交与恢复合同

运行三成员 TLS/RF3 真库的九项业务提交与恢复合同，覆盖领单、Runner、出站队列、OpenSpec 和后台过期。每项都须实际通过。

```sh
bash e2e/mantis/scylladb-team-atomicity.sh --recovery-contracts
```

同机三成员故障夹具运行七项 HTTP 合同后，按顺序将成员数从三降为二、一，再恢复为三。两成员时继续写入并跨 Hub 核对回执。一成员时验证 503，恢复后检查该请求只有重试时才提交，另一个 Hub 可重放原回执。

```sh
MANTIS_CONTRACT_REPORT=./scylladb-quorum-recovery.json \
  bash e2e/mantis/scylladb-team-atomicity.sh --quorum-recovery
bash scripts/verify-mantis-storage-contract.sh scylladb-quorum-recovery ./scylladb-quorum-recovery.json
```

资源对照可设置 `MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS` 与 `MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB`。默认每节点为 1 个分片、1280 MiB。8 核、32 GB 的专用 Linux 测试机可先用默认配置跑基线，再以每节点 2 个分片、4096 MiB 跑同一构建和负载。报告记录请求的节点配置。两轮仍是单主机三成员，容量门禁继续使用各 Hub 的服务端 p95。

当前以 `(tenant_id, bucket)` 划分不可变节点，每个租户有 256 个可能的桶。租户提交头以 `tenant_id` 为分区键。单分区条件批次合并同桶节点；增加桶数会改变既有节点的寻址规则，也会扩大现行逐桶回收扫描的范围。20 Agent 单租户热点对照中，256 桶两轮通过容量门槛。16,384 桶两轮的协调器 CAS 写约增加 34%，其中一轮超出门槛。更大数据集应同时核对分区大小、协调器写入和回收时长。 [分桶真库对照](../../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-256-与-16384-桶的容量和回收对照) · [ScyllaDB 轻量事务](https://docs.scylladb.com/manual/stable/features/lwt.html)

### 三台数据库主机的容量验收

在隔离的三个 Linux 数据库节点上使用同一数据中心、三个机架、TLS 和 RF3。预先用 `init` 初始化独立的 `mantis_test_*` keyspace。压测从测试机运行同一 Hub 二进制的两个本地进程。沿用本页配置的 TLS 名称和 CA 文件，访问节点私网地址的 CQL 9042 与指标 9180。

为每台数据库主机配置可用的 SSH 别名和已知主机密钥。SSH 使用非交互认证。账户需要能读 Linux 启动标识、运行 `ip -o -4 addr show scope global` 和 `nodetool status`。每个数据库地址需要出现在对应主机的接口上。可以用 `MANTIS_SCYLLADB_SSH_CONFIG` 指定本次验收的 OpenSSH 配置文件。

```sh
export MANTIS_SCYLLADB_DEV_MODE=0
export MANTIS_SCYLLADB_PORT=9042
export MANTIS_SCYLLADB_DATACENTER=mantis_dc
export MANTIS_SCYLLADB_KEYSPACE=mantis_test_capacity
export MANTIS_SCYLLADB_HOST_BINDINGS='[
  {"ssh":"scylla-a","address":"10.0.0.11"},
  {"ssh":"scylla-b","address":"10.0.0.12"},
  {"ssh":"scylla-c","address":"10.0.0.13"}
]'
MANTIS_CONTRACT_REPORT=./scylladb-three-host-capacity.json \
  node e2e/mantis/storage-contract.mjs --scylladb-three-hosts /path/to/mantis-hub
bash scripts/verify-mantis-storage-contract.sh scylladb-three-host-capacity ./scylladb-three-host-capacity.json
```

压测前后都核对三个不同的 Linux 启动标识、节点和机架。三个 SSH 观察点须一致确认节点可用。报告只保留脱敏指纹，不含地址、SSH 别名和访问凭据。两个 Hub 各确认 40 笔，80 笔均须持久化与原回执重放。整体和各 Hub 的服务端写入 p95 均须小于 100 ms。客户端到 Hub 的往返单独记录。

该报告验证三个独立启动的 Linux 内核和正常容量。如果目标是三台物理服务器，按部署清单确认物理故障域，并执行对应的停机恢复测试。

### 三主机多数派恢复验收

使用独立的测试 keyspace 和新的标记目录。设置 `MANTIS_SCYLLADB_QUORUM_GATE` 指向该目录，将容量入口切换成 `--scylladb-three-hosts-quorum`。本轮只运行功能与故障合同。

| 等待夹具写入标记 | 操作 | 随后发布标记及文件内容 |
| --- | --- | --- |
| `baseline-committed` | 停止一台测试成员。等待两台成员可用。 | `two-members`，`2` |
| `quorum-committed` | 停止第二台测试成员。等待观察点只报告一台成员可用。 | `one-member`，`1` |
| `minority-rejected` | 重新启动两台测试成员，等待三台成员和原节点身份全部恢复。 | `three-members`，`3` |

按实际 `nodetool status` 确认后原子写入标记。最后用 `bash scripts/verify-mantis-storage-contract.sh scylladb-three-host-quorum REPORT.json` 核对节点数、HTTP 503、恢复后的原回执和单次项目事件。该脚本同时核对三台主机的放置证据。
