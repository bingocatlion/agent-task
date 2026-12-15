# Mantis Hub

Mantis 是 Go 实现的 Agent 协作与工作流执行平台。Mantis Hub 是它的独立任务中心，维护计划、任务租约、审核、任务状态、共享规则、文档和记忆。Mantis 执行平台复用上游工作流和 Runner。Agent 可通过 Streamable HTTP MCP、stdio 代理或 SDK 接入。管理后台使用 React 和 MUI，浏览器和 Tauri 复用同一构建。

## macOS 桌面

在 Apple Silicon macOS 打开 `Mantis.app` 即进入管理台。应用自动启动随包发布的 Go sidecar，并在本地建立 SQLite 数据库和 Owner 凭证。默认使用操作系统应用数据目录，如 macOS 的 `~/Library/Application Support/com.mantis.taskhub`。退出应用时 sidecar 随之结束。

顶部展示本地 Hub 地址。「本地连接」可查看实际数据目录，并按需显示供本机 CLI 或浏览器使用的 Owner Token。macOS 使用钥匙串，首次升级会保留原 Token 并核对读回内容，再移除旧的 `owner.token`。其他平台继续使用用户数据目录下的受控凭证文件。桌面 WebView 通过本地桥接调用 API。关闭并重开应用后，端口可能改变，数据和 Token 会持续保留。可用 `MANTIS_DESKTOP_DATA_DIR` 在启动时指定本地数据目录。

「团队工作台」会记住最近的服务地址和部署路径，在独立窗口打开。保存的地址省略查询和片段，登录时输入团队自己的 Token。浏览器或本地 Hub 同步失败时，管理台仅显示本页最近一次成功读取的任务概况。恢复连接并读取新数据后，写操作入口恢复。

桌面托盘显示当前本地项目的待审核数、进行中任务数和工作或空闲 Agent 数。在「本地连接」可按项目订阅通知。通知汇总新增审核、待批准的 Agent 注册和租约过期，标出达到重试上限的阻塞数量。退出后保留订阅和已读事件位置。关闭主窗口时可从托盘重新打开，通过菜单「退出 Mantis」停止应用。系统通知横幅由操作系统的应用通知权限决定。团队窗口使用独立的团队服务身份。

从仓库根目录运行 `make mantis-package-desktop`。macOS 默认生成 `mantis/web/src-tauri/target/release/bundle/macos/Mantis.app`，构建需要可用的 Xcode 工具链。使用其他 Tauri 打包目标时可覆盖 `MANTIS_TAURI_FLAGS`。安装后的应用运行所需资源都在应用包内。

## 外观

在顶栏打开「外观」，可选浅色、深色、跟随系统和预设皮肤。Mantis 绿为默认，另有海蓝、暮紫和石墨。浅色和深色各自记忆所选皮肤。同源浏览器页面共享设置，独立站点和桌面 WebView 分别保存。点击「恢复默认」可重新启用跟随系统和 Mantis 绿。

## 构建、安装与数据库管理

从仓库根目录执行这些命令：

| 命令 | 用途 |
| --- | --- |
| `make mantis-build` | 构建 Hub 二进制和 Web 管理台。 |
| `make mantis-package` | 打包独立 Hub、Web 资源、使用说明和许可证。默认输出 `bin/mantis/mantis-hub.tar.gz`。 |
| `make mantis-package-desktop` | 构建 Tauri 桌面安装包。 |
| `make mantis-install` | 构建 Hub 和 Web，初始化默认本地数据库。 |
| `make mantis-db-init` | 初始化指定 SQLite 文件。执行已存在的数据库时，会校验历史并应用尚未执行的迁移。 |
| `make mantis-db-upgrade` | 对现有 SQLite 文件显式执行版本校验与升级。 |
| `make mantis-db-status` | 查询当前版本、目标版本和已审计 SQL 历史，不应用迁移。 |
| `make mantis-db-backup` | 在线备份 SQLite 数据库和图谱产物。指定新的 `MANTIS_BACKUP_DIR`。 |
| `make mantis-db-restore` | 校验 `MANTIS_BACKUP_DIR`，恢复到新的 `MANTIS_RESTORE_DIR`。 |
| `make mantis-storage-contract` | 在同机两个 Hub 进程上运行存储黑盒用例并输出 JSON 证据。 |
| `make mantis-run` | 启动 Hub 与 Web 管理台，自动检查并升级数据库。 |

`MANTIS_OUT` 默认是 `bin/mantis`。可用 `MANTIS_DB` 指定数据库文件，默认是 `$(MANTIS_OUT)/data/mantis.db`。例如：

```sh
make mantis-db-upgrade MANTIS_DB="/path/to/Mantis Data/mantis.db"
make -s mantis-db-status MANTIS_DB="/path/to/Mantis Data/mantis.db"
```

Hub 打开监听端口前，会核对数据库版本与审计历史，并按顺序执行待应用的内嵌 SQL。迁移、版本号和审计记录在同一个 SQLite 事务内提交。校验出错、数据库版本比程序新，或迁移 SQL 失败时，程序会报错并退出。

每条 `schema_migrations` 记录包含 SQL 版本、文件名、SHA-256、记录时间和来源。旧版数据库通过结构核对后以 `legacy` 补录，记录时间是补录时间。新执行的 SQL 以 `applied` 记录。已发布的 SQL 需要原样保留，新的 schema 变更以连续编号添加到 `mantis/hub/migrations/`。

备份可以在 Hub 运行时执行。完成标记 `manifest.json` 包含数据库、图谱成员的大小和 SHA-256，以及数据库 schema 版本。恢复会核对 SQL 账本、完整性、外键及可达图谱。命令成功后，从 `MANTIS_RESTORE_DIR/mantis.db` 启动新的 Hub。恢复目录和备份目录均应保存在仅运维主体可访问的位置。

## PostgreSQL 迁移验收

在现有 PostgreSQL 数据库上复验 schema 初始化或查询账本时，从环境提供 `MANTIS_POSTGRES_DSN`，可选设置用于审计的 `MANTIS_INSTANCE_ID`。连接参数支持 `sslmode=verify-full`、信任根证书路径和 `pool_max_conns`。

```sh
make mantis-db-init MANTIS_DB_DRIVER=postgres
make mantis-db-status MANTIS_DB_DRIVER=postgres
make mantis-db-upgrade MANTIS_DB_DRIVER=postgres
```

这组管理命令使用 PostgreSQL 原生迁移，当前目标版本为 PostgreSQL SQL 059。SQL 056 给新完成的 Runner 派发保存终态证据摘要，SQL 057 为派发 outbox 记录进度观测标识。SQL 058 为后台租约回收和注册过期记录批次标识，支持提交后的断连对账。SQL 059 并发构建任务备注的游标索引。使用独立运行角色时，升级后重新应用 `mantis/deploy/postgres/roles.sql`。安装时以 `mantis-db-status` 返回的目标版本为准。可运行 `bash e2e/mantis/postgres-schema.sh` 在隔离临时库复验双实例迁移、任务、任务审核、Agent 注册审批、图谱、切库回执和备份恢复。安装 CodeGraph 后可加 `MANTIS_VERIFY_CODEGRAPH=1` 复验真实索引。

启动时同时核对 SQL 账本和数据库的实际结构。即使账本已是 SQL 041，跨库回执类型约束与该版本的清单不一致时，`auto` 与 `audit` 模式都会拒绝启动并保留原账本。 [PostgreSQL 初始化与启动审计验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-初始化与启动审计)

### SQLite 切换前冻结

```sh
mantis-hub db-cutover status -db ./mantis.db
mantis-hub db-cutover freeze -db ./mantis.db -id team-move -expected-epoch 1
mantis-hub db-backup -driver sqlite -db ./mantis.db -out ./mantis-frozen-backup
```

先清理活跃租约和未决 Runner 派发，再使用状态返回的真实代次。冻结提交后，状态与数据库触发器共同阻止后续写入。旧 Hub 同样受持久数据库触发器约束。备份清单通过 `cutover` 字段标识冻结代次，恢复后继续保持冻结。原库在封存前可使用 `mantis-hub db-cutover abort -db ./mantis.db -id team-move -expected-epoch 2` 解除冻结。保留原 SQLite 文件和同目录的 `.cutover-witness`，两者用于核验原库身份。

### PostgreSQL 暂存冻结备份

在专用空目标配置 `MANTIS_POSTGRES_DSN` 和 `MANTIS_TENANT_ID`。

```sh
mantis-hub db-cutover stage -backup ./mantis-frozen-backup
mantis-hub db-cutover target-status
```

暂存回执包含目标 ID、源镜像摘要、冻结代次、已导入行数及待转换关系。业务表触发器继续阻止写入，核对使用 `target-status` 或数据库只读查询。独占接写和接写后的反向迁移已在隔离单租户真库通过往返演练。按下文核对回执并启用。

源库有加密文档时，通过 `MANTIS_CUTOVER_SOURCE_KEY_FILE` 提供 SQLite 的历史内容密钥，通过 `MANTIS_CONTENT_KEY_FILE` 提供 PostgreSQL 的目标密钥。如果两端使用同一密钥文件，可只设置 `MANTIS_CONTENT_KEY_FILE`。在同一暂存事务内校验源标签、导入文档修订并登记目标密钥标签。导入或校验失败可用同一冻结备份重试。

图谱迁移使用同一组源、目标密钥。配置 `MANTIS_GRAPH_BLOB_DIR` 指向目标 Hub 的共享图谱目录。源备份须包含图谱清单引用的加密文件。暂存会重新加密图谱，并写入分支权限、构建记录及默认分支和各分支的指针。确认数据库回滚后清理本批新写的对象。提交状态未知时保留对象，重新执行同一暂存命令进行对账。

### 封存原 SQLite 源库

用同一个 PostgreSQL 连接配置读取 `target-status`。确认待转换关系为空，记录暂存回执中的 `target_id`。在原 SQLite 主机执行，参数使用当前冻结及暂存回执中的实际值。

```sh
mantis-hub db-cutover seal -db ./mantis.db -id team-move -expected-epoch 2 -target-id "$target_id"
mantis-hub db-cutover status -db ./mantis.db
```

封存校验已暂存目标和原库快照摘要。相同绑定可重试。通过 Mantis 恢复的 PostgreSQL 暂存副本会收到新的目标 ID。封存后，原库维持只读，普通取消命令会被拒绝。封存后可按下节启用已绑定的目标。SQL 043 冻结库可使用当前 CLI 取消冻结，随后升级至 SQL 044。重新冻结原库后选取新的空目标进行暂存。

### 启用已封存的 PostgreSQL 目标

在原 SQLite 主机使用与封存一致的 `MANTIS_POSTGRES_DSN`、`MANTIS_TENANT_ID` 和内容密钥配置。通过 `MANTIS_OWNER_TOKEN` 提供目标 Owner 凭证。使用原冻结回执中的源文件、切换 ID、冻结代次及目标 ID。

```sh
mantis-hub db-cutover activate -db ./mantis.db -id team-move -expected-epoch 2 -target-id "$target_id"
mantis-hub db-cutover target-status
```

目标显示 `active` 后，可使用同一个 Owner 和租户配置启动 PostgreSQL Hub。重复执行相同接写命令可读取原接写回执。原 SQLite 保持封存。接写后如需交回 SQLite，使用下文返程流程导入 PostgreSQL 接写后的新增数据。

### 冻结已接写的 PostgreSQL

反向迁移的源库应为原激活的单租户 PostgreSQL 数据库。清理活跃租约、未结算 Runner 和执行占用后，用 `target-status` 核对当前代次及原目标 ID。

```sh
mantis-hub db-cutover freeze-return -id team-return -expected-epoch 2 -target-id "$target_id"
mantis-hub db-backup -driver postgres -out ./mantis-return-backup
```

冻结后 `target-status` 返回 `return-frozen`，现有和重启的 Hub 继续提供只读查询。备份清单带有 `postgres_return`，原生恢复会核对冻结回执。原库需要继续接写时，`db-cutover abort-return` 使用相同切换 ID、目标 ID 与当前冻结代次。成功取消会递增代次。

### 生成 SQLite 返回暂存库

配置同一租户的 `MANTIS_POSTGRES_DSN` 与 `MANTIS_TENANT_ID`。DSN 可指向原冻结库或核验后的只读恢复库。`-target-id` 始终使用 `postgres_return.target_id`，`-expected-epoch` 使用冻结回执里的代次。提供一个父目录已存在的输出路径。

通过 `MANTIS_CONTENT_KEY_FILE` 提供 PostgreSQL 内容密钥文件。源库有加密文档、计划、图谱或记忆时，另用 `MANTIS_CUTOVER_TARGET_KEY_FILE` 指定 SQLite 的私有密钥文件。有图谱时，通过 `MANTIS_GRAPH_BLOB_DIR` 指向所连接 PostgreSQL 库对应的对象目录。暂存校验源密钥和密文，再用 SQLite 目标密钥重封。启动只读 SQLite Hub 时，把 `MANTIS_CONTENT_KEY_FILE` 指向同一份 SQLite 密钥文件。

```sh
mantis-hub db-cutover stage-return -id team-return -expected-epoch 3 -target-id "$target_id" -out ./mantis-return-sqlite
mantis-hub db-cutover status -db ./mantis-return-sqlite/mantis.db
```

新库处于 `return-staged`，可启动 Hub 查询文档版本、发布历史、任务、图谱、记忆、规则和已结算的 Runner 记录。SQLite 按权限从已迁移版本重建进程内搜索索引。目录分页使用 SQLite 返回的新游标。有图谱时，`mantis.db.graphs` 和 `mantis.db` 在同一个目录发布，移动或归档时保留两者。输出目录需要支持排他目录重命名。

回执的 `copied`、`reconciled` 和 `deferred` 显示已复制、已对账与待转换数据。`source_sha256` 标识冻结投影，`target_sha256` 校验实际暂存数据。同一来源、目标密钥和输出路径可重试，复用时会校验账本、栅栏和目标行。以 `MANTIS_OWNER_TOKEN` 提供原 PostgreSQL Owner 凭证才能启动暂存服务。正式接写需要 SQLite SQL 053，较早的暂存库需选一个新路径重新暂存。往返迁移需使用同一 PostgreSQL 租户以保留原生 Runner、建单和审批请求指纹的作用域。

历史与原生领单回执保留密文及原凭证约束。旧租约重试返回 `LEASE_LOST`，原空结果仍为空。历史和原生交接保留已完成的续领结果，未完成的续领可在可写目标上继续。往返迁移继续使用原 PostgreSQL 租户。

### 封存 PostgreSQL 并激活 SQLite

先用 `mantis-hub init -driver postgres` 将源库升级至当前目标版本，再冻结并暂存。封存和激活在将运行 SQLite Hub 的机器上执行。使用同一个服务账户和目标数据库的最终路径。DSN 指向**原冻结 PostgreSQL 库**，并保留源图谱、源密钥、原 Owner 和 SQLite 目标密钥的配置。核对暂存回执中 `deferred` 为空。源端对账需要可用临时空间来重算投影。

```sh
mantis-hub db-cutover seal-return -id team-return -expected-epoch 3 -target-id "$target_id" -db ./mantis-return-sqlite/mantis.db
mantis-hub db-cutover activate-return -id team-return -expected-epoch 3 -target-id "$target_id" -db ./mantis-return-sqlite/mantis.db
mantis-hub db-cutover status -db ./mantis-return-sqlite/mantis.db
```

源库一旦显示 `return-sealed`，`abort-return` 被拒绝。SQLite 激活失败时可以用相同路径和参数重试。SQLite 显示 `writable` 和 `return_activation` 后，使用原 Owner 与 SQLite 内容密钥正常启动 Hub。

本机凭证默认存入服务账户的系统配置目录下 `mantis/return-witnesses`。可通过 `MANTIS_RETURN_WITNESS_DIR` 指定目标数据库目录之外的私有绝对路径。激活与服务启动使用同一目录。备份文件与本机凭证分开保管。同机恢复时先停止写入并核对当前权威库，再恢复到原数据库路径。若数据库已再次移交写入权，按当前权威库的恢复流程执行。

### 核验 MongoDB 回迁的 PostgreSQL 源库

将 `MANTIS_POSTGRES_DSN` 指向从 MongoDB 切入后取得写入权的原 PostgreSQL 库。设置 `MANTIS_TENANT_ID`、`MANTIS_OWNER_TOKEN` 和源 PostgreSQL 的内容密钥、图谱目录。首次冻结的期望代次取 `target-status` 中的 `mongo_seal.sealed_epoch`。冻结后的核验使用新 `postgres_return.epoch`。

```sh
mantis-hub db-cutover freeze-return -return-driver mongodb -id team-return \
  -expected-epoch "$current_epoch" -target-id "$target_id"
mantis-hub db-mongo-return-inspect -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch"
```

核验结果仅包含冻结回执、原 MongoDB 封存回执、各表行数、已验证的图谱对象数和 `source_sha256`。再次运行时附带 `-expected-sha256 "$source_sha256"` 可核对源库是否仍与前次匹配。遇到旧代次、恢复副本、取消后的原库或数据不匹配时，命令以错误退出。目标封存与接写仍待交付。

选定专用空库后，将 `MANTIS_MONGODB_URI` 和 `MANTIS_MONGODB_DATABASE` 指向 MongoDB 目标。PostgreSQL DSN、Owner 凭证、源内容密钥和源图谱目录继续用于来源核验。

```sh
mantis-hub init -driver mongodb
mantis-hub db-mongo-return-reserve -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256"
```

预约回执的 `target_id` 是 MongoDB 目标集合 UUID，`postgres_target_id` 是正向切换时的 PostgreSQL 原目标 ID。相同参数可复查预约。处于 `reserved` 的目标库会拒绝普通 Hub 启动，恢复副本保持停写。

```sh
mantis-hub db-mongo-return-stage -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

暂存导入项目、仓库绑定、计划、任务、依赖和项目事件，并保留计划更新时间。使用相同参数重试会逐条核对目标记录。回执通过 `copied` 和 `deferred` 记录已导入范围和待处理数据。目标保持停写，封存和接写待后续步骤。

项目暂存完成后，使用同一来源摘要和目标 UUID 暂存原 Owner、Agent、凭证及项目授权。

```sh
mantis-hub db-mongo-return-authority -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

回执记录三类目标集合的计数及回迁待办。原凭证继续遵守撤销状态、项目范围、通道和资源权限。过期、撤销、最近使用与心跳时间可按原精度读取。MongoDB 用向上取整的 BSON 日期判断毫秒级期限，按存储的余数还原原时间。目标仍处于停写阶段。

```sh
mantis-hub db-mongo-return-reviews -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

审核暂存使用已登记的原凭证来源恢复当前提交、打回优先和待写回的清单条目。逐条核对项目、任务、提交代次、检查项和指纹。没有凭证行的旧 Runner 提交须核对完整领单与提交事件、实际成功结果和原派发凭证。打回期限沿用原时间，毫秒级查询按向上取整的 BSON 日期执行。无法证明的提交和历史代次列入 `deferred`。原 PostgreSQL 与预约目标继续停写。

```sh
mantis-hub db-mongo-return-history -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

任务历史暂存保留原笔记编号、作者、记录顺序和完整的检查点版本。最新快照须与历史中的最新版本一致。项目事件、任务笔记和两类检查点保留原时间精度。MongoDB 用 BSON 日期执行查询，并存储毫秒以下的余数供读取和校验。相同请求逐条核对正文和时间。原 PostgreSQL 与预约目标继续停写。

```sh
mantis-hub db-mongo-return-documents -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_target_key_file"
```

保留 `MANTIS_CONTENT_KEY_FILE` 指向 PostgreSQL 源密钥文件。用 `-mongo-content-key-file` 指定 MongoDB 目标密钥文件。文档暂存保留项目、变更、任务作用域和完整版本，并复制原文档写入回执。回执和文档版本保留原时间值。文档的毫秒以下时间随正文一起校验。备份或核对目标 MongoDB 时，使用目标密钥文件。

```sh
mantis-hub db-mongo-return-memory -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_target_key_file"
```

记忆暂存保留原作用域、版本、删除边界及原创建和删除时间。目标重新加密正文，并用自己的密钥为当前可见的项目和任务记忆生成搜索索引。原普通写入与删除回执保留。文件冲突、固定版本、同步与保留策略回执继续由后续步骤处理。两端仍处于停写阶段。

```sh
mantis-hub db-mongo-return-files -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_target_key_file"
```

文件暂存保留冲突候选、审核结果、固定版本及原文件同步、审核和知识保留回执。候选使用目标密钥重新加密。冲突创建和审核时间及固定时间保留原精度。缺少记录人和时间的旧固定项仍保护原版本，来源记为未知。两端保持停写。

```sh
mantis-hub db-mongo-return-refs -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

仓库分支暂存保留最新分支清单、原观察时间、提交号、默认分支和当前访问策略。原请求回执也随之暂存，历史策略只用于核对原响应。目标继续按当前项目和分支授权读取。

```sh
mantis-hub db-mongo-return-graphs -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_target_key_file" \
  -mongo-graph-blob-dir "$mongo_target_graph_dir"
```

先完成分支暂存。保留 `MANTIS_GRAPH_BLOB_DIR` 指向 PostgreSQL 的源图谱目录，并为预约 MongoDB 目标指定独立图谱目录。命令用目标密钥重新加密图谱，保留原构建、快照、分支指针及发布回执。构建和快照保留原创建时间。重复执行会验证目标对象及元数据，目标继续停写。

```sh
mantis-hub db-mongo-return-plans -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_target_key_file"
```

图谱暂存后，使用同一目标内容密钥文件暂存 OpenSpec。预览、已发布结果、上传清单与已上传分段保留原 ID 和版本。冲突正文重新加密，保留待审状态、审核者、最近观察及审核时间。预览保留原创建时间。目标保持停写，未上传的分段仍按原清单等待补传。

```sh
mantis-hub db-mongo-return-legacy-rules -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

OpenSpec 暂存后，迁回旧版规则。命令保留每个规则的原正文、版本和创建时间，重建当前版本记录，并保留每个项目的固定版本或跟随策略及优先级。目标继续停写。

```sh
mantis-hub db-mongo-return-rules -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

旧版规则暂存后，迁回新版规则集、发布快照、项目与仓库绑定、覆盖、委托权限和工作区同步回执。原草稿摘要和确认时间保留，目标保持停写。

```sh
mantis-hub db-mongo-return-registrations -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

新版规则暂存后，迁回 Agent 邀请、申请、审批和领取回执。申请保留原状态、项目权限与时间精度。领取回执保留密文和原凭证摘要，凭证继续遵守已迁移的有效期和撤销状态。目标保持停写。

```sh
mantis-hub db-mongo-return-runner -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

Agent 注册暂存后，迁回 Runner 绑定、自动派发策略和已结束的执行。保留原请求及运行 ID、尝试次数、绑定版本、执行输入和结果证据。通过任务事件恢复失败重试状态。源库在冻结前须结清占位和出站队列。暂存和重放均保持停写。

```sh
mantis-hub db-mongo-return-control-receipts -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

Runner 历史暂存后，迁回凭证签发、轮换、续期和检查清单回写回执。凭证密文按原字节保存，登录仍使用当前凭证状态。回写确认和冲突保留各自的原请求、文件摘要和时间。重复执行核对目标回执，目标继续停写。

```sh
mantis-hub db-mongo-return-task-receipts -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id"
```

凭证和回写回执暂存后，迁回任务命令回执。建单批次保留原响应顺序。检查点按原来源核对请求摘要。已结束和空队列的领单结果保留原密文。源库继续停写，目标仍等待正式接写。

```sh
mantis-hub db-mongo-return-catalog -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_content_keys"
```

任务回执暂存后，核对 PostgreSQL 的内容密钥账本和 MongoDB 的目标密钥登记。MongoDB 分别验证文档与图谱密钥。命令保留原租户授权版本作为切换审计，并核对当前共享记忆版本和目标搜索索引。已索引和待索引的源记录都按目标密钥核对。重复执行会验证目标正文、版本和搜索词项。源库和目标继续停写。

全部阶段暂存后，使用相同的源 PostgreSQL 配置、目标 MongoDB 配置、两端密钥及图谱目录核验回迁。

```sh
mantis-hub db-mongo-return-ready -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -mongo-content-key-file "$mongo_content_keys" \
  -mongo-graph-blob-dir "$mongo_target_graph_dir"
```

命令重新读取冻结的 PostgreSQL 数据和 MongoDB 原预约目标。任一暂存阶段缺失、仍有待转换数据、内容漂移或出现额外回执都阻止核验。成功报告包含目标摘要和各集合条数。读取报告期间及之后，两端继续停写。

核验后，将报告的 `target_sha256` 传给封存命令。命令用原冻结 PostgreSQL 库及原预约 MongoDB 库重新核对数据，然后写入不可取消的源库封存回执。

```sh
mantis-hub db-mongo-return-seal -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -expected-target-sha256 "$target_sha256" \
  -mongo-content-key-file "$mongo_content_keys" -mongo-graph-blob-dir "$mongo_target_graph_dir"
```

封存需要 PostgreSQL SQL 053。已在 SQL 052 冻结的来源升级后保留原摘要。相同参数返回原回执，其他目标被拒绝。恢复的 PostgreSQL 副本保留记录和停写状态。目标继续停写，等待接写。

封存成功后，使用相同的坐标、密钥和摘要接写。接写需要 MongoDB BSON 030。早先用 BSON 029 核验的合法预约可升级后继续使用原摘要。

```sh
mantis-hub db-mongo-return-activate -id team-return -target-id "$target_id" \
  -expected-epoch "$frozen_epoch" -expected-sha256 "$source_sha256" \
  -mongo-target-id "$reserved_mongo_id" -expected-target-sha256 "$target_sha256" \
  -mongo-content-key-file "$mongo_content_keys" -mongo-graph-blob-dir "$mongo_target_graph_dir"
```

接写命令读取 PostgreSQL 原库的实时封存回执，并复核 MongoDB 的物理身份、暂存内容、图谱与数据库时钟。接写回执和九条写入栅栏在一个事务更新。相同参数重试返回原回执。MongoDB 原生恢复为副本签发新的集合 UUID，保留原回执并禁止副本接写。PostgreSQL 源库继续停写。

### PostgreSQL 备份和恢复

使用与数据库兼容的 `pg_dump`、`pg_restore` 和 `psql`。备份覆盖源数据库的整个 `mantis` schema 及其加密图谱。源 Hub 有图谱时，从同一共享目录提供 `MANTIS_GRAPH_BLOB_DIR`。恢复时选择独立且没有 `mantis` schema 的目标数据库，并提供匹配的 `MANTIS_CONTENT_KEY_FILE`。密钥配置独立保存。备份包记录密钥校验标签。

从解包目录执行。`MANTIS_SOURCE_DSN` 使用源库的只读备份账号，`MANTIS_TARGET_DSN` 使用隔离恢复库的数据库所有者。

```sh
MANTIS_POSTGRES_DSN="$MANTIS_SOURCE_DSN" ./mantis-hub db-backup -driver postgres -out /path/to/new-backup
MANTIS_POSTGRES_DSN="$MANTIS_TARGET_DSN" ./mantis-hub db-restore -driver postgres -backup /path/to/new-backup -out /path/to/new-restore
MANTIS_POSTGRES_DSN="$MANTIS_TARGET_DSN" ./mantis-hub db-status -driver postgres
```

恢复只接受可信来源的归档，提交前核对文件、迁移账本、图谱引用和密钥标签。接下来启动隔离 Hub 时，将 `MANTIS_GRAPH_BLOB_DIR` 指向恢复目录下的 `graphs` 并使用源租户对应的 Owner 凭证。若连接在提交时断开，先核对目标库及已保留的图谱目录。Runner 生产接管仍按切换流程执行。 [真库验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-原生备份与隔离恢复)

### 发布与恢复操作手册

检查安装、升级、正反向切换、权威库和运维容量边界时，使用 [Mantis Hub 数据库运维手册](database-operations.md)。

### PostgreSQL 任务运行时

在环境中设置 `MANTIS_POSTGRES_DSN`、`MANTIS_TENANT_ID` 和 `MANTIS_OWNER_TOKEN`，然后运行 `mantis-hub serve -driver postgres`。同一租户的 Hub 实例使用相同的 Owner 凭证，可分别设置 `MANTIS_INSTANCE_ID` 以区分审计来源。REST 和 MCP 支持项目和凭证管理、身份查询、建单、领单、续租、检查点、同 Agent 恢复、交接和审核。任务运行时使用默认 30 分钟租约。 [PostgreSQL 运行时验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-006-任务运行时)

#### 分离数据库角色

团队部署为专用数据库准备三个互不继承权限的普通登录角色。认证由 PostgreSQL 或托管服务管理。连接使用 TLS `verify-full`。数据库角色与 Hub API 的 Owner、Agent、审核员分别配置。

| 数据库角色 | 权限与用途 |
| --- | --- |
| `mantis_schema_owner` | 专用数据库和 `mantis` schema 所有者。用于初始化、升级、恢复和会改变写入权的切换命令。 |
| `mantis_runtime` | 读取 `mantis` schema，执行业务所需的 INSERT、UPDATE、DELETE。迁移账本、切换回执、导入历史可读。 |
| `mantis_backup` | 读取 `mantis` schema，用于原生快照。Graph Blob 与独立密钥配置沿用备份章节。 |

由数据库管理员在专用数据库撤销 `PUBLIC` 的数据库权限，为三个角色保留所需连接权限，并确认 `public` schema 的 CREATE 已撤销。数据库角色无需超级用户、建库、建角色、复制或绕过行权限。角色名称可以自定义。

从解包目录执行以下命令。安装或升级时先用数据库所有者初始化。恢复成功后可直接重新授予角色权限。迁移 DSN 应兼容 `psql`。

```sh
MANTIS_POSTGRES_DSN="$MANTIS_PG_MIGRATION_DSN" ./mantis-hub init -driver postgres
psql "$MANTIS_PG_MIGRATION_DSN" -X -v ON_ERROR_STOP=1 \
  -v runtime_role=mantis_runtime -v backup_role=mantis_backup -f deploy/postgres/roles.sql
MANTIS_POSTGRES_DSN="$MANTIS_PG_RUNTIME_DSN" MANTIS_POSTGRES_SCHEMA_MODE=audit \
  ./mantis-hub serve -driver postgres -web-dir ./web
```

`audit` 模式在接流量前以只读事务核对 SQL 版本、校验和数据库实体。待升级、待恢复的迁移阶段及账本异常都会阻止启动。发布时先执行迁移，再应用角色权限和启动新版实例。自托管默认 `auto` 模式启动时自动升级并记录 SQL 账本。备份任务使用只读备份 DSN，恢复到独立空库后重新应用角色权限。

同一主机的两个 Hub 与 PostgreSQL 处理单个热点项目时，可从运行 DSN 的 `pool_max_conns=4` 开始复验。8 核 ECS 的两轮 Docker 网桥标准负载中，较慢 Hub 的服务端写入 p95 分别为 46.8 和 46.3 ms。核定部署值时，也要核对总吞吐量、续租分位数及 Hub 到数据库的链路。 [连接池容量对照](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-连接池容量对照)

加上 `-web-dir mantis/web/dist` 可启用项目页面和 MCP 接入向导。Agent 可用 `hub-start` 和 `hub-resume` 读取工作指引和恢复上下文。MCP 的 `get_latest_snapshot` 读取最新快照，`list_snapshots` 按版本分页读取历史摘要。PostgreSQL 支持版本化文档、规则渲染、工作区记忆、持久检索及提交级图谱。 [身份与向导验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-mcp-身份与接入向导) · [快照历史验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-015-任务快照历史)

项目状态可通过 `GET /api/hub/v1/projects/{project}/snapshot` 读取任务和对应的 `event_cursor`。用该游标订阅 `/events/stream`，重连时通过 `Last-Event-ID` 续读，或调用 `/events?after=<cursor>` 轮询，每页最多 200 条。收到 `CURSOR_RESET` 时重新读取快照。相同租户的 Hub 实例可交替处理这些请求。项目成员和只读 Agent 可读已授权项目的状态，`/audit` 由 Owner 读取。

PostgreSQL 受管派单在 Hub 服务端配置 `MANTIS_LOOPFORGE_URL` 和 `MANTIS_LOOPFORGE_TOKEN`。Owner 用 `dispatch-bind` 登记平台项目、工作流和 Runner。Agent 用 `dispatch` 发起任务。Owner 可用 `dispatch-reconcile` 取消、核对、释放或恢复任务的派发资格。`dispatch-auto` 启用、停用和查询项目自动选单策略，停用后后台仍按原键核对已创建的运行。 [真实 Runner 自动选单验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-014-runner-自动选单)

批量建单可调用 `POST /api/hub/v1/tasks/create-batch` 或 MCP `create_tasks`。`depends_on_refs` 指向同一批的任务 `ref`，`depends_on` 指向同一项目的已有任务 ID。两种通道使用相同的 `request_id` 对账规则。运行 `bash e2e/mantis/postgres-schema.sh` 复验共用存储黑盒、会话中断和跨实例恢复。 [验收细节](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-批量建单与共用存储合同)

Owner 可用 `mantis-hub link-repo` 获取仓库绑定 ID，再用 `mantis-hub import -project PROJECT -change CHANGE -file PATH -repository ID -import-request-id FIRST_IMPORT` 导入单个 `tasks.md`。可以加 `-sequential` 让同章节的条目依次依赖。绑定计划要求工作区匹配远端与相对路径。中断后用相同文件、参数和请求 ID 重试可取得原任务结果。发布新的清单使用新请求 ID，既有任务状态与依赖继续保留。未提供请求 ID 时，CLI 会为仓库绑定和单文件导入生成 ID。REST 和 MCP 使用 `request_id`。[单文件导入回执](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#单文件清单导入回执)

多文件导入要求参与处理的 PostgreSQL Hub 实例通过 `MANTIS_CONTENT_KEY_FILE` 加载同一份内容密钥配置。Owner 可用 `mantis-hub import -project PROJECT -change CHANGE -file PATH -bundle -dry-run` 预览。大于 2 MiB 的变更包自动走清单登记、逐文件上传及预览。检查结果后，用 `apply-import` 提交预览 ID、摘要和预期计划版本。任务、文档及应用回执在同一事务发布。发布应答持续断开时，错误信息会列出预览 ID、摘要与预期版本。对同一项目和变更，用原坐标重试 `apply-import`。项目成员可通过 REST 或 MCP 读取已发布计划文档及指定版本。 [应用与回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-009-多文件发布)

审核通过后，Owner 可用 `mantis-hub sync -project PROJECT -change CHANGE -file PATH -dry-run` 预览回写。去掉 `-dry-run` 后在本地 Git 工作区写入并回报确认。确认保存审批版本、文件摘要和稳定 ID。REST 支持查询待回写项、报告冲突及查询原回执，MCP `spec_sync_pending` 与 `mark_spec_synced` 使用相同坐标。 [实际工作区验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-审批与工作区回写)

## 独立 Hub 和浏览器后台

启动 Hub 前，设置并保存自己的 `MANTIS_OWNER_TOKEN`：

```sh
export MANTIS_OWNER_TOKEN="$(openssl rand -hex 32)"
make mantis-run
```

如果使用独立压缩包，从解压目录运行：

```sh
./mantis-hub serve -db ./mantis.db -web-dir ./web
./mantis-hub db-status -db ./mantis.db
```

Linux 服务账号需要可写的持久用户配置目录来保存内容密钥。也可以通过 `MANTIS_CONTENT_KEY_FILE` 指定已准备的私有密钥文件。升级和重启时继续使用同一份密钥。

浏览器访问 `http://127.0.0.1:7420`。独立部署前端时把 `/api/hub/v1/` 同源代理到 Hub。远程 Agent 应连接 TLS 服务端，例如从 Hub 主机指定 `-listen 0.0.0.0:7420 -tls-cert /path/hub.crt -tls-key /path/hub.key`，客户端使用证书对应的 HTTPS 主机名。

### 请求配额与浏览器来源

`mantis-hub serve` 默认对同一进程的 REST、MCP 和公开注册应用请求配额。超过速率或并发上限返回 HTTP 429、`RATE_LIMITED` 和秒数形式的 `Retry-After`。SSE 有独立并发额度，断开后释放，占用的请求速率仍与普通操作同计。Token 只在通过验证后按摘要计量。IP 使用直接连接的地址，忽略转发请求头。

| 计量维度 | 每秒速率 | 突发 | 普通并发 | SSE 并发 |
| --- | ---: | ---: | ---: | ---: |
| 当前租户 | 1024 | 2048 | 128 | 128 |
| 每个客户端 IP | 512 | 1024 | 96 | 64 |
| 每个已认证 Token | 100 | 200 | 32 | 8 |
| 每个 IP 的公开注册附加额度 | 8 | 32 | 8 | 不适用 |

通过 `MANTIS_HUB_POLICY` 覆盖需要调整的字段，其余沿用默认值。以下配置降低单凭证的速率，并准许独立部署的管理台跨域访问。

```sh
export MANTIS_HUB_POLICY='{"token":{"rate":30,"burst":60,"concurrent":12,"streams":4},"allowed_origins":["https://ui.example.com"]}'
```

`allowed_origins` 接受 HTTPS 或回环 HTTP 的明确来源。同源访问和无 `Origin` 的 CLI 请求按各自正常鉴权处理。TLS 在代理终止时，把代理对外的浏览器来源列入允许列表。反向代理后的 Hub 会把代理地址计为直接连接 IP。如需按真实客户端地址或限制同租户多个副本的合计请求，由共同入口执行该策略，或按固定副本数量分配实例额度。桌面模式使用相同的内置配额。

公开注册 JSON 上限 4 KiB，MCP 单次请求上限 4 MiB，图谱发布保留专用制品大小限制。Go 宿主自行挂载 Handler 时，可使用 `hub.NewRequestGuard` 和 `Wrap` 启用同一入口策略。 [部署安全验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#hub-入口配额与部署安全)

### Agent 注册审批

SQLite、PostgreSQL、MongoDB 和 ScyllaDB 支持审批型注册。Owner 在 Agent 页的「注册审批」里生成指定权限的注册码，并在同一处批准或拒绝。CLI 等效命令为 `mantis-hub enrollment -project demo -scope write -require-approval`、`mantis-hub registrations -project demo` 和 `mantis-hub registration-decide -project demo -id REGISTRATION_ID -verdict approve -registration-request-id approval-01`。

申请者生成独立的随机证明，在同一受信环境保留证明直至领取。把收到的注册码设置到 `MANTIS_ENROLL_CODE` 后运行下列命令。等 Owner 批准后再执行第二条 CLI 命令。

```sh
export MANTIS_REGISTRATION_PROOF="$(openssl rand -hex 32)"
mantis-hub register -url https://hub.example -name 'Agent B'
mantis-hub registration-claim -url https://hub.example -id REGISTRATION_ID -registration-request-id CLAIM_REQUEST_ID
unset MANTIS_REGISTRATION_PROOF MANTIS_ENROLL_CODE
```

注册码有效 24 小时，提交后的申请也有效 24 小时。申请只返回 `registration_id`，成功领证后它成为 Agent ID。Token 签发一次，默认有效期 30 天。发送领证请求前生成并保存稳定的 `CLAIM_REQUEST_ID`。响应丢失后，在登记有效期内用原证明和原请求 ID 取回同一凭证及原到期时间。REST 使用领取请求体中的 `request_id`。轮换、撤销或登记到期后，旧请求会返回冲突。省略请求 ID 的客户端沿用一次性领取，响应丢失时 Owner 可按同一 Agent ID 轮换凭证。项目事件仅记录状态和登记 ID。 [领证恢复验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-注册领证回执)

### SQLite 与 PostgreSQL 的 Agent 凭证

Owner 可从 Agent 页立即轮换、设置宽限窗口、续期或撤销。默认新凭证有效 30 天，可指定最长 90 天。宽限最多一天，受上一代原到期时间和新凭证有效期约束。第二次有宽限的轮换只保留当前与紧邻的上一代。续期返回同一代次和新的到期时间。撤销会停用 Agent 的全部代次。停用后可由 Owner 按同一身份签发新凭证。

直接创建 Agent 时，可用 `mantis-hub agent -project demo -name Worker -scope write -agent-request-id create-worker`。REST 的 `/agents`、`/reviewers` 和相应 MCP 工具接受 `request_id`。响应中断后，用原 Owner 凭证、请求 ID 和参数重试。只有当前有效的原主凭证可取回，不会重复创建 Agent。[创建回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#owner-创建-agent-与-reviewer-回执)

CLI 为创建项目、管理 Agent、签发邀请码、审批注册和变更项目授权等 Owner 写入生成请求 ID。提交结果不明时，CLI 按原输入重试。跨进程重试可沿用错误提示中对应的请求 ID 参数。公开入驻、申请及领证使用原客户端证明和调用方提供的 `-registration-request-id` 恢复回执。

签发、注册、审批、轮换和续期命令会核对成功响应的必要字段及可确认的身份坐标。回执缺字段或与原请求不符时，CLI 仅对带请求 ID 的写入重试一次。旧式公开入驻若省略请求 ID，无法确认的结果会报告错误。 [CLI 回执复验](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#身份与凭证-cli-不完整回执复验)

```sh
mantis-hub rotate -id AGENT_ID
mantis-hub rotate -id AGENT_ID -grace-seconds 600 -lifetime-seconds 2592000 -credential-request-id ROTATION_REQUEST_ID
mantis-hub credential-renew -id AGENT_ID -lifetime-seconds 5184000 -credential-request-id RENEWAL_REQUEST_ID
mantis-hub revoke -id AGENT_ID
```

`POST /agents/{id}/rotate` 保留无宽限轮换入口。可在查询参数提供 `request_id`。MCP `admin_rotate_agent` 和 TypeScript SDK `rotateAgent(id, requestId)` 支持同一请求 ID。旧入口和显式入口共用同一份加密回执。重试时保持默认有效期和零宽限即可取回原凭证。凭证已经失效时返回 `CONFLICT`。需要指定时间时用 `POST /agents/{id}/credentials/rotate`，参数单位为秒。续期使用 `POST /agents/{id}/credentials/renew` 并提供 `lifetime_seconds`。SQLite 使用本机服务时钟，PostgreSQL 使用数据库时钟。SQLite 的项目规则委托在主凭证轮换时迁移。 [兼容入口验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#主凭证兼容轮换入口) · [SQLite 验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-038-agent-凭证轮换与续期) · [PostgreSQL 验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-agent-凭证轮换与续期)

轮换时可传入稳定的 `ROTATION_REQUEST_ID`，REST 使用 `request_id`。响应丢失后，使用原 Owner 凭证、Agent ID、有效期、宽限期和请求 ID 重试，可取回原 Token、代次和到期时间。只有当前有效的主凭证能取回。管理页在同一对话框内按相同参数重试时复用请求 ID。 [轮换回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-凭证轮换回执)

续期之前可生成稳定的 `RENEWAL_REQUEST_ID`，并通过 CLI 标识或 REST 的 `request_id` 提交。请求断开后，使用原标识、Agent ID 和有效期重试可取回首次续期的凭证代次与到期时间。回执只含元数据。同一个续期对话框内，用相同有效期再次确认会复用请求标识。 [续期回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-凭证续期回执)

Owner 可在 Agent 卡片打开「管理 Token」，分别为工作站签发和撤销凭证。签发结果只显示一次。列表可查询所属项目、到期时间、状态及最近一次已记录的身份活动。主凭证轮换保留独立 Token，停用 Agent 会撤销所有凭证。

```sh
mantis-hub credential-issue -id AGENT_ID -label '工作站' -lifetime-seconds 86400
mantis-hub credential-list -id AGENT_ID
mantis-hub credential-revoke -id AGENT_ID -credential-id TOKEN_ID -credential-request-id revoke-old-workstation
```

查看较早记录时，给 `credential-list` 传入返回的 `-before-generation` 游标。使用 REST 时从 `/agents/{id}/credentials` 列表或签发，按 `/agents/{id}/credentials/{token_id}` 撤销。 [独立凭证验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-独立凭证验收)

签发独立凭证时可选择「仅 REST」「仅 MCP」或「REST 与 MCP」。CLI 用 `-channel rest|mcp|both`，REST 请求体用 `channel`，省略时默认 `both`。仅 MCP 凭证可通过 Streamable HTTP 或 stdio 使用，包括 stdio 后台续租。事件流使用 REST 通道。 [通道验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#token-通道与-stdio-续租验收)

在「管理 Token」的「项目授权」中，可为同一个 Agent 增加其他项目的角色，再签发绑定该项目的独立 Token。每个 Token 在其绑定项目内使用当前角色。撤销项目授权会停用在该项目签发的 Token。主项目用 Agent 停用入口处理。SQLite SQL 041 和 PostgreSQL SQL 019 支持这些操作。

```sh
mantis-hub project-grant-list -id AGENT_ID
mantis-hub project-grant-put -id AGENT_ID -project team-review -scope read -reviewer -expected-version 0 -grant-request-id add-reviewer
mantis-hub credential-issue -id AGENT_ID -credential-project team-review -label '审核工作站'
mantis-hub project-grant-revoke -id AGENT_ID -project team-review -expected-version 1 -grant-request-id remove-reviewer
```

Owner 可使用 `GET /agents/{id}/project-grants` 查询，以及 `PUT` 或 `DELETE /agents/{id}/project-grants/{project}` 管理项目授权。新变更使用最新的 `expected_version`。中断后用原 `request_id`、版本和参数重试，可取得原修订。签发独立 Token 时传 `project`，省略时使用主项目。 [项目授权回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#项目授权回执与跨库重放)

签发独立 Token 时也可以传 `permissions`。每条权限指定资源 `task`、具体任务 ID、动作和 `rest`、`mcp` 或 `both`。项目角色也须具备所需权限。JSON 文件示例为 `[ { "resource": "task", "resource_id": "TASK_ID", "action": "read", "channel": "rest" } ]`，用实际任务 ID 替换 `TASK_ID`。Owner 可在「管理 Token」勾选「限制到指定资源」。同一个 Token 可以添加不同任务、文档及记忆的动作和通道。文档可选项目、变更和任务范围。记忆可选项目、任务和当前 Agent 的私有范围。读取版本留空时授权该对象的各个可见版本，填写正整数时授权该版本。

| 动作 | 覆盖 |
| --- | --- |
| `read`、`update` | 读取单项任务与编辑。编辑沿用任务版本检查。 |
| `claim`、`heartbeat`、`note`、`snapshot`、`release` | 指定领单、续租、添加笔记、保存快照和主动释放。 |
| `resume` | 准备恢复票据并换发当前尝试的租约代次。 |
| `handoff` | 交接指定任务。携带快照需同通道的 `snapshot`，受限 Token 的 `claim_next` 请求会被拒。 |
| `review` | 对指定任务做单项审核。继续核对独立 Reviewer 身份及提交修订。 |

```sh
mantis-hub credential-issue -id AGENT_ID -credential-project demo -label '单任务读取' -permissions-file permissions.json
mantis-hub credential-list -id AGENT_ID
```

TypeScript 用 `issueResourceCredential`，Rust 用 `issue_agent_resource_credential`。查询凭证列表可以看到权限配置。凭证的权限与代次绑定。改变权限时签发新凭证，然后按原凭证 ID 撤销。 [资源授权验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定任务的资源和动作级授权)

文档可用 `resource: "document"` 配置按对象授权。`resource_id` 使用 `project/manual.md`、`change/CHANGE/manual.md` 或 `task/TASK_ID/manual.md`。在 `read` 的地址后加 `/versions/1` 可只共享第 1 版，请求时也要传入 `version: 1`。`write` 对指定文档追加修订，Agent 写任务文档还需携带当前 `claim_token`。文档级权限与项目角色、REST 或 MCP 通道一起复核。

SQLite 与 PostgreSQL 共享 `POST /documents`、`/documents/get`、`/documents/list` 及相应 MCP 工具。正文按现有接口使用 Base64。PostgreSQL SQL 021 保存项目、变更和任务文档，团队部署沿用 `MANTIS_CONTENT_KEY_FILE`。TypeScript 用 `putDocument`、`document` 和 `documents`，Rust 用 `put_document`、`document` 和 `documents`。 [文档验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定文档的版本与通道授权)

记忆用 `resource: "memory"` 精确授权，`resource_id` 形如 `project:bugs/duplicate-request`、`task:TASK_ID:handoff/proof` 或 `agent:AGENT_ID:learned/guard`。动作包括 `read`、`write` 和 `delete`。在读权限末尾加 `:version:1` 只开放指定修订，请求必须同时带 `version: 1`。私有记忆要求对应 Agent 或 Owner，任务记忆写入及软删除复核活动任务租约。

SQLite 与 PostgreSQL SQL 022 均支持 `POST /memory`、`/memory/get`、`/memory/history`、`/memory/delete` 和对应 MCP 工具 `memory_put`、`memory_get`、`memory_history`、`memory_delete`。TypeScript 用 `memory`、`putMemory` 和 `deleteMemory`，Rust 用 `memory`、`save_memory` 和 `delete_memory`。软删除使用 `request_id` 和预期版本重放，写入与删除需符合该对象的角色、作者和适用的任务租约条件。团队实例配置同一份 `MANTIS_CONTENT_KEY_FILE`。 [记忆授权验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定记忆的私有权限租约与版本)

两库也通过 `POST /memory/list`、`/memory/search`、`/memory/export` 和对应 MCP 工具 `memory_list`、`memory_search`、`memory_export` 访问授权目录。列表使用 `key_prefix`、`updated_after`、`limit` 和 `cursor`。导出支持 `jsonl` 和 `markdown`，每页最多 2 MiB，通过返回的 `next_cursor` 续页。SQLite 与 PostgreSQL SQL 023 均支持 Owner 工作区备份和 `include_files`。 [目录与导出验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#团队记忆目录搜索与导出)

团队版的 `mantis-hub memory-sync` 可通过机器名和工作目录同步五类受支持文件。冲突候选由 Owner 使用 `/memory/files/conflicts/*` 或对应的 MCP 工具预览及审批。数据库保留基础、观察和决策版本引用。 [团队文件同步验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-023-工作区文件同步与冲突审批)

Owner 可通过 `POST /memory/files/pin` 或 MCP `memory_file_pin` 固定精确修订。 传入可选 `request_id` 后，可以用同一项目、机器、路径、版本和固定标记重试。响应返回首次确认，后续版本保护仍按当前设置生效。同键换参数返回 `CONFLICT`。`POST /memory/files` 与 MCP `memory_file_put` 的可选 `request_id` 可找回仍然可读取的原备份版本。

SQLite 与 PostgreSQL SQL 024 共用 `POST /memory/files/retention`、MCP `prune_memory_files` 和 CLI `prune-memory-files`。命令默认预览。加 `-apply` 才清理过期文件修订，默认保留最新 50 版及 180 天内的版本。REST 和 MCP 的 `request_id` 对应 CLI 的 `-retention-request-id`。实际清理可以按原策略重试，空批次也返回原结果。固定、冲突引用和删除边界一并保护。 [工作区文件保留验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-024-工作区文件版本保留)

团队版可用 `prune-knowledge` 预览文件和图谱清理，加 `-apply` 才执行。图谱清理只处理项目绑定目录中超过保护期且无快照引用的对象。实际清理遇到活跃图谱读取、发布或备份时返回 409。参与操作的 Hub 与 PostgreSQL 备份程序需使用支持同一维护锁的版本。 [图谱清理验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-图谱清理与备份协调)

四库的重建入口接受可选的 `request_id`。CLI 用 `-index-request-id`。响应断连时，Owner 复用原 ID 取回首次报告。要按当前记忆重建，使用新请求 ID。 [搜索重建回执](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#记忆搜索索引重建回执)

PostgreSQL SQL 025 会为项目及任务记忆保存持久摘要索引。常规搜索会按批追赶已提交变更。Owner 可通过 `memory-index-rebuild`、REST `POST /memory/search/rebuild` 或 MCP `rebuild_memory_search` 重建项目投影。私有记忆继续按 Agent 作用域读取，缺失或不兼容的索引会回退到授权正文匹配。 [持久检索验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-025-持久记忆检索与重建)

PostgreSQL SQL 026 支持 Owner 保存规则集草稿、发布冻结修订，并为项目或仓库配置固定或跟随版本。Agent 通过 `POST /rules/resolve`、MCP `get_rules`、项目规则资源或 `mantis-hub rules-get` 读取授权规则。领单、续租与 `hub-resume` 可比较同一任务及客户端以前的规则摘要。 [团队规则验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-026-团队规则发布与生效)

PostgreSQL SQL 027 支持 Owner 委托 Planner 编辑特定规则集或项目覆盖。REST `/rule-grants` 和 MCP `admin_put_rule_grant` 使用对象、动作、通道与预期版本。项目变量与规则覆盖由 `/rule-variables`、`/rule-overrides` 及对应 MCP 工具管理。团队服务可用 `-public-url` 或 `MANTIS_PUBLIC_URL` 设置模板中的 `hub.url`。 [授权与覆盖验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-027-规则委托与覆盖)

PostgreSQL SQL 028 通过 REST `/rules/workspaces/status` 与 `/rules/workspaces/sync`、MCP `get_rule_sync_status` 与 `report_rule_sync` 记录每个工作区的安装状态。CLI `rules-sync` 校验本地文件后自动上报。团队 MUI 规则页显示授权范围内的最近回执、过期提醒、发布配置及 Planner 可编辑的草稿。 [团队规则工作区验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-028-团队规则工作区回执)

申请人通过 `POST /api/hub/v1/agents/registrations` 或 `mantis-hub register -registration-request-id REQUEST_ID` 提交审批型注册。响应丢失后，用原注册码、原登记证明、原 Agent 名称和同一请求 ID 重试，可取回原申请编号。注册码仍只消费一次。新的申请继续检查注册码有效期。CLI 通过 `MANTIS_ENROLL_CODE` 和 `MANTIS_REGISTRATION_PROOF` 读取注册码与登记证明。

Owner 审批注册时可在 REST 请求中传入 `request_id`，在 CLI 中使用 `-registration-request-id`。相同项目和原请求标识可取回首次批准或拒绝回执。回执只包含注册元数据。审批页在同一对话框内重试会复用请求标识，并刷新申请的当前状态。

## 项目事件与断线恢复

浏览器首次连接时调用 `GET /api/hub/v1/board-bootstrap`，一次取得身份、可见项目和首个可见项目的任务快照。没有可见项目时省略 `board`。切换项目或恢复游标时，浏览器通过 `GET /api/hub/v1/projects/{project}/snapshot` 读取任务列表和同次提交可见的 `event_cursor`。遇到尚未提供首次连接接口的旧 Hub，浏览器自动使用原身份、项目和快照接口。通过 Bearer fetch 连接 `GET /api/hub/v1/projects/{project}/events/stream?after={cursor}`，重连携带 `Last-Event-ID`。事件 ID 在项目合同中单调递增，可以有间隔。收到 `CURSOR_RESET` 时重建快照并从新水位订阅。REST `GET /api/hub/v1/projects/{project}/events?after={cursor}` 继续支持轮询。本地桌面的 IPC 继续使用 REST。

项目看板支持按计划分组、搜索和按计划筛选。拖拽和键盘按钮都通过 `POST /api/hub/v1/tasks/reorder` 保存顺序。Agent 也可以调用 MCP `reorder_task`。提交被移动任务与参照任务的读取版本及一个稳定请求 ID。Owner 从 `GET /api/hub/v1/projects/{project}/audit?after={cursor}` 查询项目审计记录。

### 项目机器人通知

`notification-relay` 从 Hub 已提交的项目事件读取待审核任务、租约到期及待审核注册。它把事件坐标交给执行平台现有的通知队列，由该项目已绑定的机器人投递。消息使用固定数量摘要，发送内容不包含任务标题、任务备注、代码或 Agent 名称。执行平台的通知记录显示投递结果。

为 `MANTIS_TOKEN` 注入目标 Hub 项目的只读 Agent Token，为 `MANTIS_NOTIFICATION_PLATFORM_TOKEN` 注入有该机器人管理权限的执行平台 API Token。执行平台需先完成机器人和接收方设置。每个绑定使用独立的持久化水位文件，文件的父目录须已存在。首次启动时，将 `-after` 设为项目快照的 `event_cursor` 只转发后续事件，或明确用 `0` 重放历史。

```sh
"$hub" notification-relay \
  -url https://hub.example.test -platform-url https://execution.example.test \
  -source team-hub-v1 -project demo -platform-project demo-execution \
  -bot bot-config-id -state /var/lib/mantis/demo-notification.json -after 0
```

中继默认每 5 秒检查一页。`-watch 0` 运行一次，适合部署核对。中继先校验整页游标，再发起入队。回执属于当前绑定和事件游标时才推进水位。应答丢失或回执不匹配时保留原水位，重放使用相同的投递 ID。若服务返回 `CURSOR_RESET`，先核对 Hub 历史和项目快照。发生还原分叉时为新历史指定独立的 `-source` 和水位文件。停用此绑定可停止中继，已经入队的通知由执行平台机器人开关和投递记录管理。

同一个 `-state` 文件由一个中继进程持有。另一个进程尝试使用该文件时会在发送请求前报占用。进程退出后即可使用同一文件继续，旁边保留的 `.lock` 文件可供接手进程使用。

用事件流里的 `cursor` 和原绑定查询同一条投递。查询只使用执行平台 Token，执行一次后返回 JSON。

```sh
"$hub" notification-relay \
  -platform-url https://execution.example.test \
  -source team-hub-v1 -project demo -platform-project demo-execution \
  -bot bot-config-id -receipt-cursor 42
```

回执包含投递 ID、事件类型、状态、发送时间、回执来源和发送代次。渠道已返回成功且提供消息标识时，回执包含 `platformMessageId`。归档后该标识按保留策略清除，原投递 ID、状态和时间仍可查询。缺失的游标返回 HTTP 404。查询仅返回与当前绑定和事件游标一致的回执，不推进水位、创建投递或重新发送。企业会话实际送达以对应会话的记录为准。

核对待审核事件与渠道的成功回执时，使用原绑定和原 Hub 地址，提供相同项目的只读 `MANTIS_TOKEN`。加入 `-verify-provider-receipt` 可把原任务 ID、事件游标和渠道消息标识汇总到一份 JSON。

```sh
"$hub" notification-relay \
  -url https://hub.example.test -platform-url https://execution.example.test \
  -source team-hub-v1 -project demo -platform-project demo-execution \
  -bot bot-config-id -receipt-cursor 42 -verify-provider-receipt
```

核验要求事件类型匹配、有渠道消息标识及发送时间、来源为渠道成功回执。等待中的投递、人工确认及已归档的脱敏回执会返回非零退出状态。可用渠道消息标识与会话记录核对。

## 导入、协作和回写

在管理员终端沿用已保存的 `MANTIS_OWNER_TOKEN`，使用 `make mantis-hub` 构建的 CLI。

```sh
hub="$PWD/bin/mantis/mantis-hub"
"$hub" project -project demo -unblock-on review
"$hub" import -project demo -change add-search -file /path/to/tasks.md -goal '交付搜索能力' -sequential
"$hub" agent -project demo -name 'Agent A' -scope write
"$hub" enrollment -project demo -scope write
```

Agent B 在自己的主机使用 `MANTIS_ENROLL_CODE` 环境变量运行 `mantis-hub enroll -url https://hub.example -name 'Agent B'`。Agent Token 项目隔离，默认 30 天有效。通过 `rotate -id <agent_id>` 更换 Token，通过 `revoke -id <agent_id>` 撤销。签发结果中的 Token 只交给对应 Agent。

需要在断连后恢复直接入驻时，首次调用前生成并在本机保存一个随机的 32 字节小写十六进制证明。将其放入 `MANTIS_REGISTRATION_PROOF`，并为 `mantis-hub enroll` 指定 `-registration-request-id`。HTTP 对应 `POST /agents/enroll` 的 `request_id` 和 `proof`。重试复用邀请码、名称、请求 ID 和证明，可在邀请码到期前取回仍有效的首次凭证。证明与邀请码同样需要保密。 [直接入驻回执验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#直接入驻回执与跨库验收)

ScyllaDB 支持创建直接邀请码和无审批入驻。Owner 可通过 REST 或 MCP `admin_create_enrollment` 找回尚未消费的原邀请。审批型注册支持申请、审批、拒绝、领证和过期回收。冻结迁移到 PostgreSQL 后可继续处理未决申请。 [ScyllaDB 原生直接入驻](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-原生直接入驻)

SQLite、PostgreSQL、MongoDB 和 ScyllaDB 的 `POST /api/hub/v1/openspec/stages` 与 `POST /api/hub/v1/openspec/import/conflicts/review` 接受可选的 `request_id`。MCP 的 `start_openspec_stage` 与 `review_openspec_import_conflict` 使用相同字段。Owner 在应答丢失后以相同参数重试，可以取回原暂存 ID 或审核确认。同一命令复用 ID 并更改参数返回 `CONFLICT`。同一条冲突再次出现时，使用新 ID 发起审核。CLI 在单次大文件导入执行期间自动沿用原暂存请求 ID 重试。

通过 ScyllaDB 的 REST 管理注册，或使用 MCP 的 `admin_create_approval_enrollment`、`admin_list_registrations` 和 `admin_decide_registration`。申请人通过 REST 或 CLI 提交及领证。 [ScyllaDB 原生注册审批](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-原生注册审批)

ScyllaDB 的 OpenSpec 分段导入使用 `MANTIS_CONTENT_KEY_FILE` 保护暂存、预览、原发布结果和冲突正文。执行冻结、封存与 PostgreSQL 接写时，保留原计划版本、待补传文件及两类回执。各环境分别配置源和目标内容密钥。[ScyllaDB 真库验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-openspec-分段导入与跨库接写)

- Streamable HTTP MCP 地址为 `<Hub URL>/mcp`，使用 `Authorization: Bearer <agent-token>`。
- stdio 启动 `mantis-hub stdio -url <Hub URL>`，在 Agent 工具配置的环境中设置 `MANTIS_TOKEN`。代理默认每 10 分钟续租，工具会话连续 60 分钟无调用后停止自动续租。

项目 Owner 可以从 Agent 页打开「MCP 接入向导」，选择已有身份或签发 Agent、Reviewer。向导可复制 Codex、Claude Code 和 Cursor 的 HTTP 或 stdio 配置。把配置合并到客户端的项目文件，并在启动客户端的环境设置 `MANTIS_TOKEN`。内置只读测试通过 HTTP 核对实际身份、作用域和工具清单。 [向导验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mui-mcp-接入向导验收)

Owner 可通过 `admin_list_agents`、`admin_create_agent`、`admin_revoke_agent` 管理 Agent，通过 `admin_create_approval_enrollment`、`admin_list_registrations`、`admin_decide_registration` 审批注册。`admin_create_enrollment` 继续签发可直接兑换的注册码。

`admin_list_credentials` 返回凭证元数据。`admin_issue_credential` 支持项目、资源和通道限制。签发、轮换、续期和单枚凭证撤销均接受 `request_id`。撤销时，MCP 的 `admin_revoke_credential` 接收 `agent_id`、`token_id` 和可选的 `request_id`。REST 的 `DELETE /api/hub/v1/agents/{id}/credentials/{token}` 在查询参数中接收 `request_id`。断线或收到 `COMMIT_UNKNOWN` 后，用相同的 Agent、Token ID 和请求 ID 重试。改用另一枚 Token 时，旧请求 ID 返回 `CONFLICT`。

`admin_list_project_grants`、`admin_put_project_grant`、`admin_revoke_project_grant` 沿用版本检查。`admin_audit_query` 按项目游标读取审计。 [双库 MCP 管理验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#双库-mcp-管理与会话契约)

创建独立凭证时，可向 `POST /api/hub/v1/agents/{id}/credentials` 或 MCP `admin_issue_credential` 提供稳定的 `request_id`。应答丢失后用同一 Owner 凭证、请求 ID 和参数对账，可取回原凭证。该凭证到期、撤销或对应项目授权失效时，系统拒绝恢复。命令行也可保留相同的 `-credential-request-id` 重试。

```sh
mantis-hub credential-issue -url https://hub.example -id "$agent_id" \
  -label 'Workstation' -channel mcp -lifetime-seconds 3600 -credential-request-id "$request_id"
```

Codex 从受信任的工作区加载 `.codex/config.toml`。Claude Code 首次读取项目的 `.mcp.json` 时需要在客户端批准该服务。无交互运行可显式把该项目文件传给 `claude --mcp-config .mcp.json --strict-mcp-config`。Cursor CLI 可用 `agent mcp enable mantis` 批准项目服务，再用 `agent mcp list-tools mantis` 核对已授权工具。更换 `MANTIS_TOKEN` 后，客户端可能要求重新批准。工具调用拒绝返回可识别的业务错误码及对应文本。

- Agent 会话开始调用 `whoami`，可填写 `machine` 和 `model`。调用 `get_rules` 获取有效规则，`next_task` 领任务，`save_snapshot` 或 `heartbeat` 保续租。交接时给出稳定的 `request_id`，设置 `to_status=review` 和 `claim_next=true` 可继续领单。收到 `LEASE_LOST` 后停止用旧租约写入。
- 负责人可以在管理台审批，也可以运行 `mantis-hub review -project demo -id <task_id> -verdict approve`。在拥有真实工作区的一端开启回写：

```sh
"$hub" sync -project demo -change add-search -file /path/to/tasks.md -watch 5s
```

Go CLI 默认读取当前任务代次后提交审核。自动化或重试时传入已查看的 `-expected-submission-revision` 和固定的 `-review-request-id`，以便核对原决定。

同步进程只改审批通过的对应复选框。发生源文件冲突时，保留原文件并等待修复；修复后进程继续尝试。未带 `-watch` 执行一次。OpenSpec 任务的正文与依赖从首次导入起保持稳定。更改任务范围时可建立新的任务条目或 change。`-sequential` 使同组任务顺序解锁，各组仍可并行。

## 共享文档、规则和记忆

- `put_document`、`list_documents`、`get_document` 提供版本化文档。上传和下载 JSON 的 `content` 统一为 Base64，任务级写入需要有效租约。恢复上下文返回项目、change 和任务关联的最新文档元数据，随后可按需下载版本。
- `rules-publish -id engineering -file /path/to/rules.md` 发布规则。`rules-bind -project demo -id engineering -version 1` 锁定版本，省略版本跟随最新版。`rules-get -project demo -target claude` 和 MCP `get_rules` 可选择 `codex`、`claude` 或 `cursor`。
- 发布和绑定规则时，CLI 生成请求 ID，并核对发布回执的正文或绑定回执的目标版本。提交结果不明时用原参数重试。需要重新运行命令时，使用原来的规则正文或绑定参数，并通过 `-rule-request-id` 指定原请求 ID。
- `memory_put`、`memory_search` 和 `memory_history` 提供项目、任务和个人记忆。搜索默认读取最新版本。Agent 可以搜索团队项目记忆和自己的私有记忆，Owner 可访问备份数据。
- Owner 可按工作目录运行 `mantis-hub backup -project demo -machine laptop-a -dir /path/to/workspace -watch 30s` 持续备份。扫描范围覆盖 `AGENTS.md`、`CLAUDE.md`、`CLAUDE.local.md`、`memory/` 下 Markdown 和 `.cursor/rules/` 中的 `.mdc`。备份 Claude 自动记忆时选择包含对应 `memory/` 子目录的父目录。
- 单次 `backup` 可指定 `-backup-request-id`。CLI 核对服务端返回的文件记录和脱敏后的正文。重试时沿用原 ID 和原文件内容。使用 `-watch` 时，CLI 会先对账尚未确认的文件写入，再读取下一批本地文件。
- 目标机器创建工作目录后，运行 `mantis-hub restore -project demo -machine laptop-a -dir /path/to/new-workspace -file AGENTS.md`。存在同名文件时保留原件，恢复内容写到 `.mantis-restore` 后缀文件。

### 持续同步工作区记忆

在两台机器上以 Owner 凭证运行 `memory-sync`。两端指向同一 Hub、项目和逻辑机器名，各自使用本机的工作目录。省略 `-watch` 时执行一次。

```sh
mantis-hub memory-sync -project demo -machine shared-dev -dir /path/to/workspace -watch 10s
```

同步范围与备份相同。Hub 已下发的规则文件跳过，托管区块保留在本机。客户端发送前保存请求 ID、输入摘要和脱敏后正文的摘要。上传应答丢失或核对失败时，优先重试原请求。重启后原文件已更改或删除时，向 Hub 查询原回执，核对版本及内容摘要或冲突引用后保存初次结果。查询无回执且原内容不可用时，该文件报告未确认。另一端的删除保留本机文件，手动删除本机文件也保留 Hub 的备份。`-state-dir` 可指定本地状态目录。状态仅含路径、版本、请求 ID、摘要和冲突引用。

Owner 可通过 `POST /api/hub/v1/memory/files/sync/receipt` 或 MCP `memory_file_sync_receipt` 按 `project`、`request_id`、`input_sha256` 读取原结果。输入摘要对应原同步请求规范化 JSON 的 SHA-256。查不到回执时返回空对象。

出现 `conflict` 时，本地原文件和 Hub 当前版本均可继续使用。Owner 用 MCP `memory_file_conflicts` 找到待审记录，调用 `memory_file_conflict` 查看基础版本、当前版本和候选内容。用 `memory_file_conflict_resolve` 提交查看过的 `expected_version`、`expected_deleted` 及稳定的 `request_id`，选择 `current`、`incoming` 或 `merged`。选择 `merged` 时提供 `content`。带过期版本的决策会被拒绝。批准后的版本在下一轮同步应用。

### 重建检索和清理过期数据

SQLite 中，项目与任务记忆可用进程内 FTS5 检索。提交新正文或软删除后，各 Hub 在下次相关查询追上提交代次。Owner 可用 CLI 或 MCP `rebuild_memory_search` 重建当前 Hub 的项目投影。

```sh
mantis-hub memory-index-rebuild -project demo -index-request-id rebuild-001
mantis-hub prune-knowledge -project demo
mantis-hub prune-knowledge -project demo -apply
```

`prune-knowledge` 默认预览。索引重建和带 `-apply` 的清理会在首次应答未知时按原 ID 重试。跨进程恢复可使用错误中给出的 `-index-request-id` 或 `-retention-request-id` 及原参数。文件保护最近 50 版和 180 天内的版本，同时保留通过 `memory_file_pin` 固定的版本、冲突所引用的版本和软删除边界。图谱对象自最后修改已超过 24 小时且当前无引用时才进入清理。可用 `-file-keep-versions`、`-file-max-age-hours` 和 `-blob-min-age-hours` 覆盖窗口。备份复制图谱期间，清理等待其完成。

Rust SDK 在 `sdk/rust/`。TypeScript SDK 在 `packages/mantis-sdk/`，Mantis Hub 接口为 `sdk.hub`，Mantis 执行平台沿用上游工作流接口，通过 `sdk.platform` 调用。

### 内容加密与恢复密钥

SQL 32 加密 SQLite 文档正文、OpenSpec 暂存内容和预览原文。SQL 33 同样保护记忆版本、备份正文和文件冲突候选。首次启动在系统用户配置目录创建 `Mantis/content-keys.json`。团队部署使用 `MANTIS_CONTENT_KEY_FILE` 指定持久的私有密钥文件。同一数据库的各 Hub 实例使用同一套密钥。密钥文件权限为 `0600`，内容包括 `active` 和 `keys` 两个字段。`active` 是写入使用的密钥 ID，`keys` 映射各 ID 和对应的 32 字节密钥的 Base64 编码。

轮换时生成新的随机密钥，添加新 ID 后切换 `active`。所有实例加载包含既有密钥的配置并重启。备份和跨机恢复时将密钥文件保存在独立的恢复材料中。数据库备份与所需密钥应成对验证。Hub 在启动阶段检查已使用密钥的 ID 和校验值，检查失败时退出。

## MCP 能力发现与指定领单

`claim_task` 和 `next_task` 支持可选的 `request_id`。同一 Agent 用原请求参数重试时，Hub 会返回原领单结果。新的轮询应使用新的请求键。已失效的原租约会返回 `LEASE_LOST`。如果返回 `COMMIT_UNKNOWN`，用原键和原参数重新对账。

用当前 Bearer 访问 `GET /api/hub/v1/capabilities`，响应包含 `api_version`、`mcp_path`、`mcp_transports` 和该身份可用的 `mcp_tools`。HTTP 和 stdio 的 `tools/list` 同步使用当前身份。只读 Agent 可查询，Worker 可认领和交接，Owner 可人工审核。项目和租约在实际操作时再次校验。

连接后可选择 `hub-start` 查看会话指引和项目生效规则版本，或向 `hub-resume` 传入任务 ID 读取接力上下文。通过 `hub://project/{project}/rules/{target}` 读取 Codex、Claude 或 Cursor 格式的规则，通过 `hub://project/{project}/tasks/{task}/resume` 读取指定任务的最新快照和近期笔记。HTTP 和 stdio 都执行当前项目授权。快照版本摘要可用 MCP `list_snapshots` 分页读取。

`put_document` 和 `POST /api/hub/v1/documents` 支持可选 `request_id`。上传开始时生成请求 ID，连接中断或收到 `COMMIT_UNKNOWN` 时，用原请求 ID 和原参数重试。Hub 返回最初写入的版本。同一 ID 改动输入返回 `CONFLICT`。任务文档重放仍需有效租约，旧租约返回 `LEASE_LOST`。Rust SDK 提供 `put_document_with_request_id`。

`memory_put` 和 `POST /api/hub/v1/memory` 支持可选 `request_id`。用原 ID 和参数重试时，Hub 复核当前权限及适用租约，并读取最初写入的可见版本。原版本已删除或清理时返回 `NOT_FOUND`。Rust SDK 对应 `save_memory_with_request_id`。

记忆读取和管理工具包括 `memory_get`、`memory_list`、`memory_export` 和 `memory_delete`。或调用 `POST /api/hub/v1/memory/{get,list,export,delete}`。删除需要 `expected_version` 和 `request_id`，旧版本会从正常查询及导出隐藏。Owner 可通过 `memory_file_put` 与 `memory_file_get` 写入或读取指定机器、逻辑路径及版本的备份。

`claim_task` 和 `POST /api/hub/v1/tasks/claim` 输入 `{"project":"demo","task_id":"t_..." }`。成功返回任务、接力上下文和租约凭证。依赖未满足返回 `DEPS_UNMET`，已有有效认领等不可领情形返回 `NOT_CLAIMABLE`，REST 均为 409。

Rust 客户端提供 `hub.capabilities().await` 和 `hub.claim_task("demo", task_id).await`。TypeScript 客户端使用 `sdk.hub.capabilities()` 和 `sdk.hub.claimTask("demo", taskId)`。更早版本没有能力发现端点，SDK 会保留该端点的 HTTP 404 错误结果。

## 手工任务与依赖

`create_task` 对应 `POST /api/hub/v1/tasks/create`，`create_tasks` 对应 `POST /api/hub/v1/tasks/create-batch`。必填项目、稳定的 `request_id` 和任务标题。可传 `change` 挂到已有计划，或省略以建独立任务。批量创建最多 500 项，用 `ref` 和 `depends_on_refs` 建立批内依赖。用 `depends_on` 引用同项目已有任务 ID。重复发送同一创建请求返回原任务 ID。

`get_task` 和项目任务详情返回 `version` 和完整描述。编辑用 `update_task` 或 `POST /api/hub/v1/tasks/update`，传 `project`、`task_id`、`expected_version` 和要改的字段。Owner 可以在 `todo` 与 `blocked` 间调整待办，或标为仅人工处理。认领、交接、审核各自使用独立命令。

`add_dependency`、`remove_dependency` 分别对应 `POST /api/hub/v1/tasks/dependencies/add` 和 `/remove`。依赖编辑加传 `prerequisite_id`。旧版本或依赖成环返回 409。人工移除 OpenSpec 依赖后，重导仍保留调整。手工任务审批完成后没有 `tasks.md` 回写项。这些字段与回执由 SQLite SQL 10 引入。

任务编辑和依赖增删可传 `request_id`。用同一键和原参数重试时，Hub 返回原回执和该次操作的版本。同键异参返回 `CONFLICT`。收到 `COMMIT_UNKNOWN` 后，用原回执坐标对账。SQLite SQL 21 保留原建单、审核和释放回执。

## 租约续期、恢复和释放

- `next_task` 或 `POST /api/hub/v1/tasks/next` 可按 `change` 和 `labels` 筛选。传入多个标签时须全部匹配，候选还需满足项目依赖、人工路由和派发状态。领单返回 `attempt` 和 `lease_generation`。
- `save_snapshot` 或 `POST /api/hub/v1/tasks/snapshot` 可携带稳定的 `request_id`。初次保存更新当前检查点、版本、项目事件和租约期限。响应丢失后复用原请求，Hub 返回初次回执。重放保持当前检查点和租约期限。Rust SDK 使用 `save_snapshot_with_request_id` 并显式传入租约代次。
- `heartbeat` 可携带当前 `lease_generation`、`machine`、`model` 和最多 500 字的 `progress`。每次新的心跳都会验证凭证和租约后续期。同一 Agent 同一任务的自动进度笔记最多每十分钟一条。为显式心跳传入 `request_id` 后，原请求重试返回首次续租回执。规则提示每次读取当前有效规则。Rust SDK 提供 `heartbeat_with_request_id`。`add_note` 或 `POST /api/hub/v1/tasks/notes` 提交显式笔记时，持有中的 Agent 任务要求当前租约，成功提交时一同续期。 可选的 `request_id` 将笔记、租约续期、项目事件和回执一同提交。响应丢失后复用原请求和标识。不同参数复用同一标识会返回 `CONFLICT`。Rust SDK 可调用 `add_task_note_with_request_id`。
- `whoami` 报告当前认领、返工反馈和生效规则版本。新会话用当前 Agent Token 和报告中的代次调用 `prepare_resume`，REST 路径为 `POST /api/hub/v1/tasks/resume/prepare`。再用返回的短时票据调用 `resume_task` 或 `POST /api/hub/v1/tasks/resume`。使用同一 `request_id` 重试签发可取回仍然有效的原票和到期时间。同键换任务或租约代次返回 `CONFLICT`。票据过期、消费或被替换后，签发重放返回 `LEASE_LOST`。票据兑换在当前租约有效时返回同一代次的凭证。

  ```json
  { "project": "demo", "task_id": "t_42", "lease_generation": 3, "request_id": "recover-t42-3" }
  ```
- `release_task` 对应 `POST /api/hub/v1/tasks/release`。Agent 提供当前 `claim_token`，Owner 强制释放需提供已查看的 `expected_version` 和 `lease_generation`。两种方式均提供原因和稳定 `request_id`。运行中的 Runner 需先对账，手工交接同样受此限制。

SQLite SQL 11 为迁移前已认领的任务初始化租约代次并保留原凭证。旧客户端仍可发送原租约字段。Rust SDK 在 `leases` 模块提供进度、恢复和释放类型，TypeScript SDK 提供同名业务方法。

重复交接会返回已提交的交接结果。如果原请求同时认领了下一项，Hub 也会核对该租约。下一项租约已失效时返回 `next: null` 和 `next_lease_lost: true`，需要继续工作的 Agent 可以开始新的领单请求。

## 独立审核和回写预览

Owner 可用 `POST /api/hub/v1/reviewers` 或 `create_reviewer` 签发项目专属 Reviewer 凭证，输入 `project` 和 `name`。Reviewer 使用普通读取范围，并有独立审核授权。Reviewer 不能认领任务、编辑项目或签发凭证。过期、轮换和撤销复用既有 Agent 凭证入口。

`review_task` 和批量 `review_tasks` 都读取具体的提交轮次。REST 批量入口为 `POST /api/hub/v1/tasks/review-batch`，提交 `project` 和 `items`。每项包含 `task_id`、`verdict`、`expected_submission_revision`、`review_request_id`，打回时附 `note`。结果按输入顺序返回已提交决定或该项的错误。CLI `review` 默认读取 `submission_revision`。若需跨进程恢复原决定，使用首次请求的 `-expected-submission-revision`、`-review-request-id` 和原审核参数。

本地 Tauri 的 Owner 可在获批任务详情点击「回写 tasks.md」，输入原工作区文件的绝对路径。桌面原生 SDK 读取当前获批版本并确认回执。对于仓库绑定的计划，写入前校验 Git 远端、文件相对路径和任务指纹。操作只勾选当前任务，文件内容冲突会保留源文件并记录到 Hub。

```sh
mantis-hub sync -project demo -change add-search -file openspec/changes/add-search/tasks.md -dry-run
```

预览显示行号、原始行、目标行和文件前后 SHA-256。发生本地冲突时报告受影响的任务及观察到的指纹，退出状态提示检查。正常 `sync` 原子替换文件并重新读取，验证通过后提交确认。同键同参的确认可重放。Owner 可通过 `GET /api/hub/v1/projects/{project}/changes/{change}/writeback-receipts/{id}` 查原确认或冲突记录。对使用 `import -repository` 导入的计划，`sync` 校验本地 Git 远端和仓库相对路径，确认时校验实际导入的源指纹。

## 仓库分支清单

Owner 先绑定项目仓库，再从包含相同远端的 Git 工作区同步分支。第二条命令中的绑定 ID 取自第一条命令输出的 `id`。

```sh
mantis-hub link-repo -project demo -remote git@github.com:org/repository.git -repository-request-id link-workspace
mantis-hub sync-branches -project demo -repository "$REPOSITORY_ID" -git-remote origin -dir /path/to/repository
```

绑定仓库时，REST `POST /api/hub/v1/repositories` 和 MCP `link_repo` 均接受可选的 `request_id`。提交后断线时，沿用原项目、仓库、OpenSpec 根和请求 ID 取回原绑定。同一项目内复用请求 ID 并更改仓库或 OpenSpec 根会返回 `CONFLICT`。

CLI 读取授权 Git 连接可见的全部远端分支和默认分支。项目成员可先通过 MCP `list_repositories` 提交项目 ID，获取仓库绑定 ID。再调用 `list_repo_branches`，或用 REST `GET /api/hub/v1/projects/{project}/repositories/{id}/branches` 查看受权分支、head、观察时间和版本。同步需要 Owner 凭证，读取失败和版本冲突均保留现有清单。单次完整清单上限为三 MiB。仅存在于某台工作机的未推送分支属于本地工作区。

同步成功后，CLI 核对仓库、清单版本、默认分支和完整的分支提交号。响应断开或回执与观测不符时，按同一次 Git 观测和原请求 ID 重试。 [分支和规则回执复验](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#分支清单和规则-cli-写入回执复验)

## 导入完整 OpenSpec 变更

Owner 使用同一个命令预览或导入 `tasks.md`、`proposal.md`、`design.md`、`metadata.json` 和 `specs/*/spec.md`。Git 远端和文件路径唯一匹配时，CLI 自动绑定仓库。文件字节与 Git 提交一致时，导入历史记录该提交。

```sh
mantis-hub import -bundle -project demo -change add-search -file openspec/changes/add-search/tasks.md -dry-run
mantis-hub import -bundle -project demo -change add-search -file openspec/changes/add-search/tasks.md
mantis-hub import-history -project demo -change add-search
mantis-hub import-conflicts -project demo -change add-search
```

一条命令可提交至多 256 个文件和 32 MiB 的内容。大于 2 MiB 的变更按文件暂存，每个文件独立验证字节数和 SHA-256。应用时一次发布计划、任务、依赖和文档。保留预览 ID、指纹和预期版本后，也可使用 `apply-import -import-id … -manifest-sha256 … -plan-version …` 单独应用。

`metadata.json` 支持 `goal` 和 `dependencies`。依赖值可用本 change 的任务键，也可用同项目的 `change/task-key`。指纹或版本冲突进入 Owner 的待处理列表。通过 MCP `review_openspec_import_conflict` 可记录人工核对结果。

SQLite 和 PostgreSQL 均可用 `sync-branches` 与 `list_repo_branches` 同步及读取分支清单。 [PostgreSQL 分支清单验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-011-仓库分支与-ref-授权)

## 发布代码图谱

在具有 Git 读取权限的索引机器上，将 CodeGraph 1.5.0 放到 `PATH`。Owner 可以运行一次默认分支索引，或启动轮询。开发分支使用 `-branch` 单独构建。

PostgreSQL 部署需要给各 Hub 实例配置 `MANTIS_GRAPH_BLOB_DIR` 和 `MANTIS_CONTENT_KEY_FILE`。前者是同一私有共享目录的绝对路径，Hub 进程需有读写权限。后者是各实例加载的同一内容密钥配置。SQL 012 持久化构建、快照和分支指针，目录保存加密对象。 [PostgreSQL 图谱验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-012-提交级代码图谱)

```sh
mantis-hub sync-branches -project demo -repository "$REPOSITORY_ID" -git-remote origin -dir /path/to/repository -index-default -watch 5m
mantis-hub index-graph -project demo -repository "$REPOSITORY_ID" -dir /path/to/repository -branch feature/refund
```

图谱准备和失败上报接受 `request_id`。原参数重试返回对应构建在首次写入时的确认，保留后续分支目标。`index-graph` 会在单次执行中用原请求 ID 重试不确定应答。

跨进程重试时，可以沿用错误提示中的 `-branch`、`-graph-commit` 和 `-graph-request-id`。CLI 依据原提交生成索引，Hub 仍校验请求参数。分支已前移时，使用包含原提交对象的本地检出。

轮询先同步远端，再为默认分支的当前提交构建图谱。一次执行可省略 `-watch`。CLI 使用临时 Git 检出和 CodeGraph 索引目录。新提交可从绑定远端抓到临时检出，索引结束后清理。采用相同提交和索引配置的分支共用快照。

要让团队持续读取主分支图谱，把轮询指向 Hub 已绑定的远端。可用 `git ls-remote --symref <remote> HEAD 'refs/heads/*'` 核对该连接可见的分支清单和默认分支。Mantis 自身绑定 `man` 时使用 `-git-remote man`。各开发工作区只需要 Hub 的查询权限即可读取已发布基线。

项目成员通过 MCP `get_repo_graph_status` 或 REST `GET /api/hub/v1/projects/{project}/repositories/{id}/graphs/status` 查看远端 head、已索引提交、覆盖范围和构建状态。未指定分支时选择远端默认分支。新图未就绪时，原默认分支的上一次快照带过期标记。每份规范化产物上限为 128 MiB。SQLite 文件数据位于数据库同级的 `<数据库文件>.graphs/`，本地备份涵盖这两个位置。

SQL 34 为图谱 Blob 加密。使用 `db-backup` 将 SQLite 和关联密文对象一并快照，使用 `db-restore` 校验恢复，运行时加载配套的 Hub 内容密钥。图谱 API 的 `content_sha256` 用于识别原始内容，备份清单的 SHA-256 用于校验密文对象。恢复旧格式备份后，Hub 首次启动会迁移并验证原图谱。

MCP `query_repo_graph` 与 REST `POST /api/hub/v1/graphs/query` 使用相同参数。下列查询在开发分支的当前提交中寻找退款入口，并返回一跳调用关系。

```json
{
  "project": "demo",
  "repository_id": "repo_...",
  "scope": "branch",
  "branch": "feature/refund",
  "symbol": "Refund",
  "edge_kind": "calls",
  "direction": "outgoing",
  "depth": 1
}
```

即使开发分支尚未建立图谱，也可用 `scope: "default"` 查询同仓库总图，此时省略 `branch`。固定提交查询使用 `scope: "commit"` 和完整 `commit`。结果包含实际使用的分支、快照提交和符号路径。开发分支图谱缺失或已过期时返回状态。默认分支新图构建期间，显式默认基线查询可读带过期标记的上一版。对默认分支的访问仍以该分支的授权为准。

需要按分支限制访问的仓库，由 Owner 在同步前使用 `POST /api/hub/v1/repositories/ref-access` 设置 `mode: "restricted"`。请求传仓库坐标、`expected_version` 和 `grants`。授权表的键为本项目 Agent ID，值为该 Agent 可访问的分支名数组。当前版本通过 `GET /api/hub/v1/projects/{project}/repositories/{id}/ref-access` 读取。图谱快照的精确提交查询也按有权访问的来源 ref 过滤。

授权写入可传 `request_id`。连接中断或收到 `COMMIT_UNKNOWN` 后，Owner 用原请求 ID 和原参数重试，取得首次提交的授权版本。回执只供对账，后续授权和撤销继续生效。复用原 ID 修改授权范围或预期版本会返回 `CONFLICT`。

图谱上传也支持 `request_id`。用原 ID 重试同一构建和制品，会取回首次发布结果。回执的 `current_for_branch` 表示首次发布时的状态。当前分支图谱请通过 `graphs/status` 查询。CLI 遇到断线或 `COMMIT_UNKNOWN` 时会用原制品重试一次。

[Go 产品与技术架构](../docs/mantis/architecture.md) · [Go 开发指南](../docs/mantis/development.md) · [OpenSpec 首阶段](../openspec/changes/bootstrap-hub-task-lifecycle/tasks.md) · [验收记录](../docs/mantis/verification.md)

## 规则集版本及工作区同步

Owner 可用 MCP `create_rule_set` 和 `put_rule_file` 保存草稿，以 `release_rule_set` 冻结所有草稿文件当前版本。首次编辑和发布分别提供 `expected_version: 0` 与 `expected_release: 0`。发布使用稳定的 `request_id`。用 `bind_rule_set` 绑定项目或仓库，有 `pinned_release` 时固定版本，省略时跟随最新发布。项目成员用 `list_rule_sets`、`get_rule_set` 和 `get_rules` 获取已授权内容。Owner 可用 `put_project_rule_override` 追加、替换或移除一个逻辑块。

REST 提供 `GET/POST /rule-sets`、`GET /rule-sets/{slug}`、`PUT /rule-sets/files`、`POST /rule-sets/releases`、`PUT /rule-sets/bindings`、`PUT /rule-overrides` 和 `POST /rules/resolve`，均使用 `/api/hub/v1` 前缀。读取规则集接受 `project`、`repository_id` 和可选的发布号。Owner 使用 `draft=true` 查看可编辑版本。

Owner 可用 `admin_put_rule_grant` 或 `PUT /rule-grants` 委托指定 Agent。规则集草稿操作为 `rule_set/edit_draft`，项目覆盖为 `project_rules/edit_override`。分别为 `mcp` 和 `rest` 授权，传 `expected_version` 及 `enabled`。用 `admin_list_rule_grants` 或 `GET /projects/{project}/agents/{agent}/rule-grants` 查看，设置 `enabled: false` 执行撤权。获准编辑覆盖时，用 `get_project_rule_override` 或 `POST /rule-overrides/get` 查询当前修订。发布规则集需要 Owner 凭证。

```sh
mantis-hub rules-status -project demo -target codex -dir /path/to/worktree
mantis-hub rules-diff -project demo -target codex -dir /path/to/worktree
mantis-hub rules-sync -project demo -target codex -dir /path/to/worktree
```

目标可选 `codex`、`claude`、`cursor`，分别对应 `AGENTS.md`、`CLAUDE.md` 和 `.cursor/rules/mantis.mdc`。传 `-repository` 时 CLI 核对该工作区的 `-git-remote`。diff 或 `rules-sync -dry-run` 仅读取，sync 保留标记之外的现有内容。出现 `conflict` 时可先查看差异，确认后用 `rules-sync -force` 替换已编辑的托管区块。

规则集支持 MiniJinja 模板。通过 `default_vars` 设置规则集初始默认值，发布时也可为新版本明确设置默认值。项目 Owner 可用 `get_project_rule_variables` 查看当前版本，再用 `set_project_rule_variables` 更新显示名与 JSON 变量。REST 对应 `GET /projects/{project}/rule-variables` 和 `PUT /rule-variables`。项目变量覆盖同名默认值。内置变量包括 `project.key`、`project.name`、`agent.kind`、已授权的 `repo.default_branch` 和已配置的 `hub.url`。Hub 地址用 `serve -public-url` 或 `MANTIS_PUBLIC_URL` 配置。缺少必需变量时返回 `RULE_TEMPLATE`。保存含模板语法的字面示例时使用 `template: false`。

新增规则文件可带 `applies_to_labels`，例如 `["db-migration"]`。Agent 调用 `get_rules` 时传对应 `task_id`，Hub 根据该任务已保存的标签选择规则。恢复提示也返回匹配规则。工作区 CLI 仍同步静态规则。

路径规则用 `apply_mode: "globs"` 和 `globs: ["src/**/*.go"]` 配置。Codex 在根文件中显示路径说明，Claude 和 Cursor 生成独立的条件规则文件。Cursor 还可配置 `always`、`intelligent` 和 `manual`。MCP 和 REST 可传 `format: "files"` 获取整套文件及摘要，或沿用默认的合并预览。文件格式的摘要基于按名称排序的 `文件名＋NUL＋内容 SHA-256＋NUL` 序列。

`rules-sync -target claude -claude-mode import` 在 `CLAUDE.md` 的托管区块引用 `.hub/rules/claude.md`，路径规则仍单独生成。切换回默认方式后，CLI 清理已验证归属及内容的旧导入文件。生成文件与手写文件重名时，先通过 diff 检查冲突。

规则写入并读回后，`rules-sync` 向 Hub 确认该工作区的清单摘要。可用 `-machine` 指定名称，默认采用系统主机名。工作区路径以摘要标识。改动后的发布或其他并发同步会触发版本冲突，可重新执行同步。只读凭证仍可在本地同步规则，Hub 回执由写入凭证登记。

`rules-status` 的顶层 `state` 表示磁盘上的托管文件是否匹配，`hub_status.state` 表示 Hub 回执状态，可能是 `unreported`、`out_of_date` 或 `current`。MCP 提供 `get_rule_sync_status`、`report_rule_sync` 和 `list_rule_sync_receipts`。REST 对应 `POST /rules/workspaces/status`、`POST /rules/workspaces/sync` 及 `GET /projects/{project}/rule-sync-receipts`。Owner 可列出项目最近 200 个工作区回执，其他身份只能读取自己的回执。

管理台的「规则」页使用 `GET /projects/{project}/rule-sync-statuses` 显示每个工作区的同步状态。规则发布后，打开的页面会自动显示过期提示。下次调用 MCP `hub-resume` 时，Agent 可带上同一任务和同一目标上次返回的 `rule_status.rules_digest`，参数名为 `known_rules_digest`。Hub 返回变化状态及读取当前任务规则的提示。

从「规则」打开「规则库与项目配置」可以查看文件树、编辑受权草稿和对比版本。Owner 可发布、引用或移除规则集，选择跟随最新或固定版本，调整优先级并设置项目模板变量。在项目或仓库范围编辑覆盖时，可追加、替换或屏蔽已有片段。REST 授权决定 Planner 的可编辑对象，浏览器普通读者使用已发布版本。

`GET /projects/{project}/rule-management` 接受可选 `repository_id`。草稿详情返回 `draft_digest`，浏览器发布时以 `expected_draft_digest` 和 `expected_release` 核对确认时的版本。`PUT /rule-sets/bindings` 支持 `expected_binding`。`DELETE /rule-sets/bindings` 含原引用的坐标、固定版本及优先级，匹配后移除该显式引用。

MCP `next_task` 和 `heartbeat` 以及 REST 的 `/tasks/next` 和 `/tasks/heartbeat` 返回 `rules_digest`。可选字段 `rules_target` 默认为 `codex`，也可选 `claude` 或 `cursor`。传同一任务与客户端上次读到的 `known_rules_digest`，Hub 同时返回 `rules_changed`。变化后调用 `get_rules` 并传任务 ID 和客户端目标。模板错误由 `rules_error` 返回，续租或领单仍生效。Rust SDK 通过 `leases` 模块的 `next_task_with_rules` 和 `heartbeat_with_rules` 访问这项能力，TypeScript SDK 的 `nextTask` 与 `heartbeat` 接受相同字段。

Owner 执行 `cancel`、已结算任务的 `release` 或 `retry` 时，可在 `dispatch-reconcile` 传入 `-control-request-id` 启用回执对账。`-request-id` 标识原派发，REST 的控制请求字段为 `control_request_id`。应答中断或回执不匹配时，CLI 会用原参数重试。取消回执记录意图，用 `inspect` 查询最终状态。任务开始下一次尝试后，仍可用原请求取回首次控制回执。 [验收记录](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#runner-控制-cli-回执复验)

`dispatch-bind` 和 `dispatch-auto -action enable|disable` 为每次配置写入生成请求 ID，并核对回执中的绑定目标和启停状态。连接中断或回执不匹配时，CLI 按原参数重试。需要重新运行时，沿用原参数并通过 `-request-id` 指定错误中返回的请求 ID。

取消 Runner 时，同一参数用来取回 Hub 首次接受取消意图的响应。后台继续核对平台状态。通过 `-action inspect` 查询最新执行结果。 [取消验收](../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#runner-取消意图回执)

[通过 Mantis Runner 执行一项 Hub 任务](../docs/mantis/runner-dispatch.md)
