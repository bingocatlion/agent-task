## 1. Inventory and compatibility

- [x] 1.1 Capture the MySQL repository contract with legacy schema fixtures.
- [x] 1.2 Inventory first-party APIs across MUI, chat and all supported legacy entry points.
- [x] 1.3 Record OpenAPI operation IDs and streaming, upload, download and session contracts.

## 2. Relational execution storage

- [ ] 2.1 Extract domain storage interfaces and keep the MySQL adapter compatible.
  - 定时助理从选定的执行存储读取需求、仓库和运行引用。同一条记录用于核对项目并生成提示上下文。双 SQLite 隔离测试及既有授权回归共 5 项通过，覆盖同 ID 冲突、选定库缺失和项目转移。 [引用存储回归](https://github.com/bingocatlion/agent-task/actions/runs/51211523277)
  - 定时任务权限的 5 项双库与兼容回归已通过。绑定执行人失去当前项目写权限、或权限库读失败时，任务会在打开会话前停止。旧任务从选定库查当前负责人。 [执行权限回归](https://github.com/bingocatlion/agent-task/actions/runs/51215592409)
- [x] 2.2 Add execution-specific migration manifests, audit history, locks and Makefile operations.
- [x] 2.3 Add SQLite and PostgreSQL adapters, production startup options and backup/restore verification.
- [x] 2.4 Verify the bundled desktop install using separate execution and Hub SQLite files.

## 3. Shared Rust clients

- [x] 3.1 Generate typed Rust operations and expand the current PlatformClient.
- [x] 3.2 Implement native and WASM session, event, cancellation and binary transport contracts.
- [x] 3.3 Move workbench project, workflow, run, approval and administration calls onto generated bindings.
- [x] 3.4 Move chat and supported legacy pages to the same API bindings.
- [x] 3.5 Verify parity and reject unregistered direct first-party frontend calls in CI.
  - 修复平台浏览器任务的 WASM 工具安装与 Runner 默认配置的 SDK 调用清单。助手设置新增 6 个界面回归，全套 Web 测试在 Node 22.23.5 通过 491 项。行覆盖率为 85.74%，门槛保持 85%。两笔代码均已推送 man/main。最新提交的 GitHub Web 与 Hub 注册验收已通过。恢复后的浏览器作业覆盖 407/479 条路由，精确值 84.97%，独立的 85% 路由门槛仍需补齐。最新平台工作流见 [GitHub Actions](https://github.com/bingocatlion/agent-task/actions/runs/51058117491)。本机命令与证据见 [CI 回执](platform-ci-repair-receipt.json)。
  - 本机真实 Chrome 与隔离 SQLite 已验证管理员授权及撤销 Git HTTP 主机。实测平台 POST 返回 201，DELETE 返回 204。刷新后能读回授权，撤销后凭据选项已移除。完整 GitHub 路由统计待重跑。

## 4. MongoDB and ScyllaDB

- [ ] 4.1 Implement MongoDB command transactions and projections.
  - MySQL 到 MongoDB 的 MR 与 Insight 离线历史归档均通过认证双库验收。同提交原生 CLI 验证原始记录范围、暂存重放、独立核验和篡改拒绝。报表接线、原需求清单和冻结源重放已形成研发候选。原生需求谱系仍开放。 [离线历史验证](https://github.com/bingocatlion/agent-task/actions/runs/51200935598)
  - 原需求清单和冻结源重放通过 4 项认证双库用例。独立夹具覆盖旧版、空档案和有数据档案。MR v2 谱系、v3 仓库授权的空档案及有数据场景均已通过认证双库复验。 [冻结源验收](https://github.com/bingocatlion/agent-task/actions/runs/51202931315) [MR 谱系与仓库授权](https://github.com/bingocatlion/agent-task/actions/runs/51204629723)
  - 历史报表和原始交付逆向回迁首轮在 CLI 构建中止。归档补丁调用的凭据错误函数名与 Platform 基线不一致。已改用现有的 503 响应函数，两组真库验收已重新提交。 [历史报表双库复验](https://github.com/bingocatlion/agent-task/actions/runs/51208357742) [原始交付三库复验](https://github.com/bingocatlion/agent-task/actions/runs/51208356846)
  - 历史报表原生 CLI 已通过构建和参数校验。CLI 拒绝混用历史 MR 指标与冻结 Insight 身份导出。同时核对三项回迁 Worker 配置均会在连接数据库前拒绝报表启动。候选 69a5ff08 的 20 个认证迁移作业已通过。新增的 16 项历史迁移与回迁和原有 4 项一同通过，包括 5 项历史 HTTP 场景与原始交付逆向回迁。 [原生构建与启动检查](https://github.com/bingocatlion/agent-task/actions/runs/51213289970/job/158185014412) [集成 Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/51214566801)
- [ ] 4.2 Implement ScyllaDB conditional writes and partitioned projections.
  - ScyllaDB 业务域报告需要带预留的跨分区归属变更和可恢复审计。方案已明确目录版本、分页授权、原生 MR 与 Insight 证据以及 RF3 验收。 [报表交付方案](scylladb-business-domain-parity.md)
- [ ] 4.3 Verify live failure recovery, consistency and server-side capacity per backend.
  - 四轮共 400 项按原 Run ID 在同一 Linux Runner 上结算。ScyllaDB 快照候选新建派发 p95 为 174.250、152.713 ms，未达到 150 ms。候选两轮的 p99 与同键重放均达标。停一节点核对全部原运行和缺失探针。停两节点时同一 API 进程返回四个结构化 503。恢复后同一进程读回原运行，Runner 核对 401 项结算。测试令牌已撤销，Server3 的 AIO 上限已恢复。 [三机验收回执](scylladb-rf3-snapshot-abba-and-recovery-receipt.json)
  - 单轮三机诊断以 100 项、并发 20 采样，原生 Runner 结算 100/100。新建派发服务端 p95 为 264.353 ms、p99 为 280.469 ms。最慢 11 项中有 10 项发生准入版本变更重试，重试中位数 77.439 ms。最慢 11 项的 FIFO 排队中位数 65.145 ms，共享批次 13.904 ms，CAS 4.845 ms。89 项无重试子集的 p95 为 216.869 ms。客户端额外耗时 p95 为 4.676 ms。诊断结束后令牌已撤销、专用服务已停止、AIO 上限已恢复。 [诊断回执](scylladb-rf3-dispatch-timing-diagnostic-receipt.json)
  - 同次 Platform Go 覆盖率为 81.1842%（124,893/153,839），达到 84.8% 尚差 5,563 条。Go 测试与安全扫描通过，第三方声明仍待复验。PostgreSQL v2 双向迁移独立通过。 [整仓覆盖回执](platform-go-database-coverage-81-1842-receipt.json)
  - PostgreSQL v2 通过同次 CI 准入后，Go 整仓覆盖率为 82.0234%（126,184/153,839），新增 1,291 条，距 84.8% 还差 4,272 条。Go 依赖声明在该次 Platform CI 验证通过。原有扫描报告的 45 条告警均已按源码确认为验收摘要、幂等标识或测试变量。限定路径和原行后的正式 Gitleaks 复验通过，同一字段被替换和其它位置出现测试密钥的情况仍会报警。 [同次覆盖率回执](platform-go-database-coverage-82-0234-receipt.json) [限定规则复验](https://github.com/bingocatlion/agent-task/actions/runs/51158647319)
  - 固定 Runner 的 FIFO 连续批次复用已确认队头，6 项真库回归通过。三台物理节点以 RF3 认证 TLS 执行 A/B/B/A，四轮每轮 100 项、并发 20。候选两轮新派发服务端 p95 为 119.588、129.114 ms，p99 为 122.491、135.115 ms，同键重放均通过。候选分别省掉 89、91 次队头读取。四轮 400 项全部按原 Run ID 由同一 Runner 结算，测试凭证已撤销，测试服务已停止，Server3 的 AIO 上限已恢复。当前集成发布版本仍需复验。 [三机容量回执](scylladb-rf3-confirmed-fifo-abba-receipt.json) [真库回归](https://github.com/bingocatlion/agent-task/actions/runs/51160967055)
  - MongoDB 到 MySQL 的守卫 Worker 真库专项已通过，确认切换后心跳、候选写入、独立读回和两侧写入围栏。ScyllaDB 原生返工与 Worker 替换均通过真库复验，核对原检查点、队列票据、FIFO 名额释放和旧版已入队记录处理。新一轮 Platform CI 已同时纳入两项 ScyllaDB 专项、MongoDB 守卫 Worker 及四项 MySQL 并发派发用例，整仓结果待汇总。 [MongoDB 守卫 Worker](https://github.com/bingocatlion/agent-task/actions/runs/51162124788) [ScyllaDB 真库复验](https://github.com/bingocatlion/agent-task/actions/runs/51165101348) [同次 Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/51167048114) [验收回执](scylladb-fifo-and-native-recovery-preflight-receipt.json)
  - 同次 CI 的两项 ScyllaDB 恢复专项与四项 MySQL 并发派发用例已通过。PostgreSQL v2 在反向计划检查退出，未进入候选写入，资源已清理。将补充安全诊断字段复验具体断言。四类真实执行覆盖与既有汇总离线去重后新增 375 条，得到 82.2672% 的估算值。当时最近一次正式汇总为 82.0234%。 [MySQL 真库作业](https://github.com/bingocatlion/agent-task/actions/runs/51167048114/job/158026943741) [PostgreSQL 失败作业](https://github.com/bingocatlion/agent-task/actions/runs/51167048114/job/158026943915)
  - PostgreSQL v2 诊断版的四项真实检查均通过，覆盖反向计划、MySQL 候选写入、读回与资源清理。前一次失败在此次未复现。队头复用已并入发布候选 7c6ed3e4，整仓 Platform 和 Linux 团队包正在对同一提交验收。 [PostgreSQL 真库复验](https://github.com/bingocatlion/agent-task/actions/runs/51172191888) [集成 Platform CI](https://github.com/bingocatlion/agent-task/actions/runs/51174052859) [Linux 团队包](https://github.com/bingocatlion/agent-task/actions/runs/51173695263)
  - 同一提交的 Linux 团队包校验与 PostgreSQL Hub 容量已通过。两个 Docker 网络命名空间内的 Hub 经认证 TLS 直连 PostgreSQL，1,280 次写入全部成功，服务端写入 p95 为 72.94 ms。该夹具部署在同一台主机。物理 ScyllaDB 复验正在准备同一制品。 [团队包和容量](https://github.com/bingocatlion/agent-task/actions/runs/51173695263)
  - 全浏览器独立验收覆盖 409/479 条路由，认证 API 和 Playwright 路径已通过，平台进程输出 set 模式 Go 覆盖资料。独立 MySQL 真库验收按预期完成 14 项测试事件，补充验证租约接管、旧租约围栏、产物断点上传和日志与遥测分页。 [浏览器验收](https://github.com/bingocatlion/agent-task/actions/runs/51172558270) [MySQL 真库](https://github.com/bingocatlion/agent-task/actions/runs/51175091153)
  - 集成候选 7c6ed3e4 的同次 Platform CI 汇总为 82.5635%（127,175/154,033）。相比上次正式汇总，覆盖语句增加 991 条，语句总数增加 194 条，距 84.8% 还差 3,445 条。MongoDB 通知中继作业被取消，完整发布门禁仍开放。 [同次 Go 覆盖率作业](https://github.com/bingocatlion/agent-task/actions/runs/51174052859/job/158067148428) [MongoDB 通知中继作业](https://github.com/bingocatlion/agent-task/actions/runs/51174052859/job/158051097299) [覆盖率回执](platform-go-integrated-coverage-82-5635-receipt.json)
  - MongoDB 通知中继在截止前已跑完故障切换用例，原作业在 10 分钟限制处被取消。为该作业预留 20 分钟后的独立复验已全程通过。另有八项通知回执、保留期和推送结算的 MySQL 真库回归通过。集成制品已在三台物理 ScyllaDB 上组环，正在启动执行服务，容量与恢复结果待回执。 [MongoDB 完整复验](https://github.com/bingocatlion/agent-task/actions/runs/51180732809) [MySQL 通知回执](https://github.com/bingocatlion/agent-task/actions/runs/51182210897)
  - 集成制品在同一三节点完成两轮 100 项、并发 20 的容量实测。新派发服务端 p95 为 142.933、146.061 ms，p99 为 149.472、148.659 ms。两轮重放均达标，200 项按原 Run ID 结算。停一节点仍可读回全部原运行。失去多数派时四个请求均返回预期 503。恢复后同一 Writer 读回 200 项原运行，同一 Runner 结算 201 项，包含一项恢复探针。原节点身份、凭证撤销、三机清理和 AIO 恢复均已核对。 [集成版三机回执](scylladb-rf3-integrated-linux-package-recovery-receipt.json) 新一轮整仓 CI 已纳入独立通过的 MongoDB HTTP、ScyllaDB 私有 HTTPS Git 检出、MySQL 通知回执和原生 CLI 回归。 [两类真库复验](https://github.com/bingocatlion/agent-task/actions/runs/51183624672) [CLI 回归](https://github.com/bingocatlion/agent-task/actions/runs/51186809825) [下一轮整仓门禁](https://github.com/bingocatlion/agent-task/actions/runs/51187139120)
  - 下一轮整仓 CI 的 ScyllaDB 存储分片通过 76 项，只有检查点返工用例失败，夹具已清理。现有回执缺少失败子场景和断言行。已启动独立用例与原分片的诊断复验，保留认证、租约与原档案一致性断言。 [分片失败](https://github.com/bingocatlion/agent-task/actions/runs/51187139120/job/158096495072) [检查点诊断](https://github.com/bingocatlion/agent-task/actions/runs/51194221959)
  - 同次整仓 CI 的 MongoDB 真库分片在 221 项存储用例通过后出现多项清理失败，夹具清理返回 137，后续 HTTP 用例未通过。独立认证 HTTP 已通过的结果单独保留。当前记录不足以确认夹具退出原因。 [同次 MongoDB 作业](https://github.com/bingocatlion/agent-task/actions/runs/51187139120/job/158096495334)
  - ScyllaDB 检查点返工专项通过，原存储分片 77 项通过，两个夹具均正常清理。MongoDB 隔离 HTTP 有 12 项通过事件，14 个指定文件均有覆盖。隔离存储套件记录 172 项通过事件。另有 11 项失败均触及测试数据库删除超时。测试结束时 mongod 仍在运行，两组 OOM 计数均为 0。夹具在 15 秒退出等待到期后主动强制终止。三分片使用全新副本集，185 项通过。另有 3 项主节点切换用例由多成员作业负责。汇总核对 188 项全量清单，各夹具清理通过。整仓 Platform CI 已对 1960f004 启动，Go 门槛保持 84.8%。 [ScyllaDB 原分片](https://github.com/bingocatlion/agent-task/actions/runs/51194221959/job/158120743327) [MongoDB 诊断](https://github.com/bingocatlion/agent-task/actions/runs/51196300389) [MongoDB 三分片复验](https://github.com/bingocatlion/agent-task/actions/runs/51200630475) [下一轮整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/51201750057) [隔离复验回执](native-storage-isolated-recovery-51196300389-receipt.json)
  - 执行引擎和助手通过 4 项 Linux 回归。已验证自修正耗尽后进入审批、跳过预览时保留交付物。也验证了会话保持原模型提供方、共享 Runner 使用当前成员凭据。 [定向回归](https://github.com/bingocatlion/agent-task/actions/runs/51198920431/job/158136681331)
  - 本轮整仓 CI 的真实 Runner 回写和三库通知回执已通过。最后一组 MySQL 竞态用例启动 27 秒后，作业在 10 分钟总时限处取消。后续候选把这条组合流程的预算调整为 20 分钟，全部验收用例保留。 [通知作业](https://github.com/bingocatlion/agent-task/actions/runs/51201750057/job/158146289039)
  - 候选 1960f004 的同次 Platform CI 汇总为 83.0926%（127,990/154,033）。新增 815 条覆盖语句，距 84.8% 门槛还差 2,630 条。新候选 dad60a96 已启动同次复验，纳入 PostgreSQL 回切授权与撤销覆盖率及通知时限修正。 [覆盖率汇总](https://github.com/bingocatlion/agent-task/actions/runs/51201750057/job/158162184706) [下一轮整仓 CI](https://github.com/bingocatlion/agent-task/actions/runs/51207132581) [逐文件统计回执](platform-go-integrated-coverage-83-0926-receipt.json)
  - 候选 dad60a96 的同次 Platform CI 汇总为 83.1822%（128,128/154,033）。比前一轮新增 138 条，距 84.8% 还差 2,492 条。PostgreSQL 回切授权和撤销、MongoDB 与 ScyllaDB 通知中继、关系库组合通知均通过。 [Go 覆盖率](https://github.com/bingocatlion/agent-task/actions/runs/51207132581/job/158176830153) [Platform 作业](https://github.com/bingocatlion/agent-task/actions/runs/51207132581) [逐文件统计回执](platform-go-integrated-coverage-83-1822-receipt.json)
  - MongoDB 原生故障与恢复验证器已纳入下一候选。29 项 Node 回归已通过。它核对同一观察 API、原派发键和 Runner 结算。准入快照优化也进入下一候选。原三机测量支持该优化，本次制品仍待重新测量。
  - MongoDB 准入快照已在独立候选通过三项存储分片、认证 HTTP 和用例并集校验。当前制品的三物理节点容量和故障恢复仍待复验。 [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51218904648)
  - 候选 69a5ff08 的 Linux amd64 团队制品构建和校验通过。PostgreSQL TLS 容量的 1,280 次写入和 320 次交接重放全部通过，两个 Hub 的服务端 p95 为 100.843、92.558 ms。整体验收仍开放，逐实例门槛均为严格低于 100 ms。诊断显示领单的项目锁与连接池等待增加，前后两次的 CPU 型号也不同。 [团队制品和容量作业](https://github.com/bingocatlion/agent-task/actions/runs/51217589055) [容量回执](postgres-team-package-per-hub-capacity-51217589055-receipt.json)
  - 候选 69a5ff08 的同次 Platform CI 汇总为 83.1406%（129,025/155,189），增加 897 条覆盖语句及 1,156 条总语句。距 84.8% 门槛还差 2,576 条。 [Go 覆盖率](https://github.com/bingocatlion/agent-task/actions/runs/51214566801/job/158206531372) [覆盖率回执](platform-go-integrated-coverage-83-1406-receipt.json)
  - MongoDB 通知中继的外层进程在编译与测试共用的 260 秒预算内退出。候选 13d0b723 将竞态测试的编译放到启动真实副本集之前，故障切换后仍执行原测试并保留 4 分钟测试时限。补丁已进入同一候选的 Platform 和制品复验。 [原通知作业](https://github.com/bingocatlion/agent-task/actions/runs/51214566801/job/158189284309) [同次 Platform 复验](https://github.com/bingocatlion/agent-task/actions/runs/51221116856) [Linux 团队制品复验](https://github.com/bingocatlion/agent-task/actions/runs/51221116873)
  - 候选 13d0b723 的 Linux 团队制品已通过校验。两个 Hub 在同一宿主机的独立网络命名空间使用 PostgreSQL TLS，服务端 p95 为 67.51、72.73 ms，均低于 100 ms。1,280 次写入和 320 次精确重放通过。同一候选的 MongoDB、ScyllaDB 和关系库通知中继也已通过。三物理节点制品容量与恢复仍待回执。 [容量回执](postgres-team-package-per-hub-capacity-51221116873-receipt.json) [团队制品作业](https://github.com/bingocatlion/agent-task/actions/runs/51221116873/job/158211142042) [MongoDB 通知中继](https://github.com/bingocatlion/agent-task/actions/runs/51221116856/job/158211142050)
  - 候选 13d0b723 的 Linux Execution 与 Runner 已在三台物理 MongoDB 8.0.32 节点实测。100 项并发 20 的原运行和同键重放全部核对，新派发服务端 p95 为 103.983 ms，同键重放 15.871 ms。严格低于 100 ms 的容量门禁仍未通过。新派发的准入等待 p95 为 71.774 ms，MongoDB 事务 p95 为 21.664 ms。停主后同一观察 API 读回原运行，失去多数派时四类请求均收到结构化 503，恢复后同一 Runner 共结算 102 项。令牌撤销与三机夹具清理已经验证。 [三机验收回执](mongodb-rf3-13d0b723-package-capacity-and-recovery-receipt.json)
  - 进化策略的 2 项托管回归均通过。成员降权后系统保留失败回放并停止继续修正。平台管理员无法强制发布正在执行的灰度。 [灰度回归](https://github.com/bingocatlion/agent-task/actions/runs/51208459257) [降权回归](https://github.com/bingocatlion/agent-task/actions/runs/51211587029)
- [ ] 4.4 Validate export, import, audit and rollback with real MySQL source data.
  - PostgreSQL 回切授权与撤销的同提交原生 CLI 验收均通过，各 5 个测试事件，夹具均正常清理。授权核对真实 Worker 心跳和候选写入。撤销核对两套 MySQL 保持停写时，PostgreSQL 恢复写入。两套覆盖资料已核对到执行存储的确切源码路径，整仓汇总配置通过原回执复核。正式纳入同次 Platform CI 待新候选复验。 [业务断言](https://github.com/bingocatlion/agent-task/actions/runs/51198708884) [原生二进制复验](https://github.com/bingocatlion/agent-task/actions/runs/51200845674)

See the [delivery plan](delivery-plan.md) for the dependency, deliverable, acceptance evidence and Hub MVP stage for each task.
