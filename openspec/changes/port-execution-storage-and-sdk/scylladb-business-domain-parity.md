# ScyllaDB 业务域报告交付方案

适用 OpenSpec 4.2 和「Read business domain aggregates from the selected execution store」。核对源码为 69a5ff08。

## 当前实现边界

固定执行 API 在所选后端提供业务域目录、项目归属变更及历史读取后才登记业务域设置。报告还要求同一后端提供带权限范围的读取接口。当前 ScyllaDB 接线缺少这些能力，项目普通设置明确拒绝改动业务域。MongoDB 历史 MR 和 Insight 归档接口仅提供各自标注的范围。完整业务域报告还要求原生数据源和迁移证据齐全。[ScyllaDB 接线](../../../cmd/agentflow/execution_scylla_api.go) · [固定执行路由](../../../internal/httpapi/fixed_execution_server.go) · [项目写入](../../../internal/runstore/scylladb/project_writes.go) · [MongoDB 报告](../../../internal/runstore/mongodb/business_report.go)

MongoDB 在同一事务内重新核对项目负责人、预期归属和目标域当前启用状态，再提交项目归属和历史。ScyllaDB 的项目负责人和成员以项目分区为准。按用户索引只提供候选，读取时仍要核对当前负责人和成员。直接从业务域分区查启用状态再更新项目分区，会在并发停用、负责人转移或请求超时时留下竞态。[MongoDB 归属事务](../../../internal/runstore/mongodb/project_business_domain.go) · [ScyllaDB 项目权限](../../../internal/runstore/scylladb/projects.go)

项目级原生 Insight 历史已在候选 `8c8ed95f` 通过单节点真库验证。显式升级 `make mantis-execution-db-upgrade-scylladb-insight-project-history` 对应普通目录 v033 和 Issue 导入目录 v034。沿用前置目录的停写升级方式，从来源权威记录回填并双向核对目录，验证已撤销来源、缺失候选、未完成的历史和升级续跑。读路径按项目校验来源及观测，返回前复核权限、目录及来源版本。完整业务域报告仍需同范围的 MR 与交付证据，来源管理需在写入提交时绑定有效的项目授权。 [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51275278561/job/158389519071)

## 1. 目录与变更协议

- 业务域 ID 是当前名称、启用状态、管理员和查看者的权威键。目录写入支持以空版本只创建，以及以当前版本更新。角色须有效、去重并互斥。域名唯一性须核对现有 SQL 和 MongoDB 的兼容数据及规则。若采用单独的名称键，先预留名称再发布目录。只有已提交或已中止的确切目录版本才允许回收预留，延迟提交不能重新占用已回收的名称。
- 项目当前归属和未归档的审计事件写入同一个项目行，并以当前项目版本和操作标识做条件提交。归属操作预留稳定的项目级顺序号。归档步骤用项目 ID 和顺序号幂等写入只追加历史表，核对原始记录后才移除项目行中的待归档记录。读取最近 100 条历史时合并已提交的待归档记录。同一次变更重放仅生成一条审计记录，普通项目设置仍不能改变归属。
- 在目标域启用时为具体项目操作授予持久预留，绑定项目、预期归属、目标域和操作标识。停用与域分区内的预留仲裁串行。项目提交前从当前权威行重新确认用户授权、预期归属和操作标识。预留只在确认项目操作已提交或已失效后回收。失效须在项目权威行中形成拒绝迟到写入的终态。普通项目归档、负责人变化和归属调整与项目行版本联动。
- 项目归属提交前向目标域索引写入候选。候选写入失败时停止归属发布。撤回和转移可以留下待回收的旧项，读取始终以当前项目权威行为准。现有仓库转移的目录回执、项目标记和迟到操作拒绝是可复用的实现模式。[仓库转移](../../../internal/runstore/scylladb/repository_transfer.go) · [项目转移标记](../../../internal/runstore/scylladb/repository_transfer_projects.go)
- 发布编号在核对各现行目录分支后分配。该基线普通目录末版为 025，026 已用于可选 Issue 派发导入或恢复分支。为各支持分支定义兼容升级路径，保留已发布文件和摘要。升级测试覆盖受控停机、精确表布局和摘要、可恢复准备状态、旧版本读兼容、运行账号最小权限。[目录序列](../../../internal/runstore/scylladb/catalog_plan.go) · [发布审核](../../../internal/runstore/scylladb/catalog.go) · [026 导入分支](../../../internal/runstore/scylladb/mysql_project_issue_dispatch_catalog.go)

## 2. 选择范围和当前授权

1. 用选定账号目录重读签名会话身份和平台角色。指定业务域须有当前域管理员、查看者或平台管理权限。未分类项目只对其当前负责人或平台管理员汇总。已分类项目的汇总权限来自当前业务域。查看汇总不改变运行和项目详情权限。[MongoDB 权限读取](../../../internal/runstore/mongodb/business_report.go) · [HTTP 权限入口](../../../internal/httpapi/business_domains.go)
2. 按域、用户和未分类所有者建立可分页的候选索引。全平台管理员也从分页目录获得候选。用明确的分区和游标读取，每个候选重新核对当前域、项目归属和归档状态。依赖项查询失败时返回不可用，确认范围为空才返回零值汇总。
3. 在加载明细前记下域角色、项目归属和归档状态的单调版本，在产生响应前重查所选账号当前权限及相关版本。发现变化须重试或拒绝。全部范围遇到并发项目加入、离开或域授权更新，还须检测相应目录或索引生成变化。仅复查先前已读的项目不能证明新范围完整。

## 3. 接入权威报表证据

| 指标 | 所选 ScyllaDB 证据与尚需完成的读取 |
| --- | --- |
| 需求和尝试 | 项目 Issue 和运行索引负责查找。保留需求类别、来源、结束时点和操作，以及原派发的 Task、Run、代次和结算。点读当前授权需求和原 Run，时间窗纳入影响窗内交付的早期尝试。 |
| 运行与时序 | 从原生 Run、审批、节点和有序事件读取时间、责任人、状态和令牌。未结算和已经漂移的投影须被识别。保留计时缺项和估算标识。 |
| 原生交付及历史 | 实现可核验的原项目、仓库和 MR 归属观测，连回冻结运行、审批证据、目标分支和实际合并时刻。原迁入记录核对同一范围的独立证明。仅有运行索引或需求中的 MR URL 无法证明全部交付证据。 |
| Insight | 按选定项目和原来源读取执行观测及用量，保留已撤销来源的合法历史。来源管理和上报按第 5 节的受检版本登记。聚合缺失原生历史证据时，不能将外部执行量计为零。 |
| 输出 | 将同范围、已验证的数据交给现有共享聚合。保留项目名、域名、TAPD 归组、时区分桶、合并时间及缺失样本。证据不完整时返回可区分的不可用原因。 |

参考 [ScyllaDB 运行读取](../../../internal/runstore/scylladb/run_headers.go) · [MongoDB 证据汇集](../../../internal/runstore/mongodb/business_delivery.go) · [共享聚合](../../../internal/analyticsreport/business_input.go)。

## 4. 验收顺序

| 验收 | 用真实证据判定 |
| --- | --- |
| 目录升级 | 现有普通和可选目录分别按兼容路径升级。覆盖中断后重跑，以及篡改、错列、错误权限或未知版本被拒绝就绪。 |
| 两 API 并发变更 | 用相同版本并发改域角色、停用与归属、业主转移与首次归属。证明每次成功变更只留下原归属、目标归属和一条同操作审计。覆盖条件写响应丢失、进程退出后恢复、落账失败和迟到发布。 |
| 各类范围 | 认证 TLS RF3 下用管理员、域管理员、域查看者、未分类负责人、普通成员、其他项目账号分别查询单域、全部、未分类和空范围。覆盖授权撤销、归属转移、归档、候选索引过期及失去多数派。 |
| 数据与输出 | 同一脱敏场景跑 SQL 和 ScyllaDB 的实际 HTTP，核对项目和域名、合并时间和缺失时间、早期尝试、重做、时区、归组、计时、令牌、趋势及详情权限。覆盖迁入数据、孤立观测、证据缺失和旧版本互操作。 |
| 发布接线 | 上述真实证据齐全后，登记普通 ScyllaDB API 的业务域目录、项目归属历史及报告读取，复验浏览器和原生 SDK。最终合并提交复跑托管验收。 |

首项可独立交付的是受检目录与带版本的归属变更协议，同时覆盖外部分区预留和项目审计恢复。当前基线没有这两个持久状态，也缺少完整报告输入。本次提交设计和验收顺序，产品路由与发布目录保持当前状态。

## 5. Insight 来源管理的提交授权

ScyllaDB 普通目录 v033 和 Issue 导入目录 v034 提供项目来源目录及原生历史证明。显式追加普通目录 v034 或 Issue 导入目录 v035 后，固定执行 API 可登记现有来源管理和上报路由。来源分区内的上报事务核对凭据、撤销、有效期及重放。来源管理用账号与项目权威中的持久预留约束角色检查后的写入，并由来源分区的终态回执决定操作是否提交。业务域报告仍依赖独立的聚合证据。[HTTP 角色检查](../../../internal/httpapi/insights.go) · [来源写入](../../../internal/runstore/scylladb/insight_sources.go) · [上报事务](../../../internal/runstore/scylladb/insight_execution_write.go)

1. 在 HTTP 入口从服务端认可的会话或 API Token 取得账号标识。从当前账号权威读取账号状态、登录标识和平台角色，从项目权威读取归属、成员和归档状态。授权来自当前项目负责人、维护者或有效平台管理员。当前账号和项目成员还须符合来源用户映射约束。既有 allowlist 若参与授权，使用服务端配置和持久身份，不接收调用方提供的角色。来源凭据只用于接收上报。
2. 为管理命令记录不可变操作 ID、项目和来源 ID、动作、预期来源版本、完整输入指纹和请求人。签发的凭据原文只在成功响应中返回。来源 ID、哈希和项目来源候选在公布前完成预留。新目录变更须在两条目录分支分别以审计过的追加迁移安装。
3. 用账号和项目权威行中的持久预留，把授权检查与所有会撤销该授权的写入串行。账号预留比较当前账号修订、身份状态和所用平台角色。项目预留比较当前项目修订、拥有者及成员版本。平台管理员资格需要账号预留，项目角色也需要在提交时确认账号仍有效。保留现有请求认证语义。若要求普通 API Token 撤销同时取消在途命令，令牌权威也须参与同一预留协议。所有修改相关权威的入口都须遵守预留，包括 API、归档、仓库或项目转移流程及维护命令。
4. 来源分区内用同一操作 ID 和预期版本完成公布或撤销，并原子留下终态回执。必须确认源操作提交，或先在该源分区封闭为不可提交的终态，才能释放外部分区预留。失败、超时、重试与进程退出都通过终态回执恢复。禁止只因租约过期或暂时读不到源端提交就释放权限预留，否则旧请求仍能迟到公布。来源撤销应与凭据上报序列化，持久保留撤销前已接收的历史。
5. 认证 TLS RF3 验收覆盖两个 API 实例，分别在项目成员变化、账号停用或管理员撤权、来源公布、撤销和提交响应丢失处暂停或恢复请求。核对只读账号与外部项目账号被拒绝，普通账号令牌无法上报，来源密钥无法管理项目，冲突和精确重放按协议返回。旧目录继续启动，完整新目录缺少预期适配器时启动失败。使用原 Rust SDK 的来源管理请求与现有上报请求验证同一生命周期。业务域报告仍按第 4 节的独立证据验收。

显式数据库升级入口为 `make mantis-execution-db-upgrade-scylladb-insight-management`。本节描述接线和预期验收，认证 TLS RF3 的实际测试结果须记录在验证回执中。

## 6. 原生 MR 直接合并回执

普通目录 v035 与 Issue 导入目录 v036 可显式安装原生 MR 观测账本。账本按规范化的提供方仓库键和 MR 编号仲裁，首次接受时固定原项目、Issue、手动派发的已结算 Run 和仓库作用域。账本要求同一 Run 的成功审批、当前 `mr` 节点尝试和 Runner 实际归档的 `mr-body` 摘要。首段能力限定单个可写的冻结 checkout，接受可信查询得到的同仓库工作分支和默认目标分支状态。合并时间必须来自提供方，且处在原 Run 创建与查询之间。[来源证明](../../../internal/runstore/scylladb/native_mr_binding.go) · [回执仲裁](../../../internal/runstore/scylladb/native_mr_observations.go)

写入比较原回执版本并核对当前仓库、项目、账号、Issue 和 Run 修订。旧查询结果不能覆盖新状态，同一提供方键不能转给另一原始派发。读取在整个范围校验结束前核对回执摘要和这些权威修订。缺失、过期或篡改的证据使该读取不可用。受影响的项目或账号修订改变后，需要用当前权限重新查询可信提供方。仓库重新绑定不能继承旧派发的回执。

普通目录 v036 与 Issue 导入目录 v037 加入原生观测发现。迁移从原生 Issue 派发回执及当前 Run 权威回填候选，两次核对后封存。正常派发在公开 Run 前登记可恢复候选。普通 ScyllaDB Worker 分页读取候选，对已结算的受支持派发使用原账号的精确主机凭据执行 GitHub、GitHub Enterprise 或 GitLab 查询。凭据或主机批准在请求期间改变时丢弃响应。受迁移授权约束的 Worker 不启动原生 MR 观察。候选和回执跨进程保留，轮询进程重启后从候选重新发现，已验证的终态仍参与去重。显式升级入口为 `make mantis-execution-db-upgrade-scylladb-native-mr-discovery`。

完整清册还需要核对多仓 checkout 的输出归属、integration 分支实际进入主线的证明、其他提供方以及历史迁入 MR。工作队列仅用于发现和恢复查询，不能作为项目范围完整性证明。上述证据齐备前，项目原生 MR 项仍不能把缺失的观测计为零，完整业务域报表不登记。

原生 Issue 交付输入从授权项目的 Issue 清册和原派发的已结算 Run 开始。对可能导出 MR 的 Run，按原 Run 点读发现条目取得原请求键，再独立核对派发、冻结 checkout、归档制品和提供方回执。输出保留 Run 与实际合并时间，供共享交付聚合使用。读取结束前重新核对整个所选范围、清册和回执。历史迁入痕迹、已移动或删除的 Issue、未归属的 Issue MR 链接、多 checkout 或过期的非终态观测都会使该范围不可用。[原生 Issue 交付输入](../../../internal/runstore/scylladb/business_native_mr_evidence.go)

普通目录 v037 和 Issue 导入目录 v038 增加项目 Run 命令清册。停写升级从 Run 命令权威分页建立并双向验证每个项目的计数清册。新项目在发布前创建空分桶，普通独立派发、项目自动分配和 Issue 派发在公开命令前登记候选。读取核对命令状态和操作版本，并保留原生 Run、封存和删除记录。任何未解决的候选或不一致的分桶会阻止读取。已有离线导入占用的候选 keyspace 拒绝此升级，读取也复核该占用记录。既有迁入与 SQL 065 恢复沿用现有已审计路径。清册支持后续核对未关联 Issue 的原生 Run，独立登记的 MR、迁入后的 MR 及交付归属仍需要提供方或原始快照证明。原生升级入口为 `make mantis-execution-db-upgrade-scylladb-business-report-run-catalog`。[项目 Run 清册](../../../internal/runstore/scylladb/business_report_run_catalog.go)

共享报表的执行输入在同一授权读取中比对 Run 清册和 Issue 原派发的修订，再核对提供方回执与 Insight 来源。已结算且确证没有 MR 输出的独立 Run、在执行前取消或拒绝的 Run 也保留在执行量中。恢复 Worker 写入自动分配的放弃标记前同样登记 Run 清册。任何尚未结算的 Run、历史导入、不能验证的已删除 Run 或未获覆盖的独立交付都会使整个所选范围不可用。公开报表仍需独立 Tracker 的归属和历史证据。[共同证据读取](../../../internal/runstore/scylladb/business_report_evidence.go)

普通目录 v038 与 Issue 导入目录 v039 可显式安装原生 Tracker 回执。Worker 对单一冻结 checkout 的直接 MR 记录经过同仓校验的提供方仓库 ID，并把凭据与主机批准的版本摘要绑定到原生回执的确切版本。升级保留旧回执，Worker 重新查询获得 Tracker 证明。读取重新核对发现条目、原 Run、项目权限及当前凭据和主机授权。跨仓、过期凭据或提供方仓库替换都会阻止归属。独立登记、历史迁入和间接进入主线的 MR 仍待证明，公开聚合报表保持关闭。升级入口为 `make mantis-execution-db-upgrade-scylladb-native-mr-tracker`。[原生 Tracker 证据](../../../internal/runstore/scylladb/native_mr_tracker.go)

启用 Tracker 目录后，共同证据读取要求范围内每条直接 MR 都带有匹配的 Tracker 回执。读取同时收集原生派发、提供方证明和 Insight，在释放数据前复核原生回执及所有凭据或主机版本。任一证明缺失或权限改变都会阻止整个范围返回。未安装 Tracker 目录的版本继续提供原有原生 MR 输入。[共同证据读取](../../../internal/runstore/scylladb/business_report_evidence.go)

## API 装配与报表口径

审计确认已安装原生 Tracker 目录后，Execution API 启用现有业务域配置、项目归属历史和聚合入口。项目归属沿用持久化的预留、提交和审计命令。请求重试遇到相同的待提交归属时复用原操作标识。普通项目设置仍由原写入入口保护。

汇总从选定库读取当前授权范围、完整运行和需求清册，以及实测 MR 与 Insight 证据。执行和交付采用共享口径。查询窗口外的早期尝试继续参与交付用时。凭据或归属发生变化、来源证据缺失或者历史迁入范围无法证明时，整次查询返回不可用。

冻结流程的阶段、节点标签和版本随脱敏证据保留。阶段投影已通过 ScyllaDB 与 MongoDB 专项。新 API 编译及三项真库专项通过，覆盖 MongoDB HTTP 报表、ScyllaDB 业务域归属和原生 Tracker 聚合。迁入历史、独立 Tracker 归属和物理 RF3 继续列在验收范围内。 [双库阶段验收](https://github.com/bingocatlion/agent-task/actions/runs/51744548322) [接口与真库复验](https://github.com/bingocatlion/agent-task/actions/runs/51746315274)

### MySQL 历史离线归档

规划、暂存和只读验证使用相同的 `-db-scylladb-report-history` 选项。Make 对应环境变量为 `MANTIS_EXECUTION_SCYLLADB_OFFLINE_REPORT_HISTORY=1`。规划输出 MR 及原仓库归属、Insight 观测和 Issue 生命周期三类覆盖版本，暂存时在原 MySQL 持久停写凭据下重新提取，逐类校验原项目、覆盖条数和完整证据摘要。该档案沿用已有只追加证明账本。旧批次沿用原有格式和摘要。

独立校验账号从 ScyllaDB 读回并验证批次声明、原始摘要和三类覆盖，空档案须有明确的零条覆盖记录。804b267a 通过 MySQL 8.4.13 和认证 TLS ScyllaDB 2026.2.12 的离线真库复验。单根 Run 的 v1 导出包含原 Issue、MR、仓库归属和 Insight 各一条。并发暂存只发布一个批次，CLI 和 Make 无源重放保留原回执。伪造末行和行摘要会被拒绝，恢复原数据后再次通过。 [v1 验收回执](scylladb-offline-report-history-51752717038-receipt.json)

5c5ab4fc 完成相同认证拓扑下的双版本复验。报告档案与 v2 派发账本一起验证。校验器要求派发关联的现存 Issue 出现在冻结报表清册，已删除的 Issue 只保留派发历史。两条原 Run、四条派发尝试和两条历史任务可通过独立账号验证。迁入历史在线汇总、正式切换和切换后的回切仍待实现或复验。 [双版本专项](https://github.com/bingocatlion/agent-task/actions/runs/51754455326)

### 暂存后中止

历史档案批次可以调用 `migration-scylladb-abort` 并带上 `-db-scylladb-report-history`。先禁用暂存账号、撤销其权限并排空连接，保留原 MySQL 持久停写。中止命令在绑定的 MySQL 连接上重读冻结档案，并核对 ScyllaDB 的原始批次摘要、当前投影和只读验收回执。

原 MySQL 可在独立账号通过 `migration-scylladb-handoff-verify` 读到同一中止回执后恢复写入。该命令同样使用归档选项，重复执行返回原回执。认证双库复验已通过。v2 候选用错误暂存回执中止时没有生成记录，正确中止只生成一条决定。独立核对后解除原 MySQL 停写，原库恢复写入，候选 Worker 仍拒绝启动。已中止的候选库继续禁止授权运行账号。 [中止恢复回执](scylladb-v2-report-history-abort-51754812589-receipt.json)

### 冻结期间的历史 MR 报表

独立的 ScyllaDB `-role api` 进程通过 `GET /api/business-domain-report/historical-mr` 读取获批的历史归档。`MANTIS_EXECUTION_SCYLLADB_HISTORICAL_REPORT_STAGE_FILE` 指向独立 `migration-scylladb-verify` 输出。`MANTIS_EXECUTION_SCYLLADB_HISTORICAL_REPORT_STAGE_SHA256` 固定回执的完整字节摘要。进程沿用离线 ScyllaDB DBA 与只读校验账号配置、MySQL 源读账号和执行会话密钥。非回环地址需要 HTTP TLS。

每次请求重新核对 MySQL 持久停写、原项目和导出摘要，以及 ScyllaDB 原始回执、派发与归档证明。服务依据已核验的冻结账号清册，将既有会话中的登录名解析到原 MySQL 账号 ID，再核对候选库中的有效账号与项目权限。报告只返回冻结清册的 Issue 数、已合并 MR 数、缺失时间数与按时区分桶的趋势。档案篡改、已中止或原库解除停写时返回不可用。正式切换后的在线汇总仍需接入切换授权、现有项目权限和历史交付证据。

dc6abb48 在真实 MySQL 和认证 TLS ScyllaDB RF1 上跑通该 HTTP 进程。负责人和只读成员可以读取同一合并趋势，未认证和跨项目请求被拒绝。校验账户、回执摘要与派发证据均经过拒绝路径复验。中止且原库恢复写入后接口返回不可用。原有 MongoDB 历史 MR HTTP 通过同一计算口径的兼容回归。 [HTTP 验收回执](scylladb-frozen-report-http-51784769630-receipt.json)

### 冻结期间的历史 Insight 报表

对已归档的候选执行 `migration-scylladb-verify`，同时指定 `-db-scylladb-report-history` 和 `-db-scylladb-frozen-insight-coverage`。独立校验输出原暂存回执、完整来源数、执行记录数和来源清册摘要。清册涵盖同一原项目下尚未上报的来源。回执不包含来源标识、密钥或观测正文。此前的仅 MR 启动方式可继续使用。

用新回执及其完整字节摘要配置原有历史报表进程，增加 `GET /api/business-domain-report/historical-insight`。接口复用执行会话和原项目权限，返回来源数、时间窗口内的执行数、Token 用量和趋势。每次读取复核持久停写、来源覆盖和候选档案。原生 Insight 已有记录、来源清册变化或原派发证据失效时返回不可用。只发生 Insight 来源清册变化时，MR 可以继续按自己的归档证明提供结果。

95122443 在真实 MySQL 和认证 TLS ScyllaDB RF1 上通过 CLI 和 HTTP 复验。负责人和只读成员看到同样的来源数、执行量和 Token 用量。改变未上报来源的撤销时间会使 Insight 停止返回，MR 仍可读。恢复该来源后两个报表均可读。MongoDB 原有 Insight 报表在同提交通过兼容复验。正式切换后的来源别名与去重、在线汇总和反向迁移继续验收。 [双库验收回执](scylladb-frozen-insight-http-51786657181-receipt.json)

### 带历史报表的切换预检

`migration-scylladb-report-cutover-preflight` 使用原项目与批次、独立暂存回执摘要、拟用的 Worker 角色，以及经人工批准的 Insight 覆盖回执文件与完整字节摘要。通过 `-db-scylladb-insight-coverage-file` 和 `-db-scylladb-insight-coverage-sha256` 提供这份回执，并启用 `-db-scylladb-report-history`。预检在禁用暂存账号、撤销写权限且排空连接后执行。原 MySQL 保持持久停写。

预检独立核对两库身份、v2 派发和历史报表证据、整个原库的业务关系范围、MySQL 迁移版本和候选库的原生投影。回执绑定原始 SQL 行、仓库和 MR 原始列，以及经过批准的 Insight 清册。报表未展示的原始 SQL 列也参与摘要。候选仍待终态决策，预检不会写入切换决定。正式启写需要把该证据接入授权、首写后的审核与恢复流程。

9b2eb767 的真实 MySQL 与认证 TLS ScyllaDB RF1 复验通过。预检拒绝项目外账号和错误的覆盖回执。原仓库时间列变化会改变原始 SQL 和交付摘要。恢复原始可空值后，回执与初次输出逐字节一致。候选保持待决策，拟用 Worker 未获授权。v1 和 v2 档案、冻结 MR 与 Insight、v2 中止恢复均通过，夹具已清理。 [切换预检回执](scylladb-report-cutover-preflight-51789461558-receipt.json) [认证双库 CI](https://github.com/bingocatlion/agent-task/actions/runs/51789461558)

### 原始 Insight 重放证据

`migration-scylladb-insight-replay-evidence` 使用原项目、批次和两库身份，并要求 `-db-scylladb-report-history`。通过 `-db-scylladb-insight-coverage-file` 和 `-db-scylladb-insight-coverage-sha256` 固定独立覆盖回执。命令要求原 MySQL 持久停写。ScyllaDB 候选须已禁用暂存账号、撤销写权限并排空连接，且尚未作出切换决定。独立账号重新核对目录与归档后导出。

导出保留含未使用来源的完整清册、原记录键、原外部执行键和逐条事实摘要。ScyllaDB 与 MongoDB 对运行起止时间、状态、用量和用户归属采用同一口径。输出仅包含身份和摘要，不包含来源密钥、用户映射表或执行正文。它为后续来源别名审核提供原始证据。仍需独立核对新来源归属并审批映射，然后才能跨来源合并相同执行。

bb44a081 的认证 ScyllaDB 与 MongoDB 专项通过。ScyllaDB 按原项目输出两个来源和一条执行。篡改台账或变更未使用来源时拒绝导出，恢复后返回相同字节。候选中止后再次拒绝。MongoDB 的旧版身份导出和新版事实摘要均通过原有真库 HTTP 流程的回归，覆盖门禁继续检测迁移后的共用函数。 [重放证据回执](scylladb-frozen-insight-replay-51792441943-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51792441943)

### 持久化切换批准

`migration-scylladb-report-cutover-approve` 沿用切换预检的参数。用 `-db-scylladb-report-cutover-preflight-sha256` 提供预检输出的完整字节摘要。命令持有与中止操作共用的原 MySQL 决策锁，重算两库证据，再向候选迁移账本追加一条批准。两个相同请求返回原回执。源库数据与批准摘要不符时拒绝操作，新的预检摘要也不能覆盖已有批准。

`migration-scylladb-report-cutover-approval-verify` 使用同一组参数。它以独立账号读回批准记录，并重新核对持久停写、原 SQL 行和候选库。批准仍保留中止路径。中止后，账本保留批准供审计，联机批准校验拒绝。正式切换和启写需要独立验收。

3cda1905 在冻结 MySQL 与认证 TLS ScyllaDB RF1 上完成真库验收。两个并发 CLI 请求共写一条记录。独立读回与首次响应完全一致。原仓库时间列发生变化时，旧批准无法验证，新预检也无法替换它。恢复原值后验证通过。Worker 仍拒绝启写，中止后可读回终态并恢复原 MySQL。MongoDB 的历史 Insight HTTP 同提交通过。 [切换批准回执](scylladb-report-cutover-approval-51794206245-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51794206245)

### 正式裁决与专用 Worker 启写

`migration-scylladb-report-cutover-authorize` 使用原项目、批次、暂存回执和拟使用的专用 Worker 账号。提供已批准的 Insight 覆盖回执，并用 `-db-scylladb-report-cutover-approval-sha256` 固定独立读回的批准字节。命令在原 MySQL 仍持久停写时复核原始 SQL、归档和批准，再条件写入唯一的 v2 终态。重复请求返回同一回执。中止与授权互斥。

用现有 `migration-scylladb-handoff-verify` 独立读回终态。专用 Worker 启动校验终态摘要、权限和批准记录，并在原 MySQL 停写锁内重算原始 SQL 摘要，再发布首个心跳。获准的 Worker 只能在原项目的授权表范围内工作。已有 v1 交接回执使用原格式。带历史报表的授权需要专用回切格式，旧格式会拒绝这一批次。历史来源映射、在线报表和写入后回切继续验收。

bcd4cf45 在真实 MySQL、认证 TLS ScyllaDB RF1 和专用 Worker 上通过。并发授权只保留一个终态。启写前后均能独立读回同一决定。原库解除停写或出现原始数据漂移时，Worker 拒绝启动。恢复后，实际进程写入心跳、同一项目的运行领单记录和 Runner 任务。旧回切格式拒绝这个批次。单独的中止场景、v1 归档和 MongoDB 历史 Insight HTTP 在同提交通过。 [正式裁决与 Worker 首写回执](scylladb-report-handoff-worker-51796309290-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51796309290)

4b93c8a1 使用真实 Linux Runner 和现有的 Runner 租约处理器，在隔离环回接口上完成正式授权后的结算。脚本输出和清理事件保留在同一个新 Run 下。实际工作区已删除，执行槽位已释放。Runner 续期后正常断开，Worker 重启后独立只读账号复核了相同的持久结算记录。两个用例接入现有的 ScyllaDB 恢复工作流。切换后在线报表和写入后回切继续验收。 [Runner 结算回执](scylladb-report-runner-settlement-51800907718-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51800907718)

### 带报表历史的回切封存

带历史报表的交接使用 `migration-scylladb-reverse-seal`，同时指定 `-db-scylladb-report-history` 和 `-db-scylladb-reverse-format=4`。Worker 停止后撤销专用账号的登录和写权限，并排空会话。ScyllaDB 的目录和原归档须与批准一致，原 MySQL 继续持久停写。封存前核对两个库的身份、原始 SQL、原交付记录和已获批准的 Insight 清册。

`migration-scylladb-reverse-verify` 复核封存回执，`migration-scylladb-reverse-plan` 用相同摘要复核封存并输出回迁清册。这两个命令保留 `-db-scylladb-report-history`。清册绑定原 Run、切换后的已结算 Run、Runner 原生证据、原仓库及 MR 的原始 SQL 列。Insight 仍使用冻结原库的完整覆盖证明。旧格式保留原有范围。带报表格式的目标 MySQL 写入、结果对账和启写授权继续验收。

候选 `e47cf0b4` 在真实 MySQL、认证 TLS ScyllaDB RF1 和 Linux Runner 上完成封存和只读回迁清册验收。Worker 仍可登录或原仓库时间列变化时拒绝封存。恢复原始 SQL、撤销 Worker 并排空后，封存和清册均可重复读取。清册保留两条原 Run、一条新结算 Run、原仓库和 MR 各一行，以及原 Insight 的两个来源和一条执行。MongoDB 历史 Insight HTTP 兼容复验同提交通过。 [回切封存回执](scylladb-report-reverse-seal-51805065531-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51805065531)

### 隔离 MySQL 暂存和独立校验

使用 `migration-scylladb-reverse-candidate-init -db-scylladb-reverse-format=4` 初始化独立 MySQL 候选库，再用 `migration-scylladb-reverse-stage` 和 `migration-scylladb-reverse-candidate-verify`。暂存和校验均显式指定 `-db-scylladb-report-history` 和格式 4。以回迁清册中的封存摘要、行清册摘要和原生证据摘要固定输入。首次暂存在两个源库的围栏均已复核后提交。目标库保存原 Run、Issue 派发、仓库和 MR 的 SQL 行，原生 Runner 证据留在审计归档中。独立校验账号使用候选库重算完整摘要。原 Insight 数据迁入、Runner 证据对账和正式启写仍需各自核验。

候选 `90f550f3` 通过真库验收。撤去两个源连接后，暂存重放与独立 MySQL 校验返回原回执。目标原仓库时间列变更时拒绝校验，恢复后通过。普通 MySQL 运行仍受迁移围栏保护。MongoDB 历史 Insight HTTP 同提交通过，所有夹具均已清理。 [隔离 MySQL 回执](scylladb-report-reverse-candidate-51807287451-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51807287451)

### Runner 离线对账

以 `-db-scylladb-reverse-verified-candidate-sha256` 固定独立暂存校验结果。格式 4 的 `migration-scylladb-reconcile-plan` 读取候选 SQL 和原生归档。`migration-scylladb-reconcile-catalog` 和 `migration-scylladb-reconcile-init` 安装 SQL 054 和 055。`migration-scylladb-reconcile-stage` 写入 Runner 历史，`migration-scylladb-reconcile-verify` 由独立账号复核。各命令显式选择报表历史和格式 4。首次提交前再次核对 ScyllaDB 封存及原 MySQL 围栏。目标 MySQL 的运行围栏继续生效。

候选 `53070f3d` 在两套真实 MySQL、认证 TLS ScyllaDB RF1 和真实 Linux Runner 上通过对账。一个 Runner 以原身份离线保留，两个任务与原生事件可独立读回，旧会话已经失效。撤去两个源连接后重放与独立读回获得相同回执。原 Insight 数据迁入和正式启写继续验收。 [Runner 对账回执](scylladb-report-runner-reconciliation-51814274571-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51814274571)

### 回迁 Insight 历史

原 ScyllaDB 库沿用格式 4 封存。使用 `migration-scylladb-reverse-plan -db-scylladb-report-history -db-scylladb-reverse-format=5` 生成含 Insight 的目标 SQL 清册。格式 5 复用原封存和原生 Runner 证据，使用独立摘要绑定两张 Insight 表。旧格式 4 的清册、暂存和对账回执可照常验证。

格式 5 将已批准的来源清册和已归档观测写入普通 Insight 表，保留用量、原来源和执行 ID、原归属及时间。来源显示名使用原 ID，用户映射仅包含历史观测引用的项。来源凭证列置空，执行 URL 沿用归档时的清理规则。原内容摘要仍保留在归档证据中，候选 SQL 内容摘要绑定实际回迁的安全载荷。独立 MySQL 校验会重新核对这两张表。后续处理原 Insight 来源的重新签发与正式启写时，需要各自的授权和验收。

候选 `b155c093` 在两套真实 MySQL 8.4、认证 TLS ScyllaDB RF1 和 Linux Runner 上通过格式 5 验收。源库断开后，候选 MySQL 按原项目和用户独立读回两项来源和一项执行，其中一项来源原本未使用。执行保留 19 个 Token、原记录 ID 和去重键。篡改源凭证字段会使校验失败，恢复原值后重放一致。格式 5 的 Runner 对账和 MongoDB 历史 HTTP 也同提交通过。独立仓储回归同时覆盖普通来源和停用历史来源。 [Insight 回迁回执](scylladb-report-reverse-insight-51817572782-receipt.json) [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51817572782) [仓储回归](https://github.com/bingocatlion/agent-task/actions/runs/51817815220)

### 带报表历史的回切授权

格式 5 复用 SQL 056 的终态裁决。报表回切使用 `-db-scylladb-report-history -db-scylladb-reverse-format=5`。依次执行 `migration-scylladb-return-init`、`migration-scylladb-return-bind`、`migration-scylladb-return-authorize` 和 `migration-scylladb-return-verify`。绑定要求独立核验目标暂存及 Runner 对账回执，重新读取格式 4 的原 ScyllaDB 封存和原 MySQL 报表授权，并为该封存保留唯一目标。

写入授权前，暂停原 ScyllaDB 执行，禁用并排空可写连接，只保留独立只读审计账号。原 MySQL 持久停写必须保持到目标裁决事务提交。授权后的专用 MySQL Worker 复核终态、独立账号、目标 SQL 迁移版本和历史 Insight 凭证状态。此阶段允许 Worker 心跳和受限项目更新，Insight 历史继续只读。普通 API 服务、正式业务启写和写入后的恢复沿用后续验收门槛。

候选 `a31a4282` 在两套真实 MySQL、认证 TLS ScyllaDB RF1 和独立 Linux Worker 上通过定向授权。首轮保留了历史报表进程的 CQL 连接，原围栏按预期拒绝。修正夹具后，实际测试拒绝未禁用的 DBA、已禁用但未排空的连接，以及提交前原 MySQL 持久停写丢失。授权后，Worker 心跳续期、原 Run 与 Insight 读回和受限项目写入均通过。普通 API 和 Insight 写入保持关闭。 [报表授权回执](scylladb-report-return-authorization-51820582930-receipt.json) [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51820582930)

### 受限写入后的审计

停止专用 Worker 并锁定运行账号后，对返回的 MySQL 候选库恢复持久停写。以独立读账号执行 `migration-scylladb-return-post-write-audit`，同时提供报表格式 5 和独立校验的 SQL 056 授权回执 SHA-256。命令在三库围栏下复核原历史、Runner 归档、Insight 观测及当前数据，只接受项目名称列的授权变更。已过期的 Worker 心跳随回执留存。

候选 `62884e6f` 通过三库专项。稳定的候选快照产生相同审计回执。活跃 Worker、解除持久停写、未经授权的项目 JSON 修改和 Insight 用量变化均被拒绝，恢复原内容后重放一致。MongoDB 历史 HTTP 同提交通过。普通业务启写、回写 ScyllaDB 和在线汇总继续验收。 [写后审计回执](scylladb-report-return-post-write-51822080742-receipt.json) [专项 CI](https://github.com/bingocatlion/agent-task/actions/runs/51822080742)

### 回写原 ScyllaDB 项目

报表格式 5 回写复用封存的格式 4 原生快照及独立 SQL 056 审计回执。保持两套 MySQL 停写，由 ScyllaDB 数据库管理员安装 v27 恢复目录。专用恢复账号以条件提交应用唯一获准的项目名称。准备与提交日志绑定同一审计摘要，复核时按原项目行重算全部封存历史。撤销恢复账号后，以独立只读角色复现提交回执。

候选 aacca503 在两套真实 MySQL 和认证 TLS ScyllaDB RF1 上通过报表格式 5 的项目名称回写。v27 恢复目录安装后，错审计摘要被拒绝，专用账号无法修改封存围栏。实际回写只推进一个项目版本。撤销恢复账号后，独立读回与重复提交回执一致，原报表和 Insight 历史仍匹配封存。MongoDB 历史 HTTP 同提交通过。普通 ScyllaDB API 启写及报表在线汇总继续验收。 [回写回执](scylladb-report-return-restore-51823874901-receipt.json) [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51823874901) [旧版回迁兼容验收](https://github.com/bingocatlion/agent-task/actions/runs/51823923967)

### 原 ScyllaDB 的普通执行恢复

v28 与 v29 复用原有目录版本。原生封存格式由独立回迁授权和原源端围栏确定。专用 Worker 在两套 MySQL 停写锁内验证原档案。原 Runner 已离线时，按原会话、归属和任务范围校验新的有效心跳。普通 API 和 Worker 只在 v29 决议、角色权限与封存校验均通过后启动。

候选 425b3f84 在两套真实 MySQL 和认证 TLS ScyllaDB RF1 上完成报表格式 5 的 v28 Worker 恢复和 v29 普通运行。已封存为离线的 Runner 用原会话续期，真实 Runner 完成脚本与清理。普通 API 读回封存前的原 Run，并通过新派发、HTTP 审批、产物、运行中取消及重启后原 ID 重放。两套 MySQL 任一失去持久停写均拒绝启动。额外授予 v29 权限时，API 在监听和心跳前退出。

业务域在线汇总、整仓覆盖率和最终集成制品继续验收。 [普通运行回执](scylladb-report-return-runtime-51835276155-receipt.json) [真库专项](https://github.com/bingocatlion/agent-task/actions/runs/51835276155)

### 普通运行后的业务域汇总

v29 普通运行沿用回切目录和裁决表。现有业务域读取器要求已安装项目归属历史、Run 清册、MR Tracker 回执和 Insight 来源目录。回切目录和已发布的业务域迁移使用了重叠的版本区间。已有普通目录、Issue 导入目录和 v29 回切目录各自保留既有迁移摘要和启动方式。

### 切换目录的嵌套执行预检

普通部署在 v42 已安装家族执行目录。MySQL 切换路径的 v42 以 MR Tracker 为末条迁移。操作员在已核对 v42 报表回执的环境下，可运行 `mantis-execution -db-driver=scylladb -db-action=plan-scylladb-cutover-run-family`。命令沿用切换后 API 的独立审计账号、运行账号、裁决摘要、报表回执及两套 MySQL 只读连接。返回完整的已应用目录和 v43 至 v46 四条待执行迁移，覆盖工作流引用、Run 家族、子 Run 索引与根 Run 权威交接。预检核对完整版本、文件名和 CQL 摘要，保留原批次记录。操作范围为读取审计和生成迁移清单。

离线安装使用 `-db-action=install-scylladb-cutover-run-family`。安装前停用对应 API 和 Worker，保持两套 MySQL 冻结，提交原裁决及独立验证的 v42 报表回执。安装使用独立的离线管理员凭据。执行 `-db-action=verify-scylladb-cutover-run-family` 时只使用审计凭据，核对迁移批次、原目录和新增表身份，再将独立读回的 v46 回执摘要用于恢复 API 和 Worker。两类运行账号只获得各自需要的表权限，v43 至 v45 的中间状态拒绝启动。真实嵌套执行与原 Runner 清理需通过认证真库验收，离线回切还需校验家族谱系并完成隔离 MySQL 暂存和回滚。

### 嵌套 Run 回切前检查

嵌套 Run 结算后关闭该环境的 API 和 Worker 登录，保持两套 MySQL 冻结。在审计账号下执行 `mantis-execution -db-driver=scylladb -db-action=plan-scylladb-cutover-family-return`。沿用原裁决摘要和 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_BUSINESS_DOMAIN_CATALOG_SHA256` 中的 v42 回执，并在 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_FAMILY_CATALOG_SHA256` 提供独立读回的 v46 摘要。

预检先排除待重放批处理和未完成的条件写入，再核对原派发记录、家族根、子 Run 索引、已发布和封存的子尝试、共享工作区清理以及 Runner 名额释放。两次独立扫描绑定 v46 表结构、物理表身份和原生单元格摘要。重复执行应返回同一预检回执，组件变更、未结算家族、无法证明归属的子记录或错误回执均须拒绝。输出是只读的源快照清单与摘要，后续回切仍需持久封存、生成类型化 SQL 并验证独立暂存、回滚和读回。

### 原生归档与离线读回

继续使用独立审计账号和两套 MySQL 停写连接。将此前批准的预检回执摘要放入 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_FAMILY_RETURN_PLAN_SHA256`，并通过 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_FAMILY_RETURN_ARCHIVE` 指定私有文件路径。`-db-action=archive-scylladb-cutover-family-return` 重读源数据，仅在原生快照与批准回执一致时发布归档。用同一份输入重复执行会返回原回执，目标文件已有不同内容时会拒绝覆盖。

`-db-action=verify-scylladb-cutover-family-archive` 只需归档路径和已批准的预检摘要。断开数据库连接后，验读会重算物理表、主键和原生单元格摘要，并返回归档及源快照摘要。保留私有权限，因为归档包含原始任务和产物。此回执用于后续生成类型化 SQL 并比对暂存、回滚及独立读回，源库的最终停写授权仍需持久记录。

### MySQL 行清单

将已核准的文件摘要设置为 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_FAMILY_RETURN_ARCHIVE_SHA256`，使用 `-db-action=plan-scylladb-cutover-family-mysql` 离线生成行清单。原 Run 和子 Run 保留现有 MySQL 行列结构、原派发键、最终 Worker 代次、父子挂接和共享工作区关联。节点保留人工审批，事件保留原顺序，产物逐块核对内容和摘要。子尝试单独绑定发布回执、工作流引用与当前挂接状态。回执提供各表行数、账号清单、超出现有列宽的字段、投影到微秒精度的时间字段以及确定性的行摘要。原生 Runner 记录和纳秒时间继续由归档保全。

导入阶段须独立验证目标账号、父子尝试目录、原生 Runner 回执与目标列宽，在隔离 MySQL 中验证事务边界和无源读回。同一归档和预检回执应每次生成相同的行摘要。

当前预检夹具会在切换后用普通 API 创建项目和用户。导入前按源端已验证的项目、成员及发布过的工作流版本建立目标依赖清单，对照同一租户的账号与权限。验证查无依赖、同 ID 不同身份、跨项目挂接和列宽不足时都无法提交。将暂存行、原生 Runner 证据和验收摘要放在同一事务。用人工审批结果、共享工作区和产物读回重新计算摘要，经副本复核后才接入运行入口。

### MySQL 目标权限校验

使用 `-db-action=verify-scylladb-cutover-family-mysql-authority -db-driver=scylladb`。复用行清单的归档文件、回迁计划摘要和文件摘要。用 `MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN` 提供独立的 SELECT 账号。通过 `-db-reverse-candidate-server-uuid`、`-db-reverse-candidate-database`、`-db-reverse-candidate-writer-account` 和 `-db-reverse-candidate-reader-account` 指定已准备的独立目标。命令仅使用验证凭据。

在同一只读事务中核对账号编号、规范登录名、平台角色、项目属主、完整名册和归档操作者。仅在目标数据库标识和维护隔离条件一致时签发可重复的回执。发现退役账号时拒绝，待目标能保留原编号并阻止注册复用后继续校验。从原生归档按 Run 的版本和修订号核对工作流定义。子 Run 的审批接续引用还要匹配原工作流代次。目标库可从当前定义或历史版本复核，权威范围、流程内容或版本冲突时拒绝。Runner 台账和事务暂存另行验收。

使用 `mantis-execution -db-driver=scylladb -db-action=plan-scylladb-cutover-business-report` 预检 v29 实例。该命令复用 v29 API 启动的独立审核账号、API 账号、裁决摘要和两套 MySQL 只读连接。在两库停写和实际 ScyllaDB 目录通过验证后，返回已应用的 29 条记录以及 v30 至 v42 的 13 条待执行迁移及各自的 CQL 摘要。命令仅生成清单，无数据库写入或心跳。候选 `b64629ca` 在两套真实 MySQL 和认证 TLS ScyllaDB RF1 上通过，错误的裁决摘要在启动前被拒绝，MongoDB 历史 Insight 兼容同提交通过。 [目录预检回执](scylladb-cutover-business-report-catalog-51839928558-receipt.json)

v30 目录使用 `install-scylladb-cutover-business-domains` 显式安装。保持两套 MySQL 停写，先关闭 API 和 Worker、锁定这两个 CQL 登录并排空会话，再由数据库管理员安装。每一步核对既有裁决、原表身份、数据库角色与持久停写，并用迁移账本保留相同批次的恢复点。安装后关闭管理员登录，使用独立审计账号执行 `verify-scylladb-cutover-business-domains` 读回同一回执。重新启用原 API 与 Worker 时，通过 `MANTIS_EXECUTION_SCYLLADB_CUTOVER_RUNTIME_BUSINESS_DOMAIN_CATALOG_SHA256` 提供独立复核的回执正文（含末尾换行）的 SHA-256。候选 `cedebf78` 在两套真实 MySQL 和认证 TLS ScyllaDB RF1 上通过安装重放、独立复核和普通运行重启。缺少摘要或摘要错误时拒绝启动。 [v30 安装回执](scylladb-cutover-v30-report-directory-51843498847-receipt.json)

以独立核对的 v30 回执为前置，运行 `install-scylladb-cutover-business-scope` 安装 v31 至 v33，运行 `verify-scylladb-cutover-business-scope` 独立复核，并在重新启写前将同一环境变量切换为 v33 回执摘要。项目清册与需求清册从各自权威记录回填，独立检查每条既有记录和分桶覆盖。启写前为 API 增授业务域目录、归属审计、归属候选、项目清册和需求清册五张表的 `MODIFY`，Worker 沿用其原权限。正常项目和需求新增会更新清册。v33 开放业务域管理与项目归属审计，业务域聚合报表仍需取得完整的运行、MR 和 Insight 证据。

以独立核对的 v33 回执为前置，运行 `install-scylladb-cutover-insight` 安装 v34 至 v38。离线初始化 Insight 历史序列与项目来源清册，运行 `verify-scylladb-cutover-insight` 核对来源、分桶与迁移回执，再将运行环境的回执摘要切换为 v38。API 增授 Insight 来源、来源哈希、按项目来源及项目来源清册四张表的 `MODIFY`。v38 允许使用当前项目权限注册新来源，并按来源上报、重放、撤销与保留已收记录。旧来源凭据留在原冻结档案；新增记录与归档记录的联合聚合继续按现有权限方案接入。

v38 的原生进程覆盖率复验完成。报告阶段使用认证 ScyllaDB、两套 MySQL 和真实 Runner，安装、上报、重放、撤销和重启断言通过，夹具已清理。专项采集确认 v38 安装函数覆盖 4/6 条语句，维护命令入口覆盖 26/32 条。整仓覆盖率另行验收。 [专项覆盖率回执](scylladb-cutover-v38-coverage-51847679325-receipt.json)

`install-scylladb-cutover-native-report` 和 `verify-scylladb-cutover-native-report` 使用独立核对的 v38 回执安装并复核 v39 至 v42。迁入 Run 的坐标、项目、操作标识和原始来源从已批准的归档提取，并用原发布回执和 Run 别名复核。通过核对的迁入 Run 保留原 ID，与原生 Run 分开计入各自清册。迁入记录缺失、漂移或夹带未批准来源时拒绝回填。原生 Run 清册覆盖旧命令与新增命令；MR 发现、观测和 Tracker 使用正式原生目录。启写需要 v42 回执摘要及新的限定表授权。归档和原生事实的联合聚合需要单独验收。

v42 首次真库复验完成安装、独立核验、API 和 Worker 重启及清册回填。最后一个 Runner 重启步骤因夹具未传入原绑定配置而退出，夹具清理完成。复验补回原启动配置，继续核对原 Runner ID，并执行新的真实运行及审批。 [首轮作业](https://github.com/bingocatlion/agent-task/actions/runs/51850306209/job/160301306068)

回填前先用已批准的原始 Run 和 Issue 清册核对迁入记录的归属。普通目录的 Run 回填会拒绝带 MySQL 来源的命令，原生 Issue 读取也会拒绝已有迁入尝试的需求。回切目录需要以核验后的原始清册区分迁入事实与新增原生事实：已证明的迁入事实保留原身份并从历史来源计入，迁入记录与清册不符时拒绝整次回填或读取。新增原生记录沿用现有清册和 Tracker 检查。同一 Issue 同时含迁入和原生尝试时，两者均须核验，且保留各自的 Run ID。

v42 的 API 初始化从封存的备份恢复已核对的导入命令坐标，把它们按原项目关联到 Run 清册读取器。读取前后核对当前业务域和项目权限、回切裁决、Run 清册物理表及对应项目的导入命令。对原归档项目同时重新校验原发布、来源证明、Issue 导入清册及终态审批。普通库的导入围栏仍由通用入口检查。真库用例核对真实 Runner 的新运行能进入授权范围内的清册、导入 Run 与内部地址均从原生清册排除，跨业务域请求被拒绝。联合报表仍须组合已核验的原归档和原生 MR、Run、Insight。

清册读取同一授权项目时，原生 Run 和迁入 Run 保留各自的记录。迁入 Run 从原发布批次读取，核对别名、归档图和头部摘要，以及原 Run 数量。原生 Run 继续从当前清册核对。源端已删除 Run 和封存的派发键只保留审计作用。两组 Run 均使用原始 ID，内部派生地址不计入报表。

同一请求以所选 ScyllaDB 的当前账号、项目和业务域权限确定范围。冻结 MR、原需求和历史 Insight 仍从独立校验的归档获取。新数据来自运行、提供方回执和来源权威。合并候选通过原项目、仓库、提供方 MR 标识及记录来源关联。Insight 通过原来源和执行幂等标识关联。重复证据只计一次。遇到无法验证的覆盖范围或互相冲突的事实时，返回报表不可用。原生和归档证据一起进入现有聚合器，返回前重查范围权限和版本。

报表的 Insight 读取器现可接收已核验的 v42 回切授权。在同一范围内读取冻结的原项目观测和当前来源的已接收观测，结束时间沿用同一个闭区间。只有同源记录键、执行键和报表字段均相同的重放才合并。不同来源可各自使用相同的外部执行 ID。读取完成后重查冻结证明、来源版本和业务域权限。真库用例覆盖归档与撤销后仍保留的已接收观测、只读查看、窗口边界和跨业务域拒绝。

验收使用同一个有历史归档且有切换后新任务的项目，分别核对完整趋势、只读成员、跨项目拒绝、来源撤权、归档漂移和重启后的读取。补齐业务领域证据之前，执行回切回执只确认普通执行链路。

v42 的常规 API 现把原项目的归档 Run、当前 Issue 和原生 Run 交给同一报表计算。既有 Issue 的归档派发与新增派发分别核对。归档 MR 保留原项目、原需求和提供方键。只有同项目、同需求、同仓库且终态一致的原生观测才可与之合并。归档合并事实贡献趋势和合并总数，交付归属继续使用当前尝试的提供方回执。只读查看、跨业务域拒绝和 API 重启后复读纳入真库验收。

Runner 配置补齐后的首轮复验在 v33 节点重开后终止于心跳查询。测试现在每次主动重启数据库都关闭旧的审计连接，并重新建立认证 TLS 连接后查询。心跳状态及权限断言沿用原验收条件。 [首轮重启复验](https://github.com/bingocatlion/agent-task/actions/runs/51853129960/job/160310418589)

原生进程覆盖门禁要求同一提交带有 v42 Run 清册、Insight 联合读取和正式报表 HTTP 的通过回执。冻结报表的 HTTP 验收服务通过 SIGTERM 正常退出，以便记录真实请求的覆盖率和验证关闭行为。Platform 仅归并同一提交、同工具链的已核验覆盖资料。整仓 84.8% 阈值保持不变。

真实 MySQL 与认证 TLS ScyllaDB 复验已完成 v42 安装和独立核验。API 启动成功，Worker 在发布心跳前因共享初始化要求 API 的封存报表授权而退出。报表初始化现由 API 独立完成，Worker 使用自身角色运行日历与 MR 观察。完整 HTTP 报表、Runner 结算和清理仍待同批复验。 [失败作业](https://github.com/bingocatlion/agent-task/actions/runs/51856099219/job/160319987721)

修复后的 `e93da037` 启动 v42 API 和 Worker，真实 Runner 结算新运行，归档与原生 Insight 证据各计一次。首次报表读取通过，API 重启被 MySQL 排空检查拒绝。测试夹具在独立读回后仍持有返回库连接池。夹具现先验证额外会话触发拒绝，再关闭该连接池并复查重启后的同一报表。数据库围栏的复验仍按原条件执行。 [真实数据库日志](https://github.com/bingocatlion/agent-task/actions/runs/51858724675/job/160328431838)

候选 `1a3f6ea8` 的第二个 API 确实在返回库排空检查处退出。旧测试断言要求整个夹具没有心跳，把仍在工作的原 API 和 Worker 误判为拒绝进程的副作用。测试现比较拒绝前后既有 API 和 Worker 实例身份，仍要求新进程退出且未开始服务。空闲夹具的拒绝场景继续要求心跳为空。 [拒绝与断言日志](https://github.com/bingocatlion/agent-task/actions/runs/51861573384/job/160337545734)

候选 `4861a319` 完成 v42 联合报表真库复验。额外读会话触发拒绝，原 API 和 Worker 心跳身份保持一致。返回库排空后 API 正常重启，独立只读账户读回相同的汇总，归档与实时 Insight 各计一次。原 MR 和 Run 归属、真实 Runner 结算与三段夹具清理均通过。 [真库作业](https://github.com/bingocatlion/agent-task/actions/runs/51863568335/job/160343914817) [证据回执](scylladb-v42-report-restart-51863568335-receipt.json)
