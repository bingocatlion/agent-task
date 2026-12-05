# Mantis Hub 剩余功能与多数据库实施任务

版本 1.0 · 2026-12-01 · OpenSpec 研发任务

首个合并批次为基线、存储合同和 SQLite 回归。MCP 接入向导在现有协议基线冻结后即可开发。业务、界面与实时功能从 SQLite 开始验收。团队后端先推进 PostgreSQL。MongoDB 和 ScyllaDB 可以提前开发适配代码，列入最后一批真库验收和发布。

## 1 冻结基线及验收合同

- [x] 1.1 固定基线 SHA、SQL 9 数据副本、17 个 MCP 工具快照和 REST/SDK 兼容样例。以合成或脱敏数据建夹具。见 [本轮验收](../../../docs/mantis/verification.md#hub-能力补全与存储解耦首批回归)。
- [x] 1.2 为 US-01 至 US-16 建需求与验收追踪矩阵，列出可执行的测试入口、角色、结果和证据。见 [验收追踪](acceptance.md)。
- [x] 1.3 建共用黑盒合同，覆盖同单竞争、依赖、旧代次、授权、幂等、排序、项目游标和失败结果。见 [双实例合同](../../../docs/mantis/verification.md#sqlite-双实例合同与备份恢复)。
- [x] 1.4 建故障注入和虚拟时钟夹具。十分钟内跑租约参数缩短的接力演练，另核对默认参数与 2 小时续租的原始条件。见 [当前构建的同机缩时和虚拟时钟记录](../../../docs/mantis/verification.md#mcp-能力发现与-sqlite-并发启动)。
- [ ] 1.5 定义真库环境、版本和证据格式。CI 标记引擎、拓扑、完成数、失败数与跳过数。发布门禁拒绝缺库和全跳过。
  - SQLite、PostgreSQL TLS、MongoDB 8.0.32 三成员 TLS 和 ScyllaDB 2025.1.17 单节点已接入 `platform-required`。门禁要求同一运行的四份报告，校验逐库引擎、拓扑、版本和七项用例。本机四库各 7 通过、0 失败、0 跳过，缺库及异常报告被拒。GitHub 托管运行仍待验收。见 [四库真库合同](acceptance.md#四库真库合同与-scylladb-知识版本)。
  - 本地修复 PostgreSQL 缺迁移时的启动审计用例，以两库同构建重新通过报告门禁。见 [入口与合同复验](acceptance.md#图谱对象存储与-sqlite-记忆检索)。
  - 2026-12-04 复核 `man/main` 的 `c8f9899a`，最新托管 `platform` 运行的四库任务均没有执行步骤，整次运行有 0 个产物。GitHub 注释显示付款或用量上限阻止任务启动。当前证据来自本地真库。见 [GitHub Actions 运行记录](https://github.com/bingocatlion/agent-task/actions/runs/47302430053)。
  - 扩展共享合同的权限用例以检查独立凭证。四库本机报告各为 7 通过、0 失败、0 跳过，报告引擎、拓扑、版本和构建摘要均已核对。三成员 ScyllaDB 另有一份通过报告。托管运行仍待验收。见 [ScyllaDB 独立凭证](acceptance.md#scylladb-独立凭证)。
  - 发布作业按标签提交定位 `main` 的最新 push 平台运行，并复核该运行的四份报告。逐库、汇总和发布使用同一判据。复验提交匹配、缺库、全跳过和证据格式。见 [四库报告发布门禁](acceptance.md#四库报告发布门禁)。

  - 报告在 CI 记录提交 SHA 和运行 ID，逐库、汇总和发布分别绑定预期提交与平台运行。当前迁移目录决定各库所需版本，避免旧报告的实际值和目标值同时落后仍被接受。四库重跑 28 项通过，发布前置步骤复验六种拒绝条件。托管平台仍无产物。见 [四库报告来源与版本验收](acceptance.md#四库报告来源与版本验收)。

## 2 存储解耦与 SQLite 兼容

- [x] 2.1 定义类型化 CommandStore、业务查询、StorageOps、BlobStore、SearchIndex 和 Runner 边界。现有域服务列出每个命令的原子提交集合。
  - 团队运行时接入 `RuntimeCommandStore` 和 `RuntimeQueryStore`，按接口独立发布记忆读取和索引重建。四库备份经 `SnapshotExporter` 返回 `SnapshotManifest`，审计使用 `SchemaOps`。已验证 REST 和 MCP 的可选能力与权限，以及四库的实际备份和恢复。见 [类型化存储边界与备份出口](acceptance.md#类型化存储边界与备份出口)。
  - 已拆出 `RuntimeIndependentCredentials` 与 `RuntimePrimaryCredentials`。ScyllaDB 复用与 PostgreSQL、MongoDB 一致的 REST 和 MCP 处理逻辑，凭证能力按适配器实现分别发布。
  - 已提取看板与事件读取接口 `RuntimeProjectViews`。ScyllaDB 与现有团队后端共用合同，原生适配器实现凭证发现、项目列表、摘要、快照及事件授权。见 [ScyllaDB 项目看板与读取授权](acceptance.md#scylladb-项目看板与读取授权)。
  - 已提取 `RuntimeTaskCommands`。ScyllaDB 原生适配器通过建单、编辑、依赖、排序、释放、备注、检查点和心跳的编译期合同检查。
  - 已提取 `RuntimeRepositoryCatalog`、`BranchInventoryCommand` 和 `RefPolicyCommand`。各适配器共用分支清单与授权输入校验、回执键和请求摘要。ScyllaDB 原生适配器还支持仓库绑定。
  - 已提取 `RuntimeGraphBuilds`。ScyllaDB 原生适配器实现构建准备、状态读取和失败记录。
  - 已提取 `RuntimeRulePublishing` 和 `RuntimeRuleBindings`。ScyllaDB 通过共享 REST 和 MCP 支持规则集发布、项目或仓库绑定、Agent 按授权范围读已发布规则及 Owner 查询当前绑定。见 [ScyllaDB 规则发布与归档迁移](acceptance.md#scylladb-规则发布与归档迁移)和[规则绑定验收](acceptance.md#scylladb-项目和仓库规则绑定)。
  - 已提取 `RuntimeRuleRenderer`。ScyllaDB 以同一快照解析任务的计划仓库、客户端目标、标签、发布版本及可见的默认分支，复用 REST、MCP 和恢复提示。见 [ScyllaDB 任务规则渲染](acceptance.md#scylladb-任务规则渲染)。
  - 已提取 `RuntimeProjectRuleEdits`。ScyllaDB 通过共享 REST 和 MCP 支持 Owner 管理项目模板变量及项目、仓库覆盖。变量、覆盖及事件使用同一租户头提交，Agent 通过既有作用域读取有效规则。见 [ScyllaDB 项目变量和规则覆盖](acceptance.md#scylladb-项目变量和规则覆盖)。
  - 已提取 `RuntimeRuleGrants`。ScyllaDB 按当前主凭证、项目、规则对象及通道授权草稿和覆盖编辑。MCP 工具发现和实际写入复核授权，撤权与轮换保持版本记录。见 [ScyllaDB 规则委托](acceptance.md#scylladb-规则委托与凭证轮换)。
  - 已提取 `RuntimeLegacyRules`。ScyllaDB 接通旧式规则发布、固定版本和跟随最新版。Agent 身份及会话提示从同一授权快照读取版本坐标，规则正文与新版规则集共用渲染入口。见 [ScyllaDB 旧式规则兼容](acceptance.md#scylladb-旧式规则兼容与版本迁移)。
  - ScyllaDB 已实现 `RuntimeRuleWorkspaces`，复用 REST 和 MCP 的工作区状态、安装确认及回执列表，并用报告人的当前分支权限计算项目总览。见 [ScyllaDB 工作区规则同步](acceptance.md#scylladb-工作区规则同步与回执迁移)。
  - 已提取 `RuntimeDocuments` 和 `RuntimeMemories`。ScyllaDB 接入加密文档与记忆版本、回执和任务租约校验，共用 REST 与 MCP 处理逻辑。
  - 已提取 `RuntimeMemoryCatalog`。ScyllaDB 接通授权分页、检索、导出和 Owner 重建入口，共用跨引擎的游标及导出合同。
  - 按任务、租约、审核、回写、Runner、计划、身份、知识、图谱及通知登记提交单元和外部对账边界。见 [公共对象与提交单元](design.md#52-公共对象与提交单元)。
  - 运行时共享图谱对象存储合同。PostgreSQL 双连接池使用注入适配器检查发布、跨实例读取、备份和清理。见 [存储接口复验](acceptance.md#图谱对象存储与-sqlite-记忆检索)。
- [ ] 2.2 实现稳定 request_id、输入摘要和回执查重。对账先提交后断连、异参重放及取消后不确定提交。领单、建单、任务编辑、依赖、审核、释放和交接续领已有真实 SQLite 证据。其余领域命令继续接入统一合同。见 [回执与故障注入](../../../docs/mantis/verification.md#统一任务回执与未知提交对账)。
  - 显式任务笔记已接入统一回执。SQLite 完成提交后取消注入，PostgreSQL SQL 039 完成回执写入失败回滚、跨库往返及原请求重放。见 [任务笔记回执验收](acceptance.md#显式任务笔记回执)。
  - 检查点保存已接入统一回执。SQLite 完成取消后的恢复，PostgreSQL SQL 040 验证失败回滚、旧租约拒绝新写入和跨库往返。见 [检查点回执验收](acceptance.md#任务检查点回执)。
  - 显式心跳与进度已接入统一回执。SQLite 验证跨节流窗口重放，PostgreSQL SQL 041 验证租约、在线状态和进度笔记回滚及双向切换。见 [心跳回执验收](acceptance.md#心跳与进度回执)。
  - Agent 注册审批已接入统一回执，验证提交后断连、异参冲突、状态和事件回滚及双向切换。见 [注册审批回执](acceptance.md#agent-注册审批回执)。
  - 注册申请提交已接入回执，验证原证明对账、错误证明拒绝、一次性消费、PostgreSQL 并发回滚和回执双向切换。见 [注册申请提交回执](acceptance.md#agent-注册申请提交回执)。
  - Agent 领证已接入加密回执。覆盖提交后断连、登记到期和轮换宽限拒绝、PostgreSQL 回滚、回执双向切换及撤销后拒绝。见 [Agent 注册领证回执](acceptance.md#agent-注册领证回执)。
  - Agent 凭证续期接入统一回执。验证断连重试、改参冲突、Owner 鉴权、回执写入失败回滚及双向切换。见 [Agent 凭证续期回执](acceptance.md#agent-凭证续期回执)。
  - Agent 主凭证轮换接入加密回执。验证断连恢复、参数冲突、Owner 凭证变更、已失效凭证拒绝取回、写入回滚及跨库重放。见 [Agent 凭证轮换回执](acceptance.md#agent-凭证轮换回执)。
  - 独立 Agent 凭证签发在 REST、MCP、CLI、管理台及两个 SDK 接入稳定请求 ID。真实 SQLite 与 PostgreSQL 验证签发去重、越权和撤销拒绝、审计与回执的原子提交和双向迁移。见 [独立 Agent 凭证签发回执](acceptance.md#独立-agent-凭证签发回执)。
  - 单枚 Agent 凭证撤销接入 REST、MCP、CLI、管理台及两个 SDK 的稳定 `request_id`。已核对提交确认丢失、同键异参拒绝、越权拒绝及迁移后重放。见 [单枚 Agent 凭证撤销回执](acceptance.md#单枚-agent-凭证撤销回执)。
  - ScyllaDB 接入独立凭证签发、分页和撤销。REST 提交后断开连接，另一 Hub 通过 MCP 恢复原凭证。改参或重放已撤销凭证时返回冲突。见 [ScyllaDB 独立凭证](acceptance.md#scylladb-独立凭证)。
  - ScyllaDB 主凭证轮换与续期使用统一 `request_id`。REST 断线后可经另一 Hub 的 MCP 恢复原轮换结果。真实 ScyllaDB 到 PostgreSQL 切换保留原凭证分类及两类回执。见 [ScyllaDB 主凭证生命周期](acceptance.md#scylladb-主凭证生命周期)。
  - ScyllaDB 自动 Runner 预留在提交结果不确定时按原请求 ID 读取已发布的派发记录。核对原 Agent、策略版本、目标绑定和请求摘要。故障注入复验暂存登记清理争用与提交前无回执两种结果。见 [ScyllaDB 自动派发预留对账](acceptance.md#scylladb-自动派发预留对账)。
  - 版本化文档上传在 REST、MCP 和 Rust SDK 支持稳定请求 ID。验证 SQLite 提交后断线、PostgreSQL 写回执失败回滚、两库并发去重、旧租约拒绝及双向切换重放。见 [文档上传回执](acceptance.md#文档上传回执)。
  - 普通记忆写入支持稳定请求 ID。SQLite 提交后断线可取回原版本，两库复核删除、重建后不可读取原记忆及旧租约拒绝。见 [记忆写入回执](acceptance.md#记忆写入回执)。
  - SQLite 规则集发布接入 `COMMIT_UNKNOWN`。提交后断线时可用原请求 ID 跨实例找回冻结版本，异参重放拒绝。见 [SQLite 规则发布与授权适配](acceptance.md#sqlite-规则发布与授权适配)。
  - SQLite 工作区同步和审核使用统一回执，并完成跨库往返复验。见 [SQLite 工作区文件与知识清理适配](acceptance.md#sqlite-工作区文件与知识清理适配)。
  - SQLite 组合知识清理使用稳定请求 ID 和原批次续跑。注入图谱文件已删但未结算的中断后，另一实例恢复原结果，异参重放拒绝。已完成回执经 SQLite 与 PostgreSQL 双向迁移并复验。见 [SQLite 组合知识清理回执与回迁](acceptance.md#sqlite-组合知识清理回执与回迁)。
  - PostgreSQL 原生组合知识清理验证跨连接池续跑与异参拒绝。数据库拒绝最后一笔回执时，使用原请求结算已删除的对象。见 [PostgreSQL 组合知识清理续跑](acceptance.md#postgresql-组合知识清理续跑)。
  - MongoDB 组合知识清理接入稳定请求、原批次续跑与不明提交对账。驱动模拟结合实际图谱文件验证，真库验收仍由 6.5 跟踪。见 [MongoDB 组合知识清理续跑](acceptance.md#mongodb-组合知识清理续跑)。
  - 仓库分支清单发布接入稳定请求 ID。真实 SQLite 验证提交后断连、历史版本重放和异参冲突。PostgreSQL 双向切换保留原回执。见 [分支清单发布回执与跨库重放](acceptance.md#分支清单发布回执与跨库重放)。
  - 仓库绑定接受 `request_id`。按规范化 Git 远端和 OpenSpec 根对账，取回最初绑定 ID，拒绝同键改绑。见 [仓库绑定回执](acceptance.md#仓库绑定回执)。
  - 分支授权替换接入稳定请求 ID。真实 SQLite 验证 Owner 断连重放、Agent 越权拒绝和后续撤权持续生效。见 [分支授权回执与撤权复验](acceptance.md#分支授权回执与撤权复验)。
  - 图谱上传发布接入稳定请求 ID，校验仓库、构建和制品摘要。首次发布回执可在默认分支更新后重放。见 [图谱发布回执与跨库重放](acceptance.md#图谱发布回执与跨库重放)。
  - ScyllaDB 工作区确认按项目、主体和请求 ID 保存输入摘要及原响应。测试覆盖提交前断连、提交后应答丢失和改参冲突。见 [ScyllaDB 工作区规则同步](acceptance.md#scylladb-工作区规则同步与回执迁移)。
  - 项目授权新增、更新及撤销接入稳定请求 ID。SQLite 提交后断连、ScyllaDB 跨 Hub HTTP/MCP，以及 SQLite、MongoDB 与 PostgreSQL 的迁移复验均返回原修订。旧授权回执不会恢复已撤销的凭证。见 [项目授权回执与跨库重放](acceptance.md#项目授权回执与跨库重放)。
  - Owner 直接创建 Agent 与 Reviewer 接入加密回执。数据库提交后断连或浏览器丢失响应时可取回原身份和原凭证。复验异参、错 Owner 密钥、旧主凭证拒绝及受支持的跨库重放。见 [Owner 创建 Agent 与 Reviewer 回执](acceptance.md#owner-创建-agent-与-reviewer-回执)。
  - 单文件 OpenSpec 清单导入接入稳定请求 ID。真实 SQLite 提交后断连重放，ScyllaDB 双 Hub 跨 REST 和 MCP 重放多分片响应。经过 SQLite、MongoDB、ScyllaDB 及 PostgreSQL 的受支持迁移复验。见 [单文件清单导入回执](acceptance.md#单文件清单导入回执)。
  - 项目创建及 Agent 注册码签发支持稳定请求 ID。项目创建重放原依赖策略。使用相同 Owner 凭证重放签发，可取回尚未使用且有效的原注册码。见 [项目创建与注册码签发回执](acceptance.md#项目创建与注册码签发回执)。
  - Agent 整体停用支持稳定请求 ID。跨实例和受支持的迁移路线可恢复原确认。重用请求 ID 停用同一主项目下的其他 Agent 会被拒绝。原停用回执不会影响后来签发的替换凭证。见 [Agent 停用回执](acceptance.md#agent-停用回执)。
  - 项目模板变量、项目和仓库规则集引用的保存与移除支持稳定请求 ID。重放保留后续配置。同键改动变量、优先级或操作类型时返回冲突。见 [项目规则配置回执](acceptance.md#项目规则配置回执)。
  - Owner 规则委托与项目、仓库覆盖支持稳定请求 ID。Agent 重放必须使用原凭证，并持有当前通道的有效委托。见 [规则委托和覆盖回执](acceptance.md#规则委托和覆盖回执)。
  - 规则集创建和草稿写入接入稳定请求 ID。已发布或追加新稿后仍可恢复原响应。Agent 重放时复核原凭证与当前委托。见 [规则集创建和草稿回执](acceptance.md#规则集创建和草稿回执)。
  - 旧式规则发布、固定与跟随绑定支持按原请求 ID 恢复。重放保留后续规则版本及项目选择。见 [旧式规则发布和绑定回执](acceptance.md#旧式规则发布和绑定回执)。
  - Runner 绑定和自动派发策略支持稳定请求 ID。重放保留后续版本及已经停用的调度策略。CLI 通过 `-request-id` 使用同一合同。见 [Runner 配置写入回执](acceptance.md#runner-配置写入回执)。
  - 图谱构建准备与失败上报支持稳定请求 ID。重放返回最初提交、构建 ID 和确认状态，主分支推进和后续构建保留。见 [图谱构建与失败回执](acceptance.md#图谱构建与失败回执)。
  - 四库的 OpenSpec 暂存创建及导入冲突审核支持稳定请求 ID。发布后仍可取回原暂存。旧审核保留再次出现的冲突。见 [OpenSpec 暂存与冲突审核回执](acceptance.md#openspec-暂存与冲突审核回执) 和 [ScyllaDB 分段导入验收](acceptance.md#scylladb-openspec-分段导入与跨库接写)。
  - 恢复票据签发使用可选请求 ID。原凭证可在有效窗口内取回原票和到期时间。同键异参返回冲突。旧票失效后重放返回租约错误。见 [恢复票据签发回执](acceptance.md#恢复票据签发回执)。
  - 工作区文件固定与取消固定接入稳定请求 ID。按原请求重放可取回首次确认，后续固定及已清理版本保留各自状态。见 [工作区文件固定回执](acceptance.md#工作区文件固定回执)。
  - 其余写命令继续按统一回执合同验收。
- [ ] 2.3 以同一提交写状态、回执、项目事件、适用审计和 outbox，并接回既有 Runner、回写和通知执行器。
  - 工作区文件固定状态、项目事件和回执同事务提交。SQLite 注入已提交后响应丢失。PostgreSQL 注入回执拒绝时原固定状态与事件保持对应。见 [工作区文件固定回执](acceptance.md#工作区文件固定回执)。
  - 恢复票据摘要、加密回执与项目事件同事务提交。SQLite 实测提交后结果丢失。PostgreSQL 实测回执写入失败后票据和事件均回滚。见 [恢复票据签发回执](acceptance.md#恢复票据签发回执)。
  - ScyllaDB 工作区头、最近回执目录、原请求回执及项目事件经同一条件提交发布。规则或权限先变更时，从新根重新校验请求。见 [ScyllaDB 工作区规则同步](acceptance.md#scylladb-工作区规则同步与回执迁移)。
  - Runner、tasks.md 回写和项目事件已有 SQLite 与 PostgreSQL 验收。项目通知中继在两个 Hub 后端完成实际 HTTP 联调，验证提交后断连、重放和接收方变更。连接真实企业通道的通知送达，以及尚未接入域命令的适用原子写入随 2.2 继续复核。见 [通知投递验收](acceptance.md#项目机器人通知回执)。
  - 管理台切换通知接收人时，同一事务提交新设置和队列调整。已开始发送但结果未知的记录保留原接收人和发送凭证，等待核对。真实 HTTP 与数据库故障注入复验配置回滚、试发期间新增事件，以及旧接收方的发送栅栏。见 [通知接收人切换与送达对账](acceptance.md#通知接收人切换与送达对账)。
  - 执行平台 MySQL 8.4.13 真库通过接收人切换及钉钉五类故障演练。两个测试均开启 Go 竞态检测。真实企业通道送达仍待验收。见 [通知接收人切换与送达对账](acceptance.md#通知接收人切换与送达对账)。
  - 普通文档上传将密文版本、项目事件、适用的租约更新与元数据回执一起提交。PostgreSQL 注入失败后这次上传的文档、事件和回执均为零。见 [文档上传回执](acceptance.md#文档上传回执)。
  - 普通记忆写入将密文版本、事件、检索变更、适用续租与回执一起提交。PostgreSQL 回执写入故障回滚记忆、事件和检索变更。见 [记忆写入回执](acceptance.md#记忆写入回执)。
  - 独立凭证行、项目审计事件和加密签发回执一起提交。PostgreSQL 注入回执约束失败后，凭证及事件回滚。见 [独立 Agent 凭证签发回执](acceptance.md#独立-agent-凭证签发回执)。
  - 单枚凭证撤销、项目审计和回执一起提交。PostgreSQL 注入回执写入失败后，凭证保持有效且项目事件未增加。见 [单枚 Agent 凭证撤销回执](acceptance.md#单枚-agent-凭证撤销回执)。
  - 项目授权、回执、审计事件和撤权栅栏在同一次提交中发布。SQLite 和 PostgreSQL 拒绝写入撤权回执时，分别复核凭证继续有效及授权与事件回滚。见 [项目授权回执与跨库重放](acceptance.md#项目授权回执与跨库重放)。
  - 直接创建 Agent 和 Reviewer 同时提交初始项目授权、主凭证、审计事件及加密回执。PostgreSQL 回执写入约束失败后，身份和事件均回滚。见 [Owner 创建 Agent 与 Reviewer 回执](acceptance.md#owner-创建-agent-与-reviewer-回执)。
  - 单文件清单的计划、任务、依赖、项目事件以及原响应分片同事务。PostgreSQL 在回执头落库前注入失败，确认任务、计划、先前写入的分片及事件全部回滚。见 [单文件清单导入回执](acceptance.md#单文件清单导入回执)。
  - 项目创建、初始授权及创建事件与回执同事务。注册码摘要、签发事件及加密回执同事务。PostgreSQL 约束故障验证项目、授权、注册码及事件均一起回滚。见 [项目创建与注册码签发回执](acceptance.md#项目创建与注册码签发回执)。
  - Agent 整体停用将身份状态、适用的凭证撤销及派发取消、停用事件和回执一起提交。SQLite 注入回执故障复验在途 Runner 取消标记及凭证回滚，PostgreSQL 复验停用与事件回滚。见 [Agent 停用回执](acceptance.md#agent-停用回执)。
  - 模板变量或规则集引用、项目事件及请求回执同事务发布。PostgreSQL 注入回执故障时，原版本、绑定和事件游标保持。见 [项目规则配置回执](acceptance.md#项目规则配置回执)。
  - 规则委托、覆盖、项目事件和回执同事务发布。PostgreSQL 拒绝插入回执时保留原授权、原覆盖版本和项目事件。见 [规则委托和覆盖回执](acceptance.md#规则委托和覆盖回执)。
  - 规则集和草稿版本与回执同事务提交。委托写入包含项目事件。回执插入失败时，新增规则集或草稿版本回滚。见 [规则集创建和草稿回执](acceptance.md#规则集创建和草稿回执)。
  - 旧式规则版本或项目绑定和适用回执同事务提交。PostgreSQL 拒绝回执插入时保留原版本和固定策略。见 [旧式规则发布和绑定回执](acceptance.md#旧式规则发布和绑定回执)。
  - Runner 绑定或自动派发策略、适用项目审计与请求回执同事务。PostgreSQL 复验回执插入失败时配置、版本及事件全部回滚。见 [Runner 配置写入回执](acceptance.md#runner-配置写入回执)。
  - 图谱构建及当前目标变化、失败状态、适用审计与回执同事务。PostgreSQL 回执插入失败时回滚构建或失败更新，不发布事件。见 [图谱构建与失败回执](acceptance.md#图谱构建与失败回执)。
  - OpenSpec 暂存创建或冲突审核与项目事件和回执同事务。PostgreSQL 拒绝插入回执时，不创建暂存、不确认冲突，项目事件游标保持。见 [OpenSpec 暂存与冲突审核回执](acceptance.md#openspec-暂存与冲突审核回执)。
  - ScyllaDB 通过同一租户根发布任务、文档版本、事件及原发布结果。两个 Hub 并发提交相同预览时只发布一次。见 [ScyllaDB 分段导入验收](acceptance.md#scylladb-openspec-分段导入与跨库接写)。
  - ScyllaDB 单枚撤销的凭证状态和事件经同一根发布。已暂存的任务命令在根变化后重新核对凭证，拒绝写入。跨库转移保留原撤销时间。见 [ScyllaDB 独立凭证](acceptance.md#scylladb-独立凭证)。
  - ScyllaDB 将主凭证代次、旧代次截止时间、回执及项目审计写入同一根。续期在旧期限前完成提交，重新启用已禁用的身份时阻止旧凭证恢复。见 [ScyllaDB 主凭证生命周期](acceptance.md#scylladb-主凭证生命周期)。
  - SQLite 规则集发布在同一事务冻结可发布的草稿文件、保存请求回执并通知跟随发布的项目。项目事件写入失败时，发布及冻结版本一起回滚。见 [SQLite 规则发布与授权适配](acceptance.md#sqlite-规则发布与授权适配)。
  - SQLite 与 PostgreSQL 将旧文件版本删除、外部图谱回收批次和准备事件一起提交。图谱核对结束后提交最终回执及完成事件。备份和切换冻结等待未结算批次完成。见 [SQLite 组合知识清理回执与回迁](acceptance.md#sqlite-组合知识清理回执与回迁) 和 [PostgreSQL 组合知识清理续跑](acceptance.md#postgresql-组合知识清理续跑)。
  - MongoDB 组合清理以两个事务提交准备批次和最终回执，覆盖实际文件删除后的中断及备份、恢复拦截。见 [MongoDB 组合知识清理续跑](acceptance.md#mongodb-组合知识清理续跑)。
  - 带请求 ID 的分支清单发布同批写入清单、分支图谱目标变更、回执和项目事件。真实 PostgreSQL 拒绝回执写入时发布回滚。MongoDB 驱动模拟及 ScyllaDB 原子根与归档测试覆盖适配器。见 [分支清单发布回执与跨库重放](acceptance.md#分支清单发布回执与跨库重放)。
  - 带请求 ID 的首次仓库绑定与项目事件、回执一起提交，旧绑定的原 ID 可复用。见 [仓库绑定回执](acceptance.md#仓库绑定回执)。
  - 分支策略、完整授权表、项目审计事件及请求回执同批提交。授权回执使用独立的迁移批次名，已暂存的分支清单回执可继续保留。见 [分支授权回执与撤权复验](acceptance.md#分支授权回执与撤权复验)。
  - 带请求 ID 的图谱发布同批保存快照引用、构建状态、适用的当前指针、项目事件和回执。对象先落共享 BlobStore，提交失败留下的无引用对象由既有保留策略回收。见 [图谱发布回执与跨库重放](acceptance.md#图谱发布回执与跨库重放)。
- [x] 2.4 提取 SQLite 适配器及其查询、DDL、锁和配置。从 SQL 9 原样升级，保留当前桌面安装、启动和开放接口。见 [SQLite 任务写入与桌面升级验收](acceptance.md#sqlite-任务写入与桌面升级验收)。
  - WAL 连接、迁移账本、DDL 核对、任务看板和详情、计划、事件、文档目录、领单候选、到期回收、租约校验和续期、检查点、进度节流查询和待审批注册写入已进入 SQLite 适配器。SQL 9 兼容、真库双实例合同和 PostgreSQL 共用视图回归通过。其余协作、知识及凭证的领域 SQL 继续提取。见 [SQLite 任务与项目适配](acceptance.md#sqlite-任务与项目适配)。
  - 记忆搜索、历史查询和 FTS 重建进入 SQLite 适配器，保留同一授权事务及共享响应结构。见 [存储接口复验](acceptance.md#图谱对象存储与-sqlite-记忆检索)。
  - 审核写入、回写队列与回执查询进入 SQLite 适配器。SQL 9 的原审批记录升级后仍支持旧格式确认及跨实例回执重放。同机 CLI 实测只写回批准的复选框，双 Hub 七项合同通过。见 [SQLite 审核与回写适配](acceptance.md#sqlite-审核与回写适配)。
  - 项目授权、主凭证生命周期和独立凭证管理进入 SQLite 适配器。撤权审计写入失败后，另一连接看到原授权、凭证、分支权限和自动派发设置。重试只撤销目标项目的凭证，重新授权后旧凭证仍失效。见 [SQLite 项目授权与凭证适配](acceptance.md#sqlite-项目授权与凭证适配)。
  - 项目目录、Agent 首次签发和停用、邀请码、凭证观察、事务内权限和会话恢复查询进入 SQLite 适配器。双连接复验观察期内 `whoami` 经 WAL 返回，以及已认证请求在撤权后被拒绝。见 [SQLite 身份与活动读取适配](acceptance.md#sqlite-身份与活动读取适配)。
  - 文档版本、记忆版本和删除上界、记忆目录查询进入 SQLite 适配器。四类知识读取在并行写事务期间返回已提交的版本。复验回执重放、对象权限和计划发布。见 [SQLite 文档与记忆版本适配](acceptance.md#sqlite-文档与记忆版本适配)。
  - 计划预览、分段上传、发布与冲突处理进入 SQLite 适配器。已发布结果在另一连接持有写事务时可只读回放。发布回执写入故障时，计划、任务、文档和事件一并回滚。见 [SQLite 计划导入与发布适配](acceptance.md#sqlite-计划导入与发布适配)。
  - Runner 绑定、自动策略、预留、出站认领、结果和取消写入及派发视图进入 SQLite 适配器。手动派发恢复在另一实例写锁期间返回原派发。复验 SQL 21 升级、工作者认领过期、原运行回传和审核。见 [SQLite Runner 派发与回传适配](acceptance.md#sqlite-runner-派发与回传适配)。
  - 规则集草稿、历史发布、目录与渲染选层、项目和仓库绑定、覆盖、模板变量、委托及工作区同步回执进入 SQLite 适配器。保留 SQL 25/26 历史兼容及原委托授权规则。见 [SQLite 规则发布与授权适配](acceptance.md#sqlite-规则发布与授权适配)。
  - 仓库绑定、分支清单、分支授权、图谱构建与发布、历史快照查询及加密对象元数据进入 SQLite 适配器。复验写事务期间从 WAL 使用最后提交的授权，提交后切换分支可见性。见 [SQLite 仓库分支与图谱适配](acceptance.md#sqlite-仓库分支与图谱适配)。
  - 工作区文件冲突候选、审核、版本固定、保留清理、历史密文迁移及启动密钥校验进入 SQLite 适配器。两实例复验旧审核快照和删除计数异常回滚，保护历史版本及审计。见 [SQLite 工作区文件与知识清理适配](acceptance.md#sqlite-工作区文件与知识清理适配)。
  - 任务新增、更新、依赖与排序、租约释放及恢复、交接和归档回执、检查点、注册决议与备份对象 SQL 已进入适配器。独立安装的 Tauri 调试包从 SQL 9 启动并保留原账本和数据。
- [x] 2.5 建启动迁移账本、版本与 checksum 校验、就绪检查和安装/升级 Makefile 入口。演练空库、旧库、并发启动和迁移中断。见 [SQLite 验收](../../../docs/mantis/verification.md#mcp-能力发现与-sqlite-并发启动)。
- [x] 2.6 用现有任务、租约、审核、凭证、规则、记忆和 Runner 绑定执行 SQLite 新旧行为对照及备份恢复。见 [SQLite 的 SQL 9、SQL 20 恢复验收](../../../docs/mantis/verification.md#sqlite-双实例合同与备份恢复)。

## 3 MCP 工具、接入向导与凭证

- [x] 3.1 固定已发布工具、错误码和路由兼容。更新 Rust 和 TypeScript SDK 的版本化能力发现与新类型。见 [MCP 与 SDK 验收](../../../docs/mantis/verification.md#mcp-能力发现与-sqlite-并发启动)。
- [x] 3.2 MUI 增加项目、Agent、角色、作用域下的连接向导。输出 HTTP、stdio 模板和只读测试，片段引用环境变量。见 [真实 Chromium 与 stdio 代理验收](acceptance.md#mui-mcp-接入向导验收)。
  - PostgreSQL 团队项目页和接入向导已通过真实 Chromium 复验。以两实例连接同一 TLS 真库，覆盖只读身份、Reviewer 签发、配置生成和凭证撤销。见 [PostgreSQL 向导验收](acceptance.md#postgresql-mcp-身份与接入向导)。
- [x] 3.3 补齐项目、导入、任务操作、文档、规则、记忆和受权管理工具。提供 hub-start、hub-resume、只读资源及 Server instructions。
  - SQLite、PostgreSQL 使用同一套 MCP 管理工具。通过双实例实测项目创建、OpenSpec 预览发布、文档读回、stdio 会话资源和 Owner 授权。项目管理员、执行 Agent 和只读身份均无法使用 Owner 工具。见 [双库 MCP 管理与会话契约](acceptance.md#双库-mcp-管理与会话契约)。
  - HTTP 和 stdio 提供会话提示、规则和恢复资源、快照历史及项目管理工具。记忆读取、列表、导出、删除及备份文件工具已验收。规则集草稿、发布、读取和覆盖已通过授权测试。见 [会话和快照验收](acceptance.md#mcp-会话提示与快照历史)、[记忆验收](acceptance.md#记忆版本导出与软删除)及 [规则集验收](acceptance.md#规则集发布与托管区块)。
  - PostgreSQL 的 `whoami`、`hub-start`、`hub-resume` 与最新检查点资源已通过 HTTP 和实际 stdio。SQL 015 补齐快照历史查询。见 [PostgreSQL 会话验收](acceptance.md#postgresql-mcp-身份与接入向导)及 [快照历史验收](acceptance.md#postgresql-sql-015-任务快照历史)。
  - PostgreSQL SQL 021 接通项目、变更、任务文档的加密写入、列表和版本读取。REST 与 MCP 使用和 SQLite 相同的文档入口。见 [文档权限与版本验收](acceptance.md#指定文档的版本与通道授权)。
  - PostgreSQL SQL 022 接通项目、任务和 Agent 私有记忆的写入、精确读取、历史及软删除。见 [记忆验收](acceptance.md#指定记忆的私有权限租约与版本)。
  - PostgreSQL 的记忆列表、授权全文子串搜索和 JSONL/Markdown 导出已接入 SQLite 同款 REST 与 MCP。双实例、两租户和单页字节上限另有验收。见 [团队记忆目录验收](acceptance.md#团队记忆目录搜索与导出)。
  - PostgreSQL SQL 023 在 REST、MCP 和 CLI 接通工作区备份与冲突审批。验证五类文件跨 Hub 同步、已删除文件恢复审批、Owner 专属导出及回执。见 [团队工作区文件验收](acceptance.md#postgresql-sql-023-工作区文件同步与冲突审批)。
  - PostgreSQL SQL 024 通过 REST、MCP 和 CLI 提供文件固定、预览清理和显式清理，已复验两实例并发保护和旧基准清理后的离线审批。见 [文件保留验收](acceptance.md#postgresql-sql-024-工作区文件版本保留)。
  - PostgreSQL 接通项目知识保留与图谱对象清理。REST、MCP 和 CLI 共同预览及执行，双 Hub 验证历史快照和引用保护。见 [图谱清理验收](acceptance.md#postgresql-图谱清理与备份协调)。
  - PostgreSQL SQL 025 接通持久检索、提交变更追赶与 Owner 原子重建，双实例及新进程复验版本、新旧密钥、私有隔离及撤权。见 [团队持久检索验收](acceptance.md#postgresql-sql-025-持久记忆检索与重建)。
  - PostgreSQL SQL 026 已通过 REST、MCP、CLI 交付规则集草稿、发布、版本选择和任务规则提醒。见 [团队规则验收](acceptance.md#postgresql-sql-026-团队规则发布与生效)。
  - PostgreSQL SQL 027 接入 Planner 的规则对象和通道授权、撤销与主凭证轮换。项目模板变量、项目和仓库覆盖支持版本冲突检测。见 [团队规则委托验收](acceptance.md#postgresql-sql-027-规则委托与覆盖)。
  - PostgreSQL SQL 028 接入工作区规则同步回执与团队 MUI 规则管理。REST、MCP 和 CLI 共用文件摘要及回执，确认在同一事务校验规则当前版本。见 [团队工作区规则验收](acceptance.md#postgresql-sql-028-团队规则工作区回执)。

- [x] 3.4 拆分 Agent、Token 和授权。迁移旧凭证权限。增加资源、动作、项目、通道、多个 Token、有效期与使用记录。
  - SQL 30 已支持按规则对象和通道的委托、撤销与轮换。SQLite SQL 038 将凭证摘要、到期和撤销状态按 Agent 和代次独立保存。
  - SQLite SQL 039 与 PostgreSQL SQL 017 已验收同一 Agent 的独立签发、元数据分页、最近身份活动和单 Token 撤销。CLI、MUI、TypeScript SDK 与 Rust SDK 接通。旧轮换只处理主凭证链。见 [独立凭证验收](acceptance.md#agent-独立凭证验收)。
  - SQLite SQL 040 与 PostgreSQL SQL 018 验收每个独立 Token 的 REST、MCP 或双通道权限。MCP 专用 Token 可经 stdio 领单及自动续租。见 [通道验收](acceptance.md#token-通道与-stdio-续租验收)。
  - SQLite SQL 041 与 PostgreSQL SQL 019 支持同一 Agent 拥有多个项目角色。独立 Token 固定到一个项目。双 Hub 验证实际审核、跨项目拒绝、撤销后断流、其他项目继续工作。管理台、CLI 和 SDK 接通项目授权。见 [多项目授权验收](acceptance.md#agent-多项目授权验收)。
  - SQLite SQL 042 与 PostgreSQL SQL 020 支持在独立 Token 上固定资源、动作和通道。已接入指定任务的读取、编辑、领单、续租、笔记、快照、恢复、释放、交接和单项审核。MUI 可以为每个任务动作选择通道。交接携带检查点需同一通道两项授权，自动续领需项目级执行凭证。见 [任务权限闭环](acceptance.md#指定任务的生命周期授权)。
  - SQLite 与 PostgreSQL 支持按文档、动作、通道授权，读取可以固定到一个明确版本。任务文档写入复核原租约。CLI、TypeScript 和 Rust SDK 已接通。见 [文档权限验收](acceptance.md#指定文档的版本与通道授权)。
  - SQLite 与 PostgreSQL 支持指定逻辑记忆键、读写删除与双通道授权，也可只读单一版本。双 Hub 验证 Agent 私有边界、任务租约、软删除及撤销。见 [记忆授权验收](acceptance.md#指定记忆的私有权限租约与版本)。
  - 管理台可在同一 Token 组合任务、文档、记忆的地址、版本、动作和通道。SQLite 和 PostgreSQL 的 Chromium、REST 与 MCP 验收通过。TypeScript 与 Rust 接入精确读取和删除重放。见 [MUI 文档与记忆精确授权](acceptance.md#mui-文档与记忆精确授权)。
- [x] 3.5 实现工具发现过滤、调用时授权、写入提交栅栏和流撤销，不同通道的访问请求分别验收。
  - SQLite 的项目、看板、事件和执行查询在同一读取快照内使用当前凭证。双库验证在途 REST、MCP 与数据库提交栅栏，撤销关闭 SSE。真实 stdio 会话中的缓存发现与调用均失效。SQLite 的规则对象委托继续验证 REST 与 MCP 隔离。见 [跨通道授权验收](acceptance.md#hub-跨通道授权与在途撤销)。
- [x] 3.6 实现一次性注册码、待批准与单次领取凭证。复用注册主体 ID，并审计拒绝、批准和过期。复验待批准事件到达已订阅的桌面项目。
  - SQLite SQL 37 通过跨 Hub 竞态、旧码兼容、到期审计和真实桌面项目的待批准通知。PostgreSQL SQL 016 通过真库双 Hub 并发兑换、审批和领证，验证授权、租户隔离、后台过期、REST/MCP 身份和 MUI、CLI。见 [SQLite 验收](acceptance.md#sqlite-sql-37-agent-注册审批)及 [PostgreSQL 验收](acceptance.md#postgresql-sql-016-agent-注册审批)。
- [x] 3.7 实现宽限轮换、立即撤销、续期、禁用、限流、部署安全和日志脱敏。复验旧凭证和 in-flight 竞态。
  - PostgreSQL SQL 016 与 SQLite SQL 038 已验收立即及宽限轮换、续期、全量撤销、禁用、在途命令栅栏和项目审计。见 [SQLite 凭证验收](acceptance.md#sqlite-sql-038-agent-凭证轮换与续期) · [PostgreSQL 凭证验收](acceptance.md#postgresql-agent-凭证轮换与续期)。
  - 两库 Hub 进程均已验证 Token、连接 IP 和租户配额、REST/MCP 共享限流、独立 SSE 并发、来源校验、TLS、正文上限及日志脱敏。多副本部署的合计上限由统一入口或实例配额分摊控制。见 [入口安全验收](acceptance.md#hub-入口配额与部署安全)。
- [ ] 3.8 用 Codex、Claude Code、Cursor 验证对应版本的 HTTP/stdio 配置与工作区访问。记录正负权限样例和工具列表。
  - Codex 与 Claude Code 的两种传输、工具调用及跨项目拒绝通过。Cursor CLI 的两种传输发现、工作区隔离及错误 Token 拒绝通过。Cursor 对话级调用待以已登录客户端复验。见 [真实客户端验收](acceptance.md#原生-mcp-客户端与错误响应)。
  - 复核已安装的 Cursor CLI `2026.12.02-5c6ebdc`，当前账号仍未登录。

## 4 规划、协作、实时 UI 与知识

- [x] 4.1 增加仓库绑定、一条命令导入、OpenSpec 多文件预览、分段暂存、指纹/版本应用、重复导入与人工冲突处理。记录自然键和导入历史。见 [实际 CLI 验收](../../../docs/mantis/verification.md#openspec-完整变更导入)。
- [x] 4.2 完成建单、批量建单、依赖增删、环检测、优先级和版本化更新，并实现 todo/blocked 的受权控制。见 [手工任务与依赖验收](../../../docs/mantis/verification.md#手工任务与依赖编辑)。
- [x] 4.3 完成条件领取、指定领取、自动回收、心跳和隐式续租，按项目的依赖门槛复验候选顺序。见 [租约与恢复验收](../../../docs/mantis/verification.md#租约代次进度与会话恢复)。
- [x] 4.4 扩展 whoami、任务接力上下文与 resume_task。覆盖掉线、快照、原 Agent 恢复、老代次拒绝和人工释放。见 [租约与恢复验收](../../../docs/mantis/verification.md#租约代次进度与会话恢复)。
- [x] 4.5 完成事务性交接、claim_next、异步审核、批量审核、受权人工 Reviewer、打回优先及下游通知。见 [审核与回写验收](../../../docs/mantis/verification.md#独立审核与回写确认)。
- [x] 4.6 完成 tasks.md 写回差异、原子本地写、确认回执、重复提交和文件改动冲突。保护 CRLF 和其它行。复验源仓库、路径及导入指纹。见 [仓库来源与分支清单验收](../../../docs/mantis/verification.md#仓库来源与分支清单)。
- [x] 4.7 完成 Runner outbox 启动和对账。覆盖超时后迟到结果、失败、取消和审后关联。 见 [Runner 出站与对账验收](../../../docs/mantis/verification.md#runner-事务出站与恢复)。
- [x] 4.8 完成 SSE、提交顺序游标、快照水位、断线重连、恢复轮询与可见范围。测试两实例的写入与订阅。 见 [双实例与浏览器验收](acceptance.md#项目实时同步与事务回写验收)。
- [x] 4.9 补 MUI 看板、任务分组和依赖、排序、键盘、时间线、Presence、审核队列及审计。复用 Mantis 绿与现有皮肤。 见 [真实看板和审核角色验收](acceptance.md#mui-看板与审核验收)。
- [x] 4.10 补 Tauri 本地与团队配置、系统凭证、通知去重、托盘和离线提示。复验无 Docker 的本地安装。
  - SQLite SQL 37 签名应用包仅在系统 PATH 下启动，复验钥匙串迁移、原生托盘、订阅去重和退订。Chromium 已验收离线只读和恢复。macOS `usernoted` 验证三条系统横幅。见 [桌面凭证和离线验收](acceptance.md#桌面凭证和离线验收)及 [桌面托盘与通知验收](acceptance.md#桌面托盘与通知验收)。
- [x] 4.11 完成多层规则、固定版本与跟随、渲染、授权草稿、发布、托管区块和三端 diff。
  - 已验收多层规则、严格渲染、任务标签、三端文件清单及 diff、工作区回执和规则变更提醒。MUI 规则管理台通过三身份实测。桌面包在隔离 SQLite 环境启动，规则配置重启后仍在。客户端实际加载由 3.8 跟踪。见 [MUI 规则管理验收](acceptance.md#mui-规则管理验收)、[同步回执](acceptance.md#工作区规则同步回执)及 [授权和提醒验收](acceptance.md#planner-规则授权与会话提醒)。
- [x] 4.12 完成记忆与文档版本、跨机备份/同步/恢复、冲突审批、自动监听和可靠重试。见 [SQL 31 双机和冲突验收](acceptance.md#sql-31-工作区记忆同步与冲突审批)。
- [x] 4.13 完成正文与 Blob 加密、检索权限和索引重建。复验内容脱敏、路径限制、访问撤回和数据清理。
  - [SQL 32](acceptance.md#sql-32-文档和-openspec-原文保护) 验证文档和导入原文加密与密钥轮换。[SQL 33](acceptance.md#sql-33-记忆正文与冲突候选保护) 验证记忆和冲突候选加密、查询与撤权。[SQL 34](acceptance.md#sql-34-图谱-blob-加密与备份恢复) 验证分支图谱加密与备份恢复。[SQL 35–36](acceptance.md#sql-3536-检索重建与保留清理) 验证跨实例追赶、重建和保留清理。
- [x] 4.14 为可在项目内共享分支元数据的绑定仓库同步完整分支清单，识别远端默认分支、head、删除、重命名及 force-push。验证本地分支推送后在下一轮同步进入共享清单。通过 CLI、REST 和 MCP 验证作用域、同步失败和版本冲突。见 [分支和代码图谱验收](acceptance.md#分支和代码图谱验收)。
- [x] 4.15 接入提交级代码图谱构建和发布，验证 CodeGraph 适配器、干净检出、主分支全量索引、快照去重、按需构建与晚到结果保护。业务 SQLite 保存元数据，图谱内容走独立 BlobStore。见 [含真实 man/main 的验收](../../../docs/mantis/verification.md#按提交构建与发布代码图谱)。
- [x] 4.16 通过 MCP 发现项目仓库，按分支、精确提交或默认分支基线查询图谱与状态。按 ref 过滤分支。用两条有实际代码差异的 Git 分支验证符号与调用关系、开发分支尚无索引时读总图、主分支推进后独立查询两分支与原提交、查询版本标记和越权拒绝。见 [图谱验收](../../../docs/mantis/verification.md#按提交构建与发布代码图谱)。

## 5 PostgreSQL 团队后端

- [x] 5.1 实现数据库初始化、独立 DDL、迁移锁与事务外阶段审计。适配 TLS、连接池和多 Hub 实例。
  - PostgreSQL 16.15 在 TLS `verify-full` 下验证双实例从空库迁移至 SQL 041、历史账本、SQL 002 事务外阶段恢复，以及新旧版本约束差异。实际 `serve` 的 `auto` 与 `audit` 都会因约束漂移拒绝启动并保留账本。见 [PostgreSQL 初始化与启动审计](acceptance.md#postgresql-初始化与启动审计)。
  - SQL 011 完成分支清单和 ref 授权。SQL 012 完成图谱构建、加密 Blob 发布、分支指针及三种 MCP 查询。用真实 CodeGraph 和双 Hub 验证主分支推进、分支隔离、历史提交查询和撤权。跨主机的共享存储部署继续随 5.4、5.5、8.5 验证。见 [PostgreSQL 分支与图谱验收](acceptance.md#postgresql-sql-012-提交级代码图谱)。
  - SQL 015 完成检查点版本回填、历史主键和触发器审计。双 Hub 复验并发保存、回执重放、版本分页和故障回滚。见 [迁移与快照历史验收](acceptance.md#postgresql-sql-015-任务快照历史)。
  - SQL 016 增加租户隔离的邀请与登记表，验收上一版迁移账本、索引审计和运行时真库。见 [注册审批验收](acceptance.md#postgresql-sql-016-agent-注册审批)。
  - SQL 021 增加普通文档作用域、精确修订主键及租户复合外键。已用升级前的加密 OpenSpec 修订验证回读，并验证缺失任务外键时启动审计拒绝。见 [文档与升级验收](acceptance.md#指定文档的版本与通道授权)。
  - SQL 022 增加加密记忆修订、逻辑坐标与版本约束及软删除标记。真库验证旧账本留存、启动审计和正文加密。见 [记忆与升级验收](acceptance.md#指定记忆的私有权限租约与版本)。
  - SQL 023 增加文件作用域和版本约束、加密冲突、三个修订外键与待审索引。保留 SQL 022 账本及密文，缺失观察版本外键时启动审计拒绝。见 [迁移与工作区文件验收](acceptance.md#postgresql-sql-023-工作区文件同步与冲突审批)。
  - SQL 024 增加精确文件固定引用、可缺失的旧基准绑定和冲突索引。真库保留 SQL 023 待审候选及账本，启动审计拒绝缺失的固定版本外键。见 [文件保留与升级验收](acceptance.md#postgresql-sql-024-工作区文件版本保留)。
  - SQL 025 增加变更 outbox、摘要投影、级联修订引用及 GIN 索引。迁移保留 SQL 024 账本并初始化已有可见记忆，启动审计拒绝缺失的变更捕获。见 [持久检索与升级验收](acceptance.md#postgresql-sql-025-持久记忆检索与重建)。
  - SQL 026 增加不可变规则草稿和发布清单、复合外键及跟随项目索引。迁移保留 SQL 025 账本，启动审计拒绝缺失的固定发布外键。见 [规则迁移验收](acceptance.md#postgresql-sql-026-团队规则发布与生效)。
  - SQL 027 增加主凭证和规则对象的复合外键、项目变量及仓库覆盖。真库升级保留 SQL 026 发布固定项和历史账本。见 [规则委托迁移验收](acceptance.md#postgresql-sql-027-规则委托与覆盖)。
  - SQL 028 增加工作区安装回执、租户复合外键及最近记录索引。真库升级保留 SQL 027 账本，启动审计拒绝缺少按报告者读取所需索引。见 [规则回执迁移验收](acceptance.md#postgresql-sql-028-团队规则工作区回执)。
  - SQL 030 增加导入笔记、原审核回执及笔记时间线。启动审计核对复合主外键、视图和暂存栅栏。见 [任务历史迁移验收](acceptance.md#postgresql-sql-030-跨库任务历史与审核回执)。
  - SQL 031 增加已结算 SQLite Runner 历史的约束与审计。原生派发继续要求非空派发键、正租约代次和适用的自动策略版本。见 [Runner 历史迁移验收](acceptance.md#postgresql-sql-031-跨库-runner-历史与绑定)。
  - SQL 032 增加普通任务命令历史回执与复合项目外键。启动审计核对回执键与暂存栅栏。见 [任务回执迁移验收](acceptance.md#postgresql-sql-032-跨库任务命令回执)。
  - SQL 033 增加领单密文及交接回执，启动审计核对复合键、Agent 和任务引用及暂存栅栏。见 [领单和交接迁移验收](acceptance.md#postgresql-sql-033-跨库领单与交接回执)。
- [x] 5.2 实现候选索引、条件锁与有限重试、权限/依赖栅栏、项目提交游标及有界回收。
  - PostgreSQL 领单与回收已接入类型化存储合同。SQL 003、双池竞争、撤权与依赖锁等待、失败回滚、有限重试、租约代次及加密回执通过真库复验。任务写入共用项目事务和 Runner 占用模型。见 [当前验收](acceptance.md#postgresql-领单与租约回收)。
  - SQL 004 与续租、检查点、同 Agent 恢复和提交审核交接通过双池存储验收。见 [接力与交接验收](acceptance.md#postgresql-续租接力与审核交接)。
  - SQL 005 的独立审核、批量审批、驳回返工和 tasks.md 回写通过真库验证。回写 REST、MCP 和 CLI 已接通，实际 Git 工作区验证预览、冲突、写入及跨实例确认回执。见 [审核与回写验收](acceptance.md#postgresql-审批与工作区回写)。
  - SQL 006 的 REST 和 MCP 启动入口通过真库验收，包括并发领单、原回执重放、跨实例恢复、旧租约拒绝、独立审核和租户隔离。见 [任务运行时验收](acceptance.md#postgresql-sql-006-任务运行时)。
  - SQL 007 完成仓库绑定和单文件清单导入。CLI 从 Git 工作区真实导入后，跨实例领单、审批、回写及重导入。保留历史任务状态和依赖，拒绝异源、改正文、变更依赖与漏条目。见 [计划导入验收](acceptance.md#postgresql-sql-007-清单导入与回写)。
  - SQL 008 完成加密分段暂存和多文件预览，REST、MCP 与 CLI 可跨实例查询同一版本。预览以回滚事务复用计划和依赖校验。见 [分段预览验收](acceptance.md#postgresql-sql-008-加密分段预览)。
  - SQL 009 完成多文件显式应用、计划文档发布、应用回执、导入历史及冲突确认。过期预览隔离，文档写失败回滚任务和事件，跨实例同键重放保留原回执。Runner 正常入口继续跟踪。见 [显式应用验收](acceptance.md#postgresql-sql-009-多文件发布)。
  - SQL 010 完成 Runner 绑定版本、任务占用、待派发队列及受管派单服务。真实 Runner 复验断回执后后台按原键找回唯一运行、成功提交独立审核并回写 `tasks.md`、失败进入阻塞、撤权后迟到结果仅保留证据。见 [Runner 真机验收](acceptance.md#postgresql-真实-runner-派发与断回执恢复)。
  - SQL 013 增加 Owner 取消、核对、释放和重派。取消意图跨重启，平台确认终态后按任务尝试和租约代次核对写入。见 [Runner 控制验收](acceptance.md#postgresql-sql-013-runner-取消释放与重派)。
  - SQL 014 接通 PostgreSQL 自动选单。真实双 Hub 与 Runner 验证离线保留待领任务、同项目单次派发、停用后用原键恢复和独立审核。真库验证策略或 Runner 绑定版本变化拒绝过时授权。见 [自动选单验收](acceptance.md#postgresql-sql-014-runner-自动选单)。
  - PostgreSQL 项目快照、REST 游标分页、SSE 跨实例补读和开放连接撤权已通过真库验收。另验收 Owner 审计、项目及租户隔离。见 [项目事件流验收](acceptance.md#postgresql-项目快照与事件流)。
  - 原子批量建单通过 REST 和 MCP 验收。支持批内前向引用、项目内依赖、成环拒绝、事务中断后重试及旧版单任务回执回放。见 [批量建单验收](acceptance.md#postgresql-批量建单与共用存储合同)。
  - 任务编辑、依赖增删和同组排序沿用 SQL 014，双 Hub 真库通过并发版本冲突、跨 REST/MCP 回执、依赖约束领单和 OpenSpec 重导入复验。真实 Runner 验证任务编辑无法绕过重派核对。见 [任务编辑验收](acceptance.md#postgresql-任务编辑依赖与排序)。
  - 活跃 Agent 的任务笔记与续租一起提交。双 Hub 验证主动及强制释放、拒绝旧租约与恢复凭据、保留接手上下文、Runner 占用保护和逐项批量审核。见 [释放、续租笔记及批量审核](acceptance.md#postgresql-释放续租笔记与批量审核)。
- [x] 5.3 用真库运行全部合同，并注入锁冲突、取消、事务中断、并发迁移与旧 Token 写入。PostgreSQL 16.15 在单主机双 Hub 拓扑通过共用存储黑盒 5 组，0 失败、0 跳过。原生真库夹具和 HTTP 再验证故障注入。见 [共用存储合同与故障矩阵](acceptance.md#postgresql-批量建单与共用存储合同)。
- [x] 5.4 演练 SQLite 向 PostgreSQL 转换、未决任务及凭证保留、目标独占写入和往返恢复。
  - SQLite SQL 043 已验收源库冻结、旧 Hub 写入栅栏、待审任务与原凭证只读检查、带冻结代次的 WAL 快照和切换前取消。见 [切换前源库验收](acceptance.md#sqlite-sql-043-跨库切换前的源库冻结)。
  - PostgreSQL SQL 029 已实现流式暂存首批项目、任务、凭证、事件及待回写项。真库验证同源并发重放、失败全回滚和暂存后拒绝写入。待转换关系保留在报告，完整数据、目标启用和反向恢复继续跟踪。见 [PostgreSQL 暂存验收](acceptance.md#postgresql-sql-029-跨库暂存与写入栅栏)。
  - PostgreSQL SQL 030 已验证补齐笔记、全部检查点版本及原审核回执。新目标和已执行 SQL 029 暂存的目标均通过同源重试、原请求重放及变参冲突检查。密封知识、Runner 关联、其他命令回执、目标启用和反向恢复继续跟踪。见 [任务历史迁移验收](acceptance.md#postgresql-sql-030-跨库任务历史与审核回执)。
  - PostgreSQL SQL 031 补齐 Runner 绑定、自动派发策略及已结算运行。保持绑定版本、原运行链接和证据。原 Agent 可重放原终态请求，目标不会生成新的执行占用或出站记录。未清理执行占用与剩余业务映射随本项继续跟踪。见 [Runner 历史迁移验收](acceptance.md#postgresql-sql-031-跨库-runner-历史与绑定)。
  - PostgreSQL SQL 032 已暂存单项与批量建单、编辑、排序、依赖添加与移除、释放回执。真库按原请求返回原结果，改参返回 409，旧版建单表的历史记录同时保存。领单及交接的租约回执、密封知识、独占接写与反向恢复继续跟踪。见 [任务回执迁移验收](acceptance.md#postgresql-sql-032-跨库任务命令回执)。
  - PostgreSQL SQL 033 已暂存密封领单及交接回执。复验空结果、失效租约、旧格式明文续领剥离及变参冲突。独立可写真库的双连接池并发复验未完成续领只分配一次。密封知识、独占接写和反向恢复继续跟踪。见 [领单和交接迁移验收](acceptance.md#postgresql-sql-033-跨库领单与交接回执)。
  - 项目、计划和任务作用域的普通文档已支持按原修订重封和补录。迁移使用独立的源、目标密钥，写入失败回滚文档与目标密钥标签。待转换的计划候选、记忆、图谱及完整接写由本项继续跟踪。见 [文档跨库验收](acceptance.md#跨库密封文档与修订)。
  - 已暂存分支清单、ref 授权、构建和图谱指针，按原快照 ID 重封图谱对象。复验默认分支、功能分支、历史提交及授权隔离。已知回滚清理本批对象，目标暂存重试校验对象摘要。见 [分支与图谱跨库验收](acceptance.md#跨库分支权限与代码图谱)。
  - 已暂存计划版本、候选、分段文件和冲突记录。独立可写副本重放原发布回执，保留已链接候选，补传缺失文件后继续发布到版本 3。源与目标的正式接写仍待验收。见 [计划暂存跨库验收](acceptance.md#跨库计划候选与分段暂存)。
  - 已暂存项目、任务、Agent 私有和工作区文件记忆。保留原版本、软删标记、文件固定和待审候选，并用目标密钥重建检索。独立可写副本验证原文件冲突可继续审批。见 [记忆跨库验收](acceptance.md#跨库记忆版本与文件冲突)。
  - 已暂存原记忆删除、文件同步及冲突审批回执。保留 SQLite Owner 身份坐标，目标启用时才配置凭证。新目标和旧暂存目标均实测原回执、参数冲突、当前权限和事件游标。见 [记忆命令回执跨库验收](acceptance.md#跨库记忆命令回执)。
  - 已暂存 `tasks.md` 的原确认和冲突回执，保留变更、确认 ID、原文件摘要及行号。独立可写副本用 CLI 处理原待回写项，并回读历史冲突。见 [回写确认跨库验收](acceptance.md#跨库回写确认与冲突)。
  - 已暂存版本化规则集、草稿与发布、项目和仓库绑定、覆盖、委托及工作区同步状态。REST 与 MCP 复验原规则和摘要，可写副本重放发布及同步回执并继续原草稿。见 [规则集跨库验收](acceptance.md#跨库规则集发布与工作区同步)。
  - SQL 034 已暂存旧式规则历史和绑定。REST 与 MCP 核对固定版本、追踪最新版、优先级与新版规则集的混合输出。独立可写副本验证并发续发、重新绑定及租户隔离。见 [旧式规则跨库验收](acceptance.md#postgresql-sql-034-跨库旧式规则)。
  - 已暂存 Agent 登记、邀请码及历史租约恢复记录。独立可写副本验收原待审登记继续审批并只领证一次，原邀请码分别保留可兑与已兑状态。旧恢复凭证在任务重新领单后仍返回 `LEASE_LOST`。见 [登记及续租凭证跨库验收](acceptance.md#跨库-agent-登记与租约恢复凭证)。
  - 已验收源 SQLite 密钥标签与加密正文、图谱覆盖，以及目标按项目核对正文、图谱和记忆搜索键。新目标与旧暂存目标均拒绝错误源密钥、不完整目标账本和损坏搜索标签。旧报告可结算源端密钥元数据，正式接写与反向恢复继续跟踪。见 [密钥账本验收](acceptance.md#跨库内容密钥账本核验)。
  - SQLite SQL 044 与 PostgreSQL SQL 035 已通过原源库封存验收。显式绑定源摘要、冻结代次及唯一目标 ID。恢复副本无法取消原冻结或封存。原目标可重试封存，第二目标及旧写入路径均被拒。目标正式接写和反向恢复继续跟踪。见 [原源库封存验收](acceptance.md#sqlite-sql-044-与-postgresql-sql-035-源库封存)。
  - PostgreSQL SQL 036 已实测源封存后的目标接写。故障注入时回执、栅栏与 Owner 整体回滚。正式服务接受原 Agent，原审核、规划、记忆、规则、租约和 `tasks.md` 在真实接写库复验。原 SQLite 继续只读。反向迁移和接写后回退仍按 5.4、8.5 跟踪。见 [接写验收](acceptance.md#postgresql-sql-036-目标接写)。
  - PostgreSQL SQL 037 已验收接写后的返回冻结与一致快照。冻结拒绝活跃租约和占用，锁与回执一并提交。真实只读副本保留接写后批准的原任务、待回写项、两代 Agent 和图谱。原库可按新代次取消。见 [返回冻结验收](acceptance.md#postgresql-sql-037-返回冻结与一致快照)。
  - SQLite SQL 045 增加返回暂存，覆盖任务、审核、凭证、事件和回写核心数据。待转换关系按表计数。见 [反向暂存验收](acceptance.md#sqlite-sql-045-postgresql-反向暂存)。
  - 加密文档、计划候选、分段暂存、原发布回执与冲突历史已补齐反向映射。验证源密文和分段摘要，目标用独立密钥重封。SQLite 可回读旧版本和 PostgreSQL 接写后新增版本。见 [文档与计划反向迁移](acceptance.md#文档与计划反向迁移)。
  - 分支图谱已补齐反向映射。保留默认分支、开发分支、历史提交和在建指针，复用原权限。快照对象经核验、重封，和 SQLite 数据库一起发布。见 [分支图谱反向迁移](acceptance.md#分支图谱反向迁移)。
  - 记忆历史、软删除、文件冲突、固定版本和三类请求回执已补齐反向映射。SQLite 真库按原权限回读，并从目标数据重建搜索。见 [记忆与检索反向迁移](acceptance.md#记忆与检索反向迁移)。
  - SQLite SQL 046、047 保留规则草稿摘要、规则集发布、委托权限、已结算 Runner 运行和派发策略版本。隔离副本继续发布原草稿，转回 PostgreSQL 核对原生运行指纹及时间精度。见 [规则与 Runner 历史验收](acceptance.md#规则与-runner-历史反向迁移)。
  - 编辑、排序、依赖增删、释放和原 SQLite 审批回执已验证往返。真库核对历史响应、当前授权、改参拒绝和事件游标。见 [任务命令回执反向迁移](acceptance.md#任务命令回执反向迁移)。
  - SQLite SQL 048 保存原生 PostgreSQL 审批回执。单项与批量重放通过，核对当前授权、原提交代次和待回写状态。再次转出核对源指纹及响应字节。见 [原生审批反向迁移](acceptance.md#postgresql-原生审批反向迁移)。
  - 原 SQLite 的单项、批量及旧表建单回执均已验证往返。原请求继续返回当时的任务 ID 和依赖状态。见 [历史建单反向迁移](acceptance.md#历史建单回执反向迁移)。
  - SQLite SQL 049 复验 PostgreSQL 原生单项与批量建单，返回原任务 ID 和批次顺序，适配原单项规范化指纹。SQL 048 审批归档升级后仍可重放。见 [原生建单反向迁移](acceptance.md#postgresql-原生建单反向迁移)。
  - 领取次数和提交代次不同的任务可继续处理回写。CLI 实际勾选 `tasks.md`，退审重提后两项计数各自演进，并再次转出核对。见 [提交代次与回写](acceptance.md#提交代次与回写反向迁移)。
  - SQLite SQL 050 复验历史及 PostgreSQL 原生领单回执，保留空结果、凭证绑定与旧租约失效状态。历史交接及并发续领也通过往返复验。见 [领单与历史交接反向迁移](acceptance.md#领单与历史交接反向迁移)。
  - SQLite SQL 051 完成原生交接和 PostgreSQL 已结算的历史续领。中断的续领可在 SQLite 并发重试并只分配一次。往返核对原生交接与续领的指纹和密文。见 [原生交接与续领反向迁移](acceptance.md#postgresql-原生交接与续领反向迁移)。
  - 从隔离 SQLite 副本再次转出，待转换计数为零。第二个 PostgreSQL 目标经 CLI 封存与激活，验证原生、历史和 SQLite 补发续领的重放。见 [原生交接与续领反向迁移](acceptance.md#postgresql-原生交接与续领反向迁移)。
  - SQLite SQL 052 核对源 Owner 与密钥账本。真库夹具的待转换清单清零。暂存库验证原 Owner，并在复用和启动时校验目标业务行与数据库栅栏。见 [返回暂存权限与完整性](acceptance.md#返回暂存权限与完整性)。
  - PostgreSQL SQL 038 封存只绑定一个 SQLite SQL 053 目标。真库验证原库禁止取消、重复激活返回同一回执、激活失败回滚。实际接写后完成领单、过期接力、审核、`tasks.md` 回写及 SQLite 同路径备份恢复。见 [PostgreSQL 封存与 SQLite 独占接写](acceptance.md#postgresql-封存与-sqlite-独占接写)。
- [ ] 5.5 记录安装配置、升级与备份。通过声明的团队拓扑和目标负载后标记受支持。
  - 两台真实 Hub 主机已使用同一 PostgreSQL TLS 真库完成每轮 1,280 次写入。局域网直连写入 p95 为 950.3–986.5 ms，远端看板为 1,612–1,629 ms，团队容量门槛尚未通过。记录 SSH 隧道、局域网直连和同机构建对照。见 [跨主机测量](acceptance.md#postgresql-跨主机容量复验)。
  - PostgreSQL 执行 Agent 入口鉴权从 5 条语句降至 1 条，任务详情的驱动调用从 10 次降至 7 次。撤权栅栏通过真库回归。改动后直连跨主机写入 p95 为 983.3 ms，仍待容量优化。见 [数据库往返与复测](acceptance.md#postgresql-入口鉴权与任务详情往返)。
  - PostgreSQL 普通心跳的数据库驱动操作由 6 次降至 5 次。锁等待后使用新快照校验租约，过期请求不更新租约或在线状态。同机容量复验见 [普通心跳批次与同机容量](acceptance.md#postgresql-普通心跳批次与同机容量)。第二台主机在 SSH 握手阶段断开，本轮跨主机容量未取得新证据。
  - 原生备份与隔离恢复已接入 CLI 和 Makefile。恢复前验证归档、图谱文件及单独提供的密钥。恢复事务校验迁移账本和引用。生产拓扑及容量门禁继续跟踪。见 [PostgreSQL 备份与恢复](acceptance.md#postgresql-原生备份与隔离恢复)。
  - 安装包提供 PostgreSQL 权限脚本。普通数据库所有者负责升级和恢复，低权限 Hub 运行角色与只读备份角色分别通过 TLS 真库演练。见 [PostgreSQL 数据库角色与权限验收](acceptance.md#postgresql-数据库角色与权限验收)。

  - 图谱清理、读、发布与全库备份的并发协议通过双 Hub 真库验收。清理只处理无引用的过期对象，备份持锁覆盖图谱复制。见 [图谱清理验收](acceptance.md#postgresql-图谱清理与备份协调)。

## 6 MongoDB 适配器

第 6、7 节的真库验收排在最后一批。适配代码可提前实现和评审，先完成编译与无需数据库服务的单元测试，实施进度记在对应任务下。先验收 SQLite 与 PostgreSQL 的跨库闭环及其他 Hub 业务，再逐库执行真实实例连接、存储合同、拓扑故障、迁移往返和负载测试。正式勾选和支持清单以各自的真库验收记录为准。

- [ ] 6.1 验证副本集、驱动连接与拓扑探测。提供单节点副本集开发环境和生产等效故障夹具。
  - `db-probe` 已接入只读快照事务，离线复验 BSON 拓扑、连接参数、TLS 策略、脱敏和取消。仓库提供单成员及三成员选举夹具。见 [MongoDB 探测与夹具](acceptance.md#mongodb-拓扑探测与开发夹具)。
  - 真实 MongoDB 8.0.32 的单成员及同主机三成员副本集已验证拓扑、快照读取和写入。生产故障域及远程 TLS 继续验收。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
  - 原生 MongoDB 8.0.32 同机三成员启用强制 TLS 后，探测验证证书和快照事务，并拒绝明文、未受信 CA 和跳过校验。强制结束主节点后双 Hub 复验 7 项通过。见 [MongoDB TLS 主节点故障复验](acceptance.md#mongodb-tls-主节点故障复验)。
- [x] 6.2 实现集合、唯一索引、分页与提交模型。多文档事务维护相同业务事件、Token 栅栏和跨任务依赖。BSON 030 启动审计核对集合及唯一索引。切主后的双 Hub 合同核对 200 条分页上限、多项目游标、拒绝变更的事务边界和凭证栅栏。见 [MongoDB 领单索引与清单回写实测](acceptance.md#mongodb-领单索引与清单回写实测)。
  - 同机三成员 TLS 副本集切主后，复验真实领单查询、未批准的依赖和真实 CLI 回写。候选查询仅检查 1 个索引键和 1 条文档，回写确认断连后按原请求重试，只写入获批复选框，项目事件未重复。见 [MongoDB 领单索引与清单回写实测](acceptance.md#mongodb-领单索引与清单回写实测)。
  - 原生适配器已有任务集合、项目游标索引、分条回执、Owner/Agent 授权与 Agent 停用，以及批量建单和有界事件分页。离线核对事务、请求重放、撤权写入边界及复合键。其余业务与真库合同继续推进。见 [MongoDB 任务提交](acceptance.md#mongodb-任务提交与项目事件)。
  - 原生适配器接通指定领单、队列领单和有界租约回收。驱动模拟验证依赖、接力代次、重试上限、任务事件和加密回执。见 [MongoDB 领单与租约回收](acceptance.md#mongodb-领单与租约回收)。
  - 原生适配器接通续租与同 Agent 票据恢复。模拟验证进度节流、活动更新、旧代次拒绝、票据有效期、授权代次和凭证轮换。见 [MongoDB 续租与恢复票据](acceptance.md#mongodb-续租与恢复票据)。
  - 原生适配器接通检查点保存、最新版本读取及历史分页。驱动模拟核对租约、版本、事件、活动和回执同事务，以及项目读取隔离。见 [MongoDB 检查点与目录升级](acceptance.md#mongodb-检查点与目录升级)。
  - 原生适配器实现 `TaskLeases` 的交接与续领。驱动模拟核对待审修订、提交凭证来源、检查点、备注、事件、租约释放和资源权限。见 [MongoDB 交接与续领](acceptance.md#mongodb-交接与续领)。
  - 原生适配器接通单项与批量审核。模拟验证修订校验、自审拒绝、待回写登记、打回后返工优先权及下游提示。见 [MongoDB 审核与回写登记](acceptance.md#mongodb-审核与回写登记)。
  - 原生适配器新增仓库绑定、清单导入、待回写查询、确认和冲突回报。驱动模拟覆盖回写构造和冲突回报。见 [MongoDB 清单导入与回写确认](acceptance.md#mongodb-清单导入与回写确认)。
  - 原生适配器新增凭证认证、可见项目、任务详情与恢复上下文、项目快照以及 Agent 状态。见 [MongoDB 运行时身份与任务查询](acceptance.md#mongodb-运行时身份与任务查询)。
  - 原生适配器新增独立凭证签发、主凭证轮换与续期、凭证查询与撤回，以及带版本的项目授权。见 [MongoDB 凭证生命周期与项目撤权](acceptance.md#mongodb-凭证生命周期与项目撤权)。
  - 原生适配器新增释放、备注、版本化元数据编辑、依赖变更及重排。见 [MongoDB 任务操作与依赖覆盖](acceptance.md#mongodb-任务操作与依赖覆盖)。
  - 原生适配器新增手动 Runner 绑定、占用、outbox、结果对账和 Owner 控制。见 [MongoDB Runner 派发与占用保护](acceptance.md#mongodb-runner-派发与占用保护)。
  - 原生适配器接通自动派发策略、按项目游标发现候选和同事务预占。MongoDB TLS 切主后以真实终端 Runner 通过成功、断回执、失败、取消、撤权、创建前封存和双 Hub 自动派发共七项。见 [MongoDB 真实 Runner 回传与撤权](acceptance.md#mongodb-真实-runner-回传与撤权)。
  - 原生适配器接通仓库分支清单和分支权限。按预期版本提交完整观测，并按当前授权过滤分支和默认分支。见 [MongoDB 仓库分支清单与权限](acceptance.md#mongodb-仓库分支清单与权限)。
  - 跨项目撤权同时吊销该项目凭证和仓库分支授权。重新授予项目后须显式重新授权分支。同机三成员 TLS 主节点故障后的双 Hub 通过共享合同。见 [项目授权与分支撤权](acceptance.md#项目授权与分支撤权)。
  - 原生适配器接通图谱构建、快照发布、默认与指定分支状态及历史提交查询。真实副本集完成图谱往返及恢复。跨主机共享卷随 6.5 继续验收。见 [MongoDB 图谱迁移](acceptance.md#mongodb-代码图谱迁移)和[图谱回迁](acceptance.md#mongodb-回迁仓库图谱)。
  - 原生适配器接通直接邀请、待审注册、Owner 审批、凭证领取和批量过期。见 [MongoDB Agent 邀请与注册审批](acceptance.md#mongodb-agent-邀请与注册审批)。
  - 原生适配器接通分段暂存、文件验证、内联及分段预览和导入历史。见 [MongoDB OpenSpec 分段暂存与预览](acceptance.md#mongodb-openspec-分段暂存与预览)。
  - 原生适配器接通 Owner 显式应用、计划文档发布、版本查询与 Agent 持租约写入。见 [MongoDB OpenSpec 显式应用与文档版本](acceptance.md#mongodb-openspec-显式应用与文档版本)。
  - 原生适配器接通计划冲突登记、待审列表与 Owner 审阅。见 [MongoDB OpenSpec 计划冲突队列](acceptance.md#mongodb-openspec-计划冲突队列)。
  - 原生适配器接通普通记忆写入、指定版本和最新读取、同键历史与软删除。见 [MongoDB 加密记忆版本与软删除](acceptance.md#mongodb-加密记忆版本与软删除)。
  - 原生适配器接通跨键目录、HMAC 词元检索和 Owner 重建。见 [MongoDB 记忆目录与检索](acceptance.md#mongodb-记忆目录与检索)。
  - 原生适配器接通工作区文件版本同步、加密候选、待审分页、对比详情与 Owner 审批恢复。见 [MongoDB 工作区记忆同步与冲突审批](acceptance.md#mongodb-工作区记忆同步与冲突审批)。
  - 原生适配器接通工作区文件精确版本固定、取消固定、保留预览和受限删除。见 [MongoDB 文件版本固定与保留清理](acceptance.md#mongodb-文件版本固定与保留清理)。
  - 原生适配器接通图谱对象回收和工作区文件联合保留。预览只计数，实际回收保留所有快照引用，清理过龄孤立密文和中断暂存文件。见 [MongoDB 图谱对象回收与并发保护](acceptance.md#mongodb-图谱对象回收与并发保护)。
  - 原生适配器接通旧式规则发布、项目版本绑定、有效正文和不含正文的版本提示。见 [MongoDB 旧式规则版本与项目绑定](acceptance.md#mongodb-旧式规则版本与项目绑定)。
  - 原生适配器接通新版规则集创建、默认变量、不可变草稿版本和授权草稿摘要。见 [MongoDB 新版规则集草稿](acceptance.md#mongodb-新版规则集草稿)。
  - 原生适配器接通发布、Owner 历史版本读回、项目或仓库绑定和发布事件。见 [MongoDB 规则集发布与绑定](acceptance.md#mongodb-规则集发布与绑定)。
  - 原生适配器接通租户、项目和仓库规则目录、受限发布读取，以及包含旧式和新版规则的会话版本提示。见 [MongoDB 规则目录与发布权限](acceptance.md#mongodb-规则目录与发布权限)。
  - 原生适配器接通项目模板变量、范围覆盖及任务规则渲染输入。见 [MongoDB 项目规则与任务渲染输入](acceptance.md#mongodb-项目规则与任务渲染输入)。
  - 原生适配器接通 Planner 委托管理、按通道发现和指定草稿或覆盖编辑。见 [MongoDB Planner 规则委托](acceptance.md#mongodb-planner-规则委托)。
  - 原生适配器接通工作区规则确认、原请求重放、单工作区状态与项目总览。见 [MongoDB 工作区规则回执](acceptance.md#mongodb-工作区规则回执)。
  - 原生适配器接通权限过滤的规则管理视图。MongoDB 已接入团队 Hub 的 REST、MCP、租约回收、注册过期和 Runner 出站队列入口。HTTP 处理链使用驱动模拟验收，完整的真库合同由 6.5 跟踪。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
- [x] 6.3 实现 snapshot/majority、事务重试、未知提交对账及投影追赶。验证并发撤权和依赖变更。
  - MongoDB TLS 副本集通过 8 项真库用例。确认快照稳定、已提交与未提交的未知结果按原键对账、瞬时写入自动重试、撤权先于进行中写入、依赖版本竞争，以及过期检索投影回退、按权限过滤和重建。见 [MongoDB 事务对账与检索投影追赶](acceptance.md#mongodb-事务对账与检索投影追赶)。
  - 真实 Runner 复验撤权后的迟到结果继续保存证据，平台尚有清理工作时保持占用，Owner 在平台确认后释放。清单回写夹具另外验证双 Hub 的依赖门禁和确认提交后断连重放。见 [MongoDB 真实 Runner 回传与撤权](acceptance.md#mongodb-真实-runner-回传与撤权)。
  - 批量建单复用驱动事务重试，提交结果不明返回 `COMMIT_UNKNOWN`，原请求重试读取权威回执。离线复验回执写入失败触发中止及未知结果不返回未确认任务。见 [MongoDB 任务提交](acceptance.md#mongodb-任务提交与项目事件)。
  - 领单沿用 `snapshot` 和 `majority`。驱动模拟验证提交应答未知、原租约及原空结果重放、异参冲突、旧代次拒绝，以及项目写入栅栏后再次核对凭证期限。见 [MongoDB 领单与租约回收](acceptance.md#mongodb-领单与租约回收)。
  - 带键心跳及票据消费可在模拟未知提交后按原输入重放。回执写入失败时心跳事务中止，已失去授权的身份无法读取原回执。按命令扩展未知提交真库覆盖由 2.2 跟踪。见 [MongoDB 续租与恢复票据](acceptance.md#mongodb-续租与恢复票据)。
  - 交接回执和续领回执分两阶段提交。驱动模拟复验续领未知提交、未开始的续领补做、原结果重放和旧代次拒绝。见 [MongoDB 交接与续领](acceptance.md#mongodb-交接与续领)。
  - 审核驱动模拟覆盖原请求重放、异参冲突、回执写失败导致整体中止，以及未知提交返回 `COMMIT_UNKNOWN`。见 [MongoDB 审核与回写登记](acceptance.md#mongodb-审核与回写登记)。
  - 回写确认驱动模拟验证批量全项核对、过期来源拒绝、原确认键重放、异参冲突以及未知提交对账。见 [MongoDB 清单导入与回写确认](acceptance.md#mongodb-清单导入与回写确认)。
  - 驱动模拟核对查询授权栅栏与任务、依赖和项目游标同事务，以及过期租约与受限凭证的读取边界。见 [MongoDB 运行时身份与任务查询](acceptance.md#mongodb-运行时身份与任务查询)。
  - 凭证驱动模拟核对加密回执、未知提交、重放时有效性、轮换重叠上限和重新授权后旧代次保持失效。见 [MongoDB 凭证生命周期与项目撤权](acceptance.md#mongodb-凭证生命周期与项目撤权)。
  - 驱动模拟核对释放回执和租约隔离、备注与续租的原子性、依赖循环拒绝、手动覆盖的重导保留，以及重排时锚点版本冲突。见 [MongoDB 任务操作与依赖覆盖](acceptance.md#mongodb-任务操作与依赖覆盖)。
  - Runner 驱动模拟核对占用与派发原子发布、原键重放、过期出站租约、撤权迟到结果和手动释放保护。见 [MongoDB Runner 派发与占用保护](acceptance.md#mongodb-runner-派发与占用保护)。
  - 自动派发驱动模拟核对单项目待处理保护、绑定变更阻止启动、撤权拒绝预占及策略停用的版本与事件同事务。见 [MongoDB Runner 自动派发与策略核对](acceptance.md#mongodb-runner-自动派发与策略核对)。
  - 分支目录模拟核对陈旧观测拒绝、完整清单替换、跨项目授予拒绝、权限事件原子写入和撤权后隐藏分支。见 [MongoDB 仓库分支清单与权限](acceptance.md#mongodb-仓库分支清单与权限)。
  - 图谱驱动模拟结合真实本地加密对象复验迟到快照、默认分支状态、旧密钥核对和正文返回前撤权。见 [MongoDB 图谱发布与读取授权](acceptance.md#mongodb-图谱发布与读取授权)。
  - 注册模拟复验提交证明、同键决策、领取提交结果未知、原凭证重放、轮换后拒绝前代，以及过期候选重新核对。见 [MongoDB Agent 邀请与注册审批](acceptance.md#mongodb-agent-邀请与注册审批)。
  - 计划驱动模拟核对缺文件、摘要不符和过期版本拒绝，预览不变更任务，完成后按原 ID 重放。见 [MongoDB OpenSpec 分段暂存与预览](acceptance.md#mongodb-openspec-分段暂存与预览)。
  - 应用驱动模拟核对计划、任务和文档同事务，文档写失败触发中止，过期预览无法发布，原操作可凭加密回执重放。任务文档读写核对修订作用域及失效租约。见 [MongoDB OpenSpec 显式应用与文档版本](acceptance.md#mongodb-openspec-显式应用与文档版本)。
  - 冲突驱动模拟核对密文诊断、待审筛选、同一冲突重新入队、首次审阅保留和 Owner 作用域拦截。见 [MongoDB OpenSpec 计划冲突队列](acceptance.md#mongodb-openspec-计划冲突队列)。
  - 记忆驱动模拟核对修订、续租、事件与回执同事务，复验未知提交、失效租约拦截、权限隔离和删除后重放保护。见 [MongoDB 加密记忆版本与软删除](acceptance.md#mongodb-加密记忆版本与软删除)。
  - 目录及检索的驱动模拟核对可见版本分页、读取失败时防止回调重放、私有范围拦截、投影原子更新与过期投影回退。见 [MongoDB 记忆目录与检索](acceptance.md#mongodb-记忆目录与检索)。
  - 工作区文件驱动模拟核对候选去重、原请求重放、变参拦截、删除状态复核及审批事务回滚。见 [MongoDB 工作区记忆同步与冲突审批](acceptance.md#mongodb-工作区记忆同步与冲突审批)。
  - 保留清理模拟核对预览和执行的同一候选查询、项目边界、引用保护条件、删除与事件同事务及数量异常回滚。见 [MongoDB 文件版本固定与保留清理](acceptance.md#mongodb-文件版本固定与保留清理)。
  - 本机跨进程图谱锁验证并发读取、发布和清理互斥。驱动模拟在提交失败时确认文件删除回调只执行一次。共享卷多主机待验收。见 [MongoDB 图谱对象回收与并发保护](acceptance.md#mongodb-图谱对象回收与并发保护)。
  - 组合知识清理以 `snapshot` 与 `majority` 保留原请求和事件。注入准备提交未知时保留外部图谱，完成提交未知时重试按原候选结算。BSON 备份和恢复拒绝未结算批次。见 [MongoDB 组合知识清理续跑](acceptance.md#mongodb-组合知识清理续跑)。
  - 旧式规则模拟复验版本计数和不可变正文同事务、写冲突重试前重新核权、跨项目拦截及撤权后拒绝版本提示。见 [MongoDB 旧式规则版本与项目绑定](acceptance.md#mongodb-旧式规则版本与项目绑定)。
  - 新版规则集模拟核对同一规则集栅栏内写入、过期版本拒绝、插入失败回滚及草稿快照隔离。见 [MongoDB 新版规则集草稿](acceptance.md#mongodb-新版规则集草稿)。
  - 新版规则发布模拟验证原请求重放、异参拒绝、未知提交、清单或事件写入失败回滚，以及固定项目和跟随项目的通知边界。见 [MongoDB 规则集发布与绑定](acceptance.md#mongodb-规则集发布与绑定)。
  - 规则目录模拟核对授权栅栏、版本选择的稳定顺序、仓库绑定范围、固定版本上界、静态正文与任务标签正文隔离。见 [MongoDB 规则目录与发布权限](acceptance.md#mongodb-规则目录与发布权限)。
  - 规则变量与覆盖模拟核对版本检查、事件故障回滚、任务来源和默认分支授权、按目标客户端与任务标签筛选以及外部仓库拒绝。见 [MongoDB 项目规则与任务渲染输入](acceptance.md#mongodb-项目规则与任务渲染输入)。
  - Planner 委托模拟核对同事务授权栅栏、事件审计、撤权、错通道和跨项目拒绝。主凭证轮换同事务转移原委托。见 [MongoDB Planner 规则委托](acceptance.md#mongodb-planner-规则委托)。
  - 工作区规则回执模拟核对同步版本、当前文件清单、旧式跟随规则栅栏、回执故障整体回滚和未知提交对账。见 [MongoDB 工作区规则回执](acceptance.md#mongodb-工作区规则回执)。
  - 规则管理视图在项目授权栅栏下用一个事务读发布目录、可编辑草稿、精确范围绑定和覆盖项索引。驱动模拟核对失效授权、通道隔离和异常记录整体中止。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
- [x] 6.4 完成集合校验与阶段账本。演练上一版升级、主节点切换、部署中断、重复确认与备份恢复。
  - 真实 MongoDB 8.0.32 完成双进程并发初始化、续租、停续租接手、失败尝试保留、旧账本升级及重复审计。持有者、批次和结果可从 `db-status` 读取。新构建复验三成员切主与同引擎备份恢复。见 [MongoDB 迁移租约与尝试审计](acceptance.md#mongodb-迁移租约与尝试审计)。
  - 新增同一快照时间的原生 BSON 导出和离线归档校验。真实 MongoDB 8.0.32 确认导出不会混入快照开始后的写入。见 [MongoDB 备份快照与归档校验](acceptance.md#mongodb-备份快照与归档校验)。
  - `db-backup -driver mongodb` 已接入分块加密、清单认证及同一快照的图谱密文归档。真实副本集产出的带图谱备份包已通过离线验证，修改密文后被拒绝。见 [MongoDB 加密备份与图谱归档](acceptance.md#mongodb-加密备份与图谱归档)。
  - `db-restore -driver mongodb` 已接入同引擎恢复。真实 MongoDB 8.0.32 验证批次续跑、原账本与原凭证保留、历史图谱落地、审计启动及 REST 回读。见 [MongoDB 目标恢复与启动验收](acceptance.md#mongodb-目标恢复与启动验收)。
  - MongoDB Hub 启动默认迁移并审计 BSON 目录。审计模式要求目标版本完整，待迁移或结构校验失败会阻止启动。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
  - 真实空库迁移记录 25 个版本，第二实例只审计启动。真实 024 库从 025 已准备且结构已创建的状态续跑，保留 24 条旧账本并通过重复审计。同主机三成员切主后两个 Hub 均读到切主前的已提交项目。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
  - `init`、`db-status` 和 Makefile 已接入 BSON 迁移 001。离线验证空库只读审计、中断续跑、旧数据校验、条件确认和集合或索引漂移。见 [MongoDB 版本账本与结构审计](acceptance.md#mongodb-版本账本与结构审计)。
  - BSON 迁移 002 创建检查点历史并新增四组查询索引。驱动模拟从 001 已确认、002 已准备状态续跑，保留原账本，重复执行只读审计。见 [MongoDB 检查点与目录升级](acceptance.md#mongodb-检查点与目录升级)。
  - BSON 迁移 003 新增回写队列与索引。驱动模拟从 002 已确认、003 已准备状态续跑，核对原账本及重复审计。见 [MongoDB 审核与回写登记](acceptance.md#mongodb-审核与回写登记)。
  - BSON 004 增加仓库绑定与清单索引。驱动模拟从 003 已确认、004 已准备状态续跑并确认原校验和，重复执行只读审计。见 [MongoDB 清单导入与回写确认](acceptance.md#mongodb-清单导入与回写确认)。
  - BSON 005 增加运行时查询索引。驱动模拟从 004 已确认、005 已准备状态续跑，保持旧账本，重复升级只读核对。见 [MongoDB 运行时身份与任务查询](acceptance.md#mongodb-运行时身份与任务查询)。
  - BSON 006 增加凭证目录索引。驱动模拟从 005 已确认、006 已准备状态续跑，重复审计保留原账本。见 [MongoDB 凭证生命周期与项目撤权](acceptance.md#mongodb-凭证生命周期与项目撤权)。
  - BSON 007 增加 Runner 绑定和派发目录。驱动模拟从 006 已确认、007 已准备状态续跑，重复审计保持版本账本。见 [MongoDB Runner 派发与占用保护](acceptance.md#mongodb-runner-派发与占用保护)。
  - BSON 008 增加自动派发的项目和待处理查询索引。驱动模拟从 007 已确认、008 已准备状态续跑，保留原账本。见 [MongoDB Runner 自动派发与策略核对](acceptance.md#mongodb-runner-自动派发与策略核对)。
  - BSON 009 增加分支清单和分支权限集合。驱动模拟从 008 已确认、009 已准备状态续跑，核对旧校验和及重复审计。见 [MongoDB 仓库分支清单与权限](acceptance.md#mongodb-仓库分支清单与权限)。
  - BSON 010 增加图谱构建、分支指针、提交快照和项目密钥标签。驱动模拟从 009 已确认、010 已准备状态续跑，保留前九版校验和。见 [MongoDB 图谱发布与读取授权](acceptance.md#mongodb-图谱发布与读取授权)。
  - BSON 011 增加邀请和注册集合及收件箱与过期索引。驱动模拟从 010 已确认、011 已准备状态续跑，保留前十版校验和。见 [MongoDB Agent 邀请与注册审批](acceptance.md#mongodb-agent-邀请与注册审批)。
  - BSON 012 增加项目内容密钥标签、计划暂存、预览与加密分块。驱动模拟从 011 已确认、012 已准备状态续跑，保留前十一版校验和。见 [MongoDB OpenSpec 分段暂存与预览](acceptance.md#mongodb-openspec-分段暂存与预览)。
  - BSON 013 增加加密文档修订集合与索引。驱动模拟从 012 已确认、013 已准备状态续跑，保留前十二版校验和。见 [MongoDB OpenSpec 显式应用与文档版本](acceptance.md#mongodb-openspec-显式应用与文档版本)。
  - BSON 014 增加计划冲突集合及待审索引。驱动模拟从 013 已确认、014 已准备状态续跑，保留前十三版校验和。见 [MongoDB OpenSpec 计划冲突队列](acceptance.md#mongodb-openspec-计划冲突队列)。
  - BSON 015 增加记忆头、加密版本集合及作用域索引。驱动模拟从 014 已确认、015 已准备状态续跑，保留前十四版校验和。见 [MongoDB 加密记忆版本与软删除](acceptance.md#mongodb-加密记忆版本与软删除)。
  - BSON 016 增加目录分页与词元索引。驱动模拟从 015 已确认、016 已准备状态续跑，强制验证索引排序方向，保留前十五版校验和。见 [MongoDB 记忆目录与检索](acceptance.md#mongodb-记忆目录与检索)。
  - BSON 017 增加加密工作区文件冲突集合和待审索引。驱动模拟从 016 已确认、017 已准备状态续跑，保留前十六版校验和。见 [MongoDB 工作区记忆同步与冲突审批](acceptance.md#mongodb-工作区记忆同步与冲突审批)。
  - BSON 018 增加精确版本固定集合和年龄索引。驱动模拟从 017 已确认、018 已准备状态续跑，保留前十七版校验和。见 [MongoDB 文件版本固定与保留清理](acceptance.md#mongodb-文件版本固定与保留清理)。
  - BSON 019 增加图谱密文快照引用索引。驱动模拟从 018 已确认、019 已准备状态续跑，保留原校验和并验证重复执行只读审计。见 [MongoDB 图谱对象回收与并发保护](acceptance.md#mongodb-图谱对象回收与并发保护)。
  - BSON 020 增加规则计数、不可变版本和项目绑定。驱动模拟从 019 已确认、020 已准备状态续跑，复核前十九版校验和及重复审计。见 [MongoDB 旧式规则版本与项目绑定](acceptance.md#mongodb-旧式规则版本与项目绑定)。
  - BSON 021 增加新版规则集和不可变草稿目录。驱动模拟从 020 已确认、021 已准备状态续跑，保留旧版校验和，重复审计只读。见 [MongoDB 新版规则集草稿](acceptance.md#mongodb-新版规则集草稿)。
  - BSON 022 增加发布回执、冻结清单与作用域绑定。驱动模拟从 021 已确认、022 已准备状态续跑，保留旧版校验和及重复只读审计。见 [MongoDB 规则集发布与绑定](acceptance.md#mongodb-规则集发布与绑定)。
  - BSON 023 增加范围覆盖集合和复合唯一索引。模拟从 022 已确认、023 已准备状态续跑，保留原校验和及重复只读审计。见 [MongoDB 项目规则与任务渲染输入](acceptance.md#mongodb-项目规则与任务渲染输入)。
  - BSON 024 增加精确授权坐标、版本和当前凭证索引。模拟从 023 已确认、024 已准备状态续跑，保留原校验和及重复只读审计。见 [MongoDB Planner 规则委托](acceptance.md#mongodb-planner-规则委托)。
  - BSON 025 增加工作区规则回执及项目与主体目录索引，从 024 已确认、025 已准备状态模拟续跑。见 [MongoDB 工作区规则回执](acceptance.md#mongodb-工作区规则回执)。
- [ ] 6.5 跑真库合同与迁移往返。通过单独标记的多成员拓扑和负载后再声明支持。
  - PostgreSQL 原生命令在 BSON 030 可写目标重放，17 条响应一致，18 条异参请求被拒绝。旧租约和已删除记忆保持失效。核对项目游标、任务快照、待回写队列和再次导出的任务数。其余接写用例和跨主机负载仍需验收。见 [MongoDB 接写后命令重放](acceptance.md#mongodb-接写后命令重放)。
  - `db-mongo-return-activate` 通过 BSON 030 真库独占接写、回执插入失败回滚、恢复副本停写、原建单回执重放和再次导出核验。见 [MongoDB 回迁独占接写](acceptance.md#mongodb-回迁独占接写)。
  - `db-mongo-return-seal` 已在 SQL 053 真库复验。两个完整预约目标竞争，只有一个得到封存。核对旧冻结摘要、事务失败回滚、原回执重放、取消拒绝和恢复副本停写。接写和接写后重放仍待验收。见 [MongoDB 回迁源库唯一封存](acceptance.md#mongodb-回迁源库唯一封存)。
  - `db-mongo-return-ready` 已在双库夹具通过综合核验。比较 17 个暂存阶段、48 个受管理集合与 111 条原命令回执。缺少阶段、同数漂移、额外回执、错误密钥和恢复副本均被拒绝。两端仍停写。封存和接写继续由本项跟踪。见 [MongoDB 回迁目标综合核验](acceptance.md#mongodb-回迁目标综合核验)。
  - PostgreSQL 回迁 MongoDB 的计划、图谱和旧版规则保留原时间精度。真库夹具的最后 7 类待迁移字段已清空。综合核验、封存、接写和接写后重放仍待完成。见 [MongoDB 回迁计划图谱与规则时间](acceptance.md#mongodb-回迁计划图谱与规则时间)。
  - 文档与记忆版本、删除记录、文件冲突及固定版本的时间已真库核对。覆盖 9 份文档修订、19 条记忆修订、2 条删除记录、4 项文件冲突和 2 个固定版本。恢复副本读回原时间并停写。见 [MongoDB 回迁知识时间](acceptance.md#mongodb-回迁知识时间)。
  - 凭证、心跳和打回期限已真库核对原时间以及 BSON 毫秒级边界。复验 6 枚凭证、1 条心跳和 2 条打回期限，原生恢复副本保持原时间与停写状态。见 [MongoDB 回迁权限时间](acceptance.md#mongodb-回迁权限时间)。
  - PostgreSQL 项目事件、任务笔记、当前检查点和历史检查点均已用真库复验原时间精度。核对 21 条笔记、1 份当前检查点、2 份历史版本及关联事件。只修改毫秒以下余数会拒绝重放。恢复副本读出原时间并继续停写。见 [MongoDB 回迁时间线精度](acceptance.md#mongodb-回迁时间线精度)。
  - Runner 提交来源已真库复验。PostgreSQL 成功派发同事务记录原凭证，历史自动派发通过原事件与派发记录恢复凭证和打回优先。目标共核对 9 条提交和 2 条优先记录。失败任务保留状态，本夹具提交来源待迁移项归零。见 [MongoDB 回迁 Runner 提交来源](acceptance.md#mongodb-回迁-runner-提交来源)。
  - `db-mongo-return-catalog` 已真库核对 3 条源内容密钥登记和租户原授权版本。目标各保留 2 条计划及图谱密钥登记，核对 3 条已投影和 1 条待处理记录的检索结果。错误密钥、索引漂移及恢复副本接管均被拒绝。见 [MongoDB 回迁目录与记忆搜索](acceptance.md#mongodb-回迁目录与记忆搜索)。
  - `db-mongo-return-task-receipts` 已真库暂存 27 条任务命令回执、6 条密封领单回执和 16 个有序建单分项。本夹具待迁移命令回执归零。已结束租约的状态、空队列结果、原检查点响应、漂移拒绝以及恢复副本停写均已复验。见 [MongoDB 回迁任务命令回执](acceptance.md#mongodb-回迁任务命令回执)。
  - `db-mongo-return-control-receipts` 已真库核对 6 条凭证签发、2 条轮换、1 条续期及 2 条回写回执。原字节一致，历史密文保留原 Owner 密钥约束，已撤销凭证依旧失效。冲突和确认可分别回读，目标漂移阻止重放。另有 30 条任务命令回执待迁移。见 [MongoDB 回迁凭证与回写回执](acceptance.md#mongodb-回迁凭证与回写回执)。
  - `db-mongo-return-runner` 已真库核对 4 条绑定、2 条自动派发策略、11 条派发和 1 条必须核验的失败重试。历史尝试、原输入与执行结果可从恢复副本回读，漂移拒绝重放。暂存、重放与恢复保持停写，不创建新 Runner 执行。见 [MongoDB 回迁 Runner](acceptance.md#mongodb-回迁-runner)。
  - `db-mongo-return-registrations` 已真库核对 12 份邀请、8 条申请、20 条原回执。PostgreSQL 原生申请保留精确时间，提交、审批和领取回执的原字节一致。旧凭证继续失效，恢复副本保留数据并停写。同数行漂移拒绝重放。见 [MongoDB 回迁 Agent 注册](acceptance.md#mongodb-回迁-agent-注册)。
  - `db-mongo-return-rules` 已真库核对新版规则草稿摘要、冻结发布、仓库绑定、覆盖、原凭证授权和工作区确认。PostgreSQL 新写入的第三次确认保持原时间和原回执。发布引用同数漂移阻止重放，原生恢复副本可读且停写。见 [MongoDB 回迁新版规则](acceptance.md#mongodb-回迁新版规则)。
  - `db-mongo-return-legacy-rules` 已真库核对旧版规则正文、连续版本和项目绑定。固定项目保留第一版，跟随项目读回 PostgreSQL 新发布的第三版，保留原优先级。历史正文和规则头同数漂移会阻止重放。恢复副本可回读且停写。见 [MongoDB 回迁旧版规则](acceptance.md#mongodb-回迁旧版规则)。
  - `db-mongo-return-plans` 已真库核对原预览和发布结果、部分上传清单和内容、已完成预览引用、冲突审核来源、Owner 读取、缺口回滚和恢复副本。改变分段密文或使用错误目标密钥会阻止重放。见 [MongoDB 回迁 OpenSpec 草稿与冲突](acceptance.md#mongodb-回迁-openspec-草稿与冲突)。
  - `db-mongo-return-graphs` 已真库核对默认分支总图、历史提交、PostgreSQL 新图谱、待构建 ID、授权、原发布回执及恢复副本。密文与同数指针漂移均阻止重放。图谱暂存通过，目标综合核验、封存和接写继续跟踪。见 [MongoDB 回迁仓库图谱](acceptance.md#mongodb-回迁仓库图谱)。
  - `db-mongo-return-refs` 已真库核对完整分支和提交号、默认分支、空清单、最新授权与原回执。跨项目撤权后原凭证失效，重签凭证仍看不到旧授权的分支。保持行数的授权漂移阻止重放，恢复副本可读且停写。见 [MongoDB 回迁仓库分支](acceptance.md#mongodb-回迁仓库分支)。
  - `db-mongo-return-files` 已真库复验加密候选、缺失基线、已审核冲突、固定版本、原文件操作及保留回执。历史固定项继续受保护，来源未知状态在再导出时保留。候选漂移拒绝重放，恢复副本可读且停写。见 [MongoDB 回迁文件记忆](acceptance.md#mongodb-回迁文件记忆)。
  - `db-mongo-return-memory` 已真库复验重新加密、原版本与删除边界、任务和 Agent 私有权限、原普通回执及目标搜索索引。同数索引漂移阻止重放，原生恢复副本可读且停写。文件冲突、固定版本与文件操作回执仍待完成。见 [MongoDB 回迁记忆](acceptance.md#mongodb-回迁记忆)。
  - `db-mongo-return-documents` 已真库复验文档完整版本、原正文与写入回执、项目及任务权限、独立目标密钥和原生恢复副本。密钥不匹配与行数不变的密文改动会阻止重放。见 [MongoDB 回迁文档](acceptance.md#mongodb-回迁文档)。
  - `db-mongo-return-history` 已真库核对原任务笔记时间线、最新检查点和连续历史版本。改写旧版正文会阻止重放，恢复原值后所有已验收阶段仍可复查。原生恢复副本保留任务上下文与停写状态。见 [MongoDB 回迁任务历史](acceptance.md#mongodb-回迁任务历史)。
  - `db-mongo-return-reviews` 已验收 PostgreSQL 新人工提交的原凭证和代次、打回优先 Agent、绑定原仓库和检查项的待回写。核心回执可重放，目标恢复副本保留数据和停写。缺少凭证来源的历史提交、额外代次及亚毫秒精度继续跟踪。见 [MongoDB 回迁审核与回写](acceptance.md#mongodb-回迁审核与回写)。
  - `db-mongo-return-authority` 已暂存原 Owner、Agent、项目授权和凭证。真库验证原凭证及 PostgreSQL 新签发凭证、撤销状态、项目与单任务范围、通道隔离、目标授权漂移、精确重放和恢复副本停写。见 [MongoDB 回迁身份与凭证](acceptance.md#mongodb-回迁身份与凭证)。
  - `db-mongo-return-stage` 从同一冻结快照暂存项目、仓库绑定、计划、任务、依赖及事件。真库验证目标事务回滚、启用和禁用依赖、原任务 ID 与状态、逐条重放和同数漂移、原生恢复及继续停写。其余关系和字段仍由暂存回执列出。见 [MongoDB 回迁核心数据暂存](acceptance.md#mongodb-回迁核心数据暂存)。
  - BSON 029 接通 `db-mongo-return-reserve`。在来源核验窗口内绑定 PostgreSQL 原库与 MongoDB 目标 UUID，事务提交预约回执和停写栅栏。真库验证 028 升级、并发预约、拒绝已占用库、启动停写、恢复副本隔离与源库取消后的目标状态。见 [MongoDB 回迁目标预约](acceptance.md#mongodb-回迁目标预约)。
  - `db-mongo-return-inspect` 核验冻结的 PostgreSQL 原库，生成含前向封存、冻结回执及全部受栅栏业务表的版本化摘要。真库验证同一来源精确复查、行数相同的数据漂移、输出设置差异、缺失图谱、非 Owner、恢复副本及过期代次拒绝。见 [MongoDB 回迁来源核验](acceptance.md#mongodb-回迁来源核验)。
  - PostgreSQL SQL 052 接通 MongoDB 回迁的源库冻结与取消。真库验证原 Owner、活跃租约阻断、单调代次、业务表栅栏、只读恢复副本及旧 MongoDB 源库持续封存。继续实现目标数据暂存、封存与接写。见 [MongoDB 回迁的 PostgreSQL 源库冻结](acceptance.md#mongodb-回迁的-postgresql-源库冻结)。
  - MongoDB Runner 绑定、自动派发策略和已结算执行可补导至 PostgreSQL。真库验证旧目标补导回滚、已结算请求重放、失败后受权重试、接写后的新自动派发及原生恢复。同一次尝试已通过验证重试后，手工阻塞仍可普通解锁。旧重试事件对新尝试无效。见 [MongoDB Runner 重试与手工阻塞迁移](acceptance.md#mongodb-runner-重试与手工阻塞迁移)。
  - MongoDB 邀请码、注册申请及提交、审批、领证回执可迁移至 PostgreSQL。真库验证旧目标补导回滚、原回执重放、未用码兑换、待审批续办、已换代凭证拒绝和原生恢复副本读取。见 [MongoDB Agent 注册迁移](acceptance.md#mongodb-agent-注册迁移)。
  - MongoDB OpenSpec 导入冲突可通过同一备份补导至 PostgreSQL，保留待审和已审核记录及审核来源。真库验证独立密钥、补导回滚、内容与审核来源漂移拦截、Owner 审核与重新入队。PostgreSQL 和 SQLite 往返保留诊断加密及审核状态。见 [MongoDB OpenSpec 导入冲突迁移](acceptance.md#mongodb-openspec-导入冲突迁移)。
  - MongoDB 提交级图谱、分支指针、构建和发布回执可迁移至 PostgreSQL。真库通过补导与对象回滚、封存和接写时拦截图谱漂移、原回执重放、按分支权限读取、待构建分支续发及恢复副本回读。见 [MongoDB 代码图谱迁移](acceptance.md#mongodb-代码图谱迁移)。
  - MongoDB OpenSpec 预览、分段暂存、已上传文件及原发布回执可迁移至 PostgreSQL。真库验证同备份补导回滚、封存与接写前拒绝内容漂移、原 ID 续传、原发布重放和原生恢复后查看发布历史。见 [MongoDB OpenSpec 预览与暂存迁移](acceptance.md#mongodb-openspec-预览与暂存迁移)。
  - MongoDB 分支清单、仓库授权、原发布回执和 Agent 心跳信息可迁移至 PostgreSQL。真库验证补导回滚、清单与授权漂移拦截、历史策略重放不恢复已收回的权限以及恢复副本读取。见 [MongoDB 分支授权与在线状态迁移](acceptance.md#mongodb-分支授权与在线状态迁移)。
  - MongoDB 新版规则集、冻结发布快照、仓库绑定、覆盖、授权与工作区确认已迁移到 PostgreSQL。真库校验同备份补导回滚、发布和确认原请求重放、恢复副本读取及后续委托编辑。见 [MongoDB 新版规则集与工作区迁移](acceptance.md#mongodb-新版规则集与工作区迁移)。
  - MongoDB 旧式规则的完整版本和项目绑定可迁移至 PostgreSQL。真库通过同备份补导回滚、正文字节与绑定漂移拦截、授权隔离、接写后发布及原生恢复。见 [MongoDB 旧式规则迁移](acceptance.md#mongodb-旧式规则迁移)。
  - MongoDB 已完成的知识保留回执可补导至 PostgreSQL。真库验证未完成批次阻断冻结和备份、错误源密钥拒绝、补导事务回滚，以及接写和恢复后重放原清理结果。见 [MongoDB 知识保留回执迁移](acceptance.md#mongodb-知识保留回执迁移)。
  - PostgreSQL SQL 050 已接入文件同步与审核回执、冲突候选和固定版本来源。真库验证补导回滚、候选与固定记录漂移拦截、接写后回复旧请求、处理待办冲突和固定版本保护。见 [MongoDB 文件同步与固定版本迁移](acceptance.md#mongodb-文件同步与固定版本迁移)。
  - PostgreSQL 暂存已导入记忆历史、删除边界和普通写入与删除回执，并按目标密钥重建可见搜索索引。真库验证原授权、重放、补导回滚及索引和删除边界漂移拒绝。见 [MongoDB 记忆历史与删除边界迁移](acceptance.md#mongodb-记忆历史与删除边界迁移)。
  - PostgreSQL 暂存已导入加密文档历史和原写入回执。真库复验独立密钥、原备份补导回滚、元数据与正文漂移拒绝、按原授权回读及回执重放。见 [MongoDB 加密文档历史迁移](acceptance.md#mongodb-加密文档历史迁移)。
  - PostgreSQL SQL 049 保存 MongoDB 项目授权与签发代次，真库复验旧暂存补导回滚、数据漂移拒绝、旧凭证继续失效和新凭证的原项目范围。见 [MongoDB 项目授权与凭证签发代次迁移](acceptance.md#mongodb-项目授权与凭证签发代次迁移)。
  - PostgreSQL SQL 048 保存 MongoDB 项目租约时间。真库验证旧暂存补导回滚、目标时钟落后时拒绝封存、原 Agent 接写后领取与审核。见 [MongoDB 项目租约时钟迁移](acceptance.md#mongodb-项目租约时钟迁移)。
  - PostgreSQL SQL 047 已接通 `db-mongo-activate`。真库验证原封存回执接写、失败回滚、并发重放、接写后任务审核与原生恢复副本的写入栅栏。见 [MongoDB 到 PostgreSQL 接写](acceptance.md#mongodb-到-postgresql-接写)。
  - BSON 028 和 `db-mongo-seal` 已接通 MongoDB 源库封存。真库验证两个 PostgreSQL 暂存库竞争仅一个获准、原请求重放、旧解冻被拒绝及原生备份恢复后的来源隔离。见 [MongoDB 唯一目标封存](acceptance.md#mongodb-唯一目标封存)。
  - `db-mongo-ready` 已接通封存前核验。真库验证原 Owner、来源、目标与备份绑定，拦截未映射数据及行数相同的业务数据漂移。见 [MongoDB 封存前目标核验](acceptance.md#mongodb-封存前目标核验)。
  - 已完成的 MongoDB `tasks.md` 确认及冲突回执可迁移至 PostgreSQL 暂存。真库验证历史计划摘要、原确认重放、Owner 权限及旧目标补导回滚。见 [MongoDB 回写确认回执迁移](acceptance.md#mongodb-回写确认回执迁移)。
  - MongoDB 任务的原提交凭证、审核打回优先权和已批准的待回写队列可迁移至 PostgreSQL 暂存。真库验证 Owner 回读、越权拒绝和旧目标三类数据整体回滚。见 [MongoDB 审核来源与待回写迁移](acceptance.md#mongodb-审核来源与待回写迁移)。
  - MongoDB 任务检查点的完整历史和当前快照已进入 PostgreSQL 暂存。真库验证空库直导、旧目标原地补导、双表回滚、MCP 分页及跨项目读取拒绝。见 [MongoDB 检查点历史迁移](acceptance.md#mongodb-检查点历史迁移)。
  - MongoDB 的签发、轮换和续期回执可迁移至 PostgreSQL 暂存。真库验证同一 Owner 凭证重放、原项目范围、失效凭证拒绝，以及旧目标补导失败时的事务回滚。见 [MongoDB 凭证回执迁移与撤权](acceptance.md#mongodb-凭证回执迁移与撤权)。
  - MongoDB 任务回执已接入 PostgreSQL 暂存和原请求重放。真库复验旧目标增补、同键异参、调用主体隔离、加密领单回执的空结果与失效租约。见 [MongoDB 任务回执迁移与重放](acceptance.md#mongodb-任务回执迁移与重放)。
  - PostgreSQL SQL 046 接通 `db-mongo-stage`。真实双库复验原库校验、OpenSpec 依赖回读、事务回滚、备份重放与目标停写。MongoDB 存储 CI 已连接双库夹具。见 [MongoDB 到 PostgreSQL 暂存](acceptance.md#mongodb-到-postgresql-暂存)。
  - BSON 027 在冻结事务内绑定原集合 UUID。`db-mongo-inspect -verify-live-source` 用 Owner 身份核对认证备份与原库快照及租户 BSON 摘要。真实 TLS 副本集验证恢复副本拒绝解冻、回执漂移拒绝以及相邻租户独立。见 [MongoDB 冻结原库与备份一致性](acceptance.md#mongodb-冻结原库与备份一致性)。
  - BSON 026 接通租户写入栅栏和 `db-mongo-freeze`。业务写入和冻结互斥，冻结时检查已领任务、Runner 及知识清理。备份和预检保留源冻结代次。唯一目标绑定、封存和目标接写继续由本项跟踪。见 [MongoDB 源库冻结与解冻](acceptance.md#mongodb-源库冻结与解冻)。
  - 已实现 `db-mongo-inspect` 离线预检。认证加密备份并按租户投影身份、凭证、项目、仓库、计划、任务、依赖、当前租约、最近提交来源和项目事件。未映射记录按集合或内嵌状态计数。MongoDB TLS 故障夹具已补预检步骤。源端封存、目标接写、完整数据映射与真库往返继续跟踪。见 [MongoDB 跨库迁移预检](acceptance.md#mongodb-跨库迁移预检)。
  - 真实 MongoDB 8.0.32、BSON 025、双 Hub 在单成员和同主机三成员切主后各通过 7 项基础存储合同，均为 0 项失败和 0 项跳过。迁移往返及团队拓扑负载继续验收。见 [MongoDB 规则管理与 Hub 启动接入](acceptance.md#mongodb-规则管理与-hub-启动接入)。
  - 同机三成员强制 TLS 拓扑下，主节点进程突然退出后，双 Hub 无需重启即可读回原项目并通过 7 项共用合同，0 项失败、0 项跳过。跨主机故障域、跨引擎迁移往返及目标负载待验收。见 [MongoDB TLS 主节点故障复验](acceptance.md#mongodb-tls-主节点故障复验)。

## 7 ScyllaDB 适配器

沿用第 6 节的排期。实现进度与真库验收结果分别记录。

- [x] 7.1 交付固定写入数据中心的环境、CQL 迁移/账本、支持拓扑探测与本地单节点调试。
  - `db-probe -driver scylladb` 已接入固定数据中心、证书校验、成员和 keyspace 拓扑检查，并提供环回单节点配置。见 [ScyllaDB 拓扑探测与单节点夹具](acceptance.md#scylladb-拓扑探测与单节点夹具)。
  - `init`、`db-status` 和 Makefile 已接入 CQL 版本账本。001 基线、002 保护登记和 003 节点写入代次分别记录。模拟验证覆盖保留旧账本的升级、中断续跑、未知 LWT 回读和结构漂移。见 [ScyllaDB 不可变节点物理回收](acceptance.md#scylladb-不可变节点物理回收)。
  - ScyllaDB 2025.1.17 单节点真库通过固定数据中心、双 CLI 从空库并发初始化、CQL 003 续跑及结构漂移拒绝。已修正原生版本、排序元数据和账本首次出现的竞态。见 [ScyllaDB CQL 迁移真库复验](acceptance.md#scylladb-cql-迁移真库复验)。
  - CQL 004 记录迁移持有者、批次、租约和尝试结果。真库验证有效租约排他、到期接手和旧持有者拒绝、已完成 DDL 对账及审计拒绝。另在同主机三容器、三机架标签、固定写入数据中心及 RF3 上通过 TLS 与并发安装复验。见 [ScyllaDB CQL 004 所有权与三成员 TLS](acceptance.md#scylladb-cql-004-所有权与三成员-tls)。
- [x] 7.2 验证租户级 LWT 提交头、不可变节点、读屏障与写时复制。证明跨项目撤权和命令原子可见。
  - 已实现原生 CQL 租户提交头、内容寻址节点、串行读屏障与写时复制。模拟双实例证明暂存不可见、并发单赢家、旧根写入冲突和跨项目键合并发布。见 [ScyllaDB 租户提交头与不可变节点](acceptance.md#scylladb-租户提交头与不可变节点)。
  - 已接入项目凭证、授权撤销、批量建单、依赖、事件分页和原响应。模拟两实例验证跨项目撤权阻断暂存中的建单，以及恢复授权仍拒绝旧凭证。业务服务和多节点真实合同待验收。见 [ScyllaDB 授权与建单提交](acceptance.md#scylladb-授权与建单提交)。
  - 单节点及同机三成员 TLS、RF3 上用两个原生 CQL 会话复验发布读屏障、同请求单赢家、旧根保留及跨项目撤权。真实比较拒绝旧头与旧凭证，任务、依赖、事件和回执同步可见。见 [ScyllaDB 租户原子发布与跨项目撤权真库验收](acceptance.md#scylladb-租户原子发布与跨项目撤权真库验收)。
- [x] 7.3 实现未知 CAS 结果的串行回读及稳定回执。覆盖超时、租约代次、故障迁移、时钟漂移和数据中心配置错误。
  - 已验证建单 CAS 响应丢失时串行回读原回执，未确认时返回 `COMMIT_UNKNOWN`，同请求重试避免重复事件。租约代次、时钟和真实故障验收继续推进。见 [ScyllaDB 授权与建单提交](acceptance.md#scylladb-授权与建单提交)。
  - 领单、心跳和到期回收已接入租户提交头。模拟双 Agent 复验并发单赢家、密封领单回执、续租、旧代次接力与时钟边界。见 [ScyllaDB 领单续租与回收](acceptance.md#scylladb-领单续租与回收)。
  - 已接入快照续租、版本历史及短时票据恢复。模拟两实例覆盖暂存不可见、并发兑换、CAS 响应丢失重放、旧租约和过期票据拒绝。见 [ScyllaDB 快照与租约恢复](acceptance.md#scylladb-快照与租约恢复)。
  - 已接入原任务交接、提交修订记录及独立的 `claim_next` 回执。模拟验收覆盖交接响应丢失、续领中断重试、空结果重放和过期续领。Hub 审核接线、故障迁移与真实节点时钟继续验收。见 [ScyllaDB 交接与独立续领](acceptance.md#scylladb-交接与独立续领)。
  - 已接入独立 Reviewer、逐项批量审核、打回及返工优先。模拟验收核对旧修订和自审拒绝、答复丢失重放、下游依赖重开及 OpenSpec 待回写记录。见 [ScyllaDB 审核与返工](acceptance.md#scylladb-审核与返工)。
  - 已接入原生单清单导入、仓库绑定、待回写查询、冲突记录及确认回执。验证任务身份、依赖、领取、批准、回写以及未知提交对账。分段导入、预览、发布、历史和冲突审核也已接入 REST 与 MCP。见 [ScyllaDB OpenSpec 导入与回写](acceptance.md#scylladb-openspec-导入与回写) 和 [ScyllaDB 分段导入验收](acceptance.md#scylladb-openspec-分段导入与跨库接写)。
  - 真实 ScyllaDB 复验应答中断后的原回执、提交未确认后同请求安全重试、短时 fixture 到期后换代、未来提交水位及错误写入数据中心。见 [ScyllaDB 未知提交对账与租约换代真库验收](acceptance.md#scylladb-未知提交对账与租约换代真库验收)。
  - 带请求键的 `HeartbeatRuntimeTask` 与租约、在线状态及进度一次提交。单节点和同主机三成员 TLS、RF3 均复验超时对账、原响应重放及异参拒绝。PostgreSQL 真库从测试源归档恢复同键回执。见 [ScyllaDB 显式心跳回执与跨库重放](acceptance.md#scylladb-显式心跳回执与跨库重放)。
- [x] 7.4 实现按项目和过期桶的候选索引、投影重建、对象保护与回收。用旧候选和在途清理测试权威验证。
  - 已接入分页项目目录、到期分钟桶和 Owner 重建。模拟验收覆盖旧候选跳过、未索引旧根重建、分页顺序和重建与导入争用。见 [ScyllaDB 项目目录与租约到期候选](acceptance.md#scylladb-项目目录与租约到期候选)。
  - 已接入节点库存检查和回收候选规划。校验当前根及传入的保留根，保护较新的暂存对象，提交头变化时拒绝返回候选结果。见 [ScyllaDB 节点保护与租户归档](acceptance.md#scylladb-节点保护与租户归档)。
  - CQL 002 持久化登记旧读视图、归档读取、在途写入和回收代次。快照写入及归档恢复自动登记。在途写入阻止开始回收，回收期间拒绝新的写入或保护登记。模拟验证覆盖重启保留、旧令牌拒绝、旧根接写和丢失应答。见 [ScyllaDB 跨实例保护与 CQL 002](acceptance.md#scylladb-跨实例保护与-cql-002)。
  - 普通任务、事件、检查点、计划、仓库、回写及命令对账使用同一受保护读视图。读前复核已登记的头，正常响应和错误响应都释放读取保护。已打开的读视图在回收期间可继续读取与导出。见 [ScyllaDB 普通读取与根保护](acceptance.md#scylladb-普通读取与根保护)。
  - 已接入原生节点条件删除和持久化回收批次。CQL 003 为新节点分配写入代次，旧节点在删除前补记。模拟双实例验证同摘要重建、旧删除迟到、批次重启、回执重放与权威头漂移。见 [ScyllaDB 不可变节点物理回收](acceptance.md#scylladb-不可变节点物理回收)。
  - 已接入发布前持久化登记及按租户、保护代次恢复。模拟验收覆盖迟到的首次写入、已有根保留、栅栏与回执应答丢失、后续写入以及归档重试。见 [ScyllaDB 未确认写入恢复](acceptance.md#scylladb-未确认写入恢复)。
  - `db-scylla-publications` 支持按租户列出登记并按 ID、代次恢复。模拟跨实例验证暂存中断、准备与撤销竞争、回执重放和旧版未知登记保护。见 [ScyllaDB 暂存中断与运维恢复](acceptance.md#scylladb-暂存中断与运维恢复)。
  - 单节点和同主机三成员 TLS、RF3 用独立 CQL 会话复验在途写入阻止回收、旧读视图保留、中断批次接手、真实条件删除、回执重放与同摘要重建的旧代次拒绝。见 [ScyllaDB 原生对象回收与读者保护](acceptance.md#scylladb-原生对象回收与读者保护)。
- [x] 7.5 演练权威根冻结、备份、引用可达性校验、重启和跨库恢复。模拟副本掉线和修复。
  - 已实现按已发布根导出和同引擎空目标恢复。模拟验收覆盖真实归档文件往返、缺节点、错误路径、租户摘要漂移、CAS 应答丢失和覆盖保护。见 [ScyllaDB 节点保护与租户归档](acceptance.md#scylladb-节点保护与租户归档)。
  - 已接入 ScyllaDB 租户冻结、冻结视图归档与按代次解冻。模拟验收覆盖跨实例重启、丢失应答、备份期间读写隔离、旧代次失效、邻租户继续写入，以及归档恢复。见 [ScyllaDB 权威根冻结与备份](acceptance.md#scylladb-权威根冻结与备份)。
  - `db-backup`、`db-restore` 和 Makefile 已支持 ScyllaDB 加密备份包，`db-scylla-freeze` 可查询和按代次解冻。文件测试覆盖密钥轮换、错误租户、密文和清单篡改及拒绝覆盖。见 [ScyllaDB 加密备份包与 CLI](acceptance.md#scylladb-加密备份包与-cli)。
  - 已接入离线归档认证、跨引擎核心业务投影和 `db-scylla-inspect`。核对任务顺序、依赖、计划来源、事件游标及未映射数据清单。见 [ScyllaDB 跨引擎恢复预检](acceptance.md#scylladb-跨引擎恢复预检)。
  - ScyllaDB 冻结归档迁入 PostgreSQL 时保留 OpenSpec 预览、未上传完的暂存、版本、冲突与回执。两库以独立密钥完成转移，目标接写后可补传并继续发布。见 [ScyllaDB 分段导入与跨库接写](acceptance.md#scylladb-openspec-分段导入与跨库接写)。
  - 已核对并投影 Owner、Agent、项目授权与凭证代次。授权撤销后重新开放时，旧凭证仍标记撤销，报告仅输出计数。见 [ScyllaDB 跨引擎授权与凭证投影](acceptance.md#scylladb-跨引擎授权与凭证投影)。
  - 已投影当前租约、恢复票据、加密领单回执、待回写条目和确认回执。预检校验来源范围、代次、条目指纹与确认摘要。见 [ScyllaDB 跨引擎租约与回写投影](acceptance.md#scylladb-跨引擎租约与回写投影)。
  - ScyllaDB 规则归档保留草稿历史、冻结文件清单和发布回执。离线源归档暂存到真实 PostgreSQL 后，仍可重放原发布和读回后续草稿。见 [ScyllaDB 规则发布与归档迁移](acceptance.md#scylladb-规则发布与归档迁移)。
  - 已映射项目固定版本和仓库跟随关系。归档预检核对租户、项目、仓库和发布坐标，再暂存到 PostgreSQL。见 [ScyllaDB 项目和仓库规则绑定](acceptance.md#scylladb-项目和仓库规则绑定)。
  - 项目变量、覆盖当前版本及移除标记已纳入归档校验和 PostgreSQL 暂存映射。见 [ScyllaDB 项目变量和规则覆盖](acceptance.md#scylladb-项目变量和规则覆盖)。
  - 规则委托的当前凭证坐标、授权和撤销版本及历史作者已纳入归档校验和 PostgreSQL 暂存。见 [ScyllaDB 规则委托与凭证轮换](acceptance.md#scylladb-规则委托与凭证轮换)。
  - 旧式规则全部历史、原始正文及项目绑定已接入归档校验和 PostgreSQL 暂存。见 [ScyllaDB 旧式规则兼容与版本迁移](acceptance.md#scylladb-旧式规则兼容与版本迁移)。
  - 工作区同步已接入同引擎恢复和 PostgreSQL 暂存。归档核对工作区头、连续历史、项目事件与目录，迁移后保留旧请求重放和异参冲突语义。见 [ScyllaDB 工作区规则同步](acceptance.md#scylladb-工作区规则同步与回执迁移)。
  - 已进一步投影建单、检查点、交接与审核回执，保留检查点连续版本、提交人和导入条目指纹。同引擎模拟恢复后重放四类请求，均返回原结果。见 [ScyllaDB 跨引擎命令回执与历史](acceptance.md#scylladb-跨引擎命令回执与历史)。
  - 已投影 Agent 活动和返工优先窗口。已用任务及事件重算目录、租约到期桶和仓库坐标，报告索引一致、缺失和陈旧数量。见 [ScyllaDB 跨引擎运行索引与活动](acceptance.md#scylladb-跨引擎运行索引与活动)。
  - 已实现 ScyllaDB 源端封存，同一冻结代次只能绑定一个暂存目标。封存后旧解冻令牌失效，丢失提交应答可从持久回执核对。见 [ScyllaDB 跨引擎源封存](acceptance.md#scylladb-跨引擎源封存)。
  - PostgreSQL SQL 042 已支持 ScyllaDB 归档暂存。核对空目标、业务数据和写入栅栏原子提交、双连接重放及旧切换入口隔离。以暂存回执记录仍需转换的协议。见 [ScyllaDB 归档暂存至 PostgreSQL](acceptance.md#scylladb-归档暂存至-postgresql)。
  - 已导入领单、建单、检查点、交接、审核及 OpenSpec 回写回执。相同归档可在原目标追加回执，原写入栅栏继续有效。见 [ScyllaDB 跨库历史回执重放](acceptance.md#scylladb-跨库历史回执重放)。
  - SQL 043 已暂存并重放恢复票据，保留源授权代次、原到期时间和脱敏消费结果。验证并发续领、重发票据、源端及目标端撤权和后续重新授权。见 [ScyllaDB 跨库恢复票据](acceptance.md#scylladb-跨库恢复票据)。
  - SQL 044 已暂存提交及返工凭证来源，并以当前授权判断原 Agent 的返工资格。已接通按租户、原冻结代次和目标身份封存及激活，用模拟 ScyllaDB 源与 PostgreSQL 真库验证。见 [ScyllaDB 提交凭证与目标激活](acceptance.md#scylladb-提交凭证与目标激活)。
  - 真实 ScyllaDB 冻结后重连，向 PostgreSQL TLS 真库暂存、封存源并激活目标。原领单和心跳回执完整重放，目标接受新任务。三成员 RF3 冻结后实际停止一员，余下 quorum 完成同引擎文件导出和异 keyspace 恢复，第三成员重启加入后复核并清理。见 [ScyllaDB 冻结归档与真实跨库切换](acceptance.md#scylladb-冻结归档与真实跨库切换)。
- [ ] 7.6 运行全套真库合同与热点租户压测。记录 CAS 争用、p95、树写放大和回收水位。达标后声明实际支持拓扑。
  - 工作区同步已加入双 Hub 真库夹具，覆盖过期判断、跨实例重放及 CLI 实际文件写入与二次同步。新增用例已完成语法及集成编译检查。
  - 规则发布、绑定、任务渲染、变量、覆盖、委托和旧式规则已接入真库服务夹具，覆盖跨 Hub 重放、REST/MCP 摘要一致、变量版本冲突、仓库移除、跨 Hub 撤权与旧式规则切换。新增用例排入本节最终真库验收。
  - 已新增 20 Agent、双 CQL 会话的单租户建单压测。首轮复现提交后回执读取的清理争用，已修复稳定错误码。单节点和同机三成员 TLS、RF3 均核对原回执与事件，写入容量均未达到目标。见 [ScyllaDB 热点租户建单基线](acceptance.md#scylladb-热点租户建单基线)。
  - 保护记录争用已按实测拆解。增加命令内节点复用及按租户排队后，最终单节点与同机三成员分别有 68/80 和 70/80 次直接成功应答，保护记录冲突降为零。最终三成员样本 p95 为 6.068 秒，容量门槛继续开放。见 [热点争用与排队复验](acceptance.md#scylladb-热点争用定位与写入排队)。
  - 建单的保护记录 CAS 从每次 5 次降至 3 次，并批量预读写时复制路径。三成员最终样本确认 67/80 次写入，成功应答 p95 为 1.579 秒。提交头仍有 62 次争用，容量门槛继续开放。见 [ScyllaDB 建单保护登记与批读](acceptance.md#scylladb-建单保护登记与批读)。
  - 建单使用小批提交和批量 quorum 回读。20 Agent 样本确认 80/80 笔，热点 p95 为 650.02 ms，提交头争用 10 次，节点插入尝试 2,895 次。记录了清理水位和低争用样本。写入仍高于 50 ms 门槛。见 [ScyllaDB 建单批量发布与 quorum 复核](acceptance.md#scylladb-建单批量发布与-quorum-复核)。
  - 同机三个机架、TLS、RF3 的两个独立 Hub 通过全部七项 HTTP 合同。报告核对实际拓扑、引擎版本、CQL 迁移版本和结果计数。真实 Runner 与节点停机分别用独立夹具验收。见 [ScyllaDB 建单批量发布与 quorum 复核](acceptance.md#scylladb-建单批量发布与-quorum-复核)。
  - 独立凭证通过单节点双 Hub REST/MCP 和三成员 HTTP 核对，涵盖原签发重放、元数据分页、通道限制、逐枚撤销和失效前在途命令。见 [ScyllaDB 独立凭证](acceptance.md#scylladb-独立凭证)。
  - 主凭证轮换和续期已接入 ScyllaDB，并复验真实宽限到期、独立凭证隔离及 PostgreSQL 激活后继续续期。见 [ScyllaDB 主凭证生命周期](acceptance.md#scylladb-主凭证生命周期)。
  - ScyllaDB 已接通 Owner 跨项目授权的 REST 和 MCP。单节点双 Hub 复验同版本并发更新、凭证和分支撤权、重新授权。旧库归档迁入 PostgreSQL TLS 后复验重新授权不会恢复旧分支。见 [项目授权与分支撤权](acceptance.md#项目授权与分支撤权)。
  - ScyllaDB 已接入逐枚凭证活动。REST 和 MCP stdio 验证只更新实际使用的凭证，30 秒内合并，并保留撤权前的历史活动。向 PostgreSQL TLS 切换时保留原时间与空值。见 [ScyllaDB 凭证活动](acceptance.md#scylladb-凭证活动)。
  - 看板固定根复用授权读取，并在目录页到达时启动对应任务预读。原生万任务单次样本的批读从 30 轮降到 20 轮，存储快照从 809.62 ms 降到 368.01 ms。浏览器完整首屏 p95 为 775 ms。20 Agent 的 80 笔热点写全部确认，p95 为 802.74 ms。首屏和热点写门槛继续开放。见 [ScyllaDB 看板固定根读取复测](acceptance.md#scylladb-看板固定根读取复测)。
  - 同配置同进程的原生 CQL 会话共享租户写入队列。两个会话的三成员原生对照均确认 80 笔，提交头冲突从 9 次降到 0 次，p95 从 680.14 ms 降到 308.98 ms。双 Hub HTTP 两轮各确认 80 笔并核对对端原回执，最终 p95 为 1,086.51 ms。三成员原生功能与双 Hub 共享合同通过，容量门槛继续开放。见 [ScyllaDB 跨会话写入排队与双 Hub 容量](acceptance.md#scylladb-跨会话写入排队与双-hub-容量)。
  - 试验重叠对象插入与回读，双 Hub p95 为 2,591.21 ms。跨进程短暂等待在同库交替对照中一轮改善、一轮退化，两项试验均已撤回。新增同库交替对照入口，保留两版构建摘要、四轮报告和候选容量门槛。见 [ScyllaDB 批次暂存与回读对照](acceptance.md#scylladb-批次暂存与回读对照)。
  - 三节点 RF3 双 Hub 热点复测确认 80 笔写入及对端原回执。批量预读与扩大分组候选的延迟收益均未复现。HTTP 夹具新增三节点协调器 CAS 采样，原生对照记录提交头争用、节点写入和回收水位。50 ms 容量门槛仍待通过。见 [ScyllaDB 热点写入与 CAS 对照](acceptance.md#scylladb-热点写入与-cas-对照)。
  - 当前构建通过三成员一万任务容量夹具。独立会话一次全量快照耗时 393.40 ms，核对 9,995 条依赖及游标 5。浏览器首屏 p95 继续验收。见 [ScyllaDB 建单批量发布与 quorum 复核](acceptance.md#scylladb-建单批量发布与-quorum-复核)。
  - 同机三成员的一万任务真实浏览器复验发现并修复 Agent 列表缺失。事件页批读后首屏 p95 从 1,611 ms 降至 978 ms，已完成列翻页和全量搜索通过。任务快照仍占主路径，首屏 500 ms 门槛继续开放。见 [ScyllaDB 一万任务浏览器首屏](acceptance.md#scylladb-一万任务浏览器首屏)。
  - 复用同一快照已验证的任务叶值并优先加载完整看板，两组真实浏览器首屏 p95 为 727 和 744 ms。最终组的任务快照为 380–545 ms，五次中的三次首屏低于 500 ms。首屏 p95 和热点写入继续验收。见 [ScyllaDB 首屏加载顺序复验](acceptance.md#scylladb-首屏加载顺序复验)。
  - 新增单 Agent 基线后实现可达节点的有界并行暂存与逐节点 quorum 回读。同机三成员 p95 从 111.9 ms 降到 44.8 ms。20 Agent 同批对照仍有 10 个争用失败，成功应答 p95 为 1.540 秒。见 [并行节点暂存验收](acceptance.md#scylladb-并行节点暂存与发布屏障)。
  - 已打通原生看板查询和游标。真库观察候选根暂存时看板保持旧状态，唯一发布后任务、依赖和游标同步更新。单节点导入一万任务后，存储层全量快照耗时 14.759 秒。团队服务接线与发布容量继续验收。见 [ScyllaDB 项目看板与读取授权](acceptance.md#scylladb-项目看板与读取授权)。
  - 同一万任务用例加入任务路径与目录页批读后，单节点存储侧全量快照降至 527.9 ms。同机三成员 TLS、RF3 使用保留原条件的有限插入重试后，快照为 979.3 ms。浏览器首屏和热点写入门槛继续开放。见 [ScyllaDB 看板分区批读](acceptance.md#scylladb-看板分区批读)。
  - 原生任务备注与释放已复验单次提交及历史回执。同节点双 CQL 会话触发提交后应答丢失，恢复在途发布登记后切换至 PostgreSQL TLS 真库，两类回执均返回原响应。见 [ScyllaDB 任务备注与释放](acceptance.md#scylladb-任务备注与释放)。
  - 已实现版本化任务编辑、依赖启停和环检测。重导 OpenSpec 保留人工调整。切换至 PostgreSQL 后保留历史响应，并核对停用边的原始 OpenSpec 来源。见 [ScyllaDB 任务编辑与依赖变更](acceptance.md#scylladb-任务编辑与依赖变更)。
  - 已实现队列排序，发布后看板和领单共用有效顺序。索引重建、跨页归档投影与 PostgreSQL 切换保留排序和原回执。见 [ScyllaDB 队列排序](acceptance.md#scylladb-队列排序)。
  - 已实现完整分支观测替换及 ref 权限发布。真库复验并发撤权、清单未知提交回读，以及 PostgreSQL 切换后保留原清单和当前权限。见 [ScyllaDB 分支清单与权限](acceptance.md#scylladb-分支清单与权限)。
  - 已实现图谱构建记录与分支目标的原子发布。真库复验分支头并发更新、等价构建复用和 PostgreSQL 切换后的待构建及失败状态。见 [ScyllaDB 图谱构建记录](acceptance.md#scylladb-图谱构建记录)。
  - 已实现图谱对象的加密发布、默认分支与历史提交读取及返回前复核授权。两个真实 Git 提交的 CodeGraph 产物经原生 CQL 和共享 BlobStore 往返，迟到产物保留历史。见 [ScyllaDB 加密图谱产物](acceptance.md#scylladb-加密图谱产物)。
  - 格式 2 归档包含源根引用的图谱密文。CLI 真库复验独立备份密钥、空目标对象目录恢复及原提交读取。已验证损坏、缺失对象和错误内容密钥时不发布目标根。见 [ScyllaDB 图谱对象备份与恢复](acceptance.md#scylladb-图谱对象备份与恢复)。
  - 真实 CLI 将两个 Git 提交的 CodeGraph 快照从 ScyllaDB 切换到 PostgreSQL。目标重封图谱对象，保留默认分支和历史提交。缺失密钥或对象会阻止相应阶段，切换后保留 ref 授权。见 [ScyllaDB 到 PostgreSQL 图谱切换](acceptance.md#scylladb-到-postgresql-图谱切换)。
  - Owner 可预览和执行图谱对象回收。真库 CLI 保留当前及历史快照、旧根独占引用和近期对象，清除过龄孤立密文和中断暂存文件。同一操作可续用已登记的回收代次。见 [ScyllaDB 图谱对象回收](acceptance.md#scylladb-图谱对象回收)。
  - `serve -driver scylladb` 接通任务传输。两个独立进程验证并发领单、缩时掉线回收、检查点接力、独立审核和 `tasks.md` 回写。通过 HTTP、MCP、stdio 和 SSE 复验，启动记录及审计 CQL 版本。见 [ScyllaDB Hub 任务服务](acceptance.md#scylladb-hub-任务服务)。
  - 已接通手动 Runner 派发与出站对账。真实原生终端 Runner 通过成功、丢失回执、失败、取消、撤权迟到和创建前封存六项验收。见 [ScyllaDB 真实 Runner 派发](acceptance.md#scylladb-真实-runner-派发)。
  - 已接通默认关闭的项目自动派发。单节点真库、两个 Hub 进程及真实 Runner 通过离线不领单、唯一执行、丢回执后重启、停用和原任务审核回写。存储竞态测试核对旧策略版本、项目撤权与 Agent 撤权。见 [ScyllaDB 自动 Runner 派发](acceptance.md#scylladb-自动-runner-派发)。
  - ScyllaDB 单节点与 PostgreSQL TLS 真库通过 Runner 历史切换。暂存拒绝活动运行及迟到回执待释放占用。源封存后，目标保留原请求、原运行、绑定版本和执行证据，并继续校验失败重试。完整真库合同及热点容量仍待验收。见 [ScyllaDB 到 PostgreSQL Runner 历史切换](acceptance.md#scylladb-到-postgresql-runner-历史切换)。
  - 固定镜像的单节点通过全部七项双 Hub 合同，覆盖并发领单、依赖排序、原请求重放、跨项目授权、文档与记忆版本和项目游标。三成员服务合同、剩余知识模块及热点容量继续验收。见 [四库真库合同](acceptance.md#四库真库合同与-scylladb-知识版本)。
  - 已接通记忆目录、搜索与导出。两个实际 Hub 复验分页、私有作用域隔离、按正文核对搜索、导出、投影重建及删除。三成员 TLS、RF3 停掉一个成员后，轮换密钥并通过两条独立 CQL 会话复验读、新版本写入、索引重建和删除。见 [ScyllaDB 记忆目录与搜索](acceptance.md#scylladb-记忆目录与搜索)。
  - 已接通记忆文件的备份、同步和 Owner 冲突审核。单节点真库上的两个 Hub 进程同步同一基线，验证唯一落盘、冲突回读、过期审核拒绝、原请求重放、CLI 恢复及删除后审核恢复。见 [ScyllaDB 记忆文件同步](acceptance.md#scylladb-记忆文件同步)。
  - 已接通 Owner 文件版本固定、保留预览和分批清理。真库核对过龄版本并发清理、删除水位、待审和已审冲突引用、旧读快照以及基线已清理的离线提案。见 [ScyllaDB 文件版本固定与保留](acceptance.md#scylladb-文件版本固定与保留)。
  - 已接通项目知识保留，支持 REST、MCP 和 CLI 预览与显式清理。真库验证 Owner 恢复原批次、保留在线图谱引用及应答丢失后的原回执。见 [ScyllaDB 项目知识保留](acceptance.md#scylladb-项目知识保留)。
  - 已接通 ScyllaDB 到 PostgreSQL 的文档、记忆和文件冲突映射。真库切换保留删除水位、固定版本、清理缺口、权限及原请求回执。目标在暂存时用独立密钥重封并重建搜索。见 [ScyllaDB 到 PostgreSQL 知识数据切换](acceptance.md#scylladb-到-postgresql-知识数据切换)。

## 8 生产准备、验收和发布

- [x] 8.1 完成两租户及跨项目隔离矩阵。覆盖 MCP、Web、SSE、审计、搜索、Blob、导出和 Runner 绑定。
  - PostgreSQL 真库、两个低权限 Hub 进程、四个项目作用域及同一 Chromium 上下文复验通过。四个授权派发各回到原任务，越界绑定发出零次 Runner 请求。见 [团队租户与项目隔离](acceptance.md#postgresql-团队租户与项目隔离)。
- [x] 8.2 两台真实机器运行并发领单、掉线接力、人工审核、tasks.md 回写。复验默认 31 分钟回收条件和活跃 stdio 续租不小于 2 小时的条件。记录实测与加速测试类型。见 [双机与缩时验收](acceptance.md#双机接力与租约计时)。
- [x] 8.3 用当前版本的真实 Runner 跑完成、失败、取消、断连恢复和迟到回执，再检查原任务与审核关联。 见 [当前真实 Runner 复验](acceptance.md#runner-出站与真实执行验收)。
- [x] 8.4 以 20 活跃 Agent、单项目一万任务复验原稿延迟目标。记录拓扑、成功率、命令/看板边界和告警。
  - 最终构建的同机双 Hub 上，PostgreSQL 低权限运行连续五轮通过，混合写入 p95 为 40.6–45.7 ms，首屏为 99–119 ms。SQLite 同一构建为 18.6 ms 和 127 ms。每轮 1,280 次写入全部成功。原未达标数据保留。跨主机生产拓扑继续由 5.5、8.5 验收。见 [检查点优化后的容量验收](acceptance.md#postgresql-检查点优化后的容量验收)。
- [x] 8.5 演练冻结、数据核对、启用、迁移后回退和恢复。发布数据库最小权限、备份、升级、费用与容量边界。
  - 当前构建通过 SQLite 与 PostgreSQL 隔离单租户往返、唯一写入、失败重试和原路径备份恢复。独立 Hub 安装包包含运维手册与数据库权限脚本。生产目标拓扑仍由 5.5 验收。见 [发布与恢复演练](acceptance.md#数据库发布与恢复演练)。
  - 从 PostgreSQL 的原生只读恢复库生成 SQLite 暂存库，检查回写、权限、写栅栏及幂等重试。完整切回和容量边界继续跟踪。见 [反向暂存验收](acceptance.md#sqlite-sql-045-postgresql-反向暂存)。
  - 反向演练在隔离 SQLite 副本补传原计划分段并继续发布到版本 2。原暂存库继续只读。见 [文档与计划反向迁移](acceptance.md#文档与计划反向迁移)。
  - SQLite 反向演练核对图谱分支与授权，覆盖并发重试、源图谱损坏、目标损坏和已存在路径。完整切回继续跟踪。见 [分支图谱反向迁移](acceptance.md#分支图谱反向迁移)。
  - 反向演练复验记忆的加密正文、已删除与私有边界、MCP 查询和导出，以及隔离 SQLite 副本继续解决原文件冲突。见 [记忆与检索反向迁移](acceptance.md#记忆与检索反向迁移)。
  - 双向暂存验证 SQLite 规则发布及 Runner 历史回读。原请求可重放，换用同一 Agent 的另一凭证会被拒，第二次 PostgreSQL 暂存保留原生请求指纹。正式接写继续跟踪。见 [规则与 Runner 历史验收](acceptance.md#规则与-runner-历史反向迁移)。
  - 隔离 SQLite 副本重放任务编辑、释放和历史审批时保留任务快照、事件游标与待回写状态。再次转出保留历史结果。见 [任务命令回执反向迁移](acceptance.md#任务命令回执反向迁移)。
  - SQLite 返回暂存库用原生 PostgreSQL 回执完成批量审批重放，并确认无新写入。隔离副本再次转出保留原生审批回执及源租户范围。见 [原生审批反向迁移](acceptance.md#postgresql-原生审批反向迁移)。
  - 原生建单的隔离续写复验保留任务快照和事件游标，再次转出保留两种建单形态的指纹和响应字节。见 [原生建单反向迁移](acceptance.md#postgresql-原生建单反向迁移)。
  - 隔离 SQLite 副本从返回的待回写清单继续写入真实 Git 工作区，并拒绝以领取次数替代提交代次的确认。见 [提交代次与回写](acceptance.md#提交代次与回写反向迁移)。
  - 隔离 SQLite 副本复验同一历史交接并发续领只分配一次，归还后重试返回续领失效。再次转出保留历史续领状态及原生领单密文。见 [领单与历史交接反向迁移](acceptance.md#领单与历史交接反向迁移)。
  - 故障注入证明 PostgreSQL 交接已提交时，失败续领能在隔离 SQLite 副本继续，重复请求共用同一租约。见 [原生交接与续领反向迁移](acceptance.md#postgresql-原生交接与续领反向迁移)。
  - 第二次转出的 PostgreSQL 目标实际接写后重放交接和续领，任务快照保持一致。源 PostgreSQL 正式封存与 SQLite 独占接写继续跟踪。见 [原生交接与续领反向迁移](acceptance.md#postgresql-原生交接与续领反向迁移)。
  - 返回暂存复验拒绝不匹配的 Owner、缺失的写入栅栏和被改动的目标任务行。见 [返回暂存权限与完整性](acceptance.md#返回暂存权限与完整性)。
  - 在隔离真库验收返回源封存、唯一 SQLite 激活及原路径恢复。生产拓扑和容量仍按 5.5、8.4、8.5 验收。见 [封存与独占接写](acceptance.md#postgresql-封存与-sqlite-独占接写)。
  - PostgreSQL 最小权限已验证。运行角色无法修改迁移账本、切换回执、项目事件或已有命令回执，也无法执行 DDL 或切换至所有者。只读角色完成备份，普通所有者恢复后重新授予业务权限。见 [PostgreSQL 数据库角色与权限验收](acceptance.md#postgresql-数据库角色与权限验收)。
  - 已验证 PostgreSQL 同库引擎恢复至独立数据库，并回读凭证、快照、审核回执、待回写项和加密图谱。生产冻结、跨库往返及迁移后回退继续跟踪。见 [隔离库恢复验收](acceptance.md#postgresql-原生备份与隔离恢复)。
  - PostgreSQL 的原生隔离恢复补验加密记忆历史、Agent 私有条目、软删除边界与原回执。见 [目录与恢复验收](acceptance.md#团队记忆目录搜索与导出)。
  - PostgreSQL SQL 023 隔离库恢复保留工作区待审候选，恢复库可独立审批，来源库仍保存旧内容。见 [工作区文件验收](acceptance.md#postgresql-sql-023-工作区文件同步与冲突审批)。
  - PostgreSQL SQL 024 隔离恢复保留文件固定标记，恢复库解锁后可独立清理。见 [文件保留验收](acceptance.md#postgresql-sql-024-工作区文件版本保留)。
  - SQL 025 原生隔离恢复保留持久记忆投影，并通过授权查询回读原正文。见 [索引恢复验收](acceptance.md#postgresql-sql-025-持久记忆检索与重建)。
  - SQLite → PostgreSQL 暂存的记忆版本、权限、删除和检索均已在真实数据库对照。注入检索写入失败后，记忆与暂存回执整体回滚。正式接写和反向恢复仍待验收。见 [记忆跨库验收](acceptance.md#跨库记忆版本与文件冲突)。
- [ ] 8.6 汇总真实客户端、双机、Runner、数据库、安装包的证据，更新 OpenSpec、HTML 验收页和数据库支持清单。SQLite 与 PostgreSQL 优先完成核心闭环，再执行 MongoDB 与 ScyllaDB 的最终真库验收。逐个引擎确认门禁再发布。
  - [数据库支持范围](../../../docs/mantis/architecture.md#支持范围与升级路径)已列出每个引擎的部署用途、真库证据和仍需满足的发布条件。跨主机容量及托管四库门禁继续跟踪。

## 9 原架构的验收追踪

| 条目 | 研发任务 | 必备验收 |
| --- | --- | --- |
| US-01 | 4.1、4.2 | 同一 change 重导保持任务身份、冲突指纹可追溯 |
| US-02 | 2.2、4.3 | 并发同任务只有一个持有者，依赖任务按项目规则领取 |
| US-03 | 4.3、4.4、8.2 | 续租、快照及旧 lease_generation 响应可复现 |
| US-04 | 1.4、4.3、8.2 | 默认回收窗口、系统笔记、空闲停止续租及第 5 次过期 |
| US-05 | 4.4、8.2 | 第二台机器收到快照、笔记、相关文档和未推送提醒 |
| US-06 | 2.3、4.5 | 待审状态、交接笔记和回执一起可见 |
| US-07 | 4.12、4.13 | 另一台授权机器能读取和索引文档与证据 |
| US-08 | 4.8、4.9、4.10 | 实时看板、断线补读、活动列表、通知和托盘 |
| US-09 | 4.6、8.2 | 审核通过后回写，审查文件冲突，保留格式 |
| US-10 | 4.11 | 多个项目复用同一规则集并核对版本和覆盖来源 |
| US-11 | 3.3、3.8、4.11 | Agent 从 MCP 获取项目及客户端生效规则 |
| US-12 | 3.4、3.5、3.7、8.1 | 最小授权、轮换、撤销窗口、使用及审计 |
| US-13 | 4.12、4.13 | 跨机检索、旧版本和并发写冲突，撤权后内容不可见 |
| US-14 | 4.12、8.5 | 五类配置与记忆文件在不同工作目录恢复 |
| US-15 | 4.5、4.7、8.2、8.3 | 继续领单、反馈返工优先和 Runner 关联完整 |
| US-16 | 3.6、3.8 | 重复注册码拒绝，whoami 与笔记的登记身份一致 |

[技术详细设计](design.md) · [拟议范围](proposal.md)
