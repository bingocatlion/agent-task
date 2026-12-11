# Mantis Go 详细设计

详细设计 v1.2 · 2026 年 11 月 30 日

本设计对应 [Mantis Go MVP](../../openspec/changes/complete-mantis-go-mvp/proposal.md)。当前实现是 Go Hub、SQLite、MUI 与 Tauri、以及手工命令触发的真实 Runner 派发。本文为发布前新增能力定义状态、事务、权限、异常恢复和验收条件。

## 1 服务装配和模块边界

| 模块 | 输入与输出 | 生命周期 |
| --- | --- | --- |
| Hub 应用服务 | 接收任务、认领、交接和审核命令。写任务状态、事件与关联 | 独立 Go 进程，启动先迁移 SQLite，再提供 REST 和 MCP |
| 派发适配器 | 接收项目与工作流绑定，保留请求标识，调用执行平台。返回运行关联和受权摘要 | MVP 先用人工入口。对账可从服务重启恢复。项目默认关闭自动派发 |
| Mantis 执行平台 | 接收已授权工作流运行，记录运行和节点，分派 Runner。提供日志、产物及取消 | 继承上游 API、Worker、Runner 及部署方式。MySQL 自有迁移账本与发布步骤 |
| 浏览器和 Tauri | 查询任务权限、状态和运行。UI 调用业务命令 | React + MUI 共用页面。Tauri 控制 sidecar，浏览器走 HTTP |
| 外部 HTTP 客户端 | 发起已授权运行、按 ID 查询、取受权证据。Hub 按需接入 | ZYMI 服务端分别注入两侧凭证，控制台从自己的服务取数据 |

Hub 不读取执行平台数据库。执行平台不直接写 Hub 数据库。外部系统通过对象 ID 和版本关联。OpenSpec 工作区文件只在有仓库工作区的同步进程修改。

## 2 任务状态和事务范围

| 操作 | 前置条件 | 事务写入或返回 |
| --- | --- | --- |
| 导入 | Owner 对项目有权限。change、任务键和依赖可解析 | 以项目、change、任务键去重。写计划及新增任务。保留当前已有任务内容、状态和认领 |
| 领取 | todo、依赖可用、项目与 Agent 授权有效，且没有等待对账的外部执行占用 | 一次提交任务、认领人、代次、到期时间与事件，返回最新恢复上下文和租约凭证 |
| 续租与快照 | Agent 持有当前认领。依次检查项目、Agent、凭证、代次和到期时间 | 更新时间或写快照，提交后返回新的到期时间。旧认领返回 LEASE_LOST |
| 回收 | 当前租约已到期 | 清认领，写系统笔记和事件，任务回 todo 或超限后 blocked。未决外部运行保留对账占用 |
| 交接 | 有效认领和稳定 request_id | 同一事务写说明、快照、状态、事件并清租约。提交后可择下一个任务。重复请求返回原结果 |
| 审核 | 任务处于 review，审核者有权，匹配提交版本/轮次且不同于执行主体 | approve 转 done 并登记同步事项。reject 记录反馈、回 todo、优先回流。重放返回原结果 |
| 回写 | 源任务仍为审批完成且同步版本有效，来源路径和指纹唯一匹配 | 工作区原子替换文件后确认。重复执行可确认已勾选。冲突保持源文件并记录原因 |

依赖策略保留项目现有的 review 或 done 选择。上游在 review 时解锁的项目，要在打回后撤回待领资格，并向在途下游提示。生产默认租约 30 分钟，扫描 30 秒，stdio 活跃会话约 10 分钟续租。Hub 以服务端时钟核对到期和认领代次。现有租约规则由历史规格定义，新增审核轮次和外部运行占用规则由本次 MVP 变更验收。

## 3 计划 文件与数据所有权

| 数据 | 控制边界 |
| --- | --- |
| projects、plans、tasks、task_deps | Hub 保存项目内规划与运行状态。项目与 change 是现有导入定位键 |
| agents、enrollments、task_notes、snapshots | Hub 保存授权身份、单次注册、进度和接手材料。绑定项目并审计写入 |
| documents、rules、rule_bindings、memories、events | Hub 保存历史及项目访问边界。文件备份按白名单和项目权限恢复 |
| dispatches 及计划新增关联记录 | Hub 保存原任务、认领代次、派发请求、绑定快照、run ID 和对账状态 |
| LOOP runs、nodes、artifacts | 执行平台记录运行事实、执行资源、日志和不可变产物。对外返回稳定 ID |
| ZYMI TestRun 与审批 | ZYMI 保存测试运行、候选修订、正式证据与测试验收，引用外部任务及运行 ID |

数据库迭代使用新版本 SQL。Hub 从版本 3 开始记录 SQL 审计。版本 4 新增审核回执，版本 5 新增回写冲突状态，版本 6 新增派发绑定与输入快照，版本 7 新增派发任务代次索引，版本 8 新增取消意向与待释放状态，版本 9 新增项目自动派发策略和在途唯一约束。新迁移应把结构变化和成功账本原子提交。清理、备份和导入须维护既有任务引用。SQLite 单实例在 MVP 内验收。PostgreSQL 后续要通过同一原子领单、事务失败、授权和升级合同。

### MVP 增量数据合同

| 记录 | 拟新增的键和写入约束 |
| --- | --- |
| Hub 执行绑定 | project_id、binding_id、version、instance_id、execution_project_id、workflow_id、target_id、enabled。项目与绑定组合唯一。当前版本作为发起快照 |
| Hub 派发 | 复用现有 project 与 request_id 主键。增加 dispatch_key、input_hash、binding_version、attempt、reconcile_state、last_checked_at。dispatch_key 唯一，按对账状态及下次检查时间索引 |
| 平台运行关联 | execution_project_id、dispatch_key、input_hash、run_id、created_at。项目内派发键唯一，关联写入和发布运行共用事务或等价持久提交 |
| 审核提交 | task_id、submission_revision、submitted_by、reviewed_by、review_request_id、verdict。一次提交最多生效一个结论，同请求返回原回执 |
| 文件同步 | project_id、task_id、submission_revision、source_fingerprint、status、acknowledged_at。任务和审批版本合成唯一键，只有当前审批版本可以确认 |

以上为实现合同。迁移时根据现有表结构决定扩列或新增表。派发与审核的完整凭证和原始请求密钥不写日志。

## 4 派发与对账设计

### 4.1 目标绑定和请求标识

Hub 项目绑定允许的执行实例、执行项目、工作流和执行目标。绑定版本变化前后各自可追踪。发起时记录绑定快照和有效输入摘要。凭证从服务端配置取得，页面和任务输入不能提供任意目标 URL 或平台凭证。

保留现有 request_id，用于 Hub 调用方安全重试。为一次获准派发持久化唯一 dispatch_key，绑定项目、任务、认领代次与目标。执行平台用该键对运行创建去重。稳定键可查询所属运行。相同键和输入重放返回同一 run ID，输入不同返回冲突。执行侧必须在事务或等价持久机制内登记运行及关联后才允许 Worker 观察到该运行。

### 4.2 状态与允许的动作

| 状态 | 来源 | 允许动作 |
| --- | --- | --- |
| submitting | Hub 已持久化派发，还未关联 run ID | 以同键发送或者查执行平台。创建请求结果未知时进入 unresolved |
| unresolved | 请求超时、进程中断或回执无法核对 | 后台或授权运维按 dispatch_key 对账。保持任务占用，禁止启动新的任务尝试覆盖 |
| running | 已核对实际项目、工作流、Runner 和 run ID | 轮询、在授权下请求取消和记录状态。重复回执只更新有效代次 |
| succeeded | 运行完成且证据可读，认领仍有效 | 关联证据并将原任务置为 review。重复完成保留同一结果 |
| failed 或 cancelled | 已确认平台失败或取消终态 | 为有效任务记录证据并转 blocked。新派发由有权用户或明确策略重新建立 |
| stale result | 旧代次回执或权限已撤销 | 记录对账观察。当前任务、审核与同步权限保持按当前代次执行 |

Owner 发起取消或撤销 Agent 时持久化取消意向。平台按项目和键核对原工作流、Runner 及 run ID。尚未创建的派发在平台原子封存键，连迟到的创建也会被拒。已有运行继续等待节点、子运行及 Runner 终态。Runner 租约超期只表明失联，任务继续占用。旧执行结果留作证据。对于当前代次已失去租约的任务，Owner 可在核验终态后释放为 blocked，再选择重派已失败或取消的任务。重派前复核平台状态，下一次认领增加代次并生成新键。已终态的键控运行只能通过 Hub 的新尝试重派。

### 4.3 故障用例

| 故障点 | 重启后动作及验收 |
| --- | --- |
| 保存 Hub 记录前断开 | 重复请求从持久状态恢复或安全重建一条记录 |
| 平台已创建运行但响应遗失 | 按 dispatch_key 查到原运行并登记，平台实际运行计数仍为一 |
| 回执已关联后进程退出 | 从 run ID 续查，派发键、原任务和代次保持一致 |
| 对账期间租约到期 | 禁止由新尝试启动重复执行。授权操作可解除已确认的外部占用 |
| 完成回执重复或迟到 | 终态写入幂等。当前审核轮次和任务保持正确 |
| 取消请求结果未知 | 保留取消中状态，轮询实际终态或要求处理 |

## 5 HTTP MCP 和 UI 合同

### 主题应用

Hub 和执行平台入口都装配 `MantisTheme`。第一次渲染读取当前系统模式、语言与存储偏好，解析出当前模式，再从皮肤注册表获取语义色。选中预设后刷新 MUI ThemeProvider 和浏览器 `theme-color`。两种模式各保存一个允许的 ID。存储不可写时，当前页面仍即时生效。相同来源标签页由 Web Storage 事件同步。恢复默认将两种模式的皮肤重置为绿色，并启用跟随系统。


| 接口面 | 现有入口或 MVP 增量 |
| --- | --- |
| Hub 查询与协作 | 现有 `/api/hub/v1/projects/{project}/tasks`、任务详情、事件游标、`/tasks/next`、`/tasks/handoff`、`/tasks/review`。新增审核并发保护与派发摘要 |
| Hub 派发 | `POST /api/hub/v1/dispatches/bindings`、`/dispatches/submit` 与 Owner `/dispatches/reconcile`。由 Hub 核验执行和取消证据 |
| Mantis 执行平台 | `POST /api/runs`、`GET /api/runs/{id}`、`POST /api/runs/{id}/cancel`。受控派发另有 `POST /api/runs/dispatch`、项目授权的 `GET /api/runs/by-dispatch-key/{key}` 与 `POST /api/runs/dispatch/{key}/seal` |
| MCP | `/mcp` 和 stdio 复用相同身份、权限与任务结果。按已授权能力提供领单、续租、交接、规则和记忆 |
| ZYMI | Rust 服务端将本地项目及任务映射到 Mantis 对象。向 Console 返回受权状态、摘要及证据引用 |

### MVP 接口增量

| 请求 | 参数及结果 |
| --- | --- |
| 平台 `POST /api/runs/dispatch` | 驳回缺少 dispatchKey、projectId 或 runnerId 的请求。服务端计算输入摘要，同键同内容返回原 id，同键异参返回 409。使用独立路径能使旧平台明确拒收受控派发 |
| 平台 `GET /api/runs/by-dispatch-key/{key}` | 按登记项目查询。返回关联运行及 `dispatchSettled`。未找到返回 404，原子封存的键返回 410 `dispatch_key_sealed` |
| Hub `POST /api/hub/v1/dispatches/reconcile` | 仅 Owner。通过 `project`、`request_id` 与 `action` 检查、取消、释放或恢复任务资格。`cancel_requested` 和 `release_pending` 分别显示待确认的取消和待授权处置 |
| Hub `GET /api/hub/v1/projects/{project}/tasks/{task}/dispatch` | 返回与指定任务对应的运行状态、Runner、工作流、证据摘要及深链。项目写 Agent 可读取已授权目标。请求派发可携带 `task_id` 与绑定版本，重开页面后原 Agent 用现有 `request_id` 恢复 |
| Hub `POST /api/hub/v1/dispatches/auto-policy` | 仅 Owner。使用项目内的写 Agent、绑定 ID 和当前版本启用自动派发。停用阻止未开始的创建，保留已提交运行的对账路径 |
| Hub `GET /api/hub/v1/projects/{project}/dispatches/{request_id}` | 返回 task_id、attempt、可公开状态、run_id、结果引用、需要的后续动作。隐藏凭证与未授权的运行细节 |
| Hub `POST /api/hub/v1/tasks/review` | 延续 task_id、project、verdict、note。新增 expected_submission_revision 与 review_request_id。陈旧版本返回 409，重复成功返回原审批记录 |
| Hub `POST /api/hub/v1/openspec/ack` | 用审批版本与文件指纹确认回写。重复确认同一回写返回已有结果。冲突响应保留原审批和受权说明 |

审核扩展已接入现有 REST、MCP、CLI 和 MUI。旧客户端可审核尚未审核过的提交。任务被打回并重新提交后，必须提供当前提交版本和稳定请求 ID。MUI 任务详情已接入手动派发及对账面板，写 Agent 执行已授权目标操作，Owner 处理取消和占用。

接口保留现有状态与错误码。关键失败区分 FORBIDDEN、LEASE_LOST、版本冲突与派发待对账。具体增量路径、状态码和字段先在 OpenSpec 和契约测试中固化。UI 区分未派发、运行中、待对账、待审核、完成和回写冲突。状态先读取服务端再显示。会话失去权限后刷新或退出当前视图。日志与附件使用已获权的链接。

MongoDB 等待可写主节点超时会返回 HTTP 503 `STORAGE_UNAVAILABLE`。已尝试提交且结果无法确认的带键写入返回 HTTP 503 `COMMIT_UNKNOWN`，客户端用原 `request_id` 和参数对账。

### ZYMI 试点映射

ZYMI 以组织 ID 和项目 ID 定位服务端启用的集成绑定。绑定保存执行实例、平台项目、工作流、Runner 和凭证引用。需要 Agent 协作时另存 Hub 实例和 Hub 项目。浏览器只传 ZYMI 项目、任务和请求 ID，外部地址、凭证和项目范围从已授权的绑定取得。发起、查询和取证各自核对当前项目权限，撤权后停止返回已有证据。

ZYMI 已有 Web 测试配置按项目保存已批准的 `repository`、`commit_sha` 与 `artifact_sha256`。试点用此三元组冻结 Web 候选。在 ZYMI 持久保存本地任务、冻结候选、绑定版本和派发键后，才调用平台 `POST /api/runs/dispatch`。请求超时后用 `GET /api/runs/by-dispatch-key/{key}?projectId=…` 对账，使用同一键和同一请求内容恢复。外部 run ID 按返回的项目范围核实后写入原记录。下载产物使用该运行返回的产物 ID，并经 ZYMI 服务校验项目范围后代理读取。

ZYMI Web 试点以已有正式测试运行 ID 作为本地任务 ID，在 PostgreSQL 中保存派发关联、可选的 Hub task ID 和人工决定。正式 TestRun 使用 ZYMI Runner 执行冻结候选。运行详情分别显示 Mantis 工作流状态、ZYMI Runner 结论和人工审批状态。项目负责人才能签收，批准要求正式测试通过且工作流成功。失败报告和正式决定引用候选摘要、试点任务与外部 run ID，下载时复核当前项目权限。

## 6 部署恢复与可观测性

本地桌面随 Tauri 安装包启动 Go Hub sidecar，首次建立数据目录和 Owner 凭证。随包提供 MUI 构建、SQLite 驱动和默认回环地址。独立 Hub 可直接托管静态 Web 和 API。团队实例经 HTTPS 调用各自服务，子系统分别健康检查和升级。工作流执行平台使用既有 Runner 与沙箱部署方式。

MVP 保留现有打包、数据库初始化、升级和状态检查命令。升级演练保存旧库、SQL 审计输出、恢复校验和运行关联。观测日志带 project、task、attempt、dispatch、run、request 和迁移版本。业务记录按权限查询，凭证、租约密钥和敏感内容在日志中脱敏。至少量化等待对账数、租约回收、重复提交拒绝、Runner 报错和回写冲突。

当未来确需单进程 Rust 宿主时，可以通过 cgo 将 Go Hub 核心封装为 C ABI，由 Rust 负责进程和 HTTP 生命周期。该预研独立于 Go MVP。本机 Agent、完整执行平台与沙箱仍按各自进程边界运行。

## 7 测试与追溯

每项关键场景用固定输入、独立任务与真实权限验证。单元覆盖状态、时序和版本，契约覆盖 HTTP/MCP 与存储边界，集成覆盖真实 SQLite、进程中断和 Runner。产品验收跑双机接力、审核、回写、本地安装和 ZYMI 试点。缩时用例、运行环境、使用的真实组件和证据分别记录。

[产品方案](product.md) · [技术架构](architecture.md) · [开发指南](development.md) · [OpenSpec MVP 任务](../../openspec/changes/complete-mantis-go-mvp/tasks.md)

## MVP 阶段归属

SQLite 062 提供独立的项目阶段 ID 和显示名。OpenSpec change 保存默认阶段，任务可以单独覆盖，也可恢复继承。旧记录默认未分配。阶段不改变 checklist 坐标、依赖、执行租约或 run ID。

在计划页选择 tasks.md、change 和阶段后，预览并确认。CLI 支持 `import -mvp-stage mvp-1 -mvp-stage-name 核心协作`。无阶段重导保留默认值与任务覆盖；已有默认与请求阶段冲突时，使用显式计划归属修改。相同导入请求 ID 携带不同阶段会返回冲突。

Hub 通过 `mvp_stages` 能力声明支持。Owner 可向 `POST /api/hub/v1/mvp-stage` 提交 project、change 或 task_id，以及 stage 对象。单任务设置 inherit=true 可清除覆盖。API 与 MCP 的计划、任务和领单结果包含可选的 mvp_stage。项目进度可从 `GET /api/hub/v1/projects/{project}/mvp-stages` 或 MCP 工具 `list_mvp_stages` 读取。按有效阶段汇总全部任务；分子仅包括当前 done 且具有批准记录的任务。写回数以成功确认事件和当前同步状态为准。源文件自带的勾选不计为 Hub 批准。

本轮范围为 SQLite，其他驱动的 MVP 阶段适配待开发。有阶段数据时，向未支持该数据合同的后端切换将被拒绝。
