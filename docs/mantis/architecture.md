# Mantis Go 产品与技术架构

架构设计 v1.2 · 2026 年 11 月 30 日

**Mantis 由任务中心和工作流执行平台组成。** Mantis Hub 负责任务计划、Agent 协作和审核。Mantis 执行平台负责 LOOP、Worker 和 Runner。

[独立产品方案](product.md) · [详细设计](detailed-design.md) · [Go 开发指南](development.md) · [OpenSpec MVP 开发任务](../../openspec/changes/complete-mantis-go-mvp/tasks.md)

## 架构决定

- 服务端以 Go 为主线。Hub 保持独立模块和可部署服务。Mantis 执行平台继续使用从上游继承的工作流、Worker、Runner 与 API。
- 团队版目标是在同一产品入口呈现任务与运行。首期通过 HTTP 编排和项目映射接通两个进程，后续按业务需要共享登录入口。Hub 保存协作任务及审核，执行平台保存运行、节点和产物。
- 本地版沿用 React + MUI 与 Tauri。默认由桌面应用拉起 Go Hub sidecar，SQLite 随应用启动。若未来要求同一进程，评估将 Go Hub 的窄接口封装为 C ABI 供 Rust 宿主调用。
- ZYMI/ZYMIX 测试工作台保留 Rust 服务，通过 HTTP 接入 Hub 与执行平台。测试、证据和最终签收由 ZYMI 管理。

## 现状与建设范围

| 问题 | 已有能力与 Mantis 的目标 |
|---|---|
| Hub 能否独立部署 | 当前已验证为独立 Go 进程。执行平台可按既有 API、Worker 和 Runner 形态部署。 |
| 打开 Tauri 能否启动本地版 | 已验证 Apple Silicon macOS 安装包自动启动 Go sidecar、创建 SQLite 与 Owner 凭证并进入后台。本地 Hub 开箱仅需桌面安装包。 |
| 执行平台能否远端部署 | 上游支持容器部署、远端 Web、多个账号以及独立 Worker 和 Runner，现有生产持久化使用 MySQL。 |
| 能否把一个实例给多个独立团队 | 上游定位为可信团队，其文档说明登录账号可以列出实例内的项目、需求和运行。Mantis 共享 SaaS 需新增并验收租户隔离。 |

小团队要跨网访问、持续接单或避免依赖某台个人电脑时，也可部署到局域网主机、NAS、内网服务器或云主机。部署位置取决于访问和可用性，租户隔离取决于成员间的信任边界。

[上游部署说明](https://github.com/Tencent/LoopForge/blob/main/docs/deployment.md)　[旧版本本地运行说明](https://github.com/Tencent/LoopForge#loopforge-local)　[Tauri Sidecar 文档](https://v2.tauri.app/develop/sidecar/)

## 产品架构

### 服务对象与价值

| 使用者 | 主要操作 | 完成标准 |
|---|---|---|
| 个人开发者 | 打开桌面端，导入当前仓库任务，连接本机 Agent | 本机可创建、认领、审核并恢复任务 |
| 小型研发团队 | 共用项目看板，配置多个 Agent，按项目审阅交付 | 一条任务能在两位成员的机器之间接力，有完整归属和时间线 |
| 平台管理员 | 管理账号、项目、执行机、凭证、备份和升级 | 能撤销单个 Agent，发现故障并恢复数据 |
| 多团队运营方 | 配置组织、租户和配额，审计访问与执行 | 每个团队只获得所属租户的数据和运行资源 |

### 产品组成

**任务中心**提供项目、仓库、OpenSpec change、任务树、依赖、优先级、看板、审核队列和交接记录。Web 和 Tauri 使用同一套管理后台与接口。

**Agent 与知识**提供 Agent 注册和在线状态、项目授权、规则下发、项目与任务记忆、整文件备份及恢复。规则由人维护和发布，记忆由 Agent 记录，审核后的经验可复制为规则草稿。

**执行工作台**复用上游工作流、执行角色、Runner、日志、产物和审批能力。已支持命令行派发、按项目启用自动派发、结果回传及恢复。Mantis 的 MUI 导航可切换 Hub 和执行平台，项目运行可跳回原任务或打开授权运行。任务详情提供手动派发、证据、对账和取消。更完整的执行页面继续分批迁移。

**管理后台**集中呈现成员、项目权限、Agent 凭证、审计、执行机、备份和版本。当前平台和独立 Hub 提供各自的账号或凭证入口。团队版统一登录按后续阶段交付。

## 页面与协作流程

| 页面 | 首版用户动作 | 后续扩展 |
|---|---|---|
| 项目与任务看板 | 导入任务、筛选优先级与状态、查看认领人和依赖 | 任务组进度、保存视图、拖拽排序 |
| 任务详情 | 读任务、看最新快照、交接笔记、反馈与执行人 | 文件版本、差异、关联 LOOP 运行与日志 |
| 审核队列 | 通过或打回并留反馈 | 批量审核、通知、执行证据 |
| Agents 与接入 | 注册、查看在线状态、发放和撤销凭证、复制 MCP 配置 | 注册码、轮换、机器分组和统计 |
| 规则与记忆 | 查看适用项目规则，检索历史经验 | 规则发布、版本锁定、文件备份冲突处理 |
| 本地与平台设置 | 查看服务状态、切换本地或远端连接、备份 | 导出迁移、执行机配置、租户配额 |

### 手动协作

负责人创建项目并导入 OpenSpec change。Mac 上的 Codex 通过 MCP 领取已就绪任务，把可访问的 Git 提交、剩余事项和下一步写入快照。若它掉线，Hub 收回过期租约。另一台机器上的 Agent 重新领到任务时能用这些证据继续。提交审核后，前一个 Agent 可以领取下一项。审核者在工作台异步通过或打回。

### 平台执行

操作者可用 CLI 指定项目、工作流与请求 ID。Owner 也可为项目启用固定绑定版本下的自动派发。Hub 领取就绪任务并启动 Mantis 执行平台的 LOOP。成功后将运行 ID、Runner 和输出摘要回传原任务并进入人工审核。运行进度和 PR 证据的网页呈现按后续任务交付。Hub 审核决定任务结论，LOOP 的人工关卡按模板负责节点审批。

### 产品验收指标

试点记录从导入到首次领取的时间、掉线后恢复所用时间、重复有效认领数、具备可用快照的任务比例、审核等待时间，以及自动执行从排队到完成的时间。重复有效认领目标为零。其他阈值由试点负载和使用反馈确定。

## 技术架构与部署形态

### Hub 与执行平台的服务边界

桌面端或浏览器 → Hub REST　　外部 Agent → Hub MCP

Hub 派发适配器 → Mantis 执行平台 REST → LOOP 引擎 → Worker 或 Runner → 运行证据回传 Hub

| 组件 | 责任与调用方向 |
|---|---|
| Mantis 执行平台 | 提供平台账号、项目和运行 API。沿用上游的执行与部署机制。 |
| Hub 核心 | 持有任务、依赖、认领、租约、快照、审核、规则与记忆。REST 和 MCP 连接同一服务层。 |
| 独立 Hub 服务 | 装配同一个核心、数据库、身份来源、调度回收和任务 Web。可以独立运行和升级。 |
| LOOP 引擎和执行适配器 | 适配器持 Hub 的有效认领，发起 LOOP，关联运行，回写证据。Worker 与 Runner 执行流程节点。 |
| Tauri 桌面端 | 打包同一套 MUI 管理后台，提供本地服务启停，也可连接远端 HTTPS API。 |

**集成方式。** 团队版首期分别启动 Hub 与执行平台，使用项目映射和各自的服务凭证。可用同源网关做统一产品入口。后续如共享登录，网关经可信内部通道传递可验证的短期身份，Hub 仍校验项目、资源和动作。身份接入与平台派发都通过对外契约演进。

| 部署形态 | 运行方式 | 数据与能力 |
|---|---|---|
| 桌面本地 | 打开 Tauri，自动启动 Go Hub，进入 MUI 管理后台 | 内置 SQLite、本地文件和数据库任务队列。本机 Agent 走回环 MCP。 |
| 独立自托管 | Hub 单进程起在常开电脑、NAS 或服务器 | 当前使用 SQLite，可接多机 Agent。PostgreSQL 与外部身份接入待建设。 |
| 团队集成 | Hub 与 Mantis 执行平台独立进程，可用同站点代理，按需部署 Worker 和 Runner | Hub 使用 SQLite，执行平台的标准部署使用 MySQL。 |
| 共享 SaaS | 网关、平台、Hub 与隔离执行机，按吞吐和可用性拆分 | 完成租户隔离后开放。队列、缓存和对象存储按规模引入。 |

每个项目只有一个任务写入权威。桌面和浏览器连接同一服务时共享数据。跨实例迁移采用显式导出、导入与一致性校验，作为后续运维功能。

### ZYMI 和 ZYMIX 接入

ZYMI 保留一个面向用户的测试工作台。在需要 Agent 接力时，Rust 后端调用 Mantis Hub 的 `/api/hub/v1`。发起自动化流程时调用 Mantis 执行平台的 `POST /api/runs`，通过 `GET /api/runs/{id}` 查询状态和按权限获取产物。普通测试直接交由 ZYMI Runner。浏览器通过 ZYMI API 获取授权后的状态和证据。

| 业务对象 | 权威来源 |
|---|---|
| 测试计划、用例、候选修订、设备池、正式证据及验收结论 | ZYMI |
| Agent 协作任务、认领、交接、快照和任务审核 | Mantis Hub |
| LOOP 运行、节点状态、日志和运行产物 | Mantis 执行平台 |

ZYMI 保存本地项目、任务、外部项目、Hub task_id 和执行 run_id 的关联。调用端在服务端管理实例、项目与工作流映射、凭证、请求 ID 和权限。外部工作流的成功状态作为测试任务的输入，正式测试结果和签收由 ZYMI 独立记录。首条接入保持人工触发，覆盖超时对账、重复请求、迟到结果和跨项目访问。

### 可选单机单进程

桌面默认使用已验收的 Tauri + Go sidecar。若交付明确要求单机且只保留一个应用进程，可将 **Mantis Hub 核心**封装成带 Go runtime 的 C ABI 库，由 Rust/Tauri 宿主通过 FFI 调用。C ABI 从少量稳定入口开始，约定初始化、关闭、错误、缓冲区所有权和执行线程。Rust 宿主负责路由和应用生命周期。Go Hub 继续管理 SQLite、迁移、租约和应用服务，数据仍保存在本机。

此形态仍待验证，需要抽出可重入的 Hub 启停入口，验收内存归属、并发、异常隔离、后台任务关闭和目标平台打包。它覆盖单机 Hub。Mantis 执行环境、Runner、沙箱和外部 Agent 进程按各自部署形态运行。 [Go 构建模式](https://pkg.go.dev/cmd/go#hdr-Build_modes)

## 任务状态与 Agent 协议

| 状态 | 主要动作及约束 |
|---|---|
| 待办 todo | 选择已满足依赖且未被认领的任务。按优先级、排序、返工优先和 Agent 能力筛选。 |
| 执行中 doing | 只有持有效认领的 Agent 可续租、写快照或交接。所有写入校验 Agent 身份、认领令牌和过期时间。 |
| 阻塞 blocked | Agent 记录原因和已完成工作。授权人工解除或调整依赖后回到待办。 |
| 待审 review | 提交交接笔记、快照和证据。Agent 可立即领取下一项。打回后带反馈并优先交回原 Agent。 |
| 完成 done 或取消 cancelled | 支持授权人工重开并留审计。取消对下游依赖的处理由显式策略决定。 |

### 认领与恢复的提交边界

领取时在一次原子操作中选择任务、设置认领者、生成令牌或递增认领代次，并记录事件。建议默认租约 30 分钟、心跳约 10 分钟，均可按项目配置。长任务可由客户端代理定时续租。回收器和领取时的检查共同处理过期租约。回收需核对认领代次，避免清掉新的认领。租约期内每次续租和交接都校验当前有效的认领。

交接将笔记、快照、状态变化、认领释放和事件一起提交。若请求同时领取下一项，先完成交接，再另开事务领取，避免无任务或领取冲突时撤销已提交的交接。旧 Agent 收到 LEASE_LOST 后停止写入。Git 外部写入使用可审计的分支策略，保护主分支并阻止旧认领的结果覆盖当前交付。

### 依赖与返工

项目默认允许上游进入 review 后释放下游，也可配为 done 后释放。上游打回时重算下游可领取状态，对已开始的下游发事件。返工优先窗口建议默认 60 分钟，原 Agent 停用时可提前释放。依赖更新预先检测环。同一项目各种客户端使用相同判定。

### 接口概要

当前 MCP 提供 whoami、get_rules、next_task、heartbeat、get_resume_context、save_snapshot、handoff 和 review_task 等工具。Web 和 CLI 使用版本化 REST，提供项目、任务、Agent、文档、审核和事件查询。请求有稳定错误码，交接、导入和派发使用可追踪的请求标识与幂等键。

## 同步与执行集成

### OpenSpec 及交接数据

- 当前 CLI 读取 tasks.md，并按项目、change 和任务键导入。重导保留已有任务正文、依赖、租约及审核结果，新增任务进入同一个计划。
- 任务审核完成后生成待回写记录。持有工作区的同步进程确认任务位置与文本，只勾选对应任务，再向 Hub 确认。文本冲突时保留源文件。
- 快照保存接手续作信息。接手可读取最新快照、笔记及获权文档版本，制品和 Git 提交通过可访问引用交接。
- 扩展方案包括导入 proposal、design、specs 和来源 Git 提交，增加导入差异预览、无编号任务重排冲突处理和大文件对象存储。

### 规则和记忆

当前规则支持发布版本、按项目绑定、锁定版本及按目标 Agent 渲染。SQLite 与 PostgreSQL 的记忆均区分项目、任务和个人作用域，可通过 REST 或 MCP 读取修订、搜索及分页导出。PostgreSQL 把授权与最新可见修订固定到同一读取快照，使用持久摘要索引筛选项目与任务记忆候选，再解密核对正文。SQLite 与 PostgreSQL 023 支持工作区文件备份、冲突审批和恢复。同名文件恢复保留原件，另写恢复文件。规则的细粒度覆盖和托管片段合并按后续需求扩展。

### LOOP 发起与恢复

适配器以任务 ID、认领代次和请求 ID 记录派发。平台在一笔事务内保存派发键和运行。回执丢失后 Hub 按原项目和派发键对账。项目自动派发默认关闭，复用人工路径的绑定、租约、去重和终态核验。禁用会停止新认领，已提交运行仍可按原授权继续对账。

LOOP 执行租约由执行平台管理，任务租约由 Hub 管理。回写时再次核对当前认领。已验收的成功运行提交 review，失败或取消保留证据并进入 blocked，旧租约的结果不能覆盖新认领。后续增加撤销后取消传播、进程重启恢复及明确的重派门槛。

[上游运行 API 和内部租约边界](https://github.com/Tencent/LoopForge/blob/main/docs/api/README.md)

## 身份权限与接口安全

| 主体 | 身份来源 | 权限处理 |
|---|---|---|
| 团队成员 | 执行平台账号。Hub 当前使用独立身份，统一登录为后续改造 | 权限由项目角色、任务动作和租户范围共同决定 |
| 本地用户 | 本机首次初始化的 Owner | 区分本地会话和 Agent 凭证，凭证保存在系统钥匙串或受保护目录 |
| 独立团队用户 | 独立 Hub 接可信身份网关或配置 OIDC | 映射不可变用户 ID 和成员关系，按部署选择身份来源 |
| 外部 Agent 或执行适配器 | 注册的 Agent 或服务身份及对应的 Token | 按项目、资源、动作授权，每个凭证可过期、轮换及撤销 |

### 复用路径

当前 Hub 使用本地 Owner、项目级 Agent 凭证和独立权限校验。统一团队账号是后续建设项，届时映射账号及项目成员关系，并保留各执行凭证清晰的身份和授权。个人 Token 映射人的身份，Agent Token 映射具体 Agent 实例，任务认领令牌指向一次执行授权。每次 Agent 写入同时验证身份权限与当前认领。

应用服务和查询都检查项目边界，覆盖项目列表、任务详情、搜索、事件流、产物下载和审核动作。对跨项目或跨租户引用进行校验。记录注册、授权变更、发证、撤销、认领、人工回收和审核决策。持久化只保存 Token 摘要，日志过滤凭据及敏感字段。

### 连接与事件

本地服务默认监听回环地址，桌面端校验启动来源及授权，Agent 使用生成的 MCP 凭证。远端采用 HTTPS 或受管内网接入。团队统一网页登录是后续方案。对接时经可信连接验证网关身份，并由网关剥离外部请求附带的身份头。

现有 Hub 提供按游标读取事件，管理界面可轮询更新。后续长连接按已提交事件游标补读并校验项目权限，游标超出保留期时重新同步。

[上游认证与个人 Token](https://github.com/Tencent/LoopForge/blob/main/docs/api/README.md#认证)　[上游账户边界](https://github.com/Tencent/LoopForge/blob/main/docs/deployment.md#accounts)

## 多数据库架构与迁移

### 以业务操作定义存储接口

Hub 按任务命令、身份、文档和项目事件划分存储边界。任务存储定义领单、续租、回收和交接的事务范围、冲突和幂等语义。各适配器自行管理连接、查询、迁移、索引和错误映射。BlobStore 与搜索可分别选用文件系统、对象存储和检索后端。

关键实体含项目、仓库、change、任务及依赖、Agent 与凭证、认领、快照、笔记、审核、文档版本、事件和运行关联。统一应用 ID 与 UTC 时间。将任务状态及证据保持在同一个可原子提交的后端。跨 Hub 和 LOOP 的交互走持久派发记录、重试和对账。

### 支持范围与升级路径

| 后端 | 使用范围 | 真库证据与发布条件 |
|---|---|---|
| SQLite | Hub 桌面和单实例默认 | 已通过双机 Agent 接力、审核和回写，以及备份恢复。macOS arm64 Tauri 已验收 SQL 009 到 060 自动升级、Keychain 迁移、重启审计及原生 WebView。 [桌面安装与迁移](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-060-macos-安装与-postgresql-验收夹具复验) |
| PostgreSQL | Hub 团队多实例候选 | PostgreSQL 16.16 TLS 的独立安装包通过 SQL 058→059、分权备份及隔离恢复。当前构建在 ECS 的双 Hub 网桥中各用 4 条连接，两轮服务端整体 p95 为 40.6 和 40.0 ms，报告通过二进制摘要复核。两台物理主机已有共享图谱、维护锁及远端恢复证据，跨主机写入和首屏容量仍待通过。 [安装包](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-独立安装包与网桥容量复验) · [当前网桥容量](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#数据库容量报告构建校验) · [物理双机容量](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#恢复连接后的双机协作与容量复验) · [共享图谱](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-双-hub-共享图谱与恢复) |
| MongoDB | Hub 副本集适配器，待目标网络与容量验收 | MongoDB 8.0.32、BSON 030 已通过 PostgreSQL 双向迁移。ECS 同机三成员以 X.509、SCRAM 通过切主与多数派恢复后，两轮标准负载的较慢 Hub 服务端 p95 为 97.5 和 99.6 ms。三台物理主机经 SSH/TLS 通过认证、切主和逐成员多数派恢复。团队私网的目标负载仍待验收。 [认证副本集容量](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-认证副本集容量复验) · [三主机认证与故障](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-三物理主机认证与故障复验) |
| ScyllaDB | Hub 适配器，待团队拓扑验收 | ScyllaDB 2025.1.17、CQL 004 的同机三成员 TLS/RF3 通过七项 HTTP 合同。每成员 2 分片、4096 MiB 的两轮热点建单通过容量，较慢 Hub p95 分别为 83.43 和 93.63 ms。三台独立数据库主机的容量与故障域仍待验收。 [同机复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-三数据库主机容量证据) · [三主机验收入口](../../mantis/deploy/scylladb/README.md#三台数据库主机的容量验收) |
| MySQL | Mantis 执行平台标准数据库 | 沿用执行平台独立的部署和迁移流程。 |

Windows Server 2025 x64 的 Tauri NSIS 安装包已复验 SQLite 首启到 060、SQL 009 到 060 自动升级、重启及损坏账本拒绝。安装后的原生 WebView 登录随包 Hub 并读回迁移项目。报告已按源码提交与工作流运行复核。 [Windows 安装回执](https://github.com/bingocatlion/agent-task/actions/runs/48467626683) · [同版本存储核验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#windows-安装回执独立校验与同版本存储证据)

SQLite 独立 Hub 压缩包已验证 Linux arm64、Linux amd64 和 macOS arm64 的首次启动、SQL 009 到 060 自动升级、重启及损坏账本拒绝。Linux amd64 采用仿真环境，桌面安装从 Tauri 安装包单独验收。 [SQL 060 跨平台安装复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-060-macos-安装与-postgresql-验收夹具复验)

每个 Hub 后端维护独立迁移版本和索引定义，测试空库与上一版本升级。发布门禁校验同一提交和平台运行的四库基础报告、MongoDB 认证与多数派恢复报告，以及 ScyllaDB 三成员报告，核对实际引擎、版本、拓扑及通过、失败和跳过数。[报告门禁](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-认证与多数派恢复发布门禁)

Mantis 执行平台的标准部署沿用上游 MySQL。去掉整个平台的 MySQL 要移植账号、项目、凭证、运行和观测等模块，同时替换安装脚本及专用 SQL。迁移通过停写或可核对的切换窗口做导出、导入与核验。回滚以切换前的快照和明确的数据回放范围为准。

### 数据库版本和启动审计

Hub 在监听前校验 SQLite 的 `PRAGMA user_version` 与 `schema_migrations`，再执行内嵌待迁移 SQL。迁移、版本和成功记录在一个事务内提交。每条记录包含版本、文件名、SHA-256、记录时间及来源。查验后的旧版本登记为 `legacy`，新执行记录为 `applied`。校验不符、新版本库或执行失败时退出。独立执行平台数据库使用它自己的迁移和上线流程。

Mantis 提供 `make mantis-db-init`、`make mantis-db-upgrade` 与 `make mantis-db-status`。已发布的迁移文件按原内容保留。生产升级前先制作一致性备份，恢复演练和失败证据按版本留存。后续新增存储后端须通过同一领单、交接、审计和升级合同。

[上游生产数据源源码](https://github.com/Tencent/LoopForge/blob/fd8d99172e4c56c33c81ce30dc2e0bc616b60ad0/internal/repo/repo.go)　[MongoDB 事务部署要求](https://www.mongodb.com/docs/manual/core/transactions-production-consideration/)

## Web 前端与界面迁移

### 统一使用 MUI 的前端

Hub 管理台使用 React、TypeScript、Vite、Material UI 和 Emotion，浏览器及 Tauri 共用构建。执行平台的 `/execution/` 共用 MUI 主题与导航，项目、需求、运行详情、日志、产物和审批沿用执行平台自身的认证和 API。旧路由与新入口并行发布，其他页面按 [MUI 迁移计划](execution-ui-migration.md) 分批验收。

| 界面范围 | Mantis 实现 |
|---|---|
| 登录和全局导航 | MUI ThemeProvider、AppBar、Drawer、表单与对话框。桌面与 Web 共享浅色、深色、语言与键盘操作规范。 |
| 项目、任务和审批 | MUI Cards、Tabs、Chip、Dialog 和 Data Grid Community。大型列表由服务端分页。看板拖拽可用 dnd-kit，卡片与反馈沿用 MUI。 |
| 聊天、运行和流程 | 用 MUI 实现导航、消息、表单、审批和日志外壳。Markdown、代码编辑、日志虚拟滚动和流程画布可复用专用组件，统一外层样式与交互。 |
| 管理和桌面 | 用户、Token、凭证、Runner、备份、首次启动和远端连接均使用同一 MUI 主题和组件。 |

维护一个可独立构建的 MUI Web 应用，按路由加载任务、执行和管理功能。浏览器和桌面应用使用同一套页面和业务接口。桌面通过主进程桥接，浏览器走 HTTP。界面按后端实际提供的能力开放功能。迁移按路由推进，正式入口包含统一的 MUI 登录、错误页和各业务模块。

### 共用外观与皮肤

`mantis/web/src/skins.ts` 注册各皮肤的浅色和深色语义令牌。MUI ThemeProvider 将令牌映射到主色、文字、边框、页面背景和面板。预览卡使用同一份令牌。Mantis 标志和字标保留绿色，运行状态沿用 MUI 的成功、信息、警告和错误语义色。

显示模式沿用现有偏好键，预设用 `mantis.skins.v1` 保存，一次写入浅色与深色的预设 ID。同源页面通过浏览器存储事件同步。独立域名和 Tauri WebView 保存自己的偏好。系统深浅变化即时切换对应皮肤。注册表校验未知 ID，损坏记录回退到 Mantis 绿。

### 前后端可独立部署

简装模式由 Go 提供管理后台静态资源和 API。独立部署模式将同一构建产物发布到静态 Web 服务，由反向代理将同站点的 /api、/mcp 和事件流转发给后端。前端和后端可独立构建、发布与回滚。确需跨源时按部署配置允许来源、会话策略和事件流访问。

Tauri 打包前端静态资源，由 WebView 加载。桌面壳的进程管理、钥匙串和系统文件操作通过限定范围的原生命令完成。远端模式从应用配置选择服务地址。浏览器的本地入口使用同一个回环服务和会话授权。

[Material UI 仓库](https://github.com/mui/material-ui)　[MUI X Community 许可](https://mui.com/x/introduction/licensing/)　[Tauri 前端构建配置](https://v2.tauri.app/reference/config/#buildconfig)

## 桌面交付与代码组织

### 服务与前端目录

首阶段新增工作集中在 mantis/cmd/mantis-hub、mantis/hub、mantis/web、sdk/rust 和 packages/mantis-sdk。mantis/hub 组织业务、HTTP、MCP 和 SQLite 存储。mantis/openspecfile 处理本地清单。执行平台代码继续位于根 Go module 的 `cmd/` 和 `internal/`。HTTP 适配集中在 Hub 的 CLI 模块。后续在鉴权和项目映射处使用清楚的模块边界，并记录同步过的上游基线。

### 安装应用后直接进入管理后台

1. 安装包带有 Go sidecar、SQLite 驱动和同一套 MUI Web 构建产物。首次打开自动建立数据目录、建库迁移并初始化本地 Owner。
2. Tauri 启动回环 Go sidecar，获得监听地址并完成启动握手后进入管理后台。外部 CLI 和同机浏览器可使用页面给出的地址。
3. 在后台管理项目、任务、审核、Agent Token、规则和备份。复制 MCP 配置即可连接本机 Agent。退出桌面程序时，本地 sidecar 随之停止。
4. 升级前制作可恢复的数据备份。当前 Hub 启动期间完成版本检查与迁移，故障恢复演练和图形化恢复入口属于后续建设。

桌面单机版以零外部服务依赖交付。任务队列、租约和事件存在 SQLite，调度和回收在 Go 进程内运行。安装过程无需准备 Docker、MySQL、PostgreSQL、Redis 或消息队列，也无需终端命令。任务管理可离线使用。

后续如需桌面本机自动执行，优先接本机原生 Agent 运行时。对应 CLI、模型凭据和网络由执行功能管理，启用条件在后台展示。完整 LOOP 功能可在本地路径验收后启用，也可由桌面连接现有团队平台。

[上游管理台](https://github.com/Tencent/LoopForge/blob/main/web/index.html)　[聊天构建配置](https://github.com/Tencent/LoopForge/blob/main/chatbot/vite.config.js)　[Tauri Sidecar](https://v2.tauri.app/develop/sidecar/)

## 团队运维与 SaaS 隔离

### 自托管与远程服务

个人常驻 Hub 可放在家庭主机或 NAS。可信小团队可以在一个服务实例里共用账号、项目和执行机。团队版从单实例起步，使用 HTTPS、可配置回环或内网地址、持久数据卷和标准备份接口。Agent 与 Runner 通过可控的网络通道连接，不需要向公网暴露工作机上的端口。

远端小团队也可用单实例和数据库任务队列。多实例部署时使用经过验证的共享数据库。若吞吐、故障隔离或重试积压要求独立队列，再引入队列服务。缓存与对象存储同样按需配置。明确 API、回收器、执行适配器和 Runner 的故障切换。观测至少涵盖认领延迟、过期回收、演进中的运行、派发重试、事件积压、数据库健康和备份状态。对冲突、到期、派发失败和重试建立按项目的可查询历史。

### 多团队共享的上线条件

| 边界 | 建设要求 |
|---|---|
| 身份与数据 | 组织和租户 ID 映射到身份、项目和存储键。运行、搜索、事件、附件和缓存都按租户过滤或隔离。 |
| 执行环境 | 以租户限制 Runner、沙箱、模型密钥、Git 凭证与出站访问。对不互信的团队，使用独立实例或独立的隔离执行边界。 |
| 资源与运营 | 限制模型用量、并发和产物空间。支持审计、备份、租户级数据导出及恢复。 |
| 验收 | 验证越权读取、写入、订阅、取消运行、获取凭证和下载产物均被拒绝，同时校验日常团队权限仍然有效。 |

默认 Docker 部署使用宿主 Docker socket 的上游设计适合可信环境。SaaS 执行机需要单独隔离并验证信任边界。早期如需服务于两个不互信的组织，可各自部署一套实例并独立管理账号和执行机。

备份应覆盖数据库、文件产物和必要的密钥恢复材料。恢复演练需验证正在认领的任务、运行关联和回收策略。发布前明确恢复点目标、恢复时间目标和实际演练结果。

[上游账号与部署边界](https://github.com/Tencent/LoopForge/blob/main/docs/deployment.md)

## 实施阶段与验收

| 阶段 | 交付 | 验收依据 |
|---|---|---|
| 1 任务中心 | 已交付独立 Go Hub、SQLite、MCP、SDK 与 MUI/Tauri 管理台，覆盖任务协作、文档、规则、记忆和凭证。 | 有双机并发领单、掉线接力、审核与回写记录。默认时间参数已核对，长时行为以注入时钟、缩时进程和原时长首轮续租来验收。 |
| 2 平台执行 | 已验收手动和项目自动派发、真实 Runner 终端执行、审核、丢失回执恢复、取消和执行目标绑定。 | 同键复用 run_id。迟到结果保留证据并受代次约束。停用后，已提交运行可按原授权对账，未派发任务保留待领状态。 |
| 3 ZYMI 接入与运维 | ZYMI Rust HTTP 试点、Go MVP 发布签收、数据库恢复演练。 | 验收一个授权项目的真实运行、证据及权限，复验升级与恢复。 |
| 4 多库与多租户平台 | Hub PostgreSQL 和扩展存储，租户身份、数据与执行资源隔离、配额和运维。 | 双后端通过事务及升级合同。两个租户在查询、运行、订阅和产物等场景维持隔离。 |

以 [验收记录](verification.md) 为完成范围。开发顺序和测试入口在 [Go 开发指南](development.md)。Hub 和执行平台在同一仓库维护，并按各自部署形态交付。

### 首个实施切片

用一份包含顺序依赖和可并行任务的 OpenSpec change 创建计划。配置两份 Agent 凭证，分别从独立会话领取任务、保存可访问快照、模拟第一台掉线并完成接手。负责人在管理台通过或打回，仅通过项自动回写 tasks.md。使用同一组业务验收验证未来支持的数据库后端。

### 上游基线与品牌

上游核验基线主要采用上游的公开 main 文档与提交 fd8d99172e4c56c33c81ce30dc2e0bc616b60ad0 的存储源码。Mantis 是产品总名，Mantis Hub 是任务中心模块。现有 CLI、接口路径、环境变量和 SDK 名称沿用兼容约定。新增 Mantis 代码沿用目标仓库 GPLv3，发行版保留 LoopForge MIT 和第三方组件许可及版权声明。 [本仓库许可说明](../../LICENSES.md)

[上游架构](https://github.com/Tencent/LoopForge/blob/main/docs/architecture.md)　[上游验收范围](https://github.com/Tencent/LoopForge/blob/main/e2e/README.md)　[上游许可](https://github.com/Tencent/LoopForge/blob/main/LICENSE)

## 原文业务场景一至八

本节保留原始 Agent Task Hub 文档的 16 项场景。Mantis 首阶段纳入全部场景。下文的实施进度以 OpenSpec 任务清单和验收记录为准。

| 场景 | 使用者与目标 | 验收依据 |
|---|---|---|
| US-01 OpenSpec 导入 | 负责人将 Agent 写的 change 导入 Hub | 一条命令导入 tasks.md。重导保留已领取和已完成任务。 |
| US-02 原子领单 | Worker 领取依赖已满足的最高优先级任务 | 两个并发 Worker 不会拿到同一有效租约。阻塞项不可领。 |
| US-03 心跳和快照 | Worker 执行时持续保存可恢复进度 | 有效心跳和快照续租。第二台机器能读到下一步和证据。 |
| US-04 宕机回收 | Agent 掉线、用完额度或睡眠时释放任务 | 停止续租后自动回到待办，并记录系统说明。 |
| US-05 跨机接手 | 另一台机器从已有进度继续 | 返回最新快照、交接笔记与任务有关文档。 |
| US-06 交接原子性 | Worker 完成或卡住时提交说明 | 交接说明、状态和必要快照一起提交。 |
| US-07 文档共享 | Agent 上传设计、调研和日志供其他机器读 | 文档可按任务或 change 读取，带访问控制和版本。 |
| US-08 桌面监督 | 负责人看实时看板和所有 Agent 的进度 | 展示任务时间线、当前任务、最新心跳、机器和模型。 |

## 原文业务场景九至十六

| 场景 | 使用者与目标 | 验收依据 |
|---|---|---|
| US-09 OpenSpec 回写 | 负责人希望 done 与原仓库相符 | 审核后自动标记待写，已配置的同步进程更新对应 checkbox，冲突不改原文件。 |
| US-10 共享规则 | 负责人管理多项目可复用规则 | CLAUDE.md、AGENTS.md、Cursor rules 统一维护与引用。 |
| US-11 规则下发 | 新会话启动时获取项目有效规则 | MCP 返回按优先级合并和锁定版本的规则。 |
| US-12 Agent 凭证 | 独立控制 Agent 的项目和读写权限 | Token 可到期、轮换、撤销，可查看最近使用。 |
| US-13 可检索记忆 | Agent 留下项目经验与任务背景 | 新会话可检索授权作用域下的笔记和历史。 |
| US-14 文件备份恢复 | 负责人跨机器恢复本地规则与自动记忆文件 | 支持 CLAUDE.md、CLAUDE.local.md、Claude auto memory、AGENTS.md、Cursor .mdc 的备份、恢复与冲突处理。 |
| US-15 异步审阅 | Agent 提交待审后继续领单 | 反馈可查，返工窗口内优先由原提交者接回。 |
| US-16 一次性注册 | 新机器用注册码获得独立身份 | 注册码只能使用一次，whoami 与审核记录显示相同 Agent ID。 |

任务中心的状态同步以 Hub 数据库为准。OpenSpec change 是规划和源代码检视入口。记忆与规则可以由不同项目和 Agent 按作用域使用。执行能力由 Mantis 执行平台承接，已有单项任务派发验收。

## 原文验收细节

1. 两个 Agent 并发 next_task，拿到两项不同的可执行任务。只有一个可执行项时至多一个成功。
2. 停止续租后，按默认 30 分钟租约和 30 秒回收周期，在 31 分钟内出现回收记录。活跃的 stdio 代理按约 10 分钟自动续租，长任务验收持续 2 小时。
3. Agent B 接到相同任务时，结果携带 Agent A 最后保存的 next_step。
4. Agent A 以旧 claim_token 调 heartbeat，返回 LEASE_LOST。其他活跃写入同样校验当前认领。
5. handoff(review) 的笔记和状态在一次查询中同时可见。claim_next 的重试不会多领下一项。
6. 依赖未满足的项目任务不会被领取。review 和 done 两种解锁策略分别验证。
7. 项目 A 的 Agent 在项目 B 请求返回 FORBIDDEN，列表也不能看到 B。撤销生效耗时目标不超过 1 秒，后续请求返回 401。
8. review 解锁下游时，Agent 提交后可立即领取。打回附带反馈，默认 60 分钟内保留原 Agent 优先权。
9. 一次性注册码签发唯一 Agent ID 和默认 30 天 Token，重复使用被拒。whoami、笔记、快照和记忆使用同一身份。

补充产品验收覆盖多项目规则合并、版本化文档下载、实时任务与 Agent 状态、跨机备份恢复和 OpenSpec 同步冲突。桌面打包与真实双机接入须单独记录。计时证据区分注入时钟、缩时真实进程和默认配置实测。当前记录未执行完整 31 分钟和 2 小时长跑，真实双机接力另有验收。
