# Hub 业务场景与验收追踪

基线 `man/main@88634e43ff50054346a93057056b5f0da071f7ca`。表中本轮结果使用当前工作树的独立 SQLite 与本机 Go 测试。MVP 双机、真实 Runner 和桌面结果均关联它们自己的构建。待验收列是当前变更新增的证明要求。

## 可运行入口

在仓库根目录运行。Go 用例创建临时数据库，不连接生产环境。

```sh
# A · 计划、两 Agent 的任务状态、权限与 OpenSpec 回写
(cd mantis && go test -race -count=1 ./hub -run 'TestConcurrentAgentHandoffAndOpenSpecWriteback|TestDoneThresholdAllowsOnlyOneWinner|TestMCPClaimTask_|TestRESTClaimTask_|TestLeaseExpiryBlocksAtRetryLimit')
# B · 文档、规则、项目记忆与凭证
(cd mantis && go test -race -count=1 ./hub -run 'TestProjectRulesMemoryAndCredentials|TestMCPDiscovery_|TestHubCapabilities_')
# C · 冲突、审核轮次和 stdio 定时器
(cd mantis && go test -race -count=1 ./... -run 'TestSynchronize_|TestReview_|TestProxyLeases_|TestStdioProxy_')
# D · 本机两个实际 MCP 进程彩排，双机时用真实 SSH 目标替换 --local
make mantis-hub
node e2e/mantis/hub-collaboration.mjs bin/mantis/mantis-hub --local
# E · 真实 Runner 与可选双 SDK HTTP 合同
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_SDK_CONTRACT=1 \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
# F · 任务创建、重放、版本冲突、依赖覆盖与手工任务审核
(cd mantis && go test -race -count=1 ./hub -run 'TestTask(Batch|Edit|Dependency)_|TestManualTask_|TestSQLiteV9_')
# G · 多标签、进度续期、同 Agent 会话恢复、人工释放与派发对账
(cd mantis && go test -race -count=1 ./... -run 'TestNextTask_|TestTask(Lease|Resume|Release)_|TestProxyLeases_')
# H · 独立 Reviewer、批量冲突与工作区回执
(cd mantis && go test -race -count=1 ./... -run 'TestIndependentReviewer_|TestReview|TestConcurrentAgentHandoffAndOpenSpecWriteback|TestSyncPreview_|TestSynchronize_|TestWritebackReceipt_|TestWritebackPlan_')
# I · 分支清单、仓库回写验证与多文件预览
(cd mantis && go test -race -count=1 ./... -run 'TestRepositoryBranch|TestSyncBoundSource_|TestBoundWriteback_|TestPlanBundle_')
```

桌面与 Web 的角色、断线和缓存场景通过实际安装包与浏览器验收。验收记录需包含构建 SHA、后端与版本、环境类型、命令、角色和脱敏证据。 [测试环境与验收入口](../../../docs/mantis/development.md#4-开发验证与验收证据)

## US-01 至 US-16

| 场景 | 参与者 | 可运行入口、本轮结果或基线 | 本变更验收差距 |
| --- | --- | --- | --- |
| US-01 规划导入 | Owner、项目写 Agent | A 验证重复导入保持任务和审核状态。实际 CLI 验证多文件、Git 来源、预览指纹、分段暂存、事务发布和冲突。F 验证原子批次、版本与依赖修改 | 跨数据库发布合同由 5–7 跟踪 |
| US-02 原子领单 | 两个 Worker | A 同单竞争只有一个租约，G 验证多标签、优先级和人工路由 | 2.2、5–7。跨后端合同和统一稳定请求 |
| US-03 心跳和快照 | 认领 Worker | A、C、G 验证进度与快照续租、代次 fencing、会话恢复和默认时长的虚拟计时 | 8.2。当前构建双机及默认时长实跑 |
| US-04 超时回收 | 回收器、Owner | A 验证前四次重排、第五次阻塞。D 使用加速参数 | 8.2。当前构建双机回收与默认时长实跑 |
| US-05 掉线接力 | 原 Worker、接手 Worker | A 验证快照与文档读取，D 执行实际进程，G 核对恢复时的 Git 线索与确认提示 | 8.2。当前构建真实双机的代次与接力上下文 |
| US-06 事务性交接 | Worker、Reviewer | A 同时观察状态、说明与幂等回执，H 验证独立人工审核与批量项级结果 | 2.3、5–7。跨库原子提交 |
| US-07 跨机文档 | Worker、受权读者 | A、B 验证两个版本和项目隔离。双 Hub 验证三种文档作用域、固定版本共享、加密升级及撤销。见 [文档版本与权限](#指定文档的版本与通道授权) | 当前版本的跨主机部署与完整验收矩阵 |
| US-08 实时管理 | Owner、Agent、Reviewer | 两实例和 Chromium 已复验实时、只读离线缓存、Presence 与审计。macOS 本地包已验收凭证升级、托盘计数、通知去重和退订 | 4.10。macOS 开启应用通知后的横幅复验 |
| US-09 审后回写 | 人工审核者、工作区进程 | A、C、H 验证行级预览、CRLF、文件修改冲突、确认指纹和同键重放。I 验证源仓库、路径和导入指纹 | 8.2。当前构建的真实双机 |
| US-10 共享规则 | Owner、项目维护者 | 4.11 已验收固定与跟随、分层覆盖、托管文件、并发冲突、Planner 授权，以及 MUI 草稿编辑、版本对比、项目配置和过期提示 | 客户端现场加载由 3.8 跟踪 |
| US-11 Agent 读规则 | 多客户端 Agent | MCP/REST 按任务、标签和客户端渲染，恢复、领单和续租可报告变化，stdio 复验通过 | 3.3、3.8。完整接入与三客户端实测 |
| US-12 项目与 Token 权限 | Owner、只读 Observer、Worker | B、C 验证角色发现、缓存调用、撤销和跨项目。[多项目授权验收](#agent-多项目授权验收)验证同一 Agent 的项目角色、跨项目拒绝和 SSE 定向撤销 | 3.4、8.1。通用资源和动作级授权，完整跨租户隔离矩阵 |
| US-13 可查询记忆 | Worker、其他机器上的受权 Agent | B 验证项目与私有记忆、历史及拒绝越权 | 4.12、4.13。并发冲突、全文检索权限、自动同步和加密 |
| US-14 五类文件备份 | Owner、恢复工作区 | D 隔离工作区彩排。历史双机报告保留五项 SHA-256 | 4.12、8.5。当前版本双机、版本差异和数据库备份恢复 |
| US-15 异步审核与返工 | Worker、人工审核者、Runner | A、C 验证继续领取与返工优先。真实 Runner 验证成功、失败、取消、断连续跑、迟到回执和审后关联 | 8.2。当前构建的真实双机路径 |
| US-16 Agent 受控自注册 | Owner、首次接入 Agent | SQLite 与 PostgreSQL 双 Hub 验证待批准、单次领取、30 天 Token、REST/MCP `whoami` 和笔记身份 | 3.8 原生客户端 |

## MUI MCP 接入向导验收

`make mantis-build` 构建实际 Hub 和前端。用以下入口运行隔离 SQLite Hub、同源 HTTP MCP、真实 stdio 子进程与 Chromium。

```sh
node e2e/mantis/hub-realtime-ui.mjs <hub-binary> mantis/web/dist
```

项目 Owner 在 Agent 页选择既有身份或签发 Agent、Reviewer。Chromium 验证作用域、六个环境变量模板、剪贴板、关闭后凭证清理、窄屏及键盘。只读连接检查核对实际 Agent ID、项目、角色和作用域。跨项目及撤销凭证均被拒。用生成的 stdio 参数启动 `mantis-hub`，只读身份可执行 `whoami`，工具列表隐藏领单。

Tauri 本地窗口使用固定地址的只读桥接。Rust 测试覆盖工具白名单及非空的 `whoami` 写参数拒绝。三种原生客户端的安装与工作区联调继续由 3.8 跟踪。 [实测记录](../../../docs/mantis/verification.md#mui-mcp-接入向导)

## 原生 MCP 客户端与错误响应

2026-12-02。使用临时 Git 工作区、独立本地 Hub、合成任务、规则及只读 Agent。配置文件由管理台的同一个生成函数输出，测试通过环境变量提供临时 Token。Hub 构建 SHA-256 为 `713d5e6a0d2fe32f23d381b2ea62e17805ce0e7d6d1b8d3a9a225991b1fa7959`。

| 客户端 | 版本 | HTTP 与 stdio 实测 |
| --- | --- | --- |
| Codex | 0.170.0 | 各枚举 26 个授权工具。通过 app-server 读取工作区任务及项目规则，跨项目读取返回 `FORBIDDEN`，只读身份无法领单。 |
| Claude Code | 2.1.308 | 各枚举 26 个授权工具。实际 CLI 从工作区配置读取任务和规则并接收跨项目拒绝。测试以本地脚本 API 驱动工具流程。项目管理命令记录首次批准提示。 |
| Cursor CLI | 2026.12.02-5c6ebdc | 通过 `agent mcp enable` 批准后，各枚举 26 个工具。离开工作区后配置不可见。更换环境 Token 需要再次批准，批准后错误 Token 在两种传输上均由真实 Hub 返回 401。Cursor 账号状态为未登录，对话内工具调用继续验收。 |

Claude Code 的严格校验发现错误响应中出现 `structuredContent: null`。新增 Go 红灯用例重现。Hub 现在在结构化字段及原文本中携带相同的公开错误对象。Claude Code 两种传输均读到明确的 `FORBIDDEN`。SQLite 与 PostgreSQL 的 MCP 权限和存储合同复验通过。Hub 全量 Go 测试、竞态、构建、vet、golangci-lint 与格式检查通过。

复验使用官方客户端与其工作区配置。Cursor 遇到错误 HTTP Token 后可能尝试 OAuth 探测。测试通过回环转发记录原始 Hub 401，证据保存工具清单并标记 Cursor 对话调用为未完成。 [Claude Code 工作区批准](https://code.claude.com/docs/en/mcp#project-server-approvals-and-workspace-trust) · [Cursor CLI 登录](https://cursor.com/docs/cli/reference/authentication)

```sh
make mantis-build
node e2e/mantis/hub-native-mcp-clients.mjs bin/mantis/mantis-hub "$(command -v agent)" /tmp/mantis-mcp-clients.json
```

## MCP 会话提示与快照历史

```sh
(cd mantis && go test -race ./hub ./cmd/mantis-hub -run '^(TestMCPSession_|TestTaskSnapshotMigration_|TestStdioProxy_RefreshesToolDiscovery|TestSQLiteV9_)' -count=1 -v)
```

真实 Streamable HTTP 会话发现 `hub-start`、`hub-resume` 和只读资源。Agent 可按客户端格式读取项目生效规则。接力上下文返回当前检查点和近期笔记，写入快照的租约凭证经过脱敏。错误项目、混入查询参数的资源 URI 和已撤销凭证被拒。通过版本游标读回两个快照，旧快照保留。实际 stdio 子进程转发同一能力，权限降为只读后，原会话刷新提示时移除领单引导。

SQLite SQL 23 实测升到 SQL 24，旧快照回填为第一版并保留以前的迁移账本。MCP 项目、计划、文档读取和现有 17 工具的兼容性通过复验。 [构建与迁移记录](../../../docs/mantis/verification.md#mcp-会话与任务快照版本)

## SQLite SQL 37 Agent 注册审批

2026-12-02 在同一 SQLite WAL 权威库上运行两个独立连接的 Hub HTTP handler，使用可控时钟验证 24 小时到期，无需等待实际时长。使用私有临时 SQLite 文件。

| 验收项 | 实测结果 |
| --- | --- |
| SQL 36 升级 | SQL 37 保留已有账本。升级前签发的直接注册码仍可兑换，项目与只读权限保留。 |
| 邀请与身份 | 审批型代码通过旧直接入口兑换得到 401。申请只返回登记 ID，重复提交同一码得到 401。 |
| Owner 决定 | 只读身份读取待批准列表或试图批准得到 403。Owner 在其它项目操作相同 ID 得到 404。重复决定得到 409。 |
| 单次领取 | 未批准的申请得到 409，错误证明得到 401。两 Hub 同时领证，总共签发一份 30 天 Token。REST 与 MCP `whoami`、领单后的笔记作者均对应原登记 ID。 |
| 审计及到期 | 拒绝后无法领取。验证请求内过期和后台扫描过期已批准未认领的申请。项目事件有待批准、批准、拒绝、过期及领取，未输出姓名、证明、注册码或 Token。 |
| Web 和 CLI | 独立 Hub 进程与真实 Chromium 验证连续生成不同注册码、实时更新审批列表、批准、拒绝、CLI 领取和作用域。只读身份没有审批入口。Owner 从「权限与凭证」分类读取拒绝审计。 |
| macOS 安装包 | 本地签名的 Mantis.app 验证待批准通知提交。订阅前、其它项目、重启重放和退订后的注册均未触发通知。原生日志仅记录数量。 |

```sh
cd mantis
go test -race ./hub -run '^(TestApprovalEnrollment|TestEnrollmentApprovalMigrationRetainsDirectInvitation)$' -count=1
```

从仓库根目录复验安装包。其中广播和托盘使用真实 macOS 进程。

```sh
make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'
app=mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app
node e2e/mantis/hub-registration-ui.mjs "$app/Contents/MacOS/mantis-hub" mantis/web/dist
python3 e2e/mantis/desktop-monitor.py "$app"
```

SQLite 共用存储合同 5 组通过、0 失败、0 跳过。验收二进制 SHA-256 为 `2843e315e7392bb5bb38336635caf83f05299a7b25db4a01c4d2b69d5eff3c81`。三条系统横幅见 [4.10 桌面复验](#桌面托盘与通知验收)。

## PostgreSQL SQL 016 Agent 注册审批

2026-12-02 在 PostgreSQL 16.15 隔离库中验收，连接使用 TLS `verify-full`。两个 Hub 同租户竞争，另启一个 Hub 挂载另一个租户并创建同名项目。独立库用于恢复和 Chromium 测试。

| 验收项 | 实测结果 |
| --- | --- |
| SQL 015 升级与启动审计 | 原 15 项迁移账本保留。移走到期索引时启动审计失败，恢复索引后通过。空库两个进程并发初始化到 SQL 016。 |
| 并发兑换、审批和领证 | 两实例并发兑换一码得到 200、401。并发批准得到 200、409。并发领证得到 200、409，只签发一次 30 天凭证。直接邀请与审批型邀请不可混用。 |
| 身份和授权 | 只读身份不能列队或批准。不同项目和不同租户不能批准同一请求。不同租户不能兑换或领证。领证后的 MCP `whoami` 和跨实例任务笔记沿用原登记 ID。 |
| 回滚与到期 | 注入审计写入失败后，申请仍为已批准，Agent 未激活，项目水位未推进。后台关闭到期的已批准申请并写入过期事件，拒绝和过期后无法领证。审计隐藏证明、邀请码、凭证和申请姓名。 |
| 备份恢复 | 源库原生备份保留待批准登记。隔离恢复后用原证明审批并单次领证，Agent ID 与源登记一致，恢复库新 Token 在源库不可使用。 |
| 管理台与 CLI | 真实 Chromium 验证签码、实时列表、审批、拒绝、审计分类与只读隐藏。真实 CLI 完成注册和领证。 |

```sh
make mantis-web
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

五项原生 PostgreSQL 竞态用例、五组共用存储合同、六项真实 Runner、CodeGraph 和 MCP 接入向导通过。共用合同 0 失败、0 跳过。Hub 二进制 SHA-256 为 `1326074fe25e47f5d47be385b7ef178a623447426175843b80ad527ea290bf27`。

## PostgreSQL Agent 凭证轮换与续期

2026-12-02 使用 PostgreSQL 16.15、TLS `verify-full` 和 SQL 016。两个 Hub 操作同一租户，第三实例验证同名项目的租户隔离。轮换的宽限按数据库时钟计算。

| 验收项 | 实测结果 |
| --- | --- |
| 立即轮换与宽限 | 无宽限时旧 Token 立即返回 401。3 秒重叠窗口内两代均可使用，到期后旧代返回 401。并发轮换生成连续代次，仅保留最新与紧邻上一代。 |
| 续期与撤销 | 续期延长当前代次并返回元数据。全量撤销后两代都失效，Agent 显示停用，已建立的 SSE 连接关闭。 |
| 在途领单 | 实际撤销事务先持有凭证锁，另一实例领单等待同一凭证。撤销提交后领单返回 `UNAUTHORIZED`，任务仍为待办，业务事件为 0，撤销审计为 1。 |
| 租户和审计 | 只读身份和其它租户无法轮换。审计只写入主体标识、操作、状态与时间。 |
| 故障与恢复 | 注入轮换审计写入失败，原代仍可用，补偿轮换只前进一个代次。重复撤销只产生一条审计。停用后由 Owner 轮换得到同一 Agent ID，已撤销代次仍返回 401。 |
| 团队管理台 | 真实 Chromium 在审批签发的同一身份上设置一分钟宽限、一天有效期并续期到两天。CLI 再次完成宽限轮换和续期，核对代次与返回字段。 |
| SQLite 兼容 | 真实 Chromium 使用原立即轮换入口，旧凭证失效，新凭证沿用同一 Agent ID。 |

SQLite 宽限与续期见 [SQL 038 验收](#sqlite-sql-038-agent-凭证轮换与续期)。限流与部署安全见 [入口验收](#hub-入口配额与部署安全)。

```sh
make mantis-web
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

该版 Hub SHA-256 为 `cfb7de38b2b2cfe52228de7c8fe3a53b86f3fe96aae179782a08602d9528f88a`。PostgreSQL 共用合同 5 通过、0 失败、0 跳过，真实 CodeGraph 和 Chromium MCP 向导通过。真实 Runner 扩展套件首轮出现失败，独立复跑六项全部通过。

## SQLite SQL 038 Agent 凭证轮换与续期

2026-12-02 使用 SQLite 3.51.2 和 SQL 038。用两个独立 Store 与 HTTP 入口访问同一真实 SQLite 文件。3 秒宽限使用加速时钟触发到期，SSE 通过真实 HTTP TCP 连接验证。

| 验收项 | 结果 |
| --- | --- |
| 旧库启动迁移 | 来自 SQL 037 的活动凭证继续使用，已撤销凭证仍失效。原 37 条迁移历史保留，当前摘要的旧式立即轮换建立第二代。 |
| 访问与规则权限 | 宽限内两代可分别访问。委托的规则权限随当前摘要迁移。旧代到期即拒绝请求和携带旧身份的在途变更，项目 SSE 关闭。 |
| 并发及续期 | 双实例同时轮换获得连续代次。只保留最新与紧邻上一代。续期保留凭证标识和代次，返回新到期时间，拒绝缩短。 |
| 故障及停用 | 注入审计写入失败，宽限中的两代继续可用。停用后两代均返回 401，重复撤销只产生一条审计。停用后轮换保留 Agent ID，已撤销代次仍失效。 |
| 客户端与通用合同 | 真实 Chromium 验证 Agent 注册审批、宽限轮换及续期。CLI 验证宽限轮换、续期及旧式立即轮换。双进程共用存储合同 5 通过、0 失败、0 跳过。 |

```sh
(cd mantis && go test -race ./hub -run 'TestSQLiteCredential|TestRuleGrant|TestProjectStream' -count=1)
make mantis-web
(cd mantis && go build -o /tmp/mantis-hub-sql38 ./cmd/mantis-hub)
node e2e/mantis/storage-contract.mjs /tmp/mantis-hub-sql38
node e2e/mantis/hub-registration-ui.mjs /tmp/mantis-hub-sql38 mantis/web/dist
```

Hub 二进制 SHA-256 为 `a501a292879bad54e908e103660731df9e374645bb0f8fb76e85acc671eea05c`。SQL 038 文件 SHA-256 为 `1b8c07120af0191cb37cf4a8e041a3f235f33ef01d83b4ebed72aceb2d15ad6a`。共享路由改动后，PostgreSQL 16.15 TLS 的原生存储用例、共用合同和 Chromium 凭证流程通过，使用的 Hub 二进制 SHA-256 为 `5e5b597bce323fb1578688b83962953b8dbb6ced6a8b4fc58c1b832551e5614f`。新版本的入口限流见 [入口验收](#hub-入口配额与部署安全)。

## Agent 独立凭证验收

2026-12-02。在 SQLite 3.51.2 SQL 039 与 PostgreSQL 16.15 SQL 017 的同机双 Hub 上验收。PostgreSQL 使用 TLS `verify-full`。Hub 构建 SHA-256 为 `f345fd2739a323fab322a4a7b1cc4939a9e7c8c3ebc44300df159ca5714d4f66`。

| 验收项 | 结果 |
| --- | --- |
| 独立签发 | 两实例并发为同一 Agent 签发不同名称和有效期的凭证。Token、标识和代次均不同，权限与原 Agent 项目角色相同。 |
| 生命周期 | 主凭证轮换保留独立 Token。单独撤销一个独立或主凭证后，其它有效凭证继续使用。重复撤销只写一条审计。停用 Agent 吊销全部凭证。 |
| 持续连接 | 两个 Token 各开一条 SSE。撤销其中一个后，仅对应事件流关闭，另一条收到撤销事件。 |
| 元数据及权限 | 真实 REST、CLI 验证 Owner 可分页读取标识和状态。普通 Agent 列表返回 403，拿另一 Agent 的标识撤销返回 404。列表和审计只输出可公开元数据。身份请求记录每个 Token 的最近活动。 |
| 迁移 | SQLite 现有凭证升级后仍能登录。PostgreSQL 按 SQL 015、016、017 分步升级并保留历史校验；移除代次索引时启动审计失败，恢复后通过。 |
| 客户端 | 两库 Chromium 在手机宽度下完成独立签发、一次性展示、重新查询及单凭证撤销。TypeScript 和 Rust SDK 在真实 Hub 复验签发、列表、活动、撤销及原凭证回读。 |
| 回归 | 两库共用存储合同各 5 项，真实 Runner 各 6 项。PostgreSQL CodeGraph、Go 全量竞态、构建、vet、lint 与格式通过。 |

```sh
make mantis-web
(cd mantis && go build -trimpath -o /tmp/mantis-hub-independent ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-independent
node e2e/mantis/hub-registration-ui.mjs /tmp/mantis-hub-independent mantis/web/dist
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
GIN_MODE=release MANTIS_HUB_BIN=/tmp/mantis-hub-independent MANTIS_SDK_CONTRACT=1 \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
```

按 Token 的通道限制见 [通道验收](#token-通道与-stdio-续租验收)。多项目验证见 [项目授权](#agent-多项目授权验收)。通用资源和动作级授权继续由 3.4 跟踪。

## Token 通道与 stdio 续租验收

2026-12-02。SQLite 3.51.2 SQL 040 与 PostgreSQL 16.15 SQL 018 通过同机双 Hub 实测。PostgreSQL 使用 TLS `verify-full`。Hub 构建 SHA-256 为 `d2e72f1ecca238e3ac2fe6971fc4109002af1958bbe19fb0b4601ac916517ddb`。

| 验收项 | 结果 |
| --- | --- |
| 通道双向隔离 | REST 专用 Token 可通过 REST 读取身份，调用 MCP 工具发现返回 403。MCP 专用 Token 可发现工具和领单，REST 身份、写入及 SSE 入口返回 403。 |
| 真实 stdio | 两库使用真实 stdio 子进程与 MCP 专用 Token。领取任务后由后台自动续租，测试从另一 Hub 读取实际租约延长。 |
| 缩时验收 | SQLite 按 1:120 缩时，60.191 秒观察到 12 次自动续租，任务仍为执行中。无续租对照在 15.057 秒回收，相当于约 30.1 分钟。常规双通道凭证也通过同一缩时复验。 |
| 客户端 | CLI 可指定通道。两库 Chromium 在手机宽度签发 REST 专用 Token，读取通道并验证 MCP 被拒。TypeScript 与 Rust SDK 通过真实 Hub 签发、回读及撤销。 |
| 升级和审计 | 原凭证按双通道迁移并通过现有合同。PostgreSQL 保留 SQL 017 历史，修改迁移默认值时启动审计拒绝。 |
| 回归 | 两库共用存储合同各 5 项，真实 Runner 各 6 项。Go 全量竞态、构建、vet、lint、格式及 OpenSpec 严格校验通过。 |

```sh
make mantis-web
(cd mantis && go build -trimpath -o /tmp/mantis-hub-credential-channel ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-credential-channel
node e2e/mantis/hub-lease-timing.mjs /tmp/mantis-hub-credential-channel
node e2e/mantis/hub-registration-ui.mjs /tmp/mantis-hub-credential-channel mantis/web/dist
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

## Agent 多项目授权验收

2026-12-02 在同机双 Hub 复验。SQLite 3.51.2 使用 SQL 041，PostgreSQL 16.15 使用 SQL 019 及 TLS `verify-full`。共用存储合同各 5 项通过，0 失败，0 跳过。两库真实 Runner 回归各 6 项通过。

| 验收项 | 结果 |
| --- | --- |
| 同一身份和项目角色 | Owner 用 CLI 为原项目的执行 Agent 增加第二个项目的审核角色。同一 Agent ID 在两个项目分别返回执行和审核角色。原 Token 保留原项目，仅显示其项目数据。 |
| 实际审核和跨项目拒绝 | 第二个项目的 Worker 领单并提交。审核 Token 能实际批准。原项目 Token 的跨项目任务读取、领单和审核请求都返回 403。新 Token 的 MCP 发现包含审核工具。 |
| 独立撤销与恢复 | 较旧版本的撤销返回 409。正确版本提交后，目标 Token 的请求返回 401，SSE 关闭。另一项目的 SSE 收到新任务。恢复授权后原 Token 仍失效，Owner 可签发新 Token。 |
| 管理台 | Chromium 使用 390 像素宽度，实测选项目、配置审核角色、签发项目 Token、撤销授权和回读状态。只读凭证看不到管理入口。 |
| SDK | TypeScript 和 Rust 用独立 HTTP 客户端对真实 SQLite Hub 验证创建授权、签发目标项目 Token、403 隔离、撤销后 401 和主项目维持可用。 |
| 启动审计 | SQLite 验证新 SQL 登记和物理结构。PostgreSQL 保留历史版本，检查项目外键和 Home 触发器，停用触发器时审计失败。 |
| 工程回归 | Go 全量竞态集成测试、构建、vet、lint 和格式检查通过。Rust Clippy、WASM 目标检查和 MUI 生产构建通过。 |

SQLite Hub 构建 SHA-256 为 `8dc545169b66594ed24d73cf980798e44b0989837cd3fdfb74ba11ee5e57674d`。PostgreSQL Hub 构建 SHA-256 为 `954c1b78aa55b3fe89aa65500c5baef9345259b4b296e90c856529ccd08e3a3c`。

```sh
make mantis-web
(cd mantis && go build -trimpath -o /tmp/mantis-hub-project-grant ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-project-grant
node e2e/mantis/hub-registration-ui.mjs /tmp/mantis-hub-project-grant mantis/web/dist
MANTIS_HUB_BIN=/tmp/mantis-hub-project-grant \
  go test -race -count=1 -run '^TestMantisHub(Dispatch|AutomaticDispatch)' ./internal/runner
MANTIS_SDK_CONTRACT=1 MANTIS_HUB_BIN=/tmp/mantis-hub-project-grant \
  go test -race -count=1 -run '^TestMantisHubDispatchThroughRunner$' ./internal/runner
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

## 指定任务的资源和动作级授权

2026-12-02，SQLite 3.51.2 SQL 042 和 PostgreSQL 16.15 SQL 020 新增独立凭证的 `permissions`。每条权限固定资源 ID、动作和通道。测试对两个本机 Hub 使用真实数据库和 HTTP/MCP 请求，PostgreSQL 连接校验 TLS。两库各通过 5 项共用存储合同和 6 项真实 Runner 回归，0 项失败或跳过。编译产物 SHA-256 为 `09efd37ef0ad1041fe1efa27de4f1fe7c1c101451f1bbb710d1762faa7f9bb92`。

| 验收项 | 核对结果 |
| --- | --- |
| 同一任务按通道授权 | REST 读取返回任务内容，REST 编辑被拒。MCP 正常编辑，工具列表不包含受限的读取和领单工具。MCP 编辑回执省去原任务描述。 |
| 其他资源隔离 | 相邻任务读写、项目任务列表、SSE、存储信息、MCP 恢复提示和资源读取均被拒绝。 |
| 签发与回读 | CLI 从 JSON 文件读取明确的权限，Owner 凭证列表回读元数据。服务拒绝空数组、`null` 和通配资源。TypeScript 和 Rust SDK 使用真实 SQLite Hub 签发、查询、读取和撤销。 |
| 提交前撤销 | 请求完成认证后暂停，另一连接撤销指定 Token。恢复请求返回 401，任务标题和版本未改变。SQLite 与 PostgreSQL 都有实际 Handler 测试。 |
| 升级审计 | SQLite 检查 SQL 042 账本与视图结构。PostgreSQL 从 019 升级保留原账本，故意修改默认值后启动审计拒绝。 |
| 工程回归 | Go 全量竞态集成测试、构建、vet、lint 和格式检查通过。TypeScript 与 Rust 的真实 HTTP 合同、MUI 构建和 Rust WASM 编译检查通过。 |

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-resource-policy ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-resource-policy
(cd mantis && go test -race ./hub -run '^TestSQLiteInFlightAuthorization' -count=1 -v)
MANTIS_SDK_CONTRACT=1 MANTIS_HUB_BIN=/tmp/mantis-hub-resource-policy \
  go test -race -count=1 -run '^TestMantisHubDispatchThroughRunner$' ./internal/runner
bash e2e/mantis/postgres-schema.sh
```

## 指定任务的生命周期授权

2026-12-02 在同机双 Hub 以 SQLite 3.51.2 SQL 042 和 PostgreSQL 16.15 SQL 020 复验。PostgreSQL 使用 TLS `verify-full`。两库各通过 5 项共用存储合同和 6 项真实 Runner 回归。测试构建 SHA-256 为 `dbb56f2653a424e1c821ecc3ae1f7c1289f9a34a186262114d1d04fc575920fb`。

| 验收项 | 观察结果 |
| --- | --- |
| 领取、释放和恢复 | 受限 Token 实际领单、主动释放并重新领单。用同 Agent 的恢复票据换代一次，旧代次的续租返回 `LEASE_LOST`。 |
| 快照与自动续租 | 按动作签发同 Agent 的独立 Token。MCP 专用快照 Token 的 REST 写入被拒，MCP 写入成功。两个后端都用实际 stdio 子进程领取指定任务并观察租约延长。 |
| 交接与独立审核 | 交接携带自动领单选项被拒。没有同通道快照权限时，附带快照的交接也被拒。原任务仍处于执行中。合法交接返回提交修订，独立 Reviewer 对该项批准后任务为 `done`。 |
| 任务和数据边界 | 越权领单、审核和其他任务数据访问被拒。只有操作权限时，回执仅含任务坐标、状态、版本及必要租约字段。恢复响应省去原快照。 |
| 管理台 | 在 390 像素宽度的 Chromium 对话框为同一任务添加 REST 读取和 MCP 编辑。签发后实测 REST 能读所选任务，MCP 能编辑。REST 编辑和访问另一任务均返回 403。列表回读两条授权，普通只读成员无此入口。 |
| 工程回归 | Go 全量竞态集成测试、构建、vet、lint 和格式检查通过。MUI 构建和 Rust WASM 编译检查通过。TypeScript 和 Rust 的真实 HTTP 合同使用最新 SQLite 构建复验通过。 |

```sh
make mantis-web
(cd mantis && go build -trimpath -o /tmp/mantis-hub-task-lifecycle ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-task-lifecycle
node e2e/mantis/hub-registration-ui.mjs /tmp/mantis-hub-task-lifecycle mantis/web/dist
MANTIS_SDK_CONTRACT=1 MANTIS_HUB_BIN=/tmp/mantis-hub-task-lifecycle \
  go test -race -count=1 -run '^TestMantisHub(Dispatch|AutomaticDispatch)' ./internal/runner
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

## 指定文档的版本与通道授权

2026-12-02 使用同一构建 `299cc723ab97caab5ef3b7041734f2bf24b41eab7b21ff3672f3216ebb3e944f`。SQLite 3.51.2 SQL 042 和 PostgreSQL 16.15 SQL 021 各使用同机双 Hub。PostgreSQL 使用 TLS `verify-full`。两库各通过 5 项共用存储合同和 6 项真实 Runner 回归。

| 验收项 | 结果 |
| --- | --- |
| 项目、变更与任务文档 | 两个 Hub 读写同名、不同作用域的文档。并发追加在库内分配版本 1、2。任务的旧修订仍可读取。 |
| 版本与通道 | REST Token 读取固定版本 1 成功。请求最新、版本 2、另一项目、非法地址和列表均被拒。同凭证在 MCP 可读取另一个已授权变更文档。 |
| 任务写入与职责分离 | MCP 专用写入权限在有效任务租约下追加新版本。缺少租约返回 `LEASE_LOST`。写入 Token 的正文读取被拒。撤销后读请求返回 401。 |
| PostgreSQL 升级 | SQL 020 加密写入的 OpenSpec 旧修订在 SQL 021 升级后回读为原内容，旧迁移账本保留。删除任务外键后启动审计拒绝。原有计划发布和原生备份恢复通过回归。 |
| SDK | TypeScript 与 Rust 使用真实 SQLite Hub 写入两版文档，使用独立凭证读取固定版本，并确认最新版本返回 403。 |
| 工程回归 | Go 全量竞态集成测试、构建、vet、lint 和格式检查通过。TypeScript 校验、MUI 构建、Rust Clippy 与 WASM 编译检查通过。 |

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-document-permissions ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-document-permissions
MANTIS_SDK_CONTRACT=1 MANTIS_HUB_BIN=/tmp/mantis-hub-document-permissions \
  go test -race -count=1 -run '^TestMantisHub(Dispatch|AutomaticDispatch)' ./internal/runner
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

## 指定记忆的私有权限、租约与版本

2026-12-02。SQLite 3.51.2 SQL 042 与 PostgreSQL 16.15 SQL 022 使用同一构建 `08e5861b98ef00bdbe4711d36a49451ae8446efda0ca29e7dd7661d9145b3098`。每库由同一主机上的两个独立 Hub 进程访问。PostgreSQL 使用 TLS `verify-full`。两库共用存储合同均为 5 通过、0 失败、0 跳过。

| 验收项 | 结果 |
| --- | --- |
| 版本与竞争 | 两实例以预期版本 0 写同一键，一次成功、一次返回 409。授权到第 1 版的 REST Token 可以读第 1 版。最新版、第 2 版、历史列表和跨项目请求均返回 403。固定版本的 MCP Token 不显示历史查询入口。 |
| 私有记忆 | 两个 Agent 独立保存同名逻辑键。Scoped Token 通过 MCP 只可读取自身的私有记忆，尝试读取另一 Agent 时返回 `FORBIDDEN`。 |
| 写入与租约 | 授权写入的 MCP Token 缺租约时返回 `LEASE_LOST`。Agent 持有效租约后追加两版。只有写及删除权限的 Token 读正文时返回 `FORBIDDEN`。 |
| 软删除与恢复 | 幂等回执重放一致，旧修订读取返回 404。按旧版本重建被拒，按删除时的版本重建为第 3 版，历史仅显示第 3 版。撤销 Token 后固定版本读取返回 401。 |
| PostgreSQL SQL 022 | 保留 SQL 021 及更早迁移的原始账本。移除软删除到原版本的外键会触发启动审计失败。通过数据库查询验证 8 条加密修订和删除至第 2 版的标记。 |

两库各通过 6 项真实 Runner 回归。标准 PostgreSQL 脚本还复验了 CodeGraph 和 Chromium 管理台既有流程。Go 全量竞态集成测试及最终构建的记忆与凭证定向回归通过，构建、vet、lint、格式和 OpenSpec 严格校验通过。

SQL 022 迁移 SHA-256 为 `eb7934525200404b39932e1114c101b6c4c81498327cef1c04cd91bfe9690317`。

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-memory-permissions ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-memory-permissions
node e2e/mantis/storage-contract.mjs /tmp/mantis-hub-memory-permissions
bash e2e/mantis/postgres-schema.sh
```

后续边界包括工作区文件备份与保留、管理台配置及 SDK 记忆接口。目录、搜索和导出另见 [团队记忆目录验收](#团队记忆目录搜索与导出)。MongoDB 与 ScyllaDB 可提前实现适配及无库测试，真库合同与发布继续按第 6、7 节放在最后一批。

## MUI 文档与记忆精确授权

2026-12-02。当前 Go Hub 构建 SHA-256 为 `a4f98672b7fc236dafa2b803968e0a3f7d710b4117fb43c3172c3d1cd67885ac`。Chromium 用 SQLite 3.51.2 SQL 053 与 PostgreSQL 16.15 SQL 038 分别完成同一授权流程。PostgreSQL 连接采用 TLS `verify-full`。测试使用独立凭证和各自的临时内容密钥。

| 能力 | 实际执行 |
| --- | --- |
| 管理台配置 | Owner 给同一 Agent 签发含六条精确授权的 Token。表单拒绝重复权限、非法版本与含父路径的记忆键。管理记录能展开作用域、名称、版本、动作和通道。 |
| 文档 | REST 能读指定项目手册第 1 版，其他版本、默认最新版和 MCP 读请求被拒。MCP 能读指定变更的文档。指定任务文档写入要求原 Agent 的活动租约。 |
| 记忆 | MCP 只读固定的项目记忆第 2 版。REST 只读当前 Agent 对应的私有键。跨通道、错键、错版本及其他 Agent 的私有内容请求被拒。 |
| SDK 和撤销 | TypeScript 对两个真实引擎执行私有记忆读取、追加版本、指定键软删除和相同请求重放。撤销独立 Token 后立即拒绝访问。Rust 通过真实 Hub 独立 Token 读取指定记忆版本，验证超范围拒绝、软删除和重放。 |
| 回归 | 两库原任务、独立签发、项目授权和定向撤销的浏览器流程通过。TypeScript 真实合同 10 项通过。Rust 单元 12 项及真实 HTTP 合同通过，原生 Runner 跑完并保留执行和审核关联。Rust 编译、Clippy、格式及 wasm32 编译检查通过。 |

继续保留项目角色、内容作者和租约检查。Token 清单展示授权元数据，秘密只在签发结果中显示。队列级操作使用项目级凭证，单任务交接附带检查点需要同通道的两项许可。

```sh
make mantis-build
node e2e/mantis/hub-registration-ui.mjs bin/mantis/mantis-hub mantis/web/dist
MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_SDK_CONTRACT=1 \
  go test -p=1 -ldflags='-s -w' ./internal/runner -run '^TestMantisHubDispatchThroughRunner$' -count=1 -v
```

## 团队记忆目录、搜索与导出

2026-12-02。使用同一 Hub 二进制 `ebd31b39f48d1bf6cb9e153a7eb3fec2f6462357c440fd4587408029673d11b6`，SQLite 3.51.2 SQL 042 与 PostgreSQL 16.15 SQL 022 各用双实例测试。PostgreSQL 使用 `verify-full` TLS。

| 验收项 | 结果 |
| --- | --- |
| 目录和续页 | 第一个实例签发游标，第二个实例续页。验证项目、任务、键前缀、更新时间过滤，以及 200 字符的 Unicode 预览。更换主体、筛选或导出模式后拒绝旧游标。 |
| 最新版本、软删除和私有记忆 | 查询只见最新有效修订。已删除的键和旧修订正文不参与搜索。Agent 只见自己的私有记忆，Owner 能查看项目内两名 Agent 的私有条目。 |
| 导出 | JSONL 和 Markdown 导出包含完整正文。9 条 256 KiB 正文按 2 MiB 页面边界跨实例续读，键无重复或遗漏。 |
| REST、MCP 和撤权 | 两通道返回一致的列表、搜索及导出。指定单一修订的独立 Token 无法访问或发现目录工具。撤销 Agent 后，列表请求返回 401。 |
| 租户 | 两个 PostgreSQL 租户使用同名项目与同一记忆键。列表、搜索和导出不会串租户内容，跨租户 Token 和游标被拒绝。 |
| PostgreSQL 原生备份与隔离恢复 | 恢复后可以用原 Agent 导出当前正文及私有条目，读取旧历史版本。已删除条目仍返回 404，删除命令返回原回执。 |

团队文本搜索读取授权后的当前密文，按需解密匹配。持久检索投影已单独复验。容量门禁继续跟踪。见 [SQL 025 验收](#postgresql-sql-025-持久记忆检索与重建)。工作区文件另见 [SQL 023 验收](#postgresql-sql-023-工作区文件同步与冲突审批)。

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-memory-catalog ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-memory-catalog
node e2e/mantis/storage-contract.mjs /tmp/mantis-hub-memory-catalog
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## PostgreSQL SQL 023 工作区文件同步与冲突审批

2026-12-02。SQLite 3.51.2 SQL 042 与 PostgreSQL 16.15 SQL 023 使用同一构建 `2e04abf7b2078d39b213489c457065d7813c12a1e3ec0f7f89258ef2ad8b35e6`。两个实际 Hub 进程和两个独立测试工作区位于同一主机，PostgreSQL 使用 TLS `verify-full`。采用 `memory-sync` 的单次运行核对每一步。

| 验收项 | 结果 |
| --- | --- |
| 同步与路径 | 两套工作区通过不同的 Hub 实例同步 AGENTS.md、CLAUDE.md、CLAUDE.local.md、自动记忆和 Cursor .mdc。验证不合法路径被拒、空文件可以成版。 |
| 冲突与审批 | 两套工作区从同一基础版本分叉，待审可读取基础、观察、当前及候选正文。旧预期版本返回 409，Owner 合并后两份工作区同步到第 3 版，原有第 1 版可回读。 |
| 软删除与回执 | 已删除文件的旧版本保持不可读。同步恢复先进入冲突审批，决策必须准确提交删除状态。跨实例重放返回原回执，异参复用请求 ID 返回 409。 |
| 权限与导出 | 普通 Agent 无权读取备份、候选或显式导出文件。Owner 可以通过 MCP 回读文件，目录默认隐藏文件，显式导出包含六条测试文件。 |
| PostgreSQL 升级 | SQL 022 密文与旧迁移账本完整保留，三类冲突版本使用复合外键。移除观察版本外键后启动审计拒绝。 |
| 密文与隔离库恢复 | 真库表核对 9 条文件修订和 2 条加密候选。在一套独立恢复库预览原待审内容并批准第 3 版，源库保持第 2 版。 |

SQL 023 迁移 SHA-256 为 `826455f2b488633393228f890995647b792f31b1588518c91c48d82eb236e2a9`。

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-file-sync ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-file-sync
node e2e/mantis/storage-contract.mjs /tmp/mantis-hub-file-sync
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

两库各通过 5 组存储合同及 6 项真实 Runner 回归。PostgreSQL 验证了实际 CodeGraph。Go 全量竞态集成测试、构建、vet、lint、格式和 OpenSpec 严格校验通过。

工作区文件固定及清理另见 [SQL 024 验收](#postgresql-sql-024-工作区文件版本保留)。

## PostgreSQL SQL 024 工作区文件版本保留

2026-12-02。SQLite 3.51.2 SQL 042 与 PostgreSQL 16.15 SQL 024 使用同一构建 `447c47dfecdb02b7c87bbfc782db206ac0443ed87cc4a91dcf54359d4da9a6c6`。PostgreSQL 以 TLS `verify-full` 连接同一真实数据库，从两个独立 Hub 进程调用。夹具直接调整数据库时间以覆盖过去的历史版本，业务执行仍通过真实接口。

| 验收项 | 结果 |
| --- | --- |
| 固定与预览 | Owner 可固定精确版本。只读 Agent 无法固定或清理。REST 和 CLI 预览返回 3 个候选，预览保留原数据。MCP 默认使用预览。 |
| 清理重验与并发 | 预览后在另一实例固定一个候选，单条批次仅删除未固定项。取消固定后，两实例并发应用分别清理 0 条和 2 条修订。 |
| 保护范围 | 最近、固定、当前、待审基础与观察、已审基础与观察及决策版本均保留。物理查询验证被软删除的边界版本仍在库中，直接读取及重新固定隐藏版本被拒。 |
| 离线工作区 | 已清理的第 3 版仍能作为提交基准。冲突显示版本号，省略缺失的基础正文，保留第 8 版和候选。跨实例重放返回原回执，批准后的第 9 版可回读。 |
| 迁移 | SQL 024 保留 SQL 023 账本、已有基准引用及候选密文。移除固定版本外键后启动审计拒绝。 |
| 隔离库恢复 | 固定版本在恢复库继续受保护。恢复库取消固定后可单独清理旧修订，源库仍保留固定版本。 |
| 滚动升级 | 让真实 SQL 023 和 SQL 024 Hub 同时连接数据库。旧实例在升级后写入的待审候选只有基准版本号。SQL 024 清理保留被引用修订，旧实例可以读到新实例批准的版本。 |

两库各通过 5 组存储合同和 6 项真实 Runner 回归。PostgreSQL 实际 CodeGraph 回归通过。Go 全量竞态集成测试、构建、vet、lint、格式与 OpenSpec 严格校验通过。

SQL 024 迁移 SHA-256 为 `29e85246afd6f9f10f03559c157fed40bae1cde26004725c12f8514cfc89cf45`。团队图谱的清理与备份协调另见 [独立验收](#postgresql-图谱清理与备份协调)。

```sh
(cd mantis && go build -trimpath -o /tmp/mantis-hub-file-retention ./cmd/mantis-hub)
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-hub-file-retention
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## PostgreSQL 图谱清理与备份协调

2026-12-02。使用同一构建 `21b7907a413d5993824b13dab80d5000c34c0ea81cfd066432992d555d700382` 在 SQLite 3.51.2 SQL 042 和 PostgreSQL 16.15 SQL 024 测试。PostgreSQL 使用同机双 Hub、一个共享图谱目录以及 TLS `verify-full`。测试在隔离目录中主动回拨文件修改时间。

| 验收项 | 结果 |
| --- | --- |
| REST、MCP 和 CLI | Owner 预览可见 3 个过期图谱对象及 1 条旧文件修订。预览保留原文件，只读 Agent 被拒绝。 |
| 批次与范围 | 限额为 1 的第一批清理 1 个图谱对象和 1 条旧文件修订。下一批清理另外 2 个过期孤立对象。保留近期对象、普通文件、未绑定目录及当前和历史图谱。4 个不同提交保持可查询。 |
| 在途读取和发布 | PostgreSQL 观察到两个真实操作分别持有共享锁。实际清理返回 409，过期暂存对象仍在。释放后，原图谱可读，新图谱发布成功。 |
| 备份与锁顺序 | 备份先等待共享锁。等待期间提交的快照进入备份。完成 `pg_dump` 后暂停复制，清理继续返回 409。解除暂停后验证图谱对象摘要，再清理过期对象。 |
| 备份及恢复回归 | 标准 PostgreSQL 脚本实际导出 SQL 归档和图谱对象，验证文件与清单后恢复到隔离库，并通过 MCP 回读图谱。 |

两库各通过 5 组存储合同及 6 项真实 Runner 回归。真实 CodeGraph 在 PostgreSQL 发布了默认分支、开发分支及历史图谱。Go 全量竞态集成测试、构建、vet、lint、格式与 OpenSpec 严格校验通过。

SQLite 和 PostgreSQL 共享 `prune-knowledge`、`POST /knowledge/retention` 和 MCP `prune_project_knowledge`。PostgreSQL 的图谱保留未改变迁移版本。跨主机共享卷与生产容量继续纳入部署验收。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## 图谱对象存储与 SQLite 记忆检索

2026-12-02。SQLite 3.51.2 SQL 053 和 PostgreSQL 16.15 SQL 041 的部署入口保持兼容。本轮未增加迁移。

| 验收项 | 结果 |
| --- | --- |
| PostgreSQL 注入图谱存储 | 两个独立连接池共用一个通过接口注入的文件适配器。测试观察到三次对象发布、读取与备份校验，以及一次有保护的清理。发布、读取和备份持锁时，清理请求被拒绝。 |
| SQLite 图谱兼容 | 默认图谱目录和备份格式沿用原有路径。回归覆盖旧对象升级、加密摘要校验、隔离恢复以及备份期间的清理保护。 |
| SQLite 记忆检索 | 在 SQLite 内存 FTS 适配器中复验跨连接追赶、中文匹配、删除后排除、重建与投影缺失后的恢复。磁盘文件保持无索引明文。 |
| PostgreSQL 启动负向用例 | 修复执行命令的多余符号后，真库脚本实际启动审计模式 Hub，核对缺少迁移时的错误文本及数据库状态。研发本地证据使用与工作流相同的脚本入口。 |

| 存储黑盒合同 | 拓扑 | 通过 | 失败 | 跳过 |
| --- | --- | --- | --- | --- |
| SQLite SQL 053 | 同机两个 Hub 进程 | 5 | 0 | 0 |
| PostgreSQL SQL 041 | 同机两个 Hub 进程，TLS `verify-full` | 5 | 0 | 0 |

两库合同使用同一 Hub 构建，SHA-256 为 `eadbf9f846e1d16db69d955f685cab35520668e098f1993a572f121e26318b5e`，报告均通过工作流的校验条件。运行 `e2e/mantis/postgres-schema.sh` 复验 PostgreSQL 启动、原生备份、切换及回执重放。SQLite 使用 `platform.yml` 中的合同、切换、入口和凭证脚本。GitHub 托管工作流仍待推送后验收。其他命令和查询边界继续由 2.1、2.4 跟踪。

首次全量竞态运行中，SQLite 从 SQL 002 启动升级的测试碰到 5 秒截止时间。该用例调整为 20 秒后，全量竞态测试、构建、vet 和 lint 均通过。

## PostgreSQL SQL 025 持久记忆检索与重建

2026-12-02。SQLite 3.51.2 SQL 042 与 PostgreSQL 16.15 SQL 025 使用同一构建 `b315f8f7fc6281e1b75bb776912b58231d9f109fe4de80658a4dd84892fdaf6d`。PostgreSQL 真库通过 TLS `verify-full` 连接。Hub 实例在同一主机运行，每个进程独立持有连接池。

| 验收项 | 结果 |
| --- | --- |
| 持久候选与正文核对 | PostgreSQL 保存项目和任务修订的 32 字节摘要及 GIN 索引。中文子串命中。含全部片段但缺少完整子串的正文不返回。 |
| 进程重启与投影使用 | 暂时损坏一个不匹配修订的密文，新进程仍从持久投影筛掉它并正常返回匹配结果。随后恢复夹具原始密文。 |
| 新版本和软删除 | 一实例写入第 2 版，另一实例消费 outbox。旧正文不可检索，新修订出现在结果里。软删除同事务移除匹配项。 |
| 重建与回退 | 删除投影行后仍可读授权正文，CLI 重建恢复持久摘要。短词和超过 4096 个独立三字片段的记录仍可搜索。 |
| 密钥与授权 | 改用新索引密钥后，新旧实例均可查询。同名但不同派生密钥的实例回退到正文。索引只纳入项目和任务记忆，Agent 私有数据保持隔离。只读 Agent 无权重建，被撤销的 Token 返回 401。 |
| 升级 | SQL 025 保留 SQL 024 账本，旧有可见修订进入 outbox。禁用新增修订触发器后启动审计拒绝。 |
| 滚动升级和事务边界 | SQL 024 与 SQL 025 真实二进制同库运行时，旧实例的写入和删除仍触发索引更新。数据库回滚试写时，同时移除对应 outbox 记录。 |
| 隔离恢复和客户端 | 原生备份恢复保留已建持久投影，隔离库可搜索原正文。CLI、REST 和 MCP 均通过 Owner 重建且只读工具列表隐藏重建。 |

两库各通过 5 组存储合同及 6 项真实 Runner 回归。PostgreSQL 的真实 CodeGraph 回归通过。Go 全量竞态集成测试、构建、vet、lint、格式与 OpenSpec 严格校验通过。

迁移 SHA-256 为 `ff77a019562609a2533393044c6dedc7215483ec5daec1a1ac16f15197f4507f`。本轮覆盖持久性、正确性和授权，团队生产容量仍待验收。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## PostgreSQL SQL 026 团队规则发布与生效

2026-12-02。PostgreSQL 16.15 SQL 026 使用 TLS `verify-full`。两个同机 Hub 进程独立持有数据库连接池。SQLite SQL 042 与 PostgreSQL 使用同一 Hub 构建，SHA-256 为 `46abcbf097c5e8177ca0642b3623d0f6837ebd6746d993c96676a0d3d2a4d447`。接入前向 PostgreSQL 提交规则集返回 404。

| 验收项 | 结果 |
| --- | --- |
| 草稿与发布 | Owner 在两个实例维护同一草稿。过期草稿版本和错误发布摘要返回 409。发布固定其文件修订。同键同参返回原回执，同键异参拒绝。 |
| 固定与跟随 | 固定项目继续使用第 1 版。跟随项目读取第 2 版且只收到一条 `rule.released`。固定项目查询超出范围的发布返回 404。重复绑定时的过期预期返回 409。 |
| Agent 生效规则 | REST 和 CLI 解析项目作用域。MCP 工具按权威任务标签和 Cursor 目标合并。静态规则 URI 只解析静态规则。普通 Agent 草稿与跨项目读取均拒绝。 |
| 续租和恢复 | 在第 1 版领单，发布第 2 版后跨实例续租。租约代次相同，规则摘要更新。相同摘要基线使 `hub-resume` 报告 `out_of_date`，并返回命中的任务规则。 |
| 升级与审计 | 并发启动升级至 SQL 026，保留 SQL 025 全量账本。删除固定发布外键时启动审计拒绝，恢复外键后通过。迁移 SHA-256 为 `861ada356e559f285f1af5a178d31475cafdbcfaa072087dbf95d058705a6acd`。 |

两库各通过 5 组存储合同及 6 项真实 Runner 回归。PostgreSQL 的真实 CodeGraph 用例一并通过。Go 全量竞态集成测试、构建、vet、lint、格式与 OpenSpec 严格校验通过。团队版 Planner 委托、项目变量和覆盖、工作区回执及 MUI 规则管理仍在 OpenSpec 跟踪。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
node e2e/mantis/hub-independent-credentials.mjs /path/to/mantis-hub
```

## PostgreSQL SQL 027 规则委托与覆盖

2026-12-02。使用 PostgreSQL 16.15 SQL 027、TLS `verify-full` 与两个独立 Hub 进程。SQLite SQL 042 使用相同构建，Hub SHA-256 为 `f08a9f6eebe9594520ea039bb158b5003b25af110abb628d3079a27cecc8cfc4`。接入前 `PUT /rule-grants` 返回 404。

| 验收项 | 结果 |
| --- | --- |
| 规则集委托 | Owner 通过 REST 和 MCP 管理授权。Planner 从 MCP 发现并编辑获准草稿，在另一个实例回读。相同授权用于 REST 写入或其他规则集时返回拒绝，发布由 Owner 完成。 |
| 项目覆盖 | Planner 的 REST 授权可读取和写入获准项目的覆盖。MCP 拒绝同一授权。重复提交旧版本返回 409。项目替换规则和仓库移除规则分别按作用域生效。 |
| 模板变量 | Owner 更新项目显示名和变量后，另一实例渲染项目值覆盖发布默认值，并输出配置的 Hub 地址。旧变量版本返回 409，Planner 的更新被拒绝。 |
| 撤销与轮换 | 撤销授权后，Planner 的工具列表隐藏编辑入口，缓存调用和草稿读取均拒绝。HTTP 鉴权后暂停的写请求在另一实例撤权后恢复，事务拒绝并保留原草稿。主凭证轮换保留授权版本；同 Agent 的独立 Token 使用自己的权限。 |
| SQL 升级 | SQL 027 保留 SQL 026 的规则固定项及迁移账本。删除凭证外键后启动审计拒绝。迁移 SHA-256 为 `53234e7323636eb48492314231b56b06b2927ce84ca03a363eeac80e99d0f4f2`。 |

两库分别通过 5 组存储合同和 6 项真实 Runner 回归，PostgreSQL 真实 CodeGraph 回归一并通过。Go 全量竞态集成测试、构建、vet、lint、格式及 OpenSpec 严格校验通过。工作区规则同步回执及团队 MUI 规则页继续跟踪。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
node e2e/mantis/hub-independent-credentials.mjs /path/to/mantis-hub
```

## PostgreSQL SQL 028 团队规则工作区回执

2026-12-02。PostgreSQL 16.15 SQL 028 使用 TLS `verify-full` 连接两个独立 Hub 进程。SQLite 3.51.2 SQL 042 使用相同 Hub 构建，SHA-256 为 `7bd19bb9b4fc58fc9500e7d3227a6d43b753cff7d6ff71ed2eceb41dbf45a950`。接入前 PostgreSQL `POST /rules/workspaces/status` 返回 404。

| 验收项 | 结果 |
| --- | --- |
| 独立工作区 | 同一 Agent、同一机器名的两个实际目录各有独立摘要。CLI 安装并回读 `AGENTS.md` 后确认。另一实例显示两个已同步回执。 |
| 刷新与状态隔离 | 正常发布后 Chromium 显示两处过期。同步第一处后仅第二处过期且仍保留旧文件。同步第二处后提醒清零。 |
| 版本与幂等 | 双实例并发提交同一请求返回同一回执。规则更新后仍可重放原回执。同键异参或新确认携带旧摘要返回 409。两处初次确认以及一处刷新只产生三条同步事件。 |
| 回执权限 | 只读身份上报被拒，列表空且不能查看他人工作区。跨项目读取被拒。Owner 可以查看最近回执。撤销报告 Agent 后，两处显示为无法核对。 |
| MUI 规则管理 | Owner 新建草稿、发布、固定和跟随版本、管理项目变量及仓库覆盖。Planner 编辑获准草稿，撤权后已打开的页面隐藏编辑与未发布正文。Reader 可查看已发布正文。 |
| 启动迁移 | SQL 028 事务升级保留 SQL 027 账本。删除按报告者查询的索引时启动审计拒绝。迁移 SHA-256 为 `127de0b07588fc4dad22f6639f6c1de6eb6a052f0e7d6beba1e65a2705247a5e`。 |

两库各通过 5 组存储合同和 6 项真实 Runner 回归。PostgreSQL 真实 CodeGraph 回归及 SQLite 全量 Chromium 实时管理台复验通过。Go 全量竞态集成测试、构建、vet、lint 及格式检查通过，MUI 通过 TypeScript 检查和构建。两库均复用 MUI 和 CLI 现有入口。

```sh
npm --prefix mantis/web run build
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 MANTIS_VERIFY_POSTGRES_RULES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
node e2e/mantis/hub-realtime-ui.mjs /path/to/mantis-hub mantis/web/dist
```

## Hub 跨通道授权与在途撤销

2026-12-02。SQLite 3.51.2 SQL 038 与 PostgreSQL 16.15 SQL 016 使用同一 Hub 构建，SHA-256 为 `db11e4f6cee0d822a6bca56a84fdda9692104d6dc4fce79ffed259a896cc4587`。PostgreSQL 使用两个独立连接池和 TLS `verify-full`。

| 验收项 | 结果 |
| --- | --- |
| SQLite 查询快照 | 回归用例覆盖 12 个查询，包括项目、任务、计划、仓库、执行记录、Presence 和事件。撤销提交后的已认证身份被拒绝，Owner 对照读取成功。 |
| SQLite 真实命令入口 | 暂停已通过 HTTP 认证的真实 Handler，待另一 Hub 连接提交撤销后继续。REST 建单返回 401，MCP 查询返回 `UNAUTHORIZED`。没有新增任务和业务事件。 |
| PostgreSQL 工具发现与提交 | 独立连接池提交撤销后，已认证且尚未完成读取的 MCP 请求返回 `UNAUTHORIZED`。真实领单写锁竞态再次验证撤权先提交时没有任务变更或领单事件。 |
| 工具权限与通道 | SQLite 复核只读、执行 Agent、管理员、Reviewer 和 Owner 的预期权限。MCP 规则草稿授权不能通过 REST 使用，REST 覆盖授权不能通过 MCP 使用。撤销后从发现中删除入口，缓存调用也被拒绝。 |
| 持续连接 | 两库 SSE 复验撤销后关闭。实际 stdio 子进程在已连接时跨 Hub 撤销，后续工具发现和身份调用均失败。 |
| 回归 | 两库共用存储合同各 5 项。真实 Chromium 复验 MCP 向导、SQLite 看板与规则管理。PostgreSQL 真实 Runner 六项和 CodeGraph 通过。 |

```sh
(cd mantis && go test -race ./hub -run 'TestProjectReadsRejectAnIdentity|TestSQLiteInFlight|TestProjectEventStream|TestRuleGrant_|TestMCPDiscovery' -count=1 -v)
(cd mantis && go build -trimpath -o /tmp/mantis-hub-read-fence ./cmd/mantis-hub)
node e2e/mantis/hub-realtime-ui.mjs /tmp/mantis-hub-read-fence mantis/web/dist
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

Hub 全量 Go 竞态集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。独立多 Token 与通用授权模型继续由 3.4 跟踪。桌面客户端实装矩阵继续由 3.8 跟踪。

## Hub 入口配额与部署安全

2026-12-02。SQLite 3.51.2 SQL 038 与 PostgreSQL 16.15 SQL 016 使用同一个 Go Hub 构建。二进制 SHA-256 为 `666016e58b0821d948ae834f6d6b7975baf2bf6ae941f9fb0a15b870f4a8d888`。同机独立进程测试，PostgreSQL 数据库连接启用 TLS `verify-full`。

| 验收项 | 结果 |
| --- | --- |
| Token、IP 与租户 | 同一 Token 的 REST 请求耗尽额度，下一次 MCP 请求返回 429、`RATE_LIMITED` 和 `Retry-After`。补充额度后恢复。匿名注册参与 IP 与租户计量。伪造转发地址不能重置额度。同库两个租户分别计量。 |
| 并发 | 竞态测试分别持有单一 Token、IP 或租户的普通请求名额并复验释放。真实 SSE 达到独立并发上限时仍能查询身份。断开后能重新订阅。 |
| 浏览器与 TLS | Chromium 验证允许来源的带凭证跨域预检和实际访问，未列入的来源被拦截。真实 Hub 证书通过客户端校验，无 TLS 的通配监听被拒。 |
| 大小与类型 | MCP 以分块上传超过 4 MiB 得到 413，公开旧版注册超过 4 KiB 得到 413，非 JSON 媒体类型得到 415。 |
| 日志 | DEBUG 保留实际路由和耗时。收集日志中未出现 Bearer、Cookie、租约凭证、请求正文和查询参数的测试标记。 |
| 回归 | SQLite 入口 7 项，PostgreSQL 入口 8 项，失败及跳过均为 0。SQLite 另通过 Chromium 跨域用例。两库共用存储合同各 5 项，真实 Runner 用例各 6 项。Chromium 管理台和 PostgreSQL CodeGraph 复验通过。 |

```sh
(cd mantis && go test -race ./hub -run '^TestRequestGuard_' -count=1 -v)
(cd mantis && go build -trimpath -o /tmp/mantis-hub-ingress ./cmd/mantis-hub)
MANTIS_VERIFY_INGRESS_BROWSER=1 node e2e/mantis/hub-ingress.mjs /tmp/mantis-hub-ingress
GIN_MODE=release MANTIS_HUB_BIN=/tmp/mantis-hub-ingress \
  go test -race -count=1 -run '^TestMantisHub' -v ./internal/runner
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

Hub 全量 Go 竞态集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。配额以 Hub 进程为边界。若配置共同入口，按代理实际信任边界统一控制跨副本合计。两库本地脚本已接入 CI 矩阵，GitHub 托管运行由发布门禁继续核对。

## PostgreSQL MCP 身份与接入向导

2026-12-02 使用 PostgreSQL 16.15、数据库 TLS `verify-full`、SQL 014、同机双 Hub 和 Chromium。接入前 `/whoami`、Agent 名单和派发列表返回 404。MCP 初始化也未公布会话提示与资源。接入后可用 `serve -driver postgres -web-dir` 启动同一套 MUI 管理台。

| 场景 | 实测结果 |
| --- | --- |
| 身份与恢复 | REST、MCP HTTP 和实际 stdio 返回当前作用域。Agent 在另一实例读到自己的任务和最新审核反馈，并完成同身份换代恢复。到期、Runner 占用及其他人的租约不参与恢复。 |
| 提示与资源 | `hub-start` 根据身份显示操作引导。 `hub-resume` 和只读资源返回最近的检查点与笔记。恢复票据格式脱敏。跨项目提示和资源读取被拒。 |
| 项目页面 | Agent 名单读到角色、当前任务、机器与心跳。撤销后状态显示为禁用。六项真实 Runner 测试通过，实际派发结果保留关联任务、工作流与运行 ID。 |
| MUI 接入向导 | Owner 选择已有只读身份或签发 Reviewer。复验六种环境变量模板、剪贴板、键盘、窄屏、真实 HTTP 及 stdio 自检。跨项目与撤销凭证被拒。 |

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" bash e2e/mantis/postgres-schema.sh
```

SQLite 的 Chromium 向导、看板、审核、规则、离线和实时同步回归通过。SQLite 与 PostgreSQL 各通过五组共用存储合同。Hub Go 竞态与集成测试、构建、vet、lint、格式及 OpenSpec 严格校验通过。

规则渲染和知识库继续由 PostgreSQL 适配任务跟踪。快照历史见 [SQL 015 验收](#postgresql-sql-015-任务快照历史)。Codex、Claude Code 和 Cursor 原生客户端工作区联调由 3.8 跟踪。

## PostgreSQL SQL 015 任务快照历史

2026-12-02 用 PostgreSQL 16.15、数据库 TLS `verify-full` 和同机双 Hub 验证。接入前 MCP 返回 `unknown tool "list_snapshots"`。SQL 014 至 015 升级保留原 14 条迁移记录，新增 SQL 的 SHA-256 为 `54af4e0a139763279db54554812d14e6e4f395d8578a6149f6159d93a7a0fd57`。

| 场景 | 实测结果 |
| --- | --- |
| 升级回填与旧写入 | SQL 014 的现有检查点登记为版本 1，保留正文、作者、时间和未过期租约。升级后使用相同的旧写入语句产生版本 2。 |
| 结构审计 | 临时停用历史触发器时，另一个实例的审计失败。恢复触发器后审计通过。 |
| 并发保存与交接 | 两个 Hub 同时保存各获得一个连续版本。交接带快照时追加版本。重放同一交接回执没有新增版本。 |
| 写入回滚 | 注入项目事件写入错误。当前检查点、历史列表和项目游标保持原值。 |
| MCP 与权限 | 最新查询返回正文和版本，游标分页返回历史摘要。MCP HTTP、实际 stdio 和恢复资源读到同一最新版本。跨项目查询和旧租约写入被拒。 |

`bash e2e/mantis/postgres-schema.sh` 同时复验空库双实例初始化、SQL 015 账本及 PostgreSQL 共用存储合同。部署升级应先运行 `make mantis-db-upgrade MANTIS_DB_DRIVER=postgres`，再以 `make mantis-db-status MANTIS_DB_DRIVER=postgres` 核对版本。

PostgreSQL 和 SQLite 各通过五组共用存储合同。启用可选真实用例后，六项 Runner、真实 CodeGraph 和 Chromium 接入向导通过。Hub Go 全量竞态与集成测试、构建、vet、lint、格式和 OpenSpec 严格校验通过。

## 一万任务看板与并发写入

2026-12-02 在 Apple M4 Pro、12 核、24 GiB 的同一物理机器上测试。两实例共用一个权威库，SQLite 使用 WAL，PostgreSQL 使用 TLS `verify-full` 且每实例连接池上限为 16。单项目共 10,000 项，最终包含 8,000 个已完成、1,680 个待办与 320 个待审核任务。

20 个 Agent 分摊到两个 Hub。每个会话执行 16 轮领取、心跳、快照及交接。每库共 1,280 次真实 REST 写入，延迟从发送请求计至完成 JSON 解码。看板在 Chromium 的五个新会话中测量，从点连接到首个可见任务及后续渲染帧，应用资源已载入登录页。

| 后端或版本 | 写入成功 | 混合写入 p95 | 看板首屏 p95 | 首屏已完成卡片 |
| --- | --- | --- | --- | --- |
| SQLite 分页前 | 1280/1280 | 11.3 ms | 1311 ms | 8000 |
| SQLite 分页后 | 1280/1280 | 21.5 ms | 141 ms | 12 |
| PostgreSQL 分页后、租约优化前 | 1280/1280 | 91.9 ms | 100 ms | 12 |
| PostgreSQL 租约优化后 | 1280/1280 | 102.7 ms | 95 ms | 12 |

两库浏览器复验了翻页、返回原页与搜索末尾第 8,000 个完成任务。PostgreSQL 普通心跳 p95 从 91.3 ms 降至 9.9 ms。最终混合写入中，领取、快照和交接的 p95 分别是 104.4、119.6 和 104.2 ms。独立的 `pg_stat_statements` 诊断中，Project 行锁查询平均耗时约 42.3 ms。混合写入门禁继续跟踪。

```sh
make mantis-hub mantis-web
node e2e/mantis/hub-capacity.mjs bin/mantis/mantis-hub mantis/web/dist /tmp/mantis-capacity-sqlite.json
MANTIS_CAPACITY_REPORT=/tmp/mantis-capacity-postgres.json bash e2e/mantis/postgres-schema.sh
```

脚本在写入有失败、写入 p95 达到 50 ms 或首屏 p95 达到 500 ms 时以非零状态告警。PostgreSQL 本轮命中写入告警。实时回收、撤权、依赖竞争、审批及真实 Runner 回归通过。Hub 全量 Go 竞态与集成测试、构建、vet、lint、格式与 OpenSpec 严格校验通过。

### PostgreSQL 热路径复验

同机同版本复现 90.9 ms 的混合写入 p95。PostgreSQL `auto_explain` 和独立的实际执行计划发现，批量导入后还未更新统计时，任务主键点查选中用于清单的复合索引。其过滤步骤遍历了其余 9,999 项。附加完整主键的上下界后，复现实例的通用计划采用 `tasks_pkey`。领单、续租、快照和交接在原事务中批量发送 SQL，继续按原边界锁定凭证、项目授权与任务租约，按提交顺序写入游标，并保留检查点历史与幂等回执。

| 实测阶段 | 写入成功 | 混合写入 p95 | 看板首屏 p95 |
| --- | --- | --- | --- |
| 本轮改动前 | 1280/1280 | 90.9 ms | 108 ms |
| 批量发送写语句 | 1280/1280 | 77.4 ms | 100 ms |
| 同时修正主键路径，第 1 轮 | 1280/1280 | 63.3 ms | 99 ms |
| 同时修正主键路径，第 2 轮 | 1280/1280 | 49.0 ms | 100 ms |
| 同时修正主键路径，第 3 轮 | 1280/1280 | 51.3 ms | 111 ms |

Go 竞态集成回归和 PostgreSQL 真库回归结束后，把相同脚本单独跑三轮。混合写入 p95 分别为 53.5、46.1、48.9 ms，首屏 p95 分别为 100、96、102 ms，各轮 1280/1280 成功。每轮均沿用 TLS、同步提交和原容量夹具。8.4 继续跟踪项目级排队对尾延迟的影响。人工 `ANALYZE` 的诊断单跑仍触发写入门禁，产品与正式容量脚本无需运行该诊断步骤。

增加报告的二进制 SHA-256 后，再跑一轮，写入 p95 为 48.8 ms，首屏 p95 为 97 ms，1280/1280 成功。Hub 二进制 SHA-256 为 `eef5dd9adbfd4b797ccf376f4c934ccb4ac35e28d9ce30a4b45052787b37cc45`。

五项 PostgreSQL 原生竞态用例、五组双 Hub 公共合同、六项真实 Runner、真实 CodeGraph 和 Chromium 向导已通过复验。

### 低权限 PostgreSQL 与 SQLite 容量复验

2026-12-02。Apple M4 Pro、12 核、24 GiB。同机双 Hub 和同一浏览器夹具。单项目 10,000 个任务，20 个 Agent，每轮 1,280 次 REST 写入。各轮最终状态均为 8,000 个完成、320 个审核、1,680 个待办，写入成功率 100%。每轮使用五个 Chromium 新会话，最后一页验证已完成任务翻页和搜索。

PostgreSQL 16.15 使用 `mantis_runtime`、只读启动审计、TLS `verify-full`、`synchronous_commit=on` 及每实例 16 个连接上限。SQLite 3.51.2 使用 WAL。当前 Hub SHA-256 为 `8f0cfc02de2c71fea27f5f2c47288f108dd2c888ca2cbb9a47370a14433577f7`。

| 后端或阶段 | 混合写入 p95，毫秒 | 看板首屏 p95，毫秒 | 写入和首屏双门禁 |
| --- | --- | --- | --- |
| PostgreSQL 低权限基线 | 57.2 / 47.8 / 40.4 | 104 / 98 / 101 | 2/3 |
| SQLite 活动观察优化前 | 64.4 / 22.9 / 32.2 / 50.6 | 110 / 100 / 101 / 111 | 2/4 |
| SQLite 当前构建 | 14.5 / 13.9 / 14.9 / 13.3 | 101 / 100 / 111 / 111 | 4/4 |
| PostgreSQL 当前构建，第一组 | 60.0 / 58.0 / 39.5 | 105 / 101 / 99 | 1/3 |
| PostgreSQL 当前构建，第二组 | 45.6 / 43.7 / 39.5 | 131 / 99 / 100 | 3/3 |

SQLite 的重复认证从 WAL 读取权限，按现有 30 秒观察窗口合并 Agent 活动更新时间。PostgreSQL 指定领单跳过健康待办任务的回收检查。未匹配时回收目标过期租约，再按原条件领单。交接在同一查询核对迁移与原生回执。

门禁使用混合写入 p95 小于 50 ms、看板首屏 p95 小于 500 ms，以及全部写入成功。工具保留四类命令的分项 p95。两项 PostgreSQL 超阈值结果保留，8.4 继续跟踪尾延迟稳定性。生产拓扑单独验收。

另开 `pg_stat_statements` 做诊断。该轮写入 p95 为 51.1 ms，首屏 97 ms。角色在该数据库执行了 993 次项目行锁查询，平均执行时间 18.248 ms，总计 18.120 秒，在高频查询中累计耗时最长。该时间包含锁等待与查询执行，诊断轮独立记录于正常门禁轮次。

完整 PostgreSQL TLS 复验通过原生竞态、五组存储合同、六项真实 Runner、真实 CodeGraph 及双向切换。指定领单在同一事务回收原过期租约，并保留检查点与事件。SQLite 双进程凭证回归验证近期认证跨越另一进程的写锁，观察窗口结束后继续更新活动时间。SQLite 五组存储合同、切换及独立凭证回归，Go vet、lint 和 OpenSpec 严格校验通过。

### PostgreSQL 检查点优化后的容量验收

2026-12-02。同一台 12 核 Apple M4 Pro，24 GiB 内存，同一份 20 Agent、单项目 10,000 任务夹具。PostgreSQL SQL 038 使用 `mantis_runtime`、TLS `verify-full`、同步提交以及每个 Hub 上限 16 的连接池。SQLite SQL 053 使用 WAL。最终 Hub 可执行文件 SHA-256 为 `eaa7cb4f53cbc472af5eae6f50d4bf7e51a62e9a66b149fdf9df50bd586cab2a`。

| 后端或阶段 | 混合写入 p95，毫秒 | 看板首屏 p95，毫秒 | 双门禁 |
| --- | --- | --- | --- |
| PostgreSQL 仅批量加锁及校验 | 41.0 / 46.8 / 60.5 | 102 / 101 / 130 | 2/3 |
| PostgreSQL 最终构建，五次启动独立数据库 | 40.9 / 45.7 / 40.6 / 41.5 / 41.6 | 99 / 106 / 99 / 119 / 113 | 5/5 |
| SQLite 同一最终构建 | 18.6 | 127 | 1/1 |

最终六轮均为 1,280/1,280 写入成功，最终为 8,000 个完成、320 个审核及 1,680 个待办任务。每轮 Chromium 使用五个新会话验证首屏，最后一个会话复验翻页、回到原页和搜索最末完成项。PostgreSQL 检查点命令 p95 为 25.4–38.5 ms。告警阈值沿用写入 50 ms 和首屏 500 ms。

续租和交接在一个批次依次提交加锁和验证语句。保存检查点从成功续租的行派生检查点、活动记录及项目事件。真库并发用例让检查点请求在项目锁上等待，在原锁持有者结束该租约后继续，确认返回 `LEASE_LOST`，历史版本和项目事件未被陈旧请求写入。任一业务写入失败时使用同一事务回滚。

同机双 Hub 容量门禁通过，OpenSpec 8.4 勾选。生产跨主机拓扑仍跟踪。复验入口为 `MANTIS_CAPACITY_REPORT=/tmp/capacity.json bash e2e/mantis/postgres-schema.sh`。

最终构建通过 PostgreSQL TLS 完整回归，包括五组存储合同、六项真实 Runner、真实 CodeGraph、低权限备份恢复及双向切换。SQLite 共用存储合同为五组通过，零失败，零跳过。Go vet、lint 和 OpenSpec 严格校验通过。

## CI 真库合同与报告门禁

首轮 `platform-required` 接入 SQLite 和 PostgreSQL 两个同机双实例作业。PostgreSQL 作业使用 Ubuntu 24.04 的 PostgreSQL 16 工具，以隔离端口初始化本地集群。数据库连接使用 `verify-full`。报告包含实际引擎、版本、存储模式版本、拓扑、Hub 二进制 SHA-256、通过数、失败数和跳过数。

| 本地实测 | 数据库版本 | SQL 版本 | 通过 | 失败 | 跳过 |
| --- | --- | --- | --- | --- | --- |
| SQLite 同机双 Hub | 3.51.2 | 36 | 5 | 0 | 0 |
| PostgreSQL TLS 同机双 Hub | 16.15 | 15 | 5 | 0 | 0 |

本地执行工作流使用的报告判据，两份证据通过。拒绝缺文件、错引擎、空样本、全跳过、部分跳过、失败和缺少构建指纹样例。PostgreSQL 另通过五项原生真库竞态测试与双实例迁移审计。GitHub 托管 CI 尚待分支推送后核对。MongoDB 和 ScyllaDB 沿用第 6、7 节最后一批验收排期。

```sh
make mantis-hub
MANTIS_CONTRACT_REPORT=/tmp/mantis-sqlite-contract.json node e2e/mantis/storage-contract.mjs bin/mantis/mantis-hub
MANTIS_CONTRACT_REPORT=/tmp/mantis-postgres-contract.json bash e2e/mantis/postgres-schema.sh
```

2026-12-02 复验使用当前工作树。SQLite 3.51.2、SQL 053 与 PostgreSQL 16.15、SQL 041 均为 7 通过、0 失败、0 跳过。直接执行工作流中的同一段判据，分别拒绝全跳过、缺失和错引擎报告。PostgreSQL 使用默认脚本入口完成 TLS、权限角色、迁移漂移检测、故障恢复、独立凭证、双向迁移与回执重放。PostgreSQL 合同二进制摘要为 `320feaa3fa6786d2a183608aa30361b6c807ca67d7eead1b7668bf819504fb68`。此记录来自本机运行。

2026-12-03，矩阵加入 MongoDB 8.0.32。Ubuntu 作业下载固定版本的官方发行包，校验 SHA-256 后运行三成员 TLS 与进程故障夹具。本机下载同一发行包，验证了 SHA-256 和包内 `usr/bin/mongod` 路径。工作流要求同一文件只有一份报告，从实际引擎、拓扑和配置版本核对结果，所有用例须通过且名称唯一。发布工作流继续查验发布提交对应的 `platform` 工作流成功状态。

直接运行工作流中的门禁脚本，SQLite、PostgreSQL TLS 和 MongoDB TLS 的真实结果均获接受，每份 7 项通过。旧判据接受错拓扑报告。该轮判据拒绝全部 15 个反例，覆盖错拓扑、错版本、错引擎、目录版本格式或目标不一致、报告结构错误、缺少构建摘要或夹具标识、缺少报告、全跳过、部分跳过、失败、缺项、重复用例及多份拼接报告。此轮只包含这三种引擎。

### 四库真库合同与 ScyllaDB 知识版本

2026-12-03（北京时间）。同一工作树构建的四份真实报告均通过逐库校验和四库汇总校验。工作流为 ScyllaDB 使用固定的 2025.1.17 镜像摘要。ScyllaDB 先以自动迁移模式启动一个 Hub，再以审计模式启动另一实例。

| 后端与本地拓扑 | 数据库版本 | 目录版本 | 通过 | 失败 | 跳过 |
| --- | --- | --- | --- | --- | --- |
| SQLite 同机双 Hub | 3.51.2 | SQL 053 | 7 | 0 | 0 |
| PostgreSQL TLS 同机双 Hub | 16.15 | SQL 044 | 7 | 0 | 0 |
| MongoDB 三成员 TLS，原主进程丢失后 | 8.0.32 | BSON 025 | 7 | 0 | 0 |
| ScyllaDB 单节点，双 Hub | 2025.1.17-0.20261111.ba0acfcb6d74 | CQL 004 | 7 | 0 | 0 |

首轮 ScyllaDB 真库暴露两个共享合同问题。成功领到下一项任务后，共享处理器调用了未启用的规则模块，连接被中断。另有并发认证和领取请求在争用同一保护记录时耗尽重试。修复后，20 个同任务请求恰好一个成功，其余都返回 `NOT_CLAIMABLE`。文档和记忆通过双进程的版本重放、同键变参、旧租约、撤权与删除水位检查。独立的原生服务夹具另验证 MCP 写文档后 REST 读、REST 写记忆后 MCP 读，以及七项真实 Runner。

直接调用工作流的两个 shell 判据。缺少后端、错引擎、错拓扑、错版本、缺用例、替换用例、版本账本不一致、全跳过和拼接多份报告九类样例均被拒。GitHub `man/main` 最新托管记录仍为原失败运行，本轮代码和四份本地报告尚未进入托管运行。ScyllaDB 的生产拓扑、容量、知识跨库映射及其他记忆模块继续验收。

## SQLite SQL 043 跨库切换前的源库冻结

2026-12-02。SQLite 3.51.2 从 SQL 042 升到 SQL 043，保留前 42 条账本。通过两个当前 Hub、一个升级前已启动的旧 Hub，以及冻结后的新版重启复验。当前 Hub SHA-256 为 `9ed11310bf095523f7f1e5d43320993c0f9c5821bdb55d077163f45a2bee5a19`。接入前 `db-cutover status` 返回未知命令。追加备份验证前，清单读取的切换字段为空。

| 验收项 | 结果 |
| --- | --- |
| 清理未决占用 | 活跃租约存在时拒绝冻结并保留原代次。交接待审后，同 ID 并发冻结只产生一次转换，两个独立 CLI 读到相同代次。 |
| 持久写入栅栏 | 两个当前实例及重启实例拒绝建单和签发凭证。已在运行的 SQL 042 旧实例尝试建单也被数据库拒绝。冻结仍可预览图谱清理，执行被拒且候选文件仍在。 |
| 快照及原凭证 | 执行原生 WAL 快照并恢复到隔离目录。待审任务、提交修订、交接笔记及检查点可用原 Agent Token 读取。恢复库维持冻结。 |
| 清单与启动审计 | 快照清单记录切换 ID 和代次。篡改清单 ID 拒绝恢复。缺少 Agent 写入触发器时启动审计拒绝。SQL 043 SHA-256 为 `317ccd39f4443a8d60bec4db58375445e20d96d2e5a1afaebca5b9c339ca665e`。 |
| 目标启用前取消 | 错误 ID 和过期代次拒绝。正确 ID 与当前代次将源恢复为可写，重复取消返回同一状态。 |

SQLite 与 PostgreSQL 各通过 5 组存储合同和 6 项真实 Runner 回归，PostgreSQL CodeGraph 回归通过。Go 全量竞态集成测试、构建、vet、lint 及格式检查通过。切换夹具已接入 SQLite CI 作业并以本地相同入口复验。PostgreSQL 业务数据导入、目标独占写入和接写后的反向恢复继续由 5.4、8.5 跟踪。

```sh
node e2e/mantis/sqlite-cutover.mjs /path/to/current-mantis-hub /path/to/sql-042-mantis-hub
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## PostgreSQL SQL 029 跨库暂存与写入栅栏

2026-12-02。源为 SQLite 3.51.2 SQL 043，目标为 PostgreSQL 16.15 SQL 029，通过 TLS `verify-full`。当前 Hub 构建 SHA-256 为 `4c42f6d171f69b539a122be1ef55238e5dff42e2451874968ecbecfb80fa37db`。接入前 `db-cutover stage` 被识别为不支持的操作。

| 验收项 | 结果 |
| --- | --- |
| 源和目标准入 | 用经过校验的冻结备份与专用空目标。目标已有租户时拒绝暂存，原租户记录保留。暂存回执记录冻结 ID、代次和源 SQLite 镜像的 SHA-256。 |
| 状态与凭证 | 真库回读三项任务、一条依赖、九条项目事件、一条待回写项。原任务 ID、标签、待审状态、租约代次和提交修订保留。独立凭证的 Token ID、摘要、项目坐标、MCP 通道和任务读取策略与源一致。 |
| 原子回滚和重放 | PostgreSQL 导入任务时注入约束失败，之前写入的租户和凭证全部回滚。两个并发同源暂存返回同一回执，异目标租户重放被拒绝。 |
| 目标业务写入 | 暂存后，应用启动的租户写入、直接 SQL 新建租户及更新任务均被拒绝。禁用任务写入触发器时审计拒绝，恢复触发器后通过。 |
| 迭代范围 | 任务笔记、检查点、需要密钥及其他待转换关系按表计数。已转换数据可通过 CLI 或只读 SQL 核对。目标激活、完整映射及反向恢复由 5.4、8.5 继续跟踪。 |

SQLite 和 PostgreSQL 各通过 5 组存储合同与 6 项真实 Runner 回归，PostgreSQL CodeGraph 回归通过。Go 全量竞态集成测试、构建、vet、lint 和格式检查通过。SQL 029 保留先前 28 条迁移账本，文件 SHA-256 为 `aa0fce91699a0571dc9803588124250ba7f0ca5de1f15cb379430132a7f29f39`。

## PostgreSQL SQL 030 跨库任务历史与审核回执

2026-12-02。使用 SQLite 3.51.2 SQL 043 和 PostgreSQL 16.15 TLS `verify-full`。共同测试的 Hub 二进制 SHA-256 为 `19ce6cbc87b5578c4abe1c3b4d2f147d4a75ffdfe1669578a765371a8ba19cb0`。SQL 030 文件 SHA-256 为 `57a2178b1a91900f82d3d0a44aeb8ac84023cb6bafe4e9ee93dc848ec2db03a3`。

| 验收项 | 实测结果 |
| --- | --- |
| 新目标和 SQL 029 旧暂存目标 | 两条路径都保存 3 条原 ID 的笔记、2 个检查点版本和 1 份原审核回执。SQL 029 首轮缺少笔记计数，验证用例在新增映射前失败。升级和重试只对未完成映射补录，同源重放的计数保持稳定。 |
| 原凭证和响应 | 独立测试 HTTP Handler 使用原 Agent 凭证读取原笔记字段和最新检查点。原 Reviewer 按同一请求 ID 与参数重放时得到原响应，调整参数返回 HTTP 409。 |
| 历史和写入栅栏 | SQL 核对两版检查点及当前指针。目标全程维持 staged，重复暂存不会追加重复版本。两张新增表拒绝 TRUNCATE，逐个禁用其栅栏后均被状态审计拒绝。 |
| 通用回归 | 两库各 5 组黑盒存储合同，0 失败、0 跳过，两库各 6 项真实 Runner 回归，PostgreSQL CodeGraph 回归。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。已有暂存升级可用 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向 SQL 029 构建复验。Hub 全量 Go 集成竞态测试、构建、vet、lint 及格式检查通过。目标启用、剩余业务域映射及接写后回退由 5.4、8.5 继续跟踪。MongoDB 与 ScyllaDB 可提前完成适配代码，真实实例验收排在第 6、7 节最后一批。

## PostgreSQL SQL 031 跨库 Runner 历史与绑定

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 031，连接使用 TLS `verify-full`。两库黑盒合同和真实 Runner 回归使用同一 CLI 构建，SHA-256 为 `d4554be7c117c377091292ec1f1e1b1049a9b7e214eece9126fc8e0b9848da5c`。SQL 031 文件 SHA-256 为 `8eeca67d392347f9f6bb60eff10c4c7f6c3917d71b1b33c8b70e3c1c02af53aa`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次导入及已暂存升级 | SQL 030 目标原报告标为待转换的派发记录，升至 SQL 031 后同源补录。两条路径各导入 3 条已结算执行、1 个绑定和 1 条自动派发策略，保留原迁移账本。 |
| 原任务与绑定 | 一个通过 HTTP 执行平台夹具生成的成功运行，以及两个来自旧格式的失败、取消运行均可定位到原任务。两个旧记录的派发键和目标快照保持缺失。项目派发列表、原运行链接、证据、历史目标和更新后的可选绑定与源端一致。 |
| 身份与重复执行 | 原 Agent 按原参数重放或按原请求 ID 恢复，均返回原终态回执。改参返回 409，Reviewer 发起执行返回 403。两种重放均未进入上游处理。目标无执行占用及 Runner 出站记录。 |
| 原子性 | 向 Runner 执行表注入故障，目标阶段与原导入回执保持一致，绑定和已结算执行的本批写入全部回滚。重试恢复后，目标仍拒绝业务写入。 |
| 独立回归 | SQLite 和 PostgreSQL 各通过 5 组黑盒存储合同与 6 项真实 Runner，PostgreSQL CodeGraph 验收随同一全量脚本运行。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为 SQL 030 构建可以复验已暂存升级。Hub 全量 Go 集成竞态测试、构建、vet、lint 及格式检查通过。5.4 和 8.5 继续跟踪密封知识、其他命令回执、独占接写和反向恢复。

## PostgreSQL SQL 032 跨库任务命令回执

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 032，连接使用 TLS `verify-full`。两库合同和真实 Runner 使用同一 Hub 构建，SHA-256 为 `6247e9b04cd631b471524a41b141c37f542054eed3c6afe2feb0fd52788b2fd3`。SQL 032 文件 SHA-256 为 `ed669578442084fec527167db8b9745a8322a2bf4988d96b5c7c4000d44cbe81`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存和已暂存升级 | 新目标与 SQL 031 已暂存目标均导入 8 条普通任务命令回执。原 SQL 031 测试在回执计数处失败。升级保留 SQL 031 账本。同源补录及并发重试的回执计数一致。 |
| 原请求重放 | 原 Agent 通过七个接口核对建单、批量建单、编辑、排序、添加依赖、移除依赖和释放。重放的 JSON 与各次源响应一致。七组改参请求均返回 HTTP 409。 |
| 历史与权限 | SQL 核对归档保留 Owner 的旧表建单回执，并确认禁用依赖仍以历史记录保存。目标需通过当前凭证及项目权限，原 Agent 的释放重放不再要求已释放的旧租约仍有效。 |
| 事务回滚与栅栏 | 向回执表注入写入失败，回执表保持空，原阶段与计数保留。重试后目标仍是 staged。新表拒绝 TRUNCATE，禁用触发器后状态审计拒绝。 |
| 回归 | 两库各通过 5 组存储合同和 6 项真实 Runner，PostgreSQL CodeGraph 回归通过。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。已有暂存升级可用 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向 SQL 031 构建复验。Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。领单和交接包含租约的回执仍待转换，5.4 和 8.5 持续跟踪密封知识、独占接写和反向恢复。

## PostgreSQL SQL 033 跨库领单与交接回执

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。两库合同和真实 Runner 使用同一 Hub 构建，SHA-256 为 `5ab86925253493db958be9501d891fe5193c3e36ea58b18860849802153a20d7`。SQL 033 文件 SHA-256 为 `87b4b4ec698dbf15a194fdabaf47a1089042d2dc32f75388a6970bae0ec73adb`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存与已暂存升级 | 新目标和 SQL 032 已暂存目标均导入 6 条领单与续领密文，以及 4 条交接回执。SQL 032 在新计数断言处失败。SQL 033 保留旧迁移账本。 |
| 原领单请求重放 | 原 Agent 重放空领单仍返回空。旧租约返回 `LEASE_LOST`，改参请求返回 `CONFLICT`。目标继续处于暂存。 |
| 原交接请求重放 | 不续领、空续领、原先签发过续领及旧格式续领四例都保留原任务响应。已签发但失效的续领返回 `next_lease_lost`。改参重放返回 409。 |
| 密文与事务 | SQL 查验交接归档没有 `next` 和嵌套明文 `claim_token`。导入时保持领单回执密文。SQL 032 目标补录中注入交接回执写入故障，目标状态回滚。两张新增表的暂存写入栅栏及审计通过。 |
| 尚待续领的恢复 | 在独立的可写 PostgreSQL 业务夹具中，用两连接池并发重放同一待续领交接，两边得到同一份新租约。原交接事件仍只记录一次。 |
| 回归 | 两库各通过 5 组存储合同和 6 项真实 Runner。PostgreSQL CodeGraph 回归通过。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。已有暂存升级可用 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向 SQL 032 构建。Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。待续领使用独立可写业务夹具验收。5.4 和 8.5 继续跟踪密封知识、完整切换、独占接写及反向恢复。

## 跨库密封文档与修订

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。本次复用 PostgreSQL 文档修订与项目密钥表。Hub 构建 SHA-256 为 `085630425e81f631bedfc6e971d2f06d0bf8dcf86155e69ef5d65363a5d12820`。

| 验收项 | 实测结果 |
| --- | --- |
| 空目标和已暂存目标 | 两条路径均补录 4 个修订并保留原报告中的已导入业务。上一构建在文档计数断言处失败。重复暂存不会生成重复修订。 |
| 正文及元数据 | 原 Agent 通过常规文档接口读回项目双版本、计划文档和任务二进制文档。精确修订和最新修订的内容、作者、时间和媒体类型与源一致。 |
| 源与目标密钥 | 源和目标使用不同密钥文件。目标持久化自身项目密钥标签，文档密文使用目标密钥 ID。错误源密钥被拒绝，已暂存目标用错误目标密钥重放也被拒绝。 |
| 事务及栅栏 | 第二个修订插入失败后，文档和目标密钥标签均回滚，原暂存阶段保持。重试通过。两张表拒绝 TRUNCATE，禁用任一暂存触发器后状态审计拒绝。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为领单和交接回执阶段的 SQL 033 构建，可复验已暂存目标补录。两库各通过 5 组存储合同与 6 项真实 Runner 回归。PostgreSQL CodeGraph、Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。计划候选、记忆、图谱及跨库接写仍由 5.4 和 8.5 跟踪。

## 跨库分支权限与代码图谱

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。复用 PostgreSQL 图谱和分支表。两库合同使用同一 Hub 构建，SHA-256 为 `fe01567e583cae943104215aca8cd9fec767d13656065fe837d769faff0b4269`。

| 验收项 | 实测结果 |
| --- | --- |
| 新目标和已有暂存目标 | 旧构建在三份图谱快照计数断言处失败。两条暂存路径均保存 1 份分支清单、1 套 ref 策略、4 条授权、3 份快照、5 条构建和 4 个分支指针。已有文档修订继续可读。 |
| 分支、历史和授权 | 默认分支读取最新基线，功能分支读取自己的图谱，历史提交仍使用原快照 ID。保留另一个分支对旧快照的复用，以及待完成的构建。未授权身份的分支列表受限，默认查询返回 403，历史提交隐藏。 |
| 查询通道 | 八项 HTTP 读取和权限检查与 SQLite 源一致，Streamable HTTP MCP 的默认与历史提交查询返回同样结果。 |
| 对象及事务 | 图谱使用独立目标对象目录和目标密钥重新加密。图谱指针写入故障触发数据库回滚，并清理本批三个对象。篡改暂存文件后重放因摘要不匹配被拒绝，复原后通过。检查缺少目标图谱目录的错误。 |
| 回归 | 两库各通过 5 组存储合同和 6 项真实 Runner，PostgreSQL 原生 CodeGraph 集成通过。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。已暂存升级使用 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向密封文档阶段的 SQL 033 构建。既有测试从同一冻结镜像补录，目标继续处于 staged。Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。计划候选、记忆、规则、独占接写和反向恢复继续由 5.4 和 8.5 跟踪。

## 跨库计划候选与分段暂存

2026-12-02。SQLite 3.51.2 SQL 043 到 PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。复用 PostgreSQL 原生的候选、分段暂存、文件及冲突表。Hub 构建 SHA-256 为 `714fa07e681bf4fd005e2df9794252d6d135fd60e959520e05a69657c6be4fad`。

| 验收项 | 实测结果 |
| --- | --- |
| 新目标和已有暂存目标 | 旧构建在候选计数断言处失败。两条路径均保存 3 条候选、2 条分段暂存、1 份已上传文件和 2 条冲突。一条计划的导入版本从旧暂存值 1 校正为原源端的 2。 |
| 历史与冲突 | 复验两次原发布及一个待发布候选。已审核冲突保留审核人和时间。待审列表内容与源一致，PostgreSQL 时间输出按 UTC 核对。 |
| 回执重放 | 独立可写测试副本通过常规 REST 重放原发布响应，按原暂存 ID 读回已链接候选。内联重试也匹配到该候选。Agent 用同一请求提交返回 403。 |
| 原分段续传 | 在同一可写测试副本用原 ID 补传缺失文件，原已上传文件可读。新候选基于版本 2，发布后为版本 3，任务 ID 与原发布一致。 |
| 加密与回滚 | 校验候选指纹和文件清单，目标用其密钥重封候选与文件。注入分段文件写入失败后，计划版本、候选和暂存记录一同回滚，原暂存回执保持。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为图谱迁移阶段的 SQL 033 构建可复验补录。两库各通过 5 组存储合同和 6 项真实 Runner 回归。PostgreSQL CodeGraph、Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。目标验收库继续保持 staged，可写测试副本用于业务重放与续传。正式接写、记忆、规则及反向恢复仍由 5.4 和 8.5 跟踪。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh
```

## 跨库记忆版本与文件冲突

2026-12-02。SQLite 3.51.2 SQL 043 → PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。Hub 构建 SHA-256 为 `67aa201f41b996871d225af295109444dd144b497fcd775b45a2b2f777a0ee5f`。上一版构建在记忆版本计数断言失败。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存与补录 | 同一冻结源镜像分别暂存到新目标与上一版已暂存目标。两条路径均导入 7 条记忆版本、1 条软删标记、1 个文件冲突和 1 个固定引用。并发重复导入返回相同结果。 |
| 历史与授权 | 原审核员可读项目的历史与当前版本及任务交接记忆。原 Agent 可读私有正文。审核员读私有内容和文件冲突返回 403，已删除版本返回 404。 |
| 加密与检索 | PostgreSQL 正文和离线候选使用目标密钥。重建 2 条可见项目和任务检索投影，待处理队列为 0，源和目标的审核员检索结果一致。 |
| 文件审批 | 独立可写测试副本读回固定的旧版本和原冲突内容。审核员审批返回 403，Owner 采用原离线候选后生成文件版本 3。 |
| 失败与写栅栏 | 注入检索投影写入失败后，记忆、候选、固定引用、索引和暂存进度整体回滚。实际目标仍处于 staged，Hub 启动和直接写入被拒。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为计划候选迁移阶段的 SQL 033 构建可复验已有目标补录。两库各通过 5 组共用存储合同，0 失败、0 跳过，并各通过 6 项真实 Runner 回归。PostgreSQL CodeGraph 集成、SQLite 冻结和恢复写入、Hub 全量 Go 集成竞态测试、构建、vet、lint 和格式检查通过。

该构建的暂存报告将记忆命令回执列为待迁移项，后续见 [原回执复验](#跨库记忆命令回执)。规则、正式接写和反向恢复继续由 5.4、8.5 跟踪。MongoDB 和 ScyllaDB 可提前编写和评审代码，真库验收及发布按第 6、7 节排在最后一批。

## 跨库记忆命令回执

2026-12-02。SQLite 3.51.2 SQL 043 → PostgreSQL 16.15 SQL 033，连接使用 TLS `verify-full`。本轮 Hub 构建 SHA-256 为 `fa32a3bd73369f3f62bf9dc8dcd0f5f7df100f8be8b37641d5a3ad072c327ee2`。上一版在回执计数处显示 `undefined !== 4`。扩大夹具后，旧实现迁移 Owner 私有记忆触发外键错误 `23503`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存与补录 | 导入 5 条记忆命令回执、11 条记忆版本、2 条软删除标记、2 个文件冲突。并发重复暂存返回同一报告。 |
| 当前授权 | 原 Agent 重试自己的删除。Owner 重试省略所有者字段的私有记忆删除、两次文件同步及原审批。审核员重试均返回 403。 |
| 原始结果 | 五次原请求响应与 SQLite 一致。已审批文件的旧同步仍返回最初的待审回执。五次异参重试均返回 409，项目快照和事件游标一致。 |
| 写入失败 | 回执写入失败整批回滚。同一事务中后续检索写入失败也撤销已经写入的回执。目标暂存报告保持原值。 |
| 身份与接写边界 | 暂存阶段只有保留的 Owner ID，令牌和项目授权均为空。独立可写副本以目标配置启用原身份并复验。实际目标保持 staged。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为计划候选迁移阶段的 SQL 033 构建可复验补录。两库各通过 5 组存储合同和 6 项实际 Runner 回归，PostgreSQL CodeGraph 集成及早期 SQL 版本的 Runner 启动兼容通过。Go 全量集成竞态测试、构建、vet、lint 和格式检查通过。回写确认记录、规则、正式接写和反向恢复继续由 5.4、8.5 跟踪。

## 跨库回写确认与冲突

2026-12-02。SQLite 3.51.2 SQL 043 → PostgreSQL 16.15 SQL 033，经 TLS `verify-full`。Hub 构建 SHA-256 为 `9e0093d06bbf4a853ae3136f7e1b86086008c87d74e6599fb4ddd0f052f29bf8`。上一版在回写回执计数断言处显示 `undefined !== 2`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存及补录 | 两条路径均导入 1 条成功和 1 条冲突回执。同一项目内的两个变更可以使用相同确认 ID。并发重复暂存返回同一报告。 |
| 原报告与授权 | 原文件摘要、仓库来源、原审批版本、冲突行号和时间均与 SQLite 一致。Owner 查询及重试成功，审核员查询及提交返回 403。 |
| 幂等与待回写 | 两条原请求均返回原响应。改动文件摘要返回 409，项目快照和事件游标保持一致。原成功项从待回写队列退出，原冲突项仍待处理。 |
| 继续回写 | 在独立可写副本连接临时 Git 工作区，用真实 Hub CLI 同步。返回写入 1 项、确认 1 项。保留 CRLF 和未获批复选框，待回写队列清空，原冲突仍可查询。 |
| 写入失败 | 注入第二条回执写入失败，两条回执和本轮暂存进度均回滚。实际目标库保持 staged。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为记忆回执迁移阶段的 SQL 033 构建可复验补录。首次回归出现磁盘空间不足和 Runner 超时。终版串行复跑中，两库各通过 5 组存储合同和 6 项实际 Runner 用例，PostgreSQL CodeGraph 集成和 SQLite 冻结恢复通过。Go 全量集成竞态测试、构建、vet、lint、格式及 OpenSpec 严格校验通过。规则、正式接写及反向恢复继续由 5.4、8.5 跟踪。

## 跨库规则集发布与工作区同步

2026-12-02。源为 SQLite 3.51.2 SQL 043，目标为 PostgreSQL 16.15 SQL 033，经 TLS `verify-full` 连接。Hub 构建 SHA-256 为 `d8dabb65c04b6825e1974a2506818e13751a7f160044a3bb950019e516d38d93`。旧构建在规则集数量断言显示 `undefined !== 1`。

| 验收项 | 实测结果 |
| --- | --- |
| 首次暂存与补录 | 同一冻结快照导入 1 套规则、4 条文件版本、2 个发布及 4 条发布文件引用。保留两条固定绑定、一条仓库覆盖、一条委托及工作区同步状态。 |
| 渲染与权限 | 项目固定版本 1，仓库固定版本 2。模板变量、任务标签、仓库覆盖和 Cursor 路径投放均与源一致。REST 与 MCP 核对正文、摘要和文件。审核员读取生效规则，读草稿返回 403。 |
| 原回执与续写 | 独立可写副本重放原发布及工作区同步回执。改参返回 409，违规调用返回 403，重试期间项目快照及游标保持一致。原 Agent 用原 REST 委托续写草稿版本 3。 |
| 回滚 | 注入规则委托写入失败，规则、文件、发布及暂存报告整体回滚。实际目标保持 staged。 |
| 旧式规则边界 | 夹具验证两个旧式规则版本在源端分别按固定版本和追踪最新版生效。暂存报告仍列出两条规则版本和两条绑定，等待后续映射。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为回写回执迁移阶段的 SQL 033 构建可复验补录。两库各通过 5 组存储合同和 6 项实际 Runner 用例。PostgreSQL CodeGraph、SQLite 冻结恢复、Go 全量集成竞态、构建、vet、lint、格式及 OpenSpec 严格校验通过。旧式平面规则、正式接写和反向恢复继续由 5.4、8.5 跟踪。

## PostgreSQL SQL 034 跨库旧式规则

2026-12-02。源为 SQLite 3.51.2 SQL 043，目标为 PostgreSQL 16.15 SQL 034，经 TLS `verify-full`。Hub SHA-256 为 `c512c48ac2783e84890048eabfaaf198d009163f4f4078be8946a4ed8daf6383`。SQL 034 SHA-256 为 `60bd8183c6edaafbdce72ccb61aec640e76e21a9d785ba95884c0f3ffe0b581f`。SQL 033 构建在迁移计数断言显示 `undefined !== 3`，初版文本映射遇源端嵌入零字节正文返回 `22021`。

| 验收项 | 实测结果 |
| --- | --- |
| 新库与已暂存库补录 | 暂存 3 条历史版本和 4 条绑定。保留零字节正文及大于 32 位的优先级，原记录和时间可回读。 |
| 规则渲染和会话提示 | 混合旧式规则与同名新版规则集，REST 和 MCP 保持原顺序、正文、摘要及客户端文件。原 Agent 的 `whoami` 和 `hub-start` 返回原规则版本。 |
| 发布与绑定 | 独立可写副本并发发布同一规则，分别得到版本 3 与 4。固定项目仍使用版本 1，追踪项目读取版本 4。按旧接口重新固定到版本 2 成功。非 Owner 的写入返回 403。 |
| 租户隔离 | 同库第二租户可使用相同项目及规则名，仍从版本 1 开始。原租户凭证访问第二租户返回 401。 |
| 写入失败与暂存 | 注入绑定写入失败后，规则、绑定和暂存进度一并回滚。SQL 033 已暂存的目标升级后，新表在补录完成后仍拒绝直接写入。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为版本化规则集阶段的 SQL 033 构建可复验补录。SQL 033 至 034 保留原迁移账本，审计拒绝缺失的固定版本外键。两库各通过 5 组存储合同和 6 项真实 Runner 用例，PostgreSQL CodeGraph、SQLite 冻结恢复、Go 全量集成竞态、构建、vet、lint、格式及 OpenSpec 严格校验通过。正式接写、登记数据与反向恢复继续由 5.4、8.5 跟踪。

## 跨库 Agent 登记与租约恢复凭证

2026-12-02。SQLite 3.51.2 SQL 043 → PostgreSQL 16.15 SQL 034，经 TLS `verify-full`。Hub 构建 SHA-256 为 `ecbcb4072066976cfad543ac8c377528e7ae323d9e4d9d6c30591a3cba6e77eb`。旧构建在邀请码数量断言显示 `undefined !== 6`。

| 验收项 | 实测结果 |
| --- | --- |
| 新目标与已有目标补录 | 导入 6 条邀请码、3 条登记和 2 条租约恢复记录。保留审批模式、使用状态、登记状态、到期时间和恢复代次，并记录摘要。 |
| 原登记与凭证 | 可写副本回读待审、驳回和已领证三种原状态。原 Agent 凭证仍通过 `whoami`。原待审登记经 Owner 审批后，并发领证分别返回 200 和 409，签发身份及权限与源申请一致。 |
| 邀请码与权限 | 已使用的直接和审批邀请码拒绝重兑。原未使用的直接和审批邀请码均可兑换一次。驳回或领证过的登记返回 409，错误证明返回 401，审核员审批返回 403。 |
| 租约恢复 | 两条原记录在验收时仍处有效期内。原任务结束时及同一任务重新领取后，旧恢复凭证返回 `LEASE_LOST`。新续接凭证可以恢复新租约并推进代次。 |
| 故障回滚 | 注入恢复记录写入失败，邀请码、登记及恢复记录均回滚，目标暂存状态保持一致。 |

完整 PostgreSQL 验收脚本通过，包含双 Hub、真实 Runner 6 项及 CodeGraph 1.5.0。SQLite 真实 Runner 6 项、源端冻结、入口策略及独立凭证回归通过。两库使用同一构建，各通过 5 组双进程存储合同，0 失败、0 跳过。全量 Go 竞态测试两次遇到磁盘空间不足，空间恢复后完整通过。构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为旧式规则迁移阶段的 SQL 034 构建可复验补录。密钥账本结算、正式接写及反向恢复继续由 5.4、8.5 跟踪。

## 跨库内容密钥账本核验

2026-12-02。SQLite 3.51.2 SQL 043 → PostgreSQL 16.15 SQL 034，经 TLS `verify-full`。Hub 构建 SHA-256 为 `01f4ce3ca18c6eb43e43103393710ed0ab17cc41045e81e297944883441bfd56`。

| 验收项 | 实测结果 |
| --- | --- |
| 源密钥与同源重试 | 旧构建已完整暂存后可用错误的源密钥重放。新构建每次核对 SQLite 历史密钥标签，以及正文和外部图谱文件使用的密钥 ID。错误源密钥被拒，暂存报告不变。 |
| SQLite 内容维护状态 | 文档或记忆仍有清理标记时，源端审计拒绝投影。无受保护数据且无账本记录的干净源库可通过审计，无需创建密钥文件。 |
| 目标项目覆盖 | 保留正确的历史密钥标签并移除正文使用的密钥标签。旧构建通过，新构建拒绝。PostgreSQL 核对计划、文档、记忆和图谱文件的信封头，以及对应项目中的密钥条目。 |
| 记忆搜索键与轮换 | 旧构建接受搜索投影的全零密钥标签。新构建使用索引里记录的密钥 ID 按项目验证标签并拒绝损坏值。把另一把已存在的密钥设为活动密钥后，原正文、原索引与同源重试均可保留。 |
| 旧暂存库补录 | 前一版已暂存全部业务数据。新构建核验后清掉源端密钥元数据的待迁移统计，原批次数量、原回执及源镜像摘要保持一致。当前夹具的待迁移项清零，目标仍处于暂存。 |
| 业务与故障回归 | 新目标和前一版暂存目标均通过真实 CLI 回写及原审核、记忆、规则、邀请码、租约命令回放。多步骤失败与旧图谱对象损坏仍被识别。 |

PostgreSQL 完整验收脚本通过，包含 5 组双 Hub 存储合同、6 项真实 Runner、CodeGraph 1.5.0 和原生备份恢复。首次运行中 Runner 遇到磁盘写入失败，空间恢复后整套脚本复跑通过。SQLite 的双 Hub 存储合同 5 组、源端冻结、入口策略及独立凭证回归通过。Go 全量竞态与集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。设置 `MANTIS_CUTOVER_PREVIOUS_BINARY` 为 Agent 登记迁移阶段的 SQL 034 构建可复验旧暂存库补录。源存量对象、生产切换与反向恢复仍按 5.4、8.5 逐项核对。

## SQLite SQL 044 与 PostgreSQL SQL 035 源库封存

2026-12-02。SQLite 3.51.2 SQL 044 → PostgreSQL 16.15 SQL 035，数据库连接使用 TLS `verify-full`。Hub 构建 SHA-256 为 `aa337a30eb0a8cae5516299e13d6f94060b770ef2733353e7e170a6a0c5aa44a`。旧构建缺少 `seal` 入口，另一次回归复现恢复副本可取消冻结。

| 验收项 | 实测结果 |
| --- | --- |
| 唯一目标 | 同一冻结快照分别暂存到两个独立 PostgreSQL 数据库。两份回执的源摘要一致，目标 ID 不同。错配连接与显式目标 ID 时拒绝封存。 |
| 待转换数据与源完整性 | 有待转换统计、源摘要不一致时拒绝封存。失败后原库保持冻结，可以修复目标并重试。 |
| 同一目标重试 | 并发封存调用返回同一条持久回执，绑定源切换 ID、冻结代次、租户、摘要、目标 ID 和封存时间。另一个目标无法接替该绑定。 |
| 备份与旧进程 | 冻结备份恢复后可以读取，缺少原路径的来源凭据时不能取消冻结或封存。封存备份恢复后保留封存状态。旧事务删除一条业务栅栏后尝试恢复写入，SQL 触发器拒绝，回滚后栅栏仍在。 |
| PostgreSQL 暂存备份恢复 | 原生备份恢复到隔离库时更新目标 ID，保留原暂存批次及写栅栏。恢复副本无法继承原源库的绑定。 |
| 业务可见性 | 原 SQLite Hub 继续读取同一待审任务，新建任务返回 409 `STORAGE_FROZEN`。目标继续提供暂存报告，普通 `serve` 拒绝启动。 |
| 已有暂存库升级 | SQL 034 暂存库升级到 035 后保留业务批次并得到目标 ID。原 SQL 043 冻结库继续保持冻结。当前 CLI 可在原库取消旧冻结并升级至 SQL 044。 |

本次构建在两库各通过 5 组双 Hub 存储合同和 6 项真实 Runner 用例，PostgreSQL 完整脚本、原生命令与 CodeGraph 1.5.0 通过。全量 Go 竞态与集成测试在接入源封存后通过。暂存备份恢复时更新目标 ID 的后续改动另经完整 PostgreSQL 脚本复验。构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。已有暂存目标可用 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向 SQLite SQL 043 / PostgreSQL SQL 034 构建复验。目标正式接写与反向恢复仍由 5.4、8.5 跟踪。

## PostgreSQL SQL 036 目标接写

2026-12-02。SQLite 3.51.2 SQL 044 → PostgreSQL 16.15 SQL 036，数据库 TLS `verify-full`。Hub 构建 SHA-256 为 `5c38910cc2242c9f12e179677115884d150966fece8211cc43ae41e483c16873`。旧构建接到 `activate` 时返回命令不存在。

| 验收项 | 实测结果 |
| --- | --- |
| 单一目标 | 原 SQLite 仅接受已封存的冻结代次。尚未封存的原库、恢复出的 SQLite 副本、独立暂存或原生恢复出的 PostgreSQL 目标均被拒绝。直接从 PostgreSQL 模板复制的目标保留原目标 ID，但因数据库 OID 不匹配被拒。 |
| 故障原子性 | 在接写回执更新处注入 SQLSTATE `23514`。原业务栅栏数量保持一致，`runtime_owners` 保持 0 行，普通目标 `serve` 仍拒绝启动，暂存回执不变。 |
| 接写与重试 | 并发接写返回同一回执，保留源封存时间、目标 ID、接写时间和数据库连接角色。目标 Owner 识别为原 `owner`，原 Agent 凭证验证通过。换错 Owner 的重试及迟到暂存请求被拒。 |
| 原库持续封存 | 目标启动后，原 SQLite 写入仍返回 409 `STORAGE_FROZEN`。目标通过正常 `serve` 入口启动并回读原 Owner 与 Agent 身份。 |
| 原业务继续执行 | 原审核、任务、Runner 终态、计划、规则和记忆回执在实际接写库重放。原待回写项经 CLI 修改 `tasks.md` 并回传确认。已迁移登记可继续领取凭证，原任务可重新领单并按新代次恢复。 |
| 旧封存延续 | 以 SQL 035 完成暂存和源封存。目标升级至 SQL 036 后保留原目标 ID，原冻结代次、签发时间和绑定均得到接写回执。 |

本构建在两库各通过 5 组双进程存储合同和 6 项真实 Runner 用例。PostgreSQL 完整脚本、原生恢复及 CodeGraph 1.5.0 通过。接写实现通过全量 Go 竞态和集成测试，随后精简 Owner 摘要查询的未用返回值，并复跑完整 PostgreSQL 脚本。构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。从 SQL 035 已暂存库复验时，将 `MANTIS_CUTOVER_PREVIOUS_BINARY` 指向 SQLite SQL 044 / PostgreSQL SQL 035 构建。验证已封存的旧库时，用旧构建执行 `stage` 和 `seal`，然后用新构建执行目标 `init` 和同一绑定的 `activate`。接写后冻结、反向迁移及恢复仍由 5.4、8.5 跟踪。

## PostgreSQL SQL 037 返回冻结与一致快照

2026-12-02。PostgreSQL 16.15 从 SQL 036 升级到 SQL 037，经 TLS `verify-full`。SQLite 原库使用 SQL 044，保持封存。Hub 构建 SHA-256 为 `29a520ee083de1ebbebcbfb0431a9240122c9c519f28082854930d9bf59dba60`。旧构建接到 `freeze-return` 时返回命令不存在。

| 验收项 | 实测结果 |
| --- | --- |
| 静默冻结 | 活跃任务租约、未释放的 Runner 占用及额外租户分别阻止冻结。已开始的任务审核可继续提交；完成和清理后才允许冻结。 |
| 事务和重试 | 注入冻结回执写入失败，业务栅栏保持 0 个，状态仍是 `active`。两次并发冻结返回同一份代次 3 回执，原接写重放也保持冻结。 |
| 原与旧进程 | SQL 037 现有进程拒绝新建任务并返回 409 `STORAGE_FROZEN`。实际 SQL 036 进程跨迁移持续运行，写入被数据库拒绝，已存在的数据仍可访问。 |
| 一致备份与回滚 | 备份清单的 `postgres_return` 与原数据库冻结回执一致。修改代次后恢复失败，目标仍无 `mantis` schema。正常恢复保留冻结回执并使用独立目标 ID。 |
| 冻结恢复业务读回 | 原 Agent 与接写后新增 Agent 通过 REST 身份查询。新增 Agent 另以 MCP `whoami` 验证。接写后批准的任务、审核笔记、精确待回写记录及原默认分支图谱回读一致。普通写入、带状态的身份上报和执行图谱清理被拒。知识清理预览可以读取。 |
| 取消返回冻结 | 恢复出的副本拒绝取消。原库以代次 3 取消后进入代次 4，旧冻结请求被拒，旧运行中的 PostgreSQL Hub 恢复写入。原 SQLite 继续封存。 |

同一构建在 SQLite 和 PostgreSQL 各通过 5 组双进程合同、6 项真实 Runner 用例。完整 PostgreSQL 脚本、CodeGraph、原生备份恢复、Go 全量竞态与集成测试、构建、vet、golangci-lint、格式及 OpenSpec 严格校验通过。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。旧进程验证在 SQL 036 已接写库保留原服务，再用新构建执行 `init`、`freeze-return` 和 `abort-return`。反向 SQLite 数据映射、返回源封存与接写继续由 5.4、8.5 跟踪。

## SQLite SQL 045 PostgreSQL 反向暂存

2026-12-02。PostgreSQL 16.15 使用 TLS `verify-full`。从 SQL 037 冻结备份恢复到独立 PostgreSQL 库，再以 `stage-return` 导入 SQLite SQL 045。构建 SHA-256 为 `3dcb60ab505a40239dec7a3dd55e42b2883a916306949ed1c8ffd3ec0e87a188`。

| 验收项 | 结果 |
| --- | --- |
| 业务数据 | 8 项任务、3 条回写回执、75 条任务事件。SQLite Hub 回读 PostgreSQL 接写后通过审核的任务、原提交修订、审核笔记和待回写清单。两条既有回执及一条 PostgreSQL 新回执对账通过，时间使用 SQLite 毫秒精度。 |
| 权限 | 两代 Agent 与原 Reviewer 凭证可查询。原项目 Agent 无权读取新增项目的任务。只读身份查询可用，携带机器信息的状态上报返回 `STORAGE_FROZEN`。 |
| 事务与重试 | 只读恢复库和原冻结库生成同一投影摘要；重试沿用 SQLite 目标 ID。错误冻结代次被拒，已有文件内容保持原样。SQLite SQL 044 的正式封存与 PostgreSQL 接写路径亦复验。 |
| 写入栅栏 | SQLite Hub 建单返回 409，直接修改任务或将状态改为可写被数据库拒绝。`abort` 无法解除返回暂存库的栅栏。原 PostgreSQL 可按下一代次继续接写。 |
| 事件与缺口 | 两个项目相同的 PostgreSQL 游标保留原项目坐标，并映射到不同 SQLite 游标。加密知识、Runner 和剩余命令回执计入待转换数据。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`，并另跑 SQLite 冻结夹具和存储合同。两种引擎各通过 5 组存储合同，PostgreSQL 通过 6 项真实 Runner 回归及实际 CodeGraph CLI 发布回归。Go 全量集成竞态测试、构建、vet、lint 和 OpenSpec 严格校验通过。OpenSpec 5.4、8.5 继续跟踪剩余业务映射、全量对账、返回源封存和 SQLite 正式接写。MongoDB 与 ScyllaDB 的真库验收和发布排在最后一批。

## 文档与计划反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 经 TLS `verify-full` 冻结后，原生恢复到独立 PostgreSQL 库。使用一份独立 SQLite 密钥暂存到 SQL 045。构建 SHA-256 为 `95353485157feba6574aa1e47ab1863cdbbced1565c82df00ce5e50551afedb5`。只读目标共导入 9 项任务、12 个文档修订、4 个计划候选、3 个暂存会话和 2 份已上传文件。另保留 3 条回写回执和 79 条任务事件。

| 验收项 | 实测结果 |
| --- | --- |
| 文档历史与授权 | 按原坐标回读项目、计划、任务的旧版本。接写后新增的两版项目文档和任务二进制文档也通过 REST 核对。MCP `get_document` 返回相同二进制正文。跨项目读取和非 Owner 查询导入历史被拒。 |
| 计划历史与重放 | 回读已有发布历史和未处理冲突。SQLite 逐项核对继承的原发布回执及 PostgreSQL 新发布的回执。还可按原暂存 ID 读取已完成的预览。 |
| 未完成上传 | 隔离 SQLite 测试副本补传缺失文件，用原暂存 ID 继续到预览与发布。新 `proposal.md` 进入计划第 2 版。原暂存库的数据库和写入栅栏保持原状。 |
| 密钥与失败回滚 | 核验目标密钥账本及文档、候选原文、分段文件的密钥 ID。缺少目标密钥和源密钥错误时均无输出目录。另注入 9 项密文和元数据故障，覆盖文档长度、候选摘要、预览、发布回执、暂存代次和文件证明，均未产生输出。使用同一 ID 的错误目标密钥重试被拒，已发布暂存文件字节不变。 |
| 跨库回归 | 原冻结 PostgreSQL 和只读恢复库产生相同投影摘要并复用 SQLite 目标 ID。两种引擎各通过 5 组存储合同，另通过 PostgreSQL 6 项真实 Runner 和实际 CodeGraph 发布回归。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。Go 全量集成竞态测试、构建、vet、lint、格式检查和 OpenSpec 严格校验通过。CLI 与定向测试合计覆盖两个新增存储适配文件的 133/145 条语句（91.7%）。隔离副本的可写演练用于验证候选继续发布。分支图谱、记忆、Runner 历史、其他回执以及正式封存与接写继续由 5.4、8.5 跟踪。

## 分支图谱反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 经 TLS `verify-full` 冻结，从原数据和独立原生恢复库生成 SQLite SQL 045 暂存库。构建 SHA-256 为 `f8a9cbf05fc9ca2a9bee420538eb9522b8c893ca01c6a9b2fd90948d9b1656b6`。全量夹具返回 7 个图谱快照、7 个加密对象、9 条构建和 7 个分支指针。

| 验收项 | 实测结果 |
| --- | --- |
| 真实 CodeGraph | PostgreSQL 接写后使用 CodeGraph 1.5.0 给 Git 夹具建索引。切换默认分支提交后，SQLite MCP 仍按原提交找到 `Refund` 在默认分支、开发分支和历史提交上的三个不同调用目标。 |
| 原数据与权限 | 继承的默认分支、开发分支、历史提交、复用指针和在建状态均按原结果回读。REST 和 MCP 均能读取 PostgreSQL 接写后新建的图谱。默认分支及跨项目访问按原授权拒绝。 |
| 加密与故障 | SQLite 使用独立密钥重封对象。核对内容地址和加密头。源对象受损、源目录未配置或项目缺少图谱密钥登记时，均无输出目录。目标对象受损时重试失败并保留已有字节。 |
| 目录发布与重试 | 原冻结库和恢复库并发暂存到同一路径，共用一个目标 ID 及摘要。数据库与对象目录同批出现。预置空目录和已有文件均保留。 |
| 回归 | SQLite 与 PostgreSQL 各通过 5 组存储合同。PostgreSQL 通过 6 项真实 Runner 用例。macOS 实际执行发布，Linux 和 Windows amd64 完成交叉构建。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。Go 全量集成竞态、构建、vet、lint、格式与 OpenSpec 严格校验通过。定向测试与 CLI 合计覆盖两份图谱转换文件的 63/69 条语句（91.3%）。记忆、Runner 历史、剩余回执、返回源封存与 SQLite 接写继续由 5.4、8.5 跟踪。

## 记忆与检索反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 经 TLS `verify-full` 冻结，从独立原生恢复库生成 SQLite SQL 045 暂存库。构建 SHA-256 为 `aa4697a1ea4d77681462b1093e3f4494995dc2ff0a087a1b69a8714fb494c97f`。本批实测 19 个记忆修订、3 条软删除记录、3 个文件冲突、2 个固定版本和 7 条命令回执。

| 验收项 | 实测结果 |
| --- | --- |
| 历史和权限 | 原项目、任务、Agent 私有记忆和工作区备份按原版本回读。软删除的旧修订返回 404，跨项目和同项目其他 Agent 查询私有记忆被拒。限定版本的凭证可通过 REST 与 MCP 读取第 2 版，读取第 1 版及搜索被拒。普通成员无法读取文件冲突，导出仅含有权读取的项目和任务记忆。空文件可回读。 |
| 搜索与分页 | SQLite 以目标版本数据重建连接内索引，REST 和 MCP 返回同一条最新可见记忆。重建统计核对三条可见的项目及任务修订。目录分页返回 SQLite 游标，旧 PostgreSQL 游标被拒。 |
| 文件与回执 | 原待审与已决冲突、文件固定版本保留。原有删除、文件同步和审批回执与 PostgreSQL 新增的删除及同步回执按原内容重放，变更同一请求的参数时拒绝。隔离 SQLite 副本解决 PostgreSQL 留下的待审冲突，生成文件第 3 版。 |
| 加密与故障 | 核对目标独立密钥及密文。损坏源正文、正文大小或候选密文时不生成目标。损坏 SQLite 副本的正文时拒绝复用且保留文件内容。原暂存库受写入栅栏约束。 |

复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`，另执行旧构建兼容夹具和 SQLite 冻结及存储合同。各引擎通过 5 组存储合同，真实 Runner 与 CodeGraph 回归通过。Go 全量集成竞态、构建、vet、lint、格式与 OpenSpec 严格校验通过。CLI 与定向测试覆盖新增 PostgreSQL 记忆转换文件的 40/42 条语句（95.2%）。规则、Runner 历史、剩余回执、源库封存与 SQLite 正式接写继续由 5.4、8.5 跟踪。

## 规则与 Runner 历史反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 使用 TLS `verify-full`，经过原生只读恢复库导入 SQLite SQL 047。构建 SHA-256 为 `488f3074850ec4565c06f35b35d58523c774a9b1c439ecad1c0c226f64e6fef8`。验收库中有 2 个规则集、3 个规则发布版本、4 条已结算的 Runner 运行。核心数据对账为 10 项任务、3 条回写回执、102 条任务事件。

| 验收项 | 实测结果 |
| --- | --- |
| 历史规则与授权 | 原规则集解析、按版本固定、项目覆盖、旧式规则正文、委托授权和工作区同步状态均可回读。同一请求重放原同步回执，变参返回 409。 |
| 草稿继续发布 | 隔离 SQLite 副本用 PostgreSQL 返回的原草稿摘要发布规则集第 2 版。空备注可以再次转入 PostgreSQL。原生草稿重新转出后仍保留原微秒时间。 |
| 已结算 Runner 记录 | 按原任务返回运行 ID、状态、结果证据、绑定和策略版本。原凭证重放保留同一运行。换用同一 Agent 的另一凭证时，派发和续跑均被拒绝。回读及重放期间 Runner 请求数不增加。 |
| 第二次 PostgreSQL 暂存 | 先冻结隔离 SQLite 副本，再备份并导入另一空 PostgreSQL 库。原生派发键、运行 ID、状态、请求指纹、租约代次和自动派发策略版本对账一致。返回暂存库依然只读。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。六项真实 Runner 回归、真实 CodeGraph、双向暂存及原回执重放通过。另外通过 SQLite 旧版冻结快照升级和 5 组存储合同。后续继续核对剩余命令回执、返回源唯一绑定和 SQLite 正式接写。MongoDB 与 ScyllaDB 的真库验收按第 6、7、8.6 节安排在最后一批。

## 任务命令回执反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 通过 TLS `verify-full` 冻结，从独立原生恢复库生成 SQLite SQL 047 返回暂存库。构建 SHA-256 为 `65035a640f0dad409b599e236a4e4df826817492c5947c0ee4be2bfa1a721e3c`。本批核对 8 条任务编辑类回执、2 条历史审批回执、10 项任务、106 条事件和 3 条回写回执。

| 验收项 | 实测结果 |
| --- | --- |
| 任务编辑与释放 | 原编辑、排序、依赖增删和释放可按请求 ID 重放。PostgreSQL 接写后新增的 Agent 编辑、Owner 编辑和释放响应保留，原释放笔记可回读。改参返回 409，只读凭证请求返回 403。 |
| 历史审批 | 两条原 SQLite 审批进入当前回执表。已回写和待回写的任务均返回原审批响应。改参返回 409，普通 Agent 无权重放。 |
| 状态与再次转出 | 原暂存库保持只读。隔离副本重放前后的任务快照、事件游标和待回写清单一致。再次导入 PostgreSQL，历史编辑标题、释放笔记和审批任务 ID 对账一致。 |
| 异常源数据 | 在独立恢复库修改响应的项目坐标，暂存被拒，目标目录保持不存在。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。真库跨库流程、原请求 Go 竞态夹具、六项真实 Runner 回归和真实 CodeGraph 均通过。SQLite 另通过旧版冻结快照复验和 5 组存储合同。

本批独立核对的最小夹具仍列出 5 条 PostgreSQL 原生命令回执、4 条历史建单回执、7 条历史领单回执及 5 条历史交接回执。另有源库密钥校验记录、Owner 和 1 条 SQLite 提交代次写入待对账。完整转换与正式接写继续由 5.4、8.5 跟踪。

## PostgreSQL 原生审批反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 通过 TLS `verify-full` 冻结，经独立恢复库生成 SQLite SQL 048 返回暂存库。构建 SHA-256 为 `a64eeba69898f72bf6131e5e4ff96dab9b5a686eea2b440e5aa0c83830813788`。旧构建对这条原生审批的重试返回 409。

| 验收项 | 实测结果 |
| --- | --- |
| 原请求重放 | PostgreSQL 接写后新增的 Owner 审批在隔离 SQLite 副本返回完整原响应。原返回暂存库可通过 REST 批量接口和 MCP `review_task` 重放该审批，依然保持只读。 |
| 权限和状态 | 改审批备注或提交代次返回 409，执行 Agent 返回 403。任务快照、事件游标和待回写清单保持一致。 |
| 旧回执和故障 | 旧式回执仅存审批决定时可回读原任务、状态、版本和提交代次。恢复库中的回执版本损坏时拒绝发布目标。 |
| 再次转出 | 在隔离副本重新冻结并转出后，新 PostgreSQL 暂存库的原生审批指纹和响应字节与源记录一致。 |

复验使用 PostgreSQL TLS 真库跨库夹具，并用上一版 SQLite SQL 047 构建补验。仍待转换原生建单、领单与交接回执，源库封存和 SQLite 正式接写继续由 5.4、8.5 跟踪。

## 历史建单回执反向迁移

2026-12-02。构建 SHA-256 为 `0d5bc6367fc3f8eabe59b328751798024e17f46732b593e24edb612524556a17`。从 PostgreSQL 原生恢复库返回 SQLite SQL 048，核对 4 条原 SQLite 建单回执。覆盖 Owner、Agent、单项、批量和 SQL 021 以前的原表回执。

旧构建重试建单时返回了不同的任务结果，依赖显示当前的审核状态。新构建按原响应返回任务 ID、当时的依赖状态和原批次顺序。改参返回 409，任务快照和事件游标保持一致。再次转出核对了原建单任务 ID，历史回执关系从待转换清单移除。

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`，真库跨库流程、真实 Runner、真实 CodeGraph 和原请求 Go 竞态夹具通过。构建、vet、lint 和存储适配定向 Go 竞态测试通过。

## PostgreSQL 原生建单反向迁移

2026-12-02。PostgreSQL 16.15 TLS `verify-full` 冻结后，经独立恢复库暂存到 SQLite SQL 049。构建 SHA-256 为 `175b224b8703c51c0a2c8f75108fb7e14ed72325ae50b17a6e911effaa85499c`。

| 验收项 | 实测结果 |
| --- | --- |
| 单项 | 接写后生成的 Owner 原生建单回执返回原任务 ID。经单项和批量接口重放均保持原结果，重排标签仍匹配原指纹。 |
| 批量 | 接写后生成的 Agent 原生批量建单含批内前向依赖，重放保留两项顺序、任务 ID 和依赖状态。改参返回 409，只读凭证返回 403。 |
| 再次转出 | 原暂存库保持只读。隔离副本重试前后的任务快照、事件游标及待回写项一致。再次转入 PostgreSQL 对账两条原生建单回执的原指纹和响应字节。 |
| 旧版升级 | 启动时核对 SQL 048 的历史账本，SQL 049 将已有的审批归档迁入新表。原租户、指纹和响应字节逐项一致，升级后重放审批保持当前任务状态。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh` 通过真实 Runner、真实 CodeGraph、跨库往返和原请求 Go 竞态夹具。领单、交接回执及正式接写继续由 5.4、8.5 跟踪。

## 提交代次与回写反向迁移

2026-12-02。构建 SHA-256 为 `8dc4ab644a1cead34491c21475542af4e91ad4068d40653b7cb3385b2a8890f4`。真实 PostgreSQL 任务先领取并释放，再领取并提交，形成领取次数 2、提交代次 1。旧构建返回 SQLite 后，待回写清单缺少该条目。

| 验收项 | 实测结果 |
| --- | --- |
| 待回写 | 新建的只读返回暂存库保留代次 1 的待回写条目。用领取次数 2 提交确认返回 409。 |
| 工作区文件 | 隔离 SQLite 副本调用真实 `mantis-hub sync`，绑定的 Git 工作区将一条待回写任务由 `[ ]` 改为 `[x]`。首次写入和确认各 1 条，第二次各 0 条。 |
| 退审与重提 | 迁回的 Runner 任务退审后重新领取和提交，领取次数从 2 增至 3，提交代次从 1 增至 2。 |
| 再次转出 | 新 PostgreSQL 暂存库回读到领取次数 3、提交代次 2，以及已同步的原审批任务。 |

当前构建通过 PostgreSQL 完整真库脚本、SQL 048 源库兼容复验，以及全量构建、vet、lint 和交接、回写、派发的定向 Go 竞态测试。返回源封存和正式接写仍由 5.4、8.5 跟踪。

## 领单与历史交接反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 使用 TLS `verify-full`，由独立恢复库生成 SQLite SQL 050 返回暂存库。构建 SHA-256 为 `f44f7f7bac350a02015c8c70ba9d6a532fcae05744550ef94942b6a219b40236`。核对 7 条历史领单和续领密文、4 条 PostgreSQL 原生领单密文，以及 6 条历史交接。

| 验收项 | 实测结果 |
| --- | --- |
| 旧租约重放 | 旧构建复现返回 `NOT_CLAIMABLE`。新构建对原请求返回 `LEASE_LOST`，改参返回 409。用同一 Agent 的另一凭证，原生领单仍返回 `LEASE_LOST`。 |
| 空队列重放 | 迁回后的队列加入可领取任务，历史与原生空领单重试仍返回空。原生标签排序和去重不改变指纹。任务快照、事件游标与待回写清单保持一致。 |
| 历史交接 | 复验无续领、空续领、密封后失效及旧式失效标记。尚未完成的历史续领并发重试两次，返回同一租约。释放后重试返回 `next_lease_lost`。 |
| 再次转出 | 核对原生领单的请求指纹、凭证摘要和密文字节。旧失效交接保留 `lost`，在 SQLite 完成的续领写回 `sealed`。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`，六项真实 Runner 回归、真实 CodeGraph 与跨库流程通过。SQL 049 源库兼容、SQLite 五组存储合同、定向 Go 竞态测试、构建、vet 和 lint 通过。另用同一夹具复现原生交接重放返回 409。PostgreSQL 原生交接、在 PostgreSQL 已完成的历史续领和正式接写继续由 5.4、8.5 跟踪。

## PostgreSQL 原生交接与续领反向迁移

2026-12-02。PostgreSQL 16.15 SQL 037 使用 TLS `verify-full`，经独立恢复库生成 SQLite SQL 051 返回暂存库。构建 SHA-256 为 `1201b5b0d235ff230920748dc338cce70978c93665675c09ae24d8858509c634`。真库核对 4 条原生交接、3 条原生续领和 7 条历史交接。夹具中的通用命令回执待转换项为零。

| 验收项 | 实测结果 |
| --- | --- |
| 原生交接 | 原任务 ID、状态、版本、提交代次和检查点可重放。更改续领参数返回 409。 |
| 续领结果 | 原生空续领在新增候选后仍为空。已发且已结束的续领返回 `next_lease_lost`。曾在 PostgreSQL 完成续领的历史交接返回原任务决定及续领失效标记。 |
| 中断恢复 | 注入续领回执写入错误，PostgreSQL 已提交交接决定。隔离 SQLite 副本并发重试，返回同一新租约。释放后再次重试返回续领失效。 |
| 再次转出 | 原生交接和续领的指纹、凭证摘要、原响应及密文字节一致。SQLite 完成的续领在 PostgreSQL 暂存为一条密封历史回执。第二套 PostgreSQL 从隔离 SQLite 副本封存后正式激活，重放原生交接、已完成的历史续领及 SQLite 补发续领，任务快照保持一致。 |
| 旧版升级 | 已有 SQL 050 领单归档升级后，原租户、字段和密文字节保持一致。 |

完整 PostgreSQL 真库脚本通过六项真实 Runner 回归和真实 CodeGraph。SQL 050 源库兼容、SQLite 五组存储合同、构建、vet、lint 及定向 Go 竞态测试通过。另使用真库夹具执行第二次转出的 CLI 封存、激活和 HTTP 重放。

独立盘点的返回暂存仍记录 2 条源 PostgreSQL 内容密钥账本和 1 条 Owner。第二次转出的 PostgreSQL 暂存没有待转换项。Owner、密钥账本与原 PostgreSQL 返回源封存，以及 SQLite 正式接写继续由 5.4、8.5 跟踪。

## 返回暂存权限与完整性

2026-12-02。PostgreSQL 16.15 SQL 037 使用 TLS `verify-full`，经隔离恢复生成 SQLite SQL 052 返回暂存库。定向真库构建 SHA-256 为 `7febbc83cc7d90527d3f1725a1546ea0e328a616f90392a5f0b738ca79c88507`。

| 验收项 | 实测结果 |
| --- | --- |
| Owner | 原 Owner 启动只读暂存服务成功，错误凭证拒绝启动。SQLite 数据库内检不到原 Token 及其直接摘要，公开回执隐藏私有证明。 |
| 内容密钥 | 核验源账本后用 SQLite 目标密钥保护已导入数据。夹具 `reconciled` 记录 2 条密钥账本和 1 条 Owner，`deferred` 为空。错误目标密钥及受保护数据损坏均拒绝复用。 |
| 目标完整性 | 同一来源重复暂存返回原回执。改动普通任务行后，即使恢复正确写入触发器，复用输出目录和启动暂存服务仍拒绝继续。缺失 SQLite 或 PostgreSQL 写入栅栏时也拒绝暂存。 |
| 兼容与往返 | 使用 SQL 051 源构建复验升级。新的只读暂存需使用带证明的目录。真实 CodeGraph 查询通过，从隔离 SQLite 副本再次转出的第二个 PostgreSQL 目标通过接写与回执重放。 |

完整 PostgreSQL 夹具通过 5 组存储合同、6 项真实 Runner 回归和实际 CodeGraph 流程。SQLite 冻结夹具及 5 组存储合同通过。Go 存储集成竞态测试、构建、vet 和 lint 通过。原 PostgreSQL 返回源正式封存及 SQLite 独占接写仍由 OpenSpec 5.4、8.5 跟踪。

## PostgreSQL 封存与 SQLite 独占接写

2026-12-02。在 PostgreSQL 16.15、TLS `verify-full`、PostgreSQL SQL 038 与 SQLite SQL 053 的隔离真库上执行。Hub 构建 SHA-256 为 `3b3d9e450a6922b2e6f13962adc1e4f5b6939f21c4dc9d06318d2e2227729ed2`。本轮从已经实际接写的 PostgreSQL 目标切回 SQLite。初次 SQLite 到 PostgreSQL 的封存与接写由同一套跨库脚本回归。

| 验收项 | 实测结果 |
| --- | --- |
| 源投影 | 改动 PostgreSQL 源任务行后，返回暂存摘要核对失败。源库保持冻结，不能提前激活。原 Owner 错误时，封存被拒绝。 |
| 原库封存 | PostgreSQL 封存写入故障回滚后可重试。封存回执绑定唯一目标及对应摘要。封存后原运行进程的写入被拒绝，取消冻结被拒绝，第二暂存目标和复制文件均无法接写。 |
| 目标激活 | 注入最终阶段更新失败，SQLite 保留原暂存、零激活回执和全部栅栏。两次并发激活返回同一回执。SQLite 写入代次推进一代。已激活数据库的复制品因缺少当地凭证无法启动 Hub。 |
| 任务闭环 | 同一测试主机的两个独立 Agent 凭证并发领单，仅一个成功。租期设为 1.6 秒，回收间隔 50 毫秒。租约过期后，另一 Agent 继续原检查点，原持有者收到 `LEASE_LOST`。原审核员批准后，实际 CLI 写入并确认 1 条 `tasks.md`，待回写清单清空。 |
| 备份恢复 | PostgreSQL 原生恢复保留封存回执和冻结状态，独立库不能授权激活。SQLite 停机备份后恢复至原绑定路径，原凭证可重启服务，已完成任务及回写确认状态保留。 |

完整复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。PostgreSQL 通过 5 组存储合同、6 项真实 Runner 回归、真实 CodeGraph、历史业务回执与完整切换脚本。SQLite SQL 052 的兼容夹具验证升级保留迁移账本及旧进程的写入栅栏。此次证据覆盖 OpenSpec 5.4 的专用单租户演练。OpenSpec 8.5 继续跟踪生产部署、权限分层、费用与容量。

## 数据库发布与恢复演练

2026-12-02。当前构建 SHA-256 为 `eaa7cb4f53cbc472af5eae6f50d4bf7e51a62e9a66b149fdf9df50bd586cab2a`。PostgreSQL 16.15 运行于 TLS `verify-full`，目标为 SQL 038。SQLite 目标为 SQL 053。此构建执行完整 `postgres-schema.sh`，开启 Chromium、真实 Runner 和 CodeGraph。

正向冻结、摘要核对、封存、接写和返回 SQLite 均通过。返程 SQLite 激活在注入故障时回滚，同参数并发重试产生一个回执。源 PostgreSQL 保持封存。两个 Agent 在新权威库继续领单、接力、审核和实际 `tasks.md` 回写。备份恢复回原绑定路径后，原身份和已完成状态保留。

构建独立 tar.gz 安装包，开包核对运维手册和 PostgreSQL 角色脚本。使用包内可执行文件初始化 SQLite，状态报告数值为当前版本 53、目标版本 53、账本 53 条。[数据库运维手册](../../../mantis/database-operations.md)

本项覆盖隔离单租户演练、安装、最小权限、备份、升级、费用组成与实测容量。目标环境的跨主机部署和负载复验由 OpenSpec 5.5 记录。

## PostgreSQL 原生备份与隔离恢复

2026-12-02 在 PostgreSQL 16.15、数据库 TLS `verify-full` 和 SQL 015 上验证。源库由两个 Hub 使用，恢复目标为独立空数据库。CLI 使用 URL 连接串备份，并用关键字连接串恢复。

| 场景 | 实测结果 |
| --- | --- |
| 一致性备份 | 用同一可重复读快照生成原生归档和图谱对象清单。SHA-256 记入清单。 |
| 文件和密钥校验 | 修改归档或任一图谱文件后恢复拒绝。提供错误内容密钥时拒绝。目标库版本保持 0。 |
| 恢复事务 | 分别修改清单的 schema 版本、图谱成员和密钥标签集合。事务回滚，目标库版本仍为 0。 |
| 恢复并重启 | Hub 从目标库启动。原 Agent 凭证通过，撤销凭证返回 401。审核原回执、待回写记录、检查点及加密图谱查询结果均与源库一致。 |
| 目标保护 | 第二次恢复到存在 `mantis` schema 的库被拒。 |

复验入口为 `bash e2e/mantis/postgres-schema.sh`。测试使用真实 `pg_dump`、`pg_restore` 与 `psql`。六项真实 Runner、真实 CodeGraph 和 Chromium 接入向导通过。Hub 全量 Go 竞态与集成测试、SQLite 备份恢复回归、构建、vet、lint、格式及 OpenSpec 严格校验通过。生产冻结、跨库往返和接管后回退继续由 5.4、5.5 与 8.5 跟踪。

## PostgreSQL 数据库角色与权限验收

2026-12-02。在 PostgreSQL 16.15、TLS `verify-full` 和同机独立 Hub 进程上验证。Hub 二进制 SHA-256 为 `49e3d386e67f66ed3e5bb5a0f83d0dfffab5ed85c6500b44d155796d72510f0e`，权限脚本为 `30a1f98f7b3942efab48034bf0fe8f5dc1b359f9a7905b2ec1116d7f6e253020`。

| 验收项 | 实测结果 |
| --- | --- |
| 启动及升级 | 从旧构建 SQL 037 启动。运行角色以 `audit` 模式检测到待升级，拒绝监听，迁移账本与启动前一致。非超级用户数据库所有者完成 SQL 038 升级、重新应用权限，多个运行实例继续工作。 |
| 拒绝越权 | 运行角色执行 CREATE SCHEMA、建永久表或临时表、ALTER、TRUNCATE、改账本、改切换回执、删除事件或命令回执及 SET ROLE 时，PostgreSQL 返回 SQLSTATE `42501`。备份角色读取账本，拒绝写入及切换至所有者。 |
| 日常业务 | 在运行角色下通过任务锁与接力、REST/MCP、SSE、审批、OpenSpec 写回、凭证撤销、规则发布、记忆、文件和 CodeGraph 的回归。6 项真实 Runner 测试及 5 组存储合同通过。 |
| 备份恢复 | 只读角色执行真实 `pg_dump`，普通数据库所有者恢复至独立空库并重新应用权限。通过低权限实例回读原审核、待回写项、原 Agent 和加密图谱，并完成文件冲突审批。 |

部署包包含 `deploy/postgres/roles.sql`。生产拓扑、容量及费用边界继续按 5.5、8.4、8.5 跟踪。复验入口为 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。

## 记忆版本、导出与软删除

```sh
(cd mantis && go test -race ./hub -run '^Test(MCPMemory_|MemoryMigration_|MemoryExport_)' -count=1 -v)
```

实际 MCP 会话复验单个版本、私有条目限制、列表短预览、游标身份绑定、JSONL、Markdown 和五类文件备份。REST 导出九条大记录，按 2 MiB 内容上限分成两页。连续页保留完整内容且无重复。

软删除对旧搜索、历史、精确读取、列表和导出都生效。最新作者或 Owner 提交版本及稳定请求 ID 时才可删除。拒写审计事件时整笔回滚。带当前版本可重建，旧删除回放和无版本写入不能影响新内容。SQLite SQL 24 升级 SQL 25 时保留旧正文、版本和审计。 [构建与迁移记录](../../../docs/mantis/verification.md#记忆工具与软删除)

## SQL 31 工作区记忆同步与冲突审批

2026-12-01 使用两台独立的 Apple Silicon Mac。两端的 Hub CLI 二进制 SHA-256 相同，各自在临时目录运行 `memory-sync`，共享授权项目和逻辑机器名。SQLite 为 3.51.2，运行时及目标版本均为 SQL 31。

| 验收 | 实测结果 |
| --- | --- |
| 跨工作区恢复 | `AGENTS.md`、`CLAUDE.md`、`CLAUDE.local.md`、`memory/preferences.md` 和 `.cursor/rules/local.mdc` 均从 A 同步到 B，五个 SHA-256 一致。隔离工作区复验托管文件过滤和托管块保留。 |
| 后台重试 | 两端按 500 毫秒轮询。停止 Hub 后在 B 写入文件，B 记录重试。Hub 重启后约 1.042 秒 A 收到同一内容。Hub 只发布一个新版本，远端版本为 2。 |
| 三方审核 | 两端修改同一第 2 版，先发布的一方取得第 3 版，另一方保留本地原件并入待审。Owner 查看基础、当前、候选三份文本。旧版本审批返回 `409 CONFLICT`，合并批准发布第 4 版。 |
| 重放、权限和软删除 | 重启 Hub 后同一审批请求返回原回执。两机文件均收敛至第 4 版。真实 MCP Worker 不能读取冲突清单，Owner 可审批，REST 可重放同一次审批。软删除发生在审核与决策之间时拒绝旧决策，已删除版本不可见。 |
| 升级与文档版本 | SQLite 从 SQL 30 升级保留原迁移账本和既有备份。MCP 文档写入、按版本读回和旧租约被拒通过回归。SQL 31 双 Hub 进程存储合同通过 5 项。 |

```sh
(cd mantis && go test -race ./hub -run '^Test(MemoryFileSync_|MemoryMigration_|MCPSession_)' -count=1 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestMemorySync_' -count=1 -v)
(cd mantis && go test -race -tags=integration ./... -count=1)
node e2e/mantis/storage-contract.mjs <hub-binary>
```

[构建摘要和实测证据](../../../docs/mantis/verification.md#sql-31-双机记忆同步)

## SQL 32 文档和 OpenSpec 原文保护

2026-12-01 使用 SQLite 3.51.2，数据库模式和目标均为 SQL 32。SQL 31 夹具保存原始文档、未发布预览和暂存文件。迁移后直接扫描数据库和 WAL，确认夹具明文已消失。既有导入历史仍返回仓库和源提交。真实 OpenSpec 暂存、预览、发布回归通过，内容与源文件一致。

独立 Hub 进程用 REST 写入和读回文档。读取 SQLite 行确认密文封装及原始字节数。提交带可识别凭证的文本返回 `VALIDATION`。使用同一密钥 ID 和错误密钥内容启动时，Hub 在监听前退出。备份恢复测试切换活动密钥后验证旧版本和新版本均可读，缺少旧恢复密钥时拒绝就绪，跨版本替换密文时拒绝解密。

```sh
(cd mantis && go test -race ./hub -run '^(TestProtectedDocuments_|TestPlanBundle_|TestPlanStage_)' -count=1 -v)
node e2e/mantis/storage-contract.mjs <hub-binary>
```

双 Hub 进程存储合同为 5 通过、0 失败、0 跳过。 [构建及迁移摘要](../../../docs/mantis/verification.md#sql-32-文档和导入原文加密)

## SQL 33 记忆正文与冲突候选保护

2026-12-01 使用 SQL 32 旧 Hub 进程写入项目记忆、文件版本和未审批候选。新 Hub 启动时在同一 SQLite 3.51.2 数据库自动迁移至 SQL 33。随后用授权只读 Agent 搜索旧记忆，Owner 导出原内容并查看三方冲突。文件候选获批后生成第 3 版。只读 Agent 读冲突返回 403，撤销凭证后搜索返回 401。

直接读取五条记录，均具有认证密文封装。在受测数据库和 WAL 中扫描旧正文、文件版本和候选夹具，未发现明文。Go 回归另验证缓存的 Actor 在撤权后搜索失败、内容写入脱敏、旧版本、导出分页和五类文件读取。

```sh
(cd mantis && go test -race ./hub -run '^Test(ProtectedMemory_|MemoryMigration_|MCPMemory_|MemoryExport_|MemoryFileSync_)' -count=1 -v)
(cd mantis && go test -race -tags=integration ./... -count=1)
node e2e/mantis/storage-contract.mjs <hub-binary>
```

SQL 33 双 Hub 进程存储合同全部五项通过。 [构建与迁移摘要](../../../docs/mantis/verification.md#sql-33-记忆正文与冲突候选加密)

## SQL 34 图谱 Blob 加密与备份恢复

2026-12-01 使用真实 SQL 33 Hub 发布主分支和开发分支快照。SQL 34 启动升级后，两条分支在 REST 中继续返回原提交、快照和内容摘要。物理存储的两个对象通过密文大小与摘要检查，已验证替代的原明文路径消失。SQL 33 旧备份和 SQL 34 密文备份分别恢复，两个恢复环境均读回相同分支内容。

Go 回归注入旧对象移除后的中断，Hub 在待完成时不就绪，重试验证密文后完成。缺失对象无法查询，相同内容重发可修复并复用原快照 ID。损坏的密文备份拒绝恢复。目录及对象访问限制通过路径与符号链接测试。真实 CodeGraph 1.5.0 的双分支构建、默认分支自动升级、只读 MCP 与历史提交查询通过。

```sh
(cd mantis && go test -race -tags=integration ./hub ./cmd/mantis-hub -run '^(TestProtectedGraphBlob_|TestRepositoryGraph_|TestSQLiteBackupCLI_|TestIndexGraph_)' -count=1 -v)
(cd mantis && go test -race ./hub/storage/graphblob -count=1 -v)
node e2e/mantis/storage-contract.mjs <hub-binary>
```

SQLite 3.51.2 双 Hub 存储合同 5 通过、0 失败、0 跳过。 [构建与迁移摘要](../../../docs/mantis/verification.md#sql-34-代码图谱-blob-加密)

## SQL 35–36 检索重建与保留清理

2026-12-01 使用 SQL 34 实际进程写入共享记忆与三个文件版本。两个 SQL 36 Hub 共用同一 SQLite 3.51.2 数据库，启动后读取旧内容。A 保存或软删除记忆后，B 的检索反映提交结果。Owner 使用 CLI 重建索引，只读 Agent 调用重建被拒绝。重启后的检索恢复可用，数据库和 WAL 的已知样本文本扫描为空。

CLI 预览返回一个过期文件版本、一个无引用图谱对象。预览后两份数据仍可读取。带 `-apply` 清理后，两份数据均已移除，第 1 版固定记录和最新版本仍可读。Go 夹具还验证冲突引用、近期与已发布对象保护、暂存对象清理、物理路径校验，并阻塞复制中的备份以验证另一实例等待后才清理。

```sh
(cd mantis && go test -race ./hub -run '^Test(MemorySearchIndex_|KnowledgeRetention_|ProtectedGraphBlob_)' -count=1 -v)
(cd mantis && go test -race -tags=integration ./... -count=1)
node e2e/mantis/storage-contract.mjs <hub-binary>
```

SQLite 双进程存储合同 5 项通过。 [构建与迁移摘要](../../../docs/mantis/verification.md#sql-3536-检索重建与保留清理)

## 双机接力与租约计时

```sh
node e2e/mantis/hub-collaboration.mjs <hub-binary> <authorized-ssh-peer>
node e2e/mantis/hub-lease-timing.mjs <hub-binary>
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestProxyLeases_RenewsForTwoHoursAndStopsAfterIdle_WhenUsingDefaultHeartbeat$' -count=1 -v)
```

两台独立的 Apple Silicon Mac 使用同一个 SQLite SQL 25 Hub。实际 stdio Agent 同时领取不同任务。主机 A 掉线后，B 于 20.271 秒接手。旧租约写入返回 `409 LEASE_LOST`。B 提交后由独立 Owner 批准，CLI 只将 `1.1` 写为完成。另在 B 恢复五类文件并核对哈希。双机使用 20 秒租约、1 秒回收扫描和 5 秒心跳。

同构建的默认 CLI 参数为 30 分钟租约、30 秒回收扫描和 10 分钟心跳。独立实跑按 1:120 缩时。15.156 秒回收，落在等效 31 分钟的 15.5 秒界限内。60.018 秒记录 12 次实际 stdio 续租，任务持有人、尝试次数和租约代次保持一致。真实耗时使用缩时窗口。默认时钟条件另由 Go 虚拟时钟测试复核。 [实测记录](../../../docs/mantis/verification.md#sql-25-双机接力与缩时复验)

## 存储黑盒合同与恢复

```sh
make -s mantis-storage-contract
(cd mantis && go test -race ./... -run 'TestSQLiteV9|TestSQLiteBackupCLI|TestRESTClaimRequest' -count=1)
(cd mantis && go test -race ./hub -run 'TestCreateTasks_ReconcilesCanceled|TestSQL20Receipts|TestTaskEdit_Replays|TestHandoff_Persists' -count=1)
```

黑盒合同通过 REST 请求两个独立 Hub 进程。五组用例覆盖同单并发、旧代次、依赖及排序、已提交后的断开重放和异参拒绝、越权或撤权、双项目游标及失败事务。输出包含实际引擎、版本、schema、拓扑和通过、失败、跳过计数。SQLite 当前验证为 `3.51.2`、SQL 23、同主机两个 Hub 进程。CI 的 `platform-required` 依赖 SQLite 合同任务。

验证其他适配器时，使用两个连接同一隔离数据库的 Hub URL，设置 `MANTIS_CONTRACT_ENGINE`、`MANTIS_CONTRACT_TOPOLOGY` 和 `MANTIS_CONTRACT_OWNER_TOKEN`，执行 `node e2e/mantis/storage-contract.mjs --endpoints URL_A URL_B`。运行时身份和版本须一致，schema 必须已升级。套件失败、无法连接、引擎不符或未跑完五组时，命令退出失败。各团队后端的实际拓扑和故障测试分别由 5 至 7 节跟踪。

## SQLite 任务与项目适配

2026-12-02。SQLite 3.51.2 SQL 053 与 PostgreSQL 16.15 SQL 038 真库回归使用同一 Hub 二进制，SHA-256 为 `a4f98672b7fc236dafa2b803968e0a3f7d710b4117fb43c3172c3d1cd67885ac`。

| 验收项 | 实测结果 |
| --- | --- |
| 旧版兼容 | SQL 9 夹具升级后通过已发布 REST 与 MCP 兼容样例。看板与详情依赖门槛、计划导入和任务版本的重点回归通过。 |
| SQLite 双实例 | 五组存储合同通过，零失败与跳过。覆盖候选与依赖、竞争领取、接力、权限及项目事件。冻结与恢复回归通过。 |
| SQLite 精确授权 | 真实凭证覆盖项目、单任务、单文档、记忆键、版本、通道与撤销。 |
| PostgreSQL 双实例 | 五组共用合同通过。角色分离、TLS、四个项目作用域、Chromium 与同名项目隔离回归通过。 |
| SQLite 容量 | 同机双 Hub、单项目 10,000 条任务和 20 个活跃 Agent。写入 1,280/1,280 成功，p95 为 29.5 ms，单次最大 803.6 ms。Chromium 首屏 p95 为 222 ms，完成分页和全文筛选。 |
| PostgreSQL 容量 | 同一构建和负载，运行角色通过 TLS 连接真库。写入 1,280/1,280 成功，p95 为 42.9 ms。Chromium 首屏 p95 为 103 ms。 |

任务列表摘要、详情、事件和计划已采用共用的类型化记录。SQLite 在同一写事务处理候选、租约建立及到期回收。OpenSpec 2.4 继续跟踪其余领域 SQL。

Hub 模块全量 Go 测试、竞态检查、构建、vet、golangci-lint 与格式检查通过。独立 errcheck 在 Hub 模块报告 34 条诊断，四个本轮新增 SQLite 适配文件没有诊断。

## PostgreSQL 迁移与 SQLite 结构审计

```sh
bash e2e/mantis/postgres-schema.sh
(cd mantis && go test -race ./hub -run 'TestHubMigration_|TestMigrationFailure|TestSQLiteV9_' -count=1 -v)
```

脚本使用新的 PostgreSQL 测试库、连接池及 `sslmode=verify-full`。真实 Go 夹具和两个 CLI 进程覆盖空库只读检查、会话锁超时、并发初始化、索引成功后回执中断、真实取消留下的无效索引、校验和错配及物理结构缺失。环境缺少 PostgreSQL 或配置时退出失败。脚本随后运行任务运行时和 [全套双 Hub 合同](#postgresql-批量建单与共用存储合同)。

SQLite SQL 1–23 的字节与既有审计保持一致。启动和恢复在读账本的同时检查已发布表、索引和触发器。删掉必要对象但保留账本时，就绪和升级都失败。 [构建和版本证据](../../../docs/mantis/verification.md#sqlite-结构审计与-postgresql-迁移)

## PostgreSQL 领单与租约回收

`bash e2e/mantis/postgres-schema.sh` 在 PostgreSQL 16.15、TLS `verify-full` 和两个独立 Go 连接池复验 `TaskClaims`。已有 SQL 002 库随数据升级至 SQL 003，保留两条旧迁移记录。双池竞争只签发一份租约，另一池可用原请求键重放。回收后旧请求返回 `LEASE_LOST`，接力任务进入下一代。

依赖变更和权限撤销均等到实际行锁等待后提交。领取方读取更新后的依赖和权限。注入回执写失败后，任务版本和项目游标保持原值。注入两次 SQLSTATE 40001 后，第三次重试只发布一个事件。取消行锁等待后连接池可继续工作。

脚本同时验证无可领取任务的回执、标签参数归一、跨租户隔离、Runner 占用夹具和第五次到期转阻塞。真实 PostgreSQL Runner 调度继续由 5.2 跟踪。 [证据及构建摘要](../../../docs/mantis/verification.md#postgresql-领单事务与有界回收)

## PostgreSQL 续租接力与审核交接

运行 `bash e2e/mantis/postgres-schema.sh`。SQL 003 实际升级至 SQL 004，原有在途租约可继续续租，既有审核提交保留。两个连接池同时使用同一个恢复票据，只产生一次代次变更和一条恢复事件。之后加速触发到期，另一 Agent 接手并读到原检查点。旧持有人无法写入或恢复。

真实数据库回执约束拒绝 `handoff-next` 时，原任务已进入审核，第二项任务仍待领。移除夹具后，另一个连接池用原请求键完成下一单领取。再次重试返回原租约。后续租约已到期时，回放原审核结果并标记续领租约丢失。测试也覆盖 Runner 占用夹具、已撤销凭证、同键异参和进度节流。 [实测证据](../../../docs/mantis/verification.md#postgresql-续租快照与审核交接)

## PostgreSQL 审批与工作区回写

运行 `bash e2e/mantis/postgres-schema.sh`。SQL 004 升至 005 后只为已有审批补发待回写项。独立 Reviewer 打回任务后，原提交人优先接回，下游运行中任务产生通知事件。旧提交版本、普通管理员和自审请求被拒。批量审核的过期项不影响另一项批准。

在两池之间先注入写入 outbox 失败并验证审核回滚，再注入确认回执写入失败并验证待回写项保留。实际修改 CRLF `tasks.md` 后，差异工具报告指纹冲突。恢复原文后只写获批的复选框。相同确认 ID 可在另一连接池重放或核对，错误仓库路径、同键异参及无权凭证均被拒。 [实测证据](../../../docs/mantis/verification.md#postgresql-审核返工与版本化写回)

使用同一脚本复验应用入口。隔离库预置绑定的计划与待办任务，两个真实 Hub 分别承接 REST 领单、MCP 交接和独立 Reviewer 审批。实际 Git 工作区的 `sync -dry-run` 返回一条变更且未改文件。手工编辑获批项后，`sync` 保留原字节、记录冲突并保留待回写项。恢复原文后，`sync` 只勾选已批准任务，保留 CRLF 和其他条目。

HTTP 代理在第一个 Hub 提交确认后断开响应，CLI 在第二个 Hub 用相同确认 ID 和报告成功重放。待回写队列清空，最终摘要与磁盘一致，`spec_synced` 事件只出现一次。MCP `spec_sync_pending` 与 REST 返回相同坐标，`mark_spec_synced` 重放后保持同一确认。非 Owner 的列表及回执查询、同键异参及错误路径均被拒绝。另用 CLI 回归验证 `COMMIT_UNKNOWN` 只按原报告重试一次。 [应用入口证据](../../../docs/mantis/verification.md#postgresql-tasksmd-工作区闭环)

## PostgreSQL SQL 006 任务运行时

2026-12-01 使用 PostgreSQL 16.15 和 TLS `verify-full` 运行 `bash e2e/mantis/postgres-schema.sh`。原生迁移审计保留前五条 SQL 记录，新增 SQL 006。通过真实 `mantis-hub serve -driver postgres` 启动三个进程，同一租户两个实例连接同一数据库，第三个实例使用另一个租户。

REST 和 MCP 同时领同一任务时只有一个获得租约。另一实例可用原请求键重放，并可恢复已保存的检查点。恢复保留 attempt 并提升租约代次，旧持有人收到 `LEASE_LOST`。独立 Reviewer 审核后原任务进入 `done`。只读写入、撤销凭证、跨租户凭证和错配的 Owner 凭证均被拒绝。另租户的同名项目没有混入任务。

SQL 006 的验收覆盖任务生命周期、[项目事件流](#postgresql-项目快照与事件流)、[批量建单](#postgresql-批量建单与共用存储合同)和 [tasks.md 工作区回写](#postgresql-审批与工作区回写)。单文件导入已在 SQL 007 复验。分段和多文件导入、Runner 调度、知识库另行验收。 [SQL 摘要与复验详情](../../../docs/mantis/verification.md#postgresql-sql-006-任务运行时)

## PostgreSQL SQL 007 清单导入与回写

2026-12-01 使用 PostgreSQL 16.15、TLS `verify-full` 和两个 Hub。真库从 SQL 006 升至 SQL 007，前六条审计保持原样。从既有绑定和 OpenSpec 任务补齐计划记录，保留既有关联及禁用依赖状态。参见 [构建与迁移摘要](../../../docs/mantis/verification.md#postgresql-sql-007-清单导入与回写)。

CLI 在临时 Git 工作区以 `link-repo` 绑定仓库，再从第二个 Hub 导入含两个任务及顺序依赖的 CRLF `tasks.md`。标准 REST、MCP 读到同一计划。继续执行领单、交接、独立审核和 CLI 回写，首次回执响应丢失后在另一实例重放。重导入保留原任务 ID、已批准状态和依赖。另验收不绑定仓库的单文件计划，该计划可继续挂接手工任务。

改变正文、依赖、遗漏既有条目、换绑其他仓库或由非 Owner 提交均被拒。漏条目夹具同时包含一个新任务，拒绝后另一实例的快照与事件游标保持原值。使用 `bash e2e/mantis/postgres-schema.sh` 复验。SQL 007 运行时共用合同全量复跑，5 通过、0 失败、0 跳过。

## PostgreSQL SQL 008 加密分段预览

2026-12-01 在 PostgreSQL 16.15 和 TLS `verify-full` 下，从 SQL 007 升至 SQL 008，前七条账本和已有计划目标原样保留。真实 `serve` 两实例分别登记、上传和预览。相同清单重传获得相同阶段 ID，内联及分段结果使用同一个预览 ID。真实 CLI 对大于 2 MiB 的四文件变更包执行 `import -bundle -dry-run`，自动走分段入口。预览前后项目快照、任务及游标保持一致。

上传未声明的摘要、缺文件预览和非 Owner 写入均被拒。计划更新后，旧阶段返回 `VERSION_CONFLICT`。数据库实测暂存文件和预览正文及视图均为密文，完成预览后分段文件在同一事务移除。第三个使用不同密钥的 Hub 无法读写该项目的预览，正确实例仍可回读原记录。复验运行 `bash e2e/mantis/postgres-schema.sh`。显式应用见 [SQL 009 验收](#postgresql-sql-009-多文件发布)。 [版本与复验详情](../../../docs/mantis/verification.md#postgresql-sql-008-加密分段预览)

## PostgreSQL SQL 009 多文件发布

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 上从 SQL 008 升至 SQL 009，保留前八条迁移记录和既有预览字节。运行 `bash e2e/mantis/postgres-schema.sh` 启动两个 Hub，真实 CLI 将约 2.43 MB 的四文件变更分段预览，再用 `apply-import` 提交该预览、摘要及版本。真实 REST 与 MCP 同时应用另一份绑定计划，获得同一份回执。导入历史保留仓库 ID 和提交 SHA，旧格式缺失坐标时从加密预览回读。

数据库拒绝最后一个文档写入时，另一实例未观察到新任务、文档或游标。解除故障后原请求可提交。改变设计文件后，设计升为第 2 版，清单保留第 1 版。受权只读凭证可读两版正文，其他项目凭证被拒。再应用第一份预览返回原回执，两个成功发布仅增加两条 `plan_imported` 事件。

缺版本、错摘要和过期预览均被拒。Owner 可跨 REST 与 MCP 查看并核对冲突。确认后待处理列表移除该条，计划内容保持原样。当前 PostgreSQL 文档入口覆盖发布后的计划文档。 [版本与复验详情](../../../docs/mantis/verification.md#postgresql-sql-009-多文件发布)

## PostgreSQL SQL 010 Runner 待派发队列

PostgreSQL 16.15 通过 TLS `verify-full` 原生升至 SQL 010，既有九条迁移记录保留。两个 Hub 的 REST 绑定请求保留同一绑定 ID，并按 Runner 变动递增版本。Reviewer 的写入请求被拒。

两个独立连接池直接验证 `RunnerDispatches` 存储合同。向 outbox 写入注入约束失败时，任务状态、尝试次数和项目游标原样回滚。同一请求竞争只产生一份派单及一个待派发项。短租约到期后另一连接池接手，保留原派发键，旧处理器的写入和释放均无法影响新处理器。手工恢复不得接管已占用任务。

存储夹具给定已核对的成功结果，原任务进入审核并通过独立 Reviewer 审批。原 Agent 凭证撤销、租约到期后，迟到结果只增加 `runner_result_stale` 证据，原任务没有进入审核，回收器也未释放占用。复验运行 `bash e2e/mantis/postgres-schema.sh`。 [版本与复验详情](../../../docs/mantis/verification.md#postgresql-sql-010-runner-待派发队列)

## PostgreSQL 真实 Runner 派发与断回执恢复

2026-12-01，在 PostgreSQL 16.15、TLS `verify-full`、当前 SQL 012 和真实原生终端 Runner 上复验。旧版团队 Hub 配置 `-loopforge-url` 后在监听前退出。接通后，项目 Agent 通过受管入口派发任务。Owner 的派发请求、未配置平台地址和外部直接写入运行状态请求均被拒绝。

| 真实 Runner 场景 | 验收结果 |
| --- | --- |
| 平台提交成功，返回路径失败 | 测试代理丢弃 HTTP 201 回执。首个 Hub 保存 `unresolved`，第二个 Hub 在无人重提派单时按原键找到同一 run。平台只有一条运行记录和一次实际执行。 |
| 成功、审核、回写 | 原任务收到真实终端输出并进入 `review`。独立 Reviewer 批准后保留 run ID 和证据。CLI 将原 `tasks.md` 复选框写成 `[x]`。原 Agent 重查派发保持同一回执，其他 Agent 使用同一请求 ID 恢复时返回 `NOT_FOUND`。 |
| Runner 真实失败 | 原生脚本退出 3，执行结果回到原 Hub 任务，状态为 `blocked`。 |
| 原 Agent 撤权后完成 | 第二个 Hub 用原键记录 `runner_result_stale`。任务保持原尝试，未进入审核，仍需 Owner 确认释放。撤销的凭证不能重提请求。 |

双连接池另验收短处理租约交接后只有新处理器可向平台发起创建。失效 Agent 的已有运行可读取，无法创建新的运行。受管派单沿用 SQL 010 的数据表。后续 Owner 控制见 [SQL 013 验收](#postgresql-sql-013-runner-取消释放与重派)。

`TestVerifiedRunnerObservation_NormalizesEvidenceBeforeRedaction` 验证终端输出含 NUL 时先归一化，再脱敏可识别凭证。一般输出和原运行标识仍保留。

```sh
MANTIS_VERIFY_REAL_RUNNER=1 bash e2e/mantis/postgres-schema.sh
```

最终串行复验通过三项 PostgreSQL 真实 Runner 用例及五组共用存储合同。六项 SQLite 真实 Runner 回归和五组 SQLite 共用合同通过。Go 全量 race、integration、构建、vet、lint、格式和 OpenSpec 严格校验通过。先前一轮受本机磁盘容量影响中止，释放临时构建空间后复验通过。

## PostgreSQL SQL 013 Runner 取消释放与重派

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 和真实终端 Runner 上复验。旧版本在活动 Runner 任务调用 `dispatch-reconcile` 返回 HTTP 404。SQL 012 升至 013 后保留原 12 条审计记录。新 SQL SHA-256 为 `47c10fe043e389042ded092c894416ad2813832efbf6e1c1719a2b9be3bb2988`。

| 场景 | 验收行为 |
| --- | --- |
| 取消跨 Hub 重启 | 首个 Hub 保存取消意图，代理拦截平台取消请求。第二个 Hub 启动后在无人再次下令时完成取消。原任务保留原 run ID 并进入阻塞。 |
| 重派 | 平台确认终态前拒绝恢复资格。确认后重复重派请求幂等，新的派发键产生原任务的第 2 次尝试。旧请求无法再次回置该任务。 |
| 运行创建前取消 | Owner 核对不会创建运行。同一派发键被封存。平台无运行，原任务仍可在确认封存后重新派发。 |
| 撤权后人工释放 | 已完成的真实 Runner 结果先保留为迟到证据。平台不可用时拒绝释放。重新核对后，Owner 重复释放只将原尝试转为阻塞一次。 |
| 权限 | 非 Owner 无法请求取消。平台地址、项目和原运行身份由服务端核对。 |

后续自动选单见 [SQL 014 验收](#postgresql-sql-014-runner-自动选单)。MongoDB 和 ScyllaDB 排在最后一批，两个适配器的最终真库门禁见 6、7 及 8.6。

`MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh` 通过五项真实 PostgreSQL Runner 用例及五组共用存储合同。SQLite 通过六项真实 Runner 回归和五组共用存储合同。Go 全量 race、integration、构建、vet、lint、格式检查通过。

## PostgreSQL SQL 014 Runner 自动选单

2026-12-01 使用 PostgreSQL 16.15、TLS `verify-full`、同机双 Hub 和真实原生终端 Runner。旧版 `/projects/{project}/dispatch-auto` 返回 HTTP 404。SQL 013 升至 014 保留原 13 条迁移记录。SQL 014 的 SHA-256 为 `83a4a0fdf102f833101992cf980a89d4b94f7e0ac587a86bac221dec2da92c3a`。

| 场景 | 验收结果 |
| --- | --- |
| 默认策略与权限 | 项目默认关闭，Owner 可启停。普通 Agent 的写策略请求返回 HTTP 403。 |
| Runner 不可用 | 平台就绪接口返回空列表。任务保持 `todo`，尝试次数为 0。 |
| 双 Hub 并发 | 两个 Hub 共享策略和事务队列。平台只创建并执行一次。另一连接池在自动尝试仍占用时不能取走下一项任务。 |
| 停用后恢复 | 平台已创建运行，代理丢弃回执并阻止旧进程回读。策略停用后启动新 Hub，由后台用原键恢复结果至原任务。新增任务保持 `todo`。 |
| 审核与回写 | 独立 Reviewer 批准后保留自动派发和原 run ID，CLI 写回 `tasks.md`。原 Agent 的手动恢复请求无法接管自动派发。 |
| 版本栅栏 | 已读取候选后修改 Runner，不会消耗任务。重新授权绑定后才可选单。停用和重启用均使旧策略下尚未创建的尝试失去创建资格。 |

`MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh` 通过六项真实 Runner 用例及五组 PostgreSQL 共用合同。SQLite 的六项真实 Runner 回归和五组共用合同通过。Go 全量 race、integration、构建、vet、lint、格式和 OpenSpec 严格校验通过。

## PostgreSQL 任务编辑、依赖与排序

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 和同一主机的两个 Hub 进程复验。接入前 `POST /tasks/update` 返回 404。接入后四项任务写操作均沿用 SQL 014，启动迁移审计通过。

| 场景 | 观察结果 |
| --- | --- |
| 并发编辑和回执 | 两个实例同时编辑同一版本，唯一请求成功。另一请求返回 `VERSION_CONFLICT`。跨 REST 和 MCP 重放读回原响应。同一请求 ID 更改参数返回冲突。 |
| 权限与队列状态 | 只读身份无法编辑。普通写入身份无法修改状态、编辑人工专属任务或编辑已领任务。Owner 可以切换未领任务的阻塞和人工专属状态。 |
| 依赖与重导入 | 增加依赖后另一实例的指定领单被拒。移除后可领单。循环和未知前置任务被拒。OpenSpec 重导入保留禁用的来源边，再启用后仍保留原始来源。 |
| 排序与游标 | 锚点过期时拒绝移动。有效移动递增受影响任务的版本，另一实例按更新后的顺序领单。无变化的编辑、失败请求和回执重放均未重复写业务事件。 |
| Runner 占用与重派 | 真实 Runner 失败、取消或迟到结果的复验中，仍受控制的阻塞任务无法由普通编辑转回待领取。Owner 的 Runner 控制继续通过取消及重派用例。 |

`MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh` 通过 PostgreSQL 真库与真实 Runner 六项复验。SQLite 和 PostgreSQL 各通过五组共用存储合同，0 失败、0 跳过。Go 全量 race、integration、构建、vet、golangci-lint 和格式检查通过。OpenSpec 严格校验通过。

任务释放、笔记和批量审核见 [任务交接验收](#postgresql-释放续租笔记与批量审核)。完整生产数据库验收继续由 OpenSpec 5.4、5.5 和 8 节跟踪。

## PostgreSQL 释放、续租笔记与批量审核

2026-12-02 使用 PostgreSQL 16.15、TLS `verify-full`、SQL 014 和同机双 Hub。接入前任务笔记、释放和批量审核接口均返回 HTTP 404。接入后 REST 和 MCP 共用业务逻辑。

| 场景 | 验收结果 |
| --- | --- |
| 笔记续租 | 活跃 Agent 发布进度时续租。测试把剩余租约压至 2 分钟，写笔记后剩余超过 25 分钟。Owner 可留下决策笔记，另一 Agent 缺租约或只读身份写入时拒绝。 |
| 主动释放与接手 | Agent 通过 MCP 释放。另一实例重新签发新代次，接手者读到原进度和检查点。旧心跳、笔记和恢复凭证被拒。同键重放返回原释放回执。 |
| 强制释放及占用 | Owner 必须带当前版本和租约代次。旧版本和旧代次分别被拒。真实 Runner 仍运行时，当前版本的强制释放也被拒，原运行可继续取消及核对。 |
| 批量审核 | Reviewer 一次收到通过、版本冲突和打回三种结果。普通成员及只读身份被拒。另一实例通过 MCP 重放时保留成功项的原备注。旧格式审核回执可读取。 |

运行 `MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh`。五项 PostgreSQL 存储集成测试、六项真实 Runner 用例和双 Hub 运行时通过。SQLite 的真实 Runner 回归通过。两库各通过五组共用存储合同，0 失败、0 跳过。Hub 全量 Go 竞态与集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。MongoDB 与 ScyllaDB 的真库验收按第 6、7 节排在最后一批。

## PostgreSQL SQL 011 仓库分支与 ref 授权

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 和两个 Hub 进程上复验。新增验收在 SQL 010 读取分支清单时返回 HTTP 404。SQL 010 至 011 事务升级保留原 10 条迁移记录。新启动检查识别 11 条审计记录，SQL 011 的 SHA-256 为 `5673a5060ec59b378c21fef374c07519d882564f42dde9e7b412d28ef6a743df`。

Owner 经 MCP 发布初版，第二个实例的只读 Agent 查到同一默认分支、分支名和提交。缺默认分支的观察被拒。两个实例并发提交同一预期版本，只一份成功。读回的清单同时反映默认分支切换、删除旧分支和开发分支提交重写。后续旧版本请求返回 `VERSION_CONFLICT`。

Owner 将仓库设为受限，另一实例只返回授权开发分支，默认分支名及其他提交不可见。无效 Agent 授权使整次更新回滚。撤回授权后用原凭证再次读取，清单为空。只读身份不能写入或读出授权表。两次成功更新产生两条审计事件。项目坐标错误返回 `NOT_FOUND`，重启后保留清单及授权。另一租户绑定同名项目和同一远端后，独立清单仍是版本 0。

复验运行 `bash e2e/mantis/postgres-schema.sh`。PostgreSQL SQL 011 和 SQLite SQL 36 各自通过共用合同 5 组，0 失败、0 跳过。 [分支和代码图谱验收](#分支和代码图谱验收)

Go 全量 race 和 integration 回归通过。构建、vet、golangci-lint、格式检查和 OpenSpec 严格校验通过。

## PostgreSQL SQL 012 提交级代码图谱

2026-12-01 在同一主机的两个 Hub 进程、PostgreSQL 16.15、TLS `verify-full` 和同一加密 Blob 目录上验收。SQL 011 的图谱状态查询返回 HTTP 404。SQL 011 升至 012 后保留原 11 条迁移记录。SQL 012 的 SHA-256 为 `ad875b9a0c95a02bac5471561816d87725d273497073bee9f7dc9d162d2abd47`。

用真实隔离 Git 仓库和 CodeGraph 1.5.0 运行 `sync-branches -index-default` 和 `index-graph -branch feature/refund`。开发分支无图时可显式查询默认图。默认分支推进后，三个 MCP 查询各返回正确提交和调用边。默认图为 `Refund → CheckPublishedLedger`，开发分支为 `Refund → CheckFeatureLedger`，旧主分支精确提交为 `Refund → CheckLedger`。索引由两个实例交替发起，分别由另一实例读取。

定向夹具覆盖相同构建复用、错提交拒绝、不同产物冲突、默认图过期状态、构建失败后重试和晚到结果隔离。删除分支会清除现行指针，仍可按提交读取历史。重建同名分支后按需复用已有快照。发布对象的文件哈希与密文一致。损坏文件后查询失败，另一实例重发同一产物后保留原快照 ID 并恢复读取。受限凭证只读取授权 ref 及其历史提交，撤权后的相同凭证失去对应权限。

`MANTIS_VERIFY_CODEGRAPH=1 bash e2e/mantis/postgres-schema.sh` 通过，共用存储合同 5 通过、0 失败、0 跳过。跨主机共享卷、数据库与 Blob 的一致性备份、恢复、保留清理仍待发布验收。

SQLite SQL 36 双实例共用合同亦为 5 通过、0 失败、0 跳过。Go 全量 race 与 integration 回归、构建、vet、golangci-lint、格式和 OpenSpec 严格校验通过。

## PostgreSQL 团队租户与项目隔离

2026-12-02。PostgreSQL 16.15、TLS `verify-full`、SQL 038。两个使用数据库低权限运行角色的 Hub 服务各绑定一个租户，并共享数据库及加密图谱目录。每租户建立同名的两个项目。四个作用域复用请求 ID、资料名、记忆键、仓库地址、默认分支、提交和执行平台坐标。

| 边界 | 实测结果 |
| --- | --- |
| MCP 与 Web | 只读 Agent 仅查到自己的任务和开发手册。跨项目工具调用拒绝。Chromium 在同一上下文逐个登录四个项目，项目列表和看板只展示授权数据。拿前一租户 Token 登录另一租户时返回 401。 |
| SSE 与审计 | 每个 SSE 只回放本作用域的建单事件。把另一租户的数值游标用于当前授权流时，仅回放当前项目事件。跨租户凭证返回 401，跨项目请求返回 403。审计只接受当前租户 Owner，并按项目过滤。 |
| 搜索与导出 | 重建四个检索索引后，同词搜索和 JSONL 导出各返回本作用域数据。拿另一个项目或租户的目录游标查询时返回 400。 |
| 加密图谱 Blob | 同名仓库与同提交仍使用四个独立对象命名空间。REST 和 MCP 返回本作用域调用边。将另一个租户的密文替换到本地对象路径时读取失败。复原后仍可读回原图谱。 |
| Runner 绑定与审核 | 只读凭证看不到可派发目标。Worker 只能查到对应项目绑定。跨作用域绑定替换返回 409，外租户凭证返回 401。拒绝样本产生零次出站。四次授权派单分别收到不同运行 ID 和证据，原任务各自进入审核。 |

Runner 绑定矩阵使用回环协议夹具核对出站、运行映射和审核写入。原生 Runner 执行和断连恢复见 [真实 Runner 验收](#runner-出站与真实执行验收)。

```sh
MANTIS_VERIFY_POSTGRES_WEB_DIR="$PWD/mantis/web/dist" \
MANTIS_VERIFY_REAL_RUNNER=1 MANTIS_VERIFY_CODEGRAPH=1 \
  bash e2e/mantis/postgres-schema.sh
```

## PostgreSQL 项目快照与事件流

2026-12-01 使用 PostgreSQL 16.15 与 TLS `verify-full`，运行 `bash e2e/mantis/postgres-schema.sh`。项目 A 的只读 Agent 从空快照开始订阅，另一个 Hub 提交任务后收到 `task_created`。断开并换到另一实例，以 `Last-Event-ID` 补读 6 条事件，与 REST 事件分页逐条一致。审批后快照返回 `done` 和游标 7。追加依赖任务后，快照在游标 8 同时返回已满足的依赖。

第二项目写入 205 条事件，两个 Hub 分别读回 200 条及 5 条，游标从 1 连续增长至 205，任务集合与写入一致。未来游标返回 `CURSOR_RESET`。撤销只读凭证后另一 Hub 上已打开的 SSE 正常关闭。跨项目和跨租户请求被拒，另租户同名项目的事件为空。Owner 审计与项目事件返回相同内容，只读凭证不能读取审计。此项沿用 SQL 006。

## PostgreSQL 批量建单与共用存储合同

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 和 SQL 006 的两个实际 Hub 进程上运行未改动的 `e2e/mantis/storage-contract.mjs`，结果为 **5 通过、0 失败、0 跳过**。覆盖同任务竞争、旧租约代次、依赖与队列排序、提交后断连的回执重放、只读与项目隔离以及页游标和失败事务。通过 `bash e2e/mantis/postgres-schema.sh` 从空库复验，入口未接通时五组均在 `/tasks/create-batch` 失败。

| 5.3 故障条件 | 真库证据 |
| --- | --- |
| 锁冲突 | 依赖和撤权更新实际持有行锁，等到另一事务进入锁等待后才提交。领单读取最新依赖与权限。注入 SQLSTATE 40001 后有限重试。 |
| 取消 | 在项目行锁等待期间真实取消。池恢复后可继续执行。 |
| 事务中断 | 写入任务和项目事件后，在数据库插入成功回执前终止会话。另一进程快照和事件游标未变，两进程按原键并发重试得到同一批任务，只新增两条事件。 |
| 并发迁移 | 两个 CLI 同时从空库初始化，校验同一条版本账本。已有索引的迁移阶段恢复和真实取消后的无效索引恢复均通过。 |
| 旧 Token 写入 | 另一实例撤权后，持原 Token 重放领单收到 `UNAUTHORIZED`。旧租约代次写入也被拒绝。 |

真实 MCP 建立带前向引用的批次，REST 以原键重放相同任务与依赖。同键改变任务顺序被拒。跨项目依赖失败后，同一请求键仍能用于成功重试。旧版 PostgreSQL Hub 先写入单任务，现版本使用 REST 和 MCP 重放其原回执，项目事件只有一条。单主机双进程合同的验收范围见 [验证记录](../../../docs/mantis/verification.md#postgresql-批量建单与共用存储合同)。

## 项目实时同步与事务回写验收

```sh
(cd mantis && go test -race ./... -run 'TestProjectEventStream_|TestWritebackOutbox_|TestBoundWriteback_|TestSynchronize_' -count=1 -v)
make mantis-build
npm --prefix e2e ci
npm --prefix e2e exec -- playwright install chromium
node e2e/mantis/hub-realtime-ui.mjs bin/mantis/mantis-hub mantis/web/dist
```

Chromium 从快照游标开始订阅。另一 Hub 进程提交任务后刷新看板。中断当前 SSE 并阻止续订后，REST 轮询补回离线期间的任务。恢复 SSE 后携带最后处理的事件 ID。撤销只读凭证后，开放的流停止，浏览器清空该项目数据。服务端拒绝跨项目订阅，失效游标返回 `CURSOR_RESET`，存在活动流时仍可正常关停。

SQLite SQL 23 将审核待回写项带入独立出站表。故障注入验证审核状态、事件、回执和确认与出站状态一起提交或回滚。真实 CLI 在 CRLF 文件写入后拦截确认，第二实例补做确认且文件写入次数为零。 [本轮证据](../../../docs/mantis/verification.md#项目实时同步与事务回写)

## MUI 看板与审核验收

使用 [项目实时同步验收](#项目实时同步与事务回写验收) 的同一 Chromium 入口。两个真实 Hub 进程连接同一隔离 SQLite，使用真实 Owner、独立 Reviewer、写 Agent 和只读 Agent。看板继续使用 Mantis 主题的表面、分隔线和主色。

- 按计划分组、切换过滤与搜索，使用 Enter 或拖拽改变同一领取组内的顺序。服务端比较两项任务的版本并发布事件。重放返回原结果，旧版本拒绝，领单读取更新后的顺序。
- Owner 可在待办与已阻塞间移动未认领任务。审核等其他状态继续由各自业务命令推进。任务详情显示可跳转的前置和后续任务、任务时间线及当前认领者。
- Presence 页面核对 Agent 的机名、模型和当前任务。独立 Reviewer 查看批量提交证据，Owner 在预览后先处理其中一项，浏览器逐项显示成功和冲突。
- Owner 从单独的审计入口查看项目操作记录。只读与 Reviewer 凭证禁止打开审计接口。任务活动仍遵循既有项目可见范围。

[当前构建证据](../../../docs/mantis/verification.md#mui-看板与批量审核)

## Runner 出站与真实执行验收

使用当前 Hub 构建、隔离 SQLite 和真实原生终端 Runner。SQLite 合同通过两个本机进程，Worker 到期接手及 SQL 21→22 升级通过两个独立连接验证。

```sh
(cd mantis && go test -race ./... -run 'TestManagedDispatch_Background|TestRunnerOutbox_' -count=1 -v)
make mantis-hub
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_SDK_CONTRACT=1 \
  go test -race -count=1 -timeout 4m -run '^TestMantisHub(Dispatch(ThroughRunner|RecoversRunnerAfterLostReceipt|BlocksAfterRunner(Failure|ConfirmsCancellation)|RecordsLateRunnerResultAfterLeaseExpiry)|AutomaticDispatchRecoversAfterRestart)$' -v ./internal/runner
```

正常成功进入人工审核。批准后仍可查询原 run ID 和执行证据。真实 Runner 失败和确认取消后任务进入阻塞。断开提交响应后重启，通过原派发键接回唯一运行。使用 3 秒任务租约复验迟到成功，重启后后台恢复原结果，任务保留原尝试和占用，由 Owner 确认释放。自动策略已停用时，后台仍可对账已有运行。 [构建及 SQL 账本证据](../../../docs/mantis/verification.md#runner-事务出站与恢复)

## 分支和代码图谱验收

准备隔离 Git 仓库，默认分支用 `trunk`，另建 `feature/payments`、`release/v1` 和只在 Agent 工作区存在的分支。构造两个分支中同名符号的不同路径或调用边。记录远端 refs、图谱提交与索引配置版本。

| 任务 | 通过条件 |
| --- | --- |
| 4.14 分支清单 | 本机 Hub 已用实际 `man` 远端读取 12 条分支，默认分支为 `main`。只读 MCP 查询与 CLI 返回一致，重启后保留。隔离 Git 仓库实测本地分支推送后同步其名称和精确提交，也验证删除、默认分支切换、重写、非分支 ref 排除及读取失败保留原清单。旧版本、默认分支缺失和非 Owner 写请求均被拒绝。 |
| 4.15 图谱发布 | 真实 `man/main@88634e43` 完成全量发布并核对产物哈希。隔离仓库复验提交复用、默认分支自动更新、构建中保留旧图、晚到保护和默认分支切换。 |
| 4.16 MCP 查询 | 只读 Agent 用 `list_repositories` 从项目 ID 发现绑定，跨项目返回 `FORBIDDEN`。真实 CodeGraph 双分支分别返回各自调用边、作用域和提交。开发分支待索引时可显式查询默认基线。固定提交可回读，开发分支的过期快照不返回符号，显式默认基线带过期标记。隐藏 ref 和移除授权后使用同一会话的查询均通过限制验证。 |

2026-12-01 用当前构建启动临时 Hub，CLI 同步的 12 个分支名及提交与 `git ls-remote --symref man HEAD 'refs/heads/*'` 一致。只读 MCP 返回同一清单，重启后版本和内容保留。默认分支仍为 `main@88634e43ff50054346a93057056b5f0da071f7ca`，与此前在临时 Hub 全量构建的提交一致。

隔离 Git 仓库使用 CodeGraph 1.5.0。`feature/refund` 未索引时返回 `pending` 和该分支 head，显式 `scope=default` 返回 `trunk` 的 `Refund → CheckLedger`。开发分支完成索引后，其 `scope=branch` 查询返回 `Refund → CheckNewLedger`。当轮询发布新的默认分支图谱后，同一开发工作区用同一只读身份通过 MCP 查询，`scope=default` 返回新提交的 `Refund → CheckPublishedLedger`，`scope=branch` 继续返回开发分支原提交及调用边，`scope=commit` 仍可读回总图旧提交的 `Refund → CheckLedger`。

本轮以 Go race detector 复跑上述能力。5 个定向测试全部通过，真实 CodeGraph 1.5.0 用例实际执行，覆盖分支清单、共享基线、权限和晚到发布。另查 `man` 实际远端，12 条分支和默认 head `88634e43ff50054346a93057056b5f0da071f7ca` 与已验收的主分支全量图谱匹配。全量发布证据来自临时 Hub。团队实例上线后通过索引机器的轮询持续发布，并可用 `get_repo_graph_status` 核对其实际版本。

图谱构建复验使用 CodeGraph 1.5.0。索引适配器和轮询均通过以下入口运行。测试仓库的默认分支和开发分支有不同调用边，默认分支的新 head 只存在于隔离 Git 远端。

```sh
(cd mantis && go test -race ./hub -run '^TestRepositoryGraph_' -count=1)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestRepositoryBranchSync_' -count=1 -v)
(cd mantis && go test -race -tags=integration ./cmd/mantis-hub -run '^TestIndexGraph_' -count=1 -v)
```

## 规则集发布与托管区块

2026-12-01 使用 SQLite 3.51.2 SQL 26、真实 MCP Streamable HTTP 与 Hub CLI。两项目共享规则集。Owner 编辑草稿，按预期发布号冻结版本。跟随项目切到第二版，固定项目继续渲染第一版。普通 Agent 读不到草稿与超出固定范围的发布。相同发布键重放返回原回执，过期草稿更新返回 `VERSION_CONFLICT`。

全局、项目、仓库和目标客户端按已声明顺序合并。作用域覆盖可追加、替换或移除逻辑块，仓库覆盖只在已选仓库生效。MCP、资源 URI 与 REST 复用渲染。三种真实工作区文件完成 diff、dry-run、status 与 sync，验证 CRLF、权限、块外内容及本地编辑冲突。真实 SQL 25 升级保留全部旧审计，注入发布审计失败后，发布清单和回执均未生效。

```sh
(cd mantis && go test -race ./hub -run '^(TestMCPRuleSet_|TestRuleSetMigration_)' -count=1 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestRuleSync_' -count=1 -v)
```

Planner 细粒度授权见 [授权和提醒验收](#planner-规则授权与会话提醒)。三端文件验收覆盖 CLI，客户端现场加载由 3.8 跟踪。 [构建和迁移证据](../../../docs/mantis/verification.md#规则集发布与三端托管区块)

## 严格规则模板与任务标签

2026-12-01 实测 MiniJinja Go 3.1.0 和 SQLite SQL 27。内置变量读取项目显示名、客户端、已配置的 Hub 地址及受权仓库默认分支。模板默认值随发布冻结。第二版变更默认值后，跟随项目解析第 2 版，固定项目解析第 1 版。项目变量覆盖本项目的同名默认值。缺失变量时 MCP 返回 `RULE_TEMPLATE`，REST 返回 HTTP 422。拒绝默认分支访问后报错中不含分支名，授予权限后恢复解析。

真实 Streamable HTTP 和 stdio 中，带 `db-migration` 标签的任务收到附加规则。MCP 恢复提示附带规则和摘要。无匹配标签、跨项目任务引用、静态工作区写入和普通目录读取分别验证了作用域。SQL 26 升级保留规则字面内容、项目固定发布、旧请求回执及前 26 条迁移记录。修复审计竞争后，八实例并发启动在空库和旧库分别重复四轮通过。

```sh
(cd mantis && go test -race ./hub -run '^(TestRuleTemplates_|TestRuleSetMigration_)' -count=1 -v)
(cd mantis && go test -race ./hub -run '^TestHubMigration_ConcurrentStartupRecordsHistoryOnce$' -count=4 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestRuleSync_' -count=1 -v)
```

[本轮验收证据](../../../docs/mantis/verification.md#sql-27-规则模板任务标签与并发启动)

## 多客户端路径规则和托管文件清理

2026-12-01 用 SQLite SQL 28 和真实 Hub 二进制验证文件清单。Codex 根规则包含适用路径提示。Claude 文件的 `paths` 为 YAML 数组，Cursor 文件的 `globs` 为逗号分隔字符串。使用 YAML 解析器读回两个格式。Claude 导入模式保留路径文件，下次切回默认方式时移除旧导入。Cursor 验证始终、路径匹配、按说明选择和手动启用四种输出。

同一发布通过 MCP 读取合并预览和文件清单。实际 CLI 的 diff、sync 和 status 使用同一清单摘要。工作区文件经 CRLF 转换仍可核对。移除规则后，diff 显示受影响文件。已编辑的旧文件触发冲突，预检阶段保留根文件和本地改动。恢复原文后同步清理旧文件，手写规则保持原字节。上级路径表达式请求返回 `VALIDATION`。

```sh
(cd mantis && go test -race ./hub -run '^TestRuleDeliveryMCP_' -count=1 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^(TestScopedRules_|TestRuleSync_)' -count=1 -v)
```

[SQL 28 验收证据](../../../docs/mantis/verification.md#sql-28-客户端路径规则与同步清单)

## 工作区规则同步回执

2026-12-01 使用 SQL 29 和真实 Hub 二进制。两个工作区使用同一机器名，各自取得回执。发布新规则后，两处状态均变为 `out_of_date`。只同步第一处并重启 Hub，第一处仍为 `current`，第二处保留原回执及过期状态。请求和响应均使用工作区摘要。

实际 CLI 写完规则后才提交报告。故障注入在 Hub 提交后断开连接，CLI 带原请求 ID 重试，版本仍为 1。再次执行同步使用已有回执，保留原文件。MCP 验证过期清单拒绝、旧请求同参回放、同键异参拒绝、跨项目拒绝，以及同机器不同工作区的隔离。只读凭证可完成本地文件同步，Hub 回执入口返回 `FORBIDDEN`。

```sh
(cd mantis && go test -race ./hub -run '^TestRuleSyncReceipt_' -count=1 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestRuleSync_RecoversACommitted' -count=1 -v)
```

[SQL 29 验收证据](../../../docs/mantis/verification.md#sql-29-工作区规则同步回执)

## Planner 规则授权与会话提醒

2026-12-01 使用 SQLite SQL 30。真实 MCP 会话验证按规则集、动作和通道授权。仅有 MCP 草稿授权时，相同规则的 REST 写入被拒绝。仅有 REST 覆盖授权时，MCP 写工具不可发现，直接写也被拒绝。发布规则仍需 Owner。授权撤销后同一会话拒绝读取和写入原草稿。SQL 29 迁移夹具保留既有审计与 Agent 权限。轮换后旧凭证写入被拒，新凭证继承授权。

两个 Hub 进程和 Chromium 验证管理台同步状态。用真实 `rules-sync` 写入并确认 `AGENTS.md`。另一实例发布新规则后，Owner 的打开页面显示过期和新规则内容。再次同步后，提示自动清除。只读 Agent 看不到其他 Agent 工作区，报送身份撤销后则显示无法核对。

MCP `hub-resume` 返回任务和目标的当前摘要。把旧摘要传入同一会话，可在恢复时收到提示，stdio 子进程也返回同一状态。MCP `next_task` 的同键重放保留原租约，并读取当前规则。使用旧摘要调用 `heartbeat` 得到 `rules_changed: true`，换用当前摘要后返回 `false`。模板渲染失败时，续租响应仍成功并携带 `rules_error`。

```sh
(cd mantis && go test -race ./hub -run '^(TestRuleGrant_|TestRuleSyncReceipt_|TestMCPSession_)' -count=1 -v)
(cd mantis && go test -race ./cmd/mantis-hub -run '^TestStdioProxy_RefreshesToolDiscovery$' -count=1 -v)
make mantis-build
node e2e/mantis/hub-realtime-ui.mjs bin/mantis/mantis-hub mantis/web/dist
```

[SQL 30 构建与回归证据](../../../docs/mantis/verification.md#sql-30-planner-规则授权与变更提醒)

## MUI 规则管理验收

两个实际 Hub 进程共用隔离 SQLite SQL 30。Chromium 中 Owner 新建规则集，通过目录中的 Markdown 编辑器保存草稿并发布 v1。Owner 将规则集固定在 v1，设置优先级、模板变量与覆盖。Hub 实际渲染包含模板值。Owner 再把引用切换为跟随最新并移除，列表和 API 结果一致。切换仓库并保存覆盖后，仅该仓库的渲染包含新增规则。

REST 授权的 Planner 可打开指定草稿、保存下一版，无发布入口。Owner 并排对比原发布与 Planner 草稿。只读身份通过同一规则集读取 v1，页面没有草稿正文或编辑入口。撤销授权后，已打开的 Planner 页面撤下原草稿。后端并发测试拒绝发布已变化的草稿，也拒绝覆盖已变化的引用。相同发布请求重放返回原回执。

macOS 调试应用包通过签名核对。实际启动 WebView 连接包内 Hub，在隔离目录建库、发布并固定规则，重启后读回。Rust 测试验证本地桥接允许规则管理所需的精确路由，并拒绝相似路径。页面操作由 Chromium 验收，macOS 烟测覆盖包启动、桥接连接、服务 API 和数据持久化。

```sh
(cd mantis && go test -race ./hub -run '^(TestRuleManagement_|TestMCPRuleSet_|TestRuleGrant_)' -count=1 -v)
make mantis-build
node e2e/mantis/hub-realtime-ui.mjs bin/mantis/mantis-hub mantis/web/dist
(cd mantis/web/src-tauri && cargo test --locked)
make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'
```

[当前构建证据](../../../docs/mantis/verification.md#mui-规则集编辑与项目配置)

## 桌面凭证和离线验收

实际签名的 macOS 调试应用包使用隔离数据目录和模拟 Owner Token。原生 WebView 连接包内 Hub 后，原 `owner.token` 已移除，钥匙串存在同一目录对应的凭证。使用原 Token 仍能调用 Hub 并新建项目。应用重启后再次使用原 Token，可查询先前创建的数据。测试只清理自己的临时目录与钥匙串项。

2026-12-02 用 SQL 37 应用包再次执行钥匙串、WebView 和重启验收。将 PATH 限为 `/usr/bin:/bin`，启动后无需外置 Hub 或 Docker 命令。Rust 8 项及 Chromium 双 Hub 离线恢复测试通过。

Rust 复验钥匙串不可写时保留旧文件，核对成功后迁移并重读。团队地址保存测试使用实际本地文件，另一个设置实例从该文件读回部署路径，查询和片段未进入配置。团队窗口依旧与本地凭证桥接隔离。浏览器离线验收从已打开新建项目对话框开始。断网后对话框及写入口移除，任务概况可读，联网后从服务读取期间新增的任务，写入口恢复。

```sh
(cd mantis/web/src-tauri && cargo test --locked)
make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'
python3 e2e/mantis/desktop-keychain.py mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app
node e2e/mantis/hub-realtime-ui.mjs bin/mantis/mantis-hub mantis/web/dist
```

[构建和复验记录](../../../docs/mantis/verification.md#macos-钥匙串与只读离线界面)

## 桌面托盘与通知验收

2026-12-01。实际签名的 macOS 调试应用包启动包内 Go Hub 与 SQLite SQL 30。建立两个隔离项目，在启用订阅以前先提交一次审核。原生托盘显示一个待审项。另一个项目有新审核时通知数量保持不变。当前项目领单后，托盘数据刷新为进行中一项、工作 Agent 一个。通过测试库缩短租约，调用真实领单逻辑回收并进入重试上限阻塞。新审核和租约事件各提交一条只含数量的系统通知。

重启同一应用时，已经提交的事件不再产生通知。清除持久订阅后，实际应用仍更新托盘计数，新审核不会提醒。Rust 测试覆盖会话内重放、提交后持久化，以及在同一水位退订再订阅时旧轮询无法提交。

2026-12-01 的 macOS `usernoted` 日志记录到两条应用通知请求，并报告 `authorizationStatus: Denied` 和 `shouldPresent: false`。

2026-12-02 使用 SQL 37 应用包复验通过。重放租约过期、新审核和待批准注册，应用提交三条汇总通知。相同时间窗口内，`usernoted` 为应用标识记录三条 `Presenting`。历史事件、其他项目和退订项目均未触发通知，重启后相同游标继续去重。

```sh
(cd mantis/web/src-tauri && cargo test --locked)
make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'
python3 e2e/mantis/desktop-monitor.py mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app
python3 e2e/mantis/desktop-monitor.py mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app --require-banner
```

[构建与系统日志判定](../../../docs/mantis/verification.md#macos-托盘项目订阅与通知去重)

## OpenSpec 多文件导入验收

以下入口演练库内分段暂存、指纹、跨 change 依赖和历史。CLI 从干净 Git 提交读取实际文件，使用唯一匹配的 Git 远端绑定来源。超过 2 MiB 的变更逐文件验证后才允许生成预览。独立审核的加载与回写见 I 组。

```sh
(cd mantis && go test -race ./... -run 'Test(PlanBundle|PlanStage|ImportPlanBundle)_' -count=1)
```

[既有 MVP 验收](../../../docs/mantis/verification.md#go-mvp-最终验收索引) · [本变更证据](../../../docs/mantis/verification.md#hub-能力补全与存储解耦首批回归) · [任务清单](tasks.md)

## 项目机器人通知回执

| 检查 | 结果 |
| --- | --- |
| 实际 Hub 和平台 HTTP | 使用构建后的 Hub 二进制和真实平台路由。SQLite 和 PostgreSQL 16.15 各启动独立 Hub，PostgreSQL 使用 TLS 1.3 和 `sslmode=verify-full`。 |
| 入队回执丢失 | 平台持久入队后主动断开连接。中继重启按原事件游标重放，收到同一入队回执。再次启动后不再请求投递。 |
| 发送与归档 | 平台在隔离库只保留一条投递，测试接收方收到一条固定数量摘要。归档清除正文及接收方，重放仍返回原回执。企业微信发送结果不确定时保留待核对状态。 |
| 权限与游标 | 无效 Token、只读者、普通成员、外部用户和错误目标项目均被拒绝。Hub 项目只读 Token 可读取授权事件。拒绝超前游标和绑定不一致的水位文件。 |

投递边界使用测试接收端，真实企业通道复验留作开放验收。 [环境和操作](../../../docs/mantis/verification.md#hub-项目机器人通知中继)

## 通知接收人切换与送达对账

2026-12-05（北京时间）。真实平台 HTTP、SQLite 和受控渠道接收端验证切换事务及发送结果。另用 SQLite 与 PostgreSQL 16.15、TLS 1.3 各启动真实 Hub 和独立中继进程复验入队回执。

| 验收 | 结果 |
| --- | --- |
| 队列写入故障 | SQLite 触发器拒绝改写待发送记录。原实现已保存接收人。修复后，接收人、配置版本和队列均保持原值。解除故障后改发成功。 |
| 试发与新事件 | 新接收人的试发期间提交一个 Hub 通知。保存时再次发现这条待发记录，返回 `pending_deliveries`，仍绑定原接收人。 |
| 已尝试发送 | 飞书发送结果未知后，切换目标保留原收件人、发送键、代次和首次发送时间。自动发送次数未增加。管理员可确认原交付。明确拒绝授权的条目仍可改发。 |
| 旧通知工作进程 | 接收人切换提交后，持有旧租约的工作进程被拒绝写入发送意图。超过有效期的未知送达仍保留人工对账入口。 |
| Hub 重放 | 两个真实 Hub 后端各在平台入队后中断 HTTP 应答。新中继复用原事件坐标，平台仅产生一条投递。 |

受控渠道验收保留协议与数据库证据。真实企业接收人的新通知送达仍由 2.3 跟踪。

MySQL 8.4.13 真库复验通过。固定 ARM64 镜像摘要并核对配置及各层 SHA-256。`TestMySQLStageGPushAndDrafts` 在 Go 竞态检测下验证目标切换、待发队列和旧发送凭证。`TestDingTalkFaultMySQL` 首轮发现测试网关启动与心跳处理器切换时的两处竞态。修正夹具后，重复投递、数据库阻塞、静默连接和迟到帧、发送中止后的人工补发、会话链接过期五个场景均通过竞态检测。钉钉使用受控测试网关，真实企业接收人的送达回执仍待复验。

通知、存储和渠道包测试，以及相关 HTTP 竞态测试通过。平台 build、vet、变更范围 lint 和 OpenSpec 严格校验通过。全仓测试另有浏览器、部署和运行环境失败。部署的四个失败已在变更前的提交复现，定向通知验收使用临时实例独立通过。

## 通知配置读取故障与投递恢复

2026-12-06（北京时间）。使用隔离的真 SQLite 队列注入数据库读取故障。用已构建的 Hub、真实执行平台 HTTP 路由和真实数据库复验审核通知，接收端使用测试通道。

| 验收 | 结果 |
| --- | --- |
| 首次读取机器人配置 | 临时重命名 SQLite 配置表。旧实现把已入队的事件写成 `cancelled`。恢复表后，原租约到期由工作进程接手同一投递 ID。记录两次认领、一次渠道发送和一条平台收据。 |
| 发送意图前出现查询故障 | 在会话检查后注入配置查询失败。旧实现写成 `target_unavailable`。新实现保留原租约，发送意图时间为空，外部发送次数为零。目标变更后，旧工作进程仍无法写入发送意图。 |
| 钉钉成员绑定临时不可读 | 临时重命名 SQLite 绑定表。旧实现写成 `target_unavailable`。表恢复后，测试通道为原投递返回一条平台消息 ID。发送前仍验证当前成员绑定和试发状态。 |
| 中继与工作进程连续故障 | Hub 分别连接 SQLite 与 PostgreSQL 16.15，后者使用 TLS 1.3 `verify-full`。执行平台提交入队后丢失 HTTP 应答，中继重放同一事件。平台配置查询再失败一次。修复故障并缩时触发租约到期后，另一工作进程处理原 ID，数据库只有一条送达记录，测试通道只收到一次审核摘要。 |

现有企业微信不确定送达、飞书同键重试及收件人切换回归继续通过。真实企业会话的同一条 Hub 事件送达证据仍由 2.3 跟踪。

MySQL 8.4.13 通过通知队列回归和钉钉测试网关五项故障演练，覆盖重复事件、存储阻塞、静默连接及迟到帧、发送中断后人工补发、会话地址过期。两个 Hub 后端的 HTTP 验收及 MySQL 回归均启用 Go 竞态检测。

## 显式任务笔记回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断开 | 注入已提交、响应取消，调用方收到 `COMMIT_UNKNOWN`。重放同键返回初次回执。异参重放返回 `CONFLICT`。 |
| PostgreSQL 16.15 写入故障 | 向命令回执注入约束冲突，笔记和项目事件随事务回滚。正常请求重放保留原笔记。 |
| 跨库回执 | 从 SQLite 冻结备份切换到 PostgreSQL，再冻结、封存和激活 SQLite。SQLite 和 PostgreSQL 原生回执都可重放，项目共保留两条笔记事件。 |
| 启动审计 | SQL 039 保留 SQL 038 账本。删除回执类型约束后，审计拒绝启动。 |
| Rust SDK | HTTP 夹具核对原始 `request_id`、租约代次和笔记字段。 |

[验收入口与配置](../../../docs/mantis/verification.md#显式任务笔记回执与跨库往返)

## 任务检查点回执

| 验收 | 结果 |
| --- | --- |
| 已提交响应中断 | SQLite 注入提交后断连，返回 `COMMIT_UNKNOWN`。更晚的检查点保存后，重放仍返回原检查点和期限。 |
| 输入和租约 | 原键改动内容返回 `CONFLICT`。迁移后原租约可取回已提交回执，原租约发起新写入返回 `LEASE_LOST`。 |
| PostgreSQL 写入失败 | 在回执写入处注入失败，检查点、租约和项目事件保持在上次成功状态。 |
| 跨库历史 | SQLite 和 PostgreSQL 的检查点回执随 SQLite → PostgreSQL → SQLite 移动。重放后保留两个历史版本。 |
| 迁移审计 | SQL 040 保留 SQL 039 账本。将约束替换为 SQL 039 的原有类型后，审计拒绝启动。 |
| Rust SDK | HTTP 夹具核对请求 ID、租约代次和检查点内容。 |

[验收入口与记录](../../../docs/mantis/verification.md#任务检查点回执与跨库往返)

## 心跳与进度回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 返回 `COMMIT_UNKNOWN`。虚拟时钟跨过十分钟后重放，仍为原期限和一条进度笔记。异参复用同键返回 `CONFLICT`。 |
| 新心跳 | 使用新键，正常续租并在允许的窗口追加进度。省略键的旧调用保留原行为。 |
| PostgreSQL 写入失败 | 回执失败时，租约、在线状态和进度笔记保持在先前提交状态。 |
| 双向切换 | SQLite 和 PostgreSQL 的心跳回执在切换后均可读取。旧租约使用新键发起写入返回 `LEASE_LOST`。 |
| 规则提示 | MCP 重放使用原续租期限，返回当前规则模板错误。 |
| 迁移审计 | SQL 041 保留 SQL 040 账本，并拒绝缺少心跳回执类型的结构。 |
| Rust SDK | 本地 HTTP 夹具验证请求 ID、租约代次、进度和可选规则基线。 |

[验收入口](../../../docs/mantis/verification.md#显式心跳与进度回执)

## Agent 注册审批回执

| 验收 | 结果 |
| --- | --- |
| SQLite 审批后断连 | 返回 `COMMIT_UNKNOWN`，同键重放原结果。领取凭证后仍可取回原审批回执，申请保持已领取。 |
| PostgreSQL 回执失败 | 待审批状态与项目审批事件一并回滚。 |
| 跨库往返 | SQLite 批准和 PostgreSQL 拒绝回执都可从迁移后的 SQLite 继续重放。 |
| 异参和授权 | 同一键改动决定返回 `CONFLICT`。审批仍按项目 Owner 授权。 |
| 客户端 | SQLite 和 PostgreSQL 均在真实 Chromium 验证已批准后断线。两次请求使用同一标识。申请人领取凭证后，CLI 复用同一键仍返回原批准回执。 |

[验收入口](../../../docs/mantis/verification.md#agent-注册审批回执)

## Agent 注册申请提交回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 保存一次申请和项目事件。已消费的注册码配合原证明和原标识可取回原编号。 |
| 请求校验 | 错误证明和新申请键返回 `UNAUTHORIZED`。原证明配合原键更改名称返回 `CONFLICT`。 |
| 邀请到期 | 精确重放可读取原编号，新申请仍要符合注册码有效期。 |
| PostgreSQL 并发提交 | 同一请求的两个并发调用返回同一编号。回执失败时，待审批申请和注册码消费一起回滚。 |
| 跨库往返 | SQLite 和 PostgreSQL 的原编号随回执迁移，错误证明仍被拒绝。 |
| CLI 与审批 | 两种 Hub 后端在真实 Chromium 场景中通过 CLI 两次提交同一申请。编号一致，后续审批和领证正常。 |

[验收入口](../../../docs/mantis/verification.md#agent-注册申请提交回执)

## Agent 注册领证回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 返回 `COMMIT_UNKNOWN`，响应不带凭证。用原证明和请求 ID 重试，取回同一凭证与到期时间。项目事件只有一条 `registration_claimed`。 |
| 保密与恢复期限 | 持久回执为密文。错误证明返回 `UNAUTHORIZED`，更换请求 ID 返回 `CONFLICT`。登记到期后即使凭证仍能认证，领证恢复也会拒绝。 |
| PostgreSQL 回执写入故障 | Agent、登记状态和项目事件一并回滚。恢复正常后可使用新的请求 ID 成功领取。 |
| 跨库往返 | SQLite 和 PostgreSQL 签发的凭证均可在切回后的 SQLite 取回。撤销 Agent 后，同一领取请求返回 `CONFLICT`。 |
| CLI 与 Chromium | 两种后端均在 Chromium 审批，由 CLI 使用同一请求 ID 领证两次。凭证和到期时间一致。轮换宽限内，旧凭证可认证，原领证请求返回 `CONFLICT`。 |

[验收入口](../../../docs/mantis/verification.md#agent-注册领证回执)

## Agent 凭证续期回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 返回 `COMMIT_UNKNOWN`。将服务时钟拨快一小时后用同一请求重试，取回原到期时间与代次。项目只有一次续期事件。 |
| 输入与授权 | 同一键改变有效期返回 `CONFLICT`。Agent 尝试重放 Owner 的回执返回 `FORBIDDEN`。 |
| PostgreSQL 回执写入失败 | 原凭证到期时间与审计事件均保持原状。更换请求 ID 后可成功续期。 |
| 双向切换 | SQLite 生成的续期回执可在 PostgreSQL 重放。两种后端的原结果都可以在迁回 SQLite 后取回。 |
| 实际客户端 | Chromium 在两种后端提交后丢弃首次响应。再次确认使用同一个请求 ID，CLI 按同一键取回与首次响应一致的元数据。 |

[验收入口](../../../docs/mantis/verification.md#agent-凭证续期回执)

## Agent 凭证轮换回执

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 返回 `COMMIT_UNKNOWN`，响应不带 Token。同键重试返回首次签发的 Token、代次和日期。只写一条轮换事件。 |
| 恢复条件 | 改变输入参数或 Owner 凭证、再次轮换、撤销或到期均使原回执返回 `CONFLICT`。即使旧凭证在宽限期仍可认证，旧回执也无法取回它。 |
| PostgreSQL 回执写入故障 | 原凭证到期时间与状态保持，未新增代次和审计事件。 |
| 双向切换 | 两端生成的加密回执都能在迁回 SQLite 后重放。撤销迁回的 Agent 后无法再次取回 Token。 |
| Chromium 与 CLI | 在两种后端提交后丢弃管理页面的响应。页面复用请求 ID，CLI 取回同一 Token、代次及到期时间。再次轮换后，CLI 以旧请求重试得到 `CONFLICT`。 |

[验收入口](../../../docs/mantis/verification.md#agent-凭证轮换回执)

## 文档上传回执

2026-12-02。SQLite 3.51.2 SQL 053 与 PostgreSQL 16.15 SQL 041 使用同一 Hub 构建 `3704c250a68675a81fd028c3d43ac192f7ad71d7cdc02a09d124364fc1a9e9e6`。复用现有回执表，无新增 SQL 迁移。

| 验收 | 结果 |
| --- | --- |
| SQLite 提交后断线 | 真实 SQLite 驱动先提交，再向调用方返回连接错误。Hub 返回 `COMMIT_UNKNOWN`。同键重试读回版本 1，数据库保留一个版本、一条事件和一个回执。回执没有正文或 Base64 内容。 |
| 双实例写入 | 两个 Hub 用相同请求 ID 并发上传得到同一回执。新请求推进到版本 2，旧请求仍返回版本 1。同键异参返回 `CONFLICT`。只读或撤销身份无法重放，接力前的任务租约返回 `LEASE_LOST`。两库各通过 6 组合同，失败与跳过均为 0。 |
| PostgreSQL 失败回滚 | 在回执 INSERT 注入 `23514`。文档、事件和回执计数保持为零。删除故障夹具后，原请求成功写入版本 1。 |
| 双向切换 | 四个 SQLite 原回执在 PostgreSQL 激活后重放。再加三个 PostgreSQL 原生回执，迁回 SQLite 后通过 REST 重放全部七个。用 MCP 重放原生版本，异参 REST 重放被拒。 |
| Rust SDK | `put_document_with_request_id` 的 HTTP 测试核对请求 ID、租约凭证和文档参数。原 `put_document` 入口仍可使用。 |

Go 全量回归、构建、vet 和 lint 通过。SQLite 断线用例通过竞态检查，PostgreSQL 真库脚本包含带竞态检查的存储集成套件。Rust SDK 的 16 项默认测试、检查、lint 和格式校验通过。需要完整 Runner 环境的 Rust 集成测试仍保留独立入口。GitHub 工作流现要求至少 6 项通过，托管执行仍待验证。

## 记忆写入回执

2026-12-02。SQLite 3.51.2 SQL 053 与 PostgreSQL 16.15 SQL 041 使用同一 Hub 构建 `c138e7f6908c16850eaae477efe105f3e62498e684f0daafe2ed85d6a2fc692b`。两库共用现有命令回执表，无新增迁移。

| 验收项 | 结果 |
| --- | --- |
| SQLite 提交后断线 | 真实驱动完成提交后模拟连接终止。Hub 返回 `COMMIT_UNKNOWN`。重试读回原版本，数据库只有一条记忆修订、一条检索变更和一条回执。持久回执只有元数据。 |
| 两库双 Hub | 同键并发提交返回同一版本。后续写入不改变原回执。同键异参返回 `CONFLICT`，只读身份或已撤销凭证被拒，任务接力前的租约返回 `LEASE_LOST`。 |
| 删除边界 | 原版本删除后，重放返回 `NOT_FOUND`。同一记忆重建为更新版本，原版本仍不能通过旧回执访问。 |
| PostgreSQL 原子回滚 | 在回执 INSERT 注入 `23514`。记忆修订、事件、搜索 outbox 和回执计数保持原值。撤掉夹具再重试，写入版本 1。 |
| 双向切换 | SQLite 原生回执在 PostgreSQL 重放，PostgreSQL 原生回执与源回执随反向迁移进入 SQLite。复验 REST、MCP 原请求重放及异参冲突。 |
| Rust SDK | 新方法 `save_memory_with_request_id` 的 HTTP 测试核对请求 ID、版本条件和租约凭证。17 项默认测试通过，原生与 Wasm 编译检查通过。 |

两个引擎分别在本地双 Hub 环境通过 7 组存储合同。失败和跳过均为 0。Go 全量测试、记忆相关竞态测试、构建、vet、lint、Rust 格式检查和 OpenSpec 严格校验通过。GitHub 托管执行仍待验证。

## 独立 Agent 凭证签发回执

2026-12-03。独立签发可通过 REST、Streamable HTTP 和 stdio MCP、CLI、管理台及 Rust 和 TypeScript SDK 传递稳定 `request_id`。SQLite 3.51.2 SQL 053 和 PostgreSQL 16.15 SQL 044 复用现有回执表。

| 场景 | 结果 |
| --- | --- |
| SQLite 提交应答丢失 | 真实事务提交后由驱动夹具断开。首次请求返回 `COMMIT_UNKNOWN`，原请求取回原 Token、ID、代次和有效期。数据库仅有一枚独立凭证、一条事件和一条密文回执。虚拟时钟到期后拒绝恢复。 |
| 真实双实例 | REST 与 stdio MCP 并发同一请求得到同一凭证，CLI 重放同一结果。将目标改到 Agent 的另一个合法项目返回 `CONFLICT`。目录和审计不含凭证，撤销后无法取回。 |
| PostgreSQL 原子回滚 | 注入回执写入失败，已写的凭证和审计事件均回滚。随后可正常签发并按原请求取回。 |
| 双向切换 | SQLite 签发回执在 PostgreSQL 正式激活后可重放。两份源和原生回执随反向切换进入 SQLite，重复请求取回原凭证。返回后的单独撤销使原回执无法恢复凭证。 |
| ScyllaDB 源投影 | 模拟源丢失 CAS 应答后用同键恢复同一凭证。PostgreSQL 真库激活后可取回同一原凭证。原主项目中签发的独立凭证仍标记独立，单独撤销后重试被拒。真实 ScyllaDB 集群另行验收。 |
| SDK 与管理台 | Rust 和 TypeScript 的普通与资源限定签发方法均传递原请求 ID。SQLite 和 PostgreSQL 的 Chromium 用例在库已完成提交后阻断第一份 HTTP 响应，管理台重试使用原请求并显示原凭证。 |

两库双进程存储合同各通过 7 项，0 失败、0 跳过，均通过 CI 报告校验。SQLite 构建摘要为 `7d3dc719b2adef8ad09dd2a684049540240a1071b7359f0d72d669f3543a311a`，PostgreSQL 构建摘要为 `956180408a727f299df10863dd356cfe6baef62976d7c078fd909bf3b801d7ff`。Go 普通测试、签发断连竞态测试、构建、vet 和 lint 通过。Rust 18 项库测试、Clippy 和 Wasm 检查通过。TypeScript 10 项测试与应用构建通过，独立的执行平台在线合同按环境变量启用。

## MongoDB 拓扑探测与开发夹具

2026-12-02。`mantis-hub db-probe -driver mongodb` 接入 Go Driver v2.5.0。代码校验主节点拓扑，再以 `snapshot` 读关注级别和 `majority` 提交选项执行只读事务。诊断入口不执行迁移。实际连接及写入能力仍按第 6 节最后一批验收。 [MongoDB 事务](https://www.mongodb.com/docs/drivers/go/current/crud/transactions/)

| 离线验收 | 结果 |
| --- | --- |
| 拓扑 | 验证真实 BSON 字段解码。接受带逻辑会话的单成员主节点，拒绝独立节点、错误副本集、非主节点、分片路由及缺少会话。区分报告的数据成员和仲裁成员。 |
| 连接与安全 | 非环回明文、关闭证书校验、直连和负载均衡模式被拒。环回发现不能转向非环回地址。本机无响应 TCP 夹具验证请求截止时间和诊断脱敏。 |
| 驱动命令 | Go Driver 的模拟部署观察到应用库 `find` 和 `commitTransaction`。核对快照读取、`majority` 提交选项及无写入命令。 |
| 夹具配置 | `dev` 提供一个成员。`election` 提供同容器三个成员及降级换主脚本。通过 Bash 语法和 Compose 配置检查。真实启动、选举以及多主机 TLS 故障域仍待验证。 |
| 已支持后端回归 | Mantis Go 全量测试、构建、vet、lint 和探测相关竞态测试通过。同一新构建通过 SQLite 7 组双 Hub 存储合同。 |

使用 [MongoDB 夹具说明](../../../mantis/deploy/mongodb/README.md) 复测开发拓扑。团队后端的启用由写入合同、迁移账本及生产拓扑验收共同决定。

## MongoDB 任务提交与项目事件

2026-12-02。MongoDB Go `Store` 已实现显式集合准备、Owner 初始化、项目创建、Agent 签发和停用、批量建单及项目事件分页。现阶段从原生适配器调用，Mantis 的 MongoDB 业务服务接线和真实发布门禁仍待完成。

| 离线验证 | 结果 |
| --- | --- |
| 批量建单 | Go Driver 模拟部署观察到凭证、身份、项目的写入边界，以及任务、依赖、事件、分条回执和回执头共用一个事务编号。核对了 `snapshot` 读取和 `majority` 提交。 |
| 请求重放 | 同键同摘要返回原模型。异参冲突。重放不向任务、依赖、业务事件和游标追加写入。 |
| 故障分类 | 模拟回执写入失败时观察到 `abortTransaction`，调用方无任务结果。模拟未知提交时返回 `COMMIT_UNKNOWN`，可用同键再次对账。 |
| 身份与分页 | 阻止停用身份重放请求。验证撤销和任务写入定位到同一身份记录。事件读取按租户、项目、游标排序和限制条数。 |
| 已支持后端 | SQLite 新构建通过 7 组双 Hub 合同。Go 全量测试、MongoDB 模拟测试的竞态检查、构建、vet、lint、OpenSpec 严格校验通过。 |

此记录来自 BSON 驱动模拟。副本集真实事务可见性、并发授权撤销、索引建库、重试及容量在最终阶段验收。 [MongoDB Go 事务](https://www.mongodb.com/docs/drivers/go/current/crud/transactions/)

## MongoDB 领单与租约回收

2026-12-03。MongoDB 原生适配器接通 `storage.TaskClaims`。证据来自 Go Driver 模拟部署的命令监视与指定响应。

| 场景 | 结果 |
| --- | --- |
| 指定领单 | 获得凭证、Agent、项目授权和项目写入栅栏，使用主节点时间分配 30 分钟租约。只读角色及获取项目栅栏后已过期的凭证均被拒。 |
| 队列领单 | 候选查询按项目和标签过滤，按优先级、重试与创建顺序排序。依赖未满足时跳过候选。 |
| 到期接力 | 在同一事务回收原租约并颁发下一代。退出旧租约时清除摘要，达到尝试上限后置为阻塞。 |
| 原子提交 | 租约、项目游标、事件与加密回执使用同一事务，观测到 `snapshot` 和 `majority`。模拟提交应答丢失返回 `COMMIT_UNKNOWN`，不返回未确认租约。 |
| 重放 | 同键重放尚有效的原租约或原空结果。异参返回 `CONFLICT`，租约代次已变更返回 `LEASE_LOST`。 |

MongoDB 包通过 Go 竞态测试，Mantis 模块全量普通测试、构建、vet、lint 和 OpenSpec 严格校验均通过。同一构建的 SQLite 3.51.2、SQL 053 双进程存储合同 7 通过、0 失败、0 跳过。MongoDB 业务服务接入、领单候选索引、审核，以及真实副本集互斥和切主验收仍按第 6 节跟踪。

## MongoDB 续租与恢复票据

2026-12-03。MongoDB 原生适配器新增普通续租、带请求键的续租和同 Agent 票据恢复。以下证据来自 Go Driver 模拟部署和命令监视。

| 场景 | 结果 |
| --- | --- |
| 续租与进度 | 提高租约期限并保持原代次。保留已更晚的期限。近期已有同 Agent 进度时不重复记录。活动、期限、适用的进度事件和回执共享事务。 |
| 重放与撤权 | 同键返回原期限和进度。异参返回 `CONFLICT`。撤权的身份无法读回执，旧代次请求不能续租。 |
| 事务故障 | 注入回执写入失败后观察到中止事务。模拟续租或票据消费的提交应答丢失，返回 `COMMIT_UNKNOWN`，调用方没有未确认结果。 |
| 发放票据 | 绑定当前持有人、租约及项目授权代次。票据有效期受两分钟、原租约和签发凭证的最短期限约束。 |
| 同 Agent 恢复 | 轮换租约凭证，代次只推进一次，尝试次数保持。重试验证所存脱敏回执和当前租约。授权代次变更或票据超期时返回 `LEASE_LOST`。 |

Go 全量普通测试、MongoDB 包竞态测试、构建、vet、lint 和 OpenSpec 严格校验通过。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。启动服务入口、审核、真实副本集的并发恢复与切主演练继续由第 6 节跟踪。

## MongoDB 交接与续领

2026-12-03。MongoDB 原生适配器实现 `TaskLeases` 全部方法。以下交接证据来自 Go Driver 模拟部署及 BSON 命令监视。

| 场景 | 结果 |
| --- | --- |
| 提交待审 | 在一个事务内发布待审状态和提交修订、保存检查点和交接笔记、追加事件、移除任务租约摘要和恢复票据。提交来源保留 Agent 与凭证摘要。 |
| 续领应答未知 | 驱动观测到原交接先提交，续领随后启动独立事务。续领应答丢失返回 `COMMIT_UNKNOWN`，不返回未确认凭证。 |
| 重放与补做 | 从两种实际写入命令捕获原 BSON 回执。补做未开始的续领，或重放已提交的续领，两者都保留同一交接结果。 |
| 续领已失效 | 当续领租约代次已变化时，保留原交接结果并返回 `NextLeaseLost`，不返回旧凭证。 |
| 权限与失败 | 仅允许某任务交接的凭证不能开启队列续领或保存检查点。模拟回执写入失败后观察到中止事务。 |

Go 全量普通测试、MongoDB 包竞态测试、构建、vet、lint 和 OpenSpec 严格校验通过。SQLite 3.51.2、SQL 053 双进程存储合同 7 通过、0 失败、0 跳过。真实副本集上的并发交接、Hub 服务接入及审核决定与 `tasks.md` 回写继续按第 6 节验收。

## MongoDB 检查点与目录升级

2026-12-03。驱动模拟核对原生检查点和 BSON 迁移 002。迁移 002 清单 SHA-256 为 `f1fe3eb9793d1beffc86679ab8601d5eb210e03a3207b989f6556581b06e4605`。

| 场景 | 结果 |
| --- | --- |
| 追加版本 | 当前持有人保存版本 3。不可变历史、任务最新版本、同代次续租、活动、事件和回执共享事务。 |
| 故障与重放 | 同键返回原版本。异参、旧租约代次被拒。回执失败使事务中止，未知提交不返回未确认的版本。 |
| 查询与隔离 | 只读 Agent 可查本项目最新检查点和历史摘要。分页使用排除式版本游标。跨项目访问和缺失的历史版本均被拒绝。 |
| 升级中断 | 从 001 已确认、002 已准备状态继续。保留 001 校验和与集合校验器。补建历史集合、四组索引并确认 002。 |
| 账本与重复启动 | 拒绝跳号和前一版尚未确认的后续版本。再次升级只读取账本、集合和索引。 |

Go 全量普通测试、MongoDB 包竞态测试、构建、vet、lint 和 OpenSpec 严格校验通过。SQLite 3.51.2、SQL 053 双进程存储合同 7 通过、0 失败、0 跳过。真实 MongoDB 副本集迁移、候选索引的查询计划及 Hub 服务验收仍按第 6 节跟踪。

## MongoDB 审核与回写登记

2026-12-03。MongoDB 原生适配器实现单项与批量审核。证据来自 Go Driver 模拟部署及 BSON 命令监视。

| 验收项 | 结果 |
| --- | --- |
| 审核角色与修订 | 提交人自审被拒。批量审核逐项提交，有效修订可批准，已过期修订单独返回冲突。 |
| 批准与待回写 | 任务状态、审核记录、项目事件、待回写项和审核回执同事务发布。待回写项包含租户、项目、change、任务键和审核修订。 |
| 打回接力 | 原提交 Agent 保留 60 分钟优先领取窗口。具体任务凭证有效才保留优先权。进行中或待审的下游收到依赖提示，原租约保留。 |
| 审核对账 | 原请求重放原结果，异参返回冲突。回执写失败时中止事务。提交应答未知返回 `COMMIT_UNKNOWN`，允许凭原请求 ID 对账。 |
| BSON 003 升级 | 002 已确认、003 已准备时可续跑。旧版校验和不变，003 仅创建待回写集合及所需索引。重复升级只读审计。003 摘要为 `4a317932cc026ac02ace12e63ce7e71e213f5d83899f9f56a096b4efd6903672`。 |
| 已支持后端回归 | 同一构建的 SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建摘要为 `3c71c6b7dc5b77bace3f2f895b61f094090a2d97e734b9a70b53ff15fc342a7b`。第 6 节继续跟踪 MongoDB 待回写清单、实际写入 `tasks.md` 后的确认、Hub 服务接入和真实副本集验收。

## MongoDB 清单导入与回写确认

2026-12-03。MongoDB 原生适配器新增项目仓库绑定、OpenSpec 清单导入、待回写查询、冲突与确认回执。数据库命令使用 Go Driver 模拟部署，文件测试使用真实临时工作区。

| 验收项 | 结果 |
| --- | --- |
| 仓库与导入 | 相同仓库坐标返回已有 ID。清单将源文件摘要、任务指纹、顺序和依赖写入同一项目事务。相同条目重导保持状态，修改任务文字或遗漏已导入条目时整批拒绝。 |
| 工作区回写 | 测试从 `tasks.md` 导入两项顺序任务。批准第一项后，工作区工具只修改第一项的勾选标记，保留第二项及 CRLF 换行。确认回执的 SHA-256 与实际写入文件一致。 |
| 错误与恢复 | 来源摘要过期或批次中任一批准修订不匹配时，在更新任务前中止。冲突保留待办。成功确认同事务更新任务、发布事件、删除待办并保存回执。原确认 ID 支持跨有效 Owner 凭证重放，异参返回冲突。 |
| BSON 004 升级 | 从 003 已确认、004 已准备状态续跑，保留 001 至 003 的原校验和，创建仓库集合与索引。重复升级只读审计。004 摘要为 `d032f850d84d6fc4decb1813cde698323e2f2ac52c28a91ff375747705bbf31a`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建 SHA-256 为 `7a6bfac6ab916814938461d1aa25b1a7fa3c19707f0402360c5ffc5f2f231f95`。MongoDB 的 Hub 服务接入、真实副本集、并发写入与切主仍按第 6 节验收。

## MongoDB 运行时身份与任务查询

2026-12-03。MongoDB 原生适配器新增传输认证、项目可见范围、任务和恢复视图、项目快照与 Agent 状态。数据库命令使用 Go Driver 模拟部署。

| 验收项 | 结果 |
| --- | --- |
| 凭证与授权 | 传输认证核对租户、凭证频道、Agent 和有效项目授权。业务查询写入与撤权共用的授权栅栏。只有单任务权限的凭证可读授权任务，无法读取另一任务或整个项目快照。 |
| 项目与事件 | 工作凭证的项目查询限定在当前授权项目。任务概要、当前依赖和事件游标在同一快照读取。模拟缺失依赖时整份快照失败。项目事件页校验租户、项目和游标顺序。 |
| 任务恢复 | 恢复视图按主节点 `$$NOW` 核对当前持有者和租约有效性，限制返回的备注数。身份报告返回有效租约引用及最近打回意见。更新机器和模型元数据时保留原心跳。 |
| Agent 状态 | 按授权快照读取身份、有效凭证和任务租约，区分执行中、在线、离线及停用。 |
| BSON 005 升级 | 模拟从 004 已确认、005 已准备续跑。旧校验和保留，005 安装四组查询索引，重复执行为只读审计。005 SHA-256 为 `331f05767afb826338a4f6b3de0a5277aa658232562bb5fa9c6c562bac7b481c`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建 SHA-256 为 `6f844b2e14071e7ea42ed522f3c24b5396d0ebd1d8218c94d02c7656e47fbe8a`。MongoDB 完整凭证生命周期、Hub 服务接入、真实副本集、并发撤权和事件订阅仍待相应验收。

## MongoDB 凭证生命周期与项目撤权

2026-12-03。MongoDB 原生适配器接入独立凭证、主凭证、Agent 停用和项目授权变更。数据库命令使用 Go Driver 模拟部署。

| 验收项 | 结果 |
| --- | --- |
| 独立签发与对账 | 授权记录保存凭证摘要。签发、项目事件和加密回执同事务。原请求重放复核原凭证、有效期和授权代次，异参及已撤凭证返回冲突。未知提交只返回对账提示。 |
| 主凭证轮换与续期 | 轮换最多保留一枚有效前代，宽限期受原到期时间限制。有效原请求重放同一凭证。续期只延长有效期并返回原续期元数据。 |
| 单凭证及整 Agent 撤销 | 单凭证撤回按身份和凭证 ID 精确匹配，重复撤销不重复发布事件。停用 Agent 同时撤回各项目凭证，推进项目授权代次以失效旧恢复票据。 |
| 项目撤权与重新授权 | 项目授权更新核对版本。撤权原子推进对应代次并撤回该项目凭证。重新授权后旧代次仍失效，主项目凭证仍可认证。 |
| BSON 006 升级 | 从 005 已确认、006 已准备状态续跑。保留旧版校验和，安装三组索引并支持重复审计。遗留首枚凭证兼容读取为代次 1。006 SHA-256 为 `7ef17ce35bbb8c0c579045e48a30ea6bc1b559fe24854fabaca8f5ac5451ec46`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建 SHA-256 为 `f5631d74c7c389e2f8a6a4c611532a2553cc72ade1e2a650dccd1cd7b63b7e32`。MongoDB Hub 服务接入、真实副本集上的并发撤权、迁移和订阅终止仍按第 6 节验收。

## MongoDB 任务操作与依赖覆盖

2026-12-03。MongoDB 原生适配器新增显式释放、备注、版本化任务编辑、依赖变更及队列重排。MongoDB 侧使用 Go Driver 模拟部署。

| 验收项 | 结果 |
| --- | --- |
| 释放与原回执 | 清除当期租约摘要和恢复票据，保留检查点，任务回到待办。原因、事件与回执同事务。重放先检查当前权限，再返回原结果，未读取或更新后继租约。旧代次释放被拒绝。 |
| 备注与续租 | 正在执行的 Agent 备注核对活动租约。在同一事务续租、更新活动并记录备注、事件及回执。过期租约被拒绝，提交应答丢失时返回 `COMMIT_UNKNOWN`。 |
| 任务编辑与排队 | 元数据编辑拒绝过期版本和未经支持的手动状态。重排核对待移动项和锚点版本，批量更新移动范围内的复合位置及版本。 |
| 依赖与重导 | 递归循环检查限定有效边及租户、项目。停用 OpenSpec 依赖保留来源记录。重导使用来源记录校验声明，返回的有效依赖继续排除该覆盖。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建 SHA-256 为 `cc1f0a1a9ebea9b2d83ba8b4c27e5c275f2a5474870f2116f13394532e118b28`。MongoDB 外部 Runner 占用保护、Hub 服务接入及真实副本集上的并发验收仍按第 6 节跟踪。本轮沿用 BSON 006。

## MongoDB Runner 派发与占用保护

2026-12-03。MongoDB 原生适配器接入手动 Runner 派发、持久出站队列、结果核对与 Owner 控制。MongoDB 命令使用 Go Driver 模拟部署。

| 验收项 | 结果 |
| --- | --- |
| 手动派发 | 启用绑定固定版本，陈旧版本被拒。新租约、尝试占用、派发键和出站工作同事务发布。原请求重用派发键，未知提交不暴露未确认的派发。 |
| 出站执行权 | Worker 用短租约处理派发，同一活动租约不可重复领取。开始前核对凭证、原任务尝试、租约代次和取消状态。旧出站 Worker 无权开始。 |
| 执行与迟到结果 | 已验证且仍授权的成功结果将原任务送入审核，写入提交来源、证据并清除占用。Run ID 不匹配拒绝。撤权后的迟到结果保留证据与占用，需 Owner 核对后释放。 |
| 占用与控制 | 普通领单、回收和 Owner 强制释放不能越过未解决占用。取消意图阻止开始。释放及重试核对派发键、状态、运行及任务尝试，重试拒绝新租约代次。 |
| BSON 007 升级 | 从 006 已确认、007 已准备状态续跑。保留旧校验和，安装绑定和派发集合与索引，重复升级只读核对。007 SHA-256 为 `e05946152f7c521fa9b1e586d682fedac2969264c80f68dba5b8e1a7db7bd6e3`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、Hub 构建、vet 和 golangci-lint 通过。SQLite 回归构建 SHA-256 为 `82f69a9dfcf278cc5da61999a1751a7a0707967b1b9d3076cca5db9f400c1153`。后续自动派发见下节。

## MongoDB Runner 自动派发与策略核对

2026-12-03。验收使用 MongoDB Go Driver 模拟部署。回归测试先复现有效策略和绑定下确认启动仍返回 `false`，实现后正确放行。

| 验收项 | 结果 |
| --- | --- |
| 候选发现 | 按租户、平台与项目游标扫描，跳过绑定版本已变的项目，返回具有有效写授权的候选。 |
| 自动预占 | 同事务保存租约、任务占用、派发键、目标及策略版本。已有待处理派发或已撤回凭证时跳过。 |
| 启动保护 | 当前策略和绑定可启动。绑定版本变更拦截旧工作。停用策略递增版本，停用和项目事件在同一事务提交。 |
| BSON 008 升级 | 从 007 已确认、008 已准备状态续跑，新增候选和待处理查询索引，保留旧版本审计。008 SHA-256 为 `2d325868d51697cecf708871a237a6b6a3916ae2348ee7f9e2a4df596ac87701`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint 和格式检查通过。SQLite 回归构建 SHA-256 为 `2e452c5714859fb3ead89440b22b0c3f8bffb1cbdbe822a58b7441a56d35e8f3`。Hub 服务接入、接真实 Runner 和副本集上的并发与恢复仍由第 6 节跟踪。

## MongoDB 仓库分支清单与权限

2026-12-03。MongoDB 原生适配器接入完整分支观测与仓库级授权。使用 Go Driver 模拟部署。实现前，分支发布、受限读取和权限替换的测试分别在未实现入口触发运行时失败。实现后覆盖以下场景。

| 验收项 | 结果 |
| --- | --- |
| 分支观测 | 首次观测按名称排序后完整提交。新版本同时替换默认分支、删除旧分支并更新提交头。旧观测返回 `VERSION_CONFLICT`。 |
| 受限读取 | Agent 只读取获准的分支与提交头。权限调整后再次读取，未获准的分支和默认分支均被隐藏。 |
| 权限发布 | Owner 读写完整策略。跨项目授权被拒。策略版本、授权集合和项目事件同事务。 |
| BSON 009 升级 | 从 008 已确认、009 已准备状态续跑。新增分支清单和分支权限集合，保留 001 至 008 校验和。009 SHA-256 为 `45caf74176b2b5db3a65819cfbdb56e372031b0e174f2388a9890d32ed526079`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、变更存储包 errcheck 及格式检查通过。SQLite 回归构建 SHA-256 为 `3ac22628b76b1132611af860b316e12f5a7a0141907fe6da66e98f0d7dcffcc1`。后续图谱发布和读权限见下节。

## MongoDB 图谱发布与读取授权

2026-12-03。MongoDB 使用 Go Driver 模拟部署。密文通过本地真实文件写入与回读。编码前的测试复现构建、发布和历史查询入口缺失，以及新密钥登记先于旧密钥核对。

| 验收项 | 结果 |
| --- | --- |
| 构建目标 | 初次准备固定分支提交和索引配置，构建与分支期望指针同事务。预期提交过期时返回 `VERSION_CONFLICT`。清单删除分支时同事务删除指针。 |
| 历史图谱 | 已推进分支后，迟到的有效构建记录为历史快照。真实本地对象为密文，校验摘要与数据库快照一致。 |
| 默认分支 | 新提交正在索引时，返回观测头和旧的可用快照，并明确标记快照过期。 |
| 历史授权 | 精确提交只返回由当前授权源分支发布的快照。读取密文、解密和校验后再次核对授权，撤权时返回空内容。 |
| 密钥核对 | 已登记的旧密钥缺失时拒绝登记新密钥，避免实例只持有局部密钥后继续写入。 |
| BSON 010 升级 | 模拟从 009 已确认、010 已准备状态续跑并复核结构，保留前九版校验和。010 SHA-256 为 `bce35d06be368007308675ac3ca577d6156f60dc4cf0f5ca21c6cdad8e291d27`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、MongoDB 包 errcheck 和格式检查通过。SQLite 回归构建 SHA-256 为 `2dc00e2b3d8ed14cf71ead5e31e4e84052056ba4f2f020366d4de7f5616f31db`。Hub 的 MongoDB 启动入口、孤立对象回收、真实副本集和共享卷验收继续由第 6 节跟踪。

## MongoDB Agent 邀请与注册审批

2026-12-03。MongoDB 使用 Go Driver 模拟部署。编码前的测试分别触发提交、审批、领取和到期入口的运行时失败。实现后复验以下场景。

| 验收项 | 结果 |
| --- | --- |
| 直接邀请 | 仅保存项目、邀请摘要、流程和期限。直接激活在同一事务消费邀请并创建 Agent、项目授权和凭证。 |
| 提交与审批 | 同一证明和请求键取回原注册编号。错误证明被拒。Owner 审批同键重放原结果，变更决策被拒。收件箱优先显示待审记录，仅 Owner 可读。 |
| 凭证领取 | Agent、授权、凭证摘要、注册状态、事件和加密回执同事务。提交结果未知时返回 `COMMIT_UNKNOWN` 且不返回凭证。原请求核对有效期和当前授权后可恢复原凭证。轮换后拦截宽限期内的前代。 |
| 到期处理 | 选取单个项目，在项目事务内重新核对期限和状态，每批最多 64 项。到期状态与连续事件游标一起提交。 |
| BSON 011 升级 | 模拟从 010 已确认、011 已准备状态续跑。安装邀请、注册目录及索引，保留前十版校验和。011 SHA-256 为 `dcfde3a5965bf4b4097ec38f7497dfa3de727952dfa46124656859b5513d717b`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、变更存储包 errcheck 和格式检查通过。SQLite 回归构建 SHA-256 为 `08b8b5e698e101ef3fbb758e4b5631ae5b1cb1ffcbd3de627ff2b274f6a9f84b`。MongoDB Hub 启动及真实副本集验收继续由第 6 节跟踪。

## MongoDB OpenSpec 分段暂存与预览

2026-12-03。MongoDB 适配器通过 Go Driver 模拟部署复验分段暂存、预览和历史。编码前针对暂存登记、分段预览和历史查询的测试均触发未实现入口失败。

| 验收项 | 结果 |
| --- | --- |
| 暂存与续传 | 清单与当前版本确定稳定暂存 ID。相同输入重传复用 ID。上传逐文件校验声明路径、长度及 SHA-256。清单和正文均为密文。 |
| 预览与过期 | 缺文件、错误摘要和过期计划版本均被拒。预览复用实际任务导入的既有任务与依赖校验，预览写入不修改任务和计划。旧版单清单导入会推进当前计划版本。 |
| 预览重放 | 内联和分段复用同一个预览。已确认预览、链接和临时分块删除同事务发布。重放从保存的加密结果返回，不需要旧上传分块。 |
| 分块与历史 | 多分块结果使用有序坐标绑定加密，交换分块会被拒。Owner 历史接口只读取作用域内的元数据。 |
| BSON 012 升级 | 模拟从 011 已确认、012 已准备状态续跑，增加计划暂存、预览、分块及密钥账本，保留前十一版校验和。012 SHA-256 为 `0223e4470b038fd86740fdbefc8f3164de51ee48385773e4547655333f010ab4`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、变更存储包 errcheck 和格式检查通过。SQLite 回归构建 SHA-256 为 `5c04ed908e53522ba55990787e9ce7562ef072df3e45c122b26167b1d6effcc2`。显式应用、版本化文档、冲突处理、MongoDB Hub 启动和真实副本集验收继续由第 6 节跟踪。

## MongoDB OpenSpec 显式应用与文档版本

2026-12-03。MongoDB 适配器通过 Go Driver 模拟部署复验。编码前，应用原子性和持租约写文档的用例分别在未实现入口触发失败。

| 验收项 | 结果 |
| --- | --- |
| 显式应用 | 同一事务更新任务、计划版本和事件，并保存文档修订及加密回执。过期预览在读取源文件前被拒绝。 |
| 中止及重放 | 注入文档插入失败会触发事务中止，客户端读不到未提交结果。已发布的同参请求从加密回执返回原任务和文档版本，无须读取当前计划。 |
| 文档正文与权限 | 持租约的 Agent 写入文档时同时续租并生成事件和元数据回执。失效租约无法查找原回执。精确读核对作用域及版本后解密正文。列表由驱动模拟核对最新修订排序和仅元数据投影。 |
| BSON 013 升级 | 驱动模拟从 012 已确认、013 已准备状态续跑，新增加密文档修订集合和索引。保留前十二版校验和。013 SHA-256 为 `52cd02975f385f161c787f6a79d42c8454df973b157625c2ea3a330dd623e313`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 的同机双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。SQLite 回归构建 SHA-256 为 `ddb288f1239317dc8e5883dace114b69a353ffd4ff374b1447bda24271c41cc3`。计划冲突适配器见下节。MongoDB Hub 启动及真实副本集验收继续在第 6 节跟踪。

## MongoDB OpenSpec 计划冲突队列

2026-12-03。编码前，`TestMongoPlanConflictReopensWithoutExposingContent` 在未实现的登记入口运行时报错 `panic: not implemented`。实现后用 Go Driver 模拟部署复验。

| 验收项 | 结果 |
| --- | --- |
| 加密登记 | 数据库命令包含作用域、错误码与密文诊断。同一冲突 ID 更新最近出现时间并清除旧审阅状态，保留原密文。 |
| 待审查询 | 当前 Owner 可按变更读取待审队列并解密原诊断。查询按最近出现时间和 ID 降序，最多读取 100 项。Agent 无法查询队列。跨项目、密钥缺失、密钥标签不符或密文篡改会中止查询。 |
| 审阅 | 事务更新按租户、项目、变更和冲突 ID 定位。更新表达式保留首次审阅者和时间，无权调用被拒，缺少目标返回 `NOT_FOUND`。 |
| BSON 014 升级 | 模拟从 013 已确认、014 已准备状态续跑，安装冲突集合和待审索引，保留前十三版校验和。014 SHA-256 为 `5d9751069fe377a51b1369e3884133f3c0d692c87fc470ad7b145ab14df2a332`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。冲突实现文件的 Go 语句覆盖率为 98.5%（65/66）。SQLite 回归构建 SHA-256 为 `bfd917e06dfa203aa30abb58f7b69e5e9d539db1722b1d38eb3cd75a9381461c`。MongoDB 的在线 HTTP、MCP 和真实副本集验收仍在第 6 节跟踪。

## MongoDB 加密记忆版本与软删除

2026-12-03。实现前，任务记忆写入和软删除合同用例分别在未实现入口运行失败。实现后在 Go Driver 模拟部署中复验。

| 验收项 | 结果 |
| --- | --- |
| 写入原子性 | 任务记忆的加密修订、头、续租、项目事件和元数据回执使用同一事务。正文和租约令牌未进入回执。写入或回执失败中止提交，未知提交仅返回 `COMMIT_UNKNOWN`。 |
| 重放和重复内容 | 重新验证任务租约后，同请求返回仍可见的原修订。新请求提交相同内容复用当前版本。失效租约在回执读取前被拦截。 |
| 作用域和历史 | 最新、精确版本及同键历史从当前记忆头读取。Agent 私有记忆和文件备份的未授权读取在读头前被拦截。历史只访问未被软删除的版本，返回最多 100 条匹配结果。跨项目、密钥缺失或密文元数据篡改不会返回正文。 |
| 软删除和重建 | Owner 或当前作者可按预期版本设置软删除上界。Agent 处理任务记忆还须持对应租约代次。失效代次和过时版本被拒；同键重放返回原删除回执。重建要求明确当前版本，递增版本并保留删除上界。旧版本和写入回执无法再读取其正文。 |
| BSON 015 升级 | 模拟从 014 已确认、015 已准备状态续跑。新增两个集合、作用域唯一索引和历史范围索引，保留前十四版校验和。015 SHA-256 为 `e0fef9b3cbf9965bf54e48098a3882fb0518a2bb724807d4cb80f47675068a9a`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。新记忆存储文件的 Go 语句覆盖率为 91.1%（216/237）。SQLite 回归构建 SHA-256 为 `bc762b3d52f5809cc4eb36ffe9968974cad79321f9698b7499750ef701256705`。跨键目录和检索索引见下节。文件同步、保留清理、上线接入及 MongoDB 真库验收继续由第 6 节跟踪。

## MongoDB 记忆目录与检索

2026-12-03。编码前，跨键目录和检索重建合同分别在未实现入口运行失败。实现后在 Go Driver 模拟部署中复验。

| 验收项 | 结果 |
| --- | --- |
| 稳定分页 | 查询按更新时间及任务、作用域、所有者和键继续。每项只读可见头指向的精确版本。跨 Agent 候选、已删除头及和修订时间不符的头被拦截。 |
| 回调和授权 | 当前权限在同一快照中检查。Agent 请求备份目录被拒。回调自身的错误保留，临时提交错误不会导致已执行的回调重放。 |
| 受保护的检索 | 项目及任务修订在同一写事务更新 HMAC 词元，软删除移除投影。查询同时考虑投影缺失、版本和密钥过期。模拟中无关候选通过原文排除，结果上限在匹配后应用。 |
| Owner 重建 | 批量更新当前可见共享记忆的投影。Agent、私有候选和失效写入被拒。事务中止时不发布重建报告。 |
| BSON 016 升级 | 模拟从 015 已确认、016 已准备状态续跑。新增混合方向分页索引和词元索引，审计拒绝错误的时间倒序。016 SHA-256 为 `4f12a4d35ebd9e09d021e3d86325dcbfad615126248ebee30c7246ddf60284d8`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 与 PostgreSQL 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。MongoDB 目录与检索文件的 Go 语句覆盖率为 90.1%（172/191）。静态检查发现 PostgreSQL 原生备份忽略连接配置临时文件的清理失败，已补充模拟回归并返回脱敏错误。最终 SQLite 回归构建 SHA-256 为 `ec24affd7c27ef088256e4e77c35aa4b7342694a322a2ade2e8c009bb87926e0`。真库执行计划、负载和 HTTP/MCP 接入仍由第 6 节跟踪。

## MongoDB 工作区记忆同步与冲突审批

2026-12-03。编码前，工作区同步和冲突审批合同在未实现入口失败。另一次复验发现候选观察版本高于当前文件头时未拦截，补齐观察版本下界后通过。

| 验收项 | 结果 |
| --- | --- |
| 版本上传 | 按已知版本发布。正文相同复用现有版本，未发布过的基准版本被拒。非 Owner 和缺失共享密钥的写入在正文操作前中止。 |
| 离线冲突 | 过期的不同正文保存为加密候选，由文件地址、基准、观察版本和摘要生成稳定 ID。重复提交候选不发新事件，同请求返回原回执。 |
| 待审和详情 | 按项目和机器分页，最多 100 条，列表不加载密文。详情核对作用域、密钥及摘要，返回仍可见的比较版本，跳过软删除或已清理的历史。 |
| 审批和恢复 | Owner 可保留当前、采用候选或发布合并结果。发现过时版本、删除状态不符或观察版本来自更晚的头会中止。已删除文件获批恢复时产生新版本并保留原删除上界。 |
| 原子提交 | 审批更新失败中止文件修订和事件。审批回执按原请求重放，变参和损坏回执无法产生写入。 |
| BSON 017 升级 | 从 016 已确认、017 已准备模拟续跑，新增加密冲突集合和待审索引并保留前十六版校验和。017 SHA-256 为 `69380c6c9d7ec9a1d63d12c65083c5ce0d9e524b3d3bf326a0c57c94e24c341f`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。MongoDB 工作区同步与审批文件的 Go 语句覆盖率为 90.9%（219/241）。SQLite 回归构建 SHA-256 为 `baf0dc12d33f371067547322beb107e334a71246e971fe8f4e3f09252555d279`。版本固定、保留清理、在线 Hub 接入和真库验收继续由第 6 节跟踪。

## MongoDB 文件版本固定与保留清理

2026-12-03。实现前，保留合同用例在未实现的预览入口运行失败。实现后在 Go Driver 模拟部署中复验。

| 验收项 | 结果 |
| --- | --- |
| 固定与解除 | Owner 可固定精确可见版本。已删除、缺失和坐标不符的版本不能固定。解除使用精确版本坐标，可清除已删除版本的固定记录。 |
| 候选筛选 | 预览与执行生成同一查询。查询核对年龄、同文件更新版本数量、当前版本、软删除边界、固定记录及冲突引用。批量上限在排除保护项后应用。 |
| 作用域 | Agent 无法固定或预览。模拟返回的跨项目、过新、重复、越界或超量候选在删除前中止。 |
| 删除与审计 | 仅删除通过复核的版本坐标。删除数量不符或项目事件写失败会回滚。空批次不发出删除命令。 |
| BSON 018 升级 | 从 017 已确认、018 已准备模拟续跑，增加固定集合与年龄索引，保留前十七版校验和。018 SHA-256 为 `0bc8149f552fdbcc5fd95cba237bd18a1b4ceec2b28b3a17b3d348607054c5e3`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过，0 失败，0 跳过。 |

Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。文件保留实现的 Go 语句覆盖率为 97.9%（92/94）。SQLite 回归构建 SHA-256 为 `b64decd2eb67645bbf6d74fae10a69c40841032637e24313acf4e724c8698d9a`。图谱对象回收、真实聚合执行计划和副本集验收仍由第 6 节跟踪。

## MongoDB 图谱对象回收与并发保护

2026-12-03。本机两个独立进程使用同一真实目录。业务用例在 Go Driver 模拟部署中运行，并对本机文件执行实际回收。跨进程互斥与保留预览用例先在未实现入口复现失败。

| 验收项 | 结果 |
| --- | --- |
| 并发锁 | 同项目可同时读取，独占回收与发布和正文读取互斥。另一项目可独立取得锁。竞争失败后未进入删除或发布事务。 |
| 活跃及历史引用 | 预览报告清理范围且保留原文件。实际保留历史引用和最近对象，清理过龄孤立密文和暂存文件。引用查询限定同租户、项目、仓库及密文摘要。 |
| 故障边界 | 非 Owner、外部仓库、无法查明引用和文件删除失败均退出。提交返回瞬时事务错误时不重放文件删除，结果不报告已确认数量。 |
| BSON 019 升级 | 从 018 已确认、019 已准备模拟续跑，增加快照引用索引。原校验和不变，重复执行只读核对。019 SHA-256 为 `6a0e601b475cc30612a02cfd9cf2b5b4e739ac579af2dd744d2803d498f3b5f6`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 通过，0 失败，0 跳过。回归构建 SHA-256 为 `e140974d334d37135a8c4bdc666b8fe487c402c179d0b0a2d334a9563bcbc6e7`。 |

Mantis 模块全量 Go 测试、graphblob 和 MongoDB 竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。graphblob 的 Linux amd64 和 Windows amd64 交叉构建通过。图谱清理实现覆盖 69/75 条 Go 语句，覆盖率为 92.0%。MongoDB Hub 启动接入、真实副本集、共享卷跨主机锁和备份恢复继续由第 6 节验收。

原批次续跑及未结算备份的后续验证见 [MongoDB 组合知识清理续跑](#mongodb-组合知识清理续跑)。

## MongoDB 旧式规则版本与项目绑定

2026-12-03。发布用例先在未实现入口失败，实现后通过 Go Driver 模拟部署验证。

| 验收项 | 结果 |
| --- | --- |
| 版本分配 | Owner 提交后返回主库时间、作者和版本。计数与不可变正文同事务。正文插入失败会中止。模拟写冲突重试重新核对凭证、身份和可分配版本。 |
| 项目绑定 | 精确锁定存在的规则版本。解除固定后以最新版本读取。不存在的固定版本、跨项目输入及非 Owner 写入均被拦截。 |
| 生效顺序与授权 | 只读 Agent 按项目优先级和规则标识读取正文。版本提示用同一排序并且只投影版本坐标。撤权后停止查询。模拟返回外部租户修订时整批失败。 |
| BSON 020 | 从 019 已确认、020 已准备状态续跑，新增三个集合及版本和绑定索引。保留前十九版校验和并通过重复只读审计。020 SHA-256 为 `28deb239924a8c6ca09543d86f9d26c7a7c32425c135b97ed7eeb4a24c90b0d4`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程存储合同 7 通过，0 失败，0 跳过。回归构建 SHA-256 为 `602457af31c8c0bb1066c0123aaabfe8251d2e5e2800f4212e3ca991efdb0d7b`。 |

Mantis 全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。旧式规则实现覆盖 77/82 条 Go 语句，覆盖率为 93.9%。新版规则集、工作区同步、在线 Hub 接入、真库执行计划和副本集验收继续由第 6 节跟踪。

## MongoDB 新版规则集草稿

2026-12-03。创建用例先在未实现入口失败。实现后使用 Go Driver 模拟部署复验规则集和草稿存储接口。

| 验收项 | 结果 |
| --- | --- |
| 创建规则集 | 按租户和标识创建，使用主库时间，保留默认变量。重复标识冲突，非法默认变量拒绝，错误坐标中止。 |
| 不可变草稿 | 初始版本为 1。读取版本与插入正文处于同一个规则集栅栏事务。过期基准、非规范标签、外部修订、版本上限均拒绝。注入正文写入错误后事务中止，未返回已提交的版本。 |
| 草稿快照 | Owner 在同一事务读取默认变量、稳定排序的最新草稿和共用摘要。空集合具有确定摘要。授权不足、外部租户、重复坐标和坏数据均不返回正文。 |
| BSON 021 | 模拟从 020 已确认、021 已准备状态续跑，创建两个集合和复合唯一索引。保留前二十版校验和，重复执行只读审计。021 SHA-256 为 `3e9fff6fa8f7b01ad2b9f772ea765398ca9c53ff1f4dde263d7e09bd0691921c`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程合同 7 项通过，0 失败，0 跳过。回归构建 SHA-256 为 `d42826d620edc62a7ba95a40d1f40b1d66226e29df2516d60c5f15cdecbd28b0`。 |

Mantis 全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。新版规则集草稿实现覆盖 118/127 条 Go 语句，覆盖率为 92.9%。Planner 授权、版本发布、项目绑定、在线 Hub 接入及真实副本集验收继续由第 6 节跟踪。

## MongoDB 规则集发布与绑定

2026-12-03。发布与绑定用例先在未实现入口失败，随后通过 Go Driver 模拟部署复验。

| 验收项 | 结果 |
| --- | --- |
| 发布与读回 | 核对已确认草稿摘要、上次发布号和 Owner。保存精确文件版本，默认继承上次发布的变量。Owner 回读旧发布时按冻结坐标取得旧正文。清单缺失、外部坐标或修订不一致会中止读取。 |
| 原请求重放 | 同参返回原发布。更改参数、过期基准和空草稿被拒绝。模拟提交结果不明返回 `COMMIT_UNKNOWN`，无未确认数据泄露。 |
| 项目和仓库绑定 | 支持固定发布、跟随最新以及移除。事务内核对当前绑定和所选发布。无变更时无需发布项目事件。 |
| 事务和通知 | 版本、回执、冻结清单、项目游标和通知事件一起提交。清单或事件故障触发中止。项目固定后保持旧发布，旗下有仓库跟随时仍收到一条项目事件。 |
| BSON 022 | 模拟从 021 已确认、022 已准备状态续跑。创建三个集合及版本、请求、绑定索引，保留前二十一版校验和。022 SHA-256 为 `4a03ba868c850acb00b51b1738e0ad8767b966974ef0b358c579059f2ca89d7c`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 项通过，0 失败，0 跳过。构建 SHA-256 为 `40b444d437b3b91b7762b60b885a6c8c1bda76b03cda48c97b53a4c35654aac7`。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。发布与绑定实现覆盖 211/226 条 Go 语句，覆盖率为 93.4%。项目生效规则、Planner 委托、工作区回执、在线 Hub 接入和真实副本集验收由第 6 节继续跟踪。

## MongoDB 规则目录与发布权限

2026-12-03。目录用例先在未实现入口失败。实现后通过 Go Driver 模拟部署复验。

| 验收项 | 结果 |
| --- | --- |
| 规则选择 | 全局、项目、仓库三层在一个授权快照中选择，层内按优先级和名称排序。固定版本、跟随最新和双层绑定的优先关系通过。 |
| 权限边界 | 撤权阻断读取，仓库必须绑定到当前项目。普通 Agent 不可读取草稿、固定版本之后的发布或任务标签专用正文。 |
| 草稿与会话版本 | Owner 可读取未发布规则集的草稿和既有发布的默认变量。会话在同一事务合并新版发布和旧式规则坐标，无需加载正文。 |
| 数据一致性 | 跨租户数据、重复绑定、缺失规则集和超出最新版本的绑定中止查询。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 同机双进程合同 7 项通过，0 失败，0 跳过。构建 SHA-256 为 `12998a7c54c0ac0a41b40438c1c8de92dafc924a6a07dfc5c1e6da76722ac9aa`。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。规则目录实现覆盖 159/173 条 Go 语句，覆盖率为 91.9%。Planner 委托、规则覆盖、模板变量、任务规则渲染、工作区回执、在线 Hub 接入和真实副本集验收继续由第 6 节跟踪。

## MongoDB 项目规则与任务渲染输入

2026-12-03。项目规则写入和任务规则组装用例先在未实现入口失败，随后通过 Go Driver 模拟部署验证。

| 验收项 | 结果 |
| --- | --- |
| 模板变量 | 旧项目保留默认名称和初始版本 0。Owner 更新时检查预期版本。事件写入失败中止变量更新，外部项目状态不产生写入。 |
| 覆盖 | 支持保存项目或仓库范围的追加、替换和移除。覆盖更新检查精确版本和归属项目，正文、版本及审计事件同事务。 |
| 任务渲染输入 | 同一授权快照按任务来源选定仓库。按目标客户端、覆盖范围和权威任务标签构建有序输入，连同发布默认变量和项目变量返回。 |
| 授权与故障 | 默认分支按当前授权显示，指定与任务来源冲突的仓库会拒绝。注入目录、分支、清单和覆盖读取故障时不返回部分数据。 |
| BSON 023 | 从 022 已确认、023 已准备模拟续跑，新增覆盖集合和作用域唯一索引。保留前二十二版校验和，重复执行只读审计。023 SHA-256 为 `e392508de7d7d6cfbff04e28f06dbd5996142394c97efba174de9d25fdc3b833`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 项通过，0 失败，0 跳过。构建 SHA-256 为 `54b43613b216773e356ebfdf9f9b1cfe091ab67043e8373a0a90ac57e89723f8`。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。规则变量、覆盖和渲染输入实现覆盖 196/213 条 Go 语句，覆盖率为 92.0%。Planner 委托、工作区回执、在线 Hub 接入和真实副本集验收继续由第 6 节跟踪。

## MongoDB Planner 规则委托

2026-12-03。委托写入用例先在未实现入口失败，随后通过 Go Driver 模拟部署复验。

| 验收项 | 结果 |
| --- | --- |
| 授予与撤销 | Owner 给当前有效主凭证授权。变更校验旧版本并与审计事件同事务。拒绝过期或缺失主凭证、错误通道、缺失规则对象及重复授权。Owner 能查看当前主凭证的禁用项。 |
| 运行权限 | 指定的 Planner 可读写指定规则集草稿或项目覆盖。事务复核凭证、身份、项目和具体委托。错通道、撤权和跨项目请求在业务写入前中止。 |
| 发现与轮换 | MCP 发现限定当前凭证和 MCP 委托。同事务把旧主凭证的委托转移至新主凭证，并保留原版本。轮换原请求重放不再次转移。 |
| BSON 024 | 从 023 已确认、024 已准备模拟续跑，新增授权集合、坐标唯一索引和凭证发现索引。保留前二十三版校验和。024 SHA-256 为 `e7df4c605357487bd1da4b25fd75fcf237d9be2fcc5ab2aa01c10143298493d9`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 项通过，0 失败，0 跳过。构建 SHA-256 为 `2ad46f1753155a02a9af7f87e868feadf988eb878895f12533d46609c080c91a`。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。委托实现覆盖 101/111 条 Go 语句，覆盖率为 91.0%。工作区回执、在线 Hub 接入及真实副本集验收继续由第 6 节跟踪。

## MongoDB 工作区规则回执

2026-12-03。工作区确认用例先在未实现入口失败，随后通过 Go Driver 模拟部署验证。

| 验收项 | 结果 |
| --- | --- |
| 同步确认 | 在项目栅栏内核对当前授权、预期回执版本及当前清单摘要。跟随旧式规则时加锁并读取精确版本。过期摘要、错误作用域、过期凭证与只读写入被拒绝。 |
| 审计与对账 | 工作区状态、审计事件和原请求回执同事务。回执失败整体中止。原请求可重放，异参返回冲突，提交结果未知返回 `COMMIT_UNKNOWN`。 |
| 状态与隐私 | 单工作区状态对比摘要和客户端模式。Owner 查看最近回执时，按上报者当前的权限计算。已撤权或仓库不可用返回无法核对。普通 Agent 只能读取自己的工作区。 |
| BSON 025 | 从 024 已确认、025 已准备状态模拟续跑，新增回执集合及查询索引，保留前二十四版校验和。025 SHA-256 为 `2dfd5fb8a6e4fec22a4aba7067d5840d2662f46a58aaea39865dbfdf73cb40d0`。 |
| SQLite 回归 | SQLite 3.51.2、SQL 053 双进程合同 7 项通过，0 失败，0 跳过。构建 SHA-256 为 `b22970499a5f3cddd6a116d361c59a4723d9403b585b22e8af55155da82cc40a`。 |

Mantis 模块全量 Go 测试、MongoDB 包竞态、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。工作区规则回执与总览实现覆盖 182/198 条 Go 语句，覆盖率为 91.9%。规则管理视图、在线 Hub 接入和真实副本集验收继续由第 6 节跟踪。

## MongoDB 规则管理与 Hub 启动接入

| 场景 | 本地复验 |
| --- | --- |
| Owner 规则管理 | 单一授权事务返回发布目录、草稿、精确范围绑定、项目变量和覆盖项坐标。驱动请求只投影覆盖坐标与版本。 |
| Planner 规则管理 | MCP 委托仅在其当前凭证和通道生效。没有 REST 委托时，REST 视图仅返回已发布规则。失效授权在读取目录前拦截。 |
| 数据边界 | 不存在的仓库、异常变量、外部覆盖项和未获委托的草稿触发拒绝。异常事务不返回部分视图。 |
| 启动审计 | `serve -driver mongodb` 选择原生后端并拒绝 SQLite 路径和自定义租约。自动模式执行迁移，审计模式仅检查现有目录。待迁移、结构漂移或非法模式阻止启动。 |
| HTTP | MongoDB 驱动模拟部署通过真实 Hub HTTP 处理器复验 Owner 引导、健康检查、无凭证拒绝和有凭证的规则管理响应。 |
| MongoDB 真库合同 | macOS 原生 MongoDB 8.0.32 单成员副本集。首个 Hub 从空库迁移到 BSON 025 并登记 25 个版本，第二个 Hub 用审计模式接入。同库双进程合同通过 7 项，失败和跳过均为 0。 |
| 三成员切主 | 同主机环回三数据成员复验快照探测和主节点降级。原有两个 Hub 保持运行且都能读到切主前已提交的项目。新主节点上的双 Hub 合同通过 7 项，失败和跳过均为 0。 |
| 真实库升级续跑 | 在真实副本集中安装 BSON 001 至 024，模拟 025 已写入 `prepared` 且结构已创建时中断。审计启动拒绝该状态，账本保持原样。自动启动确认 025，前 24 条记录完全一致。再次审计启动后账本内容保持一致。 |

规则管理实现覆盖 75/82 条 Go 语句，覆盖率为 91.5%。测试先观察管理视图未实现、CLI 拒绝 MongoDB 驱动，再复验接入后的两条路径。

Mantis 全量 Go 测试、MongoDB 与 CLI 包竞态、构建、vet、golangci-lint、存储包 errcheck、格式检查和 OpenSpec 严格校验通过。SQLite 3.51.2、SQL 053 的双进程存储合同通过 7 项，失败和跳过均为 0。该构建的 SHA-256 为 `a97b514501ef3d6eea1fb8b7f78a7a78108c0caa8550cb1f743767fcd717eefc`。

本机运行 `e2e/mantis/postgres-schema.sh`，PostgreSQL 16.15、SQL 044 的 TLS 双进程存储合同通过 7 项，失败和跳过均为 0。迁移、账本漂移拒绝、角色、回执重放和 SQLite 往返检查通过。PostgreSQL 合同构建的 SHA-256 为 `834e425b9b639197301a93d5c5e1e3308681494b5445410bfe12bc23b8046cc6`。

MongoDB 合同使用与 SQLite 回归相同的构建。真实合同覆盖领单竞争、依赖和顺序、断线后重放、跨项目权限、文档和记忆回执及项目事件。规则管理的细粒度权限由驱动模拟覆盖。本地 MongoDB 夹具使用环回连接。多主机 TLS、在途写入故障、真实 MCP 客户端、Runner、共享卷和跨库往返继续由第 6 节跟踪。

## MongoDB 备份快照与归档校验

| 场景 | 本轮证据 |
| --- | --- |
| 真库快照一致性 | MongoDB 8.0.32 单成员副本集使用 BSON 025，导出迁移账本及全部 44 个业务集合。账本固定快照时间后，另一连接提交 Owner 名称变更。在线读取取得新值，归档仍保留旧值。 |
| BSON 编码与失败边界 | 驱动模拟核对 45 个受管集合的快照时间、原始 BSON、64 位整数和二进制。空库、结构漂移、视图时间缺失或过期、账本不符及目标写入失败时均拒绝输出可用归档。 |
| 恢复前离线校验 | 已校验账本版本及校验和、集合精确成员、BSON 长度和结构。历史目录样本可读。未确认账本、未知或缺失成员、重复成员和截断归档被拒绝。真实 MongoDB 导出的归档可通过离线校验。 |

导出与检查实现的 Go 语句覆盖率为 92.3%（120/130）。Mantis 全量 Go 测试、MongoDB 包竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。本轮验证覆盖数据库归档及其离线检查。图谱文件、密钥认证、目标恢复与命令行继续由 6.4 跟踪。

## MongoDB 加密备份与图谱归档

| 场景 | 本轮证据 |
| --- | --- |
| 真实备份命令 | MongoDB 8.0.32 单成员副本集，BSON 025。执行 `db-backup -driver mongodb` 取得加密数据库及一个历史图谱密文。使用备份 keyring 离线验证完整包成功。 |
| 图谱边界 | 驱动模拟核对数据库归档与历史图谱查询共用快照时间。图谱复制期间持有项目共享锁。缺失存储、缺失对象、坐标绑定不符及独占维护锁均阻止输出对应对象。 |
| 密钥和篡改 | 单元测试验证保留旧备份密钥后可读取原包，错误密钥、修改清单、交换分块、截断分块或附加密文均失败。真实库备份中的图谱密文改动后，验包拒绝。 |
| 恢复验证 | 目标端内容密钥核验、图谱落地及同引擎恢复见 [MongoDB 目标恢复与启动验收](#mongodb-目标恢复与启动验收)。 |

备份包组装、加密与离线验包的核心 Go 语句覆盖率为 90.3%（130/144）。Mantis 全量 Go 测试、备份相关竞态测试、构建、vet、golangci-lint、存储包 errcheck、格式及 OpenSpec 严格检查通过。`make mantis-db-backup MANTIS_DB_DRIVER=mongodb` 使用同一 CLI。

## MongoDB 目标恢复与启动验收

| 场景 | 本轮证据 |
| --- | --- |
| 批次中断续跑 | MongoDB 8.0.32 单成员副本集，BSON 025。导入首批 128 条项目记录后中断，再用同一归档续跑。最终目标保有全部 261 条项目记录，原账本历史逐项一致。 |
| 待发布写入栅栏 | 图谱准备回调失败时，普通启动审计与版本迁移均拒绝目标库。不同归档无法顶替已有恢复预约。驱动模拟核对批次与进度同事务提交，以及后续账本写入失败时整体回滚。 |
| CLI 备份与恢复 | `db-backup` 生成 BSON 与历史图谱的加密包，`db-restore` 将其导入独立空库和独立图谱目录。目标图谱可用原内容密钥解密，恢复后的 Hub 以审计模式启动并经 REST 使用原凭证读回原项目。 |
| 密钥与配置 | 错误的内容密钥及缺少图谱目录在写入目标前被拒绝。同一库及同一图谱目录可重试已完成命令。改用缺少对象的目录时，验收拒绝。 |
| 非空库与重试 | 已初始化的源库不能作为恢复目标。完成恢复后新增项目，再运行原包，新增项目保持可访问。 |

MongoDB 恢复后端在单元测试、真实副本集测试及 CLI 子进程的合并证据中覆盖 214/231 条 Go 语句，覆盖率为 92.6%。Mantis 全量 Go 测试、恢复与备份相关竞态测试、构建、vet、golangci-lint、存储包 errcheck 和格式检查通过。跨引擎写入权切换仍需相应验收。版本迁移审计见 [MongoDB 迁移租约与尝试审计](#mongodb-迁移租约与尝试审计)。

## MongoDB 迁移租约与尝试审计

| 场景 | 本轮证据 |
| --- | --- |
| 两个真实 CLI 并发初始化 | MongoDB 8.0.32 单成员副本集。两个 `init` 进程均成功，BSON 001 至 025 各有一条成功尝试。完成记录关联实际执行实例与批次。 |
| 中断接手 | 首个实例取得租约并安装首个集合后停止续租。竞争者无法夺取有效租约。过期后接手并完成结构校验，原尝试记为中断，原实例无法提交完成回执。 |
| 续租及丢锁 | 真库定向用例缩短心跳间隔，观察到数据库截止时间推进，并确认失效后取消原 DDL 上下文。生产配置为 30 秒租约、5 秒续租。 |
| DDL 失败后重试 | 真实库存在不兼容旧文档时，尝试记为失败并释放持有权。修正夹具数据后，同一版本另记一条成功尝试。 |
| 旧账本兼容 | 无尝试字段的 BSON 024 历史和已准备的 025 可续跑。24 条旧历史保持一致，仅 025 增加一条迁移尝试。审计启动不修改记录。 |
| 备份恢复回归 | 真库备份和恢复保留原迁移尝试及原账本，恢复后审计启动、原凭证回读和图谱解密通过。 |
| 三成员切主回归 | 同主机的三个真实 MongoDB 8.0.32 成员完成选举。原两个 Hub 读到切主前提交的项目，切主后的基础存储合同通过 7 项，失败与跳过均为 0。 |

迁移租约与尝试审计实现覆盖 101/104 条 Go 语句，覆盖率为 97.1%。BSON 001 至 025 的内嵌迁移清单保持原校验和。Mantis 全量 Go 测试、MongoDB 与 CLI 竞态测试、构建、vet、golangci-lint、存储包 errcheck、格式及 OpenSpec 严格校验通过。同一构建的 SQLite 双进程合同通过 7 项，失败与跳过均为 0。

## MongoDB 版本账本与结构审计

内嵌迁移 `001_task_catalog.json` 的 SHA-256 为 `2994c4b0afec484127ac6678b592bb5ebb0a8d4e7fe38c026b719a13ce93db21`。迁移管理账本和 10 个目录集合，并核对项目事件与分条回执的两个唯一复合索引。

| 验收项 | 本次证据 |
| --- | --- |
| 空库及迁移重跑 | 模拟驱动确认空库审计只读取集合元数据。重复执行已完成迁移时只读账本、集合和索引。 |
| 中断续跑 | 从 `prepared` 恢复，检查兼容原型集合，确认账本更新条件包含原版本、摘要和阶段。 |
| 旧数据及漂移 | 不合规历史文档在修改集合前被发现。未知版本、错误摘要、仅告警的校验器和缺少唯一性的索引均被拒绝。 |
| 命令接入 | `init -driver mongodb` 和 `db-status -driver mongodb` 选择原生管理适配器并拒绝 SQLite 路径。Makefile 命令展开已核对。 |
| 已支持后端回归 | Mantis Go 全量测试、MongoDB 包竞态检查、构建、vet 和 lint 通过。同一构建通过 7 组 SQLite 双 Hub 存储合同，失败与跳过均为 0。 |

本节记录 Go Driver 模拟部署和本地命令检查。真实库综合演练见 [MongoDB 迁移租约与尝试审计](#mongodb-迁移租约与尝试审计)。复现管理命令见 [MongoDB 探测与测试夹具](../../../mantis/deploy/mongodb/README.md)。

## ScyllaDB 拓扑探测与单节点夹具

`mantis-hub db-probe -driver scylladb` 接入 ScyllaDB GoCQL v1.20.0。诊断路径读取系统目录、成员和机架以及 keyspace 元数据，确认 schema agreement 后才报告探测结果。已存在 keyspace 的副本策略和持久写入通过检查时才报告 `keyspace_replication_verified=true`。 [ScyllaDB 系统表](https://operator.docs.scylladb.com/v1.22/troubleshoot/collect-debugging-information/system-tables.html) · [GoCQL](https://github.com/scylladb/gocql/tree/v1.20.0)

| 验收项 | 阶段证据 |
| --- | --- |
| 写入数据中心 | 单元测试核对跨数据中心、重复成员、单节点和三成员的判定。 |
| 复制与持久性 | 单元测试核对 RF 1 和 RF 3、成员数上限、跨数据中心副本与关闭持久写入。 |
| TLS 和取消 | 远端配置要求证书验证和明确的服务名。环回开发连接拒绝发现的非环回地址。本机 TCP 夹具确认握手期间可取消。 |
| CLI 和开发环境 | 测试核对命令选择 ScyllaDB，不回退至 SQLite。Compose 静态配置检查确认固定镜像、环回端口和隔离卷。 |
| 已支持后端回归 | Mantis Go 全量测试、ScyllaDB 包竞态检查、构建、vet 和 lint 通过。SQLite 3.51.2 的 7 组双进程合同通过，失败和跳过均为 0。 |

本次运行了离线验证和环回 TCP 夹具。真实握手、节点发现、Schema 一致性和多节点故障演练保留在最终真库验收。复现配置见 [ScyllaDB 单节点夹具](../../../mantis/deploy/scylladb/README.md)。

## ScyllaDB CQL 版本账本

内嵌 `001_lease_catalog.cql` 的 SHA-256 为 `0b0a899a0029b5edf7180408203dd05fed570880e4f104cb1f22f4a0d26cd524`。迁移管理 `schema_migrations`、`tenant_heads` 和 `immutable_nodes` 三张表。业务提交头和不可变节点的读写在 7.2 接入。

| 验收项 | 阶段证据 |
| --- | --- |
| 安装与入口 | `init`、`db-status` 接入 ScyllaDB 原生适配器，拒绝 SQLite 文件选项。三个 Makefile 管理目标已检查展开。空 keyspace 的 `Audit` 模拟执行无写入。 |
| 中断续跑 | 模拟节点表 DDL 中断后，账本仍是 `prepared`。重跑保留已确认结构，并在余下结构校验通过后确认版本。 |
| 丢失条件写响应 | 模拟 `prepare`、`seal` 写入成功后丢失响应。用串行读取确认原账本，无重复写入或重复确认回执。写入未确认时保留 `prepared`。 |
| 结构与版本审计 | 拒绝未来版本、内容摘要变化、默认 TTL 漂移、无账本接管现有管理表及 tablets。重复确认同版本无写入。 |
| 已支持后端回归 | Mantis Go 全量测试、ScyllaDB 和 MongoDB 包竞态检查、构建、vet 和 lint 通过。同一构建通过 SQLite 3.51.2 的 7 组双进程合同，失败和跳过均为 0。 |

阶段证据来自 Go 模拟适配、CLI 测试和 Compose 配置校验。ScyllaDB 2025.1 的实库 CQL 执行、并行迁移、LWT 故障和业务合同均在最后一批验收。 [ScyllaDB 连接和迁移命令](../../../mantis/deploy/scylladb/README.md) · [ScyllaDB 2025.1 LWT](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

## ScyllaDB 租户提交头与不可变节点

原生适配器 `OpenTenants` 连接固定数据中心，读取 CQL 账本并核查目录后开放 `TenantStore`。读方通过 `LOCAL_SERIAL` 固定根。新节点按租户和摘要分桶，条件插入后使用 `LOCAL_QUORUM` 回读校验。提交头 LWT 比较旧版本、存储代次和根引用。头写入结果不明时返回 `ErrCommitUnknown`，稳定回执和未知结果对账由第 7.3 项验收。 [ScyllaDB Paxos 读取和条件写](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

| 验收项 | 模拟存储证据 |
| --- | --- |
| 提交边界 | 双实例共享存储，头写入前读取者看不到已暂存节点。节点回读缺失时无头写入。并发发布只有一个成功。 |
| 跨项目顺序 | 模拟撤销项目 A 授权并同时提交项目 B 任务及事件。新根一次可见，使用旧根的写入失败。此用例使用测试键模拟业务状态。 |
| 写时复制 | 64 个键的首轮发布只写 127 个最终节点。更新单键只写新叶和祖先，旧快照原值继续可读。反向插入同一内容得到相同根，删除全部键得到空根。 |
| 完整性和租户边界 | 已发布节点损坏时报错。同一摘要在其他租户无法读取原租户节点。 |
| 已支持后端回归 | Go 全量测试、ScyllaDB 和 MongoDB 包竞态检查、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败与跳过均为 0。 |

本节证据来自 Go 模拟存储。业务适配见下一节，多节点 Paxos 可见性留待最终验收。

## ScyllaDB 授权与建单提交

`TenantStore` 接入现有 Hub 请求与结果类型，提供 Owner 初始化、项目、Agent、项目授权、项目绑定凭证、批量建单、任务查询和项目事件分页等原生方法。业务方法与原生 CQL 适配共用租户存储，以下验证用两个 `TenantStore` 实例接入同一内存数据库夹具。

| 验收项 | 阶段结果 |
| --- | --- |
| 业务原子性 | 建单的前置任务、依赖、事件、游标和原响应在一次头变更发布。头切换前事件页及回执无新数据。相同请求返回相同任务和顺序，改参数重放被拒。 |
| 跨项目授权 | 主项目凭证无法写次项目。Agent 暂存次项目建单时，另一实例先提交撤权。原提交竞争失败，重新校验后拒绝请求和回执。主项目授权继续有效，次项目恢复授权后仍拒绝旧凭证。 |
| 未知 CAS | 响应在提交后丢失时，回读原任务。模拟未提交的超时返回 `COMMIT_UNKNOWN` 和空结果，同一 ID 重试后只写一份任务及事件。 |
| 读取契约 | 任务及前置任务状态从同一发布根读取。事件从固定根分页，游标越界返回 `CURSOR_RESET`。 |
| 回归验证 | Mantis Go 全量测试、ScyllaDB 和 MongoDB 竞态测试、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败与跳过均为 0。 |

原生适配器仍需接入 Hub 服务入口、计划和任务生命周期。ScyllaDB 真库条件写、集群切换、租约时钟和容量保持最终验收安排。

## ScyllaDB 领单续租与回收

`TenantStore` 实现共享的 `TaskClaims`，并提供租约心跳。领单按任务状态、依赖、人工标记和项目授权筛选。回收同批更新任务、令牌摘要、系统笔记和事件。领单回执使用与现有任务中心相同的密封方式，按原凭证及租约代次读取。

| 验收项 | 模拟结果 |
| --- | --- |
| 并发与接力 | 两个 Agent 同时领一个任务，仅一方成功。心跳延长原代次，回收后第二个 Agent 领到新代次和令牌。旧心跳及旧领单回执均无法继续执行。 |
| 资格与重放 | 高优先级但依赖未满足的任务、人工专属任务保持待办。稳定的空领单回执可重放。CAS 提交后响应丢失时，另一实例读取同一租约，节点中无明文令牌。未确认的领单返回 `COMMIT_UNKNOWN` 和空结果，原请求可重试。 |
| 默认租约与回收 | 用虚拟时钟推进 30 分钟的默认租约。到期边界内暂缓回收，越过边界后回收。第 5 次超期转为阻塞，并保存五条系统记录。 |
| 时钟保护 | 拒绝超过 2 秒的采样耗时和偏差。二次采样发现暂存期间新租约已过期时，取消发布。真实多节点偏差和故障迁移待验收。 |
| 回归验证 | Go 全量测试、ScyllaDB 和 MongoDB 竞态测试、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败与跳过均为 0。 |

本节测试使用模拟存储与虚拟时间。Hub 服务入口、人工交接、审核和实际节点的 31 分钟回收与两小时续租仍待验收。队列与回收当前扫描项目的创建事件。

## ScyllaDB 快照与租约恢复

`TenantStore` 接入快照保存、最新快照、版本历史和恢复上下文。恢复票据与租约均经当前项目凭证及租约代次核验。历史和续租由同一租户根发布。

| 验收项 | 模拟结果 |
| --- | --- |
| 保存可见性 | 暂存期间另一实例查不到快照，原到期时间仍有效。确认后同一租约代次延长。快照和恢复上下文使用同一检查点。 |
| 版本和回执 | 保存两版后倒序分页得到版本 2 和版本 1。CAS 提交后丢失响应时返回原快照，重放无额外事件，异参重放返回冲突。 |
| 票据兑换 | 两个实例同时兑换得到同一结果。恢复保留 `attempt`，只增加一次租约代次。未确认的操作返回 `COMMIT_UNKNOWN`，已提交后丢失响应可用原票据对账。 |
| 授权与有效期 | 拒绝其他 Agent、旧票据、过期票据及旧租约。撤权后重新授权和签发凭证仍无法使用旧票据。回收清除当前票据，持久节点中找不到明文票据或替换令牌。 |
| 回归验证 | Go 全量测试、ScyllaDB 和 PostgreSQL 竞态测试、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败和跳过均为 0。 |

本节证据来自共享模拟存储与虚拟时钟。后续的交接实现见下一节。Hub 入口接线和 ScyllaDB 真库多节点仍待验证。

## ScyllaDB 交接与独立续领

`TenantStore` 已通过 `storage.TaskLeases` 和 `storage.TaskClaims` 的 Go 编译期契约。交接使用租户提交头写入当前任务、快照、笔记、提交修订和提交人，同时释放旧租约。队列续领使用独立的密封回执。

| 验收项 | 模拟结果 |
| --- | --- |
| 交接原子性 | 暂存期间另一实例仍看到原租约，快照和笔记尚不可见。提交后状态为待审，快照、笔记、提交修订和提交人均可读，旧心跳和恢复票据被拒。故障注入丢失交接响应后读取到原回执。 |
| 续领故障 | 交接提交后模拟续领超时。并发重试只有一份下一项租约，原任务只增加一次交接事件。改变原参数返回冲突。 |
| 续领重放 | 已取得的租约失效时返回 `NextLeaseLost`，原任务保持交接结果。首次续领为空时，即使队列后来加入任务，同请求仍返回原空结果。 |
| 权限 | 仅有单任务交接权限的凭证可以交接该任务。带快照或自动续领时拒绝，直到具有对应的额外权限。 |
| 回归验证 | Go 全量测试、ScyllaDB 竞态测试、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败与跳过均为 0。 |

本节证据来自共享模拟存储。Reviewer 的原生决定见下一节。Hub 服务入口、`tasks.md` 回写及 ScyllaDB 真库故障演练仍待验收。

后续已完成 [同机三成员真库的交接、审核、回写与断连对账](#scylladb-任务交接审核与回写断连验收)。

## ScyllaDB 审核与返工

`TenantStore` 提供单项与逐项批量审核。审核决定、任务状态、事件、笔记及稳定请求回执使用同一次租户提交。打回将任务放回待办，并在原提交人仍有可用执行凭证时保留返工优先。

| 验收项 | 模拟结果 |
| --- | --- |
| 权限与修订 | 独立 Reviewer 可以审批已查阅版本。赋予提交者 Reviewer 权限后仍拒绝自审。重提后的旧修订与异参重放返回冲突。 |
| 失败恢复 | 模拟提交后的响应丢失。另一实例按原请求取得原决定，逐项批量审核保留当次已成功项目和独立错误。 |
| 返工与依赖 | 原 Agent 的返工排在普通高优先级任务前。其他 Agent 在返工有效时无法抢领。原 Agent 停用或 60 分钟到期后可接手。原提交凭证失效时，另一有效凭证可保留同 Agent 的优先权。进行中下游读取未满足依赖和系统记录。 |
| 待回写记录 | 给测试任务设置 OpenSpec 来源后，验证批准与待回写记录同时出现，记录绑定任务键与提交修订。 |
| 回归验证 | Go 全量测试、ScyllaDB 包竞态测试、构建、vet 和 lint 通过。SQLite 3.51.2 双进程合同通过 7 项，失败和跳过均为 0。 |

本节证据来自 Go 模拟存储与虚拟时钟。计划导入与工作区回写见下一节。

## ScyllaDB OpenSpec 导入与回写

2026-12-02。用共享 Go 模拟存储验证租户提交，用临时工作区中的实际 `tasks.md` 验证文件更新。

| 验收项 | 结果 |
| --- | --- |
| 导入与领单 | 重复导入保留任务 ID、进行中状态和版本。按清单顺序领取已满足依赖的任务。条目摘要或依赖变更时拒绝导入。 |
| 来源与项目隔离 | 相同远端和根目录复用原仓库绑定。拒绝其他项目的绑定和前置任务。前置任务在当前项目发布后可解析。失败导入无可见的计划或队列条目。 |
| 审批与文件 | Owner 读取获批任务的条目摘要、修订和清单路径。走实际文件写入逻辑验证编辑冲突保留原文件，恢复内容后只写获批复选框并保留 BOM 和 CRLF。 |
| 确认与恢复 | 错误路径或提交修订返回冲突。确认在同一提交更新任务和待回写记录。模拟 CAS 应答丢失后回读原回执，另一实例重放得到相同结果，异参重放返回冲突。 |
| 兼容回归 | Go 全量测试、全量竞态测试、构建、vet、lint 和格式通过。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。PostgreSQL 16.15 TLS `verify-full` 通过审核与工作区回写真库竞态回归。 |

复现入口为 `go test -race ./hub/storage/scylladb ./openspecfile`，真库回归入口为 `TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback`。SQLite 合同构建摘要为 `fc2f556e441b7360befca789852c3918313481908b8fe091c8950ffb01cfda71`。

本节验证 ScyllaDB 适配器和文件操作。三个新增适配文件的语句覆盖率为 75.3%。剩余错误路径和分支覆盖、ScyllaDB Hub 服务入口、分阶段计划发布、多节点故障与压测继续跟踪。

## ScyllaDB 项目目录与租约到期候选

2026-12-02。使用两个 `TenantStore` 实例、共享 Go 模拟存储和可控制时钟验证项目目录、到期回收与重建。

| 验收项 | 结果 |
| --- | --- |
| 目录和领单 | 手动建单与清单任务保留发布顺序。读取目录后仍按当前任务状态和依赖筛选。普通 Agent 无法重建目录。 |
| 旧根恢复 | 模拟没有目录和桶的旧根。Owner 从已发布任务和活动租约重建，另一实例到期后取得同一任务的新租约代次。 |
| 分页和并发 | 以 128 条填满首个目录页。重建提交前由另一实例导入两个任务，CAS 竞争后刷新并发布。两个新任务仍按顺序可领取。 |
| 过期候选 | 在旧桶注入已经续租的候选，并令项目目录不可读。回收只处理真正到期的任务，重复回收继续跳过旧候选。 |

新增行为先复现了 `NOT_IMPLEMENTED` 和旧回收依赖项目全扫描造成的完整性错误。实现后，以上四个场景通过。复现入口为 `go test ./hub/storage/scylladb -run 'TestScylla(TaskDirectory|ExpiryBucket|RebuiltProject)' -v`。

Go 全量测试、全量竞态测试、构建、vet、lint 和格式通过。SQLite 3.51.2、SQL 053 双进程运行共用合同，7 通过、0 失败、0 跳过。构建摘要为 `bd960158531e791b915838c4089a0f4820e3db9a15b4af6f1f0c4190da3fd39d`。

两个新增索引文件的语句覆盖率为 79.4%。第 7.4 项继续跟踪错误路径和分支覆盖、不可变节点的在途保护、对象回收。ScyllaDB 真库和热点压测列入最后一批。

## ScyllaDB 节点保护与租户归档

2026-12-02。使用两个 `TenantStore` 实例、共享 Go 模拟存储和独立恢复目标。归档样本写入实际临时文件并从该文件读取。

| 验收项 | 结果 |
| --- | --- |
| 回收候选 | 当前提交根、显式保留的旧视图与在途根都受保护。保留恰好到水位的节点，只列出比水位更早且无受保护引用的孤立节点。 |
| 失败边界 | 保留根或节点创建时间缺失、时钟回退、扫描取消或提交头改变时，拒绝返回候选。 |
| 归档一致性 | 固定原任务状态和回执所在的已发布根。源库继续提交后，仍按固定根导出。空根也能作为已发布租户恢复。 |
| 完整性 | 缺叶节点、分支路径错误、重复节点、无引用节点或租户标识改动都在首次写入前被拒绝。模拟节点回读失败时拒绝导出或发布恢复结果。 |
| 恢复与对账 | 发布前中断时，新节点不会成为权威状态。发布后应答丢失时可串行读回同一结果。恢复推进修订和存储代次。并发初始化或后续写入不会被归档覆盖。 |

复现入口为 `go test ./hub/storage/scylladb -run '^TestTenant(Archive|NodeRetention)' -v`。三个新核心文件的语句覆盖率为 90.5%。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。构建摘要为 `b51f7859f9cb1e2fb9fe7f47b19ff174fa54fe9ba5e4f564bf98db0feb9bc514`。

Go 全量普通测试、构建、vet、lint 和格式通过。首轮全量竞态测试中，Hub 包的 SQLite 并发启动用例报 `SQLITE_BUSY`，该包随后达到 10 分钟上限。其余包通过。SQLite 启动用例单独复跑通过，Hub 包以 `GOMAXPROCS=2 go test -race -p=1 -parallel=1 -count=1 ./hub` 复跑全部用例通过，耗时 447.355 秒。ScyllaDB 包含后补故障用例的竞态复跑通过。

当前覆盖节点保护判定和同引擎适配器恢复。跨实例根登记、物理清理与写入切换仍待实现。真库、副本恢复及跨库往返在最后一批验证。

## ScyllaDB 跨实例保护与 CQL 002

2026-12-02。新增 CQL 002 保护登记。以下结果来自共享 Go 模拟存储的两个实例，迁移与运行入口均使用同一份 CQL 模型。

| 验收项 | 结果 |
| --- | --- |
| 迁移与账本 | 从已有 001 中断升级后保留 `prepared`，重新运行只确认 002。全新库串行对账两次迁移的丢失应答，保留两条原始账本。篡改保护表 TTL 会被审计拒绝。 |
| 在途写入 | 另一个实例在节点已暂存、提交头未更新时申请回收，收到在途写入错误。已确认发布但丢失应答时回读提交头，确认后释放登记。未确认写入的登记跨重启保留。 |
| 快照保护 | 跨实例保留回收开始时已登记的旧根。即使随后释放原快照或修改内存中的令牌根列表，扫描仍使用数据库捕获的保留根。 |
| 回收代次 | 回收期间拒绝普通写入、归档恢复和新根登记，其他租户仍可写。旧回收令牌无法结束新代次，扫描中代次变化时丢弃结果。 |
| 权威校验 | 旧提交头在读树前被拒绝。损坏的保护状态、缺失已登记根、错误代次和未确认的保护 CAS 均不会产生可用的回收令牌。 |
| 归档兼容 | 回收结束后可恢复 CQL 001 归档。新版归档记录 CQL 002。 |

CQL 001 SHA-256 为 `0b0a899a0029b5edf7180408203dd05fed570880e4f104cb1f22f4a0d26cd524`。CQL 002 SHA-256 为 `8f5d19e20b4715a7843d651eb62c1e07be9579df78477a6465f40da19d03368d`。

Go 全量普通测试、全量竞态测试、构建、vet、lint 和格式通过。补齐保护状态校验后，复跑全量普通测试、ScyllaDB 包及 CLI 数据库探针定向竞态测试。保护核心文件语句覆盖率为 91.1%，迁移实现文件为 83.1%。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。构建摘要为 `32212837415a0a3f1f3cdd103c679b8bfb2c60a1b15ca1dbf79e0fc4970ec9f1`。

当前验收覆盖迁移、根和在途写入登记、回收栅栏及候选规划。普通读路径登记、未确认写入的处理流程、在途删除批次和节点物理清理继续由 7.4 跟踪。ScyllaDB 真库与多节点演练在最后一批验证。

## ScyllaDB 普通读取与根保护

2026-12-02。使用共享 Go 模拟存储的多个实例验证普通请求、显式读视图以及回收期间的继续读取。

| 验收项 | 结果 |
| --- | --- |
| 任务和事件 | 在普通任务读取和事件鉴权期间开启回收，另一实例捕获该请求的根。任务读取完成后释放登记。事件鉴权失败时同样释放。 |
| 提交头前移 | 在读视图登记与二次读取之间发布新头。视图丢弃旧登记，随后用新根读取任务并导出归档。 |
| 生命周期 | 一个副本关闭后，其他副本不能继续读取。释放未获确认时可重试关闭。写入返回的新视图和旧视图拥有独立生命周期。 |
| 回收边界 | 已打开的视图在回收期间可继续读取和归档。未受保护的新读取被拒绝。 |
| 提交对账 | 项目写入成功后模拟保护记录释放争用。接口保留未知结果，项目仍可读取，且原写入没有被再次执行。 |

复现入口为 `go test -race ./hub/storage/scylladb -run '^TestScylla(RuntimeTaskRead|OpenedSnapshot|CommittedProject|SnapshotCan|SnapshotApply)' -v`。普通读保护文件的语句覆盖率为 92.3%。

Go 全量普通测试、全量竞态测试、构建、vet、lint 和格式通过。补充场景在 ScyllaDB 包中单独完成竞态复跑。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。构建摘要为 `4f8cfb599d41e7e855dd75219ac1c27204b2ad2844fb8dca7db1e96798e5f66a`。

未确认写入处理、在途删除批次及节点物理清理继续跟踪。ScyllaDB 真库验收列入最后一批。

## ScyllaDB 不可变节点物理回收

2026-12-02。使用共享 Go 模拟存储的不同实例执行回收、恢复和并发重写。适配器已接入原生 CQL 条件删除。真库 CQL 验收列入最后一批。

| 验收项 | 结果 |
| --- | --- |
| CQL 003 升级 | 从 002 执行新增列操作后中断。账本仍为准备态。续跑只确认结构与账本，保留 001、002 的记录和摘要。已应用后缺失新列会导致审计失败。 |
| 旧删除迟到 | 一实例完成旧批次并结束回收，随后写入相同摘要，模拟创建时间也相同。旧执行器继续执行时，新的节点写入代次阻止删除命中。 |
| 批次断点恢复 | 删除投递未确认时保留批次并禁止结束回收。第二实例以同批次 ID 续跑。删除和回执应答都丢失后仍可串行对账，异参重放被拒绝。 |
| 范围与权威 | 保留当前根、打开的旧读视图以及较新的孤立节点。权威头变化后拒绝继续旧批次。错误代次、在途记录缺失或带有受保护根的损坏批次被拒绝。 |
| 并发领取批次 | 两个实例选择同一候选时，落后的实例使用已经完成的原批次回执。 |

CQL 003 SHA-256 为 `69cc15962dddd5f899d2eddec52f0d61cd65793ade6bb73081d5b63623f8919b`。复现入口为 `go test -race ./hub/storage/scylladb -run '^TestScylla(Collection|Catalog)' -v`。

Go 全量普通测试、全量竞态测试、构建、vet、lint 和格式通过。补充回收故障用例在 ScyllaDB 包中单独完成竞态复跑。回收核心文件的语句覆盖率为 91.0%，迁移实现文件为 84.5%。SQLite 3.51.2、SQL 053 双进程合同通过 7 项，失败与跳过均为 0。构建摘要为 `abdcf83e0b1eb0ed8a8509555cc200893e06b0f74964efa770c46ce5ed27a3a3`。

当前记录覆盖节点行的条件删除与有界批次。未确认的发布仍会保留原写入保护。真库回收、多节点演练和回收水位压测继续跟踪。

## ScyllaDB 未确认写入恢复

2026-12-02。通过共享 Go 模拟存储运行发布实例、恢复实例和回收实例。发布见证保存在原租户保护记录中，数据库目录仍为 CQL 003。

| 验收项 | 结果 |
| --- | --- |
| 首次提交迟到 | 原实例返回未知结果。重启实例推进空头的存储代次，迟到的插入无法发布。回收器能删除未发布节点，租户随后可以正常接收新任务。 |
| 已有数据与归档 | 栅栏保留原根、原任务内容和版本。已确认发布保留新数据。后续写入抢先发布时，恢复回执报告旧条件已失效。目标为空的归档恢复被栅栏阻止后可重新导入。 |
| 两次响应丢失 | 栅栏已生效时通过串行回读确认。恢复回执写入应答丢失时可跨实例重放。无法证明栅栏已生效时保留在途保护。 |
| 发布前失败 | 发布登记超时且权威头请求尚未发送时，可以撤回在途保护。节点仍在暂存、登记缺失或代次不符时拒绝通过发布恢复入口撤回。 |
| 隔离与完整性 | 错误租户、损坏的发布见证和异常权威头均不能解除保护。回收批次接受版本零、非零存储代次的空头。 |

测试先复现重启找不到发布见证、登记超时遗留保护和空头回收拒绝三个失败，再用同一用例复验。定向复现命令为 `go test -race ./hub/storage/scylladb -run '^TestScyllaPublication' -count=1`。

Go 全量竞态测试通过，Hub 包耗时 450.497 秒。空头回收校验修正后，最终代码重新通过 Go 全量普通测试、ScyllaDB 包竞态测试、构建、vet、lint 和格式检查。恢复核心文件覆盖 105 条语句中的 96 条，覆盖率为 91.4%。最终构建时的 SQLite 3.51.2、SQL 053 双进程合同通过 7 项，失败和跳过均为 0。二进制摘要为 `677a2f519f5571d8dae0cc091351b9991eac91e3c8a74ef5783a2a12d85de421`。

服务运维入口、暂存阶段进程崩溃的处理及 ScyllaDB 真库多节点回收仍列入第 7.4 项。集群启用恢复前需升级全部写入和维护实例，早期实例更新保护记录时不会保留新字段。

## ScyllaDB 暂存中断与运维恢复

2026-12-02。暂存写入新增持久化保护类型，目录版本仍为 CQL 003。按租户和代次校验后才可恢复。测试使用共享 Go 模拟存储，CLI 单测注入同一存储接口。

| 验收 | 结果 |
| --- | --- |
| 暂存中断 | 暂停在节点插入时，第二实例列出并撤销当前登记。原写入随后继续时无法登记发布或发送权威头写入。回收不受已撤销登记阻塞。 |
| 准备与撤销争用 | 准备先落盘时，未准备撤销返回冲突。按同一代次重试走已准备恢复，迟到的提交被拒绝。 |
| 旧版、隔离与重放 | 错误代次被拒绝。早期无见证记录继续阻止回收。撤销应答丢失后可跨实例重放原回执。 |
| 运维入口 | `db-scylla-publications -tenant` 只读取指定租户。恢复需要同时给出合法的登记 ID 和正数代次。无效输入在连接前拒绝。未确认时返回错误，且无成功回执 JSON。 |
| 原生连接 | 已构建二进制在默认引擎为 SQLite 时仍进入 ScyllaDB 专用配置路径，并报告错误端口。真实集群连接和实际维护权限由第 7.6 项验收。 |

暂存恢复 RED 为 `ScyllaDB tenant publication has no durable witness`。运维入口 RED 为无可解码输出及入口未路由。修复后，以上场景和 Go 全量普通测试、构建、vet、lint、格式检查通过。SQLite 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `da8327af3ff2c9a53a8807af1a102f41a7dd59af4ad75176f22eed5070734223`。

Go 全量竞态测试通过，Hub 包用时 393.300 秒。暂存中断和准备竞争各通过 20 次竞态复跑。发布恢复文件覆盖 150 条语句中的 136 条，覆盖率为 90.7%。保护文件覆盖 161 条语句中的 147 条，覆盖率为 91.3%。

运维步骤见 [ScyllaDB 恢复命令](../../../mantis/deploy/scylladb/README.md#恢复中断的发布)。真实 ScyllaDB 多节点回收与故障演练未执行。

## ScyllaDB 权威根冻结与备份

2026-12-02。ScyllaDB 存储适配器使用同一租户保护 CAS 管理写入、节点回收和冻结。验证使用共享模拟存储和独立的归档恢复目标，目录版本仍为 CQL 003。

| 验收 | 结果 |
| --- | --- |
| 持久化冻结 | 冻结应答丢失时可串行回读原代次。另一实例用原操作 ID 接续，期间读正常，目标租户的新写入及节点回收被拒绝。 |
| 归档与恢复 | 归档固定当前根及修订，校验完整可达节点。将该归档恢复到另一个空的 ScyllaDB 模拟存储后读出原任务值。解冻应答丢失后可确认，新写入恢复。 |
| 导出期间换代 | 读取节点时解冻、写入、以同 ID 重新冻结。旧导出结果被丢弃，旧代次不能解冻新登记。新代次归档对应最新修订。 |
| 保护竞争 | 收集者先获得回收代次时拒绝开始冻结。同租户拒绝另一个冻结请求。邻租户继续写入。普通读保护释放和其他租户的令牌都不能解除本租户冻结。 |
| 迟到恢复 | 发布见证已保存但应答及一次串行回读失败时，保留见证与在途登记。冻结等原发布结果解决后才开始，防止迟到的恢复 CAS 推进冻结中的代次。 |

RED 先复现冻结入口尚不可用，随后复现发布登记应答不明时过早释放保护导致冻结启动。定向测试复现命令为 `go test -race ./hub/storage/scylladb -run '^TestScylla(Frozen|Freeze)' -count=1`。

无法读取冻结登记或归档图缺节点时均拒绝交付归档。失败不解除冻结。解冻命令可安全重复。

Go 全量普通与竞态测试、构建、vet、lint 与格式检查通过。全量竞态中 Hub 包用时 389.241 秒，冻结相关用例另通过 20 次竞态复跑。冻结实现覆盖 57 条中的 53 条语句，覆盖率为 93.0%。SQLite 3.51.2、SQL 053 双进程合同通过 7 项，失败和跳过均为 0。二进制摘要为 `4da2152f1c42cf3f61375a000f2d982396342e0a3ab314d67992bb8e2d5ced2c`。

本节覆盖 Go 存储层和同引擎模拟恢复。命令行归档、跨引擎恢复、归档加密，以及真实 ScyllaDB 副本掉线和修复仍由第 7.5、7.6 项跟踪。

## ScyllaDB 加密备份包与 CLI

2026-12-02。ScyllaDB 备份写入新目录内的加密包。备份密钥通过私有 keyring 显式供给。CLI 在恢复前认证包，然后用原生接口在空目标发布。源冻结可按原操作和代次查询及解除。

| 验收 | 结果 |
| --- | --- |
| 文件往返与密钥轮换 | 生成加密信封，使用已轮换的 keyring 中保留的旧密钥读回完全相同的归档。备份文件不含明文归档或密钥。 |
| 篡改与租户验证 | 错误租户、错误密钥、重算摘要的被改密文及清单时间修改都被拒绝。 |
| 文件和源保护 | 不覆盖已有目录。存储适配器测试核对源冻结的持久查找和按原代次解除。 |
| CLI 和 Makefile | 备份和恢复缺显式 keyring 时在连接前退出。解冻缺操作或代次时退出。构建命令支持 ScyllaDB 的租户参数，SQLite 仍按原路径展开。 |

中断或拒绝的导出不会留下半成品目录。冻结保持，重试可沿用原操作。读取端拒绝被截断或缺失的加密成员，伪造信封头以及超过上限的清单声明。 定向竞态复测覆盖冻结冲突、导出取消、归档与租户不一致及无效清单。加密备份实现覆盖 95 条语句中的 86 条，覆盖率为 90.5%。

Go 全量普通测试、全量竞态、构建、vet、lint 与格式检查通过。全量竞态中 Hub 包用时 386.762 秒。补充的故障用例单独通过带覆盖率的竞态复跑。SQLite 3.51.2、SQL 053 双进程合同通过 7 项，失败和跳过均为 0。二进制摘要为 `79e460cd3a4851feb538751f4c2c320de1be35cf43e1e31b78d89be163983723`。

RED 先复现加密包未实现、备份入口不识别租户参数。Go 模拟归档和本地文件验证与上一节原生模拟恢复互补。ScyllaDB 测试未连接真实服务，跨引擎恢复和真实副本掉线仍待完成。运行方式见 [ScyllaDB 加密备份](../../../mantis/deploy/scylladb/README.md#加密备份和同引擎恢复)。

## ScyllaDB 跨引擎恢复预检

2026-12-02。实现从已认证的 ScyllaDB 归档生成引擎独立的业务投影。迁移完成前保留原归档作为数据来源。

| 验收 | 结果 |
| --- | --- |
| 归档与投影完整性 | 校验树摘要及完整可达集合。即使图摘要正确，缺少事件或将任务放入错误项目也会被拒绝。 |
| 任务与仓库 | 原生模拟任务、仓库绑定和 OpenSpec 计划保留。任务依赖和事件游标落在正确项目。任务顺序由创建游标和导入批次内序号共同确定，重复导入无新增任务时仍可解析。 |
| 未映射记录 | 授权、凭证与幂等回执逐类计数。报告也保留索引和未知类别的待处理数量，避免用账面成功表示数据已迁移。 |
| 离线命令 | 对本地加密包执行 `db-scylla-inspect`。即使原生连接配置无效，也能输出正确租户、版本和计数。输出包含摘要与类别计数。 |

补充竞态用例覆盖仓库路径、项目作用域、断开的依赖、缺失的导入批次与重复定位。投影实现覆盖 132 条语句中的 121 条，覆盖率为 91.7%。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 392.703 秒，补充引用故障用例单独完成 ScyllaDB 包的竞态复跑。SQLite 3.51.2、SQL 053 双进程合同通过 7 项，失败和跳过均为 0。二进制摘要为 `7a12ffe09bcb1438e22bd38d4439d08c3f4cec9bd87166eccc08712a629352b7`。

RED 分别复现跨引擎投影未实现和 CLI 无法返回报告。模拟 Go 存储、真实加密文件及命令行验证覆盖预检。目标暂存、激活和实际跨引擎恢复仍待完成，ScyllaDB 真库安排在最后一批。

## ScyllaDB 跨引擎授权与凭证投影

2026-12-02。归档投影现在携带经过交叉校验的 Agent、Owner、授权和凭证状态。预检 JSON 提供 Agent、授权、凭证和已撤销凭证计数。

| 验收 | 结果 |
| --- | --- |
| 撤销后重新授权 | 模拟源库中重新启用同一项目授权。旧代次凭证实际返回未授权，在投影中仍标记撤销。新签发凭证继续可用，原项目、通道和到期时间得到保留。 |
| Agent 禁用 | 禁用 Agent 后保留其主项目授权记录，并将该 Agent 的凭证映射为撤销。Owner 特殊语义得到保留。 |
| 凭证与索引完整性 | 缺失或孤立的代次索引、未来授权代次、外项目引用、重复 Token ID 和缺失 Owner 证明被拒绝。 |
| 预检输出 | 归档授权摘要和权限策略只进入进程内投影，JSON 不包含凭证摘要。离线 CLI 输出计数。 |

RED 在源库已拒绝旧凭证的测试中复现授权投影为空。实现后，归档授权文件覆盖 79 条语句中的 76 条，覆盖率为 96.2%。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 390.566 秒，补充权限故障用例另外通过 ScyllaDB 包竞态复跑。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `46ecb7851d26c2880c9899d1db20855bbdc313a9fd7432a353829ed0de88bd23`。

本节证据来自模拟 ScyllaDB 及离线加密归档。目标暂存、激活、回执和租约迁移及真实跨引擎恢复仍待完成。

## ScyllaDB 跨引擎租约与回写投影

2026-12-02。跨引擎预检从同一已认证归档投影租约、恢复票据、加密领单回执和 OpenSpec 回写记录。报告只公开分类计数。

| 验收 | 结果 |
| --- | --- |
| 丢失领单应答 | 原领单写入成功后模拟应答丢失。投影保留任务、持有者、租约代次、到期时间及原命令坐标。用原凭证可认证原密文并读取同一租约。 |
| 恢复票据 | 已准备和已消费两种状态保留。消费后的结果保留新代次，租约和票据摘要不出现在 JSON 中。 |
| 回写 | 待回写条目保留原修订和指纹。确认后，待处理条目消失，原确认 ID、文件摘要和幂等结果仍可从归档投影读取。 |
| 拒绝错配 | 缺少租约或待回写条目、无效租约摘要和跨项目领单回执均被拒绝。 |

同引擎模拟恢复后，实际重放原领单和回写确认请求，得到相同租约代次和原确认回执。补测覆盖无效确认摘要、伪造的适配器标志、缺少回写指纹和错误回写修订。租约与回写投影实现覆盖 114 条语句中的 106 条，覆盖率为 93.0%。 相关用例通过 20 次竞态复跑。

Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 387.531 秒，补充恢复与回放用例另外通过 ScyllaDB 包竞态复跑。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `b73779d1d3d05dda3fedc3c431abd7f760e41bd146d8cee7768adc63e7d855bc`。

RED 先复现丢失应答后归档缺少租约和加密回执。验证范围为模拟 ScyllaDB 快照和离线投影。其它命令回执、目标暂存与激活，以及真实数据库跨引擎恢复仍待验收。

## ScyllaDB 跨引擎命令回执与历史

2026-12-02。归档投影包含四类命令回执、历史检查点、提交人和 OpenSpec 条目的源身份。原响应仅供受控迁移逻辑读取，离线 CLI 输出分类计数。

| 验收 | 结果 |
| --- | --- |
| 建单应答丢失 | 模拟写入成功后应答丢失。归档按原序号重组批量任务和依赖，保留请求指纹和输入摘要。 |
| 检查点与交接 | 保留两版检查点和提交人的原凭证归属。交接响应与续领回执各自保持原记录。 |
| 独立审核 | 保留当时的审核响应和任务版本。归档恢复后用原请求重试，返回同一审核结果。 |
| 重放闭环 | 同引擎模拟恢复后，原建单、检查点、交接、审核请求均返回原结果。 |
| 矛盾记录 | 缺失或多出的批次片段、检查点缺失、提交凭证错配以及交接记录内的明文续领结果均被拒绝。 |
| 清单来源 | 原生 OpenSpec 条目 ID 和指纹通过投影校验，预检报告记录数量。 |

补充故障用例覆盖检查点缺少下一步、历史与最新状态不一致、坐标版本被改写及批量响应超过源端限制。历史投影实现覆盖 133 条语句中的 120 条，覆盖率为 90.2%。

Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 407.818 秒，新增历史故障用例单独完成竞态复跑，同类用例连续通过 20 次。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `687df396b7d441f665179d995a2e101efc60e2b0e9bda17dd86a238c4a1cafd4`。

RED 先复现业务任务已完整存在但历史投影为空。同引擎模拟验证实际重放。目标暂存、激活和真库跨引擎恢复仍待完成。

## ScyllaDB 跨引擎运行索引与活动

2026-12-02。离线预检保留 Agent 最近活动与返工优先记录，并将三类派生索引与权威业务记录逐项对照。

| 验收 | 结果 |
| --- | --- |
| Agent 活动与返工 | 保留最新机器、模型、活动时间、返工 Agent、来源凭证摘要及原截止时间。撤销 Agent 后仍可查历史，返工优先资格失效。 |
| 数据完整性 | 未知 Agent、缺失返工期限及外来凭证被拒绝。 |
| 派生索引 | 正常夹具中任务目录 3 条、租约桶 3 条、仓库坐标 1 条一致。注入缺页、孤立页、缺目录及错误桶和坐标后，分别报告缺失或陈旧。权威租约保持原记录。 |
| CLI | `db-scylla-inspect` 从认证归档读取分类计数，不需要连接数据库。报告只输出活动、返工、有效优先权与索引对照数量。 |

RED 在同一业务夹具先复现 `operational state lost: <nil>`。CLI 的 RED 复现离线报告缺少活动及索引字段。两类新文件合计覆盖 97 条语句中的 91 条，覆盖率为 93.8%。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 381.239 秒，ScyllaDB 存储包用时 3.159 秒。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `c63d0a90d5b0c9a0a5f1401b1a615740dae23054b76acf60df4e61d1bf92ac91`。

本节验证范围为模拟 ScyllaDB 快照、同引擎恢复和离线投影。第 7.5 项继续跟踪目标暂存、激活和真实跨引擎恢复。

## ScyllaDB 跨引擎源封存

2026-12-02。源端使用租户保护记录的同一次条件更新，将备份冻结切换为持久封存。回执记录源根、提交修订、存储代次、归档摘要、目标身份和冻结及封存代次。

| 验收 | 结果 |
| --- | --- |
| 单一目标 | 两个目标竞争时只有先提交的目标获得源封存。源端重启读取同一回执。 |
| 写保护 | 旧令牌、普通 Pin 释放与重复备份冻结均无法解除封存。源租户继续保留读能力，写入及回收仍被阻止，邻租户可写。 |
| 归档与竞态 | 根、修订、存储代次、摘要、租户或目录版本不匹配时拒绝。封存提交前若先解冻并写入，原令牌及归档均无法完成交接。 |
| 应答丢失 | 提交后丢应答时通过持久状态返回原回执。提交前故障返回未知结果，重试后只生成一份回执。 |
| 诊断 | 保护记录缺少配套封存或 Pin、绑定损坏、串行读取失败或源时钟不安全时拒绝封存或解冻。 |

RED 先在真实业务调用入口复现 `panic: not implemented`。源封存定向竞态测试连续 20 次通过，新封存文件覆盖 38 条语句中的 38 条。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 396.977 秒，ScyllaDB 存储包用时 3.038 秒。SQLite 3.51.2、SQL 053 双进程合同 7 通过、0 失败、0 跳过。二进制摘要为 `aa019adfb3f7193bd41d291387bb6a9292a2c12a08accfd7acb61d12d177aabb`。

本节使用模拟 ScyllaDB 存储和串行保护记录。第 7.5 项继续跟踪 PostgreSQL 暂存、激活和真实跨引擎恢复。

## ScyllaDB 归档暂存至 PostgreSQL

2026-12-02。SQL 042 增加 ScyllaDB 源坐标，并保留 SQL 041 原账本与 SQLite 源约束。对空目标库，业务行、暂存回执和数据库写入栅栏在同一事务提交。

| 验收 | 结果 |
| --- | --- |
| 迁移计数 | 真库从 SQL 041 应用一条 SQL 042，全部已有账本保持一致。SQL 041 会拒绝 ScyllaDB 暂存。 |
| 原生源数据 | 模拟 ScyllaDB 原生命令生成归档。过审 OpenSpec 任务、待回写条目、活动任务的原租约代次和检查点进入 PostgreSQL 16.15 真库。 |
| 权限与顺序 | 原 Owner 摘要、Agent 授权、凭证撤销、通道、活动状态、原任务顺序、依赖和返工期限均保留。 |
| 原子性与重放 | 注入重复凭证摘要时全部回滚。两个独立连接并发暂存相同归档，获得一致回执。另一归档与 SQLite 暂存入口均无法接管。 |
| 写保护与入口 | 真库拒绝目标写入，返回 SQLSTATE `55000`。`db-scylla-stage` 在连接目标前拒绝无效参数和缺失密钥。 |

RED 在隔离 PostgreSQL 实例先复现未实现的暂存入口，在 CLI 复现未路由的暂存参数。两个真库定向竞态用例通过。全量 Go 普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 522.038 秒。SQLite 3.51.2、SQL 053 存储合同 7 通过、0 失败、0 跳过，二进制摘要为 `110e1145cf402c005b4c35c526d3e4bf8e786202fea222c9dfc00092aead5ff8`。

PostgreSQL 16.15 的默认 CI 验证入口在本机跑通。SQL 042 存储合同 7 通过、0 失败、0 跳过。SQLite 双向切换与原命令回执重放通过。两个报告均通过实际 CI 判据。PostgreSQL 二进制摘要为 `82bfaa88250384eecc7e68521f405b60e3408329f26422905aed8bd0ce57ff5b`。历史 SQL 041 用例继续在其目标版本执行，当前版全链路校验使用 SQL 042。

第 7.5 项继续跟踪历史回执、恢复票据及凭证来源的协议转换、目标激活和真实 ScyllaDB 迁移。真实 PostgreSQL 暂存保留 `deferred` 待处理数量。

## ScyllaDB 跨库历史回执重放

2026-12-02。原生任务夹具从模拟 ScyllaDB 生成可信归档，再暂存至 PostgreSQL 16.15 真库 SQL 042。目标在数据库写入栅栏下通过业务命令读取原回执。

| 验收 | 结果 |
| --- | --- |
| 领单回执 | 3 条领单类回执按原密文导入。领单返回原 Token 与代次，空队列和交接后续领保持原空结果。改动参数触发 `CONFLICT`，源租约过期后触发 `LEASE_LOST`。 |
| 任务命令 | 6 条建单、检查点、交接、审核回执导入。原命令复现同一结果，建单完整输入摘要和检查点租约输入摘要继续防止异参重放。 |
| OpenSpec | 已确认的回写重放原回执，另一条待回写仍在 outbox。 |
| 已暂存目标 | 模拟保留旧待转换报告的目标。注入重复回执后，同一事务回滚全部新增行和回执进度。以原归档重试可补齐，目标 ID 和写入栅栏持续有效。 |

RED 在真库复现归档暂存后，领单、命令和回写回执仍停在 `deferred`。定向 PostgreSQL 竞态用例已通过。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 414.406 秒。

SQLite 3.51.2 的 SQL 053 和 PostgreSQL 16.15 的 SQL 042 均为 7 通过、0 失败、0 跳过。两个报告通过 CI 判据。默认 PostgreSQL 真库入口也通过 SQLite 双向迁移与回执重放。SQLite 二进制摘要为 `85fefdec8dcec4ff32503cd46dbd32d0f5cbdc74740ae2dfac71603656a1bf2f`，PostgreSQL 二进制摘要为 `96c20a9a83b7202d572d1b2eb53b13959c2ef1b212f2ead6c0cae4d97ee47043`。

第 7.5 项继续跟踪恢复票据、提交和返工凭证来源、目标激活及真实 ScyllaDB 跨库恢复。

## ScyllaDB 跨库恢复票据

2026-12-02。模拟 ScyllaDB 原生运行生成 5 张票据，归档暂存至 PostgreSQL 16.15 真库 SQL 043。源票据原摘要、授权代次、代次、到期时间和脱敏结果可从目标核对。

| 验收 | 结果 |
| --- | --- |
| 同一归档补录 | 已暂存目标追加恢复票据时保留目标身份和数据库写入栅栏。旧待处理计数消除。 |
| 未消费票据 | 两个并发恢复只有一次事件和一次代次推进，均返回同一个续领结果。旧领单凭证失效。签发目标原生票据原子替换导入状态。 |
| 已消费票据 | 源端随后又保存检查点，目标仍能重放原消费结果。持久化体只有业务数据和空的凭证字段。 |
| 撤销边界 | 源撤权后重新授权、目标撤权后重新授权、目标停用 Agent 后重新启用，三类旧票据均返回 `LEASE_LOST`。 |
| 启动审计 | 禁用撤权触发器后，SQL 043 账本未变，审计拒绝服务启动所需结构。 |

RED 在 PostgreSQL 真库复现 4 张票据停留在 `deferred`。实现后定向真库竞态测试通过，并补验第 5 张票据的 Agent 停用边界。Go 全量普通与竞态测试、构建、vet、lint 和格式检查通过。全量竞态中 Hub 包用时 394.903 秒。

SQLite 3.51.2、SQL 053 和 PostgreSQL 16.15、SQL 043 的双进程合同各 7 通过、0 失败、0 跳过。两个报告通过实际 CI 判据。默认 PostgreSQL 真库入口也通过原 SQLite 双向迁移和回执重放。SQLite 二进制摘要为 `b29bbf38ce5dcb273f8e0ebcfab2b1b74e912177f29b7ee1dc5538d493a022db`，PostgreSQL 二进制摘要为 `efa6c65875fa25e6e4d96242533edd521a0bef007409e9975eb0fa6736f89e14`。

通过隔离夹具模拟目标接写条件，验证业务入口及后续撤权。线上激活仍需验证 ScyllaDB 源封存和 PostgreSQL 目标身份。第 7.5 项继续跟踪提交及返工凭证来源、目标激活和真实 ScyllaDB 跨库恢复。

## ScyllaDB 提交凭证与目标激活

2026-12-02。模拟 ScyllaDB 源生成两条提交和一条返工记录，PostgreSQL 16.15 真库以 SQL 044 暂存并接管写入。使用专用隔离库验收。

| 场景 | 结果 |
| --- | --- |
| 升级和重试 | 从 SQL 043 的已暂存状态升级。用原归档再次暂存，补齐三条原 Token ID 关联，保留目标身份并清空 `deferred`。 |
| 封存与写权 | 封存前核对原 Owner 与目标身份。源封存后拒绝旧解冻操作。错误目标回执保留 PostgreSQL 写入栅栏。正确封存回执允许接写，相同激活请求返回原记录。 |
| 原 Owner | 激活后仍可使用有效的原凭证。错误凭证被拒绝。 |
| 返工资格 | 同 Agent 的有效替代凭证延续返工优先。仅对另一任务有领单权限的凭证不阻止其他 Agent 接单。目标审核打回保留原提交凭证来源，响应无原凭证及摘要。 |
| CLI 参数 | `db-scylla-cutover` 在连接数据库前拒绝缺少动作、冻结代次、目标身份或 Owner 的调用。 |

回归起点复现提交及返工凭证留在 `deferred`，补齐后通过真实 PostgreSQL 目标的竞态测试。源端封存和目标写权交接均使用正式存储入口。真实 ScyllaDB 集群切换和副本故障演练留在第 7.5 项。

首次 PostgreSQL 独立角色复验发现运行角色的批量打回失败。更新 `roles.sql` 增加凭证来源表的追加权限后，原生审核及 SQLite 双向切换通过。SQL 044 账本经 TLS 校验，运行角色无法修改或删除历史凭证来源。SQLite 3.51.2、SQL 053 和 PostgreSQL 16.15、SQL 044 的双进程合同各通过 7 项，均为 0 失败、0 跳过，两份报告通过实际 CI 表达式。SQLite 构建摘要为 `1a12d010e0cbd714d8b461ced5b2b6caa13eea0ced9ee83e9b770d61e0253e6e`，PostgreSQL 构建摘要为 `5ddee6ee8850c2fcc5f0b3c22dc0c3e1f2271e5cfb80503bf11a53d51dc883a7`。

`mantis` Go 模块的依赖核对、全量普通与竞态测试、构建、vet、lint 和格式检查通过。竞态测试的 Hub 包耗时 447.400 秒。HTML 验收页在 Chrome 的 390 和 1280 像素窗口实际打开并检查。

## 双库 MCP 管理与会话契约

| 验收 | SQLite 与 PostgreSQL 的结果 |
| --- | --- |
| 工具兼容 | 两种后端提供同一套 Agent、注册、凭证、项目授权和审计管理工具。PostgreSQL 补齐 `create_project` 与 `list_plans`。SQLite 补齐 `unbind_rule_set`。 |
| 项目和 OpenSpec | 通过 HTTP MCP 创建项目，预览并发布一份带有文档和任务的 OpenSpec。由同一项目只读 Agent 通过实际 stdio 读取发布的文档和任务恢复资源。 |
| Agent 与注册 | Owner 通过 MCP 签发直接和审批型注册码，通过 stdio 查待审、批准并通过 HTTP 重放决定。申请人以原证明领取同一 Agent 身份。 |
| 凭证与项目授权 | 验证独立凭证的项目及通道、单 Token 撤销、主凭证轮换和续期回执、过时授权版本冲突及全量停用。列表和审计返回元数据。 |
| 会话与权限 | HTTP 和 stdio 握手返回 Server instructions。同一项目的只读 Agent 可用 `hub-start`、`hub-resume` 和只读资源。跨项目资源访问被拒绝。项目级 `admin`、执行 Agent 和只读身份无法发现或调用 Owner 命令。 |

[验收入口](../../../docs/mantis/verification.md#双库-mcp-管理与会话契约)

## PostgreSQL 初始化与启动审计

| 验收 | PostgreSQL 16.15 真库结果 |
| --- | --- |
| 初始化与多实例 | 空库的状态查询只读。两个 CLI 实例通过 TLS `verify-full` 并发初始化，同一份账本最终记录 SQL 001 至 041。重复升级保留原记录。 |
| 事务外阶段 | SQL 002 的并发索引在 `prepared` 后中断。另一个实例确认已完成的索引或修复无效索引，再提交原阶段账本。 |
| 版本与结构 | 逐步升级保留旧账本。修改账本摘要、删除索引、停用快照触发器和改动跨库回执类型约束，都会使审计失败。 |
| 实际启动 | 保留 SQL 041 账本并扩大回执类型清单。`auto` 和 `audit` 都拒绝监听。恢复原约束后状态检查通过，前后账本指纹一致。 |
| 连接与职责 | 真库使用 TLS 和连接池，数据库所有者负责迁移。低权限 Hub 执行启动审计和业务操作，只读备份角色可读账本。 |

该验收使用隔离 PostgreSQL 实例。团队部署拓扑和目标负载另见任务 5.5。

[验收入口](../../../docs/mantis/verification.md#postgresql-初始化与启动审计)

## PostgreSQL 跨主机容量复验

2026-12-02，两台独立 Apple Silicon Mac。两个 Hub 使用相同二进制和同一隔离 PostgreSQL 16.15 SQL 041，连接池上限各 16，`synchronous_commit=on`。每轮为同一项目 10,000 个任务、20 个活跃 Agent 和 1,280 次写入。浏览器在主机 A 运行，访问主机 B 的 HTTP 流量经 SSH 本地转发。

| PostgreSQL 连接 | 写入成功 | 混合写入 p95 | Hub A 首屏 p95 | Hub B 首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| 同机对照 | 1,280 / 1,280 | 39.5 ms | 100 ms | — |
| 跨主机 SSH 隧道 | 1,280 / 1,280 | 1,012.6 ms | 98 ms | 979 ms |
| 跨主机局域网直连 TLS，第 1 轮 | 1,280 / 1,280 | 986.5 ms | 100 ms | 1,629 ms |
| 跨主机局域网直连 TLS，第 2 轮 | 1,280 / 1,280 | 950.3 ms | 101 ms | 1,612 ms |

服务器确认远端运行角色的连接为 TLS 1.3。容量脚本保留详细报告，并按原门槛以非零状态退出。远端 HTTP 仍经 SSH，首屏数据包含转发耗时。5.5 的目标网络容量和跨主机共享图谱目录仍待验收。

[复现命令与验收记录](../../../docs/mantis/verification.md#postgresql-跨主机容量复验)

## PostgreSQL 入口鉴权与任务详情往返

| 检查 | 结果 |
| --- | --- |
| 执行 Agent 入口身份 | PostgreSQL 真库 pgx 追踪由 5 条语句降至 1 条。Owner、项目角色和通道语义保留。 |
| 任务详情 | 主记录、检查点、依赖和笔记合为一次发送批次。包含授权和事务控制的 pgx 调用从 10 次降至 7 次。 |
| 撤权竞态 | 持有旧凭证的命令在实际撤权后被拒绝，原任务和业务事件保持。 |
| 跨主机复验 | 真实双 Hub 直连 TLS 1.3，1,280 次写入均成功。混合写入 p95 为 983.3 ms，远端看板经 SSH 访问的首屏 p95 为 2,544 ms。 |

局域网容量门槛仍待验收。图库跨主机共享继续由 5.5 跟踪。

[详细数据与复现](../../../docs/mantis/verification.md#postgresql-入口鉴权与任务详情往返)


## MongoDB TLS 主节点故障复验

2026-12-03（北京时间）。真实 MongoDB 8.0.32 在同一主机上运行三个数据成员，每个进程使用独立端口和数据目录。夹具使用临时 CA 及环回地址证书，三个成员均要求 TLS。真实 Hub 首个进程自动应用至 BSON 025，另一个进程以只读审计模式启动。

- `db-probe` 报告三个数据成员、TLS 验证与快照事务读取成功。明文、缺少信任根及设置 `tlsInsecure=true` 的探测均失败。
- 一个 Hub 写入验收项目，另一个 Hub 读到该项目。强制结束主节点进程后，剩余两个成员选出新主节点，两个 Hub 无需重启即可读回切换前的数据。
- 切主后，双 Hub 共用存储合同 7 项通过，0 项失败，0 项跳过。合同覆盖竞争领单与旧代次拒绝、依赖与队列、提交后断线重放、权限、文档版本、记忆版本及项目游标。

验收范围为同机进程故障和数据库 TLS，覆盖独立成员进程和持久目录。跨主机故障域、生产数据库身份认证、团队负载及跨引擎迁移往返仍由 6.1 和 6.5 跟踪。

[复现步骤](../../../mantis/deploy/mongodb/README.md#三成员-tls-与进程故障夹具)

## ScyllaDB CQL 迁移真库复验

2026-12-03（北京时间）。Apple Silicon 上的独立 Docker 开发实例运行 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74`。固定写入数据中心为 `datacenter1`，本地 RF 为 1。测试使用临时 keyspace 和同一个实际 Hub 二进制。该二进制 SHA-256 为 `027579a01484a506f082229e743883f36e2348f69947a2dbde510b9236d9d55d`。

| 真库检查 | 结果 |
| --- | --- |
| 只读探测和审计 | 空 keyspace 上探测成功，审计报告 0/3，未创建 keyspace。错误的数据中心被拒绝，原生运行时在目录未安装时被拒绝打开。 |
| 并发初始化 | 两个 Hub CLI 从同一个空 keyspace 并发执行 `init`，最终核对三条已应用记录的文件名、摘要和时间。重复 `init` 保留原账本。 |
| CQL 003 续跑 | 还原 CQL 002 历史，保留 003 已完成 DDL、账本待确认的状态。运行时拒绝打开待升级目录。重新执行 `init` 只确认剩余阶段，前两条记录保持一致。 |
| 结构漂移 | 将不可变节点表的默认 TTL 改为 60 秒。状态、初始化和原生租户运行时入口均拒绝。恢复 TTL 后，启动审计通过，历史一致。 |

首轮真库初始化因列排序元数据返回 `ASC` 和 `NONE` 被误拒。读取时统一大小写后，实际目录通过，同时实际 TTL 漂移仍被拒绝。回归另覆盖并发观察到“账本暂时不存在”的场景，只有重新读取账本并找到一致的历史才接受目录。ScyllaDB 5.4.9 独立实例用于复现旧版本报告问题。修正后以 `system.versions` 报告原生版本，并分别对照两个版本的服务端二进制。

四轮完整复验均通过。首轮用时 3.882 秒，计时从健康容器上启动脚本开始。CQL 001 至 003 的校验和保持。迁移持有者、尝试历史及生产 TLS 多节点验收仍在跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#cql-迁移复验) · [ScyllaDB 版本虚拟表](https://github.com/scylladb/scylladb/blob/master/docs/dev/system_keyspace.md#systemversions)

## ScyllaDB CQL 004 所有权与三成员 TLS

2026-12-03（北京时间）。真实 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74`。独立单节点开发库验证 CQL 001 至 004，团队拓扑用同一 Mac 上三个独立 Docker 容器、三个机架标签、固定写入数据中心 `mantis_dc` 和 RF3 验证。两种夹具均使用临时 keyspace。团队 CLI 的 Linux ARM64 二进制摘要为 `a2ff019e9555f4c092715f15b350b8d27305e721301f3d7ceea04261a5744981`。

| 验收 | 结果 |
| --- | --- |
| 空库并发安装 | 两个 CLI 并发升级至 CQL 004。每版只有一个完成尝试，两个 CLI 读取的文件名、摘要、持有者、批次和时间一致。 |
| 旧账本升级 | 模拟 003 完成 DDL 尚待确认，从 CQL 002 历史升级到 004。前两条记录保留。 |
| 到期与接手 | 第二个会话在有效期限内不能领取或续租。隔离夹具缩短一条测试租约后等待数据库时间经过截止点。旧会话续租和完成确认均被拒绝，接手同批登记旧尝试中断。 |
| 已完成 DDL 的重启对账 | 模拟所有权表已完成、原版本账本还未封存。后续会话重核结构，按原批次补记版本。失败后的重试保留原失败尝试。 |
| 审计拒绝 | 更改所有权摘要或删除 CQL 004 完成记录时，状态审计和租户运行时入口拒绝继续。 |
| 三成员 TLS | 三个服务端只接受 TLS CQL，探测核对证书名称和私有 CA。错误证书名称被拒绝。独立两个 CLI 在 RF3 上并发初始化并读回一致账本。 |
| 单成员暂离 | 停止一个容器后，两成员仍能读取同一份完整迁移账本。原容器重启后，三个容器重新在固定数据中心报告正常。 |

验收覆盖本地开发及同机容器团队拓扑。生产跨主机故障域、业务合同和负载仍由 7.2 至 7.6 跟踪。

单节点 CLI 复验约 5 秒。独立 CQL 接手与封存对账测试在竞态检测下通过。CLI、单元测试与 CQL 真库测试合并后，新增迁移所有权实现的可执行语句覆盖为 92.3%。

[复验命令](../../../mantis/deploy/scylladb/README.md#cql-迁移复验) · [ScyllaDB 2025.1 的 Docker 节点配置](https://docs.scylladb.com/manual/branch-2025.1/getting-started/install-scylla/run-in-docker.html)

## ScyllaDB 租户原子发布与跨项目撤权真库验收

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。分别使用本机单成员开发库和同一 Mac 上的独立三成员 TLS 容器。三成员在私有 Docker 网络内同属 `mantis_dc`，使用三个机架标签和 RF3。每个用例创建独立临时 keyspace，写端和观察端各自连接实际数据库。

| 场景 | 真库结果 |
| --- | --- |
| 暂存与读屏障 | 在提交头比较前，从另一会话确认提议根及回执节点已在数据库中。当前项目从已发布头读取，仍观察不到任务事件和回执。 |
| 同请求竞争 | 第二会话先发布批量建单。旧请求的 CQL LWT 拒绝旧头。两个请求返回同一组任务，依赖关系一致。租户提交头只前进一版，项目游标记录两条事件。 |
| 写时复制和不可变节点 | 写入后新旧头引用相同的未变身份叶节点。同地址再次插入不同内容保留原对象。固定的旧快照不含新任务，并且不能再次作为写入起点。 |
| 跨项目撤权 | 项目 Owner 在另一会话撤销正在写入的项目授权。旧提交头的真实 LWT 被拒绝，随后重新鉴权返回 `UNAUTHORIZED`。没有旧任务回执和额外事件，主项目操作仍成功。 |
| 授权恢复 | 重新授权后旧凭证仍被拒绝，重新签发的凭证可提交同一个先前被拒的请求。 |

单成员和三成员使用相同的两个用例。单成员在 Go 竞态检测下复验三轮，三成员两项均通过，用例合计耗时约 18 秒。测试钩子只把写入停在原生 CQL 比较前，实际节点、读屏障和比较结果均来自 ScyllaDB。覆盖范围是存储适配器。ScyllaDB 作为 Hub 服务的 REST/MCP 接入、跨主机故障和负载仍由后续任务跟踪。

[本地与三成员复验入口](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验) · [ScyllaDB 2025.1 LWT 与 Paxos 读取](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

## ScyllaDB 未知提交对账与租约换代真库验收

2026-12-03（北京时间）。ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74`、CQL 004。验证使用独立单节点开发库和同一 Mac 上的三容器 TLS、RF3 集群。两种夹具均使用临时 keyspace 和两个原生 CQL 会话。

| 验收场景 | 结果 |
| --- | --- |
| 提交后应答超时 | 原生 LWT 提交领单后，用测试钩子丢弃应答。另一会话先推进租户提交头，原会话随后从更新的权威根串行读回原领单回执。同请求返回相同代次与令牌，项目仅新增一条领单事件。异参重放被拒绝。 |
| 提交前超时 | 注入发送前超时，返回 `COMMIT_UNKNOWN` 且不返回租约。另一会话按同一请求重试，仅提交一次第一代租约。 |
| 租约回收与代次 | 用数据库时钟核对新租约的默认时长，再缩短隔离测试任务的已持久化截止时间。真实时钟未越过安全窗口时回收数为零。越过窗口后只回收一次，接力获得新代次。旧令牌续租和旧请求重放均返回 `LEASE_LOST`。 |
| 时钟与写入数据中心 | 在隔离租户写入领先数据库时钟一分钟的提交水位，后续领单返回 `CLOCK_UNSAFE` 且事件游标保持。错误的写入数据中心无法打开原生存储会话。 |
| 成员退出与恢复 | 首个 Agent 持有有效租约时，脚本实际停止第三个 ScyllaDB 容器。两个存活成员完成回收和接力，只产生一条到期和一条新领单事件。第三成员重新加入后，夹具完成 schema agreement 与测试库清理。 |

单节点五项用例在 Go 竞态检测下通过，合计约 13 秒。三成员夹具运行五项健康拓扑测试及一项掉线复验，脚本总耗时约 1 分 46 秒。应答超时通过测试钩子注入，停节点由 Docker 实际执行。

Hub REST/MCP 接入、跨主机故障域及负载由后续任务跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验) · [ScyllaDB 2025.1 LWT 超时与读取](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

## ScyllaDB 显式心跳回执与跨库重放

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。`HeartbeatRuntimeTask` 以项目、Agent、命令类型和请求键定位回执。回执与续租、Agent 活动和适用的进度事件同批发布。回读核对当前凭证及租约代次，同键同参返回原任务结果。

| 验收场景 | 观察结果 |
| --- | --- |
| 提交后丢失应答 | 原生 CQL LWT 成功后注入应答超时。另一会话推进租户提交头，发起者从后续根串行读回原响应。重放保持原租约截止时间，提交头及进度事件数无新增。 |
| 提交前超时 | 注入发送前超时，原调用返回 `COMMIT_UNKNOWN`。另一会话按相同请求重试并提交，后续重放返回该回执。 |
| 重放约束 | 同键异参返回 `CONFLICT`。在单元测试中，已到期的租约无法重放旧回执，返回 `LEASE_LOST`。 |
| PostgreSQL 暂存与重放 | ScyllaDB 命令实现通过模拟存储生成归档，经 PostgreSQL 16 真库和 TLS `verify-full` 完成暂存及心跳回执重放。目标在写入栅栏生效时返回原任务版本、进度及租约截止时间，异参返回 `CONFLICT`。 |

本地单节点六项原生用例经 Go 竞态检测通过。三成员 TLS、RF3 通过同套六项用例，并实际停止第三成员，验证其他成员完成到期回收与接力，然后恢复第三成员并清理 keyspace。真实跨库切换另见 [ScyllaDB 冻结归档与真实跨库切换](#scylladb-冻结归档与真实跨库切换)。

[原生 CQL 复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 原生对象回收与读者保护

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。在开发单节点和同主机三成员 TLS、RF3 上，从独立 CQL 会话复验以下场景。

| 验收场景 | 观察结果 |
| --- | --- |
| 写入完成暂存但尚未发布 | 第二个会话启动回收被拒绝。原生 CQL CAS 随后成功发布新根。 |
| 已登记读者与回收并行 | 旧根和当前根仍可在打开的读视图中查询。新的读视图和写入被回收栅栏阻止。候选列表只包含已过水位且不可达的中间根。 |
| 删除发送前模拟中断 | 返回 `COMMIT_UNKNOWN`。第二个会话可见未完成批次，无法结束回收。按原批次接手后完成真实 CQL 条件删除。重试返回同一回执。 |
| 原节点内容再次发布 | 相同摘要对应新写入代次。原生 CQL 拒绝携带旧代次的迟到删除，任务仍可读取。 |

本地单节点新用例通过 Go 竞态检测。三成员真实用例约 10 秒。旧的任务到期候选和目录重建由模拟存储用例逐项核对，真实库任务到期及接力证据见 7.3。全套跨主机故障和负载仍由后续任务跟踪。

[原生 CQL 复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 冻结归档与真实跨库切换

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004 与真实 PostgreSQL 16.15 TLS。`TestLiveScyllaPostgresTransfersFrozenTenant` 使用隔离单节点 ScyllaDB 和空 PostgreSQL 测试库。

| 验收场景 | 观察结果 |
| --- | --- |
| 冻结、重连及归档 | 新的原生 CQL 会话从持久记录恢复同一冻结代次。另一会话无法提交新任务。归档缺少根节点时，跨库投影返回完整性错误。 |
| 暂存、封存及激活 | PostgreSQL 暂存期拒绝新写入。ScyllaDB 封存绑定经验证的目标，原冻结凭证无法解冻。目标消费源端证明后接管写入。 |
| 回执延续 | PostgreSQL 返回原领单令牌、租约代次和原心跳响应。测试核对同一租户另一项目在迁移后可读。 |
| 激活后的新建任务 | 首轮真实用例失败，省略标签的任务被 PostgreSQL 存为 `NULL`，触发非空约束 `23502`。修复后按空数组落库，同一用例通过。 |

真实跨库用例经 Go 竞态检测通过，修复后单项耗时 1.55 秒。同引擎单节点另验证了真实文件往返、缺节点拒绝、恢复增加存储代次及重复恢复返回同一提交头。

同主机三成员 TLS、RF3 另复验同引擎恢复。源和空目标 keyspace 建成并冻结源后，实际停止第三成员。剩余两员完成文件导出、缺节点拒绝及恢复，重放命令返回同一目标头。第三成员重新加入后，独立 CQL 会话复核恢复后的权威根，然后清理 keyspace。离线恢复用例耗时 29.09 秒。跨主机故障域及 Hub 服务层真库合同继续由 7.6 和发布门禁跟踪。

[本地复验入口](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 热点租户建单基线

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。20 个 Agent 经两个原生 CQL 会话同时向一个租户项目提交各四个请求，共 80 次。p95 统计首轮直接收到成功应答的请求。测试随后从权威根核对每个请求回执和事件，确认已发布写入与回执逐项对应，拒绝把未知提交计作成功应答。

首轮在激烈争用中复现已提交建单却返回底层 `ErrHeadChanged` 的情况。确定性用例让主提交完成、回读得到原回执，随后阻止释放读保护。修复后返回 `COMMIT_UNKNOWN`，客户端可保持原请求键重试。同一请求只发布一个建单事件。

| 环境 | 直接成功应答 / 确认提交 | 成功应答 p95 | 提交头 CAS / 竞争 | 节点插入尝试 | 可回收候选 |
| --- | --- | --- | --- | --- | --- |
| 开发单节点，Go 竞态检测 | 3 / 8（其余 5 份稳定回执回读确认） | 1.447 秒 | 19 / 11 | 1,411 | 1,323 |
| 同主机三成员 TLS、RF3 | 3 / 11（其余 8 份稳定回执回读确认） | 893.5 ms | 21 / 10 | 1,419 | 1,335 |

单节点 72 个请求返回 `CONFLICT`，5 个返回 `COMMIT_UNKNOWN`。回收水位为 `2026-12-03T06:56:49.117Z`，可达节点 249。三成员 69 个请求返回 `CONFLICT`，8 个返回 `COMMIT_UNKNOWN`。回收水位为 `2026-12-03T06:59:43.382Z`，可达节点 273。节点插入尝试计入竞争失败的暂存写。两个样本的成功应答均只有三次，容量测试未达到写入 p95 小于 50 ms 的目标。Hub 服务合同和一万任务首屏仍待验收，ScyllaDB 继续标记候选。

[热点复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 热点争用定位与写入排队

2026-12-03（北京时间）。Apple M4 Pro 12 核、24 GB，Docker VM 12 vCPU、约 8 GB。沿用 20 个 Agent、双原生 CQL 会话、同一项目、80 次建单。新增保护记录 CAS、保护记录冲突和节点读取三项观测。

| 单节点阶段 | 直接成功应答 / 确认提交 | 成功应答 p95 | 保护记录 CAS 冲突 | 提交头 CAS 冲突 |
| --- | --- | --- | --- | --- |
| 基线两轮 | 3–5 / 9–10 | 3.251–3.842 秒 | 1,701–1,850 | 11 |
| 命令内缓存和保护记录排队，两轮 | 17–19 / 17–19 | 6.679–8.300 秒 | 0 | 200–203 |
| 加入会话内写入排队 | 65 / 65 | 5.157 秒 | 0 | 60 |
| 以完整租户键隔离写入队列 | 68 / 68 | 5.835 秒 | 0 | 52 |

基线两轮保护记录 CAS 分别尝试 2,132 和 1,967 次，约 87% 冲突。仅调整保护记录后，更多请求进入节点暂存，提交头冲突才成为主要失败来源。最终单节点构建记录 5,335 次节点插入尝试、12,140 次原生节点读取和 604 次保护记录 CAS，12 次 `CONFLICT`。可达节点 729，按水位 `2026-12-03T07:10:27.525Z` 有 4,341 个回收候选。原请求回执和任务事件逐项相符。各轮 p95 使用各轮直接成功应答计算，样本数随成功率变化。

单元测试验证同一命令重复读取使用已校验节点、读到的值无法污染缓存、等候中的请求可取消，以及不同租户的写入队列独立。保护范围、准备发布记录与授权校验继续由数据库提交路径保证。

同主机三成员 TLS、RF3 的完整故障套件通过，包含实际停一员后的租约接力与分库归档恢复。会话排队的首轮压测取得 70/80 次直接成功应答，p95 为 2.823 秒。更换为完整租户键队列后，独立重跑同样负载仍为 70/80 次，p95 为 6.068 秒。最终轮保护记录 CAS 尝试 570 次、冲突为零，提交头 CAS 114 次、冲突 44 次。节点插入尝试 4,944 次，原生节点读取 11,154 次。可达节点 745，按水位 `2026-12-03T07:11:30.144Z` 有 4,123 个回收候选。最终单节点构建复验通过完整原生功能套件，三成员的最终版本复跑范围为热点场景。负载验收仍未达到 50 ms 目标，保留候选状态。

## ScyllaDB 并行节点暂存与发布屏障

2026-12-03（北京时间）。Apple M4 Pro 12 核，Docker VM 12 vCPU、约 8 GB，ScyllaDB 2025.1.17，三成员同机 TLS、RF3。两组真库测试运行同一负载，并行版本只调整新节点暂存和回读。

| 工作负载 | 原版直接成功应答 | 并行版直接成功应答 | 原版 p95 | 并行版 p95 |
| --- | --- | --- | --- | --- |
| 单 Agent 顺序建单 | 40/40 | 40/40 | 111.9 ms | 44.8 ms |
| 20 Agent，双 CQL 会话 | 65/80 | 70/80 | 2.816 秒 | 1.540 秒 |

每轮从权威根核对写入及事件。热点用例另外核对原始请求回执。热点样本的 p95 统计成功应答，样本数随成功率变化。提交头争用从 61 次降到 40 次，保护记录 CAS 冲突两轮均为零。并行版记录 4,890 次节点插入、11,072 次原生节点读取及 4,104 个回收候选，水位为 `2026-12-03T07:15:00.521Z`。

TDD 首先复现两个独立叶节点无法同时进入写入。并行后测试暂停其中一个节点的回读，权威头保持旧位置，直到全部节点确认。单节点回读失败返回 `ErrNodeIntegrity`，不写入权威头，并释放已确认未发布的暂存保护。单 Agent 的结果是低争用参考。第 7.6 项的热点目标仍待验收。

最终实现通过同机三成员的八项原生合同，以及真实停止并恢复第三成员的两项租约与归档故障复验。使用 Go 竞态检测，另通过单节点原生套件与真实 PostgreSQL 16 TLS 切换用例，核对原回执重放及目标接管后的新建任务。普通 Go 全量测试、构建与 OpenSpec 严格校验通过。

[真库复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 项目看板与读取授权

2026-12-03（北京时间）。原生 ScyllaDB 实现 `RuntimeProjectViews`，包括传输身份解析、项目列表、看板快照、任务摘要与事件流授权。

| 验收场景 | 结果 |
| --- | --- |
| 发布读屏障 | 独立 CQL 会话在候选根已暂存时读到空看板及原游标。同请求并发发布后，只看到获胜批次的任务、依赖和新游标。按变更过滤的列表只返回对应清单的任务。 |
| 项目目录与旧数据 | 单元测试从没有目录的旧根列出项目。创建项目后目录随项目一次发布。Owner 能查看完整列表，项目凭证只返回实际绑定的项目。撤销授权后新读取失败。 |
| 通道与精确任务权限 | MCP 任务级凭证能解析身份并读取指定任务。REST、看板、项目列表及事件流仍按各自权限判定。读取任务、恢复上下文或历史检查点时，预先传入另一任务的读取上下文无法扩大权限。 |
| 归档及跨库 | 目录缺项时拒绝投影。单节点 ScyllaDB 到 PostgreSQL 16 TLS 切换用例继续通过，保留原回执和项目数据。 |

单节点 ScyllaDB 和 PostgreSQL 切换用例通过 Go 竞态检测。同机三成员 TLS、RF3 的完整原生套件通过，实际停止并恢复第三成员时的租约接力与归档恢复继续通过。以上证据覆盖原生存储视图。Hub 服务的命令、注册、规则、图谱和 Runner 接线仍分别跟踪。

单节点容量样本通过五份原生 OpenSpec 清单导入 10,000 条任务。独立 CQL 会话的快照返回 10,000 条任务、9,995 条依赖和游标 5，读取耗时 14.759 秒。样本耗时只计 `SnapshotRuntimeProject` 的存储层全量读取，未达到一万任务首屏 500 ms 所需的容量。看板 HTTP、SSE 与浏览器首屏验收继续由 7.6 跟踪。

[一万任务复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 看板分区批读

2026-12-03（北京时间）。ScyllaDB 2025.1.17。同一用例通过五份 OpenSpec 清单导入 10,000 条任务，独立会话读取 9,995 条依赖与游标 5。`SnapshotRuntimeProject` 从读取开始计时。

| 单节点阶段 | 全量快照 | 逐点节点读取 | 批读轮数 |
| --- | --- | --- | --- |
| 基线 | 14.759 秒 | 未登记 | 未使用 |
| 批量读取任务路径 | 1.065 秒 | 814 | 14 |
| 继续合并目录页路径 | 527.9 ms | 77 | 31 |

批读请求按同一租户和同一节点桶分组。用例核对缺失或损坏节点时不返回部分看板，以及各目录页只需预读一次。单节点原生功能合同与 Go 竞态检测通过。批读版同机三成员 TLS、RF3 的首次规模复测在导入最后 2,000 条任务时遇到未确认的节点插入，未开始快照计时。加上同一内容地址的有限条件重试后，同机三成员复测成功导入全部任务。快照读取 **979.3 ms**，逐点读取 79 次，批读 30 轮，读取 27,786 个节点，任务数、依赖数及游标与单节点一致。单节点和三成员样本都测量存储层全量快照，浏览器首屏 500 ms 和热点写入门槛继续跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 任务备注与释放

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点、两个独立 CQL 会话和 PostgreSQL 16 TLS 临时测试库。

| 场景 | 观察结果 |
| --- | --- |
| 任务备注 | Agent 进度备注、租约续期、活动时间、项目事件和原请求回执随同一根发布。模拟提交前超时返回 `COMMIT_UNKNOWN`。重试成功后只登记一条事件，同键异参返回冲突。 |
| 手动释放 | Owner 必须提供查看时的任务版本与租约代次。Agent 必须持有当前租约。释放同时清除租约及恢复票据，推进任务版本并追加审计备注。已有请求在任务重新领取后仍返回原始结果，替换租约有效。 |
| 真库切换 | 备注与释放各模拟一次 CQL 提交后应答丢失。独立会话推进后续根，原请求从已发布回执恢复，两类命令各新增一条事件。用已有发布恢复流程处理两条在途登记，再冻结、暂存、封存和激活。PostgreSQL 复读两类原始响应，归档无未知记录，目标继续接受新任务。 |

本轮覆盖原生存储接口及跨库回执。任务编辑、依赖与排序、Runner 接线、完整 Hub 服务及团队容量仍由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 任务编辑与依赖变更

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点、双 CQL 会话和 PostgreSQL 16 TLS 临时测试库。

| 场景 | 观察结果 |
| --- | --- |
| 并发编辑 | 一个会话暂存旧版本时，另一个会话仍读到已发布任务和原游标，并提交获胜版本。旧请求返回 `VERSION_CONFLICT`。项目只新增一个事件，获胜请求重放返回原响应。 |
| 字段与角色 | 单元测试核对标签去重、同值编辑不推进版本、异参重放冲突、Owner 可设置阻塞与人工任务，以及普通 Agent 的拒绝。绑定任务的 MCP 凭证只可更新该任务，依赖编辑需要项目写权限。 |
| 依赖与清单 | 单元测试停用导入边，新增人工边，拒绝闭环及依赖未满足时的领单。重导同一清单保留人工调整、任务版本及原请求回执。同机三成员 TLS、RF3 中，双会话尝试加入反向依赖，已暂存的旧请求因成环被拒，项目仅新增一条依赖事件。 |
| 跨库回执 | 源任务编辑在提交后模拟丢失应答。源归档切换至 PostgreSQL 后，任务编辑和依赖操作均返回原响应。直接读取目标库记录，原 OpenSpec 边仍为停用，来源字段为 `openspec`。 |

同机三成员 TLS、RF3 全套原生合同通过 Go 竞态检测。实际停止第三成员后，租约接力及冻结归档恢复复验通过，第三成员重入后清理测试数据。Go 全量测试、构建、存储竞态检测与 OpenSpec 严格校验通过。当前验收覆盖原生存储接口。队列排序、Runner 接线、完整 Hub 服务和团队容量继续由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 队列排序

2026-12-03（北京时间）。单节点 ScyllaDB 2025.1.17 与 PostgreSQL 16 TLS 真库完成切换复验。

| 场景 | 观察结果 |
| --- | --- |
| 同组排序 | 移动和锚点同时检查版本。修改后只推进实际换位任务的版本，旁边不同状态的任务保持原槽位。重复请求返回原应答，已在目标位置的新请求不新增事件。看板与下一项领单读取同一顺序。 |
| 锚点竞争 | 同机三成员 TLS、RF3 中，第二个会话在排序暂存期间读取原看板并修改锚点。旧排序返回 `VERSION_CONFLICT`。重新读取版本后排序成功，只新增一个排序事件。 |
| 跨页与重建 | 单元测试将第 130 项移到头部。索引重建和跨库投影重放移动，创建坐标保持原值。从历史删除第二个分段后，两种恢复路径均拒绝处理。 |
| 跨库切换 | 源发布排序后故意丢弃一次 CQL 应答，独立会话推进根后可读回原回执。冻结、暂存、封存及激活完成后，PostgreSQL 返回相同回执，计划列表与下一次领单遵循调整后的顺序。 |

Go 全量测试与构建、存储层竞态检测及 OpenSpec 严格校验通过。三成员全套复验首次达到累计两分钟限制，当时最后一项仍在等待临时库的 schema 一致性。整套功能测试调整为三分钟后通过，单项副本演练的超时和性能验收阈值保持原值。真实停止第三成员后的租约接力与归档恢复复验通过。当前验收覆盖原生存储命令。Runner 接线、完整 Hub 服务和团队容量继续由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 分支清单与权限

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点双 CQL 会话与 PostgreSQL 16 TLS。

| 场景 | 观察结果 |
| --- | --- |
| 清单版本 | 单元测试核对空仓库、全量替换、已删除分支、更新后的提交 ID、默认分支和旧版本冲突。真实 CQL 应答丢失且租户根被后续写入推进后，命令返回 `COMMIT_UNKNOWN`。独立会话读回已发布的完整版本。 |
| 权限及事件 | Owner 可以发布清单及替换策略。受限 Agent 只能读到获授权分支。禁止跨项目授予，隐藏未获授权的默认分支。并发撤权成功后，旧的权限替换返回版本冲突，仅新增一条审计事件。 |
| 损坏数据 | 单元测试移除策略中仍引用的 Agent 授权记录。受限读取与归档投影均返回错误。 |
| 跨库切换 | PostgreSQL 接管后，Owner 读到原清单版本、默认分支、提交 ID、观测时间及策略版本。Agent 只读到原获授权的功能分支，默认分支保持隐藏。 |

同机三成员 TLS、RF3 通过完整原生套件，覆盖并发分支权限替换。分别停止第三成员复验租约接力与冻结归档恢复，两个用例均通过。Go 全量测试、构建、存储竞态检测与 OpenSpec 严格校验通过。当前验收覆盖原生分支元数据和权限。ScyllaDB 的代码图谱、完整 Hub 服务与团队容量仍由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 图谱构建记录

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点双 CQL 会话与 PostgreSQL 16 TLS。

| 场景 | 观察结果 |
| --- | --- |
| 默认分支与预期提交 | Owner 预约当前观测的默认分支或指定分支，构建保存完整 Git 提交和索引配置。普通 Agent 无权预约或读取构建详情。两个独立 CQL 会话在暂存时竞争，原分支头过期后返回版本冲突，刷新后同配置复用构建 ID。 |
| 分支删除与迟到失败 | 单元测试删除分支时同步移除当前目标，保留历史构建。分支重新出现时可以准备新构建。迟到的失败只能修改原构建，后续默认分支继续复用自己的构建 ID。当前构建失败后可以为同一提交重新准备。 |
| 跨库切换 | 默认分支的待构建记录和获授权功能分支的失败记录随归档转移到 PostgreSQL。目标返回同一构建 ID、提交、配置和失败代码，分支状态继续按当前权限读取。 |
| 归档完整性 | 单元测试移除目标引用的构建记录，归档投影拒绝接收该目标。 |

同机三成员 TLS、RF3 全套原生复测通过。分别停止第三成员验证租约接力和冻结归档恢复，两个用例均通过。Go 全量测试、构建、存储竞态检测与 OpenSpec 严格校验通过。本轮覆盖图谱构建元数据。实际 CodeGraph 产物发布、按提交读取、加密对象和完整 Hub 服务继续由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 加密图谱产物

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点、两个独立 CQL 会话及共享文件 BlobStore。

| 场景 | 观察结果 |
| --- | --- |
| 真实 CodeGraph | 用两个实际 Git 提交构建 CodeGraph 1.5.0 图谱。两个 CQL 会话先发布新提交，随后提交旧产物。默认分支保留最新快照，旧产物可按原提交读取。抓取并核对实际密文信封、密钥 ID 与对象摘要。 |
| 授权与修复 | 单元测试在 Blob 读取开始后撤权，调用返回禁止访问且正文为空。删除测试密文后读取失败。重新提交同一产物能修复密文，并保留快照 ID、内容摘要和创建时间。 |
| 分支回退 | 发布旧构建时，当时的分支 head 已改变，只生成历史快照。分支回到该提交后重新准备，复用原构建并把已完成快照设置为当前指针。 |
| 元数据归档门禁 | 原元数据归档遇到外部图谱对象引用会明确失败，避免产生缺失对象的备份。已有构建记录的 PostgreSQL 切换继续通过。 |

同机三成员 TLS、RF3 用固定图谱产物复验相同的加密发布和历史读取，完整原生套件通过。分别停止第三成员后，租约接力和冻结归档恢复继续通过。Go 全量测试、构建、存储竞态检测、vet、静态检查及 OpenSpec 严格校验通过。本轮验收覆盖原生 ScyllaDB 图谱发布、访问和加密对象。包含图谱对象的备份及跨库切换、对象回收、完整 Hub 服务和团队容量验收继续由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 图谱对象备份与恢复

2026-12-03（北京时间）。单节点 ScyllaDB 2025.1.17、两个真实 keyspace、独立源和目标 BlobStore 目录。

| 场景 | 观察结果 |
| --- | --- |
| 真实 CLI | 生成实际 Git 提交的 CodeGraph 产物，经独立备份密钥加密导出新版归档。在空对象目录执行恢复后，按原提交读回同一快照 ID 和完全一致的图谱字节。 |
| 恢复门禁 | 篡改或缺失图谱密文、缺失对象目录配置、相同密钥 ID 对应错误密钥时，恢复在目标根发布前失败。正确的图谱对象写入后才发布新存储代次。 |
| 幂等和兼容 | 同一包重复恢复保留恢复时的存储代次。原纯元数据归档仍使用格式 1，已有构建记录的 PostgreSQL 切换继续通过。 |
| 三成员故障复验 | 同机 TLS、RF3 的原生套件通过。实际停止第三成员后，剩余两个成员完成归档导出、核验和恢复，恢复后读回加密图谱对象。第三成员重新加入后清理测试数据。 |

Go 全量测试与构建、ScyllaDB 和 PostgreSQL 存储竞态检测、vet、静态检查及 OpenSpec 严格校验通过。本轮覆盖 ScyllaDB 同引擎图谱备份与恢复。含对象的跨库重封、对象回收、完整 Hub 服务和团队容量仍由 7.6 跟踪。

[复验命令](../../../mantis/deploy/scylladb/README.md#租户提交与授权复验)

## ScyllaDB 到 PostgreSQL 图谱切换

2026-12-03（北京时间）。单节点 ScyllaDB 2025.1.17、PostgreSQL 16.15 TLS、CodeGraph 1.5.0。CLI 重封两个真实 Git 提交的图谱产物，分别使用源图谱、目标图谱及备份包密钥。

| 场景 | 观察结果 |
| --- | --- |
| 备份、暂存与激活 | 实际执行 `db-backup`、`db-scylla-stage` 和 `db-scylla-cutover seal/activate`。目标暂存写入两个快照和两个构建。重复暂存返回同一个目标 ID。 |
| 默认分支与历史 | 切换后默认分支解析最新快照。迟到图谱可按原提交读取。两个目标快照都保留原 ID，解密后的内容与源字节完全一致。 |
| 密钥与缺失对象 | 缺失源图谱密钥或密钥 ID 相同但材料错误时，暂存失败且目标未留下租户。读取目标密文头确认使用目标密钥。暂时移走一个目标对象后，封存校验失败。恢复文件后成功封存及激活。 |
| ref 授权 | 原 Agent 只有 `feature/allowed` 权限，查询主分支历史提交不返回快照。给主分支快照指定这条获准分支同样无法读取图谱。 |

本次验证覆盖 ScyllaDB 到 PostgreSQL 的图谱切换和原有纯元数据切换。ScyllaDB 图谱对象回收、完整 Hub 服务和团队容量仍由 7.6 跟踪。

[CLI 和复验命令](../../../mantis/deploy/scylladb/README.md#含代码图谱的-postgresql-切换)

## ScyllaDB 图谱对象回收

2026-12-03（北京时间）。单节点 ScyllaDB 2025.1.17、独立 CQL 会话和同机共享对象目录。用 CodeGraph 1.5.0 生成两个真实 Git 提交的图谱。

| 场景 | 观察结果 |
| --- | --- |
| 预览与实际回收 | 预览报告两个候选，保留文件。执行删除一个过龄孤立密文和一个中断暂存文件。近期孤立密文继续保留。 |
| 当前及历史图谱 | 执行后仍可按两个提交精确读回源图谱字节。回收期间提交头未移动。 |
| 旧根保护 | 修复图谱后，旧密文只被另一个会话固定的旧根引用。首次执行保留该文件。该会话释放旧根后，下一次执行恰好删除该文件。 |
| 并发与权限 | 普通 Agent 无权执行。共享图谱锁或冻结备份存在时停止回收。在途回收代次挡住新租户写入，通用节点回收无法结束图谱代次。 |
| 中断续跑 | 先通过一个会话登记代次，再由真实 CLI 以同一操作续跑。变更批次上限被拒绝。正常结束释放回收代次。 |
| 完整性 | 模拟存储中的固定旧根缺失会终止执行，原候选文件仍在。释放旧根后重试可正常回收。 |
| 三成员故障复验 | 同机 TLS、RF3 的 15 个原生用例通过。实际停止第三成员后，剩余 quorum 续用原回收代次，只删除过龄孤立密文。停机期间及成员重入后均读回受保护的图谱。租约接力和冻结归档恢复故障用例也通过。 |

Go 全量测试与构建、存储和对象适配器竞态检测、vet、静态检查、ShellCheck 与 OpenSpec 严格校验通过。本次覆盖图谱对象回收及并发保护。完整 Hub 服务和团队容量仍由 7.6 跟踪。

[CLI 和复验命令](../../../mantis/deploy/scylladb/README.md#回收图谱对象)

## ScyllaDB Hub 任务服务

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点开发夹具。两个同机独立 `mantis-hub serve` 进程通过原生 CQL 访问同一租户。使用独立 Agent 和 Reviewer 凭证，以及实际的 Git 工作区和 CodeGraph。

| 场景 | 观察结果 |
| --- | --- |
| 启动审计 | 空 keyspace 的 `audit` 模式拒绝监听。`auto` 应用 CQL 001–004。另一个进程以 `audit` 启动并读到相同版本。`db-status` 逐版返回摘要和记录时间。现有租户拒绝错误的 Owner 凭证。 |
| 并发领单 | 两个进程接收不同 Agent 对同一任务的领单。一次成功，一次返回 409。另一个进程能读取当前身份及有效租约。 |
| 掉线和检查点 | 原 Hub 进程退出。夹具只将该任务租约截止时间前移，存活进程用正常回收流程产生 `lease_expired`，SSE 可读。另一 Agent 续领进入下一代次，恢复检查点。旧代次心跳返回 `LEASE_LOST`。 |
| 审核及清单 | 普通 Agent 自审返回 403。独立 Reviewer 审批后，真实 CLI 预览并写回 `tasks.md`。仅获批条目被勾选，原 CRLF 保留。待回写清空，后续新进程读回 `done`。 |
| MCP、stdio 与图谱 | 实际 MCP HTTP 工具和 Hub stdio 代理读写同一任务。真实 CodeGraph 通过一个进程发布，从另一个进程按符号读回原 Git 提交。 |
| 权限与发现 | 跨项目读看板返回 403。普通 Agent 的工具列表隐藏审核操作，未接入的模块不进入工具列表。在一个 Hub 撤销 Agent 后，另一个 Hub 拒绝原凭证。 |

PostgreSQL TLS 真库另外复验了共享路由在撤权后的 MCP 发现，以及被撤销的细粒度编辑和规则权限。Go 全量测试与构建、MCP 和 ScyllaDB 存储的定向竞态测试、集成标签编译、vet、静态检查和 OpenSpec 严格校验通过。全量 Hub 竞态运行在 SQLite 夹具迁移期间按本轮验证时间停止。ScyllaDB 完整服务模块、生产等效部署和团队容量继续由 7.6 跟踪。

[启动和复验命令](../../../mantis/deploy/scylladb/README.md#启动-hub-任务服务)

## ScyllaDB 真实 Runner 派发

2026-12-03（北京时间）。ScyllaDB 2025.1.17 单节点，当前 Hub 与真实原生终端 Runner。首轮发现大写派发键被执行平台拒绝。新派发改为共用小写键生成规则后，六项真实 Runner 复验通过。

| 场景 | 观察结果 |
| --- | --- |
| 正常成功 | 实际终端执行输出回到原任务，原任务进入审核。独立 Reviewer 审批后仍可查询同一运行 ID 及证据。真实 CLI 写回获批的 `tasks.md` 条目。重复派发返回原回执。 |
| 丢失创建回执 | 执行平台提交后丢弃创建响应。Hub 以原派发键保存待核对状态。重启后后台找回同一个运行，执行平台只有一条运行记录。 |
| 失败与取消 | 失败记录及输出落到原任务，任务转为阻塞。活动运行的取消意图先保存，随后重启 Hub 并完成平台取消。普通编辑无法跳过 Runner 控制。 |
| 结果迟到和撤权 | 撤销原 Worker 后保留 Runner 结果及占用。平台不可核验时拒绝释放。恢复核验后，重复释放同一原尝试保持幂等。 |
| 创建前封存 | 对未创建运行的派发先登记取消，再封存原键。Owner 核对不会启动运行。核对终态后允许重新排队，执行平台仍为零条运行。 |
| 租约与绑定 | 定向竞态测试确认过期 Runner 占用仍挡住回收和人工释放。处理权被接管后，旧 Worker 写回被拒。停用绑定阻止旧版本启动。 |

Go 全量测试、构建、ScyllaDB、MongoDB 及 PostgreSQL 存储竞态测试、vet 和静态检查通过。PostgreSQL TLS 真库与真实 Runner 的断回执用例也通过，验证共享出站处理器仍按原键恢复。

[真实 Runner 复验命令](../../../mantis/deploy/scylladb/README.md#runner-派发)

## ScyllaDB 自动 Runner 派发

2026-12-03（北京时间）。对 `9b2829db4b72` 及当前工作树构建。ScyllaDB 2025.1.17 单节点与 CQL 004，两个 Hub 进程共用 keyspace，实际原生终端 Runner 运行测试脚本。

| 验收项 | 观察结果 |
| --- | --- |
| 默认和权限 | 新项目保持关闭，待办尝试为 0。Owner 可启用，Worker 配置被拒。 |
| Runner 就绪 | 不可用时待办状态和尝试次数不变，平台创建请求数为 0。 |
| 并发与断回执 | 两个 Hub 竞争，Runner 恢复后平台只收到一次创建。提交后丢弃创建响应，保留一个原运行。 |
| 停用与重启 | 停用策略、添加第二项待办并重启 Hub。原运行通过原派发键对账并进入审核，第二项仍为待办，尝试为 0。派发详情保留自动来源和原运行 ID。 |
| 审核与回写 | 独立 Reviewer 批准，原运行 ID 和终端输出仍可查。CLI 将获批条目写回 `tasks.md`。 |
| 版本与授权 | 存储竞态测试验证两会话仅预占一项，停用并重新启用后旧代次无法启动，已存在运行仍可结算。仅 MCP 通道凭证无法用于派发。撤销项目授权或全局 Agent 权限会停用对应策略。项目恢复授权后需签发新凭证，并由 Owner 启用。 |

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
cd mantis
go test -race -count=1 ./hub/storage/scylladb ./hub/storage/postgres ./hub/storage/mongodb
```

真实夹具通过 ScyllaDB Hub 任务基线和七项 Runner 用例。新增的两项自动派发存储测试在竞态检测下重复 20 次通过。Hub Go 全量测试、构建、vet 及 OpenSpec 严格校验通过。

## ScyllaDB 到 PostgreSQL Runner 历史切换

2026-12-03（北京时间）。使用 ScyllaDB 2025.1.17 单节点和两个原生 CQL 会话。目标使用 PostgreSQL 16.15、TLS `verify-full` 和现有 SQL 044。专项测试通过存储观察入口登记结果，上一节的运行夹具另行验证了真实 Runner 执行。

| 验收项 | 观察结果 |
| --- | --- |
| 未结算保护 | 持有占用的活动派发和撤权后的迟到结果分别使目标拒绝暂存。失败暂存后目标租户数为零。 |
| 封存和激活 | 对账及释放后，CLI 加密备份和离线预检识别两条绑定、一条自动策略、三条终态执行。两次暂存返回同一目标和计数。独立源会话可查询到冻结记录，随后通过 CLI 封存和激活。 |
| 回执和证据 | 改名与绑定升级后，原 Agent 在目标仍可重放原手动请求。旧标题、执行输入、原派发键、运行 ID 和绑定快照一致。变参重放冲突。两条执行的原始证据从任务详情读取。 |
| 控制与占用 | 目标的自动运行保留原来源，手动重放入口返回未找到。旧策略绑定无法调度待办，Owner 重新选择当前版本后可发现新工作。导入历史对应的出站与占用均为零。旧失败任务只能经核验的 Runner 重试回到待办。 |
| 归档完整性 | 删除 Runner 任务引用后，即使归档节点可读，迁移投影依然拒绝。 |

```sh
MANTIS_SCYLLADB_TEST_LOOPBACK=1 go -C mantis test -race \
  -tags=scylladb_integration,postgres_integration ./hub/storage/scylladb \
  -run '^TestLiveScyllaPostgresTransfers(FrozenTenant|RunnerHistory)$' -count=1 -v
```

复验使用两个独立的空 PostgreSQL TLS 测试库，通过 `MANTIS_POSTGRES_SCYLLA_LIVE_TEST_DSN` 和 `MANTIS_POSTGRES_SCYLLA_RUNNER_TEST_DSN` 配置。Hub Go 全量测试、构建、vet 及三库存储竞态通过。仓库根模块的全量 macOS 测试出现沙箱镜像构建超时和环境差异。Runner 工作区的 Git 忽略和路径用例在隔离配置后复验通过。完整真库合同及容量仍由 OpenSpec 7.6 跟踪。

重跑真实 Runner 时，两个 Hub 在回执暂不可查期间重复提交未确认状态，任务导入一度用完提交重试。修正后，同一状态重复观察时租户根版本保持不变，未确认派发间隔一秒重新查找。Owner 取消会提前处理未被领取的派发。五轮定向竞态测试以及七项真实 Runner 复验均通过，覆盖任务导入、原运行恢复和创建前封存。

## ScyllaDB 记忆目录与搜索

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。单节点上启动两个 Hub 进程，通过 REST 和 MCP 查询同一个项目的加密记忆。

| 验收项 | 观察结果 |
| --- | --- |
| 多进程分页 | 一个 Hub 获取游标，另一进程继续查询。两条项目记忆各返回一次。换 Agent 后使用该游标被拒。 |
| 作用域与查询 | 另一名 Agent 查询不到私有记忆，也无法读取文件备份作用域。相同时间戳按坐标排序。三字符词元候选须经原正文匹配，词元齐全但正文不包含查询的记录未命中。 |
| 导出与删除 | 根据同一权限与过滤条件导出 JSONL 和 Markdown。Markdown 第二页由另一实例返回。删除后新搜索、目录和导出遵循该记忆的删除水位。 |
| 旧数据与重建 | 定向竞态测试验证旧格式记忆无需手动回填即可查阅，首次修改保存完整目录。缺失检索投影时回查授权正文。Owner 重建恢复共享词元，普通 Agent 的重建请求被拒。 |

两项定向竞态测试重复运行 15 次通过。全量 Hub Go 测试、构建、vet 及 ScyllaDB、PostgreSQL、MongoDB 存储竞态通过。单节点七项存储合同与七项真实 Runner 回归均通过。

同机三成员、三个机架标签、TLS 和 RF3 通过 16 项原生用例及 4 次副本停机演练。记忆用例在第三成员实际停止后，使用保留旧读取密钥的新密钥环读取旧版本、重建索引、发布新版本并删除。另一条独立 CQL 会话核对索引版本和查询结果。第三成员在清理前重新加入，单次记忆停机用例用时 18.17 秒。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
go -C mantis test -race -count=15 -run '^TestScyllaMemoryCatalog' ./hub/storage/scylladb
bash e2e/mantis/scylladb-team-atomicity.sh
```

## ScyllaDB 记忆文件同步

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004 单节点，两个独立 Hub 进程连接同一库。

| 验收项 | 观察结果 |
| --- | --- |
| 并发与冲突 | 两次写入引用同一个基线，发布一个新版本并保留一个待审候选。另一个实例读到基线、冲突时版本及候选。重复候选只保留一条待审记录。 |
| 审核与重放 | 审核版本落后时返回 409。按当前版本合并后只发布一次，另一个实例重放原决定得到相同结果。更改同请求 ID 的输入被拒。 |
| 备份与恢复 | 真实 `memory-sync` 客户端在空工作区恢复合并版本。删除后相同版本的上传进入待审，Owner 明确确认删除状态后可恢复为新版本。已删除的旧版本返回 404。 |
| 权限与密文 | 普通 Agent 的文件详情和版本头请求被拒，工具清单不展示文件工具。定向存储测试验证候选绑定租户、项目与冲突坐标。原始候选记录与回执没有明文正文，提交后应答丢失时可从另一实例找回原决定。 |

单节点双 Hub 的任务传输和七项真实 Runner 回归通过。独立重跑七项共享存储合同，结果为 7 通过、0 失败、0 跳过。ScyllaDB 的跨库转换和热点容量继续跟踪。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
go -C mantis test -race -count=12 -run '^TestScyllaMemoryFile' ./hub/storage/scylladb
```

## ScyllaDB 文件版本固定与保留

2026-12-03（北京时间）。ScyllaDB 2025.1.17、CQL 004。单节点的两个 Hub 进程通过 REST 和 MCP 复验固定、解除固定、预览及显式清理。普通 Agent 请求被拒。已删除版本无法固定。

| 验收项 | 观察结果 |
| --- | --- |
| 保留范围 | 测试夹具只调整文件版本时间。预览发现 3 条旧版本且保持正文。固定后分批清理，最新版本、近期版本、固定版本、删除水位及待审和已审冲突引用均保留。 |
| 双会话并发 | 解除固定后两个独立会话同时执行，报告分别为 2 和 0。旧读根可继续读取原版本，新读取和原写入回执均返回未找到。 |
| 后续同步 | 客户端从已清理基线提交离线草稿，冲突详情保留基线编号、冲突时版本及候选。Owner 可以审核并发布新版本。同租户另一项目的版本保持原样。 |
| 停机验证 | 同机三成员 TLS、RF3，在第三成员真实停止后复验固定、清理、并发与读回。成员重新加入后才清理测试 keyspace。定向停机用例耗时 18.92 秒。 |

Hub 全量 Go 测试、vet、构建及七项真实 Runner 回归均通过。

清理只更新当前根。受保护的旧根仍可读，物理节点回收遵循独立的水位与读保护。知识跨库转换和团队容量继续由 OpenSpec 跟踪。

```sh
go -C mantis test -race -count=8 -run '^TestScyllaMemoryFile' ./hub/storage/scylladb
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
MANTIS_SCYLLADB_TEST_FILE_RETENTION=only bash e2e/mantis/scylladb-team-atomicity.sh
```

## ScyllaDB 项目知识保留

2026-12-03（北京时间）。ScyllaDB 2025.1.17，CQL 004。单节点两个 Hub 进程通过 REST、MCP 和 CLI 复验预览、应用、原请求重放与权限。验收夹具只老化测试对象。

| 验收项 | 观察结果 |
| --- | --- |
| 预览与授权 | MCP 预览发现一个未引用的过期图谱临时对象。文件和图谱均未改动。Reviewer 无法执行保留操作。 |
| 原子登记 | 定向测试的批次上限为 1。权威根同时提交一个旧文件版本的清理、一个图谱对象的原始计划和准备事件。 |
| 删除后断开 | 在对象删除后注入应答异常。另一实例沿用原请求，确认原对象已经移除，返回文件 1、图谱 1。后续重放结果一致，未清理第二个候选。修改参数后重用原 ID 返回冲突。 |
| 防止误删 | 已替换的候选保留。已发布图谱保持可查，文件当前版本保持可读。正在运行的实例持有图谱锁时，重启路径无法释放该代次。 |
| 三成员停机 | 同机三成员 TLS、RF3。保留原计划和未释放代次后实际停止第三成员。备用会话复验 Owner 启动、鉴权、清理和回执重放。第三成员重新加入后清理测试 keyspace。定向用例耗时 19.38 秒。 |

Hub 全量 Go 测试、构建和 vet 通过。ScyllaDB 单节点共享合同 7 通过、0 失败、0 跳过，七项真实 Runner 回归均通过。

```sh
go -C mantis test -race -count=8 -run '^TestScyllaKnowledgeRetention' ./hub/storage/scylladb
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
MANTIS_SCYLLADB_TEST_KNOWLEDGE_RETENTION=only bash e2e/mantis/scylladb-team-atomicity.sh
```

## ScyllaDB 图谱对象身份与清理恢复

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3。测试使用独立 CQL 会话和实际图谱文件。旧实现复现了按同名、同大小和同修改时间误删替换文件，以及结算应答丢失时返回底层 CQL 错误。

| 场景 | 验收结果 |
| --- | --- |
| 已登记对象被替换 | 原候选与替换文件大小及修改时间相同，存储对象标识不同。另一实例保留替换文件及受引用图谱。结算一个历史文件版本、零图谱对象，重放返回相同结果。 |
| 旧格式待结算批次 | 复验一个候选已移除、一个仍存在的旧记录。已移除对象在目录核对后计数，现存对象保留。新批次使用 `Objects` 列表，旧二进制校验时会因缺少 `Graphs` 列表而拒绝处理。 |
| 结算提交前断连 | 外部文件已移除，最终回执未发布。返回 `COMMIT_UNKNOWN`，项目事件游标未推进，同一原批次可读。使用 `db-scylla-publications` 所调用的精确代次恢复入口封住旧发布，再按原请求结算一次。 |
| 结算提交后丢失应答 | 第二会话随后推进租户根。首请求从新根恢复原结果。复验同键重放获得一个历史文件版本和一个图谱对象，项目只追加一条清理完成事件。 |

使用真实 CQL 会话故障注入及文件系统夹具。待清理对象的版本标识由图谱存储适配器提供。跨主机共享存储的标识一致性和生产容量继续单独验收。

## ScyllaDB 到 PostgreSQL 知识数据切换

2026-12-03（北京时间）。来源为单节点 ScyllaDB 2025.1.17（CQL 004）。目标为独立 PostgreSQL TLS 真库（SQL 044）。源、目标使用不同的内容密钥。

| 验收项 | 观察结果 |
| --- | --- |
| 归档鉴权 | 未提供源内容密钥时，离线预检保留待映射计数，目标拒绝暂存。提供错误源密钥的定向测试无法打开正文。 |
| 目标重封 | 暂存 2 个文档版本、9 个记忆版本、1 条删除水位、2 个文件冲突、1 个固定版本及 9 个知识命令回执。目标正文和候选密文使用目标密钥。 |
| 事务回滚 | 在文档写入后的记忆插入环节注入错误。事务失败后，目标的租户、文档和暂存栅栏均为空。解除故障后，同源重试进入暂存。 |
| 切换后读写 | 封存源再激活目标。目标可读文档旧版并重建共享搜索。私有记忆和跨项目读取仍被阻止。已删除正文和已清理的离线基线保持不可读。 |
| 回执与审核 | 文档、记忆写入、删除、同步、审核和知识保留可以用原请求重放。变更同请求 ID 的保留参数被拒。Owner 可继续批准迁移前的待审文件候选，并写入第 6 版正文。 |

Hub 全量 Go 测试、构建、vet、定向竞态和 OpenSpec 严格校验通过。

```sh
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
go -C mantis test -race -count=8 -run '^TestScyllaArchiveKnowledge' ./hub/storage/scylladb
```

## ScyllaDB 建单保护登记与批读

2026-12-03（北京时间）。同机三个 ScyllaDB 2025.1.17 节点，TLS、RF3、三个机架标签。使用 12 核、24 GiB Mac，每个容器限 1 个 shard 和 1,280 MiB 内存。原生用例二进制 SHA-256 为 `15d99a1b0e6315f053d6d6471f4ca00be18b28b0b9a18908c0a0d21b65010ba9`。低争用样本为 1 Agent 顺序执行 40 次建单。热点样本为 20 Agent 经两个原生会话各执行 4 次建单。p95 统计直接成功应答。

| 版本 | 低争用保护 CAS / p95 | 热点成功 | 热点 p95 | 热点保护 CAS | 热点提交头 CAS / 争用 | 热点节点插入尝试 |
| --- | --- | --- | --- | --- | --- | --- |
| 本轮基线 | 200 / 58.65 ms | 70/80 | 1.579 s | 550 | 110 / 40 | 4,904 |
| 单独合并保护登记 | 120 / 182.42 ms | 67/80 | 2.193 s | 356 | 118 / 51 | 5,105 |
| 最终建单范围加路径批读 | 120 / 57.24 ms | 67/80 | 1.579 s | 387 | 129 / 62 | 5,588 |

最终热点样本中保护记录 CAS 冲突为零。原生逐节点读取 11,754 次，批读 666 轮、包含 1,034 个节点。按 `2026-12-03T11:02:43.255Z` 回收水位统计，可达节点 723 个，可回收候选 4,561 个。每个成功请求均查到原回执和唯一事件，13 个争用请求未发布。热点成功率和暂存节点数较本轮基线退化，各轮宿主机并行负载不同，延迟差异尚未隔离归因。50 ms 门槛仍未达到。

最初将提前登记用于所有命令时，空轮询可与项目知识清理争用。修正后提前登记限定在建单，空轮询仅在实际写入前申请写入登记。定向竞态测试覆盖登记回执丢失、取消后清理、空轮询期间回收、独立回收未准备的写入、未知提交见证和冻结源回执。

最终原生套件通过 18 项常规用例和 6 次实际停机与重入。用例数量增加后，常规套件的 3 分钟预算曾在建表一致性等待中到时。提高夹具预算至 5 分钟后完整复跑通过。单节点双 Hub 服务、共享合同 7 项、真实 Runner 7 项和 ScyllaDB 到 PostgreSQL TLS 知识数据切换均通过。GitHub 当前 `platform-required` 留在旧提交，其作业因付款或消费额度问题未启动。见 [托管作业记录](https://github.com/bingocatlion/agent-task/actions/runs/46587736938/job/142437667342)。

```sh
MANTIS_SCYLLADB_TEST_HOTSPOT=1 bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
go -C mantis test -race -count=12 -run '^TestScyllaRuntimeMutation' ./hub/storage/scylladb
```

## ScyllaDB 建单批量发布与 quorum 复核

2026-12-03（北京时间）。ScyllaDB 2025.1.17，同一台 12 核、24 GiB Mac 内运行三成员 TLS、RF3，每次测试用同一组 CQL 测试输入。热点样本由 20 Agent 通过两条独立会话各建 4 单。低争用样本由 1 Agent 顺序建 40 单。p95 只统计直接收到成功响应的请求。

| 阶段 | 低争用 p95 | 热点直接成功 | 热点 p95 | 提交头 CAS / 争用 | 保护 CAS | 节点插入尝试 |
| --- | --- | --- | --- | --- | --- | --- |
| 建单登记与路径批读基线 | 57.24 ms | 67/80 | 1.579 s | 129 / 62 | 387 | 5,588 |
| 最多 16 请求同批的试验 | 202.16 ms | 80/80 | 10.270 s | 15 / 7 | 45 | 2,642 |
| 最多 4 请求同批及批量 quorum 回读 | 28.46 ms | 72/80 | 480.19 ms | 29 / 10 | 87 | 2,664 |
| 小批发布、批量 quorum 回读与有界重试 | 55.40 ms | 80/80 | 650.02 ms | 31 / 10 | 95 | 2,895 |

最终样本确认 80 个原请求均已提交，重放均命中原回执，每个请求仅对应一个新增任务及事件。保护记录争用为零。原生节点单读 3,217 次，批读 348 轮共 3,504 个节点。以 `2026-12-03T11:16:14.547Z` 为回收水位，可达节点 827 个，可回收候选 2,348 个。热点写入仍超过 50 ms，几次运行的宿主机并发负载不同。

同机三成员的 18 项常规原生用例和 6 次实际停机与重入通过。单节点双 Hub 复验 REST、MCP 和 stdio，七项共享合同及七项真实 Runner 用例通过。ScyllaDB 到 PostgreSQL TLS 的知识切换通过，文档、记忆和审核接管保留原请求回执。SQLite 共享合同复跑为 7 通过、0 失败、0 跳过。

同机三成员通过两个独立 Hub 的真实 HTTP 合同，结果为 7 通过、0 失败、0 跳过。`db-probe` 确认同一写入数据中心有三个成员及三个机架，TLS 和 schema 一致性通过，实际 keyspace 的 RF 为 3。两进程均报告 `2025.1.17-0.20261111.ba0acfcb6d74` 和 CQL 004。Linux Hub 二进制 SHA-256 为 `9e3d2ab837730ff7d3c735ab4cf87fb423f28f225200078aa4e413f9fc32401f`。七项合同覆盖独占领单、旧代次、队列和依赖、断线回执、角色与跨项目访问、文档和记忆版本、事件游标。三成员仍在同一宿主机。

同机三成员的一万任务夹具通过五次正常计划导入准备数据。独立会话一次全量快照耗时 393.40 ms，核对 10,000 条任务、9,995 条依赖和游标 5。存储层逐点读 78 次，批读 31 轮共 27,690 个节点。此结果对应一次 CQL 存储快照。浏览器首屏 p95 的 500 ms 门槛仍待测量。Hub 全量 Go 测试、构建、vet 和 12 轮定向竞态测试通过。

```sh
MANTIS_SCYLLADB_TEST_HOTSPOT=1 bash e2e/mantis/scylladb-team-atomicity.sh
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
MANTIS_SCYLLADB_TEST_BOARD=only bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
bash e2e/mantis/scylladb-runtime.sh --storage-contract
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
go -C mantis test -race -count=12 -run '^(TestScyllaGroupedTaskCreation|TestScyllaQuorumBatch)' ./hub/storage/scylladb
```

## ScyllaDB 一万任务浏览器首屏

2026-12-03（北京时间）。同一台 Mac 运行 ScyllaDB 2025.1.17 的三成员 TLS、RF3 夹具。单个 Hub 经本机 HTTPS 向 Playwright Chromium 提供实际 MUI 构建。正常业务 API 写入 8,000 条已完成任务和 2,000 条待办。五次测量均从新页面点击连接开始，到第一个待办卡片出现且经过两帧为止。最后一轮核对已完成列的 12 张首屏卡片、前后翻页和全量搜索。

首次运行发现 Agent 列表接口返回 404。页面显示同步中断，20 秒内无任务卡片。修复后，原生 ScyllaDB 单独实现项目 Agent 列表接口。它在同一个受保护的根中读取项目授予、凭证代次、心跳和当前租约。新项目目录与授权一起发布。旧根按原授权记录兼容读取，在下次 Agent 新建或项目授权变更时写入目录。只读成员能看到本项目的 Agent，不能查询其他项目。

仅修复 Agent 接口的五次首屏为 706、928、778、862、1,611 ms。事件接口耗时 602–1,462 ms，任务快照耗时 386–762 ms。事件页随后改为在已固定的根中批量预读最多 200 条事件路径。测试覆盖游标顺序、漏节点时整页失败及同一批路径读取。

批读版五次首屏为 620、978、645、661、812 ms，p50 为 661 ms，p95 为 978 ms。事件接口为 119–402 ms，任务快照为 502–854 ms。已完成列翻页和全量搜索通过。当前 500 ms 门槛未达到。两组均为同机测试，每组五次，宿主机负载未隔离。最终 Linux Hub SHA-256 为 `b34c8eccd9c359d27a9f0e2fa323383b9c43bebdd9f715e5af4a826fb85b3498`。

同一 Linux Hub 二进制通过三成员双 Hub 共享合同，7 通过、0 失败、0 跳过。权限用例确认只读凭证能读本项目 Agent，跨项目读被拒；持有效任务租约的 Agent 在另一个 Hub 显示为 `doing`。SQLite 的共享合同也通过 7 项。原有混合容量夹具完成全部 1,280 笔写入，写入 p95 为 26.9 ms，浏览器首屏 p95 为 112 ms。Hub 全量 Go 测试、vet、构建、8 轮定向竞态和 Web 生产构建通过。

```sh
npm --prefix mantis/web run build
MANTIS_CAPACITY_REPORT=/tmp/mantis-scylladb-browser-board.json bash e2e/mantis/scylladb-team-atomicity.sh --browser-board
go -C mantis test -race -count=8 -run '^(TestScyllaProjectAgents|TestScyllaProjectEventPage)' ./hub/storage/scylladb
```

## ScyllaDB 首屏加载顺序复验

2026-12-03（北京时间）。使用同机三成员 TLS、RF3、一万任务和只读 Chromium 的相同夹具。前一版浏览器首屏 p95 为 978 ms。尝试让 quorum 桶查询滚动排队，五次首屏为 636、978、1,322、708、894 ms。该样本的 p95 为 1,322 ms，未保留查询调度变更。

看板在受保护的快照内复用预读验证过的任务叶值。仅匹配请求键的叶子进入缓存。调用方仍核对任务与项目标识，返回内容可独立修改。回归覆盖未知键、损坏节点、取消及快照关闭后的读取。

Web 连接成功后先读取并渲染完整任务快照。计划、Agent、事件和 Runner 数据随后加载。其他标签页在数据返回前显示加载状态。SSE 继续使用原快照的游标追上加载期间的新事件。真实浏览器拦住计划响应时，看板已显示授权任务。释放计划响应后，加载期间由另一 Hub 创建的任务自动出现。

首次验证这套加载顺序时，五次首屏为 505、510、512、727、544 ms，p95 为 727 ms。该组任务快照为 391–586 ms。

独立重新建库和启动 Hub 后，五次首屏为 506、477、495、744、478 ms，p50 为 495 ms，p95 为 744 ms。任务快照为 380–545 ms。已完成列翻页、计划筛选入口和全量搜索通过。两组浏览器 p95 均超过 500 ms。测试在同一宿主机运行，背景负载未隔离。最终 Linux Hub SHA-256 为 `b62a78e14c9a2a43c6c42358593bc2323218380d890cccc94834c72157797add`。

同一 Linux Hub 二进制在三成员双 Hub 上通过 7 项共享合同，0 失败、0 跳过。SQLite 双 Hub 浏览器验证首屏期间的更新接力、离线恢复、SSE 重连、撤权及关闭，MUI 看板交互和规则权限用例通过。SQLite 同构建的一万任务容量夹具完成 1,280 笔写入，写入 p95 为 17 ms，首屏 p95 为 111 ms。Web 生产构建、Hub 全量 Go 测试、vet、构建和快照定向竞态检查通过。

## ScyllaDB 独立凭证

2026-12-03（北京时间）。ScyllaDB 2025.1.17，CQL 004。独立凭证的 REST 与 MCP 通过类型化的存储能力接入。同一 Agent 的凭证分别绑定 REST 或 MCP。列表按代次倒序分页，仅返回元数据。

| 验收项 | 观察结果 |
| --- | --- |
| 提交后断开 | 回环中继在第一个 Hub 提交签发后关闭真实 HTTP 连接。Owner 在第二个 Hub 用原请求 ID 通过 MCP 恢复原凭证。改名后重用同一请求返回 `CONFLICT`。 |
| 范围与列表 | REST 和 MCP 凭证按通道生效。普通 Agent 无法列出 Owner 的凭证目录，也查不到撤销工具。代次游标为排他上界。 |
| 单枚撤销 | MCP 撤销后，REST 重复撤销返回成功，两次调用只写一条审计事件。已撤销凭证返回 `UNAUTHORIZED`，其签发回执返回 `CONFLICT`。主凭证和同 Agent 的另一枚独立凭证继续可用。 |
| 旧版共库 | 共库的旧 Hub 按到期字段拒绝已撤销凭证，并接受两枚仍有效的凭证。新版元数据显示原到期时间和真实撤销时间。 |
| 在途命令 | 注入撤销与任务提交争用。旧根的任务提交失败，重新读取当前根后拒绝该凭证，任务和事件均未写入。 |
| 跨库切换 | 冻结 ScyllaDB 源租户，经真实 PostgreSQL TLS 暂存、封存源并激活目标。目的端保留已撤销凭证的原到期和撤销时间。目标拒绝用旧凭证登录，也拒绝通过原签发回执取回该凭证。 |

| 本机真实数据库报告 | 版本 | 迁移版本 | 通过 / 失败 / 跳过 |
| --- | --- | --- | --- |
| SQLite，双 Hub | 3.51.2 | SQL 053 | 7 / 0 / 0 |
| PostgreSQL TLS，双 Hub | 16.15 | SQL 044 | 7 / 0 / 0 |
| MongoDB 三成员 TLS，真实中断后 | 8.0.32 | BSON 025 | 7 / 0 / 0 |
| ScyllaDB 单节点，双 Hub | 2025.1.17 | CQL 004 | 7 / 0 / 0 |
| ScyllaDB 同机三成员 TLS、RF3，双 Hub | 2025.1.17 | CQL 004 | 7 / 0 / 0 |

共享合同的权限用例增加签发重放、Owner 元数据和逐枚撤销。单节点及同机三成员运行本轮最终 ScyllaDB 版本。SQLite、PostgreSQL 和 MongoDB 测试运行包含同一 REST/MCP 挂载变更的构建。本机四库报告校验、真实 Runner 的 7 项派发回归、Hub 全量 Go 测试、vet、构建和 12 轮定向竞态通过。ScyllaDB 的主凭证轮换、续期和逐凭证活动记录仍待接入。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
go -C mantis test -race -count=12 -run '^TestScyllaIndependentCredential' ./hub/storage/scylladb
```

## ScyllaDB 主凭证生命周期

2026-12-03（北京时间）。ScyllaDB 2025.1.17，CQL 004。主凭证轮换与续期由独立的类型化细分接口提供。Owner 可以通过 REST、MCP 或现有 SDK 发起管理操作。

| 验收项 | 观察结果 |
| --- | --- |
| 轮换后断连 | 第一个 Hub 提交轮换后中继断开真实 HTTP 响应。第二个 Hub 用 MCP 重放原请求，取回相同 Token 和代次。修改宽限参数后复用同 ID 返回 `CONFLICT`。 |
| 宽限与独立凭证 | 旧主凭证可在 5 秒宽限期内使用，到期后返回 `UNAUTHORIZED`。重复轮换只保留直接前代的宽限。正常轮换期间，独立凭证继续可用。 |
| 续期与回执 | 续期延长当前主凭证有效期并返回元数据。提交后丢失应答的定向测试用相同请求恢复原期限。真实双 Hub 跨 REST 和 MCP 重放不新增审计事件。 |
| 重新启用 | 禁用后轮换只启用新主凭证。共库的新旧 Hub 均拒绝旧主凭证和旧独立凭证。 |
| 跨库切换 | ScyllaDB 冻结后向 PostgreSQL TLS 真库暂存、封存并激活。目标重放两类原回执，保留旧主凭证的宽限到期时间。目标成功续期原主凭证，代次更新的独立凭证继续生效。 |

本机 SQLite、PostgreSQL TLS、MongoDB 三成员 TLS 故障恢复以及 ScyllaDB 单节点和三成员 TLS、RF3 的双 Hub 共享合同均为 7 通过、0 失败、0 跳过。共享权限用例新增主凭证轮换、失效、续期和跨实例重放。当前 ScyllaDB 构建的真实 Runner 通过 7 项。Hub 全量 Go 测试、vet、构建和 12 轮主凭证与独立凭证定向竞态通过。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
go -C mantis test -race -count=12 -run '^TestScylla(Primary|Independent)Credential' ./hub/storage/scylladb
```

复验共库兼容时，把 `MANTIS_SCYLLADB_LEGACY_BINARY` 指向上一版已构建的 Hub 二进制。

## 项目授权与分支撤权

2026-12-03（北京时间）。ScyllaDB 2025.1.17，CQL 004。Owner 可通过 REST 和 MCP 管理 Agent 的主项目和次级项目授权。已撤销的授权仍可查阅，保留版本，便于后续重新授权。

| 验收项 | 观察结果 |
| --- | --- |
| 角色和并发 | 单节点双 Hub 并行使用同一预期版本更新次级授权，一次成功，一次返回 HTTP 409。普通 Agent 无权查看或修改授权，MCP 工具发现也隐藏授权管理。主项目不能通过次级撤权入口停用。 |
| 撤权和重新授权 | 次级项目的旧凭证立即返回 HTTP 401。主项目凭证继续有效。仓库限定模式保持，受影响的分支策略递增一版，旧修改版本被拒绝。新签发的凭证只能在 Owner 显式更新分支策略后重新访问该分支。 |
| 历史数据迁移 | ScyllaDB 冻结、归档、封存并激活 PostgreSQL TLS 目标。修复前，重新授权会让已撤销项目遗留的一条分支和默认分支重新可见。修复后，目标保留项目授权历史，重新授权时清理遗留条目，旧凭证始终失效，新凭证看不到旧分支。 |
| MongoDB 主节点故障 | 三成员 TLS 副本集非正常停止主节点后重新选举。修复前新凭证读到已撤销项目的旧分支。修复后，同一项目事务吊销凭证并移除对应分支授权，双 Hub 复验通过。 |

共享合同的权限用例增加主次凭证互相隔离、撤权后凭证失效、重新授权与分支策略版本检查。结果为通过 / 失败 / 跳过。

| 引擎 | 本轮本地拓扑 | 迁移版本 | 结果 |
| --- | --- | --- | --- |
| SQLite 3.51.2 | 同机双 Hub | SQL 053 | 7 / 0 / 0 |
| PostgreSQL 16.15 | TLS 同机双 Hub | SQL 044 | 7 / 0 / 0 |
| MongoDB 8.0.32 | 同机三成员 TLS 主节点故障后双 Hub | BSON 025 | 7 / 0 / 0 |
| ScyllaDB 2025.1.17 | 同机三机架 TLS、RF3，双 Hub | CQL 004 | 7 / 0 / 0 |

单节点 ScyllaDB 复验 REST、MCP、stdio、任务接力、审核与 `tasks.md` 回写，七项真实 Runner 用例均通过。Go 全量常规测试、vet、构建、golangci-lint、十轮定向竞态、Node 语法检查及 OpenSpec 严格校验通过。Go 全量竞态套件退出码为 0，Hub 包耗时 405.31 秒。SQLite 授权查询的关闭错误处理调整后，复验定向 HTTP 凭证竞态和 SQLite 共享合同通过。独立 `errcheck` 仍报告维护范围之外的 33 处既有检查项。

本轮未变更 Schema 版本。OpenSpec 的容量、生产拓扑和发布门禁继续跟踪。GitHub 最新 `platform-required` 作业在旧提交上，因付款或消费额度未启动。见 [托管作业记录](https://github.com/bingocatlion/agent-task/actions/runs/46587736938/job/142437667342)。

```sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
go -C mantis test -race -count=10 -run '^(TestScylla(ProjectGrant|ArchiveAuthority)|TestMongoGrantRevokedTokens)' ./hub/storage/scylladb ./hub/storage/mongodb
```

## ScyllaDB 凭证活动

2026-12-03（北京时间）。ScyllaDB 2025.1.17，CQL 004。已有凭证缺少活动字段时兼容读取为空。新字段随原凭证保存。

| 验收项 | 观察结果 |
| --- | --- |
| REST 和 stdio | 单节点双 Hub 分别以 REST 和真实 MCP stdio 查询身份。只有实际用于身份报告的凭证获写 `last_used_at`。仅上报机器信息时，不生成任务心跳。 |
| 授权与节流 | 错误通道被拒，未留下活动。在 30 秒窗口内重复查询保留原时间。定向竞态推进至窗口边界，两个存储会话只发布一版新根。在途撤权后拒绝发布。 |
| 过期与冻结 | 定向测试验证临近到期和暂存活动时越过写入安全窗口的凭证仍可查询身份，原到期时拒绝。真实写冻结允许身份查询，拒绝机器信息变更。 |
| 发布应答丢失 | 注入 CAS 成功后丢应答。另一个会话重试已有时间，保持同一权威根。 |
| 跨库切换 | 真实 ScyllaDB 冻结、封存并激活 PostgreSQL TLS。修复前目的端丢失使用时间。修复后，已撤销凭证的时间按原 ID 写入 SQL 017 已有活动表，未使用的凭证仍为空。 |

本轮四库共享权限合同新增未使用、使用后、重复使用及撤销后活动记录断言。SQLite 3.51.2 SQL 053、PostgreSQL 16.15 SQL 044、MongoDB 8.0.32 BSON 025、ScyllaDB 2025.1.17 CQL 004 各为 7 通过、0 失败、0 跳过。MongoDB 使用同机三成员 TLS 主节点故障夹具。ScyllaDB 使用同机三机架、TLS 和 RF3 的双 Hub。

最终双 Hub 服务复验任务接力、审核、`tasks.md` 回写，七项真实 Runner 用例通过。Go 全量常规测试、vet、构建、golangci-lint、存储包竞态、十轮定向竞态和 OpenSpec 严格校验通过。独立 `errcheck` 仍报告 33 处既有检查项，本轮新增路径未报告。早期版本的 Hub 若共库改写凭证，可能丢弃后续版本增加的活动字段。

一万任务浏览器夹具运行两轮，确认测试凭证启动时未使用，浏览器首次连接后记录了活动。两轮均通过已完成列的 12 张首屏卡片、前后翻页及全量搜索。首轮与其他夹具并行，五个样本为 1,251、661、910、1,344、1,227 ms，p95 为 1,344 ms。其余本轮夹具结束后复测，样本为 630、495、578、829、628 ms，p95 为 829 ms。复测的身份接口耗时 40–78 ms，任务快照为 400–685 ms。两轮使用同一 Linux Hub 构建、同一 12 核 24 GiB Mac 和同机三成员 TLS、RF3 拓扑。500 ms 首屏门槛继续开放。

```sh
MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
MANTIS_CAPACITY_REPORT=/tmp/mantis-scylla-board-new.json bash e2e/mantis/scylladb-team-atomicity.sh --browser-board
go -C mantis test -race -count=10 -run '^TestScylla(CredentialActivity|ProjectAgents|ArchiveAuthority)' ./hub/storage/scylladb
```

## ScyllaDB 看板固定根读取复测

2026-12-03（北京时间）。同一台 12 核 24 GiB Mac 运行 ScyllaDB 2025.1.17 三成员 TLS、RF3 夹具。看板固定授权后的根并复用已校验的节点。目录页到达后启动该页的任务读取。多个键沿同一分支时共同推进。每个节点的摘要仍由读取层核验，暂存写入的 quorum 回读逐字节核对拟发布内容。

定向测试在旧版复现同一个节点被直接读取两次。改动后，同一固定根的一次看板读取中，授权阶段的节点每个只读取一次。压缩分支含缺失键时依然精确匹配。合成深浅目录用例验证，较早目录页公布的任务已开始读取时，较深目录页仍在等待。真实原生基线导入五份 OpenSpec 清单，共 10,000 个任务、9,995 条依赖，读取游标为 5。单次存储快照为 809.62 ms，包含 78 次直接读取、30 轮批读和 27,696 个批读节点。

同一原生夹具重新建库后，优化版返回 10,000 个任务、9,995 条依赖和游标 5。单次存储快照为 368.01 ms，包含 67 次直接读取、20 轮批读和 27,671 个批读节点。两次原生测量为单次独立样本。最终三成员双 Hub 共享合同为 7 通过、0 失败、0 跳过。Go 全量常规测试、存储包竞态、十轮定向竞态、构建、vet、golangci-lint 和 OpenSpec 严格校验通过。

真实 Chromium 仍从新窗口点击连接开始测量完整授权看板。最近参照组的首屏 p50 为 628 ms，p95 为 829 ms。本轮样本为 748、642、610、694、775 ms，p50 为 694 ms，p95 为 775 ms。其间完整任务快照响应耗时 484–619 ms。已完成列首屏 12 项、前后翻页、全量搜索和新凭证活动均通过。两组都超过 500 ms 首屏门槛。浏览器复测的 Linux Hub SHA-256 为 `afbc4ff3f00a119975129a186f37a0b5beb37225df0df359f7b8fa52d230f926`。

中间一轮夹具在记录指标前超时。复测为准备 10,000 条数据留出单次 45 秒的请求窗口。首屏计时起止、样本数、数据规模、功能断言与门槛沿用原验收约定。

同版本另建库复验写入。单 Agent 顺序建单 40/40 确认，p95 为 30.19 ms。20 Agent 通过两个原生会话提交 80 笔，全部确认及提交，p95 为 802.74 ms。记录到 38 次提交头 CAS、18 次争用、3,782 次节点插入尝试和 827 个可达节点。按 2026-12-03 12:50:44.171 UTC 的测试回收水位计算，有 3,161 个可清理节点。本轮热点写入超过 50 ms 门槛。GitHub 最新平台门禁仍是旧提交的失败记录，作业因付款或额度未启动。见 [托管作业记录](https://github.com/bingocatlion/agent-task/actions/runs/46587736938/job/142437667342)。

```sh
MANTIS_SCYLLADB_TEST_BOARD=only bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_SCYLLADB_TEST_HOTSPOT=only bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_CAPACITY_REPORT=/tmp/mantis-scylla-board-prefetch.json bash e2e/mantis/scylladb-team-atomicity.sh --browser-board
bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
go -C mantis test -race -count=10 -run '^TestScylla(Prefetch|ProjectSnapshot|ProjectEventPage|ProjectAgents)' ./hub/storage/scylladb
```

## ScyllaDB 跨会话写入排队与双 Hub 容量

2026-12-03（北京时间）。同一台 Mac 上的 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74` 三成员、三个机架、TLS、RF3，两个独立 CQL 会话共享进程。回归先复现第二个会话在第一个命令完成前进入规划。共享队列之后，等待能在规划前取消，独立租户与独立部署仍可进入。固定提交头及保护记录的条件写维持跨进程顺序。故障注入夹具通过独立本地队列让对端照常触发真实 CQL 竞争。

| 原生样本 | 20 Agent 建单确认 | 成功应答 p95 | 提交头 CAS / 冲突 | 节点插入尝试 | 可达 / 可回收节点 |
| --- | --- | --- | --- | --- | --- | --- |
| 每会话独立写入队列 | 80/80 | 680.14 ms | 30 / 9 | 2,777 | 827 / 2,326 |
| 同一接入配置和租户共享队列 | 80/80 | 308.98 ms | 22 / 0 | 2,038 | 827 / 1,739 |

两个样本的保护记录竞争均为零。每次成功请求均对到同一个持久化任务和原回执。回收水位分别为 `2026-12-03T12:56:25.978Z` 和 `2026-12-03T12:57:20.618Z`。单 Agent 顺序建单两个样本均为 40/40，p95 依次为 25.02 和 40.56 ms。每种队列配置各测一轮。

另用同机三成员的两个真实 Hub 进程跑七项共享 HTTP 合同，获 7 通过、0 失败、0 跳过。探测确认 TLS、RF3、三个机架与 schema 一致，两个 Hub 的 CQL 版本均为 004。新增可选容量检查以 20 个独立 Agent 交替向两个 Hub 提交 80 笔建单，设置 50 ms 门槛。容量字段单独记录直接应答、持久任务、对端原回执和 p95。默认运行的 SQLite SQL 053 共享合同仍为 7 通过、0 失败、0 跳过。

两轮双 Hub HTTP 压测均确认 80 笔写入、80 个持久任务、80 个原回执，错误数为零。首轮成功应答 p95 为 1,235.68 ms，最终复测为 1,086.51 ms。最终复测还核对了 80 个任务各有唯一的创建事件，重放后项目事件游标保持原值。容量进程以非零状态退出，两次均因写入延迟超过门槛。Linux Hub SHA-256 为 `e8ada4d55c5aaa7762b6028c270835877a95456961e7d6b6e913e585e830e516`。跨进程写入门槛和上轮万任务看板首屏门槛均保持开放。ScyllaDB 仍为候选。

三成员的 18 项常规原生测试及 6 项真实副本停机和重入测试最终通过。故障注入重新确认领单及心跳提交后丢失应答可从新根恢复。单节点 ScyllaDB 到 PostgreSQL TLS 的冻结租户切换同样通过。在新版本复验原始编辑、备注、释放与排序的回执。Mantis 模块的全量常规测试、竞态测试、构建、vet 与 golangci-lint 通过。

```sh
MANTIS_SCYLLADB_TEST_HOTSPOT=only bash e2e/mantis/scylladb-team-atomicity.sh
bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_SCYLLADB_HTTP_HOTSPOT=1 MANTIS_CONTRACT_REPORT=/tmp/mantis-scylla-http-hotspot.json \
  bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract
go -C mantis test -race -count=1 ./...
```

## ScyllaDB 批次暂存与回读对照

2026-12-03（北京时间）。同一台 Mac 上的 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74` 三成员、三个机架、TLS、RF3。双 Hub HTTP 样本由 20 个 Agent 提交 80 次建单。夹具比对直接应答、原始持久任务、唯一创建事件、对端原回执以及重放后项目游标。

先试验让第 N 批对象的 quorum 回读与下一批的条件插入重叠。回归确认，在首批回读被阻塞时，下一批已开始暂存，权威头仍保持原值。首批回读有内容冲突时，两批都无法发布。当轮双 Hub 80/80 次建单成功，p95 为 2,591.21 ms。同轮原生单 Agent 样本为 120.29 ms，20 Agent 双会话样本为 2,011.42 ms，提交头冲突为零。已撤回批次重叠试验，现有代码继续逐批完成插入与回读。

撤回试验前后，原实现的两次双 Hub p95 为 1,046.24 ms 和 7,774.89 ms。慢试验期间宿主机在运行 Android 模拟器和其他构建，后一轮有 6 次客户端请求超时。两轮使用同一份 Hub 二进制，说明独立启动的样本受宿主机负载影响。

第二个试验允许建单批次在看到另一 Hub 正暂存时短暂等待。客户端取消可结束等待，等待达到 100 ms 会按原有路径竞争。故障用例验证远端暂停时不提前登记，达到等待上限后仍可继续，旧提案仍受提交头保护。

| 同库交替轮次 | 建单确认 / 持久化 / 对端原回执 | HTTP p95 |
| --- | --- | --- |
| 基线 A | 80 / 80 / 80 | 1,903.81 ms |
| 等待策略 A | 80 / 80 / 80 | 1,381.69 ms |
| 等待策略 B | 80 / 80 / 80 | 1,178.25 ms |
| 基线 B | 80 / 80 / 80 | 1,085.67 ms |

四轮的七项共享 HTTP 合同均通过。单独运行等待策略时还观察到五次请求超时，p95 为 8,791.87 ms，79 个持久请求可重放。两种布置都未证实稳定的延迟改善，等待策略已撤回。功能继续使用进程内队列及跨进程的 CQL 原子比较。

新增 `--compare-hotspot` 入口，在同组三成员数据库上依次跑基线 A、候选 A、候选 B 和基线 B。每轮使用不同 keyspace 和两个新 Hub 进程。用相同构建 `e8ada4d55c5aaa7762b6028c270835877a95456961e7d6b6e913e585e830e516` 校验入口，四轮各通过 7 项共享合同并确认 80 笔，p95 依次为 1,262.68、1,957.36、3,684.88 和 2,254.70 ms。四份报告落盘并保留各自的摘要和结果。两轮候选均超过 50 ms，入口以状态 1 退出。已存在报告时以状态 2 拒绝覆盖。7.6 容量验收继续开放。

默认 `--storage-contract` 复跑为 7 通过、0 失败、0 跳过，报告沿用原字段。回退试验代码后，ScyllaDB 包的首轮竞态测试中，Runner 并发预留偶发返回提交结果不确定。定向复跑 20 次及全包复跑 2 次通过，偶发条件仍待定位。Bash 语法检查、ShellCheck 和 OpenSpec 严格校验通过。

```sh
report_dir=$(mktemp -d)
bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot /path/to/linux-baseline-hub "$report_dir"
```

## ScyllaDB 自动派发预留对账

2026-12-03（北京时间）。同一租户的两个 Hub 竞争自动 Runner 预留时，提交头可能已经发布，而暂存登记的清理因并发更新耗尽重试。故障注入复现旧版本返回 `ErrCommitUnknown` 和 `ErrHeadChanged`，同时原派发已经进入出站队列。

预留遇到提交不确定时，从受保护的已发布根读取该次生成的原请求 ID。派发行是这次预留的回执。读取校验 Agent、原策略版本、派发目标和请求摘要。读取成功后返回相同的派发标识。回执缺失或无法确认时保留提交不确定错误。出站领取后的启动检查按当前策略和权限进行。

注入提交后的登记清理冲突，恢复原派发，第二个会话只看到一个出站条目，同一发现结果无法再预留一项。原暂存登记继续可恢复，清理时能证明其已经发布。注入提交前失败时，出站队列为空，对端仍能预留原任务。20 轮自动派发竞态用例覆盖这些结果，上轮偶发失败的并发预留用例另复跑 100 次通过。

三成员、三个机架、TLS、RF3 的两个原生 CQL 会话复现头提交后应答丢失。对端先停用自动策略并发布更新，原会话随后从更新后的根恢复派发。对端看到一个待处理派发和一个任务预留事件。领取出站处理权后，当前策略仍拒绝启动 Runner。

三成员夹具的 19 项常规原生测试和 6 项真实副本停机及重入测试全部通过。

真实单节点 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74` 和 CQL 004 上的双 Hub 功能夹具通过。真实 Runner 七项用例全部通过，包括创建应答丢失、失败、取消、撤权、启动前封存和两 Hub 自动派发对账。自动派发复验保留原运行、审核和 `tasks.md` 回写。Mantis Go 全量测试、存储包竞态测试、构建、vet、golangci-lint 和 ScyllaDB 生产代码 errcheck 通过。

```sh
go -C mantis test -race -count=20 -run '^TestScyllaAutomaticRunner' ./hub/storage/scylladb
bash e2e/mantis/scylladb-team-atomicity.sh
MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh
```

## SQLite 审核与回写适配

2026-12-03（北京时间）。`storage/sqlite` 执行提交人和历史审核查询、批准和退回写入、依赖事件、待回写队列、仓库来源及确认回执读写。Hub 在事务内保留角色与提交代次校验，校验文件证明并返回固定业务错误。SQLite 发布审核和待回写队列，或确认回写和退出队列时，多项写入各自共享一笔事务。

SQL 9 捕获库升级到 SQL 053 后仍返回原待回写项 `1.1` 和代次 1。旧格式确认完成回写，带确认 ID 的报告经两个连接重放和读取，项目累计只有一条该任务的回写事件。既有事务故障注入复验审批入队失败和确认退队失败，任务、事件和回执都保留故障前状态。

SQLite 3.51.2 SQL 053 的同机双 Hub 黑盒合同为 7 通过、0 失败、0 跳过。另运行同机双 Agent 的 MCP/CLI 协作夹具。过期租约写入返回 `LEASE_LOST`，独立审核批准代次 2，真实 Git 工作区的 `tasks.md` 只把获批的 `1.1` 改为已完成。Hub 构建 SHA-256 为 `a6bc116cb2d785929e8c15de1c5098da5845e8bb4db0bf76af2df51a3b3f61ea`。

PostgreSQL 16.15 `verify-full` 真库通过审核、退回与回写用例。SQLite 到 PostgreSQL 再返回 SQLite 的切换夹具暂存 18 个任务、3 条回写回执和 126 条任务事件。SQLite 激活后复验领单、到期接力、审核和真实 `tasks.md` 回写。另核对 PostgreSQL 对原 SQLite 确认及冲突回执的重放，以及 CLI 接续回写。

Mantis 模块全量 Go 测试、构建、vet、golangci-lint，SQLite 审核与回写定向竞态测试、适配器竞态测试及 OpenSpec 严格校验通过。独立 errcheck 在适配器现有的 `schema.go` 和 `return_integrity.go` 报告 5 处关闭结果未处理，本次修改的适配器文件没有诊断。

```sh
go -C mantis test -race -count=1 -run '^Test(SQLiteV9|WritebackOutbox|WritebackReceipt|Review_|IndependentReviewer|BoundWriteback|ConcurrentAgentHandoff)' ./hub
go -C mantis build -o /tmp/mantis-review-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-review-hub
node e2e/mantis/hub-collaboration.mjs /tmp/mantis-review-hub --local
```

## SQLite 项目授权与凭证适配

2026-12-03（北京时间）。`storage/sqlite` 执行 Agent 项目授权查询及写入、主凭证轮换和续期，以及独立凭证签发、分页和撤销。授权版本、凭证宽限、请求重放和业务错误沿用现有合同。授权和凭证变更仍与适用的加密回执及审计事件共享事务。

SQLite 故障注入在撤权审计事件写入时中止提交。第二个连接看到原授权版本、仍有效的项目凭证、原分支访问规则和仍启用的自动派发。重试后，目标项目凭证失效，受限分支授权撤销，自动派发停用。主项目凭证仍可认证。再次开放目标项目后，旧独立凭证继续返回 `UNAUTHORIZED`。项目事件中仅有一条该次撤权记录。

SQLite 3.51.2 SQL 053 的同机双 Hub 合同为 7 通过、0 失败、0 跳过。双 Hub 独立凭证夹具在 SQLite 和 PostgreSQL 16.15 上通过，PostgreSQL 使用 `sslmode=verify-full`。夹具覆盖 REST、Streamable HTTP、stdio、项目隔离、独立撤销和规则委托。两库复验文档、任务和记忆的对象权限及租约限制。测试 Hub 的 SHA-256 为 `95738453c520351f88ce3d190d46f05c5200191d0e9748236b0ccd866a8e83c5`。

定向竞态测试覆盖 SQL 9 升级及旧客户端兼容、SQL 37 凭证代次迁移、轮换宽限、续期、签发和撤权回滚。SQLite 适配器包的竞态测试通过。这次提取沿用 SQL 053。

Mantis 模块全量 Go 测试、vet、构建和 golangci-lint 通过。改动的 Go 文件通过格式检查，OpenSpec 严格校验通过。

```sh
go -C mantis test -race -count=1 -run '^Test(SQLiteProjectRevocation|SQLiteV9|SQLiteCredential|IssueCredential|RenewCredentials|RotateCredentials|RuleGrant_CredentialRotation)' ./hub
go -C mantis test -race ./hub/storage/sqlite
go -C mantis build -o /tmp/mantis-credential-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-credential-hub
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-credential-hub
```

## 四库报告发布门禁

2026-12-03（北京时间）。数据库矩阵、`platform-required` 和发布步骤共用报告校验脚本。发布步骤按标签指向的提交查找 `main` 的最新 push 平台运行。该运行成功后，按运行 ID 获取四份报告，逐一验证引擎、拓扑、版本、构建摘要和完整用例。四份报告全部通过后才输出发布参数。 [GitHub CLI 按运行下载产物](https://cli.github.com/manual/gh_run_download)

| 引擎 | 真实测试拓扑 | 版本与 Schema | 通过 / 失败 / 跳过 |
| --- | --- | --- | --- |
| SQLite | 同机双 Hub | 3.51.2，SQL 053 | 7 / 0 / 0 |
| PostgreSQL | TLS `verify-full`，同机双 Hub | 16.15，SQL 044 | 7 / 0 / 0 |
| MongoDB | 环回三成员 TLS，实际终止主节点并重选 | 8.0.32，BSON 025 | 7 / 0 / 0 |
| ScyllaDB | 固定镜像，单节点双 Hub | 2025.1.17，CQL 004 | 7 / 0 / 0 |

SQLite、PostgreSQL 和 MongoDB 报告的 Hub SHA-256 为 `4e192ee4460f4f1a447130df13d260b7fb405ddb5c2e7a7bfbe69fdf85cb0b56`。ScyllaDB 使用其脚本构建，SHA-256 为 `95738453c520351f88ce3d190d46f05c5200191d0e9748236b0ccd866a8e83c5`。报告汇总通过全部 28 项。

PostgreSQL 使用 CI 对应的默认脚本 `e2e/mantis/postgres-schema.sh`。脚本完整退出成功，额外完成 TLS 角色权限、迁移审计、真实凭证隔离及 SQLite 往返切换验证。

本地执行发布工作流的原始前置步骤，用测试替身响应下载请求。改造前，只有平台成功结论也会通过前置校验。改造后，含四份真库报告的运行通过。无产物、缺少一个后端、全跳过或平台运行失败都会拒绝。脚本回归另拒绝版本与拓扑错误、Schema 未更新、构建摘要缺失、部分跳过、用例重复和多份 JSON 拼接。工作流结构校验、发布工作流的 Actionlint、共享脚本的 ShellCheck 和 OpenSpec 严格校验通过。平台原有步骤的三项 ShellCheck 诊断与基线相同。

GitHub `main` 最新平台运行 `46587736938` 无测试步骤和报告。托管作业注释显示付款或消费额度阻止了作业启动。本节证据来自本地真库和本地发布前置步骤。 [GitHub 托管作业](https://github.com/bingocatlion/agent-task/actions/runs/46587736938/job/142437667342)

## SQLite 身份与活动读取适配

2026-12-03（北京时间）。SQLite 适配器接管项目目录、Agent 建立及停用、一次性邀请码、认证和事务内权限检查所需的数据查询、活动记录和会话恢复查询。项目身份停用仍与 Runner 派发撤权和审计同事务提交。有效租约提示和旧版规则绑定继续从授权后的快照读取。

回归夹具让一条独立连接持有 SQLite 写事务。改造前，另一连接使用刚更新过观察时间的凭证请求 `whoami`，约 5.3 秒后返回 `SQLITE_BUSY`。改造后，同一测试在请求超时前返回身份，观察时间保持原值。虚拟时钟到达 30 秒边界后复验，凭证活动时间更新到预期值。

已认证但尚未提交的 REST、MCP 请求在另一 Hub 撤权后被拒绝，任务和审计游标没有来自这些拒绝请求的变更。SQLite 3.51.2 SQL 053 的双 Hub 合同为 7 通过、0 失败、0 跳过。双实例独立凭证、REST 和 MCP 通道、规则委托以及角色隔离用例通过。Hub 二进制 SHA-256 为 `2694cb1859085aeac7017ca992e7560a864f6166e64cccec68f6d73e18d0a418`。

SQLite 冻结、备份恢复和代次匹配通过。另一轮用 PostgreSQL 16.15 `verify-full` 完成 SQLite 与 PostgreSQL 的往返夹具。冻结的 SQLite 目标仍允许读取身份，显式机器信息上报返回 `STORAGE_FROZEN`。启用目标后复验并发领单、到期接力、审核及实际 `tasks.md` 回写。

Mantis 模块全量 Go 测试、vet、构建、golangci-lint 通过。定向竞态覆盖旧版 SQL 9、凭证代次和在途撤权。SQLite 适配器包竞态测试、格式检查和 OpenSpec 严格校验通过。

```sh
go -C mantis test -count=1 -v -run '^TestSQLiteIdentityReportUsesWALWithinObservationInterval$' ./hub
go -C mantis build -trimpath -o /tmp/mantis-identity-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-identity-hub
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-identity-hub
node e2e/mantis/sqlite-cutover.mjs /tmp/mantis-identity-hub
```

## SQLite 文档与记忆版本适配

2026-12-03（北京时间）。文档作用域、版本分配和密文行读写进入 SQLite 适配器。OpenSpec 计划发布复用文档版本读取。记忆版本、删除上界及目录分页查询也进入适配器。Hub 继续在调用方事务内验权、校验租约、认证正文并保存事件和适用回执。

真实 SQLite 双连接夹具在写事务中暂改正文的长度字段，但保持事务未提交。改造前，文档正文、文档目录、记忆正文和记忆目录均返回 `SQLITE_BUSY`。改造后，四条查询从 WAL 读到已提交的正文及元数据。

SQLite 3.51.2 SQL 053 双 Hub 合同为 7 通过、0 失败、0 跳过。文档请求重放返回原版本，记忆重放遵循删除上界，旧租约不能写入。独立凭证夹具通过精确文档与记忆授权、目录游标、私有记忆隔离和导出。既有测试覆盖 OpenSpec 发布回执、历史明文迁移、密钥轮换和文件冲突处理。Hub SHA-256 为 `4563ca1e2f5b62fbde2a84e5fc100685f66bf9df2e1266e9bf25f73090a46eed`。

使用 PostgreSQL 16.15 `verify-full` 的往返夹具通过。SQLite 回迁核对 12 个文档版本、19 个记忆版本、3 个删除上界和 9 条记忆回执。切换后再次执行接力、审核和实际 `tasks.md` 回写，并复验 SQLite 备份恢复。

Mantis 模块全量 Go 测试、vet、构建和 golangci-lint 通过。定向竞态覆盖 SQL 9 兼容、正文加密迁移、写入回执及知识读取锁竞争。SQLite 适配器包竞态测试及 OpenSpec 严格校验通过。

```sh
go -C mantis test -count=1 -run '^TestSQLiteKnowledgeReadsUseCommittedSnapshotWhilePeerWrites$' ./hub
go -C mantis build -trimpath -o /tmp/mantis-knowledge-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-knowledge-hub
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-knowledge-hub
```

## SQLite 计划导入与发布适配

2026-12-03（北京时间）。SQLite 适配器接管导入预览、分段文件、发布回执、冲突记录、清单依赖和历史计划密文迁移。Hub 保留文件证明、项目权限、预期版本、跨变更依赖和仓库绑定校验。试发布只在保存点内验证，首次发布将计划、任务、文档、来源绑定、项目事件及回执一次提交。

已发布计划按原导入 ID、指纹和预期版本重复提交。改造前，另一连接持有写锁时返回 `SQLITE_BUSY`。改造后，另一 Hub 返回与原发布相同的 API JSON。首次发布仍在写事务内再次核对回执及其预期版本。

故障注入在发布回执写入处中止提交。第二连接查询到计划、任务、文档、项目事件和已发布回执均为零。解除故障后，第二实例使用原预览一次发布版本 1，生成一项任务和两个文档。第一实例核对同一个导入 ID 的发布记录为版本 1。

SQLite 3.51.2 SQL 053 的双 Hub 合同为 7 通过、0 失败、0 跳过。SQLite 冻结和备份夹具通过。PostgreSQL 16.15 `verify-full` 与 SQLite 的往返夹具核对 4 份计划预览、3 个分段阶段、2 个上传文件和 12 个文档版本。回迁后复验领单竞争、掉线接力、审核和实际 `tasks.md` 回写。Hub 二进制 SHA-256 为 `03648e763970536619230e2344819f6687a540369efa225408fddcb608d23a93`。

Mantis 模块全量 Go 测试、vet、构建和 golangci-lint 通过。定向竞态覆盖发布故障、SQL 9 升级、历史密文迁移、分段完整性和 OpenSpec 清单导入。SQLite 适配器包竞态测试及 OpenSpec 严格校验通过。

```sh
go -C mantis test -count=1 -v -run '^Test(SQLitePlanPublication|PlanBundle|PlanStage|ProtectedDocuments)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-plan-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-plan-hub
node e2e/mantis/sqlite-cutover.mjs /tmp/mantis-plan-hub
```

## SQLite Runner 派发与回传适配

2026-12-03（北京时间）。SQLite 适配器接管 Runner 绑定、自动策略、派发预留、出站认领、取消、重试、迟到结果和派发视图的 SQL。Hub 保留 Worker 权限、目标版本和结果验证，派发写入、任务状态和适用事件使用既有事务。执行终态与出站队列移除同笔提交。

原手动派发恢复在另一实例写入时返回 `SQLITE_BUSY`。改造后由 WAL 只读快照返回已提交的派发键、任务代次及状态。另一实例尚未提交的状态更新没有进入响应。SQL 21 升级夹具复验原派发键和出站记录，认领过期后另一工作者复用该键。旧工作者回传被拒。迟到的成功结果保留证据，并继续等待 Owner 释放任务占用。

同机 SQLite 与实际 Runner 验收 6 项通过、0 失败、0 跳过。覆盖成功进入审核、创建应答丢失后找回原运行、租约过期后的迟到结果、执行失败、取消、自动派发重启后对账。Runner 在本地测试平台实际执行脚本。SQLite 3.51.2 SQL 053 双 Hub 合同为 7 通过、0 失败、0 跳过。Hub SHA-256 为 `e0cae6f8be5fbddd2e1884f63314c77ea22773628385938fe3cc9f47498aa61c`。

PostgreSQL 16.15 `verify-full` 与 SQLite 往返夹具核对 4 个已结算的 Runner 尝试。SQLite 回迁后通过领单、接力、审核、实际 `tasks.md` 回写和备份恢复。

Mantis 模块全量 Go 测试、vet、构建及 golangci-lint 通过。SQLite 派发、SQL 9 和 SQL 21 升级、项目撤权的定向竞态测试通过。SQLite 适配器包竞态测试和 OpenSpec 严格校验通过。

```sh
go -C mantis test -count=1 -run '^Test(SQLiteManualDispatch|RunnerOutbox|Dispatch|AutomaticDispatch)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-runner-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-runner-hub
GIN_MODE=release MANTIS_HUB_BIN=/tmp/mantis-runner-hub go test -p 1 -count=1 -timeout 4m -run '^TestMantisHub(Dispatch|AutomaticDispatch)' -v ./internal/runner
```

## SQLite 规则发布与授权适配

2026-12-03（北京时间）。SQLite 适配器保存规则草稿、不可变发布、项目和仓库绑定、覆盖、模板变量、对象委托和工作区同步回执。规则目录与任务渲染共用发布选择，保留固定版本、标签、客户端类型及覆盖顺序。Hub 在授权事务复核操作者、对象、通道及预期版本。

驱动故障注入在 SQLite 完成实际提交后取消调用并丢弃回执。原实现返回 `unexpected EOF`。修复后返回 `COMMIT_UNKNOWN`。另一实例持有独立写事务期间，重放原请求通过 WAL 读回规则发布版本 1。修改发布说明并复用同一请求 ID 返回 `CONFLICT`。项目事件只有一条 `rule.released`。SQL 25/26 夹具保留旧格式规则和不可变发布，事件写入被拒时整笔发布回滚。

使用同一二进制启动两个真实 SQLite Hub 进程。SQLite 3.51.2、SQL 053 存储合同为 7 项通过、0 失败、0 跳过。凭证与规则联调经 REST、MCP 和 CLI 复验固定发布、对象与通道边界、撤销和主凭证轮换、工作区同步回执及其私有范围。Streamable HTTP 和真实 stdio 入口通过。Hub SHA-256 为 `ff2189cff285cd557a166977d23bffad9ec7a263958cae2bb37980893ebf3dd2`。

本机 PostgreSQL 16.15 使用真实 TLS `verify-full`，分别运行源 SQLite、PostgreSQL 及回迁 SQLite Hub。迁移保留 2 个规则集与 3 个发布版本。SQLite 启用后通过并发领单、掉线接力、审核和实际 `tasks.md` 回写。第二个 PostgreSQL 目标从回迁副本启用并重放原请求。

全量 Go 测试、vet、构建、golangci-lint、定向规则竞态、SQLite 适配器包竞态及 OpenSpec 严格校验通过。

```sh
go -C mantis test -race -count=1 -v -run '^Test(SQLiteRuleRelease|RuleSetMigration|RuleManagement|RuleGrant|MCPRuleSet|RuleDelivery|RuleTemplate|RuleSync)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-rule-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-rule-hub
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-rule-hub
```

## SQLite 仓库分支与图谱适配

2026-12-03（北京时间）。SQLite 适配器接管仓库绑定、分支清单、分支授权、图谱构建和历史快照、加密对象引用和历史图谱加密迁移 SQL。Hub 保留仓库坐标校验、期望版本、授权、制品校验和图谱发布编排。同步分支时在同一事务移除已删除分支的当前指针，历史快照可按原有权限继续查询。

双连接回归先复现分支清单和图谱制品读取因主库写事务返回 `SQLITE_BUSY`。改为 WAL 只读事务后，授权更新未提交时，另一实例读取开发分支清单和对应加密图谱符号，仍无法访问主分支。提交后，主分支立即可见，原开发分支查询返回 `FORBIDDEN`。Owner 的授权视图也只读取已提交的授权。

模拟另一实例在图谱读取过程中更新密文引用。改造过程中复现保留清理移除旧密文，查询返回 `no such file or directory`。恢复读取与清理之间的互斥后，实际 SQLite 维护锁等待在途读取完成，查询返回原符号，随后保留清理只删除一个已替换对象。主数据库写事务可以独立提交。

SQLite 3.51.2 SQL 053 双 Hub 合同为 7 通过、0 失败、0 跳过。SQLite 冻结夹具复验旧写进程受阻、待审任务和 WAL 快照可读，以及准确代次恢复。SQL 9 升级、备份恢复和旧图谱加密升级通过。Hub SHA-256 为 `7c410d0e79561c4404f7ee3220105e01811e297f53b3aafb6c62cce2435e1857`。

真实 PostgreSQL 16.15 使用 TLS `verify-full` 完成 SQLite 双向切换。CodeGraph 1.5.0 在隔离 Git 仓库生成默认分支、开发分支与历史提交图谱。回迁 SQLite 核对 7 个图谱快照及 7 个分支指针，经 MCP 查询三个坐标并核对实际调用关系。回迁任务继续通过并发领单、接力、审核与 `tasks.md` 回写。

Mantis 全量 Go 测试、vet、构建、golangci-lint、分支与图谱定向竞态、SQLite 适配器竞态和 OpenSpec 严格校验通过。

```sh
go -C mantis test -race -count=1 -v -run '^Test(SQLiteRepositoryViews|Repository|ProtectedGraphBlob|KnowledgeRetention|SQLiteV9|SQLiteInFlight)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-repository-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-repository-hub
node e2e/mantis/sqlite-cutover.mjs /tmp/mantis-repository-hub
MANTIS_VERIFY_CODEGRAPH=1 node e2e/mantis/postgres-cutover.mjs /tmp/mantis-repository-hub
```

## SQLite 工作区文件与知识清理适配

2026-12-03（北京时间）。SQLite 适配器接管工作区冲突候选、决议、固定版本、保留查询、精确删除、图谱对象引用，以及旧文档、记忆和候选的保护标志、加密状态与密钥标签。Hub 保留内容密封、期望版本校验、审核决策、事务编排及事件。保留候选继续排除最新、固定、软删除边界及冲突引用的版本。

双连接回归复现了审核写事务未提交时，文件头读取返回 `SQLITE_BUSY`。改走 WAL 只读事务后，另一连接读取版本 2、待审列表、冲突候选和三方内容，两类保留预览正常。审核提交后，第二连接读到版本 3，已解决条目退出待审列表。

SQLite 真实触发器使用 `RAISE(IGNORE)` 跳过实际清理中第二条删除。原实现错误报告已删除两个版本。改造后逐条验证实际删除计数，整批回滚。第二连接读到原版本，项目无成功事件。移除故障并重试删除两个旧版本，最新版本仍可读。

SQLite 3.51.2 SQL 053 双 Hub 存储合同为 7 通过、0 失败、0 跳过。真实 SQLite Hub 经 REST 和 CLI 复验五类工作区文件、冲突审核、删除与精确备份。同一夹具在 Streamable HTTP 和 stdio 复验 MCP 接入。SQLite 冻结与恢复夹具通过。Hub SHA-256 为 `859e9252ff35e19a681f87b2b8a00c50dcfb7aba3bb40bad273c6e960e1170af`。

PostgreSQL 16.15 经 TLS `verify-full` 与 SQLite 双向切换。回迁核对 19 个记忆修订、3 个删除边界、3 个工作区文件冲突、2 个固定版本和 9 个记忆回执。复验文件同步和审核的原请求重放、私有范围拒绝及实际 `tasks.md` 回写。后续清理的稳定请求、外部图谱回收及跨库复验参见 [SQLite 组合知识清理回执与回迁](#sqlite-组合知识清理回执与回迁)。

Mantis 全量 Go 测试、vet、构建、golangci-lint 通过。定向竞态覆盖此次两个回归、旧文档和记忆加密迁移、密钥轮换、SQL 9 升级、备份恢复和图谱清理协调。SQLite 适配器竞态和 OpenSpec 严格校验通过。

```sh
go -C mantis test -race -count=1 -v -run '^Test(SQLiteWorkspace|MemoryFileSync|ProtectedMemory|ProtectedDocuments|PlanBundle|KnowledgeRetention|SQLiteRepositoryViews|SQLiteV9)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-workspace-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-workspace-hub
node e2e/mantis/hub-independent-credentials.mjs /tmp/mantis-workspace-hub
node e2e/mantis/sqlite-cutover.mjs /tmp/mantis-workspace-hub
```

## SQLite 任务写入与桌面升级验收

2026-12-03（北京时间）。任务创建、元数据、依赖与排序、租约释放和恢复、交接和回迁回执、检查点历史、注册决议及备份图谱引用查询进入 SQLite 适配器。Hub 保留权限、流程校验、事务编排及事件。检索 Hub 业务 Go 文件，SQL 查询和执行集中在适配器，Hub 保留通用事务边界。

SQLite 驱动先提交任务编辑后模拟应答丢失，原调用返回 `COMMIT_UNKNOWN`。旧重试在其他实例持有写事务时返回 `SQLITE_BUSY`。改造后，另一实例用原键从 WAL 读回原版本，拒绝异参和撤销后的重放，项目只有一条编辑事件。写事务内再次查重。检查点最新版本、分页历史和 MCP 恢复上下文在另一实例持有写事务期间读取上一已提交版本，提交后读取新版，页面游标未重复或漏读。

SQLite 3.51.2、SQL 053 双 Hub 存储合同为 7 通过、0 失败、0 跳过。真实 MCP HTTP 和 stdio 及 SQLite 冻结、恢复通过。PostgreSQL 16.15 使用 TLS `verify-full` 完成双向迁移。SQLite 回迁复验 11 条原任务详情回执、7 条历史和 7 条原生领单回执、4 条原生交接和 3 条原生续领。中断的续领只创建一次新租约。回迁后并发领单、接力、审核和实际 `tasks.md` 回写通过。Hub CLI SHA-256 为 `e2ad4999d857ec0051a3965feb8530fca034c055477a63f99177d190374c8d82`。

重新构建本地签名的 macOS Tauri 调试版应用包，从隔离安装路径运行随包 Hub。新库复验 WebView 连接、Owner 凭证转入钥匙串和重启持久化。复制 SQL 009 基线后再次启动，随包 Hub 自动升到 SQL 053，保留原 9 条迁移账本，并通过 REST 读到原项目的待办和已审核任务。独立代码测试核对 SQL 009 已发布的 4 个 REST 响应和 17 个 MCP 工具合同，覆盖旧审核回执、`tasks.md` 回写和备份恢复。

Mantis 全量 Go 测试、vet、构建、golangci-lint、任务及注册定向竞态、SQLite 适配器竞态、Go 格式与 OpenSpec 严格校验通过。

```sh
go -C mantis test -race -count=1 -v -run '^Test(SQLiteTask|TaskSnapshot|MCPSession|TaskRelease|TaskResume|TaskLease|Handoff|TaskBatch|TaskEdit|TaskDependency|TaskReorder|ConcurrentAgentHandoff|SQLiteV9|.*Registration.*)' ./hub
go -C mantis build -trimpath -o /tmp/mantis-task-hub ./cmd/mantis-hub
node e2e/mantis/storage-contract.mjs /tmp/mantis-task-hub
node e2e/mantis/sqlite-cutover.mjs /tmp/mantis-task-hub
DEVELOPER_DIR=/Applications/Xcode.app/Contents/Developer APPLE_SIGNING_IDENTITY=- npm --prefix mantis/web run desktop -- build --debug --bundles app
python3 e2e/mantis/desktop-keychain.py mantis/web/src-tauri/target/debug/bundle/macos/Mantis.app
```

## 四库报告来源与版本验收

2026-12-03（北京时间）。原门禁可放行 PostgreSQL 实际和目标 Schema 同为 1 的报告，也未核对报告内的提交与运行 ID。回归复现六处失败后，将预期 Schema 绑定到当前签出代码的连续迁移目录。报告需同时匹配实际和目标版本。CI 报告附 GitHub 提交 SHA 与运行 ID。矩阵和汇总绑定自身运行，发布绑定标签提交与对应的成功平台运行。重跑同一矩阵后端可覆盖该后端同名产物。 [GitHub Actions 内置变量](https://docs.github.com/en/actions/reference/workflows-and-actions/variables#default-environment-variables) · [GitHub 产物覆盖](https://github.com/actions/upload-artifact#overwriting-an-artifact)

| 引擎 | 本地真库版本和拓扑 | Schema | 通过 / 失败 / 跳过 |
| --- | --- | --- | --- |
| SQLite | 3.51.2，同机双 Hub | SQL 053 | 7 / 0 / 0 |
| PostgreSQL | 16.15，TLS verify-full，同机双 Hub | SQL 044 | 7 / 0 / 0 |
| MongoDB | 8.0.32，三成员 TLS，骤停原主节点后重选 | BSON 025 | 7 / 0 / 0 |
| ScyllaDB | 2025.1.17，固定镜像单节点、双 Hub | CQL 004 | 7 / 0 / 0 |

SQLite、PostgreSQL 与 MongoDB Hub 二进制 SHA-256 为 `e2ad4999d857ec0051a3965feb8530fca034c055477a63f99177d190374c8d82`。ScyllaDB 脚本构建的二进制为 `da5ac4711cbe5055cabec77c14e4edbe348cbf582398cf6d5e0f0bcc1f87bea9`。四份报告使用模拟的 CI 提交与运行编号，数据库、Hub 进程、用例结果与构建摘要均为实际测量。PostgreSQL 完整 CI 对应脚本同时验证角色权限、迁移审计和双向切换。

提取发布工作流原始前置步骤，在隔离 Git 仓库用 Bash 5 执行。GitHub 运行查询和下载使用测试替身。匹配报告通过，错提交、错运行、旧 Schema、全跳过、缺库及平台失败均在输出发布参数前被拒绝。报告校验回归 6 项，Reporter 缺失或错误 CI 身份拒绝、Actionlint、ShellCheck、Node 语法和 OpenSpec 严格校验通过。

GitHub API 复查 `man/main` 最新 push 平台运行 `46587736938` 已结束。托管作业因付款或消费额度限制未启动，步骤与报告产物均为 0。1.5 保持待托管验收。 [GitHub 平台运行记录](https://github.com/bingocatlion/agent-task/actions/runs/46587736938/job/142437667342)

```sh
python3 scripts/test-mantis-storage-contract.py -v
shellcheck scripts/verify-mantis-storage-contract.sh
node --check e2e/mantis/storage-contract.mjs
bash scripts/verify-mantis-storage-contract.sh /path/to/four-reports
```

## SQLite 组合知识清理回执与回迁

2026-12-04（北京时间）。在真实 SQLite 3.51.2、SQL 053 上打开两个 Hub Store。夹具实际删除第一个图谱对象后注入连接中断。修复前，改参与原请求使用同一请求 ID 仍能继续。补入中断状态后，备份导出仍通过，直到备份检查读取了待处理记录。图谱测试单独复现同一文件等长改写并恢复修改时间后仍保有旧身份。

| 检查 | 结果 |
| --- | --- |
| 原批次续跑 | 另一实例用原请求恢复，累计 2 个旧文件版本和 1 个图谱对象。相同请求重放原结果，异参返回 `CONFLICT`，项目只产生一次完成事件。 |
| 后续写入保护 | 同名、同大小、同修改时间的替换图谱和批次后新增图谱继续存在。写入第 4 版后，原批次选取时的第 3 版亦可读取。 |
| 本地对象身份 | 实际改写同一 inode 并恢复修改时间。文件标识变化，独立的删除检查拒绝旧候选。 |
| 备份与切换 | 未结算时拒绝冻结和备份，失败目录未生成。原请求完成后备份成功，SQL 9 备份恢复及升级回归通过。 |
| 往返切换 | 真 PostgreSQL 16.15 使用 TLS `verify-full`。源 SQLite 回执在 PostgreSQL 可重放，异参返回冲突。回迁 SQLite 核对 19 个记忆修订、3 个删除边界、3 个文件冲突、2 个固定版本和 11 个记忆回执，含两库各自新建的一份知识清理回执。回迁后两份回执均可复用，异参继续拒绝。 |
| 既有跨库行为 | 继续通过双 Agent 争抢、过期接力、审核、实际 `tasks.md` 回写、备份恢复和二次激活。 |

SQLite 双进程合同为 7 通过、0 失败、0 跳过。本地 PostgreSQL 往返使用同一实际 Hub 二进制，SHA-256 为 `f5c47c9bed5598f6e7b3c8e54367a91a479c0d1e4f441462b31e99ee6018844b`。SQLite 仍使用 SQL 053，PostgreSQL 仍使用 SQL 044。

Mantis 全量 Go 测试、构建、vet、golangci-lint 及格式检查通过。Hub 定向用例、SQLite 与图谱对象存储包通过竞态检测。图谱对象存储测试二进制可交叉编译到 Linux、Windows 和四种 BSD 的 amd64 平台。Node 语法、OpenSpec 严格校验及 HTML 检查通过。

本节覆盖 SQLite 的清理续跑以及两库已完成回执的往返。原生 PostgreSQL 的故障对账见 [PostgreSQL 组合知识清理续跑](#postgresql-组合知识清理续跑)。

## PostgreSQL 组合知识清理续跑

2026-12-04（北京时间）。使用真实 PostgreSQL 16.15、TLS `verify-full`、两个独立连接池及同一图谱目录。修复前，用原请求 ID 改参数会越过中断边界并继续清理，返回的错误为 `nil`。受限运行角色复验还复现了清理完成时删除待处理回执的权限错误。SQL 045 引入独立批次表，保留最终回执的追加权限。

| 场景 | 结果 |
| --- | --- |
| 删除首个对象后中断 | 另一连接池改参得到 `CONFLICT`。用原请求续跑累计 2 个文件版本及 1 个图谱对象。保留批次后新增或同名替换的图谱，以及批次准备后才变为可清理的文件版本。 |
| 最终回执写入失败 | 真实数据库触发器在两个文件已删除后拒绝回执。提交失败未发布完成事件。删除触发器后，重放返回原批次的 2 个对象，再重放获相同结果，完成事件只增加一条。 |
| 维护竞争 | 两个 Hub 连接池分别执行读取、发布和备份。已有维护锁挡住并发清理，备份捕获选择快照前已提交的图谱。 |
| 备份和冻结 | 待处理期间，原生备份和 PostgreSQL 回迁冻结检查返回错误。批次对账完成后可再次生成备份。 |
| 版本审计 | 从 SQL 044 升级时只追加 SQL 045。复验逐条比较前 44 条迁移账本，版本、摘要及应用记录均保留。 |
| 数据库角色 | 受限运行角色完成真实图谱清理。数据库拒绝此角色删除最终回执和更新已登记批次，也拒绝只读备份角色删除批次。 |

同一 Hub 构建的 PostgreSQL 与 SQLite 双进程存储合同各 7 通过、0 失败、0 跳过。PostgreSQL 报告为 TLS 双进程同机。二进制 SHA-256 为 `f7ab07d9b99f3b904321d54d8aafa8304895a233bc49cfc183aeae0983335d64`。Mantis 全量 Go 测试、构建、vet、golangci-lint 及格式检查通过。共享对象回收使用 SQLite 与图谱包竞态测试复验。

`e2e/mantis/postgres-schema.sh` 整体通过，覆盖 Go 和 CLI 的 SQL 045 升级、角色权限、原生备份恢复及 SQLite 双向切换。回迁再次核对 11 份记忆回执，包含两份知识清理回执。Go 重放验证另一角色被拒绝、Owner 取得原回执、异参冲突及项目快照保持原值。该命令使用默认 CLI 验收范围，Chromium 子用例未启用。

## MongoDB 组合知识清理续跑

2026-12-04（北京时间）。在 Go Driver 模拟部署及实际本机图谱目录上测试。修复前，已有完成回执的请求重新查询仓库并尝试规划候选，无法取得原响应。修复后，Owner 按原请求读取原回执，修改参数被拒。

| 故障与边界 | 结果 |
| --- | --- |
| 准备提交未确认 | 返回 `COMMIT_UNKNOWN`。两个图谱对象都保留，未开始外部删除。 |
| 已删除首个图谱后中断 | 本机真实删除先于模拟中断。另一存储实例用原请求结算 1 个旧文件版本和 1 个图谱对象，未再次扫描候选。改参或改请求 ID 返回冲突。 |
| 图谱替换与新增 | 第二个候选以相同大小和修改时间替换。替换对象与原批次后新增的对象均保留。原有历史图谱引用保护与图谱锁用例通过。 |
| 最终提交未确认 | 返回 `COMMIT_UNKNOWN`，没有报告未确认数量。驱动未重复执行清理回调。原请求续跑写入最终回执和完成事件。 |
| 原生备份和恢复 | 模拟快照读取到待处理记录后拒绝生成备份。离线 BSON 验包拒绝包含该记录的归档，目标连接未收到写入命令。 |

继续使用原回执集合和 BSON 025。MongoDB 真实副本集、共享卷与归档恢复验收由 6.5 跟踪。SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。SQLite 回归构建 SHA-256 为 `df2064a0fe43c8deb6194f6c6ffa3a9e4c14ea67e54a1c354847f9832009e2ed`。

Mantis 全量 Go 测试、vet、构建、golangci-lint 与格式检查通过。MongoDB、图谱对象包和 SQLite 清理定向用例通过竞态检测。带 `mongodb_integration` 标签的测试二进制通过编译。OpenSpec 严格校验通过，HTML 验收页在 Chromium 中核对了可见内容。

## MongoDB 图谱存储离线时的原回执

2026-12-06（北京时间）。MongoDB 8.0.32 同机三成员 TLS 副本集、BSON 030、两个独立客户端和实际图谱目录。修复前，共享目录不可用会使已结算请求在取回回执前报图谱锁错误。

| 验收 | 结果 |
| --- | --- |
| 图谱删除后中断 | 实际删除一个无引用图谱，随后中断。另一客户端可见同一个待结算批次，及首个事务移除的一个历史文件版本。 |
| 另一实例结算 | 原参数结算一个文件版本和一个图谱对象。待结算记录清除。项目事件序列只出现一条准备事件和一条完成事件。 |
| 图谱目录离线 | 原请求返回已提交的两个数量。异参重放返回 `CONFLICT`，非 Owner 被拒绝，新的清理请求仍需可用的图谱存储。项目事件游标保持原值。 |

已结算回执从 Owner 授权快照读取。新请求和未结算批次仍在持有维护锁时校验当前状态。复验使用 `TestMongoLiveReconciliation`。本夹具为单台宿主机，跨主机共享存储、迁移及目标负载继续由 6.5 跟踪。

同一构建的两个 Hub 进程在 MongoDB 主节点退出并重新选举后完成共享存储合同，7 项通过、0 失败、0 跳过。二进制 SHA-256 为 `81377c2e871162ade85643650c900cb5b15b50bc775dbb59e4a77d06db539175`。

## 跨后端维护故障与知识清理回执

2026-12-06（北京时间）。复验独立数据库连接下的原批次和项目事件。场景包含图谱存储不可用及维护锁被占用。

| 后端 | 注入条件 | 验收结果 |
| --- | --- | --- |
| SQLite | 维护锁路径指向目录，锁库无法打开 | 另一实例读回原回执，包含两个历史文件版本和一个图谱对象。 |
| PostgreSQL 16.15 TLS 1.3 | 独立连接持有图谱维护共享咨询锁 | 另一连接池读回两个历史文件版本和一个图谱对象。真实读取、发布和备份继续约束新的清理。 |
| MongoDB 8.0.32 | 图谱目录离线 | 同机三成员 TLS 副本集的独立客户端读回一个历史文件版本和一个图谱对象。见前一节真库记录。 |
| ScyllaDB 2025.1.17 | 图谱目录离线 | 同机三成员 TLS、RF3 的独立 CQL 会话读回一个历史文件版本和一个图谱对象。校验原租户根及 Owner。 |

本批三种后端均验证同键异参拒绝、非 Owner 拒绝、新清理仍需维护资源，以及回执重放前后项目事件游标一致。ScyllaDB 运行中的回收栅栏仍拒绝无法登记读快照的请求。此批覆盖已结算回执。跨主机存储和容量由各数据库验收项继续跟踪。

## 分支清单发布回执与跨库重放

2026-12-04（北京时间）。覆盖两实例 SQLite 3.51.2 及 PostgreSQL 16.15 TLS `verify-full`。修复前，SQLite 已持久化清单，但提交后的响应中断只返回底层 `unexpected EOF`。接入统一回执后，此处返回 `COMMIT_UNKNOWN`，另一实例可用原请求取回首次发布结果。

| 场景 | 结果 |
| --- | --- |
| SQLite 提交后断连 | 发布第 1 版后注入提交响应中断，再发布第 2 版。原请求重放得到第 1 版和原观测时间，当前清单仍为第 2 版。 |
| 参数与项目事件 | 调换分支列表顺序仍重放原回执。使用同一 ID 提交其他分支数据返回 `CONFLICT`。两次带 ID 的发布共写两条事件，重放未追加事件。 |
| CLI 与 Git | 在真实 Git 广告和 SQLite 服务之间截断首次提交后的 HTTP 连接。CLI 自动重试一次，仍读到第 1 版。用例继续覆盖推送、删分支、改默认分支、force-push 与 Git 读取失败。 |
| PostgreSQL 原生写入回滚 | 触发器拒绝回执写入。分支清单、项目事件和回执计数保持原值。移除触发器后，同请求完成发布。 |
| PostgreSQL 和 SQLite 往返 | 从 SQLite 暂存 1 份回执，激活 PostgreSQL 后重放原响应并拒绝改参。迁回 SQLite 时保留来源和原生 PostgreSQL 的两份回执，复验原响应和参数冲突。往返用例同时覆盖 Agent 接力、审核、`tasks.md` 回写与第二个 PostgreSQL 目标激活。 |
| MongoDB 和 ScyllaDB 适配器 | MongoDB 驱动模拟核对事务内回执和事件写入。ScyllaDB 离线根测试验证历史重放、异参冲突、授权和归档恢复。这两项仍需在最终真实数据库环境复验。 |

SQLite 双进程合同 7 通过、0 失败、0 跳过。SQLite 保持 SQL 053，PostgreSQL 保持 SQL 045。SQLite 合同和 PostgreSQL 往返使用同一二进制，其 SHA-256 为 `94c9f55b7f5c20c06c3a10b1cd27d2e87c458122a79248dd1e8cee1a1d67a87f`。

Mantis Go 全量验证和定向竞态验证通过。PostgreSQL 暂存后原命令重放通过真实 TLS 数据库的集成测试。MongoDB 和 ScyllaDB 集成测试入口通过编译。

## 分支授权回执与撤权复验

2026-12-04（北京时间）。分支访问策略接受可选的 `request_id`。输入摘要绑定仓库、预期策略版本、授权模式和各 Agent 的分支集合。读取回执前，服务仍校验 Owner 和仓库归属。

真实 SQLite 复现提交后断连返回 `unexpected EOF`。接入回执后，被截断的请求返回 `COMMIT_UNKNOWN`。第一版授权了两个分支，第二版撤销全部分支。Owner 调换分支数组顺序重放第一版时取得原回执。Agent 重放被拒，查询仍看不到已撤销的分支。复用同一个 ID 修改授权返回 `CONFLICT`。两次提交只产生两条授权事件。

SQLite 3.51.2、SQL 053 的双进程合同为 7 通过、0 失败、0 跳过。该构建的 SHA-256 为 `931e796dcf9f19a34097b484e0603a201f35ea756fb469db6d376ad8ef0d21b2`。Mantis 全量 Go 测试、构建、vet、golangci-lint、格式及全量竞态测试通过。

PostgreSQL 16.15、SQL 045 使用 TLS `verify-full`。触发器在授权和事件已写入事务后拒绝回执写入。提交失败后，策略、授权行、审计事件和回执计数均保持原值。移除触发器后重发成功。再发布一版缩小授权范围，重放仍返回原版本，当前授权维持收紧后的状态。

SQLite 暂存到 PostgreSQL 时复制一份授权回执，目标端拒绝 Reviewer 重放和 Owner 改参。迁回 SQLite 时复制来源、原生 PostgreSQL 的两份授权回执。复验两个原响应、改参冲突和当前授权版本。另将 ScyllaDB 离线归档暂存到真实 PostgreSQL，复验升级旧暂存记录、旧版本重放以及新授权保留。

`e2e/mantis/postgres-schema.sh` 整体通过。真实 TLS 往返还覆盖了双 Agent 接力、审批、`tasks.md` 回写及再次激活。OpenSpec 严格校验通过，HTML 验收页已用 Chromium 核对。

MongoDB 驱动模拟确认审计与回执同事务提交，另一连接读取历史响应时无需写入授权。ScyllaDB 离线根和归档测试恢复原回执，同时保持新策略。MongoDB 和 ScyllaDB 的真实数据库验收由 6.5 和 7.6 跟踪。两库集成入口已编译。

## PostgreSQL 普通心跳批次与同机容量

2026-12-04（北京时间）。PostgreSQL 16.15、SQL 045。真实 pgx 追踪先测到普通心跳执行 6 次驱动操作。应用修改后为 5 次，计数含开始事务和提交。新批次先取得任务行锁，再校验凭证与租约期限。一次返回续租后的代次和原检查点，并在同一事务更新 Agent 在线状态。

真库夹具让另一个连接持有任务行锁并提交过期租约。等待中的心跳返回 `LEASE_LOST`，租约和在线状态保持原值。验证还保留了项目锁无关的续租、进度事件、接力与旧代次拒绝。

容量夹具使用同一 10,000 任务项目、20 个活跃 Agent、两 Hub 进程和低权限数据库角色。PostgreSQL TLS 启用 `verify-full` 与 `synchronous_commit=on`。两种构建使用同一前端资源。每轮 1,280 次写入均成功。下表为同机交替复验，单位为毫秒。

| 顺序 | 构建 | 混合写入 p95 | 普通心跳 p95 | 看板首屏 p95 |
| --- | --- | ---: | ---: | ---: |
| 1 | 修改前 | 187.2 | 172.1 | 174 |
| 2 | 修改后 | 41.8 | 42.1 | 141 |
| 3 | 修改后 | 42.3 | 44.8 | 95 |
| 4 | 修改前 | 54.1 | 54.0 | 96 |
| 5 | 修改前 | 140.1 | 100.2 | 212 |
| 6 | 修改后 | 80.3 | 66.5 | 144 |

早一组对照中，修改前一次混合写入 p95 为 41.9 ms。修改后三次分别为 44.0、70.6、104.4 ms。同机负载存在波动，工作站同时运行了其他任务。操作数下降已通过真库追踪证明，整体 p95 改善尚未稳定复现。写入 50 ms、看板 500 ms 的门槛保持。

前后构建 SHA-256 分别为 `931e796dcf9f19a34097b484e0603a201f35ea756fb469db6d376ad8ef0d21b2` 和 `9f4e29bbe7e03fdafa2cd51b115f7d71a62aa954c4f88a6f781420cc3e65908b`。第二台主机在 SSH 版本交换前关闭连接。2026-12-04 的无交互 SSH 复查仍未建立会话。本轮尚未完成双机容量及共享图谱目录复验，5.5 继续开放。

`e2e/mantis/postgres-schema.sh` 完整通过。验证包括带竞态检测的 PostgreSQL 租约生命周期、运行角色权限、原生备份与 SQLite 双向切换。修改后的同一二进制通过 SQLite 双进程存储合同，7 通过、0 失败、0 跳过。Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。

## 图谱发布回执与跨库重放

2026-12-04（北京时间）。图谱上传的请求摘要绑定仓库、构建和制品 SHA-256。请求 ID 可选，Mantis CLI 为每个构建生成固定 ID。提交后断线时，原请求可通过另一实例取回首次结果。

SQLite 实测先复现提交后返回 `unexpected EOF`。接入回执后返回 `COMMIT_UNKNOWN`。另一实例先读到已发布的快照，再发布更新的默认分支快照。原请求重放返回原快照和首次发布时的 `current_for_branch`。状态接口仍显示更新的快照。复用同一个 ID 修改构建或制品返回 `CONFLICT`，两次有效发布共写两条项目事件。

真实 CodeGraph 1.5.0、Git、SQLite 和 CLI 验收在首次发布提交后截断 HTTP 连接。CLI 使用同一构建和制品再发送一次。继续验证默认分支、开发分支、同提交快照复用以及脏工作区内容未进入图谱。

SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。验收构建 SHA-256 为 `e80e67a5790296869c41e8c7bf7f7ae6a3a3da4e13765141ecbcfb9e8a53fe7c`。MongoDB 驱动模拟验证加密图谱、审计与回执写入及只读回放。ScyllaDB 离线归档核对构建、快照及原回执一致，恢复后可重放。两库集成测试入口已编译，真库复验列入 6.5 和 7.6。

PostgreSQL 16.15、SQL 045 使用 TLS `verify-full`。注入回执写入失败后，快照引用、就绪构建、当前指针、项目事件及回执计数均不变。移除触发器后，原请求成功发布。目标库可重放 SQLite 生成的历史发布回执，改制品和 Reviewer 越权重放被拒。

SQLite 向 PostgreSQL 暂存 1 份图谱发布回执。回迁 SQLite 时带回 5 份，其中含真实 CodeGraph CLI 生成的 3 份。复验来源回执和 PostgreSQL 原生回执，并核对默认分支仍指向新快照。回迁后经 SQLite MCP 实际查询 CodeGraph 生成的默认、开发及历史图谱，核对 7 份图谱快照和 7 个分支指针。SQLite 再次切到第二个 PostgreSQL 目标也通过。

首次运行可选的真实 CodeGraph 分支时，回迁断言漏计该夹具生成的 2 份分支清单回执。按实际发布路径更新预期计数后，完整往返及 PostgreSQL Go 竞态重放通过。Mantis Go 全量测试、构建、vet、golangci-lint、格式及图谱定向竞态测试通过。OpenSpec 严格校验通过，HTML 验收页经 Chromium 核对。

## ScyllaDB 规则发布与归档迁移

2026-12-04（北京时间）。ScyllaDB 新增租户 Owner 的规则集创建、草稿编辑、不可变发布、目录及历史读取。REST 与 MCP 使用相同的输入校验和业务方法，复用已有 CQL 节点表和迁移账本。

| 场景 | 本轮验收 |
| --- | --- |
| 未确认提交 | 离线 CAS 夹具模拟发布前中断，返回 `COMMIT_UNKNOWN` 且没有未提交版本。随后模拟发布成功后丢失应答，通过已提交租户根取回原发布。 |
| 草稿冻结和回执 | 修改草稿后，旧摘要发布返回 `VERSION_CONFLICT`。用原请求重放返回初始发布，修改请求指纹得到 `CONFLICT`。原冻结版本和继承的默认变量可读。全局规则只为每个跟随项目写一份发布事件。 |
| REST 和 MCP | Owner 经 REST 写草稿，经真实 Streamable HTTP MCP 发布，再回到 REST 重放相同结果。普通 Agent 的工具发现不显示发布入口，REST 写入和读取均被拒绝。此用例使用所实现的存储适配器和离线租户存储模型。 |
| 归档和暂存 | 同引擎离线归档恢复后可重放原发布。跨库投影核对草稿版本连续性、冻结文件坐标及原回执。真实 PostgreSQL 暂存 1 个规则集、2 个文件版本和 1 份冻结发布，取回原请求结果，读回编辑后的草稿和原发布正文。 |

真库暂存目标的数据库栅栏原已拦截新发布，接口却返回底层 SQLSTATE。统一事务出口补齐错误映射后，相同用例返回 `STORAGE_FROZEN`。原发布回执仍可重放。删除离线归档中的冻结文件版本时，投影拒绝导入。

最终构建 SHA-256 为 `47d48b3a00cfc5e82069c8e6150c5e968452369a73cda257c3ff997e82366337`。SQLite 3.51.2、SQL 053 双进程回归 7 通过、0 失败、0 跳过。PostgreSQL 16.15、SQL 045 完整数据库回归及冻结错误专项复验通过。Mantis Go 全量测试、构建、vet、golangci-lint、格式及规则发布定向竞态通过。

真实 ScyllaDB 服务夹具已增加双 Hub 断线重放、冻结清单及权限用例。本轮只做了该脚本的语法检查。项目和仓库绑定、规则委托、规则渲染及工作区同步仍待接入。ScyllaDB 真库复验继续由 7.6 跟踪。

## ScyllaDB 项目和仓库规则绑定

2026-12-04（北京时间）。Owner 可按项目或仓库固定一个已发布版本，或跟随最新发布。规则管理接口向 Owner 返回当前绑定及其优先级。更新可校验旧绑定，冲突返回 `VERSION_CONFLICT`。绑定变更和项目事件在同一个 ScyllaDB 租户头生效。

| 场景 | 本轮验收 |
| --- | --- |
| 选择规则和发布通知 | 离线双实例测试中，项目固定在第 1 版，仓库跟随到第 2 版。解除仓库绑定后回到项目固定版。第 3 版只通知仍在跟随的项目。 |
| REST 和 MCP | 通过真实 HTTP 与 MCP Streamable HTTP 验证 Owner 修改绑定、查询绑定和拒绝旧值更新。Agent 可以读授权项目的发布结果，禁止越权修改、读草稿、读其他项目及读取固定版本以上的发布。Agent 的直接规则查询隐藏标签专用正文。 |
| 归档和恢复 | 离线归档恢复后，两个作用域分别读回第 1 版和第 2 版。真实 PostgreSQL 16.15、SQL 045 经 TLS `verify-full` 暂存 2 条绑定，Owner 可读回准确的固定版本与跟随值，Agent 可读回仓库选中的发布正文。 |
| 兼容回归 | SQLite 3.51.2、SQL 053 双进程存储合同 7 通过、0 失败、0 跳过。绑定、规则发布和协议定向竞态测试通过。 |

红灯先后复现未实现绑定、MCP 未注册绑定工具、归档出现未映射记录。实现后上述用例均通过。SQLite 合同构建 SHA-256 为 `3c43887fe129c851d1613d6fbb4b801b8ceaee383fa7d0928cf40befffaed871`，合同结果 SHA-256 为 `50cf50e3fd629014b108dcab35392a5705d9c031b42a8d97327966656ee0b535`。

完整 PostgreSQL 回归先发现目标库暂存启动被误报为 Owner 凭证错误。修正后，目标库仍在启动时被写入栅栏拒绝。回迁冻结的原库可用已有 Owner 凭证提供只读查询。重跑 `e2e/mantis/postgres-schema.sh` 后，真实 TLS 数据库、切库往返和 CLI 迁移审计通过。Mantis Go 全量测试、竞态测试、构建、vet、golangci-lint 和格式检查通过。

已扩展真库服务夹具并通过脚本语法和集成编译检查。ScyllaDB 完整真库合同和容量复验仍由 7.6 跟踪。规则委托、任务渲染及工作区同步仍待接入。

## ScyllaDB 任务规则渲染

2026-12-04（北京时间）。ScyllaDB 通过独立的 `RuntimeRuleRenderer` 接口接入共享规则渲染器。项目规则资源、`get_rules`、REST `/rules/resolve` 及 `hub-resume` 复用该入口。权限、标签、计划仓库、规则发布及可见分支在同一租户快照读取。

| 场景 | 本轮验收 |
| --- | --- |
| 任务和仓库来源 | 离线双实例测试通过任务的 OpenSpec 计划推断仓库。指定错误仓库得到 `VALIDATION`，别的项目的任务 ID 得到 `NOT_FOUND`，访问别的项目得到 `FORBIDDEN`。 |
| 生效顺序和可见性 | 通用规则按作用域排序，再应用客户端规则及匹配任务标签的规则。无任务的仓库查询仅使用静态规则。限制分支时隐藏默认分支，授权后重新读取可见默认分支。 |
| 真实协议 | 经实际 REST 与 Streamable HTTP MCP 返回相同任务规则摘要。项目 MCP 资源只返回静态规则。启动提示显示发布版本，恢复提示附上渲染后的任务规则。覆盖 Cursor 文件头、Claude import 文件清单以及拒绝为任务生成静态文件清单。 |
| 跨库验收 | 离线 ScyllaDB 生成冻结归档。真实 PostgreSQL 16.15、SQL 045 经 TLS `verify-full` 暂存后，两端 Agent 查询得到相同的规则块、默认变量、顺序及可见默认分支。 |

红灯依次复现存储入口未实现和 MCP 缺少 `get_rules`。修改后两组测试均通过。SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。构建 SHA-256 为 `34c341fdb1c6e0bab23669d7add7f94e103dc3ff1431a6cd21f1a6ae095ce766`，合同结果 SHA-256 为 `5eb3980506fc6be0f8d0e1153b3a99719015394a932e07def4595409bd9c45f5`。

PostgreSQL 完整回归通过，覆盖 TLS 真库暂存、双向切库、回执和 CLI 迁移审计。Mantis Go 全量测试、构建、vet、golangci-lint、格式及规则定向竞态通过。

全量竞态首轮触发 Hub 包的 10 分钟总超时，且 SQLite 图谱备份用例未在原定窗口进入复制。该用例单独复跑通过。其余 Hub 用例分为四组，每组 37 项全部通过。按 Go 列出的用例逐项核对，共 149 项执行、0 失败、0 跳过。其他 Go 包在首轮竞态测试中通过。测试断言和超时配置保持原值。

已扩展真库服务夹具并通过 JavaScript 语法检查与 Go 集成编译。ScyllaDB 真库合同与容量复验仍由第 7.6 项跟踪。规则委托、项目变量和覆盖写入、旧式规则及工作区同步仍待接入。

## ScyllaDB 项目变量和规则覆盖

2026-12-04（北京时间）。ScyllaDB 通过 `RuntimeProjectRuleEdits` 接入已有 REST 和 MCP。Owner 根据当前修订或版本管理项目变量、项目覆盖与仓库覆盖。项目变量状态、覆盖正文、版本目录及适用事件经同一个租户头提交。

| 场景 | 本轮验收 |
| --- | --- |
| 变量和并发编辑 | 未配置变量的项目返回项目 ID 和修订 0。Owner 经 MCP 更新，经 REST 读回复验。另一实例使用旧修订更新返回 `VERSION_CONFLICT`。Agent 无权读取或改写管理数据。 |
| 覆盖和渲染 | 验证追加、替换和移除。仓库覆盖只影响该仓库。静态渲染应用项目变量与仓库移除，任务场景随后附上匹配标签的规则。Agent 可读取最终规则，写入及直接查询覆盖记录被拒绝。 |
| 同库归档 | 离线归档恢复保留项目变量修订、替换正文和仓库移除。覆盖索引的版本与正文不符时，归档投影拒绝迁移。 |
| PostgreSQL 暂存 | 真实 PostgreSQL 16.15、SQL 045 经 TLS `verify-full` 暂存 2 条覆盖。两端返回相同的项目变量、移除记录、规则输入和层次顺序。目标仍处于暂存阶段时，变量及覆盖写入返回 `STORAGE_FROZEN`。 |

红灯依次复现新存储入口未实现、MCP 发现缺少管理工具和归档含未映射的覆盖记录。相应功能接入后均通过。SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。构建 SHA-256 为 `1132006ae3c7e4e0294e49f5b187b91a8506852569a5753fe47dec45e98040b7`，合同结果 SHA-256 为 `ebd7bb8e2b520838a565ccd9b652be33591589aa58fbe37c7e594860b5bc6972`。

PostgreSQL 完整回归通过，包含 TLS 真库暂存、双向切库及 CLI 迁移审计。Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。Hub Go 竞态分组执行 148 项，SQLite 图谱备份用例单独执行，合计 149 项通过、0 失败、0 跳过。其余 Go 包的竞态检查也通过。

ScyllaDB 实库夹具已扩充变量与仓库移除流程，通过脚本语法检查和 Go 集成编译。规则委托、旧式规则、工作区同步及 7.6 的真库与容量复验继续开放。

## ScyllaDB 规则委托与凭证轮换

2026-12-04（北京时间）。Owner 可对当前主凭证配置草稿或项目覆盖委托。授权以项目、规则对象、动作和 REST 或 MCP 通道为坐标，并通过预期版本更新。独立凭证和宽限期内的旧主凭证无法沿用新主凭证的规则权限。

| 场景 | 本轮验收 |
| --- | --- |
| 策略与发现 | Owner 经 MCP 创建授权，经 REST 读取版本。只在符合通道的 MCP 工具发现中显示委托入口。未授权对象、别的项目、独立凭证、错误通道及 Agent 发起发布均被拒绝。 |
| 轮换与撤权 | 启用和撤销版本随主凭证轮换。旧主凭证仍在宽限期时，常规身份验证成功，编辑被拒绝。已打开的 MCP 会话在撤权后隐藏工具，重复调用仍被拒绝。 |
| 提交栅栏与审计 | 在离线双实例的租户头条件发布前插入撤权。旧操作重读授权后失败，草稿版本和内容保持不变。成功的草稿与覆盖编辑保留 Agent 作者及项目审计事件。 |
| 同库归档 | 离线恢复后，当前主凭证仍拥有启用的 REST 覆盖权限，已撤销的草稿授权仍关闭。归档拒绝关联独立凭证的授权记录。 |
| PostgreSQL 暂存 | 真实 PostgreSQL 16.15、SQL 045 经 TLS `verify-full` 暂存两条授权版本。新主凭证可按 MCP 通道读到受托草稿及原作者。旧主凭证、REST 通道和已撤销的覆盖权限均被拒绝。暂存栅栏拦截已有权限的新写入。 |

红灯依次复现原生授权入口未实现、MCP 管理工具未发布和归档授权记录未映射。相应实现接入后通过。SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。构建 SHA-256 为 `d0b02f391bc9ce9e2948ae925b4996eeda9fb044f7c4cc571d6f98cbad43730f`，合同结果 SHA-256 为 `da23971e81f71008d409b17da6c1d081b1c429ab9b9358d49d7eb8f69fd5360f`。

PostgreSQL 完整回归通过，覆盖 TLS 暂存、双向切库和 CLI 迁移审计。Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。Hub 竞态分组及独立备份测试合计 149 项通过、0 失败、0 跳过。其余 Go 包的竞态检查通过。

本轮扩展了 ScyllaDB 服务夹具，已通过 JavaScript 语法和 Go 集成编译。真实 ScyllaDB 集群与容量复验仍由 7.6 跟踪。旧式规则及工作区同步仍待接入。

## ScyllaDB 旧式规则兼容与版本迁移

2026-12-04（北京时间）。ScyllaDB 通过 `RuntimeLegacyRules` 接入已有发布、项目绑定、身份版本提示与渲染接口。旧式规则按原文字面渲染，固定绑定和跟随绑定各自选择有效版本。

| 场景 | 本轮验收 |
| --- | --- |
| 版本分配与并发发布 | 两个离线实例在同一次条件提交交错。先提交的实例取得第 2 版，后提交的实例重新读取头部并取得第 3 版。Agent 的发布和绑定请求被拒绝。 |
| 固定版本与跟随最新版 | 一个项目持续读取第 1 版，另一个项目取得最新发布。同优先级按规则标识排列。跨项目读取被拒绝。 |
| REST 和 MCP | REST 首次发布、MCP 再发布并固定版本。REST 渲染保留旧式模板字面量，并在新版规则块前输出。身份接口返回旧式版本提示，MCP 启动提示汇合新旧规则版本。两个提示均只返回版本坐标。 |
| 同库归档 | 离线归档恢复保留原文、旧版与最新发布的选择。删除中间版本后，归档投影拒绝迁移。 |
| PostgreSQL 暂存 | 真实 PostgreSQL 16.15、SQL 045 经 TLS `verify-full` 暂存 2 个旧式规则版本和 2 条项目绑定。保留原字节、作者、时间、固定与跟随选择及启动提示。暂存栅栏拒绝新发布。 |

红灯先后复现旧式入口未实现、MCP 发现缺少发布工具、归档未映射 8 条旧式记录。接入后全部通过。SQLite 3.51.2、SQL 053 同机双进程合同 7 通过、0 失败、0 跳过。构建 SHA-256 为 `2d64ff3b4b4d80fdbd0b8f8e669aa2610f9e059117e1ebcd5c5cc0bb59273d63`，合同结果 SHA-256 为 `c0af5c039ac154614e6fbfc6ba8e95d509d4f8e5f2772a1f9e79174f4c4710c6`。

PostgreSQL 完整回归通过，覆盖 TLS 暂存、双向切库及 CLI 迁移审计。Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。Hub 竞态分组及独立备份测试共 149 项通过、0 失败、0 跳过。其余 Go 包的竞态测试通过。

ScyllaDB 真库夹具已覆盖跨实例发布与绑定切换，通过 JavaScript 语法及 Go 集成编译。工作区同步及 7.6 的真库和容量复验继续开放。

## ScyllaDB 工作区规则同步与回执迁移

2026-12-04（北京时间）。ScyllaDB 的 `RuntimeRuleWorkspaces` 接通 REST 与 MCP。同步状态使用实际规则文件清单的摘要。工作区版本、两个最近目录、原请求回执与项目事件发布到同一租户头。

| 场景 | 本轮验收 |
| --- | --- |
| 文件清单和角色 | 真实本地 HTTP 与 MCP 会话使用离线 ScyllaDB 适配器。Claude 导入模式生成入口和规则文件，状态摘要与渲染摘要一致。写入 Agent 可以确认，只读 Agent 无确认权限且看不到其他主体的回执。 |
| 提交前与提交后断连 | 离线 CAS 注入提交前失败，目录未出现回执。同一请求再次提交并丢失成功应答，恢复原回执，未重复记录项目事件。通过 REST 重放 MCP 的原始请求得到同一结果。 |
| 版本漂移与撤权 | 并发发布规则后，已暂存的旧摘要确认被拒绝。Claude 切换模式时使用同一工作区版本。Owner 总览使用报告人的当前分支权限。提交前撤销 Agent 凭证使新请求和随后重放均被拒绝。 |
| 归档与恢复 | 同引擎离线快照恢复后保留原回执。移除历史回执后的租户树仍可导出，业务投影判定归档无效。 |
| PostgreSQL 暂存 | PostgreSQL 16.15 经 TLS `verify-full` 暂存了 1 个当前工作区和 2 条历史确认。读到第 2 版的当前状态，两次确认均可按原请求重放，异参返回 `CONFLICT`。暂存栅栏拒绝新确认。 |

RED 先复现 ScyllaDB 缺少工作区合同，接入后专项故障、隔离、REST/MCP 与同引擎恢复测试通过。PostgreSQL 完整迁移与回归脚本通过，追加的暂存写入栅栏用例已在单独的 TLS 真库复验。SQLite 3.51.2、SQL 053 同机双实例合同 7 通过、0 失败、0 跳过。二进制 SHA-256 为 `f8eb013c97bd762d307ca70b7b67aac7457ab7813945ace187d1593b5e789cf8`，合同结果 SHA-256 为 `d14042cb1487a65e7294dd7b937a25bdb1f7425dbfa708335bf0438e9f876570`。

Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。Hub 竞态分组共 149 项通过、0 失败、0 跳过。其余 Go 包的竞态测试通过。

ScyllaDB 双 Hub 真库脚本增加 CLI 实际写文件、第二次同步及原请求重放用例，已通过脚本语法和 Go 集成编译。本轮的 ScyllaDB 源为离线夹具，集群、容量与实际 CLI 跨 Hub 复验由 7.6 跟踪。

## MongoDB 跨库迁移预检

2026-12-04（北京时间）。`db-mongo-inspect` 读取经独立密钥认证的 BSON 备份，复核迁移账本以及归档声明的全部图谱对象。命令按请求租户提取业务记录，并输出脱敏计数、未映射记录数和认证清单摘要。

```sh
mantis-hub db-mongo-inspect -tenant team-a -backup /path/to/backup -backup-key-file /path/to/backup-key.json
```

| 检查 | 证据 |
| --- | --- |
| 队列与历史 | BSON 025 离线夹具保留当前队列位置、依赖来源、审核前置策略、计划修订和事件游标。 |
| 凭证与提交来源 | 旧代次的 Agent 凭证仍视为无效。最近一次任务提交保留原 Agent、原凭证和修订号。 |
| 数据边界 | 两个租户使用相同项目 ID，报告只计请求租户的记录及未映射回执。跨租户或跨项目依赖、重复 BSON 租户字段、活动依赖环全部被拒绝。 |
| 引用完整性 | 缺失仓库、事件游标缺口、与凭证不符的提交人都使预检失败。失败时返回空投影。 |
| 加密备份入口 | CLI 直接读取真实加密的 BSON 001 夹具，返回租户、计数和清单摘要。报告无原凭证摘要。请求备份内不存在的租户时无报告输出。 |

RED 依次复现缺少投影合同、重复租户字段漏检和提交来源未映射。专项测试通过 Go 竞态检测。MongoDB TLS 夹具已加入故障切换后创建加密备份、切断数据库配置并运行离线预检的步骤。本轮只运行了该脚本语法检查和 Go 集成编译。

Mantis Go 全量测试、构建、vet、golangci-lint 和格式检查通过。除 Hub 主包外的 Go 包通过全包竞态测试，Hub 主包的四项 MongoDB 备份测试通过竞态检测。SQLite 3.51.2、SQL 053 同机双实例合同 7 通过、0 失败、0 跳过。四库报告门禁的六项回归检查通过。

第 6.5 项保持开放。后续验收需要覆盖其余记录映射、源库冻结与封存、目标接写及真实往返。

## MongoDB 源库冻结与解冻

2026-12-04（北京时间）。MongoDB 8.0.32 同机三成员启用强制 TLS，初始主节点退出后由另一成员接任。两个现有 Hub 和一个在冻结期间启动的 Hub 连接同一副本集。

| 检查 | 验收结果 |
| --- | --- |
| BSON 026 启动 | 首个 Hub 初始化和审计 26 版目录。第二个 Hub 只审计启动，所有项目仍可访问。BSON 025 已确认、026 已准备的续跑通过驱动夹具。 |
| 冻结前排空 | Agent 有现存租约时，CLI 返回 `CONFLICT`，源库保持原可写代次。另一 Hub 释放任务后，Owner 冻结成功。 |
| 冻结期间 | 两个原 Hub 和重启实例均返回 `STORAGE_FROZEN` 拒绝创建任务，项目列表和 Agent 身份继续读回。相邻租户可以新建项目。 |
| 备份和预检 | 加密 BSON 备份保留租户、同一操作 ID 及冻结代次。无数据库连接参数的 `db-mongo-inspect` 读回一致状态。离线测试拒绝冻结状态与活动租约并存的归档。 |
| 代次与重放 | 同参冻结和同参解冻返回原转换结果。错误操作 ID 和解冻后晚到的旧冻结请求返回 `VERSION_CONFLICT`。解冻后经重启实例成功写入。 |
| 双 Hub 共用合同 | 7 通过、0 失败、0 跳过。覆盖并发领取、租约隔离、依赖、鉴权、文档、记忆和事件游标。 |

驱动测试确认写入栅栏和业务写入共享同一个 `snapshot/majority` 事务。冻结在获取九个写入分片后重新检查活动任务、未结算 Runner 和知识清理，活动任务拒绝时整个事务回滚。两个早期真库夹具调用分别修正了领单字段名和缺失的释放原因，随后从新副本集完整重跑。

合同报告 SHA-256 为 `c73c349cf0336f0e7bad2c4daaac92d644bb7ccce7c4da6a8918ed37428d7ec8`。真库日志 SHA-256 为 `ba326c0b2f51b92356c1a10341f919ac5da364b82662b1cdbb63a64da6dbb63d`。

```sh
mantis-hub db-mongo-freeze -tenant team-a
mantis-hub db-mongo-freeze -tenant team-a -action begin -operation move-a -epoch 1
mantis-hub db-mongo-freeze -tenant team-a -action cancel -operation move-a -epoch 2
```

Mantis Go 全量测试、构建、vet、golangci-lint、格式检查及 MongoDB 与 CLI 的竞态测试通过。SQLite 3.51.2、SQL 053 用同一构建通过 7 项双实例合同。发布门禁的六项报告检查通过。

示例代次取自空白夹具。实际操作使用状态命令返回的当前代次，并先停用未升级的写入实例。唯一目标绑定、永久封存、目标接写和真库往返继续由 OpenSpec 6.5 跟踪。

## MongoDB 冻结原库与备份一致性

2026-12-04（北京时间）。MongoDB 8.0.32 使用同机三成员强制 TLS 副本集。实际终止初始主节点并确认重新选主后，使用 BSON 027 和多个 Hub 验收。驱动测试另外演练了 BSON 026 已确认而 027 已准备时的升级续跑和重复审计。

| 检查 | 真库结果 |
| --- | --- |
| 原库身份 | 冻结结果及认证备份包含同一租户、操作 ID、代次和写入栅栏集合 UUID。原库同参重试返回同一冻结记录。 |
| 恢复副本 | 使用原生 `db-restore` 将同一加密备份写入独立数据库。相同 Owner、操作 ID 和冻结代次在旧二进制可解冻副本，BSON 027 拒绝并返回 `SOURCE_MISMATCH`。在线备份核对同样拒绝副本。 |
| 原库与备份 | Owner 在线核对返回 `source_verified`，清单摘要与租户 BSON 摘要均和离线预检一致。相邻租户在备份后新建项目也通过核对。 |
| 未映射记录漂移 | 在隔离夹具中只修改源租户一条尚未映射的命令回执，保持源身份和冻结代次。在线核对返回 `SNAPSHOT_MISMATCH`。还原该回执后再次通过。 |
| 权限与代次 | 项目 Agent 的凭证返回 `FORBIDDEN`。原库仍可用原操作与代次解冻并恢复写入，解冻后原备份在线校验被拒绝。 |
| 共用存储合同 | 7 通过、0 失败、0 跳过。 |

```sh
mantis-hub db-mongo-inspect -tenant team-a -backup /path/to/backup -backup-key-file /path/to/key.json -verify-live-source
```

在线核对使用源 MongoDB 连接配置和 `MANTIS_OWNER_TOKEN`。BSON 026 的冻结未登记原库 UUID，升级前应由原实例取消已有冻结，升级后再冻结并重新备份。

本轮 Mantis Go 全量测试、构建、vet、golangci-lint、格式检查、MongoDB 与 CLI 竞态测试及六项发布门禁报告检查均通过。合同报告 SHA-256 为 `214364160670ac0008bf5528550bee86e5fa04c81f0740cade236a4af2b705d5`。真库日志 SHA-256 为 `782e2e66de7f9353cbad6e75521c85f9eb6818ae2c7a2cffb7b781819afbcb0f`。

验收覆盖原库冻结身份和备份内容。唯一目标绑定、完整数据映射、永久封存、目标接写、跨引擎往返及跨主机目标负载仍由 OpenSpec 6.5 跟踪。

## MongoDB 到 PostgreSQL 暂存

2026-12-04（北京时间）。同机 MongoDB 8.0.32 强制 TLS 三成员在主节点被终止后重新选主。PostgreSQL 16.15 用 TLS `verify-full` 连接独立目标库。MongoDB 使用 BSON 027，PostgreSQL 使用 SQL 046。SQL 045 已应用的空目标库从旧构建升级到 SQL 046 时记录了新增迁移，并通过重复审计。

| 检查 | 真库结果 |
| --- | --- |
| 原库校验 | 加密备份与原库冻结操作、代次、集合 UUID 及内容摘要匹配后，才执行目标暂存。恢复副本和其他冻结操作被拒绝。 |
| 导入原子性 | 在已经开始导入项目和权限之后，任务表上的注入触发器返回 `P0461`。目标状态保持 `unstaged`，租户与凭证计数均为零。移除触发器后同一请求成功。 |
| 目标回读 | 原 Owner 与 Agent 凭证通过认证。目标 Hub 回读项目、任务、OpenSpec 依赖及原项目事件游标。`copied` 登记计划、仓库来源及依赖。未迁移的命令回执仍列于 `deferred`。 |
| 重放与独占 | 同一备份重复暂存返回原目标身份和报告。重新生成的第二份加密备份被拒绝，已有目标状态保持一致。 |
| 写入栅栏 | 目标 Hub 可以审计启动及读取。用有效写入 Agent 建单返回 `STORAGE_FROZEN`。暂存记录和写入栅栏由同一事务提交。 |

```sh
mantis-hub db-mongo-stage -tenant team-a -operation move-a -backup /path/to/backup -backup-key-file /path/to/key.json
mantis-hub db-cutover target-status
```

`db-mongo-stage` 使用 MongoDB 原库连接、原租户 Owner 凭证和已审计的 PostgreSQL 目标连接。数据库夹具通过 `e2e/mantis/postgres-schema.sh --mongodb-stage <mongod> <mantis-hub>` 启动。GitHub 的 MongoDB 存储作业已经接入这条命令，本轮验收使用本地真库运行。

同步跑过 PostgreSQL 原生回归脚本，覆盖原 SQLite 双向切换、ScyllaDB 暂存与迁移、真实 MCP、权限隔离、仓库和图谱。PostgreSQL 与 MongoDB 的共用存储合同均为 7 通过、0 失败、0 跳过。Mantis Go 全量测试、构建、vet、golangci-lint、竞态测试及 OpenSpec 严格校验通过。

MongoDB 合同报告 SHA-256 为 `c02d72bf4826f43f15216cd2103dc48340950406fc1e1f828902c5269e292829`。双库暂存日志 SHA-256 为 `48d855d839c3561ace36e0f9474927bab95adbfec8c7dde9a0387d41343d897a`。PostgreSQL 回归日志 SHA-256 为 `3b655e2aff1e7e15d5fb62d0e1b7fcfdedba130151caf0641e14e5c145247adb`。

唯一目标选择、剩余数据映射、MongoDB 源端永久封存、PostgreSQL 正式接写与回迁仍由 OpenSpec 6.5 跟踪。

## MongoDB 任务回执迁移与重放

2026-12-04（北京时间）。使用 MongoDB 8.0.32 三成员强制 TLS 副本集和 PostgreSQL 16.15 TLS `verify-full`。真实终止 MongoDB 主节点并重新选主后，使用 BSON 027 的冻结备份在 PostgreSQL SQL 046 暂存。

| 检查 | 验收结果 |
| --- | --- |
| 原始响应 | 任务当前标题已修改，单条和批量建单仍返回首次响应。批量结果保留原顺序和依赖。释放、编辑、心跳、检查点和审核回读与首次响应一致。 |
| 重试授权 | 变更输入后复用同一请求 ID 返回 `CONFLICT`。另一位持有写入权限的 Agent 使用该请求 ID 得不到原响应。新请求由目标写入栅栏拒绝。 |
| 租约与交接 | 领单和续领回执保持加密。重试已释放的旧领单返回 `LEASE_LOST`，首次空领单仍返回空。交接原任务、状态、版本和提交代次可回读，已释放的续领返回 `next_lease_lost`。 |
| 旧目标补导 | 先用旧构建生成原暂存记录。在回执表中途注入 `P0462`，暂存状态及已有计数原样保留，回执表仍为空。解除注入后同一备份补导成功，目标身份一致，继续拒绝新写入。 |
| 离线输入 | 缺失响应、重复响应序号和孤立响应项均被拒绝。合法旧回执的摘要大小写按原字节保留。 |

暂存回执只复制已映射的任务命令。其它领域的待迁移记录仍列于 `deferred`。已核对重放后项目事件游标与源一致，目标尚未接写。

MongoDB 和 PostgreSQL 共用存储合同各为 7 通过、0 失败、0 跳过。通过 PostgreSQL 原生回归、Mantis Go 全量测试、构建、vet、golangci-lint、定向竞态与 OpenSpec 严格校验。MongoDB 合同报告 SHA-256 为 `8f5974a2befb0e6c90df8d8338d114929b8bd1a2d245cf4645d3beb9f53396cf`。双库日志 SHA-256 为 `1569457d4bfd8e475709bd32013e8ee9dc1bf593eec1e0874572548552c5a80a`。PostgreSQL 合同报告 SHA-256 为 `85d618eaf2e02f03eb13065cb76a62318121ba93d59e5d4c23633b36b2d43744`，回归日志 SHA-256 为 `65d8fb2ef4ba43fd6e118e2d0bd6db41dee8662c508bf82c5c163f45863ff1c8`。

## MongoDB 凭证回执迁移与撤权

2026-12-04（北京时间）。使用 MongoDB 8.0.32 强制 TLS 三成员副本集和 PostgreSQL 16.15 TLS `verify-full`。终止 MongoDB 主节点并重新选主后，通过 BSON 027 的冻结备份，分别验证 SQL 046 空目标直导和已有任务回执目标的增补。

| 检查 | 验收结果 |
| --- | --- |
| 回执完整性 | 复制两份独立凭证签发、两份主凭证轮换和一份续期回执。当前 Owner 原键重放有效签发和轮换可取得原来返回的凭证，续期只返回原元数据。变更参数复用原键返回 `CONFLICT`。 |
| 权限与撤销 | 已撤销的签发和已被取代的轮换无法再次取得凭证。三个旧凭证无法通过身份验证。有效的独立凭证仅可访问原授权的相邻项目。非 Owner 请求重放返回 `FORBIDDEN`，新的签发请求返回 `STORAGE_FROZEN`。 |
| 旧目标增补 | 原暂存只含任务回执。向 `command_receipts` 注入 `P0462` 后，暂存报告和已有回执行数保持不变。移除故障后，同一备份补导成功，目标身份一致。 |
| 离线输入 | 归档投影拒绝普通 Agent 署名的 Owner 回执、截断密文和绑定到其它项目的续期元数据。 |

两次真库夹具的 MongoDB 共用存储合同各为 7 通过、0 失败、0 跳过。空目标直导日志 SHA-256 为 `dd9883ed72f0e4b14205aaf447f77ea1f650c8f601b23b90142ff9fc7eb8746c`，报告 SHA-256 为 `2e8fecf15ae25aefd543c0cbca2e98e1e61e61f543494ca258e285bd09b2ac0d`。旧目标补导日志 SHA-256 为 `93f20be70be551500a4720e53074f25f14459ce9bc4c910969c10f5269dbbfce`，报告 SHA-256 为 `64815059e94cbe06c1d79be46fa41927e740903da1cc3848711e7b7431ef38d9`。

凭证授权代次及未映射状态继续登记在 `deferred`。唯一目标绑定、源端封存、接写和跨引擎往返仍由 OpenSpec 6.5 跟踪。

## MongoDB 检查点历史迁移

2026-12-04（北京时间）。MongoDB 8.0.32 同机三成员强制 TLS 副本集在主节点突然终止后完成重新选主。使用 BSON 027 冻结备份，向 PostgreSQL 16.15 TLS `verify-full` 的 SQL 046 目标导入检查点。

| 检查 | 验收结果 |
| --- | --- |
| 断点数据 | 暂存保留两个历史版本和一个当前快照。SQL 回读原版本号与正文。空目标直导和已有凭证回执的目标补导结果一致，`deferred` 不再登记已导入的 `task_checkpoints`。 |
| 在线回读 | REST 任务详情与源库返回相同快照。MCP `get_latest_snapshot` 回读第 2 版及原保存时间，`list_snapshots` 使用 `before_version` 继续读取第 1 版。相邻项目凭证读取任务返回 `FORBIDDEN`。原第 1 版保存请求仍可按原输入重放。 |
| 事务回滚 | 先导入历史版本，再在最新记录表注入 `P0462`。历史行数、已有回执行数和原暂存报告保持不变。移除触发器后，同一备份补导并保留原目标身份，目标仍拒绝新业务写入。 |
| 离线输入 | 单元测试覆盖乱序归档、版本缺失、孤立历史、任务最新快照与历史不符、未知作者。旧构建实测暂存报告缺少检查点版本计数。 |

两次真库夹具的 MongoDB 共用存储合同均通过发布报告验证，各为 7 通过、0 失败、0 跳过。直导日志 SHA-256 为 `5c757aea9aa607ccf8cde81c649910300efd2f136c140af7bda2ad53b79854f1`，报告 SHA-256 为 `2761b9a0b6133e7bfe1bce538d3f1b75b12d3f011634d312764af8eba8d5042a`。旧目标补导日志 SHA-256 为 `97e2f74a30dc006ab1e1bb0d183dffb1a6a5ae5ddbdb851c2ef1a0b001c449a5`，报告 SHA-256 为 `7c579fc8d638cd8f93306b83b1857bfca04ca087a65c7f8aff8dde33d248b1e1`。

Mantis Go 全量测试、构建、vet、golangci-lint、MongoDB 与 PostgreSQL 存储包及 Hub CLI 的竞态测试通过。全仓 `errcheck` 另报告其它文件中 17 处未检查的关闭或清理返回值，两家存储包的 `errcheck` 通过。

独立运行原生 PostgreSQL 回归脚本，Go 和 CLI 的数据库迁移、双库往返和回执重放均通过。PostgreSQL 共用存储合同为 7 通过、0 失败、0 跳过。从原始 stdout 提取的合同报告通过门禁，SHA-256 为 `9c0b179bf510f74a162ce181eedf5458f40d5b6732f9a07634b07d9055829b71`，回归日志 SHA-256 为 `1e98d54d8167a398b3dfd22566d8a12723718dbbca47e67d7e73893b867d3463`。

验收覆盖原库冻结到目标暂存。剩余记录映射、唯一目标绑定、源端封存、目标接写和跨引擎往返由 OpenSpec 6.5 跟踪。

## MongoDB 审核来源与待回写迁移

2026-12-04（北京时间）。MongoDB 8.0.32 同机三成员强制 TLS 副本集在主节点意外退出后重新选主。使用 BSON 027 冻结备份，分别向 PostgreSQL 16.15 TLS `verify-full` 的 SQL 046 空目标和已有回执与检查点历史的旧目标导入。

| 检查 | 验收结果 |
| --- | --- |
| 提交凭证来源 | 导入三项提交关系和一项返工关系。SQL 连接原 Token、提交人和任务审核版本，确认打回的任务保留原提交凭证和返工优先期限。数据库检查仅使用测试数据。 |
| 打回与优先期限 | MongoDB 真实审核打回后，其他有写权限的 Agent 领单收到 `NOT_CLAIMABLE`。目标暂存保留指定 Agent 及有效期限，实际接写后的领单留待切换验收。 |
| 待回写队列 | 审核通过的 OpenSpec 任务保留原计划、任务键、版本和仓库验证信息。Owner 从两端 REST 读到同一待回写记录，普通写权限 Agent 收到 `FORBIDDEN`。 |
| 旧目标回滚 | 三类数据已写入事务后，更新暂存清单时注入 `P0462`。提交关系、返工优先权、待回写行数、已有回执行数、检查点历史和报告均回滚。取消故障后用同一备份补导成功，目标身份一致。 |
| 非法归档 | 单元测试覆盖孤立或主体不符的返工优先权、待回写版本或计划不符及已同步任务的残留意图。旧版真库暂存缺失来源批次，新版消除了对应 `deferred` 计数。 |

两次真库夹具的 MongoDB 共用存储合同均通过报告验证，各为 7 通过、0 失败、0 跳过。空目标日志 SHA-256 为 `578f9f3e122d72cd266093d4275f67150539b7b41195be33795686d30272ab79`，报告为 `9658846a515c55338430deea70802aaf6cc81294175d2e336842c85854211591`。旧目标日志为 `a92c225ad88ceb7ba37a6bcfc3aea0010f0149803117d113e59ca886cd90e80b`，报告为 `92f2c006333c0a0b425fb8231611ac0496432d9b26239db8fa3b15b8aae9369b`。

原生 PostgreSQL 真库回归完成，ScyllaDB 来源关系与接写后的返工权限复验通过。PostgreSQL 共用合同报告为 7 通过、0 失败、0 跳过。日志 SHA-256 为 `8ce47243244d0e35046e7d112205122a58d2a0181358988be15fc1636b98b0e9`，报告为 `2d1ad9a27aa8cba4c10135f87b8ebee9868d7bed69b2ce0aac444fb57b1f4c0f`。

Mantis Go 全量测试、构建、vet、golangci-lint、两家存储包与 Hub CLI 的竞态测试、OpenSpec 严格校验均通过。两家存储包的 `errcheck` 通过，全仓仍报告与本次修改无关的 17 处关闭和清理返回值未检查。

本轮验收涵盖待回写队列的迁移与权限，已完成的回写确认回执、源端封存、目标接写和跨引擎往返仍由 OpenSpec 6.5 跟踪。

## MongoDB 回写确认回执迁移

2026-12-04（北京时间）。MongoDB 8.0.32 同机三成员强制 TLS 副本集在真实主节点进程终止后重新选主。使用 BSON 027 冻结备份向 PostgreSQL 16.15 TLS `verify-full` 的 SQL 046 目标直导，并补导一套已有审核来源与待回写队列的目标。

| 检查 | 验收结果 |
| --- | --- |
| 历史回执 | 在源库分别提交一次 `tasks.md` 冲突和一次确认，并重新导入变更以更新当前清单摘要。目标读取两条原回执，保留原仓库、路径、任务版本、文件摘要、冲突明细和记录时间。 |
| 原请求重放 | REST 可按原请求重放确认和冲突，MCP `mark_spec_synced` 返回原确认数。重放后项目事件游标保持一致，已确认任务仍不在待回写队列。 |
| 权限和冲突 | 非 Owner 读取回执返回 `FORBIDDEN`，在其他变更查询相同确认 ID 返回 `NOT_FOUND`。相同确认 ID 使用不同文件摘要返回 `CONFLICT`，新的合法确认请求返回 `STORAGE_FROZEN`。 |
| 旧目标回滚 | 在 `command_receipts` 的回执增补中注入 `P0462`。原报告、回执行数、检查点历史、提交关系与待回写队列保持原样。解除故障后同一备份补导成功，暂存身份不变。 |
| 离线输入 | 单元测试拒绝错误的计划键、主体和请求摘要、结果与原文件摘要不符、未来任务版本、异常源路径及其它引擎的摘要模式。旧版真库目标查询已确认回执返回 `NOT_FOUND`，新版修复。 |

两次 MongoDB 共用存储合同均通过报告验证，各为 7 通过、0 失败、0 跳过。空目标日志 SHA-256 为 `a712e49db1098dbb03d97b90b5d075989c7ef0eee430a405af10f0670550a119`，报告为 `2fe8b6ec31bb8d719a6df6b240f29374e079b9a6f611b38e8481ef660f15af0f`。旧目标日志为 `6ab0ba65c42ad86d2362e9f9f13383c42805b4c21d5008be57b9860ec5a4676d`，报告为 `563cb682863532606ed4e7ab983ba7e94871b042f34dd48c9dc89331187a0d62`。

Mantis Go 全量测试、构建、vet、golangci-lint、MongoDB 与 PostgreSQL 存储模块及 Hub CLI 的竞态测试、六项发布门禁测试均通过。两个存储包的 `errcheck` 通过，全仓另报告其它文件有 17 处既有关闭或清理返回值未处理。

原生 PostgreSQL 真库回归通过，覆盖 SQLite 双向迁移、已有回写回执重放和 ScyllaDB 暂存。PostgreSQL 共用合同为 7 通过、0 失败、0 跳过。回归日志 SHA-256 为 `af202b7a81e182b41d2e154c88176d5653dd722a6ecaf5e07629f4a93430bc00`，报告为 `de6c79130bd8664f0155850cc0d581cfd836a2ee0692c5d140c17b7cda0ef3dd`。

阶段验收覆盖待回写任务和历史回执在冻结备份中的迁移。源库封存、目标接写、剩余数据映射和跨引擎往返由 OpenSpec 6.5 跟踪。

## MongoDB 封存前目标核验

2026-12-04（北京时间）。使用 MongoDB 8.0.32 同机三成员强制 TLS 副本集与 PostgreSQL 16.15 TLS `verify-full`。主节点进程终止并完成选主后，使用 BSON 027 冻结备份和已审计的 SQL 046 目标。

| 检查 | 真库结果 |
| --- | --- |
| 原 Owner 与坐标 | 同一份认证备份、冻结代次和目标 ID 返回原暂存报告。错误目标、无权凭证及从同一备份恢复的 MongoDB 副本均被拒绝。 |
| 拒绝不完整数据 | 业务夹具仍含 `projects.lease_clock` 等待映射项，封存前检查返回 `CUTOVER_INCOMPLETE`。完整夹具包含项目、任务、事件和原建单回执，返回 `ready`。 |
| 检测同数量漂移 | 短暂禁用测试库的写入触发器，修改任务标题并恢复触发器。记录数量维持原值，核验返回 `TARGET_MISMATCH` 并定位 `tasks`。修改暂存报告中的计数也被拒绝。恢复原值后重复验收成功。 |
| 保持写入栅栏 | 原请求回执可重放。目标的新请求仍返回 `STORAGE_FROZEN`，MongoDB 原冻结代次保持一致。检查仅创建随事务清除的 PostgreSQL 临时表。 |

```sh
mantis-hub db-mongo-ready -tenant team-a -operation move-a -target-id TARGET_ID \
  -backup /path/to/backup -backup-key-file /path/to/key.json
```

MongoDB 夹具与 PostgreSQL 原生真库回归各为 7 通过、0 失败、0 跳过，报告均通过发布门禁。MongoDB 日志 SHA-256 为 `2927e274030c1969d06f9c62c8cd705904e6ca7132e034f7c0aa6fe746c9f5f4`，报告为 `e364d9fa807d599591b373fe6c6118d90586e347c085cda043e749682627c4d8`。PostgreSQL 日志为 `858e49d99b6308e07171462d4fcb91dcfbffae6e33904f843ae8780d54321cf7`，报告为 `dc6bbe724353a9cb3f64bde55214a01ed21dd15c17f3dad7f34b2903c7e617fc`。Go 全量测试、构建、vet、golangci-lint、两家存储包和 CLI 竞态测试及 OpenSpec 严格校验通过。

通过 `MANTIS_OWNER_TOKEN` 和源、目标数据库连接配置校验。数据库核验角色需要读取业务表、审计目录以及在目标库创建临时表的权限。`ready` 表明本次比对通过。唯一目标的永久封存、目标接写、其余数据映射和回迁仍由 OpenSpec 6.5 跟踪。

## MongoDB 唯一目标封存

2026-12-04（北京时间）。MongoDB 8.0.32 同机三成员 TLS 副本集实际终止主节点并重新选举。BSON 028 真库在两个独立的 PostgreSQL 16.15 SQL 046 目标暂存同一认证备份，两个连接均使用 TLS `verify-full`。

| 检查 | 真库结果 |
| --- | --- |
| 完整性门禁 | 仍含待映射数据的目标拒绝封存。错误目标 ID 和从冻结备份恢复的副本均被拒绝。 |
| 唯一目标 | 两个均已就绪的目标并发请求，只提交一个封存回执。回执保留原冻结代次、来源 UUID、清单摘要和胜出目标 ID，封存代次加一。失败的一方收到 `SOURCE_SEALED`。 |
| 重放与写入栅栏 | 原请求重试返回相同回执。旧取消操作与后续重新冻结均返回 `SOURCE_SEALED`。现有源 Hub 和重启后的源 Hub 均拒绝新写入。两个 PostgreSQL 目标保持暂存。 |
| 备份恢复 | 封存库可导出原生加密备份。离线预检回读原封存回执。恢复副本可启动，继续拒绝业务写入，不能作为原来源重放封存。 |

```sh
mantis-hub db-mongo-seal -tenant team-a -operation move-a -target-id TARGET_ID \
  -backup /path/to/backup -backup-key-file /path/to/key.json
```

MongoDB 真库合同 7 通过、0 失败、0 跳过。报告通过发布门禁。真库日志 SHA-256 为 `71b9d2491b407f25d9ca27b66c0a9688d9e3f15c186d98b8f3a46ff5a5844f8f`，合同报告为 `2022b8f72bdb73074898cc8e33711dccb459ac4392e9d7d7f54aaf730282114e`。Go 全量测试、构建、vet、golangci-lint、存储与 CLI 竞态测试、升级和非法备份单元测试通过。全仓 `errcheck` 仍报告 17 处其它文件的既有问题。

验收使用隔离库，覆盖源端封存。PostgreSQL 消费实时封存回执并正式接写、剩余数据映射、回迁和目标拓扑负载仍由 OpenSpec 6.5 跟踪。

## MongoDB 到 PostgreSQL 接写

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同机三成员强制 TLS 副本集实际退出主节点并重新选举。两个 PostgreSQL 16.15 目标通过 TLS `verify-full` 连接。夹具用原 SQL 046 构建暂存其中一库，再升级到 SQL 047，逐项核对前 46 条迁移记录及原暂存报告。另一个目标直接安装 SQL 047。

| 检查 | 真库结果 |
| --- | --- |
| 原源库与目标 | 冻结尚未封存、恢复的 MongoDB 副本、另一目标 ID、错误 PostgreSQL 连接和封存后的任务行漂移均被拒绝。 |
| 接写回滚 | 确认目标写入触发器已在事务内移除后，写入接写回执时注入 `P0471`。回滚保留原暂存报告，正常 API 仍拒绝新写入。 |
| 接写与重复请求 | 两个并发的原请求返回同一接写回执。目标回读精确封存、原激活身份与时间，接写后继续回放原建单请求。目标允许新建任务、重新启动并继续领取迁移任务、交接和审核。源库及竞争目标继续拒绝写入。 |
| 目标原生恢复 | 备份恢复至独立 PostgreSQL 后获得新目标 ID，保留封存及原接写记录。副本返回 `copy-frozen`，可以使用原 Owner 启动并重放已有请求，新业务写入和以原 ID 接写均被拒绝。 |

```sh
mantis-hub db-mongo-activate -tenant team-a -operation move-a -target-id TARGET_ID \
  -backup /path/to/backup -backup-key-file /path/to/key.json
```

`db-mongo-activate` 从原 MongoDB 读取封存回执，使用原始冻结备份及原 Owner 凭证连接 PostgreSQL。验收使用全部记录可映射的租户。业务夹具仍有租约时钟等映射待完善，切换回 MongoDB 和跨主机目标负载仍由 OpenSpec 6.5 跟踪。

MongoDB 与 PostgreSQL 原生回归的共用存储合同各为 7 通过、0 失败、0 跳过，均通过发布报告门禁。MongoDB 运行日志 SHA-256 为 `ae8850368509a2d2a64cc1cd0437f9b13b0726c52ab8bff63238c4b092b21f7c`，报告为 `6d59e39a05e5027be298195bd95afb2bf08b0944bf69c98b3142c527080c9be0`。PostgreSQL 回归日志为 `38124c7ecea9648297bcd361308ee084ae4cfc0efd67dc0497b1ecd99e81c47e`，报告为 `f1974a3f5e6f3a922d0a89c33470d3680fa50b955d5fb236413cb24561f40e10`。Go 全量测试、构建、vet、golangci-lint、存储与 CLI 竞态测试及 OpenSpec 校验通过。

## MongoDB 项目租约时钟迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 三成员强制 TLS 副本集在主节点退出后重新选举。PostgreSQL 16.15 使用 TLS `verify-full` 和 SQL 048。

| 检查 | 真库结果 |
| --- | --- |
| 时钟与原 Agent | 保留 MongoDB 项目最近租约时间，相关计数由 `deferred` 转入 `copied`。目标使用原 Agent Token 领取迁移任务，租约期限不早于来源时钟加默认租期，完成交接与审核。 |
| 时钟落后保护 | 独立源租户的项目时钟设为比 PostgreSQL 快 30 分钟。暂存保留原时间。`db-mongo-ready` 和 `db-mongo-seal` 均返回 `TARGET_CLOCK_BEHIND`，目标继续暂存，源库仍可取消冻结。接写事务复用同一时间检查。 |
| SQL 047 旧暂存补导 | SQL 048 保留前 47 条迁移记录。向时钟表注入 `P0481` 时，同一备份补导回滚，表保持为空，原暂存报告保持一致。移除触发器后补导成功，沿用原目标 ID 和源清单摘要。 |
| 两库写入和恢复 | 正常时钟下复验唯一封存、接写回执回滚和并发重放。原源库、竞争库以及恢复的 PostgreSQL 副本持续拦截新写入。 |

本次保留来源时间，并在切换时核对目标数据库时钟。数据已完整映射的租户可以继续使用原 Agent。仍含其它未映射数据的租户保留封存限制。回迁和跨主机负载仍由 OpenSpec 6.5 跟踪。

首轮 MongoDB 共用合同的批量建单请求超时，报告为 6 通过、1 失败、0 跳过，门禁拒绝。使用同一 Hub 二进制复跑完整 TLS 夹具后，MongoDB BSON 028 与 PostgreSQL SQL 048 共用合同各为 7 通过、0 失败、0 跳过，均通过报告门禁。首轮报告 SHA-256 为 `958a3e62b9a9770ee768ed27e4b08685d57093a68cdc7254c5f654f5f5ce96ec`。MongoDB 复验报告为 `44e41761f6e7cd34ff4d0d9b97a3397f11e16a01e4aeaac5c4bb47488a9d198f`，日志为 `7a4f582673e067367f94b5ec475ffe5f79ffbd4721b843bbd2dccf761e3b3a5c`。PostgreSQL 报告为 `fc26658263cdb7c9e8c01c18760bd92c8819797b967bbfa10ab8274baa72573c`，日志为 `9d0dd70cc9daea29d877bd089aaeb0d1e76c5f89a721a02dbf4bf049b706fdac`。

## MongoDB 项目授权与凭证签发代次迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员强制 TLS 副本集在主节点退出后重新选举。PostgreSQL 16.15 SQL 049 使用 TLS `verify-full`。

| 检查 | 真库结果 |
| --- | --- |
| 原授权历史 | Agent 的第二项目授权撤销后恢复为只读。SQL 049 保存授权代次 2 及新 Token 签发代次 2，代次 1 沿用缺省值。 |
| 旧目标补导 | SQL 047 和 SQL 048 的暂存库保留原账本、目标 ID 与源备份清单。向第二张代次表注入 `P0491` 时，两张新表和暂存报告一起回滚。移除故障后用原备份补导。SQL 047 路径也验证租约时钟补导。 |
| 数据漂移 | 保持行数不变，改写凭证签发代次时核验返回 `TARGET_MISMATCH`，封存后改写项目授权代次时接写返回 `TARGET_MISMATCH`。两次均保留原目标的停写状态。 |
| 接写后权限 | 原撤销 Token 返回 401。代次 2 的 Token 可直接读取原授权项目，访问其他项目或发起写入返回 403。原 Agent 主凭证仍可领取迁移任务、交接并提交审核。 |

SQL 048 的失败对照在真库暂存中返回 `undefined !== 1`，证明报告未包含授权代次。对照日志 SHA-256 为 `a8e6d3dfdbc05833120f371ce2bed31ee871d68867a2d9c198ed741d50443fa0`。SQL 049 完整复验的 MongoDB 共用存储合同为 7 通过、0 失败、0 跳过，通过报告门禁。报告 SHA-256 为 `b0750c6b99603641740b68e383193f56575a93cdb8e17b96f2cbd14d4a4e04c7`，日志为 `d3d4bca8abd52c6530bdd82d92bea68d66d9c13df8d5fbef31c455451fe8a113`。

SQL 047 升级路径的 MongoDB 合同同为 7 通过、0 失败、0 跳过，报告 SHA-256 为 `c3ff3dcd4b9ab9d9679a85091d814bff8226d1f23ad29300198c9529690fe54e`，日志为 `c96cc109ed46699116a69e73943f6bf212627e9c2a4965f91ed18303851706b6`。PostgreSQL SQL 049 的真库迁移和双向 SQLite 回归通过，共用合同为 7 通过、0 失败、0 跳过，报告为 `486a7ad43cd2df19b5db2e2660a988c2da12f82412b74b66d2c14ddc0050fa96`，日志为 `7e3668c775dd461ebbe8063143ea7f3b19b91e129c1a775e178c4914cb86f3a9`。Go 全量测试、构建、vet、golangci-lint、存储与 CLI 竞态测试和 OpenSpec 校验通过。

数据已完整映射的租户可按原凭证继续工作。仍有未映射数据或需要回迁 MongoDB 的租户继续由 OpenSpec 6.5 跟踪。此演练使用同主机故障夹具，跨主机负载验收仍待完成。

## MongoDB 加密文档历史迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员强制 TLS 副本集实际退出主节点并重新选举。PostgreSQL 16.15 SQL 049 使用 TLS `verify-full`，内容密钥与原 MongoDB、备份密钥独立。

| 检查 | 真库结果 |
| --- | --- |
| 原范围与版本 | 同一项目文档的第 1、2 版及同名任务文档按原版本、作者、媒体类型、时间与正文回读。另一个含 OpenSpec 计划的冻结租户在 PostgreSQL 暂存时读回变更级文档。 |
| 分离内容密钥 | 仅提供目标内容密钥尝试暂存会被拒绝。显式提供原内容密钥后， PostgreSQL 仅登记自身内容密钥。文档表未出现夹具测试正文。 |
| 原暂存补导与回滚 | SQL 049 旧暂存保留原目标 ID、源清单摘要及版本账本。文档表写入时注入 `P0511`，文档、目标密钥登记、原写入回执及暂存报告一起回滚。移除故障后以同一备份补导。 |
| 等行数漂移 | 将版本 2 的密文放入版本 1，封存前核验拒绝。封存后修改版本 1 的媒体类型，目标接写返回 `TARGET_MISMATCH`。恢复原值后才通过。 |
| 接写与恢复 | 原 Agent Token 可以读回两个历史版本。其他项目 Token 返回 403。相同请求重放原回执，异参返回 409，事件游标不变。PostgreSQL 原生备份恢复的停写副本仍可回读第 1 版。 |

旧构建的失败对照在真实暂存返回 `undefined !== 3`，证明未复制 3 个文档版本。对照日志 SHA-256 为 `c3ebb00bf3bca7a5eeadbf02087a1a82b0e81c37a0b57c7998b7953e958f6e47`。独立密钥首次复验的 MongoDB 原生恢复因夹具使用目标密钥被拒绝，切换该恢复夹具为原 MongoDB 密钥后跑通。两库各通过 7 项共用合同，0 项失败、0 项跳过，均通过报告门禁。MongoDB 报告 SHA-256 为 `6ac8b5fd35973949675c75ff44bd859dd89ec2d3d2daba49ba2fe2758f8d6ee0`，日志为 `a75b92804ab061c50ced0d4ad10bc1f3ade8c1173eac394a535d2d56e7db009d`。PostgreSQL 报告为 `050b35f2019c4415fed231b151afe28453180298b2532f592e911044a265aa28`，日志为 `6833bed78418d335e61ccfb36a7f09d4bd292a9dd34e780e0bd60d7b24d46210`。Go 全量测试、构建、vet、lint、存储与 CLI 竞态测试及 OpenSpec 校验通过。

该演练覆盖文档及原写入回执。OpenSpec 6.5 继续跟踪记忆、计划暂存、其余未映射业务数据、回迁 MongoDB 和跨主机负载。

## MongoDB 记忆历史与删除边界迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员强制 TLS 副本集实际退出主节点并重新选举。PostgreSQL 16.15 SQL 049 使用 TLS `verify-full`，目标内容密钥与 MongoDB 和备份密钥独立。

| 检查 | 真库结果 |
| --- | --- |
| 版本与搜索 | 完整接写夹具包含 6 条版本、1 条删除边界、7 条普通写入与删除回执，以及 3 条以目标密钥重建的可见搜索记录。原 Agent 读到项目、任务及私有记忆。另一只读凭证只读到它获授的项目。 |
| 删除与恢复写入 | 源端删除至第 2 版后写入第 3 版。目标回读历史仅显示第 3 版，原第 1 版读取和写入重放返回 404。重放当前写入与原删除请求返回原结果，事件游标不变。搜索命中第 3 版并排除已删除正文。 |
| 补导和密钥 | 使用之前已导入文档的同一原备份补导，保留暂存 ID 和账本。写入删除边界时注入 `P0521`，新记忆、回执、搜索待处理项、密钥登记和暂存报告整体回滚，已暂存文档保留。 |
| 漂移与权限 | 修改搜索词项时拒绝封存前核验，封存后缩小删除边界时拒绝目标接写。保持行数不变的两项变更均返回 `TARGET_MISMATCH`。撤销凭证读取返回 401，跨项目或其他 Agent 私有记忆读取返回 403。 |
| 文件留存 | 另一个冻结租户的文件留存正文在暂存目标中可以按 Owner 权限回读。其文件同步回执仍计入 `deferred`，继续阻断封存。 |

单元失败对照证实旧预检接受缺失普通记忆版本的备份。真库失败对照显示原暂存报告没有记忆版本，日志 SHA-256 为 `04a5a235357e75f5b6ca95daec0c6745fd65331e3217c9b4a0c5d63d4e69b281`。首次双库复验中的人工删除边界改写触发了正常的搜索写入栅栏，随后在夹具内关闭并恢复该行触发器，仅改变测试目标的指定边界。

两库共用存储合同各为 7 通过、0 失败、0 跳过，均通过报告门禁。MongoDB 报告 SHA-256 为 `5c65a777b105ac722aacba03b48c55afd7551c382c13f27c35b9538ceb53b406`，日志为 `c95a6948c7d4fa4750c643543c3161519ac61559727315ad695f21a6554167a2`。PostgreSQL 报告为 `dcd2ba9b98e929e352753f71ff066412ed0cbedf409915c6582cb5cc41e0a0c7`，日志为 `6ce7c3417db8df3a9cc75d9907cfb9c5afa8ef222d0cd65bac496b1484aaf300`。Go 全量测试、构建、vet、lint、存储和 CLI 竞态测试及 OpenSpec 校验通过。

文件同步回执、冲突与固定版本记录、其他未映射域、回迁 MongoDB 和跨主机负载继续由 6.5 跟踪。

## MongoDB 文件同步与固定版本迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员强制 TLS 副本集实际退出主节点并重新选举。PostgreSQL 16.15 SQL 050 使用 TLS `verify-full` 和独立目标内容密钥。

| 检查 | 验收结果 |
| --- | --- |
| 固定版本与来源 | 保留固定版本 1、来源 Owner 和固定时间。目标保留策略保护该版本，取消固定后实际清理，后续读取返回 404。 |
| 候选与决定 | 保留 2 条冲突、原候选及处理状态。Owner 在接写后可读并处理待处理冲突，后续文件推进到版本 4。单元测试覆盖源已清理基线版本的冲突，保留原基线号和空引用。 |
| 原回执 | 携带 5 条同步及审核回执。匹配请求重放原结果，异参返回 409，Agent 返回 403，项目事件游标不变。 |
| 同备份补导 | SQL 049 的暂存目标保留 ID、原备份清单摘要和原账本。注入 `P0531` 时，固定记录、冲突、同步回执及暂存报告整体回滚。已复制的 11 个记忆版本保留。 |
| 数据漂移与加密 | 替换候选密文时拒绝封存前核验，封存后改动固定时间时拒绝接写。两次均返回 `TARGET_MISMATCH`，保留目标停写。 |

旧构建的真库失败对照在冲突数检查处返回 `undefined !== 2`。对照日志 SHA-256 为 `a80e17ff7720643aa53c72ab6498c5a1823421beb352003fd5f5fd2b846b62f6`。另外，单元失败对照证明旧预检接受指向缺失文件版本的固定记录。首次功能复验走完接写和保留规则，但离线预检仍期待已有映射的同步回执被视为未映射。夹具改用真正待映射的知识保留回执确认相同门禁。

完整复验及离线预检通过。MongoDB 与 PostgreSQL 共用存储合同各为 7 通过、0 失败、0 跳过，并通过报告门禁。MongoDB 报告 SHA-256 为 `0f3591f8acc4a6fab14e7d22c05b670f6e3e980a936807616f1d3c728fb5455d`，日志为 `7857959a38bed16c0c92c4767e8267c1c7fde8c62ac4c7658d43cf91ae262852`。PostgreSQL 报告为 `d8252e4dff3ac501e6c4f436e5843bdaf6ca976af8ad4bc884f95cf9b6381365`，日志为 `137898a5c9465d627290e0d0ae9fe55fefebd251e0e336e92836a63841db9ac0`。Go 全量测试、构建、vet、lint、存储和 CLI 竞态测试及 OpenSpec 校验通过。

6.5 继续跟踪知识保留回执、规则与其他未映射域、回迁 MongoDB 和跨主机负载。

## MongoDB 知识保留回执迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 的同主机三成员 TLS 副本集完成实际主节点退出和重新选举。目标使用 PostgreSQL 16.15 SQL 050 和独立内容密钥。复用现有命令回执表。

| 检查 | 验收结果 |
| --- | --- |
| 源操作和未完成批次 | 源清理实际删除一个旧文件版本，回执为一个文件版本、零个图谱对象。源历史读取返回 404。夹具注入未完成批次后，冻结与原生备份均被拒绝，冻结代次保持原值。 |
| 旧目标补导 | 旧 SQL 050 构建记录一条待映射回执。使用原备份和正确源密钥补导，保留原目标 ID、备份清单摘要和 SQL 账本。注入 `P0541` 后回执与暂存报告均回滚。 |
| 密钥与内容核验 | 即使旧目标已有加密文档和记忆，错误源密钥仍被拒绝。只改同一回执的删除数时，封存前核验返回 `TARGET_MISMATCH`。 |
| 接写和恢复 | 相同请求重放原结果，已变为可清理的另一个版本继续可读，项目事件游标保持原值。另用新请求实际删除该版本。异参重试返回 409，Agent 返回 403，撤销凭证返回 401。PostgreSQL 原生备份恢复后的写入隔离副本也能重放原回执。 |

单元失败对照表明旧预检接受负数删除结果。首次补导复验发现旧目标若已有加密内容，错误源密钥可以绕过现有的打开正文检查。补导入口增加按源登记校验内容密钥，复验保留原失败用例中的拒绝断言及暂存状态对照。失败日志 SHA-256 为 `3392a70a83a73bd78593ea900de5ee0ab3f9556d6a643f7814c252d5c4178226`。

MongoDB 和 PostgreSQL 两份报告分别为 7 通过、0 失败、0 跳过，均通过合同门禁。MongoDB 报告 SHA-256 为 `c27e60354d3a4d863ddfd8c31ba1c23f632e5132763dc366c5b136844626044c`，日志为 `e3d66955a3103a743190384c7f81c6f302151151a4b23c8843c7b1765e62a9c6`。PostgreSQL 报告为 `955572df70ed64ea9154661e69d5aaf20ac6f746de89f8391970ad44e868de0f`，日志为 `9240c907ac387597b9ae1106383c46c1eb665cd0ab011ceccace7fac73ab14f1`。Go 全量测试、构建、vet、lint、存储和 CLI 竞态测试通过。首次并行竞态运行中 SQLite 的 Hub 启动用例超时，最终整组复验通过。最终 Go 日志 SHA-256 为 `e2e6e7fb7b7d97c02c335c645761ee7b0d100dae9c047907630ef636eede5025`。

6.5 继续跟踪规则及其他未映射域、回迁 MongoDB、跨主机故障域与目标负载。

## MongoDB 旧式规则迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集退出主节点后完成重新选举。目标使用 PostgreSQL 16.15 SQL 050 和原生规则表。

| 检查 | 验收结果 |
| --- | --- |
| 原规则与项目坐标 | 迁移两个 slug 的三个历史版本和三个绑定。正文中的 NUL 分隔符、作者、创建时间及排序一致。固定绑定保留版本 1，另一个项目沿用最新版本。 |
| 同备份补导 | 旧 SQL 050 构建的报告登记两个头、三个历史版本和三个绑定待映射。第二张关系导入时注入 `P0551`，验证版本、绑定与暂存报告均回滚。重试保留原目标 ID、原备份清单摘要和 SQL 账本。 |
| 行内容核验 | 封存前把固定版本从 1 改为 2 时，核验返回 `TARGET_MISMATCH`。封存后改写规则正文时，接写同样被拒绝。恢复原值后继续。 |
| 接写、授权与恢复 | 接写后的 Owner 可发布版本 3，跟随项目立即解析到新版本，固定项目继续解析原版本。带跨项目限制的凭证返回 403，撤销凭证返回 401。原生恢复副本继续解析对应版本。 |

单元失败对照确认旧预检会接受绑定到不存在版本的归档，修复后拒绝该归档。离线预检继续报告真实未映射的新版规则集草稿。

MongoDB 和 PostgreSQL 的独立合同报告各为 7 通过、0 失败、0 跳过，均通过报告门禁。MongoDB 报告 SHA-256 为 `98454936f4670f086ec9b5b881a867999804349582484cc640c88866b9cff038`，双库日志为 `0d17b16c0446062d760f90b39ba080ca0a4d9c23ec035b4d2209185b5ab1142f`。PostgreSQL 报告为 `5116441d9772544d6406c196aa555741668c9f1f870df4763f3e15d45ab8fdfb`，完整回归日志为 `675b465d467daf1cd28f5e3c4424a8f605a6f0d9b31faa2ae7b789985950101c`。单元失败对照为 `f0acb227f474a9f4dd305d732a0850f734f9e62b1b2095566634fddba9289f34`。Go 全量测试、构建、vet、lint、存储竞态及 OpenSpec 严格校验通过。

6.5 仍需覆盖新版规则集、图谱等剩余映射、回迁 MongoDB 和跨主机目标负载。

## MongoDB 新版规则集与工作区迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 通过同主机三成员 TLS 副本集故障切主。PostgreSQL 16.15 SQL 050 复用现有规则、授权和命令回执表。

| 场景 | 验收结果 |
| --- | --- |
| 历史和发布快照 | 补导 2 个规则集、4 个文件版本、2 次发布和 3 条冻结文件引用。迁移保留未发布草稿、含选择器的文件、默认变量和原作者。旧发布请求按原参数返回同一结果，异参冲突。 |
| 仓库与凭证 | 2 个仓库绑定、1 个覆盖和 3 条授权保持原坐标。固定仓库保留首版规则及仓库覆盖，跟随仓库保留最新发布默认值。按源凭证映射授权，原 Agent 可以继续写草稿，受限凭证无权读取其他项目规则。 |
| 补导回滚与目标核验 | 旧构建将规则和工作区记录标记为待映射。注入 `P0561` 后相关行与暂存报告整体回滚。篡改冻结文件版本时拒绝封存前核验，封存后篡改工作区摘要时拒绝接写。 |
| 工作区确认与续写 | 1 个当前工作区和 2 条历史确认回执迁移后，原请求依次重放原结果，项目游标不变。异参重试返回冲突。原 Agent 继续写文件版本 4，Owner 发布版本 3，跟随仓库更新，固定仓库及其工作区状态保持原版本。原生恢复副本可读回发布效果和工作区状态。 |

失败对照确认旧预检接受缺失冻结文件的发布快照，修复后拒绝。联测夹具改用各端独立的私有对象目录，并统一用读取响应比对覆盖规则。离线预检继续显式报告待映射的 Agent 在线状态。

两库合同各为 7 通过、0 失败、0 跳过，均通过报告门禁。MongoDB 报告 SHA-256 为 `9be6d3b65f14b9fe39cac909c88c80eec19b206d348519fa2ab80f8417360b46`，双库日志为 `66e05f318a4d1fea9cda76d8949a35374e2046c64347591f6a07c6920bf157d0`。PostgreSQL 报告为 `0f24cb8491edd4056ff18bbc96528307a0fd052864ea424e558c5ab250e1c963`，完整回归日志为 `b86d10009b6a0ccc78871215e93ae46e004282bd216655e3f576bc2d29d9eb45`。单元失败对照为 `c1edf1c7fa505fba3a94d500f5f752d0aa07797d6020422fc2924a79cdde17cd`。Go 全量测试、构建、vet、lint、存储竞态及 OpenSpec 严格校验通过。

6.5 继续跟踪 Agent 在线状态、分支清单、图谱等剩余映射、回迁 MongoDB 与跨主机目标负载。

## MongoDB 分支授权与在线状态迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集完成真实主节点退出和重新选举。目标 PostgreSQL 16.15 SQL 050 复用原仓库、回执和 Agent 状态关系。

| 场景 | 验收结果 |
| --- | --- |
| 清单与授权 | 补导 1 个分支清单、1 个当前策略、1 条分支授权和 4 个发布回执。Owner 可读完整清单，受限 Agent 只看到自己的分支，默认分支仍隐藏。 |
| 历史重放与续写 | 两次原清单发布和两次原策略变更都返回原结果，项目事件游标保持原值。被当前策略收回的访问保持收回。跨角色更新和异参重放均被拒绝。目标接写后从版本 2 延续到版本 3，恢复副本只显示新策略允许的分支。 |
| 补导与一致性 | 对旧暂存目标注入 `P0571`，分支、授权、回执、Agent 状态和暂存报告一起回滚。切换前改动默认分支、封存后改动授权分支，均被核验门禁拒绝。 |
| Agent 状态 | 保留已产生的真实心跳时间、机器和模型。另一个只上报机器、模型的 Agent 在接写后仍为离线，接口继续省略心跳时间。PostgreSQL 暂存使用现有 epoch 占位值。 |

失败对照确认旧版会接受默认分支缺失的归档，并跳过心跳前的身份元数据。完整复验按时间点比较两端的心跳，保留毫秒精度。MongoDB 归档遇到 PostgreSQL 文本字段无法存储的 NUL 标签时会中止，保留源库数据。离线预检仍会报告未映射的 OpenSpec 预览。

两库合同各为 7 通过、0 失败、0 跳过，均通过报告门禁。MongoDB 报告 SHA-256 为 `96cd156476ad4dda120215dddde95dad37f23ccde96f7eb77413e814d592ae36`，双库日志为 `53ff4e50b5e49fea3239fa6c61801c282ee3db92e4656f3cc36d90155163101a`。PostgreSQL 报告为 `fb99b6dd9223a172b79ad9235b389ae0d4fe55ca09c91bec7d22b5568a03da52`，完整回归日志为 `0b7327d663725c9bcfae09f025cd53740e10584d4c96d52933345f5447bd9025`。Go 全量测试、构建、vet、lint、存储竞态和 OpenSpec 严格校验通过。

6.5 继续跟踪图谱、OpenSpec 预览等剩余映射、回迁 MongoDB 和跨主机目标负载。

## MongoDB OpenSpec 预览与暂存迁移

2026-12-04（北京时间）。MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集完成主节点突然退出与重新选举。目标 PostgreSQL 16.15 SQL 050 使用独立内容密钥，沿用现有计划表。

| 场景 | 验收结果 |
| --- | --- |
| 旧目标补导 | 旧构建对同一备份登记 2 个预览、2 个阶段及 6 个源分片。新构建沿用同一暂存 ID，写入 2 个预览、2 个阶段和 1 个部分上传文件。注入 `P0581` 后三张表与暂存报告整体回滚。 |
| 封存与接写 | 封存前替换预览视图密文，接写前改动已上传文件路径，两次请求均返回 `TARGET_MISMATCH`。恢复原记录后通过核验。独立源夹具中的图谱构建继续触发 `CUTOVER_INCOMPLETE`。 |
| 原 ID 续传与回放 | 已完成阶段返回原预览。已发布预览返回原任务与文档结果，事件游标保持原值，执行 Agent 被拒绝。未完成上传以原 ID 补齐设计文件。冻结前待应用的预览也以原 ID 发布。 |
| 原生恢复 | 从已接写 PostgreSQL 备份恢复的隔离副本仍处于写入栅栏内，Owner 可读回同一条计划发布历史。 |

失败对照覆盖缺失内容分片、已完成阶段的空文件映射与 JSON null，以及尚未进入预览校验的原始文件字节。修复后通过对应三项测试。MongoDB 存储合同 7 项通过、0 项失败、0 项跳过，报告二进制摘要与实测 Hub 一致。Mantis Go 全量测试、构建、vet、lint、MongoDB 与 PostgreSQL 存储竞态测试及 OpenSpec 严格校验通过。

MongoDB 报告 SHA-256 为 `1d67e279c3dd90965031ba0e9e3c15c59218030926fdede09250650e4a4c905a`。双库日志为 `5766599230ca8084156c373d67fcfb1898d571493233d32717cf2e5bb99d7a81`。三项回归测试日志为 `eb07d1dc1ea233b8e4ce4ce10b19cbd2895ef0ddbfde40bb4178327f619765c4`。

6.5 继续跟踪代码图谱、OpenSpec 导入冲突历史等剩余映射、回迁 MongoDB 和跨主机目标负载。

## MongoDB 代码图谱迁移

2026-12-04（北京时间）。源端使用 MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集，目标为 PostgreSQL 16.15 SQL 050。真库使用含不同符号的图谱样本区分默认基线、开发分支、历史提交和待构建分支。两端使用独立内容密钥。

| 场景 | 验收结果 |
| --- | --- |
| 同备份补导 | 旧构建报告 4 个构建、3 个分支指针、3 个快照、1 个源图谱密钥及 3 个发布回执待映射。新构建保留原目标 ID 和行坐标，生成 3 个独立目标密文。注入 `P0591` 后，新增行、暂存报告和新增密文均回滚。 |
| 封存与接写 | 封存前隔离目标图谱对象，接写前将主分支指向其历史快照，两次均返回 `TARGET_MISMATCH`。还原后通过核验，两端保持原写入栅栏直至接写。 |
| 授权与回执 | Owner 按默认分支与历史提交读回符号，执行 Agent 只能查询获准分支。重放 3 个原发布返回原结果，项目事件游标保持原值。接写后用原待构建 ID 发布审核分支，撤销的旧分支权限仍受限制。 |
| 恢复和邻租户隔离 | PostgreSQL 原生恢复复制 4 个对象。恢复副本读回主分支基线和已发布的审核分支。共享 MongoDB 备份包含其他租户图谱，选择没有图谱的租户暂存时没有导入这些快照。 |

失败对照显示旧预检会放过缺失构建的分支指针，修复后拒绝。联测夹具统一同库 MongoDB Hub 的图谱目录，恢复副本使用恢复目录下的 `graphs`。MongoDB 存储合同 7 项通过、0 项失败、0 项跳过。Mantis Go 全量测试、构建、vet、lint、双存储竞态测试及 OpenSpec 严格校验通过。

MongoDB 报告 SHA-256 为 `6f6f60e4db72737d2b769ca328627ee6f1bb0786019590b6c28a6df49bf98bcc`。双库联测日志为 `c6b5d4ca9aa75daae2e4b3e7451d85cfe0872b96bab3e7782815bddd476fc4ac`。分支指针回归测试日志为 `1e6375614066866bedad36e914d9e923fc1082e83fa207b2d0220c3167385d67`。

6.5 继续跟踪 OpenSpec 导入冲突历史等剩余数据、回迁 MongoDB 和跨主机目标负载。

## MongoDB OpenSpec 导入冲突迁移

2026-12-04（北京时间）。源端使用 MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集，主节点退出后完成重新选举。目标使用 PostgreSQL 16.15 SQL 051，SQLite 回迁使用 SQL 054。各端使用独立内容密钥。

| 场景 | 验收结果 |
| --- | --- |
| 同备份补导 | 在原 SQL 050 暂存目标上补导 1 条待审和 1 条已审核记录，保留其 ID、诊断、审核人和审核时间，延续目标 ID 和原 SQL 账本。注入 `P0601` 后，新增行与暂存报告一并回滚。 |
| 封存与接写 | 封存前调换目标诊断密文，接写前更改审核人，两次都被 `TARGET_MISMATCH` 拦截。还原后成功接写。 |
| 审核与恢复 | Owner 可用 REST 和 MCP 读取待审记录并审核。执行 Agent 被拒绝。已审核冲突不出现在待审列表，再次观察同一冲突时以原 ID 和原诊断重新入队。原生恢复副本保留待审状态。 |
| PostgreSQL 和 SQLite 往返 | 两个冲突在 SQLite 回迁后均使用目标密钥加密，再次前滚到 PostgreSQL 后保留审核人及毫秒精度的时间。SQLite 已审核记录以整数存储审核时间，待审记录仍为空。PostgreSQL 从 SQL 050 升级后可读取既有明文记录。 |

失败对照覆盖不完整的源审核来源，以及 SQLite 回迁后无法前滚的审核时间类型。修复后重新验证两条路径。旧 SQL 明文记录原地可读，新建诊断和跨库迁移的诊断由目标密钥加密。

MongoDB 和 PostgreSQL 存储合同各为 7 项通过、0 项失败、0 项跳过。报告 SHA-256 分别为 `7132f93d96cf17570c618101a3a0b2025be0eb4d5d75b6204a41c801e5f818ce` 和 `1adae4109bdb2c8913aaabd82eae72a3cb49130fd326fdbc67cf590da1080b17`。MongoDB 联测日志 SHA-256 为 `e5c06ed64e514e7ca5453f2fec979860ecedc17c916ac45a1bb5a5ef43dd2f4e`。Go 全量测试、构建、vet、lint、三个存储包的竞态测试及 OpenSpec 严格校验通过。

PostgreSQL 和 SQLite 完整往返复验日志 SHA-256 为 `424ed9ff556953cdd2048ff54abad4a05ffaa40a93266ae85f2fec1b03954eaa`。

6.5 继续跟踪 Agent 注册申请等未映射数据、回迁 MongoDB 与跨主机目标负载。

## MongoDB Agent 注册迁移

2026-12-04（北京时间）。源端使用 MongoDB 8.0.32 BSON 028 同主机三成员 TLS 副本集，主动退出主节点并确认重新选举。目标为 PostgreSQL 16.15 SQL 051，沿用现有邀请码、注册申请和命令回执表。

| 场景 | 验收结果 |
| --- | --- |
| 旧暂存目标补导 | 同一备份补导 6 个邀请码、4 个申请和 9 条原回执。暂存 ID、清单摘要及 SQL 账本保持一致。触发 `P0611` 后，三类记录和暂存报告均回滚。 |
| 目标核验与隔离 | 封存前将未用的邀请码改为审批模式，核验返回 `TARGET_MISMATCH`。恢复原值后核验通过。另一个租户的未映射 Runner 绑定继续触发 `CUTOVER_INCOMPLETE`。 |
| 历史请求重放 | 4 条提交、3 条审批和 2 条领证回执随原记录迁移。允许重放的请求返回原结果，项目事件游标保持原值。同键异参、错误证明、已拒绝申请和已换代凭证被拦截。 |
| 接写与恢复 | Owner 可审批原待处理申请并以原证明领证。未用直接邀请码能按原只读范围兑换，原已使用及刚兑换的码再次使用被拒绝。执行 Agent 无权读取和审批申请。原生恢复副本可回读接写后的注册状态。 |

失败对照显示旧版将邀请码和申请列为未映射，并遗漏审批回执。对应新测试确认记录和原回执通过投影，另一申请证明绑定到原回执时被预检拒绝。

MongoDB 合同 7 项通过、0 项失败、0 项跳过，报告二进制摘要与实测 Hub 一致。报告 SHA-256 为 `9c72577656eb1a99ba95e4f0ab391a200c480ac9b6d1773e94126521e032994b`，双库联测日志为 `8e1a392d1555272d94b56f5a7f638fd748641020a68603205ae35b4dec868160`。Go 全量测试、构建、vet、lint、MongoDB 与 PostgreSQL 存储竞态测试及 OpenSpec 严格校验通过。

6.5 继续跟踪 Runner 等未映射数据、回迁 MongoDB 和跨主机目标负载。

## MongoDB Runner 历史迁移

2026-12-04（北京时间）。源为 MongoDB 8.0.32 BSON 028 同机三成员 TLS 副本集，目标为 PostgreSQL 16.15 SQL 051。验证使用本机 HTTP 执行平台协议夹具，由真实 Hub 分别驱动手动和自动派发。

| 场景 | 验收结果 |
| --- | --- |
| 同备份补导 | 原 SQL 051 暂存目标补导 2 个绑定、1 个停用策略、3 个已结算执行。原暂存 ID、备份摘要和 SQL 账本保留。注入 `P0621` 后三类记录与报告一起回滚，目标 outbox 一直为空。 |
| 目标核验 | 封存前改动一个执行的运行号，返回 `TARGET_MISMATCH`。恢复后通过，已结算记录仍使用源端固定的旧绑定。独立源夹具中加入一个未来命令回执后，未映射门禁仍拒绝封存。 |
| 重放与权限 | 原请求和续查返回相同执行、原幂等键和输入；异参请求及越权读取被拒绝。重放没有新增外部执行和项目事件。Owner 才能查看策略。 |
| 接写和恢复 | 目标重新启用自动策略后按版本 2 绑定派发一项新任务。原失败任务的普通状态编辑被拒绝，校验上游原运行后可由 Owner 重试。PostgreSQL 原生恢复副本读回新旧执行。 |

失败对照复现旧预检将绑定、派发、策略和重试标记都列为未映射。新增测试确认更换执行输入后即使重算摘要也会被拒绝。失败后已解除 Runner 重试要求、随后又手工阻塞的任务仍报告 `tasks.runner_retry_state`，避免目标改变其解锁规则。

MongoDB 合同 7 项通过、0 项失败、0 项跳过。合同报告 SHA-256 为 `a589b28718edb66bc8ac0b764011b0f59eafadfe34035f099106b45ef9339cd4`，双库日志为 `1b48d43869b58e536517009cb782ef7decc7c8829ddb8754ecf39400cd37d3cd`。报告二进制摘要与实际 Hub 一致。Go 全量测试、构建、vet、lint、MongoDB 与 PostgreSQL 竞态测试及 OpenSpec 严格校验通过。

6.5 继续跟踪剩余数据映射、回迁 MongoDB 和跨主机负载。

## MongoDB Runner 重试与手工阻塞迁移

2026-12-04（北京时间）。源为 MongoDB 8.0.32 BSON 028 同机三成员 TLS 副本集，目标为 PostgreSQL 16.15 SQL 051。使用本机 HTTP 执行平台夹具和前一版 Hub，复验目标从旧暂存状态原地继续。数据库版本保持不变。

| 场景 | 验收结果 |
| --- | --- |
| 同备份续跑 | 旧构建已导入 5 条已结算执行，并报告 1 条 `tasks.runner_retry_state` 待映射。新构建核对最后一次领取之后的 Owner 重试，沿用暂存 ID、SQL 账本及已导入行。更新暂存报告时注入 `P0621`，原报告和栅栏保留。 |
| 封存完整性 | 改写目标的重试事件后，封存前核验返回 `TARGET_MISMATCH`。恢复原事件后通过核验并接写。 |
| 同次重新阻塞 | 原失败执行经 Owner 验证重新入队，随后手工阻塞。切换后 Owner 用普通状态更新成功解锁，未发起新的外部执行。 |
| 新尝试再次失败 | 同一任务的首个失败已经通过验证重试。第二次执行失败后，旧重试事件无法放行普通解锁。Owner 验证第二次失败后可重新入队，后续手工阻塞也可解锁。接写后另有一次新自动派发，原生恢复副本保留历史。 |

失败对照显示，旧版即使拥有有效的原重试事件仍将该状态列为待映射。缺少当前尝试的有效事件时，预检继续报告待映射。MongoDB 合同 7 项通过、0 项失败、0 项跳过，二进制摘要与实测 Hub 一致。报告 SHA-256 为 `c53894dd21d432cb7beee3c34a3d814721f68b9450b6513d5122ff6f32140d78`，双库日志为 `9934e5c91d3f6849f509d8d1c2b68871396e63025381919baaecdf9fa695b663`。Go 全量测试、构建、vet、lint、存储竞态测试及 OpenSpec 严格校验通过。

6.5 继续跟踪剩余数据映射、回迁 MongoDB 和跨主机负载。

## MongoDB 回迁的 PostgreSQL 源库冻结

2026-12-04 在 MongoDB 8.0.32 同机三成员 TLS 副本集与 PostgreSQL 16.15 上复验。先把 MongoDB 租户封存并切到 PostgreSQL 接写，再用 `db-cutover freeze-return -return-driver mongodb` 冻结已接写的原 PostgreSQL。旧构建在同一双库夹具中拒绝这个参数。初次重跑因释放租约的请求缺少必填原因失败，补齐夹具后通过。

| 场景 | 实测结果 |
| --- | --- |
| 原库和权限 | 非 Owner、原生恢复副本、旧代次与 SQLite 方向命令均被拒绝。原 Owner 可以准确重放已提交的冻结请求。 |
| 排空与冻结 | 任务持有租约时拒绝冻结，正当释放后冻结。回迁代次比 MongoDB 封存代次高一。写 API 和直接 SQL 更新都被拒绝。旧正向接写回执无法解除栅栏，图谱仍可读。 |
| 原生备份恢复 | 新库保留同一冻结回执，获得不同的目标 ID，状态为 `copy-frozen`。恢复副本无法取消冻结，也无法接受业务写入。 |
| 取消回迁 | 只有原 PostgreSQL 可按当前代次恢复接写，将回迁代次再增加一。取消请求可重放，旧 MongoDB 保持原封存状态并拒绝写入。 |
| SQL 账本与旧方向 | PostgreSQL 启动审计拒绝允许非递增代次的结构漂移，SQL 052 账本未变。原 SQLite 和 PostgreSQL 的往返夹具重新通过。SQLite 暂存拒绝接收 MongoDB 来源。 |

MongoDB 与 PostgreSQL 的共享存储合同各通过 7 项，均为 0 项失败、0 项跳过。MongoDB 报告的二进制 SHA-256 与实测 Hub 一致。MongoDB 报告 SHA-256 为 `ed7e00c5fc8d995ec4e1a6f5e1d63837c3516530c92239bc14f03dc190215864`，双库日志为 `0f9c2326bace7b2d127944510873280c91627809994505bafc1b4396b22018bd`。PostgreSQL 报告 SHA-256 为 `10f2fdc933a437216c1b400694b461ebe2036c839b26aaca9249b0736f7a7fc8`，回归日志为 `0bc9576e811881268a18c065fa00b926c563b2aefdd457f32e88ea78be8c2f34`。

6.5 仍待验收 MongoDB 目标数据暂存、来源交叉校验、封存与接写、完整数据往返及跨主机负载。

## MongoDB 回迁来源核验

2026-12-04 在 MongoDB 8.0.32 三成员 TLS 副本集与 PostgreSQL 16.15 TLS 真库上验证 `db-mongo-return-inspect`。使用正向切换中实际取得写入权、已经冻结的原 PostgreSQL 库。旧构建在同一阶段拒绝新命令的 `-target-id` 参数。第一轮新构建复验中，测试连接串未正确传递备用时区与字节格式。用独立 PostgreSQL 复现后改为直接传入启动参数，原断言保持有效，随后全量双库重跑通过。

| 场景 | 真库结果 |
| --- | --- |
| 冻结坐标与权限 | 原 Owner 可以核验。非 Owner、旧代次、已激活的原生恢复副本、冻结后的恢复副本及取消冻结后的原库均被拒绝。 |
| 可重复摘要 | 返回 `mantis-mongo-return-source/v1`、SQL 052、原冻结和封存回执，以及业务行数和图谱数量。重复核验及改变 PostgreSQL 会话时区和字节输出设置均返回同一摘要。 |
| 行数相同的漂移 | 仅改变一条业务任务的标题，行数相同但摘要改变。带原 `-expected-sha256` 查询返回 `SOURCE_MISMATCH`。恢复原值后精确复查通过。 |
| 图谱与报告 | 核验引用图谱的长度、密文摘要和项目密钥。缺失已登记的图谱对象时拒绝生成报告。标准输出仅含身份回执、摘要和计数。 |

MongoDB 与 PostgreSQL 共享合同各 7 项通过，均为 0 项失败和 0 项跳过。MongoDB 报告的二进制摘要与实测 Hub 一致。MongoDB 报告 SHA-256 为 `5bae582f5f752c40da485ba9ea2f1d3bd014f702ebd3d824e7f7703b38a95f73`，双库日志为 `1fa39009b993100d0da4b76365ad15ae31e1f040ca0ff49e3cf9de8403ccd170`。PostgreSQL 报告 SHA-256 为 `22f1762228329e53d7ff5d72d1b9ba9ec4de8de6eb52a1be06d140643ff3d84b`，回归日志为 `30f382f7071b63f7be820aa651d641993353d2aaf8e0f193a56e75be70d768e9`。Go 全量测试、构建、vet、lint 和两种存储竞态测试通过。

6.5 继续跟踪回迁数据投影、MongoDB 目标暂存、独占封存与接写、完整往返及跨主机负载。

## MongoDB 回迁目标预约

2026-12-04 使用 MongoDB 8.0.32 同机三成员 TLS 和 PostgreSQL 16.15 TLS 复验 `db-mongo-return-reserve`。旧 Hub 已完成正向切换与反向冻结，但在相同真实夹具拒绝新命令参数。首轮新构建发现 MongoDB 连接入口漏传 CLI 参数对象。修复后用完整夹具验证以下结果。

| 场景 | 真库结果 |
| --- | --- |
| 初始化与旧账本 | 先用旧 Hub 初始化 BSON 028，再升级到 BSON 029。旧账本逐条一致，新版本附加预约闸门。 |
| 绑定与重放 | 空目标的两次并发预约归于同一持久回执。复查匹配目标集合 UUID、PostgreSQL 原库、当前冻结代次与来源摘要。源行变化后用新摘要无法替换原预约，恢复原值后可重放。 |
| 已占用目标 | 原封存 MongoDB 库和已有项目的 MongoDB 库无法预约。已有项目仍可建单。非 Owner 无法预约。 |
| 栅栏、恢复与取消 | 预约后，原租户和其他租户的普通启动都被拒绝。原生备份恢复保留停写状态，但恢复副本因新 UUID 无法继续原预约。PostgreSQL 取消冻结并恢复写入后，MongoDB 预约目标保持停写。 |

MongoDB 共享存储合同 7 项通过、0 项失败、0 项跳过。报告 SHA-256 为 `8386df84d1718c293bf5a989f2a63a4cc19db310454d298b067f3ced4002a9d9`，双库日志为 `604feebcfcaf1d8bdc05a0e1297926caa4417cc67d73eed79fc104396281c11f`。实测 Hub SHA-256 为 `e13eeaeccdf57defcc1fbbc7df6fa67c85bb89396eed4dfa9c0e3559dfc0dfda`，与合同报告一致。Go 全量测试、构建、vet、lint、存储竞态测试和 OpenSpec 严格校验通过。

预约只提交目标身份、来源回执及写入栅栏。6.5 继续跟踪业务数据投影与导入、完整目标核验、独占封存与接写、完整往返和跨主机验收。

## MongoDB 回迁核心数据暂存

2026-12-04 用 PostgreSQL 16.15 TLS 与 MongoDB 8.0.32 三成员 TLS 真库执行 `db-mongo-return-stage`。旧 Hub 可完成冻结和预约，但在已预约的真实目标上拒绝暂存命令参数。第一轮新构建已提交核心投影，现有夹具的依赖表为空。随后在 PostgreSQL 接写后新增一条有效依赖和一条禁用依赖，保留原验收断言，完整重跑双库夹具。

| 场景 | 真库结果 |
| --- | --- |
| 原任务与跨库依赖 | 项目、仓库绑定、计划、任务、依赖和事件六个目标集合的行数与冻结源逐项一致。回读 PostgreSQL 接写后建立的任务，原 ID、标题和状态一致。两条依赖保留原任务 ID、人工来源和各自的启用状态。 |
| 原子提交 | 暂存前在目标事件集合预置重复键。暂存拒绝冲突，前面写入的项目和任务同时回滚。移除夹具碰撞后，同一请求正常暂存。 |
| 同数漂移与重放 | 改变目标任务标题且行数不变时，重放返回 `TARGET_MISMATCH`。恢复原值后逐条核验通过，返回同一预约和计数。 |
| 恢复与停写 | MongoDB 原生恢复副本保留已导入数据与预约。副本因集合 UUID 改变无法继续暂存。原 PostgreSQL 取消冻结后目标仍不能按普通 Hub 启动。 |

MongoDB 共享合同 7 项通过、0 项失败、0 项跳过。报告 SHA-256 为 `321e4bdabd84083c2293eb22fe7f34bfe725f25fb6acdc90740187e828796fd3`，双库日志为 `43cf8fda79952fc40a6465ffa021847f0afe2118a296c8f5d950884ce1fe3fde`，实测 Hub SHA-256 为 `7ee6247baea37e80d0d95dfc518460096066142059ee68e2e306129573ab41b4`，与报告一致。Go 全量测试、构建、vet、lint、存储竞态测试和 OpenSpec 严格校验通过。

`deferred` 继续列出待迁移的凭证、审核来源、回执、知识、Runner 历史及超出 BSON Date 精度的时间字段。6.5 仍需完成剩余投影、目标综合核验、独占封存、接写、完整往返和跨主机验收。

## MongoDB 回迁身份与凭证

2026-12-04 用 PostgreSQL 16.15 TLS 与 MongoDB 8.0.32 三成员 TLS 执行 `db-mongo-return-authority`。相同夹具用旧构建完成目标预约和核心暂存，旧构建拒绝身份暂存的命令参数。新构建在同一源冻结代次内导入身份、项目授权和凭证。夹具直接调用目标存储的实际认证与权限检查，目标 Hub 保持停写。

| 场景 | 真库结果 |
| --- | --- |
| 原始与新增凭证 | 原 Owner 保持 Owner 身份。原 MongoDB 有效凭证与 PostgreSQL 新签发凭证均可在相同项目认证。原 MongoDB 已撤销的凭证继续被拒绝。 |
| 项目、通道和资源限制 | 只读授权继续绑定原项目，跨项目和跨通道请求被拒绝。新签发的单任务凭证能读指定任务，另一任务读取被拒绝。 |
| 目标漂移和精确重放 | 单独改写目标项目授权的 scope，不改变行数。重放返回 `TARGET_MISMATCH`。恢复原 scope 后逐条核验并返回同一回执。 |
| 原生恢复 | 恢复副本保留旧凭证撤销状态与新凭证读权限。副本只能保留原数据和栅栏，其集合 UUID 与原预约不同。 |

MongoDB 共享合同通过 7 项、0 项失败、0 项跳过。报告 SHA-256 为 `36e936dec2933920865cfb7c7aea74a9933fd6ea391080cdc8d419f46ca9b7d1`，双库日志为 `680bc7f32cf3b55ed97dfbbf51703cfd51525f0e0174ee58394d16928f7ed440`。实测 Hub SHA-256 为 `0ef0c23380860d8e36228cb3bcf93cab483b1a89a8f55658b672dffabc1ff8a3`，与报告一致。Go 全量测试、构建、vet、lint 和存储竞态测试通过。

回执仍列出待迁移的审核凭证来源、原命令回执、知识、Runner 历史、禁用时间戳及超出 BSON Date 精度的字段。目标继续停写，6.5 仍需完成剩余投影、目标综合核验、独占封存、接写、完整往返和跨主机验收。

## MongoDB 回迁审核与回写

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-reviews`。使用已从 MongoDB 取得写入权并冻结的原 PostgreSQL，以及完成项目和身份暂存的原 MongoDB 预约目标。

| 场景 | 结果 |
| --- | --- |
| 原提交来源 | PostgreSQL 原生 Agent 领取并交接两条 OpenSpec 清单任务。核对 MongoDB 中的原 Agent、凭证摘要匹配和提交代次。 |
| 打回优先 | Owner 打回其中一条。MongoDB 保留原 Agent 的优先记录，亚毫秒时间精度登记为待迁移项。 |
| 待写回清单 | Owner 批准另一条。MongoDB 存储接口返回同一任务、检查项、指纹、提交代次和仓库来源。 |
| 重放与隔离 | 重放审核暂存返回同一回执。此前核心暂存亦可重放。原生恢复副本保留审核数据与待写回，且拒绝复用原 UUID 执行暂存。PostgreSQL 取消回迁后，目标继续停写且拒绝原请求。 |

旧构建在真库用例的审核暂存步骤拒绝 `-target-id`。首次复测的回读探针误用另一测试租户的 Owner 凭证，收到 `UNAUTHORIZED`。修正后，SQLite 往返回归发现新增来源记录被列为待导入。将凭证记录限定在从 MongoDB 切入 PostgreSQL 的租户后，两条路径完整复跑通过。

MongoDB 与 PostgreSQL 的共享存储合同各通过 7 项，均为 0 项失败和 0 项跳过。MongoDB 合同报告 SHA-256 为 `b8462a16ec6c2f905b68774f162edb61925a924cf37d3fb8ff1ba2aa22c9d8e8`，联测日志为 `c632155a4dae1af3d9ae8701479862d861bb31692629f1b25583c507d7cb87c8`。报告核对实测 Hub SHA-256 为 `02980cb5f7f7058d6246f6a16f8438eac44cdfdfcd816a1d56d5dc4dfb9b9f12`。PostgreSQL 合同报告 SHA-256 为 `f2089adda0be76883d6b4fb46f3ad6246ec38c5c96008e563bdefcd7c71a9683`，回归日志为 `9e27f40daa316748232aa563096204bb3b5d9c58e264dabb6ee8818bd581be5d`。Go 全量测试、构建、vet、lint、双库存储竞态测试和 OpenSpec 严格校验通过。

当前阶段核验待写回数据，目标仍未接写。缺少原凭证来源的历史提交、Runner 来源、原命令回执、其余知识数据、目标封存、接写与跨主机验收仍由 6.5 跟踪。

## MongoDB 回迁任务历史

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-history`。在已从 MongoDB 取得写入权的 PostgreSQL 上，由原 Agent 为同一任务保存两版检查点，再交接给 Owner 审核。冻结 PostgreSQL 后，在完成审核暂存的 MongoDB 目标回读原任务。

| 场景 | 结果 |
| --- | --- |
| 最新与旧版检查点 | 使用同一 Agent 读出原任务的版本 2、作者、保存时间、分支、下一步和产物。历史分页按原游标读出版本 1。目标回执核对全部版本行与当前快照行数。 |
| 任务时间线 | 核对原任务的交接和审核笔记。编号、作者、正文与顺序一致。所有笔记计数与 PostgreSQL 原生及导入的笔记行一致。 |
| 历史漂移 | 仅改写版本 1 的正文，行数和最新快照不变，重放返回 `TARGET_MISMATCH`。恢复原值后，任务历史、核心暂存与审核暂存均可重放并返回原回执。 |
| 恢复副本与取消 | 原生恢复副本返回相同历史和上下文，并拒绝复用原目标 UUID 执行暂存。取消原 PostgreSQL 回迁后，目标继续停写且拒绝旧请求。 |

旧构建在相同真库夹具的历史暂存阶段拒绝 `-target-id`。新构建的 MongoDB 共享存储合同通过 7 项，0 项失败、0 项跳过。合同报告 SHA-256 为 `65beccd4ae5cf26f1a396db0bfcda15f05806a35b4c5c54447476946bd4c38eb`，双库日志为 `dfd9fbb62365e5bb589ea573cdb1fd87bf2d1fac01b6f3b4743f983a5bca0736`。实测 Hub SHA-256 为 `84611a34d6fc2e4c7754d4c597e6820d0d1c206bbca7b0c0a88cf0e1db2abd4d`，与报告一致。Go 全量测试、构建、vet、lint、MongoDB 和 PostgreSQL 存储竞态测试及 OpenSpec 严格校验通过。

MongoDB 按毫秒保存历史时间，超出毫秒的精度继续计入 `deferred`。本阶段验证原任务接力上下文可读。实际接写、接单续跑、原命令回执和其余知识数据仍由 6.5 跟踪。

## MongoDB 回迁文档

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-documents`。源数据含 MongoDB 迁入的文档版本和 PostgreSQL 接写后创建的新版本。源端与预约目标使用独立内容密钥。

| 场景 | 结果 |
| --- | --- |
| 作用域和版本 | 原 Agent 回读原项目文档的版本 1 及 PostgreSQL 原生版本 3，并读取原任务文档。另一个项目的凭证返回 `FORBIDDEN`。目标暂存计数与源文档总数一致。 |
| 独立密钥 | 错用目标密钥核验 PostgreSQL 源库失败。目标正文使用新的密钥 ID。用相同 ID 但不同密钥重放返回 `TARGET_MISMATCH`。 |
| 原回执和漂移 | 读回 PostgreSQL 原生写入回执，原字段和时间值一致。只改动版本 1 密文且保持记录数，重放返回 `TARGET_MISMATCH`。恢复原值后原请求重放成功。 |
| 恢复与停写 | 原生恢复副本用目标密钥回读文档和原回执，继续停写并拒绝复用原目标 UUID。取消原 PostgreSQL 回迁后，目标拒绝原迁移请求。 |

旧构建的首次双库对照在 MongoDB 初始化续租时超时。使用新夹具复跑，旧构建完成前置暂存后在文档阶段拒绝 `-target-id`。复跑日志 SHA-256 为 `44bc5604e2759978d1f9d100fa456dd37883ef16fe345d444d26fdcd05b76967`。

MongoDB 共享存储合同 7 项通过、0 项失败、0 项跳过。合同报告 SHA-256 为 `903d18639e814c29b9cab4e6437a27b8f466a374a5c12db0a3bf3711d3721ec0`，双库日志为 `df4f1e7b88fbe8bf1cee8945ec47bdd2084ed6a1a88f9fe989b318fd7c4b3b2f`。实测 Hub SHA-256 为 `9c23efc3f9bc118d4bf69d323a9157316aab61548ff63b84775644bec194e844`，与报告一致。Go 全量测试、构建、vet、lint、MongoDB 和 PostgreSQL 存储竞态测试及 OpenSpec 严格校验通过。

文档版本的亚毫秒时间精度进入 `deferred`。写入回执的原始时间继续保留。其他知识数据、原库封存、目标接写和跨主机验收仍由 6.5 跟踪。

## MongoDB 回迁记忆

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-memory`。源库包含从 MongoDB 导入的历史和 PostgreSQL 接写后新增的记忆写入与删除。目标使用独立密钥重新加密。

| 场景 | 真库结果 |
| --- | --- |
| 原版本与删除边界 | 现有项目记忆新增第 4 版后继续读到第 3 版和第 4 版，第 2 版保持不可见。完全删除的项目记忆仍返回 `NOT_FOUND`，也无法从目录搜索找回。目标修订和删除边界计数与源表一致。 |
| 原授权和目标索引 | 原 Agent 可读取项目、任务和自己的私有记忆。相同项目另一成员读取私有记忆时返回 `FORBIDDEN`。目标根据自己的密钥为可见版本重建索引，私有记忆无搜索投影。 |
| 原回执与漂移 | 回读 PostgreSQL 原生写入回执，版本、作者及精确时间一致。只改动目标搜索投影版本，记录数不变时重放返回 `TARGET_MISMATCH`。恢复原值后，记忆与文档两个阶段均可重放。 |
| 恢复与停写 | 原生恢复副本可读取相同记忆、版本和回执，继续停写并拒绝原目标身份。取消 PostgreSQL 回迁后，旧请求无法继续在目标暂存。 |

旧构建在相同真库夹具的记忆暂存阶段拒绝 `-target-id`。首次新构建复跑在写入记忆状态时失败。聚焦回归用例复现 BSON 编码漏掉当前状态和删除字段。修正编码后重跑通过。

MongoDB 共享存储合同 7 项通过、0 项失败、0 项跳过。合同报告 SHA-256 为 `70edba8930dbb1c9262b4c5c622b292fb7ad860febdf0a173fdb68e0f220bd3e`，双库日志为 `54e49c5cefd7e5ef72c1f1186e4bf482896681a28e2e2db8bf706231318a9d42`。实测 Hub SHA-256 为 `694d210a4906c046ab67af03091dd020df1f5a603a1f490092176de0887fe415`，与报告一致。Go 全量测试、构建、vet、lint、MongoDB 和 PostgreSQL 存储竞态测试以及 OpenSpec 严格校验通过。

文件历史修订可暂存，文件冲突、固定版本及文件同步和保留策略回执仍待回迁。亚毫秒记录时间列入 `deferred`，普通写入与删除回执仍保留原始时间。目标封存、接写与跨主机验收仍由 6.5 跟踪。

## MongoDB 回迁文件记忆

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-files`。

| 场景 | 真库结果 |
| --- | --- |
| 加密候选和比较版本 | PostgreSQL 原生候选在目标使用独立密钥。Owner 可读对照版本与候选正文，项目成员返回 `FORBIDDEN`。已清理的基线保留原版本号，基线正文为空，仍可读观察版本。 |
| 审核与固定 | 已审核冲突保留决策、审核者和版本。新固定版本保留 Owner 与时间。历史固定项的来源仍为未知。清理预览只选出未固定的对照版本，两种固定项均保留。使用归档回归验证未知来源再导出到 PostgreSQL 时输出空值。 |
| 回执与漂移 | 回读原文件同步和已完成知识保留回执。只改变候选密文，行数不变时重放返回 `TARGET_MISMATCH`。恢复密文后，文件与记忆暂存均返回原回执。 |
| 恢复与停写 | 恢复副本可回读相同候选、固定元数据和原回执。它拒绝复用原目标身份执行暂存。源库取消回迁后，目标继续停写并拒绝旧请求。 |

旧构建在同一真库夹具的文件暂存步骤拒绝 `-target-id`。首次新构建读回成功后，探针误用比较版本的 JSON 字段大小写导致断言失败。修正探针并增加缺失基线用例后完整复跑通过。另用旧规则复现历史固定项无法再次导出，修正后回归用例通过。

MongoDB 和 PostgreSQL 共享存储合同各通过 7 项、0 项失败、0 项跳过。MongoDB 合同报告 SHA-256 为 `ad202836b29d8eda302b7d37cc685b7f073e91fbd2a3ad30d0074d7be7261f4e`，双库日志为 `53fa3778f6557bbf6cbb6c641c8458bff49ba8244cbbb812edb841872c9071c8`。实测 Hub SHA-256 为 `c2e85738cb38daa0e3023dd53348df4507229e8059e1a54ac1b80f30f458ea26`，与报告一致。PostgreSQL 合同报告 SHA-256 为 `2290e343c0579dc769da9c43a85f7c7eea25537a19e34147657bca872732bacc`，SQLite 与 PostgreSQL 往返回归日志为 `4a896972bf57ee53befa6ed706c3d15af74f1212684b7c1fa4c0d61610de4946`。Go 全量、构建、vet、lint、存储竞态测试和 OpenSpec 严格校验通过。

亚毫秒时间精度列入 `deferred`。其余知识和执行数据、目标综合核验、封存、接写与跨主机验收继续由 6.5 跟踪。

## MongoDB 回迁仓库分支

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-refs`。

| 场景 | 真库结果 |
| --- | --- |
| 完整分支清单 | PostgreSQL 原生观察回迁后保留清单版本、默认分支、各分支的完整提交号及观察时间。另一仓库回读空清单和项目级策略。 |
| 当前权限 | Owner 回读完整清单。普通 Agent 只读到 `review`。临时获准 `main` 后被撤销的 Agent 使用旧凭证返回 `UNAUTHORIZED`，重签 REST 凭证后分支仍为空。 |
| 历史回执 | 历史策略回执保留原 `main` 授权和请求响应字节，查询执行当前策略版本，重放后仍维持权限边界。 |
| 漂移与恢复 | 保持分支授权条数，只替换一个分支名，重放返回 `TARGET_MISMATCH`。恢复原策略后精确重放成功。原生恢复副本可回读，拒绝复用原目标身份并保持停写。 |

旧构建在同一真库夹具的分支阶段拒绝 `-target-id`。候选构建首次跑到受限凭证探针时失败，探针缺少服务端设置的 REST 通道。按实际请求通道设置后完整复跑通过。原预约库和恢复副本均由同一业务存储接口回读。

共享存储合同通过 7 项、0 项失败、0 项跳过。Hub 构建 SHA-256 为 `616804662f6cdeb0c990a5217dcd0426dacf0b6b5c5074f7e0e0b9a7c040ca29`，合同报告为 `bab1723fd72f697012686ec47ef2f2e825166b1e7dce08b4fc6e94deb4143e15`，真库日志为 `0490cfbc18e48a39c2e91af4067ca6a96cb8cff1b998a33702b5d5054aeda3a1`。观察时间按 BSON 毫秒精度保存，原回执保留原时间。图谱对象及其指针、目标综合核验、封存和接写由 6.5 继续跟踪。

## MongoDB 回迁仓库图谱

2026-12-04 在 PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-graphs`。

| 场景 | 真库结果 |
| --- | --- |
| 默认分支总图与历史提交 | Owner 读回原 `main` 快照和历史提交图谱。历史对象、原快照 ID 和原发布回执与来源一致。 |
| PostgreSQL 原生新增 | 新分支保留原构建和快照，图谱以 MongoDB 目标密钥加密，解密内容和原发布回执一致。待构建分支仍可按原构建 ID 读取状态和完整提交号。 |
| 当前授权 | 普通 Agent 读取授权分支。撤权后重签的凭证在 `main` 查询返回 `FORBIDDEN`。 |
| 密文和指针漂移 | 修改密文一个字节或只替换一个分支指针，在条数不变时均返回 `TARGET_MISMATCH`。还原后精确重放返回原暂存回执。 |
| 独立恢复 | MongoDB 原生恢复副本读回同一图谱与回执。既有写入栅栏保持有效，副本拒绝复用原目标身份。取消回迁后源库恢复写入，预约库继续停写。 |

旧构建无法进入图谱暂存命令。首次新构建在默认图谱回读后发现验收脚本读取了错误的响应层级。修正后，图谱断言通过，随后 PostgreSQL 取消回迁遇到短暂表锁冲突。验收脚本只对这个明确的冲突进行有限重试，最终整套双库脚本通过。

MongoDB 切主后共享存储合同通过 7 项、0 项失败、0 项跳过。Hub SHA-256 为 `97708849cf254961ff8ec7e501a40219f171a978cfe2e4c7d6886fcfa22574da`，合同报告为 `04bbc1e964be12f6c9b84d676da65d1dd83d6c60cc881c19aa7cee0ae0acb323`，真库日志为 `13ee4d6288b339b04fdd04215988e1d316fefa6406b5307e7399a85eba2f0b47`。Go 全量、构建、vet、lint、存储竞态测试和 OpenSpec 严格校验通过。完整往返及目标接写仍由 6.5 跟踪。

## MongoDB 回迁 OpenSpec 草稿与冲突

2026-12-04 在 PostgreSQL 16.15 TLS 与 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-plans`。同时使用正向转入的历史记录和 PostgreSQL 接写后创建的独立 OpenSpec 样例。

| 场景 | 真库结果 |
| --- | --- |
| 预览与发布 | PostgreSQL 新建的独立预览保留原视图和预期版本。已发布上传保留原预览引用、发布结果和版本。 |
| 部分上传 | 使用原上传 ID 读取完整文件证明。已上传的 `tasks.md` 可按目标密钥解开，未上传的 `design.md` 没有生成分段。 |
| 审核来源与读取权限 | 原待审诊断正文可由 Owner 读取。普通 Agent 查询被拒。已审核冲突保持隐藏，原审核者和审核时间可回读。 |
| 原子回滚与重放 | 注入一个符合目录形状的额外暂存行，事务失败后预览、分段和冲突仍为零。清理夹具行后暂存成功。只改变一个分段的密文或更换目标密钥，重放均被拒。还原后得到原回执。 |
| 备份 | 原生恢复副本读回同一部分上传、发布和审核结果。副本拒绝沿用原预约身份，继续停写。取消回迁后旧请求仍被拒。 |

旧构建在真库执行新命令时拒绝 `-target-id`。首轮新构建在前置步骤超时。后续补上回滚夹具的必填 BSON 字段，再次完整通过双库脚本。MongoDB 切主后共享存储合同通过 7 项、0 项失败、0 项跳过。Go 全量、构建、vet、lint、两库存储竞态和 OpenSpec 严格校验均通过。

Hub SHA-256 为 `857cfc96f6bed798861b2082c8b0423040b56a8659ef2a89f441e9884978cc0a`，合同报告为 `bf7df969cbf25b276b39fa95a802ca7990567c380602a21965c74cd9d3eae0b7`，真库日志为 `6e94ea04548ce3f8396ad67d9a76c92a9f5a31306b4b86f105d4b0d2f215ff06`。预约库仍停写，OpenSpec 上传接续要在目标完成接写后验证。

## MongoDB 回迁旧版规则

2026-12-04 在 PostgreSQL 16.15 TLS 与 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-legacy-rules`。

| 场景 | 真库结果 |
| --- | --- |
| 版本与正文 | 保留包含 NUL 的第一版原正文及原作者。回迁 PostgreSQL 新发布的第三版，重建规则头。 |
| 项目选择 | 固定项目继续读取第一版，跟随项目读取第三版。项目绑定保留 `-20` 和 `2^35` 优先级。受限凭证只读本项目，被撤销凭证返回 `UNAUTHORIZED`。 |
| 同数漂移 | 修改未选中的第二版正文后重放被拒。单独修改规则头版本也被拒。两处分别还原后返回原暂存回执。 |
| 原生恢复 | 恢复副本可按原凭证读取同一组固定与跟随结果。副本无法复用原预约身份。源库取消回迁后，预约库继续停写。 |

旧构建在真库演练中进入旧版规则步骤时拒绝 `-target-id`。新构建完整通过双库脚本。MongoDB 切主后共享存储合同通过 7 项、0 项失败、0 项跳过。Go 全量、构建、vet、lint、两库存储竞态和 OpenSpec 严格校验均通过。

Hub SHA-256 为 `e1fd66bc30d4a8353d0b25aa2fd224ee30186c08cbba048618ca05120d041ac6`，合同报告为 `e3dfb16b43af504928254ad7501527219abe545f68cb3c2ffd6452a3801790d9`，真库日志为 `be724e50848e743a2c4d4f0e839874a7d76eebd8c57728ec12000c13ae280712`。新增旧版规则的日期转换为 BSON 毫秒精度，差异列入暂存报告。新版规则和目标接写继续由 6.5 跟踪。

## MongoDB 回迁新版规则

2026-12-04 在 PostgreSQL 16.15 TLS 与 MongoDB 8.0.32 同机三成员 TLS 副本集验证 `db-mongo-return-rules`。

| 场景 | 真库结果 |
| --- | --- |
| 草稿与发布 | PostgreSQL 接写后编辑的草稿保持相同文件、原时间和草稿摘要。第三次发布的冻结文件与默认变量一致。未发布规则集仍处于草稿。 |
| 仓库作用域 | 固定仓库读取第一版，跟随仓库读取第三版，自定义的仓库覆盖仍被选中。跨项目凭证返回 `FORBIDDEN`。 |
| 凭证委托 | REST 启用的两项原凭证授权完整回读，MCP 发现隐藏未授权的编辑能力。 |
| 工作区 | 历史确认保持原响应。PostgreSQL 新写入的第三次确认保持原时间精度，工作区读取与原回执一致。 |
| 重放和恢复 | 替换发布引用并维持物理条数时重放返回 `TARGET_MISMATCH`。还原后返回原暂存回执。恢复副本保留草稿、权限和工作区历史，继续停写。 |

旧构建到达新版规则步骤时拒绝 `-target-id`。首次新构建通过暂存、草稿摘要、发布快照和授权回读，随后探针读取了错误的 JSON 字段。修正探针字段和 REST/MCP 检查入口后，完整复跑通过。Go 全量测试、构建、vet、lint、两库存储竞态和 OpenSpec 严格校验通过。

MongoDB 切主后共享存储合同通过 7 项、0 项失败、0 项跳过。Hub SHA-256 为 `0cd894e44b0587cf8023ade584581a4b0e6171268c2636ad7d7a6239aed1a895`，合同报告为 `60c99bdc1955d36b080de724428a5edf06c0d583c68e9780b811a17e47fc59ef`，真库日志为 `23da29c6d4188687e0ac77a05572cd433104520a10f59306aba131ea3d9792ef`。其余领域回迁、目标核验、封存和接写继续由 6.5 跟踪。

## MongoDB 回迁 Agent 注册

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 上验证 `db-mongo-return-registrations`。冻结 PostgreSQL 源库包含正向迁入和原生新写入的注册数据。MongoDB 目标暂存 12 份邀请、8 条申请和 20 条注册回执。

| 场景 | 真库结果 |
| --- | --- |
| 邀请与申请 | 未用和已用的直接邀请保留范围和有效期。待审核、已领取和已拒绝的申请保留原状态。Owner 收件箱完整回读，普通 Agent 返回 `FORBIDDEN`。 |
| 原回执 | 对比 PostgreSQL 源与 MongoDB 目标的申请、审批和领取回执 SHA-256。保留原回执字节。公开日期转换为 UTC 并保留原精度。 |
| 证明和凭证 | 原证明能解开原领取回执，错误证明失败。轮换前凭证继续返回 `UNAUTHORIZED`，轮换后凭证保留原项目和只读权限。 |
| 重放和恢复 | 相同源与目标重放返回原暂存结果。修改一条申请且保持物理行数后，重放返回 `TARGET_MISMATCH`。恢复副本保留原收件箱和回执，拒绝启动写入或认领原预约。 |

旧构建在注册阶段拒绝 `-target-id`。首次扩展用例发现 PostgreSQL 原审批回执保存会话时区，HTTP 响应使用 UTC。验收分别比较原回执字节和公开响应，并保留毫秒以下时间。最终真库套件退出码 0，MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。

Go 全量测试、构建、vet、lint、MongoDB 与 PostgreSQL 存储竞态、发布门禁脚本测试及 OpenSpec 严格校验通过。Hub SHA-256 为 `ead1a2a52b938a8df1323db60c24f46c6c0378f5f92c33cc969d18c9d9a246f2`，合同报告为 `732f4e3dd614511c15581ace88bcc3a32423af4ecf2078bce96ad8f1426dc8b6`，真库日志为 `310d6eafb932e5e032af2cda802c2e57b12bf7d584e06caa2ff0eaea7a1c4ee5`。Runner 回迁、封存和正式接写继续由 6.5 跟踪。

## MongoDB 回迁 Runner

2026-12-04 用 PostgreSQL 16.15 TLS、SQL 052 和 MongoDB 8.0.32 同机三成员 TLS、BSON 029，验证了 `db-mongo-return-runner`。测试使用真实 Hub 与数据库，执行平台为本地 HTTP 夹具。源库包含 MongoDB 正向迁入的派发和 PostgreSQL 原生新派发。

| 场景 | 验收结果 |
| --- | --- |
| 已结束执行 | 暂存 11 条派发。按原请求和运行 ID 读取 PostgreSQL 原生的成功结果，以及较早的失败尝试。原输入、绑定版本和证据一致。 |
| 绑定和权限 | 保留 4 条绑定和 2 条自动派发策略。原 Agent 读取派发详情，跨项目凭证被拒。自动派发策略只允许 Owner 读取。 |
| 失败重试 | 恢复 1 条仍需核验的重试。旧尝试的核验不会清除新一次失败的重试限制。已核验后手工阻塞的任务保留无需再次核验的标记。接写后的实际重试继续验收。 |
| 重放和恢复 | 重放返回原暂存回执。修改历史尝试记录并保持行数后，返回 `TARGET_MISMATCH`。旧版核心和任务历史回执仍可重放。恢复副本保留派发和策略并拒绝接写。 |
| 停写和出站 | 预约目标没有等待执行的 Runner 任务。重放期间平台没有收到新增启动请求。源库撤销本次回迁后，旧预约拒绝继续。 |

旧构建到达 Runner 回迁步骤时拒绝 `-target-id`。实现后整套真库夹具退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

Hub SHA-256 为 `73776faa8038ddb54211db5a27c08bb3083c89757af30907db44a63e3f636048`，合同报告为 `4166ff279dfaa7c75ca8c3a9256e03ffb34ce10a2232a6b20fc4091b9f5d3365`，真库日志为 `6c9ffcf3d8857324f7156b293d3f71312892f5906a6bf1f7b228bce86ae0d8e3`。其余命令回执、综合核验、封存和正式接写继续由 6.5 跟踪。

## MongoDB 回迁凭证与回写回执

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 验证 `db-mongo-return-control-receipts`。目标暂存 6 条签发、2 条轮换、1 条续期及 2 条回写回执。

| 场景 | 真库结果 |
| --- | --- |
| 旧签发和新签发 | 比较原始响应 SHA-256。原 Owner 密钥可以解出原凭证，错误密钥被拒绝。撤销项目授权前签发的旧凭证继续失效。当前凭证在原 REST 通道通过认证。 |
| 原轮换与续期 | 原轮换密文保留签发时的有效期。续期回执保留同一凭证 ID、代次和延长后的独立时间。两条回执的字节均与源库一致。 |
| 回写确认与冲突 | 同一批准任务的确认和冲突分别保留原确认号、摘要及原记录时间。Owner 可以读取，普通 Agent 返回 `FORBIDDEN`。 |
| 精确重放和恢复 | 改变一条回写回执正文，保持回执行数，重放返回 `TARGET_MISMATCH`。恢复副本保留原签发及确认回执并继续停写。源撤销本次回迁后拒绝继续暂存。 |

旧构建到达此步骤时拒绝 `-target-id`。扩展验收中修正了续期样本与认证通道，使用一小时的原轮换期限和两小时的新期限，并通过 REST 通道核对独立凭证。最终真库夹具退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

本次演练剩余 30 条任务命令回执。另有提交来源、记忆搜索出站记录、内容密钥账本及时间精度差异。综合核验、封存和接写继续由 6.5 跟踪。

Hub SHA-256 为 `9d5ef04996cba2f7d29a449c76b4e666c52090a1d7dc81d37a565e4b866ffca0`，合同报告为 `4162b6b80a46a379ef52be6f24daccc4b7f9393beb7f6a36e04747a41278c0cc`，真库日志为 `7a6f3bbbcf64910599a147a0053800b9b19eb2894b762ff6ddf250d9eb08791a`。

## MongoDB 回迁任务命令回执

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 验证 `db-mongo-return-task-receipts`。暂存 27 条任务命令回执、6 条密封领单回执和 16 个建单分项。本夹具待迁移命令回执归零。

| 场景 | 验收结果 |
| --- | --- |
| 新建与原迁入任务 | PostgreSQL 原生单条和批量建单可回读，批量保留原任务顺序与状态。原先由 MongoDB 迁入的建单请求保留原响应。 |
| 检查点 | PostgreSQL 原生命令的检查点回执字节相同。MongoDB 运行时测试按原请求摘要返回原版本，异参返回 `CONFLICT`。 |
| 密封结果 | 已结束领单的密文与源库一致，可用同一测试凭证验证，目标任务无有效锁。空队列回执保留原空结果，同一请求在源库后来有候选任务时仍返回空。 |
| 重放和恢复 | 改变检查点回执正文且保持行数，暂存重放返回 `TARGET_MISMATCH`。恢复副本保留批次、检查点和两种密封结果，并继续停写。源撤销后拒绝旧预约操作。 |

旧构建到达任务回执步骤时拒绝 `-target-id`，新增检查点重放测试在实现前失败。真库夹具在复跑中修正队列领取入口和批量建单响应的取值路径，最终退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

剩余字段包括任务提交来源、记忆搜索出站记录、内容密钥账本、租户记录和时间精度。MongoDB 接写后的实际重放仍由 6.5 跟踪。

Hub SHA-256 为 `67595aca495133515a118ef70c4fb6cab1c041a62c2104c0c068931b898f49ae`，合同报告为 `260480fbc1b0f22e063bc055be5ce507dcfeae4e4d2ebad6b92806412127f5c7`，真库日志为 `53a9eb57f7ecce6e2847658a597062ca597644393d1ba26aa7786347a3142d0f`。

## MongoDB 回迁目录与记忆搜索

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 验证 `db-mongo-return-catalog`。PostgreSQL 原账本有 3 条登记。MongoDB 各有 2 条计划和图谱密钥登记。只含图谱的项目只登记图谱密钥。原租户授权版本 7 保存在目标审计回执中，恢复副本保留同一值。

| 场景 | 验收结果 |
| --- | --- |
| 已投影及待处理搜索 | 源库 3 条当前投影和 1 条待处理记录均关联各自的当前版本。MongoDB 使用目标密钥核对 4 个共享记忆索引。实际搜索找到了源库仍待索引的记录。 |
| 访问边界 | 已删除和私有记忆继续排除在项目和任务共享索引之外。只含图谱的项目没有新增计划密钥条目。 |
| 漂移及重放 | 错误的目标密钥和改动搜索版本分别被拒绝。恢复搜索版本后，精确重放返回原回执。 |
| 恢复及取消 | 原生恢复副本可回读租户审计值和搜索结果。物理身份拦截旧预约，副本继续停写。PostgreSQL 撤销原冻结后，旧来源被拒绝。 |

旧构建在同一双库流程执行新增命令时返回 `flag provided but not defined: -target-id`。最终复验退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验均通过。

本次夹具已清除租户、密钥账本及搜索关系的待迁移项。提交来源仍有 5 条待核对。时间精度、目标综合核验、封存、接写和接写后的命令重放继续由 6.5 跟踪。

Hub SHA-256 为 `e3ee33b989550183f13c86c29e18a62fc024abe0f0c33e4e4dcac64fa91fa02a`，合同报告为 `6e9683f6e615cc259d893ba392f09c57ad37003be9bc336da3fbda54901d3578`，真库日志为 `e8203b460ac4c66a05c65bc50c8e4d44dc9275b35fcf61c0e64b4fc0ded98361`。

## MongoDB 回迁 Runner 提交来源

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 上复验。实际 Hub 使用本地 Runner 协议夹具。审核阶段核对 9 条提交、2 条打回优先和 1 条待写回清单，其中 1 条成功的自动派发通过历史记录恢复。

| 场景 | 验收结果 |
| --- | --- |
| 新成功提交 | PostgreSQL 原生手动和自动派发成功后，原凭证均与派发记录的摘要匹配。回迁后的手动派发保留原 Agent、凭证和提交代次 1。 |
| 历史自动派发 | 从一条已成功的真实测试记录移除新增的凭证行，保留原派发和时间线。源库执行人工打回。MongoDB 使用原成功尝试、领单与交接事件恢复原凭证和打回优先。 |
| 失败与恢复 | 失败及人工重新阻塞的执行仍无审核提交。恢复副本保留手动提交与历史自动派发的打回结果，并继续停写。 |
| 安全及重放 | 已暂存审核、核心、历史和 Runner 均可精确重放。源端取消冻结后，旧回迁预约不能继续暂存。 |

旧构建的真实回迁返回空提交者、凭证不匹配和代次 0，断言期望原凭证及代次 1。新构建的完整真库复验退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。PostgreSQL 独立 TLS 夹具验证旧工作者失效及迟到 Runner 结果。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

本夹具的待迁移提交来源归零。余下待迁移字段均为时间精度，另需通过目标综合核验、封存、接写和接写后的命令重放。

Hub SHA-256 为 `cc06889441ba03e890bdca76fd4c932dda980fb011f9da43b7335d1ba7ab81cb`，合同报告为 `baf850f58570d9dc05e23ad0b94e3aa6d774f3c6e3b6139653b7ca161a12a077`，真库日志为 `92587022132350f9a209dce558dfddc5afd145abba234ae820c13c8fcdcac821`。

## MongoDB 回迁时间线精度

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 复验。目标暂存 21 条笔记、1 份当前检查点和 2 份历史版本。保留项目事件和任务笔记的原时间以及两类检查点的原保存时间。

| 场景 | 验收结果 |
| --- | --- |
| 检查点与时间线读回 | 当前检查点、历史版本和任务笔记逐值核对 RFC 3339 时间。相关项目事件通过受权分页读取，时间与源数据库一致。 |
| 旧记录和普通更新 | 无余数的 BSON 日期按原值读取。写新检查点时，MongoDB 更新继续保留旧笔记的余数。超出合法范围的余数拒绝解码。 |
| 仅精度漂移 | 只改动历史检查点的毫秒以下余数。原 BSON 日期和其他字段保持不变。暂存重放返回 `TARGET_MISMATCH`，还原余数后返回原回执。 |
| 原生恢复 | 原生备份恢复到独立目标，检查点、笔记和事件的精确时间一致，副本继续停写。 |

旧构建的双库演练将原检查点时间 `2026-12-04T15:43:57.655858Z` 截为 `2026-12-04T15:43:57.655Z`，精确对照失败。新构建的双库演练退出码 0。MongoDB 切主后共享合同为 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态和 OpenSpec 严格校验通过。

本夹具原有 20 类待迁移时间字段，现在剩余 16 类。目标综合核验、封存、接写和接写后的命令重放仍由 6.5 跟踪。

Hub SHA-256 为 `01d578bdbf08c5bf1d4e3e8bbdd2e57a1a6a267893dd9ca3e658eca638984785`，合同报告为 `99af963d9061334d63b22660e5c3907b026f37ef9f7aaf32a53ff0940852d10e`，真库日志为 `9e3fddd66ac79640b1923d86f749a121183d35653da9f385b31195748dcbb74d`。

## MongoDB 回迁权限时间

2026-12-04 在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 复验。对比 6 枚凭证、1 条 Agent 心跳及 2 条打回期限。MongoDB 切主后共享合同 7 项通过，0 项失败，0 项跳过。

| 场景 | 验收结果 |
| --- | --- |
| 凭证元数据 | 对照过期、撤销和最近使用时间。夹具真实签发、使用并撤销一枚 PostgreSQL 原生凭证。源时区转换为 UTC 后保留原小数位，撤销凭证继续被拒。 |
| 过期与打回边界 | 基线 BSON 编码把源时间 `15:30:00.123456` 截到 `15:30:00.123`，导致两个断言失败。修复后用 `15:30:00.124` 作为第一个失效的 BSON 时钟刻度，读回仍为原时间。普通打回与历史 Runner 打回保留期限。 |
| 心跳与原生恢复 | 目标 Agent 列表读回源时间。原生恢复副本保留相同的凭证元数据、心跳和打回期限，继续停写。 |

第一次双库试跑发现 PostgreSQL API 返回带 `+08:00` 的时间。对照统一到 UTC，保留原小数位。最终完整双库夹具退出码 0。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

本夹具从 16 类待迁移时间字段降至 13 类。目标综合核验、封存、接写和接写后的命令重放继续由 6.5 跟踪。

Hub SHA-256 为 `1bc340e12586681004738d6f97b59a1ff09422fbdccd0cfb214eb58c96162275`，合同报告为 `e722f7edc6c7fc5562a31cb06fa3a24b886042b97765c6300e30c5ba7fd75044`，真库日志为 `4d5eaba2b9fbf91dc23c6b1ea41ddcd4654fb041509bda552b07e63e977e20d4`。

## MongoDB 回迁知识时间

2026-12-05（北京时间）。在 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 上核对 9 份文档修订、19 条记忆修订、2 条删除记录、4 项文件冲突和 2 个固定版本。源回执保留原字节。

| 场景 | 验收结果 |
| --- | --- |
| 文档和记忆正文 | 用真实服务读取回迁记录，逐值核对创建时间和原正文。共享记忆仍可通过目标密钥生成的索引检索。 |
| 删除与文件审核 | 对照已删除记忆的原时间和截止版本。候选的创建时间及审核解决时间与冻结源一致，旧版本继续不可读。 |
| 固定版本和恢复 | 新固定项保留原记录时间。旧固定项继续保护相同版本。恢复副本可回读原时间、正文和审核结果，并保持停写。 |
| 密文及历史格式 | 新导入正文绑定精确创建时间。同一毫秒内改动时间会改变认证数据。旧毫秒记录接受原导入回执，精确记录拒绝同毫秒异时回执。 |

旧构建的真库演练把文档的 `2026-12-04T16:05:29.26919Z` 截为 `2026-12-04T16:05:29.269Z`，导致精确对照失败。新构建首次演练在核心暂存时失去测试主节点。保持相同构建和断言重跑退出码 0。MongoDB 切主后共享合同 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

本夹具待迁移时间字段从 13 类降至 7 类。计划、图谱和旧版规则仍有时间字段，目标综合核验、封存、接写和接写后重放仍由 6.5 跟踪。

Hub SHA-256 为 `c4a02c03f6310eab0062df2d8021cc0b4760168449272992fa123d29a2535231`，合同报告为 `fa3bff1b4cdd0c12d5526f0a1ac00731cc34f12f314fb71c0dd8da6fcabcac20`，真库日志为 `ab1955e15ccea963fb43acea13220a5d740a23faa57ad9982316598ab021eca8`。

## MongoDB 回迁计划图谱与规则时间

2026-12-05（北京时间）。使用 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029。夹具暂存 5 项计划、5 项预览、4 项冲突、7 项图谱构建、6 项图谱快照与 4 项旧版规则记录。

| 场景 | 验收结果 |
| --- | --- |
| 计划和冲突 | 方案更新时间、预览创建时间、冲突最近观察和审核时间按原精度读回。原上传分段、已发布结果与历史回执可读取。 |
| 分支和图谱 | 原分支观察时间和图谱快照逐值核对。待构建分支保留构建 ID、提交和精确创建时间。图谱发布回执和正文保持一致。 |
| 规则和恢复 | 旧版规则保留创建时间、版本和原正文。原生恢复复读计划、分支、图谱和规则样本，恢复副本继续停写。 |
| 编解码 | 以原 BSON 日期保存毫秒部分，毫秒以下余数往返无损。旧记录无余数时继续兼容。 |

旧构建将源图谱时间 `2026-12-04T16:18:40.16678Z` 截为 `2026-12-04T16:18:40.166Z`，逐值对照失败。新构建双库夹具退出码 0。MongoDB 切主后共享合同 7 项通过、0 项失败、0 项跳过。Go 全量测试、构建、vet、lint、两库存储竞态、发布门禁脚本测试和 OpenSpec 严格校验通过。

本夹具 `deferred` 由 7 类降至空。回迁目标综合核验、封存、接写、接写后重放和跨主机负载仍由 6.5 跟踪。

Hub SHA-256 为 `77dc4c51cbc48e9af40f2cef0df117eba994d0d823f9f423e66b2b551036aa4c`，合同报告为 `2a15cbfaafece1fdc5d685284455af4e2e56ccde5a59ab3b30e9cde654e19a16`，真库日志为 `0b38e80455123e9d78af242c839f12b7704d71d13a1f7ea3296d805e9d33b4dd`。

## MongoDB 回迁目标综合核验

2026-12-05（北京时间）。用 PostgreSQL 16.15 TLS、SQL 052 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 复验 `db-mongo-return-ready`。成功报告复核 17 个阶段及 48 个受管理集合。包括 111 条原命令回执和 9 条冻结写入栅栏。

| 场景 | 实测结果 |
| --- | --- |
| 完整性和重放 | 缺少阶段返回 `CUTOVER_INCOMPLETE`。完整回迁重复核验得到同一目标摘要。 |
| 同数和额外回执 | 改动原回执正文，同时维持相同条数，返回 `TARGET_MISMATCH`。额外插入一个未知命令回执也被拒绝。清理夹具后仍取得原报告。 |
| 身份、密钥和恢复 | 非 Owner、错误来源摘要和错误内容密钥均被拒绝。原生恢复目标不符合原物理 UUID，继续停写。 |
| 写权 | PostgreSQL 源和 MongoDB 目标保留冻结状态。核验命令不更改业务记录。 |

定向回归的未实现桩触发预期失败。首次真库演练的未知回执夹具缺少集合必填字段。另一次运行在正向迁移阶段遭遇 HTTP 请求超时。使用当前构建及已修正夹具复跑，双库脚本退出码 0。MongoDB 切主后及 PostgreSQL 独立真库的共享合同各 7 项通过、0 项失败、0 项跳过。

目标摘要为 `27355b2fadba75cf849dd484741988ba059903ba6dd801cdcff0606f30993f0f`。Hub SHA-256 为 `cf31cb227bf730539e3e9a35738006259308bf13a063712e11ad0756da3c0b38`，MongoDB 合同报告为 `f460ae991ca16e8dfc95c8086ee7d20582bafba027968f895cdb79fbd94bf8ca`，演练日志为 `5a2ed4bbf366888c1eeb97d0d3d3f3d4c78dca7a4e7d8ab18bd3cdeda4857a6d`。

源库封存、目标独占接写、接写后回执重放及跨主机负载仍由 6.5 跟踪。

## MongoDB 回迁源库唯一封存

2026-12-05（北京时间）。在 PostgreSQL 16.15 TLS、SQL 053 与 MongoDB 8.0.32 同机三成员 TLS、BSON 029 复验 `db-mongo-return-seal`。两个不同 MongoDB 目标都按同一份冻结数据完成暂存，并通过综合核验。

| 场景 | 实测结果 |
| --- | --- |
| 来源升级 | 用 SQL 052 构建冻结来源并预约两个目标。升级至 SQL 053 后，52 条旧账本记录和原来源摘要一致，两份原预约可继续暂存。 |
| 重新核验 | 目标摘要不匹配或原回执正文变化时拒绝封存。PostgreSQL 回执仍为空。 |
| 事务失败 | PostgreSQL 测试触发器返回 SQLSTATE P0631。封存回滚，源库保持原冻结状态，可用相同参数重新请求。 |
| 独占封存 | 两个合格目标并发，只返回一个源库封存回执。另一个返回 `SOURCE_SEALED`。获准目标精确重试返回原回执，原库取消请求被拒绝。MongoDB 两个目标继续停写。 |
| 原生恢复 | PostgreSQL 备份恢复后保留原封存回执和栅栏。目标身份变更，恢复副本不能代表原库授权。 |

未实现桩触发原 MongoDB 库拒绝场景的预期失败。新构建通过封存定向试验、PostgreSQL 全套真库回归、Go 两库存储及 CLI 竞态、vet 和 lint。两库共享合同各 7 项通过、0 项失败、0 项跳过。

目标摘要为 `f07edcc7336114f5b3122371810c053efdf2a4419afc68badee3d0efc3b2e1bf`。待验收项仍包括 MongoDB 独占接写、接写后回执重放和跨主机负载。

Hub SHA-256 为 `6ce5dbad0e9c4ac291eb02cd6054dc7fb76525057155305355a5a5c24c36afcb`，MongoDB 合同报告为 `f7335f625f207ddbad0a2bc4a0e307639c9eb1c1c3571cc95a4b72da9294e677`，演练日志为 `b7879f571b3bf8fbaff83474e6c6ed83b8d8eca91f8bfe9d45930c02a0a9164d`。

完整双库夹具复跑退出码 0。升级、既有回迁暂存、综合核验和唯一封存均通过。改用独立 HTTP 连接后的夹具通过原先发生连接重置的步骤。全量合同报告为 `2c67fdbac855dd2e8ac506b5ac16c94d28e2b94b24e8a8e80bc4b17c9abcab9f`，日志为 `b4be5f5d497a4b3310c2feb027e65da4f3a12bc3786cde7dad8084822716c9f3`。

## MongoDB 回迁独占接写

2026-12-05（北京时间）。PostgreSQL 16.15 TLS、SQL 053 与 MongoDB 8.0.32 同机三成员 TLS、BSON 030 通过定向和完整双库夹具。SQL 052 冻结来源摘要与 BSON 029 暂存目标摘要升级后仍有效。

| 场景 | 实测结果 |
| --- | --- |
| 活体封存 | 原 PostgreSQL 未封存时拒绝接写。另一个预约目标、恢复的 PostgreSQL 副本和同数量 MongoDB 项目漂移均被拒绝。 |
| 回执写入失败 | 在接写事务的回执插入处触发错误。目标零条栅栏开放，未产生接写回执。 |
| 接写与重试 | 获准目标写入代次从 4 变成 5。九条栅栏和接写回执同时提交。并发与后续重试核对原回执。 |
| 写入与重放 | 原建单请求返回同一任务。相同请求键改变标题被拒绝。新建单成功，PostgreSQL 源端写入继续被拒。 |
| 原生恢复与再导出 | 恢复副本保留接写回执，九条栅栏全部关闭。原 MongoDB 目标再次冻结后验证了本库备份及实时来源。 |

测试桩触发了恢复副本接写用例的预期失败。完整双库夹具退出码 0。MongoDB 和 PostgreSQL 各通过 7 项共享合同，0 项失败、0 项跳过。当前构建通过 Go 全量测试、两库存储与 CLI 竞态、vet 和 lint。

Hub SHA-256 为 `53206842630533097653a259e826b24db2ad6bf094bc53fe36a90d59719a4d6d`，完整 MongoDB 合同为 `a824edc5a5a952d913837e476b8fe9851039210ccdc0085d3bca134ac37bbab5`，演练日志为 `51f850520d29a62198aaded22c5c622ce491d95fbf58f17c2f2f79a45f822748`。仍需扩展接写后的命令回执实测和跨主机拓扑负载覆盖。

## MongoDB 接写后命令重放

2026-12-05（北京时间）。旧 Hub 通过真实 HTTP 调用在 PostgreSQL 16.15、SQL 052 产生原生命令回执。经 PostgreSQL SQL 053 封存，MongoDB 8.0.32 同机三成员 TLS、BSON 030 获准接写后，用同一凭证与请求体重放。定向夹具退出码为 0。

| 场景 | 实测结果 |
| --- | --- |
| 任务命令 | 11 条原响应一致，覆盖空队列领单、批量建单、编辑、依赖增删、排序、备注、续租、检查点、释放和审核。 |
| 受保护的知识和控制命令 | 6 条原响应一致，覆盖文档写入、有效记忆写入、记忆删除、独立凭证签发、OpenSpec 回写冲突和确认。已删除记忆的旧写入重放在两端均返回 `404 NOT_FOUND`。 |
| 异参与旧租约 | 18 条相同请求键异参重放均返回 `409 CONFLICT`。旧领单返回 `LEASE_LOST`。交接结果与源库重放一致，同一任务的旧续领租约保持无效。 |
| 无额外变更 | 项目事件游标保持 25，任务快照一致，待回写队列保持为空。新增任务后重新冻结并导出目标库，核对 5 条任务及实时来源。 |

定向 MongoDB 合同为 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `e4edbcc153ec3dc18b78ed9be6e164f95d7dbbb66b87c16ee037112eb817d3bb`，Hub SHA-256 为 `53206842630533097653a259e826b24db2ad6bf094bc53fe36a90d59719a4d6d`。独立 PostgreSQL TLS 双进程合同同样是 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `dce76d01a5917acbdb5d48ec05758f98ee022d2c14bbf3ac540071d1de11fed1`。其他接写命令、跨主机拓扑和负载仍由 OpenSpec 6.5 跟踪。

含 MongoDB 主节点切换和双向迁移的完整夹具退出码为 0，得到同样的 17 条原响应和 18 条冲突结果。完整 MongoDB 合同为 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `062d907d8d58792a658f981c9009430126649b7363b5d293e1b05e77e1d6db74`，夹具日志为 `d57b217071b9b2cc6faf68fc84ca19ade1a6ec9c4971c659cabd77e5cf52aff6`。

SQL 053、BSON 030 同版本源目标的定向夹具也通过，覆盖 CI 默认采用的源版本，同样核对 17 条原响应和 18 条冲突。该次合同 SHA-256 为 `bb4859211bce83b762ef8653c26dddf3f60930b68d6ca133c95127cb56d7c224`。

## MongoDB 领单索引与清单回写实测

2026-12-05（北京时间）。MongoDB 8.0.32、BSON 030 同机三成员 TLS 副本集。强制停止主节点后，两个 Hub 连接新主节点。真实 CLI 从绑定仓库导入两个前后依赖的 OpenSpec 条目。

| 场景 | 实测结果 |
| --- | --- |
| 生产查询执行计划 | 在真库捕获实际队列聚合。混入同项目 80 个仅人工任务和其他项目 50 个任务，执行计划选中 `task_candidate_filter`，检查 1 个索引键和 1 条文档。 |
| 依赖与竞争领单 | 前置任务领取及待审期间，后续任务均不能领取。前置任务获独立批准后，两个 Agent 经不同 Hub 并发领单，只有一个拿到后续任务。 |
| 本地文件与断连 | CLI 从原 Git 工作区回写，保留 CRLF 和原文本，只勾选获批条目。夹具在首个确认提交后丢弃 HTTP 响应。CLI 按相同载荷重试，获得相同回执，事件游标保持 85。 |
| 双 Hub 状态 | 原任务标记已同步，待回写队列清空。再次运行 CLI，写入和确认均为 0，同步前后的两个 Hub 读到相同的游标。 |

定向夹具退出码为 0。MongoDB 共享合同 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `428d1b36a41ef6483049df13e1416e370ec2d52ddee017167b7baafc41f20de4`。断连发生在 HTTP 回执层。MongoDB 驱动未知提交和投影追赶仍由 6.3 跟踪。

完整迁移与故障夹具使用独立的清单数据库，避免清单测试的在途租约干扰原租户的封存。用例得到相同的索引、回写和竞争领单结果。完整夹具退出码为 0，合同同样是 7 项通过、0 项失败、0 项跳过，SHA-256 为 `9367a3b956bc46407f64b3a76c2aacd1434b12433bd150dfe80b60caf2e7c119`。

启动审计检查 BSON 030 的集合、验证器和索引唯一性。双 Hub 合同验证同单只有一个领单者、依赖与排序、旧凭证与旧租约不能写入、200 条项目事件分页，以及拒绝的事务不改变任务或事件游标。

## MongoDB 真实 Runner 回传与撤权

2026-12-05（北京时间）。MongoDB 8.0.32、BSON 030 同机三成员 TLS 副本集切主后，启动真实 Hub、执行平台和终端 Runner。复用 PostgreSQL 及 ScyllaDB 的执行夹具。

| 场景 | 实测结果 |
| --- | --- |
| 成功与断回执 | 真实终端脚本产生标记文本，Hub 以原键认回唯一运行，将结果挂到原任务并进入审核。 |
| 失败与取消 | 输出挂回原任务。失败或取消后的任务进入阻塞，等待显式重试操作。 |
| 权限撤销 | Runner 已开始的执行仍可回传。Hub 只记录迟到证据，任务继续保留占用。平台无法确认时返回 409。工作区清理完成后，Owner 释放原占用，重复释放成功且占用保持解除。 |
| 创建前封存与自动派发 | 创建前封存可取消原键且不产生平台运行。自动派发用两个 Hub 复验回执丢失后只执行一次。 |

初次撤权用例在 Runner 工作区清理仍在进行时尝试释放，平台未确认停止，返回 409。PostgreSQL 的取消后重试也复现了相同的清理窗口。共用验收保留平台未确认时的拒绝断言，释放和重试前等待真实 Runner 确认清理完成。最终 MongoDB 的 7 个 Runner 场景全部通过。独立库的 MongoDB 共享合同同样为 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `d2ede834c00712b1d046c097e0454f13dda3bde134ef7efa093b0974c1959ba7`，同次日志为 `57352ccf72650ed8cd48970174bc2a89b60dc9fe568867c72a44804ee22eb89b`。PostgreSQL TLS 真库的 6 项 Runner 用例通过竞态复验。

ScyllaDB 完整服务复跑在进入 Runner 用例前有一笔请求超时。另用隔离单节点直跑共享 Runner 用例，7 项全部通过。日志 SHA-256 为 `135131b76728db36b0b90a1041a78b1a9ee3f9d4da60a89e5b8764362771faa7`。ScyllaDB 完整服务合同与容量继续由 7.6 跟踪。

## MongoDB 事务对账与检索投影追赶

2026-12-05（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS 副本集。两个独立驱动客户端使用真实 Hub 存储适配器。存储故障注入运行在隔离副本集，无其他 Hub 同时写入。

| 场景 | 实测结果 |
| --- | --- |
| 快照与多数派提交 | 第一个客户端打开空快照，第二个客户端写入。第一个客户端在同一事务仍看到空快照，新事务看到已提交任务及游标。 |
| 已提交但回执未知 | 数据库在真实提交后返回带 `UnknownTransactionCommitResult` 的写关注错误。适配器返回 `COMMIT_UNKNOWN`，不返回未经确认的任务。对端按原请求键读回相同的两个任务及依赖，异参重放被拒，项目游标未增加。 |
| 提交前被拒 | 数据库用相同标签拒绝另一个提交，任务和事件均未发布。对端按原输入重试后恰好产生一条任务和一个事件。 |
| 瞬时写冲突 | 数据库给一次写入标记 `TransientTransactionError`。驱动重跑真实事务，最终只发布一个任务和一个事件。 |
| 并发撤权 | 六次任务写入和撤销竞争使用独立客户端。事件核对写入是否排在撤权前，撤权后同键重放被拒且不增加游标。 |
| 撤权先于写入 | 写入事务取得项目写入边界后，在凭证栅栏前暂停。第二个客户端先提交撤权。恢复原事务后返回 `UNAUTHORIZED`，项目仅记录撤权事件。 |
| 依赖竞争 | 六次依赖修改与指定领单竞争均只有一方以原版本提交。依赖先完成时领单返回 `DEPS_UNMET`，领单先完成时旧版本依赖修改返回 `VERSION_CONFLICT`。 |
| 过期检索投影 | 将真实第二版的索引回退为第一版投影。读取返回当前授权正文，排除旧正文和其他 Agent 的私有记忆。撤销观察者后，过期投影也不返回正文。Owner 重建后恢复第二版原词元，并保留项目事件游标。 |

定向原生存储验证的 8 项用例全部通过。随后强制停止 MongoDB 主节点，两 Hub 在新主节点上通过 7 项共享合同，0 项失败和跳过。定向合同 SHA-256 为 `219e8ae744b7e7fc9a6bc3a47e003e69367597f367eed276172673c195482dac`。

完整双库故障与迁移夹具退出码为 0，MongoDB 合同为 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `c6cea7d4be91ff6a4ba4c2e6408b024e5e4c10d50dcf52b547e8444f5901f9a6`，夹具日志为 `f671cc8d33d9370651b4181e91db952b95238bd05c0cc75bafbbcc23476ac0a5`。跨主机拓扑与生产容量继续由 6.1 和 6.5 跟踪。

以 Go 竞态检测重跑定向真库夹具，8 项均通过。切主后的双 Hub 合同仍为 7 项通过、0 项失败、0 项跳过。合同 SHA-256 为 `2df2f204aafcd6bb6aab547fb85ce70bfad34b6d65e1a3e522c362f547aee4d0`，同次日志为 `21aba6f5d027e4065e8a8f26f3b18b04fbf8e2e8c9b6be8d076cad35076c304a`。Mantis Go 全量测试、报告门禁脚本测试和 OpenSpec 严格校验通过。

## 类型化存储边界与备份出口

2026-12-05（北京时间）。核心写入和业务读取由 `RuntimeCommandStore` 与 `RuntimeQueryStore` 提供。审计使用 `SchemaOps`，四个备份入口返回同一种 `SnapshotManifest`。图谱对象及 Runner 保留专用合同。每类命令的提交和外部对账范围见[公共对象与提交单元](design.md#52-公共对象与提交单元)。

| 场景 | 验收结果 |
| --- | --- |
| 仅提供记忆读取的后端 | 失败对照中，REST 搜索返回 404。拆开可选能力后，REST 和 MCP 均读到授权记录，MCP 发现搜索、列表和导出。索引重建能力未发布。 |
| 仅提供索引重建的后端 | Owner 在 REST 和 MCP 得到同一份重建报告。读权限 Agent 的 REST 请求被拒，MCP 工具列表也不包含重建。搜索路由未注册。 |
| SQLite 文件备份与恢复 | CLI 使用真 SQLite 恢复原项目和业务记录，拒绝受损归档。 |
| PostgreSQL 原生备份与恢复 | PostgreSQL 16.15、SQL 053、TLS 真库通过 Go 与 CLI 回归。备份恢复保留受保护内容、工作区文件冲突、版本固定和隔离角色。 |
| MongoDB 原生备份与恢复 | MongoDB 8.0.32、BSON 030 三成员 TLS 完成故障切换、原生加密快照导出、离线鉴别及隔离恢复。恢复副本保留回执和写入栅栏。 |
| ScyllaDB 原生备份与恢复 | 隔离 CQL 004 实例中写入一条任务。CLI 输出等于落盘清单，归档分项通过摘要检查。恢复到独立 keyspace 后，任务快照和事件游标 1 一致。 |

Go 全量测试、vet、两项能力测试的竞态检测和 OpenSpec 严格校验通过。PostgreSQL 与 MongoDB 两份共享合同各为 7 项通过、0 项失败、0 项跳过，SHA-256 分别为 `e218519911a7f501c5bc228bd931494c9c5d22ab16303566804c041e3814d5c6` 与 `ba8baaa5fb54c844d1876f317045d8b1dcc6cf397792d21d68a283816ef7470c`。ScyllaDB 备份证据为 `d387bee3a622e0a3a8eeda48b61bd5bebbb8439042bbc8d728e593a9adc1e820`。逐命令的幂等对账和外部副作用仍由 2.2 与 2.3 跟踪。

## 单枚 Agent 凭证撤销回执

2026-12-05（北京时间）。在 SQLite SQL 054、PostgreSQL 16.15 TLS SQL 053、MongoDB 8.0.32 三成员 TLS BSON 030、ScyllaDB 2025.1.17 CQL 004 复验。

| 场景 | 验收结果 |
| --- | --- |
| SQLite 已提交但应答失败 | 旧版返回 HTTP 500。现版返回 503 `COMMIT_UNKNOWN`，同键同参经另一连接返回原确认。改用另一枚凭证返回 409，普通 Agent 重放返回 403。最终只有一条审计和一条回执。 |
| Chromium、CLI 和 SDK | CLI 写入请求 ID 后，另一 Hub 可沿用同一 ID 复核。Chromium 将首次撤销转发到真 Hub，提交成功后丢弃浏览器响应。再次确认沿用原 ID，界面显示已撤销，主凭证仍可使用。Rust 与 TypeScript 的请求测试复核原查询参数。 |
| SQLite 与 PostgreSQL 双向迁移 | SQLite 原回执到 PostgreSQL 后，改参重放被拒。PostgreSQL 强制拒写回执时，凭证仍可认证，审计无新增。解除故障并用原键重试后，回迁 SQLite 仍能回放原确认并拒绝更换目标。 |
| MongoDB 与 PostgreSQL 双向迁移 | 同机三成员完成实际切主。MongoDB 回执迁至 PostgreSQL 的停写目标后仍可重放，异参被拒。PostgreSQL 独占接写至 MongoDB 后，18 份响应一致，19 个改参请求被拒。撤销的凭证仍失效，另一枚凭证有效。 |
| ScyllaDB 撤销与迁移 | 两个真 Hub 经 MCP 提交并经 REST 复核原回执，另一枚 Token 不受影响。根发布应答丢失的定向测试使用可控 CAS 故障。归档到真实 PostgreSQL 的测试复核回执、撤销状态与改参冲突，用内存根后端生成归档。 |

Go 全量普通测试、全量竞态检测、`integration`、build、vet 与 golangci-lint 通过。`errcheck` 的全量结果与上一提交相同。两份真实数据库共享合同各 7 通过、0 失败、0 跳过，PostgreSQL SHA-256 `cb635d0b845c975e8d6b3724fd4f2e7daf76b58130da23f02c908600c343ac43`，MongoDB SHA-256 `90caf5edba9e16168ec3101092744d1cd297f0e072ac369125249aee06b73544`。其他写命令的幂等性及外部通知仍由 2.2 和 2.3 跟踪。

## 仓库绑定回执

2026-12-05（北京时间）。OpenSpec 2.2 与 2.3 复验同一项目的仓库绑定。命令通过 REST、MCP `link_repo`、CLI `-repository-request-id` 及 TypeScript 和 Rust SDK 接收 `request_id`。

| 路径 | 验收结果 |
| --- | --- |
| SQLite SQL 054 | 使用真实数据库注入提交后确认丢失。旧实现返回普通 EOF，修复后返回 `COMMIT_UNKNOWN`。另一连接用等价 SSH 地址和默认 OpenSpec 根恢复原 ID。改参及非 Owner 重放被拒。只有一条事件和一条回执。直接导入旧 ID 的夹具保留原绑定。 |
| PostgreSQL 16.15 TLS、SQL 053 | 绑定、事件和回执同一事务。拒写回执时绑定和事件均回滚。SQLite 原绑定迁至 PostgreSQL 后可重放。PostgreSQL 原生绑定回迁后，SQLite 返回原 ID 并拒绝不同地址。 |
| ScyllaDB 2025.1.17、CQL 004 | 真实双 Hub 在 REST 提交后丢失响应，另一实例的 MCP 和 CLI 返回原绑定。定向 CAS 故障测试追加一条事件。内存根夹具生成归档后，真实 PostgreSQL 暂存并重放，拒绝改动 OpenSpec 根。 |
| MongoDB 8.0.32、BSON 030 | 三成员 TLS 真库切主后完成 PostgreSQL 双向迁移。MongoDB 原生仓库绑定回执在停写的 PostgreSQL 目标可查。PostgreSQL 原生绑定接写到 MongoDB 后返回原 ID。整体复验 19 份原响应及 20 个改参拒绝，重放后项目游标保持 28。 |

SQLite、PostgreSQL、MongoDB 和 ScyllaDB 的共享合同均为 7 项通过、0 项失败、0 项跳过。四份报告一起通过当前本地发布门禁。托管 CI、跨主机拓扑与其余写入命令单独跟踪。

## 项目授权回执与跨库重放

2026-12-05（北京时间）。Owner 可在 REST、MCP、CLI、MUI 管理台、TypeScript SDK 和 Rust SDK 为项目授权变更提供稳定请求 ID。首次写入使用 `expected_version` 检查并发修改。重放返回原修订，授权检查仍使用当前有效状态。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 注入真实提交后断连，以第二个 Store 取回原授权。回执写入故障回滚撤权，旧凭证继续有效。撤权成功后重放新旧回执，授权仍撤销。两次授权操作各有一个事件。 |
| PostgreSQL 16.15 TLS | SQLite 授权回执迁入 PostgreSQL 后保留原响应。回执约束拒绝时，撤权和审计事件一起回滚。解除故障后提交，并回切 SQLite 后复验两条历史回执与最新撤权状态。 |
| MongoDB 8.0.32 三成员 TLS | 切主后，原生 MongoDB 授权与撤权回执迁入 PostgreSQL 能精确重放。PostgreSQL 原生旧修订迁入已接写的 MongoDB 后可取回，当前角色和版本保留。改参重放拒绝。 |
| ScyllaDB 2025.1.17 | 真库双 Hub 在 REST 提交后断开响应，将原请求转至 MCP 响应。历史授权与撤权都可重放，旧凭证及分支权限保持撤销。内存源归档经 PostgreSQL TLS 目标复验原修订、同键改参拒绝与现行撤权。 |

本地四库共享合同各 7 项通过，0 失败，0 跳过。管理台会保留中断请求的原 ID，直到授权与凭证列表刷新成功。

## Owner 创建 Agent 与 Reviewer 回执

2026-12-05（北京时间）。Owner 可给直接创建 Agent 或 Reviewer 的请求指定 `request_id`。首次提交一起写入身份、初始项目授权、主凭证、审计事件及加密回执。重放先校验当前 Owner、原请求参数及原主凭证。处于轮换宽限期的上一代 Token 无法通过创建回执获取。

| 验收夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 真实提交后断连返回 `COMMIT_UNKNOWN`。第二个 Store 用相同请求 ID 恢复原 Agent ID、Token 和到期时间。等价默认范围可以重放，改名、改成 Reviewer、非 Owner、错 Owner 密钥和已经轮换的旧 Token 均被拒绝。库中只有一条身份及创建事件，回执正文没有明文 Token。 |
| PostgreSQL 16.15 TLS | SQLite 创建的 Reviewer 在目标库按原请求恢复。PostgreSQL 回执写入约束失败时，原子回滚 Agent 与事件。故障解除后重试成功，回迁 SQLite 后保持两份原回执。撤销原 Agent 后拒绝重放。 |
| MongoDB 8.0.32 三成员 TLS | 切主后迁移 MongoDB 原生 Agent 到 PostgreSQL 并恢复原身份和 Token。PostgreSQL 原生 Reviewer 回迁到已接写的 MongoDB 后，恢复原身份和 Token，并用原 Token 通过真实认证。 |
| ScyllaDB 2025.1.17 | 真库双 Hub 在 REST 提交后断开响应，再经 MCP 取回原 Agent。Reviewer 可跨 Hub 重放，改参和轮换宽限期内的旧 Token 被拒绝。内存源的冻结归档在 PostgreSQL TLS 目标复验历史回执。 |
| MUI 与客户端 | Chromium 在接入向导里中止已经成功提交的 Reviewer 响应。再次点击时发送原 ID，显示原 Token，真实列表只有一个 Reviewer。TypeScript 与 Rust 验证请求 ID 的 JSON 传输，Go CLI 支持 `-agent-request-id`。 |

四库本地共享合同各 7 项通过，0 失败，0 跳过。

## 单文件清单导入回执

2026-12-05（北京时间）。Owner 可给单文件 `tasks.md` 导入提供 `request_id`。原响应随计划、任务、依赖与事件提交。同键更改源摘要、目标、条目顺序或完成状态会被拒绝。重试同一请求返回原任务列表，实时读取仍反映后续领单和审核。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 真实提交后断连收到 `COMMIT_UNKNOWN`。另一 Store 连接取回原任务列表。领单后重放，计划版本为 1，原任务数为 2，导入事件只有一条。CLI 从实际 `tasks.md` 解析并用原请求 ID 取得原结果。 |
| PostgreSQL 16.15 TLS | 拒绝回执头写入时，任务、依赖、计划、事件及先前写入的响应分片一起回滚。与 SQLite 双向迁移后保留两端原生回执。 |
| MongoDB 8.0.32 三成员 TLS | 切主后执行 MongoDB 到 PostgreSQL 及回迁接写。两端原生清单回执可取回，变化的源摘要或目标描述返回冲突。 |
| ScyllaDB 2025.1.17 | 两个真实 Hub 在 REST 提交后断开连接，经另一个 Hub 的 MCP 恢复 70 个任务和超过 256 KiB 的原响应。实时任务仍处于已领取状态，导入事件只有一条。来源归档经 PostgreSQL TLS 暂存后也可重放，当前任务状态保持。 |

四库共享合同各通过 7 项。TypeScript 和 Rust SDK 测试核对原请求 ID、源摘要和有序条目。

## 项目创建与注册码签发回执

2026-12-05（北京时间）。Owner 可为项目创建和 Agent 注册码签发提供 `request_id`。重放取回原项目及依赖解锁策略，或取回原注册码及到期时间。直接注册和须审批注册共用请求键，变更范围或审批模式时拒绝重放。注册码与原 Owner 凭证绑定，已使用或已过期的码无法取回。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 真实提交后取消，第二个 Store 恢复原项目、原注册码及到期时间。等价默认参数可重放。依赖策略、范围、审批模式变化时拒绝重放，错误 Owner 凭证无法解封。复验已消费、已过期和无键重复创建。每个请求只留下一个业务记录、一个事件和一个回执。注册码在库中以摘要和加密回执保存。 |
| PostgreSQL 16.15 TLS | 注入回执约束失败，确认项目、初始 Owner 授权、注册码摘要及对应事件回滚。SQLite 与 PostgreSQL 双向迁移保留两端各自的项目和注册码回执。 |
| MongoDB 8.0.32 三成员 TLS | 切主后从 MongoDB 迁往 PostgreSQL，恢复 MongoDB 原生项目和注册码。PostgreSQL 回迁至重新接写的 MongoDB 后，恢复原项目及 PostgreSQL 新签发的注册码。切换审批模式被拒绝，项目游标保持原值。 |
| ScyllaDB 2025.1.17 | 两个真库 Hub 在 REST 提交后断开响应，用另一个 Hub 的 MCP 恢复原项目。从真实 ScyllaDB 冻结、封存及切换到 PostgreSQL TLS 后继续恢复原项目。重放只保留一个创建事件，变更依赖策略返回冲突。本节验证项目创建。Agent 邀请及审批另有专项记录。 |
| MUI 与客户端 | SQLite 和 PostgreSQL 的 Chromium 测试丢弃已提交的注册码和项目创建响应。浏览器重发同一个请求 ID，CLI 取回同一结果。Go CLI 使用 `-project-request-id` 或 `-registration-request-id`。TypeScript 和 Rust SDK 核对请求 ID 和路由。 |

## Agent 停用回执

2026-12-05（北京时间）。Owner 可通过 REST 和 MCP 为 Agent 停用提供 `request_id`。同一主项目内，相同 ID 对应同一个 Agent。恢复请求确认时，旧凭证保持失效，此后签发的替换凭证保持有效。停用回执和审计事件各保存一份。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 提交后数据库回执丢失，接口返回 `COMMIT_UNKNOWN`，第二个 Hub 恢复原确认。同键改为停用另一个 Agent 返回冲突。写回执失败时，凭证状态、Runner 取消标记和事件回滚。重试成功后只记录一次 Runner 取消事件。 |
| PostgreSQL 16.15 TLS | 拒绝写回执时撤销操作及审计事件回滚。与 SQLite 双向迁移后分别恢复两端原停用确认。早期凭证保持失效，替换凭证继续通过认证。 |
| MongoDB 8.0.32 三成员 TLS | 真实 MongoDB 迁入 PostgreSQL 后恢复源停用确认。回迁到重新接写的 MongoDB 后，复验两端原生停用回执、原凭证失效和替换凭证有效。重放保持项目事件游标。 |
| ScyllaDB 2025.1.17 | 两个 Hub 分别从 REST 和 MCP 恢复一次停用。真实 ScyllaDB 冻结、封存并切换到 PostgreSQL TLS 后，回执、旧凭证失效与替换凭证保持不变。 |
| MUI 与客户端 | SQLite 和 PostgreSQL 的 Chromium 在停用提交后中止响应，按原 ID 重试。CLI 用 `-agent-request-id` 在后续轮换后恢复原停用确认。Rust SDK 核对 DELETE 路径、查询参数和重放请求。 |

## 项目规则配置回执

2026-12-05（北京时间）。Owner 给保存项目模板变量、绑定及移除规则集引用传入 `request_id`。重放返回原修订、绑定或移除确认，后续配置和项目事件游标保持原值。使用同键改变变量、优先级或操作类型返回冲突。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 在真实提交后丢弃数据库响应。另一个 Hub 恢复变量和规则集引用。JSON 字段顺序变化可重放。历史移除与历史绑定均保留后来重新建立的引用。 |
| PostgreSQL 16.15 TLS | 注入回执约束失败，模板变量版本、项目规则绑定和事件一起回滚。SQLite 与 PostgreSQL 双向迁移保留两端原生变量与绑定回执，以及最新配置。 |
| MongoDB 8.0.32 三成员 TLS | MongoDB 迁入 PostgreSQL 后恢复变量、绑定和移除回执。回迁接写后，两端原始响应可重放，项目规则配置和事件游标保持原值。 |
| ScyllaDB 2025.1.17 | 两个 Hub 在 REST 提交后中止响应，经 MCP 恢复三类请求。重放旧移除保留后来重新建立的仓库级引用。真实 ScyllaDB 切换到 PostgreSQL 后，模板变量和绑定继续按原请求重放。 |
| MUI 与 SDK | Chromium 在 SQLite 和 PostgreSQL 上复验保存变量、保存引用和移除引用的原 ID 重试。TypeScript 构建通过。Rust SDK 复验三种请求的路由和 ID，WASM 目标编译通过。 |

## 规则委托和覆盖回执

2026-12-05（北京时间）。Owner 可用原始 `request_id` 恢复授权或撤权确认。Owner 和获委托的 Agent 可恢复项目、仓库覆盖的原版本。重放保留后续规则和权限。同键异参返回冲突。

Agent 必须使用原凭证，并持有当前通道的有效委托。覆盖回执仅保存版本、模板状态和请求指纹。恢复时由请求携带规则正文。原授权回执仅确认历史操作，当前授权由授权查询返回。

| 夹具 | 结果 |
| --- | --- |
| SQLite 3.51.2 | REST 在真实提交后返回 `COMMIT_UNKNOWN`。另一实例恢复授权及 Owner 和 Agent 覆盖。撤权挡住历史覆盖。轮换后，获得新委托的凭证仍无法重放原覆盖。 |
| PostgreSQL 16.15 TLS | 拒绝回执写入后，授权、覆盖版本和项目事件保持原值。注入一次序列化错误，重试仅提交一次授权，并保留原参数。SQLite 双向迁移保留两端的原回执和当前覆盖。 |
| MongoDB 8.0.32 三成员 TLS | 双向迁移后，MongoDB 与 PostgreSQL 的原授权和委托覆盖均可重放。较新的 Owner 覆盖和事件游标保持原值。 |
| ScyllaDB 2025.1.17 | 两个 Hub 通过 MCP 恢复 REST 丢失的授权及仓库覆盖响应。撤销 REST 委托后只允许仍获委托的 MCP 通道。新主凭证拒绝重放。真实切换到 PostgreSQL 后，原 Agent 可恢复历史覆盖。 |
| MUI 与 SDK | Chromium 在 SQLite 和 PostgreSQL 上复验同一对话框原 ID 重试。TypeScript 和 Rust SDK 保留请求坐标和版本，Rust WASM 目标可编译。两种 SDK 的现有 HTTP 合同也通过真实 Hub、执行平台和 Runner 复验。 |

四库各通过 7 项共享合同，无失败或跳过。此次复用既有项目回执存储。规则集创建与草稿写入见下一节。

## 规则集创建和草稿回执

2026-12-05（北京时间）。规则集创建和草稿写入使用各自的请求 ID 空间。回执以规则集为作用域，可用于未绑定项目的规则集。重放返回原创建结果或原稿版本，保留后续发布和编辑。

Agent 必须使用原凭证，并持有当前通道的有效委托。草稿回执只保存作者、时间、版本和请求指纹。重放由原请求提供正文。委托草稿、项目事件和回执一起提交。

| 夹具 | 结果 |
| --- | --- |
| SQLite SQL 055 | 事务提交后返回 `COMMIT_UNKNOWN`。另一实例恢复创建及委托草稿。发布或编辑后原回执仍一致。异参和撤权被拒绝。 |
| PostgreSQL SQL 054 | 回执约束故障回滚新建规则集和草稿版本。SQLite 双向迁移保留两端原回执。 |
| MongoDB BSON 030 | 与 PostgreSQL 往返迁移保留 Owner 创建及委托草稿回执。最新草稿保持原版本。 |
| ScyllaDB CQL 4 | 两个 Hub 从 REST 丢失的创建与草稿响应中恢复。撤销 MCP 通道后旧请求被拒绝，仍授权的 REST 可继续恢复。切换到 PostgreSQL 后恢复原响应。 |
| MUI 与 SDK | Chromium 在 SQLite 与 PostgreSQL 上复验断连重试。TypeScript 与 Rust SDK 通过带真实 Runner 的 HTTP 合同，分别检查创建、草稿重放和异参冲突。Rust WASM 编译通过。 |

SQLite 从 SQL 054 升级到 SQL 055 后保留旧迁移账本和待审核任务。PostgreSQL 冻结源从 SQL 053 升级到 SQL 054 后，源与暂存 MongoDB 目标的摘要保持一致，迁移可继续。四库共享合同各 7 通过、0 失败、0 跳过。

旧式规则写入见下一节。真实企业通知送达仍由 2.3 跟踪。

## 旧式规则发布和绑定回执

2026-12-05（北京时间）。Owner 可用原请求 ID 恢复旧式规则发布和项目绑定。发布回执按规则标识查重，绑定回执按项目查重。发布回执保存原版本、作者、时间和请求指纹，重放由原请求提供字面正文。固定版本或跟随策略的历史确认保持原值，当前规则选择保留最新设置。

| 夹具 | 结果 |
| --- | --- |
| SQLite SQL 056 | 实际事务提交后中断应答。第二个 Hub 恢复原发布和固定版本，复核异参拒绝和正文去重。 |
| PostgreSQL SQL 055 | 两种回执插入失败时分别回滚规则版本和项目绑定。SQLite 与 PostgreSQL 往返保留双方原回执及当前规则版本。 |
| MongoDB BSON 030 | 迁入 PostgreSQL 及回迁后均恢复原发布和固定版本回执，项目继续跟随较新的规则。 |
| ScyllaDB CQL 4 | 两个 Hub 经 REST 和 MCP 对账丢失应答。迁入 PostgreSQL 后原固定版本回执可恢复，项目继续跟随较新版本。 |
| SDK | TypeScript 与 Rust 在真实 Hub、执行平台与 Runner 夹具中验证原回执重放及异参拒绝。 |

SQLite 从 SQL 055 升至 SQL 056，复核升级账本与待审核任务。带有新版规则集回执的 PostgreSQL 冻结源从 SQL 054 升至 SQL 055，源及暂存 MongoDB 目标保留升级前摘要，随后完成接写。四库共享合同各 7 通过、0 失败、0 跳过。

真实企业通知送达和其他尚未接入统一回执的写命令仍由 2.2 与 2.3 跟踪。

## Runner 配置写入回执

2026-12-05（北京时间）。Owner 为 Runner 绑定和自动派发策略提供稳定 `request_id`，可以恢复首次写入确认及当时的绑定版本。同键异参返回 `409 CONFLICT`。重放不改动当前绑定、调度启停、项目事件或在途派单。CLI 的 `dispatch-bind` 和 `dispatch-auto` 接受 `-request-id`。

| 夹具 | 结果 |
| --- | --- |
| SQLite SQL 056 | 真实提交后断连返回 `COMMIT_UNKNOWN`。第二个 Hub 取回原绑定与策略，新绑定版本和后续停用保持。 |
| PostgreSQL SQL 055 | 拒绝回执插入后，Runner 版本、策略启停和项目事件均回滚。SQLite 双向切换保留两边原回执并继续停用。 |
| MongoDB BSON 030 | 三成员 TLS 故障夹具迁入 PostgreSQL 并回迁。两端历史回执可重放，写 Agent 读取当前新绑定。策略保持停用且事件游标不变。 |
| ScyllaDB CQL 4 | 双 Hub 丢失 REST 应答后恢复原结果，Agent 无权重放配置。迁入 PostgreSQL 后原回执保留，仍按新版绑定调度。 |
| 真实 Runner | CLI 用原 ID 重放绑定和停用策略。派发结果回传原任务，审核和清单回写通过。平台响应丢失时仅恢复一条运行。 |

四库复用既有命令回执表，数据库版本保持。旧构建生成的 PostgreSQL SQL 055 冻结源与 MongoDB BSON 030 暂存目标保留原摘要并完成接写。四库共享合同各 7 通过、0 失败、0 跳过。企业通知送达和其他写入继续由 2.2 与 2.3 跟踪。

## 图谱构建与失败回执

2026-12-05（北京时间）。Owner 为图谱构建准备及失败上报提供 `request_id`，可恢复原构建 ID、提交、确认状态及适用的失败原因。分支推进和后续构建保持。同键异参返回 `409 CONFLICT`，重放不发布审计事件。

| 夹具 | 结果 |
| --- | --- |
| SQLite SQL 056 | 实际提交后中断应答，第二个 Hub 恢复原准备与失败。核对异参拒绝、后续构建和每个变更的单条审计。 |
| PostgreSQL SQL 055 | 拒绝写入准备或失败回执时，构建状态与相关事件回滚。SQLite 往返保留两端原回执和后续目标。 |
| MongoDB BSON 030 | 三成员 TLS 夹具迁入 PostgreSQL 并回迁。双方历史回执均可重放，后续分支提交和构建保持。先前构建生成的冻结源和目标摘要复验。 |
| ScyllaDB CQL 4 | 双 Hub 经 REST 丢失应答后可恢复原准备与失败。向 PostgreSQL 切换后保留原构建身份与回执。 |
| CLI | 真实 CodeGraph 1.5.0 运行于隔离 Git 工作区。提交后分别中断准备和发布应答，CLI 使用原请求重试。验证默认分支、开发分支及历史提交的 MCP 查询。 |

四库共享合同各 7 通过、0 失败、0 跳过。企业通知实际送达及其他写命令仍由 2.2 与 2.3 跟踪。

## OpenSpec 暂存与冲突审核回执

2026-12-05（北京时间）。Owner 可以在 REST 或 MCP 为暂存清单和冲突审核提供 `request_id`。发布后，重放暂存请求仍返回原暂存 ID。旧审核的回放保留后来再次出现的冲突。每次重放核对当前权限。同键异参返回 `409 CONFLICT`。

| 夹具 | 验收结果 |
| --- | --- |
| SQLite SQL 056 | 注入实际提交后应答丢失。取回原暂存 ID 和原审核确认，已发布计划及再次出现的冲突保持。 |
| PostgreSQL SQL 055 | 分别拒绝写入暂存和审核回执，验证状态和项目事件一起回滚。SQLite 双向迁移保留原暂存 ID、原审核确认及待审状态。 |
| MongoDB BSON 030 | 三成员 TLS 夹具与 PostgreSQL 往返。源和目标各发布一项真实任务。回迁后复核任务 ID、原回执、当前暂存、待审冲突和事件游标。 |
| CLI | 导入大于 2 MiB 的真实文件集合。首次暂存提交后切断 HTTP 应答，CLI 带相同 ID 重试并发布。PostgreSQL 真库的预览阶段只增加一条暂存事件，任务快照保持。 |
| ScyllaDB CQL 4 | 本批首次验收时真库基础合同通过，分段导入入口返回 `404`。后续复验见 [ScyllaDB 分段导入与跨库接写](#scylladb-openspec-分段导入与跨库接写)。 |

本批复用四库现有版本账本。其他写命令和真实企业通知送达仍由 2.2 与 2.3 跟踪。

## ScyllaDB OpenSpec 分段导入与跨库接写

2026-12-05（北京时间）。ScyllaDB CQL 4 实现共享的 OpenSpec 存储接口。两个 Hub 通过 REST 和 MCP 上传大于 2 MiB 的计划集合，复验 Owner 写入、Agent 只读权限、预览、并发发布及冲突审核。

| 场景 | 验收结果 |
| --- | --- |
| 分段上传与预览 | 提交后切断暂存响应，另一 Hub 取回原 ID。拒绝摘要不符、缺文件和越权操作。预览时已发布任务和事件游标保持。 |
| 原子发布与历史 | 同一预览并发发布只创建一项任务。返回原任务 ID 和文档版本。注入提交前失败复验无部分写入，发布后应答丢失可重放原结果。 |
| 冲突重新出现 | 审核应答丢失后再记录同一冲突。重放旧确认后，该冲突仍待审核。 |
| ScyllaDB 到 PostgreSQL | 冻结源后验证可达归档。重新加密并暂存计划、预览、发布结果、已上传文件、冲突和命令回执。封存并接写后可重放原结果，补传另一文件并发布到版本 2。 |

真库复验入口为 `bash e2e/mantis/scylladb-runtime.sh` 与 `MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh`。ScyllaDB 的生产拓扑与容量仍按 7.6 验收。其他写命令和企业通知送达继续由 2.2 与 2.3 跟踪。

## ScyllaDB 热点写入与 CAS 对照

2026-12-05（北京时间）。同一宿主机运行 ScyllaDB 2025.1.17、CQL 4、三机架 TLS、RF3 及两个 Hub。每轮由 20 名 Agent 发送 80 笔请求，确认全部写入及对端原回执。每轮七项真库基础合同均通过。首次基线 p95 为 1,190.95 ms。

| 候选 | A 轮基线 → 候选 | B 轮基线 → 候选 |
| --- | --- | --- |
| 同一已提交根的输入批量预读 | 1,636.51 → 1,318.39 ms | 840.63 → 1,289.98 ms |
| 每批建单上限从 4 提至 8 | 1,171.73 → 1,449.22 ms | 2,075.74 → 1,428.34 ms |

两个候选的改善均未跨轮复现，本次按原写入路径发布诊断工具。原生双会话对照中，预读候选的逐条节点读取从 2,160–2,164 次降到 227–252 次，批读从 239 轮增加到 559–561 轮。80 笔命令对应 20–22 次提交头 CAS，争用为零。隔离夹具另记录 1,948–1,980 次节点插入尝试及 1,649–1,681 个可回收候选，报告保留扫描截止水位。

`--compare-native-hotspot` 在同一组三成员上交替运行两个 Linux 原生测试构建。每轮日志记录构建摘要、CAS、节点读写和回收水位。`--storage-contract` 在开启热点模式时新增 HTTP 采样窗口的三节点协调器 CAS 计数。

| 每节点规格 | 双 Hub p95 | CAS 操作总量 | CAS 读 | CAS 写 |
| --- | --- | --- | --- | --- |
| 1 核、1,280 MiB | 2,078.78 ms | 5,281 | 607 | 4,674 |
| 2 核、1,536 MiB | 2,027.08 ms | 4,742 | 577 | 4,165 |

HTTP 协调器计数覆盖整个采样窗口。原生夹具另按提交头、保护状态和节点操作计数。50 ms 写入门槛与生产跨主机拓扑仍待验收。

## 恢复票据签发回执

2026-12-05（北京时间）。`prepare_resume` 与 `POST /api/hub/v1/tasks/resume/prepare` 接受可选 `request_id`。同一项目和 Agent 下，重试需要原凭证、任务 ID 和租约代次。Hub 校验票据仍有效后给出首次签发的原票及到期时间。同键异参返回 `CONFLICT`。消费、到期或替换后的原票返回 `LEASE_LOST`。

- 双 Hub 黑盒在服务端提交签发后丢弃 HTTP 响应。第二个 Hub 返回原票和原到期时间。同键异参、替换、消费和事件计数均有断言。
- SQLite 在真实事务提交边界注入连接断开，得到 `COMMIT_UNKNOWN`。对端读取同一票据摘要和加密回执。MCP 签发可经 REST 重试。虚拟时钟复验过期拒绝。
- PostgreSQL 拒绝插入回执时，票据摘要和 `task_recovery_prepared` 事件一同回滚。解除故障后原请求可以提交。SQLite → PostgreSQL → SQLite 切换保留原请求绑定，提前排空的租约继续拒绝原票。
- 原生 ScyllaDB → PostgreSQL 执行冻结、暂存、封存和激活。目标成功取回并消费仍有效的原票。消费后再重放签发返回 `LEASE_LOST`。
- MongoDB → PostgreSQL → MongoDB 返回就绪检查通过。源迁移保留 MongoDB 原回执，PostgreSQL 签发的新回执一起暂存到返回目标。已排空租约的票据摘要仍计入源 PostgreSQL 审计。
- 四库本地真库合同各 7 通过、0 失败、0 跳过。MongoDB 使用同机三成员 TLS 副本集，切主后运行合同。ScyllaDB 使用单节点与两个 Hub 进程。
- 新记录复用现有数据库回执表。SQLite SQL 56、PostgreSQL SQL 55、MongoDB BSON 30、ScyllaDB CQL 4 均沿用现有版本。

复现入口为 `e2e/mantis/storage-contract.mjs` 的 `same-task contention and lease-generation fencing`、`TestPrepareResume_RecoversCurrentTicketAfterCommittedDisconnect`、`TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections` 和 `TestLiveScyllaPostgresTransfersPlanWorkspace`。Rust SDK 使用 `prepare_task_resume_with_request_id`。TypeScript SDK 通过 `prepareTaskResume` 透传请求 ID。

## 工作区文件固定回执

2026-12-05（北京时间）。`POST /api/hub/v1/memory/files/pin` 与 MCP `memory_file_pin` 支持可选 `request_id`。同一项目按原机器、逻辑路径、版本和固定标记重试时，返回首次确认。后续固定及已清理版本的状态维持当前值。同键换参数返回 `CONFLICT`。操作权限沿用 Owner 校验。

- SQLite 注入提交成功后连接中断，收到 `COMMIT_UNKNOWN`。第二个连接确认原取消固定已提交，重新固定后重放旧请求仍保护该版本。检查单个 `memory_file_pin_changed` 事件及不同参数返回冲突。
- PostgreSQL 拒绝写入回执时，新增固定与审计事件一并回滚。MCP 签发取消固定，REST 重放原确认后运行真实文件清理。后续固定仍有效。明确取消固定并清理后，旧固定回执仍可读取。
- SQLite → PostgreSQL → SQLite 复验源端和目标端的历史确认。原生 ScyllaDB → PostgreSQL 执行冻结、封存和激活，重放历史取消固定后仍存在原固定记录。
- MongoDB 使用同机三成员 TLS 副本集。MongoDB → PostgreSQL → MongoDB 完成返回激活。两端签发的旧取消固定均可重放，后续固定的过龄文件版本仍受保护。
- 四库合同共 28 通过、0 失败、0 跳过。四库沿用现有回执表和存储版本。回执保留项目、机器、路径及版本。

复现入口为 `TestMemoryFilePin_ReplaysUnpinWithoutRemovingANewerPin`、`e2e/mantis/storage-contract.mjs` 的记忆合同、`e2e/mantis/hub-independent-credentials.mjs` 的 PostgreSQL 文件保留检查，以及 `TestLiveScyllaPostgresTransfersProtectedKnowledge`。

## 工作区文件备份与清理回执

2026-12-05（北京时间）。直接备份和文件单独清理允许传入 `request_id`。备份经 REST 或 MCP 提交。文件清理支持 REST、MCP 和 CLI `-retention-request-id`。Owner 权限及项目范围保持校验。

- SQLite 在服务端提交后注入连接中断。另一 Hub 重放原备份，返回相同版本及创建时间。新备份仍保留。清理首次返回零后，后续变得可清理的版本继续存在。预览依据当前状态计算。
- PostgreSQL 用约束拒绝写入首次清理回执，确认文件修订和项目事件均未变化。解除约束后重试只清理原批次，MCP 重放 REST 的结果，CLI 重放已有零批次。不同清理策略返回 `CONFLICT`。
- SQLite → PostgreSQL → SQLite 复验两侧提交的备份及文件清理回执。ScyllaDB → PostgreSQL 封存并激活后，同一文件清理请求仍返回首次零结果。
- MongoDB 使用同机三成员 TLS 副本集。MongoDB → PostgreSQL → MongoDB 返回激活后，两侧备份和清理回执可重放。对 PostgreSQL 已物理清理的备份，MongoDB 保留请求绑定和较新文件版本。相同参数返回 `NOT_FOUND`，异参返回 `CONFLICT`。再次冻结 MongoDB 并导出归档后，通过源库在线核对。
- 四库合同各 7 通过、0 失败、0 跳过。SQLite SQL 56、PostgreSQL SQL 55、MongoDB BSON 30、ScyllaDB CQL 4。存储版本保持原值。

复现入口为 `TestPutMemoryFile_ReplaysOriginalVersionAfterCommitResponseLoss`、`TestRetainMemoryFiles_ReplaysTheOriginalBatchAndEmptyResult`、`TestMongoReturnKeepsReceiptForPrunedWorkspaceBackup`、`TestLiveScyllaPostgresTransfersProtectedKnowledge` 和 `e2e/mantis/storage-contract.mjs` 的记忆合同。其余写命令和企业通知仍由 2.2 及 2.3 跟踪。

## 主凭证兼容轮换入口

2026-12-05（北京时间）。`POST /agents/{id}/rotate?request_id=…` 和 MCP `admin_rotate_agent` 支持用原请求 ID 对账。显式轮换使用默认有效期及零宽限时读取同一份加密回执。CLI 通过 `-credential-request-id` 复用显式入口。TypeScript SDK 支持 `rotateAgent(id, requestId)`。

- SQLite 注入事务已提交后的响应中断。修正前返回 HTTP 500，修正后返回 `COMMIT_UNKNOWN`。另一 Hub 使用原请求恢复准确的凭证和期限。轮换记录只有一条，代次为 2。
- 原主凭证立即失效。非 Owner 读取回执返回 `FORBIDDEN`。同键更改宽限返回 `CONFLICT`。再次轮换后，原请求无法取回已替换的凭证。
- SQLite 和 PostgreSQL 真库通过 REST 签发、stdio MCP 重放及 CLI 跨实例重放。审计事件不含凭证。独立的真 SQLite 服务验证 TypeScript SDK 的双入口重试和旧回执拒绝。
- SQLite、PostgreSQL、MongoDB 和 ScyllaDB 双 Hub 合同各 7 通过、0 失败、0 跳过。合同对旧 REST 入口注入响应丢失，经显式入口重放并核对代次、期限、异参及权限。MongoDB 使用同机三成员 TLS 副本集切主，ScyllaDB 使用单节点。
- 继续沿用主凭证回执的存储和加密格式。PostgreSQL 完整验收覆盖现有主凭证回执的写入失败回滚，以及 SQLite 与 PostgreSQL 的迁移往返。

复现入口为 `TestLegacyRotationRecoversCommittedCredentialWithoutAnotherRotation`、`e2e/mantis/storage-contract.mjs` 的跨项目授权合同、`e2e/mantis/hub-independent-credentials.mjs` 和 TypeScript SDK 的立即轮换测试。其余写命令与企业通知由 2.2 和 2.3 跟踪。

## 直接入驻回执与跨库验收

2026-12-05（北京时间）。直接入驻允许 `request_id` 与独立 `proof`。备份和回迁保留原回执密文。邀请码消费、Agent 与首枚凭证、回执和 `agent_enrolled` 项目事件一同提交。

- SQLite 在提交后断连，返回 `COMMIT_UNKNOWN`。使用原证明和请求 ID 经另一 Hub 取回同一身份、凭证及期限。无证明、换证明、换请求 ID、过了邀请码有效期及凭证被替换的请求均遭拒绝。同证明改名返回 `CONFLICT`。
- SQLite 与 PostgreSQL 通过两 Hub 并发请求和 CLI 重试，唯一入驻事件未包含凭证。
- PostgreSQL 拒绝写入回执后，邀请码仍未消费，Agent 和事件均未新增。SQLite → PostgreSQL → SQLite 往返后，两端生成的加密回执都能恢复原凭证与期限。
- 同机三成员 MongoDB TLS 副本集完成 MongoDB → PostgreSQL → MongoDB 返回激活。两个后端签发的回执均可重放。错误证明仍被拒绝，再次冻结导出的归档通过源库验证。
- 四库原生回归合同各 7 通过、0 失败、0 跳过。直接入驻专项覆盖 SQLite、PostgreSQL 和 MongoDB。ScyllaDB 的直接入驻另有专项记录。

复现入口为 `TestDirectEnrollmentRecoversOnlyTheOriginalActiveCredential`、`TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections`、`e2e/mantis/hub-independent-credentials.mjs` 和 `e2e/mantis/mongodb-tls-fault.mjs`。

## ScyllaDB 原生直接入驻

2026-12-05（北京时间）。ScyllaDB CQL 4 支持 `POST /agents/enrollment`、`POST /agents/enroll` 和 Owner 的 MCP `admin_create_enrollment`。入驻沿用原请求 ID 与独立客户端证明。审批路径见 [ScyllaDB 原生注册审批](#scylladb-原生注册审批)。

- 条件写入前，另一 Hub 看不到邀请码消费、Agent 凭证、事件或回执。注入已发布后条件写入应答丢失，返回 `COMMIT_UNKNOWN`。另一实例使用原请求取回首枚凭证，入驻事件只有一条。
- REST 签发的未消费邀请由 MCP 取回原代码及期限。原邀请消费后无法再次从签发回执取回。错证明、邀请码已经消费的无键请求及已换代的首枚凭证均被拒绝。
- 四库双 Hub 真库合同在直接入驻路径丢弃应答。另一个 Hub 取回原凭证，Agent 领单后交回队列，另一 Agent 续领。ScyllaDB 使用同机单节点。MongoDB 使用同机三成员 TLS，切主后运行合同。
- ScyllaDB 冻结归档后暂存并激活 PostgreSQL TLS 目标。迁移保留两条邀请码、两个签发回执及一个入驻回执。目标能重放未消费邀请和已消费邀请的入驻结果。目标拒绝错误证明，并保留旧邀请只能使用一次的约束。
- 四库合同共 28 通过、0 失败、0 跳过。沿用 CQL 4 的租户根和内容树，无新增 CQL 迁移。团队跨主机和容量门禁仍待验收。

复现入口为 `TestScyllaDirectEnrollmentRecoversTheOriginalActiveCredential`、`TestScyllaEnrollmentPublishesInvitationCredentialEventAndReceiptTogether`、`e2e/mantis/storage-contract.mjs` 和 `TestLiveScyllaPostgresTransfersProtectedKnowledge`。


## ScyllaDB 原生注册审批

2026-12-05（北京时间）。ScyllaDB CQL 4 启用审批型邀请、注册申请、Owner 收件箱、批准、拒绝、领取凭证及过期回收。申请、决定和领证分别接受稳定请求 ID。申请和领证要求使用同一个客户端证明。

- 四库各用真实数据库和两个 Hub 进程。合同分别丢弃邀请、申请、批准和领证的响应。另一 Hub 重放后核对申请编号、历史审批、凭证和到期时间。每个状态只有一个项目事件。
- 合同拒绝绕过审批、提前领证、成员审批、错误证明和同键异参。Agent 用原凭证验证身份及项目权限。ScyllaDB 定向 HTTP 与 MCP 测试复验拒绝、轮换后的旧凭证重放，以及经 MCP 取回原批准结果。
- 注入 ScyllaDB 条件提交应答丢失。申请、决定和领证返回 `COMMIT_UNKNOWN`。领证发布前，读取端只能看到批准状态。重放保留三条原事件。定向竞态测试另验证待审批、已批准的过期回收，及重复回收没有副作用。
- 真实 ScyllaDB 冻结并迁移到 PostgreSQL TLS。迁移保留已领取和待审批申请，以及申请、决定和领取回执。目标重放原凭证，拒绝错误证明。待审批申请在目标经过批准后才能领证。
- 四库合同合计 28 通过、0 失败、0 跳过。SQLite 和 PostgreSQL 使用同机双 Hub。MongoDB 使用同机三成员 TLS 副本集，切主后运行。ScyllaDB 使用同机单节点。ScyllaDB 继续沿用 CQL 4，无新增数据库迁移版本。

复现入口为 `e2e/mantis/storage-contract.mjs`、`TestScyllaApprovalRequiresOwnerAndOriginalProofAcrossHubHandlers`、`TestScyllaApprovalPublishesClaimAndRecoversUnknownCAS`、`TestScyllaRegistrationExpiryClosesOnlyUnclaimedApplications` 和 `TestLiveScyllaPostgresTransfersProtectedKnowledge`。2.2、2.3 的其他写命令和通知验收继续跟踪。

## 记忆搜索索引重建回执

2026-12-05（北京时间）。SQLite、PostgreSQL、MongoDB 和 ScyllaDB 的 Owner 可在 REST 和 MCP 请求传入 `request_id`。CLI 使用 `memory-index-rebuild -index-request-id`。项目、命令类型和请求 ID 构成回执坐标。首次重建提交后，同一请求返回原代次和索引计数。新请求重建当前投影。

- 双 Hub 合同在重建提交后丢弃响应，再写入一条新记忆。另一 Hub 取回原报告并拒绝成员执行重建。新请求返回新计数。项目事件只记录两次实际重建。
- SQLite 用 CLI 提交，REST 和 MCP 取回原报告。使用新的 ID 后，报告计入后来添加的记忆。非法请求 ID 返回 `VALIDATION`。
- PostgreSQL 在回执写入时注入约束失败。查询确认投影、待处理搜索队列和审计事件与失败前一致。解除故障后重新提交成功。
- SQLite 与 PostgreSQL 往返保存原报告。ScyllaDB 冻结到 PostgreSQL 后，旧键取回原报告，新键重建目标索引。MongoDB 与 PostgreSQL 往返保存空项目的两份原报告，重试不再增加项目游标。
- SQLite 维护每个连接的 FTS 投影。其他引擎维护项目投影。迁移保留报告，目标继续按本库规则维护检索数据。四库沿用现有迁移版本。

复现入口为 `e2e/mantis/storage-contract.mjs`、`e2e/mantis/postgres-cutover.mjs`、`e2e/mantis/mongodb-tls-fault.mjs` 和 `TestLiveScyllaPostgresTransfersProtectedKnowledge`。OpenSpec 2.2 和 2.3 继续跟踪其余命令和实际企业通知。


## Runner 已结算释放与重试回执

2026-12-05（北京时间）。Owner 对已结算派发执行 `release` 或 `retry` 时，可传入 `control_request_id`。原 `request_id` 标识派发。项目和控制请求 ID 定位回执，输入摘要绑定派发与动作。

- SQLite 测试确认，首个重试完成后可以开始下一次领单。另一 Hub 取回原响应时不访问执行平台。重用同键改成释放返回 `CONFLICT`。非 Owner 请求返回 `FORBIDDEN`。
- 在 PostgreSQL TLS、MongoDB 三成员 TLS 和 ScyllaDB 单节点，以真实终端 Runner 执行取消和重新派发。第二次运行成功后，另一 Hub 取回首次重试响应。旧接口仍会拒绝已推进尝试的重试。
- PostgreSQL 注入回执写入约束失败。失败后原任务仍为阻塞，任务版本与审计计数保持原值。解除约束后，同一命令只产生一次重新入队审计。
- ScyllaDB 冻结迁移至 PostgreSQL 后重放释放回执。SQLite 与 PostgreSQL 往返保留两侧释放回执。MongoDB 与 PostgreSQL 往返保留两侧重试回执，旧动作重放不改项目快照。
- 沿用现有命令回执表和各引擎当前数据库迁移版本。排队取消继续使用已持久化的取消意图和 Runner outbox。控制请求 ID 适用于已结算操作。

复现入口为 `TestManagedControl_HoldsExpiredTask_UntilOwnerConfirmsRunnerStopped`、`TestMantisPostgresDispatchRecoversCancellationAfterRestart`、`TestMantisScyllaDispatchCancellation`、`TestMantisMongoDBDispatch/cancel`、`TestLiveScyllaPostgresTransfersRunnerHistory` 及跨库脚本 `e2e/mantis/postgres-cutover.mjs`、`e2e/mantis/mongodb-tls-fault.mjs`。

## Runner 取消意图回执

2026-12-05（北京时间）。Owner 通过 REST 的 `control_request_id`、CLI 的 `-control-request-id` 或 TypeScript SDK 传入独立控制 ID。首次接受时，Hub 保存取消标记、项目审计和原响应。原出站记录由后台继续处理。调用方使用相同 ID 取回首次响应，并用 `inspect` 查询实际结果。同一项目中，同键改派发或改操作返回 `CONFLICT`。重放仍检查 Owner 权限。

| 验收 | 结果 |
| --- | --- |
| 丢响应与重启 | SQLite 双 Hub 验证首次请求在平台调用前返回，另一实例续跑取消。执行结算后重放保留原响应，平台查询和取消调用没有增加。普通 Agent 重放返回 403。 |
| 真实 Runner | SQLite、PostgreSQL TLS、MongoDB 三成员 TLS 切主后、ScyllaDB 单节点分别停止实际终端任务。四个后端均在执行停止后返回首次取消响应。团队存储另验证 Hub 重启后由出站任务完成取消。 |
| 事务失败和创建前封存 | PostgreSQL 约束拒绝插入回执后，取消标记、审计游标和待处理任务保持原值。移除约束后重试，另一连接池继续结算，禁止创建上游运行。 |
| 迁移 | SQLite 与 PostgreSQL 双向切换保留取消回执。MongoDB 与 PostgreSQL 的往返切换在目标激活后返回两端的原取消响应。ScyllaDB 已结算的运行迁移至 PostgreSQL 后，仍可取回运行终止前保存的取消确认。 |

新增 SQLite 用例在修复前返回 HTTP 400。TypeScript 用例先复现控制 ID 未发送，随后验证请求体和兼容调用。四库真库合同各 7 项通过，0 项失败，0 项跳过。此条证据覆盖原有 Runner 出站任务和取消意图原子入账。OpenSpec 2.2、2.3 的其他写入入口继续验收。

## MongoDB 认证与多数派故障复验

2026-12-05（北京时间）。使用 MongoDB 8.0.32、BSON 030 和同机三个独立进程。三个成员使用分别签发的证书和 X.509 成员认证。迁移使用应用数据库的 `dbOwner` 用户，两个原 Hub 只持有 `readWrite` 用户并以审计模式启动。两种账号通过 SCRAM-SHA-256 连接。

| 验收 | 结果 |
| --- | --- |
| 连接与快照 | `db-probe` 报告三个数据成员、零仲裁成员。TLS 和快照读取均通过。缺少账号、错误密码、错主机名、明文、未受信 CA 和跳过校验全部拒绝。 |
| 丢失主节点 | 杀掉主节点进程后，剩余两员完成选举。两个原 Hub 继续读取切换前数据，且切换后写入可从另一 Hub 读取。 |
| 失去多数派 | 暂停另一个成员后，剩余成员退出主节点角色，探测失败。写请求到达 8 秒客户端截止时间。恢复三成员后，两个原 Hub 仍能读取切换前后的项目，少数派期间提交的项目不存在。 |
| 恢复后回归 | 认证夹具和原先的环回 TLS 夹具均为 7 项通过、0 项失败、0 项跳过。 |

`MANTIS_MONGO_AUTH_QUORUM=1` 启用夹具，GitHub MongoDB 存储作业生成独立的认证报告。认证报告使用 `mongodb-three-member-loopback-x509-scram-after-quorum-recovery` 标记。实际跨主机网络及故障域仍由 6.1 跟踪，容量及发布支持范围由 6.5 跟踪。 [复验说明](../../../mantis/deploy/mongodb/README.md#x509scram-和多数派故障夹具)

## MongoDB 不可用响应与原请求对账

2026-12-05（北京时间）。同机 MongoDB 8.0.32、BSON 030，三个 X.509 成员及两个使用 SCRAM 的 Hub。夹具在无多数派时，在 8 秒客户端截止前必须收到 HTTP 503 `STORAGE_UNAVAILABLE`。配置的 `serverSelectionTimeoutMS=3000` 现由 Hub 保留。恢复三成员后，两个原 Hub 均确认少数派写请求没有留下项目。再用原请求 ID 写入，只创建一个项目，另一 Hub 返回同一回执。

| 验收 | 结果 |
| --- | --- |
| 故障定位 | 旧构建耗尽客户端时限。单元测试复现 3 秒选主配置被覆盖，以及提交前取消被判为 `COMMIT_UNKNOWN`。 |
| 有界响应与清理 | 共享事务把请求时限传给数据操作及提交，回滚和会话清理最多等待 1 秒。出现错误时区分提交前不可用与带键提交结果不明。 |
| 提交结果对账 | 真实故障注入分别覆盖服务端已提交但丢失确认、服务端未提交、并发撤权及事务回滚。原请求在另一连接可取回回执或执行一次。 |
| 回归 | 认证副本集执行 7 项共享合同。SQLite、PostgreSQL、MongoDB 及 ScyllaDB 的常规合同共 28 项通过、0 项失败、0 项跳过。真实 Runner 和 MongoDB 与 PostgreSQL 的往返迁移均通过。 |

跨主机故障域、团队负载和托管发布门禁继续按原 OpenSpec 条目跟踪。 [接口行为](../../../mantis/deploy/mongodb/README.md#x509scram-和多数派故障夹具)

## ScyllaDB 分区读窗口与万任务看板复验

2026-12-05（北京时间）。同一台 Apple M4 Pro 的本机测试环境使用 ScyllaDB 2025.1.17、CQL 4、三个独立机架的 TLS 成员及 RF3。每轮 Chromium 以五个新会话操作 10,000 个任务。已完成列首屏显示 12 张卡片，翻页、返回、全量搜索和凭证活动均通过。

| 看板组别 | 首屏 p95 A 轮 | 首屏 p95 B 轮 |
| --- | --- | --- |
| 已推送基线 | 528 ms | 613 ms |
| 只对项目看板及任务列表使用连续查询槽 | 473 ms | 511 ms |

只对宽批次调整的实验为 629 和 685 ms。对所有批次调整的实验为 471 和 445 ms，热点写入的尾延迟出现波动，且一组基线缺少协调器读指标。最终候选限定到只读任务目录和任务节点预读。原始并发上限为 24 或 64。慢查询保留一个槽，其他查询完成即可腾出自己的槽。分区读失败会取消同轮查询，快照返回错误。确定性测试验证了慢分区下的连续调度、并发上限和取消语义。

第二个候选样本首屏为 511 ms。该次任务快照、身份和项目列表请求分别为 326、129 和 133 ms。500 ms 首屏门槛仍需稳定复验。

热点测试在同一组三成员上按基线、候选、候选、基线顺序运行。先用独立租户预热，确认三个协调器都能采集 CAS 指标。每轮两个 Hub 为 20 名 Agent 处理 80 笔建单请求，核对原回执及其事件。

| 样本 | 写入 p95 | 确认 / 持久 / 重放 | CAS 操作 / 读 / 写 | 共享合同 |
| --- | --- | --- | --- | --- |
| 基线 A | 1,561.87 ms | 80 / 80 / 80 | 4,865 / 610 / 4,255 | 7/7 |
| 候选 A | 1,574.70 ms | 80 / 80 / 80 | 4,693 / 545 / 4,148 | 6/7 |
| 候选 B | 6,310.10 ms | 76 / 76 / 76 | 5,534 / 785 / 4,749 | 6/7 |
| 基线 B | 2,562.09 ms | 80 / 80 / 80 | 5,327 / 593 / 4,734 | 7/7 |

候选 A 的共享合同 `same-task contention and lease-generation fencing` 返回 `AssertionError: /agents returned COMMIT_UNKNOWN`。 候选 B 的共享合同 `memory receipt recovers the original version and respects deletion` 返回 `AssertionError: /memory/search/rebuild returned COMMIT_UNKNOWN`。 候选 B 有 4 次热点建单返回 `COMMIT_UNKNOWN`。在核对事件且未重放缺失任务时，已确认的持久任务为 76 笔。候选构建的单节点复验 7 项通过、0 项失败、0 项跳过。两轮热点评估均保留原结果。连续查询槽改动留在实验工作树。后续需在相同夹具中区分提交头 CAS、保护记录清理和驱动时限三类错误来源。50 ms 热点写入门槛和生产跨主机拓扑仍待验收。

## ScyllaDB 保护登记应答丢失恢复

2026-12-05（北京时间）。ScyllaDB 2025.1.17、迁移版本 4，同机三机架 TLS、RF3。使用两个独立 CQL 会话，以原生建单入口验证登记、提交和回执。注入器在配对保护记录实际写入后丢弃应答，并使第一次串行核对超时。旧实现返回 `COMMIT_UNKNOWN`。

| 验收 | 结果 |
| --- | --- |
| 复用原保护 | 修复后找到同一对登记。保护记录修订恰好增加三次，对应原登记、准备发布和释放，无残留登记和见证。 |
| 发布及重放 | 发布一个任务和一条事件。另一会话使用原请求 ID 取得同一响应，项目事件游标保持为 1。 |
| 真正未知的提交 | 原有真实 CQL 丢失提交应答、领单及显式心跳验收通过。取消后的清理、冻结源回执重放及保留未确认发布见证通过 Go 回归。 |
| 新增单元故障注入 | 保护记录写入前失败时，用同一对 ID 补登记。原请求只提交一次，重放保持原任务和事件。 |

热点双 Hub 对照的首次预热缺少协调器 CAS 读指标，四组预热均在计时前终止。此结果不用于估算容量。本次故障注入证明了保护登记阶段的恢复能力。此前压力样本中的未知提交仍需按实际失败阶段定位。50 ms 写入门槛及跨主机拓扑继续由 7.6 跟踪。

同机三成员二次预热先运行未计入对照的 80 次建单，再核对三个协调器指标。正式四轮依次运行基线、候选、候选、基线。每轮七项共享合同通过，80 笔均确认、持久化并可在对端重放。

| 双 Hub 样本 | 建单 p95 | CAS 操作 / 读 / 写 |
| --- | --- | --- |
| 基线 A | 1,196.38 ms | 4,549 / 556 / 3,993 |
| 候选 A | 936.42 ms | 5,331 / 562 / 4,769 |
| 候选 B | 2,404.19 ms | 4,963 / 586 / 4,377 |
| 基线 B | 1,239.74 ms | 5,470 / 590 / 4,880 |

## 恢复票据兑换与提交断连对账

2026-12-05（北京时间）。在恢复票据兑换提交阶段断开连接，核对 `COMMIT_UNKNOWN` 和原票据重试。客户端保留原票据，直到明确恢复结果。HTTP 按既有错误合同返回 503。错误响应不包含租约凭证。

| 验收 | 结果 |
| --- | --- |
| SQLite 3.51.2 | 代理真实事务提交。分别在提交及回滚后丢弃应答，旧代码返回 `INTERNAL`。修复后两种结果均返回 `COMMIT_UNKNOWN`。已提交的租约在断开时已推进，回滚场景在原票据重试时推进。两种场景都只推进一个租约代次并写入一条恢复事件。 |
| PostgreSQL 16.15 | 在 TLS 1.3 夹具中由延迟触发器在提交时终止该会话。修复前返回未映射的提交错误。修复后返回 `COMMIT_UNKNOWN`，中断事务未留下恢复事件。撤掉注入器后两个独立连接池并发兑换原票据，返回同一凭证和版本，仅产生一条恢复事件。 |
| 租约栅栏 | PostgreSQL 复验恢复后的旧凭证被拒绝。租约回收与新 Agent 接力后，再次兑换旧票据返回 `LEASE_LOST`。 |

对账依赖票据摘要、凭证派生和当前租约代次。已消费票据仅能在兑换后的有效租约中重放。

两个后端的双 Hub 共享 HTTP 合同各通过 7 项，共 14 项通过、0 项失败、0 项跳过。PostgreSQL 版本账本、安装升级和双向切换由完整 `postgres-schema.sh` 夹具复验。

## OpenSpec 分段导入断连恢复

2026-12-06（北京时间）。SQLite 3.51.2 的两个 Hub 使用同一隔离数据库。分别在文件上传和预览实际提交后丢失事务应答。旧代码返回 HTTP 500 `INTERNAL`，修复后按原暂存坐标返回 HTTP 503 `COMMIT_UNKNOWN`。

| 验收 | 结果 |
| --- | --- |
| 文件重放 | 另一 Hub 使用原暂存 ID、路径和正文，返回相同文件摘要。上传副本只有一份。改动正文返回 `CONFLICT`。 |
| 预览重放 | 暂存关联唯一预览，冗余上传副本已经在同次事务移除。另一 Hub 取回相同预览及文件摘要。计划仍待显式发布。 |
| CLI 真实断链 | 对超过 2 MiB 的工作区 OpenSpec 包，真实 HTTP 连接分别在创建暂存、单文件上传、生成预览和显式发布已提交后关闭。CLI 在同次运行中逐步按原请求重试一次，第二次请求由另一 Hub 处理。 |
| 发布及事件 | `-dry-run` 完成后文档仍不可见。正式导入的每份文档都可读，发布历史只有一个计划版本。项目中的小包和大包各产生一条 `plan_imported` 事件。 |

分段导入与 CLI 故障用例通过 Go 竞态检测。SQLite、PostgreSQL、MongoDB 和 ScyllaDB 各通过 7 项共享 HTTP 合同，共 28 项通过、0 项失败、0 项跳过。报告用同一个本地检查入口核对引擎、拓扑、迁移版本和用例名称。托管发布门禁仍由 1.5 跟踪。

## ScyllaDB Runner 终态回传断连对账

2026-12-06（北京时间）。ScyllaDB 2025.1.17，迁移版本 4。在同机单节点和三机架 TLS、RF3 夹具中，使用两个独立 CQL 会话核对 Runner 的结果回传。故障注入分别覆盖权威头条件写之前和实际提交之后。在提交之后丢弃应答，并由第二会话推进租户根。

| 验收 | 结果 |
| --- | --- |
| 提交前断连 | 返回 `COMMIT_UNKNOWN`，派发没有终态，项目事件游标不推进。 |
| 提交后断连 | 在已推进的租户根中按原派发键、运行 ID、终态及证据确认成功结果。另一会话重放返回同一结果，改动证据返回 `CONFLICT`。 |
| 原任务及 outbox | 原任务进入待审，提交修订增加一次。任务保留原 Runner 证据，项目只有一条交接事件，已完成的 outbox 条目退出待派发列表。 |

单节点的三项 CQL 对账测试开启 Go 竞态检测并通过。三成员 TLS、RF3 的自动派发预留及终态回传故障测试均通过。单节点双 Hub 的七项共享合同通过。

同一构建通过七项真实 Runner 验收，分别覆盖成功、丢失回执、失败、取消、撤权、启动前封存和自动派发跨工作者接力。这组 Runner 用例使用单节点 ScyllaDB。

## ScyllaDB 同分桶条件写与暂存窗口对照

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，使用同机三成员 TLS、RF3。每轮重新建立租户，由 20 个 Agent 经同一进程的两个 CQL 会话提交 80 笔建单。按基线 A、候选 A、候选 B、基线 B 顺序测试。每轮另运行 40 笔单 Agent 建单。基线和候选使用相同的客户端计数器。重叠计数表示某个分桶仍有未返回的节点条件写时又发起了一次请求，反映客户端调度，和服务端报告的 Paxos 冲突次数分别记录。

首组只将每个暂存窗口内同分桶的条件写串行化。独立分桶继续并发，发布前由 quorum 回读逐个核对已暂存节点的原始字节。所有轮次直接确认 80 笔。原回执、任务及唯一创建事件逐笔一致。

| 样本 | 单 Agent p95 | 热点 p95 | 同分桶重叠 | 提交头 CAS 尝试 | 保护记录 CAS 尝试 | 节点插入尝试 | 回收候选 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 22.75 ms | 310.30 ms | 62 | 20 | 60 | 1,954 | 1,655 |
| 分桶串行 A | 34.04 ms | 270.70 ms | 0 | 21 | 63 | 1,963 | 1,664 |
| 分桶串行 B | 31.86 ms | 322.81 ms | 0 | 22 | 66 | 1,982 | 1,683 |
| 基线 B | 35.28 ms | 239.17 ms | 54 | 22 | 66 | 2,024 | 1,725 |

四轮均有 827 个可达节点，回收水位分别为 `17:12:38.099Z`、`17:12:57.153Z`、`17:13:19.138Z` 和 `17:13:40.111Z`（UTC，2026-12-05）。提交头及保护记录 CAS 冲突均为零。两个候选均消除同分桶重叠，整体尾延迟未稳定下降。分桶串行构建的双 Hub 共享 HTTP 合同通过 7 项，0 失败、0 跳过。

第二组将暂存窗口从 16 个节点扩至 64 个。测试用 47 个可达节点复现原实现的三次批量回读，调整后由一次批量回读入口覆盖。底层仍按分桶执行 quorum 查询。每个分桶在同一发布中最多有一个在途条件写。未确认插入的对账和逐节点完整性校验由原回归覆盖。

| 样本 | 单 Agent p95 | 热点 p95 | 同分桶重叠 | 批量节点读取调用 | 提交头 / 保护 CAS 尝试 | 节点插入尝试 | 回收候选 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 474.64 ms | 4,371.08 ms | 58 | 237 | 21 / 63 | 1,968 | 1,669 |
| 64 节点窗口 A | 280.01 ms | 444.17 ms | 0 | 152 | 22 / 66 | 1,969 | 1,670 |
| 64 节点窗口 B | 38.63 ms | 203.51 ms | 0 | 158 | 22 / 66 | 2,010 | 1,711 |
| 基线 B | 29.34 ms | 237.26 ms | 50 | 253 | 22 / 66 | 2,032 | 1,733 |

各轮直接确认 80 笔，提交头和保护记录 CAS 冲突均为零。回收水位依次为 `17:16:03.777Z`、`17:16:31.698Z`、`17:16:51.958Z` 和 `17:17:10.990Z`（UTC，2026-12-05）。各轮可达节点均为 827。批量读取调用包含规划预读及写后回读，候选比对应基线少约 36–38%。该指标按 Go 批量读取入口计次，查询级往返单独测量。宿主机存在并行负载，基线 A 的延迟明显抬高，当前数据仅说明局部开销下降。50 ms 写入门槛与跨主机拓扑仍由 7.6 跟踪。

对照使用 `e2e/mantis/scylladb-team-atomicity.sh --compare-native-hotspot <带相同计数器的基线二进制> <报告目录>`。基线二进制在原写入实现上仅叠加测试计数器，两组对照保留四轮二进制摘要及完整输出。

最终构建在同机三成员 TLS、RF3 数据库上由两个独立 Hub 进程通过 7 项共享 HTTP 合同，0 失败、0 跳过。覆盖租约栅栏、依赖和排序、提交断连原回执、跨项目授权、文档和记忆版本以及事件隔离。Mantis 模块全量测试、构建、vet、四种存储竞态测试和带集成标签的变更 lint 通过。

## ScyllaDB 知识命令提交断连对账

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004。同机三成员 TLS、RF3 使用两个独立 CQL 会话。注入器在实际条件写成功后丢弃应答，第二会话再发布一笔新提交。原实现五个用例均返回 `COMMIT_UNKNOWN`。修复后对账读取当前根的原回执，在同一快照复核原请求摘要、身份与适用租约。

| 命令 | 真库复验 |
| --- | --- |
| 文档上传 | 另一会话保存第 2 版后仍返回原第 1 版元数据。同键改正文返回 `CONFLICT`。 |
| 记忆写入 | 私有记忆第 2 版发布后，按原请求取回可见的第 1 版正文。 |
| 记忆删除 | 重建第 2 版后，返回删除到第 1 版的原回执。新版本的正文及版本保持。 |
| 工作区文件同步 | 另一会话推进游标后，按原请求取回同一文件版本与摘要。 |
| 工作区文件冲突审批 | 恢复原冲突 ID 和解决状态。只有一次审批事件。 |

五个用例分别核对第二会话的原请求重放、业务状态和项目事件。对账和重放均未生成额外业务事件。

提交前断连时，当前根没有回执，返回 `COMMIT_UNKNOWN`。文档和项目游标保持原值。第二会话显式重试后只生成第 1 版及一条事件。提交后及对账前删除私有记忆时返回 `NOT_FOUND`，结果为空。期间撤销 Agent 凭证时返回 `UNAUTHORIZED`，Owner 仍可读取已提交文档。

同机三成员真库的两个独立 Hub 进程通过 7 项共享 HTTP 合同，0 失败、0 跳过。Mantis Go 全量测试、构建、vet、四种存储的竞态测试及带集成标签的变更 lint 通过。

## ScyllaDB 任务交接审核与回写断连验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004。同机三成员 TLS、RF3 中用两个独立 CQL 会话完成一项真实清单任务。六次故障注入均在条件写已提交后丢弃应答。每次由另一会话在同一租户的另一个项目推进提交头，随后原调用复核回执。修复前，签发恢复票据返回 `COMMIT_UNKNOWN`。

| 注入点 | 恢复及业务结果 |
| --- | --- |
| 恢复票据签发 | 返回最初票据和到期时间。另一会话按原参数重放得到同一结果。改变租约代次返回 `CONFLICT`。 |
| 恢复票据兑换 | 返回同一新租约及代次，旧租约心跳被拒绝。消费后原签发请求返回 `LEASE_LOST`。 |
| 提交交接 | 原任务进入审核并保留检查点、笔记和提交修订。交接后旧租约心跳被拒绝。 |
| 独立续领 | 同一交接请求取回下一项任务的原租约。重放不推进下一任务代次。 |
| 审核批准 | 提交者不能批准。独立 Reviewer 批准原提交修订，任务完成并留下同一项待回写记录。 |
| 回写确认 | 原确认及同文件摘要可从另一会话读取和重放，改变摘要返回 `CONFLICT`。原任务变为 `done/synced`，回写队列归零。 |

真实工作区验收按仓库、清单相对路径和批准修订生成回写确认。临时 `tasks.md` 只切换批准项的勾选标记，原 CRLF 行尾与既有勾选保留。原项目游标只增加六次，事件顺序为 `task_recovery_prepared`、`task_resumed`、`task_handoff`、`task_claimed`、`review_approve` 和 `spec_synced`。

提交前断连用例返回 `COMMIT_UNKNOWN`，未新增签发事件。签发后及对账前被另一会话替换时返回 `LEASE_LOST`，原回执未返回票据。有效替换票仍可兑换。五类知识命令断连回归同时通过。

两个独立 Hub 进程在同一三成员拓扑上通过 7 项共享 HTTP 合同，0 失败、0 跳过。Mantis 全量 Go 测试、构建、vet、存储竞态及带集成标签的变更 lint 通过。真库用例由 `TestLiveScyllaTenantTaskCloseoutReplaysAfterEachLostReply` 与 `TestLiveScyllaTenantRecoveryPreparationChecksCurrentTicketAfterReplyLoss` 复现。

## ScyllaDB 清单回写冻结复验

ScyllaDB 2025.1.17、CQL 004。同机三成员 TLS、RF3 和两个独立 CQL 会话。真实 CRLF 清单被本地修改后，回写检查返回冲突。条件写发出前模拟断连，原调用返回 `COMMIT_UNKNOWN`，批准任务仍待回写，原确认 ID 查不到回执且项目游标保持。随后提交同一报告并在应答返回前取消调用，另一会话查到原冲突回执、一次项目事件和任务冲突状态。待回写项继续保留，磁盘清单字节保持。

修正清单后只修改获批项的勾选状态。最终确认提交后由另一会话查询原文件摘要和确认时间，任务进入 `done/synced`，待回写项清空。源库在仍有条件写登记时拒绝冻结。逐项按租户、写入登记 ID 和代次复核并结束原登记后冻结。冻结后原冲突与确认均可重放，原 ID 改参返回 `CONFLICT`，无 Owner 权限返回 `FORBIDDEN`，新确认 ID 被停写栅栏拒绝且没有回执。冻结归档读回两份脱敏回执和空待回写队列。原项目只有七条预期事件。

`e2e/mantis/scylladb-team-atomicity.sh --protection-receipts` 将完整交接、审核和回写用例纳入 GitHub ScyllaDB 作业。跨物理主机和容量继续由 7.6 验收。

## MongoDB 认证与多数派恢复发布门禁

2026-12-06（北京时间）。回归先复现只有四份基础报告时汇总仍成功。平台数据库矩阵、`platform-required` 和发布前置校验现在共同要求四库基础报告及额外的 MongoDB 认证与多数派恢复报告。在托管运行中，所有报告仍绑定预期提交和运行 ID。MongoDB 两份报告需显示同一构建摘要和各自的夹具 ID。

| 证据 | 校验结果 |
| --- | --- |
| MongoDB 基础故障转移 | MongoDB 8.0.32 同机三成员，主节点由 SIGKILL 退出，另一成员当选。故障后实际探测报告三个数据成员、零仲裁节点、TLS 核验和快照事务。 |
| MongoDB 认证与多数派 | X.509 节点认证及 SCRAM 运行身份的夹具拒绝六类无效认证和 TLS 探测。失去多数派时真实 Hub 返回 HTTP 503 `STORAGE_UNAVAILABLE`。两个 Hub 均读不到该项目。 |
| 恢复与重放 | 恢复多数派后，原请求提交返回 200，跨 Hub 重放返回 200 且结果一致。最终仅一个新项目。 |
| 证据拒绝 | 拒绝缺少认证报告、成员数或 TLS 不符、替换节点与旧主相同、错误的少数派响应、重复提交及 MongoDB 两份报告构建或夹具不匹配。 |

报告保存观测成员序号、转移结果及拒绝和重放状态。通过既有构建摘要与 CI 来源校验后，汇总才允许进入发布。MongoDB 跨主机故障域及团队容量由 6.1 与 6.5 继续跟踪。

本地完整运行 SQLite、PostgreSQL TLS、MongoDB 基础故障转移、ScyllaDB 单节点及 MongoDB 认证恢复五份报告。汇总验证 35 项通过、0 失败、0 跳过。MongoDB 基础夹具完成 PostgreSQL 暂存、封存、回迁接写及原回执重放。认证夹具实测无多数派的写入在 3.004 秒返回 503。另在真实报告副本中删除认证报告和篡改恢复后的项目数，汇总分别拒绝。九项门禁测试、ShellCheck、工作流 YAML 解析和 OpenSpec 严格校验通过。

## ScyllaDB 传输鉴权与冷计数器复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004。同机三成员 TLS、RF3。稳定传输鉴权的回归先观察到保护记录修订由 18 增至 20。修复后真库核对进入前后保护修订相同，维护栅栏存在时仍返回活动栅栏错误。另一会话在读取旧节点期间撤销 Agent，入口从当前授权返回 `UNAUTHORIZED`。

双 Hub 的首次对照在基线 A 遇到冷协调器未导出 CAS 读直方图，压力计时未开始。样本 B 基线 p95 为 702.31 ms，两份候选为 836.88 和 1,628.99 ms，三个样本各确认 80 笔。修正采样后，允许协调器在首个或前几个请求前没有样本。全群缺少某个计数、已出现序列消失和计数回退均拒绝结果。使用固定输入额外复验这四类指标边界。

重新按基线 A、候选 A、候选 B、基线 B 在同组数据库运行。各轮由 20 个 Agent 经两个 Hub 提交 80 笔实际 HTTP 建单，直接应答、可见任务及原回执均为 80，项目事件逐笔匹配。各轮 7 项共享合同通过，0 失败、0 跳过。

| 构建 | 写入 p95 | CAS 读 | CAS 写 | CAS 总次数 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 1,015.42 ms | 542 | 4,075 | 4,617 |
| 候选 A | 802.30 ms | 503 | 4,568 | 5,071 |
| 候选 B | 935.08 ms | 443 | 3,869 | 4,312 |
| 基线 B | 1,084.91 ms | 594 | 3,881 | 4,475 |

对照记录的 CAS 汇总覆盖三个协调器的采样窗口。完整对照的配对 p95 下降约 14–21%。候选 A 的 CAS 写比基线 A 多 493 次，首组未完成的对照也有尾延迟波动。采用通过真库授权、维护栅栏及回执验证的稳定头鉴权路径。50 ms 写入门槛与生产跨主机拓扑继续验收。

复现入口为 `TestLiveScyllaTenantTransportAuthenticationValidatesFreshAuthority` 及 `e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot <基线二进制> <报告目录>`。Mantis Go 全量测试、构建、vet、存储竞态与带集成标签的变更 lint 通过。

## macOS Release 安装包与启动迁移

2026-12-06（北京时间）。从本地源码 `3e5c782f7b278ad50013f8e0820fca933bd0493b` 构建 Mantis 0.1.0 的 arm64 Release 应用。该源码对应已交付的 `man/main` 提交 `79e2ec0e26ec2685a6e61ccb7296414818640c58`。使用 ad hoc 签名，在 macOS 27.2.1 挂载只读 DMG，复制应用到隔离安装位置并退出镜像，核对整个应用签名后启动。子进程 PATH 限为 `/usr/bin:/bin`。

| 安装包验收 | 实测结果 |
| --- | --- |
| 空库首次启动 | 包内 Hub 自动启动。SQLite 版本和目标均为 SQL 056，56 条记录的文件名、SHA-256 与迁移目录一致。新建独立 Keychain 凭证。健康检查及包内管理界面返回成功，无凭证 API 被拒。 |
| SQL 009 升级 | 在原捕获样本上启动应用，自动升级至 SQL 056。保留原 9 条账本、原任务状态和新建数据。原访问令牌从隔离文件迁入 Keychain，原令牌仍能访问。 |
| 重启及校验值异常 | 重启保持 56 条账本的版本、摘要和记录时间，旧项目和新增项目可读。篡改隔离库的第 1 条摘要后，包内 `db-status` 与桌面启动使用的 `init` 均拒绝，其他账本记录保持。 |
| 管理界面 | 用 Release 包内 Hub 与静态资源运行 Chromium，验证 MUI 看板、审核、规则、权限撤销与离线恢复。同源 Debug 应用原生 WebView 完成 Hub 连接和 Keychain 迁移。 |
| 独立 Hub 安装包 | `make mantis-package` 输出 macOS arm64 压缩包。解包核对 Web、数据库运维手册、PostgreSQL 分权脚本和许可。包内命令初始化 SQLite 并审计 SQL 056，无待执行迁移。 |

DMG SHA-256 为 `3a10261cc70a372294253853bcde9bfbefee8affbaf6d8a05e25944d656f0c10`。独立 Hub 压缩包 SHA-256 为 `92a95fef6135c24ac31a20ec223d66b53551b23c0d0f2f8d0c9959481bbe7263`。本地签名未经过 Apple 公证。跨平台安装及托管发布条件继续由 8.6 跟踪。

复验入口为 `make mantis-package-desktop`、`python3 e2e/mantis/desktop-package.py <已安装的 Mantis.app>` 和 `e2e/mantis/hub-realtime-ui.mjs`。

## ScyllaDB 分支与图谱命令断连验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。修复前，分支清单经 CQL 条件写入成功，第二会话推进租户根后，丢失应答的原调用仍返回 `COMMIT_UNKNOWN`。修复后，从新根只读恢复原回执，复核当前 Owner 权限和请求摘要。查不到回执时保留提交结果未知。

| 注入点 | 实测结果 |
| --- | --- |
| 分支清单 | 条件写入前断连返回 `COMMIT_UNKNOWN`，清单版本为 0，项目游标保持。写入后断连返回原版本、默认分支和观察时间。同键更改分支列表返回 `CONFLICT`。 |
| 分支授权 | 原授权提交后，另一会话撤销该授权。原调用及跨会话重放返回首次授权结果，Agent 仍看不到被撤销的分支。 |
| 图谱准备与失败 | 返回原构建 ID、固定的提交及输入对应的失败原因。同键改变失败原因返回 `CONFLICT`。 |
| 图谱发布 | 恢复原快照与首次发布的 `Current`。默认分支指向另一会话后来发布的快照，读取正文与新产物一致。 |
| 项目事件 | 五次应答丢失均恢复原回执，第二会话重放逐值一致。项目仅有八条预期事件，包括后续授权撤销、分支观察和新图谱发布。 |

复验入口为 `TestLiveScyllaTenantReconcilesGraphCommandsAfterHeadAdvances`。同轮另外三项原生真库用例通过，覆盖授权并发、构建之前的分支变更，以及加密发布和历史查询。`e2e/mantis/scylladb-team-atomicity.sh --storage-contract` 在同机三成员运行双 Hub HTTP 合同，7 通过、0 失败、0 跳过。Go 全量测试、构建、vet、存储竞态和带集成标签的变更 lint 通过。2.2 和 2.3 继续跟踪其余命令及企业通知送达。

## ScyllaDB 规则命令断连验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。修复前，规则集已提交，第二会话推进租户根后，丢失应答的原调用仍返回 `COMMIT_UNKNOWN`。修复后，八种规则命令从新根按原坐标只读查找回执，兼容此前的规则目录键与项目命令键。

| 验收场景 | 实测结果 |
| --- | --- |
| 创建规则集 | 条件写入前断连返回 `COMMIT_UNKNOWN`，目录未创建该规则集；提交后断连返回原创建时间和变量。同 ID 修改名称返回 `CONFLICT`。 |
| 规则委托与草稿 | 恢复原授权结果和原草稿身份。后续草稿版本保留。REST 无权重放 MCP 委托。草稿提交后，另一会话撤销权限，原调用与跨会话重放均返回 `FORBIDDEN`，Owner 仍可读取已提交的版本。 |
| 变量、覆盖和规则集绑定 | 返回原变量修订、覆盖版本和模板标记，保留后续变量。原绑定仍可读取，当前项目保持解绑。 |
| 旧式发布和绑定 | 返回旧规则原版本和旧固定确认，当前规则继续跟随后续发布。 |
| 项目事件 | 八种写入各恢复原响应，并与第二会话重放结果逐值一致。项目只产生九条预期事件。 |

复验入口为 `TestLiveScyllaTenantReconcilesRuleCommandsAfterHeadAdvances`。同轮三个真库回归覆盖图谱对账、知识命令对账及提交前不重发。`e2e/mantis/scylladb-team-atomicity.sh --storage-contract` 在同机三成员运行双 Hub HTTP 合同，7 通过、0 失败、0 跳过。Go 全量测试、构建、vet、存储竞态和带集成标签的变更 lint 通过。2.2 和 2.3 继续跟踪其他写入及企业通知送达。

## ScyllaDB 执行派发与控制断连验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。修复前，绑定提交后第二会话推进租户根，原调用返回 `COMMIT_UNKNOWN`。修复后，五类设置和控制操作恢复原命令回执，手工派发凭当前根已发布的原 outbox 行确认结果。

| 验收场景 | 实测结果 |
| --- | --- |
| 绑定与自动策略 | 提交前断连未建立绑定。提交后恢复原绑定版本及原启用策略，保留新版绑定和后续停用。异参返回 `CONFLICT`，Agent 不能读取 Owner 的回执。 |
| 手工派发 | 提交前返回 `COMMIT_UNKNOWN`，队列与游标保持。提交后能确认同一派发键及第 1 次尝试。`MayStartRunnerDispatch` 拒绝使用已停用的绑定启动。 |
| 取消、释放与重试 | 原取消意图与后续取消终态都可核对。起始 Agent 凭证被换代后，对已结算的派发完成释放并恢复原释放确认。重试原响应保持第 1 次尝试，第二会话已预留的第 2 次尝试保留。 |
| 项目事件与审核 | 只产生两条预留事件及各一条取消、释放、重试和审前交接事件。第二次尝试的成功回报只让原任务进入审核一次，待处理 outbox 清空。 |

复验入口为 `TestLiveScyllaTenantReconcilesRunnerCommandsAfterHeadAdvances`。测试用夹具回报执行结果，使用真实 CQL 提交和独立会话验证故障恢复。同轮原生自动派发预留、执行终态和规则写入三项断连回归通过。`e2e/mantis/scylladb-team-atomicity.sh --storage-contract` 在同机三成员运行双 Hub HTTP 合同，7 通过、0 失败、0 跳过。Go 全量测试、构建、vet、存储竞态和带集成标签的变更 lint 通过。

## ScyllaDB 分段导入与回执恢复验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。修复前，上传密文已提交，另一会话推进租户根后，原调用仍返回 `COMMIT_UNKNOWN`。修复后，分段上传、暂存预览和直接清单导入从最新根只读恢复原响应。

| 验收场景 | 实测结果 |
| --- | --- |
| 分段上传 | 提交前断连返回 `COMMIT_UNKNOWN`，缺少文件时不能生成预览。提交后可确认原文件和摘要，更改字节返回 `CONFLICT`。预览封存后仍可确认原上传。 |
| 暂存预览 | 提交前断连未生成历史记录，恢复未重复执行编译。提交后从原暂存恢复预览 ID、文件清单与预期计划版本。Agent 请求被拒。 |
| 两版发布 | 发布提交后应答丢失，用原导入 ID 跨会话取回第 1 版。后来发布的第 2 版保留，原任务 ID 相同，两版设计文档可读，未产生第 3 版。 |
| 直接导入清单 | 恢复旧清单的单项任务回执，后来导入的新增任务保留。同键修改目标返回 `CONFLICT`。 |
| 冲突审核与事件 | 审核断连后按原请求跨会话重放，后来再次出现的冲突仍待审核。项目仅产生六条预期事件。 |

复验入口为 `TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances`，使用测试编译器解析两个示例文件。实际提交、密文读写及两次发布均在真库完成。暂存创建与 Runner 对账同轮复验通过。三成员 TLS、RF3 的双 Hub HTTP 存储合同 7 通过、0 失败、0 跳过。`e2e/mantis/scylladb-runtime.sh` 在单节点真库通过双 Hub REST 和 MCP 的分段导入、并发发布、原冲突审核及多段清单重放。Go 全量测试、构建、vet、存储竞态和带集成标签的变更 lint 通过。

## ScyllaDB 项目与 Agent 授权断连验收

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。修复前，项目已经提交，第二会话推进租户根后，丢失应答的原调用返回 `COMMIT_UNKNOWN`。修复后，五类授权命令从当前根只读找回原回执，继续使用原回执键与加密格式，复核当前授权和敏感字段有效性。

| 验收场景 | 实测结果 |
| --- | --- |
| 创建项目 | 提交前断连返回 `COMMIT_UNKNOWN`，项目不可见。提交后恢复原依赖策略。同 ID 改策略返回 `CONFLICT`，无 Owner 权限返回 `FORBIDDEN`。 |
| 创建 Agent | 恢复原 Agent 和主凭证。重试生成了新 ID 和凭证时仍恢复初始结果。首次凭证换代后，原创建请求返回 `CONFLICT` 且不返回旧凭证。 |
| 项目授权 | 取回原授权版本及只读范围。另一会话完成撤销后，项目凭证仍无法认证，原主项目凭证在单项目撤销后仍有效。 |
| Agent 停用 | 恢复原停用确认，保留另一会话签发的替换主凭证。第一枚凭证继续被拒。 |
| 邀请签发 | 取回尚未消费的原邀请码和到期时间。提交后、应答恢复前已被消费的另一枚邀请码返回 `CONFLICT`，原调用与再次重放均不返回该码。 |
| 项目事件 | 两个项目共十条预期事件，原回执重放未追加事件。 |

复验入口为 `TestLiveScyllaTenantReconcilesAuthorityCommandsAfterHeadAdvances`。同轮另有传输鉴权、知识权限与计划导入三个原生回归通过。三成员 TLS、RF3 的双 Hub HTTP 合同 7 通过、0 失败、0 跳过。`e2e/mantis/scylladb-runtime.sh` 在单节点真库通过双 Hub 的项目创建、Agent 凭证、项目授权和停用 REST 与 MCP 回执复验。Go 全量测试、构建、vet、存储竞态及带集成标签的变更 lint 通过。

## ScyllaDB 热点建单分段计时

热点夹具按请求记录等待进入批次、等待本地写入队列、取得持久保护、规划、节点暂存、登记发布证明、提交头比较以及清理。只在测试上下文启用计时。阶段耗时使用同一批次的顺序时钟，避免重复累加并行 CQL 操作。报告同时给出各阶段独立 p95 和同一批最慢 10% 请求的阶段均值，后者可相加。

ScyllaDB 2025.1.17、三成员 TLS、RF3。两套 CQL 会话分别使用共享和独立进程内准入队列，每种运行两轮。每轮 20 个 Agent 的 80 笔写入均已确认和持久化，并核对原任务回执和唯一创建事件。

| 轮次 | 建单 p95（ms） | 最慢 10% 的批次等待均值（ms） | 相同请求的本地准入等待均值（ms） | 相同请求的暂存均值（ms） | 提交头 CAS 冲突 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 共享 A | 130.7 | 87.4 | 21.9 | 12.0 | 0 |
| 独立 A | 390.0 | 283.0 | <0.1 | 35.4 | 7 |
| 独立 B | 344.6 | 245.3 | <0.1 | 36.8 | 7 |
| 共享 B | 136.9 | 107.1 | 18.4 | 9.6 | 0 |

独立准入下，进入批次前的等待占最慢请求平均耗时的 71%–73%。共享准入下，批次等待加本地准入等待占 83%–87%。排队时间包含前面批次的处理成本。独立场景增加了提交冲突和每批次成本，现有数据不足以把排队时间归因于单一 CQL 操作。该轮是本机 CQL 诊断，双 Hub HTTP 和跨主机容量门槛继续验收。

使用 `MANTIS_SCYLLADB_TEST_HOTSPOT=admission bash e2e/mantis/scylladb-team-atomicity.sh` 复现四轮。ScyllaDB Go 竞态测试和 vet 通过。

## ScyllaDB 建单保护读取复用对照

候选把同一建单批次上一次 CAS 已确认的保护记录作为下一次比较的输入。仍执行保留、登记发布证明和清理三次条件写。对端推进代次后必须重新串行读取，已确认的记录只在本次发布内复用。定向测试确认稳定建单的保护记录读取由三次降到一次。三成员 TLS 真库通过四项定向用例，包括原任务重放和维护栅栏恢复。

以 `86890b72` 为基线，在同机三成员、三机架、TLS、RF3 的 ScyllaDB 2025.1.17 上执行两个独立 Hub 的配对对照。每轮 20 个 Agent 首次建单、持久化和重放均为 80 笔。

| 轮次 | 热点 p95（ms） | 三节点协调器 CAS 写入 | HTTP 存储合同 |
| --- | ---: | ---: | --- |
| 基线 A | 581.99 | 3,020 | 7 项通过 |
| 候选 A | 621.49 | 2,915 | 7 项通过 |
| 候选 B | 1,987.73 | 2,832 | 6 项通过，同任务争领与租约代次测试超时 |
| 基线 B | 740.74 | 2,714 | 7 项通过 |

后半轮宿主机同时启动另一套测试服务，无法从 B 组拆分容器资源竞争与候选代码的影响。两组均未观察到总体尾延迟改善，且出现一项失败。候选仅保留实验补丁，生产沿用当前保护记录读取路径。定向证据表明减少这两次读取不足以通过容量门槛。热点同租户提交争用、暂存对象写入与 quorum 校验的分段耗时仍需分别测量。

## ScyllaDB 写冲突重试的缺失节点补写

同一调用遇到提交头冲突并在服务端重试时，暂存检查允许 quorum 查询返回一部分对象。已读对象须与原暂存字节完全一致，缺失对象执行条件补写并完整回读验证。读到损坏对象即停止。读请求临时失败时按原策略重新暂存并核对。正常看板、图谱及其他快照读取继续要求返回请求的全部对象。

本机三成员 TLS 真库覆盖跨分桶的三个暂存地址，其中两个已存在、一个缺失。只发出一条缺失对象的条件写，已存在对象的生成标识和创建时间保持一致。原写入真实争用用例同时核对另一会话推进租户头、原任务 ID 保留及首次回执跨会话重放。本次验证针对重试路径，热点 100 ms 容量门槛继续验收。

## ScyllaDB 同分桶拒绝后的缺失节点补写

同分桶小对象条件批次被拒绝后，按同一分桶做一次 `LOCAL_QUORUM` 查询。已有对象按原字节核验，只对缺失对象执行单条条件插入。发现损坏返回完整性错误，查询暂时不可用时继续使用原有的逐条条件写。发布前仍核对所有暂存对象的 quorum 回读。主机三成员 TLS 真库样例的对象写入尝试由 4 降到 3，原对象保有原生成标识和创建时间。暂存复用用例、ScyllaDB Go 竞态套件及 vet 通过。

ScyllaDB 2025.1.17、CQL 004，在同一组三成员、三机架、RF3 TLS 环境按基线 A、候选 A、候选 B、基线 B 的顺序跑双 Hub HTTP。基线源码为 `e3c592ff`。四轮各通过七项共享合同，0 失败、0 跳过。每轮 80 笔热点建单全部确认、持久化并回放原响应。

| 轮次 | 总体 p95（ms） | 两个 Hub p95（ms） | 三节点协调器 CAS 写入次数 |
| --- | ---: | ---: | ---: |
| 基线 A | 509.51 | 308.91 / 645.60 | 3,488 |
| 候选 A | 370.87 | 378.95 / 354.82 | 3,336 |
| 候选 B | 591.75 | 196.96 / 592.26 | 2,747 |
| 基线 B | 651.81 | 652.25 / 201.84 | 3,119 |

候选两轮总体 p95 及协调器 CAS 写入次数均低于同组基线。单 Hub 数据仍有波动，且两轮候选均超过 100 ms 容量门槛。候选 Hub SHA-256 为 `6e840624a8746fbc6b745e073f807e70fe5467d97b6945679186fa4c2b5ec44b`。OpenSpec 7.6 的目标容量、回收水位及实际生产拓扑继续验收。

## ScyllaDB 同分桶条件批次容量复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004、同机三成员 TLS、RF3。当前暂存窗口内，同分桶的最多四条小对象条件插入可以合成一个 CQL 批次。任何已存在对象都会拒绝整批，逐条条件回退可补齐缺失对象。真库确认原有对象的写入代次和创建时间保持，发布前继续逐字节核对 quorum 回读结果。 [ScyllaDB 条件批次限制](https://docs.scylladb.com/manual/branch-2025.1/features/lwt.html)

| 样本 | p95（ms） | CAS 总次数 | CAS 读 | CAS 写 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 925.81 | 4,644 | 445 | 4,199 |
| 候选 A | 829.09 | 3,954 | 453 | 3,501 |
| 候选 B | 924.73 | 3,744 | 443 | 3,301 |
| 基线 B | 781.42 | 4,716 | 461 | 4,255 |

四轮各由 20 个 Agent 经两个独立 Hub 提交 80 笔。各轮直接确认、持久任务及对端重放均为 80，七项共享 HTTP 合同通过、0 失败、0 跳过。计数来自三个协调器的采样窗口。配对 CAS 写入分别减少 698 和 954 次，约 17% 和 22%。采用合批以减少协调器写入。两轮 p95 一降一升，仍高于 50 ms。生产跨主机拓扑与热点容量门禁继续跟踪。

复验入口为 `TestLiveScyllaTenantConditionalNodeBatchRetainsExistingIncarnations` 和 `e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot <基线构建> <报告目录>`。基线二进制 SHA-256 为 `6a73cde6cadec28be867349704f42d87ee4110212353e404a09d674a29fc093e`，候选为 `71602ee27fb3db1a0c1e1abb691da53bdfc8c2d5facb8d46f1c8375ac93b1522`。

## 浏览器登录重叠与万任务看板复验

2026-12-06（北京时间）。Chromium 回归主动挂起身份响应。基线在项目列表到达后仍等待身份响应，回归断言失败。候选由项目列表触发首份看板快照请求，页面等待登录成功后才显示卡片，首份快照只请求一次。双 Hub 浏览器回归通过实时刷新、权限撤销、离线恢复、看板筛选、排序和审计。使用同一提交重新编译 SDK 后，前端类型检查和生产构建通过。

两组分别使用同机三成员 ScyllaDB 2025.1.17、CQL 004、TLS、RF3，Hub 二进制 SHA-256 同为 `ef5dcfb1aa92f85880afbd22f313f6f72f9c3518cdbb9308c25bfb5b77a93e5b`。每组真库包含 8,000 个已完成任务和 2,000 个待办任务。分别用五个新 Chromium 会话记录点击连接到首批卡片出现的时间。

| 组别 | 五次首屏（ms） | p50（ms） | p95（ms） |
| --- | --- | ---: | ---: |
| 基线 | 498、411、412、379、395 | 411 | 498 |
| 登录和快照重叠 | 422、394、528、446、413 | 422 | 528 |

两组均通过完成列翻页、检索第 8,000 个已完成任务和记录浏览器凭证活动。候选最慢样本的快照为 432 ms，身份和项目列表分别为 39 ms、35 ms。候选留在实验工作树，`man/main` 发布本轮验收记录。500 ms 首屏的稳定性和 50 ms 热点写入门槛继续跟踪。

复验入口为 `e2e/mantis/hub-realtime-ui.mjs` 与 `e2e/mantis/scylladb-team-atomicity.sh --browser-board`。

## ScyllaDB 首次凭证活动与看板分段计时

2026-12-06（北京时间）。在 `5334b28f` 的 Hub 上仅加分段计时，继续使用此前 MUI 基线构建。ScyllaDB 2025.1.17、CQL 004、同一台 Mac 上三成员 TLS、RF3。用正常业务接口准备 8,000 个已完成和 2,000 个待办任务。Chromium 每次以新会话从点击连接计时，首批卡片出现后等待两帧。两次夹具各自建库，第二次夹具的两组使用同一份任务数据。

| 观察组 | 首屏样本（ms） | p50（ms） | p95（ms） | 快照 HTTP 范围（ms） |
| --- | --- | ---: | ---: | ---: |
| 首次一次、同凭证再次四次 | 531、379、394、394、379 | 394 | 531 | 291–337 |
| 五枚凭证各首次连接 | 455、527、644、610、429 | 527 | 644 | 325–527 |
| 同五枚凭证在活动窗口内再次连接 | 395、396、411、410、412 | 410 | 412 | 310–316 |

第一组的五次快照，固定根授权耗时 8–13 ms，任务目录及预读 211–249 ms，任务解码 35–43 ms，排序 5–7 ms。独立首次连接组的目录及预读为 237–410 ms，活动窗口内组为 214–228 ms。首次连接最慢样本的凭证身份请求为 64 ms，项目列表为 43 ms，快照为 527 ms。两组顺序执行，首次组同时写入凭证活动，因此观测包含首次活动写入、读取阶段和宿主机负载的共同影响。现有数据不能把尾部差异单独归因到其中某项。

五枚凭证在首次连接前都没有活动记录，连接后逐枚读到新的时间。窗口内重复连接保留各自的首次活动时间。三组均验证完成列首屏 12 张卡片、前后翻页及全文搜索第 8,000 条完成任务。两次实验的进程均正确报告首屏 p95 超过原先的 500 ms 门槛。只交付测量和验收记录，运行时继续使用已发布实现。7.6 保留首屏稳定性、50 ms 热点写入和生产跨主机拓扑验收。

诊断 Linux Hub SHA-256 为 `dd4f875d079e7875167991d263c0497b216a86759d93eb8d2f8f6863f9c124ed`。

## ScyllaDB 看板节点并行校验

2026-12-06（北京时间）。任务看板仍从授权快照的一个固定根读取。大批返回节点最多分给四个校验任务。节点内容 SHA-256、JSON 结构和引用逐个校验，整个批次通过后才写入快照缓存。小批单线程执行。新增用例混入内容地址与正文不一致的节点，验证整个批次失败后缓存为空，正确批次可完整读出；既有看板回归继续验证缺失节点、取消和关闭。

同一组三成员 ScyllaDB 2025.1.17 TLS、RF3 真库依次执行基线 A、候选 A、候选 B、基线 B。两份带相同计时的 Linux Hub 构建共用同一租户和同一批 10,000 个任务。每轮使用五枚此前无活动的凭证并逐枚复测。所有轮次均核对活动记录、已完成列 12 张卡片、前后翻页和全量搜索。

| 顺序 | 首次凭证 p95（ms） | 同凭证再次连接 p95（ms） |
| --- | ---: | ---: |
| 基线 A | 423 | 411 |
| 候选 A | 412 | 396 |
| 候选 B | 377 | 362 |
| 基线 B | 413 | 394 |

每版取完成的 22 次存储快照（10 次首次连接、10 次再次连接、2 次 Owner 核对）。CQL 读取阶段中位数为 108.01 和 104.57 ms，节点校验阶段从 70.84 降至 28.27 ms。目录关联节点预读总耗时中位数从 203.85 降至 156.21 ms。两版 CQL 批读轮次中位数均为 21。对照使用同一宿主机，测量仍包含后台负载变化。

计时基线 SHA-256 为 `1e3e6dc7e1091cac04923246facdd99e56f637cce82fb585c62f1a3bee744c1e`，计时候选为 `0e304ba84bcff3fce9a4aaad140bb6393a05050d654cbf3c6cbb1c808c5664b9`。50 ms 热点写入与生产跨主机拓扑门禁维持开放。

本次变更的常规构建 SHA-256 为 `5ffd6c75c1f170af7881baae5ce501eece5e1dc315758fc6ee0e70b6333d8398`。独立启动三成员后的五次 Chromium 首屏为 389、329、330、343、345 ms，p95 为 389 ms。常规夹具使用一枚新凭证，后四次在原凭证的活动窗口内复测。翻页、全量搜索和首次凭证活动通过。同一构建通过双 Hub 的七项 HTTP 存储合同，0 失败、0 跳过。全量 Go 测试、构建、vet、变更 lint、三轮快照定向竞态及 OpenSpec 严格校验通过。

## ScyllaDB 热点排队、暂存与提交头复核

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立 Hub。当前构建由 20 Agent 提交 80 笔建单，全部直接确认、持久化和跨 Hub 原回执重放，写入 p95 为 892.31 ms，七项共享合同通过。

定向回归在另一实例推进提交头后复现构树旧版本仍写入六个节点。候选将已成对保留读根与暂存保护的建单路径的提交头确认移到构树之后、暂存之前。定向竞态复验中旧节点暂存数归零，独立会话提交保留。事务仍以正式的串行提交头比较决定发布。

| 同库交替顺序 | 直接确认 / 持久化 / 对端原回执 | p95（ms） | 协调器 CAS 写 | 共享合同通过数 |
| --- | --- | ---: | ---: | ---: |
| 基线 A | 80 / 80 / 80 | 890.67 | 3,456 | 7/7 |
| 候选 A | 80 / 80 / 80 | 770.41 | 3,043 | 7/7 |
| 候选 B | 80 / 80 / 80 | 1,196.95 | 3,972 | 7/7 |
| 基线 B | 79 / 80 / 80 | 9,908.98 | 3,147 | 6/7 |

基线 B 有一笔 HTTP 超时，读回确认全部 80 笔实际持久且可重放。另一个独立的基础合同在创建项目时返回 `COMMIT_UNKNOWN`，因此该轮保留为未完成的对照。基线和候选二进制 SHA-256 分别为 `af60a05d21b7b1b206293999877e27d88bf3f979e0fc39247186ff6925900031` 和 `c9a5122d210e62888f268d1310fb50df50dde6bceb99caa2dc973949205c4ea4`。

候选追加仅验收用的分段计时，统计 80 笔原始请求所在 23 个发布批次，排除后续纯回执查询。每个批次记最早进入队列的请求等待时长，执行子阶段累计当批重试耗时。

| 阶段 | p50（ms） | p95（ms） |
| --- | ---: | ---: |
| 批首请求排队 | 144.82 | 1,173.41 |
| 批次总执行 | 84.30 | 147.53 |
| 读取与登记保护 | 18.51 | 85.12 |
| 业务规划 | 30.07 | 45.88 |
| 构树 | 2.86 | 4.90 |
| 节点暂存与 quorum 回读 | 18.60 | 26.89 |
| 发布见证登记 | 3.07 | 5.84 |
| 提交头比较 | 1.53 | 9.02 |
| 释放保护 | 3.16 | 8.51 |

该组 HTTP 写入 p95 为 1,508.93 ms。80 笔均直接确认、持久化和重放，七项合同通过。批次分位数与 HTTP 分位数分别计算，各列分位数不可相加。诊断构建 SHA-256 为 `5fbd278a2c151c0c929ac0d567fd5f4c1bb32d1d2194c97fe60952af8d2a1264`。仅发布验收记录。候选留在实验工作树，继续按 50 ms 门槛和生产跨主机拓扑验收。

## ScyllaDB 凭证生命周期断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立原生 CQL 会话。复用现有凭证回执键、内容格式、项目授权和租户根。带 `request_id` 的四类命令在 CQL 回执丢失后使用新的受保护根校验 Owner 和当前凭证状态，再只读获取原回执。当前根缺少原回执时返回 `COMMIT_UNKNOWN`。

| 场景 | 真库结果 |
| --- | --- |
| 条件提交前断连 | 旧请求返回 `COMMIT_UNKNOWN`。新凭证认证被拒，项目游标保持原值。 |
| 独立凭证签发 | 提交后另一会话推进根，原请求取得原凭证、ID 和代次。跨会话重放时重新生成的输入凭证不改变历史应答。 |
| 主凭证轮换 | 回读原主凭证、代次及宽限截止时间。在对账前已被另一枚主凭证替换时拒绝披露。 |
| 主凭证续期 | 回读原凭证 ID 和到期时间。同键改期返回 `CONFLICT`。提交后取消保留未知结果，另一会话按原请求取回期限。 |
| 单枚凭证撤销 | 只读恢复原确认。被撤销凭证认证持续被拒。若签发后且对账前被撤销，原签发响应不披露该凭证。 |
| 事件 | 原根与下一根之间共九条预期凭证事件，核对种类及游标。提交前失败和回执重放均未重复写入。 |

基础用例先复现已提交的签发和轮换返回 `COMMIT_UNKNOWN`。修复后定向竞态三轮通过。原生 `TestLiveScyllaTenantReconcilesCredentialCommandsAfterHeadAdvances` 及三项发布、授权、运输鉴权回归通过。迁移账本沿用 CQL 004。其余领域命令与企业通知投递分别继续由 2.2 和 2.3 跟踪。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过，Hub SHA-256 为 `47959388d286e6f822452c39ed56583c3bab45730a84536c5c63464c41810a42`。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查和 OpenSpec 严格校验通过。

## ScyllaDB 注册与入驻断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立原生 CQL 会话。注册申请、Owner 决策、审批后领证和直接入驻沿用已经发布的回执键、密文和授权规则。带 `request_id` 的命令在提交应答丢失、另一会话推进租户根后，可从新的授权快照读回原回执。未找到原回执时保留未知提交状态。

| 场景 | 真库结果 |
| --- | --- |
| 申请提交 | 提交前丢失应答时收件箱为空。提交后恢复原申请 ID。错误证明被拒，同键更改申请者名称返回 `CONFLICT`。 |
| Owner 审批 | 恢复原审批状态和时间。同键改为拒绝返回 `CONFLICT`。后续领证后仍能取回当初审批。 |
| 审批后领证 | 提交前丢失应答时未签发凭证，项目游标保持。提交后恢复原主凭证。主凭证轮换后，旧领取回执拒绝披露。 |
| 直接入驻 | 提交后恢复原 Agent 和凭证。重试生成新 ID 或新凭证时仍取回原结果。错误证明拒绝领取。 |
| 提交后取消 | 原直接入驻请求返回 `COMMIT_UNKNOWN`，另一会话用同一请求及证明取回原凭证。 |
| 项目事件 | 核对六条预期事件及最终游标。提交前失败、跨实例对账和重复重放均未追加事件。 |

复现入口为 `TestLiveScyllaTenantReconcilesRegistrationCommandsAfterHeadAdvances`。基础用例先复现已提交的申请和直接入驻返回 `COMMIT_UNKNOWN`，定向竞态覆盖三轮。迁移账本版本保持 CQL 004。OpenSpec 2.2 和 2.3 继续跟踪其余领域命令与企业通知投递。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过，涵盖直接入驻和审批型注册。Hub SHA-256 为 `15e2c87fa482f8389100c40e3f82bad398fef32db764aa6821b6510452c416e9`。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查及 OpenSpec 严格校验通过。

## ScyllaDB 维护命令断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立原生 CQL 会话。四类命令沿用原回执坐标、格式、项目权限和租户根发布。指定 `request_id` 后，如果提交应答丢失，就从当前受保护的根读取原回执。找不到原回执时保留 `COMMIT_UNKNOWN`。

| 场景 | 真库结果 |
| --- | --- |
| 仓库绑定 | 另一会话新增仓库后取回原绑定 ID 和规范远端。同键改远端返回 `CONFLICT`。 |
| 文件固定 | 后续取消固定仍生效，旧请求可取回原固定确认。非 Owner 不能取回回执。 |
| 文件保留清理 | 提交前断连时旧文件版本及事件游标保留。提交后从原回执取回一条清理计数，后续批次的删除保留。同键改批大小返回 `CONFLICT`。 |
| 空清理批次 | 仍返回原来的零条结果。后来保存新版本，旧版本进入可清理范围，重放原空批次保留该版本。 |
| 记忆搜索重建 | 后续加入记忆并重新索引两条记录后，旧请求取回原代次及一条索引计数。 |
| 项目事件 | 五个受测操作和后续变更共十条预期事件。只读对账、空清理批次及回执重放未额外推进事件游标。 |

定向用例先复现已提交的搜索索引重建返回 `COMMIT_UNKNOWN`，修复后定向竞态三轮通过。真库验收入口为 `TestLiveScyllaTenantReconcilesMaintenanceCommandsAfterHeadAdvances`，另复验三项知识命令原子性和授权。其余领域命令及企业通知继续由 OpenSpec 2.2、2.3 跟踪。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `cc465d4b3b1c0e318d9a1dd6b5fac783950dc53cb43694d7cd681b42e01b65cc`。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查及 OpenSpec 严格校验通过。

## ScyllaDB 计划发布与冲突断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立原生 CQL 会话。暂存创建和冲突审核通过原请求 ID 查回执。计划发布通过原导入 ID 及预览内容摘要查已发布响应。直接预览在首次执行中记录待提交的预览 ID，以便在同一次调用中只读对账。

| 场景 | 真库结果 |
| --- | --- |
| 暂存创建 | 提交后另一会话推进根，返回原暂存 ID。跨会话可用原清单证明上传，暂存清单保持加密。 |
| 直接预览 | 另一会话连续发布两版计划后，原请求仍取回自己的预览 ID、清单摘要和初始预期版本。原调用只执行一次编译。 |
| 源计划发布 | 提交后推进下一版时，原调用取回首次任务 ID、原文档版本和发布回执。后续计划与文档继续保留。 |
| 冲突审核 | 原审核提交后再次观察到同一冲突，原确认仍可取回。重新打开的冲突保持待审。 |
| 提交前断连及回执缺失 | 定向回归确认直接预览未创建历史、发布未创建任务、审核未隐藏待审冲突。对账保持 `COMMIT_UNKNOWN`，未重新运行写入。 |
| 事件 | 分段导入与冲突场景核对六条预期事件。直接预览场景只有两条已发布计划事件，原回执恢复不推进游标。 |

定向用例先分别复现四类已提交命令返回 `COMMIT_UNKNOWN`。修复后定向竞态三轮通过。原生入口为 `TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances` 和 `TestLiveScyllaTenantReconcilesInlinePreviewAfterPlanVersionAdvances`，另复验暂存密文和任务原子发布。原回执格式保留，CQL 账本仍为 004。其余领域命令与企业通知投递继续由 OpenSpec 2.2、2.3 跟踪。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `b9474702bff18fc5b023be4957469c6fcb99917267c0214145c0e91002cebe24`。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查和 OpenSpec 严格校验通过。

## ScyllaDB Runner 出站租约断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立原生 CQL 会话。Runner 出站认领仍由派发的当前租约保护。在提交应答丢失且租户根已推进时，Hub 只读取当前派发，核对本次生成的认领摘要和数据库时钟。释放对账确认旧认领已退出后返回，保留后来者的认领和到期时间。

| 场景 | 真库结果 |
| --- | --- |
| 认领提交前断连 | 返回未知提交、没有可用认领。派发保持在待处理队列。 |
| 认领提交后断连 | 根推进后恢复原有效认领。第二个工作者不能同时取得同一派发。 |
| 释放提交后断连 | 另一会话已接手同一派发时，原调用确认旧认领退出。重复释放保留后来者。 |
| 对账期间请求取消 | 返回当前取消状态和仍有效的处理认领，启动新运行的权限为否。 |
| 对账前租约到期并被接手 | 原调用保持未知提交，不返回过期认领。后来者仍可启动该派发。 |
| 项目事件 | 已释放的认领不能启动或提交结果。接手方提交同一派发的结果后，原任务只产生一次审核交接事件。 |

定向测试原先复现认领已提交但原调用返回未知提交。修复后定向竞态三轮通过。原生验收入口为 `TestLiveScyllaTenantReconcilesOutboxClaimAndReleaseAfterHeadAdvances`，另覆盖 Runner 终态回传、配置和控制回执、自动派发预留。数据格式和 CQL 004 账本沿用原版本。OpenSpec 2.2、2.3 继续跟踪其余领域命令与企业通知投递。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过，Hub SHA-256 为 `4ea8a4646a5347f356136d7834c352a7dcdc0a5c2e27eb14f7b5a1ef3db7ef4d`。通过 `MANTIS_SCYLLADB_VERIFY_REAL_RUNNER=1 bash e2e/mantis/scylladb-runtime.sh` 在单节点 ScyllaDB 上复验真实原生 Runner，七项覆盖成功、平台回执丢失、失败、取消、凭证撤销、创建前封存和自动派发接力。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查和 OpenSpec 严格校验通过。

## ScyllaDB 冲突记录断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。导入冲突的记录和待审索引仍在同一次提交中发布。对账复核 Owner 授权，并从当前受保护的根读取本次尝试写入的加密信封。它沿用既有随机 nonce 密文，无需新增数据字段或迁移。

| 场景 | 结果 |
| --- | --- |
| 提交前断连且没有待审项 | 保留 `COMMIT_UNKNOWN`。未创建待审项。 |
| 提交前断连且已有同内容待审项 | 保留 `COMMIT_UNKNOWN`。保留旧记录的正文与观察时间。 |
| 提交后应答丢失，另一会话推进根 | 取回原提交确认，只留一条待审项。 |
| 另一会话在对账前审核 | 找到原加密信封并确认提交，保留已审核状态。 |
| 另一会话先写入同内容的新记录 | 找不到原信封，保留 `COMMIT_UNKNOWN`。新记录继续待审，旧审核的原请求重放不关闭它。 |
| 项目游标 | 只增加一条真实审核事件。对账没有重复写入或隐去冲突。 |

定向用例先复现原调用无法确认已入库的冲突，修复后三轮竞态测试通过。原生用例 `TestLiveScyllaTenantReconcilesConflictObservationAfterHeadAdvances` 通过，同批复验暂存、上传、直接预览、发布、任务清单及冲突审核断连恢复。OpenSpec 2.2 与 2.3 继续跟踪其余领域命令和企业通知。

同机三成员的双 Hub HTTP 合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `abe572d7596c042ad9afa161bd83ff18480003121f9e1c318018f833a44b260f`。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查和 OpenSpec 严格校验通过。

## PostgreSQL 写入鉴权往返复验

2026-12-06（北京时间）。PostgreSQL 16.15、SQL 055、TLS `verify-full`。任务写入在同一查询先锁住当前凭证和 Agent，再通过相关子查询锁定当前项目授权。通道和资源操作校验仍走共享规则。真库 pgx 追踪确认普通心跳的数据库调用由 5 次降到 4 次，含开始事务和提交。两连接池竞态复验等待授权降级的领单得到 `FORBIDDEN`，等待凭证撤销的领单得到 `UNAUTHORIZED`，没有推进任务或业务事件。续租依然拒绝在行锁等待期间到期的租约。

同机两个 Hub 使用低权限运行角色、同步提交和每实例 16 个连接。实例 A 直连数据库，实例 B 的数据库链路经环回 TCP 代理每个方向增加 2 ms 延迟。两份构建交替运行相同的 20 Agent、10,000 个任务和每轮 1,280 次写入。延迟单位为毫秒。

| 顺序 | 写入成功 | 混合写入 p95 | 实例 B 混合写入 p95 | 心跳 p50 / p95 | 实例 A 首屏 p95 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 226.7 | 236.1 | 157.1 / 236.1 | 96 |
| 修改后 A | 1,280/1,280 | 244.0 | 257.3 | 141.1 / 249.9 | 95 |
| 修改后 B | 1,280/1,280 | 246.3 | 247.8 | 145.5 / 236.0 | 81 |
| 基线 B | 1,280/1,280 | 254.9 | 260.7 | 160.3 / 259.2 | 95 |

两轮修改后的普通心跳中位数均下降，混合写入 p95 未显示稳定改善，也未通过 50 ms 门槛。授权第二台机器的 SSH 握手超时，以上为同机延迟诊断。跨主机团队容量、恢复和共享图谱目录仍由 5.5 跟踪。基线和修改后构建 SHA-256 分别为 `bbb4cd6c837d2c080c87321592b6e2668b2148eee1ec766ccf46bc0de183774a` 和 `990f00128bb0218ba3350702052e662c7629223d8c22a6246ff9e2b9b9389103`。

`e2e/mantis/postgres-schema.sh` 完整通过，覆盖真库竞态、迁移账本、低权限角色和 SQLite 双向切换。另在隔离 PostgreSQL TLS 运行六项真实 Runner，覆盖丢失回执、执行失败、撤权、取消恢复、创建前封存及自动接力。Go 测试、构建、vet、集成标签下的变更 lint、格式检查及 OpenSpec 严格校验通过。

## PostgreSQL 送审交接批次复验

2026-12-06（北京时间）。PostgreSQL 16.15、SQL 055、TLS `verify-full`。普通送审交接将凭证来源写入移到任务、检查点和事件的既有批次。已激活的 MongoDB 来源继续记录认证凭证 ID，提交代次从同一事务刚更新的任务取出。新旧构建使用同一迁移账本和回执格式。

| 真库核对 | 结果 |
| --- | --- |
| pgx 调用次数 | 由 7 次降至 6 次，包含开始事务和提交。移除的单独调用原来位于项目锁持有期间。 |
| 凭证来源写入失败 | 任务仍持有原租约，提交代次、检查点、笔记、事件、来源凭证和回执没有推进。 |
| 回执写入失败 | 已在批次写入的任务状态、检查点、笔记、事件和来源凭证全部回滚。 |
| 成功及跨连接池重放 | 原请求只送审一次。回读确认原提交代次和认证凭证，原键重放返回相同响应且无新增记录。 |

真实原生 Runner 6 项通过，涵盖丢应答恢复、执行失败、执行凭证撤销、取消恢复、创建前封存及自动接力。

完整 PostgreSQL 真库脚本通过启动审计、低权限运行及 SQLite 双向切换。MongoDB 8.0.32 同机三成员 TLS 完成主节点故障后重选、迁至 PostgreSQL 并回迁。原生 PostgreSQL 的 11 项任务响应在回迁端完全一致，已过期的旧领单和交接续领未返回有效租约。该构建的 MongoDB 双 Hub 合同 7 项通过、0 失败、0 跳过。Go 全量测试、构建、vet、带集成标签的变更 lint、格式检查和 OpenSpec 严格校验通过。

容量比较保持上一轮的拓扑和门槛。同机两个 Hub 以低权限角色访问启用同步提交的隔离 PostgreSQL。实例 A 直连，实例 B 的数据库链路每个方向增加 2 ms 环回延迟。每轮为 20 Agent、10,000 个任务和 1,280 次写入，延迟单位为毫秒。

| 构建 | 写入成功 | 混合写入 p95 | 实例 B 混合写入 p95 | 送审交接 p95 | 实例 A 首屏 p95 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 231.0 | 235.0 | 213.0 | 95 |
| 修改后 A | 1,280/1,280 | 218.2 | 231.7 | 181.2 | 96 |
| 修改后 B | 1,280/1,280 | 222.3 | 230.8 | 202.5 | 97 |
| 基线 B | 1,280/1,280 | 236.2 | 236.5 | 207.6 | 95 |

两轮修改后的混合写入和送审交接 p95 均低于两轮基线。混合写入仍超过 50 ms，四轮容量门禁均未通过。第二台授权测试主机的 SSH 握手超时。真实跨机容量和共享图谱目录继续由 5.5 验收。基线和修改后构建 SHA-256 分别为 `f895a870feb04d140c11a1e59c6146ffd2fe7e7e3dd8a190e865c836a5e656cc` 和 `600670e8ba1164445c31aaba1db9770232eefb584f8cf86cfcbf1c2f4406019b`。

## PostgreSQL 领单回执批次复验

2026-12-06（北京时间）。PostgreSQL 16.15、SQL 055、TLS `verify-full`。请求带 `request_id` 时，先锁定执行凭证与授权，再在同一批次依次发送项目加锁和原回执查找两条语句。第二条语句在项目锁取得后读到已提交记录。原凭证到期检查仍用取得项目锁后的数据库时间。任务指定领单、队列领单和交接续领共享该回执入口。

真实 pgx 追踪测到带回执的指定领单由 8 次调用降至 7 次，包含开始事务和提交。竞态夹具让首个实例在回执入库前等待，第二个实例同时等待项目锁。首个事务提交后，后到请求取回同一份有效租约，库内只有一份加密回执和一条领单事件。复验同键异参拒绝、空队列回执、过期和撤销拒绝、回执写入失败回滚、导入的旧领单与待续领交接。

真实 Runner 六项验收通过。MongoDB 8.0.32 同机三成员 TLS 中止主节点、完成重选并跨 PostgreSQL 往返。回迁核验 11 项原生 PostgreSQL 任务响应一致。异参请求被拒绝，过期领单和交接续领均未返回有效租约。MongoDB 双 Hub 合同 7 项通过、0 失败、0 跳过。

PostgreSQL 完整真库脚本通过租约与回执竞态、迁移账本、低权限角色和 SQLite 双向切换。Mantis Go 全量测试、构建、vet、集成标签下的变更 lint、格式检查和 OpenSpec 严格校验通过。

容量对照沿用同机双 Hub、低权限数据库角色、每实例 16 个连接和同步提交。实例 A 直连 PostgreSQL，实例 B 经环回代理为数据库链路的每个方向增加 2 ms 延迟。每轮 20 Agent、10,000 个任务和 1,280 次写入。下表延迟为 p95，单位毫秒。

| 构建 | 写入成功 | 混合写入 | 实例 B 混合写入 | 领单 | 实例 A 首屏 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 224.5 | 231.7 | 214.1 | 96 |
| 修改后 A | 1,280/1,280 | 212.7 | 220.3 | 194.5 | 94 |
| 修改后 B | 1,280/1,280 | 218.4 | 223.0 | 175.6 | 97 |
| 基线 B | 1,280/1,280 | 231.7 | 240.0 | 252.9 | 97 |

两轮修改后的领单及混合写入 p95 均低于两轮基线。四轮混合写入 p95 均高于 50 ms 门槛，首屏均低于 500 ms 门槛。第二台授权测试主机在 SSH 握手阶段超时，5.5 继续等待真实跨主机负载和共享图谱存储验收。基线和修改后 Hub SHA-256 分别为 `3f3cb3326effe2a533293ec04d31d91b1488efe382bc72d6643484c4006c8f17` 和 `c886745409661dc01ed3ecf502bdb7347135c8c2a4135a6614c15244ccf7204c`。

## Hub 通知发送前权限复验

2026-12-06（北京时间）。Hub 飞书和钉钉通知在记录发送意图的同一事务内锁定机器人配置和当前已试发绑定，并核对当前平台账号和项目权限。项目 Owner、平台管理员及成员继续可以作为接收方。绑定或权限查找遇到数据库错误时保留当前投递租约。已开始且结果不确定的发送沿用原发送凭证及人工对账规则。

| 场景 | 结果 |
| --- | --- |
| 服务完成接收方初查后解除绑定 | 直接写发送意图被拒，发送开始时间和送达凭证均为空，渠道未收到实际项目通知。 |
| 初查后从项目移除成员 | 写发送意图被拒，平台可按同一事件查到目标不可用状态。 |
| 成员表临时读取失败 | 同一 ID 保持发送租约。恢复后由工作进程接手，测试通道接收一次，存储产生一条送达回执。 |
| MySQL 8.4.13 | 未绑定接收人被拒。完成绑定和试发状态登记后可开始发送。已移除成员不能继续一次发送尝试，原未确认的发送凭证保留。 |

完整通知包竞态测试和 11 项 Hub 通知定向竞态通过。MySQL 真实数据库上钉钉测试网关的 5 项故障演练通过。SQLite 与 PostgreSQL 16.15 TLS 1.3 的真实 Hub HTTP 中继复验通过。企业钉钉会话的真实送达待核对，OpenSpec 2.3 继续跟踪。

## Cursor 双传输复验

2026-12-06（北京时间）。本机 Cursor CLI `2026.12.02-8b70b6c` 启动实际 Hub，HTTP 和 stdio 工作区各发现 26 个只读工具。未批准时拒绝，离开工作区后不发现该服务，修改环境凭证需要重新批准。错误 Token 被真实 Hub 拒绝。当前 Cursor 账号未登录，两种传输的对话内调用继续由 OpenSpec 3.8 验收。

## 三种 MCP 客户端验收签收

2026-12-07，Hub SHA-256 为 `ca4532dcf112d1ace3e240266d368cec1e33f381562a1dabb3f1eea1ed87c09b`。六组验收都启动独立 Git 工作区并使用同一版本 Hub。真实客户端读取本项目任务和规则，跨项目任务返回 `FORBIDDEN`。

| 客户端 | 版本 | 传输 | 工具调用证据 |
| --- | --- | --- | --- |
| Codex | 0.170.0 | HTTP、stdio | 实际 app-server 调用，验证读操作、跨项目拒绝及只读身份的领单拒绝 |
| Claude Code | 2.1.308 | HTTP、stdio | 实际 CLI 处理本地脚本 API 返回的工具调用，验证任务、规则及跨项目拒绝 |
| Cursor CLI | 2026.12.04-3564be9 | HTTP、stdio | 已授权账号发起真实模型对话，通过 Hub 响应核对三个实际调用 |

Cursor 复验首次使用 Ask 模式时，CLI 只发现工具并阻止对话调用。使用默认工具调用模式后，测试仅在临时工作区批准两个 Mantis 读取工具，同时开启沙箱，禁止申请 Shell、文件读写和 WebFetch。错误 Token 返回 401，未批准和变更 Token 时均需重新批准，离开工作区后找不到配置。验收依据是 Hub 收到的调用及结果。

六组授权工具清单一致。

```text
get_change, get_document, get_latest_snapshot, get_repo_graph_status
get_resume_context, get_rule_set, get_rule_sync_status, get_rules, get_task
list_changes, list_documents, list_plans, list_projects, list_repo_branches
list_repositories, list_rule_sets, list_rule_sync_receipts, list_snapshots, list_tasks
memory_export, memory_get, memory_history, memory_list, memory_search
query_repo_graph, whoami
```

复验入口为 `e2e/mantis/hub-native-mcp-clients.mjs`。Cursor 对话由 `MANTIS_MCP_CURSOR_AUTH_DIR` 指向已登录的隔离配置目录。报告保留工具名和断言结果。

## Hub 通知发送租约复验

2026-12-06（北京时间）。通知认领和到期接手以执行平台数据库时钟为准。Hub 通知入队使用同一时钟设置首个可处理时间。发送意图事务重新核对当前工作令牌及有效期。合法工作进程可把发送租约延长至数据库当前时间后两分钟，覆盖渠道调用的有界等待时间。租约接手沿用原投递 ID 与原发送记录。

| 场景 | 复验 |
| --- | --- |
| 原工作进程停顿至租约到期 | 钉钉和企业微信均拒绝原进程写发送意图，渠道未接到通知。新工作进程接手并只投递一次。 |
| 接近到期的有效租约 | 同一事务写发送意图并延长原租约，发送键和认领归属保持对应。 |
| 数据库时间与进程时间分开 | 固定数据库时间，验证入队到期边界、租约到期前拒绝接手，以及恰在到期时接手。 |
| 已开始发送但结果未知 | 继续保留原发送键和人工对账状态，旧进程无法覆盖新令牌下的投递。 |

定向竞态复验 14 项通过。真实 SQLite 与 PostgreSQL 16.15 TLS 1.3 的 Hub HTTP 中继通过入队应答丢失、重放和接手复验。企业渠道使用受控接收端，真实企业钉钉会话的送达仍由 OpenSpec 2.3 跟踪。

MySQL 8.4.13 真库复验到期旧令牌被拒、新工作进程接手同一事件并记录发送意图，以及撤权后保留原未确认送达。钉钉受控 Stream 网关的五项故障演练通过。通知、数据层和渠道包的完整竞态回归、Go 构建、vet、变更 lint、格式及 OpenSpec 严格校验通过。

## Hub 通知成功回执恢复

2026-12-06（北京时间）。Hub 渠道返回成功后，平台按投递、原接收通道、发送键、起始时间及发送代次写同一份成功回执。回执写入和对账使用独立的两秒预算，最多尝试三次。每次只重试数据库操作。提交应答丢失时，核对已保存的成功状态和消息 ID。

| 场景 | 复验 |
| --- | --- |
| 渠道成功、平台提交前故障 | 钉钉和企业微信均只调用渠道一次。原投递写入平台成功回执。 |
| 平台已提交、应答丢失 | 对账确认已入库的原回执。原发送时间和消息 ID 保持。 |
| 原请求取消 | 成功回执仍在独立写入窗口内落库。 |
| 原代次进入待核对 | 可以补记迟到的成功回执，继续保留原接收方。 |
| 人工重新发送 | 新代次拥有新发送键和租约。旧成功回执不能覆盖新记录。 |

受控钉钉和企业微信场景共六项通过。SQLite 与 PostgreSQL 16.15 TLS 1.3 的实际 HTTP 中继通过。长时间存储故障可能仍留下待核对记录。真实企业钉钉会话送达继续由 OpenSpec 2.3 验收。

MySQL 8.4.13 真库验证接收方切换后，同一代次可补记旧接收方的成功回执。重复补记保持原消息 ID，异消息 ID 被拒绝。钉钉测试网关五项故障演练、Hub 通知 13 项定向竞态、通知和数据层及渠道包的完整竞态测试，以及 Go 构建、vet、变更 lint 和 OpenSpec 严格校验通过。

## ScyllaDB Agent 身份断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17 同机三成员、三机架、TLS 与 RF3。用两个独立 CQL 会话，并在租户根发布前或发布后注入超时。显式身份报告按请求字段的当前值确认目标状态。读取来自同一个已授权快照。

| 场景 | 结果 |
| --- | --- |
| 活动时间写入前断连 | 原租户根保持。授权仍有效时，`whoami` 返回当前身份。 |
| 活动时间提交后应答丢失 | 定向竞态复验只发布一次。另一会话返回同一身份。 |
| 显式机器和模型上报后应答丢失 | 新快照确认两个字段。返回另一会话刚领到的任务，租户根保持在对方的发布位置。 |
| 后续会话覆盖原请求的机器字段 | 原请求返回 `COMMIT_UNKNOWN`。新机器及此前模型值保留。 |
| 对账前撤销凭证 | 只读与显式报告的对账均返回 `UNAUTHORIZED`，身份和租约内容为空。 |

`TestLiveScyllaTenantRecoversIdentityAfterHeadAdvances` 和 `TestLiveScyllaTenantDeniesIdentityAfterRevocation` 通过。同轮 OpenSpec 冲突记录对账回归通过。双 Hub HTTP 合同 7 通过、0 失败、0 跳过。单节点 CQL 004 夹具的双 Hub 运行时也通过 REST、MCP HTTP 和 MCP stdio 复验。身份和凭证活动的 8 项定向用例各通过三轮竞态检测。Mantis Go 测试、构建、vet 及带真库标签的变更 lint 通过。OpenSpec 2.2 和 2.3 继续跟踪统一回执与企业通知送达。

## ScyllaDB 后台过期批次断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17 同机三成员、三机架、TLS、RF3。两个独立 CQL 会话在租户根发布前后注入故障。后台将标记与原批次的首条过期事件同根提交。丢失应答后，从新的只读快照比对该标记。

| 场景 | 结果 |
| --- | --- |
| 租约回收提交后丢失应答 | 另一会话先领取任务并推进代次。原调用返回原批次数量 1，新租约保留。 |
| 租约回收未提交，另一会话先回收同一租约 | 原调用返回 `COMMIT_UNKNOWN` 和计数 0。两个任务各有一条过期事件，中间只有一次接力。 |
| 注册过期提交后丢失应答 | 另一会话先完成另一项目的批次。两个调用各确认 1 条，两个项目各保留一条注册过期事件。 |
| 再次运行注册过期 | 新调用返回 0。两项目的已过期申请均保留在历史中。 |

`TestLiveScyllaTenantReconcilesReapBatchAfterTakeover`、`TestLiveScyllaTenantReconcilesRegistrationExpiryAfterAnotherSweep` 及 Agent 身份断连回归通过。双 Hub HTTP 合同 7 通过、0 失败、0 跳过。单节点 CQL 004 的双 Hub 运行时通过 REST、MCP 和 stdio，以及后台回收后接力、审核和 `tasks.md` 回写。四项定向用例各完成三轮竞态检测。Go 测试、构建、vet、变更 lint 和 OpenSpec 严格校验通过。

## ScyllaDB Runner 进度断连复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17 同机三成员、三机架、TLS、RF3。使用两个独立 CQL 会话推进租户根，验证 Runner 轮询应答丢失后的只读对账。状态与适用的任务续租同根发布。

| 场景 | 结果 |
| --- | --- |
| 待确认状态已提交，应答丢失 | 对账返回 `unresolved` 和原派发键。 |
| 运行中状态与续租已提交，应答丢失 | 对账返回同一运行 ID，任务延长原代次租约。另一会话的后续发布仍有效。 |
| 相同状态的下一轮轮询提交前断连 | 返回 `COMMIT_UNKNOWN`，沿用已确认轮询的租约。 |
| 另一会话先发布同一运行的更新轮询 | 原调用返回 `COMMIT_UNKNOWN`，保留对端进度。 |
| 当前运行成功结算 | 原派发进入终态，任务只新增一条送审事件。 |

`TestLiveScyllaTenantReconcilesRunnerProgressAfterHeadAdvances` 通过。终态回传、出站认领和释放的两项原生真库回归通过。双 Hub HTTP 合同 7 通过、0 失败、0 跳过。单节点 CQL 004 双 Hub 的真实 Runner 固定脚本验收 7 项通过，覆盖成功、回执丢失、失败、取消、执行身份撤销、启动前封存及自动跨 worker 接手。首次运行因共享 Go 编译缓存读取中断退出。改用该夹具独立缓存复跑通过。三项定向用例各通过三轮竞态检测。Go 测试、构建、vet、变更 lint 和 OpenSpec 严格校验通过。

## 独立 Hub 跨平台安装复验

2026-12-06（北京时间）。从 `cb2490cf` 对应的运行时代码构建 Mantis Hub 0.1.0。三个目标共用本次重新构建的 Web 资源。Linux 在 Docker Desktop 的隔离 Debian 环境运行，根文件系统只读，网络关闭，并使用非 root 账号。Linux amd64 在 Apple Silicon 上仿真。macOS arm64 在本机直接启动独立压缩包中的 Hub。

| 压缩包 | 实际执行环境 | SHA-256 |
| --- | --- | --- |
| Linux arm64 | Linux arm64 隔离环境 | `249a90871517cd2a1342ee3cbde89566a631353d6be56b0ce7e3cdc1301272d8` |
| Linux amd64 | Linux amd64 仿真环境 | `22d7f28906c5675e28684e636b2a87aa78e3c1380f4fa0cbd80bbe0e82e6b4e3` |
| macOS arm64 | Apple Silicon macOS 原生 | `6a5e6ce94f7c53a8d0a7131ac31c67095548fd9b492fa474628a62bbc7d162fe` |

三个包均在含空格的目录解包并启动，包内包含 Web、运维文档、数据库角色脚本和许可。健康检查与带哈希的 Web 入口资源可访问，匿名 API 请求返回 401。空库启动后审计 SQL 056 及全部 56 条迁移记录。旧库启动时由 SQL 009 升级至 056，原 9 条账本与两条任务记录保持。正常关闭并重启后，旧任务、新项目与迁移账本可读。隔离库的首条摘要被改动后，`db-status`、`init` 和 `serve` 均拒绝，数据库账本未被覆盖。

旧包在 GNU tar 1.34 上复现 Apple 扩展属性警告。调整 Makefile 的归档选项后，三个包解包均为零警告，执行权限保留。Linux 无用户配置目录的验收进程使用单独的 `MANTIS_CONTENT_KEY_FILE`。密钥文件保持私有并独立于数据库目录。两种 tar 实现均接受归档选项。

复验入口为 `make mantis-package` 和 `node e2e/mantis/standalone-package.mjs <mantis-hub.tar.gz>`。在包对应的平台执行后者。团队引擎的跨主机拓扑及托管门禁继续由 8.6 汇总。 [当前 Tauri Release 复验](#当前-macos-tauri-release-原生-webview-验收)

## 当前 macOS Tauri Release 原生 WebView 验收

2026-12-06（北京时间）。从 `6cc7f4e4` 对应的应用源码构建 Mantis 0.1.0。macOS 27.2.1，Tauri Release 的桌面可执行文件和 Hub sidecar 均为 arm64。DMG 以只读方式挂载，应用复制到路径含空格的隔离安装目录。卸载磁盘映像后校验包签名并启动。签名使用本地 ad hoc 方式，Apple 公证仍待执行。

| 场景 | 实测结果 |
| --- | --- |
| 空库启动 | 安装包内 Hub 仅监听回环地址。SQLite 创建并审计 56 条迁移记录，管理台资源可读，无凭证 API 请求返回 401。 |
| SQL 009 升级及凭证迁移 | 原 9 条记录和两条任务保留。旧 Owner Token 从私有文件迁入 Keychain，原 Token 继续通过认证。 |
| Release 原生 WebView | 迁移完成后，原生 WebView 通过 IPC 读取身份与项目，自动选中 `baseline` 并写入本次安装的桌面偏好。 |
| 关闭与重启 | 保留 56 条账本、旧任务和新建项目。篡改首条摘要后，包内 `init` 与 `db-status` 拒绝，余下账本保持。 |
| Chromium 管理台 | 以包内 Hub 和资源验证看板、批量审核、MCP 接入向导、规则、撤权、断网和 SSE 重连。 |

DMG SHA-256 为 `2e89dfc1313237a93a6c80f4a4bbb686f8dea09bd3792e75f68f2a452c2033e2`。`python3 e2e/mantis/desktop-package.py <Mantis.dmg>` 可从只读映像复验。直接传入 `Mantis.app` 的入口也通过。测试使用隔离内容密钥及临时 Keychain 条目。Windows 仍无本轮安装记录。8.6 继续汇总真实客户端、多机数据库和托管门禁证据。

## PostgreSQL Runner 终态断连复验

2026-12-06（北京时间）。PostgreSQL 16.15 TLS 隔离真库使用两个独立连接池。SQL 056 保留 SQL 055 之前的迁移账本。新完成的派发将证据 SHA-256 与终态、任务状态、送审证据及出站结算一并提交。历史派发的摘要可为空，保留此前的状态和运行 ID 重放能力。未知提交对账要求已发布的终态和摘要。

| 场景 | 结果 |
| --- | --- |
| 提交前丢失应答 | 返回 `COMMIT_UNKNOWN`。项目游标及出站任务保持原样。 |
| 真实提交后丢失应答 | 对端先读到原任务的一条送审证据。后台随后核对原运行 ID、终态及摘要，恢复响应。 |
| 另一连接池重放同一运行 | 原证据返回同一派发。请求带改动后的证据返回 `CONFLICT`。 |
| 摘要写入被约束拒绝 | 任务、项目事件与出站结算整体回滚。 |
| SQL 056 账本正常但摘要约束被改动 | 数据库审计拒绝。恢复约束后，迁移账本与原记录一致。 |

`TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority` 通过。该用例复用了同一套原生数据库，继续核对实际审核、取消和失效授权的迟到结果。断连故障注入位于驱动提交边界。

完整 PostgreSQL 真库脚本通过迁移、低权限角色、隔离备份恢复及 SQLite 往返。双 Hub 共享存储合同通过 7 项，0 失败，0 跳过。切换后原命令重放通过 Go 竞态检测。Go 全量测试、构建、静态检查和 OpenSpec 严格校验通过。2.2 和 2.3 的其他写入与通知验收继续跟踪。

## SQLite 与 MongoDB Runner 终态断连复验

2026-12-06（北京时间）。SQLite 3.51.2 使用真实 WAL 数据库和独立连接。MongoDB 8.0.32 使用三个同机 TLS 副本及两个独立客户端。SQLite 使用既有命令回执，MongoDB 将 SHA-256 存在原派发文档。SQLite SQL 056 和 MongoDB 目录 030 继续适用。

| 场景 | 结果 |
| --- | --- |
| SQLite 提交前断连 | 返回 `COMMIT_UNKNOWN`。终态事件数为零，原认领仍可处理。 |
| SQLite 回执写入受阻 | 触发器拒绝写回执。随后仍可用原认领提交，并且只出现一条终态事件。 |
| SQLite 真实提交后应答丢失 | 恢复首份终态响应。接手方取回同一结果，变更证据被拒。过期任务保持原占用，出站记录已移除。 |
| MongoDB 真实提交前失败 | 返回 `COMMIT_UNKNOWN`。独立客户端读到原任务仍执行中，项目事件游标保持原值。 |
| MongoDB 已提交但应答不明 | 恢复同一 Runner 结果。独立客户端确认原任务进入审核、游标只增加一次、证据原样保存、出站租约已移除。 |
| MongoDB 跨客户端重放 | 同一运行和证据返回同一结果。同一运行带不同证据返回 `CONFLICT`。 |

故障注入位于 SQLite 驱动提交边界和 MongoDB 服务端 `commitTransaction`。缺少原生摘要或回执的历史终态保留状态与运行 ID 的显式重放。跨引擎保存本次新增的原生证据指纹继续验收。

SQLite 与 MongoDB 双 Hub 共享存储合同各通过 7 项，0 失败，0 跳过。SQLite 另通过接写切换、入口和独立凭证回归。MongoDB 复验三成员 TLS 主节点丢失后重新接写。跨主机故障域与容量仍由 6.1 和 6.5 验收。

Go 全量测试与竞态检测、构建、静态检查和 OpenSpec 严格校验均通过。

## MongoDB 与 PostgreSQL Runner 终态证据往返验收

2026-12-06（北京时间）。测试使用 MongoDB 8.0.32 同机三成员 TLS 副本集与 PostgreSQL 16.15 TLS。归档传输按原派发坐标保存终态证据 SHA-256。归档遇到摘要与正文不一致时拒绝迁移。没有摘要的历史终态仍可以迁移。

| 场景 | 实测结果 |
| --- | --- |
| MongoDB → PostgreSQL | 激活后按原派发键、运行 ID 和证据重放。改动证据返回 `CONFLICT`，只读核对项目快照一致。 |
| PostgreSQL → MongoDB | 回迁目标激活后重复相同断言。原控制回执、取消回执和再冻结归档通过复验。 |
| SQL 055 冻结来源升级到 056 | 保留既有迁移账本和来源校验值，沿用原目标就绪回执并完成封存、激活。 |
| 早期 SQL 056 登记的来源校验值 | 用原值核对来源，沿用已就绪目标并成功激活。 |

当前版本及两次历史来源演练的双 Hub 存储合同各通过 7 项，0 失败，0 跳过。SQLite 回执跨库保留以及 MongoDB 跨主机故障域和容量继续跟踪。

完整复验从 `e2e/mantis/postgres-schema.sh --mongodb-stage` 启动。历史来源通过 `MANTIS_MONGO_RETURN_SEAL_PREVIOUS_HUB` 选择对应构建。Go 全量测试、竞态检测、构建、静态检查和 OpenSpec 严格校验通过。

## SQLite 与 PostgreSQL Runner 终态回执往返

2026-12-06（北京时间）。SQLite 3.51.2 WAL 源库和 PostgreSQL 16.15 TLS 完成冻结、暂存、封存和激活，再切回独立 SQLite 库。

| 场景 | 实测结果 |
| --- | --- |
| SQLite → PostgreSQL | 原回执与 SHA-256 一并导入。返回完整原响应，变更证据返回 `CONFLICT`。 |
| SQLite → PostgreSQL → SQLite | Owner 释放迟到结果的占用后，两端仍能返回当时等待释放的原响应。同一运行带不同证据返回冲突。 |
| PostgreSQL 原生结果 → SQLite | 回迁原生证据摘要。原证据返回对应终态，变更证据返回冲突。 |

两条返还记录按原派发键分别校验。原生 PostgreSQL 历史仅包含摘要时，SQLite 按当前终态生成响应。既有 SQLite 与 PostgreSQL 的迁移版本继续适用。

完整 PostgreSQL TLS 迁移脚本、SQLite 切换脚本及跨库定向竞态测试均通过。两库共享存储合同各通过 7 项，0 失败，0 跳过。

Go 全量测试、构建、竞态检测、静态检查和 OpenSpec 严格校验均通过。

## ScyllaDB 到 PostgreSQL 的 Runner 终态证据

2026-12-06（北京时间）。ScyllaDB 2025.1.17 单节点隔离真库经 CLI 备份、预检、暂存、封存和激活，接入 PostgreSQL 16.15 TLS。归档在核对原派发证据与任务时间线一致后计算 SHA-256。

| 场景 | 实测结果 |
| --- | --- |
| 手工派发失败 | PostgreSQL 接写后接受原证据。相同运行带不同证据返回 `CONFLICT`。 |
| 自动派发成功 | 按原请求键重放原运行结果。修改证据返回 `CONFLICT`。 |
| 迟到结果已释放占用 | 可按原证据重放。修改证据返回 `CONFLICT`，原释放和取消回执仍可读取。 |
| 执行中和等待释放 | 两种状态均触发迁移排空条件。目标尚未创建租户。 |

`TestLiveScyllaPostgresTransfersRunnerHistory` 通过。另在同机三节点、三机架、TLS 和 RF3 夹具复验，双 Hub 共享存储合同 7 项通过，0 失败，0 跳过。自动预留和终态回传的 CQL 提交应答丢失复验均通过。跨主机拓扑与热点容量继续由 7.6 验收。

Go 全量测试、竞态检测、构建、静态检查和 OpenSpec 严格校验均通过。

## PostgreSQL Runner 进度断连复验

2026-12-06（北京时间）。PostgreSQL 16.15 TLS 真库通过两个独立连接池验证 SQL 057 的 Runner 执行中状态恢复。标记随派发状态、适用的任务续租和原 outbox 记录一起提交。

| 场景 | 实测结果 |
| --- | --- |
| 提交前断连 | 返回 `COMMIT_UNKNOWN`，响应没有未经确认的进度。 |
| 待确认或运行中提交后丢失应答 | 主库新快照核对本次标记、运行 ID 与状态后恢复原派发。 |
| 两次轮询发布相同状态与运行 ID | 后一次标记覆盖前一次。前一次保留 `COMMIT_UNKNOWN`。 |
| 过期出站租约 | 旧工作者返回 `LEASE_LOST`。新工作者可继续同一原派发。 |
| SQL 056 升级至 057 | 只追加一条 SQL 057 审计记录，保留原账本。修改标记长度约束后，审计拒绝该结构，账本保持一致。 |

PostgreSQL CLI 迁移脚本、运行权限演练和双 Hub 共享存储合同通过，合同 7 项通过，0 失败，0 跳过。

MongoDB 8.0.32 同机三成员 TLS 副本集完成当前 PostgreSQL SQL 057 的往返。分别由 SQL 055、SQL 056 冻结并登记就绪目标，再升级到 SQL 057 的两次演练都保留了原来源指纹并完成原目标激活。三次复验的 MongoDB 共享存储合同各通过 7 项，0 失败，0 跳过。

Go 全量竞态测试、构建、静态检查和 OpenSpec 严格校验均通过。

## MongoDB Runner 进度断连复验

2026-12-06（北京时间）。MongoDB 8.0.32 同机三成员 TLS 副本集使用两个独立数据库客户端和 `commitTransaction` 故障注入。测试核对本次轮询标记、原派发键、状态及运行 ID。继续使用 MongoDB 目录版本 30。

| 场景 | 实测结果 |
| --- | --- |
| 提交前断连 | 返回 `COMMIT_UNKNOWN`。另一客户端读到原状态。 |
| 待确认或运行中已提交，应答丢失 | 从新的主节点快照取回对应派发状态和运行 ID。另一客户端同时看到进度和原工作项。 |
| 第二个客户端写入相同运行和状态 | 覆盖首轮标记，首轮继续返回 `COMMIT_UNKNOWN`。 |
| 终态提交和重放 | 终态证据保留，outbox 工作项和进度标记移除。原任务生成一条审核事件。相同运行携带不同证据时返回 `CONFLICT`。 |

当前二进制完成 MongoDB 与 PostgreSQL SQL 057 的双向切换。MongoDB TLS 主节点切换及独立 X.509、SCRAM 多数派恢复演练均生成 7 项通过、0 失败、0 跳过的双 Hub 合同报告。多数派丢失时返回 HTTP 503，恢复后原请求只创建一次。两份报告的二进制 SHA-256 相同，夹具标识不同。

Go 全量竞态测试、构建、静态检查和 OpenSpec 严格校验均通过。

## SQLite Runner 进度断连复验

2026-12-06（北京时间）。SQLite 3.51.2 WAL 文件使用两个独立 Hub 连接及驱动提交故障注入。由 SQLite SQL 056 升级到 057，保留原版本账本、待处理派发和原派发键。

| 场景 | 实测结果 |
| --- | --- |
| 嵌入式数据库提交前断连 | 返回 `COMMIT_UNKNOWN`，另一实例仍读到原待发送状态。 |
| 待确认和运行中提交后丢失应答 | 新 WAL 快照核对本次标记后恢复原派发，原任务续租一起生效。 |
| 后续轮询报告同一运行与状态 | 覆盖首轮标记，首轮继续返回 `COMMIT_UNKNOWN`。 |
| 旧工作者出站租约到期 | 新工作者接手原派发。旧工作者不能启动新的运行或写入进度。 |
| 终态结算与回执 | 原任务只进入审核一次，出站项随标记删除。已结算运行换证据返回 `CONFLICT`。 |

使用实际 Mantis Runner 验证成功并审核、首个创建回执丢失后恢复、任务租约到期后记录迟到结果、失败、取消与自动派发重启恢复。六项均通过。SQLite 双 Hub 存储合同 7 项通过，0 失败、0 跳过。SQL 056 到 057 的 CLI 切换确认原账本、待审记录和 WAL 快照，冻结期间拒绝旧实例写入。

PostgreSQL TLS 的完整迁移、跨库接写和双 Hub 合同也通过，合同 7 项通过，0 失败，0 跳过。已结算取消的迟到回调保留原结算，后续新尝试的状态与笔记不变。

Go 全量竞态测试、构建、静态检查和 OpenSpec 严格校验均通过。

## MongoDB 切主后双 Hub 容量基线

MongoDB 8.0.32、目录 30、同机三成员 TLS。每轮强制结束原主节点，两个余下成员完成重选后再测量。两个 Hub 共用该副本集，一万任务位于同一项目。20 个活跃 Agent 每轮各执行 64 笔写入，合计 1,280 笔。两轮结束时均为 8,000 项完成、320 项待审、1,680 项待办。

| p95（毫秒） | 第 1 轮 | 第 2 轮 |
| --- | ---: | ---: |
| 全部写入 | 362.4 | 343.1 |
| 领单 | 393.7 | 373.3 |
| 续租 | 362.4 | 326.0 |
| 检查点 | 379.1 | 315.6 |
| 送审 | 319.1 | 396.9 |
| Hub A 看板首屏 | 170 | 171 |
| Hub B 看板首屏 | — | 195 |

两轮写入全部成功，原 50 ms 写入门槛未通过，容量命令按预期返回非零。实际 Chromium 的首屏、分页和全量搜索通过。Hub 二进制 SHA-256 为 `fb8d280d2f85cafe7627e7d50df5796c2d271c28eff382605607fe8e361db43b`。两轮均为进程级故障，跨主机容量与共享图谱根仍由 6.5 验收。 [复验入口](../../../mantis/deploy/mongodb/README.md#双-hub-容量基线)

## MongoDB 导入冲突记录断连复验

MongoDB 8.0.32 同机三成员 TLS 副本集，目录版本 30。真实提交应答丢失后，对端先完成审核。原实现无法确认提交。修改后在当前 Owner 快照中校验本次写入的加密信封，保留审核状态和唯一审核事件。

提交被拒时返回 `COMMIT_UNKNOWN`，保持原审核状态。同内容的后续观察使用新信封并重新待审，旧观察保持未知，重放原审核回执仍保留新待审项。同 ID 改变来源返回 `CONFLICT`。沿用既有文档和迁移账本。

同一夹具实际停止主节点并验证重新选主。双 Hub HTTP 存储合同通过 7 项，0 失败、0 跳过。生产跨主机拓扑与负载继续按 6.1 和 6.5 验收。

## SQLite 与 PostgreSQL 导入冲突记录断连复验

真实 SQLite WAL 与 PostgreSQL 16.15 TLS `verify-full` 各用两个独立连接池。导入冲突写入后丢失提交应答，另一连接完成审核并保持写锁。原实现报告未知写入结果。修改后从只读业务路径核对本次随机加密信封。原导入错误仍返回，后续审核保留，且不新增审核事件。PostgreSQL 复核当前 Owner 权限。SQLite 沿用本机 Owner 凭证判定。

重复出现的冲突仍可重新打开。真库中另一连接先写入同内容的新观察时，旧记录保留 `COMMIT_UNKNOWN` 并保留新待审项。SQLite 保留原导入错误并附上记录对账错误。PostgreSQL 还验证了回滚不重开旧记录，以及旧审核重放不隐藏新观察。沿用原加密字段和账本，未增加迁移。

## PostgreSQL 领单显式重放与项目锁复验

真实 PostgreSQL 16.15、TLS `verify-full`、独立连接池。在确认原领单已提交后，对端保持项目写锁。改动前，客户端按原请求 ID 显式重放等到请求超时。改动后，在原有凭证及授权查询中取得已提交回执，再校验输入指纹、数据库时间及当前租约。持锁期间返回原租约，同键异参返回 `CONFLICT`，原租约被接手后返回 `LEASE_LOST`。空队列结果继续保留新加入的任务。

首查无回执时，继续在项目写锁后使用新语句复查回执和任务资格。既有真库测试校验等待原提交的并发请求只产生一次领单事件和一份回执，带键的首次指定领单继续使用五次驱动操作，包含事务开始和提交。

同机 TLS 双 Hub 混合负载按基线、候选、候选、基线执行。每轮 20 个 Agent、10,000 个任务及 1,280 笔写入，全部成功。混合写入 p95 分别为 43.6、44.2、43.6、46.4 ms，检查指定领单单项的 p95 分别为 54.4、64.4、54.4、54.6 ms。看板首屏 p95 分别为 96、80、95、95 ms。一组指定领单样本尾延迟升高。5.5 的真实跨主机容量继续验收。

## PostgreSQL 租约回执与项目锁复验

2026-12-07（北京时间）。真实 PostgreSQL 16.15、TLS `verify-full`、两个独立连接池。故障夹具在提交后丢失应答，另一连接先验证提交结果或写入后续状态，再保持项目行写锁。改动前，原领单、交接、恢复票据签发和兑换都等待写锁并返回 `COMMIT_UNKNOWN`。

改动后，提交恢复在可重复读快照中校验当前凭证、授权和数据库时间。已发领单返回原租约，空队列回执保留新加入的任务，交接返回原检查点并保留后续审批。续领被接手时返回续领失效标记。签发和兑换取回原票据及唯一的新租约代次。提交前回滚、同键异参、当前租约失效、新领取竞争与历史回执回放继续使用原合同。新状态写入仍由项目写锁串行化。

定向竞态随 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools` 运行，六个持锁恢复子场景均通过。

## PostgreSQL 计划发布与项目锁复验

真实 PostgreSQL TLS 双连接在第一版计划发布提交后丢弃应答。另一连接发布第二版并保持项目写锁时，原行为等待写锁并返回 `COMMIT_UNKNOWN`。计划分段、预览、发布、冲突审核和单文件导入共用的恢复入口现在用独立一致性快照读取原证据。授权仍校验当前凭证、项目 Owner 授权和数据库时间。

恢复返回第一版的原任务 ID、计划版本与文档回执，未重新编译；第二版和两条计划发布事件均保留。提交前回滚仍返回 `COMMIT_UNKNOWN`。第三版提交后撤掉 Owner 授权，原调用返回 `FORBIDDEN`。同一真实库回归中的分段上传与预览、直接预览、暂存创建、冲突审核及单文件清单回执均通过。

## PostgreSQL Runner 出站认领与项目锁复验

真实 PostgreSQL TLS 双连接在出站租约提交后丢弃应答，另一连接保持项目写锁。原行为等待写锁并返回 `COMMIT_UNKNOWN`。恢复现在从新一致性快照核对原派发、平台地址、独占认领 ID 和数据库时间，并保留凭证及项目授权锁。对端仍持项目写锁时取回原认领 ID 和派发键。

提交后、恢复前撤销 Agent 授权时，工作器可取回原出站租约以处理已知运行，`CanAdvance` 为 false，启动前复核也拒绝执行。原认领过期且由对端接手时返回 `COMMIT_UNKNOWN`，保留对端租约。提交前失败、后续释放及终态回传的原断言继续通过。

## 三库 Runner 出站租约断连复验

2026-12-06（北京时间）。SQLite 3.51.2 WAL、PostgreSQL 16.15 TLS、MongoDB 8.0.32 同机三成员 TLS 分别以独立连接复验出站认领与释放。SQLite 和 PostgreSQL 在驱动返回处注入应答丢失，MongoDB 使用副本集故障注入。沿用 SQLite SQL 057、PostgreSQL SQL 057 和 MongoDB 目录 30。

| 场景 | 实测结果 |
| --- | --- |
| 认领提交前断连 | 返回 `COMMIT_UNKNOWN`，没有返回未经确认的租约凭证。 |
| 认领已提交，应答丢失 | 重新核对原出站凭证、期限及适用的任务授权，恢复原派发的同一租约。 |
| 后来工作者已接手 | 原工作者不能继续使用旧租约。PostgreSQL 同轮注入验证迟到的认领应答无法确认已经被取代的凭证。 |
| 释放提交前断连 | 只要旧认领仍存在，就保持 `COMMIT_UNKNOWN`。 |
| 释放已提交，应答丢失 | 复核原凭证已退出。另一工作者已经接手时，保留新凭证及原任务占用。 |

实际 Mantis Runner 的成功并审核、创建应答丢失、迟到结果、失败、取消与自动派发重启六项通过。PostgreSQL TLS 迁移及跨库接写、MongoDB 双向迁移和多数派恢复均通过。

同一工作树生成 SQLite、PostgreSQL、MongoDB、ScyllaDB 单节点以及 MongoDB X.509/SCRAM 多数派恢复五份本地报告。逐份和汇总校验通过，共 35 项通过，0 失败、0 跳过。两个 MongoDB 报告的二进制摘要相同，夹具标识独立。托管平台运行和跨主机负载继续依照 1.5、5.5、6.1、6.5、7.6 验收。

Go 全量竞态测试、构建、静态检查、九项发布门禁回归和 OpenSpec 严格校验均通过。

## 三库自动派发预留断连复验

2026-12-06（北京时间）。SQLite 3.51.2 WAL、PostgreSQL 16.15 TLS 和 MongoDB 8.0.32 同机三成员 TLS 分别复验自动派发预留。SQLite 和 PostgreSQL 在事务驱动处注入提交应答丢失，MongoDB 使用副本集故障注入。

| 场景 | 实测结果 |
| --- | --- |
| 预留提交前断连 | 返回 `COMMIT_UNKNOWN`，不返回派发坐标，原任务依旧待领。 |
| 预留已提交，应答丢失 | 从权威快照确认原请求。PostgreSQL 与 MongoDB 核对原 Agent、策略版本、目标绑定及请求摘要。SQLite 复核当前凭证和原请求，返回可继续核对的已有派发。 |
| 另一调度器继续扫描 | 原在途派发可由另一 Hub 接手，第二项任务仍处于待办。 |
| 后续外部执行 | 出站工作者继续使用原派发键，并在创建前依据当前权限及适用策略检查执行资格。 |

真实 Mantis Runner 的成功并审核、创建应答丢失、迟到结果、失败、取消及自动派发重启六项通过。PostgreSQL TLS 迁移、MongoDB 往返迁移及多数派恢复均通过。

五份本地真库合同报告合计 35 项通过，0 失败，0 跳过。Go 全量竞态测试、构建、静态检查、九项发布门禁回归和 OpenSpec 严格校验均通过。

## SQLite 自动派发策略代次复验

2026-12-06（北京时间）。SQLite SQL 058 文件的 SHA-256 为 `b687b4d064cdd99faa661e3d0119e1950684825d122f4a73dd5fc9d14ff74df5`。定向竞态测试从实际 SQL 057 升级，保留前 57 条迁移审计记录，只新增 SQL 058。

| 场景 | 实测结果 |
| --- | --- |
| 扫描后停用，重新启用同一绑定 | 修复前旧扫描再次取得执行资格。修复后旧扫描无法预留，现行代次仍可预留。 |
| 预留后再轮换策略 | 持有出站租约的旧预留无法首次创建运行。已关联运行仍可按原派发键继续对账。 |
| SQL 057 已有待处理预留 | 首代策略保持有效时可按原派发键继续。策略被替换后，旧预留无法首次创建运行。 |
| 升级后接写切换 | 冻结后拦截旧写入，保留待审任务和 WAL 快照，只允许使用预期代次恢复写入。 |

真实 Mantis Runner 的成功并审核、创建应答丢失、迟到结果、失败、取消及自动派发重启六项通过。SQLite WAL 和 PostgreSQL 16.15 TLS 双 Hub 共享存储合同各通过 7 项，0 失败，0 跳过。PostgreSQL 架构、迁移及切换回归通过。

Go 全量竞态测试、Hub 构建、Go vet 及六份 OpenSpec 严格校验通过。OpenSpec 2.2、2.3 继续跟踪其余领域回执和企业投递。

## SQLite SQL 058 安装与启动审计复验

2026-12-06（北京时间）。使用远程 `d4892bcf` 对应的运行时代码通过 `make mantis-package` 重新构建独立 Mantis Hub 0.1.0。Linux 在根文件系统只读、外网关闭的隔离环境以非 root 用户执行。macOS 在本机直接解包和启动。

| 压缩包 | 执行环境 | SHA-256 |
| --- | --- | --- |
| macOS arm64 | Apple Silicon 原生 | `019d3a296867a3f17ffa2df980966090defdcdcf878926ffc272b3ab773dea62` |
| Linux arm64 | 隔离 Linux arm64 | `41082efb61fd1cbb2ce2d070c4488fbd2b175d81e7d7161793fdd1a22aa67b57` |
| Linux amd64 | Apple Silicon 上的 Linux amd64 仿真 | `ffd56b4ed9b99d0c2a71b20bfc9f98ba466ac9e75d984a7d5732aba0f0c26726` |

三款独立包从路径含空格的目录正常启动，能访问同包管理台资源，匿名请求返回 401。空库首启建立并审计全部 58 条迁移记录。从 SQL 009 首次启动后保留 9 条原账本和 2 条原任务。正常关闭并重启后，两者及升级后的账本保持。篡改第一条摘要时，包内 `db-status`、`init` 和 `serve` 均拒绝，已有账本未被重写。GNU tar 与 macOS tar 均零归档元数据警告。每个包使用隔离的私有内容密钥文件。

可在对应环境运行 `node e2e/mantis/standalone-package.mjs <mantis-hub.tar.gz>` 复验。

macOS arm64 Tauri Release 由同一源码构建。只读挂载 DMG 后复制到含空格的隔离安装目录，再卸载映像并启动实际应用。Release 原生 WebView 认证并选中迁移后的项目。空库首启至 058，旧库启动保留原 9 条账本并将原凭证迁入 Keychain，重启保留数据及 58 条账本。包内工具拒绝校验值不符的旧账本。DMG SHA-256 为 `efd2837ace9932277e8b2469c66fa75ec1747d0d3233939622b93ee6c83a0d2f`，通过本机 ad hoc 签名校验。Apple 公证、Windows 安装和托管发布门禁继续由 8.6 跟踪。

可通过 `python3 e2e/mantis/desktop-package.py <Mantis.dmg>` 复验已安装的原生客户端。

## PostgreSQL 任务详情鉴权合并复验

2026-12-06（北京时间）。PostgreSQL 16.15、SQL 057、TLS `verify-full`。持有效 Agent 凭证和 Owner 凭证分别读取同一任务。pgx 追踪显示 Agent 任务详情由 7 次驱动调用降至 4 次，包含开始事务、鉴权语句、任务投影批次和提交。Owner 同样使用 4 次。

两个连接池复验真实撤权、凭证等待授权锁时到期以及详情读取不被无关项目写锁阻塞。到期或撤权的请求未返回详情。项目权限、渠道权限、任务级授权和详情的可重复读快照继续适用。完整 PostgreSQL TLS 测试通过低权限角色、迁移、SQLite 切换及双 Hub 七项存储合同，0 失败，0 跳过。

容量使用同机双 Hub、低权限角色、同步提交和每实例 16 个连接。实例 B 的数据库链路每个方向注入 2 ms 延迟。下表为 p95，单位毫秒。

| 构建 | 成功写入 | 混合写入 | 实例 B 混合写入 | 指定领单 | 首屏 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 231.6 | 232.5 | 246.7 | 93 |
| 候选 A | 1,280/1,280 | 210.7 | 216.8 | 234.7 | 102 |
| 候选 B | 1,280/1,280 | 211.0 | 211.0 | 230.5 | 114 |
| 基线 B | 1,280/1,280 | 220.1 | 230.8 | 165.4 | 81 |

两轮候选的混合写入 p95 低于同轮基线。指定领单的分项尾延迟仍有波动。四轮写入均高于 50 ms，首屏均低于 500 ms。真实跨主机团队容量继续按 5.5 验收。

真实 Mantis Runner 六项回归通过。Go 全量竞态测试、构建、vet、变更 lint 和 OpenSpec 严格校验通过。

## 独立 Hub 直连 Runner 终态回执

2026-12-06（北京时间）。SQLite 3.51.2 WAL、SQL 058。两个 Hub 连接分别提交和回读独立 Hub 的直连 Runner 终态。故障注入发生于真实 SQLite 事务提交边界。未提交时保留原任务租约，既无结果笔记，也无送审事件。回执表拒绝写入时任务状态及证据整体回滚。已提交应答丢失时，原 Agent 能从独立快照取回同一终态。相同运行更换证据返回 `CONFLICT`，项目最终仅多一条送审事件。

实际 SQLite → PostgreSQL 16.15 TLS → SQLite 切换保留原终态回执。PostgreSQL 与回迁后的 SQLite 均核对原响应并拒绝异参证据。结果未引入新的迁移号，SQLite SQL 058 和 PostgreSQL SQL 057 继续适用。两个引擎分别通过七项双 Hub 存储合同，0 失败，0 跳过。

串行回归在默认十分钟上限处超时。同一套 Hub 用例按四批复验并逐项比对覆盖，其余 Go 包同时复验。当前构建通过全量竞态、两库合同、真实 Runner 回归和静态检查。

2026-12-07（北京时间）。SQLite SQL 059 的独立 Hub HTTP 用例在 Runner 终态事务实际提交后丢弃应答。另一连接在回查前停用该 Agent。原实现返回 `503 COMMIT_UNKNOWN`，修订后返回 `401 UNAUTHORIZED`。独立连接核对原审批待办、结果笔记、送审事件和终态回执。原笔记和送审事件各保留一条。用例同时覆盖提交前失败、回执写入回滚、合法重放与异参冲突。 [SQLite 真库与 HTTP 用例](../../../mantis/hub/runner_legacy_terminal_test.go)

## PostgreSQL 送审回执合并复验

2026-12-06（北京时间）。PostgreSQL 16.15 TLS、SQL 057。pgx 驱动追踪确认带回执的送审从 6 次数据库调用降至 5 次，含开始事务和提交。状态、检查点、送审事件、工作笔记、启用迁移的凭证来源和回执在同一批次执行。两个连接池复验原结果重放。在回执及凭证来源记录分别注入写入失败时，任务、检查点、笔记、审计事件和回执均回滚。连接采用非 UTC 会话时区仍返回 UTC 检查点。

配对容量使用同机双 Hub、低权限角色、同步提交和每实例 16 连接。实例 B 的数据库链路为每个方向增加 2 ms。每轮 20 个 Agent、10,000 项任务、1,280 次混合写入。下表为 p95，单位毫秒。

| 构建 | 写入成功 | 混合写入 | 送审交接 | 实例 B 混合写入 | 看板首屏 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 218.0 | 218.0 | 209.5 | 103 |
| 候选 A | 1,280/1,280 | 198.2 | 171.5 | 205.2 | 108 |
| 候选 B | 1,280/1,280 | 205.3 | 187.1 | 216.0 | 81 |
| 基线 B | 1,280/1,280 | 209.9 | 196.6 | 209.1 | 95 |

混合写入及送审交接在两轮候选中低于对应基线。四轮混合写入仍高于 50 ms，实例 B 的混合写入一轮改善、一轮回退。真实跨主机团队容量继续由 5.5 验收。

当前构建通过 PostgreSQL TLS 迁移与双向切换、七项双 Hub 合同、六项真实 Runner 验收、186 项 Hub 竞态用例及其余 Go 包回归。

## PostgreSQL 进度心跳批次复验

2026-12-06（北京时间）。PostgreSQL 16.15 TLS、SQL 057。pgx 追踪显示，带进度笔记的普通心跳由 7 次驱动调用降至 4 次，含事务开始和提交。两个连接池依次续租同一尝试，只产生一条进度事件。在项目锁上等待期间任务租约过期时，返回 `LEASE_LOST`。拒绝写入进度笔记后，原租约期限、Agent 在线时间、机器、模型及项目游标均保留。

本轮容量对照使用同机双 Hub、低权限角色及同步提交。实例 B 的数据库链路每个方向注入 2 ms 延迟。每轮为 20 个 Agent、10,000 项任务及 1,280 次混合写入。该对照在每次心跳包含同一段非空进度文字。下表为 p95，单位毫秒。

| 构建 | 写入成功 | 混合写入 | 进度心跳 | 实例 B 混合写入 |
| --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 370.0 | 479.4 | 408.8 |
| 候选 A | 1,280/1,280 | 263.8 | 346.7 | 291.7 |
| 候选 B | 1,280/1,280 | 253.0 | 346.3 | 280.7 |
| 基线 B | 1,280/1,280 | 360.7 | 439.1 | 385.3 |

两轮候选均降低混合写入与进度心跳 p95。混合写入仍高于 50 ms。5.5 的标准负载与真实跨主机团队拓扑继续单独验收。

当前构建通过 PostgreSQL TLS 双向切换、七项双 Hub 合同、六项真实 Runner 验收、186 项 Hub 竞态用例及其余 Go 包回归。

## SQLite 与 PostgreSQL 通用任务写入断连对账

2026-12-06（北京时间）。在真实 SQLite WAL（SQL 058）与 PostgreSQL 16.15 TLS（SQL 057）使用两个独立连接池，从事务驱动边界丢弃提交应答。新事务复核权限与输入摘要，按原请求 ID 找回首次写入的回执。

| 场景 | SQLite 与 PostgreSQL 结果 |
| --- | --- |
| 未提交、丢失应答 | 返回 `COMMIT_UNKNOWN`，响应不携带未确认任务，保留初始版本。 |
| 已提交、丢失应答，随后对端又编辑一次 | 原调用返回首次编辑版本，对端读取到后续编辑版本。 |
| 跨连接池重放及同键改参 | 原参数返回原版本，改参返回 `CONFLICT`。 |
| 应答丢失期间 Agent 被撤销 | 对账返回 `UNAUTHORIZED`，不交付受限响应。 |
| 事件 | 两个夹具分别只产生三条实际提交的任务更新事件。 |

复验由 `TestSQLiteTaskCommandRecoversPublishedReceiptWithoutRepeatingTheWrite` 和 `TestPostgresTaskWriteRecoversPublishedReceiptWithoutRepeatingTheWrite` 覆盖。PostgreSQL 由现有 TLS 脚本在独立数据库运行。2.2 和 2.3 继续覆盖其余写入命令与真实企业通知送达。

同一构建通过 SQLite 与 PostgreSQL 双 Hub 合同各 7 项、真实 Runner 6 项和 Hub Go 竞态测试 187 项。SQLite、PostgreSQL 的结构迁移版本分别为 058 和 057。

## SQLite SQL 059 直连 Runner 进度对账

2026-12-06（北京时间）。真库 SQLite WAL 用两个独立连接池及事务驱动断连注入复验。SQL 058 的数据库先留下直连派发，再升级到 059。启动迁移账本保留原 58 行，只追加进度标记字段对应的迁移。

| 场景 | 结果 |
| --- | --- |
| 首次运行关联已提交，随后丢失应答 | 原调用读回本次标记，返回原派发和运行 ID。原任务租约同步续期。 |
| 提交未完成或存储拒绝进度标记 | 事务回滚，租约期限保留。没有提交凭证时返回 `COMMIT_UNKNOWN`。 |
| 应答丢失后，另一实例提交同一运行及状态 | 原调用保留 `COMMIT_UNKNOWN`。后续续租的期限保留。 |
| 待确认状态已提交，随后丢失应答 | 确认本次更新。原任务阻塞，另一连接池重放后仍只有一条结果笔记。 |
| Agent 在读回前被撤权 | 返回 `UNAUTHORIZED`。 |

复验入口为 `go -C mantis test -race ./hub -run TestDirectRunnerReconcilesOnlyItsPublishedProgress -count=1 -v`。直连历史接口沿用派发请求参数，继续允许以相同运行 ID 进行后续续租。

macOS arm64、Linux arm64 和 Linux amd64 的独立安装包均通过全新启动、SQL 009 升级到 059、关闭后重启和篡改账本拒绝。Linux 运行在外网关闭的只读容器内，使用非 root 用户。macOS 另从 SQL 058 启动升级，58 条历史记录和 SQL 059 的校验和均正确，重启未重复迁移。SQL 057 到 058 的自动派发策略兼容用例在继续升级到 059 后仍通过。

同一构建通过 SQLite 与 PostgreSQL 双 Hub 合同各 7 项、6 项真实 Runner 验收、两库切换和 188 项 Hub Go 竞态测试。

## Agent 身份上报回执

2026-12-06（北京时间）。Agent 通过 REST 或 MCP 的 `whoami` 写机器或模型时，可传入 `request_id`。按项目、Agent 和请求 ID 取回首次的 `presence_receipt`。回执包含原提交字段与首次接受时间。会话身份、活跃租约和规则使用当前授权重新读取。

| 场景 | 结果 |
| --- | --- |
| 已提交，HTTP 应答丢失，另一 Hub 随后写入新机器和模型 | 原请求返回首次上报回执，当前配置仍为后一次上报。 |
| 同请求 ID 改动机器或模型 | 返回 `CONFLICT`。 |
| SQLite 拒绝插入对应回执 | 已在同一事务写入的机器和模型随事务回滚。 |
| 已撤销的 Agent 凭证重放 | 返回 `UNAUTHORIZED`。 |
| SQLite 与 PostgreSQL 双向切换 | 保留 SQLite 原回执、PostgreSQL 新回执及最新机器和模型。 |
| ScyllaDB 切换 PostgreSQL | 接写后原回执可重放，最近的机器保持。 |

TypeScript 使用 `hub.reportPresence`，Rust 使用 `identify_with_request_id`。两端各有请求序列化与原回执读取复验。

MongoDB TLS 副本集迁移到 PostgreSQL 后取回原回执，保留后续机器及模型。回迁 MongoDB 时，原回执和 PostgreSQL 新增回执均进入目标暂存。ScyllaDB 注入 CQL 提交应答丢失后，从对端推进的新租户根取回原回执。

SQLite、PostgreSQL、MongoDB 和 ScyllaDB 的同机双 Hub 合同各通过 7 项。全部 189 项 Hub Go 竞态测试通过。两套 SDK 的单元与线协议测试通过。

## ScyllaDB 建单候选根登记复验

2026-12-06（北京时间）。ScyllaDB 2025.1.17，CQL 004，同机三个机架、TLS、RF3。两个独立 Hub 接收 20 个 Agent 的 80 笔建单。维持 50 ms 写入 p95 门槛。每轮七项存储合同通过。80 笔均在首次调用确认、写入持久状态，并经另一 Hub 重放原任务 ID。

登记建单保护前，用 `LOCAL_QUORUM` 选择候选根。登记后仍用 `LOCAL_SERIAL` 确认，业务读取使用确认后的头。定向竞态测试注入落后的候选根。原根的临时保护被释放，只保留新根与其配对的写入暂存保护。发布 CAS、独立写入见证和未知提交恢复继续适用。 [ScyllaDB 一致性级别](https://docs.scylladb.com/manual/branch-2025.1/cql/consistency.html)

| 样本 | 已发布 p95（ms） | 候选 p95（ms） | 已发布 CAS 读 | 候选 CAS 读 |
| --- | ---: | ---: | ---: | ---: |
| 初次实现 A | 915.32 | 938.97 | 483 | 409 |
| 初次实现 B | 831.78 | 885.19 | 447 | 426 |
| 确认结果实现 A | 838.26 | 784.77 | 440 | 413 |
| 确认结果实现 B | 909.24 | 824.92 | 445 | 423 |

同一已发布二进制交替运行四次的 p95 范围为 865.83–1,373.46 ms。每一对候选样本的协调器 CAS 读均减少，幅度约 5–15%。当前实现的两轮 p95 均低于对应基线，初次实现两轮均升高。样本显示 CAS 读开销减少，同时保留延迟波动记录。当前实现的配对差值处于同构建对照的波动范围内。生产跨主机及 50 ms 容量门槛继续按 7.6 验收。

同库对照入口为 `bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot <基线构建> <空报告目录>`。相同二进制作为基线和候选时，用于测量固定夹具的重复波动。测量构建 SHA-256 为 `80d7b397ce6b6c14a047c48d767332be535d2053a5eaa7c357c96da7da7a47a1`（基线）、`0b03655857b9cba3f4a3450eeeb13c74f9ebf498376eb8d34852c190d8a66337`（初次实现）、`791e00a5d6716d3ee6088777333589b85c4015770a904df3a6a080b5a6f8e364`（确认结果实现）。

### 同构建写入路由诊断

固定基线二进制和同一三成员集群。两个 Hub 一直运行，建单计时交替使用双 Hub 分流或固定到一个 Hub。其他合同用例保持双 Hub。每轮在计时结束且核对对端持久状态后，由未处理该请求的 Hub 重放原回执。

| 计时请求路由 | 首次确认 / 持久任务 / 对端重放 | 写入 p95（ms） | CAS 读 | CAS 写 |
| --- | --- | ---: | ---: | ---: |
| 双 Hub A | 80 / 80 / 80 | 833.09 | 445 | 3,470 |
| 固定 Hub A | 80 / 80 / 80 | 722.35 | 366 | 2,635 |
| 固定 Hub B | 80 / 80 / 80 | 380.18 | 366 | 2,698 |
| 双 Hub B | 80 / 80 / 80 | 933.53 | 443 | 3,583 |

固定路由样本的 CAS 写约少 24%。固定单 Hub 后 p95 仍为 380.18–722.35 ms。后续继续测量两个进程竞争提交时的浪费与单进程批次等待，容量验收保留双 Hub 流量条件。

### 三成员回归

完整 Go 竞态回归通过，其中 Hub 包 189 项。三成员原生套件在五分钟总计时前通过 34 项。根据测试二进制的用例清单补跑余下 15 项，49 项原生用例全部通过。另逐项完成六次第三副本停机及再加入，覆盖租约接力、归档恢复、图谱回收、记忆索引、工作区历史和组合知识清理。构建、Go vet、集成标签 lint 和六份 OpenSpec 严格校验均通过。

## SQL 清单回执冻结与并发复验

PostgreSQL TLS 的真实双连接用例在清单确认已提交后让对端锁住项目行，再丢弃原响应。修复前原调用等至超时并返回 `COMMIT_UNKNOWN`。回读在一致性快照内核对并锁定当前凭证和项目 Owner 授权，继续检查凭证到期与原输入摘要，移除对项目写锁的依赖。对端仍持锁时，原调用和独立回执查询均返回同一响应。原 Owner 被撤权后无法取得回执。

SQLite 在源库冻结后重放原确认和原冲突，保持各一条事件并拒绝同键改参和新确认。PostgreSQL → MongoDB 实际回迁夹具通过 HTTP 验证源端冻结后的原确认与冲突读取和重放。新确认被停写栅栏拒绝且查不到回执，其他待回写项保持原样。

## 清单回写提交对账

2026-12-06（北京时间）。SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）及 MongoDB 8.0.32 三成员 TLS 副本集（BSON 030）使用独立连接或客户端复验。故障发生在数据库提交层。确认与冲突均使用同一个既有 `confirmation_id` 和原报告指纹查询回执。

| 场景 | 结果 |
| --- | --- |
| 冲突报告已提交，写入应答丢失 | 三库均恢复原冲突报告，保留待回写项。 |
| 确认已提交，写入应答丢失 | 三库均从新事务恢复原确认。队列只结算一次。 |
| 确认提交前失败 | 返回 `COMMIT_UNKNOWN`。另一实例仍读取到获批项，等待按原参数确认。 |
| 从另一实例重放原报告或更改文件摘要 | 原参数重放成功，改参返回 `CONFLICT`。后续确认保留。 |
| PostgreSQL 已提交后撤销 Owner 项目权限 | 返回 `FORBIDDEN`。重新授权后的 Owner 可按原 ID 查询持久化回执。 |

PostgreSQL TLS 夹具在真实 `tasks.md` 中只勾选获批项。SQLite 的失败确认保留队列且没有 `spec_synced` 事件。MongoDB 在拒绝提交和多数派已提交后返回写关注错误两种场景分别观察到原状态和原回执。跨实例重放后仍只有一条冲突事件和一条确认事件。ScyllaDB 的对应恢复已有独立验收。 [任务交接审核与回写断连](#scylladb-任务交接审核与回写断连验收)

定向入口为 `TestWritebackOutbox_ApprovalAndConfirmationCommitWithDelivery`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback` 和 `TestMongoLiveReconciliation/writeback_recovers_its_committed_proof`。其余领域写入与真实企业通知送达继续由 2.2 和 2.3 跟踪。

同一 Hub 构建的 SQLite、PostgreSQL、MongoDB 和 ScyllaDB 同机双 Hub 合同合计 28 项通过，0 失败，0 跳过。PostgreSQL 另从 SQL 050 的历史构建验证升级与双向切换。MongoDB CLI 在实际 `tasks.md` 上验证确认应答丢失后的同键重试，文件只改变一个复选框。

Go Hub 189 项竞态用例与其余 Go 包通过。SQLite 并发启动用例在与多个真库测试同跑时返回 `SQLITE_BUSY`，同一竞态二进制隔离复验通过。构建、Go vet、带真库标签的变更 lint 和六份 OpenSpec 严格校验通过。

## OpenSpec 分段上传与预览提交对账

2026-12-06（北京时间）。使用 SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）及 MongoDB 8.0.32 三成员 TLS 副本集（BSON 030）。两个独立连接或客户端分别写入和读取。三库在真实事务提交后注入应答丢失，复验从当前 Owner 快照恢复原上传与预览。

| 场景 | 实测结果 |
| --- | --- |
| 上传已提交，预览尚未建立 | PostgreSQL 和 MongoDB 核对已保存的原文件内容，返回原确认。 |
| 上传已提交，另一 Hub 随后完成预览 | SQLite 从原暂存的预览关联确认原文件；已清理的上传副本保持为空。 |
| 预览已提交，应答丢失 | 三库均返回原预览 ID 和文件摘要。PostgreSQL 与 MongoDB 的编译计数核对原事务各执行一次编译。 |
| 提交前拒绝上传或预览 | PostgreSQL 和 MongoDB 返回 `COMMIT_UNKNOWN`。上传与预览状态符合事务未提交的结果。 |
| 请求取消后由另一 Hub 重放 | SQLite 保留不确定结果，另一实例按原坐标取回提交结果。同一暂存路径更改正文返回 `CONFLICT`。 |

定向入口为 `TestPlanStage_RecoversLiveRequestFromOriginalCommittedState`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback/staged_OpenSpec_commit_loss` 和 `TestMongoLiveReconciliation/staged_OpenSpec_recovers_committed_files_and_preview`。ScyllaDB 已有对应提交应答丢失的分段验收。 [ScyllaDB 分段导入与回执恢复](#scylladb-分段导入与回执恢复验收)

同一 Hub 二进制的四库同机双 Hub 合同各通过 7 项。PostgreSQL 完整 TLS 迁移、SQL 050 历史构建升级和双向切换通过。实际 CLI 在超过 2 MiB 的包导入中重试已提交但断开的 HTTP 操作，最后发布一份包含全部文件的计划。SQLite 取消用例直接核对实际请求上下文，独立验证另一实例可重放提交结果。

Go Hub 190 项竞态用例、其余 Go 包、构建、Go vet、带集成标签的变更 lint 及六份 OpenSpec 严格校验通过。SQLite 并发启动用例单独运行，其余用例分批验证。

## OpenSpec 直接预览回执

2026-12-06（北京时间）。SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）、MongoDB 8.0.32 同机三成员 TLS（BSON 030）及 ScyllaDB 同机单节点（CQL 004）共用预览回执协议。回执关联原变更、预览 ID 和清单 SHA-256。生成预览与回执在同一提交完成。

| 场景 | 实测结果 |
| --- | --- |
| 无请求 ID 的 SQLite 预览提交后丢失应答 | 对端先发布两版，原 HTTP 请求仍取回版本 0 的预览。改动前同一夹具返回 HTTP 500。 |
| 请求取消后换实例 | SQLite 持有原请求 ID 的新请求在计划推进到版本 2 后取回版本 0 的预览。同键异参返回 `CONFLICT`，未新增待审核导入冲突。 |
| 提交结果未知 | PostgreSQL 真实提交后丢弃应答，对端发布两版后取回原预览。MongoDB 三成员夹具注入多数派提交应答丢失，随后对端推进两版并重放原回执。两库都复验提交前失败没有可返回的预览。 |
| ScyllaDB 租户根已发布后丢失应答 | 对端在恢复期间发布两版。带键和无键的原调用均返回原预览，首次调用各编译一次。带键调用跨连接复用原回执，异参拒绝，项目只有两条发布事件。 |
| 数据库切换 | SQLite 与 PostgreSQL、MongoDB 与 PostgreSQL 双向切换后按原请求 ID 读取原预览。ScyllaDB 冻结并切换到 PostgreSQL 后同样读回原版本。 |
| 客户端 | CLI 的 `-import-request-id` 在真实 HTTP 断开后以相同请求体对另一实例重试。MCP Owner 重放返回原预览，只读凭证返回 `FORBIDDEN`，同键异参返回 `CONFLICT`。 |

紧凑请求可通过 REST 的 `POST /api/hub/v1/openspec/import/preview` 或 MCP 的 `preview_openspec` 提交。需要基于当前计划重新预览时使用新请求 ID。预览应用仍校验预期版本与清单摘要。

同一 Hub 二进制的四库合同各通过 7 项，合计 28 项通过、0 失败、0 跳过。二进制 SHA-256 为 `90e7e9cae7f6fe4384d25d4d99f13351f88ddc79ad31d9972e3d0038fac66a3a`。此处记录的是本地隔离环境的真库结果。

定向证据来自 `TestInlinePlanPreview_`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback`、`TestMongoLiveReconciliation`、`TestLiveScyllaTenantReconcilesInlinePreviewAfterPlanVersionAdvances`、`TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections`、`TestLiveScyllaPostgresTransfersPlanWorkspace` 及 MongoDB 的 `MANTIS_MONGO_RETURN_SEAL_ONLY=1` 夹具。

## OpenSpec 发布回执

2026-12-06（北京时间）。SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）、MongoDB 8.0.32 同机三成员 TLS（BSON 030）和 ScyllaDB 同机单节点（CQL 004）在预览应用时检查导入 ID、清单摘要和预期版本。各库按原坐标取回持久化的发布结果。

| 场景 | 实测结果 |
| --- | --- |
| 第一次发布提交后丢失应答，对端已发布第二版 | 从原导入 ID 取得第一版的任务及文档回执。原任务 ID 保留，第二版仍有效。改动前 SQLite、PostgreSQL 和 MongoDB 的原调用返回 `COMMIT_UNKNOWN`。 |
| 提交前失败 | PostgreSQL 与 MongoDB 保留 `COMMIT_UNKNOWN`，没有把预览当成已发布结果，也没有再次编译。 |
| 请求取消 | SQLite 保留 `COMMIT_UNKNOWN`。新请求携带原参数，在另一连接上读回第一版。 |
| 提交后撤销 Owner 授权 | PostgreSQL 拒绝恢复响应。有效 Owner 可读取已提交的原发布结果。 |
| 项目状态与事件 | SQLite 和 PostgreSQL 核对两条计划发布事件、同一个任务 ID 与第二版文档。ScyllaDB 复验同一提交发布计划、文档和事件，重放保留原版本和最新版本。 |

HTTP `POST /api/hub/v1/openspec/import/apply` 和 MCP `apply_openspec` 共用发布逻辑。适配器在恢复期间仅查找原回执。客户端收到 `COMMIT_UNKNOWN` 时可按同一导入 ID、清单摘要和预期版本重试。

定向证据为 `TestPlanPublication_`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback`、`TestMongoLiveReconciliation` 和 `TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances`。四库同机双 Hub 合同各通过 7 项。二进制 SHA-256 为 `4260213c74b2bd2059469a2d91ec6cd12e11af0e6886dad5d409f8ad39525592`。

## OpenSpec 暂存与审核断连对账

2026-12-06（北京时间）。SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）、MongoDB 8.0.32 同机三成员 TLS（BSON 030）和 ScyllaDB 同机单节点（CQL 004）以原请求 ID 核对暂存创建和冲突审核。在实际事务或租户根提交后注入应答丢失。

| 场景 | 实测结果 |
| --- | --- |
| 暂存创建已提交，另一实例先发布新计划 | SQLite、PostgreSQL、MongoDB 的原调用取回首次创建的暂存 ID，原项目只有一条暂存创建事件。 |
| 审核已提交，另一实例再次记录同一冲突 | SQLite、PostgreSQL、MongoDB 返回原审核确认，冲突仍留在待审列表，审核事件只产生一次。 |
| 提交前拒绝 | PostgreSQL 和 MongoDB 保留 `COMMIT_UNKNOWN`。未保存暂存，原待审冲突仍在，完整演练中的项目事件数符合预期。 |
| 请求取消后换连接 | SQLite 用取消的实际调用上下文复验未知提交。使用原请求 ID 重放能查回暂存和原审核确认，另测同键异参返回 `CONFLICT`。 |
| ScyllaDB 租户根恢复 | 两条 CQL 会话分别推进提交头和读回原暂存与审核。分段导入、历史回执和冲突再次出现的整组测试保留六条预期事件。 |

调用方使用 `POST /api/hub/v1/openspec/stages` 或 `POST /api/hub/v1/openspec/import/conflicts/review` 时可以提供稳定的 `request_id`。MCP 暂存创建及审核共用同一处理逻辑。Hub 先校验当前 Owner 权限，恢复步骤只读取匹配请求参数的回执。

真库定向验证覆盖 `TestPlanStageCreation_`、`TestPlanImportReview_`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback`、`TestMongoLiveReconciliation` 和 `TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances`。同一 Hub 二进制的四库合同各通过 7 项。二进制 SHA-256 为 `1149813ecb4640a7927eda58195d52dbee7d606fc631095a2c91b34b5c0f8e92`。

## 单文件清单断连恢复

2026-12-06（北京时间）。在 SQLite 3.51.2 WAL（SQL 059）、PostgreSQL 16.15 TLS（SQL 057）、MongoDB 8.0.32 同机三成员 TLS（BSON 030）及 ScyllaDB 同机单节点（CQL 004）验证。首批清单含 48 个任务，原响应跨多个回执分片。首笔提交后丢失应答，另一实例在原调用检查回执前提交第 49 个任务。

| 验收场景 | 实测结果 |
| --- | --- |
| SQLite、PostgreSQL、MongoDB 恢复原请求 | 原请求返回完整的 48 个任务。权威计划保留版本 2 和第 49 个任务。两次有效导入各保留一条项目事件。 |
| ScyllaDB 更换 CQL 会话 | 原调用复原 48 个任务，另一会话仍保留第 49 个任务。权威根中读取并验证第二个响应分片。 |
| 提交前拒绝 | PostgreSQL、MongoDB 返回 `COMMIT_UNKNOWN`。查询确认计划未创建任务。 |
| SQLite 请求取消 | 另一连接用同一请求 ID 恢复原任务列表。同键异参和非 Owner 请求继续拒绝，当前领取状态保留。 |
| CLI 应答断开 | 传入 `-import-request-id` 后，CLI 重发一次相同的 HTTP 请求体，取回原任务确认。 |

改动前，SQLite HTTP 请求返回 503。PostgreSQL 和 MongoDB 的原调用在底层已提交时同样返回 `COMMIT_UNKNOWN`。修复沿用原回执头、分片及摘要，在恢复路径读取和验证原提交证明。

同一可执行文件在四库同机双 Hub 存储合同中各通过 7 项。二进制 SHA-256 为 `20079252c38c124cf02b314f6f89fdf99d68db761dc9e92c1c7e0c2a00f29dc2`。定向验证包括 `TestChecklistImport_RecoversFragmentedReceiptAfterPeerReimports`、`TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback`、`TestMongoLiveReconciliation`、`TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances` 和 `TestImportChecklist_RetriesExactKeyedRequestWhenResponseIsLost`。

## MongoDB 任务与租约写入断连恢复

2026-12-06（北京时间）。MongoDB 8.0.32 同机三成员 TLS 副本集（BSON 030），使用独立 MongoDB 客户端模拟两个 Hub。由真实副本集提交原事务，在应答送达前注入多数派提交应答丢失。旧实现的八类调用返回 `COMMIT_UNKNOWN`。当前实现读回原请求的已提交回执。

| 操作 | 提交应答丢失后的对端操作 | 验收结果 |
| --- | --- | --- |
| 批量建单 | 再创建一项 | 原请求返回两项原任务及其顺序，权威列表保留第三项。 |
| 编辑、依赖、排序 | 再编辑、删除已加依赖、重新排序 | 取回首次修改的回执，保留第二次修改、依赖移除和最新队列顺序。 |
| 笔记、检查点、心跳 | 新增后续笔记、保存第二版检查点、上报新模型 | 完整重放原响应，保留后来发生的进度、版本和模型。 |
| 释放 | 再次领取 | 返回原释放确认，接手者的租约和代次仍有效。 |
| 权限 | 提交后撤销原 Agent | 恢复返回 `UNAUTHORIZED`。Owner 仍能读取已提交修改。 |

提交前注入拒绝时，批量建单保留 `COMMIT_UNKNOWN`，库中任务和事件均未变化。发起请求在提交应答丢失时被取消，同键跨实例重试仍返回已提交的批次与原依赖。同键改动输入返回 `CONFLICT`。笔记、检查点和心跳的缺失回执测试检查恢复只发出授权与回执查询，并结束该快照事务。

证据见 `TestMongoLiveReconciliation/task_and_worker_write_receipts_survive_commit_reply_loss` 及同一真库套件的取消与提交前失败用例。记录的任务、项目事件、检查点版本、在线状态及租约变更与各自回执一并提交。

四库同机双 Hub 合同各通过 7 项。统一 Hub 二进制 SHA-256 为 `eae4b5c87c9bb130b15385ea9c7b9f5f3e4d56e6344be9f3b45cdb52cef1b82f`。

## MongoDB 领单交接与审核断连恢复

2026-12-06（北京时间）。MongoDB 8.0.32，BSON 030，同机三成员 TLS 副本集。两个独立客户端完成请求和对端状态推进。在多数派提交应答处注入一次错误。原实现下列五项均把已提交结果报告为 `COMMIT_UNKNOWN`。

| 场景 | 复验结果 |
| --- | --- |
| 带请求 ID 的领单提交后丢失应答 | 原租约仍有效时返回同一凭证及代次。对端领取另一项任务后，两次领单各只产生一条事件。 |
| 原租约已释放并由新代次接手 | 恢复返回 `LEASE_LOST`，既有接手租约继续有效。 |
| 交接提交后应答丢失，对端已批准 | 返回原待审状态、提交版本及检查点。当前任务保持审核通过。 |
| 交接已提交，第二笔续领提交后应答丢失 | 从独立加密回执恢复原续领凭证与代次，两笔提交各只产生一条事件。 |
| 批量审核中的返工提交后应答丢失 | 返回该项原返工结果。对端重新领单并再次送审后，更高提交代次保持待审。 |

原领单、交接续领与审核遇到提交前拒绝且查不到回执时，保留 `COMMIT_UNKNOWN`。定向单元测试检查恢复只读权限和回执。原有批准用例继续核对通过状态、项目事件、回执与 OpenSpec 回写意图在同一事务生效。此轮保持 MongoDB 目录版本 030。

同一 Hub 二进制在四库本地合同各通过 7 项。二进制 SHA-256 为 `03a65d40687bf4de65a0d18060b69ddc5734e699e962bb2d75a2790c6021f32e`。Mantis Hub 197 项 Go 竞态用例通过。跨主机拓扑和托管 CI 仓库门禁继续验收。

## MongoDB 恢复票据签发与兑换断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立 MongoDB 客户端模拟两个 Hub。故障注入区分事务已提交但应答丢失，以及提交前拒绝。

| 场景 | 复验结果 |
| --- | --- |
| 原签发已提交，对端随后写入检查点 | 原请求恢复同一张加密票据和到期时间，保留较新的检查点。 |
| 原签发已提交，对端签发替代票据 | 原请求返回 `LEASE_LOST`，替代票据可按自己的请求 ID 重放。 |
| 原兑换已提交，对端用新租约写入检查点 | 从原兑换记录恢复同一份新租约。旧租约不能再写检查点，现有代次仅推进一次。 |
| 原兑换已提交，对端撤销 Agent | 原调用返回 `UNAUTHORIZED`，无租约凭证。 |
| 签发与兑换分别在提交前被拒绝 | 两次均保留 `COMMIT_UNKNOWN`，未提交状态及项目事件保持原样。随后显式重试，各产生一条事件。 |

签发回执使用原任务、Agent、凭证及申请时的租约代次。兑换在任务内持久化无明文凭证的响应，读取时核对当前权限、票据摘要、授权代次、有效期及旋转后的租约。无请求 ID 的旧签发入口沿用原调用合同。证据见 `TestMongoLiveReconciliation/recovery_tickets_survive_commit_reply_loss` 和 `TestMongoRecoveryRotatesLeaseAndReplaysOnce`。

同一 Hub 二进制在四库本地合同各通过 7 项，合计 28 项，0 失败、0 跳过。SHA-256 为 `7eeded3539b259723a4261752b94ab3c3f1ee2a2bde82e943c39dfd97e20a801`。197 项 Hub Go 竞态用例通过。ScyllaDB 另复验 `TestLiveScyllaTenantRecoveryPreparationChecksCurrentTicketAfterReplyLoss`。

## MongoDB 身份凭证与项目授权断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立 MongoDB 客户端复验七类写入。故障注入区分多数派提交已生效但应答丢失，以及提交前拒绝。

| 场景 | 真库复验结果 |
| --- | --- |
| 创建 Agent、独立凭证签发和主凭证轮换 | 各恢复原已提交的身份、凭证或代次。并发创建的其他 Agent 与之后签发的独立凭证保留。 |
| 签发后的凭证已撤销，或主凭证已经被替换 | 原请求返回 `CONFLICT`，不返回旧凭证。替代主凭证仍可按自己的请求 ID 查询。 |
| 主凭证续期后，对端再次续期 | 返回第一次续期的元数据。凭证目录保留之后的到期时间。 |
| 独立凭证撤销、Agent 停用 | 恢复原确认。原凭证无法认证，之后签发或重新激活的凭证继续有效。 |
| 项目授权修改后，对端提交更高版本 | 返回原授权版本和范围。当前项目授权保持新版。 |
| 签发在提交前被拒绝 | 保留 `COMMIT_UNKNOWN`，未生成项目事件。显式重试后只写入一次。 |

所有对账重新检查当前 Owner 权限，再读取按原请求标识与参数指纹保存的回执。旧调用已成功但之后被覆盖时，只返回适用的历史回执或拒绝过期凭证。找不到回执时保留提交不确定状态。现有加密回执、权限校验及事务边界均用于测试，未引入新的 MongoDB 目录版本。定向结果见 `TestMongoLiveReconciliation/credentials_and_grants_survive_commit_reply_loss`。提交前拒绝的单元测试同时核对快照中的命令序列只读。

同一 Hub 二进制的四库本地合同合计 28 项通过，0 失败、0 跳过。SHA-256 为 `1ee1d54c97b3701e8a42d22babe75ada9a5303d858367f9113ff4c43c4209684`。197 项 Hub Go 竞态用例通过。ScyllaDB 另通过凭证命令的租户根推进及回执恢复复验。

## MongoDB 邀请与 Agent 注册断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。独立客户端在多数派事务应答丢失后核对原回执，另一客户端负责推进状态。故障夹具另外覆盖原事务在提交前遭拒绝的情况。

| 场景 | 真库复验结果 |
| --- | --- |
| 带键签发邀请，或签发后邀请已被使用 | 未用的邀请返回原代码和期限。已使用的邀请返回 `CONFLICT`。 |
| 直接注册激活 Agent | 从原邀请、请求 ID 和证明恢复同一凭证。错误证明及轮换后重取旧主凭证均返回 `UNAUTHORIZED`。 |
| 提交审批注册申请 | 恢复原申请编号，对端之后审批的状态继续有效。 |
| Owner 通过审批 | 恢复原审批结果，对端随后领取凭证产生的已领取状态继续有效。 |
| 领取凭证后重取结果 | 主凭证仍有效时恢复原凭证。另一实例完成轮换后返回 `CONFLICT`，即使原凭证仍处宽限期。 |
| 提交注册或领取凭证在提交前遭拒绝 | 保留 `COMMIT_UNKNOWN`，不新增项目事件。按原参数显式重试后各完成一次写入。 |

九项真库故障用例通过。八项提交后断连用例在旧实现中均复现 `COMMIT_UNKNOWN`。沿用既有邀请和注册协议、加密回执、证明校验、当前凭证验证及 MongoDB 目录版本。证据见 `TestMongoLiveReconciliation/enrollment_and_registration_survive_commit_reply_loss`。

同一 Hub 二进制四库本地合同共通过 28 项，0 失败、0 跳过。SHA-256 为 `539707c0d48ab35d048efe4cf4b74e8f6a7f0074b4ac0451d472f84709c8dcfa`。197 项 Hub Go 竞态用例通过。ScyllaDB 另通过注册命令在租户根推进后的真库断连恢复测试。

## MongoDB 后台过期批次断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立客户端复验定时租约回收和注册过期。应用按自己的批次标记和首条项目事件的坐标确认已提交的计数。

| 场景 | 复验结果 |
| --- | --- |
| 两个租约的回收已提交但应答丢失 | 对端 Agent 抢先领取其中一项任务后，原调用返回 2。接手租约保持生效。两条回收事件和一条接手事件各出现一次。 |
| 原注册过期批次已提交，对端处理另一项目 | 原调用和对端各确认 1 条注册过期，两项目各保留一条过期事件。 |
| 原租约回收提交前被拒绝，对端随后处理同一批任务 | 原调用保留 `COMMIT_UNKNOWN`，计数为 0。对端确认 2 条真实回收。 |
| 原注册过期提交前被拒绝，对端随后处理同一申请 | 原调用保留 `COMMIT_UNKNOWN`，计数为 0。对端确认 1 条过期。 |

批次标记只保存在首条事件的 BSON 封装。事件列表仍使用原事件形状，原有无标记事件继续可读。对账只读查询首条原事件，后续写入继续有效。领单路径中的内联回收仍随领单事务执行。真库故障见 `TestMongoLiveReconciliation/background_expiry_batches_survive_commit_reply_loss`。

同一 Hub 二进制的四库本地合同合计通过 28 项，0 失败、0 跳过。SHA-256 为 `e07849edb41439b1ebf9c7a49d78b63930b004ee6f52d123160f8cd3358d3ba0`。197 项 Hub Go 竞态用例通过。ScyllaDB 另通过接手后确认租约回收及另一项目继续执行过期扫描的真库用例。

## MongoDB 项目仓库与分支设置断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。双客户端以多数派事务应答故障复验带请求 ID 的四类配置写入。

| 场景 | 真库复验结果 |
| --- | --- |
| 项目已成功创建，对端随后绑定仓库 | 恢复原项目及依赖策略，保留后续仓库。 |
| 仓库绑定已提交，对端随后绑定另一仓库 | 恢复原仓库标识及 Git 坐标，两条绑定均保留。 |
| 分支清单已提交，对端发布新的默认分支及版本 | 恢复原清单、默认分支及版本。当前清单保留更新后的默认分支及删除结果。 |
| 分支授权已提交，对端撤销授权 | Owner 读回原版本。Agent 仍无法读取已撤销的分支，当前授权版本保持有效。 |
| 仓库绑定与清单发布分别在提交前遭拒绝 | 返回 `COMMIT_UNKNOWN`，两项均无未提交结果或事件。按原参数显式重试后各写入一次。 |

对账只读检查当前 Owner 权限和原请求回执。真库验证四项提交后应答丢失在旧版本均返回 `COMMIT_UNKNOWN`，新版本通过全部五个场景。证据见 `TestMongoLiveReconciliation/project_and_repository_writes_survive_commit_reply_loss`。

同一 Hub 二进制的四库本地合同合计通过 28 项，0 失败、0 跳过。SHA-256 为 `085239a0ba9e6e0793790feaf1a8fddacf2d0c3058d6e153bab049b7ee081856`。197 项 Hub Go 竞态用例通过。ScyllaDB 另通过分支授权并发替换和权限边界复验。

## MongoDB 规则写入断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。独立数据库客户端注入多数派提交应答错误，复验规则集创建、草稿、发布、绑定、委托授权、项目变量、覆盖项、同步回执及旧式规则发布和绑定。

| 场景 | 真库复验结果 |
| --- | --- |
| 创建规则集与委托编辑草稿 | 写入应答丢失时返回原规则集或原草稿版本。后续草稿继续有效。 |
| 编辑成功后委托已撤销 | 恢复调用返回 `FORBIDDEN`，Owner 仍可见已提交的草稿。 |
| 发布版本、绑定规则集、修改委托授权 | 返回原发布版本或配置回执。后续发布、解除绑定或撤权继续有效。 |
| 修改项目变量与规则覆盖项 | 返回各自的原版本和内容。对端之后写入的版本保持有效。 |
| 工作区规则同步 | 恢复原报告，保留较新的工作区报告。恢复过程未再次渲染清单。 |
| 旧式规则发布与绑定 | 返回原不可变规则和原固定版本。后续发布与跟随最新策略继续有效。 |
| 创建规则集的提交被拒绝 | 未发现原回执时保留 `COMMIT_UNKNOWN`。用户按相同参数显式重试才创建该规则集。 |

旧实现的 11 个提交后应答丢失场景均返回 `COMMIT_UNKNOWN`。新实现通过全部 12 项真库故障用例。发布与工作区同步另通过单元测试核对提交被拒绝后的只读命令。规则版本、适用项目事件及回执继续在原事务提交。证据见 `TestMongoLiveReconciliation/rule_writes_survive_commit_reply_loss`。

四库同一 Hub 二进制的本地存储合同共通过 28 项，0 失败、0 跳过。SHA-256 为 `0378ec9e6d3358233b03a27baf5db9e597be230bb4a3cb7eef67cdf1552dad8b`。197 项 Hub Go 竞态用例通过。ScyllaDB 另复验规则命令在租户根推进后的回执恢复及撤权。

## MongoDB 记忆文档与工作区文件断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。独立客户端复验写入已提交但应答丢失，以及提交前拒绝。涉及记忆写入与删除、文档写入、文件同步与冲突解决、固定版本、保留清理和搜索索引重建。

| 场景 | 真库复验结果 |
| --- | --- |
| 记忆写入后对端更新或删除 | 可见的原版本可恢复。原版本已经退休时返回 `NOT_FOUND`。 |
| 记忆删除后对端重建 | 原调用恢复原删除边界。后来重建的版本保持可读。 |
| 文档写入后对端更新或撤销写入者 | 恢复原文档元数据，保留新版本。撤权时返回 `UNAUTHORIZED`，Owner 仍可读取已提交版本。 |
| 文件同步与冲突解决 | 从同一请求恢复原文件头或解决结果。后续更新的文件头继续有效。 |
| 固定、保留清理及索引重建 | 返回原固定结果、删除数量或索引代次和计数。后续取消固定、文件写入或索引重建有效。 |
| 文档提交前被拒绝 | 保留 `COMMIT_UNKNOWN`，没有可见文档及项目事件。显式重试只提交一次。 |

旧实现的 10 个提交后应答丢失场景均返回 `COMMIT_UNKNOWN`。新实现通过 11 项真库故障用例。任务记忆单元测试继续检查原提交未确认时的只读命令。正文继续由原加密存储提供，删除后读取受当前墓碑保护。证据见 `TestMongoLiveReconciliation/knowledge_writes_survive_commit_reply_loss`。

同一 Hub 二进制的四库本地存储合同共通过 28 项，0 失败、0 跳过。SHA-256 为 `b4ee06ea254c64678504a625063e4d94456be9324850c8326c86dbba83546ee7`。197 项 Hub Go 竞态用例通过。ScyllaDB 另复验知识命令断连、撤权、删除后可见性及未确认写入。

## MongoDB 图谱构建与发布断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立客户端复验多数派提交后的应答丢失，并在对账前推进图谱状态。

| 场景 | 真库复验结果 |
| --- | --- |
| 准备提交后主分支推进 | 原调用恢复旧提交的构建 ID 和状态，默认分支继续指向新构建。提交前被拒绝的准备返回 `COMMIT_UNKNOWN`，保留待构建状态和项目事件游标。 |
| 失败上报后启动新构建 | 原调用恢复原失败原因，新尝试仍在构建。同请求改变失败原因返回 `CONFLICT`。 |
| 发布提交后对端发布更新图谱 | 原调用恢复原快照及当时的提升结果。默认查询读取新图谱，精确提交查询读取历史图谱。同键替换内容返回 `CONFLICT`。 |

旧实现的三个提交后应答丢失场景均返回 `COMMIT_UNKNOWN`。新实现通过全部三项用例，并核对项目事件数量及两份加密图谱解封后的内容。证据见 `TestMongoLiveReconciliation/graph_writes_survive_commit_reply_loss`。

同一 Hub 二进制的四库本地存储合同共通过 28 项，0 失败、0 跳过。SHA-256 为 `0c0be18ad10b56b66b26501958def35c18764a88fab789ebb6b83464f4642738`。197 项 Hub Go 竞态用例通过。ScyllaDB 另复验分支、构建和发布的 CQL 应答丢失恢复。

## MongoDB 执行派发与控制断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立 MongoDB 客户端复验多数派提交后应答丢失，并在对账前修改执行配置或推进任务状态。

| 场景 | 真库复验结果 |
| --- | --- |
| 绑定与自动派发策略 | 返回原绑定和原启用策略，后续版本及停用保持有效。缺少 Owner 权限返回 `FORBIDDEN`，同键异参返回 `CONFLICT`。 |
| 手工派发 | 未确认提交保留 `COMMIT_UNKNOWN`，任务队列和项目事件游标不推进。提交后按原输入恢复同一派发键和第一次尝试。 |
| 绑定停用或更新 | 背景执行准备创建运行时检查当前绑定。已停用或已替换的绑定拒绝授权新建运行。 |
| 取消、释放与重试 | 恢复原取消意图及原占用控制回执。第二次尝试用新执行键回传结果，原任务进入一次审核。 |

旧实现六个提交后应答丢失用例返回 `COMMIT_UNKNOWN`，已替换的 Runner 绑定错误通过启动检查。新实现七项复验通过，覆盖两种提交前拒绝、旧配置重放和后续运行状态。入口为 `TestMongoLiveReconciliation/Runner_commands_survive_commit_reply_loss`。

真实终端 Runner 的 `TestMantisMongoDBDispatch` 七项场景通过，覆盖成功、应答丢失、失败、取消、撤权、新建前封存和自动派发。ScyllaDB 同轮通过 `TestLiveScyllaTenantReconcilesRunnerCommandsAfterHeadAdvances`。

同一 Hub 二进制的四库本地存储合同通过 28 项，0 失败、0 跳过。SHA-256 为 `f0f8dd6a2ede18bb384b8811d2188dd17e4526fb03f7b74e2683bfee6608f674`。197 项 Hub Go 竞态用例通过。MongoDB 包的竞态测试在补齐单测的只读查询应答后复跑通过。

## MongoDB 身份上报与知识清理断连复验

2026-12-06（北京时间）。MongoDB 8.0.32，同机三成员 TLS 副本集，BSON 030。两个独立客户端验证 Agent 机器和模型上报，以及图谱对象清理的准备与结算。

| 场景 | 真库复验结果 |
| --- | --- |
| Agent 上报应答丢失 | 恢复原上报字段和确认时间，保留后续字段。同键异参返回 `CONFLICT`。提交前被拒绝时保留 `COMMIT_UNKNOWN`。 |
| Agent 凭证在恢复前被撤销 | 原调用返回 `UNAUTHORIZED`。Owner 可查看已提交的机器信息。 |
| 清理准备事务应答丢失 | 读取原准备批次后继续执行，外部对象只删除一次。 |
| 清理结算事务应答丢失 | 返回原结算计数。图谱对象列表和物理删除次数保持原值。 |
| 清理结算提交前被拒绝 | 保留原批次与 `COMMIT_UNKNOWN`，同请求可恢复已删除对象的原结算，不同请求返回 `CONFLICT`。 |

旧实现四个提交应答丢失场景返回 `COMMIT_UNKNOWN`。新实现按原请求读取回执或待结算批次。复现入口为 `TestMongoLiveReconciliation/Agent_presence_survives_commit_reply_loss` 和 `TestMongoLiveReconciliation/knowledge_retention_recovers_its_original_committed_batch`。

五项 MongoDB 真库用例通过。ScyllaDB 同轮通过身份上报、撤权、提交前清理拒绝和结算应答丢失四项用例。同一 Hub 二进制的四库本地存储合同通过 28 项，0 失败、0 跳过。SHA-256 为 `7280ce87fb9668755ade96b625f696f9385d9d147c98b81af9014e740c077274`。197 项 Hub Go 竞态用例通过。

## PostgreSQL 审核断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个独立连接池在 pgx 提交边界验证带请求 ID 的任务审核。

| 场景 | 真库复验结果 |
| --- | --- |
| 审核提交前被中断 | 返回 `COMMIT_UNKNOWN`，原送审版本和审核状态保留。没有审核事件或清单回写记录。 |
| 驳回应答丢失，随后对端重新送审并通过 | 原调用恢复第一次驳回的回执和任务详情。对端仍可读取已通过的第 2 个送审版本，回写队列只有该版本。同键更改决定返回 `CONFLICT`。 |
| 审核通过后移除 Reviewer 权限 | 原调用返回 `FORBIDDEN`，已提交的通过和回写队列可由当前授权方处理。 |
| 审核通过后原调用取消 | 保留 `COMMIT_UNKNOWN`。通过第二个连接池按原 ID 重放可恢复审核通过，项目事件和回写各一条。 |

旧实现在后续审批和 Reviewer 撤权两个场景都返回 `COMMIT_UNKNOWN`。新版三组真库子用例均通过，另验证既有批量审核的逐项授权与独立回写。入口为 `TestPostgresTaskReviews_ApprovalReworkAndWorkspaceWriteback/task_review_commit_loss`。

PostgreSQL 六项真实 Runner 场景通过。同一 Hub 二进制的四库本地合同通过 28 项，0 失败、0 跳过。SHA-256 为 `6f5e350ba9fd05c18321e2d1e7d007212903d8ca76d33c38cc2a0c45568f2ffd`。197 项 Hub Go 竞态用例通过。

## PostgreSQL 派发与控制断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个独立连接池在 pgx 提交边界分别验证丢失应答、同键异参和提交前中断。

| 场景 | 真库复验结果 |
| --- | --- |
| Runner 绑定和自动派发策略 | 读取原绑定版本与原启用策略。后续替换和停用生效。提交前中断没有绑定事件。 |
| 手工派发 | 取回第一次尝试的同一派发键和出站记录。提交前中断未占用任务，也没有出站记录。 |
| 创建平台运行前停用或替换绑定 | 旧绑定拒绝授权新运行。有效绑定可通过启动检查。 |
| 取消、释放和重试 | 恢复原取消意图和占用控制回执。第二次尝试使用新派发键并把同一任务送审一次。 |

旧实现的六个应答丢失用例返回 `COMMIT_UNKNOWN`，替换前的绑定仍可授权创建。新版七组真库子用例通过。入口为 `TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority/Runner_commands_survive_commit_reply_loss`。

PostgreSQL 的完整 TLS 迁移与双向切换脚本通过，含六项真实 Runner 场景。同一 Hub 二进制的四库本地合同通过 28 项，0 失败、0 跳过。SHA-256 为 `8d9b66f2eab486dbc7a5cddeab85a68bd8bf77bef293f10b935967f3e7ff7c1e`。197 项 Hub Go 竞态用例通过。

## PostgreSQL 领单接力与恢复票据复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个独立连接池在 pgx 提交边界注入故障。夹具通过数据库时钟令租约到期，再由另一 Agent 领取。

| 场景 | 真库复验结果 |
| --- | --- |
| 领单应答丢失或提交前中断 | 确认原领取凭证，提交前中断仍返回 `COMMIT_UNKNOWN`。同键改变筛选条件返回 `CONFLICT`。 |
| 领单后任务被接手 | 原调用返回 `LEASE_LOST`，另一 Agent 保有第二代租约。 |
| 原队列为空，随后增加任务 | 恢复空结果，新增任务保留待领。 |
| 交接后对端审核通过 | 原送审和检查点可恢复，当前任务保持通过。送审和审核事件各一条。 |
| 后续领单未确认，或已提交后被接手 | 未确认时等待原请求重试。已被接手时返回原交接和续领失效标记。 |
| 恢复票据签发和兑换 | 返回原票据和唯一一次轮换后的领取凭证。已消费的票据无法从签发回执重新领取。 |

旧实现七个已提交场景返回 `COMMIT_UNKNOWN`。新版八组真库子用例通过，覆盖提交前回滚及后续状态确认。入口为 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/lease_commands_survive_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换脚本通过，含六项真实 Runner 回归。同一 Hub 二进制的四库本地合同通过 28 项，0 失败、0 跳过。SHA-256 为 `4c4f6416314be28d1b82c2e1a184f4d5c50013eedcd976fb4a3417ca6a2869b3`。197 项 Hub Go 竞态用例通过。

## PostgreSQL 仓库与图谱断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个连接池在 pgx 提交边界复现应答丢失，第二连接池读取原提交，再写入后续状态。

| 场景 | 真库复验结果 |
| --- | --- |
| 项目创建和仓库关联 | 恢复原项目策略和仓库坐标，保留随后关联的第二个仓库。仓库同键异参返回 `CONFLICT`。 |
| 分支观测 | 提交前中断保留 `COMMIT_UNKNOWN`，事件计数为零。提交后应答丢失可恢复原清单与默认分支，后续默认分支仍保持当前版本。 |
| 修改分支权限 | 恢复原授权回执。第二连接池撤销授权后，Agent 的分支列表保持为空。 |
| 图谱准备及失败上报 | 恢复原构建或失败结果。分支推进和重新构建保持各自的后续目标。 |
| 图谱发布 | 恢复原发布结果。图谱存储仅在两次发布各写一次对象，默认分支和指定旧提交分别读取预期字节。同键改变图谱内容返回 `CONFLICT`。 |

用相同真库夹具复跑旧逻辑，七个已提交场景均返回 `COMMIT_UNKNOWN`。新版七组子用例通过，按场景验证适用项目事件计数。入口为 `TestPostgresGraphMaintenance_ProtectsReadersPublishersAndBackupCopies/repository_and_graph_writes_survive_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换脚本通过，含 6 项真实 Runner 回归。同一 Hub 二进制在四种本地真实数据库通过 28 项存储合同，0 失败、0 跳过。MongoDB 采用同机三成员 TLS 副本集，合同在主节点切换后执行。ScyllaDB 基础合同采用单节点。二进制 SHA-256 为 `19fbc54257898ed0d320c783ed0a72998851d511ee009dad762222121a0cfe25`。197 项 Hub Go 竞态用例通过。

## PostgreSQL 知识写入断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个独立连接池在 pgx 提交边界注入应答丢失。对端读取已提交的结果后写入新版本、执行撤权或变更保留状态。

| 场景 | 真库复验结果 |
| --- | --- |
| 记忆写入和删除 | 返回原版本或原删除回执，保留后来编辑及重建版本。同键异参返回 `CONFLICT`。已删除版本恢复时返回 `NOT_FOUND`，正文保持不可读。 |
| 文档上传 | 返回原版元数据，保留后来上传的新正文。写入后撤销凭证返回 `UNAUTHORIZED`。提交前中断保留 `COMMIT_UNKNOWN`，文档与项目事件在显式重试前为零。 |
| 搜索重建 | 读取原索引代次及计数，保留随后重建的两条搜索投影。 |
| 工作区文件同步与冲突审批 | 恢复原同步或审批结果。保留后续文件版本，审批事件只记录一次。 |
| 固定与文件版本清理 | 原固定回执恢复后，后续解除固定继续生效。清理恢复返回原删除计数，另一符合条件的版本仍保留。 |

增量真库夹具先复现 8 个旧逻辑失败场景。新版 11 组子用例通过，验证状态、适用事件和回执的一次提交。入口为 `TestPostgresGraphMaintenance_ProtectsReadersPublishersAndBackupCopies/knowledge_writes_survive_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换脚本通过，含 6 项真实 Runner 回归。同一 Hub 二进制在四种本地真实数据库通过 28 项存储合同，0 失败、0 跳过。MongoDB 合同在同机三成员 TLS 副本集主节点切换后执行，ScyllaDB 基础合同采用单节点。二进制 SHA-256 为 `3dead6e860b46c8dd40895dd852f2e7bd55a120319bd8996b11c0f53a6dd3004`。

Hub Go 竞态用例 197 项按同一测试二进制核对。首次并行运行达到套件时限，共确认 165 项通过。对未完成项和首次超时的事件流用例补跑，共确认 32 项通过，0 跳过。另有 13 个 Go 包完成相同竞态入口。

## PostgreSQL 身份上报与知识清理断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两组用例通过两个连接池和独立维护会话在 pgx 提交边界注入故障。

| 场景 | 真库复验结果 |
| --- | --- |
| 组合清理准备应答丢失 | 确认准备记录后在第二个维护会话处理原批次，删除原图谱对象及原文件版本。保留后来变得符合回收条件的图谱对象和文件版本。 |
| 组合清理结算应答丢失 | 在另一会话持有图谱维护锁时仍能回读原统计，保留后来创建的对象。准备事件和完成事件各一条。 |
| 准备或结算提交前中断 | 准备回滚时原文件与对象保持，准备事件为零。结算回滚时保留待处理批次，原请求可结算已删除对象，另一请求返回冲突。 |
| 仅清理文件的准备提交 | 第一次提交即已结算时，可恢复原文件清理数量，不产生图谱待处理批次。 |
| Agent 机器和模型上报 | 提交前中断保持原字段。提交后断连可读取原字段与确认时间，后续上报仍有效。同键异参冲突，轮换原凭证后返回 `UNAUTHORIZED`。 |

旧逻辑分别复现结算、准备和 Agent 上报已提交后返回 `COMMIT_UNKNOWN`。新版 7 项真库子用例通过，入口为 `TestPostgresGraphMaintenance_ProtectsReadersPublishersAndBackupCopies` 的 `retention_commit_reply_loss` 和 `presence_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换脚本通过，包含 6 项真实 Runner 回归。同一 Hub 二进制的四库本地合同共 28 项通过，0 失败、0 跳过。MongoDB 合同在同机三成员 TLS 副本集主节点切换后执行。ScyllaDB 基础合同采用单节点。二进制 SHA-256 为 `32f75ae5ddcd66d03c27c971c54c884acf4c28e628a94a46d3bd5f6f610c6567`。

Hub Go 竞态用例 197 项中，196 项通过，1 项在 SQLite 启动测试返回 `SQLITE_BUSY`。另有 13 个 Go 包的竞态入口检查通过。


## SQLite 并发启动回归

2026-12-06（北京时间）。当前构建的 `TestHubMigration_ConcurrentStartupRecordsHistoryOnce` 使用八个独立连接打开同一份 SQLite 数据库。首轮在 SQL 008 旧库启动失败，独立复跑在空库启动失败。失败连接均返回 `SQLITE_BUSY`。

用上一发布 `7610e435` 的同一竞态测试二进制独立复跑，SQL 008 旧库同样返回 `SQLITE_BUSY`。当前变更涉及 PostgreSQL。OpenSpec 2.5 恢复待验收，等待 SQLite 空库和旧库并发启动重新稳定通过。

## SQLite 并发启动与迁移修复

2026-12-06（北京时间）。SQLite 3.51.2，SQL 059。使用较短的测试忙等待和真实持锁连接分别复现迁移获取写锁失败、已升级实例审计占用写事务。修复后启动仅重试尚未开始的写事务，支持调用取消并保留普通业务的忙等待。已就绪库的内容与密钥核对使用已提交的 WAL 读快照。

| 场景 | 本次构建结果 |
| --- | --- |
| 八进程启动空库 | 八个独立 Hub 进程均通过 HTTP 就绪。SQL 001–059 各记录一次。 |
| 八进程升级 SQL 008 | 另一连接持有写事务 7 秒。释放后八进程均就绪，保留原 8 条账本，SQL 009–059 各记录一次。 |
| SQL 008 含旧文档和记忆 | 同样持锁 7 秒后完成八进程升级。全部进程通过 HTTP 读取同一份旧文档和记忆，保留旧项目与原账本。 |
| 已升级库保持另一写锁 | 八进程通过就绪和存储身份检查。已有 59 条账本保持原样，新增记录为零。 |
| Makefile 安装与升级 | 初始化空库到 SQL 059，重复升级账本相同。旧库升级保留原 8 条记录及旧项目，破坏 checksum 后状态审计拒绝通过。 |

八个独立连接同时启动空库和 SQL 008 各复验三轮，三轮均核对目标账本及只记录一次。另验收等待窗口中的调用取消、取消后版本不变及已升级库的只读就绪检查。实际启动和 Makefile 验收使用同一 Hub 二进制，SHA-256 为 `9daa71e105f32355f54a370a84f227df4b6bf3f8745f021f2988c1e45a8bdc91`。

Hub Go 竞态用例 199 项通过，0 失败、0 跳过。另有 13 个 Go 包通过竞态入口检查。PostgreSQL 完整 TLS 迁移、双向切换及 6 项真实 Runner 回归通过。同一发布二进制的四库本地合同共 28 项通过，0 失败、0 跳过。

## PostgreSQL 凭证与项目授权断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。通过两个独立连接池在 pgx 提交边界注入故障，再通过另一连接池更新对象或当前授权。

| 场景 | 真库复验结果 |
| --- | --- |
| 创建 Agent | 原初始主凭证可恢复且只记录一次创建。主凭证被替换后返回 `CONFLICT`。Owner 凭证撤销后返回 `UNAUTHORIZED`。 |
| 独立凭证签发 | 可恢复仍有效的原凭证，保留后续单独签发的凭证。后来被撤销的原凭证不再返回。提交前中断未添加凭证或审计，显式重试才实际签发。 |
| 主凭证轮换和续期 | 恢复原轮换结果及宽限期限。已被替换的主凭证即使仍在宽限期间也无法从回执取回。恢复原续期后保留后来延长的有效期。 |
| 单枚撤销和停用 | 返回原撤销或停用确认，后续签发和 Agent 再激活仍有效。改变撤销目标返回 `CONFLICT`。 |
| 项目授权 | 返回原启用修订。随后撤销的授权仍为停用版本，绑定该项目的凭证保持撤销。 |

旧逻辑七类已提交请求均复现 `COMMIT_UNKNOWN`。新版 12 项真库子用例通过。入口为 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/credential_commands_survive_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换通过，包含 6 项真实 Runner 回归。同一发布二进制的四库本地合同通过 28 项，0 失败、0 跳过。MongoDB 合同在同机三成员 TLS 副本集主节点切换后执行。ScyllaDB 基础合同采用单节点。Hub SHA-256 为 `43d77829372feaeb1471dd15ad68bbca37e693b7ea63a4a7758ef1e3ec9a2c8d`。

Hub Go 竞态用例 199 项通过，0 失败、0 跳过。另有 13 个 Go 包通过竞态入口检查。

## PostgreSQL 邀请与 Agent 注册断连复验

2026-12-06（北京时间）。PostgreSQL 16.15，TLS `verify-full`，SQL 057。两个独立连接池在 pgx 提交边界注入故障，再由对端验证原回执和后续状态。

| 场景 | 真库复验结果 |
| --- | --- |
| 邀请签发 | 恢复原未用邀请码及期限，保留后续独立签发的邀请。对端消费原邀请后，签发恢复拒绝回读。 |
| 直接注册 | 同一邀请、请求及证明恢复原主凭证，换证明或用另一请求再次消费被拒。主凭证进入轮换宽限期后，旧凭证也不能从注册回执取回。 |
| 申请提交 | 取回原注册 ID，保留对端已批准的状态。错误证明及同键改名分别返回 `UNAUTHORIZED` 和 `CONFLICT`。 |
| 审批 | 还原原审批决定，保留对端已领证的状态。用同键改变决定返回 `CONFLICT`。 |
| 领证 | 返回原凭证与同一身份，重试带入的新候选凭证不生效。不同证明或另一请求被拒。主凭证被替换或原登记过期时拒绝回读。 |
| 提交前中断 | 申请和领证返回 `COMMIT_UNKNOWN`。申请未进入收件箱，领证保持已批准状态，候选凭证不能鉴权。显式重试后各自仅有一条对应事件。 |

旧逻辑的五类已提交命令均复现 `COMMIT_UNKNOWN`。新版 10 项真库子用例通过。入口为 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/registration_commands_survive_commit_reply_loss`。

PostgreSQL 完整 TLS 迁移与双向切换通过，包含 6 项真实 Runner 回归。同一发布二进制的四库本地合同通过 28 项，0 失败、0 跳过。MongoDB 合同在同机三成员 TLS 副本集主节点切换后执行。ScyllaDB 基础合同采用单节点。Hub SHA-256 为 `55e7b10f1246a9f9a86ded82a4f5b4814f353d993d223c82f73b4fe0fbf6d343`。

Hub Go 竞态用例 199 项通过，0 失败、0 跳过。另有 13 个 Go 包通过竞态入口检查。

## PostgreSQL 规则集写入断连复验

PostgreSQL 16.15、TLS `verify-full`、SQL 057。双连接池在 pgx 提交边界注入故障。旧代码的创建、草稿、发布和绑定四条正常写入路径均复现提交成功后返回 `COMMIT_UNKNOWN`。改动后的六项真库检查如下。

| 场景 | 结果 |
| --- | --- |
| 创建规则集 | 返回原作者和创建时间。同请求 ID 改名称返回 `CONFLICT`。 |
| 草稿写入 | 返回第一版回执。对端已写入的第二版保持有效。同请求 ID 改正文返回 `CONFLICT`。 |
| 发布规则集 | 返回原发布。两版分别保留各自冻结的草稿，项目各收到一次发布事件。同请求 ID 改发布说明返回 `CONFLICT`。 |
| 项目绑定 | 返回原固定发布与优先级。后续移除保持有效，项目事件仅有首次绑定和随后移除。同请求 ID 改为移除返回 `CONFLICT`。 |
| 草稿委托撤销 | 提交后对端撤销委托，原编辑者回读返回 `FORBIDDEN`。Owner 可读取已提交的草稿，草稿事件仅出现一次。 |
| 发布提交前中断 | 返回 `COMMIT_UNKNOWN`，当时没有发布版本或事件。显式重试后创建第一版，保留冻结文件和一条项目事件。 |

复验入口为 `e2e/mantis/postgres-schema.sh`。其中 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/rule_sets_survive_commit_reply_loss` 包含上述用例。OpenSpec 2.2 和 2.3 继续跟踪其余规则写入、原子提交与真实投递回执。

本轮六项真实 Runner 回归和 199 项 Hub Go 竞态用例通过。SQLite 和 PostgreSQL 各通过七项本地 HTTP 存储合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `7eb829c95e1420cf1e027c96cd274985cd77939c2139f3edc094835cc607a16b`。

## PostgreSQL 规则管理写入断连复验

PostgreSQL 16.15、TLS `verify-full`、SQL 057。两个连接池在 pgx 提交边界注入中断。旧代码的项目变量、覆盖及委托三条路径均复现提交成功后返回 `COMMIT_UNKNOWN`。

| 场景 | 真库结果 |
| --- | --- |
| 项目变量 | 取回原显示名、变量和修订号。对端新修订保持有效。更换同键输入返回 `CONFLICT`。 |
| 覆盖规则 | MCP 委托编辑者取回原版本。对端 Owner 的新版本保留。同键异参返回 `CONFLICT`，REST 通道无相应委托时拒绝。 |
| 规则委托 | 取回原启用确认。对端撤销仍生效，编辑尝试被拒。启用和撤销各记录一条事件。同键更改启用状态返回 `CONFLICT`。 |
| 覆盖回执的授权 | 对端在提交后撤销委托，原调用者回读返回 `FORBIDDEN`。Owner 仍能读取已经提交的版本，对应事件仅一条。 |
| 变量提交前中断 | 保留 `COMMIT_UNKNOWN`，未产生新修订或事件。显式重试后确认唯一新修订和对应事件。 |

五项故障用例由 `e2e/mantis/postgres-schema.sh` 中的 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/rule_management_survives_commit_reply_loss` 复验。OpenSpec 2.2 和 2.3 继续跟踪旧式规则、规则同步和真实投递回执。

PostgreSQL TLS 安装、升级及双向切换复验通过。六项真实 Runner 回归和 199 项 Hub Go 竞态用例通过。SQLite 和 PostgreSQL 各通过七项 HTTP 存储合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `afea02bd68b4162d954a3039624dd036c591dad909a2fb9351596736cde8b975`。

## PostgreSQL 旧式规则与同步断连复验

PostgreSQL 16.15、TLS `verify-full`、SQL 057。两个连接池在 pgx 提交边界注入中断。旧代码的旧式发布、绑定和工作区同步三条路径均复现提交后返回 `COMMIT_UNKNOWN`。

| 场景 | 真库结果 |
| --- | --- |
| 旧式发布 | 核对原版本、正文及创建时间。对端发布第二版后，跟随仍选择新版本。同请求改正文返回 `CONFLICT`。 |
| 固定或跟随绑定 | 取回原固定版本与优先级。对端改为跟随后仍解析到其最新发布。同请求改优先级返回 `CONFLICT`。 |
| 工作区同步 | 对端发布新规则后，原工作区先显示过期，经重新同步进入第二个修订。回读第一份请求保留第二个修订与摘要。同请求改摘要返回 `CONFLICT`。 |
| Agent 凭证轮换 | 在原同步提交后轮换，旧凭证回读返回 `UNAUTHORIZED`。同一 Agent 的新凭证可读取原修订与回执。项目同步事件仅一条。 |
| 同步提交前中断 | 返回 `COMMIT_UNKNOWN`，工作区仍未上报，事件为零。显式重试后只确认一条修订和一条事件。 |

复验入口为 `e2e/mantis/postgres-schema.sh`。其中 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/legacy_rules_and_sync_survive_commit_reply_loss` 包含五项故障用例。OpenSpec 2.2 和 2.3 继续跟踪其余领域写入与真实投递回执。

新构建的 Hub、TypeScript SDK 和 MUI 管理台完成真实浏览器复验。两个工作区在发布后同时显示过期，CLI 依次重写各工作区的 `AGENTS.md`，管理台逐个清除对应提示。其他身份无法看到这两份同步回执。复验使用 `e2e/mantis/hub-realtime-ui.mjs` 的 `--rules-only`。

PostgreSQL TLS 安装、升级和双向切换通过。六项真实 Runner、199 项 Hub Go 竞态用例通过。SQLite 和 PostgreSQL 各通过七项真实数据库 HTTP 合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `b59b03ab09aec544f2f0551a19c07331a5d53d72be52c740c430f6bbfabc6396`。

## PostgreSQL 建单断连复验

PostgreSQL 16.15、TLS `verify-full`、SQL 057。两个独立连接池在 pgx 提交边界注入故障。旧实现对已提交的批次返回 `COMMIT_UNKNOWN`，即使对端已能读取原回执并修改任务。

| 场景 | 真库结果 |
| --- | --- |
| 批量建单 | 恢复两项任务的原 ID、顺序和批内前向依赖。对端后续编辑保持有效。只记录两条建单事件。同请求改参数返回 `CONFLICT`。 |
| 单项建单 | 恢复原单项格式的 ID、标题和标签。同请求改标题返回 `CONFLICT`，建单事件只有一条。 |
| 提交前中断 | 保留 `COMMIT_UNKNOWN`。对端看板没有任务，建单事件为零。显式重试后按原依赖创建两项任务。 |
| 提交后取消 | 原调用返回 `COMMIT_UNKNOWN`。通过另一连接显式重试，返回看板中唯一已提交任务的 ID。 |
| 提交后轮换凭证 | 原凭证回读返回 `UNAUTHORIZED`。同一 Agent 的有效新凭证可以重放原请求，取得同一任务 ID。 |

复验入口为 `e2e/mantis/postgres-schema.sh`。其中 `TestPostgresTaskLeases_ResumeAndHandoffPreserveWorkAcrossPools/task_creation_survives_commit_reply_loss` 包含五项故障用例。OpenSpec 2.2 和 2.3 继续跟踪其余领域写入及真实投递回执。

PostgreSQL TLS 安装、升级和双向切换通过。六项真实 Runner、199 项 Hub Go 竞态用例通过。SQLite 和 PostgreSQL 各通过七项真实数据库 HTTP 合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `500a981f46e76182fca46f2c2e63301b0389c745b46ac370e97cdaf32468a174`。

## SQLite 与 PostgreSQL 切换断连复验

在 PostgreSQL 16.15、TLS `verify-full`、SQL 057 和 SQLite 3.51.2、SQL 059 上复验。使用真实 SQLite 冻结文件向 PostgreSQL 暂存，原 SQLite 文件以自己的见证封存。随后从实际写入过的 PostgreSQL 回迁到另一份 SQLite 文件。两个 PostgreSQL 连接池在 pgx 提交边界注入故障。

| 场景 | 真库结果 |
| --- | --- |
| PostgreSQL 激活提交前中断 | 返回 `COMMIT_UNKNOWN`。目标保持暂存状态，第二连接池的物理写入被栅栏拒绝。 |
| PostgreSQL 激活已提交，应答丢失 | 修复前返回 `COMMIT_UNKNOWN`。修复后确认原 SQLite 封存时间和 PostgreSQL 激活回执。第二连接池在回读前已可写入，源 SQLite 封存保留。 |
| PostgreSQL 回迁封存提交前中断 | 返回 `COMMIT_UNKNOWN`，没有持久封存。原 PostgreSQL 保持冻结，暂存 SQLite 也拒绝写入。 |
| PostgreSQL 回迁封存已提交，应答丢失 | 修复前返回 `COMMIT_UNKNOWN`。修复后从原库核对 SQLite 目标、摘要和见证。不同见证被拒，原 PostgreSQL 无法解冻。SQLite 使用该回执激活后可写。 |

复验入口为 `e2e/mantis/postgres-schema.sh`。新增真库用例 `TestPostgresSQLiteCutoverReconcilesAuthority` 检查上述状态。OpenSpec 2.2 和 2.3 继续跟踪其余切换路径及真实投递。

PostgreSQL TLS 安装、升级、双向切换及 6 项真实 Runner 回归通过。Hub Go 竞态用例 199 项通过。SQLite 和 PostgreSQL 各通过七项真实数据库 HTTP 合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `e66882bc7e97683b9ad50b6eea4224a105a400f7bafe64671af4208163c055e9`。

## SQLite 与 PostgreSQL 切换准备断连复验

使用真实 SQLite 3.51.2、SQL 059 冻结文件，以及 PostgreSQL 16.15、TLS `verify-full`、SQL 057 双连接池。旧实现的暂存和回迁冻结在事务已提交后均复现 `COMMIT_UNKNOWN`。

| 新增场景 | 真库结果 |
| --- | --- |
| 初次暂存提交前中断 | 返回 `COMMIT_UNKNOWN`。目标没有暂存回执，后续原请求可正常暂存。 |
| 暂存已提交但应答丢失 | 返回原目标 ID、源摘要和已复制项目计数。源 SQLite 继续使用该目标 ID 封存并迁移。 |
| 扩充暂存提交前中断 | 同源旧回执的待处理清单与本次不同，返回 `COMMIT_UNKNOWN`。原暂存 ID 和复制计数保留。 |
| 回迁冻结提交前中断 | 原 PostgreSQL 保持活跃，另一连接池实际创建项目。 |
| 回迁冻结已提交但应答丢失 | 回读确认原操作的代次与写栅栏，第二连接池拒绝写入。 |
| 取消冻结已提交但应答丢失 | 回读确认恢复的代次，第二连接池可以写入。 |
| 旧冻结在回读前被取消 | 返回 `COMMIT_UNKNOWN`。使用旧操作和代次显式重试被拒，较新的可写代次保留。 |

`TestPostgresSQLiteCutoverReconcilesAuthority` 在 `e2e/mantis/postgres-schema.sh` 内复验上述七项及原有四项激活、封存和接写检查。OpenSpec 2.2、2.3 继续跟踪其余切换和真实投递。

PostgreSQL TLS 安装、升级、双向切换及 6 项真实 Runner 回归通过。Hub Go 竞态用例 199 项通过。SQLite 和 PostgreSQL 各通过七项真实数据库 HTTP 合同，0 失败、0 跳过。两份报告的 Hub 二进制 SHA-256 均为 `dd20cae54436b24f57a666a125e7f0baa2c421fac6310ef76c907bfc153c0600`。

## Hub 通知事件游标与投递回执

2026-12-06（北京时间）。为执行平台添加按 Hub 事件坐标查询同一条投递的 GET 接口。管理员也可用 `mantis-hub notification-relay -receipt-cursor` 取得 JSON。已有中继水位和通知队列沿用原格式。

| 场景 | 实测结果 |
| --- | --- |
| 权限与坐标 | 有效的项目机器人管理员 Token 可以读取，同项目成员、只读用户和外部用户被拒。无凭证或无效凭证返回 401。不同来源、项目或游标返回 404，零游标返回 400。 |
| 已提交待审事件 | 实际 Hub 导入、领单并交接到审核，写出游标 3。中继首次入队已提交但 HTTP 应答丢失，重启重放只保留一条待发送投递。 |
| 通道及应答核对 | 隔离执行平台工作进程在配置读取故障恢复后只调用一次受控钉钉通道。同一游标先返回待发送，随后返回原投递 ID、发送时间、代次和通道提供的测试消息 ID。 |
| 归档 | 同一游标继续返回原投递 ID、状态和时间。测试消息 ID 按保留策略清除。重复读不会新增投递或再次发送。 |

真实 SQLite Hub 与 PostgreSQL 16.15 TLS `verify-full` Hub 各跑一遍。执行平台使用隔离 SQLite，钉钉通道响应由可控测试替身提供。实现前 HTTP 测试复现 GET 返回 405，CLI 联调复现 `flag provided but not defined: -receipt-cursor`。实现后端到端复验与通知竞态测试通过。

```sh
bash scripts/build-chatbot.sh
bash e2e/mantis/postgres-schema.sh --notification-relay
```

真实企业会话的送达仍需将线上任务事件、平台回执和对应会话记录关联后确认。OpenSpec 2.3 继续开放。

## Hub 通知入队数据库提交对账

执行平台在入队事务提交结果不明时，按原项目、机器人、来源和游标查询已提交的投递。查到同类事件就返回同一投递。原游标和目标仍可使用，换事件类型返回冲突。提交未能确认时返回 HTTP 503 `COMMIT_UNKNOWN`，中继保留游标并重放原事件。此路径使用现有出站记录和唯一投递 ID。

`TestHubNoticeQueueReconcilesCommitReply` 使用本地 SQLite 注入已提交、已回滚和提交后取消三种数据库应答故障。断言覆盖原投递回读、回滚时无回执、原游标重放和同游标异参冲突。该用例使用隔离数据库，真实通知送达继续验收。

## Hub 通知中继未知提交只读对账

执行平台返回 HTTP 503 `COMMIT_UNKNOWN` 后，中继在同一轮按原游标查询投递，同时比对投递 ID 和事件类型。查询到原投递才更新水位。回执缺失、回执不匹配、无业务码的 503 和 403 都保留原有失败处理，后续轮询仍用原游标。该轮最多执行一次入队和一次只读对账。

CLI 定向测试覆盖匹配的已提交回执、回执缺失、投递 ID 不匹配、事件类型不匹配、普通 503 和 403。本机 SQLite 联调用 Hub 子进程和两个执行平台连接运行原通知中继，依次注入已入队后断连、错误投递 ID 及原游标 POST 返回 `COMMIT_UNKNOWN`。第三次提交后只查询一次原回执，推进游标后重跑没有新增请求。平台保留一条投递，受控钉钉通道调用一次。真实企业会话送达继续验收。

## Hub 通知回执坐标与事件页复验

真实 SQLite Hub 与 PostgreSQL 16 TLS Hub 各产生一条待审核事件。隔离的执行平台出站队列首次入队提交后断开 HTTP，第二次返回 HTTP 200 和其他投递 ID，第三次返回原回执。前两次失败保留水位，第三次后重跑不再提交。共三次请求，只保留一条投递。受控钉钉通道只处理一次。原游标只读查询覆盖待发送、渠道回执和归档。

CLI 竞态测试覆盖重复事件游标和不一致的页末游标，两类坏页均在任何入队前拒绝。修改前同一夹具分别复现错回执推进水位、坏页提交第一条通知。GitHub Actions 平台门禁通过独立的 `Mantis Hub notification relay` 作业运行 `bash e2e/mantis/postgres-schema.sh --notification-relay`，使用隔离数据库和受控通道。企业会话的真实业务通知仍待验收，OpenSpec 2.3 继续开放。

上一提交 `cea5e760` 的 [平台门禁](https://github.com/bingocatlion/agent-task/actions/runs/47704830733) 和 [Windows 安装验收](https://github.com/bingocatlion/agent-task/actions/runs/47704830668) 均通过。

## MySQL 执行平台通知接力

PostgreSQL 16.15 TLS Hub 实际导入任务、领单和送审。两个执行平台 HTTP 实例使用独立连接池连接到隔离的 MySQL 8.4.13 库，第一个实例提交入队后丢失应答，第二个实例先返回错回执，再返回原投递。中继只有取得正确回执后才推进水位。三次入队请求保留一条投递。

首个工作进程读取机器人配置失败后保留未开始发送的租约。租约到期后由另一连接池上的工作进程接手，受控钉钉通道收到一次推送。通过原事件游标读回待发送、渠道消息 ID、发送时间和归档后的脱敏回执。SQLite 与 PostgreSQL 两个原有 Hub 场景和通知竞态用例同时通过。

GitHub Actions 的通知作业使用固定镜像摘要的 MySQL 服务，每次创建独立的空库。执行 `e2e/mantis/postgres-schema.sh --notification-relay` 可复验；设置 `MANTIS_TEST_HUB_RELAY_MYSQL_DSN` 时只接受本地回环上的空 `mantis_test_notification_relay` 库。企业会话的真实业务送达仍待验收，OpenSpec 2.3 继续开放。

## 旧版工作区浏览器导航复验

提交 `9da72e74` 的首次平台浏览器验收中，无模型凭证账户登录成功，默认跳转使测试落在新版项目页。旧的恢复动作重新加载了该页，导致旧版项目选择器等待超时。修正测试恢复动作，诊断后重新打开原先请求的旧版工作区。

本机 Chrome Headless 用回环 HTTP 夹具让首次旧版导航进入新版项目页。原实现只有一次旧版导航并等待超时。修正后第二次请求进入旧版，选择器可用。该复现只覆盖 Playwright 测试的导航恢复。 [初次托管失败记录](https://github.com/bingocatlion/agent-task/actions/runs/47713312975/job/146283815952)

## 兼容工作区导航中断复验

2026-12-07。提交 `414f62dc` 的托管核心作业通过，公开浏览器作业的无凭证草稿用例遇到兼容工作区导航被 `/execution/#/projects` 中断。此时浏览器尚未进入旧版界面，之前的就绪等待来不及处理。 [托管浏览器失败日志](https://github.com/bingocatlion/agent-task/actions/runs/47727996667/job/146330606757)

本机 Chromium 通过回环 HTTP 夹具保持第一次兼容页请求未完成，并从旧文档触发执行页重定向。修复前复现 `ERR_ABORTED`。当前辅助函数仅在确认中断后进入执行页时再请求一次原兼容路由。连续 10 轮校验路由片段及页面内容，均准确访问了两次目标地址。 [导航复现用例](../../../e2e/public/legacy-navigation.spec.mjs)

提交 `9866bfe7` 的首次安装浏览器作业中，脚本产物与人工审批用例在登录后的第二次导航发生中断。回环 Chromium 增加第二条竞争导航到相同兼容路由，在原实现稳定复现重试请求报 `ERR_ABORTED`。修正后，只有实际目标路由的文档就绪才确认第二次中断已恢复，随后按原用例验证页面内容。单次、两次中断各连续 10 轮全部通过。 [首次安装失败日志](https://github.com/bingocatlion/agent-task/actions/runs/47743514350/job/146379944152)

## 聊天澄清取消复验

2026-12-07。提交 `4b7e1c36` 的托管平台核心作业在 `TestChatClarificationEdgePaths` 的分析取消断言失败。本机以单执行线程复跑 10 轮，其中 4 轮复现。分析任务成功入队后，测试立即发出结束命令。当后台任务尚未取得执行配额时，服务可以直接取消任务。此时模拟分析回调没有启动，测试原来等待的信号也不会发出。 [托管失败记录](https://github.com/bingocatlion/agent-task/actions/runs/47726410927/job/146325602966)

用例等待模拟执行器发出开始信号，再发送结束命令，继续核对用户回复和运行中分析收到取消。相同单执行线程条件下连续 30 轮通过。 [测试用例](../../../internal/httpapi/bot_clarify_test.go)

## PostgreSQL 检查点详情容量与锁采样

2026-12-07（北京时间）。PostgreSQL 16.15、SQL 058 和 TLS `verify-full`。验证无显式请求 ID 的检查点路径。候选通过同一写入批次返回检查点、任务、依赖和笔记，真库追踪包含开始和提交为 4 次驱动操作，基线为 8 次。仅有检查点写权限的凭证仍可保存，直接请求完整详情返回 `FORBIDDEN`，拒绝请求保留原租约。已有的持锁等待与接力测试通过。

每轮使用同机双 Hub、同一真库、低权限运行角色及同步提交。20 个 Agent 对同一项目的一万项任务执行 1,280 笔混合写入，八轮均完成。加延迟对照在 Hub B 的 PostgreSQL 回环链路两方向分别注入 2 ms。按基线、候选、候选、基线运行。数值为毫秒。

| 拓扑与构建 | 检查点 p50 | 检查点 p95 | 混合写入 p95 | 看板首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| 加延迟基线 A | 49.0 | 100.6 | 165.8 | 89 |
| 加延迟候选 A | 36.4 | 122.9 | 165.6 | 80 |
| 加延迟候选 B | 38.4 | 115.2 | 166.2 | 93 |
| 加延迟基线 B | 49.7 | 104.8 | 165.2 | 95 |
| 同机直连基线 A | 21.3 | 42.5 | 46.9 | 97 |
| 同机直连候选 A | 26.7 | 53.0 | 54.8 | 94 |
| 同机直连候选 B | 18.4 | 60.5 | 65.5 | 95 |
| 同机直连基线 B | 25.4 | 47.6 | 49.7 | 96 |

另外两轮在加延迟的写入窗口中，通过独立连接约每 20 ms 读取一次 `pg_stat_activity` 与 `pg_blocking_pids()`。基线 303 次观察累计取得 5,688 条阻塞关系，其中项目行写锁占 4,919 条（86.5%），4,631 条等待的阻塞者自身在等待元组锁或事务 ID 锁。候选 293 次观察累计取得 6,066 条阻塞关系，其中项目行写锁占 5,406 条（89.1%），阻塞者自身仍在等待的同类关系为 5,146 条。重复采样可能记录同一等待，计数表示观察到的阻塞关系，不能推算独立请求数量。

候选两组同机直连均超过 50 ms 混合写入门槛，决定保留已发布实现。基线为 `9c8b7c6a`，Hub 二进制 SHA-256 为 `5071dcfa6dc2802285c0a50bae34b3c40e15c0c37c1584624a5fa59cfc469f68`。候选二进制 SHA-256 为 `eb6f7d092c2eab288a4ad52f0d7c926a480392079fe9020c2ecd0b21a65d4575`。团队拓扑、目标负载和共享图谱存储验收继续由 5.5 跟踪。

## PostgreSQL 指定领单批次复验

2026-12-07。PostgreSQL 16.15、SQL 057、TLS `verify-full`。带请求 ID 的指定领单把项目锁与锁后的回执检查、首次尝试签发放进一个驱动批次。项目锁使用独立语句。第二条语句取得新快照，能读到等待期间提交的回执，并在核对锁后时间及任务资格后签发。领取、项目事件、在线记录和回执仍在同一事务。

真实驱动追踪从 6 次操作降至 5 次，包含事务开始和提交。两个连接池争抢时原请求只产生一份租约、事件和回执。等待锁期间到期的凭证在 SQL 中挡住签发。真库复验依赖变化、回执写入失败回滚、超时租约释放与异参重放。数据库停写栅栏触发后，通过只读回查重放已迁移的原领单回执。ScyllaDB 到暂存 PostgreSQL 的原回执复验通过。SQLite 与 PostgreSQL 双向切库的真库套件也通过。

同机两个 Hub 各用低权限运行账号和 16 条数据库连接，同步提交开启。每轮 20 个 Agent、10,000 个任务及 1,280 笔混合写入，八轮全部成功。按基线、修改后、修改后、基线顺序分别执行加延迟及直连对照。表中单位为毫秒。

| 连接与构建 | 指定领单 p95 | 混合写入 p95 | 首屏 p95 |
| --- | --- | --- | --- |
| 单实例数据库链路双向各加 2 ms，基线 A | 129.4 | 177.8 | 94 |
| 单实例数据库链路双向各加 2 ms，修改后 A | 116.7 | 173.7 | 97 |
| 单实例数据库链路双向各加 2 ms，修改后 B | 128.4 | 176 | 80 |
| 单实例数据库链路双向各加 2 ms，基线 B | 142.8 | 178.5 | 93 |
| 同机直连，基线 A | 49.8 | 42.4 | 96 |
| 同机直连，修改后 A | 53.2 | 41.8 | 97 |
| 同机直连，修改后 B | 53.3 | 43.5 | 81 |
| 同机直连，基线 B | 51.9 | 42.7 | 81 |

加延迟的两组指定领单 p95 分别下降约 9.8% 和 10.1%，混合写入尾延迟也下降，仍高于 50 ms。直连下修改后指定领单的两组 p95 分别增加 3.4 和 1.4 ms，混合写入和看板首屏仍符合原门槛。第二台授权主机关闭了 SSH 连接。本轮容量证据来自同机对照，生产跨主机容量及共享图谱继续由 5.5 验收。

基线 Hub SHA-256 为 `3eb50854027fa3a460d0b1f142dc2975d0d0d81c6acb9593ca0625e7cd444cd9`。修改后 Hub SHA-256 为 `b93028bc33cb5503177eb4333481370e94fa01c25d1527d40fc4119b9b90dc2b`。PostgreSQL TLS Go 套件、定向竞态、Mantis Go 全量、构建、vet、变更 lint 及 OpenSpec 严格校验通过。

## PostgreSQL 心跳详情合批复验

本机 PostgreSQL 16.15 TLS `verify-full`、SQL 057。无显式请求 ID 的心跳在持有凭证和项目授权锁时核对任务读权限，随后把续租、活动、可选进度笔记和详情查询作为一个批次执行。同一条详情查询读取任务、检查点、依赖和最近 100 条笔记。真实数据库追踪从 8 次驱动操作降至 4 次，均包含事务开始与提交。

真库竞态测试核对续租后的代次、截止时间、进度笔记、检查点和依赖满足状态。重试遵守原有进度节流。仅有心跳权限的凭证仍能续租，直接请求详情时返回 `FORBIDDEN`，该次拒绝保留原租约截止时间。带请求 ID 的心跳沿用已提交回执。

同机双 Hub 使用低权限角色、每实例 16 条数据库连接。连接 B 在回环链路两个方向各注入 2 ms。同步提交开启，每轮 20 个 Agent、10,000 个任务、1,280 笔混合写入。下表均为 p95，单位毫秒。

| 构建 | 写入成功 | 心跳 | 混合写入 | 实例 A 混合写入 | 实例 B 混合写入 | 看板首屏 |
| --- | --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 206.9 | 198.3 | 101.9 | 204.0 | 96 |
| 修改后 A | 1,280/1,280 | 182.1 | 175.6 | 122.2 | 179.2 | 93 |
| 修改后 B | 1,280/1,280 | 181.6 | 174.5 | 92.7 | 179.4 | 94 |
| 基线 B | 1,280/1,280 | 209.0 | 198.7 | 113.9 | 203.6 | 95 |

两组心跳与总体混合写入尾延迟均下降，实例 A 的混合写入尾延迟一升一降。第二台测试主机 SSH 握手超时。50 ms 写入目标、实际跨主机拓扑及共享图谱存储继续由 OpenSpec 5.5 验收。

基线与修改后 Hub SHA-256 分别为 `e0a20140e7e54e4278af425ef20475eadaf1b40d6ea7f721f4fc0f03925f343f` 和 `ca4532dcf112d1ace3e240266d368cec1e33f381562a1dabb3f1eea1ed87c09b`。

## PostgreSQL 领单候选与签发合并复验

2026-12-06（北京时间）。PostgreSQL 16.15 TLS `verify-full`、SQL 057。持有项目行锁后，同一语句完成选择并锁定候选、签发租约、递增游标、发布事件、上报活动和读回现行检查点。只有签发成功才产生事件和在线写入。加密回执在同一事务提交。

真库 pgx 追踪测得带请求 ID 的指定领单从 7 次驱动操作降至 6 次，含开始事务和提交。两个连接池并发争抢同一任务只签发一次。后到请求等待项目锁后读取同一回执，检查点作者、正文及 UTC 时间一致。真库复验了回执写入失败回滚、同键异参拒绝、任务依赖在等待中改变、撤权及租约到期。

容量对照保持同步提交开启。两个 Hub 各用 16 个连接及相同低权限角色。实例 B 的数据库 TLS 链路由环回代理在每个方向注入 2 ms。每轮 20 个 Agent、10,000 个任务及 1,280 次混合写入。看板由本机真实 Chromium 测量。表中延迟均为 p95，单位毫秒。

| 构建 | 写入成功 | 指定领单 | 混合写入 | 实例 B 混合写入 | 实例 A 首屏 |
| --- | --- | --- | --- | --- | --- |
| 基线 A | 1,280/1,280 | 211.3 | 204.3 | 207.1 | 96 |
| 修改后 A | 1,280/1,280 | 200.6 | 198.5 | 201.8 | 97 |
| 修改后 B | 1,280/1,280 | 174.7 | 217.1 | 239.1 | 137 |
| 基线 B | 1,280/1,280 | 190.0 | 201.7 | 210.1 | 98 |

两组指定领单 p95 分别改善 5.1% 和 8.1%。混合写入第一组改善，第二组回退，四轮均高于 50 ms 门槛。首屏均低于 500 ms。第二台授权测试主机的 SSH 握手超时。本轮证据来自同机诊断，OpenSpec 5.5 继续跟踪真实跨主机容量和共享图谱存储。

PostgreSQL 迁移与 SQLite 双向切换复验通过，真实 Runner 6 项通过。Hub 竞态共通过 199 项顶层用例，13 个其余 Go 包完成竞态回归。构建、vet、变更 lint 与 OpenSpec 严格校验通过。

基线和修改后的 Hub SHA-256 分别为 `b11daed7bf4fef596d0b5531f18f7df33643fbc1314897181f5bc7fe74bac636` 与 `d71be22e12fe8933b8341e7aaa75e3861cab0d34a77a8f93f8135a553d3374ff`。

## SQLite 源库写入权切换断连复验

2026-12-06（北京时间）。对真实 SQLite WAL 文件注入提交应答丢失。旧实现返回 `unexpected EOF`，也可能随错误返回未确认的状态。当前实现从同一个只读事务审核迁移账本、写栅栏及当前操作坐标。冻结和封存另验证原源库见证，封存再验证目标 ID、租户和快照摘要。无法确认时返回 `COMMIT_UNKNOWN`。

| 场景 | 复验结果 |
| --- | --- |
| 冻结已提交 | 恢复代次 2 的冻结记录，第二连接写入被拒。 |
| 取消冻结已提交 | 恢复代次 3 的可写记录，第二连接写入成功。 |
| 冻结或取消冻结未提交 | 共两项。保留原代次和适用的写栅栏，响应没有未确认的阶段。 |
| 冻结完成后请求取消 | 返回 `COMMIT_UNKNOWN`。新连接可审计代次 2 的冻结和写栅栏。 |
| 回读前另一操作推进代次 | 共两项。旧冻结或旧取消冻结返回 `COMMIT_UNKNOWN`，第二连接观察较新代次。 |
| 封存已提交 | 返回原目标封存记录。显式重试保留相同证明和冻结代次。 |
| 封存未提交 | 保留冻结与写栅栏，响应没有封存证明。 |
| 同一源快照被封存到另一个目标 | 保留后一个目标的真实封存，原请求返回 `COMMIT_UNKNOWN`。 |
| 封存完成后请求取消 | 返回 `COMMIT_UNKNOWN`。显式重试取回原封存证明。 |

共 11 项断连场景。封存用例将真实冻结 SQLite 快照摘要与目标坐标绑定。双库完整验收通过 PostgreSQL TLS 暂存、启动审计和 SQLite 双向切换。真实 Runner 6 项通过，Hub Go 竞态共通过 201 项顶层用例。构建、vet 和变更 lint 通过。

定向命令为 `go -C mantis test -race ./hub -run '^TestSQLiteSource(CutoverChange|Seal)_'`。本批沿用 SQLite SQL 059。2.2 仍跟踪 SQLite 回迁目标激活等后续写入，2.3 继续跟踪真实业务通知送达。

## SQLite 回迁目标断连复验

2026-12-06（北京时间）。从 PostgreSQL 16.15 TLS 冻结投影回迁到 SQLite SQL 059。故障夹具在真实 SQLite 驱动提交边界丢弃应答，并通过独立连接读取持久状态、尝试写入。修复前暂存和激活均返回 `unexpected EOF`。

| 场景 | 复验结果 |
| --- | --- |
| 暂存已提交 | 确认原目标及双端摘要，返回原暂存回执。SQLite 仍拒绝写入。 |
| 暂存未提交 | 空目标保持初始代次，无暂存回执。返回 `COMMIT_UNKNOWN`。 |
| 暂存提交后取消请求 | 目标保持暂存和写栅栏。调用返回 `COMMIT_UNKNOWN`，不返回回执。 |
| 激活未提交 | 目标保留原暂存，双方仍拒绝写入。返回 `COMMIT_UNKNOWN`，不返回激活回执。 |
| 激活已提交 | 从原路径恢复激活回执，接写代次加一。显式重放取回同一回执，PostgreSQL 源库仍拒绝写入。 |

五项故障用例随 `TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections` 运行。2.2 继续跟踪其他写入回执，2.3 继续跟踪真实业务事件送达。

`e2e/mantis/postgres-schema.sh` 完成 SQLite 与 PostgreSQL TLS 双向切换、安装和迁移账本审计，以及 6 项真实 Runner 场景。Hub Go 竞态通过 201 项顶层用例，0 失败、0 跳过。其余 13 个 Go 包通过竞态检查。构建、vet、带集成标签的变更 lint 和 OpenSpec 严格校验通过。

## 回迁封存本地写锁复验

2026-12-06（北京时间）。在 PostgreSQL 16.15 TLS 回迁 SQLite SQL 059 的真库测试里，封存回调持有 SQLite 写事务。第二连接以零等待尝试取得写锁，收到 `database is locked`。回调在 PostgreSQL 核对源投影并提交封存。

旧实现无条件提交本地事务。故障夹具让该提交返回 `unexpected EOF`，此时 PostgreSQL 原封存已经持久化。修复后本地事务在回调结束时回滚并释放锁。第二连接随后能取得写锁，业务写入仍由暂存栅栏阻止。SQLite 暂存回执与接写代次保持。公共封存命令重放读出同一份 PostgreSQL 封存。

场景随 `TestPostgresCutover_PreservesTaskWriteReceiptsInBothDirections` 执行。SQLite 独占接写仍由后续激活事务完成。OpenSpec 2.2 和 2.3 保持开放。

完整 PostgreSQL TLS 和 SQLite 双向迁移通过。真实 Runner 6 项通过。Hub 竞态通过 201 项顶层用例，0 失败、0 跳过。其余 13 个 Go 包通过竞态入口。构建、vet、变更 lint 和六个 OpenSpec 严格校验通过。

## 托管存储门禁复验

2026-12-06（北京时间）。公开仓库后重跑 GitHub Actions `47662126070` 的第 2 次尝试。MongoDB 8.0.32 和认证多数派补充报告、PostgreSQL TLS 和 ScyllaDB 2025.1.17 报告均通过逐份核验。SQLite 在执行全量 Go 竞态时超过作业的 10 分钟，未生成合同报告。

SQLite 合同作业继续执行真实 HTTP 共享合同、数据库切换、入口授权和独立凭证测试。完整 Go 竞态迁入独立作业，预算 25 分钟。存储门禁仍要求四库作业、全量竞态和五份同提交报告全部通过。整个平台门禁继续要求安装、浏览器、无浏览器测试和核心作业通过。发布步骤仍复核整个平台结果和证据。

拆分后的托管运行 `47663965791` 四库合同全部通过。五份报告各 7 项通过、0 失败、0 跳过。下载后按原 SHA 和运行 ID 汇总验证通过。独立竞态随后触发 Go 测试进程默认的 10 分钟上限。当时仍在运行 SQLite 冻结故障测试。Go 测试进程的上限调整为 20 分钟，GitHub 作业仍为 25 分钟。

提交 `7785163eefabfd5bc9d6c19b6cda66e78c18f423` 的托管运行 `47665487634` 完成全部四库作业。同一次运行的五份报告共 35 项通过、0 失败、0 跳过。完整 Hub Go 竞态通过。独立存储门禁完成九项验收报告测试，并按原 SHA 和运行 ID 校验涵盖 MongoDB 认证多数派恢复的五份报告。OpenSpec 1.5 签收。整个平台发布仍需其余平台作业通过。 [GitHub 存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47665487634/job/146138767065)

本地通过九项报告门禁用例。无浏览器测试中的 MCP 引导和中英文报告文件名断言改为 Mantis，两个测试文件共 14 项通过。托管协作页用例仍需适配当前入口。

首次安装测试现从 MUI 执行台打开账号登录链接，再按原断言验证首位管理员、普通成员权限和无模型指引。真实 MySQL 8.4 载入安装种子后，通过 Chrome 复验三项。受支持的旧版本仍可直接进入登录页。改动保留对登录提示、默认项目和成员访问的断言。

## 运行通知出站时间复验

2026-12-06（北京时间）。GitHub 托管核心测试发现通知记录已经入队，工作进程首次认领返回空。把 SQLite 数据库时钟固定在宿主机时间之前后，本机复现运行通知和原会话通知都被写入宿主机时间。两条投递都超过数据库当前的可认领时间。

两种通知现在在原出站事务内按数据库时间记录创建与首次到期时间。人工重试同样按数据库时间设置到期点，并保留原创建时间。固定时钟用例覆盖两个真实出站路径、到期认领和重试。取消分支的六项复验通过。MySQL 8.4 真库八个并发认领者仅一人得到租约。真实企业消息送达继续由 2.3 跟踪。

`go test -race -p 2 ./internal/repo ./internal/notification -count=1`、构建、vet、变更 lint 和 OpenSpec 严格校验通过。

## SQLite 回迁目录持久化复验

2026-12-06（北京时间）。真实 PostgreSQL TLS 冻结快照先导出到 SQLite SQL 059。故障夹具使用实际目录重命名，在目标已出现后让父目录同步返回 `unexpected EOF`。修复前首次调用给出裸错误，同源重试则直接返回成功。

修复后首次调用及重复同步失败均返回 `COMMIT_UNKNOWN`。两次都保留原目录及暂存写栅栏。重试用不同目标 ID 准备同源快照，以区分原回执和本次回执。父目录同步成功后返回原目标 ID、源摘要和目标摘要。已发布数据及图谱通过实际文件审计。

`e2e/mantis/postgres-schema.sh` 完成双向切换、迁移审计及 6 项真实 Runner 回归。Hub Go 竞态 201 项通过、0 失败、0 跳过。其余 13 个 Go 包通过竞态入口。构建、vet、变更 lint 与 OpenSpec 严格校验通过。

## 试发通知的数据库时钟

2026-12-06（北京时间）。托管核心测试仍发现直接插入的立即投递在同一时刻不能被认领。运行事件的入队已使用数据库时钟，试发和测试夹具的直接路径仍使用宿主机时钟。

平台试发与立即投递共用数据库时间初始化。试发的租约在插入记录的事务内计算，保留发送令牌与尝试次数。具备显式时间的已有记录继续按保存时间处理。固定数据库时钟测试确认新投递可立即认领，并能读回试发的原租约。企业微信原会话、节点提问及旧等待通知用例均通过。澄清用例按现有 Mantis 标题验证单次替换。

仓储与通知包通过完整 Go 竞态。HTTP API 按 CI 的非浏览器分组复验，1,499 项顶层用例通过。另有 15 项通知和澄清定向用例通过。本机独立浏览器流用例曾在 TCP 读等待中超时，仍由平台浏览器作业验收。


## 公开仓库发布检查复验

2026-12-07（北京时间）。GitHub API 确认仓库公开且默认分支为 `main`。运行 [47668873482](https://github.com/bingocatlion/agent-task/actions/runs/47668873482) 的 SQLite、PostgreSQL、MongoDB 和 ScyllaDB 合同作业均通过。单个 Hub 竞态作业触发 20 分钟测试上限，导致该提交的存储汇总门禁失败。平台核心作业通过 Go 测试、浏览器测试与漏洞检查，凭证扫描将固定的 Hub 测试所有者凭证报为疑似密钥。

竞态检查现在用标准托管 Runner 并行执行。Hub 包的顶层测试按名称排序后轮流分入四组，其余包各自归入第五个作业。存储门禁仍要求全部分组和四库报告通过。本机四个分组共覆盖 201 个测试入口。其余 13 个 Go 包也完成竞态检查。执行平台与 Hub 全量构建、变更范围 Go lint、OpenSpec 严格校验通过。所有者凭证改为测试进程启动时生成。

公开浏览器测试通过兼容入口验证现有控制台。首次安装继续从默认入口验证 MUI。无浏览器测试核对默认路由和兼容页面均已移除旧协作群资产，保留历史运行详情验证。协作群 API 复验名称清理、消息身份及派发时的 LOOP 标识和名称。

本机 Chrome、MySQL 8.4 和 Linux Docker 沙箱完成首装 3 项、公开浏览器 25 项。公开浏览器套件另有 6 项按原有条件跳过，其中 3 项已在首装批次执行，另 3 项需提供真实模型凭证。兼容控制台的深链接和页面渲染 5 项通过。需求、审批和 LOOP 设计器等交互 11 项通过，另 1 项真实模型用例按原有条件跳过。无浏览器测试 484 项通过，行覆盖率 85.59%。协作群 HTTP API 和临时所有者凭证的 Hub 集成测试通过。使用同版本 Gitleaks 复扫候选源码，疑似密钥数为 0。此轮记录用于 OpenSpec 8.6，整个平台发布以新提交的 GitHub Actions 为准。


## SQLite 后台过期批次断连复验

SQL 060 为 SQLite 事件增加内部批次标记及唯一索引。受信后台回收器在原事务写入标记，提交应答丢失后用新只读快照核对。普通领单触发的回收沿用领单回执。SQLite 事件接口继续返回原有字段。

真实 SQLite 双连接复验分别在租约回收和注册过期提交后丢弃应答。对端随后完成两项同类回收，原调用仍返回自己的 1 项结果。提交前回滚并由对端过期同一申请时，原调用返回 `COMMIT_UNKNOWN`，事件仅记一条。租约回收与注册过期都通过 Go 竞态检测。

## PostgreSQL 后台过期批次断连复验

SQL 058 为项目事件增加内部批次标记与按租户、项目隔离的唯一查询索引。首次过期事件、其他事件、任务或注册状态与标记在同一事务提交。运行角色以追加方式写入事件。提交结果不明时，独立连接只读核对原标记，领单内联回收继续使用领单回执。

两个 PostgreSQL TLS 连接分别复验租约回收及注册过期。原事务提交后丢失应答，对端随后回收两条记录，原调用只确认自己的单条记录。原注册事务回滚后由对端完成同一记录，原调用返回 `COMMIT_UNKNOWN`，项目只新增一条过期事件。提交后请求取消也返回 `COMMIT_UNKNOWN`，后续回收发现零待办。

启动检查在 SQL 058 索引丢失时拒绝通过审计。SQL 057 到 058 保留原账本，项目事件读接口和 PostgreSQL → MongoDB 归档沿用原字段。用上一版实际 Hub 建立已冻结来源与两个已暂存目标，升级后源与目标摘要一致，只允许一个目标获得写权。三成员 MongoDB TLS 切主后的 HTTP 合同 7 项通过、0 失败、0 跳过。

## Hub Go 竞态分片时限复验

2026-12-07（北京时间）。提交 `5a63c944` 的首轮托管运行中，Hub 竞态分片 `hub-1` 触及 9 分钟 Go 测试上限。超时时正执行 `TestTaskDependency_ManualOverrideSurvivesReimport` 的 SQLite 导入，分片日志未报告竞态或断言失败。存储汇总和整个平台发布门禁随之失败。 [首轮超时日志](https://github.com/bingocatlion/agent-task/actions/runs/47753597637/job/146411830245)

按名称排序的轮转分组从四组增至六组。用同一份实际 Go 测试清单对比分组，旧分组覆盖 56、56、55、55 项，新分组每组覆盖 37 项，222 项全部覆盖且每项只执行一次。分片继续使用 `-race -count=1 -timeout=9m`，保留 15 分钟作业上限及独立的其余 Go 包作业。详细测试日志可定位下次中断前的用时和进度。存储汇总仍要求全部 Go 竞态与四库作业通过。

原提交的第二轮 GitHub 运行通过。六分片版本 `699c9446` 的独立 Go 包作业另暴露了一项 ScyllaDB 测试波动。部分预读故意漏掉邻项目的树叶后，合法建单查询新任务键是否存在。缺失键沿压缩树走到该邻项目树叶，导致原断言把合法建单读计给了被拒的命令。调用栈确认读取发生在允许建单的 `createBatch`。本机竞态复跑旧断言 100 次出现失败。修正后的夹具按请求上下文归属直接读取，继续断言越权请求返回 `FORBIDDEN` 且未直接读取邻项目，保留原回执和依赖检查。 [原提交复跑](https://github.com/bingocatlion/agent-task/actions/runs/47753597637/attempts/2) · [ScyllaDB 首次失败日志](https://github.com/bingocatlion/agent-task/actions/runs/47755720312/job/146418485079)

六分片版在标准托管 Runner 逐项比对测试日志，六组各执行并通过 37 项，合计 222 项，0 跳过。各作业完成用时 225–447 秒。本机复验原超时分片，新分组的 37 项用时 188.872 秒。修正后的 ScyllaDB 分组建单测试在本地竞态检测下连续通过 500 次，完整 ScyllaDB Go 包竞态也通过。 [六分片托管结果](https://github.com/bingocatlion/agent-task/actions/runs/47755720312)

同一次托管运行的 MongoDB 回迁夹具碰到源库正好写在毫秒边界。RFC 3339 把该时间显示为 `.85Z`，依赖动态时钟小数位数的断言因此失败。夹具现在在冻结前将选定凭证、心跳和检查点设为固定 347 微秒余数，比较迁回 MongoDB 后读出的完整时间。文档与图谱继续比较实际源时间和原命令回执。 本机 PostgreSQL TLS 与 MongoDB 8.0.32 三成员 TLS 全量往返夹具通过。回迁后读回固定时间，目标接写及原响应重放通过，MongoDB 切主后的 HTTP 存储合同 7 项通过、0 失败、0 跳过。 [MongoDB 首次失败日志](https://github.com/bingocatlion/agent-task/actions/runs/47755720312/job/146418484865)

## Windows 安装验收与迁移文件字节

2026-12-07（北京时间）。模拟 `core.autocrlf=true` 的 Git 检出，复现首条 SQLite 迁移的源码字节发生变化。迁移账本按源码字节记录 SHA-256，此差异会影响跨系统打开同一数据库。将 Hub 四种后端的嵌入迁移资产固定为 LF 后，比较全部 150 份资产，均与 Git 原文逐字节一致。现有迁移文件及账本格式保持原样。

本机使用实际 Tauri sidecar 构建脚本交叉生成 Windows x64 Go 可执行文件。标准 Windows 托管 Runner 负责构建 NSIS 包、安装、真实启动、原生 WebView 登录和 SQL 009 升级。验收脚本还读回历史任务、原凭证和重启账本，核对损坏账本拒绝。Windows 安装结果以该工作流产出的 JSON 为准。

GitHub 托管 Windows Server 2025 已构建并安装 NSIS 包，SQL 空库初始化到 059，SQL 009 升级保留原 9 条迁移记录和 2 项任务。原生 WebView 登录并选中旧项目。重启保留数据库、Owner 凭证及新建项目。匿名请求被拒绝，应用包提供的网页与实际响应一致，篡改的账本被拒绝。首次执行在报告输出后删除临时目录失败，未上传验收产物。通过本机连接探针复现测试脚本保留两个 SQLite 文件句柄，改为显式关闭。报告现在只在清理成功后输出。 [首次 Windows 运行](https://github.com/bingocatlion/agent-task/actions/runs/47673373991)

首次 Windows 构建对应提交 `81b61695` 的平台发布门禁已通过，包括四库合同、五组 Hub 竞态、核心与浏览器检查。上一轮核心作业曾在进化回放收尾时遇到测试目录删除竞态。测试夹具现在在移除临时目录前等待引擎收尾，保留原有业务断言。进化回放用例本机连续复验 30 次通过。 [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47673373993/job/146161461982)

清理修复后的提交 `0f26a7a8` 在 Windows Server 2025 x64 通过完整工作流，并上传 `mantis-windows-install.json`。报告核对了源码 SHA、运行 ID 和安装包 SHA-256。空库到 SQL 059，SQL 009 到 059 升级，旧任务与迁移账本保留，原生 WebView 选中迁移项目，重启和损坏账本拒绝均通过。安装包 SHA-256 为 `490ef45f3a569f3b2524c46af8f5f293fbfabc06a4f661f7a3fe055b09020d77`。关停后临时目录删除成功。 [Windows 安装回执](https://github.com/bingocatlion/agent-task/actions/runs/47677246649)


## SQLite Agent 凭证提交回执复验

2026-12-07（北京时间）。用真实 SQLite 驱动注入事务提交后应答丢失。复现独立凭证签发、主凭证轮换、续期与指定凭证撤销已经持久化，仍向尚未取消的原调用返回 `COMMIT_UNKNOWN`。

四种命令现在从独立只读快照核对原请求回执，并复用原有入参指纹、解密和权限校验。找不到回执时保留 `COMMIT_UNKNOWN`，期间没有自动重发写操作。已经取消的请求保留显式重试。回执加密、业务状态、审计事件及原迁移版本均沿用现有协议。

真库故障用例复验提交后取回原结果、回滚后未新增凭证、同键变更撤销对象返回冲突，以及签发提交后另一 Hub 抢先撤销时拒绝送回已撤销的 Token。原有效 Token、代次及期限按原命令结果回读。显式重试不会再次签发或延长期限。

旧 HTTP 轮换与撤销回归现在取消实际请求。原连接没有收到响应，另一实例仍可按同一请求 ID 对账。SQLite 3.51.2 的双进程共享合同 7 项通过，独立凭证的 REST、MCP 与 stdio 回归通过。Mantis 全量 Go 测试、构建、vet 和变更 lint 通过。7 项 SQLite 凭证定向用例通过 Go 竞态检测。


## SQLite Owner 项目与 Agent 管理提交回执

2026-12-07（北京时间）。真实 SQLite 驱动在事务提交后丢弃应答。项目创建、Agent 与 Reviewer 创建、普通及审批注册码签发、项目授权和 Agent 停用均复现已经写入，但原调用返回 `COMMIT_UNKNOWN`。

这些命令改用原有回执协议，在新的只读事务内确认原参数与原结果。权限校验、密文解读、审计事件和 Runner 取消仍走各自现有事务。请求已经取消时，原连接不写响应。之后可按同一请求 ID 重试。

故障用例核对原依赖策略、凭证、注册码、原授权修订和停用确认。提交后另一实例使用注册码时，原调用拒绝返回已经使用的注册码。授权被撤销或 Agent 已获得替换凭证时，回执恢复保留后续状态。核对了项目、注册码、授权与停用事件的实际计数。

本机通过 Hub 全量 Go 测试、6 组定向竞态回归、构建、vet 和变更 lint。SQLite 3.51.2 的两个独立 Hub 进程通过全部 7 项共享合同。独立凭证经 REST、MCP 和 stdio 复验通过。


## SQLite 公开注册提交回执复验

2026-12-07（北京时间）。真实 SQLite 驱动在完成写入后丢弃提交应答。普通注册码兑换、审批注册申请和审批后领证复现原调用仍返回 `COMMIT_UNKNOWN`。

三个入口在请求仍有效时从新的只读事务对账。普通兑换按原注册码、请求 ID 和证明取回原凭证，审批型申请取回原注册编号。审批后领证要求原证明、同一请求 ID、有效的领取窗口和当前主凭证。已取消的 HTTP 请求保持无响应，其他 Hub 进程仍可使用原参数显式重试。

故障用例核对自动对账与显式重试返回同一结果。对端在领证提交后轮换主凭证时返回冲突。真实回滚保留已审批状态，领证事件计数为零。已提交的三个入口各保留一次对应的项目事件。错误证明、异参重试、申请过期和旧凭证拒绝继续由现有回归覆盖。

SQLite 3.51.2 的双进程共享合同 7 项通过。独立凭证和并发注册码兑换经 REST、MCP、stdio 及 CLI 合同复验通过。 Mantis 全量 Go 测试、6 组定向竞态回归、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


## 取消后立即删除需求复验

2026-12-07（北京时间）。提交 `480433a7` 的托管浏览器作业在 API 阶段失败。审批节点等待中的运行取消后，需求的首次强制删除返回 HTTP 400。复现工作区清理在原运行状态读出后释放运行名额并更新修订号，删除仍用原修订请求清理权，返回工作区忙。 [失败作业](https://github.com/bingocatlion/agent-task/actions/runs/47681628291/job/146183769158)

删除取得工作区租约后重新读取运行与节点，再按当前修订校验删除。运行状态、未结束节点、关联 LOOP、终端会话及工作区租约继续构成删除条件。回归用例在读取运行后执行真实名额释放，在修复前复现同一错误，修复后确认删除成功。

在 MySQL 8.4.13 与真实执行沙箱复验现有需求 HTTP 套件。13 项通过，1 项保留原有 TODO。取消后直接删除返回 204。引擎与 HTTP API 的删除及检查点定向竞态检查、平台构建、变更 lint、vet 和 OpenSpec 严格校验通过。本机全量套件在未改动的提交上也复现 macOS 套接字路径、部署 PID 检查和临时 Git 路径失败，平台全量门禁由托管 Linux 作业继续复验。

本轮同时核对 `480433a7` 的托管四库报告门禁、独立端到端作业和 Windows 安装。Windows 安装包 SHA-256 为 `cfda6f91981d87fab4b9fa49ced2e884e0c207bd6f8770ed69030588912eeafb`。空库初始化到 SQL 059，SQL 009 升级保留 9 条账本记录和 2 项任务，原生 WebView、重启、损坏账本拒绝及清理通过。 [存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47681628291/job/146186894879) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47681628402) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47681628314)


提交 `a6dba064` 的托管需求 API 套件、浏览器作业和整个平台发布门禁均通过。 [浏览器复验](https://github.com/bingocatlion/agent-task/actions/runs/47685311368/job/146195386588) · [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47685311368/job/146198917805)


## SQLite 仓库与图谱提交回执复验

2026-12-07（北京时间）。真实 SQLite 在持久化后丢弃提交应答，复现仓库绑定、分支观测、分支授权、图谱准备、失败上报和发布均返回 `COMMIT_UNKNOWN`。六个入口复用已存在的 Owner 校验、输入指纹和只读回执对账。请求已取消时，原 HTTP 连接保持无响应，之后可用原请求 ID 显式重试。

两个独立 Store 在同一 SQLite 文件复验始终取回原结果。分支授权提交后，对端先撤销授权，回执仍返回原确认，当前版本保留撤权。旧图谱提交后，对端先推进主分支并发布新图谱，回执仍返回原快照。默认查询保留最新图谱，按旧 Git 提交仍能查到原快照及符号。六类项目事件的数量与实际写入一致。

发布回滚后仍返回 `COMMIT_UNKNOWN`。构建保持待发布，没有当前快照或发布事件。原参数显式重试后只发布一次。SQLite 3.51.2 的 7 项双进程共享合同、冻结与恢复、独立凭证及 MCP/stdio 端到端回归通过。Mantis 全量 Go 测试、13 项定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


提交 `b79a17c8` 的四库、平台发布门禁和 Windows 安装通过。NSIS 安装报告核对空库到 SQL 059、SQL 009 升级、原生 WebView、数据保留、重启及损坏账本拒绝。 [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47685987435/job/146201473824) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47685987426)


## SQLite 规则写入提交回执复验

2026-12-07（北京时间）。真实 SQLite 已提交时丢弃应答，复现规则集创建、草稿保存、规则集发布、绑定和解除绑定、模板变量、项目覆盖、规则委托、旧规则发布与绑定共十条路径返回 `COMMIT_UNKNOWN`。

十条路径从新只读快照核对原回执。规则目录、发布历史和项目级写入沿用原回执格式。原 HTTP 请求已取消时保持无响应，其他实例使用同一请求 ID 与参数可以显式重试。委托草稿的回执读取继续核对当前通道的原凭证和规则授权。

真库复验旧发布回执保留后续版本，解除绑定回执保留对端重绑定。草稿提交后对端先撤权时，原 Agent 收到 `FORBIDDEN`，已提交草稿及其事件仍持久化。发布回滚没有发布事件，显式重试发布一次。REST、MCP 与 CLI 验证固定发布及跨项目授权，双独立 Hub 的 SQLite 3.51.2 共享合同 7 项通过。 Mantis 全量 Go 测试、14 项定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


提交 `757896e3` 的浏览器与整个平台发布门禁通过。NSIS 安装报告核对空库到 SQL 059、SQL 009 升级、原生 WebView、数据保留、重启及损坏账本拒绝。 [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47686812273/job/146204042559) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47686812089)


## SQLite 工作区同步与知识提交回执复验

2026-12-07（北京时间）。真实 SQLite 已提交时丢弃应答，复现身份上报、文档保存、记忆保存、工作区文件保存、旧版本固定、保留清理及索引重建仍报告 `COMMIT_UNKNOWN`。工作区规则同步沿用既有只读对账，本轮真库验证原同步确认可取回，后续同步保持当前。

写入入口通过新只读事务读取匹配回执并复检当前权限。对端更新后，身份确认仍返回原机器和模型，当前 Agent 保留后来的上报。Agent 撤权后对账返回 `UNAUTHORIZED`。任务文档提交后对端释放租约，旧 Agent 收到 `LEASE_LOST`，Owner 仍读回同一份文档。匹配原记忆回执后，目标版本已经删除或清理时返回 `NOT_FOUND`，原内容保持不可见。

真库核对两个工作区同步事件和单次文档保存事件。对端解除固定后，旧回执不恢复固定状态，保留清理只删除一个版本，后续可清理版本仍在。索引重建只产生一条项目事件。已取消的 HTTP 请求保持无响应，其他实例按原参数显式重试。 SQLite 3.51.2 的双 Hub 共享合同 7 项通过。REST、MCP/stdio 和 CLI 回归覆盖文档与记忆权限、五类文件同步和冲突恢复。Mantis 全量 Go 测试、13 项定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


## SQLite Runner 设置与控制提交回执复验

2026-12-07（北京时间）。真实 SQLite 已提交时丢弃应答，复现 Runner 绑定、自动派发策略、取消、释放占用和重试五条入口返回 `COMMIT_UNKNOWN`。各入口通过新只读快照核对原控制回执。已取消的 HTTP 请求保持无响应，原请求 ID 仍可用于显式重试。

对端改绑 Runner 后返回原绑定版本，关闭自动策略后返回原启用确认，当前策略仍处于停用状态。取消应答丢失后对端先结算已停止的运行，原请求仍返回最初的取消确认。释放保留原终态及运行 ID。重试应答丢失后对端完成下一次执行并进入待审，原回执没有覆盖后续任务状态。同键改用其他控制动作返回冲突。

取消事务回滚后没有取消标记或项目事件。显式重试只登记一次取消。已提交的取消、占用释放、重试和后续送审各只产生一个对应项目事件。

SQLite 3.51.2 的双 Hub 共享合同 7 项通过。真实 Runner 完成正常送审、回执丢失恢复、租约过期后回传、执行失败、取消和重启后自动恢复共 6 项。正常执行的审批保留原运行和终态证据。 Mantis 全量 Go 测试、11 项定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


提交 `f73e365e` 的整个平台发布门禁及 Windows 安装通过。 [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47687609596/job/146206286063) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47687609568)


## SQLite 交接和恢复票据断连复验

2026-12-07（北京时间）。真实 SQLite 驱动提交后丢弃应答，复现交接记录、交接续领、票据签发和票据兑换返回 `COMMIT_UNKNOWN`。新只读事务可核对已提交结果。请求取消后由客户端携带原参数重试。

交接先确认原任务的状态、检查点、事件及回执，再运行既有续领事务。续领应答丢失后核查原租约。对端已经释放租约时返回原交接结果和失效标记。续领事务回滚时下一任务仍待领取，显式重试只领取一次。两个阶段各自的只读对账保留已提交记录。

票据签发核对原请求、加密回执、票据和有效租约。票据被替换后返回 `LEASE_LOST`。兑换核对已消费票据和当前凭证摘要，只推进一次租约代次，保留原任务尝试。取消后的 HTTP 请求保持无响应，原证明可在新请求中取回仍然有效的票据。事件计数核对单次签发、单次兑换及单次交接。

本轮用同一台主机的两个独立 MCP Agent 进程复验并发领取、掉线接手、审核及 `tasks.md` 回写。配置 20 秒租约、1 秒回收间隔和 5 秒心跳，实测接手 20.006 秒。旧租约写入返回 HTTP 409 `LEASE_LOST`，审核接受第 2 版，清单仅勾选已通过项目。此前双机证据仍见 [双机接力与租约计时](#双机接力与租约计时)。

SQLite 3.51.2 的双 Hub 共享合同 7 项通过。独立凭证用例跨两个 Hub 进程通过。Mantis 全量 Go、10 项定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。

提交 `1ea9116e` 的托管端到端、校验和 Windows 安装通过。安装报告验证 SQL 059 空库初始化及 SQL 009 升级。升级保留 9 条账本记录和 2 项任务。原生 WebView、重启、损坏账本拒绝及清理均通过。 [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47688297169) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47688297360) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47688297196)


提交 `1ea9116e` 的托管四库存储门禁和整个平台发布门禁均已通过。 [存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47688297136/job/146208180521) · [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47688297136/job/146208804764)


## SQLite 领单断连复验

2026-12-07（北京时间）。真实 SQLite 提交后丢失应答，复现队列领单和指定领单报告 `COMMIT_UNKNOWN`。新只读事务核对同一主体、请求 ID、参数摘要和原凭证，再按当前代次与租约状态返回原结果。

两种入口只签发一次租约。使用原参数显式重放返回同一令牌和代次，同键异参仍返回冲突。返回空结果的请求保留原结果，即使另一实例加入符合筛选条件的新任务。对端已释放原租约时返回 `LEASE_LOST`。回滚后任务仍待领取且没有尝试或领单事件，显式重试只领取一次。

同一主机的两个独立 MCP Agent 进程复验并发领单、掉线接手、审查和 `tasks.md` 回写。20 秒租约下实际接手 20.002 秒。旧令牌写入返回 HTTP 409，审核批准第 2 版。清单仅勾选已通过的项目。

SQLite 3.51.2 的双 Hub 共享合同 7 项通过，0 失败、0 跳过。Mantis 全量 Go 测试、9 项定向竞态、构建、vet、变更 lint 及 OpenSpec 严格校验通过。


提交 `13d6d4c2` 的托管四库存储门禁、端到端、校验及 Windows 安装通过。安装报告复核 SQL 059 空库初始化、SQL 009 升级后的原 9 条账本记录与 2 项任务。真实 WebView、重启、损坏账本拒绝及夹具清理通过。 [存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47689285565/job/146210871331) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47689285622) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47689285551) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47689285582)


## SQLite 知识清理断连复验

2026-12-07（北京时间）。真实 SQLite 提交后丢弃应答，复现仅文件清理、包含图谱的清理准备及最终结算均返回 `COMMIT_UNKNOWN`。只读核对匹配的请求 ID、策略指纹和已提交记录后，取回最终回执或续跑原日志。

准备与结算期间保留同一图谱维护锁。原批次只清理已登记的旧文件版本和图谱对象。对端加入后来符合条件的图谱对象后，此次清理仍保留该对象。显式重放返回相同计数，异参重放继续拒绝。

准备事务回滚时旧版本仍可读取，图谱与事件保持原状。结算事务回滚时图谱可能已删除，原日志保留数据库清理计数与对象身份。显式重试完成原结算，保留当前文件版本，最终每批只产生一次完成事件。缺少提交证明时原响应仍为 `COMMIT_UNKNOWN`。

SQLite 3.51.2 的 7 项双 Hub 共享合同通过，0 失败、0 跳过。REST、MCP/stdio 与 CLI 复验独立凭证、跨项目权限及工作区文件同步和冲突审核。Mantis 全量 Go、3 组定向竞态、构建、vet、变更 lint 和 OpenSpec 严格校验通过。


提交 `b7b564c8` 的整个平台发布门禁与 Windows 安装均已通过。 [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47689880107/job/146214670043) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47689880044)

提交 `1da78688` 的托管四库门禁、整个平台发布门禁、端到端、校验和 Windows 安装均通过。NSIS 安装报告核对了 SQL 059 首启、SQL 009 自动升级、原 9 条账本与 2 项任务、真实 WebView、重启及损坏账本拒绝。 [四库存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47690438902/job/146215212112) · [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47690438902/job/146216655795) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47690438936)


## ScyllaDB 知识清理准备断连复验

2026-12-07（北京时间）。使用 ScyllaDB 2025.1.17 真库与独立 CQL 会话。准备批次在条件提交后丢弃应答，另一会话确认原日志并推进租户根。此前返回 `COMMIT_UNKNOWN`，仍保留的写入记录阻止后续图谱清理。

Hub 在新授权快照核对原请求和策略指纹。确认准备日志后，仅按本次未决提交携带的写入 ID 和代次核对发布记录。该记录安全解除后续跑原批次。原准备事件、对端建单事件、清理完成事件按顺序各出现一次。保留受保护图谱、其他对象和当前文件版本。相同参数重放返回原删除计数。

提交前断连时没有原准备日志。旧文件、图谱与项目游标均保持原状，原发布凭据保留待核对。最终结算应答丢失和结算前中断仍按已有回执规则处理。

单节点原生 CQL 的 13 组定向竞态检查通过。首次本机与容器之间的运行触发数据库时钟校验，核对主机、容器和 CQL 时间后原命令复跑通过。保持原时钟门槛。同一宿主机的三成员 TLS 夹具使用两个 CQL 会话，在 29.24 秒内复验准备提交后续跑与提交前保留数据，通过两种情形。

Mantis 全量 Go、构建、vet、普通与集成标签变更 lint 及 OpenSpec 严格校验通过。


## ScyllaDB 原生回归逐项验收

2026-12-07（北京时间）。ScyllaDB 2025.1.17 三成员 TLS 夹具在原命令的 5 分钟总时限后结束。同一二进制发现 50 个原生租户用例，已有 27 个通过，剩余用例尚未完成。

夹具用二进制的 `-test.list` 发现原生租户用例，再逐项使用 2 分钟运行时限。每项必须产生实际通过记录。发现失败、零匹配、跳过或用例失败均返回非零。默认运行仍包含原有的副本掉线用例。`--native-contracts [TEST_REGEXP]` 可用于原生回归补验。

Bash 语法、ShellCheck 和变更空白检查通过。脚本合同复验正常通过、发现命令失败、零匹配、跳过及测试失败，后四种情况均被拒绝。真实 CQL 夹具也拒绝了零匹配的筛选。

在同机三成员 TLS 新夹具中按原始清单补跑缺失的 23 个用例，全部通过。两轮发现的测试名逐项一致。按用例名合并得到 50 项通过、0 项跳过。第一次运行的总时限和中断状态保留在原日志中。

提交 `bd9cc630` 的托管四库存储、端到端、校验与 Windows 安装通过。Windows 回执包含原生 WebView、空库 SQL 059、SQL 009 升级与数据保留、重启、损坏账本拒绝及清理。 [四库存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47693617037/job/146223929426) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47693616939) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47693617000) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47693617119)

知识清理另跑副本故障夹具。真实停止第三成员后，剩余两成员完成原清理恢复。第三成员重新加入后清理测试库。故障用例 15.80 秒通过。热点写入、看板稳定性和跨主机故障域仍按各自门槛验收。


## ScyllaDB 热点队列对照

2026-12-07（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三机架 TLS、RF3。提交 `ed7bd3cf` 的两个独立 Hub 跑通 7 项 HTTP 存储合同，0 失败、0 跳过。20 个 Agent 提交 80 笔建单，80 笔首次确认、持久化且可跨 Hub 重放。项目事件与任务数一致。写入 p95 为 829.48 ms。三个协调器共计 4,032 次 CAS 操作，包括 407 次读和 3,625 次写。容量夹具按原 50 ms 门槛退出失败。

单 Agent 的 40 笔串行原生写入全部确认，p95 为 18.89 ms。随后在同一集群用每轮独立的 keyspace，对两个原生 CQL 会话的共享与独立队列交替执行 4 轮。两组使用相同应用代码、20 个 Agent 和 80 笔请求。独立队列复用已有测试隔离方式，模拟两个进程各自排队。

| 队列 | p95（ms） | 提交头 CAS | 提交头冲突 | 保护 CAS 冲突 | 节点插入尝试 | 每笔提交的节点插入尝试 | 可回收节点 | 回收截止时间 UTC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 共享 A | 178.14 | 22 | 0 | 0 | 1,642 | 20.53 | 1,702 | 20:01:17.125 |
| 独立 A | 386.63 | 31 | 9 | 9 | 2,334 | 29.18 | 2,336 | 20:01:27.357 |
| 独立 B | 445.37 | 22 | 2 | 6 | 1,752 | 21.90 | 1,783 | 20:01:37.524 |
| 共享 B | 198.38 | 20 | 0 | 0 | 1,601 | 20.01 | 1,665 | 20:01:47.128 |

四轮各确认并持久化 80 笔。从另一会话核对每笔原回执与唯一任务事件。四轮可达节点数均为 827。记录回收候选数与截止时间时只扫描，不清理。节点插入数包含失败或重复尝试。

样本显示，独立队列增加了提交冲突和树写入尝试。共享队列的高并发 p95 也超过 50 ms。支持范围继续按双 Hub 与跨主机条件验收。复现队列对照使用 `MANTIS_SCYLLADB_TEST_HOTSPOT=admission bash e2e/mantis/scylladb-team-atomicity.sh`。生产后端与门槛保持原值。

HTTP 基线 Hub SHA-256 为 `2dbd51c8424fbb6bb005de9a95c7871898ff5140befb7eac13f362faae02b18c`。四轮原生样本通过，另通过 Mantis 全量 Go、构建、vet、集成标签变更 lint、Bash 语法、ShellCheck 和 OpenSpec 严格校验。


## ScyllaDB 暂存前的提交头提示

2026-12-07（北京时间）。写入已取得配对的读根保护和写入暂存登记时，构树后一律检查 `LOCAL_QUORUM` 头提示。发现修订号或存储代次前进即可跳过旧节点暂存。仍由准入阶段的 `LOCAL_SERIAL` 读取确认业务根，并以最终条件提交决定发布。 [ScyllaDB 一致性级别](https://docs.scylladb.com/manual/branch-2025.1/cql/consistency.html)

回归在构树过程中由对端推进头。旧实现写入 5 个过期节点，候选写入 0 个。滞后的 quorum 提示仍允许当前写入。若实际提交头已推进，滞后提示无法使旧候选发布。检查配对保护和发布见证的原有行为。

同机三机架 TLS、RF3 的两个独立 Hub 按基线 A、候选 A、候选 B、基线 B 交替运行。每轮 20 个 Agent 发起 80 笔写入，所有首次确认、持久状态、唯一事件和跨 Hub 原回执均一致。每轮 7 项 HTTP 存储合同通过，0 失败、0 跳过。

| 样本 | p95（ms） | CAS 读 | CAS 写 |
| --- | ---: | ---: | ---: |
| 基线 A | 810.50 | 415 | 3,285 |
| 候选 A | 659.18 | 394 | 3,470 |
| 候选 B | 713.76 | 370 | 2,894 |
| 基线 B | 782.68 | 420 | 3,817 |

候选两轮 p95 分别减少 18.7% 和 8.8%，CAS 读减少约 5% 和 12%。CAS 写一轮增加、一轮减少。四轮均未通过 50 ms 容量门槛。同库结论限于该夹具及两组配对，跨主机验证继续按原条件执行。

基线 Hub SHA-256 为 `2dbd51c8424fbb6bb005de9a95c7871898ff5140befb7eac13f362faae02b18c`，候选为 `0662c3c44de2b6eeff9d80fb741aeb927dbe294ef6292619d854900d943c84c5`。

定向竞态 6 组通过。三成员原生回归通过四项，覆盖任务及事件同根发布、撤权栅栏、知识清理断连恢复和运输鉴权。Mantis 全量 Go、构建、vet、集成标签 lint、格式检查及 OpenSpec 严格校验通过。

此前提交 `ed7bd3cf` 的四库存储及整个平台发布门禁均通过。 [四库存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/47694586871/job/146228039137) · [平台发布门禁](https://github.com/bingocatlion/agent-task/actions/runs/47694586871/job/146228126142)


## PostgreSQL 正向激活断连复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS 1.3、两个独立连接池。MongoDB 和 ScyllaDB 的源归档投影通过各自的公开暂存入口，两种激活在 PostgreSQL 提交后丢失应答时原来均返回 `COMMIT_UNKNOWN`。回归在真实目标提交边界注入故障。

两种激活从新的一致性快照核对原目标 ID、原封存证明、Owner 和目标写入栅栏，再返回原激活回执。提交前断连时目标仍处于暂存，直接写业务表返回 SQLSTATE 55000。提交后断连时另一连接池已经能创建项目，原请求仍取回相同激活时间和源封存证明，后续项目保留。

显式重试返回同一激活。修改封存时间或使用其他 Owner 凭证被拒。沿用原迁移账本、数据校验和切库路径。两个故障注入用例接入 PostgreSQL 托管真库夹具。

真实 ScyllaDB 2025.1.17 → PostgreSQL 完成知识数据和 OpenSpec 工作区切换，保留原回执。真实 MongoDB 8.0.32 三成员 TLS → PostgreSQL 复验原封存证明、漂移拒绝、激活回滚、独占写入和原生恢复副本身份。故障注入使用受控源归档投影，并在真实 PostgreSQL 提交边界重现两个故障分支。

PostgreSQL TLS Go 与 CLI 全套夹具通过。Mantis 全量 Go、构建、vet、带集成标签的变更 lint、ShellCheck 和 OpenSpec 严格校验通过。

提交 `925b0cf0` 的托管校验、端到端及 Windows 安装通过。Windows 安装回执核对 SQL 059 首启、SQL 009 自动升级、原生 WebView、数据保留、重启与损坏账本拒绝。 [托管校验](https://github.com/bingocatlion/agent-task/actions/runs/47695977016) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47695977095) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47695977148)

## MongoDB 正向切换源库断连复验

2026-12-07。MongoDB 8.0.32 同机三成员 TLS、BSON 030 和 PostgreSQL 16.15 TLS、SQL 057。MongoDB 源库封存在 PostgreSQL 目标通过就绪核验后执行。冻结和取消使用独立 MongoDB 数据库与 Owner。真实驱动对三项事务分别注入提交前中断和提交后应答丢失。

| 操作 | 提交前中断 | 多数派提交后丢失应答 |
| --- | --- | --- |
| 冻结 | 保留开启状态和原代次，原调用返回 `COMMIT_UNKNOWN`。 | 独立连接先看到冻结，原调用回读原物理库标识、操作 ID 和冻结代次。 |
| 取消 | 保留冻结状态和原代次，原调用返回 `COMMIT_UNKNOWN`。 | 独立连接回读取消结果并成功创建新项目，原调用回读同一开放代次。 |
| 封存 | 保留原冻结状态和代次，原调用返回 `COMMIT_UNKNOWN`。 | 另一连接读到对应 PostgreSQL 目标及原备份坐标，原调用返回同一封存时间和写入代次。 |

修复前，三项已提交的操作均返回 `COMMIT_UNKNOWN`。修复后在原物理数据库开启只读快照，核验当前 Owner、全部写栅栏及原冻结见证，再比对操作 ID 与代次。封存额外核验目标、备份摘要及原来源。匹配失败或超过读取时限时保留原不确定结果。三项显式重试都返回原回执，源库代次仅推进一次。

复验入口为 `MANTIS_MONGO_RETURN_SEAL_ONLY=1` 和 `e2e/mantis/postgres-schema.sh --mongodb-stage`，其中 `TestMongoSourceCutoverRecoversMajorityCommit` 以 Go 竞态检测运行。双库继续通过 PostgreSQL 接写、回迁预约和暂存、MongoDB 独占接写与恢复副本停写。MongoDB 三成员切主后的存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `3eb50854027fa3a460d0b1f142dc2975d0d0d81c6acb9593ca0625e7cd444cd9`。跨主机故障域和团队负载由 6.1、6.5 跟踪。

## MongoDB 回迁预约与暂存断连复验

2026-12-07。PostgreSQL 16.15 TLS、SQL 057 与 MongoDB 8.0.32 同机三成员 TLS、BSON 030。定向用例从已冻结并验证的 PostgreSQL 快照读取项目、计划、任务和事件，在独立的 MongoDB 目标对预约和核心暂存分别注入两种提交故障。

| 场景 | 实测结果 |
| --- | --- |
| 预约事务在提交前中断 | 返回 `COMMIT_UNKNOWN`。独立连接查询无预约、无停写栅栏。 |
| 预约提交后丢失应答 | 另一连接先看到多数派预约。原调用从原物理目标回读同一预约时间和源摘要，九条栅栏处于冻结状态。 |
| 核心暂存在提交前中断 | 返回 `COMMIT_UNKNOWN`。独立连接查询无核心阶段回执，项目行数为零。 |
| 核心暂存提交后丢失应答 | 另一连接先看到多数派阶段回执。原调用返回同一预约、复制数和待复制数，显式重试得到同一回执，目标修订号只增加一次。 |

修复前，两个已提交的场景仍返回 `COMMIT_UNKNOWN`。暂存命令共用只读快照回查入口。回查绑定物理目标和原预约，并执行各阶段已有的回执和数据校验。缺少对应阶段回执时，写入栅栏拒绝补写。读取超时、目标变化或回执无法核对时保留未知状态。

真库实测包含定向注入的两种写入，以及全部 17 个暂存阶段的常规执行和只读核验、唯一封存、目标接写和恢复副本停写。切主后的存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `8e467e13ce730cc6da851f7cabeff8b54106e18dd222f749e282225daf1b0878`。复验使用 `MANTIS_MONGO_RETURN_SEAL_ONLY=1` 和 `e2e/mantis/postgres-schema.sh --mongodb-stage`，同一入口由 GitHub Actions 的 MongoDB 存储作业执行。跨主机故障域和团队负载继续由 6.1、6.5 跟踪。

## MongoDB 回迁接写断连复验

2026-12-07。PostgreSQL 16.15 TLS、SQL 057 与 MongoDB 8.0.32 同机三成员 TLS、BSON 030。真实 PostgreSQL 源先冻结并只向一个物理 MongoDB 目标签发封存证明。定向夹具在已暂存目标的接写事务注入两种提交故障。

| 场景 | 实测结果 |
| --- | --- |
| MongoDB 在提交前返回不确定结果 | 原调用保留 `COMMIT_UNKNOWN`。另一连接只读确认无接写回执，打开的写栅栏数量为零。 |
| MongoDB 提交后丢失应答 | 修复前原调用返回 `COMMIT_UNKNOWN`。修复后以多数派读取原物理目标的接写回执，核对原封存证明，返回已提交的写代次。回读前另一连接已写入新项目。 |
| 复验原坐标及源库 | 两个 CLI 请求取回原回执。目标写代次为 5，9 条写栅栏开放，原建单回执可取回。PostgreSQL 源与恢复的 MongoDB 副本保持停写，恢复副本的 9 条栅栏维持关闭。 |

真实驱动的定向竞态测试和三成员切主后的 MongoDB 存储合同均通过，合同为 7 通过、0 失败、0 跳过。Hub SHA-256 为 `41f61da7d374123680b1b3cceb3bb935a02a75db06ea8f28bc342e64ef2bd817`。GitHub Actions 的 MongoDB 存储作业运行此夹具。使用 `MANTIS_MONGO_RETURN_SEAL_ONLY=1` 执行 `e2e/mantis/postgres-schema.sh --mongodb-stage` 可在本地复验。跨主机故障域和容量继续由 6.5 跟踪。

## MongoDB 回迁封存断连复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS 1.3、SQL 057，使用两个独立连接池。在真实封存事务提交后丢失应答时，旧实现返回 `COMMIT_UNKNOWN`，此时对端已经读到原封存回执。

新实现使用独立的一致性快照核对原 PostgreSQL 实例、冻结代次、当前 Owner、MongoDB 目标 ID、源和目标摘要、见证摘要及写入栅栏。提交前的断连仍返回 `COMMIT_UNKNOWN`，无回执且业务写入被 SQLSTATE 55000 拒绝。提交后的断连返回包含原封存时间和数据库执行主体的同一回执。恢复及显式重放没有重新调用目标验证，其他目标和非 Owner 无法取得该回执，已封存源库拒绝取消。故障注入用受控 MongoDB 目标核验回执，在真实 PostgreSQL 提交边界重现两类断连。

另用真实 MongoDB 8.0.32 同机三成员 TLS、BSON 030 与 PostgreSQL SQL 057 运行 CLI。两个合格目标竞争时仅一个获得封存。目标接写事务的回执插入失败后保持停写，随后获准目标独占接写，并发重试返回原回执，保留原建单结果且可再次导出。恢复副本的九条写入栅栏仍在。切主后的共享合同 7 项通过、0 项失败、0 项跳过。跨主机故障域和团队负载仍按 OpenSpec 门槛验收。

定向断连用例接入 PostgreSQL 托管真库入口。PostgreSQL TLS Go 与 CLI 全套、Mantis 全量 Go 测试及构建、vet、变更 lint、ShellCheck 和 OpenSpec 严格校验通过。前一提交 `852f2e5f` 的四库、平台、校验、端到端和 Windows 安装已通过。 [平台门禁](https://github.com/bingocatlion/agent-task/actions/runs/47697160339) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47697160312) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47697160308) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47697160450)

## PostgreSQL 正向暂存断连复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS 1.3、SQL 057，使用两个独立连接池。以受控 MongoDB 和 ScyllaDB 归档投影在真实 PostgreSQL 提交边界注入故障。旧实现对两种来源的成功暂存均返回 `COMMIT_UNKNOWN`，此时另一连接已读到目标回执。

提交前断连时，目标仍未暂存，项目行数为零且没有目标回执。提交后断连时，对端能读到原目标及已复制项目，直接写项目被 SQLSTATE 55000 拒绝。原调用从新的一致性快照核对账本、栅栏、原目标身份、归档坐标和复制统计，再返回此前的完整回执。显式重试返回相同暂存回执。

另在对端激活并新建项目后丢弃原暂存应答。对账保留 `COMMIT_UNKNOWN`，不会把已接写的目标作为暂存结果返回，对端的新项目可继续读取。这两条定向用例接入 PostgreSQL 托管真库脚本。

真实 ScyllaDB 2025.1.17 到 PostgreSQL 的知识数据和 OpenSpec 工作区切换均通过。MongoDB 8.0.32 三成员 TLS、BSON 030 与 PostgreSQL SQL 057 通过 CLI 双向迁移、独占接写、原建单回执重放和恢复副本停写。MongoDB 切主后的双 Hub 合同 7 项通过、0 项失败、0 项跳过。跨主机故障域及容量仍按 OpenSpec 门槛验收。

PostgreSQL TLS Go 与 CLI 全套、Mantis 全量 Go 测试及构建、vet、变更 lint、ShellCheck 和 OpenSpec 严格校验通过。前一提交 `763eb179` 的四库、平台、校验、端到端和 Windows 安装已通过。 [平台门禁](https://github.com/bingocatlion/agent-task/actions/runs/47698544931) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47698544913) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47698544865) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47698544969)

## ScyllaDB 保护状态预读与热点对照

2026-12-07（北京时间）。运行时登记读根和暂存保护、登记发布见证以及释放保护时，使用 `LOCAL_QUORUM` 读取候选状态。只有命中该状态原修订号的条件提交才确认更新。候选状态无须更新、返回拒绝、校验失败或修订不再匹配时，重新串行读取再决定结果。提交应答丢失以串行读核对原保护。租户头的原有串行可见性与发布条件继续生效。 [ScyllaDB 一致性级别](https://docs.scylladb.com/manual/branch-2025.1/cql/consistency.html)

定向测试复现旧路径对三个成功保护更新执行三次串行读取。实现后，三次保护更新均由候选状态加条件提交确认。回归覆盖滞后快照上的旧维护栅栏、对端新冻结、已提交登记的应答丢失和误判为无操作的释放。对端冻结后只签发读根保护，释放后保护记录和见证清空。

ScyllaDB 2025.1.17、CQL 004、同机三机架 TLS、RF3。按基线 A、候选 A、候选 B、基线 B 顺序跑两个独立 Hub 的对照。每轮 20 个 Agent 发起 80 笔请求，持久任务、唯一事件和对端重放均核对一致。每轮 7 项 HTTP 合同通过、0 项失败、0 项跳过。

| 样本 | 写入 p95（ms） | 协调器 CAS 读 | 协调器 CAS 写 |
| --- | ---: | ---: | ---: |
| 基线 A | 1,073.83 | 373 | 3,009 |
| 候选 A | 707.66 | 280 | 2,949 |
| 候选 B | 698.30 | 284 | 3,726 |
| 基线 B | 715.03 | 387 | 3,467 |

两个配对的 p95 分别下降 34.1% 和 2.3%，CAS 读下降约 25% 和 27%。CAS 写一轮下降、一轮上升。50 ms 门槛未通过，容量脚本按原门槛退出 1。跨主机容量和拓扑仍由 7.6 验收。

基线 Hub SHA-256 为 `4e0b4692e66e9be7314b32a62e273cca6508e0da6b25f7ceb639acd232297a13`，候选为 `1c95eb149a46ca80e9c8099bf9f6f625d64457436aa7b4a01804d15c5517552a`。

三成员 ScyllaDB 真库原生回归 5 项通过，覆盖任务、事件与回执同根发布、撤权栅栏、知识清理准备断连恢复、登记应答和首次确认同时丢失、读根保护与可恢复回收。MongoDB 三成员 TLS 加认证的多数派恢复及双 Hub 合同 7 项通过。全量 Go 测试与构建、ScyllaDB 竞态测试、带集成标签的 vet 和 lint、ShellCheck 及六个 OpenSpec 变更严格校验通过。

前一提交 `3894080f` 的四库、平台、校验、端到端和 Windows 安装已通过。 [平台门禁](https://github.com/bingocatlion/agent-task/actions/runs/47701322793) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/47701322889) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/47701322835) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/47701322966)

## PostgreSQL 送审锁后单批复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS、SQL 057。原成组送审使用五次数据库驱动操作，包括开始事务、授权、项目锁与回执查找、业务写入和提交。现在只发送一个含项目锁和锁后语句的业务批次，从五次减为四次。

锁后语句按当前时间核对凭证、租约及历史或本地回执。需要写入时，成功更新的任务行派生审核代次、检查点、事件、笔记、MongoDB 回迁所需的凭证来源和原回执。导入的 SQLite 交接仍优先，受权的断连对账保留已提交结果，可选续领继续用独立事务。两个连接池复验项目锁等待期间租约过期、凭证来源写入失败、回执插入失败、UTC 检查点和原回执重放。租约过期或强制写入失败时任务状态和相关写入全部保留原值。

跨库回归捕获了冻结库语句级触发器对空更新的拒绝。冻结拒绝后另开事务执行纯读取 SQL，在有效凭证下核对历史回执。断连对账也使用该读路径。找不到原回执时保留相应的冻结或未知提交结果。

同机双 Hub 使用低权限运行角色、同步提交和 TLS `verify-full`。实例 B 的数据库链路每方向注入 2 ms 延迟。每轮由 20 个 Agent 对同一项目的一万项任务执行 1,280 笔标准混合写入。表中延迟为 p95，单位毫秒。

| 样本 | 成功写入 | 送审 | 混合写入 | 实例 B 混合写入 | 看板首屏 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 1,280 | 137.7 | 198.2 | 201.7 | 97 |
| 候选 A | 1,280 | 100.7 | 195.2 | 200.3 | 95 |
| 候选 B | 1,280 | 113.5 | 196.6 | 203.2 | 95 |
| 基线 B | 1,280 | 154.8 | 198.7 | 203.9 | 96 |

两组送审 p95 分别下降 26.9% 和 26.7%。混合写入 p95 下降约 1.5% 和 1.1%，四轮均高于 50 ms 门槛。授权第二台主机的 TCP 连接建立后，在 SSH 密钥交换前关闭。真实跨主机负载与共享图谱存储继续由 5.5 验收。

基线 Hub SHA-256 为 `218385959680c10ec08bb0a3e4a641b0846d5509028217243920da948da0203c`，候选为 `4c1aec4ec140abd2c6055464e660c89788775a1cb2b98cc40b42fab3b72d6cec`。

PostgreSQL TLS Go 与 CLI 两路均通过。MongoDB 8.0.32 三成员 TLS 与 PostgreSQL SQL 057 回迁再验完成独占封存、接写、原回执重放和恢复副本停写，MongoDB 双 Hub 合同 7 项通过。全量 Go、构建、带集成标签的 vet 与变更 lint、ShellCheck 和六个 OpenSpec 变更严格校验通过。

## PostgreSQL 托管验收分流

2026-12-07（北京时间）。提交 `78c0e709` 的 PostgreSQL 托管测试打印完整通过标记后，在任务清理阶段触及 10 分钟上限。该作业被取消，四库存储门禁及平台门禁随之失败。SQLite、MongoDB、ScyllaDB、校验、端到端和 Windows 安装各自通过。 [上一轮 PostgreSQL 作业](https://github.com/bingocatlion/agent-task/actions/runs/47702608845/job/146249858317)

PostgreSQL 真库验收分为 `--go-only` 与 `--cli-only`，使用独立的临时数据库和 CI 作业。CLI 路径继续输出并验证原 PostgreSQL 合同报告，也运行切库后的 Go 回执重放。另一路覆盖存储竞态、跨库受保护数据及授权。两路结果同时参与原有必过门禁，每路仍限 10 分钟。本地直接运行同一脚本可顺序执行完整套件。

已在本机分别运行两条入口并确认两个进程成功退出。CLI 路径生成并通过校验的 PostgreSQL 合同报告包含 7 项通过、0 项失败、0 项跳过。Go 路径复验了冻结的 ScyllaDB 迁移目标仍能读取原交接回执。

## ScyllaDB 源库切换断连复验

2026-12-07（北京时间）。使用 ScyllaDB 2025.1.17、三成员 TLS、RF3 和两个独立 CQL 会话。先在真库复现旧实现返回错误冻结代次。原请求提交后丢失应答，另一会话解除冻结并用同一操作 ID 重新冻结。调整后回查完整冻结令牌，原请求返回 `COMMIT_UNKNOWN`，新冻结仍有效。

`bash e2e/mantis/scylladb-team-atomicity.sh --cutover-receipts` 先运行健康集群，再实际停止第三成员重跑五个子场景。两轮都通过，停机成员重新加入后完成清理。CQL 故障在驱动调用边界注入，成员停机通过 Docker 执行。

| 场景 | 真库结果 |
| --- | --- |
| 冻结 | 提交前中断保留源状态。提交后应答丢失恢复原令牌，重复读取同一代次，且源端拒绝新任务。 |
| 解冻 | 提交前中断保留写栅栏。提交后另一会话可立即建单，原调用回查成功，重放保留单条任务事件。 |
| 请求取消 | 提交后取消的原请求返回 `COMMIT_UNKNOWN`，独立会话查到已提交的冻结。 |
| 同操作 ID 再冻结 | 旧调用返回 `COMMIT_UNKNOWN`，新令牌及写栅栏保留。 |
| 封存 | 提交前中断保留冻结。提交后可恢复原封存和归档坐标，拒绝改换目标、解冻及写入，保留归档根读取。 |

单成员停机测试覆盖 ScyllaDB 源库，使用真实冻结归档坐标及夹具目标标识。另用 `MANTIS_SCYLLA_KNOWLEDGE_CUTOVER=only bash e2e/mantis/postgres-schema.sh` 通过 ScyllaDB 到 PostgreSQL TLS 的受保护知识与计划工作区迁移，包括目标激活和历史回执重放。跨物理主机部署与容量门槛继续由 7.6 验收。

## ScyllaDB 维护保护代次断连复验

2026-12-07（北京时间）。使用 ScyllaDB 2025.1.17、三成员 TLS、RF3 与两个独立 CQL 会话。在原 CQL 提交完成后模拟应答丢失，第二会话在原调用回查前释放原固定或栅栏，再用相同操作 ID 建立新代次。修复前两种旧调用都返回了新代次，修复后都返回 `COMMIT_UNKNOWN`。

| 操作 | 独立会话核对 |
| --- | --- |
| 快照固定 | 新固定仍绑定同一个快照根。显式重试返回新固定，旧代次的令牌无法释放它。 |
| 清理栅栏 | 新栅栏保留原水位并继续拒绝任务写入。显式重试返回新栅栏，旧代次的令牌无法结束清理。 |

使用 `bash e2e/mantis/scylladb-team-atomicity.sh --protection-receipts`。维护与源库切换两组合同分别在健康及第三成员实际停机时通过。每次停机测试均在成员重新加入后清理。故障注入位于 CQL 驱动调用边界，实际停机与重新加入由 Docker 执行。此轮验收覆盖保护状态与回执，跨物理主机拓扑及 50 ms 热点写入门槛继续由 7.6 验收。

另一轮健康三成员真库复验图谱清理、知识清理断连、冻结归档恢复和节点清理读保护，四项均通过。Mantis 全量 Go 测试、构建、带集成标签的 vet、变更 lint、ShellCheck 和六个 OpenSpec 变更严格校验通过。

## ScyllaDB 建单规划预读对照

2026-12-07（北京时间）。在 12 核 Apple Silicon 主机、Docker 约 7.75 GiB 内存、ScyllaDB 2025.1.17、CQL 004、同机三机架 TLS、RF3 环境验证。20 个 Agent 向两个独立 Hub 进程发起 80 笔建单。每轮使用独立 keyspace，按基线 A、候选 A、候选 B、基线 B 顺序执行。

批量预读同一受保护根中的凭证、项目、计划、目录与依赖。已验证叶节点可继续预读 Agent、项目授权、原回执与目录尾页。每条命令仍按自身通道与授权规划，从批内覆盖读取更早命令的更新，并按原发布期限提交。回归复现原路径逐条读取，检查批读缺行时的逐条回退。跨项目写入依旧被拒绝，原回执与依赖关联一致。

| 样本 | HTTP 写入 p95（ms） | 协调器 CAS 读 | 协调器 CAS 写 |
| --- | ---: | ---: | ---: |
| 基线 A | 695.87 | 276 | 3,010 |
| 候选 A | 549.71 | 279 | 2,757 |
| 候选 B | 473.62 | 291 | 3,637 |
| 基线 B | 693.20 | 276 | 3,036 |

四轮各确认、持久化和跨 Hub 重放 80 笔，任务和事件一一对应。7 项 HTTP 存储合同每轮全部通过。两组 p95 分别下降 21.0% 和 31.7%。CAS 读均略增，CAS 写一轮减少、一轮增加。所有轮次的 50 ms 容量门槛均失败。

同一原生队列模型的两组对照中，单条节点读取次数分别从 2,103 降到 268、从 2,190 降到 275。批读轮次从 145 增至 478、从 151 增至 474，批读节点数从 2,395 增至 4,226、从 2,427 增至 4,306。热点 p95 分别从 278.33 升到 291.09 ms、从 459.14 降到 269.57 ms。四轮均确认 80 笔，提交头比较均为 21 次且无冲突，可达节点均为 827。原生路径的延迟改善存在波动。

`bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY` 保留容量门槛及四份报告。基线 Hub SHA-256 为 `e6410172df6c11983845a34aa694a4a1d594e15e2474223062060574263e3b3b`，候选为 `0c009294e0f33166f888c8c8655fd7211f7a91b1a29368abd37dd94a7f7716ef`。跨物理主机容量继续按 7.6 验收。

三成员真库五项定向回归通过，覆盖任务、事件和回执同根发布、旧任务编辑撤销、并发撤权、维护代次和源库切换。建单批次竞态测试、Mantis 全量 Go、构建、集成标签 vet 与变更 lint、格式和 OpenSpec 严格校验通过。

## ScyllaDB 重试暂存复用对照

2026-12-07（北京时间）。以 `d235013f` 为原路径，在同机三成员 TLS、RF3、CQL 004 的 ScyllaDB 2025.1.17 上做四次配对对照。每次按基线 A、候选 A、候选 B、基线 B 的顺序，用独立 keyspace 和两个独立 Hub 进程运行。20 个 Agent 每轮发出 80 笔建单。四次对照共 16 轮，每轮七项 HTTP 存储合同通过，80 笔首次确认、持久化与跨 Hub 重放一致。

| 试验 | A 组基线 → 候选 p95（ms） | B 组基线 → 候选 p95（ms） | 候选 CAS 写 A / B |
| --- | ---: | ---: | ---: |
| 只保留任务 ID 并预读碰撞路径 | 356.47 → 544.92 | 526.17 → 530.36 | 3,132 / 2,914 |
| 批次由四个扩大到八个命令 | 538.43 → 645.84 | 600.30 → 562.25 | 3,824 / 3,081 |
| 保留 ID 和按窗口复核暂存地址 | 568.06 → 508.58 | 590.27 → 522.73 | 2,748 / 2,751 |
| 保留 ID 和按完整暂存复核地址 | 520.36 → 527.49 | 555.91 → 516.13 | 3,168 / 2,762 |

前两项试验结果保留供对照。生产建单批次上限保留四个命令及 64 个任务。完整暂存路径在确知失去提交头比较后继续沿用同一次调用的任务 ID。前次暂存结果在新保护期经 quorum 字节核对后才复用。缓存只保留本调用已经验证的地址。无法确认时按原摘要重走条件暂存。回归覆盖旧节点被回收、内容不匹配及原任务 ID 重放。

最终候选 A 组 p95 上升 1.4%，CAS 写由 2,829 增至 3,168。B 组 p95 下降 7.2%，CAS 写由 3,164 降至 2,762。修复减少了已证实节点的重复条件写，生产路径的尾延迟仍有波动。四种试验的所有样本均超过 50 ms，跨物理主机容量继续按 7.6 验收。

基线 Hub SHA-256 为 `5720abeac631c2caec4504889e02bce1f4b7d640716a677453b124e3fc82863b`，最终候选为 `3b2db91746656afabc0826790e466c256b5e8ca757e9956f40a270160ecf6faf`。复现使用 `bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY`。

真实 CQL 两会话用例让另一项目先提交并推进提交头。建单重试发布原任务 ID，复用原不可变任务节点，第二个会话可按原键取回同一任务。用例已加入 `bash e2e/mantis/scylladb-team-atomicity.sh --protection-receipts` 的健康集群场景。

## MongoDB 停写后的清单回执

2026-12-07（北京时间）。使用 MongoDB 8.0.32、BSON 030、同机三成员 TLS 和两个独立客户端。原实现已持久化清单确认，租户停写后按原确认 ID 重试返回 `STORAGE_FROZEN`。修改后从新快照核对当前 Owner 和原报告摘要。

| 场景 | 真库结果 |
| --- | --- |
| 停写后取回原确认和原冲突 | 返回首次记录的时间、结果及文件摘要。 |
| 同 ID 修改文件摘要，新建确认 ID | 分别返回 `CONFLICT` 和 `STORAGE_FROZEN`。 |
| 普通 Agent 重放原确认 | 返回 `FORBIDDEN`。 |
| 核对项目 BSON 及写入栅栏 | 项目文档字节和栅栏版本保持一致。原冲突和确认各保留一条事件。 |

`TestMongoLiveReconciliation/writeback_recovers_its_committed_proof` 复现提交前失败、提交应答丢失和停写。 [MongoDB 真库用例](../../../mantis/hub/storage/mongodb/reconciliation_integration_test.go)

使用 `bash e2e/mantis/postgres-schema.sh --mongodb-stage MONGOD HUB_BINARY` 启动原生 PostgreSQL 及 MongoDB。原 Hub 写入确认和冲突后冻结源租户，从第二个 Hub 和重启后的 Hub 请求原 HTTP 路由。另一个清单的待回写项与源库冻结状态保持一致。 [双 Hub HTTP 验收](../../../e2e/mantis/mongodb-tls-fault.mjs)

## ScyllaDB 热点条件批次计数复验

2026-12-07（北京时间）。同机三成员、三机架 TLS、RF3，ScyllaDB 2025.1.17、CQL 004。热点夹具原先只记录逐条条件插入。原生真库用已有节点拒绝整批后补齐缺失节点。该用例修正前计到 2 次，修正后计到 4 个对象尝试，包含被拒批次中的两项。原节点创建时间及写入代次保持。生产写入路径沿用原实现。 [原生 CQL 用例](../../../mantis/hub/storage/scylladb/tenant_node_batch_integration_test.go)

| 轮次 | p95（ms） | 对象插入尝试 | 条件批次 / 被拒 | 提交头 CAS / 冲突 | 保护 CAS / 冲突 | 可回收候选 | 水位 UTC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 共享 A | 138.84 | 2,039 | 179 / 0 | 22 / 0 | 66 / 0 | 1,740 | 05:02:45.866 |
| 独立 A | 257.56 | 2,608 | 207 / 18 | 30 / 8 | 107 / 14 | 2,129 | 05:02:56.101 |
| 独立 B | 330.70 | 2,496 | 215 / 15 | 28 / 7 | 88 / 3 | 2,069 | 05:03:06.803 |
| 共享 B | 119.93 | 1,985 | 193 / 0 | 22 / 0 | 66 / 0 | 1,686 | 05:03:18.003 |

各轮 20 个 Agent 的 80 笔建单均确认、持久化，另一会话核对原任务回执及唯一事件。可达节点均为 827，回收按表中水位预览。同分桶并发写入计数分别为 0、16、11、0。各轮未出现结果不明确的条件批次。这是两个原生 CQL 会话的样本。独立队列模拟各进程互不共享队列，50 ms 的双 Hub HTTP 门槛和真实跨主机拓扑继续验收。

复现命令为 `MANTIS_SCYLLADB_TEST_HOTSPOT=admission bash e2e/mantis/scylladb-team-atomicity.sh`。`--protection-receipts` 在托管门禁运行原生条件批次回归。 [热点夹具](../../../mantis/hub/storage/scylladb/runtime_load_integration_test.go)

## ScyllaDB 建单重试头提示对照

2026-12-07（北京时间）。ScyllaDB 2025.1.17、CQL 004、同机三机架 TLS、RF3、双 Hub。候选复用开始暂存前读到的更高提交头来登记下一次保护，之后仍以串行读取得实际授权根。原实现和候选在受控用例分别执行 3 次和 2 次串行读取。候选在真库复验提示仍有效及提示已被另一次提交取代，两种情况都能返回并跨会话重放原任务。

| 对照组 | 基线 p95（ms） | 候选 p95（ms） | 基线确认、持久化、重放 | 候选确认、持久化、重放 | 基线 → 候选 CAS 读 / 写 |
| --- | ---: | ---: | --- | --- | --- |
| 第一轮 A | 650.34 | 767.01 | 80 / 80 / 80 | 79 / 79 / 79 | 287 / 2,772 → 336 / 2,983 |
| 第一轮 B | 577.77 | 956.11 | 80 / 80 / 80 | 80 / 80 / 80 | 307 / 2,980 → 318 / 3,368 |
| 第二轮 A | 665.34 | 557.69 | 80 / 80 / 80 | 80 / 80 / 80 | 311 / 3,345 → 287 / 2,659 |
| 第二轮 B | 612.35 | 554.20 | 80 / 80 / 80 | 80 / 80 / 80 | 293 / 3,038 → 280 / 2,842 |
| 第三轮 A | 549.55 | 500.60 | 80 / 80 / 80 | 80 / 80 / 80 | 287 / 2,763 → 326 / 3,394 |
| 第三轮 B | 517.93 | 695.75 | 80 / 80 / 80 | 80 / 80 / 80 | 284 / 2,667 → 282 / 2,791 |

12 个样本各通过七项基础 HTTP 合同，另行统计热点结果。第一轮候选 A 返回一次 `CONFLICT`，该请求未留下持久任务。第一轮期间宿主机同时运行 Go 回归，第二和第三轮避开本机 Go 测试。候选的 p95 在六组中三组改善、三组变慢，全部高于 50 ms。生产继续使用原路径，试验保留在本地分支 `codex/mantis-scylla-reuse-stage-head-hint`。

使用 `bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY` 复跑同库交替对照。基线 Hub SHA-256 为 `5aa5134577cd92ed0b95eec99132866453ba0c368186d2db4895e756f86a525e`，候选为 `95d99c5f3188fd3cc64fd73d8db3b13cd87a281b08fbfc46c75df777bfb3f8c7`。

## ScyllaDB 建单保护切换复验

2026-12-07（北京时间）。以 `b46811bc` 的生产路径运行隔离的分段计时构建。ScyllaDB 2025.1.17、CQL 004、同机三成员 TLS、RF3，两个独立 Hub。20 个 Agent 的 80 笔建单全部确认、持久化并跨 Hub 重放。22 个建单批次共尝试 42 次，其中 14 次在暂存前发现头已前进，6 次失去最终条件提交。该轮未观测到预读头过时。按批计算的排队 p95 为 389.06 ms，保护登记为 69.21 ms，释放保护为 56.43 ms。该轮 HTTP p95 为 465.72 ms。批次和 HTTP 分位数分别统计。

对明确失效的建单保护，在下一次登记的 CQL 条件提交中交换旧保护与新保护。下一次读取业务前仍要确认新根。有旧发布见证时，以更新的串行头确认旧见证无法再发布。定向测试覆盖预读头过时、交换已提交但应答丢失、交换前取消和重试耗尽。三成员真库两会话复现另一项目先提交，写入方的保护提交由 6 次变为 5 次。任务 ID、原暂存节点与跨会话重放保持一致。

| 样本 | HTTP 写入 p95（ms） | 协调器 CAS 读 | 协调器 CAS 写 |
| --- | ---: | ---: | ---: |
| 基线 A | 587.32 | 280 | 3,284 |
| 候选 A | 534.85 | 310 | 3,317 |
| 候选 B | 515.91 | 297 | 3,574 |
| 基线 B | 588.79 | 280 | 2,830 |

同一三成员集群交替跑基线 A、候选 A、候选 B、基线 B，使用独立 keyspace。每轮七项 HTTP 合同通过，20 个 Agent 的 80 笔均确认、持久化并可跨 Hub 重放。两组 p95 分别下降 8.9% 和 12.4%。协调器总 CAS 读写在候选两轮均增加。50 ms 门槛仍未达到，跨物理主机继续验收。

使用 `bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY` 复现。基线 Hub SHA-256 为 `19e8a63251fc92edc7c907aa3c4342a470347b36181c2f985fa3fefa9ded8e5b`，候选为 `38f86eb11d7f3fd438c99dc4b48af63b8d49a25300b078f8e080b9239ebbefbd`。

候选本机三成员真库的原生套件 53 项全部通过。提交 `9866bfe7` 的托管 ScyllaDB 作业也复验建单保护切换、两个副本分别停机后重新加入集群，以及单节点 HTTP 的七项合同。 [托管 ScyllaDB 作业](https://github.com/bingocatlion/agent-task/actions/runs/47743514350/job/146379944327)

## MongoDB 心跳事务内详情容量对照

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS 及两个 Hub 进程。候选在普通心跳的续租事务中返回任务详情，省去提交后的独立读取事务。只有心跳权限的凭证继续使用租约续期，直接请求任务详情会在续期前被拒绝。回归覆盖事务边界、续租时间、最近 100 条笔记和依赖状态。Mantis Go 全量和 MongoDB 适配器套件通过。

运行顺序为候选 A、基线 A、基线 B、候选 B。各轮重新建立集群，实际停止主节点，新主当选后以 20 个 Agent 和 10,000 条任务运行混合负载。首轮后清理了闲置 Go 构建缓存，再运行后三轮。

| 样本 | 心跳 p95（ms） | 混合写入 p95（ms） | 双 Hub 看板首屏 p95（ms） | 写入成功 / 尝试 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 326.2 | 357.0 | 178 / 162 | 1,280 / 1,280 |
| 候选 A | 407.0 | 407.0 | 195 / 168 | 1,280 / 1,280 |
| 基线 B | 405.2 | 374.7 | 177 / 182 | 1,280 / 1,280 |
| 候选 B | 452.2 | 412.9 | 167 / 163 | 1,280 / 1,280 |

混合写入两组均变慢，分别为 357.0 → 407.0 ms 和 374.7 → 412.9 ms。四轮均超过 50 ms 写入门槛，看板首屏均低于 500 ms 门槛。发布继续使用基线，候选保留在本地分支 `codex/mantis-mongo-heartbeat-detail`。项目写入准入争用、跨主机故障域及团队负载继续由 6.1 和 6.5 跟踪。

用 `MANTIS_MONGO_CAPACITY_REPORT=REPORT.json node e2e/mantis/mongodb-tls-fault.mjs MONGOD HUB_BINARY` 复跑。基线 Hub SHA-256 为 `fb8d280d2f85cafe7627e7d50df5796c2d271c28eff382605607fe8e361db43b`。候选 Hub SHA-256 为 `725d942e10c8eed0754111eae600e15067e0ce63a51142a469aec4bdaaef4650`。

## MongoDB 写冲突退避容量复验

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机 TLS 三成员及两个 Hub 进程。对事务回调可以安全重放的 MongoDB 写冲突，以 1 ms 起步、16 ms 封顶，等待该档位一半至完整时长之间的随机间隔。等待随请求取消或超时而结束。未知提交仍由原提交重试和回执对账处理。回归验证六次连续写冲突后仍能成功提交，修复前六次重试仅用 63 微秒。

四轮按基线 A、候选 A、候选 B、基线 B 的顺序各建一套副本集，实际停止主节点并等待重新选主。10,000 条任务建好后，在注册 20 个 Agent 与完成混合写入前后采集主节点计数。计数覆盖注册、业务写入及同期后台操作。四轮各完成 1,280 笔 Agent 写入，MongoDB 累计提交事务的计数均增加 4,203。

| 样本 | 混合写入 p50（ms） | 混合写入 p95（ms） | 写入阶段耗时（ms） | 写冲突与中止事务（各自计数） | 双 Hub 看板首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 59.2 | 380.8 | 8,886 | 5,535 | 177 / 180 |
| 候选 A | 60.1 | 140.2 | 4,752 | 1,613 | 199 / 162 |
| 基线 B | 59.2 | 333.0 | 8,229 | 5,060 | 164 / 164 |
| 候选 B | 61.2 | 139.0 | 4,905 | 1,759 | 163 / 163 |

两组混合写入 p95 分别下降 63.2% 和 58.3%，写冲突分别下降 70.9% 和 65.2%。两组 p50 小幅上升，四轮看板首屏均低于 500 ms。两轮候选仍超过 50 ms 写入门槛。6.5 继续跟踪热点项目写入的串行化与跨主机容量，6.1 继续跟踪跨主机故障域。

通过 MANTIS_MONGO_CAPACITY_REPORT 和 e2e/mantis/mongodb-tls-fault.mjs 复测。基线 Hub SHA-256 为 fb8d280d2f85cafe7627e7d50df5796c2d271c28eff382605607fe8e361db43b。候选 Hub SHA-256 为 b01a782e91c645ae87ef1c4c3cc90653b9fef2a10922580d018cbfa592099b45。

候选通过 Mantis Go 全量测试。三成员 TLS 真库的断线对账套件通过，并在停止主节点、完成重选后，用两个 Hub 复验 7 项 HTTP 存储合同，0 失败、0 跳过。复验使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1`。六项 OpenSpec 严格校验通过。

## MongoDB 普通心跳写入争用复验

2026-12-07（北京时间）。无进度、无请求 ID 的普通心跳按任务散列进入同一租户的另一条写入准入记录。它在事务内读取主节点项目时钟，仍用写入保护核对凭证、Agent 与项目授权，最后原子更新在线状态与租约。租户冻结仍在一个事务里锁定所有准入记录。带进度或请求 ID 的心跳走原事务路径。旧 BSON 030 数据无需迁移。

MongoDB 8.0.32 同机 TLS 三成员切主后，以两个 Hub、10,000 条任务和 20 个 Agent 复验。运行顺序为基线 A、候选 A、候选 B、基线 B。每轮的 1,280 笔混合写入全部完成。

| 样本 | 心跳 p95（ms） | 混合写入 p50（ms） | 混合写入 p95（ms） | 写入阶段耗时（ms） | 主节点写冲突 | 双 Hub 看板首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 131.3 | 60.0 | 140.3 | 4,869 | 1,620 | 171 / 169 |
| 候选 A | 66.3 | 58.1 | 114.4 | 4,475 | 1,130 | 162 / 167 |
| 基线 B | 119.7 | 59.9 | 121.0 | 4,596 | 1,485 | 165 / 163 |
| 候选 B | 65.2 | 58.1 | 116.0 | 4,389 | 1,091 | 167 / 167 |

候选两轮心跳 p95 分别下降约 49.5% 和 45.5%，混合写入 p95 分别下降约 18.5% 和 4.1%。B 组领单 p95 由 127.8 ms 升至 140.9 ms。两组仍超过 50 ms 混合写入目标。第二台授权机器在 SSH 握手时关闭连接，6.1 和 6.5 继续跟踪跨主机故障域及容量。

使用 MANTIS_MONGO_CAPACITY_REPORT 和 e2e/mantis/mongodb-tls-fault.mjs 复测。基线 Hub SHA-256 为 b01a782e91c645ae87ef1c4c3cc90653b9fef2a10922580d018cbfa592099b45。候选 Hub SHA-256 为 57184ec3221553c36b34b3e8f703df8d4f6232d0374809e2c7c2252db49d17ff。

真库使用两个独立连接池。一方持项目行和项目准入记录的写锁，另一方仍完成续租，未增加进度笔记。验证活跃租约使冻结回滚、退回后旧租约失效、冻结后普通心跳被拒绝。真库断线对账套件、切主后 7 项存储合同、Mantis Go 全量及六项 OpenSpec 严格校验通过。

## MongoDB 任务凭证到期查验容量复验

2026-12-07（北京时间）。领单、心跳、检查点和送审在同一事务中复用已经锁定的凭证到期记录。项目时钟仍在后续查询取得，到期判断使用与原查询等价的 BSON 毫秒上界比较，并为恢复票据等调用者还原亚毫秒精度。凭证、Agent、项目授权与写入准入仍在事务中核对。BSON 030 无需迁移。

MongoDB 8.0.32 同机 TLS 三成员实际切主后，各轮由两个 Hub、20 个 Agent 对 10,000 条任务施加容量负载，分别完成 1,280 笔写入。实际顺序为基线 A、候选 A、候选 B、基线 B。基线 A 后清理了可重建的闲置 Go 缓存；B 组两轮均在清理后执行。看板首屏均低于 500 ms。

| 样本 | 混合写入 p50（ms） | 混合写入 p95（ms） | 领单 / 检查点 / 送审 p95（ms） | 写冲突 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 60.7 | 146.8 | 185.9 / 163.4 / 132.0 | 1,458 |
| 候选 A | 56.2 | 111.9 | 120.5 / 113.9 / 114.0 | 938 |
| 基线 B | 60.6 | 141.4 | 178.0 / 147.6 / 147.8 | 1,414 |
| 候选 B | 58.3 | 118.2 | 166.2 / 124.5 / 115.0 | 1,034 |

候选混合写入 p95 两组分别下降约 23.8% 和 16.4%。B 组心跳 p95 由 76.8 ms 升至 78.9 ms。候选仍超过 50 ms 混合写入门槛，跨主机未复验。通过 MANTIS_MONGO_CAPACITY_REPORT 与 e2e/mantis/mongodb-tls-fault.mjs 复跑。基线 Hub SHA-256 为 57184ec3221553c36b34b3e8f703df8d4f6232d0374809e2c7c2252db49d17ff。候选 Hub SHA-256 为 749e46b26d0a157a9ec194e9ca1b9edbe9a40d6a73ec77af6745751713f1f7f4。

定向真库夹具在凭证被锁定后、项目时钟查询前等待至凭证过期，确认原请求返回 `UNAUTHORIZED`、任务保持待领取且租约代次未增加。真库断线对账、切主后 7 项 HTTP 存储合同、Mantis Go 全量测试及六项 OpenSpec 严格校验通过。

## MongoDB 冻结后的 OpenSpec 回执复验

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机 TLS 三成员与两个独立连接池。独立租户已创建暂存、上传一个文件，并完成另一份计划的预览和发布。进入真实租户冻结后，以原请求和原内容重试。修复前，已经持久化的暂存返回 STORAGE_FROZEN。

冻结后的回查使用当前 Owner 授权和新快照，按原请求 ID 或不可变内容证明读出结果。真库核对了暂存 ID、已上传文件、原预览和发布版本。缺失的上传及新暂存请求返回 STORAGE_FROZEN，已存在的同键异参返回 CONFLICT，普通 Agent 返回 FORBIDDEN。复验期间编译器调用次数和项目记录原字节一致。没有本次密封证据的冲突观察无法借用现有记录确认新写入。

Mantis Go 全量测试和 MongoDB 真库断线对账通过。停止主节点并重新选主后，两个 Hub 的 HTTP 存储合同为 7 项通过、0 项失败、0 项跳过。复验入口为 MANTIS_MONGO_RECONCILIATION_ONLY=1 与 e2e/mantis/mongodb-tls-fault.mjs。候选 Hub SHA-256 为 a356b4b40a4436b3df920eb789c00ae344cc5495d5cb412a3e67317af1d21771。

## PostgreSQL 回迁冻结后的 OpenSpec 回执复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS 1.3、SQL 058，两个独立连接池。先从 SQLite 暂存、封存并激活 PostgreSQL，随后准备 OpenSpec 暂存与文件，预览并发布另一份计划。进入真实回迁冻结后，原生上传重试在修复前收到 STORAGE_FROZEN，即使文件已提交。

遇到 PostgreSQL 回迁源停写时，当前 Owner 在新的可重复读事务核对原请求或文件凭据。真库复验原暂存、已上传文件、预览和发布结果。未提交的上传、新请求、内容不一致及无效凭证仍被拒绝。回查没有重复执行编译器。含保护内容及发布回执的测试库继续完成 SQLite 暂存、封存与激活，源端保持停写。回迁使用存储测试提供的发布结果序列化回调。

Mantis Go 全量及 e2e/mantis/postgres-schema.sh --go-only 通过；后者启用 Go 竞态检测，覆盖 PostgreSQL 集成、SQLite 与 PostgreSQL 双向回执及新冻结复验。六项 OpenSpec 严格校验通过。

## SQLite 与 ScyllaDB 冻结后的 OpenSpec 回执复验

2026-12-07（北京时间）。SQLite SQL 060、两个数据库连接和真实 Hub REST 处理器。基线在租户冻结后重试已提交的文件上传，返回 HTTP 409 STORAGE_FROZEN。修复后按当前 Owner 与原内容查回暂存、已上传文件、预览和发布结果。发布 HTTP 响应字节一致。新暂存、未上传的文件和异参均被拒绝，事件数和停写代次保持稳定。SQLite OpenSpec 定向 Go 竞态回归通过。

ScyllaDB 2025.1.17、CQL 004、同机三成员 TLS、RF3、两个独立原生 CQL 会话。丢失提交应答且原调用取消后，未处理的发布保护先拒绝冻结。同行实例按原发布证据确认已提交并释放保护，再执行冻结。冻结后两会话取回原暂存、上传、预览和发布。非 Owner、异参、缺失或新请求仍被拒绝。编译次数、租户业务根和冻结代次在回放期间保持稳定。此场景沿用既有 ScyllaDB 运行逻辑，新增长期回归覆盖。

SQLite 使用 TestPlanCommands_ReplayOpenSpecAfterSQLiteSourceFreeze。ScyllaDB 使用 e2e/mantis/scylladb-team-atomicity.sh --native-contracts 复验 TestLiveScyllaTenantReplaysOpenSpecAfterWriteFreeze 和 TestLiveScyllaTenantReconcilesPlanImportAfterHeadAdvances，两项均通过。

## MongoDB 切主后的 Hub 通知中继

2026-12-07（北京时间）。同机三成员 MongoDB 8.0.32 副本集启用 TLS。强制终止原主节点并确认新主节点选出，两个 Hub 均可读回切主前的项目。随后分别使用 SQLite 和 MySQL 8.4.13 作为执行平台数据库，通过实际 HTTP 演练任务审核事件进入通知队列。

两轮均在首次入队提交后断开 HTTP 响应。重放返回错误回执时，Hub 拒绝确认该事件。返回原回执后确认项目游标和投递坐标一致，队列仍只有一条记录。第二个执行平台实例接手过期发送租约。受控钉钉适配器仅发送一次，Hub CLI 依次查到同一条投递的待处理、已发送和归档状态。

两轮 `TestHubNotificationRelay_MongoDBAfterFailover` 均启用 Go 竞态检测并通过。复验命令为 `MANTIS_MONGO_NOTIFICATION_RELAY_ONLY=1 node e2e/mantis/mongodb-tls-fault.mjs MONGOD HUB_BINARY`。设置 `MANTIS_TEST_HUB_RELAY_MYSQL_DSN` 可选择隔离的 MySQL 执行库。GitHub Actions 的通知中继矩阵新增 MongoDB 切主加 MySQL。真实企业通道送达仍待验收。

## ScyllaDB 三节点 Hub 通知中继

2026-12-07（北京时间）。ScyllaDB 2025.1.17 在单台主机启动三个 TLS 节点并分配至三个逻辑机架。通过 Hub `db-probe` 校验实际成员数、机架数、RF3、模式一致性和证书。执行平台使用 SQLite。任务审核产生的项目事件经 Hub CLI 和实际 HTTP 进入执行平台队列。

首次队列提交后断开 HTTP 应答。重放时错误回执被拒绝，收到原回执后才推进中继游标。第二个执行平台实例接手过期发送租约。受控钉钉适配器只发送一次，Hub CLI 查到同一条投递的待处理、已发送和归档记录。

`bash e2e/mantis/scylladb-team-atomicity.sh --notification-relay` 通过，测试主体 7.03 秒。已加入 GitHub Actions 通知中继矩阵。真实企业通道送达与跨主机故障域仍待验收。

## MongoDB 冻结后的任务写入回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，测试使用两个独立连接池。基线在租户冻结后重试已提交的批量建单，返回 `STORAGE_FROZEN`。共享回执处理改用只读快照核对当前授权、原请求坐标和输入摘要。OpenSpec 计划命令复用该处理。

真库复验取回原批量建单的任务顺序及 Agent 编辑的原版本，并保留另一连接提交的后续版本。原键异参返回 `CONFLICT`，撤销的 Agent 凭证返回 `UNAUTHORIZED`，新请求继续返回 `STORAGE_FROZEN`。停写代次、入口版本、项目记录和事件游标在查询前后一致。

`MANTIS_MONGO_RECONCILIATION_ONLY=1 node e2e/mantis/mongodb-tls-fault.mjs MONGOD HUB_BINARY` 通过。真库对账套件通过，之后强制终止原主节点并确认重新选主。切主后共享存储合同 7 项通过，0 失败，0 跳过。Mantis Go 全量测试、构建、`go vet` 和六项 OpenSpec 严格校验通过。

## SQLite 冻结写锁下的文档回执

2026-12-07（北京时间）。真实 SQLite SQL 060 使用同一 WAL 数据库的独立连接。首次文档写入在提交后断开应答，随后另一个 Agent 写入后续版本。源库冻结后持有另一连接的写事务，基线重试已提交请求返回 `SQLITE_BUSY`。

共享回执命令先在只读快照核对当前授权、原请求坐标和摘要。没有原回执时仍由写事务重新核验并执行。复验在写锁持有期间读回第一版的原回执，拒绝异参和已撤销 Agent。释放写锁后，新请求仍返回 `STORAGE_FROZEN`。第二版、事件日志和切换代次保持稳定。

文档及任务编辑的写锁回执用例启用 Go 竞态检测并通过。Mantis Go 全量测试、构建、`go vet` 和六项 OpenSpec 严格校验通过。

## PostgreSQL 冻结写锁下的知识回执

2026-12-07（北京时间）。PostgreSQL 16.15、TLS、SQL 058，两个独立连接池。SQLite 迁入 PostgreSQL 并激活后，各保存两版文档和记忆，随后为回迁冻结 PostgreSQL 源。在另一连接持有项目行写锁时，基线重试原文档回执在一秒内超时。

重试先用可重复读快照核验权限、凭证时效、适用租约和原输入摘要，然后读回原回执。实际写入依旧经项目锁并在事务内复核。真库验证项目写锁持有期间可以取回第一版文档和记忆。异参、无效凭证和冻结后的新请求均被拒绝。第二版正文与事件游标保持稳定，回迁夹具继续完成封存与激活。

使用 `bash e2e/mantis/postgres-schema.sh --go-only` 启用 Go 竞态检测。Mantis Go 全量测试、构建、`go vet` 及六项 OpenSpec 严格校验通过。

## ScyllaDB 冻结队列繁忙时的知识回执

2026-12-07（北京时间）。ScyllaDB 2025.1.17、CQL 004，同机三成员 TLS、RF3，两个独立 CQL 会话。写入两版文档和记忆后冻结租户，由测试占用该 Hub 进程的租户写入队列。基线重试已提交的文档在两秒内超时。

队列繁忙时，带请求 ID 的命令先从固定快照核对原回执。真库复验文档和记忆均返回第一版原结果，并保留第二版。异参返回 `CONFLICT`，无效凭证返回 `UNAUTHORIZED`。新请求继续经过写入队列及冻结栅栏，收到 `STORAGE_FROZEN`。租户根、项目事件游标及原冻结凭据保持稳定。

新增用例并入 `bash e2e/mantis/scylladb-team-atomicity.sh --protection-receipts`，本机 6 项真库合同均通过。知识命令回执、已退役记忆可见性、撤权和冻结后 OpenSpec 重放的 5 项定向真库回归通过。ScyllaDB 存储包 Go 竞态测试、Mantis Go 全量测试、构建、`go vet` 和 OpenSpec 严格校验通过。

## ScyllaDB 三成员存储报告门禁

2026-12-07（北京时间）。原门禁只有 ScyllaDB 单节点报告时仍可通过。存储工作流新增独立三成员 TLS、RF3 作业，报告必须包含探测到的实际成员数和机架数、TLS、CQL 版本、模式一致性和 keyspace 副本因子。存储汇总和发布继续使用同一验证器，要求同一提交及工作流运行提交六份报告，共 42 项通过条件。

本机 ScyllaDB 2025.1.17、CQL 004 使用同机三个机架和两个独立 Hub 进程，运行 `bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract`，7 项通过，0 失败，0 跳过。使用本地测试标识演练容器内的 GitHub CI 元数据传递及核验。报告门禁的 11 项回归通过，含三成员报告缺失、探测不符和 CI 来源不符。

`1ecb1211` 的 GitHub 托管三成员作业已通过。下载真实报告后以同一提交及运行 ID 核验，7 项通过、0 失败、0 跳过。 [托管作业](https://github.com/bingocatlion/agent-task/actions/runs/47807737285/job/146589922912)

从同一次托管运行下载 SQLite、PostgreSQL TLS、MongoDB TLS 故障恢复、MongoDB X.509/SCRAM 多数派恢复、ScyllaDB 单节点和 ScyllaDB 三成员六份报告。以提交 `1ecb12116d992db2f767f5a499687df3d2afad8b` 及运行 `47807737285` 执行 `scripts/verify-mantis-storage-contract.sh`，42 项通过、0 失败、0 跳过。随后的托管 `Mantis storage required` 汇总作业也成功。整个平台的汇总作业仍待结束。 [存储门禁作业](https://github.com/bingocatlion/agent-task/actions/runs/47807737285/job/146601699908)

该证据覆盖同机三成员功能合同。跨主机故障域与团队容量门槛继续验收。

## MongoDB 指定领单查询容量对照

2026-12-07（北京时间）。候选在按 ID 领取待办任务时省去先查过期租约的请求，过期任务仍走原回收查询。使用真实 MongoDB 8.0.32、BSON 030、同机三成员 TLS 的标准容量夹具。每轮实际切主后，双 Hub、20 个 Agent 和 10,000 条任务完成 1,280 笔写入，四轮写入均无失败，两个 Hub 看板首屏均低于 500 ms。

| 实际顺序 | 混合写入 p50（ms） | 混合写入 p95（ms） | 指定领单 p95（ms） | 写冲突 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 58.8 | 134.9 | 145.1 | 1,327 |
| 候选 A | 59.0 | 139.9 | 192.9 | 1,281 |
| 候选 B | 57.0 | 118.3 | 148.0 | 1,178 |
| 基线 B | 57.8 | 112.8 | 137.9 | 994 |

候选 A 期间磁盘低于 5 GiB，清理了闲置 Go 构建缓存。B 组两轮均在清理后执行。两组混合写入和指定领单 p95 都上升，撤回候选实现。50 ms 写入门槛与跨主机验收仍开放。复验使用 `MANTIS_MONGO_CAPACITY_REPORT` 和 `e2e/mantis/mongodb-tls-fault.mjs`，每轮报告记录实际构建摘要、切主证据及四项操作的延迟。

## PostgreSQL 项目看板写锁复验

2026-12-07（北京时间）。PostgreSQL 16.15、SQL 058、TLS，使用两个独立连接池。基线在写事务持有项目行写锁时读取看板项目快照，一秒内超时。项目快照、任务列表和项目事件页改用可重复读快照，并复用单条凭证和授权检查。

真库夹具在写事务内同时修改任务标题、前置任务完成状态及项目事件游标。写锁持有期间，三个读取入口均返回上一版已提交状态。写事务提交后，重读可见新标题、已满足的依赖和新增事件，游标仅推进一次。撤销的读者凭证返回 `UNAUTHORIZED`。定向子用例通过，测试主体 0.01 秒。

复验使用 `bash e2e/mantis/postgres-schema.sh --go-only` 的 PostgreSQL TLS 竞态套件。Mantis Go 全量测试、构建、`go vet` 和 OpenSpec 严格校验通过。团队跨主机和 50 ms 混合写入门槛继续验收。


## PostgreSQL 看板辅助面板写锁复验

2026-12-07（北京时间）。PostgreSQL 16.15、SQL 058、TLS，使用两个独立连接池。基线在一方持有项目行写锁时，另一方读取 Agent 列表在一秒内超时。Agent 列表、计划列表和 Runner 派发历史现在使用可重复读快照，同时保留当前凭证和项目授权校验。

写事务修改 Agent 名称、计划目标和关联任务标题。持锁期间用独立连接读回三个面板的原版本，提交后均读到新值。撤销凭证后，三个入口均返回 `UNAUTHORIZED`。新增真库子用例通过，用时 0.01 秒。

`bash e2e/mantis/postgres-schema.sh --go-only` 的 PostgreSQL TLS 竞态套件及 SQLite 双向切换通过。Mantis Go 全量测试、构建、`go vet` 和 OpenSpec 严格校验通过。团队跨主机与混合写入容量继续验收。

## PostgreSQL OpenSpec 回执写锁复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS、SQL 058，使用两个独立连接池。已经提交的分段导入创建、导入冲突审核和清单导入分别在另一连接持有项目写锁时重试。基线三条都超过一秒并报超时。

带请求 ID 的三条命令先在可重复读快照重新校验当前 Owner 权限和凭证时效，然后核对原输入摘要和原回执。原请求在持锁时返回原分段 ID、原审核确认或原任务清单，异参重放返回 `CONFLICT`。缺少原回执时由原写事务重新核验并执行。提交应答丢失后的对账继续读取原回执。

测试同时保留后续发布的计划、再次出现的待审冲突和后续导入新增的任务，确认事件没有因重放增加，提交前回滚保留原状态。三个子用例分别在 0.01、0.01 和 0.09 秒通过。`bash e2e/mantis/postgres-schema.sh --go-only` 的 PostgreSQL TLS 竞态套件通过，覆盖冻结源只重放已提交 OpenSpec 操作及 SQLite 双向切换。Mantis Go 全量测试、构建、`go vet`、变更范围 lint 和六项 OpenSpec 严格校验通过。

## Windows 托管安装 SQL 060 复验

2026-12-07（北京时间）。提交 `8def2747` 的 Windows x64 托管 NSIS 作业成功。下载的报告与提交、运行 `47810799268` 和安装包 SHA-256 关联。空库初始化到 SQL 060，SQL 009 升级保留 9 条旧账本、2 条旧任务及 Owner 凭证。安装后的 WebView 选中迁移项目，匿名 API 请求被拒绝，重启后数据保持，校验值不符的账本被拒绝，夹具已清理。 [Windows 托管作业](https://github.com/bingocatlion/agent-task/actions/runs/47810799268/job/146600364045)

## PostgreSQL 导入与发布回执并发复验

2026-12-07（北京时间）。PostgreSQL 16.15、TLS、SQL 058，两个独立连接池。项目行被另一事务锁定时，已提交的分段上传、分段预览、带请求 ID 的直接预览和计划发布，基线重试均在一秒内超时。

修复后先在可重复读快照核对 Owner 权限和已提交证据。上传重放核对清单摘要与已上传内容，预览重放返回原候选，发布重放返回原计划、任务和文档版本。存储层对改动的上传内容、直接预览参数和发布摘要返回 `CONFLICT`。原版直接预览在对端发布两个版本后仍可取得，计划发布重放保持较新文档版本和任务身份，无重复编译、文件行或发布事件。

缺少已提交证据时走原写事务。真库覆盖提交前回滚、提交应答丢失后的对账、冻结源上的提交边界，以及对端收回 Owner 权限后拒绝恢复。兼容无请求 ID 的直接预览及独立冲突观察的原有处理方式。`bash e2e/mantis/postgres-schema.sh --go-only` 的 PostgreSQL TLS 竞态与 SQLite 双向切换通过。Go 全量测试、构建、`go vet`、变更范围 lint 和 OpenSpec 严格校验通过。

## OpenSpec 发布异参重放与待审队列

2026-12-07（北京时间）。基线使用两个 SQLite 连接通过 REST 和 MCP 重放已发布的导入，改动原版本。两个入口都返回 `CONFLICT`，但会产生额外的待审冲突。PostgreSQL TLS 真库、MongoDB 驱动夹具和 ScyllaDB 存储夹具也暴露相同的错误分类。

SQLite、PostgreSQL、MongoDB 和 ScyllaDB 现在共用发布绑定校验。对已经提交的发布，摘要或版本不符时返回回执参数冲突，REST 和 MCP 拒绝请求且不产生新待审项。首次应用未发布候选时，原有参数冲突和真实的计划版本竞争仍可进入待审队列。

SQLite 的 REST 与 MCP 竞态回归通过，SQLite 常规发布用例仍检查两条未发布冲突及审核。PostgreSQL 16.15、TLS、SQL 058 在另一连接持有项目行写锁时复验。MongoDB 使用驱动夹具，ScyllaDB 使用条件提交夹具完成定向竞态回归。`bash e2e/mantis/postgres-schema.sh --go-only` 的 PostgreSQL TLS 竞态与 SQLite 双向切换通过。Mantis Go 全量测试、构建、`go vet`、变更范围 lint 和 OpenSpec 严格校验通过。

## OpenSpec 发布回执真库与迁移复验

2026-12-07（北京时间）。MongoDB 8.0.32 BSON 030 三成员 TLS、ScyllaDB 2025.1.17 CQL 004 同机三成员 TLS、RF3。真库用独立连接重放前一版发布回执，随后使用相同导入 ID 与不同计划版本重试。均返回回执参数冲突，项目游标不推进，并保留后一版文档、原任务标识和发布历史。MongoDB 还核对编译次数未增加。

迁移夹具使用未发布候选产生待审冲突，继续验证加密、审核及迁移。ScyllaDB 单机真库的两套 Hub 通过 REST 与 MCP 发布、重放、冲突审核和真实文件回写。SQLite SQL 060 与 PostgreSQL TLS SQL 058 往返保留两条独立冲突、审核状态及后续预览，SQLite 复核 5 个候选、3 个分段和 2 个分段文件。

MongoDB 实际停止主节点并完成重选。完整 `bash e2e/mantis/postgres-schema.sh --mongodb-stage <mongod> <mantis-hub>` 通过双向迁移，覆盖 MongoDB 原生及 PostgreSQL 原生发布回执、未发布候选的审核与再次出现、转回后的异参拒绝以及已提交回执重放。共享 HTTP 存储合同 7 项通过、0 失败、0 跳过。三个 JavaScript 入口通过语法检查，六项 OpenSpec 通过严格校验。

## MongoDB 本地写入排队容量对照

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机 TLS 三成员和两个 Hub。候选让同一个 Hub 内命中同一项目写入准入记录的请求，在打开事务前排队。数据库准入、跨实例保护和多数派提交保持原样。回归先复现等待请求直接进入事务，候选通过排队前取消、不阻塞其他租户及取消后正常接写的 Go 竞态检查。

按基线 A、候选 A、候选 B、基线 B 的顺序重建同配置副本集。每轮实际终止主节点，在重新选主后用 20 个 Agent、10,000 项任务完成全部 1,280 笔混合写入。两个真实浏览器看板均完成首屏、翻页及全量搜索。

| 样本 | 混合写入 p50（ms） | 混合写入 p95（ms） | 写入耗时（ms） | 写冲突 | 两个看板首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 57.1 | 97.0 | 4,185 | 904 | 168 / 167 |
| 候选 A | 126.0 | 166.9 | 7,709 | 29 | 178 / 166 |
| 候选 B | 126.8 | 185.1 | 7,824 | 32 | 171 / 164 |
| 基线 B | 57.4 | 109.8 | 4,285 | 998 | 169 / 179 |

排队将两组写冲突各减少约 97%，但两组混合写入 p95 分别上升约 72% 和 69%。未达到 50 ms 写入门槛，撤回候选并保留原事务重试策略。二号主机的 SSH 连接仍被关闭，跨主机容量未复验。

复现入口为 `MANTIS_MONGO_CAPACITY_REPORT` 与 `e2e/mantis/mongodb-tls-fault.mjs`。基线 Hub SHA-256 为 `582a7a9cf53e83f317c39aa77e63ffb8038f92f12aa555dc3bd4891022669b59`。候选 Hub SHA-256 为 `3700e692061588bbcbfa4479dc211b332492a790e681af3c1e25f35714a15b1b`。

## 托管真库迁移门禁复验

2026-12-07（北京时间）。GitHub 平台运行 `47816511056` 对应提交 `e4f74ce53e0428644ebaa8d7d95ff37b6bb798bc`，`platform-required` 与 `Mantis storage required` 均成功。从同一运行下载 SQLite、PostgreSQL TLS、MongoDB 切主、MongoDB X.509/SCRAM 多数派恢复、ScyllaDB 单节点和 ScyllaDB 三成员 TLS RF3 六份报告。使用 `scripts/verify-mantis-storage-contract.sh` 以原提交和运行 ID 复核，42 项通过、0 失败、0 跳过。证据覆盖声明的托管夹具，团队跨主机和真实外部送达继续验收。 [GitHub 平台运行](https://github.com/bingocatlion/agent-task/actions/runs/47816511056)

同一提交的 Windows x64 托管 NSIS 验收也已通过。下载报告核对空库 SQL 060、SQL 009 升级至 060、实际 WebView 选择迁移项目、重启数据保留、损坏账本拒绝和夹具清理。 [Windows 安装验收](https://github.com/bingocatlion/agent-task/actions/runs/47816511396)

## MongoDB 日志刷盘间隔容量对照

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、TLS 同机三成员和两个 Hub。使用相同 Hub 二进制 `582a7a9cf53e83f317c39aa77e63ffb8038f92f12aa555dc3bd4891022669b59`，按 100、5、5、100 ms 的顺序重建四套副本集。切主前读取三成员的 `journalCommitInterval`，实际终止主节点后重新读取两个存活成员。四轮均核对 `writeConcernMajorityJournalDefault=true`，Hub 事务仍使用多数派确认。 [MongoDB 8.0 日志参数](https://www.mongodb.com/docs/v8.0/reference/parameters/#mongodb-parameter-param.journalCommitInterval) · [MongoDB 8.0 日志持久化](https://www.mongodb.com/docs/v8.0/core/journaling/)

| 样本 | 混合写入 p50（ms） | 混合写入 p95（ms） | 写入阶段（ms） | 写冲突 | 两个看板首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100 ms A | 73.2 | 244.3 | 6,770 | 2,535 | 178 / 194 |
| 5 ms A | 58.6 | 117.5 | 4,468 | 1,210 | 165 / 295 |
| 5 ms B | 50.9 | 95.1 | 4,046 | 810 | 262 / 196 |
| 100 ms B | 56.9 | 116.0 | 4,286 | 927 | 176 / 169 |

各轮完成 20 个 Agent 对 10,000 项任务的 1,280 笔混合写入。两个看板的浏览器首屏、翻页和全量搜索均通过。5 ms 的两轮写入 p95 分别为 117.5 和 95.1 ms，两轮低于对应的 100 ms 样本。默认样本波动明显，结果限于同机夹具。四轮均超过 50 ms 写入门槛，生产配置和跨主机容量仍需验证。

通过 `MANTIS_MONGO_CAPACITY_REPORT` 和 `e2e/mantis/mongodb-tls-fault.mjs` 重放。容量夹具可用 `MANTIS_MONGO_CAPACITY_JOURNAL_MS=5` 指定短间隔。未提供报告路径以及设置 0、501 或非数字的配置均被拒绝。该变量仅影响夹具启动的临时成员。

## MongoDB 项目事件合批容量对照

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、TLS 三成员、两个 Hub，刷盘间隔固定 5 ms，核对多数派日志确认。候选用一个有序 `bulkWrite` 合并项目游标更新与事件插入，保留现有事务边界。定向 Go 竞态回归验证写冲突后中止原事务，并以原游标重执整笔事务。 [MongoDB 事务与多集合批量写入](https://www.mongodb.com/docs/v8.0/core/transactions-operations/)

按基线 A、候选 A、候选 B、基线 B 依次重建夹具并实际终止主节点。四轮各由 20 个 Agent 对 10,000 项任务完成 1,280 笔写入。两个看板均通过真实浏览器首屏、翻页和全量搜索。

| 样本 | 写入 p50（ms） | 写入 p95（ms） | 写入阶段（ms） | 写冲突 | 合并命令 | 两个看板首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 58.7 | 131.8 | 4,635 | 1,263 | 未采样 | 185 / 167 |
| 候选 A | 58.0 | 111.8 | 4,299 | 1,022 | 960 | 170 / 178 |
| 候选 B | 56.9 | 112.7 | 4,103 | 1,010 | 960 | 174 / 162 |
| 基线 B | 57.0 | 122.2 | 4,396 | 1,154 | 0 | 195 / 162 |

两组混合写入 p95 下降约 15% 和 8%，四轮均高于 50 ms。候选补丁保存在本机试验目录。旧版节点或混合版本切主下的命令兼容性仍需验证。二号主机 SSH 仍关闭连接，跨主机容量证据没有更新。

复现使用 `MANTIS_MONGO_CAPACITY_JOURNAL_MS=5`、`MANTIS_MONGO_CAPACITY_REPORT` 与 `e2e/mantis/mongodb-tls-fault.mjs`。基线二进制 SHA-256 为 `582a7a9cf53e83f317c39aa77e63ffb8038f92f12aa555dc3bd4891022669b59`，候选为 `56f8de6db25bb7e3c4f47161d52e4d24674b80b2609e281ab955d846f1e783ee`，补丁为 `dcecb495181f175be8c1dffd43b242939c026dff0364fdc57562dcb8d0a0dbf8`。

## MongoDB 项目事件合批兼容回退

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS。Hub 启动时由主节点的 `maxWireVersion` 决定是否启用跨集合合批。只在允许重跑的租约事务内合批。服务器拒绝不支持的命令时，Hub 先中止当前事务，再用原来的两条写命令从头重跑，并关闭本存储实例的合批能力。单次执行的事务和批量回收见证沿用原写入路径。 [MongoDB 8.0 跨集合事务写入](https://www.mongodb.com/docs/v8.0/core/transactions-operations/)

在真实 MongoDB 8 主节点为 `bulkWrite` 注入一次 `CommandNotFound` 后，有请求 ID 的领单成功。第二个独立连接重放原租约，并且只读到一条新增的 `task_claimed` 事件。另一项真库用例预占下一个事件主键，令合批的第二条操作失败。任务状态、租约和项目游标均回滚，删除夹具冲突后以同一请求 ID 领单，在原游标位置写入唯一事件。两项用例隔离在各自的测试租户内。

完整 `TestMongoLiveReconciliation` 的 123 个子项通过。三成员 TLS 夹具实际终止主节点，两 Hub 在选出新主后通过 7 项存储合同。独立 X.509 成员认证与 SCRAM 运行账号夹具也通过 7 项合同。该夹具失去多数派时返回 `503 STORAGE_UNAVAILABLE`，恢复后同一请求只创建一次项目。两份报告均为 0 失败、0 跳过，Hub SHA-256 为 `7ae1ebe8c1232ed0160632080cdb1cedf9ef4e44b72b1e75d7e7a9024822cd5c`。

使用同一 Hub 构建另跑 MongoDB 7.0.24 三成员 TLS。主节点报告 `maxWireVersion=21`，走两条写命令的原路径。实际切主后，7 项存储合同全部通过，0 失败、0 跳过，并通过清单确认、回写和依赖竞争领单。MongoDB 安装包 SHA-256 为 `31854a6632332ac5fbac2b601ee46ca5af2937a84caa70b18c0d8436ce982c1f`，与官方校验文件一致。

同一二进制按 5 ms 日志刷盘间隔独立切主复验。新主接任后，20 个 Agent 对 10,000 项任务完成 1,280 笔混合写入，服务端记录 960 次 `bulkWrite`。写入 p95 为 109.6 ms，双 Hub 的浏览器看板首屏 p95 为 176 和 163 ms，均通过翻页和全量搜索。50 ms 写入门槛仍未通过。

复验入口为 `e2e/mantis/mongodb-tls-fault.mjs`。MongoDB 8 分别设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 和 `MANTIS_MONGO_AUTH_QUORUM=1`，MongoDB 7 设置 `MANTIS_MONGO_CHECKLIST_ONLY=1`。此轮在真实 MongoDB 8 注入命令拒绝，混合版本选举另行复验。

## MongoDB 混合版本切主后的领单回退

2026-12-07（北京时间）。三个同机 TLS 成员从 MongoDB 7.0.24 启动。在 FCV 7.0 下将一个从节点替换为 8.0.32 并选为主节点。两个 Hub 在主节点报告 Wire 25 时启动。首笔领单由 8.0.32 完成，新增一条成功的 `bulkWrite`。随后以 `SIGKILL` 终止该主节点，由其余 7.0.24 成员选出 Wire 21 的主节点。 [MongoDB 8.0 副本集滚动升级](https://www.mongodb.com/docs/manual/release-notes/8.0-upgrade-replica-set/)

修复前，同一个 Hub 在真实切主后的第一笔领单返回 HTTP 500。独立探针确认 7.0.24 会解析实验命令，并在执行前以 `IDLUnknownField`（40415）拒绝 `bulkWrite.errorsOnly`。修复仅将这一字段的解析拒绝归入合批兼容回退。重新运行时，7.0 新主节点上的第一次领单恰好中止一笔事务，随后重跑成功。下一笔领单中止数为零。另一 Hub 重放同一个请求取得原租约，项目只推进三个游标位置，每次领单对应一条 `task_claimed`。

混合版本切主后的双 Hub 存储合同 7 项通过、0 失败、0 跳过。相同构建在独立的 MongoDB 8.0.32 三成员 TLS 上复验，123 个对账子项和切主后的 7 项存储合同通过。Hub SHA-256 为 `80d9064e3197bae8a05923d428614ef8599e99a6ea907ef066da46b852a45ad9`。

通过 `MANTIS_MONGO_MIXED_LEGACY_BINARY` 指定 7.0 的 `mongod`，以 `e2e/mantis/mongodb-tls-fault.mjs` 运行，指定 8.0 的二进制及本次 Hub 构建。跨物理主机部署和 50 ms 团队写入门槛仍需验收。

## MongoDB 项目规则变量写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，以两个独立数据库连接池交替调用领域适配器。先保存两个规则变量修订，再由一方持有项目行的写事务锁。基线重放第一份回执在一秒预算内返回 `STORAGE_UNAVAILABLE`。

带请求 ID 的调用先用只读快照核对当前 Owner 权限、项目和回执。找到原回执时返回旧修订，异参返回 `CONFLICT`。快照结束时关闭会话并中止读事务。缺少回执时走原写入路径，仍在同一写事务核对修订并保存变量、回执和 `project.rules_changed` 事件。

真库复验写锁持有时能回读第一份回执，现行第二版和项目游标均保持不变。一个新请求在锁持有期间超时，解锁后用相同 ID 写出第三版，项目游标只增加一次。

同一构建的提交应答丢失用例可读回原规则变量，并保留对端已写入的新版本。完整对账套件通过 124 个子项，三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `a1435eabb19cbaba5cf74295b2fd650d62d5185919c230821d37fb186e6ece6b`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB 委托规则覆盖回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。带 MCP 委托的 Agent 保存仓库规则覆盖首版，Owner 保存第二版。项目写锁持有期间，基线重放 Agent 原请求在一秒预算内返回 `STORAGE_UNAVAILABLE`。

项目和仓库规则覆盖接入与规则变量共用的只读回执查询。读取前核验当前凭证、仓库归属、委托作用域及调用通道。真库复验锁持有期间可返回 Agent 原版本，保留 Owner 的后续版本及原项目事件游标。异参返回 `CONFLICT`，改用 REST 通道返回 `FORBIDDEN`。撤销委托后，同一 Agent 重新请求仍返回 `FORBIDDEN`，没有返回原正文或原版本，也没有发布额外事件。

完整对账套件通过 125 个子项，其中包括规则变量回放及规则覆盖在提交应答丢失后的恢复。三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `3731ae260b5e77132b4d490f76fe443f040bf59dad9ba48c5d476f6e0ab6d57f`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB 规则绑定写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。仓库绑定按固定第 1 版、解除绑定、跟随最新版本的顺序提交，最后一次同时调整优先级。旧式规则另外从固定第 1 版改为跟随第 2 版。基线中，另一连接持有相应写锁时，两个绑定重放都在一秒内返回 `STORAGE_UNAVAILABLE`。

两类命令复用只读回执查询。仍在当前快照核对 Owner、项目及适用的仓库和规则集。规则集和项目同时被锁定时可回读原绑定与解除绑定，复用解除绑定的请求 ID 改做绑定返回 `CONFLICT`。旧式规则原固定版本回执可回放，复用同一 ID 改为跟随最新版本也返回 `CONFLICT`。两种场景均保留后续选择及项目事件游标。

完整真库对账套件通过 127 个子项，包含原绑定提交应答丢失后的回读。三成员实际切主后，双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `1243185fb22654eff30ebdc2ea32fc8f941485fc7c609298c57e9352b7ef36fb`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB 规则目录和授权回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。先保存规则集、委托草稿、授权与撤权及旧式规则，再由一个连接锁定租户写入记录。基线中，另一连接重放规则集创建、委托草稿、授权及旧式规则发布均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

这组命令现在复用只读回执查询。写锁期间可取回创建时间、原草稿版本、授权和撤权状态及首个旧式规则版本。异参返回 `CONFLICT`，未经委托的调用通道被拒绝。Owner 后续草稿和撤权状态保持有效，旧式规则的版本头仍指向最新版。撤销编辑委托后，原 Agent 无法获取旧草稿回执。回放期间项目事件游标保持不变。

完整真库对账套件通过 132 个子项，三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `eccd1cde219dee45815ab2e09e006dc0957dd71537844d531c9ba881316612fa`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB 规则发布及同步回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。规则发布先后保存两个版本，另一连接保持租户写锁及规则集写锁。工作区同步确认同样先后保存两个版本，另一连接保持项目写锁。基线中，两条原请求重放均在一秒请求预算内返回 `STORAGE_UNAVAILABLE`。

这两种命令在遇到可重试的写事务冲突并中止之后，先以独立的只读快照查询已提交回执。缺少原回执时继续原写事务重试。锁持有期间可取回两个命令各自的首版，异参返回 `CONFLICT`，无效工作区凭证返回 `UNAUTHORIZED`。同步回放和缺少回执的超时请求均未触发渲染。最新版规则、安装回执及项目事件游标保持不变。

完整真库对账套件通过 134 个子项，包括两种命令提交应答丢失后的恢复。三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `11def86699d430efd876cde301a5a5f1221a705635cbc7d05354bf626830e9a7`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB Runner 预留与配置回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。创建 Runner 绑定、自动派发策略及手动派发预留后，从另一连接关闭策略并禁用新版绑定。保持项目写入记录和项目行锁时，基线重放三条请求均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

可重试的写冲突中止后，三条路径查询已提交回执。只读查询仍复核当前 Owner 或 Agent 权限。改参返回 `CONFLICT`，Agent 回读 Owner 绑定返回 `FORBIDDEN`。旧配置回执保持当时的响应，现行自动派发仍关闭，版本 2 的绑定仍禁用。手动预留回放返回原派发键、尝试和目标版本，不请求重新启动。库内保留唯一待派发记录，项目事件游标不变。

完整真库对账套件通过 138 个子项，包含 Runner 写入提交应答丢失后的恢复。三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `c89ebde53f341cf811effc4f913040359d3c09bfd1ad9779e50390f5d815199d`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB Runner 控制回执与新尝试

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。第一轮记录取消意图并轮换执行凭证，夹具写入平台取消观察后释放占用、允许重试。第二轮由当前 Agent 领取，写入成功观察后任务进入待审。基线持有项目写锁及写入记录时，取消、释放、重试回放和释放前的派发状态查询均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

仅查询派发状态时读已提交快照，检查当前 Owner 和保存的平台坐标。带键的控制写在可重试的写冲突中止后读取原回执，首次控制仍走原写事务。真库复验三类回放返回第一轮的原确认，换成第二轮派发 ID 的请求返回 `CONFLICT`，普通 Agent 返回 `FORBIDDEN`。第二轮的待审状态、尝试编号、审核版本和项目游标保持不变。

完整真库对账套件通过 143 个子项，包含三类控制提交应答丢失后的恢复。三成员实际切主后双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `89f591ebeb0b3b2429a575d066a8ee7f00476d74498da62c91eb7b79e05cd7b5`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB Runner 出站回执只读恢复

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。故障注入让已提交的自动预留、出站认领和释放丢失应答。驱动监控显示三个基线操作各发出两次 `commitTransaction`，第二次用来确认已提交数据。改用只读快照后，三个操作各只发出原写入的一次提交命令。

另一连接在提交后锁住项目时，原认领仍在一秒请求预算内恢复，同一出站记录继续由一个工作进程持有。已确认的释放允许其他工作进程接手，迟到的释放保持接手方的认领。被拒绝的提交仍返回 `COMMIT_UNKNOWN`。自动预留恢复原任务、派发和目标，另一个调度器不会再生成一次派发。

完整真库对账套件通过 143 个子项。强制终止副本集主节点并完成重选后，双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `1729b58abafb5e455e235f7a78fe93cb7187ba541393a5b80906b5b8f1865186`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

## MongoDB Runner 出站回执多数派快照

2026-12-08（北京时间）。自动预留、出站认领与出站释放的原写事务仍采用多数派提交。应答丢失后，这三个操作通过事务外的 `snapshot` 读取已由多数派提交的记录。在认领恢复中，同一时间点还用于核对凭证、授权、项目时钟和任务占用。原结果暂不可见时，按约 10 ms 间隔重新读取新快照，总预算为 250 ms 并受原请求截止时间约束。无法确认原写入时保留 `COMMIT_UNKNOWN`。驱动回归核对 `snapshot`、快照时间刷新及恢复期间没有重写原请求。[MongoDB 快照读说明](https://www.mongodb.com/docs/v8.0/reference/read-concern-snapshot/)

同机三成员 TLS 真库的两个独立连接池验证了原项目写锁下的认领恢复、提交前拒绝、已提交释放和迟到释放。自动预留恢复同一派发，接手者的出站凭证仍有效。实际切主后，真实 Runner 的成功、应答丢失、失败、取消、撤权、创建前封存和自动派发七个场景通过，存储合同 7 项通过、0 失败、0 跳过。Go 模块测试、构建、vet、MongoDB 存储包竞态测试、带真库标签的变更行 lint 与六项 OpenSpec 严格校验通过。Hub SHA-256 为 `05dad90b937467dfc66cbe83d74a085149eb9b791b5563e381b625caac9f812d`。

## MongoDB Runner 结果回传多数派快照

2026-12-08（北京时间）。Runner 进度和终态回传保持原多数派写事务。终态写冲突时先从事务外多数派快照查询原结果。提交应答丢失时，两类回传都在原请求的截止时间内使用最多 250 ms 只读重查。终态继续验证运行和证据摘要，匹配时返回原始终态响应。进度继续验证本次调用的观察标记。后续相同的轮询覆盖该标记后，原调用保留 `COMMIT_UNKNOWN`。冻结源继续允许查询已提交的回执。驱动回归验证首次快照尚未包含提交时，第二次使用新时间点读取，恢复过程中只发生一次写提交。[MongoDB 快照读说明](https://www.mongodb.com/docs/v8.0/reference/read-concern-snapshot/)

## MongoDB Runner 取消认领后的接手

2026-12-08（北京时间）。真实 Runner 自动重启超时时，MongoDB 的出站记录仍持有上一实例的认领凭证。在 8 秒测试窗口结束时，15 秒的出站租约尚未到期。故障夹具让认领成功提交，并在应答变得不确定时取消原请求。原版本返回 `COMMIT_UNKNOWN`，另一连接仍无法取得认领。

认领结果未知且原请求已经取消时，Hub 使用独立的 2 秒清理预算释放本次调用生成的凭证。释放条件核对派发坐标和原凭证摘要，接手方的后续凭证受到保护。原调用继续返回 `COMMIT_UNKNOWN`。测试不调整租约或自动重启的等待窗口。

修复后的真库用例在 0.14 秒内完成取消、接手和清理，后续仍可验证原认领和迟到释放。完整回执套件通过。MongoDB 8.0.32 三成员 TLS 副本集实际切主后，真实 Runner 的 7 个场景全部通过，自动重启场景耗时 1.44 秒。存储合同 7 项通过、0 失败、0 跳过。Go 全模块测试、构建、vet、MongoDB 存储包竞态测试、变更行 lint 和六项 OpenSpec 严格校验通过。Hub SHA-256 为 `f59eedcfa9c96b53a344bc58909e0aeb6c71bdde588abd1cea0b586ad12ac6dd`。

## MongoDB 项目写锁下的清单回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS。夹具导入 OpenSpec 清单，完成任务送审和批准，依次登记回写冲突与确认。两个写入均模拟丢失提交应答，再由另一连接保持租户写入记录和项目写锁。基线中，两次相同输入的重试均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

可重试的写冲突中止后，Hub 以只读快照按确认 ID、输入摘要和当前 Owner 权限查询。两类回执均保留原状态、文件摘要和记录时间。同键改参返回 `CONFLICT`，普通 Agent 返回 `FORBIDDEN`，新确认 ID 仍等待原写锁并按请求预算超时。拒绝提交保留待回写工作，成功确认消耗一次，冲突事件与确认事件各保留一条。冻结租户后的原回执读取继续通过，写入记录与项目文档保持原值。

完整真库对账套件通过 144 个子项。强制终止副本集主节点并完成重选后，双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `3ef1e9ee47a11d08a94c053b13c9b8fcf38e9ce0def5efc51ce0a9c91af3f356`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

同一构建在独立的 `MANTIS_MONGO_CHECKLIST_ONLY=1` 切主夹具中执行真实 `mantis-hub sync`。代理丢弃首次确认的应答，第二次发送与首次字节一致的请求并取回原回执。文件只勾选已批准的一项，待回写队列清空，再次运行返回零改动，项目游标保持不变。两个 Agent 同时领取解锁的后续任务时只有一个成功。

本机单批 `go test -race` 在 Hub 的 SQLite 切换测试中触及九分钟上限，其余包通过。按 CI 的分片规则执行 Hub 的 228 个顶层用例，六片均通过。`go vet`、含 `errcheck` 的变更行 lint 和六项 OpenSpec 严格校验通过。

## MongoDB Runner 终态回传与写锁回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS，两个独立连接池。基线中，已提交的终态应答丢失会额外发出一次 `commitTransaction`。另一连接持有租户写入记录及项目写锁时，原结果重放在一秒预算内返回 `STORAGE_UNAVAILABLE`。

终态回传遇到写冲突后，以只读快照核对原运行、终态和证据摘要。持锁期间相同回传取回原结果，替换证据返回 `CONFLICT`，任务仍处于待审，项目游标仅递增一次。被拒绝的提交保持原任务状态。已提交且应答丢失时，驱动仅观测到原写入的一次提交命令。进行中的回传继续按每次提交的标记对账，后来出现的相同状态不会替代原观察。

完整真库对账套件通过 145 个子项。强制终止副本集主节点并完成重选后，双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `5ca11ed87236de31866121375e7f49cafe4d35d17664694b5a118561c58a5c32`。设置 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 运行 `e2e/mantis/mongodb-tls-fault.mjs` 可复验。

同一构建用 `MANTIS_MONGODB_VERIFY_REAL_RUNNER=1 MANTIS_MONGO_CHECKLIST_ONLY=1` 复验实际终端 Runner 的七项场景。成功、回执丢失、失败、取消、执行 Agent 撤权、启动前封存及自动派发均通过。真实 CLI 清单回写也通过。228 个 Hub 顶层竞态用例分六片通过，其余 Go 包的竞态检查、`go vet`、含 `errcheck` 的变更行 lint 和六项 OpenSpec 严格校验通过。

## MongoDB 领单租约与事件合批对照

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，刷盘间隔 5 ms，多数派日志确认保持启用。两台 Hub 进程在每轮实际结束主节点并重选后，完成 20 个 Agent 对 10,000 项任务的 1,280 笔标准混合写入。四轮顺序为基线 A、候选 A、候选 B、基线 B。两个看板均验证首屏、翻页和全量搜索。

候选复用现有事务内合批，将任务租约、项目游标和领单事件发在一条命令中。定向用例在基线观测到两条写命令，候选观测到一条，仍校验租约摘要、游标与事件。现有旧版主节点回退及单次事务测试同时通过。

| 样本 | 混合写入 p95（ms） | 指定领单 p95（ms） | 写冲突 | 两个首屏 p95（ms） |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 99.8 | 138.9 | 905 | 167 / 165 |
| 候选 A | 102.0 | 138.8 | 942 | 177 / 163 |
| 候选 B | 108.6 | 118.3 | 977 | 166 / 166 |
| 基线 B | 115.9 | 138.7 | 975 | 163 / 168 |

四轮均通过 500 ms 看板门槛，混合写入均超过 50 ms。候选的混合写入尾延迟改善没有重复出现，写冲突也没有下降，因此保留现行实现。第二台授权主机在 SSH 握手阶段超时，本轮数据限于同机拓扑。

使用 `MANTIS_MONGO_CAPACITY_JOURNAL_MS=5`、`MANTIS_MONGO_CAPACITY_REPORT` 和 `e2e/mantis/mongodb-tls-fault.mjs` 复验。基线 Hub SHA-256 为 `5ca11ed87236de31866121375e7f49cafe4d35d17664694b5a118561c58a5c32`，候选 Hub SHA-256 为 `397f7fcdef4e873f52ed731845bb280c6086f068007ec4204ef4e71d4bdf70f1`，候选补丁 SHA-256 为 `8e157db997120e4dd7c3a717a9fe014fa90400ec20e655353ce1a146ba7bc08e`。

## MySQL 机器人写锁下的 Hub 通知回执

2026-12-07（北京时间）。本机隔离 MySQL 8.4.13 上先提交一条 Hub 待审核通知，再由另一事务锁定机器人配置。基线重放原事件在一秒预算内返回 `context deadline exceeded`。

重放读取同一已提交视图中的机器人与原送达记录，核对平台项目、目标机器人、来源与原事件类型。同一事件取回原投递 ID、状态与时间，同键异参返回 `ErrHubNoticeConflict`。首次入队仍通过配置写锁选定目标。在锁持有期间新事件超时，数据库仅有原投递。删除机器人后重新提交旧事件，返回不存在。

MySQL 的持锁回放用例和现有通知状态及接力用例通过 Go 竞态测试。持锁用例加入 GitHub Actions 通知中继的 MySQL 验收步骤。

`e2e/mantis/postgres-schema.sh --notification-relay` 在空库 MySQL 8.4.13 与 PostgreSQL 16.15 TLS 下通过。SQLite、PostgreSQL 和 PostgreSQL Hub 加 MySQL 执行平台三个 HTTP 场景均在丢应答和错误回执后恢复同一条投递，受控钉钉通道各调用一次。使用该轮写入后的 MySQL 再执行持锁用例，通过与 CI 相同的顺序。`go vet`、含 `errcheck` 的变更行 lint、工作流 YAML 检查与六项 OpenSpec 严格校验通过。

## Hub 通知水位并发与归档重放

2026-12-07（北京时间）。基线安排两个中继共用水位文件。第一个等候事件 1 的回执时，第二个读取并提交事件 1、2。两个事件累计提交三次，先启动的中继随后还可用旧页覆盖水位。

中继在读写水位文件的同一目录持有进程间独占锁。另一进程在向平台发送前返回占用，原进程退出后按原水位接手。水位读取、临时文件写入和替换使用同一打开的目录。

SQLite、PostgreSQL 16.15 TLS 和 PostgreSQL Hub 搭配 MySQL 8.4.13 执行平台的三个真实 HTTP 场景通过。两条实际 CLI 进程争用同一水位文件时，只有原进程提交。丢失原回执并退出后，替代进程恢复原投递。归档后恢复到初始游标再次运行中继，仍查询到相同投递 ID 和归档状态，受控钉钉通道每个场景各发送一次。复验使用 `e2e/mantis/postgres-schema.sh --notification-relay`。

CLI、图谱存储和四个数据库适配器通过相关 Go 竞态回归。文件锁模块在 Linux 和 Windows x64 交叉编译通过，实测进程竞争在 macOS 执行。`go vet`、变更行 lint 和六项 OpenSpec 严格校验通过。

## MongoDB 项目写锁下的领单回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。基线在另一连接锁定租户写入记录和项目记录时，原有效租约、原空队列和旧租约重放均在一秒内返回 `STORAGE_UNAVAILABLE`。

写入竞争中止后，Hub 按原请求 ID 和输入摘要查询只读快照，并复核当前凭证和租约。原有效租约及空队列在写锁下均恢复，后来入队的匹配任务不会被原空队列请求领取。更改同键请求的任务返回 `CONFLICT`，新请求仍等待项目写锁。释放后产生更高租约代次，旧请求返回 `LEASE_LOST`，新代次仍能重放原回执。回放不推进项目游标，只有释放及新领单各发布一条事件。

真库对账套件通过 148 个子项。强制终止主节点并重选后，两个 Hub 的存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `c4834e12a916e382bf69fa541a2ee632e80463eb5d7f6d82f723671563d56a7c`。可用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 和 `e2e/mantis/mongodb-tls-fault.mjs` 复验。MongoDB 存储与 Hub CLI 竞态测试、`go vet`、变更行 lint 和 OpenSpec 严格校验通过。

同一构建在独立的标准容量夹具中切主后完成 1,280 笔混合写入，混合写入 p95 为 113.1 ms，指定领单 p95 为 146.6 ms。两个看板的首屏 p95 为 169 和 167 ms，并通过翻页和全量搜索。测试设置 `MANTIS_MONGO_CAPACITY_JOURNAL_MS=5` 且核对多数派日志确认。该轮用于确认当前构建的容量状态，50 ms 写入门槛仍待验收。

## MongoDB 项目写锁下的交接与审核

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。先提交首版任务、保存检查点并续领另一项任务。随后打回首版，返工并批准新版。另一连接持有租户写入记录及项目写锁时，基线中原交接与原单项审核均在一秒预算内返回 `STORAGE_UNAVAILABLE`，批量审核未能恢复原审核项。

写入竞争中止后，交接与审核以只读快照核对当前调用权限、原请求键和输入摘要。原交接保留检查点和续领结果，单项及批量审核均返回首版的原打回决定。更改同键说明返回 `CONFLICT`。新版任务仍为已批准，审核版本及项目事件游标保持原值。

真库对账套件通过 151 个子项。强制终止主节点并重选后，双 Hub 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `a8d184b4546a0b4004a128091d85ad878fa124c69f57c20ece864b60c1879cbd`。可用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 和 `e2e/mantis/mongodb-tls-fault.mjs` 复验。相同构建用 `MANTIS_MONGO_CHECKLIST_ONLY=1 MANTIS_MONGODB_VERIFY_REAL_RUNNER=1` 通过七项真实 Runner 场景和实际 CLI 清单回写。MongoDB 存储与 Hub CLI 竞态测试、`go vet`、变更行 lint 和 OpenSpec 严格校验通过。

## MongoDB 项目写锁下的恢复票据回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。另一连接持有租户写入记录和项目写锁时，基线的有效票据重放、过期票据重放及已兑换票据取回原租约均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

写入竞争中止后，Hub 通过只读快照核对原请求、当前凭证及租约代次。有效签发重放取回原票和到期时间。同键更改代次返回 `CONFLICT`，过期、被替换或已消费的签发回执返回 `LEASE_LOST`。仍有效的原兑换回执返回已轮换的同一租约，首次兑换仍等待写锁。回放保持项目事件游标，只有后续的真实签发和兑换各增加一条事件。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过，包含票据提交应答丢失、跨 Hub 回执重放和失效拒绝。Hub SHA-256 为 `9da446a68efe2021f136da15e2b06812c8497268f54c3a710291cbd074bffd27`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。MongoDB 存储与 Hub CLI 竞态测试、`go vet`、变更行 lint 和六项 OpenSpec 严格校验通过。

## MongoDB 项目写锁下的 Worker 写入回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。任务编辑、依赖添加、排序、备注、检查点、显式心跳和释放各先提交，再执行后续写入。另一连接持有租户写入记录和项目写锁时，基线的七种原请求重放均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

写入竞争中止后，Hub 通过只读快照核对当前授权、操作类型、请求 ID 和输入摘要。七种原请求均返回原响应。同一操作的同键改参返回 `CONFLICT`。最新标题、依赖关系、队列顺序、备注、检查点、模型状态和后继租约保持。在重放与冲突校验前后，项目事件及任务事件计数保持一致。

真库对账通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `0c98971d54b98f860cdac8a3843eaf93cf6b0d9fbada8124cd7655d63cde8f94`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。MongoDB 存储与 Hub CLI 竞态测试以及 `go vet` 通过。

## MongoDB 知识文档写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。先写入手册首版并注入提交应答丢失，再由另一连接写入第二版。持有租户写入记录和项目写锁时，基线使用原请求重放在一秒预算内返回 `STORAGE_UNAVAILABLE`。

Hub 在写入冲突后通过只读快照核对当前权限、原请求 ID 和输入摘要。原请求取回首版元数据。同键更改内容返回 `CONFLICT`。项目文档仍为第二版，项目游标只为两次真实写入各推进一次。提交应答丢失后已撤权的 Agent 仍收到 `UNAUTHORIZED`。

真库对账通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `158f5e45684bed2948b3f930350c6e4ccab15325489692b4ef156f3801f97b60`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 记忆写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。项目及租户写锁由另一连接持有时，原记忆写入、原删除及已删除版本的旧写入重放，在一秒预算内均返回 `STORAGE_UNAVAILABLE`。

修复后，写入冲突触发只读回执核对。原写入返回仍可见的首版。同键更改记忆内容或删除预期版本返回 `CONFLICT`。已删除版本的写入回执返回 `NOT_FOUND`，响应中无原内容。重放删除回执保留删除边界和后来重建的第二版。项目游标只计算真实写入。首次记忆写入仍按原事务往返执行，单元测试保留原事务命令计数与回滚断言。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `92c7399ee1deaf62a92c2bf9514e213b150bedc0f9b562a3a0e21f4f4100da29`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 工作区文件写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。另一连接持有租户写入记录和项目写锁时，基线的文件同步、冲突处理、固定版本和应用清理策略均无法在一秒内取回原回执，返回 `STORAGE_UNAVAILABLE`。

写入冲突后，Hub 在只读快照核对当前 Owner、原请求和输入摘要。四类操作均取回原结果，同键改参返回 `CONFLICT`。新版文件头、原冲突决议和后来解除固定的状态保持。清理预览确认第二版后来达到清理条件。重放只取回原删除数量，首版保持已删除，第二版仍存在，最新文件仍为第三版。对账前后项目游标一致。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `72a1d5fa15c4fd3ad06220b2ab1535b40f62fe975224b8bafec84d3c191b2c4d`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 搜索和图谱写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。另一连接持有租户写入记录和项目写锁时，基线的搜索索引重建、图谱构建准备和失败回报都在一秒预算内返回 `STORAGE_UNAVAILABLE`。图谱发布的既有只读路径通过同一持锁场景。

修复后，写入冲突触发只读回执核对。索引重建返回首轮生成号和计数，后续构建已纳入两条记忆。图谱构建准备返回原提交和构建 ID，失败回报返回原失败原因。更新后的分支目标与较新的构建尝试保留。同键更改构建配置或失败原因返回 `CONFLICT`。对已发布图谱，以原请求重放可取回原决定，异参返回 `CONFLICT`。默认分支仍指向新版图谱，按旧提交读取的历史图谱内容保持。回执重放未增加项目事件。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `1fd3946257121bbf26ff2e664a48510386c72e8dea8d2262007fca64c9cd6490`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 项目与仓库写锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。对端持有租户级准入记录时，原项目创建回执在一秒内返回 `STORAGE_UNAVAILABLE`。对端持有项目准入和项目写锁时，仓库绑定、分支清单发布和分支授权变更的原回执重放同样超时。

修复后，写入冲突触发只读快照核对。四类原回执恢复，同键更改项目依赖策略、仓库地址、清单预期版本或授权预期版本返回 `CONFLICT`。后来绑定的仓库持续可见。当前默认分支为第二版的 `trunk`，已删除分支保持移除，Agent 仍看不到已撤销授权的分支。项目游标只计算真实写入。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `790f2711d60586a02b116ff42ad1069d5f4c7651fd26e7e03e31f269b56dbb9d`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 注册写入锁下的回执

2026-12-07（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。在项目或租户写入准入记录由对端持有时，邀请码、直接入驻、注册申请、审批、领证，以及已使用邀请码和已轮换凭证的重放，共八个场景均在一秒预算内返回 `STORAGE_UNAVAILABLE`。

修复后，已有写入在冲突后走只读快照，核对原请求、当前权限、邀请码状态及凭证有效性。仍有效的原邀请码和原凭证可恢复，已使用的邀请码返回 `CONFLICT`，错误证明返回 `UNAUTHORIZED`。凭证轮换后，直接入驻和审批领证的旧重放分别返回 `UNAUTHORIZED` 和 `CONFLICT`，响应均无旧凭证。同键改变邀请码审批要求、申请人名称或审批决定返回 `CONFLICT`。重放保留后来审批与领证状态，项目事件游标只随原业务写入推进。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `95d9a106bb256c820bff2de8cab924cc27ecefec98275577411c0a9bee14af7c`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 凭证管理写入锁下的回执

2026-12-08（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。对端持有项目或租户写入准入记录时，基线的七类凭证写入回执及已撤销和已置换凭证的两类旧重放，在一秒预算内均返回 `STORAGE_UNAVAILABLE`。

修复后，Agent 创建、独立凭证签发、主凭证轮换、续期、凭证撤销、Agent 停用和项目授权在写入冲突后以只读快照核对当前权限和原回执。已撤销的独立凭证与已置换的主凭证继续返回 `CONFLICT`，响应无旧凭证。同键改参返回 `CONFLICT`，凭证无效时返回 `UNAUTHORIZED`。后续续期时间、新签发凭证、重新启用的 Agent 和新版项目授权保持有效，项目游标只计算实际写入。

真库对账套件通过 155 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `9e4a6ac62f8ba094efbfaa15747815feac5ab5ac35fef797a6e19b3b302bc036`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 规划和建单写锁下的回执

2026-12-08（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。另一连接持有项目准入与项目写锁时，OpenSpec 暂存建立、已接收文件、暂存预览、内联预览、发布、冲突审核、分片清单导入和批量建单的原结果，在基线中均在一秒内返回 `STORAGE_UNAVAILABLE`。

修复后，写入冲突触发只读快照核对，恢复八类原结果。修改上传内容、暂存证明、预览目标、发布预期版本、审核目标、导入目标或建单标题的适用同键请求返回 `CONFLICT`。旧预览和发布复验编译次数，历史发布保留第二版，分片清单保留第 49 项新增任务，原批量任务及依赖保持原结果，重放审核保留后来再次出现的待审冲突。项目事件游标未因回执查询或改参拒绝而推进。

真库对账套件通过 158 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `be7d51ce39f5fb2078013a0c52442cfd1cba58bce8df07c45c9f56b27f63308c`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。`go -C mantis test ./...`、`go -C mantis vet ./...` 和 MongoDB 变更行 lint 通过。

## MongoDB 在线上报与图谱回执

2026-12-08（北京时间）。MongoDB 8.0.32、BSON 030，同机三成员 TLS，两个独立连接池。基线在项目持锁时无法回查在线上报和纯文件知识保留的原结果。凭证已撤销时，在线上报重放也被写锁拖至超时。图谱发布在暂存期间由另一连接先完成，原发起方进入写入发现锁竞争后，同样返回 `STORAGE_UNAVAILABLE`。

修复后，已提交的结果通过只读快照恢复。原在线上报回执保留首个响应，Agent 可见状态仍是较新机器和模型，改参返回 `CONFLICT`，被撤销的凭证收到 `UNAUTHORIZED`。纯文件清理返回原删除数，策略改参返回 `CONFLICT`，游标未增加。并发图谱发布只提交一次图谱状态和项目事件，默认分支可读取发布的图谱。并发暂存产生的未引用对象由既有保留流程回收。

真库对账套件通过 160 个子项。强制终止主节点并重选后，双 Hub HTTP 存储合同 7 项通过、0 失败、0 跳过。Hub SHA-256 为 `c5159eb5abbd6547f3fed6022297f3586fb42c4d276286db6f8b1a7de12b8486`。使用 `MANTIS_MONGO_RECONCILIATION_ONLY=1` 与 `e2e/mantis/mongodb-tls-fault.mjs` 复验。相同构建以 `MANTIS_MONGO_CHECKLIST_ONLY=1 MANTIS_MONGODB_VERIFY_REAL_RUNNER=1` 通过真实 Runner 的成功、回执丢失、失败、取消、凭证撤销、启动前封存和自动派发，以及真实 CLI 的 `tasks.md` 回写。Go 全量测试、`go vet` 和 MongoDB 变更行 lint 均通过。

## PostgreSQL 任务写入锁外回执

2026-12-08（北京时间）。PostgreSQL 16.15、TLS `verify-full`，两个独立连接池。对端持有项目行写锁时，基线中已提交的任务编辑重放在一秒内超时。

修复后，任务写入通过当前授权校验后先查询回执。已有回执可在持锁期间返回原任务 ID、标题和版本，同键改参返回 `CONFLICT`。未命中时，项目加锁和回执查询作为两条独立语句同批发送。真库确认第二请求先等待项目锁，首个事务提交后，第二请求在新快照下读取原回执。事件计数只包含实际提交的编辑，后续版本和凭证撤销结果均保留。

同一测试在基线和候选各跟踪一次首次带键任务编辑。pgx 驱动操作均为 12 次，包含开始事务和提交。该结果用于核对数据库往返次数。跨主机容量和 50 ms 门槛继续在 5.5 跟踪。

`bash e2e/mantis/postgres-schema.sh --go-only` 通过 PostgreSQL TLS 真库竞态测试、ScyllaDB 到 PostgreSQL 的指定导入回归，以及 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、`go vet`、PostgreSQL 变更行 lint 与六项 OpenSpec 严格校验通过。

## PostgreSQL 批量建单回执与合批

2026-12-08（北京时间）。PostgreSQL 16.15、TLS `verify-full`，两个独立连接池。基线在项目行持锁时，已提交的批量建单回执在一秒内超时。

批量建单现在复用普通任务写入的锁外回执查找。找到原回执时，先校验当前权限、凭证到期时间和输入摘要，再返回原任务 ID、顺序和依赖。同键改参返回 `CONFLICT`，对端后续的任务编辑保持有效。首次查询未命中时等项目锁，再用新快照检查回执。真库观察到第二笔同键请求确实等待首笔提交。两笔调用返回相同的三个任务和依赖链，项目只有三条创建事件。

任务插入在一个驱动批次内执行，各条 `RETURNING` 按原顺序读取。包含开始事务和提交的三任务依赖链场景中，pgx 记录从 18 次驱动操作降至 16 次。中间一条插入因检查约束被拒时，任务和项目事件均回滚，原请求 ID 可在更正输入后再次提交。跨主机负载和 50 ms 容量门槛继续在 5.5 跟踪。

`bash e2e/mantis/postgres-schema.sh --go-only` 通过 PostgreSQL TLS 真库竞态测试、指定 ScyllaDB 导入回归及 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、`go vet`、PostgreSQL 变更行 lint 与六项 OpenSpec 严格校验通过。

## PostgreSQL 批量建单依赖与事件合批

2026-12-08（北京时间）。PostgreSQL 16.15、TLS `verify-full`，两个独立连接池。批量建单按任务去重依赖，并统一核对前置任务的项目范围及匹配数量。持项目锁期间用一次更新分配连续项目游标，并按原任务列表写入建单事件。含依赖的批次只推进一次依赖版本。任务、依赖、游标、事件和回执均在同一事务内提交。

双连接池的三任务依赖链在修复前需要 16 次 pgx 驱动操作，修复后需要 12 次，两次均计算开始事务和提交。并发重复请求只创建三条任务和事件。500 项最大批次验证了全部任务与事件顺序、连续游标和重复依赖去重。中间事件因约束失败后，任务、依赖、回执均无残留，项目游标和依赖版本未推进，移除测试约束后原请求可以完整重试。

第二台授权测试机的 SSH 端口拒绝连接。本轮测量来自同机 TLS，跨主机负载与 50 ms 容量门槛继续在 5.5 跟踪。

`bash e2e/mantis/postgres-schema.sh --go-only` 通过 PostgreSQL TLS 真库竞态测试、指定 ScyllaDB 导入回归以及 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、`go vet`、PostgreSQL 变更行 lint 与六项 OpenSpec 严格校验通过。

## PostgreSQL 任务详情回读容量对照

2026-12-08（北京时间）。PostgreSQL 16.15、SQL 058、TLS `verify-full`，两个同机 Hub 进程各使用 16 条数据库连接及低权限运行角色，同步提交开启。每轮 20 个 Agent 对一个项目的 10,000 项任务执行 1,280 次混合写入。直连使用仓库的标准容量夹具。延迟对照在 Hub B 的数据库 TLS 链路上，每个方向通过环回代理增加 2 ms。两组均按基线、候选、候选、基线的顺序执行。

候选在原可重复读事务中把普通凭证的鉴权和任务详情合为一次查询，仍保留凭证与授权锁。精确权限和未匹配任务使用现行授权路径。真库双连接池追踪普通 Worker 和 Owner 时，含开始事务和提交的驱动操作从 4 次降至 3 次。凭证撤销及等待授权锁后过期仍返回 `UNAUTHORIZED`。

| 链路与构建 | 混合写入 p95（ms） | 检查点 p95（ms） | 看板首屏 p95（ms） |
| --- | ---: | ---: | ---: |
| 直连基线 A | 47.4 | 44.3 | 97 |
| 直连候选 A | 49.3 | 45.8 | 95 |
| 直连候选 B | 47.9 | 45.0 | 96 |
| 直连基线 B | 49.7 | 46.1 | 95 |
| 加延迟基线 A | 165.5 | 109.6 | 94 |
| 加延迟候选 A | 166.4 | 133.6 | 95 |
| 加延迟候选 B | 164.8 | 125.7 | 95 |
| 加延迟基线 B | 166.7 | 113.4 | 95 |

八轮均成功完成全部 1,280 笔写入，看板翻页和全量搜索通过。直连四轮达到 50 ms 混合写入目标。加延迟的四轮超过该门槛，候选两轮的检查点 p95 均高于对应基线，故保留原生产实现。保留真库回归，检查精确任务 REST 凭证读取授权任务、拒绝其他任务及 MCP 通道，以及 Owner 查询不存在的任务仍返回 `NOT_FOUND`。第二台授权测试机的 SSH 端口拒绝连接，跨主机容量继续在 5.5 跟踪。

比较的 Hub 构建 SHA-256：基线 `eff28f4f0cb040086d66b4c06c81571e377269807284a7ccf4a776279f84c2cc`，候选 `09d120c8300cf362d90fffd9c1d087d52ce12559aa5c84e3438791143eff9369`。

最终保留的实现通过 `bash e2e/mantis/postgres-schema.sh --go-only`，覆盖 TLS 真库竞争、跨实例授权撤销、ScyllaDB 导入及 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、构建、`go vet`、PostgreSQL 变更行 lint 和六项 OpenSpec 严格校验通过。

## PostgreSQL 身份上报项目锁复验

2026-12-08（北京时间）。PostgreSQL 16.15、SQL 058、TLS `verify-full`，两个独立连接池。注入提交应答丢失时，先实际提交 Agent 机器和模型及原回执，再由对端取得项目写锁。基线在一秒内仍返回 `COMMIT_UNKNOWN`。修复后在新快照核对当前凭证、项目授予、凭证到期和原请求摘要，从已提交记录取回原回执。持锁期间用同键异参返回 `CONFLICT`，全新请求仍等待写锁并在本轮期限内无写入。提交前中断时，机器和模型无变化。恢复旧回执保留对端后来上报的机器和模型，已轮换凭证无法恢复原回执。

REST 和 MCP 的 `whoami` 在回执后继续读取当前 Agent、规则版本和活跃任务。会话详情采用可重复读快照并复核凭证与项目授予。既有 Token 最近使用时间观测继续按原间隔执行。实际路由回归先经 REST 上报，再持有项目写锁，分别经 REST 和 MCP 回读原确认时间。仅修复存储回读时，REST 响应仍在组装详情时超时。会话详情采用快照后，两条路由均在锁释放前返回同一回执。首次上报继续在持写锁的事务内核对先前回执，原子保存机器、模型和本次确认。

`bash e2e/mantis/postgres-schema.sh --go-only` 通过 PostgreSQL TLS 真库、ScyllaDB 导入回归和 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、构建、`go vet`、变更行 lint 及六项 OpenSpec 严格校验通过。

## PostgreSQL 工作区同步与规则绑定写锁复验

2026-12-08（北京时间）。PostgreSQL 16.15、SQL 058、TLS `verify-full`，使用两个独立连接池。基线在提交后丢失应答且后继事务持有写锁时，工作区同步、旧式凭版本绑定和规则集绑定均返回 `COMMIT_UNKNOWN`。新增复验覆盖项目行锁与规则集行锁同时持有的场景。

修复后的回执查询在独立可重复读快照中重新核对当前凭证、有效期、角色及适用的项目和仓库范围。工作区同步在项目行写锁下取回原同步时间、修订和摘要，回读期间未调用工作区渲染。同键改预期修订返回 `CONFLICT`。新请求在锁释放前无法写入，项目仅有原先的一条 `rule.synced` 事件。回读老版本时后继工作区修订继续有效，已轮换的旧凭证仍被拒绝。

旧式绑定在项目行锁持有期间返回原固定版本。规则引用使用同一已提交快照读取，仍反映后来设置的跟随模式。规则集绑定在项目与规则集写锁均持有时恢复原绑定，显式重放后来提交的解绑也返回原结果。用绑定请求 ID 切换为解绑返回 `CONFLICT`，最新绑定仍已移除，规则变更事件只计原绑定与解绑各一次。首次写入沿用各命令原有写锁顺序，在锁后重查回执，并按当前清单、规则及预期修订执行原写入事务。

`bash e2e/mantis/postgres-schema.sh --go-only` 通过 PostgreSQL TLS 真库、ScyllaDB 导入回归和 SQLite 与 PostgreSQL 双向任务回执切换。Go 全量测试、构建、`go vet`、PostgreSQL 变更行 lint 和六项 OpenSpec 严格校验通过。

## PostgreSQL Runner 原响应与终态写锁复验

2026-12-08（北京时间）。PostgreSQL 16.15、SQL 058、TLS `verify-full`，两个独立连接池。基线在 Owner 释放迟到结果的占用后，重放同一终态会把首次响应的 `release_pending` 从 `true` 改为 `false`。项目行写锁持有期间，已结算结果的显式重放还会等待该锁并超时。

新终态将首次响应保存在既有命令回执表，并与证据摘要、任务变化及审核代次、结果笔记、项目事件和 outbox 移除一并提交。强制拒绝写入终态摘要或回执后，任务事件游标和 outbox 均保持原值。提交前断连保留 `COMMIT_UNKNOWN`。提交后由对端锁住项目行，仍可在独立只读快照取回原结果，显式重放同样可取回完整响应。相同运行 ID 改换证据返回 `CONFLICT`。真库核对有效执行只提交审核一次、只写一条结果笔记，并由独立 Reviewer 审核通过。

迟到结果先留存证据。Owner 随后释放占用后，原请求仍返回首次响应的 `release_pending: true`，当前任务维持已释放的阻塞状态及原结果笔记。只有摘要的历史记录仍可按证据核对重放，无摘要的旧记录沿用原先的状态和运行 ID 匹配。

SQLite 与 PostgreSQL 的双向迁移回归返回 PostgreSQL 原生响应。夹具先在 PostgreSQL 接收迟到结果，再完成 Owner 释放和冻结切回。接写后的 SQLite 逐字段返回首次响应，并拒绝变更证据。PostgreSQL TLS 真库、指定 ScyllaDB 导入、Go 全量测试、构建、`go vet`、变更行 lint 和六项 OpenSpec 严格校验通过。

同一 Hub 构建在隔离的 PostgreSQL TLS 库上运行六项真实 Runner 端到端用例，六项均通过。覆盖派发应答丢失后的恢复和审核回写、脚本失败、Agent 撤权后的迟到证据、重启恢复取消、启动前封存取消和双工作者自动派发。以 `MANTIS_HUB_BIN` 指向本次 CLI 构建，指定测试库 `MANTIS_POSTGRES_RUNNER_E2E_DSN`，执行 `go test -p 1 -race -count=1 -timeout 2m -run '^TestMantisPostgresDispatch' -v ./internal/runner`。

## MongoDB 与 PostgreSQL Runner 原响应往返

2026-12-08（北京时间）。MongoDB 8.0.32、BSON 030、同机三成员 TLS 副本集，PostgreSQL 16.15、SQL 058、TLS `verify-full`。MongoDB 基线在 Owner 释放旧占用、重试并提交第二次尝试后，将第一次终态回放的 `release_pending` 从 `true` 改为 `false`。修复后，原终态回执在写锁下仍返回 `true`，第二次尝试保留待审状态，项目事件游标未变。无响应正文的历史记录继续使用原证据核对路径。

MongoDB 在保存终态和证据摘要时同时写入首次响应。前向暂存在 PostgreSQL 使用现有命令回执表保存响应字节，回迁到 MongoDB 时将相同字节嵌入原派发文档。回迁的覆盖检查核对源端命令回执已经迁移，目标核对通用回执集合的实际记录数。逻辑投影测试拒绝属于不同尝试的响应，保留已经释放后的当前派发状态和首次响应的不同值。

通过三成员 MongoDB 真库的提交对账套件及其后七项 HTTP 存储合同。通过 MongoDB 到 PostgreSQL 再切回 MongoDB 的隔离验收。两端激活后均读取了实际保存的首次响应，回放结果与原响应字节一致，两个目标的响应 SHA-256 一致。运行 ID 和终态相同但证据改变时，两端均返回 `CONFLICT`。回迁还覆盖竞争目标、封存回滚、并发激活、旧目标栅栏及备份恢复。Go 全量测试、`go vet`、变更行 lint 与六项 OpenSpec 严格校验通过。跨物理主机的团队容量仍由 6.5 验收。

## ScyllaDB Runner 首次响应与迁移复验

2026-12-08（北京时间）。基线复现了 Owner 释放迟到结果的占用并开启重试后，原终态的 `release_pending` 由 `true` 变成 `false`。修复将首次响应与终态派发记录、证据、审核状态及出站移除一起发布。显式重放与提交应答丢失后的对账均复用首次响应。只保留证据的历史记录继续按原运行和证据校验。归档核对首次响应的派发键、运行 ID、终态及尝试坐标，再将原响应和摘要带入 PostgreSQL 的命令回执表。

同机三成员 ScyllaDB 2025.1.17、TLS、RF3 通过终态提交前后应答丢失和 Runner 控制回执两项真库测试。原回执重放与后续第二次尝试的待审状态和事件数量均通过核对。独立 ScyllaDB 真库到 PostgreSQL 16.15 TLS 的迁移完成 CLI 暂存、封存和激活，复制三条终态回执。手动、自动及已释放的迟到结果在目标逐字段返回原响应。同一运行改证据仍返回 `CONFLICT`。

上一版 GitHub 托管 MongoDB 全量作业在回迁就绪夹具中对比 126 条独立回执和 137 条源回执，原断言漏计 11 条嵌入派发文档的终态回执。本轮按独立回执与已迁移终态回执的合计数核对源端。MongoDB 8.0.32 三成员 TLS 全量夹具复跑通过，包括七项存储合同及就绪、封存和接写。Go 全量测试、构建、`go vet`、变更行 lint 和六项 OpenSpec 严格校验通过。

ScyllaDB 存储包竞态测试通过。补充执行全模块竞态时，`hub` 测试进程运行超过九分钟仍未结束，停止该次补充运行并保留日志。

## Hub 竞态共用入口复验

2026-12-08（北京时间）。上轮单进程 Hub 竞态测试运行超过九分钟。带详细日志的限时复现持续完成测试，在全包 110 秒上限到达时正在执行 SQLite 凭证续期夹具的迁移及模式审计。该子用例单独采样时，迁移计划占 68.27% 的累计 CPU 样本。没有修改生产迁移、账本及模式审计逻辑。

本地与 GitHub Actions 使用 `bash scripts/test-mantis-hub-race.sh`。六个 Hub 组按排序后的测试名轮转分配，另一个组覆盖其余 Go 包。托管作业传入组名，本地默认并行运行全部组。竞态检测和每组九分钟上限保持不变。

最终复跑约 3 分 17 秒，脚本退出码为 0。六组共 228 个 Hub 测试逐项通过，每组 38 个，且与发现清单逐项一致。其余 14 个 Go 包全部覆盖，无竞态告警。脚本通过 Bash 语法检查和 ShellCheck。上一提交 `2f95166b` 的七个竞态作业及六个存储作业均通过，存储汇总门禁通过。[GitHub Actions 记录](https://github.com/bingocatlion/agent-task/actions/runs/47980610222)

## MongoDB 清单回执独立查询

2026-12-08（北京时间）。MongoDB 独立读取已保存的清单回执时，原查询在读取完成后仍发出提交命令。驱动级回归让该提交失败，旧实现返回 `MongoDB could not confirm the transaction`。改用既有只读快照入口，在同一快照内核对当前 Owner、项目、变更和确认 ID，读取结束后关闭快照。测试核对四次查询、快照清理和原响应，存储命令中没有写入和提交。

MongoDB 8.0.32、BSON 030、同机三成员 TLS 真库对账套件通过。第二连接持项目写锁时，Owner 可以独立读取已提交的确认及冲突回执。冻结源库后两份回执仍可读取，项目 BSON 与写入栅栏记录保持原样。两类回写事件各保留一条。之后强制终止主节点并重新选举，七项 HTTP 存储合同通过。 两个真实 Hub 通过 CLI 回写一个复选框，首次 HTTP 确认应答丢失后使用同一请求成功重放。另一个 Hub 的独立查询返回相同确认 ID、文件摘要及已批准条目。普通 Agent 返回 403，未知确认 ID 返回 404。Go 全模块测试、构建、Go vet、MongoDB 包竞态、变更行 lint 及六个 OpenSpec 严格校验通过。

另下载 `2f95166b` 的托管报告，按源提交和运行 ID 验证 SQLite、PostgreSQL、MongoDB、ScyllaDB 四个引擎的六种配置，共 42 项通过、0 失败、0 跳过。此次验收为同机配置，跨主机容量门槛仍按原任务验收。[GitHub Actions 记录](https://github.com/bingocatlion/agent-task/actions/runs/47980610222)

## Runner 控制前置回执查询

2026-12-08（北京时间）。使用 `control_request_id` 取消、释放或重试时，Hub 先查询原控制回执，再决定是否进入执行器。MongoDB 驱动回归分别模拟首次控制请求和已保存的取消回执。旧查询在两种情况下均发出 `commitTransaction`，该命令失败时两种调用均返回事务无法确认。现使用只读快照，同时校验当前 Owner 和项目授权。有回执的请求返回首次结果，异参仍拒绝。未找到回执返回可继续执行的查询结果，新的状态、回执和事件仍走原写事务。

MongoDB 8.0.32 同机三成员 TLS 真库确认，首次查询没有回执时，注入的提交故障由实际取消事务消费。失败写入返回 `COMMIT_UNKNOWN`，未新增事件。按同键重试后，原取消、释放和重试回执均可从独立连接返回，后续尝试仍待审核。主节点故障转移后，真实 Runner 的成功、丢失应答、失败、取消、撤权、创建前封存和自动派发七项均通过。另有七项 HTTP 存储合同通过，报告核对 BSON 030 和三成员拓扑。

PostgreSQL 16.15 TLS 真库使用两个连接池。旧查询在另一连接持有项目写锁时，已有回执和首次请求均超时。移除查询对项目写锁的依赖，仍在读取时锁定凭证和项目授权，并用数据库时钟核对凭证过期。已提交回执和无回执两种查询均在对端持锁期间返回。

提交 `2020100e` 的 GitHub 平台作业已全部通过。下载并按源提交和运行 ID 核验同一运行的六份存储报告，42 项通过、0 失败、0 跳过。提交 `732c6d1d` 的 Windows 托管作业完成 NSIS 构建、实际安装及桌面与内置 Hub 核验。两份证据对应各自构建，继续按 8.6 收集其他部署场景。[托管平台验收](https://github.com/bingocatlion/agent-task/actions/runs/47982157406) · [Windows 安装验收](https://github.com/bingocatlion/agent-task/actions/runs/47983059407)

## PostgreSQL 连接池与容量证据复验

2026-12-08（北京时间）。基线为 `0d96e533` 等效构建，Hub SHA-256 为 `4b805e43ef3def1b90b6fd339e912be0b5c21798d305881a65b05e4e58c404c3`。PostgreSQL 16.15、SQL 058、TLS `verify-full`，同机双 Hub 均使用低权限数据库角色，同步提交开启。每轮 20 个 Agent、10,000 项任务、1,280 笔原混合写入。直连和加延迟分别按 16、4、4、16 条连接执行。加延迟仅在 Hub B 的数据库环回链路各方向加入 2 ms，生产配置与阈值不变。

| 链路 | 每个 Hub 的连接上限 | 混合写入 p95 两轮（ms） | 看板首屏 p95 两轮（ms） |
| --- | ---: | ---: | ---: |
| 直连 | 16 | 44.1 / 42.5 | 80 / 94 |
| 直连 | 4 | 52.2 / 52.7 | 82 / 85 |
| Hub B 加延迟 | 16 | 176.1 / 176.3 | 80 / 82 |
| Hub B 加延迟 | 4 | 273.2 / 285.0 | 80 / 96 |

八轮均成功处理全部 1,280 笔请求。4 连接在两种链路下均比 16 连接慢，保留现行 16 连接的容量夹具配置。加延迟时两种配置均超出 50 ms 门槛。第二台授权机器的 SSH 仍拒绝连接。

容量夹具现在在写入及看板计时结束后，通过第二个 Hub 分页读取提交后的项目事件，对全部 320 个测量任务核对同一 Agent 的领单、检查点与送审各发生一次且顺序正确。报告新增 `write_effects` 字段。负向演练仅在临时夹具中以成功心跳代替检查点请求。旧门禁仍以 1,280 笔 HTTP 成功、41.7 ms 写入 p95 和 81 ms 首屏退出 0，实际检查点事件为 0。新门禁在真实项目历史缺少检查点时退出 1。

加强后的正常负载在 SQLite 和 PostgreSQL 上均通过 50 ms 写入与 500 ms 首屏门槛，写入 p95 分别为 20.6 和 44.4 ms，首屏分别为 96 和 94 ms。MongoDB 8.0.32 同机三成员 TLS 强制切主后也完成 1,280 笔写入及 320 个任务的事件核对。写入 p95 为 111.2 ms，门禁继续报未达标。三个报告均核对了 320 条领单、320 条检查点和 320 条送审事件。JavaScript 语法、24 个 E2E 单元测试及六项 OpenSpec 严格校验通过。

## PostgreSQL 规则读取与项目锁容量对照

2026-12-08（北京时间）。普通 Agent 的心跳提交后会读取规则。PostgreSQL 的原规则读取先锁定凭证和授权，再取得项目共享行锁，使用单独语句读取数据库时钟。比较两种候选方案。第一版通过可重复读快照避开项目共享行锁，真实连接下驱动操作从 12 次降至 8 次。项目写事务期间能读取原已提交变量，提交后读到新版。第二版保留原共享锁，将项目游标和锁后时钟合到一个查询，驱动操作为 11 次。真实两连接回归确认请求等待项目锁期间凭证到期时返回 `UNAUTHORIZED`，原 task 和 grant 栅栏继续通过。

基线来自 `44137376` 等效源码。PostgreSQL 16.15、SQL 058、TLS `verify-full`，同步提交开启、同机双 Hub 各 16 条连接、低权限运行角色。直连和加延迟均按基线、候选、候选、基线运行。加延迟仅对 Hub B 的数据库回环链路两个方向各加 2 ms。十六轮均完成 20 个 Agent 的 1,280 笔混合写入及 320 个任务的已提交事件核对。下表每格为两轮数据，单位毫秒。

| 链路与版本 | 混合写入 p95 | 心跳 p95 | 看板首屏 p95 |
| --- | ---: | ---: | ---: |
| 加延迟，第一版基线 | 177.3 / 176.5 | 185.3 / 185.0 | 81 / 81 |
| 加延迟，移除项目共享锁 | 176.8 / 179.6 | 71.2 / 71.8 | 84 / 86 |
| 直连，第一版基线 | 40.8 / 42.6 | 41.5 / 41.8 | 85 / 95 |
| 直连，移除项目共享锁 | 58.8 / 61.4 | 5.0 / 5.0 | 85 / 81 |
| 加延迟，第二版基线 | 171.5 / 176.9 | 186.1 / 183.6 | 95 / 85 |
| 加延迟，项目锁和时钟合并 | 176.7 / 176.9 | 184.1 / 186.1 | 95 / 84 |
| 直连，第二版基线 | 41.6 / 42.7 | 41.4 / 41.2 | 98 / 83 |
| 直连，项目锁和时钟合并 | 41.5 / 42.1 | 41.8 / 42.3 | 94 / 81 |

移除共享锁的版本缩短了心跳尾延迟，但两轮直连混合写入超过 50 ms，因此撤回。保留锁和时钟合并以减少一次数据库往返，直连两轮仍通过。加延迟的混合写入 p95 未得到稳定改善，真实跨主机容量门槛继续由 5.5 跟踪。

构建 SHA-256 为基线 `a8b13ce4bed21fc08317ea5860908c9cf212f8597003d1bf7b21b9ec37db7d1b`、移除共享锁候选 `8526fb28c9136b493e92030b6f213736e081a9c55d2fff0e2c825752f7a08ae8`、锁和时钟合并候选 `b51a0a614b737b210fb9e1abc764a142a4b2f93be3e658e45dfde13366e4a1b7`。

保留版本通过 PostgreSQL TLS 存储包竞态套件、Go 全模块测试、构建、vet、变更行 lint 和六项 OpenSpec 严格校验。上一提交 `44137376` 的平台作业全部通过，下载六份存储报告，按同一提交和运行 ID 复核 42 项通过、0 失败、0 跳过。[GitHub Actions 验收](https://github.com/bingocatlion/agent-task/actions/runs/47985504055)

## MongoDB 请求鉴权与规则读取快照对照

2026-12-08（北京时间）。传输鉴权和规则渲染改用驱动的事务外只读快照会话。在主节点首次读取时确定多数派已提交时间点，后续凭证、身份、授权与规则读取使用相同的 `atClusterTime`。读完直接结束会话，业务写入仍沿用多数派事务。驱动回归核对同一时间点和命令序列。原版本的读请求在模拟提交失败时返回错误，新版本按同一快照完成读取。既有通道、精确任务权限、来源仓库、分支授权、规则覆盖及部分读取失败用例继续有效。[MongoDB 快照读说明](https://www.mongodb.com/docs/manual/reference/read-concern-snapshot/)

基线使用 `93aac2fc` 等效源码。每轮 MongoDB 8.0.32、BSON 030、同机三成员 TLS、两个 Hub、刷盘间隔 5 ms，保持多数派日志确认。实际终止主节点并重选后，20 个 Agent 对 10,000 项任务完成 1,280 笔混合写入。四轮顺序为基线、候选、候选、基线。两侧看板均通过 500 ms 门槛，按任务核对 320 条领单、320 条检查点和 320 条送审事件。

| 样本 | 混合写入 p95（ms） | 心跳 p95（ms） | 写入阶段（ms） | 主节点事务提交计数增量 | 写冲突增量 | 两侧看板 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline-a | 110.6 | 68.8 | 4356 | 4200 | 1064 | 163 / 181 |
| candidate-a | 106.1 | 33.4 | 3359 | 2583 | 1325 | 143 / 130 |
| candidate-b | 105.3 | 33.4 | 3318 | 2580 | 1355 | 146 / 146 |
| baseline-b | 113 | 64.7 | 4339 | 4203 | 1001 | 174 / 196 |

四轮混合写入均超过 50 ms，此结果限同机故障域。基线构建 SHA-256 为 `83fef42f6759554b7c42add9633afc04d230d741c61679b1ec638c0c6bb00e73`，候选为 `3a90cdad170d0f119ac8e338347f93d29f32522c10c03285545fecd99c546ffd`。

三成员 TLS 真库通过存储包回执测试和实际切主后的 7 项存储合同。鉴权用例在凭证读取后由另一客户端以多数派确认将项目授权从 `write` 降为 `read`。同一次请求按已固定的时间点读到 `write`，随后独立请求读到 `read`。Go 全模块测试、构建、vet、MongoDB 存储包竞态测试、带真实库标签的变更行 lint 和六项 OpenSpec 严格校验均通过。

## MongoDB 检查点批量写入与事务回滚

2026-12-08（北京时间）。MongoDB 8.0 的检查点保存把五项写入从原有四条数据库命令合并为一次有序的 `bulkWrite`，提交不可变版本、任务和续租、Agent 活动、项目游标及事件。稳定请求回执仍在同一多数派事务内写入。批次必须匹配三条更新和两条插入，缺失写入或事件冲突会使事务回滚。旧版本继续走原写入路径，切主后遇到不支持的命令会先撤销当前事务再重试。[MongoDB 8.0 bulkWrite](https://www.mongodb.com/docs/v8.0/reference/command/bulkwrite/)

一组同机对照使用 MongoDB 8.0.32、BSON 030、三成员 TLS、两个 Hub 和 5 ms 日志间隔。两次实际终止主节点并完成重选后，20 个 Agent 对 10,000 项任务各完成 1,280 笔混合写入。两次分别核对 320 条领单、320 条检查点和 320 条送审事件。

| 样本 | 检查点 p50 / p95（ms） | 混合写入 p95（ms） | 写入阶段（ms） | 写冲突 | 看板 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 | 51.3 / 123.1 | 116.2 | 3596 | 1590 | 176 / 146 |
| 候选 | 45.4 / 119.8 | 114.0 | 3498 | 1553 | 157 / 146 |

两次混合写入均高于 50 ms 门槛。此对照用于查看命令合并的实际影响，跨主机门禁仍待通过。构建 SHA-256 为基线 `8807a65fdc5944cdcfad36d405e4ecdbf42ec73fbccf61d9e05726e4bc30275c`、候选 `4d2625b5a866fdc74527fcd4aba2ded59a725b54e17ab51dc6db86bd00a25fa7`。

三成员 TLS 真库注入下一条事件键冲突后，对端看到任务和项目游标仍是原值，且检查点历史为空。移除冲突后以原请求保存第 1 版，并从另一连接取回同一回执。追加事件只有一条。存储包回执套件和切主后的 7 项合同均通过。Go 全模块测试、构建、vet、MongoDB 存储包竞态测试、真实库标签变更行 lint 及六项 OpenSpec 严格校验均通过。

## MongoDB 领单租约事件与回执合批

2026-12-08（北京时间）。MongoDB 8.0 对带请求 ID 的成功领单使用一条有序 `bulkWrite`。同一多数派事务内更新任务租约和项目游标，并插入事件与加密回执。空结果仍保存原请求回执。主节点不支持跨集合合批时，撤销当前事务并沿用原路径。[MongoDB 8.0 bulkWrite](https://www.mongodb.com/docs/v8.0/reference/command/bulkwrite/)

以 `ba9cb47f` 的构建做基线，按基线、候选、候选、基线执行。各轮重新创建 MongoDB 8.0.32 同机三成员 TLS 副本集，使用两个 Hub 和 5 ms 日志间隔，保持多数派日志确认。实际终止主节点并完成重选后，20 个 Agent 对一万项任务各完成 1,280 笔混合写入。按任务核对 320 条领单、320 条检查点和 320 条送审事件。四轮的全部看板首屏均小于 500 ms。

| 样本 | 领单 p95（ms） | 混合写入 p95（ms） | 两个 Hub 写入 p95（ms） | 写冲突 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 191.0 | 175.7 | 181.2 / 172.5 | 2118 |
| 候选 A | 177.2 | 152.0 | 155.4 / 148.4 | 1751 |
| 候选 B | 133.1 | 106.7 | 104.8 / 110.9 | 1264 |
| 基线 B | 144.0 | 116.0 | 120.0 / 113.9 | 1400 |

两组候选的混合写入 p95 均低于各自的基线，但仍高于 100 ms。上述结果只覆盖同机拓扑。Hub SHA-256 基线为 `f59eedcfa9c96b53a344bc58909e0aeb6c71bdde588abd1cea0b586ad12ac6dd`，候选为 `2d913058b9dfe306f97743cb8818db133df7eceef84f711fa6ed2afc21c48174`。

真库在批次最后一项注入回执唯一索引冲突，对端确认租约、项目游标和事件均未写入。解除冲突后按原请求重试，另一 Hub 取回同一租约，且只有一条领单事件。回执故障套件和实际切主后的 7 项存储合同全部通过。Go 全模块测试、构建、vet、MongoDB 存储包竞态测试、带真库标签的变更行 lint 与六项 OpenSpec 严格校验通过。

## 跨存储 Runner 取消认领复验

2026-12-08（北京时间）。SQLite 从 SQL 021 升级、PostgreSQL 16.15 TLS、ScyllaDB 2025.1.17 三成员 TLS RF3，以及 MongoDB 8.0.32 三成员 TLS 均覆盖认领已持久化、提交应答丢失且原请求取消。前三个后端在修复前均复现另一连接无法立即接手。

Hub 使用独立的 2 秒预算释放本次调用生成的认领凭证。释放只匹配原派发与原凭证，原请求仍返回 `COMMIT_UNKNOWN`。四库的对端均可在租约到期前领回同一条工作。出站套件继续覆盖接手后迟到释放的隔离，租约与容量门槛沿用原值。

Mantis Go 全量测试、构建、vet，三个独立存储包的竞态检查、带真库标签的变更行 lint 与六项 OpenSpec 严格校验通过。MongoDB 实际切主后的七项存储合同全部通过，零失败、零跳过。MongoDB Hub SHA-256 为 `32c196a7a0c68a0f5059a59fb3b255bce00e1b148272cd257e5a9cf722b70aa6`。

## PostgreSQL Runner 回读期间取消

2026-12-08（北京时间）。PostgreSQL 16.15，TLS 主机名校验，两个独立 Hub 连接池。Driver 确认认领提交后丢弃应答，另一连接持有 Agent 凭证行锁。通过 `pg_stat_activity` 观察原请求已在等待凭证回读后再取消。旧版本返回 `COMMIT_UNKNOWN`，同伴直到出站租约到期前均无法取回这项工作。

取消检查移到回读未成功之后，同时覆盖进入回读前已经取消的请求。清理沿用独立的 2 秒预算及原凭证条件。原调用仍返回 `COMMIT_UNKNOWN` 且不携带可执行的认领信息。双 Hub 的真库 Runner 出站竞态套件通过，新增子用例耗时 0.02 秒，另一连接在未修改租约时钟的情况下接手同一派发。此证据覆盖 PostgreSQL 的锁等待路径。

## SQLite 与 MongoDB Runner 快照回读取消

2026-12-08（北京时间）。SQLite 以 SQL 021 升级夹具从真实驱动边界中断已打开的只读事务。MongoDB 8.0.32 以三成员 TLS 副本集注入提交成功但回执携带写关注错误，并在首条 `snapshot` 查询发出时取消请求。两种旧实现均返回 `COMMIT_UNKNOWN`，对端无法当即接手。

两个后端在尝试回读后检查取消，使用独立的 2 秒清理预算和原认领凭证。原调用仍返回 `COMMIT_UNKNOWN` 且不给出可执行认领，对端直接领回同一派发。SQLite 真库竞态测试通过，原时钟保持不动。MongoDB 保留已提交认领快照回读、拒绝的提交、已提交释放、迟到释放和终态对账的场景。

MongoDB 回执对账套件通过，新增子用例耗时 0.12 秒。实际结束主节点并重选后，独立 Hub 的 7 项存储合同通过，零失败、零跳过，报告验证器核对 BSON 030 和三成员 TLS 拓扑。Hub SHA-256 为 `57c310ada57e2bccbfdae22a76da0df59fe322cea61a22744ca667bc93918266`。Go 全模块测试、构建、vet、MongoDB 存储竞态检查、变更行 lint 和六项 OpenSpec 严格校验通过。

## ScyllaDB Runner 快照回读取消

2026-12-08（北京时间）。ScyllaDB 2025.1.17、三成员 TLS、RF3、两个独立 CQL 会话。同一租户先持久化认领，另一会话推进租户提交头，再让原 CAS 返回不确定结果。测试在针对新租户头的对账读取得真实头记录后取消原请求。

原请求仍返回 `COMMIT_UNKNOWN`，无可执行凭证。另一会话不推进租约时钟即可接手原派发。新增子用例耗时 0.11 秒，所属 Runner 出站合同同时通过迟到凭证拒绝、有效接手及仅一次进入待审。此路径已有生产实现，本次增加长期回归覆盖。四个后端现均有回读开始之后取消的真库证据。

同一工作区使用 `--native-contracts '^TestLiveScyllaTenant(Reconciles|KnowledgeReconciliation)'` 扩大复验，23 项原生真库合同全部通过。覆盖 Agent 凭证与注册、租约过期、图谱、知识保留、OpenSpec、发布保护、规则、Runner 命令与结果。Go 全量模块测试、构建、vet、真库标签的变更 lint 和六项 OpenSpec 严格校验通过。

## Windows 安装回执复核

2026-12-08（北京时间）。下载并核对托管报告中的源提交 `0f284b659a409161da3f8f88cefbb060a9848898` 与运行 ID `47999140670`。空库初始化至 SQL 060，旧库从 SQL 009 升级至 SQL 060，保留九条旧账本行与两条任务。真实安装的 WebView 进入已迁移项目并加载内置资源。匿名访问被拒绝，原 Owner 凭证和重启后的数据仍有效，迁移校验和篡改被拒绝。安装包 SHA-256 为 `a37df18068e2ceb8ba51ebf430cb3e19b1c578ecdf04ec3945c6e3fd01e5ebae`。[托管安装报告](https://github.com/bingocatlion/agent-task/actions/runs/47999140670)

## MongoDB 交接与回执合批对照

2026-12-08（北京时间）。候选复用 MongoDB 8.0 的跨集合 `bulkWrite`，把带键交接的任务写入、项目游标、事件、可选检查点和首次响应放进一条有序命令，继续使用原多数派事务。标准容量夹具的交接不带检查点，该路径的提交前写命令由三条减少到一条。带检查点路径以驱动级测试核对命令中的任务、游标、事件、检查点和原回执使用同一事务。

按基线、候选、候选、基线顺序，每轮新建 MongoDB 8.0.32 同机三成员 TLS 副本集，运行两个 Hub，保持 5 ms 刷盘间隔和多数派日志确认。每轮实际终止主节点并完成重选，再运行一万任务、20 Agent 和 1,280 笔混合写入。四轮所有写入均成功，并按 320 项任务核对各 320 条领单、检查点和交接事件。

| 样本 | 混合写入 p95（ms） | 交接 p95（ms） | 双 Hub 写入 p95（ms） | 双看板 p95（ms） | 写冲突 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 104.0 | 114.5 | 100.4 / 106.9 | 145 / 147 | 1247 |
| 候选 A | 105.6 | 119.9 | 102.8 / 110.0 | 146 / 131 | 1243 |
| 候选 B | 113.7 | 113.2 | 117.7 / 110.2 | 146 / 130 | 1351 |
| 基线 B | 114.9 | 115.7 | 116.9 / 111.6 | 146 / 131 | 1404 |

两组变化方向不同，两个候选的混合写入与各 Hub 写入均未通过 100 ms 门槛。首屏均小于 500 ms。保留现行交接实现，容量和跨主机验收继续跟踪。Hub SHA-256 基线为 `3c96456bc96669f853fff88a1c1ee6876036dfb97b7b2263aa53d0635357dfdd`，候选为 `d383bfe3eb552c62a04e226e0793f74384d2b2fe2ef32bbb9686fde7c0a5767e`。

## MongoDB 写冲突退避调优

2026-12-08（北京时间）。将可重试写冲突的随机退避由 1 ms 起步、16 ms 封顶调整为 4 ms 起步、32 ms 封顶。仍在每个档位的一半至完整时长之间取样，沿用请求取消、整体事务期限及未知提交的原对账逻辑。

按基线 A、候选 A、候选 B、基线 B 顺序，每轮新建 MongoDB 8.0.32 三成员 TLS 副本集，使用 5 ms 刷盘间隔和多数派日志确认。每次实际终止主节点并完成重选，随后两个 Hub 各承载十个 Agent，总共完成 1,280 笔混合写入。四轮均对 320 项任务核对各 320 条领单、检查点和交接事件。

| 样本 | 混合写入 p50 / p95（ms） | 双 Hub 写入 p95（ms） | 写入阶段耗时（ms） | 写冲突 | 双看板 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 31.9 / 109.1 | 98.9 / 111.9 | 3383 | 1265 | 146 / 145 |
| 候选 A | 31.9 / 102.0 | 101.7 / 105.9 | 3290 | 863 | 144 / 146 |
| 候选 B | 31.7 / 107.8 | 106.3 / 108.8 | 3362 | 900 | 145 / 129 |
| 基线 B | 32.8 / 107.4 | 107.4 / 106.9 | 3535 | 1335 | 134 / 145 |

两组候选的写冲突分别下降 31.8% 和 32.6%，写入阶段分别缩短 2.7% 和 4.9%。混合写入 p95 一组下降 7.1 ms，一组上升 0.4 ms。保留降低写冲突的配置，两轮仍高于 100 ms。上述证据仅覆盖同机拓扑。Hub SHA-256 基线为 `3c96456bc96669f853fff88a1c1ee6876036dfb97b7b2263aa53d0635357dfdd`，候选为 `120a6e50618c5f2893b006904fe23f7e8cae919f917a54aefafa2a43509c5cb2`。

同一候选通过 MongoDB 真库回执对账套件和实际切主后的 7 项 HTTP 存储合同，零失败、零跳过。报告验证器核对 BSON 030、三成员 TLS 和候选 SHA-256。Mantis Go 全量测试、构建、vet、带真库标签的变更 lint 及六项 OpenSpec 严格校验通过。

## MongoDB 冲突回执快照容量对照

2026-12-08（北京时间）。写事务因竞争中止后，首次回执查找复用事务外的多数派已提交快照。驱动级回归核对凭证、身份、授权、项目和回执共享同一个 `atClusterTime`，查找不发提交或中止事务命令。实际写入、提交应答丢失后的独立对账、冻结后的重放和请求预算沿用各自的现有入口。

按基线 A、候选 A、候选 B、基线 B 执行四轮。每轮新建 MongoDB 8.0.32 同机三成员 TLS 副本集，保留 5 ms 刷盘间隔和多数派日志确认。实际终止主节点并重选后，以两个 Hub、20 个 Agent 和一万任务跑混合负载。四轮均完成 1,280 笔写入，核对 320 项任务的领单、检查点及交接事件均恰好一次。

| 样本 | 混合写入 p95（ms） | 双 Hub 写入 p95（ms） | 中止事务 | 写冲突 | 双看板 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 103.8 | 103.8 / 101.9 | 1185 | 873 | 152 / 146 |
| 候选 A | 100.1 | 102.9 / 97.7 | 1002 | 1002 | 145 / 146 |
| 候选 B | 97.8 | 100.5 / 95.0 | 995 | 995 | 144 / 130 |
| 基线 B | 106.8 | 104.7 / 113.1 | 1225 | 910 | 146 / 146 |

混合写入 p95 两组均下降，中止事务分别减少 183 和 230 次，写冲突两组均增加。第二轮候选总体低于 100 ms，其中一个 Hub 仍为 100.5 ms。容量门槛要求总体及两个 Hub 各自低于 100 ms，两轮均未通过。上述证据覆盖同机拓扑。Hub SHA-256 基线为 `120a6e50618c5f2893b006904fe23f7e8cae919f917a54aefafa2a43509c5cb2`，候选为 `58bdb5ed5eedfcb491877da45d8bc4b3402a6ff0324961d692f8a1db3fab7555`。

同一候选的真库回执对账套件通过，覆盖持锁重放、已撤权凭证、异参冲突及冻结重放。实际切主后 7 项 HTTP 存储合同通过，零失败、零跳过。报告验证器核对 BSON 030、TLS 拓扑和候选 SHA-256。Mantis Go 全量测试、构建、vet、真库标签下的变更 lint 及六项 OpenSpec 严格校验通过。

## MongoDB 同机容量达标与详情快照对照

2026-12-08（北京时间）。以发布提交 `9c52a4137d55745c893cf925e6b0a5c5817d2e66` 的 Hub 构建为基线。候选将普通任务详情读取改为同一事务外已提交快照，继续读取当前凭证、项目授予、任务和依赖。驱动回归测得七次读操作共享同一 `atClusterTime`，由八条命令降至七条，且同一任务限定权限仍适用。

顺序为基线 A、候选 A、候选 B、基线 B。每次新建 MongoDB 8.0.32、BSON 030 同机三成员 TLS 副本集，保留 5 ms 刷盘间隔和多数派日志确认。实际终止原主节点并完成重选后，用两个 Hub、20 个 Agent 和一万任务执行标准混合容量夹具。四轮均完成 1,280 笔写入，并核对 320 项任务各有一条领单、检查点和交接事件。

| 样本 | 混合 p50 / p95（ms） | 双 Hub 写入 p95（ms） | 写入阶段耗时（ms） | 提交事务 | 写冲突 | 双看板 p95（ms） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 基线 A | 34.3 / 98.9 | 99.2 / 98.4 | 3259 | 2580 | 1056 | 153 / 149 |
| 候选 A | 18.7 / 113.2 | 113.2 / 111.5 | 2505 | 1300 | 1168 | 146 / 145 |
| 候选 B | 20.0 / 120.5 | 119.6 / 121.6 | 2730 | 1300 | 1271 | 146 / 145 |
| 基线 B | 33.2 / 99.8 | 94.8 / 99.9 | 3284 | 2580 | 956 | 145 / 146 |

已发布版本两轮均通过总体及各 Hub 写入 p95 小于 100 ms、首屏 p95 小于 500 ms 的整套夹具。候选两轮均减少 1,280 次事务提交，但增加写冲突和尾延迟，实验实现已撤回。当前同机结果距门槛不到 2 ms，跨物理主机的故障域和容量验收继续开放。Hub SHA-256 基线为 `58bdb5ed5eedfcb491877da45d8bc4b3402a6ff0324961d692f8a1db3fab7555`，候选为 `0718cf8b11d0fca5ecffae29e8f7eadf81eebc8aa8633102a8a7f9e1e3c84e46`。

## ScyllaDB 双 Hub 热点容量门禁

2026-12-08（北京时间）。HTTP 热点夹具在同一报告记录总体和两个 Hub 各自的确认数及 p95。容量验证器要求 20 个 Agent 发出 80 笔建单、每个 Hub 确认 40 笔、80 笔均可跨 Hub 取回原回执，以及三成员 CAS 计数。总体和两个 Hub 的 p95 均须小于现有 100 ms 门槛。回归证明总体达标但单 Hub 为 100 ms 时仍拒绝容量报告，同时该报告的七项基础合同可单独核验。

ScyllaDB 2025.1.17、CQL 004、同机三机架 TLS 和 RF3。双 Hub 的七项基础合同通过。80 笔热点建单全部确认与持久化，并由另一 Hub 取回原回执。总体 p95 为 716.0 ms，两个 Hub 分别为 745.04 和 511.25 ms。三成员合计报告 3,628 次协调器 CAS 操作，其中 307 次读、3,321 次写。容量运行因此以失败状态退出。相同报告通过基础合同验证器，容量验证器按实测拒绝。Hub SHA-256 为 `c9f7407ea3bf162108df583a8dd4b39804fc3151ac8aebd0ec04eb678dcfd942`。

复现使用 `MANTIS_SCYLLADB_HTTP_HOTSPOT=1 MANTIS_CONTRACT_REPORT=/path/to/hotspot.json bash e2e/mantis/scylladb-team-atomicity.sh --storage-contract`，核验使用 `bash scripts/verify-mantis-storage-contract.sh scylladb-capacity /path/to/hotspot.json`。本轮 Python 12 项验证器测试、Shell 与 Node 语法检查及六项 OpenSpec 严格校验通过。

同一提交另以 `MANTIS_SCYLLADB_TEST_HOTSPOT=admission bash e2e/mantis/scylladb-team-atomicity.sh` 跑原生 CQL 诊断。每轮 80 笔均获确认、持久化，并核对原回执和唯一项目事件。共享队列的两轮提交头及保护 CAS 冲突均为零；独立队列模拟两个进程分别竞争。

| 样本 | 原生写入 p95（ms） | 提交头 CAS / 冲突 | 保护 CAS / 冲突 | 节点插入尝试 | 可回收候选 | 水位 UTC |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 共享 A | 115.51 | 22 / 0 | 66 / 0 | 1992 | 1693 | 06:54:33.061 |
| 独立 A | 249.99 | 25 / 5 | 94 / 13 | 2374 | 1926 | 06:54:44.516 |
| 独立 B | 257.80 | 25 / 5 | 81 / 5 | 2259 | 1898 | 06:54:53.363 |
| 共享 B | 116.95 | 21 / 0 | 63 / 0 | 1986 | 1687 | 06:55:02.433 |

各轮可达节点均为 827。独立队列的条件节点批次分别有 13 次、6 次被拒。原生诊断与真实双 Hub HTTP 容量分开记录，跨物理主机拓扑和写入容量继续验收。

## 新地址双机接力实测

2026-12-08（北京时间）。第二台 Apple Silicon Mac 更换地址后，原地址仍拒绝 22 端口，新地址可建立 SSH 会话。以发布提交 `0d263cfdd9bea52a2c3d960613e306ad1c5ef1a4` 构建，从两个不同硬件标识的 Mac 运行相同 SHA-256 的 Mantis Hub CLI，远端 stdio 通过仅绑定回环的 SSH 转发连接本地 Hub。

两台 Agent 并发领取不同任务。A 掉线后，B 在 20.427 秒取得原任务；试验租约 20 秒、回收扫描 1 秒、心跳 5 秒。旧租约写入返回 HTTP 409 `LEASE_LOST`。B 以修订 2 送审，独立 Owner 批准，真实 CLI 只把 `tasks.md` 的 1.1 勾选。测试同时核对固定规则版本、两次共享记忆修订，以及五类备份文件在远端按哈希恢复，保留冲突的原文件。Hub SHA-256 为 `6b49b36375734328330b196d177231301829fb0295b4b0d3ab936b4fea152350`。

同一构建运行 1:120 实际时钟缩时。默认租约的等效回收耗时为 15.138 秒，低于 31 分钟对应的 15.5 秒；stdio 在 60.127 秒内观察到 12 次续租，任务保持进行中。实际等待使用缩时窗口。

## 新地址双机接力和默认租约复验

2026-12-10（北京时间）。第二台 Apple Silicon Mac 更新局域网地址后，复用原有且已授权的 SSH 控制连接。两端硬件指纹不同，运行同一发布源码 `8b8ecae2` 构建的 Mantis Hub CLI，SHA-256 为 `98d6535129c802aaca13ef27b2d9a4244e2342a92432af9c1bad73a78e5242db`。远端 stdio 通过仅监听回环的临时 SSH 转发访问 SQLite SQL 060 Hub。

两台 Agent 并发领取不同任务。A 掉线后，B 在 20.085 秒接手原任务，使用 20 秒测试租约、1 秒回收扫描和 5 秒心跳。A 用旧租约写入收到 HTTP 409 `LEASE_LOST`。B 提交修订 2，Owner 审批通过，CLI 只勾选 `tasks.md` 的 1.1。同期核对固定规则版本、两次共享记忆修订、五类备份文件的哈希及原文件冲突保留。

默认租约的 1:120 缩时单机复验在 15.148 秒回收任务，低于 31 分钟对应的 15.5 秒。stdio 在 60.325 秒内续租 12 次，任务保持进行中。双机功能验收与租约缩时复验分别运行，数据库容量验收沿用 ECS 环境。

双机功能和缩时原始记录的 SHA-256 分别为 `57685237a87e45cdc00324c3bae29c0e97a5afabb85ffce642a701f47c33e7ce` 和 `d94c075bfd49344c0142f04e5098b24b2dd7e8a908b40ca45effa27ab7f140b6`。复现入口为 `e2e/mantis/hub-collaboration.mjs` 和 `e2e/mantis/hub-lease-timing.mjs`。

## 新地址 PostgreSQL 跨机容量

2026-12-08（北京时间）。同一源提交的两个 Hub 位于不同 Apple Silicon Mac，远端 Hub 通过局域网直连 PostgreSQL 16.15、SQL 058。数据库观察到远端 TLS 1.3 会话，两端使用 `verify-full`，业务角色 `mantis_runtime`、启动审计模式、同步提交和每端 16 条连接。首屏浏览器通过 SSH 转发访问远端 Hub，数据库流量使用直接 TLS。

20 个 Agent 对同项目一万项任务执行 1,280 笔混合写入，全部成功，并按 320 项任务核对各 320 条领单、检查点与交接事件。总体写入 p95 为 453.2 ms，本地和远端 Hub 分别为 139.6 和 495.8 ms；首屏分别为 95 和 1,062 ms。夹具以容量超限退出，100 ms 写入与 500 ms 首屏门槛继续验收。Hub SHA-256 为 `438c04b01228433747aee5a7ee42bdb8826b97251027bcd79c0d89ebdbd8b00a`。

## ScyllaDB 建单初始预读并行对照

2026-12-08（北京时间）。候选在新建单批次并行发出两条 quorum 读取，取得提交头和保护记录提示。提示仍通过保护修订 CAS 及后续串行头读取确认。竞态测试先复现原有串行顺序在保护记录尚未开始读取时等待超时。候选通过并行顺序和旧保护快照遇到新冻结的回归，对端冻结后不会取得写入暂存保护。

在同一组 ScyllaDB 2025.1.17、CQL 004、三成员 TLS、RF3 环境中，基线 A、候选 A、候选 B、基线 B 分别使用独立 keyspace，两个 Hub 承受 20 Agent 的热点建单。四轮各完成 80 笔确认、持久化和跨 Hub 重放，逐项校验唯一任务与事件。每轮七项基础 HTTP 存储合同通过。

| 样本 | 总体 p95（ms） | 双 Hub p95（ms） | 协调器 CAS 读 / 写 |
| --- | ---: | ---: | ---: |
| 基线 A | 681.73 | 242.22 / 713.09 | 289 / 2895 |
| 候选 A | 599.30 | 169.26 / 599.84 | 292 / 2744 |
| 候选 B | 558.53 | 595.33 / 161.41 | 285 / 3093 |
| 基线 B | 546.84 | 602.68 / 171.03 | 288 / 3066 |

两组总体尾延迟变化方向不同，四组均未达到 100 ms 的双 Hub 容量门槛。生产保留现有预读。基线 Hub SHA-256 为 `c477c0c1d9481c0ede5a51b334f3dd5356e1140df150a36b7af88834e1e3188b`，候选为 `158bf5536c6409b5a9ded09e9ed3c42a0fa2a1f5ac01e19851618a8fcffa0433`。复现入口为 `bash e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY`。

## PostgreSQL 跨机写入与首屏分段

2026-12-08（北京时间）。两台 Apple Silicon Mac 使用同一已发布 Hub 构建；PostgreSQL 16.15、SQL 058、低权限业务角色，同步提交，远端数据库连接为局域网 TLS 1.3，浏览器经 SSH 本地转发访问远端 Hub。更新容量夹具，记录每台 Hub 的各写入类型分位数，以及登录至首屏期间 API 请求的首字节、下载和解码字节数。门槛沿用各 Hub 和总体写入 p95 小于 100 ms、首屏小于 500 ms。

20 Agent、10,000 项任务、1,280 笔写入全部成功。每台 Hub 完成各 160 笔领单、心跳、检查点和交接，并核对 320 项任务的三类原始事件。总体写入 p95 为 588.3 ms。本地与远端分别如下：

| 项目 | 本地（ms） | 远端（ms） |
| --- | ---: | ---: |
| 综合写入 p95 | 129.4 | 740.1 |
| 领单 p95 | 87.2 | 624.1 |
| 心跳 p95 | 118.4 | 918.4 |
| 保存检查点 p95 | 153.8 | 789.5 |
| 交接 p95 | 239.7 | 297.3 |
| 看板首屏 p95 | 98 | 1228 |

五次首屏中的快照均为 2,930,751 解码字节。本地首字节 19–21 ms，响应下载 1 ms。远端首字节 409–685 ms，下载 148–236 ms。首字节包含浏览器转发、Hub 处理及数据库查询，单独的浏览器测量无法再分解这些阶段。开测前的独立 ICMP 30 样本全部返回，往返最小、平均、最大值分别为 5.440、21.347、126.721 ms；它用于描述链路波动。Hub SHA-256 为 `438c04b01228433747aee5a7ee42bdb8826b97251027bcd79c0d89ebdbd8b00a`，与先前实测的发布构建相同。本轮通过写入、事件和浏览器功能断言，按容量断言退出为失败。Node 语法和六项 OpenSpec 严格校验通过。

## 跨机看板快照压缩复验

2026-12-08（北京时间）。项目看板快照成功响应按 HTTP `Accept-Encoding` 协商 gzip，沿用原 JSON 数据、授权检查和 `Cache-Control: no-store`，添加 `Vary: Accept-Encoding`。回归核对普通和通配符接受 gzip、显式禁用、无压缩客户端、非法权重以及普通错误响应。JSON 解码后保留相同的任务和事件游标。SSE 与其他入口沿用原路由。

两台独立 Apple Silicon Mac、直连 PostgreSQL 16.15 TLS 1.3、SQL 058、相同低权限角色和一万任务夹具。浏览器资源计时核对本地和远端各五个压缩快照，传输正文为 479,481 字节，解码后均为 2,930,751 字节，较先前未压缩响应减少 83.6%。远端下载 23–41 ms，先前基线为 148–236 ms。候选远端首字节耗时 405–531 ms；一次对照中的首屏 p95 由 1,228 ms 降至 1,178 ms，本地为 105 ms。两次运行的局域网状态可能有波动。

20 Agent 的 1,280 笔写入均通过，320 项任务各有一条领单、检查点和交接事件。总体写入 p95 495.5 ms，两个 Hub 141.7 / 562.1 ms。分页和全量搜索通过。首屏 500 ms 和写入 100 ms 门槛仍继续验收。候选 Hub SHA-256 为 `f8633fa7f3ec22372192b3c51090b155e2213e9b1e65f9f6a1f9b687ad2fe609`。

Mantis Go 全量测试、构建、vet、快照与 SSE 的定向竞态测试及变更 lint 通过。

## PostgreSQL 看板快照读取合批

2026-12-08（北京时间）。PostgreSQL 16.15 TLS 真库以驱动跟踪读取同一个项目快照。先复现原路径六次驱动操作，再验证候选四次，均含事务开始与提交。资格检查仍在查询任务前执行。游标、任务及依赖使用同一次可重复读事务，依赖顺序和满足状态保持一致。撤权凭证返回 `UNAUTHORIZED`，无任务或游标。

两台 Apple Silicon Mac 实际复跑 SQL 058 的局域网直连 TLS 容量夹具。20 个 Agent、10,000 项任务和 1,280 笔写入均成功，320 项任务的领单、检查点及交接事件逐项吻合。分页和全量搜索通过。远端看板五次快照首字节为 290–440 ms，上一 gzip 构建的五次为 405–531 ms。候选远端首屏 p95 为 795 ms，上一轮为 1,178 ms；候选本地首屏 p95 为 99 ms。网络时延在独立运行之间可能波动，驱动次数来自同一条件的定向回归。

候选整体写入 p95 498.9 ms，两个 Hub 分别为 171.7 / 546.3 ms。远端首屏和写入门槛仍待通过。候选 Hub SHA-256 为 `50d771d394d9cb3c167c8f3d5a95f57d805e12aa93da9c60e4b88ccb7e7f8762`。

PostgreSQL TLS 租约、交接及运行时回执竞态套件通过，包括对端持项目锁时保留已提交的任务、依赖和游标。Mantis Go 全量测试、构建、vet、真库标签的变更 lint 及六项 OpenSpec 严格校验通过。


## PostgreSQL 看板事务边界合批

本机 PostgreSQL 16.15 TLS 真库的驱动跟踪确认，项目看板快照由四次操作减到两批。第一批在可重复读事务中启动并核验凭证。通过后，第二批读取项目游标、有序任务及依赖，并提交事务。写者持有项目游标锁时，读者仍取得上一版已提交数据。撤权凭证返回 `UNAUTHORIZED`，无任务和游标。连接复用、事务清理和序列化错误重试沿用现有事务逻辑。

在同一台 Mac 上顺序运行基线 `9af7317d` 和候选构建。两轮均使用两个 Hub 进程、低权限 PostgreSQL 角色、`verify-full`、同步提交和一万项任务。20 个 Agent 的 1,280 笔写入全部成功，320 项任务的领单、检查点和交接事件逐项核对。分页与全量搜索均通过。基线和候选的看板首屏 p95 为 87 / 82 ms，首字节范围为 18–19 / 17–18 ms，混合写入 p95 为 45.8 / 45.6 ms。首屏各五个样本。本次同机数据用于核对功能及容量回归，跨机门槛继续验收。

候选二进制 SHA-256 为 `e5f45f1fa85dd5a2808fc5f2fd5374d63ad9a171d91bd5778f213b32fc8fbc83`。PostgreSQL 存储包的 TLS 集成和 Go 竞态检测通过。

## PostgreSQL Agent 会话读取合批

2026-12-08（北京时间）。PostgreSQL 16.15 TLS 真库与 Go 竞态检测复验 `ReportRuntimeIdentity`。原实现对写权限 Agent 发出 9 次驱动操作，只读 Agent 发出 8 次。候选均为 7 次，包含事务开始和提交。凭证、项目授权及数据库时钟检查通过后，在原事务中按顺序提交活动记录、旧式规则引用与适用的租约查询。定向用例核对规则版本、凭证活动，以及写权限 Agent 的实际任务、租约代次和截止时间。只读 Agent 仍无租约数据。同一套件继续通过真实撤权、凭证到期、授权锁及领单回执检查。

驱动跟踪来自单机 TLS 真库。第二台验收机器的地址更新后，需要重新测量远端看板首屏和热点写入。5.5 与 8.6 继续跟踪容量结果。

PostgreSQL TLS 租约、交接及回执竞态套件通过。Mantis Go 全量测试、构建、vet、真库标签的变更 lint 及六项 OpenSpec 严格校验通过。


## PostgreSQL 续租规则读取合批

2026-12-08（北京时间）。带规则提示的续租在租约提交后读取规则渲染输入。授权、到期时间、任务仓库与分支可见性检查通过后，旧式规则、项目变量、规则目录与覆盖合为一批。已选发布的规则文件和默认变量再合为一批。PostgreSQL 16.15 TLS 真库跟踪显示，空规则目录从 11 次驱动操作降为 8 次，两个已发布规则集从 15 次降为 9 次。操作数含事务开始与提交。复验保留发布版本、默认变量、覆盖顺序和标签规则。项目行锁等待后的凭证到期检查、撤权和领单回执用例通过。

同一台 Mac 上用两个 Hub 实例、低权限数据库角色、TLS、SQL 058 和 `synchronous_commit=on` 各跑一轮。两轮均完成一万项任务的看板与 1,280 笔写入。逐一对账 320 项任务的领取、检查点和提交审核事件。续租 p95 为 49.1 → 46.5 ms，混合写入 p95 为 71.6 → 59.4 ms，首屏 p95 均为 99 ms。候选 Hub SHA-256 为 `e25496e5f4dced01553e86b25654fa4b339934fc2ae231f058981a14ab5ac976`。第二台机器地址变更，跨机容量留在 5.5 和 8.6。

PostgreSQL TLS 真库领取、租约交接与回执的竞态测试、Mantis Go 全量测试、构建、vet、变更 lint 及六项 OpenSpec 严格校验通过。


## SQL 060 macOS 安装与 PostgreSQL 验收夹具复验

2026-12-08（北京时间）。从 `6f659344baf640b8e0328ab0f695a11fcffc4765` 构建 macOS arm64 Tauri Release，校验本机 ad hoc 签名，挂载只读 DMG 后复制到带空格的隔离安装目录，卸载映像后启动实际应用。空库首启自动建立并审计全部 60 条迁移。从 SQL 009 升级保留 9 条原迁移历史，旧 Owner 凭证迁至 Keychain。重启保留原任务和账本，原生 WebView 认证后选中已迁移项目。包内工具拒绝摘要不符的旧账本。DMG SHA-256 为 `31278ce6d505ad5eaa0d93d6ccd19857772705da4c143bbc551fe0eec8a18dc8`。产物用于本地验收，Apple 公证及正式发布继续由 8.6 跟踪。


同一源码另构建三个独立 Hub 包。macOS 使用原生进程。两个 Linux 夹具以非 root 身份运行，根文件系统只读且关闭外网。三款都通过独立启动、SQL 009 升级、重启、管理台资源及匿名拒绝检查。全部保留原 9 条迁移与 2 条任务。篡改旧账本摘要时，包内 `db-status`、`init`、`serve` 均拒绝执行。

| 包运行环境 | 压缩包 SHA-256 |
| --- | --- |
| macOS arm64 原生 | `75d1ee7b9c1366e070fdeebe39627a79174255d5435ed9bf9259042182a94149` |
| Linux arm64 隔离环境 | `94c63260e47617c7638f24b458ee0ed41827febeb6869b051087371c8d30022e` |
| Linux amd64 仿真隔离环境 | `e0b02059d39ab51118d035442b3cbb76c427a3dacd7bf019bb1e826205553f14` |

托管平台运行 `48010254843` 的 PostgreSQL Go 作业因看板用例要求重复使用的数据库为空而失败。该用例并入已迁移的租约真库套件，继续用独立项目核对批量读取、只读授权和撤权。CLI 作业在回迁演练中记录二次租约回收，随后接力 Agent 的交接返回 HTTP 409。修正后只有放弃的第一份租约使用 1.6 秒，过期回收后重启原 SQLite 目标，以正常租约继续执行并检查期限。原 Agent 的旧代次仍返回 `LEASE_LOST`。

本地 PostgreSQL 16.15 TLS 的 `bash e2e/mantis/postgres-schema.sh --go-only` 和 `--cli-only` 均通过。回迁接写复验包含真实过期、接手检查点、审核、`tasks.md` 回写、备份以及恢复到原见证路径。 [托管失败记录](https://github.com/bingocatlion/agent-task/actions/runs/48010254843)


## Hub SDK 写入回执与应答丢失复验

2026-12-08（北京时间）。TypeScript 的 `claimTask` 接受可选 `requestId`，`saveSnapshot` 和 `handoff` 暴露检查点、交接及接续租约结果。续租、备注、记忆和文档输入向 TypeScript 调用方公开 `request_id`。Rust 增加 `claim_task_with_request_id`。原有无键领单的接口与请求保持兼容。

实际启动 SQLite SQL 060 和 PostgreSQL 16.15 `verify-full` TLS SQL 058 Hub。TypeScript 测试在领单、续租、备注、检查点、交接、记忆和文档七类写入返回成功后丢弃首份 HTTP 应答，再按相同认证、请求 ID 和输入重试。原响应逐项一致。同键指定另一任务返回 HTTP 409 `CONFLICT`，项目事件只包含一次领单、一次续租进度、一次普通备注、一次检查点和一次交接。记忆和文档各保留首个版本。两库的 Rust SDK 指定领单重放保留同一 Token 与代次，每个任务只有一条领单事件。

TypeScript SDK 常规测试、导出类型编译、MUI Web 类型检查，以及 Rust 测试与 Clippy 均通过。真实 SDK 合同按引擎单独起库，使用现有 `MANTIS_WIRE_HUB_*` 测试变量。综合通知与数据库容量继续在原验收条目跟踪。


## 托管 PostgreSQL 与 Windows 及双 SDK 发布复验

2026-12-08（北京时间）。修订验收夹具的提交 `2ee16277cf9662dde5986543efe3bdf5b6612899` 在托管平台运行 `48013352242` 通过 PostgreSQL Go 竞态合同及 TLS 迁移、CLI、回迁往返。此前发生冲突的两个作业均通过。 [Go 真库作业](https://github.com/bingocatlion/agent-task/actions/runs/48013352242/job/147296363788) · [CLI 真库作业](https://github.com/bingocatlion/agent-task/actions/runs/48013352242/job/147296364528)

同一次平台运行的存储门禁和整个平台门禁也通过。下载该运行的六份报告，按源提交、运行 ID、引擎版本、实际拓扑和迁移版本逐项核验。四个引擎合计 42 项通过、0 项失败、0 项跳过。包括同机 MongoDB 认证多数派恢复和同机三机架 ScyllaDB TLS RF3。 [存储门禁](https://github.com/bingocatlion/agent-task/actions/runs/48013352242/job/147302004883) · [平台门禁](https://github.com/bingocatlion/agent-task/actions/runs/48013352242/job/147302396503)

同一提交的 Windows Server 2025 x64 NSIS 作业通过。下载报告逐项核对源提交、运行号、SQL 009 到 060、原 9 条账本和 2 个任务、原 Owner 凭证、实际 WebView、重启、损坏账本拒绝及夹具清理。安装器 SHA-256 为 `90a927d4fb7f9ca945bb34ae934dc3352d58bb2c2848a55e6d7a9b4b85932d73`。 [Windows 托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48013352159)

真实 Runner 合同复验发现，新 Rust 用例和已有 Rust 用例并发写同一个项目，导致事件尾页断言读到其他用例产生的事件。TypeScript 和 Rust 的新用例各自建立隔离项目。安装现有 SDK 依赖后运行 `MANTIS_SDK_CONTRACT=1` 的 `TestMantisHubDispatchThroughRunner`，Go 竞态检测下连续三轮通过，每轮 TypeScript 23 项、Rust 两项真实 HTTP 合同均通过，保留原事件尾页断言及实际 Runner 终端记录。

当前发布手册统一记录混合写入及单个 Hub p95 小于 100 ms、首屏 p95 小于 500 ms。跨机容量、真实企业通知与未完成的正式发布签收继续按原任务跟踪。


## 恢复连接后的双机协作与容量复验

2026-12-08（北京时间）。SSH 重新可用，校验的主机密钥与此前授权的第二台 Mac 一致。复验提交 `44ab559cdf4197f911a8efd6c7b3a631bd77a079`。两个物理主机运行相同二进制，Hub SHA-256 为 `e25496e5f4dced01553e86b25654fa4b339934fc2ae231f058981a14ab5ac976`。

当两台机器的 Agent 同时领单时，两者各取得不同任务。A 掉线后，B 在 20.254 秒接手，试验租约 20 秒、回收扫描 1 秒、续租 5 秒。旧租约写入返回 HTTP 409 `LEASE_LOST`。B 从检查点继续并以修订 2 送审，独立 Owner 审核通过后，实际 CLI 只勾选 `tasks.md` 的 1.1。固定规则版本、两次共享记忆及五类恢复文件的摘要均吻合，原冲突文件保留。

同一二进制通过 1:120 缩时验收。默认租约在 15.139 秒内回收，低于等效 31 分钟的 15.5 秒。stdio 在 60.056 秒内续租 12 次，任务持续进行，对应等效 2 小时窗口。

PostgreSQL 16.15 SQL 058 通过局域网直连。服务端确认远端运行角色的 TLS 1.3 会话，两个 Hub 使用 `verify-full`、启动审计和同步提交。20 个 Agent 对一万项任务的 1,280 笔写入全部成功，320 项任务各有一条领单、检查点和提交审核事件。两个看板均通过分页和全量搜索。

混合写入 p95 为 515.6 ms，两个 Hub 分别为 275.9 ms 和 555.9 ms，首屏分别为 115 ms 和 777 ms。浏览器通过 SSH 转发访问远端看板。容量夹具以写入超过 100 ms 退出，远端首屏也超过 500 ms。容量和跨主机共享图谱继续由 5.5 与 8.6 跟踪。


## PostgreSQL 检查点写入与详情合批对照

2026-12-08（北京时间）。真库用例将普通检查点保存与原任务详情读取从两次事务合为一次，pgx 驱动操作从 8 次降到 4 次，均含事务控制。只具备检查点写入权限的凭证无法取回详情，拒绝时检查点保持原版本。允许读取的凭证从合并事务得到新检查点、续期租约、备注和依赖。真库租约、接力及回执竞态套件通过。

两台 Apple Silicon Mac、PostgreSQL 16.15 SQL 058、局域网直连 TLS、每 Hub 连接池 16，并按基线 A、候选 A、候选 B、基线 B 顺序跑同一容量夹具。四轮各完成全部 1,280 笔写入，并核对 320 项任务分别对应领取、检查点和交接事件。下表单位为 ms。

| 样本 | 远端检查点 p50 | 远端检查点 p95 | 整体写入 p95 | 远端首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 192.1 | 347.9 | 443.9 | 694 |
| 候选 A | 147.3 | 361.8 | 492.3 | 813 |
| 候选 B | 121.5 | 253.8 | 386.7 | 1044 |
| 基线 B | 189.3 | 283.3 | 357.6 | 645 |

候选降低两轮远端检查点 p50，检查点 p95 一升一降。两轮整体写入和远端首屏的 p95 都升高，候选补丁已撤回。容量仍按 100 ms 写入和 500 ms 首屏门槛验收。基线 Hub SHA-256 为 `e25496e5f4dced01553e86b25654fa4b339934fc2ae231f058981a14ab5ac976`，候选为 `47524da131fae1997fb3f319ce567b2463f763eaf2fa43796d9177b213f79a0d`。

检查两台验收主机的挂载点时，未发现已挂载的 NFS 或 SMB。跨主机共享图谱卷的读写、锁协调与恢复仍需实际共享存储环境。


## PostgreSQL 双 Hub 共享图谱与恢复

2026-12-08（北京时间）。两台独立 Apple Silicon Mac 通过 SSH 转发挂载同一临时 SMB 卷，目录模式为 0700，文件模式为 0600。PostgreSQL 16.15 SQL 058 位于主机 A，两个 Hub 使用分离运行角色、同一内容密钥、启动审计和 `verify-full`。数据库观测到 B 的直连 TLS 1.3 会话。复验基于 `a0bf27e9021ce275a7e5647f6a65e5842e3b7aa3`，运行二进制取自运行时代码一致的 `44ab559c`，SHA-256 为 `e25496e5f4dced01553e86b25654fa4b339934fc2ae231f058981a14ab5ac976`。 [Samba 配置参考](https://www.samba.org/samba/docs/current/man-html/smb.conf.5.html)

实际运行 REST 与 MCP 图谱合同。A 与 B 均可发布，另一节点可读。验证同内容重放只保留一个对象、篡改对象被拒绝后可按原请求修复、默认分支与指定分支独立、历史提交可查，以及撤权后跨机查询拒绝。清理只移除 3 个到期无引用对象，并保留 4 个有效提交图谱和保护文件。

A 持有 PostgreSQL 会话级共享图谱维护锁时，B 的清理返回 HTTP 409 `CONFLICT`。退出持锁会话后使用原请求 ID 重试成功。低权限备份角色导出 SQL 058 与 4 个加密图谱对象，恢复到新数据库及同一共享卷的独立目录。对恢复库应用运行角色后，主机 B 上新启动的 Hub 通过 MCP 读回全部 4 个提交。验收结束后卸载两端挂载点并销毁隔离服务。

此夹具的 Samba 版本为 Version 4.17.12-Debian。用同一个读写打开方式测试 `flock` 时，两端单独获取读锁成功；当 A 持有读锁时，B 的共享锁和排他锁申请均返回 `EACCES`。这里的 PostgreSQL 图谱互斥已通过数据库维护锁验证。依赖共享文件锁的 MongoDB、ScyllaDB 仍需用各自支持的卷验证。团队容量门槛继续由 5.5 和 8.6 跟踪。

## 跨主机 SMB 文件锁兼容性复验

2026-12-08（北京时间）。两台独立 Apple Silicon Mac 挂载同一个临时 Samba 4.17.12-Debian 卷，由一端持锁、另一端发起非阻塞锁请求。无争用时远端可以获取共享 `flock`。有争用时，持锁端以只读或读写方式打开文件并持有共享锁，或者以读写方式持有排他锁，另一端申请共享锁或排他锁均返回 `EACCES`。切换文件打开方式后结果一致。`lockf` 在两端均返回 `ENOTSUP`。

互换主机后复验，远端持共享锁或排他锁时，本地两种锁申请均返回 `EACCES`。远端释放后，本地可重新获取共享锁。此配置无法提供当前 MongoDB、ScyllaDB 图谱适配器需要的跨主机并发读锁语义。6.5 和 7.6 继续要求在具备所需锁语义的共享卷上复验。PostgreSQL 的共享图谱合同见上节，互斥由数据库维护锁提供。

## MongoDB 双机切主与多数派恢复

2026-12-08（北京时间）。MongoDB 8.0.32 三个有数据投票成员、零仲裁节点。主机 A 运行初始主节点和两个 Hub，主机 B 运行其余两个成员。跨机复制通过 SSH 环回转发，MongoDB 本身使用强制 TLS 和独立 X.509 成员证书。BSON 030 由迁移账号写入，两个 Hub 用 SCRAM 运行账号以审计模式启动。Hub 二进制 SHA-256 为 `e25496e5f4dced01553e86b25654fa4b339934fc2ae231f058981a14ab5ac976`。

对 A 的初始主节点使用 `SIGKILL` 后，由 B 的成员接任。两 Hub 可读取切主前后已确认写入。暂停 B 的另一个成员后，快照探测失败，Hub 在 3,005 ms 内返回 HTTP 503 `STORAGE_UNAVAILABLE`。恢复三成员后确认少数派期间未创建项目。原请求 ID 再次提交成功，另一 Hub 重放返回同一响应，数据库只留下一个项目。

恢复后三成员的证书验证、快照事务与 7 项 HTTP 存储合同全部通过，0 失败、0 跳过。拒绝无运行凭证、错误密码、证书名不匹配、明文、未受信 CA 及跳过校验六种连接。夹具的就绪探测改为验证 TLS 握手，避免 SSH 已监听而 MongoDB 尚未就绪时误判。远端进程试跑曾因文件描述符上限 256 退出，重跑仅将临时进程软上限设为 4,096。 [MongoDB 文件描述符配置](https://www.mongodb.com/docs/v8.0/reference/ulimit/)

将 TLS 就绪检查合入仓库夹具后，重新运行同机三成员认证与多数派回归，七项存储合同均通过。

此次使用两个物理故障域，两张 B 机选票共享同一条 SSH 连接。第三个独立故障域、部署网络上的 TLS 和团队容量继续由 6.1、6.5 验收。

## MongoDB 多主机故障夹具复跑

仓库入口支持配置一台或两台 SSH 对端。夹具核对主机身份与平台后，将相同的 MongoDB 二进制分发到私有临时目录，为每个成员传输对应证书并配置环回转发。就绪检查验证 MongoDB TLS。正常退出时停止测试进程、撤销本次转发并清理临时目录。 [运行方法](../../../mantis/deploy/mongodb/README.md#x509scram-和多数派故障夹具)

2026-12-08（北京时间）直接用仓库入口，在两台 Apple Silicon Mac 上复跑三成员 MongoDB 8.0.32，报告记录成员位置 A/B/B、Hub 位置 A/A。初始主节点实际被终止，远端当选，随后失去多数派的请求在 3,007 ms 内返回 HTTP 503 `STORAGE_UNAVAILABLE`。恢复后按原请求 ID 创建并跨 Hub 重放，存储合同 7 通过、0 失败、0 跳过。两台 SSH 对端的配置已检查，三独立主机实际运行和目标网络门禁仍待验收。

## 通知人工重试代次与持久回执

2026-12-08（北京时间）。修复前，通知人工重试成功入队但 HTTP 应答丢失时，如果新代次又进入失败，重放原调用会再次重置发送状态。本轮红灯用例复现原调用从第 2 代推进到第 3 代。

平台为人工重试增加成对的 `requestId` 和 `expectedGeneration`。启动时自动补建 `notification_retry_receipts`。校验原代次后，在同一事务里推进代次、重置出站状态并存储原请求回执。页面断连后保留请求 ID 和代次，收到确认后刷新实际送达状态。同键异参返回 `CONFLICT`。提交应答丢失且无法回读原回执时返回 `COMMIT_UNKNOWN`。没有提供请求键的旧调用保留原有重试入口。

SQLite 真库覆盖回执插入失败后的事务回滚、提交应答丢失后的只读确认，以及提交没有发生时按原键重试。HTTP 用例确认一次旧重放不会覆盖新代次的失败状态。保留期删除历史通知与其人工重试回执，仍在保留期的通知继续保有原回执。浏览器用例验证同一代次在应答断连后重用原请求 ID。

## 通知人工确认的发送代次

2026-12-08（北京时间）。修复前，从第 2 代送达未知记录发起的迟到确认，在第 3 代再次送达未知后返回 HTTP 200，并把第 3 代标为已收到。SQLite HTTP 红灯用例重现该结果。

人工确认使用与重试相同的 `requestId`、`expectedGeneration` 和回执事务。请求回执绑定项目、操作者、发送记录、代次和操作类型。过期代次返回 409，重用重试键发起确认返回 `CONFLICT`。有效确认以数据库时间同步保存送达状态、人工收据来源、确认人和原回执。页面断连后按原代次及操作复用请求 ID，收到回执才刷新服务器状态。

SQLite 真库复验过期拒绝、同键重复确认、操作类型冲突及升级后继续重放旧重试回执。MySQL 8.4.13 真库复验双连接并发重试、过期代次拒绝、确认跨连接重放和保留清理。浏览器测试复验确认与重试各自复用同一请求 ID。此前提交 `6335f645` 的 MySQL 重试验收作业也已通过。 [宿主 CI 验收](https://github.com/bingocatlion/agent-task/actions/runs/48024485626/job/147333588232)

## 通知试发回执与接收人验证同提交

2026-12-08（北京时间）。先用模拟渠道、真实 SQLite 复现两种故障。接收人验证写入失败时，试发已单独提交为已发送。试发租约已被接手时，迟到的渠道成功响应仍错误认证了接收人。

现在同一事务核对 Bot 配置、接收人绑定、项目访问、发送键、代次和当前租约，再保存渠道回执及接收人验证。验证写入失败时，归档状态与验证一起回滚，原发送意图仍在。租约被另一执行器接手时，旧响应无法改写原记录。沿用原 Bot 与发送租约且接收人已经重绑时，仍保存实际成功的渠道回执，新绑定需要自己的试发。

三种故障均在 SQLite 上通过。MySQL 8.4.13 真库复验失效租约拒绝，持久回执与验证时间一致；其余回执重放、并发重试和保留期用例同次通过。MySQL 用例进入托管通知验收。试发使用模拟渠道，没有外部消息写入。

## 全量平台回归的工作区夹具隔离

2026-12-08（北京时间）。`ad336706` 的本地平台全量回归中，仓储包通过。HTTP 包在浏览器流的 WebSocket 读取阶段超时，工作区浏览用例则在初始化测试仓库时被宿主全局 Git 忽略规则拒绝添加 `main.go`。

工作区测试仓库现使用自己的空全局忽略配置。复验通过工作区只读浏览、敏感文件过滤及相邻通知用例。浏览器流保持未通过记录，仍需单独复验。

## 浏览器流复验与导航错误回传

2026-12-08（北京时间）。浏览器流用例原来继承默认 Docker 沙箱，同时使用绑在宿主机环回地址的测试页面。现与工作台浏览器用例共用主机侧测试沙箱，让真正启动的 Chromium 访问该合成站点。启动断言明确核对浏览器已可用，WebSocket 测试分别为 Owner 与非成员构造身份。

新增负例关闭本机测试 HTTP 端点。修复前面板未收到错误，真实流等待 20 秒超时，独立协议用例也复现了导航返回空错误。修复后从 DevTools 的 `Page.navigate` 响应提取 `errorText`，通过原 WebSocket 错误消息回传连接拒绝。 [Chrome DevTools Protocol](https://chromedevtools.github.io/devtools-protocol/tot/Page/#method-navigate)

Apple Silicon Mac 上定向通过 14 项，其中 5 项使用真实 Chromium。包括首张 JPEG、面板缩放、多个页面的导航、非成员控制拒绝、外部端点不可达、工作台交互、Runner 沙箱生命周期和滚动后的清晰帧。此次单项浏览器流耗时 0.70 秒。

## 飞书和钉钉试发原请求重放

2026-12-08（北京时间）。SQLite HTTP 红灯用例以同一请求 ID 两次点击测试通知，修复前共调用渠道两次。修复后，飞书和钉钉的测试通知与接收人试发验证支持 `requestId`。请求绑定项目、Bot、操作人、动作、接收人绑定和配置版本，提交原认领后只有首个调用可以请求渠道。同键改参返回 `CONFLICT`，处理中返回 `trial_pending`。

原试发结果随投递记录持久化。送达回执、接收人验证与成功结果同提交，拒绝及不确定响应可按原请求读取。在后台处理失效认领时，原尝试无发送意图便结算未发送，有意图便保留送达未知。显式人工重试推进投递代次，仍可取回首轮试发回执。浏览器在应答断开后复用请求 ID，收到已知结果后可发起新的试发。

SQLite HTTP、执行器和浏览器用例通过，覆盖原回执、改参拒绝、过期接手及第二代保留。MySQL 8.4.13 真库验证双连接只授予一个原试发认领，同轮四项关联回归通过。新增仓库命令覆盖飞书和钉钉的 `/test` 与 `/targets/verify`，企业微信和保存接收人的配置提交继续按各自原接口运行。全部试发使用模拟渠道。

## 平台短回归四处修复

2026-12-08（北京时间）。平台短回归的四个失败均在 Apple Silicon Mac 上原样复现。系统 Python 3.9.6 拒绝 Go 报文中的五位小数秒 `.53971`。报表校验将小数秒补齐或截至六位后交给旧版解析器，上传沿用原始 JSON。完整入口完成重复上报校验，打包脚本验证一至九位小数秒及保留原报告。

进程沙箱测试按当前系统检查另一平台的构造器，macOS 拒绝 Linux bubblewrap。父仓库隔离测试先验证子工作区无法发现父仓库，再用经解析的目录核对内部 Git 仓库。Runner 测试仓库使用自己的空忽略配置，继续验证只读浏览和敏感文件过滤。四项定向复验与独立报表 ZIP 测试均通过。

## 企业微信试发原请求重放

2026-12-08（北京时间）。SQLite 的旧行为回归证实企业微信测试接口拒绝带请求 ID 的调用。现在 Web 的三个通知渠道均在测试应答丢失后复用原请求 ID。企业微信在真实提交意图前，在同一认领里核对到期时间、Bot 配置版本和当前接收会话。提交渠道调用后，确认送达、渠道明确拒绝和送达结果未知各自写入原投递回执。同键重放返回第一次结果，后台只处理原认领的结算。无请求 ID 的原调用继续可用。

SQLite HTTP 用例分别用模拟渠道返回成功、授权拒绝及超时，每个请求两次 HTTP 调用只发起一次发送，响应原样重放。MySQL 8.4.13 验证错误配置版本无法记录发送意图，正确版本结算后用另一认领取回原结果。关联的五项 MySQL 回归和浏览器断连测试均通过。

上一轮修复后的 macOS 平台短回归结束。HTTP、Runtime、Runner 和 Web 四包全部通过，用时分别为 224.551、89.406、101.635 和 9.614 秒。

## 钉钉交互记录试发断连复验

2026-12-08（北京时间）。交互记录的「试发给原发送者」在网页与服务器断开时保留原请求 ID。请求按项目、机器人配置版本、操作和发送者区分。服务器确认结果后，再次发起试发会生成新 ID。回归先复现旧页面未传请求 ID，再验证重试、切换发送者及收到已结算错误的行为。

SQLite HTTP 验证请求重放返回相同的接收人验证结果，模拟渠道只收到一次发送调用。相同请求 ID 改用另一名已绑定发送者返回 `CONFLICT`。试发保持当前项目通知接收人设置，验证成功后可以把过期回复重新排入主动单聊队列。Web 机器人的定向回归和三个通知 HTTP 用例通过。

## 通知接收人保存回执复验

2026-12-08（北京时间）。网页保存通知接收人时提交请求 ID。原请求的接收人试发可以重放，机器人配置、旧接收人待发项的处理和首次保存回执在同一事务提交。提交回执按项目、机器人和操作人查找，同时核对完整输入。同键改参返回 `CONFLICT`，后续配置更新保留原回执。数据库启动时创建回执表，删除机器人时清除相应回执。

SQLite HTTP 验证三类情况：模拟渠道试发成功后配置写入失败，重试仍只调用同一次试发。首次配置保存已提交但客户端重试，返回首次响应，保留之后的新配置及待发记录代次。试发过程中如果出现新的待发记录，管理员明确选择取消后提交，系统复用原试发。Web 全包和通知 HTTP 定向回归通过。

MySQL 8.4.13 真库验证并发提交同一请求只增加一次配置版本，返回相同保存结果。另一个连接持有机器人配置行锁时，可以读回原回执并拒绝同键改参。六项关联通知回归一并通过。

## 通知试发发送前校验复验

2026-12-08（北京时间）。飞书和钉钉试发在写入发送意图的事务内核对机器人配置版本、启用状态、接收成员的当前绑定和项目权限。有请求 ID 和兼容入口均使用相同的检查。检查不通过时，收敛当次试发状态，保留已有请求的原回执，渠道调用次数为零。

SQLite 的五个回归场景分别在认领与发送意图之间更新配置、停用机器人、撤销绑定、撤销项目访问和变更兼容入口的配置。修复前均先调用模拟渠道，修复后均在调用前拒绝。MySQL 8.4.13 真库验证旧配置不能写入发送意图，当前配置可正常结算。SQLite 和 MySQL 均验证停用机器人后，尚无发送意图的原试发确认为未发送，已写入意图的原试发保留送达未知，两个结果都写入原回执。通知和仓库短回归、通知 HTTP 定向回归及八项真库测试通过。

## 看板历史补读复用项目快照

2026-12-08（北京时间）。看板首次使用项目快照的事件游标。补读游标之前的历史时，仅请求事件页，复用已读取的任务、Agent、计划与派发信息。实时事件、手动刷新及断线恢复仍可刷新看板。缓存只在当前会话与项目内使用，撤权后清除。历史补读期间保留看板最近同步时间。

PostgreSQL 16.15、SQL 058、TLS `verify-full`、低权限运行角色和同步提交。同机双 Hub 的 20 个 Agent 共执行 1,280 笔混合写入，并按 320 项任务核对 320 条领单、320 条检查点及 320 条交接事件。旧网页在 Chromium 的第二页历史事件完成前额外发出一次完整任务列表请求，基线样本的该响应正文约为 2.93 MB。新网页这一请求数量为零，任务列翻页和对一万项任务的搜索保持通过。基线的混合写入及首屏 p95 分别为 42.5 ms、96 ms，最终候选为 41.9 ms、100 ms。此轮用于验证减少重复传输，跨主机容量继续由 5.5 及 8.6 验收。

SQLite 双 Hub 的 Chromium 回归验证实时更新、SSE 重连、离线只读、撤权与重新连接。TypeScript 类型检查、生产构建和六项 OpenSpec 严格校验通过。

## 看板正常刷新压缩复验

2026-12-08（北京时间）。项目任务列表与项目快照使用同一套 HTTP gzip 协商。普通响应保持 JSON 结构与 `Cache-Control: no-store`，同时添加 `Vary: Accept-Encoding`。SQLite HTTP 回归验证解压字节与普通 JSON 完全一致，跨项目请求仍返回普通 403。SSE 重连与撤权回归通过。

真实 Chromium 等待页面正常刷新并核对完整的 10,000 项任务。PostgreSQL 16.15、SQL 058 的任务列表从解压后的 2,930,721 字节压缩到 478,096 字节，减少 83.7%。SQLite 3.51.2、SQL 060 从 2,838,721 字节压缩到 477,317 字节，减少 83.2%。两套数据库均完成 1,280 笔混合写入、320 项任务的事件核对及看板分页与全量搜索。

两轮同机 PostgreSQL 样本的混合写入 p95 为 374.0 和 42.5 ms，首屏 p95 为 153 和 100 ms。首轮写入门槛失败，复测通过。SQLite 混合写入和首屏 p95 分别为 15.0 和 103 ms，门槛通过。三轮均通过正常刷新压缩断言。该变更减少列表网络传输，跨物理主机容量继续验收。

Mantis Go 全量测试、定向竞态测试、Go vet 和 OpenSpec 严格校验通过。

## stdio 自动续租原请求复验

2026-12-08（北京时间）。每次定时续租生成一个新的 `request_id`。连接中断、JSON 应答截断或 Hub 返回 `COMMIT_UNKNOWN` 时，stdio 在本次周期内按原参数重试一次。续租响应完整读取后再交给 MCP 解码，避免不完整的应答关闭共享会话。下一次定时续租使用新请求 ID。

真实 stdio 子进程通过 MCP 连到 SQLite SQL 060 Hub。夹具在 Hub 已提交后分别断开 HTTP 连接、截断 JSON 应答及返回 `COMMIT_UNKNOWN`。三个场景均核对原请求 ID、租约参数与到期时间。重放返回已提交的到期时间，下一次周期才推进到期时间。

使用发布路径构建的 CLI 运行 `e2e/mantis/hub-lease-timing.mjs`。在 1:120 缩时下，原租约在 15.147 秒内回收，满足等效 31 分钟的 15.5 秒门槛。真实 stdio 在 60.149 秒内续租 12 次，任务持续进行，相当于两小时续租窗口。

CLI 全量测试、stdio 竞态测试、Go vet 和六项 OpenSpec 严格校验通过。

## stdio 任务写入原请求复验

2026-12-08（北京时间）。stdio 转发受回执保护的任务命令时，调用者提供有效的 `request_id` 或 `review_request_id` 后，传输断开、应答截断或 `COMMIT_UNKNOWN` 可触发一次原参数重试。Hub 的明确拒绝按原结果返回。自动续租沿用同一重试实现。

真实 Agent 和独立 Reviewer 各自运行 stdio 子进程，访问 SQLite SQL 060 Hub。Hub 提交后，夹具分别断开领单和审核应答、截断检查点应答，并用 `COMMIT_UNKNOWN` 替换交接应答。修复前领单应答断开直接失败。修复后四项请求的两次发送参数完全一致，Hub 返回相同结果。每个动作只有一条项目事件，审批只为原提交代次创建一条 OpenSpec 待回写记录。相同交接请求 ID 修改说明返回 `CONFLICT`，无请求 ID 的续租应答断开时只发出一次调用。

Mantis Go 全量、stdio 竞态、Go vet 及六项 OpenSpec 严格校验通过。

## 双机接力与压缩后容量复验

2026-12-08（北京时间）。两台独立的 Apple Silicon Mac 用已授权 SSH 会话复验，机器标识摘要不同，双方运行相同二进制。协作夹具现在可以复用已建立的 SSH 控制连接。用例结束后取消临时端口转发并清理远端夹具，原会话保持在线。

两台 Agent 并发领单得到不同任务。原 Agent 掉线后，20 秒租约在 20.227 秒时被另一台机器接手。旧租约返回 HTTP 409 `LEASE_LOST`。新 Agent 从检查点继续并以修订 2 送审，独立审核通过后，实际 CLI 只在 `tasks.md` 勾选 1.1。固定规则版本、两次共享记忆和五个远端恢复文件均核对通过，原冲突文件保留。

PostgreSQL 16.15 SQL 058 和低权限角色使用局域网直连，数据库确认远端 TLS 1.3。两台 Hub 完成 1,280 笔写入，320 项任务各保留一条领取、检查点与交接事件。两个看板均通过分页和全量搜索。正常刷新各传输 477,965 字节，解压后为 2,930,721 字节。

总体写入 p95 为 547.1 ms，本地和远端分别为 106.0 和 610.7 ms。远端慢项为续租 p95 689.2 ms、领单 p95 423.2 ms。两端首屏 p95 为 100 和 846 ms。局域网探测 12 次全部返回，往返最小、平均、最大值为 4.491、7.447、16.514 ms。100 ms 写入与 500 ms 首屏门槛保留，跨机容量尚未通过。这轮容量使用 `8e8ac897`，Hub 二进制 SHA-256 为 `fa304b6bac137886fa668e684de88c8e9e7c3373ab3dd8a5926e4e33fbe06fc4`。

## PostgreSQL 续租规则授权往返复验

2026-12-08（北京时间）。续租提交后的规则读取在同一可重复读事务内，先合并锁定凭证和项目授权，再将项目共享锁、锁后时钟校验和任务上下文读取放入一个数据库批次。PostgreSQL 16.15 TLS 真库跟踪显示，空规则目录从 8 次驱动操作降为 5 次，两个已发布规则集从 9 次降为 6 次。凭证撤销、等锁后到期、精确权限、标签选择、覆盖优先级和原领单回执通过复验。

真实双 Apple Silicon Mac 各用一个 Hub，PostgreSQL 16.15 SQL 058 使用局域网直连 TLS 1.3、低权限角色和同步提交。另以同机双 Hub 对照，在 Hub B 数据库链路的两个方向各加 2 ms。两套测试均按基线 A、候选 A、候选 B、基线 B 顺序执行。八轮均完成全部 1,280 笔写入，并核对 320 项任务的领单、检查点和交接事件。下表为基线到候选的 p95，单位毫秒。

| 拓扑与配对 | Hub B 续租 p95 | 整体写入 p95 | Hub B 首屏 p95 |
| --- | --- | --- | --- |
| 两台物理机 A | 395.7 → 456.2 | 312.9 → 381.7 | 579 → 827 |
| 两台物理机 B | 516.7 → 390.4 | 392.4 → 332.5 | 729 → 562 |
| 同机加延迟 A | 182.4 → 156.1 | 165.5 → 147.9 | 263 → 280 |
| 同机加延迟 B | 182.1 → 161.6 | 172.1 → 147.9 | 330 → 279 |

固定延迟下两组续租和整体写入尾延迟均改善，保留减少往返的实现。真实双机两组的变化方向不同，100 ms 写入和 500 ms 首屏仍未达标，继续按 5.5 和 8.6 验收。基线 Hub 二进制 SHA-256 为 `fa304b6bac137886fa668e684de88c8e9e7c3373ab3dd8a5926e4e33fbe06fc4`，候选为 `cc6bebfcef44392d54cbc5e06d0422cbf9d31d2e5e38ec14d382e6da507a2fa4`。

PostgreSQL Chromium 规则工作台、真库授权竞态、Mantis Go 全量、Go vet 及 OpenSpec 严格校验通过。

## PostgreSQL 领单详情单语句复验

2026-12-08（北京时间）。普通凭证领单提交后，PostgreSQL 将凭证与项目授权校验和任务详情回读合并到一个 SQL 语句。领单写事务保持原有锁顺序和提交边界。带细粒度策略的凭证沿用原有授权路径。PostgreSQL 16.15 TLS 真库跟踪显示，普通 Agent 和项目 Owner 的详情回读均从 4 次驱动操作减为 1 次。凭证撤销、等待锁后到期、仅续租权限拒绝，以及任务、租约、依赖、备注和检查点响应一致性均通过竞态复验。

两台独立 Apple Silicon Mac 各运行一个 Hub，使用 PostgreSQL 16.15 SQL 058、低权限角色、同步提交及局域网直连 TLS 1.3。同机对照在 Hub B 数据库链路的两个方向各增加 2 ms。两套测试均按基线 A、候选 A、候选 B、基线 B 执行。八轮各完成 1,280 笔写入，并核对 320 项任务各有一条领取、检查点和交接事件。下表为基线到候选的 p95，单位毫秒。

| 拓扑与配对 | 整体写入 p95 | Hub B 指定领单 p95 | Hub B 首屏 p95 |
| --- | --- | --- | --- |
| 两台物理机 A | 462.0 → 409.2 | 480.5 → 351.7 | 828 → 695 |
| 两台物理机 B | 470.7 → 435.9 | 466.5 → 481.7 | 3061 → 729 |
| 同机加延迟 A | 141.7 → 140.1 | 170.0 → 139.7 | 279 → 280 |
| 同机加延迟 B | 139.5 → 141.7 | 155.9 → 157.2 | 279 → 311 |

真实双机的两组整体写入 p95 均下降。各配对的 Hub B 指定领单 p95 有升有降。保留已验证的数据库往返缩减。真实双机的 100 ms 写入和 500 ms 首屏门槛仍未通过，继续按 5.5 和 8.6 验收。

基线提交为 `99e85b7c`，Hub 二进制 SHA-256 为 `cc6bebfcef44392d54cbc5e06d0422cbf9d31d2e5e38ec14d382e6da507a2fa4`，候选二进制为 `3c0c64aa63bbe50c7347e824fb804067b7bd4ea44c91373f6b7a64d621730c4c`。

## stdio 批量建单与知识回执复验

客户端通过真实 stdio 子进程访问 SQLite Hub 的 HTTP MCP 端点。夹具先让 Hub 成功提交，再对批量建单断开连接、对项目手册上传截断应答，并把项目缺陷记忆保存的成功应答替换为 `COMMIT_UNKNOWN`。修复前批量建单提交后向 Agent 返回 EOF，修复后这三类带 `request_id` 的请求均用原参数重试一次，收到与第一次提交完全相同的结果。

两个任务保留首次生成的 ID 和顺序，第二个任务仍依赖第一个。项目手册与缺陷记忆均只创建版本 1。数据库事件流仅追加两条 `task_created`、一条 `document_saved` 和一条 `memory_saved`。同一套测试继续覆盖无请求 ID 的续租只发一次、同键改参返回冲突及独立审核只生成一条待回写记录。stdio 竞态测试通过。

## stdio 恢复票据与批量审核复验

真实 Agent 和独立 Reviewer 通过 stdio 子进程连接 SQLite Hub。夹具在 Hub 成功完成票据兑换后截断应答，在批量审核已提交后断开连接。修复前两个调用均向 stdio 客户端返回传输错误。修复后代理各用原参数重试一次：兑换保留原票据，批量审核要求每项同时提供版本和审核请求 ID。批量审核沿用服务端逐项回执与逐项错误合同。

兑换重放返回相同的新租约凭证、代次及检查点，任务尝试保持原值，事件流只记录一次 `task_resumed`。用旧租约续约得到 `LEASE_LOST`，同一 Agent 能用恢复的新租约交接进入审核。批量审核重放按输入顺序返回已批准项和原冲突项，只有实际批准产生项目事件。同一夹具中的独立 OpenSpec 单项批准仍只产生一条原提交代次的待回写记录。

## stdio 清单导入与任务编辑回执复验

Owner 与普通写权限 Agent 各用真实 stdio 子进程连接 SQLite Hub。单文件 OpenSpec 清单导入、添加依赖和调整排序在提交后断开应答。单项建单与移除依赖在提交后收到截断应答。普通任务编辑在提交后收到 `COMMIT_UNKNOWN`。修复前单文件清单导入在已生成任务后仍向客户端报 EOF。修复后六个入口全部用原请求 ID、相同参数重试一次，并收到首次提交的相同响应。

清单只创建一个条目。单项建单、编辑、添加与移除依赖及排序各应用一次，实际队列顺序与最后一次操作一致。使用原编辑请求 ID 更改标题收到 `CONFLICT`，代理直接返回该错误。项目事件只有一条清单导入、单项建单的一条新增记录，以及一条编辑、一条添加依赖、一条移除依赖和一条排序记录。原清单任务仍可领取、交接和独立审核，产生一条待回写记录。

## PostgreSQL 带请求 ID 的租约写入复验

2026-12-08（北京时间）。带请求 ID 的检查点和续租沿用原项目锁、锁后时钟、事务回执和授权边界。检查点及续租共用原子 SQL 续租表达式。检查点、在线状态、进度节流、事件和备注只会随有效租约写入。任务详情和命令回执继续在同一事务内产生。PostgreSQL 16.15 TLS 真库跟踪显示，带请求 ID 的检查点由 12 次驱动操作降为 10 次，带进度的续租由 13 次降为 10 次。从另一连接重放可恢复原检查点和续租回执，旧租约代次继续返回 `LEASE_LOST`。

两台物理机使用 PostgreSQL 16.15 SQL 058、局域网 TLS 1.3 直连、低权限运行角色和同步提交。固定延迟对照改用同机双 Hub，在 Hub B 的数据库链路上每个方向增加 2 ms。两种拓扑各按基线 A、候选 A、候选 B、基线 B 测试。每轮有 10,000 项任务、20 个 Agent、1,280 笔成功写入。续租都携带进度文本和独立请求 ID，检查点也携带请求 ID。独立读取事件流确认 320 个任务各顺序产出一条领取、进度、检查点和交接事件。下表为基线到候选的 p95，单位毫秒。

| 拓扑与配对 | 整体写入 p95 | Hub B 续租 p95 | Hub B 检查点 p95 | Hub B 首屏 p95 |
| --- | --- | --- | --- | --- |
| 同机固定延迟 A | 481.7 → 641.7 | 578 → 673.1 | 438.6 → 549.5 | 295 → 278 |
| 同机固定延迟 B | 499.2 → 407.8 | 594.3 → 514.9 | 469.6 → 329.1 | 262 → 279 |
| 两台物理机 A | 1018.5 → 1023.9 | 1444.6 → 1280.2 | 950 → 774.5 | 795 → 680 |
| 两台物理机 B | 1029.8 → 787.4 | 1339.2 → 951.8 | 804.5 → 598.4 | 580 → 678 |

两台物理机的两组远端续租与检查点 p95 均下降。整体写入一组基本持平，另一组下降。固定延迟对照结果方向不同。保留真库已确认的锁内往返缩减。本轮带进度负载补充原容量夹具，100 ms 写入与 500 ms 首屏门槛仍未通过，OpenSpec 5.5 和 8.6 继续验收。

基线提交为 `9391fe3b`，基线 Hub 二进制 SHA-256 为 `727624b0e0c6c6ec574736912a608d2127fd406a6e55a9df295a2ab8a9f03a4a`，候选为 `0bf0e586d097522f42c4c8b2642b53da5eb6357dbfd902c821a2a2573b33e117`。

## 浏览器看板首次连接复验

2026-12-08（北京时间）。浏览器首次连接通过 `GET /api/hub/v1/board-bootstrap` 获取原身份报告、可见项目及首个可见项目的任务快照。普通 Agent 的授权项目已知，服务端并行获取身份、项目和快照。首次获取仍记录凭证活动。快照保留任务与同一已提交视图的事件游标。浏览器以此游标启动事件回放。切换项目、桌面 IPC 和事件水位重置沿用原路径。旧 Hub 返回 404 时，新前端可通过原接口完成连接。

两台物理机运行 Hub，使用 PostgreSQL 16.15 SQL 058、局域网 TLS 1.3 和低权限运行角色。每轮 10,000 项任务、20 个 Agent 和 1,280 笔写入全数成功。Chrome 核对分页、全局搜索和历史回放时不重读任务列表。最终版两个 Hub 的每次首屏都只发送一次首次连接请求。远端独立容量试验基线首屏 p95 为 529 和 692 ms，先合并浏览器请求的试验版为 562 和 612 ms，并行读取后的最终版为 1,662 和 462 ms。最终版慢轮的整体写入 p95 同时升至 694 ms。独立轮次的指标存在明显波动。

同一远端主机和数据库上同时启动新旧 Hub，以交替顺序只测浏览器首屏。每轮五次采样。按配对，远端首屏 p50 分别从 545 降至 461 ms、从 562 降至 462 ms。p95 分别从 685 降至 462 ms、从 612 升至 644 ms。继续按 500 ms 首屏和 100 ms 写入门槛验收。尚不能声明支持目标容量。

基线提交为 `944f4ea7`，基线 Hub 二进制 SHA-256 为 `0bf0e586d097522f42c4c8b2642b53da5eb6357dbfd902c821a2a2573b33e117`，最终候选为 `4d0fe19b84e67ba384c0dc877c3f914cc3c35305aa9c4adf928244e02b120744`。

## PostgreSQL 项目列表单语句复验

2026-12-08（北京时间）。普通项目列表在一个 PostgreSQL 语句内锁定凭证和项目授予、校验授权并读取可见项目。等锁后仍检查到期。Owner 返回同一租户有序列表，Agent 只返回获授权项目。真库覆盖空租户、跨租户拒绝、通道错误、受限凭证、撤销及等锁后过期。显式授予的细粒度操作沿用原策略。带驱动跟踪的普通 Agent 路径从 6 次操作降至 1 次，Owner 从 5 次降至 1 次。

在同一物理远端主机并行运行基线和候选 Hub，共用 PostgreSQL 16.15 SQL 058 和同一前端。数据库通过局域网 TLS 1.3 连接。四轮按基线 A、候选 A、候选 B、基线 B 交替进行，每轮包含 20 次只读项目列表请求和五次 Chromium 首屏采样。分页、全量搜索和历史回放通过。下表为基线到候选，单位毫秒。

| 配对 | 项目列表 p50 | 项目列表 p95 | 远端首屏 p95 |
| --- | --- | --- | --- |
| A | 63.3 → 23.2 | 84.7 → 33.7 | 529 → 479 |
| B | 65.7 → 24.3 | 97 → 45 | 495 → 461 |

另外运行两轮完整双机容量夹具。每轮有 10,000 项任务、20 个 Agent，全部 1,280 笔写入成功，320 个任务各保留一条领取、检查点和交接事件。两轮本地首屏 p95 分别为 84 和 82 ms，远端为 463 和 444 ms，均低于 500 ms。整体写入 p95 分别为 349.4 和 317.9 ms，100 ms 写入门槛尚未达到。OpenSpec 5.5 和 8.6 保持待验收。

基线提交为 `716aa919`，Hub 二进制 SHA-256 为 `4d0fe19b84e67ba384c0dc877c3f914cc3c35305aa9c4adf928244e02b120744`，候选为 `910ade70bb09af5379da44043ea98c1537ab0b97a14e3e5ba9129734f0e74a1d`。

## PostgreSQL 交接详情单语句复验

2026-12-08（北京时间）。普通凭证交接、任务详情和历史审核回读复用领单后的单语句授权投影。细粒度凭证仍使用精确授权路径。真实 REST 交接从 9 次驱动操作降为 6 次，其中 HTTP 鉴权 1 次、原写事务 4 次、提交后详情回读 1 次。真库复验首次提交返回的审核代次、备注和检查点，原出站、租约及回执事务边界保持一致。

两台物理机各运行一个 Hub，连接 PostgreSQL 16.15 SQL 058。局域网数据库直连使用 TLS 1.3、低权限运行角色和同步提交。同机对照对 Hub B 的数据库链路每个方向增加 2 ms。两套对照均按基线 A、候选 A、候选 B、基线 B 运行。八轮各有 1,280 笔成功写入和 320 项任务的完整领单、检查点与交接事件。下表为基线到候选 p95，单位毫秒。

| 拓扑与配对 | 整体写入 | Hub A 交接 | Hub B 交接 | Hub A 首屏 | Hub B 首屏 |
| --- | --- | --- | --- | --- | --- |
| 两台物理机 A | 301.5 → 320.9 | 106.8 → 263.3 | 241.7 → 191 | 87 → 83 | 428 → 446 |
| 两台物理机 B | 482.8 → 307.2 | 135.7 → 209.3 | 408.6 → 168.3 | 82 → 83 | 879 → 446 |
| 同机固定延迟 A | 141 → 142.5 | 108.5 → 108.2 | 125.7 → 96.8 | 83 → 82 | 234 → 229 |
| 同机固定延迟 B | 140.8 → 141.2 | 117.7 → 104.2 | 127.4 → 108 | 83 → 82 | 235 → 229 |

两种拓扑的四组 Hub B 交接 p95 均降低。同机固定延迟对照的整体写入基本持平。真实双机 Hub A 交接 p95 两轮上升，整体写入一升一降，两轮候选首屏均低于 500 ms。保留可复验的三次回读操作缩减。100 ms 写入门槛仍未达到，OpenSpec 5.5 和 8.6 保持待验收。

基线提交为 `3e49d94b`，基线 Hub 二进制 SHA-256 为 `910ade70bb09af5379da44043ea98c1537ab0b97a14e3e5ba9129734f0e74a1d`，候选为 `49ebc06fff48ab0a1b020549d12da1587385006da067bc59a149ab1ac3b7b49a`。

## PostgreSQL 续租规则输入合批复验

2026-12-08（北京时间）。候选将项目共享锁、锁后时钟检查、任务上下文、旧式规则、项目变量、规则目录与覆盖放入同一 PostgreSQL 批次。空规则场景从 5 次驱动操作减至 4 次，两个已发布规则集从 6 次减至 5 次。真库复验了授权、锁后到期、发布覆盖和按任务定位仓库。附加回归确认，同一任务使用显式仓库和按任务推导仓库的结果一致。指定不同仓库或不存在的任务继续被拒绝。

两台物理 Hub 通过局域网直连 PostgreSQL 16.15 SQL 058，使用 TLS 1.3、低权限角色和同步提交。同机对照在 Hub B 的数据库链路每个方向增加 2 ms。两套测试分别按基线 A、候选 A、候选 B、基线 B 运行。八轮各完成 1,280 笔写入，并核对 320 项任务的领取、检查点和交接事件。下表为基线到候选的 p95，单位毫秒。

| 拓扑与配对 | 整体写入 | Hub A 续租 | Hub B 续租 | Hub A 首屏 | Hub B 首屏 |
| --- | --- | --- | --- | --- | --- |
| 两台物理机 A | 233.7 → 261.6 | 89.7 → 102.1 | 278 → 300.9 | 82 → 84 | 428 → 429 |
| 两台物理机 B | 241.1 → 249.3 | 84.1 → 90.7 | 263.6 → 283.9 | 81 → 84 | 562 → 395 |
| 同机固定延迟 A | 151.1 → 148.6 | 69.4 → 70.5 | 163.6 → 157.2 | 88 → 83 | 262 → 246 |
| 同机固定延迟 B | 148.2 → 148.6 | 73.1 → 74 | 163.2 → 157.2 | 83 → 97 | 245 → 577 |

固定延迟对照的两组远端续租略有改善，整体写入基本持平。真实双机两组远端续租和整体写入均变慢。两组候选的首屏低于 500 ms，100 ms 写入门槛仍未达到。生产保留基线实现，只提交新增仓库规则回归和本次对照记录。真实双机容量仍按 OpenSpec 5.5 和 8.6 验收。

基线提交为 `1d018c06`，Hub 二进制 SHA-256 为 `49ebc06fff48ab0a1b020549d12da1587385006da067bc59a149ab1ac3b7b49a`。仅用于对照的候选为 `c51f3c1ef7c59267cd8d20ffb6b823003f5b2e96657e60a758ad198f446379b1`。

## PostgreSQL 双机项目锁等待诊断

2026-12-08（北京时间）。在两台物理机、PostgreSQL 16.15 SQL 058、局域网 TLS 1.3、低权限运行角色和同步提交的标准夹具中，对写入阶段约每 20 ms 采样一次。采样会话只读取相同角色在验收数据库内的 `pg_stat_activity` 和阻塞 PID。每轮 20 个 Agent、10,000 个任务、1,280 笔写入均完成，320 个任务的领取、检查点和交接事件核对通过。发布运行时代码保持不变。

| 轮次 | 采样次数 | 有阻塞者的等待观察 | 项目行锁等待 | 可追踪根关系 | 远端事务等待客户端 | 写入 p95 | 远端首屏 p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 474 | 1964 | 1964 | 1984 | 1235 | 243.4 ms | 411 ms |
| B | 524 | 3125 | 3125 | 3184 | 1559 | 282.7 ms | 427 ms |
| 已入库采样脚本 | 480 | 2114 | 2113 | 2114 | 1458 | 252.7 ms | 612 ms |

可追踪根关系中，远端根会话处于 `idle in transaction` 与 `ClientRead` 的占比约为 62%、49% 和 69%。同一采样可能有多个等待会话被同一根事务阻塞，跨采样也可能重复观察同一个等待。该计数反映采样时的阻塞关系，不能直接换算成独立请求或网络延迟。复现工具已把 SQL 文字替换为查询类型标签，保留等待状态与拓扑侧别。远端等待客户端的记录覆盖检查点、交接及其他租约写入。现有证据指向缩短事务持锁后等待客户端命令的区间，具体客户端往返、连接调度及提交分布仍需分别测量。

常规验收默认关闭采样。开启后，诊断数据保存在独立 JSON，避免混同无采样的正式验收轮次。三轮诊断的 100 ms 写入门槛仍未通过。OpenSpec 5.5 和 8.6 继续验收。

## PostgreSQL 检查点提交批次复验

2026-12-08（北京时间）。无显式请求 ID 的检查点先批量开始事务并核验凭证，再批量获取项目写锁、从新语句快照检查租约、写检查点和事件并提交。写入与提交在同一次发送中。旧租约与到期凭证没有写入效果。驱动跟踪显示，从 4 次操作减至 2 次。真库约束拒绝时原租约、检查点和项目事件保持一致。丢弃 PostgreSQL 已提交的驱动应答后，存储层将结果标为提交未知，独立连接核对数据库只写入一次。带请求 ID 的检查点仍按原回执事务处理。

两台物理机各运行一个 Hub，使用 PostgreSQL 16.15 SQL 058、低权限角色、局域网 TLS 1.3 直连和同步提交。按基线 A、候选 A、候选 B、基线 B 运行，另外单独运行一组采样诊断。每轮有 20 个 Agent、10,000 项任务、1,280 笔成功写入，并核对 320 个任务各一条领取、检查点和交接事件。下表只含未开启采样的试验，数值为基线到候选的 p95，单位毫秒。

| 配对 | 整体写入 | Hub A 检查点 | Hub B 检查点 | Hub A 首屏 | Hub B 首屏 |
| --- | --- | --- | --- | --- | --- |
| A | 283 → 238.9 | 158.5 → 153.6 | 211 → 115.4 | 89 → 95 | 429 → 428 |
| B | 249.6 → 248.7 | 178.8 → 178.4 | 146.7 → 144.1 | 82 → 82 | 529 → 479 |

采样诊断的基线和候选分别获得 488 和 478 次快照。可追到远端检查点事务、且事务处于 `idle in transaction / ClientRead` 的根阻塞关系从 285 次降为 0 次。该计数可能在多个采样中重复观察同一次事务。诊断轮远端检查点 p95 为 171.0 → 128.9 ms，整体写入 p95 为 251.9 → 267.6 ms。两个未采样候选的首屏均低于 500 ms，整体写入一轮下降、另一轮基本持平。100 ms 写入门槛仍待通过，OpenSpec 5.5 和 8.6 保持待验收。

基线提交为 `cc635c90`，运行时二进制 SHA-256 为 `49ebc06fff48ab0a1b020549d12da1587385006da067bc59a149ab1ac3b7b49a`。候选二进制为 `2176235a2e4b2987b4014516dcb6848977e25f32d5eb09c128d3837a1d4d40a2`。

## PostgreSQL 交接提交批次复验

2026-12-08（北京时间）。带请求 ID 的交接先在一批内开启事务并验证凭证，再将项目行锁、使用新快照的交接写入与提交一并发送。MongoDB 切换后必须登记的提交来源凭证与原回执保持原子性。来源凭证缺失时，数据库拒绝回执写入并回滚任务、检查点、备注、事件及来源记录。真库验证了租约失效、回执拒绝、同键异参和提交应答丢失。提交后丢失应答只读恢复原回执，保留对端后来完成的审批。自动续领仍在第二个独立事务完成。

事务级驱动操作从 4 次降至 2 次。REST 交接包含入口鉴权及详情回读，从 6 次降至 4 次。使用两台物理机、PostgreSQL 16.15 SQL 058、低权限角色、局域网直连 TLS 1.3 与同步提交。按基线 A、候选 A、候选 B、基线 B 运行，另外单独运行一组锁采样诊断。每轮包含 20 个 Agent、10,000 项任务、1,280 笔成功写入，并核对 320 项任务各有一条领取、检查点和交接事件。下表为未开启采样轮次的 p95，单位毫秒，数值为基线到候选。

| 配对 | 整体写入 | Hub A 交接 | Hub B 交接 | Hub A 首屏 | Hub B 首屏 |
| --- | --- | --- | --- | --- | --- |
| A | 232.2 → 225.1 | 66.7 → 48.7 | 150.5 → 102.8 | 85 → 89 | 412 → 479 |
| B | 226.9 → 234.1 | 78.3 → 48.2 | 175.1 → 117.8 | 82 → 82 | 396 → 378 |

诊断的基线和候选分别获得 425 和 401 次锁快照。可追到远端交接事务且处于 `idle in transaction / ClientRead` 的根阻塞关系，从 232 次降到 0 次。该计数可能在多个采样中重复观察同一次事务。诊断轮远端交接 p95 从 157.2 降到 99.9 ms，整体写入从 230.5 降到 225.6 ms。两组未采样候选的远端交接和本地交接 p95 均下降，首屏均低于 500 ms。整体写入仍高于 100 ms，OpenSpec 5.5 和 8.6 继续验收。

基线提交为 `03b060b9`，Hub 二进制 SHA-256 为 `2176235a2e4b2987b4014516dcb6848977e25f32d5eb09c128d3837a1d4d40a2`。候选 Hub 二进制 SHA-256 为 `03ea2febada5bcc535c862130bd4a765197adb48bc81f889087567a87d76a703`。


## PostgreSQL 领单回执与提交合批

在本机 PostgreSQL 16.15、TLS 1.3 的独立临时数据库中使用两个连接池跑领单和租约集成套件，并启用 Go 竞态检测。首次带请求 ID 的指定领单将加密回执写入与 COMMIT 放入同一批次，驱动操作从五次降到四次。排队领单保存首次结果，包括空队列，也使用同一提交批次。回执仍由 Go 使用原密钥和关联数据加密，无需迁移。

- 首次指定领单暂停在回执写入时，另一连接用同一请求 ID 并发领单。两边得到同一租约、尝试号和检查点。数据库只写一条领单事件和回执。
- 模拟服务器已经提交或已经回滚时丢失终态应答。提交后能在另一连接持有项目写锁时取回原结果。已回滚的请求需要显式重试。被接管后的旧请求拒绝返回原令牌。空队列回执在后来建单后仍返回空结果。
- 真库回执约束拒绝写入时，任务保持待领、尝试号保持为零，领单事件和回执均未提交。解除约束后，另一连接按同一请求首次成功领单。

本轮为本机双连接池合同复验，双机容量及首屏指标待新地址确认后复测。OpenSpec 2.2、2.3、5.5 和 8.6 保持开放。


## PostgreSQL 任务写入失败与回执提交

在本机 PostgreSQL 16.15、TLS 1.3 的独立数据库中，使用两个连接池运行领单、租约与任务写入集成测试。三套均启用 Go 竞态检测。

基线 `70adad1f` 的回执表约束拒绝写入后，另一连接读取到的任务仍是旧版本，但存储方法会同时返回数据库错误与未提交的新任务视图。候选返回空任务视图和原数据库错误，另一连接仍读取旧版本。任务事件总数与成功提交的次数一致。该测试在基线失败，在候选通过。

任务编辑、备注、释放、检查点和心跳共用的写入路径，将最终回执插入与 COMMIT 交给同一驱动批次。测试测得带键首次编辑从 12 次驱动操作降到 11 次，检查点和带进度心跳从 10 次降到 9 次，指定领单保持 4 次。无数据库迁移。

真实提交或回滚后分别丢弃驱动应答。提交后恢复首次编辑结果，保留之后在另一连接提交的版本。回滚后只返回 `COMMIT_UNKNOWN`，撤销凭证后返回 `UNAUTHORIZED`。并发相同请求在项目锁后复核原回执。改参仍返回 `CONFLICT`。

本轮范围为本机真库的事务与回执合同，尚未测量跨机器写入延迟。OpenSpec 2.2、2.3、5.5 和 8.6 继续验收。


## PostgreSQL 任务写入授权批量读取

任务写入及其回执对账在同一条 SQL 中锁定并读取凭证、Agent 和项目授权。Owner 仍由当前凭证对应的 Owner 记录识别。其余凭证继续校验通道、操作、项目、角色及有效期。项目锁后的再次查重和提交后对账继续使用原事务边界。

本机 PostgreSQL 16.15 TLS 双连接池实测。首次带请求 ID 的编辑从 11 次降至 9 次驱动操作，检查点和带进度心跳从 9 次降至 7 次。两个连接池并发提交同一请求只产生一次写入，后续读取可恢复首次回执。

一条写入在项目授权锁前等待，另一连接将授权降为只读。等待结束后返回 `FORBIDDEN`，没有进入任务变更。原回执也无法以降权后的身份取回。只允许指定任务和 REST 的凭证可重放该任务的写入回执，在 MCP 通道和另一任务均被拒绝。提交后应答丢失及 Agent 撤销场景通过复验。

本轮计数来自本机真库。跨物理主机容量门槛及端到端尾延迟继续验收。


## PostgreSQL 普通续租启动与授权合批

无请求 ID 的续租将 BEGIN 与已存在的凭证及项目授权查询放入一个驱动批次。续租和详情读取使用原 SQL，仍在 Go 解码租约及详情之后提交。普通续租、带进度续租和返回任务详情的续租都从四次驱动操作降到三次。

PostgreSQL 16.15 TLS 真库的两个连接池验证租约仍按数据库时间过期，带进度请求仍只记一条进度事件，只有续租权限的凭证不能借续租读取任务详情。故障夹具写入不能按检查点类型解码的 JSON 后，详情续租返回解码错误，并保留原租约有效期及 Agent 活动信息。没有新增迁移。

在一台机器的两个 Hub 进程上，以基线 A、候选 A、候选 B、基线 B 的顺序执行标准容量夹具。PostgreSQL 使用 `verify-full` TLS、运行期角色、启动审计和同步提交。每轮通过 20 Agent、万任务看板及 1,280 笔写入，核对 320 项任务的领单、检查点与交接事件。

| 同机对照 | 续租 p95 | 混合写入 p95 | 看板首屏 p95 |
| --- | --- | --- | --- |
| A | 41.9 → 41.8 ms | 40.9 → 41.5 ms | 89 → 82 ms |
| B | 41.8 → 41.8 ms | 42.0 → 41.8 ms | 83 → 82 ms |

同机续租 p95 基本持平。基线提交为 `1615bcf4`，二进制 SHA-256 为 `c2ddec06c74efd15d4fb92ee1cddf58ba707d20c9135cc7c9f8942eb9877f69a`。候选二进制 SHA-256 为 `2b3227d11978d5c5bba39298befde0d446b2a51ed2c0a0e7e3a8d98bb31d968c`。OpenSpec 5.5 和 8.6 的双机容量继续验收。


## PostgreSQL 领单启动与授权合批

带请求 ID 的 PostgreSQL 领单将 BEGIN、当前凭证和项目授权、已提交回执的初查放入同一个驱动批次。回执未命中时，仍在取得项目锁后以新快照检查。加密回执写入与 COMMIT 继续同批发送。首次指定领单真库测得从四次驱动操作降至三次，无新增迁移。

本机 PostgreSQL 16.15 TLS 两个连接池启用 Go 竞态检测。相同请求并发返回原租约，只有一个事件与回执。等待项目锁时凭证过期则拒绝领单。提交或回滚后丢失应答的对账、回执约束失败时整体回滚、空队列回执及旧租约接管场景均通过。

标准容量夹具按基线 A、候选 A、候选 B、基线 B 顺序在同机两个 Hub 进程运行。数据库使用运行期角色、启动审计、`verify-full` TLS 和同步提交。每轮使用 20 个 Agent 和万任务看板，核对 1,280 笔写入及 320 项任务的领单、检查点与交接事件。

| 同机对照 | 指定领单 p95 | 混合写入 p95 | 看板首屏 p95 |
| --- | --- | --- | --- |
| A | 53.5 → 51.0 ms | 46.1 → 44.4 ms | 89 → 82 ms |
| B | 66.3 → 50.4 ms | 59.7 → 42.6 ms | 83 → 84 ms |

基线提交为 `6b82c3c9`，Hub 二进制 SHA-256 为 `2b3227d11978d5c5bba39298befde0d446b2a51ed2c0a0e7e3a8d98bb31d968c`。候选 Hub 二进制 SHA-256 为 `fa496ef25bad2c73abf2cf202856722f675378a0dde96b0d85f6100b89aeb7f6`。OpenSpec 5.5 和 8.6 的双机容量继续验收。


## MongoDB 续租与在线状态合批对照

同机 MongoDB 8.0.32 三个成员运行 TLS 副本集。每轮先终止主节点，确认剩余成员选出新主节点，再运行两个 Hub。基线 A、候选 A、候选 B、基线 B 均保持多数派日志持久化。每轮完成 20 个 Agent、万任务首屏及 1,280 笔写入，核对 320 项任务的领单、检查点和交接事件。

候选复用 MongoDB 的有序跨集合 `bulkWrite`，将 Agent 活动与续租从两条写命令合为一条。驱动测试确认回执和事件留在原事务。批量响应少一项时回滚。模拟旧主节点拒绝命令后，先中止原事务再走原写入路径。真库计数每轮从 960 增至 1,280 次批量命令，对应 320 次续租。

| 同机切主对照 | 续租 p95 | 混合写入 p95 | 写入冲突 |
| --- | --- | --- | --- |
| A | 35.4 → 44.2 ms | 123.1 → 139.3 ms | 1,087 → 1,304 |
| B | 36.4 → 35.8 ms | 100.9 → 113.7 ms | 979 → 1,086 |

候选两轮混合写入均超过 100 ms。保留当前生产路径，候选及驱动测试只作为容量实验。基线为 `bccc63b9`，Hub 二进制 SHA-256 为 `fa496ef25bad2c73abf2cf202856722f675378a0dde96b0d85f6100b89aeb7f6`。候选二进制 SHA-256 为 `be404ef01b03d460d5f0381dbc1165bc7a6502a9fcbea54cbfcea582394f34b1`。OpenSpec 6.5 与 8.6 的容量及跨物理主机验证继续开放。[MongoDB 8.0 bulkWrite](https://www.mongodb.com/docs/v8.0/reference/command/bulkwrite/)


## PostgreSQL 回执拒绝后不返回未提交结果

在 PostgreSQL 16.15 TLS 上为指定的批量建单请求增加回执约束。插入回执失败后，数据库回滚任务和项目事件。基线 `1639bf57` 同时返回数据库错误和两个已回滚任务的 ID。复验用两个连接池核对错误、返回值和可见状态。

修复后，使用共同回执恢复函数的事务仅在提交成功或从独立快照确认原回执后返回业务结果。数据库明确拒绝时返回零值和原错误。请求取消或无法确认提交时保留此前的错误和对账规则。失败的批量建单不返回任务 ID，另一连接观察到任务清单为空且项目游标未推进。解除约束后，使用原请求 ID 建单，一次提交两个任务、依赖和事件。另一连接可以重放同一组已确认 ID。

该复验覆盖批量建单回执拒绝及重试。通知渠道和其余业务命令仍按 OpenSpec 2.2、2.3 的验收条件继续核对。


## MongoDB 双机和三机拓扑报告门禁

认证及多数派夹具现在可以为 SSH 双机和三机报告生成独立的主机放置证据。每轮从参与测试的机器读系统标识，在内存中使用随机密钥生成指纹。报告保存指纹与成员、Hub 的位置。两台机器的成员分布为 A、B、B，三台则为 A、B、C。两个 Hub 始终在 A。

两种验证配置检查成员及 Hub 位置、指纹是否各不相同、主节点切换及恢复后的多数派证据。MongoDB 8.0.32 报告还要匹配 Wire 25。测试覆盖重复指纹、缺少指纹、错误的成员位置、错误的故障位置、缺少多数派证据和改写拓扑名称的情况。托管 CI 聚合仍接受原来的同机证据集。

本机以 MongoDB 8.0.32 和 X.509、SCRAM 实际终止主节点，验证失去多数派返回 HTTP 503，恢复后按原请求 ID 写入一次。七项存储合同通过，原同机校验通过。将该真库报告交给双机门禁会被拒绝。新格式的真实 SSH 双机和三机报告、生产网络隔离和容量仍待验收。


## PostgreSQL 双机容量报告独立校验

局域网直连夹具成功后，独立校验器读取保存的 JSON。核对两个 Hub 的身份指纹、数据库 TLS、运行角色、启动审计和同步提交。标准轮次使用 20 个 Agent 和 10,000 项任务。校验合计 1,280 笔写入、每个 Hub 640 笔写入、320 项任务的已提交事件，以及两个看板的五次首屏样本、分页和全量搜索。

验收使用现行 100 ms 与 500 ms 门槛。合计写入及每台 Hub 写入均须低于 100 ms。两个看板均须低于 500 ms。测试覆盖同机冒充双机、缺少 TLS、缺失事件、部分成功、只看总体 p95 和篡改阈值。

用此前 PostgreSQL 16.15 的两份真实局域网直连报告复验。候选两轮混合写入 p95 为 225.1 和 234.1 ms。远端 Hub 写入 p95 为 237.2 和 253.9 ms。两轮本地与远端看板均低于 500 ms，写入和事件计数均完整。校验器拒绝两份报告。另用此前 44.4 ms 的同机报告复验，校验器拒绝缺少另一个主机及其首屏证据的记录。新版本的物理双机容量仍待验收。


## ScyllaDB 大批量建单回执批读

原批量建单回执由已提交根中的回执头和各任务结果组成。核对请求摘要与结果计数后，Hub 在同一个固定根上批量预读各任务结果路径。沿用节点摘要校验、请求原顺序和待提交批次的视图。新建任务流程仍通过原有保护和提交。批量预读失败时返回错误，原回执不会被改写。

在同机三成员 TLS、RF3 的 ScyllaDB 2025.1.17 真库上，先提交 64 项带依赖的任务，再由独立连接重放。使用相同节点缓存的逐条基线调用了 220 次单节点读取。实际重放调用 37 次单节点读取、8 次批读。批读可包含多个分区查询。这组计数衡量适配器读调用。重放返回与首次响应相同的任务 ID、依赖和顺序，改参返回 `CONFLICT`，项目保留 64 条建单事件，没有再次发布提交根。

同时通过真库发布边界和建单保护重试两项复验。另一组三成员 TLS、RF3 双 Hub 通过 7 项共享存储合同，0 失败、0 跳过。本轮改动覆盖大批量建单的回执读取。20 Agent 热点写入 p95 和跨物理主机容量仍需按 OpenSpec 7.6 验收。


## 新地址双 Mac 协作与 PostgreSQL 容量复验

使用两台独立 Apple Silicon Mac。远端 SSH 主机密钥与原登记一致。两台机器使用同一构建，上传和执行前均核对 SHA-256。连续两次 SFTP 上传未能在时限内完成。将裁剪调试符号后的二进制压缩为 13.9 MB，再通过 SSH 上传，22 秒完成。协作和容量夹具各自复用经过校验的二进制。测试 Go 源码提交为 `9af7317d`，二进制 SHA-256 为 `b68e02b3e61ff785a68fd137f2afdcdd27b5ad1e695095365f4aef2b8e1dd030`。

SQLite Hub 双机验收完成原 Agent 并发争用、掉线、检查点续接、独立审核和清单回写。测试租约设置为 20 秒，心跳为 5 秒，回收间隔为 1 秒。B 在 20.182 秒后接手。旧租约写入返回 HTTP 409 `LEASE_LOST`。审核确认第 2 次尝试，`tasks.md` 只勾选获批项。两台 Agent 还验证共享记忆两个版本、固定规则版本和本地规则或记忆备份脱敏。

PostgreSQL 16.15 SQL 058 位于 A，B 使用局域网 TLS 1.3 直连数据库。20 Agent 的 1,280 笔写入全部成功，核对 320 项任务的领单、检查点和交接事件。混合写入 p95 为 539.7 ms，A、B 各为 81.7 和 621.3 ms。两个看板首屏 p95 为 87 和 5,077 ms，两端通过分页和全量搜索。B 最慢首屏的启动请求耗时 5,026 ms，其中首字节 4,568 ms、下载 458 ms。首字节时间包含 Hub、数据库和传输等待，当前数据未进一步定位各段。

独立校验器因总体写入、远端写入及远端首屏超出门槛拒绝报告。双机协作合同通过。PostgreSQL 生产容量及 OpenSpec 5.5、8.6 继续验收。

## MongoDB 混合平台故障夹具与本机回归

SSH 夹具按对端操作系统及架构选择本机保存的 `mongod`，解压后验证文件摘要和发布版本。不同操作系统仍需同一 MongoDB 发布版本。已有 SSH 主连接可以按对端分别配置。配置测试使用模拟 SSH，覆盖两架构选择、借用连接清理及拒绝异版本。报告验证器覆盖版本与引擎不匹配、缺失版本和同一主机的架构不一致。

用本机三个 MongoDB 8.0.32 TLS 成员和两个原 Hub 跑通失主、多数派丢失及恢复。丢失多数派时返回 `503 STORAGE_UNAVAILABLE`。成员恢复就绪后，两个 Hub 分别用 11 和 14 ms 恢复读服务，随后用原请求 ID 完成写入并跨 Hub 重放，确认只生成一个项目。七项本机存储合同通过，0 失败、0 跳过。本机真库证据覆盖多数派恢复，混合物理主机运行和目标部署网络仍由 6.1、6.5 验收。

## PostgreSQL 键控续租与检查点合批

用 pgx 在同一批次启动事务并读取凭证授权。带请求 ID 的续租和检查点把租约写入与详情读取放在同一次发送中，详情查询仍是后续 SQL 语句。项目写锁、租约世代校验和持久回执沿用原事务。客户端成功解码详情后才提交。

本机 PostgreSQL 16.15 校验 TLS 服务端证书。存储层驱动跟踪中，首次带请求 ID 的续租与检查点各从 7 次操作降到 5 次，首次带请求 ID 的任务编辑从 9 次降到 8 次。覆盖跨连接回执重放、旧租约拒绝和故障回读。损坏的检查点详情使带请求 ID 的续租回滚，租约及在线设备标记保持原值，未生成成功回执。

上述计数来自存储层跟踪。标准双机容量夹具的续租和检查点使用无请求 ID 路径。真实双机写入及首屏容量仍按 5.5 和 8.6 验收。

## PostgreSQL 领单断连对账合并

领单提交结果未知时，使用新的可重复读事务。在同一条 SQL 核对当前凭证、项目授权、数据库时间和原加密回执，再验证回执对应的租约仍有效。缺少回执时保持原提交结果未知，等待按相同请求 ID 重新发起。存储冻结后也复用该查询确认原回执。

在本机 PostgreSQL 16.15 TLS 真库注入提交应答丢失。数据库已提交后，用独立连接锁住对应项目行。原请求仍能返回正确的任务、租约代次和尝试号，另一连接也能在锁释放前重放相同租约，数据库只有一条领单事件。同一故障测试的基线和候选均使用 3 次驱动操作完成首次写入，随后自动对账从 6 次降为 4 次，总计从 9 次降为 7 次。

该记录覆盖 OpenSpec 2.2 和 2.3 的 PostgreSQL 领单故障分支，正常写入容量仍由 5.5 和 8.6 验收。

## PostgreSQL 双机功能与容量分开复核

同一份双机报告可用 `--functional-only` 校验。须核对两台物理主机、局域网 TLS、低权限运行角色、同步提交、1,280 笔写入、320 个任务各自的领取、检查点和交接事件，以及两端看板的分页、搜索和有效延迟样本。默认校验继续判定整体与各实例的 100 ms 写入 p95、两端 500 ms 看板首屏 p95。

三份既有物理双机报告通过功能校验。整体写入 p95 为 539.7、515.6 和 588.3 ms，远端首屏 p95 为 5,077、777 和 1,228 ms，默认容量校验均未通过。第三轮开测前的 ICMP 往返样本范围为 5.440 至 126.721 ms，30 个探测全部返回。另有项目行锁采样显示远端事务持锁等待客户端。两种证据分别反映链路波动和应用事务临界区，同一轮缺少与数据库命令同步的链路观测，暂不能量化各自贡献。

功能结果与容量结果分别登记。链路异常时保留功能证据与性能样本，在正常目标网络复验容量。

## PostgreSQL 检查点提交后详情合批

普通 Agent 的无请求 ID 检查点把写入、COMMIT 和后续详情读取放在同一个 pgx 批次。详情在 COMMIT 之后取得新的授权与数据快照，此时已释放项目写锁。详情读取失败时保留已提交写入。受精确权限约束的 Agent 继续沿用原入口。

本机 PostgreSQL 16.15 TLS 竞态测试与切换回执回归通过。真库核对更新后的检查点、租约、备注和依赖，带详情从 3 次数据库操作降至 2 次。无详情读取权限的事务在详情阶段返回 `FORBIDDEN`，保存的检查点和事件仍可由授权连接确认。

同机双 Hub 以基线 A、候选 A、候选 B、基线 B 顺序完成四轮。Hub B 至 PostgreSQL 链路在两个方向分别施加固定 2 ms 延迟，使用低权限角色、同步提交与 `verify-full` TLS。每轮 20 Agent、10,000 项任务、1,280 笔成功写入，核对 320 项任务各自的领取、检查点、交接事件。两个看板均通过分页、搜索和首屏 500 ms 门槛。

| 对照 | Hub B 检查点 p95 | 整体写入 p95 | Hub B 首屏 p95 |
| --- | ---: | ---: | ---: |
| A | 55.1 → 42.8 ms | 127.7 → 125.2 ms | 234 → 229 ms |
| B | 58.4 → 45.4 ms | 128.4 → 124.8 ms | 246 → 212 ms |

固定延迟条件下远端路径仍使整体写入超出 100 ms，双机容量继续验收。基线提交为 `4b485650`，Hub SHA-256 为 `3971f121e03996672825a5b207bac71d0616f6882b93b54f98ffa69b4d64f55a`。候选 Hub SHA-256 为 `4c2dbce2877883d57a3c94b749644c8dc2b3df969a996e1a3af731bbb3239cc7`。

另以相同顺序执行四轮同机数据库直连，整体写入 p95 依次为 155.7、43.4、42.5 和 44.3 ms，首屏 p95 依次为 127、80、80 和 81 ms。第一轮基线已完成全部写入和事件，因写入延迟退出失败，原因未定位。其余三轮通过读写门槛。保留四轮结果及固定延迟对照。

## MongoDB 到期租约批量回收

持有项目写入栅栏后，按原有截止时间和任务 ID 顺序读取到期任务。一次推进项目游标、批量插入过期事件并批量更新任务。租约回收、原检查点、尝试上限和 Runner 占用判断沿用原合同。批次首条事件仍保存断连对账标记，项目游标、任务状态和事件在同一多数派事务提交。

同机 MongoDB 8.0.32 三成员 TLS 真库监测两笔到期租约，原来每笔分别推进游标、发布事件、更新任务，候选合计只发送三个对应的写命令。驱动确认提交后注入应答丢失，另一连接取得新租约，原调用仍能回读到原批次的两笔，后续接手保持有效。另一工作进程提交的同类事件不能作为原请求的提交证据。该复验推进 OpenSpec 2.2、2.3，团队物理拓扑和容量继续按 6.1、6.5 验收。

第二条到期事件与预置记录冲突时，第一条事件、项目游标和两项任务均未提交。移除冲突后，另一连接成功回收两笔。相同源码另通过同机三成员 X.509、SCRAM 认证与多数派失效恢复复验。多数派恢复后两个原 Hub 分别用 34 和 42 ms 恢复读取，原请求重试只写入一次。独立报告校验确认七项合同通过，0 失败、0 跳过。

## ScyllaDB 热点写入功能独立复核

`scylladb-hotspot` 核对三成员 TLS/RF3、七项基础合同、两 Hub 各 40 笔写入、合计 80 笔确认、持久化和重放，以及三节点 CAS 指标和有效延迟样本。`scylladb-capacity` 继续要求整体及两 Hub 的写入 p95 均低于 100 ms。

同机三成员真库留存报告通过热点功能校验。整体 p95 为 716 ms，两 Hub 分别为 745.04 和 511.25 ms，同一报告被容量门禁拒绝。跨物理主机和目标负载容量仍由 7.6 验收。

## ScyllaDB 热点建单扩大批次

每个租户建单批次的请求上限由 4 提到 8，草稿上限仍为 64。基线为 ae6928de。使用 ScyllaDB 2025.1.17 同机三成员 TLS、RF3，按共享、独立、独立、共享的顺序分别执行两版。每轮 20 Agent 的 80 笔写入全部确认、持久化并验证原回执及创建事件。

共享队列两组 p95 为 114.0 → 84.1 ms 和 121.1 → 90.0 ms。独立队列两组为 280.1 → 247.3 ms 和 361.9 → 267.8 ms，提交头冲突分别为 10 → 2 和 5 → 5。建单队列竞态测试通过。独立双 Hub HTTP 和物理拓扑容量仍待 7.6 验收。

## ScyllaDB 热点批次双 Hub HTTP 对照

在同机三成员 TLS/RF3 真库上以两个独立 Hub 运行 HTTP 标准热点负载，按 4 请求基线 A、8 请求候选 A、候选 B、基线 B 顺序执行，各轮使用独立 keyspace。四轮均通过七项存储合同和 80 笔确认、持久化与重放核验。另一次候选单独运行的混合写入 p95 为 633.5 ms。

配对 p95 分别为 595.8 → 601.2 ms 和 489.2 → 798.7 ms。三节点协调器 CAS 写计数分别为 3185 → 3154 和 2748 → 2773。两组候选均未达到 100 ms 且尾延迟升高，恢复 4 请求上限。先前 CQL 诊断仍保留。跨物理主机容量继续由 7.6 验收。

## ScyllaDB 热点 HTTP 鉴权耗时

设置 MANTIS_SCYLLADB_HTTP_TIMING=1 与 MANTIS_SCYLLADB_HTTP_HOTSPOT=1 后运行双 Hub 存储合同。夹具只在建单响应采集服务端鉴权时长。以每个 Hub 端到端耗时最慢的 4 笔成功请求为样本，比较鉴权与其余端到端开销。同机三成员 TLS/RF3 真库中，Hub A 两项均值为 75.14 和 149.66 ms，Hub B 为 74.63 和 565.62 ms。其余耗时包括处理、排队、数据库与传输，尚需进一步拆分。

整体 p95 为 631.05 ms，80 笔写入均持久化并成功重放，七项存储合同通过。默认容量门槛继续使用 100 ms，OpenSpec 7.6 保持待验收。

## ScyllaDB 双 Hub HTTP 排队耗时

沿用 MANTIS_SCYLLADB_HTTP_TIMING=1，将同一 HTTP 请求的鉴权、进批排队和批次发布分段记录。批次发布包含进入批次后的准入、规划、暂存、提交和清理。按每个 Hub 最慢的 4 笔成功请求计算均值：Hub A 的鉴权、排队、发布和其余耗时分别为 76.02、112.01、68.56、3.02 ms；Hub B 为 84.17、523.06、32.49、3.22 ms。Hub B 样本约 81% 的时间用于排队。

同机三成员 TLS/RF3 真库，两个独立 Hub 各完成 40 笔写入，80 笔全部持久化并成功重放，七项合同通过。整体 p95 为 633.3 ms，100 ms 容量仍待验收。这组数据确认排队占比，尚未确定哪些前序批次或重试造成等待。

## ScyllaDB 热点前序批次等待

扩展双 Hub HTTP 计时，用各进程的单调时钟记录批次起点和发布耗时。按批次去重，计算慢请求等待区间与本地前序批次发布区间的重叠。统计重复固定租户头的批次，同一批次的完整重叠时间包含首次尝试和后续尝试。

三成员 TLS/RF3 真库，两端各 40 笔成功写入，每端取端到端最慢的 4 笔。Hub A 平均排队 178.24 ms，与前序发布重叠 178.21 ms，其中重复固定租户头的批次重叠 64.70 ms。Hub B 分别为 205.01、204.99、182.94 ms。整体 p95 439.37 ms，80 笔全部持久化并重放，七项存储合同通过。不同运行轮次的数值波动仍存在，100 ms 容量继续验收。

## ScyllaDB 服务端容量口径

双 Hub 热点报告单独记录端到端与 Hub 服务端延迟。服务端计时从认证中间件接收请求开始，到业务处理返回、响应编码前结束。包含认证、读取请求体、排队、业务逻辑及数据库读写和提交，Hub 至数据库调用等待也在此区间。客户端到 Hub 的传输、响应编码和下载只体现在端到端报告。二者差值不能单独归因于网络。100 ms 门槛只校验整体和两端服务端 p95。旧报告仍可用作热点功能证据，容量验证要求服务端样本。

真库两端各完成 40 笔，80 笔全部持久化并重放，七项存储合同通过。端到端 p95 为 569.4 ms，服务端整体 p95 为 566.1 ms，两端分别为 163.83 与 566.24 ms。当前容量未达标源于服务端样本超标。校验测试覆盖端到端超标但服务端达标、缺少服务端样本和服务端超标。

另以两组 HTTP 对照试验连续冲突后加长退避。p95 分别为 601.7 → 672.7 ms、527.5 → 503.8 ms，四轮各确认并重放 80 笔，保留现行退避。该对照使用历史端到端口径。

## PostgreSQL 服务端写入容量口径

领单、心跳、检查点和交接从 Hub 接到请求开始计时，覆盖请求读取、鉴权、业务逻辑、数据库等待和提交，截止到准备编码成功响应。报告保留客户端端到端耗时。100 ms 写入门槛按整体和各 Hub 服务端样本判定，500 ms 浏览器首屏仍为独立指标。旧双机报告可用于功能复核，容量校验要求完整服务端样本。

PostgreSQL 16.15 TLS 同机双 Hub 真库完成 1,280 笔写入和 320 项任务事件核对。服务端整体 p95 47.6 ms，两 Hub 为 45.3 和 49.6 ms。端到端整体 p95 47.9 ms，首屏 p95 89 ms。校验器回归覆盖客户端耗时超标而服务端达标、缺少服务端证据和服务端超标。真实双机的新口径结果仍待验收。

## MongoDB 与 SQLite 服务端写入容量口径

共用容量夹具按 Hub 接收请求至完成业务和数据库提交、准备编码响应的时长核对 100 ms 写入 p95。客户端端到端时间单列。MongoDB 8.0.32 同机三成员 TLS 实际切主后，整体服务端 p95 119.6 ms，两 Hub 为 111.8 和 123.3 ms，端到端整体 120.2 ms，首屏 146 和 132 ms。服务端写入仍超标。SQLite 同机双 Hub 的服务端 p95 16.2 ms、端到端 p95 16.5 ms、首屏 99 ms，通过当前同机门槛。两轮均完成 1,280 笔写入，并核对 320 项任务的领取、检查点和交接事件。物理多机和目标负载仍由相应 OpenSpec 项验收。

## MongoDB 写冲突退避的 HTTP 实测

MongoDB 8.0.32 同机三成员 TLS 切主后，两个 Hub 完成 1,280 笔写入及 320 项任务的事件核对。服务端整体 p95 为 98.1 ms，两 Hub 为 97.4 和 98.1 ms，端到端整体为 98.7 ms。前一轮同口径为 119.6 ms，本次计时只增加观测，不能据此承诺稳定达标或跨主机容量。

每类取服务端最慢的 32 笔。领单、检查点和交接平均退避分别为 38.34、33.19 和 50.23 ms，对应服务端总耗时均值 123.17、110.31 和 136.83 ms。心跳退避均值为 0.59 ms。观测只涵盖冲突后的实际退避等待，事务回滚、读取和再次提交另计。定向竞态测试确认六次冲突对应六次退避观测。

## PostgreSQL 客户端延迟与门禁对照

使用 ee37bafd 构建，在同机双 Hub、PostgreSQL 16 TLS 夹具中，仅在负载客户端读完每次写入响应后附加 150 ms 等待。两 Hub 完成全部 1,280 笔写入，320 项任务的领取、检查点和交接事件完整。端到端 p95 为 178.9 ms，服务端整体 p95 为 26.7 ms，两 Hub 分别为 26.0 和 27.2 ms，首屏 p95 为 83 ms。容量写入断言通过。

附加等待也降低了闭环负载的请求到达速率。这组证据用于验证客户端耗时不触发服务端写入门槛，物理双机容量仍需独立验收。

## PostgreSQL 服务端原始样本复核

报告保存 1,280 条服务端写入样本，只包含 Hub 序号、操作名和耗时。容量校验独立复算整体和各 Hub 的 p95，检查各 Hub 四类操作各有 160 笔。既有功能报告继续使用功能校验。回归覆盖样本缺失、Hub 序号无效、操作分布错误和汇总超标。

PostgreSQL 16 TLS 同机双 Hub 复测共 1,280 笔成功写入，服务端 p95 为 42.0 ms，两 Hub 为 41.1 和 42.0 ms。严格校验复算样本和 p95 一致，报告仍因同机拓扑及缺少远端看板证据无法通过物理双机验收。

## ScyllaDB 服务端原始样本复核

热点报告保存 Hub 序号与单笔服务端耗时。容量校验从 80 条原始样本复算整体和两个 Hub 的 p95，每个 Hub 要求 40 条。热点功能校验仍可核对既有报告。回归覆盖缺少原始样本、Hub 样本不均及汇总与原始样本不符。

同机三成员 TLS/RF3 真库完成 80 笔持久化与重放，七项合同通过。重新计算确认服务端整体 p95 为 505.82 ms，两个 Hub 分别为 501.57 和 513.18 ms。容量门槛仍待达标。

## MongoDB 刷盘间隔的服务端容量复验

同一构建 eb59e758，依次运行 100 ms 两轮和 5 ms 两轮。每轮重建同机 MongoDB 8.0.32 三成员 TLS 副本集，实际停止主节点并完成重选。保留多数派日志确认。两个 Hub 各承担十个 Agent，共 1,280 笔成功写入，核对 320 项任务的领取、检查点和交接事件。两个看板均通过首屏、分页和搜索。

| 配置与轮次 | 服务端整体 p95 | Hub A p95 | Hub B p95 | 写入门槛 |
| --- | ---: | ---: | ---: | --- |
| 100 ms A | 99.0 ms | 104.3 ms | 96.6 ms | 未通过 |
| 100 ms B | 97.8 ms | 119.4 ms | 95.6 ms | 未通过 |
| 5 ms A | 96.6 ms | 98.6 ms | 94.3 ms | 通过 |
| 5 ms B | 97.7 ms | 99.5 ms | 92.8 ms | 通过 |

5 ms 两轮均通过同机服务端门槛，最接近门槛的一端只余 0.5 ms。此次按配置分组顺序运行，未做交替对照。保留现有生产默认值。目标部署、长时间负载和物理故障域仍需确认。

## MongoDB 服务端原始样本复核

同机三成员 MongoDB 容量报告记录每笔写入的 Hub 序号、操作名和服务端耗时。独立校验同时核对实际切主、TLS 快照、日志确认、存储版本、320 项任务事件以及两个看板，从 1,280 条原始样本复算整体和各 Hub p95。历史四份刷盘对照报告均通过功能模式。

本轮 5 ms 刷盘间隔真库切主后，1,280 笔写入完成。独立校验复算整体为 94.6 ms，两 Hub 为 93.3 和 104.2 ms。容量因单个 Hub 超标未通过。测试覆盖 MongoDB 和 PostgreSQL 拓扑误用、切主后日志参数不一致及关闭多数派日志确认。

## ScyllaDB 业务提交与恢复合同复验

在 23d29ab3 的存储实现上使用同机三成员 TLS/RF3 真库复验九项合同。覆盖任务、回执和事件在同一租户提交头发布，领单、Runner 终态及出站认领或释放的应答丢失，Runner 控制和 OpenSpec 导入后的头推进，源冻结后的 OpenSpec 重放，以及后台租约和注册过期。定向筛选和固定入口各跑一轮，均为 9 通过、0 失败、0 跳过。

固定入口为 `bash e2e/mantis/scylladb-team-atomicity.sh --recovery-contracts`。它要求九项均有实际通过结果。证据覆盖 2.2、2.3 的 ScyllaDB 子集，其他领域及生产容量继续验收。

## ScyllaDB 通知源 Hub 重启复验

在同机三成员 TLS/RF3 真库中，执行平台持久化审核通知后故意截断 HTTP 应答，随后停止并启动新的源 Hub 进程。中继使用新 Hub 地址、原项目和本地游标文件重试。错误回执仍被拒绝，合法回执后才推进游标，归档重放未创建新的出站记录。执行平台由另一实例接力，受控钉钉适配器只发送一次。

ScyllaDB 端到端用例通过，用时 8.81 秒。共享启动逻辑同时通过 SQLite 通知中继回归。本轮验证进程重启和受控通知送达，真实企业通道与跨主机故障域继续验收。

## MongoDB 切主和通知源 Hub 重启

MongoDB 8.0.32 三成员 TLS 真库先实际终止主节点并选出替代节点。执行平台保存审核通知后截断 HTTP 应答，再重启源 Hub。中继恢复同一回执并推进游标，受控钉钉适配器只发送一次。端到端用例通过，用时 5.61 秒。企业通道实际送达仍需单独验收。

## 服务端写入门槛的原始样本分布

服务端耗时达到或超过 100 ms 的样本数按 Hub 核对。PostgreSQL 同机轮次为 0/640 和 1/640。MongoDB 5 ms 刷盘切主复测为 25/640 和 33/640，对应较慢 Hub p95 104.2 ms。ScyllaDB 同机三成员双 Hub 热点轮次为 26/40 和 24/40，对应 p95 501.57 和 513.18 ms。两引擎的负载分别为混合写入和热点建单，样本不能直接用于比较引擎通用性能。

## PostgreSQL 与 MongoDB 分操作容量样本复核

独立校验器从原始服务端样本复算领单、心跳、检查点和交接的 p95，覆盖整轮及各 Hub。定向回归拒绝汇总正确、但分操作 p95 与样本不一致的报告。重验既有 PostgreSQL 同机样本与 MongoDB 切主样本，分操作数据均吻合。前者仍缺独立主机和远端看板证据，后者仍有一个 Hub 写入 p95 为 104.2 ms。

## MongoDB 领单前置任务批读

在原项目事务中读取有效依赖边，随后使用现有批读查询核对前置任务状态。两项依赖的回归从三次查询减至两次。缺失前置任务视为未满足，继续校验任务坐标及项目的审核解锁规则。定向竞态测试、MongoDB 包测试以及 MongoDB 8.0.32 三成员 TLS 切主和七项 HTTP 存储合同通过。该改动覆盖有依赖的任务，标准无依赖压测的 100 ms 容量仍待验收。

## ScyllaDB 压测节点资源对照入口

三成员夹具支持配置每节点分片和内存，热点报告记录启动参数。Mac 同机真库以每节点 2 个分片、1536 MiB 验证入口，七项合同通过，80 笔写入全部持久化并成功重放，整体服务端 p95 为 654.26 ms。该轮验证配置和报告链路，专用 Linux 对照和跨主机容量仍待验收。

### Mac 同一构建的资源对照

新增默认资源基线，与每节点 2 分片、1536 MiB 的既有轮次核对同一二进制 SHA-256。每轮均通过七项存储合同，确认、持久化并重放 80 笔热点写入。

| 每节点资源 | 整体服务端 p95 | Hub A / B p95 | 三节点 CAS 写次数 | Hub B 最慢四笔平均排队 |
| --- | ---: | ---: | ---: | ---: |
| 1 分片、1280 MiB | 708.20 ms | 353.32 / 708.39 ms | 3221 | 403.74 ms |
| 2 分片、1536 MiB | 654.26 ms | 187.68 / 654.55 ms | 2725 | 555.85 ms |

每种配置各一轮，且同时改变分片与内存。两轮都未达到 100 ms，慢端的尾部排队仍是主要问题。专用 Linux 服务器上的重复对照及物理故障域尚待验收。

固定每节点 1 分片，仅将内存从默认的 1280 MiB 提高到 1536 MiB，再用相同二进制跑两轮。整体服务端 p95 为 682.64 和 609.69 ms，较慢 Hub 分别为 682.80 和 609.88 ms。三节点 CAS 写次数分别为 3378 和 2980。两轮各有 80 笔写入完成持久化及重放，七项合同均通过。慢端在两轮之间互换，慢端最慢四笔的平均排队分别为 261.18 和 525.21 ms。对照仍在 Mac Docker 上，默认基线只有一轮，不能由此确定内存的独立收益。

## ScyllaDB 热点单写入 Hub 诊断

同机三成员 TLS/RF3，默认每节点 1 分片、1280 MiB。20 个 Agent 的初次建单统一送到 Hub A，Hub B 核对持久结果并重放原请求。80 笔全部确认、持久化并重放，七项基础合同通过。服务端 p95 为 260.81 ms，最慢八笔平均排队 164.44 ms，21 个观测批次均只固定一次租户头。此前默认资源双写入 Hub 的单轮 p95 为 708.20 ms。两轮用于诊断，尚未做交替重复对照。

设置 `MANTIS_SCYLLADB_HTTP_SINGLE_WRITER=1` 和 `MANTIS_SCYLLADB_HTTP_HOTSPOT=1`，运行现有 `--storage-contract` 入口。报告标记单写入 Hub，双 Hub 容量校验拒绝该报告。此模式只改变夹具请求路由，实际多 Hub 写入协调和故障接管尚需实现并验收。

同一三成员 TLS/RF3 集群、同一构建和默认节点资源，按双写 A、单写 A、单写 B、双写 B 顺序复验，各轮使用独立 keyspace。两组整体服务端 p95 为 591.55 → 223.51 ms 和 463.38 → 236.76 ms，CAS 写次数为 3428 → 2630 和 2775 → 2579。单写两轮都无重复固定租户头的观测批次，但最慢八笔仍平均排队 132.44 和 169.40 ms。四轮均通过七项基础合同，各 80 笔确认、持久化和对端重放。复现入口为 `--compare-writers REPORT_DIRECTORY`，用于功能和诊断对照，100 ms 双写容量继续独立验收。

### 写入 Hub 中断后的对端接续

同机三成员 TLS/RF3 真库先由 Hub A 提交建单，代理截断客户端应答，再以 SIGKILL 终止 Hub A。原 Agent 用同一个请求 ID 请求 Hub B，取回原任务与响应，随后经 Hub B 新建一项任务。事件流只包含这两项各一条建单事件。七项基础合同和进程接续检查均通过。

使用 `MANTIS_SCYLLADB_HTTP_WRITER_TAKEOVER=1` 运行 `--storage-contract` 可复现。本轮验证切换请求路由后的恢复与继续写入，自动路由、物理主机切换及 100 ms 容量仍待验收。

## ScyllaDB 阿里云 Ubuntu 容量对照

在同一台阿里云 Ubuntu 24.04 ECS 上运行两个 Hub 进程与三成员 ScyllaDB TLS/RF3 夹具。主机有 8 个逻辑核、约 30 GiB 内存及 NVMe 文件系统。源码为 `f68d101445c82b89b1e65a3f0d87b05b24f31499`，八轮 Hub 构建 SHA-256 均为 `15f87c58ba0d3d717efb087b7ad88bec7c7fc2dfcc7ef5e29fb43b1f11a3224d`。ScyllaDB 为 `2025.1.17-0.20261111.ba0acfcb6d74`，容器镜像按 Docker Hub 官方 Linux amd64 摘要校验。每种资源配置按双写 A、单写 A、单写 B、双写 B 的顺序执行，各轮使用独立 keyspace 和相同的 20 Agent、80 笔热点建单负载。

| 每成员资源 | 模式 | 服务端整体 p95（ms） | Hub A / B 服务端 p95（ms） | 客户端 p95（ms） | 三成员 CAS 写次数 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 分片、1280 MiB | 双写 A | 644.57 | 204.81 / 681.49 | 649.75 | 3366 |
| 1 分片、1280 MiB | 单写 A | 207.62 | 207.62 / — | 211.67 | 2717 |
| 1 分片、1280 MiB | 单写 B | 213.46 | 213.46 / — | 219.23 | 2680 |
| 1 分片、1280 MiB | 双写 B | 652.06 | 216.87 / 689.80 | 655.37 | 3426 |
| 2 分片、4096 MiB | 双写 A | 533.21 | 153.09 / 566.10 | 537.17 | 3129 |
| 2 分片、4096 MiB | 单写 A | 198.96 | 198.96 / — | 202.34 | 2657 |
| 2 分片、4096 MiB | 单写 B | 190.75 | 190.75 / — | 196.16 | 2679 |
| 2 分片、4096 MiB | 双写 B | 511.90 | 149.67 / 512.17 | 515.35 | 2738 |

八轮各通过七项存储合同，各有 80 笔确认、持久化和原回执重放。四轮双写均通过热点完整性校验，且均未通过 100 ms 服务端容量门槛。客户端 p95 与服务端 p95 的差约 3–6 ms，两组百分位之差仅用于对照，无法作为逐请求网络测量。慢端最慢四笔平均排队时间由默认组的 599.94 / 605.38 ms 降到增配组的 488.17 / 439.11 ms，排队主要出现在前一批发布期间。分片与内存同时调整；本次未实测磁盘 IOPS，也未把排队归因于磁盘吞吐。

同机额外通过写入 Hub 的进程接管测试。发出 SIGKILL 后，存活 Hub 返回原请求回执，并接收新的写入，最终核对到两次创建事件。单写配置用于诊断；生产写入路由与三个独立物理故障域仍需单独验收。

### Ubuntu 分片与内存拆分复验

在相同 ECS 上使用前表的相同 Hub 二进制、ScyllaDB 版本及夹具顺序，追加两组单变量对照。各轮通过七项合同，各 80 笔确认、持久化和原回执重放。

| 单变量组 | 双写服务端 p95（ms） | 单写诊断服务端 p95（ms） | 双写 CAS 写次数 |
| --- | ---: | ---: | ---: |
| 仅增加内存，1 分片、4096 MiB | 592.93 / 550.86 | 203.92 / 211.04 | 2836 / 2810 |
| 仅增加分片，2 分片、1280 MiB | 513.72 / 537.47 | 192.67 / 199.81 | 2783 / 2756 |

本次分片组的结果接近两项同时增配，合计四轮双写仍高于 100 ms。这些轮次使用新建的同机三成员集群，运行次序和集群差异仍可能影响结果。两组运行期间对主机 `nvme0n1` 每秒采样，共 172 个有效间隔，完成读写 IOPS 的 p95 为 13,562，峰值 14,968，设备忙碌时间占比的 p95 为 47.4%，峰值 94%。统计包含建集群、预热、负载及清理，无法用于归因单笔业务请求或验证云盘规格。

热点报告的慢请求现在按服务端耗时选取，与门禁口径一致。用 2 分片、4096 MiB 复跑新报告，双写整体服务端 p95 为 517.07 ms，慢端四笔平均排队 448.12 ms，80 笔全部确认、持久化并重放。热点完整性校验通过，容量仍未达标。

### Ubuntu 发布批次分段复验

沿用 Ubuntu 同机三成员 TLS/RF3，每成员 2 分片、4096 MiB。热点 HTTP 报告核对八个服务端发布阶段之和与发布总耗时一致。每个 Hub 的同一批次只计一次，另列多次进入固定快照阶段的批次。分段只在热点诊断开关打开时采集。

两轮双写的服务端 p95 为 488.82 / 587.77 ms，单写诊断为 193.23 / 196.41 ms。四轮各通过七项合同，各有 80 笔确认、持久化并重放。双写慢端最慢四笔的平均排队为 419.97 / 517.43 ms。两轮双写慢端各有一个多次固定快照的观测批次，第一轮在重新规划与固定快照累计耗时 225.49 / 104.27 ms，第二轮在暂存、规划与固定快照累计耗时 166.79 / 160.15 / 91.95 ms。同两批次的提交头 CAS 阶段分别为 0.68 / 8.84 ms。这里的分段数值包含一个批次的所有尝试，只代表实际样本。100 ms 容量门槛仍未通过。

### Ubuntu 重试复用不可变节点对照

基线为 `ba0e9a39` 的 Hub 构建。候选仅在同一次有暂存保护的运行时命令内，跨已知提交头冲突复用按内容地址验证过的树节点。每次重试仍重新固定当前根，从该根解析权限和任务状态，并用原提交头比较发布。定向回归在对端推进提交头时验证原凭证叶只读一次，保留对端更新，且两个请求各提交一次。

同一 Ubuntu 三成员 TLS/RF3 集群，各成员 2 分片、4096 MiB。两组使用独立 keyspace 交替运行。四轮各通过七项合同及热点完整性校验，80 笔全部确认、持久化和原回执重放。

| 组别 | 基线服务端 p95（ms） | 候选服务端 p95（ms） | 基线 / 候选三成员 CAS 写次数 |
| --- | ---: | ---: | ---: |
| A | 557.70 | 608.39 | 2890 / 3273 |
| B | 516.41 | 543.37 | 2717 / 3287 |

候选两轮总体延迟和 CAS 写次数均上升，未合入生产路径。该对照验证了单次重试可复用不变叶节点，尚无法将节点读减少转化为双 Hub 延迟改善。100 ms 容量及独立物理故障域验收继续开放。

## PostgreSQL Ubuntu 同机双 Hub 容量复验

在 Ubuntu 24.04 ECS 上使用 PostgreSQL 16.16、强制校验证书的 TLS、同步提交及 SQL 058 启动审计。两轮使用相同的 Hub 二进制和真实 Chromium。每轮 20 个 Agent 完成 1,280 次写入，同时验证 320 项任务的领单、检查点和交接事件。看板有 10,000 项任务，核对历史分页与完整搜索。

| 轮次 | 整体服务端写入 p95（ms） | Hub A / B 写入 p95（ms） | Hub A / B 首屏 p95（ms） |
| --- | ---: | ---: | ---: |
| 初次测量 | 77.9 | 78.0 / 77.7 | 135 / — |
| 双看板复验 | 77.8 | 78.4 / 77.6 | 134 / 126 |

PostgreSQL 压测现在在同机模式也测量两个 Hub 的首屏。独立验证器用 `--postgres-local` 验证本轮完整报告，包括 1,280 条原始服务端样本、分 Hub 写入及双看板。移除样本后校验拒绝。未加该参数的直接 LAN TLS 容量门禁同样拒绝本轮报告。物理双机容量验收继续开放。

## MongoDB Ubuntu 切主容量与多数派恢复

在 Ubuntu 24.04 ECS 上，以 MongoDB 8.0.32、BSON 030 和两个 Hub 复验。安装包按 MongoDB 软件源发布的 SHA-256 校验。容量夹具为同机三数据成员 TLS，每轮重建副本集，强制终止主节点并确认替补主节点后开始测量。四轮各确认全部 1,280 笔写入及对应持久事件，双万任务看板均通过首屏、分页及全量搜索。多数派日志持久化全程开启。

| 日志刷盘间隔 | 整体服务端写入 p95（ms） | Hub A / B 写入 p95（ms） | Hub A / B 首屏 p95（ms） | 写冲突 |
| --- | ---: | ---: | ---: | ---: |
| 100 ms，A | 261.3 | 259.9 / 263.5 | 211 / 187 | 3662 |
| 100 ms，B | 275.2 | 261.6 / 283.4 | 214 / 185 | 3748 |
| 5 ms，A | 253.3 | 261.3 / 243.4 | 209 / 184 | 3722 |
| 5 ms，B | 265.5 | 277.9 / 253.3 | 210 / 188 | 3661 |

四轮均通过功能复核，均因服务端写入 p95 超过 100 ms 被容量验证器拒绝。首轮按领单、检查点、交接各取服务端最慢的 32 笔，冲突退避平均耗时分别为 303.67、268.59、314.78 ms。这三类的服务端总耗时均值分别为 345.55、304.47、355.94 ms。缩短日志间隔后，冲突仍在同一数量级。该对照按每种配置连续跑两轮，保留原默认配置。

同一机器另跑 X.509 成员认证、SCRAM 分权与多数派故障夹具。失去多数派并恢复后，七项存储合同全部通过，同机认证报告通过独立校验。物理故障域和跨主机容量验收继续开放。

### MongoDB 检查点与交接的项目时钟对照

候选让已启用租户写入准入的检查点和交接事务，通过 MongoDB 的只读投影获得项目与主节点时钟，省去提前更新项目文档。继续使用原租户准入、凭证与租约检查、事务内的项目游标及事件写入。MongoDB 包测试与检查点、交接、租约、回执定向竞态测试通过。

在同一台 Ubuntu ECS 上，以 5 ms 日志刷盘间隔和多数派日志持久化，按基线 A、候选 A、候选 B、基线 B 顺序重建三成员 TLS 副本集。每轮在实际切主后完成 1,280 笔写入，双万任务看板及已提交事件通过独立功能复核。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 检查点 p95 基线 / 候选（ms） | 交接 p95 基线 / 候选（ms） | 写冲突基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 261.0 / 270.1 | 353.3 / 286.1 | 254.7 / 302.9 | 3734 / 3765 |
| B | 262.2 / 259.9 | 321.4 / 290.6 | 274.7 / 270.9 | 3808 / 3730 |

两组检查点 p95 下降，但总体 p95 无稳定改善，最慢 Hub 仍超过 100 ms。候选保留在实验工作树，生产仍使用原时钟与项目围栏。该结果只涵盖省去提前项目写入，尚未测试项目写入准入与游标争用之间的独立贡献。

### MongoDB 写冲突阶段定位

热点报告按准入、业务写入和提交记录实际发生的写冲突退避，并核对分段计数与时长之和。诊断沿用既有开关，关闭时保留原事务与重试路径。Ubuntu 同机三成员 TLS 各跑一轮 100 ms 和 5 ms 日志刷盘间隔，多数派日志持久化开启，切主后两轮各通过 1,280 笔写入、持久化事件及双看板验证。

| 日志间隔 | 服务端整体 p95（ms） | 准入退避次数 | 业务写入退避次数 | 提交退避次数 | 数据库写冲突计数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100 ms | 262.4 | 3676 | 0 | 0 | 3749 |
| 5 ms | 248.5 | 3643 | 0 | 0 | 3709 |

准入退避分别包括领单 1184 / 1196 次、检查点 1263 / 1245 次、交接 1229 / 1200 次，心跳 0 / 2 次。数据库计数与 HTTP 退避观察的覆盖范围不同，前者不按具体请求归因。两轮的实际退避均发生于租户写入准入，同一项目的命令在此竞争。100 ms 容量门槛继续开放。

### MongoDB 任务级写入准入对照

候选复用普通心跳的任务级准入分布，将指定任务的检查点和交接写入映射到既有租户分道。每条准入更新仍在同一多数派事务内，租户冻结继续更新所有分道。项目写入、连续事件游标和原回执路径保持原语义。定向竞态测试确认冻结后检查点命中任务分道，在写业务数据前被拒绝。

Ubuntu 同机三成员 TLS、5 ms 日志刷盘间隔，按基线 A、候选 A、候选 B、基线 B 顺序重建副本集。四轮切主后各通过 1,280 笔写入、已提交事件和双看板复核。

| 组别 | 服务端 p95 基线 / 候选（ms） | 准入退避基线 / 候选 | 事务后段退避基线 / 候选 |
| --- | ---: | ---: | ---: |
| A | 257.3 / 276.6 | 3576 / 1476 | 0 / 2292 |
| B | 253.4 / 291.0 | 3623 / 1415 | 0 / 2300 |

两组准入退避减少约六成，同时事务后段出现约 2,300 次退避，整体写入 p95 上升。阶段计时还无法归因到某一条后续数据库语句。候选留在实验工作树，生产保留基线。下一轮在现有数据库和相同负载下定位后续争用，再验证有界批量提交能否在保持原子性与回执合同的前提下降低尾延迟。100 ms 门槛继续开放。

### MongoDB 同项目批量事务候选

候选仅批量执行带请求 ID 的指定任务领单和普通交接。每个项目最多四条命令共用一笔多数派事务及一次租户准入。每条命令独立做凭证和租约检查，保留独立回执及项目事件。领域拒绝触发整批回滚，原命令再逐条验证。提交结果未知时逐条只读对账。无请求 ID 的旧式检查点、排队领单及带额外步骤的交接仍沿用原路径。

同一 Ubuntu ECS 三成员 TLS，日志刷盘间隔 5 ms。按基线 A、候选 A、候选 B、基线 B 顺序重建并切主。四轮报告各记录 1,280 笔成功写入。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选 Hub A / B p95（ms） | 写冲突基线 / 候选 |
| --- | ---: | ---: | ---: |
| A | 252.5 / 210.8 | 220.1 / 207.1 | 3739 / 1665 |
| B | 256.7 / 204.5 | 180.0 / 233.7 | 3823 / 1654 |

MongoDB 包测试与定向竞态测试通过，覆盖合批提交、领域拒绝回滚及不确定提交的逐条回执核对。Ubuntu 真库对账套件返回失败，SSH 随后断开。失败子用例的完整日志和原始容量报告仍需取回，认证与多数派补验尚未执行。本次候选保留在实验工作树。100 ms 门槛继续开放。

实验快照为 `d2a2a971d5418e02df9b0c3144ad938d225b5062`。

#### 批量候选的超时语义复核

已取回真库对账失败日志。失败项为项目写锁下的新指定领单，数据库尚未确认提交，调用在提交前达到一秒期限。旧候选在等待已入批操作时直接返回 `COMMIT_UNKNOWN`，违反原合同所要求的 `STORAGE_UNAVAILABLE`。

修订候选让调用等待事务确认结果。任一批内请求被取消时传递取消信号，提交前的中断按已知回滚处理，只重试仍有效的成员。若提交响应丢失，则保留逐条回执对账。定向竞态回归连续十轮通过，覆盖提交前超时、批中取消、拒绝回滚和不确定提交。

修订实验快照为 `a54f61c202ddb9497b33a756178d0375d5c03f01`。Ubuntu 主连接再次断开，修订版尚未在远端执行对账、切主和原容量负载。发布路径保留已验收基线。

#### 取消修订与争用回执真库复验

取消修订版在 Ubuntu 三成员 TLS 上通过完整对账，以及 X.509、SCRAM 与多数派恢复。原来失败的项目写锁下新领单在提交前超时用例通过。两组容量对照各有 1,280 笔写入、持久事件和双看板功能证据。服务端整体 p95 从 267.4 降至 231.9 ms、从 270.9 降至 214.9 ms，写冲突从 3806 降至 1534、从 3769 降至 1482。

最终版本在第一次遇到写冲突时独立查询每条命令的已提交回执。取回旧回执后，仅让仍需写入的命令继续重试。真库在同一批内验证旧领单及时返回、新领单继续受项目写锁约束且项目事件不增加。完整对账套件通过，切主及认证多数派恢复分别通过七项合同。

最终版本完成全部 1,280 笔写入及双看板和持久事件复核。整体服务端 p95 为 219.9 ms，Hub A 和 Hub B 分别为 215.8 与 235.9 ms，写冲突为 1432 次。Ubuntu 同机三成员仍使用 5 ms 日志间隔与多数派持久化。该实现合入服务，继续使用现有数据库部署及原领域回执语义。100 ms 门槛和跨主机团队拓扑继续开放。

## ScyllaDB Ubuntu 全量原生合同与 quorum 复验

在阿里云 Ubuntu 24.04 用 ScyllaDB `2025.1.17-0.20261111.ba0acfcb6d74`，三机架标签、同机三成员 TLS、RF3，每成员 2 分片、4096 MiB，执行默认原生真库夹具。独立核对日志的 57 个不同合同用例全部通过，无失败或跳过。

另以实际停止第三成员的方式，重跑旧租约代次隔离、冻结归档恢复、图谱回收、记忆目录、文件版本保留和组合知识保留六项。六项均在剩余 quorum 上完成，第三成员在各自清理 keyspace 前重新加入。

原生 CQL 单 Agent 的 40 笔均确认，p95 为 18.08 ms。同进程两 CQL 会话共享准入时，20 个 Agent 的 80 笔均确认、持久化并经原回执复核，p95 为 142.61 ms。热点样本记录提交头 CAS 21 次、保护 CAS 63 次，二者没有冲突。节点插入尝试 1944 次，回收预览可达 827 节点、候选 1645 个，观测截止时间为 `2026-12-09T14:00:00.13Z`。最慢八笔平均排队 95.13 ms，另有平均准入等待 23.70 ms。

该样本证明真实 CQL 低竞争路径有明显余量，共享准入在无 CAS 失败时仍有热点排队。原生计时没有覆盖双 Hub HTTP 路径，100 ms 服务端门槛与独立物理故障域验收继续开放。

### ScyllaDB Ubuntu 传输鉴权读路径对照

候选并行读取传输鉴权所需的保护记录和提交头，并在同一根预取 Agent 和项目授权路径。提交头变动时仍丢弃旧鉴权结果，回到固定快照。Go 竞态测试通过。Ubuntu 三成员真库复验读取期间撤权与回收栅栏，均保持原有拒绝行为。

同一三成员 TLS/RF3 集群，每成员 2 分片、4096 MiB。四轮双 Hub HTTP 热点各确认、持久化和重放 80 笔，并通过七项存储合同和独立热点校验。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 两 Hub 中较高的尾部平均鉴权 基线 / 候选（ms） | 两 Hub 中较高的尾部平均排队 基线 / 候选（ms） |
| --- | ---: | ---: | ---: |
| A | 474.20 / 640.13 | 25.92 / 45.25 | 274.18 / 350.89 |
| B | 570.35 / 555.24 | 49.62 / 45.28 | 494.30 / 484.38 |

A 组变慢，B 组略降，传输读优化尚未产生稳定收益。两组热点尾部仍主要耗在发布等待。保留原服务实现，100 ms 容量门槛继续开放。

候选实验快照为 `07252e737327814b46e7c25808acef56b807d249`。

### MongoDB 批量项目围栏与检查点对照

两项候选分别与已合入的批量领单和交接基线做配对。每组在 Ubuntu 上重建三成员 TLS 副本集，日志刷盘间隔 5 ms，保持多数派日志持久化。每轮切主后完成 1,280 笔写入、320 项任务的已提交事件及双看板复核。两个候选分别通过完整真库对账和切主后的七项合同。

| 候选 | A 组整体服务端 p95（ms） | B 组整体服务端 p95（ms） | 候选两轮较慢 Hub（ms） |
| --- | ---: | ---: | ---: |
| 每批共用一次项目写锁 | 216.5 → 197.4 | 223.8 → 195.0 | 242.2 / 239.9 |
| 检查点加入项目批次 | 214.4 → 117.4 | 213.4 → 144.5 | 144.4 / 179.7 |

共用一次项目写锁仍逐条读取主库时钟和事务内游标。A 组较慢 Hub 的 p95 升高，保留为实验候选。检查点入批的写冲突分别从 1379 降至 205、从 1377 降至 218，已合入。旧式无请求 ID 的检查点继续使用原成功语义与提交未知错误。带键命令可取回独立原回执，两种请求混合的不确定提交通过定向竞态测试。整体及分 Hub 的 100 ms 容量门槛继续开放。

项目围栏实验快照为 `14b072202c87b957d04ff608fea05b5feee7fb1d`。

## PostgreSQL Docker 网桥直连容量模拟

用户确认当前只有一台 ECS，使用 Docker 模拟独立网络栈。Ubuntu 24.04 ECS 上，Hub A 与 PostgreSQL 16.16 运行在主机，Hub B 使用内部 Docker 网桥的独立网络命名空间。两个 Hub 使用相同 SHA-256 的二进制。Hub B 以 `mantis_runtime` 角色使用 SCRAM 和 `verify-full` 直连数据库。PostgreSQL 实际观察到来自容器地址的 TLS 1.3 会话。SQL 058 审计及同步提交保持启用。

20 个 Agent 全部完成 1,280 笔混合写入。已核对 320 项任务各自的领单、检查点及交接事件。整体服务端写入 p95 为 88.1 ms，双 Hub 分别为 87.4 和 89.0 ms。双万任务看板首屏 p95 为 147 和 136 ms，分页和全量搜索均通过。

`--postgres-docker` 容量校验通过。默认物理双机模式拒绝该报告。将模拟报告的两个网络命名空间改为相同时，Docker 模式也拒绝。验收后临时库、容器和网桥已清理。物理双机门槛保留开放。

### MongoDB 批量大小和冲突退避对照

Ubuntu ECS 使用 MongoDB 8.0.32，保持同机三成员 TLS、多数派日志持久化和 5 ms 日志间隔。六轮均重新建库并实际切主。独立功能校验逐轮确认 20 个 Agent 的 1,280 笔写入、320 项任务的已提交事件和两个万任务看板。

| 方案 | A 组整体 / 较慢 Hub 服务端 p95（ms） | B 组整体 / 较慢 Hub 服务端 p95（ms） | 写冲突 A / B |
| --- | ---: | ---: | ---: |
| 当前每批最多 4 条 | 99.1 / 140.2 | 161.9 / 173.6 | 188 / 217 |
| 批量冲突退避上限由 32 ms 降至 8 ms | 144.3 / 148.9 | 154.4 / 156.7 | 417 / 422 |
| 每批最多 8 条 | 131.6 / 167.6 | 41.2 / 82.3 | 240 / 185 |

缩短退避的两轮均未通过。扩大批次的 B 轮通过独立容量校验，A 轮仍超标。两项候选保留在实验工作树，服务继续使用每批最多 4 条的实现。

### MongoDB 项目批次排队计时

容量夹具开启现有诊断开关后，报告按 Hub 和命令区分首次凑批、其他入队等待和 MongoDB 冲突退避。排队等待包含前面批次尚未处理完的时间。尾部统计取各 Hub 同类命令中已入批且服务时间最长的 10%。续租走直接路径，未记录批次样本。

Ubuntu ECS 同机三成员 TLS 强制切主后，领单、检查点及交接在每台 Hub 各采集 160 笔批次样本，最大批次为 4。独立核对全部 1,280 笔写入、320 项任务对应的已提交事件及两个万任务看板。整体服务端 p95 为 35.8 ms，两个 Hub 为 37.1 和 34.6 ms。端到端写入 p95 为 37.2 ms，两个看板首屏 p95 为 210 和 193 ms。本轮通过同机容量验证。

Hub A 服务端 p99 为 1,201.1 ms，Hub B 为 58.7 ms。Hub A 最慢的 16 笔领单平均耗时 809.63 ms，其中 456.07 ms 为批次排队、309.08 ms 为写冲突退避、0.17 ms 为首次凑批。Hub A 最慢的 16 笔检查点平均耗时 175.13 ms，其中 159.30 ms 为批次排队。这轮与前述未达标基线共同表明，应优先定位写入准入长尾对后续批次的影响。诊断保留现有调度和多数派提交策略，跨主机容量继续开放。

### MongoDB 批次提交后的写入让行

同一项目连续处理批次时，已经成功提交的一端会在下一批仍等待的情况下让行 8 ms。另一端批量事务的冲突退避上限同为 8 ms。让行在事务释放数据库锁后开始。独立事务沿用原退避上限，回执命中、回滚和提交未知均直接进入原处理路径。多数派日志持久化、项目事件、独立原回执和授权校验沿用原合同。

Ubuntu ECS 上使用 MongoDB 8.0.32，三成员同机 TLS 副本集与 5 ms 日志刷盘。按基线 A、候选 A、候选 B、基线 B 顺序分别重建副本集并强制切主。每轮独立核对 20 个 Agent 的 1,280 笔操作、320 项任务的已提交事件和两个万任务看板。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选双 Hub p95（ms） | 整体服务端 p99 基线 / 候选（ms） | 写入阶段用时基线 / 候选（s） | 写冲突基线 / 候选 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 84.6 / 90.4 | 90.1 / 91.1 | 502.0 / 105.2 | 2.982 / 3.541 | 193 / 361 |
| B | 110.8 / 89.6 | 91.9 / 88.1 | 506.0 / 100.9 | 2.998 / 3.522 | 208 / 349 |

两轮候选均通过同机容量校验，双看板首屏 p95 为 212 / 190 ms 和 208 / 202 ms。基线 A 通过，基线 B 的整体与较慢 Hub p95 超标。候选两组较高的领单尾部平均批次排队从 224.09 / 202.37 ms 降到 64.95 / 66.89 ms，较高的领单尾部平均冲突退避从 160.98 / 168.22 ms 降到 8.41 / 6.47 ms。每项尾部统计取各 Hub 最慢的十六笔领单，再报告两个 Hub 中较高的值。更短的退避增加了冲突次数，固定负载的写入阶段总用时增加约 18%。

同一候选二进制通过真库提交对账、强制切主之后的七项存储合同，以及 X.509 成员认证、SCRAM 和实际失去多数派并恢复之后的七项合同。两套真库报告的构建摘要与容量报告一致。Go 包测试、定向三轮竞态测试和 vet 通过。跨物理主机团队容量继续验收。

### ScyllaDB 单任务建单回执合并对照

Ubuntu ECS 使用 ScyllaDB 2025.1.17，三成员同机 TLS/RF3，每成员 2 分片和 4096 MiB。候选把首次单任务响应写入回执头，项目事件及任务仍经同一租户根发布。多任务回执保留逐条结果，读取及归档验证兼容旧拆分布局。回执布局继续留在实验工作树。

四轮均通过七项存储合同，20 个 Agent 的 80 笔建单全部确认、持久化并在另一 Hub 取回原回执。独立容量校验拒绝四轮。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: |
| A | 517.81 / 495.32 | 518.22 / 525.20 | 2,672 / 2,532 |
| B | 526.99 / 521.13 | 527.34 / 521.47 | 2,803 / 2,359 |

CAS 写减少约 5.2% 和 15.8%。候选慢端尾部平均排队仍为 448.50 和 443.45 ms。Go 定向竞态复验覆盖两种单任务回执布局、归档恢复和提交头竞争。实验快照为 `8f886bf3`。

### ScyllaDB 双 Hub 起跑顺序对照

同一 Ubuntu 三成员 TLS/RF3 集群中，每轮使用同一 Hub 构建、独立 keyspace 和两个新 Hub 进程。保持 20 个 Agent 和 80 次建单，轮换给予一个 Hub 20 ms 的 HTTP 发起领先。每笔服务端计时从各自请求开始。四轮都通过七项存储合同，逐笔确认持久任务和对端原回执。

| 先发端 | A 组 Hub A / B p95（ms） | B 组 Hub A / B p95（ms） |
| --- | ---: | ---: |
| Hub A | 158.00 / 518.96 | 144.28 / 512.40 |
| Hub B | 496.22 / 146.69 | 502.30 / 142.88 |

四轮的后发端均出现一个重复固定快照的批次，后发端尾部平均排队为 379.02–447.17 ms。慢端随起跑顺序交换。报告记录先发端和领先时间，并通过热点完整性校验。容量验证器将该模式保留为诊断用途。100 ms 写入容量与跨物理主机继续验收。

```sh
report_dir="$(mktemp -d)"
bash e2e/mantis/scylladb-team-atomicity.sh --compare-writer-order "$report_dir"
```

### ScyllaDB 并发批次提交后让行

成功发布建单批次时，Hub 从该批次的发布见证核对当时是否存在其他写入暂存。存在其他暂存且本端仍有积压时，下一批在前一批发布完成后等待 20 ms。无其他暂存的批次继续直接执行。见证、提交头 CAS、租户栅栏和失败对账共用现有写入路径。等待前已向当前批次返回各自结果，并释放进程内发布准入。

Ubuntu ECS 同机三成员 TLS/RF3、每成员 2 分片及 4096 MiB。按基线 A、候选 A、候选 B、基线 B 顺序运行原标准同时起跑负载。四轮各通过七项存储合同，80 笔均确认、持久化并跨 Hub 重放。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选 Hub A / B p95（ms） | 较慢端尾部平均排队基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 514.75 / 334.89 | 335.56 / 331.59 | 442.56 / 232.20 | 2,696 / 3,650 |
| B | 522.64 / 315.62 | 315.51 / 317.42 | 449.30 / 219.58 | 2,707 / 3,174 |

两组整体服务端 p95 分别下降 34.9% 和 39.6%，两个 Hub 的差距由约 373–385 ms 缩小到约 2–4 ms。更均匀的发布顺序伴随更多重新固定快照和 CAS 写，候选 CAS 写分别增加约 35.4% 和 17.3%。两轮候选仍高于 100 ms，独立容量校验均拒绝。跨物理主机容量继续验收。

三成员真库另通过定向回归三项，覆盖提交头竞争后的原任务 ID 与暂存复用、读取期间的撤权校验，以及源库冻结、恢复和封存回执对账。本机 Go 包测试、三轮定向竞态和 vet 通过。诊断和容量校验回归共 19 项通过。

### ScyllaDB 等待对端提交进度对照

沿用 Ubuntu ECS 的三成员 TLS/RF3，每成员 2 分片、4096 MiB。候选把批次间的固定让行换成有界等待，观察到对端推进提交头即恢复，等待上限为 42 ms。四轮各通过七项存储合同，80 笔均确认、持久化并跨 Hub 重放。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 重复固定快照的批次 基线 / 候选 | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 326.08 / 335.69 | 328.08 / 360.13 | 21 / 13 | 3,336 / 3,217 |
| B | 321.29 / 309.10 | 321.29 / 376.56 | 21 / 12 | 3,539 / 3,279 |

等待对端提交减少了重复固定快照，两组慢端的平均队列等待和 p95 均上升。运行时保留已复验的固定让行。候选快照为 `90331dc3`。

### ScyllaDB 提前停止过时暂存

批量建单已进入不可变节点暂存时，使用已有 quorum 提示检查提交头。如果发现更新的提交位置，立即取消过时节点的写入和校验，并沿原重试路径重新固定快照。检测器在准备发布见证前退出。提交头 CAS、写后 quorum 校验和原请求回执沿用既有合同。

同一 Ubuntu ECS 配置，四轮各通过七项存储合同，80 笔首次结果、持久任务和对端原回执一致。独立容量校验拒绝四轮。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 候选 Hub A / B p95（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 355.31 / 316.66 | 355.96 / 316.66 | 316.66 / 307.22 | 3,259 / 3,338 |
| B | 340.03 / 316.29 | 344.93 / 322.90 | 322.90 / 315.75 | 3,655 / 3,418 |

两组整体服务端 p95 分别下降约 10.9% 和 7.0%。两轮候选仍各有 21 个重复固定快照的批次。定向回归阻塞不可变节点写入，通过另一写入端提交新根，验证原暂存退出且未准备发布见证，旧保护可由原重试流程收尾。取消的 quorum 回读返回取消错误。

单写入端诊断保留 20 个 Agent 和 80 笔建单。两组服务端 p95 分别为 204.52 → 197.32 ms 和 194.85 → 201.66 ms，四轮均通过七项存储合同并核对原回执。100 ms 容量与跨物理主机继续验收。

三成员真库定向回归通过原任务 ID 与暂存复用、读取期间撤权，以及冻结、恢复和封存回执对账。单写与双写候选的 Hub 构建摘要一致。本机 Go 包测试、三轮定向竞态和 vet 通过。

### ScyllaDB 单任务批次上限对照

Ubuntu ECS 三成员 TLS/RF3 每成员使用 2 分片和 4096 MiB。对照允许仅由单任务命令构成的批次最多接收 12 条，混合批次沿用 4 条命令和 64 项任务的原上限。两种写入布置各按基线 A、候选 A、候选 B、基线 B 交替运行。八轮各通过七项存储合同，80 笔均确认、持久化并跨 Hub 返回原回执。

| 布置与组别 | 整体服务端 p95 基线 / 候选（ms） | 发布批次数 基线 / 候选 | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: |
| 双写 A | 306.32 / 353.75 | 22 / 16 | 3,360 / 3,426 |
| 双写 B | 319.24 / 291.16 | 22 / 16 | 3,540 / 3,189 |
| 单写 A | 206.18 / 184.63 | 21 / 10 | 2,694 / 2,046 |
| 单写 B | 214.23 / 183.12 | 21 / 9 | 2,709 / 2,025 |

较大的批次减少提交轮数，单写入端尾部平均队列等待从 133.50 / 142.22 ms 降至 74.03 / 67.97 ms。同两轮候选的尾部平均传输鉴权从 39.00 / 39.42 ms 升到 54.35 / 53.86 ms。双写的一轮容量指标回退。维持现有运行时批次上限。Go 竞态回归核对单任务、混合批次、待处理顺序、原响应和取消。实验快照为 `9c0688f9`。

### ScyllaDB 建单传输鉴权合批

ScyllaDB 将并发到达的 REST 单任务和批量建单请求合并为一轮传输鉴权读取。每批从同一个租户提交头预读凭证、身份及项目授权。各请求使用自己的通道并分别解析结果。返回前用串行读取确认该提交头仍为当前头。提交头推进、初始观察到清理栅栏或预读异常时，调用沿原有固定快照路径重查。建单发布继续在各自的受保护快照中核对凭证、当前授权及回执。

Ubuntu ECS 三成员 TLS/RF3，每成员 2 分片及 4096 MiB。各轮使用独立 keyspace，20 个 Agent 完成全部 80 笔建单，已提交事件和对端原回执一致。双写对照各通过七项存储合同。独立容量校验仍拒绝两轮候选。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选 Hub A / B p95（ms） | 重复固定快照批次数 基线 / 候选 | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 297.43 / 244.92 | 244.92 / 242.07 | 21 / 19 | 3,163 / 2,737 |
| B | 304.80 / 245.82 | 245.29 / 245.82 | 21 / 19 | 3,451 / 2,873 |

两组整体服务端 p95 分别下降约 17.7% 和 19.4%。两个 Hub 的平均尾部鉴权各有波动，整体 p95 和 CAS 写次数均下降。100 ms 容量和跨物理主机验收继续开放。

单写入端诊断的整体服务端 p95 为 206.94 → 173.74 ms 和 199.82 → 176.27 ms，尾部平均鉴权为 36.76 → 17.15 ms 和 43.44 → 18.46 ms。四轮均通过七项合同并核对 80 笔原回执。单写和双写候选报告使用同一 Hub 构建。

三成员真库分别复验原传输鉴权路径与合批路径。另一会话在读取中撤销 Agent 并推进提交头，合批丢弃原视图，随后拒绝撤销的凭证，原 Owner 在新根继续鉴权成功。定向竞态复验还覆盖同一凭证在不同通道的拒绝及未知凭证。Go 包测试、竞态测试和 vet 通过。

### ScyllaDB 同一提交头的暂存顺序

批量建单取得固定快照时，若看到同一提交头已有更早的一对读保护和暂存保护，后到的批次最多等待 42 ms，再开始规划。较早批次发布新头时，后到批次重新固定新根。较早批次释放保护时，后到批次继续使用当前根。等待超时沿现有路径执行。等待和提示均不改变发布见证、提交头 CAS 或原回执合同。

同一 Ubuntu ECS 三成员 TLS/RF3 集群，每成员 2 分片和 4096 MiB，20 个 Agent 的双 Hub 同时起跑负载每轮执行 80 笔建单。四轮各通过七项存储合同，持久任务、已提交事件和跨 Hub 回执一致。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选 Hub A / B p95（ms） | 较慢端尾部平均排队 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 240.04 / 223.67 | 223.67 / 222.95 | 165.16 / 155.77 | 2,602 / 2,598 |
| B | 266.45 / 223.74 | 223.01 / 224.12 | 191.47 / 157.25 | 2,984 / 2,663 |

各 Hub 的平均规划阶段从 20.45–23.11 ms 降至 8.42–10.13 ms，平均暂存从 23.80–28.35 ms 降至 18.92–19.55 ms。回归覆盖较早批次发布、释放或停滞，以及新根跳过旧根的保护记录。100 ms 容量及跨物理主机验收继续开放。

三成员真库定向回归通过提交头竞争后的原任务 ID 与暂存复用、读取期间的撤权校验，以及源库冻结、恢复和封存回执。Go 包测试、定向竞态测试和 vet 通过。

### ScyllaDB 单任务批次在新基线上的复验

分别以鉴权合批版、同一提交头暂存顺序版为基线，把单任务命令的批次上限从 4 调整为 12。两组对照使用独立 keyspace，按基线 A、候选 A、候选 B、基线 B 交替。每轮七项存储合同通过，80 笔全部确认、持久化并跨 Hub 返回原回执。

| 基线与组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 发布批次 基线 / 候选 | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| 鉴权合批 A | 246.90 / 321.62 | 247.36 / 321.68 | 20 / 13 | 2,657 / 3,357 |
| 鉴权合批 B | 248.50 / 233.01 | 248.50 / 233.08 | 20 / 13 | 2,910 / 3,087 |
| 暂存顺序 A | 219.86 / 201.90 | 222.52 / 202.11 | 20 / 12 | 2,651 / 2,158 |
| 暂存顺序 B | 224.65 / 232.17 | 224.69 / 232.24 | 22 / 15 | 2,711 / 2,354 |

固定相同提交头的暂存顺序后，较大批次减少了两轮 CAS 写。其中一轮服务端 p95 仍升高。运行时保留 4 条命令的上限。两组对照均维持原服务端门槛和原事件、回执校验。

### ScyllaDB 暂存分桶与写入窗口对照

Ubuntu ECS 上使用同机三成员 TLS、RF3，每成员 2 分片及 4096 MiB。每组按基线 A、候选 A、候选 B、基线 B 交替运行，每轮使用独立 keyspace 和两个 Hub。保留 20 个 Agent、80 笔建单、4 命令批次上限和现有持久化合同。单写诊断将 80 笔请求全部路由至一个 Hub，并通过另一 Hub 重放；双写则各完成 40 笔。

| 候选与布置 | 组别 | 整体服务端 p95 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | --- | ---: | ---: |
| 256 → 32 分桶，双写 | A | 221.47 / 218.81 | 2,606 / 1,527 |
| 256 → 32 分桶，双写 | B | 222.77 / 208.42 | 2,625 / 1,465 |
| 256 → 32 分桶，单写诊断 | A | 167.27 / 151.68 | 2,637 / 1,467 |
| 256 → 32 分桶，单写诊断 | B | 166.54 / 151.43 | 2,669 / 1,460 |
| 保持 256 分桶并对齐暂存窗口，双写 | A | 226.64 / 225.68 | 2,632 / 2,336 |
| 保持 256 分桶并对齐暂存窗口，双写 | B | 226.00 / 220.83 | 2,744 / 2,251 |

12 轮各通过七项存储合同，80 笔均确认、持久化并跨 Hub 返回原回执。根据每轮的 80 个 Hub 服务端样本独立重算整体和分 Hub p95。八份双写报告通过功能验证，容量校验全部拒绝。四份单写报告仍高于 100 ms，也不符合双写拓扑。

32 分桶让双写 CAS 次数下降约 41%–44%，整体 p95 仅下降约 1%–6%。候选双写中，较慢一侧最慢一成请求的平均排队为 143.29–150.96 ms，批次平均暂存为 15.58–16.56 ms。即便将请求都送到单一写入 Hub，等待前序批次的时间仍是最大开销，两轮尾部平均排队为 108.81–109.68 ms。这些时间均取自 Hub 服务端。缩小分桶会改变已有节点的存储位置，仅在隔离空库实测。

暂存窗口候选最多仍并发处理 64 个引用，避免窗口边界把同一分区的四行条件组拆开。定向竞态复验通过。两轮 CAS 下降约 11% 和 18%，整体 p95 分别下降约 0.4% 和 2.3%。两项候选均留在实验工作树，生产继续使用原分桶和窗口。下一轮优先验证固定快照和前序发布的排队开销，以及降低同一租户重复固定快照的效果。

基线快照为 `f5339266`。分桶和窗口实验快照分别为 `1319ce6e` 和 `0f530d8e`。三份 Hub 二进制 SHA-256 分别为 `e1c2d411bcb02e2bce0bd55e29492102d1e792dbc37eceb953ff4934303ca125`、`95312c494478a301d70e07844f34527df1ebe8d735a9288a3d06b0ff72a8392d` 和 `8bda40bdea5b0b4ecc4b5cdf27abc1ee743a7e781a18989d575cadc27b25e9e1`。

### ScyllaDB 前序暂存后的串行确认对照

候选仍在等待期间登记固定根和暂存保护，让先到的 Hub 观察到后续写入。将提交头的串行确认移到等待之后。若前序已发布，候选用确认过的新头换一对保护，并再次串行确认后才规划。引用、权限、见证和提交头的条件写保持原合同。

Ubuntu ECS 同机三成员 TLS、RF3，每成员 2 分片及 4096 MiB。双 Hub 标准负载的四轮各通过七项存储合同，80 笔均确认、持久化并跨 Hub 返回原回执。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: |
| A | 237.47 / 221.74 | 237.47 / 223.51 | 2,771 / 2,642 |
| B | 221.32 / 225.29 | 221.32 / 225.29 | 2,667 / 2,593 |

三成员真库复验在后到批次开始等待后由前序 CQL 会话提交，确认后到批次只对新头执行观察和确认。复跑暂存复用、合批鉴权期间撤权和切换栅栏的回执对账也通过。定向 Go 竞态回归覆盖前序完成、释放、超时和请求取消。两组整体 p95 变化方向不同，保留已发布的运行时顺序。独立容量校验继续要求整体及两个 Hub 的服务端 p95 均低于 100 ms。

实验快照为 `77577e3f`。候选 Hub SHA-256 为 `20989472fd4bb2d9e6fc18b6be431513efde27c737bb92604cbd03dd15ff0d95`。

### ScyllaDB 建单预读的分支提示

建单规划和 REST 合批鉴权使用同一 Hub 已验证的分支结构预测读取路径。每个 Hub 最多保留 2,048 项按租户和内容摘要索引的分支提示。叶值继续从数据库读取。另一快照使用提示时，将各层路由节点和可确定的叶子放入同轮 quorum 读取。查询返回的每个节点仍按摘要和结构重新核对。固定根、鉴权确认和发布前的写后校验均沿用原路径。定向竞态测试确认预热后多轮查询可合并成一轮，查询节点集合一致。移除后端已被提示的根时，读取报完整性错误，且不会留下已确认节点。

同一 Ubuntu ECS 三成员 TLS、RF3，每成员 2 分片、4096 MiB。同库四轮交替对照，每轮通过七项存储合同，80 笔均确认、持久化并返回跨 Hub 原回执。独立验证器按原始服务端样本重算整体和每个 Hub 的 p95。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 较高的尾部平均鉴权 基线 / 候选（ms） |
| --- | ---: | ---: | ---: |
| A | 224.13 / 216.06 | 224.13 / 218.00 | 27.21 / 18.37 |
| B | 224.07 / 221.27 | 224.07 / 222.58 | 16.25 / 14.44 |

各 Hub 的批次平均规划由 8.42–9.27 ms 降至 7.73–7.98 ms。三成员真库复验提交头竞争后的原任务 ID 与暂存复用，以及读取期间撤权后丢弃旧授权。Go 包测试、定向竞态和 vet 通过。两轮候选的尾部平均排队仍为 150.03–154.41 ms，容量校验继续拒绝。候选 Hub SHA-256 为 `c63aa5bd5e71c3129cfaf120a32f3031c80eed0a1f2d8e9afd233341321cca99`。

### ScyllaDB 跨提交头的建单批次排序

候选把建单批次的等待顺序写入已有租户保护记录。批次更换固定根时仍保留原顺序。提示在 120 ms 后过期，单次等待最多 42 ms，提交权限继续取决于确认的根、当前授权和提交头条件写。识别到另一端有排序提示时跳过固定让行。

在同一 Ubuntu ECS 三成员 TLS、RF3、每成员 2 分片及 4096 MiB 上交替跑双 Hub 基线与候选。四轮各通过七项合同，80 笔均确认、持久化并跨 Hub 重放。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 较高的尾部平均排队 基线 / 候选（ms） | 两 Hub 批次平均固定根时间 基线 / 候选（ms） |
| --- | ---: | ---: | ---: | --- |
| A | 219.32 / 272.56 | 219.55 / 273.69 | 152.44 / 168.37 | 20.80、24.43 / 43.69、47.01 |
| B | 227.33 / 217.65 | 230.44 / 217.65 | 161.46 / 133.50 | 20.79、24.15 / 39.47、41.11 |

两轮候选的慢请求排队几乎都与同一 Hub 的前序批次运行重叠。去掉固定让行后，等待更多落入前序批次自己的固定根阶段，仍频繁更换初始固定根。固定根时间约增加 18–23 ms，无法稳定改善整体尾延迟。三成员真库复验两独立 CQL 会话竞争时按原顺序换根、暂存与原任务 ID 复用，以及合批鉴权期间撤权。三项通过。

实验快照为 `45c8e29c`。候选 Hub SHA-256 为 `330b101f39adb5ed160888b0e12a6f9e43efca7b5c7142d4468ede62a4419d2b`。后续优先检查能否在等待阶段延迟固定旧根，减少在确定写入顺序前登记者对根的保护。

### ScyllaDB 已就绪单任务的扩批对照

在跨提交头保留批次顺序的候选上，队列前部已有八条可接纳的单任务请求时一次取八条。少于八条或有多任务请求时走原上限，仍按队列次序和取消状态接纳。每条请求继续独立检查授权、回执和结果。

同一 Ubuntu ECS 的三成员 TLS/RF3，使用独立 keyspace 按基线 A、候选 A、候选 B、基线 B 顺序跑双 Hub 标准负载。四轮均通过七项存储合同，各有 80 笔确认、持久化和原回执。根据原始服务端采样独立核对整体及分 Hub p95，四轮均未达到 100 ms。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 两 Hub 发布批次合计 基线 / 候选 | 较高尾部平均排队 基线 / 候选（ms） |
| --- | ---: | ---: | ---: |
| A | 225.78 / 173.48 | 20 / 16 | 157.87 / 72.15 |
| B | 222.86 / 249.18 | 20 / 21 | 154.57 / 154.98 |

A 组两个 Hub 都减少了批次，CAS 写从 2,712 降到 2,402。B 组 CAS 写从 2,630 降到 2,606，候选的固定根阶段平均约 42 ms，排队与整体延迟均未取得收益。两项运行时候选保存在实验工作树，当前发布保留已有顺序和批次上限。两组结果说明取批时是否已有足够请求会影响收益。

实验快照为 `f4f63cba`。候选 Hub SHA-256 为 `fd6375dbcd5ec2e060730cd9baaf2a3c782179f48608dc9f71d5f8a758b116e2`。

热点报告增加分 Hub 的 `batch_sizes`，按发布开始顺序列出每批已确认的请求数。独立真库诊断中两端各 40 笔，均按 8、2、8、2、8、2、8、2 分批，服务端整体 p95 为 184.68 ms。逐批计数与 80 笔已提交状态、事件和跨 Hub 回执一致。扩批候选的两项三成员定向用例也通过，覆盖跨头保留顺序和竞争后原暂存复用。100 ms 校验继续拒绝该诊断报告。

### ScyllaDB 规划前接纳单任务请求

Hub 初次取队列时最多取四条请求。初始批次由单任务请求构成时，取得固定根后、第一次规划前，接纳同租户队首已经就绪的其他单任务请求，总数最多十条。接纳跳过取消的请求，遇到多任务请求即停止。批次在第一次规划时固定，提交头竞争后的重试沿用原成员、各自授权和原请求 ID。该试验中的每条 CQL 条件批次仍为同一租户及分桶的最多四行，正文合计最多 32 KiB。

同一 Ubuntu ECS 三成员 TLS/RF3、每成员 2 分片与 4096 MiB。按基线 A、候选 A、候选 B、基线 B 交替，四轮各验证七项存储合同、80 笔写入、已提交事件和跨 Hub 原回执。独立验证器重算整体、分 Hub 服务端 p95，按逐批计数核对两端各 40 笔。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选两 Hub p95（ms） | 发布批次 基线 / 候选 | 较高的尾部平均排队 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 226.21 / 151.33 | 131.93 / 151.33 | 20 / 9 | 160.92 / 39.48 | 2,579 / 2,018 |
| B | 225.79 / 170.92 | 170.92 / 170.77 | 22 / 10 | 158.87 / 48.30 | 2,712 / 2,050 |

两轮候选均满足十条上限。各 Hub 的批次平均暂存从 17.73–18.75 ms 增到 26.13–36.44 ms，同时总发布批次减少约 55%。这两组整体服务端 p95 分别下降约 33% 和 24%。单批工作增加和全程排队减少同时出现。100 ms 容量校验继续拒绝，候选较慢 Hub 的批次固定根平均约 53–54 ms。

三成员真库逐条核对十条就绪单任务共用一次提交，独立 CQL 会话重放每条回执，第十一条保持待领。提交头竞争后的原任务和暂存复用、合批鉴权期间撤权也通过。定向竞态回归覆盖队列上限、取消、混合批次和提交头冲突后保留原成员。对晚接纳的请求单独记录其排队时长，批次级统计取最早接纳成员的完整发布时段。

候选 Hub SHA-256 为 `50dab135e1fd2a8431f0550e2899ee1fa86f6be2f533a9bcd5f63d64e6f71a27`。

### ScyllaDB 先登记等待顺序再固定根

候选在发现前序建单批次时先登记顺序，等待期间暂不登记读根或写入暂存。最多等待 64 ms，再读取并固定当时的提交根。等待登记本身不授予发布权限。回收、停写、权限和发布条件核对继续走原路径。已固定根的普通命令保留原有准入。单任务发布最多十条，CQL 条件批次最多写同一分区的四行。

同一 Ubuntu ECS 三成员 TLS、RF3、每成员 2 分片及 4096 MiB。双 Hub 的四轮交替样本各通过七项存储合同，80 笔均确认、持久化并跨 Hub 重放。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 候选两 Hub p95（ms） | 发布批次 基线 / 候选 | CAS 写基线 / 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 212.27 / 116.74 | 114.22 / 116.84 | 10 / 8 | 2,032 / 1,977 |
| B | 111.07 / 160.38 | 113.11 / 160.76 | 9 / 9 | 2,058 / 2,054 |

两轮候选均未通过 100 ms。A 组各 Hub 四次提交都合并十条，B 组较慢 Hub 首尾各有一批五条。A 组的尾部延迟下降，B 组升高，候选保存在实验工作树。五项三成员真库回归通过，覆盖后到批次等待时无旧根 pin、十条上限、暂存复用、撤权和冻结回执。定向竞态确认等待登记不阻塞回收，回收挡住后续保护并清理登记。实验快照为 `0c01c861`，候选 Hub SHA-256 为 `f7da98cf4c14f62f2fe187e37475e7ccc63e73d84b7332d2a15063f75ad28235`。

### ScyllaDB 大批节点分区流水暂存

单次发布暂存超过 64 个新节点时，按分桶独立推进。每个分桶内依次执行同一分区最多四行的条件写和 quorum 回读。多个分桶共用最多 64 个在途节点的额度。快分区校验完即可释放额度供后续分区使用，发布见证仍在全部节点确认后登记。Go 定向竞态复验阻塞一个分区时，其余 64 个节点能先完成确认，整个暂存在被阻塞节点确认前保持等待。

同一 Ubuntu ECS 三成员 TLS/RF3，每成员 2 分片及 4096 MiB。四轮双 Hub 对照每轮通过七项合同，40 笔每端、全部 80 笔确认、持久化并跨 Hub 重放。所有应用层发布均至多合并十条。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 两 Hub p95 基线 / 候选（ms） | CAS 写基线 / 候选 |
| --- | ---: | --- | ---: |
| A | 135.40 / 98.03 | 109.51、135.57 / 145.97、96.49 | 1,991 / 1,443 |
| B | 165.68 / 100.37 | 166.20、111.61 / 147.13、99.81 | 2,057 / 1,488 |

两轮候选 CAS 写减少约 28%，批次平均暂存由 27.85–35.64 ms 降到 23.94–28.13 ms。A 组较慢 Hub p95 上升约 10.4 ms，B 组较慢 Hub p95 下降约 19.1 ms。两轮候选在慢端都以六条开批、四条收尾。独立校验按原样本重算，虽然 A 组整体低于 100 ms，两轮都因逐 Hub 阈值未通过容量门槛。

三成员真库复验十条同批及第十一条留队、提交竞争后的原任务及暂存复用、已有节点写入代次不变。三项通过。候选 Hub SHA-256 为 `95ad1e775828ff695bb4e39e65a24e97eb334280178fa2b8a4ab27f94f8a0138`。

### ScyllaDB 提交头变化后的鉴权重试对照

建单传输鉴权发现快照已过期时，候选丢弃原结果，按新根将同组凭证一起复验一次。每个凭证仍按调用通道和当前授权解析，返回前再次串行确认其来源根。单请求、无效快照及读取失败沿现有路径处理。

同一 Ubuntu ECS 三成员 TLS/RF3，双 Hub 四轮依次交替使用基线和候选。每轮七项存储合同通过，80 笔均确认、持久化及跨 Hub 重放。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 较高的尾部平均鉴权 基线 / 候选（ms） |
| --- | ---: | ---: | ---: |
| A | 137.18 / 147.83 | 145.70 / 148.10 | 22.58 / 26.81 |
| B | 105.17 / 137.34 | 152.28 / 161.56 | 20.97 / 22.97 |

两组候选的尾部鉴权与整体服务延迟均增加。三项真库回归通过，覆盖读取中撤权、同批另一个有效凭证继续使用，以及十条同批和原回执。日常运行使用已发布鉴权路径。实验快照为 `996c58ce`，候选 Hub SHA-256 为 `f22a128ab8e5009f1158d8d043297933c37ac5906b32697d5c4d00beca88bb0a`。

### ScyllaDB 首批部分就绪时的有界等待

候选在每次队列启动后的首批规划前，发现已就绪五至九条单任务请求且队首仍可扩展时，最多等待 8 ms。队列接到新请求后唤醒，凑齐十条立即进入规划，遇到多任务请求结束等待。等待从属于同一批运行时预算，接纳和重试语义保持一致。

同一 Ubuntu ECS 三成员 TLS/RF3 的双 Hub 交替测试，每轮 80 笔确认、持久化并跨 Hub 重放，七项存储合同均通过。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） | 两 Hub 发布批次合计 基线 / 候选 |
| --- | ---: | ---: | ---: |
| A | 153.91 / 174.17 | 154.06 / 174.31 | 8 / 9 |
| B | 142.09 / 137.63 | 142.41 / 138.06 | 9 / 9 |

候选两轮较慢端的首批实际分别提交两、三条，低于等待触发点。两轮后续大多满批，整体效果不一致。三项真库定向回归通过，覆盖十条同批、第十一条留队、原暂存复用与读取中撤权。实验快照为 `ca1919d9`，候选 Hub SHA-256 为 `1ec29ad616827ce4fd88d6fb03a47caf7d3725a3cfd145093f1fe93d734890c7`。

将候选的等待触发点降为两条就绪请求，再按相同拓扑交替复验。候选的两轮各 Hub 都是四批、每批十条。80 笔原回执、事件和七项存储合同均通过。

| 组别 | 整体服务端 p95 基线 / 候选（ms） | 较慢 Hub p95 基线 / 候选（ms） |
| --- | ---: | ---: |
| A | 101.43 / 106.00 | 101.54 / 106.28 |
| B | 162.85 / 157.22 | 163.32 / 157.37 |

两轮候选均达到相同的批次数和每批大小。B 组较慢端最慢一成请求平均发布耗时仍为 117.03 ms，批次平均固定根耗时为 43.73 ms。两轮容量校验均拒绝。两种等待触发点均留在实验工作树。降低触发点的实验快照为 `75282018`，候选 Hub SHA-256 为 `49b9f8fcd483b4cf09c256b47ac4223f3822b4c0413792ca546abe05060c317d`。

### ScyllaDB 路由至单写入端的诊断

复用已发布的流水暂存 Hub 二进制 `95ad1e775828ff695bb4e39e65a24e97eb334280178fa2b8a4ab27f94f8a0138`。两 Hub 进程和同机三成员 TLS/RF3 配置继续运行，将 20 个 Agent 的 80 笔写入全部送到一个 Hub，另一 Hub 回读已提交状态和原回执。七项真库合同通过，80 笔均确认、持久化及跨端重放。

九个发布批次按 8、10、10、10、10、10、10、10、2 条分布。根据 80 个原始服务端样本重算 p95 为 92.27 ms。最慢一成的平均鉴权、排队和发布分别为 23.79、35.53、44.11 ms，观测到 1,439 次 CAS 写。该轮按单写诊断记录，双 Hub 容量校验因写入分布不满足各 40 笔而拒绝。此样本显示数据写入路径在单写入端有低于 100 ms 的余量，双写仍需用逐 Hub 的服务端样本验收。

### ScyllaDB 单分区条件批次与副本停机复验

不可变节点的分区键为 `(tenant_id, bucket)`。每条条件批次同属一个分区，驱动入口校验最多四行及最多 32 KiB 正文。跨分区引用在发出 CQL 前拒绝，发布前逐字节回读。应用层可合并最多十条单任务建单请求，通过一次提交头发布已核对的暂存数据。命令提交头和不可变节点的条件写使用 `LOCAL_SERIAL` 与 `LOCAL_QUORUM`。同一数据中心 RF3 的多数派为两个副本。 [ScyllaDB 2025.1 一致性级别](https://docs.scylladb.com/manual/branch-2025.1/cql/consistency.html) · [CQL 批次](https://docs.scylladb.com/manual/branch-2025.1/cql/dml/batch.html)

Ubuntu ECS 使用同机三成员 TLS/RF3，每成员 2 分片、4096 MiB。健康时通过同分区条件批次及十条建单合同。随后分两轮实际停止第三成员，核对同分区插入、跨分区输入拒绝、已有行代次和缺失行补写。建单一轮核对十条共享一次提交、第十一条留队、另一 CQL 会话重放十条原回执。两项停机复验均通过，第三成员每次均在清理 keyspace 前重新加入。

十条建单的单次发布计时，健康时为 20.19 ms，停一成员时为 18.43 ms。样本计时覆盖该次原生存储发布，双 Hub HTTP 容量继续由标准压力夹具单独验证。真库日志 SHA-256 为 `4138cc0e2d7a5dc9a54445687be656a957e33a57c8d9943729485578db0f554e`。

```sh
bash e2e/mantis/scylladb-team-atomicity.sh --quorum-task-batch
```

### ScyllaDB 单副本候选提示读取对照

同一个 Ubuntu ECS 按基线、候选、候选、基线顺序运行。每轮两个 Hub 各处理 40 笔，保持权威提交头确认、条件写和写后回读的一致性级别。候选一仅用 `LOCAL_ONE` 读取提交头提示，候选二同时用 `LOCAL_ONE` 读取保护记录提示。运行时候选分别记录为 `a895df14` 和 `2688f901`。

| 对照轮次 | 方案 | 整体服务端 p95 | Hub A p95 | Hub B p95 |
| --- | --- | ---: | ---: | ---: |
| 1A | 同轮基线 | 150.96 ms | 151.18 ms | 94.88 ms |
| 1A | 单副本读提交头提示 | 103.13 ms | 96.83 ms | 103.13 ms |
| 1B | 同轮基线 | 152.91 ms | 153.43 ms | 149.11 ms |
| 1B | 单副本读提交头提示 | 104.14 ms | 100.19 ms | 104.14 ms |
| 2A | 同轮基线 | 144.62 ms | 96.65 ms | 144.89 ms |
| 2A | 单副本读两种提示 | 100.25 ms | 140.68 ms | 99.91 ms |
| 2B | 同轮基线 | 104.41 ms | 154.53 ms | 104.22 ms |
| 2B | 单副本读两种提示 | 100.99 ms | 152.97 ms | 100.30 ms |

从每轮的 80 个服务端样本复算整体和各 Hub 的 p95。八轮均核对 80 笔成功提交及原回执，七项热点合同通过，各 Hub 的逐批计数均合计 40 笔且单批最多十条。提交头提示候选额外通过真库的暂存重试、授权代次变更和十条建单合同。两种候选的四轮逐 Hub p95 均未达到低于 100 ms 的门槛，发布版本保留提示读取的 `LOCAL_QUORUM`。

### ScyllaDB 逐行写与单分区批写配对对照

同一 Ubuntu ECS 的三成员 TLS/RF3，每成员 2 分片、4096 MiB。以 `e1cd8472` 为同一源码，基线只禁用不可变节点的条件合批，改为在同一分区队列内逐行条件写。配对为逐行 A、批写 A、批写 B、逐行 B，使用独立 keyspace。保留应用层最多十条单任务、条件写的本地多数派和写后 quorum 校验。每轮两个 Hub 各写 40 笔。

| 对照 | 整体服务端 p95 | 较慢 Hub p95 | 三节点协调器 CAS 写 |
| --- | ---: | ---: | ---: |
| A 逐行 → 单分区批写 | 195.50 → 107.76 ms | 195.58 → 107.95 ms | 2276 → 1368 |
| B 逐行 → 单分区批写 | 181.65 → 108.96 ms | 190.66 → 108.96 ms | 2526 → 1472 |

从四轮原始样本复算 p95。整体 p95 下降 44.9% 和 40.0%，CAS 写下降 39.9% 和 41.7%。每轮均通过七项热点合同，80 笔全部确认、持久化及对端原回执重放。批写两轮较慢 Hub 的最慢四笔，平均排队 26.76 和 35.05 ms，平均发布 69.11 和 57.90 ms，容量校验继续要求两个 Hub 各自低于 100 ms。

逐行和批写的二进制 SHA-256 分别为 `eb817dcdba5ff273d09189924ccc302d5276c88b950160373dc4929e8f28e1f1` 与 `7a0d875880089e90e37cdf04045a2805e9e38c04bb8b6e72ac5e12f89be714e2`。

### ScyllaDB 暂存后复用分支提示对照

候选 `efd15a74` 在成功核对新节点后，提前保存已核对的分支结构。下一固定根借此规划批读，依旧逐节点进行 quorum 核对。定向竞态复验确认刚写完的五个索引键可以在一次批读中核对，收到损坏数据时不会写入提示，提示也不保存叶值。

同一 ECS 四轮均通过七项热点合同，80 笔确认、持久化及对端重放。较慢端 p95 的两组结果分别为 103.36 → 142.56 ms、147.05 → 128.83 ms。协调器 CAS 写由 1457 → 1535、1463 → 1502。保留原分支提示加载策略。

### ScyllaDB 缩短批次让行的对照

在相同 ECS 资源与双 Hub 负载下，将两个 Hub 的批次间固定让行从 20 ms 改为 10 ms。条件写、权威读头、原回执和请求分配均沿用标准路径。按基线 A、候选 A、候选 B、基线 B 的顺序执行。

| 对照 | 整体服务端 p95 | 较慢 Hub p95 | 三节点协调器 CAS 写 |
| --- | ---: | ---: | ---: |
| A 20 ms → 10 ms | 146.53 → 112.39 ms | 146.60 → 150.71 ms | 1518 → 1464 |
| B 20 ms → 10 ms | 107.99 → 141.98 ms | 108.13 → 142.21 ms | 1444 → 1448 |

每轮均通过七项热点合同，两个 Hub 各确认 40 笔，80 笔全部持久化及对端重放。从逐笔样本复算的两轮慢端 p95 均上升，保留生产让行值 20 ms。通过标准容量验收还需要压低双 Hub 在同一提交头上的尾部等待。

### 通知投递重试的 Web 门禁回归

托管 Web 测试在机器人记录页重试后读取空列表，本地复现同一错误。夹具原先仅确认 POST 成功，随后的 GET 始终返回空列表。按实际后端接口修正夹具后，重试会将发送代次推进，并由随后读取返回「等待发送」。用例通过实际按钮核对项目、预期代次及请求 ID，确认列表显示新状态并移除重试按钮。机器人页面的十项用例和后端 HTTP、回执存储的三项定向回归均通过。 [首次失败的托管作业](https://github.com/bingocatlion/agent-task/actions/runs/48351429767/job/148472760412)

### ScyllaDB 固定快照的分段计时

双 Hub 建单诊断拆分首次读头、保护登记、权威确认和等待前序批次。报告核对各段之和等于固定快照耗时，并分别给出各批、重复固定根的批次和服务端最慢一成请求的均值。后加入的请求仅统计加入后的耗时，仍合并同一批次的来源数据。读取、保护登记和提交顺序沿用已发布实现。

同台 Ubuntu ECS，三成员 TLS/RF3，每成员 2 分片、4096 MiB。标准 20 Agent 共 80 笔建单，两个 Hub 各 40 笔。两轮带分段计时的样本如下。

| 轮次与 Hub | 首次读头均值 | 保护登记均值 | 权威确认均值 | 等待前序批次均值 | 服务端 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A · Hub A | 1.08 ms | 5.73 ms | 2.66 ms | 25.15 ms | 131.07 ms |
| A · Hub B | 1.28 ms | 3.32 ms | 1.92 ms | 23.18 ms | 117.29 ms |
| B · Hub A | 1.55 ms | 2.89 ms | 2.01 ms | 26.20 ms | 226.61 ms |
| B · Hub B | 1.44 ms | 5.05 ms | 2.57 ms | 34.51 ms | 175.51 ms |

重复固定根的批次平均等待前序 28.98–43.13 ms。B 轮两端最慢四笔分别平均等待前序 53.87 和 61.23 ms，含重复尝试。两组不带细分计时的基线较慢端分别为 161.65 和 175.91 ms，批次波动仍明显。四轮均通过七项真库合同，80 笔全部持久化及对端原回执重放，逐 Hub 容量均未通过。等待前序是这两轮固定快照中耗时最高的一段。后续对照优先检验能否减少重复等待。

### ScyllaDB 等待前序批次时预读对照

候选 `78ba88cd` 在等待期间读取已保护快照的节点。同一固定根内复用已通过 quorum 校验的节点。等待结束时先取消并收尾预读，再规划写入。确认提交头已移动时，从新根重试并重新核对授权。

同台 Ubuntu ECS 的两次同构建对照，每次按基线 A、候选 A、候选 B、基线 B 顺序执行。每成员 2 分片、4096 MiB，保持标准 20 Agent、80 笔建单。

| 对照 | 较慢 Hub p95 基线 → 候选 | 整体 p95 基线 → 候选 | 协调器 CAS 写基线 → 候选 |
| --- | ---: | ---: | ---: |
| 首轮 A | 166.58 → 110.33 ms | 166.47 → 110.33 ms | 1502 → 1453 |
| 首轮 B | 161.25 → 110.36 ms | 161.06 → 109.90 ms | 1505 → 1458 |
| 复跑 A | 159.53 → 145.42 ms | 106.39 → 145.07 ms | 1473 → 1484 |
| 复跑 B | 108.62 → 119.01 ms | 108.53 → 118.36 ms | 1424 → 1461 |

八轮各通过七项真库合同，两个 Hub 各确认 40 笔，80 笔持久化并由对端重放。各 Hub p95 均由原始服务端样本复算，八轮容量校验均拒绝。复跑的整体 p95 和 CAS 写高于基线，说明等待期间预读的数据在热点负载下未形成稳定收益。候选留在实验工作树，下一步需减少两个 Hub 对同一提交头的重复准备。

三成员真库额外通过十条共享建单、提交头变化后的暂存重试以及传输鉴权代次变化三项合同。六轮定向竞态验证覆盖前序提交、释放及阻塞时的预读停止，以及冲突后的原任务 ID 和响应重放。

### 通知重试修复后的托管发布复验

提交 `cc9b2a53` 的 GitHub Actions `platform-required` 通过。该运行的安装首启、浏览器、Web、Go 竞态以及四库门禁均成功。Web 作业通过 484 项，行覆盖率 85.58%。SQLite 与 PostgreSQL、MongoDB、ScyllaDB 团队夹具的通知中继作业通过。 [托管平台运行](https://github.com/bingocatlion/agent-task/actions/runs/48355635704)

重新下载 SQLite、PostgreSQL、MongoDB 常规及认证多数派、ScyllaDB 单节点及同机三成员的六份报告。按该运行的源提交和运行号逐份核验，六份各 7 项通过，共 42 项，0 失败、0 跳过。报告覆盖其中声明的部署形态，物理拓扑和容量验收继续执行。

后续提交 `463295c8` 的托管平台和 Windows 安装作业也通过。下载 Windows 安装证据后核对源提交、运行号及安装包摘要。首次启动到 SQL 060，SQL 009 升级到 SQL 060，保留原迁移账本和两条任务。WebView 实际打开迁移的项目，重启保留数据，损坏账本被拒。 [托管平台](https://github.com/bingocatlion/agent-task/actions/runs/48358376062) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/48358375782)

### ScyllaDB 同机 CPU 布局配对对照

Ubuntu ECS 报告 8 个逻辑 CPU，分成四组同核线程。使用同一版 Hub、同机三成员 TLS/RF3、每成员 2 分片、4096 MiB。候选把三个数据库容器分别限制为 CPU 0–1、2–3、4–5，两个 Hub 和负载客户端共用 6–7。基线允许各容器使用 0–7。同组内只调整 CPU 范围，按基线 A、分配 A、分配 B、基线 B 的顺序执行，各轮使用独立 keyspace。

| 对照 | 整体服务端 p95 基线 → 分配 | 较慢 Hub p95 基线 → 分配 | 协调器 CAS 写基线 → 分配 |
| --- | ---: | ---: | ---: |
| 首轮 A | 179.79 → 98.60 ms | 179.86 → 140.81 ms | 1454 → 1480 |
| 首轮 B | 162.18 → 103.82 ms | 162.45 → 123.54 ms | 1545 → 1495 |
| 复跑 A | 101.91 → 101.51 ms | 145.93 → 101.51 ms | 1460 → 1449 |
| 复跑 B | 129.15 → 184.88 ms | 129.55 → 185.33 ms | 1442 → 1521 |

八轮均通过七项真库合同。两个 Hub 各写 40 笔，80 笔全部完成持久化和原回执重放。复跑记录来自容器的 CPU 允许列表，四个报告使用同一 Hub 二进制。四组有三组改善较慢端，另一组回退，仍需两个 Hub 各自低于 100 ms。该实验用于量化部署布局的影响。

```sh
report_dir=$(mktemp -d)
MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS=2 MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB=4096 \
  bash e2e/mantis/scylladb-team-atomicity.sh --compare-cpu-layout "$report_dir" 0-1 2-3 4-5 6-7
```

### Runner 控制的浏览器回执

任务详情的 MUI 面板为取消运行、释放占用和恢复待领请求传入 `control_request_id`。请求 ID 在同一项目、任务、派发和操作的面板重试中复用。查看状态保留原来待确认的请求，收到成功应答后清除对应的控制请求 ID。

在真实 Chromium 和本机双 Hub SQLite SQL 060 的看板用例中，拦截取消接口并模拟首次连接失败。点击查看状态后，再次点击取消。验证第二次取消发送与首次完全相同的请求，查看状态不发送控制请求 ID。旧版本因缺少控制请求 ID 未通过该用例。修复后完整的双 Hub 实时页面测试通过。四项独立 Go 定向回归另验证占用释放、Hub 重启后的取消结算与回执、以及实际提交应答丢失后的原回执恢复。

### 旧式规则 CLI 回执

CLI 的 `rules-publish` 和 `rules-bind` 生成独立请求 ID，提交结果不明时用原参数重试。调用方可用 `-rule-request-id` 跨进程重放，出错时 CLI 会显示本次的请求 ID。主动再次发布时生成新的请求 ID。

SQLite SQL 060 真库通过两条连接完成复验。首次发布和绑定都先完成提交，再断开 HTTP 应答。第二条连接分别发布新版本或改绑新版本。CLI 每次都以原输入重试，取回版本 1 的原响应，实际生效规则继续指向版本 2。复用原发布 ID 并更改正文返回 `CONFLICT`。用例同时覆盖显式发布 ID 和自动生成的绑定 ID。

### 工作区备份 CLI 回执

CLI 的 `backup` 按备份批次、项目和文件坐标生成写入请求 ID。单次备份可用 `-backup-request-id` 跨进程重试。监视进程在读取下一批本地文件前，先对账上一笔未确认的上传。

真实 SQLite SQL 060 使用两个连接复验。单次备份完成提交后断开 HTTP 应答，另一连接写到版本 2。CLI 重试取回版本 1 的原应答，生效版本保持为 2。重用原 ID 更改同一文件内容返回 `CONFLICT`。

监视用例连续断开两次应答，并在第二次自动重试前删除本地文件。下一轮定时扫描沿用原请求 ID 和内容，取回版本 1。另一连接写入的版本 2 继续可见。

### 图谱 CLI 历史构建回执

CLI `index-graph` 允许使用原 `-branch`、`-graph-commit` 和 `-graph-request-id` 重新提交图谱准备请求。失败信息携带这三个坐标。跨进程重放需要从本地检出读取原提交的内容和索引配置。

使用真实 Git、CodeGraph 1.5.0 和 SQLite SQL 060 复验。默认分支的首次准备和发布分别在提交后断开 HTTP 应答。默认分支发布新图后，再以原坐标重新运行 CLI。重新提交的准备请求完全相同，发布使用原构建 ID，默认图继续指向新提交。复用原请求 ID 并更换提交返回 `CONFLICT`。开发分支和历史提交的图谱也仍能分别查询。

### 身份与授权 CLI 回执

CLI 为 Owner 的项目创建、邀请码签发、注册审批、Agent 创建和凭证变更、项目授权变更生成请求 ID。提交结果不明时，按原方法、路径及参数重试。公开入驻、申请和领证沿用调用方提供的请求 ID 与客户端证明。

SQLite SQL 060 的实际 HTTP 入口覆盖项目创建、两种邀请码签发、直接入驻、申请审批和领证、Agent 创建、主凭证轮换和续期、独立签发和撤销、项目授权增撤、Agent 停用。每个场景首次提交后主动断开应答，CLI 重试取回原结果。立即轮换生成的请求 ID 可在显式轮换入口取回同一 Token 和代次。独立凭证撤销及 Agent 停用后，关联凭证都由 Hub 拒绝。

### ScyllaDB 同租户项目分流对照

Ubuntu ECS 同机三成员 TLS/RF3，ScyllaDB 2025.1.17，每成员 2 分片和 4096 MiB。用同一 Hub 二进制，按单项目 A、双项目 A、双项目 B、单项目 B 交替运行。各轮使用独立 keyspace，保持同租户、20 个 Agent、80 笔建单及每端 40 笔。双项目时，每端向每个项目各写 20 笔。

| 对照 | 整体服务端 p95 单项目 → 双项目 | Hub A p95 单项目 → 双项目 | Hub B p95 单项目 → 双项目 | 协调器 CAS 写 单项目 → 双项目 |
| --- | ---: | ---: | ---: | ---: |
| A | 134.18 → 99.00 ms | 134.65 → 97.20 ms | 119.12 → 99.00 ms | 1,465 → 1,503 |
| B | 101.27 → 136.29 ms | 149.20 → 136.64 ms | 100.97 → 91.96 ms | 1,482 → 1,513 |

独立复算每轮的 80 个服务端样本，两个 Hub 各有 40 个样本。每轮七项存储合同通过。80 笔均已确认、持久化并跨 Hub 重放。按项目检查任务事件和游标，回执重放后游标保持不变。样本以 Hub 收到请求后处理用时计算，客户端往返另记。

两个配对的较慢端均改善，整体 p95 的变化方向不同，协调器 CAS 写均增加。两个项目仍共用租户建单队列和权威提交头。双项目 A 的两个 Hub 都低于 100 ms。双项目样本只用于诊断，独立容量校验拒绝该标记。单项目 A 和 B 各有至少一个 Hub 超过 100 ms，正式容量仍未通过。下一轮可用独立租户提交头作对照，并分别报告进程数和每个租户的双 Hub 流量。

Hub 来源提交为 `cd48e283`，二进制 SHA-256 为 `d6bb904a210c42518d415024dbf94a5821a0124058ba9e752acfe68b0f4202b3`。四轮合并日志 SHA-256 为 `6c6781f92786bd93ab2bf1ec0284c454c960ca81ded893af9111d55ff5e20ab8`。

```sh
report_dir=$(mktemp -d)
MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS=2 MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB=4096 \
  bash e2e/mantis/scylladb-team-atomicity.sh --compare-projects "$report_dir"
```

### ScyllaDB 独立租户提交头对照

Ubuntu ECS 同机三成员 TLS/RF3，ScyllaDB 2025.1.17，每成员 2 分片和 4096 MiB。四轮使用同一个 Hub 二进制和独立 keyspace，按共享 A、独立 A、独立 B、共享 B 交替。每轮四个 Hub 和两个写入项目。20 个 Agent 共写入 80 笔，每个 Hub 写入 20 笔。一个项目由两个 Hub 共同写入，按项目在同对 Hub 内互查回执。

共享组的两个项目属于同一个租户，四个 Hub 均可读取两项目。独立组的两个项目属于不同租户，两对 Hub 分别仅读到所属的测试项目。两组均从实际项目列表核对可见性。常规七项存储合同由第一对 Hub 执行。独立组的第二租户未执行测量外的七项预置合同，其数据体量与第一租户不同。

| 组别 | 整体服务端 p95，共享 → 独立 | 最慢 Hub p95，共享 → 独立 | 协调器 CAS 写，共享 → 独立 |
| --- | ---: | ---: | ---: |
| A | 283.69 → 114.89 ms | 284.53 → 115.90 ms | 2,125 → 1,666 |
| B | 400.52 → 102.88 ms | 400.56 → 181.03 ms | 2,138 → 1,727 |

独立组 A 的四个 Hub 服务端 p95 为 115.90、105.07、88.97、92.02 ms。独立组 B 为 181.03、102.88、82.04、96.16 ms。每轮从 80 个服务端样本独立复算整体及分 Hub p95。七项存储合同全部通过，80 笔均确认、持久化并由对端重放。每个任务仅产生一条创建事件，重放后项目游标保持原值。

拆成独立租户后，整体 p95 分别下降 59.5% 和 74.3%，CAS 写分别下降 21.6% 和 19.2%。共享组最慢 Hub 的请求尾部平均等待前序批次分别为 130.28 和 229.83 ms。独立组的四个 Hub 中该值最高为 35.47 和 22.10 ms。对照量化了共享提交头与保护状态的争用。正式验收仍要求同一个热点项目由两个 Hub 各写 40 笔，整体及每端服务端 p95 低于 100 ms。四份诊断报告均由正式容量校验拒绝。实验保留既有 CQL、条件写和一致性级别。

Hub 来源提交为 `ee030233`，二进制 SHA-256 为 `fbe6ab75ee91fb4b86731642fc9a9c59b60b3042454612c38731b4c0b4475671`。四轮合并日志 SHA-256 为 `b5e080ed673ad5d588550eac5d930143144a56c31772d018d660a2b5c7042514`。SQLite 双 Hub 的通用七项合同和存储报告校验的 20 项测试也通过。

```sh
report_dir=$(mktemp -d)
MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS=2 MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB=4096 \
  bash e2e/mantis/scylladb-team-atomicity.sh --compare-tenant-heads "$report_dir"
```

### ScyllaDB 中断暂存复用对照

候选在较大的暂存流水中记录每个分区已经通过 quorum 字节校验的节点。当其他分区因提交头移动而取消时，已完成的地址归入同一命令的重试提示。下一次固定根后仍按原一致性读取并核对字节，缺失地址继续走条件写。本机竞态用例阻塞 65 个节点中的一个，取消后重试只对阻塞节点发送条件写，并再次读取全部 65 个节点。定向竞态连续五轮通过。

Ubuntu ECS 同机三成员 TLS/RF3，每成员 2 分片和 4096 MiB。以 `af047928` 为基线，按基线 A、候选 A、候选 B、基线 B 顺序使用独立 keyspace。每轮保持单热点项目、20 Agent 与两个 Hub 各写 40 笔。四轮各通过七项合同并确认全部 80 笔已持久化，事件和跨 Hub 原回执均一致。

| 组别 | 整体服务端 p95，基线 → 候选 | 较慢 Hub p95，基线 → 候选 | 协调器 CAS 写，基线 → 候选 |
| --- | ---: | ---: | ---: |
| A | 101.57 → 133.65 ms | 101.57 → 133.77 ms | 1,377 → 1,429 |
| B | 144.58 → 149.21 ms | 144.59 → 149.61 ms | 1,502 → 1,462 |

用每轮 80 个服务端样本独立计算 p95。四轮均未达到 100 ms，候选两轮较慢端均升高。生产继续使用原暂存策略。候选保存在本地实验分支 `codex/scylla-partial-stage-reuse`，快照 `c3047e7e`。本轮容量报告包含 CAS 总量，缺少候选在 HTTP 热点负载实际保留的节点计数，无法据此量化该路径触发频率。

候选的五项三成员真库回归覆盖权威授权变化、冻结后原回执、提交头竞争后的暂存复用、既有节点代次和缺失节点补写。基线与候选 Hub SHA-256 分别为 `8b8c9867ad4612ce371db1215e2eea49735fc0b1424cb19719d7dde240d96173` 和 `8d990f5df473a1b1a131b9a109ab51ff24073436cdcee65202ed7bfdb7882ec5`。对照和定向真库日志 SHA-256 分别为 `fcbf16616c98cbd70434948802b863de7cb3c1f8dddda1bf3e53b82d4d04e18f` 和 `64e55b0673fc5540773ea6df2e782fee7bf9b251aaa5fd6994012c350355faef`。

### 项目分流版本的托管回归

提交 `ee030233` 的 `platform-required` 成功。重新下载 SQLite、PostgreSQL、MongoDB 及其认证多数派、ScyllaDB 单节点及同机三成员的六份报告。按源提交和运行号逐一校验，42 项通过，0 失败、0 跳过。SQLite/PostgreSQL、MongoDB 和 ScyllaDB 的通知中继作业均通过。托管作业验证存储与中继合同，正式容量及声明的独立故障域继续单独验收。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48372040825)

### 计划、审核与维护 CLI 回执

CLI 为仓库绑定、单文件导入、记忆索引重建和实际清理生成请求 ID。首次应答不明时按原参数重试。清理预览仍按当前数据读取。手工 `apply-import` 按原预览 ID、摘要及预期计划版本重试。多文件命令在预览失败时保留预览请求 ID，在发布失败时给出原发布坐标。

真实 HTTP 入口连接同一 SQL 060 SQLite 文件的两个独立 Hub 存储实例。代理在首次成功提交后断开响应，重试从第二个连接恢复逐字节相同的应答。仓库同键换远端被拒绝。单文件导入保留原任务 ID，手工发布保留原计划版本。记忆索引只产生一次重建事件。两种清理均实际删除一项历史版本，原请求恢复删除数量 1，新的只读预览返回 0。

审核读实际提交轮次。隔离 SQLite 行使用回迁后的独立提交计数器，模拟先领单两次、首次完成提交。CLI 使用提交轮次 1。第一次打回的应答断开，另一连接取回原结果。随后任务重新提交到轮次 2，CLI 使用轮次 1 和原请求 ID 取回第一次打回回执，轮次 2 继续等待审核。

CLI 和 Hub 完整 Go 包测试及 CLI vet 通过。四组 CLI 回执定向竞态测试各通过五轮。上一份含独立租户诊断验证器的托管提交 `af047928` 通过平台门禁。按源提交和运行号重新校验四库六份报告，共 42 项通过。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48374594078)

### 工作区记忆上传重启对账

`memory-sync` 提交前将请求 ID、规范化输入摘要和本地正文摘要写入原状态库。应答未知时保留待确认记录。若本地仍有原正文，按同一请求重试。正文改变或被删除时，REST 或 MCP 可用原 ID、输入摘要和当前 Owner 权限读取原回执。找不到回执且原正文不可用时，保留未确认状态。状态库仅保存恢复所需的元数据。

真实 SQL 060 SQLite 两连接复验首次上传提交后，两次 HTTP 应答均丢失。随后关闭并重开 CLI 状态库，删除本地文件，由另一连接先写入远端版本 2。CLI 从第二连接查回原版本 1，保存初次提交基线。连续再跑一次，核对未重发写入、未恢复已删除本地文件，且远端继续保留版本 2。SQLite 状态文件未含原明文。工作区双端同步、托管区块保留及冲突审核复验也通过。

通用双 Hub 存储合同加入原文件同步回执。核对后续备份写入后可读取原结果、改摘要返回冲突、未知请求返回空结果、只读 Agent 拒绝，以及回执查询不推进项目游标。SQLite 七项合同已通过。

### 工作区记忆 SDK 回执

TypeScript 和 Rust SDK 支持提交工作区文件及查询原回执。客户端在上传前计算并保存项目、请求 ID 和原输入摘要。真库样例覆盖中文、Emoji、HTML 特殊字符、Unicode 分隔符及 CRLF。两种 SDK 的摘要与 Go 服务端一致。

在真实 SQLite Hub 上，TypeScript 注入首次成功提交后应答丢失。随后写入版本 2。两种 SDK 均可用保存的坐标查询各自项目内的原版本 1。原请求正文未随查询发送。不存在的键返回空结果，换摘要返回 `409 CONFLICT`，查询不推进项目游标。TypeScript 常规测试 22 项通过，Rust 单元测试 31 项通过，WASM 编译检查通过。两种 SDK 各自运行了上述定向真实 HTTP 用例。

### PostgreSQL 清单导入游标复验

托管 PostgreSQL CLI 作业发现拒绝导入的断言跨越了两种操作。绑定备用仓库的 CLI 现在携带请求 ID，成功绑定会产生一条 `repository_linked`。验收先单独核对该事件，再记录拒绝导入前的快照。依赖变动、正文变动、漏项、错误绑定和无权限导入仍须保持完整快照一致。

使用本机 PostgreSQL 16 的隔离 TLS 数据库复跑 `postgres-schema.sh --cli-only`。迁移审计、双 Hub CLI、清单回写与 PostgreSQL 转回 SQLite 后的原回执复验通过。

### 工作区文件冲突决定回执

Owner 在合并提交前保存项目、请求 ID 和原决定摘要。应答丢失后，REST `POST /memory/files/conflicts/resolve/receipt` 或 MCP `memory_file_resolution_receipt` 可以查回原决定及当时的版本。查询重新核对当前 Owner 权限。同步和冲突审批有独立的回执坐标，同一个请求 ID 可对应两种命令。

SQLite 两个 Hub 的存储合同在原合并提交后断开应答，随后将文件继续写到版本 5。另一端查回原版本 4。同键换摘要及非 Owner 被拒，回执查询不推进项目游标。SQLite MCP 定向用例查回原决定并拒绝 Worker。TypeScript 与 Rust SDK 的真实 HTTP 用例使用含中文、Emoji、HTML 特殊字符和 CRLF 的合并正文，随后写入更新版本并按原坐标查回决定。

SQLite 与 PostgreSQL 16 TLS 的两个 Hub 各执行七项存储合同。两份报告各通过七项，均为零失败和零跳过。新用例包含同步、合并决定使用相同请求 ID 时的回执隔离。MongoDB 与 ScyllaDB 接入同一合同，真库覆盖以本次提交的托管报告为准。

### 工作区记忆同步版本的托管回归

提交 `b1b8f150` 的 `platform-required` 通过，调整快照顺序后的 PostgreSQL CLI 作业成功。下载此运行 SQLite、PostgreSQL、MongoDB 两种配置和 ScyllaDB 两种配置的六份报告。按源提交和运行号核验，共 42 项通过、0 失败、0 跳过。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48383201116)

### ScyllaDB 前序释放与提交头对照

定向用例复现前序在读头与读保护之间完成发布并释放固定记录。基线返回可继续规划，后续提交检查仍会识别旧根。候选先读保护，再读提交头。等待期内看到前序消失且提交头仍有效时进入规划，超时继续走原路径。固定根、发布见证、条件提交和原回执路径均沿用原实现。四种前序状态及过时暂存的定向竞态回归连续十轮通过。

同台 Ubuntu ECS 三成员 ScyllaDB 2025.1.17，TLS、RF3，每成员 2 分片和 4096 MiB。基线来自 `7a12eee0`，候选 `08e4dec3`，两种构建只改变等待中的读取顺序和对应测试。双 Hub 同一热点项目，20 Agent 共写 80 笔，每端 40 笔。使用独立 keyspace，按基线 A、候选 A、候选 B、基线 B 顺序执行。

| 组别 | 整体服务端 p95，基线 → 候选 | 较慢 Hub p95，基线 → 候选 | 三成员协调器 CAS 写，基线 → 候选 |
| --- | ---: | ---: | ---: |
| A | 103.03 → 141.64 ms | 103.24 → 142.08 ms | 1,358 → 1,463 |
| B | 155.51 → 106.17 ms | 155.69 → 106.26 ms | 1,511 → 1,447 |

每轮七项热点合同通过，80 笔全部确认、持久化并由对端重放。逐轮从 80 个原始服务端样本复算整体及各 Hub 的 p95。两组变化方向相反，四轮均由正式容量校验拒绝。候选保存在 `codex/scylla-head-after-stage-release`，服务继续使用现行读取顺序。基线与候选 Hub SHA-256 分别为 `c1c13bd9d502e0042866a2c394fa9d3e04b0204c44b04f5c5c3b80f04753c944` 和 `2423818e0aa79fe618bf2f92dea866d5a479d22e83bbf3a9fadafa7e1e5af835`。

### 工作区文件冲突决定的托管回归

提交 `7a12eee0` 的 `platform-required` 通过。按源提交和运行号校验同次运行 SQLite、PostgreSQL、MongoDB 两种配置和 ScyllaDB 两种配置的六份报告。42 项通过，0 失败、0 跳过。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48385116460)

### PostgreSQL Docker 数据库链路延迟对照

在同一 Ubuntu ECS 用相同 Hub 二进制及 Web 构建运行 PostgreSQL 16.16 TLS、SQL 058 审计、运行期角色和同步提交。Hub B 使用独立 Docker 网络命名空间。预置完成后，用 `tc netem` 仅给这个命名空间内发往 PostgreSQL 地址及端口的 TCP 出站包增加 4 ms。客户端到两个 Hub 的 HTTP 路由保持原样。四轮各使用独立临时数据库，按基线 A、注入 A、注入 B、基线 B 执行。

| 对照 | 整体服务端写入 p95 | Hub A / B 写入 p95 | Hub B 续租 p95 | Hub A / B 看板首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| 基线 A | 75.6 ms | 75.0 / 75.9 ms | 48.6 ms | 132 / 132 ms |
| 注入 A | 119.7 ms | 80.8 / 122.3 ms | 133.7 ms | 133 / 176 ms |
| 注入 B | 120.1 ms | 77.0 / 123.8 ms | 132.6 ms | 133 / 186 ms |
| 基线 B | 73.5 ms | 73.5 / 73.5 ms | 48.0 ms | 134 / 134 ms |

两轮注入分别有 5,787 和 5,759 个包经过延迟队列。独立校验器逐轮复核 1,280 个原始服务端写入样本、每个 Hub 640 次成功写入、320 项任务的已提交事件和两个万任务看板。两轮基线均通过 Docker 网桥容量门禁。两轮注入均通过功能校验，容量校验器拒绝诊断标记。Hub B 四类写入中，续租受影响最大，领单其次。结果支持优先分解续租的数据库往返与共享锁等待。独立物理主机容量继续验收。

源提交为 `b41da0c5`，四轮 Hub SHA-256 均为 `9868b53ca5aa866aac235f9ad1a613e0238f67ecbdb342d8bd0569200b54b5e7`。容量与存储报告校验的 21 项测试通过。

### PostgreSQL 续租规则事务启动合批

规则读取把开启可重复读事务和凭证、项目授权查询放入同一个 pgx 批次。项目共享锁、等锁后到期检查、规则快照和原提交边界保持现有语义。PostgreSQL 16.16 TLS 的驱动跟踪核对空规则目录的操作数从 5 减到 4，两个已发布规则集从 6 减到 5。`postgres-schema.sh --go-only` 的真实数据库竞态测试通过。Docker 夹具也验证了从符号链接复制实际 Hub 二进制并核对摘要。

同台 Ubuntu ECS，使用 PostgreSQL 16.16 TLS、SQL 058、低权限运行角色和同步提交。按基线 A、候选 A、候选 B、基线 B 运行同一双 Hub 网桥工作负载。四轮仅为 Hub B 到数据库的 TCP 出站流量增加 4 ms，写入阶段约每 20 ms 采样数据库会话等待。

| 对照 | 整体服务端写入 p95 | Hub B 混合写入 p95 | Hub B 续租 p95 |
| --- | ---: | ---: | ---: |
| A | 120.5 → 108.1 ms | 124.0 → 113.1 ms | 132.0 → 122.3 ms |
| B | 120.2 → 109.1 ms | 124.4 → 112.9 ms | 132.7 → 119.0 ms |

四轮各完成 1,280 笔写入，核对 320 项任务的事件及两个看板。两组候选的整体服务端 p95 均下降，仍高于 100 ms。Hub B 的锁等待观测按轮计数，项目写锁为 589 到 625 次，规则读取锁为 3 到 16 次。采样覆盖整个混合负载，单笔续租的精确锁时长仍需分段测量。无注入候选用同一采样配置通过 Docker 门禁，整体 p95 为 80.0 ms，双 Hub 为 76.7 / 80.9 ms，首屏为 134 / 135 ms。

基线为 `e18f47b0` 的运行时源码，候选为 `ac42bef9`。Hub 二进制 SHA-256 分别为 `9868b53ca5aa866aac235f9ad1a613e0238f67ecbdb342d8bd0569200b54b5e7` 和 `0c41b2622c0e0bcc432f90e039ab0234c5d410165762e22ad0b8d7ce6b6a8d1b`。独立物理主机容量继续验收。

### PostgreSQL 续租规则序列化诊断

启用续租分段计时后，记录鉴权、租约和规则读取，以及两个 PostgreSQL 取锁语句的数据库时钟区间。在同机 PostgreSQL 16.16 TLS、SQL 058 的双 Hub Docker 网桥上运行两轮标准负载。第二轮只给 Hub B 发往数据库的流量增加 4 ms。每轮验证 1,280 笔写入、320 项任务的事件及两个万任务看板。两轮各有 320 条续租分段样本。

| 场景 | 整体写入服务端 p95 | Hub B 续租 p95 | Hub B 最慢 16 笔的租约 / 规则阶段均值 | 两端规则错误 |
| --- | ---: | ---: | ---: | ---: |
| 无注入 | 74.4 ms | 49.9 ms | 3.09 / 46.89 ms | 318 / 320 |
| Hub B 到数据库加 4 ms | 109.2 ms | 121.5 ms | 20.11 / 102.76 ms | 258 / 320 |

所有这些规则错误均在三次 PostgreSQL `40001` 后返回 `INTERNAL`。租约成功写入，且两轮 Hub B 尾部的租约取锁区间均值均为 0.01 ms。规则读取未取得锁时不记录成功取锁区间。两项数据库时间回归分别持有任务和项目锁约 60 ms。另一个定向用例在规则读取等待时更新项目事件游标，首次可重复读快照出现 `40001`，重试后的快照读回规则。PostgreSQL TLS 定向竞态通过。容量验证器的 22 项测试通过，诊断保留为单独证据。

另用此前已发布的 `3d3ea8b8` Hub 二进制运行相同的无注入负载。此轮只从 HTTP 响应读取规则错误码，Hub 不开启分段计时。1,280 笔写入成功，规则查询有 316/320 返回 `INTERNAL`。份额与分段计时轮一致，复现了现行生产路径的问题。此缺口继续由 5.5 与 8.6 跟踪。

两轮分段计时的 Hub SHA-256 均为 `44040b6b939acf40007841b30fc4aa41b2c7560c274d892897fffd764f0c2318`。`3d3ea8b8` 的托管 `platform-required` 及首启通过。按该轮源提交和运行号核验四库六份真库报告，共 42 项通过。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48390731282)

### PostgreSQL 续租规则与项目游标解耦

普通 Agent 的规则读取沿用可重复读快照，并持有凭证、Agent 和项目授权的行锁。授权外键将授权绑定到同一项目，项目行只做快照读取及数据库时钟校验。Owner 无项目授权，使用 `FOR KEY SHARE` 保护项目身份并在锁后检查到期。PostgreSQL 16 并发 SQL 验证，游标更新先提交时，原 `FOR SHARE` 返回 `40001`，`FOR KEY SHARE` 仍能读取原快照。

TLS 真库双连接池竞态通过。未提交的游标更新与 Agent 规则读取并行。Owner 等待项目锁后过期、Owner 等待期间项目被删除、Agent 等待项目授权后过期和已撤权均返回预期错误。测试核对规则文件、标签、覆盖和任务仓库。常规容量门禁新增每端 160 条成功规则摘要的检查，租约写入成功且摘要缺失时拒绝报告。报告校验的 23 项测试及六个 OpenSpec 变更严格校验通过。

Ubuntu ECS 同机双 Hub Docker 网桥，PostgreSQL 16.16 TLS、SQL 058、低权限角色和同步提交。三轮隔离运行各用独立临时数据库。每轮核对 1,280 笔写入、320 项任务的事件、320 个有效规则摘要及两个万任务看板。

| 场景 | 整体服务端写入 p95 | Hub A / B 写入 p95 | Hub A / B 续租 p95 | Hub A / B 看板首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| 无注入，启用分段记录 | 95.0 ms | 95.7 / 95.0 ms | 7.8 / 7.5 ms | 134 / 134 ms |
| Hub B 到数据库加 4 ms | 118.8 ms | 112.0 / 119.2 ms | 7.7 / 56.7 ms | 134 / 164 ms |
| 无注入，关闭分段记录 | 102.6 ms | 104.2 / 101.1 ms | 6.8 / 7.3 ms | 134 / 135 ms |

两轮分段记录均无规则序列化冲突。加延迟轮有 3,744 个匹配包，用于定位数据库路径。无注入的分段轮通过完整 Docker 容量校验，关闭分段后复跑超过写入门槛。后一轮的 Hub A / B 领单 p95 为 105.6 / 105.0 ms。Docker 容量仍需证明稳定通过，独立物理主机继续验收。

另测了两种保护方案。所有读取改用项目键共享锁时，两轮无注入整体写入 p95 为 111.0 和 124.0 ms。Agent 改用已锁授权外键的预验证轮为 95.8 ms，320 笔规则摘要成功。最终 Hub SHA-256 为 `86d096d045721e118244a48afefa73527e2e7f3fae99fc201521ff5e59f993ad`。真库定向竞态日志 SHA-256 为 `324ab76d21be2ce19db9697769ec5923b7524c1d95e0c2c05505b40a3dcaaf46`。 [PostgreSQL 行锁](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)

### PostgreSQL 指定领单项目写锁分段

Ubuntu ECS 使用同机双 Hub Docker 网桥、PostgreSQL 16.16 TLS、SQL 058、每 Hub 16 条连接及同步提交。先用已发布二进制采样两轮，再用领单分段构建采样两轮。每组均包含无注入和仅给 Hub B 发往数据库的流量增加 4 ms。四轮分别核对 1,280 笔写入、320 项任务事件、320 个续租规则摘要以及两个万任务看板。采样每 20 ms 记录一次当前数据库会话状态。

| 分段场景与 Hub | 领单 p95 | 最慢 16 笔平均总耗时 | 项目写锁区间均值 | 回执与提交均值 | 提交后详情均值 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 无注入 · A | 110.9 ms | 125.28 ms | 111.96 ms | 0.32 ms | 1.81 ms |
| 无注入 · B | 98.4 ms | 101.57 ms | 91.41 ms | 0.31 ms | 1.61 ms |
| 加 4 ms · A | 111.1 ms | 114.43 ms | 107.83 ms | 0.28 ms | 1.00 ms |
| 加 4 ms · B | 155.2 ms | 169.76 ms | 131.54 ms | 6.39 ms | 7.82 ms |

已发布二进制的两轮共观察到 4,511 次锁等待，其中 4,510 次在项目写锁语句上。分段构建的两轮观察到的 2,355 和 2,174 次锁等待均在项目写锁语句上。这些是会话采样次数。加延迟轮的 18 个采样点中，阻塞方属于 Hub B，最后执行指定领单业务语句，事务仍打开并等待客户端下一条命令。分段证据支持优先缩短项目写锁持有期间的跨进程往返。提交后的任务详情仅占尾部的一小部分。

分段构建无注入时整体写入 p95 为 98.8 ms，双 Hub 为 100.1 和 97.6 ms。独立验证器按逐 Hub 门槛拒绝。加延迟轮整体为 119.8 ms。两轮通过功能和计时校验。真库定向竞态在首笔领单停在回执插入时，确认另一 Hub 在项目写锁上等待超过 55 ms，最终读取同一租约。数据库中只有一条领单事件和一份回执。报告验证器 24 项通过。Hub SHA-256 为 `7088e8f19db0f2b163829e573e7e1f49252c947bd5e04cce3d164d0c37bcd122`。真库日志 SHA-256 为 `798d1146d49fcf45779327370f31d0520ade80b2e293c3f5702c21c6b66896e0`。

### Hub 通知中继的传输断连对账

平台提交入队后发生 HTTP 连接中断、回复截断或 `COMMIT_UNKNOWN` 时，CLI 按原来源、项目、游标和目标只读查询原投递。投递 ID 与事件类型均匹配后才推进持久水位。平台 POST 成功响应包含事件类型，旧版响应缺少该字段时从 GET 回执校验。权限拒绝保留原错误。回执缺失或对不上时保留原水位。

Ubuntu ECS 上用真实 HTTP Hub、执行平台 API 和 SQLite 队列复验 SQLite、PostgreSQL 16.16 TLS，以及 ScyllaDB 2025.1.17 同机三节点三机架 TLS/RF3。每个后端均验证首次 POST 已提交后断开连接，原 CLI 只发出一次 GET 并写好水位。同一水位的竞争进程在提交前被拒。故意恢复旧水位后，HTTP 200 中的原投递 ID 和错误事件类型被拒，显式 `COMMIT_UNKNOWN` 仍能恢复正确回执。最终均只有一条待发投递和一次受控钉钉发送，发出后可从两端查到同一归档回执。

CLI 竞态覆盖截断响应、回执缺失、类型不符、旧平台响应和权限拒绝。PostgreSQL 与 SQLite 的平台 HTTP 及通知工作进程竞态通过。ScyllaDB 三成员真库联调通过。企业钉钉会话的实际业务送达仍按 2.3 验收。

验收入口为 `e2e/mantis/postgres-schema.sh --notification-relay` 和 `e2e/mantis/scylladb-team-atomicity.sh --notification-relay`。CLI 日志 SHA-256 为 `136ff33ffe1b967a5e7e2638fbcd2b17a29b9121cc465233f6938cab7e8a9abc`。前两个后端的日志 SHA-256 为 `2619f7451dce178c2fd79113a5c2eb3d692ffce34f33aefc1e18a8d8891f203d`。ScyllaDB 日志 SHA-256 为 `e182e5c28a6f04cedef2d0943c6011c7820159d6ff7bc3835fa942daae9fa202`。

### MongoDB 混合平台与多数派故障报告

MongoDB 8.0.32、BSON 030、三数据成员、零仲裁节点。成员以 X.509 验证身份，Hub 使用 SCRAM 运行账号。两轮分别在 Ubuntu ECS 环回配置及 macOS arm64 与 Ubuntu x86_64 的双机 SSH/TLS 配置验收。混合轮的初始主节点及两个 Hub 在 macOS，两个从节点位于 ECS。夹具复制已校验的 ECS 成员二进制，校验 SHA-256 和版本后启动。退出后原文件摘要一致，借用的 SSH 主连接保持运行。

| 场景 | 成员位置 | 停止 / 新主 / 暂停成员编号 | 少数派返回 HTTP 503 | 达到副本集就绪后 Hub A / B 恢复读取 |
| --- | --- | --- | ---: | ---: |
| Ubuntu ECS 环回 | A/A/A | 0 / 2 / 1 | 3,003 ms | 5 / 6 ms |
| macOS 与 Ubuntu ECS | A/B/B | 0 / 1 / 2 | 3,004 ms | 381 / 382 ms |

两轮均拒绝六类不安全或无凭据连接、失去多数派时的只读拓扑探测和项目写入。恢复后确认少数派写入无残留。同一原请求成功一次，另一 Hub 由原回执读回相同结果。两份实际报告各通过七项 HTTP 存储合同，零失败、零跳过。

当前验证器要求记录实际成员平台、版本、故障成员、少数派探测和两个活动 Hub 的恢复时限。修改实际报告移除 Hub 恢复记录、重复故障成员、改成探测成功或将首次响应改为超过 8 秒，均被拒绝。四项 SSH 夹具测试及 24 项报告校验测试通过。两份报告 SHA-256 分别为 `a03cc54b294190460053747e50cd2e58fd276b7808c10e7eb80100e6f7f1e540` 和 `1a9c992563afb6a9f8abe14e46c76e4e4d3d514351c4140a3dc61dfdb03a064c`。三台独立主机与目标部署网络继续按 6.1、6.5 验收。 [MongoDB 副本集成员](https://www.mongodb.com/docs/v8.0/core/replica-set-members/)

### MongoDB 切主后的通知传输断连复验

ECS 上的 MongoDB 8.0.32 三成员 TLS 真库强制终止主节点。新主节点当选后，真实 Hub 和执行平台 HTTP 重跑通知中继合同。首次入队后断开连接，中继以 GET 找回原回执并推进水位。错误事件类型被拒，归档后保留同一投递。受控钉钉通道只调用一次。验收使用 SQLite 执行平台队列。实际企业会话送达继续跟踪。日志 SHA-256 为 `f19ae54541913718505b016956065122fcf3006695697def4efcae94bf81d54e`。

### ScyllaDB TLS 分片端口对照

同一 Ubuntu ECS 的 ScyllaDB 2025.1.17 三成员、三机架 TLS、RF3。每成员 2 分片、4096 MiB。每轮使用独立 keyspace。采用 `10677e34` 的 ScyllaDB 运行时，候选只将 `DisableShardAwarePort = true` 改成 `DisableShardAwarePort = cfg.Development`。保留 token-aware 路由、原 CQL、TLS 证书校验和一致性级别。两个配置组各按基线 A、候选 A、候选 B、基线 B 执行同一项目的 20 Agent 热点写入。

| 配置与配对 | 整体服务端 p95，基线 → 候选 | 较慢 Hub p95，基线 → 候选 | 三成员协调器 CAS 写，基线 → 候选 |
| --- | ---: | ---: | ---: |
| 普通 TLS · A | 148.21 → 131.74 ms | 148.46 → 132.01 ms | 1,627 → 1,483 |
| 普通 TLS · B | 143.22 → 147.02 ms | 143.22 → 147.38 ms | 1,472 → 1,482 |
| TLS 分片端口 · A | 105.31 → 141.32 ms | 105.38 → 141.43 ms | 1,425 → 1,441 |
| TLS 分片端口 · B | 105.99 → 146.17 ms | 149.44 → 146.41 ms | 1,506 → 1,479 |

先用默认夹具。四轮在节点网络命名空间采样均只看到 TLS 9042。第二组给三成员的 `scylla.yaml` 增加 `native_shard_aware_transport_port_ssl: 19142`，保留原 TLS 9042。两轮候选在每个成员均观测到 19142 的已建立连接。两轮基线只观测到 9042。每秒记录连接快照，采样数用于验证路径存在，单个连接可出现在多次采样中。

八轮各通过七项热点合同。每个 Hub 各确认 40 笔，80 笔均持久化并可由对端取回原回执。每轮从 80 个服务端样本复算整体与分 Hub p95。八份报告均被正式容量校验拒绝。显式启用 19142 后，两轮候选的整体 p95 均上升。保留普通 CQL 端口上的现行分片路由。该结论适用于这组稳态热点写入，连接池重建耗时仍需单独测量。

两组使用 `e2e/mantis/scylladb-team-atomicity.sh --compare-hotspot BASELINE_BINARY REPORT_DIRECTORY`。用 `nsenter` 进入每个成员的网络命名空间，用 `ss` 采样 9042、19042 和 19142。基线 Hub SHA-256 为 `7bb32ad235ddf2b47ffea348a0923ad21bec207b591db42a69ea18434ecb6185`，候选为 `a511d49069c537b77d637af79ec87de9733687b4ef1e8cbfe9585f4db1f1dae9`。普通组与显式 TLS 组的连接快照日志 SHA-256 分别为 `fda58b79174bf57f699e11888fdc81c2f05a7e874027eeab88bc47ab890e8aea` 和 `77991fc9810b6f9d6b07c977aef5caa6c4fb7545fff921878d4ada2f8fe7c352`。 [Go 驱动分片端口](https://gocql-driver.docs.scylladb.com/stable/connecting/index.html#shard-aware-port)

### ScyllaDB 建单保护版本复用对照

候选在单个建单批次内，将本次条件写确认的 `tenant_protection` 版本用于下一次保护状态编辑。复用仅提供输入版本。条件写仍核对版本，失败后重新走现行读取路径。不确定提交仍用串行读对账。其他请求无共享缓存。使用同一 ECS 的三成员 TLS、RF3、普通 9042，保持每成员 2 分片、4096 MiB、同一热点项目及双 Hub 各写 40 笔。夹具按基线 A、候选 A、候选 B、基线 B 执行。

| 配对 | 整体服务端 p95，基线 → 候选 | 较慢 Hub p95，基线 → 候选 | 三成员协调器 CAS 写，基线 → 候选 |
| --- | ---: | ---: | ---: |
| A | 153.66 → 134.75 ms | 153.81 → 134.81 ms | 1,518 → 1,481 |
| B | 135.79 → 137.63 ms | 136.10 → 137.88 ms | 1,461 → 1,480 |

四轮各通过七项热点合同。各轮 80 笔全数确认、持久化并由对端重放，从原始样本复算整体和分 Hub 的服务端 p95。候选两轮较慢 Hub 最慢一成请求的平均发布耗时为 110.20 和 62.33 ms，对照为 111.77 和 61.11 ms。四份报告均由 100 ms 容量校验拒绝。两组变化方向不同，服务沿用现行保护读取路径。

定向测试连续十轮通过。版本未变时，登记、见证到清理所需的保护 quorum 读取从三次减到一次。模拟另一连接登记读保护后，过时版本的 CAS 被拒，重新读到新版本后保留其读保护。候选 Hub SHA-256 为 `66d1dbfc59a129842179700587c6a681b6a174bb58225bb75631edbce9641d41`，基线与分片端口对照相同。定向测试日志 SHA-256 为 `4c6d91b2664aa2602aa59bdf0fd85993edb839a1efc91bfa46ac4fbfabdec4f9`。

### PostgreSQL 多笔指定领单共用项目锁

在 Ubuntu ECS 的 PostgreSQL 16.16 TLS、SQL 058、同步提交与低权限角色下，对照同机双 Hub Docker 网桥。候选把同一项目中互不重叠的指定领单合为一笔事务。先逐笔锁定凭证和授权，再获取一次项目写锁。每次领单用独立 SQL 语句验证锁后的资格，保留独立的任务事件和加密回执。回执全部确认后提交。已有回执或不可领取的任务可退回原单笔路径。提交结果不确定时按原键只读对账。 [PostgreSQL 读已提交隔离](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)

TLS 竞态测试验证两位 Agent 使用同一个 `request_id` 领取两个任务。在一笔三次驱动操作的事务中创建两张租约和连续两条事件，另一连接分别读回原租约。第二张回执写入失败时两张租约、两条事件和第一张回执全部回滚。全套 PostgreSQL TLS Go 验收通过。

| 无注入配对 | 整体服务端 p95，基线 → 候选 | 指定领单服务端 p95，基线 → 候选 | 候选进入合批的领单数 |
| --- | ---: | ---: | ---: |
| 初版窗口 · A | 106.2 → 98.0 ms | 114.8 → 107.3 ms | 未启用计数 |
| 初版窗口 · B | 105.0 → 103.1 ms | 111.7 → 108.0 ms | 未启用计数 |
| 按 Agent 区分回执坐标 · A | 106.2 → 98.9 ms | 125.4 → 103.6 ms | 18/320 |
| 按 Agent 区分回执坐标 · B | 95.6 → 103.8 ms | 107.2 → 114.9 ms | 24/320 |

增加采样后发现，多数领单未进入多笔事务。后两轮无注入候选仅 A 通过。只给 Hub B 到数据库的链路增加 4 ms 后，两轮候选的整体服务端 p95 为 122.5 和 112.9 ms，领单 p95 为 132.4 和 125.4 ms，分别有 22/320 和 18/320 笔领单进入合批。该模式用于诊断，容量验收以无注入的环境为准。

再让每个 Hub 在前一批事务执行时收集同项目的下一批，满载每批最多四笔。无注入的两组各由同一正式容量夹具交替执行基线 A、候选 A、候选 B、基线 B。结果如下。

| 配对 | 整体服务端 p95，基线 → 候选 | 指定领单服务端 p95，基线 → 候选 | 候选进入合批的领单数 |
| --- | ---: | ---: | ---: |
| A | 96.2 → 104.3 ms | 103.7 → 141.8 ms | 264/320 |
| B | 105.0 → 105.6 ms | 108.4 → 129.0 ms | 265/320 |

从每轮 320 笔领单中取服务端最慢的 32 笔。项目写锁平均区间由 100.65 降至 60.31 ms，由 107.38 降至 45.70 ms。扣除 SQL 变更和回执提交后的事务区间均值由 1.31 增至 68.63 ms，由 1.66 增至 68.88 ms。剩余区间包含 Hub 等待批次及启动与授权时间。现有计时无法单独归因于任一项。结果表明批量调度减少了锁竞争，却没有缩短该负载的请求尾部。

14 轮均复核 1,280 个服务端样本、两端各 640 笔成功写入、320 项任务事件、320 个续租规则摘要及两个万任务看板。两轮持续收集候选均未过 100 ms 门槛。合批候选仅用于对照。本轮证据支持下一步缩短批次内的数据库工作和持锁时间，分开报告客户端、Hub 调度及数据库时间。

基线 Hub SHA-256 为 `cd0571af9b4c8da59810b533d1d10606a4855626187b2d9ff020f9fed12d2b95`。初版窗口、按 Agent 区分回执坐标及持续收集的候选分别为 `e37455ebaec9562eee72eb30b5730251a4f79ecc6f230201a2423f185d01c068`、`de165d2745b68de99208b149c3a469ee12a4df1f14f332b43daccb5df21265d9` 和 `f5f83bb398ba3d99638d81170176ee7ab6bc291e73968980ee37f034be05e89b`。TLS Go 验收日志 SHA-256 为 `2ac079f787280bb785104bb1f0fb047112c24fe2090ca406804a6d611c309963`。

### 分片路由对照版本的托管回归

提交 `96a4cd4c` 的 `platform-required`、`validate` 和 `e2e` 通过。按该次源提交与运行号重新下载和校验四库六份真库报告。42 项通过、0 失败、0 跳过。报告继续按各自声明的部署形态解释。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48406417309)

### 手动 Runner 空选择的原请求回执

手动派发首次没有可领取任务时，SQLite、PostgreSQL、MongoDB 和 ScyllaDB 在各自的命令事务或租户根发布中保存原空结果。回执固定项目、请求 ID、输入摘要、Agent 和凭证摘要。授权复核后，断连重试可读回原空结果。队列随后加入任务也不会产生新租约、领单事件或 Runner 出站项。同键换参或换 Agent 返回 `CONFLICT`。新的选择使用新请求 ID。自动调度继续由独立的策略与预留流程处理。

真库故障注入覆盖提交前回滚、提交后应答丢失、另一 Hub 在恢复前登记匹配的任务，以及原请求重放。SQLite、PostgreSQL 和 MongoDB 同时核对新的请求 ID 能在当前队列中取得任务。ScyllaDB 三成员 TLS/RF3 核对原项目游标仅因新建任务推进一次。MongoDB 8.0.32 三成员 TLS 真库回归和七项 HTTP 存储合同通过。

空回执使用现有命令回执表和迁移投影。运行期无需新增数据库迁移。定向验收入口为 `TestSQLiteManualRunnerReplaysEmptyReservation`、`TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority`、`TestMongoLiveReconciliation` 和 `TestLiveScyllaTenantReconcilesRunnerCommandsAfterHeadAdvances`。SQLite、MongoDB 及 ScyllaDB 复验日志 SHA-256 分别为 `dc66293b23e1422c9482022155607cbddbf3433a1a557b96f8cb6a0cde6e47fb`、`666bfdb0284d771ef7117e39e783b8bbc36184238b18d08ec5b1ced8438bfa7f` 和 `7ae4396df7d73dc1e2b67fd530b7abda3669452cf404b86006c8d35544769897`。

真实 SQLite → PostgreSQL 16.16 TLS → SQLite 迁移往返后，原空选择可重放，途中新增的任务未被旧请求领走。PostgreSQL 全套 TLS Go 验收通过。隔离 Bubblewrap 沙箱内的实际终端 Runner 完成执行和断连恢复，两项用例通过。构建 SHA-256 为 `c2794c471b2aa003a101c338be7a0b75f9bb17b344e1b7423631d7f6b4437148`。PostgreSQL 和真实 Runner 日志 SHA-256 分别为 `d86f18022421865d08718ff7fa0087b1277eefd353ad995431d95cfeb67c910a` 和 `ec680e36fe9d0a9a5d6d251727ea47580c745dfe6c2cfede7047017f1d2ba8e7`。

提交 `8c20805e` 的 `platform-required`、`validate`、`e2e` 和 Windows 安装工作流均通过。按源提交和运行号独立下载并复核六份存储报告，42 项通过、0 失败、0 跳过。容量继续单独验收。 [存储与平台工作流](https://github.com/bingocatlion/agent-task/actions/runs/48414387450) · [Windows 安装工作流](https://github.com/bingocatlion/agent-task/actions/runs/48414387350)

### 跨库空派发回执复验

MongoDB 8.0.32 三成员 TLS 副本集在主节点退出后选出新主。通过 CLI 将租户迁入 PostgreSQL 16.16 TLS 并激活，再将其回迁到 MongoDB。源 MongoDB 和接写 PostgreSQL 各保存一条空派发。等到有匹配任务后，在 PostgreSQL 和回迁激活的 MongoDB 分别重放两条请求。两条均返回原空结果，改成指定新任务则返回 `CONFLICT`。任务保持待领且尝试次数为零。项目游标和 Runner 夹具的启动次数保持原值。再归档的任务总数包含新任务，待转换清单为空。七项 MongoDB HTTP 存储合同通过。

ScyllaDB 2025.1.17 单节点开发夹具执行原生 CQL 写入，再通过 CLI 备份、暂存、封存并激活 PostgreSQL 16.16 TLS 目标。暂存报告多出一条 Runner 设置类回执。激活后新增匹配任务，原空选择重放保留任务、项目游标及空 outbox。新请求 ID 成功取得该任务。同一测试还通过活动执行与待释放占用的迁移拦截、终态重放及重试回执失败时的事务回滚。

MongoDB 使用 `MANTIS_MONGO_RETURN_SEAL_ONLY=1 bash e2e/mantis/postgres-schema.sh --mongodb-stage MONGOD MANTIS_HUB`。ScyllaDB 使用 `TestLiveScyllaPostgresTransfersRunnerHistory` 和 PostgreSQL TLS 目标。两项均在隔离 Ubuntu ECS 夹具运行并退出为 0，日志 SHA-256 分别为 `c7d035b3a50d0c5ac78d4b5324885a2a113c8dd89092bfcee4f4975f5ff3d347` 和 `0689f83cfb53e4cc4d50c27b3743433101ae439c0f825c8276fb34fe770c1d68`。

### ScyllaDB 等待前序期间并行读取提示

候选只改变建单批次等待前序时的轮询。每轮同时发出提交头和保护记录的 quorum 读取。读到头已推进时重新规划。发现前序已退出时，最终发布仍以原头 CAS 核对。固定根、等待预算、条件写、本地多数派及读后校验均沿用基线。回归先复现串行读取会错过被阻塞期间的另一条查询，再验证候选同时发出两条。建单快照和前序发布、释放、停滞相关用例连续十轮通过竞态检查。

同一 Ubuntu ECS，ScyllaDB 2025.1.17，三成员三机架 TLS/RF3，每成员 2 分片和 4096 MiB。标准负载使用同一个热点项目、20 Agent，每个 Hub 40 笔。按基线 A、候选 A、候选 B、基线 B 顺序使用独立 keyspace。

| 配对 | 整体服务端 p95，基线 → 候选 | Hub A / B 服务端 p95，基线 → 候选 | 较慢 Hub 尾部平均前序等待，基线 → 候选 | 三成员协调器 CAS 写，基线 → 候选 |
| --- | ---: | ---: | ---: | ---: |
| A | 157.39 → 145.59 ms | 103.63 / 157.39 → 133.97 / 145.83 ms | 39.33 → 25.10 ms | 1,529 → 1,530 |
| B | 140.10 → 148.72 ms | 96.93 / 140.29 → 149.11 / 99.86 ms | 7.21 → 21.42 ms | 1,471 → 1,464 |

四轮各通过七项真库合同。每轮核对 80 笔确认、持久化及跨 Hub 原回执，独立用逐请求样本重算整体及逐 Hub p95。两轮候选方向不同，条件写总量变化不足 1%，四份报告均由正式容量门槛拒绝。保留现行轮询。固定轮询读取的并发化未稳定消除尾延迟，后续对照应同时观察暂存写放大与前序批次等待。

基线为 `f44823dc`，候选保留于本地实验分支 `codex/scylla-parallel-predecessor-hints`，快照 `a26cce1b`。按两个源提交分别校验了 901 个参与构建、迁移或夹具的文件。两版二进制 SHA-256 为 `c4fbe044234b3d1de9531cce47a983253c9f2d0d43cdb124ee348410addce051` 和 `450c9c5fe7d15d3d989f8b455f3f56db83ef27e64b1317d9aed4d196a9745cd2`。真库对照和竞态日志 SHA-256 为 `1a0e60334da0bacff4f5e51aff74d4e8f0c04f27e51c062e21346bd1b4c07383` 和 `dc36f911ebac40535304ec6f1a93eea55e97bc98d20306b83c97adbd28b72d7b`。

### ScyllaDB 建单事件分块与单任务回执

分块候选将同一项目的建单事件按游标范围存放，每块覆盖 32 个游标。旧事件和其他类型事件沿用原记录。事件流与目录重建按原游标合并两种格式。归档投影核对分块坐标、事件顺序和重复记录，再转换成原跨库事件格式。组合候选另将单任务的原建单结果写入回执主记录，批量回执沿用独立条目。状态、游标和回执继续通过同一次租户根 CAS 发布。

Ubuntu ECS 的三成员 TLS/RF3 使用 ScyllaDB 2025.1.17，每成员 2 分片和 4096 MiB。每组按基线 A、候选 A、候选 B、基线 B 顺序运行，使用独立 keyspace。每轮 20 Agent 在同一项目写入 80 笔，两个 Hub 各处理 40 笔。计时从 Hub 收到请求开始，客户端往返单列。

| 候选与配对 | 整体服务端 p95，基线 → 候选 | 较慢 Hub p95，基线 → 候选 | 候选 Hub A / B p95 | 三成员协调器 CAS 写，基线 → 候选 | 候选容量门槛 |
| --- | ---: | ---: | ---: | ---: | --- |
| 分块 A | 101.45 → 99.10 ms | 146.89 → 99.31 ms | 99.31 / 91.58 ms | 1,483 → 1,218 | 通过 |
| 分块 B | 104.01 → 127.57 ms | 104.47 → 127.71 ms | 86.67 / 127.71 ms | 1,478 → 1,251 | 未通过 |
| 分块与回执 A | 103.45 → 81.55 ms | 103.64 → 81.63 ms | 78.48 / 81.63 ms | 1,412 → 1,054 | 通过 |
| 分块与回执 B | 140.92 → 112.86 ms | 141.05 → 113.37 ms | 113.37 / 81.28 ms | 1,439 → 1,031 | 未通过 |

八轮各通过七项热点存储合同。逐轮核对 80 笔确认、持久化、跨 Hub 原回执，并从原样本独立重算整体及各 Hub p95。正式验证器只接受两轮 A 的候选报告。组合候选的 CAS 写下降 25.4% 和 28.4%，每批平均暂存由 22.97–28.39 ms 降到 13.80–15.74 ms。B 轮较慢 Hub 最慢四笔的平均排队为 46.75 ms，首批只有 4 条，随后三批各 10 条、末批 6 条。该轮支持把后续优化重点放在批次排队与双 Hub 发布顺序。

两个候选各通过 ScyllaDB 包的完整 Go 竞态测试，核对混合格式事件流、旧回执、目录重建、缺失节点和归档投影。两个候选均通过真实 ScyllaDB → PostgreSQL 16.16 TLS 的备份、封存及激活。组合候选另外通过十条建单同批及竞争后复用原暂存的真库竞态测试。两种候选使用现有 CQL 004 做隔离对照，生产部署仍需定义逻辑格式版本和旧写入方的升级隔离。候选保留在本地实验分支，继续复验双 Hub 的稳定性。

基线二进制 SHA-256 为 `c4fbe044234b3d1de9531cce47a983253c9f2d0d43cdb124ee348410addce051`。分块候选 `d57e94db` 和组合候选 `25bbc387` 的二进制 SHA-256 分别为 `9bcc1e1b542a54711038ab98c266df7a59140989393d6fd27c175cc657fdde92` 和 `787553ff38715d2c30c7678589ce42cf26beb163f610c07f2f61bea2ea30cf46`。两组容量日志 SHA-256 为 `4df1ac8430afad1c5961160eaf170439180a91ea7c7caed46dc2c4c28244675a` 和 `73b828d62e737540a079c9e45d6b43e4536ff6a842d3212c16f0f2678d462158`。组合候选真库定向快照为 `06702570`，只更新测试，日志 SHA-256 为 `6f3d8e4cabcecea1626c8286c09759a909139d63932daa7a32ae26d76087cf96`。

提交 `f44823dc` 的 `platform-required` 与存储门禁通过。按同一源提交和运行号复核四库六份报告，共 42 项通过、0 失败、0 跳过。 [托管工作流](https://github.com/bingocatlion/agent-task/actions/runs/48416960692)

### ScyllaDB 建单首批入队与格式隔离复验

首批队列在登记租户数据库保护前最多等待 8 ms。单任务部分就绪可继续收集。若只有一个请求且同租户仍有传输鉴权，则也可收集。凑满十条或遇到多任务队首立即继续。候选保留逐项授权、多数派写入、项目游标、原请求回执及同一次提交根发布。

两轮先行对照都用上轮事件分块与内联回执候选作基线。仅对至少两个就绪请求等待时，较慢 Hub 两轮为 123.34 和 90.42 ms。加入同租户鉴权判定后，两轮为 86.05 和 91.92 ms，两个 Hub 每轮各四批，每批十条。两种候选及基线共八轮，各通过七项热点合同，确认、持久化及重放 80 笔。独立验证器接受其中一轮仅等待候选、两轮鉴权感知候选，以及一轮基线。队列定向竞态测试分别连续十轮通过。

集成候选将首次包含新记录的提交根加上逻辑格式前缀。读取解码成原摘要，条件提交仍匹配 CQL 中的原始坐标。普通归档和含图谱归档分别使用格式 3 和 4。新的归档检查能识别错误标记成旧版的分块内容。真库核对使用最新修订和代次时，旧格式根作为条件仍无法覆盖已发布的新根。已发布旧二进制拒绝读取新版本归档。兼容构建完成 ScyllaDB 真库备份、PostgreSQL 16.16 TLS 暂存、源封存、目标激活及原回执重放。建单原子性、十条同批和竞争后复用原暂存的真库用例也通过。

完整构建在 Ubuntu ECS 的同机三成员三机架 TLS/RF3 上复验。ScyllaDB 2025.1.17，每成员 2 分片、4096 MiB。每轮同一热点项目，20 Agent 写入 80 笔，每个 Hub 各 40 笔。按基线 A、候选 A、候选 B、基线 B 顺序运行。四轮七项热点存储合同均通过。表中 p95 从 80 条原始服务端样本独立复算。

| 配对 | 整体服务端 p95，基线 → 集成版 | Hub A / B p95，基线 → 集成版 | 三成员协调器 CAS 写，基线 → 集成版 | 集成版容量 |
| --- | ---: | ---: | ---: | --- |
| A | 139.34 → 89.93 ms | 125.97 / 143.16 → 77.25 / 90.24 ms | 1,542 → 1,041 | 通过 |
| B | 145.16 → 89.31 ms | 145.45 / 98.21 → 78.66 / 89.64 ms | 1,452 → 1,015 | 通过 |

集成版两个 Hub 各四批且每批十条。两轮 CAS 写下降 32.5% 和 30.1%。保持小于 100 ms 的整体和逐 Hub 服务端门槛，同机三成员拓扑通过。独立物理主机容量、故障域和团队部署支持仍待验收。

基线二进制 SHA-256 为 `c4fbe044234b3d1de9531cce47a983253c9f2d0d43cdb124ee348410addce051`。集成候选 `9881bc22` 的二进制 SHA-256 为 `938b99f96ffe15fa08a2c2eee2ee1e31832ec66441ea625a11b670cac01a7313`。集成版容量与完整 ScyllaDB Go 竞态日志的 SHA-256 为 `be8a6ee391d5aae468cf18be94857e03a9cd3a2adc9177919477ee81ed712195` 和 `611e9e5c6814a5e66928f81e4ecbaeb3746448859d3402f99df52d68d541ba0b`。旧二进制拒收与接写复验使用只更新测试和文档的 `008865c3`，日志 SHA-256 为 `7618133161011cfb1b5efb926004cf6462f5e5d7ee690d544f175dbc36ad96ae`。

集成版在三成员 TLS/RF3 的 `--protection-receipts` 中通过九次原生执行。覆盖旧格式写入拒绝、冻结回执、暂存复用和回收保护。其中两项在一员实际停机时继续通过。日志 SHA-256 为 `e2a6362d51751b4ef27295d8a8c1c8ec5d27cb98480bca66b695473d6ead62fe`。合入前的公开基线 `f27850fc` 已通过托管平台工作流，按源提交和运行 ID 复核六份存储报告，共 42 项通过。 [基线平台工作流](https://github.com/bingocatlion/agent-task/actions/runs/48421150112)

### ScyllaDB 分块事件回收与归档恢复

在 Ubuntu ECS 三成员三机架 TLS/RF3、ScyllaDB 2025.1.17、每成员 2 分片和 4096 MiB 上复验已发布版本 `2d8b4c32`。三次建单连续改写同一事件分块，第二个 Hub 的会话一直持有第一次建单后的快照。回收水位为 `2026-12-09T22:53:36.031Z`。计划识别 56 个可达节点。通过有界批次退役 41 个过龄节点，保留读者固定及当前根引用的分块，水位前候选清零。对端重放回收批次取得原数量。回收期间旧快照仍可读取第一条事件，解除栅栏后当前视图继续按原游标读取三条。

格式 4 恢复用例在第三成员实际停止后运行。用两个可用副本导出、验证并恢复冻结租户到独立 keyspace，核对新存储代次、原建单回执和事件流、代码图谱位置与密文字节。截断备份被拒绝。独立连接重试恢复取得原目标，重放原建单请求保持项目事件不变。原成员重新加入后三成员才清理测试 keyspace。扩展后的 `--protection-receipts` 原生套件通过，日志 SHA-256 为 `59e104a5c872660ad5d46d479bff7088af6a104d34a54572e66659648f912156`。

同拓扑用 `--compare-native-hotspot` 按基线 A、发布版 A、发布版 B、基线 B 测量树写放大。基线的服务代码与 `f27850fc` 相同。原生共享准入样本含两个 CQL 会话，20 Agent 各写四笔。四轮各确认、持久化和回读 80 笔，每轮八次提交头 CAS 且无冲突。另四轮单写样本各确认 40 笔。p95 的口径是原生任务写入，双 Hub HTTP 容量见前一节。

| 配对 | 节点插入尝试，基线 → 发布版 | 可达节点，基线 → 发布版 | 水位前候选节点，基线 → 发布版 | 原生热点 p95，基线 → 发布版 |
| --- | ---: | ---: | ---: | ---: |
| A | 1,427 → 881 | 827 → 513 | 1,128 → 896 | 68.91 → 49.26 ms |
| B | 1,429 → 861 | 827 → 513 | 1,130 → 876 | 74.40 → 54.53 ms |

两轮节点插入尝试分别下降 38.3% 和 39.7%。发布版的两个水位为 `2026-12-09T22:57:03.701Z` 和 `2026-12-09T22:57:23.112Z`。原生对照日志 SHA-256 为 `04fbcd8a8f401a5c8a6569883ce1f29c5a48f4fc09ba3cc4d0322de1c45f0578`。另下载并按源提交与运行 ID 复核 `2d8b4c32` 的四库六份 GitHub Actions 报告，共 42 项通过、0 失败、0 跳过。 [托管存储报告](https://github.com/bingocatlion/agent-task/actions/runs/48424115419)

### Hub 通知中继的网关错误对账

2026-12-10（北京时间）。回归先证明原 CLI 收到网关 HTTP 502 或 504 时未查询已提交回执。修复后，HTTP 5xx 和无法解码的响应均按原来源、项目、游标和目标只读对账。投递 ID 与事件类型均匹配后才推进水位。回执缺失保留原水位，403 权限拒绝与 409 输入冲突直接返回。CLI 定向竞态复验通过。

Ubuntu ECS 上用 SQLite、PostgreSQL 16.16 TLS、强制切主后的 MongoDB 8.0.32 三成员 TLS，以及 ScyllaDB 2025.1.17 三成员三机架 TLS/RF3 的真实 Hub 复验。执行平台 HTTP 将首笔已提交的入队响应替换为非 JSON 的 HTTP 502。四组各只发出一次 POST 和一次 GET 即恢复原回执。后续复验错误事件类型、`COMMIT_UNKNOWN`、连接关闭与归档后重放。每组执行平台 SQLite 队列均只保留一条投递，受控钉钉通道只调用一次。真实企业会话送达继续验收。

日志 SHA-256：CLI 竞态 `92e8eeaaaa2dab6d278c9d7fa0a70cad53e02b1e61d1130840df1ad80e031fe1`，SQLite 与 PostgreSQL `a5120693fc06f76b43d5b32d21934eaf91f0e7e8f6b3bea63cc1634360c69b81`，MongoDB `f2f2ac7454107dd7230dd1cd33b2ca64f6276c659a078bc416ebf8e73717472c`，ScyllaDB `d169057567a78eae305fb24b03a81e12df8ff429fa9620c8b35e414b1e6e9f33`。

### Runner 派发网关错误对账与接写

2026-12-10（北京时间）。旧实现的定向回归重现首次派发收到 HTTP 502 后仍返回待确认，尽管原已提交运行可以按派发键读取。修复后，同一请求按原派发键读取并验证项目、工作流和 Runner。原运行未获确认时保留待确认，同一次处理只发送一次创建请求。查询也失败的重启用例仍按原派发键找回原运行。

Ubuntu ECS 上真实执行平台 HTTP、Runner 守护进程和 Bubblewrap 原生沙箱完成 SQLite 和 PostgreSQL 16.16 TLS 各七项竞态验收。两组网关均在平台首笔创建提交后返回 HTTP 502。SQLite 在首次请求返回运行 `run-1796858373536607569`，PostgreSQL 返回 `run-1796858371647737925`。各仅有一个平台运行及一个终端任务，原任务进入审核。批准后保留运行和证据，PostgreSQL 也通过独立 Reviewer 与 `tasks.md` 回写。

独立接写夹具从同机单成员 ScyllaDB 2025.1.17 冻结并迁入 PostgreSQL 16.16 TLS。激活后核对手工派发、自动派发、迟到结果的首次响应与证据。释放和取消原回执、原空选择及后来任务也保持有效。拒绝写入重试回执时，重排和审计事件一起回滚。

Hub 二进制 SHA-256 为 `46da811f10919af9ad0f37846dce414c020fe5143ee8d6588a94258d78c9f862`。日志 SHA-256：CLI `ac99e3687117b1ab3abf440077739a94a939a25f0d214c1e4d79552913b162cd`，SQLite Runner `93dd976f96546eb25b1a79e211a31b4252b4dac098ee90f3b52d0000ecb7ef2f`，PostgreSQL Runner `c084d612acabf4276db704066558173b963ab6889c71dcba8368a96e0fbc9e47`，接写 `678122df92a7fcd76e629bd7869bf103993fa18b64ac90b968dc8dec09da618b`。

### stdio MCP 管理与计划写入回执

2026-12-10（北京时间）。真实 stdio 子进程复现 `create_project` 带请求 ID 提交后连接中断，旧桥接直接返回 EOF。桥接现在会对已具备持久回执的管理、规则、仓库、计划、记忆命令复用原参数重试一次。OpenSpec 文件和预览使用原暂存坐标，应用使用原预览及版本，清单确认使用原确认 ID 和文件摘要。

Ubuntu ECS 上，SQLite stdio 竞态夹具分别注入连接关闭、截断响应和 `COMMIT_UNKNOWN`。取回原项目、凭证、在线上报、规则版本、记忆删除回执和分段导入结果。已审批任务的清单确认只提交一次，待回写项清零。无请求 ID 的续租仍只转发一次。同键改变输入仍返回冲突。

独立 PostgreSQL 16.16 TLS 夹具以实际 Hub MCP 和 stdio 子进程验证项目创建、Agent 签发和规则发布。每个工具在首次应答丢失后均由同参数第二次调用取回原响应。改变项目策略的同键请求返回 `CONFLICT`，桥接未重复转发。SQLite 与 PostgreSQL 竞态日志 SHA-256 分别为 `bda40bc9400de81c7ebb4ae0af8409273e51a5a3f9bd0f53564cbfaac2259297` 和 `b54f1ad7ec998e962976751a2f2e7c37a498fdb19baebbef5929a384dd0c67a8`。

### ScyllaDB 三数据库主机容量证据

2026-12-10（北京时间）。`--scylladb-three-hosts` 在隔离 keyspace 运行双 Hub 和原热点合同。压测前后分别通过 SSH 核对三个独立的 Linux 启动实例、私网地址归属和同一份健康节点清单。专用验证器在原始服务端样本、逐 Hub 门槛和持久重放之外，核对三个节点、三个机架和三个主机指纹。

使用三个实际 SSH 别名连到同一 Ubuntu ECS，预检因共享 Linux 启动标识在压测前退出。真实同机报告及仅改拓扑标签的副本都被三主机验证器拒绝。四项主机探测测试及 25 项报告门禁测试通过。旧托管报告按构建和运行号重新校验，六份 42 项通过。

同一 ECS 用 ScyllaDB 2025.1.17 三成员 TLS/RF3 复跑。默认每成员 1 分片、1280 MiB，七项合同通过，整体服务端 p95 为 99.80 ms，较慢 Hub 为 100.13 ms，容量门槛未通过。每成员 2 分片、4096 MiB 的两轮同机复验均通过七项合同及同机容量。整体 p95 为 83.14 和 93.24 ms，较慢 Hub 为 83.43 和 93.63 ms。每轮各 80 笔写入均确认、持久化并重放原回执。三个成员的协调器 CAS 写分别为 988 和 999 次。

同机报告按上述顺序的 SHA-256 为 `f92439dc3c0fb15b1fd96322bef319886987b8a799faaab31a39d43d21807ba2`、`f7296ced2d384881dc42bc1a3077fd9885edfaa8844e42f9eb79fcca3d185a47` 和 `3dd7b0a7b425353d44d1cba54df0ffc51b5c31004bd9a95c43e59fcb68eac92a`。三别名拒绝报告 SHA-256 为 `25202dd1d7b4dee210385ea35cd7a560ca1a3d3fe6ee639de8a6bb1330f70242`。三台数据库主机的正向容量及物理故障域仍待实测。 [运行入口](../../../mantis/deploy/scylladb/README.md#三台数据库主机的容量验收)

### ScyllaDB 多数派故障与请求对账

2026-12-10（北京时间）。Ubuntu ECS 同机运行 ScyllaDB 2025.1.17 三成员 TLS/RF3 和两个 Hub。新夹具跑完七项 HTTP 合同后，实际停止第三成员，读回两票写入的原回执。再停止第二成员，原构建返回 500 `INTERNAL`。修复在权威读取层将 GoCQL 的副本不足和暂时不可用映射为 503 `STORAGE_UNAVAILABLE`。发布 CAS 的未知结果继续使用 `COMMIT_UNKNOWN`。

修复版使用默认 1 分片、1280 MiB 配置。实际成员状态为 3→2→1→3。少数派写入约 3 ms 返回 503，恢复后重试前无该请求的任务。原请求此后只提交一次。两个已有回执经跨 Hub 复核，同键改参返回 `CONFLICT`。故障项目含三个请求的三条创建事件。

独立验证器接受现场恢复报告，拒绝旧构建返回 500 的报告。Go ScyllaDB 竞态和 26 项报告门禁通过。该故障演练已接入托管 ScyllaDB 团队作业。Hub 二进制 SHA-256 为 `1ce5ee2833dde8d4d09e0be4ee530ce52037411de880d3cc96b05aa93f0c58a7`。旧构建与修复版报告 SHA-256 分别为 `8aac310aad0bbd963ee52d333a9b0b37b4982d505ca28fd103057deb3cd17bf5` 和 `46947494062351cbb3538e4ee6b3a9290b5b0fd5721b891d87bc3bdeb4992a17`。跨物理主机的故障域仍待验收。

原生补验启动时曾遇到共享 ECS 的 AIO 用量达到 64,512／65,536。确认用量降为 0 后，以每成员 2 分片、4096 MiB 运行九项 `--recovery-contracts`，全部通过。覆盖领单和 Runner 的 CQL 应答丢失、出站认领与释放、OpenSpec 停写回放，以及后台回收和登记到期。日志 SHA-256 为 `563d6c4806c534ff25ca2283e4b2fb4bf380dfa6fa53e125964e89277576cc0e`。

### SQLite 写锁下的领单与交接回执

2026-12-10（北京时间）。Ubuntu ECS 的两条 SQLite 连接共享 WAL 数据库。一条连接实际持有写锁，另一条重放已提交的请求。旧版排队领单及交接的定向复现均返回 `SQLITE_BUSY`。修复从同一个只读快照核对当前凭证、输入摘要、原回执及适用的当前租约。新领单和待完成的续领仍通过写事务，原有未知提交对账保留。

复验取回原空队列结果、指定领单的原 Token 和代次，以及已提交交接的原任务和原后继租约。同键异参返回 `CONFLICT`。新请求在持锁时无法领取，释放写锁后用原 ID 领取晚到任务。原空结果仍为空。交接和领单事件数符合首次提交结果。

Go race 通过 11 组，0 跳过，覆盖双连接持锁、提交后的应答丢失、回滚、已释放的租约、REST 和 MCP，以及双 Agent 交接、审批和 `tasks.md` 回写。PostgreSQL 16.16 TLS 1.3 与 SQLite 的迁移往返通过，核对迁移的加密领单回执和交接续领。`go vet` 和六项 OpenSpec 严格校验通过。SQLite 回执回归及迁移日志 SHA-256 分别为 `9158623f8da13ae18747d7005364c68737f97feba19b94b868e8843cbf8e4553` 和 `14a0bd65c7a65a2a3b83d0a62788f5a43cfe859b16258ccadb16d955c740c884`。

### MongoDB 多数派恢复后的逐成员对账

2026-12-10（北京时间）。Ubuntu ECS 的 MongoDB 8.0.32 同机三成员副本集使用 TLS、X.509 成员认证和 SCRAM 运行账号。实际终止主节点并让两个成员重选，暂停其中一个后失去多数派。原请求在 3,004 ms 收到 HTTP 503 `STORAGE_UNAVAILABLE`。恢复三个成员后，两个原 Hub 自副本集就绪起分别用时 9 和 8 ms 恢复读取。

夹具使用同一运行凭证，经认证 TLS 分别直连三个成员，逐一核对其副本集名和成员地址。重试前，三个成员以 `local` 读取，原请求的项目、持久回执和项目事件计数均为零。以原请求 ID 提交并经另一 Hub 重放后，三个成员以 `majority` 各读到一条项目、一条回执和一条项目创建事件。两次成功响应一致。七项存储合同通过，0 失败、0 跳过。 [MongoDB 读取关注级别](https://www.mongodb.com/docs/manual/reference/read-concern/)

认证多数派发布门禁要求上述两阶段各三个不同成员的读数，并校验读取关注级别。缺少逐成员读数的实际报告副本被拒绝。27 项报告验证器测试、4 项 SSH 夹具配置测试和六项 OpenSpec 严格校验通过。真库报告与现场日志 SHA-256 分别为 `d17a9e6784bab957128035f2993ef612581677206f736a6dc3d085d585514d9f` 和 `d5faca981cd41ac4eaabaf6b13cc24b975bf54c435fff72aa915ecd777d7be11`。三台主机及其网络故障域仍待独立验收。

### 发布门禁的故障观测与 UTC 日界复验

2026-12-10（北京时间）。GitHub 托管平台运行 `48435085602` 有两项失败。ScyllaDB 团队夹具在第二个容器停止后等待成员状态超时。进化预算测试在 UTC 午夜后把回放样本写到了上一日，日用量为零而月用量为 120,000。 [托管运行](https://github.com/bingocatlion/agent-task/actions/runs/48435085602)

ScyllaDB 夹具限定单次成员查询时间，并给真实环状态收敛留出独立等待窗口。Ubuntu ECS 使用同机三成员 TLS/RF3，在实际停止第二个成员后让观察端暂不可用 48 秒。环状态恢复可观测后，独立验证器确认 3→2→1→3、少数派写入约 3 ms 返回 HTTP 503、原结果重放及三个唯一创建事件。七项存储合同通过，0 失败、0 跳过。报告 SHA-256 为 `c0a9cd12adee8151d0d83bc9788d22a3942f007f38f1bf69c860c40b00eff8f1`。

进化预算回归使用固定在 UTC 午夜的 Go 测试时钟。原样本时间在固定时钟下复现失败，修复后连续五次通过 race，覆盖预算拦截、自动休眠及手动唤醒。日志 SHA-256 为 `15199d61e252048fc2b606617bd14b2a0a79330d5bd8b4e931b3cc7b37b4a4b3`。

### PostgreSQL 当前构建的 Docker 容量与锁等待

2026-12-10（北京时间）。Ubuntu ECS、PostgreSQL 16.16、SQL 058、同步提交。Hub B 从独立 Docker 网络命名空间使用 `verify-full` 直连 TLS。使用同一个 Hub 构建完成两轮 20 Agent 容量复验。每轮 1,280 笔写入全部成功，核对 320 项任务的领单、检查点、交接事件及两个万任务看板。

| 轮次 | Hub 服务端整体 p95 | Hub A / B 服务端写入 p95 | 看板 A / B 首屏 p95 |
| --- | --- | --- | --- |
| 基线 | 206.5 ms | 189.1 / 209.5 ms | 182 / 150 ms |
| 追加锁等待与领单分段 | 99.3 ms | 103.0 / 96.0 ms | 134 / 135 ms |

两轮均通过独立功能校验。两轮均因逐 Hub 写入 p95 被容量门禁拒绝。第二轮每 20 ms 采样。2,334 个锁等待观测均落在项目写锁查询上。两 Hub 各 160 笔领单的项目取锁分段 p95 为 97.95 和 89.45 ms，回执与提交分段 p95 为 0.39 和 0.38 ms。该轮优先定位项目写锁临界区的竞争。两轮采样条件不同，未用于估算性能改进。

Hub SHA-256 为 `a0e2974536f7a6961077b67537931d4e7f52ee606b157df2054687d60654b94a`。两份容量报告的 SHA-256 分别为 `c9f66e0d801a831906f84c98bcb5a934b321730a9cd871055691e4beab0aa35` 和 `d9244caf3344f7667b239e4129b65aa4e6cde0933c33d3c0240b027344f8fdf6`。锁采样报告 SHA-256 为 `301b706c07e6aa0626d28399ce70087622e56ab6796d778f5f3d042755e33927`。

### PostgreSQL 指定领单更新的主键扫描复验

2026-12-10（北京时间）。Ubuntu ECS 的 PostgreSQL 16.16 TLS、SQL 058、同步提交、每 Hub 16 个连接。基线的指定领单先选出一项候选。随后持项目写锁执行的 UPDATE 以项目为扫描边界，检查了项目里的 10,000 行。候选将完整任务主键用于 UPDATE 和检查点回读，同时保留候选行的关联约束、锁后快照和原回执。带请求 ID、无请求 ID 和租约到期后接力共用指定任务更新。

| PostgreSQL 实际计划采样 | 样本 | 更新输入扫描行数 | 更新扫描的缓冲命中块中位数 | 完整领单语句耗时中位数 |
| --- | ---: | ---: | ---: | ---: |
| 基线 | 45 | 10,000 | 10,184 | 4.110 ms |
| 候选 | 61 | 1 | 88 | 1.319 ms |

诊断用 `auto_explain` 采样实际运行查询，两轮功能校验均通过。候选诊断轮整体服务端 p95 为 99.4 ms，较慢 Hub 为 102.4 ms。诊断轮用于验证执行计划。 [PostgreSQL auto_explain](https://www.postgresql.org/docs/16/auto-explain.html)

按基线 A、候选 A、候选 B、基线 B 顺序运行不采样的标准容量负载。每轮各 1,280 笔全部写入，并核对 320 项任务及其三类事件和双万任务看板。四轮均通过独立 Docker 容量门禁。

| 配对样本 | 基线 → 候选的整体 Hub 服务端 p95 | 候选 Hub A / B p95 | 候选看板 A / B 首屏 p95 |
| --- | --- | --- | --- |
| A | 97.5 → 96.8 ms | 96.7 / 96.8 ms | 134 / 135 ms |
| B | 90.6 → 93.1 ms | 95.3 / 90.9 ms | 133 / 134 ms |

采样确认指定领单 SQL 的扫描量和耗时下降。两组 Hub 服务端 p95 各有升降。Go race 在 PostgreSQL TLS 上通过领单和租约两组测试，共 104 项通过、0 跳过。涵盖跨池重放、竞争领单、锁后到期、接力、检查点及送审凭证来源。独立物理主机验收继续开放。

在一组补充诊断中，只给 Hub B 发往数据库的流量注入 4 ms。两轮均通过功能校验。基线与候选的整体服务端 p95 为 112.1 和 102.3 ms，较慢 Hub 为 113.1 和 105.3 ms。Hub B 的指定领单 p95 为 145.5 和 156.0 ms。对应的两份报告 SHA-256 为 `91de468683b8af5527a66f8d674328a84383732e3de4384bdda08181703aeeac` 和 `9f1e9cf8b306c12affec30e3575971d3c7ee159afd2694f192331246f38141c8`。

基线与候选 Hub 二进制 SHA-256 分别为 `a0e2974536f7a6961077b67537931d4e7f52ee606b157df2054687d60654b94a` 和 `3c96957271612da8f180c06b84c5164ddefacbb7fee6a49285f2af32f74442dc`。计划汇总、TLS 回归日志及两份候选容量报告 SHA-256 依次为 `390f363fa907c8739e3f5362cbc112454d57705cb15895f4559e80580bd3e261`、`6b2a0361ac0478538c15d083aa7772f9c1a997dfc9f0b4db067dc6aad50a17ae`、`437852731bbbc458d5996229222dafccfc589ab83c5313bf127f4856497df6ec`、`32e7a80df5402f3c2c97d14ba348a6be089ca7f670a63532cefdb14bc53fa1b1`。

### PostgreSQL 交接检查点与任务备注索引

2026-12-10（北京时间）。交接持项目写锁时按完整任务主键查询现有检查点。SQL 059 并发建立 `task_notes_task_cursor`，让任务详情按租户、项目、任务和游标读取备注。原生与迁入备注继续使用同一时间线。

Ubuntu ECS 的 PostgreSQL 16.16 TLS 真库验证 SQL 058 升级至 059。取消真实并发索引构建后，迁移保持 `prepared`，另一 Hub 修复无效索引并确认 SQL 059。原账本、目标任务原生和迁入备注的顺序均保留。启动审计拒绝同名异构索引。Schema、领单和租约三组 Go race 共 106 项通过，0 跳过。分离迁移、运行和备份账号后，真库验证备份恢复、待审任务、图谱及待审批注册恢复。 [PostgreSQL 并发索引](https://www.postgresql.org/docs/16/sql-createindex.html#SQL-CREATEINDEX-CONCURRENTLY)

通过实际执行计划比较 SQL 058 与 SQL 059。交接读取检查点的最大扫描行数从 319 降为 1，样本数分别为 46 和 37。任务详情读取原生备注的最大扫描行数从 320 降为 1，样本数分别为 132 和 163。候选 163 个备注读取计划均使用新索引。诊断中的完整备注详情语句中位耗时从 0.744 到 0.805 ms，交接语句从 1.569 到 1.478 ms。候选诊断轮通过功能校验，整体服务端 p95 为 100.8 ms，较慢 Hub 为 106.4 ms。计划汇总与该轮容量报告的 SHA-256 分别为 `eef611004f65d781c11b4cc082b9b3e124d0d9f881d81a3f201d1c25dc6ef599` 和 `00aae66b07cf00eedb48044f7f1ce56c511a7da2cc63bd12a88312ac4219288a`。

同一 ECS 运行标准 Docker 网桥直连 TLS 负载，先跑两轮 SQL 058，再跑两轮 SQL 059。各轮通过 1,280 笔写入、320 项任务的三类事件及双万任务看板核对。四轮均通过逐 Hub 100 ms 的容量门槛。

| 构建 | 整体 Hub 服务端 p95，两轮 | 两轮较慢 Hub p95 | 两轮看板 A / B 首屏 p95 |
| --- | --- | --- | --- |
| SQL 058 基线 | 98.2 / 94.3 ms | 98.2 / 95.1 ms | 131 / 135 ms，134 / 135 ms |
| SQL 059 候选 | 93.7 / 95.8 ms | 93.8 / 98.1 ms | 133 / 136 ms，135 / 134 ms |

两组服务端 p95 有波动。物理双机容量仍待验收。候选 Hub、迁移与备份日志、两份候选容量报告的 SHA-256 依次为 `609e2d7c2f878771389dd802d37da120762151a995f1d520c79fe0a5e432f573`、`7944f4eaef81444dd11dc5d0ec27585247845fc9ff8c3ef3bdf4cb7edfe34e95`、`b458201d85a42f203937bf6b5ab084666c30dd3a909162d12424e974ce4c292c`、`75493b810694ef0db285417be1e8dc94c172862bb936aabdd5dbd49486f4c3c5`。

### SQLite 写锁下的 Runner 终态回执

2026-12-10（北京时间）。Ubuntu ECS 上的两条真实 SQLite WAL 连接共享同一 Hub 数据库。一条连接持有写锁，另一条重放已提交的 Runner 终态。旧实现返回 `SQLITE_BUSY`。修复从同一只读快照核对派发、原运行、终态和证据摘要。同一请求返回首次响应，变更证据返回 `CONFLICT`。

同一写锁也拦住尚未提交的新结果。任务保留执行状态与原租约，未产生结果笔记。释放写锁后注入提交应答丢失，独立连接读回结果。最终项目仅记录一条送审事件和一条结果笔记，出站记录清零。拒绝回执写入或提交时，终态、证据、事件和出站状态一同回滚。过期工作者不能替代后继认领结算。

Ubuntu ECS 的平台 HTTP、真实 Runner 守护进程和 Bubblewrap 原生沙箱通过七项竞态验收。覆盖单次执行、回执丢失、网关错误、迟到结果、失败、取消及重启接手。成功运行保留原任务和证据，进入审核。

SQLite 与 PostgreSQL 16.16 TLS 1.3 的真实双向迁移通过。受管和直连 Runner 的首次终态响应均可重放。原响应记录中的释放待定状态在后续人工释放后仍可恢复。29 项 SQLite Runner 和派发竞态用例通过，`go vet ./hub` 和六项 OpenSpec 严格校验通过。

日志 SHA-256 为 `8149d022693c1a4eed1fcce520e3c0e4fecd6685dfded7c5967d2a552896de40`（持锁回归）、`25ab5d5638ed0bc0345fbf3002d80b79f3224f3673b5b44713f350997c05f601`（Hub 竞态）、`e7939f023a7b3649a731bd7f722aa36d6f4d7e7c451e93f5ae3a4325a7b4c64f`（Runner）和 `3859240a5abfec21638e8f3366cbad9752bf23f6c202d0ba74c5994b30e382f3`（双向迁移）。

### 钉钉通知响应完整性复验

2026-12-10（北京时间）。旧版生产钉钉适配器在受控 HTTP 通道复现五种错误确认。目标成员被钉钉过滤、接收人列表类型错误、HTTP 正文比声明的长度短、正文超过读取上限及查询键只含空白时，均返回已送达。官方 SDK 将被过滤、无效和受限成员分列。 [钉钉 Go SDK 回复定义](https://github.com/alibabacloud-go/dingtalk/blob/master/robot_1_0/client.go#L646)

修复后，目标成员被过滤时返回明确拒绝。无法证明结果的应答按现有发送意图记为待核对，且不会自动重复发送。受控 HTTP 复验保留正常查询键、限流和凭证过期处理。

Ubuntu ECS 上，两个通知包共有 141 项顶层 Go 竞态用例通过。MySQL 专用的钉钉和飞书故障夹具及其子进程入口共四项跳过。另用真实 SQLite Hub 与 PostgreSQL 16.16 TLS 1.3 Hub 联调，验证入队后丢失响应、持续单次投递、原回执与归档查询。联调使用受控钉钉通道，实际测试会话的业务送达仍待验收。

已回查 12 月 1 日保存的主动试发证据。原隔离实例的监听端口不可访问，临时目录不再包含平台数据库。继续验收需使用当前已绑定、已验证接收人的测试项目。 [原 Stream 试发记录](../../../docs/mantis/verification.md#openspec-45-高级操作与第三方通道验收)

日志 SHA-256 为 `d024a2e13ece7581f0f734a9e6c59e1900d5d9856b3747c7b097ec4f875077ad`（旧版复现）、`88c32ba3e52bdcb09d747def9c2e9d27b35d60cf6118d071e9f8cc7db0f23380`（通知竞态）和 `527effcf97cefee8696ab27f4fc9f9101ffa578549c71baa895f59c2d8b89452`（通知中继）。

### MongoDB 开发夹具监督与双机认证复验

2026-12-10（北京时间）。Ubuntu ECS 使用镜像 `mongo:8.0.32` 的 Linux amd64 固定摘要和仓库脚本，按 Compose 配置的用户、临时卷与环回端口运行两个实际 Docker 容器模式。旧版单成员被 `SIGKILL` 后容器错误返回 0。修复后报告具体端口，保留 137 并结束夹具。成员意外正常退出时容器返回 1。Docker 主动停止时保留原退出状态 143。

单成员开发配置通过 Hub 快照探测、BSON 001 至 030 初始化及只读审计。三成员选举配置成功降级 27117，由 27118 接任。Hub 再次探测到三数据成员、零仲裁节点及可用快照。随后强制结束其中一员，容器以 137 退出，清理另外两员。Compose 双配置通过语法校验。

macOS arm64 与 Ubuntu ECS x86_64 的 MongoDB 8.0.32 副本集使用 X.509 成员认证及 SCRAM 运行账号。实际终止 macOS 主节点后，Ubuntu 成员当选。暂停另一成员后，Hub 在 3,006 ms 返回 HTTP 503。三个成员恢复后，原两个 Hub 分别在 700 和 679 ms 恢复读取。重试前每个成员的项目、回执及事件均为零。原请求重放后逐成员确认各一份。七项 HTTP 存储合同通过。双机报告通过对应校验，三机校验拒绝同一报告。借用的 SSH 主连接仍可用，目标三主机拓扑保持开放。

八项 Go 探测竞态、四项 SSH 夹具校验、27 项存储及容量报告校验通过。容器复验日志 SHA-256 为 `1ff96e05e13a56b8f0c63f3bf9feb95705642bdbaa22eb016b03009a5a14cb57`，单成员 BSON 审计为 `031c874584a46aa73273420030b1a1a0d6546bd5de5b94784935d51030e38621`。双机报告为 `a242c3b364244b11dc578776d46ec371189f786bc12c2dee20def676551c3e49`，现场日志为 `b90d2faee4f6b5ade8c8868a71c370db0ad80613e3ad6fbeb985fdc14b07150e`。

### PostgreSQL 独立安装包与网桥容量复验

2026-12-10（北京时间）。Ubuntu ECS 上以符号链接引用预构建 Web 目录。原 `mantis-package` 把链接本身写进归档，归档验收测试拒绝该归档。修复复制浏览器文件。移走原构建路径后，Linux amd64 归档仍通过解包、启停、已构建浏览器资源读取与匿名 API 拒绝。SQLite 空库为 SQL 060，历史库从 SQL 009 升至 060，保留九条原账本记录及两个任务。损坏账本仍拒绝状态查询、初始化和启动。macOS 也验证了相同的复制命令。

使用解包后的二进制和随包 `roles.sql`，连接 Ubuntu ECS 的 PostgreSQL 16.16 TLS。先用上一版二进制建立 SQL 058，再用包内版本升级到 059。运行账号在升级前以审计模式启动被拒，升级后可启动。数据库所有者、运行和只读备份角色各通过权限检查。用只读角色备份、由数据库所有者恢复至隔离库并重新授予角色后，核对加密历史、搜索、待审文件冲突、固定版本与独立 Agent 凭证。

同一归档的二进制和 Web 文件用于两轮 Docker 网桥直连。每轮均完成 1,280 笔写入、持久事件对账及两个看板。数据库锁与业务处理时间计入 Hub 服务端耗时，两轮均使用 TLS 与同步提交。默认物理双机门禁按预期拒绝这两份网桥报告。

| 轮次 | 整体服务端写入 p95 | Hub A / B 写入 p95 | 看板 A / B 首屏 p95 |
| --- | ---: | ---: | ---: |
| A | 93.5 ms | 95.5 / 91.5 ms | 135 / 136 ms |
| B | 93.1 ms | 91.6 / 93.8 ms | 134 / 136 ms |

归档 SHA-256 为 `fab27e53c7a38fd60ece2660b52c90c140fa934120d5fea0fc180d2a42f44163`，包内二进制为 `2929aad7ae542c7d24b206740999042919e79b1844d1184d0df0127c24544b3c`。旧归档失败日志为 `afcf5182229166412b171ff5fb8d63c736a9e5fc24a31d56e5722661a608caf5`。新归档独立启动报告为 `c2703b416b693545a1827d33405877dd929bd165f5c34e7612f5c069b0eaa54e`，PostgreSQL 升级及恢复日志为 `b8f4edc53cc0d95744b783175350ed8956116f3b2410ace523563fd30e718da6`。两轮容量报告分别为 `67ab94227be936f9a8d78b3067d2c5dfbe166f26bee57445b1d8c6616492c6aa` 和 `7910d48115868e2a48be6701951e58e4dd5e7052063f3d0f1368af1506eebe5d`。

### 看板排序与状态原请求复验

2026-12-10（北京时间）。Ubuntu ECS 上使用 Chromium 双 Hub 真库夹具。按 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3、SQL 059 分两轮复验。原看板上移已提交，应答被丢弃后，刷新画面会开放按新锚点再次上移的按钮。修复后看板保留原请求 ID、锚点和版本。切到审计再返回后，用户仍可重试原操作。

首次阻塞任务已提交时，浏览器另收到注入的 HTTP 503 `COMMIT_UNKNOWN`。两库的排序和状态重试均逐字段匹配原请求和原应答。每项变更只新增一条项目事件。原操作确认后可以发出新的恢复待办请求。待确认状态随当前 Web 登录保留，刷新整个页面会清除。

首次 PostgreSQL 复验发现，刷新调用的任务列表漏掉依赖。按计划筛选的列表也复现同样缺口。全项目列表复用已授权的 MVCC 快照。筛选列表在同一快照中加载依赖，保留跨计划前置任务。两库复验普通与筛选列表，并在刷新后由任务详情图打开前置任务。只读账号看不到写操作。`hub-realtime-ui.mjs` 的完整双 Hub 用例通过，包括跨实例更新、审核、断线轮询、SSE 重连和撤权。

Go Hub 与 PostgreSQL 包测试、TypeScript 类型检查和 Vite 构建通过。原看板断连复现日志 SHA-256 为 `73f91a84d569c7c9574e39d2a5768f3ed54daba88ae60305f4d2b310a98f8da6`，旧 PostgreSQL 依赖复现为 `1abc1e84a135f6005e7cc363bdfb65976e1178fc3343b6802e31b2766a4aaf86`。修复版二进制为 `d67cae393eb77502289a94a217abeb3313162cc892254b0dbc95671f61d5d0d9`。PostgreSQL 与 SQLite 最终浏览器日志分别为 `b99b01d65f006751d111f98c8297dba6b0aedd91267f390fe8cc647fb5780984` 和 `d30219d14754c7c4ca603f96291128298047a20077bdfcd6cc9ecac40681133b`。

### 看板重载后的原请求复验

2026-12-10（北京时间）。Chromium 复现提交 `27e5c171` 的缺口。真库已经上移任务，浏览器丢失应答，重载后重新以原身份登录，待确认请求消失。修复版在首次发送前，把排序和状态命令记入当前标签页的会话存储。记录按 Hub、身份和项目索引，包含原参数及请求 ID。连接凭证仍由登录流程管理。

Ubuntu ECS 的 SQLite SQL 060 和 PostgreSQL 16.16 TLS 1.3、SQL 059 各运行两个 Hub。排序首个应答丢失后，先切换页面标签，再重载页面，以另一个有写权限的身份登录。另一个身份可操作自己的看板，界面无原请求提示。原身份登录后恢复提示，切换项目时隐藏，回原项目后继续显示。上述过程发送次数保持为一次，手动核对才发送第二次。确认后再次重载，原请求已清除。

阻塞任务已提交后向浏览器注入 HTTP 503 `COMMIT_UNKNOWN`。重载并登录后仍可核对原状态请求。两种写入在两库均逐字段核对原请求和原响应，各新增一条对应事件。完整浏览器套件、TypeScript 检查和 Vite 构建通过。此轮使用浏览器同一标签页，会话存储禁用时仍使用页面内存。桌面 WebView 与关闭整个标签页后的恢复未纳入本轮复验。

旧版复现日志 SHA-256 为 `c9f5590245fe7118ddd813ab21290c88b09525221f5b1f33915899a0eac96814`。最终 PostgreSQL 与 SQLite 日志分别为 `777168f2b8b4b8246b33ab74446b5b868842fd1673295211c25cf4076d9ee704` 与 `09c099b363ca80df029ea7c9ee6339366adcc951fb7fcd70ce39773f6267c122`。Web 入口脚本为 `b5eae1ff35446aefe35e4b5cc2091957aafb30eab00e75dcd897999a56eb1c73`。

### 批量审核待确认项对账

2026-12-10（北京时间）。Ubuntu ECS 上的 Chromium 复现旧版批量审核收到单项 `COMMIT_UNKNOWN` 后清空原请求。修复版保留已确认结果。用户重试时，仅发送待核对项的原任务、版本、意见和请求 ID。待核对状态保存在当前审核队列页面内。

独立 Reviewer 选择两项并打开审阅。对端将其一打回，Reviewer 首次批量提交后，真库确认另一项通过，已打回项返回 `CONFLICT`。浏览器夹具依次把已通过项的首个响应替换成 `COMMIT_UNKNOWN`、把下一次应答替换成 JSON `null`，并在再下一次应答时断开。第四次取得首次通过的原回执。三次重试仅包含待确认项且入参完全一致。已打回项的冲突持续可见。通过的任务只有一条 `review_approve` 项目事件。

验收同时纠正了之前列表测试的覆盖缺口。此前 SQLite 测试按已知 ID 从结果找前置依赖，未检查返回列表确实按计划缩小。修复后 REST 与 MCP 共用 SQLite 计划筛选，查询保留计划外的前置依赖。浏览器夹具在 SQLite 和 PostgreSQL 的 REST 列表中核对恰好两项属于指定计划，同时读取跨计划依赖。Go Hub、SQLite 和 PostgreSQL 包测试、TypeScript 检查、Vite 构建及两库的完整双 Hub 浏览器回归通过。

旧版复现日志 SHA-256 为 `75d1f652990d0e0fe945279ccbc2ccc6a97a9d4c98d62ad86e373c3b24e28914`。最终 PostgreSQL 16.16 TLS 及 SQLite 日志分别为 `e43e6b7ca4145f0988d42a9874d61fe479e4df59c4e637032959a32335f3a8c9` 与 `3048cb5397487ce67f5920b25efcb08069e4d03e9bafc5859c8b1171658c7d75`。Hub 和 Web 入口脚本分别为 `f8e5eaebcf8c231100642e7d90ca080478d86dae81d86ea96c9f9f9d2b4d349d` 与 `72fa2cbf28f69784c936d23a960f7e84c2f7324d224f500cb03da36803df92eb`。

### 数据库支持清单与托管安装复核

2026-12-10（北京时间）。从成功的托管平台运行 `48452854234` 下载源码 `f01035962f553dd03b5fe9dc1cc5a4e2903a561c` 的四库六份报告。用仓库的发布校验器重新核对每份报告的源码、运行号、真实拓扑、迁移版本及业务用例。SQLite 3.51.2 SQL 060、PostgreSQL 16.16 SQL 059、MongoDB 8.0.32 BSON 030 与 ScyllaDB 2025.1.17 CQL 004 各场景合计 42 项通过，0 项失败和跳过。ScyllaDB 含单节点及同机三成员，MongoDB 含正常切主及认证多数派恢复。 [平台报告](https://github.com/bingocatlion/agent-task/actions/runs/48452854234)

同一源码的 Windows 安装运行 `48452854260` 实际安装 NSIS 包。复核空库 060、SQL 009→060、九条原账本、两条原任务、原生 WebView 读回已迁移项目、重启、损坏账本拒绝及夹具清理。安装包 SHA-256 为 `2b67a2e4e45e88547d72df5a06088fbebd72816fb1e917bca50fd2b5197c0306`。 [Windows 安装报告](https://github.com/bingocatlion/agent-task/actions/runs/48452854260)

支持清单引用独立 Linux 包的 PostgreSQL 058→059 安装备份恢复及两轮网桥容量、MongoDB 双物理主机认证及同机容量、ScyllaDB 同机三成员容量。当前仓库的 27 项存储报告门禁和 8 项 MongoDB、ScyllaDB 主机夹具测试均通过。第二台已授权 Mac 的 TCP 22 可达，两次 SSH 握手分别超时和提前关闭，均未取得主机认证。物理主机容量、三数据库主机故障域和 Apple 公证继续验收。 [支持范围](../../../docs/mantis/architecture.md#支持范围与升级路径)

### 通知中继超时与空回执复验

2026-12-10（北京时间）。通知中继原先在平台提交后收到 HTTP 408 或空 HTTP 200 时终止，原游标无法推进。修复用原 Hub 来源、项目、游标、目标项目及机器人发起一次只读回查。确认投递 ID、状态和事件类型才推进游标。应答给出不同 ID 或事件类型、平台明确拒绝、查不到回执时保留原游标。

Ubuntu ECS 使用实际的 Hub CLI、SQLite 和 PostgreSQL 16.16 TLS 1.3 Hub、执行平台 HTTP 服务与实际 SQLite 出站队列。首次 POST 在平台提交后由夹具替换为 HTTP 408。中继只发出一次 POST 和一次 GET，写好游标。随后复验错误事件类型、`COMMIT_UNKNOWN` 和断连。归档后重放原游标，平台应答被替换为 HTTP 200 空对象，原投递仍可通过一次 GET 取回。两轮都核对原投递先待发、随后保留受控钉钉回执、归档后继续可查，并且发送器只被调用一次。真实企业会话的送达继续验收。

旧版定向测试复现 5 个用例失败。修复后 CLI 通知中继、平台 HTTP 及通知包的定向竞态测试通过。ECS 真库及通知工作器日志 SHA-256 为 `6b01e3ab42de4113f6ce9d6a4442a9e86d877eafaeccbac03184c2156d477959`。

### MongoDB 三物理主机认证与故障复验

2026-12-10（北京时间）。第二台授权 Mac 更换地址后，使用此前固定的 SSH 主机密钥验证身份。MongoDB 8.0.32、BSON 030 的生产等效故障夹具在两台 Darwin arm64 和一台 Ubuntu x86_64 上各启动一个数据成员。三个独立主机指纹、实际二进制摘要与发布版本均已核对。成员以 X.509 验证身份，Hub 用 SCRAM 运行账号并校验 TLS。两 Hub 共用发起端，成员通过环回 SSH 转发连接。此轮执行故障和存储合同，没有运行容量负载。

实际终止原主节点，新主由另一台主机上的成员当选。随后暂停第三台主机的成员。少数派下的探测失败，Hub 在 3,004 ms 返回 HTTP 503 `STORAGE_UNAVAILABLE`。三成员恢复后，两台原 Hub 各在 214 ms 恢复读取。重试前对三个成员分别以 `local` 读取，项目、回执、事件数均为零。使用原请求重试并由另一 Hub 重放后，三个成员分别以 `majority` 确认三类记录恰各一份。六种认证和 TLS 错误均被拒绝。

七项 HTTP 存储合同通过，0 失败、0 跳过。三主机验证器通过，按双机配置复核同一报告被拒绝。已确认测试目录完成清理，两条借用的 SSH 主连接继续可用。OpenSpec 6.1 的副本集探测、单成员开发环境与生产等效故障夹具完成。目标私网的跨主机容量及部署验收继续按 6.5 和 8.6 跟踪。

三主机报告 SHA-256 为 `c79987ebaf5dfc3b2e4aa5f1ab696eec63199ce7ca99652c8a0ed98a11c982ea`，现场日志为 `585ff5530eeb62d96c1002a42ee176e4c1aae6b4634cb7c8fabfeeb3751fce83`，Hub 为 `35dda5a158c10a91e8c319da7bae9bb4267677763fb1ff8bc5d0fc022477b980`。

### 批量审核刷新后的原请求复验

2026-12-10（北京时间）。ECS 上的 Chromium 确认旧版在发送前缺少可恢复的批量审核记录。修复版按 Hub、审核人和项目划分同一浏览器标签页的会话存储。发送前保存原任务、决议、意见、提交版本和请求 ID。部分结果返回后保留已确认结果的摘要，以及仍需重试的原条目。全部确认后移除记录。

SQLite SQL 060 和 PostgreSQL 16.16 TLS 1.3 SQL 059 各启动两个 Hub 进程。真实批量审核得到一项批准和一项因对端先打回而返回的冲突。夹具把已批准项的应答依次替换为 `COMMIT_UNKNOWN`、空应答和断连。刷新页面后，另一名独立审核人看不到原记录。原审核人恢复待核对项和已确认冲突，切换到其他视图再回来仍可核对。刷新和重新登录未自动发送请求。每次手动重试只包含未确认项，原参数和回执逐字段一致，项目只增加一条审批通过事件。确认后再次刷新，待核对项已清除。

TypeScript 检查、Vite 构建和两库的完整实时浏览器回归通过。本轮覆盖同一标签页的刷新、切换和重新连接。禁用会话存储时，当前页面仍可重试。关闭整个标签页和原生桌面 WebView 续接未纳入本轮验收。

旧版复现日志、SQLite 和 PostgreSQL 日志 SHA-256 依次为 `d1b68b16f9944b8365559281f804ad19f00705f4102fa31e3a5c9f8cea293473`、`a5d02ed1a55d5aaaf809ee1b3fa071c158619861f541b9a6971eba072ec6cc9b`、`9c5b7832804e07a2650d839b27dc648004e9109778b37ddc3b109661bc8838ff`。Hub 和 Web 入口脚本分别为 `c951f7a7f8d9e6e0418f051488d1a746c59c8adc75b60a57b7bce6ce6b665a9e` 与 `04c1141b9ffb65aa09860843c6c62fa0d07ec5b0d480db505bfd4e2a9159dd16`。

### MongoDB 认证副本集容量复验

2026-12-10（北京时间）。在 Ubuntu ECS 单台主机启动 MongoDB 8.0.32 BSON 030 三成员和两个 Hub。成员间采用 X.509，Hub 用 SCRAM `readWrite` 账号以审计模式启动。临时 `clusterMonitor` 账号读取 `serverStatus`、副本集多数派日志配置及各成员的刷盘间隔。两轮都在真正终止主节点后完成重选，随后暂停另一成员，Hub 在 3,004 ms 返回 `503 STORAGE_UNAVAILABLE`。恢复原三成员后，逐成员确认原请求只新增一份项目、一份回执及一条事件。刷盘间隔复验为 100 ms，多数派日志持久化开启。

每轮先通过七项存储合同，然后由 20 个 Agent 在一万项任务中执行 1,280 笔写入。每个 Hub 完成 640 笔。各核对 320 条领单、检查点及送审事件，并复验双看板分页和全量搜索。

| 轮次 | Hub 服务端整体写入 p95 | 两个 Hub 写入 p95 | 两个看板首屏 p95 | 写冲突 |
| --- | ---: | ---: | ---: | ---: |
| A | 96.2 ms | 97.5 / 94.7 ms | 212 / 194 ms | 367 |
| B | 99.0 ms | 97.1 / 99.6 ms | 214 / 187 ms | 373 |

独立证据校验器按报告内的原始样本重算两轮 p95，核对同一构建、七项合同、故障位置、恢复后的刷盘设置和两端事件数。两轮均通过 100 ms 写入及 500 ms 首屏门槛。B 轮较慢 Hub 剩余 0.4 ms。用真实同机报告尝试通过三物理主机校验被拒绝。SSH 两主机及三主机配置的正反例已通过报告校验测试，ECS 本轮负载覆盖单台主机上的认证副本集及双 Hub。目标私网拓扑与容量按 6.5 继续验收。

两轮容量报告 SHA-256 为 `c510261efe3dc7862f3703938ca94c0497d0fd6da728432364b97962f4f38a0c` 和 `d3f28e03d1713f8150be6d7da2293976e587ef44619d2175ab1c4ec7118d7ec7`。Hub 构建为 `c951f7a7f8d9e6e0418f051488d1a746c59c8adc75b60a57b7bce6ce6b665a9e`。

复跑原同机环回 TLS 切主路径，完成 1,280 笔写入。两个 Hub 的服务端 p95 为 93.2 和 90.2 ms，原验证配置通过。该报告 SHA-256 为 `b0a91f63080636c488f35a74652bc32b3de997cbd9e371f8a31b57b0d4c18660`。28 项存储报告测试和 4 项 SSH 夹具测试通过。

### PostgreSQL 连接池容量对照

2026-12-10（北京时间）。同一 8 核 Ubuntu ECS、PostgreSQL 16.16 TLS 1.3 和 SQL 059。Hub B 位于独立 Docker 网络命名空间，直连数据库。使用相同的 Hub 和 Web 构建、最小权限运行角色及同步提交。仅改变两个 Hub 各自的 `pool_max_conns`。各轮重建隔离数据库，按 16、4、8、8、4、16 的顺序执行。

| 每 Hub 连接上限 | 轮次 | 服务端写入整体 p95 | Hub A / B 服务端写入 p95 | 写入速率 | 两个看板首屏 p95 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 16 | A | 93.4 ms | 96.2 / 91.9 ms | 636 笔/秒 | 143 / 135 ms |
| 4 | A | 45.2 ms | 46.8 / 43.3 ms | 731 笔/秒 | 129 / 134 ms |
| 8 | A | 71.2 ms | 71.7 / 70.2 ms | 661 笔/秒 | 134 / 135 ms |
| 8 | B | 71.3 ms | 72.6 / 70.0 ms | 660 笔/秒 | 134 / 134 ms |
| 4 | B | 45.0 ms | 43.0 / 46.3 ms | 733 笔/秒 | 133 / 134 ms |
| 16 | B | 98.5 ms | 98.3 / 99.0 ms | 634 笔/秒 | 130 / 135 ms |

每轮 20 个 Agent 在一万项任务中完成全部 1,280 笔写入和 320 条续租规则摘要。校验器从原始服务端样本重算整体及逐 Hub p95，核对已提交任务事件与双看板分页及全量搜索。六轮均通过 Docker 网桥容量门禁。连接上限为 4 时，整轮写入更快，续租 p95 从 8.5–8.8 ms 增至 26.5–30.1 ms。Mantis 运行默认值沿用现有 pgx 配置。

另做五轮诊断。仅为 Hub B 到 PostgreSQL 的出站 TCP 流量增加 4 ms。保留浏览器到 Hub 的路径，使用相同的计时和每 20 ms 的数据库等待采样。16 和 8 的第二轮反向执行。全部写入、续租规则摘要和双看板功能通过。容量校验器拒绝带延迟注入标记的报告。

| 每 Hub 连接上限 | 整体服务端写入 p95 | Hub B 服务端写入 p95 | 写入速率 | 项目写锁等待数/采样点 |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 98.7 / 104.8 ms | 99.2 / 104.8 ms | 449 / 444 笔/秒 | 8.96 / 8.99 |
| 8 | 77.5 / 78.9 ms | 85.7 / 82.3 ms | 437 / 445 笔/秒 | 6.23 / 6.24 |
| 4 | 85.7 ms | 97.1 ms | 306 笔/秒 | 1.10 |

这组诊断中，上限 8 保留了接近上限 16 的吞吐量，并降低 Hub B 的混合写入 p95。上限 4 的项目锁采样更少，整轮吞吐量下降，Hub B 续租 p95 为 101.1 ms。上限 8 的两轮 Hub B 单项领单 p95 仍为 112.5 / 111.1 ms。单项分位数、混合门槛和写入速率分别保留。

Hub 构建 SHA-256 为 `c951f7a7f8d9e6e0418f051488d1a746c59c8adc75b60a57b7bce6ce6b665a9e`。团队物理双机容量继续按 5.5 验收。

### ScyllaDB 256 与 16384 桶的容量和回收对照

2026-12-10（北京时间）。同一 Ubuntu ECS 上运行 ScyllaDB 2025.1.17、CQL 004、三成员 TLS/RF3，每成员 2 分片、4096 MiB。基于源码 `d9da0cd6` 构建两个实验版本。两版都只对实际命中的桶分组并按桶号排序，版本之间只改变不可变节点的哈希桶数。256 桶版采用与正式版相同的节点分区映射。按 256、16,384、16,384、256 的顺序运行，每轮重建独立 keyspace。

| 组别 | 每租户节点桶数 | 整体服务端 p95 | 较慢 Hub 服务端 p95 | 协调器 CAS 写 | 同机容量 |
| --- | ---: | ---: | ---: | ---: | --- |
| A | 256 | 96.61 ms | 96.99 ms | 1,010 | 通过 |
| A | 16,384 | 102.82 ms | 103.16 ms | 1,361 | 超出门槛 |
| B | 16,384 | 94.26 ms | 94.60 ms | 1,332 | 通过 |
| B | 256 | 87.25 ms | 87.43 ms | 994 | 通过 |

四轮都通过七项 HTTP 存储合同。20 个 Agent 共写入 80 项任务，两个 Hub 各处理 40 笔。逐笔核对任务、唯一创建事件和跨 Hub 原回执。校验器接受四轮功能报告，从原始服务端样本核对容量，并单独拒绝把同机数据作为三物理主机证据。

16,384 桶使两组协调器 CAS 写分别增加 34.8% 和 34.0%。更多分区降低了同桶节点合批的机会。节点暂存分散在 `(tenant_id, bucket)`，写入对外可见仍由单个 `tenant_id` 的提交头原子确认。该负载下沿用 256 桶。正式扩大分桶需要迁移既有节点并重验回收及旧写入方的格式隔离。 [ScyllaDB 轻量事务](https://docs.scylladb.com/manual/stable/features/lwt.html)

另用三成员真库各运行一次受保护的事件分块回收合同。256 桶的首次回收计划耗时 32.38 ms，16,384 桶耗时 1,212.93 ms，约为前者的 37 倍。两个计划各识别 56 个可达节点，分别回收水位前的 40 和 42 个节点。两次都保留固定快照和当前事件，复验后待回收项均为空。该计时对应逐桶扫描加可达性核对，回收候选数受数据库时间水位影响。

256 和 16,384 桶实验 Hub 的 SHA-256 为 `8c7430d1350535bc8e01fdc2f9449dd8c8b5acba4eb8b4b8d58143ae480ad03b` 和 `5a242ae7b9ee1c66867bfa8b8f0872e5df4b0a46e19aedabef65e858ead30154`。目标三物理主机容量仍按 7.6 验收。

本地验收证据包含四份 HTTP 报告、两份回收日志和实验差异。清单 SHA-256 为 `e4d0afe63feacc3ebc4d01f01ac998a4b4e645b812be5efc75ae7665ceefa47b`。在 `d9da0cd6` 的隔离副本应用差异可重建候选。将差异中的 `immutableNodeBucketCount` 设为 256 可构建同算法的对照版。容量用 `--compare-hotspot`，回收用 `--native-contracts '^TestLiveScyllaTenantCollectionRetainsPinnedPackedEvents$'`。

### Runner 超时与不完整创建回执

2026-12-10（北京时间）。SQLite 用例复现旧版在平台创建已提交后收到 HTTP 408、HTTP 201 `null` 和缺少绑定字段的 HTTP 201 时返回待确认。修复用原派发键和执行平台项目查询已提交运行。回查必须匹配授权的项目、工作流和 Runner，且确认不完整回执已给出的运行 ID。绑定冲突和平台明确拒绝仍返回错误，派发保留待确认。一次处理只发一次创建。

Ubuntu ECS 使用真实执行平台 HTTP、Runner 守护进程和 Bubblewrap 原生沙箱。SQLite 与 PostgreSQL 16.16 TLS 1.3 各复验网关替换首次已提交的创建应答为 HTTP 502、HTTP 408 和 HTTP 201 `null`。六种组合均在首次 Hub 提交内取回原运行。每种组合核对一个平台运行、一次实际终端执行、原任务待审核及一条执行证据。两库均继续复验应答丢失后重启恢复。PostgreSQL 用独立 Reviewer 批准后核对 `tasks.md` 回写。定向测试覆盖明确拒绝、绑定冲突和部分应答中的运行 ID 与原键回查不一致。

Hub 二进制 SHA-256 为 `83b71d22b732370777f3ca04f6a9b8caf35ada1a18ceeead2701eca2cb7531f3`。真实 Runner 竞态验收日志 SHA-256 为 `b1777e095819fedcc41dc0b6dc2a16602b8003aafa8ca80ff88b4a7a3ffbac6b`。

### Windows 安装回执独立校验与同版本存储证据

2026-12-10（北京时间）。提交 `a447ea4084bc2b65aa788ee55bc5f8060586da7f` 的四个托管工作流均成功。下载平台运行 `48467626633` 的四库六份报告，分别核对源码、运行 ID、当前迁移版本、部署拓扑和七项存储合同。合计 42 项通过，0 失败、0 跳过。 [平台](https://github.com/bingocatlion/agent-task/actions/runs/48467626633) · [校验](https://github.com/bingocatlion/agent-task/actions/runs/48467626658) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/48467626748)

同一提交的 Windows 托管运行 `48467626683` 以真实 NSIS 安装包复验空库 SQL 060、SQL 009→060 升级、九条旧账本和两条旧任务、原生 WebView 选中迁移项目、Owner 凭证、匿名拒绝、重启、损坏账本及夹具清理。安装包摘要为 `fc71069d50bd4d5f4ae1b9ec6e22f35c745ff6ab166d28e180ae5321a3e1a47a`。 [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/48467626683)

新增跨系统的 `desktop-windows.py --verify-report`。复核实际下载回执，并用 16 个篡改样本验证源码、运行 ID、迁移字段、WebView 证据和摘要错误均被拒。临时文件验证了可选安装包字节校验。Windows 作业使用同一校验器在上传前比较当次实际安装包 SHA-256。托管证据清单 SHA-256 为 `56254438f8f74ad70bfdc75c660d04cb2847ba9a1507ae2ff270ea69e5e6975f`。团队跨主机容量继续按各数据库条目验收。

### Windows 托管安装回执自动校验

2026-12-10（北京时间）。提交 `fa372fa4dd47bd01ccd2b38df6ffd565a81d8f0f` 的 Windows 作业 `48469529843` 成功。运行日志确认，作业在安装验证通过后核对了同一构建的实际 NSIS 文件与回执，再上传 JSON。下载后的回执按精确提交和运行 ID 复核，确认 SQL 009→060、九条原账本、两条旧任务、原生 WebView、重启以及篡改账本拒绝。安装包 SHA-256 为 `f8bbd89861f1caab8814e82dfdf502f3a7be39caf96755ebab21424750199e25`，本地证据清单 SHA-256 为 `a18942ff7554096c552613bf4cdd51208b142f0c36f6d843deab31990c660863`。 [Windows 托管作业](https://github.com/bingocatlion/agent-task/actions/runs/48469529843)

### 单项审核刷新后的原请求复验

2026-12-10（北京时间）。旧版在 OpenSpec 任务的审批已提交、浏览器未收到应答时缺少重试入口。新版本发出请求前把原任务、提交版本、决议、意见及请求 ID 保存在按 Hub、审核人、项目和任务划分的会话记录里。任务移到已完成后仍可从详情重试。收到对应回执后清除记录。

Ubuntu ECS 上 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3 SQL 059 各运行两个 Hub。独立审核人的首次审批在真库提交后关闭浏览器应答。刷新标签页，以另一名审核人登录，任务详情没有原操作提示。原审核人重新登录并打开同一任务，恢复待核对操作。第一次手动重试收到 HTTP 200 `null`，仍可继续核对。第二次手动重试取得首次回执。三个请求的参数和服务器实际回执完全一致，项目中各只有一条 `review_approve` 事件及一项待回写任务。确认后再次刷新验证已清理记录。

两库完整 Chromium 实时回归、TypeScript 检查和 Vite 构建通过。旧版复现及 SQLite、PostgreSQL 日志 SHA-256 依次为 `afd0eda1377df67fdb28d248c1424b4c92d69455cb0a8bcf0a3170fc8bdfd020`、`5765efb47966b6a7f52b300699bcc3b6b5e1345af3ea538fce081afe6afe0840`、`aa43e2ed3d519c184e6d5e30092ec8cc5b082e60b82b299045cfc143408ca6f9`。Hub 为 `83b71d22b732370777f3ca04f6a9b8caf35ada1a18ceeead2701eca2cb7531f3`，Web 入口脚本为 `39e1f769be0cca63006adf5f3fbd05d96532729788fd522cb9788457aad782c5`。

### Runner 控制刷新后的原请求复验

2026-12-10（北京时间）。原版在「恢复待领」已提交而浏览器丢失应答时无法重试。新版本在取消、释放或恢复待领发出前保存原派发 ID、尝试次数、动作和控制请求 ID。记录按 Hub、Owner、项目和任务隔离。Owner 刷新同一标签页后可手动重试原请求。

Ubuntu ECS 使用真实 Chromium 和双 Hub，分别接 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3 SQL 059。通过受控执行平台 HTTP 夹具使首次运行失败。真实 Hub 提交恢复待领后，浏览器首次应答被关闭。下一次运行成功并送审后，复验只读身份看不到恢复入口，原 Owner 手动重试遇到 HTTP 200 `null` 时保留请求，随后取回旧运行的原回执。三个真实请求的参数和服务端回执完全一致，每库只有一条 `dispatch_retry_enabled` 事件，当前运行保持成功且任务待审核。确认后回到同一标签页核对记录已清理。

两库完整 Chromium 回归、TypeScript 检查和 Vite 构建通过。取消场景另用浏览器故障夹具验证状态检查可用、重试沿用原 ID。释放使用共享的恢复路径。本批浏览器复验使用受控执行平台，真实 Runner 沙箱证据另见 [Runner 超时与不完整创建回执](#runner-超时与不完整创建回执)。

旧版、SQLite、PostgreSQL 日志 SHA-256 依次为 `4c2fa0772b4d9c70e08c658d4aef0c4ecb3840cf33a0c2b4d03c9a61aa9cb051`、`74509fd02214cecfbd95e03b412bc45be388625cc1ed14a363f7da68f243b2f2`、`5209a19a9685b716f27920bafb47cb7ffefb45797655603ab9fc2e2e3d772915`。Hub 为 `83b71d22b732370777f3ca04f6a9b8caf35ada1a18ceeead2701eca2cb7531f3`，Web 入口脚本为 `c1d8f76979f2bc438e35b9115e3b4eac2f0570b4f417693e397fee325bc93c57`。

### MCP 向导签发刷新后的原请求复验

2026-12-10（北京时间）。旧版向导签发后丢失应答，刷新标签页时找不到原签发入口。现于发出请求前把项目、身份名称、角色、权限和请求 ID 保存到浏览器会话，按 Hub、身份和项目隔离。新凭证仅保存在向导的显示状态中。Owner 可手动取回原回执，关闭已显示凭证的向导后清除该请求。

Ubuntu ECS 上 SQLite SQL 060 和 PostgreSQL 16.16 TLS 1.3 SQL 059 各运行两个 Hub。真实 Chromium 创建 Reviewer，实际存储提交后关闭首个应答。刷新后检查其他身份和项目的隔离，再由原 Owner 重试，注入 HTTP 200 `null` 后继续保留请求。随后恢复原凭证，再刷新一次并按原键取回。四个请求的参数、身份 ID、凭证和到期时间一致，每库只有一个身份和一条 `agent_created` 事件。用原凭证连接真实 HTTP MCP 并核对 Reviewer 权限，浏览器两类存储与生成的配置均无该凭证。

普通 Agent 创建提交后也关闭首次应答。第二个 Hub 撤销身份后，向导以原请求重试，两个后端均拒绝发回凭证。列表核对原身份仍只有一条。两库完整 Chromium 回归、TypeScript 检查和 Vite 构建通过。

旧版、SQLite、PostgreSQL 日志 SHA-256 依次为 `a813187fa32b90eaa49ef4b22092d3caf977fd77ae7083ca50c76720cfe9b4d6`、`43f1727be806a617fae59b6bfbe4df76c0433b83acd16ea3322487b70412797c`、`f727150d87a18f7352daf9f9631e13bf84512ac1667bf7987d01423d0751cc70`。Hub 为 `83b71d22b732370777f3ca04f6a9b8caf35ada1a18ceeead2701eca2cb7531f3`，Web 入口脚本为 `4669c812c80e7fd77a006640250c3346afc95e508319164a3b7389cff9d43f53`。复现入口为 `e2e/mantis/hub-realtime-ui.mjs`。

### PostgreSQL 安装版连接获取分段复验

2026-12-10（北京时间）。Ubuntu ECS 从独立 Linux amd64 安装包启动两个 Hub。Hub B 经独立 Docker 网络命名空间直连 PostgreSQL 16.16 TLS 1.3。数据库使用 SQL 059、最小权限运行角色、审计模式及同步提交。空库安装和原 SQLite SQL 009→060 升级通过。每轮重建 PostgreSQL 夹具，核对 20 Agent、10,000 项任务、1,280 笔写入、320 项任务的事件、续租规则摘要及双看板。

| 测试组 | 每 Hub 连接上限 | 服务端整体 p95 | Hub A / B 服务端 p95 | 看板 A / B p95 | 写入速率 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 常规网桥 | 4 | 41.8 ms | 42.2 / 41.1 ms | 134 / 133 ms | 768 笔/秒 |
| 常规网桥 | 16 | 114.7 ms | 122.4 / 108.1 ms | 165 / 237 ms | 605 笔/秒 |
| 网桥，连接获取与等待采样 A / B | 4 | 71.5 / 77.9 ms | 67.9 / 77.3 ms，79.0 / 76.3 ms | 130 / 133 ms，149 / 196 ms | 600 / 458 笔/秒 |
| 网桥，连接获取与等待采样 A / B | 16 | 121.3 / 183.0 ms | 125.1 / 119.9 ms，190.4 / 173.4 ms | 142 / 146 ms，149 / 143 ms | 522 / 384 笔/秒 |
| Hub B 数据库出站额外 4 ms 诊断 | 8 | 72.9 ms | 67.7 / 79.1 ms | 132 / 193 ms | 463 笔/秒 |

16 连接时，累计连接获取 p95 两轮均为 0.006 ms，PostgreSQL 每个等待采样点平均观测 13.24–14.60 个项目写锁等待。4 连接时，累计获取 p95 为 39.96–45.81 ms，项目写锁等待降至每点 4.22–4.77 个。采样中观测到的 `Lock` 均落在该项目写锁语句上。连接获取时间还可能包含建连和健康检查。结果表明本夹具中降低连接上限减少了数据库内竞争，并把一部分等待移到 Hub 连接池。常规发布门槛按整体及逐 Hub 服务端耗时判定。

旧容量夹具在点击下一页后立即读取第一张卡片，复现一次仍读到上一页并提前退出。修复后等待原卡片退出和恢复，再验证页首不变式。全量搜索在触发输入前监听全任务响应。修复后的五轮均生成完整报告。独立校验器接受三份低连接上限的无延迟注入容量报告，拒绝三份超时的 16 连接报告及一份延迟注入容量报告。延迟注入报告的功能合同通过，物理双机门禁拒绝网桥报告。

安装包 SHA-256 为 `90f7244540d7e2efa1c3f2808670bd8e01dca0013d0f667fac67438449795937`，包内 Hub 为 `eb15fe20dca09d985d75f072ffae645f85c419806712aefb54f1d5fb6a925394`，七轮汇总为 `202371670f0d0db0ad61401b5460d0b60e5d2899dc0fc7cd14aeef7b699de868`。Go 竞态测试验证为指定 REST 写入启用连接获取统计，并包含鉴权获取。29 项报告校验测试均通过。

同一包使用独立迁移角色从 PostgreSQL SQL 058 升到 059。运行角色以审计模式在升级前被拒，升级后可启动。只读角色备份并在隔离库恢复后，复验加密查询、工作区文件与独立凭证。安装与 PostgreSQL 角色日志 SHA-256 分别为 `18e989dbb7fa45d0a4c1d60b4b00e2fffd82f03575376c3abe5503f9850d46e1` 和 `0956d6e366d5be8b8385d52560f48455ab5784033a391ddf9408995b5615918c`。

### 手动派发刷新后的原运行复验

2026-12-10（北京时间）。旧版在手动派发已提交、浏览器丢失应答后，刷新无法找回原派发请求。新版本在写入前把项目、任务、目标绑定版本和派发请求 ID 保存在当前浏览器标签页。原 Agent 可重新打开详情并手动重试。Hub 核对原任务与固定目标，任务详情继续展示当前执行状态。

Ubuntu ECS 上 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3 SQL 059 各运行两个 Hub。真实 Chromium 通过受控执行平台夹具派发任务。首次 Hub 应答在写入后丢弃，随后 Owner 替换 Runner 并禁用该绑定。刷新后另一位具有写权限的 Agent 看不到原重试入口。原 Agent 恢复后遇到错误版本应答，继续保留原请求。

最终重试使用原派发键，识别原任务、尝试、固定 Runner、输入摘要和已完成运行。第一次应答可以处于进行中，之后的回执反映同一运行进入待审核。两个数据库各核对一次平台创建、一条领取事件和一条交接事件。确认后刷新，待确认记录已清理。

两库完整 Chromium 回归及 TypeScript、Vite 构建通过。同一 Hub 构建另用执行平台 HTTP、真实 Runner 和 Bubblewrap 0.9.0 复验 SQLite、PostgreSQL 两个丢失回执场景。Go 竞态测试核对单次实际终端执行及审批保留原运行证据。浏览器复现及两库日志 SHA-256 依次为 `342c9703d708f0f63975c93a648e46debf8b02943b28bc7f526c46ffd1910fdd`、`aa861cdc8aacb6f8e37875bb0edb1c766f1fac442cf75918384ed2fe2cb5bd5a`、`c03da50c87b2ac66c9d7148a333fd4c02c2d2226ab61aef2237237ec05db97bb`。真实 Runner 日志为 `a52aa6d05257f66723a5c4506a007bfe6b26005dc6cfce5c45a5f36706dcd485`。Hub 为 `eb15fe20dca09d985d75f072ffae645f85c419806712aefb54f1d5fb6a925394`，Web 入口脚本为 `d68b3fd9b25646492e14937cc42dd0d69935fee6268c3ce2766379f3b8ca769b`。

### 手动派发在写锁期间的回执复验

2026-12-10（北京时间）。旧版 SQLite 在对端持有写事务时，原预留查询返回 `SQLITE_BUSY`，已完成派发的实际 HTTP 重试在忙等待后返回内部错误。PostgreSQL 在对端持有项目写锁时，原预留和原空选择均超过测试请求的一秒限时。

SQLite 从授权后的 WAL 快照查询已提交的派发和空结果。已完成派发的托管 HTTP 入口直接返回原运行。PostgreSQL 在独立可重复读事务中核对凭证、项目授权和原请求，跳过项目写锁。两库首次提交仍在写事务内复核请求与授权，随后提交任务占用、派发、项目事件及出站工作。

两库真库复验显示，写锁持有期间可恢复已提交的原预留和原空选择。原绑定换版、同键异参及 SQLite 凭证撤销均按原语义处理。新请求在写锁持有时等待。释放锁后，新的请求按现行绑定正常领取。SQLite 实际 HTTP 回归确认终态重试取回同一运行，并保留单次平台创建、单次结果回读和原审核证据。

Ubuntu ECS PostgreSQL 16.16 TLS 1.3 的完整 Runner 出站竞态复验通过。同一 Linux Hub 在 Bubblewrap 0.9.0 中通过 SQLite 与 PostgreSQL 的真实 Runner 丢失回执复验，两组各有一次实际终端任务执行并保留原审核关联。

SQLite 修改前与修改后日志 SHA-256 分别为 `9909c9a667d4c7a1a64e8b9a6de048944e59b3f2388110bfd9f9c38a0e641f75` 和 `e77fa983145a9d27e9a9b383b7dec64d321076066d42969817967e6af448bb26`。PostgreSQL 修改前日志为 `b0183539cdc6ca15b737e3d9b88bb84fd580ce6e5e0394673f3c6a50a6e9b939`，真库及真实 Runner 复验日志为 `9e577dd21452a8cf6088fe9e53c4d4f994471bc03754cd9cf5fa4a31940e509b`，Linux Hub 为 `c41df4e14a2ebf8b965ce7a03057936d99ec4dce699639dcb59aa4d3bfb6d0a2`。

### 送审事件与渠道回执核验

2026-12-10（北京时间）。`notification-relay -verify-provider-receipt` 使用对应绑定、原事件游标及同项目只读凭证，把 Hub 待审核事件与执行平台保存的渠道消息标识对账。输出包含原任务、事件、成功投递时间及渠道消息 ID。待发送、人工确认和归档回执均不属于渠道成功回执。核验只发起读取请求，保持中继检查点。

Ubuntu ECS 上分别使用 SQLite 和 PostgreSQL 16.16 TLS 1.3，通过真实 Hub HTTP、执行平台 HTTP、数据库队列及受控钉钉发送端进行竞态复验。两组均核对原任务、原事件及原投递，拒绝待发送和归档回执。核验未增加发送次数。实际企业会话另见 [真实企业钉钉送审与签收](#真实企业钉钉送审与签收)。

ECS 联调日志 SHA-256 为 `c64a461fba7d15b828c7b74b01b882dd9f148fd7e6c86672a79ab3c6594bbfe5`，脱敏摘要为 `2036df9dcf585f37408e661337bd1632bb6934f325352641b1fcf343fdd31a2c`。完整结论见 [2.3 事务、回写与通知验收](#23-事务回写与通知验收)。

### Runner 控制 CLI 回执复验

2026-12-10（北京时间）。旧 CLI 接受同项目不同派发的取消回执、仍占用任务的释放回执，以及缺字段的重派回执。遇到 HTTP 502 时也会结束。带控制请求 ID 的命令现在核对原派发坐标、执行输入摘要和动作的允许状态。应答异常时按原参数重试一次。保留手工核对当前状态与原控制回执的两个入口。

Ubuntu ECS 上复验 SQLite、PostgreSQL 16.16 TLS 1.3、MongoDB 8.0.32 三成员 TLS 和 ScyllaDB 2025.1.17 单节点。真实终端 Runner 的控制请求已提交后，测试代理替换首个应答。SQLite 取回原取消确认。其余三库取回原取消、释放及重派确认，任务开始新尝试后仍可从另一 Hub 读取原重派结果。CLI 63 项全量竞态、定向 SQLite 回滚复验和 Go vet 通过。PostgreSQL 和 SQLite 的真实 Runner 可通过 `bash e2e/mantis/postgres-schema.sh --runner-control` 复验。

旧版复现、SQLite 定向竞态、上述双库 Runner 入口、MongoDB 和 ScyllaDB 日志的 SHA-256 依次为 `d90ec86d4b214f1e4e3e56cbb5764555dc750d72e6c07f3f61c493c9d67cc060`、`62d338effb4629d1cd6c7b712685c7311a335cfe78816b902122eb1642dd655b`、`b95f5b67fe12f5866d4e2b152d2cef3bbee148d9c6fd4ba1fbea14febbb167d4`、`3b3e0b88adc696eb60f9b73738eeaa79cb61b1702a3ad9c4bf4350ffa4245b4b` 和 `9cbd6a4f22c5c99d0d2e7e802d2cf79a3d2aabed7037693907800575314dedaa`。

### Runner 配置 CLI 回执复验

2026-12-10（北京时间）。旧 CLI 收到 HTTP 200 后接受了错误的 Runner、错误的执行 Agent 及缺少启停字段的策略应答。现在 `dispatch-bind` 和修改策略的 `dispatch-auto` 默认生成请求 ID，检查绑定目标和显式启停状态。启用策略时核对指定绑定、Agent 及正版本。项目从未启用自动派发时，允许明确的空停用回执。提交结果不明确时用原参数重试，仍遇异常时给出可用于继续对账的原请求 ID。

SQLite 双连接和 PostgreSQL 16.16 TLS 1.3 双 Hub 复验三种错误成功应答。绑定在对端写入第 2 版后仍取回第 1 版，自动策略在对端停用后仍取回原启用回执，缺少启停字段的空停用响应按原请求取回明确的 `false`。重试输入和持久回执与首次一致。SQLite 同轮复验既有服务端回执、默认停用与 Owner 权限。CLI 62 项全量竞态测试及 `go vet ./cmd/mantis-hub` 通过。

旧版复现、SQLite 竞态和 PostgreSQL TLS 联验日志的 SHA-256 依次为 `b04c1b2a85b28143039165d61891654fa87e8b01cc131f6efb4c6555bbc45d75`、`eb71d5823450bb492578465be6c31f6d639c02845a83c83490792df6037cea25` 和 `4fb1d7f384139eb766a3b01b9033b3105e295c3147e756088d1745e38443c776`。

### 工作区备份与同步回执复验

2026-12-10（北京时间）。旧 CLI 接受内容不符的备份响应和摘要不符的同步回执，可能提前清除待确认状态或更新本地同步基线。备份与 Hub 使用同一套脱敏规则，CLI 核对项目、文件坐标、版本信息和脱敏后的正文。同步保存输入摘要和脱敏后正文摘要，核对原版本、内容摘要或冲突引用。提交结果不明确时可按原请求重试。已删除或改写的本地文件通过原回执查询恢复，查询异常时仍使用原坐标只读重试。旧版待确认状态缺少正文摘要且原文已删除时，继续根据版本、状态和冲突引用验证回执。

SQLite 的竞态用例复现并修复备份监视模式在原文件删除后丢失待确认请求、初次上传接受错误摘要以及重启后接受坏回执。兼容用例用旧版待确认状态恢复已删除文件的原回执。CLI 全量竞态 61 项通过，0 失败，0 跳过。PostgreSQL 16.16 TLS 1.3 双 Hub 验证单次备份与初次同步的原请求重放，并在两次上传应答丢失及本地文件删除后，通过只读重试取回已脱敏的原回执。对端后来提交的版本继续生效。

旧版复现、SQLite 定向竞态和 PostgreSQL TLS 联验日志的 SHA-256 依次为 `4e3b556070d06ead410a090b7a593389f80fcac290b310339810c8a8cde5fd5e`、`dd83d796e8bcc0960fc91f056aa9d5b62ae24c6e0fd6ba0f68bcd62909c9a11b` 和 `70050c1b69a90c0d143153a87cabf1bd133b9e5dbd6b4e81b123e4f0516186b0`。

### 分支清单和规则 CLI 写入回执复验

2026-12-10（北京时间）。旧 CLI 收到 HTTP 200 后接受了错误的默认分支、分支提交号、规则正文和绑定版本。现在分支同步使用服务端共用的排序及校验规则核对原 Git 观测，并校验返回的仓库、清单版本及观察时间。规则命令核对发布的原文、项目绑定、固定版本或跟随状态以及优先级。坏回执按原请求重试一次。

SQLite 双连接复验断连和坏回执、分支创建及删除、默认分支切换、完整空清单、固定版本及跟随最新版。PostgreSQL 16.16 TLS 1.3 双 Hub 在第一次写入提交后分别写入较新的分支清单、规则版本和绑定，再替换首次成功响应。三个客户端命令按原字节重试，各取回原回执一次。较新的清单和规则保持生效，无重复清单事件或规则版本。

旧版复现日志和 PostgreSQL TLS 联验日志 SHA-256 分别为 `da8b28158dafb71cf2c39676dcb1b543eb3d166478bdaffc5d5d152b0979fdf4` 和 `4ab411e82e1a088e00c833685532d495aaf6689be690e9632611d065100404a9`。

### 身份与凭证 CLI 不完整回执复验

2026-12-10（北京时间）。旧 CLI 在 Hub 已保存注册码、HTTP 200 缺少 `code` 时误报成功。新版在返回给调用方前检查签发、注册申请、审批、领证、轮换和续期回执。身份已知的入口核对 Agent 或申请 ID，独立凭证另核对绑定项目、标签及通道。恢复请求沿用原方法、路径、请求 ID 和参数，输出原服务端 JSON。

ECS SQLite 双连接的竞态用例覆盖应答断开、缺字段或错坐标的成功响应，以及一项拒绝审批的回执。无请求 ID 的旧式公开入驻在收到异常回执后报告错误，未再次调用。PostgreSQL 16.16 TLS 1.3 双 Hub 复验 11 次原请求对账，四枚恢复的凭证经第二个 Hub 实际鉴权成功。邀请、Agent 创建、轮换、独立签发和续期事件均无重复。

SQLite 复现入口为 `go test -race ./cmd/mantis-hub -run '^TestAuthorityCLI_ReplaysCommittedWritesAfterLostReplies$'`，从 `mantis/` 运行。旧版复现、SQLite 竞态、PostgreSQL TLS 及脱敏摘要的 SHA-256 依次为 `68e9ca884960fc43468140bdd61489051f7feaf0035f7030ec9929bdfb8043d3`、`769e80c7a3065987ae7c9a5469cf04d562adc2f0c6141ace75f4d9cb5600f622`、`0b6d969fa6f2294bbddc5f5dce6633db1c9b864579d6c91140eb6c470bc6aada` 和 `e1010f32d7e0ecf97d4c16acdd68de2d9bfa38b2ce4ee285466d73c1b008063a`。

### PostgreSQL ECS 物理双机容量验收

2026-12-10（北京时间）。同一私网的两台独立 Ubuntu 24.04 x86_64 ECS，各 8 核、30 GiB 内存。第一台运行 PostgreSQL 16.16 和 Hub A，第二台运行 Hub B。各 Hub 使用 4 条数据库连接、运行角色及 SQL 059 启动审计。Hub B 直接访问数据库的私网地址。数据库实测来自第二台主机的 TLS 1.3 会话，开启同步提交。压测请求使用独立的管理探测连接到 Hub B，网络往返与 Hub 服务端处理分开统计。

每轮 20 个 Agent 在一万项任务上完成 1,280 笔写入。每个 Hub 完成 640 笔。每轮核对 320 条续租规则摘要、各 320 条领单、检查点和送审事件，以及两个看板的分页和搜索。

| 轮次 | 整体服务端写入 p95 | 两个 Hub 写入 p95 | 两端看板首屏 p95 |
| --- | ---: | ---: | ---: |
| A | 38.7 ms | 37.9 / 40.2 ms | 131 / 134 ms |
| B | 48.7 ms | 47.6 / 49.0 ms | 132 / 132 ms |

两轮均通过物理双机专用验证器的服务端 100 ms 和首屏 500 ms 门槛，并核对二进制摘要。结合此前 SQL 058→059 安装包升级、低权限备份、隔离恢复及共享图谱证据，验收通过的拓扑为双 Hub 经私网连接一个 PostgreSQL 16.16 实例。复验结束清理测试数据库和两端临时 Hub。

Hub 二进制 SHA-256 为 `107956dc3c7da7b2774b344ab91bd925103b087e884e4dad7548d2b8929041f6`。两轮原报告 SHA-256 分别为 `f4c19033d19759928549dccb5c1ef4235d49a446ede46371dc375b08aa8fd6dd` 和 `f1738d21822e07f145c43a95b71b808562f65bd6827b07bd4b5c9973e8d6b166`。 [安装、升级和恢复](#postgresql-独立安装包与网桥容量复验) · [共享图谱](#postgresql-双-hub-共享图谱与恢复)

### 数据库容量报告构建校验

2026-12-10（北京时间）。旧验证器接受摘要格式正确、实际属于另一 Hub 构建的报告。现在存储合同及 PostgreSQL 和 MongoDB 容量验证器可通过 `MANTIS_EXPECTED_BINARY_SHA256` 核对独立取得的二进制摘要。PostgreSQL 容量夹具在压测前计算实际执行文件的摘要，并在校验报告时核对。报告的拓扑、写入计数和延迟门槛继续独立验证。

在 ECS 上以 `50fce7d2` 构建运行 PostgreSQL 16.16 TLS、SQL 059 的两轮 Docker 网桥容量测试。Hub Web 源码与复用的 Web 构建一致。每 Hub 4 条数据库连接，每轮 20 个 Agent 在 10,000 个任务上完成 1,280 笔写入，三类已提交任务事件各 320 条。

| 网桥轮次 | 整体服务端 p95 | 两个 Hub 服务端 p95 | 两端看板首屏 p95 |
| --- | --- | --- | --- |
| A | 40.6 ms | 38.5 / 41.4 ms | 132 / 136 ms |
| B | 40.0 ms | 38.0 / 42.5 ms | 129 / 131 ms |

两份报告均以实际二进制摘要通过。更换预期摘要时校验失败。物理双机模式仍拒绝同一网桥报告。已有 MongoDB 认证容量和 ScyllaDB 同机三成员热点容量报告也通过匹配构建复核，错误摘要被拒绝。31 项验证器回归全部通过。OpenSpec 5.5、6.5、7.6 和 8.6 中的实际部署拓扑继续验收。

本轮 Hub SHA-256 为 `19cbbfd501ddaa8b18e8f4dac38a982dbb4ca7383b589b47d11b3bdddba5bd93`。两轮报告的 SHA-256 为 `3abc79e80f59e5a989d5be8556efcf84e097772d160e9829e9919ef47a68075f`、`bad76956f0f8666f3a6bb3cd53028260bbcaa930c559140128e89beea34466d2`，脱敏摘要为 `90272702eedf49a43ec4f3898479497bab42eb73e6f41f0fb9e398f23335754a`。

### OpenSpec CLI 暂存与发布回执复验

2026-12-10（北京时间）。旧 CLI 在暂存已提交且代理返回缺少 `stage_id` 的 HTTP 200 时，把空 ID 传入分段上传，收到 `VALIDATION`。新版检查各步骤回执，成功响应缺字段或不符合原请求时沿用同一参数重试一次。暂存检查 ID 格式，分段检查路径与内容 SHA-256，预览检查原输入摘要、全部文件证明和显式返回的待发布计划版本。发布回执核对原导入 ID、发布版本以及任务和文档所属项目与变更。

SQLite 双连接分别复验提交后断开，以及内联预览版本缺失、暂存 ID 缺失、分段摘要错误、暂存预览摘要错误和发布导入 ID 错误。PostgreSQL 16.16 TLS 1.3 双 Hub 复验同五种 HTTP 200 故障，第二实例逐个返回原字节回执。大包保留四份文档、一个发布版本，以及各一条暂存和发布事件。

SQLite 竞态复验入口为 `go test -race ./cmd/mantis-hub -run '^TestImportPlanBundle_CLIUsesPreviewAndPublishesAllFiles$'`，从 `mantis/` 运行。旧版复现日志、SQLite 竞态日志、PostgreSQL TLS 日志和脱敏摘要的 SHA-256 依次为 `452a528ffe5be8f48e379bffcd2f954efa2d0407709088a28cafb7c21d148ec8`、`73fefc15d167aaad874a13b00735564f09a8042e827ef45a3891dc5e1ca9cbee`、`fd9959c62ceb8f555d6c7d42504a535e629a5e07b7b8cffe2fc5f8f980c96cb3` 和 `51aa0a3cdf11b44cfbcb0d316966e28b018ca8eaf4d196743c57da1c810b5515`。

### 真实企业钉钉送审与签收

2026-12-10（北京时间）。Ubuntu ECS 使用 `78c50847` 的 Hub，SQLite SQL 060 与隔离的执行平台 SQLite。真实终端 Runner 执行沙箱任务，原任务带运行证据进入审核并产生 `task_handoff` 事件。验收人在 Mantis 确认企业、通过实际钉钉 Stream 私聊绑定账号，并完成接收人试发验证。

通知中继将原送审事件交给执行平台，通知工作者使用正式钉钉接口向已验证的私聊接收人发送「Mantis Hub 有 1 项任务待审核。」。平台于 15:40:48 记录 `sent` 和真实渠道回执。只读 Hub 凭证核验原任务、事件游标 `6`、原投递和代次 `1`。验收人独立确认在同一私聊收到这条正式送审消息。

使用独立审核员凭证批准原任务，`tasks.md` 只勾选 1.1，任务 1.2 保持待办。清空中继检查点并重放，核验结果与原渠道回执一致。测试通过后关闭隔离实例。写入与事务证据汇总见 [2.2 写入回执验收](#22-写入回执验收) 和 [2.3 事务、回写与通知验收](#23-事务回写与通知验收)。

本次使用真实钉钉接收人的手工验收入口。完整测试日志、脱敏送达摘要和脱敏验证日志的 SHA-256 分别为 `34b092e0bcff0d1bdb3ab92c58e67251d89721d8657502daafcf9911b29a6553`、`9ef2c59d8ecc4d39c8f66fbc19fa767b58b2505f711920dcce0bbb75bebe306d` 和 `82a9d6d6a55d4f471ee946496e2d35796b073f81499720119ae4a4ff3bb4bef6`。

### 真实 Runner 送审、通知和清单回写复验

2026-12-10（北京时间）。Ubuntu ECS 上以 SQLite SQL 060 和 PostgreSQL 16.16 TLS 1.3 SQL 059 运行 Hub，执行平台使用测试 SQLite 库。两组分别用 Bubblewrap 沙箱内的真实终端 Runner 执行一项任务。原任务保留运行证据，进入审核，并产生一条可按游标查询的送审事件。

通知中继分别建立一条待发记录。真实通知工作者经受控钉钉发送端记录渠道消息 ID 和投递代次。通知正文只包含待审摘要，未暴露运行 ID、任务 ID 或终端输出。只读 Hub 凭证核对原任务、事件游标和原回执。独立审核员批准任务后，`tasks.md` 只勾选 1.1，独立任务 1.2 保持待办。使用空检查点重放同一事件时，投递记录、原消息 ID 和代次保持一致，受控发送次数仍为一次。

两库竞态测试通过。复验命令为 `bash e2e/mantis/postgres-schema.sh --runner-notification`，已接入平台 CI 的通知门禁。Runner 日志 SHA-256 为 `071e0d0c0935b34cb099cac898779289af00f7c359751d55d5a3672fba292954`，脱敏摘要为 `0ef22c68d5906e1f83280e579d2277e6bb9761e7445803cd967e68757dccc396`。正式企业送达另见 [真实企业钉钉送审与签收](#真实企业钉钉送审与签收)。

另用 `--notification-relay` 复跑两库真实 HTTP 的提交后应答丢失对账及通知工作者的竞态测试，均通过。日志 SHA-256 为 `a6b9074294189b0def90bc4ce8b49ad7f97d9646cb733d0f5fabd7baa9277579`。

### 第二台 Mac 换址后的双机协作复验

2026-12-10（北京时间）。新地址的 SSH ED25519 主机密钥与已登记的第二台 Apple Silicon Mac 一致。复用已授权的连接，两端硬件指纹不同，同一构建 `8b8ecae2` 的 CLI 校验值均为 `98d6535129c802aaca13ef27b2d9a4244e2342a92432af9c1bad73a78e5242db`。

两台 stdio Agent 并发领取两个任务。A 断开后，B 在 20.259 秒接手。A 用旧租约写入返回 HTTP 409 `LEASE_LOST`。审核批准第 2 次尝试，回写仅勾选 `tasks.md` 的 1.1。固定规则版本、两次记忆修订和脱敏备份通过核对。双机功能报告 SHA-256 为 `2bd1b182985cd1bcaa257286cfce8d479eb95df87297c6532b1e8ed315007c1d`。本轮使用 20 秒测试租约。

### 第二台 Mac 新地址与当前构建复验

2026-12-10（北京时间）。新地址的 SSH ED25519 主机密钥与已登记主机一致，沿用已授权的控制连接。两台 Apple Silicon Mac 的硬件指纹不同，运行从 `2c4eab8e` 在 ECS 交叉构建的同一 CLI，其 SHA-256 为 `4283c9f7de6bdb1b4ee52a35d6b95d7394feedadc3816e9f6a9b35cdb3a1f01c`。远端 stdio 经回环 SSH 转发访问 SQLite SQL 060 Hub，测试结束后保留原 SSH 连接。

两台 Agent 并发领取 1.1 和 2.1。A 在保存检查点后断开，B 在 20.044 秒接手 1.1，同步取回检查点和两个文档版本。旧租约写入返回 HTTP 409 `LEASE_LOST`。Owner 审核通过第 2 次尝试后，仅勾选 `tasks.md` 的 1.1。固定规则版本、两次共享记忆修订、五类备份文件、冲突保留和脱敏通过核对。这轮使用 20 秒测试租约。

同一构建另跑 1:120 单机缩时测试。无心跳的租约在 15.132 秒回收，低于 31 分钟折算的 15.5 秒。stdio 在 60.352 秒内自动续租 12 次，任务始终保持进行中。双机功能与缩时计时各有独立证据，数据库生产容量继续按对应门禁验收。

双机报告和缩时日志的 SHA-256 分别为 `01375073680d52da55720e98aba347f665efbecbc7a741891ad4d8e37a2e95f0` 和 `80d07d7dd28194e881efddedd725a52869dce80e267cf04c0c65671dceb5ae25`。复验入口为 `e2e/mantis/hub-collaboration.mjs` 和 `e2e/mantis/hub-lease-timing.mjs`。

### 新建项目刷新后的原请求复验

2026-12-10（北京时间）。旧 Web 版收到创建项目的断连应答后，刷新标签页即失去原请求 ID。新版在发送前将项目 ID、依赖解锁策略和请求 ID 写入当前标签页的会话存储。原 Owner 可登录后手动核对待确认创建。连接、刷新和切换身份均不触发写入。

Ubuntu ECS 上 SQLite SQL 060 和 PostgreSQL 16.16 TLS 1.3 SQL 059 各运行两个 Hub，使用 Chromium 丢弃首次已提交应答。项目级管理员登录后无法看到待确认操作。Owner 重登后收到策略不匹配的应答，原请求继续保留。再次按同一请求返回原项目及原依赖解锁策略，选中项目并清除会话记录。每库只有一条 `project_created` 事件。以新请求 ID 重建同名项目被拒，并清除该次已明确失败的记录。

两套完整 Hub Chromium 回归均通过。PostgreSQL 复现入口为 `bash e2e/mantis/postgres-schema.sh --hub-ui <web-dist>`。修改前、SQLite 和 PostgreSQL 完整日志的 SHA-256 为 `3196f07b4d2921fc77f4eb79cd8c207449a7267544490b0e0adf3bc974a8fb1d`、`8a0c1d29949ee0bb14c24ec4b7e17d0caf15867b3120f2580e99ff9a8d87fbdd` 和 `3b98a7033ea58889ddf146258d2a8d13ac37f30d6bd8744ce5391a3b0a35581c`。脱敏摘要为 `5190a0024fc1f21ceff3c59ed376bd9292f181d739bc37243620a06145c09139`。

### PostgreSQL 交接与续领锁外复验

2026-12-10（北京时间）。PostgreSQL 16.16 TLS 1.3、SQL 059 双连接池复现旧版交接重试等待项目写锁。原任务交接、原空续领及原有效续领在一秒请求截止后均返回 `COMMIT_UNKNOWN`。

新版本将原交接回执查询并入 Agent 鉴权。当前凭证和项目授权通过后，已提交交接可跳过项目写锁。原交接存在时先检查续领回执，缺失的续领仍走加锁领取。首次交接在取得项目写锁后再次核对回执，与任务、事件和提交一同处理。SQLite 迁入的回执仍按原坐标核验。已有 MongoDB 回迁来源凭证和首次交接两批数据库操作的断言继续通过。

同一真库用例确认原三种重试可在对端持锁时取回。同键异参返回 `CONFLICT`，空续领保留后来排队的任务，已被接手的续领返回 `next_lease_lost` 并保留原任务结果。提交后丢失应答、续领回滚和恢复、并发完成及撤权回归通过。

ECS 网桥直连 TLS、每 Hub 4 条数据库连接。两版各完成 20 个 Agent 的 1,280 笔写入及三类各 320 条事件。整体服务端 p95 为 40.4 和 41.5 ms，两版的较慢 Hub 为 40.553 和 44.005 ms。交接服务端 p95 为 44.909 和 44.496 ms。双看板首屏 p95 为 131 / 136 ms 和 129 / 132 ms。两份报告通过网桥容量校验，并被物理双机校验按拓扑拒绝。一对样本用于检查常规负载回归。

旧版及新版竞态日志 SHA-256 为 `3f2196aed31b682c07dabf28b39526211175f712d0bcee8b814f6a5a030e1181` 和 `ff52107c3a659a32326190c7f1d608ef7c5f675b8743308521f6c8844cee4b39`。网桥容量报告分别为 `f19ca6e600b4debf689c32ffe54da90aaebfb4eedd38e05488dcd02beb65454c` 和 `fd14b4f2963a072871786d3da33983ac02348cffa377cee5ea2b1c98c7811d05`。脱敏竞态摘要为 `e44f7ba165a49ce32f668764200eb36d9139d78b5a6382c94d7054901f03892b`。

### 注册审批刷新后的原请求复验

2026-12-10（北京时间）。旧版保存原请求 ID 的范围是打开的注册对话框。新的页面会话记录按 Hub、Owner、项目和操作限定。Owner 可在同标签页刷新并重登后重试。浏览器只保存请求 ID、原权限或原审批参数。注册码、登记证明和访问 Token 均不写入会话记录。

Ubuntu ECS 使用 Chromium、SQLite SQL 060 及 PostgreSQL 16.16 TLS 1.3 SQL 059。签发已提交后丢弃应答，刷新后只读身份和另一项目都无法看到原请求。原 Owner 重试收到空应答时保留待核对记录，再次重试恢复原码和到期时间。真实 CLI 取回相同结果。每库只产生一条 `enrollment_issued`。

审批提交后丢弃应答，申请人先通过 CLI 领取凭证。Owner 刷新后重新发出原审批，当前列表保持「已领取凭证」。重复审批和领证分别返回原有结果，每库只产生一条 `registration_approved`。确认后清除会话记录。注册拒绝、凭证轮换续期、授权撤销、资源权限和项目创建回执在同套浏览器回归通过。

PostgreSQL 复现入口为 `bash e2e/mantis/postgres-schema.sh --registration-ui <web-dist>`。SQLite 与 PostgreSQL TLS 的注册浏览器回归加入 GitHub Actions 的 `platform-required` 门禁。旧版、SQLite 和 PostgreSQL 日志 SHA-256 为 `7c967b512501e9fa778413af55218c67cb1025fcafb02cf97e0ecab5f3a201a7`、`569da8930c5ecd6b3400450765ca649833871f68428e9db241c70e9607259c72` 和 `4b85aa75f9d071be3e6caf2bd1fe4bb84378ad22c210105dc31b81975180f889`，脱敏摘要为 `04dc9674c2645c2828da676614fa9ffcd561bd85a3dd7b61aacdddfc91b0429f`。

### 主凭证操作刷新后的原请求复验

2026-12-10（北京时间）。旧版主凭证控制将请求键存在当前表单，后台提交后刷新无法取回原凭证。Agent 管理台现在按 Hub、Owner 和项目保存待确认的请求键与表单参数。原 Owner 刷新后可手动重试。记录仅含原请求参数，令牌只在确认结果后显示。旧版立即轮换端点也使用稳定请求 ID。

Ubuntu ECS 上 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3 SQL 059 的 Chromium 回归通过直接签发、带宽限期轮换、续期及 Agent 停用四条路径。分别丢弃首次已提交应答，手动重试保留原参数和请求 ID。轮换时核对只读身份和另一项目无法看到原请求，错误 Agent 的成功应答未释放原记录，也未显示 Token。随后正确应答与 CLI 返回同一代凭证。每类操作只新增一条事件。

停用应答丢失后，先从 CLI 签发替代凭证，再用浏览器重放原停用请求。替代凭证仍可使用，被停用的原凭证继续被拒。确认后清除待核对记录。全套注册和资源权限浏览器回归同时通过。

旧版、SQLite 和 PostgreSQL 日志 SHA-256 为 `a6f72ad0555fa8c6fff95bf02a90c6d839fc92487a0b20d45cda876beb0943b7`、`4b0b274c10bfb2c26cc593cf58694ef675952115be05d8ca2ddde5679e3639fe` 和 `7ba7d678e678366108ff5b0a5a2b3e2f892e194b51b8558f38c6dd9aa961f02a`。脱敏摘要为 `9df5a36a52ab6b0b9cf0c8d2666e63883bd7f37ebd9a5ed8b797e60ce8e118d1`。

### PostgreSQL 图谱维护期间的原回执复验

2026-12-10（北京时间）。PostgreSQL 16.16 TLS 1.3、SQL 059 使用独立连接池。在项目写锁和图谱维护锁同时持有时，旧版无法在一秒内取回已提交的准备回执。新版先在独立快照核对当前 Owner、原请求和原结果，再决定是否进入写入流程。首次发布仍先锁图谱维护范围，再锁项目，最后复核原请求是否已由另一实例提交。

真库复验在持锁期间分别取回首次准备、失败上报和已发布图谱的原结果。改变期望提交、失败原因或制品内容均返回 `CONFLICT`，错误 Owner 凭证返回 `UNAUTHORIZED`。回放期间的图谱对象读取和写入计数均未增加。默认分支的新图谱和历史提交的旧图谱都可正确查询。另一次新发布在锁释放前超时，保持原事件数。随后使用原键提交，按当时的分支指针返回历史结果。

图谱真实竞态回归覆盖提交应答丢失、备份、保留清理和历史图谱。旧版和新版日志的 SHA-256 为 `2b89226a0d092808cff33a05df0d1ddfb9ae4c3d1eb411829e48e252f04949c9` 和 `c446b88c3d6c6c30902f751fbf86e1cfaad8d3d9df335286b0297f476f5e8a5f`。脱敏摘要为 `41d0d185de45d46013eec561f00a06fe97553525c45d31e7db4c8d170fd4713e`。

### 图谱 CLI 不完整回执复验

2026-12-10（北京时间）。旧 CLI 在收到错误提交号的 HTTP 200 后把另一个图谱误认为准备完成。当次真实 SQLite 构建仍处于进行中。新版核对准备回执的项目、仓库、分支、提交、索引配置和构建状态。发布回执还核对制品摘要及长度。失败回执核对原构建 ID 和状态。无效应答按当前命令的原参数与原请求 ID 重试一次。

Ubuntu ECS 使用实际 CodeGraph 1.5.0 和 SQLite SQL 060 复验。替换首次已提交的准备应答为另一提交号，发布与失败上报应答替换为空对象。三种重试均取回原结果，每种命令只新增一条适用的项目事件。随后复验实际 HTTP 断连、原请求历史重放、开发分支与主分支各自的调用关系、主分支推进及历史图谱查询。

CodeGraph Linux x64 发布包 SHA-256 为 `2ba65e87a1210b706bb1e67d5e48b5fc4a1935e43dbb3fb5f31c5597840d2e58`。旧版与新版日志分别为 `8052d4eacdbd7c114160618deeff1fca6ae49209666547114995cd3c4e3fb785` 和 `8fd5308c57a68e95b2e007c48e0f7c25be55923f3e67991f46d6e0d278a1d56f`。脱敏摘要为 `c9dcda5ce2f1d6abd3ed03b5dda7bacf7da94fc297af5f50acd0a0196ad4156d`。

## 2.2 写入回执验收

2026-12-10（北京时间）。按 [持久回执和副作用合同](specs/hub-storage-contract/spec.md#requirement-durable-idempotency-and-side-effects) 核对 32 个场景。支持对账的写入使用稳定的命令坐标和输入摘要。同键异参返回冲突。读取历史回执时仍校验当前权限、租约及凭证状态。兼容入口保留无键调用语义，stdio 不自动重发无持久回执标识的写入。

| 场景 | 回执证据 |
| --- | --- |
| HTTP 提交后断连、取消后提交结果未知、stdio 同键重试 | [统一任务回执与未知提交对账](../../../docs/mantis/verification.md#统一任务回执与未知提交对账)、[stdio MCP 管理与计划写入回执](#stdio-mcp-管理与计划写入回执) |
| ScyllaDB 无多数派、已替换租约、Runner 空选择及恢复票据 | [ScyllaDB 未知提交与换代](#scylladb-未知提交对账与租约换代真库验收)、[手动 Runner 空选择](#手动-runner-空选择的原请求回执)、[恢复票据签发](#恢复票据签发回执) |
| 文件备份、清理批次、版本固定、已删除的记忆修订 | [工作区备份与清理](#工作区文件备份与清理回执)、[版本固定](#工作区文件固定回执)、[记忆写入](#记忆写入回执) |
| 仓库绑定、图谱准备与失败上报 | [仓库绑定](#仓库绑定回执)、[图谱构建](#图谱构建与失败回执) |
| 凭证撤销、主凭证轮换、项目授权、创建 Agent 或 Reviewer、Agent 停用 | [凭证撤销](#单枚-agent-凭证撤销回执)、[主凭证轮换](#主凭证兼容轮换入口)、[项目授权](#项目授权回执与跨库重放)、[创建身份](#owner-创建-agent-与-reviewer-回执)、[Agent 停用](#agent-停用回执) |
| 新建项目、未用注册码、直接入驻、单文件清单导入 | [项目和注册码](#项目创建与注册码签发回执)、[直接入驻](#直接入驻回执与跨库验收)、[单文件清单导入](#单文件清单导入回执) |
| 规则设置、委托、覆盖、草稿和字面规则 | [项目规则配置](#项目规则配置回执)、[规则委托和覆盖](#规则委托和覆盖回执)、[规则集与草稿](#规则集创建和草稿回执)、[旧式规则](#旧式规则发布和绑定回执) |
| 已提交的清单确认与冲突、Runner 配置及重启、通知入队断连与接收人变更 | [清单回写](#清单回写提交对账)、[Runner 配置](#runner-配置写入回执)、[Runner 网关错误与接写](#runner-派发网关错误对账与接写)、[通知入队](#hub-通知中继未知提交只读对账)、[接收人变更](#通知接收人切换与送达对账) |

最后补齐手动派发 CLI 的 Hub 应答对账。旧版在提交后的 HTTP 502 退出，且没有核对成功应答的任务和派发。修复后，CLI 核对原项目、执行目标、任务、尝试号和执行输入摘要。HTTP 网关错误和不完整成功应答使用原请求 ID 和输入重试，明确拒绝直接返回。真实 SQLite 双连接故障测试同时覆盖 502、错误成功应答和另一连接持有写锁。Runner 只创建一次，取回原运行和证据。

Ubuntu ECS 的 CLI 与 Hub 定向竞态通过 25 项，0 失败。日志 SHA-256 为 `e036241242c1c0798e18063ac9985bda8541f568a7ec492231a99952e6ed03c7`。真实 Runner 端到端补验见下节。

## 2.3 事务、回写与通知验收

2026-12-10（北京时间）。按 [公共对象与提交单元](design.md#52-公共对象与提交单元) 复核状态、回执、项目事件、适用审计与 outbox。适配器在各自权威提交单元内发布。Runner、工作区文件和通知发送通过持久记录及原键继续执行。

| 提交边界 | 验收证据 |
| --- | --- |
| 任务、租约、权限、知识、规则、计划和图谱 | 上一节按领域列出的历史重放及故障证据。PostgreSQL 回执约束拒绝时，任务、尝试号、项目事件和游标回滚。[任务写入失败](#postgresql-任务写入失败与回执提交) · [领单合批](#postgresql-领单回执与提交合批) |
| Runner 预留与出站、终态与送审 | 原占用与出站认领可恢复。终态提交把原任务、运行证据、送审事件和出站结算一起发布。[SQLite 派发及回传](#sqlite-runner-派发与回传适配) · [PostgreSQL 终态](#postgresql-runner-原响应与终态写锁复验) · [MongoDB 终态](#mongodb-runner-终态回传与写锁回执) · [ScyllaDB 终态](#scylladb-runner-终态回传断连对账) |
| 审核与清单回写 | 独立审核提交任务状态、审核回执、事件和待回写项。工作区只改获批项，以原确认结算；冲突仍保留待回写项。[清单回写提交对账](#清单回写提交对账) |
| 通知入队、接收人变更和发送 | 原送审事件作为通知来源，中继确认平台持久入队回执后推进游标。未确认发送保留原目标和发送键。尚未发送的任务重新核对当前接收人。[入队提交对账](#hub-通知入队数据库提交对账) · [接收人切换](#通知接收人切换与送达对账) · [MongoDB 切主](#mongodb-切主后的-hub-通知中继) · [ScyllaDB 三节点](#scylladb-三节点-hub-通知中继) |

ECS 上的 SQLite SQL 060 与 PostgreSQL 16.16 TLS 1.3 SQL 059 分别运行 `bash e2e/mantis/postgres-schema.sh --runner-notification`。真实终端 Runner 各执行一次。夹具丢弃首个已提交的 Hub 派发应答并返回 HTTP 502。CLI 取回原派发，两库各保留一个运行、一个送审事件和一条受控钉钉投递。独立审核完成后，`tasks.md` 只勾选获批项。重放保留原渠道回执。两项通过，日志 SHA-256 为 `c2e2da1b4c13eb585a5632ce9e72322c459cb4a40778018bd238dadf12b63676`。

同批 `--notification-relay` 在 SQLite 和 PostgreSQL TLS 夹具通过 12 项，0 失败。该入口中的 MongoDB 和 ScyllaDB 两项使用上表各自的真库记录。日志 SHA-256 为 `6d06b6c4d74ee1cd879729d09f1bc9e5afa9bd98490755b2398bf3402283668b`。真实企业钉钉私聊于 15:40:48 保存正式回执，接收人确认收到。原事件游标为 6，投递代次为 1。见 [真实企业钉钉送审与签收](#真实企业钉钉送审与签收)。

stdio 同键写入、回写应答丢失和 SQLite 审核及回写队列三项竞态复验通过。冻结来源后，原确认和原冲突回执仍可取回。日志 SHA-256 为 `fa50e46f4eb65815daae864af4023253688640da961523cb3c69b3204d7e85d4`。

## PostgreSQL ECS 三机容量验收

2026-12-10（北京时间）。三台独立 Ubuntu ECS 分别运行 PostgreSQL 16.16、Hub A 和 Hub B。SQL 059 启动审计通过。两个 Hub 都用低权限 `mantis_runtime`、每实例连接池上限 4、`verify-full` 直接访问数据库私网地址。数据库从两个指定私网源分别观察到 TLS 1.3 会话。应用流量通过测试机访问每台 Hub 的隔离端口。

| 轮次 | 成功写入 | 整体服务端 p95 | Hub A / B 服务端 p95 | Hub A / B 看板首屏 p95 |
| --- | ---: | ---: | ---: | ---: |
| A | 1,280 | 43.6 ms | 38.9 / 47.5 ms | 133 / 132 ms |
| B | 1,280 | 44.7 ms | 47.1 / 43.2 ms | 132 / 133 ms |

每轮使用 20 个 Agent 和 10,000 项任务。两端验证各 640 笔成功写入和三类各 320 条项目事件。Chromium 验证分页和全量搜索。校验器从逐笔服务端样本重算 p95，另按证据检查三个独立主机和两路数据库 TLS。三机报告通过 `--postgres-three-hosts`，双机配置拒绝该报告。

Hub SHA-256 为 `bd9adeddf8f24ee657a584b17e59833990634321ac2ffb3d5bda7136e7a129aa`。报告 A 和 B 的摘要分别为 `cbf9160991079221fd263d334fd3dddff71d5b748a2ab9dce8fbaff023aec935` 和 `b7e066801bcbd0e04e622bfbbec6657c601c35f9d8a43042ccd2ed58a646cc57`。

## MongoDB ECS 三机验收

2026-12-10（北京时间）。三个独立 Ubuntu ECS 各运行一个 MongoDB 8.0.32 数据成员。副本集 BSON 030。节点使用私网直连和 X.509，Hub 使用 SCRAM 和 TLS 校验。两个 Hub 进程位于发起端。SSH 仅用于控制远端成员。认证和编排入口使用 `mongodb-auth-quorum-private-3-hosts` 校验。

- 强制终止首主，另一主机当选。隔离第三成员后，原 Hub 返回 HTTP 503 `STORAGE_UNAVAILABLE`。多数派恢复后，两台原 Hub 恢复读取。三个数据成员在原请求重试前均无该写入，重试后各有一条项目、回执和创建事件。两次独立真库合同均为 7 通过、0 失败、0 跳过。
- 20 个 Agent 对 10,000 项任务完成 1,280 笔混合写入。整体服务端 p95 为 87.4 ms，Hub A 和 B 分别为 90.0 和 86.4 ms。两个万任务看板首屏为 200 和 187 ms，分页和全量搜索通过。三成员均为默认 100 ms 日志周期，多数派日志确认开启。独立验证器从原始样本复算并确认门槛。
- 同一私网拓扑用 PostgreSQL 16.16 TLS SQL 059 运行 MongoDB → PostgreSQL → MongoDB 往返。核对冻结、唯一封存、独占接写、旧库写入保护和原生恢复副本。回迁核对 49 个受管理集合和 126 条历史回执。可写目标重放原 PostgreSQL 的 20 份应答并拒绝 21 次异参重放，已失效租约保持失效。包括 OpenSpec、Runner、权限、规则、记忆与分支图谱。

容量报告 SHA-256 为 `6de3cf63f5872326e102d6287f6e8515679c2e75d35008835d6ecf753e8e34f9`。迁移轮的合同报告为 `8c361e6df242d416497402c0608cda3ddb76bdc35e6af6e1b635ec136d5eff55`，原日志为 `38c0b7cbb2b4775c8a63c55bbadfd33c1aa152ae53cf43d52d5286be89499060`。迁移轮 Hub 为 `bd9adeddf8f24ee657a584b17e59833990634321ac2ffb3d5bda7136e7a129aa`。

## ScyllaDB ECS 三机验收

2026-12-10（北京时间）。三个独立 Ubuntu ECS 各运行一个 ScyllaDB 2025.1.17 节点。三个机架，同数据中心，TLS/RF3 和 CQL 004。每节点 2 分片、4096 MiB，每租户保留 256 个节点桶。两个 Hub 进程从同一验收主机走私网 CQL，收集三个节点的协调器指标。验收入口通过三路 SSH 确认独立 Linux 启动标识、私网接口、机架和节点状态。

| 轮次 | 持久确认并可重放 | 整体服务端 p95 | Hub A / B 服务端 p95 | 协调器 CAS 写 |
| --- | ---: | ---: | ---: | ---: |
| A | 80/80 | 72.52 ms | 72.52 / 72.07 ms | 1,016 |
| B | 80/80 | 80.92 ms | 81.07 / 69.96 ms | 1,026 |

每轮各有 20 个 Agent，每个 Hub 承担 40 笔。七项双 Hub 存储合同均通过，无失败或跳过。验证器从逐笔写入样本复算 100 ms 服务端门槛。另一次实际停止两个成员并恢复，节点数依次为 3、2、1、3。两成员时可写。一个成员时请求于 3 ms 返回 `503 STORAGE_UNAVAILABLE`，恢复前未创建任务。三成员恢复后，各原有请求可核对，事件单次提交。

同配置的原生 CQL 复验完成 62 项，0 失败、0 跳过。单进程双会话的原生热点样本全部确认和持久化 80 笔，p95 为 47.61 ms，记录 8 次提交头 CAS、零冲突和 888 次树节点插入尝试。回收预览识别 513 个可达节点与 903 个候选，截止水位为 `2026-12-10T08:34:39.695Z`。独立事件分块回收在水位 `2026-12-10T08:38:58.224Z` 保留 57 个可达节点，回收 42 个，待回收为零。万任务浏览器功能和首屏门槛已有 [独立 Chromium 记录](#scylladb-看板节点并行校验)。

容量报告 A、B 和故障报告的 SHA-256 分别为 `01e60b0f9889f8ddae4b3131b2479a6516db15a0720987474e3732b8ea202388`、`df5642905db284d8ba5554ca629360d9fa55dfcd44925f7081be29a699d4ed82` 和 `df61b3bed9a35d42f8bc0f79a778062d14be7eff360c8b338945df8f10be752d`。原生测试日志为 `52b0fe709f4bd0e8c50e44fae6238aaf7c1792a8c746ad205e0b7416aca22909`。

## 8.6 发布验收证据汇总

2026-12-10（北京时间）。候选源码 `ab59eb09416d01b8a430f3ec0933d80a82a7af42`。四个数据库后端的运行时源码与已验收的 `96c78984` 相同。候选更新了实际三机的测试入口、报告校验器和支持清单。

| 验收范围 | 证据 |
| --- | --- |
| 真实 MCP 客户端 | 候选二进制在 Codex 0.170.0、Claude Code 2.1.308、Cursor 2026.12.04 各运行 HTTP 和 stdio，六组通过。复验项目隔离、只读权限和工具发现。Cursor 两组都通过真实对话工具调用。当前报告 SHA-256 为 `9d30e85a1d60fa96718b1e3c617116979c1580b9e43445a98f15352a6b1b43e0`。 [三种客户端签收](#三种-mcp-客户端验收签收) |
| 同构建双机与租约 | 两台独立 Apple Silicon Mac 使用当前候选构建。两个 stdio Agent 并行领取不同任务。第一台断开后，第二台在 20.229 秒接手。旧租约返回 409 `LEASE_LOST`。Owner 审核通过修订 2，`tasks.md` 仅勾选 1.1。二进制 SHA-256 为 `80ffdc00e3e2d3b8fdbeac4c061a70bf2a9780112c8d173c9ce0e856b1dc48a5`，双机报告为 `cd265f78d4b1d54acb3ffe7b58bb0d2bdafa3c066c7bf2f017cc14b1d89740ac`。1:120 租约复验在 15.142 秒回收，60.115 秒内自动续租 12 次。缩时日志 SHA-256 为 `8a03e771cfa67ef0398dcc3811ae7e6598db46edf4b2930a1a5f28f8ede0069c`。 |
| 执行链路 | 真实 Runner 完成原派发、单次执行、送审、独立审核和清单回写。已验证企业钉钉的真实签收与原渠道回执。 [真实 Runner 复验](#真实-runner-送审通知和清单回写复验) · [企业钉钉签收](#真实企业钉钉送审与签收) · [事务验收](#23-事务回写与通知验收) |
| 四库 | SQLite 060、PostgreSQL 059、MongoDB BSON 030、ScyllaDB CQL 004。按候选支持拓扑核对合同、容量、迁移和恢复。候选的托管运行 `48507041012` 四库六份报告已按提交与运行号复核，共 42 项通过，0 失败、0 跳过。 [托管记录](https://github.com/bingocatlion/agent-task/actions/runs/48507041012) · [PostgreSQL 三机](#postgresql-ecs-三机容量验收) · [MongoDB 三机](#mongodb-ecs-三机验收) · [ScyllaDB 三机](#scylladb-ecs-三机验收) |
| 安装与迁移 | 独立 Linux Hub 已验收 SQLite 009→060、PostgreSQL 058→059、分权备份及恢复。候选的 Windows NSIS 安装回执按提交与运行号校验。候选的 macOS 自签名 DMG 经只读挂载及复制后实际运行，完成首次启动、迁移和 WebView 验收。 [Linux 安装](#postgresql-独立安装包与网桥容量复验) · [Windows 安装](https://github.com/bingocatlion/agent-task/actions/runs/48507041004) · [当前 macOS 自签名安装包](#当前-macos-自签名安装包) |

数据库支持清单已更新。三台 ECS 的容量和故障报告已保存。候选的 Runner 送审通知与清单回写步骤在托管平台通过，并从发布回归链接复核。 [候选真实 Runner 作业](https://github.com/bingocatlion/agent-task/actions/runs/48507041012/job/149015458257)

候选的 `platform` 23 个作业全部通过，`validate`、`e2e` 和 `Mantis Windows installation` 也完成。同一报告目录中的证据核对了提交、运行号、数据库实际版本、拓扑及安装回执。按本地自签名交付范围签收 8.6。 [平台](https://github.com/bingocatlion/agent-task/actions/runs/48507041012) · [端到端](https://github.com/bingocatlion/agent-task/actions/runs/48507041045) · [严格校验](https://github.com/bingocatlion/agent-task/actions/runs/48507041202)

### 当前 macOS 自签名安装包

使用候选 `ab59eb09` 和 `make mantis-package-desktop MANTIS_TAURI_FLAGS='--bundles app'` 构建 arm64 Tauri Release。按本次交付约定，应用和 Hub sidecar 使用本机 ad hoc 签名，用只读 DMG 提供本地安装。公开分发所需的 Developer ID 签名和 Apple 公证留在公开发行流程。

`desktop-package.py` 从只读映像复制应用至隔离目录，卸载映像后实际启动。空库首启至 SQL 060，旧库从 SQL 009 升至 060，保留原九条账本。凭证迁入 Keychain，重启保留账本和原数据，原生 WebView 选中迁移项目。篡改账本后，随包工具拒绝继续。

DMG SHA-256 为 `8cfa99bf2f112f93e1a5db5dec76a1494d90da455427db5c97cf0a977f0f6478`，内含 Hub SHA-256 为 `79a1a548924d67458cff244e217eefdd7c531a8b29632a5c321d28b783aeadc5`。已复核 DMG 校验和及应用签名完整性。
