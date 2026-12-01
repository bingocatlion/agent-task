# LoopForge platform

Preserve the platform architecture; keep deployment-specific adapters isolated. Detailed source synchronization records are maintained locally and are not required for community changes. The original local workflow runtime lives in `local/`; follow `local/AGENTS.md` there. Never copy private deployment files, credentials, staff data, or internal infrastructure into this repository.

# AGENTS.md

本文件面向所有在仓库内工作的 AI agent 与人类贡献者，约定 repo 层与 handler 层的结构规则。
新增代码必须遵守；发现历史偏差时先归位再继续。

## repo 层（internal/repo）

每个领域一个 Repo，文件与方法一一归属：

| 领域 Repo | 拥有 |
|---|---|
| `CatalogRepo` | agents/rules/skills/MCP servers/executors/sandboxes（docker 内嵌 Dockerfile，native 只有环境变量）/workflows/repositories/sync config/schedule jobs/definition revisions/generic templates |
| `ProjectsRepo` | projects、project members |
| `IssuesRepo` | issues、issue comments |
| `TasksRepo` | tasks（跨实例幂等记录） |
| `UsersRepo` | users、credentials（含平台共享 CodeBuddy Key）、platform admins |
| `TokensRepo` | API tokens |
| `AssistantRepo` | Studio 助手会话、定时 prompts |
| `RunsRepo` | runs 及其子资源、run leases、workflow metrics、run evals |
| `RunnersRepo` | CLI runner 注册表、runner tasks/events |
| `DeliveryRepo` | MR delivery 状态与锁 |
| `AnalyticsRepo` | 只读运营分析视图 |
| `PreviewsRepo` | run previews |
| `EngineInstancesRepo` | engine instances |
| `EvolutionRepo` | 资产进化：evo policies/findings/proposals/replays/signals/samples、asset versions、run asset pins |

规则：

1. **禁止在 `Store` 上新增领域方法。** `Store`（repo.go）只做两件事：
   - 组合各领域 Repo（匿名嵌入）与连接生命周期（`Open`/`Close`）；
   - 必须跨领域合并的视图（现已全部降级进领域 Repo，如
     `CatalogRepo.Workflow`/`Workflows` 合并 generic_templates）。
   - 合并视图的行为契约：`CatalogRepo.Workflows` 先按 `UpdatedAt` 排序
     workflows 表行，generic 模板恒追加在尾部（不得混入排序）；
     `Workflow(id)` generic 模板优先于同 ID 物理行；写路径
     （`PutWorkflow`/`DeleteWorkflow`）经 `storedWorkflow` 只看物理表。
2. 新实体先找所属领域 Repo；确实没有就新建一个 `XxxRepo`，并在 `newStore`
   中装配。领域间协作用 `newStore` 里的显式指针注入（如 `RunsRepo` 持有
   `issues`/`catalog`），不允许循环依赖。
3. 领域 Repo 的共享依赖只有 gorm 句柄（`deps`），不要往 `deps` 加别的。
4. 写一个文件挂多个领域 receiver 是坏味道；同一领域的方法可分布在多个文件
   （如 `runs.go`/`run_evals.go` 都属 `RunsRepo`），但文件不得为其他领域定义方法。

## 迁移与 seed（migrations/）

1. **代码不做迁移、不做 seed。** `repo.Open()` 只负责连接和 gorm
   AutoMigrate 的增量 DDL（补缺失的表/列/索引）。基线 schema、数据迁移
   （改数据、删行、删列）和 seed 数据一律写成 `migrations/` 下的 SQL
   脚本。官方 Compose 安装与升级按部署文档执行指定的 SQL。迁移 041 由
   `./start.sh pull` 在确认目标镜像兼容且数据库仍有旧资产表后、启动新版前执行。
   其余需要运维处理的迁移按发布说明手动执行。
2. 每个分支自带自己的迁移脚本，不做任何自动化生成（没有 seedgen 之类的
   工具）。脚本命名 `NNN_描述.sql`，按序号递增。
3. 禁止新增 `ensureXxx`/`migrateXxx`/`seedXxx` 之类的启动自愈逻辑写入
   生产路径。测试专用的默认数据只存在于 `internal/repo/opentest.go`
   （`OpenTest`，仅测试调用，生产代码不得引用）。

## handler 层（internal/httpapi）

1. 每个领域一个 handler struct（`authHandlers`、`usersHandlers`、
   `catalogHandlers`、`issuesHandlers`、`tasksHandlers`、`runsHandlers`、
   `previewsHandlers`、`streamHandlers`、`runnersHandlers`、
   `scheduleHandlers`、`tokenHandlers`、`syncHandlers`、
   `assistantHandlers`、`mcpHandlers`、
   `marketHandlers`、`evolutionHandlers`…），在 `server.go` 的 `Server` 中以指针装配。
2. **新领域必须新建自己的 handler struct**，不要把方法挂到现有领域 handler
   或 `Server` 上。
3. 同一领域的多个文件允许（`run_eval.go`/`run_workspace.go` 属
   `runsHandlers`），但一个文件不得为别的领域 handler 定义方法。
   纯共享的包级 helper（无 receiver）可以放独立 helper 文件。
4. `Server` 只保留服务级端点与入口装配（`health`、`capabilities`、
   `openAPI`、`bootstrap`、`observabilitySpec`、`otel` 等）。
5. 跨领域协作走显式注入（如 `issuesHandlers` 持有 `tasks`/`stream`），
   与 repo 层同构。

## 前端设计参考（chatbot/、web/）

1. 前端改动先读根目录 `design.md`，沿用其中的布局、图标、动效与交付约定。
2. 视觉结构与布局参考 Grasp（MIT，许可见 `chatbot/src/assets/provider-logos/LICENSE.grasp`）。
3. 图标、动效与组件设计语言参考 Harness UI（MIT，许可见 `web/app/harness-ui-LICENSE.txt`）。
4. 引入上游素材或代码时保留 MIT 许可与来源说明，许可文件位置见
   `design.md`「设计参考」。

## 历史整改记录

- 2026-09：`platform_admin.go` 全部并入 `UsersRepo`；`generic_store.go`
  模板 CRUD 并入 `CatalogRepo`；`run_preview.go` 拆出 `previewsHandlers`
  （runner 侧上传端点归还 `runners.go`）；`agent_tool_native.go` 的领域
  方法归还 `assistant.go`/`clarify_mcp.go`，只留包级 helper；
  `Workflow`/`Workflows` 合并视图降级进 `CatalogRepo`（写路径经
  `storedWorkflow` 只看物理表）；删除全部代码内 seed/数据迁移
  （`seed`/`ensureGenericDockerDefaults`/`ensurePlatformAdmins`/
  `migrateLegacyProjectTapd`），`Open` 只留连接 + gorm AutoMigrate，
  `migrations/` 清空为手动 SQL 脚本目录，测试默认数据移入
  `internal/repo/opentest.go`。


 
## Verification (强制)
- 完成任何代码变更后，必须先运行验证命令并展示完整输出。
- 验证失败时，禁止声称完成，禁止提交代码。
#### TypeScript / Node.js / JavaScript
- 测试：`pnpm test` 或 `npm test` 或 `yarn test`
- 类型检查：`pnpm tsc --noEmit` 或 `npx tsc --noEmit`
- Lint：`pnpm lint` 或 `eslint .` / `biome check .`
- 格式检查：`pnpm format:check` 或 `prettier --check .`

#### Rust
- 测试：`cargo test`
- 编译检查：`cargo check` 或 `cargo build`
- Lint：`cargo clippy -- -D warnings`
- 格式检查：`cargo fmt --check`

#### Swift
- 测试：`swift test`
- 编译：`swift build`
- Lint：`swiftlint lint`
- 格式：`swift format --lint .`

#### Kotlin / Android
- 测试：`./gradlew test`
- 编译：`./gradlew compileDebugKotlin` 或 `./gradlew assembleDebug`
- Lint：`./gradlew ktlintCheck` 或 `./gradlew detekt`
- 格式：`./gradlew ktlintFormat`（检查时用 check 版本）

#### C# / .NET
- 测试：`dotnet test`
- 编译：`dotnet build --no-restore`
- 格式检查：`dotnet format --verify-no-changes`
- 分析：`dotnet build /p:TreatWarningsAsErrors=true`（可选）

#### Go
- 测试：`go test ./...`
- 编译：`go build ./...`
- Lint：`golangci-lint run`
- 格式：`gofmt -l .` 或 `goimports -l .`

#### Python
- 测试：`pytest` 或 `python -m pytest`
- 类型检查：`mypy .` 或 `pyright`
- Lint：`ruff check .`
- 格式检查：`ruff format --check .`

#### 其他通用要求
- UI / 前端变更：必须实际启动应用并验证行为（截图或日志），不能只靠编译通过。
- 多语言 monorepo：只验证本次改动涉及的语言/模块。
- 验证命令失败时，必须继续修复直到全部通过。
- UI 相关变更必须实际在浏览器中验证，并截图对比。
- 没有新鲜验证证据，不得说“done”或发起 commit/PR。


# 开发模式
必须阅读 ./AI-TDD.md
InMemory 只是开发环境本地使用 是开发者用于本地开发调试的时候使用的 不用严格实现这个模式下数据库读写 主要是用于快速构建开发环境 进行本地功能测试开发的作用。
开发时请批量完成任务后再统一构建、测试与修复，禁止每个细碎任务都单独构建测试。集中完成 → 集中测试 → 集中修复，以降低时间成本、提升研发效率。

# 工具思维  
    1. 编程不是一开始就编写代码，而是通过设计文档分析结果，编写对应的工具模块，以及哪些代码是可以通过工具批量生成的，而不是编写。
    2. 要发现规律，建立规则，使用规则来编写符合规则工具，通过工具生成代码，这样让手动编程的量降低，可以减少出错。
    3. 用工具来生成工具，创造工具，这个本质上可以减少很多没必要的代码编写以及出错概率。
    4. 比如协议自动化工具：可以通过Protobuffer协议来生成自动序列化编码解码代码，也可以通过协议定义规则生成 grpc的请求处理模块代码等。每增加一个请求就可以生成一个新的请求处理代码脚手架等。
# 日志输出 必读
AI 日志约束规范（开发标准）

一、总体原则

1. 可观测性：日志必须能支撑线上问题的快速定位与排查。
2. 安全性：严禁在日志中明文输出敏感信息，防止信息泄露。
3. 准确性：日志级别必须与问题严重程度严格匹配，禁止"全用Error"或"全用Info"。
4. 完整性：关键链路的入口与出口必须有迹可循，形成闭环。

二、日志级别定义与使用约束

级别 定义 使用场景 约束要求

DEBUG 调试排错日志 关键核心业务链路上的函数输入输出 必须输出完整的入参和出参，包含方法名、参数列表、返回值、执行耗时

INFO 业务流水日志 正常业务流程的关键节点记录 涉及手机号、密码、token等敏感字段必须脱敏后输出

WARN 警告日志 客户端输入错误、非服务器原因导致的异常 不得因该级别日志阻断服务器启动或影响其他业务功能

ERROR 错误日志 服务器内部错误、数据库异常、导致功能不可用的严重故障 必须包含完整的异常堆栈信息，此类问题为必须解决的P级故障

三、各别级详细约束

3.1 DEBUG —— 调试排错日志

适用场景：
• 核心业务链路上的所有关键函数/方法

• 对外接口的请求与响应

• 复杂业务逻辑的中间状态

强制要求：

✅ 必须记录：
   - 完整的方法入参（对象需序列化，避免仅打印引用地址）
   - 完整的返回结果
   - 方法执行耗时（ms）
   - 调用者的关键标识（如 userId、traceId）

❌ 禁止行为：
   - 仅打印"进入方法XXX"而无实际参数
   - 打印过长且无意义的全量大对象（应提取关键字段）


示例：
// ✅ 正确写法
log.debug("[OrderService.createOrder] IN - userId={}, productId={}, quantity={}", 
          userId, productId, quantity);
// ... 业务逻辑 ...
log.debug("[OrderService.createOrder] OUT - orderId={}, costTime={}ms", 
          orderId, System.currentTimeMillis() - startTime);


3.2 INFO —— 业务流水日志

适用场景：
• 核心业务流程的关键状态变更

• 服务启动/关闭、配置加载完成

• 定时任务触发与完成

强制要求：

✅ 必须做到：
   - 手机号脱敏：138****1234
   - 密码/Token：****** 或直接不打印
   - 身份证号：前6位 + **** + 后4位
   - 银行卡号：前6位 + **** + 后4位

❌ 禁止行为：
   - 明文打印密码、密钥、sessionToken
   - 在循环体内大量打印Info日志（影响性能）


脱敏规则速查：

字段类型 脱敏规则 示例

手机号 保留前3后4 1381234

密码 全部替换为

Token/SessionKey 保留前4后4 abcdefgh

身份证号 保留前6后4 4401011234

邮箱 保留首字符和域名 z*@example.com

3.3 WARN —— 警告日志

适用场景：
• 客户端参数校验失败（如必填参数为空、格式不正确）

• 客户端请求的资源不存在（404类业务场景）

• 非核心功能降级或超时但不影响主流程

• 重试次数达到阈值但暂未失败

强制要求：

✅ 必须做到：
   - 明确标注是"客户端输入错误"
   - 记录原始输入参数（脱敏后）以便排查
   - 说明具体的校验失败原因

❌ 禁止行为：
   - 因Warn日志导致服务器启动中断
   - 将服务器自身Bug归类为Warn
   - 在Warn中打印完整异常堆栈（应使用Error级别）


示例：
// ✅ 正确写法
log.warn("[UserController.login] 登录失败 - 客户端输入错误: 手机号格式非法, input={}", 
         maskedPhone);

// ❌ 错误写法（这是服务器问题，不该用Warn）
log.warn("[DBService] 数据库连接池耗尽", e);  // 应该用 ERROR


3.4 ERROR —— 错误日志

适用场景：
• 服务器内部异常（NullPointerException、OOM等）

• 数据库连接失败、SQL执行异常

• 核心功能不可用、服务降级触发

• 消息队列消费失败且无法重试恢复

• 第三方服务调用失败导致业务中断

强制要求：

✅ 必须做到：
   - 打印完整的异常堆栈（e.printStackTrace() 或 log.error("msg", e)）
   - 记录上下文关键参数（脱敏后）
   - 明确标注影响范围（如"导致订单创建功能不可用"）

❌ 禁止行为：
   - 吞掉异常只打一行文字（log.error("error"); 无堆栈）
   - 将ERROR用于普通业务分支（如"用户余额不足"——这是Warn）
   - 在ERROR日志中重复打印已在上游记录的异常


示例：
// ✅ 正确写法
log.error("[OrderService.createOrder] 订单创建失败 - 数据库连接异常, userId={}, productId={}", 
          userId, productId, dbException);

// ❌ 错误写法
log.error("createOrder failed");  // 缺少堆栈和上下文


四、通用约束（适用于所有级别）

4.1 日志格式规范

建议统一采用 JSON 格式或结构化格式，便于日志采集与分析：

[{timestamp}] [{level}] [{traceId}] [{thread}] [{className}.{methodName}] - {message}


4.2 TraceId 全链路追踪

• 每个请求必须生成唯一的 traceId

• 同一请求链路中的所有日志必须携带相同的 traceId

• traceId 应通过 MDC（Mapped Diagnostic Context）机制自动注入

4.3 禁止事项汇总

禁止项 说明

在日志中拼接字符串而非使用占位符 log.info("user=" + user) 会产生不必要的字符串拼接开销

在循环中打印日志 严重影响性能

打印二进制数据或大文本全文 应截取关键片段

日志中包含系统路径或源码绝对路径 存在信息泄露风险

使用 System.out.println 必须使用统一日志框架

五、快速判断决策树


这个日志要记录什么？
│
├── 我要看方法进出参数和执行过程？
│   └── → DEBUG（确保完整入参出参）
│
├── 这是正常业务流水？
│   └── → INFO（敏感字段脱敏）
│
├── 这是客户端搞错了（参数不对、资源不存在）？
│   └── → WARN（不阻断服务）
│
└── 这是服务器自己挂了（DB挂了、代码抛异常）？
    └── → ERROR（带完整堆栈，必须解决）
    
# 自审查机制
  1. 编写代码之前审查设计文档和需求文档是否正确，是否有冲突，是否存在不明确的地方，存在则需要提出问题进行修正。
  2. 在现有项目中进行修改或者重构，必须要仔细阅读整个项目代码库的codegraph代码知识图谱，并且形成技术架构文档，用于快速指导后续的开发和重构工作。
  3. 编写工作完成后，需要审查当前编写的函数或者模块是否符合需求和设计文档，是否是可扩展的，是否回导致其他模块系统出错，依赖关系是否单向依赖，是否符合分层设计概念。
  4. 检查所有的业务功能实现都要必须支持 Scylladb和Mongodb两个后端数据库，必须要通过两个数据库的验收测试，本地Docker容器启动Scylladb和Mongodb都是用单节点进行开发验收，不构建集群多节点。
     ⭐ **InMemory 是第三档,但它不是平等的 provider**(2026-09-22 所有者裁定):
     > 「InMemory 只是开发环境本地使用,让开发者可以快速构建开发环境的,
     >   这块不用真实实现,只要返回模拟数据即可,开发者自己可以去增加数据。」

     ⇒ **双库验收指的是 ScyllaDB 与 MongoDB**;InMemory 的目标是
     「开发者本地起得来、看得见东西、能自己加数据」。
     ⛔ **不要为 InMemory 建 CAS / 原子写 / 版本冲突 这类忠实的持久化语义**,
     也不要为它写成套的契约判据 —— 那是超出需要的投入。
     ⚠️ **但验收命令不许因此变成恒绿**:契约判据若只落在活库上,
     无容器的机器上会**全 Skipped 而 exit 0**(本仓「验收命令本身不可用」那一族,
     实测 109 条里 52 条查不出东西)。⇒ 要么留一条**形状级**的 InMemory 判据,
     要么给 filter-gate 加**反空转**(非 Skipped 条数 ≥ N),
     并**用一发变异证明它在「全 Skip」时真的会红**。
     📌 立此条的由来:§1164 把 InMemory 做成了忠实实现并给了两条理由,
     第一条(读侧活着⇒写侧不能抛)被本裁定推翻,第二条(恒绿验收命令)仍然成立。
     已合入的那份实现保留不动、后续不再扩展,**不作为范本**。

  5. 在使用Reids集群的时候Key的设计 在使用计算hash tag的模式{key必须是大基数不能是固定的字符串}。
   6.  并行多个Agent开发任务，必须使用worktree模式，不同的分支完成合并开发 需要合并到回main分支，合并完成删除开发分支。
   7.  临时空间tmp的使用规则，任务在临时空间使用编译输出，验证的内容，为了节约空间，必须要要在验证和任务正确退出后删除临时空间的数据，但是不是纯粹了节约空间牺牲正确性，必须要在正确的前提下才删除临时空间内容
   8.  不能进行任何推测 必须要代码实证结果，通过codegraph查看代码找到证据，而不是推测问题，任何问题都必须要找打对应的代码证据，不能靠推测判断问题。
   9.  为了数据库安全 所有的消息都存储EncryptedData中静态加密的，不要以为消息是空的。
   10. 不要为了解决问题而不顾全局设计，这样会存在解决一个问题又引入新的更大问题。
   11. 消除硬编码 都改用常量编写需要硬编码的内容，引用常量，并且常量都需要给出详细注释表明作用。

# 编码设计约束
  1. 低耦合、高内聚
  ✅ 正确且重要​
  低耦合：模块/类之间依赖尽量少、尽量抽象，一个模块改动不影响太多其他模块。
  高内聚：一个类/模块只负责一类明确职责，内部元素紧密相关。
  这是经典软件设计原则，几乎所有项目都适用，尤其是中大型系统。
  2. 高扇入、低扇出
  ⚠️ 方向对，但需结合场景理解​
  高扇入：被多个模块调用，说明该模块通用性强，是好的复用点。
  低扇出：一个模块直接调用的其他模块数量少，减少复杂度。
  但不是绝对要求：
  有时为了性能或业务清晰，会适当提高扇出（例如一个 Service 调用多个 DAO 或工具类），只要不失控即可。
  扇入太高也可能意味着该类承担了太多职责（违反单一职责原则），反而变成“上帝类”。
  👉 更准确的表述可以是：在满足单一职责的前提下，尽量追求高扇入、控制扇出。

  3. 面向对象二十三种设计模式
  ✅ 合理应用是对的​
  GoF 23 种设计模式是解决特定场景问题的成熟套路，比如：
  创建型：单例、工厂、建造者、原型
  结构型：适配器、装饰器、代理、外观、桥接、组合、享元
  行为型：策略、观察者、责任链、命令、模板方法、状态、访问者、中介者、备忘录、迭代器、解释器
  但不是“全都要用”，而是：
  先遵循设计原则（开闭、里氏替换、依赖倒置、接口隔离、单一职责等），
  当发现代码出现重复、难以扩展、耦合过高等问题时，再考虑用合适的设计模式去优化。

# 编码安全规范
  在 CODESAFE.md 中 按照需求读取。
  
# 代码规范 
    1. 深入理解项目代码，拥有足够的知识，才去修改和重构,编写代码。
    2. 要减少每个模块的代码量，每个函数的代码尽可能的不超过500行。单个文件代码量不超过5000行。
    3. 实现编码要考虑函数代码重用,系统化，模块化，要考虑性能与质量，可维护性。
    4. 编码单元测试代码，要覆盖所有的函数，编写足够多的覆盖用例和所有的边界情况。
    5. 每个函数都必须要有注释和满足docs的标准。
    6. 模块研发完成需要把模块与系统的API加入当前工程API文档以及编写example例子。
    7. 要尽可能满足模块系统设计的单一职责原则。
    8. 系统设计过程中，要充分使用抽象，分层的设计理念，简化架构设计，不需要过度复杂的设计。
    9. 对于需求和任务都需要拆分成多个阶段，每个阶段又需要拆分成多个任务，保证每个阶段的产出结果都是稳定，正确，可交付的结果。
    10. 为核心的函数调用都需要增加Debug日志，对输入输出都要打印日志，为了排错。
    11.根据需求增加脱敏的info日志输出，监控排查业务功能模块是否正确运行。
    12.编写和实现类和模块，要杜绝循环依赖，需要使用分层设计以及单向依赖的让整个项目结构清晰简单。

# 经验借鉴
 编码前 按需查看 ./docs/BugFixIndex.md中的bug是否重复，防止重复出现bug
 根据需要阅读Codegraph输出的代码知识图谱 了解项目信息和细节。

 