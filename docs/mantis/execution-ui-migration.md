# Mantis 执行平台 MUI 迁移计划

前端迁移与验收 · 2026 年 12 月 1 日

**目标是将执行平台界面统一迁移到 React、TypeScript 和 Material UI。** Mantis Hub 的 MUI 管理台作为共享主题和通用组件的起点。执行引擎、Worker 和 Runner 沿用 Go，MUI 页面沿用经验证的 HTTP、事件流和认证契约。

## 现在的界面

| 源码 | 现有内容 | 迁移方式 |
| --- | --- | --- |
| `mantis/web/` | 已使用 MUI 的 Hub 看板、任务、审核与本地管理 | 提取共用主题、状态标签、表单和页面状态 |
| `web/index.html`、`web/app/` | 上游原生管理界面，包括项目、需求、运行、审批、LOOP、Runner、平台管理 | 按页面清单替换为 React + MUI，保持权限、路由和业务操作 |
| `chatbot/src/` | React 聊天、工具事件、工作区、产物、审批与 LOOP 编辑器等 | 保留运行状态和协议逻辑，迁移到统一 MUI 容器和操作组件 |
| `web/embed.go` | 现有静态资源装配和热切换涉及的入口 | 保留已发布深链、登录回调和静态资源兼容。在对应页面验收后按路由切换 |

[Material UI](https://github.com/mui/material-ui) · [Go 产品与技术架构](architecture.md) · [OpenSpec MVP](../../openspec/changes/complete-mantis-go-mvp/tasks.md)

## 共用界面与执行主路径

Hub 与执行平台使用同一个 MUI 主题、顶部产品导航和加载反馈，执行页面复用统一的表格与表单样式。共用导航支持中文和英文，外观支持浅色、深色和跟随系统。浏览器同源页面读取既有主题和语言偏好。顶栏外观支持各自的浅色和深色预设、即时预览和恢复默认，默认使用 Mantis 绿。可查看 [皮肤 OpenSpec](../../openspec/changes/add-mantis-appearance-skins/tasks.md)。Hub 的派发回执携带原运行及执行项目，点击运行进入执行平台。执行平台以原有 Cookie 校验用户，Hub 凭证留在 Hub。

默认提供 `/execution/` 路由，在旧界面顶栏显示入口。可按已验收的批次切换旧书签的默认目的地。每个新页面提供带项目范围的旧版链接。配置 `MANTIS_HUB_WEB_URL` 可从执行平台顶部返回单独部署的 Hub。

| 页面 | MUI 路由 | 旧版兼容路径 | 动作与权限 |
| --- | --- | --- | --- |
| 项目列表和详情 | `/execution/#/projects`、`/execution/#/projects/{id}` | `/#/projects`、`/#/projects/{id}` | 搜索、项目详情、新建、编辑、查看成员；负责人及平台管理员可替换成员并带原版本令牌 |
| 需求 | `/execution/#/issues`、`/execution/#/issues/{id}` | `/#/issues`、`/?issueId={id}#/issues` | 项目、状态、优先级筛选和搜索；写权限人员可新建、编辑、按规则关闭、重开、删除或派发 |
| 运行 | `/execution/#/runs`、`/execution/#/runs/{id}` | `/#/runs`、`/#/runs/{id}` | 查询、发起、指定 Runner、节点时间线、运行控制。日志和遥测独立按序号续读；产物支持安全文本预览与原文件下载 |
| 执行审批 | `/execution/#/approvals`、`/execution/#/approvals/{id}` | `/#/approvals`、`/#/runs/{id}` | 查询待处理关卡，按节点尝试版本批准或打回。项目只读人员可以查看，写入由平台授权 |
| LOOP 列表与设计 | `/execution/#/workflows`、`/execution/#/workflows/{id}` | `/#/sops`、`/#/flow/{id}` | 按项目浏览与复制模板、编辑节点和连线、保存草稿、发布、查看历史和恢复。写入沿用项目授权与定义修订。 |
| 聊天工作台 | `/chatbot/`、`/chatbot/?session={id}` | `/#/collaboration/{id}`、`/#/assistant` | 同一个聊天应用承载独立页面与嵌入入口，继续使用原会话、消息流、权限、审批和产物接口。 |

页面可加 `?project={id}` 于哈希路由后，项目范围可随导航保留。需要修改项目高级配置、关联仓库、需求澄清、外部需求同步或执行工作区时，从同一个对象打开旧版路径。

| 后续页面与服务入口 | 当前兼容入口 | 按原有功能开关和授权处理 |
| --- | --- | --- |
| AI 编排助手 | `/chatbot/?surface=sop-designer` | 新旧画布均可嵌入。MUI 画布仅将用户确认的建议应用到本地草稿，再由用户保存与发布。 |
| 项目高级配置、访问密钥、权限、资产 | `/#/projects/{id}/repos`、`/#/projectCredentials`、`/#/settings`、`/#/guide`、`/#/agents/{id}`、`/#/mcp`、`/#/rules`、`/#/skills`、`/#/sandboxes` | 项目管理员与平台管理员按现有授权操作，常用资产操作已接入第四批管理导航 |
| 执行机器、观测、调度和集成 | `/#/runners`、`/#/observability`、`/#/aiSchedules`、`/#/bots`、`/#/knowledge`、`/#/evolution`、`/#/platform` | 保留功能开关和角色边界，平台管理仅对授权人员开放 |
| 旧导航别名 | `#/playbooks` 指向流程模板，`#/management` 指向设置，`#/access` 指向密钥，`#/assets`、`#/dockerfiles`、`#/environments` 指向沙箱 | 原页面解释别名，迁移入口沿用当前书签规则 |
| 独立登录、工具及回调 | `/login.html`、`/vscode.html`、`/bot-bind.html`、`/bot-approve.html`、认证交换、工蜂与知识源 OAuth 回调、Runner 安装和连接端点 | 密码登录能返回受支持的执行深链。回调和 Cookie 使用同源既有服务；机器及协议端点按各自认证处理 |

## LOOP 设计与聊天工作台

LOOP 设计器沿用平台的定义、模板、修订和发布接口。MUI 提供列表、工具栏、节点检查器和历史对话框。画布保留节点坐标和连线，发布前显示循环或缺失节点。保存会带上服务器修订。未保存修改按登录账号和 LOOP 存在当前标签页，刷新可恢复。若服务端有较新修订，界面展示冲突并保留本地草稿。恢复旧修订会建立新草稿。运行后可进入运行详情和人工关卡。

聊天工作台共用 Mantis 的 ThemeProvider 和现有主题皮肤。MUI 承载导航、输入、选择控件、审批卡与产物抽屉，现有会话流负责排队、重连和历史恢复。Markdown、代码、IDE 和预览继续使用原有渲染器。AI 编排入口使用同源嵌入，角色高级配置可从角色管理打开。现有会话书签仍可打开。

## 运维与高级管理

从执行平台顶部的「管理」进入 `/execution/#/admin/runners`。项目选择会保留当前管理页面。桌面用侧栏导航，窄屏用同一组页面选项。页面沿用 Mantis 绿、浅色与深色皮肤、语言和同源登录。

| 管理页面 | 管理路由 | MUI 操作和读取范围 |
| --- | --- | --- |
| Runner | `runners` | 在线状态、运行环境与认证、个人默认机器、项目默认选择和绑定码。机器所有者可以共享、调并发上限、配置特权模式与解绑。平台管理员可以调整平台 Runner 并发和特权策略。 |
| 执行资产 | `sandboxes`、`agents`、`rules`、`skills`、`mcp` | 配置原生或 Docker 沙箱、维护 Agent 角色和修订、绑定项目规则及能力、维护 Skill 和 MCP 文件、管理项目或个人 MCP。接口检查项目写权限和引用关系。 |
| 个人设置和访问控制 | `settings`、`models`、`tokens`、`credentials`、`access`、`platform-access` | 配置对话与模型，签发及撤销 API 令牌，管理项目凭证和权限。项目凭证管理权由接口返回。普通成员只看到元数据，项目只读角色在现有凭证接口被拒绝。 |
| 协作与集成 | `bots`、`knowledge`、`collaboration`、`integrations` | 通知机器人配置、知识源列表与连接检查、协作空间创建、外部同步与授权状态。知识源使用已有 OAuth 回调和跨标签页刷新通知。 |
| 调度和观测 | `schedules`、`evolution`、`observability`、`usage` | 定时任务创建、编辑、启停与历史，进化待审提案和自动模式状态，按项目及来源读取运行量、Token 消耗和费用。 |
| 平台管理 | `platform` | 平台管理员可管理本地账号和平台对外访问地址。地址变更显示更新者和时间。 |

进阶操作可从对应管理页面打开旧界面。当前兼容入口覆盖已登录 CLI 的模型和升级、沙箱构建上下文、Agent Hooks 和交付物、资产市场及导入、Git 凭证与信任、机器人租户验证、知识源 OAuth 预设、进化策略和分析趋势。全量交互复验后再切换旧入口。登录书签与 OAuth 回调继续使用同一实例。

## 分批交付

| 批次 | 页面及操作 | 完成条件 |
| --- | --- | --- |
| A · MVP 公共入口 | MUI 主题、登录和全局导航、项目切换、统一加载和错误状态、任务页派发与运行摘要、审批和待对账入口 | MVP 第 4 组逐项签收。人在同一任务页完成发起、追踪、证据查看与 Hub 审核 |
| B · 执行主路径 | 项目、成员与需求、运行列表和详情、完整日志、产物、执行平台审批和取消/重试 | 现有深链和权限继续生效。真实 Runner 验证流式日志断线补读、审批及失败处置 |
| C · LOOP 与聊天工作台 | 工作流列表、模板、版本和编辑器。对话历史、流式工具消息、模型和执行机选择、人工审批、工作区与产物预览 | 可在 MUI 页面编辑、发布和启动工作流，完成一次含工具和产物的对话。验证刷新恢复及键盘操作 |
| D · 运维与高级页面 | Runner、沙箱、Agent 角色、规则与技能、MCP、个人/项目凭证、知识与机器人通道、调度、观测、进化、外部集成和平台管理 | 按功能开关和角色逐页对照现有能力。管理员、成员和只读人员的可见及可写能力符合授权 |
| E · 整体切换 | 默认进入 MUI，退役已替换的旧管理入口，保留必要的深链转换与独立发布回滚 | 确认所有受支持用户路由均有迁移或明确的兼容映射，完成新装、升级、回滚和 Web/Tauri 验收 |

A 批次与现有 MVP 共用工作项。后面的 OpenSpec 变更负责迁移工作，不重复将 MVP 已有功能计为新任务。每个批次通过验证后可以独立发布。

## 实现边界

- MUI 提供布局、导航、表单、按钮、弹层、菜单、列表、状态反馈和交互规则。工作流画布、代码编辑器、终端渲染和高吞吐日志保留适用的专业组件，外层操作统一使用 MUI。
- Hub 与执行平台可以分别构建。采用共享主题和通用组件，页面通过版本化 API 获取数据。优先复用 `@mantis/sdk` 及其 `sdk.hub`、`sdk.platform` 边界。
- 浏览器继续使用现有认证机制。UI 迁移前后保持 Cookie、角色、项目范围、OAuth 回调和后端鉴权。在 Tauri 中按本地 Hub 或已启用的团队连接显示相应能力。
- 运行状态、用户草稿和审批以原有服务及持久对象为准。事件流断开时按游标或序号补读，避免页面重复行动。切换 UI 不触发重复执行。

## 路由验收和发布

先以现有页面建立清单，登记路由和深链、用户动作、权限、前置开关、接口、事件和验收数据。每个批次核对新旧页面在同行为、同数据下的结果，测试加载、空状态、失败、二次确认、重复点击、权限撤销及浏览器刷新。关键页面验证浅色、深色、中英文和键盘操作。

### 默认入口映射

| 批次 | 旧书签 | MUI 目的地 | 验收动作和权限范围 |
| --- | --- | --- | --- |
| `core` | `/`、`/#/projects`、`/#/projects/{id}` | `/execution/#/projects[/{id}]` | 无锚点时进入项目列表。项目成员和只读账号可打开授权项目，负责人或平台管理员可编辑成员 |
| `core` | `/#/issues`、`/?issueId={id}#/issues`、`/#/issues/{id}` | `/execution/#/issues[/{id}]` | 保留需求或项目对象。项目写入者可编辑和派发，只读账号可检查需求 |
| `core` | `/#/runs`、`/#/runs/{id}` | `/execution/#/runs[/{id}]` | 继续查看同一运行、日志及关卡。只读账号可查看，具备项目写权限的成员可操作 |
| `workbench` | `/#/sops`、`/#/playbooks`、`/#/flow/{id}` | `/execution/#/workflows[/{id}]` | 成员编辑及发布，读者查看既有定义及版本 |
| `admin` | `runners`、`sandboxes`、`assets`、`environments`、`dockerfiles`、`agents`、`rules`、`skills`、`mcp` | `/execution/#/admin/{page}`，沙箱别名统一到 `sandboxes` | 所有人按角色与资产归属访问。Runner 更新、资产完整设置和技能市场从页面兼容入口打开 |
| `admin` | `settings`、`management`、`projectCredentials`、`bots`、`knowledge`、`aiSchedules`、`evolution`、`observability`、`platform` | 保留同名路由项，个人设置别名归入 `settings`，凭证归入 `credentials`，调度归入 `schedules` | 进入对应的 MUI 管理页。通知、OAuth、凭证、角色及平台操作继续由同一套后端权限校验 |
| 兼容入口 | `/#/approvals`、`/#/collaboration/{session}`、`/#/assistant`、`/#/access`、`/#/guide`、项目及资产高级子路径 | 原地址继续打开相应操作 | 处理跨业务审批、聊天嵌入、访问指南、未替换的高级设置和保留的 URL 参数 |
| 协议回调 | `/login.html`、`/bot-bind.html`、`/bot-approve.html`、OAuth 回调、Runner、IDE 和 MCP 端点 | 原协议地址 | 按既有会话、挑战、签名和权限校验 |

迁移入口读取明确的 `projectId` 或片段内的 `project`。缺省时读原实例的项目偏好。保留对象 ID。需要在原界面处理的额外参数和高级子路径原样回到兼容页面。显式 `?mantisLegacy=1` 可打开对应旧页面。

携带执行平台前端的构建默认启用 `core,workbench,admin`。通过 `MANTIS_EXECUTION_ROLLOUT` 选择其中的批次，设置 `legacy` 则使用旧默认入口。需要业务运行期间调整时，设置 `MANTIS_EXECUTION_ROLLOUT_FILE` 指向仅包含批次串的配置文件。文件优先，缺失或无效内容回到旧默认入口。使用同目录临时文件和 `mv` 原子替换。Compose 部署将目录挂载到容器内，变量使用容器路径。调整文件后打开新的页面或刷新入口即可。独立 `/execution/` 可用于检查新页面。按启动参数 `MANTIS_EXECUTION_UI=off` 可以关闭整个 MUI 静态入口。

默认入口通过独立的路由模板分发书签，MUI 页面无需加载旧版 `app.js` 和 `styles.css`。旧页面模板及其依赖仅由兼容入口和回退配置加载。退役的早期工作台样式和房间脚本已从源码删除。登录、钉钉绑定与审批、OAuth 和 IDE 回调仍按原路径访问。回滚以 UI 路由和构建产物为单位，任务、工作流和运行回执继续留在原服务。

带 WASM 资源的执行包在兼容页面同样使用 Rust SDK。已切换身份、启动数据、项目、LOOP、运行详情、分页及导出日志、遥测、审批、运行产物、模型列表和评测。运行流与 MUI 复用 SSE 解码、双游标续读和去重。评测流能在集群中的节点只有运行快照时重连，直到获取结果。在页面切换或退出时取消旧连接。高级设置、部分上传下载和独立协议页仍沿用各自接口。

`make mantis-execution-web` 为旧入口生成内容版本一致的绑定 JavaScript、WASM 和流模块。发布开关回退后仍可使用这些资源。只从源码编译 Go 且缺少前端资产时，旧页面使用原请求方式。运行流在 SDK 重连耗尽后使用分页状态接口更新页面。会话过期或项目访问撤销会结束更新。

需求的列表、详情、关联运行、创建、编辑、关闭、重开、删除和派发接入共享 SDK。运行弹窗的 Runner 列表、本机初始化工作流时的沙箱和角色保存也走同一绑定。执行网页把登录回跳的短期授权码写入请求体。团队门户自身的配置和会话读取由门户客户端处理。

## 实施清单

OpenSpec 变更 `migrate-mantis-execution-ui-to-mui` 包含 [提案](../../openspec/changes/migrate-mantis-execution-ui-to-mui/proposal.md)、[设计](../../openspec/changes/migrate-mantis-execution-ui-to-mui/design.md) 和 [详细任务](../../openspec/changes/migrate-mantis-execution-ui-to-mui/tasks.md)。迁移进度按实际完成的路由和复验记录更新。

## 复验命令

在仓库根目录构建已嵌入的执行界面。浏览器测试使用独立 SQLite、真实 HTTP 平台、原生 Runner、隔离项目和测试会话。需要本机 Chrome 以及可导入的 Playwright 模块。

```sh
make build-chatbot mantis-execution-web
npm --prefix e2e ci
MANTIS_EXECUTION_PLAYWRIGHT="$PWD/e2e/node_modules/playwright/index.mjs" \
  MANTIS_TEST_ADMIN_UI=1 MANTIS_TEST_WORKBENCH=1 go test -race -count=1 -timeout 115s -run '^TestMantisExecutionUIWithRunner$' -v ./internal/runner
```

在同一命令设置 `MANTIS_TEST_EXECUTION_CUTOVER=1`、将超时调整至 `135s`，可在真实 Runner 仍有待审批节点时切换三批入口，回退再启用，并对照项目运行集合和节点状态。测试使用独立配置文件时会在退出前恢复旧默认入口。

复验回退页的 Rust 请求可在构建后运行 `MANTIS_EXECUTION_PLAYWRIGHT="$PWD/e2e/node_modules/playwright/index.mjs" python3 -B e2e/mantis/portal-browser.py <执行程序目录> --legacy-sdk`。目录内需有带 WASM 和流模块的 `mantis-execution`。用例直接连接隔离的 SQLite 执行服务，核对真实审批、网络失败时的提交次数、运行流断线及重复帧、成员撤权、会话过期，以及评测从已持久化快照恢复结果。

可设置 `MANTIS_EXECUTION_EVIDENCE` 写入旧版和新版截图。复验记录包含实际 Runner、工作流修订、运行编号、日志游标和产物路径。聊天对话使用本地 Codex app-server 协议夹具。管理端回归覆盖项目凭证元数据、Runner 所有权、平台管理员入口、调度启停和移动端导航。[验收记录](verification.md#执行平台-mui-主路径验收)
