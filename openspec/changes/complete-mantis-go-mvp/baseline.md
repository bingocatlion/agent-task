# Mantis Go MVP 研发基线

核验日期 2026-11-30（北京时间）。源基线为 `b903451f24368c63d2ed6e31be75d9559c5f942d`，实查 `man/main` 同一提交。当前开发使用该提交及本工作树中待提交的架构文档、Hub SQLite 版本审计和 MVP 改动。未提前把工作树验收记作远端已发布。

## 构建与公开入口

| 项目 | 基线 |
| --- | --- |
| Go 服务 | 根模块的 `go.mod`、`go.sum` 管理执行平台。Hub 使用 `mantis/go.mod`、`mantis/go.sum`。两个模块用仓库锁定版本 |
| Web 与桌面 | `chatbot/package-lock.json`、`packages/mantis-sdk/package-lock.json`、`mantis/web/package-lock.json` 与 `mantis/web/src-tauri/Cargo.lock` 对应现有提交。Rust SDK 单独维护 `sdk/rust/Cargo.lock` |
| 发布名称 | Mantis 是产品总名，Mantis Hub 是任务中心，Mantis 执行平台是工作流和 Runner。Tencent LoopForge 保留为上游名称与来源 |
| 兼容执行入口 | 保留 `mantis-hub serve`、`stdio`、`dispatch`，执行平台和 Runner 保留 `agentflow`、`agentflow-runner` |
| 兼容配置 | `MANTIS_OWNER_TOKEN`、`MANTIS_TOKEN`、`MANTIS_LOOPFORGE_URL`、`MANTIS_LOOPFORGE_TOKEN` 与已有 CLI 参数保留。服务环境管理各自凭证 |
| 协议与 SDK | Hub REST `/api/hub/v1`，MCP `/mcp` 和 stdio。执行平台保留 `/api/runs`。TypeScript 使用 `@mantis/sdk` 的 `hub` 与 `platform`，Rust crate 保留 `mantis-sdk` |
| 许可 | Mantis 新增模块使用 GPL-3.0-only。上游 MIT 与第三方声明沿用 [许可说明](../../../LICENSES.md) |

本轮实跑 `go build ./...`、Hub `go test -race -count=1 ./...`、TypeScript SDK 与 MUI 构建、Tauri 锁定依赖编译检查以及真实 Runner 的单任务派发。三个相关 OpenSpec 变更通过严格校验。构建命令见 [开发指南](../../../docs/mantis/development.md)。历史双机证据见 [验收记录](../../../docs/mantis/verification.md)。

## US-01 至 US-16 追溯

2026-12-01 从当前工作树、实际安装包和独立 Hub 归档复验。下表标明本机、隔离环境及两台独立机器的验收证据。真实双机复验使用同一份 macOS ARM64 归档构建。历次运行编号、构建版本及 SHA-256 见 [验收记录](../../../docs/mantis/verification.md#go-mvp-两台真实机器发布签收)。

| 编号 | 可复验证据 | MVP 签收环境或未决条件 |
| --- | --- | --- |
| US-01 | `TestConcurrentAgentHandoffAndOpenSpecWriteback` 验证重复导入保留目标、任务键和状态。Chrome 验证目标与依赖 | 当前构建双机工作区见 7.1 |
| US-02 | 同测试与 `TestDoneThresholdAllowsOnlyOneWinner` 证明并发唯一认领，并区分 `review` 和 `done` 依赖门槛 | 当前构建双机并发见 7.1 |
| US-03 | 同测试验证心跳、快照和旧租约拒写。stdio 缩时覆盖默认两小时相应的自动续租周期 | 当前构建双机快照和接手见 7.1 |
| US-04 | 当前归档的实际 Hub 按 1:120 复验 31 分钟内回收。`TestLeaseExpiryBlocksAtRetryLimit` 以默认租约和注入时钟验证前四次回待办，第五次转阻塞 | 生产默认值与缩时证据分别记录 |
| US-05 | SQLite 与实际 MCP 验证接手同一任务、读取快照及拒绝旧租约 | 当前构建两台 Mac 间接手耗时 20.071 秒 |
| US-06 | `TestConcurrentAgentHandoffAndOpenSpecWriteback` 验证状态和交接说明同时可读，并验证重复交接回执 | 本机隔离 Go race 通过 |
| US-07 | 实际 MCP 与 Chrome 验证两版文档、旧版本下载和跨项目拒绝 | 本机实际 Hub 及 Chrome 通过 |
| US-08 | Chrome 验证刷新、断线同步、认领与 Agent 状态。实际安装包打开原生 WebView 及同机 Chrome | macOS Apple Silicon 通过 |
| US-09 | 实际 CLI 及 Chrome 验证审批后回写、CRLF 和单行变化。`TestSynchronize_RecordsSourceConflict_WhenApprovedChecklistWasEdited` 覆盖源文件冲突 | 当前构建双机来源工作区及 Git diff 见 7.1 |
| US-10 | `TestProjectRulesMemoryAndCredentials` 验证两项目引用同一规则的固定及跟随版本。Chrome 显示固定版本 | 本机隔离 Go race 与 Chrome 通过 |
| US-11 | 实际 MCP `get_rules` 返回项目和客户端类型对应的规则。原客户端在撤权后无法继续读取，同项目另一凭证正常 | 本机隔离 Go race 通过 |
| US-12 | 复验项目隔离、只读、轮换、到期、撤销、最近使用记录和清除已展示的敏感内容 | Hub 与执行平台分别验证授权 |
| US-13 | 实际 MCP 检索记忆、版本和私有记录，验证读写等级及脱敏。Chrome 复验版本历史 | 本机隔离 Go race 与 Chrome 通过 |
| US-14 | 打包 CLI 定期备份五种文件。各有两版、重复扫描去重、恢复哈希相同、冲突保留原件及副本。日志不含测试凭证 | 当前构建已通过跨机器恢复和五个 SHA-256 校验，见 2.9 |
| US-15 | 异步领取下一任务、打回反馈、优先返工、下游提醒。`TestReview_RejectsStaleSubmission_WhenTaskWasResubmitted` 校验旧审核轮次 | 本机隔离 Go race 通过 |
| US-16 | 两个独立 Agent，通过一次性注册码建立身份，用实际 MCP `whoami` 确认身份及拒绝重复兑换 | 本机隔离 Go race 通过 |

## 公共 JSON 合同

- REST 使用 HTTP 状态和直接 JSON 响应。MCP 工具成功响应的 structured content 按当前封装读取 `data`，失败读取 `code`、`message`。`FORBIDDEN` 为 REST 403，`UNAUTHORIZED` 为 401，`CONFLICT` 与 `LEASE_LOST` 为 409。
- 已存在的 `project`、`change`、`request_id`、`task_id`、`attempt`、`run_id` 保持字段名。`attempt` 是任务认领时代的递增整数。旧代只能接受幂等回执或错误，不能写当前任务。
- Hub 已通过 Owner 配置绑定，按生效版本保存实例、工作流、项目和 Runner 快照。受控提交使用平台 `POST /api/runs/dispatch` 和 `dispatchKey` 字段，`GET /api/runs/by-dispatch-key/{key}?projectId=...` 按已授权项目查询。Hub 核对工作流、项目和实际 Runner。普通平台客户端沿用 `POST /api/runs`。
- 审核预期版本使用 `expected_submission_revision`，请求标识使用 `review_request_id`，都是对现有 `POST /api/hub/v1/tasks/review`、MCP `review_task` 的扩展。后续客户端更新优先于版本门槛启用。已打回再提交的旧请求不能跨轮次生效。审批保持为人工 Owner 的操作。
- 执行平台用 `dispatch_not_found` 区分已支持协议但尚无关联的键。旧 Hub 已提交而无运行回执的记录保留人工核查路径，升级后仅对使用原子协议的新记录重试创建。

最小客户端样例使用无凭证内容的 JSON。凭证由执行环境注入。

```text
GET /api/hub/v1/projects/demo/events?after=0
MCP tools/call {"name":"next_task","arguments":{"project":"demo"}}
MCP tools/call {"name":"heartbeat","arguments":{"project":"demo","task_id":"task","claim_token":"current-lease"}}
POST /api/hub/v1/dispatches/submit {"project":"demo","request_id":"send-1","base_url":"https://example.test","platform_project":"dev","workflow_id":"test"}
```

## 本轮额外证据

- stdio 旧交接重放曾移除有效租约。旧的下一任务回执也会覆写当前代次。新增两项临界回归后修复，代理仅释放匹配令牌，并保留更高代次。注入时钟验证 2 小时活跃会话和 60 分钟空闲停止续租。
- 本轮实测真实 Hub 与 stdio 子进程，租约 3s、续租 1s、扫描 50ms。12.301s 内观察到同一认领的 12 次续租。退出后在最后一次租约到期后约 50ms 恢复为 todo。
- 审核前置验证复现 admin Agent 可以审核自己的交接。本轮限制为 Owner，并验证通过 MCP 拒绝执行身份。版本门槛和审核回执已随 SQL 版本 4 实现。
- 真实临时文件执行 `make mantis-db-init`、`mantis-db-upgrade`、`mantis-db-status`，版本为 3，三条 SQL 账本保留名称、校验值、时间与来源。测试也验证历史库在服务就绪前自动升级。此为第 4 版审核回执之前的基线。第 4 版升级与恢复证据见下方。

- 审核 REST 旧版本收到 409，原提交保持待审。相同请求重放返回同一决策，修改内容再用同一键收到 409。MCP 用新版本字段通过审批。真实 Chrome 使用两种身份验证 admin Agent 看不到审核操作、Owner 遭遇陈旧提交后刷新并审核第 2 版。Go CLI 用浏览器的相同请求和版本重放，审核记录仍只有一次。
- SQL 版本 3 到 4 的集成测试保留已有账号凭证、审核任务和运行关联。篡改历史、未来版本和迁移失败回滚用例通过。
- 使用 SQLite `.backup` 从运行中 Hub 创建备份，修正副本权限为 0600 后启动隔离 Hub。完整性检查为 `ok`，原库与恢复库的四条迁移记录一致。跨项目请求仍返回 HTTP 403。已审批任务 `t_d093dc7f34e03a9d3b870e5e87f50d138e7c6854492a86a02d87909bfd3fd1b8` 保持 done，样例运行关联 `restore-proof-run` 仍可重放查询。恢复证据 SHA-256 为 `66c71873f6e70a20e2312724c56910dcdf2cad07026c41b10711f2ca91f459c7`。运行关联是备份演练种子，真实 Runner 验收另见上方。


## 回写与派发绑定复验

- 第 2.7。真实 Go Hub 与 CLI 在 CRLF 文件验证错误指纹留存冲突。恢复原始文件并写入但不确认，重试自动确认且只产生一次同步事件。项目 Agent 凭证请求被拒并保留本地内容。Chrome 验证已批准任务同时显示回写冲突，修复后显示已同步。
- 第 3.1。Owner 配置精确工作流、实例及 Runner，未绑定目标不消费任务租约，并记录拒绝。正式进程在服务端持有 LoopForge 凭证，Agent 只提交请求，旧的客户端结果入口在该服务中不可用。真实平台拒绝不存在的显式 Runner（HTTP 403）后，用绑定的机器完成一次运行并更新原任务。
- 第 3.2。Hub 在同一个 SQLite 事务中保存租约、请求 ID、全局派发键、输入与摘要、尝试次数及已授权绑定快照。更改并禁用绑定后，旧请求重放仍返回原 Runner、原输入和原派发键，新请求被拒绝。
- 第 3.3、3.4。平台关联键和运行在同一事务提交。两个引擎实例共用隔离 SQLite，先复现同键产生两个 run ID，再验证只持久化一个 Worker 可见运行。复验授权查询、跨项目拒绝、Runner 离线后的同键重放、HTTP 409 与旧客户端普通创建。生产 MySQL 升级验收归入第 5.4。
- 第 3.5。Hub 重新打开数据库并续跑四处中断用例。独立 Hub 进程重启的真实 Runner 用例验证平台已提交而响应被丢弃后，按原键查询并找回运行，平台收到一次创建请求，原任务进入审核。详见[验收记录](../../../docs/mantis/verification.md)。
- 第 3.6–3.8。普通回收跳过未决派发。SQL 版本 8 持久化取消意图与待释放状态。Owner 可以对账、取消、按终态释放占用并在复核后重派。复验 Agent 无权取消、失权后保留迟到证据、运行在全链路确认前保持占用，以及旧代次无法写入新认领。
- 第 3.10。通过独立 Hub 进程、执行控制面及真实终端 Runner 验收成功、已接受请求重放、回执丢失后重启、失败与取消。标识与各状态的证据见[验收记录](../../../docs/mantis/verification.md)。
- 第 3.9。项目默认手工。Owner 绑定现有写 Agent 与获准的绑定版本后开启自动派发。并发扫描只形成一个在途自动请求，停用前读到的候选在认领事务内被拒。真实 Hub 重启复验 Runner 列表暂时缺失、提交回执丢失、停用后已提交运行继续对账和下一任务保持待领。Hub SQLite 审计版本为 9。
- 第 4.3。MUI 任务面板按任务 ID、绑定版本发起派发。真实 Chrome 配合 Go Hub 和可控执行平台响应，验证只发起选中的任务、重开页面取回同一运行、只读角色无需执行权限可查看证据、跨项目访问返回 403、只有 Owner 可取消并在终态后查看证据。
- 第 4.1、4.2。Mantis 标题下可切换 Hub 与执行平台，执行导航显示项目获准的最新任务运行、保留 Tencent LoopForge 来源与原运行深链。真实 Chrome 验证路由返回、刷新、撤权后的视图清理、计划筛选、依赖门槛、租约和快照。断网期间从另一进程办理交接与批准，恢复浏览器后状态一致，CLI 更新同一复选框并保留 CRLF。
- 第 4.6、5.1。实际 `make mantis-package` 和 Tauri 打包均完成。在隔离目录启动独立服务和 Apple Silicon macOS 应用，核对 Hub `--version`、应用版本、静态资源和两份许可原文。无外部执行服务时，两者都启动本机 Hub，Chrome 登录通过。应用正常退出后端口关闭，重启保留项目和凭证。桌面验收包为 Debug、ad hoc 签名。
- 第 7.2。改用最新独立归档解压出的 Hub 二进制，复跑五项真实 Runner 验收。覆盖精确 Runner 绑定、终端脚本成功与失败、确认取消、丢失回执和重启恢复。授权撤销及旧结果拒绝的 Hub race 回归通过。默认关闭自动派发。
- 第 7.3。用同一份桌面验收应用分别打开空目录、由旧二进制创建且已有审核和 Agent 的 SQL 8 目录，以及运行中 SQLite 一致性备份后的恢复目录。核对启动升级记录、备份完整性、原任务与凭证及关闭端口。应用归档校验值见验收记录。
