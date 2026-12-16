## 2026-12-12 部署基线和本地实现

| 运行模式 | 当前入口 | 进程与存储 | 身份 | 证据范围 |
| --- | --- | --- | --- | --- |
| Tauri 本地 | Mantis 主窗口 | 已打包 Hub、执行服务、Runner。沿用 `mantis.db`，新增 `execution/execution.sqlite` | Hub Owner 仍走原生凭证。本地执行使用自身账号和会话 | arm64 自签包启动、两库迁移审计、旧项目保留、Runner 注册、重启保留端口与身份 |
| Tauri 团队 | 主窗口内连接已登记的团队门户 | 团队网关、Hub、执行服务和 Runner | 团队 HttpOnly 会话，按团队地址隔离 | macOS WKWebView 通过 Web 派发、桌面审批与原任务回写。远程 HTTPS 和断线恢复待专项验收 |
| 团队 Web | 独立 `/execution/` 和 Hub Web | 既有执行服务 Go/MySQL。团队统一入口和 PostgreSQL 仍按计划实施 | 执行服务现有 HttpOnly 会话，项目权限各自服务验证 | 独立 Web 真实 Codex 复跑通过。新的运行和回写证据见下方 |

### 执行 SQLite 与实包证据

- `go test ./internal/repo ./cmd/agentflow -run 'TestSQLiteReleaseSchemaLifecycle|TestOpenRequiresMySQLDSN|TestResolveRole' -count=1` 通过。用带空格、问号和井号的路径验证 SQLite 文件 URI，覆盖两个并发初始化、同一迁移批次、重启保留项目，以及 SHA-256 修改后拒绝启动。
- 生产 `mantis-execution` 二进制实测 `-db-action status/init/upgrade`，成功注册本机账号并创建项目。重启从生产 HTTP API 读回项目。更改迁移摘要后，审计命令和进程启动都拒绝数据库。
- Makefile 的 `mantis-execution-db-init`、`mantis-execution-db-status`、`mantis-execution-db-upgrade` 实际跑过同一测试库。三次结果均记录 `001_initial.sql`、版本 1、同一文件摘要及批次。
- macOS arm64 自签安装包验证了 4 个实际可执行文件的架构和签名。用已有 Hub 数据目录启动两次，通过执行端 `/api/health`、SQLite 迁移记录和 Runner 行确认同一执行库、端口、迁移批次和 Runner ID 均保留。退出后执行进程停止。
- 本地执行使用显式发布 SQL 和独立版本表。启动器先调用迁移命令，Go 执行服务打开文件前再次审计。MySQL 仍沿用既有连接和手动升级。PostgreSQL、MongoDB 和 ScyllaDB 执行 adapter 仍待实施。
- `go test ./hub -run '^TestMVPStageImportAndClaim$' -count=1` 通过，覆盖阶段继承、重导入、认领进度及审核与回写计数。本计划任务组的实际导入证据见下方。

包标识为 `Mantis 0.1.0`，安装包的二进制 SHA-256 记录如下。

| 二进制 | SHA-256 |
| --- | --- |
| mantis-desktop | `9195e5b85efaa3563da00e600db24d69f883ebbe69f585b699b30b8a2a24cd00` |
| mantis-hub | `412ecd7dd954d4f4f947ee14af7af48c641ac0b198a2e7681506d32470df9eb0` |
| mantis-execution | `d17a39b207c5b17ff6ceae182959d9bd1aa7a2fcebd8bde4a41452bdb7179000` |
| mantis-runner | `8ee98f54964a70784582e3453be56fe3413cec188a56744c12a6689bc318243d` |

### 仍需完成的本地链路

- 本机执行账号已接入桌面注册及登录界面，原生进程持有执行会话。仍需跑真实 WKWebView 操作。
- 6.1 仍需通过实际 WKWebView 点击派发和审批。实包服务及 Codex 已通过下方的真实 HTTP 验收。
- 独立 Web 首轮运行 `run-1797061291736940000` 工作节点退出码为 1。新的复验已通过并关闭 1.2。

同一工作树用真实终端 Runner 通过了正常派发及丢失回执恢复。运行 ID 为 `run-1797062298592059000` 和 `run-1797062299840251000`。这两条用例验证了 Runner 和 Hub 派发的基础联动。


## 2026-12-12 本机派发、权限及再次启动

| 验收 | 结果 |
| --- | --- |
| 1.2 独立 Web 基线 | `TestPlatformWebReviewWithCodex` 通过。任务 `t_4f1e70ed9d6a35974b09ab71aa1831dd27042043c8f998e35e1563c6098c19c8`，运行 `run-1797062974036186000`，Agent 实例 `a_8c80df7042040825fd0ef75720c847e7ab2ecca41888e45f1a734b155cacbcf9`。Chromium 实际点审批和 Hub 审核，CLI 核对清单写回。下方实包完成冷启动。 |
| 1.4 MVP 阶段和回执 | `TestDesktopWebDeliveryChecklistStageAndReceiptOnReimport` 通过。导入本计划，按编号设置阶段。对 2.3 领取、交接和审核后写回临时清单。重导入并核对所有稳定任务 ID、阶段、审核和已同步状态，再重放原审核请求。 |
| 2.3 本机启动诊断 | 实包测试分别重现数据目录被第二实例占用、固定端口冲突和只读数据路径。测试核对失败日志，以及启动受阻时未替换绑定端口或在只读目录创建执行库。 |
| 2.4 数据库恢复 | 两套实际文件审计版本分别为 Hub 62、执行 1。测试在执行库事务内写入 DDL 并篡改迁移摘要，终止写入进程模拟中断。重新开启包后，两库历史、版本、摘要和批次保持一致，未提交列没有留下。 |
| 2.5 本机 Codex Runner | macOS arm64 自签实包，Codex 通过 `mantis-gate-mcp` 提交 42 的证据。任务 `t_f1db84199b5599b608613387323e8706f02167b36bf56e4e34c437615e5e6752`，运行 `run-1797063365330592000`，Runner `runner-FsWR21_BJt-r463i`。退出再打开后在相同端口读回同一运行，原 Runner 重新上线。测试使用原生沙箱，未用 Docker。 |

实际包的本机服务测试用 HTTP 调用配置、派发与审批。验证了服务凭证无法访问项目管理、其他项目的 Runner 或批准节点。执行项目负责人通过本机账号授权，Hub 系统身份只接受派发所需的方法和路由。账户和运行状态从原 SQLite 文件读回。退出码、实际运行和清单结果由 [实包验收脚本](../../../e2e/mantis/packaged_local_dispatch.py) 核对。

## 2026-12-12 深链接契约与真实桌面交互

- 1.3 在 [设计](design.md#project-receipt-and-bookmark-contract) 中锁定项目授权和绑定版本，并记录运行链接刷新、同名 ID、多目标、缺失绑定和旧书签的验收预期。团队统一入口的实现和复验沿用 3.4 至 3.6、4.2 至 4.4。
- 6.1 在 macOS 自签验收构建的真实 WKWebView 中用 DOM 驱动点击。界面完成本机账号注册、执行项目创建、工作流发布、绑定、任务派发、节点审批和 Hub 审核。使用正常的 Tauri IPC、两个本地 Go 服务、原生 Codex Runner 和各自的 SQLite 文件。测试的 Hub 项目与初始任务由 CLI 导入，最终由 CLI 核对原清单回写。此用例同时完成同窗变更 1.8 和存储变更 2.4。
- 第二次 WKWebView 运行通过，Hub 项目与执行项目均为 `wk-desktop-proof`，任务 `t_05dc5d173080e6c7df32400942bc4b75d80ea4fe1cbcc631745420593e43e415`，运行 `run-1797063975290886000`，Runner `runner-hMoOcgmOkeXFpIka`，派发请求 `runner-dispatch-b31a6d734bd2cb1bb60855afaa864c63`。运行成功且证据含 42。Hub 原任务状态为 `done`，清单 SHA-256 为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。
- 本次实包验收覆盖启动、两套 SQLite、Codex 工作节点与任务回写。

恢复常规前端入口后重新构建 arm64 自签 app，并通过 `codesign --verify --deep --strict`。该包再次用真实 Codex 通过 HTTP 验收。任务 `t_e0acf85b78353cc3658b35d6ec0a3882e3eb247b40253dd349ace7342d062ed3`，运行 `run-1797064107214455000`，Runner `runner-y03Ce7hdGTeSY4B5`。复验包括运行与清单保留、迁移中断、目录锁占用、端口冲突和只读目录。常规包的 `mantis-desktop` 可执行文件 SHA-256 为 `6346f78f4236b39313701b5709ba5c187561a9b96991cd5f52dd245b987091ac`。

## 2026-12-12 主窗口创建及重启恢复

2.7 通过。macOS WKWebView 从空的 Hub 数据目录创建项目 `wk-desktop-proof`，将下游解锁设为「提交审核后」，然后创建同名执行项目、发布工作流并保存派发绑定。测试清单用 CLI 导入。实包内 Codex 执行后，界面处理节点审批和 Hub 审核，原清单写回完成。

- Hub 任务 `t_385959695850c6046f9bb85b36dd82bbccb8d4b1a823882056615b1a4e07f2f0`，派发请求 `runner-dispatch-09871da3f626e8d2ff8c75ab088e0428`，运行 `run-1797064338168237000`，Runner `runner-iceHJc-ts1hJiZxc`。
- 结束 desktop 进程并用同一数据目录重启。核对原项目、下游解锁设置、派发绑定与版本、运行回执及连接配置。通过任务深链接重新打开原运行，用钥匙串恢复的本机登录读取已批准的节点。Hub 原任务保持 `done`，清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。

## 2026-12-12 本地组件异常恢复

2.6 通过。真实 macOS WKWebView 的「本地连接」分别显示三个组件的进程状态。运行 `run-1797065055375084000` 的真实 Runner 执行完成并停在人工关卡后，测试向当前临时应用的三个子进程逐个发 SIGKILL，再从界面点击对应的恢复按钮。Runner PID 从 41353 变为 41421，Hub 从 41346 变为 41488，执行服务从 41351 变为 41536。

Runner 恢复时 Hub 和执行服务的 PID 保持一致。Hub 恢复时监听地址与其余子进程保持一致。执行服务恢复会重建依赖它的 Runner。测试核对同一运行的工作节点和待审批状态，然后批准节点、审核原任务并回写清单。任务 `t_b7bc4bf0a34429aabefd237e65a45e3735a540e0a24622b039aef6b6ac57dfa0`，Runner `runner-Sg4SqULwjuDeJ53I`。完全退出再打开后保留相同 Runner ID、端口和两库账本。

相同故障路径已用本机 Codex 复验。任务 `t_a9bddc4e8eb9789e742e748465a387fbbc139df38487cbd06b5048c1fe9433ed`，运行 `run-1797065103426170000`，Runner `runner-9VrOLZi3vZm6TePT`。三个组件均通过界面恢复，原运行随后获批并回写。WKWebView 验收构建另外记录可见状态文字，故障恢复与审批调用均使用真实 sidecar 和服务。

常规 macOS arm64 自签包重新构建并通过 `codesign --verify --deep --strict`。运行 `run-1797065197751707000` 用常规包通过派发、审批、回写、重启和启动冲突检查。常规包 `mantis-desktop` 的 SHA-256 为 `23167243827c6edce28e10b292fe15ef487a94127fba9590bbebe243d802dda3`。Rust 10 项测试、前端类型检查和 OpenSpec 严格校验通过。

## 2026-12-12 本机和团队执行凭证隔离

2.8 通过。macOS 自签真机 WKWebView 接通应用内本机执行服务和两个独立的回环执行实例。三套 SQLite 执行库均有项目 `wk-credential-proof`，项目名称、账号和凭证分别设置。两个团队实例使用真实个人访问 Token。本机使用 Cookie，桌面原生 Keychain 恢复当前连接。

- 本机登录后读到本机项目，退出后旧原生会话请求被拒绝。实例 A 撤销旧 Token，桌面收到 401。替换后仍可读取实例 A 的同名项目，重启后恢复的是替换凭证。连接配置文件仅记住地址。
- 在 A 打开运行 `run-1797065832547760000` 的原始关卡。切换实例 B 后，旧会话被拒绝，界面拦截 A 的深链接并保留其原实例信息。点击「打开当前连接的运行」进入 B 的列表，保留 B 的账号和同名项目。退出后重启，原生返回无会话，重新登录本机可读回原本机项目。
- 测试使用实际 Go 服务、原生 IPC、真实 macOS Keychain 和 WKWebView。两处团队测试连接使用不同回环端口。远程 TLS 与团队门户另按 4.1 和第 3 节验收。

## 2026-12-12 独立 Web 与旧书签切换

3.6 通过。用真实 Chromium 和 Runner 的 `verifyCutover` 子流程逐阶段切换 `core`、`workbench` 和 `admin`。独立 `/execution/` 正常打开。旧运行、工作流和 Runner 书签正确跳转。旧的仓库入口仍能显式进入原界面。运行页前进、后退、刷新可恢复上下文，只读账号可查该运行且界面无批准按钮。

回退到 legacy 并重新开启 MUI 后，原运行 `run-1797065966057576000` 仍等待人工审批。运行列表只有一条，工作节点、人工关卡、项目和原运行 ID 保持一致。书签流程未依赖尚在建设的团队同源入口。

同一浏览器套件的后续运行控制用例收到恢复运行 API 的 400，等待「暂停运行」按钮超时。书签用例已在此前结束并输出通过证据。运行控制仍需单独复验。另一次独立 Codex 回归在工作节点停于 `mantis.whoami` 的调用审批，未得到新的端到端凭证。

凭证与导航复验期间修正本地 Hub 的并发读取锁。普通请求可并行取得连接，重新启动才独占状态。真实 WKWebView 以 16 个并发原生请求读项目后，继续完成 Codex 派发、审批、回写和重启恢复。运行 `run-1797066128347609000`，派发 `runner-dispatch-a03c9935894ce60402bf4ed2ccfba03d`，原清单 SHA-256 为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。

Chromium 回归再次通过书签切换，运行 `run-1797066155284830000`。后续恢复运行请求返回 400，服务端说明 Runner 仍在停止当前任务。团队运行控制仍待验收。独立 Codex 回归再次在工作节点报告 `mantis.whoami` 需要审批，未取得新回执。

常规 macOS arm64 自签包已重建，通过签名校验。常规包终端 Runner 运行 `run-1797066247810262000` 完成派发、审批、清单回写和重启复验。桌面二进制 SHA-256 为 `879b1aa6071623b36a89c82fa5ebc7e02516a767343347009129eb97a5d31559`。

## 2026-12-12 团队 Web 同窗与反向代理前缀

- 3.1 通过。Chromium 打开 `/team/mantis/`。同一导航下先进入 Hub，再进入执行工作台。把语言切到英文、颜色模式切到深色、皮肤切到海蓝。两边共享外观状态。一次 Hub 项目切换同时改变执行项目，两个真实运行分别为 `run-1797069700588548000` 和 `run-1797069700602163000`。
- 3.2 通过。浏览器连到实际 Go Hub 和执行服务，各使用独立 SQLite 文件；网关也作为独立 Go 进程运行。用带前缀的深链刷新，重新输入 Hub Token 后恢复原项目和运行，执行平台保留原 HttpOnly Cookie。前进后退保留运行上下文。两套 API、真实 SSE 请求、日志下载及静态资源都留在前缀下。网关测试覆盖收到首个 SSE 事件后仍保持连接，下载 8 MiB 测试产物并校验完整文件和字节范围。完整产物的 SHA-256 为 `39f66ca804bb89eac97efc303079320f049ff1c201c9d255878ce66d7f202ba7`。
- 网关测试还核对公开 Host、同源写入、前缀重定向和 Cookie 的 Path。Hub 请求不会收到执行 Cookie。认证仍使用现有 Hub Token 和执行账号两个入口，团队统一会话、OAuth 和成员授权关联保留在 3.3。
- 可从 [开发文档](../../../docs/mantis/development.md) 的团队门户章节构建。复验入口为 `go test ./cmd/mantis-portal -v` 以及 [门户浏览器脚本](../../../e2e/mantis/portal-browser.py)。本轮未使用远程团队数据库。MySQL、PostgreSQL 部署制品验收按 3.7 推进。

## 2026-12-12 团队门户统一登录与权限撤销

3.3 通过。Chromium 经 `/team/mantis/` 访问实际 Go Hub、执行服务和门户网关。浏览器只登录执行账号。网关通过执行用户 ID、登录名和当前项目授权找到对应 Hub 项目凭证，并在服务端调用 Hub。两套服务使用独立的 SQLite 验收库。

- 浏览器在两个 Hub 项目切换。写权限项目可以创建任务，只读项目返回 403。跨项目写入及跨站请求也返回 403。刷新时从门户的 HttpOnly Cookie 恢复账号、选中项目和数据。浏览器的门户 Hub 请求不携带 Bearer 凭证。
- 暂时移除项目映射后，下次请求即返回 403，门户刷新授权后清除项目内容。撤销 Hub 凭证也得到相同结果。网关单独测试拒绝配置为项目凭证的 Owner Token。
- 使用本地 SSO 测试提供方和执行服务的真实兑换接口完成 OAuth 回跳。回到原运行 `run-1797073424425511000`。状态不匹配和成功后的回跳重放均被拒绝，直连兑换路径在团队模式下返回 404。
- 网页退出清除门户作用域的执行 Cookie，随后可见登录页且 Hub 返回 401。正式企业提供方未参加本轮验收。
- 省略 `-team-members` 的既有门户回归通过，两个运行编号为 `run-1797073512155991000` 和 `run-1797073512164106000`。网关、执行会话及 Token 撤销测试通过。复验命令见 [开发文档](../../../docs/mantis/development.md#团队-web-门户)，浏览器脚本使用 `--team` 开启统一登录和本地 SSO 提供方。

## 2026-12-12 历史派发回执和节点深链接

3.4 通过。Hub 以项目与派发请求 ID 查找指定尝试并返回可导航的运行信息。团队门户与 Tauri 根据原回执核对 Hub 项目、执行站点、执行项目和运行。工作台核验审批节点后才显示该节点的操作和运行数据。

- Chromium 经 `/team/mantis/` 连到本地真实 Go 网关、Hub 和执行服务。两次派发共用原任务 `t_3e2e57aaec85d9a9c93ad570cf22553c8d70fffcc609cf829c874192b2e39da8` 与终端 Runner `runner-D2V59-zqooxugY5N`。原派发 `portal-receipt-original` 的运行 `run-1797075737722305000` 取消后，重新派发生成 `run-1797075738624704000`。旧审批链接刷新后仍打开原运行，按节点显示审批内容，可返回原 Hub 任务。审批队列链接带新派发及选中的节点。
- Chromium 拒绝替换后的运行 ID 与原请求 ID 拼接、换用其他执行站点、换用其他执行项目和伪造节点。即使登录账号同时可读两个执行项目，团队工作台也会拦截从当前 Hub 项目跳入另一个执行项目的运行。回执 API 对跨项目凭证返回 403，在当前项目下找不到该回执时返回 404。
- 真实 macOS WKWebView 自签测试包使用 Codex Runner `runner-ODZ83u1eTAQHT4d1` 执行并审核。重启后，原派发 `runner-dispatch-241777f161a6f35b03136399e5f4a208` 仍指向 `run-1797075950792475000`。窗口拒绝无效审批节点，随后读回原 `review` 节点和任务 `t_0f9fa8e94d982c3cf6a5e342d45f9446ab98cdd48abfc67c1b5dba23ce9a3b21`。Hub 保持 `done`，清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。
- SQLite HTTP 回归验证了较旧尝试与最新列表不同、只读凭证能读取本项目回执、外项目凭证被拒。PostgreSQL 16 TLS 真库用例启动两个同名项目的独立租户。第二个租户读不到第一个的回执，跨租户凭证被拒，原租户的审阅人仍读回已结算的原运行。MongoDB 与 ScyllaDB 的新读取路径通过编译，真库结果待专项复验。

浏览器复验使用 [门户脚本](../../../e2e/mantis/portal-browser.py) 的 `--dispatch-links` 参数，需要包含新 Hub 回执 API 的可执行文件。PostgreSQL 真库使用 `TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority` 的租户隔离子用例。

## 2026-12-12 团队门户派发、日志、产物和节点审批

3.5 通过。Chromium 在团队执行工作台点击「Hub 任务看板」，打开测试任务 `t_18393f95ac215cafa1b81199e7f0dae834ad7453e0dedc5171d970f0051693c8` 并实际点击派发。测试让服务端正常完成派发后中断浏览器响应。页面用「重试原派发」发送同一请求体和请求 ID `runner-dispatch-3441bed624157940d96e9bb101ecfc6c`。执行列表只新增 `run-1797076532569977000`，Hub 回执仍是尝试 1。

- 窗口从任务打开运行，浏览器后退回到原 Hub 项目，前进恢复同一运行与派发链接。
- 真实终端 Runner `runner-5VO31MWhw4Cml4U0` 生成日志及 `receipt.txt`。页面下载产物后核对内容和 SHA-256 `9dfaf6495f4a60fb8adc3e6b9c07269ab4fd493ad7dddceaa913061343561bc5`。
- 网页逐一批准两个节点，再点「返回 Hub 任务」。原任务变为 `review`，服务端回执与页面显示同一运行。
- 复跑历史尝试用例时，先等执行服务的 `dispatchSettled` 和 Hub 取消回执再提交重试，避免在 Runner 仍结束旧操作时发起新尝试。正式团队角色、真实 Codex、Hub 最终审核和清单回写继续由 6.2 验收。

## 2026-12-12 团队 Web 真实 Codex、角色隔离和清单回写

6.2 通过。测试使用实际 Chromium、两个团队门户、同一个 PostgreSQL 16 TLS 数据库中的两个 Hub 租户、使用 SQLite 的 Go 执行服务和真实 macOS Codex Runner。两个 Hub 租户均使用项目 ID `portal-first`。测试从原 Git 工作区绑定并导入两项清单任务。

| 角色 | 浏览器验收结果 |
| --- | --- |
| 成员 | 从执行工作台转到 Hub 看板派发真实 Codex，读到审批关卡和运行日志。直接提交 Hub 审核返回 403。 |
| 只读 | 能打开原回执与审批节点。页面隐藏批准按钮。直接派发、节点审批和 Hub 审核均返回 403。 |
| 其他租户 | 能在自己的团队门户读取该租户任务。用同名项目访问目标团队时，Hub 原任务与执行运行的读取和写入均被拒绝。 |
| 管理员 | 从真实网页批准执行节点，返回原 Hub 任务，使用单独授予的 Hub 审核凭证完成审核。审核时间线记录该审阅人。 |

- 任务 `task_71fedac4f2cd6ff1d52d34009311a88019d13cd0a9cd314cdcff015564e16490`。派发请求 `runner-dispatch-bde4401a8cb544bfa78e063ca20dd9ab`，运行 `run-1797078253343590000`，Runner `runner-Mws6BBHFBiAKY354`。Codex 工作节点与日志均记录结果 42，节点 `gate` 获批。执行账号为平台管理员 2，Hub 审阅人 `a_19775704ee57babae595fc8cfcbb06239821837bc849590c54b18f2493c7c68f`。最终执行状态 `succeeded`，Hub 原任务为 `done`。
- 同步回写仓库 `repo_73bf2de6e5724d7b86f8a4f84679c220486388ef3569e815985fb6e08e5d2526` 的 `openspec/changes/team-codex/tasks.md`。仅 1.1 的复选框发生变化，1.2 保持待办。原始 SHA-256 为 `74a6ed3b978281a3b9a450172719cdc910d05755659f209e5870caf4734d4f78`，更新后为 `e4eee681381357055f806db406443f4f350e607840e99b1c1055a2f58983223b`。原任务同步状态为 `synced`。
- PostgreSQL 联调修复了计划列表的按位置解码。查询显式读取四列，避免新增的可选 MVP 阶段字段影响旧列数。浏览器在执行前读回已导入的计划和两项任务。
- 使用新网关复验时，首轮 Codex 停在远程插件下载阶段，尚未调用审批工具。验收专用启动脚本仅关闭该 Runner 的远程插件下载，保留真实 Codex 登录与审批工具。复验运行 `run-1797079224246539000`，派发 `runner-dispatch-c5e4109a06d45298c2ef82bd1acc36e6`，Runner `runner-bYH4-1TVmd6b6dbK`。全部角色复验通过，清单回写后摘要与上轮一致。

复验入口为 [门户脚本](../../../e2e/mantis/portal-browser.py) 的 `--codex-review`。提供新建的本机 TLS `mantis_test_*` 数据库、已授权的 Codex CLI、Chromium 以及当前 Hub、门户和执行制品。环境变量为 `MANTIS_PORTAL_TEST_POSTGRES_DSN`、`MANTIS_EXECUTION_PLAYWRIGHT`。Runner 可通过 `MANTIS_PORTAL_GATE_MCP` 选择已构建的审批工具。发布制品复验仍按 5.6 和 6.6 执行。

## 2026-12-12 桌面团队入口预检

网关的公开配置响应提供 `protocol_version=1`。本机桌面先通过原生 HTTP 客户端请求团队地址下的配置，校验部署前缀、协议版本和统一登录状态。预检通过后保存团队入口。

- `go test ./cmd/mantis-portal -count=1` 验证带前缀的配置响应及现有代理行为。
- `cargo test --offline` 通过 12 项桌面测试。预检发出实际回环 HTTP 请求并核对请求路径和凭证隔离。另验证缺失版本、版本不兼容、错误前缀和团队登录未启用的场景。
- 后续补测见下方「团队 HTTPS 预检、会话过期与撤权」。

## 2026-12-12 团队部署归档的构建与解包验收

`make mantis-team-package` 已产出 macOS arm64 验收归档，包含独立门户资源及五个 Go 可执行文件，并提供数据库运维命令、MySQL 脚本和 PostgreSQL 角色定义。归档 SHA-256 为 `816d1855c62c6fa596b06fa871d8fb29705de0d30b77642700e169ddbdaeb42d`。清单的 87 个文件均通过摘要核对。

- Node 26 的全局浏览器存储与 jsdom 测试环境发生冲突。聊天测试改为使用 jsdom 窗口的本地和会话存储。构建复跑通过 65 个测试文件、583 项测试。依赖下载阶段改用更快的 Go 代理，沿用原依赖锁定和校验。
- 用解包产物启动真实门户、SQLite Hub、执行服务及终端 Runner。网页派发 `runner-dispatch-7cdf64654235fb42e247d3899c452294`，创建运行 `run-1797082283601395000`。重试只产生一次运行，下载证据后批准两个节点，原任务进入 `review`。登录、撤权和历史深链接用例同轮通过。
- 3.7 的 MySQL 旧库演练等待镜像。试拉取未完成，两处注册表的清单查询超时，已停止本轮拉取。执行服务的 PostgreSQL 部署验收依赖存储变更 2.3。

## 团队主窗口与跨端审批

macOS arm64 自签验收包使用实际 WKWebView。主窗口保留本地 WebView，选定团队地址后加载同一原生窗口内的团队门户。测试使用两个带相同部署前缀的回环门户，Hub 连接 PostgreSQL 16 并校验 TLS，执行服务使用独立 SQLite。两个团队都登记了 `portal-first` 项目。

- 4.2 通过。团队成员从 Tauri 执行页返回 Hub 看板，打开团队任务 `task_302b1de33f45afde0ba5869900a6ec074d12b30eec6a8eecb0a7a09e89bd032a` 并派发。任务、派发回执和 Web 运行详情均指向团队 Runner `runner-ItOtFsBwcDKZmmd_`。派发 `runner-dispatch-0241cb0a96b9f9efbe7b6af492c62afd` 的运行 `run-1797086674397593000` 由真实 Codex 得到结果 42，随后停在待审批节点。本轮同时复跑 Web 派发、Tauri 审批和清单回写，运行 `run-1797086639958466000`。
- 4.4 通过。只读账号在 Chromium 和 WKWebView 均能读到原运行及关卡，页面无审批按钮。直接调用同一节点审批 API 均返回 403。管理员在桌面确认节点，Web 读回账号 `portal-codex-admin`、用户 ID 2、尝试 1 和重做版本 0。执行端保存鉴权得到的审批账号和节点版本，过期的节点版本无法写入。
- 6.3 通过。团队 Web 的成员派发请求 `runner-dispatch-bd88e5c5fb0ba99f58fde5356f0a032f` 运行 `run-1797085474550658000`。真实 Codex Runner `runner-tFYhYXbHibM9O93x` 返回结果 42。WKWebView 批准同一运行的 `gate`。Web 核对运行已成功，再由 Hub 审阅人 `a_587e35cdb32b2d6b8ee9f7bd590552373cf6783813d535845960d2ca7a5430b9` 完成原任务 `task_ee43456a0b0ad767877e95175371c200267c30d33348642713ee6bb58b1b11b2` 的审核。同步只勾选清单 1.1，1.2 保持待办。摘要从 `74a6ed3b978281a3b9a450172719cdc910d05755659f209e5870caf4734d4f78` 变为 `e4eee681381357055f806db406443f4f350e607840e99b1c1055a2f58983223b`。
- 4.3 通过。本机 SQLite Hub 与两个团队 Hub 均使用同一个项目 ID。真实 WKWebView 在团队运行 `run-1797087007575294000` 待审批时返回本机。页面读到本机任务，另一个团队地址仍要求独立登录。回到原团队恢复同一个深链接和节点。测试切断所有现有 TCP 连接并暂拒新连接，桌面显示重试提示并隐藏审批操作。恢复网络后，原会话自动读回同一个运行和待审批节点并完成审批。团队任务 `task_35d5c28642288e8154f97d623385615677fa6c5a3c9b03cf6e7798c83a4b6ac0` 回写成功，本机同名项目的原任务保持原状态和尝试次数。该轮由真实 Runner `runner-wIfu69zxLaEKAwcz` 执行确定性 Shell 节点，Codex 工作节点的成功证据见 4.2 和 6.3。
- 4.1 的团队地址、前缀隔离与真实 HTTPS 复验见下节。
- 桌面 13 项 Rust 测试通过。Go 节点审批测试验证了旧版本审批不会生成审批人记录，并从持久化节点读取有效审批记录。最终发布制品与 SDK 切换后的复验列在 5.6 和 6.6。

复验入口为 [开发文档中的远程桌面验收命令](../../../docs/mantis/development.md#执行平台入口发布和回退)。

账户预置和正式验收分阶段启动同一隔离执行库。正式执行实例继续执行默认密码限流核验。任务派发视图返回最新尝试，按请求 ID 查回执可核对原任务 ID。

## 团队 HTTPS 预检、会话过期与撤权

- 原生连接预检访问由临时 CA 签发的实际 HTTPS 门户。默认系统证书库拒绝该证书。验收客户端单独加载对应 CA 后通过证书链与匹配主机名校验，换用证书未覆盖的主机名时拒绝。协议版本 2 的 HTTPS 响应也被拒绝。测试保留系统证书库和发布配置。复验入口为 [TLS 预检脚本](../../../e2e/mantis/portal-team-tls.py)。
- 真实 WKWebView 打开团队审批页后，Hub 服务端撤销该只读成员的项目凭证。页面更新为无项目权限，旧作用域访问返回 403。同一测试中，管理员已登录的 HttpOnly Cookie 被替换为正确签名但签发于八天前的会话，触发执行服务的七天会话校验。原页面转为登录，Hub 和执行接口均返回 401。重新登录后，原深链接恢复到同一运行和审批节点。
- 复验运行 `run-1797087424662410000`，原派发 `runner-dispatch-bf5a2da2223f8cdca469513c846f97bf`，真实 Shell Runner `runner-EmJ9QMBM5P6gTTWL`。节点 `gate` 审批后，原 Hub 任务 `task_5a32cc435bddc54d9cfa788803a22d45ff3136deba2b8c2a46b4f02b077003e0` 进入 `done`，清单只更新了对应条目。团队门户的会话用例使用回环 HTTP，Hub 后端使用 PostgreSQL TLS。HTTPS 门户的完整 WKWebView 复验见下文。

### 4.1 团队 HTTPS 实际连接

真实 Tauri WKWebView 从 Mantis 主窗口打开带 `/team/mantis/` 前缀的 HTTPS 门户。两个门户使用不同回环端口，同名项目的会话按团队地址隔离。TLS 终止器把请求转给 Go 门户，Hub 使用 PostgreSQL 16.15 `verify-full` 与 SQL 059，执行服务使用 SQLite SQL 001。[团队 HTTPS 回执](team-https-receipt.json)

- 验收应用内为回环证书配置独立信任锚，WKWebView 以系统证书验证 API 核对 TLS 链和主机名。正式应用继续使用系统信任。实际原生预检拒绝陌生证书、证书主机名错误和协议 2。
- 只读用户通过 HTTPS 登录并打开原审批节点，审批请求返回 403。撤销项目凭证后服务拒绝访问。切到另一个 HTTPS 团队时需单独登录，返回原团队恢复同一会话和审批。将原 Secure HttpOnly Cookie 置于过期状态后，Hub 与执行 API 均返回 401。重新登录恢复原运行 `run-1797117020881421000`。网页读回审批人和节点版本。
- HTTPS 派发曾在内部 HTTP Hub 的 Origin 检查处返回 403。修复后，门户继续校验外部浏览器来源、执行会话和项目授权，为会话映射到服务端凭证时只清理当前代理请求的浏览器 Origin。回归用例核对同源放行和跨站、缺失或重复 Origin 拒绝。
- 修复后真实 WKWebView 派发请求 `runner-dispatch-1666f0faf2e49e02d9d355b1f9563e75`，获得运行 `run-1797117037293747000`。真实 Shell Runner `runner-XO5tO558Qgobed0L` 执行原任务到审批。原操作者在桌面批准，Web 完成 Hub 审核并重放丢失的回执。Rust SDK 只勾选原仓库 `tasks.md` 的 1.1，写回后摘要为 `67c3340c74cf0b39e52d3e8e618698b2386bb64c680ff8c6f5d383a2c46c34b1`。

## 2026-12-13 运行故障与对账

6.4 通过。本轮使用实际 Go 执行 API、Runner 守护程序、Shell 进程、SQLite 和 PostgreSQL 16.15 TLS。断网由回环代理实际关闭 TCP 连接。租约扫描使用已记录的截止时间推进测试时钟，以便复现到期行为。

| 验收项 | 证据 |
| --- | --- |
| 派发回执丢失 | `TestMantisHubDispatchRecoversRunnerAfterLostReceipt` 与 `TestMantisPostgresDispatchRecoversRunnerAfterLostReceipt` 均只执行了一次原运行。SQLite 运行 `run-1797089648758674000`，PostgreSQL 运行 `run-1797089779230171000`，两项 Hub 原任务最终进入 `review`。 |
| 掉线接力 | `TestRunnerReclaimsLeaseAfterConnectionLoss` 三次通过。Runner 回连后停止旧 Shell，沿用原任务 `terminal-lease-fence` 和原工作目录，以第 2 次租约完成。第 2 次运行日志可从新游标读取。 |
| 旧租约拒写 | `TestRunnerRejectsExpiredAndPriorLeaseWrites` 验证到期后即使尚未扫描也拒绝开始、续租、写日志、完成和上传。原 Runner 使用旧尝试编号重新请求仍返回 409。新尝试的日志可去重，旧尝试的产物引用无法写入新结果。`TestMantisHubDispatchRecordsLateRunnerResultAfterLeaseExpiry` 验证 Hub 留存迟到结果的证据，保留原任务的处理状态。 |
| 跨工作进程对账 | `TestMantisPostgresDispatchAutomaticRecoversAcrossWorkers` 回收原派发并关联同一任务。`TestMantisPostgresDispatchRecoversCancellationAfterRestart` 在截断响应后重放取消和重试，读回已提交的原回执。`TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority` 在隔离 TLS 库验证对等进程接力、旧权限拒写及终态回执恢复。 |
| 审批并发 | `TestWorkbenchDecisionRejectsStaleAttempt` 三次通过。两个执行 API 实例同时收到不同审批人针对同一节点版本的请求。过期版本返回 409，同版本竞争只允许一个成功，并保存成功请求的身份和节点版本。 |
| 同一运行暂停、恢复和重试 | `TestRunnerPauseWaitsForRemoteStopAndRestartsScriptInSameWorkspace` 三次通过。WebSocket 暂停停止真实远程 Shell，恢复后读回原工作目录中的标记，并从同一运行 ID 重试指定节点。样本 `run-1797091188636161000`。 |

混合版本部署时，旧 Runner 可以完成首次租约。接过已回收的任务需要支持尝试编号的 Runner。该保护随新服务生效，最终制品的混合版本验收按 5.6 复跑。

## 2026-12-13 团队归档连接旧 MySQL 执行库

团队归档用 `make mantis-team-package` 产出，SHA-256 为 `80164ec197bab0161c05d94c5a9d3f13962b1274861ba191ac9a64753be13ce3`。解包后核对 87 个文件。实际运行使用 macOS arm64、原生 MySQL 8.4.13.1、SQLite Hub、同源门户、Chromium 及 Shell Runner。Runner 通过团队用户的一次性接入码注册，由其所属的项目成员授权共享。Hub 只持有该成员的执行 API Token。

- 旧版服务写入的两个审批运行 `run-1797092480450691000` 和 `run-1797092480471196000` 在新版保留。旧派发键 `legacy-mysql-dispatch` 重放返回已完成的 `run-1797092481061264000`。该流程同时检查原审批产物的字节摘要和需求分页顺序。
- 原派发运行 `run-1797092485071767000` 取消后，新授权尝试为 `run-1797092486011165000`，原任务和回执可分别打开。真实 Runner `runner-kCw9d4bC23MvAJQD` 从浏览器完成另一项派发 `runner-dispatch-0348bff371de0de03be7e6cb6afb6d59`，运行 `run-1797092489571095000`。两节点审批后，Hub 原任务 `t_eeef0d32dcca0c611bd8855e0c5cf68a6c703b051d43c6303e066989f0a07276` 进入 `review`。产物 SHA-256 为 `9dfaf6495f4a60fb8adc3e6b9c07269ab4fd493ad7dddceaa913061343561bc5`。
- 旧版和新版各通过六项仓储合同。新版 MySQL HTTP 用例通过租约过期、旧尝试拒写、事件去重及新产物提交。逻辑备份恢复核对了项目、LOOP 修订、运行、节点载荷、派发键、Runner 任务及事件。
- 3.7 的 MySQL 部署子场景已通过。上述恢复演练的 SQL 001 与 042 由测试显式应用。启动审计和升级中断复验见下一节。

## 2026-12-13 MySQL 执行库启动审计与升级恢复

存储变更 2.2 通过。MySQL 8.4.13.1 本机隔离库验证了空库初始化、重复执行、并发安装、未知版本、变更摘要和物理索引缺失。服务在审计通过后才监听端口。SQLite 路径的同类门禁复验通过。

- 在未完成的 MySQL 升级中，先提交 `run_telemetry.adapter` 的 DDL，再用另一真实连接的表锁阻塞 `run_logs.level`。终止升级进程后，审计看到已提交的第一条 DDL、待处理的第二条 DDL 和原批次。实际服务进程在监听前退出。
- 两个同时运行的升级命令在同一个数据库锁下完成恢复。原批次登记为 `interrupted`。恢复批次同时记录 SQL 1 和 SQL 2，且各成功一次。重复执行返回完全相同的账本。SQL 1 的 SHA-256 为 `277b291927b473f21b0154aeb3f6448f5bc1775b0388ba491f83ed8d7593d46c`，SQL 2 为 `bfbc327dc75b3ff56049ebe3890be5be1b4e2ee4be5134bc05de666eefe811bc`。
- 使用当前执行二进制和上一轮的门户、Hub 及 Runner 复验真实旧库。版本登记后，历史派发返回原运行 `run-1797093667602664000`。浏览器派发 `runner-dispatch-9eceaffd8b88f48655e8ff8de8174af8` 生成运行 `run-1797093676271365000`。真实 Runner `runner-NKOc9iZrPTf0IG7A` 完成执行，产物下载和双节点审批通过，Hub 原任务 `t_76cd9589e5d48f05ae7be5958a695613b0a9a380a32ba05db13d037c442084b0` 进入 `review`。
- 联验入口为 `go test ./cmd/agentflow -run '^TestMySQLExecutionReleaseLifecycle$' -count=1`，用 `MANTIS_EXECUTION_TEST_MYSQL_AUDIT_DSN` 提供全新的本机 `mantis_test_*` 库。团队升级命令见 [部署说明](../../../docs/mantis/team-deployment.md#执行服务与-runner)。

## 2026-12-13 团队归档连接 PostgreSQL 执行库

3.7 通过。通过现有团队打包脚本组装 macOS arm64 归档。执行服务用本轮源码构建，门户、Hub、Runner 与 Gate MCP 使用上一轮验收二进制。归档 SHA-256 为 `af00150763dfe963217c3ccdc59adedd8f5ee70bbcba338836b8632b2eba339c`，93 个文件通过摘要核对。归档内提供三版执行库 SQL 和分权角色脚本。

- 解包后使用真实 PostgreSQL 16.15 `verify-full`、独立的迁移与运行账号、另一份 SQLite Hub 文件和带 `/team/mantis/` 前缀的门户。实际 Chromium 完成会话登录与退出、测试 OAuth 回跳及回跳重放拒绝。只读写入、跨项目写入、撤销项目和撤销 Hub 凭证均返回 403。
- 成员使用项目接入码注册真实 Shell Runner `runner-tIR0XMaHBgSG1gPt`。原派发 `run-1797096296493471000` 取消并保留关联，新尝试为 `run-1797096297409981000`。网页随后派发 `runner-dispatch-8eb81388d3dc259b937bb098fa7ab359`，对应 `run-1797096301741503000`、尝试 1。网页下载并核对产物 SHA-256 `9dfaf6495f4a60fb8adc3e6b9c07269ab4fd493ad7dddceaa913061343561bc5`，批准两个节点后，Hub 原任务 `t_1eafc6bdd070829be6c97bafc8c578f51934a9ffb7a8969b6907e4793fd61658` 进入 `review`。
- 使用 `pg_dump` 和 `pg_restore` 在另外的 PostgreSQL 执行库恢复运行、Runner 事件及二进制分块，复查账本并通过执行 API 读取原派发。详情见 [存储验收](../port-execution-storage-and-sdk/delivery-plan.md#23-postgresql-发布库初始化恢复与团队联验)。
- 另从新初始化库导出发布基线，在目标库恢复后全量复跑团队浏览器脚本。目标库的账本摘要、批次 `35FVDNVWLFUFACZ2FPJ6JIDM42` 及应用时间与源库一致。派发 `runner-dispatch-cea81bd4db9d0525576201fb915165dc` 产生 `run-1797096544920186000`，Runner `runner-7ZwkWCFbbTyiwyvY` 完成后，双节点审批将原 Hub 任务 `t_34fd89b9cc95a13afeba4f385c23ab6b6b64448cc30f5a2e454db8da25a00793` 置为 `review`。产物摘要与首轮一致。
- 复验入口为 [门户浏览器脚本](../../../e2e/mantis/portal-browser.py) 的 `--dispatch-links`。`MANTIS_PORTAL_TEST_EXECUTION_POSTGRES_DSN` 指向已按团队手册初始化的空业务库，并使用独立运行账号。

本轮覆盖 PostgreSQL 团队 Web 制品。后续发布验收仍需复跑桌面与网页共用团队实例、跨引擎数据迁移、灰度回退及容量门禁。

## 2026-12-13 首批 Rust SDK 运行与审批复验

- macOS arm64 本地自签验收包包含当前构建的 Hub、执行服务、Runner 与 Gate MCP。实际 WKWebView 使用 Tauri 原生 Rust 绑定读运行并批准 `review` 节点。Hub 和执行服务各用独立 SQLite。真实 Codex Runner `runner-Xp0o04Yo9sAlR6V6` 对派发 `runner-dispatch-61a3725a279cfa5ba3310b1cae4acd15` 返回 42。运行 `run-1797098318825801000` 成功，原任务 `t_668553e81139ec4097e8ad38c9d84f0fba441d45e819cfe5c625f3cf13267ab4` 经 Hub 审核进入 `done`。回写 `tasks.md` 后摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。关闭和重开应用恢复了本机账号、项目绑定、原运行与审批。无效审批节点被拒绝。
- 桌面首轮使用了缺少单条派发回执接口的旧 Hub sidecar。深链接校验收到 404，审批页无法打开。用当前工作树重建后通过。验收脚本现在在派发生效后立即核对原任务与运行回执，可提前定位同类制品版本差异。
- 团队 Web 在 `/team/mantis/` 的真实 Chromium 上加载 Rust WASM 并完成产物下载和两节点审批。执行 PostgreSQL 16.15 使用 `verify-full`，Hub 使用独立 SQLite。真实 Shell Runner `runner-xax5NgWnThVEVuC5` 执行 `run-1797097451960288000`，原任务进入 `review`。回执详情见[存储与 SDK 交付计划](../port-execution-storage-and-sdk/delivery-plan.md#2026-12-13-首批运行与审批接入)。

上述复验覆盖首批运行与审批操作。5.1–5.6 的身份、项目、全量客户端切换、传输与版本兼容验收仍按原任务继续。桌面包使用本地自签，团队门户使用真实数据库和运行进程。Docker 执行前端阶段的 BuildKit 配置检查通过，镜像完整构建与 Windows 运行留待对应发布验收。

## 2026-12-13 Rust SDK 身份与项目复验

- 团队 Chromium 经 `/team/mantis/` 在密码登录之前加载 `mantis_execution_bg-NEbOTCyo.wasm`。退出清理 HttpOnly Cookie，OAuth 回跳和重放拒绝继续通过。项目 `portal-first` 的描述通过 MUI 保存，成员原值保留，旧成员版本的更新返回 409。Shell Runner `runner-8HGQ7-wnBjLQ_52e` 执行 `run-1797098931127703000`，网页批准两个节点，Hub 原任务进入 `review`。
- 本机 WKWebView 通过原生 Rust 创建账号和项目、保存项目描述。派发 `runner-dispatch-3ed28dd1ce5509826e01a60dff3fa060` 对应真实 Codex Runner `runner-tHlJJDpHOMZYNnTd`。运行 `run-1797099361185424000` 的节点审批和 Hub 审核均通过。原任务 `t_27222e60de81622fd435f67e22ec57efc82187b0de695e2ceddda8c507c0e425` 到达 `done`，清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。重启读回项目描述、同一运行和审批。
- 默认调度的首轮桌面测试处于 macOS 锁屏环境。服务完成 Codex 执行，WKWebView 未继续进入审批。回执查询和两套 SQLite 均正常。复验用临时 Tauri 配置关闭后台节流后，页面在隐藏状态完成导航和审批。正式配置继续使用默认调度。此记录用于可复现的 UI 验收，常规发布包仍按 7.2 实装验收。[Tauri 的后台节流配置](https://v2.tauri.app/reference/config/#windowconfig)

## 2026-12-13 Rust SDK Hub 派发及审核回执复验

- 团队 Web 通过 WASM 提交派发、读取运行回执及审核。Chromium 截断已提交审核的响应后，用原请求 `review-750458b2ee5d005fc15a82b1391b1b6b` 重试。服务保留一条批准记录。派发 `runner-dispatch-2f268f922aec9144024e0b4a76fdacbc` 关联真实 Codex Runner `runner-Lo3lHYamrmyYuGHa`、运行 `run-1797099953098589000`、节点 `gate` 和 Hub 任务 `task_3e164eb6ff3566b527ae909ca0a790152939c4f049b133c3b512743a143e47a1`。成员可派发，无权审核。只读和其他团队无法写入。
- PostgreSQL 16.15 Hub 通过 `verify-full` 连接，执行服务独立使用 SQLite。Rust SDK 复验只更新 `openspec/changes/team-codex/tasks.md` 的 1.1，摘要由 `cd9b0ed71a838e2ce8fc254a7331cc332576abb441171d55d1a96743b8e5ffe0` 变为 `9041afb82de51c2609b204fcdea46f16f40ab65e4bf524a532ba2087462a301b`。原任务 `done` 且 `spec_sync_status` 为 `synced`。重复确认同一文件后待回写列表为空。复验入口为 `portal-browser.py --codex-review`，启用 `MANTIS_PORTAL_RUST_WRITEBACK=1` 和 `MANTIS_PORTAL_DROP_HUB_REVIEW_REPLY=1`。
- 本地 WKWebView 通过原生绑定完成派发和 Hub 审核。独立 SQLite 的 Hub、执行服务和真实 Codex Runner `runner-D_HOLeKquYbWWcIm` 处理派发 `runner-dispatch-c817d7925c2cc447baed9aadd3a8e06e`。运行 `run-1797099921410521000` 和节点审批在重启后恢复。任务 `t_0dda44e63e8508faa0c247f745676ae6212d589cef1a8f4a98f5e4dd503304f9` 为 `done`，清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。此次仍使用锁屏验收配置，桌面文件改写由现有 CLI 执行。

## 2026-12-13 Rust SDK 运行流和范围下载复验

- 带 `/team/mantis/` 前缀的真实 Chromium 加载 `mantis_execution_bg-4CF3_DII.wasm`。中止运行 `run-1797100926825502000` 的首次 SSE 请求之后，浏览器用原遥测和日志游标重连，恢复面板并完成两节点审批。任务 `t_24e9011397c3b89bb78cda802e4e9dc1123471749a82f6398473dad2e9085fc5` 进入 `review`。
- 正式执行 API 下载真实 Runner 生成的 8 MiB 文件。WASM 范围读取返回 `Content-Range: bytes 4194300-4194307/8388608`，内容为 `MANTIS42`。全文与跨分块范围均按原始数据核对。Go 服务测试还验证了过期 `If-Range` 返回完整文件、越界返回 `416`。
- 本地真实 WKWebView 执行 `run-1797100668896850000` 时，通过原生 Rust 读到 SSE 事件。取消后，服务端在批准节点前记录流结束。真实 Codex Runner `runner-TDvwL0uTmLQ4ToST` 完成任务，Hub `done`，回写清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。重启可恢复原审批。
- 本地真实 WKWebView 的第二次运行 `run-1797101124175981000` 由 Runner `runner-hXvbLDb5UWntla7d` 完成。桌面通过 Rust 下载 8 MiB 的 `receipt.bin`，全文 SHA-256 与 Chromium 验收一致，跨存储块的 8 字节内容为 `MANTIS42`。随后批准节点并审核 Hub 原任务，状态为 `done`。重启后恢复项目、连接、运行和审批入口。
- Team Chromium 复验运行 `run-1797101794698344000`，Runner 为 `runner-0ZYn_zv9MwVJX2Qd`。只读成员通过 Rust WASM 收到 SSE 首帧，范围下载返回 `206`。项目所有者移除该成员后，已打开的 SSE 流结束，新连接和重新下载均返回 `403`。原 Hub 任务 `t_f6ada1fa0cdd2a23ea9b07cc50652787d9f3f984bb977f1945f7a730c03ac529` 完成两节点审批后为 `review`。
- SQLite 服务端 HTTP 回归覆盖已开始的下载。读取首块后暂停客户端，撤销成员权限，再放行读取，连接在文件完成前结束。独立用例使用 API Token 连接 SSE，撤销 Token 后流结束，重连返回 `401`。
- 使用同一版加固执行服务更新并自签桌面验收包。真实 Codex Runner `runner-N4sUvOZQMX4ELdtA` 执行 `run-1797101870991783000` 后，WKWebView 完成流取消、8 MiB 全文摘要和范围下载、节点审批及 Hub 审核。原任务 `t_1fa4fd9e2d6b5419db22206e4c59149280116a4781f1f51dcceaee8e1ab7c384` 为 `done`，清单摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。重启恢复运行与审批记录。

### Skills 和 MCP 附件上传

- 团队 Chromium 使用 `/team/mantis/` 下的 Rust WASM，从 MUI 管理页上传 Skills 和 MCP 附件。两类请求均为真实 multipart，读取数据库保存后的文件并逐字节比对。取消尚未转发的替换请求后，原文件完整可读。只读成员通过同一 WASM 绑定发起两种上传，执行服务均返回 `403`。
- 本地自签 WKWebView 使用原生 Rust 上传同一批附件。正文按 128 KiB 分块，发送端等待上一块由 HTTP 请求接收。首块交付后取消替换，原文件摘要保持一致。两个批次同时包含一个零字节文件，均保存并记录在清单中。
- Skills 附件为 8 MiB，SHA-256 为 `43b6c2301287a499282aa9583ab5c5b847ddcba87626412b04846ef84fe7e3e3`。MCP 附件为 768 KiB，SHA-256 为 `c02bcca86b47ca2a9c6be58d9c6ba1da318bf090b430bd9efe1851a182669348`。
- 团队 Web 同轮复验由 Runner `runner-sIdBXbvQU-n93On6` 产出 `run-1797102459547461000`，Hub 原任务进入 `review`。本地真实 Codex Runner `runner-UbZmKtkGLO17WywM` 执行 `run-1797102471514520000`，Hub 原任务 `t_be595b31545f3315df8e649b954a735ba5aadb7e3e98a6a0f15b91784fb84cd8` 为 `done`。原清单回写摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`，重启恢复原任务与审批记录。桌面使用仅用于本次验收的锁屏测试配置。

### 5.4 断线、重放和身份切换

| 场景 | 团队 Web | 本地自签 WKWebView |
| --- | --- | --- |
| 断线和重复事件 | 原连接中止后以 `after=11`、`logsAfter=11` 重连。在真实页面注入带重复日志序号的 SSE 帧。原日志未被覆盖，新日志仅出现一次。 | 两个游标均从 `0` 开始。代理重复发送执行服务的真实首帧并关闭连接。原生连接以 `after=9`、`logsAfter=9` 续传，下一条交付的是审批后更新的运行版本。 |
| 会话切换 | 退出时旧 SSE 请求取消。换账号重新打开历史运行，执行服务返回 `403`，页面隐藏原运行。 | 从实例 A 切到同名项目的实例 B。正在读取的 SSE 和只读取首块的下载被取消。B 的服务日志没有收到旧流和下载请求。 |
| 撤权 | 移除项目只读成员后，已打开的流结束。范围下载和重连均返回 `403`。 | 轮换旧 API Token 后，已打开的流结束，重连与范围下载均返回 `401`。项目成员权限移除后，流结束，重连与范围下载均返回 `403`。重启恢复新凭证，退出后重启不恢复会话。 |
| 二进制传输 | Skills 和 MCP 附件写入后的 SHA-256 与桌面一致。真实 Runner 产物的全文和跨分块 Range 通过。 | 流式上传中途取消，保留原附件。真实 Codex Runner 产物的全文和跨分块 Range 通过。服务端另外验证撤权会中断进行中的下载。 |

团队复验运行 `run-1797103005118716000`、Runner `runner-LCXefkAwm14clNDH` 和 Hub 任务 `t_6f097fa99ec6de3a5d197819cca8a011453279ef40fa8f005710bece0a71c0e2` 均可核对。桌面凭证验收在两套独立执行 SQLite 库和本机执行服务间切换，观察运行 `run-1797103169002207000`。测试代理只在隔离环境重放事件和暂停下载。

5.4 验收通过。6.5 的页面和服务端审批权限矩阵继续单列。

### 5.3 LOOP 设计器

- LOOP 工作台通过共享 Rust SDK 读取项目工作流、模板角色和沙箱，保存草稿、复制、发布，并读取和恢复历史修订。编辑界面保留现有 MUI 组件。恢复后重新读取已保存的修订。Rust 请求保留旧定义中的字段及节点参数。
- 团队 Chromium 经 `/team/mantis/` 使用 WASM 编辑 `portal-first-dispatch`。旧修订提交返回 `409`。网页查看并恢复修订 2，再保存并发布 v2 / r6。复制出的 LOOP 为 `loop-f176b5a731ec49bb271c5c47`。真实 Runner `runner-uOm_qgDqGMHpZhvz` 在 `run-1797103692933442000` 执行 r6，两个节点审批通过，Hub 原任务 `t_5a48ee25529c7ece146e58417026ecff4fc0757f20eb1c2e5c9f2bc49fca8e74` 进入 `review`。
- 本地自签 WKWebView 在设计页面保存并发布 `local-codex-1d59d8256f9c3ab8cd1d642c` 的 v3 / r6。通过原生绑定复制为 `loop-5b55206ab721ecb47cb17c8d`，查看并恢复拷贝的修订 1，读回的节点图一致。真实 Codex Runner `runner-HPlpUvj30L_27_Mx` 在 `run-1797103715246642000` 执行原 LOOP r6。节点审批及 Hub 审核后，任务 `t_953afcf680af8924d1830155c480e845f72f2299da848d85cbd13b294e1348f5` 为 `done`。原清单回写 SHA-256 为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`，重启后恢复运行和审批。

5.3 的 LOOP 设计器工作流接口已迁移。

### 5.3 聊天工作台的浏览器接口

- 执行服务在 `/chatbot/` 托管原有聊天工作台。Chromium 使用 HttpOnly Cookie 加载 Rust WASM，读取模型和会话，以 HTTP 202 发起生成，并通过 SDK 生成的同源事件地址接收 `text/event-stream`。真实 Codex Runner `runner-zqgkHAZ6erQ-1moE` 完成会话 `chat-ef5f4e182d7b10b550efefd5c6d52e10` 的生成 `afdnj0hxv0fc8o`，刷新读回同一回复。
- 同一会话第二轮在页面点击停止。请求携带原生成 ID `afdnj0i0luo2hs`，服务返回 HTTP 200，最终状态为 `cancelled`。浏览器无 JavaScript 执行错误。
- SDK 覆盖模型读取、会话列表和详情、保存、删除、标记已读、改名、沙箱选择、分叉及生成发起、轮询、订阅和取消。原聊天工作台与旧 LOOP 助手共用绑定。真实 Runner 复验覆盖原聊天工作台。
- Rust SDK 45 项单测及聊天前端 583 项测试通过。Docker 的聊天构建阶段通过 BuildKit 配置检查。

### 5.3 团队门户内的聊天工作台

- 在 `/team/mantis/` 的执行导航打开聊天，保留 Hub 项目及原执行站点。真实 Codex Runner `runner-kwaJwjsRR0iAmykl` 在 `portal-first` 完成会话 `chat-3b16bd8b17bc6e60c5157d7ce622b674` 的生成 `afdnj0rhvaies0`。WASM 资源、会话请求和 SSE 全部经过门户前缀，执行端沿用路径限定的 HttpOnly Cookie。
- 刷新聊天链接保留回复。在 Hub 切换到 `portal-second` 后，聊天只展示目标项目的历史，以目标项目读取原会话返回 HTTP 404。打开原链接恢复首项目会话。退出执行身份后，聊天框关闭，旧生成地址返回 HTTP 401。
- 复验命令为 `portal-browser.py <binaries> <gateway> <web> --chat`。团队部署使用现有执行进程提供聊天渲染器，门户的 Hub MCP 和执行 MCP 保持各自的路由。

### 5.3 本地 Tauri 窗口内的聊天工作台

- 自签 macOS 测试包将聊天渲染器随桌面资源分发，使用当前执行连接的原生 Rust 请求和流式读取。测试配置为验收期间关闭 WKWebView 后台节流。正式配置沿用默认调度。
- 在原窗口登录本机执行账号，从 Hub 的 `desktop-chat-proof` 项目进入聊天。真实 Codex Runner `runner-iA8Od_7eH9QDCVWd` 完成会话 `chat-8fb693c9bf571449f84d5798d2d2b016` 的生成 `afdnj0urzaqzx4`。WKWebView 显示真实回复，Go 执行服务记录创建生成的 HTTP 202 和 SSE 响应。切换至运行页，再打开原聊天链接可恢复同一回复。

### 5.3 聊天附件

- 团队 Chromium 经 `/team/mantis/` 上传 PNG 和文本附件，真实 Codex Runner `runner-5pmZAgswnaXKS612` 完成会话 `chat-b3045328f5a429826511fd850e0ff4c1`。刷新仍能打开图片和文本。下载文本附件 `68acd588cd0ac18ecbe3ea2bd07dd4bd`，与上传字节一致。
- 自签 macOS WKWebView 使用原生 Rust 分块上传两份文件，真实 Codex Runner `runner-5Qg3ibFESYj_-ng4` 完成会话 `chat-2d2b95acefdeec1e5f2ce14c74404ede`。从原会话链接打开图片缩略图、原图和文本预览。点击下载后，在临时验收下载目录读取 `mantis-chat-proof (1).txt`，同名原文件保留。桌面正式构建将文件写入系统下载目录。
- 两端保存的文本均为 31 字节，SHA-256 为 `46639dacc20ddc558c93a80b4374fb7ed1c4017b1bcdb39b28970841c4bf1ef4`。两端的 PNG 原件也与上传字节一致。
- 无项目成员身份的账号上传返回 HTTP 403，直接读取他人附件或读取尚未写入会话的草稿附件返回 404。原有只读会话链接允许查看该会话已发送的附件，退出后附件地址返回 401。

### 5.3 嵌入的 LOOP 编排助手

- 团队 Chromium 在 `/team/mantis/` 从 MUI 画布打开助手。真实 Codex Runner `runner-ow_jwWmqqyEmbHE_` 使用当前项目与未保存的画布，完成会话 `chat-3d7dcb59dd5c559fbfdc79a4c7f0a99f` 和生成 `afdnj1jkrub5qg`。WASM 收到 SSE 并提出新增审批节点 `assisted-review`。确认只更新画布，保存才生成修订 3，随后通过页面发布修订 4。原 `gate` 节点和未保存说明均保留。
- 自签本地 WKWebView 在同一个 Tauri 窗口使用原生 Rust 调用模型、生成和事件流，真实 Codex Runner `runner-osDpArMNERVc0sDP` 完成会话 `chat-74487684636f0c9384eee5cae23d21b9` 和生成 `afdnj1jyt7f30w`。确认建议后仍未写入服务端，点击保存才生成 `native-designer-flow` 的修订 2。重新打开助手可看到原建议，画布不会再次应用。
- 团队和桌面均使用项目对话的默认执行机器及其可用模型。团队 Web 将已有会话用于另一个 LOOP 时返回 HTTP 409。针对无连线 ID 建议的服务端回归验证了生成唯一 ID 并保留已有 ID。
- 团队复验命令为 `portal-browser.py <binaries> <gateway> <web> --designer`。桌面使用验收包暂时关闭 WKWebView 后台节流。5.3 的剩余管理 API 与兼容入口保持开放。

### 5.3 Runner 和资产目录管理

- Runner 管理、执行器目录、沙箱、Agent 角色与修订、规则、Skills 和 MCP 定义的 JSON 操作使用同一套 Rust SDK，由 OpenAPI 生成路由绑定。团队 Web 使用同源 WASM，本地 Tauri 使用原生桥接。默认 Runner 选择器按服务端的项目共享授权显示机器。
- 团队 Chromium 经 `/team/mantis/` 验证真实 Codex Runner `runner-9XPIQnGlRX3bFTVv`。管理员保存并发上限 0，将机器共享给 `portal-first` 后设为项目默认，保存关闭特权沙箱返回 HTTP 204，真实 Codex 运行环境检查返回 HTTP 200。团队网页创建、读取并删除测试沙箱、规则、Skill 和 MCP 定义。
- 项目成员创建 Agent 角色 `asset-63f77fda60dc28c027743f1d`，修改提示词后通过页面恢复修订 `agent-asset-63f77fda60dc28c027743f1d-1-0-1797108687130705000`。只读成员可查看角色，页面隐藏写入入口。通过 WASM 尝试修改角色和其他成员的 Runner 时，两项均返回 HTTP 403。
- 本地自签 WKWebView 在同一 Tauri 窗口将在线 Runner `runner-1P9NFJKbfkv5AhIX` 的并发上限保存为 0，并创建原生沙箱 `asset-d09e64fdcff6d76f6b07c747`。通过执行服务重新读取两项结果。验收期间关闭后台节流，随后恢复默认配置并重建生产客户端。
- Web 复验命令为 `portal-browser.py <binaries> <gateway> <web> --execution-admin`。其余管理页面和旧入口仍有迁移和复验工作。

### 5.3 Skills 与 MCP 文件下载和删除

- Skills 与 MCP 文件下载、删除经 OpenAPI 生成绑定，与已迁移的上传共用 Rust SDK。文件夹和文件名分段编码。Rust 契约测试覆盖多级路径和无效相对路径。
- 团队 Chromium 在 `/team/mantis/` 通过 WASM 上传、下载并删除 `references/验收 #100%.bin`。下载内容与原始 5 字节一致，SHA-256 为 `efd3c19eb4a0fc907156410cf3c2258692ba723f9871de3598f150ec3f2525a8`。Skill 下载取消后可以继续操作。两种资产删除响应均为 HTTP 200，再读返回 HTTP 404。重新读取同一资产的其他文件，字节与上传内容一致。
- 本地自签 WKWebView 在同一 Tauri 窗口用原生 Rust 下载并删除 `wk-skill-asset` 和 `wk-mcp-asset` 的多级文件。下载目录已有同名文件时，两次均以 ` (1)` 命名保存并保留原文件。实际读取两个下载文件，SHA-256 均与 Web 一致。删除后从执行服务重新读取，均返回 HTTP 404。
- Web 复验使用 `MANTIS_PORTAL_VERIFY_ASSET_UPLOAD=1 portal-browser.py <binaries> <gateway> <web> --dispatch-links`。SDK 50 项单测、Go OpenAPI 与文件接口测试通过。其余管理 API 和旧入口保持开放。

### 5.3 权限与凭证

- 项目凭证、个人 API Token、个人模型配置和平台管理员名单使用 OpenAPI 生成的 Rust 路由绑定。原生客户端与浏览器共用请求结构。变量改名时，省略凭证值会保留已存值，显式空值仍按服务端规则处理。签发和列表响应带 `Cache-Control: no-store`。
- 团队 Chromium 经 `/team/mantis/` 创建、改名和删除项目凭证 `HELzERw0gJv7aLox`。成员能读脱敏元数据，尝试删除返回 HTTP 403。只读成员读取返回 HTTP 403。个人 Token 仅在签发响应中显示。其他账号尝试撤销返回 HTTP 404，持有者撤销后以旧 Token 访问返回 HTTP 401。另验收了个人模型配置的密钥保存与清除、管理员授权和撤回。复验同时通过真实 Codex Runner `runner-fEx9eEj8vgScbOna` 的运行环境检查。
- 本地桌面启动时自动配置独立的项目凭证加密密钥种子。macOS 使用当前数据目录对应的钥匙串项。自签 WKWebView 在同一窗口完成凭证 `IvOrcAWyN9mw_1Od` 的创建和改名，以及个人 Token 签发和撤销。重启后，用原凭证改变量名且省略值仍可保存，证明密钥能解密原记录。随后删除测试凭证并读回确认。
- 团队复验命令为 `portal-browser.py <binaries> <gateway> <web> --execution-admin`。Rust SDK 52 项单测、Go OpenAPI 和权限相关测试通过。此次本地密钥实测覆盖 macOS，Windows 的发布验收按原计划继续。

### 5.3 调度、协作空间与运营概览

- 对话偏好、协作空间列表和创建、调度配置与历史、进化概览和用量查询已接入共享 Rust SDK。需求触发调度可优先执行需求绑定的 LOOP，仍须选择默认 LOOP 作为未绑定时的兜底。Web 和桌面调度历史会在运行过程中刷新。
- 团队 Chromium 经 `/team/mantis/` 保存对话偏好，成员创建协作空间 `room-dnj2hfe1mjw8-VnE8B96EQiUg8pHP`。只读人员可查看空间，创建请求返回 HTTP 403。验证了进化概览及来源为 `external` 的用量查询。
- 团队网页创建并手动触发 AI 调度 `asset-6e57b1d00d8517dbdae74dcd`。真实 Codex Runner `runner-MZoJmfwQbE3hKYrx` 完成会话 `afdnj2hg27jao8`，执行记录 `cb896d6eca7dac8e59fd5995b192dcb3` 为 `success`。网页启用并停用调度后，原提示词和执行人绑定保持一致。只读人员可查看历史，启用和触发均返回 HTTP 403。
- 本地自签 WKWebView 在同一窗口保存对话偏好，使用原生 Rust 调用创建和手动触发调度 `asset-455d6e6f34c6aeb24d906b84`。真实 Codex Runner `runner-7a9bF7oeBneJ6fBK` 执行会话 `afdnj2gb2hy9q8`，历史显示 `success`，服务端执行记录 `66b4627201262074d46ef6994a8a75ce` 与工作台一致。会话数据核对了任务来源和 Runner ID。
- 团队复验命令为 `portal-browser.py <binaries> <gateway> <web> --execution-admin`。Rust SDK 55 项单测、Go OpenAPI 与调度相关测试、双端构建通过。机器人、外部集成、平台设置和旧入口仍待迁移。

### 5.3 机器人、外部集成与平台设置

- 新版管理页的通知机器人、个人知识源、外部集成、对外地址和成员账号使用 OpenAPI 生成的 Rust SDK。前端管理页的通用直连 HTTP 辅助函数已移除。工蜂授权入口和 OAuth 完成页保留团队门户前缀。知识源 OAuth 回调按部署配置使用含前缀的公开地址。
- 团队 Chromium 在 `/team/mantis/` 创建、改名和删除停用的 WeCom 机器人 `bot-yoJ7c5Cl_hWNh14h`。编辑沿用配置版本且保留已存凭证，响应无明文。普通成员删除他人机器人和只读成员访问目标会话均返回 HTTP 403。通过本地 Obsidian 测试服务读到知识源 `obsidian-aWyiWXJfTsJzv41o`，其他账号删除该知识源返回 HTTP 404。
- 团队门户配置 GitHub OAuth Client ID、更新同步间隔至 600 秒、设置并清除对外地址，并创建和重置测试账号 `4` 的密码。旧密码登录返回 HTTP 401，新密码登录成功。工蜂授权入口返回 HTTP 302，使用模拟提供方地址。知识源回调拒绝无效状态，仍可打开门户前缀下的完成页。GitHub 设备授权协议另外通过了 Go 测试提供方的断言。
- macOS 自签 WKWebView 在同一 Tauri 窗口创建、改名停用机器人 `bot-izoQ_uvr6Ppr3Jbf` 并设置和清除对外地址。执行库确认机器人凭证使用新生成的桌面密钥密文保存。读取与编辑界面只显示元数据，最后删除测试机器人。该密钥与项目凭证密钥分开存放，执行沙箱环境会移除机器人密钥变量。
- 团队复验命令为 `portal-browser.py <binaries> <gateway> <web> --execution-admin`。Rust SDK 57 项单测、Go 门户及权限相关测试、本地 Tauri 和团队 Web 构建通过。真实外部授权回调、通知实际送达和兼容旧入口仍需按对应场景复验。

### 5.3 兼容工作台的共享 Rust SDK

- 独立执行站点的旧工作台通过执行包内同一套 Rust WASM 查询身份、启动数据、项目、LOOP、运行、日志、产物、遥测和模型，提交运行与节点操作。旧页面布局和书签保留。服务同时嵌入绑定 JavaScript 和 WASM，两个资源共用一个内容版本。Go 测试验证资源成对发布、缓存类型、页面 CSP 范围和旧资源版本拒绝。
- 真实 Chromium 连接隔离的 SQLite 执行服务，使用 HttpOnly 会话打开旧书签，经 WASM 保存、发布和删除 LOOP，读取修订和模型目录。模型目录请求保留显式刷新参数。通过发布开关回退旧页面后，点击审批使 `portal-first` 的运行 `run-1797112377400712000` 和原节点 `gate` 进入 `succeeded`。旧页面读取日志并验证导出接口。预览所用的 `decision.md` 字节与浏览器实际下载的文件均为 SHA-256 `f099b686c929ee8691d7c1a082969900a66252ce456fb6ddc8a4c8bf1dc7c887`，与服务端记录一致。
- 只读成员审批为 HTTP 403。客户端网络中断时，本次审批只发出一次请求。恢复后由用户再次点击完成审批。退出后运行详情返回 HTTP 401，过期 Cookie 打开旧书签时跳转至登录页。
- 复验入口为 `portal-browser.py <执行程序目录> --legacy-sdk`，已纳入平台 CI 配置。旧工作台 484 项测试、Rust SDK 57 项单测及 Go 静态入口和 OpenAPI 测试通过。此次使用人工门禁验证旧入口。高级管理、实时流、部分上传下载和独立协议页面继续按 5.3 及存储 SDK 3.4 迁移。全量直连规则继续按 5.5 验收。

### 5.3 兼容工作台的运行流与评测流

- 带前端资产的执行包将兼容工作台的运行流、评测流及评测读写操作接入从 OpenAPI 生成的 Rust 路由。运行流复用 MUI 的 SSE 解码、两个续读游标和去重逻辑。Go 验证绑定、WASM 和流模块共用一个内容版本。
- Chromium 和真实 SQLite 执行服务使用 `portal-first` 的运行 `run-1797112997832338000`。测试先回放两遍来自真实服务的同一帧，再结束该连接。浏览器使用 `after=8` 和 `logsAfter=8` 向原服务重连，页面日志和遥测各保留一份。离开运行页后连接被取消。移除只读成员后，已打开的流结束，重连返回 HTTP 403，停止状态轮询。所有这些请求由共享 Rust WASM 发起。
- 评测使用 `portal-second` 的运行 `run-1797112997840735000`。SQLite 夹具先写入运行中的评测记录，再写入完成结果，模拟浏览器连到没有该评测执行进程的节点。旧页面保持原评测 ID，重连后显示已保存的结论。此验收覆盖评测传输与恢复。
- `--legacy-sdk` 同一复验命令包含上述场景。旧工作台 484 项测试、Rust SDK 58 项单测、Go 评测与 OpenAPI 回归通过。部分文件传输、高级管理、独立协议页面和完整直连检查继续验收。

### 5.3 需求与本机工作流初始化

- 需求的列表、详情、关联运行、创建、编辑、关闭、重开、删除和派发通过 OpenAPI 生成的 Rust 路由。运行弹窗的 Runner 选择和本机初始化工作流时的沙箱、角色保存复用现有绑定。网页授权码兑换使用请求体，团队门户保留自己的配置与会话读取入口。
- 独立 MUI 的 Chromium 用例核对项目需求列表和详情、关联运行、编辑、关闭后重开、创建后删除。浏览器记录证明这些请求和 Runner 选择使用 WASM。真实 Runner `runner-rHkjNuap0YskNyEA` 完成运行 `run-1797113924643301000`，原节点经打回进入第二次执行，随后网页批准。旧工作台也在真实 SQLite 服务实测需求创建、分页读取、编辑、关闭、重开及删除。
- 团队 Chromium 在 `/team/mantis/` 验证账号会话建立及清理、门户授权回跳 `run-1797113969314722000` 和重复回调拒绝。只读、跨项目写入、项目撤权和 Hub 凭证撤销均返回 HTTP 403。
- Rust SDK 59 项单测通过。授权码只出现在兑换请求体的约束经 Rust 单测验证。此次浏览器证据覆盖队列与需求界面，本机初始化按钮和真实身份提供方回跳保留专项验收。

### 5.3 兼容工作台的 Runner 与资产文件

- 旧工作台的 Runner 列表、默认设置、并发上限、共享范围、运行时设置、维护和模型目录请求接入共享 Rust WASM。请求支持 `mine=1`、项目筛选、维护提供方、只查询状态，以及只更新运行时登录方式。账号模型的查询和保存由 OpenAPI 生成路由。
- Chromium 在真实 SQLite 服务上核对 Runner `runner-uMNKBhy8ClM5eRp5` 的个人列表、项目共享、`runLimit=0`、项目默认模式 `auto` 和模型探测拒绝。只读账号修改并发上限或发起运行时检测均返回 403，未启用的模型提供方探测返回 409。
- 兼容入口的 Skills 和 MCP 文件上传、预览、下载地址和删除复用现有 Rust 绑定。浏览器验证了 `reference/验收 #100%.bin`、零字节文件、只读删除拒绝和取消 Skill 替换后保留原内容。文件 SHA-256 为 `dc2b48c50680eed5ac396a41097571705549d2ec6f9e9ef26bb1a40b5511f99b`。同轮从旧书签打开 `run-1797119690208756000`，复验灰度回退、审批及 SSE 重连。
- CI 兼容页测试使用真实 Runner。清单更新为 407 种调用形态、224 项 OpenAPI 合同和 160 项生成的 Rust 操作。在隔离目录注入资产直调、重复回退和传输别名，三种变更均被检查拒绝。Rust SDK 62 项单测和旧工作台 484 项测试通过。
- 团队 MUI 回归使用同一版执行服务。Runner `runner-ALDl6KIT8uTrh_Fh` 执行 `run-1797119705993297000`，原任务进入 `review`。团队门户前缀下分别验证 8 MiB Skills 和 768 KiB MCP 文件、相同路径和摘要、只读上传返回 403，以及撤权后原 SSE、下载及审批继续遵守项目权限。

[兼容工作台 Runner 与资产回执](legacy-runner-assets-receipt.json)

### 5.3 聊天引用、运行遥测与工作区差异

- 聊天工作台通过共享 Rust 合同查询项目引用、需求详情和运行上下文。OpenAPI 记录引用搜索的项目、运行、类型、关键词及分页参数。工作区摘要、完整差异和指定文件差异保留原权限与不可用状态。遥测保留游标、节点、适配器和展开选项。
- 团队 Chromium 在 `/team/mantis/` 内用 WASM 搜索含中文、加号和百分号的需求，原项目和查询字符均保留。真实 Codex Runner `runner-osNCGDIdIdtQ94mE` 完成生成 `afdnj5yx9hzzo8`，刷新可读回同一会话。随后在独立 `/chatbot/` 入口通过同一 WASM 合同找到同一个需求 `issue-1797120273754289000`。
- 本地自签 WKWebView 在原窗口完成项目引用搜索。验收记录实际从聊天 iframe 进入原生操作。在 `desktop-chat-proof` 中显示需求 `issue-1797120231451893000`，真实 Codex Runner `runner-rmpfzXfX-Fd9XITW` 完成生成 `afdnj5ydk2p0mo`，离开聊天再返回可读回原会话。
- 兼容工作台的 Chromium 回归使用真实 SQLite 和运行 `run-1797120114477842000`。核对全局引用分页、不匹配的项目与运行组合返回 403、带 `expanded=true` 的遥测，以及 Git 工作区文件 `context +100%.txt` 的原文、修改后正文和完整差异。
- API 清单从源码解析聊天会话和工作区 URL，现登记 407 种调用形态、226 项 OpenAPI 合同和 163 项生成的 Rust 操作。隔离测试确认新增工作区裸调用和引用页面传输别名被拒绝。Rust SDK 63 项单测、聊天 583 项测试及 Go 的 OpenAPI 和工作区回归通过。

[聊天上下文双端验收回执](chat-execution-context-receipt.json)

### 5.3 聊天启动和兼容登录页

- 聊天启动时的登录态、项目、用户、沙箱、助手偏好、Runner 列表和默认 Runner 读取使用共享 Rust SDK。会话默认 Runner 查询保留 `conversation=1` 和当前 `projectId`。团队门户和独立 `/chatbot/` 使用 WASM；Tauri 主窗口内的聊天 iframe 使用原生绑定。
- 真实 Chromium 验证团队门户刷新、`portal-first` 和 `portal-second` 切换及独立聊天。每个入口均观察到七类 SDK 请求。团队 Codex Runner `runner-djX_SpObmJq4i28e` 完成生成 `afdnj67jslubzs`，刷新恢复原会话。本地自签 WKWebView 记录七类原生操作，Codex Runner `runner-YOK-AwI4HdTp3qV-` 完成生成 `afdnj65reqxjnc`。
- 兼容页 Chromium 回归对运行 `run-1797120786089200000` 验证旧书签和回退。会话过期后进入 `/login.html`，注册状态、密码登录和注册均经版本化 Rust WASM。错误密码显示本地化反馈并返回 HTTP 401，成功登录和注册保存 HttpOnly Cookie。Go 回归覆盖有 WASM 资源和源构建回退的 CSP。
- 平台工作流增加 `--chat-bootstrap`，使用真实 Runner `runner-b_IwwSX5AQqMuaJQ` 完成团队、独立、刷新、项目切换和需求引用复验。该命令在本机通过，可直接在 CI 执行。完整对话另由真实 Codex Runner 验收。
- 前端清单登记 409 种调用形态、226 项 OpenAPI 合同和 164 项生成的 Rust 操作。隔离测试拒绝新增直调密码登录、重复回退或引入传输别名。Rust SDK 63 项单测、聊天 583 项测试和兼容登录反馈测试通过。

[聊天启动与兼容登录验收回执](chat-bootstrap-legacy-login-receipt.json)

### 5.1 本地 Tauri 首批 Rust SDK 验收

- macOS arm64 自签验收包在真实 WKWebView 中使用原生 Rust 完成会话、项目、任务派发、运行读取、节点审批和 Hub 审核。Hub 与执行服务各用独立 SQLite。Codex Runner `runner-c1wr30EiZTUuMJZG` 执行 `run-1797118907898822000`，派发键为 `runner-dispatch-68c455baa73e58b5dc50c9c10796106c`。原任务 `t_0652254e5c7ae42b69d7adf4c581c1b907855492b0f9f33a2d0911650ad24506` 进入 `done`。
- Owner 从该任务详情进入回写。错 Git 远端被拒绝。原仓库的另一工作区存在已编辑条目时，Hub 留存冲突回执，文件字节保持原样。正确工作区只勾选当前获批的 1.1，保留未审核的 1.2 和 CRLF，SHA-256 为 `d2426e638c7661903fdc01604a27232056500d500dd0612ac4d98e53e31de162`。确认记录包含仓库、相对路径、任务和摘要。关闭后重新启动，原项目、运行、审批和回写状态均可读。
- 原生 Rust SDK 负责读取当前获批版本及提交确认。文件写入复用现有 Go 清单处理器的仓库校验、指纹校验和原子替换。文件处理进程经 stdin 收到文件坐标和条目信息。Owner 凭证保存在原生进程，团队窗口沿用 WASM 和团队凭证。
- 在第二套自签验收包的 Hub 上注入一次断连。真实 Codex Runner `runner-ccccokJ9tuJqPE6w` 执行 `run-1797118958428294000`。首次回写确认在 SQLite 提交并返回 HTTP 200 后丢弃响应。真实 WKWebView 经原生 SDK 重试 `writeback-ff6e9656fe1941b4d126b55c4c54f117fe2a76f157b62949138e5315e4c22cc2`，两次请求和服务回执一致，数据库保留一条成功确认。故障注入只存在于临时验收包。Rust SDK 61 项单测及 Go CLI 和清单模块全部测试通过。带前缀的团队 Web 回归通过。

[桌面原生回写验收回执](native-checklist-writeback-receipt.json)

### 5.2 团队 Web 首批 Rust SDK 验收

- Chromium 在 `/team/mantis/` 通过 `mantis_execution_bg-CDC7VFSn.wasm` 登录并获取看板初始化、任务详情及执行项目。登录 Cookie 具备 HttpOnly 和门户路径限制。错误密码在登录界面显示 HTTP 401 对应的提示。撤销成员后，原审批深链接、SSE 重连和范围下载返回 HTTP 403。提交旧成员版本时，成员编辑窗口显示 HTTP 409 对应的冲突提示，原名单保留。
- 验收暂停派发请求并将浏览器时钟推进到 30 秒以后。界面显示 SDK 超时提示，执行服务无新运行。再模拟服务已提交、浏览器丢失回执，连续重试使用同一份派发请求。真实 Runner `runner-sYTw5gP-ePHg-ZDg` 最终只生成一个新运行 `run-1797118197830523000`。批准两个节点后，原任务 `t_5e03802b595ecf7d9d68cb2ceb953b235c19ff7e4875fc03f21952ca4b1c73c5` 进入 `review`。
- 独立团队验收使用 PostgreSQL 16.15 Hub，数据库连接验证 TLS。真实 Codex Runner `runner-4krvQ8tck1dsGiQb` 在 `run-1797118084228830000` 返回 42。管理员在真实浏览器批准节点和原 Hub 任务，任务为 `done`。原仓库清单由 Rust SDK 验收进程回写，只有 1.1 被勾选，重复确认一致，SHA-256 为 `9041afb82de51c2609b204fcdea46f16f40ab65e4bf524a532ba2087462a301b`。浏览器通过任务详情读取回写状态，清单文件由具备工作区访问权限的一端写入。
- 同轮 macOS 自签 WKWebView 通过原生 Rust 绑定创建项目和打开任务。真实 Codex Runner `runner-SiZh7IPFEj4yK8AM` 执行 `run-1797117915681463000`，本机节点审批与 Hub 审核均完成，重启恢复原记录。该轮使用既有 CLI 回写本地文件。

[首批 SDK 双端验收回执](sdk-first-batch-receipt.json)

### 5.5 调用清单和 CI 门禁

- [前端 API 清单](../port-execution-storage-and-sdk/frontend-api-inventory.json) 生成 406 种调用形态和 222 项 OpenAPI 合同，涵盖 SSE、二进制传输、上传及会话字段。平台 CI 配置检查该清单与 158 项生成的 Rust 操作，同时运行回退页和真实 Runner 的 MUI 浏览器用例。
- 在隔离工作区注入 MUI 裸 `fetch` 和 `window.fetch` 别名、新增未登记的旧页调用，以及删去一个已生成 Rust 操作。三种变更均使检查失败。动态路由归属和其余兼容入口的完整迁移继续按 5.3、5.5 与存储 SDK 3.4、3.5 验收。
- 平台工作流增加带部署前缀的团队门户真实 Runner 验收，覆盖 WASM 看板、身份、项目、错误反馈、派发原请求重放、审批和产物。相同测试参数已在本机通过。GitHub Actions 上的首次运行留待推送后核对。

### 5.6 双向发布兼容与协议拦截

[发布兼容回执](release-compatibility-receipt.json)记录上一份团队门户、当前候选门户、旧 MySQL 执行服务及当前执行服务。当前候选团队归档 SHA-256 为 `f1c5c4f265f3115703abd1e4a2c4bec3206171daa8df41741fb653e908116eef`，解包后校验 95 个文件。旧执行库先停用再导出。候选执行服务运行在已通过发布 SQL 002 审计的独立恢复库。两端用真实 Chromium 登录同一前缀门户。

| 组合 | 实测结果 |
| --- | --- |
| 当前门户与旧执行服务 | 协议 1，OpenAPI 1.0.0。读取原运行、Hub 任务和产物。带节点版本的审批返回 HTTP 200。旧服务保留审批事件与产物，结构化审批人字段为空。 |
| 上一份门户与当前执行服务 | 协议 1，OpenAPI 1.0.0。复用原 HttpOnly 登录会话，读取同一运行和附件。审批返回 HTTP 200，当前服务记录审批人、尝试 1 和重做版本 0。 |
| 当前 Tauri 原生预检与两代门户 | 对两代门户分别以受信验收 CA 通过实际 HTTPS 预检。不受信 CA、主机名不匹配及协议 2 均被拒绝。 |

当前门户在版本缺失或为 2 时显示错误和「重试」。在真实浏览器中替换元数据响应复现两种情况，阻断期间未发出会话、登录和其他业务请求。恢复协议 1 后从同一页面重试，完成真实登录、项目设置更新、退出和撤权。上一份归档与当前候选的执行 OpenAPI 文件摘要分别为 `3a947726344262e36d1590ee2fed135a28755fda2fd798b92ce08f2ac2e05778` 和 `32985cac912b6135b82b2a49295a0df74416f1ff2a70eefa34e4b6319bc46b09`。兼容范围和部署操作见[团队部署手册](../../../docs/mantis/team-deployment.md#门户兼容与灰度回退)。

### 6.5 审批权限、旧深链接和撤权

使用 5.6 同一候选团队归档和真实 Chromium、WASM、SQLite Hub 与执行库及 Terminal Runner。只读账号使用独立的 Hub 项目凭证，在原审批深链接打开运行 `run-1797116331104698000` 的 `other-gate`。刷新后仍能读到等待审批的节点，页面没有「批准节点」操作。实际提交该节点和版本时服务返回 HTTP 403，节点仍为 `waiting_approval`。

同一只读账号在执行项目撤权前收到活动 SSE 的第一帧，产物范围读取返回 HTTP 206。撤销执行项目成员资格后，原 SSE 结束，使用旧游标续读和重新下载均返回 HTTP 403。刷新同一审批深链接后，门户显示当前账号无项目权限，原运行检查和再次提交审批均返回 HTTP 403。新派发运行 `run-1797116334696516000` 仍由有权账号审批，Hub 原任务进入 `review`。

结合 4.4 的真实 Chromium/WKWebView 只读审批对比，以及「团队 HTTPS 预检、会话过期与撤权」中的 WKWebView 旧链接和会话复验，记录权限覆盖。[候选制品验收回执](release-compatibility-receipt.json)

### 6.6 双端候选制品端到端回执

[双端端到端回执](release-e2e-receipt.json)收录制品和服务版本、执行实例、拓扑、任务和审批标识。团队候选包 SHA-256 为 `1dff213209339075ce48ac7ddc688c3d0b1e97be52652fa1d2ce1b660530b9df`，解包后 95 个文件通过校验。使用该包复跑 5.6 双向兼容、7.3 灰度回退和 6.5 只读审批与撤权。关系库恢复以 7.1 回执为依据。

| 路径 | 任务、运行与清单 |
| --- | --- |
| macOS 本机 | 正式自签 DMG 验证独立 Hub 和执行 SQLite 的安装、启停及终端 Runner。使用同批 sidecar 的独立 WKWebView 验收包，由真实 Codex Runner 执行 `run-1797114466408730000`，实际原生 IPC 通过节点 `review`、Hub 审核和原清单回写，摘要为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。重开后读回同一运行和审核。 |
| 团队 Web | 从修复后的归档启动真实服务。Chromium 完成派发 `runner-dispatch-64209d5befa0b94942f59155e52a95c2`、节点 `gate` 与 Hub 审核。Codex Runner 运行 `run-1797117278319983000` 返回 42，原任务进入 `done`。 |
| 团队 Web 与 Tauri | 同一候选包连接 PostgreSQL Hub。网页派发 `runner-dispatch-7e1ed1c45273af508c576e30262b7a54`，真实 WKWebView 通过 HTTPS 批准 `run-1797117203925134000` 的原关卡。网页读回审批人、尝试 1 和重做版本 0。Tauri 另外向同一个 Codex Runner 派发 `run-1797117233489843000` 并读到待审批状态。 |

两次团队闭环都用 Rust SDK 对账 Hub 审核的丢失回执，只回写原清单 1.1。前后 SHA-256 为 `cd9b0ed71a838e2ce8fc254a7331cc332576abb441171d55d1a96743b8e5ffe0` 和 `9041afb82de51c2609b204fcdea46f16f40ab65e4bf524a532ba2087462a301b`。浏览器角色、撤权、活动 SSE 和产物范围读取单列实测。OAuth 回跳使用本地身份提供方夹具。桌面自动点击由独立验收构建执行，实际 IPC、WKWebView、Hub 和 Runner 均参与运行。

### 7.1 历史备份升级、恢复与拒绝启动

使用与 macOS 发布验收相同的 Hub 和执行二进制，在单台 macOS arm64 主机上创建隔离数据库。启动验证只在回环地址进行。[数据库恢复回执](database-recovery-receipt.json)保存原备份摘要、服务二进制摘要、迁移历史、业务记录摘要及启动拒绝结果。

- **Hub SQLite。** 从 SQL 009 的历史数据夹具恢复副本，由 Hub 升级到 062。核对 62 条迁移的文件、SHA-256、来源与记录时间，最早九条保留原值。SQLite 账本按迁移留存记录时间。使用 `db-backup` 和 `db-restore` 重新恢复后，HTTP 读回同一 `baseline` 项目下的两项原任务。已批准任务仍为 `done`、尝试 1，下游任务仍为 `todo`、尝试 0。改单独副本里的 SQL 009 摘要后，服务进程在监听前退出。
- **MySQL 执行库。** 在原生 MySQL 8.4.13 上恢复 `old-execution-backup-v5.sql`，版本 0 无法启动。用显式 `upgrade` 将账本登记到版本 2，完整比较前后的六条运行、十二条运行节点、四个派发键、三个产物分块和二十一条 Runner 事件。独立副本重新执行 DDL 流程，先提交 `run_telemetry.adapter`，再用第二连接的真实锁阻塞 `run_logs.level`，终止升级进程。服务拒绝启动。续跑将原批次 `XNYWILA7REPBYO6R56N452A5YJ` 标为 `interrupted`，批次 `6GWI6QB7ESDTAQARTKMYFGXLJ5` 完成两条 SQL。重跑升级和恢复升级后的逻辑备份得到相同版本、批次、摘要及应用时间。执行 API 读回原运行 `run-1797092481061264000`，状态为 `succeeded`。单独副本的 SQL 1 摘要异常导致启动拒绝。
- **团队 PostgreSQL 执行库。** PostgreSQL 16.15 启用 TLS 1.3，应用使用 `verify-full`，迁移、运行和备份分别授权。将已有团队 `dispatch_runner.dump` 先恢复到空库，由只读备份角色重新导出，再恢复到另一个库。版本 1 至 3 的批次 `DEB6UUHT46BG6FFYDP7QMIEZAT`、应用时间和摘要与历史回执一致。业务对照覆盖原运行、节点、派发键、产物记录和六条 Runner 事件。执行 API 读回原运行 `run-1797096093206247000`，状态为 `succeeded`。确认运行角色无法写迁移账本。仅改变独立副本的 SQL 2 摘要后，服务在监听前退出。

恢复步骤见[团队部署手册](../../../docs/mantis/team-deployment.md#数据库恢复和启动审计)。

### 7.2 macOS arm64 自签安装

- `Mantis-0.1.0-macos-arm64-20261213-adhoc.dmg` 来自当前工作树的 Tauri release 构建。DMG 通过 `hdiutil verify`，SHA-256 为 `154b9accc16cb3cd177884d30bfea8fc72d90d5ff2fa3957a1187279c12c3cd9`。在 macOS 27.2.1 arm64 只读挂载，复制应用到隔离的安装目录，卸载映像，再重新核对应用签名并启动。
- 首次启动使用空数据目录和独立 Keychain 项，原生 WebView 加载随包管理界面。另一套隔离数据从 Hub SQL 009 自动升级至 062，原有九条迁移及原任务保留。WebView 选中迁移后的项目。重启后账本一致，篡改校验和会被启动前使用的审计命令拒绝。
- 复验时 PATH 仅含 `/usr/bin:/bin`，Docker 命令不可用，Docker 地址指向不存在的测试套接字。随包 Terminal Runner `runner-0Ewb4IULCE2u5Qjy` 执行 `run-1797114447854415000`，经执行节点批准和 Hub 审核后回写清单。重启恢复同一运行、Runner、端口和任务 `t_f5770f06db534cb509d51267a124e528be7a34b5acf08b7119d99adabd0b884b`。Hub 与执行 SQLite 账本分别为 062 和 001，未提交的执行 SQL 变更已回滚。
- 本地签名为 `adhoc`，`codesign --verify --deep --strict` 通过。Developer ID 签名与 Apple 公证未执行，制品按 macOS arm64 本地自签范围登记。复验命令为 `python3 -B e2e/mantis/desktop-package.py <Mantis.dmg> --verify-runner`。

### 5.3 本机 Codex 工作流初始化复验

- 在单独签名的 WKWebView 验收包中，点击「创建本机 Codex 工作流」，通过原生 Rust SDK 读回工作流 `local-codex-d9e697d46b3d09e3f165e191` 的发布修订 2、本机原生沙箱和 Codex 角色。保存绑定后经设计器发布修订 6，真实 Codex Runner `runner-KADbWiV1hCxQ9McG` 执行了该修订。
- Hub 派发 `runner-dispatch-0e50c824e1146e55172c5db517ac6301` 对应原运行 `run-1797114466408730000`，原任务 `t_d13a6839bbc38446fc2ff94ba0ae5c1e23c636a7d90497610288a0ccc1c0a5f3` 审核后进入 `done`。清单回写 SHA-256 为 `738a2273762466474269b77066660b9080cebd297ed561d8dab649112da3a8ec`。再次启动复查账号、绑定、原运行和审批。
- 同一用例验证原生下载 8 MiB 产物、跨分块范围读取、Skills 与 MCP 文件上传和读回，以及取消后旧文件仍在。验收副本包含 DOM 驱动和临时后台节流设置。7.2 的正式构建制品按常规配置独立签名和实装。

### 7.3 团队门户灰度与回退

以 7.2 安装包同批执行二进制运行 `e2e/mantis/portal-browser.py --legacy-sdk`。Chromium 保持同一 HttpOnly 会话，将入口配置从 `core,workbench,admin` 切换为 `legacy`，用原书签打开 `run-1797115614250943000`。兼容页通过 Rust WASM 批准同一节点。产物下载 SHA-256 为 `f099b686c929ee8691d7c1a082969900a66252ce456fb6ddc8a4c8bf1dc7c887`。同轮核对流断线续读、撤权后 HTTP 403、退出后 HTTP 401 和评测恢复。

在隔离团队环境继续从已校验的归档部署，按「候选网页连接旧服务 → 旧网页连接候选服务 → 灰度 → 回退 → 恢复候选」逐段验证。按固定同源地址 `/team/mantis/` 切换门户进程与资源目录。Chromium 只提交一次密码，五段均在原登录会话中读回运行 `run-1797116163708135000`、原 Hub 任务 `t_26fbc229a42c36104f9b9b5e676a567fa494a6f9184f41dfc08fcbbb8147ba91` 及相同 SHA-256 的产物。

- 灰度与回退均留存两套内容寻址资源。浏览器读取实际切换的入口 JS，两代入口请求均返回 HTTP 200。候选执行服务和已升级 MySQL 库贯穿灰度、回退和恢复。各段返回相同的候选 API 摘要。
- 将独立执行默认入口从 `core,workbench,admin` 灰度到新版，再回退为 `legacy`。默认页面摘要随版本变化，显式 `/execution/` 在两段均可登录并显示同一个运行。
- 涉及数据库状态的恢复按 7.1 处理。本轮静态资源回退保留当前数据库。验证范围是本机隔离团队部署和回环地址，生产切流仍由部署环境执行。

详见[发布兼容回执](release-compatibility-receipt.json)和[灰度回退步骤](../../../docs/mantis/team-deployment.md#门户兼容与灰度回退)。

### 7.4 数据库发布支持矩阵

[团队部署手册](../../../docs/mantis/team-deployment.md#数据库支持矩阵)登记了 SQLite、MySQL 和 PostgreSQL 的服务归属、已验收拓扑、迁移版本、业务合同与恢复结果。证据使用 7.1 的三库恢复、7.2 的自签安装、两次团队归档联验及下方执行 SQLite 补测。

- 当前发行二进制在真实 SQLite 服务中创建并批准运行 `run-1797115501791483000`。服务保持在线时，用 SQLite Backup API 将执行数据库复制到独立文件。目标通过完整性检查，SQL 001 的摘要、批次和应用时间与源一致。使用目标库重启后，原登录会话读回同一审批事件 `obs-1797115501804020000`。产物 `artifact-1797115501804018000-1` 下载 SHA-256 为 `f099b686c929ee8691d7c1a082969900a66252ce456fb6ddc8a4c8bf1dc7c887`。
- MongoDB 和 ScyllaDB 在矩阵中登记单物理主机的 TLS 三副本执行容量证据。两种后端均完成两轮 100 项并发 20 的验收，新派发和重放的服务端 p95 均低于 100 ms。MongoDB 另有 v18 目录升级和审批退回后的 Runner 与 Hub 联验。跨物理机、完整执行能力和整项目跨引擎迁移继续按存储变更 4.1–4.4 验收。[MongoDB 容量](../port-execution-storage-and-sdk/mongodb-execution-rf3-controlled-abba-receipt.json) · [ScyllaDB 容量](../port-execution-storage-and-sdk/scylladb-execution-middle-authority-capacity-repeat-receipt.json)

### 5.3 项目目录和聊天快速接入

- 在真实 Chromium、Go 执行服务与 SQLite 上，通过兼容工作台验证项目归档和 SSH 仓库创建、改分支、读取及删除。非成员看不到仓库，批准为只读成员后仍无法删除，HTTP 返回 403。通过项目目录提交、撤回及重新申请，验证拒绝、批准为只读、成员名单刷新及重复批准返回 409。
- 在独立聊天页实际操作「快速接入」。创建项目 `legacy-sdk-wizard`，绑定默认 SSH 仓库，并在空库上补建角色、原生沙箱和七节点 LOOP。初始化将已淘汰的 `local` 沙箱驱动改为 `native`，复验读回已发布的 `generic-backend-delivery-legacy-sdk-wizard`。浏览器记录证明项目与仓库写入、创建沙箱及角色、保存与发布流程均经过 Rust WASM。
- 在 macOS arm64 自签验收包的真实 WKWebView 中，通过聊天 iframe 复验同一向导。记录仓库读取及项目、仓库、沙箱、角色和 LOOP 的八类原生 Rust IPC 操作。实际服务读回项目 `native-wizard`、默认仓库 `repo-1797122290307615000` 与原生沙箱，七节点 LOOP 状态为已发布。该回执使用独立测试包与本机 SQLite。
- 同轮真实 Runner 复验兼容旧书签回退、同一运行的人工审批与产物下载，运行 `run-1797122086173071000`。验收已纳入 CI 的 `portal-browser.py --legacy-sdk`。新增直连检查覆盖旧项目页、项目向导、仓库抽屉和聊天快速接入。

[项目目录与快速接入回执](project-catalog-sdk-receipt.json)记录实际运行及浏览器权限结果。5.3 与 5.5 保留其余兼容入口、迁移覆盖率及发布回归的整体验收。

### MongoDB v21 团队门户项目定时

Chromium 通过真实 Go Portal 加载已核验的 Rust SDK WASM，使用 MongoDB 7.0.34 隔离副本集和独立执行 API 验证项目调度。管理者保存停用定义并由第二个 API 读回版本 1。只读成员查看原派发和跳过历史，通过同一 WASM 发送写请求返回 403。Tauri 窗口和最终双路径发布继续验收。 [浏览器真库回执](../port-execution-storage-and-sdk/mongodb-v21-portal-chromium-verification-receipt.json)。

### 7.5 容量计时合同功能复验

- `hub-processing-v1` 对四类租约写入记录服务端处理、鉴权、请求体读取、JSON 回执编码和客户端往返。服务端口径覆盖鉴权、业务、数据库和回执编码，扣除读取请求体耗时，在向客户端写入响应前结束。PostgreSQL 另记录连接获取、领单回执提交与续租处理。
- Go 测试以可控时钟验证请求体读取 135 ms、响应写回 40 ms、服务端业务与回执编码 20 ms。发布门禁测试验证客户端往返 220 ms 时，服务端 99.999 ms 达标，服务端 100.000 ms 拒绝。缺原始配对样本、编码时间、提交分段、原回执或构建摘要不符也会拒绝。这些固定数值用于验证门禁逻辑。
- 实际 PostgreSQL 16.15、TLS 1.3 和 SQL 059 的本地隔离功能夹具完成领单、续租、快照和交接各一笔。数据库启用同步提交。第二个 Hub 原样重放交接回执，项目事件仅有一次领单、快照与交接。见[功能回执](capacity-timing-contract-receipt.json)。
- 远程 ECS 的 SSH 会话在建立阶段关闭。功能复验覆盖四类单笔写入，标准远程负载由下节的 GitHub Actions 运行验收。 [发布容量步骤](../../../docs/mantis/team-deployment.md#hub-发布容量验收)。
- 2026-12-15 复查 Server1 时无可复用 SSH 会话。一次严格主机校验连接在认证前被远端关闭，退出码为 `255`。随后通过 GitHub API 核对仓库为公开，默认分支 `main` 仍指向 `05e6b42c0b975b2372c45e00034332da5491881a`，已登记的工作流不含候选容量工作流。候选工作树的公开内容静态检查通过，扫描范围为已跟踪文件与未被忽略的未跟踪文件。本轮没有远程容量样本。
- 单物理主机执行库的四轮派发对照记录在执行库验收中。团队 Hub 与 PostgreSQL 的全量发布容量验收见下节。 [执行库验收范围](../../../docs/mantis/team-deployment.md#数据库支持矩阵)。
- 团队归档增加可由 Hub 直接提供的 `hub-web/`。本地归档预检使用既有五个 macOS arm64 二进制与新构建的两套前端，103 个成员匹配清单摘要。候选 GitHub Actions 工作流完成 YAML、七段 Shell 及 Make 入口静态检查。 [候选工作流与归档预检回执](team-capacity-workflow-preflight-receipt.json)。

### 7.5 Linux 团队制品远程容量验收

GitHub Actions 以提交 `4732f424` 构建 Linux amd64 团队归档，校验清单内 172 个文件，由同一归档的 `mantis-hub` 和 `hub-web/` 运行容量用例。两个 Hub 位于同一 GitHub 托管 Ubuntu Runner 的独立网络命名空间，对端经 Docker 网桥直连 PostgreSQL 16.16，启用 TLS 1.3 `verify-full`、SQL 059 审计和同步提交。发布流程及独立门禁复跑均通过。 [CI 作业](https://github.com/bingocatlion/agent-task/actions/runs/49494789681/job/152369964084) · [容量回执](postgres-team-release-capacity-ci-receipt.json)。

20 个 Agent 在 10,000 项任务上完成 1,280 笔标准写入。领单、续租、快照和交接各 320 笔，全部保留配对计时。两个 Hub 各发起 160 份交接回执，均在对端原样重放。数据库读回核对领单、快照和交接事件各 320 条。看板均通过首屏、分页及全量搜索，首屏 p95 为 187 ms 和 173 ms。

| 范围 | 服务端处理 p95 | 客户端往返 p95 |
| --- | ---: | ---: |
| 整体 | 53.989 ms | 56.7 ms |
| 主 Hub | 54.251 ms | 57.9 ms |
| 对端 Hub | 52.646 ms | 55.8 ms |

整体及逐 Hub 的服务端 p95 均小于 100 ms，7.5 按约定的 Docker 网桥拓扑关闭。最终制品与本地、团队两条发布路径的复验继续按 7.6 执行。

### 7.6 留存发布产物复核

- macOS arm64 本地自签 DMG 的 SHA-256 与 6.6 实装回执一致，`hdiutil verify` 通过。用独立的只读挂载点核对应用与嵌入二进制，`codesign --verify --deep --strict` 通过，签名为 ad hoc。原实装回执覆盖无 Docker 启动、两套 SQLite、旧 Hub 数据升级和原任务回写。[双端实装回执](release-e2e-receipt.json)
- macOS arm64 团队归档的 SHA-256 与同一份 6.6 回执一致。流式核对归档内 `SHA256SUMS` 的全部 95 个文件，覆盖 Hub、执行服务、门户、Runner、审批 MCP 和静态资源。`version.json` 标记了产生该归档的工作树快照。发布复验须使用与最终源码和验收机架构对应的归档。[两条发布路径的制品回执](release-artifact-reconciliation-receipt.json)
- 7.5 已核对 Linux 团队归档的远程容量。7.6 仍需核对最终候选源码对应的两套制品、恢复入口和安装说明，并复验本地与团队发布路径。

### 5.3 兼容资产进化与 RSI 工作台

- 真实 Chromium 与 Go 执行服务复验 `portal-second`。管理员在 RSI 工作台保存每日 10,000 和每月 200,000 Token 的预算。普通成员与只读成员改预算均返回 403。普通成员保存 LOOP 策略和验收断言，可将同项目成功运行加入或移出回归样本。只读成员修改断言或样本返回 403，读取未加入项目返回 403。
- 在预置的待审核提案上，实际读取两个运行的关卡对比。管理员开始 20% 灰度，普通成员调至 35%，只读成员无权调整。未达灰度条件的发布返回 409。停止灰度后，原规则正文保持原版本。另一个规则通过普通成员操作从版本 2 回滚到版本 1 的正文，并按账本产生版本 3。本轮从已记录的回放与待审状态开始。
- 真实 Runner 的运行 `run-1797123566743914000` 写出结构化 JSON 产物。兼容页用 Rust WASM 读取，并核对服务端 SHA-256。浏览器断言覆盖迁移调用的实际传输。CI 清单额外拒绝进化页面的裸请求、传输别名和缺少生成操作的路径。

见[资产进化与 RSI 验收回执](evolution-sdk-receipt.json)。5.3 与 5.5 的全量兼容入口及门禁继续验收。

### 5.3 技能市场与共享计划任务

- 兼容工作台的技能市场与共享计划任务新增 13 个生成的 Rust 路由。浏览器验证 18 种具体请求走 Rust WASM，包含技能检索、详情、版本、评测、文件、安装和更新，以及计划任务创建、保存、停用、手动运行权限、删除和共享版本。独立聊天的「立即再跑一次」使用同一计划任务绑定。
- Chromium 连接真实 Go 执行服务及隔离 SQLite。成员在市场抽屉预览 `ref/版本 +100%.md`，安装第 1 版并升级到第 2 版。第 3 版的无效归档返回 422，随后从存储读取原文件内容一致。重复安装返回 409。测试市场与文件服务分别在回环端口启动，文件重定向中缺少市场凭证符合预期。公开市场及外部模型调用留待各自的环境验收。
- 只读账号可以浏览，安装、更新、创建计划任务、手动运行和发布返回 403。所有者为另一项目创建订阅。第 2 版发布后，订阅仍固定在第 1 版，原提示词和参数可读，使用过期基线发布返回 409。
- 同次回归由 Runner `runner-GJRR1HaCTi99OhZa` 执行 `run-1797124382155533000`，在兼容页批准节点。Rust 单测 67 项、聊天 583 项、技能市场和计划任务兼容页 43 项通过，Go 的 OpenAPI、调度、资产和脚本加载回归通过。故意注入裸市场请求和未生成的共享计划、计划任务路径，三次均使清单检查失败。

见[技能市场与共享计划任务回执](market-schedule-sdk-receipt.json)。5.3、5.5 的整体兼容入口与发布验收继续按计划推进。

### 5.3 角色定义、执行任务与模型目录

- 六个 OpenAPI 路由交由共享 Rust SDK 处理，覆盖角色详情、修订、复制、执行任务列表和详情，以及内置与项目模型目录。独立聊天预览角色或 LOOP 时转换为同一组 Rust 调用。聊天回归覆盖标识解码和取消信号传递。
- 私有角色的项目可见性应用于列表、启动数据、详情及修订。真实 Chromium 中项目只读成员从角色深链接打开定义并读取旧修订。项目外成员的详情、修订与未共享源角色复制返回 403。共享后，具备目标项目写权限的成员可复制当前定义，副本归目标项目且从版本 1 开始。
- 从需求派发执行任务 `task-primary-c354cb2ac81eebbf4ae0eb83` 并批准运行 `run-1797124949584177000` 的等待节点。只读成员读回原需求、LOOP 和运行关联，任务最终为 `completed`。项目外成员的任务列表排除该记录，详情访问返回 403。同次 Runner `runner-9TzpIVzE0xCQRRL7` 也通过了既有的脚本产物及网页审批回归。
- 项目模型目录使用独立测试账号已保存的模型配置，内置目录不读取该配置。本轮未调用外部模型。Rust 68 项、聊天 584 项、兼容工作台 18 项定向用例通过，Go 的 API 文档、HTTP 服务与 Web 三个包的完整测试命令通过。CI 拒绝角色复制、任务详情和聊天角色预览中新加的裸请求。

- 同源团队门户使用当前执行服务复验 MUI 管理页。实际注册 Runner `runner-TsRLX3NC0nUONkOJ`，完成角色历史恢复，两项只读写入均返回 403。

见[角色与执行任务回执](role-task-catalog-sdk-receipt.json)。双端部署 5.3、5.5 和 SDK 整体验收仍按原范围推进。

### 5.3 需求澄清与断线接回

- 既有需求的模型列表、启动、SSE 接回、停止与保存均使用 Rust SDK。启动接口保留 JSON 与 SSE 两种响应。修复重新打开抽屉时缓存状态覆盖服务端澄清状态的情况。接回使用服务端最新状态和原需求 ID。
- Chromium 使用真实 Go 服务、隔离 SQLite 和本地 Codex 协议替身。先从需求抽屉发起澄清，关闭浏览器会话，再从新会话接回同一任务。SSE 回放保留 `after=1`。只读成员获准订阅，撤销项目成员资格后原连接未收到结束结果，新连接返回 403。
- 在原需求 `issue-1797125902339470000` 的下一轮点击停止，服务端确认取消且浏览器请求中止。保留上一轮问题和自由填写属性。所有者保存结论后状态为 `ready`，未产生 LOOP 任务。用另一条本地需求验证 JSON 模式返回问题。外部模型与外部工单评论留待独立验收。
- 同次 Runner `runner-kWo5SFuv_7v2TpdG` 执行 `run-1797125889007884000` 并通过原有的网页审批。Rust 单测 69 项、兼容需求抽屉和模型列表 12 项、Go 定向回归和 CI 调用清单检查通过。故意注入裸的 SSE 启动、接回请求及 EventSource，均被门禁拦截。

见[需求澄清验收回执](issue-clarification-sdk-receipt.json)。5.3、5.5 和 SDK 整体验收继续按原范围推进。

### 5.3 外部工单导入、同步与回写

- 兼容工作台用共享 Rust SDK 发起 TAPD 导入、重新同步、工单推送和同步管理。保留省略分支字段与显式清空的原有区别。未提供间隔或输入非正值时由 Go 按原规则使用默认间隔。
- Chromium 连接真实 Go 服务、隔离 SQLite 和本机 TAPD、工蜂 MCP 替身。导入 `tapd-1010000000100000955` 后重新同步和重复导入，保留任务 ID、LOOP、两仓库分支、责任人及已确认的澄清结论。确认回写两次，测试网关只收到一条 TAPD 评论。
- 本地需求推送生成 `tapd-1010000000888899555` 和 `gf-tapd-acceptance-api-42`，返回的关联可重新读取，原描述保留。只读写入返回 403，已绑定其他项目的 TAPD 工单返回 409。无效或错误项目的 LOOP 在请求外部服务前被拒绝。同步日志按项目读取。
- 用真实 Runner `runner-gk9UEjzo7zE-csXe` 完成原有运行 `run-1797127247761429000` 的审批复验。Rust 70 项单测、兼容页 32 项定向测试、Go 五个包的定向回归、CI 裸调用检查均通过。本轮外部读写都发生在本机测试网关。

见[外部工单验收回执](tracker-integration-sdk-receipt.json)。5.3、5.5 和 SDK 的整体发布验收继续按计划推进。

### 5.3 机器人通知、确认与账号绑定

- 兼容工作台、通知编辑器和独立的 Bot 确认与账号绑定页接入 Rust SDK。新增 22 个生成路由。调用清单含 463 种调用形态、268 份 OpenAPI 操作合同及 263 个 Rust 路由。
- Chromium 连接真实 Go 执行服务及隔离 SQLite。创建、更新并删除停用的企业微信 Bot，读取配置不回传 Secret。只读成员可以预览与读取通知回执。普通成员及只读成员确认回执被拒绝。对旧代次的确认返回 409，使用同一请求 ID 两次确认只产生一条人工回执。对话记录的人工确认重放同样保留原回执。
- 独立确认页拒绝其他账号读取草稿，原账号可取消。停用 Bot 的草稿确认返回 409 并取消。账号绑定用原平台会话认领挑战，发送方仍需在原会话确认。绑定 Token 只在 POST 请求体中传输，页面清理链接片段。用户可在个人配置查询与解除自己的绑定。独立确认、绑定页与草稿响应使用 no-store。
- 同一轮测试的真实 Runner `runner-p0UWa1qAEqjCPmoC` 执行 `run-1797130470084460000` 并完成审批。Rust 72 项单测、兼容页 20 项定向测试和 Go 五个包的定向回归通过。本轮使用本地隔离数据，真实通知通道和团队桌面联验仍按原计划验收。

见[通知与机器人管理回执](notification-sdk-receipt.json)。5.3、5.5 继续覆盖其余入口与发布回退。

### 5.3 批量导入 MCP、共享凭据与预览归档

- MCP JSON 批量导入、共享 CodeBuddy Key 的读取与写入、运行预览状态、会话及归档下载使用 Rust SDK。兼容页保留空网络环境参数、原有下载文件名和异常响应处理。点击下载期间阻止重复发起请求。
- Chromium 对真实 Go 服务发起 MCP 项目导入。只读成员提交返回 403，管理员导入后能读回同一配置。大小写不同的重复 ID 返回 400，原名称保留。共享 Key 仅管理员可读写，真实响应只返回配置状态及模型，保存后可清除。模型发现使用隔离环境。
- 在 SQLite 中从已归档的预览样本开始，创建同源预览会话，更改及清除后端地址。只读成员可下载 ZIP，修改后端返回 403。下载后解包核对唯一文件 `index.html` 的原始字节。
- 同轮的真实 Runner `runner-Y9rhJFoO8JAXM7ST` 执行 `run-1797130846689291000` 并完成审批。Go 定向回归与 Rust 72 项单测通过。调用清单识别了 VS Code 插件包装器中的八种额外调用形态。当前共 472 种调用形态、275 份操作合同及 271 个生成的 Rust 路由。VS Code 的终端及其他工作区接口继续迁移。

见[兼容工作台验收回执](workbench-utility-sdk-receipt.json)。5.3、5.5 的全量入口验收仍开放。

### 5.3 VS Code 工作区编辑与终端

- VS Code 扩展的工作区文件、Git 历史、搜索与终端经当前运行的同源通道调用 Rust WASM。Go 服务按当前登录和项目权限处理操作。关闭页面时由 SDK 发送 keepalive 释放请求。团队网关仅开放 VS Code 和 SDK 所需的静态路径。
- 同一真实 Runner `runner-es5B6l-Lt9h_jnoq` 执行 `run-1797132260516332000`。Chromium 分别从独立执行入口和 `/team/mantis` 团队门户打开同一工作区。在 VS Code 打开和保存带空格、加号及百分号的文件，读取 Git 提交及旧版本，搜索保存后的内容，从终端收到真实 PTY 响应并关闭。团队端读到独立入口保存的版本。
- 两个入口均拒绝只读账号保存和打开终端，返回 403。旧文件摘要保存返回 409。扩展通道拒绝请求另一个运行的路径。服务端收到两次页面退出释放并均返回 200。测试使用同一台机器上的服务和 Runner，团队路径使用真实反向代理。
- Rust 74 项单测、Go 工作区、Runner 和门户定向回归通过。新浏览器验收加入 CI。注入 VS Code 裸请求或不存在的 SDK 路由时，清单检查失败。现有 475 种调用形态、283 项 OpenAPI 合同及 283 个 Rust 路由。另有 71 种含 API 路径的调用形态尚需核对，包含动态分支、专用调用和未登记接口，不能据此关闭 5.3、5.5。

见[VS Code 工作区验收回执](vscode-workspace-sdk-receipt.json)。本轮证明 Chromium 两个入口的行为。桌面 WKWebView 及发布容量继续按各自验收条件核对。

### 5.3 需求阶段与会话审批控制

- 兼容执行工作台与聊天迁移需求说明、阶段绑定、会话关联、个人知识引用及审批控制，共加入 12 项 Rust SDK 操作。
- Chromium 通过 Rust WASM 和真实 Go、SQLite 服务读回两阶段 LOOP 的顺序、依赖及交接。只读写入和跨项目关联返回 403。会话解绑、归档恢复、个人知识引用清空和会话编辑均复验。旧版本编辑和重复提案处理返回 409。
- 原生审批按发起人过滤并脱敏。同一拒绝可安全重放，冲突决定返回 409。使用持久化的活跃生成样本复验旧轮次拒绝和当前轮次只采纳一次，未调用外部模型。兼容页审批回归运行 `run-1797133281209895000`。
- Rust 77 项单测、聊天 584 项测试、Go 定向回归及 WASM 构建通过。清单登记 475 种调用形态、295 项 OpenAPI 操作及 295 个 Rust 路由。另有 58 种 API 调用形态待核对。

见[需求与会话验收回执](requirement-conversation-sdk-receipt.json)。5.3 和 5.5 继续覆盖知识连接器、其他旧入口及发布回退。

### 5.3 个人知识连接器与引用

- 兼容工作台的知识连接器表单、查询与调用统计，以及聊天、LOOP 节点和运行配置共用的知识引用选择器接入 Rust SDK。新增八项 OpenAPI 操作。表单保留局部更新、空值、旧凭证字段和未保存的探测参数。
- Chromium 在真实 Go 与 SQLite 服务上操作知识抽屉。对隔离的 Obsidian REST 接口先探测再保存。错误凭证的临时探测失败，原配置仍可使用。用户能选择 `notes` 来源并提交引用。响应隐藏凭证，其他账号读取、修改和列出来源均返回 404。
- 浏览器核对停用后从选择器隐藏、局部更新保留原配置、使用统计过滤与重置以及删除。聊天侧的 SDK 操作也通过 Chromium 核对账号隔离、来源读权限及引用检查 204 响应。使用统计回归使用隔离的空统计样本。
- Rust 79 项单测、聊天 584 项测试、Go 定向测试和 Tauri 编译检查通过。CI 清单复验拦截三处注入的裸请求或未登记操作。兼容页旧入口和审批回归通过，运行 `run-1797134106496530000`。清单记录 475 种调用形态、303 项 OpenAPI 操作及 303 个 Rust 路由。51 种 API 调用形态还需归属，包含动态查询和历史平台知识库接口。

见[个人知识连接器验收回执](personal-knowledge-sdk-receipt.json)。本轮验收覆盖 Chromium 和隔离的 REST 连接器，桌面及其他提供方按原有验收计划复核。5.3 和 5.5 仍开放。

### 5.3 个人 Git 凭证与快速接入

- 旧工作台个人配置与聊天快速接入使用 Rust SDK 读取及管理按主机保存的 SSH 密钥和 HTTP 令牌。接入 GitHub 授权状态、设备授权和仓库分页，为个人 Git 凭证新增十项 OpenAPI 操作。
- Chromium 使用真实 Go、SQLite 服务和临时生成的 SSH 密钥。浏览器完成添加、列表、改名及删除。重复主机返回 409。另一个账号的读取、更新和删除返回 403。凭证列表使用 `no-store`，响应只含公开描述。
- HTTP 令牌在隔离的 Git 接口完成两次真实 `git ls-remote` 认证。空令牌改名保留既有凭证，删除后验证返回 404。聊天快速接入经 WASM 读取两类凭证并发布七节点 LOOP。GitHub 目录与设备授权的浏览器复验覆盖未绑定账号和失效流程，服务端另用隔离提供方测试成功分支。
- Rust 82 项单测、聊天 584 项测试、Go 定向回归和 Tauri 编译检查通过。调用清单拦截四处注入的直连或未登记操作。兼容工作台审批回归运行 `run-1797134761800749000`。清单记录 473 种调用形态、313 项 OpenAPI 操作及 313 个 Rust 路由。仍有 44 种 API 调用形态待核对。

见[个人 Git 凭证验收回执](personal-git-credential-sdk-receipt.json)。本轮运行验收基于浏览器，5.3 和 5.5 继续覆盖其余旧入口与发布回归。

### 5.3 模型配置与 CLI 安装

- 旧工作台的个人 CLI 模型目录和自定义审批模型探测、配置保存，以及聊天安装请求和进度查询使用共享 Rust SDK。新增四项 OpenAPI 操作，保留安装请求的 `Prefer: respond-async`、同步响应和进度查询的 `no-store`。
- Chromium 与真实 Go、SQLite 服务验证临时与已保存的模型配置。探测不会覆盖保存的凭证，跨账号访问返回 403。切换审批模型的服务地址时，原密钥不被复用，新的测试服务收到零次请求。密钥清除选项和响应脱敏通过复验。
- 存在于服务端的安装任务在页面关闭后继续。重开和重复提交得到同一任务，测试安装器只执行一次。启动返回 202，完成后能读到安装结果，旧同步调用返回 200。聊天请求也通过 WASM 核对异步请求头。安装使用隔离的 npm 替身和测试 CLI。
- Rust 85 项单测、聊天 584 项测试、Go 定向回归、WASM 构建和 Tauri 编译检查通过。CI 清单拦截四处注入的裸请求或未登记操作。兼容页审批回归运行 `run-1797135351856508000`。清单现记录 473 种调用形态、317 项 OpenAPI 操作及 317 个 Rust 路由，41 种 API 调用形态待核对。

见[模型配置与 CLI 验收回执](model-configuration-sdk-receipt.json)。本轮运行验收使用 Chromium，安装下载使用隔离样本。5.3 和 5.5 仍覆盖其余旧入口与发布回归。

### 5.3 运行暂停、恢复与重试

- 兼容工作台的运行控制及等待接口纳入共享 Rust SDK。同步客户端保留原有响应语义。继续与重试使用异步工作区恢复时，等待完成后提交同一份已冻结的节点、尝试编号及人工上下文。
- 复验发现运行记录进入暂停状态时，远端任务可能仍在退出。控制接口现在只在实际任务停止后公布继续操作，忙碌期间返回 `runnerStopping`。继续请求在该窗口收到结构化 409，其他运行的活动任务不影响本次继续。
- Chromium 连接真实 Go、SQLite 服务及 Runner `runner-yjdznlycIBKesBNC`。运行 `run-1797136150113815000` 暂停后继续，脚本故意失败一次，再在同一 Runner 上重试成功。只读账号操作返回 403，无请求体的继续返回 400，过期尝试编号的同步重试返回 409。浏览器从最终产物读回暂停前与重试前写入的两段内容。
- Rust 87 项单测、Go 定向回归、浏览器兼容流程、WASM 构建和 Tauri 编译检查通过。回收工作区的异步恢复由 Go 集成样本覆盖。清单记录 476 种调用形态与 319 个 Rust 路由，39 种 API 调用形态待核对。

见[运行控制验收回执](run-controls-sdk-receipt.json)。本轮真实运行验证使用同一台机器上的服务和独立 Runner 进程，数据库为 SQLite。

### 5.3 MCP 目录与自定义上传恢复

- 兼容工作台的市场搜索、目录安装和自定义 MCP 创建通过共享 Rust SDK。Chromium 连接 Go 和 SQLite 服务，使用内置 GitHub 目录元数据验证搜索、项目安装和查询参数。重复安装返回 409，目录条目不存在返回 404，只读账号写入返回 403。
- 个人配置由会话绑定到当前账号。伪造的归属信息被覆盖，其他账号无法在资产列表看到该配置，保存响应也隐藏认证头的值。
- 损坏的 ZIP 返回 400，已保存的配置留在表单中，表单内显示错误并保留已分配的标识。更换 ZIP 后使用原标识完成更新和上传，库中只有一条记录。通过 WASM 下载文件并核对 SHA-256。
- 浏览器复验覆盖目录、权限、配置和文件。样本未启动第三方 MCP。清单当前记录 476 种调用形态、322 项 OpenAPI 操作与 322 个 Rust 路由，另有 36 种 API 调用形态待核对。

见 [MCP 目录与上传恢复验收回执](mcp-market-sdk-receipt.json)。5.3 和 5.5 继续覆盖其余入口与发布回归。

### 5.3 共享知识库兼容接口与审核队列

- 保留的共享知识库脚本发出的 14 项设置、检索、原文和投稿请求使用共享 Rust SDK。OpenAPI 标记了兼容操作和可选请求体。工作台导航当前进入个人知识连接器，兼容接口仍供旧调用方使用。
- Chromium 连接 Go、SQLite 和隔离的 MCP 测试服务。支持按项目读取授权来源、检索并向上游转发有效来源，带中文、空格和保留字符的文档路径与行号完整传递。无权访问项目的账号收到 403，汇总候选和队列过滤不可见项目。
- 用真实运行生成的 `knowledge.md` 完成投稿、编辑和写回。只读角色无法投稿或审核，管理员可以配置连接和开启写回。重复投稿、已发布后的编辑和重复发布均返回 409。隔离的上游服务只收到一次写回。另复验了项目成员建草稿、管理员驳回、删除与凭证清除。
- Chromium 完整兼容回归、90 项 Rust 单测、Go 定向回归、WASM 构建和 Tauri 编译检查通过。调用清单拦截新增的直连和未登记接口，记录 476 种调用形态、336 项 OpenAPI 操作和 336 个 Rust 路由，22 种 API 调用形态待核对。

见 [共享知识库兼容接口验收回执](legacy-knowledge-sdk-receipt.json)。本次写回联调使用本机隔离的 MCP 服务。5.3 和 5.5 继续覆盖剩余入口与发布回归。

### 5.3 运营概览、外部上报与通用 LOOP

- 兼容工作台的运营概览、交付页和导出复用同一 Rust SDK 请求，转发日期、时区、周月粒度、项目、责任人和来源等筛选。新增六项生成路由，覆盖数据源创建、列表、撤销、LOOP 指标、执行器检查和模板角色保存。
- Chromium 连接 Go 和 SQLite。项目维护者在运营页创建并撤销外部数据源。凭据仅在创建响应中返回，页面撤销后清除显示值。隔离服务重复上报只计量一次，变更原记录后重放返回 409。撤销后原凭据返回 401，运营页仍显示已记录的 15 个 Token。只读和普通成员无法管理数据源。
- 浏览器验证 LOOP 指标沿用当前项目，模板角色仅管理员可修改。过期角色版本提交被拒绝。执行器检查针对指定项目核对读取权限，成功响应使用 `private, no-store`。模板写入用隔离数据，兼容回归分别覆盖快速接入的备用流程和已配置模板。
- 92 项 Rust 单测、Go 定向回归、浏览器兼容回归、WASM 构建和 Tauri 编译检查通过。清单拦截三处注入的裸调用或未登记接口，记录 476 种调用形态与 342 个生成路由，15 种 API 调用形态待核对。

见 [运营概览与通用 LOOP 验收回执](observability-workflow-sdk-receipt.json)。本轮运行验收使用 Chromium 和 SQLite。5.3 与 5.5 继续覆盖其余发布入口。

### 5.3 团队入口、兼容登录与资产管理

- 带 `/team/mantis/` 前缀的门户通过 Rust SDK 查询协议版本和会话。Chromium 记录两条请求均使用禁缓存。协议缺失或不兼容时，门户拒绝进入业务页。登录、切换项目、退出及权限回收均通过真实网关联验。
- Tauri 团队连接预检采用同一生成路由，原生测试通过部署路径、协议版本、匿名连接和地址校验。该项桌面证据来自测试进程与隔离 HTTP 服务。
- 兼容工作台将授权码通过 SDK 作为 POST 请求体提交，浏览器随后移除地址栏参数。使用未启用旧 SSO 提供方的样本验证游客回退。Runner 按当前项目读取，规则编辑器通过明确的资产路由保存、共享、取消共享和删除。
- 聊天 LOOP 设计器的模型和会话查询保留项目与工作流范围。带前缀门户通过实际 Runner 验证发布新版。92 项 Rust 单测、5 项原生团队连接测试、584 项聊天测试及 Go 定向回归通过。
- 清单记录 474 种调用形态、344 项 OpenAPI 操作和同数的 Rust 路由，仍有 3 种调用形态待核对。范围是聊天内浏览器交互，以及两处调用执行平台 MCP 的交互。CI 清单拦截了四处注入的裸调用或未登记接口。

见 [团队入口与兼容管理验收回执](portal-entry-sdk-receipt.json)。5.3 与 5.5 继续覆盖余下调用、发布和回退。

### 5.3 聊天确认工具与运行浏览器

- 聊天中已确认的工具请求由 Rust SDK 封装 JSON-RPC，并保留当前会话标识。团队网关使用 `/execution/mcp`，独立执行服务使用 `/mcp`。聊天侧栏的模板复制复用已生成的 LOOP 克隆接口。
- Chromium 复验会话内确认操作。已授权账号向隔离项目派发一个只有人工门禁的 LOOP，原会话关联到该需求。只读角色的同类请求被拒绝。带前缀网关记录执行平台 MCP 正常返回 JSON-RPC 结果。
- 运行浏览器的 HTTP 请求和 WebSocket 地址使用生成路由。团队门户保留部署前缀，桌面聊天使用受保护的 HTTP 转发。浏览器状态和交互按项目授权，只读角色可看状态且不能启动或控制浏览器，项目外账号不能读取。测试用独立本机服务接收状态帧。
- 本地及带前缀的 Chromium、94 项 Rust 单测、584 项聊天测试、13 项原生单测和 Go 定向测试通过。CI 清单拦截四处注入的裸调用或未登记接口。
- 这一批交付时的清单记录 472 种调用形态、348 项 OpenAPI 操作和 348 个生成路由。带明确 API 路径但未匹配操作的调用已归零。另有 50 种动态调用形态需核对，其中包括共享传输包装器，以及平台 Git 主机设置、项目凭证和调度仪表盘等业务入口。5.3 与 5.5 保持开放。

见 [聊天 MCP 与运行浏览器验收回执](chat-interactions-sdk-receipt.json)。桌面证据来自原生单测，带前缀的交互使用真实 Go 网关与浏览器。

### 5.3 旧工作台管理、定时执行与需求删除

- 旧工作台的 Git HTTP、HTTPS 和 SSH 主机管理使用 Rust SDK。编辑和撤销携带原记录的 `If-Match`，服务端拒绝过期版本。异常 SSH 记录仍可用原登记名称和版本定位。外部访问地址的查询、更新和清除复用已有绑定。
- 项目凭据的列表和写入复用类型化操作。SDK 保留旧请求省略的 `disabled` 和空值语义。验证更新后只返回变量名称。定时执行仪表盘保留项目、筛选和分页，需求删除保留显式的 `force=true`。
- Chromium 对隔离 SQLite 服务完成 31 项检查。监测所有业务请求均由 WASM 创建。普通成员的越权写入返回 403，三种 Git 主机的旧版本撤销均返回 412，缺少版本的客户端请求被拦截。服务端历史用例另验证活跃运行仍能阻止强制删除。
- 96 项 Rust 单测、26 项旧页面测试和定向 Go 测试通过。Tauri 通过 13 项单测，1 项按需实装测试未运行。CI 清单拦截四处注入的裸调用或未登记接口。
- 清单记录 479 种调用形态和 363 个生成路由。30 种动态形态待继续核对，含聊天诊断、产物和共享传输入口。5.3 和 5.5 保持开放。

见 [旧执行工作台管理验收回执](legacy-admin-sdk-receipt.json)。

### 5.3 聊天诊断、运行产物与日志

- 聊天诊断详情和下载使用同一个 Rust 操作，绑定会话与生成轮次，并请求禁用缓存。下载保留服务端实际字节。浏览器在独立服务和 `/team/mantis` 网关下载同一份报告，两个 SHA-256 均与原响应一致。
- 聊天里的运行产物预览走 Rust SDK。网页的大文件下载由生成地址交给浏览器。两端下载 5,243,010 字节的二进制产物，SHA-256 与 SQLite 中登记的产物一致。旧执行页的预览、打开地址和日志下载使用 SDK。项目外账号无法读取诊断或产物，项目只读账号可下载产物。
- Tauri 复用原生分块落盘、取消和连接隔离。该批通过 13 项原生单测，桌面实包装运行未在该批重测。585 项聊天用例、96 项 Rust 单测和 Go 定向权限、撤权、断点范围用例通过。
- CI 拦截四处测试注入的诊断裸请求、产物裸请求、传输别名和未登记的运行接口。清单当前为 481 种调用形态和 364 个生成路由，剩余 27 种动态调用形态待核对。5.3 和 5.5 保持开放。

见 [聊天诊断与产物验收回执](chat-files-sdk-receipt.json)。

### 5.3 与 5.5 兼容入口与模型目录

- Chromium 确认带 SDK 的登录、注册、机器人确认及绑定页面和模型目录使用同源 Rust WASM。错误密码返回 401，成功登录设置 HttpOnly 会话。不受支持的登录参数未触发请求。通知使用隔离夹具，重复确认、跨项目拒绝以及发送者确认均保留原行为。
- 清单登记聊天会话活动读取和 Rust 事件流地址。CI 验证旧登录页增加裸 `fetch` 或聊天增加未由 Rust 生成地址的 `EventSource` 均失败。当前仍有 17 种表达式待核对，后续需完成余下业务入口和双端发布回归。

见 [兼容入口和模型目录验收回执](legacy-entry-transport-receipt.json)。

### 5.3 与 5.5 聊天 SDK 路由与附件预览

- 需求创建与派发、节点重试、Runner 模型探测和工蜂授权状态通过 Rust 操作绑定。原生绑定测试核对请求体、资源标识和取消信号。未知路由在聊天前端拒绝。
- 团队网关用真实 Codex Runner 完成会话。重开后通过 Rust WASM 读取缩略图和原图，核对文件摘要、项目切换和退出后的 401。
- CI 复验拦截裸调用和桌面前端通用转发。余下 14 种动态表达式、已识别的头像接口和桌面实装继续按 5.3 与 5.5 验收。

见 [聊天 SDK 路由验收回执](chat-strict-routing-receipt.json)。

### 5.3、5.5 与 7.6 头像 SDK 和 macOS 自签包复验

- 团队 Chromium 通过同源 Rust 头像地址解码隔离 SSO 夹具的 PNG。旧工作台解码头像并在注入 HTTP 404 后保留默认首字。CI 增加裸头像地址的反向验证。
- 97 项 Rust SDK 单测、587 项聊天测试、485 项旧 Web 测试、13 项 Tauri 原生测试与 Go 定向回归通过。Tauri 的 HTTPS 实例测试需专用本机夹具，本批使用团队 Web 网关和 macOS 本地包。
- macOS 自签包通过严格验签。全新 Hub、旧数据库升级及重启通过，保留旧数据和两套版本账本。在 Docker 不可用的本地环境内，内置 Terminal Runner 完成派发、审批与 `tasks.md` 回写。重启保留端口、Runner 与原运行。此次测试直接启动 `.app`。
- 桌面头像实装显示、余下旧入口和最终双端发布门禁继续开放。

见 [头像 SDK 与桌面包验收回执](avatar-sdk-desktop-receipt.json)。

### 5.3 与 5.5 技能附件与知识库兼容入口

- Chromium 实测只读成员通过 SDK 地址下载带中文、空格、加号和百分号的嵌套文件，保留原名和内容。上传取消保留旧内容，写入权限仍由 Go 服务判断。
- 个人连接器建立、引用与使用统计通过 SDK。项目知识中心用隔离提供方复验检索、原文和审核，保留项目隔离、密钥脱敏及冲突处理。
- 485 项旧 Web 测试及真实 Chromium 回归通过。技能附件和知识库不受支持的请求均未回退裸 HTTP。剩余 11 种动态调用与其他双端门禁保持开放。

见 [技能附件与知识库验收回执](asset-knowledge-transport-receipt.json)。

### 5.3 与 5.5 工作区和通用请求路由

- 独立和团队 Chromium 用同一个实际 Runner 读取、编辑和保存带中文及特殊字符的文件。两端均通过 Git 历史、搜索、终端、项目只读与版本冲突验证。关闭页面时 SDK 请求仍到达 Go 服务并释放工作区。
- VS Code Web 扩展的 HTTP 请求都经过父页面。移除 WASM 配置的隔离夹具复验旧调试入口。发布版拒绝未绑定的通用 API 请求，CI 拦截工作区页面、扩展与旧工作台脚本中的裸 HTTP。
- 同一执行服务构建通过两套 Chromium 验收，485 项旧 Web 测试全绿。当前 7 种动态表达式和双端发布门禁继续开放。

见 [工作区与旧工作台传输验收回执](workspace-workbench-transport-receipt.json)。

### 5.3 与 5.5 旧工作台授权导航、运行事件流和产物

- 真实 Chromium 连接 Go 执行服务、SQLite 和本地 Shell Runner。个人配置用 Rust WASM 查询授权可用性，浏览器访问 Rust 生成的授权入口。隔离工蜂应用返回 302，回调确认签名状态有效。OAuth 提供方的登录与换令牌需另行验收。
- 运行遥测和日志均从游标 10 继续，过滤重复帧并在离页时取消。撤销权限后返回 403。评测重连后读回原评测结果。移除事件流资产的夹具中，运行改用 Rust SDK 轮询，评测报告缺少绑定，浏览器直接创建的 EventSource 为 0。
- 预览和下载复用 SDK 生成的地址。真实 Runner 的审批产物在浏览器下载后与服务端 SHA-256 一致。Go Web 和 485 项旧 Web 测试通过。CI 反向验证拦截未经 SDK 的工蜂链接、运行事件流和旧编排页裸 HTTP。5.3 与 5.5 的覆盖及发布整体验收继续开放。

见 [授权与事件流验收回执](legacy-navigation-stream-receipt.json)。

### 存储 2.1 需求、评论和图片复验

- SQLite、MySQL 8.4.13、PostgreSQL 16.15 均通过同一份需求存储合同。核对二进制图片的事务回滚、需求范围和元数据顺序。派发预约重放保留同一任务，删除后不能再派发。
- 每库使用两个独立连接池执行 12 轮评论与删除并发。最终评论数为 0。PostgreSQL 以独立运行角色通过启动账本审计和 TLS 1.3 校验。
- Chromium 通过真实 SQLite 执行服务、Shell Runner 和 Rust WASM 复验需求创建、编辑、派发、审批及附件下载。三库合同各自通过，双端容量门禁仍开放。

见 [需求存储三库验收回执](../port-execution-storage-and-sdk/issue-store-contract-receipt.json)。

### 存储 2.1 运行评测

- SQLite、MySQL、PostgreSQL 各以两个连接池提交八个并发启动请求，只产生一个新评测。旧尝试晚到的评分、错误和事实均无法更改已提交的终态。运行删除后，迟到 Worker 无法恢复该评测。
- 不同建议的应用回执可分别提交，两个回执均保留，旧错误无法覆盖已应用状态。此项验证结果落账。资产写入的并发幂等性仍按资产合同继续验收。
- Chromium 通过真实执行服务复验评测 SSE 从持久化记录续读。真实 Codex CLI 通过隔离模型服务完成评分。PostgreSQL 使用独立运行账号和 `verify-full` TLS。

见 [运行评测三库验收回执](../port-execution-storage-and-sdk/run-eval-store-contract-receipt.json)。

### 存储 2.1 预览归档与访问会话

- SQLite、MySQL、PostgreSQL 使用同一合同验证 8 路并发只产生一份本地归档租约。到期接力后旧租约不能发布、失败或跳过当前归档。Runner 上传令牌轮换后，已开始的旧请求不能发布。
- 当前持有者正常发布，保留并发设置的后端地址。三库检查归档内容读回和会话删除。原生引擎 3 次通过删除运行后撤销会话复验。
- 无 Docker CLI 的本地 Chromium 通过 Rust WASM 创建同源会话、拒绝只读账号更改后端地址并下载既有归档的 ZIP。报表记录 ZIP 摘要。Docker 路径验收处于开放状态。

见 [预览归档三库验收回执](../port-execution-storage-and-sdk/preview-store-contract-receipt.json)。

### 存储 2.1 共享归档回收

- SQLite、MySQL、PostgreSQL 验证过期、删除和同摘要发布。各库 12 轮并发后，已提交的预览都能读回原归档。最后一个引用移除后，归档对象可回收。
- 预览引用和归档内容同事务提交。旧租约及注入的对象写入失败均经另外一套连接核对，无残留对象或就绪引用。服务层验证替换预览后共享对象可继续读取。
- 真实 Go 执行服务与 Chromium 复验 ZIP 下载、解包和摘要。测试使用无 Docker 的原生环境及预置归档。

见 [共享归档回收验收回执](../port-execution-storage-and-sdk/preview-blob-gc-receipt.json)。

### 5.3 与 5.5 聊天文件链接和传输合同

- 团队 Chromium 经 `/team/mantis/` 使用真实 Codex Runner 完成一轮对话，刷新读回已上传文件。浏览器夹具在原会话响应中添加固定 Markdown 链接。点击绝对附件链接经 Rust WASM 下载原始字节，摘要与产物侧栏下载一致。未登记的转义 API 地址显示为文本，浏览器未请求该地址。
- 独立旧工作台使用同批 Go 执行服务及 SQLite。真实 Shell Runner 执行和审批后，浏览器下载产物的 SHA-256 与服务端一致。589 项聊天测试及 485 项旧网页测试通过。聊天回归覆盖工作区链接、产物链接、未知接口和预览探测。
- 新构建的 macOS arm64 自签包通过签名、启动、重启和数据库校验检查。无 Docker 时，内置 Terminal Runner 完成派发、审批和清单同步。Markdown 链接的实际点击验收使用 Chromium。
- 团队单点登录由 Rust WASM 生成带挂载前缀的入口。在实际 Chromium 和 Go 网关中，隔离身份提供方完成 302 登录和 303 回调，返回原运行深链。回调重放返回 400。会话退出与权限撤销复验通过。
- CI 清单收录 487 种路由调用、115 种 MUI 类型化调用及 44 项传输合同。未绑定路径、范围下载响应头漂移、替换门户 SDK 操作和 SSO 裸链接均被拦截。5.3、5.5 及容量和发布验收继续开放。

见 [聊天文件和传输合同回执](chat-file-url-sdk-receipt.json)。

### 5.3 与 5.5 浏览器请求对照

- Go 执行服务、SQLite 与 Shell Runner 的旧工作台使用 Chromium 核对 1,723 笔浏览器请求，涵盖 253 项操作。其中 12 项来自发布的兼容请求桥。
- 团队门户核对 125 笔请求及 19 项操作。真实 Runner 完成派发及审批，Hub 原任务进入待审核。范围读取、超时恢复、权限撤销和 SSO 回跳通过。WebSocket 和团队 MCP 请求均匹配各自的 OpenAPI 操作。
- 团队 Codex 聊天核对 113 笔请求，独立聊天核对 12 笔请求。实际浏览器请求均能关联到清单。MUI 的每个类型化选择项另用 Rust 生成请求核对路径。

见 [执行 API 清单验收回执](../port-execution-storage-and-sdk/execution-api-inventory-receipt.json)。5.3、5.5 仍需要整体验收。

### 5.4 桌面 JSON 取消与共享客户端

原生 Tauri JSON 请求按会话和请求 ID 注册。前端取消后关闭对应连接。原生 HTTP 夹具发出响应头并保留未读正文，确认单请求取消与会话切换都结束连接，旧会话无法取消当前请求。CI 的前端 IPC 夹具模拟注册前后取消，并检查 409 响应仍带回原请求 ID。

Rust `PlatformClient` 与现有 TypeScript 客户端通过同一真实 Go 服务读取 Runner 输出，核对游标逐条推进、节点过滤、运行归属及归档字节。见 [共享客户端与取消验收回执](../port-execution-storage-and-sdk/rust-platform-contract-receipt.json)。

### 5.4 WKWebView 与 Chromium 传输一致性复验

- 自签验收包的真实 WKWebView 和 Chromium WASM 对照同一套前缀、错误、产物和事件用例。两端均核对 409 业务错误和请求 ID、206 范围头与字节、multipart 文件内容、两个独立的游标及重放去重。
- 隔离服务对 JSON 正文和 SSE 首响应头分别延迟响应，观察超时或主动取消后的 TCP 关闭。SSE 恢复后再次取消，两端均能继续发起 JSON 查询。Tauri 会话更换关闭旧请求，Chromium 路径限定的 HttpOnly Cookie 在退出后清除。
- IPC 回归覆盖 Tauri SSE 在 Rust 注册前取消的顺序。团队门户与执行服务重新通过同源写入测试，跨源和异常 Origin 场景按原规则拒绝。见 [双端传输验收回执](../port-execution-storage-and-sdk/execution-transport-webview-receipt.json)。

### 5.3 MUI 工作台双端复验

- 自签 WKWebView 从本机 MUI 创建项目、编辑并发布 LOOP 修订 6。真实 Codex Runner 执行 `run-1797164325172818000`。核对 Rust 原生日志与 SSE、8 MiB 产物和跨存储分块读取。原节点与 Hub 审核完成后，通过 Rust SDK 回写原清单，重启恢复记录。
- Chromium 团队门户走真实设计器和 Runner。团队运行 `run-1797164217805615000` 审批后返回原 Hub 待审核任务。实际管理页核对管理员、成员和只读用户的写入范围以及撤权。覆盖 Runner、目录、凭证、调度、通知和知识库。
- 本轮通过执行存储与 SDK 变更 3.3 的 MUI 范围。聊天、支持中的兼容入口和完整发布覆盖继续按原任务验收。见 [MUI 工作台双端验收回执](../port-execution-storage-and-sdk/mui-execution-workbench-receipt.json)。

### 5.3 与 5.5 双端聊天、兼容入口及回退

- 真实 WKWebView 绑定当前账号拥有的个人 Codex Runner 后，发送一轮消息、从同一链接重开原会话，再停止第二轮生成。实际执行服务读回取消状态。桌面退出后，旧 iframe 的原生连接不能再读取生成结果。团队 Chromium 复验真实 Codex 回复、刷新恢复、项目隔离及退出。
- 同批兼容 Chromium 从新版默认入口切回旧入口，在原登录会话内通过旧书签打开原运行，批准原节点并验证附件摘要。旧入口记录 1,729 次请求和 253 项操作。三类隔离改动分别验证 MUI 裸调用、未登记旧入口请求和缺失的 Rust 操作引发当前 CI 检查失败。正向检查及双端运行回执见[聊天与入口合同回执](../port-execution-storage-and-sdk/execution-entrypoints-receipt.json)。
- LOOP、运行恢复、日志、产物、聊天及管理的操作和验收证据已链接到相应条目。退役顺序登记在[门户兼容与灰度回退](../../../docs/mantis/team-deployment.md#门户兼容与灰度回退)。5.3 与 5.5 验收通过。CI 命令已在本机复验，远程工作流结果随推送核对。

### 团队候选包与聊天存储回归

两套隔离的 macOS arm64 候选包均校验 95 个文件。第一套解包后经团队门户派发，真实 Runner 完成 `run-1797166204692491000`。网页审批后，原 Hub 任务进入待审核。第二套加入聊天生成存储接口，真实 Codex Runner 完成会话 `chat-a9f671c1dc3d40526e2a2e7fdd3530c8`。在 Chromium 核对登录、实际回复、刷新、项目隔离及退出。容量和最终发布继续按 7.5 与 7.6 验收。见[聊天生成存储验收回执](../port-execution-storage-and-sdk/execution-generation-storage-receipt.json)。

### 存储 2.1 聊天历史三库复验

三个关系库通过同一会话历史竞态合同。旧会话的摘要、消息尾部、原作者、原共享会话和分支版本可读。旧回执和旧分支编辑均被拒绝。HTTP 路由以两份独立存储验证改名只写入选定的仓储，越权访问权限保持一致。三库、路由及 15 项既有回归均通过，临时 MySQL 容器和 PostgreSQL 集群已清理。[聊天历史三库验收回执](../port-execution-storage-and-sdk/assistant-history-sql-contract-receipt.json)

### 存储 2.1 聊天定时任务三库复验

三个关系库均通过定时任务认领和旧结果拒绝。四项普通 HTTP 及调度回归覆盖新旧入口、仓储注入、接管后会话保留和按原任务清理。PostgreSQL 使用版本 5 目录、独立运行账号和 `verify-full` TLS 1.3。首次编译失败日志已留存，恢复原清理入口后通过。[聊天定时任务三库验收回执](../port-execution-storage-and-sdk/assistant-scheduled-task-store-receipt.json)。

### 存储 2.1 工作区与团队候选包复验

- SQLite 回归验证工作区租约冲突、恢复接力和旧完成请求拒写。PostgreSQL 16.15 经 `verify-full` TLS 通过分块归档、保存中断及旧令牌复验。
- 校验 macOS arm64 团队候选包的 95 个文件后，从解包目录启动服务。实际 Runner 和 Chromium 核对根路径与团队前缀下的工作区读写、终端、权限、版本冲突与关闭释放。
- 远程容量 7.5 与最终发布 7.6 保持开放。见 [工作区存储验收回执](../port-execution-storage-and-sdk/workspace-store-contract-receipt.json)。

### 存储 2.1 运行产物与旧工作台复验

SQLite 发布库、MySQL 8.4.13 和 PostgreSQL 16.15 通过产物上传中断重试、跨分块读取、旧内联内容和运行作用域复验。MySQL 补验工作区检查点分块与跨连接退避。Chromium 从已校验的 macOS arm64 团队包复跑旧工作台的审批、预览和下载，下载摘要与服务端一致。完整发布验收仍依赖 7.5 与 7.6。见 [运行产物存储验收回执](../port-execution-storage-and-sdk/run-artifact-storage-receipt.json)。

### 存储 2.1 日志和遥测分页复验

SQLite、PostgreSQL 和 MySQL 通过日志分页、事件来源过滤、订阅尾部和观测 ID 作用域合同。Chromium 使用当轮构建的执行服务复验 Rust WASM 恢复日志与遥测游标、去除重复帧、页面切换取消订阅及撤销权限。1,532 个 HTTP 顶层用例分 8 个进程运行，1,506 通过、26 按用例条件跳过。见 [日志与遥测验收回执](../port-execution-storage-and-sdk/run-timeline-storage-receipt.json)。

### 存储 2.1 运行控制、实例注册与审批复验

SQLite、PostgreSQL 与 MySQL 验证旧快照回写、过期实例路由、取消优先及版本冲突。团队候选包使用 PostgreSQL Hub 和独立 SQLite 执行库，真实 Codex Runner 完成从 Hub 派发到网页双审批的流程。原任务进入完成状态并回写 `tasks.md`；只读成员和跨团队账号的写操作被拒。见 [运行控制与接力验收回执](../port-execution-storage-and-sdk/run-control-store-receipt.json)。

### 存储 2.1 名额与工作区绑定复验

SQLite、PostgreSQL 与 MySQL 以两个连接池验证单名额队列。旧租约不能续租或改写工作区绑定，同一实例重新领用后取得新代次。团队候选包校验 95 个文件。实际 Runner 和 Chromium 验证根路径与团队前缀下的工作区读写、旧保存拒绝与只读权限。见 [运行名额与工作区绑定验收回执](../port-execution-storage-and-sdk/admission-workspace-store-receipt.json)。

### 存储 4.1 MongoDB 历史需求进度回填

打包 MUI 与 Rust WASM 通过 Chrome 派发需求。真实 Runner 执行，网页审批原运行。隔离 MongoDB 7.0.34 副本集中的测试进度被置为滞后后，独立 API 持续读到旧值。新 Worker 启动后，同一 API 读回原需求待审核，同一 Task 已完成。原 Run 修订和审批记录保持原值，同键仍返回原派发回执。另有七项真库竞态通过。见 [Worker 重启回填回执](../port-execution-storage-and-sdk/mongodb-v18-issue-task-history-reconciliation-receipt.json)。

### 存储 4.1 MongoDB 需求关闭与重开

打包 Chrome 通过 MUI 和 Rust SDK 派发，实际 Runner 执行并完成网页审批。项目写入人在原需求关闭、重开均收到 200。查看者看不到操作，直接尝试关闭返回 403。对端 API 读回重开状态，原 Task、Run、审批和派发回执保持原值，原需求各留一条关闭与重开审计。见 [关闭与重开回执](../port-execution-storage-and-sdk/mongodb-v18-issue-closure-receipt.json)。

### 存储 4.1 MongoDB v19 需求删除

打包 Chrome 经 Rust SDK 派发并审批真实 Runner 的运行。运行中删除和缺少强制确认均返回 409，只读成员返回 403。确认强制删除后返回 202。刷新后连接独立 API 实例，使用相同参数接续并返回 204。原 Task 派发回执和终态、Run 删除记录及原 Runner 清理回执均可复核。实际 v18 Worker 在线时 v19 拒绝升级，正常停机后显式升级保留原需求与 18 条原迁移记录。见 [MongoDB v19 需求删除回执](../port-execution-storage-and-sdk/mongodb-v19-issue-deletion-receipt.json)。

### 存储 4.1 MongoDB v20 定时需求与目录升级

MongoDB 7.0.34 隔离副本集运行两个正式 Worker 进程和真实原生 Runner。通过项目 API 配置并触发选定需求，只产生一个原 Task 和 Run。实际脚本、审批、清理和名额释放通过，后续触发为跳过。另在真库核对 v17 有活跃 Worker 心跳时升级会在改写目录前拒绝。实际 v19 Worker 正常停止后显式升级到 v20，原需求和 19 条迁移记录保留。见 [定时派发与升级回执](../port-execution-storage-and-sdk/mongodb-v20-project-issue-calendar-receipt.json)。

### 存储 4.4 原责任人为空的项目运行暂存

MySQL 8.4.13 到 TLS PostgreSQL 16.15 的离线暂存保留原责任人字段缺失、JSON `null` 及数值 `0`。正常项目读取仍使用既有成员权限，日志游标按原值返回。目标最后一条日志写入失败后，临时写入的运行、日志及四条派发回执全部回滚。实际旧库的停写、启写及回退仍按 4.4 验收。见 [双库暂存回执](../port-execution-storage-and-sdk/mysql-postgres-ownerless-project-stage-receipt.json)。

### 存储 4.4 已结算的父子 LOOP 运行暂存

MySQL 8.4.13 和 TLS PostgreSQL 16.15 的双库竞态测试保留两个项目内根运行及其五个子孙运行。正常接口读回原父节点、旧尝试、日志、子运行审批和产物。核对共享工作区和旧布局独立工作区的原清理回执。后置兄弟运行日志写入失败时整批回滚。实际旧库切换及回退仍按 4.4 验收。见 [父子 LOOP 暂存回执](../port-execution-storage-and-sdk/mysql-postgres-nested-run-families-stage-receipt.json)。

### 存储 4.4 跨库只读迁移预检

MySQL 与 PostgreSQL 只读账号分别通过权限实测。运维命令 `migration-plan` 在双库验证原项目范围、嵌套运行、目标锚点及冲突。回执保留原记录计数和稳定摘要。源内容改变但记录数相同，摘要也会变化。计划生成和拒绝均保持两个库的业务数据。持久暂存与独立核验见下节。见 [只读迁移预检回执](../port-execution-storage-and-sdk/mysql-postgres-readonly-migration-plan-receipt.json)。

### 存储 4.4 PostgreSQL v4 暂存批次与独立复核

隔离真库验证了目标仍有会话时拒绝暂存，以及失败时回滚原运行与批次回执。提交后输出丢失，原批次可从目标恢复，独立只读核验返回相同回执。保持行数或字节长度时更改日志正文、派发指纹或二进制分块均被拒绝。真实 v3 到 v4 升级保留原迁移账本，无责任人、嵌套运行和只读预检回归通过。生产启写和反向回退继续按 4.4 验收。见 [暂存批次回执](../port-execution-storage-and-sdk/mysql-postgres-durable-migration-batch-receipt.json)。

### 存储 4.2 ScyllaDB 原生 Runner 清理接力

隔离 ScyllaDB RF1 中，真实 Runner 在删除原工作区后、回执到达 API 前被终止。原名额仍持有。正式 Worker 接续同一过期清理任务，同一 Runner 身份在二次领取后提交原凭证。名额只释放一次，原脚本未重跑，后续任务完成。[清理接力回执](../port-execution-storage-and-sdk/scylladb-execution-native-cleanup-recovery-receipt.json)

### 存储 4.4 PostgreSQL v5 受控切换

隔离真库验证 PostgreSQL 启写与启写前中止。允许原 Worker 连接前，须先提交目标启写回执。成功启写时原 MySQL 持续拒绝写入。独立中止用例保持目标封锁，原 MySQL 恢复写入。真实 v4→v5 保留旧账本和批次回执。密钥缺失的首测日志已留存，临时配置补齐后用全新库复验。生产切换及反向恢复仍在验收范围内。[受控切换回执](../port-execution-storage-and-sdk/mysql-postgres-v5-execution-cutover-receipt.json)。

### 存储 2.1 Git 主机信任接口

SQLite、MySQL 8.4.13 和 TLS PostgreSQL 16.15 通过 SSH、HTTP、HTTPS 九种组合。两套连接竞争同一修订号时只有一次提交。旧 SSH 修订号、明文 HTTP 授权端口和 Runner 作用域保留。HTTP、Runner 和 Engine 定向回归共 15 项通过。 真库复现并修复 PostgreSQL 条件写入的方言问题。[三库验收回执](../port-execution-storage-and-sdk/git-host-trust-storage-contract-receipt.json)。

### 存储 4.2 ScyllaDB v17 需求关闭与重开

隔离 ScyllaDB RF1 从 v16 升到 v17 后保留 33 条原运行关联。排队运行阻止需求关闭，核对结算后保留原证据及审计。两个真实 API 进程分别写入和读回关闭、重开记录。只读成员写入和跨项目读取被拒。原生 Runner 执行及 Hub 审核继续通过，原 `tasks.md` 条目已回写。合入后的 Git HTTP 8 项与 Worker 租约 3 项回归均通过。[v17 需求历史验收回执](../port-execution-storage-and-sdk/scylladb-v17-issue-execution-closure-receipt.json)。

### 存储 4.2 ScyllaDB v18 原生需求派发

隔离 ScyllaDB RF1 上两个正式 API 同时提交同一需求派发键，均返回 201，并返回同一 Task 和 Run。不同入参复用原键、同一工作流重复首派、只读写入和跨项目请求均被拒。真实 Runner 仅执行一次并提交产物。对端 API 审批原运行后，替换 Worker 将同一 Task 推进到待审核，审计仅有一条派发事件。另一个用例通过真实 Runner、独立 Worker 和 Hub 复验原任务审核及 `tasks.md` 回写。两条链路的运行和任务标识分别记录在回执中。[v18 需求派发验收回执](../port-execution-storage-and-sdk/scylladb-v18-issue-dispatch-receipt.json)。

### 存储 4.2 ScyllaDB v19 需求删除

两个正式 API 和真实 Runner 验证原运行在审批后仍占用名额时不能删除。原 Worker 替换后，真实 Runner 完成原工作区清理，名额回执结算。项目成员强制删除与对端重试均返回 204，只读及跨项目写入被拒。两端普通查询隐藏已删除的需求、运行和产物入口，仍能读到同项目的无关任务。原派发回执、运行图、Runner 尝试及名额释放回执都保持一致。四项仓储测试与两个既有原生回归通过。[v19 需求删除验收回执](../port-execution-storage-and-sdk/scylladb-v19-issue-deletion-receipt.json)。

### 存储 4.2 ScyllaDB v20 需求日历

真库验证日历持久化、原到期实例接手、旧代次拒写、遗留索引修复、有界扫描及项目和 Runner 权限。四项仓储竞态用例通过，其中既有运行历史升级回归到 v20。[v20 需求日历存储验收回执](../port-execution-storage-and-sdk/scylladb-v20-issue-calendar-storage-receipt.json)。

### 存储 4.2 ScyllaDB v20 原生定时派发

两个正式 API、两个初始 Worker、独立的接任 Worker 与真实 Runner 复验单次到期触发。原 Runner 离线时保存准备记录，初始 Worker 停止且夹具租约到期后，原身份重连，接任 Worker 用同一到期记录完成一个 Task 和一次 Run。管理 API 核对项目范围与读写权限，原运行经审核和清理，旧代次不能改变结果。七项真库仓储用例和真实原生进程用例均通过。[原生定时派发回执](../port-execution-storage-and-sdk/scylladb-v20-native-issue-calendar-receipt.json)。

### 存储 4.2 ScyllaDB v21 项目 Runner 自动分配

15 项真库存储执行验证原顺序、旧分配封存、已获得首次租约的固定归属和 v20 到 v21 升级。25 项固定准入、Worker 和日历回归通过。三个原生回归及真实 Chrome 自动派发复验通过。MUI 在丢失响应后沿用原派发键和 Run，Worker 换手后两个真实 Runner 按先后领取。独立 Hub 原任务接受执行审批及产物，完成 Hub 审核与原 `tasks.md` 回写。浏览器复验使用已登记摘要的嵌入资源及本轮原生构建。首次夹具的匿名权限预期已修正。隔离 RF1 容器及网络已清理。[项目 Runner 自动分配回执](../port-execution-storage-and-sdk/scylladb-v21-project-auto-runner-receipt.json)。

### 存储 4.2 ScyllaDB v21 自动分配取消与恢复

真实 ScyllaDB 单成员的 12 次取消竞态用例涵盖原待处理票据恢复、延迟放置封存、终态回执结算，以及取消和首次租约竞争。34 项仓储回归和三个正式原生场景通过。实际 Chrome 回归验证普通自动派发的原键重放与 Hub 的审批回写。取消用例走存储协调器，公开 API 的取消范围保持现状。[自动分配取消验收回执](../port-execution-storage-and-sdk/scylladb-v21-project-auto-cancellation-receipt.json)。

### 存储 4.4 PostgreSQL 只读反向预检

真实 MySQL 8.4.13 和验证 TLS 的 PostgreSQL 16.15 完成正向激活，再由原运行账号写入一个已结算的父子运行和完成的 Issue Task。撤销运行账号连接权后，独立只读登录生成反向清单，覆盖三条运行和两个产物。错误数据库身份、仍有连接权限的运行账号及未结算的租约均阻断。重复生成得到同一摘要，保持日志行数的修改改变摘要，等长的产物变更被内容校验拒绝。 本次由实际 PostgreSQL 运行账户完成写入后复验。首次测试预期的权限拒绝层级有误，修正后在全新隔离库复验。

[反向预检回执](../port-execution-storage-and-sdk/postgres-mysql-readonly-reverse-plan-receipt.json)

### 存储 4.4 PostgreSQL 反向暂存输入

真库在正向启写后复验三条运行、两个产物的旧预检，并从审核过的只读快照交付 17 个关系的类型化数据。验证微秒时间、原派发键、完成的 Issue Task、空值语义和两个原始产物分块。无效摘要、缺失运行、精度损失、未覆盖记录、游标或内容异常均阻断。传输期间恢复写入账号连接权时，末尾停写检查拒绝后续提交。首次测试因夹具空闲读取会话触发围栏，修正夹具后复验通过。MySQL 候选尚未导入。[反向暂存输入验收回执](../port-execution-storage-and-sdk/postgres-mysql-reverse-stage-input-receipt.json)。

### 存储 4.4 MySQL 反向暂存行写入与回读

隔离 MySQL 8.4.13 验证真实行插入与按 PostgreSQL v1 格式回读。毫秒列在写入前被拒，目标列扩至微秒后精确读回。排序规则下的 ID 冲突触发回滚；等行数修改 BLOB、空值或时间均改变摘要。该测试使用独立行夹具，实际反向批次暂存、接管和回退仍待验收。[MySQL 暂存行验收回执](../port-execution-storage-and-sdk/mysql-reverse-stage-row-codec-receipt.json)。

### 存储 4.4 MySQL 反向候选库围栏与账本

真实 MySQL 8.4.13 的独立候选库验证同一事务中的数据与暂存回执、原批次重放和只读目标复核。原围栏将 GTID 压缩线程识别为前台会话，同实例只读确认其内部线程身份后修正。复验同时确认该线程存在和真实管理员连接仍被拒。[候选账本验收回执](../port-execution-storage-and-sdk/mysql-reverse-candidate-journal-receipt.json)。

### 存储 4.4 PostgreSQL 到 MySQL 三库反向暂存

原 MySQL 8.4.13 持久停写，TLS PostgreSQL 16.15 启写并提交实际业务数据后重新排空。独立 MySQL 8.4.13 候选库在账本末步故障时完整回滚，复验导入 3 条运行、4 条派发回执和 2 个产物。两个源连接均不可用时可重放同批次，独立只读账户重算摘要并拒绝目标日志漂移。三套数据库均通过测试清理。候选运行账户保持锁定，发布写入接管和回退仍待验收。[三库反向暂存回执](../port-execution-storage-and-sdk/postgres-mysql-three-store-reverse-stage-receipt.json)。

### 存储 4.4 反向暂存运维命令

真实三库通过 `migration-reverse-stage` 和 `migration-reverse-verify` 跑通晚期故障回滚、首次暂存、无源重放和独立只读复核。CLI 读回相同回执，目标内容漂移时拒绝复核。构建实际 ARM64 命令并校验两个 Make 入口，缺少项目参数时无标准输出。三套数据库均完成清理，原库仍符合停写条件。[运维命令验收回执](../port-execution-storage-and-sdk/postgres-mysql-reverse-operator-cli-receipt.json)。


### 存储 4.4 候选 MySQL 写入交接

两个独立三库场景分别复验授权和授权前中止。真实 Worker 和普通账号在授权后写入候选 MySQL，原两套数据库持续隔离，重试返回同一回执，写入之后的中止请求被拒。授权前中止可恢复 PostgreSQL 的原运行账号并提交一笔项目写入，同时保留两个 MySQL 的写入隔离。两个场景均保留原始回执、进程证据和清理记录。正式发布拓扑继续按相应 OpenSpec 验收。[反向写入交接回执](../port-execution-storage-and-sdk/postgres-mysql-reverse-runtime-handoff-receipt.json)。

### 存储 4.4 MySQL 到 MongoDB 离线暂存

MySQL 8.4.13 和 MongoDB 7.0.34 认证单成员副本集复验了冻结项目的原运行、三条派发凭证和两个产物。真实双库复验通过第四账号拒绝、候选回执末步故障整批回滚、两批次争抢、缺少源连接时的原回执重放、独立只读核验及同长度篡改识别。首轮权限错误及原始探针保留，修正集群用户查询权限后通过。候选启写和反向迁移仍待验收。[离线暂存回执](../port-execution-storage-and-sdk/mysql-mongodb-offline-project-stage-receipt.json)。

### 存储 4.4 MySQL 到 MongoDB 离线命令

真实 MySQL 8.4.13 与 MongoDB 7.0.34 单成员认证副本集复验四个 `mantis-execution` 命令，两个实际执行的 Make 目标返回与原暂存逐字节相同的 JSON。末步故障回滚、竞争批次、无源重放、只读核验和产物篡改拒绝均通过。四个 Make 目标另完成命令参数检查。临时数据库与网络已按夹具记录清理。[迁移命令验收回执](../port-execution-storage-and-sdk/mysql-mongodb-offline-operator-cli-receipt.json)。

### 存储 4.4 ScyllaDB v22 历史运行标识

四项 RF1 真库用例通过 v21 到 v22 的迁移历史保留、旧原生派发、历史运行读取与状态投影。隔离 CQL 夹具核对发布前不可见、发布后按原 ID 读取审批和二进制产物，原封存、删除回执仍有效。实际 MySQL 导入、源数据完整性核验和启写交接继续验收。[历史运行标识验收回执](../port-execution-storage-and-sdk/scylladb-v22-mysql-historical-identity-receipt.json)。

### 存储 4.4 MongoDB 隔离写入交接

三个独立真库场景分别验证授权、授权前中止和并发决策。真实 Worker 和专用账号在候选授权后写入，原 MySQL 保持停写。中止场景恢复原库写入且候选继续封锁。错误账号、摘要和普通启动路径被拒，精确重试重放同一决定。首次测试补齐夹具控制令牌后通过，产品二进制未更换。通用团队 API、授权后的回退和发布拓扑仍待验收。[隔离写入交接验收回执](../port-execution-storage-and-sdk/mysql-mongodb-guarded-worker-handoff-receipt.json)。

### 存储 4.4 MySQL 到 ScyllaDB v23 离线暂存

认证且校验 CA 与主机名的 ScyllaDB RF1 候选完成真实 MySQL 源的冻结导入。并发操作只提交一个发布回执，按原键可无源重放。适配器读回原审批、日志、遥测与产物。独立核验阻断同长度内容篡改，候选运行入口仍受围栏约束。首次测试编译及两次启动夹具错误均留档，修正测试准备后通过。[离线暂存验收回执](../port-execution-storage-and-sdk/mysql-scylladb-v23-offline-stage-receipt.json)。

### 存储 4.4 MySQL 到 ScyllaDB v23 运维命令

同一份 macOS arm64 原生二进制通过真实 MySQL 8.4.13 和认证 TLS ScyllaDB 2025.1.17 联验。CLI 先执行实际暂存，随后独立复核和无源重放读回原始 JSON。四个 Make 入口使用同一预构建二进制，标准输出与各自的 CLI 回执逐字节一致。空项目范围被拒，离线候选的普通 API 和 Worker 仍拒绝启动。目标启写、启写后的回退和发布拓扑继续验收。 双库用例在 9.67 秒内通过，临时数据库与网络已清理。 [运维命令验收回执](../port-execution-storage-and-sdk/mysql-scylladb-v23-offline-operator-cli-receipt.json)。

### 存储 4.4 MySQL 到 ScyllaDB v24 隔离写入交接

MySQL 8.4.13 和 ScyllaDB 2025.1.17 认证 TLS RF1 分别使用全新夹具复验。授权用例通过 11.27 秒，中止用例 6.46 秒，竞争用例 6.48 秒。授权后真实 Worker 写入心跳、同项目新运行认领和 Runner 任务，退出后注销心跳。原 MySQL 在该场景保持冻结。授权前中止恢复原库写入，同一项目通过原库完成更新。两项竞争请求仅有一项成功，独立复核及精确重放读回原回执，普通 API 和 Worker 仍被候选围栏拒绝。首轮测试编译修正了未使用导入，正式执行二进制沿用原构建。通用 API、启写后的反向对账和跨物理机发布继续验收。 [真实双库交接回执](../port-execution-storage-and-sdk/mysql-scylladb-v24-guarded-worker-handoff-receipt.json)。

### 存储 2.1 会话 MR 交付存储

聊天结束后的合并请求查询、认领和需求写回通过执行存储接口调用。关系库在同一事务内保留原归属和首位登记者，更新需求交付列表。SQLite、MySQL 8.4.13、TLS PostgreSQL 16.15 各通过旧记录和项目范围、并发唯一认领以及写入失败回滚三项合同。首次 HTTP 测试发现已绑定需求的共享会话返回 409，修复后继续核对数据库中的当前关联，拒绝迟到的旧会话写入。真实 HTTP 路由的成员请求返回 200，跨项目账号返回 403。选定存储接收变更，主连接保持原数据。11 项 HTTP 回归与 17 项交付回归通过。 [三库与 HTTP 验收回执](../port-execution-storage-and-sdk/conversation-mr-storage-contract-receipt.json)。

### 存储 4.2 ScyllaDB v25 受保护 Git HTTPS 检出

派发冻结仓库和基线分支。Runner 领取时复核项目权限与主机授权，解密凭据经领取响应交付。两项仓储竞态通过，真实 API、Worker 和原生 Runner 从本地私有 TLS Git 检出指定提交及工作分支。任务入队后更改仓库默认分支，原执行与同键重放均沿用冻结分支。公开凭据接口及持久任务无明文。排队后撤销主机授权，领取拒绝检出，Git 源未收到新请求。首次复验修正夹具广播地址及管理员初始化，执行服务和 Runner 沿用同一构建。 原生用例通过用时 11.21 秒，临时数据库与运行文件已清理。[真实 Runner 验收回执](../port-execution-storage-and-sdk/scylladb-v25-protected-git-https-receipt.json)。

### 4.4 MongoDB 反向迁移源围栏

真实 MySQL 8.4.13 与认证 MongoDB 7.0.34 单成员副本集中，已授权 Worker 先启动并由候选运行账号提交项目更新。下线 Worker、撤销运行账号后封存 MongoDB 当前数据，独立账号复核原 MySQL 停写、复制集身份与 BSON 指纹。原运行账号复建后，旧授权仍无法启动 Worker。用例验证启写后的数据漂移、活跃会话、未结束事务、项目范围和精确回执重放。MongoDB 7.0.34 的运行状态检查使用主节点本地读取，业务快照和多数派回执独立校验。双库用例在 8.59 秒内通过。MySQL 行转换、反向暂存、对账和接写继续验收。 [真实双库复核回执](../port-execution-storage-and-sdk/mongodb-mysql-reverse-source-fence-receipt.json) · [MongoDB 7.0.34 运行状态查询实现](https://github.com/mongodb/mongo/blob/r7.0.34/src/mongo/db/pipeline/document_source_current_op.h#L62-L89)。

### 4.4 合并候选 ScyllaDB v25 写入交接回归

同一候选包含 ScyllaDB v25 受保护 Git 与 MongoDB 反向源围栏。5 项数据库 CLI 与配置竞态回归通过。真实 MySQL 8.4.13 与认证 TLS ScyllaDB 2025.1.17 RF1 再次通过授权写入和 Worker 领单。独立读取版本账本确认 v25 迁移已应用，摘要与当前 CQL 文件一致。首个夹具停在宿主机证书检查，改用 OpenSSL 3 后沿用同一组二进制，在全新夹具通过。源码清单在测试前后一致。 [合并候选验收回执](../port-execution-storage-and-sdk/combined-execution-storage-handoff-regression-receipt.json)。

### 4.4 ScyllaDB v25 反向迁移源封存

真实 Worker 先在 ScyllaDB v25 写入。封存命令核对原 MySQL 持久停写、Worker 权限已撤销、登录已禁用且连接已排空，再以 LWT 记录精确快照。独立核验可识别原生任务篡改，封存回执可精确重放。仍带 TTL 的数据单元或主键行标记会阻断封存。重建旧角色后，原授权仍不能启动 Worker。MySQL 8.4.13 与认证 TLS ScyllaDB 2025.1.17 RF1 真库用例在 13.62 秒内通过。首轮夹具停在磁盘门槛，换用全新夹具后通过。类型化导出、事务导入与回切继续验收。 [真实双库封存回执](../port-execution-storage-and-sdk/scylladb-mysql-reverse-source-fence-receipt.json)。

### 7.6 团队安装包运维链接回归

团队归档提供本地数据库运维手册、Hub SQLite 与 PostgreSQL 切换步骤，以及 33 份对应验收回执。三项打包器回归验证压缩包结构、可执行权限、SHA256SUMS、相对链接和标题锚点。专项验收使用当前文档及实际回执，二进制和前端资源为受控夹具。路径穿越、未收录回执和符号链接会使打包失败，并保留既有归档。源码流程按归档记录的修订号定位。实际发行制品构建及部署继续按 7.6 验收。[打包器回归回执](team-package-runbook-regression-receipt.json)。

### 4.4 MongoDB 到 MySQL 反向预检与类型化导出

导出绑定冻结的 MySQL 基线、MongoDB 封存回执及快照摘要。新运行由 MongoDB 原生仓储写入。双库用例保留稀疏事件序号 0、2、6、SQL NULL 与 JSON null、审批状态、日志与遥测游标及二进制产物。预检两次返回逐字节相同的 JSON，核对两条运行、四条派发键和三个产物。未知原生变更、悬空派发及无法精确落入 MySQL 的时间值都被拒绝。MySQL 候选库的事务导入、目标对账与启写继续验收。 [双库类型化导出回执](../port-execution-storage-and-sdk/mongodb-mysql-reverse-stage-input-receipt.json)。

### 7.6 Node.js 22 打包器回归

在官方 Darwin arm64 Node.js 22.23.5 再次运行三项打包回归。核对发行归档 SHA-256，追踪四次子打包进程均使用已核验的 Node.js 22。首次追踪受 macOS 路径别名影响，按真实文件路径核对后复跑通过。二进制与静态资源仍使用夹具。 [Node.js 22 验收回执](team-package-runbook-node22-compatibility-receipt.json)。

### 4.4 MongoDB 到 MySQL 反向事务暂存

真实原 MySQL 8.4.13、认证 MongoDB 7.0.34 和独立候选 MySQL 8.4.13 通过三库联验。暂存提交前进行真实源复核，再注入末步拒绝，业务行与回执整批回滚。目标库实际拒绝回执写入时也完整回滚。成功后用目标 SQL 读回稀疏事件、SQL NULL 和 JSON null、游标与产物字节。首次暂存、无源重放、独立复核和还原篡改后的核验均返回逐字节相同的回执。原 MySQL 持续冻结，普通候选运行时拒绝启动。真库用例在 10.01 秒内通过。候选启写和实际回切继续验收。 [真实三库暂存回执](../port-execution-storage-and-sdk/mongodb-mysql-reverse-candidate-verification-receipt.json)。

### 7.6 macOS 实际归档构建资源检查

在独立 RAM 源码快照中运行正常 Make 入口。原生 Hub 和 npm 依赖步骤通过。门户 WASM 构建期间，物理盘余量接近 5 GiB 下限，守卫在仍有 12,066,816 字节余量时主动停止。RAM 卷已卸载，原源码快照逐文件一致。本次未产出归档。接下来验证宿主 Go 缓存只读复用、构建写入留在 RAM 的路径。[实际构建记录](team-package-real-macos-build-attempt-receipt.json)。

### 7.6 Go 构建缓存隔离复验

在 Go 1.26.11 的两次实际构建中，首次从宿主只读缓存命中 178 次，第二次关闭代理后从 RAM 命中 184 次。宿主缓存元数据摘要前后一致。首次夹具误判非法写入的错误文本，修正断言后重新验证，错误长度和错误摘要均未发布缓存索引。实际安装包继续通过正常 Make 入口构建。[缓存复验回执](team-package-go-cache-ram-smoke-receipt.json)。

### 4.4 MongoDB 到 MySQL 隔离启写与中止

两套隔离三库夹具分别通过启写授权 14.44 秒和中止 10.90 秒。授权后真实 Worker 写入心跳并完成受限项目更新。中止保持原暂存数据及停写。每个终态的首次决策、无源重放和独立复核逐字节相同。旧 MongoDB 登录重建后仍被原生停写拦截。正式流量切换和启写后再次回退继续验收。 [真实三库验收回执](../port-execution-storage-and-sdk/mongodb-mysql-reverse-runtime-handoff-verification-receipt.json)。

### 7.6 macOS arm64 实际团队归档

在独立 RAM 源码快照以实际 Make 入口构建 macOS arm64 团队包。归档含 146 个文件，完整核对 SHA256SUMS 中的 145 项。5 个原生二进制、两套 Web 资源、7 份运维指南和 35 份 JSON 回执均通过复核。Portal Go 测试、3 项归档回归及 589 项 Chatbot 测试通过。已修正 YAML 缓存缺口、Portal 入口排除和测试 umask。归档来自含未提交更改的源码快照。正式制品安装和远程容量继续验收。 [归档验收回执](team-package-real-macos-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 类型化反向导出

在原 MySQL 8.4.13 与认证 TLS ScyllaDB v25 中，已结算场景通过 13.31 秒。两次 CLI 计划逐字节一致，API 按原摘要读回 2 条运行、4 个产物及原生 Runner 回执。审批产物 ID 与 Blob ID 分别保留 92 与 80 字符，稀疏游标、审批、二进制字节和原生纳秒事件均核对通过。未结算及错误索引分别在 6.22 秒和 7.69 秒通过拒绝复验，CLI 标准输出为空。候选暂存、对账和启写继续验收。 [真库导出验收回执](../port-execution-storage-and-sdk/scylladb-mysql-reverse-typed-rows-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 候选事务暂存

真库使用原 MySQL 8.4.13、认证 TLS ScyllaDB v25 和独立 MySQL 8.4.13 候选实例。SQL 053 记录版本、摘要与应用时间，候选列核对 191 字符及 DATETIME(6)。业务行、102 条原生记录和 1 条回执同一事务提交。真实源末步拒绝和候选回执写入失败均让整批回滚。首次暂存、无源重放和独立无源核验回执逐字节一致。窄主键、原生归档篡改及普通运行登录启动均被拒绝。真库竞态用例通过 21.30 秒。继续对账原生执行记录及验收启写。 [真实三库暂存回执](../port-execution-storage-and-sdk/scylladb-mysql-reverse-candidate-verification-receipt.json)。

### 7.6 既有团队归档解包与执行复验

从同一份 macOS arm64 团队归档实际解包，完成 Hub SQLite v62 与 Execution SQLite v1 的独立初始化和启动审计。篡改临时 Execution 账本后，服务在监听前拒绝启动。Chromium 从带前缀的同源门户派发任务，包内 Shell Runner 完成实际执行，节点审批后运行 run-1797289490365543000 对应的原 Hub 任务回到待审核。核对 86 个请求、WASM、权限回收及静态资源字节。测试服务、临时库及 RAM 卷已清理。远程容量和正式发布双路径仍待验收。 [安装与 Runner 验收回执](team-package-installed-loopback-verification-receipt.json)。

### 4.4 ScyllaDB 原生执行记录对账预检

真库预检以已独立核验的候选暂存回执为输入，仅使用候选只读账号，在两端源连接均缺席时复核终态运行、租约代数、审批、稀疏事件游标、清理及名额释放。首次复验识别到运行 JSON 省略租约代数，改用原生列后以 21.50 秒通过。错误回执退出码为 1，标准输出为空。预检列出清理载荷读回、纳秒时间精度、Runner 历史写入、标识列宽和旧会话退役五项。核对后候选仍保留 2 条运行、102 条归档及 1 条暂存回执，三张 Runner 历史表均为空。 [真实三库只读预检回执](../port-execution-storage-and-sdk/scylladb-mysql-reconciliation-preflight-verification-receipt.json)。

### 2.1 普通项目定时调度存储

普通项目调度使用选定存储完成路由、认领、执行记录及共享发布。认领与执行历史同一事务提交，完成状态、统计和通知发件箱一同写入。SQLite、MySQL 8.4.13、PostgreSQL 16.15 三库竞态合同通过。8 项 HTTP、42 项调度与 Cron、19 项仓储及 5 项引擎回归通过。另有 6 项旧 MySQL 子用例因单独连接变量未配置而跳过。 [三库及路由验收回执](../port-execution-storage-and-sdk/project-schedule-storage-contract-verification-receipt.json)。

### 4.4 ScyllaDB 反向候选 Runner 历史目录 054

候选 MySQL 的独立 SQL 054 在真实三库中完成安装、审计和逐字节重放。Runner 任务及事件标识列扩至 191 字符，保留 DATETIME(6) 与精确 UTC 纳秒时间列。常规 SQL 读取通过旧日期列回退、精确时间读取与清理载荷两项竞态测试。三库用例在 23.36 秒通过，核对 DDL 中断续跑、错误回执、未锁账号和时钟列篡改拒绝。原暂存回执仍可复核，Runner 历史表仍为空。产品用例退出码为 0。Docker 首次清理短暂断连使外层脚本退出 1，随后补验容器、网络与 RAM 卷全部清理。 [054 真实三库验收回执](../port-execution-storage-and-sdk/scylladb-mysql-runner-history-catalog-054-verification-receipt.json)。

另起独立 MySQL 8.4.13 测试库补跑此前跳过的 6 项调度回归。执行统计、搜索转义、使用量、历史保留及删除、派发上限与共享版本全部通过竞态测试，总用时 15.798 秒。本次无跳过。测试容器和 RAM 卷已清理。 [MySQL 调度补验回执](../port-execution-storage-and-sdk/project-schedule-legacy-mysql-regression-receipt.json)。

### 4.4 ScyllaDB 反向候选 Runner 历史写入 055

三库竞态用例通过，耗时 30.70 秒。独立候选提交了一条休眠 Runner、两条终态任务和两条稀疏事件。对账保留了清理见证和纳秒时间，旧会话已退役。首次写入、无源重放及独立只读复核逐字节一致。最后一次源检查失败或 MySQL 拒绝回执插入时，业务行和回执一并回滚。候选运行入口仍受停写锁保护。启写和回退继续验收。 [055 三库验收回执](../port-execution-storage-and-sdk/scylladb-mysql-runner-history-055-verification-receipt.json)。

### 7.6 macOS 新候选自签安装与 Runner 复验

正常 Tauri 发布构建使用已冻结的 6,626 项源码输入，生成 macOS arm64 自签 DMG。映像校验、主应用及五个可执行文件的逐个严格签名检查均通过。从只读映像复制安装后，真实 WKWebView 选中了迁移后的项目。Hub SQLite 从 SQL 009 升级至 SQL 062，执行 SQLite 使用 SQL 001。重启保留原数据和 Runner，篡改账本会阻止启动。

隔离环境中的实际 Terminal Runner 在 Docker 不可用时完成运行 `run-1797292116967114000`，审批后将原清单回写为 `synced`。测试复验了中断 DDL 的回滚及目录锁、端口冲突、只读目录三个启动拒绝。所有临时资源均已退出，物理盘最少余量 7,054,827,520 字节。

快照包含 MongoDB v21 后端代码，早于 ScyllaDB 056 和 v21 前端绑定。共享工作区在快照冻结后继续更新，外层防护脚本因此返回 1。构建、映像校验及实装各自退出码均为 0。该制品用于 macOS 本地自签范围。最终提交双路径复验和远程容量仍开放。 [新候选实装回执](local-macos-frozen-release-verification-receipt.json)。

### 7.6 ScyllaDB 反向对账指南归档

团队归档的 README 现在可从解压目录直接打开 ScyllaDB → MySQL 离线反向暂存指南，沿相对链接核对 6 份真实回执。回执覆盖源封存、类型化导出、053 事务暂存、只读预检、054 目录及 055 Runner 历史写入。候选库保持离线，启写按独立流程验收。

发布 CI 同版本 Node v22.23.5 和本机 Node v26.7.0 各通过 4 项打包回归。夹具使用真实文档和回执，逐文件核对归档、链接和 `SHA256SUMS`。越界路径、未经验证的回执、原始数据库夹具和符号链接均被拒绝。完整团队包仍须从最终发布提交重建并安装。 [指南归档回执](team-package-scylladb-reverse-guides-verification-receipt.json)。

### 4.4 ScyllaDB 到 MySQL 056 受限授权与中止

独立三库用例均通过。授权候选通过仓储启动校验，读回原执行历史与稀疏纳秒事件，并持久写入 Worker 心跳和项目名称。中止候选拒绝运行账号。两种决定都保留源停写，证明末步失去持久停写时事务回滚，也核对了无源重放和独立复核返回完全相同的回执。真实 Worker 进程启动与退出、通用工作流和启写后回退仍待验收。 [056 受限启写与中止回执](../port-execution-storage-and-sdk/scylladb-mysql-return-056-guarded-runtime-verification-receipt.json)。

### 4.1 签名桌面制品的 MongoDB v21 双 Worker 复验

从已实装的自签 DMG 取出并验签实际执行服务和 Runner。两 API、两 Worker 和真实 MongoDB 7.0.34 复验 v20 需求日历及 v21 项目定时触发。两 API 同步到原 Run 的持久待审版本后，旧尝试返回 409，当前尝试返回 200。原 Task、Run、清理和名额释放均通过核对。随后验证唯一派发、空业务标识的跳过回执和停用。

私有 Go 输入 18 项哈希一致，集成测试退出 0。共享工作区在封存后继续合入 ScyllaDB 4.2 路由，外层脚本因此返回 1。制品包含 v21 后端，当前 Web WASM 与 Tauri 前端绑定的发布验收继续开放。 [MongoDB v21 双 Worker 回执](../port-execution-storage-and-sdk/mongodb-v21-project-schedule-dual-worker-verification-receipt.json)。

### MongoDB v21 项目调度的双端复验

团队 Chromium 与 macOS Tauri 实际 WKWebView 均通过隔离 MongoDB 的项目调度用例。Tauri 进入同一主窗口，保存后由第二套执行 API 读回版本 1。只读成员查阅已有派发与跳过历史，通过相同 WASM 尝试写入返回 403。Rust 原生 IPC 另有独立合同回执。当前记录对应作用域与签名验收构建，远程容量及最终制品继续按 7.5 和 7.6 验收。 [双端回执](../port-execution-storage-and-sdk/mongodb-v21-tauri-wkwebview-schedule-verification-receipt.json)。

### 7.6 ScyllaDB v28 Worker 与固定任务回执归档

团队包的反向对账指南可从解包目录打开 v28 Worker 进程与固定任务两份三库回执。Node v26.7.0 的四项打包回归通过，核对相对链接、回执原始字节、`SHA256SUMS` 和异常输入。用例使用现行指南及真实 CI 回执，二进制和页面资源使用小型夹具。最终提交的团队制品构建及安装仍按 7.6 验收。 [Worker 进程回执](../port-execution-storage-and-sdk/scylladb-worker-process-v28-live-receipt.json) · [固定任务回执](../port-execution-storage-and-sdk/scylladb-worker-workload-v28-live-receipt.json)。

### 7.6 ScyllaDB v26 真库回执的归档校验

新增已验收的 v26 单库 TLS 权限组件回执后，团队打包器四项回归通过，核对了文件白名单、归档相对链接及 SHA256SUMS。此轮使用真实指南和证据，归档中的可执行文件沿用受控测试夹具。 [归档校验回执](../port-execution-storage-and-sdk/project-archive-dispatch-boundary-verification-receipt.json)。

### 7.6 SQL 029 回切指南与授权回执

反向对账指南补齐 SQL 029 只读规划、目录安装、签发、独立复核、分角色启动与写入后回退的操作顺序。团队打包回归通过 4 项，核对包内指南及回执链接、文件内容和归档校验和。指南的四段 v29 命令通过 Bash 语法检查。最终发行制品与两条部署路径继续按 7.6 验收。 [反向对账指南](../port-execution-storage-and-sdk/scylladb-mysql-reverse-candidate.md) · [三库授权回执](../port-execution-storage-and-sdk/scylladb-worker-workload-v28-live-receipt.json)。

### 7.6 ScyllaDB 首次领单前取消的归档回执

团队包的反向对账手册附上三库验收回执。手册说明如何核对原派发键、零尝试取消、释放票据和 SQL `NULL` 清理时间，并把该场景的操作范围限定到候选库离线预检。四项打包回归通过，核对手册链接、回执原始字节及 `SHA256SUMS`，并拒绝路径穿越、未审计回执和符号链接。最终发布制品的实际构建与双路径部署继续验收。 [离线对账手册](../port-execution-storage-and-sdk/scylladb-mysql-reverse-candidate.md) · [零尝试取消三库回执](../port-execution-storage-and-sdk/scylladb-zero-attempt-reverse-verification-receipt.json)。

### 7.6 MongoDB v23 升级和 v21 双端回执归档

团队手册的数据库矩阵登记 MongoDB v23 目录升级与项目历史读取，以及 v21 项目调度的团队 Web 和真实 WKWebView 验收。升级步骤按候选 `status` 的实际目标版本检查已应用清单、摘要和登记时间，历史迁移批次继续使用原签发回执。四项打包夹具回归和两份 OpenSpec 严格校验通过。最终团队归档与本地安装制品继续验收。 [团队部署手册](../../../docs/mantis/team-deployment.md#mongodb-执行启动与目录管理) · [v23 真库回执](../port-execution-storage-and-sdk/mongodb-business-evidence-verification-receipt.json) · [v21 双端真库回执](../port-execution-storage-and-sdk/mongodb-v21-tauri-wkwebview-schedule-verification-receipt.json)。

### 4.4 MySQL 到 MongoDB 派发账本交接

真实 MySQL 8.4.13 和 MongoDB 7.0.34 认证 TLS 副本集以 v2 格式暂存 2 条 Run、4 条派发尝试和 2 条 Task，保留普通需求 Run 的原 Task 关联。篡改账本完成时间 1 ns 后，独立核验和授权均拒绝候选。修复后真实 Worker 写入心跳并完成隔离项目写入，读回原 Task，源 MySQL 持续停写。独立真库和固定执行 HTTP 回归验证原 ID 接续、新代次、并发重放和任务访问权限。 [验收回执](../port-execution-storage-and-sdk/mysql-mongodb-issue-dispatch-handoff-verification-receipt.json)。

### 4.4 MongoDB v2 回迁原派发账本

隔离三库实测回迁 4 条原派发尝试、2 条原 Task 和 3 条已结算 Run 到不同 UUID 的 MySQL 候选库。比对 BSON 归档、原生记录和 SQL 账本。核验拒绝 BSON 字节变化及账本时间 1 ns 的篡改，末步失败后整批回滚。授权后真实候选 Worker 写入心跳并进行受限项目更新，两端原写入路径保持冻结。接管后产生的手动派发见 v3 验收。 [三库验收回执](../port-execution-storage-and-sdk/mongodb-mysql-issue-dispatch-roundtrip-verification-receipt.json)。

### 4.4 MongoDB v3 回迁接管后的原生派发

MySQL 8.4.13、认证 TLS MongoDB 7.0.34 和独立 MySQL 8.4.13 候选的真库验收通过。用执行仓储发布并结算一个沿用原 Task ID 的首发和一个 75 字符 ID 的重跑。候选以 SQL 058 保留 6 条尝试、3 条 Task、5 条 Run。原回执和带纳秒时间的 Run BSON 按原字节存档，独立验证拒绝原生证据篡改。授权后实际候选 Worker 写入心跳，旧 MongoDB 全局停写与原 MySQL 冻结仍有效。首轮因工作流正常补默认值而拒绝。按执行服务的规则核验已认证原版本后通过。定时派发、未结算历史、ScyllaDB 派发账本、远程容量和正式发布仍待验收。 [三库验收回执](../port-execution-storage-and-sdk/mongodb-mysql-native-issue-roundtrip-verification-receipt.json)。

### 7.6 同一候选的本地安装与团队部署

干净提交 199ce4dc 分别构建 macOS arm64 自签 DMG 和团队 Web 归档。DMG 通过镜像校验及实装签名校验。WKWebView 打开迁移后的项目，Hub SQLite 从 009 升到 062，历史迁移、Keychain 和重启数据均保留。无 Docker 的 Terminal Runner 完成任务及清单回写。验收同时覆盖迁移中断回滚、审计摘要冲突和未授权访问。签名范围为本地自签。 [安装与部署回执](release-candidate-199ce4dc-verification-receipt.json) · [安装说明](../../../docs/mantis/development.md#执行数据库和安装介质)。

团队归档核对 178 个文件的摘要。真实 Chrome 与随包服务及 Shell Runner 走通派发、执行和网页审批，原 Hub 任务进入待审核，产物保留原尝试关联。浏览器核对 86 次请求及只读成员、跨项目和撤销凭证的写入拒绝。本轮归档复验使用 macOS arm64 隔离 SQLite。Linux PostgreSQL 容量沿用第 7.5 节独立作业。各数据库后端的启写与恢复继续按 PORT 验收。 [部署与回退指南](../../../docs/mantis/team-deployment.md#门户兼容与灰度回退) · [Linux 容量证据](https://github.com/bingocatlion/agent-task/actions/runs/49494789681)。
