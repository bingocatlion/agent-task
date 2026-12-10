# Mantis 验收记录

## Hub Go 竞态测试

在仓库根目录运行 `bash scripts/test-mantis-hub-race.sh`，并行执行 Hub 的六组测试及其余 Go 包。GitHub Actions 使用同一入口。可传入 `hub-0` 至 `hub-5` 或 `packages` 复跑某一组。

## 第一阶段已验证

| 范围 | 验证方式 |
| --- | --- |
| 并发领单、依赖、租约与接力 | 同一 Go Hub 上两个独立 MCP 会话并发领到不同任务。另一个用例在只有一项可领时验证只有一个持有人。注入时钟覆盖默认 30 分钟租约的回收、系统笔记、快照和文档接手、旧租约拒写。 |
| 审核、优先返工与回写 | 验证交接状态和笔记同读、`claim_next` 重试、review/done 两种依赖阈值、打回后优先分配、审核后只改对应复选框、CRLF 保留以及指纹冲突。 |
| 规则、项目计划与文档 | 验证重复导入保留活跃租约，MCP 下载文档原版本，两个项目分别绑定固定规则版本和最新版。 |
| 权限与记忆 | 验证项目隔离、只读限制、一次性注册、30 天有效期、轮换和撤销、作者标识、最近访问、记忆隔离、版本和基础脱敏。 |
| 浏览器端 | Chrome 连接真实 Go 进程，验证任务状态轮询、时间线、Agent 机器和模型、规划、记忆检索和 Owner 审核，随后执行真实 CLI 回写。 |
| 文件备份 | 在同一机器的两个独立工作目录间传输五类文件，验证冲突时保留原始文件。 |
| SDK 和 stdio | 原生 Rust SDK 连接独立运行的 Hub。独立 stdio 进程在缩短的租约与心跳窗口内连续续租，关闭后自动回收。TypeScript SDK 校验实例凭证隔离、事件游标和错误码。 |
| 桌面端 | Apple Silicon macOS 应用复制到独立安装目录后能启动 Go sidecar，首次创建 SQLite 和 Owner 凭证，进入 Tauri 管理台。重启后项目与凭证保留。DMG 校验通过。本地测试包使用 ad-hoc 签名。 |

## 补充验收（2026-11-30，北京时间）

验收基线为 `ab202fa1`，两台机器使用 SHA-256 一致的构建产物。两轮正式测试从 20:56:48 到 20:58:28，约用 1 分 40 秒。

### 默认配置与缩时计时

`mantis-hub serve -h` 和 `mantis-hub stdio -h` 确认产品默认值为租约 30 分钟、回收扫描 30 秒、自动续租 10 分钟。无时长覆盖的对照进程领到了 30 分钟租约，stdio 首次自动续租在领单后约 10 分钟被观测到。该对照在首轮续租后停止。

正式计时用真实 Hub 和 stdio 进程，把上述三个间隔按 1:120 缩短为 15 秒、250 毫秒和 5 秒。下表记录实测值及其对应的默认时长。完整默认时长的 31 分钟与 2 小时长跑未执行。

| 场景 | 实测 | 结果 |
| --- | --- | --- |
| 直连 Agent 停止续租 | 领单后 15.157 秒回收，对应约 30 分 19 秒 | 在 15.5 秒上限内回到 `todo`，写入系统说明和回收事件 |
| 活跃 stdio 持续续租 | 60.404 秒内观测到 12 次自动续租，覆盖默认 2 小时的续租周期 | 全程为同一认领人、同一次认领。客户端只做只读查询 |
| stdio 断开后释放 | 最终租约到期后 174 毫秒回收 | 回到 `todo`，写入系统说明和回收事件 |

### 两台真实机器协作

两台独立的 Apple Silicon Mac 各运行一个 MCP 客户端，连接同一个 TLS Hub。远端通过 SSH 回连到 Hub。此轮测试用独立项目和 Git 测试工作区，Hub 租约为 20 秒，扫描间隔为 1 秒。

| 场景 | 实测结果 |
| --- | --- |
| 并发领单 | 主机 A 领取 `1.1`，主机 B 领取 `2.1`，两项任务及认领身份不同 |
| 掉线接力 | A 保存快照并上传两版文档后断开，B 在约 20.8 秒后接手 `1.1`，能读到快照、回收说明和指定历史文档版本。A 的旧租约返回 HTTP 409 `LEASE_LOST` |
| 审核与回写 | B 提交审核，Owner 批准后执行同步。源工作区 `tasks.md` 只将 `1.1` 从 `[ ]` 改为 `[x]` |
| 跨机恢复 | B 用 A 的备份标识恢复测试用 `AGENTS.md`，恢复文件 SHA-256 与 A 端原件一致 |

[开发步骤和 CLI](../../mantis/README.md) · [OpenSpec 验收任务](../../openspec/changes/bootstrap-hub-task-lifecycle/tasks.md)

## 第二阶段最小闭环（2026-11-30，北京时间）

验收在隔离环境运行，使用独立的 Mantis Hub 进程、LoopForge HTTP API、工作流引擎及真实 Runner 守护进程。Runner 使用其原生沙箱执行确定性终端脚本。

| 场景 | 验收结果 |
| --- | --- |
| Hub 派发 | 一项导入的 OpenSpec 任务被认领一次，LoopForge 收到原任务 ID、标题、尝试次数及请求标识，并仅创建一个运行。 |
| Runner 执行 | 项目配置的 Runner 领取并完成一个 `terminal` 执行任务，返回脚本标准输出 `mantis-actual-terminal-runner-output`。 |
| 回传及审核 | 原 Hub 任务保留原 ID，收到含运行 ID、Runner ID 和标准输出的笔记，并进入 `review`。待审核时源 `tasks.md` 复选框仍为未勾选。 |
| 幂等与隔离 | 重放相同请求得到同一运行回执。失去租约的旧运行无法更新新认领。失败运行保存原因并进入 `blocked`。 |
| 升级 | 显式升级保留既有 Hub 项目，重复初始化安全通过。 |

重现命令见 [Runner 派发与验收说明](runner-dispatch.md)。

本次修正了 LoopForge 网络隔离 Docker 门禁调用的缺失参数，使平台可编译。已有测试 `TestWorkflowAgentNodeDispatchesToRunner` 因等待工作目录清理超时而失败，在仅补齐该编译参数的 `41a4ca68` 隔离基线上也复现。完整 runtime 套件在本机另有沙箱与 Git 工作区测试失败，对应测试同样在隔离基线复现。第二阶段闭环连续通过三轮，受影响的 Docker 门禁、限额相关测试，以及 LoopForge Go 全量构建和 Mantis Go 竞态测试通过。


## MVP 首批复验（2026-11-30，北京时间）

[基线、原案场景矩阵和本轮证据](../../openspec/changes/complete-mantis-go-mvp/baseline.md)

- stdio 修复旧交接重放覆盖新租约。默认时钟模拟覆盖 2 小时和空闲截止，真实缩时子进程记录了连续 12 次续租及退出后回收。
- 审核绑定提交版本与独立 Owner。复验实际 REST、MCP、Go CLI 及 MUI，旧轮次不能变更当前任务，重复审核返回原回执。
- SQLite 从版本 3 升至 4。真实子进程备份和隔离恢复保留审批、凭证、样例运行关联及证据文件哈希。


### 回写冲突与派发绑定

- 独立 Hub、CLI 和 Chrome 复验批准与回写分离。源文件不匹配时保留已批准状态和原始 CRLF 内容。跳过第一次确认后重试得到已同步，通过事件游标核对一次同步事件。
- 在 Hub SQL 版本 6，真实 Runner 用例先以同一平台凭证对不存在的显式执行目标验证 HTTP 403，再由仅持有 Hub Agent 凭证的客户端发起获准任务。运行使用绑定的 Runner 并回传证明，重复 Hub 请求复用原关联。

### 执行平台去重与 Hub 恢复（2026-12-01，北京时间）

- 平台回归先复现同键并发创建两个运行。修复后，两个独立引擎实例共用隔离 SQLite，并发提交只生成一个 Worker 可见运行。相同请求在 Runner 离线后仍返回原 ID，同键异参返回 HTTP 409，跨项目读取被拒，普通旧客户端可以继续创建独立运行。
- Hub 重启覆盖提交前中断、已提交但响应遗失、已收到响应但尚未关联、关联后首次轮询中断。真实进程和 Runner 验收借助本地代理在平台提交后返回 HTTP 502。Hub 重启后按原键查询到同一个运行，只有一次创建请求和一次终端执行，输出进入原任务的审核记录。
- 真 Runner 证据键为 `d1_b6ad719a35a2e2e3ab30abba9ff24174d46dabefe5c22e0f76b8efbf10aed072`，运行 ID 为 `run-1796054808960657000`，Hub 任务 ID 为 `t_10e9c90a584f71c03cbe58d60e184cf3ce616a5a43dfbe212de4e78b9bb4e869`。两条真实 Runner 用例通过 Go race 检测。
- 用旧版二进制创建 SQL 版本 6，再用新版二进制升级。审计记录第 7 版及脚本 SHA-256，新增索引存在，SQLite 完整性检查为 `ok`。注入时钟确认未决外部运行不能经由普通租约超期被重新领走。
- 定向平台与 Runner race、Hub 全量 race、平台构建和 Go vet 通过。宽范围 Runner 和 Runs 测试有 HTTP 用例失败及引擎恢复超时，平台 `errcheck` 仍报告未检查的错误，整套门禁有待复验。生产 MySQL 迁移脚本已提供，真实 MySQL 升级复验仍待执行。

### 取消、失权占用与安全重派（2026-12-01，北京时间）

- 带派发键的运行由 Owner 取消。项目 Agent 请求返回 403。收到平台对取消请求的确认后，Hub 保持任务占用。直到执行图、子运行和 Runner 工作均已结束才记录终态。Runner 租约到期生成的失败状态不能充当停止回执。
- 缺少平台运行时，封存键与创建运行争用同一唯一约束。封存后，重复创建收到 HTTP 410。已有终态的键控运行不能在执行平台原位重启。
- 模拟运行期间撤销凭证，迟到结果写为 `runner_result_stale`，原任务与审核轮次保持当前状态。Owner 用已核验终态释放占用。重派动作再次查询平台，确认后恢复 `todo`，下一次认领增加代次。重复处置和旧代次回执未覆写新认领。
- 用第 7 版二进制创建库，经新版启动迁移到第 8 版。审计记录 `008_dispatch_control.sql` 与 SHA-256 `5791669f752054200f20c45e78d28e606338160a761754e8bf3eaf4103d859ca`，两个新字段存在，SQLite 完整性检查为 `ok`。
- 真实终端 Runner 验收覆盖成功、重复请求、丢失回执后的进程重启、脚本退出码 3 及取消。失败运行 `run-1796055380083331000`，派发键 `d1_ed6707905eeb1f0adee2778734fcf24e536e8fc5486e2df24e111245a466789d`，任务 `t_6937e424f296c4c2e67b2a2104bd9376fb498b2b5c7787c27b78eb8d17a42366`，保留失败输出并进入 blocked。
- 取消运行 `run-1796055381315872000`，派发键 `d1_0e0ea73ee43ce22c488d633ea26a9123651b30c74dd0446ff6facbef359b6583`，任务 `t_28dcb56b2fa4462e5d6b2a96e9499fbce9644f79eacefaf45ef560bbcd80ce92`。Runner 返回任务状态 `canceled`，Hub 证据为 `proof (cancelled)`，原任务进入 blocked。

### 项目自动派发（2026-12-01，北京时间）

- 默认关闭。确认 Agent 写凭证启用请求返回 403，Owner 选择本项目有效写 Agent 和绑定版本才可启用。SQLite 事务拒绝停用前取得的旧候选。两个独立扫描并发预留时只有一个在途派发。
- 真实执行平台、Runner 与独立 Hub 子进程复验。平台 Runner 列表暂缺时，任务保持 todo、尝试次数为零。恢复 Runner 后代理丢弃已提交的回执。停用项目并重启 Hub，原任务通过按键查询完成并进入审核，第二任务保持 todo。实际只发出一次平台创建请求、产生一次 Runner 终端执行。
- 证据键 `d1_22d0c3ee9c8d53b08bc1d80d960229c8a72b9afca6a68b50f85d43a74302f615`，运行 `run-1796056060614227000`，任务 `t_1203cdb6538169fce0dfa0c36c037297d94650bc086e8c90d8ce6b4384ee0530`，输出 `mantis-actual-terminal-runner-output`。新版独立 Hub 从 SQL 8 升至 9，审计记录脚本 `009_auto_dispatch.sql` 及 SHA-256 `1847cbbc640df13d5ecf2168b4897f2c2e23f8cd5bdaa8b6e21b784cb7a868e5`，SQLite 完整性为 `ok`。

### MUI 任务派发面板（2026-12-01，北京时间）

- Chrome 加载 Go Hub 提供的正式 Web 构建。在两个待领任务中，写 Agent 选择第二项，第一项保持 todo、尝试次数为零。
- 执行平台使用可控 HTTP 测试夹具制造回执丢失。写 Agent 重开浏览器页面后继续对账，显示同一 run ID、工作流、Runner 及受权运行深链，平台收到一次创建请求。
- 本项目只读凭证可以查看运行摘要，页面隐藏派发与取消按钮。跨项目读取返回 403。Owner 请求取消后页面显示正在取消，收到终态后原任务进入 blocked 并显示执行证据。
- MUI TypeScript 检查与 Vite 构建、TypeScript SDK 测试、Hub 全量 Go race 与 Go vet 均通过。真实 Runner 验收在独立 Go 测试中执行。Tauri 新装和远程团队入口按第 4.6、4.7 另行签收。

### 统一导航、计划与断线恢复（2026-12-01，北京时间）

- Chrome 从任务看板切至 `#/execution`，显示项目运行、当时的上游署名和原有 `/#/runs/{id}` 深链。验证从执行记录返回同一 Hub 任务，浏览器返回和刷新后进入同一视图。项目覆盖使用 Hub 与可控平台响应，尚未作为远程团队环境验收。
- 只读 Agent 凭证撤销后，原浏览器轮询回报授权失败并清除已显示运行与任务详情。直接查询项目运行返回 HTTP 401，跨项目查询返回 HTTP 403。
- Chrome 计划筛选显示目标和依赖门槛。实际 Agent 领单后，项目列表和详情显示执行状态、当前认领、租约、快照摘要、分支、提交和产物路径。浏览器断网时保留最近成功读取的内容并显示同步中断，Hub 继续处理交接和审批。重连后验证等待回写再转已同步，CRLF 只更新审批对应复选框。刷新后看板和详情仍一致显示依赖已满足。

### 安装包与独立服务发布复验（2026-12-01，北京时间）

- `make mantis-package` 产出的 macOS ARM64 归档解压到隔离位置。服务 `--version` 输出 `Mantis Hub 0.1.0`。README、Web 静态入口及许可清单均存在，GPLv3、MIT 与上游声明逐字节对照通过。归档 SHA-256 为 `bac30b914520c846b083382549fb9391f8dd6db1739c2e202d9368f39db4b415`。
- `make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'` 打出 ad hoc 签名的 `Mantis.app`。复制到新目录后用 `codesign --verify --deep --strict` 核对，应用与 Hub 版本为 0.1.0。原生 WebView 成功通过 IPC 连接本机 sidecar，同机 Chrome 使用打包资源登录，新库版本为 9。向应用发出正常退出命令，Hub 不再监听。重启后项目和 Owner 凭证一致。
- 用独立归档中的 Hub 与真实 Runner 复跑五项验收，均通过 Go race。最新自动派发执行记录 `run-1796057039548434000` 进入原任务 `t_c6eac24b888d80dd52d06dd81debe6b16567c2bef6dbd62110c4a9d45d0c8ed3` 的审核。缺少 Runner 时未领任务。默认策略关闭。独立 Hub 的撤销与旧回执回归通过。
- 同一桌面应用打开 SQL 8 既有库并自动升至 9，前八条迁移记录逐项一致，第 9 条记为 `applied`。对运行中库执行 SQLite `.backup`，新目录副本的完整性为 `ok`。用打包应用启动恢复目录，核对原审核任务 `t_f02e220fe1d38efcf2a152d80491a106f199d920b8f949b98f3ffd98ccb9ec0d`、审核轮次、证据与既有 Agent 凭证。退出后 Hub 停止监听。
- 桌面 ZIP 的 SHA-256 为 `f8ff1959ecf9cc92de5ef90771b8ec294b3a4562ebd405199b09e969dac22925`。实际再次解压验证了签名和 sidecar 版本。

### Hub 规则、文档、记忆与凭证（2026-12-01，北京时间）

- Chrome 使用独立 Go Hub 与本次 Web 构建，核对项目仍加载已绑定的 v1 规则，切换到 Claude Code 时显示 `CLAUDE.md`。文档默认加载最新版本，切换到 v1 可预览并下载原字节。项目记忆可以查看历史版本。
- Chrome 用 Owner 签发、轮换和撤销 Agent 凭证。关闭对话框即清除一次性 Token。轮换前的 Token 和撤销后的 Token 均由 API 返回 401。只读 Agent 能查看本项目记录，跨项目读规则和文档返回 403。浏览器收到撤权后清除已展示的规则。规则发布及备份恢复沿用 CLI。
- TypeScript SDK 测试、Web 类型检查和生产构建、Hub Go race 和 vet 均通过。Tauri 原生代理允许对单一 Agent 凭证路径发起撤销，Rust 格式、编译、测试命令和 Clippy 通过。此节 Chrome 验收使用本次 Web 构建，前文的桌面 ZIP 属于先前的打包快照。

### 执行平台 MySQL 升级（2026-12-01，北京时间）

- 在只绑定回环地址、使用独立数据目录的 MySQL Community Server 8.4.11 中建立迁移前结构并插入历史运行 `run-before-050`。两次应用 `050_mantis_run_dispatch_keys.sql` 后，以新版仓储启动并读取历史运行，状态、工作流和输入与升级前一致。历史运行保持没有派发键。
- 新派发保存 `run-after-050`。同键、同摘要的重放返回原运行，数据库没有第二条运行。按项目及派发键查询成功。`TestMySQLMantisDispatchMigrationPreservesExistingRun` 在 Go race 下通过。
- 发布顺序写入执行平台部署说明。先备份并迁移执行 MySQL，再升级并核对平台 API，最后升级 Hub 并放开派发。Hub SQLite 的启动审计独立记录在前面的安装验收中。

### HTTPS 团队入口与执行深链（2026-12-01，北京时间）

- 在隔离环境运行真实 Hub（HTTPS 与本地测试证书）、执行平台 Go HTTP 处理器和真实终端 Runner。Chrome 打开 Hub 任务 `t_49cfd3d4964356faae3594a0d233742041c4b7887d1e1cd49d52ea94ebb212b6`，打开执行深链，平台页面直接查询并渲染对应项目的 `run-1796057967718836000`。运行完成后原任务进入审核。平台产物下载返回实际 Runner 输出。
- 外项目凭证读取任务、派发和运行列表返回 403。撤销 Hub 凭证后，三项读取返回 401，已有页面清除任务与证据，刷新后原凭证仍被拒绝。移除执行平台项目成员后，重新加载运行页和下载产物均返回 403。Owner 仍可从 Hub 读取原任务和派发记录。
- 浏览器首次执行发现旧工作流目录将无连线的单节点工作流返回为 `edges: null`，导致旧页面启动失败。兼容旧持久数据后，Go 仓储回归、Chrome 深链及撤权复验通过。本节是同机隔离的团队入口验收，双机签收单列在 7.1。

### 规则与记忆恢复补验（2026-12-01，北京时间）

- `TestProjectRulesMemoryAndCredentials` 在 Go race 下验证固定及跟随版本的规则、MCP 下发、同项目及私有记忆权限、历史版本和结构化内容脱敏。
- 本机两个隔离目录使用真实 Hub 和 CLI。已有 `AGENTS.md` 保留不变，备份内容写入 `AGENTS.md.mantis-restore`，重复恢复不会覆盖两份文件。Hub 日志不含测试凭证或密码。第二台机器的 SSH 连接在建立会话前关闭，本轮未签收跨机恢复和双机接力。

### TypeScript 与 Rust SDK 协议（2026-12-01，北京时间）

- 两套 SDK 连接同一隔离 Go Hub、执行平台和真实终端 Runner。按事件游标续查没有重复事件，外项目凭证访问返回 403 `FORBIDDEN`，临时库中已过期的真实凭证返回 401 `UNAUTHORIZED`。两套 SDK 均保留执行查询的 404 `dispatch_not_found`，可以读取相同的外部运行状态和下载 Runner 实际输出。
- Rust SDK 在网关丢弃第一次已提交回执后，用原项目和派发键找到 `run-1796058526933019000`。重复同一请求仍返回该运行。Runner 完成后查询到 `succeeded` 和已结算状态，平台只新增一条运行。原 Hub 派发 `run-1796058524859786000` 仍关联原审核任务。
- `MANTIS_SDK_CONTRACT=1` 启用上述验收，执行入口和环境配置见开发指南。Go race 下通过，TypeScript 4 项及 Rust 6 项单元测试和 1 项真实 HTTP 验收通过。此记录签收 SDK 合同，ZYMI 服务端持久关联、候选修订联调和正式测试审批仍在第 6 组各自验收。

### ZYMI HTTP 派发、取证和重启对账（2026-12-01，北京时间）

- ZYMI 服务端在独立工作树 `codex/mantis-zymi-integration` 实现按组织、项目绑定执行目标及服务端凭证，提交为 `70ba3a1`。用既有 Web 测试运行 `d2baa2d4-3e9e-4229-b9f8-82df55514430` 作为试点任务。临时 PostgreSQL 16.15 在启动时登记迁移 004。已批准候选变更时拒绝首次派发，已冻结的派发可继续按原版本对账。
- 实际运行 ZYMI Rust 服务、Go 执行平台和终端 Runner。Console 会话由本地夹具提供。网关在平台提交后延迟首次响应，ZYMI 客户端超时并返回 202。重启 ZYMI 后按持久键找回 `run-1796059012402819000`，写入原任务。相同请求重放后仍只有一次平台创建。工作流状态显示 `succeeded`，ZYMI 测试运行仍为 `queued`。
- 实际下载 Runner 产物，原文包含固定执行标记。撤除项目显式成员权限后，同一路径返回 403。浏览项目概览的组织成员不能读运行，其他项目的测试任务不能从试点项目读取。ZYMI Rust 测试与 Clippy、Go race 联调通过。此处签收 6.1 和 6.2。Hub 任务关联、真实 ZYMI Runner 判定和正式审批按后续任务验收。
- SDK 与 ZYMI 试点同时启用再次通过同一套 Go race 测试。PostgreSQL 对应行的试点任务 `423a7b99-c76d-4aae-8cde-826d6a460601` 关联 `run-1796059075115889000`，迁移账本为 1、2、4。

### ZYMI 与 Hub 任务接力（2026-12-01，北京时间）

- 在真实 ZYMI Rust 服务、隔离 PostgreSQL 和真实 Go Hub 中，将本地试点任务 `94158466-b701-427d-b494-850005d2bfe8` 关联到 `t_2b68ae68749d57f0c31eab6e5b16fb6b1bcd6a908b5cb45fd237d4aee7d9aacb`。迁移 005 记录关联。服务重启后按原任务查到同一 Hub 任务。重复关联返回原记录，只读成员无法新建关联，外项目 Hub 任务返回 404。
- 两个测试 Agent 使用独立凭证访问同一个 Hub。第一 Agent 提交快照并交接，第二 Agent 领到同一任务的第 2 代租约并读取快照。第一 Agent 用旧租约回写快照时收到 HTTP 409 `LEASE_LOST`。第二 Agent 提交审核后，ZYMI 显示 `review` 与第 2 代。撤除 ZYMI 项目成员后，关联路径返回 403。Go race 联调（包含 SDK）及 ZYMI Rust 测试和 Clippy 通过。此项测试使用显式交接，第二台机器掉线接力另行签收。

### ZYMI 真实服务联调状态（2026-12-01，北京时间）

- 本机启动隔离 PostgreSQL、ZYMI Rust 服务、真实 Go Hub 和两侧 Runner。Console 用户身份通过测试会话提供。只为一个授权项目启用 HTTP 绑定，服务端持有执行与 Hub 专属凭证。可用范围包括任务关联与接力、超时对账、状态读取、产物下载和项目负责人审批。
- 试点任务 `fe5df424-e713-4097-9548-151e0fd68015` 关联 Mantis 运行 `run-1796059516336290000`。固定 Git 候选 `63e0aa609336de5eed5738d6ff725d9d2e3d3b33` 的制品 SHA-256 为 `f129bc459a013d8ff3dc4ae3a32281860a7ca84abcaff5ea452d2e917aeddbba`。真实 ZYMI Runner 使用 Chromium `158.0.8127.38` 得到 `failed`，同时保留 Mantis 的 `succeeded`。从原任务下载报告、截图和 trace 并校验完整字节与登记摘要。报告 SHA-256 为 `5b922bcc1b77a3268c8f8874ca66a1c0c6aa5902a14b784ee452742867fa22ae`。
- QA 不能提交验收决定。审批前状态为 `pending`，负责人尝试批准失败测试返回 409，可人工驳回。迁移 006 持久记录 `rejected`、审核人员、失败结论和固定候选。相同决定重放只保留一份记录。此节记录隔离环境的联调范围，正式 Console 身份和目标环境上线仍待独立验证。
- 浏览器复验使用实际 ZYMI 运行详情组件，借助隔离 Vite 入口连接本轮真实服务。打开任务 `d69c5887-8125-4c62-922f-15d0449b786f`，确认 Mantis 工作流 `run-1796059869598481000` 显示成功，ZYMI 正式测试显示失败，验收审批显示待审批。负责人填写说明后，批准按钮保持禁用，提交驳回返回 201，页面显示已驳回。固定提交为 `1282d1939cf998653c95a522c20e3f990d8f5208`，报告 SHA-256 为 `852fc76337a7e2b5325d8512a456e0a758e171642c52d289aee94c5e58e9e2e6`。同一次 Go race 联调复跑 SDK、Hub 接力和实际 Chromium 验收，全程约 26 秒。

### Go MVP 当前构建打包和发布验收

2026-12-01（北京时间）。使用当前 MVP 工作树重新打包。独立 Hub、Tauri 应用和两套 SDK 的版本为 **0.1.0**。Hub SQLite 启动审计目标为 **9**，执行平台单独应用 MySQL **050**。ZYMI 试点包含自己的 PostgreSQL **006**。

| macOS Apple Silicon 交付文件 | SHA-256 |
| --- | --- |
| `Mantis Hub 0.1.0 macOS arm64.tar.gz` | `91adfc2ac8e0c895bd51a428e9bd9f0cd4dd86b48a4c125bed50f1365cd4bac8` |
| `Mantis 0.1.0 macOS arm64 本地验收.zip` | `12d185e191d8aafee83c2a4bd0b6561cfe4db865ed354dea06603a9347400139` |
| `Mantis 0.1.0 macOS arm64 本地验收.dmg` | `919899e0815ff33f4c1d08d8cfdd9121d9c483d1e89216e1e230e3f2bbf36ab0` |

- 从实际 tar、ZIP、DMG 验证启动和 Chrome 登录、应用签名、Go sidecar、许可证原文、退出释放端口和重启后的数据。DMG 校验通过。由 DMG 安装的应用将已有审核任务 `t_d8d4591a4dad829e4eccb50ea39ac8a4b67b6420074e18a8bd649d7abcb6a1cd` 的 SQL 8 数据库升级至 9，并从一致性备份恢复任务、审核与 Agent。桌面包为 Debug、ad hoc 签名构建。
- 从服务归档提取实际 Hub 再跑五项真实 Runner 验收。任务成功进入审核，失败和取消保留原任务，丢失回执与自动派发进程重启可对账。TypeScript 与 Rust 的真实 HTTP 合同在同一次 Go race 验收通过。Chrome 从同一归档加载 Web，验证固定规则、文档版本、记忆历史、凭证签发与撤权。
- 归档 CLI 的帮助输出确认默认租约 30 分钟、回收扫描 30 秒、stdio 心跳 10 分钟。用真实 Hub 和 stdio 进程按 1:120 缩时，配置为 15 秒、250 毫秒、5 秒。停止续租的任务在 15.147 秒后回到 `todo` 并写入系统记录，对应默认配置约 30 分 18 秒。活跃任务在 60.058 秒内观察到 12 次自动续租，认领人和代次保持一致，覆盖默认 2 小时的续租周期。实测为缩时窗口。
- 同机两个独立 stdio Agent 进程用同一归档并发领取不同任务。第一进程写入快照后退出，第二进程接手原任务，旧租约的心跳返回 HTTP 409。第二进程提交审核，Owner 批准后实际 CLI 只勾选源 `tasks.md` 的 `1.1`。
- 通过实际 `backup -watch 100ms` 验证五种文件各自从版本 1 更新到 2，重复扫描不增加版本，非支持文件未入库。恢复到另一本机目录，五个文件的 SHA-256 均匹配原件。`AGENTS.md` 本地冲突保留原件并生成 `.mantis-restore` 副本。检查了 Hub 和 watcher 日志及记忆正文的测试凭证脱敏。复验保留了两项 Go race 回归，分别覆盖第 5 次租约到期转为 `blocked` 并停止重新发任务，以及现有 MCP 客户端在凭证撤销后无法继续读取规则。
- 按 [16 项场景追溯表](../../openspec/changes/complete-mantis-go-mvp/baseline.md#us-01-至-us-16-追溯) 核对证据。打包阶段第二台机器的 SSH 在登录前关闭连接，直绑本地网卡也在建立会话前超时。恢复连接后的本次双机签收单列于下。更早期的双机记录对应构建 `ab202fa1`。

### 双机验收入口彩排（2026-12-01，北京时间）

- 新增 [双机验收入口](../../e2e/mantis/hub-collaboration.mjs)。用当前归档中的 `Mantis Hub 0.1.0` 运行。二进制 SHA-256 为 `759a457a03d18c9a31a65e4fa21c6ddf3bf5d5dc724788f87542fd1e2f7f193c`。脚本通过 SSH 检查机器身份、上传并校验同一构建，再启动远端 MCP 进程。
- 本机双进程用 20 秒租约、1 秒回收和 5 秒心跳通过彩排。赢家停止后约 20.14 秒接手，任务从第 1 代进入第 2 代。旧快照写入返回 `409 LEASE_LOST`。Owner 批准第 2 代提交，Git diff 只将 `1.1` 改为已勾选。两 Agent 读到同一固定规则和两版项目记忆，五类文件的恢复哈希均一致，冲突副本和原件均保留。
- 同机独立 SSH 服务通过文件上传、反向回环转发、远程命令和撤除转发测试。正式入口拒绝把本机 SSH 当作第二台机器。隔离测试用例在同机 SSH 链路验证完整流程时接手耗时约 20.19 秒。两次结果均记录为同机彩排。

### Go MVP 两台真实机器发布签收

2026-12-01 11:08（北京时间），两台独立 Apple Silicon Mac 通过 SSH 转发使用同一隔离 Hub。脚本确认机器身份不同。两端执行的 `Mantis Hub 0.1.0` 二进制 SHA-256 一致，为 `759a457a03d18c9a31a65e4fa21c6ddf3bf5d5dc724788f87542fd1e2f7f193c`。租约 20 秒，扫描 1 秒，stdio 心跳 5 秒。双机用例从启动到报告生成约 26 秒。

- `host-a` 与 `host-b` 同时领取 `1.1`、`2.1`，各有独立 Agent 身份，依赖 `1.1` 的 `1.2` 在审核前保持不可领。`host-a` 保存 `1.1` 的快照和两版文档后退出。`host-b` 在 **20.071 秒**后接手任务 `t_297d31d1e3770a72045e1bac11c02a29eea8c1ca20f629341b31a289f4d71d04`，原并行任务的租约仍有效。接手能读取快照、系统回收说明和两版文档，旧 Agent 的快照写入返回 `409 LEASE_LOST`。
- `host-b` 提交第 2 代审核，Owner 按该版本批准。工作区的 CLI 回写成功，Git diff 只勾选一项。

```diff
-- [ ] 1.1 Prepare
+- [x] 1.1 Prepare
```

- 两个真实 Agent 经 MCP 读取同一份固定为 v1 的规则。第一台写入的两版项目记忆可在第二台依授权查询。定时备份生成两版，重复扫描保持两版。第二台恢复五种文件并比较 SHA-256，原有 `AGENTS.md` 与 `.mantis-restore` 均保留。测试凭证与密码未进入 Hub、Agent 或备份进程日志。

| 恢复文件 | 两机完整字节一致的 SHA-256 |
| --- | --- |
| `AGENTS.md.mantis-restore` | `6c70126dbd23ec3cfd17de28bee630d0817ebffb1a62e9c9427324be304598d8` |
| `CLAUDE.md` | `785496592b9f7a1294cfb84e5694e5b3f7157f3df2c65ed5bcacdc97ad9bb6c5` |
| `CLAUDE.local.md` | `f75f8cf12734be2490fcdb674618c8dad00c35710ea85a3b982cff717d4c08b5` |
| Claude 自动记忆 `MEMORY.md` | `fb4e86a006de9e4ac9f159efc207987ec1e06e1df9eefe4bea97bdec6cdb468a` |
| Cursor 规则 `check.mdc` | `4eb54015862f6f49c15aa005c936157fb4a25525972cc6bb805214e03644d049` |

### Go MVP 最终验收索引

| 签收范围 | 实际复验与证据 |
| --- | --- |
| US-01 至 US-16 | [场景追溯表](../../openspec/changes/complete-mantis-go-mvp/baseline.md#us-01-至-us-16-追溯)、Hub 全模块 Go race 与两台真实机器的发布验收 |
| 派发和故障对账 | 按派发键的 HTTP 权限、去重、旧客户端和终态保护 Go race 用例通过。打包 Hub 和真实 Runner 的五项成功、失败、取消、丢失回执和重启复验通过 |
| SDK 和外部集成 | TypeScript 和 Rust SDK 的实际 HTTP 合同通过。Rust 单元、格式和 Clippy 校验通过。ZYMI 正式测试取证与审批记录见其独立试点章节 |
| 数据库 | macOS 安装包复验 SQLite 8 升至 9、审计校验、备份完整性和恢复。隔离 MySQL 8.4.11 再次通过迁移 050、读取旧运行和新派发防重 |
| 权限及关键页面 | Chrome 使用独立归档再次通过看板、依赖、快照、断线同步、回写和刷新，以及规则、文档、记忆、凭证及越权行为。团队 HTTPS 深链验收单列 |
| 交付边界 | 两个 Go 模块均通过构建。OpenSpec MVP 和独立 MUI 变更严格校验。桌面 DMG 为 macOS ARM64 本地验收包。完整执行平台界面迁移按独立 OpenSpec 推进 |

在 macOS 上额外尝试全仓 Go 测试时，既有 LoopForge 部署 PID 检查、Git 路径规范化和 Docker 相关浏览器用例出现失败或超时。相同测试在发布前基线 `b903451f` 复现。通知套接字测试使用短临时路径后通过。一个执行器用例在基线与当前版本分别单独运行，均约 60 秒通过。上述额外测试与 Mantis Go MVP 专项验收独立记录。

## 执行平台 MUI 主路径验收

2026-12-01 11:51（北京时间）。在隔离项目 `mui-proof` 中用 Chrome、实际 Go HTTP 服务、工作流引擎和原生 Terminal Runner `runner-aJfnpKjQCMHpWvZ6` 运行浏览器验收。Go race 用例耗时 **24.27 秒**。

| 范围 | 实测结果 |
| --- | --- |
| 公用导航及身份 | 从旧版项目入口打开 MUI，按项目检索和切换。验证负责人、成员、平台管理员、只读用户及过期会话。运行深链能回到相同运行，刷新和浏览器返回保持路由。 |
| 项目、需求与运行 | 通过界面修改项目、成员和需求，再指定 LOOP 与 Runner 发起。隔离项目的运行数与预期一致。同一次运行切换旧版查看后可返回新版。 |
| 日志、产物与会话撤权 | 浏览器主动中断一次流连接，从日志序号 `9` 重连。界面无重复记录。下载文本日志和真实产物，撤销项目成员后页面清除运行数据，产物请求返回 HTTP 403。 |
| 人工审批 | 只读账号尝试批准返回 HTTP 403。负责人打回 `run-1796097086827208000`，生成证据节点在同一运行进入第 2 次尝试。负责人用键盘批准，后续节点完成。Hub 审核使用自身独立入口。 |
| 失败及运行控制 | 故意失败的 `run-1796097094829681000` 在原运行中重试到第 2 次。长任务 `run-1796097098515462000` 经界面实际暂停、恢复及取消。 |
| 构建与回退 | Hub 和执行入口分别构建。Go 探针通过入口、资源缓存和关闭路由测试。原生 Runner 案例和 Hub 派发案例通过 race 检查，后者同时通过 TypeScript 与 Rust 的 HTTP 契约。 |

产物证据路径为 `/api/runs/run-1796097086827208000/artifacts/artifact-1796097088410235000-1`。本轮签收前两组共 11 项。工作流编辑器和聊天的后续验收记录见下文，运维管理和整体默认入口切换按 [MUI 路线图](execution-ui-migration.md) 推进。

## 外观与品牌验收

- 独立 Hub 与 MUI 执行平台显示 Mantis 字标，默认使用绿色皮肤。Chrome 核对旧版项目页、登录页、聊天首页标题与图标，并读取带 Mantis 标题的下载日志。
- 浏览器分别选浅色海蓝与深色暮紫。键盘可进入外观并选择皮肤。同源两个标签同步，切换系统外观即时应用，刷新保留设置，损坏记录回退到 Mantis 绿。Chrome 在 390px 宽度检查中文设置和运行详情。独立 Hub 登录成功，换肤后确认实际页面背景和浏览器主题色。
- 四套预设共八套深浅调色盘，按钮文字、主色、正文及次级文字的实测最小对比度为 5.17:1。皮肤偏好保存在浏览器或桌面 WebView。
- 真正的 MySQL 8.4.11 对旧目录数据重复执行两次迁移 051。体验项目、四个内置模板的所有者和演示报告完成改名，用户自建项目名称保留。Hub SQLite 启动审计仍为 9。
- Mantis 的 macOS Debug 应用成功构建，ad hoc 签名校验通过。安装脚本源码构建和目录升级的两项专项测试通过。额外安装脚本全量测试在本机遇到 Linux Compose 插件路径及 sudo 用例问题，对照发布前基线复现了同类失败。

## LOOP 设计器与聊天工作台验收

2026-12-01 12:10（北京时间）。Chrome 通过真实 Go API、隔离 SQLite 和原生 Terminal Runner `runner-Hsw4JsigQ4B5UlOh` 运行。第三批与上一批回归一起执行，Go race 用例耗时 **33.57 秒**。

| 范围 | 实测结果 |
| --- | --- |
| 模板与画布 | 在 MUI 列表筛选内置模板、复制到项目，编辑已有脚本节点。循环连线显示校验并阻止发布。取消改动后原图完整。AI 编排对话可从设计器打开。 |
| 草稿、权限与发布 | 刷新后恢复未保存脚本，再保存、发布。服务端回读脚本与新内容一致，原连线保留。只读用户可看画布，提交改写返回 HTTP 403。 |
| 真实 Runner 与人工审批 | 在设计器内指定 Runner，执行新发布的 r3。首个脚本输出 `mui-designer-evidence` 并到达人工关卡，浏览器用键盘批准，末节点执行完成。 |
| 恢复历史版本 | 选择初次修订并确认恢复。服务器建立 r4 草稿并恢复原脚本，已经完成的运行保留 r3 的快照。 |
| 聊天与共享皮肤 | 在设计器选海蓝，再进聊天核对共享皮肤。发送前的草稿随刷新恢复。等待工具返回时可以排队和删除待发消息，正式会话从原深链重新加载。 |
| 工具流、产物与小屏 | 聊天用隔离的本地 Codex app-server 协议夹具执行确定性命令。浏览器中断一次事件流，随后恢复并读回已持久化的工具记录。会话关联真实 LOOP，验证节点产物预览和下载的内容一致。390px 下产物面板无页面横向溢出。 |

工作流 `loop-d97f255b660b05137337fd23`，运行 `run-1796098240043424000`，产物 `artifact-1796098240636347000-1`。聊天包含真实 HTTP 会话、权限与事件流。模型输出由本地夹具驱动。工作流脚本与门禁使用真实 Runner。

OpenSpec 第 3 组 **6/6** 已签收，累计 **17/27**。运维管理与整体默认入口切换留在第 4、5 组。

## 运维与高级管理验收

2026-12-01 12:30（北京时间）。Chrome 连接真实 Go HTTP 服务与隔离的 SQLite。注册原生 Terminal Runner `runner-_LZ8xluwnwm5w4c_` 并用项目所有者、平台管理员、项目成员和只读账号分别登录。运维、执行主路径、LOOP 与聊天的 Go race 联测耗时 **54.53 秒**。

| 验收范围 | 实测结果 |
| --- | --- |
| Runner | 机器所有者保存并发上限、项目共享和默认机器，生成只显示一次的绑定码。管理员可见平台并发入口。管理员、成员与只读账号提交他人机器并发设置均返回 HTTP 403。 |
| 沙箱与资产 | 在 MUI 新建原生沙箱、Skill 和带认证头的 MCP。Skill 上传后下载校验内容，MCP 公共响应与编辑表单遮蔽认证头。项目成员创建规则，平台管理员配置 Agent 角色并绑定规则、Skill 和 MCP。只读账号能查规则，编辑和创建入口受限，直接提交返回 HTTP 403。 |
| 真实执行与审批 | 工作流固定使用 MUI 新建的沙箱。Go 存储确认实际 Runner 在该沙箱配置下成功完成脚本节点。浏览器核对产物、断线日志游标、审批打回与通过、失败重试、暂停与取消。只读审批直接提交返回 HTTP 403。 |
| 项目凭证与访问控制 | 平台管理员新建凭证。成员回读凭证名和变量名，创建接口返回 HTTP 403。只读账号的凭证读取返回 HTTP 403。成员与只读账号打开平台权限深链时收到拒绝。 |
| 一次性值和平台审计 | 个人令牌仅在签发界面显示一次。列表未返回原令牌，撤销后认证返回 HTTP 401。平台管理员保存并清除对外地址，回读更新人和时间元数据。 |
| 其他管理入口 | 读取个人设置、模型、项目权限、机器人、知识源、协作、集成、调度、进化、观测和用量。回读个人偏好修改，成员创建协作空间，所有者切换调度启停。只读账号能查看空间与调度，界面隐藏相应操作。 |
| 主题与回归 | 默认 Mantis 绿。390px 下切换海蓝深色皮肤并通过下拉导航打开规则，页面没有横向溢出。上一批工作流编辑、发布和聊天事件流回归通过。 |

项目 `mui-proof`，原生沙箱 `asset-4f2387c81c8090a7752a8c3e`，审批运行 `run-1796099413085320000`，日志重连游标 `8、8、8`。后端凭证遮蔽、Runner 所有权、调度授权与 OAuth 回调的定向 race 测试通过。OAuth 回调用隔离夹具验证。

OpenSpec 第 4 组 **4/5** 已签收，迁移累计 **21/27**。第 4.5 项仍待逐项复验兼容操作，并在已配置的第三方 OAuth 与通知通道上完成实联。Runner 的二进制更新和 Docker 沙箱未纳入本次原生执行验收。第四批截图与结构化记录随本地 HTML 交付。

## OpenSpec 4.5 高级操作与第三方通道验收

2026-12-01 13:37（北京时间）。验收使用 Chrome、真实 Go HTTP 服务、隔离 SQLite 与本机原生 Runner。第三方回执取自真实 GitHub 与钉钉测试账号。

| 范围 | 实测结果 |
| --- | --- |
| CLI 升级 | 兼容页面向独立 Runner 发起升级返回 HTTP 202。完成 Pi CLI 1.5.0 → 1.7.0、Codex CLI 0.169.0 → 0.172.0，回读安装后的版本。平台管理员、项目成员和只读账号查看或操作他人的 Runner 升级均返回 403。 |
| MCP 市场 | 三类角色可以浏览。成员从兼容页面安装 GitHub MCP 返回 201，重复安装返回 409，只读安装和删除返回 403。 |
| SkillHub 市场 | 用真实市场安装公文排版技能 1.3.0，下载技能文件校验，再更新至 1.4.0。更新保留原技能 ID 和安装时间。服务端安装及更新已补齐项目写权限。成员可以安装，管理员可以更新，只读写请求均返回 403。 |
| 进化策略 | 成员调整项目私有资产到 L1，管理员调整到 L2，并通过浏览器兼容入口保存。只读可查看，修改返回 403。共享资产拒绝 L2，实例未启用自动进化时拒绝 L3。回读更新者和时间。 |
| 通知权限 | 管理员可编辑和选择目标会话。普通成员可以创建自己的机器人，但管理他人机器人的目标会话返回 403。只读账号的新建和目标会话读取返回 403。MUI 的目标会话按钮遵循同一权限。 |
| GitHub OAuth | 真实设备流程返回 200。隔离账号的同一授权流程无法被其他账号轮询。测试账号确认后，Mantis 真实交换令牌，并回读 GitHub HTTPS 凭据元数据，响应遮蔽令牌。 |
| 钉钉 Stream 与主动试发 | 13:35:15 在模型列表为空时保存接收设置，Stream 实际连接成功。13:35:40 进入浏览器绑定流程，13:35:51 收到绑定确认回调，企业已确认。13:36:10 验证接收人并记录 1 条已发送通知，测试接收人确认收到。 |

改动经 SkillHub、通知、OAuth、Runner 升级、市场和进化策略的定向 Go race 回归及浏览器验收。OpenSpec 第 4 组 **5/5** 项签收，迁移累计 **22/27**。默认入口切换与旧页面退役在第 5 组。macOS 全量验证中的 4 个 CLI 安装与卸载进程识别测试在本次改动前的基线上同样失败。

## 默认入口分批切换预验收

2026-12-01 13:52 至 13:54（北京时间）。使用 Chrome、真实 Go HTTP 服务、本机原生 Runner 和隔离项目。路由契约测试覆盖已映射的列表、对象、别名、登录回调和显式旧版链接。

- 将运行书签切换到 MUI。浏览器前进、返回及刷新后保持项目和运行 ID。只读用户可查看运行，但不能批准。管理员专属的旧书签映射到 MUI 后仍拒绝只读用户。
- 按 `core`、`core,workbench,admin` 启用，实际打开运行、LOOP 设计和 Runner 管理书签。项目仓库高级子路径仍由兼容页面处理。
- 同一条真实 Runner 运行在人工关卡等待期间切回旧版，再刷新并重新启用 MUI。项目的 2 条运行记录保持原样，运行状态、节点和执行上下文保持一致。随后通过 MUI 打回、批准并完成该运行。
- 在 Docker 命令可见的同一台机器上，原生 Runner 的重试曾阻塞 60 秒。修复后，平台用冻结的沙箱配置识别原生运行并跳过 Docker 容器清理。浏览器发起重试返回 HTTP 200，耗时约 51 毫秒，节点进入第 2 次尝试。
- 配置读取和书签解析的 Go race 测试通过。执行平台和 Hub 的 TypeScript 检查与生产构建通过。

OpenSpec 5.1 签收，迁移累计 **23/27**。以上回退演练发生在隔离实例。Tauri 团队连接、默认入口发布、旧页面资产退役及最终发布签收由第 5 组后续任务记录。

## 默认入口与发布验收

2026-12-01 14:02 至 14:03（北京时间）。Chrome 使用真实 Go HTTP 服务、SQLite 隔离项目和原生 Runner，管理、LOOP、聊天及路由切换的 race 联测耗时 **56.18 秒**。

| 验收项 | 实测证据 |
| --- | --- |
| 浏览器入口 | 核心、LOOP 和管理三组按配置启用。新版入口模板只加载路由脚本和站点图标，后续由目的地加载相应界面。浏览器前进、返回及刷新保持原项目和对象。窄屏、深色、语言、审批键盘操作和角色切换通过 |
| 团队桌面入口 | macOS Tauri 2.13 原生 WebView 打开独立团队窗口。真实密码登录返回 HTTP 200，进入原项目深链。弹窗初始焦点、Escape 关闭、焦点恢复和 500px 布局通过。团队窗口调用本地 Hub 命令被拒绝 |
| 切换与回退 | Runner `runner-QDOtPdNLvG3KpiPL` 停在 `run-1796104964351995000` 的人工关卡。启用、回退、重新启用后仍只有原来的 2 条项目运行，运行状态、节点和执行上下文一致。随后打回、批准并完成，日志游标保持 `8、8、8`。原生失败运行重试返回 HTTP 200，用时约 64 毫秒 |
| 资产退役与兼容 | 从默认入口移除旧模板及旧 `app.js`、`styles.css` 的加载，删除已无引用的 `web/rooms.js` 和 `web/workbench.css`。项目高级子路径继续进入原操作页。登录、钉钉绑定与审批、两类 OAuth 回调及 IDE 页面均返回 HTTP 200 |
| macOS 包与许可 | 解压后的 Apple Silicon 应用通过包签名验证，启动后连接随包 Hub，数据库审计记录为 schema 9。归档内的 GPLv3、原 MIT、许可索引和第三方声明与仓库原件逐字节一致 |

本地验收包 `Mantis_0.1.0_macOS_arm64_MUI.zip` 使用临时签名。SHA-256 为 `e62c07a10a643cc964b70daed210992ee99d15270ca8f343aff73819342caf7f`。团队验收使用相同 Tauri 版本的独立 WebDriver 测试构建。发布回退继续支持配置文件的 `legacy` 值，上一构建可按源码提交 `f0b2c725` 定位。公开分发需要使用本组织的签名和公证流程。

OpenSpec 执行平台迁移 **27/27**，外观皮肤 **5/5**，Go MVP **46/46**。本次实测范围为隔离发布环境。仓库全量测试中既有的 macOS CLI 部署进程识别失败仍见前序记录。

2026-12-07 复验首装和兼容控制台。Chrome、MySQL 8.4 和 Linux Docker 沙箱通过首装 3 项与公开浏览器 25 项。无浏览器测试 484 项通过。见 [公开仓库发布检查复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#公开仓库发布检查复验)。

## Hub 能力补全与存储解耦首批回归

2026-12-01（北京时间）。基线由 `git ls-remote man refs/heads/main` 核对为 `88634e43ff50054346a93057056b5f0da071f7ca`。当前工作树的 SQLite 开库提取为独立连接包，业务迁移、事务与部署继续使用既有 SQLite 实现。

| 范围 | 证据 |
| --- | --- |
| SQL 9 和已发布协议 | [SQL 数据夹具](../../mantis/hub/testdata/sqlite-v9/rows.sql) 由已发布行为生成。覆盖已审核任务、依赖、快照和请求回执。[协议样例](../../mantis/hub/testdata/sqlite-v9/protocol.json) 保存 17 个 MCP 输入及四条 REST 响应。当前实现从原迁移和夹具恢复 SQL 9，通过就绪校验和协议对照。 |
| 指定领单 | MCP `claim_task` 与 REST `POST /api/hub/v1/tasks/claim` 复用原认领门槛。测试确认只领取指定任务，拒绝依赖未满足和只读请求。两个独立 Agent 的 100 个并发请求合计产生一个有效租约和一个领单事件。stdio 代理记录指定领单的租约。 |
| 回归结果 | `cd mantis && go test ./... -race -count=1`、`go build ./...`、`go vet ./...`、`go test -tags=integration ./... -count=1` 通过。现有两小时虚拟时钟续租、接力、审核和回写用例通过。TS SDK 单元 3 项与类型检查通过，Rust SDK 单元 6 项通过。两套 SDK 的独立真实 HTTP 验收使用原有证据，本轮默认套件跳过该选配用例。 |

本轮完成 OpenSpec 1.1，指定领单属于 4.3 的部分交付。首批源码在工作区待发布。

### MCP 能力发现与 SQLite 并发启动

2026-12-01（北京时间）。本轮验收 OpenSpec 1.2、1.4、2.5 和 3.1。3.5 已覆盖现有 Owner 与项目 Agent 作用域，细粒度授权与 SSE 撤权留在后续实现。 [16 项业务场景追踪和重现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md)

| 范围 | 本机构建证据 |
| --- | --- |
| MCP 权限 | 只读 Agent 在 HTTP discovery 中看不到写工具，缓存调用返回 FORBIDDEN。Worker 和 admin Agent 看不到人工审核，Owner 看不到 Worker 认领工具。stdio 子进程在原会话重新列出最新工具，权限降级后缓存调用被拒，恢复写权限后工具重新出现。已通过认证的旧作用域无法在降级后领取任务。 |
| 能力发现与 SDK | REST 能力列表与当前凭证的 MCP 工具列表一致。旧版 17 个输入 schema 和四个 REST 响应继续通过兼容夹具。TS 和 Rust SDK 验证带部署路径的版本查询与指定领单。TS 单元 4 项、类型检查通过。Rust 单元 7 项、编译、格式和 Clippy 通过。通过 Runner 入口显式运行了两套 SDK 的真实 HTTP 合同。 |
| SQLite 启动与迁移 | 八个独立连接从空库启动及 SQL 8 升至 9，各重复 30 轮。首次 WAL 竞争复现 SQLITE_BUSY，加入有界重试后通过，升级回执只写一次。另覆盖已发布 SQL 9 按原回执恢复、v2 启动补账、失败 SQL 事务回滚、checksum 和未来版本拒载。临时库实际运行 Makefile 初始化、状态、重复升级、状态，9 条 SQL 回执一致。 |
| 租约与接力 | CLI 核对默认租约 30 分钟、扫描 30 秒、stdio 心跳 10 分钟。虚拟时钟按原参数验证 12 次活跃续租及空闲停止。实际同机两个独立 Agent 进程使用 20 秒租约、1 秒扫描、5 秒心跳，掉线后 20.279 秒接手，旧租约 409 LEASE_LOST，第 2 轮审核通过，仅勾选 tasks.md 对应行。此轮二进制 SHA-256 为 ae040c996f042769455486f134a4b530b0f3805ecc94e6a3a074f809c6eba51e。 |
| 真实 Runner | 用本轮 Hub 二进制和原生终端 Runner，在隔离控制面通过成功、执行失败、确认取消、提交响应丢失后重启对账、自动派发重启恢复共五项 race 验收，整组 24.236 秒。逐项核对单次运行和原任务的回执及证据。成功结果进待审，审核前 tasks.md 未写回。续期失权后的迟到结果已有定向注入测试，真实 Runner 的该路径仍待补齐。 |
| Go 检查 | Hub 模块全量 race、构建、vet、integration 标签及 golangci-lint 通过。独立 errcheck 与同一 HEAD 基线均为 21 条既有诊断，未新增。 |

双机发布、完整 Runner 故障验收、外部数据库及默认时长墙钟验收各有独立任务。本轮的同机与虚拟时钟证据归入快速回归。

### 手工任务与依赖编辑

2026-12-01（北京时间）。OpenSpec 4.2 通过本机 SQLite 与实际 REST、Streamable HTTP MCP 验收。新写入口支持手工及批量建单、版本化字段更新、依赖增删与 Owner 的 todo 和 blocked 路由。当前任务批次最多 500 项。手工任务可以挂到计划，审核结果不进入 OpenSpec 回写队列。

- `TestTaskBatch_MCPResolvesReferencesAndReplaysAtomically` 测试批内引用成环时整批回滚。同键同参返回原任务 ID。同键异参拒绝。依赖门槛在实际指定领单时生效。
- `TestTaskBatch_RetriesAfterCommittedResponseWasLost` 在提交后关闭真实 HTTP 连接。重试收到原回执，事件流只有每个新任务的一条创建事件。此证据覆盖建单命令，跨命令的通用回执仍属 2.2。
- `TestTaskEdit_RESTGuardsVersionScopeAndWorkflow` 复验版本递增、旧版本冲突、Owner 状态控制、活跃任务与跨项目拒绝。`TestTaskDependency_ManualOverrideSurvivesReimport` 验证依赖覆盖、反向边成环、跨项目拒绝与重新导入。`TestManualTask_ApprovalDoesNotEnqueueOpenSpecWriteback` 验证审批闭环。
- 临时 SQL 9 库实际通过 `make mantis-db-upgrade` 升至 SQL 10。两条原任务、一条原依赖和九条历史回执保持一致，SQLite 完整性检查通过。迁移 `010_task_commands.sql` 的审核 SHA-256 为 `774dff1e7d498a8ca9e6b46c54df5d6e3bd51d10300d2bf566ba146b27eb9d97`。
- Hub 全量 race、构建、vet、integration 标签、golangci-lint 通过。TypeScript 单元 5 项和类型检查通过。Rust 单元 8 项、编译、格式与 Clippy 通过。SDK 的任务命令在 HTTP 协议夹具测试，上一轮的 Runner 联合实测为独立证据。

### 租约代次、进度与会话恢复

2026-12-01（北京时间）。本轮验收 OpenSpec 4.3、4.4。说明与完整重现命令见 [验收追踪第 G 组](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#可运行入口)。

| 范围 | 当前工作树证据 |
| --- | --- |
| 条件领单与回收 | MCP 测试验证须匹配全部标签，排除高优先级的错标签及仅人工任务，保留可领项排序。全量 Go race 覆盖同单竞争、review/done 依赖、优先返工、第五次超期阻塞和未决派发占用。 |
| 合并续租与进度 | 注入时钟的实际 MCP 请求验证心跳与首次进度一起提交，十分钟内抑制自动笔记但仍可续租。显式笔记、快照、任务文档和任务记忆在有效租约下续期。错误代次、已过期以及被后继替换的租约返回 LEASE_LOST。 |
| 同身份恢复 | 新 MCP 会话凭同一 Agent Token 和短时票据恢复，保留原 attempt，轮换代次与 claim_token，重试返回同一新凭证。其它 Agent 不能申请或兑换该票据。whoami 仅含引用与规则版本。快照中的 Git 信息标记待确认。两分钟后重放拒绝。stdio 回归验证同 attempt 的旧回执无法覆盖新代次。 |
| 人工释放和 Runner | Owner 指定版本与代次，Agent 使用有效租约。原回执可重放且不会释放后继。运行中的外部尝试拒绝手工释放和提前交接，恢复保留原派发键与 run ID。使用本轮二进制和原生终端 Runner 的五项 race 验收通过，包含成功、失败、取消、丢回执和自动派发重启。TS、Rust 真实 HTTP 合同均通过。 |
| 迁移与进程验收 | 临时 SQL 10 库升级至 SQL 11。已有 active attempt 4 保留持有人、凭证摘要和到期，租约代次初始化为 4，历史十条迁移回执与完整性核对通过。SQL 11 SHA-256 为 `fe4c5ebf12e11fa132f39a20ef2d537222e0d89b87fb142b1585dff9b1024900`。 |
| 当前构建快测 | 单机两个独立 Agent 进程使用二进制 `016601a9cfcf422d05d17e8dc4de85af5f0f632cf658a1373de665e78bf158fb`，掉线后 20.085 秒接手，旧写入 409，审核第 2 代并只修改 tasks.md 对应行。真实双机和默认时长墙钟签收仍属 8.2。 |

Go race、构建、vet、integration 标签和 golangci-lint 通过。TypeScript 6 项单元和类型检查通过。Rust 9 项单元、编译、格式和 Clippy 通过。SDK 新增短时恢复的请求与代次解码有 HTTP 夹具断言。Go MCP 输入兼容允许新增可选字段，原字段、必填项和约束继续与已发布样例核对。

### 独立审核与回写确认

2026-12-01（北京时间）。OpenSpec 4.5 已验收。4.6 的工作区预览、写入、冲突和回执机制已通过定向测试，原设计的仓库来源绑定待与 4.1 一起验收。

| 范围 | 当前证据 |
| --- | --- |
| 独立 Reviewer | Owner 签发项目专属凭证。Reviewer 可通过 REST、MCP 审核，执行、跨项目审核与普通 Agent 签发被拒绝。撤销后旧凭证不能重放。旧项目凭证和 Owner 审核保持兼容。 |
| 批量和异步审核 | 两项批量审核中当前轮次提交成功，过期轮次单独报告冲突。相同请求在 REST 和 MCP 返回原结果。已有全量 race 用例复核审核与取下一个任务、打回优先、下游事件及系统笔记。 |
| 预览和文件保护 | 实际 CLI dry-run 给出行号和前后文件 SHA-256。测试确认只发 GET，文件保持原字节。另测预览后外部编辑拒写，CRLF、无关行和原审批状态保留。 |
| 确认与冲突 | 工作区写后重读验证目标字节。套接字断开触发一次同键同参重试。Hub 真库用例核对回执、审批轮次与文件 SHA-256，同键异参返回冲突。Owner 能查询记录，读取受限。 |
| 升级与同机验收 | SQL 11 升级至 13，旧任务、身份与迁移审计保留。SQLite 完整性检查通过。当前构建 bbd106c283fb88870255cf0ae5e380d14d8d78b54826aec119f4a68d52f98c93 的同机两进程在 20.146 秒接手，旧租约拒写，第 2 轮审批完成且仅回写对应行。 |
| 真实 Runner 与回归 | 同一二进制配合真实终端 Runner，通过成功、失败、取消、丢提交响应后的重启对账和自动派发重启恢复五项测试。Go 全量 race、integration 标签、构建、vet、格式和 golangci-lint 通过。 |

复验入口见 [验收追踪第 H 组](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#可运行入口)。

### 仓库来源与分支清单

2026-12-01（北京时间）。本机 Go Hub 与 CLI 实际运行，使用临时 SQLite 及隔离工作区验收 OpenSpec 4.6 和 4.14。构建 SHA-256 为 `9de037e88c22ef8b5c0c632ef67f343846db41b28f216962a52bc9d9cf59412d`。

| 范围 | 当前证据 |
| --- | --- |
| 真实远端分支 | CLI 连接 `man`，同步 12 条可见分支，默认分支为 `main`。只读 Agent 调用 MCP `list_repo_branches` 的结果与 CLI 一致，重启 Hub 后通过 REST 重读相同版本。 |
| Git 变化与访问控制 | 真实本地 Git upload-pack 验证默认分支切换、分支删除、force-push，以及排除仅本地分支和名称与分支模式重叠的标签。Git 读取失败保持原清单。REST/MCP 复验旧版本、错误默认分支、跨项目读取与普通 Agent 写入。 |
| 仓库约束回写 | 两个隔离 Git 工作区具有相同 tasks.md 内容。错误仓库拒写，正确仓库的预览保留原字节。审核后实际 CLI 只改一项，保留 CRLF，Hub 收到一条确认。REST 测试覆盖导入指纹变更后拒绝旧确认，以及已经接受的确认准确重放。 |
| 迁移与回归 | 启动账本记录 SQL 16 SHA-256 `93ca18d2d8247bded5eec11462ec8fd8ea582a9ff60ea1e209541d2a2cb7e2c7`。SQLite 完整性检查、Go 全量 race、integration 标签、构建、vet、格式和 golangci-lint 通过。SQL 9 夹具通过升级兼容测试。 |

主分支全量图谱发布及分支间图谱查询分别由 4.15 和 4.16 验收。真实双机验收继续由 8.2 跟踪。 [验收追踪第 I 组](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#可运行入口)

### 按提交构建与发布代码图谱

2026-12-01（北京时间）。使用真实 CodeGraph 1.5.0、Git、Go Hub 和临时 SQLite。图谱节点和有向关系保存在项目仓库独立的本地 BlobStore，SQL 17 保存构建状态、快照及指针。

| 验收 | 当前工作树证据 |
| --- | --- |
| 隔离检出 | `TestIndexGraph_PublishesActualGraphFromPinnedGitCommit` 在默认分支 `trunk` 取得 `Refund → CheckLedger`，在开发分支取得 `Refund → CheckNewLedger`。只存在于工作区的未提交符号未进入图谱。共享同一提交的第三条分支返回相同的快照 ID。 |
| 开发分支读总图 | 工作区位于 `feature/refund`，该分支在 Hub 已登记且尚无图谱。MCP 分支查询返回 `pending` 和开发分支 head。显式默认基线查询返回 `trunk` 的快照提交和 `Refund → CheckLedger`。`TestRepositoryGraph_DiscoversProjectRepositoriesThroughMCP` 另行证明只读 Agent 从项目发现绑定，跨项目调用返回 `FORBIDDEN`。 |
| 自动更新 | 同一测试启动轮询，并从独立 Git 远端抓取新的默认分支提交。发布后只读 MCP 的总图查询返回新提交及 `Refund → CheckPublishedLedger`。开发分支查询仍返回自己的提交及 `Refund → CheckNewLedger`，精确提交查询仍可读此前的总图。临时检出结束后，原 Git 对象库没有新抓取的提交，原工作目录未修改。 |
| 发布与状态 | `TestRepositoryGraph_OnlyCurrentBuildMovesTheDefaultGraph` 通过实际 REST 和 MCP 验证旧版过期、失败保留、同内容重试、错校验和及过期提交拒绝。较旧构建晚到后，当前指针保持新版本。默认分支切换依据新的分支名，跨项目 MCP 请求被拒绝。 |
| 数据库升级 | SQL 16 实际通过 Hub CLI 升至 SQL 17。16 条原审计记录和既有分支清单版本保留，SQLite `quick_check` 通过。迁移 SHA-256 为 `396d62e5e985937153d23e5554c18801ac85eafdd3c06b2ece1d007f23286d4a`。 |

MCP `query_repo_graph` 通过同一真实双分支夹具返回各自的调用边。固定提交返回历史快照。当前开发分支图谱过期时返回状态，显式默认基线可以读取带过期标记的旧图。交叉项目凭证、未授予 ref 和同一会话权限撤销都已复验。SQL 17 升至 18 保留 17 条迁移记录及图谱元数据，SQLite `quick_check` 通过。SQL 18 SHA-256 为 `017b1edc5faefb52f903e52e24c0fca32f9e7164ef5b015ff80b67d940910e98`。

Go 全量 race、真实 CodeGraph integration、构建、vet、格式和 golangci-lint 通过。 [图谱复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#分支和代码图谱验收)

另用临时 Hub 从真实 `man` 同步 12 个可见分支，随后为 `main@88634e43ff50054346a93057056b5f0da071f7ca` 全量生成并发布。用时 428.36 秒，覆盖 2,841 个文件，含 64,706 个节点、328,725 条关系，索引器报告 262,947 条未解析引用。产物 58,169,860 字节，SHA-256 为 `09adeb8044602e30336470cb6c4801fe1d65f0a51b4c32a5829acbce22493602`。只读 MCP 查询返回 `Initialize` 的 13 个匹配。完整索引和只读验证在临时环境完成。

本轮再次核对真实 `man` 的分支数和默认 head，与上述全量产物对应。SQLite 复跑 5 个定向 race 测试，实际执行 CodeGraph 1.5.0 集成。PostgreSQL SQL 011 完成分支清单和 ref 授权入口，真实 TLS 双实例复验及 SQL 010 升级通过。 [团队版验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-011-仓库分支与-ref-授权)

PostgreSQL SQL 012 通过真实 CodeGraph 1.5.0、两进程、TLS 和共享加密目录验收。真实 Git 验证发布新总图后双分支与旧提交各自返回正确调用边。受控夹具覆盖晚到发布、构建失败重试、重复产物去重和损坏对象修复。 [图谱验收明细](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-012-提交级代码图谱)

### OpenSpec 完整变更导入

2026-12-01（北京时间）。实际 CLI 构建 SHA-256 为 `e003e85dae32f391e49eede7185459ff5fa418e6f88777710dc5e858ff3b6eb9`。从隔离 Git 提交上传 7 个文件，共约 2.4 MB。唯一路径与远端绑定的仓库 ID 及提交进入导入历史。分段预览未发布任务，错误清单指纹进入冲突列表。显式应用一次提交 7 个文档和 1 个任务。同一证明重放返回原记录并保留 CRLF。

定向测试补充验证暂存缺文件、内容篡改、角色拒绝、相同文件重传、漏传计划版本、过期预览、跨 change 依赖阻塞、跨项目依赖拒绝和人工核对冲突。SQL 18 升至 19 保留 18 条迁移记录和现有计划，完整性和外键检查通过。SQL 19 SHA-256 为 `80ce4955c7102f39c7957804f7408b46ae75a2c5eff3fd02314f31f68d4db260`。 [复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#openspec-多文件导入验收)

### SQLite 双实例合同与备份恢复

2026-12-01（北京时间）。`make -s mantis-storage-contract` 启动两个独立 Hub 进程，使用真实 SQLite 3.51.2、SQL 20。同机报告为 5 组通过、0 失败、0 跳过，二进制 SHA-256 为 `3f3452c60609c4622c294d095532483c782d360d0bf0a05a0447ddb42ad072d9`。另以 PostgreSQL 作为预期引擎接入两个 SQLite 实例，运行时身份不符时在执行用例前退出失败。

| 范围 | 本轮证据 |
| --- | --- |
| 同单领单与旧代次 | 20 个请求经两个实例竞争同一任务，只有一个租约。恢复在另一实例换代且保留 attempt，旧心跳和旧请求回放返回 `LEASE_LOST`。 |
| 断连和回滚 | 代理获得已提交的领单响应后断开连接。另一个实例按原键重放同一租约，同键异参被拒绝，项目只有一次领单事件。空队列回执可重放。多任务依赖成环后没有部分任务或事件。 |
| 权限、排序和游标 | 只读及跨项目写入被拒，撤销后无法取回原回执。高优先级但未满足依赖的任务被跳过。两页读出指定项目的 205 个单调游标，未混入另一个项目。 |
| 在线备份 | 实际 Makefile 入口备份和恢复出 SQL 20 的完整镜像。备份测试保留原租约及加密回执、已批准审核、规则、记忆、Runner 绑定、事件游标和图谱引用及产物。恢复拒绝同大小但已篡改的成员及现有目标目录。 |
| 旧库与迁移 | SQL 9 冻结样本可原版备份和恢复，保留账本及授权任务，然后通过启动审核升级。SQL 20 新增回执表，SHA-256 为 `f7ffceccb8f060b44aa3745a2990bd0a917f9ee4d3d8ba1dcd818b4c8473080a`。 |

本地 Go race、integration、构建、vet、格式、golangci-lint 及 OpenSpec 校验见本轮记录。SQLite 合同已加入平台所需 CI 检查。本轮验证在本地完成。 [验收入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#存储黑盒合同与恢复) · [SQLite 备份方法](https://www.sqlite.org/backup.html)

另做了 PostgreSQL 16.15 隔离环境探针。数据库仅在私有 Unix socket 上监听，两个连接实测排他 advisory 锁在提交后释放。该证据覆盖真库环境和锁行为。Hub 的 PostgreSQL 适配器及整套业务合同验收继续由第 5 节跟踪。

### 统一任务回执与未知提交对账

2026-12-01（北京时间）。SQLite SQL 21 将建单、审核和释放的历史回执复制到统一回执表。实际将 SQL 20 夹具升级后，三个旧请求各自返回原任务 ID 和版本，没有重复发布任务。迁移 SHA-256 为 `a99f7c27fbe0a66f10671cf9eb8cdf6d041da3751d9ea8a84babde5742e2ee32`。

- 在真实 SQLite 连接的提交边界注入请求取消和结果丢失，覆盖底层已提交和已回滚两种状态。两种情况都返回 `COMMIT_UNKNOWN`。以原键和原参数重试后，权威库各保留一个任务和一条创建事件。
- REST 复验任务元数据和依赖操作可回放原版本，同键异参拒绝。交接续领使用密封回执。旧格式续领回执在受权重放时迁移，已经失效的下一项租约返回 `next_lease_lost`，同时保留原交接结果。
- 当前构建通过 Go 全量 race、integration、构建、vet、格式和 golangci-lint。SQLite 3.51.2、SQL 21 的双进程黑盒为 5 通过、0 失败、0 跳过。二进制 SHA-256 为 `f01e5d48d3a262ff8554862aaa07c74d7dcb0cd5431435c239c28916b6d130d6`。 [复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#存储黑盒合同与恢复)

`prepare_resume` 和 `POST /api/hub/v1/tasks/resume/prepare` 支持可选 `request_id`。客户端保存项目、任务和租约代次，断连后以原凭证重试。重放只返回当前有效且未消费的原票和到期时间。原签发命令只产生一次审计事件。 [恢复票据签发验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#恢复票据签发回执)

Owner 使用 `memory_file_pin` 或 `POST /api/hub/v1/memory/files/pin` 时可以带 `request_id`。原确认可在固定状态改变后重放，已清理的文件版本仍保持已清理状态。项目事件记录固定操作，回执记录机器、路径及版本。 [工作区文件固定回执](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#工作区文件固定回执)

直接备份与文件清理采用原请求 ID 对账。备份重试读取原版本。物理清理后，跨库仍保留旧备份的请求绑定，重试返回 `NOT_FOUND`，异参返回 `CONFLICT`。已应用的清理返回首次批次计数，预览仍按当前状态计算。 [文件备份和清理验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#工作区文件备份与清理回执)

Owner 可通过 REST 的 `POST /api/hub/v1/openspec/import/preview` 或 MCP 的 `preview_openspec` 提交小于等于 2 MiB 的 OpenSpec 文件清单，并附上可重用的 `request_id`。CLI 使用 `mantis-hub import -bundle -import-request-id <id>` 为多次调用保留该键。原请求重放返回首次预览及当时的计划版本。需要基于最新计划生成新预览时使用新请求 ID。应用原预览仍校验原摘要和预期版本。 [直接预览回执验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#openspec-直接预览回执)

2026-12-10 完成 OpenSpec 2.2。验收记录按领域覆盖 32 个持久回执与副作用场景，并补齐手动派发 CLI 在提交后丢失应答时的原请求恢复。 [2.2 写入回执验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#22-写入回执验收)

### Runner 事务出站与恢复

2026-12-01（北京时间）。Hub/SQLite 在本机独立进程运行，执行平台通过真实原生终端 Runner 运行。Hub 构建 SHA-256 为 `3ee17cc9537746a42839a19bc7527caeb2988adea01bb65e929589b2d58a45dd`。SQLite 3.51.2 账本校验 SQL 22，迁移 SHA-256 为 `c927bb637d8bfa4462105c8d03ef98f8021baeac527900a67133965b930427e8`。

| 验收 | 结果 |
| --- | --- |
| 事务性预留与启动恢复 | 原实例提交占用和派发后退出，两实例竞争恢复。后台复用原派发键，只有一次平台创建，执行证据只写回一次。SQL 21 升级保留待对账键，排除已终态和旧协议键。Worker 到期后另一实例可接手，旧实例的续写和释放均受原 Claim ID 限制。 |
| 成功与审核关联 | 真实 Runner 成功后任务进入审核。Owner 批准后任务状态为 `done`，任务派发接口保留原 run ID 和执行证据。TypeScript 和 Rust SDK 的真实 HTTP 合同通过。 |
| 失败和取消 | 真实失败与确认取消都将任务阻塞。另通过两个 SQLite 实例复验取消请求重启恢复、未确认前保留占用、确认后可由 Owner 释放。 |
| 断连续跑 | 平台已创建运行后丢弃响应。重启后按原键找到同一运行，只创建一次。手工派发和停用自动策略后的既有运行均通过。 |
| 租约到期后的迟到成功 | 使用 3 秒任务租约，平台真实运行成功后阻断 Hub 观察。租约过期再启动 Hub，后台回读同一运行，原尝试记录 `runner_result_stale`，任务保留占用，等待 Owner 确认。 |
| 存储回归 | 当前 SQL 22 的真实双进程 SQLite 黑盒为 5 通过、0 失败、0 跳过。 |

Hub Go 全量 race、integration、构建、vet 和 lint 通过，平台构建与变更范围 lint 通过。macOS 平台全仓测试仍有部署脚本、Git 发现及浏览器相关用例失败或超时，全仓 lint 仍有报告。Unix socket 用例在缩短临时目录后单独复验通过。

[复验命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#runner-出站与真实执行验收) · [派发和取消操作](runner-dispatch.md)

### Runner 配置写入回执

2026-12-05（北京时间）。`dispatch-bind` 和 `dispatch-auto` 的请求回执与适用的审计事件同事务。两实例断连重放保存旧回执，当前版本或停用状态保持。SQLite 与 PostgreSQL 往返、MongoDB 与 PostgreSQL 往返、ScyllaDB 迁入 PostgreSQL 均通过。真实 Runner 回归核对原运行关联及审批回写。[验收记录](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#runner-配置写入回执)

### 项目实时同步与事务回写

2026-12-01（北京时间）。两个本机 Mantis Hub 进程使用同一隔离 SQLite 3.51.2 文件。Hub 构建 SHA-256 为 `570e0bdb128230b51bce39ff55ac927a0a9e1261f5a437b7e3cc29a9f9e2e4ea`。SQL 23 为 `023_writeback_outbox.sql`，SHA-256 为 `b4ef7e256ca55e1dbffd23a8f2135266d4cdb6c48bad66d776e390275bd0027a`。

| 验收 | 结果 |
| --- | --- |
| 浏览器实时更新 | Chromium 连接读实例。写实例提交任务后刷新看板。断开 SSE 并阻止重连期间，浏览器通过 REST 补齐离线提交。恢复后 SSE 从记录的游标续订。 |
| 项目隔离与进程关闭 | 双实例 Go 测试确认跨项目拒绝、REST 与 SSE 顺序一致、失效游标返回 `CURSOR_RESET`、撤权后流终止。Chromium 撤权后清空项目内容。真实进程持有 SSE 时可正常关闭。 |
| 回写原子提交 | 在 SQLite 的入队和移除边界注入错误。失败审核不发布任务状态、事件或回执，失败确认保留原待办。文件冲突保留待办，重复确认只发布一条完成事件。 |
| 旧库升级和工作区恢复 | SQL 22→23 保留迁移账本和未确认的审核修订，保留冲突、排除已同步项。真实 CLI 写入 CRLF 文件后，代理在转发确认前拒绝请求。另一实例确认一项，重复文件写入为零，未批准行字节保持。 |
| 存储合同 | 当前 SQL 23 双进程黑盒为 5 通过、0 失败、0 跳过。 |

[复验命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#项目实时同步与事务回写验收)

### MUI 看板与批量审核

2026-12-01（北京时间）。通过两个本机 Hub 进程、SQLite 3.51.2 SQL 23 和真实 Chromium 验收。Hub 构建 SHA-256 为 `18fab9f87962b4e81c88d72767dd7991a0ffe2ecda75c6307d29a1737727172c`。

| 验收 | 实测结果 |
| --- | --- |
| 分组与筛选 | 按计划分组同时展示导入计划和独立任务。计划筛选排除独立任务。搜索按标题缩小到目标组。 |
| 排序与权限 | 在真实页面使用 Enter 和拖拽改变顺序，另一个实例读到持久化顺序。REST 拒绝 Reviewer 排序和旧参照版本，同请求重放后 Owner 审计只有一条排序事件，Agent 按新顺序领单。 |
| 状态、依赖和时间线 | Owner 将待办任务设为阻塞并恢复。依赖图跳转到前置任务，详情包含任务时间线。只读页隐藏排序、阻塞、审核和审计操作。 |
| Presence 和审计 | Owner 观察 Agent 的实际机名、模型和在领任务。项目审计显示排序、状态更新及操作者。后台接口拒绝 Reviewer 访问。 |
| 批量审核 | 独立 Reviewer 预览两项提交证据。另一实例先打回其中一项，结果保留一项通过并显示另一项的 `CONFLICT`。 |
| 实时回归 | 快照、跨实例刷新、离线轮询、续订、撤权和关闭仍通过。取消浏览器请求没有产生 Hub HTTP 500 错误。 |

[复验命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mui-看板与审核验收)

### SQLite 结构审计与 PostgreSQL 迁移

2026-12-01（北京时间）。SQLite 3.51.2、SQL 23 和 PostgreSQL 16.15（本机隔离实例，两个 Go 连接池及两个实际 CLI 进程）。TLS 使用 `verify-full`，从服务端 `pg_stat_ssl` 核实连接状态。

| 验收 | 实测结果 |
| --- | --- |
| SQLite 就绪与恢复 | 迁移、账本和物理结构比对在 SQLite 适配器执行。原 SQL 文件不改字节。删除 `writeback_outbox` 后即使账本完好，启动和就绪检查仍拒绝。SQL 9 衔接、备份恢复及 SQLite 双实例回归通过。 |
| SQLite 安装入口 | 用 Makefile 初始化包含空格的 SQLite 路径，读取及重跑 SQL 23。当前二进制 SHA-256 为 `03e16a183edbde18be63112c90c9de1568e9314312d74a090189a0c70850277f`，双进程 HTTP 合同为 5 通过、0 失败、0 跳过。 |
| PostgreSQL 初始化与锁 | 空库审计返回 0/2，未创建 schema。锁争用可取消，两实例并发后只有同一组迁移记录。迁移 001 在事务内执行，迁移 002 使用并发索引及阶段账本。 |
| PostgreSQL 中断与目录检查 | 模拟索引成功后回执中断，恢复复用原索引 OID。另实际取消建设命令，留下无效索引，重启迁移后修复。缺少索引、账本 checksum 改动分别被拒绝。 |
| PostgreSQL 管理命令 | Makefile 与 CLI 验证初始化、再次升级和读账本。DDL 001 SHA-256 为 `c26cece093b2390154f269873502e3368f21f333a616a3ebf7c3dca3315bba3b`，002 为 `be9520b6105ccbc68e2dff85d928c50aa915c4bececc1e0975b9dfa8c859ef66`。选择 PostgreSQL 时，未接入的业务启动明确报错并保持本地路径未创建。 |

[复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-迁移与-sqlite-结构审计) · [PostgreSQL 16 显式锁](https://www.postgresql.org/docs/16/explicit-locking.html) · [PostgreSQL 16 并发建索引](https://www.postgresql.org/docs/16/sql-createindex.html)

### PostgreSQL 领单事务与有界回收

2026-12-01（北京时间）。PostgreSQL 16.15 本机隔离服务使用 TLS `verify-full`。两个 Go 连接池调用类型化 `TaskClaims`，并通过两个实际 CLI 进程复验迁移。SQL 003 SHA-256 为 `dfc76f0e9bcd9c51185a27a43864b3678e3858370be7bd053a1c7b38acff51cb`。

| 验收 | 实测结果 |
| --- | --- |
| 领单与重放 | 16 个并发请求只获得一份租约。独立连接池重放原租约及空结果。同键异参被拒绝，回执未暴露租约凭证。 |
| 隔离、回滚与重试 | 跨租户、只读和撤销凭证请求均被拒绝。行锁等待后可见新依赖或权限。回执写失败时无部分提交。两次 40001 后只提交一个事件。取消等待后连接池可继续使用。 |
| 回收与接力 | 到期回收推进事件游标。旧租约重放被拒，接手后任务代次为 2。Runner 占用夹具保护在途任务，占用解除后第五次到期转为阻塞。 |
| 旧库升级 | 保留 SQL 002 下建立的任务和依赖。升级至 SQL 003 仅新增一条审计记录，原两条历史保持一致。两个 CLI 并发初始化收敛至同一版本。 |
| SQLite 回归 | 当前 SQLite 3.51.2、SQL 23 双进程 HTTP 合同 5 通过、0 失败、0 跳过。测试二进制 SHA-256 为 `b5062955f8571c4ee6c1b937c50aee5258a6880d0ed921b0ff7a28419b24e801`。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-领单与租约回收) · [PostgreSQL 16 行锁查询](https://www.postgresql.org/docs/16/sql-select.html) · [PostgreSQL 16 读已提交隔离级别](https://www.postgresql.org/docs/16/transaction-iso.html)

### PostgreSQL 续租快照与审核交接

2026-12-01（北京时间）。两个 Go 连接池连接 PostgreSQL 16.15，服务端确认 TLS，客户端使用 `verify-full`。SQL 004 SHA-256 为 `f2128c32389420b190c5e4a776c3b657d736b699607d8d7bda84463e900ce40d`。

| 验收 | 实测结果 |
| --- | --- |
| 续租与恢复票据 | 心跳续租保持任务尝试次数，每十分钟内只记一条心跳进度。检查点保存保留模型和机器信息。双池同时兑换一个票据，取得同一新令牌，旧代次心跳被拒。 |
| 掉线接力 | 加速设定到期，回收后另一 Agent 领取。原检查点、原作者和下一步均保留。旧持有人无法使用旧票据恢复或覆盖检查点。 |
| 审核交接与续领 | Runner 占用夹具阻止手动交接。占用解除后，数据库拒绝续领回执写入，原任务仍进入审核且下一任务保持待领。另一个连接池重试只领取一次，已失效的续领返回明确状态。撤权后不能回放。 |
| SQL 003 → 004 | 旧账本保留，既有审核迁移至提交版本 1，旧租约仍能以原令牌、尝试次数和代次续租。 |
| SQLite 回归 | SQLite 3.51.2 SQL 23 双进程合同五组通过。构建 SHA-256 为 `b7c2e3ecb91270ae0eee5663852353306e10e5052e5d0990f9aefa1cf3c4cd93`。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-续租接力与审核交接) · [PostgreSQL 16 数据库时钟](https://www.postgresql.org/docs/16/functions-datetime.html) · [PostgreSQL 16 显式锁](https://www.postgresql.org/docs/16/explicit-locking.html)

### PostgreSQL 审核返工与版本化写回

2026-12-01（北京时间）。两个 Go 连接池连接 PostgreSQL 16.15。本机隔离服务确认 TLS，客户端使用 `verify-full`。SQL 005 SHA-256 为 `1ddef016a0091c3c17c9b0029d3fd2556be3ac51b59d2a667a2752f4620d0ebd`。

| 验收 | 实测结果 |
| --- | --- |
| 审核授权和返工 | 普通管理员及自审请求被拒。返工由原提交人优先接回，运行中依赖方收到事件。第一个审核代次不能批准第二次提交。 |
| 批量、原子审批 | 独立审批保留输入顺序，过期项拒绝且另一项批准。故障拒写 outbox 后任务仍待审，另一连接池重试并得到同一批准结果。 |
| 工作区实际写回 | CRLF 文件改动造成真实指纹冲突。回执可回读编辑行号和观察指纹。恢复文件后只修改第一项的复选框。拒写回执后保留待办，确认重试清除待办。不同请求内容、错误路径、跨租户和普通管理员被拒。 |
| 迁移与兼容 | SQL 004 数据实际迁移，已有批准进入待办，导入前已勾选项保持原样。当前 SQLite 3.51.2 SQL 23 双进程 HTTP 合同 5 组通过。二进制 SHA-256 为 `c33d1edf7a16f79aa2786a832148565597d8ac1df0fce1608a4f3a9b60660b19`。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-审批与工作区回写)

### PostgreSQL SQL 006 任务运行时

2026-12-01 使用 PostgreSQL 16.15（Homebrew）与 `sslmode=verify-full` 运行 `bash e2e/mantis/postgres-schema.sh`。两个 Hub 同属一个租户，第三个 Hub 使用同一数据库中的另一租户。验收返回 `concurrent_claim_winners=1`、`checkpoint_recovered=true`、`old_lease_rejected=true`、`reviewed_status=done`、`revoked_token_denied=true` 和 `tenant_isolation=true`。

SQL 006 新增任务说明与租户 Owner 登记。保留既有五条迁移审计，新增迁移 SHA-256 `415358d273689f2f0d1e0a1cd514b7af7a7530c9f1236b9dccee938d0f0f74fe`。原生迁移、双池领单、续租和审核夹具一并通过。直接启动复验覆盖 REST 和 MCP。 [运行时验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-006-任务运行时)

### PostgreSQL tasks.md 工作区闭环

2026-12-01 在 PostgreSQL 16.15 和 TLS `verify-full` 下运行两个 Hub。测试库预置已绑定的计划。在前一构建上，审批通过后 `sync -dry-run` 返回 HTTP 404。接入回写入口后，预览、指纹冲突记录、真实 Git 工作区的 CRLF 字节保护、补做确认和 Owner 回执查询全部通过。首个确认已提交后丢失响应，另一实例对同键同报告返回原回执。最终 CLI 返回 `written=1`、`acknowledged=1`，只新增一个 `spec_synced` 事件，真库证明输出 `workspace_writeback_replayed=true`。 [验收步骤](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-审批与工作区回写)

CLI 定向 race 回归通过绑定工作区校验、断连重放和 `COMMIT_UNKNOWN` 原报告重试。SQLite SQL 36 和 PostgreSQL SQL 006 各自仍通过共用存储合同的 5 组用例。Mantis Go 全量 race 集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验均通过。

### PostgreSQL 项目快照与事件流

2026-12-01 在同一 PostgreSQL 16.15 TLS 实例上启动三个 Hub 进程。使用 HTTP 实际订阅、断开、换实例重连和撤权。结果为 `snapshot_cursor=7`、`sse_replayed_events=6`、`revoked_stream_closed=true`、`event_pages=[200,5]`、`snapshot_dependencies=true`。新增测试先在原实现收到快照 HTTP 404，接入现有 SQL 006 项目游标后通过。共享路由改动后，SQLite 3.51.2 SQL 36 双 Hub 黑盒 5 组通过，0 失败、0 跳过。 [完整条目和复验命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-项目快照与事件流)

Mantis Go 模块通过 `go test -p 1 -race -tags=integration ./... -count=1`、构建、vet、golangci-lint 和格式检查。OpenSpec 严格校验通过。

### PostgreSQL 批量建单与共用存储合同

2026-12-01 在 PostgreSQL 16.15、SQL 006 和 TLS `verify-full` 下，两个 Hub 进程通过共用存储合同 **5 组通过、0 失败、0 跳过**。以实际 PostgreSQL 会话中断模拟回执提交前故障，未发布任务、依赖和游标，恢复后按同一键重放。另用变更前的 SQL 006 Hub 二进制写入单任务，其回执由本轮 REST 及 MCP 正常重放。记录 `batch_cross_transport_replay=true`、`batch_partial_rollback=true`、`batch_interrupted_before_receipt=true`、`previous_binary_receipt_replayed=true`。 [故障矩阵与复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-批量建单与共用存储合同)

本轮 SQLite 3.51.2、SQL 36 双进程复跑同一合同，5 通过、0 失败、0 跳过。Mantis Go 模块通过全量 race 集成测试、构建、vet、golangci-lint 和格式检查。OpenSpec 严格校验通过。

### PostgreSQL SQL 007 清单导入与回写

2026-12-01 用真实 PostgreSQL 16.15 和 TLS `verify-full` 复验旧 SQL 006 升级。SQL 007 SHA-256 为 `54f89471d0abec9d490092efaa3e1713f35d72c08e2c0484f5f4c2ceb74e6526`。旧库前六条账本保持原样，补齐既有绑定及无绑定计划，已禁用的依赖仍为禁用。当前库双进程合同 5 通过、0 失败、0 跳过。

实际 Git 工作区通过 CLI 绑定和导入两个任务，接着执行真实领单、审核、回写、跨实例回执重放。测试运行结果为 `checklist_imported_through_cli=true` 和 `workspace_writeback_replayed=true`。重导入保留原任务和审批，正文、依赖、条目或绑定不匹配时快照保持原状。 [完整验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-007-清单导入与回写)

SQLite SQL 36 双实例合同 5 组通过。Mantis Go 全量 race 集成测试、构建、vet、golangci-lint、格式与 OpenSpec 严格校验均通过。

### PostgreSQL SQL 008 加密分段预览

2026-12-01 在 PostgreSQL 16.15 与 TLS `verify-full` 上从 SQL 007 升至 SQL 008，保留前七条账本和已有计划。SQL 008 SHA-256 为 `d2851e784c531311d5976ba796e58242434d319c9dfb4c603f0ca4814a49875c`。接入前 `POST /openspec/stages` 返回 HTTP 404。

两个实际 Hub 通过 REST 与 MCP 重放相同的预览。CLI 对大于 2 MiB 的四文件包走实际分段上传和预览。结果为 `staged_preview_replayed=true`、`staged_cli_bundle_over_two_mib=true`、`stale_stage_rejected=true` 和 `encrypted_stage_and_preview_verified=true`。两种数据库分别跑过 5 组共用黑盒合同，0 失败、0 跳过。 [详细验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-008-加密分段预览)

Mantis Go 全量 race 集成测试、构建、vet、golangci-lint、格式和 OpenSpec 严格校验均通过。

### PostgreSQL SQL 009 多文件发布

2026-12-01 在 PostgreSQL 16.15、TLS `verify-full` 下原生升级 SQL 008 至 009，验证旧预览及前八条账本保留。SQL 009 SHA-256 为 `3a1e5dfa51e498b4faaa87bf57061ffd69941c7ae7f9f601c76ebbd746bf3d94`。两个 Hub 实例通过 CLI、MCP 与 REST 实际复验。接入前 `/openspec/import/apply` 返回 HTTP 404。

脚本输出 `plan_apply_replayed=true`、`plan_apply_rollback_verified=true`、`plan_conflict_reviewed=true` 和 `published_document_versions_verified=true`。PostgreSQL SQL 009 与 SQLite SQL 36 各通过共用合同的 5 组用例，0 失败、0 跳过。 [完整验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-009-多文件发布)

Mantis Go 全量 race 集成测试、构建、vet、golangci-lint、格式与 OpenSpec 严格校验均通过。

### PostgreSQL SQL 010 Runner 待派发队列

PostgreSQL 16.15 与 TLS `verify-full` 通过 SQL 009 至 010 升级，保留既有九条账本。SQL 010 SHA-256 为 `4005c6160090c0fd6c0c8a6acd17b641b905b99fce898194a56b8fb002152259`。接入前 `/dispatches/bindings` 返回 HTTP 404，接入后两个 Hub 的重复绑定与版本更新验证通过。

`TestPostgresRunnerOutbox_FencesLostWorkerAndStaleTaskAuthority` 使用两个真库连接池和隔离任务，验证事务回滚、幂等派单、短租约交接、旧处理器拒绝及独立审批。迟到结果留存且原占用受保护。样本结果由存储夹具提供。 [详细验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-010-runner-待派发队列)

PostgreSQL SQL 010 与 SQLite SQL 36 各通过 5 组共用合同，0 失败、0 跳过。全量 Go 回归因本机空间不足中断一次，空间恢复后以 `go test -p 1 -parallel 1 -race -tags=integration ./... -count=1` 完整通过。构建、vet、golangci-lint、格式及 OpenSpec 严格校验通过。

同一队列现已接入 `serve -driver postgres` 受管派单。`MANTIS_VERIFY_REAL_RUNNER=1` 使用真实执行平台处理器、原生终端 Runner、临时 PostgreSQL TLS 库和两个先后运行的 Hub 进程。三项通过，覆盖断回执恢复至独立审核和回写、脚本失败、Agent 撤权后的迟到证据。 [真实 Runner 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-真实-runner-派发与断回执恢复)

SQL 013 补齐 Owner 核对、取消、释放和重派。运行时能持久化取消意图，并由另一 Hub 按原派发键恢复。发布记录保留原运行和任务尝试证据。 [Runner 控制验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-013-runner-取消释放与重派)

SQL 014 接通 PostgreSQL 的自动选单。两个 Hub、真实 Runner 和受控网络代理验证不可用保留待领、并发唯一运行、断回执恢复、停用保护、审核及写回。双连接池复验自动占用上限、Runner 绑定更新和策略版本失效。 [自动选单验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-014-runner-自动选单)

### PostgreSQL 任务编辑、依赖与排序

PostgreSQL 16.15、TLS `verify-full`、SQL 014 和两个 Hub 进程通过任务编辑、依赖变更及队列排序复验。脚本输出 `task_edit_concurrent_winners=1`、`task_edit_receipt_replayed=true`、`task_reorder_claim_respected=true` 和 `task_dependency_override_reimport_preserved=true`。六项真实 Runner 用例通过，包含阻塞任务的重派核对保护。 [详细验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-任务编辑依赖与排序)

### PostgreSQL 释放、续租笔记与批量审核

2026-12-02 真库双 Hub 通过主动释放、强制释放、进度续租、跨实例接手以及独立批量审核。六项真实 Runner 用例通过，运行中的任务拒绝强制释放。运行时输出包含 `task_note_lease_renewed=true`、`task_release_receipts_replayed=true`、`batch_review_cross_transport_replay=true` 和 `legacy_review_receipt_compatible=true`。 [详细验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-释放续租笔记与批量审核)

### MUI MCP 接入向导

2026-12-01（北京时间）。本机运行两个真实 Hub 进程和 SQLite 3.51.2 SQL 23。Playwright 使用 Chromium 验证桌面宽度和 390 像素窄屏。界面复用 Mantis 绿及既有皮肤。

| 验收 | 实测结果 |
| --- | --- |
| 角色和授权 | Owner 选择已有只读身份，并签发一个独立 Reviewer。只读成员看不到向导。跨项目和已撤销的 Token 都无法通过检查。 |
| HTTP、stdio 和模板 | 六个组合通过配置字段断言。真实 HTTP MCP 返回正确项目、身份及工具清单。生成的 stdio 参数启动真实代理，只读工具清单包含身份查询并隐藏领单。 |
| 凭证和交互 | 配置与剪贴板仅包含环境变量引用。新 Token 关闭后清除，浏览器存储无该 Token。测试完成恢复焦点，支持键盘关闭和窄屏。 |
| Tauri | Rust 检查、测试、Clippy 和格式均通过。只读桥接白名单拒绝领单、批处理及携带变更参数的身份查询。 |

[复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mui-mcp-接入向导验收)

### PostgreSQL MCP 身份与接入向导

2026-12-02 在 PostgreSQL 16.15、TLS `verify-full` 与 SQL 014 下复验两个 Hub 实例。实际 stdio 和 HTTP 共用身份、项目授权、任务恢复及凭证撤销机制。MUI 通过 `serve -driver postgres -web-dir` 启动并在 Chromium 中复验。脚本输出 `whoami_rest_mcp_verified=true`、`mcp_session_stdio_verified=true`、`mcp_session_project_fence_verified=true` 和 `postgres_mcp_wizard_browser_verified=true`。 [详细验收与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-mcp-身份与接入向导)

### PostgreSQL SQL 015 任务快照历史

PostgreSQL 16.15 真库升级验证 SQL 014 原账本和检查点回填。旧写入语句继续追加版本。双 Hub 验证分页、并发保存及事件失败时的事务回滚。Runner、项目页面和接入向导通过回归。 [详细验收和复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-015-任务快照历史)

### SQLite SQL 043 跨库切换前的源库冻结

SQLite 真库验证活跃租约阻止冻结、旧进程写入被数据库拒绝、备份还原保留冻结代次和原 Agent 对待审任务的读取。目标启用前可用相同 ID 与当前代次取消。SQL 043 的启动审计会拒绝缺少预期触发器的数据库。 [复验命令与证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-043-跨库切换前的源库冻结)

### PostgreSQL SQL 029 跨库暂存与写入栅栏

SQLite 冻结镜像经过核对后，PostgreSQL 真库暂存待审任务、依赖、待回写项、事件与原凭证摘要。导入中途失败触发全量回滚，并发同源确认只提交一次。目标暂存状态下拒绝业务写入，待转换记录明确显示。 [真库复验与范围](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-029-跨库暂存与写入栅栏)

### PostgreSQL SQL 030 跨库任务历史与审核回执

空目标首次暂存和 SQL 029 已暂存目标升级均保留原笔记、完整检查点版本及审核回执。用原凭证复验历史回读，原请求重放返回原响应，修改请求参数返回 409。目标保持暂存状态和数据库写入栅栏。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-030-跨库任务历史与审核回执)

### PostgreSQL SQL 031 跨库 Runner 历史与绑定

新目标和 SQL 030 已暂存目标升级均保存绑定版本、自动派发策略和三条已结算运行。保留旧记录的缺失派发键。原 Agent 重放已结算请求时返回原回执，且无新增执行占用或 Runner 出站项。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-031-跨库-runner-历史与绑定)

### PostgreSQL SQL 032 跨库任务命令回执

新目标和 SQL 031 已暂存目标升级均保存 8 条回执。原 Agent 经七个任务接口重放原请求，返回 SQLite 原响应。相同请求 ID 的改参请求返回 409。导入发生故障时回滚，重试后目标仍保持暂存。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-032-跨库任务命令回执)

### PostgreSQL SQL 033 跨库领单与交接回执

空目标和 SQL 032 暂存升级均保存 6 条领单与续领密文、4 条交接回执。源端旧格式明文续领未进入目标，失效租约不会重发。独立可写真库验证待续领交接在两连接池并发重放时只签发一份租约。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-033-跨库领单与交接回执)

### 跨库密封文档与修订

空目标与旧构建已暂存目标均保存项目、计划和任务三个作用域的四个文档修订。原 Agent 可读回正文、版本和元数据。错误源密钥与中途写入失败均未留下部分导入。已暂存目标用错误目标密钥重放时被拒绝。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库密封文档与修订)

### 跨库分支权限与代码图谱

新目标和已有暂存目标均保存分支清单、ref 授权、三份加密图谱、五条构建记录和四个分支指针。默认分支、功能分支、历史提交和待构建状态与源一致。图谱指针写入失败后，关联记录和本批新建对象均回滚。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库分支权限与代码图谱)

### 跨库计划候选与分段暂存

新目标和已有暂存目标均保留两次发布、一个待发布候选、两条分段暂存、一份已上传文件及两条冲突记录。可写测试副本重放原响应，验证仍可在原分段暂存中补传文件并发布到版本 3。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库计划候选与分段暂存)

### 跨库记忆版本与文件冲突

SQLite SQL 043 → PostgreSQL SQL 033 暂存保留 7 条记忆版本、1 条软删标记、1 个文件冲突和 1 个固定引用。目标密钥重封正文及候选并构建 2 条检索投影。比对原读者、原 Agent 和 Owner 响应，复验 403 和 404。独立可写副本审批原冲突生成文件版本 3。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库记忆版本与文件冲突)

### 跨库记忆命令回执

SQLite → PostgreSQL 新目标和旧暂存目标均保留 5 条原回执。独立可写副本复验原 Agent 和 Owner 的删除、离线同步及审批重试，异参返回 409，审核员返回 403，项目游标不变。暂存阶段保留 Owner 身份坐标，凭证与项目授权留待目标启动配置。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库记忆命令回执)

### 跨库回写确认与冲突

新目标与旧暂存目标均保存同一确认 ID 在两个变更的成功和冲突回执。独立可写副本重放原请求并复验 403、409。实际 CLI 在临时 Git 工作区只更新 1 项获批复选框，保留换行格式和未获批项，清空对应待回写队列。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库回写确认与冲突)

MongoDB 源租户在迁移停写后仍可对账原确认和冲突。三成员 TLS 复验当前 Owner、同键异参及拒绝新写入。对账后的项目文档与写入栅栏同停写后的原记录一致。 [真库验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-停写后的清单回执)

### 跨库规则集发布与工作区同步

新目标和旧暂存目标均导入规则文件版本、发布、项目及仓库固定绑定、覆盖和委托。REST 与 MCP 对照原规则正文、摘要和文件。可写副本重放原发布和同步回执，授权 Agent 续写草稿版本 3。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库规则集发布与工作区同步)

### PostgreSQL SQL 034 跨库旧式规则

新目标和 SQL 033 已暂存目标均保留 3 条旧式规则版本及 4 条绑定。REST、MCP、身份和启动提示保留原规则版本与顺序。可写副本验证并发续发、重新绑定和同名项目的租户隔离。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-034-跨库旧式规则)

### 跨库 Agent 登记与租约恢复凭证

新目标和旧暂存目标均导入 6 条邀请码、3 条登记及 2 条历史恢复记录。可写副本保留原登记状态和既有 Agent 身份，原待审登记可经批准领证一次。旧租约恢复凭证在任务重新领单后返回 `LEASE_LOST`，新凭证续接成功。两库各通过 5 组双进程存储合同及 6 项真实 Runner 用例。PostgreSQL 同轮通过真实 CodeGraph 和完整迁移脚本。磁盘空间恢复后，全量 Go 竞态测试复跑通过。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库-agent-登记与租约恢复凭证)

### 跨库内容密钥账本核验

新目标与已有暂存库均拒绝错误源密钥、缺少正文密钥记录的目标账本及损坏的记忆搜索标签。目标按项目校验正文和图谱信封对应的密钥，搜索索引使用其先前记录的密钥 ID。最后结算源端元数据，保留已暂存的业务批次。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#跨库内容密钥账本核验)

### SQLite SQL 044 与 PostgreSQL SQL 035 源库封存

同一源镜像暂存到两个真实 PostgreSQL 库，原 SQLite 冻结代次只能封存给一个目标。重复调用返回原封存回执。错目标、改摘要、未完暂存、恢复出的副本和试图恢复写入的旧事务均被拒。待审任务仍可读取，目标保持暂存。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-044-与-postgresql-sql-035-源库封存)

### PostgreSQL SQL 036 目标接写

源封存后，只有绑定的 PostgreSQL 目标通过 `activate`。注入回执失败时，暂存状态、业务栅栏和 Owner 一起回滚。目标正常启动后，原 Agent 通过身份验证，原 SQLite 仍拒绝写入。原任务命令、审核与 `tasks.md` 均在实际接写库验证。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-036-目标接写)

### PostgreSQL SQL 037 返回冻结与一致快照

真库拒绝活跃租约、Runner 占用和多租户条件下的冻结。回执故障会回滚写栅栏。冻结备份在隔离 PostgreSQL 只读恢复，核对接写后的审批、待回写、新旧凭证和图谱。原活跃库取消冻结时推进代次，恢复副本与旧命令被拒。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-037-返回冻结与一致快照)

### SQLite SQL 045 PostgreSQL 反向暂存

从 PostgreSQL TLS 冻结备份恢复到独立库，再暂存 8 项任务、3 条回写回执和 75 条事件到 SQLite。SQLite Hub 回读原审核结果和待回写项，新旧凭证权限通过核对。过时代次、覆盖既有文件、写入及解除栅栏的路径均已复验。加密知识、Runner、剩余回执及正式切回继续验收。 [真库结果与复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-045-postgresql-反向暂存)

反向暂存现已覆盖 12 个文档修订、4 个计划候选、3 个暂存会话和 2 份已上传文件。REST、MCP、原发布回执及跨项目权限均通过。错误密钥或受损密文无法生成目标。隔离 SQLite 副本用原暂存 ID 补传并继续发布计划第 2 版。 [文档与计划复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#文档与计划反向迁移)

图谱反向暂存复验 7 个快照、7 个分支指针和 9 条构建。真实 CodeGraph 的默认分支、开发分支和历史提交通过 SQLite MCP 查到原调用目标。源与目标密文损坏、原权限和同路径并发重试均已验证。 [分支图谱复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#分支图谱反向迁移)

记忆反向迁移复验 19 个修订、3 条软删除、3 个文件冲突、2 个固定版本及 7 条回执。SQLite 重建内存索引，REST 和 MCP 按原授权返回最新可见记录。隔离副本继续处理原待审冲突，生成文件第 3 版。 [记忆与检索复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#记忆与检索反向迁移)

SQLite SQL 046、047 复验 2 个规则集、3 个规则发布版本及 4 条已结算 Runner 运行。隔离副本用原摘要发布第 2 版，并再次暂存回 PostgreSQL。原 SQLite 暂存库始终只读。剩余通用回执和 SQLite 正式接写继续验收。 [规则与 Runner 历史复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#规则与-runner-历史反向迁移)

反向暂存保留 8 条任务编辑类回执和 2 条原 SQLite 审批回执。隔离副本重试返回原响应，任务快照、事件游标和待回写清单均保持一致。再次导入 PostgreSQL 对账通过。 [任务命令回执复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#任务命令回执反向迁移)

SQLite SQL 048 复验 PostgreSQL 原生审批的单项及批量重放。返回暂存库保持只读，隔离副本再次转出后核对原指纹及响应字节。旧式审批决定和源回执损坏路径也已复验。 [原生审批复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-原生审批反向迁移)

4 条原 SQLite 建单回执通过往返复验，覆盖原表、单项和批量，保留原任务 ID 与建单时的依赖状态。 [历史建单复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#历史建单回执反向迁移)

SQLite SQL 049 通过 PostgreSQL 原生单项和批量建单重放、改参拒绝与转出对账。SQL 048 已归档审批在升级后可按原租户、指纹和原响应重放。 [原生建单复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-原生建单反向迁移)

SQLite 返回暂存保留领取次数与提交代次不一致的待回写项。隔离副本通过 CLI 实际修改绑定 Git 工作区的 `tasks.md`，第二次同步无改动。退审重提后再次转出对账两种计数。 [提交代次与回写复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#提交代次与回写反向迁移)

SQLite SQL 050 通过 7 条历史和 4 条原生领单或续领密文复验，区分空结果与旧租约失效。6 条历史交接通过原响应和并发续领复验。 [领单与历史交接复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#领单与历史交接反向迁移)

SQLite SQL 051 复验原生交接、空续领、旧租约失效和 PostgreSQL 已完成的历史续领。故障注入后隔离 SQLite 副本仅发出一份新续领租约，原生记录再次转出逐字节一致。第二套 PostgreSQL 完成封存和激活后，重放交接与续领保持任务快照一致。 [原生交接与续领复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-原生交接与续领反向迁移)

SQLite SQL 052 验证原 Owner、源内容密钥账本和目标数据库行。真库夹具待转换清单清零。缺失写入栅栏、错误 Owner 或目标行被篡改均被拒绝。 [返回暂存权限与完整性](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#返回暂存权限与完整性)

PostgreSQL SQL 038 和 SQLite SQL 053 已在隔离真库验证永久源封存、唯一目标接写、故障重试、双 Agent 租约接力、审核与 `tasks.md` 回写。已激活 SQLite 停机后可恢复到原绑定路径。 [独占接写验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-封存与-sqlite-独占接写)

### PostgreSQL 原生备份与隔离恢复

PostgreSQL SQL 038 在 TLS 真库分开验证普通数据库所有者、运行角色与只读备份角色。运行角色审计拒绝待升级版本，升级后通过日常业务、六项真实 Runner 与 CodeGraph 回归。原生恢复后重新应用权限并由运行角色接入。 [数据库角色与权限验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-数据库角色与权限验收)

PostgreSQL 16.15、TLS `verify-full`、SQL 015 的双 Hub 源库已原生备份并恢复到独立空库。SQL 账本或外部对象清单不匹配时恢复事务回滚。恢复后实际启动 Hub 并回读凭证、审核、待回写、检查点和加密图谱。脚本输出 `postgres_backup_restore_verified=true` 与 `postgres_restore_graph_verified=true`。 [详细验证](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-原生备份与隔离恢复)

### 一万任务看板与并发写入

当前验收要求写入 p95 小于 100 ms，一万任务看板首屏 p95 小于 500 ms。混合负载还核对已提交的任务事件和两个 Hub 的结果，ScyllaDB 热点夹具核对持久写入和对端回执。下列早期样本及链接保留当次使用的 50 ms 标准。

2026-12-08 用已发布的 `f05bf19d` Hub 构建运行新门槛。SQLite 同机双 Hub 完成 1,280 次写入，核对 320 项任务及其领单、检查点和送审事件。写入 p95 为 13.5 ms，看板首屏 p95 为 105 ms，夹具通过。

同一构建在 MongoDB 8.0.32 同机三成员 TLS 副本集上经实际切主后完成 1,280 次写入，核对 320 项任务及各自的三条事件。整体写入 p95 为 107.5 ms，两个 Hub 分别为 109.9 和 100.8 ms。两个看板首屏 p95 为 152 和 145 ms。夹具因写入超出新门槛退出，跨主机容量也仍待验收。

同机双 Hub 实测一万任务看板，每列每页渲染 12 项。SQLite 首屏 p95 从 1311 ms 降至 141 ms，混合写入 p95 21.5 ms。PostgreSQL 首屏 p95 95 ms，混合写入 p95 102.7 ms，触发 50 ms 门禁。两库各 1280 次写入成功。 [测量边界、样本及复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#一万任务看板与并发写入)

PostgreSQL 热路径按完整任务主键检索，并在原事务内批量发送写语句。回归结束后三轮独立测试的混合写入 p95 为 53.5、46.1、48.9 ms，首屏 p95 为 100、96、102 ms，各轮 1280 次写入成功。延迟出现跨门槛波动，容量发布项保持开放。 [执行计划及复测数据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-热路径复验)

同机双 Hub 的 SQLite 当前构建四轮混合写入 p95 为 13.3–14.9 ms。PostgreSQL 以低权限运行角色复验六轮，其中四轮低于 50 ms，另外两轮为 58 和 60 ms。全部写入成功，看板各轮均达标。 [最新容量复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#低权限-postgresql-与-sqlite-容量复验)

加锁与校验合并传输，检查点流水线改为单条 SQL 后，最终构建在同机双 Hub 上通过 8.4。PostgreSQL 连续五轮写入 p95 为 40.6–45.7 ms，看板 p95 为 99–119 ms。SQLite 同构建为 18.6 ms 和 127 ms。 [检查点优化后的容量验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-检查点优化后的容量验收)

### CI 真库合同

SQLite 3.51.2 和 PostgreSQL 16.15 TLS 的报告均为 5 组通过、0 失败、0 跳过。CI 的报告门禁已在本地验证拒绝缺报告、错引擎和跳过用例。GitHub 托管运行等待推送后核对。 [真库合同、报告字段及复现命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#ci-真库合同与报告门禁)

### SQLite SQL 37 Agent 注册审批

两个 Hub SQLite 连接复验一次性兑换、Owner 决定、并发领证和过期审计。真实 Chromium 复验 MUI 列表、CLI 领证和权限分类。签名桌面包复验待批准通知提交、重启去重与退订。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-37-agent-注册审批)

### PostgreSQL SQL 016 Agent 注册审批

PostgreSQL 16.15 使用 TLS `verify-full`。双 Hub 复验一码单次兑换、审批及领证，另一租户的同名项目看不到申请。注入审计写入失败后验证身份、凭证和游标一起回滚。原生恢复保留待批准登记，使用原证明在恢复库领证。Chromium 与真实 CLI 验收团队管理台。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-016-agent-注册审批)

### PostgreSQL Agent 凭证轮换与续期

双 Hub 复验立即轮换、3 秒宽限、连续代次、续期、全量撤销与断流。真库锁竞争中，撤销提交后等待的领单未改变任务和业务事件。审计失败注入验证完整轮换事务回滚。团队版 MUI 与 CLI 已联调，SQLite 管理台原立即轮换通过回归。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-agent-凭证轮换与续期)

### SQLite SQL 038 Agent 凭证轮换与续期

从 SQL 037 启动迁移后可继续使用活动凭证，已撤销凭证依旧失效。同库双实例验证连续代次、宽限期、续期、授权随当前摘要迁移、SSE 断流及审计故障回滚。Chromium 与 CLI 通过新旧接口验收，共用存储合同 5 通过、0 失败、0 跳过。共享路由改动后，以 PostgreSQL 16.15 TLS 重新通过五项真库存储用例、五组共用合同与 Chromium、CLI 凭证回归。全量 Hub Go 竞态集成测试、构建、vet、lint、格式、管理台构建及 OpenSpec 严格校验通过。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-sql-038-agent-凭证轮换与续期)

### Hub 入口配额与部署安全

2026-12-02。SQLite SQL 038 与 PostgreSQL SQL 016 分别验证七项和八项入口用例。两库同一构建复验 Token、连接 IP、租户限流，跨 REST/MCP 的 429 和 `Retry-After`，SSE 并发与释放。另通过 Chromium 跨域、证书校验、上传边界及调试日志脱敏。两库共用存储合同各五项，真实 Runner 用例各六项。PostgreSQL CodeGraph 通过。 [复现命令与构建指纹](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#hub-入口配额与部署安全)

### Hub 跨通道授权与在途撤销

SQLite 的 12 处项目读取复验撤权后的已认证身份失效。暂停真实 REST 写入和 MCP 读取入口，待另一 Hub 撤权提交，再继续处理。两请求均被拒绝，未产生业务事件。PostgreSQL 双连接池验证在途 MCP 工具发现与等待凭证锁的领单均遵守撤权顺序。两库复验 SSE 断流和实际 stdio 会话后续请求失效。 [复现命令与构建指纹](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#hub-跨通道授权与在途撤销)

### Agent 独立凭证

SQLite SQL 039 与 PostgreSQL SQL 017 用两 Hub 进程验证独立签发、主凭证轮换隔离、列表与身份活动、SSE 单凭证撤销和全量停用。两库通过 Chromium 和 CLI 管理流程、共用合同各五项与真实 Runner 各六项。TypeScript 和 Rust SDK 通过真实 HTTP 合同。 [复现命令与构建指纹](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-独立凭证验收)

### Agent 多项目授权

SQLite SQL 041 与 PostgreSQL SQL 019 验证同一 Agent 以不同 Token 分别执行和审核，真实批准第二项目的工作，旧授权版本冲突及撤销后 SSE 关闭。其他项目仍可使用原 Token 接收事件。两库通过 Chromium、CLI、共用存储合同各五项及真实 Runner 各六项。 [复现命令与构建指纹](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-多项目授权验收)

### 指定任务的资源和动作级授权

SQLite SQL 042 和 PostgreSQL SQL 020 使用受限 Token 验证同一任务的 REST 读取和 MCP 编辑。编辑回执不含原任务描述。撤销在途 Token 后更新无法提交。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定任务的资源和动作级授权)

### 指定任务的生命周期授权

SQLite 和 PostgreSQL 双 Hub 通过指定任务的领单、主动释放、续租、快照、恢复换代、交接和独立审核。实际 stdio 进程续租，旧代次被拒。两库用 Chromium 签发任务级 Token，并完成各 5 项存储合同和 6 项真实 Runner 回归。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定任务的生命周期授权)

### 指定文档的版本与通道授权

SQLite 042 与 PostgreSQL 021 已验证项目、变更、任务文档，支持并发追加修订、指定版本的独立 Token 和任务文档的租约校验。PostgreSQL 旧 OpenSpec 密文升级后可以回读，迁移审计核对文档外键。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定文档的版本与通道授权)

### 指定记忆的私有权限、租约与版本

SQLite SQL 042 与 PostgreSQL SQL 022 分别用双 Hub 验证精确版本授权、Agent 私有记忆、任务租约、软删除、回执重放及撤销。PostgreSQL 真库审计检出缺失的修订外键，SQL 查询验证样本正文密文。两库共用合同各 5 通过、0 失败、0 跳过。 [验收细节与命令](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#指定记忆的私有权限租约与版本)

### 团队记忆目录、搜索与导出

SQLite SQL 042 和 PostgreSQL SQL 022 双实例验证记忆目录换机续页、授权搜索、JSONL/Markdown 导出、2 MiB 页边界及撤权。PostgreSQL 使用两个同名项目的租户验证记忆隔离、凭证和游标。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#团队记忆目录搜索与导出)

### PostgreSQL SQL 023 工作区文件同步与冲突审批

同一构建在 SQLite SQL 042 和 PostgreSQL SQL 023 用真实 CLI 和双 Hub 恢复五类文件，验证分叉审批、历史读取、删除状态、回执和 Owner 权限。SQL 023 保留旧账本与密文，启动审计检出缺失的观察版本外键。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-023-工作区文件同步与冲突审批)

### PostgreSQL SQL 024 工作区文件版本保留

真库双 Hub 验证 Owner 固定版本、预览、分批和并发清理，保护待审与历史冲突引用及软删除边界。清理旧基准后仍可接受长期离线工作区的候选并审批。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-024-工作区文件版本保留)

### PostgreSQL 图谱清理与备份协调

双 Hub 验证 3 个过期未引用对象和文件修订清理，4 个提交仍可查询。同库读、发布和真实归档复制各自保护活跃对象，忙时清理返回 409。备份在取得锁后才固定快照。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-图谱清理与备份协调)

### PostgreSQL SQL 025 持久记忆检索与重建

真库验证中文子串、跨实例追赶与进程重启、丢失投影后的精确检索、Owner 重建、不同密钥回退及撤权。SQL 025 将旧修订登记到持久 outbox，并对能力所需的触发器及 GIN 索引做启动审计。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-025-持久记忆检索与重建)

### PostgreSQL SQL 026 团队规则发布与生效

真库验证两实例共享草稿和不可变发布。固定项目留在第 1 版，跟随项目收到第 2 版。Agent 通过 REST、MCP 和 CLI 读取生效规则，续租和恢复提示新摘要。SQL 026 升级保留旧账本，启动审计拒绝缺失固定发布外键。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-026-团队规则发布与生效)

### PostgreSQL SQL 027 规则委托与覆盖

双 Hub 验证 Planner 草稿和项目覆盖的对象及通道授权、主凭证轮换、独立 Token 隔离和在途撤权。项目模板变量版本化，仓库覆盖在对应仓库生效。SQL 027 保留旧发布固定项和账本。 [复验入口及证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-027-规则委托与覆盖)

### PostgreSQL SQL 028 团队规则工作区回执

双 Hub、真实 CLI 和 Chromium 验证同名机器下的不同工作区独立确认。发布后两处提醒依次清除。并发同键回执重放成功，过期摘要与跨项目查询被拒。Owner、Planner、Reader 在团队 MUI 规则页复验通过。 [复验命令和证据](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-sql-028-团队规则工作区回执)

### Token 通道与 stdio 续租

SQLite SQL 040 和 PostgreSQL SQL 018 验证 REST 与 MCP 双向访问拒绝，以及 MCP 专用 Token 通过真实 stdio 子进程领单和后台续租。SQLite 在 1:120 缩时测试运行 60.191 秒，观察到 12 次续租。无续租任务在等效 31 分钟以内回收。 [复现命令与构建指纹](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#token-通道与-stdio-续租验收)

### MCP 会话与任务快照版本

2026-12-01（北京时间）。当前 Hub 二进制 SHA-256 为 `62c7ba80ad77d21091fb4078c7ba50f0a53b14a6ebdd4991492e1129faa0b2b6`。SQLite SQL 24 SHA-256 为 `dc3ce5089775987d98eaec8a2b855e1940a2d571d657bba844f79dd5a7eb50a9`。

| 验收 | 实测结果 |
| --- | --- |
| HTTP 与权限 | 初始化返回会话指引和资源能力。只读成员看到自己的规则版本，跨项目 URI、无效 URI 变体和撤销后的缓存资源被拒。Owner 可创建项目及发布规则，只读身份不能调用这些写工具。 |
| stdio 动态发现 | 实际子进程转发提示、资源和 URI 模板。角色降权后原会话的提示和工具均移除领单能力，仍可读取授权规则。 |
| 接力与升级 | 新快照保留两个版本，摘要分页可读早期版本。恢复提示展示当前分支及代次检查指引，敏感字样脱敏。SQL 23 的既有快照回填为第一版，原作者、时间和内容保留。 |
| 回归 | SQL 9 的 17 项旧工具兼容性、SQL 24 双进程合同五项、Chromium 向导与看板、真实 Runner 和两个 SDK 的现场合同均通过。 |

[复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mcp-会话提示与快照历史)

### 记忆工具与软删除

2026-12-01（北京时间）。当前二进制 SHA-256 为 `00421d887101c826be9f4f03ced5d921090b42b3d24fdd850fad1b856a90febe`。SQLite SQL 25 的迁移 SHA-256 为 `4b1eafd6624de2d10528abe8ad17bfa1667798c320c25eea69f377eacd28b411`。

| 验收 | 实测结果 |
| --- | --- |
| 查询与导出 | MCP 精确读取第 1 版及最新版本。其他 Agent 的私有记忆和列表游标复用被拒。REST 从两页完整导出九条大记录，未重复。 |
| 软删除 | 删除截止版本从读取、历史、搜索、列表和导出消失。原版本仍保存在迁移库中。审计事件注入失败时删除标记和回执均回滚。 |
| 并发与重放 | 带版本重建后读取第 3 版。旧请求回放返回原删除结果，旧内容仍不可读。无版本写不能覆盖重建后的记录。 |
| 文件和回归 | 界定 Owner 的五类文件操作。真实双机恢复哈希一致，路径穿越测试被拒。SQLite 双进程合同五组通过，真实 Runner 和两 SDK 回归通过。 |

[复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#记忆版本导出与软删除)

### SQL 25 双机接力与缩时复验

2026-12-01（北京时间）。两个独立的 Apple Silicon Mac 通过 SSH 转发连接隔离 Hub。两端二进制 SHA-256 一致，为 `00421d887101c826be9f4f03ced5d921090b42b3d24fdd850fad1b856a90febe`。

| 验收 | 当前构建实测 |
| --- | --- |
| 两台实机并发领单 | A 领取 `1.1`，B 领取 `2.1`，两项任务和执行身份均不同。 |
| 实机接力与审批 | A 掉线后 B 用 20.271 秒接手。旧租约写入返回 `409 LEASE_LOST`。Owner 批准代次 2 后，实际 Git diff 只勾选 `tasks.md` 的 `1.1`。 |
| 跨机备份恢复 | 5 类文件 SHA-256 一致，均保留两个版本。冲突时保留本地原件并产生恢复副本。 |
| 默认配置核对 | 当前 CLI 显示租约 30 分钟、扫描 30 秒、stdio 心跳 10 分钟。默认心跳虚拟时钟覆盖 2 小时及空闲停止。 |
| 缩时进程测试 | 1:120 缩时配置为 15 秒、250 毫秒和 5 秒。15.156 秒回收到待办并写系统说明。60.018 秒观察到 12 次持续续租，租约代次保持一致。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#双机接力与租约计时)

### SQL 31 双机记忆同步

2026-12-01（北京时间）。两个独立的 Apple Silicon Mac 通过 SSH 转发连接隔离 Hub。两端运行的 Hub CLI SHA-256 为 `04c98339305a7297ae1a8c285e163de25b29221c3c08e057e7c81326889d4a0c`。SQL 31 脚本 SHA-256 为 `961a6cdd30f00238e0d00db80a82a07beb8f4298afbbcb30ce8563360ed3e803`。

- 五类文件在两个物理工作区恢复后哈希一致。Hub 停止期间第二台机器继续编辑。Hub 重启后 1.042 秒第一台收到第 2 版。
- 两台机器各自编辑第 2 版，Hub 保留先发布的第 3 版，记录另一份冲突。过期审批返回 409。合并后两机收到第 4 版，SHA-256 为 `97056515d568dcd1289c122186d939d8d29ce98fbe9c538b4c95ff38c72feaa8`。Hub 再次重启后可重放原审批回执。
- SQLite SQL 30 到 31 升级保留旧版本和原迁移历史。独立 Hub 连接可重放冲突回执。临时双进程 SQLite 3.51.2 存储合同 5 项通过。

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-31-工作区记忆同步与冲突审批)

### SQL 32 文档和导入原文加密

2026-12-01（北京时间）。实际 Hub 二进制 SHA-256 为 `5b137fa5bc57e951ce82faec9c5647b5738cfc94d1d49b4c88d6ad715fa412ee`。`db-status` 记录 SQL 32 文件 `032_document_content_encryption.sql`，SHA-256 为 `b49666977ec816dc51e8286fe89492b8407d40edd1e22b66910811db43cb0b77`。

- 真实进程验证文档 REST 写入、读取和凭证拒绝。SQLite 行为密文。启动使用相同 ID 的错误密钥后，进程退出，未宣布监听地址。
- 旧库迁移处理历史文档、暂存文件和预览原文。恢复时加载原密钥，轮换后验证两份版本。跨版本替换密文导致认证失败。
- SQLite 3.51.2 的双进程存储合同全部五项通过。 [OpenSpec 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-32-文档和-openspec-原文保护)

### SQL 33 记忆正文与冲突候选加密

2026-12-01（北京时间）。Hub 二进制 SHA-256 为 `ecd58e8e242b8f3c1c3a7da7b0031c666a448d1facfa9cd9308c85ae050e7a86`。`db-status` 记录 `033_memory_content_encryption.sql` 的 SHA-256 为 `6c8fae4f5a3994fb5c9aa1ea2fb923cd20d7647ee09d954aa1e6e8371ad09da1`。

- SQL 32 进程保存项目记忆、两版工作区文件和一次冲突。SQL 33 进程升级后读回历史内容、完成审批并发布文件第 3 版。五条历史和新写记录均为密文。数据库与 WAL 中的已知内容明文扫描为空。
- 授权只读凭证可通过 REST 搜索共享记忆，访问文件冲突返回 403。撤权后同一凭证再搜索返回 401。恢复历史、导出、软删除、敏感字段脱敏以及 MCP 冲突审批通过回归。
- SQLite 3.51.2 双进程存储合同 5 通过、0 失败、0 跳过。 [OpenSpec 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-33-记忆正文与冲突候选保护)

### SQL 34 代码图谱 Blob 加密

2026-12-01（北京时间）。Hub 二进制 SHA-256 为 `06557238acaabc3c0f919ebf15b895fd6b7dcf08c0020e9b12566a9ea6711e89`。`db-status` 记录 `034_graph_blob_encryption.sql` 的 SHA-256 为 `fd8fdd45ca7a28b65b0054c63892d51f7e23120f1ca20b3ed84c41824c9dc9dc`。

- SQL 33 发布两个分支快照。SQL 34 启动后仍返回原快照 ID、分支提交和内容 SHA-256，两个已纳管图谱对象改用密文存储。旧格式和密文格式备份均恢复成功。
- 实际 CodeGraph 1.5.0 在两个 Git 分支生成不同调用关系。授权 MCP 查询保留分支隔离，主分支推进及旧提交查询通过。升级中断恢复、对象修复和损坏备份拒绝通过回归。
- SQLite 3.51.2 双进程存储合同全部五项通过。 [OpenSpec 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-34-图谱-blob-加密与备份恢复)

### SQL 35–36 检索重建与保留清理

2026-12-01（北京时间）。Hub SHA-256 为 `76ce473667d3f0c532601ccbcdac08411df0560e648f9a3d78cbeee6e0ca5401`。`035_memory_search_outbox.sql` 的 SHA-256 为 `a7862acea6a434daa27165761fda436dba43a9d4bbbfdf7a607ff03a0e19cce3`。`036_knowledge_retention.sql` 的 SHA-256 为 `c7aac9951e45c09e6a06d60e42e272fe83f7ea74bbb86fab41a81b33e71c4c0c`。

- SQL 34 旧库在 SQL 36 启动后读回。两个实际 Hub 验证新增版本、软删除追赶、Owner 重建和进程重启查回。中文短词另经 Go 回归验证。SQLite 数据库和 WAL 中的夹具明文扫描为空。
- 实际 CLI 预览与应用各匹配一个过期版本和一个无引用对象。固定版本和当前版本保留。独立存储连接回归验证冲突引用、已发布图谱和备份保护。
- 双进程存储合同 5 通过、0 失败、0 跳过。 [OpenSpec 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sql-3536-检索重建与保留清理)

### 规则集发布与三端托管区块

2026-12-01（北京时间）。SQLite 3.51.2 的 SQL 26 迁移 SHA-256 为 `c17f05fd215a3f126aec88d87a551df4ef794d85454cc5c482c9c899f1fc4700`。本机验收的 Hub 二进制 SHA-256 为 `1c13383a8a0f68dc2e1b092ab3fda5547575853fb3b695e0613528db5f8d05fb`。

| 验收 | 当前结果 |
| --- | --- |
| 发布与固定 | 两项目共享一组文件。发布第 2 版时仅跟随项目更新。固定项目保留第 1 版，只读 Agent 可查授权的发布并被拒绝读取草稿。 |
| 合并与覆盖 | 全局、项目、仓库和目标客户端有固定顺序。项目覆盖移除旧块，指定仓库覆盖追加内容，同项目的另一仓库不受该覆盖影响。 |
| 工作区文件 | `AGENTS.md`、`CLAUDE.md`、`.cursor/rules/mantis.mdc` 实际写入并复查。diff 和 dry-run 保持原字节。同期测试复验 CRLF、块外文字、原权限、块内冲突和明确强制替换。 |
| SQL 账本与发布原子性 | SQL 25 升级到 26 保留前 25 条审计与旧版规则固定。拒绝写发布审计时无有效新规则，重试后发布第 1 版并返回稳定回执。 |
| 回归 | Hub 全量 race 集成、构建、vet、lint、格式均通过。当前 SQL 26 的双进程存储合同 5 组通过。真实终端 Runner 从 Hub 执行到审核通过，Rust 与 TypeScript SDK 现场 HTTP 合同通过。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#规则集发布与托管区块)

### SQL 27 规则模板、任务标签与并发启动

2026-12-01（北京时间）。SQL 27 迁移 SHA-256 为 `b97a2f1394ccb5f1f4772a31a087cc67bbe9b54286326e5b844b6f016d8ba660`。最终存储合同二进制 SHA-256 为 `0cc12c53b1bb863268a0319d2bd22ae2eefc48b23efb02c45ad3f611e1286909`。

| 验收 | 实测结果 |
| --- | --- |
| 严格变量 | 项目值覆盖发布默认值。缺少受限分支变量时 REST 返回 422，MCP 返回 `RULE_TEMPLATE`。增加对应 ref 授权后，同一 Agent 渲染成功。 |
| 现场 Hub 与 stdio | 实际 `-public-url` 出现在渲染结果中。固定项目保留第 1 版默认值，跟随项目使用第 2 版。同键异参被拒后，真实 stdio 仍取得已发布的任务规则。 |
| 匹配和设置 | 规则读取与任务恢复根据已保存标签选择任务块。使用其他项目的任务 ID 返回 `NOT_FOUND`。只读规则集目录和三个静态工作区文件都省略任务块。 |
| 旧库升级 | SQL 26 的规则正文、固定值、旧发布回执和 26 条迁移历史保持一致，旧 `{{ braces }}` 仍以字面显示。 |
| 并发启动 | 修复前八实例报 `SQLITE_BUSY`。修复后只读审计与写事务并行，空库和旧库分别通过四轮并发启动，迁移只记录一次。当前最终二进制的双进程存储合同 5 组通过。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#严格规则模板与任务标签)

### SQL 28 客户端路径规则与同步清单

2026-12-01（北京时间）。SQL 28 迁移 SHA-256 为 `452eade84d24ca60fab8959cede2182bb71a86545d4b355d9a3c3d9351079b7f`。最终 Hub 二进制 SHA-256 为 `159126bb4f9ebf9b6054d62a4f0174c9bfa821d38548a886e4e8ae9c77ba150a`。

| 验收 | 实测结果 |
| --- | --- |
| 三端路径下发 | Codex 含路径说明。Claude `paths` 与 Cursor `globs` 通过 YAML 回读。条件正文不会进入两端通用根规则。 |
| 作用方式 | Cursor 四种输出格式通过工作区测试。Claude 导入模式可切回内联模式，并清理受管的旧导入文件。 |
| MCP 与 CLI | MCP 读取既有合并预览及发布来源。真实 CLI 的 diff、sync、status 和 REST 返回匹配的文件清单摘要。 |
| 冲突与清理 | CRLF 转换保留同步状态。局部修改的旧文件在预检被拦截。恢复后移除原生成文件，手写文件字节原样保留。 |
| 回归 | SQL 28 双进程存储合同 5 组通过。真实终端 Runner 与 Rust、TypeScript SDK 回归通过。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#多客户端路径规则和托管文件清理)

### SQL 29 工作区规则同步回执

2026-12-01（北京时间）。SQL 29 迁移 SHA-256 为 `9490f36ca59273f8ae5c82af23ed2f8261a970250d14f85a8509e9c33189ba3e`。最终 Hub 二进制 SHA-256 为 `72fcd18a62d4bb47ed552b31244fbb15537a882b69b9a41afcc3858f9c0bde46`。

| 验收 | 实测结果 |
| --- | --- |
| 磁盘读回 | CLI 在回执发送前写入并核对托管文件。diff 和 status 无上报，原清单重复同步保留文件 inode 和回执版本。 |
| 重启和过期 | 真实进程中同机器的两个工作区独立领取回执。发布后两处过期，只刷新一处。重启 Hub 后，两处状态与原回执可以分别查询。 |
| 失败与重放 | 提交完成后丢失 HTTP 响应，CLI 重放原 ID，数据库只留一个版本。旧的清单和同键异参分别返回 `VERSION_CONFLICT` 与 `CONFLICT`。 |
| 授权 | 跨项目查询被拒。Agent 只看自己的回执。只读凭证能写本机托管文件，请求上报时被拒。 |
| 隐私和回归 | 回执只传机器名和工作区摘要。SQL 29 的 SQLite 双进程存储合同 5 组通过。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#工作区规则同步回执)

### SQL 30 Planner 规则授权与变更提醒

2026-12-01（北京时间）。SQL 30 迁移 SHA-256 为 `8a04863ed0fd9e30ce508a228890d381f291f8b7bb7be2cba5cedcc5f828b4bf`。验收二进制 SHA-256 为 `051addd3112fa0fe90c549a8cd589eb1cbc99db5be6e7b09465de9c0e279f976`。

| 验收 | 实测结果 |
| --- | --- |
| 授权与升级 | SQL 29 数据升级保留审计和现有权限。指定对象的 MCP 草稿及 REST 覆盖授权按通道隔离。撤权和凭证轮换通过当前会话及存储检查。 |
| 工作区过期提醒 | 两个 Hub 进程与 Chromium 验证发布后自动提示，真实 CLI 更新 `AGENTS.md` 并回报后清除。只读 Agent 的浏览器未显示其他工作区回执。 |
| 任务会话 | MCP HTTP 验证恢复、领单重放与心跳比较。stdio 子进程验证恢复状态转发。规则模板失败时续租仍生效。 |
| 存储 | SQLite 3.51.2 / SQL 30 双进程黑盒合同 5 组通过。 |
| 构建回归 | Hub 全量 Go race 集成测试、构建和 lint 通过。真实终端 Runner 和 Rust、TypeScript SDK 的 HTTP 合同通过。Rust SDK 的 WASM 目标通过编译检查。 |

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#planner-规则授权与会话提醒)

### MUI 规则集编辑与项目配置

2026-12-01（北京时间）。Hub 二进制 SHA-256 为 `85b9e219251507949578397ab8455d7e64aac0d7dd546aae29c4108e117c50c4`。浏览器入口 JS SHA-256 为 `eb7cc9d0993e1aa75090e8d2c71adaf7f49caafc620121928164d182ea93fa09`。桌面包签名后的 Hub SHA-256 为 `e7676cea517878cea38a33dc96f70d67d252a4cac283d7b620aa2378d1ce68e9`。SQLite 继续使用 SQL 30。

- Chromium 双进程验收通过。测试覆盖新建规则集、Markdown 草稿、发布、固定及跟随、优先级、移除引用、项目模板与仓库覆盖、版本对比、只读身份隔离及 Planner 撤权后的自动刷新。
- Go 权限及写入测试复验 REST 与 MCP 通道隔离、过期草稿和引用冲突、发布重放。全量 Go race integration、vet、lint 和 Web 构建通过。
- macOS 调试包通过签名完整性检查。隔离启动实际 WebView 与包内 Hub，规则发布和固定配置重启后仍存在。桌面 Rust 三项测试通过。
- 当前 Hub 通过 SQLite 双进程五组存储合同、真实终端 Runner 和 Rust、TypeScript HTTP 合同回归。

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mui-规则管理验收)

### macOS 钥匙串与只读离线界面

2026-12-01（北京时间）。macOS 调试包签名后的主程序 SHA-256 为 `4f6d0cf337b571515a0d904dee4aecf3b698f9420d62ee37486b881f9ce94d6c`。浏览器入口 JS SHA-256 为 `7d4de3832a23ba00c8570fb78b343ccef8d4348f22260379e1ad2e5a33a13cde`。应用包启动原生 WebView 与包内 Go Hub，使用本机 SQLite SQL 30。

- 实际 Keychain 迁移保留了原权限。临时测试凭证写入后原文件消失，重启后继续使用原 Token 查询项目，测试项已从钥匙串清理。
- Rust 五项测试通过，覆盖本地桥接、迁移失败保护、团队地址格式与配置恢复等边界。
- Chromium 双 Hub 测试通过。Owner 离线时显示只读快照并关闭新建项目对话框，连接恢复后补回新任务。另行保留撤销授权后清除内容的测试。

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#桌面凭证和离线验收)

### macOS 托盘、项目订阅与通知去重

2026-12-01（北京时间）。桌面包主程序 SHA-256 为 `e2d6c444544a9f2513537218044f2ecb3134a43e85da8637840dd0072ae5261c`，签名后的包内 Hub SHA-256 为 `e7676cea517878cea38a33dc96f70d67d252a4cac283d7b620aa2378d1ce68e9`。原生应用使用独立本地 SQLite 数据目录。

| 验收项 | 观测 |
| --- | --- |
| 托盘 | 实际更新菜单和标题后记录计数，复验待审核、进行中及 Agent Presence。 |
| 项目订阅 | 订阅项目各提交一次新审核、租约过期及重试上限阻塞摘要，其他项目保持静默。 |
| 重启和退订 | 已确认的水位跨进程保留。退订后仍刷新托盘，新增任务无系统提交。过期订阅版本在 Rust 竞争测试中被拒绝。 |
| macOS 系统横幅 | 2026-12-01 的 `usernoted` 记录接收通知请求及权限拒绝。 |

2026-12-02 复验 SQL 37 应用包。桌面主程序 SHA-256 为 `9b74a5fa9a8e017a4a4c999862f64f8b39e22a3c1b527f46d6498d38567738df`。包内 Hub SHA-256 为 `2843e315e7392bb5bb38336635caf83f05299a7b25db4a01c4d2b69d5eff3c81`。真实应用提交新审核、租约过期和待批准注册三条通知，`usernoted` 记录三条 `Presenting`。相同项目重启后去重。仅系统 PATH 下重新通过钥匙串、WebView、Owner 鉴权和数据恢复检查。Chromium 离线与恢复复验通过。

[OpenSpec 复验入口](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#桌面托盘与通知验收)

## PostgreSQL 租户与项目隔离矩阵

真实 PostgreSQL 与 Chromium 覆盖两个租户的四个项目。MCP、Web、SSE、审计、搜索、导出、加密图谱及 Runner 绑定均验证正向访问和越界拒绝。错误绑定未发起 Runner 调用，四个合法运行分别关联原任务并进入审核。 [复现与验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-团队租户与项目隔离)

## Hub 项目机器人通知中继

2026-12-02（北京时间）。真实 Hub 进程连接 SQLite 或 PostgreSQL 16.15。PostgreSQL 测试连接使用 `verify-full` 和 TLS 1.3。执行平台使用正式 HTTP 路由、隔离 SQLite 数据库和测试通知接收端。每个 Hub 后端都提交任务并进入审核，平台写入投递后注入响应丢失，中继新进程重放后得到原回执。完成后两次 HTTP 请求分别是入队及重放，数据库仅有一条 `sent` 记录及平台回执时间，测试接收端仅收到一条摘要。

单独复验了错误身份和跨项目请求、接收方变化、不确定送达以及账本归档后的去重。当前阶段还需真实企业机器人送达证据。

2026-12-05 复验接收人配置与队列写入的事务。配置切换后，尚未开始发送的通知按管理员选择迁移或取消。结果未知的通知保留原接收人、发送键、代次及首次发送时间，进入待核对状态。试发期间刚入队的通知会在保存时再次检查。 [配置切换验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#通知接收人切换与送达对账)

2026-12-06 复验配置和接收人绑定查询故障。平台保留原投递，恢复后由工作进程接手。中继在入队后丢失应答时仍使用原事件坐标。测试通过缩时租约触发接手，验证一条平台收据和一次接收端调用。 [投递恢复验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#通知配置读取故障与投递恢复)

```sh
hub_fixture="$(mktemp -d)"
(cd mantis && go build -o "$hub_fixture/mantis-hub" ./cmd/mantis-hub)
MANTIS_TEST_HUB_BINARY="$hub_fixture/mantis-hub" \
  go test ./internal/httpapi -run 'TestHubNotificationRelay_|TestHubEventNotice_' -count=1 -v
go test ./internal/notification -run 'TestHubEventNotice_' -count=1 -v
(cd mantis && go test ./cmd/mantis-hub ./hub -run 'TestNotificationRelay_|TestProjectEventStream_' -count=1 -v)
```

加入 PostgreSQL 时，为同一条平台路由测试命令设置 `MANTIS_TEST_HUB_RELAY_POSTGRES_DSN`。使用新建的 `mantis_test_*` 数据库、`sslmode=verify-full` 及用于验证测试实例的证书。

[OpenSpec 验收矩阵](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#项目机器人通知回执)

## 显式任务笔记回执与跨库往返

2026-12-02（北京时间）。SQLite 在真实事务完成后取消响应，Hub 返回 `COMMIT_UNKNOWN`。同一个 `request_id` 被两次重放，仍返回初次笔记结果。不同参数复用键被拒。省略键时仍能追加独立笔记。 Agent 在有效租约下首次写入会续租。重放保持原期限，撤销凭证后拒绝重放。

PostgreSQL 16.15 使用 TLS 1.3 和 `verify-full`。本轮从 SQLite 冻结、备份、暂存并激活 PostgreSQL。核对 SQLite 原回执后，在 PostgreSQL 写第二条笔记。向回执写入注入失败，没有新增项目事件。两种回执随 PostgreSQL 反向冻结、封存和 SQLite 接写恢复。最终只有两条成功的笔记事件。SQL 039 升级保留 SQL 038 的迁移记录，启动审计能发现约束缺失。

```sh
(cd mantis && go test ./hub -run '^TestAddTaskNote_' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd sdk/rust && cargo test --locked note_retry_uses_the_original_request_id_on_the_wire)
```

为第二条命令设置 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN`，其目标为本机新建的 `mantis_test_note_*` 数据库，连接须使用 `sslmode=verify-full`。PostgreSQL CI 脚本创建隔离库并调用同一测试。 本机脚本的迁移、回执及运行时测试已通过。末段遇到临时磁盘空间不足，恢复后使用同一代码在隔离库重跑 Node 双向切换和 Go 竞态回放，两项均通过。

[OpenSpec 验收矩阵](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#显式任务笔记回执)

## 任务检查点回执与跨库往返

2026-12-02（北京时间）。SQLite 使用真实 WAL 数据库注入提交后断连。客户端重放同一命令得到初次保存的检查点和期限。原命令异参重放被拒。旧调用无请求键时仍可正常写入。保存第二版后重放第一版，当前检查点、租约期限和两条历史记录保持不变。

PostgreSQL 16.15 使用 TLS 1.3 和 `verify-full`。双向切换测试在 SQLite 保存第一份检查点、释放租约并冻结。PostgreSQL 激活后重放第一份回执，旧租约尝试新写入返回 `LEASE_LOST`。重新领单后保存 PostgreSQL 原生检查点，再注入回执失败。失败没有改变当前检查点、租约或项目事件。冻结 PostgreSQL 并激活 SQLite 后，两端的原请求都可重放，历史仍为两版。

SQL 040 升级回归验证 SQL 039 账本保持一致。审计拒绝带 SQL 039 类型约束的 SQL 040 实例。Rust SDK 的本地 HTTP 夹具核对 `request_id`、`lease_generation` 和检查点内容。

```sh
(cd mantis && go test ./hub -run '^TestSaveSnapshot_Replays' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd sdk/rust && cargo test --locked checkpoint_retry_keeps_the_request_and_lease_generation)
```

跨库测试通过 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN` 接入本机新建的隔离 TLS 测试库。完整 PostgreSQL 验收脚本会创建该环境。 同一构建通过 PostgreSQL 全量脚本和该检查点往返用例的独立竞态运行。

[OpenSpec 检查点验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#任务检查点回执)

## 显式心跳与进度回执

2026-12-02（北京时间）。SQLite 在真实数据库提交后注入连接中断和取消。使用同一 `request_id` 重放，虚拟时钟已跨过 10 分钟进度节流窗口，存储中的原租约期限和一条进度笔记保持不变。改动进度文本并复用原键返回 `CONFLICT`。新键可更新租约并追加下一条进度。MCP 重放保留原续租期限，并读取当前规则模板错误。

PostgreSQL 16.15 使用 TLS 1.3 和 `sslmode=verify-full`。测试先冻结 SQLite，再激活 PostgreSQL，最后从 PostgreSQL 切回 SQLite。原 SQLite 回执与 PostgreSQL 原生回执均可重放。向 PostgreSQL 回执命令注入失败时，适用的续租、在线设备和进度笔记都回滚。恢复后重放只拿到首次提交结果。SQL 041 保留 SQL 040 迁移账本，启动审计拒绝缺少新增类型的结构。Rust SDK 请求内容通过本地 HTTP 夹具核对。

```sh
(cd mantis && go test ./hub -run '^Test(HeartbeatWithProgress_Replays|MCPSession_ClaimAndHeartbeat)' -count=1 -v)
(cd mantis && go test -race -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd sdk/rust && cargo test --locked heartbeat_retry_keeps_the_id_and_optional_rule_baseline)
```

真库环境使用 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN`，由 `e2e/mantis/postgres-schema.sh` 创建。 SQLite 的活跃租约校验、期限更新、检查点历史写入和进度节流查询已移入适配器。领域服务继续管理权限、事务范围及回执。 最终构建通过 Go 全量测试及 PostgreSQL 脚本，覆盖 SQL 041、竞态回归和跨库恢复。

[OpenSpec 心跳验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#心跳与进度回执)

## Agent 注册审批回执

2026-12-02（北京时间）。SQLite 真实事务提交后注入连接中断，Hub 将结果分类为 `COMMIT_UNKNOWN`。同一 `request_id` 可返回原批准回执，即使申请人随后已领取凭证。改变决定后复用同键返回 `CONFLICT`。已领取状态保持，审批项目事件只有一条。

隔离 PostgreSQL 16.15 使用 TLS 和 `verify-full`。SQLite 原批准回执可在 PostgreSQL 重放。给 PostgreSQL 注入回执写入失败时，待审批状态和审批事件一起回滚。随后正常拒绝该待审批申请。再切回 SQLite，两端的原始回执均可重放。沿用两端现有命令回执表，PostgreSQL 账本保持 SQL 041。

真实 Chromium 分别丢弃 SQLite 和 PostgreSQL Hub 已批准的响应。对话框仍可重试。两次 TypeScript SDK 请求使用同一 ID。申请人领证后，CLI 使用该键返回原批准结果，界面仍显示已领取。 Go 全量测试、TypeScript SDK 测试、Web 构建和含 Chromium 的 PostgreSQL 完整回归均通过。

```sh
(cd mantis && go test ./hub -run '^(TestDecideRegistration_Replays|TestApprovalEnrollment)' -count=1 -v)
(cd mantis && go test -race -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd packages/mantis-sdk && npm test)
```

[OpenSpec 注册审批验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-注册审批回执)

## Agent 注册申请提交回执

2026-12-02（北京时间）。SQLite 在真实提交后注入连接中断。原注册码已经消费，项目收件箱只有一条待审批申请和一条事件。用同一请求标识和原登记证明可以在注册码到期后取回原编号。错误证明或新的申请键被拒绝。原证明配合同一键改名返回 `CONFLICT`。

PostgreSQL 16.15 通过 TLS 1.3 连接。向回执写入注入故障后，仍只有原 SQLite 申请，注册码可以用于下一次正常提交。两个并发请求共享一次成功消费和同一个申请编号。SQLite → PostgreSQL → SQLite 往返后，两端的原始申请编号均可取回。两端沿用现有命令回执表，回执持久化时存储注册码与证明的摘要，业务响应只有申请编号。 两种后端均通过实际 CLI 和 Chromium 联调，CLI 复用同一键提交两次，返回同一编号并继续完成审批和领证。 最终代码通过 Go 全量测试、构建、检查和含 Chromium 的 PostgreSQL 完整回归。

```sh
(cd mantis && go test ./hub -run '^TestBeginRegistration_Reconciles' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
```

真库往返使用 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN` 指向隔离的 TLS 测试库。完整的 `e2e/mantis/postgres-schema.sh` 会自动建立所需环境。

[OpenSpec 注册申请验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-注册申请提交回执)

## Agent 直接入驻回执

客户端首次提交前保存请求 ID 和随机证明。提交后响应丢失时，原请求可以恢复仍有效的首枚凭证。 [直接入驻回执验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#直接入驻回执与跨库验收)

## Agent 注册领证回执

2026-12-02（北京时间）。`TestClaimRegistration_ReconcilesLostReplyAndRejectsRetiredCredentials` 首次运行时在真实 SQLite 事务提交后只收到 `unexpected EOF`。修正后返回 `COMMIT_UNKNOWN`，响应无凭证。拿原证明与请求 ID 重试得到原凭证和原到期时间，只有一条领取事件。错误证明、改变请求 ID 和登记到期都被拒绝。轮换宽限内，旧凭证仍可认证，旧领证请求返回冲突。回执正文中的凭证受 AES-GCM 保护。

PostgreSQL 16.15 使用 TLS 1.3 和 `verify-full`。注入回执表约束故障后，没有新增 Agent 和领取事件，登记仍为已批准。之后能正常领证。SQLite 与 PostgreSQL 签发的加密回执在正反向切换后均可恢复。对迁回 SQLite 的 Agent 撤销后，旧请求无法再取回凭证。功能复用现有命令回执表。

SQLite 与 PostgreSQL 均通过真实 Chromium 和 CLI 联调。浏览器批准申请，CLI 连续使用原请求 ID 获取同一凭证和到期时间，随后验证宽限内拒绝取回上一代凭证。Go 全量测试、构建、静态检查和含竞态检查的 PostgreSQL 完整迁移回归通过。

```sh
(cd mantis && go test ./hub -run '^TestClaimRegistration_Reconciles' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
node e2e/mantis/hub-registration-ui.mjs "$HUB_BIN" "$WEB_DIR"
MANTIS_VERIFY_POSTGRES_WEB_DIR="$WEB_DIR" bash e2e/mantis/postgres-schema.sh
```

第二条命令通过 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN` 连接隔离的 PostgreSQL TLS 验收库。完整脚本会建立该环境。`HUB_BIN` 为编译出的 CLI 路径，`WEB_DIR` 为管理界面的构建目录。

[OpenSpec Agent 领证验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-注册领证回执)

## Agent 凭证续期回执

2026-12-02（北京时间）。`TestRenewCredentials_ReconcilesLostReplyWithoutExtendingAgain` 在真实 SQLite 提交后注入断连。红灯时返回 `unexpected EOF`。调整后返回 `COMMIT_UNKNOWN`。服务时钟前进一小时后用原请求 ID 重试，仍返回第一次续期的到期时间与代次。数据库只记录一次续期事件。更改有效期后复用同一键返回 `CONFLICT`。普通 Agent 重放此键返回 `FORBIDDEN`。

PostgreSQL 16.15 通过 TLS 1.3 和 `verify-full` 验收。回执表的约束故障使凭证期限及续期事件一起回滚。切换后可以用原续期请求 ID 重放 SQLite 及 PostgreSQL 原生回执。共用两端既有的命令回执表。

实际 Chromium 运行 SQLite 和 PostgreSQL 两套管理台场景。首次续期在 Hub 提交后丢弃响应。重试前后使用同一个请求 ID，CLI 取回的凭证元数据与首次响应完全一致。Go 全量测试、构建、静态检查、Web 构建和含竞态检查的 PostgreSQL 完整迁移回归通过。TypeScript SDK 的常规测试通过。独立的 TypeScript HTTP 合同用例需要显式配置环境，本轮通过真实浏览器联调实际运行修改的 SDK 调用。

```sh
(cd mantis && go test ./hub -run '^TestRenewCredentials_Reconciles' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd packages/mantis-sdk && npm test)
node e2e/mantis/hub-registration-ui.mjs "$HUB_BIN" "$WEB_DIR"
MANTIS_VERIFY_POSTGRES_WEB_DIR="$WEB_DIR" bash e2e/mantis/postgres-schema.sh
```

目标 PostgreSQL 集成测试使用 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN` 指向隔离的 PostgreSQL TLS 测试库。完整脚本自动建立测试环境。`HUB_BIN` 为编译出的 CLI，`WEB_DIR` 为管理界面构建目录。

[OpenSpec 续期验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-凭证续期回执)

## Agent 凭证轮换回执

2026-12-02（北京时间）。`TestRotateCredentials_RecoversTheActivePrimaryAfterLostReply` 注入 SQLite 真实事务提交后断连。红灯时得到 `unexpected EOF`，修正后返回 `COMMIT_UNKNOWN`，响应无 Token。重试返回首次签发的凭证、代次、到期时间和上一代宽限时间。事件流只有一条轮换。回执正文不含明文 Token 或 Owner 凭证。

参数变化、Owner 凭证变化、到期、再次轮换和撤销均拒绝重放。旧凭证仍可在宽限期内认证，原轮换请求返回 `CONFLICT`。

PostgreSQL 16.15 通过 TLS 1.3、`verify-full` 验收。强制回执写入失败时，原期限不变，新增代次和审计事件回滚。SQLite 和 PostgreSQL 生成的 AES-GCM 回执都能在双向切换后恢复。撤销迁回 SQLite 的 Agent 后，原请求无法再取回它。

主凭证兼容 REST `POST /agents/{id}/rotate?request_id=…` 与 MCP `admin_rotate_agent` 复用同一回执。提交后断连可到另一 Hub 取回原权限凭证与期限。显式入口和 CLI 可以接续原请求。TypeScript SDK 支持 `rotateAgent(id, requestId)`。 [兼容轮换验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#主凭证兼容轮换入口)

SQLite 与 PostgreSQL 的真实 Chromium 页面均注入提交后丢失响应。第二次确认使用同一请求 ID。CLI 返回同一 Token、标识、代次及到期时间，之后再次轮换会使旧回执失效。Go 全量测试、构建、静态检查、Web 构建及含竞态检查的 PostgreSQL 完整迁移回归通过。TypeScript SDK 常规测试通过，真实浏览器联调覆盖本次修改的 SDK 调用。

```sh
(cd mantis && go test ./hub -run '^TestRotateCredentials_Recovers' -count=1 -v)
(cd mantis && go test -tags postgres_integration ./hub -run '^TestPostgresCutover_PreservesTaskWriteReceipts' -count=1 -v)
(cd packages/mantis-sdk && npm test)
node e2e/mantis/hub-registration-ui.mjs "$HUB_BIN" "$WEB_DIR"
MANTIS_VERIFY_POSTGRES_WEB_DIR="$WEB_DIR" bash e2e/mantis/postgres-schema.sh
```

目标 PostgreSQL 测试以 `MANTIS_POSTGRES_NOTE_CUTOVER_TEST_DSN` 连接隔离的 PostgreSQL TLS 测试库。完整脚本会建立该环境。`HUB_BIN` 为编译出的 CLI，`WEB_DIR` 为管理界面的构建目录。

[OpenSpec 轮换验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#agent-凭证轮换回执)

## 双库 MCP 管理与会话契约

2026-12-02（北京时间）。同一套 `hub-independent-credentials.mjs` 在 SQLite 双 Hub 与 PostgreSQL 16.15 双 Hub 上运行，PostgreSQL 使用 TLS `verify-full`。测试使用实际 Streamable HTTP 请求和实际 `mantis-hub stdio` 进程。初次运行时，现有 SQLite 构建因 `admin_create_approval_enrollment` 缺失失败。

修正后两种后端均可发现和执行 Agent、注册、独立凭证、主凭证、项目授权及审计管理工具。审批与轮换可在一个传输执行，在另一个传输按原请求 ID 重放。受限 Agent 无法调用缓存的管理工具。跨项目任务资源访问被拒绝。工具审计和凭证列表中无 Token 明文。

通过 HTTP MCP 建立项目，并以 `preview_openspec` 与 `apply_openspec` 发布任务和版本化文档。新批准的同项目只读 Agent 使用实际 stdio 读取文档、`hub-start`、`hub-resume`、静态指引及具体任务恢复资源。HTTP 和 stdio 均检查初始化的 Server instructions。该套件继续复验任务生命周期、规则、文档、记忆及文件备份。

Go 全量测试、构建及静态检查通过。PostgreSQL 完整迁移与竞态回归通过，并执行了 PostgreSQL 运行角色下的同一 MCP 验收。

```sh
(cd mantis && go test ./...)
node e2e/mantis/hub-independent-credentials.mjs "$HUB_BIN"
bash e2e/mantis/postgres-schema.sh
```

`HUB_BIN` 为编译出的 CLI。PostgreSQL 脚本会创建独立 TLS 测试库，并在适用的运行角色下执行同一测试。

[OpenSpec 双库 MCP 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#双库-mcp-管理与会话契约)

## PostgreSQL 初始化与启动审计

2026-12-02（北京时间）。隔离 PostgreSQL 16.15 使用 TLS `verify-full`。两个独立 Hub CLI 对同一空库并发执行 `init`。迁移锁避免重复应用，数据库升级至 SQL 041。`mantis-db-status` 返回 41 条带文件名、摘要、阶段、实例及批次的账本记录。反复执行升级未增加历史记录。

SQL 002 真库测试注入事务外索引中断。已完成的索引由另一实例直接确认，索引 OID 保持。无效索引则在 `prepared` 后安全重建。缺失索引和账本摘要被改动均被拒绝。SQL 032、039、040 和 041 的回执约束分别按当期的完整定义审计。

新增真库用例在保留 SQL 041 账本时分别增加未知的回执类型和删除旧类型。旧实现第一次运行接受了错误结构，回归测试实际返回 `startup audit accepted extra receipt kind with the SQL 041 ledger unchanged`。修正后的实际 `serve` 在 `auto` 与 `audit` 两种模式下都拒绝启动，不改写账本。恢复 SQL 041 原约束后，状态审计重新通过，账本指纹一致。

Go 全量测试、构建、静态检查和含竞态检查的 PostgreSQL 完整迁移回归通过。

```sh
(cd mantis && go test ./...)
bash e2e/mantis/postgres-schema.sh
```

完整脚本使用 TLS 隔离库执行上述负例，也检查迁移、运行和备份三类职责。团队跨主机部署和负载由 OpenSpec 5.5 验收。

[OpenSpec PostgreSQL 迁移验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-初始化与启动审计)

SQL 059 由迁移账号通过 `mantis-hub init -driver postgres` 构建任务备注索引。升级先登记 `prepared`，索引就绪后记录为 `applied`。中断后重复执行初始化，修复遗留的无效索引。启动审计核对索引归属、列顺序和定义。原生与迁入的备注保留原有游标顺序。 [并发索引规范](https://www.postgresql.org/docs/16/sql-createindex.html#SQL-CREATEINDEX-CONCURRENTLY) · [SQL 059 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-交接检查点与任务备注索引)

## PostgreSQL Docker 网桥容量模拟

在可运行 Docker 的 Linux 主机上运行。需要现有 PostgreSQL 16 验收工具、带 Chromium 的 Playwright、已构建的 Hub Web 资源，以及本机已有的 `node:22-bookworm-slim` 镜像。若以 root 运行，脚本用 `postgres` 系统用户启动临时数据库。

```sh
MANTIS_CAPACITY_WEB_DIR="$WEB_DIR" \
MANTIS_CAPACITY_REPORT="$REPORT_JSON" \
bash e2e/mantis/postgres-docker-capacity.sh

bash scripts/verify-mantis-postgres-capacity.sh --postgres-docker "$REPORT_JSON"
```

验收指定发布包时，可从解包后的 Hub 二进制计算摘要，再复核报告。此方式也适用于 `verify-mantis-storage-contract.sh` 的相应报告配置。网桥夹具会在压测前计算所用 Hub 的摘要，并在校验报告时核对同一构建。

```sh
HUB_SHA256=$(openssl dgst -sha256 -r "$HUB_BIN" | cut -d ' ' -f 1)
MANTIS_EXPECTED_BINARY_SHA256="$HUB_SHA256" \
  bash scripts/verify-mantis-postgres-capacity.sh --postgres-docker "$REPORT_JSON"
```

Hub A 和 PostgreSQL 运行于主机。Hub B 位于专用内部 Docker 网桥，从独立网络命名空间直连 PostgreSQL。数据库只为验收角色及容器地址开放 SCRAM over TLS。驱动校验证书，PostgreSQL 会话记录独立核对对端地址及 TLS 协议。浏览器通过临时证书访问 Hub B，容器无发布端口。

负载和门槛沿用标准双 Hub 验收。退出时清理临时数据库、证书、容器与网桥。该报告标注同一物理主机，使用 `--postgres-docker` 校验。默认物理双机门禁要求独立的主机证据。

设置 `MANTIS_CAPACITY_POSTGRES_POOL_MAX_CONNS` 可以用相同负载比较每个 Hub 的 pgx 连接池上限。两个 Hub 使用同一个配置值，报告记录 `pool_max_connections_per_hub`。省略设置时沿用验收夹具的 16。各轮使用新的报告路径和临时数据库，并同时查看每个 Hub 的服务端 p95、四类写入的分位数及看板首屏。

设置 `MANTIS_CAPACITY_POSTGRES_POOL_TIMING=1` 为两个 Hub 启用连接获取分段，报告逐笔保存 `postgres_pool_acquire.duration_ms` 和 `acquisitions`。该计时始于 Hub 请求鉴权，累计每次 pgx 的连接获取，可能包含池内排队、建连及健康检查。项目锁等待应结合 PostgreSQL 等待采样检查。容量判定继续使用 `hub_system` 原始样本。

需要定位 Hub 到数据库的往返开销时，在 Linux 测试机上使用 `nsenter` 和支持 `netem` 的 `tc`。用 root 启动同一个 Docker 夹具，报告路径使用新的文件。

```sh
MANTIS_CAPACITY_DOCKER_DB_DELAY_MS=4 \
MANTIS_CAPACITY_WEB_DIR="$WEB_DIR" \
MANTIS_CAPACITY_REPORT="$DELAY_REPORT_JSON" \
bash e2e/mantis/postgres-docker-capacity.sh

bash scripts/verify-mantis-postgres-capacity.sh --postgres-docker --functional-only "$DELAY_REPORT_JSON"
```

夹具完成预置后，只延迟 Hub B 网络命名空间中发往 PostgreSQL 地址和端口的 TCP 出站包。HTTP 客户端路径沿用原路由。报告保存延迟设置、实际匹配的包数及全部服务端样本。该诊断只验证负载完整性、已提交事件和两个看板。常规容量门禁拒绝带注入标记的报告。

PostgreSQL 容量验收核对两端共 320 笔续租的 `postgres_rules_digest`。租约续写成功而规则摘要缺失时，容量报告仍保留对应写入和计时，门禁拒绝报告。

设置 `MANTIS_CAPACITY_POSTGRES_HEARTBEAT_TIMING=1` 可同时记录两端续租的鉴权、租约事务和规则读取耗时。报告在原始续租样本中加入 `postgres_heartbeat`。取锁区间使用 PostgreSQL 时钟，包含行定位开销。Agent 的规则读取依赖已锁定的项目授权，项目行取锁耗时记为零。Owner 通过项目键共享锁保护项目身份。两条路径都用数据库时钟检查凭证到期。规则读取返回错误且项目检查未完成时，将规则取锁字段记为 `null`。报告保留规则错误码和数据库序列化冲突次数。独立验证器核对每端 160 条记录及分段耗时边界。

设置 `MANTIS_CAPACITY_POSTGRES_CLAIM_TIMING=1` 可追加带请求 ID 的指定领单分段记录。原始样本的 `postgres_claim` 包含 HTTP 鉴权、领单事务及提交后详情读取。事务内另计业务批次、回执写入与提交。业务批次内的项目取锁区间以 PostgreSQL 时钟测量，包含行定位及排队。回执先查命中且无需取项目写锁的请求不产生该组计时。标准容量夹具只测首次指定领单，独立验证器分别核对两个 Hub 各 160 条记录，并校验子阶段落在所属阶段内。

## PostgreSQL 跨主机容量复验

2026-12-02（北京时间）。两台独立 Apple Silicon Mac 使用同一 Mantis Hub 二进制，SSH 目标文件校验 SHA-256。PostgreSQL 16.15 SQL 041 位于主机 A，两个 Hub 分别在 A 和 B 以低权限运行角色启动。B 通过 SSH 隧道或局域网直连数据库，`verify-full` 校验服务端证书。直连只对验收数据库、运行角色和授权主机地址开放 SCRAM 登录。数据库服务端核对 B 的实际 TLS 1.3 会话。

每轮 20 个 Agent 在同一项目 10,000 个任务上执行 1,280 次写入，全部成功。浏览器运行在 A，经 SSH 访问 B 看板。隧道轮次混合写入 p95 为 1,012.6 ms，B 首屏为 979 ms。两轮直连分别为 986.5 / 1,629 ms 和 950.3 / 1,612 ms。同机对照为 39.5 / 100 ms。原写入低于 50 ms、首屏低于 500 ms 的阈值保持，跨主机运行均以非零状态结束，并保留每节点结果。

按授权登录建立 SSH 控制连接后，用以下命令运行。省略两项局域网地址则使用 SSH 隧道连接数据库。省略 SSH 参数则运行同机对照。

```sh
MANTIS_CAPACITY_SSH_PEER="$AUTHORIZED_SSH_PEER" \
MANTIS_CAPACITY_SSH_CONTROL_PATH="$SSH_CONTROL_SOCKET" \
MANTIS_CAPACITY_POSTGRES_BIND="$HUB_A_LAN_IP" \
MANTIS_CAPACITY_POSTGRES_PEER_IP="$HUB_B_LAN_IP" \
MANTIS_CAPACITY_WEB_DIR="$WEB_DIR" \
MANTIS_CAPACITY_REPORT="$REPORT_JSON" \
bash e2e/mantis/postgres-schema.sh
```

同一次验收可复用已上传的测试二进制。设置 `MANTIS_SSH_FIXTURE_BINARY` 指向远端绝对路径。该选项同时适用于双机协作脚本和容量夹具。容量脚本可设置 `MANTIS_CAPACITY_PREBUILT_BINARY` 选用本机已构建的对应二进制。两项测试执行前均核对双方的 SHA-256。验收后删除预上传文件。

需要分析项目锁等待时，在同一命令前设置 `MANTIS_CAPACITY_SAMPLE_POSTGRES_WAITS=1`。诊断仅连接本机专用 PostgreSQL 验收库，使用低权限运行角色约每 20 ms 采样，并生成 `$REPORT_JSON.postgres-waits.json`。它记录查询类型、事务状态和阻塞 PID。常规容量轮次默认关闭此选项。

局域网直连轮次成功后会独立校验保存的 JSON 报告。也可对留存报告直接执行校验。

```sh
bash scripts/verify-mantis-postgres-capacity.sh "$REPORT_JSON"
```

检查覆盖双 Hub 位置、远端数据库 TLS、运行期角色、审计模式、同步提交、每台 Hub 的操作计数、已提交事件和两个看板。整体与各 Hub 的服务端写入 p95 均须低于 100 ms，两个看板首屏 p95 均须低于 500 ms。写入报告分别保留服务端耗时和端到端耗时。服务端计时覆盖请求读取、鉴权、业务处理及数据库提交，结束于响应编码前。同机和 SSH 数据库隧道报告可用于对照诊断。

双机功能验收可独立复核同一份报告。功能模式要求真实双机直连 TLS、完整写入和提交事件、两个看板的分页与搜索，以及有效的延迟样本。功能通过后可记录业务验收结果，容量门槛由默认命令判定。

```sh
bash scripts/verify-mantis-postgres-capacity.sh --functional-only "$REPORT_JSON"
```

遇到跨机链路异常，保留本轮的延迟和功能结果，记录与压测同时间段的双机链路往返、丢包和数据库等待，并安排正常目标网络的容量复验。同机直连和固定延迟对照可以辅助判断连接质量及事务竞争各自的影响。

测试自动销毁临时 PostgreSQL，停止远端测试进程并清理转发。两台机器上的共享图谱目录与达标团队拓扑仍待验收。

同机 SQLite 回归保持 1,280 次写入全部成功，写入 p95 15.8 ms，首屏 p95 103 ms。局域网夹具拒绝非私有 IPv4 地址。

[OpenSpec 跨主机容量记录](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-跨主机容量复验)

## PostgreSQL 入口鉴权与任务详情往返

2026-12-02（北京时间）。PostgreSQL 16.15 真库内，pgx 计数先复现执行 Agent 的入口鉴权使用 5 条语句、授权任务详情读取发送 10 次语句或批次。修改后分别为 1 条与 7 次。任务响应通过同一个批次取主记录、最新检查点、依赖及最近 100 条已排序笔记。真实撤权测试继续拒绝等待中的旧凭证写入，业务状态和事件保持。

双机直连 TLS 1.3 的复测中，20 个活跃 Agent 对同一项目 10,000 个任务执行 1,280 次写入，全部成功。混合写入 p95 为 983.3 ms，Hub A 为 441.8 ms，Hub B 为 1,084.3 ms。看板首屏 p95 为 126 ms 和 2,544 ms，远端 HTTP 经 SSH 转发。本次同机构建对照的写入 p95 为 64.8 ms，首屏为 101 ms。

用前后两份预编译 Hub 在同一主机顺序复跑相同容量夹具，写入 p95 分别为 43.2 和 47.0 ms，首屏分别为 100 和 131 ms，均通过同机门槛。Go 全量测试、构建、静态检查以及含竞态测试的 PostgreSQL 完整回归通过。

直接采样 PostgreSQL 的锁等待，在 6 次采样中有 5 次看到一个等待事务被处于 `ClientRead` 的远端会话阻塞。该采样证实锁等待存在。前后轮次的主机与网络负载存在波动，查询次数的减少尚未带来可确认的整体 p95 改善。

```sh
(cd mantis && go test -tags postgres_integration ./hub/storage/postgres -run '^TestPostgresTaskClaims_Authority' -count=1 -v)
bash e2e/mantis/postgres-schema.sh
```

专项测试通过 `MANTIS_POSTGRES_CLAIM_TEST_DSN` 接入隔离 TLS 测试库。完整脚本建立该库，跨主机容量参数见上一节。

[OpenSpec 入口鉴权验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-入口鉴权与任务详情往返)

## Hub 通知事件游标与回执复验

SQLite 与 PostgreSQL TLS 的 Hub 进程各提交一次任务送审。平台端完成入队后，故障夹具断开首次 HTTP 应答。中继在本轮通过只读接口核对原投递。投递工作进程恢复配置读取后，受控钉钉通道各收到一次发送。同一事件游标经 CLI 分别读出待发送、渠道确认和归档。发送回执核对投递 ID、代次、发送时间和受控渠道消息 ID。项目机器人权限、错误游标和保留清理同时复验。

复验入口为 `bash e2e/mantis/postgres-schema.sh --notification-relay`。中继校验投递 ID 和事件类型，两项均匹配后才推进水位。响应正文截断、连接中断或平台返回 `COMMIT_UNKNOWN` 时，检查原回执。旧平台的提交响应缺少事件类型时，经当前绑定的只读接口补查。重复游标和错误的页末游标在发送前拒绝。GitHub Actions 的 `Mantis Hub notification relay` 作业覆盖真库联调。

2026-12-10，SQLite Hub 的真实 Runner 送审事件经通知中继送达真实企业钉钉私聊。平台记录渠道回执，接收人确认收到。独立审核只回写获批项，重放取回原投递。 [真实企业钉钉送审与签收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#真实企业钉钉送审与签收)

OpenSpec 2.3 已通过事务边界和端到端复验。SQLite 与 PostgreSQL TLS 在 Hub 已提交派发后注入 HTTP 502，各取回原 Runner 运行，完成送审、通知及清单回写。 [2.3 事务、回写与通知验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#23-事务回写与通知验收)

[OpenSpec 通知验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#hub-通知事件游标与投递回执)

团队部署增加 PostgreSQL TLS Hub 到真实 MySQL 8.4.13 队列的联调。两个执行平台实例使用独立连接池。首个实例已提交入队时丢失应答，第二个实例取回原回执并在租约到期后接手发送。最终只有一条投递和一次受控通道调用。托管作业同时覆盖 MySQL 队列和 SQLite 队列。 [MySQL 执行平台通知接力](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mysql-执行平台通知接力)

## MCP 三种客户端的六组验收

Codex、Claude Code 和已登录的 Cursor CLI 分别通过 HTTP 和 stdio。每组读回本项目任务和规则，并确认跨项目调用返回 `FORBIDDEN`。Cursor 实际模型对话的工具调用由 Hub 响应核验。六份发现列表一致，包含 26 个只读工具。测试入口、版本、权限和工具清单见 [OpenSpec 3.8 验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#三种-mcp-客户端验收签收)。

## PostgreSQL 指定领单批次

带请求 ID 的指定领单在同一批次获得项目锁、读取回执并尝试签发。锁后语句使用新快照，检查当前凭证到期时间和任务资格。真库追踪包含开始、提交共 5 次驱动调用。并发重放只产生一次状态转移，数据库停写时原迁移回执仍可读取。八轮容量对照保留加延迟和同机直连的原始测量。 [OpenSpec 指定领单批次复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-指定领单批次复验)

## PostgreSQL 心跳详情合批

心跳在同一事务校验读权限并读回任务、检查点、依赖和进度笔记。PG 驱动追踪测得返回详情的续租由 8 次操作降至 4 次。限制为仅心跳的凭证通过续租，要求详情时被拒且保留原租约。同机双 Hub 完成四轮容量样本，每轮 1,280 笔写入。该轮沿用当时的 50 ms 写入门槛。 [OpenSpec 心跳详情合批验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-心跳详情合批复验)

## PostgreSQL 领单候选与签发

真库验收使用两个 PostgreSQL TLS 连接池。候选选择与租约签发合并后，带请求 ID 的指定领单由 7 次数据库驱动调用降至 6 次。等待项目锁的另一实例能取回原租约、检查点和原回执。驱动调用数由 `TestPostgresTaskClaims_AuthorityAndReceiptsAcrossTwoPools` 在 `e2e/mantis/postgres-schema.sh` 中复验。

同机延迟对照下，两组领单 p95 分别从 211.3 ms 降至 200.6 ms、从 190.0 ms 降至 174.7 ms。混合写入分别改善和回退，继续按 5.5 的跨主机容量门槛验收。

[OpenSpec 领单候选验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#postgresql-领单候选与签发合并复验)

## SQLite 源库冻结与封存断连

真实 SQLite WAL 文件在事务提交边界模拟驱动断连。冻结、取消冻结和封存通过只读审计确认仍适用的原记录。对账核对源库代次、写栅栏、操作和适用的本机见证。以另一连接验证实际写权限，覆盖提交未执行、请求已取消、后续代次和竞争目标。

定向命令为 `go -C mantis test -race ./hub -run '^TestSQLiteSource(CutoverChange|Seal)_'`。

[OpenSpec 源库切换验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-源库写入权切换断连复验)

## MongoDB 正向切换源库断连

真实 MongoDB 三成员 TLS 到 PostgreSQL TLS 正向切换中，源库冻结、取消和封存分别通过提交前中断及提交后应答丢失。前者保留原状态和代次，后者由原物理数据库的只读快照确认。取消后独立连接可在原调用返回前写入新项目。封存继续绑定唯一 PostgreSQL 目标，并通过后续接写和回迁验证。 [OpenSpec 正向切换源库断连复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-正向切换源库断连复验)

## MongoDB 回迁预约与暂存断连

在 PostgreSQL TLS 到 MongoDB 三成员 TLS 的回迁中，向目标预约、核心暂存分别注入提交前中断和提交后应答丢失。提交前中断保留 `COMMIT_UNKNOWN`，独立连接确认没有对应的回执或业务数据。提交后从原物理目标的只读快照恢复多数派回执，显式重试也取回同一结果。使用 `MANTIS_MONGO_RETURN_SEAL_ONLY=1` 运行双库夹具。 [OpenSpec 预约与暂存断连复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-回迁预约与暂存断连复验)

## MongoDB 回迁接写断连

PostgreSQL 封存后，MongoDB 目标接写失去提交应答时按原封存证明和物理目标回读多数派接写回执。真实双库夹具复验提交前中断保持停写，提交后应答丢失可返回原确认，另一连接的新写入已生效。 [MongoDB 接写断连复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#mongodb-回迁接写断连复验)

## SQLite 回迁目标暂存与激活断连

在 PostgreSQL TLS 到 SQLite WAL 的实际回迁中，向目标库注入暂存和激活的提交应答丢失。暂存验证目标 ID、源与目标摘要及受保护数据。激活验证原封存、当前接写代次和本机见证。已提交的激活可恢复并重放原回执。另一连接仅在激活后能写入，已封存的 PostgreSQL 始终拒绝写入。

用 `bash e2e/mantis/postgres-schema.sh` 建立隔离 TLS 测试库，执行含五项故障注入的双向回迁测试。 [OpenSpec 回迁目标验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-回迁目标断连复验)

## 回迁封存本地写锁

真库故障注入在源封存已落盘后让 SQLite 本地提交返回 `unexpected EOF`。调整后，封存命令持有 SQLite 锁直至 PostgreSQL 完成封存，随后回滚仅用于持锁的事务。第二连接验证锁释放和暂存业务栅栏。公共封存命令重放仍返回原封存。 [OpenSpec 本地写锁验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#回迁封存本地写锁复验)

## SQLite 回迁目录持久化

真库回迁导出实际 SQLite 数据库及图谱文件。注入目标目录重命名后的父目录同步故障，并核对仍处于暂存的原目标。同步失败返回 `COMMIT_UNKNOWN`。同源重试必须再次同步父目录，成功后返回首次暂存回执。 [OpenSpec 目录持久化验收](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#sqlite-回迁目录持久化复验)

## ScyllaDB 源库切换断连复验

冻结请求在 CQL 提交应答丢失后必须回读原冻结令牌。同一操作 ID 在解冻后重新使用时会生成新的代次，旧请求保留 `COMMIT_UNKNOWN`。解冻回执允许另一连接随后写入，封存回执继续约束同一归档和目标。

`bash e2e/mantis/scylladb-team-atomicity.sh --cutover-receipts` 在真实三成员 TLS、RF3 集群上分别验证健康及一员停机情形。故障注入位于 CQL 驱动调用边界，停机与重新加入由 Docker 实际执行。 [OpenSpec 验收记录](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-源库切换断连复验)

## ScyllaDB 维护保护代次断连复验

快照固定和清理栅栏在提交应答丢失后只确认原代次。旧请求遇到同一 ID 的新代次时保留 `COMMIT_UNKNOWN`。新固定仍保护原根，新栅栏仍拦截运行时写入。显式重试可读回当前代次，持旧令牌的调用无法解除它。

`bash e2e/mantis/scylladb-team-atomicity.sh --protection-receipts` 在真实三成员 TLS、RF3 环境复验维护和源库切换。两组用例均在健康及一员实际停机情形运行。 [OpenSpec 验收记录](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-维护保护代次断连复验)

## ScyllaDB 建单规划预读对照

同一受保护快照的建单准备阶段批量预读凭证、Agent、授权、回执、目录和依赖。实际规划使用原权限检查、批内暂存覆盖与提交期限。批量预读出现缺行时，逐条读取仍按原权限决定哪些记录需要验证。

同机三成员 TLS、RF3 双 Hub 的两组 HTTP 写入 p95 分别下降 21.0% 和 31.7%，为 549.71 和 473.62 ms。四轮各确认并重放 80 笔。该轮未达到当时的 50 ms 写入门槛。 [样本与原生对照](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-建单规划预读对照)

## ScyllaDB 重试暂存复用对照

建单失去提交头比较后沿用原任务 ID。已暂存节点在新的保护期内重新以 quorum 核对。内容一致时复用，节点缺失时重新条件写入并核验，内容不匹配时停止发布。

真实双 Hub 最终候选两组 p95 为 527.49 和 516.13 ms。四轮各确认并重放 80 笔。该轮未达到当时的 50 ms 写入门槛。 [配对样本与真库复验](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-重试暂存复用对照)

## ScyllaDB 建单保护切换复验

在已知建单失去竞争时，下一次保护登记原子退休旧读根及暂存保护。受控的真库竞争中，写入方的保护提交由 6 次降为 5 次。旧头猜测过时、交换应答丢失、请求取消和重试耗尽均有定向回归。两个 Hub 的写入 p95 对照降到 534.85 和 515.91 ms。该轮未达到当时的 50 ms 写入门槛。 [分段计时与双 Hub 对照](../../openspec/changes/complete-mantis-hub-capabilities-and-storage/acceptance.md#scylladb-建单保护切换复验)

## 统一 Hub 会话与实例

SQLite 061、平台角色的 Codex 配置入口、两个原生 Codex 子 Agent 的并行租约和浏览器实时看板已完成验收。复验需要已登录的 Codex CLI。构建 mantis-hub 后设置 MANTIS_TEST_HUB_BINARY，运行 `python3 e2e/mantis/session-instances.py`。[验收记录](session-instances/acceptance.html) · [接入方案](session-instances/architecture.html)
