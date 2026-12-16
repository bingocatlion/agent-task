# Mantis Go 开发指南

开发指南 v1.2 · 更新于 2026 年 12 月 1 日

Mantis 包含协作任务中心与执行平台。Mantis Hub 管理 Agent 协作任务，Mantis 执行平台管理 LOOP 运行。Go MVP 提供独立 Hub、Tauri 本地版和项目级派发。自动派发必须由项目负责人启用。完整产品边界见 [Go 产品与技术架构](architecture.md)。

## 1 开发目录和运行入口

| 路径 | 负责的代码 |
| --- | --- |
| `mantis/cmd/mantis-hub/` | Hub CLI、服务启动、stdio MCP 代理与工作流派发适配 |
| `mantis/hub/` | 任务、权限、存储、HTTP、MCP、租约和审核。版本化 SQL 位于 `mantis/hub/migrations/` |
| `mantis/openspecfile/` | 工作区 Markdown 任务解析与回写 |
| `cmd/agentflow/`、`internal/` | 执行平台入口、工作流引擎和 Runner 实现 |
| `mantis/web/` | MUI 管理台。Tauri 桌面壳位于 `src-tauri/` |
| `sdk/rust/`、`packages/mantis-sdk/` | 现有 Rust 及 TypeScript HTTP 客户端。TypeScript 使用 `sdk.hub` 和 `sdk.platform` 分别访问两套 API |
| `openspec/changes/` | Hub 协作和真实 Runner 派发的变更规格、任务与验收 |

根目录与 `mantis/` 分别是独立的 Go module。根模块依赖版本以 [go.mod](../../go.mod) 为准，Hub 模块以 [mantis/go.mod](../../mantis/go.mod) 为准。MUI、SDK 和桌面构建使用各自锁文件。进入执行平台前，按上游目录约定阅读仓库规则和 AI-TDD。

### 扩展预设皮肤

在 [皮肤注册表](../../mantis/web/src/skins.ts) 添加稳定 ID、中英文名称及两种模式的调色盘。检查按钮文字、正文、次级文字在页面和面板上的对比度。预览卡和 MUI 组件使用同一份调色盘。保留已发布 ID，或在解析旧偏好时映射到替代皮肤。执行 [浏览器复验](execution-ui-migration.md#复验命令) 核对主题、导航、运行详情和可达性。

## 2 构建 打包和启动

在仓库根目录执行。安装包和独立服务的启动、Agent 配置、导入与审核操作见 [Hub 快速开始](../../mantis/README.md)。

| 命令 | 交付内容 |
| --- | --- |
| `make mantis-hub` | 构建 `bin/mantis/mantis-hub`，适合 API 和 CLI 开发 |
| `make mantis-build` | 构建 Hub、TypeScript SDK 和 MUI 前端 |
| `make mantis-execution-web` | 构建将嵌入执行平台的 MUI 前端 |
| `make build` | 构建执行平台、Runner 和内嵌的聊天与 MUI 执行界面 |
| `make mantis-package` | 生成 `bin/mantis/mantis-hub.tar.gz`，包含 Hub 与 Web 文件 |
| `make mantis-package-desktop` | 构建 Tauri 包。macOS 默认使用 app bundle，可用 `MANTIS_TAURI_FLAGS` 选择安装包目标 |
| `make mantis-install` | 构建 Hub 和 Web 文件并初始化本地数据库 |
| `make mantis-run` | 使用 `MANTIS_OWNER_TOKEN` 启动本地 Hub 和浏览器后台，默认监听 `127.0.0.1:7420` |

解压后用 `./mantis-hub --version` 核对服务版本。独立归档与桌面应用资源均包含 README、Mantis GPLv3、上游 MIT 原文及第三方声明。macOS 本地验收可用 `make mantis-package-desktop MANTIS_TAURI_FLAGS='--debug --bundles app'` 构建，正式分发需要自己的签名和公证流程。

桌面包包含 `mantis-hub`、`mantis-execution`、`mantis-runner` 和 Codex 运行所需的 `mantis-gate-mcp`。本机执行服务使用私有回环地址，并在数据目录下创建 `execution/execution.sqlite`。旧版 Hub 文件 `mantis.db` 保留在原路径。执行服务的日志位于 `execution/service.log`，本机 Runner 的日志位于 `execution/runner/runner.log`。

在主窗口登录本机执行账号后，可从「配置本机派发」选择当前账号负责的执行项目和工作流。没有匹配项目时可以创建同名项目。工作流支持用本机 Codex 与人工审批模板。保存绑定会把本机 Runner 共享给该项目，并为 Hub 生成单独的项目派发凭证。节点审批和 Hub 审核仍使用各自的用户身份。

开发环境可运行 `python3 e2e/mantis/packaged_local_dispatch.py /path/to/Mantis.app --codex`，用临时数据目录验证实包内的真实 Runner、审批、回写和重启恢复。此脚本要求本机 Codex 已授权。

WKWebView 回归需要单独构建验收包。把 `e2e/mantis/wkwebview-local-ui.ts` 暂存到 `mantis/web/src/`，在 `main.tsx` 末尾导入后构建自签 app。恢复源码，再运行 `python3 e2e/mantis/packaged-wkwebview.py /path/to/Mantis.app`。脚本创建临时数据目录，通过界面派发并完成两级审核，从真实服务读取运行回执并验证清单回写。日常安装包从恢复后的源码构建。

「本地连接」展示 Hub、执行服务和 Runner 的进程状态及对应恢复操作。执行服务退出时会先回收旧 Runner，再启动执行服务和 Runner。单独重试 Runner 不会重启 Hub 或执行服务。Hub 重试在当前桌面进程内沿用原回环地址。

测组件异常恢复时，用验收入口 `e2e/mantis/wkwebview-local-recovery.ts` 构建同样的验收包，再执行 `python3 e2e/mantis/packaged_local_dispatch.py /path/to/Mantis.app --codex --recover-components`。脚本只终止本次临时桌面进程的子进程。在运行进入人工关卡后逐个模拟崩溃，用 WKWebView 点击恢复，并核对同一运行仍能批准和回写。

桌面凭证回归用 `e2e/mantis/wkwebview-execution-credentials.ts` 作为验收入口，再运行 `python3 e2e/mantis/packaged-execution-credentials.py /path/to/Mantis.app`。脚本创建两套独立回环执行服务和一套本机执行服务，验证 Token 撤销、重启读回、同名项目切换和退出登录。测试账号和凭证只用于临时本地库。

桌面运行深链接保存对应的执行实例地址。打开时先匹配当前连接和 Hub 项目，历史派发链接可用原请求号对账。独立执行 Web 的旧书签继续使用其原站点。


### 团队 Web 门户

运行 `make mantis-portal` 构建 `bin/mantis/mantis-portal` 和 `mantis/web/dist-portal`。团队部署先按各自的数据库审计流程启动 Hub 与 Go 执行服务，再启动网关。Runner 仍连接执行服务的登记地址。

运行 `make mantis-team-package` 生成 `bin/mantis/mantis-team.tar.gz`。归档包含门户资源、执行服务、Hub、Runner、版本与 SHA-256 清单。[团队部署与数据库操作](team-deployment.md)

```sh
bin/mantis/mantis-portal \
  -listen 127.0.0.1:7440 \
  -mount /team/mantis \
  -hub http://127.0.0.1:7420 \
  -execution http://127.0.0.1:8080 \
  -execution-site https://execution.example.com \
  -public-origin https://mantis.example.com \
  -web-dir mantis/web/dist-portal
```

`-execution-site` 要与 Hub 派发绑定记录中的执行基地址一致。省略时沿用 `-execution`。TLS 终结代理将公开前缀原样交给网关，流式响应禁用代理缓冲。本机回环测试可省略 `-public-origin`。使用 `-mount /` 可发布到站点根路径。网关在同一前缀下提供门户资源、Hub API、执行 API 和 MCP。

桌面「团队工作台」先请求团队地址下的 `/api/mantis-portal`。网关公布部署前缀、统一登录状态和 `protocol_version`。桌面使用系统证书验证 HTTPS，前缀、协议版本和团队会话均匹配才保存该地址。桌面的本机回环开发入口也可使用 HTTP。团队门户加载到主窗口内的独立 WebView，沿用浏览器的 HttpOnly 会话。

启用统一登录时，在网关命令中增加 `-team-members /etc/mantis/team-members.json`，并在执行服务启用 `AGENTFLOW_AUTH_REQUIRED=true`。执行账号的用户 ID 与登录名须与执行服务返回值一致。按项目配置实际执行项目和对应的 Hub 凭证文件。

```json
{
  "members": [
    {
      "execution_user_id": 42,
      "execution_login": "maintainer",
      "projects": [
        {
          "hub_project": "demo",
          "execution_project": "execution-demo",
          "hub_token_file": "secrets/demo-maintainer.token"
        }
      ]
    }
  ]
}
```

Hub 端使用项目级凭证，可按既有方式授予读取、写入或审核权。凭证文件按 `0600` 保存。相对文件名从成员映射文件所在目录解析。网关用执行会话和项目权限查验身份，再向 Hub 注入对应项目凭证。退出时清除门户范围内的 HttpOnly Cookie。更新成员文件时用原子替换，项目或凭证被撤销后后续请求会失去权限。

企业单点登录使用执行服务已有的 SSO 设置。为执行服务配置 `AGENTFLOW_SSO_PAAS_ID`、`AGENTFLOW_SSO_APP_TOKEN`、`AGENTFLOW_SSO_AUTH_HOST`、`AGENTFLOW_SSO_AUTH_URI` 与 `AGENTFLOW_SSO_LOGIN_URL`，在企业提供方登记门户前缀下的 `/api/mantis-portal/sso/callback`。回跳时网关核对短期状态 Cookie，再通过执行端兑换凭证并回到原项目深链接。

省略 `-team-members` 时，门户继续使用 Hub Token 和执行账号两套登录。执行服务的独立 `/execution/` 入口及旧书签从原执行地址打开。

### 执行数据库和安装介质

单独验证执行数据库可以运行以下命令。执行端的 SQLite 生命周期和 Hub 初始化命令各自独立。

```sh
make mantis-execution-db-init
make mantis-execution-db-status
make mantis-execution-db-upgrade
```

用 `MANTIS_EXECUTION_SQLITE_PATH` 指定已有执行文件。切换 MySQL 时加上 `MANTIS_EXECUTION_DB_DRIVER=mysql`，并通过服务环境提供 `AGENTFLOW_MYSQL_DSN`。状态输出包含版本、文件名、SHA-256 和批次。执行进程在审计通过后打开数据库。MySQL 初始化、旧库登记、升级中断与恢复见 [团队部署](team-deployment.md#执行服务与-runner)。

当前本地验收版本为 **0.1.0**。macOS arm64 可运行 `make mantis-package-desktop MANTIS_TAURI_FLAGS='--bundles app,dmg'` 同时生成自签应用和 DMG。手工制作映像时，本地构建可使用 `APPLE_SIGNING_IDENTITY=- npm --prefix mantis/web run desktop -- build --ci --bundles app -- --locked`。将 `mantis/web/src-tauri/target/release/bundle/macos/Mantis.app` 和指向 `/Applications` 的链接放进独立目录，再用 `hdiutil create -volname 'Mantis 0.1.0' -srcfolder <目录> -format UDZO <输出映像>` 创建 DMG。

用 `hdiutil verify` 校验映像。运行 `python3 -B e2e/mantis/desktop-package.py <Mantis.dmg> --verify-runner` 从只读映像实际复制应用，复验冷启动、旧库升级、重启审计和无 Docker 的随包 Terminal Runner。签名范围和制品 SHA-256 见 [自签安装验收](../../openspec/changes/deliver-mantis-execution-desktop-web/verification.md#72-macos-arm64-自签安装)。

对于新候选，应一同保留构建时的源码输入清单、DMG 摘要和安装回执。比较 `desktop-package.py` 的 `image_sha256` 与实际 DMG 摘要，使用签名范围对应的环境验证升级及清单回写。共享源码在冻结后更新时，以冻结清单确认制品版本。 [同一候选的安装与团队部署回执](../../openspec/changes/deliver-mantis-execution-desktop-web/release-candidate-199ce4dc-verification-receipt.json) · [上一份 macOS 实装回执](../../openspec/changes/deliver-mantis-execution-desktop-web/local-macos-frozen-release-verification-receipt.json)。

Windows x64 的安装验收由 GitHub Actions 的 `Mantis Windows installation` 工作流执行。工作流构建 NSIS 安装包，在临时目录安装并启动桌面应用，核对原生 WebView、随包 Hub、SQL 009 升级、重启和账本校验。可在专用 Windows 测试账号下用 `python e2e/mantis/desktop-windows.py <setup.exe>` 复验同一安装包。工作流核对当次安装包的 SHA-256 后上传 JSON 验收记录。

在验收对应的源码版本检出后，可用提交 SHA 和 Windows 工作流的运行 ID 复核下载的报告。有安装包时，在命令末尾附上路径可同时校验文件字节。

```sh
MANTIS_EXPECTED_SOURCE_SHA="$SOURCE_SHA" MANTIS_EXPECTED_RUN_ID="$WINDOWS_RUN_ID" \
  python3 e2e/mantis/desktop-windows.py --verify-report mantis-windows-install.json
```

Hub 与执行平台可独立调试。需要完整工作流时按 [执行平台部署说明](../deployment.md) 启动平台和 Runner，再使用 [单项任务派发指南](runner-dispatch.md)。当前本地桌面包启动的是 Go Hub sidecar。执行平台的标准部署有自己的 MySQL 与执行环境。

### 执行平台入口发布和回退

执行工作台的身份查询、项目列表与设置、运行列表、详情、启动和节点决策使用 Rust SDK。网页使用 WASM 和同源 HttpOnly Cookie 完成密码登录、退出和执行 API 调用。本地 Tauri 由原生进程建立会话并访问安全存储。两端按同一份 OpenAPI 解析操作。项目基本设置保存时省略成员列表，修改成员时附带读到的 `membersVersion`。节点决策附带当前节点版本。

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.130 --locked
npm --prefix packages/mantis-sdk run generate:execution -- --check
npm --prefix mantis/web run build:portal
```

修改执行 API 后，运行 `npm --prefix packages/mantis-sdk run generate:execution` 更新 Rust 路由。浏览器发行资源由构建生成 WASM 文件，保留 `application/wasm` 类型。若反向代理另设 CSP，允许在门户的 `script-src` 使用 `'wasm-unsafe-eval'`。[MDN 的 CSP `script-src` 文档](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Security-Policy/script-src)

发布前构建执行平台和桌面包，保留发布前构建的 SHA 或镜像摘要。Tauri 的「团队工作台」接收团队站点 HTTPS 地址，在当前窗口使用团队账号登录。用应用菜单「工作台 → 返回本地工作台」切回本地，关闭团队 WebView 并保留本地页面与 sidecar。再次打开同一团队时恢复本次桌面进程内的运行深链接。团队 Cookie 与 Web 缓存按协议、主机、端口及部署前缀隔离。macOS 14 起使用独立 WKWebView 数据存储，旧版 macOS 使用每次连接的临时存储。Windows 与 Linux 使用独立的 WebView 数据目录，打包后的平台验收另行登记。

用相同团队地址在 Web 和桌面打开运行，可读取已通过节点的审批账号、尝试次数及重做版本。界面只在审批记录匹配当前节点版本时显示审批人。每次审批对应的 `decision.md` 产物保留当时的账号与版本。

使用 [WKWebView 测试包构建脚本](../../e2e/mantis/build-wkwebview-team-review.py) 从 macOS 自签包生成带 DOM 驱动的临时验收包。将 `MANTIS_PORTAL_NATIVE_DESKTOP` 指向该包的 `Contents/MacOS/mantis-desktop`，再用 [门户验收脚本](../../e2e/mantis/portal-browser.py) 的 `--codex-review` 跑跨端审批和回写。验收包仅供测试，发布使用常规构建。 添加 `MANTIS_PORTAL_NATIVE_RECONNECT=1` 可复验本地与团队同名项目、团队运行中切换及 TCP 断线。该用例使用真实 Runner 的 Shell 节点，连接恢复后继续审批原运行。

设置 `MANTIS_PORTAL_NATIVE_SESSION=1` 可用真实 WKWebView 复验执行会话过期、Hub 项目凭证撤销及再登录后的深链接恢复。测试使用新建的验收账号和真实 Shell Runner。运行 `python3 -B e2e/mantis/portal-team-tls.py <mantis-portal> <门户资源目录>` 可复验原生 HTTPS 预检，包括不可信证书、主机名错误及协议不兼容。TLS 预检的临时 CA 只供测试客户端使用。

#### MongoDB v21 项目定时双端复验

用同一源码构建 `mantis-portal`、`mantis-hub` 和当前 `mantis/web/dist-portal`。执行端和 Runner 可使用同一候选的签名产物。已有旧桌面包的前端资源不能作为本次门户构建证据。

```sh
make mantis-hub mantis-portal
npm --prefix e2e ci --no-audit --no-fund
MANTIS_EXECUTION_TEST_MONGODB_URI="$LOCAL_MONGO_FIXTURE_URI" \
MANTIS_EXECUTION_BIN="$EXECUTION_BINARY" MANTIS_RUNNER_BIN="$RUNNER_BINARY" \
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_PORTAL_BIN="$PWD/bin/mantis/mantis-portal" \
MANTIS_PORTAL_WEB="$PWD/mantis/web/dist-portal" \
MANTIS_EXECUTION_PLAYWRIGHT="$PWD/e2e/node_modules/playwright/index.mjs" \
go test -mod=readonly -race ./internal/httpapi -run '^TestMongoExecutionBinaryProjectSchedulePortal$' -count=1 -v -timeout=7m
```

按实际 `MANTIS_OUT` 调整二进制路径。夹具要求已可用的本机 MongoDB 副本集和 Chrome。测试自建并清理数据库、Hub、两个 API、两个 Worker、Runner、Portal 和两个独立账号。Chromium 核对当前门户实际加载的 WASM 摘要，保存一条停用调度，由只读成员读回，校验旧记录的派发和无候选跳过状态，再确认写请求返回 403。第二套 API 独立读回同一版本。

桌面验收在私有源码快照中构建签名应用的临时副本，保留签名原版。真实团队窗口加载已经核验的门户资源。运行环境需有 macOS 图形会话和已解锁的钥匙串。

```sh
CARGO_TARGET_DIR="$PRIVATE_TARGET" TMPDIR="$PRIVATE_TMP" \
python3 -B e2e/mantis/build-wkwebview-team-review.py \
  "$SIGNED_APP" "$PRIVATE_APPS/MantisScheduleAcceptance.app" --reuse-signed-frontend

MANTIS_EXECUTION_TEST_MONGODB_URI="$LOCAL_MONGO_FIXTURE_URI" \
MANTIS_EXECUTION_BIN="$EXECUTION_BINARY" MANTIS_RUNNER_BIN="$RUNNER_BINARY" \
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_PORTAL_BIN="$PWD/bin/mantis/mantis-portal" \
MANTIS_PORTAL_WEB="$PORTAL_ASSET_DIR" \
MANTIS_PORTAL_NATIVE_DESKTOP="$PRIVATE_APPS/MantisScheduleAcceptance.app/Contents/MacOS/mantis-desktop" \
go test -mod=readonly -race ./internal/httpapi -run '^TestMongoExecutionBinaryProjectScheduleTauriPortal$' -count=1 -v -timeout=7m
```

该用例从团队工作台进入「管理 → 定时」，核对 WASM 摘要、停用定义、派发和跳过历史、只读账号的 403 及两套 API 读回。验收副本供测试使用。

本地 Tauri 原生桥的测试使用真实 Rust 绑定校验已认证会话、请求路径、写入载荷和历史读回。先在私有源码目录准备 `mantis/web/dist`。它可以来自本地前端构建或已核验签名包中的 `Contents/Resources/web`。上面的团队窗口构建脚本退出时会清理自己的临时前端，因此单独运行原生桥用例时需要保留这份输入。

```sh
cargo test --offline --locked --manifest-path mantis/web/src-tauri/Cargo.toml --bin mantis-desktop \
  execution::tests::native_project_schedule_calls_use_the_authenticated_execution_session -- --exact
```

如需手工核对本地工作台经原生桥连接 MongoDB API，在独立本地 Hub 配置相同的执行绑定，以执行账号的限域个人 Token 连接。重复保存与只读读回，结束后撤销夹具 Token。

执行服务按 Runner 身份、尝试编号和当前截止时间校验任务写入。旧版 Runner 可执行首次租约。接力启用前先升级对应 Runner，使它在领取后发送当前尝试编号。断线和回执重放的复验入口列在 [双端部署验收 6.4](../../openspec/changes/deliver-mantis-execution-desktop-web/verification.md#2026-12-13-运行故障与对账)。


包含执行界面的平台构建默认接管核心、LOOP 和管理入口。高级操作按 [默认入口映射](execution-ui-migration.md#默认入口映射) 进入兼容页。升级应用二进制及已嵌入前端时，沿用当前平台数据库及会话配置，核对同一个运行的详情、日志和审批状态。

需要逐批启用或实时回退时，在启动服务前配置 `MANTIS_EXECUTION_ROLLOUT_FILE`。如用 Compose，挂载整个配置目录并传入容器内的文件路径。可按下面的方式打开待验收批次或恢复旧默认入口。文件替换后刷新入口，Runner 与平台服务继续运行。

```sh
# rollout 指向已配置的本机文件路径
printf '%s\n' 'core,workbench,admin' > "${rollout}.next"
mv "${rollout}.next" "$rollout"

# 回退默认入口，同时保留 /execution/ 供排查
printf '%s\n' 'legacy' > "${rollout}.next"
mv "${rollout}.next" "$rollout"
```

新版默认模板加载独立客户端路由和当前 MUI 资源。部署健康检查使用 `/api/health`。打包许可和发布验证见 [验收记录](verification.md)。

## 3 数据库初始化 升级和核对

```sh
db="$PWD/bin/mantis/data/mantis.db"
make mantis-db-init MANTIS_DB="$db"
make -s mantis-db-status MANTIS_DB="$db"
```

初始化可以重复运行。已有数据库可在 Hub 停止写入且已保存一致备份后执行 `make mantis-db-upgrade MANTIS_DB="$db"`。正常启动时 Hub 会自动执行同一版本校验和迁移逻辑。在校验和迁移成功后才开始监听。检测到数据库版本超前、审计记录不符或 SQL 执行失败时，进程退出。

`db-status` 读取当前版本、目标版本和审计历史。核对 `schema_migrations` 中的版本、SQL 文件名、SHA-256、记录时间和来源。已验证的历史版本以 `legacy` 补录，新执行的版本以 `applied` 记录。升级 SQL、版本及成功记录在同一个 SQLite 事务提交。当前 SQLite 目录到 **SQL 062**。已从 macOS 安装映像启动并实测从 SQL 009 升级，原数据与历史账本可读。已发布的 SQL 保留原字节，后续用新序号递增。 [SQL 062 自签安装与升级](../../openspec/changes/deliver-mantis-execution-desktop-web/verification.md#72-macos-arm64-自签安装)

升级验证至少覆盖空库、重复初始化、上一版数据保留、篡改历史、失败事务回滚。部署备份应覆盖数据库与对应文件。优先在隔离目录演练恢复，核对版本、凭证、任务和文件引用，再切换服务。执行平台继续遵循自己的 SQL 迁移与发布流程。PostgreSQL 适配器已通过 SQL 058 至 059 升级、分权备份、恢复与网桥容量复验。物理双机容量仍须按部署拓扑验收。 [数据库支持范围](architecture.md#支持范围与升级路径)

### 恢复演练

使用 SQLite 的备份命令获取一致性副本。恢复文件必须是私有常规文件，Hub 启动前会核对权限。示例在独立目录演练：

```sh
umask 077
source_db="/path/to/running-hub/mantis.db"
restore_dir="$(mktemp -d)"
(
  cd "$restore_dir"
  sqlite3 "$source_db" '.backup restored.sqlite'
  chmod 600 restored.sqlite
  sqlite3 restored.sqlite 'PRAGMA integrity_check;'
)
make -s mantis-db-status MANTIS_DB="$restore_dir/restored.sqlite"
```

在隔离回环端口启动副本，验证项目访问、已审核任务、派发关联及文档内容。在相同权限模型下提供独立保管的 Owner 凭证。核对 SQLite 内保存的文档和备份文件版本，如部署另有外部文件引用，与数据库备份一起核对内容和访问条件。

## 4 开发验证与验收证据

在仓库根目录从隔离工作区执行。以下命令覆盖本轮常用的验证边界。

```sh
openspec validate bootstrap-hub-task-lifecycle --strict
openspec validate dispatch-hub-task-to-runner --strict
openspec validate complete-mantis-go-mvp --strict
openspec validate migrate-mantis-execution-ui-to-mui --strict
(cd mantis && go test -race -count=1 ./... && go vet ./...)
cargo fmt --manifest-path sdk/rust/Cargo.toml --check
cargo test --locked --manifest-path sdk/rust/Cargo.toml
cargo clippy --locked --manifest-path sdk/rust/Cargo.toml --all-targets -- -D warnings
npm --prefix packages/mantis-sdk test
```

变更编译依赖后按各包更新锁文件。修改执行平台 API 或 Runner 时，按 [派发验收命令](runner-dispatch.md#repeat-the-integration-acceptance) 运行真实 Runner 测试。修改 Hub schema 时执行真实临时库的初始化、升级和状态检查。修改 Web 或桌面时，在浏览器或安装后的应用中运行实际流程。历史验收、计时配置、适用范围和已知基线问题见 [验收记录](verification.md)。

SDK 协议验收复用真实 Runner 测试。准备好 TypeScript SDK 依赖及 Rust 工具链后，从根目录运行以下命令。测试生成隔离的项目、Hub 凭证、过期凭证和派发记录，同时运行两套 SDK 的 HTTP 验收。

```sh
make mantis-build
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" MANTIS_SDK_CONTRACT=1 \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
```

ZYMI HTTP 试点使用同一验收入口。先构建含 004 至 006 号迁移的 `zymi-workspace`，并准备名称以 `mantis_pilot_` 开头的空本机 PostgreSQL 数据库。测试通过本地 Console 会话夹具注入身份，实际启动 ZYMI 服务、Go Hub、执行平台和 Runner。测试会在数据库中保留样本与迁移记录。

```sh
MANTIS_HUB_BIN="$PWD/bin/mantis/mantis-hub" \
MANTIS_ZYMI_WORKSPACE_BIN="/path/to/zymi-workspace" \
MANTIS_ZYMI_TEST_DB="postgresql://127.0.0.1:5432/mantis_pilot_example" \
  go test -race -count=1 -timeout 4m -run '^TestMantisHubDispatchThroughRunner$' -v ./internal/runner
```

正式测试验收同时设置 `MANTIS_ZYMI_WORKSPACE_RUNNER_BIN` 和 `MANTIS_ZYMI_PLAYWRIGHT_SCRIPT`，分别指向 ZYMI Runner 与 Console 的 `workspace-web-smoke.mjs`。可通过 `MANTIS_ZYMI_CHROMIUM` 指定 Chrome 或 Chromium。再设置 `MANTIS_ZYMI_CONSOLE_COMPONENT` 指向 Console 的 `workspace-runs.vue`，即可验证运行详情与负责人审批。脚本使用 Console 已安装的 Vite、Vue、Element Plus 和 Playwright。

### 双机发布复验

使用当前构建的 CLI，连接已经配置主机信任和 SSH 登录的第二台机器。两台机器需能运行同一份验收二进制。脚本核对两机身份和二进制 SHA-256，在本机回环启动独立 Hub，并通过 SSH 加密转发让远端 MCP 进程访问同一 Hub。测试使用临时数据库、项目和凭证，正常退出后清理测试目录与转发。

```sh
node e2e/mantis/hub-collaboration.mjs /path/to/mantis-hub tester@peer-host
```

用 `--local` 替代 SSH 目标可以彩排。输出 `scope` 为 `same-host` 时，只记录本机验收。SSH 模式拒绝与本机相同的机器身份。两种模式均使用 20 秒租约、1 秒回收扫描和 5 秒 stdio 心跳。

SSH 默认使用批处理模式。环境已配置标准 `SSH_ASKPASS` 凭证提供器时，可设置 `SSH_ASKPASS_REQUIRE=force` 完成一次交互认证。验收入口使用已信任的主机密钥，并通过同一个 SSH 连接完成剩余传输。

1. 导入一份含 `1.1`、依赖 `1.1` 的 `1.2` 和独立 `2.1` 的测试 `tasks.md`。两机并发运行 MCP `next_task`，应分别领取 `1.1` 和 `2.1`。
2. 持有 `1.1` 的进程写快照、上传两版文档后退出。另一机依靠续租保有 `2.1`，在租约回收后领到 `1.1` 的新代次，能读取快照、回收说明和两版文档。对照旧租约写入返回 409 `LEASE_LOST`。
3. 第二台机器提交 `1.1` 待审核。Owner 针对本轮提交批准，由保有原始工作区的一端执行 `sync`。`git diff -- tasks.md` 应只显示 `1.1` 从 `[ ]` 变为 `[x]`。
4. 让一台机器运行 `backup -watch` 备份测试文件。在另一台机器执行 `restore`，比较源文件与恢复件的 SHA-256。预先创建同名文件以检验冲突副本，并检查日志中的测试凭证和敏感字段。

成功时，脚本输出包含配置、接手耗时、审核代次、Git diff、恢复哈希和作用域的 JSON。将实际双机结果更新到 [验收记录](verification.md) 及 OpenSpec 第 2.9、7.1、7.5 项。历史双机验收基线和当前构建分别记录。[验收脚本](../../e2e/mantis/hub-collaboration.mjs) · [CLI 与 MCP 命令](../../mantis/README.md)

## 5 下一阶段实施顺序

以 [OpenSpec MVP 开发任务](../../openspec/changes/complete-mantis-go-mvp/tasks.md) 的分组和验收前置为执行清单。下表包含 MVP 及后续方向。

| 里程碑 | 研发任务 | 可验收结果 |
| --- | --- | --- |
| A MVP 双机签收 | 两台独立 Apple Silicon Mac 已用同一归档通过发布验收。后续构建可复用此入口 | 已核对唯一认领、旧租约 409、最新快照、第 2 代审批、`tasks.md` diff 和五项恢复哈希 |
| B ZYMI 目标环境 | 将已在隔离环境验证的项目 HTTP 绑定接入目标环境。用真实 Console 身份和项目成员验证 | 原任务关联运行及取证，固定候选修订产生正式测试证据，最终签收留在 ZYMI |
| C Hub PostgreSQL | 提取以业务事务为单位的存储边界，补 PostgreSQL 驱动、独立 SQL 迁移与双后端契约测试。建立迁移、备份和恢复记录 | 两个后端验证并发领单、租约拒写、交接原子性、事件与版本审计。演练从 SQLite 切换并核对完整性 |
| D 团队统一入口 | 对接登录和项目映射，依 [执行平台 MUI 迁移计划](execution-ui-migration.md) 分批迁移页面。多租户与资源配额单独验收 | 用户通过统一入口访问授权项目、任务和运行。测试查询、订阅、产物和执行资源的隔离 |

更新外部 API 时保留调用方已使用的字段和错误码。在新增或变更行为前创建对应 OpenSpec change，以场景表达预期、故障和退出条件。运行测试后再记录已验收项。Mantis 品牌、Hub 业务和上游同步按 [架构中的命名约定](architecture.md#上游基线与品牌) 识别。

## 6 单机单进程预研

本地默认交付 Tauri 与 Go Hub sidecar。如果交付明确要求应用宿主与 Hub 同进程，再验证 cgo 路径。先把 Go Hub 的装配从 CLI 中分出可调用入口，封装有版本的 C ABI。宿主负责启动、停止和路由，Go 侧管理任务、数据库和租约。

预研以单个本地任务流程为范围，验证初始化、迁移、调用和正常关闭，明确错误码、缓冲区分配与释放、并发限制、线程阻塞和应用崩溃行为。分别验证目标平台的链接、签名或发布包。现有 HTTP API 作为外部 Agent 与远端部署的兼容入口。Runner 与沙箱仍由执行平台部署。

[Go 的 C 共享库与静态归档](https://pkg.go.dev/cmd/go#hdr-Build_modes)
