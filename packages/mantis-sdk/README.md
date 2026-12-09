# Mantis SDK

供 Mantis 的 Web、Tauri 管理后台及 Node.js 工具使用的 TypeScript 客户端。`sdk.hub` 提供 Mantis 任务中心接口，`sdk.platform` 封装 LoopForge 管理 API。上游平台类型由固定版本的 LoopForge OpenAPI 生成。

参考 miniApp console SDK 的实例隔离、凭证提供器、公共请求处理和业务模块分层。客户端只持有当前服务配置，调用方负责登录和凭证存储。

签发独立凭证时，可向 `hub.issueAgentCredential` 传入最后一个可选参数 `requestId`，或在 `hub.issueResourceCredential` 的输入中提供 `request_id`。中断后以相同的 Owner 凭证、请求 ID 和参数重试，恢复仍有效的原凭证。

`hub.createProject`、`hub.createEnrollment` 和 `hub.createApprovalEnrollment` 接受可选的 `requestId`。响应中断后，用原参数和请求 ID 重试。注册码只可由原 Owner 凭证取回，并且必须尚未使用且仍有效。

`hub.revokeAgent(agentId, requestId)` 可恢复指定 Agent 的停用确认。同一主项目中的请求 ID 只对应一次操作。Agent 后续轮换凭证时，重放旧请求会保留替换凭证。

使用 `hub.bindRuleSet`、`hub.unbindRuleSet` 或 `hub.updateRuleVariables` 时，可在输入中提供 `request_id`。响应中断后用原参数重试。重放返回原确认，并保留后来保存的配置。

`hub.putRuleGrant` 和 `hub.saveRuleOverride` 也支持 `request_id`。Agent 重试覆盖时需要原凭证和当前通道的有效委托。

使用 `hub.createRuleSet` 或 `hub.saveRuleFile` 时，保持原规则集、输入和 `request_id` 即可恢复丢失的写入响应。

`hub.publishLegacyRule` 和 `hub.bindLegacyRule` 可以用原请求 ID 恢复旧式规则版本或固定版本确认。

使用 `hub.claimTask(project, taskId, { requestId })` 为指定领单保留原请求键。调用 `heartbeat`、`addTaskNote`、`saveSnapshot`、`handoff`、`putMemory` 或 `putDocument` 时，将稳定的 `request_id` 与原输入一起保存。交接必须提供该字段。应答中断后，使用同一身份、原字段和原租约代次重试。交接回执的 `next_lease_lost` 表示原接续租约已失效。

## 接入浏览器

```ts
import { createMantisClient } from "@mantis/sdk";

const sdk = createMantisClient({
  baseUrl: window.location.origin,
  credentials: { mode: "session" },
});

const [project] = await sdk.platform.projects.list();
if (project) {
  const page = await sdk.platform.issues.list({ projectId: project.id, limit: 30 });
  renderIssues(page);
}
```

`session` 使用同源 Cookie。个人 Token 管理仍依赖已有的登录会话。前后端独立部署时，可以通过同源反向代理转发 API。

## 接入 Tauri 或 Node.js

```ts
import { createMantisClient } from "@mantis/sdk";

const sdk = createMantisClient({
  baseUrl: "http://127.0.0.1:7420",
  credentials: { mode: "bearer", getToken: readAccessToken },
  // 可注入符合 Fetch 接口的传输。使用 Tauri 插件时配置允许的地址。
  // fetch: tauriFetch,
});

await sdk.hub.whoami();
```

`readAccessToken` 由应用提供，可从原生凭证存储读取，也可返回 Promise。连接其他服务或切换身份时创建新实例。认证、启动 Hub 和访问系统资料仍由宿主负责。数据请求默认不重放，也不会跟随重定向。

## API 模块

| 模块 | 已封装操作 |
| --- | --- |
| `system` | 健康状态、能力清单 |
| `projects`、`repositories` | 项目列表、详情和创建，仓库列表 |
| `issues`、`tasks` | 需求列表、详情、创建及派发，读取平台执行任务 |
| `workflows`、`runs` | 工作流列表、发起运行、读取日志和产物、审批、驳回、取消 |
| `personalTokens` | 基于浏览器会话列出、创建和撤销上游个人 Token |

`sdk.hub` 提供项目、任务、时间线、审核、Agent 在线状态、计划和记忆检索。Hub 请求使用 Hub 的 Owner 或 Agent Token。上游执行任务通过 `sdk.platform.tasks` 管理。其它已上线端点可使用 `sdk.http.json<T>()` 调用。

服务端集成可用 `sdk.platform.runs.dispatch()` 提交已持久化的派发键与目标，响应丢失后用 `runs.byDispatchKey(projectId, key)` 查询。两项接口均核对响应的项目。Hub 和执行平台分开部署时，用各自地址与凭证初始化独立客户端。

## 记忆版本

```ts
const ref = { project: "demo", scope: "project", key: "bugfix/retry" } as const;
const note = await sdk.hub.memory({ ...ref, version: 2 });
```

`putMemory` 使用 `expected_version` 追加修订。调用 `deleteMemory` 时传入当前版本和由应用保存的 `request_id`，可使用相同请求重放删除回执。任务范围的写入和删除需提供当前租约参数。精确版本 Token 的读取请求需要明确传入 `version`。

Owner 同步工作区文件前，使用 `memoryFileSyncReceiptQuery(upload)` 计算回执坐标，并持久化返回的 `project`、`request_id` 和 `input_sha256`。随后调用 `sdk.hub.syncMemoryFile(upload)`。应答丢失后，用当前项目的 Owner 凭证调用 `sdk.hub.memoryFileSyncReceipt(savedQuery)`，即使原文件已经修改或删除，也能查询原结果。返回 `{}` 时仍需保留待确认状态；摘要与原输入不符时返回 `409 CONFLICT`。摘要计算需要支持 Web Crypto 的运行环境，例如 HTTPS 页面或支持该接口的 Node.js。

解决文件冲突时，用 `memoryFileResolutionReceiptQuery(decision)` 保存原决定的坐标，再调用 `sdk.hub.resolveMemoryFileConflict(decision)`。断连后用 `sdk.hub.memoryFileResolutionReceipt(savedQuery)` 查询。决定的回执与上传的回执各自按原请求查找。查询只传项目、请求 ID 和摘要。

## 运行事件

```ts
const abort = new AbortController();

try {
  for await (const event of sdk.platform.runs.events(runId, {
    signal: abort.signal,
    logsAfter: 0,
    maxReconnects: 3,
  })) {
    consumeRunUpdate(event);
    if (event.run.status === "succeeded") break;
  }
} finally {
  abort.abort();
}
```

订阅使用 SSE，断线后按日志和遥测序号尝试重连。上游事件只携带近期增量。需要完整历史或填补序号缺口时，调用 `runs.logs()` 和 `runs.telemetry()` 分页读取。SPA 卸载页面时可通过 AbortSignal 取消订阅。

错误统一为 `MantisSdkError`，其中包含错误种类、HTTP 状态及服务端提供的错误码和请求 ID。生成类型描述接口契约，JSON 由请求层解析，权限与任务约束由服务端判定。

## 构建

```sh
npm ci
npm run generate  # 从固定的 LoopForge 提交生成 types；普通构建使用已提交的文件
npm run build
```

生成器校验上游 OpenAPI 文件哈希。上游许可见 [LOOPFORGE-LICENSE.txt](./LOOPFORGE-LICENSE.txt)。
