# 团队项目协作设计

## 项目与执行边界

Hub 项目 ID 是任务与协作的授权范围。关联仓库可以有多个。Orca 项目、Worktree 和会话标识可用于定位执行位置。Orca 中的 Codex 与 CLI Agent 通过同一 MCP 契约接入。固定步骤、测试和节点审批继续可用 LoopForge Runner。

## 任务事件和幂等

复用任务备注、进度心跳、检查点、交接、任务详情和审核入口。进度、交接及检查点写入以项目、任务、实例、尝试和租约代次校验当前持有者。保留原请求 ID，重放返回原回执。已让渡或过期的代次拒绝新写入。

正式 Agent 提问由原任务和尝试承载，保存提问 ID、作者实例、问题和有效状态。答复校验有权操作原任务的人员及所查看的提问版本，写入相同任务。项目动态和待处理收件箱是对原对象的授权读取。Phase 1 用已有 task note 作为提问和回复的基础通信验收，并单列正式提问状态、幂等答复和待处理验收，区分备注回执与完整提问回执。

### 正式提问合同

SQLite 和 PostgreSQL Hub 在 `GET /api/hub/v1/capabilities` 公布 `task_questions`。以下 REST 路径均使用 `POST` 和 JSON 请求体，MCP 使用同形参数。

| REST 路径（`/api/hub/v1` 下） | MCP 工具 | 关键字段 |
| --- | --- | --- |
| `/tasks/questions/ask` | `ask_task_question` | `project`、`task_id`、`attempt`、`lease_generation`、`claim_token`、`recipient_id`、`body`、`request_id` |
| `/tasks/questions/answer` | `answer_task_question` | `project`、`task_id`、`attempt`、`lease_generation`、`question_id`、`expected_version`、`body`、`request_id` |
| `/tasks/questions/list` | `list_task_questions` | `project`、`task_id`，可指定 `question_id` 定位或以 `after`、`limit` 分页 |
| `/tasks/questions/open` | `list_open_task_questions` | `project`，可用 `after`、`limit` 分页 |

提问要求已登记且仍有效的会话实例持有精确的任务尝试和租约代次。Hub 从登记记录取得作者和会话。接收人使用项目 Hub 身份 ID，Owner 由 `owner` 表示。答复仅由指定且现时拥有项目写权限的身份提交。提问及答复均不续租。两个命令返回 `question_id`、任务坐标和已提交的 `version`。当前授权身份复用原请求与 `request_id` 可恢复原回执，更换参数会返回 `CONFLICT`，旧租约只能读取已提交的回执。任务范围凭证使用 `question-ask`、`question-answer` 和 `read` 操作授权。

任务有权读取者可定位提问及答复。记录状态为 `open`、`answered` 或 `stale`。项目待办仅返回当前身份仍可答复的提问坐标与时间，不包含正文。两种列表返回 `items`，存在下一页时返回 `next_cursor`。尝试或代次变化、租约到期、权限失效或答复完成后，项目待办不再返回该提问。旧备注原样保留。

PostgreSQL 使用 `MANTIS_CONSOLE_ACCOUNTS_FILE` 启用已有的控制台账户登记入口。服务只根据配置中的账户和项目发放会话凭证，并在同一个提交中保存实例、凭证和登记回执。已有 `mcp stdio --account` 使用该入口及实例心跳。SQLite 保留现有登记流程。

MongoDB 和 ScyllaDB 的 REST 返回 `STORAGE_UNAVAILABLE`，MCP 工具保持隐藏。SQLite 与 PostgreSQL 的原生备份保留各自记录。存在未映射的会话、问题或回执时，受影响的跨引擎切换流程拒绝冻结和投影。

## 跨项目任务链接

保存源项目和任务、目标项目和任务、关系类型、创建人和记录时间。创建者须能写源任务并读目标任务。读取要求两端均可读。撤权、目标删除或链接解除后，列表、计数、通知与深链接按新权限重算，拒绝目标细节泄漏。链接以引用方式传递。目标项目正文、产物、Git 凭证和 Agent 令牌继续由各自权限管理。

### SQLite 跨项目关联合同

SQLite 在 `GET /api/hub/v1/capabilities` 公布 `task_links`。普通调用者使用 `Authorization` 提交当前项目凭证，并在 `X-Mantis-Peer-Authorization: Bearer …` 提交另一项目凭证。两枚凭证必须有当前通道的有效授权，并属于同一个 Hub 身份。后台按实时项目授权和所用凭证的任务范围检查两端。Owner 按原有全局授权访问。应用在同源或直接 HTTP 连接中传递请求头，链接和 MCP 参数只传任务坐标。

| REST（`/api/hub/v1` 下） | MCP 工具 | 关键字段 |
| --- | --- | --- |
| `POST /tasks/links/create` | `create_task_link` | `source` 和 `target` 各含 `project`、`task_id`，另有 `relation: related`、`request_id` |
| `POST /tasks/links/delete` | `delete_task_link` | 原 `source`、原 `target`、`link_id`、`expected_revision`、`request_id` |
| `POST /tasks/links/list` | `list_task_links` | `anchor` 包含任一端的 `project`、`task_id`，可传 `link_id` 定位或用 `after`、`limit` 分页 |
| `GET /projects/{project}/tasks/{task}/links/{link}` | 同 `list_task_links` 的 `link_id` 定位 | 路径传入锚点坐标和关联 ID |
| `POST /projects/task-link-activity` | `list_task_link_activity` | `project`，可传 `after`、`limit` |

创建和删除要求原源端写权限及目标任务读权限，任务范围凭证使用 `link` 和 `read` 操作授权。读取要求从任一锚点分别取得两端当前读权限。每对任务最多有一条有效 `related` 关联。反向创建复用原关联的 ID 和修订。删除以原方向和当前修订提交，原回执按 `request_id` 幂等恢复，并重新校验两端授权。删除后创建新关联使用新 ID。

项目动态按当前授权投影有效关联，只在授权筛选后分页。活动记录返回原任务坐标、创建时间和创建人。通用项目事件流及通知暂不发出跨项目关联记录。同窗口动态和通知接入仍需使用该授权来源。两端权限缺失、原任务删除或关联撤销后，关联从活动和任务列表移除，按旧链接定位返回未找到。

PostgreSQL、MongoDB 和 ScyllaDB 目前不提供此接口。SQLite 原生备份保留关联及回执。跨引擎切换在目标能保存关联与原回执前拒绝冻结或投影已使用该功能的 SQLite 数据库。

## 双机接力

首期使用 SQLite 和两个账户绑定或独立项目实例。A 与 B 在同一项目并行领两项任务。A 通过原任务备注记录进度和提问。B 查看同一任务。A 持有租约期间，B 在自己的关联任务留下引用和反馈，并提交自己的任务。正式提问答复将由独立授权入口写回原任务。原任务换租约后，B 可补写原任务决定。A 保存含 Git SHA 和下一步的检查点。验收环境停止 A 的续租，等待测试租约回收。B 重新领取原任务，验证可读取检查点并从同一 SHA 继续。重新运行 A 的旧写入以核对拒绝。管理员核对项目事件和审核回写。另一项目凭证通过 MCP 验证无法读取任务、备注或检查点。

通过既有客户端或授权脚本执行，可先核对 MCP 权限与持久记录。真实 Orca 会话与真实模型验证记录客户端和模型种类。两种验收分别标注。缩时租约仅用于隔离测试数据，报告记录实际 TTL 与回收时长。
