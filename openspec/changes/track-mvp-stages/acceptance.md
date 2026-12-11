# SQLite Hub MVP 阶段验收

- TestMVPStageImportAndClaim 通过真实 MCP 客户端领单，核对 change 默认阶段、任务覆盖、重导、未分配组、审核计数、权限和恢复继承。
- Chromium 通过真实 Hub 页面上传 tasks.md，预览并导入至 mvp-1；在计划页把一项任务覆盖到 mvp-2，再从任务看板按阶段筛选并打开原任务核验。
- SQLite Hub、CLI 和 SQLite storage 回归覆盖旧结构升级期间的读操作。项目技术方案记录了 API 与计数口径。
