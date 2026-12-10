import { MantisSdkError } from "@mantis/sdk";
import type { HubStatus, HubTask } from "@mantis/sdk";

export const labels: Record<HubStatus, string> = {
  todo: "待办",
  doing: "进行中",
  review: "待审核",
  done: "已完成",
  blocked: "已阻塞",
};
export const timelineLabels: Record<string, string> = {
  project_created: "创建项目",
  task_created: "任务创建",
  task_updated: "任务更新",
  task_reordered: "任务排序",
  dependency_added: "添加依赖",
  dependency_removed: "移除依赖",
  plan_imported: "导入计划",
  spec_synced: "确认回写",
  spec_sync_conflict: "回写冲突",
  task_claimed: "领取任务",
  lease_expired: "租约过期",
  task_handoff: "提交交接",
  snapshot_saved: "保存快照",
  review_approve: "审核通过",
  review_reject: "打回返工",
  dependency_reopened: "依赖重新打开",
  dispatch_unresolved: "派发待对账",
  dispatch_cancel_requested: "已请求取消",
  dispatch_authority_revoked: "执行授权已撤销",
  dispatch_occupancy_released: "已释放派发占用",
  dispatch_retry_enabled: "任务恢复待领",
  registration_pending: "Agent 注册待批准",
  enrollment_issued: "签发 Agent 注册码",
  registration_approved: "批准 Agent 注册",
  registration_rejected: "拒绝 Agent 注册",
  registration_expired: "Agent 注册过期",
  registration_claimed: "Agent 领取注册凭证",
  agent_credential_rotated: "轮换 Agent 凭证",
  agent_credential_renewed: "续期 Agent 凭证",
  agent_credential_issued: "签发独立 Token",
  agent_credential_revoked: "撤销独立 Token",
  agent_project_grant_updated: "保存 Agent 项目授权",
  agent_project_grant_revoked: "撤销 Agent 项目授权",
  agent_revoked: "撤销 Agent 凭证",
};
export const syncLabels = {
  pending: "等待回写 tasks.md",
  synced: "已同步 tasks.md",
  conflict: "回写冲突",
};
export const message = (error: unknown) =>
  error instanceof Error ? error.message : "连接 Hub 失败";

export function writeMayHaveCommitted(error: unknown) {
  return error instanceof MantisSdkError && (
    error.code === "COMMIT_UNKNOWN" || ["network", "timeout", "protocol", "cancelled"].includes(error.kind) ||
    error.status === 408 || (error.status ?? 0) >= 500
  );
}
export const dateTime = (time?: string) =>
  time ? new Date(time).toLocaleString("zh-CN") : "—";
export const taskTitle = (task: Pick<HubTask, "title" | "spec_key">) =>
  task.title.startsWith(`${task.spec_key} `)
    ? task.title.slice(task.spec_key.length + 1)
    : task.title;
export function newRequestID(prefix: string) {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return prefix + "-" + Array.from(bytes, (value) => value.toString(16).padStart(2, "0")).join("");
}
