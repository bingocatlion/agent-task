import type { HubCredentialPermission } from "@mantis/sdk";

export const credentialChannelLabels = { both: "REST 与 MCP", rest: "仅 REST", mcp: "仅 MCP（含 stdio）" };

export const resourceLabels = { task: "任务", document: "文档", memory: "记忆" };
export type PermissionResource = keyof typeof resourceLabels;
export type PermissionScope = "project" | "task" | "change" | "agent";

export const credentialActions: Record<PermissionResource, Record<string, string>> = {
  task: {
    read: "读取任务", update: "编辑任务", claim: "指定领单", heartbeat: "续租",
    note: "添加笔记", snapshot: "保存快照", resume: "恢复租约", release: "释放租约", handoff: "交接", review: "独立审核",
  },
  document: { read: "读取文档", write: "写入文档" },
  memory: { read: "读取记忆", write: "写入记忆", delete: "删除记忆" },
};

export const documentScopeLabels = { project: "项目文档", change: "变更文档", task: "任务文档" };
export const memoryScopeLabels = { project: "项目记忆", task: "任务记忆", agent: "该 Agent 的私有记忆" };

const coordinate = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

export function permissionVersionValid(version: string): boolean {
  return version === "" || (/^[1-9]\d*$/.test(version) && Number.isSafeInteger(Number(version)));
}

export function permissionResourceID(resource: PermissionResource, scope: PermissionScope, name: string,
  task: string, change: string, agent: string, version: string): string {
  if (resource === "task") return task;
  if (!permissionVersionValid(version)) return "";
  if (resource === "document") {
    if (!coordinate.test(name)) return "";
    const parent = scope === "task" ? task : change;
    if (scope !== "project" && !coordinate.test(parent)) return "";
    return (scope === "project" ? `project/${name}` : `${scope}/${parent}/${name}`) +
      (version === "" ? "" : `/versions/${version}`);
  }
  const invalidPath = /[\\:\r\n\u0000]/u.test(name) || name.split("/").some(part => !part || part === "." || part === "..");
  if (invalidPath || new TextEncoder().encode(name).length > 512) return "";
  const parent = scope === "task" ? task : agent;
  if (scope !== "project" && !coordinate.test(parent)) return "";
  return (scope === "project" ? `project:${name}` : `${scope}:${parent}:${name}`) +
    (version === "" ? "" : `:version:${version}`);
}

export function credentialPermissionLabel(item: HubCredentialPermission, context: {
  agent: string;
  taskTitle: (id: string) => string | undefined;
}): string {
  const { resource, resource_id, action, channel } = item;
  const actions = credentialActions[resource as PermissionResource];
  const revision = resource_id.match(/(?:\/versions\/|:version:)([1-9]\d*)$/);
  const coordinate = revision ? resource_id.slice(0, revision.index) : resource_id;
  let target = coordinate;
  if (resource === "task") {
    target = context.taskTitle(coordinate) ?? coordinate;
  } else if (resource === "document") {
    const [scope, first, second] = coordinate.split("/");
    if (scope === "project") target = `项目文档 · ${first}`;
    if (scope === "change") target = `变更文档 · ${first} / ${second}`;
    if (scope === "task") target = `任务文档 · ${context.taskTitle(first) ?? first} / ${second}`;
  } else if (resource === "memory") {
    const [scope, first, second] = coordinate.split(":");
    if (scope === "project") target = `项目记忆 · ${first}`;
    if (scope === "task") target = `任务记忆 · ${context.taskTitle(first) ?? first} / ${second}`;
    if (scope === "agent" && first === context.agent) target = `私有记忆 · ${second}`;
  }
  const version = revision ? ` · 版本 ${revision[1]}` : "";
  return `${target}${version} · ${actions?.[action] ?? action} · ${credentialChannelLabels[channel]}`;
}
