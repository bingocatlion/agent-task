import { encodePathSegment } from "./transport.js";
import type { CallOptions, HttpClient } from "./transport.js";

export interface HubIdentity {
  agent_id: string;
  name: string;
  owner: boolean;
  project?: string;
  scope?: "read" | "write" | "admin";
}
export interface HubProject {
  id: string;
  deps_unblock_on: "review" | "done";
}
export interface HubAgent extends HubIdentity {
  machine: string;
  model: string;
  state: string;
  task_id?: string;
  last_heartbeat_at?: string;
  last_used_at?: string;
  expires_at: string;
}
export type HubAgentScope = NonNullable<HubIdentity["scope"]>;
export interface HubIssuedAgent extends HubIdentity {
  token: string;
  expires_at: string;
}
export type HubStatus = "todo" | "doing" | "review" | "done" | "blocked";
export interface HubTaskDependency {
  id: string;
  change: string;
  spec_key: string;
  title: string;
  status: HubStatus;
  satisfied: boolean;
}
export interface HubTask {
  id: string;
  change: string;
  spec_key: string;
  title: string;
  status: HubStatus;
  attempt: number;
  submission_revision?: number;
  spec_sync_status?: "pending" | "conflict" | "synced";
  priority: number;
  claimed_by?: string;
  lease_until?: string;
  dependencies?: HubTaskDependency[];
}
export interface HubTaskDetail extends HubTask {
  notes: {
    id: number;
    author: string;
    kind: string;
    body: string;
    created_at: string;
  }[];
  snapshot?: {
    next_step: string;
    summary?: string;
    repo?: string;
    branch?: string;
    commit?: string;
    artifacts?: string[];
  };
  snapshot_author?: string;
  review_feedback?: string;
  documents?: HubDocument[];
}
export interface HubPlan {
  change: string;
  goal: string;
  updated_at: string;
  task_count: number;
}
export interface HubEvent {
  cursor: number;
  task_id?: string;
  actor: string;
  kind: string;
  status?: HubStatus;
  at: string;
}
export interface HubMemory {
  key: string;
  body: string;
  version: number;
  author: string;
  scope: string;
  task_id?: string;
  owner?: string;
}
export type HubRuleTarget = "codex" | "claude" | "cursor";
export interface HubEffectiveRules {
  filename: string;
  rules: Array<{ slug: string; version: number; body: string; author: string; created_at: string }>;
}
export interface HubDocumentScope {
  project: string;
  change?: string;
  task_id?: string;
}
export interface HubDocument extends HubDocumentScope {
  name: string;
  version: number;
  media_type: string;
  author: string;
  created_at: string;
  size: number;
}
export interface HubReview {
  project: string;
  task_id: string;
  verdict: "approve" | "reject";
  note?: string;
  expected_submission_revision?: number;
  review_request_id?: string;
}

export type HubDispatchStatus = "submitting" | "unresolved" | "running" | "succeeded" | "failed" | "cancelled";
export type HubDispatchAction = "inspect" | "cancel" | "release" | "retry";

export interface HubDispatchTarget {
  id: string;
  version: number;
  base_url: string;
  platform_project: string;
  workflow_id: string;
  runner_id: string;
}

export interface HubDispatchSummary {
  request_id: string;
  attempt: number;
  status: HubDispatchStatus;
  workflow_id?: string;
  runner_id?: string;
  run_id?: string;
  run_url?: string;
  platform_project?: string;
  cancel_requested?: boolean;
  release_pending?: boolean;
  automatic?: boolean;
  can_resume?: boolean;
  evidence?: string;
}

export interface HubTaskDispatch {
  targets: HubDispatchTarget[];
  dispatch?: HubDispatchSummary;
}

export interface HubProjectDispatch extends HubDispatchSummary {
  task_id: string;
  title: string;
  spec_key: string;
}

export interface HubDispatchReceipt {
  task_id: string;
  attempt: number;
  status: HubDispatchStatus;
  run_id?: string;
}

const api = "/api/hub/v1";
function projectPath(project: string) {
  return `${api}/projects/${encodePathSegment(project)}`;
}

export function createHubApi(http: HttpClient) {
  return {
    whoami: (options?: CallOptions) =>
      http.json<HubIdentity>(`${api}/whoami`, options),
    projects: (options?: CallOptions) =>
      http.json<HubProject[]>(`${api}/projects`, options),
    createProject: (input: HubProject) =>
      http.json<HubProject>(`${api}/projects`, { method: "POST", json: input }),
    tasks: (project: string, options?: CallOptions) =>
      http.json<HubTask[]>(`${projectPath(project)}/tasks`, options),
    task: (project: string, id: string, options?: CallOptions) =>
      http.json<HubTaskDetail>(
        `${projectPath(project)}/tasks/${encodePathSegment(id)}`,
        options,
      ),
    agents: (project: string, options?: CallOptions) =>
      http.json<HubAgent[]>(`${projectPath(project)}/agents`, options),
    createAgent: (project: string, name: string, scope: HubAgentScope) =>
      http.json<HubIssuedAgent>(`${api}/agents`, { method: "POST", json: { project, name, scope } }),
    rotateAgent: (id: string) =>
      http.json<HubIssuedAgent>(`${api}/agents/${encodePathSegment(id)}/rotate`, { method: "POST" }),
    revokeAgent: (id: string) =>
      http.json<Record<string, never>>(`${api}/agents/${encodePathSegment(id)}`, { method: "DELETE" }),
    plans: (project: string, options?: CallOptions) =>
      http.json<HubPlan[]>(`${projectPath(project)}/plans`, options),
    events: (project: string, after: number, options?: CallOptions) =>
      http.json<{ items: HubEvent[]; next_cursor: number }>(
        `${projectPath(project)}/events`,
        { ...options, query: { after } },
      ),
    review: (input: HubReview) =>
      http.json<HubTaskDetail>(`${api}/tasks/review`, {
        method: "POST",
        json: input,
      }),
    taskDispatch: (project: string, task: string, options?: CallOptions) =>
      http.json<HubTaskDispatch>(`${projectPath(project)}/tasks/${encodePathSegment(task)}/dispatch`, options),
    projectDispatches: (project: string, options?: CallOptions) =>
      http.json<HubProjectDispatch[]>(`${projectPath(project)}/dispatches`, options),
    dispatchTask: (project: string, task: string, requestId: string, target: HubDispatchTarget) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/submit`, { method: "POST", json: {
        project, task_id: task, request_id: requestId, base_url: target.base_url,
        platform_project: target.platform_project, workflow_id: target.workflow_id,
        binding_id: target.id, binding_version: target.version,
      } }),
    resumeDispatch: (project: string, requestId: string, options?: CallOptions) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/submit`, { ...options, method: "POST", json: {
        project, request_id: requestId, resume: true,
      } }),
    controlDispatch: (project: string, requestId: string, action: HubDispatchAction) =>
      http.json<HubDispatchReceipt>(`${api}/dispatches/reconcile`, { method: "POST", json: {
        project, request_id: requestId, action,
      } }),
    searchMemory: (project: string, text: string, options?: CallOptions) =>
      http.json<HubMemory[]>(`${api}/memory/search`, {
        ...options,
        method: "POST",
        json: { project, text },
      }),
    memoryHistory: (project: string, entry: Pick<HubMemory, "scope" | "key" | "task_id">, options?: CallOptions) =>
      http.json<HubMemory[]>(`${api}/memory/history`, { ...options, method: "POST", json: {
        project, scope: entry.scope, key: entry.key, task_id: entry.task_id,
      } }),
    projectRules: (project: string, target: HubRuleTarget, options?: CallOptions) =>
      http.json<HubEffectiveRules>(`${api}/rules/resolve`, { ...options, method: "POST", json: { project, target } }),
    documents: (scope: HubDocumentScope, options?: CallOptions) =>
      http.json<HubDocument[]>(`${api}/documents/list`, { ...options, method: "POST", json: scope }),
    document: (ref: Pick<HubDocument, "project" | "change" | "task_id" | "name" | "version">, options?: CallOptions) =>
      http.json<HubDocument & { content: string }>(`${api}/documents/get`, { ...options, method: "POST", json: {
        project: ref.project, change: ref.change, task_id: ref.task_id, name: ref.name, version: ref.version,
      } }),
  };
}
export type HubApi = ReturnType<typeof createHubApi>;
