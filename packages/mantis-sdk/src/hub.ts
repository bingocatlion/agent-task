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
export type HubStatus = "todo" | "doing" | "review" | "done" | "blocked";
export interface HubTask {
  id: string;
  change: string;
  spec_key: string;
  title: string;
  status: HubStatus;
  attempt: number;
  priority: number;
  claimed_by?: string;
  lease_until?: string;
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
    branch?: string;
    commit?: string;
  };
  review_feedback?: string;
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
}
export interface HubReview {
  project: string;
  task_id: string;
  verdict: "approve" | "reject";
  note?: string;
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
    searchMemory: (project: string, text: string, options?: CallOptions) =>
      http.json<HubMemory[]>(`${api}/memory/search`, {
        ...options,
        method: "POST",
        json: { project, text },
      }),
  };
}
export type HubApi = ReturnType<typeof createHubApi>;
