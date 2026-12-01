// SPDX-License-Identifier: GPL-3.0-only
import { createMantisClient, MantisSdkError } from "@mantis/sdk";
import type { CallOptions, Issue, Project, Run, StartRunInput } from "@mantis/sdk";

const segment = (value: string) => encodeURIComponent(value);
export const runPath = (id: string) => `/api/runs/${segment(id)}`;
export const issuePath = (id: string) => `/api/issues/${segment(id)}`;
export const client = createMantisClient({
  baseUrl: window.location.origin,
  credentials: { mode: "session" },
});
const { http, platform } = client;

export type Session = {
  authRequired?: boolean;
  loginUrl?: string;
  user?: { id: number; loginName: string; chineseName?: string; isGuest: boolean; isPlatformAdmin?: boolean };
};
export type RunAction = "approve" | "reject" | "pause" | "resume" | "cancel" | "retry" | "decline-retry" | "pass" | "refresh-sop" | "delete";
type RestoreState = { status?: string; error?: string };

export const executionApi = {
  ...platform,
  session: (options?: CallOptions) => http.json<Session>("/api/auth/current", {
    ...options, query: { return_url: window.location.href },
  }),
  logout: () => http.json<unknown>("/api/auth/logout", { method: "POST" }),
  runsIn: (projectId: string, options?: CallOptions) => http.json<Run[]>("/api/runs", {
    ...options, query: { projectId: projectId || undefined },
  }),
  startRun: (value: StartRunInput & { runnerId?: string }) =>
    http.json<Run>("/api/runs", { method: "POST", json: value }),
  issuesIn: async (projectId: string, options?: CallOptions) => {
    const result = await platform.issues.list({ projectId: projectId || undefined }, options);
    return Array.isArray(result) ? result : result.items;
  },
  issue: async (id: string, options?: CallOptions) => (await platform.issues.get(id, options)).issue,
  issueRuns: (id: string, options?: CallOptions) => http.json<Run[]>(`${issuePath(id)}/runs`, options),
  saveIssue: (value: Issue) => http.json<Issue>("/api/issues", {
    method: value.id ? "PUT" : "POST", json: value,
  }),
  issueAction: (id: string, action: "close" | "reopen" | "delete") => action === "delete"
    ? http.json<unknown>(issuePath(id), { method: "DELETE" })
    : http.json<unknown>(`${issuePath(id)}/${action}`, { method: "POST", json: {} }),
  saveProject: (value: Project, create: boolean) => http.json<Project>("/api/projects", {
    method: create ? "POST" : "PUT", json: value,
  }),
  async runAction(id: string, action: RunAction, body: unknown, signal: AbortSignal, restoration: (pending: boolean) => void) {
    const path = runPath(id);
    if (action === "delete") return http.json<unknown>(path, { method: "DELETE", signal });
    const activate = action === "retry" || action === "resume";
    for (;;) {
      const result = await http.json<{ workspaceRestore?: RestoreState }>(`${path}/${action}`, {
        method: "POST", json: body, signal,
        headers: activate ? { Prefer: "respond-async" } : undefined,
      });
      if (!activate || result?.workspaceRestore?.status !== "restoring") return result;
      restoration(true);
      for (;;) {
        await new Promise(resolve => setTimeout(resolve, 1000));
        signal.throwIfAborted();
        const state = await http.json<RestoreState>(path + "/workspace/restore", { signal });
        if (state.status === "ready") break;
        if (state.status !== "restoring") throw new Error(state.error || "Workspace restore did not complete.");
      }
      restoration(false);
    }
  },
};

export function isDenied(error: unknown) {
  return error instanceof MantisSdkError && [401, 403, 404].includes(error.status ?? 0);
}

export function canWrite(session: Session, project?: Project) {
  if (session.authRequired === false || session.user?.isPlatformAdmin) return true;
  const id = session.user?.id;
  return !!(id && project && (
    (!project.ownerId && !project.members?.length) ||
    project.ownerId === id ||
    project.members?.some(member => member.userId === id && ["member", "maintainer"].includes(member.role))
  ));
}

export function canManage(session: Session, project: Project) {
  return session.authRequired === false || session.user?.isPlatformAdmin === true ||
    (!!session.user?.id && project.ownerId === session.user.id);
}

export const runProject = (run: Run) => typeof run.executionContext?.projectId === "string" ? run.executionContext.projectId : "";
