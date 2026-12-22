// SPDX-License-Identifier: GPL-3.0-only
import { MantisSdkError, confirmRunFailureReceipt, normalizeRunActionInboxPage, runFailureAcknowledgement } from "@mantis/sdk";
import type { CallOptions, ExecutionSession, Issue, IssueDeletionPending, IssueDetail, LogFilters, PlatformApi, PlatformTask, Project, Run, RunActionInboxFilters, RunActionInboxItem, RunActionInboxWirePage, RunFailureReceipt, StartRunInput, TelemetryFilters, components } from "@mantis/sdk";

import { embeddedExecution } from "./desktop";
import { executionBlob, executionEvents, executionJson } from "./sdk";
import type { IssueSopBinding, IssueSopsUpdate, NodeDecision, RunAction, TAPDImportInput } from "./sdk";
import { workflows } from "./workflow-api";

export type { RunAction } from "./sdk";

export type Session = Partial<ExecutionSession>;
type RestoreState = { status?: string; error?: string };
type RunControl = { runId: string; projectId: string; status: string; allowedActions: string[] };

export const executionApi = {
  workflows: { list: (options?: CallOptions) => workflows.list("", options) },
  projects: {
    list: (options?: CallOptions) => executionJson<Project[]>({ operation: "listProjects" }, options),
    get: (projectId: string, options?: CallOptions) => executionJson<Project>({ operation: "getProject", projectId }, options),
    create: (input: Project, options?: CallOptions) => executionJson<Project>({ operation: "createProject", input }, options),
  },
  repositories: (options?: CallOptions) =>
    executionJson<components["schemas"]["Repository"][]>({ operation: "projectCatalog", call: { action: "listRepositories" } }, options),
  runs: {
    actionInbox: async ({ projectId, ...filters }: RunActionInboxFilters, options?: CallOptions) =>
      normalizeRunActionInboxPage(await executionJson<RunActionInboxWirePage>({
        operation: "listRunActionInbox", projectId, filters,
      }, options), projectId),
    acknowledgeFailure: async (item: RunActionInboxItem, options?: CallOptions) => {
      const identity = runFailureAcknowledgement(item);
      if (!identity) throw new MantisSdkError("protocol", "此失败项当前无法确认。");
      const receipt = await executionJson<RunFailureReceipt>({ operation: "acknowledgeRunFailure", item }, options);
      return confirmRunFailureReceipt(receipt, identity.failureId);
    },
    get: (runId: string, options?: CallOptions) => executionJson<Run>({ operation: "getRun", runId }, options),
    control: (runId: string, options?: CallOptions) => executionJson<RunControl>({ operation: "getRunControl", runId }, options),
    logs: (runId: string, filters: LogFilters = {}, options?: CallOptions) =>
      executionJson<Awaited<ReturnType<PlatformApi["runs"]["logs"]>>>({ operation: "runLogs", runId, filters }, options),
    telemetry: (runId: string, filters: TelemetryFilters = {}, options?: CallOptions) => {
      const { adapter, ...history } = filters;
      return executionJson<Awaited<ReturnType<PlatformApi["runs"]["telemetry"]>>>({
        operation: "runTelemetry", runId, filters: history, ...(adapter === undefined ? {} : { adapter }),
      }, options);
    },
    events: executionEvents,
    artifact: (runId: string, artifactId: string, options?: CallOptions) => executionBlob({ operation: "getRunArtifact", runId, artifactId }, options),
  },
  session: (options?: CallOptions) => executionJson<Session>(embeddedExecution
    ? { operation: "getSession" }
    : { operation: "getSession", returnUrl: window.location.href }, options),
  passwordSignIn: (login: string, password: string) =>
    executionJson<Session>({ operation: "passwordSignIn", input: { login, password } }),
  exchangeCode: (code: string, options?: CallOptions) =>
    executionJson<Session>({ operation: "exchangeCode", code }, options),
  logout: () => executionJson<Session>({ operation: "signOut" }),
  runsIn: (projectId: string, options?: CallOptions) => executionJson<Run[]>({ operation: "listRuns", projectId }, options),
  startRun: (value: StartRunInput & { runnerId?: string; dispatchKey?: string }) =>
    executionJson<Run>({ operation: "startRun", input: value }),
  issuesIn: async (projectId: string, options?: CallOptions) => {
    const result = await executionJson<Issue[] | components["schemas"]["IssueListPage"]>({
      operation: "issue", call: { action: "list", filters: projectId ? { projectId } : {} },
    }, options);
    return Array.isArray(result) ? result : result.items;
  },
  issue: async (issueId: string, options?: CallOptions) =>
    (await executionJson<IssueDetail>({ operation: "issue", call: { action: "get", issueId } }, options)).issue,
  issueSops: (issueId: string, options?: CallOptions) =>
    executionJson<{
      playbookId: string;
      playbooks: { id: string; name: string; default?: boolean; bindings?: IssueSopBinding[] }[] | null;
      bindings: IssueSopBinding[] | null;
    }>({ operation: "issue", call: { action: "sops", issueId } }, options),
  setIssueSops: (issueId: string, input: IssueSopsUpdate) =>
    executionJson<Issue>({ operation: "issue", call: { action: "setSops", issueId, input } }),
  issueRuns: (issueId: string, options?: CallOptions) =>
    executionJson<Run[]>({ operation: "issue", call: { action: "runs", issueId } }, options),
  saveIssue: (input: Issue) =>
    executionJson<Issue>({ operation: "issue", call: { action: input.id ? "save" : "create", input } }),
  dispatchIssue: (issueId: string, rerun: boolean, fixed?: { runnerId: string; dispatchKey: string }) =>
    executionJson<PlatformTask>({ operation: "issue", call: { action: "dispatch", issueId, input: { rerun, ...fixed } } }),
  importTAPD: (input: TAPDImportInput) =>
    executionJson<Issue>({ operation: "issue", call: { action: "importTapd", input } }),
  issueAction: (issueId: string, action: "close" | "reopen" | "resyncTapd") =>
    executionJson<Issue>({ operation: "issue", call: { action, issueId } }),
  deleteIssue: (issueId: string, force: boolean) =>
    executionJson<IssueDeletionPending | undefined>({ operation: "issue", call: { action: "delete", issueId, force } }),
  saveProject: (input: Project, create: boolean) => executionJson<Project>({ operation: create ? "createProject" : "updateProject", input }),
  async runAction(id: string, action: RunAction, body: NodeDecision, signal: AbortSignal, restoration: (pending: boolean) => void) {
    const activate = action === "retry" || action === "resume";
    for (;;) {
      const result = await executionJson<{ workspaceRestore?: RestoreState }>({ operation: "runDecision", runId: id, action, input: body }, { signal });
      if (!activate || result?.workspaceRestore?.status !== "restoring") return result;
      restoration(true);
      for (;;) {
        await new Promise(resolve => setTimeout(resolve, 1000));
        signal.throwIfAborted();
        const state = await executionJson<RestoreState>({ operation: "workspaceRestoreStatus", runId: id }, { signal });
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
