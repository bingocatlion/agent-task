// SPDX-License-Identifier: GPL-3.0-only
import { openBoundResponse, readBoundBlob, readBoundJson, streamRunWith } from "@mantis/sdk";
import type { CallOptions, Issue, IssueFilters, LogFilters, Project, RunActionInboxFilters, RunActionInboxItem, RunStreamOptions, StartRunInput, TelemetryFilters, operations } from "@mantis/sdk";
import { webBase } from "../portal-location";
import type { AccessCall } from "./admin/access-api";
import type { ConnectionsCall, NotificationCall } from "./admin/connections-api";
import type { OperationsCall } from "./admin/operations-api";
import type { AdminCall } from "./admin/sdk";
import type { BusinessDomainCall } from "./business-domains-api";
import type { WorkflowCall } from "./workflow-api";
import {
  embeddedExecution, executionAssetUpload, executionOperation, executionSaveOpenFile, executionStreamOperation,
  executionTransferSignal, invalidateExecutionTransfers,
} from "./desktop";

export type RunAction = "approve" | "reject" | "pause" | "resume" | "cancel" | "retry" | "decline-retry" | "pass" | "refresh-sop" | "delete";

export type NodeDecision = {
  nodeId?: string | undefined;
  targetId?: string | undefined;
  reason?: string | undefined;
  context?: string | undefined;
  expected?: { status: string; attempt: number; reworkCount: number } | undefined;
};

export type ExecutionAssetFile = { asset: "skill" | "mcp"; assetId: string; path: string };
export type TAPDImportInput = operations["importTAPDIssue"]["requestBody"]["content"]["application/json"];

type AssetDownload = { operation: "downloadAssetFile"; file: ExecutionAssetFile };
export type IssueSopBinding = {
  workflowId: string;
  id?: string;
  order?: number;
  assigneeUserId?: number;
  dependsOn?: string[];
  handoff?: string[];
};

export type IssueSopsUpdate = { playbookId: string } | { bindings: IssueSopBinding[] };

type IssueCall =
  | { action: "list"; filters: IssueFilters }
  | { action: "get" | "runs" | "close" | "reopen" | "resyncTapd"; issueId: string }
  | { action: "sops"; issueId: string }
  | { action: "setSops"; issueId: string; input: IssueSopsUpdate }
  | { action: "delete"; issueId: string; force?: boolean }
  | { action: "create" | "save"; input: Issue }
  | { action: "importTapd"; input: TAPDImportInput }
  | { action: "dispatch"; issueId: string; input: { rerun?: boolean; workflowId?: string; runnerId?: string; dispatchKey?: string } };

type WorkbenchCall =
  | { operation: "getTeamPortalConfig" | "getTeamPortalSession" }
  | { operation: "issuePortalConsoleSession"; projectId: string; requestId: string }
  | { operation: "listPortalConsoleSessions"; projectId: string; after?: string | undefined }
  | { operation: "revokePortalConsoleSession"; projectId: string; instanceId: string }
  | { operation: "getSession"; returnUrl?: string }
  | { operation: "passwordSignIn"; input: { login: string; password: string } }
  | { operation: "exchangeCode"; code: string }
  | { operation: "signOut" | "listProjects" }
  | { operation: "getProject"; projectId: string }
  | { operation: "createProject" | "updateProject"; input: Project }
  | { operation: "listRuns"; projectId: string }
  | { operation: "listRunActionInbox"; projectId: string; filters: Omit<RunActionInboxFilters, "projectId"> }
  | { operation: "acknowledgeRunFailure"; item: RunActionInboxItem }
  | { operation: "startRun"; input: StartRunInput & { runnerId?: string; dispatchKey?: string } }
  | { operation: "getRun" | "getRunControl" | "workspaceRestoreStatus"; runId: string }
  | { operation: "runLogs"; runId: string; filters: LogFilters }
  | { operation: "runTelemetry"; runId: string; filters: TelemetryFilters; adapter?: string }
  | { operation: "runDecision"; runId: string; action: RunAction; input: NodeDecision }
  | { operation: "workflow"; call: WorkflowCall }
  | { operation: "issue"; call: IssueCall }
  | { operation: "admin"; call: AdminCall }
  | { operation: "access"; call: AccessCall }
  | { operation: "projectCatalog"; call: BusinessDomainCall | { action: "listRepositories" } }
  | { operation: "operations"; call: OperationsCall }
  | { operation: "connections"; call: ConnectionsCall }
  | { operation: "notifications"; call: NotificationCall }
  | { operation: "deleteAssetFile"; file: ExecutionAssetFile };

export type RunDownload =
  | { operation: "downloadRunLogs"; runId: string }
  | { operation: "getRunArtifact"; runId: string; artifactId: string; range?: { start: number; end?: number } };
type StreamCall = RunDownload | AssetDownload | { operation: "streamRun"; runId: string; after: number; logsAfter: number };

let binding: Promise<typeof import("./generated/mantis_execution.js")> | undefined;

export async function webBinding() {
  if (!binding) {
    binding = import("./generated/mantis_execution.js").then(async module => {
      await module.default();
      return module;
    }).catch(error => {
      binding = undefined;
      throw error;
    });
  }
  return binding;
}

export function executionJson<T>(call: WorkbenchCall, options?: CallOptions) {
  const changeIdentity = !embeddedExecution && (call.operation === "passwordSignIn" || call.operation === "exchangeCode" || call.operation === "signOut");
  if (changeIdentity) invalidateExecutionTransfers();
  const request = readBoundJson<T>(async signal => {
    if (embeddedExecution) return executionOperation(call, signal);
    const sdk = await webBinding();
    signal.throwIfAborted();
    return sdk.fetchExecutionOperation(webBase, JSON.stringify(call), signal);
  }, options);
  return changeIdentity ? request.finally(invalidateExecutionTransfers) : request;
}

async function executionStream(call: StreamCall, signal: AbortSignal) {
  if (embeddedExecution) return executionStreamOperation(call, signal);
  const sdk = await webBinding();
  signal.throwIfAborted();
  return sdk.fetchExecutionOperation(webBase, JSON.stringify(call), signal);
}

export function executionBlob(call: RunDownload | AssetDownload, options?: CallOptions) {
  return readBoundBlob(signal => executionStream(call, signal), { ...options, signal: executionTransferSignal(options?.signal) });
}

export async function downloadExecutionAssetFile(file: ExecutionAssetFile, signal: AbortSignal) {
  const call: AssetDownload = { operation: "downloadAssetFile", file };
  if (embeddedExecution) return { filename: await executionSaveOpenFile(call, executionTransferSignal(signal)) };
  const blob = await executionBlob(call, { signal });
  signal.throwIfAborted();
  if (blob.type !== "application/octet-stream") throw new Error("Invalid execution asset response.");
  return { blob, filename: file.path.split("/").at(-1) ?? file.path };
}

export function uploadExecutionAssetFiles(asset: "skill" | "mcp", assetId: string, files: File[], options: CallOptions = {}) {
  const call = { asset, assetId, files: files.map(file => ({
    name: file.name,
    path: file.webkitRelativePath || file.name,
    size: file.size,
  })) };
  return readBoundJson<unknown>(async signal => {
    if (embeddedExecution) return executionAssetUpload(call, files, signal);
    const sdk = await webBinding();
    signal.throwIfAborted();
    return sdk.uploadExecutionAssetFiles(webBase, JSON.stringify(call), files, signal);
  }, { timeoutMs: 120_000, ...options, signal: executionTransferSignal(options.signal) });
}

export function executionEvents(runId: string, options: RunStreamOptions = {}) {
  const scoped = { ...options, signal: executionTransferSignal(options.signal) };
  return streamRunWith((after, logsAfter) =>
    openBoundResponse(signal => executionStream({ operation: "streamRun", runId, after, logsAfter }, signal), scoped), scoped);
}

export async function executionDownloadHref(call: RunDownload) {
  const sdk = await webBinding();
  return sdk.executionDownloadHref(webBase, JSON.stringify(call));
}
