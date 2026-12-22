// SPDX-License-Identifier: GPL-3.0-only
import { baseAddress, workbenchHref } from "./execution/routes";

const safeId = (value: string) => value.length > 0 && value.length <= 191 && value !== "." && value !== ".." &&
  !/[\u0000-\u001f\u007f/\\]/u.test(value);

export function inboxHref(project: string) {
  const query = new URLSearchParams({ hubProject: project });
  return "#/hub/inbox?" + query;
}

export function inboxHubTaskHref(project: string, taskId: string, questionId?: string) {
  if (!safeId(project) || !safeId(taskId) || questionId !== undefined && !safeId(questionId)) return;
  const query = new URLSearchParams({ hubProject: project, task: taskId, fromInbox: "1" });
  if (questionId) query.set("question", questionId);
  return "#/hub/tasks?" + query;
}

export function inboxRunHref(hubProject: string, executionProject: string, site: string, runId: string, node: string, approval: boolean) {
  const address = baseAddress(site);
  if (!address || !safeId(hubProject) || !safeId(executionProject) || !safeId(runId) ||
      (node !== "" && !safeId(node)) || (approval && !node)) return;
  return workbenchHref(hubProject, executionProject, approval ? "approvals" : "runs", runId, "", address, node) + "&fromInbox=1";
}

export function isInboxDestination(hash: string) {
  const [path, query] = hash.split("?", 2);
  return (path === "#/hub/tasks" || path.startsWith("#/execution/")) &&
    new URLSearchParams(query).get("fromInbox") === "1";
}

export type InboxRunTarget = {
  kind: "execution_approval" | "failed_run";
  runRevision: number;
  executionGeneration: number;
  node?: string;
  expected?: { status: string; attempt: number; reworkCount: number };
};

type RunRevision = {
  status?: string;
  revision?: number;
  executionGeneration?: number;
  cancelRequested?: boolean;
  pauseRequested?: boolean;
  nodes?: Record<string, { status?: string; attempt?: number; reworkCount?: number } | null | undefined>;
};

export function inboxRunIsCurrent(target: InboxRunTarget, run: RunRevision) {
  if ((run.executionGeneration ?? 0) !== target.executionGeneration) return false;
  if (target.kind === "failed_run") {
    if (run.status !== "failed" || run.revision !== target.runRevision) return false;
  } else if ((run.status !== "waiting" && run.status !== "running") || run.pauseRequested || run.cancelRequested) {
    return false;
  }
  if (!target.node) return target.kind === "failed_run";
  const actual = run.nodes?.[target.node];
  const expected = target.expected;
  return !!actual && !!expected && actual.status === expected.status && actual.attempt === expected.attempt &&
    (actual.reworkCount ?? 0) === expected.reworkCount;
}

export type InboxRunFocus = InboxRunTarget & {
  actorId?: number;
  returnToInbox(): void;
  settled(): void;
  acknowledge?: (signal: AbortSignal) => Promise<unknown>;
};
