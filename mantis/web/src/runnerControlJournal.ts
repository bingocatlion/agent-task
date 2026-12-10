// SPDX-License-Identifier: GPL-3.0-only
import type { HubDispatchAction } from "@mantis/sdk";
import type { ReviewScope } from "./reviewWriteJournal";

export type PendingRunnerControl = {
  project: string;
  taskId: string;
  dispatchId: string;
  attempt: number;
  action: Exclude<HubDispatchAction, "inspect">;
  requestId: string;
};

function storageKey(scope: ReviewScope, project: string, task: string) {
  return `mantis.hub.runner-control.v1:${JSON.stringify([...scope, project, task])}`;
}

export function readPendingRunnerControl(scope: ReviewScope, project: string, task: string): PendingRunnerControl | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(scope, project, task)) ?? "null") as PendingRunnerControl | null;
    if (saved?.project === project && saved.taskId === task &&
      typeof saved.dispatchId === "string" && saved.dispatchId !== "" &&
      Number.isSafeInteger(saved.attempt) && saved.attempt > 0 &&
      (saved.action === "cancel" || saved.action === "release" || saved.action === "retry") &&
      typeof saved.requestId === "string" && /^runner-control-[a-f0-9]{32}$/.test(saved.requestId)) return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingRunnerControl(scope: ReviewScope, pending: PendingRunnerControl) {
  try {
    sessionStorage.setItem(storageKey(scope, pending.project, pending.taskId), JSON.stringify(pending));
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function clearPendingRunnerControl(scope: ReviewScope, pending: PendingRunnerControl) {
  const key = storageKey(scope, pending.project, pending.taskId);
  try {
    if (sessionStorage.getItem(key) === JSON.stringify(pending)) sessionStorage.removeItem(key);
  } catch { /* The current view still has the result in memory. */ }
}
