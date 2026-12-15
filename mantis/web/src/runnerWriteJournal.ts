// SPDX-License-Identifier: GPL-3.0-only
import type { HubDispatchAction, HubDispatchTarget } from "@mantis/sdk";
import type { ReviewScope } from "./reviewWriteJournal";

export type PendingRunnerControl = {
  project: string;
  taskId: string;
  dispatchId: string;
  attempt: number;
  action: Exclude<HubDispatchAction, "inspect">;
  requestId: string;
};

export type PendingRunnerDispatch = {
  project: string;
  taskId: string;
  requestId: string;
  target: HubDispatchTarget;
};

function storageKey(kind: "control" | "dispatch", scope: ReviewScope, project: string, task: string) {
  return `mantis.hub.runner-${kind}.v1:${JSON.stringify([...scope, project, task])}`;
}

export function readPendingRunnerControl(scope: ReviewScope, project: string, task: string): PendingRunnerControl | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey("control", scope, project, task)) ?? "null") as PendingRunnerControl | null;
    if (saved?.project === project && saved.taskId === task &&
      typeof saved.dispatchId === "string" && saved.dispatchId !== "" &&
      Number.isSafeInteger(saved.attempt) && saved.attempt > 0 &&
      (saved.action === "cancel" || saved.action === "release" || saved.action === "retry") &&
      typeof saved.requestId === "string" && /^runner-control-[a-f0-9]{32}$/.test(saved.requestId)) return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingRunnerControl(scope: ReviewScope, pending: PendingRunnerControl) {
  storeEntry(storageKey("control", scope, pending.project, pending.taskId), pending);
}

export function clearPendingRunnerControl(scope: ReviewScope, pending: PendingRunnerControl) {
  clearEntry(storageKey("control", scope, pending.project, pending.taskId), pending);
}

export function readPendingRunnerDispatch(scope: ReviewScope, project: string, task: string, durable = false): PendingRunnerDispatch | undefined {
  try {
    const saved = JSON.parse((durable ? localStorage : sessionStorage).getItem(storageKey("dispatch", scope, project, task)) ?? "null") as PendingRunnerDispatch | null;
    const target = saved?.target;
    if (saved?.project === project && saved.taskId === task &&
      typeof saved.requestId === "string" && /^runner-dispatch-[a-f0-9]{32}$/.test(saved.requestId) &&
      target && Number.isSafeInteger(target.version) && target.version > 0 &&
      [target.id, target.base_url, target.platform_project, target.workflow_id, target.runner_id]
        .every(value => typeof value === "string" && value !== "")) return saved;
  } catch { /* The current view can still retain the original request in memory. */ }
}

export function storePendingRunnerDispatch(scope: ReviewScope, pending: PendingRunnerDispatch, durable = false) {
  storeEntry(storageKey("dispatch", scope, pending.project, pending.taskId), pending, durable ? localStorage : sessionStorage);
}

export function clearPendingRunnerDispatch(scope: ReviewScope, pending: PendingRunnerDispatch, durable = false) {
  clearEntry(storageKey("dispatch", scope, pending.project, pending.taskId), pending, durable ? localStorage : sessionStorage);
}

function storeEntry(key: string, pending: PendingRunnerDispatch | PendingRunnerControl, storage = sessionStorage) {
  try {
    storage.setItem(key, JSON.stringify(pending));
  } catch { /* The current view can still retain the original request in memory. */ }
}

function clearEntry(key: string, pending: PendingRunnerDispatch | PendingRunnerControl, storage = sessionStorage) {
  try {
    if (storage.getItem(key) === JSON.stringify(pending)) storage.removeItem(key);
  } catch { /* The current view still has the result in memory. */ }
}
