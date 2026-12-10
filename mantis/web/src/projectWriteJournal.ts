// SPDX-License-Identifier: GPL-3.0-only
import type { HubProject } from "@mantis/sdk";
import type { ReviewScope } from "./reviewWriteJournal";

export type PendingProjectCreation = { project: HubProject; requestId: string };

export const projectIDPattern = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

function storageKey(scope: ReviewScope) {
  return `mantis.hub.project-create.v1:${JSON.stringify(scope)}`;
}

export function readPendingProjectCreation(scope: ReviewScope): PendingProjectCreation | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(scope)) ?? "null") as PendingProjectCreation | null;
    const project = saved?.project;
    if (!saved || !project || typeof project.id !== "string" || !projectIDPattern.test(project.id) ||
      (project.deps_unblock_on !== "review" && project.deps_unblock_on !== "done") ||
      typeof saved.requestId !== "string" || !/^project-[a-f0-9]{32}$/.test(saved.requestId)) return;
    return { project: { id: project.id, deps_unblock_on: project.deps_unblock_on }, requestId: saved.requestId };
  } catch { /* Keep the current request in memory if session storage is unavailable. */ }
}

export function storePendingProjectCreation(scope: ReviewScope, command: PendingProjectCreation) {
  try {
    sessionStorage.setItem(storageKey(scope), JSON.stringify(command));
  } catch { /* Keep the current request in memory if session storage is unavailable. */ }
}

export function clearPendingProjectCreation(scope: ReviewScope, requestId: string) {
  try {
    if (readPendingProjectCreation(scope)?.requestId === requestId) sessionStorage.removeItem(storageKey(scope));
  } catch { /* Unavailable storage cannot be cleared. */ }
}
