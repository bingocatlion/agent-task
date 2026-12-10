// SPDX-License-Identifier: GPL-3.0-only
import type { HubAgentScope } from "@mantis/sdk";
import type { ReviewScope } from "./reviewWriteJournal";

export type PendingMCPIdentity = {
  project: string;
  name: string;
  reviewer: boolean;
  scope: HubAgentScope;
  requestId: string;
};

function storageKey(connection: ReviewScope, project: string) {
  return `mantis.hub.mcp-identity.v1:${JSON.stringify([...connection, project])}`;
}

export function readPendingMCPIdentity(connection: ReviewScope, project: string): PendingMCPIdentity | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(connection, project)) ?? "null") as PendingMCPIdentity | null;
    if (saved?.project !== project || typeof saved.name !== "string" || !saved.name || saved.name.trim() !== saved.name ||
      saved.name.length > 128 || typeof saved.reviewer !== "boolean" ||
      (saved.scope !== "read" && saved.scope !== "write" && saved.scope !== "admin") ||
      (saved.reviewer && saved.scope !== "read") ||
      typeof saved.requestId !== "string" || !/^mcp-identity-[a-f0-9]{32}$/.test(saved.requestId)) return;
    const { name, reviewer, scope, requestId } = saved;
    return { project, name, reviewer, scope, requestId };
  } catch { /* The current wizard can still recover the request from memory. */ }
}

export function storePendingMCPIdentity(connection: ReviewScope, pending: PendingMCPIdentity) {
  try {
    sessionStorage.setItem(storageKey(connection, pending.project), JSON.stringify(pending));
  } catch { /* The current wizard can still recover the request from memory. */ }
}

export function clearPendingMCPIdentity(connection: ReviewScope, pending: PendingMCPIdentity) {
  try {
    if (readPendingMCPIdentity(connection, pending.project)?.requestId === pending.requestId) {
      sessionStorage.removeItem(storageKey(connection, pending.project));
    }
  } catch { /* The current wizard can still show the result. */ }
}
