// SPDX-License-Identifier: GPL-3.0-only
import type { HubAgentScope } from "@mantis/sdk";
import { projectIDPattern } from "./projectWriteJournal";
import type { ReviewScope } from "./reviewWriteJournal";

export const secondsPerMinute = 60;
export const secondsPerDay = 24 * 60 * secondsPerMinute;

export type CredentialWrite = { requestId: string } & (
  | { action: "issue"; name: string; scope: HubAgentScope }
  | { action: "rotate"; agent: string; grace: number; lifetime: number }
  | { action: "renew"; agent: string; lifetime: number }
  | { action: "rotate-legacy" | "revoke"; agent: string }
);

function storageKey(session: ReviewScope, project: string) {
  return `mantis.hub.credential-write.v1:${JSON.stringify([...session, project])}`;
}

function validLifetime(value: number) {
  return Number.isSafeInteger(value) && value >= secondsPerDay && value <= 90 * secondsPerDay;
}

export function readCredentialWrite(session: ReviewScope, project: string): CredentialWrite | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(session, project)) ?? "null") as CredentialWrite | null;
    if (!saved || typeof saved.requestId !== "string" || !/^credential-[a-f0-9]{32}$/.test(saved.requestId)) return;
    const { requestId, action } = saved;
    if (action === "issue") {
      const { name, scope } = saved;
      if (typeof name === "string" && name && name.trim() === name &&
        (scope === "read" || scope === "write" || scope === "admin")) return { action, requestId, name, scope };
      return;
    }
    const { agent } = saved;
    if (typeof agent !== "string" || !projectIDPattern.test(agent)) return;
    if (action === "rotate-legacy" || action === "revoke") return { action, requestId, agent };
    if (action === "renew" && validLifetime(saved.lifetime)) return { action, requestId, agent, lifetime: saved.lifetime };
    if (action === "rotate" && validLifetime(saved.lifetime) && Number.isSafeInteger(saved.grace) &&
      saved.grace >= 0 && saved.grace <= secondsPerDay) {
      return { action, requestId, agent, lifetime: saved.lifetime, grace: saved.grace };
    }
  } catch { /* The current view can keep the request in memory. */ }
}

export function storeCredentialWrite(session: ReviewScope, project: string, command: CredentialWrite) {
  try {
    sessionStorage.setItem(storageKey(session, project), JSON.stringify(command));
  } catch { /* The current view can keep the request in memory. */ }
}

export function clearCredentialWrite(session: ReviewScope, project: string, requestId: string) {
  try {
    if (readCredentialWrite(session, project)?.requestId === requestId) sessionStorage.removeItem(storageKey(session, project));
  } catch { /* Unavailable storage cannot be cleared. */ }
}
