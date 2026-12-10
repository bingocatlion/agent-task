// SPDX-License-Identifier: GPL-3.0-only
import type { HubAgentScope } from "@mantis/sdk";
import type { ReviewScope } from "./reviewWriteJournal";

export type RegistrationWrite =
  | { kind: "invite"; requestId: string; scope: HubAgentScope }
  | { kind: "decision"; requestId: string; registration: string; decision: "approve" | "reject" };

type InvitationWrite = Extract<RegistrationWrite, { kind: "invite" }>;
type DecisionWrite = Extract<RegistrationWrite, { kind: "decision" }>;
type RegistrationWrites = { invite?: InvitationWrite; decision?: DecisionWrite };

function storageKey(session: ReviewScope, project: string, kind: RegistrationWrite["kind"]) {
  return `mantis.hub.registration-write.v1:${JSON.stringify([...session, project, kind])}`;
}

function readWrite(session: ReviewScope, project: string, kind: RegistrationWrite["kind"]): RegistrationWrite | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(session, project, kind)) ?? "null") as RegistrationWrite | null;
    if (!saved || saved.kind !== kind || typeof saved.requestId !== "string" || !/^registration-[a-f0-9]{32}$/.test(saved.requestId)) return;
    if (saved.kind === "invite" && (saved.scope === "read" || saved.scope === "write" || saved.scope === "admin")) {
      return { kind: "invite", requestId: saved.requestId, scope: saved.scope };
    }
    if (saved.kind === "decision" && typeof saved.registration === "string" &&
      /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/.test(saved.registration) && (saved.decision === "approve" || saved.decision === "reject")) {
      return { kind: "decision", requestId: saved.requestId, registration: saved.registration, decision: saved.decision };
    }
  } catch { /* The dialog can keep the request in memory. */ }
}

export function loadRegistrationWrites(session: ReviewScope, project: string): RegistrationWrites {
  const invite = readWrite(session, project, "invite");
  const decision = readWrite(session, project, "decision");
  return { invite: invite?.kind === "invite" ? invite : undefined, decision: decision?.kind === "decision" ? decision : undefined };
}

export function storeRegistrationWrite(session: ReviewScope, project: string, command: RegistrationWrite) {
  try {
    sessionStorage.setItem(storageKey(session, project, command.kind), JSON.stringify(command));
  } catch { /* The dialog can keep the request in memory. */ }
}

export function clearRegistrationWrite(session: ReviewScope, project: string, command: RegistrationWrite) {
  try {
    if (readWrite(session, project, command.kind)?.requestId === command.requestId) {
      sessionStorage.removeItem(storageKey(session, project, command.kind));
    }
  } catch { /* Unavailable storage cannot be cleared. */ }
}
