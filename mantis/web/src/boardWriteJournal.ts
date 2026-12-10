// SPDX-License-Identifier: GPL-3.0-only
import type { HubApi, HubIdentity, HubProject, HubTaskEditInput, HubTaskReorderInput } from "@mantis/sdk";

type BoardStatusInput = HubTaskEditInput & { request_id: string; status: "todo" | "blocked" };

export type BoardCommand =
  | { kind: "reorder"; input: HubTaskReorderInput }
  | { kind: "update"; input: BoardStatusInput };

export type PendingBoardWrite =
  | { status: "sending"; command: BoardCommand }
  | { status: "unconfirmed"; command: BoardCommand; detail: string };

type BoardScope = readonly [hub: string, principal: string];

export type BoardWrites = {
  api: HubApi;
  scope: BoardScope;
  projects: ReadonlyMap<string, PendingBoardWrite>;
};

function storageKey(scope: BoardScope, project: string) {
  return `mantis.hub.board-write.v1:${JSON.stringify([...scope, project])}`;
}

function readBoardCommand(scope: BoardScope, project: string): BoardCommand | undefined {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey(scope, project)) ?? "null") as {
      kind?: unknown;
      input?: Partial<HubTaskReorderInput & BoardStatusInput>;
    } | null;
    const input = saved?.input;
    if (!input || input.project !== project || typeof input.task_id !== "string" || !input.task_id ||
      typeof input.request_id !== "string" || !/^board-[a-f0-9]{32}$/.test(input.request_id) ||
      typeof input.expected_version !== "number" || !Number.isSafeInteger(input.expected_version) || input.expected_version < 1) return;
    const target = { project, task_id: input.task_id, request_id: input.request_id, expected_version: input.expected_version };
    if (saved?.kind === "update" && (input.status === "todo" || input.status === "blocked")) {
      return { kind: "update", input: { ...target, status: input.status } };
    }
    if (saved?.kind === "reorder" && typeof input.anchor_id === "string" && input.anchor_id && input.anchor_id !== input.task_id &&
      typeof input.expected_anchor_version === "number" && Number.isSafeInteger(input.expected_anchor_version) && input.expected_anchor_version > 0 &&
      (input.side === "before" || input.side === "after")) {
      return { kind: "reorder", input: { ...target, anchor_id: input.anchor_id, expected_anchor_version: input.expected_anchor_version, side: input.side } };
    }
  } catch { /* The current view can still keep requests in memory. */ }
}

export function loadBoardWrites(api: HubApi, hub: string, identity: HubIdentity, visible: HubProject[]): BoardWrites {
  const scope: BoardScope = [hub, identity.agent_id];
  const projects = new Map<string, PendingBoardWrite>();
  for (const { id } of visible) {
    const command = readBoardCommand(scope, id);
    if (command) projects.set(id, { status: "unconfirmed", command, detail: "" });
  }
  return { api, scope, projects };
}

export function storeBoardCommand(scope: BoardScope, command: BoardCommand) {
  try {
    sessionStorage.setItem(storageKey(scope, command.input.project), JSON.stringify(command));
  } catch { /* The current view can still keep requests in memory. */ }
}

export function clearBoardCommand(scope: BoardScope, project: string, requestID: string) {
  try {
    if (readBoardCommand(scope, project)?.input.request_id === requestID) {
      sessionStorage.removeItem(storageKey(scope, project));
    }
  } catch { /* Unavailable storage cannot be cleared. */ }
}
