// SPDX-License-Identifier: GPL-3.0-only
import type { components, operations } from "./generated/execution-action-inbox.js";
import { MantisSdkError } from "./transport.js";

export type RunActionInboxItem = components["schemas"]["RunActionInboxItem"];
export type RunActionInboxFilters = operations["listRunActionInbox"]["parameters"]["query"];
export type RunActionInboxWirePage = components["schemas"]["RunActionInboxPage"];
export type RunActionInboxPage = Omit<RunActionInboxWirePage, "items"> & { items: RunActionInboxItem[] };
export type RunFailureAcknowledgement = components["schemas"]["RunFailureAcknowledgement"];
export type RunFailureReceipt = components["schemas"]["RunFailureReceipt"];

export function normalizeRunActionInboxPage(page: RunActionInboxWirePage, projectId: string): RunActionInboxPage {
  const items = page.items ?? [];
  if (items.some(item => item.projectId !== projectId)) {
    throw new MantisSdkError("protocol", "The execution inbox returned a different project.");
  }
  return { ...page, items };
}

function revision(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

/** Returns the exact server-advertised identity, or null when the action is unavailable. */
export function runFailureAcknowledgement(item: RunActionInboxItem): RunFailureAcknowledgement | null {
  const { projectId, failureId, runRevision, executionGeneration, nodeId, expected } = item;
  if (item.kind !== "failed_run" || !Array.isArray(item.allowedActions) ||
      !item.allowedActions.includes("acknowledge_failure") ||
      typeof projectId !== "string" || projectId.length === 0 || projectId.trim() !== projectId ||
      new TextEncoder().encode(projectId).length > 191 ||
      typeof item.runId !== "string" || !item.runId.trim() ||
      typeof failureId !== "string" || !/^[0-9a-f]{32}$/.test(failureId) ||
      !revision(runRevision) || !revision(executionGeneration)) return null;
  const identity = { projectId, failureId, runRevision, executionGeneration };
  if (nodeId == null || nodeId === "") return expected == null ? identity : null;
  if (typeof nodeId !== "string" || new TextEncoder().encode(nodeId).length > 191 || expected?.status !== "failed" ||
      !revision(expected.attempt) || !revision(expected.reworkCount)) return null;
  return {
    ...identity, nodeId,
    expected: { status: expected.status, attempt: expected.attempt, reworkCount: expected.reworkCount },
  };
}

export function confirmRunFailureReceipt(receipt: RunFailureReceipt, failureId: string): RunFailureReceipt {
  if (receipt.failureId !== failureId) {
    throw new MantisSdkError("protocol", "The execution service returned a different failure receipt.");
  }
  return receipt;
}
