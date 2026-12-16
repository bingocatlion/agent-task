// SPDX-License-Identifier: GPL-3.0-only
import { MantisSdkError } from "@mantis/sdk";
import { executionJson } from "../sdk";
import type { Row } from "./types";

export type CatalogKind = "sandboxes" | "agents" | "rules" | "skills" | "mcp";
type CatalogInput = Row & { id: string; name: string };

export type AdminCall =
  | { action: "listRunners" | "getRunnerDefault"; projectId?: string }
  | { action: "setRunnerDefault"; projectId?: string; input: { runnerId: string; mode: string } }
  | { action: "issueRunnerBindCode" | "listExecutors" }
  | { action: "removeRunner" | "applyRunnerMaintenance"; runnerId: string }
  | { action: "setRunnerRunLimit"; runnerId: string; runLimit: number }
  | { action: "setRunnerPrivilegedSandbox"; runnerId: string; allowed: boolean }
  | { action: "setRunnerSharedProjects"; runnerId: string; projectIds: string[] }
  | { action: "getRunnerMaintenance"; runnerId: string; statusOnly: boolean }
  | { action: "setRunnerRuntime"; input: { runnerId: string; provider: string; status: string; authMode?: string } }
  | { action: "testRunnerRuntime"; runnerId: string; provider: string }
  | { action: "listCatalog"; kind: CatalogKind; projectId?: string }
  | { action: "saveCatalog"; kind: CatalogKind; input: CatalogInput }
  | { action: "deleteCatalog"; kind: CatalogKind; assetId: string }
  | { action: "listAgentRevisions"; agentId: string }
  | { action: "restoreAgentRevision"; agentId: string; revisionId: string };

export function adminJson<T = unknown>(call: AdminCall, signal?: AbortSignal) {
  return executionJson<T>({ operation: "admin", call }, { signal });
}

// Older fixed adapters can list machines without storing default selection.
export async function getRunnerDefaults(projectId?: string, signal?: AbortSignal) {
  try {
    return await adminJson<Row>({ action: "getRunnerDefault", projectId }, signal);
  } catch (error) {
    if (error instanceof MantisSdkError && error.status === 501) return undefined;
    throw error;
  }
}
