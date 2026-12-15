// SPDX-License-Identifier: GPL-3.0-only
import type { CallOptions, components } from "@mantis/sdk";
import { executionJson } from "./sdk";

export type Workflow = components["schemas"]["WorkflowDefinition"] & {
  projectId?: string;
  publishedRevision?: number;
};
export type Node = components["schemas"]["WorkflowNode"];
export type Edge = components["schemas"]["WorkflowEdge"];
export type Revision = components["schemas"]["DefinitionRevision"];
export type CatalogItem = { id: string; name: string; projectId?: string; shared?: boolean };

export type WorkflowCall =
  | { action: "list" | "listAgents" | "listSandboxes"; projectId?: string }
  | { action: "get" | "publish" | "listRevisions" | "listTemplateAgents"; workflowId: string }
  | { action: "save"; input: Workflow }
  | { action: "clone"; workflowId: string; input: { id: string; name: string; projectId: string } }
  | { action: "getRevision" | "restoreRevision"; workflowId: string; revisionId: string };

function execute<T>(call: WorkflowCall, options?: CallOptions) {
  return executionJson<T>({ operation: "workflow", call }, options);
}

export function workflowId(prefix = "loop") {
  // The execution platform also runs on private HTTP addresses.
  return prefix + "-" + Array.from(crypto.getRandomValues(new Uint8Array(12)), b => b.toString(16).padStart(2, "0")).join("");
}

export const workflows = {
  list: (projectId: string, options?: CallOptions) =>
    execute<Workflow[]>({ action: "list", projectId }, options),
  get: (workflowId: string, signal?: AbortSignal) => execute<Workflow>({ action: "get", workflowId }, { signal }),
  resources: (name: "agents" | "sandboxes", projectId: string | undefined, signal: AbortSignal) =>
    execute<CatalogItem[]>({ action: name === "agents" ? "listAgents" : "listSandboxes", projectId }, { signal }),
  templateAgents: (workflowId: string, signal: AbortSignal) =>
    execute<CatalogItem[]>({ action: "listTemplateAgents", workflowId }, { signal }),
  save: (input: Workflow) => execute<Workflow>({ action: "save", input }),
  clone: (source: string, projectId: string, name: string) =>
    execute<Workflow>({ action: "clone", workflowId: source, input: { id: workflowId(), projectId, name } }),
  publish: (workflowId: string) => execute<Workflow>({ action: "publish", workflowId }),
  revisions: (workflowId: string, signal: AbortSignal) =>
    execute<Revision[]>({ action: "listRevisions", workflowId }, { signal }),
  revision: (workflowId: string, revisionId: string, signal: AbortSignal) =>
    execute<Revision>({ action: "getRevision", workflowId, revisionId }, { signal }),
  restore: (workflowId: string, revisionId: string) => execute<Workflow>({ action: "restoreRevision", workflowId, revisionId }),
};

// The server still validates runtime and permissions. These checks surface
// incomplete or cyclic canvas edits before publish or run.
export function workflowGraphProblem(flow: Workflow) {
  if (!flow.nodes.length) return "empty";
  const targets = new Map<string, string[]>();
  for (const node of flow.nodes) {
    if (!node.id || !node.name.trim() || targets.has(node.id)) return "node";
    targets.set(node.id, []);
  }
  for (const edge of flow.edges) {
    const from = targets.get(edge.source);
    if (!from || !targets.has(edge.target)) return "connection";
    from.push(edge.target);
  }
  const visiting = new Set<string>(), complete = new Set<string>();
  function cycle(id: string): boolean {
    if (complete.has(id)) return false;
    if (visiting.has(id)) return true;
    visiting.add(id);
    if (targets.get(id)!.some(cycle)) return true;
    visiting.delete(id);
    complete.add(id);
    return false;
  }
  return [...targets.keys()].some(cycle) ? "cycle" : undefined;
}

export function workflowOutline(value: unknown): value is Workflow {
  if (!value || typeof value !== "object") return false;
  const { name, nodes, edges } = value as Workflow;
  return typeof name === "string" &&
    Array.isArray(nodes) && nodes.every(node => node && typeof node.id === "string" &&
      typeof node.name === "string" && typeof node.type === "string") &&
    Array.isArray(edges) && edges.every(edge => edge && typeof edge.id === "string" &&
      typeof edge.source === "string" && typeof edge.target === "string");
}

export function applyWorkflowOutline(base: Workflow, outline: Workflow): Workflow {
  const { id, projectId, generic, status, version, revision, publishedRevision, createdAt, updatedAt } = base;
  return { ...base, ...outline, id, projectId, generic, status, version, revision, publishedRevision, createdAt, updatedAt };
}
