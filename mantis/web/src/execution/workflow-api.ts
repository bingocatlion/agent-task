// SPDX-License-Identifier: GPL-3.0-only
import type { components } from "@mantis/sdk";
import { client } from "./api";

export type Workflow = components["schemas"]["WorkflowDefinition"] & {
  projectId?: string;
  publishedRevision?: number;
};
export type Node = components["schemas"]["WorkflowNode"];
export type Edge = components["schemas"]["WorkflowEdge"];
export type Revision = components["schemas"]["DefinitionRevision"];
export type CatalogItem = { id: string; name: string; projectId?: string; shared?: boolean };
const path = (id: string) => `/api/workflows/${encodeURIComponent(id)}`;
const revisions = (id: string) => path(id) + "/revisions";

export function workflowId(prefix = "loop") {
  // The execution platform also runs on private HTTP addresses.
  return prefix + "-" + Array.from(crypto.getRandomValues(new Uint8Array(12)), b => b.toString(16).padStart(2, "0")).join("");
}

export const workflows = {
  list: (projectId: string, signal: AbortSignal) => client.http.json<Workflow[]>("/api/workflows", {
    query: { projectId: projectId || undefined }, signal,
  }),
  get: (id: string, signal?: AbortSignal) => client.http.json<Workflow>(path(id), { signal }),
  resources: (name: "agents" | "sandboxes", projectId: string | undefined, signal: AbortSignal) =>
    client.http.json<CatalogItem[]>("/api/" + name, { query: { projectId }, signal }),
  save: (flow: Workflow) => client.http.json<Workflow>("/api/workflows", { method: "PUT", json: flow }),
  clone: (source: string, projectId: string, name: string) => client.http.json<Workflow>(path(source) + "/clone", {
    method: "POST", json: { id: workflowId(), projectId, name },
  }),
  publish: (id: string) => client.http.json<Workflow>(path(id) + "/publish", { method: "POST", json: {} }),
  revisions: (id: string, signal: AbortSignal) => client.http.json<Revision[]>(revisions(id), { signal }),
  revision: (id: string, revisionId: string, signal: AbortSignal) =>
    client.http.json<Revision>(revisions(id) + "/" + encodeURIComponent(revisionId), { signal }),
  restore: (id: string, revisionId: string) =>
    client.http.json<Workflow>(revisions(id) + "/" + encodeURIComponent(revisionId) + "/restore", { method: "POST", json: {} }),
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
