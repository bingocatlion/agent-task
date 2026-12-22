// SPDX-License-Identifier: GPL-3.0-only
import type { HubTaskDetail } from "@mantis/sdk";

export type LinkedTaskDetail = HubTaskDetail & { project?: string };
export type TaskLinkRef = { project: string; task_id: string };
export type TaskLinkAnchor = TaskLinkRef & { link_id: string };
export type HubTaskLink = {
  source: TaskLinkRef;
  target: TaskLinkRef;
  link_id: string;
  relation: "related";
  revision: number;
  created_at: string;
  created_by: string;
};
export type HubTaskLinkActivity = HubTaskLink & { kind: "create-task-link" };
export type HubTaskLinkActivityPage = { items: HubTaskLinkActivity[]; next_cursor?: string };

const identifier = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

export function taskLinkHref(anchor: TaskLinkAnchor) {
  return "#/hub/activity?" + new URLSearchParams({
    hubProject: anchor.project, anchorTask: anchor.task_id, taskLink: anchor.link_id,
  });
}

export function parseTaskLink(hash: string): TaskLinkAnchor | undefined {
  const [path, query] = hash.split("?", 2);
  if (path !== "#/hub/activity") return;
  const params = new URLSearchParams(query);
  const project = params.get("hubProject") ?? "";
  const task = params.get("anchorTask") ?? "";
  const link = params.get("taskLink") ?? "";
  if ([project, task, link].every(value => identifier.test(value)) &&
    ["hubProject", "anchorTask", "taskLink"].every(name => params.getAll(name).length === 1)) {
    return { project, task_id: task, link_id: link };
  }
}

function validRef(ref: TaskLinkRef | undefined): ref is TaskLinkRef {
  return !!ref && typeof ref.project === "string" && identifier.test(ref.project) &&
    typeof ref.task_id === "string" && identifier.test(ref.task_id);
}

function otherSide(link: HubTaskLink, project: string, peer?: string) {
  if (link?.relation !== "related" || typeof link.link_id !== "string" || !identifier.test(link.link_id) || !validRef(link.source) ||
    !validRef(link.target) || link.source.project === link.target.project) return;
  const pair = link.source.project === project ? [link.source, link.target] :
    link.target.project === project ? [link.target, link.source] : undefined;
  if (pair && (!peer || pair[1].project === peer)) return { anchor: pair[0], destination: pair[1] };
}

export function visibleTaskLink(entry: HubTaskLinkActivity, project: string, peer?: string) {
  if (entry?.kind !== "create-task-link") return;
  const pair = otherSide(entry, project, peer);
  if (pair) return { ...pair, href: taskLinkHref({ ...pair.anchor, link_id: entry.link_id }) };
}

export async function readLinkedOriginal(
  anchor: TaskLinkAnchor, peer: string | undefined, audience: ReadonlySet<string>, signal: AbortSignal,
  resolve: (anchor: TaskLinkAnchor, peer: string | undefined, signal: AbortSignal) => Promise<HubTaskLink>,
  read: (ref: TaskLinkRef, signal: AbortSignal) => Promise<LinkedTaskDetail>,
) {
  signal.throwIfAborted();
  if (!audience.has(anchor.project) || (peer && !audience.has(peer))) return;
  const link = await resolve(anchor, peer, signal);
  signal.throwIfAborted();
  const pair = otherSide(link, anchor.project, peer);
  if (!pair || link.link_id !== anchor.link_id || pair.anchor.task_id !== anchor.task_id ||
    !audience.has(pair.destination.project)) return;
  const task = await read(pair.destination, signal);
  signal.throwIfAborted();
  if (task?.project === pair.destination.project && task.id === pair.destination.task_id) return pair.destination;
}
