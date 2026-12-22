// SPDX-License-Identifier: GPL-3.0-only
import { test } from "node:test";
import { deepEqual, equal, rejects } from "node:assert/strict";
import { parseTaskLink, readLinkedOriginal, taskLinkHref, visibleTaskLink } from "../src/taskLinks.ts";
import type { HubTaskLinkActivity, LinkedTaskDetail } from "../src/taskLinks.ts";

const source = { project: "source-project", task_id: "source-task" };
const target = { project: "target-project", task_id: "target-task" };
const event = {
  source, target, link_id: "link_receipt", revision: 1, relation: "related", kind: "create-task-link",
  created_by: "actor", created_at: "2026-01-01T00:00:00Z",
} satisfies HubTaskLinkActivity;
const anchor = { ...source, link_id: event.link_id };
const audience = new Set([source.project, target.project]);
const task = { id: target.task_id, project: target.project } as LinkedTaskDetail;
const unexpectedRead = async () => { throw new Error("unexpected target read"); };

test("the shareable route carries the anchor and opaque link only", () => {
  const href = taskLinkHref(anchor);
  equal(href.includes(target.project), false);
  equal(href.includes(target.task_id), false);
  deepEqual(parseTaskLink(href), anchor);
  equal(parseTaskLink(href + "&anchorTask=forged"), undefined);
  equal(parseTaskLink(href.replace("source-task", "..")), undefined);
  equal(parseTaskLink(href.replace("/activity", "/tasks")), undefined);
  deepEqual(visibleTaskLink(event, target.project)?.destination, source);
  equal(visibleTaskLink(event, source.project, "different-project"), undefined);
});

test("opening reads current authorization before the exact original task", async () => {
  const events: string[] = [];
  const result = await readLinkedOriginal(anchor, target.project, audience, new AbortController().signal,
    async (ref, peer) => {
      deepEqual(ref, anchor);
      equal(peer, target.project);
      events.push("current-link");
      return event;
    }, async ref => {
      deepEqual(ref, target);
      events.push("original-task");
      return task;
    });
  deepEqual(result, target);
  deepEqual(events, ["current-link", "original-task"]);
});

test("wrong anchors, mismatched peer assignments and removed membership never trigger target reads", async () => {
  const signal = new AbortController().signal;
  for (const entry of [
    { ...event, link_id: "another-link" },
    { ...event, source: { ...source, task_id: "another-task" } },
    { ...event, target: { ...target, project: "another-project" } },
  ]) {
    equal(await readLinkedOriginal(anchor, target.project, audience, signal, async () => entry, unexpectedRead), undefined);
  }
  equal(await readLinkedOriginal(anchor, target.project, new Set([source.project]), signal,
    async () => { throw new Error("unexpected link read"); }, unexpectedRead), undefined);
});

test("a denied link or revoked target never opens the original screen", async () => {
  const signal = new AbortController().signal;
  await rejects(readLinkedOriginal(anchor, target.project, audience, signal,
    async () => { throw new Error("unavailable"); }, unexpectedRead), /unavailable/);
  await rejects(readLinkedOriginal(anchor, target.project, audience, signal,
    async () => event, async () => { throw new Error("unavailable"); }), /unavailable/);
  equal(await readLinkedOriginal(anchor, target.project, audience, signal,
    async () => event, async () => ({ ...task, project: source.project })), undefined);
});

test("a cancelled route cannot open after a response from an older selection", async () => {
  const controller = new AbortController();
  await rejects(readLinkedOriginal(anchor, target.project, audience, controller.signal,
    async () => { controller.abort(); return event; }, unexpectedRead), { name: "AbortError" });
});
