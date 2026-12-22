// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { test } from "node:test";
import { inboxHref, inboxHubTaskHref, inboxRunHref, inboxRunIsCurrent, isInboxDestination } from "./actionInboxNavigation.js";
import { parseRoute } from "./execution/routes.js";

test("Hub links keep the current project and exact task or question identity", () => {
  const question = inboxHubTaskHref("source-project", "task#two", "question one");
  const query = new URLSearchParams(question?.split("?")[1]);
  assert.equal(query.get("hubProject"), "source-project");
  assert.equal(query.get("task"), "task#two");
  assert.equal(query.get("question"), "question one");
  assert.equal(isInboxDestination(question!), true);
  assert.equal(isInboxDestination(inboxHref("source-project")), false);
  assert.equal(new URLSearchParams(inboxHubTaskHref("source-project", "review-task")?.split("?")[1]).has("question"), false);
  assert.equal(inboxHubTaskHref("source-project", "../review"), undefined);
});

test("execution links keep the exact platform mapping, Run and node in the same window", () => {
  const approval = inboxRunHref("hub-one", "mapped-project", "https://execute.test/product/", "run-1", "approve step", true);
  assert.equal(isInboxDestination(approval!), true);
  assert.deepEqual(parseRoute(approval!), {
    hubProject: "hub-one", project: "mapped-project", site: "https://execute.test/product",
    id: "run-1", node: "approve step", section: "approvals", receipt: "",
  });
  const failure = inboxRunHref("hub-one", "mapped-project", "https://execute.test/product", "run-1", "", false);
  assert.equal(parseRoute(failure!).section, "runs");
  assert.equal(isInboxDestination(failure!), true);
  assert.equal(inboxRunHref("hub-one", "mapped-project", "https://execute.test/product", "run-1", "", true), undefined);
  assert.equal(inboxRunHref("hub-one", "mapped-project", "https://user:secret@execute.test", "run-1", "", false), undefined);
  assert.equal(inboxRunHref("hub-one", "mapped-project", "https://execute.test/product", "run-1", "../other", false), undefined);
});

test("the original approval becomes read-only after the attempt, generation or control state changes", () => {
  const expected = { status: "waiting_approval", attempt: 2, reworkCount: 1 };
  const approval = { kind: "execution_approval", node: "approve", executionGeneration: 3, runRevision: 7, expected } as const;
  const run = { status: "waiting", executionGeneration: 3, revision: 8, nodes: { approve: expected } };
  assert.equal(inboxRunIsCurrent(approval, run), true);
  assert.equal(inboxRunIsCurrent(approval, { ...run, executionGeneration: 4 }), false);
  assert.equal(inboxRunIsCurrent(approval, { ...run, cancelRequested: true }), false);
  assert.equal(inboxRunIsCurrent(approval, { ...run, pauseRequested: true }), false);
  assert.equal(inboxRunIsCurrent(approval, { ...run, nodes: { approve: { ...expected, attempt: 3 } } }), false);
  assert.equal(inboxRunIsCurrent(approval, { ...run, nodes: { approve: { ...expected, reworkCount: 2 } } }), false);
});

test("failure acknowledgement is anchored to the original Run revision and failed node", () => {
  const expected = { status: "failed", attempt: 1, reworkCount: 0 };
  const failure = { kind: "failed_run", executionGeneration: 2, runRevision: 7, node: "failed-step", expected } as const;
  const run = { status: "failed", revision: 7, executionGeneration: 2, nodes: { "failed-step": expected } };
  assert.equal(inboxRunIsCurrent(failure, run), true);
  assert.equal(inboxRunIsCurrent(failure, { ...run, revision: 8 }), false);
  assert.equal(inboxRunIsCurrent(failure, { ...run, status: "running" }), false);
  assert.equal(inboxRunIsCurrent(failure, { ...run, nodes: {} }), false);
  assert.equal(inboxRunIsCurrent({ ...failure, node: undefined, expected: undefined }, run), true);
});
