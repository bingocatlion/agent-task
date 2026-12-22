// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { test } from "node:test";
import type { RunActionInboxItem, RunActionInboxPage } from "@mantis/sdk";
import { ActionInboxError, createActionInboxController } from "./actionInbox.js";
import type { ActionInboxExecutionReader, ActionInboxHubReader, ActionInboxScope } from "./actionInbox.js";

const site = "https://execution.test/team";
const project = "hub-project";
const platformProject = "execution-project";
const failureId = "0123456789abcdef0123456789abcdef";
const scope: ActionInboxScope = { project, hubSessionKey: "hub-1", execution: { address: site, sessionKey: 11 } };

function question(p = project, version = 1) {
  return {
    project: p, task_id: "task-one", question_id: "question-one", attempt: 3, lease_generation: 2,
    version, author_id: "agent-one", session_id: "session-one", recipient_id: "operator-one", created_at: "2026-12-16T00:00:00Z",
  };
}

function run(kind: RunActionInboxItem["kind"], runRevision = 7): RunActionInboxItem {
  return {
    kind, projectId: platformProject, runId: kind === "failed_run" ? "failed" : "waiting", nodeId: "compile",
    runRevision, executionGeneration: 3, expected: { status: kind === "failed_run" ? "failed" : "waiting_approval", attempt: 2, reworkCount: 1 },
    ...(kind === "failed_run" ? { failureId } : {}),
    createdAt: "2026-12-16T00:00:00Z", updatedAt: "2026-12-16T00:00:00Z",
    summary: "Execution status", allowedActions: kind === "failed_run" ? ["open", "acknowledge_failure"] : ["open", "approve"],
  };
}

function page(items: RunActionInboxItem[] = [], nextCursor = ""): RunActionInboxPage {
  return { items, nextCursor, pageCount: items.length, countStatus: "unavailable", total: null, counts: null };
}

function hub(overrides: Partial<ActionInboxHubReader> = {}): ActionInboxHubReader {
  return {
    async listOpenTaskQuestions({ project }) { return { items: [question(project)] }; },
    async pendingReviews(project) { return { items: [{ project, task_id: "review-task", title: "Review", submission_revision: 4 }] }; },
    async executionProjects() {
      return [
        { base_url: site + "/", platform_project: platformProject },
        { base_url: "https://execution.test/other", platform_project: platformProject },
      ];
    },
    async listTaskQuestions({ project }) { return { items: [{ ...question(project), state: "open", body: "What should be verified?" }] }; },
    async answerTaskQuestion(input) { return { ...question(input.project, input.expected_version + 1) }; },
    ...overrides,
  };
}

function execution(overrides: Partial<ActionInboxExecutionReader> = {}): ActionInboxExecutionReader {
  return {
    async read() { return page([run("execution_approval"), run("failed_run")]); },
    async acknowledge() { return { failureId, acknowledgedAt: "2026-12-16T00:00:00Z" }; },
    ...overrides,
  };
}

test("aggregates four exact original targets without inventing project totals", async () => {
  const seen: unknown[] = [];
  const controller = createActionInboxController({ hub: hub(), execution: execution({
    async read(target, filters) {
      seen.push({ target, filters });
      return page([run("execution_approval"), run("failed_run")]);
    },
  }) });
  await controller.setScope(scope);
  const snapshot = controller.getSnapshot();
  assert.deepEqual(snapshot.items.map(item => item.kind), ["agent_question", "hub_review", "execution_approval", "failed_run"]);
  assert.deepEqual(snapshot.count, { loaded: 4, total: null });
  assert.deepEqual(seen, [{ target: { address: site, projectId: platformProject, sessionKey: 11 }, filters: { projectId: platformProject } }]);
  assert.equal(snapshot.sources.execution.hasMore, false);
});

test("keeps three cursors independent across empty pages, event replay, and newer revisions", async () => {
  const reads: [string, string | undefined][] = [];
  const controller = createActionInboxController({
    hub: hub({
      async listOpenTaskQuestions(input) {
        reads.push(["questions", input.after]);
        if (!input.after) return { items: [], next_cursor: "questions-empty-window" };
        if (input.after === "questions-empty-window") return { items: [question()], next_cursor: "questions-replay" };
        return { items: [question(), question(project, 2), question()] };
      },
      async pendingReviews(project, input) {
        reads.push(["reviews", input?.cursor]);
        return { items: [{ project, task_id: "review-task", title: "Review", submission_revision: 4 }], next_cursor: "review-next" };
      },
    }),
    execution: execution({
      async read(_, input) {
        reads.push(["execution", input.cursor]);
        if (!input.cursor) return page([], "opaque+/=?");
        return page([run("failed_run", 7), run("failed_run", 8), run("failed_run", 7)]);
      },
    }),
  });
  await controller.setScope(scope);
  assert.equal(controller.getSnapshot().sources.questions.hasMore, true);
  assert.equal(controller.getSnapshot().sources.execution.hasMore, true);
  await controller.loadMore("questions");
  await controller.loadMore("questions");
  await controller.loadMore("execution");
  const snapshot = controller.getSnapshot();
  assert.deepEqual(reads.filter(([source]) => source === "reviews"), [["reviews", undefined]]);
  assert.deepEqual(reads.filter(([source]) => source === "execution"), [["execution", undefined], ["execution", "opaque+/=?"]]);
  assert.equal(snapshot.items.length, 3);
  const latest = snapshot.items.find(item => item.kind === "agent_question");
  assert.equal(latest?.question.version, 2);
  const latestFailure = snapshot.items.find(item => item.kind === "failed_run");
  assert.ok(latestFailure?.kind === "failed_run");
  assert.equal(latestFailure.run.runRevision, 8);
});

test("never opens an unbound or ambiguous target and discards scope that moved during a read", async () => {
  let calls = 0;
  let rows = [{ base_url: site, platform_project: platformProject }, { base_url: site, platform_project: "another" }];
  const controller = createActionInboxController({
    hub: hub({ async executionProjects() { return rows; } }),
    execution: execution({
      async read() {
        calls++;
        rows = [{ base_url: site + "/elsewhere", platform_project: platformProject }];
        return page([run("failed_run")]);
      },
    }),
  });
  await controller.setScope(scope);
  assert.equal(calls, 0);
  assert.equal(controller.getSnapshot().sources.execution.status, "selection_required");
  assert.deepEqual(controller.getSnapshot().sources.execution.projects, ["another", platformProject]);
  await controller.setScope({ ...scope, execution: { ...scope.execution!, projectId: platformProject } });
  assert.equal(calls, 1);
  assert.equal(controller.getSnapshot().sources.execution.status, "unmapped");
  assert.equal(controller.getSnapshot().items.length, 2);
});

test("isolates errors, immediately clears revoked rows, and supports independent retry", async () => {
  let reviewError = false;
  let expired = false;
  const controller = createActionInboxController({
    hub: hub({
      async pendingReviews(project) {
        if (reviewError) throw { status: 503 };
        return { items: [{ project, task_id: "review-task", title: "Review", submission_revision: 4 }] };
      },
    }),
    execution: execution({
      async read() {
        if (expired) throw { status: 401 };
        return page([run("failed_run")], "next");
      },
    }),
  });
  await controller.setScope(scope);
  reviewError = true;
  await controller.refresh("reviews");
  expired = true;
  await controller.loadMore("execution");
  let snapshot = controller.getSnapshot();
  assert.equal(snapshot.sources.reviews.status, "failed");
  assert.equal(snapshot.sources.execution.status, "expired");
  assert.deepEqual(snapshot.items.map(item => item.kind), ["agent_question"]);
  expired = false;
  await controller.refresh("execution");
  snapshot = controller.getSnapshot();
  assert.equal(snapshot.sources.reviews.status, "failed");
  assert.equal(snapshot.sources.execution.status, "ready");
  assert.equal(snapshot.count.loaded, 2);
});

test("cancels previous account scope and rejects late responses and stale action handles", async () => {
  let captured: AbortSignal | undefined;
  let resolve: ((value: { items: ReturnType<typeof question>[] }) => void) | undefined;
  let calls = 0;
  const controller = createActionInboxController({
    hub: hub({
      listOpenTaskQuestions(input, options) {
        if (++calls === 1) return Promise.resolve({ items: [question(input.project)] });
        if (calls === 2) {
          captured = options?.signal;
          return new Promise(complete => { resolve = complete; });
        }
        return Promise.resolve({ items: [question(input.project)] });
      },
    }),
  });
  await controller.setScope({ project, hubSessionKey: "first" });
  const old = controller.getSnapshot().items.find(item => item.kind === "agent_question")!;
  const pending = controller.refresh("questions");
  const current = controller.setScope({ project, hubSessionKey: "second" });
  assert.equal(captured?.aborted, true);
  assert.equal(controller.getSnapshot().items.length, 0);
  await current;
  resolve!({ items: [question(project, 99)] });
  await pending;
  const fresh = controller.getSnapshot().items.find(item => item.kind === "agent_question")!;
  assert.notEqual(fresh.key, old.key);
  assert.equal(fresh.question.version, 1);
  await assert.rejects(controller.readQuestion(old), (error: unknown) => error instanceof ActionInboxError && error.kind === "stale");
});

test("checks the exact question detail, answers idempotency tuple, and refreshes only its source", async () => {
  let open = true;
  let revision = 1;
  const submitted: unknown[] = [];
  let reviews = 0;
  const controller = createActionInboxController({
    hub: hub({
      async listOpenTaskQuestions({ project }) { return { items: open ? [question(project, revision)] : [] }; },
      async listTaskQuestions(input) {
        assert.equal(input.question_id, "question-one");
        return { items: [{ ...question(input.project, revision), state: "open", body: "Authorised detail" }] };
      },
      async answerTaskQuestion(input) {
        submitted.push(input);
        open = false;
        return question(input.project, 3);
      },
      async pendingReviews() { reviews++; return { items: [] }; },
    }),
  });
  await controller.setScope({ project, hubSessionKey: "hub-open" });
  let item = controller.getSnapshot().items.find(item => item.kind === "agent_question")!;
  revision = 2;
  await assert.rejects(controller.readQuestion(item), (err: unknown) => err instanceof ActionInboxError && err.kind === "stale");
  item = controller.getSnapshot().items.find(item => item.kind === "agent_question")!;
  assert.equal((await controller.readQuestion(item)).body, "Authorised detail");
  assert.equal((await controller.answerQuestion(item, "Observe the result", "request-stable")).version, 3);
  assert.deepEqual(submitted, [{
    project, task_id: "task-one", question_id: "question-one", attempt: 3, lease_generation: 2, expected_version: 2,
    body: "Observe the result", request_id: "request-stable",
  }]);
  assert.equal(reviews, 1);
  assert.equal(controller.getSnapshot().items.length, 0);
});

test("acknowledges only the current advertised failure and refreshes its execution source", async () => {
  let open = true;
  let acknowledges = 0;
  const controller = createActionInboxController({
    hub: hub(), execution: execution({
      async read() { return page(open ? [run("execution_approval"), run("failed_run")] : []); },
      async acknowledge(target, item) {
        assert.equal(target.address, site);
        assert.equal(item.failureId, failureId);
        assert.equal(item.runRevision, 7);
        acknowledges++;
        open = false;
        return { failureId, acknowledgedAt: "2026-12-16T00:00:00Z" };
      },
    }),
  });
  await controller.setScope(scope);
  const approval = controller.getSnapshot().items.find(item => item.kind === "execution_approval");
  const failure = controller.getSnapshot().items.find(item => item.kind === "failed_run");
  assert.ok(approval?.kind === "execution_approval");
  assert.ok(failure?.kind === "failed_run");
  await assert.rejects(controller.acknowledgeFailure(approval), (err: unknown) => err instanceof ActionInboxError && err.kind === "stale");
  await controller.acknowledgeFailure(failure);
  assert.equal(acknowledges, 1);
  assert.deepEqual(controller.getSnapshot().items.map(item => item.kind), ["agent_question", "hub_review"]);
});

test("refuses to follow a repeated continuation without starving the other providers", async () => {
  let reads = 0;
  const controller = createActionInboxController({
    hub: hub({ async listOpenTaskQuestions() {
      reads++;
      return { items: [question()], next_cursor: "repeated" };
    } }),
    execution: execution(),
  });
  await controller.setScope(scope);
  await controller.loadMore("questions");
  assert.equal(controller.getSnapshot().sources.questions.status, "failed");
  assert.equal(controller.getSnapshot().sources.questions.hasMore, false);
  await controller.loadMore("questions");
  assert.equal(reads, 2);
  assert.equal(controller.getSnapshot().sources.execution.status, "ready");
  assert.equal(controller.getSnapshot().count.loaded, 3);
});
