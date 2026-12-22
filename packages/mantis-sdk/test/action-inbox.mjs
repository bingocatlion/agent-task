// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { test } from "node:test";
import { createMantisClient, MantisSdkError, runFailureAcknowledgement } from "../dist/index.js";

const failureId = "0123456789abcdef0123456789abcdef";
const item = {
  kind: "failed_run", projectId: "stage", runId: "run/failed", failureId,
  runRevision: 12, executionGeneration: 0, nodeId: "test",
  expected: { status: "failed", attempt: 3, reworkCount: 1 },
  createdAt: "2026-12-15T01:00:00Z", updatedAt: "2026-12-16T01:00:00Z",
  summary: "Failed", allowedActions: ["open", "acknowledge_failure"],
};

test("execution inbox keeps opaque continuation and unavailable counts on a null page", async () => {
  const cursor = "opaque+/=?";
  const page = { items: null, nextCursor: cursor, pageCount: 0, countStatus: "unavailable", total: null, counts: null };
  const { platform } = createMantisClient({
    baseUrl: "https://execution.test/desktop",
    fetch: async (url, init) => {
      assert.equal(url, "https://execution.test/desktop/api/runs/action-inbox?projectId=stage%2Fwest&kind=failed_run&limit=1&cursor=opaque%2B%2F%3D%3F");
      assert.equal(init.method, "GET");
      return Response.json(page);
    },
  });
  assert.deepEqual(await platform.runs.actionInbox({ projectId: "stage/west", kind: "failed_run", limit: 1, cursor }), {
    ...page, items: [],
  });
});

test("only an advertised exact failure identity is posted and conflicts retain server status", async () => {
  const requests = [];
  const receipt = { failureId, acknowledgedAt: "2026-12-16T01:00:00Z" };
  const { platform } = createMantisClient({
    baseUrl: "https://execution.test/desktop",
    fetch: async (url, init) => {
      requests.push([url, init.method, JSON.parse(init.body)]);
      return requests.length === 1 ? Response.json(receipt)
        : Response.json({ code: "run_failure_stale", error: "Run failure changed" }, { status: 409 });
    },
  });
  await assert.rejects(platform.runs.acknowledgeFailure({ ...item, allowedActions: ["open"] }), MantisSdkError);
  await assert.rejects(platform.runs.acknowledgeFailure({ ...item, expected: undefined }), MantisSdkError);
  assert.deepEqual(requests, []);
  assert.deepEqual(await platform.runs.acknowledgeFailure(item), receipt);
  await assert.rejects(platform.runs.acknowledgeFailure(item), error =>
    error instanceof MantisSdkError && error.status === 409 && error.code === "run_failure_stale");
  const expected = [
    "https://execution.test/desktop/api/runs/run%2Ffailed/acknowledge-failure", "POST",
    {
      projectId: "stage", failureId, runRevision: 12, executionGeneration: 0, nodeId: "test",
      expected: { status: "failed", attempt: 3, reworkCount: 1 },
    },
  ];
  assert.deepEqual(requests, [expected, expected]);
});

test("run-level identities omit node expectations and rejected coordinates cannot be posted", () => {
  assert.deepEqual(runFailureAcknowledgement({ ...item, nodeId: undefined, expected: undefined }), {
    projectId: "stage", failureId, runRevision: 12, executionGeneration: 0,
  });
  assert.equal(runFailureAcknowledgement({ ...item, runRevision: Number.MAX_SAFE_INTEGER + 1 }), null);
  assert.equal(runFailureAcknowledgement({ ...item, kind: "execution_approval" }), null);
});
