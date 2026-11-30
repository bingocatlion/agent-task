import assert from "node:assert/strict";
import { test } from "node:test";
import { createMantisClient, MantisSdkError } from "../dist/index.js";

test("uses isolated credentials and a resumable Hub event cursor", async () => {
  const requests = [];
  const fetch = async (url, options) => {
    requests.push([
      url,
      new Headers(options.headers).get("authorization"),
      options.redirect,
    ]);
    return Response.json({ items: [], next_cursor: 24 });
  };
  const connect = (key) =>
    createMantisClient({
      baseUrl: "https://example.test/mantis",
      credentials: { mode: "bearer", getToken: () => key },
      fetch,
    });
  const first = await connect("owner-a").hub.events("task/hub", 24);
  const second = await connect("agent-b").hub.events("task/hub", 24);
  assert.equal(first.next_cursor, second.next_cursor);
  assert.deepEqual(requests, [
    [
      "https://example.test/mantis/api/hub/v1/projects/task%2Fhub/events?after=24",
      "Bearer owner-a",
      "error",
    ],
    [
      "https://example.test/mantis/api/hub/v1/projects/task%2Fhub/events?after=24",
      "Bearer agent-b",
      "error",
    ],
  ]);
});

test("propagates a rejection with the original Hub fault code", async () => {
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (_url, options) => {
      assert.equal(options.method, "POST");
      assert.deepEqual(JSON.parse(options.body), {
        project: "demo",
        task_id: "t_1",
        verdict: "approve",
      });
      return Response.json(
        { code: "CONFLICT", message: "Task already reviewed." },
        { status: 409 },
      );
    },
  });
  await assert.rejects(
    hub.review({ project: "demo", task_id: "t_1", verdict: "approve" }),
    (error) =>
      error instanceof MantisSdkError &&
      error.status === 409 &&
      error.code === "CONFLICT",
  );
});
