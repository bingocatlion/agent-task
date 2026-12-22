import assert from "node:assert/strict";
import { test } from "node:test";
import { createMantisClient, MantisSdkError, memoryFileResolutionReceiptQuery, memoryFileSyncReceiptQuery } from "../dist/index.js";

test("sends the same independent request ID when replaying a Runner cancellation", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(url, "https://example.test/api/hub/v1/dispatches/reconcile");
      assert.equal(options.method, "POST");
      requests.push(JSON.parse(options.body));
      return Response.json({ cancel_requested: true });
    },
  });
  await hub.controlDispatch("demo", "dispatch-a", "cancel", "cancel-a");
  await hub.controlDispatch("demo", "dispatch-a", "cancel", "cancel-a");
  await hub.controlDispatch("demo", "dispatch-a", "inspect");
  const expected = { project: "demo", request_id: "dispatch-a", action: "cancel", control_request_id: "cancel-a" };
  assert.deepEqual(requests, [expected, expected, { project: "demo", request_id: "dispatch-a", action: "inspect" }]);
});

test("passes a stable request ID to immediate Agent rotation without changing unkeyed calls", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(options.method, "POST");
      const endpoint = new URL(url);
      requests.push([endpoint.pathname, endpoint.searchParams.get("request_id")]);
      return Response.json({ agent_id: "worker" });
    },
  });
  const path = "/api/hub/v1/agents/worker/rotate";
  await hub.rotateAgent("worker");
  await hub.rotateAgent("worker", "first-rotation");
  await hub.rotateAgent("worker", "first-rotation");
  assert.deepEqual(requests, [[path, null], [path, "first-rotation"], [path, "first-rotation"]]);
});

test("uses the original request ID when issuing independent and scoped credentials", async () => {
  const drafts = [];
  const client = createMantisClient({
    baseUrl: "https://example.test",
    credentials: { mode: "bearer", getToken: () => "fixture-owner" },
    fetch: async (url, options) => {
      assert.equal(url, "https://example.test/api/hub/v1/agents/worker/credentials");
      assert.equal(options.method, "POST");
      drafts.push(JSON.parse(options.body));
      return Response.json({ token_id: "fixture-issued-token-id" });
    },
  }).hub;
  await client.issueAgentCredential("worker", "Workstation", 600, "mcp", "demo", "issue-worker");
  const permissions = [{ resource: "task", resource_id: "task-a", action: "read", channel: "mcp" }];
  await client.issueResourceCredential("worker", { label: "Workstation", project: "demo", channel: "mcp",
    lifetime_seconds: 600, permissions, request_id: "scoped-issue-worker" });
  assert.deepEqual(drafts, [
    { label: "Workstation", lifetime_seconds: 600, channel: "mcp", project: "demo", request_id: "issue-worker" },
    { label: "Workstation", lifetime_seconds: 600, channel: "mcp", project: "demo", permissions, request_id: "scoped-issue-worker" },
  ]);
});

test("retries credential revocation with the original query request ID", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    credentials: { mode: "bearer", getToken: () => "fixture-owner" },
    fetch: async (url, options) => {
      assert.equal(options.method, "DELETE");
      assert.equal(options.body, undefined);
      requests.push(url);
      return Response.json({});
    },
  });
  await hub.revokeAgentCredential("worker", "token-a", "revoke-worker-a");
  await hub.revokeAgentCredential("worker", "token-a", "revoke-worker-a");
  const route = "https://example.test/api/hub/v1/agents/worker/credentials/token-a?request_id=revoke-worker-a";
  assert.deepEqual(requests, [route, route]);
});

test("passes the original repository link ID and decodes the binding", async () => {
  const input = { project: "demo", remote: "git@fixture.invalid:team/project.git", request_id: "link-demo" };
  const binding = { id: "repo-fixture", project: "demo", remote: "fixture.invalid/team/project", openspec_root: "openspec" };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    credentials: { mode: "bearer", getToken: () => "fixture-owner" },
    fetch: async (url, options) => {
      assert.equal(url, "https://example.test/api/hub/v1/repositories");
      assert.equal(options.method, "POST");
      assert.deepEqual(JSON.parse(options.body), input);
      return Response.json(binding);
    },
  });
  assert.deepEqual(await hub.linkRepository(input), binding);
});

test("preserves the request ID and expected revision for project grant changes", async () => {
  const calls = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(url, "https://example.test/api/hub/v1/agents/worker/project-grants/demo");
      calls.push([options.method, JSON.parse(options.body)]);
      return Response.json({ project: "demo", version: 2, enabled: options.method === "PUT" });
    },
  });
  const put = { scope: "read", reviewer: true, expected_version: 1, request_id: "grant-demo" };
  await hub.putAgentProjectGrant("worker", "demo", put);
  await hub.revokeAgentProjectGrant("worker", "demo", 2, "revoke-demo");
  await hub.revokeAgentProjectGrant("worker", "demo", 2, "revoke-demo");
  const revoke = { expected_version: 2, request_id: "revoke-demo" };
  assert.deepEqual(calls, [["PUT", put], ["DELETE", revoke], ["DELETE", revoke]]);
});

test("preserves keyed rule grants and repository override requests across retries", async () => {
  const calls = [];
  const grant = { project: "demo", agent_id: "worker", resource: "project_rules", resource_id: "demo",
    action: "edit_override", channel: "rest", enabled: true, expected_version: 1, request_id: "grant-worker" };
  const override = { project: "demo", repository_id: "repo", logical_path: "AGENTS.md", target: "all",
    merge_mode: "replace", body: "Verify the original rule.", expected_version: 2, request_id: "replace-rule" };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(options.method, "PUT");
      const path = new URL(url).pathname;
      calls.push([path, JSON.parse(options.body)]);
      return Response.json({ version: path.endsWith("rule-grants") ? 2 : 3 });
    },
  });
  for (let attempt = 0; attempt < 2; attempt++) {
    assert.equal((await hub.putRuleGrant(grant)).version, 2);
    assert.equal((await hub.saveRuleOverride(override)).version, 3);
  }
  const grantCall = ["/api/hub/v1/rule-grants", grant];
  const overrideCall = ["/api/hub/v1/rule-overrides", override];
  assert.deepEqual(calls, [grantCall, overrideCall, grantCall, overrideCall]);
});

test("sends a stable request ID when creating an Agent or Reviewer", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(options.method, "POST");
      requests.push([new URL(url).pathname, JSON.parse(options.body)]);
      return Response.json({ agent_id: "worker", token: "fixture-issued", expires_at: "2030-01-01T00:00:00Z" });
    },
  });
  for (let attempt = 0; attempt < 2; attempt++) {
    await hub.createAgent("demo", "Worker", "write", "create-worker");
  }
  await hub.createReviewer("demo", "Reviewer", "create-reviewer");
  const agent = ["/api/hub/v1/agents", { project: "demo", name: "Worker", scope: "write", request_id: "create-worker" }];
  assert.deepEqual(requests, [agent, agent,
    ["/api/hub/v1/reviewers", { project: "demo", name: "Reviewer", request_id: "create-reviewer" }],
  ]);
});

test("uses the original request ID for project creation and both enrollment routes", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(options.method, "POST");
      requests.push([new URL(url).pathname, JSON.parse(options.body)]);
      return Response.json({});
    },
  });
  const project = { id: "demo", deps_unblock_on: "done" };
  await hub.createProject(project, "original-project");
  await hub.createEnrollment("demo", "read", "direct-invite");
  await hub.createApprovalEnrollment("demo", "read", "reviewed-invite");
  await hub.createApprovalEnrollment("demo", "read", "reviewed-invite");
  const approval = ["/api/hub/v1/agents/enrollment/approval", { project: "demo", scope: "read", request_id: "reviewed-invite" }];
  assert.deepEqual(requests, [
    ["/api/hub/v1/projects", { ...project, request_id: "original-project" }],
    ["/api/hub/v1/agents/enrollment", { project: "demo", scope: "read", request_id: "direct-invite" }],
    approval, approval,
  ]);
});

test("preserves the checklist source, entry order and reconciliation key on import retries", async () => {
  const payload = { project: "demo", change: "deploy", request_id: "original-checklist", repository_id: "repo-demo",
    source_sha256: "a".repeat(64), entries: [
      { key: "1.1", title: "Build", fingerprint: "b".repeat(64), done: true },
      { key: "1.2", title: "Deploy", fingerprint: "c".repeat(64), done: false, depends_on: ["1.1"] },
    ] };
  const original = [{ id: "task-demo", spec_key: "1.1", status: "done" }];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(url, "https://example.test/api/hub/v1/openspec/import");
      assert.equal(options.method, "POST");
      assert.deepEqual(JSON.parse(options.body), payload);
      return Response.json(original);
    },
  });
  assert.deepEqual(await hub.importChecklist(payload), original);
  assert.deepEqual(await hub.importChecklist(payload), original);
});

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

test("discovers versioned Hub capabilities and claims the selected task", async () => {
  const types = {
    api_version: "v1",
    mcp_path: "/mcp",
    mcp_transports: ["streamable-http", "stdio"],
    mcp_tools: ["claim_task", "whoami"],
  };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test/team",
    fetch: async (url, options) => {
      if (url === "https://example.test/team/api/hub/v1/capabilities") {
        assert.equal(options.method, "GET");
        return Response.json(types);
      }
      assert.equal(url, "https://example.test/team/api/hub/v1/tasks/claim");
      assert.equal(options.method, "POST");
      assert.deepEqual(JSON.parse(options.body), { project: "demo", task_id: "t_2" });
      return Response.json({ id: "t_2", project: "demo", claim_token: "fixture-lease" });
    },
  });
  assert.deepEqual(await hub.capabilities(), types);
  const claim = await hub.claimTask("demo", "t_2");
  assert.equal(claim.id, "t_2");
  assert.equal(claim.claim_token, "fixture-lease");
});

test("sends original request IDs and the active generation for recoverable Hub writes", async () => {
  const calls = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      const path = new URL(url).pathname;
      calls.push([path, JSON.parse(options.body)]);
      if (path.endsWith("/handoff")) {
        return Response.json({ task: { id: "t_2" }, next: null, next_lease_lost: true });
      }
      return Response.json({ id: "t_2" });
    },
  });
  const lease = { project: "demo", task_id: "t_2", claim_token: "fixture-claim", lease_generation: 7 };
  const heartbeat = { ...lease, progress: "Verified the revision", request_id: "renew-7" };
  const note = { ...lease, kind: "decision", body: "Record evidence", request_id: "note-7" };
  const checkpoint = { ...lease, snapshot: { next_step: "Review the checkpoint" }, request_id: "snapshot-7" };
  const handoff = { ...lease, to_status: "review", note: "Ready for review", request_id: "handoff-7" };
  const memory = { project: "demo", key: "handoff-note", body: "Pending", request_id: "memory-7" };
  const document = { project: "demo", name: "handoff.md", content: "b2s=", request_id: "document-7" };

  await hub.claimTask("demo", "t_2", { requestId: "claim-7", timeoutMs: 500 });
  await hub.heartbeat(heartbeat);
  await hub.addTaskNote(note);
  await hub.saveSnapshot(checkpoint);
  assert.equal((await hub.handoff(handoff)).next_lease_lost, true);
  await hub.putMemory(memory);
  await hub.putDocument(document);
  assert.deepEqual(calls, [
    ["/api/hub/v1/tasks/claim", { project: "demo", task_id: "t_2", request_id: "claim-7" }],
    ["/api/hub/v1/tasks/heartbeat", heartbeat],
    ["/api/hub/v1/tasks/notes", note],
    ["/api/hub/v1/tasks/snapshot", checkpoint],
    ["/api/hub/v1/tasks/handoff", handoff],
    ["/api/hub/v1/memory", memory],
    ["/api/hub/v1/documents", document],
  ]);
});

test("TypeScript SDK recovers committed Hub writes after lost responses", { skip: !process.env.MANTIS_WIRE_HUB_URL }, async () => {
  const baseUrl = process.env.MANTIS_WIRE_HUB_URL;
  const project = "typescript-receipt-fixture";
  const owner = createMantisClient({ baseUrl, credentials: {
    mode: "bearer", getToken: () => process.env.MANTIS_WIRE_OWNER_TOKEN,
  } }).hub;
  await owner.createProject({ id: project, deps_unblock_on: "done" }, "typescript-receipt-project");
  const first = await owner.createTask({ project, title: "Verify SDK lease receipts", request_id: "typescript-receipt-task" });
  const second = await owner.createTask({ project, title: "Verify conflicting claim ID", request_id: "typescript-conflict-task" });
  const agent = await owner.createAgent(project, "TypeScript receipt worker", "write", "typescript-receipt-worker");
  const start = (await owner.events(project, 0)).next_cursor;
  const pendingLosses = new Set([
    "/tasks/claim", "/tasks/heartbeat", "/tasks/notes", "/tasks/snapshot", "/tasks/handoff", "/memory", "/documents",
  ]);
  const dropped = new Map();
  const worker = createMantisClient({
    baseUrl,
    credentials: { mode: "bearer", getToken: () => agent.token },
    fetch: async (url, init) => {
      const response = await fetch(url, init);
      const path = new URL(url).pathname.replace(/.*\/api\/hub\/v1/, "");
      if (response.ok && init.method === "POST" && pendingLosses.delete(path)) {
        dropped.set(path, await response.json());
        throw new TypeError("fixture lost the committed HTTP response");
      }
      return response;
    },
  }).hub;
  const recover = async (path, request) => {
    await assert.rejects(request, error => error instanceof MantisSdkError && error.kind === "network");
    const replayed = await request();
    assert.deepEqual(replayed, dropped.get(path));
    return replayed;
  };

  const claimOptions = { requestId: "typescript-claim" };
  const claim = await recover("/tasks/claim", () => worker.claimTask(project, first.id, claimOptions));
  await assert.rejects(worker.claimTask(project, second.id, claimOptions),
    error => error instanceof MantisSdkError && error.status === 409 && error.code === "CONFLICT");
  const lease = { project, task_id: first.id, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  const heartbeat = { ...lease, progress: "Checked the revision", request_id: "typescript-heartbeat" };
  await recover("/tasks/heartbeat", () => worker.heartbeat(heartbeat));
  const note = { ...lease, kind: "decision", body: "Record the revision", request_id: "typescript-note" };
  await recover("/tasks/notes", () => worker.addTaskNote(note));
  const checkpoint = { ...lease, snapshot: { next_step: "Read the original checkpoint" }, request_id: "typescript-checkpoint" };
  await recover("/tasks/snapshot", () => worker.saveSnapshot(checkpoint));
  const handoff = { ...lease, to_status: "review", note: "Verify the original handoff", request_id: "typescript-handoff" };
  const submitted = await recover("/tasks/handoff", () => worker.handoff(handoff));
  assert.equal(submitted.task.status, "review");
  assert.equal(submitted.task.snapshot.next_step, checkpoint.snapshot.next_step);
  const memory = { project, scope: "project", key: "typescript-receipt-memory", body: "Reviewed", request_id: "typescript-memory" };
  const document = {
    project, name: "typescript-receipt.md", media_type: "text/markdown",
    content: Buffer.from("Reviewed").toString("base64"), request_id: "typescript-document",
  };
  assert.equal((await recover("/memory", () => worker.putMemory(memory))).version, 1);
  assert.equal((await recover("/documents", () => worker.putDocument(document))).version, 1);
  assert.equal(pendingLosses.size, 0);
  const events = (await owner.events(project, start)).items.filter(event => event.task_id === first.id);
  assert.deepEqual(events.map(event => event.kind),
    ["task_claimed", "task_note_added", "task_note_added", "snapshot_saved", "task_handoff"]);
});

test("preserves stable task creation IDs and optimistic dependency commands", async () => {
  const calls = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      calls.push([new URL(url).pathname, options.method, JSON.parse(options.body)]);
      return Response.json({
        id: "t_2", version: 2, tasks: [{ ref: "prepare", task: { id: "t_2", version: 1 } }],
      });
    },
  });
  const batch = {
    project: "demo",
    request_id: "create-1",
    tasks: [{ ref: "prepare", title: "Prepare", priority: 3 }],
  };
  const edge = { project: "demo", task_id: "t_2", expected_version: 1, prerequisite_id: "t_1" };
  assert.equal((await hub.createTasks(batch)).tasks[0].task.version, 1);
  assert.equal((await hub.addTaskDependency(edge)).version, 2);
  assert.deepEqual(calls, [
    ["/api/hub/v1/tasks/create-batch", "POST", batch],
    ["/api/hub/v1/tasks/dependencies/add", "POST", edge],
  ]);
});

test("recovers an exact lease generation using the authenticated ticket", async () => {
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      const path = new URL(url).pathname;
      requests.push([path, options.method, JSON.parse(options.body)]);
      if (path.endsWith("/prepare")) {
        return Response.json({ recovery_token: "fixture-recovery", expires_at: "2026-12-01T07:00:00Z" });
      }
      return Response.json({ id: "task", attempt: 4, lease_generation: 5, claim_token: "fixture-claim" });
    },
  });
  const task = { project: "demo", task_id: "task", lease_generation: 4, request_id: "prepare-retry" };
  const ticket = await hub.prepareTaskResume(task);
  const resumed = await hub.resumeTask({ project: task.project, task_id: task.task_id, recovery_token: ticket.recovery_token });
  assert.equal(resumed.attempt, 4);
  assert.equal(resumed.lease_generation, 5);
  assert.deepEqual(requests, [
    ["/api/hub/v1/tasks/resume/prepare", "POST", task],
    ["/api/hub/v1/tasks/resume", "POST", { project: "demo", task_id: "task", recovery_token: "fixture-recovery" }],
  ]);
});

test("opens an authenticated Hub event stream after the board snapshot", async () => {
  const requested = [];
  const client = createMantisClient({
    baseUrl: "https://example.test/hub",
    credentials: { mode: "bearer", getToken: () => "project-reader" },
    fetch: async (url, init) => {
      const headers = new Headers(init.headers);
      requested.push([new URL(url).pathname, headers.get("authorization"), headers.get("last-event-id")]);
      if (new URL(url).pathname.endsWith("/snapshot")) return Response.json({ tasks: [], event_cursor: 12 });
      assert.equal(headers.get("accept"), "text/event-stream");
      assert.equal(new URL(url).searchParams.get("after"), "12");
      return new Response([
        ": keepalive\r\n\r\n",
        'id: 13\r\ndata: {"cursor":13,"kind":"plan_imported","actor":"owner","at":"2026-12-01T00:00:00Z"}\r\n\r\n',
        'id: 13\r\ndata: {"cursor":13,"kind":"plan_imported","actor":"owner","at":"2026-12-01T00:00:00Z"}\r\n\r\n',
        'id: 15\r\ndata: {"cursor":15,"kind":"review_approve","actor":"owner","at":"2026-12-01T00:00:01Z"}\r\n\r\n',
      ].join(""), { headers: { "content-type": "text/event-stream" } });
    },
  });
  const snapshot = await client.hub.projectSnapshot("demo");
  const received = [];
  for await (const item of client.hub.streamProjectEvents("demo", snapshot.event_cursor)) received.push(item.cursor);
  assert.deepEqual(received, [13, 15]);
  assert.deepEqual(requested, [
    ["/hub/api/hub/v1/projects/demo/snapshot", "Bearer project-reader", null],
    ["/hub/api/hub/v1/projects/demo/events/stream", "Bearer project-reader", "12"],
  ]);
});

test("reads exact memory revisions and preserves idempotent delete coordinates", async () => {
  const key = { project: "demo", scope: "task", task_id: "t_a", key: "bugfix/retry" };
  const read = { ...key, version: 2 };
  const write = { ...key, body: "Atomic retry", expected_version: 2, claim_token: "lease" };
  const remove = { ...key, expected_version: 3, request_id: "delete-retry", claim_token: "lease", lease_generation: 7 };
  const requests = [];
  const { hub } = createMantisClient({
    baseUrl: "https://example.test/team",
    credentials: { mode: "bearer", getToken: () => "fixture-token" },
    fetch: async (url, options) => {
      const path = new URL(url).pathname;
      assert.equal(options.method, "POST");
      assert.equal(new Headers(options.headers).get("authorization"), "Bearer fixture-token");
      const body = JSON.parse(options.body);
      requests.push([path, body]);
      if (path.endsWith("/get")) return Response.json({ ...read, body: "Before fix", author: "fixture" });
      if (path.endsWith("/delete")) return Response.json({ ...key, deleted_through_version: 3, deleted_at: "2026-12-02T00:00:00Z" });
      return Response.json({ ...key, version: 3, body: write.body, author: "fixture" });
    },
  });
  assert.equal((await hub.memory(read)).body, "Before fix");
  assert.equal((await hub.putMemory(write)).version, 3);
  assert.equal((await hub.deleteMemory(remove)).deleted_through_version, 3);
  assert.deepEqual(requests, [
    ["/team/api/hub/v1/memory/get", read],
    ["/team/api/hub/v1/memory", write],
    ["/team/api/hub/v1/memory/delete", remove],
  ]);
});

test("presence updates reuse the original request ID and return the receipt", async () => {
  const input = { request_id: "fixture-presence", machine: "workstation" };
  const receipt = { ...input, reported_at: "2026-12-06T00:00:00Z" };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      assert.equal(String(url), "https://example.test/api/hub/v1/whoami");
      assert.equal(options.method, "POST");
      assert.deepEqual(JSON.parse(options.body), input);
      return new Response(JSON.stringify({ agent_id: "agent", name: "Agent", owner: false, presence_receipt: receipt }));
    },
  });
  assert.deepEqual((await hub.reportPresence(input)).presence_receipt, receipt);
});


test("workspace sync receipt lookup sends only the original receipt coordinates", async () => {
  const input = { request_id: "sync-edge", project: "demo", machine: "shared", logical_path: "AGENTS.md",
    content: "修复 <script> & 👋\u2028line\u2029next\r\n\"", expected_version: 0 };
  const query = await memoryFileSyncReceiptQuery(input);
  assert.deepEqual(query, { project: "demo", request_id: "sync-edge",
    input_sha256: "678b6d4d3374baef979c3999515434d4a71e4679ce1348004d1372aa4cf29184" });
  const paths = [];
  const original = { state: "applied", head: { version: 1, digest: "1".repeat(64) } };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      paths.push(new URL(url).pathname);
      assert.equal(options.method, "POST");
      const payload = JSON.parse(options.body);
      if (url.endsWith("/receipt")) {
        assert.deepEqual(payload, query);
        return Response.json({ result: original });
      }
      assert.deepEqual(payload, input);
      return Response.json(original);
    },
  });
  assert.deepEqual(await hub.syncMemoryFile(input), original);
  assert.deepEqual(await hub.memoryFileSyncReceipt(query), { result: original });
  assert.deepEqual(paths, ["/api/hub/v1/memory/files/sync", "/api/hub/v1/memory/files/sync/receipt"]);
});

test("TypeScript SDK reads the original workspace sync receipt after losing the committed reply", {
  skip: !process.env.MANTIS_WIRE_HUB_URL,
}, async () => {
  const baseUrl = process.env.MANTIS_WIRE_HUB_URL;
  const credentials = { mode: "bearer", getToken: () => process.env.MANTIS_WIRE_OWNER_TOKEN };
  const project = "typescript-workspace-receipt";
  const owner = createMantisClient({ baseUrl, credentials }).hub;
  await owner.createProject({ id: project, deps_unblock_on: "done" }, "typescript-workspace-project");

  const input = { project, machine: "shared", logical_path: "AGENTS.md",
    content: "修复 <script> & 👋\u2028line\u2029next\r\n\"", expected_version: 0, request_id: "lost-workspace" };
  const query = await memoryFileSyncReceiptQuery(input);
  assert.deepEqual(await owner.memoryFileSyncReceipt(query), {});

  let committed;
  const interrupted = createMantisClient({ baseUrl, credentials, fetch: async (url, options) => {
    const result = await fetch(url, options);
    assert.equal(result.status, 200);
    committed = await result.json();
    throw new TypeError("fixture lost the committed workspace response");
  } }).hub;
  await assert.rejects(interrupted.syncMemoryFile(input), error =>
    error instanceof MantisSdkError && error.kind === "network");
  assert.equal(committed.head.version, 1);
  const newer = await owner.syncMemoryFile({ ...input, content: "Later workspace contents",
    expected_version: 1, request_id: "later-workspace" });
  assert.equal(newer.head.version, 2);
  const prior = (await owner.events(project, 0)).next_cursor;
  assert.deepEqual(await owner.memoryFileSyncReceipt(query), { result: committed });
  await assert.rejects(owner.memoryFileSyncReceipt({ ...query, input_sha256: "3".repeat(64) }),
    error => error instanceof MantisSdkError && error.status === 409 && error.code === "CONFLICT");
  assert.deepEqual(await owner.events(project, prior), { items: [], next_cursor: prior });

  const candidate = await owner.syncMemoryFile({ ...input, content: "Candidate for review",
    expected_version: 1, request_id: "workspace-candidate" });
  assert.equal(candidate.state, "conflict");
  const resolution = { project, conflict_id: candidate.conflict_id, expected_version: 2, expected_deleted: false,
    request_id: input.request_id, resolution: "merged", content: "合并 <checked> & 👋\u2028next\r\n\"" };
  const reviewedQuery = await memoryFileResolutionReceiptQuery(resolution);
  assert.deepEqual(await owner.memoryFileResolutionReceipt(reviewedQuery), {});
  await assert.rejects(interrupted.resolveMemoryFileConflict(resolution), error =>
    error instanceof MantisSdkError && error.kind === "network");
  const reviewed = committed;
  assert.equal(reviewed.state, "resolved");
  assert.equal(reviewed.head.version, 3);
  assert.equal((await owner.syncMemoryFile({ ...input, content: "Workspace changed after review",
    expected_version: 3, request_id: "workspace-after-review" })).head.version, 4);
  const beforeReviewLookup = (await owner.events(project, 0)).next_cursor;
  assert.deepEqual(await owner.memoryFileResolutionReceipt(reviewedQuery), { result: reviewed });
  await assert.rejects(owner.memoryFileResolutionReceipt(query), error =>
    error instanceof MantisSdkError && error.status === 409 && error.code === "CONFLICT");
  assert.deepEqual(await owner.events(project, beforeReviewLookup), { items: [], next_cursor: beforeReviewLookup });
});

test("reads the project pending reviews page with its cursor and cancellation signal", async () => {
  const controller = new AbortController();
  const page = {
    items: [{ project: "demo", task_id: "task-2", title: "Submitted", submission_revision: 3 }],
    next_cursor: "second-page",
  };
  const { hub } = createMantisClient({
    baseUrl: "https://example.test",
    fetch: async (url, options) => {
      const path = new URL(url);
      assert.equal(path.pathname, "/api/hub/v1/projects/demo/pending-reviews");
      assert.equal(path.searchParams.get("cursor"), "first-page");
      assert.equal(path.searchParams.get("limit"), "20");
      assert.equal(options.method, "GET");
      assert.equal(options.signal.aborted, false);
      return Response.json(page);
    },
  });
  assert.deepEqual(await hub.pendingReviews("demo", { cursor: "first-page", limit: 20 }, { signal: controller.signal }), page);
});
