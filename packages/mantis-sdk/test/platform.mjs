import assert from "node:assert/strict";
import { test } from "node:test";
import { createMantisClient, MantisSdkError } from "../dist/index.js";

test("uses the keyed dispatch API and reconciles in the original project", async () => {
  const requests = [];
  const { platform } = createMantisClient({
    baseUrl: "https://example.test/mantis",
    fetch: async (url, init) => {
      requests.push([url, init.method, init.body]);
      return Response.json({
        id: "run-proof", status: "succeeded", dispatchSettled: true,
        executionContext: { projectId: "pilot/team" },
      });
    },
  });
  const input = { projectId: "pilot/team", workflowId: "smoke", runnerId: "ci", dispatchKey: "d_operation", input: "fixed candidate" };
  assert.equal((await platform.runs.dispatch(input)).id, "run-proof");
  const run = await platform.runs.byDispatchKey(input.projectId, input.dispatchKey);
  assert.equal(run.status, "succeeded");
  assert.equal(run.dispatchSettled, true);
  assert.deepEqual(requests, [
    ["https://example.test/mantis/api/runs/dispatch", "POST", JSON.stringify(input)],
    ["https://example.test/mantis/api/runs/by-dispatch-key/d_operation?projectId=pilot%2Fteam", "GET", undefined],
  ]);
});

test("TypeScript client matches the live Mantis HTTP contract", { skip: !process.env.MANTIS_WIRE_HUB_URL }, async () => {
  const env = process.env;
  const client = (baseUrl, token) => createMantisClient({ baseUrl, credentials: { mode: "bearer", getToken: () => token } });
  const hub = client(env.MANTIS_WIRE_HUB_URL, env.MANTIS_WIRE_READER_TOKEN).hub;
  const project = env.MANTIS_WIRE_HUB_PROJECT;
  const first = await hub.events(project, 0);
  assert.ok(first.items.length > 0 && first.next_cursor > 0);
  const next = await hub.events(project, first.next_cursor);
  assert.deepEqual(next, { items: [], next_cursor: first.next_cursor });

  const fault = (status, code) => (error) => error instanceof MantisSdkError && error.status === status && error.code === code;
  const outsider = client(env.MANTIS_WIRE_HUB_URL, env.MANTIS_WIRE_OUTSIDER_TOKEN).hub;
  await assert.rejects(outsider.events(project, 0), fault(403, "FORBIDDEN"));
  const expired = client(env.MANTIS_WIRE_HUB_URL, env.MANTIS_WIRE_EXPIRED_TOKEN).hub;
  await assert.rejects(expired.whoami(), fault(401, "UNAUTHORIZED"));

  const platform = client(env.MANTIS_WIRE_PLATFORM_URL, env.MANTIS_WIRE_PLATFORM_TOKEN).platform;
  const platformProject = env.MANTIS_WIRE_PLATFORM_PROJECT;
  const run = await platform.runs.byDispatchKey(platformProject, env.MANTIS_WIRE_EXISTING_KEY);
  assert.equal(run.id, env.MANTIS_WIRE_EXISTING_RUN);
  assert.equal(run.status, "succeeded");
  assert.equal(run.dispatchSettled, true);
  const detail = await platform.runs.get(run.id);
  const artifact = detail.artifacts.find((entry) => entry.name === "result");
  const contents = await platform.runs.artifact(detail.id, artifact.id);
  assert.match(await contents.text(), /mantis-actual-terminal-runner-output/);
  await assert.rejects(platform.runs.byDispatchKey(platformProject, "d_absent_contract_case"), fault(404, "dispatch_not_found"));
});
