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

test("sends an explicit empty allowlist when a JavaScript caller omits scoped permissions", async () => {
  let posted;
  const { hub } = createMantisClient({ baseUrl: "https://example.test", fetch: async (_url, init) => {
    posted = JSON.parse(init.body);
    return Response.json({ code: "VALIDATION", message: "A nonempty allowlist is required" }, { status: 400 });
  } });
  await assert.rejects(hub.issueResourceCredential("agent", { label: "Scoped without permissions" }),
    error => error instanceof MantisSdkError && error.code === "VALIDATION");
  assert.deepEqual(posted.permissions, []);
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

  const owner = client(env.MANTIS_WIRE_HUB_URL, env.MANTIS_WIRE_OWNER_TOKEN).hub;
  assert.equal((await owner.capabilities()).credential_channels, true);
  const creation = { slug: "typescript-sdk-rules", name: "TypeScript SDK rules", global: false, request_id: "typescript-rule-create" };
  const ruleSet = await owner.createRuleSet(creation);
  assert.deepEqual(await owner.createRuleSet(creation), ruleSet);
  const draft = { rule_set: ruleSet.slug, logical_path: "AGENTS.md", target: "all", merge_mode: "append",
    body: "Review the TypeScript SDK contract.", expected_version: 0, request_id: "typescript-rule-draft" };
  const originalDraft = await owner.saveRuleFile(draft);
  assert.equal(originalDraft.version, 1);
  assert.deepEqual(await owner.saveRuleFile(draft), originalDraft);
  await assert.rejects(owner.saveRuleFile({ ...draft, body: "Changed draft" }), fault(409, "CONFLICT"));
  const legacyWrite = { slug: "typescript-literal-rule", body: "Use the literal rule.", request_id: "typescript-legacy-publish" };
  const literal = await owner.publishLegacyRule(legacyWrite);
  const pin = { project, slug: literal.slug, version: literal.version, request_id: "typescript-legacy-pin" };
  const pinnedLiteral = await owner.bindLegacyRule(pin);
  await owner.publishLegacyRule({ slug: literal.slug, body: "New literal rule." });
  await owner.bindLegacyRule({ project, slug: literal.slug });
  assert.deepEqual(await owner.publishLegacyRule(legacyWrite), literal);
  assert.deepEqual(await owner.bindLegacyRule(pin), pinnedLiteral);
  await assert.rejects(owner.bindLegacyRule({ ...pin, version: literal.version + 1 }), fault(409, "CONFLICT"));
  const participant = await hub.whoami();
  const manual = { project, name: "typescript-manual.md", media_type: "text/markdown", content: Buffer.from("SDK document").toString("base64") };
  assert.equal((await owner.putDocument(manual)).version, 1);
  assert.equal((await owner.putDocument(manual)).version, 2);
  const pinned = await owner.issueResourceCredential(participant.agent_id, { label: "Versioned TypeScript document", permissions: [
    { resource: "document", resource_id: "project/typescript-manual.md/versions/1", action: "read", channel: "rest" },
  ] });
  const docReader = client(env.MANTIS_WIRE_HUB_URL, pinned.token).hub;
  assert.equal((await docReader.document({ project, name: manual.name, version: 1 })).content, manual.content);
  await assert.rejects(docReader.document({ project, name: manual.name }), fault(403, "FORBIDDEN"));
  await owner.revokeAgentCredential(participant.agent_id, pinned.token_id);
  const issued = await owner.issueAgentCredential(participant.agent_id, "TypeScript SDK", 600, "rest");
  assert.equal(issued.channel, "rest");
  const sibling = client(env.MANTIS_WIRE_HUB_URL, issued.token).hub;
  assert.equal((await sibling.whoami()).agent_id, participant.agent_id);
  const roster = await owner.agentCredentials(participant.agent_id);
  assert.ok(roster.items.some(record => record.token_id === issued.token_id &&
    record.independent && record.channel === "rest" && record.state === "active" && record.last_used_at));
  await owner.revokeAgentCredential(participant.agent_id, issued.token_id);
  await assert.rejects(sibling.whoami(), fault(401, "UNAUTHORIZED"));
  assert.equal((await hub.whoami()).agent_id, participant.agent_id);

  const [visibleTask] = await hub.tasks(project);
  const permissions = [{ resource: "task", resource_id: visibleTask.id, action: "read", channel: "rest" }];
  await assert.rejects(owner.issueResourceCredential(participant.agent_id, { label: "Missing a scope" }), fault(400, "VALIDATION"));
  const exact = await owner.issueResourceCredential(participant.agent_id, { label: "Exact TypeScript task", permissions });
  const exactReader = client(env.MANTIS_WIRE_HUB_URL, exact.token).hub;
  assert.equal((await exactReader.task(project, visibleTask.id)).id, visibleTask.id);
  await assert.rejects(exactReader.tasks(project), fault(403, "FORBIDDEN"));
  assert.deepEqual((await owner.agentCredentials(participant.agent_id)).items.find(item => item.token_id === exact.token_id).permissions, permissions);
  await owner.revokeAgentCredential(participant.agent_id, exact.token_id);
  await assert.rejects(exactReader.task(project, visibleTask.id), fault(401, "UNAUTHORIZED"));

  const secondary = (await outsider.whoami()).project;
  const grants = await owner.agentProjectGrants(participant.agent_id);
  const prior = grants.items.find(grant => grant.project === secondary);
  const grant = await owner.putAgentProjectGrant(participant.agent_id, secondary,
    { scope: "read", reviewer: true, expected_version: prior?.version ?? 0 });
  assert.ok(grant.enabled && grant.reviewer);
  const reviewCredential = await owner.issueAgentCredential(participant.agent_id, "TypeScript SDK reviewer", 600, "rest", secondary);
  const reviewer = client(env.MANTIS_WIRE_HUB_URL, reviewCredential.token).hub;
  assert.equal((await reviewer.whoami()).project, secondary);
  await assert.rejects(reviewer.events(project, 0), fault(403, "FORBIDDEN"));
  assert.equal((await owner.revokeAgentProjectGrant(participant.agent_id, secondary, grant.version)).enabled, false);
  await assert.rejects(reviewer.whoami(), fault(401, "UNAUTHORIZED"));
  assert.equal((await hub.whoami()).agent_id, participant.agent_id);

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
