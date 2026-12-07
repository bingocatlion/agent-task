// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { mkdir, readFile, readdir, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';

const [binary, work] = process.argv.slice(2);
assert.ok(binary && work && process.env.MANTIS_SCYLLADB_HOSTS === '127.0.0.1' &&
  /^mantis_test_service_\d+$/.test(process.env.MANTIS_SCYLLADB_KEYSPACE), 'Use the managed ScyllaDB service fixture');
const tenant = 'fixture-' + randomBytes(6).toString('hex');
const owner = randomBytes(32).toString('hex');
const project = 'task-service';
const change = 'scylla-writeback';
const workspace = join(work, 'workspace');
const manuscript = join(workspace, 'openspec', 'changes', change, 'tasks.md');
const graphKey = join(work, 'graph-key.json');
await writeFile(graphKey, JSON.stringify({ active: 'fixture', keys: { fixture: randomBytes(32).toString('base64') } }), { mode: 0o600 });
await mkdir(join(manuscript, '..'), { recursive: true });
const original = '## Development\r\n- [ ] 1.1 Add a ScyllaDB task transport\r\n- [ ] 1.2 Verify the follow-up\r\n';
await writeFile(manuscript, original);
const git = (...args) => execFileSync('git', ['-C', workspace, '-c', 'core.hooksPath=/dev/null', '-c', 'commit.gpgsign=false',
  '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', ...args], { encoding: 'utf8' }).trim();
git('init', '-qb', 'main');
git('remote', 'add', 'origin', 'https://fixture.invalid/mantis/workspace.git');
const runtimeEnv = { ...process.env, MANTIS_TENANT_ID: tenant, MANTIS_OWNER_TOKEN: owner,
  MANTIS_CONTENT_KEY_FILE: graphKey, MANTIS_GRAPH_BLOB_DIR: join(work, 'graphs') };
const children = [];
const api = '/api/hub/v1';
const mcpInitialize = { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'scylladb-runtime-test', version: '1' } };
const serveArgs = ['serve', '-driver', 'scylladb', '-listen', '127.0.0.1:0', '-print-address', '-reap-interval', '1s'];

async function stop(child) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exit = once(child, 'exit');
  child.kill();
  const timer = setTimeout(() => child.kill('SIGKILL'), 6500);
  await exit.finally(() => clearTimeout(timer));
}

async function serve(mode, executable = binary) {
  const child = spawn(executable, serveArgs, {
    env: { ...runtimeEnv, MANTIS_SCYLLADB_SCHEMA_MODE: mode }, stdio: ['ignore', 'pipe', 'pipe'],
  });
  children.push(child);
  let diagnostics = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { diagnostics = (diagnostics + chunk).slice(-4000); });
  const lines = createInterface({ input: child.stdout });
  try {
    const signal = AbortSignal.timeout(30_000);
    const [line] = await Promise.race([once(lines, 'line', { signal }), once(child, 'exit', { signal })]);
    assert.match(String(line), /^127\.0\.0\.1:\d+$/, 'Hub startup failed: ' + diagnostics);
    return { child, url: `http://${line}` };
  } finally {
    lines.close();
  }
}

function rejectedStartup(mode, ownerToken, reason) {
  const result = spawnSync(binary, serveArgs, {
    env: { ...runtimeEnv, MANTIS_OWNER_TOKEN: ownerToken, MANTIS_SCYLLADB_SCHEMA_MODE: mode }, encoding: 'utf8', timeout: 15000,
  });
  assert.equal(result.status, 1);
  assert.match(result.stderr, reason);
  assert.equal(result.stdout.trim(), '');
}

async function raw(root, path, body, token = owner, method = body === undefined ? 'GET' : 'POST') {
  const response = await fetch(root + api + path, { method, signal: AbortSignal.timeout(8000),
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  return { status: response.status, body: await response.json() };
}

async function request(root, path, body, token = owner, status = 200, method) {
  const response = await raw(root, path, body, token, method);
  assert.equal(response.status, status, path + ': ' + (response.body?.code ?? ''));
  return response.body;
}

async function mcp(root, token, method, params = {}) {
  const response = await fetch(root + '/mcp', { method: 'POST', signal: AbortSignal.timeout(8000),
    headers: { authorization: `Bearer ${token}`, accept: 'application/json, text/event-stream',
      'content-type': 'application/json', 'mcp-protocol-version': mcpInitialize.protocolVersion },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
  assert.equal(response.status, 200, method);
  const reply = await response.json();
  assert.equal(reply.error, undefined, method + ': ' + reply.error?.message);
  return reply.result;
}

async function tool(root, token, name, args) {
  const output = await mcp(root, token, 'tools/call', { name, arguments: args });
  assert.equal(Boolean(output.isError), false, name + ': ' + output.content?.[0]?.text);
  return output.structuredContent.data;
}

async function loseResponse(writer, path, body, committedResponse, method = 'POST', bearer = owner) {
  let committed;
  let upstreamError;
  const relay = createServer(async (req, res) => {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      committed = await request(writer, path, JSON.parse(Buffer.concat(chunks)), bearer, 200, method);
    } catch (error) {
      upstreamError = error;
    } finally {
      res.destroy();
    }
  });
  try {
    await new Promise(resolve => relay.listen(0, '127.0.0.1', resolve));
    await assert.rejects(raw('http://127.0.0.1:' + relay.address().port, path, body, bearer, method));
    if (upstreamError) throw upstreamError;
    assert.ok(committedResponse(committed), 'The upstream must commit before the relay drops the response');
    return committed;
  } finally {
    await new Promise((resolve, reject) => relay.close(err => err ? reject(err) : resolve()));
  }
}

async function verifyIndependentCredentials(writer, peer, worker) {
  const path = `/agents/${worker.agent_id}/credentials`;
  const body = { label: 'REST fixture', channel: 'rest', lifetime_seconds: 3600, request_id: 'issued-rest-worker' };
  const issued = await loseResponse(writer, path, body, result => result?.token_id);
  const replay = await tool(peer, owner, 'admin_issue_credential', { agent_id: worker.agent_id, ...body, project });
  assert.ok(issued.token === replay.token && issued.token_id === replay.token_id, 'Peer did not recover the original issuance receipt');
  assert.equal((await request(peer, path, { ...body, label: 'Different input' }, owner, 409)).code, 'CONFLICT');
  const other = await tool(writer, owner, 'admin_issue_credential', {
    agent_id: worker.agent_id, label: 'MCP fixture', channel: 'mcp', lifetime_seconds: 3600, request_id: 'issued-mcp-worker',
  });
  assert.equal((await request(peer, '/whoami', undefined, issued.token)).agent_id, worker.agent_id);
  assert.equal((await request(peer, '/whoami', undefined, other.token, 403)).code, 'FORBIDDEN');
  assert.equal((await tool(peer, other.token, 'whoami', {})).agent_id, worker.agent_id);
  assert.equal((await request(peer, path, undefined, worker.token, 403)).code, 'FORBIDDEN');
  const tools = await mcp(peer, worker.token, 'tools/list');
  assert.ok(!tools.tools.some(item => item.name === 'admin_revoke_credential'));

  const catalog = await tool(peer, owner, 'admin_list_credentials', { agent_id: worker.agent_id });
  assert.deepEqual(catalog.items.map(item => item.generation), [other.generation, issued.generation, 1]);
  assert.ok(catalog.items[0].independent && !catalog.items[2].independent);
  assert.ok(!JSON.stringify(catalog).includes(issued.token), 'Metadata disclosed a bearer');
  const previous = await request(peer, `${path}?before_generation=${issued.generation}`);
  assert.deepEqual(previous.items.map(item => item.generation), [1]);

  const revocationRequest = 'revoke-workstation-credential';
  await tool(peer, owner, 'admin_revoke_credential', { agent_id: worker.agent_id, token_id: issued.token_id, request_id: revocationRequest });
  assert.equal((await request(writer, `${path}/${other.token_id}?request_id=${revocationRequest}`, undefined, owner, 409, 'DELETE')).code, 'CONFLICT');
  await request(writer, `${path}/${issued.token_id}?request_id=${revocationRequest}`, undefined, owner, 200, 'DELETE');
  assert.equal((await request(peer, '/whoami', undefined, issued.token, 401)).code, 'UNAUTHORIZED');
  assert.equal((await request(writer, path, body, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(writer, '/whoami', undefined, worker.token)).agent_id, worker.agent_id);
  assert.equal((await tool(writer, other.token, 'whoami', {})).agent_id, worker.agent_id);
  const revoked = (await request(writer, path)).items.find(item => item.token_id === issued.token_id);
  assert.equal(revoked.state, 'revoked');
  assert.equal(revoked.expires_at, issued.expires_at);
  assert.ok(Number.isFinite(Date.parse(revoked.revoked_at)));
  if (process.env.MANTIS_SCYLLADB_LEGACY_BINARY) {
    const legacy = await serve('audit', process.env.MANTIS_SCYLLADB_LEGACY_BINARY);
    assert.equal((await request(legacy.url, '/whoami', undefined, issued.token, 401)).code, 'UNAUTHORIZED');
    assert.equal((await request(legacy.url, '/whoami', undefined, worker.token)).agent_id, worker.agent_id);
    assert.equal((await tool(legacy.url, other.token, 'whoami', {})).agent_id, worker.agent_id);
    await stop(legacy.child);
    console.log('An older Hub on the same ScyllaDB tenant rejected the revoked token and accepted both siblings');
  }
  const history = await request(peer, `/projects/${project}/events`);
  assert.equal(history.items.filter(item => item.kind === 'agent_credential_issued').length, 2);
  assert.equal(history.items.filter(item => item.kind === 'agent_credential_revoked').length, 1);
  console.log('Two ScyllaDB Hubs passed REST response loss and MCP issuance replay, generation pagination, channel fencing and independent token revocation');
}

async function verifyAgentCreation(writer, peer) {
  const project = 'keyed-agent';
  await request(writer, '/projects', {id: project});
  const input = {project, name: 'Recoverable Agent', request_id: 'agent-original'};
  const created = await loseResponse(writer, '/agents', input, result => Boolean(result.agent_id && result.token));
  assert.deepEqual(await tool(peer, owner, 'admin_create_agent', {...input, scope: 'write'}), created);
  assert.equal((await request(peer, '/agents', {...input, name: 'Other Agent'}, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(peer, '/reviewers', input, owner, 409)).code, 'CONFLICT');
  await request(peer, `/agents/${created.agent_id}/credentials/rotate`, {lifetime_seconds: 3600, grace_seconds: 300});
  assert.equal((await request(writer, '/whoami', undefined, created.token)).agent_id, created.agent_id);
  assert.equal((await request(writer, '/agents', input, owner, 409)).code, 'CONFLICT');
  const reviewerInput = {project, name: 'Recoverable Reviewer', request_id: 'reviewer-original'};
  const reviewer = await request(writer, '/reviewers', reviewerInput);
  assert.equal(reviewer.reviewer, true);
  assert.deepEqual(await request(peer, '/reviewers', reviewerInput), reviewer);
  assert.equal((await request(writer, `/projects/${project}/agents`)).length, 2);
  console.log('Two ScyllaDB Hubs recovered original Agent and Reviewer credentials and refused a rotated primary during grace');
}

async function verifyGraphBuildReceipts(first, second) {
  const project = 'graph-build-receipts';
  await request(first, '/projects', { id: project });
  const repo = await request(first, '/repositories', { project, remote: 'https://fixture.invalid/team/graph-replay.git' });
  const ref = { project, repository_id: repo.id };
  const originalCommit = 'a'.repeat(40), newCommit = 'b'.repeat(40);
  const observe = (expected_version, commit) => request(first, '/repositories/branches/sync',
    { ...ref, expected_version, default_branch: 'main', branches: [{ name: 'main', commit }] });
  await observe(0, originalCommit);
  const input = { ...ref, expected_commit: originalCommit, indexer_version: 'fixture',
    index_config_sha256: 'd'.repeat(64), request_id: 'original-graph-prepare' };
  const prepared = await loseResponse(first, '/graphs/builds', input, result => result.state === 'building');
  const failure = { code: 'indexer_failed', request_id: 'original-graph-failure' };
  const graphPath = `/projects/${project}/repositories/${repo.id}/graphs`;
  const route = `${graphPath}/builds/${prepared.id}/fail`;
  const failed = await loseResponse(first, route, failure, result => result.state === 'failed');
  await observe(1, newCommit);
  const replacement = { ...input, expected_commit: newCommit, request_id: undefined };
  const current = await request(first, '/graphs/builds', replacement);
  assert.notEqual(current.id, prepared.id);
  const snapshot = `/projects/${project}/snapshot`;
  const cursor = (await request(second, snapshot)).event_cursor;
  assert.deepEqual(await request(second, '/graphs/builds', input), prepared);
  assert.deepEqual(await request(second, route, failure), failed);
  assert.equal((await request(second, '/graphs/builds', { ...input, expected_commit: newCommit }, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(second, route, { ...failure, code: 'invalid_artifact' }, owner, 409)).code, 'CONFLICT');
  assert.deepEqual(await request(second, '/graphs/builds', replacement), current);
  assert.equal((await request(second, snapshot)).event_cursor, cursor);
  console.log('Two ScyllaDB Hubs replayed graph preparation and failure after REST response loss without changing the replacement build');
}

async function verifyRunnerSettingReceipts(first, second) {
  const settingsProject = 'runner-settings-receipts';
  await request(first, '/projects', { id: settingsProject });
  const runnerAgent = await request(first, '/agents', { project: settingsProject, name: 'Runner settings worker', scope: 'write' });
  const bindingInput = { project: settingsProject, base_url: 'https://runner.example', platform_project: 'testing',
    workflow_id: 'verify', runner_id: 'runner-a', enabled: true, request_id: 'initial-runner-binding' };
  const runnerBinding = await loseResponse(first, '/dispatches/bindings', bindingInput, result => result.version === 1);
  const autoInput = { project: settingsProject, binding_id: runnerBinding.id, agent_id: runnerAgent.agent_id,
    enabled: true, request_id: 'initial-runner-policy' };
  const auto = await loseResponse(first, '/dispatches/auto-policy', autoInput, result => result.binding_version === 1);
  const disable = await request(second, '/dispatches/auto-policy', { project: settingsProject, enabled: false });
  const current = await request(second, '/dispatches/bindings', { ...bindingInput, runner_id: 'runner-b', request_id: undefined });
  const runnerTask = await request(second, '/tasks/create', { project: settingsProject, title: 'Waiting for a Runner', request_id: 'runner-settings-queued-task' });
  const snapshot = `/projects/${settingsProject}/snapshot`;
  const cursor = (await request(second, snapshot)).event_cursor;
  assert.deepEqual(await request(second, '/dispatches/bindings', bindingInput), runnerBinding);
  assert.deepEqual(await request(second, '/dispatches/auto-policy', autoInput), auto);
  assert.equal((await request(second, '/dispatches/bindings', { ...bindingInput, runner_id: 'other' }, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(second, '/dispatches/auto-policy', { ...autoInput, enabled: false }, owner, 409)).code, 'CONFLICT');
  await request(second, '/dispatches/auto-policy', autoInput, runnerAgent.token, 403);
  assert.deepEqual(await request(second, `/projects/${settingsProject}/dispatch-auto`), disable);
  assert.deepEqual((await request(second, `/projects/${settingsProject}/tasks/${runnerTask.id}/dispatch`, undefined, runnerAgent.token)).targets, [current]);
  assert.equal((await request(second, snapshot)).event_cursor, cursor);
  console.log('Two ScyllaDB Hubs recovered Runner bindings and policy receipts after REST response loss without changing current settings');
}

async function verifyProjectCreation(writer, peer) {
  const input = {id: 'keyed-project', request_id: 'project-original'};
  const original = await loseResponse(writer, '/projects', input, result => result?.id === input.id);
  assert.deepEqual(await tool(peer, owner, 'create_project', {...input, deps_unblock_on: 'review'}), original);
  assert.equal((await request(peer, '/projects', {...input, deps_unblock_on: 'done'}, owner, 409)).code, 'CONFLICT');
  const events = await request(writer, `/projects/${input.id}/events?after=0`);
  assert.equal(events.items.filter(event => event.kind === 'project_created').length, 1);
  console.log('Two ScyllaDB Hubs replayed project creation after response loss and published one event');
}

async function verifyAgentDeactivation(writer, peer) {
  const project = 'keyed-deactivation';
  await request(writer, '/projects', {id: project});
  const first = await request(writer, '/agents', {project, name: 'Deactivation target'});
  const second = await request(writer, '/agents', {project, name: 'Other Agent'});
  const path = agent => `/agents/${agent.agent_id}?request_id=original-deactivation`;
  const original = await loseResponse(writer, path(first), {}, result => Object.keys(result).length === 0, 'DELETE');
  assert.deepEqual(await tool(peer, owner, 'admin_revoke_agent', {agent_id: first.agent_id, request_id: 'original-deactivation'}), original);
  assert.equal((await request(peer, path(second), undefined, owner, 409, 'DELETE')).code, 'CONFLICT');
  assert.equal((await request(peer, '/whoami', undefined, second.token)).agent_id, second.agent_id);
  const replacement = await request(peer, `/agents/${first.agent_id}/credentials/rotate`, {lifetime_seconds: 3600});
  assert.deepEqual(await request(writer, path(first), undefined, owner, 200, 'DELETE'), original);
  assert.equal((await request(writer, '/whoami', undefined, replacement.token)).agent_id, first.agent_id);
  assert.equal((await request(writer, '/whoami', undefined, first.token, 401)).code, 'UNAUTHORIZED');
  const events = await request(writer, `/projects/${project}/events?after=0`);
  assert.equal(events.items.filter(event => event.kind === 'agent_revoked').length, 1);
  console.log('Two ScyllaDB Hubs recovered Agent deactivation via MCP and kept the replacement credential active');
}

async function verifyChecklistImportReceipts(writer, peer) {
  const project = 'checklist-receipts';
  await request(writer, '/projects', {id: project});
  const entries = Array.from({length: 70}, (_, index) => {
    const title = `Checklist item ${index} ` + 'details '.repeat(470);
    return {key: `1.${index + 1}`, title, fingerprint: createHash('sha256').update(title).digest('hex'), done: false};
  });
  const input = {project, change: 'large-checklist', request_id: 'large-original', entries};
  const result = await loseResponse(writer, '/openspec/import', input, rows => rows.length === entries.length);
  assert.ok(Buffer.byteLength(JSON.stringify(result)) > 256 * 1024);
  const agent = await request(peer, '/agents', {project, name: 'Checklist agent', scope: 'write'});
  const current = await request(peer, '/tasks/claim', {project, task_id: result[0].id, request_id: 'after-import'}, agent.token);
  assert.equal(current.status, 'doing');
  assert.deepEqual(await tool(peer, owner, 'import_openspec_checklist', input), result);
  assert.equal((await request(writer, '/openspec/import', {...input, goal: 'Changed goal'}, owner, 409)).code, 'CONFLICT');
  const events = await request(writer, `/projects/${project}/events?after=0`);
  assert.equal(events.items.filter(event => event.kind === 'plan_imported').length, 1);
  console.log('Two ScyllaDB Hubs replayed a multi-fragment checklist receipt without rewriting live task state');
}

async function verifyPrimaryCredentials(writer, peer) {
  const credentialProject = 'primary-credentials';
  await request(writer, '/projects', { id: credentialProject });
  const agent = await request(writer, '/agents', { project: credentialProject, name: 'Lifecycle Worker', scope: 'write' });
  const path = `/agents/${agent.agent_id}/credentials`;
  const sibling = await request(writer, path, { label: 'Separate Agent token', channel: 'both', lifetime_seconds: 3600 });
  const rotate = { request_id: 'rotate-with-grace', lifetime_seconds: 3600, grace_seconds: 5 };
  const first = await loseResponse(writer, `${path}/rotate`, rotate, result => result?.token_id);
  assert.equal((await request(peer, '/whoami', undefined, agent.token)).agent_id, agent.agent_id);
  const replay = await tool(peer, owner, 'admin_rotate_credential', { agent_id: agent.agent_id, ...rotate });
  assert.ok(replay.token === first.token && replay.token_id === first.token_id, 'Rotation replay changed the primary credential');
  assert.equal((await request(peer, `${path}/rotate`, { ...rotate, grace_seconds: 1 }, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(peer, `${path}/renew`, { lifetime_seconds: 7200 }, sibling.token, 403)).code, 'FORBIDDEN');
  const renewal = { request_id: 'renew-current-primary', lifetime_seconds: 7200 };
  const extended = await tool(peer, owner, 'admin_renew_credential', { agent_id: agent.agent_id, ...renewal });
  assert.equal(extended.token, undefined);
  assert.equal(extended.generation, first.generation);
  assert.ok(Date.parse(extended.expires_at) > Date.parse(first.expires_at));
  assert.deepEqual(await request(writer, `${path}/renew`, renewal), extended);
  const graceUntil = Date.parse(first.previous_expires_at);
  assert.ok(Number.isFinite(graceUntil));
  await new Promise(resolve => setTimeout(resolve, Math.max(0, graceUntil - Date.now()) + 50));
  assert.equal((await request(peer, '/whoami', undefined, agent.token, 401)).code, 'UNAUTHORIZED');
  const second = await request(writer, `${path}/rotate`, { request_id: 'rotate-with-no-grace', lifetime_seconds: 3600 });
  assert.equal((await request(peer, '/whoami', undefined, first.token, 401)).code, 'UNAUTHORIZED');
  assert.equal((await request(peer, `${path}/rotate`, rotate, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(peer, '/whoami', undefined, sibling.token)).agent_id, agent.agent_id);
  const catalog = await request(peer, path);
  assert.equal(catalog.items.find(item => item.token_id === second.token_id).independent, false);
  assert.equal(catalog.items.find(item => item.token_id === sibling.token_id).independent, true);
  const history = await request(peer, `/projects/${credentialProject}/events`);
  assert.equal(history.items.filter(item => item.kind === 'agent_credential_rotated').length, 2);
  assert.equal(history.items.filter(item => item.kind === 'agent_credential_renewed').length, 1);
  console.log('Two ScyllaDB Hubs passed primary rotation replay, actual grace cutoff, secret-free renewal and preservation of independent credentials');

  await request(peer, `/agents/${agent.agent_id}`, undefined, owner, 200, 'DELETE');
  const reactivated = await request(writer, `${path}/rotate`, { ...rotate, request_id: 'rotate-disabled-agent' });
  assert.equal(reactivated.previous_expires_at, undefined);
  assert.equal((await request(peer, '/whoami', undefined, reactivated.token)).agent_id, agent.agent_id);
  const oldBinary = process.env.MANTIS_SCYLLADB_LEGACY_BINARY;
  const legacy = oldBinary ? await serve('audit', oldBinary) : null;
  try {
    for (const retired of [agent.token, first.token, second.token, sibling.token]) {
      assert.equal((await request(peer, '/whoami', undefined, retired, 401)).code, 'UNAUTHORIZED');
      if (legacy) assert.equal((await request(legacy.url, '/whoami', undefined, retired, 401)).code, 'UNAUTHORIZED');
    }
    if (legacy) assert.equal((await request(legacy.url, '/whoami', undefined, reactivated.token)).agent_id, agent.agent_id);
  } finally {
    if (legacy) await stop(legacy.child);
  }
  console.log('Reactivated ScyllaDB Agent rejected all older bearers, including previously issued independent tokens');
}

async function verifyCredentialActivity(writer, peer) {
  const activityProject = 'credential-activity';
  await request(writer, '/projects', { id: activityProject });
  const agent = await request(writer, '/agents', { project: activityProject, name: 'Activity Worker', scope: 'write' });
  const credentials = `/agents/${agent.agent_id}/credentials`;
  const issue = (channel, label) => request(writer, credentials, { channel, label, lifetime_seconds: 3600 });
  const rest = await issue('rest', 'REST presence');
  const stdio = await issue('mcp', 'MCP stdio');
  const metadata = async token => (await request(peer, credentials)).items.find(item => item.token_id === token.token_id);
  await request(peer, '/whoami', undefined, stdio.token, 403);
  assert.equal((await metadata(stdio)).last_used_at, undefined);
  await request(writer, '/whoami', { machine: 'activity-host', model: 'fixture' }, rest.token);
  const first = (await metadata(rest)).last_used_at;
  assert.ok(Number.isFinite(Date.parse(first)), 'REST presence did not record credential activity');
  const status = (await request(peer, `/projects/${activityProject}/agents`)).find(item => item.agent_id === agent.agent_id);
  assert.equal(status.machine, 'activity-host');
  assert.equal(status.last_heartbeat_at, undefined);
  await request(peer, '/whoami', undefined, rest.token);
  assert.equal((await metadata(rest)).last_used_at, first);

  const [entry] = (await request(writer, '/tasks/create-batch', {
    project: activityProject, request_id: 'identity-tool-scene', tasks: [{ ref: 'activity', title: 'Read identity through stdio' }],
  })).tasks;
  await checkStdio(peer, stdio.token, entry.task.id, activityProject, agent.agent_id);
  const stdioAt = (await metadata(stdio)).last_used_at;
  assert.ok(Number.isFinite(Date.parse(stdioAt)), 'MCP stdio did not record credential activity');
  const after = await request(peer, credentials);
  assert.equal(after.items.find(item => !item.independent).last_used_at, undefined);
  await request(writer, `${credentials}/${stdio.token_id}`, undefined, owner, 200, 'DELETE');
  const retired = await metadata(stdio);
  assert.equal(retired.state, 'revoked');
  assert.equal(retired.last_used_at, stdioAt);
  assert.equal((await metadata(rest)).last_used_at, first);
  console.log('Two ScyllaDB Hubs passed exact credential activity, REST presence, MCP stdio, coalescing and retained activity after revocation');
}

async function verifyProjectGrants(writer, peer) {
  const home = 'grant-home';
  const target = 'grant-target';
  const branch = 'feature/secret';
  const credentialBody = { label: 'Cross-project token', channel: 'both', project: target, lifetime_seconds: 3600 };
  await request(writer, '/projects', { id: home });
  await request(writer, '/projects', { id: target });
  const agent = await request(writer, '/agents', { project: home, name: 'Cross-project Worker', scope: 'write' });
  const grants = `/agents/${agent.agent_id}/project-grants`;
  const grantPath = `${grants}/${target}`;
  const credentials = `/agents/${agent.agent_id}/credentials`;
  const targetSnapshot = `/projects/${target}/snapshot`;
  assert.equal((await request(peer, '/capabilities')).agent_project_grants, true);
  assert.equal((await request(peer, '/capabilities', undefined, agent.token)).agent_project_grants, undefined);
  assert.deepEqual((await request(peer, grants)).items.map(item => [item.project, item.primary]), [[home, true]]);
  await request(peer, grants, undefined, agent.token, 403);
  await request(peer, grantPath, { scope: 'read', expected_version: 0 }, agent.token, 403, 'PUT');
  const nonOwnerTools = await mcp(peer, agent.token, 'tools/list');
  assert.ok(nonOwnerTools.tools.every(item => !item.name.startsWith('admin_') || !item.name.includes('project_grant')));
  await request(peer, targetSnapshot, undefined, agent.token, 403);

  const putViaMCP = (expected_version, request_id) => tool(peer, owner, 'admin_put_project_grant', {
    agent_id: agent.agent_id, project: target, scope: 'read', expected_version, request_id,
  });
  const addInput = {scope: 'read', expected_version: 0, request_id: 'add-target-grant'};
  const committed = await loseResponse(writer, grantPath, addInput, result => result.version === 1, 'PUT');
  const added = await putViaMCP(0, addInput.request_id);
  assert.deepEqual(added, committed);
  assert.equal(added.version, 1);
  assert.equal(added.primary, false);
  assert.equal(added.enabled, true);
  const updates = await Promise.all([
    raw(writer, grantPath, { scope: 'write', expected_version: 1 }, owner, 'PUT'),
    raw(peer, grantPath, { scope: 'admin', expected_version: 1 }, owner, 'PUT'),
  ]);
  assert.deepEqual(updates.map(result => result.status).sort(), [200, 409]);
  assert.equal(updates.find(result => result.status === 409).body.code, 'CONFLICT');
  const current = updates.find(result => result.status === 200).body;
  assert.equal(current.version, 2);
  const listed = (await request(writer, grants)).items;
  assert.deepEqual(listed.map(item => [item.project, item.primary]), [[home, true], [target, false]]);
  assert.deepEqual(listed[1], current);
  assert.deepEqual((await tool(peer, owner, 'admin_list_project_grants', { agent_id: agent.agent_id })).items, listed);
  await request(peer, `${grants}/${home}`, { expected_version: listed[0].version }, owner, 409, 'DELETE');
  const scoped = await request(writer, credentials, { ...credentialBody, request_id: 'issue-target' });
  await request(peer, targetSnapshot, undefined, scoped.token);
  await request(peer, targetSnapshot, undefined, agent.token, 403);
  await request(peer, `/projects/${home}/snapshot`, undefined, scoped.token, 403);

  const repo = await request(writer, '/repositories', { project: target, remote: 'https://fixture.invalid/mantis/secondary.git' });
  const ref = { project: target, repository_id: repo.id };
  const repoPath = `/projects/${target}/repositories/${repo.id}`;
  await request(writer, '/repositories/branches/sync', { ...ref, expected_version: 0, default_branch: 'main', branches: [
    { name: 'main', commit: 'a'.repeat(40) }, { name: branch, commit: 'b'.repeat(40) },
  ] });
  const policy = { ...ref, mode: 'restricted', grants: { [agent.agent_id]: [branch] } };
  await request(writer, '/repositories/ref-access', { ...policy, expected_version: 0 });
  const visible = await request(peer, `${repoPath}/branches`, undefined, scoped.token);
  assert.deepEqual(visible.branches.map(item => item.name), [branch]);
  assert.ok(!visible.default_branch);

  const revoked = await tool(peer, owner, 'admin_revoke_project_grant', {
    agent_id: agent.agent_id, project: target, expected_version: 2, request_id: 'revoke-target-grant',
  });
  assert.equal(revoked.version, 3);
  assert.equal(revoked.enabled, false);
  assert.deepEqual(await request(writer, grantPath, {expected_version: 2, request_id: 'revoke-target-grant'}, owner, 200, 'DELETE'), revoked);
  assert.deepEqual(await putViaMCP(0, addInput.request_id), added);
  assert.equal((await request(writer, grantPath, {...addInput, scope: 'admin'}, owner, 409, 'PUT')).code, 'CONFLICT');
  assert.equal((await request(writer, '/whoami', undefined, scoped.token, 401)).code, 'UNAUTHORIZED');
  await request(writer, `/projects/${home}/snapshot`, undefined, agent.token);
  assert.equal((await request(writer, '/repositories/ref-access', { ...policy, expected_version: 1 }, owner, 409)).code, 'VERSION_CONFLICT');
  const cleared = await request(writer, `${repoPath}/ref-access`);
  assert.equal(cleared.version, 2);
  assert.equal(cleared.mode, 'restricted');
  assert.deepEqual(cleared.grants, {});

  const restored = await putViaMCP(3);
  assert.equal(restored.version, 4);
  const fresh = await request(writer, credentials, { ...credentialBody, request_id: 'issue-after-regrant' });
  await request(peer, targetSnapshot, undefined, fresh.token);
  const invisible = await request(peer, `${repoPath}/branches`, undefined, fresh.token);
  assert.deepEqual(invisible.branches, []);
  assert.ok(!invisible.default_branch);
  await request(writer, '/whoami', undefined, scoped.token, 401);
  await request(writer, '/repositories/ref-access', { ...policy, expected_version: 2 });
  const authorized = await request(peer, `${repoPath}/branches`, undefined, fresh.token);
  assert.deepEqual(authorized.branches.map(item => item.name), [branch]);
  const history = await request(peer, `/projects/${target}/events`);
  assert.equal(history.items.filter(item => item.kind === 'agent_project_grant_revoked').length, 1);
  console.log('Two ScyllaDB Hubs passed concurrent project grant updates, scoped revocation and explicit branch reauthorization through REST and MCP');
}

function cli(operation, root, ...options) {
  return JSON.parse(execFileSync(binary, [operation, '-url', root, '-project', project, ...options], {
    env: { ...runtimeEnv, MANTIS_TOKEN: owner }, encoding: 'utf8', timeout: 10000,
  }));
}

async function readStreamEvent(root, after, eventName) {
  const response = await fetch(root + api + `/projects/${project}/events/stream`, { signal: AbortSignal.timeout(8000),
    headers: { authorization: `Bearer ${owner}`, 'last-event-id': String(after) } });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /^text\/event-stream/);
  const stream = Readable.fromWeb(response.body);
  const lines = createInterface({ input: stream });
  try {
    for await (const line of lines) {
      if (!line.startsWith('data: ')) continue;
      const event = JSON.parse(line.slice(6));
      if (event.kind === eventName) return event;
    }
    assert.fail('SSE ended without ' + eventName);
  } finally {
    lines.close();
    stream.destroy();
  }
}

async function checkStdio(root, token, id, projectID = project, agentID) {
  const child = spawn(binary, ['stdio', '-url', root], { env: { ...runtimeEnv, MANTIS_TOKEN: token }, stdio: ['pipe', 'pipe', 'ignore'] });
  children.push(child);
  const lines = createInterface({ input: child.stdout });
  const next = async (id, method, params) => {
    const line = once(lines, 'line', { signal: AbortSignal.timeout(8000) });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
    const reply = JSON.parse((await line)[0]);
    assert.equal(reply.id, id);
    assert.equal(reply.error, undefined, method);
    return reply.result;
  };
  try {
    await next(1, 'initialize', mcpInitialize);
    child.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n');
    if (agentID) {
      const identity = await next(2, 'tools/call', { name: 'whoami', arguments: {} });
      assert.equal(identity.structuredContent.data.agent_id, agentID);
    }
    const out = await next(3, 'tools/call', { name: 'get_task', arguments: { project: projectID, task_id: id } });
    assert.equal(out.structuredContent.data.id, id);
  } finally {
    child.stdin.end();
    lines.close();
    await stop(child);
  }
}

// A draft in one Hub must become one versioned publication in either Hub.
async function verifySegmentedPlan(writer, peer) {
  const project = 'segmented-plan-service';
  const change = 'publish-multiple-files';
  await request(writer, '/projects', {id: project});
  const reader = await request(writer, '/agents', {project, name: 'Plan reader', scope: 'read'});
  const largeDocument = 'Synthetic plan document contents.\n'.repeat(22000);
  const files = {'tasks.md': '# ScyllaDB\r\n- [ ] 1.1 Verify staged publication\r\n',
    'design.md': largeDocument, 'proposal.md': largeDocument, 'specs/fixture/spec.md': largeDocument};
  assert.ok(Object.values(files).reduce((total, file) => total + Buffer.byteLength(file), 0) > 2 * 1024 * 1024);
  const input = {bundle: {project, change, files: {}}, request_id: 'segment-plan',
    file_proofs: Object.fromEntries(Object.entries(files).map(([path, content]) => [path, {
      size: Buffer.byteLength(content), sha256: createHash('sha256').update(content).digest('hex'),
    }]))};
  const stage = await loseResponse(writer, '/openspec/stages', input, value => value?.stage_id);
  assert.deepEqual(await tool(peer, owner, 'start_openspec_stage', input), stage);
  assert.equal((await request(peer, '/openspec/stages', {...input, bundle: {...input.bundle, goal: 'Different'}}, owner, 409)).code, 'CONFLICT');
  await request(peer, '/openspec/stages', input, reader.token, 403);

  const ref = {project, change, stage_id: stage.stage_id};
  const upload = (path, content) => ({...ref, path, content_base64: Buffer.from(content).toString('base64')});
  await request(writer, '/openspec/stages/files', upload('tasks.md', 'changed'), owner, 409);
  await request(writer, '/openspec/stages/files', upload('tasks.md', files['tasks.md']));
  await request(peer, '/openspec/stages/preview', ref, owner, 409);
  for (const name of ['design.md', 'proposal.md', 'specs/fixture/spec.md']) {
    await request(peer, '/openspec/stages/files', upload(name, files[name]));
  }
  const snapshotPath = `/projects/${project}/snapshot`;
  const before = await request(writer, snapshotPath);
  const preview = await tool(peer, owner, 'preview_openspec_stage', ref);
  assert.deepEqual(preview.tasks.map(task => [task.key, task.action]), [['1.1', 'add']]);
  assert.deepEqual(await request(writer, snapshotPath), before);

  const apply = {project, change, import_id: preview.import_id, manifest_sha256: preview.manifest_sha256,
    expected_plan_version: preview.expected_plan_version};
  const [published, replayed] = await Promise.all([
    request(writer, '/openspec/import/apply', apply), tool(peer, owner, 'apply_openspec', apply),
  ]);
  assert.equal(published.plan_version, 1);
  const specName = 'spec-' + createHash('sha256').update('specs/fixture/spec.md').digest('hex') + '.md';
  assert.deepEqual(published.documents.map(document => document.name), ['design.md', 'proposal.md', specName, 'tasks.md']);
  assert.deepEqual(replayed, published);
  assert.equal((await request(peer, '/documents/get', {project, change, name: 'design.md'}, reader.token)).content,
    Buffer.from(files['design.md']).toString('base64'));
  assert.deepEqual(await request(peer, '/openspec/stages', input), stage);
  const latest = await request(peer, '/openspec/stages', {...input, request_id: undefined});
  assert.notEqual(latest.stage_id, stage.stage_id);

  const invalid = {...apply, manifest_sha256: '0'.repeat(64)};
  const conflicts = `/projects/${project}/changes/${change}/import-conflicts`;
  const priorConflicts = (await request(peer, conflicts)).map(item => item.id);
  assert.equal(priorConflicts.length, 1);
  await request(writer, '/openspec/import/apply', invalid, owner, 409);
  assert.deepEqual((await request(peer, conflicts)).map(item => item.id), priorConflicts);
  const draft = await request(peer, '/openspec/import/preview', {project, change, goal: 'Unpublished review candidate',
    files: {'tasks.md': files['tasks.md']}});
  const invalidDraft = {...invalid, import_id: draft.import_id, expected_plan_version: draft.expected_plan_version};
  assert.notEqual(draft.import_id, preview.import_id);
  await request(writer, '/openspec/import/apply', invalidDraft, owner, 409);
  const conflict = (await request(peer, conflicts)).find(item => item.phase === 'apply');
  assert.equal(conflict.source_id, draft.import_id);
  const review = {project, change, id: conflict.id, request_id: 'review-conflict'};
  const original = await loseResponse(writer, '/openspec/import/conflicts/review', review, value => value && Object.keys(value).length === 0);
  assert.deepEqual((await request(peer, conflicts)).map(item => item.id), priorConflicts);
  await request(peer, '/openspec/import/apply', invalidDraft, owner, 409);
  assert.deepEqual(await tool(peer, owner, 'review_openspec_import_conflict', review), original);
  assert.deepEqual((await request(peer, conflicts)).map(item => item.id), [conflict.id, ...priorConflicts]);
  console.log('ScyllaDB segmented draft published once across two Hubs; stage and conflict receipts replayed.');
}

try {
  rejectedStartup('audit', owner, /ScyllaDB.*(CQL 000|migration audit failed)/i);
  const a = await serve('auto');
  const b = await serve('audit');
  await verifySegmentedPlan(a.url, b.url);
  rejectedStartup('audit', randomBytes(32).toString('hex'), /Owner|credential/i);
  const storage = await request(b.url, '/storage/identity');
  assert.equal(storage.engine, 'scylladb');
  assert.equal(storage.schema_version, storage.target_version);
  assert.ok(storage.schema_version >= 4);
  const ledger = JSON.parse(execFileSync(binary, ['db-status', '-driver', 'scylladb'], { env: runtimeEnv, encoding: 'utf8', timeout: 10000 }));
  assert.deepEqual(ledger.history.map(record => record.version), Array.from({ length: storage.schema_version }, (_, i) => i + 1));
  for (const record of ledger.history) {
    assert.match(record.sha256, /^[a-f0-9]{64}$/);
    assert.ok(Number.isFinite(Date.parse(record.recorded_at)));
  }
  await request(a.url, '/projects', { id: project });
  await request(a.url, '/projects', { id: 'other' });
  const linkRequest = { project, remote: 'https://fixture.invalid/mantis/workspace.git', request_id: 'initial-repository-link' };
  const binding = await loseResponse(a.url, '/repositories', linkRequest, result => result?.id);
  assert.deepEqual(await tool(b.url, owner, 'link_repo', { ...linkRequest, remote: 'git@fixture.invalid:mantis/workspace.git' }), binding);
  assert.deepEqual(cli('link-repo', b.url, '-remote', linkRequest.remote, '-repository-request-id', linkRequest.request_id), binding);
  assert.equal((await request(b.url, '/repositories', { ...linkRequest, openspec_root: 'alt' }, owner, 409)).code, 'CONFLICT');
  const task = cli('import', a.url, '-change', change, '-file', manuscript, '-repository', binding.id, '-sequential')[0];
  const workers = await Promise.all(['Alpha', 'Beta'].map(name => request(a.url, '/agents', { project, name, scope: 'write' })));
  await verifyIndependentCredentials(a.url, b.url, workers[0]);
  await verifyPrimaryCredentials(a.url, b.url);
  await verifyCredentialActivity(a.url, b.url);
  await verifyProjectGrants(a.url, b.url);
  await verifyAgentCreation(a.url, b.url);
  await verifyProjectCreation(a.url, b.url);
  await verifyAgentDeactivation(a.url, b.url);
  await verifyChecklistImportReceipts(a.url, b.url);
  await verifyRulePublishing(a.url, b.url, workers[0].token, binding.id, task.id);
  const reviewer = await request(a.url, '/reviewers', { project, name: 'Verifier' });
  const noteBody = Buffer.from('Review the original lease generation').toString('base64');
  const savedDoc = await tool(a.url, workers[0].token, 'put_document', {
    project, change, name: 'lease-notes', media_type: 'text/plain', content: noteBody, request_id: 'publish-lease-notes',
  });
  assert.equal(savedDoc.version, 1);
  const peerDoc = await request(b.url, '/documents/get', { project, change, name: 'lease-notes', version: 1 }, workers[1].token);
  assert.equal(peerDoc.content, noteBody);
  await request(a.url, '/memory', {
    project, scope: 'project', key: 'handoff/verification', body: 'Review both the evidence and approval', request_id: 'save-verification-memory', // gitleaks:allow (test project memory path)
  }, workers[0].token);
  const peerMemory = await tool(b.url, workers[1].token, 'memory_get', { project, scope: 'project', key: 'handoff/verification' }); // gitleaks:allow (test project memory path)
  assert.equal(peerMemory.body, 'Review both the evidence and approval');
  await verifyMemoryCatalog(a.url, b.url, workers);
  await verifyMemoryFileSync(a.url, b.url, workers[0].token);
  await writeFile(join(workspace, 'fixture.go'), 'package fixture\nfunc VerifyTaskTransport() bool { return true }\n');
  git('add', 'fixture.go');
  git('commit', '-qm', 'CodeGraph service fixture');
  const commit = git('rev-parse', 'HEAD');
  const graphRef = { project, repository_id: binding.id };
  await request(a.url, '/repositories/branches/sync', { ...graphRef, expected_version: 0, default_branch: 'main', branches: [{ name: 'main', commit }] });
  assert.equal(cli('index-graph', a.url, '-repository', binding.id, '-dir', workspace).commit, commit);
  const graph = await tool(b.url, reviewer.token, 'query_repo_graph', { ...graphRef, scope: 'default', symbol: 'VerifyTaskTransport', depth: 1 });
  assert.equal(graph.status.snapshot.commit, commit);
  assert.ok(graph.nodes.some(node => node.name === 'VerifyTaskTransport'));
  await verifyKnowledgeRetention(a.url, b.url, graphRef, reviewer.token);
  const before = await request(b.url, `/projects/${project}/snapshot`);
  assert.equal(before.tasks.length, 2);
  assert.equal((await raw(b.url, '/projects/other/snapshot', undefined, workers[0].token)).status, 403);

  const discovery = await request(b.url, '/capabilities');
  assert.ok(discovery.mcp_tools.includes('review_task'));
  assert.ok(discovery.mcp_tools.includes('memory_put') && discovery.mcp_tools.includes('put_document'));
  assert.ok(discovery.mcp_tools.includes('preview_openspec'));
  assert.equal(Boolean(discovery.registration_approval), false);
  const models = (await mcp(a.url, workers[0].token, 'tools/list')).tools.map(item => item.name);
  assert.ok(models.includes('claim_task') && !models.includes('review_task') && !models.includes('preview_openspec'));

  const contenders = [a, b];
  const attempts = await Promise.all(contenders.map((hub, index) => raw(hub.url, '/tasks/claim', {
    project, task_id: task.id, request_id: `claim-${index}`,
  }, workers[index].token)));
  assert.deepEqual(attempts.map(result => result.status).sort(), [200, 409]);
  const winner = attempts.findIndex(result => result.status === 200);
  const first = attempts[winner].body;
  const loser = 1 - winner;
  const active = contenders[winner];
  const standby = contenders[loser];
  const lease = { project, task_id: task.id, claim_token: first.claim_token, lease_generation: first.lease_generation };
  const saved = await tool(standby.url, workers[winner].token, 'save_snapshot', {
    ...lease, request_id: 'before-disconnect', snapshot: { summary: 'Ready for takeover', next_step: 'Verify on the peer' },
  });
  assert.equal(saved.snapshot.summary, 'Ready for takeover');
  const identity = await request(standby.url, '/whoami', { machine: 'fixture-host', model: 'test-agent' }, workers[winner].token);
  assert.equal(identity.active_claims[0].task_id, task.id);
  await stop(active.child);

  execFileSync('go', ['-C', fileURLToPath(new URL('../../mantis/', import.meta.url)), 'test', '-tags=scylladb_integration',
    './cmd/mantis-hub', '-run', '^TestScyllaServiceFixtureExpiresLease$', '-count=1'], {
    env: { ...runtimeEnv, MANTIS_SCYLLADB_FIXTURE_TENANT: tenant, MANTIS_SCYLLADB_FIXTURE_PROJECT: project, MANTIS_SCYLLADB_FIXTURE_TASK: task.id },
    encoding: 'utf8', timeout: 30000,
  });
  const expiry = await readStreamEvent(standby.url, before.event_cursor, 'lease_expired');
  assert.equal(expiry.task_id, task.id);
  const next = await tool(standby.url, workers[loser].token, 'claim_task', { project, task_id: task.id, request_id: 'after-recovery' });
  assert.equal(next.lease_generation, first.lease_generation + 1);
  assert.equal(next.snapshot.summary, 'Ready for takeover');
  assert.equal((await request(standby.url, '/tasks/heartbeat', { ...lease, request_id: 'old-generation' }, workers[winner].token, 409)).code, 'LEASE_LOST');
  const resumed = await mcp(standby.url, workers[loser].token, 'resources/read', { uri: `hub://project/${project}/tasks/${task.id}/resume` });
  assert.equal(JSON.parse(resumed.contents[0].text).checkpoint.snapshot.summary, 'Ready for takeover');
  await checkStdio(standby.url, workers[loser].token, task.id);

  const handed = await tool(standby.url, workers[loser].token, 'handoff', { ...lease, claim_token: next.claim_token,
    lease_generation: next.lease_generation, to_status: 'review', note: 'Verified through the second process', request_id: 'recovery-handoff' });
  const review = { project, task_id: task.id, verdict: 'approve', expected_submission_revision: handed.task.submission_revision,
    review_request_id: 'recovery-review' };
  await request(standby.url, '/tasks/review', review, workers[loser].token, 403);
  await request(standby.url, '/tasks/review', review, reviewer.token);
  assert.equal((await request(standby.url, `/projects/${project}/changes/${change}/pending`)).length, 1);
  const preview = cli('sync', standby.url, '-change', change, '-file', manuscript, '-dry-run');
  assert.equal(preview.changes.length, 1);
  assert.equal(await readFile(manuscript, 'utf8'), original);
  cli('sync', standby.url, '-change', change, '-file', manuscript);
  assert.equal(await readFile(manuscript, 'utf8'), original.replace('- [ ] 1.1', '- [x] 1.1'));
  assert.equal((await request(standby.url, `/projects/${project}/tasks/${task.id}`)).spec_sync_status, 'synced');
  assert.deepEqual(await request(standby.url, `/projects/${project}/changes/${change}/pending`), []);
  const restarted = await serve('audit');
  assert.equal((await request(restarted.url, `/projects/${project}/tasks/${task.id}`)).status, 'done');
  await tool(restarted.url, owner, 'admin_revoke_agent', { agent_id: workers[winner].agent_id });
  assert.equal((await request(standby.url, '/whoami', undefined, workers[winner].token, 401)).code, 'UNAUTHORIZED');
  console.log(`ScyllaDB ${storage.engine_version} CQL ${storage.schema_version}: two Hub processes, REST/MCP/stdio, documents, memory, rule publication, CodeGraph, reaper, review and tasks.md writeback passed`);
} finally {
  await Promise.all(children.map(stop));
}

async function verifyRulePublishing(first, second, agent, repositoryID, taskID) {
  const slug = 'workflow-policy';
  const detail = `/rule-sets/${slug}`;
  const firstFile = { rule_set: slug, logical_path: 'AGENTS.md', body: 'Check the original task evidence.', expected_version: 0 };
  const create = { slug, name: 'Workflow policy', global: true, request_id: 'create-workflow-rule-set' };
  const created = await loseResponse(first, '/rule-sets', create, result => result.slug === slug);
  await request(first, '/rule-sets/files', firstFile, agent, 403, 'PUT');
  await request(first, '/rule-sets/files', firstFile, owner, 200, 'PUT');
  const draft = await request(second, detail + '?draft=true');
  const input = { rule_set: slug, expected_release: 0, expected_draft_digest: draft.draft_digest, request_id: 'release-workflow-policy' };
  const published = await loseResponse(first, '/rule-sets/releases', input, result => result?.release === 1);
  assert.equal(published.release, 1);
  assert.deepEqual(await tool(second, owner, 'create_rule_set', create), created);
  assert.equal((await request(second, '/rule-sets', { ...create, name: 'Changed creation' }, owner, 409)).code, 'CONFLICT');
  await request(second, '/rule-sets/files', { ...firstFile, body: 'Check evidence and contract tests.', expected_version: 1 }, owner, 200, 'PUT');
  assert.deepEqual(await tool(second, owner, 'release_rule_set', input), published);
  assert.equal((await request(second, '/rule-sets/releases', { ...input, notes: 'Different request' }, owner, 409)).code, 'CONFLICT');
  assert.equal((await request(second, detail + '?release=1')).files[0].body, firstFile.body);
  assert.equal((await request(second, detail + '?draft=true')).files[0].version, 2);
  await request(second, detail + '?release=1', undefined, agent, 403);

  const pin = { project, rule_set: slug, pinned_release: 1, priority: 7, expected_binding: { exists: false } };
  const follow = { project, repository_id: repositoryID, rule_set: slug, priority: 9 };
  await request(first, '/rule-sets/bindings', pin, agent, 403, 'PUT');
  const keyedPin = {...pin, request_id: 'original-workflow-pin'};
  const originalPin = await loseResponse(first, '/rule-sets/bindings', keyedPin, result => result.pinned_release === 1, 'PUT');
  assert.deepEqual(await tool(second, owner, 'bind_rule_set', keyedPin), originalPin);
  assert.equal((await request(second, '/rule-sets/bindings', pin, owner, 409, 'PUT')).code, 'VERSION_CONFLICT');
  await request(second, '/rule-sets/bindings', follow, owner, 200, 'PUT');
  await tool(second, owner, 'release_rule_set', { rule_set: slug, expected_release: 1, request_id: 'release-workflow-policy-v2' });
  const projectRule = await request(first, detail + '?project=' + project, undefined, agent);
  assert.equal(projectRule.release, 1);
  assert.equal(projectRule.files[0].body, firstFile.body);
  const selected = await tool(first, agent, 'get_rule_set', { project, repository_id: repositoryID, rule_set: slug });
  assert.equal(selected.release, 2);
  assert.equal(selected.files[0].body, 'Check evidence and contract tests.');
  const ruleQuery = { project, task_id: taskID, target: 'cursor' };
  const rendering = await tool(first, agent, 'get_rules', ruleQuery);
  assert.equal(rendering.filename, '.cursor/rules/mantis.mdc');
  assert.match(rendering.content, /Check evidence and contract tests\./);
  assert.equal((await request(second, '/rules/resolve', ruleQuery, agent)).rules_digest, rendering.rules_digest);
  await request(second, '/rules/resolve', { ...ruleQuery, repository_id: 'wrong-repo' }, agent, 400);
  await request(second, '/rules/resolve', { ...ruleQuery, project: 'other' }, agent, 403);
  const removeFollow = {...follow, request_id: 'original-workflow-unbind'};
  const removed = await loseResponse(second, '/rule-sets/bindings', removeFollow, result => Object.keys(result).length === 0, 'DELETE');
  assert.deepEqual(await tool(first, owner, 'unbind_rule_set', removeFollow), removed);
  const restored = await tool(first, agent, 'get_rule_set', { project, repository_id: repositoryID, rule_set: slug });
  assert.equal(restored.release, 1);
  await request(second, '/rule-sets/bindings', {...follow, priority: 13}, owner, 200, 'PUT');
  assert.deepEqual(await tool(first, owner, 'unbind_rule_set', removeFollow), removed);
  const afterReplay = await request(first, `/projects/${project}/rule-management?repository_id=${repositoryID}`);
  assert.equal(afterReplay.bindings.find(item => item.rule_set === slug)?.priority, 13);
  await tool(second, owner, 'unbind_rule_set', {...follow, priority: 13});

  const variables = { project, name: 'Workflow Desk', variables: { suite: 'contract' }, expected_revision: 0 };
  await request(first, '/rule-variables', variables, agent, 403, 'PUT');
  const keyedVars = {...variables, request_id: 'original-workflow-variables'};
  const originalVars = await loseResponse(first, '/rule-variables', keyedVars, result => result.revision === 1, 'PUT');
  assert.deepEqual(await tool(second, owner, 'set_project_rule_variables', keyedVars), originalVars);
  assert.equal((await request(second, '/rule-variables', variables, owner, 409, 'PUT')).code, 'VERSION_CONFLICT');
  const override = { project, logical_path: 'checklist.md', target: 'all', merge_mode: 'replace',
    body: 'Run the {{ suite }} suite in {{ project.name }}.', expected_version: 0 };
  await request(first, '/rule-overrides', override, agent, 403, 'PUT');
  await request(first, '/rule-overrides', override, owner, 200, 'PUT');
  const staticRules = await tool(second, agent, 'get_rules', { project, target: 'codex' });
  assert.match(staticRules.content, /Run the contract suite in Workflow Desk\./);
  await tool(second, owner, 'put_project_rule_override',
    { ...override, repository_id: repositoryID, merge_mode: 'remove', body: '' });
  const repoRules = await request(first, '/rules/resolve', { project, repository_id: repositoryID, target: 'codex' }, agent);
  assert.doesNotMatch(repoRules.content, /Run the contract suite/);
  console.log('Two ScyllaDB Hubs recovered project rule variables, binding and removal via MCP after REST response loss');

  const editor = await request(first, '/agents', { project, name: 'Rule override editor', scope: 'write' });
  const permission = { project, agent_id: editor.agent_id, resource: 'project_rules', resource_id: project,
    action: 'edit_override', channel: 'rest', enabled: true, expected_version: 0, request_id: 'override-rest-grant' };
  const originalGrant = await loseResponse(first, '/rule-grants', permission, result => result.version === 1, 'PUT');
  assert.deepEqual(await tool(second, owner, 'admin_put_rule_grant', permission), originalGrant);
  await tool(first, owner, 'admin_put_rule_grant', { ...permission, channel: 'mcp', request_id: 'override-mcp-grant' });
  const delegated = { project, repository_id: repositoryID, logical_path: 'receipt-verification.md',
    body: 'Original delegated rule.', expected_version: 0, request_id: 'original-delegated-override' };
  const originalOverride = await loseResponse(first, '/rule-overrides', delegated, result => result.version === 1, 'PUT', editor.token);
  assert.deepEqual(await tool(second, editor.token, 'put_project_rule_override', delegated), originalOverride);
  const currentOverride = { ...delegated, body: 'Current Owner rule.', expected_version: 1, request_id: delegated.request_id };
  assert.equal((await tool(second, owner, 'put_project_rule_override', currentOverride)).version, 2);
  assert.deepEqual(await tool(first, editor.token, 'put_project_rule_override', delegated), originalOverride);
  assert.equal((await request(second, '/rule-overrides', currentOverride, editor.token, 409, 'PUT')).code, 'CONFLICT');
  const revoke = { ...permission, enabled: false, expected_version: 1, request_id: 'revoke-override-rest-grant' };
  await tool(first, owner, 'admin_put_rule_grant', revoke);
  assert.deepEqual(await tool(second, owner, 'admin_put_rule_grant', permission), originalGrant);
  assert.equal((await request(second, '/rule-overrides', delegated, editor.token, 403, 'PUT')).code, 'FORBIDDEN');
  assert.deepEqual(await tool(second, editor.token, 'put_project_rule_override', delegated), originalOverride);
  const rotated = await request(first, '/agents/' + editor.agent_id + '/credentials/rotate', { lifetime_seconds: 3600 });
  const deniedReplay = await mcp(second, rotated.token, 'tools/call', { name: 'put_project_rule_override', arguments: delegated });
  assert.equal(deniedReplay.isError, true);
  assert.match(deniedReplay.content[0].text, /CONFLICT/);
  const current = await tool(second, rotated.token, 'get_project_rule_override', {
    project, repository_id: repositoryID, logical_path: delegated.logical_path,
  });
  assert.equal(current.body, currentOverride.body);
  console.log('Two ScyllaDB Hubs recovered rule grants and delegated overrides and rejected revoked channels and replacement credentials');

  const identity = await tool(first, agent, 'whoami', {});
  const grant = { project, agent_id: identity.agent_id, resource: 'rule_set', resource_id: slug,
    action: 'edit_draft', channel: 'mcp', enabled: true, expected_version: 0 };
  assert.equal((await tool(first, owner, 'admin_put_rule_grant', grant)).version, 1);
  const edit = { ...firstFile, body: 'Agent updates the draft without publishing.', expected_version: 2, request_id: 'edit-workflow-draft' };
  await request(second, '/rule-sets/files', edit, agent, 403, 'PUT');
  await request(first, '/rule-grants', { ...grant, channel: 'rest' }, owner, 200, 'PUT');
  const edited = await loseResponse(first, '/rule-sets/files', edit, result => result.version === 3, 'PUT', agent);
  assert.deepEqual(await tool(second, agent, 'put_rule_file', edit), edited);
  assert.equal(edited.author, identity.agent_id);
  const state = await tool(first, agent, 'get_rule_set', { rule_set: slug, draft: true });
  assert.equal(state.files[0].version, 3);
  assert.equal((await request(second, '/rule-sets/files', { ...edit, body: 'Changed retry.' }, agent, 409, 'PUT')).code, 'CONFLICT');
  await request(first, '/rule-grants', { ...grant, enabled: false, expected_version: 1 }, owner, 200, 'PUT');
  const denied = await mcp(second, agent, 'tools/call', { name: 'put_rule_file', arguments: edit });
  assert.equal(denied.isError, true);
  assert.match(denied.content[0].text, /FORBIDDEN/);
  assert.deepEqual(await request(second, '/rule-sets/files', edit, agent, 200, 'PUT'), edited);
  await request(first, '/rule-grants', { ...grant, channel: 'rest', enabled: false, expected_version: 1 }, owner, 200, 'PUT');
  console.log('Two ScyllaDB Hubs recovered catalog creation and delegated drafts after REST response loss and fenced revoked MCP access');
  const legacyInput = { slug: 'classic-policy', body: 'Keep {{ example }} literal.', request_id: 'legacy-publication-original' };
  await request(first, '/rules', legacyInput, agent, 403);
  const initial = await loseResponse(first, '/rules', legacyInput, result => result.version === 1);
  assert.equal(initial.version, 1);
  assert.equal((await tool(second, owner, 'publish_rule', { slug: legacyInput.slug, body: 'Newer legacy rule.' })).version, 2);
  assert.deepEqual(await tool(second, owner, 'publish_rule', legacyInput), initial);
  assert.equal((await request(second, '/rules', { ...legacyInput, body: 'Changed input' }, owner, 409)).code, 'CONFLICT');
  const legacyPin = { project, slug: legacyInput.slug, version: initial.version, request_id: 'legacy-binding-original' };
  const originalPinReceipt = await loseResponse(first, '/rules/bind', legacyPin, result => result.version === 1);
  assert.deepEqual(await tool(second, owner, 'bind_rule', legacyPin), originalPinReceipt);
  const pinnedLegacy = await request(first, '/rules/resolve', { project }, agent);
  assert.equal(pinnedLegacy.rules[0].version, 1);
  assert.ok(pinnedLegacy.content.includes(legacyInput.body));
  const hinted = await request(second, '/whoami', undefined, agent);
  assert.deepEqual(hinted.rule_versions, [{ slug: legacyInput.slug, version: 1 }]);
  const syncScope = { project, machine: 'scylla-workspace', workspace_id: 'b'.repeat(64),
    target: 'claude', claude_mode: 'import' };
  const ruleFiles = await request(first, '/rules/resolve', { project, target: syncScope.target,
    claude_mode: syncScope.claude_mode, format: 'files' }, agent);
  const workspaceStatus = await tool(second, agent, 'get_rule_sync_status', syncScope);
  assert.equal(workspaceStatus.state, 'unreported');
  assert.equal(workspaceStatus.current_digest, ruleFiles.rules_digest);
  assert.ok(ruleFiles.files.length >= 2);
  const sync = { ...syncScope, expected_revision: 0, request_id: 'confirmed-workspace',
    manifest_digest: workspaceStatus.current_digest };
  const initialSync = await tool(first, agent, 'report_rule_sync', sync);
  assert.equal(initialSync.revision, 1);
  assert.deepEqual(await request(second, '/rules/workspaces/sync', sync, agent), initialSync);
  await request(first, '/rules/bind', { project, slug: legacyInput.slug });
  assert.deepEqual(await tool(second, owner, 'bind_rule', legacyPin), originalPinReceipt);
  assert.equal((await request(second, '/rules/bind', { ...legacyPin, version: 2 }, owner, 409)).code, 'CONFLICT');
  const followingLegacy = await tool(second, agent, 'get_rules', { project });
  assert.equal(followingLegacy.rules[0].version, 2);
  console.log('Two ScyllaDB Hubs recovered legacy publications and pins after REST response loss without replacing the current binding');
  await verifyRunnerSettingReceipts(first, second);
  await verifyGraphBuildReceipts(first, second);
  const [stale] = await request(second, '/projects/' + project + '/rule-sync-statuses');
  assert.deepEqual(stale, { receipt: initialSync, state: 'out_of_date' });
  const next = { ...sync, expected_revision: 1, request_id: 'reconfirmed-workspace' };
  assert.equal((await request(second, '/rules/workspaces/sync', next, agent, 409)).code, 'VERSION_CONFLICT');
  const newStatus = await request(second, '/rules/workspaces/status', syncScope, agent);
  next.manifest_digest = newStatus.current_digest;
  const updated = await request(second, '/rules/workspaces/sync', next, agent);
  assert.equal(updated.revision, 2);
  assert.deepEqual(await tool(first, agent, 'report_rule_sync', sync), initialSync);
  assert.deepEqual(await tool(first, agent, 'list_rule_sync_receipts', { project }), [updated]);
  const install = root => JSON.parse(execFileSync(binary, ['rules-sync', '-url', root, '-project', project,
    '-target', 'claude', '-claude-mode', 'import', '-dir', workspace, '-machine', 'scylla-cli-workspace'], {
    env: { ...runtimeEnv, MANTIS_TOKEN: agent }, encoding: 'utf8', timeout: 15000,
  }));
  const installed = install(first);
  assert.equal(installed.changed, true);
  assert.equal(installed.hub_status.state, 'current');
  assert.equal(installed.hub_status.receipt.manifest_digest, updated.manifest_digest);
  const latestFiles = await request(second, '/rules/resolve', { project, target: syncScope.target,
    claude_mode: syncScope.claude_mode, format: 'files' }, agent);
  for (const file of latestFiles.files) {
    const local = await readFile(join(workspace, file.filename), 'utf8');
    assert.ok(local.includes(file.content), file.filename);
  }
  const unchanged = install(second);
  assert.equal(Boolean(unchanged.changed), false);
  assert.deepEqual(unchanged.hub_status.receipt, installed.hub_status.receipt);

}

async function verifyMemoryCatalog(first, second, workers) {
  const checklist = 'handoff/checklist';
  await request(first, '/memory', {
    project, scope: 'project', key: checklist, body: 'Follow the verification checklist', request_id: 'save-checklist-memory',
  }, workers[0].token);
  await tool(first, workers[0].token, 'memory_put', {
    project, scope: 'agent', key: 'handoff/private', body: 'Private verification checklist', request_id: 'save-private-memory', // gitleaks:allow (test Agent memory path)
  });

  const query = { project, scope: 'project', key_prefix: 'handoff/', limit: 1 };
  const page = await tool(first, workers[1].token, 'memory_list', query);
  assert.equal(page.items.length, 1);
  assert.ok(page.next_cursor);
  const next = await request(second, '/memory/list', { ...query, cursor: page.next_cursor }, workers[1].token);
  assert.deepEqual([page.items[0].key, next.items[0].key].sort(), [checklist, 'handoff/verification']);
  await request(second, '/memory/list', { ...query, cursor: page.next_cursor }, workers[0].token, 400);

  const search = { project, text: 'VERIFICATION CHECKLIST' };
  assert.deepEqual((await tool(second, workers[1].token, 'memory_search', search)).map(item => item.key), [checklist]);
  assert.deepEqual((await request(second, '/memory/search', search, workers[0].token)).map(item => item.key).sort(),
    [checklist, 'handoff/private']);
  const exported = await request(second, '/memory/export', { project, format: 'jsonl' }, workers[1].token);
  assert.equal(exported.count, 2);
  assert.deepEqual(exported.content.trim().split('\n').map(line => JSON.parse(line).key).sort(), [checklist, 'handoff/verification']);
  const markdownQuery = { project, format: 'markdown', limit: 1 };
  const markdown = await tool(second, workers[1].token, 'memory_export', markdownQuery);
  assert.equal(markdown.count, 1);
  assert.ok(markdown.next_cursor);
  const rest = await request(first, '/memory/export', { ...markdownQuery, cursor: markdown.next_cursor }, workers[1].token);
  assert.equal(rest.count, 1);
  assert.deepEqual([markdown.content.split('\n')[0], rest.content.split('\n')[0]].sort(),
    ['## handoff/checklist', '## handoff/verification']);
  const report = await tool(first, owner, 'rebuild_memory_search', { project });
  assert.equal(report.indexed, 2);
  await request(first, '/memory/delete', {
    project, scope: 'project', key: checklist, expected_version: 1, request_id: 'delete-checklist',
  }, workers[0].token);
  assert.deepEqual(await tool(second, workers[1].token, 'memory_search', search), []);
}

async function verifyMemoryFileSync(first, second, worker) {
  const file = { project, machine: 'team', logical_path: 'AGENTS.md' };
  const sync = (root, content, version, id) => request(root, '/memory/files/sync', {
    ...file, content, expected_version: version, request_id: id,
  });
  assert.deepEqual(await tool(second, owner, 'memory_file_head', file), { version: 0 });
  await request(second, '/memory/files/head', file, worker, 403);
  await request(second, '/memory/files/head', { ...file, logical_path: '../AGENTS.md' }, owner, 400);
  assert.equal((await request(first, '/memory/files', { ...file, content: 'Shared baseline', expected_version: 0 })).version, 1);

  const drafts = ['Workspace Alpha', 'Workspace Beta'];
  const writes = await Promise.all([sync(first, drafts[0], 1, 'file-alpha'), sync(second, drafts[1], 1, 'file-beta')]);
  assert.deepEqual(writes.map(write => write.state).sort(), ['applied', 'conflict']);
  const lost = writes.findIndex(write => write.state === 'conflict');
  const conflict = { project, conflict_id: writes[lost].conflict_id };
  const pending = await request(second, '/memory/files/conflicts/list', { project, machine: file.machine });
  assert.deepEqual(pending.items.map(item => item.conflict_id), [conflict.conflict_id]);
  assert.deepEqual((await request(first, '/memory/files/conflicts/list', { project, machine: 'other' })).items, []);
  assert.deepEqual((await request(first, '/memory/files/conflicts/list', { project, after_id: conflict.conflict_id })).items, []);
  await request(first, '/memory/files/conflicts/get', conflict, worker, 403);
  const detail = await tool(first, owner, 'memory_file_conflict', conflict);
  assert.deepEqual([detail.base.body, detail.observed.body, detail.current.body, detail.incoming],
    ['Shared baseline', drafts[1 - lost], drafts[1 - lost], drafts[lost]]);
  assert.equal((await sync(second, drafts[lost], 1, 'duplicate-file-candidate')).conflict_id, conflict.conflict_id);

  assert.equal((await sync(first, 'Workspace edit after inspection', 2, 'file-third-edit')).head.version, 3);
  const decision = { ...conflict, expected_version: 2, resolution: 'merged', content: 'Reviewed merge', request_id: 'file-decision' };
  await request(first, '/memory/files/conflicts/resolve', decision, owner, 409);
  const updatedDecision = { ...decision, expected_version: 3 };
  const resolved = await tool(second, owner, 'memory_file_conflict_resolve', updatedDecision);
  assert.equal(resolved.head.version, 4);
  assert.deepEqual(await request(first, '/memory/files/conflicts/resolve', updatedDecision), resolved);
  assert.equal((await request(first, '/memory/files/conflicts/get', conflict)).resolved_version, 4);
  assert.deepEqual((await request(second, '/memory/files/conflicts/list', { project })).items, []);
  assert.deepEqual(await sync(first, drafts[lost], 1, lost === 0 ? 'file-alpha' : 'file-beta'), writes[lost]);
  await request(first, '/memory/files/sync', { ...file, expected_version: 1, content: 'Changed replay', request_id: 'file-alpha' }, owner, 409);
  assert.equal((await tool(first, owner, 'memory_file_get', { ...file, version: 1 })).body, 'Shared baseline');

  const workspace = join(work, 'restored-file-workspace');
  await mkdir(workspace, { recursive: true });
  cli('memory-sync', second, '-machine', file.machine, '-dir', workspace, '-state-dir', join(work, 'file-sync-state'));
  assert.equal(await readFile(join(workspace, file.logical_path), 'utf8'), 'Reviewed merge');

  await request(first, '/memory/delete', { project, scope: 'file', key: 'team/AGENTS.md', expected_version: 4, request_id: 'remove-file' });
  assert.deepEqual(await request(second, '/memory/files/head', file), { version: 4, deleted: true });
  const recovery = await sync(second, 'Reviewed recovery', 4, 'file-recovery-candidate');
  assert.equal(recovery.state, 'conflict');
  const reviewRecovery = { project, conflict_id: recovery.conflict_id, expected_version: 4, resolution: 'incoming', request_id: 'restore-file' };
  await request(first, '/memory/files/conflicts/resolve', reviewRecovery, owner, 409);
  assert.equal((await request(first, '/memory/files/conflicts/resolve', { ...reviewRecovery, expected_deleted: true })).head.version, 5);
  await request(second, '/memory/files/get', { ...file, version: 4 }, owner, 404);
  assert.equal((await request(second, '/memory/files/get', file)).body, 'Reviewed recovery');
  const pin = { ...file, version: 5, pinned: true };
  await request(first, '/memory/files/pin', pin, worker, 403);
  assert.deepEqual(await tool(first, owner, 'memory_file_pin', pin), pin);
  assert.deepEqual(await request(second, '/memory/files/pin', { ...pin, pinned: false }), { ...pin, pinned: false });
  await request(second, '/memory/files/pin', { ...pin, version: 4 }, owner, 404);
  const retention = { project, file_keep_versions: 1, file_max_age_hours: 1 };
  await request(second, '/memory/files/retention', retention, worker, 403);
  assert.deepEqual(await tool(second, owner, 'prune_memory_files', retention), { project, applied: false, file_versions: 0 });
  assert.deepEqual(await request(first, '/memory/files/retention', { ...retention, apply: true }), { project, applied: true, file_versions: 0 });
  const listed = await mcp(second, worker, 'tools/list');
  assert.ok(!listed.tools.some(entry => entry.name.startsWith('memory_file_') || entry.name === 'prune_memory_files'));
  console.log('ScyllaDB workspace file backup, concurrent conflict, Owner review, CLI restore, tombstone recovery and retention authorization passed');
}

async function verifyKnowledgeRetention(first, second, graphRef, observer) {
  const root = join(work, 'graphs');
  const dirs = (await readdir(root, { withFileTypes: true }))
    .filter(entry => entry.isDirectory() && entry.name.startsWith('repo_'));
  assert.equal(dirs.length, 1);
  const directory = join(root, dirs[0].name);
  const orphan = join(directory, '.stage-knowledgefixture');
  const age = new Date(Date.now() - 48 * 60 * 60 * 1000);
  await writeFile(orphan, 'Interrupted test staging write', { mode: 0o600 });
  await utimes(orphan, age, age);
  const policy = { project, file_keep_versions: 1, file_max_age_hours: 1, blob_min_age_hours: 1, limit: 1 };
  await request(first, '/knowledge/retention', policy, observer, 403);
  assert.deepEqual(await tool(second, owner, 'prune_project_knowledge', policy),
    { project, applied: false, file_versions: 0, graph_objects: 1 });
  assert.ok((await stat(orphan)).isFile());
  const command = { ...policy, apply: true, request_id: 'scylla-knowledge-retention' };
  const report = await request(first, '/knowledge/retention', command);
  assert.deepEqual(report, { project, applied: true, file_versions: 0, graph_objects: 1 });
  await assert.rejects(stat(orphan), { code: 'ENOENT' });
  assert.deepEqual(await tool(second, owner, 'prune_project_knowledge', command), report);
  await request(second, '/knowledge/retention', { ...command, limit: 2 }, owner, 409);
  assert.deepEqual(cli('prune-knowledge', second, '-file-keep-versions', '1', '-blob-min-age-hours', '1'),
    { project, applied: false, file_versions: 0, graph_objects: 0 });
  const protectedGraph = await tool(second, observer, 'query_repo_graph', { ...graphRef, scope: 'default', symbol: 'VerifyTaskTransport', depth: 1 });
  assert.ok(protectedGraph.nodes.some(node => node.name === 'VerifyTaskTransport'));
  console.log('ScyllaDB project knowledge retention preserved live graph references and replayed the original receipt');
}
