// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { createServer } from 'node:http';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { fileURLToPath } from 'node:url';
import { verifyCodeGraphCLI, verifyRepositoryGraphs } from './postgres-graph.mjs';
import { verifyPostgresRegistration } from './postgres-registration.mjs';
import { verifyPostgresCredentials } from './postgres-credentials.mjs';
import { verifyTenantIsolation } from './postgres-isolation.mjs';

const [binary] = process.argv.slice(2);
const dsn = process.env.MANTIS_POSTGRES_DSN;
const legacyBinary = process.env.MANTIS_POSTGRES_LEGACY_BINARY;
const fixtureAdminDSN = process.env.MANTIS_POSTGRES_FIXTURE_ADMIN_DSN || dsn;
const backupDSN = process.env.MANTIS_POSTGRES_BACKUP_TEST_DSN || dsn;
const runtimeRestoreDSN = process.env.MANTIS_POSTGRES_RESTORE_RUNTIME_TEST_DSN;
assert.ok(binary && dsn && new URL(dsn).pathname.startsWith('/mantis_test_'), 'Supply a Hub binary and an isolated mantis_test_* DB');
const children = [];
const owner = randomBytes(32).toString('hex');
const tenant = 'runtime-' + randomBytes(6).toString('hex');
const branchFixtureRemote = 'https://fixture.invalid/example/branches.git';
const runtimeEnv = { ...process.env };
for (const key of ['MANTIS_POSTGRES_FIXTURE_ADMIN_DSN', 'MANTIS_POSTGRES_BACKUP_TEST_DSN', 'MANTIS_POSTGRES_RESTORE_TEST_DSN']) {
  delete runtimeEnv[key];
}

async function start(instance, tenantID = tenant, ownerToken = owner, executable = binary, keyFile = process.env.MANTIS_CONTENT_KEY_FILE, webDir, databaseEnv = {}, extraArgs = []) {
  const args = ['serve', '-driver', 'postgres', '-listen', '127.0.0.1:0', '-print-address'];
  if (webDir) args.push('-web-dir', webDir);
  args.push(...extraArgs);
  const child = spawn(executable, args, {
    env: { ...runtimeEnv, MANTIS_INSTANCE_ID: instance, MANTIS_OWNER_TOKEN: ownerToken, MANTIS_TENANT_ID: tenantID, MANTIS_CONTENT_KEY_FILE: keyFile, ...databaseEnv },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  children.push(child);
  let diagnostics = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { diagnostics = (diagnostics + chunk).slice(-3500); });
  const lines = createInterface({ input: child.stdout });
  const signal = AbortSignal.timeout(15_000);
  const results = await Promise.race([once(lines, 'line', { signal }), once(child, 'exit', { signal })]);
  assert.match(String(results[0]), /^127\.0\.0\.1:\d+$/, `Hub did not listen: ${diagnostics.trim()}`);
  return 'http://' + results[0];
}

function sendRequest(root, path, body, token, method) {
  return fetch(root + '/api/hub/v1' + path, {
    method: method ?? (body === undefined ? 'GET' : 'POST'),
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(8000),
  });
}

async function request(root, path, body, token = owner, status = 200, method) {
  const response = await sendRequest(root, path, body, token, method);
  assert.equal(response.status, status, path);
  return await response.json();
}

async function mcpCall(root, token, method, params = {}) {
  const response = await fetch(root + '/mcp', {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, accept: 'application/json, text/event-stream',
      'content-type': 'application/json', 'mcp-protocol-version': '2025-06-18' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
    signal: AbortSignal.timeout(8000),
  });
  assert.equal(response.status, 200, method);
  return await response.json();
}

const mcpInitialize = {
  protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'postgres-runtime-test', version: '1' },
};

async function mcpResult(root, token, method, params) {
  const reply = await mcpCall(root, token, method, params);
  assert.equal(reply.error, undefined, method + ': ' + reply.error?.message);
  return reply.result;
}

async function tool(root, token, name, args) {
  await mcpResult(root, token, 'initialize', mcpInitialize);
  const result = await mcpResult(root, token, 'tools/call', { name, arguments: args });
  assert.equal(Boolean(result.isError), false, name);
  return result.structuredContent.data;
}

async function withStdio(root, token, verify) {
  const child = spawn(binary, ['stdio', '-url', root], {
    env: { ...process.env, MANTIS_TOKEN: token },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  const output = createInterface({ input: child.stdout });
  child.stdin.on('error', () => {});
  const exited = once(child, 'exit');
  let id = 0;
  async function call(method, params = {}) {
    const line = once(output, 'line', { signal: AbortSignal.timeout(5000) });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: ++id, method, params }) + '\n');
    const [raw] = await line;
    const reply = JSON.parse(raw);
    assert.equal(reply.id, id);
    assert.equal(reply.error, undefined, method + ': ' + reply.error?.message);
    return reply.result;
  }
  try {
    const init = await call('initialize', mcpInitialize);
    assert.ok(init.capabilities.prompts && init.capabilities.resources);
    child.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n');
    await verify(call);
  } finally {
    child.stdin.end();
    output.close();
    const timer = setTimeout(() => child.kill(), 2000);
    await exited.finally(() => clearTimeout(timer));
  }
}

async function* streamEvents(response) {
  const source = Readable.fromWeb(response.body);
  const lines = createInterface({ input: source, crlfDelay: Infinity });
  let cursor;
  try {
    for await (const line of lines) {
      if (line.startsWith('id: ')) cursor = Number(line.slice(4));
      if (!line.startsWith('data: ')) continue;
      const event = JSON.parse(line.slice(6));
      assert.equal(event.cursor, cursor, 'SSE id must match the event cursor');
      yield event;
    }
  } finally {
    lines.close();
    source.destroy();
  }
}

async function connectEvents(root, project, token, cursor) {
  const response = await fetch(`${root}/api/hub/v1/projects/${project}/events/stream?after=0`, {
    headers: { authorization: `Bearer ${token}`, 'Last-Event-ID': String(cursor) },
    signal: AbortSignal.timeout(8000),
  });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /^text\/event-stream/);
  return streamEvents(response);
}

function fixtureSQL(input) {
  const target = new URL(fixtureAdminDSN);
  assert.equal(target.hostname, '127.0.0.1');
  assert.equal(target.pathname, '/mantis_test_runtime');
  assert.equal(target.password, '');
  target.searchParams.delete('pool_max_conns');
  return execFileSync('psql', ['-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '--dbname', target.href], { input, encoding: 'utf8' }).trim();
}

function applyRestoreRolePolicy(restoreDSN) {
  const url = new URL(restoreDSN);
  url.searchParams.delete('pool_max_conns');
  execFileSync('psql', ['-X', '-q', '-v', 'ON_ERROR_STOP=1', '--dbname', url.href,
    '-v', 'runtime_role=' + new URL(runtimeRestoreDSN).username,
    '-v', 'backup_role=' + new URL(backupDSN).username,
    '-f', fileURLToPath(new URL('../../mantis/deploy/postgres/roles.sql', import.meta.url))], { stdio: 'pipe' });
}

async function verifyTaskEdits(a, b) {
  const project = 'task-edits';
  const digest = input => createHash('sha256').update(input).digest('hex');
  await request(a, '/projects', { id: project });
  const first = await request(a, '/tasks/create', { project, title: 'First', request_id: 'first-task' });
  const second = await request(a, '/tasks/create', { project, title: 'Second', request_id: 'second-task' });
  const worker = await request(a, '/agents', { project, name: 'Edit worker', scope: 'write' });
  const reader = await request(a, '/agents', { project, name: 'Edit reader', scope: 'read' });
  const edit = (task, request_id) => ({ project, task_id: task.id, expected_version: task.version, request_id });
  const update = { ...edit(first, 'rename-first'), title: 'Renamed', labels: ['z', 'a', 'a'] };
  const updated = await request(a, '/tasks/update', update, worker.token);
  assert.equal(updated.title, 'Renamed');
  assert.deepEqual(updated.labels, ['a', 'z']);
  assert.equal(updated.version, first.version + 1);
  assert.equal((await request(b, '/tasks/update', { ...edit(first, 'stale-first'), title: 'Stale' }, worker.token, 409)).code, 'VERSION_CONFLICT');
  await request(b, '/tasks/update', { ...edit(updated, 'reader'), title: 'Denied' }, reader.token, 403);
  await request(b, '/tasks/update', { ...edit(updated, 'blocked'), status: 'blocked' }, worker.token, 403);
  const noOp = await request(b, '/tasks/update', { ...edit(updated, 'same-labels'), labels: ['z', 'a'] }, worker.token);
  assert.deepEqual(noOp, updated);

  const attempts = ['compete-a', 'compete-b'].map((id, i) => sendRequest(i ? b : a, '/tasks/update', {
    ...edit(updated, id), description: id,
  }, worker.token));
  const competing = await Promise.all(attempts);
  assert.deepEqual(competing.map(result => result.status).sort(), [200, 409]);
  const rejected = competing.find(result => result.status === 409);
  assert.equal((await rejected.json()).code, 'VERSION_CONFLICT');
  const current = await tool(b, worker.token, 'get_task', { project, task_id: first.id });
  assert.equal(current.version, updated.version + 1);
  assert.deepEqual(await tool(b, worker.token, 'update_task', update), updated);
  assert.equal((await request(b, '/tasks/update', { ...update, title: 'Different' }, worker.token, 409)).code, 'CONFLICT');

  const taskWithEdge = await tool(a, worker.token, 'add_dependency', { ...edit(current, 'add-edge'), prerequisite_id: second.id });
  assert.equal(taskWithEdge.dependencies[0].id, second.id);
  assert.equal(taskWithEdge.version, current.version + 1);
  assert.equal((await request(b, '/tasks/dependencies/add', { ...edit(second, 'cycle'), prerequisite_id: first.id }, worker.token, 409)).code, 'DEPENDENCY_CYCLE');
  await request(b, '/tasks/dependencies/add', { ...edit(second, 'foreign'), prerequisite_id: 'unknown' }, worker.token, 404);
  assert.equal((await request(b, '/tasks/claim', { project, task_id: first.id, request_id: 'denied-by-edge' }, worker.token, 409)).code, 'DEPS_UNMET');
  const withoutEdge = await request(b, '/tasks/dependencies/remove', { ...edit(taskWithEdge, 'remove-edge'), prerequisite_id: second.id }, worker.token);
  assert.equal(withoutEdge.version, taskWithEdge.version + 1);
  assert.equal(withoutEdge.dependencies?.length ?? 0, 0);
  const claimed = await request(a, '/tasks/claim', { project, task_id: first.id, request_id: 'claim-after-edge' }, worker.token);
  assert.equal(claimed.status, 'doing');
  assert.equal((await request(b, '/tasks/update', { ...edit(claimed, 'in-progress'), title: 'Denied' }, owner, 409)).code, 'CONFLICT');

  const third = await request(a, '/tasks/create', { project, title: 'Third', request_id: 'third-task' });
  const move = { ...edit(third, 'reorder'), anchor_id: second.id, expected_anchor_version: second.version, side: 'before' };
  assert.equal((await request(b, '/tasks/reorder', { ...move, expected_anchor_version: second.version + 1 }, worker.token, 409)).code, 'VERSION_CONFLICT');
  const moved = await tool(b, worker.token, 'reorder_task', move);
  assert.equal(moved.version, third.version + 1);
  assert.deepEqual(await request(a, '/tasks/reorder', move, worker.token), moved);
  const tasks = await request(a, `/projects/${project}/tasks`, undefined, worker.token);
  assert.deepEqual(tasks.map(task => task.id), [first.id, third.id, second.id]);
  assert.equal(tasks.at(-1).version, second.version + 1);
  const next = await request(a, '/tasks/next', { project, request_id: 'claim-reordered' }, worker.token);
  assert.equal(next.id, third.id);
  const blocked = await request(b, '/tasks/update', { ...edit(tasks.at(-1), 'owner-block'), human_only: true, status: 'blocked' });
  assert.equal(blocked.human_only, true);
  assert.equal(blocked.status, 'blocked');
  await request(a, '/tasks/update', { ...edit(blocked, 'edit-human-only'), title: 'Denied' }, worker.token, 403);
  const reopened = await request(a, '/tasks/update', { ...edit(blocked, 'owner-reopen'), human_only: false, status: 'todo' });
  assert.equal(reopened.status, 'todo');

  const events = (await request(b, `/projects/${project}/events`)).items.map(event => event.kind);
  for (const [kind, count] of Object.entries({ task_updated: 4, dependency_added: 1, dependency_removed: 1, task_reordered: 1 })) {
    assert.equal(events.filter(event => event === kind).length, count, kind);
  }

  const binding = await request(a, '/repositories', { project, remote: 'https://fixture.invalid/example/task-edits.git' });
  const importedPlan = { project, change: 'edge-origin', repository_id: binding.id, source_sha256: digest('original checklist'),
    entries: [
      { key: '1.1', title: 'Prerequisite', fingerprint: digest('prerequisite') },
      { key: '1.2', title: 'Dependent', fingerprint: digest('dependent'), depends_on: ['1.1'] },
    ] };
  const [prerequisite, dependent] = await request(a, '/openspec/import', importedPlan);
  assert.equal(dependent.dependencies[0].id, prerequisite.id);
  const removed = await tool(b, worker.token, 'remove_dependency', { ...edit(dependent, 'disable-source'), prerequisite_id: prerequisite.id });
  const [, reimported] = await request(a, '/openspec/import', importedPlan);
  assert.equal(reimported.version, removed.version);
  assert.equal(reimported.dependencies?.length ?? 0, 0, 'reimport must preserve the disabled OpenSpec edge');
  const restored = await request(b, '/tasks/dependencies/add', { ...edit(reimported, 'enable-source'), prerequisite_id: prerequisite.id }, worker.token);
  assert.equal(restored.dependencies[0].id, prerequisite.id);
  const [, reimportedAgain] = await request(a, '/openspec/import', importedPlan);
  assert.equal(reimportedAgain.dependencies[0].id, prerequisite.id, 're-enabled edge retains its original OpenSpec source');
}

async function verifyLeaseReleaseAndNotes(a, b) {
  const project = 'lease-release-and-notes';
  await request(a, '/projects', { id: project });
  const [writer, successor, reader] = await Promise.all([
    request(a, '/agents', { project, name: 'Initial writer', scope: 'write' }),
    request(b, '/agents', { project, name: 'Successor', scope: 'write' }),
    request(a, '/agents', { project, name: 'Evidence reader', scope: 'read' }),
  ]);
  const task = await request(a, '/tasks/create', { project, request_id: 'release-task', title: 'Preserve progress across releases' });
  const ref = { project, task_id: task.id };
  const started = await request(a, '/tasks/claim', { ...ref, request_id: 'initial-claim' }, writer.token);
  const lease = { ...ref, claim_token: started.claim_token, lease_generation: started.lease_generation };
  const checkpoint = await request(a, '/tasks/snapshot', { ...lease, snapshot: { next_step: 'Verify the restored checkpoint' } }, writer.token);
  fixtureSQL(`UPDATE mantis.tasks SET lease_until=clock_timestamp()+interval '2 minutes'
    WHERE tenant_id='${tenant}' AND project_id='${project}' AND id='${task.id}';`);
  const note = { ...lease, kind: 'progress', body: 'Verified initial data' };
  const release = { ...ref, reason: 'Move work to the successor', request_id: 'voluntary' };
  const [saved, forcePrecondition] = await Promise.all([
    sendRequest(b, '/tasks/notes', note, writer.token),
    sendRequest(a, '/tasks/release', release, owner),
  ]);
  assert.deepEqual([saved.status, forcePrecondition.status], [200, 400], 'notes and release REST routes');
  const noted = await saved.json();
  assert.equal(noted.version, checkpoint.version);
  assert.ok(Date.parse(noted.lease_until) - Date.now() > 25 * 60 * 1000, 'progress note renews an active lease');
  assert.equal(noted.notes.at(-1).body, note.body);
  assert.equal(noted.notes.at(-1).author, writer.agent_id);
  const { recovery_token } = await request(a, '/tasks/resume/prepare', { ...ref, lease_generation: lease.lease_generation }, writer.token);
  await request(b, '/tasks/notes', note, reader.token, 403);
  assert.equal((await request(b, '/tasks/notes', { ...ref, kind: 'question', body: 'Missing lease' }, successor.token, 409)).code, 'LEASE_LOST');
  await request(a, '/tasks/notes', { ...lease, kind: 'system', body: 'Unsupported note kind' }, writer.token, 400);
  const ownerNote = await tool(a, owner, 'add_note', { ...ref, kind: 'decision', body: 'Use the verified checkpoint' });
  assert.equal(ownerNote.lease_until, noted.lease_until);
  assert.equal((await request(b, '/tasks/release', { ...lease, ...release }, successor.token, 409)).code, 'LEASE_LOST');

  const voluntary = { ...lease, ...release };
  const released = await tool(b, writer.token, 'release_task', voluntary);
  assert.equal(released.status, 'todo');
  assert.equal(released.version, started.version + 1);
  assert.equal(released.lease_until, undefined);
  assert.equal(released.notes.at(-1).kind, 'task_released');
  const resumed = await request(a, '/tasks/claim', { ...ref, request_id: 'successor-claim' }, successor.token);
  assert.equal(resumed.lease_generation, started.lease_generation + 1);
  assert.ok(resumed.notes.some(item => item.body === note.body));
  assert.equal(resumed.snapshot.next_step, checkpoint.snapshot.next_step);
  assert.deepEqual(await request(a, '/tasks/release', voluntary, writer.token), released);
  assert.equal((await request(a, '/tasks/release', { ...voluntary, reason: 'New result' }, writer.token, 409)).code, 'CONFLICT');
  assert.equal((await request(b, '/tasks/notes', note, writer.token, 409)).code, 'LEASE_LOST');
  assert.equal((await request(a, '/tasks/heartbeat', lease, writer.token, 409)).code, 'LEASE_LOST');
  assert.equal((await request(a, '/tasks/resume', { ...ref, recovery_token }, writer.token, 409)).code, 'LEASE_LOST');

  const forced = { ...ref, expected_version: resumed.version, lease_generation: resumed.lease_generation,
    request_id: 'owner-release', reason: 'Owner reassigns the inspected lease' };
  assert.equal((await request(b, '/tasks/release', { ...forced, expected_version: started.version }, owner, 409)).code, 'VERSION_CONFLICT');
  assert.equal((await request(b, '/tasks/release', { ...forced, lease_generation: started.lease_generation }, owner, 409)).code, 'LEASE_LOST');
  const forcedRelease = await request(b, '/tasks/release', forced);
  assert.equal(forcedRelease.status, 'todo');
  assert.equal(forcedRelease.notes.at(-1).kind, 'task_force_released');
  assert.equal(forcedRelease.notes.at(-1).body, forced.reason);
  assert.deepEqual(await tool(a, owner, 'release_task', forced), forcedRelease);
  const events = (await request(b, `/projects/${project}/events`)).items.map(event => event.kind);
  for (const [kind, count] of Object.entries({ task_note_added: 2, task_released: 1, task_force_released: 1 })) {
    assert.equal(events.filter(event => event === kind).length, count, kind);
  }
}

async function verifyBatchReviews(a, b) {
  const project = 'batch-reviews';
  await request(a, '/projects', { id: project });
  const [writer, reviewer, reader] = await Promise.all([
    request(a, '/agents', { project, name: 'Review submitter', scope: 'write' }),
    request(b, '/reviewers', { project, name: 'Batch reviewer' }),
    request(a, '/agents', { project, name: 'Review reader', scope: 'read' }),
  ]);
  async function submit(id) {
    const task = await request(a, '/tasks/create', { project, title: id, request_id: id });
    const ref = { project, task_id: task.id };
    const claim = await request(a, '/tasks/claim', { ...ref, request_id: 'claim-' + id }, writer.token);
    return (await tool(b, writer.token, 'handoff', { ...ref, claim_token: claim.claim_token,
      lease_generation: claim.lease_generation, to_status: 'review', note: 'Ready', request_id: 'handoff-' + id })).task;
  }
  const [first, second, third] = await Promise.all([submit('first'), submit('second'), submit('third')]);
  const item = (task, request_id, revision = task.submission_revision) => ({ task_id: task.id, verdict: 'approve',
    expected_submission_revision: revision, review_request_id: request_id });
  const batch = { project, items: [item(first, 'valid-first'), item(second, 'stale-second', second.submission_revision + 1),
    { ...item(third, 'reject-third'), verdict: 'reject', note: 'Add the missing evidence' }] };
  await request(a, '/tasks/review-batch', batch, reader.token, 403);
  await request(b, '/tasks/review-batch', batch, writer.token, 403);
  const report = await request(a, '/tasks/review-batch', batch, reviewer.token);
  assert.deepEqual(report.results.map(result => result.task_id), [first.id, second.id, third.id]);
  assert.equal(report.results[0].error, undefined, JSON.stringify(report.results[0].error));
  assert.equal(report.results[0].task.status, 'done');
  assert.equal(report.results[1].error.code, 'CONFLICT');
  assert.equal(report.results[2].error, undefined, JSON.stringify(report.results[2].error));
  assert.equal(report.results[2].task.status, 'todo');
  const { expected_submission_revision, ...uninspected } = item(second, 'uninspected-second');
  assert.equal(expected_submission_revision, second.submission_revision);
  await request(b, '/tasks/review', { project, ...uninspected }, reviewer.token, 400);
  const legacyOwnerReview = await request(a, '/tasks/review', { project, task_id: second.id, verdict: 'approve' });
  assert.equal(legacyOwnerReview.status, 'done');

  await request(b, '/tasks/notes', { project, task_id: first.id, kind: 'decision', body: 'Note after the original review' });
  const replay = await tool(b, reviewer.token, 'review_tasks', batch);
  assert.deepEqual(replay, report);
  fixtureSQL(`UPDATE mantis.command_receipts
    SET body=convert_to((convert_from(body,'UTF8')::jsonb - 'task')::text,'UTF8')
    WHERE tenant_id='${tenant}' AND project_id='${project}' AND kind='review-task' AND request_id='reject-third';`);
  const legacyReceipt = await tool(a, reviewer.token, 'review_task', { project, ...batch.items[2] });
  assert.deepEqual(legacyReceipt, report.results[2].task);
}

async function verifyAgentSession(a, b) {
  const project = 'agent-session';
  await request(a, '/projects', { id: project });
  await request(b, '/projects', { id: 'other-session' });
  const [writer, reader, foreign, reviewer] = await Promise.all([
    request(a, '/agents', { project, name: 'Reconnect agent', scope: 'write' }),
    request(b, '/agents', { project, name: 'Session observer', scope: 'read' }),
    request(a, '/agents', { project: 'other-session', name: 'Other project', scope: 'read' }),
    request(b, '/reviewers', { project, name: 'Session reviewer' }),
  ]);
  const init = await mcpResult(b, reader.token, 'initialize', mcpInitialize);
  const identityResponse = await sendRequest(b, '/whoami', undefined, reader.token);
  assert.deepEqual([identityResponse.status, Boolean(init.capabilities.prompts), Boolean(init.capabilities.resources)], [200, true, true]);
  const [rosterResponse, activityResponse] = await Promise.all([
    sendRequest(b, `/projects/${project}/agents`, undefined, reader.token),
    sendRequest(a, `/projects/${project}/dispatches`, undefined, reader.token),
  ]);
  assert.deepEqual([rosterResponse.status, activityResponse.status], [200, 200], 'project-shell Agent and execution reads');
  assert.deepEqual((await rosterResponse.json()).map(agent => agent.agent_id).sort(),
    [writer.agent_id, reader.agent_id, reviewer.agent_id].sort());
  assert.deepEqual(await activityResponse.json(), []);
  await request(a, `/projects/${project}/agents`, undefined, foreign.token, 403);
  await request(b, `/projects/${project}/dispatches`, undefined, foreign.token, 403);
  assert.match(init.instructions, /whoami/);
  const identity = await identityResponse.json();
  assert.equal(identity.agent_id, reader.agent_id);
  assert.equal(identity.project, project);
  assert.equal(identity.scope, 'read');
  assert.deepEqual(await tool(a, reader.token, 'whoami', {}), identity);
  const report = await request(a, '/whoami', { machine: 'other-hub', model: 'proof-model' }, writer.token);
  assert.equal(report.agent_id, writer.agent_id);
  assert.deepEqual(await request(b, '/whoami', undefined, writer.token), report);
  assert.equal(fixtureSQL(`SELECT machine || ':' || model FROM mantis.agent_presence
    WHERE tenant_id='${tenant}' AND agent_id='${writer.agent_id}';`), 'other-hub:proof-model');
  await request(a, '/whoami', { model: 'x'.repeat(129) }, writer.token, 400);
  assert.equal((await tool(a, reviewer.token, 'whoami', {})).reviewer, true);
  assert.equal((await request(a, '/whoami')).owner, true);

  const created = await request(a, '/tasks/create', { project, title: 'Resume the inspected work', request_id: 'resume-proof' });
  const ref = { project, task_id: created.id };
  const claim = await request(a, '/tasks/claim', { ...ref, request_id: 'claim-first' }, writer.token);
  const lease = { ...ref, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  await request(a, '/tasks/snapshot', { ...lease, snapshot: { next_step: 'Check the reviewed data', branch: 'dev' } }, writer.token);
  const submission = await request(b, '/tasks/handoff', { ...lease, to_status: 'review', note: 'Ready', request_id: 'submit-first' }, writer.token);
  await request(a, '/tasks/review', { ...ref, verdict: 'reject', note: 'Include the missing evidence',
    expected_submission_revision: submission.task.submission_revision, review_request_id: 'reject-first' }, reviewer.token);
  const reclaimed = await request(b, '/tasks/claim', { ...ref, request_id: 'claim-again' }, writer.token);
  const writerInfo = await tool(a, writer.token, 'whoami', {});
  assert.deepEqual(writerInfo.active_claims, [{ task_id: created.id, attempt: reclaimed.attempt, lease_generation: reclaimed.lease_generation,
    lease_until: reclaimed.lease_until, review_feedback: 'Include the missing evidence' }]);
  assert.equal((await tool(b, reader.token, 'whoami', {})).active_claims, undefined);
  const roster = await request(a, `/projects/${project}/agents`, undefined, reader.token);
  const working = roster.find(agent => agent.agent_id === writer.agent_id);
  assert.equal(working.state, 'doing');
  assert.equal(working.task_id, created.id);
  assert.equal(working.machine, 'other-hub');
  assert.equal(working.model, 'proof-model');
  assert.ok(working.last_heartbeat_at);
  assert.equal(JSON.stringify(writerInfo).includes(reclaimed.claim_token), false);
  const start = await mcpResult(b, writer.token, 'prompts/get', { name: 'hub-start', arguments: {} });
  assert.match(start.messages[0].content.text, /claim_task/);
  const readOnlyStart = await mcpResult(a, reader.token, 'prompts/get', { name: 'hub-start', arguments: {} });
  assert.doesNotMatch(readOnlyStart.messages[0].content.text, /claim_task|next_task/);
  const uri = `hub://project/${project}/tasks/${created.id}/resume`;
  const resume = await mcpResult(b, writer.token, 'prompts/get', { name: 'hub-resume', arguments: { task: created.id } });
  assert.match(resume.messages[0].content.text, /prepare_resume/);
  const context = JSON.parse(resume.messages[1].content.resource.text);
  assert.equal(context.held_by_caller, true);
  assert.equal(context.checkpoint.snapshot.next_step, 'Check the reviewed data');
  assert.equal(context.recent_notes[0].body, 'Include the missing evidence');
  assert.equal(JSON.stringify(context).includes(reclaimed.claim_token), false);
  const readContext = await mcpResult(a, reader.token, 'resources/read', { uri });
  assert.equal(JSON.parse(readContext.contents[0].text).held_by_caller, false);
  const { recovery_token } = await request(a, '/tasks/resume/prepare', { ...ref, lease_generation: writerInfo.active_claims[0].lease_generation }, writer.token);
  const recovered = await tool(b, writer.token, 'resume_task', { ...ref, recovery_token });
  assert.equal(recovered.lease_generation, reclaimed.lease_generation + 1);
  await request(a, '/tasks/notes', { ...ref, kind: 'decision', body: 'Protected example ' + recovery_token });
  const now = await tool(b, writer.token, 'whoami', {});
  assert.equal(now.active_claims[0].lease_generation, recovered.lease_generation);
  await withStdio(b, reader.token, async call => {
    const listed = await call('tools/list');
    assert.ok(listed.tools.some(item => item.name === 'whoami'));
    assert.ok(!listed.tools.some(item => item.name === 'claim_task'));
    const identity = await call('tools/call', { name: 'whoami', arguments: {} });
    assert.equal(identity.structuredContent.data.agent_id, reader.agent_id);
    const start = await call('prompts/get', { name: 'hub-start', arguments: {} });
    assert.match(start.messages[0].content.text, /whoami/);
    const resource = await call('resources/read', { uri });
    const data = JSON.parse(resource.contents[0].text);
    assert.equal(data.held_by_caller, false);
    assert.equal(data.recent_notes[0].body, 'Protected example [REDACTED]');
  });
  assert.ok((await mcpCall(b, foreign.token, 'resources/read', { uri })).error);
  assert.ok((await mcpCall(b, foreign.token, 'prompts/get', { name: 'hub-resume', arguments: { project, task: created.id } })).error);
  fixtureSQL(`INSERT INTO mantis.task_dispatch_occupancy(tenant_id,project_id,task_id,attempt)
    VALUES('${tenant}','${project}','${created.id}',${recovered.attempt});`);
  assert.equal((await tool(b, writer.token, 'whoami', {})).active_claims, undefined);
  const occupied = await mcpResult(a, writer.token, 'resources/read', { uri });
  assert.equal(JSON.parse(occupied.contents[0].text).held_by_caller, false);
  fixtureSQL(`DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id='${tenant}' AND project_id='${project}' AND task_id='${created.id}';
    UPDATE mantis.tasks SET lease_until=clock_timestamp()-interval '1 second' WHERE tenant_id='${tenant}' AND project_id='${project}' AND id='${created.id}';`);
  assert.equal((await tool(a, writer.token, 'whoami', {})).active_claims, undefined);
  await request(a, `/agents/${writer.agent_id}`, undefined, owner, 200, 'DELETE');
  await request(b, '/whoami', undefined, writer.token, 401);
  assert.equal((await request(b, `/projects/${project}/agents`, undefined, reader.token))
    .find(agent => agent.agent_id === writer.agent_id).state, 'disabled');
}

async function verifyTaskCheckpointHistory(a, b) {
  const project = 'checkpoint-history';
  await request(a, '/projects', { id: project });
  await request(b, '/projects', { id: 'unrelated-checkpoints' });
  const [writer, reader, foreign] = await Promise.all([
    request(a, '/agents', { project, name: 'Snapshot author', scope: 'write' }),
    request(b, '/agents', { project, name: 'Snapshot reader', scope: 'read' }),
    request(a, '/agents', { project: 'unrelated-checkpoints', name: 'Other project', scope: 'read' }),
  ]);
  const task = await request(a, '/tasks/create', { project, title: 'Retain checkpoint versions', request_id: 'snapshot-task' });
  const ref = { project, task_id: task.id };
  const empty = await tool(b, reader.token, 'list_snapshots', ref);
  assert.deepEqual(empty.items, []);
  const claim = await request(a, '/tasks/claim', { ...ref, request_id: 'claim-snapshot' }, writer.token);
  const lease = { ...ref, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  await tool(a, writer.token, 'save_snapshot', { ...lease, snapshot: { next_step: 'First checkpoint', branch: 'dev', commit: 'first' } });
  const initial = await tool(b, reader.token, 'get_latest_snapshot', ref);
  assert.equal(initial.version, 1);
  assert.equal(initial.author, writer.agent_id);
  assert.equal(initial.snapshot.next_step, 'First checkpoint');
  const beforeFault = await request(a, `/projects/${project}/snapshot`, undefined, reader.token);
  fixtureSQL(`ALTER TABLE mantis.project_events ADD CONSTRAINT fixture_reject_history_event
    CHECK (task_id <> '${task.id}' OR kind <> 'snapshot_saved') NOT VALID;`);
  try {
    await request(b, '/tasks/snapshot', { ...lease, snapshot: { next_step: 'Do not leave partial history' } }, writer.token, 500);
    assert.deepEqual(await tool(a, reader.token, 'get_latest_snapshot', ref), initial);
    assert.deepEqual((await tool(b, reader.token, 'list_snapshots', ref)).items.map(item => item.version), [1]);
    const taskAfterFault = await request(b, `/projects/${project}/tasks/${task.id}`, undefined, reader.token);
    assert.equal(taskAfterFault.snapshot.next_step, 'First checkpoint');
    assert.deepEqual(await request(b, `/projects/${project}/snapshot`, undefined, reader.token), beforeFault);
  } finally {
    fixtureSQL('ALTER TABLE mantis.project_events DROP CONSTRAINT fixture_reject_history_event;');
  }
  await request(b, '/tasks/snapshot', { ...lease, snapshot: { next_step: 'Second checkpoint', branch: 'dev', commit: 'second' } }, writer.token);
  const handoff = { ...lease, to_status: 'review', request_id: 'submit-checkpoint', note: 'Reviewed details are ready',
    snapshot: { next_step: 'Review the evidence', summary: 'Protected example ' + claim.claim_token, branch: 'dev', commit: 'third' } };
  await tool(a, writer.token, 'handoff', handoff);
  await tool(b, writer.token, 'handoff', handoff);
  const latest = await tool(a, reader.token, 'get_latest_snapshot', ref);
  assert.equal(latest.version, 3);
  assert.equal(latest.snapshot.next_step, 'Review the evidence');
  assert.equal(latest.snapshot.summary, 'Protected example [REDACTED]');
  const next = await tool(b, reader.token, 'list_snapshots', { ...ref, limit: 2 });
  assert.deepEqual(next.items.map(item => [item.version, item.commit]), [[3, 'third'], [2, 'second']]);
  assert.equal(next.next_before_version, 2);
  const older = await tool(a, reader.token, 'list_snapshots', { ...ref, before_version: next.next_before_version });
  assert.deepEqual(older.items.map(item => [item.version, item.commit]), [[1, 'first']]);
  assert.equal(older.next_before_version, undefined);
  const wideCursor = await tool(b, reader.token, 'list_snapshots', { ...ref, before_version: Number.MAX_SAFE_INTEGER });
  assert.deepEqual(wideCursor.items.map(item => item.version), [3, 2, 1]);
  const resumed = await mcpResult(b, reader.token, 'resources/read', { uri: `hub://project/${project}/tasks/${task.id}/resume` });
  assert.equal(JSON.parse(resumed.contents[0].text).checkpoint.version, latest.version);
  await withStdio(b, reader.token, async call => {
    const result = await call('tools/call', { name: 'get_latest_snapshot', arguments: ref });
    assert.equal(Boolean(result.isError), false);
    assert.deepEqual(result.structuredContent.data, latest);
  });
  const forbidden = await mcpResult(a, foreign.token, 'tools/call', { name: 'list_snapshots', arguments: ref });
  assert.equal(forbidden.isError, true);
  await request(b, '/tasks/snapshot', { ...lease, snapshot: { next_step: 'Stale request' } }, writer.token, 409);
  assert.deepEqual(await tool(a, reader.token, 'get_latest_snapshot', ref), latest);

  const parallel = await request(a, '/tasks/create', { project, title: 'Save from two Hub processes', request_id: 'parallel-snapshots' });
  const parallelRef = { project, task_id: parallel.id };
  const parallelClaim = await request(b, '/tasks/claim', { ...parallelRef, request_id: 'parallel-lease' }, writer.token);
  const parallelLease = { ...parallelRef, claim_token: parallelClaim.claim_token, lease_generation: parallelClaim.lease_generation };
  await Promise.all([a, b].map((root, index) => request(root, '/tasks/snapshot', {
    ...parallelLease, snapshot: { next_step: 'Concurrent checkpoint', commit: 'peer-' + index },
  }, writer.token)));
  const simultaneous = await tool(b, reader.token, 'list_snapshots', parallelRef);
  assert.deepEqual(simultaneous.items.map(item => item.version), [2, 1]);
  assert.deepEqual(simultaneous.items.map(item => item.commit).sort(), ['peer-0', 'peer-1']);
}

async function verifyAgentConnectionWizard(webDir) {
  const [{ chromium }, { verifyMCPConnection }] = await Promise.all([import('playwright'), import('./hub-mcp-connection.mjs')]);
  const webOwner = randomBytes(32).toString('hex');
  const webTenant = tenant + '-web';
  const [read, write] = await Promise.all([
    start('runtime-web', webTenant, webOwner, binary, process.env.MANTIS_CONTENT_KEY_FILE, webDir),
    start('runtime-web-peer', webTenant, webOwner),
  ]);
  const api = (base, path, method, body, token = webOwner) => request(base, path, body, token, 200, method);
  await api(write, '/projects', 'POST', { id: 'demo' });
  const reader = await api(write, '/agents', 'POST', { project: 'demo', name: 'Browser reader', scope: 'read' });
  const browser = await chromium.launch({ headless: true });
  try {
    const readerPage = await browser.newPage();
    await readerPage.goto(read);
    await readerPage.getByLabel('访问 Token').fill(reader.token);
    await readerPage.getByRole('button', { name: '连接', exact: true }).click();
    await verifyMCPConnection(browser, read, write, api, webOwner, readerPage, binary);
  } finally {
    await browser.close();
  }
}

async function verifyPostgresBackup(a, graphRef) {
  const folder = await mkdtemp(join(tmpdir(), 'mantis-postgres-restore-'));
  try {
    const project = 'restore-evidence';
    const change = 'approve-before-backup';
    const digest = body => createHash('sha256').update(body).digest('hex');
    await request(a, '/projects', { id: project });
    const [writer, revoked, reviewer] = await Promise.all([
      request(a, '/agents', { project, name: 'Restore writer', scope: 'write' }),
      request(a, '/agents', { project, name: 'Restore revoked fixture', scope: 'read' }),
      request(a, '/reviewers', { project, name: 'Restore reviewer' }),
    ]);
    await request(a, `/agents/${revoked.agent_id}`, undefined, owner, 200, 'DELETE');
    const binding = await request(a, '/repositories', { project, remote: 'https://fixture.invalid/example/restore.git' });
    const [task] = await request(a, '/openspec/import', { project, change, repository_id: binding.id,
      source_sha256: digest('checklist for restore'),
      entries: [{ key: '1.1', title: 'Preserve a pending writeback', fingerprint: digest('reviewed task') }],
    });
    const ref = { project, task_id: task.id };
    const claim = await request(a, '/tasks/claim', { ...ref, request_id: 'restore-claim' }, writer.token);
    const handoff = await request(a, '/tasks/handoff', { ...ref, claim_token: claim.claim_token, lease_generation: claim.lease_generation,
      to_status: 'review', request_id: 'restore-handoff', note: 'Verified before backup', snapshot: { next_step: 'Sync after restore' },
    }, writer.token);
    const review = { ...ref, verdict: 'approve', expected_submission_revision: handoff.task.submission_revision, review_request_id: 'restore-review' };
    const approved = await request(a, '/tasks/review', review, reviewer.token);
    const pendingPath = `/projects/${project}/changes/${change}/pending`;
    const pending = await request(a, pendingPath);
    assert.equal(pending.length, 1);
    const graphQuery = { ...graphRef, scope: 'default', symbol: 'Refund', depth: 1 };
    const graph = await tool(a, owner, 'query_repo_graph', graphQuery);
    assert.ok(graph.nodes.length > 0);
    const registrationProof = randomBytes(32).toString('hex');
    const invitation = await request(a, '/agents/enrollment/approval', { project, scope: 'read' });
    const registration = await request(a, '/agents/registrations',
      { code: invitation.code, name: 'Restore pending registration', proof: registrationProof }, '');
    const registrations = `/projects/${project}/registrations`;
    assert.equal((await request(a, registrations))[0].state, 'pending');
    const catalog = { project, key_prefix: 'restore-knowledge/' };
    const activeMemory = { project, scope: 'project', key: 'restore-knowledge/active' };
    const deletedMemory = { ...activeMemory, key: 'restore-knowledge/deleted' };
    const privateMemory = { ...activeMemory, scope: 'agent', key: 'restore-knowledge/private' };
    await request(a, '/memory', { ...activeMemory, body: 'Original restore note' });
    await request(a, '/memory', { ...activeMemory, body: 'Team Restore Probe active', expected_version: 1 });
    await request(a, '/memory', { ...deletedMemory, body: 'Team Restore Probe deleted' });
    const deleted = { ...deletedMemory, expected_version: 1, request_id: 'backup-delete-memory' };
    const deletion = await request(a, '/memory/delete', deleted);
    await request(a, '/memory', { ...privateMemory, body: 'Team Restore Probe private' }, writer.token);
    const catalogBefore = await request(a, '/memory/export', catalog, writer.token);
    assert.equal(catalogBefore.count, 2);
    const file = { project, machine: 'restore-check', logical_path: 'AGENTS.md' };
    await request(a, '/memory/files', { ...file, content: 'Original file', expected_version: 0 });
    await request(a, '/memory/files', { ...file, content: 'Published file', expected_version: 1 });
    const staged = await request(a, '/memory/files/sync', { ...file, content: 'Pending offline edit', expected_version: 1, request_id: 'restore-offline-file' });
    assert.equal(staged.state, 'conflict');
    const fileConflict = { project, conflict_id: staged.conflict_id };
    const priorFileConflict = await request(a, '/memory/files/conflicts/get', fileConflict);
    const pinnedFile = { ...file, logical_path: 'CLAUDE.md' };
    await request(a, '/memory/files', { ...pinnedFile, content: 'Pinned older file', expected_version: 0 });
    await request(a, '/memory/files', { ...pinnedFile, content: 'Latest file', expected_version: 1 });
    await request(a, '/memory/files/pin', { ...pinnedFile, version: 1, pinned: true });
    fixtureSQL(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
      WHERE project_id='restore-evidence' AND scope='file' AND memory_key='restore-check/CLAUDE.md'`);
    const searchBefore = await request(a, '/memory/search/rebuild', { project });
    assert.equal(searchBefore.indexed, 1);
    const backup = join(folder, 'backup');
    const result = JSON.parse(execFileSync(binary, ['db-backup', '-driver', 'postgres', '-out', backup], {
      env: { ...process.env, MANTIS_POSTGRES_DSN: backupDSN }, encoding: 'utf8',
    }));
    assert.equal(result.engine, 'postgres');
    assert.equal(result.schema_version, (await request(a, '/storage/identity')).schema_version);
    assert.ok(result.files.some(file => file.path.startsWith('graphs/')), 'backup must include the encrypted graph objects');
    assert.deepEqual(JSON.parse(await readFile(join(backup, 'manifest.json'), 'utf8')), result);
    const restoreDSN = process.env.MANTIS_POSTGRES_RESTORE_TEST_DSN;
    assert.equal(new URL(restoreDSN).pathname, '/mantis_test_restore');
    const targetEnv = { ...process.env, MANTIS_POSTGRES_DSN: restoreDSN };
    const restore = (out, extraEnv = {}) => JSON.parse(execFileSync(binary, ['db-restore', '-driver', 'postgres', '-backup', backup, '-out', out], {
      env: { ...targetEnv, ...extraEnv }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'],
    }));
    const targetVersion = () => JSON.parse(execFileSync(binary, ['db-status', '-driver', 'postgres'], {
      env: targetEnv, encoding: 'utf8',
    })).version;
    const wrongKey = join(folder, 'incompatible-keys.json');
    await writeFile(wrongKey, JSON.stringify({ active: 'fixture-v1', keys: { 'fixture-v1': randomBytes(32).toString('base64') } }), { mode: 0o600 });
    assert.throws(() => restore(join(folder, 'wrong-key'), { MANTIS_CONTENT_KEY_FILE: wrongKey }), /keyring does not match/);
    assert.equal(targetVersion(), 0);
    for (const member of ['mantis.pgdump', result.files.find(file => file.path.startsWith('graphs/')).path]) {
      const path = join(backup, member);
      const original = await readFile(path);
      await writeFile(path, Buffer.concat([original, Buffer.from('changed')]));
      assert.throws(() => restore(join(folder, 'tampered')), /size and SHA-256/);
      assert.equal(targetVersion(), 0);
      await writeFile(path, original);
    }
    const manifestFile = join(backup, 'manifest.json');
    const missingGraph = result.files.find(file => file.path.startsWith('graphs/'));
    for (const [name, mismatch] of [
      ['schema', { ...result, schema_version: result.schema_version - 1 }],
      ['graph', { ...result, files: result.files.filter(file => file.path !== missingGraph.path) }],
      ['key', { ...result, content_keys: [] }],
    ]) {
      await writeFile(manifestFile, JSON.stringify(mismatch));
      assert.throws(() => restore(join(folder, 'manifest-mismatch-' + name)), /archive transaction or manifest validation/);
      assert.equal(targetVersion(), 0, 'a manifest and archive ' + name + ' mismatch must roll back the restore');
    }
    await writeFile(manifestFile, JSON.stringify(result));
    const restored = join(folder, 'restored');
    const url = new URL(restoreDSN);
    const rootCertificate = url.searchParams.get('sslrootcert');
    const postgresOptions = `host=${url.hostname} port=${url.port} user=${url.username} dbname=mantis_test_restore sslmode=verify-full sslrootcert='${rootCertificate}' pool_max_conns=4`;
    assert.deepEqual(restore(restored, { MANTIS_POSTGRES_DSN: postgresOptions }), result);
    assert.equal(targetVersion(), result.schema_version);
    assert.throws(() => restore(join(folder, 'second-restore')), /without a mantis schema/);
    if (runtimeRestoreDSN) applyRestoreRolePolicy(restoreDSN);
    const root = await start('restored', tenant, owner, binary, process.env.MANTIS_CONTENT_KEY_FILE, undefined,
      { MANTIS_POSTGRES_DSN: runtimeRestoreDSN || restoreDSN, MANTIS_GRAPH_BLOB_DIR: join(restored, 'graphs') });
    assert.equal((await request(root, '/whoami', undefined, writer.token)).agent_id, writer.agent_id);
    await request(root, '/whoami', undefined, revoked.token, 401);
    assert.deepEqual(await request(root, '/tasks/review', review, reviewer.token), approved);
    assert.deepEqual(await request(root, pendingPath), pending);
    assert.deepEqual(await tool(root, owner, 'query_repo_graph', graphQuery), graph);
    assert.equal((await tool(root, writer.token, 'get_latest_snapshot', ref)).snapshot.next_step, 'Sync after restore');
    assert.deepEqual(await request(root, '/memory/export', catalog, writer.token), catalogBefore);
    const projectionDSN = new URL(restoreDSN);
    projectionDSN.searchParams.delete('pool_max_conns');
    const persisted = execFileSync('psql', [projectionDSN.href, '-X', '-Atq', '-v', 'ON_ERROR_STOP=1', '-c',
      "SELECT count(*) FROM mantis.memory_search_projection WHERE project_id='restore-evidence' AND complete"],
    { encoding: 'utf8' }).trim();
    assert.equal(persisted, '1');
    const search = await tool(root, writer.token, 'memory_search', { project, text: 'team restore probe' });
    assert.deepEqual(search.map(row => row.key).sort(), [activeMemory.key, privateMemory.key]);
    assert.equal((await request(root, '/memory/get', { ...activeMemory, version: 1 }, writer.token)).body, 'Original restore note');
    await request(root, '/memory/get', deletedMemory, writer.token, 404);
    assert.deepEqual(await request(root, '/memory/delete', deleted), deletion);
    console.log('PostgreSQL isolated restore retained a searchable persistent memory projection.');
    console.log('PostgreSQL isolated restore retained encrypted memory history, private records, deleted boundaries and replay receipts.');
    assert.deepEqual(await request(root, '/memory/files/conflicts/get', fileConflict), priorFileConflict);
    const accepted = await request(root, '/memory/files/conflicts/resolve', {
      ...fileConflict, expected_version: 2, resolution: 'incoming', request_id: 'resolve-restored-file',
    });
    assert.equal(accepted.head.version, 3);
    assert.equal((await request(root, '/memory/files/get', file)).body, 'Pending offline edit');
    assert.equal((await request(a, '/memory/files/get', file)).body, 'Published file');
    console.log('PostgreSQL isolated restore retained a pending workspace file conflict and approved it independently.');
    const retention = { project, file_keep_versions: 1, file_max_age_hours: 1, apply: true };
    assert.equal((await request(root, '/memory/files/retention', retention)).file_versions, 0);
    assert.equal((await request(root, '/memory/files/get', { ...pinnedFile, version: 1 })).body, 'Pinned older file');
    await request(root, '/memory/files/pin', { ...pinnedFile, version: 1, pinned: false });
    assert.equal((await request(root, '/memory/files/retention', retention)).file_versions, 1);
    await request(root, '/memory/files/get', { ...pinnedFile, version: 1 }, owner, 404);
    assert.equal((await request(a, '/memory/files/retention', retention)).file_versions, 0);
    console.log('PostgreSQL isolated restore preserved file pins and allowed independent retention.');
    assert.deepEqual(await request(root, registrations), await request(a, registrations));
    await request(root, `${registrations}/${registration.registration_id}/decision`, { decision: 'approve' });
    const claimed = await request(root, '/agents/registrations/claim', { ...registration, proof: registrationProof }, '');
    assert.equal(claimed.agent_id, registration.registration_id);
    assert.equal((await request(root, '/whoami', undefined, claimed.token)).scope, 'read');
    await request(root, '/agents/registrations/claim', { ...registration, proof: registrationProof }, '', 409);
    await request(a, '/whoami', undefined, claimed.token, 401);
  } finally {
    await rm(folder, { recursive: true });
  }
}

async function verifyBranchInventory(a, b) {
  const project = 'repository-branches';
  await request(a, '/projects', { id: project });
  const repository = await request(a, '/repositories', { project, remote: branchFixtureRemote });
  const reader = await request(b, '/agents', { project, name: 'Branch reader', scope: 'read' });
  const ref = { project, repository_id: repository.id };
  const path = `/projects/${project}/repositories/${repository.id}`;
  const sync = '/repositories/branches/sync';
  const access = '/repositories/ref-access';
  const main = { name: 'trunk', commit: 'a'.repeat(40) };
  const feature = { name: 'feature/payments', commit: 'b'.repeat(40) };
  const release = { name: 'release/current', commit: 'c'.repeat(40) };

  assert.deepEqual(await request(b, path + '/branches', undefined, reader.token), {
    ...ref, version: 0, default_branch: '', branches: [],
  });
  const first = { ...ref, expected_version: 0, default_branch: main.name, branches: [main, feature] };
  await request(a, sync, first, reader.token, 403);
  await request(a, sync, { ...first, branches: [feature] }, owner, 400);
  const published = await tool(a, owner, 'sync_repo_branches', first);
  assert.equal(published.version, 1);
  assert.deepEqual(published.branches, [feature, main]);
  assert.deepEqual(await tool(b, reader.token, 'list_repo_branches', ref), published);

  const rewritten = { ...feature, commit: 'd'.repeat(40) };
  const next = { ...ref, expected_version: 1, default_branch: release.name, branches: [release, rewritten] };
  const competing = await Promise.allSettled([request(a, sync, next), request(b, sync, next)]);
  const successes = competing.filter(reply => reply.status === 'fulfilled');
  assert.equal(successes.length, 1);
  assert.equal(competing.find(reply => reply.status === 'rejected').reason.actual, 409);
  assert.equal(successes[0].value.version, 2);
  assert.equal(successes[0].value.default_branch, release.name);
  assert.deepEqual(successes[0].value.branches, [rewritten, release]);
  await request(b, sync, first, owner, 409);

  assert.ok(reader.agent_id);
  const rule = { ...ref, expected_version: 0, mode: 'restricted', grants: { [reader.agent_id]: [feature.name] } };
  await request(a, access, rule, reader.token, 403);
  await request(a, path + '/ref-access', undefined, reader.token, 403);
  const policy = await request(a, access, rule);
  assert.equal(policy.version, 1);
  assert.deepEqual(await request(b, path + '/ref-access'), policy);
  let visible = await tool(b, reader.token, 'list_repo_branches', ref);
  assert.equal(visible.default_branch, '');
  assert.deepEqual(visible.branches, [rewritten]);
  await request(a, access, { ...rule, expected_version: 1, grants: { 'unknown-agent': [release.name] } }, owner, 400);
  assert.deepEqual(await request(b, path + '/ref-access'), policy);
  await request(b, access, rule, owner, 409);
  await request(a, access, { ...rule, expected_version: 1, grants: {} });
  visible = await request(b, path + '/branches', undefined, reader.token);
  assert.deepEqual(visible.branches, []);
  assert.equal(visible.default_branch, '');
  assert.deepEqual(await request(a, path + '/branches'), successes[0].value);
  await request(b, `/projects/demo/repositories/${repository.id}/branches`, undefined, owner, 404);
  const restarted = await start('runtime-branches-restart');
  assert.deepEqual(await request(restarted, path + '/branches'), successes[0].value);
  assert.deepEqual(await tool(restarted, reader.token, 'list_repo_branches', ref), visible);
  const audit = await request(b, `/projects/${project}/audit`);
  assert.deepEqual(audit.items.map(event => event.kind), ['repository.refs.permission', 'repository.refs.permission']);
  console.log('PostgreSQL branch inventory passed across Hub processes, including default changes, ref rewrites, competing observations and ref revocation.');
  return repository;
}

async function verifyStagedPlan(a, b, project, reader) {
  const change = 'staged-plan';
  const repository = await request(a, '/repositories', { project, remote: 'https://fixture.invalid/example/plans.git' });
  const commit = 'a'.repeat(40);
  const files = { 'tasks.md': '# Outline\r\n- [ ] 1.1 Stage a plan\r\n',
    'design.md': '# Synthetic source marker for encrypted staging\n' };
  const proof = body => ({ sha256: createHash('sha256').update(body).digest('hex'), size: Buffer.byteLength(body) });
  const stage = { bundle: { project, change, goal: 'Plan draft', repository_id: repository.id, source_commit: commit, files: {} },
    file_proofs: Object.fromEntries(Object.entries(files).map(([name, body]) => [name, proof(body)])) };
  const { stage_id } = await request(a, '/openspec/stages', stage);
  assert.ok(stage_id);
  assert.equal((await tool(b, owner, 'start_openspec_stage', stage)).stage_id, stage_id);
  const ref = { project, change, stage_id };
  const upload = (path, body) => ({ ...ref, path, content_base64: Buffer.from(body).toString('base64') });
  await request(b, '/openspec/stages/files', upload('design.md', 'Changed file'), owner, 409);
  await request(b, '/openspec/stages/files', upload('design.md', files['design.md']), reader.token, 403);
  assert.deepEqual(await tool(b, owner, 'put_openspec_stage_file', upload('tasks.md', files['tasks.md'])), {
    path: 'tasks.md', sha256: proof(files['tasks.md']).sha256,
  });
  await request(a, '/openspec/stages/preview', ref, owner, 409);
  await request(a, '/openspec/stages/files', upload('design.md', files['design.md']));
  assert.equal(fixtureSQL(`
    SELECT count(*) FROM mantis.plan_stage_files WHERE tenant_id='${tenant}' AND stage_id='${stage_id}'
      AND substring(content for 4)=decode('4d484301','hex') AND position(convert_to('Stage a plan','UTF8') in content)=0;
  `), '2');
  const before = await request(a, `/projects/${project}/snapshot`);
  const preview = await tool(b, owner, 'preview_openspec_stage', ref);
  assert.equal(preview.expected_plan_version, 0);
  assert.deepEqual(preview.tasks.map(t => [t.key, t.action]), [['1.1', 'add']]);
  assert.equal(preview.files.length, 2);
  assert.deepEqual(await request(a, '/openspec/stages/preview', ref), preview);
  assert.deepEqual(await request(a, '/openspec/import/preview', { ...stage.bundle, files }), preview);
  assert.equal(fixtureSQL(`
    SELECT count(*) FROM mantis.plan_previews WHERE tenant_id='${tenant}' AND id='${preview.import_id}'
      AND substring(payload for 4)=decode('4d484301','hex') AND substring(view for 4)=decode('4d484301','hex')
      AND position(convert_to('Stage a plan','UTF8') in view)=0;
  `), '1');
  assert.equal(fixtureSQL(`SELECT count(*) FROM mantis.plan_stage_files WHERE tenant_id='${tenant}' AND stage_id='${stage_id}'`), '0');

  const workspace = await mkdtemp(join(tmpdir(), 'mantis-pg-stage-cli-'));
  let cliPreview;
  try {
    const wrongKey = join(workspace, 'different-key.json');
    await writeFile(wrongKey, JSON.stringify({ active: 'fixture-v1', keys: { 'fixture-v1': randomBytes(32).toString('base64') } }), { mode: 0o600 });
    const wrongHub = await start('runtime-wrong-plan-key', tenant, owner, binary, wrongKey);
    await request(wrongHub, '/openspec/stages/preview', ref, owner, 500);
    await request(wrongHub, '/openspec/stages', stage, owner, 500);
    assert.deepEqual(await request(a, '/openspec/stages/preview', ref), preview);

    const text = 'Plan fixture text '.repeat(45_000);
    const checklist = join(workspace, 'tasks.md');
    await mkdir(join(workspace, 'specs', 'fixture'), { recursive: true });
    await Promise.all([
      writeFile(checklist, files['tasks.md']), writeFile(join(workspace, 'design.md'), text),
      writeFile(join(workspace, 'proposal.md'), text), writeFile(join(workspace, 'specs', 'fixture', 'spec.md'), text),
    ]);
    assert.ok(Buffer.byteLength(text) * 3 > 2 * 1024 * 1024);
    cliPreview = JSON.parse(execFileSync(binary, ['import', '-url', b, '-project', project, '-change', 'stage-cli', '-file', checklist,
      '-bundle', '-dry-run'], { env: { ...process.env, MANTIS_TOKEN: owner }, encoding: 'utf8' }));
    assert.equal(cliPreview.files.length, 4);
    assert.equal(cliPreview.tasks[0].key, '1.1');
  } finally {
    await rm(workspace, { recursive: true });
  }
  const afterPreview = await request(a, `/projects/${project}/snapshot`);
  assert.deepEqual(afterPreview, {...before, event_cursor: before.event_cursor + 1});
  const previewEvents = await request(b, `/projects/${project}/events?after=${before.event_cursor}`);
  assert.deepEqual(previewEvents.items.map(event => event.kind), ['plan_stage_started']);

  const apply = { project, change, import_id: preview.import_id, manifest_sha256: preview.manifest_sha256,
    expected_plan_version: preview.expected_plan_version };
  await request(b, '/documents/list', { project, change }, reader.token, 404);
  await request(b, '/openspec/import/apply', apply, reader.token, 403);
  const { expected_plan_version, ...withoutVersion } = apply;
  await request(b, '/openspec/import/apply', withoutVersion, owner, 400);
  assert.equal((await request(b, '/openspec/import/apply', { ...apply, manifest_sha256: '0'.repeat(64) }, owner, 409)).code, 'CONFLICT');
  const staleDraft = await request(b, '/openspec/import/preview', { ...stage.bundle, files, goal: 'Different proposal' });
  fixtureSQL(`ALTER TABLE mantis.plan_documents ADD CONSTRAINT fixture_no_checklist_publish
    CHECK (change_key<>'staged-plan' OR name<>'tasks.md');`);
  try {
    await request(b, '/openspec/import/apply', apply, owner, 500);
    assert.deepEqual(await request(a, `/projects/${project}/snapshot`), afterPreview);
    assert.equal(fixtureSQL(`SELECT count(*) FROM mantis.plan_documents WHERE tenant_id='${tenant}' AND change_key='staged-plan'`), '0');
  } finally {
    fixtureSQL('ALTER TABLE mantis.plan_documents DROP CONSTRAINT fixture_no_checklist_publish;');
  }
  fixtureSQL(`UPDATE mantis.plan_previews SET repository_id=NULL,source_commit=NULL WHERE tenant_id='${tenant}' AND id='${preview.import_id}';`);
  const planBefore = (await request(a, `/projects/${project}/changes/${change}/imports`)).find(item => item.import_id === preview.import_id);
  assert.equal(planBefore.repository_id, repository.id);
  assert.equal(planBefore.source_commit, commit);
  const [published, replay] = await Promise.all([
    request(b, '/openspec/import/apply', apply), tool(a, owner, 'apply_openspec', apply),
  ]);
  assert.equal(published.plan_version, 1);
  assert.equal(published.tasks.length, 1);
  assert.deepEqual(published.documents.map(doc => doc.name), ['design.md', 'tasks.md']);
  assert.deepEqual(replay, published);
  assert.deepEqual(await request(b, '/openspec/import/preview', { ...stage.bundle, files }), preview);
  const design = await tool(b, reader.token, 'get_document', { project, change, name: 'design.md' });
  assert.equal(Buffer.from(design.content, 'base64').toString(), files['design.md']);
  await request(b, '/documents/get', { project: 'other-project', change, name: 'design.md' }, reader.token, 403);
  assert.deepEqual(await request(a, '/documents/list', { project, change }, reader.token), published.documents);
  const history = await tool(a, owner, 'list_openspec_imports', { project, change });
  assert.equal(history.find(item => item.import_id === preview.import_id).published_version, 1);
  assert.equal((await request(b, '/openspec/import/apply', { ...apply, import_id: staleDraft.import_id,
    manifest_sha256: staleDraft.manifest_sha256 }, owner, 409)).code, 'VERSION_CONFLICT');
  const conflictPath = `/projects/${project}/changes/${change}/import-conflicts`;
  const conflicts = await tool(b, owner, 'list_openspec_import_conflicts', { project, change });
  assert.deepEqual(await request(a, conflictPath), conflicts);
  const staleConflict = conflicts.find(item => item.phase === 'apply' && item.code === 'VERSION_CONFLICT');
  assert.equal(staleConflict.source_id, staleDraft.import_id);
  assert.equal(fixtureSQL(`SELECT count(*) FROM mantis.plan_import_conflicts WHERE tenant_id='${tenant}' AND id='${staleConflict.id}'
    AND message='' AND substring(message_ciphertext FOR 4)=decode('4d484301','hex')`), '1');
  await tool(a, owner, 'review_openspec_import_conflict', { project, change, id: staleConflict.id });
  assert.ok(!(await request(b, conflictPath)).some(item => item.id === staleConflict.id));

  const modifiedFiles = { ...files, 'design.md': files['design.md'] + '\nUpdated design\n' };
  const modified = await request(b, '/openspec/import/preview', { ...stage.bundle, files: modifiedFiles });
  assert.equal(modified.expected_plan_version, 1);
  const later = await request(a, '/openspec/import/apply', { ...apply,
    import_id: modified.import_id, manifest_sha256: modified.manifest_sha256, expected_plan_version: modified.expected_plan_version });
  assert.equal(later.plan_version, 2);
  assert.equal(later.tasks[0].id, published.tasks[0].id);
  assert.deepEqual(later.documents.map(doc => [doc.name, doc.version]), [['design.md', 2], ['tasks.md', 1]]);
  assert.deepEqual(await request(b, '/documents/get', { project, change, name: 'design.md', version: 1 }, reader.token), design);
  assert.deepEqual(await request(b, '/openspec/import/apply', apply), published);
  assert.equal(fixtureSQL(`SELECT count(*) FROM mantis.plan_documents WHERE tenant_id='${tenant}' AND change_key='staged-plan'
    AND substring(content for 4)=decode('4d484301','hex') AND position(convert_to('Updated design','UTF8') in content)=0;`), '3');
  assert.equal((await request(b, `/projects/${project}/events?after=${before.event_cursor}`)).items.filter(item => item.kind === 'plan_imported').length, 2);

  const cliPublished = JSON.parse(execFileSync(binary, ['apply-import', '-url', a, '-project', project, '-change', 'stage-cli',
    '-import-id', cliPreview.import_id, '-manifest-sha256', cliPreview.manifest_sha256, '-plan-version', String(cliPreview.expected_plan_version)],
  { env: { ...process.env, MANTIS_TOKEN: owner }, encoding: 'utf8' }));
  assert.equal(cliPublished.documents.length, 4);

  const stale = { ...stage, bundle: { project, change: 'stale-stage', files: {} } };
  const obsolete = await request(a, '/openspec/stages', stale);
  await request(b, '/openspec/import', { project, change: 'stale-stage',
    entries: [{ key: '1.1', title: 'Fresh import', fingerprint: proof('Fresh import').sha256 }] });
  const staleRef = { project, change: 'stale-stage', stage_id: obsolete.stage_id };
  assert.equal((await request(a, '/openspec/stages/preview', staleRef, owner, 409)).code, 'VERSION_CONFLICT');
}

async function verifyWorkspaceWriteback(a, b, project, worker, reviewer) {
  const directory = await mkdtemp(join(tmpdir(), 'mantis-pg-writeback-'));
  try {
    const change = 'backfill';
    const remote = 'fixture.invalid/example/workspace';
    const path = `openspec/changes/${change}/tasks.md`;
    const file = join(directory, path);
    const section = 'Refunds';
    const title = '1.1 Update refund handling';
    const original = `## ${section}\r\n- [ ] ${title}\r\n- [ ] 1.2 Leave this task unchanged\r\n`;
    const digest = input => createHash('sha256').update(input).digest('hex');
    await mkdir(join(directory, 'openspec', 'changes', change), { recursive: true });
    await writeFile(file, original);
    execFileSync('git', ['init', '-q', directory]);
    execFileSync('git', ['-C', directory, 'remote', 'add', 'origin', `https://${remote}.git`]);
    const command = (operation, root, ...flags) => JSON.parse(execFileSync(binary, [operation, '-url', root, '-project', project, ...flags], {
      env: { ...process.env, MANTIS_TOKEN: owner }, encoding: 'utf8',
    }));
    const binding = command('link-repo', a, '-remote', `https://${remote}.git`);
    assert.equal(binding.remote, remote);
    assert.deepEqual(await tool(b, owner, 'link_repo', { project, remote: 'git@fixture.invalid:example/workspace.git' }), binding);
    assert.deepEqual(await tool(b, reviewer.token, 'list_repositories', { project }), [binding]);
    const importChecklist = root => command('import', root, '-change', change, '-file', file, '-repository', binding.id,
      '-sequential', '-goal', 'Test refund work');
    const imported = importChecklist(b);
    assert.deepEqual(imported.map(task => task.spec_key), ['1.1', '1.2']);
    const taskID = imported[0].id;
    assert.equal(imported[1].dependencies[0].id, taskID);
    const plan = await tool(a, reviewer.token, 'get_change', { project, change });
    assert.equal(plan.goal, 'Test refund work');
    assert.equal(plan.task_count, 2);
    assert.deepEqual(await request(b, `/projects/${project}/plans`, undefined, reviewer.token), [plan]);
    assert.deepEqual(await tool(b, reviewer.token, 'list_changes', { project }), [plan]);
    const claimed = await request(a, '/tasks/claim', { project, task_id: taskID, request_id: 'workspace-claim' }, worker.token);
    const handed = await tool(b, worker.token, 'handoff', { project, task_id: taskID, claim_token: claimed.claim_token,
      lease_generation: claimed.lease_generation, to_status: 'review', note: 'Ready for workspace testing', request_id: 'workspace-handoff' });
    await request(a, '/tasks/review', { project, task_id: taskID, verdict: 'approve',
      expected_submission_revision: handed.task.submission_revision, review_request_id: 'workspace-review' }, reviewer.token);
    const cli = (root, ...flags) => execFileSync(binary, ['sync', '-url', root, '-project', project, '-change', change, '-file', file, ...flags], {
      env: { ...process.env, MANTIS_TOKEN: owner }, encoding: 'utf8',
    });
    const preview = JSON.parse(cli(b, '-dry-run'));
    assert.equal(preview.changes.length, 1);
    assert.equal(await readFile(file, 'utf8'), original);
    const base = `/projects/${project}/changes/${change}`;
    const pending = await request(b, `${base}/pending`);
    assert.equal(pending.length, 1);
    assert.equal(pending[0].source.path, path);
    assert.equal(pending[0].source.source_sha256, digest(original));
    assert.deepEqual(await tool(a, owner, 'spec_sync_pending', { project, change }), pending);
    await request(a, `${base}/pending`, undefined, reviewer.token, 403);

    const changed = original.replace('refund handling', 'edited refund handling');
    await writeFile(file, changed);
    assert.throws(() => cli(a), /fingerprint|changed|no longer matches/i);
    assert.equal(await readFile(file, 'utf8'), changed);
    assert.deepEqual(await request(b, `${base}/pending`), pending);
    assert.equal((await request(b, `/projects/${project}/tasks/${taskID}`)).spec_sync_status, 'conflict');
    await writeFile(file, original);

    const acknowledgements = [];
    let relayError;
    const proxy = createServer(async (req, res) => {
      try {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const body = Buffer.concat(chunks);
        const ack = req.url === '/api/hub/v1/openspec/ack';
        if (ack) acknowledgements.push(JSON.parse(body));
        const upstream = await fetch((ack && acknowledgements.length === 1 ? a : b) + req.url, {
          method: req.method, headers: { authorization: req.headers.authorization, 'content-type': 'application/json' },
          body: req.method === 'GET' ? undefined : body, signal: AbortSignal.timeout(8000),
        });
        const payload = await upstream.text();
        if (ack && acknowledgements.length === 1) {
          assert.equal(upstream.status, 200);
          res.destroy();
          return;
        }
        res.writeHead(upstream.status, { 'content-type': 'application/json' }).end(payload);
      } catch (error) {
        relayError = error;
        res.destroy();
      }
    });
    proxy.listen(0, '127.0.0.1');
    await once(proxy, 'listening');
    try {
      const child = spawn(binary, ['sync', '-url', `http://127.0.0.1:${proxy.address().port}`, '-project', project, '-change', change, '-file', file], {
        env: { ...process.env, MANTIS_TOKEN: owner }, stdio: ['ignore', 'pipe', 'inherit'],
      });
      const chunks = [];
      child.stdout.on('data', chunk => chunks.push(chunk));
      const [status] = await once(child, 'close');
      if (relayError) throw relayError;
      assert.equal(status, 0);
      assert.deepEqual(JSON.parse(Buffer.concat(chunks)), { written: 1, acknowledged: 1 });
    } finally {
      await new Promise((resolve, reject) => proxy.close(error => error ? reject(error) : resolve()));
    }
    assert.equal(acknowledgements.length, 2);
    const report = acknowledgements[0];
    assert.deepEqual(acknowledgements[1], report);
    const expected = original.replace('- [ ] 1.1', '- [x] 1.1');
    assert.equal(await readFile(file, 'utf8'), expected);
    assert.equal(report.source_path, path);
    assert.equal(report.file_sha256, digest(expected));
    assert.deepEqual(await request(a, `${base}/pending`), []);
    const receipt = await request(b, `${base}/writeback-receipts/${report.confirmation_id}`);
    assert.equal(receipt.outcome, 'confirmed');
    assert.deepEqual(receipt.tasks, pending);
    assert.equal(receipt.file_sha256, report.file_sha256);
    assert.equal(await tool(b, owner, 'mark_spec_synced', report), 1);
    await request(b, `${base}/writeback-receipts/${report.confirmation_id}`, undefined, reviewer.token, 403);
    assert.equal((await request(b, '/openspec/ack', { ...report, file_sha256: digest(original) }, owner, 409)).code, 'CONFLICT');
    assert.equal((await request(b, '/openspec/ack', { ...report, confirmation_id: 'wrong-source',
      source_path: report.source_path + '.other' }, owner, 409)).code, 'CONFLICT');
    assert.equal((await request(b, `/projects/${project}/events`)).items.filter(event => event.kind === 'spec_synced').length, 1);
    const reimported = importChecklist(a);
    assert.deepEqual(reimported.map(task => task.id), imported.map(task => task.id));
    assert.equal(reimported[0].status, 'done');
    assert.equal(reimported[1].dependencies[0].satisfied, true);

    const beforeAlternate = await request(a, `/projects/${project}/snapshot`);
    const alternate = command('link-repo', b, '-remote', 'https://fixture.invalid/example/alternate.git');
    const newEvents = await request(a, `/projects/${project}/events?after=${beforeAlternate.event_cursor}`);
    assert.deepEqual(newEvents.items.map(event => event.kind), ['repository_linked']);
    const beforeRejected = await request(a, `/projects/${project}/snapshot`);
    assert.throws(() => command('import', a, '-change', change, '-file', file, '-repository', binding.id), /dependencies changed/i);
    await writeFile(file, expected.replace('Leave this task unchanged', 'Replace checklist content'));
    assert.throws(() => importChecklist(a), /Checklist text changed/i);
    await writeFile(file, expected.replace('- [ ] 1.2 Leave this task unchanged', '- [ ] 1.3 Staged but rolled back'));
    assert.throws(() => importChecklist(a), /omitted existing tasks/i);
    await writeFile(file, expected);
    const wrongBinding = { project, change, repository_id: alternate.id, source_sha256: digest(expected),
      entries: [{ key: '1.1', title, fingerprint: digest(section + '\x00' + title), done: true }] };
    assert.equal((await request(a, '/openspec/import', wrongBinding, owner, 409)).code, 'CONFLICT');
    await request(b, '/openspec/import', wrongBinding, reviewer.token, 403);
    assert.deepEqual(await request(b, `/projects/${project}/snapshot`), beforeRejected);

    const unbound = command('import', a, '-change', 'standalone', '-file', file);
    assert.equal(unbound[0].status, 'done');
    await request(b, '/tasks/create', { project, change: 'standalone', request_id: 'standalone-manual', title: 'Manual follow-up' });
    assert.equal((await tool(a, reviewer.token, 'get_change', { project, change: 'standalone' })).task_count, 3);
    assert.deepEqual(await request(b, `/projects/${project}/changes/standalone/pending`), []);
  } finally {
    await rm(directory, { recursive: true });
  }
}

try {
  const legacyDraft = { project: 'legacy', title: 'Created by the prior runtime', request_id: 'legacy-single', labels: ['z', 'a', 'z'] };
  let previousTask;
  if (legacyBinary) {
    const previous = await start('runtime-legacy', tenant, owner, legacyBinary);
    await request(previous, '/projects', { id: legacyDraft.project });
    previousTask = await request(previous, '/tasks/create', legacyDraft);
    fixtureSQL(`INSERT INTO mantis.plan_import_conflicts(tenant_id,project_id,change_key,id,phase,source_id,code,message,last_seen)
      VALUES('${tenant}','legacy','archived-plan','legacy-conflict','apply','','CONFLICT','Legacy diagnostic preserved',statement_timestamp())`);
  }
  const [a, b] = await Promise.all([start('runtime-a'), start('runtime-b')]);
  const identity = await request(a, '/storage/identity');
  assert.equal(identity.engine, 'postgres');
  assert.equal(identity.schema_version, identity.target_version);
  const project = 'demo';
  await request(a, '/projects', { id: project, deps_unblock_on: 'done' });
  await verifyTaskEdits(a, b);
  await verifyLeaseReleaseAndNotes(a, b);
  await verifyBatchReviews(a, b);
  await verifyAgentSession(a, b);
  await verifyTaskCheckpointHistory(a, b);
  const webDir = process.env.MANTIS_VERIFY_POSTGRES_WEB_DIR;
  const isolation = await verifyTenantIsolation({ start, tenant, request, tool, mcpCall, connectEvents, webDir });
  if (webDir) await verifyAgentConnectionWizard(webDir);
  const branchRepository = await verifyBranchInventory(a, b);
  const graphRef = await verifyRepositoryGraphs({ a, b, binary, tenant, owner, request, tool, fixtureSQL });
  if (process.env.MANTIS_VERIFY_CODEGRAPH === '1') {
    await verifyCodeGraphCLI({ a, b, binary, owner, request, tool });
  }
  assert.ok((await request(b, '/projects')).some(entry => entry.id === project));
  if (previousTask) {
    assert.deepEqual(await request(a, '/tasks/create', legacyDraft), previousTask);
    const { project, request_id, ...draft } = legacyDraft;
    assert.deepEqual(await tool(b, owner, 'create_tasks', { project, request_id, tasks: [{ ref: 'task', ...draft }] }), {
      tasks: [{ ref: 'task', task: previousTask }],
    });
    assert.equal((await request(a, '/projects/legacy/events')).items.length, 1);
    const [legacyConflict] = await request(a, '/projects/legacy/changes/archived-plan/import-conflicts');
    assert.equal(legacyConflict.message, 'Legacy diagnostic preserved');
    assert.equal(fixtureSQL(`SELECT count(*) FROM mantis.plan_import_conflicts WHERE tenant_id='${tenant}' AND id='legacy-conflict'
      AND message_ciphertext IS NULL`), '1');
  }
  const [workerA, workerB, reader] = await Promise.all([
    request(a, '/agents', { project, name: 'Worker A', scope: 'write' }),
    request(b, '/agents', { project, name: 'Worker B', scope: 'write' }),
    request(a, '/agents', { project, name: 'Read only', scope: 'read' }),
  ]);
  const projectPath = '/projects/' + project;
  const initialSnapshot = await request(b, projectPath + '/snapshot', undefined, reader.token);
  assert.deepEqual(initialSnapshot.tasks, []);
  const live = await connectEvents(b, project, reader.token, initialSnapshot.event_cursor);
  const create = { project, title: 'Process protected work', description: 'Round trip through the team runtime.', request_id: 'add-work' };
  const task = await request(a, '/tasks/create', create);
  const { value: createdEvent } = await live.next();
  assert.equal(createdEvent.kind, 'task_created');
  assert.equal(createdEvent.task_id, task.id);
  await live.return();
  assert.deepEqual(await request(b, '/tasks/create', create), task);
  await request(b, '/tasks/create', { ...create, title: 'Different request payload' }, owner, 409);
  await request(a, '/tasks/claim', { project, task_id: task.id }, reader.token, 403);
  const claims = await Promise.all([
    tool(a, workerA.token, 'next_task', { project, request_id: 'claim-a' }),
    tool(b, workerB.token, 'next_task', { project, request_id: 'claim-b' }),
  ]);
  assert.equal(claims.filter(Boolean).length, 1);
  const winner = claims[0] ? workerA : workerB;
  const claim = claims.find(Boolean);
  assert.equal(claim.id, task.id);
  const replay = await tool(b, winner.token, 'next_task', { project, request_id: claims[0] ? 'claim-a' : 'claim-b' });
  assert.ok(replay.claim_token === claim.claim_token && replay.lease_generation === claim.lease_generation);
  const detail = await request(b, `/projects/${project}/tasks/${task.id}`, undefined, reader.token);
  assert.equal(detail.claimed_by, winner.agent_id);
  assert.equal(detail.description, create.description);
  const lease = { project, task_id: task.id, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  const renewed = await request(b, '/tasks/heartbeat', { ...lease, progress: 'Validated implementation' }, winner.token);
  assert.equal(renewed.status, 'doing');
  assert.equal(renewed.lease_generation, claim.lease_generation);
  const checkpoint = await tool(a, winner.token, 'save_snapshot', { ...lease, snapshot: { next_step: 'Run the pending integration checks' } });
  assert.equal(checkpoint.snapshot.next_step, 'Run the pending integration checks');
  const { recovery_token } = await request(a, '/tasks/resume/prepare', { project, task_id: task.id, lease_generation: claim.lease_generation }, winner.token);
  const resumed = await tool(b, winner.token, 'resume_task', { project, task_id: task.id, recovery_token });
  assert.equal(resumed.lease_generation, claim.lease_generation + 1);
  assert.equal(resumed.attempt, claim.attempt);
  assert.equal(resumed.snapshot.next_step, checkpoint.snapshot.next_step);
  assert.equal((await request(a, '/tasks/heartbeat', lease, winner.token, 409)).code, 'LEASE_LOST');
  const handoff = await tool(a, winner.token, 'handoff', { ...lease, claim_token: resumed.claim_token, lease_generation: resumed.lease_generation,
    to_status: 'review', note: 'Ready for independent review', request_id: 'handoff' });
  assert.equal(handoff.task.status, 'review');
  const reviewer = await request(a, '/reviewers', { project, name: 'Independent Reviewer' });
  await request(b, '/tasks/claim', { project, task_id: task.id }, reviewer.token, 403);
  const completed = await request(b, '/tasks/review', { project, task_id: task.id, verdict: 'approve',
    expected_submission_revision: handoff.task.submission_revision, review_request_id: 'approve' }, reviewer.token);
  assert.equal(completed.status, 'done');
  const afterCreate = await request(b, `${projectPath}/events?after=${createdEvent.cursor}`, undefined, reader.token);
  assert.ok(afterCreate.items.length > 1);
  const resumedStream = await connectEvents(a, project, reader.token, createdEvent.cursor);
  for (const event of afterCreate.items) assert.deepEqual((await resumedStream.next()).value, event);
  const finishedSnapshot = await request(a, projectPath + '/snapshot', undefined, reader.token);
  assert.equal(finishedSnapshot.event_cursor, afterCreate.next_cursor);
  assert.equal(finishedSnapshot.tasks[0].status, 'done');
  assert.deepEqual(await request(b, `${projectPath}/audit?after=${createdEvent.cursor}`), afterCreate);
  await request(b, `${projectPath}/audit`, undefined, reader.token, 403);
  const future = await request(a, `${projectPath}/events/stream?after=${afterCreate.next_cursor + 1}`, undefined, reader.token, 409);
  assert.equal(future.code, 'CURSOR_RESET');
  await request(b, '/projects', { id: 'other-project', deps_unblock_on: 'done' });
  await request(a, '/projects/other-project/events', undefined, reader.token, 403);
  await request(b, '/agents/' + reader.agent_id, undefined, owner, 200, 'DELETE');
  assert.equal((await resumedStream.next()).done, true, 'an open stream must close after cross-instance revocation');
  const revocation = await request(a, projectPath + '/events?after=' + finishedSnapshot.event_cursor);
  assert.deepEqual(revocation.items.map(({ actor, kind, status }) => [actor, kind, status]),
    [[reader.agent_id, 'agent_revoked', 'disabled']]);

  const eventCount = 205;
  const inserted = new Set();
  for (let i = 0; i < eventCount; i += 8) {
    const batch = await Promise.all(Array.from({ length: Math.min(8, eventCount - i) }, (_, j) => request(j % 2 ? a : b, '/tasks/create', {
      project: 'other-project', title: `Pagination task ${i + j}`, request_id: `pagination-${i + j}`,
    })));
    for (const entry of batch) inserted.add(entry.id);
  }
  const firstPage = await request(a, '/projects/other-project/events');
  const secondPage = await request(b, '/projects/other-project/events?after=' + firstPage.next_cursor);
  assert.equal(firstPage.items.length, 200);
  assert.equal(secondPage.items.length, 5);
  const paged = [...firstPage.items, ...secondPage.items];
  assert.deepEqual(paged.map(event => event.cursor), Array.from({ length: eventCount }, (_, i) => i + 1));
  assert.deepEqual(new Set(paged.map(event => event.task_id)), inserted);
  assert.equal(secondPage.next_cursor, eventCount);

  const dependent = await request(b, '/tasks/create', { project, title: 'Follow-up work', request_id: 'add-dependent', depends_on: [task.id] });
  const dependencySnapshot = await request(a, projectPath + '/snapshot');
  const publishedDependency = dependencySnapshot.tasks.find(current => current.id === dependent.id).dependencies[0];
  assert.equal(publishedDependency.id, task.id);
  assert.equal(publishedDependency.satisfied, true);
  assert.equal(dependencySnapshot.event_cursor, revocation.next_cursor + 1);

  const batch = { project, request_id: 'batch-transport', tasks: [
    { ref: 'follow', title: 'Forward reference', depends_on_refs: ['first', 'first'], depends_on: [dependent.id] },
    { ref: 'first', title: 'Prerequisite' },
  ] };
  const batchResult = await tool(a, workerB.token, 'create_tasks', batch);
  const [follow, first] = batchResult.tasks;
  assert.equal(follow.ref, 'follow');
  assert.deepEqual(new Set(follow.task.dependencies.map(entry => entry.id)), new Set([dependent.id, first.task.id]));
  assert.deepEqual(await request(b, '/tasks/create-batch', batch, workerB.token), batchResult);
  await request(b, '/tasks/create-batch', { ...batch, tasks: [...batch.tasks].reverse() }, workerB.token, 409);
  await request(a, '/tasks/create-batch', { ...batch, request_id: 'wrong-project', tasks: [
    { ref: 'staged', title: 'Rollback candidate' },
    { ref: 'foreign', title: 'Foreign dependency', depends_on: [firstPage.items[0].task_id] },
  ] }, workerB.token, 404);
  await request(a, '/tasks/create-batch', { ...batch, request_id: 'wrong-project', tasks: [{ ref: 'retry', title: 'Retry after rollback' }] }, workerB.token);
  const batchEvents = await request(b, `${projectPath}/events?after=${dependencySnapshot.event_cursor}`);
  assert.deepEqual(batchEvents.items.map(item => item.kind), ['task_created', 'task_created', 'task_created']);
  assert.equal((await request(b, projectPath + '/snapshot')).tasks.length, dependencySnapshot.tasks.length + 3);

  const interrupted = { project, request_id: 'batch-interrupted', tasks: [
    { ref: 'first', title: 'Uncommitted first task' },
    { ref: 'second', title: 'Uncommitted dependent', depends_on_refs: ['first'] },
  ] };
  fixtureSQL(`
    CREATE FUNCTION mantis.fixture_stop_batch_transaction() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      PERFORM pg_terminate_backend(pg_backend_pid());
      RETURN NEW;
    END $$;
    CREATE TRIGGER fixture_stop_batch_transaction BEFORE INSERT ON mantis.command_receipts
    FOR EACH ROW WHEN (NEW.kind = 'create-task' AND NEW.request_id = 'batch-interrupted')
    EXECUTE FUNCTION mantis.fixture_stop_batch_transaction();
  `);
  try {
    await request(a, '/tasks/create-batch', interrupted, workerB.token, 500);
    assert.deepEqual(await request(b, `${projectPath}/events?after=${batchEvents.next_cursor}`), {
      items: [], next_cursor: batchEvents.next_cursor,
    });
    assert.equal((await request(b, projectPath + '/snapshot')).tasks.length, dependencySnapshot.tasks.length + 3);
  } finally {
    fixtureSQL(`
      DROP TRIGGER fixture_stop_batch_transaction ON mantis.command_receipts;
      DROP FUNCTION mantis.fixture_stop_batch_transaction();
    `);
  }
  const [retried, replayed] = await Promise.all([
    request(a, '/tasks/create-batch', interrupted, workerB.token),
    request(b, '/tasks/create-batch', interrupted, workerB.token),
  ]);
  assert.deepEqual(retried, replayed);
  assert.equal((await request(b, `${projectPath}/events?after=${batchEvents.next_cursor}`)).items.length, 2);
  await request(a, '/agents/' + winner.agent_id, undefined, owner, 200, 'DELETE');
  await request(b, '/projects/demo/tasks', undefined, winner.token, 401);
  await assert.rejects(start('runtime-wrong-owner', tenant, randomBytes(32).toString('hex')), /Owner credential does not match this tenant/);
  const otherOwner = randomBytes(32).toString('hex');
  const other = await start('runtime-other', tenant + '-isolated', otherOwner);
  await verifyPostgresRegistration({ a, b, other, owner, otherOwner, request, sendRequest, tool, fixtureSQL,
    startReaper: () => start('registration-reaper', tenant, owner, binary, undefined, undefined, {}, ['-reap-interval', '100ms']) });
  await verifyPostgresCredentials({ a, b, other, owner, otherOwner, request, connectEvents, fixtureSQL });
  await request(other, '/projects', { id: project, deps_unblock_on: 'done' }, otherOwner);
  assert.deepEqual(await request(other, '/projects/demo/tasks', undefined, otherOwner), []);
  assert.deepEqual(await request(other, '/projects/demo/events', undefined, otherOwner), { items: [], next_cursor: 0 });
  await request(other, '/projects/demo/tasks', undefined, reviewer.token, 401);
  await request(other, '/projects', { id: branchRepository.project }, otherOwner);
  const duplicateRepo = await request(other, '/repositories', { project: branchRepository.project, remote: branchFixtureRemote }, otherOwner);
  assert.equal(duplicateRepo.id, branchRepository.id);
  const otherBranches = await request(other, `/projects/${duplicateRepo.project}/repositories/${duplicateRepo.id}/branches`, undefined, otherOwner);
  assert.equal(otherBranches.version, 0);
  assert.deepEqual(otherBranches.branches, []);
  const target = { project, base_url: 'https://runner-fixture.invalid', platform_project: 'sandbox', workflow_id: 'workflow', runner_id: 'runner', enabled: true };
  const binding = await request(a, '/dispatches/bindings', target);
  assert.equal(binding.version, 1);
  assert.deepEqual(await request(b, '/dispatches/bindings', target), binding);
  await request(b, '/dispatches/bindings', target, reviewer.token, 403);
  const updatedBinding = await request(b, '/dispatches/bindings', { ...target, runner_id: 'runner-b' });
  assert.equal(updatedBinding.id, binding.id);
  assert.equal(updatedBinding.version, 2);
  const writer = await request(a, '/agents', { project, name: 'Workspace writer', scope: 'write' });
  await verifyWorkspaceWriteback(a, b, project, writer, reviewer);
  await verifyStagedPlan(a, b, project, reviewer);
  await verifyPostgresBackup(a, graphRef);
  const binarySHA256 = createHash('sha256').update(await readFile(binary)).digest('hex');
  const contract = spawn(process.execPath, [fileURLToPath(new URL('./storage-contract.mjs', import.meta.url)), '--endpoints', a, b], {
    env: { ...process.env, MANTIS_CONTRACT_ENGINE: 'postgres', MANTIS_CONTRACT_TOPOLOGY: 'postgres-tls-two-process-one-host',
      MANTIS_CONTRACT_OWNER_TOKEN: owner, MANTIS_CONTRACT_BINARY_SHA256: binarySHA256 },
    stdio: 'inherit',
  });
  const [contractStatus] = await once(contract, 'exit');
  assert.equal(contractStatus, 0, 'the shared storage contract must pass against two real PostgreSQL Hub processes');
  console.log(JSON.stringify({ engine: identity.engine, version: identity.engine_version, schema: identity.schema_version,
    postgres_hub_processes: children.length, concurrent_claim_winners: 1, checkpoint_recovered: true, old_lease_rejected: true,
    reviewed_status: completed.status, revoked_token_denied: true, tenant_isolation: true, isolation,
    snapshot_cursor: finishedSnapshot.event_cursor, sse_replayed_events: afterCreate.items.length, revoked_stream_closed: true,
    event_pages: [firstPage.items.length, secondPage.items.length], snapshot_dependencies: true,
    batch_cross_transport_replay: true, batch_partial_rollback: true, batch_interrupted_before_receipt: true,
    task_edit_concurrent_winners: 1, task_edit_receipt_replayed: true, task_reorder_claim_respected: true,
    task_dependency_override_reimport_preserved: true,
    task_note_lease_renewed: true, task_release_receipts_replayed: true, task_force_release_version_fenced: true,
    released_task_context_recovered: true, batch_review_cross_transport_replay: true, batch_review_partial_results: true,
    legacy_review_receipt_compatible: true,
    whoami_rest_mcp_verified: true, mcp_session_stdio_verified: true, mcp_session_project_fence_verified: true,
    checkpoint_version_pagination_verified: true, checkpoint_history_atomic_rollback_verified: true, checkpoint_concurrent_writes_verified: true,
    checkpoint_stdio_verified: true,
    postgres_backup_restore_verified: true, postgres_restore_pending_review_verified: true, postgres_restore_graph_verified: true,
    ...(runtimeRestoreDSN && { postgres_split_roles_runtime_backup_restore_verified: true }),
    registration_single_issuance_verified: true, registration_atomic_rollback_verified: true,
    registration_tenant_and_project_isolation_verified: true, registration_scheduled_expiry_verified: true,
    registration_restored_before_approval_verified: true,
    credential_grace_and_renewal_verified: true, credential_audit_rollback_verified: true,
    ...(webDir && { postgres_mcp_wizard_browser_verified: true }),
    workspace_writeback_replayed: true, checklist_imported_through_cli: true, staged_preview_replayed: true,
    staged_cli_bundle_over_two_mib: true, stale_stage_rejected: true, encrypted_stage_and_preview_verified: true,
    plan_apply_replayed: true, plan_apply_rollback_verified: true, plan_conflict_reviewed: true, published_document_versions_verified: true,
    runner_binding_revision_verified: true, branch_inventory_verified: true, ref_revocation_verified: true, branch_tenant_isolation_verified: true,
    ...(previousTask && { previous_binary_receipt_replayed: true }) }));
} finally {
  await Promise.all(children.map(child => {
    if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
    const done = once(child, 'exit');
    child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 6000);
    return done.finally(() => clearTimeout(timer));
  }));
}
