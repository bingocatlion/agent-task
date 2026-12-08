// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, createHmac, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { copyFile, cp, mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { promisify } from 'node:util';
import { verifyCodeGraphCLI } from './postgres-graph.mjs';
import { verifyReturnActivation } from './postgres-return-activation.mjs';

const [program] = process.argv.slice(2);
assert.ok(program, 'Usage: node e2e/mantis/postgres-cutover.mjs HUB_BINARY');
const binary = resolve(program);
const migrationFiles = await readdir(new URL('../../mantis/hub/storage/postgres/migrations/', import.meta.url));
const expectedMigrationVersion = migrationFiles.filter(name => /^\d{3}_.+\.sql$/.test(name)).length;
const previousBinary = process.env.MANTIS_CUTOVER_PREVIOUS_BINARY;
const sourceBinary = previousBinary || binary;
const dsn = new URL(process.env.MANTIS_CUTOVER_POSTGRES_DSN);
assert.equal(dsn.hostname, '127.0.0.1');
assert.equal(dsn.pathname, '/mantis_test_cutover');
assert.equal(dsn.searchParams.get('sslmode'), 'verify-full');
const tenant = 'cutover-proof';
const env = {
  ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('MANTIS_'))),
  MANTIS_POSTGRES_DSN: dsn.href, MANTIS_TENANT_ID: tenant,
  MANTIS_OWNER_TOKEN: randomBytes(32).toString('hex'),
};
const exec = promisify(execFile);
const base = await mkdtemp(join(tmpdir(), 'mantis-target-cutover-'));
const db = join(base, 'source.sqlite');
const backup = join(base, 'backup');
const sourceKey = join(base, 'source-content-keys.json');
const wrongSourceKey = join(base, 'wrong-source-content-keys.json');
const wrongTargetKey = join(base, 'wrong-target-content-keys.json');
const returnKey = join(base, 'return-content-keys.json');
const wrongReturnKey = join(base, 'wrong-return-content-keys.json');
const replayFixture = process.env.MANTIS_CUTOVER_REPLAY_FIXTURE;
const targetKey = join(replayFixture ? dirname(replayFixture) : base, 'cutover-target-content-keys.json');
const targetGraphs = join(replayFixture ? dirname(replayFixture) : base, 'cutover-graphs');
const retainedTargetKey = randomBytes(32);
const writeKeyring = async (path, active, retained = {}) =>
  writeFile(path, JSON.stringify({ active, keys: { ...retained, [active]: randomBytes(32).toString('base64') } }), { flag: 'wx', mode: 0o600 });
await writeKeyring(sourceKey, 'source');
await writeKeyring(targetKey, 'target', { retired: retainedTargetKey.toString('base64') });
await writeKeyring(wrongSourceKey, 'source');
await writeKeyring(wrongTargetKey, 'target');
await writeKeyring(returnKey, 'sqlite-return');
await writeKeyring(wrongReturnKey, 'sqlite-return');
Object.assign(env, { MANTIS_CONTENT_KEY_FILE: targetKey, MANTIS_CUTOVER_SOURCE_KEY_FILE: sourceKey, MANTIS_GRAPH_BLOB_DIR: targetGraphs });
const runs = new Map();
const platform = createServer(async (req, res) => {
  const path = req.url.split('?')[0];
  const respond = (status, body) => res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(body));
  if (req.method === 'POST' && path === '/api/runs/dispatch') {
    let raw = '';
    for await (const chunk of req) raw += chunk;
    const { workflowId, projectId, runnerId, dispatchKey } = JSON.parse(raw);
    const run = {
      id: runs.size === 0 ? 'original-run' : 'native-return-run', workflowId, status: 'succeeded', dispatchSettled: true,
      executionContext: { executionRunnerId: runnerId, projectId },
      nodes: { implementation: { status: 'succeeded', output: runs.size === 0 ? 'Original Runner evidence' : 'Native return Runner evidence' } },
    };
    runs.set(dispatchKey, run);
    return respond(201, run);
  }
  const run = path.startsWith('/api/runs/by-dispatch-key/') ? runs.get(path.split('/').at(-1)) :
    [...runs.values()].find(item => path === '/api/runs/' + item.id);
  return run ? respond(200, run) : respond(404, { code: 'dispatch_not_found' });
}).listen(0, '127.0.0.1');
await once(platform, 'listening');
const platformURL = 'http://127.0.0.1:' + platform.address().port;
const child = spawn(sourceBinary, ['serve', '-driver', 'sqlite', '-db', db, '-listen', '127.0.0.1:0',
  '-loopforge-url', platformURL, '-print-address', '-parent-stdin'],
  { env: { ...env, MANTIS_CONTENT_KEY_FILE: sourceKey, MANTIS_LOOPFORGE_TOKEN: randomBytes(32).toString('hex') }, stdio: ['pipe', 'pipe', 'inherit'] });
child.stdin.on('error', () => {});
const exited = once(child, 'exit');
const lines = createInterface({ input: child.stdout });
const invoke = async (program, args) => JSON.parse((await exec(program, args, { env, timeout: 10000 })).stdout);
const cli = (...args) => invoke(binary, args);
const psql = new URL(dsn);
psql.searchParams.delete('pool_max_conns');
const sql = async query => (await exec('psql', [psql.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', query],
  { timeout: 5000 })).stdout.trim();

async function withHubRuntime(runtimeEnv, scenario, driverArgs = ['-driver', 'postgres']) {
  const runtime = spawn(binary, ['serve', ...driverArgs, '-listen', '127.0.0.1:0', '-loopforge-url', platformURL, '-print-address', '-parent-stdin'],
    { env: { ...runtimeEnv, MANTIS_LOOPFORGE_TOKEN: randomBytes(32).toString('hex') }, stdio: ['pipe', 'pipe', 'inherit'] });
  runtime.stdin.on('error', () => {});
  const exited = once(runtime, 'exit');
  const output = createInterface({ input: runtime.stdout });
  try {
    const [address] = await Promise.race([once(output, 'line', { signal: AbortSignal.timeout(8000) }), exited]);
    assert.match(String(address), /^127\.0\.0\.1:\d+$/);
    const request = async (path, body, token = runtimeEnv.MANTIS_OWNER_TOKEN, status = 200, method = body === undefined ? 'GET' : 'POST') => {
      const response = await fetch(`http://${address}/api/hub/v1${path}`, { method,
        headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' }, body: JSON.stringify(body),
        signal: AbortSignal.timeout(5000) });
      assert.equal(response.status, status, path);
      return response.json();
    };
    return await scenario(request, `http://${address}`);
  } finally {
    runtime.stdin.end();
    const timeout = setTimeout(() => runtime.kill(), 5000);
    await exited;
    clearTimeout(timeout);
    output.close();
  }
}

async function callMCP(address, token, id, method, params) {
  const response = await fetch(address + '/mcp', { method: 'POST',
    headers: { Authorization: 'Bearer ' + token, Accept: 'application/json, text/event-stream',
      'Content-Type': 'application/json', 'MCP-Protocol-Version': '2025-06-18' },
    body: JSON.stringify({ jsonrpc: '2.0', id, method, params }), signal: AbortSignal.timeout(5000) });
  assert.equal(response.status, 200, method);
  const reply = await response.json();
  assert.equal(reply.error, undefined);
  return reply.result;
}

try {
  const [address] = await Promise.race([once(lines, 'line', { signal: AbortSignal.timeout(8000) }), exited]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/);
  const api = async (path, body, bearer = env.MANTIS_OWNER_TOKEN, method = 'POST') => {
    const response = await fetch('http://' + address + '/api/hub/v1' + path, {
      method, headers: { ...(bearer && { Authorization: 'Bearer ' + bearer }), 'Content-Type': 'application/json' },
      body: JSON.stringify(body), signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200, path);
    return response.json();
  };
  await api('/projects', { id: 'demo', deps_unblock_on: 'done' });
  const agent = await api('/agents', { project: 'demo', name: 'Transfer Agent', scope: 'write' });
  const taskCommands = [];
  const originalCommand = async (path, input, changed) => {
    const response = await api(path, input, agent.token);
    taskCommands.push({ path, input, changed: { ...input, ...changed }, response });
    return response;
  };
  const legacyCreateInput = { project: 'demo', title: 'Migration task', labels: ['migration'], request_id: 'task' };
  const task = await api('/tasks/create', legacyCreateInput);
  const dependent = await originalCommand('/tasks/create', { project: 'demo', title: 'Dependent task', request_id: 'dependent',
    depends_on: [task.id] }, { title: 'Different task' });
  const independent = await api('/agents/' + agent.agent_id + '/credentials', { label: 'mcp', channel: 'mcp',
    permissions: [{ resource: 'task', resource_id: task.id, action: 'read', channel: 'mcp' }] });
  const emptyClaim = { project: 'demo', labels: ['later'], request_id: 'empty-claim' };
  assert.equal(await api('/tasks/next', emptyClaim, agent.token), null);
  const originalClaim = { project: 'demo', task_id: task.id, request_id: 'claim' };
  const lease = await api('/tasks/claim', originalClaim, agent.token);
  const oldTicket = await api('/tasks/resume/prepare', { project: 'demo', task_id: task.id, lease_generation: lease.lease_generation }, agent.token);
  const taskMemory = { project: 'demo', scope: 'task', task_id: task.id, key: 'cutover-task' };
  await api('/memory', { ...taskMemory, body: 'Cutover task handoff context',
    claim_token: lease.claim_token }, agent.token);
  await api('/tasks/snapshot', { project: 'demo', task_id: task.id, claim_token: lease.claim_token, lease_generation: lease.lease_generation,
    snapshot: { next_step: 'Original checkpoint', branch: 'review' } }, agent.token);
  const pendingRequest = { project: 'demo', task_id: task.id, claim_token: lease.claim_token, lease_generation: lease.lease_generation,
    to_status: 'review', note: 'Keep the review pending', snapshot: { next_step: 'Inspect evidence' }, request_id: 'handoff' };
  const pending = await api('/tasks/handoff', pendingRequest, agent.token);
  const repositoryRemote = 'https://fixture.invalid/team/cutover.git';
  const repo = await api('/repositories', { project: 'demo', remote: repositoryRemote });
  const hash = text => createHash('sha256').update(text).digest('hex');
  const pendingTaskLine = '1.1 Pending tasks.md writeback';
  const restoredChecklist = '- [ ] ' + pendingTaskLine + '\r\n- [ ] 1.2 Unrelated fixture item\r\n';
  const [approved] = await api('/openspec/import', { project: 'demo', change: 'cutover-writeback', repository_id: repo.id,
    source_sha256: hash(restoredChecklist), entries: [{ key: '1.1', title: pendingTaskLine, fingerprint: hash('\x00' + pendingTaskLine) }] });
  const followerCreateInput = { project: 'demo', title: 'Continuation task', labels: ['later'], request_id: 'follower' };
  const follower = await api('/tasks/create', followerCreateInput);
  const approvalLease = await api('/tasks/claim', { project: 'demo', task_id: approved.id, request_id: 'claim-writeback' }, agent.token);
  const nextHandoff = { project: 'demo', task_id: approved.id, claim_token: approvalLease.claim_token,
    lease_generation: approvalLease.lease_generation, to_status: 'review', note: 'Ready for writeback review',
    claim_next: true, request_id: 'submit-writeback' };
  const issuedNext = await api('/tasks/handoff', nextHandoff, agent.token);
  assert.equal(issuedNext.next?.id, follower.id);
  const emptyHandoff = { project: 'demo', task_id: follower.id, claim_token: issuedNext.next.claim_token,
    lease_generation: issuedNext.next.lease_generation, to_status: 'review', note: 'No further eligible task',
    claim_next: true, request_id: 'submit-follower' };
  const emptyNext = await api('/tasks/handoff', emptyHandoff, agent.token);
  assert.equal(emptyNext.next, null);
  const legacyHandoff = { ...nextHandoff, request_id: 'legacy-handoff-next' };
  const unresolvedHistoricalHandoff = { ...nextHandoff, request_id: 'pending-historical-handoff' };
  const postgresResolvedHandoff = { ...nextHandoff, request_id: 'pg-completed-historical-handoff' };
  const reviewer = await api('/reviewers', { project: 'demo', name: 'Original reviewer' });
  const query = { project: 'demo', task_id: approved.id, verdict: 'approve', expected_submission_revision: 1,
    review_request_id: 'approve-writeback' };
  const originalReview = await api('/tasks/review', query, reviewer.token);
  const nativeSource = await fetch('http://' + address + '/api/hub/v1/projects/demo/tasks/' + task.id, {
    headers: { Authorization: 'Bearer ' + agent.token }, signal: AbortSignal.timeout(5000),
  });
  assert.equal(nativeSource.status, 200);
  const originalDetail = await nativeSource.json();
  const runnerDraft = { ref: 'candidate', title: 'Original Runner task' };
  const runnerBatch = await originalCommand('/tasks/create-batch', { project: 'demo', request_id: 'runner-task', tasks: [runnerDraft] },
    { tasks: [{ ...runnerDraft, title: 'Different Runner task' }] });
  const runnerTask = runnerBatch.tasks[0].task;
  const edited = await originalCommand('/tasks/update', {
    project: 'demo', task_id: runnerTask.id, request_id: 'edit-runner', expected_version: runnerTask.version, title: 'Edited Runner task',
  }, { title: 'Different edit' });
  const linked = await originalCommand('/tasks/dependencies/add', {
    project: 'demo', task_id: runnerTask.id, request_id: 'add-dep', expected_version: edited.version, prerequisite_id: task.id,
  }, { prerequisite_id: approved.id });
  const unlinked = await originalCommand('/tasks/dependencies/remove', {
    project: 'demo', task_id: runnerTask.id, request_id: 'remove-dep', expected_version: linked.version, prerequisite_id: task.id,
  }, { prerequisite_id: approved.id });
  await originalCommand('/tasks/reorder', {
    project: 'demo', task_id: runnerTask.id, request_id: 'reorder-runner', expected_version: unlinked.version,
    anchor_id: dependent.id, expected_anchor_version: dependent.version, side: 'before',
  }, { side: 'after' });
  const releasedLease = await api('/tasks/claim', { project: 'demo', task_id: runnerTask.id, request_id: 'claim-release' }, agent.token);
  await originalCommand('/tasks/release', {
    project: 'demo', task_id: runnerTask.id, request_id: 'release-runner', claim_token: releasedLease.claim_token,
    lease_generation: releasedLease.lease_generation, reason: 'Return task before Runner dispatch',
  }, { reason: 'Different reason' });
  const bindingInput = {
    project: 'demo', base_url: platformURL, platform_project: 'execution-project', workflow_id: 'workflow',
    runner_id: 'original-runner', enabled: true,
  };
  const target = await api('/dispatches/bindings', bindingInput);
  const runnerRequest = {
    project: 'demo', task_id: runnerTask.id, request_id: 'original-dispatch', base_url: platformURL,
    platform_project: target.platform_project, workflow_id: target.workflow_id, binding_id: target.id, binding_version: target.version,
  };
  const runnerReceipt = await api('/dispatches/submit', runnerRequest, agent.token);
  assert.equal(runnerReceipt.status, 'succeeded');
  assert.equal(runnerReceipt.run_id, 'original-run');
  const sourceRunnerControl = { project: 'demo', request_id: runnerRequest.request_id, action: 'release',
    control_request_id: 'source-original-release' };
  const originalRunnerControl = previousBinary ? null : await api('/dispatches/reconcile', sourceRunnerControl);
  const sourceCancellation = { ...sourceRunnerControl, action: 'cancel', control_request_id: 'source-original-cancel' };
  const originalCancellation = previousBinary ? null : await api('/dispatches/reconcile', sourceCancellation);
  const replacement = await api('/dispatches/bindings', { ...bindingInput, runner_id: 'new-runner' });
  assert.equal(replacement.id, target.id);
  assert.equal(replacement.version, target.version + 1);
  const runnerViewPath = '/projects/demo/tasks/' + runnerTask.id + '/dispatch';
  const runnerViewResponse = await fetch('http://' + address + '/api/hub/v1' + runnerViewPath, {
    headers: { Authorization: 'Bearer ' + agent.token }, signal: AbortSignal.timeout(5000),
  });
  assert.equal(runnerViewResponse.status, 200);
  const originalRunnerView = await runnerViewResponse.json();
  assert.match(originalRunnerView.dispatch.evidence, /Original Runner evidence/);
  assert.equal(originalRunnerView.dispatch.runner_id, 'original-runner');
  assert.equal(originalRunnerView.targets[0].runner_id, 'new-runner');
  assert.equal(runs.size, 1);
  await api('/dispatches/auto-policy', { project: 'demo', binding_id: target.id, agent_id: agent.agent_id, enabled: true });
  const originalRunnerPolicy = await api('/dispatches/auto-policy', { project: 'demo', enabled: false });
  const source = new DatabaseSync(db);
  try {
    source.exec('PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON');
    // Emulate a receipt produced by a pre-SQL-021 writer after the backfill ran.
    source.exec(`BEGIN IMMEDIATE;
      INSERT INTO task_create_receipts(project,actor,request_id,fingerprint,response)
        SELECT project,principal,request_id,fingerprint,CAST(body AS TEXT) FROM command_receipts
        WHERE project='demo' AND kind='create-tasks' AND request_id='task';
      DELETE FROM command_receipts WHERE project='demo' AND kind='create-tasks' AND request_id='task';
      COMMIT;`);
    // SQL 002 rows already present when keyed dispatch columns were introduced have no target or key.
    const legacy = source.prepare(`INSERT INTO dispatches(project,request_id,fingerprint,task_id,attempt,agent_id,status,run_id)
      VALUES('demo',?,?,?,1,?,?,?)`);
    legacy.run('legacy-failed', hash('legacy-failed'), task.id, agent.agent_id, 'failed', 'old-run-failed');
    legacy.run('legacy-cancelled', hash('legacy-cancelled'), approved.id, agent.agent_id, 'cancelled', 'old-run-cancelled');
    source.prepare(`INSERT INTO handoff_requests(agent,request_id,fingerprint,response,wants_next,next_resolved)
      VALUES(?,?,?,?,1,1)`).run(agent.agent_id, legacyHandoff.request_id, hash(JSON.stringify(legacyHandoff)), JSON.stringify(issuedNext));
    source.prepare(`INSERT INTO handoff_requests(agent,request_id,fingerprint,response,wants_next,next_resolved)
      VALUES(?,?,?,?,1,0)`).run(agent.agent_id, unresolvedHistoricalHandoff.request_id, hash(JSON.stringify(unresolvedHistoricalHandoff)),
      JSON.stringify({ task: issuedNext.task, next: null }));
    source.prepare(`INSERT INTO handoff_requests(agent,request_id,fingerprint,response,wants_next,next_resolved)
      VALUES(?,?,?,?,1,0)`).run(agent.agent_id, postgresResolvedHandoff.request_id, hash(JSON.stringify(postgresResolvedHandoff)),
      JSON.stringify({ task: issuedNext.task, next: null }));
  } finally {
    source.close();
  }
  const listResponse = await fetch('http://' + address + '/api/hub/v1/projects/demo/dispatches', {
    headers: { Authorization: 'Bearer ' + agent.token }, signal: AbortSignal.timeout(5000),
  });
  assert.equal(listResponse.status, 200);
  const originalDispatchList = await listResponse.json();
  assert.equal(originalDispatchList.length, 3);
  const documents = [];
  const sourceDocumentWrites = [];
  for (const [scope, content] of [
    [{ name: 'operations.md' }, 'Document V1'],
    [{ name: 'operations.md' }, 'Document V2, 当前版本'],
    [{ change: 'cutover-writeback', name: 'review.md' }, 'Plan-scoped document'],
    [{ task_id: task.id, name: 'handoff.bin' }, Buffer.from([0, 255, 127, 0, 1])],
  ]) {
    const draft = { project: 'demo', ...scope, media_type: 'application/octet-stream',
      content: Buffer.from(content).toString('base64') };
    if (!previousBinary) draft.request_id = 'source-document-' + documents.length;
    const meta = await api('/documents', draft);
    if (draft.request_id) sourceDocumentWrites.push({ draft, meta });
    const input = { project: 'demo', ...scope, version: meta.version };
    documents.push({ input, response: await api('/documents/get', input, agent.token) });
  }
  const latestDocument = { project: 'demo', name: 'operations.md' };
  documents.push({ input: latestDocument, response: await api('/documents/get', latestDocument, agent.token) });
  const graphRef = { project: 'demo', repository_id: repo.id };
  const graphPath = '/projects/demo/repositories/' + repo.id;
  const [oldHead, branchHead, newHead, pendingHead] = ['a', 'b', 'c', 'd'].map(char => char.repeat(40));
  const profile = { indexer_version: 'cutover-fixture', index_config_sha256: 'e'.repeat(64) };
  const graphArtifact = (commit, name) => ({
    commit, ...profile, coverage: { scope: '.', files: 1, languages: ['Go'], unresolved: 0, exclusions: [] },
    nodes: [{ id: 'fixture', name: 'Fixture', kind: 'function', path: 'fixture.go', line: 1 },
      { id: 'callee', name, kind: 'function', path: 'fixture.go', line: 3 }],
    edges: [{ source: 'fixture', target: 'callee', kind: 'call' }],
  });
  const inventoryInput = (expected_version, mainHead) => ({
    ...graphRef, expected_version, default_branch: 'trunk', branches: [
      { name: 'trunk', commit: mainHead }, { name: 'feature/topic', commit: branchHead },
      { name: 'review', commit: oldHead }, { name: 'wip', commit: pendingHead },
    ],
  });
  const branchEndpoint = '/repositories/branches/sync';
  const originalObservation = { ...inventoryInput(0, oldHead), ...(!previousBinary && { request_id: 'source-branch-observation' }) };
  const prepare = (branch, expected_commit) => api('/graphs/builds', { ...graphRef, ...profile, branch, expected_commit });
  let sourceGraphPublication;
  const publish = async (branch, commit, name, requestID) => {
    const job = await prepare(branch, commit);
    const artifact = graphArtifact(commit, name);
    const path = graphPath + '/graphs/builds/' + job.id + '/publish';
    const input = { artifact, content_sha256: hash(JSON.stringify(artifact)), request_id: requestID };
    const response = await api(path, input);
    if (requestID) sourceGraphPublication = { path, input, response };
    return response;
  };
  const originalBranchReceipt = await api(branchEndpoint, originalObservation);
  const oldGraph = await publish('trunk', oldHead, 'Historical', previousBinary ? undefined : 'source-graph-publication');
  await publish('feature/topic', branchHead, 'Feature');
  assert.equal((await prepare('review', oldHead)).snapshot_id, oldGraph.snapshot.id);
  await api(branchEndpoint, inventoryInput(1, newHead));
  await publish('trunk', newHead, 'Baseline');
  assert.equal((await prepare('wip', pendingHead)).state, 'building');
  const policyEndpoint = '/repositories/ref-access';
  const sourcePolicy = { ...graphRef, expected_version: 0, mode: 'restricted',
    grants: { [agent.agent_id]: ['feature/topic'], [reviewer.agent_id]: ['trunk', 'review', 'wip'] },
    ...(!previousBinary && { request_id: 'source-ref-policy' }) };
  const sourcePolicyReceipt = await api(policyEndpoint, sourcePolicy);
  const graphChecks = [];
  const graphRead = async (path, role, input, status = 200) => {
    const bearer = role === 'agent' ? agent.token : reviewer.token;
    const response = await fetch('http://' + address + '/api/hub/v1' + path, {
      method: input ? 'POST' : 'GET', headers: { Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json' },
      body: input ? JSON.stringify(input) : undefined, signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, status, path);
    const body = status === 200 ? await response.json() : null;
    graphChecks.push({ path, role, input, status, response: body });
    return body;
  };
  const queryGraph = (role, scope, coordinate = {}, status) => graphRead('/graphs/query', role,
    { ...graphRef, ...coordinate, scope, symbol: 'Fixture', depth: 1 }, status);
  assert.equal((await graphRead(graphPath + '/branches', 'reviewer')).default_branch, 'trunk');
  assert.equal((await graphRead(graphPath + '/branches', 'agent')).branches.length, 1);
  assert.deepEqual((await queryGraph('reviewer', 'default')).nodes.map(n => n.name), ['Fixture', 'Baseline']);
  assert.deepEqual((await queryGraph('agent', 'branch', { branch: 'feature/topic' })).nodes.map(n => n.name), ['Fixture', 'Feature']);
  assert.deepEqual((await queryGraph('reviewer', 'commit', { commit: oldHead })).nodes.map(n => n.name), ['Fixture', 'Historical']);
  assert.equal((await queryGraph('agent', 'commit', { commit: oldHead })).status.state, 'not_indexed');
  await queryGraph('agent', 'default', {}, 403);
  assert.equal((await graphRead(graphPath + '/graphs/status?branch=wip', 'reviewer')).state, 'building');
  const planChange = 'cutover-plan';
  const planPath = '/projects/demo/changes/' + planChange;
  const planBundle = { project: 'demo', change: planChange, repository_id: repo.id, source_commit: newHead,
    goal: 'Plan migration fixture', files: { 'tasks.md': '# Tasks\n- [ ] 1.1 Continue the imported plan\n', 'design.md': '# Design V1\n' } };
  const publishPlan = async (bundle) => {
    const preview = await api('/openspec/import/preview', bundle);
    const input = { project: 'demo', change: planChange, import_id: preview.import_id, manifest_sha256: preview.manifest_sha256,
      expected_plan_version: preview.expected_plan_version };
    return { input, response: await api('/openspec/import/apply', input) };
  };
  const firstPlan = await publishPlan(planBundle);
  const publishedPlan = await publishPlan({ ...planBundle, files: { ...planBundle.files, 'design.md': '# Design V2\n' } });
  assert.equal(publishedPlan.response.plan_version, 2);
  const stagedPlan = async goal => {
    const bundle = { ...planBundle, goal, files: {} };
    const file_proofs = Object.fromEntries(Object.entries(planBundle.files).map(([name, body]) =>
      [name, { sha256: hash(body), size: Buffer.byteLength(body) }]));
    const input = { bundle, file_proofs };
    const { stage_id } = await api('/openspec/stages', input);
    const ref = { project: 'demo', change: planChange, stage_id };
    const upload = path => ({ ...ref, path, content_base64: Buffer.from(planBundle.files[path]).toString('base64') });
    await api('/openspec/stages/files', upload('tasks.md'));
    return { input, ref, remaining: upload('design.md') };
  };
  const completedStage = await stagedPlan('Imported reviewed candidate');
  await api('/openspec/stages/files', completedStage.remaining);
  const pendingPreview = await api('/openspec/stages/preview', completedStage.ref);
  assert.equal(pendingPreview.expected_plan_version, 2);
  const unfinishedStage = await stagedPlan('Imported unfinished stage');
  const ownerRead = async path => {
    const response = await fetch('http://' + address + '/api/hub/v1' + path, {
      headers: { Authorization: 'Bearer ' + env.MANTIS_OWNER_TOKEN }, signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200, path);
    return response.json();
  };
  const confirmedChange = 'cutover-written';
  const [writtenTask] = await api('/openspec/import', { project: 'demo', change: confirmedChange, repository_id: repo.id,
    source_sha256: hash('unchecked fixture'), entries: [{ key: '1.1', title: 'Already written', fingerprint: hash('written') }] });
  const writtenLease = await api('/tasks/claim', { project: 'demo', task_id: writtenTask.id, request_id: 'claim-written' }, agent.token);
  const usedTicket = await api('/tasks/resume/prepare', { project: 'demo', task_id: writtenTask.id, lease_generation: writtenLease.lease_generation }, agent.token);
  const resumedWritten = await api('/tasks/resume', { project: 'demo', task_id: writtenTask.id, recovery_token: usedTicket.recovery_token }, agent.token);
  assert.equal(resumedWritten.lease_generation, writtenLease.lease_generation + 1);
  const writtenHandoff = await api('/tasks/handoff', { project: 'demo', task_id: writtenTask.id, claim_token: resumedWritten.claim_token,
    lease_generation: resumedWritten.lease_generation, to_status: 'review', request_id: 'submit-written', note: 'Checklist reviewed' }, agent.token);
  const writtenReviewInput = { project: 'demo', task_id: writtenTask.id, verdict: 'approve',
    expected_submission_revision: writtenHandoff.task.submission_revision, review_request_id: 'review-written' };
  const writtenReview = await api('/tasks/review', writtenReviewInput, reviewer.token);
  const writebackChecks = [];
  const writeback = async (change, outcome, file, mismatches) => {
    const pendingPath = '/projects/demo/changes/' + change + '/pending';
    const tasks = await ownerRead(pendingPath);
    assert.equal(tasks.length, 1);
    const input = { project: 'demo', change, tasks, file_sha256: hash(file), confirmation_id: 'original-writeback',
      repository_id: tasks[0].source.repository_id, source_path: tasks[0].source.path, mismatches };
    const path = outcome === 'confirmed' ? '/openspec/ack' : '/openspec/conflict';
    const response = await api(path, input);
    const receiptPath = '/projects/demo/changes/' + change + '/writeback-receipts/' + input.confirmation_id;
    const record = await ownerRead(receiptPath);
    assert.equal(record.outcome, outcome);
    const pending = await ownerRead(pendingPath);
    assert.equal(pending.length, outcome === 'confirmed' ? 0 : 1);
    writebackChecks.push({ path, input, changed: { ...input, file_sha256: hash('different file') }, response,
      pending_path: pendingPath, pending, receipt_path: receiptPath, record });
  };
  await writeback('cutover-writeback', 'conflict', '- [ ] 1.1 Edited\n',
    [{ task_id: approved.id, reason: 'edited', line: 1, observed_fingerprint: hash('edited') }]);
  await writeback(confirmedChange, 'confirmed', '- [x] 1.1 Already written\n', []);
  const conflict = async (route, input) => {
    const response = await fetch('http://' + address + '/api/hub/v1' + route, {
      method: 'POST', headers: { Authorization: 'Bearer ' + env.MANTIS_OWNER_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify(input), signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 409);
  };
  const applyRoute = '/openspec/import/apply';
  if (!previousBinary) {
    await conflict(applyRoute, { ...publishedPlan.input, manifest_sha256: '0'.repeat(64) });
    assert.deepEqual(await ownerRead(planPath + '/import-conflicts'), []);
  }
  await conflict(applyRoute, { project: 'demo', change: planChange, import_id: pendingPreview.import_id,
    manifest_sha256: '0'.repeat(64), expected_plan_version: pendingPreview.expected_plan_version });
  const recordedConflict = (await ownerRead(planPath + '/import-conflicts'))[0];
  await api('/openspec/import/conflicts/review', { project: 'demo', change: planChange, id: recordedConflict.id });
  const secondCandidate = await api('/openspec/import/preview', { ...planBundle, goal: 'Second pending candidate for conflict review' });
  assert.notEqual(secondCandidate.import_id, pendingPreview.import_id);
  await conflict(applyRoute, { project: 'demo', change: planChange, import_id: secondCandidate.import_id,
    manifest_sha256: '0'.repeat(64), expected_plan_version: secondCandidate.expected_plan_version });
  if (!previousBinary) {
    const conflictSource = new DatabaseSync(db, { readOnly: true });
    try {
      assert.equal(conflictSource.prepare(`SELECT count(*) AS protected FROM bundle_import_conflicts WHERE project='demo'
        AND message='' AND substr(message_ciphertext,1,4)=x'4d484301'`).get().protected, 2);
    } finally {
      conflictSource.close();
    }
  }
  const planChecks = {
    owner: env.MANTIS_OWNER_TOKEN, history_path: planPath + '/imports', history: await ownerRead(planPath + '/imports'),
    conflict_path: planPath + '/import-conflicts', conflicts: await ownerRead(planPath + '/import-conflicts'),
    published: publishedPlan, completed_stage: { ...completedStage, preview: pendingPreview }, unfinished_stage: unfinishedStage,
    inline_pending: { ...planBundle, goal: 'Imported reviewed candidate' },
  };
  const documentCount = 4 + new Set([...firstPlan.response.documents, ...publishedPlan.response.documents]
    .map(doc => doc.name + ':' + doc.version)).size;
  const activeMemory = { project: 'demo', scope: 'project', key: 'cutover-active' };
  const deletedMemory = { ...activeMemory, key: 'cutover-deleted' };
  const privateMemory = { ...activeMemory, scope: 'agent', key: 'cutover-private' };
  const memoryReceipts = [];
  const memoryCommand = async (path, input, changed, role = 'owner') => {
    const bearer = role === 'agent' ? agent.token : env.MANTIS_OWNER_TOKEN;
    const response = await api(path, input, bearer);
    memoryReceipts.push({ path, input, ...(changed && { changed: { ...input, ...changed } }), response, role });
    return response;
  };
  const originalMemory = { ...activeMemory, body: 'Original memory version' };
  if (previousBinary) {
    await api('/memory', originalMemory);
  } else {
    await memoryCommand('/memory', { ...originalMemory, request_id: 'source-memory-write' }, { body: 'Changed original memory' });
  }
  await api('/memory', { ...activeMemory, body: 'Cutover memory beacon active', expected_version: 1 });
  await api('/memory', { ...deletedMemory, body: 'Cutover memory beacon deleted' }, agent.token);
  await memoryCommand('/memory/delete', { ...deletedMemory, expected_version: 1, request_id: 'cutover-delete-memory' },
    { expected_version: 2 }, 'agent');
  await api('/memory', { ...privateMemory, body: 'Cutover memory beacon private' }, agent.token);
  if (!previousBinary) {
    await memoryCommand('/memory/search/rebuild', { project: 'demo', request_id: 'source-memory-index-rebuild' });
  }
  const deletedOwnerMemory = { ...privateMemory, key: 'cutover-owner-deleted' };
  await api('/memory', { ...deletedOwnerMemory, body: 'Retired Owner notes' });
  await memoryCommand('/memory/delete', { ...deletedOwnerMemory, expected_version: 1, request_id: 'cutover-delete-owner-memory' },
    { expected_version: 2 });
  const file = { project: 'demo', machine: 'fixture-workstation', logical_path: 'AGENTS.md' };
  const portableBackup = { ...file, content: 'Original portable instructions', expected_version: 0 };
  if (previousBinary) {
    await api('/memory/files', portableBackup);
  } else {
    await memoryCommand('/memory/files', { ...portableBackup, request_id: 'source-file-backup' }, { content: 'Changed portable instructions' });
    await memoryCommand('/memory/files/retention', { project: file.project, apply: true, limit: 1, request_id: 'source-file-cleanup' }, { limit: 2 });
  }
  await api('/memory/files', { ...file, content: 'Current portable instructions', expected_version: 1 });
  if (!previousBinary) {
    await memoryCommand('/memory/files/pin', { ...file, version: 1, pinned: false, request_id: 'source-file-unpin' }, { pinned: true });
  }
  await api('/memory/files/pin', { ...file, version: 1, pinned: true });
  const offline = await memoryCommand('/memory/files/sync', { ...file, content: 'Stale offline draft',
    expected_version: 1, request_id: 'cutover-offline-memory' }, { content: 'Different offline draft' });
  assert.equal(offline.state, 'conflict');
  const fileConflict = { project: 'demo', conflict_id: offline.conflict_id };
  const rule_set = 'cutover-policy';
  const ruleFile = { rule_set, logical_path: 'delivery.md', body: 'Use {{ procedure }} for delivery.', template: true };
  await api('/rule-sets', { slug: rule_set, name: 'Transfer policy', default_vars: { procedure: 'review' } });
  const ruleGrant = { project: 'demo', agent_id: agent.agent_id, resource: 'rule_set', resource_id: rule_set,
    action: 'edit_draft', channel: 'rest', enabled: true, expected_version: 0 };
  await api('/rule-grants', ruleGrant, undefined, 'PUT');
  await api('/rule-sets/files', { ...ruleFile, expected_version: 0 }, agent.token, 'PUT');
  const releaseOne = { rule_set, expected_release: 0, request_id: 'cutover-rule-1', notes: 'Original project pin' };
  const originalRelease = await api('/rule-sets/releases', releaseOne);
  await api('/rule-sets/files', { rule_set, logical_path: 'delivery.md', target: 'codex', body: 'Inspect the migration label.',
    applies_to_labels: ['migration'], expected_version: 0 }, undefined, 'PUT');
  await api('/rule-sets/files', { rule_set, logical_path: 'review.md', target: 'cursor', body: 'Review the migration.',
    apply_mode: 'globs', globs: ['schema/*.go'], description: 'Review schema edits', expected_version: 0 }, undefined, 'PUT');
  await api('/rule-sets/releases', { rule_set, expected_release: 1, request_id: 'cutover-rule-2', notes: 'Released scoped rule' });
  const unpublished = await api('/rule-sets/files', { ...ruleFile, body: 'Unpublished local draft.', expected_version: 1 }, agent.token, 'PUT');
  assert.equal(unpublished.version, 2);
  await api('/rule-sets/bindings', { project: 'demo', rule_set, pinned_release: 1 }, undefined, 'PUT');
  await api('/rule-sets/bindings', { project: 'demo', rule_set, repository_id: repo.id, pinned_release: 2 }, undefined, 'PUT');
  await api('/rule-variables', { project: 'demo', name: 'Transfer project', variables: { procedure: 'verification' }, expected_revision: 0 },
    undefined, 'PUT');
  const ruleOverride = { project: 'demo', repository_id: repo.id, logical_path: 'delivery.md',
    target: 'codex', body: 'Repository-specific review.', expected_version: 0 };
  await api('/rule-overrides', ruleOverride, undefined, 'PUT');
  const ruleChecks = [];
  const verifyRule = async (method, path, input, role, status = 200) => {
    const bearer = { agent: agent.token, reviewer: reviewer.token, owner: env.MANTIS_OWNER_TOKEN }[role];
    const response = await fetch('http://' + address + '/api/hub/v1' + path, {
      method, headers: { Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json' },
      body: JSON.stringify(input), signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, status, path);
    const expected = status === 200 ? await response.json() : null;
    ruleChecks.push({ method, path, input, role, status, expected });
    return expected;
  };
  for (const project of ['legacy-pinned', 'legacy-following']) await api('/projects', { id: project });
  const legacySlug = 'legacy-cutover';
  const orderSlug = rule_set;
  const firstLegacyRule = await api('/rules', { slug: legacySlug, body: 'Original legacy policy.\x00Stored delimiter.' });
  await api('/rules', { slug: legacySlug, body: 'Current legacy policy.' });
  await api('/rules', { slug: orderSlug, body: 'Later legacy instruction.' });
  await api('/rules/bind', { project: 'legacy-pinned', slug: legacySlug, version: firstLegacyRule.version });
  await api('/rules/bind', { project: 'legacy-following', slug: legacySlug });
  await api('/rules/bind', { project: 'demo', slug: orderSlug, priority: 2 ** 35 });
  await api('/rules/bind', { project: 'demo', slug: legacySlug, version: firstLegacyRule.version, priority: -10 });
  assert.match((await verifyRule('POST', '/rules/resolve', { project: 'legacy-pinned' }, 'owner')).content, /Original legacy policy/);
  assert.match((await verifyRule('POST', '/rules/resolve', { project: 'legacy-following' }, 'owner')).content, /Current legacy policy/);
  const legacyIdentity = (await api('/whoami', undefined, agent.token, 'GET')).rule_versions;
  assert.deepEqual(legacyIdentity, [{ slug: legacySlug, version: 1 }, { slug: orderSlug, version: 1 }]);
  const ordinary = await verifyRule('POST', '/rules/resolve', { project: 'demo', target: 'codex' }, 'reviewer');
  assert.match(ordinary.content, /Use verification for delivery/);
  assert.match(ordinary.content, /Original legacy policy.[\s\S]*Later legacy instruction.[\s\S]*Use verification for delivery/);
  assert.doesNotMatch(ordinary.content, /Repository-specific|Inspect the migration/);
  const scoped = await verifyRule('POST', '/rules/resolve', { project: 'demo', repository_id: repo.id, task_id: task.id, target: 'codex' }, 'reviewer');
  assert.match(scoped.content, /Repository-specific review/);
  assert.match(scoped.content, /Inspect the migration label/);
  const cursorRules = await verifyRule('POST', '/rules/resolve',
    { project: 'demo', repository_id: repo.id, target: 'cursor', format: 'files' }, 'reviewer');
  assert.ok(cursorRules.files.some(file => file.filename.endsWith('.mdc') && file.content.includes('schema/*.go')));
  const ruleDraftPath = '/rule-sets/' + rule_set + '?project=demo&draft=true';
  await verifyRule('GET', ruleDraftPath, undefined, 'agent');
  await verifyRule('GET', ruleDraftPath, undefined, 'reviewer', 403);
  await verifyRule('GET', '/projects/demo/agents/' + agent.agent_id + '/rule-grants', undefined, 'owner');
  const workspace = { project: 'demo', repository_id: repo.id, machine: 'fixture-machine', target: 'codex', workspace_id: 'a'.repeat(64) };
  const current = await api('/rules/workspaces/status', workspace, agent.token);
  const syncRules = { ...workspace, manifest_digest: current.current_digest, request_id: 'cutover-rule-sync', expected_revision: 0 };
  const originalSync = await api('/rules/workspaces/sync', syncRules, agent.token);
  assert.equal(originalSync.revision, 1);
  assert.equal((await verifyRule('POST', '/rules/workspaces/status', workspace, 'agent')).state, 'current');
  const inboxPath = '/projects/demo/registrations';
  const invitationExpirations = [];
  const invite = async approval => {
    const invitation = await api('/agents/enrollment' + (approval ? '/approval' : ''), { project: 'demo', scope: 'read' });
    invitationExpirations.push(Date.parse(invitation.expires_at));
    return invitation;
  };
  const register = async name => {
    const { code } = await invite(true);
    const input = { code, name, proof: randomBytes(32).toString('hex') };
    const { registration_id } = await api('/agents/registrations', input, '');
    return { input, claim: { registration_id, proof: input.proof } };
  };
  const pendingRegistration = await register('Pending cutover registration');
  const rejectedRegistration = await register('Rejected cutover registration');
  const claimedRegistration = await register('Claimed cutover registration');
  const decide = (item, decision) => api(inboxPath + '/' + item.claim.registration_id + '/decision', { decision });
  await decide(rejectedRegistration, 'reject');
  await decide(claimedRegistration, 'approve');
  const registered = await api('/agents/registrations/claim', claimedRegistration.claim, '');
  assert.equal(registered.agent_id, claimedRegistration.claim.registration_id);
  const freshApproval = { code: (await invite(true)).code, name: 'Transferred approval code', proof: randomBytes(32).toString('hex') };
  const freshDirect = { code: (await invite(false)).code, name: 'Transferred direct code' };
  const spentDirect = { code: (await invite(false)).code, name: 'Already redeemed direct code' };
  const direct = await api('/agents/enroll', spentDirect, '');
  const enrollmentChecks = { inbox_path: inboxPath, inbox: await ownerRead(inboxPath), pending: pendingRegistration, rejected: rejectedRegistration.claim,
    claimed: claimedRegistration.claim, fresh_approval: freshApproval, fresh_direct: freshDirect, spent_direct: spentDirect,
    registered: { agent_id: registered.agent_id, token: registered.token }, direct: { agent_id: direct.agent_id, token: direct.token } };
  assert.deepEqual(enrollmentChecks.inbox.map(item => item.state).sort(), ['claimed', 'pending', 'rejected']);
  const reviewedFile = { ...file, logical_path: 'CLAUDE.md' };
  await api('/memory/files', { ...reviewedFile, content: 'Baseline reviewed instructions', expected_version: 0 });
  await api('/memory/files', { ...reviewedFile, content: 'Current reviewed instructions', expected_version: 1 });
  const reviewedDraft = await memoryCommand('/memory/files/sync', { ...reviewedFile, content: 'Reviewed offline draft',
    expected_version: 1, request_id: 'cutover-reviewed-memory' }, { expected_version: 2 });
  const reviewedConflict = { project: 'demo', conflict_id: reviewedDraft.conflict_id };
  const reviewedFileResult = await memoryCommand('/memory/files/conflicts/resolve', { ...reviewedConflict,
    expected_version: 2, resolution: 'incoming', request_id: 'cutover-resolved-memory' }, { resolution: 'current' });
  assert.equal(reviewedFileResult.head.version, 3);
  if (!previousBinary) {
    const retention = await memoryCommand('/knowledge/retention', {
      project: 'demo', apply: true, limit: 2, request_id: 'cutover-knowledge-retention',
    }, { limit: 3 });
    assert.deepEqual(retention, { project: 'demo', applied: true, file_versions: 0, graph_objects: 0 });
  }
  const memoryChecks = [];
  const memoryCheck = async (path, input, role, status = 200) => {
    const bearer = { owner: env.MANTIS_OWNER_TOKEN, agent: agent.token, reviewer: reviewer.token }[role];
    const response = await fetch('http://' + address + '/api/hub/v1' + path, {
      method: 'POST', headers: { Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json' },
      body: JSON.stringify(input), signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, status, path);
    memoryChecks.push({ path, input, role, status, response: status === 200 ? await response.json() : null });
  };
  await memoryCheck('/memory/get', { ...activeMemory, version: 1 }, 'reviewer');
  await memoryCheck('/memory/get', activeMemory, 'reviewer');
  await memoryCheck('/memory/get', taskMemory, 'reviewer');
  await memoryCheck('/memory/get', { ...deletedMemory, version: 1 }, 'reviewer', 404);
  await memoryCheck('/memory/get', privateMemory, 'agent');
  await memoryCheck('/memory/get', { ...privateMemory, owner: agent.agent_id }, 'reviewer', 403);
  await memoryCheck('/memory/search', { project: 'demo', scope: 'project', text: 'memory beacon' }, 'reviewer');
  await memoryCheck('/memory/files/get', { ...file, version: 1 }, 'owner');
  await memoryCheck('/memory/files/conflicts/get', fileConflict, 'owner');
  await memoryCheck('/memory/files/conflicts/get', reviewedConflict, 'owner');
  await memoryCheck('/memory/files/conflicts/get', fileConflict, 'reviewer', 403);
  await invoke(sourceBinary, ['db-cutover', 'freeze', '-db', db, '-id', 'target-proof', '-expected-epoch', '1']);
  const manifest = await invoke(sourceBinary, ['db-backup', '-driver', 'sqlite', '-db', db, '-out', backup]);
  const args = ['db-cutover', 'stage', '-backup', backup];
  assert.equal((await cli('db-cutover', 'target-status')).phase, 'unstaged');
  let prior;
  if (previousBinary) {
    prior = JSON.parse((await exec(previousBinary, args, { env, timeout: 10000 })).stdout);
    assert.equal(prior.copied.tasks, 7);
    assert.equal(prior.copied.runner_dispatches ?? prior.deferred.dispatches, 3);
    assert.equal(prior.copied.plan_documents ?? prior.deferred.documents, documentCount);
    assert.equal(prior.copied.repository_graph_snapshots ?? prior.deferred.repository_graph_snapshots, 3);
    assert.equal(prior.copied.plan_previews ?? prior.deferred.bundle_imports, 4);
    assert.deepEqual(await cli('db-cutover', 'target-status'), prior);
  } else {
    await exec(binary, ['init', '-driver', 'postgres'], { env, timeout: 10000 });
    await sql("INSERT INTO mantis.tenants(id) VALUES ('live-test-tenant')");
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }), error => /already holds a live tenant/.test(error.stderr));
    assert.equal(await sql("SELECT id FROM mantis.tenants"), 'live-test-tenant');
    await sql("DELETE FROM mantis.tenants WHERE id='live-test-tenant'");
    await sql(`CREATE FUNCTION mantis.fixture_reject_task_copy() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture injected failure'; END; $$;
      CREATE TRIGGER fixture_reject_task_copy BEFORE INSERT ON mantis.tasks FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_task_copy()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }), error => /copy tasks:.*SQLSTATE 23514/.test(error.stderr));
    assert.equal((await cli('db-cutover', 'target-status')).phase, 'unstaged');
    assert.equal(await sql("SELECT (SELECT count(*) FROM mantis.tenants) + (SELECT count(*) FROM mantis.agent_tokens)"), '0');
    await sql('DROP TRIGGER fixture_reject_task_copy ON mantis.tasks; DROP FUNCTION mantis.fixture_reject_task_copy()');
  }
  await exec(binary, ['init', '-driver', 'postgres'], { env, timeout: 10000 });
  const beforeRunnerCopy = await cli('db-cutover', 'target-status');
  if (prior?.target_id) assert.equal(beforeRunnerCopy.target_id, prior.target_id);
  if (!beforeRunnerCopy.copied?.runner_dispatches) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_runner_copy() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture injected Runner copy failure'; END; $$;
      CREATE TRIGGER fixture_reject_runner_copy BEFORE INSERT ON mantis.runner_dispatches
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_runner_copy()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }), error => /copy runner_dispatches:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql("SELECT (SELECT count(*) FROM mantis.runner_dispatches) + (SELECT count(*) FROM mantis.runner_bindings)"), '0');
    await sql('DROP TRIGGER fixture_reject_runner_copy ON mantis.runner_dispatches; DROP FUNCTION mantis.fixture_reject_runner_copy()');
  }
  if (!beforeRunnerCopy.copied?.cutover_handoff_receipts) {
    const newReceiptTable = beforeRunnerCopy.copied?.cutover_task_receipts ? 'cutover_handoff_receipts' : 'cutover_task_receipts';
    await sql(`CREATE FUNCTION mantis.fixture_reject_receipt_copy() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture injected receipt copy failure'; END; $$;
      CREATE TRIGGER fixture_reject_receipt_copy BEFORE INSERT ON mantis.${newReceiptTable}
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_receipt_copy()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => error.stderr.includes('copy ' + newReceiptTable + ':') && /SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql('SELECT COUNT(*) FROM mantis.' + newReceiptTable), '0');
    await sql(`DROP TRIGGER fixture_reject_receipt_copy ON mantis.${newReceiptTable}; DROP FUNCTION mantis.fixture_reject_receipt_copy()`);
  }
  if (!beforeRunnerCopy.copied?.memory_entries) {
    await assert.rejects(exec(binary, args, { env: { ...env, MANTIS_CUTOVER_SOURCE_KEY_FILE: wrongSourceKey }, timeout: 10000 }),
      error => /source content keyring does not match/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
  }
  assert.equal(await sql("SELECT count(*) FROM mantis.plan_documents"), String(beforeRunnerCopy.copied?.plan_documents ?? 0));
  if (!beforeRunnerCopy.copied?.plan_documents) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_document() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN IF NEW.version=2 THEN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected document insert failure'; END IF;
      RETURN NEW; END; $$;
      CREATE TRIGGER fixture_reject_document BEFORE INSERT ON mantis.plan_documents FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_document()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy protected documents:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql("SELECT (SELECT count(*) FROM mantis.plan_documents) + (SELECT count(*) FROM mantis.plan_content_keys)"), '0');
    await sql('DROP TRIGGER fixture_reject_document ON mantis.plan_documents; DROP FUNCTION mantis.fixture_reject_document()');
  }
  const objectDir = join(targetGraphs, 'repo_' + hash(tenant + '\x00demo\x00' + repo.id));
  await assert.rejects(exec(binary, args, { env: { ...env, MANTIS_GRAPH_BLOB_DIR: '' }, timeout: 10000 }),
    error => /MANTIS_GRAPH_BLOB_DIR/.test(error.stderr));
  if (!beforeRunnerCopy.copied?.repository_graph_snapshots) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_graph_pointer() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected graph pointer failure'; END; $$;
      CREATE TRIGGER fixture_reject_graph_pointer BEFORE INSERT ON mantis.repository_graph_targets
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_graph_pointer()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy repository_graph_targets:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql("SELECT count(*) FROM mantis.repository_graph_snapshots"), '0');
    assert.deepEqual(await readdir(objectDir), []);
    await sql('DROP TRIGGER fixture_reject_graph_pointer ON mantis.repository_graph_targets; DROP FUNCTION mantis.fixture_reject_graph_pointer()');
  }
  if (!beforeRunnerCopy.copied?.plan_stage_files) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_plan_stage_file() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected plan stage file failure'; END; $$;
    CREATE TRIGGER fixture_reject_plan_stage_file BEFORE INSERT ON mantis.plan_stage_files
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_plan_stage_file()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy plan_stage_files:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql('SELECT (SELECT count(*) FROM mantis.plan_previews) + (SELECT count(*) FROM mantis.plan_stages)'), '0');
    assert.equal(await sql("SELECT COALESCE(MAX(import_version),0) FROM mantis.plans WHERE change_key='cutover-plan'"),
      beforeRunnerCopy.phase === 'staged' ? '1' : '0');
    await sql('DROP TRIGGER fixture_reject_plan_stage_file ON mantis.plan_stage_files; DROP FUNCTION mantis.fixture_reject_plan_stage_file()');
  }
  if (!beforeRunnerCopy.copied?.memory_command_receipts) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_memory_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.kind='memory-file-resolve' THEN
      RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected memory receipt copy failure';
    END IF; RETURN NEW; END; $$;
    CREATE TRIGGER fixture_reject_memory_receipt BEFORE INSERT ON mantis.command_receipts
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_memory_receipt()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy memory_command_receipts:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql("SELECT count(*) FROM mantis.command_receipts WHERE kind LIKE 'memory-%' OR kind='knowledge-retention'"), '0');
    await sql('DROP TRIGGER fixture_reject_memory_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_reject_memory_receipt()');
  }
  if (!beforeRunnerCopy.copied?.writeback_receipts) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_checklist_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.kind='writeback:cutover-written' THEN
      RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected checklist confirmation failure';
    END IF; RETURN NEW; END; $$;
    CREATE TRIGGER fixture_reject_checklist_confirmation BEFORE INSERT ON mantis.command_receipts
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_checklist_confirmation()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy writeback_receipts:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql("SELECT count(*) FROM mantis.command_receipts WHERE kind LIKE 'writeback:%'"), '0');
    await sql('DROP TRIGGER fixture_reject_checklist_confirmation ON mantis.command_receipts; DROP FUNCTION mantis.fixture_reject_checklist_confirmation()');
  }
  if (!beforeRunnerCopy.copied?.rule_grants) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_rule_grant() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected rule grant failure'; END; $$;
    CREATE TRIGGER fixture_reject_rule_grant BEFORE INSERT ON mantis.rule_grants
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_rule_grant()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy rule_grants:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql(`SELECT (SELECT count(*) FROM mantis.rule_sets) + (SELECT count(*) FROM mantis.rule_file_versions) +
      (SELECT count(*) FROM mantis.rule_set_releases) + (SELECT count(*) FROM mantis.rule_grants)`), '0');
    await sql('DROP TRIGGER fixture_reject_rule_grant ON mantis.rule_grants; DROP FUNCTION mantis.fixture_reject_rule_grant()');
  }
  if (!beforeRunnerCopy.copied?.rule_bindings) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_legacy_binding() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected legacy binding failure'; END; $$;
    CREATE TRIGGER fixture_reject_legacy_binding BEFORE INSERT ON mantis.rule_bindings
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_legacy_binding()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy rule_bindings:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql('SELECT (SELECT count(*) FROM mantis.rules) + (SELECT count(*) FROM mantis.rule_bindings)'), '0');
    await sql('DROP TRIGGER fixture_reject_legacy_binding ON mantis.rule_bindings; DROP FUNCTION mantis.fixture_reject_legacy_binding()');
  }
  if (!beforeRunnerCopy.copied?.task_lease_recoveries) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_recovery() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected historical lease recovery failure'; END; $$;
      CREATE TRIGGER fixture_reject_recovery BEFORE INSERT ON mantis.task_lease_recoveries
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_recovery()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /copy task_lease_recoveries:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql(`SELECT (SELECT count(*) FROM mantis.agent_enrollments) + (SELECT count(*) FROM mantis.agent_registrations)
      + (SELECT count(*) FROM mantis.task_lease_recoveries)`), '0');
    await sql('DROP TRIGGER fixture_reject_recovery ON mantis.task_lease_recoveries; DROP FUNCTION mantis.fixture_reject_recovery()');
  }
  if (!beforeRunnerCopy.copied?.memory_entries) {
    await sql(`CREATE FUNCTION mantis.fixture_reject_memory_projection() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected memory projection failure'; END; $$;
      CREATE TRIGGER fixture_reject_memory_projection BEFORE INSERT ON mantis.memory_search_projection
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_memory_projection()`);
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /rebuild memory search:.*SQLSTATE 23514/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), beforeRunnerCopy);
    assert.equal(await sql(`SELECT (SELECT count(*) FROM mantis.command_receipts) + (SELECT count(*) FROM mantis.memory_entries) +
      (SELECT count(*) FROM mantis.memory_tombstones) + (SELECT count(*) FROM mantis.memory_file_conflicts) +
      (SELECT count(*) FROM mantis.memory_file_pins) + (SELECT count(*) FROM mantis.memory_search_projection) +
      (SELECT count(*) FROM mantis.memory_search_outbox)`), '0');
    await sql('DROP TRIGGER fixture_reject_memory_projection ON mantis.memory_search_projection; DROP FUNCTION mantis.fixture_reject_memory_projection()');
  }
  const [staged, replayed] = await Promise.all([cli(...args), cli(...args)]);
  assert.deepEqual(replayed, staged);
  const deferred = staged.deferred ?? {};
  const previouslyDeferred = Object.keys(beforeRunnerCopy.deferred ?? {}).sort();
  if (previouslyDeferred.join(',') === 'hub_content_identity,hub_content_keys') {
    assert.deepEqual(staged.copied, beforeRunnerCopy.copied, 'Updating verified metadata must preserve all previously staged batches');
  }
  assert.equal(staged.copied.agent_enrollments, 6);
  assert.equal(staged.copied.agent_registrations, 3);
  assert.equal(staged.copied.task_lease_recoveries, 2);
  assert.equal(await sql(`SELECT count(*) FILTER (WHERE used_at IS NOT NULL),
    count(*) FILTER (WHERE approval_required),bool_and(code_hash ~ '^[0-9a-f]{64}$') FROM mantis.agent_enrollments`), '4|4|t');
  assert.equal(await sql(`SELECT string_agg(((extract(epoch FROM expires_at)*1000)::BIGINT)::TEXT, ',' ORDER BY expires_at)
    FROM mantis.agent_enrollments`), invitationExpirations.sort((a, b) => a - b).join(','));
  assert.equal(await sql(`SELECT count(*) FILTER (WHERE consumed),
    bool_and(recovery_digest ~ '^[0-9a-f]{64}$' AND expires_at>statement_timestamp()) FROM mantis.task_lease_recoveries`), '1|t');
  const expectedRecoveries = [
    [task.id, lease.lease_generation, Date.parse(oldTicket.expires_at), 'false'].join(':'),
    [writtenTask.id, writtenLease.lease_generation, Date.parse(usedTicket.expires_at), 'true'].join(':'),
  ].sort().join('\n');
  assert.equal(await sql(`SELECT task_id || ':' || lease_generation || ':' ||
    ((extract(epoch FROM expires_at)*1000)::BIGINT) || ':' || consumed::TEXT
    FROM mantis.task_lease_recoveries ORDER BY task_id COLLATE "C"`), expectedRecoveries);
  for (const relation of ['enrollments', 'agent_registrations', 'task_lease_recoveries']) assert.ok(!Object.hasOwn(deferred, relation));
  assert.equal(staged.copied.rule_sets, 1);
  assert.equal(staged.copied.rule_file_versions, 4);
  assert.equal(staged.copied.rule_set_releases, 2);
  assert.equal(staged.copied.rule_set_release_files, 4);
  assert.equal(staged.copied.project_rule_sets, 2);
  assert.equal(staged.copied.project_rule_overrides, 1);
  assert.equal(staged.copied.rule_grants, 1);
  assert.equal(staged.copied.rule_sync_states, 1);
  assert.equal(staged.copied.rule_command_receipts, 1);
  for (const relation of ['rule_sets', 'rule_file_versions', 'rule_set_releases', 'rule_set_release_files',
    'project_rule_sets', 'project_rule_overrides', 'credential_grants', 'rule_sync_states']) {
    assert.ok(!Object.hasOwn(deferred, relation), relation);
  }
  assert.equal(staged.copied.rules, 3);
  assert.equal(staged.copied.rule_bindings, 4);
  assert.ok(!Object.hasOwn(deferred, 'rules') && !Object.hasOwn(deferred, 'rule_bindings'));
  assert.equal(await sql(`SELECT max(version) FROM mantis.schema_migrations WHERE state='applied'`), String(expectedMigrationVersion));
  assert.equal(staged.copied.writeback_receipts, 2);
  assert.ok(!Object.hasOwn(deferred, 'writeback_receipts'));
  assert.equal(await sql(`SELECT COUNT(*) FROM mantis.command_receipts WHERE kind LIKE 'writeback:%' AND principal_id='@project'
    AND request_id='original-writeback' AND length(fingerprint)=64 AND credential_fingerprint=''
    AND convert_from(body, 'UTF8')::jsonb @> '{"SQLiteFingerprint":true}'::jsonb`), '2');
  assert.equal(staged.copied.cutover_owner, 1);
  assert.equal(await sql(`SELECT EXISTS(SELECT 1 FROM mantis.agents WHERE id='owner' AND disabled_at IS NULL AND home_project IS NULL)
    AND NOT EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE agent_id='owner')
    AND NOT EXISTS(SELECT 1 FROM mantis.project_grants WHERE agent_id='owner')`), 't');
  assert.equal(staged.copied.memory_command_receipts, memoryReceipts.length);
  assert.equal(await sql(`SELECT COUNT(*) FROM mantis.command_receipts WHERE (kind LIKE 'memory-%' OR kind='knowledge-retention')
    AND length(fingerprint)=64 AND credential_fingerprint=''
    AND NOT (convert_from(body,'UTF8')::jsonb ?| ARRAY['claim_token','incoming','content','body'])`), String(memoryReceipts.length));
  assert.equal(staged.copied.memory_entries, 11);
  assert.equal(staged.copied.memory_tombstones, 2);
  assert.equal(staged.copied.memory_file_conflicts, 2);
  assert.equal(staged.copied.memory_file_pins, 1);
  assert.equal(staged.copied.memory_search_projection, 2);
  assert.equal(await sql('SELECT count(*) FROM mantis.memory_search_outbox'), '0');
  assert.equal(await sql(`SELECT bool_and(substring(body FROM 6 FOR 6)=convert_to('target','UTF8')
    AND octet_length(body)>body_size) FROM mantis.memory_entries`), 't');
  assert.equal(await sql(`SELECT bound_base_version,observed_version,substring(incoming_body FROM 6 FOR 6)=convert_to('target','UTF8')
    FROM mantis.memory_file_conflicts WHERE resolution=''`), '1|2|t');
  assert.equal(await sql('SELECT memory_key,version FROM mantis.memory_file_pins'), 'fixture-workstation/AGENTS.md|1');
  for (const source of ['memories', 'memory_tombstones', 'memory_file_sync_conflicts', 'memory_file_retention_pins',
    'memory_search_clock', 'memory_search_outbox']) assert.ok(!Object.hasOwn(deferred, source), source);
  assert.equal(staged.copied.plan_previews, 4);
  assert.equal(staged.copied.plan_stages, 2);
  assert.equal(staged.copied.plan_stage_files, 1);
  assert.equal(staged.copied.plan_import_conflicts, 2);
  assert.equal(staged.copied.plan_import_versions, 1);
  assert.equal(await sql("SELECT import_version FROM mantis.plans WHERE change_key='cutover-plan'"), '2');
  assert.equal(await sql("SELECT COUNT(*) FROM mantis.plan_import_conflicts WHERE reviewed_at IS NOT NULL AND reviewed_by='owner'"), '1');
  assert.equal(await sql(`SELECT bool_and(substring(payload FROM 6 FOR 6)=convert_to('target','UTF8')
    AND substring(view FROM 6 FOR 6)=convert_to('target','UTF8')) AND COUNT(result)=2 FROM mantis.plan_previews`), 't');
  assert.equal(staged.copied.repository_graph_snapshots, 3);
  assert.equal(staged.copied.repository_graph_builds, 5);
  assert.equal(staged.copied.repository_graph_targets, 4);
  assert.equal(staged.copied.repository_branch_inventories, 1);
  assert.equal(staged.copied.repository_command_receipts, previousBinary ? 0 : 1);
  assert.equal(staged.copied.repository_ref_policy_receipts, previousBinary ? 0 : 1);
  assert.equal(staged.copied.graph_publication_receipts, previousBinary ? 0 : 1);
  assert.equal(staged.copied.repository_ref_grants, 4);
  const sealedGraphs = await readdir(objectDir);
  assert.equal(sealedGraphs.length, 3);
  for (const filename of sealedGraphs) {
    const sealed = await readFile(join(objectDir, filename));
    assert.equal(hash(sealed) + '.json', filename);
    assert.ok(!sealed.includes(Buffer.from('Fixture')));
  }
  const firstGraphObject = join(objectDir, sealedGraphs[0]);
  const originalObject = await readFile(firstGraphObject);
  try {
    await writeFile(firstGraphObject, Buffer.alloc(originalObject.length));
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /staged graph object does not match its checksum/.test(error.stderr));
  } finally {
    await writeFile(firstGraphObject, originalObject);
  }
  assert.equal(staged.copied.plan_documents, documentCount);
  assert.equal(staged.copied.document_command_receipts || 0, sourceDocumentWrites.length);
  assert.ok(!Object.hasOwn(deferred, 'documents'));
  assert.equal(await sql("SELECT count(*) FROM mantis.plan_content_keys WHERE tenant_id='cutover-proof' AND project_id='demo' AND key_id='target'"), '1');
  const resealed = await sql(`SELECT count(*)=${documentCount} AND bool_and(content_domain='document' AND octet_length(content)>content_size
    AND substring(content FROM 6 FOR 6)=convert_to('target','UTF8')) FROM mantis.plan_documents`);
  assert.equal(resealed, 't');
  const searchTag = await sql("SELECT DISTINCT encode(key_tag,'hex') FROM mantis.memory_search_projection WHERE project_id='demo'");
  assert.match(searchTag, /^[a-f0-9]{64}$/);
  const replaceSearchTag = tag => sql(`BEGIN;
    ALTER TABLE mantis.memory_search_projection DISABLE TRIGGER mantis_staged_write_fence;
    UPDATE mantis.memory_search_projection SET key_tag=decode('${tag}','hex') WHERE project_id='demo';
    ALTER TABLE mantis.memory_search_projection ENABLE TRIGGER mantis_staged_write_fence;
    COMMIT;`);
  await replaceSearchTag('00'.repeat(32));
  try {
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /staged memory search key tag does not match/.test(error.stderr), 'A corrupted search key tag must block staging');
  } finally {
    await replaceSearchTag(searchTag);
  }
  const activeTag = await sql("SELECT encode(verification_tag,'hex') FROM mantis.plan_content_keys WHERE project_id='demo' AND key_id='target'");
  assert.match(activeTag, /^[a-f0-9]{64}$/);
  const retiredTag = createHmac('sha256', retainedTargetKey)
    .update(`mantis/content/v1\x00key-check\x00mantis-postgres-plan/v1:${tenant}\x00\x00retired`).digest('hex');
  const replaceProjectTag = (removed, keyID, tag) => sql(`BEGIN;
    ALTER TABLE mantis.plan_content_keys DISABLE TRIGGER mantis_staged_write_fence;
    DELETE FROM mantis.plan_content_keys WHERE tenant_id='${tenant}' AND project_id='demo' AND key_id='${removed}';
    INSERT INTO mantis.plan_content_keys(tenant_id,project_id,key_id,verification_tag)
      VALUES('${tenant}','demo','${keyID}',decode('${tag}','hex'));
    ALTER TABLE mantis.plan_content_keys ENABLE TRIGGER mantis_staged_write_fence;
    COMMIT;`);
  await replaceProjectTag('target', 'retired', retiredTag);
  try {
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }),
      error => /staged content key ledger does not cover/.test(error.stderr),
      'A valid retired tag does not cover content sealed with another key');
  } finally {
    await replaceProjectTag('retired', 'target', activeTag);
  }
  assert.deepEqual(await cli('db-cutover', 'target-status'), staged);
  await assert.rejects(exec(binary, args, { env: { ...env, MANTIS_CUTOVER_SOURCE_KEY_FILE: wrongSourceKey }, timeout: 10000 }),
    error => /source content keyring does not match/.test(error.stderr), 'An already staged image still requires its original source keyring');
  assert.deepEqual(deferred, {}, 'Verified source-only key metadata must not remain deferred');
  const rotatedTargetKey = join(base, 'rotated-target-content-keys.json');
  const targetKeys = JSON.parse(await readFile(targetKey, 'utf8'));
  targetKeys.active = 'retired';
  await writeFile(rotatedTargetKey, JSON.stringify(targetKeys), { flag: 'wx', mode: 0o600 });
  const rechecked = await exec(binary, args, { env: { ...env, MANTIS_CONTENT_KEY_FILE: rotatedTargetKey }, timeout: 10000 });
  assert.deepEqual(JSON.parse(rechecked.stdout), staged, 'Existing envelopes and index tags use their recorded key IDs after rotation');
  await assert.rejects(exec(binary, args, { env: { ...env, MANTIS_CONTENT_KEY_FILE: wrongTargetKey }, timeout: 10000 }),
    error => /content keyring does not match the backup/.test(error.stderr));
  assert.equal(staged.copied.cutover_claim_receipts, 7);
  assert.equal(staged.copied.cutover_handoff_receipts, 7);
  assert.equal(staged.copied.cutover_task_receipts, taskCommands.length + 2);
  assert.ok(!Object.hasOwn(deferred, 'task_create_receipts'));
  assert.equal(await sql("SELECT COUNT(*) FROM mantis.cutover_task_receipts WHERE principal_id='owner' AND kind='create-tasks' AND request_id='task'"), '1');
  assert.equal(staged.copied.runner_bindings, 1);
  assert.equal(staged.copied.runner_dispatches, 3);
  assert.equal(staged.copied.runner_auto_policies, 1);
  assert.ok(!Object.hasOwn(deferred, 'dispatches'));
  assert.equal(staged.tenant, tenant);
  assert.equal(staged.phase, 'staged');
  assert.equal(staged.source.epoch, 2);
  assert.equal(staged.source.cutover_id, 'target-proof');
  assert.equal(staged.source_sha256, manifest.files.find(file => file.path === 'mantis.db').sha256);
  assert.equal(staged.copied.tasks, 7);
  assert.equal(staged.copied.writeback_outbox, 1);
  assert.equal(staged.copied.plan_sources, 3);
  assert.equal(staged.copied.task_dependencies, 2);
  assert.equal(await sql('SELECT COUNT(*) FROM mantis.task_dependencies WHERE enabled'), '1');
  assert.equal(staged.copied.agent_tokens, 5);
  assert.equal(staged.copied.imported_task_notes, originalDetail.notes.length + originalReview.notes.length + writtenReview.notes.length + 3);
  assert.equal(staged.copied.task_checkpoint_versions, 2);
  assert.equal(staged.copied.cutover_review_receipts, 2);
  assert.ok(!Object.hasOwn(deferred, 'task_notes') && !Object.hasOwn(deferred, 'task_snapshot_versions'));
  assert.ok(!Object.hasOwn(deferred, 'handoff_requests'));
  assert.ok(!Object.hasOwn(deferred, 'command_receipts'));
  assert.deepEqual(await cli('db-cutover', 'target-status'), staged);
  assert.deepEqual(await cli(...args), staged);
  await assert.rejects(exec(binary, args, { env: { ...env, MANTIS_TENANT_ID: 'other-target' }, timeout: 10000 }),
    error => /different staged cutover/.test(error.stderr));
  await assert.rejects(exec(binary, ['serve', '-driver', 'postgres', '-listen', '127.0.0.1:0'], { env, timeout: 5000 }),
    error => /staged for cutover/.test(error.stderr));
  await assert.rejects(sql("INSERT INTO mantis.tenants(id) VALUES ('other-runtime')"), error => /staged for cutover/.test(error.stderr));
  await assert.rejects(sql("UPDATE mantis.tasks SET status='todo'"), error => /staged for cutover/.test(error.stderr));
  await sql('ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence');
  await assert.rejects(exec(binary, ['db-cutover', 'target-status'], { env, timeout: 5000 }),
    error => /staged cutover write fences/.test(error.stderr));
  await sql('ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence');
  for (const table of ['imported_task_notes', 'cutover_review_receipts', 'cutover_task_receipts', 'cutover_claim_receipts', 'cutover_handoff_receipts',
    'plan_documents', 'plan_content_keys', 'memory_entries', 'memory_tombstones', 'memory_file_conflicts',
    'memory_file_pins', 'memory_search_outbox', 'memory_search_projection', 'command_receipts',
    'rule_file_versions', 'rule_set_release_files', 'rule_grants', 'rule_sync_states', 'rules', 'rule_bindings',
    'agent_enrollments', 'agent_registrations', 'task_lease_recoveries']) {
    await assert.rejects(sql(`DELETE FROM mantis.${table} WHERE FALSE`), error => /staged for cutover/.test(error.stderr));
    await sql(`ALTER TABLE mantis.${table} DISABLE TRIGGER mantis_staged_write_fence`);
    await assert.rejects(exec(binary, ['db-cutover', 'target-status'], { env, timeout: 5000 }),
      error => /staged cutover write fences/.test(error.stderr));
    await sql(`ALTER TABLE mantis.${table} ENABLE TRIGGER mantis_staged_write_fence`);
  }
  assert.equal(await sql("SELECT status || ':' || lease_generation || ':' || submission_revision FROM mantis.tasks WHERE tenant_id='cutover-proof' AND id='" + task.id + "'"), 'review:1:1');
  assert.equal(await sql("SELECT EXISTS(SELECT 1 FROM mantis.tasks WHERE id='" + task.id + "' AND labels=ARRAY['migration'])"), 't');
  assert.equal(await sql("SELECT event_cursor=(SELECT MAX(cursor) FROM mantis.project_events WHERE tenant_id='cutover-proof' AND project_id='demo') FROM mantis.projects WHERE tenant_id='cutover-proof' AND id='demo'"), 't');
  const tokenHash = createHash('sha256').update(independent.token).digest('hex');
  assert.equal(await sql("SELECT EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE token_hash='" + tokenHash +
    "' AND project_id='demo' AND channel='mcp' AND independent AND tenant_id='cutover-proof' AND token_id='" + independent.token_id +
    "' AND permission_policy::jsonb->0->>'action'='read')"), 't');
  assert.equal(await sql("SELECT EXISTS(SELECT 1 FROM mantis.writeback_outbox WHERE task_id='" + approved.id + "' AND submission_revision=1)"), 't');
  assert.equal(await sql("SELECT count(*) FROM mantis.tenants"), '1');
  const leaseReceiptsSafe = await sql(`SELECT (SELECT count(*)=7 AND bool_and(NOT (body ? 'next')
    AND NOT jsonb_path_exists(body, '$.**.claim_token')) FROM mantis.cutover_handoff_receipts)
    AND (SELECT count(*)=7 AND bool_and(octet_length(body)>=32) FROM mantis.cutover_claim_receipts)`);
  assert.equal(leaseReceiptsSafe, 't');
  assert.equal(await sql("SELECT next_state FROM mantis.cutover_handoff_receipts WHERE request_id='legacy-handoff-next'"), 'lost');
  assert.equal(await sql("SELECT next_state FROM mantis.cutover_handoff_receipts WHERE request_id='pending-historical-handoff'"), 'pending');
  assert.equal(await sql("SELECT (SELECT count(*) FROM mantis.runner_dispatch_outbox) + (SELECT count(*) FROM mantis.task_dispatch_occupancy)"), '0');
  assert.equal(await sql(`SELECT string_agg(status || ':' || run_id, ',' ORDER BY run_id)
    FROM mantis.runner_dispatches WHERE sqlite_cutover AND dispatch_key IS NULL AND target='null'::jsonb`),
    'cancelled:old-run-cancelled,failed:old-run-failed');
  assert.equal(await sql(`SELECT EXISTS(SELECT 1 FROM mantis.runner_auto_policies WHERE project_id='demo' AND binding_id='${originalRunnerPolicy.binding_id}'
    AND binding_version=${originalRunnerPolicy.binding_version} AND agent_id='${originalRunnerPolicy.agent_id}' AND NOT enabled)`), 't');
  assert.equal(await sql("SELECT string_agg(version::text || ':' || (payload->>'next_step'), ',' ORDER BY version) FROM mantis.task_checkpoint_versions WHERE task_id='" + task.id + "'"),
    '1:Original checkpoint,2:Inspect evidence');
  assert.equal(await sql("SELECT payload->>'next_step' FROM mantis.task_checkpoints WHERE task_id='" + task.id + "'"), pending.task.snapshot.next_step);
  assert.equal(await sql("SELECT string_agg(note_id::text || ':' || body, ',' ORDER BY note_id) FROM mantis.task_note_timeline WHERE task_id='" + task.id + "'"),
    originalDetail.notes.map(note => note.id + ':' + note.body).join(','));
  assert.match(staged.target_id, /^[a-f0-9-]{36}$/);
  const sourceEpochFlags = ['-id', 'target-proof', '-expected-epoch', '2'];
  const sealArgs = (source, targetID) => ['db-cutover', 'seal', '-db', source, ...sourceEpochFlags, '-target-id', targetID];
  const activateArgs = (source = db, targetID = staged.target_id) => ['db-cutover', 'activate', '-db', source, ...sourceEpochFlags, '-target-id', targetID];
  if (manifest.schema_version < 44) {
    await assert.rejects(exec(binary, sealArgs(db, staged.target_id), { env, timeout: 10000 }),
      error => /apply SQLite SQL 044 before sealing/.test(error.stderr));
    assert.equal((await cli('db-cutover', 'status', '-db', db)).phase, 'frozen');
    console.log('PostgreSQL TLS verified an existing stage upgraded from SQL 034. The legacy SQLite epoch remained frozen.');
  } else {
    const isolatedSource = join(base, 'restored-source');
    await cli('db-restore', '-driver', 'sqlite', '-backup', backup, '-out', isolatedSource);
    await assert.rejects(exec(binary, sealArgs(join(isolatedSource, 'mantis.db'), staged.target_id), { env, timeout: 10000 }),
      error => /original SQLite source witness/.test(error.stderr), 'A restored snapshot must not seal the live source epoch');
    await sql('CREATE DATABASE mantis_test_cutover_other');
    const otherDSN = new URL(dsn);
    otherDSN.pathname = '/mantis_test_cutover_other';
    const otherEnv = { ...env, MANTIS_POSTGRES_DSN: otherDSN.href, MANTIS_GRAPH_BLOB_DIR: join(base, 'other-target-graphs') };
    const otherStage = JSON.parse((await exec(binary, args, { env: otherEnv, timeout: 15000 })).stdout);
    assert.notEqual(otherStage.target_id, staged.target_id);
    assert.equal(otherStage.source_sha256, staged.source_sha256);
    await assert.rejects(exec(binary, sealArgs(db, otherStage.target_id), { env, timeout: 10000 }),
      error => /target identity does not match/.test(error.stderr));
    try {
      await sql(`UPDATE mantis.cutover_target_stage SET deferred='{"fixture_unmapped":1}'`);
      await assert.rejects(exec(binary, sealArgs(db, staged.target_id), { env, timeout: 10000 }),
        error => /target must be fully staged/.test(error.stderr));
      await sql(`UPDATE mantis.cutover_target_stage SET deferred='{}', source_sha256=repeat('0',64)`);
      await assert.rejects(exec(binary, sealArgs(db, staged.target_id), { env, timeout: 10000 }),
        error => /live SQLite source checksum does not match/.test(error.stderr));
    } finally {
      await sql(`UPDATE mantis.cutover_target_stage SET deferred='{}', source_sha256='${staged.source_sha256}'`);
    }
    assert.equal((await cli('db-cutover', 'status', '-db', db)).phase, 'frozen');
    await assert.rejects(exec(binary, activateArgs(), { env, timeout: 10000 }),
      error => /original SQLite source must be sealed/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'target-status'), staged);
    const [sealed, retriedSeal] = await Promise.all([cli(...sealArgs(db, staged.target_id)), cli(...sealArgs(db, staged.target_id))]);
    assert.equal(sealed.phase, 'sealed');
    assert.equal(sealed.epoch, staged.source.epoch);
    assert.equal(sealed.seal.tenant, staged.tenant);
    assert.equal(sealed.seal.target_id, staged.target_id);
    assert.equal(sealed.seal.source_sha256, staged.source_sha256);
    assert.deepEqual(retriedSeal, sealed);
    assert.deepEqual(await cli('db-cutover', 'status', '-db', db), sealed);
    await assert.rejects(exec(binary, sealArgs(db, otherStage.target_id), { env: otherEnv, timeout: 10000 }),
      error => /source epoch is sealed for a different target/.test(error.stderr));
    await assert.rejects(exec(binary, ['db-cutover', 'abort', '-db', db, ...sourceEpochFlags], { env, timeout: 10000 }),
      error => /source epoch is sealed/.test(error.stderr));
    const stagedBackup = join(base, 'staged-target-backup');
    await cli('db-backup', '-driver', 'postgres', '-out', stagedBackup);
    await sql('CREATE DATABASE mantis_test_cutover_clone');
    const cloneDSN = new URL(dsn);
    cloneDSN.pathname = '/mantis_test_cutover_clone';
    const clonedTarget = join(base, 'staged-target-restored');
    const cloneEnv = { ...env, MANTIS_POSTGRES_DSN: cloneDSN.href, MANTIS_GRAPH_BLOB_DIR: join(clonedTarget, 'graphs') };
    await exec(binary, ['db-restore', '-driver', 'postgres', '-backup', stagedBackup, '-out', clonedTarget], { env: cloneEnv, timeout: 15000 });
    const cloneStage = JSON.parse((await exec(binary, ['db-cutover', 'target-status'], { env: cloneEnv, timeout: 10000 })).stdout);
    assert.notEqual(cloneStage.target_id, staged.target_id, 'Restoring a staged target must assign a new identity');
    assert.deepEqual({ ...cloneStage, target_id: staged.target_id }, staged);
    await assert.rejects(exec(binary, sealArgs(db, cloneStage.target_id), { env: cloneEnv, timeout: 10000 }),
      error => /source epoch is sealed for a different target/.test(error.stderr));
    const sealedBackup = join(base, 'sealed-source-backup');
    const sealedManifest = await cli('db-backup', '-driver', 'sqlite', '-db', db, '-out', sealedBackup);
    assert.equal(sealedManifest.cutover, undefined);
    await assert.rejects(exec(binary, ['db-cutover', 'stage', '-backup', sealedBackup], { env: otherEnv, timeout: 10000 }),
      error => /requires a verified frozen SQLite backup/.test(error.stderr));
    const sealedRestore = join(base, 'sealed-source-restored');
    await cli('db-restore', '-driver', 'sqlite', '-backup', sealedBackup, '-out', sealedRestore);
    assert.deepEqual(await cli('db-cutover', 'status', '-db', join(sealedRestore, 'mantis.db')), sealed);
    const staleSource = new DatabaseSync(db);
    try {
      staleSource.exec('BEGIN IMMEDIATE; DROP TRIGGER mantis_cutover_fence_insert_tasks');
      assert.throws(() => staleSource.exec("UPDATE storage_cutover SET phase='writable',epoch=epoch+1"), /source epoch is sealed/);
      staleSource.exec('ROLLBACK');
    } finally {
      staleSource.close();
    }
    assert.deepEqual(await cli('db-cutover', 'status', '-db', db), sealed);
    const sealedSave = await fetch(`http://${address}/api/hub/v1/tasks/create`, { method: 'POST',
      headers: { Authorization: 'Bearer ' + env.MANTIS_OWNER_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ project: 'demo', title: 'Must remain frozen', request_id: 'sealed-source-write' }),
      signal: AbortSignal.timeout(5000) });
    assert.equal(sealedSave.status, 409);
    assert.equal((await sealedSave.json()).code, 'STORAGE_FROZEN');
    assert.equal((await api('/projects/demo/snapshot', undefined, undefined, 'GET')).tasks.find(item => item.id === task.id).status, 'review');
    assert.deepEqual(await cli('db-cutover', 'target-status'), staged);
    await assert.rejects(exec(binary, ['serve', '-driver', 'postgres', '-listen', '127.0.0.1:0'], { env, timeout: 5000 }),
      error => /staged for cutover/.test(error.stderr));
    await assert.rejects(exec(binary, activateArgs(join(sealedRestore, 'mantis.db')), { env, timeout: 10000 }),
      error => /original SQLite source witness/.test(error.stderr));
    await assert.rejects(exec(binary, activateArgs(), { env: otherEnv, timeout: 10000 }),
      error => /staged PostgreSQL target does not match/.test(error.stderr));
    await assert.rejects(exec(binary, activateArgs(), { env: cloneEnv, timeout: 10000 }),
      error => /staged PostgreSQL target does not match/.test(error.stderr));
    const dbAdmin = new URL(psql);
    dbAdmin.pathname = '/postgres';
    await exec('psql', [dbAdmin.href, '-X', '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE DATABASE mantis_test_cutover_template TEMPLATE mantis_test_cutover'],
      { timeout: 8000 });
    const templateDSN = new URL(dsn);
    templateDSN.pathname = '/mantis_test_cutover_template';
    const templateEnv = { ...env, MANTIS_POSTGRES_DSN: templateDSN.href };
    await assert.rejects(exec(binary, activateArgs(), { env: templateEnv, timeout: 10000 }),
      error => /target belongs to a different database/.test(error.stderr));
    const countFences = () => sql(`SELECT count(*) FROM pg_trigger t JOIN pg_class c ON t.tgrelid=c.oid
      JOIN pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname='mantis' AND t.tgname='mantis_staged_write_fence' AND NOT t.tgisinternal`);
    const fencesBefore = await countFences();
    assert.ok(Number(fencesBefore) > 0);
    await sql(`CREATE FUNCTION mantis.fixture_reject_activation() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected activation receipt failure'; END; $$;
      CREATE TRIGGER fixture_reject_activation BEFORE UPDATE OF activated_at ON mantis.cutover_target_stage
        FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_activation()`);
    try {
      await assert.rejects(exec(binary, activateArgs(), { env, timeout: 10000 }),
        error => /SQLSTATE 23514/.test(error.stderr));
      assert.deepEqual(await cli('db-cutover', 'target-status'), staged);
      assert.equal(await countFences(), fencesBefore);
      assert.equal(await sql('SELECT count(*) FROM mantis.runtime_owners'), '0');
      await assert.rejects(exec(binary, ['serve', '-driver', 'postgres', '-listen', '127.0.0.1:0'], { env, timeout: 5000 }),
        error => /staged for cutover/.test(error.stderr));
    } finally {
      await sql('DROP TRIGGER fixture_reject_activation ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_reject_activation()');
    }

    const [activated, retriedActivation] = await Promise.all([cli(...activateArgs()), cli(...activateArgs())]);
    assert.equal(activated.phase, 'active');
    assert.equal(activated.target_id, sealed.seal.target_id);
    assert.equal(activated.activation.target_id, staged.target_id);
    assert.equal(activated.activation.source_sealed_at, sealed.seal.sealed_at);
    assert.equal(activated.activation.actor, await sql('SELECT session_user'));
    assert.ok(Date.parse(activated.activation.activated_at) > 0);
    assert.deepEqual(retriedActivation, activated);
    assert.deepEqual(await cli('db-cutover', 'target-status'), activated);
    assert.equal(await countFences(), '0');
    assert.equal(await sql("SELECT agent_id FROM mantis.runtime_owners WHERE tenant_id='cutover-proof'"), 'owner');
    await assert.rejects(exec(binary, activateArgs(), { env: { ...env, MANTIS_OWNER_TOKEN: randomBytes(32).toString('hex') }, timeout: 10000 }),
      error => /Owner credential does not match the activated tenant/.test(error.stderr));
    await assert.rejects(exec(binary, args, { env, timeout: 10000 }), error => /already accepted writes/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'status', '-db', db), sealed);
    const refused = await fetch(`http://${address}/api/hub/v1/tasks/create`, { method: 'POST',
      headers: { Authorization: 'Bearer ' + env.MANTIS_OWNER_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({ project: 'demo', title: 'Must remain sealed', request_id: 'after-activation-source-write' }),
      signal: AbortSignal.timeout(5000) });
    assert.equal(refused.status, 409);
    assert.equal((await refused.json()).code, 'STORAGE_FROZEN');
    const returnFlags = epoch => ['-id', 'return-proof', '-expected-epoch', String(epoch), '-target-id', staged.target_id];
    const freezeReturn = ['db-cutover', 'freeze-return', ...returnFlags(2)];
    const abortReturn = ['db-cutover', 'abort-return', ...returnFlags(3)];
    const evidenceProject = 'return-evidence';
    const nativeReceiptPath = `/projects/${evidenceProject}/changes/return-checklist/writeback-receipts/pg-return-conflict`;
    const nativePlanPath = `/projects/${evidenceProject}/changes/return-native-plan`;
    const nativeBundle = { project: evidenceProject, change: 'return-native-plan', goal: 'Native return plan',
      files: { 'tasks.md': '- [ ] 1.1 Continue the native plan\n', 'proposal.md': '# Native return plan\n' } };
    const nativeDocuments = [];
    const nativeMemory = { project: evidenceProject, scope: 'project', key: 'native-return' };
    const nativeRetired = { ...nativeMemory, key: 'native-retired' };
    const nativePrivate = { ...nativeMemory, scope: 'agent', key: 'native-private' };
    const nativeFile = { project: evidenceProject, machine: 'return-workstation', logical_path: 'memory/native.md' };
    const emptyNativeFile = { ...nativeFile, logical_path: 'memory/empty.md' };
    let nativeFileConflict, nativeMemoryChecks, nativeMemoryReceipts, postgresMemoryCursor, memoryReader, scopedMemoryReader;
    let nativePlan, nativeHistory, nativeStage, nativeGraph, realGraphFixture, nativeBranchReceipt, nativePolicyReceipt, nativeGraphPublication;
    let nativeRules, nativeRunner;
    const nativeTaskEdits = [];
    const nativeCreations = [];
    const nativeContinuations = [];
    let evidence, evidenceAgent, frozenReturn, frozenPending, evidenceDetail, nativeReceipt, nativeReview, nativePointClaim, nativeHandoff;
    const nativeEmptyClaim = { project: evidenceProject, labels: ['native-empty-b', 'native-empty-a', 'native-empty-a'], request_id: 'native-empty-claim' };
    await withHubRuntime(env, async (request, address) => {
      assert.equal((await request('/whoami', undefined, agent.token)).agent_id, agent.agent_id);
      await request('/whoami');
      if (!previousBinary) {
        assert.deepEqual(await request(branchEndpoint, originalObservation), originalBranchReceipt);
        assert.equal((await request(branchEndpoint, { ...originalObservation, expected_version: 2 }, undefined, 409)).code, 'CONFLICT');
        await request(policyEndpoint, sourcePolicy, reviewer.token, 403);
        assert.deepEqual(await request(policyEndpoint, sourcePolicy), sourcePolicyReceipt);
        assert.equal((await request(policyEndpoint, { ...sourcePolicy, grants: {} }, undefined, 409)).code, 'CONFLICT');
        const { path, input, response } = sourceGraphPublication;
        assert.deepEqual(await request(path, input), response);
        await request(path, input, reviewer.token, 403);
        const changed = graphArtifact(oldHead, 'Changed historical result');
        assert.equal((await request(path, { ...input, artifact: changed, content_sha256: hash(JSON.stringify(changed)) },
          undefined, 409)).code, 'CONFLICT');
        assert.equal((await request(graphPath + '/graphs/status', undefined, reviewer.token)).snapshot.commit, newHead);
      }
      for (const { draft, meta } of sourceDocumentWrites) {
        assert.deepEqual(await request('/documents', draft), meta);
      }
      for (const check of memoryReceipts.filter(({ path }) => ['/memory', '/memory/search/rebuild', '/knowledge/retention'].includes(path))) {
        assert.deepEqual(await request(check.path, check.input), check.response);
        if (check.path === '/knowledge/retention') {
          assert.equal((await request(check.path, check.changed, undefined, 409)).code, 'CONFLICT');
        }
      }
      await request('/projects', { id: evidenceProject });
      evidenceAgent = await request('/agents', { project: evidenceProject, name: 'Return Agent', scope: 'write' });
      assert.equal(await request('/tasks/next', nativeEmptyClaim, evidenceAgent.token), null);
      memoryReader = await request('/agents', { project: evidenceProject, name: 'Memory Reader', scope: 'read' });
      const historicalCandidate = { project: 'demo', title: 'Resolve imported continuation in PostgreSQL', request_id: 'pg-historical-next-candidate' };
      nativeCreations.push({ path: '/tasks/create', input: historicalCandidate, response: await request('/tasks/create', historicalCandidate),
        changed: { ...historicalCandidate, title: 'Changed historical continuation candidate' } });
      const handedOff = await request('/tasks/handoff', postgresResolvedHandoff, agent.token);
      assert.ok(handedOff.next?.claim_token);
      const releasedNext = { project: 'demo', task_id: handedOff.next.id, claim_token: handedOff.next.claim_token,
        lease_generation: handedOff.next.lease_generation, request_id: 'release-pg-historical-next', reason: 'Finish the PostgreSQL continuation fixture' };
      nativeTaskEdits.push({ path: '/tasks/release', input: releasedNext, token: agent.token,
        response: await request('/tasks/release', releasedNext, agent.token), changed: { ...releasedNext, reason: 'Changed release reason' } });
      const repository = await request('/repositories', { project: evidenceProject, remote: 'https://fixture.invalid/team/return.git' });
      const nativeRuleSet = 'return-native-policy';
      await request('/rule-sets', { slug: nativeRuleSet, name: 'Native return policy', default_vars: { action: 'verify' } });
      const nativeDraft = { rule_set: nativeRuleSet, logical_path: 'native.md', body: 'Native rule requires {{ action }}.', template: true };
      await request('/rule-sets/files', { ...nativeDraft, expected_version: 0 }, undefined, 200, 'PUT');
      const nativePublish = { rule_set: nativeRuleSet, expected_release: 0, request_id: 'native-rule-published', notes: 'Preserve exact release time' };
      const nativeRelease = await request('/rule-sets/releases', nativePublish);
      await request('/rule-sets/bindings', { project: evidenceProject, rule_set: nativeRuleSet, pinned_release: 1 }, undefined, 200, 'PUT');
      const nativeGrant = { project: evidenceProject, agent_id: evidenceAgent.agent_id, resource: 'rule_set', resource_id: nativeRuleSet,
        action: 'edit_draft', channel: 'rest', enabled: true, expected_version: 0 };
      const savedGrant = await request('/rule-grants', nativeGrant, undefined, 200, 'PUT');
      await request('/rule-sets/files', { ...nativeDraft, body: 'Native draft remains unpublished.', expected_version: 1 }, evidenceAgent.token, 200, 'PUT');
      const nativeDraftPath = `/rule-sets/${nativeRuleSet}?project=${evidenceProject}&draft=true`;
      const nativeDraftState = await request(nativeDraftPath, undefined, evidenceAgent.token);
      const workspace = { project: evidenceProject, machine: 'native-workspace', target: 'codex', workspace_id: 'e'.repeat(64) };
      const nativeSync = { ...workspace, manifest_digest: (await request('/rules/workspaces/status', workspace, evidenceAgent.token)).current_digest,
        request_id: 'native-rule-sync', expected_revision: 0 };
      const nativeSyncReceipt = await request('/rules/workspaces/sync', nativeSync, evidenceAgent.token);
      nativeRules = { slug: nativeRuleSet, nativePublish, nativeRelease, nativeDraftPath, nativeDraftState, nativeSync, nativeSyncReceipt, savedGrant };
      const nativeBindingInput = { project: evidenceProject, base_url: platformURL, platform_project: 'return-platform',
        workflow_id: 'return-workflow', runner_id: 'native-runner', enabled: true };
      const binding = await request('/dispatches/bindings', nativeBindingInput);
      const singleCreation = { project: evidenceProject, title: 'Run before PostgreSQL return',
        request_id: 'return-runner-task', labels: ['native-run', 'native-evidence'] };
      const runnerOnlyTask = await request('/tasks/create', singleCreation);
      nativeCreations.push({ path: '/tasks/create', input: singleCreation, response: runnerOnlyTask,
        changed: { ...singleCreation, title: 'Changed native single creation' } });
      const agentEdit = { project: evidenceProject, task_id: runnerOnlyTask.id, expected_version: runnerOnlyTask.version,
        title: 'Run with original Agent edit receipt', request_id: 'native-agent-edit' };
      const agentEditReceipt = await request('/tasks/update', agentEdit, evidenceAgent.token);
      nativeTaskEdits.push({ path: '/tasks/update', input: agentEdit, token: evidenceAgent.token, response: agentEditReceipt,
        changed: { ...agentEdit, title: 'Changed Agent edit' } });
      const ownerEdit = { ...agentEdit, expected_version: agentEditReceipt.version, title: 'Run with original Owner edit receipt',
        request_id: 'native-owner-edit' };
      nativeTaskEdits.push({ path: '/tasks/update', input: ownerEdit, response: await request('/tasks/update', ownerEdit),
        changed: { ...ownerEdit, title: 'Changed Owner edit' } });
      const beforeDispatchLease = await request('/tasks/claim', { project: evidenceProject, task_id: runnerOnlyTask.id,
        request_id: 'native-claim-before-release' }, evidenceAgent.token);
      const release = { project: evidenceProject, task_id: runnerOnlyTask.id, request_id: 'native-agent-release',
        claim_token: beforeDispatchLease.claim_token, lease_generation: beforeDispatchLease.lease_generation, reason: 'Release before Runner discovery' };
      nativeTaskEdits.push({ path: '/tasks/release', input: release, token: evidenceAgent.token,
        response: await request('/tasks/release', release, evidenceAgent.token), changed: { ...release, reason: 'Changed release reason' } });
      const nativeDispatch = { project: evidenceProject, request_id: 'native-return-dispatch', base_url: platformURL,
        platform_project: binding.platform_project, workflow_id: binding.workflow_id, binding_id: binding.id, binding_version: binding.version,
        labels: ['native-run', 'native-evidence', 'native-run'] };
      const otherRunnerCredential = await request(`/agents/${evidenceAgent.agent_id}/credentials`, { label: 'Independent Runner credential' });
      let receipt = await request('/dispatches/submit', nativeDispatch, evidenceAgent.token);
      const settleBy = Date.now() + 8000;
      while (receipt.status === 'running' && Date.now() < settleBy) {
        await new Promise(resolve => setTimeout(resolve, 100));
        receipt = await request('/dispatches/submit', nativeDispatch, evidenceAgent.token);
      }
      assert.equal(receipt.run_id, 'native-return-run');
      assert.equal(receipt.task_id, runnerOnlyTask.id);
      assert.equal(receipt.status, 'succeeded');
      await request('/dispatches/auto-policy', { project: evidenceProject, binding_id: binding.id, agent_id: evidenceAgent.agent_id, enabled: true });
      const policy = await request('/dispatches/auto-policy', { project: evidenceProject, enabled: false });
      await request('/dispatches/bindings', { ...nativeBindingInput, runner_id: 'next-native-runner' });
      const viewPath = `/projects/${evidenceProject}/tasks/${runnerOnlyTask.id}/dispatch`;
      const view = await request(viewPath, undefined, evidenceAgent.token);
      assert.match(view.dispatch.evidence, /Native return Runner evidence/);
      assert.equal(view.dispatch.runner_id, 'native-runner');
      assert.equal(view.targets[0].runner_id, 'next-native-runner');
      const nativeControl = { project: evidenceProject, request_id: nativeDispatch.request_id, action: 'release',
        control_request_id: 'postgres-native-release' };
      const nativeControlReceipt = await request('/dispatches/reconcile', nativeControl);
      const nativeCancellation = { ...nativeControl, action: 'cancel', control_request_id: 'postgres-native-cancel' };
      const nativeCancellationReceipt = await request('/dispatches/reconcile', nativeCancellation);
      if (originalRunnerControl) assert.deepEqual(await request('/dispatches/reconcile', sourceRunnerControl), originalRunnerControl);
      if (originalCancellation) assert.deepEqual(await request('/dispatches/reconcile', sourceCancellation), originalCancellation);
      nativeRunner = { request: nativeDispatch, receipt, view, viewPath, policy, history: await request(`/projects/${evidenceProject}/dispatches`),
        otherToken: otherRunnerCredential.token, control: nativeControl, controlReceipt: nativeControlReceipt,
        cancellation: nativeCancellation, cancellationReceipt: nativeCancellationReceipt };
      const nativeBatch = { project: evidenceProject, request_id: 'native-return-batch', tasks: [
        { ref: 'dependent', title: 'Native dependent task', depends_on_refs: ['prerequisite'] },
        { ref: 'prerequisite', title: 'Native prerequisite task' },
      ] };
      nativeCreations.push({ path: '/tasks/create-batch', input: nativeBatch, token: evidenceAgent.token,
        response: await request('/tasks/create-batch', nativeBatch, evidenceAgent.token),
        changed: { ...nativeBatch, tasks: [{ ...nativeBatch.tasks[0], title: 'Changed native batch' }, nativeBatch.tasks[1]] } });
      const graphRepository = { project: evidenceProject, repository_id: repository.id };
      const commit = 'f'.repeat(40);
      const observation = { ...graphRepository, expected_version: 0, default_branch: 'main',
        branches: [{ name: 'main', commit }], request_id: 'native-branch-observation' };
      const effects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.repository_branch_inventories WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='repository_branches_observed'),
        (SELECT count(*) FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='publish-branch-inventory')`);
      const beforeObservation = await effects();
      await sql(`CREATE FUNCTION mantis.fixture_fail_branch_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.kind='publish-branch-inventory' AND NEW.request_id='native-branch-observation' THEN
          RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected branch inventory receipt failure';
        END IF; RETURN NEW; END; $$;
        CREATE TRIGGER fixture_fail_branch_receipt BEFORE INSERT ON mantis.command_receipts
          FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_branch_receipt()`);
      try {
        await request(branchEndpoint, observation, undefined, 500);
      } finally {
        await sql('DROP TRIGGER fixture_fail_branch_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_fail_branch_receipt()');
      }
      assert.equal(await effects(), beforeObservation);
      nativeBranchReceipt = { observation, response: await request(branchEndpoint, observation) };
      const build = await request('/graphs/builds', { ...graphRepository, ...profile, branch: 'main', expected_commit: commit });
      const artifact = graphArtifact(commit, 'Published after PostgreSQL activation');
      const nativeGraphPath = `/projects/${evidenceProject}/repositories/${repository.id}`;
      const publicationPath = `${nativeGraphPath}/graphs/builds/${build.id}/publish`;
      const publicationInput = { artifact, content_sha256: hash(JSON.stringify(artifact)), request_id: 'native-graph-publication' };
      const graphEffects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.repository_graph_snapshots WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.repository_graph_builds WHERE project_id='${evidenceProject}' AND state='ready'),
        (SELECT count(*) FROM mantis.repository_graph_targets WHERE project_id='${evidenceProject}' AND current_snapshot_id IS NOT NULL),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='repository_graph_published'),
        (SELECT count(*) FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='publish-graph')`);
      const beforeGraph = await graphEffects();
      await sql(`CREATE FUNCTION mantis.fixture_fail_graph_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.kind='publish-graph' AND NEW.request_id='native-graph-publication' THEN
          RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected graph publication receipt failure';
        END IF; RETURN NEW; END; $$;
        CREATE TRIGGER fixture_fail_graph_receipt BEFORE INSERT ON mantis.command_receipts
          FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_graph_receipt()`);
      try {
        await request(publicationPath, publicationInput, undefined, 500);
      } finally {
        await sql('DROP TRIGGER fixture_fail_graph_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_fail_graph_receipt()');
      }
      assert.equal(await graphEffects(), beforeGraph);
      const savedGraph = await request(publicationPath, publicationInput);
      nativeGraphPublication = { path: publicationPath, input: publicationInput, response: savedGraph };
      const query = { ...graphRepository, scope: 'default', symbol: 'Fixture', depth: 1 };
      nativeGraph = { repository: repository.id, snapshot: savedGraph.snapshot, query, response: await request('/graphs/query', query, evidenceAgent.token) };
      const policyInput = { ...graphRepository, expected_version: 0, mode: 'restricted', request_id: 'native-ref-policy',
        grants: { [evidenceAgent.agent_id]: ['main', 'dev'] } };
      const policyEffects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.repository_ref_policies WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.repository_ref_grants WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='repository.refs.permission'),
        (SELECT count(*) FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='replace-ref-policy')`);
      const beforePolicy = await policyEffects();
      await sql(`CREATE FUNCTION mantis.fixture_fail_ref_policy_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.kind='replace-ref-policy' AND NEW.request_id='native-ref-policy' THEN
          RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected ref policy receipt failure';
        END IF; RETURN NEW; END; $$;
        CREATE TRIGGER fixture_fail_ref_policy_receipt BEFORE INSERT ON mantis.command_receipts
          FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_ref_policy_receipt()`);
      try {
        await request(policyEndpoint, policyInput, undefined, 500);
      } finally {
        await sql('DROP TRIGGER fixture_fail_ref_policy_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_fail_ref_policy_receipt()');
      }
      assert.equal(await policyEffects(), beforePolicy);
      nativePolicyReceipt = { input: policyInput, response: await request(policyEndpoint, policyInput) };
      const nativePolicyPath = `${nativeGraphPath}/ref-access`;
      nativePolicyReceipt.path = nativePolicyPath;
      nativePolicyReceipt.current = await request(policyEndpoint, { ...policyInput, expected_version: 1, request_id: undefined,
        grants: { [evidenceAgent.agent_id]: ['main'] } });
      assert.deepEqual(await request(policyEndpoint, { ...policyInput, grants: { [evidenceAgent.agent_id]: ['dev', 'main'] } }),
        nativePolicyReceipt.response);
      assert.deepEqual(await request(nativePolicyPath), nativePolicyReceipt.current);
      if (process.env.MANTIS_VERIFY_CODEGRAPH === '1') {
        realGraphFixture = await verifyCodeGraphCLI({ a: address, b: address, binary, owner: env.MANTIS_OWNER_TOKEN,
          request: (_address, path, input, token) => request(path, input, token),
          tool: (_address, token, _tool, args) => request('/graphs/query', args, token),
        });
      }
      const title = '1.1 Approved after activation';
      [evidence] = await request('/openspec/import', { project: evidenceProject, change: 'return-checklist', repository_id: repository.id,
        source_sha256: hash('- [ ] ' + title + '\n'), entries: [{ key: '1.1', title, fingerprint: hash('\x00' + title) }] });
      const params = { project: evidenceProject, task_id: evidence.id };
      const firstLease = await request('/tasks/claim', { ...params, request_id: 'revision-probe-claim' }, evidenceAgent.token);
      const returnRelease = { ...params, request_id: 'revision-probe-release', claim_token: firstLease.claim_token,
        lease_generation: firstLease.lease_generation, reason: 'Advance the attempt without submitting' };
      nativeTaskEdits.push({ path: '/tasks/release', input: returnRelease, token: evidenceAgent.token,
        response: await request('/tasks/release', returnRelease, evidenceAgent.token), changed: { ...returnRelease, reason: 'Changed release reason' } });
      nativePointClaim = { ...params, request_id: 'return-claim' };
      const lease = await request('/tasks/claim', nativePointClaim, evidenceAgent.token);
      const nativeTaskMemory = { ...params, scope: 'task', key: 'native-task-memory' };
      await request('/memory', { ...nativeTaskMemory, body: 'Native return beacon task', claim_token: lease.claim_token }, evidenceAgent.token);
      const initialMemory = { ...nativeMemory, body: 'Native return beacon older', request_id: 'native-memory-write' };
      const memoryEffects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.memory_entries WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='memory_saved'),
        (SELECT count(*) FROM mantis.memory_search_outbox WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='memory-write')`);
      const beforeMemory = await memoryEffects();
      await sql(`CREATE FUNCTION mantis.fixture_fail_memory_write_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.kind='memory-write' AND NEW.request_id='native-memory-write' THEN
          RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected memory write receipt failure';
        END IF; RETURN NEW; END; $$;
        CREATE TRIGGER fixture_fail_memory_write_receipt BEFORE INSERT ON mantis.command_receipts
          FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_memory_write_receipt()`);
      try {
        await request('/memory', initialMemory, undefined, 500);
      } finally {
        await sql('DROP TRIGGER fixture_fail_memory_write_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_fail_memory_write_receipt()');
      }
      assert.equal(await memoryEffects(), beforeMemory);
      const initialMemoryReceipt = await request('/memory', initialMemory);
      assert.equal(initialMemoryReceipt.version, 1);
      await request('/memory', { ...nativeMemory, body: 'Native return beacon current', expected_version: 1 });
      scopedMemoryReader = await request(`/agents/${memoryReader.agent_id}/credentials`, { label: 'Only native revision 2', permissions: [
        { resource: 'memory', resource_id: 'project:native-return:version:2', action: 'read', channel: 'both' },
      ] });
      await request('/memory', { ...nativePrivate, body: 'Native return beacon private' }, evidenceAgent.token);
      await request('/memory', { ...nativeRetired, body: 'Native return beacon retired' }, evidenceAgent.token);
      const deletion = { ...nativeRetired, expected_version: 1, request_id: 'native-memory-delete' };
      const deletionReceipt = await request('/memory/delete', deletion, evidenceAgent.token);
      const nativeBackup = { ...nativeFile, content: 'Original native instructions', expected_version: 0, request_id: 'native-file-backup' };
      const nativeBackupReceipt = await request('/memory/files', nativeBackup);
      const nativeCleanup = { project: evidenceProject, apply: true, limit: 1, request_id: 'native-file-cleanup' };
      const nativeCleanupReceipt = await request('/memory/files/retention', nativeCleanup);
      assert.equal(nativeCleanupReceipt.file_versions, 0);
      await request('/memory/files', { ...nativeFile, content: 'Current native instructions', expected_version: 1 });
      await request('/memory/files', { ...emptyNativeFile, content: '', expected_version: 0 });
      const nativePin = { ...nativeFile, version: 1, pinned: true, request_id: 'native-file-pin' };
      const pinEffects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.memory_file_pins WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='memory_file_pin_changed')`);
      const beforePin = await pinEffects();
      await sql(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_file_pin CHECK (request_id <> 'native-file-pin') NOT VALID`);
      try {
        await request('/memory/files/pin', nativePin, undefined, 500);
      } finally {
        await sql('ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_file_pin');
      }
      assert.equal(await pinEffects(), beforePin);
      const originalPin = await request('/memory/files/pin', nativePin);
      const sync = { ...nativeFile, content: 'Offline native instructions', expected_version: 1, request_id: 'native-file-sync' };
      const syncReceipt = await request('/memory/files/sync', sync);
      assert.equal(syncReceipt.state, 'conflict');
      const retention = { project: evidenceProject, apply: true, limit: 2, request_id: 'native-knowledge-retention' };
      const retentionReceipt = await request('/knowledge/retention', retention);
      assert.deepEqual(retentionReceipt, { project: evidenceProject, applied: true, file_versions: 0, graph_objects: 0 });
      nativeFileConflict = { project: evidenceProject, conflict_id: syncReceipt.conflict_id };
      const rebuildInput = { project: evidenceProject, request_id: 'native-memory-search-rebuild' };
      const searchEffects = () => sql(`SELECT
        (SELECT count(*) FROM mantis.memory_search_projection WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.memory_search_outbox WHERE project_id='${evidenceProject}'),
        (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='memory_search_rebuilt')`);
      await sql(`DELETE FROM mantis.memory_search_projection WHERE project_id='${evidenceProject}'`);
      const beforeRebuild = await searchEffects();
      await sql(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_search_rebuild CHECK (request_id <> 'native-memory-search-rebuild') NOT VALID`);
      try {
        await request('/memory/search/rebuild', rebuildInput, undefined, 500);
        assert.equal(await searchEffects(), beforeRebuild, 'an unrecorded rebuild must roll back projection, outbox and audit together');
      } finally {
        await sql('ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_search_rebuild');
      }
      const rebuildReceipt = await request('/memory/search/rebuild', rebuildInput);
      assert.ok(rebuildReceipt.indexed > 0);
      nativeMemoryReceipts = [
        { path: '/memory/search/rebuild', input: rebuildInput, saved: rebuildReceipt },
        { path: '/memory', input: initialMemory, saved: initialMemoryReceipt, changed: { body: 'Changed PostgreSQL memory' } },
        { path: '/memory/delete', input: deletion, token: evidenceAgent.token, saved: deletionReceipt, changed: { expected_version: 2 } },
        { path: '/memory/files', input: nativeBackup, saved: nativeBackupReceipt, changed: { content: 'Different native instructions' } },
        { path: '/memory/files/retention', input: nativeCleanup, saved: nativeCleanupReceipt, changed: { limit: 2 } },
        { path: '/memory/files/pin', input: nativePin, saved: originalPin, changed: { version: 2 } },
        { path: '/memory/files/sync', input: sync, saved: syncReceipt, changed: { content: 'Different offline content' } },
        { path: '/knowledge/retention', input: retention, saved: retentionReceipt, changed: { limit: 3 } },
      ];
      nativeMemoryChecks = await Promise.all([
        ['/memory/history', nativeMemory, evidenceAgent.token], ['/memory/get', nativeTaskMemory, evidenceAgent.token],
        ['/memory/get', nativePrivate, evidenceAgent.token], ['/memory/files/conflicts/get', nativeFileConflict, undefined],
        ['/memory/files/get', emptyNativeFile, undefined],
        ['/memory/get', { ...nativeMemory, version: 2 }, scopedMemoryReader.token],
      ].map(async ([path, input, token]) => ({ path, input, token, saved: await request(path, input, token) })));
      postgresMemoryCursor = (await request('/memory/list', { project: evidenceProject, limit: 1 }, evidenceAgent.token)).next_cursor;
      assert.ok(postgresMemoryCursor);
      await assert.rejects(exec(binary, freezeReturn, { env, timeout: 10000 }), error => /drain live task leases/.test(error.stderr));
      assert.deepEqual(await cli('db-cutover', 'target-status'), activated);
      const nativeHandoffInput = { ...params, claim_token: lease.claim_token, lease_generation: lease.lease_generation,
        request_id: 'return-handoff', to_status: 'review', note: 'Evidence written after PostgreSQL activation',
        snapshot: { next_step: 'Inspect this historical checkpoint' } };
      const review = await request('/tasks/handoff', nativeHandoffInput, evidenceAgent.token);
      nativeHandoff = { input: nativeHandoffInput, response: review };
      assert.equal(review.task.attempt, 2);
      assert.equal(review.task.submission_revision, 1);
      const reviewInput = { ...params, verdict: 'approve', expected_submission_revision: review.task.submission_revision,
        review_request_id: 'return-review', note: 'Approved on PostgreSQL' };
      nativeReview = { input: reviewInput, response: await request('/tasks/review', reviewInput) };
      for (const mode of ['issued', 'empty', 'unfinished']) {
        const project = 'return-handoff-' + mode;
        await request('/projects', { id: project });
        const worker = await request('/agents', { project, name: 'Handoff fixture ' + mode, scope: 'write' });
        const enqueue = async (kind) => {
          const input = { project, request_id: kind + '-' + mode, title: 'Handoff fixture ' + kind };
          const response = await request('/tasks/create', input);
          nativeCreations.push({ path: '/tasks/create', input, response, changed: { ...input, title: 'Changed handoff fixture' } });
          return response;
        };
        const starter = await enqueue('starter');
        if (mode !== 'empty') await enqueue('candidate');
        const lease = await request('/tasks/claim', { project, task_id: starter.id, request_id: 'claim-' + mode }, worker.token);
        const input = { project, task_id: starter.id, claim_token: lease.claim_token, lease_generation: lease.lease_generation,
          request_id: 'native-next-' + mode, to_status: 'review', note: 'Native continuation ' + mode, claim_next: true };
        if (mode === 'unfinished') {
          await sql(`CREATE FUNCTION mantis.reject_fixture_continuation() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.kind='handoff-next' AND NEW.request_id='native-next-unfinished' THEN
              RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture rejected continuation';
            END IF; RETURN NEW; END $$;
            CREATE TRIGGER fixture_reject_continuation BEFORE INSERT ON mantis.command_receipts
            FOR EACH ROW EXECUTE FUNCTION mantis.reject_fixture_continuation()`);
          try {
            await request('/tasks/handoff', input, worker.token, 500);
          } finally {
            await sql('DROP TRIGGER fixture_reject_continuation ON mantis.command_receipts; DROP FUNCTION mantis.reject_fixture_continuation()');
          }
          const task = await request(`/projects/${project}/tasks/${starter.id}`, undefined, worker.token);
          assert.equal(task.status, 'review');
          nativeContinuations.push({ mode, project, input, response: { task }, token: worker.token });
          continue;
        }
        const response = await request('/tasks/handoff', input, worker.token);
        if (mode === 'issued') {
          assert.ok(response.next?.claim_token);
          const release = { project, task_id: response.next.id, claim_token: response.next.claim_token,
            lease_generation: response.next.lease_generation, request_id: 'release-native-next', reason: 'Finish native continuation fixture' };
          nativeTaskEdits.push({ path: '/tasks/release', input: release, token: worker.token,
            response: await request('/tasks/release', release, worker.token), changed: { ...release, reason: 'Changed continuation release' } });
        } else {
          assert.equal(response.next, null);
        }
        nativeContinuations.push({ mode, project, input, response, token: worker.token });
      }
      frozenPending = await request(`/projects/${evidenceProject}/changes/return-checklist/pending`);
      assert.equal(frozenPending.length, 1);
      assert.equal(frozenPending[0].task_id, evidence.id);
      await request('/openspec/conflict', { project: evidenceProject, change: 'return-checklist', tasks: frozenPending,
        confirmation_id: 'pg-return-conflict', file_sha256: hash('Changed on PostgreSQL'),
        repository_id: frozenPending[0].source.repository_id, source_path: frozenPending[0].source.path,
        mismatches: [{ task_id: evidence.id, reason: 'missing' }] });
      nativeReceipt = await request(nativeReceiptPath);
      assert.equal(nativeReceipt.outcome, 'conflict');
      frozenPending = await request(`/projects/${evidenceProject}/changes/return-checklist/pending`);
      for (const [scope, body] of [[{ name: 'return-handbook.md' }, 'Native doc V1'],
        [{ name: 'return-handbook.md' }, 'Native doc V2'],
        [{ task_id: evidence.id, name: 'return-task.bin' }, Buffer.from([0, 255, 6, 0])]]) {
        const draft = { project: evidenceProject, ...scope, media_type: 'application/octet-stream',
          content: Buffer.from(body).toString('base64'), request_id: 'native-document-' + nativeDocuments.length };
        if (!nativeDocuments.length) {
          await sql(`CREATE FUNCTION mantis.fixture_fail_document_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.kind='document-write' AND NEW.request_id='native-document-0' THEN
              RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected document receipt failure';
            END IF; RETURN NEW; END; $$;
            CREATE TRIGGER fixture_fail_document_receipt BEFORE INSERT ON mantis.command_receipts
              FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_document_receipt()`);
          try {
            await request('/documents', draft, undefined, 500);
          } finally {
            await sql('DROP TRIGGER fixture_fail_document_receipt ON mantis.command_receipts; DROP FUNCTION mantis.fixture_fail_document_receipt()');
          }
          assert.equal(await sql(`SELECT (SELECT count(*) FROM mantis.plan_documents WHERE project_id='${evidenceProject}'),
            (SELECT count(*) FROM mantis.project_events WHERE project_id='${evidenceProject}' AND kind='document_saved'),
            (SELECT count(*) FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='document-write')`), '0|0|0');
        }
        const meta = await request('/documents', draft);
        const input = { project: evidenceProject, ...scope, version: meta.version };
        nativeDocuments.push({ draft, meta, input, response: await request('/documents/get', input, evidenceAgent.token) });
      }
      const preview = await request('/openspec/import/preview', nativeBundle);
      const apply = { project: evidenceProject, change: nativeBundle.change, import_id: preview.import_id,
        manifest_sha256: preview.manifest_sha256, expected_plan_version: preview.expected_plan_version };
      nativePlan = { apply, result: await request('/openspec/import/apply', apply) };
      nativeHistory = await request(nativePlanPath + '/imports');
      const pendingFiles = { ...nativeBundle.files, 'proposal.md': '# Revised after activation\n' };
      const stage = await request('/openspec/stages', { bundle: { ...nativeBundle, files: {} },
        file_proofs: Object.fromEntries(Object.entries(pendingFiles).map(([path, content]) =>
          [path, { sha256: hash(content), size: Buffer.byteLength(content) }])) });
      const ref = { project: evidenceProject, change: nativeBundle.change, stage_id: stage.stage_id };
      const stageFile = path => ({ ...ref, path, content_base64: Buffer.from(pendingFiles[path]).toString('base64') });
      await request('/openspec/stages/files', stageFile('tasks.md'));
      nativeStage = { ref, remaining: stageFile('proposal.md') };
      evidenceDetail = await request(`/projects/${evidenceProject}/tasks/${evidence.id}`, undefined, evidenceAgent.token);
      await sql(`INSERT INTO mantis.task_dispatch_occupancy(tenant_id,project_id,task_id,attempt)
        VALUES('${tenant}','${evidenceProject}','${evidence.id}',1)`);
      try {
        await assert.rejects(exec(binary, freezeReturn, { env, timeout: 10000 }), error => /unsettled Runner dispatches/.test(error.stderr));
      } finally {
        await sql(`DELETE FROM mantis.task_dispatch_occupancy WHERE tenant_id='${tenant}' AND project_id='${evidenceProject}'`);
      }
      await sql(`CREATE FUNCTION mantis.fixture_reject_return() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='injected return receipt failure'; END; $$;
        CREATE TRIGGER fixture_reject_return BEFORE UPDATE OF return_epoch ON mantis.cutover_target_stage
          FOR EACH ROW EXECUTE FUNCTION mantis.fixture_reject_return()`);
      try {
        await assert.rejects(exec(binary, freezeReturn, { env, timeout: 10000 }), error => /SQLSTATE 23514/.test(error.stderr));
        assert.deepEqual(await cli('db-cutover', 'target-status'), activated);
        assert.equal(await countFences(), '0');
      } finally {
        await sql('DROP TRIGGER fixture_reject_return ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_reject_return()');
      }
      const results = await Promise.all([cli(...freezeReturn), cli(...freezeReturn)]);
      frozenReturn = results[0];
      assert.deepEqual(results[1], frozenReturn);
      assert.equal(frozenReturn.phase, 'return-frozen');
      assert.equal(frozenReturn.postgres_return.epoch, 3);
      assert.equal(frozenReturn.postgres_return.target_id, staged.target_id);
      assert.equal(frozenReturn.postgres_return.actor, await sql('SELECT session_user'));
      assert.deepEqual(await cli('db-cutover', 'target-status'), frozenReturn);
      assert.deepEqual(await cli(...activateArgs()), frozenReturn);
      assert.equal(await countFences(), fencesBefore);
      await assert.rejects(sql("UPDATE mantis.tasks SET title='Must remain unchanged' WHERE FALSE"), error => /frozen for return cutover/.test(error.stderr));
      assert.equal((await request('/tasks/create', { project: evidenceProject, title: 'Must remain frozen', request_id: 'attempt-frozen-write' }, undefined, 409)).code, 'STORAGE_FROZEN');
      assert.deepEqual(await request(`/projects/${evidenceProject}/tasks/${evidence.id}`, undefined, evidenceAgent.token), evidenceDetail);
    });
    const reverseBundle = join(base, 'frozen-postgres');
    const reverseManifest = await cli('db-backup', '-driver', 'postgres', '-out', reverseBundle);
    assert.deepEqual(reverseManifest.postgres_return, frozenReturn.postgres_return);
    assert.ok(reverseManifest.files.some(file => file.path.startsWith('graphs/')));
    await sql('CREATE DATABASE mantis_test_cutover_return_restore');
    const restoredDSN = new URL(dsn);
    restoredDSN.pathname = '/mantis_test_cutover_return_restore';
    const reverseRestore = join(base, 'frozen-postgres-restored');
    const restoredEnv = { ...env, MANTIS_POSTGRES_DSN: restoredDSN.href, MANTIS_GRAPH_BLOB_DIR: join(reverseRestore, 'graphs') };
    const restoreCommand = ['db-restore', '-driver', 'postgres', '-backup', reverseBundle, '-out', reverseRestore];
    const manifestPath = join(reverseBundle, 'manifest.json');
    const originalManifest = await readFile(manifestPath);
    try {
      await writeFile(manifestPath, JSON.stringify({ ...reverseManifest,
        postgres_return: { ...reverseManifest.postgres_return, epoch: reverseManifest.postgres_return.epoch + 1 } }));
      await assert.rejects(exec(binary, [...restoreCommand.slice(0, -1), join(base, 'failed-return-restore')], { env: restoredEnv, timeout: 15000 }),
        error => /archive transaction or manifest validation/.test(error.stderr));
      const restoreQuery = new URL(restoredDSN);
      restoreQuery.searchParams.delete('pool_max_conns');
      assert.equal((await exec('psql', [restoreQuery.href, '-X', '-At', '-c', "SELECT to_regnamespace('mantis') IS NULL"], { timeout: 5000 })).stdout.trim(), 't');
    } finally {
      await writeFile(manifestPath, originalManifest);
    }
    assert.deepEqual(JSON.parse((await exec(binary, restoreCommand, { env: restoredEnv, timeout: 15000 })).stdout), reverseManifest);
    const restoredStatus = JSON.parse((await exec(binary, ['db-cutover', 'target-status'], { env: restoredEnv, timeout: 10000 })).stdout);
    assert.equal(restoredStatus.phase, 'return-frozen');
    assert.notEqual(restoredStatus.target_id, frozenReturn.target_id);
    assert.deepEqual(restoredStatus.postgres_return, frozenReturn.postgres_return);
    const restoredAbort = [...abortReturn.slice(0, -1), restoredStatus.target_id];
    await assert.rejects(exec(binary, restoredAbort, { env: restoredEnv, timeout: 10000 }), error => /original activated PostgreSQL target/.test(error.stderr));
    await withHubRuntime(restoredEnv, async (request, address) => {
      assert.equal((await request('/whoami', undefined, agent.token)).agent_id, agent.agent_id);
      assert.equal((await request('/whoami', undefined, evidenceAgent.token)).agent_id, evidenceAgent.agent_id);
      assert.equal((await request('/whoami', { machine: 'frozen-probe' }, evidenceAgent.token, 409)).code, 'STORAGE_FROZEN');
      await callMCP(address, evidenceAgent.token, 1, 'initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'return-freeze-fixture', version: '1' },
      });
      const identity = await callMCP(address, evidenceAgent.token, 2, 'tools/call', { name: 'whoami', arguments: {} });
      assert.equal(Boolean(identity.isError), false);
      assert.equal(identity.structuredContent.data.agent_id, evidenceAgent.agent_id);
      assert.deepEqual(await request(`/projects/${evidenceProject}/tasks/${evidence.id}`, undefined, evidenceAgent.token), evidenceDetail);
      assert.deepEqual(await request(`/projects/${evidenceProject}/changes/return-checklist/pending`), frozenPending);
      const retention = { project: 'demo', file_keep_versions: 1, file_max_age_hours: 24, blob_min_age_hours: 24 };
      assert.equal((await request('/knowledge/retention', retention)).applied, false);
      assert.equal((await request('/knowledge/retention', { ...retention, apply: true }, undefined, 409)).code, 'STORAGE_FROZEN');
      const graph = graphChecks.find(check => check.path === '/graphs/query' && check.input.scope === 'default' && check.status === 200);
      assert.deepEqual(await request(graph.path, graph.input, reviewer.token), graph.response);
      assert.equal((await request('/tasks/create', { project: evidenceProject, title: 'Read-only restore', request_id: 'restore-frozen-write' }, undefined, 409)).code, 'STORAGE_FROZEN');
    });
    const returnSQLite = join(base, 'return-sqlite');
    const stageAt = output => ['db-cutover', 'stage-return', '-out', output, ...returnFlags(3)];
    const returnArgs = stageAt(returnSQLite);
    const stageEnv = { ...restoredEnv, MANTIS_CUTOVER_TARGET_KEY_FILE: returnKey };
    const rejectedOutput = join(base, 'rejected-protected-return');
    await assert.rejects(exec(binary, stageAt(rejectedOutput), { env: restoredEnv, timeout: 15000 }),
      error => /set MANTIS_CUTOVER_TARGET_KEY_FILE/.test(error.stderr));
    await assert.rejects(exec(binary, stageAt(rejectedOutput), {
      env: { ...stageEnv, MANTIS_CONTENT_KEY_FILE: wrongTargetKey }, timeout: 15000,
    }), error => /content keyring does not match/.test(error.stderr));
    await assert.rejects(exec(binary, stageAt(rejectedOutput), {
      env: { ...stageEnv, MANTIS_GRAPH_BLOB_DIR: '' }, timeout: 15000,
    }), error => /Set MANTIS_GRAPH_BLOB_DIR/.test(error.stderr));
    await assert.rejects(readdir(rejectedOutput), error => error.code === 'ENOENT');
    const restoredSQL = new URL(restoredDSN);
    restoredSQL.searchParams.delete('pool_max_conns');
    const sourceFence = mode => exec('psql', [restoredSQL.href, '-X', '-v', 'ON_ERROR_STOP=1', '-c',
      `ALTER TABLE mantis.tasks ${mode} TRIGGER mantis_staged_write_fence`], { timeout: 5000 });
    await sourceFence('DISABLE');
    try {
      await assert.rejects(exec(binary, stageAt(rejectedOutput), { env: stageEnv, timeout: 15000 }),
        error => /PostgreSQL staged cutover write fences do not match/.test(error.stderr));
    } finally {
      await sourceFence('ENABLE');
    }
    if (realGraphFixture) {
      const project = realGraphFixture.ref.project;
      const connection = [restoredSQL.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c'];
      const { stdout } = await exec('psql', [...connection,
        `SELECT key_id||':'||encode(verification_tag,'hex') FROM mantis.plan_content_keys WHERE project_id='${project}'`], { timeout: 5000 });
      assert.match(stdout.trim(), /^[A-Za-z0-9_.-]+:[0-9a-f]{64}$/);
      const [keyID, tag] = stdout.trim().split(':');
      const alterGraphLedger = query => exec('psql', [...connection,
        `BEGIN; ALTER TABLE mantis.plan_content_keys DISABLE TRIGGER mantis_staged_write_fence; ${query};
         ALTER TABLE mantis.plan_content_keys ENABLE TRIGGER mantis_staged_write_fence; COMMIT;`], { timeout: 5000 });
      await alterGraphLedger(`DELETE FROM mantis.plan_content_keys WHERE project_id='${project}'`);
      try {
        await assert.rejects(exec(binary, stageAt(rejectedOutput), { env: stageEnv, timeout: 15000 }),
          error => /staged content key ledger does not cover a PostgreSQL project envelope/.test(error.stderr));
        await assert.rejects(readdir(rejectedOutput), error => error.code === 'ENOENT');
      } finally {
        await alterGraphLedger(`INSERT INTO mantis.plan_content_keys VALUES('${tenant}','${project}','${keyID}',decode('${tag}','hex'))`);
      }
    }
    // Inject faults only into the isolated native restore, then restore the original row for each case.
    const alterRestoredRow = (relation, assignment, filter) => exec('psql', [restoredSQL.href, '-X', '-v', 'ON_ERROR_STOP=1', '-c',
      `BEGIN; ALTER TABLE mantis.${relation} DISABLE TRIGGER mantis_staged_write_fence;
       UPDATE mantis.${relation} SET ${assignment} WHERE project_id='${evidenceProject}' AND ${filter};
       ALTER TABLE mantis.${relation} ENABLE TRIGGER mantis_staged_write_fence; COMMIT;`], { timeout: 5000 });
    const corruptEnvelope = column => `${column}=set_byte(${column},octet_length(${column})-1,get_byte(${column},octet_length(${column})-1)#1)`;
    const invalidEnvelope = /frozen PostgreSQL content envelope failed authentication/;
    const documentFilter = "name='return-handbook.md' AND version=1";
    const previewFilter = `id='${nativePlan.apply.import_id}'`;
    const stageFilter = `id='${nativeStage.ref.stage_id}'`;
    const fileFilter = `stage_id='${nativeStage.ref.stage_id}'`;
    const nativeReviewFilter = "kind='review-task' AND request_id='return-review'";
    const nativeReviewBytes = await sql(`SELECT encode(body,'hex') FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND ${nativeReviewFilter}`);
    assert.match(nativeReviewBytes, /^[0-9a-f]+$/);
    const restoreReviewBody = `body=decode('${nativeReviewBytes}','hex')`;
    for (const [relation, filter, invalid, message, original = invalid] of [
      ['plan_documents', documentFilter, corruptEnvelope('content'), invalidEnvelope],
      ['plan_documents', documentFilter, 'content_size=content_size+1', /document does not match its recorded size/, 'content_size=content_size-1'],
      ['plan_previews', previewFilter, "fingerprint=repeat('0',64)", /candidate does not match its recorded coordinates/,
        `fingerprint='${nativePlan.apply.manifest_sha256}'`],
      ['plan_previews', previewFilter, corruptEnvelope('view'), invalidEnvelope],
      ['plan_previews', previewFilter, corruptEnvelope('result'), invalidEnvelope],
      ['plan_stages', stageFilter, 'expected_version=expected_version+1', /manifest does not match its recorded stage identifier/,
        'expected_version=expected_version-1'],
      ['plan_stages', stageFilter, corruptEnvelope('manifest'), invalidEnvelope],
      ['plan_stage_files', fileFilter, "path='unlisted.md'", /file is absent from its manifest/, "path='tasks.md'"],
      ['plan_stage_files', fileFilter, corruptEnvelope('content'), invalidEnvelope],
      ['memory_entries', "memory_key='native-return' AND version=2", corruptEnvelope('body'), invalidEnvelope],
      ['memory_entries', "memory_key='native-return' AND version=2", 'body_size=body_size+1', /memory does not match its recorded size/,
        'body_size=body_size-1'],
      ['memory_file_conflicts', `id='${nativeFileConflict.conflict_id}'`, corruptEnvelope('incoming_body'), invalidEnvelope],
      ['command_receipts', "kind='edit-task' AND request_id='native-agent-edit'",
        `body=convert_to(jsonb_set(convert_from(body,'UTF8')::jsonb,'{Project}','"other-project"')::text,'UTF8')`,
        /frozen task command receipt has invalid task coordinates/,
        `body=convert_to(jsonb_set(convert_from(body,'UTF8')::jsonb,'{Project}',to_jsonb('${evidenceProject}'::text))::text,'UTF8')`],
      ['command_receipts', nativeReviewFilter,
        "body=convert_to(jsonb_set(convert_from(body,'UTF8')::jsonb,'{Version}','0')::text,'UTF8')",
        /frozen PostgreSQL review receipt has invalid decision coordinates/, restoreReviewBody],
    ]) {
      await alterRestoredRow(relation, invalid, filter);
      try {
        await assert.rejects(exec(binary, stageAt(rejectedOutput), { env: stageEnv, timeout: 15000 }), error => message.test(error.stderr));
        await assert.rejects(readdir(rejectedOutput), error => error.code === 'ENOENT');
      } finally {
        await alterRestoredRow(relation, original, filter);
      }
    }
    const olderReviewReturn = join(base, 'return-old-review-receipt');
    await alterRestoredRow('command_receipts', "body=convert_to((convert_from(body,'UTF8')::jsonb-'task')::text,'UTF8')", nativeReviewFilter);
    try {
      const older = JSON.parse((await exec(binary, stageAt(olderReviewReturn), { env: stageEnv, timeout: 15000 })).stdout);
      assert.equal(older.copied.return_postgres_review_receipts, 1);
    } finally {
      await alterRestoredRow('command_receipts', restoreReviewBody, nativeReviewFilter);
    }
    const namespace = 'repo_' + hash(tenant + '\x00' + evidenceProject + '\x00' + nativeGraph.repository);
    const sourceGraphDirectory = join(restoredEnv.MANTIS_GRAPH_BLOB_DIR, namespace);
    const [sourceObjectName] = await readdir(sourceGraphDirectory);
    const sourceObjectPath = join(sourceGraphDirectory, sourceObjectName);
    const sourceObject = await readFile(sourceObjectPath);
    const corruptGraph = bytes => {
      const damaged = Buffer.from(bytes);
      damaged[damaged.length - 1] ^= 1;
      return damaged;
    };
    await writeFile(sourceObjectPath, corruptGraph(sourceObject));
    try {
      await assert.rejects(exec(binary, stageAt(rejectedOutput), { env: stageEnv, timeout: 15000 }),
        error => /encrypted graph does not match its stored size or checksum/.test(error.stderr));
      await assert.rejects(readdir(rejectedOutput), error => error.code === 'ENOENT');
    } finally {
      await writeFile(sourceObjectPath, sourceObject);
    }
    const originalStageEnv = { ...env, MANTIS_CUTOVER_TARGET_KEY_FILE: returnKey };
    const [returnStage, concurrentStage] = await Promise.all([stageEnv, originalStageEnv].map(async connection =>
      JSON.parse((await exec(binary, returnArgs, { env: connection, timeout: 15000 })).stdout)));
    assert.deepEqual(concurrentStage, returnStage);
    assert.equal(returnStage.phase, 'return-staged');
    assert.deepEqual(returnStage.deferred, {}, 'Owner and source key records must be explicitly reconciled before sealing');
    assert.equal(returnStage.reconciled.runtime_owners, 1);
    assert.equal(returnStage.reconciled.plan_content_keys, Number(await sql('SELECT count(*) FROM mantis.plan_content_keys')));
    assert.match(returnStage.target_sha256, /^[0-9a-f]{64}$/);
    const sourceOwnerDigest = hash(env.MANTIS_OWNER_TOKEN);
    assert.equal(JSON.stringify(returnStage).includes(sourceOwnerDigest), false);
    assert.equal(returnStage.postgres_return.epoch, 3);
    assert.ok(returnStage.copied.tasks >= 8);
    assert.equal(returnStage.copied.documents, documentCount + nativeDocuments.length + nativePlan.result.documents.length);
    assert.equal(returnStage.copied.document_command_receipts, sourceDocumentWrites.length + nativeDocuments.length);
    assert.ok(returnStage.copied.bundle_imports >= 4);
    assert.ok(returnStage.copied.bundle_stages >= 3);
    assert.ok(returnStage.copied.bundle_stage_files >= 2);
    assert.equal(returnStage.copied.repository_graph_snapshots, realGraphFixture ? 7 : 4);
    assert.equal(returnStage.copied.repository_graph_objects, realGraphFixture ? 7 : 4);
    assert.equal(returnStage.copied.repository_graph_builds, realGraphFixture ? 9 : 6);
    assert.equal(returnStage.copied.repository_graph_targets, realGraphFixture ? 7 : 5);
    for (const relation of ['plan_documents', 'plan_previews', 'plan_stages', 'plan_stage_files', 'plan_import_conflicts',
      'repository_graph_snapshots', 'repository_graph_builds', 'repository_graph_targets']) {
      assert.equal(Object.hasOwn(returnStage.deferred, relation), false, relation);
    }
    assert.equal(returnStage.copied.writeback_receipts, writebackChecks.length + 1);
    assert.equal(Object.hasOwn(returnStage.deferred, 'command_receipts'), false,
      'All command receipt families present in the fixture must be mapped');
    assert.equal(returnStage.copied.memories, staged.copied.memory_entries + 8);
    assert.equal(returnStage.copied.memory_tombstones, staged.copied.memory_tombstones + 1);
    assert.equal(returnStage.copied.memory_file_sync_conflicts, staged.copied.memory_file_conflicts + 1);
    assert.equal(returnStage.copied.memory_file_retention_pins, staged.copied.memory_file_pins + 1);
    assert.equal(returnStage.copied.memory_command_receipts, memoryReceipts.length + nativeMemoryReceipts.length);
    assert.equal(returnStage.copied.repository_command_receipts, (previousBinary ? 1 : 2) + (realGraphFixture ? 2 : 0));
    assert.equal(returnStage.copied.repository_ref_policy_receipts, previousBinary ? 1 : 2);
    assert.equal(returnStage.copied.graph_publication_receipts, (previousBinary ? 1 : 2) + (realGraphFixture ? 3 : 0));
    assert.equal(returnStage.copied.rule_sets, 2);
    assert.equal(returnStage.copied.rule_set_releases, 3);
    assert.equal(returnStage.copied.credential_grants, 2);
    assert.equal(returnStage.copied.rule_command_receipts, 2);
    for (const relation of ['memory_entries', 'memory_tombstones', 'memory_file_conflicts', 'memory_file_pins',
      'memory_search_outbox', 'memory_search_projection']) assert.equal(Object.hasOwn(returnStage.deferred, relation), false, relation);
    assert.equal(returnStage.copied.dispatches, 4);
    assert.equal(returnStage.copied.dispatch_bindings, 2);
    assert.equal(returnStage.copied.auto_dispatch_policies, 2);
    assert.equal(Object.hasOwn(returnStage.deferred, 'runner_dispatches'), false);
    const taskDetailCommands = taskCommands.filter(command => !command.path.startsWith('/tasks/create'));
    assert.equal(returnStage.copied.task_detail_command_receipts, taskDetailCommands.length + nativeTaskEdits.length,
      'Return staging must copy imported and native task-detail receipts');
    assert.equal(returnStage.copied.review_command_receipts, staged.copied.cutover_review_receipts);
    assert.equal(returnStage.copied.return_postgres_review_receipts, 1);
    assert.equal(returnStage.copied.return_postgres_creation_receipts, nativeCreations.length);
    assert.equal(returnStage.copied.claim_command_receipts, staged.copied.cutover_claim_receipts);
    assert.equal(returnStage.copied.return_postgres_claim_receipts,
      Number(await sql("SELECT count(*) FROM mantis.command_receipts WHERE kind IN ('claim-task','claim-next')")));
    assert.equal(returnStage.copied.handoff_requests, staged.copied.cutover_handoff_receipts);
    assert.equal(returnStage.copied.return_postgres_handoff_receipts, 1 + nativeContinuations.length);
    assert.equal(returnStage.copied.return_postgres_handoff_next_receipts, 3);
    assert.equal(Object.hasOwn(returnStage.deferred, 'cutover_claim_receipts'), false);
    assert.equal(Object.hasOwn(returnStage.deferred, 'cutover_handoff_receipts'), false);
    assert.equal(Object.hasOwn(returnStage.deferred, 'sqlite_submission_revision_writes'), false);
    assert.equal(returnStage.copied.task_creation_command_receipts, staged.copied.cutover_task_receipts - taskDetailCommands.length);
    assert.equal(Object.hasOwn(returnStage.deferred, 'cutover_task_receipts'), false);
    const returnDB = join(returnSQLite, 'mantis.db');
    assert.deepEqual((await cli('db-cutover', 'status', '-db', returnDB)).return_stage, returnStage);
    const artifact = await readFile(returnDB);
    assert.equal(artifact.includes(Buffer.from(env.MANTIS_OWNER_TOKEN)), false);
    assert.equal(artifact.includes(Buffer.from(sourceOwnerDigest)), false);
    assert.equal(artifact.includes(Buffer.from('Native doc V1')), false);
    assert.equal(artifact.includes(Buffer.from('Native return beacon current')), false);
    assert.equal(artifact.includes(Buffer.from('Offline native instructions')), false);
    await assert.rejects(exec(binary, returnArgs, {
      env: { ...stageEnv, MANTIS_CUTOVER_TARGET_KEY_FILE: wrongReturnKey }, timeout: 15000,
    }), error => /source content keyring does not match the frozen SQLite image/.test(error.stderr));
    assert.deepEqual(await readFile(returnDB), artifact);
    assert.deepEqual(JSON.parse((await exec(binary, returnArgs, { env: originalStageEnv, timeout: 15000 })).stdout), returnStage);
    await assert.rejects(exec(binary, ['db-cutover', 'stage-return', '-out', returnSQLite, ...returnFlags(4)],
      { env: stageEnv, timeout: 15000 }), error => /frozen return/.test(error.stderr));
    const emptyOutput = join(base, 'empty-but-existing');
    await mkdir(emptyOutput);
    await assert.rejects(exec(binary, stageAt(emptyOutput), { env: stageEnv, timeout: 15000 }));
    assert.deepEqual(await readdir(emptyOutput), []);
    const existingOutput = join(base, 'occupied-output');
    await mkdir(existingOutput);
    const sentinel = join(existingOutput, 'mantis.db');
    await writeFile(sentinel, 'unrelated data');
    await assert.rejects(exec(binary, ['db-cutover', 'stage-return', '-out', existingOutput, ...returnFlags(3)],
      { env: stageEnv, timeout: 15000 }));
    assert.equal(await readFile(sentinel, 'utf8'), 'unrelated data');
    await assert.rejects(exec(binary, ['db-cutover', 'abort', '-db', returnDB, '-id', 'return-proof', '-expected-epoch', '3'],
      { env, timeout: 10000 }), error => /reverse target is staged/.test(error.stderr));
    let sqliteGraphObjectName, targetMemoryCiphertext;
    const stagedDB = new DatabaseSync(returnDB);
    try {
      assert.throws(() => stagedDB.exec(`UPDATE tasks SET title='unexpected write' WHERE id='${evidence.id}'`), /MANTIS_STORAGE_FROZEN/);
      assert.throws(() => stagedDB.exec(`UPDATE storage_cutover SET phase='writable'`), /SQLite reverse target is staged/);
      const sharedCursor = stagedDB.prepare(`SELECT source_cursor,count(DISTINCT cursor) AS copies FROM return_event_origins
        WHERE project IN ('demo',?) GROUP BY source_cursor HAVING count(*)=2 ORDER BY source_cursor LIMIT 1`).get(evidenceProject);
      assert.equal(sharedCursor.copies, 2);
      assert.equal(stagedDB.prepare(`SELECT id FROM hub_content_keys`).get().id, 'sqlite-return');
      for (const [table, column] of [['documents', 'content'], ['bundle_imports', 'payload'], ['bundle_stage_files', 'content'],
        ['memories', 'body'], ['memory_file_sync_conflicts', 'incoming_body'], ['bundle_import_conflicts', 'message_ciphertext']]) {
        const result = stagedDB.prepare(`SELECT count(*) AS wrong FROM ${table} WHERE substr(${column},6,13)<>CAST('sqlite-return' AS BLOB)`).get();
        assert.equal(result.wrong, 0, table);
      }
      assert.equal(stagedDB.prepare(`SELECT count(*) AS protected FROM bundle_import_conflicts WHERE project='demo'
        AND message='' AND substr(message_ciphertext,1,4)=x'4d484301'`).get().protected, 2);
      assert.deepEqual(stagedDB.prepare(`SELECT typeof(reviewed_at) AS time_type, reviewed_by FROM bundle_import_conflicts
        WHERE project='demo' ORDER BY reviewed_at NULLS FIRST`).all().map(row => [row.time_type, row.reviewed_by]),
      [['null', null], ['integer', 'owner']]);
      assert.equal(stagedDB.prepare(`SELECT version FROM memory_file_retention_pins WHERE project=? AND key=?`)
        .get(evidenceProject, `${nativeFile.machine}/${nativeFile.logical_path}`).version, 1);
      const retainedRunner = stagedDB.prepare(`SELECT return_postgres_tenant,return_lease_generation,return_auto_policy_version
        FROM dispatches WHERE project=? AND request_id=?`).get(evidenceProject, nativeRunner.request.request_id);
      assert.equal(retainedRunner.return_postgres_tenant, tenant);
      assert.ok(retainedRunner.return_lease_generation > 0);
      assert.equal(retainedRunner.return_auto_policy_version, 0);
      assert.equal(stagedDB.prepare(`SELECT version FROM auto_dispatch_policies WHERE project=?`).get(evidenceProject).version, 2);
      assert.equal(stagedDB.prepare(`SELECT count(*) AS active FROM runner_dispatch_outbox`).get().active, 0);
      targetMemoryCiphertext = Buffer.from(stagedDB.prepare(`SELECT body FROM memories WHERE project=? AND key=? AND version=2`)
        .get(evidenceProject, nativeMemory.key).body);
      sqliteGraphObjectName = stagedDB.prepare(`SELECT object_sha256 FROM repository_graph_objects WHERE repository_id=?`).get(nativeGraph.repository).object_sha256;
    } finally {
      stagedDB.close();
    }
    const damagedMemoryTarget = join(base, 'damaged-memory-return');
    await cp(returnSQLite, damagedMemoryTarget, { recursive: true });
    const damagedDB = Buffer.from(artifact);
    const storedBody = damagedDB.indexOf(targetMemoryCiphertext);
    assert.ok(storedBody >= 0);
    damagedDB[storedBody + targetMemoryCiphertext.length - 1] ^= 1;
    await writeFile(join(damagedMemoryTarget, 'mantis.db'), damagedDB);
    await assert.rejects(exec(binary, stageAt(damagedMemoryTarget), { env: stageEnv, timeout: 15000 }),
      error => /frozen memory revision failed content authentication/.test(error.stderr));
    assert.deepEqual(await readFile(join(damagedMemoryTarget, 'mantis.db')), damagedDB);
    const modifiedTaskTarget = join(base, 'modified-task-return');
    await cp(returnSQLite, modifiedTaskTarget, { recursive: true });
    const modifiedDB = new DatabaseSync(join(modifiedTaskTarget, 'mantis.db'));
    try {
      const name = 'mantis_cutover_fence_update_tasks';
      const { sql: definition } = modifiedDB.prepare('SELECT sql FROM sqlite_schema WHERE name=?').get(name);
      modifiedDB.exec(`BEGIN; DROP TRIGGER ${name}`);
      modifiedDB.prepare("UPDATE tasks SET title='Unexpected edit' WHERE id=?").run(evidence.id);
      modifiedDB.exec(definition + '; COMMIT');
      assert.ok((await stat(join(modifiedTaskTarget, 'mantis.db-wal'))).size > 32);
      await assert.rejects(exec(binary, stageAt(modifiedTaskTarget), { env: stageEnv, timeout: 15000 }),
        error => /SQLite return target rows do not match the staged checksum/.test(error.stderr));
    } finally {
      modifiedDB.close();
    }
    const missingFenceTarget = join(base, 'missing-fence-return');
    await cp(returnSQLite, missingFenceTarget, { recursive: true });
    const missingFenceDB = new DatabaseSync(join(missingFenceTarget, 'mantis.db'));
    try {
      missingFenceDB.exec('DROP TRIGGER mantis_cutover_fence_update_tasks');
    } finally {
      missingFenceDB.close();
    }
    await assert.rejects(exec(binary, stageAt(missingFenceTarget), { env: stageEnv, timeout: 15000 }),
      error => /missing the expected writer fence/.test(error.stderr));
    const sqliteObjectPath = join(returnDB + '.graphs', nativeGraph.repository, sqliteGraphObjectName + '.json');
    const sqliteObject = await readFile(sqliteObjectPath);
    assert.equal(hash(sqliteObject), sqliteGraphObjectName);
    assert.notEqual(sqliteGraphObjectName, sourceObjectName.slice(0, -5));
    assert.equal(sqliteObject.subarray(0, 4).toString('hex'), '4d484301');
    assert.equal(sqliteObject.subarray(5, 5 + sqliteObject[4]).toString(), 'sqlite-return');
    assert.equal(sqliteObject.includes(Buffer.from('Published after PostgreSQL activation')), false);
    const invalidSQLiteObject = corruptGraph(sqliteObject);
    await writeFile(sqliteObjectPath, invalidSQLiteObject);
    try {
      await assert.rejects(exec(binary, returnArgs, { env: stageEnv, timeout: 15000 }),
        error => /frozen SQLite graph object does not match its checksum/.test(error.stderr));
      assert.deepEqual(await readFile(sqliteObjectPath), invalidSQLiteObject);
    } finally {
      await writeFile(sqliteObjectPath, sqliteObject);
    }
    const sqliteEnv = { ...restoredEnv, MANTIS_CONTENT_KEY_FILE: returnKey };
    await assert.rejects(exec(binary, ['serve', '-driver', 'sqlite', '-db', returnDB, '-listen', '127.0.0.1:0'], {
      env: { ...sqliteEnv, MANTIS_OWNER_TOKEN: randomBytes(32).toString('hex') }, timeout: 8000,
    }), error => /configured Owner credential does not match the PostgreSQL return source/.test(error.stderr));
    await assert.rejects(exec(binary, ['serve', '-driver', 'sqlite', '-db', join(modifiedTaskTarget, 'mantis.db'), '-listen', '127.0.0.1:0'], {
      env: sqliteEnv, timeout: 8000,
    }), error => /SQLite return target rows do not match the staged checksum/.test(error.stderr));
    await withHubRuntime(sqliteEnv, async (request, address) => {
      assert.equal((await request('/whoami', undefined, agent.token)).agent_id, agent.agent_id);
      assert.equal((await request('/whoami', undefined, evidenceAgent.token)).agent_id, evidenceAgent.agent_id);
      assert.equal((await request('/whoami', undefined, reviewer.token)).reviewer, true);
      assert.equal((await request('/whoami', { machine: 'frozen-probe' }, evidenceAgent.token, 409)).code, 'STORAGE_FROZEN');
      const evidencePath = `/projects/${evidenceProject}/tasks/${evidence.id}`;
      const actual = await request(evidencePath, undefined, evidenceAgent.token);
      assert.deepEqual([actual.title, actual.status, actual.submission_revision],
        [evidenceDetail.title, evidenceDetail.status, evidenceDetail.submission_revision]);
      assert.deepEqual(actual.notes.map(note => [note.kind, note.body]), evidenceDetail.notes.map(note => [note.kind, note.body]));
      await request(evidencePath, undefined, agent.token, 403);
      assert.deepEqual(await request(`/projects/${evidenceProject}/changes/return-checklist/pending`), frozenPending);
      for (const check of writebackChecks) {
        assert.deepEqual(await request(check.receipt_path), check.record);
      }
      const timeCoordinates = (key, value) => (['created_at', 'deleted_at', 'resolved_at'].includes(key) && typeof value === 'string') ? Date.parse(value) : value;
      const normalizeMemory = value => JSON.parse(JSON.stringify(value, timeCoordinates));
      const memoryToken = role => ({ agent: agent.token, reviewer: reviewer.token })[role];
      for (const check of memoryChecks) {
        const result = await request(check.path, check.input, memoryToken(check.role), check.status);
        if (check.status === 200) assert.deepEqual(result, check.response);
      }
      for (const check of nativeMemoryChecks) {
        assert.deepEqual(normalizeMemory(await request(check.path, check.input, check.token)), normalizeMemory(check.saved));
      }
      await request('/memory/get', { ...nativeRetired, version: 1 }, evidenceAgent.token, 404);
      await request('/memory/get', nativeMemory, agent.token, 403);
      await request('/memory/get', { ...nativePrivate, owner: evidenceAgent.agent_id }, memoryReader.token, 403);
      await request('/memory/files/conflicts/get', nativeFileConflict, evidenceAgent.token, 403);
      await request('/memory/get', { ...nativeMemory, version: 1 }, scopedMemoryReader.token, 403);
      await request('/memory/search', { project: evidenceProject, text: 'native return beacon' }, scopedMemoryReader.token, 403);
      for (const check of memoryReceipts) {
        assert.deepEqual(await request(check.path, check.input, memoryToken(check.role)), check.response);
        if (check.changed) {
          assert.equal((await request(check.path, check.changed, memoryToken(check.role), 409)).code, 'CONFLICT');
        }
      }
      for (const check of nativeMemoryReceipts) {
        assert.deepEqual(await request(check.path, check.input, check.token), check.saved);
        if (check.changed) {
          assert.equal((await request(check.path, { ...check.input, ...check.changed }, check.token, 409)).code, 'CONFLICT');
        }
      }
      if (!previousBinary) {
        assert.deepEqual(await request(branchEndpoint, originalObservation), originalBranchReceipt);
        assert.deepEqual(await request(policyEndpoint, sourcePolicy), sourcePolicyReceipt);
        const { path, input, response } = sourceGraphPublication;
        assert.deepEqual(await request(path, input), response);
        assert.equal((await request(graphPath + '/graphs/status', undefined, reviewer.token)).snapshot.commit, newHead);
      }
      assert.deepEqual(await request(nativeGraphPublication.path, nativeGraphPublication.input), nativeGraphPublication.response);
      assert.deepEqual(await request(branchEndpoint, nativeBranchReceipt.observation), nativeBranchReceipt.response);
      assert.equal((await request(branchEndpoint, { ...nativeBranchReceipt.observation, expected_version: 1 }, undefined, 409)).code, 'CONFLICT');
      assert.deepEqual(await request(policyEndpoint, nativePolicyReceipt.input), nativePolicyReceipt.response);
      assert.equal((await request(policyEndpoint, { ...nativePolicyReceipt.input, grants: {} }, undefined, 409)).code, 'CONFLICT');
      assert.deepEqual(await request(nativePolicyReceipt.path), nativePolicyReceipt.current);
      const ruleToken = role => ({ agent: agent.token, reviewer: reviewer.token })[role];
      for (const check of ruleChecks) {
        const result = await request(check.path, check.input, ruleToken(check.role), check.status, check.method);
        if (check.status === 200) assert.deepEqual(result, check.expected);
      }
      assert.deepEqual(await request(nativeRules.nativeDraftPath, undefined, evidenceAgent.token), nativeRules.nativeDraftState);
      await request(nativeRules.nativeDraftPath, undefined, memoryReader.token, 403);
      assert.deepEqual(await request(`/projects/${evidenceProject}/agents/${evidenceAgent.agent_id}/rule-grants`), [nativeRules.savedGrant]);
      assert.deepEqual(await request('/rule-sets/releases', nativeRules.nativePublish), nativeRules.nativeRelease);
      assert.deepEqual(await request('/rules/workspaces/sync', nativeRules.nativeSync, evidenceAgent.token), nativeRules.nativeSyncReceipt);
      assert.deepEqual(await request('/rules/workspaces/sync', syncRules, agent.token), originalSync);
      assert.equal((await request('/rules/workspaces/sync', { ...nativeRules.nativeSync, expected_revision: 1 }, evidenceAgent.token, 409)).code, 'CONFLICT');
      assert.deepEqual(await request(runnerViewPath, undefined, agent.token), originalRunnerView);
      assert.deepEqual(await request('/projects/demo/dispatches', undefined, agent.token), originalDispatchList);
      assert.deepEqual(await request(`/projects/${evidenceProject}/dispatches`), nativeRunner.history);
      await request(nativeRunner.viewPath, undefined, agent.token, 403);
      assert.deepEqual(await request(nativeRunner.viewPath, undefined, evidenceAgent.token), nativeRunner.view);
      assert.deepEqual(await request(`/projects/${evidenceProject}/dispatch-auto`), nativeRunner.policy);
      assert.deepEqual(await request('/dispatches/submit', runnerRequest, agent.token), runnerReceipt);
      if (originalRunnerControl) assert.deepEqual(await request('/dispatches/reconcile', sourceRunnerControl), originalRunnerControl);
      if (originalCancellation) assert.deepEqual(await request('/dispatches/reconcile', sourceCancellation), originalCancellation);
      assert.deepEqual(await request('/dispatches/reconcile', nativeRunner.control), nativeRunner.controlReceipt);
      assert.deepEqual(await request('/dispatches/reconcile', nativeRunner.cancellation), nativeRunner.cancellationReceipt);
      assert.equal((await request('/dispatches/reconcile', { ...nativeRunner.control, action: 'retry' }, undefined, 409)).code, 'CONFLICT');
      console.log('SQLite and PostgreSQL preserved settled Runner control receipts after the return cutover.');
      console.log('SQLite and PostgreSQL preserved Runner cancellation receipts after the return cutover.');
      assert.deepEqual(await request('/dispatches/submit', { ...nativeRunner.request, labels: ['native-evidence', 'native-run'] }, evidenceAgent.token), nativeRunner.receipt);
      assert.equal((await request('/dispatches/submit', { ...nativeRunner.request, labels: ['changed'] }, evidenceAgent.token, 409)).code, 'CONFLICT');
      assert.equal((await request('/dispatches/submit', nativeRunner.request, nativeRunner.otherToken, 409)).code, 'CONFLICT');
      const resumeRunner = { project: evidenceProject, request_id: nativeRunner.request.request_id, resume: true };
      assert.deepEqual(await request('/dispatches/submit', resumeRunner, evidenceAgent.token), nativeRunner.receipt);
      assert.equal((await request('/dispatches/submit', resumeRunner, nativeRunner.otherToken, 404)).code, 'NOT_FOUND');
      assert.equal(runs.size, 2);
      const listInput = { project: evidenceProject, limit: 1 };
      const local = await request('/memory/list', listInput, evidenceAgent.token);
      assert.ok(local.next_cursor);
      await request('/memory/list', { ...listInput, cursor: postgresMemoryCursor }, evidenceAgent.token, 400);
      const search = { project: evidenceProject, scope: 'project', text: 'native return beacon' };
      assert.deepEqual((await request('/memory/search', search, evidenceAgent.token)).map(item => item.body), ['Native return beacon current']);
      const exported = await request('/memory/export', { project: evidenceProject, format: 'jsonl' }, memoryReader.token);
      assert.deepEqual(exported.content.trim().split('\n').map(line => JSON.parse(line).scope).sort(), ['project', 'task']);
      const rebuilt = await request('/memory/search/rebuild', { project: evidenceProject });
      assert.equal(rebuilt.indexed, 3);
      const actualReceipt = await request(nativeReceiptPath);
      assert.deepEqual({ ...actualReceipt, recorded_at: Date.parse(actualReceipt.recorded_at) },
        { ...nativeReceipt, recorded_at: Date.parse(nativeReceipt.recorded_at) });
      const normalizeTime = entry => ({ ...entry, created_at: Date.parse(entry.created_at) });
      for (const check of documents) assert.deepEqual(await request('/documents/get', check.input, agent.token), check.response);
      for (const check of nativeDocuments) {
        assert.deepEqual(normalizeTime(await request('/documents/get', check.input, evidenceAgent.token)), normalizeTime(check.response));
        await request('/documents/get', check.input, agent.token, 403);
      }
      await callMCP(address, evidenceAgent.token, 1, 'initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'return-docs-fixture', version: '1' },
      });
      const binaryDoc = nativeDocuments.at(-1);
      const mcpDocument = await callMCP(address, evidenceAgent.token, 2, 'tools/call', { name: 'get_document', arguments: binaryDoc.input });
      assert.equal(Boolean(mcpDocument.isError), false);
      assert.deepEqual(normalizeTime(mcpDocument.structuredContent.data), normalizeTime(binaryDoc.response));
      const mcpMemory = await callMCP(address, evidenceAgent.token, 6, 'tools/call', { name: 'memory_search', arguments: search });
      assert.equal(Boolean(mcpMemory.isError), false);
      assert.deepEqual(mcpMemory.structuredContent.data.map(item => item.body), ['Native return beacon current']);
      await callMCP(address, scopedMemoryReader.token, 7, 'initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'return-memory-fixture', version: '1' },
      });
      const scopedMemory = await callMCP(address, scopedMemoryReader.token, 8, 'tools/call', {
        name: 'memory_get', arguments: { ...nativeMemory, version: 2 },
      });
      assert.equal(Boolean(scopedMemory.isError), false);
      assert.equal(scopedMemory.structuredContent.data.body, 'Native return beacon current');
      assert.deepEqual((await request(nativePlanPath + '/imports')).map(normalizeTime), nativeHistory.map(normalizeTime));
      await request(nativePlanPath + '/imports', undefined, evidenceAgent.token, 403);
      assert.deepEqual(await request(planChecks.history_path), planChecks.history);
      assert.deepEqual(await request(planChecks.conflict_path), planChecks.conflicts);
      assert.deepEqual(await request('/openspec/import/apply', publishedPlan.input), publishedPlan.response);
      assert.deepEqual(await request('/openspec/import/apply', nativePlan.apply), nativePlan.result);
      assert.deepEqual(await request('/openspec/stages/preview', completedStage.ref), pendingPreview);
      for (const check of graphChecks) {
        const token = check.role === 'agent' ? agent.token : reviewer.token;
        const result = await request(check.path, check.input, token, check.status);
        if (check.status === 200) assert.deepEqual(result, check.response);
      }
      const actualGraph = await request('/graphs/query', nativeGraph.query, evidenceAgent.token);
      const mcpGraph = await callMCP(address, evidenceAgent.token, 3, 'tools/call', { name: 'query_repo_graph', arguments: nativeGraph.query });
      assert.equal(Boolean(mcpGraph.isError), false);
      assert.deepEqual(mcpGraph.structuredContent.data, actualGraph);
      actualGraph.status.snapshot.created_at = Date.parse(actualGraph.status.snapshot.created_at);
      nativeGraph.response.status.snapshot.created_at = Date.parse(nativeGraph.snapshot.created_at);
      assert.deepEqual(actualGraph, nativeGraph.response);
      await request('/graphs/query', nativeGraph.query, agent.token, 403);
      if (realGraphFixture) {
        await callMCP(address, realGraphFixture.reader, 4, 'initialize', {
          protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'real-codegraph-return', version: '1' },
        });
        const { ref, branch, base, feature, next } = realGraphFixture;
        for (const [coordinate, commit, callee] of [
          [{ scope: 'default' }, next, 'CheckPublishedLedger'],
          [{ scope: 'branch', branch }, feature, 'CheckFeatureLedger'],
          [{ scope: 'commit', commit: base }, base, 'CheckLedger'],
        ]) {
          const reply = await callMCP(address, realGraphFixture.reader, 5, 'tools/call', {
            name: 'query_repo_graph', arguments: { ...ref, ...coordinate, symbol: 'Refund', depth: 1, direction: 'outgoing', edge_kind: 'calls' },
          });
          assert.equal(Boolean(reply.isError), false);
          const graph = reply.structuredContent.data;
          assert.equal(graph.status.snapshot.commit, commit);
          assert.match(graph.status.snapshot.indexer_version, /^codegraph-/);
          const nodes = Object.fromEntries(graph.nodes.map(node => [node.id, node.name]));
          assert.ok(graph.edges.some(edge => edge.kind === 'calls' && nodes[edge.source] === 'Refund' && nodes[edge.target] === callee));
        }
        console.log('SQLite MCP queried the real CodeGraph default, development and historical snapshots after reverse staging.');
      }
      assert.equal((await request('/tasks/create', { project: evidenceProject, title: 'Read-only staging',
        request_id: 'stage-frozen-write' }, undefined, 409)).code, 'STORAGE_FROZEN');
    }, ['-driver', 'sqlite', '-db', returnDB]);
    // Only the disposable copy is made writable to exercise business continuation.
    const writableReturn = join(base, 'test-only-continuation.sqlite');
    await copyFile(returnDB, writableReturn);
    await cp(returnDB + '.graphs', writableReturn + '.graphs', { recursive: true });
    const disposableDB = new DatabaseSync(writableReturn);
    try {
      for (const { name } of disposableDB.prepare(`SELECT name FROM sqlite_schema WHERE type='trigger'
        AND name GLOB 'mantis_cutover_fence_*'`).all()) {
        disposableDB.exec('DROP TRIGGER "' + name.replaceAll('"', '""') + '"');
      }
      disposableDB.exec("DELETE FROM storage_return_stage; UPDATE storage_cutover SET phase='writable'");
    } finally {
      disposableDB.close();
    }
    await withHubRuntime(sqliteEnv, async (request, address) => {
      for (const { draft, meta } of sourceDocumentWrites.concat(nativeDocuments)) {
        assert.deepEqual(await request('/documents', draft), meta);
      }
      await callMCP(address, sqliteEnv.MANTIS_OWNER_TOKEN, 1, 'initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'document-receipt-replay', version: '1' },
      });
      const originalDocument = nativeDocuments[0];
      const replayedDocument = await callMCP(address, sqliteEnv.MANTIS_OWNER_TOKEN, 2, 'tools/call', {
        name: 'put_document', arguments: originalDocument.draft,
      });
      assert.deepEqual(replayedDocument.structuredContent.data, originalDocument.meta);
      const originalMemory = nativeMemoryReceipts.find(({ path }) => path === '/memory');
      const replayedMemory = await callMCP(address, sqliteEnv.MANTIS_OWNER_TOKEN, 3, 'tools/call', {
        name: 'memory_put', arguments: originalMemory.input,
      });
      assert.deepEqual(replayedMemory.structuredContent.data, originalMemory.saved);
      await request('/documents', { ...originalDocument.draft, content: Buffer.from('Different document').toString('base64') }, undefined, 409);
      await request('/tasks/create', { project: 'demo', title: 'Eligible after return', labels: ['later'], request_id: 'for-historical-empty-replay' });
      await request('/tasks/create', { project: evidenceProject, title: 'Eligible after return', labels: ['native-empty-a', 'native-empty-b'],
        request_id: 'for-native-empty-replay' });
      await request('/tasks/create', { project: 'return-handoff-empty', title: 'Candidate added after empty continuation', request_id: 'post-empty-candidate' });
      const replayEdits = [...taskDetailCommands.map(command => ({ ...command, token: agent.token })), ...nativeTaskEdits];
      const trackedState = ['/projects/demo/snapshot', `/projects/${evidenceProject}/snapshot`,
        '/projects/demo/changes/cutover-writeback/pending', `/projects/demo/changes/${writtenTask.change}/pending`,
        `/projects/${evidenceProject}/changes/return-checklist/pending`, ...nativeContinuations.map(({ project }) => `/projects/${project}/snapshot`)];
      const beforeReplay = await Promise.all(trackedState.map(path => request(path)));
      assert.equal((await request('/tasks/claim', originalClaim, agent.token, 409)).code, 'LEASE_LOST');
      assert.equal((await request('/tasks/claim', { ...originalClaim, task_id: follower.id }, agent.token, 409)).code, 'CONFLICT');
      assert.equal(await request('/tasks/next', emptyClaim, agent.token), null);
      assert.equal((await request('/tasks/claim', nativePointClaim, evidenceAgent.token, 409)).code, 'LEASE_LOST');
      assert.equal((await request('/tasks/claim', { ...nativePointClaim, task_id: nativeRunner.receipt.task_id },
        evidenceAgent.token, 409)).code, 'CONFLICT');
      assert.equal((await request('/tasks/claim', nativePointClaim, nativeRunner.otherToken, 409)).code, 'LEASE_LOST');
      assert.equal(await request('/tasks/next', { ...nativeEmptyClaim, labels: ['native-empty-a', 'native-empty-b'] }, evidenceAgent.token), null);
      const originalNativeHandoff = await request('/tasks/handoff', nativeHandoff.input, evidenceAgent.token);
      for (const field of ['id', 'status', 'version', 'submission_revision', 'snapshot']) {
        assert.deepEqual(originalNativeHandoff.task[field], nativeHandoff.response.task[field], field);
      }
      assert.equal(originalNativeHandoff.next, null);
      assert.equal((await request('/tasks/handoff', { ...nativeHandoff.input, claim_next: true }, evidenceAgent.token, 409)).code, 'CONFLICT');
      for (const { mode, input, response, token } of nativeContinuations.filter(entry => entry.mode !== 'unfinished')) {
        const replay = await request('/tasks/handoff', input, token);
        for (const field of ['id', 'status', 'version', 'submission_revision']) assert.equal(replay.task[field], response.task[field]);
        assert.equal(replay.next, null);
        assert.equal(Boolean(replay.next_lease_lost), mode === 'issued');
      }
      const lostHandoff = { task: issuedNext.task, next: null, next_lease_lost: true };
      for (const [input, response] of [[pendingRequest, pending], [nextHandoff, lostHandoff], [emptyHandoff, emptyNext], [legacyHandoff, lostHandoff],
        [postgresResolvedHandoff, lostHandoff]]) {
        assert.deepEqual(await request('/tasks/handoff', input, agent.token), response);
        assert.equal((await request('/tasks/handoff', { ...input, note: 'Changed historical handoff' }, agent.token, 409)).code, 'CONFLICT');
      }
      for (const { path, input, token, response, changed } of replayEdits) {
        const detailPath = `/projects/${input.project}/tasks/${input.task_id}`;
        const before = await request(detailPath, undefined, token);
        assert.deepEqual(await request(path, input, token), response, input.request_id);
        assert.equal((await request(path, changed, token, 409)).code, 'CONFLICT');
        assert.deepEqual(await request(detailPath, undefined, token), before, 'A retry must leave the current task untouched');
      }
      for (const { path, input, response, changed } of taskCommands.filter(command => command.path.startsWith('/tasks/create'))) {
        assert.deepEqual(await request(path, input, agent.token), response, 'Returned SQLite creation must keep the original task IDs');
        assert.equal((await request(path, changed, agent.token, 409)).code, 'CONFLICT');
      }
      assert.deepEqual(await request('/tasks/create', legacyCreateInput), task, 'Replay a creation from the pre-SQL-021 receipt table');
      assert.deepEqual(await request('/tasks/create', followerCreateInput), follower);
      for (const { path, input, token, response, changed } of nativeCreations) {
        assert.deepEqual(await request(path, input, token), response, 'PostgreSQL-native creation must return its original tasks');
        assert.equal((await request(path, changed, token, 409)).code, 'CONFLICT');
      }
      const single = nativeCreations.find(command => command.input.request_id === 'return-runner-task');
      const { project: singleProject, request_id: singleID, ...singleDraft } = single.input;
      assert.deepEqual(await request('/tasks/create-batch', { project: singleProject, request_id: singleID,
        tasks: [{ ref: 'task', ...singleDraft, labels: [...singleDraft.labels].reverse() }] }),
      { tasks: [{ ref: 'task', task: single.response }] });
      const batchCreation = nativeCreations.find(command => command.path === '/tasks/create-batch');
      await request(batchCreation.path, batchCreation.input, memoryReader.token, 403);
      const agentUpdate = nativeTaskEdits.find(command => command.input.request_id === 'native-agent-edit');
      await request(agentUpdate.path, agentUpdate.input, memoryReader.token, 403);
      assert.deepEqual(await request('/tasks/review', query, reviewer.token), originalReview, 'Replay the original SQLite approval after return');
      assert.deepEqual(await request('/tasks/review', writtenReviewInput, reviewer.token), writtenReview, 'Replay after tasks.md writeback without replacing history');
      assert.equal((await request('/tasks/review', { ...query, note: 'Changed approval' }, reviewer.token, 409)).code, 'CONFLICT');
      await request('/tasks/review', query, agent.token, 403);
      assert.deepEqual(await request('/tasks/review', nativeReview.input), nativeReview.response,
        'A PostgreSQL-native approval must replay its original response after returning to SQLite');
      assert.equal((await request('/tasks/review', { ...nativeReview.input, note: 'Changed native approval' }, undefined, 409)).code, 'CONFLICT');
      assert.equal((await request('/tasks/review', { ...nativeReview.input,
        expected_submission_revision: nativeReview.input.expected_submission_revision + 1 }, undefined, 409)).code, 'CONFLICT');
      await request('/tasks/review', nativeReview.input, evidenceAgent.token, 403);
      assert.deepEqual(await Promise.all(trackedState.map(path => request(path))), beforeReplay,
        'Receipt replay and refusal must leave snapshots, event cursors and pending writeback untouched');
      const [firstContinuation, duplicateContinuation] = await Promise.all([1, 2].map(() =>
        request('/tasks/handoff', unresolvedHistoricalHandoff, agent.token)));
      assert.ok(firstContinuation.next?.claim_token);
      assert.deepEqual(duplicateContinuation, firstContinuation);
      const next = firstContinuation.next;
      await request('/tasks/release', { project: 'demo', task_id: next.id, claim_token: next.claim_token,
        lease_generation: next.lease_generation, request_id: 'release-resolved-historical-next', reason: 'Conclude the continuation fixture' }, agent.token);
      assert.deepEqual(await request('/tasks/handoff', unresolvedHistoricalHandoff, agent.token), lostHandoff);
      const unfinished = nativeContinuations.find(entry => entry.mode === 'unfinished');
      const [resumed, duplicate] = await Promise.all([1, 2].map(() => request('/tasks/handoff', unfinished.input, unfinished.token)));
      assert.ok(resumed.next?.claim_token);
      assert.deepEqual(duplicate, resumed);
      const lease = resumed.next;
      await request('/tasks/release', { project: unfinished.project, task_id: lease.id, claim_token: lease.claim_token,
        lease_generation: lease.lease_generation, request_id: 'release-sqlite-native-next', reason: 'Conclude native continuation in SQLite' }, unfinished.token);
      const completed = await request('/tasks/handoff', unfinished.input, unfinished.token);
      assert.equal(completed.next, null);
      assert.equal(completed.next_lease_lost, true);
      const returnedAck = { project: evidenceProject, change: 'return-checklist', tasks: frozenPending,
        confirmation_id: 'confirmed-after-return', file_sha256: hash('- [x] 1.1 Approved after activation\n'),
        repository_id: frozenPending[0].source.repository_id, source_path: frozenPending[0].source.path };
      assert.equal((await request('/openspec/ack', { ...returnedAck, tasks: [{ ...frozenPending[0], submission_revision: 2 }] },
        undefined, 409)).code, 'CONFLICT');
      const checkout = join(base, 'return-checklist-checkout');
      await exec('git', ['init', '-q', '--template=', checkout], { timeout: 5000 });
      await exec('git', ['-C', checkout, 'remote', 'add', 'origin', 'https://fixture.invalid/team/return.git'], { timeout: 5000 });
      const checklist = join(checkout, frozenPending[0].source.path);
      await mkdir(dirname(checklist), { recursive: true });
      await writeFile(checklist, '- [ ] 1.1 Approved after activation\n');
      await exec('git', ['-C', checkout, 'add', '--', frozenPending[0].source.path], { timeout: 5000 });
      const synchronize = async () => JSON.parse((await exec(binary, ['sync', '-url', address, '-project', evidenceProject,
        '-change', 'return-checklist', '-file', checklist], { env: { ...sqliteEnv, MANTIS_TOKEN: sqliteEnv.MANTIS_OWNER_TOKEN }, timeout: 10000 })).stdout);
      assert.deepEqual(await synchronize(), { written: 1, acknowledged: 1 });
      assert.equal(await readFile(checklist, 'utf8'), '- [x] 1.1 Approved after activation\n');
      assert.deepEqual(await request(`/projects/${evidenceProject}/changes/return-checklist/pending`), []);
      assert.deepEqual(await synchronize(), { written: 0, acknowledged: 0 });
      const runnerTask = { project: evidenceProject, task_id: nativeRunner.receipt.task_id };
      const prior = await request(`/projects/${evidenceProject}/tasks/${runnerTask.task_id}`, undefined, evidenceAgent.token);
      assert.equal(prior.attempt, 2);
      assert.equal(prior.submission_revision, 1);
      await request('/tasks/review', { ...runnerTask, verdict: 'reject', expected_submission_revision: 1,
        review_request_id: 'reject-returned-run', note: 'Re-submit after engine migration' });
      const nextLease = await request('/tasks/claim', { ...runnerTask, request_id: 'claim-returned-run' }, evidenceAgent.token);
      const nextSubmission = await request('/tasks/handoff', { ...runnerTask, claim_token: nextLease.claim_token,
        lease_generation: nextLease.lease_generation, request_id: 'resubmit-returned-run', to_status: 'review',
        note: 'Second submission on SQLite' }, evidenceAgent.token);
      assert.equal(nextSubmission.task.attempt, 3);
      assert.equal(nextSubmission.task.submission_revision, 2);
      const ruleRelease = await request('/rule-sets/releases', { rule_set: nativeRules.slug, expected_release: 1,
        expected_draft_digest: nativeRules.nativeDraftState.draft_digest, request_id: 'return-publish-draft' });
      assert.equal(ruleRelease.release, 2);
      const resolution = await request('/memory/files/conflicts/resolve', { ...nativeFileConflict,
        expected_version: 2, resolution: 'incoming', request_id: 'return-finish-file' });
      assert.equal(resolution.head.version, 3);
      assert.equal((await request('/memory/files/get', nativeFile)).body, 'Offline native instructions');
      await request('/openspec/stages/files', nativeStage.remaining);
      const preview = await request('/openspec/stages/preview', nativeStage.ref);
      assert.equal(preview.expected_plan_version, 1);
      const published = await request('/openspec/import/apply', { ...nativePlan.apply, import_id: preview.import_id,
        manifest_sha256: preview.manifest_sha256, expected_plan_version: preview.expected_plan_version });
      assert.equal(published.plan_version, 2);
      const receipt = await request('/documents/get', { project: evidenceProject, change: nativeBundle.change, name: 'proposal.md' }, evidenceAgent.token);
      assert.equal(Buffer.from(receipt.content, 'base64').toString(), '# Revised after activation\n');
    }, ['-driver', 'sqlite', '-db', writableReturn]);
    const { project: nativeReviewProject, ...nativeReviewItem } = nativeReview.input;
    await withHubRuntime(sqliteEnv, async (request, address) => {
      const batch = await request('/tasks/review-batch', { project: nativeReviewProject, items: [nativeReviewItem] });
      assert.deepEqual(batch.results, [{ task_id: nativeReview.input.task_id, task: nativeReview.response }]);
      await callMCP(address, sqliteEnv.MANTIS_OWNER_TOKEN, 1, 'initialize', {
        protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'replay-native-review', version: '1' },
      });
      const replay = await callMCP(address, sqliteEnv.MANTIS_OWNER_TOKEN, 2, 'tools/call', {
        name: 'review_task', arguments: nativeReview.input,
      });
      assert.equal(Boolean(replay.isError), false);
      assert.deepEqual(replay.structuredContent.data, nativeReview.response);
    }, ['-driver', 'sqlite', '-db', returnDB]);
    await withHubRuntime(sqliteEnv, async request => {
      const replay = await request('/tasks/review', nativeReview.input);
      for (const key of ['id', 'status', 'version', 'submission_revision']) assert.equal(replay[key], nativeReview.response[key], key);
      assert.ok(replay.notes.some(note => note.body === nativeReview.input.note));
    }, ['-driver', 'sqlite', '-db', join(olderReviewReturn, 'mantis.db')]);
    const forwardAgain = join(base, 'return-forward-proof');
    const probe = async (...args) => JSON.parse((await exec(binary, args, { env: sqliteEnv, timeout: 15000 })).stdout);
    await probe('db-cutover', 'freeze', '-db', writableReturn, '-id', 'return-forward-proof', '-expected-epoch', '3');
    await probe('db-backup', '-driver', 'sqlite', '-db', writableReturn, '-out', forwardAgain);
    await sql('CREATE DATABASE mantis_test_cutover_return_roundtrip');
    const nextDSN = new URL(dsn);
    nextDSN.pathname = '/mantis_test_cutover_return_roundtrip';
    const forwardEnv = { ...env, MANTIS_POSTGRES_DSN: nextDSN.href, MANTIS_CUTOVER_SOURCE_KEY_FILE: returnKey,
      MANTIS_GRAPH_BLOB_DIR: join(base, 'roundtrip-graphs') };
    const roundtrip = JSON.parse((await exec(binary, ['db-cutover', 'stage', '-backup', forwardAgain], { env: forwardEnv, timeout: 15000 })).stdout);
    assert.equal(roundtrip.phase, 'staged');
    const roundtripSQL = new URL(nextDSN);
    roundtripSQL.searchParams.delete('pool_max_conns');
    const roundtripValue = async query => (await exec('psql', [roundtripSQL.href, '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-c', query],
      { timeout: 5000 })).stdout.trim();
    const conflictReviewHistory = `SELECT id,floor(extract(epoch FROM reviewed_at)*1000),reviewed_by
      FROM mantis.plan_import_conflicts WHERE project_id='demo' ORDER BY id`;
    assert.equal(await roundtripValue(conflictReviewHistory), await sql(conflictReviewHistory));
    const nativeRunnerRow = `FROM mantis.runner_dispatches WHERE project_id='${evidenceProject}' AND request_id='${nativeRunner.request.request_id}'`;
    const runnerMetadata = `SELECT concat_ws('|',dispatch_key,run_id,status,fingerprint,lease_generation,auto_policy_version,sqlite_cutover) ${nativeRunnerRow}`;
    assert.equal(await roundtripValue(runnerMetadata), await sql(runnerMetadata));
    const preciseDraft = `SELECT payload::json->>'created_at' FROM mantis.rule_file_versions WHERE slug='${nativeRules.slug}' AND version=2`;
    assert.equal(await roundtripValue(preciseDraft), await sql(preciseDraft));
    assert.equal(await roundtripValue(`SELECT string_agg(request_id || ':' || (body->>'title'), ',' ORDER BY request_id)
      FROM mantis.cutover_task_receipts WHERE project_id='${evidenceProject}' AND kind='edit-task'`),
      nativeTaskEdits.filter(({ path }) => path === '/tasks/update').map(({ input, response }) => input.request_id + ':' + response.title).join(','));
    assert.equal(await roundtripValue(`SELECT body->'notes'->0->>'body' FROM mantis.cutover_task_receipts
      WHERE project_id='${evidenceProject}' AND kind='release-task' AND request_id='native-agent-release'`),
      nativeTaskEdits.find(command => command.input.request_id === 'native-agent-release').input.reason);
    assert.equal(await roundtripValue(`SELECT task_id FROM mantis.cutover_review_receipts WHERE project_id='demo' AND request_id='approve-writeback'`), approved.id);
    assert.equal(await roundtripValue(`SELECT body->'tasks'->0->'task'->>'id' FROM mantis.cutover_task_receipts
      WHERE project_id='demo' AND kind='create-tasks' AND request_id='dependent'`), dependent.id);
    const nativeReviewRecord = `SELECT concat_ws('|',principal_id,fingerprint,encode(body,'hex')) FROM mantis.command_receipts
      WHERE project_id='${evidenceProject}' AND kind='review-task' AND request_id='return-review'`;
    assert.equal(await roundtripValue(nativeReviewRecord), await sql(nativeReviewRecord), 'Preserve the original PostgreSQL review digest and response bytes');
    const nativeCreateRecords = `SELECT string_agg(concat_ws('|',request_id,principal_id,fingerprint,encode(body,'hex')),',' ORDER BY request_id)
      FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind='create-task'`;
    assert.equal(await roundtripValue(nativeCreateRecords), await sql(nativeCreateRecords), 'Preserve native single and batch creation digests and response bytes');
    const nativeClaimRecords = `SELECT string_agg(concat_ws('|',request_id,fingerprint,credential_fingerprint,encode(body,'hex')),',' ORDER BY request_id)
      FROM mantis.command_receipts WHERE project_id='${evidenceProject}' AND kind IN ('claim-task','claim-next')`;
    assert.equal(await roundtripValue(nativeClaimRecords), await sql(nativeClaimRecords), 'Preserve the original native claim domains and sealed receipts');
    const handoffStates = `SELECT string_agg(request_id || ':' || next_state, ',' ORDER BY request_id) FROM mantis.cutover_handoff_receipts
      WHERE request_id IN ('legacy-handoff-next','pending-historical-handoff','pg-completed-historical-handoff')`;
    assert.equal(await roundtripValue(handoffStates), 'legacy-handoff-next:lost,pending-historical-handoff:sealed,pg-completed-historical-handoff:pending');
    const nativeHandoffRecords = `SELECT string_agg(concat_ws('|',project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,
      encode(body,'hex')),',' ORDER BY project_id,principal_id,kind,request_id) FROM mantis.command_receipts WHERE kind IN ('task-handoff','handoff-next')`;
    assert.equal(await roundtripValue(nativeHandoffRecords), await sql(nativeHandoffRecords));
    assert.equal(await roundtripValue(`SELECT count(*) FROM mantis.cutover_claim_receipts WHERE project_id='return-handoff-unfinished'
      AND request_id='native-next-unfinished' AND kind='handoff-next'`), '1');
    assert.equal(Object.keys(roundtrip.deferred ?? {}).length, 0);
    const roundtripFlags = ['-db', writableReturn, '-id', 'return-forward-proof', '-expected-epoch', String(roundtrip.source.epoch),
      '-target-id', roundtrip.target_id];
    const finishRoundtrip = async action => JSON.parse((await exec(binary, ['db-cutover', action, ...roundtripFlags],
      { env: forwardEnv, timeout: 15000 })).stdout);
    assert.equal((await finishRoundtrip('seal')).phase, 'sealed');
    assert.equal((await finishRoundtrip('activate')).phase, 'active');
    await withHubRuntime(forwardEnv, async request => {
      const trackedProjects = ['demo', evidenceProject, ...nativeContinuations.map(entry => entry.project)];
      const snapshots = () => Promise.all(trackedProjects.map(project => request(`/projects/${project}/snapshot`)));
      const before = await snapshots();
      const original = await request('/tasks/handoff', nativeHandoff.input, evidenceAgent.token);
      assert.equal(original.task.version, nativeHandoff.response.task.version);
      assert.deepEqual(original.task.snapshot, nativeHandoff.response.task.snapshot);
      for (const { mode, input, response, token } of nativeContinuations) {
        const replay = await request('/tasks/handoff', input, token);
        assert.equal(replay.task.id, response.task.id);
        assert.equal(replay.task.version, response.task.version);
        assert.equal(replay.next, null);
        assert.equal(Boolean(replay.next_lease_lost), mode !== 'empty');
      }
      const legacy = await request('/tasks/handoff', postgresResolvedHandoff, agent.token);
      assert.deepEqual(legacy, { task: issuedNext.task, next: null, next_lease_lost: true });
      assert.deepEqual(await snapshots(), before);
    });
    assert.equal(await roundtripValue(`SELECT attempt || ':' || submission_revision FROM mantis.tasks
      WHERE project_id='${evidenceProject}' AND id='${nativeRunner.receipt.task_id}'`), '3:2');
    assert.equal(await roundtripValue(`SELECT spec_synced FROM mantis.tasks WHERE project_id='${evidenceProject}' AND id='${evidence.id}'`), 't');
    await verifyReturnActivation({ base, binary, exec, env: forwardEnv, sqliteKey: returnKey, source: roundtrip, sql: roundtripValue,
      withHubRuntime, agent, reviewer, repositoryID: repo.id, repositoryRemote });
    const resumed = await cli(...abortReturn);
    assert.equal(resumed.phase, 'active');
    assert.equal(resumed.postgres_return.epoch, 4);
    assert.equal(resumed.postgres_return.phase, 'aborted');
    assert.deepEqual(await cli(...abortReturn), resumed);
    assert.equal(await countFences(), '0');
    await assert.rejects(exec(binary, freezeReturn, { env, timeout: 10000 }), error => /phase, id or epoch does not match/.test(error.stderr));
    assert.deepEqual(await cli('db-cutover', 'status', '-db', db), sealed);
    console.log(`PostgreSQL TLS return staged ${returnStage.copied.tasks} tasks, ${returnStage.copied.writeback_receipts} writeback receipts and ${returnStage.copied.events} task events in fenced SQLite. PostgreSQL resumed at the next epoch.`);
    console.log(`SQLite verified ${returnStage.copied.documents} document revisions, ${returnStage.copied.bundle_imports} plan candidates, ${returnStage.copied.bundle_stages} stages and ${returnStage.copied.bundle_stage_files} segmented files.`);
    console.log(`SQLite checked ${returnStage.copied.repository_graph_snapshots} graph snapshots and ${returnStage.copied.repository_graph_targets} branch pointers after return staging.`);
    console.log('PostgreSQL rolled back the index rebuild with its receipt and activated SQLite replayed the original report.');
    console.log(`SQLite verified ${returnStage.copied.memories} memory revisions, ${returnStage.copied.memory_tombstones} tombstones, ${returnStage.copied.memory_file_sync_conflicts} file conflicts, ${returnStage.copied.memory_file_retention_pins} pins and ${returnStage.copied.memory_command_receipts} memory receipts.`);
    console.log(`SQLite verified ${returnStage.copied.rule_sets} rule sets with ${returnStage.copied.rule_set_releases} releases and ${returnStage.copied.dispatches} settled Runner attempts.`);
    console.log(`SQLite replayed ${returnStage.copied.task_detail_command_receipts} original task detail command receipts without appending events.`);
    console.log(`SQLite verified ${returnStage.copied.review_command_receipts} historical approval receipts.`);
    console.log(`SQLite replayed ${returnStage.copied.return_postgres_review_receipts} native PostgreSQL approval and verified the original digest and response on re-export.`);
    console.log(`SQLite replayed ${returnStage.copied.task_creation_command_receipts} historical task creation receipts.`);
    console.log(`SQLite replayed ${returnStage.copied.return_postgres_creation_receipts} native PostgreSQL creation receipts and matched their original fingerprints and responses after re-export.`);
    console.log('SQLite confirmed tasks.md at the original submission revision and advanced it separately from the attempt on resubmission.');
    console.log(`SQLite verified ${returnStage.copied.claim_command_receipts} historical and ${returnStage.copied.return_postgres_claim_receipts} native claim receipts, and ${returnStage.copied.handoff_requests} historical handoffs.`);
    console.log(`SQLite replayed ${returnStage.copied.return_postgres_handoff_receipts} native handoffs and ${returnStage.copied.return_postgres_handoff_next_receipts} native continuations, with an interrupted continuation issued once.`);
    console.log('The second PostgreSQL target activated from the isolated SQLite copy and replayed native, historical and SQLite-resolved continuations without mutations.');
  }
  if (process.env.MANTIS_CUTOVER_REPLAY_FIXTURE) {
    await writeFile(process.env.MANTIS_CUTOVER_REPLAY_FIXTURE, JSON.stringify({
      agent: agent.token, reviewer: reviewer.token, pending_task_id: task.id, reviewed_task_id: approved.id,
      original_review: originalReview, original_notes: originalDetail.notes,
      original_runner_view: originalRunnerView, original_runner_receipt: runnerReceipt,
      original_dispatch_list: originalDispatchList, runner_view_path: runnerViewPath, runner_request: runnerRequest,
      task_commands: taskCommands,
      documents,
      graph_checks: graphChecks,
      plan_checks: planChecks,
      writeback_checks: writebackChecks,
      restored_checklist: restoredChecklist,
      rule_checks: ruleChecks,
      legacy_identity: legacyIdentity,
      legacy_slug: legacySlug,
      enrollment_checks: enrollmentChecks,
      lease_recoveries: {
        old: { project: 'demo', task_id: task.id, recovery_token: oldTicket.recovery_token },
        consumed: { project: 'demo', task_id: writtenTask.id, recovery_token: usedTicket.recovery_token },
        old_generation: lease.lease_generation, submission_revision: pending.task.submission_revision,
      },
      rule_replay: { release: releaseOne, release_response: originalRelease,
        sync: syncRules, sync_response: originalSync, next_draft: { ...ruleFile, body: 'Next delegated rule draft.', expected_version: 2 } },
      memory_checks: memoryChecks,
      memory_receipts: memoryReceipts,
      memory_resolution: { file, content: 'Stale offline draft',
        review: { ...fileConflict, expected_version: 2, resolution: 'incoming', request_id: 'cutover-review-memory' } },
      old_claim: originalClaim, empty_claim: emptyClaim,
      handoffs: [
        { input: pendingRequest, response: pending },
        { input: nextHandoff, response: { task: issuedNext.task, next: null, next_lease_lost: true } },
        { input: emptyHandoff, response: emptyNext },
        { input: legacyHandoff, response: { task: issuedNext.task, next: null, next_lease_lost: true } },
      ],
    }), { flag: 'wx', mode: 0o600 });
  }
  if (process.env.MANTIS_CUTOVER_REPORT) {
    await writeFile(process.env.MANTIS_CUTOVER_REPORT, JSON.stringify(await cli('db-cutover', 'target-status'), null, 2) + '\n', { flag: 'wx', mode: 0o600 });
  }
} finally {
  child.stdin.end();
  const stop = setTimeout(() => child.kill(), 5000);
  await exited;
  clearTimeout(stop);
  platform.close();
  lines.close();
  await rm(base, { recursive: true, force: true });
}
