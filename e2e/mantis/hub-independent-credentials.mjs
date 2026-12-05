// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';

assert.ok(process.argv[2], 'Pass the Hub binary');
const binary = resolve(process.argv[2]);
const directory = await mkdtemp(join(tmpdir(), 'mantis-independent-tokens-'));
const dsn = process.env.MANTIS_INDEPENDENT_CREDENTIALS_TEST_DSN;
const fixtureDSN = process.env.MANTIS_INDEPENDENT_CREDENTIALS_FIXTURE_DSN || dsn;
if (dsn) {
  for (const endpoint of [dsn, fixtureDSN]) {
    const url = new URL(endpoint);
    assert.equal(url.hostname, '127.0.0.1');
    assert.equal(url.pathname, '/mantis_test_independent_tokens');
    assert.equal(url.searchParams.get('sslmode'), 'verify-full');
  }
}
const owner = randomBytes(32).toString('hex');
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
const instances = [];
const tenant = 'independent-' + randomBytes(8).toString('hex');
const execute = promisify(execFile);
const contentKeyFile = join(directory, 'content-keys.json');
await writeFile(contentKeyFile, JSON.stringify({ active: 'credential-fixture', keys: { 'credential-fixture': randomBytes(32).toString('base64') } }), { mode: 0o600 });

async function start({ tenantID = tenant, ownerToken = owner, keyFile = contentKeyFile } = {}) {
  const db = dsn ? ['-driver', 'postgres'] : ['-db', join(directory, 'shared.sqlite')];
  const child = spawn(binary, ['serve', ...db, '-listen', '127.0.0.1:0', '-print-address', '-parent-stdin'], {
    env: { ...env, MANTIS_OWNER_TOKEN: ownerToken, MANTIS_CONTENT_KEY_FILE: keyFile, MANTIS_PUBLIC_URL: "https://mantis.example.test",
      ...(dsn && { MANTIS_POSTGRES_DSN: dsn, MANTIS_TENANT_ID: tenantID, MANTIS_POSTGRES_SCHEMA_MODE: process.env.MANTIS_POSTGRES_SCHEMA_MODE ?? 'auto' }) },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  let diagnostics = '';
  child.stderr.on('data', part => { diagnostics = (diagnostics + part).slice(-1024); });
  const out = createInterface({ input: child.stdout });
  const exited = once(child, 'exit');
  instances.push({ child, out, exited });
  const [address] = await Promise.race([once(out, 'line', { signal: AbortSignal.timeout(10000) }), exited]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/, diagnostics);
  return 'http://' + address;
}

async function call(base, path, method = 'GET', body, token = owner, status = 200) {
  const response = await fetch(base + '/api/hub/v1' + path, {
    method, headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', Connection: 'close' },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }), signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, status, method + ' ' + path);
  return response.json();
}

async function cli(base, args) {
  const { stdout } = await execute(binary, [...args, '-url', base], {
    env: { ...env, MANTIS_OWNER_TOKEN: owner }, timeout: 5000,
  });
  return JSON.parse(stdout);
}

async function verifyRecoverableDirectEnrollment(first, second) {
  const project = 'direct-enrollment-contract';
  await call(first, '/projects', 'POST', { id: project, deps_unblock_on: 'done' });
  const invitation = await call(first, '/agents/enrollment', 'POST', { project, scope: 'read' });
  const proof = randomBytes(32).toString('hex');
  const requestID = 'direct-enrollment-peer';
  const input = { code: invitation.code, name: 'Fixture workstation', proof, request_id: requestID };
  const [httpResult, peer] = await Promise.all([
    call(first, '/agents/enroll', 'POST', input, ''),
    call(second, '/agents/enroll', 'POST', input, ''),
  ]);
  assert.equal(peer.agent_id, httpResult.agent_id);
  assert.ok(httpResult.token && peer.token === httpResult.token, 'Concurrent enrollment did not recover the original credential');
  const { stdout } = await execute(binary, ['enroll', '-name', input.name, '-registration-request-id', requestID, '-url', second], {
    env: { ...env, MANTIS_ENROLL_CODE: invitation.code, MANTIS_REGISTRATION_PROOF: proof }, timeout: 5000,
  });
  const command = JSON.parse(stdout);
  assert.ok(command.token === httpResult.token, 'CLI did not recover the original credential');
  assert.equal(command.expires_at, httpResult.expires_at);
  const invalid = await call(second, '/agents/enroll', 'POST', { ...input, proof: randomBytes(32).toString('hex') }, '', 401);
  assert.equal(invalid.code, 'UNAUTHORIZED');
  const events = await call(second, `/projects/${project}/events`);
  assert.equal(events.items.filter(event => event.kind === 'agent_enrolled').length, 1);
  assert.ok(!JSON.stringify(events).includes(httpResult.token), 'Audit exposed the issued credential');
  console.log('Direct enrollment recovered one original credential across concurrent Hub requests and the CLI.');
}

async function stream(base, token, cursor, project = 'demo') {
  const response = await fetch(base + '/api/hub/v1/projects/' + encodeURIComponent(project) + '/events/stream?after=' + cursor, {
    headers: { Authorization: 'Bearer ' + token }, signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 200);
  const reader = response.body.getReader();
  assert.match(new TextDecoder().decode((await reader.read()).value), /: connected/);
  return reader;
}

const mcpInitialization = { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'channel-fixture', version: '1' } };

async function withStdioRPC(base, token, work, heartbeat = '100ms') {
  const child = spawn(binary, ['stdio', '-url', base, '-heartbeat', heartbeat], {
    env: { ...env, MANTIS_TOKEN: token },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  child.stdin.on('error', () => {});
  const exited = once(child, 'exit');
  const out = createInterface({ input: child.stdout });
  const lines = out[Symbol.asyncIterator]();
  async function request(id, method, params) {
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
    const deadline = AbortSignal.timeout(5000);
    while (!deadline.aborted) {
      const line = await Promise.race([lines.next(), exited.then(() => ({ done: true })), delay(5000, { done: true }, { ref: false })]);
      assert.equal(line.done, false, 'stdio closed before answering');
      const message = JSON.parse(line.value);
      if (message.id === id) return message.result;
    }
    assert.fail('stdio did not answer');
  }
  try {
    const initialized = await request(1, 'initialize', mcpInitialization);
    assert.ok(initialized.protocolVersion);
    child.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n');
    await work(request, initialized);
  } finally {
    child.stdin.end();
    out.close();
    const stop = setTimeout(() => child.kill(), 5000);
    await exited;
    clearTimeout(stop);
  }
}

async function assertStdioRenewal(base, token, observe, taskID) {
  await withStdioRPC(base, token, async request => {
    const result = await request(2, 'tools/call', { name: taskID ? 'claim_task' : 'next_task', arguments: {
      project: 'demo', request_id: taskID ? 'scoped-stdio-channel' : 'mcp-channel', ...(taskID && { task_id: taskID }),
    } });
    const claim = result.structuredContent.data;
    assert.ok(claim?.claim_token, 'stdio did not return a lease');
    const original = Date.parse(claim.lease_until);
    let renewed = false;
    for (let attempt = 0; attempt < 30; attempt++) {
      const current = await observe(claim.id);
      if (Date.parse(current.lease_until) > original + 200) {
        renewed = true;
        break;
      }
      await delay(100);
    }
    assert.ok(renewed, 'MCP-only stdio did not automatically renew the lease');
  });
}

async function mcpTools(base, token, status) {
  return mcpRequest(base, token, 'tools/list', {}, status);
}

async function mcpRequest(base, token, method, params, status = 200) {
  const response = await fetch(base + '/mcp', {
    method: 'POST', headers: {
      Authorization: 'Bearer ' + token, 'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, status, 'MCP tool discovery returned an unexpected HTTP status');
  return response.json();
}

async function verifyAdminTools(first, second, writer, reader) {
  const project = 'mcp-admin-home';
  const sibling = 'mcp-admin-sibling';
  const names = [
    'admin_list_agents', 'admin_create_agent', 'admin_revoke_agent', 'admin_create_enrollment', 'admin_rotate_agent', 'admin_audit_query',
    'admin_create_approval_enrollment', 'admin_list_registrations', 'admin_decide_registration', 'admin_list_credentials',
    'admin_issue_credential', 'admin_revoke_credential', 'admin_rotate_credential', 'admin_renew_credential',
    'admin_list_project_grants', 'admin_put_project_grant', 'admin_revoke_project_grant',
  ];
  async function httpRPC(base, token, method, params) {
    const message = await mcpRequest(base, token, method, params);
    assert.ok(message.result, `HTTP MCP returned no result for ${method}`);
    return message.result;
  }
  async function assertVisibility(rpc, visible) {
    const found = new Set();
    let cursor;
    do {
      const page = await rpc('tools/list', cursor ? { cursor } : {});
      assert.ok(page?.tools, 'missing MCP tool list');
      for (const tool of page.tools) found.add(tool.name);
      cursor = page.nextCursor;
    } while (cursor);
    for (const name of names) assert.equal(found.has(name), visible, `${name} visibility`);
    const prompts = (await rpc('prompts/list', {})).prompts;
    for (const name of ['hub-start', 'hub-resume']) assert.ok(prompts.some(prompt => prompt.name === name), `${name} prompt`);
    for (const name of ['list_plans', 'list_documents', 'memory_list']) assert.ok(found.has(name), `${name} visibility`);
    assert.equal(found.has('create_project'), visible);
    assert.equal(found.has('unbind_rule_set'), visible);
  }
  async function invoke(rpc, name, args, code) {
    const result = await rpc('tools/call', { name, arguments: args });
    if (code) {
      assert.equal(result?.structuredContent?.code, code, name);
      assert.equal(result.isError, true, name);
      return;
    }
    assert.equal(Boolean(result?.isError), false, `${name} returned an error`);
    assert.ok(result?.structuredContent, `${name} returned no structured content`);
    return result.structuredContent.data;
  }
  const ownerHTTP = (method, params) => httpRPC(first, owner, method, params);
  const initialized = await ownerHTTP('initialize', mcpInitialization);
  assert.match(initialized.instructions, /hub-start.*hub-resume/s);
  await assertVisibility(ownerHTTP, true);
  await invoke(ownerHTTP, 'create_project', { id: project, deps_unblock_on: '' });
  await invoke(ownerHTTP, 'create_project', { id: sibling, deps_unblock_on: '' });
  assert.deepEqual(await invoke(ownerHTTP, 'list_plans', { id: project, deps_unblock_on: '' }), []);
  const change = 'mcp-admin-plan';
  const design = '# MCP session playbook\n';
  const preview = await invoke(ownerHTTP, 'preview_openspec', {
    project, change, files: { 'tasks.md': '## Work\n- [ ] 1.1 Inspect the playbook\n', 'design.md': design },
  });
  const plan = await invoke(ownerHTTP, 'apply_openspec', {
    project, change, import_id: preview.import_id, manifest_sha256: preview.manifest_sha256,
    expected_plan_version: preview.expected_plan_version,
  });
  const task = plan.tasks[0].id;
  assert.ok(task, 'published OpenSpec task was missing');
  assert.ok((await invoke(ownerHTTP, 'list_plans', { id: project, deps_unblock_on: '' })).some(item => item.change === change));
  const root = await invoke(ownerHTTP, 'admin_create_agent', { project, name: 'MCP Agent', scope: 'admin' });
  const agent_id = root.agent_id;
  for (const token of [root.token, writer, reader]) {
    const rpc = (method, params) => httpRPC(second, token, method, params);
    await assertVisibility(rpc, false);
    await invoke(rpc, 'admin_list_credentials', { agent_id }, 'FORBIDDEN');
    await invoke(rpc, 'admin_issue_credential', { agent_id, label: 'Denied credential', request_id: 'denied-issue' }, 'FORBIDDEN');
    await invoke(rpc, 'admin_rotate_credential', { agent_id, grace_seconds: 60 }, 'FORBIDDEN');
  }
  const direct = await invoke(ownerHTTP, 'admin_create_enrollment', { project, name: 'Direct invite', scope: 'read' });
  assert.ok(direct.code, 'direct MCP invitation returned no code');
  const approval = await invoke(ownerHTTP, 'admin_create_approval_enrollment', { project, scope: 'read' });
  const proof = randomBytes(32).toString('hex');
  const pending = await call(second, '/agents/registrations', 'POST', { code: approval.code, name: 'MCP approved Agent', proof });
  await withStdioRPC(second, owner, async request => {
    let id = 1;
    const rpc = (method, params) => request(++id, method, params);
    await assertVisibility(rpc, true);
    const inbox = await invoke(rpc, 'admin_list_registrations', { project });
    assert.ok(inbox.some(item => item.registration_id === pending.registration_id && item.state === 'pending'));
    const decision = { project, registration_id: pending.registration_id, decision: 'approve', request_id: 'mcp-approve' };
    const approved = await invoke(rpc, 'admin_decide_registration', decision);
    assert.equal(approved.state, 'approved');
    assert.equal((await invoke(ownerHTTP, 'admin_decide_registration', decision)).state, 'approved');
    const grant = await invoke(rpc, 'admin_put_project_grant', { agent_id, project: sibling, scope: 'read', expected_version: 0 });
    assert.equal(grant.enabled, true);
    const grants = await invoke(rpc, 'admin_list_project_grants', { agent_id });
    assert.ok(grants.items.some(item => item.project === sibling && item.version === grant.version));
    await invoke(rpc, 'admin_revoke_project_grant', { agent_id, project: sibling, expected_version: 0 }, 'CONFLICT');
    const issue = { label: 'MCP-scoped sibling', channel: 'mcp', project: sibling, lifetime_seconds: 600, request_id: 'mcp-issue' };
    const issuePath = '/agents/' + agent_id + '/credentials';
    const [issued, parallel] = await Promise.all([
      invoke(rpc, 'admin_issue_credential', { agent_id, ...issue }),
      call(first, issuePath, 'POST', issue),
    ]);
    assert.deepEqual(parallel, issued);
    assert.deepEqual(await cli(second, ['credential-issue', '-id', agent_id, '-label', issue.label, '-channel', issue.channel,
      '-credential-project', sibling, '-lifetime-seconds', '600', '-credential-request-id', issue.request_id]), issued);
    assert.equal((await call(first, issuePath, 'POST', { ...issue, project }, owner, 409)).code, 'CONFLICT');
    assert.equal(issued.channel, 'mcp');
    assert.equal((await invoke((method, params) => httpRPC(first, issued.token, method, params), 'whoami', {})).project, sibling);
    const roster = await invoke(rpc, 'admin_list_credentials', { agent_id });
    assert.ok(roster.items.some(item => item.token_id === issued.token_id));
    assert.equal(roster.items.filter(item => item.independent).length, 1);
    assert.ok(!JSON.stringify(roster).includes(issued.token), 'list exposed a credential secret');
    const issuanceAudit = await invoke(ownerHTTP, 'admin_audit_query', { project: sibling });
    assert.equal(issuanceAudit.items.filter(event => event.kind === 'agent_credential_issued').length, 1);
    await invoke(rpc, 'admin_revoke_credential', { agent_id, token_id: issued.token_id });
    await invoke(ownerHTTP, 'admin_issue_credential', { agent_id, ...issue }, 'CONFLICT');
    await mcpTools(first, issued.token, 401);
    assert.equal((await invoke(rpc, 'admin_revoke_project_grant', { agent_id, project: sibling, expected_version: grant.version })).enabled, false);
    const input = { agent_id, grace_seconds: 60, lifetime_seconds: 3600, request_id: 'mcp-rotate' };
    const rotated = await invoke(rpc, 'admin_rotate_credential', input);
    const replay = await invoke(ownerHTTP, 'admin_rotate_credential', input);
    assert.ok(rotated.token && replay.token === rotated.token && replay.token_id === rotated.token_id);
    const renewed = await invoke(rpc, 'admin_renew_credential', { agent_id, lifetime_seconds: 7200, request_id: 'mcp-renew' });
    assert.equal(renewed.generation, rotated.generation);
    assert.equal(renewed.token, undefined);
    const legacyID = 'mcp-legacy-rotate';
    const legacyPath = `/agents/${agent_id}/rotate?request_id=${legacyID}`;
    const legacy = await call(first, legacyPath, 'POST', undefined);
    const legacyReplay = await invoke(rpc, 'admin_rotate_agent', { agent_id, request_id: legacyID });
    assert.ok(legacy.token && legacyReplay.token === legacy.token, 'Legacy MCP did not recover the REST credential');
    assert.equal(legacyReplay.expires_at, legacy.expires_at);
    const reported = await cli(second, ['rotate', '-id', agent_id, '-credential-request-id', legacyID]);
    assert.ok(reported.token === legacy.token, 'CLI did not recover the legacy REST credential');
    assert.equal(reported.generation, rotated.generation + 1);
    assert.equal((await call(second, '/whoami', 'GET', undefined, rotated.token, 401)).code, 'UNAUTHORIZED');
    await invoke(rpc, 'admin_rotate_credential', input, 'CONFLICT');
    await invoke(rpc, 'admin_revoke_agent', { agent_id });
    await mcpTools(first, rotated.token, 401);
    const agents = await invoke(rpc, 'admin_list_agents', { project });
    assert.ok(agents.some(item => item.agent_id === agent_id));
    const events = await invoke(rpc, 'admin_audit_query', { project });
    assert.ok(events.items.some(event => event.kind === 'agent_credential_renewed'));
    assert.ok(!JSON.stringify(events).includes(rotated.token) && !JSON.stringify(events).includes(legacy.token), 'audit exposed a credential secret');
  });
  const claimed = await call(first, '/agents/registrations/claim', 'POST', { registration_id: pending.registration_id, proof });
  assert.equal(claimed.agent_id, pending.registration_id);
  const deniedResource = await mcpRequest(first, reader, 'resources/read', { uri: `hub://project/${project}/tasks/${task}/resume` });
  assert.ok(deniedResource.error && !deniedResource.result, 'another project could read the task resume resource');
  await withStdioRPC(second, claimed.token, async (request, session) => {
    let id = 1;
    const rpc = (method, params) => request(++id, method, params);
    assert.match(session.instructions, /hub-start.*hub-resume/s);
    await assertVisibility(rpc, false);
    await invoke(rpc, 'admin_audit_query', { project }, 'FORBIDDEN');
    const document = await invoke(rpc, 'get_document', { project, change, name: 'design.md', version: 1 });
    assert.equal(Buffer.from(document.content, 'base64').toString('utf8'), design);
    const start = await rpc('prompts/get', { name: 'hub-start', arguments: { project, target: 'codex' } });
    assert.ok(start.messages.length > 0);
    const resume = await rpc('prompts/get', { name: 'hub-resume', arguments: { project, task, target: 'codex' } });
    assert.ok(JSON.stringify(resume.messages).includes(task));
    const guide = await rpc('resources/read', { uri: 'hub://guide/session' });
    assert.match(guide.contents[0].text, /hub-start/);
    const context = await rpc('resources/read', { uri: `hub://project/${project}/tasks/${task}/resume` });
    assert.equal(JSON.parse(context.contents[0].text).task_id, task);
  });
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} MCP project planning, admin tools, and session resources passed over Streamable HTTP and stdio.`);
}

async function verifyResourceGrants(first, second, agent, unrestricted) {
  const confidential = 'Read permission is required to see this description';
  const active = await call(first, '/tasks/create', 'POST', { project: 'demo', title: 'Editable task', description: confidential, request_id: 'resource-editable' });
  const other = await call(first, '/tasks/create', 'POST', { project: 'demo', title: 'Private task', request_id: 'resource-private' });
  const permissions = [
    { resource: 'task', resource_id: active.id, action: 'read', channel: 'rest' },
    { resource: 'task', resource_id: active.id, action: 'update', channel: 'mcp' },
  ];
  const path = '/agents/' + agent + '/credentials';
  await call(first, path, 'POST', { label: 'Empty scope', permissions: [] }, owner, 400);
  await call(first, path, 'POST', { label: 'Null scope', permissions: null }, owner, 400);
  await call(first, path, 'POST', { label: 'Wildcard scope', permissions: [{ ...permissions[0], resource_id: '*' }] }, owner, 400);
  const file = join(directory, 'resource-permissions.json');
  await writeFile(file, JSON.stringify(permissions));
  const limited = await cli(first, ['credential-issue', '-id', agent, '-label', 'Resource-scoped work', '-permissions-file', file]);
  const edit = { project: 'demo', task_id: active.id, expected_version: active.version, title: 'Edited using MCP', request_id: 'resource-update' };
  assert.equal((await call(second, '/whoami', 'GET', undefined, limited.token)).agent_id, agent);
  assert.equal((await call(second, '/projects/demo/tasks/' + active.id, 'GET', undefined, limited.token)).description, confidential);
  await call(second, '/projects/demo/tasks/' + other.id, 'GET', undefined, limited.token, 403);
  await call(second, '/projects/demo/tasks', 'GET', undefined, limited.token, 403);
  await call(second, '/storage/identity', 'GET', undefined, limited.token, 403);
  await call(second, '/projects/demo/events/stream', 'GET', undefined, limited.token, 403);
  await call(first, '/tasks/update', 'POST', edit, limited.token, 403);
  const tools = (await mcpTools(second, limited.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(tools.includes('update_task'));
  assert.ok(!tools.includes('get_task') && !tools.includes('list_tasks') && !tools.includes('next_task'));
  const invoke = async (name, args) => (await mcpRequest(second, limited.token, 'tools/call', { name, arguments: args })).result;
  for (const [method, params] of [['prompts/get', { name: 'hub-resume', arguments: { project: 'demo', task_id: other.id } }],
    ['resources/read', { uri: `hub://project/demo/tasks/${other.id}/resume` }]]) {
    assert.ok((await mcpRequest(second, limited.token, method, params)).error, method);
  }
  const denied = await invoke('update_task', { ...edit, task_id: other.id, request_id: 'resource-denied' });
  assert.equal(JSON.parse(denied.content[0].text).code, 'FORBIDDEN');
  const updated = await invoke('update_task', edit);
  assert.equal(Boolean(updated.isError), false);
  assert.equal(updated.structuredContent.data.title, edit.title);
  assert.ok(!JSON.stringify(updated.structuredContent.data).includes(confidential));
  assert.equal((await call(second, '/projects/demo/tasks/' + other.id)).title, other.title);
  const ownerOnly = await invoke('update_task', { ...edit, expected_version: updated.structuredContent.data.version,
    status: 'blocked', request_id: 'resource-owner-only' });
  assert.equal(JSON.parse(ownerOnly.content[0].text).code, 'FORBIDDEN');
  const roster = await call(first, path);
  assert.deepEqual(roster.items.find(item => item.token_id === limited.token_id).permissions, permissions);
  await call(first, path + '/' + limited.token_id, 'DELETE');
  await call(second, '/whoami', 'GET', undefined, limited.token, 401);
  await call(second, '/projects/demo/tasks/' + other.id, 'GET', undefined, unrestricted);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} resource and channel grants preserved the exact task, permitted operation and independent revocation`);
}

async function verifyScopedLifecycle(first, second) {
  const project = 'demo';
  const task = await call(first, '/tasks/create', 'POST', { project, title: 'Scoped lifecycle', description: 'private task content', request_id: 'scoped-lifecycle' });
  const unrelated = await call(first, '/tasks/create', 'POST', { project, title: 'Unrelated lifecycle', request_id: 'unrelated-lifecycle' });
  const worker = await call(first, '/agents', 'POST', { project, name: 'Scoped lifecycle worker', scope: 'write' });
  const reviewer = await call(first, '/reviewers', 'POST', { project, name: 'Scoped lifecycle reviewer' });
  const grant = (taskID, action, channel) => ({ resource: 'task', resource_id: taskID, action, channel });
  const issue = (agent, label, permissions) => call(first, '/agents/' + agent.agent_id + '/credentials', 'POST', { label, permissions });
  const writer = await issue(worker, 'Task-only worker', ['claim', 'heartbeat', 'note', 'release', 'resume', 'handoff']
    .map(action => grant(task.id, action, 'both')));
  const snapshotKey = await issue(worker, 'Task-only checkpoint', [grant(task.id, 'snapshot', 'mcp')]);
  const reviewKey = await issue(reviewer, 'Task-only approval', [grant(task.id, 'review', 'mcp')]);
  const mcp = async (credential, name, args, expected = '') => {
    const { result } = await mcpRequest(second, credential, 'tools/call', { name, arguments: args });
    if (expected) {
      assert.equal(JSON.parse(result.content[0].text).code, expected, name);
      return;
    }
    assert.equal(Boolean(result.isError), false, name);
    return result.structuredContent.data;
  };
  const scopedTools = (await mcpTools(second, writer.token, 200)).result.tools.map(tool => tool.name);
  for (const allowed of ['claim_task', 'heartbeat', 'prepare_resume', 'resume_task', 'handoff', 'add_note', 'release_task']) assert.ok(scopedTools.includes(allowed), allowed);
  for (const denied of ['next_task', 'get_task', 'review_task', 'save_snapshot']) assert.ok(!scopedTools.includes(denied), denied);
  const ref = { project, task_id: task.id };
  await call(second, '/tasks/claim', 'POST', { project, task_id: unrelated.id, request_id: 'wrong-scoped-claim' }, writer.token, 403);
  const firstClaim = await call(second, '/tasks/claim', 'POST', { ...ref, request_id: 'scoped-claim' }, writer.token);
  const released = await mcp(writer.token, 'release_task', { ...ref, claim_token: firstClaim.claim_token,
    lease_generation: firstClaim.lease_generation, request_id: 'scoped-release', reason: 'Retry with a fresh lease' });
  assert.equal(released.status, 'todo');
  const claim = await mcp(writer.token, 'claim_task', { ...ref, request_id: 'scoped-reclaim' });
  assert.equal(claim.lease_generation, firstClaim.lease_generation + 1);
  assert.ok(claim.claim_token && claim.lease_generation > 0);
  assert.equal(claim.description, undefined);
  const lease = { ...ref, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  assert.ok((await mcp(writer.token, 'heartbeat', lease)).lease_until);
  await mcp(writer.token, 'add_note', { ...lease, kind: 'decision', body: 'Scope verified' });
  const save = { ...lease, snapshot: { next_step: 'Review exact task' } };
  await call(second, '/tasks/snapshot', 'POST', save, snapshotKey.token, 403);
  await mcp(snapshotKey.token, 'save_snapshot', save);
  const recovery = await call(first, '/tasks/resume/prepare', 'POST', { ...ref, lease_generation: lease.lease_generation }, writer.token);
  const resumed = await mcp(writer.token, 'resume_task', { ...ref, recovery_token: recovery.recovery_token });
  assert.equal(resumed.lease_generation, lease.lease_generation + 1);
  assert.equal(resumed.snapshot, undefined);
  await mcp(writer.token, 'heartbeat', lease, 'LEASE_LOST');
  const current = { ...ref, claim_token: resumed.claim_token, lease_generation: resumed.lease_generation };
  const handoff = { ...current, to_status: 'review', note: 'Verified', request_id: 'scoped-handoff' };
  await mcp(writer.token, 'handoff', { ...handoff, claim_next: true }, 'FORBIDDEN');
  await mcp(writer.token, 'handoff', { ...handoff, snapshot: { next_step: 'Unauthorized snapshot' } }, 'FORBIDDEN');
  assert.equal((await call(first, '/projects/demo/tasks/' + task.id)).status, 'doing');
  const handed = await mcp(writer.token, 'handoff', handoff);
  assert.equal(handed.task.status, 'review');
  assert.equal(handed.next, null);
  const review = { ...ref, verdict: 'approve', expected_submission_revision: handed.task.submission_revision, review_request_id: 'scoped-review' };
  await mcp(reviewKey.token, 'review_task', { ...review, task_id: unrelated.id }, 'FORBIDDEN');
  assert.equal((await mcp(reviewKey.token, 'review_task', review)).status, 'done');
  const approved = await call(first, '/projects/demo/tasks/' + task.id);
  assert.equal(approved.status, 'done');
  assert.equal(approved.snapshot.next_step, save.snapshot.next_step);
  assert.ok(approved.notes.some(item => item.body === 'Scope verified'));
  assert.equal((await call(first, '/projects/demo/tasks/' + unrelated.id)).status, 'todo');
  const stdio = await issue(worker, 'Task-only stdio', ['claim', 'heartbeat'].map(action => grant(unrelated.id, action, 'mcp')));
  await assertStdioRenewal(second, stdio.token, id => {
    assert.equal(id, unrelated.id);
    return call(first, '/projects/demo/tasks/' + id);
  }, unrelated.id);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} exact task lifecycle preserved lease generations, checkpoint and review boundaries`);
}

async function verifyDocumentGrants(first, second) {
  const project = 'demo', name = 'manual.md';
  const task = await call(first, '/tasks/create', 'POST', { project, title: 'Document evidence', request_id: 'document-grant-task' });
  const agent = await call(first, '/agents', 'POST', { project, name: 'Document worker', scope: 'write' });
  const change = 'document-grant-change';
  await call(first, '/openspec/import', 'POST', { project, change, goal: 'Document scope', entries: [
    { key: '1.1', title: 'Read versioned documentation', fingerprint: 'a'.repeat(64) },
  ] });
  const root = '/agents/' + agent.agent_id + '/credentials';
  const grant = (resource_id, action, channel) => ({ resource: 'document', resource_id, action, channel });
  const payload = label => Buffer.from(label).toString('base64');
  const document = (scope, text) => ({ project, name, ...scope, content: payload(text), media_type: 'text/markdown' });
  const get = (origin, scope, token, status = 200) => call(origin, '/documents/get', 'POST', { project, name, ...scope }, token, status);
  await call(first, '/documents', 'POST', document({}, 'Project manual revision one'));
  await call(second, '/documents', 'POST', document({}, 'Project manual revision two'));
  await call(first, '/documents', 'POST', document({ change }, 'Change design'));
  await call(first, '/documents', 'POST', document({ task_id: task.id }, 'Task evidence revision one'));
  const concurrent = await Promise.all([first, second].map((base, i) => call(base, '/documents', 'POST',
    document({ name: 'parallel.md' }, 'Concurrent write ' + i))));
  assert.deepEqual(concurrent.map(item => item.version).sort(), [1, 2]);
  const limited = await call(first, root, 'POST', { label: 'Exact document grants', permissions: [
    grant('project/manual.md/versions/1', 'read', 'rest'),
    grant('change/' + change + '/manual.md', 'read', 'mcp'),
    grant('task/' + task.id + '/manual.md', 'write', 'mcp'),
  ] });
  await call(first, root, 'POST', { label: 'Invalid document version', permissions: [grant('project/manual.md/versions/01', 'read', 'rest')] }, owner, 400);
  assert.equal((await get(second, { version: 1 }, limited.token)).content, payload('Project manual revision one'));
  await get(first, {}, limited.token, 403);
  await get(second, { version: 2 }, limited.token, 403);
  await get(first, { name: 'manual.md/versions/1' }, limited.token, 403);
  await get(first, { project: 'aaa-review', version: 1 }, limited.token, 403);
  await get(first, { change }, limited.token, 403);
  await call(second, '/documents/list', 'POST', { project }, limited.token, 403);
  await call(first, '/documents', 'POST', document({}, 'Wrong operation'), limited.token, 403);
  const tools = (await mcpTools(second, limited.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(tools.includes('get_document') && tools.includes('put_document') && !tools.includes('list_documents'));
  const invoke = async (method, args) => (await mcpRequest(second, limited.token, 'tools/call', { name: method, arguments: args })).result;
  const read = await invoke('get_document', { project, change, name });
  assert.equal(read.structuredContent.data.content, payload('Change design'));
  const write = document({ task_id: task.id }, 'Task evidence revision two');
  const beforeLease = await invoke('put_document', write);
  assert.equal(JSON.parse(beforeLease.content[0].text).code, 'LEASE_LOST');
  const claim = await call(first, '/tasks/claim', 'POST', { project, task_id: task.id, request_id: 'document-write-lease' }, agent.token);
  const saved = await invoke('put_document', { ...write, claim_token: claim.claim_token });
  assert.equal(saved.structuredContent.data.version, 2);
  assert.equal((await get(first, { task_id: task.id }, owner)).content, payload('Task evidence revision two'));
  assert.equal((await get(second, { task_id: task.id, version: 1 }, owner)).content, payload('Task evidence revision one'));
  await get(second, { task_id: task.id }, limited.token, 403);
  await call(second, root + '/' + limited.token_id, 'DELETE');
  await get(first, { version: 1 }, limited.token, 401);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} exact document grants preserved version, channel, scope and active lease fences`);
}

async function verifyMemoryGrants(first, second) {
  const project = 'demo';
  const writer = await call(first, '/agents', 'POST', { project, name: 'Memory worker', scope: 'write' });
  const other = await call(first, '/agents', 'POST', { project, name: 'Memory peer', scope: 'write' });
  const task = await call(first, '/tasks/create', 'POST', { project, title: 'Memory evidence', request_id: 'memory-grant-task' });
  const root = '/agents/' + writer.agent_id + '/credentials';
  const notes = { project, scope: 'project', key: 'bugs/duplicate-request' };
  const privateNote = { project, scope: 'agent', key: 'learned/guard' };
  const taskNote = { project, scope: 'task', task_id: task.id, key: 'handoff/proof' };
  await call(first, '/memory', 'POST', { ...notes, body: 'Revision one' });
  await call(second, '/memory', 'POST', { ...notes, body: 'Revision two', expected_version: 1 });
  const concurrent = await Promise.all([first, second].map((base, index) => fetch(base + '/api/hub/v1/memory', {
    method: 'POST', headers: { Authorization: 'Bearer ' + owner, 'Content-Type': 'application/json' },
    body: JSON.stringify({ ...notes, key: 'bugs/concurrent', body: 'Competing writer ' + index, expected_version: 0 }),
  })));
  assert.deepEqual(concurrent.map(response => response.status).sort(), [200, 409]);
  await Promise.all(concurrent.map(response => response.json()));
  await call(first, '/memory', 'POST', { ...privateNote, body: 'Writer private note' }, writer.token);
  await call(first, '/memory', 'POST', { ...privateNote, body: 'Peer private note' }, other.token);
  const permission = (resource_id, action, channel) => ({ resource: 'memory', resource_id, action, channel });
  const pinned = await call(first, root, 'POST', { label: 'One MCP memory revision', permissions: [
    permission('project:bugs/duplicate-request:version:1', 'read', 'mcp'),
    permission('agent:' + other.agent_id + ':learned/guard', 'read', 'mcp'),
  ] });
  const pinnedTools = (await mcpTools(second, pinned.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(pinnedTools.includes('memory_get'), 'a pinned MCP revision is discoverable');
  assert.ok(!pinnedTools.includes('memory_history'), 'a pinned or foreign private memory does not enable history');
  await call(first, root + '/' + pinned.token_id, 'DELETE');
  const scoped = await call(first, root, 'POST', { label: 'Exact memory scopes', permissions: [
    permission('project:bugs/duplicate-request:version:1', 'read', 'rest'),
    permission('agent:' + writer.agent_id + ':learned/guard', 'read', 'mcp'),
    permission('agent:' + other.agent_id + ':learned/guard', 'read', 'mcp'),
    ...['write', 'delete'].map(action => permission('task:' + task.id + ':handoff/proof', action, 'mcp')),
  ] });
  assert.equal((await call(second, '/memory/get', 'POST', { ...notes, version: 1 }, scoped.token)).body, 'Revision one');
  await call(second, '/memory/get', 'POST', notes, scoped.token, 403);
  await call(second, '/memory/get', 'POST', { ...notes, version: 2 }, scoped.token, 403);
  await call(second, '/memory/get', 'POST', { ...notes, project: 'aaa-review', version: 1 }, scoped.token, 403);
  await call(second, '/memory/history', 'POST', notes, scoped.token, 403);
  await call(first, '/memory/get', 'POST', privateNote, scoped.token, 403);
  const tools = (await mcpTools(second, scoped.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(tools.includes('memory_get') && tools.includes('memory_put') && tools.includes('memory_delete') && !tools.includes('memory_export'));
  const invoke = async (name, args, fault = '') => {
    const { result } = await mcpRequest(second, scoped.token, 'tools/call', { name, arguments: args });
    if (fault) {
      assert.equal(JSON.parse(result.content[0].text).code, fault, name);
      return;
    }
    assert.equal(Boolean(result.isError), false, name);
    return result.structuredContent.data;
  };
  assert.equal((await invoke('memory_get', privateNote)).body, 'Writer private note');
  await invoke('memory_get', { ...privateNote, owner: other.agent_id }, 'FORBIDDEN');
  await invoke('memory_put', { ...taskNote, body: 'Evidence stored' }, 'LEASE_LOST');
  const taskClaim = await call(first, '/tasks/claim', 'POST', { project, task_id: task.id, request_id: 'memory-write-lease' }, writer.token);
  const write = { ...taskNote, claim_token: taskClaim.claim_token, body: 'Evidence stored', expected_version: 0 };
  assert.equal((await invoke('memory_put', write)).version, 1);
  const changed = await invoke('memory_put', { ...write, expected_version: 1, body: 'Verified evidence' });
  assert.equal(changed.version, 2);
  await invoke('memory_get', taskNote, 'FORBIDDEN');
  const erase = { ...taskNote, expected_version: 2, request_id: 'scoped-memory-delete', claim_token: taskClaim.claim_token, lease_generation: taskClaim.lease_generation };
  const deleted = await invoke('memory_delete', erase);
  assert.equal(deleted.deleted_through_version, 2);
  assert.deepEqual(await invoke('memory_delete', erase), deleted);
  await call(first, '/memory/get', 'POST', { ...taskNote, version: 1 }, owner, 404);
  await invoke('memory_put', { ...write, expected_version: 1, body: 'Stale recreation' }, 'CONFLICT');
  assert.equal((await invoke('memory_put', { ...write, expected_version: 2, body: 'Fresh evidence' })).version, 3);
  assert.deepEqual((await call(first, '/memory/history', 'POST', taskNote)).map(memory => memory.version), [3]);
  await call(first, root + '/' + scoped.token_id, 'DELETE');
  await call(second, '/memory/get', 'POST', { ...notes, version: 1 }, scoped.token, 401);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} exact memory grants preserved private ownership, task leases, revisions and tombstones`);
}

async function verifyMemoryCatalog(first, second) {
  const project = 'memory-catalog';
  await call(first, '/projects', 'POST', { id: project });
  const createAgent = name => call(first, '/agents', 'POST', { project, name, scope: 'write' });
  const writer = await createAgent('Catalog writer');
  const other = await createAgent('Catalog peer');
  const task = await call(first, '/tasks/create', 'POST', { project, title: 'Catalog evidence', request_id: 'catalog-task' });
  const incident = { project, scope: 'project', key: 'cases/%_incident' };
  const retired = { ...incident, key: 'cases/retired' };
  const privateNote = { project, scope: 'agent', key: 'cases/private' };
  const body = 'Incident Beacon ' + '𠮷'.repeat(210);
  await call(first, '/memory', 'POST', { ...incident, body: 'Obsolete evidence' });
  await call(second, '/memory', 'POST', { ...incident, body, expected_version: 1 });
  await call(first, '/memory', 'POST', { ...privateNote, body: 'Incident Beacon own note' }, writer.token);
  await call(second, '/memory', 'POST', { ...privateNote, body: 'Incident Beacon peer note' }, other.token);
  await call(first, '/memory', 'POST', { ...retired, body: 'Incident Beacon retired' });
  await call(second, '/memory/delete', 'POST', { ...retired, expected_version: 1, request_id: 'catalog-soft-delete' });
  await call(second, '/memory', 'POST', { project, scope: 'task', task_id: task.id, key: 'cases/task', body: 'Incident Beacon task' });
  await call(second, '/memory', 'POST', { ...incident, project: 'demo', body: 'Incident Beacon different project' });

  const query = { project, key_prefix: 'cases/', limit: 1 };
  const auth = writer.token;
  const list = (server, body, token = auth, status = 200) => call(server, '/memory/list', 'POST', body, token, status);
  const search = (server, text, token = auth) => call(server, '/memory/search', 'POST', { project, text }, token);
  const exported = (server, query, token = auth, status = 200) => call(server, '/memory/export', 'POST', query, token, status);
  const page = await list(first, query);
  assert.equal(page.items.length, 1);
  assert.ok(page.next_cursor);
  await list(second, { ...query, cursor: page.next_cursor }, other.token, 400);
  await list(second, { ...query, cursor: page.next_cursor, key_prefix: 'cases/%' }, auth, 400);
  await exported(second, { ...query, cursor: page.next_cursor }, auth, 400);
  const next = await list(second, { ...query, cursor: page.next_cursor, limit: 2 });
  assert.equal(next.next_cursor, undefined);
  const items = [...page.items, ...next.items];
  assert.deepEqual(items.map(item => item.key).sort(), ['cases/%_incident', 'cases/private', 'cases/task']);
  const row = items.find(item => item.key === incident.key);
  assert.equal(row.version, 2);
  assert.equal(Array.from(row.preview).length, 200);
  assert.equal(row.size, Buffer.byteLength(body));
  assert.equal(items.find(item => item.key === privateNote.key).owner, writer.agent_id);
  assert.equal((await list(first, { ...query, limit: 10, key_prefix: 'cases/%_' })).items.length, 1);
  assert.equal((await list(second, { project, task_id: task.id })).items[0].key, 'cases/task');
  assert.deepEqual((await list(first, { project, updated_after: '2999-01-01T00:00:00Z' })).items, []);

  const hits = await search(second, 'iNcIdEnT beacon');
  assert.equal(hits.length, 3);
  assert.equal(hits.find(item => item.key === incident.key).body, body);
  assert.ok(hits.some(item => item.body.endsWith('own note')));
  assert.deepEqual(await search(first, 'obsolete evidence'), []);
  assert.equal((await search(second, 'incident beacon', owner)).length, 4);
  const exportPage = await exported(first, query);
  const exportNext = await exported(second, { ...query, cursor: exportPage.next_cursor, limit: 2 });
  assert.equal(exportPage.count + exportNext.count, 3);
  const records = (exportPage.content + exportNext.content).trimEnd().split('\n').map(line => JSON.parse(line));
  assert.deepEqual(records.map(row => row.key).sort(), items.map(row => row.key).sort());
  assert.equal(records.find(row => row.key === incident.key).body, body);
  const markdown = await exported(second, { ...query, key_prefix: 'cases/%_', format: 'markdown' });
  assert.ok(markdown.content.includes('## cases/%_incident') && markdown.content.includes(body));
  await exported(second, { ...query, include_files: true }, auth, 403);
  await list(second, { ...query, project: 'demo' }, auth, 403);

  const root = '/agents/' + writer.agent_id + '/credentials';
  const scoped = await call(first, root, 'POST', { label: 'Only an incident revision', permissions: [
    { resource: 'memory', resource_id: 'project:cases/%_incident:version:2', action: 'read', channel: 'both' },
  ] });
  for (const path of ['/memory/list', '/memory/search', '/memory/export']) {
    await call(second, path, 'POST', { project }, scoped.token, 403);
  }
  const tools = (await mcpTools(second, auth, 200)).result.tools.map(tool => tool.name);
  const scopedTools = (await mcpTools(first, scoped.token, 200)).result.tools.map(tool => tool.name);
  for (const name of ['memory_list', 'memory_search', 'memory_export']) {
    assert.ok(tools.includes(name));
    assert.ok(!scopedTools.includes(name));
  }
  const invoke = async (name, args) => {
    const { result } = await mcpRequest(second, auth, 'tools/call', { name, arguments: args });
    assert.equal(Boolean(result.isError), false, name);
    return result.structuredContent.data;
  };
  assert.equal((await invoke('memory_search', { project, text: 'beacon' })).length, 3);
  assert.deepEqual(await invoke('memory_list', query), page);
  assert.deepEqual(await invoke('memory_export', query), exportPage);
  await verifyMemoryExportLimit(first, second, project, auth);
  if (dsn) await verifyMemoryCatalogTenant(first, owner, incident, query);
  await call(first, '/agents/' + writer.agent_id, 'DELETE');
  await list(second, query, auth, 401);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} memory catalog preserved cursors, private visibility, tombstones and exported content`);
}

async function verifyMemoryExportLimit(first, second, project, token) {
  const body = 'a'.repeat(256 * 1024);
  for (let i = 0; i < 9; i++) {
    await call(first, '/memory', 'POST', { project, scope: 'project', key: 'bulk/proof-' + i, body });
  }
  const query = { project, key_prefix: 'bulk/', format: 'jsonl' };
  const page = await call(first, '/memory/export', 'POST', query, token);
  assert.ok(page.next_cursor && page.count < 9);
  assert.ok(Buffer.byteLength(page.content) <= 2 * 1024 * 1024);
  const next = await call(second, '/memory/export', 'POST', { ...query, cursor: page.next_cursor }, token);
  assert.equal(next.next_cursor, undefined);
  const records = (page.content + next.content).trimEnd().split('\n').map(line => JSON.parse(line));
  assert.equal(new Set(records.map(row => row.key)).size, 9);
  assert.ok(records.every(row => row.body === body));
}

async function verifyMemoryCatalogTenant(first, firstOwner, incident, query) {
  const secondOwner = randomBytes(32).toString('hex');
  const other = await start({ tenantID: tenant + '-peer', ownerToken: secondOwner });
  const { project } = incident;
  await call(other, '/projects', 'POST', { id: project }, secondOwner);
  await call(other, '/memory', 'POST', { ...incident, body: 'Peer tenant content' }, secondOwner);
  assert.deepEqual((await call(other, '/memory/search', 'POST', { project, text: 'incident beacon' }, secondOwner)), []);
  assert.deepEqual((await call(first, '/memory/search', 'POST', { project, text: 'peer tenant content' }, firstOwner)), []);
  const otherPage = await call(other, '/memory/list', 'POST', query, secondOwner);
  assert.deepEqual(otherPage.items.map(row => row.preview), ['Peer tenant content']);
  const otherExport = await call(other, '/memory/export', 'POST', query, secondOwner);
  assert.equal(otherExport.count, 1);
  assert.equal(JSON.parse(otherExport.content.trimEnd()).body, 'Peer tenant content');
  const firstPage = await call(first, '/memory/list', 'POST', query, firstOwner);
  await call(other, '/memory/list', 'POST', { ...query, cursor: firstPage.next_cursor }, secondOwner, 400);
  await call(other, '/memory/search', 'POST', { project }, firstOwner, 401);
  console.log('PostgreSQL memory catalog rejected cross-tenant contents, credentials and cursor reuse');
}

async function verifyPersistentMemorySearch(first, second) {
  const project = 'persistent-search';
  await call(first, '/projects', 'POST', { id: project });
  const writer = await call(first, '/agents', 'POST', { project, name: 'Search writer', scope: 'write' });
  const observer = await call(first, '/agents', 'POST', { project, name: 'Search reader', scope: 'read' });
  const rebuild = (base, token = owner, status = 200) => call(base, '/memory/search/rebuild', 'POST', { project }, token, status);
  await rebuild(first, observer.token, 403);
  const put = (base, key, body, extra = {}) => call(base, '/memory', 'POST', { project, scope: 'project', key, body, ...extra });
  const search = (base, text, token = observer.token, status = 200) => call(base, '/memory/search', 'POST', { project, text }, token, status);
  await put(first, 'matching', '研发文档 蓝色齿轮 ready');
  await put(second, 'candidate-only', '蓝色齿标 色齿轮');
  await put(second, 'nonmatching', 'Unrelated private-like marker');
  await call(first, '/memory', 'POST', { project, scope: 'agent', key: 'private', body: '私有 蓝色齿轮' }, writer.token);

  const task = await call(first, '/tasks/create', 'POST', { project, title: 'Indexed task', request_id: 'indexed-task' });
  await call(second, '/memory', 'POST', { project, task_id: task.id, scope: 'task', key: 'task-proof', body: '调度方案 发版清单' });

  const postgres = new URL(fixtureDSN);
  postgres.searchParams.delete('pool_max_conns');
  const sql = async source => (await execute('psql', [postgres.href, '-X', '-Atq', '-v', 'ON_ERROR_STOP=1', '-c', source])).stdout.trim();
  assert.equal(await sql("SELECT count(*) FROM mantis.memory_search_outbox WHERE project_id='persistent-search'"), '4');
  assert.equal(await sql(`BEGIN;
    INSERT INTO mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version,body,body_size,author,created_at)
    VALUES('${tenant}','persistent-search','project','','','rolled-back',1,decode('00','hex'),1,'fixture',clock_timestamp());
    SELECT EXISTS (SELECT 1 FROM mantis.memory_search_outbox WHERE project_id='persistent-search' AND memory_key='rolled-back');
    ROLLBACK;
    SELECT NOT EXISTS (SELECT 1 FROM mantis.memory_search_outbox WHERE project_id='persistent-search' AND memory_key='rolled-back');`), 't\nt');
  assert.equal((await rebuild(first)).indexed, 4);
  const tools = (await mcpTools(second, observer.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(!tools.includes('rebuild_memory_search'));
  const rebuildTool = await mcpRequest(second, owner, 'tools/call', { name: 'rebuild_memory_search', arguments: { project } });
  assert.equal(rebuildTool.result.structuredContent.data.indexed, 4);
  assert.equal(await sql(`SELECT count(*)=4 AND bool_and(scope IN ('project','task') AND complete AND octet_length(key_tag)=32
    AND NOT EXISTS (SELECT 1 FROM unnest(terms) token WHERE octet_length(token)<>32))
    FROM mantis.memory_search_projection WHERE project_id='persistent-search'`), 't');
  assert.deepEqual((await search(second, '蓝色齿轮')).map(row => row.key), ['matching']);
  assert.deepEqual((await search(second, '蓝色齿轮', writer.token)).map(row => row.key).sort(), ['matching', 'private']);
  const taskMatches = await call(first, '/memory/search', 'POST', { project, scope: 'task', task_id: task.id, text: '发版清单' }, observer.token);
  assert.deepEqual(taskMatches.map(row => row.key), ['task-proof']);
  assert.deepEqual((await search(first, '蓝色')).map(row => row.key).sort(), ['candidate-only', 'matching']);

  // A noncandidate's sealed bytes are deliberately unreadable. A full scan would fail.
  const damaged = "project_id='persistent-search' AND scope='project' AND memory_key='nonmatching'";
  const sealed = await sql("SELECT encode(body,'hex') FROM mantis.memory_entries WHERE " + damaged);
  assert.match(sealed, /^[0-9a-f]+$/);
  await sql("UPDATE mantis.memory_entries SET body=decode('00','hex') WHERE " + damaged);
  try {
    const restarted = await start();
    assert.deepEqual((await search(restarted, '蓝色齿轮')).map(row => row.key), ['matching']);
  } finally {
    await sql(`UPDATE mantis.memory_entries SET body=decode('${sealed}','hex') WHERE ${damaged}`);
  }

  await put(second, 'matching', 'Updated incident 三号机组', { expected_version: 1 });
  assert.deepEqual(await search(first, '蓝色齿轮'), []);
  assert.deepEqual((await search(first, '三号机组')).map(row => row.version), [2]);
  assert.equal(await sql("SELECT count(*) FROM mantis.memory_search_outbox WHERE project_id='persistent-search'"), '0');
  assert.equal(await sql("SELECT version FROM mantis.memory_search_projection WHERE project_id='persistent-search' AND memory_key='matching'"), '2');
  await call(second, '/memory/delete', 'POST', { project, scope: 'project', key: 'matching', expected_version: 2, request_id: 'search-remove' });
  assert.deepEqual(await search(first, '三号机组'), []);
  assert.equal(await sql("SELECT count(*) FROM mantis.memory_search_projection WHERE project_id='persistent-search' AND memory_key='matching'"), '0');

  await sql("DELETE FROM mantis.memory_search_projection WHERE project_id='persistent-search'");
  assert.equal((await search(first, 'Unrelated')).length, 1, 'lost projection falls back to authorized current records');
  const rebuilt = await cli(second, ['memory-index-rebuild', '-project', project]);
  assert.equal(rebuilt.indexed, 3);
  const oversized = Array.from({ length: 4102 }, (_, i) => String.fromCodePoint(0x4e00 + i)).join('') + '专用尾标';
  await put(second, 'large-record', oversized);
  assert.deepEqual((await search(first, '专用尾标')).map(row => row.key), ['large-record']);
  assert.equal(await sql(`SELECT NOT complete AND cardinality(terms)=0 FROM mantis.memory_search_projection
    WHERE project_id='persistent-search' AND memory_key='large-record'`), 't');

  const retained = JSON.parse(await readFile(contentKeyFile, 'utf8'));
  const rotatedKey = async filename => {
    const keyFile = join(directory, filename);
    await writeFile(keyFile, JSON.stringify({ active: 'rotation', keys: { ...retained.keys, rotation: randomBytes(32).toString('base64') } }), { mode: 0o600 });
    return start({ keyFile });
  };
  const [rotated, peerWithDifferentKey] = await Promise.all([rotatedKey('rotated-search.json'), rotatedKey('peer-search.json')]);
  assert.equal((await rebuild(rotated)).indexed, 3);
  assert.equal((await search(rotated, 'Unrelated')).length, 1);
  assert.equal((await search(peerWithDifferentKey, 'Unrelated')).length, 1, 'a key label alone cannot make a mismatched projection authoritative');
  assert.equal((await search(first, 'Unrelated')).length, 1, 'servers using the prior key must still search canonical bodies');
  await call(first, '/agents/' + observer.agent_id, 'DELETE');
  await search(second, 'Unrelated', observer.token, 401);
  console.log('PostgreSQL persistent search used keyed candidates, refreshed peer revisions, rebuilt missing index and respected revocation.');
}

async function verifyWorkspaceFileSync(first, second) {
  const project = 'workspace-files';
  await call(first, '/projects', 'POST', { id: project });
  const ref = { project, machine: 'team', logical_path: 'AGENTS.md' };
  const reader = await call(first, '/agents', 'POST', { project, name: 'Backup observer', scope: 'read' });
  const file = (base, action, body, token = owner, status = 200) => call(base, '/memory/files' + action, 'POST', body, token, status);
  assert.deepEqual(await file(first, '/head', ref), { version: 0 });
  await file(second, '/head', ref, reader.token, 403);
  await file(second, '/head', { ...ref, logical_path: '../AGENTS.md' }, owner, 400);

  const paths = new Map([
    ['AGENTS.md', 'Base text.\n'],
    ['CLAUDE.md', 'Build notes.\n'],
    ['CLAUDE.local.md', 'Local conventions.\n'],
    ['memory/guide.md', 'Team knowledge.\n'],
    ['.cursor/rules/local.mdc', 'Cursor scope.\n'],
  ]);
  const a = join(directory, 'workspace-a');
  const b = join(directory, 'workspace-b');
  const state = join(directory, 'workspace-state');
  await mkdir(b, { recursive: true });
  for (const [path, content] of paths) {
    const lastSlash = path.lastIndexOf('/');
    await mkdir(lastSlash === -1 ? a : join(a, path.slice(0, lastSlash)), { recursive: true });
    await writeFile(join(a, path), content);
  }
  const sync = async (base, root) => {
    const { stdout } = await execute(binary, ['memory-sync', '-url', base, '-project', project, '-machine', ref.machine,
      '-dir', root, '-state-dir', state], { env: { ...env, MANTIS_TOKEN: owner }, timeout: 10000 });
    return stdout.trim().split('\n').flatMap(line => JSON.parse(line));
  };
  await sync(first, a);
  await sync(second, b);
  for (const [path, content] of paths) assert.equal(await readFile(join(b, path), 'utf8'), content);
  await writeFile(join(a, ref.logical_path), 'Workspace A.\n');
  await writeFile(join(b, ref.logical_path), 'Workspace B.\n');
  await sync(first, a);
  await sync(second, b);
  assert.equal(await readFile(join(b, ref.logical_path), 'utf8'), 'Workspace B.\n');
  const pending = await file(first, '/conflicts/list', { project, machine: ref.machine });
  assert.equal(pending.items.length, 1);
  const conflict_id = pending.items[0].conflict_id;
  const conflict = await file(second, '/conflicts/get', { project, conflict_id });
  assert.deepEqual([conflict.base.body, conflict.observed.body, conflict.current.body, conflict.incoming],
    ['Base text.\n', 'Workspace A.\n', 'Workspace A.\n', 'Workspace B.\n']);
  await file(first, '/conflicts/get', { project, conflict_id }, reader.token, 403);
  const decision = { project, conflict_id, expected_version: 2, resolution: 'merged', content: 'Merged both.\n', request_id: 'review-file' };
  await file(first, '/conflicts/resolve', { ...decision, expected_version: 1 }, owner, 409);
  const resolved = await file(second, '/conflicts/resolve', decision);
  assert.equal(resolved.head.version, 3);
  assert.deepEqual(await file(first, '/conflicts/resolve', decision), resolved);
  assert.equal((await file(second, '/conflicts/list', { project, machine: ref.machine })).items.length, 0);
  await sync(second, b);
  await sync(first, a);
  assert.equal(await readFile(join(a, ref.logical_path), 'utf8'), decision.content);
  assert.equal(await readFile(join(b, ref.logical_path), 'utf8'), decision.content);
  assert.equal((await file(first, '/get', { ...ref, version: 1 })).body, 'Base text.\n');

  const empty = { ...ref, logical_path: 'memory/empty.md' };
  assert.equal((await file(second, '', { ...empty, content: '', expected_version: 0 })).body, '');
  const remove = { project, scope: 'file', key: 'team/memory/empty.md', expected_version: 1, request_id: 'delete-file' };
  await call(first, '/memory/delete', 'POST', remove);
  assert.deepEqual(await file(second, '/head', empty), { version: 1, deleted: true });
  const write = { ...empty, content: 'Recovered text.\n', expected_version: 1, request_id: 'recover-file' };
  const staged = await file(first, '/sync', write);
  assert.equal(staged.state, 'conflict');
  assert.deepEqual(await file(second, '/sync', write), staged);
  await file(second, '/sync', { ...write, content: 'Changed request' }, owner, 409);
  const recover = { project, conflict_id: staged.conflict_id, expected_version: 1, resolution: 'incoming', request_id: 'review-delete-file' };
  await file(first, '/conflicts/resolve', recover, owner, 409);
  assert.equal((await file(first, '/conflicts/resolve', { ...recover, expected_deleted: true })).head.version, 2);
  await file(first, '/get', { ...empty, version: 1 }, owner, 404);

  assert.deepEqual((await call(first, '/memory/list', 'POST', { project })).items, []);
  assert.equal((await call(second, '/memory/export', 'POST', { project, include_files: true })).count, 6);
  await call(first, '/memory/export', 'POST', { project, include_files: true }, reader.token, 403);
  assert.equal((await call(first, '/memory/search', 'POST', { project, scope: 'file', text: 'Merged both.' })).length, 1);
  const tools = (await mcpTools(second, reader.token, 200)).result.tools.map(tool => tool.name);
  assert.ok(!tools.includes('memory_file_get') && !tools.includes('memory_file_conflict'));
  const { result } = await mcpRequest(first, owner, 'tools/call', { name: 'memory_file_get', arguments: ref });
  assert.equal(result.structuredContent.data.body, decision.content);
  assert.deepEqual(await cli(second, ['prune-memory-files', '-project', project]), { project, applied: false, file_versions: 0 });
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} workspace file sync preserved five CLI file types, conflict review, deletion and exact backups`);
}

async function verifyWorkspaceFileRetention(first, second) {
  const project = 'file-retention';
  const file = { project, machine: 'team', logical_path: 'AGENTS.md' };
  const pendingFile = { ...file, logical_path: 'memory/pending.md' };
  const deleted = { ...file, logical_path: 'CLAUDE.md' };
  const keep = { project, file_keep_versions: 1, file_max_age_hours: 1 };
  const prune = (base, query, token = owner, status = 200) => call(base, '/memory/files/retention', 'POST', query, token, status);
  const pin = (base, ref, version, pinned, token = owner, status = 200) => call(base, '/memory/files/pin', 'POST',
    { ...ref, version, pinned }, token, status);
  const read = (base, ref, version, status = 200) => call(base, '/memory/files/get', 'POST', { ...ref, version }, owner, status);
  const publish = (ref, version) => call(first, '/memory/files', 'POST', { ...ref, content: 'File version ' + version, expected_version: version - 1 });
  await call(first, '/projects', 'POST', { id: project });
  const agent = await call(first, '/agents', 'POST', { project, name: 'Retention observer', scope: 'read' });
  await prune(first, keep, agent.token, 403);
  for (let version = 1; version <= 4; version++) await publish(file, version);
  await pin(first, file, 1, true, agent.token, 403);
  await pin(first, file, 1, true);
  const conflicted = await call(second, '/memory/files/sync', 'POST',
    { ...file, expected_version: 2, content: 'Reviewed candidate', request_id: 'protect-retention-conflict' });
  const review = { project, conflict_id: conflicted.conflict_id, expected_version: 4, resolution: 'incoming', request_id: 'review-retention-conflict' };
  assert.equal((await call(first, '/memory/files/conflicts/resolve', 'POST', review)).head.version, 5);
  for (let version = 6; version <= 8; version++) await publish(file, version);
  await publish(deleted, 1);
  await publish(deleted, 2);
  await call(first, '/memory/delete', 'POST', {
    project, scope: 'file', key: 'team/CLAUDE.md', expected_version: 2, request_id: 'protect-retention-tombstone',
  });
  await publish(deleted, 3);

  await publish(pendingFile, 1);
  await publish(pendingFile, 2);
  const pending = await call(second, '/memory/files/sync', 'POST', {
    ...pendingFile, expected_version: 1, content: 'Pending offline edit', request_id: 'protect-pending-retention',
  });
  assert.equal(pending.state, 'conflict');
  await publish(pendingFile, 3);

  const postgres = new URL(fixtureDSN);
  postgres.searchParams.delete('pool_max_conns');
  const psql = async sql => (await execute('psql', [postgres.href, '-X', '-Atq', '-v', 'ON_ERROR_STOP=1', '-c', sql])).stdout.trim();
  // An already-running SQL 023 process omits this column after SQL 024 is applied.
  await psql(`UPDATE mantis.memory_file_conflicts SET bound_base_version=NULL
    WHERE project_id='file-retention' AND machine='team' AND logical_path='memory/pending.md'`);
  await psql(`UPDATE mantis.memory_entries SET created_at=statement_timestamp()-interval '2 hours'
    WHERE project_id='file-retention' AND scope='file' AND (memory_key<>'team/AGENTS.md' OR version<>6)`);
  assert.equal((await cli(first, ['prune-memory-files', '-project', project, '-file-keep-versions', '1', '-file-max-age-hours', '1'])).file_versions, 3);
  assert.equal((await prune(first, keep)).file_versions, 3);
  assert.equal((await read(second, file, 3)).version, 3, 'preview must preserve the candidate');
  const delayedUnpin = { ...file, version: 7, pinned: false, request_id: 'original-unpin-version-seven' };
  const { result: initialUnpin } = await mcpRequest(first, owner, 'tools/call', { name: 'memory_file_pin', arguments: delayedUnpin });
  const expectedUnpin = { ...file, version: 7, pinned: false };
  assert.deepEqual(initialUnpin.structuredContent.data, expectedUnpin);
  const protect = { ...delayedUnpin, pinned: true, request_id: 'protect-version-seven' };
  const protectedVersion = await call(second, '/memory/files/pin', 'POST', protect);
  assert.deepEqual(protectedVersion, { ...expectedUnpin, pinned: true });
  assert.deepEqual(await call(second, '/memory/files/pin', 'POST', delayedUnpin), expectedUnpin);
  assert.equal((await call(first, '/memory/files/pin', 'POST', { ...delayedUnpin, pinned: true }, owner, 409)).code, 'CONFLICT');
  const cleanup = { ...keep, limit: 1, apply: true, request_id: 'first-file-cleanup-batch' };
  const cleanupEvents = () => psql(`SELECT count(*) FROM mantis.project_events
    WHERE project_id='file-retention' AND kind='knowledge_retention_applied'`);
  const beforeCleanup = await cleanupEvents();
  await psql(`ALTER TABLE mantis.command_receipts ADD CONSTRAINT fixture_reject_file_cleanup
    CHECK (request_id <> 'first-file-cleanup-batch') NOT VALID`);
  try {
    assert.equal((await prune(first, cleanup, owner, 500)).code, 'INTERNAL');
  } finally {
    await psql('ALTER TABLE mantis.command_receipts DROP CONSTRAINT fixture_reject_file_cleanup');
  }
  assert.equal((await read(second, file, 3)).version, 3);
  assert.equal(await cleanupEvents(), beforeCleanup);
  const firstBatch = await prune(first, cleanup);
  assert.equal(firstBatch.file_versions, 1);
  const { result: replayedCleanup } = await mcpRequest(second, owner, 'tools/call', { name: 'prune_memory_files', arguments: cleanup });
  assert.deepEqual(replayedCleanup.structuredContent.data, firstBatch);
  assert.equal((await prune(second, { ...cleanup, limit: 2 }, owner, 409)).code, 'CONFLICT');
  await read(second, file, 3, 404);
  for (const version of [1, 2, 4, 5, 6, 7, 8]) assert.equal((await read(second, file, version)).version, version);
  await pin(second, file, 7, false);
  const concurrent = await Promise.all([prune(first, { ...keep, apply: true }), prune(second, { ...keep, apply: true })]);
  assert.deepEqual(concurrent.map(report => report.file_versions).sort(), [0, 2]);
  await read(first, file, 7, 404);
  const cliCleanup = ['prune-memory-files', '-project', project, '-apply', '-retention-request-id', 'cli-empty-cleanup',
    '-file-keep-versions', '1', '-file-max-age-hours', '1'];
  const cliReceipt = await cli(first, cliCleanup);
  assert.deepEqual(cliReceipt, { project, applied: true, file_versions: 0 });
  assert.deepEqual(await cli(second, cliCleanup), cliReceipt);
  assert.deepEqual(await call(first, '/memory/files/pin', 'POST', protect), protectedVersion);
  await read(second, file, 7, 404);
  await pin(second, file, 3, true, owner, 404);
  await pin(second, deleted, 2, true, owner, 404);
  const pendingDetails = await call(first, '/memory/files/conflicts/get', 'POST', { project, conflict_id: pending.conflict_id });
  assert.deepEqual([pendingDetails.base.version, pendingDetails.observed.version, pendingDetails.current.version], [1, 2, 3]);
  await read(first, deleted, 2, 404);
  assert.equal(await psql(`SELECT version FROM mantis.memory_entries
    WHERE project_id='file-retention' AND scope='file' AND memory_key='team/CLAUDE.md' ORDER BY version`), '2\n3');

  const offline = { ...file, expected_version: 3, content: 'Recovered from offline file', request_id: 'retention-offline-sync' };
  const staged = await call(second, '/memory/files/sync', 'POST', offline);
  assert.equal(staged.state, 'conflict');
  assert.deepEqual(await call(first, '/memory/files/sync', 'POST', offline), staged);
  const conflict = await call(first, '/memory/files/conflicts/get', 'POST', { project, conflict_id: staged.conflict_id });
  assert.equal(conflict.base_version, 3);
  assert.equal(conflict.base, undefined);
  assert.equal(conflict.observed.version, 8);
  const approved = await call(first, '/memory/files/conflicts/resolve', 'POST', {
    project, conflict_id: staged.conflict_id, expected_version: 8, resolution: 'incoming', request_id: 'retention-offline-review',
  });
  assert.equal(approved.head.version, 9);
  assert.equal((await read(second, file, 9)).body, offline.content);
  const { result } = await mcpRequest(first, owner, 'tools/call', { name: 'prune_memory_files', arguments: { project } });
  assert.equal(result.structuredContent.data.applied, false);
  console.log('PostgreSQL file retention protected pins, recent versions, tombstones and conflict references. REST and MCP replayed the original file commands, including the cleanup retried after receipt rollback.');
}

async function verifyTeamRuleSets(first, second) {
  const pinned = 'rules-pinned';
  const following = 'rules-following';
  await call(first, '/projects', 'POST', { id: pinned });
  await call(second, '/projects', 'POST', { id: following });
  const observer = name => call(first, '/agents', 'POST', { project: name, name: 'Rule reader', scope: 'read' });
  const pinnedReader = await observer(pinned);
  const follower = await observer(following);
  const rule_set = 'team-standards';
  await call(first, '/rule-sets', 'POST', { slug: rule_set, name: 'Team standards', default_vars: { release_mode: 'approval' } });
  await call(first, '/rule-sets/files', 'PUT', {
    rule_set, logical_path: 'review.md', body: 'Baseline {{ project.key }} uses {{ release_mode }}.', expected_version: 0,
  });
  await call(first, '/rule-sets/files', 'PUT', {
    rule_set, logical_path: 'review.md', body: 'Security task note.', expected_version: 0, applies_to_labels: ['security'],
  });
  await call(second, '/rule-sets/files', 'PUT', {
    rule_set, logical_path: 'review.md', target: 'cursor', body: 'Cursor only.', expected_version: 0,
  });
  const draft = await call(second, '/rule-sets/' + rule_set + '?draft=true', 'GET');
  assert.match(draft.draft_digest, /^[0-9a-f]{64}$/);
  const publish = { rule_set, expected_release: 0, expected_draft_digest: draft.draft_digest, request_id: 'rules-first' };
  await call(first, '/rule-sets/releases', 'POST', { ...publish, expected_draft_digest: 'a'.repeat(64) }, owner, 409);
  const initial = await call(first, '/rule-sets/releases', 'POST', publish);
  assert.equal(initial.release, 1);
  assert.deepEqual(await call(second, '/rule-sets/releases', 'POST', publish), initial);
  await call(second, '/rule-sets/releases', 'POST', { ...publish, notes: 'different' }, owner, 409);
  await call(second, '/rule-sets/bindings', 'PUT', { project: pinned, rule_set, pinned_release: 1, expected_binding: { exists: false } });
  await call(first, '/rule-sets/bindings', 'PUT', { project: following, rule_set });
  await call(second, '/rule-sets/bindings', 'PUT', { project: pinned, rule_set, pinned_release: 1, expected_binding: { exists: false } }, owner, 409);

  const task = await call(first, '/tasks/create', 'POST', { project: following, title: 'Restricted labels', labels: ['security'], request_id: 'rule-task' });
  const worker = await call(second, '/agents', 'POST', { project: following, name: 'Rule worker', scope: 'write' });
  const next = { project: following, request_id: 'rules-claim', rules_target: 'cursor' };
  const claim = await call(second, '/tasks/next', 'POST', next, worker.token);
  assert.equal(claim.id, task.id);
  assert.match(claim.rules_digest, /^[0-9a-f]{64}$/);
  assert.equal(claim.rules_error, undefined);

  const nextDraft = { rule_set, logical_path: 'review.md', body: 'New {{ project.key }} uses {{ release_mode }}.', expected_version: 1 };
  await call(second, '/rule-sets/files', 'PUT', nextDraft);
  await call(first, '/rule-sets/files', 'PUT', nextDraft, owner, 409);
  assert.equal((await call(first, '/rule-sets/releases', 'POST', { rule_set, expected_release: 1, request_id: 'rules-second' })).release, 2);
  const releases = project => call(second, '/projects/' + project + '/events').then(page =>
    (page.items ?? []).filter(event => event.kind === 'rule.released').map(event => event.status));
  assert.deepEqual(await releases(pinned), []);
  assert.deepEqual(await releases(following), [rule_set + '@2']);
  assert.equal((await call(second, '/rule-sets?project=' + following, 'GET', undefined, follower.token))[0].release, 2);
  await call(second, '/rule-sets/' + rule_set + '?project=' + pinned + '&release=2', 'GET', undefined, pinnedReader.token, 404);
  await call(second, '/rule-sets/' + rule_set + '?project=' + following + '&draft=true', 'GET', undefined, follower.token, 403);
  await call(second, '/rules/resolve', 'POST', { project: following }, pinnedReader.token, 403);
  const rule = await call(second, '/rules/resolve', 'POST', { project: pinned, target: 'codex' }, pinnedReader.token);
  assert.equal(rule.filename, 'AGENTS.md');
  assert.match(rule.content, /Baseline rules-pinned uses approval/);
  assert.doesNotMatch(rule.content, /New|Security task note|Cursor only/);
  const renewed = await call(first, '/tasks/heartbeat', 'POST', {
    project: following, task_id: task.id, claim_token: claim.claim_token, lease_generation: claim.lease_generation,
    rules_target: 'cursor', known_rules_digest: claim.rules_digest,
  }, worker.token);
  assert.equal(renewed.rules_changed, true);
  assert.equal(renewed.lease_generation, claim.lease_generation);
  assert.equal(renewed.rules_error, undefined);
  const recovered = await mcpRequest(second, worker.token, 'prompts/get', {
    name: 'hub-resume', arguments: { project: following, task: task.id, target: 'cursor', known_rules_digest: claim.rules_digest },
  });
  const resume = JSON.parse(recovered.result.messages[1].content.resource.text);
  assert.equal(resume.rule_status.state, 'out_of_date');
  assert.equal(resume.rule_status.rules_digest, renewed.rules_digest);
  assert.match(resume.task_rules.content, /Security task note/);
  const got = await mcpRequest(second, follower.token, 'tools/call', { name: 'get_rules', arguments: { project: following, target: 'cursor', task_id: task.id } });
  assert.match(got.result.structuredContent.data.content, /New rules-following uses approval/);
  assert.match(got.result.structuredContent.data.content, /Security task note/);
  assert.match(got.result.structuredContent.data.content, /Cursor only/);
  const started = await mcpRequest(first, follower.token, 'prompts/get', { name: 'hub-start', arguments: { project: following, target: 'codex' } });
  assert.match(JSON.stringify(started), /team-standards.*2/);
  const resource = await mcpRequest(second, follower.token, 'resources/read', { uri: 'hub://project/' + following + '/rules/codex' });
  assert.match(resource.result.contents[0].text, /New rules-following uses approval/);
  const cliRules = await cli(first, ['rules-get', '-project', pinned, '-target', 'codex']);
  assert.match(cliRules.content, /Baseline rules-pinned uses approval/);
  await call(first, '/rule-sets/bindings', 'DELETE', { project: following, rule_set });
  assert.deepEqual(await call(second, '/rule-sets?project=' + following, 'GET', undefined, follower.token), []);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} team rules published immutable releases, shared pins, delivered task rule changes and enforced project scope over REST, MCP and CLI.`);
}

async function verifyDelegatedRules(first, second) {
  const project = 'rule-delegation';
  const rule_set = 'planner-draft';
  await call(first, '/projects', 'POST', { id: project });
  const planner = await call(first, '/agents', 'POST', { project, name: 'Planner', scope: 'write' });
  const { token, agent_id } = planner;
  const secretSet = 'ungranted-draft';
  for (const slug of [rule_set, secretSet]) {
    await call(first, '/rule-sets', 'POST', { slug, name: slug });
  }
  const tool = async (server, credential, name, args, denied) => {
    const { result } = await mcpRequest(server, credential, 'tools/call', { name, arguments: args });
    if (denied) {
      assert.equal(result.isError, true, name);
      assert.equal(JSON.parse(result.content[0].text).code, denied, name);
      return;
    }
    return result.structuredContent.data;
  };
  const visible = async credential => (await mcpTools(second, credential)).result.tools.map(item => item.name);
  assert.ok(!(await visible(token)).includes('put_rule_file'));
  const draftGrant = { project, agent_id, resource: 'rule_set', resource_id: rule_set, action: 'edit_draft', channel: 'mcp', enabled: true, expected_version: 0 };
  const overrideGrant = { project, agent_id, resource: 'project_rules', resource_id: project, action: 'edit_override', channel: 'rest', enabled: true, expected_version: 0 };
  assert.equal((await call(first, '/rule-grants', 'PUT', draftGrant)).version, 1);
  assert.equal((await tool(second, owner, 'admin_put_rule_grant', overrideGrant)).version, 1);
  await call(second, '/rule-grants', 'PUT', draftGrant, owner, 409);
  const grants = '/projects/' + project + '/agents/' + agent_id + '/rule-grants';
  assert.equal((await call(second, grants)).length, 2);
  await call(second, grants, 'GET', undefined, token, 403);
  const available = await visible(token);
  assert.ok(available.includes('put_rule_file'));
  assert.ok(!available.includes('put_project_rule_override') && !available.includes('release_rule_set'));
  const draft = { rule_set, logical_path: 'policy.md', body: 'Released rule. {{ project.name }} uses {{ procedure }} via {{ hub.url }}.', expected_version: 0 };
  await call(second, '/rule-sets/files', 'PUT', draft, token, 403);
  assert.equal((await tool(second, token, 'put_rule_file', draft)).author, agent_id);
  const query = { project, rule_set, draft: true };
  assert.equal((await tool(first, token, 'get_rule_set', query)).files[0].body, draft.body);
  await tool(first, token, 'put_rule_file', { ...draft, rule_set: secretSet }, 'FORBIDDEN');
  await tool(first, token, 'release_rule_set', { rule_set, expected_release: 0, request_id: 'planner-denied' }, 'FORBIDDEN');
  await call(first, '/rule-sets/releases', 'POST', { rule_set, expected_release: 0, request_id: 'planner-approved', default_vars: { procedure: 'review' } });
  await call(first, '/rule-sets/bindings', 'PUT', { project, rule_set });
  const render = (body = {}) => call(second, '/rules/resolve', 'POST', { project, ...body }, token);
  assert.match((await render()).content, /rule-delegation uses review/);

  const initial = await call(second, '/projects/' + project + '/rule-variables');
  assert.equal(initial.revision, 0);
  const config = { project, name: 'Delivery', variables: { procedure: 'approval' }, expected_revision: 0 };
  assert.equal((await tool(first, owner, 'set_project_rule_variables', config)).revision, 1);
  await call(second, '/rule-variables', 'PUT', config, owner, 409);
  await call(second, '/rule-variables', 'PUT', { ...config, expected_revision: 1 }, token, 403);
  assert.match((await render()).content, /Delivery uses approval via https:\/\/mantis\.example\.test/);

  const override = { project, logical_path: 'policy.md', body: 'Project override.', expected_version: 0, merge_mode: 'replace' };
  await tool(first, token, 'put_project_rule_override', override, 'FORBIDDEN');
  assert.equal((await call(first, '/rule-overrides', 'PUT', override, token)).version, 1);
  await call(second, '/rule-overrides', 'PUT', override, token, 409);
  assert.equal((await call(second, '/rule-overrides/get', 'POST', { project, logical_path: override.logical_path }, token)).version, 1);
  const overridden = await render();
  assert.match(overridden.content, /Project override/);
  assert.doesNotMatch(overridden.content, /Released rule/);
  assert.equal(overridden.blocks[0].sources[0].layer, 'override');

  const { id: repository_id } = await call(first, '/repositories', 'POST', { project, remote: 'https://fixture.invalid/example/delegation.git' });
  await call(second, '/rule-overrides', 'PUT', { ...override, repository_id, merge_mode: 'remove', body: '' }, token);
  assert.doesNotMatch((await render({ repository_id })).content, /Project override/);
  assert.match((await render()).content, /Project override/);

  await call(first, '/rule-grants', 'PUT', { ...draftGrant, enabled: false, expected_version: 1 });
  assert.ok(!(await visible(token)).includes('put_rule_file'));
  await tool(second, token, 'put_rule_file', { ...draft, expected_version: 1 }, 'FORBIDDEN');
  await tool(second, token, 'get_rule_set', query, 'FORBIDDEN');
  await call(second, '/rule-grants', 'PUT', { ...draftGrant, expected_version: 2 });
  const independent = await call(second, '/agents/' + agent_id + '/credentials', 'POST', { label: 'separate tool' });
  await tool(second, independent.token, 'get_rule_set', query, 'FORBIDDEN');
  const replacement = await call(first, '/agents/' + agent_id + '/rotate', 'POST', {});
  await call(second, '/whoami', 'GET', undefined, token, 401);
  assert.equal((await tool(second, replacement.token, 'get_rule_set', query)).files[0].version, 1);
  assert.equal((await call(second, grants)).find(item => item.action === 'edit_draft').version, 3);
  await call(second, '/rule-overrides/get', 'POST', { project, logical_path: override.logical_path }, replacement.token);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} rule delegation fenced objects, channels, stale revisions and credential rotation across Hub processes.`);
}

async function verifyRuleReceipts(first, second) {
  const project = 'rule-receipts';
  const rule_set = 'workspace-policy';
  await call(first, '/projects', 'POST', { id: project });
  const worker = await call(first, '/agents', 'POST', { project, name: 'Workspace writer', scope: 'write' });
  const observer = await call(second, '/agents', 'POST', { project, name: 'Workspace observer', scope: 'read' });
  await call(first, '/rule-sets', 'POST', { slug: rule_set, name: 'Workspace policy' });
  const publish = async (server, expected, body) => {
    await call(server, '/rule-sets/files', 'PUT', { rule_set, logical_path: 'workspace.md', body, expected_version: expected });
    await call(server, '/rule-sets/releases', 'POST', { rule_set, expected_release: expected, request_id: 'workspace-release-' + expected });
  };
  await publish(first, 0, 'Current workspace release.');
  await call(first, '/rule-sets/bindings', 'PUT', { project, rule_set });
  const base = { project, machine: 'same-machine', target: 'codex' };
  const firstWorkspace = { ...base, workspace_id: 'a'.repeat(64) };
  const secondWorkspace = { ...base, workspace_id: 'b'.repeat(64) };
  const status = (server, workspace, token = worker.token) => call(server, '/rules/workspaces/status', 'POST', workspace, token);
  const before = await status(second, firstWorkspace);
  assert.equal(before.state, 'unreported');
  assert.equal(before.can_report, true);
  const report = { ...firstWorkspace, manifest_digest: before.current_digest, request_id: 'workspace-first', expected_revision: 0 };
  await call(second, '/rules/workspaces/sync', 'POST', report, observer.token, 403);
  const [receipt, duplicate] = await Promise.all([first, second].map(server => call(server, '/rules/workspaces/sync', 'POST', report, worker.token)));
  assert.equal(receipt.revision, 1);
  assert.deepEqual(duplicate, receipt);
  const setup = { ...secondWorkspace, manifest_digest: before.current_digest, request_id: 'workspace-second', expected_revision: 0 };
  const { result } = await mcpRequest(second, worker.token, 'tools/call', { name: 'report_rule_sync', arguments: setup });
  assert.equal(result.structuredContent.data.revision, 1);
  assert.equal((await status(first, secondWorkspace)).state, 'current');
  const receipts = '/projects/' + project + '/rule-sync-receipts';
  assert.deepEqual(await call(first, receipts, 'GET', undefined, observer.token), []);
  assert.equal((await status(first, firstWorkspace, observer.token)).can_report, false);

  await publish(second, 1, 'New workspace release.');
  const list = '/projects/' + project + '/rule-sync-statuses';
  assert.deepEqual((await call(first, list)).map(row => row.state), ['out_of_date', 'out_of_date']);
  assert.deepEqual(await call(second, list, 'GET', undefined, observer.token), []);
  assert.deepEqual(await call(second, '/rules/workspaces/sync', 'POST', report, worker.token), receipt);
  await call(first, '/rules/workspaces/sync', 'POST', { ...report, expected_revision: 1, request_id: 'old-digest' }, worker.token, 409);
  await call(first, '/rules/workspaces/sync', 'POST', { ...report, expected_revision: 1 }, worker.token, 409);
  const now = await status(second, firstWorkspace);
  assert.notEqual(now.current_digest, before.current_digest);
  assert.equal((await call(first, '/rules/workspaces/sync', 'POST', { ...report, manifest_digest: now.current_digest,
    expected_revision: 1, request_id: 'workspace-first-refresh' }, worker.token)).revision, 2);
  assert.equal((await status(first, secondWorkspace)).state, 'out_of_date');
  assert.equal((await status(second, firstWorkspace)).state, 'current');
  const events = await call(second, '/projects/' + project + '/events');
  assert.equal(events.items.filter(item => item.kind === 'rule.synced').length, 3);
  const outsider = await call(first, '/agents', 'POST', { project: 'rules-pinned', name: 'Outside reader', scope: 'read' });
  await call(second, list, 'GET', undefined, outsider.token, 403);
  await call(first, '/agents/' + worker.agent_id, 'DELETE');
  assert.deepEqual((await call(second, list)).map(row => row.state), ['unavailable', 'unavailable']);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} workspace receipts checked conditional revisions, replay, peer publications and principal isolation.`);
}

async function verifyProjectGrants(first, second, agent, homeToken) {
  const sibling = 'aaa-review'; // A second project sorts before the existing home project.
  await call(first, '/projects', 'POST', { id: sibling });
  const root = '/agents/' + agent;
  const grants = root + '/project-grants';
  const grant = await cli(second, ['project-grant-put', '-id', agent, '-project', sibling, '-scope', 'read', '-reviewer', '-expected-version', '0']);
  assert.equal(grant.project, sibling);
  assert.equal(grant.version, 1);
  const secondary = await cli(second, ['credential-issue', '-id', agent, '-credential-project', sibling, '-label', 'Review project']);
  assert.equal(secondary.agent_id, agent);
  assert.equal(secondary.project, sibling);
  assert.equal(secondary.reviewer, true);
  const home = await call(first, '/whoami', 'GET', undefined, homeToken);
  const reviewer = await call(second, '/whoami', 'GET', undefined, secondary.token);
  assert.equal(home.agent_id, reviewer.agent_id);
  assert.equal(home.project, 'demo');
  assert.equal(home.scope, 'write');
  assert.equal(reviewer.project, sibling);
  assert.equal(reviewer.scope, 'read');
  assert.deepEqual((await call(first, '/projects', 'GET', undefined, secondary.token)).map(item => item.id), [sibling]);
  await call(second, '/projects/demo/tasks', 'GET', undefined, secondary.token, 403);
  await call(first, '/projects/' + sibling + '/tasks', 'GET', undefined, homeToken, 403);
  await call(first, '/tasks/create', 'POST', { project: sibling, request_id: 'denied-reviewer', title: 'Forbidden write' }, secondary.token, 403);
  const tools = await mcpTools(second, secondary.token, 200);
  assert.ok(tools.result.tools.some(tool => tool.name === 'review_task'));
  assert.ok(!tools.result.tools.some(tool => tool.name === 'next_task'));
  const worker = await call(first, '/agents', 'POST', { project: sibling, name: 'Second project worker', scope: 'write' });
  const task = await call(first, '/tasks/create', 'POST', { project: sibling, title: 'Independent review', request_id: 'project-grant-task' });
  const ref = { project: sibling, task_id: task.id };
  await call(first, '/tasks/claim', 'POST', { ...ref, request_id: 'wrong-project-claim' }, homeToken, 403);
  const claim = await call(first, '/tasks/claim', 'POST', { ...ref, request_id: 'project-grant-claim' }, worker.token);
  const submission = await call(second, '/tasks/handoff', 'POST', {
    ...ref, claim_token: claim.claim_token, lease_generation: claim.lease_generation,
    to_status: 'review', note: 'Ready for review', request_id: 'project-grant-handoff',
  }, worker.token);
  const review = { ...ref, verdict: 'approve', expected_submission_revision: submission.task.submission_revision, review_request_id: 'project-grant-review' };
  await call(first, '/tasks/review', 'POST', review, homeToken, 403);
  await call(second, '/tasks/review', 'POST', review, secondary.token);
  const before = await cli(first, ['project-grant-list', '-id', agent]);
  assert.deepEqual(before.items.map(item => item.project).sort(), ['aaa-review', 'demo']);
  await call(second, grants + '/' + sibling, 'DELETE', { expected_version: 0 }, owner, 409);
  const [homeCursor, secondaryCursor] = await Promise.all([
    call(first, '/projects/demo/snapshot'), call(first, '/projects/' + sibling + '/snapshot'),
  ]);
  const [homeStream, secondaryStream] = await Promise.all([
    stream(second, homeToken, homeCursor.event_cursor), stream(second, secondary.token, secondaryCursor.event_cursor, sibling),
  ]);
  try {
    const removed = await cli(first, ['project-grant-revoke', '-id', agent, '-project', sibling, '-expected-version', '1']);
    assert.equal(removed.version, 2);
    assert.equal(removed.enabled, false);
    assert.equal((await secondaryStream.read()).done, true, 'revoked project stream stayed open');
    const marker = await call(first, '/tasks/create', 'POST', { project: 'demo', title: 'Home stream still active', request_id: 'project-grant-stream' });
    const event = await homeStream.read();
    assert.equal(event.done, false, 'revoking another project closed the home stream');
    assert.ok(new TextDecoder().decode(event.value).includes(marker.id));
  } finally {
    await Promise.allSettled([homeStream.cancel(), secondaryStream.cancel()]);
  }
  await call(second, '/whoami', 'GET', undefined, secondary.token, 401);
  assert.equal((await call(second, '/whoami', 'GET', undefined, homeToken)).project, 'demo');
  const enabled = await call(second, grants + '/' + sibling, 'PUT', { scope: 'read', expected_version: 2 });
  assert.equal(enabled.version, 3);
  await call(first, '/whoami', 'GET', undefined, secondary.token, 401);
  const replacement = await call(first, root + '/credentials', 'POST', { label: 'New project credential', project: sibling });
  const renewed = await call(second, '/whoami', 'GET', undefined, replacement.token);
  assert.equal(renewed.project, sibling);
  assert.notEqual(renewed.reviewer, true);
  const audit = await call(second, '/projects/' + sibling + '/audit');
  assert.equal(audit.items.filter(item => item.kind === 'agent_project_grant_revoked' && item.actor === agent).length, 1);
  console.log(`${dsn ? 'PostgreSQL' : 'SQLite'} project grants preserved the Agent identity, isolated roles and fenced revoked tokens`);
}

try {
  const first = await start(), second = await start();
  await call(first, '/projects', 'POST', { id: 'demo' });
  const primary = await call(first, '/agents', 'POST', { project: 'demo', name: 'Working Agent', scope: 'write' });
  const other = await call(first, '/agents', 'POST', { project: 'demo', name: 'Other Agent', scope: 'read' });
  await verifyAdminTools(first, second, primary.token, other.token);
  await verifyRecoverableDirectEnrollment(first, second);
  const root = '/agents/' + primary.agent_id;
  const path = root + '/credentials';
  const [one, two] = await Promise.all([
    call(first, path, 'POST', { label: 'Laptop', lifetime_seconds: 600 }),
    cli(second, ['credential-issue', '-id', primary.agent_id, '-label', 'Workstation', '-lifetime-seconds', '3600']),
  ]);
  assert.equal(one.agent_id, primary.agent_id);
  assert.equal(two.agent_id, primary.agent_id);
  assert.notEqual(one.token, two.token);
  assert.notEqual(one.token_id, two.token_id);
  assert.notEqual(one.generation, two.generation);
  assert.ok(Math.abs(Date.parse(one.expires_at) - Date.now() - 600000) < 2000);
  await call(first, path, 'GET', undefined, one.token, 403);
  const roster = await cli(second, ['credential-list', '-id', primary.agent_id]);
  assert.equal(roster.items.length, 3);
  assert.equal(roster.items.filter(row => row.independent).length, 2);
  for (const row of roster.items) assert.equal(row.token, undefined);
  for (const secret of [primary.token, one.token, two.token]) assert.ok(!JSON.stringify(roster).includes(secret));
  const older = await call(second, path + '?before_generation=' + Math.max(one.generation, two.generation));
  assert.equal(older.items.length, 2);
  const rolled = await call(first, root + '/rotate', 'POST', {});
  await call(second, '/whoami', 'GET', undefined, primary.token, 401);
  for (const token of [one.token, two.token, rolled.token]) {
    const identity = await call(second, '/whoami', 'GET', undefined, token);
    assert.equal(identity.agent_id, primary.agent_id);
    assert.equal(identity.scope, 'write');
  }
  const id = one.token_id;
  await call(first, '/agents/' + other.agent_id + '/credentials/' + id, 'DELETE', undefined, owner, 404);
  const snapshot = await call(second, '/projects/demo/snapshot');
  const [closing, surviving] = await Promise.all([
    stream(second, one.token, snapshot.event_cursor),
    stream(second, two.token, snapshot.event_cursor),
  ]);
  const revokeRequestId = 'revoke-workstation-token';
  try {
    await cli(first, ['credential-revoke', '-id', primary.agent_id, '-credential-id', id,
      '-credential-request-id', revokeRequestId]);
    assert.equal((await closing.read()).done, true, 'revoked token retained its stream');
    const next = await surviving.read();
    assert.equal(next.done, false, 'selective revocation closed the sibling stream');
    assert.match(new TextDecoder().decode(next.value), /agent_credential_revoked/);
  } finally {
    await Promise.all([closing.cancel(), surviving.cancel()]);
  }
  await call(second, path + '/' + two.token_id + '?request_id=' + revokeRequestId, 'DELETE', undefined, owner, 409);
  await call(second, path + '/' + id + '?request_id=' + revokeRequestId, 'DELETE');
  await call(second, path + '/' + id, 'DELETE');
  await call(second, '/whoami', 'GET', undefined, one.token, 401);
  assert.equal((await call(second, '/whoami', 'GET', undefined, two.token)).agent_id, primary.agent_id);
  assert.equal((await call(first, '/whoami', 'GET', undefined, rolled.token)).agent_id, primary.agent_id);
  const listed = await call(second, path);
  assert.equal(listed.items.find(row => row.token_id === id).state, 'revoked');
  assert.ok(Date.parse(listed.items.find(row => row.token_id === id).last_used_at) > 0);
  assert.ok(Date.parse(listed.items.find(row => row.token_id === two.token_id).last_used_at) > 0);
  const audit = await call(second, '/projects/demo/audit');
  assert.equal(audit.items.filter(item => item.kind === 'agent_credential_issued' && item.actor === primary.agent_id).length, 2);
  assert.equal(audit.items.filter(item => item.kind === 'agent_credential_revoked' && item.actor === primary.agent_id).length, 1);
  const current = listed.items.find(row => !row.independent && row.state === 'active');
  await call(first, path + '/' + current.token_id, 'DELETE');
  await call(second, '/whoami', 'GET', undefined, rolled.token, 401);
  assert.equal((await call(first, '/whoami', 'GET', undefined, two.token)).agent_id, primary.agent_id);
  const presence = await call(second, '/projects/demo/agents');
  assert.notEqual(presence.find(agent => agent.agent_id === primary.agent_id).state, 'disabled');
  const mcpOnly = await call(first, path, 'POST', { label: 'stdio Agent', channel: 'mcp' });
  const restOnly = await cli(second, ['credential-issue', '-id', primary.agent_id, '-label', 'REST dashboard', '-channel', 'rest']);
  assert.equal(mcpOnly.channel, 'mcp');
  assert.equal(restOnly.channel, 'rest');
  assert.equal((await call(second, '/whoami', 'GET', undefined, mcpOnly.token, 403)).code, 'FORBIDDEN');
  await call(second, '/projects/demo/events/stream', 'GET', undefined, mcpOnly.token, 403);
  await call(second, '/tasks/create', 'POST', { project: 'demo', title: 'Forbidden channel', request_id: 'forbidden-channel' }, mcpOnly.token, 403);
  assert.equal((await mcpTools(first, restOnly.token, 403)).code, 'FORBIDDEN');
  assert.equal((await call(second, '/whoami', 'GET', undefined, restOnly.token)).agent_id, primary.agent_id);
  assert.ok((await mcpTools(second, mcpOnly.token, 200)).result.tools.some(tool => tool.name === 'next_task'));
  assert.equal((await call(first, path)).items.find(item => item.token_id === mcpOnly.token_id).channel, 'mcp');
  await call(first, path, 'POST', { label: 'Invalid channel', channel: 'raw' }, owner, 400);
  const task = await call(first, '/tasks/create', 'POST', { project: 'demo', title: 'Verify stdio renewal', request_id: 'ch-task' });
  await assertStdioRenewal(second, mcpOnly.token, id => {
    assert.equal(id, task.id);
    return call(first, '/projects/demo/tasks/' + id);
  });
  await verifyTeamRuleSets(first, second);
  await verifyDelegatedRules(first, second);
  await verifyRuleReceipts(first, second);
  await verifyProjectGrants(first, second, primary.agent_id, two.token);
  await verifyResourceGrants(first, second, primary.agent_id, two.token);
  await verifyScopedLifecycle(first, second);
  await verifyDocumentGrants(first, second);
  await verifyMemoryGrants(first, second);
  await verifyMemoryCatalog(first, second);
  if (dsn) await verifyPersistentMemorySearch(first, second);
  await verifyWorkspaceFileSync(first, second);
  if (dsn) await verifyWorkspaceFileRetention(first, second);
  await call(first, root, 'DELETE');
  for (const token of [one.token, two.token, rolled.token, mcpOnly.token, restOnly.token]) {
    await call(second, '/whoami', 'GET', undefined, token, 401);
  }
  console.log((dsn ? 'PostgreSQL' : 'SQLite') + ' independent credentials passed across two Hub processes');
} finally {
  await Promise.all(instances.map(async ({ child, out, exited }) => {
    child.stdin.end();
    out.close();
    const fallback = setTimeout(() => child.kill(), 5000);
    await exited;
    clearTimeout(fallback);
  }));
  await rm(directory, { recursive: true });
}
