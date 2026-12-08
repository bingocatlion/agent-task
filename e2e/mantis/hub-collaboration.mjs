// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { arch, platform } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const [binaryArg, target] = process.argv.slice(2);
const localOnly = target === '--local';
assert.ok(binaryArg && (localOnly || /^[\w.-]+@[\w.-]+$/.test(target ?? '')),
  'Usage: node hub-collaboration.mjs /path/to/mantis-hub user@host | --local');
const binary = resolve(binaryArg);
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
  !key.startsWith('MANTIS_') && !key.startsWith('GIT_')));
const run = async (file, args, options = {}) => (await exec(file, args, { env, timeout: 15_000, ...options })).stdout.trimEnd();
const digest = value => createHash('sha256').update(value).digest('hex');
const quote = value => "'" + value.replaceAll("'", "'\\''") + "'";
const owner = randomBytes(32).toString('hex');
const canary = randomBytes(22).toString('hex');
const reusedMaster = !localOnly && process.env.MANTIS_COLLABORATION_SSH_CONTROL_PATH;
if (reusedMaster) assert.ok(isAbsolute(reusedMaster), 'SSH control socket must use an absolute path');
const temporary = await mkdtemp('/tmp/mantis-hub-e2e.');
const secrets = [owner, canary];
const children = [];
const askpass = env.SSH_ASKPASS && env.SSH_ASKPASS_REQUIRE === 'force';
const controlPath = reusedMaster || join(temporary, 'ssh');
const sshOptions = ['-S', controlPath, '-o', askpass && !reusedMaster ? 'BatchMode=no' : 'BatchMode=yes',
  '-o', 'NumberOfPasswordPrompts=1',
  '-o', 'ConnectTimeout=6', '-o', 'StrictHostKeyChecking=yes', '-o', 'ControlPersist=no'];
const ssh = (...args) => run('ssh', [...sshOptions, ...args]);
const remote = command => ssh('-T', target, command);
let connected = false;
let remoteDirectory;
let remoteForward;

function start(file, args, childEnv = env) {
  const child = spawn(file, args, { env: childEnv, stdio: ['pipe', 'pipe', 'pipe'] });
  const lines = createInterface({ input: child.stdout });
  const output = lines[Symbol.asyncIterator]();
  const logs = [];
  const exited = new Promise(resolve => {
    child.once('error', error => resolve({ error }));
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  child.stderr.on('data', chunk => logs.push(chunk));
  child.stdin.on('error', error => logs.push(Buffer.from(error.message)));
  const handle = { child, exited, lines, logs };
  children.push(handle);
  return {
    ...handle,
    async next(label) {
      const result = await Promise.race([output.next(), delay(10_000, null, { ref: false })]);
      assert.ok(result && !result.done, label + ' exited or did not respond');
      return result.value;
    },
  };
}

async function stop(handle) {
  handle.child.stdin.end();
  const result = await Promise.race([handle.exited, delay(4_000, null, { ref: false })]);
  if (result) return result;
  handle.child.kill('SIGKILL');
  throw new Error('Fixture process did not stop after closing stdin');
}

const identityCommand = `case "$(uname -s)" in
Darwin) ioreg -rd1 -c IOPlatformExpertDevice | awk -F'"' '/"IOPlatformUUID"/ {print $(NF-1)}' ;;
Linux) cat /etc/machine-id ;;
*) exit 2 ;;
esac`;

async function verifyMachines() {
  const localID = await run('sh', ['-c', identityCommand]);
  assert.match(localID, /^[\da-f-]{32,36}$/i);
  if (localOnly) return [digest(localID)];
  if (reusedMaster) {
    await ssh('-O', 'check', target);
  } else {
    await ssh('-M', '-N', '-f', '-o', 'ExitOnForwardFailure=yes', target);
  }
  connected = true;
  const [remoteID, remoteSystem] = await Promise.all([remote(identityCommand), remote('uname -sm')]);
  assert.match(remoteID, /^[\da-f-]{32,36}$/i);
  assert.notEqual(remoteID.toLowerCase(), localID.toLowerCase(), 'The SSH peer runs on the same machine');
  const systems = { 'darwin:arm64': 'Darwin arm64', 'darwin:x64': 'Darwin x86_64',
    'linux:arm64': 'Linux aarch64', 'linux:x64': 'Linux x86_64' };
  assert.equal(remoteSystem, systems[platform() + ':' + arch()], 'Use identical Hub builds on both machines');
  const directory = await remote('umask 077 && mktemp -d /tmp/mantis-hub-e2e.XXXXXXXX');
  assert.match(directory, /^\/tmp\/mantis-hub-e2e\.[\w]+$/);
  remoteDirectory = directory;
  return [digest(localID), digest(remoteID)];
}

async function startMCP(side, launch, token, project) {
  const process = launch(['stdio', '-heartbeat', '5s'], token);
  let sequence = 0;
  async function request(method, params) {
    process.child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: ++sequence, method, params }) + '\n');
    let response;
    do {
      response = JSON.parse(await process.next(side + ' ' + method));
    } while (response.id === undefined && response.method?.startsWith('notifications/'));
    assert.equal(response.id, sequence);
    assert.ok(response.result, side + ' MCP rejected ' + method + ' with code ' + response.error?.code);
    return response.result;
  }
  const hello = await request('initialize', {
    protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: side, version: '1' },
  });
  assert.ok(hello.protocolVersion);
  process.child.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n');
  return {
    process, token,
    async tool(name, args = {}) {
      const response = await request('tools/call', { name, arguments: name === 'whoami' ? args : { project, ...args } });
      assert.ok(!response.isError, side + ' MCP tool failed: ' + name);
      return response.structuredContent.data;
    },
  };
}

let evidence;
try {
  const machines = await verifyMachines();
  const version = await run(binary, ['--version']);
  const binaryHash = digest(await readFile(binary));
  const hub = start(binary, [
    'serve', '-db', join(temporary, 'hub.sqlite'), '-listen', '127.0.0.1:0',
    '-print-address', '-parent-stdin', '-lease', '20s', '-reap-interval', '1s',
  ], { ...env, MANTIS_OWNER_TOKEN: owner });
  const address = await hub.next('Hub startup');
  assert.match(address, /^127\.0\.0\.1:\d+$/);
  const url = 'http://' + address;
  const launchLocal = (args, token) => start(binary, [...args, '-url', url], { ...env, MANTIS_TOKEN: token });
  let launchPeer = launchLocal;
  if (!localOnly) {
    const remoteBin = join(remoteDirectory, 'mantis-hub');
    const uploadedBinary = process.env.MANTIS_SSH_FIXTURE_BINARY;
    if (uploadedBinary) {
      assert.ok(isAbsolute(uploadedBinary), 'Use an absolute path for the uploaded fixture binary');
      await remote('cp -p ' + quote(uploadedBinary) + ' ' + quote(remoteBin));
    } else {
      await run('scp', ['-q', '-o', 'ControlPath=' + controlPath, ...sshOptions.slice(2),
        binary, target + ':' + remoteBin], { timeout: 120_000 });
    }
    assert.equal((await remote('shasum -a 256 ' + quote(remoteBin))).split(/\s+/)[0], binaryHash);
    const port = await ssh('-o', 'ExitOnForwardFailure=yes', '-O', 'forward',
      '-R', '127.0.0.1:0:' + address, target);
    assert.match(port, /^\d{1,5}$/);
    assert.ok(Number(port) > 0 && Number(port) <= 65535);
    remoteForward = `127.0.0.1:${port}:${address}`;
    launchPeer = (args, token) => {
      const command = [remoteBin, ...args, '-url', 'http://127.0.0.1:' + port].map(quote).join(' ');
      const peer = start('ssh', [...sshOptions, '-T', target,
        'IFS= read -r MANTIS_TOKEN && export MANTIS_TOKEN && exec ' + command]);
      peer.child.stdin.write(token + '\n');
      return peer;
    };
  }
  const project = 'collaboration';
  const change = 'two-agents';
  const cli = async (...args) => JSON.parse(await run(binary, [...args, '-project', project, '-url', url],
    { env: { ...env, MANTIS_TOKEN: owner } }));
  async function post(path, body, token = owner, status = 200) {
    const response = await fetch(url + '/api/hub/v1/' + path, {
      method: 'POST', signal: AbortSignal.timeout(5_000),
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    assert.equal(response.status, status, path);
    return response.json();
  }
  const file = join(temporary, 'tasks.md');
  const checklist = '## 1. Main\n- [ ] 1.1 Prepare\n- [ ] 1.2 After prepare\n\n## 2. Parallel\n- [ ] 2.1 Document\n';
  await writeFile(file, checklist);
  await run('git', ['-C', temporary, 'init', '-q', '--template=']);
  await run('git', ['-C', temporary, '-c', 'core.autocrlf=false', 'add', '--', 'tasks.md']);
  await cli('project', '-unblock-on', 'done');
  await cli('import', '-change', change, '-file', file, '-sequential');
  await post('rules', { slug: 'review', body: 'Keep the acceptance evidence.' });
  await post('rules/bind', { project, slug: 'review', version: 1 });
  await post('rules', { slug: 'review', body: 'Record the follow-up evidence.' });
  const agents = [];
  for (const [side, launch] of [['host-a', launchLocal], ['host-b', launchPeer]]) {
    const { token } = await cli('agent', '-name', side);
    secrets.push(token);
    const agent = await startMCP(side, launch, token, project);
    const identity = await agent.tool('whoami', { machine: side, model: 'MCP acceptance' });
    assert.ok(identity.agent_id);
    agents.push({ ...agent, side, id: identity.agent_id });
  }
  assert.notEqual(agents[0].id, agents[1].id);
  const [firstRules, peerRules] = await Promise.all(agents.map(agent => agent.tool('get_rules', { target: 'claude' })));
  assert.equal(firstRules.filename, 'CLAUDE.md');
  assert.deepEqual(firstRules, peerRules);
  assert.equal(peerRules.rules[0].version, 1);
  const memory = { scope: 'project', key: 'test-evidence' };
  for (const body of ['First project note', 'Second project note']) {
    await agents[0].tool('memory_put', { ...memory, body });
  }
  const memoryHistory = await agents[1].tool('memory_history', memory);
  assert.deepEqual(memoryHistory.map(entry => entry.body), ['Second project note', 'First project note']);
  const claims = await Promise.all(agents.map(agent => agent.tool('next_task')));
  assert.deepEqual(claims.map(claim => claim?.spec_key).sort(), ['1.1', '2.1']);
  assert.notEqual(claims[0].id, claims[1].id);
  const index = claims.findIndex(claim => claim.spec_key === '1.1');
  const [offline, survivor] = [agents[index], agents[1 - index]];
  const [initial, parallel] = [claims[index], claims[1 - index]];
  assert.equal(initial.claimed_by, offline.id);
  assert.equal(parallel.claimed_by, survivor.id);
  assert.equal(await survivor.tool('next_task'), null, 'A dependency was claimable before approval');
  const lease = claim => ({ task_id: claim.id, claim_token: claim.claim_token });
  const snapshot = { next_step: 'Resume with the original evidence', branch: 'mvp-fixture' };
  const saved = await offline.tool('save_snapshot', { ...lease(initial), snapshot });
  assert.equal(saved.snapshot_author, offline.id);
  const document = { ...lease(initial), name: 'design.md', media_type: 'text/markdown' };
  for (const [index, text] of ['First draft', 'Second draft'].entries()) {
    const uploaded = await offline.tool('put_document', { ...document, content: Buffer.from(text).toString('base64') });
    assert.equal(uploaded.version, index + 1);
  }
  const disconnect = performance.now();
  await stop(offline.process);
  let resumed;
  while (!resumed && performance.now() - disconnect < 32_000) {
    await delay(300);
    resumed = await survivor.tool('next_task');
  }
  const takeoverMs = Math.round(performance.now() - disconnect);
  assert.ok(resumed, 'Expired lease was not reclaimed within the fixture deadline');
  assert.equal(resumed.id, initial.id);
  assert.equal(resumed.attempt, initial.attempt + 1);
  assert.equal(resumed.snapshot.next_step, snapshot.next_step);
  assert.ok(resumed.notes.some(note => note.kind === 'lease_expired' && note.author === 'system'));
  assert.equal(resumed.documents[0].version, 2);
  for (const [index, text] of ['First draft', 'Second draft'].entries()) {
    const stored = await survivor.tool('get_document', { task_id: resumed.id, name: document.name, version: index + 1 });
    assert.equal(Buffer.from(stored.content, 'base64').toString(), text);
  }
  const stale = await post('tasks/snapshot', {
    project, ...lease(initial), snapshot: { next_step: 'An obsolete writer' },
  }, offline.token, 409);
  assert.equal(stale.code, 'LEASE_LOST');
  const submitted = await survivor.tool('handoff', {
    ...lease(resumed), to_status: 'review', note: 'Takeover verified', request_id: 'two-machine-submission',
  });
  assert.equal(submitted.task.status, 'review');
  assert.equal(submitted.task.submission_revision, resumed.attempt);
  const approved = await cli('review', '-id', resumed.id, '-verdict', 'approve',
    '-expected-submission-revision', String(resumed.attempt), '-review-request-id', 'two-machine-approval');
  assert.equal(approved.status, 'done');
  await cli('sync', '-change', change, '-file', file);
  assert.equal(await readFile(file, 'utf8'), checklist.replace('[ ]', '[x]'));
  const diff = await run('git', ['-C', temporary, 'diff', '--no-ext-diff', '--no-color', '--', 'tasks.md']);
  assert.deepEqual(diff.split('\n').filter(line => /^[-+]- \[/.test(line)),
    ['-- [ ] 1.1 Prepare', '+- [x] 1.1 Prepare']);
  const stillClaimed = await survivor.tool('get_resume_context', { task_id: parallel.id });
  assert.equal(stillClaimed.status, 'doing');
  assert.equal(stillClaimed.attempt, parallel.attempt);

  const backup = await verifyBackup({ project, temporary, localOnly, remoteDirectory, launchLocal, launchPeer, remote, post });
  for (const handle of children) {
    if (handle.child.exitCode === null && handle.child.signalCode === null) await stop(handle);
    const logs = Buffer.concat(handle.logs).toString();
    assert.ok(secrets.every(secret => !logs.includes(secret)), 'Fixture secret in process logs');
  }
  evidence = {
    scope: localOnly ? 'same-host' : 'distinct-ssh-hosts', machines, version, binary_sha256: binaryHash,
    lease_ms: 20_000, reap_interval_ms: 1_000, heartbeat_ms: 5_000,
    agents: agents.map(({ side, id }, index) => ({ side, id, spec_key: claims[index].spec_key })),
    task_id: initial.id, resumed_by: survivor.side, takeover_ms: takeoverMs, approved_revision: resumed.attempt,
    stale_write: { status: 409, code: stale.code }, pinned_rule_version: 1, shared_memory_versions: 2, diff, backup,
  };
} finally {
  for (const handle of children.reverse()) {
    if (handle.child.exitCode === null && handle.child.signalCode === null) handle.child.kill('SIGKILL');
    await handle.exited;
    handle.lines.close();
  }
  try {
    if (remoteDirectory && connected) await remote('rm -rf -- ' + quote(remoteDirectory));
  } finally {
    try {
      if (connected && !reusedMaster) await ssh('-O', 'exit', target);
      if (connected && reusedMaster && remoteForward) {
        await ssh('-O', 'cancel', '-R', remoteForward, target);
      }
    } finally {
      await rm(temporary, { recursive: true, force: true });
    }
  }
}
console.log(JSON.stringify(evidence, null, 2));

async function verifyBackup({ project, temporary, localOnly, remoteDirectory, launchLocal, launchPeer, remote, post }) {
  const source = join(temporary, 'source');
  const destination = localOnly ? join(temporary, 'restored') : join(remoteDirectory, 'restored');
  const files = ['AGENTS.md', 'CLAUDE.md', 'CLAUDE.local.md',
    '.claude/projects/fixture/memory/MEMORY.md', '.cursor/rules/check.mdc'];
  const sources = new Map(files.map(file => [file, '# Fixture ' + file + '\n']));
  for (const [file, text] of sources) {
    const path = join(source, file);
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, text);
  }
  const original = '# Existing local rules\n';
  if (localOnly) {
    await mkdir(destination);
    await writeFile(join(destination, 'AGENTS.md'), original);
  } else {
    await remote('mkdir ' + quote(destination) + ' && printf %s ' + quote(original) +
      ' > ' + quote(join(destination, 'AGENTS.md')));
  }
  const watch = launchLocal(['backup', '-project', project, '-machine', 'host-a', '-dir', source, '-watch', '250ms'], owner);
  async function scan() {
    assert.equal(JSON.parse(await watch.next('Backup scan')).backed_up, files.length);
  }
  await scan();
  for (const [file, text] of sources) {
    const updated = text + 'Second backup version\n';
    await writeFile(join(source, file), updated);
    sources.set(file, updated);
  }
  await scan();
  await scan();
  watch.child.kill('SIGTERM');
  assert.equal((await watch.exited).code, 0);
  const hashes = {};
  const destinationPath = localOnly ? await realpath(destination) : await remote('cd ' + quote(destination) + ' && pwd -P');
  for (const [file, text] of sources) {
    const history = await post('memory/history', { project, scope: 'file', key: 'host-a/' + file });
    assert.deepEqual(history.map(version => version.version), [2, 1]);
    assert.equal(history[0].body, text);
    const peer = launchPeer(['restore', '-project', project, '-machine', 'host-a',
      '-dir', destination, '-file', file], owner);
    const restored = JSON.parse(await peer.next('Restore ' + file)).restored;
    assert.equal((await stop(peer)).code, 0);
    const suffix = file === 'AGENTS.md' ? file + '.mantis-restore' : file;
    assert.equal(restored, join(destinationPath, suffix));
    hashes[file] = localOnly ? digest(await readFile(restored)) :
      (await remote('shasum -a 256 ' + quote(restored))).split(/\s+/)[0];
    assert.equal(hashes[file], digest(text));
  }
  const collision = join(destination, 'AGENTS.md');
  assert.equal(localOnly ? digest(await readFile(collision)) :
    (await remote('shasum -a 256 ' + quote(collision))).split(/\s+/)[0], digest(original));
  const redacted = await post('memory', { project, scope: 'project', key: 'canary', body: 'password=' + canary });
  assert.equal(redacted.body, '[REDACTED]');
  return { hashes, collision_copy_preserved: true, versions: 2, redacted: true };
}
