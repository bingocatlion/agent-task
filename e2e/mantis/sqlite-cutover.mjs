// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { promisify } from 'node:util';

const [binary, oldBinary] = process.argv.slice(2).map(path => resolve(path));
assert.ok(binary, 'Usage: node e2e/mantis/sqlite-cutover.mjs HUB_BINARY [PREVIOUS_HUB_BINARY]');
const root = await mkdtemp(join(tmpdir(), 'mantis-cutover-'));
const db = join(root, 'source.sqlite');
const token = randomBytes(32).toString('hex');
const env = {
  ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_'))),
  MANTIS_OWNER_TOKEN: token,
};
const execute = promisify(execFile);
const processes = [];

async function start(database = db, program = binary) {
  const child = spawn(program, ['serve', '-driver', 'sqlite', '-db', database, '-listen', '127.0.0.1:0',
    '-print-address', '-parent-stdin', '-reap-interval', '1s'], { env, stdio: ['pipe', 'pipe', 'pipe'] });
  child.stdin.on('error', () => {});
  let diagnostics = '';
  child.stderr.on('data', data => { diagnostics = (diagnostics + data).slice(-1000); });
  const output = createInterface({ input: child.stdout });
  const exited = once(child, 'exit');
  processes.push({ child, output, exited });
  const [address] = await Promise.race([once(output, 'line', { signal: AbortSignal.timeout(6000) }), exited]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/, diagnostics);
  return 'http://' + address;
}

async function rest(server, path, { body, bearer = token, status = 200 } = {}) {
  const response = await fetch(server + '/api/hub/v1' + path, {
    method: body === undefined ? 'GET' : 'POST', headers: { Authorization: 'Bearer ' + bearer, 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, status, path);
  return response.json();
}

async function cli(args, error) {
  if (error) {
    await assert.rejects(execute(binary, args, { env, timeout: 8000 }), result => error.test(result.stderr), args.slice(0, 2).join(' '));
    return;
  }
  return JSON.parse((await execute(binary, args, { env, timeout: 8000 })).stdout);
}

const cutover = (action, flags = [], error, database = db) => cli(['db-cutover', action, '-db', database, ...flags], error);
const change = (action, epoch, id = 'team-cutover', error) =>
  cutover(action, ['-id', id, '-expected-epoch', String(epoch)], error);

try {
  // Start the previous binary before the new one upgrades the same live database.
  const previous = oldBinary ? await start(db, oldBinary) : undefined;
  const oldHistory = oldBinary && JSON.parse((await execute(oldBinary, ['db-status', '-driver', 'sqlite', '-db', db], { env, timeout: 8000 })).stdout);
  if (oldHistory?.version === 43) {
    const legacyFrozen = join(root, 'legacy-frozen.sqlite');
    await execute(oldBinary, ['init', '-driver', 'sqlite', '-db', legacyFrozen], { env, timeout: 8000 });
    await execute(oldBinary, ['db-cutover', 'freeze', '-db', legacyFrozen, '-id', 'previous', '-expected-epoch', '1'], { env, timeout: 8000 });
    assert.equal((await cutover('status', [], undefined, legacyFrozen)).phase, 'frozen');
    const legacyResumed = await cutover('abort', ['-id', 'previous', '-expected-epoch', '2'], undefined, legacyFrozen);
    assert.equal(legacyResumed.phase, 'writable');
    await start(legacyFrozen);
    assert.equal((await cli(['db-status', '-driver', 'sqlite', '-db', legacyFrozen])).version, 56);
  }
  if (oldHistory?.version === 48) {
    const olderArchive = join(root, 'review-archive-v48.sqlite');
    const older = await start(olderArchive, oldBinary);
    const project = 'review-archive';
    const tenant = 'return-source';
    await rest(older, '/projects', { body: { id: project } });
    const task = await rest(older, '/tasks/create', { body: { project, request_id: 'archived-task', title: 'Task for archived review' } });
    const review = { project, task_id: task.id, verdict: 'approve', expected_submission_revision: 1, review_request_id: 'older-pg-review' };
    const decision = Buffer.from(JSON.stringify({ TaskID: task.id, Status: 'done', Version: 7, Revision: 1 }));
    const fingerprint = createHash('sha256').update(JSON.stringify({ Tenant: tenant, Project: project, TaskID: task.id,
      Verdict: 'approve', Note: '', Revision: 1, RequestID: review.review_request_id })).digest('hex');
    const previousDB = new DatabaseSync(olderArchive);
    try {
      previousDB.prepare('INSERT INTO return_postgres_review_receipts VALUES(?,?,?,?,?,?)').
        run(project, 'owner', review.review_request_id, tenant, fingerprint, decision);
    } finally {
      previousDB.close();
    }
    const upgraded = await start(olderArchive);
    assert.equal((await cli(['db-status', '-driver', 'sqlite', '-db', olderArchive])).version, 56);
    const database = new DatabaseSync(olderArchive, { readOnly: true });
    try {
      const row = database.prepare('SELECT kind,source_tenant,fingerprint,body FROM return_postgres_command_receipts WHERE request_id=?').
        get(review.review_request_id);
      assert.deepEqual({ ...row, body: Buffer.from(row.body) }, { kind: 'review-task', source_tenant: tenant, fingerprint, body: decision });
    } finally {
      database.close();
    }
    const replay = await rest(upgraded, '/tasks/review', { body: review });
    assert.equal(replay.id, task.id);
    assert.equal(replay.status, 'done');
    assert.equal(replay.version, 7);
    assert.equal((await rest(upgraded, `/projects/${project}/tasks/${task.id}`)).status, 'todo', 'Upgrade replay must not mutate the task');
    console.log('SQLite preserved and replayed an existing SQL 048 PostgreSQL review archive.');
  }
  if (oldHistory?.version === 50) {
    const olderArchive = join(root, 'claim-archive-v50.sqlite');
    const older = await start(olderArchive, oldBinary);
    const project = 'claim-archive';
    await rest(older, '/projects', { body: { id: project } });
    const worker = await rest(older, '/agents', { body: { project, name: 'Older claim archive', scope: 'write' } });
    const ciphertext = randomBytes(48);
    const before = new DatabaseSync(olderArchive);
    try {
      before.prepare('INSERT INTO return_postgres_claim_receipts VALUES(?,?,?,?,?,?,?,?)').
        run(project, worker.agent_id, 'claim-next', 'old-sealed-claim', 'old-tenant', 'a'.repeat(64), 'b'.repeat(64), ciphertext);
    } finally {
      before.close();
    }
    await start(olderArchive);
    const after = new DatabaseSync(olderArchive, { readOnly: true });
    try {
      const row = after.prepare(`SELECT project,principal,kind,source_tenant,fingerprint,credential_fingerprint,body
        FROM return_postgres_claim_receipts WHERE request_id='old-sealed-claim'`).get();
      assert.deepEqual({ ...row, body: Buffer.from(row.body) }, {
        project, principal: worker.agent_id, kind: 'claim-next', source_tenant: 'old-tenant',
        fingerprint: 'a'.repeat(64), credential_fingerprint: 'b'.repeat(64), body: ciphertext,
      });
    } finally {
      after.close();
    }
    console.log('SQLite SQL 051 preserved all fields and bytes in the existing SQL 050 sealed claim archive.');
  }
  const a = await start();
  const b = await start();
  const history = await cli(['db-status', '-driver', 'sqlite', '-db', db]);
  const migrations = (await readdir(new URL('../../mantis/hub/migrations/', import.meta.url)))
    .filter(name => /^[0-9]{3}_.+\.sql$/.test(name)).sort();
  assert.deepEqual(history.history.map(entry => entry.filename), migrations);
  if (oldHistory) assert.deepEqual(history.history.slice(0, oldHistory.version), oldHistory.history);
  assert.equal((await cutover('status')).phase, 'writable');
  await rest(a, '/projects', { body: { id: 'demo' } });
  const agent = await rest(b, '/agents', { body: { project: 'demo', name: 'Migration Agent', scope: 'write' } });
  const repository = await rest(a, '/repositories', { body: { project: 'demo', remote: 'https://fixture.invalid/team/cutover.git' } });
  const graphDirectory = join(db + '.graphs', repository.id);
  await mkdir(graphDirectory, { recursive: true, mode: 0o700 });
  const candidate = join(graphDirectory, 'b'.repeat(64) + '.json');
  await writeFile(candidate, 'old unreferenced graph object', { mode: 0o600 });
  await utimes(candidate, new Date(1), new Date(1));
  const task = await rest(a, '/tasks/create', { body: { project: 'demo', title: 'Review after cutover', request_id: 'pending' } });
  const claim = await rest(b, '/tasks/claim', { bearer: agent.token, body: { project: 'demo', task_id: task.id, request_id: 'active' } });
  const lease = { project: 'demo', task_id: task.id, claim_token: claim.claim_token, lease_generation: claim.lease_generation };
  await change('freeze', 1, 'team-cutover', /drain|unsettled/i);
  assert.equal((await cutover('status')).epoch, 1);
  await rest(a, '/tasks/handoff', { bearer: agent.token, body: { ...lease, request_id: 'pending-review', note: 'Review the evidence',
    to_status: 'review', snapshot: { next_step: 'Inspect the test evidence', branch: 'demo', commit: 'proof' } } });
  const [one, two] = await Promise.all([change('freeze', 1), change('freeze', 1)]);
  assert.deepEqual(one, two);
  assert.equal(one.phase, 'frozen');
  assert.equal(one.epoch, 2);
  await change('freeze', 1, 'different-cutover', /epoch|frozen/i);
  const snapshot = async server => rest(server, '/projects/demo/snapshot');
  const visible = await snapshot(b);
  assert.equal(visible.tasks.find(item => item.id === task.id).status, 'review');
  const refused = await rest(a, '/tasks/create', { status: 409, body: { project: 'demo', title: 'Must not write', request_id: 'frozen-a' } });
  assert.equal(refused.code, 'STORAGE_FROZEN');
  const peerWrite = await rest(b, '/agents', { status: 409, body: { project: 'demo', name: 'Must not issue credential', scope: 'write' } });
  assert.equal(peerWrite.code, 'STORAGE_FROZEN');
  assert.equal((await rest(a, '/knowledge/retention', { body: { project: 'demo' } })).graph_objects, 1);
  const retention = await rest(a, '/knowledge/retention', { status: 409, body: { project: 'demo', apply: true } });
  assert.equal(retention.code, 'STORAGE_FROZEN');
  assert.equal(await readFile(candidate, 'utf8'), 'old unreferenced graph object');
  if (previous) {
    const status = oldHistory.version >= 43 ? 409 : 500;
    await rest(previous, '/tasks/create', { status, body: { project: 'demo', title: 'Old process must not write', request_id: 'frozen-legacy' } });
  }
  const restarted = await start();
  assert.equal((await snapshot(restarted)).event_cursor, visible.event_cursor);
  await rest(restarted, '/tasks/create', { status: 409, body: { project: 'demo', title: 'Restart must still refuse', request_id: 'frozen-restart' } });
  const backup = join(root, 'backup');
  const bundle = await cli(['db-backup', '-driver', 'sqlite', '-db', db, '-out', backup]);
  assert.deepEqual(bundle.cutover, { epoch: 2, cutover_id: 'team-cutover' });
  const manifestPath = join(backup, 'manifest.json');
  const manifest = await readFile(manifestPath, 'utf8');
  await writeFile(manifestPath, JSON.stringify({ ...JSON.parse(manifest), cutover: { ...bundle.cutover, cutover_id: 'forged' } }));
  await cli(['db-restore', '-driver', 'sqlite', '-backup', backup, '-out', join(root, 'forged-restore')], /manifest|cutover/i);
  await writeFile(manifestPath, manifest);
  const isolated = join(root, 'restore');
  await cli(['db-restore', '-driver', 'sqlite', '-backup', backup, '-out', isolated]);
  assert.deepEqual(await cutover('status', [], undefined, join(isolated, 'mantis.db')), one);
  await cutover('abort', ['-id', 'team-cutover', '-expected-epoch', '2'],
    /original SQLite source witness/, join(isolated, 'mantis.db'));
  const restored = await start(join(isolated, 'mantis.db'));
  assert.equal((await snapshot(restored)).tasks.find(item => item.id === task.id).status, 'review');
  const preserved = await rest(restored, '/projects/demo/tasks/' + task.id, { bearer: agent.token });
  assert.equal(preserved.snapshot.next_step, 'Inspect the test evidence');
  assert.ok(preserved.notes.some(note => note.body === 'Review the evidence'));
  assert.equal(preserved.submission_revision, visible.tasks.find(item => item.id === task.id).submission_revision);
  await rest(restored, '/tasks/create', { status: 409, body: { project: 'demo', title: 'Backup remains frozen', request_id: 'frozen-backup' } });

  await change('abort', 2, 'wrong-cutover', /epoch|id|frozen/i);
  const resumed = await change('abort', 2);
  assert.equal(resumed.phase, 'writable');
  assert.equal(resumed.epoch, 3);
  assert.deepEqual(await change('abort', 2), resumed);
  await change('freeze', 1, 'team-cutover', /epoch/i);
  await rest(a, '/tasks/create', { body: { project: 'demo', title: 'Accepted after abort', request_id: 'after-abort' } });
  console.log('SQLite cutover stopped stale writers, preserved pending review and its WAL snapshot, and resumed only with the expected epoch.');
} finally {
  for (const { child } of processes) child.stdin.end();
  for (const { child, output, exited } of processes) {
    const stop = setTimeout(() => child.kill(), 5000);
    await exited;
    clearTimeout(stop);
    output.close();
  }
  await rm(root, { recursive: true, force: true });
}
