// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { cp, mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout } from 'node:timers/promises';

export async function verifyReturnActivation({ base, binary, exec, env, sqliteKey, source, sql, withHubRuntime, agent, reviewer, repositoryID, repositoryRemote }) {
  const operation = 'sqlite-activation-proof';
  const target = join(base, 'final-return-target');
  const destination = join(target, 'mantis.db');
  const connection = { ...env, MANTIS_CUTOVER_TARGET_KEY_FILE: sqliteKey, MANTIS_RETURN_WITNESS_DIR: join(base, 'local-authority') };
  const call = async (args, selected = connection) => JSON.parse((await exec(binary, args, { env: selected, timeout: 30000 })).stdout);
  const cutover = (action, ...flags) => ['db-cutover', action, '-id', operation, '-target-id', source.target_id, ...flags];
  const phase = ['-expected-epoch', String(source.source.epoch + 1)];
  const transfer = action => cutover(action, ...phase, '-db', destination);
  const pgStatus = () => call(['db-cutover', 'target-status']);
  const sqliteStatus = db => call(['db-cutover', 'status', '-db', db]);
  const reject = (args, pattern, withEnv = connection) =>
    assert.rejects(exec(binary, args, { env: withEnv, timeout: 30000 }), error => pattern.test(error.stderr));
  const project = 'demo';
  const change = 'sealed-return-checklist';
  const title = '1.1 Review the reversed task';
  const content = '- [ ] ' + title + '\n';
  const hash = text => createHash('sha256').update(text).digest('hex');
  let peer, task;
  await withHubRuntime(env, async request => {
    peer = await request('/agents', { project, name: 'Second return Agent', scope: 'write' });
    [task] = await request('/openspec/import', { project, change, repository_id: repositoryID, source_sha256: hash(content),
      entries: [{ key: '1.1', title, fingerprint: hash('\x00' + title) }] });
    const frozen = await call(cutover('freeze-return', '-expected-epoch', String(source.source.epoch)));
    assert.equal(frozen.phase, 'return-frozen');
    const staged = await call(cutover('stage-return', ...phase, '-out', target));
    assert.deepEqual(staged.deferred, {});
    const otherTarget = join(base, 'second-return-target');
    assert.notEqual((await call(cutover('stage-return', ...phase, '-out', otherTarget))).target_id, staged.target_id);

    // A restored or changed projection is insufficient proof of the live source.
    const sourceWhere = `WHERE project_id='demo' AND id='${task.id}'`;
    const updateSource = value => sql(`BEGIN; ALTER TABLE mantis.tasks DISABLE TRIGGER mantis_staged_write_fence;
      UPDATE mantis.tasks SET title='${value}' ${sourceWhere}; ALTER TABLE mantis.tasks ENABLE TRIGGER mantis_staged_write_fence; COMMIT`);
    await updateSource('Divergent source fixture');
    try {
      await reject(transfer('seal-return'), /live PostgreSQL source does not match the staged SQLite projection/);
      assert.deepEqual(await pgStatus(), frozen);
      await reject(transfer('activate-return'), /original PostgreSQL source must be sealed/);
    } finally {
      await updateSource(title);
    }
    await reject(transfer('seal-return'), /credential does not match/, {
      ...connection, MANTIS_OWNER_TOKEN: randomBytes(32).toString('hex'),
    });
    await sql(`CREATE FUNCTION mantis.fixture_fail_return_seal() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='fixture refused seal'; END; $$;
      CREATE TRIGGER fixture_fail_return_seal BEFORE UPDATE OF return_seal ON mantis.cutover_target_stage
      FOR EACH ROW EXECUTE FUNCTION mantis.fixture_fail_return_seal()`);
    try {
      await reject(transfer('seal-return'), /SQLSTATE 23514/);
      assert.deepEqual(await pgStatus(), frozen);
      assert.equal((await sqliteStatus(destination)).phase, 'return-staged');
    } finally {
      await sql('DROP TRIGGER fixture_fail_return_seal ON mantis.cutover_target_stage; DROP FUNCTION mantis.fixture_fail_return_seal()');
    }
    const sealed = await call(transfer('seal-return'));
    assert.equal(sealed.phase, 'return-sealed');
    assert.deepEqual(sealed.postgres_return, frozen.postgres_return);
    assert.equal(sealed.return_seal.target_id, staged.target_id);
    assert.equal(sealed.return_seal.source_sha256, staged.source_sha256);
    assert.equal(sealed.return_seal.target_sha256, staged.target_sha256);
    assert.deepEqual(await call(transfer('seal-return')), sealed);
    await reject(cutover('abort-return', ...phase), /source epoch is sealed/);
    await reject(cutover('seal-return', ...phase, '-db', join(otherTarget, 'mantis.db')), /sealed for a different SQLite destination/);
    await reject(cutover('activate-return', ...phase, '-db', join(otherTarget, 'mantis.db')), /different SQLite destination/);
    const stale = { project, title: 'Old PostgreSQL process must remain fenced', request_id: 'sealed-source-reject' };
    assert.equal((await request('/tasks/create', stale, agent.token, 409)).code, 'STORAGE_FROZEN');

    const archived = join(base, 'sealed-postgres');
    const manifest = await call(['db-backup', '-driver', 'postgres', '-out', archived]);
    assert.deepEqual(manifest.return_seal, sealed.return_seal);
    await sql('CREATE DATABASE mantis_test_sealed_return_restore');
    const restoredDSN = new URL(connection.MANTIS_POSTGRES_DSN);
    restoredDSN.pathname = '/mantis_test_sealed_return_restore';
    const restored = join(base, 'sealed-postgres-restored');
    const restoredEnv = { ...connection, MANTIS_POSTGRES_DSN: restoredDSN.href, MANTIS_GRAPH_BLOB_DIR: join(restored, 'graphs') };
    assert.deepEqual(await call(['db-restore', '-driver', 'postgres', '-backup', archived, '-out', restored], restoredEnv), manifest);
    assert.equal((await call(['db-cutover', 'target-status'], restoredEnv)).phase, 'return-sealed');
    await reject(transfer('activate-return'), /requires the original frozen PostgreSQL database/, restoredEnv);

    const tampered = new DatabaseSync(destination);
    try {
      tampered.exec(`CREATE TRIGGER fixture_reject_return_activation BEFORE UPDATE OF phase ON storage_cutover
        WHEN NEW.phase='writable' BEGIN SELECT RAISE(ABORT,'fixture rejected activation after receipt'); END`);
      await reject(transfer('activate-return'), /fixture rejected activation after receipt/);
      assert.deepEqual(await pgStatus(), sealed);
      assert.equal(tampered.prepare('SELECT count(*) AS total FROM storage_return_activation').get().total, 0);
      assert.equal(tampered.prepare('SELECT count(*) AS total FROM storage_return_stage').get().total, 1);
      assert.throws(() => tampered.exec('UPDATE tasks SET title=title WHERE 1'), /MANTIS_STORAGE_FROZEN/);
    } finally {
      tampered.exec('DROP TRIGGER fixture_reject_return_activation');
      tampered.close();
    }
    const copiedTarget = join(base, 'copied-before-activation');
    await cp(target, copiedTarget, { recursive: true });
    const copiedDB = join(copiedTarget, 'mantis.db');
    await reject(cutover('seal-return', ...phase, '-db', copiedDB), /sealed for a different SQLite destination/);
    await reject(cutover('activate-return', ...phase, '-db', copiedDB), /different SQLite destination/);
    const [activation, replay] = await Promise.all([call(transfer('activate-return')), call(transfer('activate-return'))]);
    assert.deepEqual(activation, replay);
    assert.deepEqual(activation.stage, staged);
    assert.deepEqual(activation.seal, sealed.return_seal);
    assert.deepEqual(await sqliteStatus(destination), {
      epoch: frozen.postgres_return.epoch + 1, phase: 'writable', cutover_id: operation,
      changed_at: activation.activated_at, return_activation: activation,
    });
    const activeCopy = join(base, 'copied-after-activation');
    await cp(target, activeCopy, { recursive: true });
    await reject(['serve', '-driver', 'sqlite', '-db', join(activeCopy, 'mantis.db'), '-listen', '127.0.0.1:0'], /destination witness is missing/);

    const sqliteEnv = { ...connection, MANTIS_CONTENT_KEY_FILE: sqliteKey };
    const taskRef = { project, task_id: task.id };
    const taskPath = `/projects/${project}/tasks/${task.id}`;
    const checkout = join(base, 'sealed-checkout');
    await exec('git', ['init', '-q', '--template=', checkout], { timeout: 5000 });
    await exec('git', ['-C', checkout, 'remote', 'add', 'origin', repositoryRemote], { timeout: 5000 });
    const { abandoned, previous, successor } = await withHubRuntime(sqliteEnv, async sqlite => {
      const tokens = [agent.token, peer.token];
      const claims = await Promise.all(tokens.map((token, i) =>
        sqlite('/tasks/next', { project, change, request_id: 'activation-claim-' + i }, token)));
      assert.equal(claims.filter(Boolean).length, 1);
      const index = claims.findIndex(Boolean);
      const lease = claims[index];
      assert.equal(lease.id, task.id);
      const abandoned = { ...taskRef, claim_token: lease.claim_token, lease_generation: lease.lease_generation };
      await sqlite('/tasks/snapshot', { ...abandoned, snapshot: { next_step: 'Continue from the saved checkpoint' } }, tokens[index]);
      const successor = tokens[1 - index];
      const deadline = Date.now() + 6000;
      while ((await sqlite(taskPath, undefined, successor)).status !== 'todo') {
        assert.ok(Date.now() < deadline, 'the abandoned SQLite lease did not expire');
        await setTimeout(40);
      }
      return { abandoned, previous: tokens[index], successor };
    }, ['-driver', 'sqlite', '-db', destination, '-lease', '1600ms', '-reap-interval', '50ms']);
    // The shortened duration belongs to the abandoned lease. Reopen the
    // installed authority with its production duration for the rest of the workflow.
    await withHubRuntime(sqliteEnv, async (sqlite, address) => {
      const continued = await sqlite('/tasks/claim', { ...taskRef, request_id: 'leased-after-expiry' }, successor);
      assert.ok(continued.lease_generation > abandoned.lease_generation);
      assert.ok(Date.parse(continued.lease_until) - Date.now() > 1600, 'the successor must use the normal lease duration');
      assert.equal((await sqlite(taskPath, undefined, successor)).snapshot.next_step, 'Continue from the saved checkpoint');
      assert.equal((await sqlite('/tasks/handoff', { ...abandoned, to_status: 'review', request_id: 'stale-holder', note: 'Expired holder' },
        previous, 409)).code, 'LEASE_LOST');
      const submitted = await sqlite('/tasks/handoff', { ...taskRef, claim_token: continued.claim_token,
        lease_generation: continued.lease_generation, to_status: 'review', request_id: 'activation-review', note: 'Reviewed checkpoint and finished' }, successor);
      await sqlite('/tasks/review', { ...taskRef, verdict: 'approve', expected_submission_revision: submitted.task.submission_revision,
        review_request_id: 'approve-after-return' }, reviewer.token);
      const pending = await sqlite(`/projects/${project}/changes/${change}/pending`);
      const relative = pending[0].source.path;
      const checklist = join(checkout, relative);
      await mkdir(dirname(checklist), { recursive: true });
      await writeFile(checklist, content);
      await exec('git', ['-C', checkout, 'add', '--', relative], { timeout: 5000 });
      const sync = await call(['sync', '-url', address, '-project', project, '-change', change, '-file', checklist],
        { ...sqliteEnv, MANTIS_TOKEN: sqliteEnv.MANTIS_OWNER_TOKEN });
      assert.deepEqual(sync, { written: 1, acknowledged: 1 });
      assert.equal(await readFile(checklist, 'utf8'), '- [x] ' + title + '\n');
      assert.deepEqual(await sqlite(`/projects/${project}/changes/${change}/pending`), []);
    }, ['-driver', 'sqlite', '-db', destination]);
    assert.deepEqual(await call(transfer('activate-return')), activation);
    assert.deepEqual(await pgStatus(), sealed);
    assert.equal((await request(taskPath, undefined, agent.token)).status, 'todo');
    assert.equal((await request('/tasks/create', stale, agent.token, 409)).code, 'STORAGE_FROZEN');

    // Recover the stopped SQLite authority at the same witnessed path.
    const sqliteBackup = join(base, 'active-sqlite-backup');
    const saved = await call(['db-backup', '-driver', 'sqlite', '-db', destination, '-out', sqliteBackup], sqliteEnv);
    assert.equal(saved.cutover, undefined);
    await rename(target, join(base, 'offline-sqlite-before-restore'));
    assert.deepEqual(await call(['db-restore', '-driver', 'sqlite', '-backup', sqliteBackup, '-out', target], sqliteEnv), saved);
    assert.deepEqual((await sqliteStatus(destination)).return_activation, activation);
    await withHubRuntime(sqliteEnv, async sqlite => {
      const recovered = await sqlite(taskPath, undefined, agent.token);
      assert.equal(recovered.status, 'done');
      assert.equal(recovered.spec_sync_status, 'synced');
      assert.deepEqual(await sqlite(`/projects/${project}/changes/${change}/pending`), []);
    }, ['-driver', 'sqlite', '-db', destination]);
    console.log('PostgreSQL permanently sealed one SQLite destination. Activation rolled back on failure and replayed idempotently. Two Agents competed, recovered an expired lease, reviewed the task and wrote tasks.md. The activated SQLite database was backed up and restored at its witnessed path.');
  });
}
