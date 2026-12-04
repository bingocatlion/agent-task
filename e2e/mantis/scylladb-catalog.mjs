// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, execFileSync, spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';
import { promisify } from 'node:util';

assert.equal(process.argv.length, 4, 'Usage: node e2e/mantis/scylladb-catalog.mjs <mantis-hub> <compose development container>');
const [hub, container] = [resolve(process.argv[2]), process.argv[3]];
const [fixture] = JSON.parse(execFileSync('docker', ['inspect', '--type', 'container', container], { encoding: 'utf8' }));
assert.equal(fixture.Config.Labels['com.docker.compose.service'], 'development');
assert.match(fixture.Config.Image, /^scylladb\/scylla:2025\.1\./);
const [port] = fixture.NetworkSettings.Ports['9042/tcp'];
assert.equal(port.HostIp, '127.0.0.1');
const serverVersion = execFileSync('docker', ['exec', fixture.Id, 'scylla', '--version'], { encoding: 'utf8' }).trim();

const token = randomBytes(8).toString('hex');
const fresh = `mantis_catalog_${token}`;
const upgrade = `${fresh}_upgrade`;
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
Object.assign(env, {
  MANTIS_SCYLLADB_DEV_MODE: 'true',
  MANTIS_SCYLLADB_HOSTS: '127.0.0.1',
  MANTIS_SCYLLADB_PORT: port.HostPort,
  MANTIS_SCYLLADB_DATACENTER: 'datacenter1',
});

const migrations = new URL('../../mantis/hub/storage/scylladb/migrations/', import.meta.url);
const catalog = readdirSync(migrations).sort().map(filename => {
  const cql = readFileSync(new URL(filename, migrations), 'utf8');
  return { filename, cql, sha256: createHash('sha256').update(cql).digest('hex') };
});

function cliArgs(command) {
  if (command === 'db-scylla-publications') return [command, '-tenant', 'catalog-fixture'];
  return [command, '-driver', 'scylladb'];
}

function cliOptions(space, extra = {}) {
  return { encoding: 'utf8', timeout: 30_000, env: { ...env, MANTIS_SCYLLADB_KEYSPACE: space, ...extra } };
}

function run(command, space) {
  return execFileSync(hub, cliArgs(command), cliOptions(space));
}

function cli(command, space) {
  return JSON.parse(run(command, space));
}

function rejects(command, space, diagnostic, extra) {
  const result = spawnSync(hub, cliArgs(command), cliOptions(space, extra));
  assert.equal(result.status, 1, `${command} should reject the invalid ScyllaDB catalog or topology`);
  assert.match(result.stderr, diagnostic);
}

function cql(command) {
  return execFileSync('docker', ['exec', fixture.Id, 'cqlsh', '-e', command], { encoding: 'utf8', timeout: 30_000 });
}

function verifiedHistory(space) {
  const status = cli('db-status', space);
  assert.equal(status.version, catalog.length);
  assert.equal(status.target_version, catalog.length);
  assert.equal(status.history.length, catalog.length);
  for (const [i, row] of status.history.entries()) {
    assert.equal(row.version, i + 1);
    assert.equal(row.filename, catalog[i].filename);
    assert.equal(row.sha256, catalog[i].sha256);
    assert.equal(row.state, 'applied');
    assert.ok(Number.isFinite(Date.parse(row.recorded_at)));
  }
  return status.history;
}

async function concurrentInit(space) {
  const execute = promisify(execFile);
  const outcomes = await Promise.allSettled(['fixture-a', 'fixture-b'].map(instance =>
    execute(hub, cliArgs('init'), cliOptions(space, { MANTIS_INSTANCE_ID: instance }))));
  for (const result of outcomes) {
    if (result.status === 'rejected') throw result.reason;
  }
}

try {
  const initial = cli('db-probe', fresh);
  assert.equal(initial.engine, 'scylladb');
  assert.equal(initial.engine_version, serverVersion);
  assert.equal(initial.reported_members, 1);
  assert.equal(initial.write_data_center, 'datacenter1');
  assert.equal(initial.schema_agreement, true);
  assert.equal(initial.keyspace_replication_verified, false);
  assert.equal(cli('db-status', fresh).version, 0);
  assert.equal(cli('db-probe', fresh).keyspace_replication_verified, false, 'status must leave the keyspace absent');
  rejects('db-scylla-publications', fresh, /catalog is not ready/);
  rejects('db-probe', fresh, /data center/, { MANTIS_SCYLLADB_DATACENTER: 'another-dc' });
  console.log('ScyllaDB empty catalog is read-only and rejects a wrong write data center');

  await concurrentInit(fresh);
  const history = verifiedHistory(fresh);
  const completed = cli('db-status', fresh);
  assert.equal(completed.attempts?.length, catalog.length, 'fresh migrations must retain an audited attempt per version');
  for (const [index, entry] of completed.attempts.entries()) {
    assert.equal(entry.version, index + 1);
    assert.equal(entry.state, 'applied');
    assert.equal(entry.batch_id, history[index].batch_id);
    assert.equal(entry.instance_id, history[index].instance_id);
    assert.ok(entry.batch_id && ['fixture-a', 'fixture-b'].includes(entry.instance_id));
  }
  const initialized = cli('db-probe', fresh);
  assert.equal(initialized.keyspace_replication_verified, true);
  assert.equal(initialized.replication_factor, 1);
  assert.deepEqual(cli('db-scylla-publications', fresh), []);
  run('init', fresh);
  assert.deepEqual(verifiedHistory(fresh), history);
  console.log(`Concurrent initialization and repeat audit passed on ScyllaDB ${initialized.engine_version}`);

  assert.equal(catalog[2]?.filename, '003_node_incarnation.cql');
  cql(`CREATE KEYSPACE ${upgrade} WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
    AND durable_writes = true AND tablets = {'enabled': false};`);
  // Recreate the exact 002 catalog, then interrupt 003 after its ALTER and before sealing the ledger.
  for (const [i, migration] of catalog.slice(0, 3).entries()) {
    const statements = migration.cql.replaceAll('@keyspace@', upgrade).split(';').map(text => text.trim()).filter(Boolean);
    if (i < 2) statements.forEach(cql);
    const applied = i === 2 ? 'null' : `'2025-01-01T00:00:01Z'`;
    const state = i === 2 ? 'prepared' : 'applied';
    cql(`INSERT INTO ${upgrade}.schema_migrations (scope, version, sha256, state, prepared_at, applied_at)
      VALUES ('mantis-hub', ${i + 1}, '${migration.sha256}', '${state}', '2025-01-01T00:00:00Z', ${applied});`);
    if (i === 2) statements.forEach(cql);
  }
  const interrupted = cli('db-status', upgrade);
  assert.equal(interrupted.version, 2);
  assert.equal(interrupted.pending[0].state, 'prepared');
  rejects('db-scylla-publications', upgrade, /catalog is not ready/);
  run('init', upgrade);
  const resumed = verifiedHistory(upgrade);
  assert.deepEqual(resumed.slice(0, 2), interrupted.history);
  run('init', upgrade);
  assert.deepEqual(verifiedHistory(upgrade), resumed);
  console.log('Interrupted CQL 003 resumed after DDL and preserved both prior ledger records');

  cql(`ALTER TABLE ${upgrade}.immutable_nodes WITH default_time_to_live = 60;`);
  rejects('db-status', upgrade, /catalog|schema/);
  rejects('init', upgrade, /catalog|schema/);
  rejects('db-scylla-publications', upgrade, /catalog|schema/);
  cql(`ALTER TABLE ${upgrade}.immutable_nodes WITH default_time_to_live = 0;`);
  assert.deepEqual(verifiedHistory(upgrade), resumed);
  console.log('Drifted table blocked status and init without rewriting the ledger');

  const ownershipVersion = catalog.findIndex(migration => migration.filename === '004_migration_ownership.cql') + 1;
  cql(`UPDATE ${upgrade}.schema_migration_ownership SET sha256 = 'altered' WHERE version = ${ownershipVersion};`);
  rejects('db-status', upgrade, /ownership differs/);
  rejects('db-scylla-publications', upgrade, /ownership differs/);
  cql(`UPDATE ${upgrade}.schema_migration_ownership SET sha256 = '${catalog[ownershipVersion - 1].sha256}' WHERE version = ${ownershipVersion};`);
  assert.deepEqual(verifiedHistory(upgrade), resumed);
  cql(`DELETE FROM ${upgrade}.schema_migration_ownership WHERE version = ${ownershipVersion};`);
  rejects('db-status', upgrade, /no completed migration ownership record/);
  rejects('db-scylla-publications', upgrade, /no completed migration ownership record/);
  console.log('Altered or missing migration ownership prevents an audited runtime from opening');
} finally {
  for (const space of [fresh, upgrade]) {
    cql(`DROP KEYSPACE IF EXISTS ${space};`);
  }
}
