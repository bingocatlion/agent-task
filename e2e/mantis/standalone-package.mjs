// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { accessSync, constants, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

assert.equal(process.argv.length, 3, 'Usage: node e2e/mantis/standalone-package.mjs <make mantis-package archive>');
const archive = resolve(process.argv[2]);
const hubSource = fileURLToPath(new URL('../../mantis/hub/', import.meta.url));
const migrations = readdirSync(join(hubSource, 'migrations'))
  .filter(name => /^[0-9]{3}_.*\.sql$/.test(name)).sort()
  .map(name => ({ name, body: readFileSync(join(hubSource, 'migrations', name)) }));
const sql9 = 9;
const candidate = mkdtempSync(join(tmpdir(), 'mantis-package-'));
const installed = join(candidate, 'Mantis Hub');
const binary = join(installed, 'mantis-hub');
const env = {
  PATH: '/usr/bin:/bin',
  MANTIS_OWNER_TOKEN: randomBytes(32).toString('hex'),
  MANTIS_CONTENT_KEY_FILE: join(candidate, 'keys', 'content.json'),
};
const releaseFiles = [
  'README.md', 'database-operations.md', 'deploy/postgres/roles.sql', 'LICENSE', 'LICENSE.loopforge',
  'LICENSES.md', 'THIRD_PARTY_NOTICES.md', 'packages/mantis-sdk/LOOPFORGE-LICENSE.txt', 'web/index.html',
];

function sha256(bytes) {
  return createHash('sha256').update(bytes).digest('hex');
}

function openLedger(path) {
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    assert.deepEqual(db.prepare('PRAGMA foreign_key_check').all(), []);
    return {
      version: db.prepare('PRAGMA user_version').get().user_version,
      rows: db.prepare('SELECT version, filename, sha256, origin, recorded_at FROM schema_migrations ORDER BY version').all(),
    };
  } finally {
    db.close();
  }
}

function expectCurrentLedger(path) {
  const { version, rows } = openLedger(path);
  assert.equal(version, migrations.length);
  assert.equal(rows.length, version);
  for (const [index, { name, body }] of migrations.entries()) {
    const entry = rows[index];
    assert.equal(entry.version, index + 1);
    assert.equal(entry.filename, name);
    assert.equal(entry.sha256, sha256(body));
    assert.equal(entry.origin, 'applied');
    assert.ok(entry.recorded_at, `Missing recorded time for ${name}`);
  }
  const status = JSON.parse(execFileSync(binary, ['db-status', '-db', path], { cwd: installed, env, timeout: 15_000 }));
  assert.equal(status.version, version);
  assert.equal(status.target_version, version);
  assert.equal(status.history.length, version);
  assert.equal(status.pending?.length ?? 0, 0);
  return { version, rows };
}

function seedLegacyDatabase(path) {
  writeFileSync(path, '', { mode: 0o600, flag: 'wx' });
  const db = new DatabaseSync(path);
  try {
    const scripts = migrations.slice(0, sql9).map(({ body }) => body.toString());
    const records = readFileSync(join(hubSource, 'testdata/sqlite-v9/rows.sql'), 'utf8');
    db.exec(['BEGIN;', 'PRAGMA defer_foreign_keys=ON;', ...scripts, records, `PRAGMA user_version=${sql9};`, 'COMMIT;'].join('\n'));
  } finally {
    db.close();
  }
  const ledger = openLedger(path);
  assert.equal(ledger.version, sql9);
  assert.equal(ledger.rows.length, sql9);
  return ledger.rows;
}

async function withHub(path, verify) {
  const child = spawn(binary, ['serve', '-db', path, '-web-dir', 'web', '-listen', '127.0.0.1:0',
    '-print-address', '-parent-stdin'], { cwd: installed, env, stdio: ['pipe', 'pipe', 'pipe'] });
  child.stdin.on('error', () => {});
  let stderr = '';
  child.stderr.on('data', chunk => { stderr = (stderr + chunk).slice(-2048); });
  const exit = new Promise(complete => {
    child.once('error', error => complete({ error }));
    child.once('exit', (code, signal) => complete({ code, signal }));
  });
  const lines = createInterface({ input: child.stdout });
  let verified = false;
  try {
    const address = await Promise.race([lines[Symbol.asyncIterator]().next(), exit, delay(15_000, false, { ref: false })]);
    assert.match(address?.value ?? '', /^127\.0\.0\.1:\d+$/, `Installed Hub did not announce a listener. ${stderr}`);
    await verify('http://' + address.value);
    verified = true;
  } finally {
    lines.close();
    child.stdin.end();
    const stopped = await Promise.race([exit, delay(5_000, false, { ref: false })]);
    if (!stopped) {
      child.kill('SIGKILL');
      await exit;
    }
    if (verified) assert.deepEqual(stopped, { code: 0, signal: null }, 'Hub should stop cleanly before a restart');
  }
}

async function request(base, path, { token, data, expected = 200 } = {}) {
  const headers = {};
  if (token) headers.Authorization = `Bearer ${token}`;
  if (data) headers['Content-Type'] = 'application/json';
  const response = await fetch(base + path, {
    headers, method: data ? 'POST' : 'GET', body: data ? JSON.stringify(data) : undefined,
    signal: AbortSignal.timeout(5_000), redirect: 'error',
  });
  assert.equal(response.status, expected, path);
  return response;
}

async function api(base, path, data) {
  return (await request(base, '/api/hub/v1' + path, { token: env.MANTIS_OWNER_TOKEN, data })).json();
}

function expectDamagedLedgerRejected(path) {
  const db = new DatabaseSync(path);
  try {
    db.prepare('UPDATE schema_migrations SET sha256=? WHERE version=1').run('0'.repeat(64));
  } finally {
    db.close();
  }
  const damaged = openLedger(path);
  for (const command of ['db-status', 'init', 'serve']) {
    const flags = command === 'serve' ? ['-listen', '127.0.0.1:0', '-print-address', '-web-dir', 'web'] : [];
    const result = spawnSync(binary, [command, '-db', path, ...flags], { cwd: installed, env, encoding: 'utf8', timeout: 15_000 });
    assert.ifError(result.error);
    assert.notEqual(result.status, 0, command);
    assert.match(result.stderr, /checksum or filename mismatch at version 1/, command);
    assert.equal(result.stdout, '', command);
    assert.deepEqual(openLedger(path), damaged, command);
  }
}

try {
  // The archive is a local build from the Makefile under test.
  mkdirSync(installed);
  const unpack = spawnSync('tar', ['-xzf', archive, '-C', installed], { encoding: 'utf8', timeout: 30_000 });
  assert.ifError(unpack.error);
  assert.equal(unpack.status, 0, unpack.stderr);
  assert.equal(unpack.stderr, '', 'The archive should unpack without platform metadata warnings');
  accessSync(binary, constants.X_OK);
  assert.ok(lstatSync(join(installed, 'web')).isDirectory(), 'The archive must contain the browser directory itself');
  for (const name of releaseFiles) assert.ok(readFileSync(join(installed, name)).length > 0, name);
  const index = readFileSync(join(installed, 'web/index.html'));
  assert.match(index.toString(), /<title>Mantis\b/);
  const asset = index.toString().match(/src="(\/assets\/[\w.-]+\.js)"/)?.[1];
  assert.ok(asset, 'The package must include a built browser entrypoint');

  mkdirSync(join(candidate, 'keys'), { mode: 0o700 });
  writeFileSync(env.MANTIS_CONTENT_KEY_FILE, JSON.stringify({
    active: 'fixture', keys: { fixture: randomBytes(32).toString('base64') },
  }), { mode: 0o600, flag: 'wx' });

  const dataDir = join(candidate, 'data');
  mkdirSync(dataDir, { mode: 0o700 });
  const fresh = join(dataDir, 'fresh.db');
  const projectID = 'standalone-package-proof';
  await withHub(fresh, async base => {
    assert.deepEqual(await (await request(base, '/healthz')).json(), { status: 'ok' });
    assert.deepEqual(Buffer.from(await (await request(base, '/')).arrayBuffer()), index);
    assert.deepEqual(Buffer.from(await (await request(base, asset)).arrayBuffer()), readFileSync(join(installed, 'web', asset)));
    await request(base, '/api/hub/v1/projects', { expected: 401 });
    assert.equal((await api(base, '/whoami')).owner, true);
    await api(base, '/projects', { id: projectID });
  });
  const current = expectCurrentLedger(fresh);
  await withHub(fresh, async base => {
    assert.ok((await api(base, '/projects')).some(({ id }) => id === projectID));
  });
  assert.deepEqual(openLedger(fresh), current);

  const legacy = join(dataDir, 'legacy.db');
  const original = seedLegacyDatabase(legacy);
  const expectedTasks = ['Approved task:done', 'Ready downstream task:todo'];
  await withHub(legacy, async base => {
    const tasks = await api(base, '/projects/baseline/tasks');
    assert.deepEqual(tasks.map(({ title, status }) => `${title}:${status}`).sort(), expectedTasks);
  });
  const upgraded = expectCurrentLedger(legacy);
  assert.deepEqual(upgraded.rows.slice(0, sql9), original);
  await withHub(legacy, async base => {
    const tasks = await api(base, '/projects/baseline/tasks');
    assert.deepEqual(tasks.map(({ title, status }) => `${title}:${status}`).sort(), expectedTasks);
  });
  assert.deepEqual(openLedger(legacy), upgraded);
  expectDamagedLedgerRejected(legacy);

  console.log(JSON.stringify({
    platform: process.platform, architecture: process.arch, release: execFileSync(binary, ['version'], { env, encoding: 'utf8', timeout: 5_000 }).trim(),
    archive_sha256: sha256(readFileSync(archive)), binary_sha256: sha256(readFileSync(binary)),
    fresh_schema: current.version, upgraded_from: sql9, upgraded_to: upgraded.version,
    original_ledger_rows_preserved: original.length, original_tasks_preserved: expectedTasks.length,
    restarted_and_verified: true, packaged_browser_assets_verified: true, anonymous_api_rejected: true,
    content_key_from_private_file: true, archive_metadata_warnings: 0,
    tampered_ledger_rejected_by: ['db-status', 'init', 'serve'],
  }, null, 2));
} finally {
  rmSync(candidate, { recursive: true, force: true });
}
