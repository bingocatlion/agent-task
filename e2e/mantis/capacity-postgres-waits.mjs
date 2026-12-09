// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';

const intervalMs = 20;
// Emit stable labels rather than SQL text, addresses, or bound arguments.
const waitQuery = `SELECT COALESCE(jsonb_agg(jsonb_build_object(
  'pid', pid, 'peer', host(client_addr) <> '127.0.0.1',
  'state', state, 'wait_type', wait_event_type, 'wait_event', wait_event,
  'query_family', CASE
    WHEN query LIKE 'WITH runtime_read_project%' OR
         query LIKE 'WITH heartbeat_lock_clock%runtime_read_project%FOR KEY SHARE%' THEN 'project_rules_read_lock'
    WHEN query LIKE 'SELECT id FROM mantis.projects%FOR NO KEY UPDATE%' OR
         query LIKE 'WITH locked AS MATERIALIZED%deps_unblock_on%' OR
         query LIKE 'WITH heartbeat_lock_clock%FOR NO KEY UPDATE OF p%' THEN 'project_write_lock'
    WHEN query LIKE 'SELECT id FROM mantis.tasks%FOR NO KEY UPDATE%' THEN 'task_write_lock'
    WHEN query LIKE 'WITH observed AS%claim_receipt_key%claim_window%' THEN 'point_claim'
    WHEN query LIKE 'WITH task_read_credential%' THEN 'credential_or_detail'
    WHEN query LIKE 'WITH observed AS%FROM mantis.cutover_handoff_receipts%' THEN 'handoff'
    WHEN query LIKE 'WITH observed AS%, saved AS (%' THEN 'checkpoint'
    WHEN query LIKE 'WITH observed AS%' THEN 'lease_and_events'
    WHEN lower(query) = 'commit' THEN 'commit'
    WHEN lower(query) LIKE 'begin%' THEN 'begin'
    ELSE 'other'
  END,
  'blocking', CASE WHEN wait_event_type='Lock' THEN pg_blocking_pids(pid) ELSE ARRAY[]::int[] END
)), '[]'::jsonb)
FROM pg_stat_activity
WHERE datname=current_database() AND usename=current_user AND pid<>pg_backend_pid()
  AND (state <> 'idle' OR xact_start IS NOT NULL)`;

export async function samplePostgresWaits(connection, measure) {
  const dsn = new URL(connection);
  assert.equal(dsn.hostname, '127.0.0.1');
  assert.equal(dsn.pathname, '/mantis_test_capacity');
  assert.equal(dsn.username, 'mantis_runtime');
  assert.equal(dsn.searchParams.get('sslmode'), 'verify-full');
  dsn.searchParams.delete('pool_max_conns');

  const child = spawn('psql', ['-X', '-A', '-t', '-q', '-w', '-v', 'ON_ERROR_STOP=1', dsn.href],
    { stdio: ['pipe', 'pipe', 'pipe'] });
  const exit = once(child, 'exit');
  const lines = createInterface({ input: child.stdout });
  let stderr = '';
  child.stdin.on('error', () => {});
  child.stderr.on('data', chunk => { stderr = (stderr + chunk).slice(-2048); });
  const firstSample = new Promise(resolve => {
    lines.on('line', line => {
      if (line.startsWith('[')) resolve();
    });
  });
  const samples = [];
  let active = false;
  lines.on('line', line => {
    if (active && line.startsWith('[')) samples.push(JSON.parse(line));
  });
  const startTimer = AbortSignal.timeout(8_000);
  child.stdin.write(waitQuery + '\n\\watch ' + intervalMs / 1000 + '\n');
  try {
    await Promise.race([
      firstSample,
      once(startTimer, 'abort').then(() => { throw new Error('PostgreSQL wait sampler did not return a sample'); }),
      exit.then(([code]) => { throw new Error(`PostgreSQL wait sampler exited (${code}): ${stderr.replace(/postgresql:\/\/\S+/g, '[connection omitted]')}`); }),
    ]);
    active = true;
    const result = await measure();
    assert.ok(child.exitCode === null && child.signalCode === null && samples.length > 0,
      'PostgreSQL wait sampler stopped before measuring writes');
    return { result, waitSampling: { interval_ms: intervalMs, samples } };
  } finally {
    active = false;
    child.kill('SIGINT');
    child.stdin.end();
    const timer = setTimeout(() => child.kill('SIGTERM'), 1000);
    try {
      await exit;
    } finally {
      clearTimeout(timer);
      lines.close();
    }
  }
}
