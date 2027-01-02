// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  evaluateWriteGate, latencyDistribution, readExecutionTiming, readNativeDispatchTiming, readRequestBodyTiming, request,
  runCapacity,
} from './execution-capacity.mjs';
import { nativeRunnerProfile, revokeFixtureToken } from './execution-scylladb-capacity-fixture.mjs';

test('requires both strict ScyllaDB service percentiles on both POST operations', () => {
  const measurements = {
    dispatch_create: { service: { p95_ms: 149.999, p99_ms: 199.999 }},
    dispatch_replay: { service: { p95_ms: 120, p99_ms: 150 }},
  };
  assert.equal(evaluateWriteGate('scylladb', measurements, 20, true).status, 'passed');
  assert.equal(evaluateWriteGate('scylladb', measurements, 19, true).status, 'inconclusive');
  assert.equal(evaluateWriteGate('scylladb', measurements, 20, false).reason, 'incomplete_evidence');
  measurements.dispatch_create.service.p95_ms = 150;
  assert.equal(evaluateWriteGate('scylladb', measurements, 20, true).operations.dispatch_create.passed, false);
  measurements.dispatch_create.service.p95_ms = 149;
  measurements.dispatch_replay.service.p99_ms = 200;
  assert.equal(evaluateWriteGate('scylladb', measurements, 20, true).operations.dispatch_replay.passed, false);
});

test('preserves the existing p95-only policy on other backends', () => {
  const measurements = {
    dispatch_create: { service: { p95_ms: 99.999, p99_ms: 250 }},
    dispatch_replay: { service: { p95_ms: 80, p99_ms: 250 }},
  };
  const passed = evaluateWriteGate('mongodb', measurements, 20, true);
  assert.equal(passed.status, 'passed');
  assert.equal(passed.service_p95_strictly_below_ms, 100);
  assert.equal(passed.service_p99_strictly_below_ms, undefined);
  measurements.dispatch_replay.service.p95_ms = 100;
  assert.equal(evaluateWriteGate('mongodb', measurements, 20, true).status, 'failed');
});

test('keeps the Runner bootstrap scoped to the expected native sandbox on each host', () => {
  assert.equal(nativeRunnerProfile('scylladb-macos', 'darwin').executablePath, '/usr/bin/sandbox-exec');
  assert.equal(nativeRunnerProfile('scylladb-macos', 'darwin').proof, 'scylladb-capacity-runner-proof');
  assert.equal(nativeRunnerProfile('scylladb-linux', 'linux').executablePath, '/usr/bin/bwrap');
  assert.equal(nativeRunnerProfile('scylladb-linux', 'linux').proof, 'scylladb-capacity-runner-proof');
  assert.equal(nativeRunnerProfile('mysql-linux', 'linux').executablePath, '/usr/bin/bwrap');
  assert.equal(nativeRunnerProfile('mysql-linux', 'linux').proof, 'mysql-capacity-runner-proof');
  assert.equal(nativeRunnerProfile('mongodb-macos', 'darwin').executablePath, '/usr/bin/sandbox-exec');
  assert.equal(nativeRunnerProfile('mongodb-linux', 'linux').executablePath, '/usr/bin/bwrap');
  assert.equal(nativeRunnerProfile('mongodb-macos', 'darwin').proof, 'mongodb-capacity-runner-proof');
  assert.equal(nativeRunnerProfile('mongodb-linux', 'linux').proof, 'mongodb-capacity-runner-proof');
  assert.throws(() => nativeRunnerProfile('mongodb-linux', 'darwin'), /must match its host/);
  assert.throws(() => nativeRunnerProfile('scylladb-macos', 'linux'), /must match its host/);
  assert.throws(() => nativeRunnerProfile('scylladb-linux', 'darwin'), /must match its host/);
  assert.throws(() => nativeRunnerProfile('mysql-linux', 'darwin'), /must match its host/);
});

test('fixture token cleanup falls back to the other API and requires a receipt', async () => {
  const attempts = [];
  const origins = ['http://127.0.0.1:1001', 'http://127.0.0.1:1002'];
  const revoked = await revokeFixtureToken(origins, 'tok-fixture', {}, {
    async call(origin, method, path) {
      attempts.push(origin);
      assert.equal(method, 'DELETE');
      assert.equal(path, '/api/auth/tokens/tok-fixture');
      if (origin === origins[0]) throw new Error('storage unavailable');
    },
  });
  assert.equal(revoked, true);
  assert.deepEqual(attempts, origins);
});

test('fixture token cleanup reports revocation failure when its deadline expires', async () => {
  const controller = new AbortController();
  let attempts = 0;
  const revoked = await revokeFixtureToken(['http://127.0.0.1:1001'], 'tok-fixture', {}, {
    signal: controller.signal,
    async call() {
      attempts++;
      controller.abort();
      throw new Error('storage unavailable');
    },
  });
  assert.equal(revoked, false);
  assert.equal(attempts, 1);
});

test('reads the fractional service duration from a combined Server-Timing header', () => {
  assert.equal(readExecutionTiming('other;desc="a, execution_system;dur=900", ' +
    'execution_system;dur=99.999, execution_request_body_read;dur=120.000'), 99.999);
  assert.equal(readExecutionTiming('execution_system;dur=100.000'), 100);
});

test('rejects missing, ambiguous and invalid service durations', () => {
  for (const header of [null, '', 'execution_request_body_read;dur=100.000', 'other;desc="a, execution_system;dur=900"']) {
    assert.throws(() => readExecutionTiming(header), /missing_execution_system/);
  }
  for (const header of ['execution_system', 'execution_system;dur=-1', 'execution_system;dur=0.000',
    'execution_system;dur=NaN', 'execution_system;dur=100ms', 'execution_system;dur=1;dur=2',
    'execution_system;dur=1, execution_system;dur=2', 'execution_system;dur=' + '9'.repeat(310)]) {
    assert.throws(() => readExecutionTiming(header), /invalid_execution_system/);
  }
});

test('keeps request body timing separate and preserves zero-length measurements', () => {
  assert.equal(readRequestBodyTiming('execution_system;dur=8.402, execution_request_body_read;dur=0.000'), 0);
  assert.equal(readRequestBodyTiming('execution_system;dur=8.402, execution_request_body_read;dur=0.137'), 0.137);
  assert.equal(readRequestBodyTiming('execution_system;dur=8.402'), null);
  assert.throws(() => readRequestBodyTiming('execution_request_body_read;dur=NaN'), /invalid_execution_request_body_read/);
});

test('reads only present native dispatch stages and keeps malformed diagnostics separate', () => {
  assert.deepEqual(readNativeDispatchTiming('execution_system;dur=709.395, execution_authentication;dur=4.010, ' +
    'execution_dispatch_prepare;dur=0.000, execution_dispatch_target;dur=3.405, ' +
    'execution_dispatch_command;dur=801.101, execution_dispatch_enqueue;dur=NaN, ' +
    'execution_dispatch_enqueue;dur=1.000, misc;desc="a, execution_dispatch_attach;dur=9"'), {
    stages: { execution_authentication: 4.01, execution_dispatch_prepare: 0, execution_dispatch_target: 3.405,
      execution_dispatch_command: 801.101 },
    invalid: ['execution_dispatch_enqueue'],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_system;dur=89.307'), { stages: {}, invalid: [] });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_writer;dur=3, execution_dispatch_replay_lookup;dur=5, ' +
    'execution_dispatch_project;dur=1, execution_dispatch_workflow;dur=2, execution_dispatch_sandbox;dur=4'), {
    stages: { execution_dispatch_writer: 3, execution_dispatch_replay_lookup: 5, execution_dispatch_project: 1,
      execution_dispatch_workflow: 2, execution_dispatch_sandbox: 4 },
    invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_target;dur=11, execution_dispatch_target_opening;dur=3, ' +
    'execution_dispatch_target_project_accounts;dur=6, execution_dispatch_target_closing;dur=2, execution_dispatch_target_retry;dur=4'), {
    stages: { execution_dispatch_target: 11, execution_dispatch_target_opening: 3,
      execution_dispatch_target_project_accounts: 6, execution_dispatch_target_closing: 2, execution_dispatch_target_retry: 4 },
    invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_sql_gate;dur=21.017, ' +
    'execution_dispatch_sql_prepare;dur=3.515, execution_dispatch_sql_finish;dur=0.635, ' +
    'execution_dispatch_sql_batch_wait;dur=1.125, execution_dispatch_sql_batch_persist;dur=2.515, ' +
    'execution_dispatch_sql_batch_bucket_lookup;dur=0.750, execution_dispatch_sql_batch_admission_lookup;dur=2.015, ' +
    'execution_dispatch_sql_batch_receipt_insert;dur=0.745'), {
    stages: { execution_dispatch_sql_gate: 21.017, execution_dispatch_sql_prepare: 3.515,
      execution_dispatch_sql_finish: 0.635, execution_dispatch_sql_batch_wait: 1.125,
      execution_dispatch_sql_batch_persist: 2.515, execution_dispatch_sql_batch_bucket_lookup: 0.75,
      execution_dispatch_sql_batch_admission_lookup: 2.015, execution_dispatch_sql_batch_receipt_insert: 0.745 },
    invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_attach;dur=-1'), {
    stages: {}, invalid: ['execution_dispatch_attach'],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_command_run_index_join;dur=0.124, ' +
    'execution_dispatch_workflow_settle_join;dur=1.350'), {
    stages: { execution_dispatch_command_run_index_join: 0.124, execution_dispatch_workflow_settle_join: 1.35 },
    invalid: [],
  });
});

test('reads optional Scylla enqueue wait, write and confirmation stages', () => {
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_enqueue;dur=20.103, execution_dispatch_enqueue_wait;dur=8.000, ' +
    'execution_dispatch_enqueue_batch;dur=12.103, execution_dispatch_enqueue_head;dur=2.000, ' +
    'execution_dispatch_enqueue_cas;dur=7.000, execution_dispatch_enqueue_reconcile;dur=3.000, ' +
    'execution_dispatch_enqueue_reconcile_conflict;dur=1.000, execution_dispatch_enqueue_reconcile_ambiguous;dur=2.000'), {
    stages: { execution_dispatch_enqueue: 20.103, execution_dispatch_enqueue_wait: 8, execution_dispatch_enqueue_batch: 12.103,
      execution_dispatch_enqueue_head: 2, execution_dispatch_enqueue_cas: 7, execution_dispatch_enqueue_reconcile: 3,
      execution_dispatch_enqueue_reconcile_conflict: 1, execution_dispatch_enqueue_reconcile_ambiguous: 2 },
    invalid: [],
  });
});

test('requests detailed timing only for a dispatch POST', async t => {
  const headers = [];
  t.mock.method(globalThis, 'fetch', async (_url, options) => {
    headers.push(new Headers(options.headers));
    return new Response('{}');
  });
  const config = { origin: 'http://127.0.0.1', token: 'fixture', timeoutMs: 1000 };
  const run = { key: 'fixture' };
  await request(config, run, '/api/runs/dispatch', '{}');
  await request(config, run, '/api/runs/fixture/approve', '{}');
  await request(config, run, '/api/runs/fixture');
  assert.deepEqual(headers.map(entry => entry.get('X-Mantis-Execution-Dispatch-Timing')), ['1', null, null]);
});

test('records optional Mongo dispatch stages without changing the service gate', () => {
  const header = 'execution_system;dur=98.999, execution_dispatch_prepare;dur=5.115, ' +
    'execution_dispatch_engine;dur=81.300, execution_dispatch_engine_prepare;dur=2.200, ' +
    'execution_dispatch_engine_finalize;dur=0.900, execution_dispatch_mongo_admission_wait;dur=2.100, ' +
    'execution_dispatch_mongo_transaction;dur=78.200, execution_dispatch_mongo_retry;dur=64.200, ' +
    'execution_dispatch_mongo_write_conflict_runner;dur=52.200, execution_dispatch_mongo_retry_insert;dur=12.000, ' +
    'execution_dispatch_mongo_commit_result_retry;dur=0.500, execution_dispatch_mongo_group_reservation;dur=4.000, ' +
    'execution_dispatch_mongo_group_prepare;dur=7.500, execution_dispatch_mongo_group_persist;dur=2.250, ' +
    'execution_dispatch_mongo_runner_fence;dur=1.500, execution_dispatch_mongo_runner_clock;dur=0.400, ' +
    'execution_dispatch_mongo_group_admission_read;dur=3.250, ' +
    'execution_dispatch_mongo_retry_unlisted;dur=5000';
  assert.equal(readExecutionTiming(header), 98.999);
  assert.deepEqual(readNativeDispatchTiming(header), {
    stages: { execution_dispatch_prepare: 5.115, execution_dispatch_engine: 81.3, execution_dispatch_engine_prepare: 2.2,
      execution_dispatch_engine_finalize: 0.9, execution_dispatch_mongo_admission_wait: 2.1,
      execution_dispatch_mongo_transaction: 78.2, execution_dispatch_mongo_retry: 64.2,
      execution_dispatch_mongo_write_conflict_runner: 52.2, execution_dispatch_mongo_retry_insert: 12,
      execution_dispatch_mongo_commit_result_retry: 0.5, execution_dispatch_mongo_group_reservation: 4,
      execution_dispatch_mongo_group_prepare: 7.5, execution_dispatch_mongo_group_persist: 2.25,
      execution_dispatch_mongo_runner_fence: 1.5, execution_dispatch_mongo_runner_clock: 0.4,
      execution_dispatch_mongo_group_admission_read: 3.25 },
    invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_prepare;dur=2.000, execution_dispatch_mongo_retry;dur=undefined'), {
    stages: { execution_dispatch_prepare: 2 },
    invalid: ['execution_dispatch_mongo_retry'],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_mongo_admission_bypass;dur=0.003'), {
    stages: { execution_dispatch_mongo_admission_bypass: 0.003 }, invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming('execution_dispatch_mongo_admission_batch;dur=7.183'), {
    stages: { execution_dispatch_mongo_admission_batch: 7.183 }, invalid: [],
  });
});

test('reports unrounded nearest-rank percentiles and null for empty distributions', () => {
  assert.deepEqual(latencyDistribution([150, ...Array(18).fill(1.001), 99.999]),
    { samples: 20, p50_ms: 1.001, p95_ms: 99.999, p99_ms: 150, max_ms: 150 });
  assert.deepEqual(latencyDistribution([]), { samples: 0, p50_ms: null, p95_ms: null, p99_ms: null, max_ms: null });
});

const tailFixtureDispatchPrefix = 'execution-capacity-tail';

function runMockCapacity(t, { backend = 'mongodb', create, replay, concurrency = 1 }) {
  const stored = new Map();
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (options.method === 'GET') {
      const payload = stored.get(url.pathname.split('/').at(-1));
      return Response.json(payload ?? { code: 'dispatch_not_found' }, {
        status: payload ? 200 : 404,
        headers: { 'server-timing': 'execution_system;dur=1' },
      });
    }

    const body = JSON.parse(options.body);
    const key = body.dispatchKey;
    const timings = stored.has(key) ? replay : create;
    const index = Number(key.split('-').at(-1)) - 1;
    const { service = 1, client = 1, stage, reportWait, workflowJoin, invalidIdentity } = timings[index] ?? {};
    const payload = {
      id: key, workflowId: body.workflowId, input: body.input, dispatchSettled: true,
      executionContext: { projectId: body.projectId, executionRunnerId: body.runnerId },
    };
    stored.set(key, payload);
    now += client;
    const timing = [];
    if (service !== null) timing.push(`execution_system;dur=${service}`);
    if (stage !== undefined) timing.push(`execution_dispatch_prepare;dur=${stage}`);
    if (reportWait !== undefined) timing.push(`execution_dispatch_command_report_publish_wait;dur=${reportWait}`);
    if (workflowJoin !== undefined) timing.push(`execution_dispatch_command_workflow_target_join;dur=${workflowJoin}`);
    const response = invalidIdentity ? { ...payload, input: 'wrong fixture' } : payload;
    return Response.json(response, { status: 201, headers: { 'server-timing': timing.join(', ') } });
  });

  return runCapacity({ origin: 'http://127.0.0.1', token: 'fixture', project: 'project', workflow: 'workflow',
    runner: 'runner', batch: 'tail', backend, backendVersion: 'fixture', topology: 'mock',
    runs: create.length, concurrency, timeoutMs: 1000 });
}

test('links Mongo tail percentiles to stable service ranks and uses only the strict p95 limit', async t => {
  const report = await runMockCapacity(t, {
    create: [{ service: 100, client: 800, stage: 90 }, { service: 130, client: 4 },
      { service: 100, client: 2, stage: 0 }, ...Array(17).fill({ service: 15 })],
    replay: [{ service: 250 }, { service: 99.999 }, ...Array(18).fill({ service: 20 })],
  });
  const create = report.operations.dispatch_create;
  assert.equal(report.format, 'mantis-execution-capacity-v1');
  assert.equal(report.write_gate.status, 'failed');
  assert.equal(create.service.p95_ms, 100);
  assert.equal(create.service.p99_ms, 130);
  assert.equal(create.client_round_trip.p95_ms, 4);
  assert.deepEqual(create.tail_diagnostics, {
    sample_status: 'complete', expected_samples: 20, verified_service_samples: 20, gate_passed: false,
    p95: { rank: 19, samples_at_or_above_limit: 3, sample: {
      dispatch_key: `${tailFixtureDispatchPrefix}-0003`, service_ms: 100,
      native_dispatch_stages_ms: { execution_dispatch_prepare: 0 }, client_round_trip_ms: 2,
    } },
    p99: { rank: 20, sample: {
      dispatch_key: `${tailFixtureDispatchPrefix}-0002`, service_ms: 130,
      native_dispatch_stages_ms: null, client_round_trip_ms: 4,
    } },
  });
  const replay = report.operations.dispatch_replay.tail_diagnostics;
  assert.equal(replay.gate_passed, true);
  assert.equal(replay.p95.sample.service_ms, 99.999);
  assert.equal(replay.p95.samples_at_or_above_limit, 1);
  assert.equal(replay.p99.sample.service_ms, 250);
  assert.equal(Object.hasOwn(replay.p99, 'samples_at_or_above_limit'), false);
  assert.equal(Object.hasOwn(report.operations.read_run, 'tail_diagnostics'), false);
  assert.equal(Object.hasOwn(report.operations.read_dispatch_key, 'tail_diagnostics'), false);
});

test('counts Scylla samples at and above the strict p99 boundary', async t => {
  const report = await runMockCapacity(t, {
    backend: 'scylladb',
    create: [{ service: 200 }, { service: 149.999 }, ...Array(18).fill({ service: 20 })],
    replay: [{ service: 201 }, { service: 200 }, ...Array(18).fill({ service: 20 })],
  });
  const create = report.operations.dispatch_create.tail_diagnostics;
  assert.equal(create.gate_passed, false);
  assert.equal(create.p95.sample.service_ms, 149.999);
  assert.equal(create.p95.samples_at_or_above_limit, 1);
  assert.equal(create.p99.sample.service_ms, 200);
  assert.equal(create.p99.samples_at_or_above_limit, 1);
  const replay = report.operations.dispatch_replay.tail_diagnostics;
  assert.equal(replay.p99.samples_at_or_above_limit, 2);
});

test('reports Scylla index wait and workflow join on the same service-tail sample', async t => {
  const report = await runMockCapacity(t, {
    backend: 'scylladb',
    create: [{ service: 220, reportWait: 39, workflowJoin: 9 }, ...Array(19).fill({ service: 60 })],
    replay: Array(20).fill({ service: 30 }),
  });
  const create = report.operations.dispatch_create;
  assert.equal(report.write_gate.status, 'failed');
  assert.equal(create.service.p99_ms, 220);
  assert.equal(create.native_dispatch_stages.execution_dispatch_command_report_publish_wait.p95_ms, 39);
  assert.equal(create.native_dispatch_stages.execution_dispatch_command_workflow_target_join.p95_ms, 9);
  assert.deepEqual(create.tail_diagnostics.p99.sample.native_dispatch_stages_ms, {
    execution_dispatch_command_report_publish_wait: 39,
    execution_dispatch_command_workflow_target_join: 9,
  });
});

test('labels partial ranks and excludes requests with missing service measurements or failed verification', async t => {
  const report = await runMockCapacity(t, {
    create: [{ service: 110, stage: 'NaN' }, { service: 400, invalidIdentity: true }, { service: null }],
    replay: [{ service: null }, {}, { service: null }],
    concurrency: 3,
  });
  const create = report.operations.dispatch_create;
  assert.equal(report.write_gate.reason, 'incomplete_evidence');
  assert.equal(create.attempted, 3);
  assert.equal(create.verified, 2);
  assert.deepEqual(create.samples[1].errors, ['unexpected_run_identity']);
  assert.deepEqual(create.samples[2].errors, ['missing_execution_system']);
  const rankedSample = {
    dispatch_key: `${tailFixtureDispatchPrefix}-0001`, service_ms: 110,
    native_dispatch_stages_ms: null, client_round_trip_ms: create.samples[0].client_round_trip_ms,
  };
  assert.deepEqual(create.tail_diagnostics, {
    sample_status: 'partial', expected_samples: 3, verified_service_samples: 1, gate_passed: null,
    p95: { rank: 1, samples_at_or_above_limit: 1, sample: rankedSample },
    p99: { rank: 1, sample: rankedSample },
  });
  const replay = report.operations.dispatch_replay.tail_diagnostics;
  assert.equal(replay.sample_status, 'partial');
  assert.equal(replay.verified_service_samples, 0);
  assert.deepEqual(replay.p95, { rank: null, sample: null, samples_at_or_above_limit: 0 });
  assert.deepEqual(replay.p99, { rank: null, sample: null });
});

test('reads both Runner read phases and rejects repeated or malformed durations', () => {
  const prefix = 'execution_dispatch_target_';
  const result = readNativeDispatchTiming([
    'opening_wait;dur=0.725', 'opening_cql;dur=23.437', 'opening_overhead;dur=0.0',
    'closing_wait;dur=0.512', 'closing_cql;dur=29.136', 'closing_overhead;dur=0.047',
    'closing_attempts;dur=1',
  ].map(entry => prefix + entry).join(', '));
  assert.deepEqual(result, {
    stages: {
      execution_dispatch_target_opening_wait: 0.725,
      execution_dispatch_target_opening_cql: 23.437,
      execution_dispatch_target_opening_overhead: 0,
      execution_dispatch_target_closing_wait: 0.512,
      execution_dispatch_target_closing_cql: 29.136,
      execution_dispatch_target_closing_overhead: 0.047,
    },
    invalid: [],
  });
  assert.deepEqual(readNativeDispatchTiming([
    'opening_cql;dur=1', 'opening_cql;dur=2', 'closing_wait;dur=-1',
  ].map(entry => prefix + entry).join(', ')), {
    stages: {},
    invalid: ['execution_dispatch_target_opening_cql', 'execution_dispatch_target_closing_wait'],
  });
});
