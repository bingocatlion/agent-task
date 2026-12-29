// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { dispatchFixture } from './execution-capacity.mjs';
import { capacityEvidence, validateDegraded, validateFailure, verifySettled } from './execution-quorum.mjs';

const digest = value => createHash('sha256').update(value).digest('hex');
const config = { backend: 'mongodb', backendVersion: '8.0.32', origin: 'http://127.0.0.1:1',
  project: 'project', workflow: 'workflow', runner: 'runner' };
const fixture = { project_id: config.project, workflow_id: config.workflow, runner_id: config.runner };
const target = { backend: config.backend, backend_version: config.backendVersion, origin: config.origin };
const probe = dispatchFixture(config, 'quorum-probe', 'Execution quorum fixture quorum-probe');
const probeReceipt = { dispatch_key: probe.key, request_body_sha256: digest(probe.body) };
const key = 'execution-capacity-baseline-0001';
const run = { ...dispatchFixture(config, key), id: 'run-1', source: 'baseline-digest' };

test('accepts complete MongoDB capacity evidence and rejects a backend substitution', () => {
  const operations = Object.fromEntries(Object.entries({ dispatch_create: 201, read_run: 200, dispatch_replay: 201, read_dispatch_key: 200 })
    .map(([operation, status]) => [operation, { attempted: 1, verified: 1, service: { samples: 1 }, client_round_trip: { samples: 1 },
      samples: [{ dispatch_key: key, run_id: run.id, verified: true, http_status: status, errors: [], service_ms: 5, client_round_trip_ms: 7 }] }]));
  const value = { format: 'mantis-execution-capacity-v1', target, fixture: { ...fixture, batch: 'baseline' },
    errors: [], workload: { runs: 1, concurrency: 1 }, preflight: { attempted: 1, verified_absent_with_timing: 1 },
    timing: { service_metric: 'execution_system' }, operations };
  const source = { value, sha256: run.source };
  assert.deepEqual(capacityEvidence(source, config, new Set(), new Set()).receipts, [run]);
  assert.throws(() => capacityEvidence(source, { ...config, backend: 'scylladb' }, new Set(), new Set()), /same backend/);
  assert.throws(() => capacityEvidence(source, { ...config, origin: 'http://127.0.0.1:2' }, new Set(), new Set()), /same backend/);
});

test('binds degraded and minority reports to the exact MongoDB workload and probe', () => {
  const prior = { dispatch_key: run.key, run_id: run.id, expected_run_id: run.id, http_status: 200, verified: true, errors: [] };
  const degraded = { format: 'mantis-execution-quorum-v1', phase: 'degraded', status: 'passed', target, fixture,
    probe: probeReceipt, errors: [], prior_workloads: [{ sha256: run.source }],
    samples: [{ ...prior, operation: 'read_run' }, { ...prior, operation: 'read_dispatch_key' },
      { operation: 'probe_absence', dispatch_key: probe.key, verified: true, http_status: 404, errors: [],
        api_error: { error: 'dispatch key not found', code: 'dispatch_not_found' } }] };
  const workloads = [{ sha256: run.source }];
  assert.doesNotThrow(() => validateDegraded(degraded, config, probe, [run], workloads));
  const duplicate = { ...degraded, samples: [degraded.samples[0], degraded.samples[0], degraded.samples[2]] };
  assert.throws(() => validateDegraded(duplicate, config, probe, [run], workloads), /matching degraded evidence/);
  assert.throws(() => validateDegraded(degraded, config, probe, [run], [{ sha256: 'other' }]), /matching degraded evidence/);

  const failure = { format: degraded.format, phase: 'quorum-lost', status: 'passed', target, fixture, probe: probeReceipt, errors: [],
    prior_workloads: workloads,
    selected_prior: { dispatch_key: run.key, run_id: run.id, source_sha256: run.source },
    samples: ['prior_lookup', 'probe_lookup', 'prior_replay', 'probe_dispatch'].map(operation => ({
      operation, dispatch_key: operation.startsWith('prior_') ? run.key : probe.key, verified: true, http_status: 503,
      response_kind: 'credential_lookup_unavailable', api_error: { error: 'authentication service unavailable', code: 'credential_lookup_unavailable' }, errors: [],
    })) };
  assert.doesNotThrow(() => validateFailure(failure, config, probe, run, workloads));
  assert.throws(() => validateFailure({ ...failure, target: { ...target, backend: 'scylladb' } }, config, probe, run, workloads), /matching quorum-lost report/);
  assert.throws(() => validateFailure(failure, config, probe, run, [...workloads, { sha256: 'late-extra-report' }]), /matching quorum-lost report/);
  assert.throws(() => validateFailure({ ...failure, samples: [{ ...failure.samples[0], http_status: 401 }, ...failure.samples.slice(1)] },
    config, probe, run, workloads), /structured API non-acknowledgments/);
  const dependencyFailure = { ...failure.samples[0], response_kind: 'dispatch_association_unavailable',
    api_error: { error: 'dispatch association unavailable', code: 'dispatch_association_unavailable' } };
  const rest = failure.samples.slice(1);
  assert.doesNotThrow(() => validateFailure({ ...failure, samples: [dependencyFailure, ...rest] }, config, probe, run, workloads));
  assert.throws(() => validateFailure({ ...failure, samples: [{ ...dependencyFailure,
    api_error: { ...dependencyFailure.api_error, code: 'dispatch_project_denied' } }, ...rest] }, config, probe, run, workloads),
  /structured API non-acknowledgments/);
});

test('settlement requires the original run and the real Runner proof output', async t => {
  const payload = { id: run.id, workflowId: config.workflow, input: run.input, status: 'succeeded', dispatchSettled: true,
    executionContext: { projectId: config.project, executionRunnerId: config.runner },
    nodes: { proof: { status: 'succeeded', output: 'mongodb-capacity-runner-proof\n' } } };
  const fetchMock = t.mock.method(globalThis, 'fetch', async () => new Response(JSON.stringify(payload), {
    status: 200, headers: { 'Content-Type': 'application/json', 'Server-Timing': 'execution_system;dur=1, execution_request_body_read;dur=0' },
  }));
  fetchMock.mock.mockImplementationOnce(async () => { throw new DOMException('timed out', 'TimeoutError'); });
  const options = { ...config, origin: 'http://127.0.0.1:1', token: 'unit-test', concurrency: 20, timeoutMs: 1000,
    settleTimeoutMs: 1000, proofOutput: 'mongodb-capacity-runner-proof' };
  const [settled] = await verifySettled(options, [run]);
  assert.equal(settled.verified, true);
  assert.equal(settled.dispatch_settled, true);
  assert.equal(settled.transport_retries, 1);
  const [wrongOutput] = await verifySettled({ ...options, proofOutput: 'other-marker' }, [run]);
  assert.deepEqual(wrongOutput.errors, ['expected_successful_native_runner_output']);
  payload.nodes.proof.output = 'previous content mongodb-capacity-runner-proof';
  const [embeddedMarker] = await verifySettled(options, [run]);
  assert.deepEqual(embeddedMarker.errors, ['expected_successful_native_runner_output']);
  payload.id = 'substituted-run';
  const [wrongRun] = await verifySettled(options, [run]);
  assert.deepEqual(wrongRun.errors, ['expected_original_run_receipt']);
  assert.equal(fetchMock.mock.callCount(), 5);
});

test('MongoDB recovery cannot begin without degraded evidence and the native Runner marker', t => {
  const directory = mkdtempSync(join(tmpdir(), 'mantis-mongo-quorum-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const prior = join(directory, 'prior.json');
  writeFileSync(prior, JSON.stringify({ fixture, target }));
  const script = fileURLToPath(new URL('./execution-quorum.mjs', import.meta.url));
  const args = [script, '--execute', '--phase', 'recovered', '--url', config.origin, '--prior', prior,
    '--prior', prior, '--failure', join(directory, 'failure.json'), '--probe-key', probe.key];
  const marker = ['--proof-output', 'mongodb-capacity-runner-proof'];
  for (const extra of [marker, ['--degraded', join(directory, 'degraded.json')]]) {
    const result = spawnSync(process.execPath, [...args, ...extra], { encoding: 'utf8', timeout: 5_000 });
    assert.equal(result.status, 2);
    assert.match(result.stderr, /MongoDB settlement requires the native proof marker.*requires a degraded report/);
    assert.equal(result.stdout, '');
  }
});
