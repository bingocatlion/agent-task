// SPDX-License-Identifier: GPL-3.0-only
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import {
  captureTiming, dispatchFixture, executionOrigin, executionToken, integerOption,
  latencyDistribution, matchesRunFixture, request,
} from './execution-capacity.mjs';

const format = 'mantis-execution-quorum-v1';
const dispatchRoute = '/api/runs/dispatch';
const statuses = { dispatch_create: 201, read_run: 200, dispatch_replay: 201, read_dispatch_key: 200 };
const outageOperations = ['prior_lookup', 'probe_lookup', 'prior_replay', 'probe_dispatch'];
const nonAcknowledgments = ['credential_lookup_unavailable', 'dispatch_association_unavailable'];
const noErrors = value => Array.isArray(value) && value.length === 0;
const digest = value => createHash('sha256').update(value).digest('hex');
const help = `Usage: node e2e/mantis/execution-quorum.mjs --execute --phase PHASE --url ORIGIN \\
  --prior CAPACITY.json [--prior CAPACITY.json] --probe-key KEY \\
  [--failure QUORUM_LOST.json] [--concurrency 20] [--timeout-ms 30000]

Use the same MANTIS_EXECUTION_CAPACITY_TOKEN, dedicated fixture, and probe key
throughout. The orchestrator controls the replicas and records CQL evidence.
degraded      Read every prior run by ID and key, then confirm the probe is absent.
quorum-lost   Require structured API non-acknowledgments for the prior and probe keys.
recovered     Pass baseline and degraded --prior reports and the --failure report.
              Verify prior IDs and probe absence, then submit and replay the probe.
The JSON report is written to stdout. Exit 0 means the API checks passed,
1 means a check failed, and 2 means invalid arguments or input evidence.`;

async function readEvidence(path) {
  try {
    const contents = await readFile(path);
    return { value: JSON.parse(contents), sha256: digest(contents) };
  } catch (error) {
    throw new Error(`Could not load evidence (${error.code ?? error.name})`);
  }
}

function capacityEvidence({ value, sha256 }, config, knownKeys, knownIDs) {
  const batch = value?.fixture?.batch;
  const runs = value?.workload?.runs;
  const concurrency = value?.workload?.concurrency;
  if (value?.format !== 'mantis-execution-capacity-v1' || value.target?.backend !== 'scylladb' ||
      value.target.backend_version !== config.backendVersion || value.fixture?.project_id !== config.project ||
      value.fixture.workflow_id !== config.workflow || value.fixture.runner_id !== config.runner ||
      typeof batch !== 'string' || !/^[a-z0-9_-]{1,64}$/.test(batch) || !noErrors(value.errors) ||
      !Number.isInteger(runs) || runs < 1 || runs > 1000 ||
      !Number.isInteger(concurrency) || concurrency < 1 || concurrency > runs ||
      value.preflight?.attempted !== runs || value.preflight?.verified_absent_with_timing !== runs ||
      value.timing?.service_metric !== 'execution_system') {
    throw new Error('Prior evidence must be a complete ScyllaDB capacity report for the same project, workflow, Runner and backend version');
  }
  const expectedKeys = new Set(Array.from({ length: runs }, (_, index) =>
    `execution-capacity-${batch}-${String(index + 1).padStart(4, '0')}`));
  const receipts = new Map();
  for (const [operation, expectedStatus] of Object.entries(statuses)) {
    const result = value.operations?.[operation];
    if (result?.attempted !== runs || result.verified !== runs || result.service?.samples !== runs ||
        result.client_round_trip?.samples !== runs || !Array.isArray(result.samples) || result.samples.length !== runs) {
      throw new Error(`Prior capacity report has incomplete ${operation} evidence`);
    }
    const remaining = new Set(expectedKeys);
    for (const sample of result.samples) {
      const key = sample?.dispatch_key;
      const id = sample?.run_id;
      if (!remaining.delete(key) || !/^[a-zA-Z0-9_-]{1,128}$/.test(typeof id === 'string' ? id : '') ||
          sample.verified !== true || sample.http_status !== expectedStatus || !noErrors(sample.errors) ||
          !Number.isFinite(sample.service_ms) || sample.service_ms <= 0 ||
          !Number.isFinite(sample.client_round_trip_ms) || sample.client_round_trip_ms < 0) {
        throw new Error(`Prior capacity report has an invalid ${operation} sample`);
      }
      if (operation === 'dispatch_create') {
        if (knownKeys.has(key) || knownIDs.has(id)) throw new Error('Prior evidence contains a duplicate dispatch key or run ID');
        knownKeys.add(key);
        knownIDs.add(id);
        receipts.set(key, { ...dispatchFixture(config, key), id, source: sha256 });
      } else if (receipts.get(key)?.id !== id) {
        throw new Error(`Prior capacity report has inconsistent ${operation} run IDs`);
      }
    }
  }
  return { batch, runs, concurrency, sha256, receipts: Array.from(expectedKeys, key => receipts.get(key)) };
}

function validateFailure(evidence, config, probe, prior) {
  if (evidence?.format !== format || evidence.phase !== 'quorum-lost' || evidence.status !== 'passed' ||
      evidence.target?.backend_version !== config.backendVersion || evidence.fixture?.project_id !== config.project ||
      evidence.fixture.workflow_id !== config.workflow || evidence.fixture.runner_id !== config.runner ||
      evidence.probe?.dispatch_key !== probe.key || evidence.probe.request_body_sha256 !== digest(probe.body) ||
      evidence.selected_prior?.dispatch_key !== prior.key || evidence.selected_prior.run_id !== prior.id ||
      evidence.selected_prior.source_sha256 !== prior.source || !noErrors(evidence.errors) ||
      !Array.isArray(evidence.samples) || evidence.samples.length !== outageOperations.length ||
      !outageOperations.every(operation => evidence.samples.some(sample =>
        sample.operation === operation && sample.verified === true && sample.http_status === 503 &&
        nonAcknowledgments.includes(sample.response_kind) && sample.response_kind === storageErrorKind(sample.api_error) &&
        sample.dispatch_key === (operation.startsWith('prior_') ? prior.key : probe.key)))) {
    throw new Error('Recovery requires the matching quorum-lost report with four structured API non-acknowledgments');
  }
}

function exactError(payload, message, code) {
  return payload && payload.error === message && payload.code === code &&
    Object.keys(payload).length === (code === undefined ? 1 : 2);
}

function storageErrorKind(payload) {
  if (exactError(payload, 'authentication service unavailable', 'credential_lookup_unavailable')) {
    return 'credential_lookup_unavailable';
  }
  if (exactError(payload, 'dispatch association unavailable')) return 'dispatch_association_unavailable';
}

async function check(config, run, operation, route, expected, body) {
  const { sample, payload, timing, challenge, contentType } = await request(config, run, route, body);
  sample.operation = operation;
  if (run.id) sample.expected_run_id = run.id;
  if (sample.http_status === null) return sample;
  captureTiming(sample, timing);
  if (!/^application\/json(?:;|$)/i.test(contentType ?? '')) sample.errors.push('expected_json_response');

  if (expected === 'non_acknowledgment') {
    const kind = storageErrorKind(payload);
    if (sample.http_status === 503 && challenge === null && kind) {
      sample.response_kind = kind;
      sample.api_error = payload;
    } else if (sample.http_status === 401 && challenge === 'Bearer realm="AgentFlow"' &&
        exactError(payload, 'authentication required')) {
      sample.response_kind = 'authentication_required';
      sample.api_error = payload;
      sample.errors.push('credential_rejected_without_storage_error');
    } else {
      sample.errors.push('expected_structured_storage_non_acknowledgment');
    }
  } else if (expected === 'absent') {
    if (sample.http_status !== 404 || !exactError(payload, 'dispatch key not found', 'dispatch_not_found')) {
      sample.errors.push('probe_key_absence_unverified');
    } else {
      sample.response_kind = 'dispatch_not_found';
      sample.api_error = payload;
    }
  } else {
    const identityMatches = matchesRunFixture(payload, config, run);
    if (identityMatches) sample.run_id = payload.id;
    if (sample.http_status !== expected || !identityMatches || (run.id && payload.id !== run.id) ||
        (route === run.lookup && typeof payload.dispatchSettled !== 'boolean')) {
      sample.errors.push('expected_original_run_receipt');
    } else if (route === run.lookup) {
      sample.dispatch_settled = payload.dispatchSettled;
    }
  }
  sample.verified = noErrors(sample.errors);
  return sample;
}

async function verifyPrior(config, receipts) {
  const samples = [];
  for (let index = 0; index < receipts.length; index += config.concurrency) {
    const wave = receipts.slice(index, index + config.concurrency);
    samples.push(...await Promise.all(wave.map(run => check(config, run, 'read_run', `/api/runs/${run.id}`, 200))));
    samples.push(...await Promise.all(wave.map(run => check(config, run, 'read_dispatch_key', run.lookup, 200))));
  }
  return samples;
}

async function verifyPhase(config, receipts, probe, prior) {
  if (config.phase === 'quorum-lost') {
    const samples = await Promise.all([
      check(config, prior, 'prior_lookup', prior.lookup, 'non_acknowledgment'),
      check(config, probe, 'probe_lookup', probe.lookup, 'non_acknowledgment'),
    ]);
    // A readable key here means the assumed fault is absent. Do not dispatch a new run.
    if (samples.every(sample => sample.verified || sample.response_kind === 'authentication_required')) {
      samples.push(...await Promise.all([
        check(config, prior, 'prior_replay', dispatchRoute, 'non_acknowledgment', prior.body),
        check(config, probe, 'probe_dispatch', dispatchRoute, 'non_acknowledgment', probe.body),
      ]));
    }
    return samples;
  }

  const samples = await verifyPrior(config, receipts);
  const absent = await check(config, probe, 'probe_absence', probe.lookup, 'absent');
  samples.push(absent);
  if (config.phase === 'degraded' || samples.some(sample => !sample.verified)) return samples;

  const original = await check(config, prior, 'prior_replay', dispatchRoute, 201, prior.body);
  samples.push(original);
  if (!original.verified) return samples;

  const created = await check(config, probe, 'probe_dispatch', dispatchRoute, 201, probe.body);
  samples.push(created);
  if (!created.verified) return samples;
  if (receipts.some(run => run.id === created.run_id)) {
    created.errors.push('probe_reused_prior_run_id');
    created.verified = false;
    return samples;
  }
  probe.id = created.run_id;
  samples.push(await check(config, probe, 'probe_replay', dispatchRoute, 201, probe.body));
  samples.push(await check(config, probe, 'probe_read_run', `/api/runs/${probe.id}`, 200));
  samples.push(await check(config, probe, 'probe_read_dispatch_key', probe.lookup, 200));
  return samples;
}

async function configuration(options) {
  if (!options.execute || !options.url || !['degraded', 'quorum-lost', 'recovered'].includes(options.phase) ||
      !options.prior?.length || !/^[a-z0-9_-]{1,128}$/.test(options['probe-key'] ?? '') ||
      (options.phase === 'recovered' && (options.prior.length < 2 || !options.failure)) ||
      (options.phase !== 'recovered' && options.failure)) {
    throw new Error('Supply --execute, a phase, an origin, prior capacity evidence and a probe key; recovery also requires --failure');
  }
  const sources = await Promise.all(options.prior.map(readEvidence));
  const fixture = sources[0].value?.fixture;
  const version = sources[0].value?.target?.backend_version;
  if (![fixture?.project_id, fixture?.workflow_id, fixture?.runner_id, version].every(value =>
    typeof value === 'string' && value.length > 0 && value.trim() === value)) {
    throw new Error('Prior evidence is missing fixture coordinates or backend version');
  }
  const config = { phase: options.phase, project: fixture.project_id, workflow: fixture.workflow_id, runner: fixture.runner_id,
    backendVersion: version, origin: executionOrigin(options.url), token: executionToken(),
    concurrency: integerOption(options.concurrency, 'concurrency', 1000),
    timeoutMs: integerOption(options['timeout-ms'], 'timeout-ms', 120_000) };
  const knownKeys = new Set();
  const knownIDs = new Set();
  const workloads = sources.map(source => capacityEvidence(source, config, knownKeys, knownIDs));
  const receipts = workloads.flatMap(workload => workload.receipts);
  const key = options['probe-key'];
  if (knownKeys.has(key)) throw new Error('Probe key must differ from all prior workload keys');
  const probe = dispatchFixture(config, key, `Execution quorum fixture ${key}`);
  let prior = receipts[0];
  let failureDigest;
  if (options.failure) {
    const failure = await readEvidence(options.failure);
    prior = receipts.find(run => run.key === failure.value?.selected_prior?.dispatch_key);
    if (!prior) throw new Error('Quorum-lost report refers to a prior dispatch missing from the supplied workloads');
    validateFailure(failure.value, config, probe, prior);
    failureDigest = failure.sha256;
  }
  return { config, workloads, receipts, probe, prior, failureDigest };
}

async function main() {
  let plan;
  try {
    const { values } = parseArgs({ options: {
      help: { type: 'boolean' }, execute: { type: 'boolean' }, phase: { type: 'string' }, url: { type: 'string' },
      prior: { type: 'string', multiple: true }, 'probe-key': { type: 'string' }, failure: { type: 'string' },
      concurrency: { type: 'string', default: '20' }, 'timeout-ms': { type: 'string', default: '30000' },
    } });
    if (values.help) {
      console.log(help);
      return;
    }
    plan = await configuration(values);
  } catch (error) {
    console.error(`${error.message}\n\n${help}`);
    process.exitCode = 2;
    return;
  }
  const { config, workloads, receipts, probe, prior, failureDigest } = plan;
  const started = new Date().toISOString();
  const samples = await verifyPhase(config, receipts, probe, prior);
  const errors = samples.filter(sample => !sample.verified).map(sample => ({ operation: sample.operation,
    dispatch_key: sample.dispatch_key, http_status: sample.http_status, codes: sample.errors }));
  const summary = Object.fromEntries([...new Set(samples.map(sample => sample.operation))].map(operation => {
    const group = samples.filter(sample => sample.operation === operation);
    return [operation, { attempted: group.length, verified: group.filter(sample => sample.verified).length,
      service: latencyDistribution(group.flatMap(sample => sample.service_ms === null ? [] : [sample.service_ms])),
      client_round_trip: latencyDistribution(group.flatMap(sample =>
        sample.client_round_trip_ms === null ? [] : [sample.client_round_trip_ms])) }];
  }));
  const status = noErrors(errors) ? 'passed' : 'failed';
  console.log(JSON.stringify({ format, phase: config.phase, status, started_at: started,
    target: { origin: config.origin, backend: 'scylladb', backend_version: config.backendVersion },
    fixture: { project_id: config.project, workflow_id: config.workflow, runner_id: config.runner },
    prior_workloads: workloads.map(({ batch, runs, concurrency, sha256 }) => ({ batch, runs, concurrency, sha256 })),
    selected_prior: { dispatch_key: prior.key, run_id: prior.id, source_sha256: prior.source },
    probe: { dispatch_key: probe.key, request_body_sha256: digest(probe.body), run_id: probe.id },
    failure_receipt_sha256: failureDigest, concurrency: config.concurrency, request_timeout_ms: config.timeoutMs,
    summary, samples, errors }, null, 2));
  if (status === 'failed') process.exitCode = 1;
}

await main();
