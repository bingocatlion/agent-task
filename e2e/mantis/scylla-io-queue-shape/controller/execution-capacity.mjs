// SPDX-License-Identifier: GPL-3.0-only
import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { captureWindowsHostBoundary, measuredWindowsHostRound, WindowsBoundaryError } from './windows-host-boundary.mjs';

const operations = ['dispatch_create', 'read_run', 'dispatch_replay', 'read_dispatch_key'];
const writeOperations = ['dispatch_create', 'dispatch_replay'];
const minimumWriteSamples = 20;
const defaultWriteP95LimitMs = 100;
const scyllaWriteP95LimitMs = 150;
const scyllaWriteP99LimitMs = 200;
const maximumRuns = 1000;
const serviceMetric = 'execution_system';
const requestBodyReadMetric = 'execution_request_body_read';
const dispatchTimingHeader = 'X-Mantis-Execution-Dispatch-Timing';
const nativeDispatchMetrics = [
  'execution_authentication',
  'execution_dispatch_prepare',
  'execution_dispatch_writer',
  'execution_dispatch_replay_lookup',
  'execution_dispatch_project',
  'execution_dispatch_workflow',
  'execution_dispatch_sandbox',
  'execution_dispatch_target',
  'execution_dispatch_target_opening',
  'execution_dispatch_target_project_accounts',
  'execution_dispatch_target_closing',
  'execution_dispatch_target_retry',
  'execution_dispatch_target_opening_wait',
  'execution_dispatch_target_opening_cql',
  'execution_dispatch_target_opening_overhead',
  'execution_dispatch_target_closing_wait',
  'execution_dispatch_target_closing_cql',
  'execution_dispatch_target_closing_overhead',
  'execution_dispatch_command',
  'execution_dispatch_command_read',
  'execution_dispatch_command_prepare',
  'execution_dispatch_command_run_index',
  'execution_dispatch_command_run_index_join',
  'execution_dispatch_command_report_index',
  'execution_dispatch_command_report_publish_wait',
  'execution_dispatch_command_bindings',
  'execution_dispatch_command_workflow_reserve',
  'execution_dispatch_command_insert_cas',
  'execution_dispatch_command_workflow_settle',
  'execution_dispatch_command_workflow_target',
  'execution_dispatch_command_workflow_target_join',
  'execution_dispatch_command_workflow_guard',
  'execution_dispatch_command_report_bucket_read',
  'execution_dispatch_command_report_entry_read',
  'execution_dispatch_command_report_cas',
  'execution_dispatch_enqueue',
  'execution_dispatch_enqueue_wait',
  'execution_dispatch_enqueue_batch',
  'execution_dispatch_enqueue_head',
  'execution_dispatch_enqueue_cas',
  'execution_dispatch_enqueue_reconcile',
  'execution_dispatch_enqueue_reconcile_conflict',
  'execution_dispatch_enqueue_reconcile_ambiguous',
  'execution_dispatch_workflow_settle_join',
  'execution_dispatch_attach',
  'execution_dispatch_engine',
  'execution_dispatch_engine_prepare',
  'execution_dispatch_engine_finalize',
  'execution_dispatch_sql_begin',
  'execution_dispatch_sql_gate',
  'execution_dispatch_sql_prepare',
  'execution_dispatch_sql_project',
  'execution_dispatch_sql_persist',
  'execution_dispatch_sql_finish',
  'execution_dispatch_sql_retry',
  'execution_dispatch_sql_batch_wait',
  'execution_dispatch_sql_batch_bucket_lookup',
  'execution_dispatch_sql_batch_admission_lookup',
  'execution_dispatch_sql_batch_receipt_insert',
  'execution_dispatch_sql_batch_persist',
  'execution_dispatch_mongo_admission_wait',
  'execution_dispatch_mongo_admission_bypass',
  'execution_dispatch_mongo_admission_batch',
  'execution_dispatch_mongo_transaction',
  'execution_dispatch_mongo_transaction_body',
  'execution_dispatch_mongo_transaction_commit',
  'execution_dispatch_mongo_retry',
  'execution_dispatch_mongo_commit_result_retry',
  ...['other', 'reservation', 'bucket', 'project', 'runner', 'workflow', 'admission', 'insert', 'commit'].flatMap(operation => [
    `execution_dispatch_mongo_retry_${operation}`,
    `execution_dispatch_mongo_write_conflict_${operation}`,
  ]),
];
const help = `Usage: node e2e/mantis/execution-capacity.mjs --execute --url ORIGIN \\
  --project ID --workflow ID --runner ID --batch UNIQUE_ID \\
  --backend NAME --backend-version VERSION --topology DESCRIPTION \\
  [--runs 100] [--concurrency 8] [--timeout-ms 15000]

Set MANTIS_EXECUTION_CAPACITY_TOKEN to a project writer's bearer token.
Use a dedicated test project, a published side-effect-free workflow accepting a text
marker, and an authorized test Runner. Use a fresh batch ID for each measurement.
The harness submits real runs and leaves them available for inspection.

The report is JSON on stdout. Both ScyllaDB POST operations must have a
service-side p95 below ${scyllaWriteP95LimitMs} ms and p99 below ${scyllaWriteP99LimitMs} ms.
For other backends both POSTs must have service-side p95 below ${defaultWriteP95LimitMs} ms.
All gates require at least ${minimumWriteSamples} fully verified samples per operation.
A smaller run is diagnostic. Exit status 0 means passed, 1 means errors or a
missed latency target, and 2 means insufficient samples or invalid arguments.`;

export function integerOption(value, name, maximum) {
  const number = Number(value);
  if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(number) || number > maximum) {
    throw new Error(`--${name} must be an integer between 1 and ${maximum}`);
  }
  return number;
}

export function executionOrigin(value) {
  const url = URL.parse(value);
  const loopback = ['127.0.0.1', '[::1]', 'localhost'].includes(url?.hostname);
  if (!url || (url.protocol !== 'https:' && !(url.protocol === 'http:' && loopback)) ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error('--url must be an HTTPS origin or a loopback HTTP origin');
  }
  return url.origin;
}

export function executionToken() {
  const token = process.env.MANTIS_EXECUTION_CAPACITY_TOKEN;
  if (!token || /\s/.test(token)) throw new Error('Set MANTIS_EXECUTION_CAPACITY_TOKEN to a bearer token');
  return token;
}

function configuration(options) {
  if (!options.execute) throw new Error('--execute is required to submit runs to the dedicated test fixture');
  for (const name of ['url', 'project', 'workflow', 'runner', 'batch', 'backend', 'backend-version', 'topology']) {
    if (!options[name]?.trim() || options[name].trim() !== options[name]) {
      throw new Error(`--${name} is required and must have no surrounding whitespace`);
    }
  }
  if (!/^[a-z0-9_-]{1,64}$/.test(options.batch)) {
    throw new Error('--batch must contain 1 to 64 lowercase letters, digits, underscores or hyphens');
  }
  const runs = integerOption(options.runs, 'runs', maximumRuns);
  const concurrency = Math.min(runs, integerOption(options.concurrency, 'concurrency', maximumRuns));
  return {
    origin: executionOrigin(options.url),
    token: executionToken(),
    project: options.project,
    workflow: options.workflow,
    runner: options.runner,
    batch: options.batch,
    backend: options.backend,
    backendVersion: options['backend-version'],
    topology: options.topology,
    runs,
    concurrency,
    timeoutMs: integerOption(options['timeout-ms'], 'timeout-ms', 120_000),
  };
}

function timingEntries(header) {
  // Other metrics can contain commas in quoted descriptions.
  return header?.match(/(?:[^",]|"(?:[^"\\]|\\.)*")+/g) ?? [];
}

function durationMetric(entries, name) {
  const matches = entries.filter(entry => entry.split(';', 1)[0].trim() === name);
  if (matches.length === 0) return null;
  const duration = Number(/^[^;]+;\s*dur\s*=\s*(\d+(?:\.\d+)?)\s*$/.exec(matches[0])?.[1]);
  if (matches.length !== 1 || !Number.isFinite(duration)) throw new Error(`invalid_${name}`);
  return duration;
}

export function readExecutionTiming(header) {
  const duration = durationMetric(timingEntries(header), serviceMetric);
  if (duration === null) throw new Error('missing_execution_system');
  if (duration === 0) throw new Error('invalid_execution_system');
  return duration;
}

export function readRequestBodyTiming(header) {
  return durationMetric(timingEntries(header), requestBodyReadMetric);
}

export function readNativeDispatchTiming(header) {
  const entries = timingEntries(header);
  const stages = {};
  const invalid = [];
  for (const name of nativeDispatchMetrics) {
    try {
      const duration = durationMetric(entries, name);
      if (duration !== null) stages[name] = duration;
    } catch {
      invalid.push(name);
    }
  }
  return { stages, invalid };
}

function nearestRank(sampleCount, fraction) {
  return Math.ceil(fraction * sampleCount);
}

export function latencyDistribution(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const percentile = fraction => sorted[nearestRank(sorted.length, fraction) - 1] ?? null;
  return { samples: sorted.length, p50_ms: percentile(0.5), p95_ms: percentile(0.95),
    p99_ms: percentile(0.99), max_ms: percentile(1) };
}

export async function request(config, run, route, body) {
  const sample = { dispatch_key: run.key, http_status: null, verified: false, service_ms: null,
    request_body_read_ms: null, client_round_trip_ms: null, errors: [] };
  const method = body === undefined ? 'GET' : 'POST';
  const headers = { Authorization: `Bearer ${config.token}`, Accept: 'application/json' };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    if (route === '/api/runs/dispatch') headers[dispatchTimingHeader] = '1';
  }
  const url = new URL(route, config.origin);
  const signal = AbortSignal.timeout(config.timeoutMs);
  const started = performance.now();
  let response, responseText;
  try {
    response = await fetch(url, { method, headers, body, redirect: 'manual', cache: 'no-store', signal });
    sample.http_status = response.status;
    responseText = await response.text();
  } catch (error) {
    sample.request_elapsed_ms = performance.now() - started;
    sample.errors.push(error.name === 'TimeoutError' ? 'request_timeout' : 'request_failed');
    return { sample };
  }
  sample.client_round_trip_ms = performance.now() - started;
  let payload;
  try {
    payload = JSON.parse(responseText);
  } catch {
    sample.errors.push('invalid_json');
  }
  return { sample, payload, timing: response.headers.get('server-timing'),
    challenge: response.headers.get('www-authenticate'), contentType: response.headers.get('content-type') };
}

async function freshKey(config, run) {
  const { sample, payload, timing } = await request(config, run, run.lookup);
  if (sample.http_status !== 404 || payload?.code !== 'dispatch_not_found') {
    sample.errors.push(sample.http_status === 200 ? 'dispatch_key_already_used' : 'dispatch_key_absence_unverified');
  } else {
    captureTiming(sample, timing);
  }
  sample.verified = sample.errors.length === 0;
  return sample;
}

export function captureTiming(sample, timing) {
  try {
    sample.service_ms = readExecutionTiming(timing);
  } catch (error) {
    sample.errors.push(error.message);
  }
  try {
    sample.request_body_read_ms = readRequestBodyTiming(timing);
  } catch (error) {
    sample.request_body_read_timing_error = error.message;
  }
}

export function matchesRunFixture(payload, config, run) {
  return typeof payload?.id === 'string' && /^[a-zA-Z0-9_-]{1,128}$/.test(payload.id) &&
    payload.workflowId === config.workflow && payload.input === run.input &&
    payload.executionContext?.projectId === config.project && payload.executionContext?.executionRunnerId === config.runner;
}

export function dispatchFixture(config, key, input = `Execution capacity fixture ${key}`) {
  const project = new URLSearchParams({ projectId: config.project });
  return { key, input, lookup: `/api/runs/by-dispatch-key/${key}?${project}`,
    body: JSON.stringify({ projectId: config.project, workflowId: config.workflow, runnerId: config.runner,
      dispatchKey: key, input }) };
}

async function measure(config, run, operation, route, expectedStatus, runIDs, body) {
  const { sample, payload, timing } = await request(config, run, route, body);
  run.samples[operation] = sample;
  if (sample.http_status === null) return;
  if (writeOperations.includes(operation)) {
    const { stages, invalid } = readNativeDispatchTiming(timing);
    if (Object.keys(stages).length > 0) sample.native_dispatch_stages_ms = stages;
    if (invalid.length > 0) sample.invalid_native_dispatch_stages = invalid;
  }
  if (sample.http_status !== expectedStatus) {
    sample.errors.push('unexpected_http_status');
    if (typeof payload?.code === 'string' && /^[a-z0-9_]{1,64}$/.test(payload.code)) sample.api_error_code = payload.code;
    return;
  }
  captureTiming(sample, timing);
  if (!matchesRunFixture(payload, config, run) ||
      (operation === 'read_dispatch_key' && typeof payload.dispatchSettled !== 'boolean')) {
    sample.errors.push('unexpected_run_identity');
    return;
  }
  const id = payload.id;
  sample.run_id = id;
  if (operation === 'dispatch_create') {
    if (runIDs.has(id)) {
      sample.errors.push('run_id_reused_for_distinct_key');
      return;
    }
    runIDs.add(id);
    run.id = id;
  } else if (id !== run.id) {
    sample.errors.push('original_run_id_mismatch');
    return;
  }
  sample.verified = true;
}

function summarize(samples) {
  const verified = samples.filter(sample => sample.verified);
  const stages = nativeDispatchMetrics.flatMap(name => {
    const values = verified.map(sample => sample.native_dispatch_stages_ms?.[name]).filter(Number.isFinite);
    return values.length > 0 ? [[name, latencyDistribution(values)]] : [];
  });
  return {
    attempted: samples.length,
    verified: verified.length,
    service: latencyDistribution(verified.flatMap(sample => sample.service_ms === null ? [] : [sample.service_ms])),
    request_body_read: latencyDistribution(verified.flatMap(sample =>
      sample.request_body_read_ms === null ? [] : [sample.request_body_read_ms])),
    client_round_trip: latencyDistribution(verified.map(sample => sample.client_round_trip_ms)),
    ...(stages.length > 0 ? { native_dispatch_stages: Object.fromEntries(stages) } : {}),
    samples,
  };
}

export function evaluateWriteGate(backend, measurements, sampleCount, complete) {
  const p99Limit = backend === 'scylladb' ? scyllaWriteP99LimitMs : null;
  const p95Limit = p99Limit === null ? defaultWriteP95LimitMs : scyllaWriteP95LimitMs;
  const usable = complete && sampleCount >= minimumWriteSamples;
  const gates = Object.fromEntries(writeOperations.map(operation => {
    const { p95_ms: p95, p99_ms: p99 } = measurements[operation].service;
    const withinLimits = Number.isFinite(p95) && p95 < p95Limit &&
      (p99Limit === null || Number.isFinite(p99) && p99 < p99Limit);
    return [operation, { service_p95_ms: p95,
      ...(p99Limit === null ? {} : { service_p99_ms: p99 }),
      passed: usable ? withinLimits : null }];
  }));
  const passed = usable && Object.values(gates).every(operation => operation.passed);
  return { service_p95_strictly_below_ms: p95Limit,
    ...(p99Limit === null ? {} : { service_p99_strictly_below_ms: p99Limit }),
    minimum_samples_per_operation: minimumWriteSamples,
    status: usable ? (passed ? 'passed' : 'failed') : 'inconclusive',
    reason: usable ? null : complete ? 'insufficient_samples' : 'incomplete_evidence', operations: gates };
}

function summarizeWriteTail(samples, expectedSamples, gatePassed, p95Limit, p99Limit) {
  // Stable service ordering keeps ties in workload order without using client timing.
  const ranked = samples.filter(sample => sample.verified && Number.isFinite(sample.service_ms))
    .sort((a, b) => a.service_ms - b.service_ms);
  const percentile = (fraction, limit) => {
    const rank = nearestRank(ranked.length, fraction);
    const sample = ranked[rank - 1];
    return {
      rank: rank || null,
      sample: sample ? {
        dispatch_key: sample.dispatch_key,
        service_ms: sample.service_ms,
        native_dispatch_stages_ms: sample.native_dispatch_stages_ms ?? null,
        client_round_trip_ms: sample.client_round_trip_ms,
      } : null,
      ...(limit === undefined ? {} : {
        samples_at_or_above_limit: ranked.filter(sample => sample.service_ms >= limit).length,
      }),
    };
  };
  return {
    sample_status: ranked.length === expectedSamples ? 'complete' : 'partial',
    expected_samples: expectedSamples,
    verified_service_samples: ranked.length,
    gate_passed: gatePassed,
    p95: percentile(0.95, p95Limit),
    p99: percentile(0.99, p99Limit),
  };
}

const ioQueueCounters = new Map([
  ['delay_sec', 'dispatch_queue_delay_seconds'],
  ['exec_sec', 'completion_execution_seconds'],
  ['operations', 'dispatched_operations'],
  ['read_ops', 'dispatched_read_operations'],
  ['write_ops', 'dispatched_write_operations'],
]);
const ioQueueClasses = new Set([
  'background_reclaim', 'commitlog', 'compaction', 'main', 'memtable', 'schema_commitlog', 'sl:default', 'streaming',
]);
const ioQueueGuestMounts = new Map([
  ['', 'unspecified'], ['/', 'guest_root'], ['/var/lib/scylla', 'scylla_volume'],
]);

function projectScyllaIoQueue(lines) {
  const rows = [];
  let excludedRows = 0;
  for (const line of lines) {
    const metric = /^scylla_io_queue_total_(delay_sec|exec_sec|operations|read_ops|write_ops)(?=[{\s]|$)/.exec(line);
    if (!metric) continue;
    if (rows.length + excludedRows === 4096) return { status: 'series_limit_exceeded' };

    const sample = /^\{([^}]*)\}[ \t]+(\S{1,40})[ \t]*$/.exec(line.slice(metric[0].length));
    const labels = sample?.[1].split(',').map(label => /^(class|iogroup|mountpoint|shard)="([^"\\]*)"$/.exec(label.trim()));
    if (labels?.length !== 4 || labels.some(label => !label)) {
      excludedRows++;
      continue;
    }
    const identity = new Map(labels.map(([, name, value]) => [name, value]));
    const ioClass = identity.get('class');
    const mount = ioQueueGuestMounts.get(identity.get('mountpoint'));
    const shard = identity.get('shard');
    const group = identity.get('iogroup');
    const numericID = /^(0|[1-9]\d{0,4})$/;
    if (!ioQueueClasses.has(ioClass) || !mount || !numericID.test(shard) || !numericID.test(group) ||
        Number(shard) > 65535 || Number(group) > 65535) {
      excludedRows++;
      continue;
    }
    const value = /^\d+(?:\.\d+)?(?:[eE][+-]?\d{1,3})?$/.test(sample[2]) &&
      Number.isFinite(Number(sample[2])) ? sample[2] : null;
    rows.push({ counter: ioQueueCounters.get(metric[1]), io_class: ioClass, guest_mount: mount,
      shard_id: Number(shard), io_group_id: Number(group), value });
  }
  return { status: 'collected', rows, excluded_rows: excludedRows };
}

export async function collectScyllaCoordinatorMetrics(includeIoQueue = false) {
  const timing = /^scylla_storage_proxy_coordinator_(?:cas_)?(?:read|write)_latency_(?:bucket|count|sum)(?:[{ ]|$)/;
  const pressureCounter = /^scylla_(?:commitlog_flush|commitlog_flush_limit_exceeded|reactor_stalls_count|reactor_cpu_steal_time_ms|reactor_cpu_used_time_ms|reactor_awake_time_ms_total|reactor_sleep_time_ms_total)(?:[{ ]|$)/;
  const members = ['scylla1', 'scylla2', 'scylla3'];
  const selectors = new URLSearchParams({ __aggregate__: 'false', __help__: 'false' });
  try {
    return await Promise.all(members.map(async name => {
      const response = await fetch(`http://${name}:9180/metrics?${selectors}`, {
        redirect: 'error',
        signal: AbortSignal.timeout(3000),
      });
      if (!response.ok) throw new Error('Scylla coordinator diagnostics unavailable');
      const lines = (await response.text()).split(/\r?\n/);
      const metrics = lines.filter(line => timing.test(line) || pressureCounter.test(line));
      if (metrics.length === 0 || metrics.length > 10000) throw new Error('Unexpected Scylla coordinator metrics');
      return { name, collected_at: new Date().toISOString(), metrics,
        ...(includeIoQueue ? { io_queue_counters: projectScyllaIoQueue(lines) } : {}) };
    }));
  } catch {
    return null;
  }
}

async function collectLinuxGuestPressure() {
  const dimensions = ['cpu', 'io', 'memory'];
  const entries = await Promise.all(dimensions.map(async dimension => {
    try {
      const text = await readFile(`/proc/pressure/${dimension}`, 'utf8');
      const samples = Object.fromEntries(text.trim().split(/\r?\n/).flatMap(line => {
        const match = /^(some|full)\s.*\stotal=(\d+)$/.exec(line);
        if (!match) return [];
        const total = Number(match[2]);
        return Number.isSafeInteger(total) ? [[match[1], total]] : [];
      }));
      return [dimension, Object.keys(samples).length > 0 ? samples : null];
    } catch {
      return [dimension, null];
    }
  }));
  return { recorded_at_utc: new Date().toISOString(), stall_totals_microseconds: Object.fromEntries(entries) };
}

export async function runCapacity(config, { captureHostBoundary = captureWindowsHostBoundary } = {}) {
  const dispatchRoute = '/api/runs/dispatch';
  const runs = Array.from({ length: config.runs }, (_, index) => {
    const key = `execution-capacity-${config.batch}-${String(index + 1).padStart(4, '0')}`;
    return { ...dispatchFixture(config, key), samples: {} };
  });
  const waves = [];
  for (let index = 0; index < runs.length; index += config.concurrency) {
    waves.push(runs.slice(index, index + config.concurrency));
  }
  const captureCoordinator = config.backend === 'scylladb' && config.runs === 100 &&
    config.topology === 'windows-docker-rf3-tls-majority' &&
    process.env.MANTIS_CAPACITY_COLLECT_SCYLLA_COORDINATOR === '1';
  const hostRound = measuredWindowsHostRound(config, process.env.MANTIS_CAPACITY_WINDOWS_HOST_BOUNDARIES,
    process.env.MANTIS_RF3_REPLICA);
  const captureIoQueue = Boolean(hostRound) && process.env.MANTIS_CAPACITY_COLLECT_SCYLLA_IO_QUEUE === '1';
  const [coordinatorBefore, pressureBefore] = captureCoordinator
    ? await Promise.all([collectScyllaCoordinatorMetrics(captureIoQueue), collectLinuxGuestPressure()])
    : [null, null];
  const hostBefore = hostRound ? await captureHostBoundary(hostRound, 'before') : null;
  const startedAt = new Date().toISOString();
  const preflight = [];
  for (const wave of waves) {
    const samples = await Promise.all(wave.map(run => freshKey(config, run)));
    preflight.push(...samples);
    if (samples.some(sample => !sample.verified)) break;
  }
  if (preflight.length === runs.length && preflight.every(sample => sample.verified)) {
    const runIDs = new Set();
    for (const wave of waves) {
      await Promise.all(wave.map(run => measure(config, run, 'dispatch_create', dispatchRoute, 201, runIDs, run.body)));
      const created = wave.filter(run => run.id);
      await Promise.all(created.map(run => measure(config, run, 'read_run', `/api/runs/${run.id}`, 200, runIDs)));
      await Promise.all(created.map(run => measure(config, run, 'dispatch_replay', dispatchRoute, 201, runIDs, run.body)));
      await Promise.all(created.map(run => measure(config, run, 'read_dispatch_key', run.lookup, 200, runIDs)));
      if (wave.some(run => Object.values(run.samples).some(sample => sample.errors.length > 0))) break;
    }
  }
  const finishedAt = new Date().toISOString();
  const [coordinatorAfter, pressureAfter, hostAfter] = await Promise.all([
    captureCoordinator ? collectScyllaCoordinatorMetrics(captureIoQueue) : null,
    captureCoordinator ? collectLinuxGuestPressure() : null,
    hostRound ? captureHostBoundary(hostRound, 'after') : null,
  ]);
  const measurements = Object.fromEntries(operations.map(operation => [operation,
    summarize(runs.flatMap(run => run.samples[operation] ? [run.samples[operation]] : []))]));
  const errors = [['preflight', preflight], ...operations.map(operation => [operation, measurements[operation].samples])]
    .flatMap(([operation, samples]) => samples.filter(sample => sample.errors.length > 0).map(sample => ({
      operation, dispatch_key: sample.dispatch_key, http_status: sample.http_status, api_error_code: sample.api_error_code,
      codes: sample.errors,
    })));
  const complete = errors.length === 0 && operations.every(operation =>
    measurements[operation].service.samples === runs.length);
  const writeGate = evaluateWriteGate(config.backend, measurements, runs.length, complete);
  for (const operation of writeOperations) {
    const measurement = measurements[operation];
    measurement.tail_diagnostics = summarizeWriteTail(measurement.samples, runs.length,
      writeGate.operations[operation].passed, writeGate.service_p95_strictly_below_ms, writeGate.service_p99_strictly_below_ms);
  }
  return {
    format: 'mantis-execution-capacity-v1',
    started_at: startedAt,
    target: { origin: config.origin, backend: config.backend, backend_version: config.backendVersion,
      topology: config.topology, metadata_source: 'operator' },
    fixture: { project_id: config.project, workflow_id: config.workflow, runner_id: config.runner, batch: config.batch },
    workload: { runs: runs.length, concurrency: config.concurrency, request_timeout_ms: config.timeoutMs },
    timing: { service_metric: serviceMetric, request_body_read_metric: requestBodyReadMetric,
      client_round_trip: 'request_start_to_response_body_complete', percentile_method: 'nearest_rank' },
    ...(captureCoordinator ? { database_coordinator_window: {
      scope: 'windows_scylladb_rf3_http_measurement_and_preflight',
      measured_from_utc: startedAt,
      measured_to_utc: finishedAt,
      before: coordinatorBefore,
      after: coordinatorAfter,
      linux_guest_pressure: { before: pressureBefore, after: pressureAfter },
    } } : {}),
    ...(hostRound ? { formal_release_evidence: false, windows_host_counter_window: {
      scope: 'diagnostic_only',
      formal_release_evidence: false,
      round: hostRound.label,
      measured_from_utc: startedAt,
      measured_to_utc: finishedAt,
      before: hostBefore,
      after: hostAfter,
    } } : {}),
    preflight: { attempted: preflight.length, verified_absent_with_timing: preflight.filter(sample => sample.verified).length },
    operations: measurements,
    write_gate: writeGate,
    errors,
  };
}

async function main() {
  let config;
  try {
    const { values } = parseArgs({ options: {
      help: { type: 'boolean' }, execute: { type: 'boolean' }, url: { type: 'string' },
      project: { type: 'string' }, workflow: { type: 'string' }, runner: { type: 'string' }, batch: { type: 'string' },
      backend: { type: 'string' }, 'backend-version': { type: 'string' }, topology: { type: 'string' },
      runs: { type: 'string', default: '100' }, concurrency: { type: 'string', default: '8' },
      'timeout-ms': { type: 'string', default: '15000' },
    } });
    if (values.help) {
      console.log(help);
      return;
    }
    config = configuration(values);
  } catch (error) {
    console.error(`${error.message}\n\n${help}`);
    process.exitCode = 2;
    return;
  }
  let report;
  try {
    report = await runCapacity(config);
  } catch (error) {
    if (!(error instanceof WindowsBoundaryError)) throw error;
    console.error(error.code);
    process.exitCode = 2;
    return;
  }
  console.log(JSON.stringify(report, null, 2));
  if (report.errors.length > 0 || report.write_gate.status === 'failed') process.exitCode = 1;
  else if (report.write_gate.status === 'inconclusive') process.exitCode = 2;
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) await main();
