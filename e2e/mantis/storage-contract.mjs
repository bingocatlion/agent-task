// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { isIPv4 } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';

const api = '/api/hub/v1';
const expectedCaseCount = 7;
const fixture = randomBytes(6).toString('hex');
const results = [];
let endpoints;
let owner;
let temporary;
let binarySHA256;
let storageIdentity;
let storageTopology;
let scyllaPlacement;
let ciIdentity;
let expectedEngine;
let topology;
let writeCapacity;
let writerTakeover;
let scyllaQuorum;
let startScyllaTenantPeers;
const processes = [];
const hubStartup = [];
const execute = promisify(execFile);

function request(url, path, token, body, method) {
  return fetch(url + api + path, {
    method: method ?? (body === undefined ? 'GET' : 'POST'),
    headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(10_000),
    redirect: 'error',
  });
}

function at(node, token = owner) {
  return atEndpoint(endpoints[node], token);
}

function atEndpoint(endpoint, token = owner) {
  return async (path, body, status = 200, method) => {
    const response = await request(endpoint, path, token, body, method).catch(error => {
      throw new Error(path + ' request failed: ' + (error.cause?.code ?? error.name));
    });
    const result = await response.json();
    assert.equal(response.status, status, path + ' returned ' + (result?.code ?? response.status));
    return result;
  };
}

async function dropCommittedResponse(path, token, input) {
  let committed;
  let upstreamError;
  const relay = createServer(async (req, res) => {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const payload = JSON.parse(Buffer.concat(chunks));
      committed = await at(0, token)(path, payload);
    } catch (error) {
      upstreamError = error;
    } finally {
      res.destroy();
    }
  });
  try {
    await new Promise(resolve => relay.listen(0, '127.0.0.1', resolve));
    await assert.rejects(request('http://127.0.0.1:' + relay.address().port, path, token, input));
    if (upstreamError) throw upstreamError;
  } finally {
    await new Promise((resolve, reject) => relay.close(err => err ? reject(err) : resolve()));
  }
  return committed;
}

async function runCase(name, run) {
  try {
    await run();
    results.push({ name, status: 'passed' });
  } catch (error) {
    results.push({ name, status: 'failed', reason: error.name + ': ' + String(error.message).split('\n')[0] });
    process.exitCode = 1;
  }
}

async function newProject(name) {
  const project = 'contract-' + fixture + '-' + name;
  await at(0)('/projects', { id: project, deps_unblock_on: 'done' });
  const agent = (node, name, scope) => at(node)('/agents', { project, name, scope });
  const [a, b, reader] = await Promise.all([agent(0, 'Worker A', 'write'), agent(1, 'Worker B', 'write'), agent(1, 'Observer', 'read')]);
  const batch = async (request_id, tasks, status) =>
    at(0)('/tasks/create-batch', { project, request_id, tasks }, status);
  const task = async (ref, draft = {}) => (await batch(ref, [{ ref, title: ref, ...draft }])).tasks[0].task;
  return { project, a, b, reader, batch, task };
}

async function startHub(binary, storageArgs, env, timeoutMs = 15_000) {
  const started = performance.now();
  const hubIndex = processes.length + 1;
  const child = spawn(binary, ['serve', ...storageArgs, '-listen', '127.0.0.1:0',
    '-print-address', '-parent-stdin'], { env, stdio: ['pipe', 'pipe', 'pipe'] });
  child.stdin.on('error', () => {});
  const exit = new Promise(resolve => {
    child.once('error', () => resolve({ code: -1, spawnError: true }));
    child.once('close', (code, signal) => resolve({ code, signal }));
  });
  const lines = createInterface({ input: child.stdout });
  const stderr = createInterface({ input: child.stderr });
  let migrationStage = 'unreported';
  stderr.on('line', line => {
    if (line.includes('Hub ScyllaDB catalog audit passed')) migrationStage = 'audit-passed';
    else if (line.includes('Hub ScyllaDB migration audit failed')) migrationStage = 'audit-failed';
  });
  processes.push({ child, exit, lines });
  const address = lines[Symbol.asyncIterator]().next().then(({ value }) =>
    value === undefined ? exit : { value });
  const outcome = await Promise.race([address, exit, delay(timeoutMs, null, { ref: false })]);
  const listening = /^127\.0\.0\.1:\d+$/.test(outcome?.value ?? '');
  let status = 'ready';
  if (outcome === null) status = 'listener-timeout';
  else if (outcome.spawnError) status = 'spawn-failed';
  else if (outcome.value === undefined) status = 'exited-before-listener';
  else if (!listening) status = 'invalid-listener';
  const startup = {
    hub: hubIndex, schema_mode: env.MANTIS_SCYLLADB_SCHEMA_MODE ?? 'auto',
    status, elapsed_ms: Math.round(performance.now() - started), timeout_ms: timeoutMs,
    migration_stage: migrationStage, exit_code: outcome?.code, exit_signal: outcome?.signal,
  };
  hubStartup.push(startup);
  assert.ok(listening, `Hub ${startup.hub} start ${status} after ${startup.elapsed_ms} ms (${migrationStage})`);
  return 'http://' + outcome.value;
}

async function readiness() {
  for (const url of endpoints) {
    const res = await fetch(url + '/healthz', { signal: AbortSignal.timeout(5_000), redirect: 'error' });
    assert.equal(res.status, 200, 'Hub readiness failed');
  }
  const [first, second] = await Promise.all([
    at(0)('/storage/identity'),
    at(1)('/storage/identity'),
  ]);
  assert.deepEqual(first, second, 'the two Hub instances must run the same storage version');
  assert.equal(first.engine, expectedEngine, 'the runtime backend did not match the requested engine');
  assert.ok(first.engine_version && Number.isInteger(first.schema_version) && first.schema_version > 0);
  assert.equal(first.schema_version, first.target_version, 'the backend must have applied its current migrations');
  storageIdentity = first;
}

const scyllaCoordinatorMetrics = {
  operations: 'scylla_storage_proxy_coordinator_cas_total_operations',
  reads: 'scylla_storage_proxy_coordinator_cas_read_latency_count',
  writes: 'scylla_storage_proxy_coordinator_cas_write_latency_count',
};

async function scyllaCoordinatorCounters(hosts) {
  assert.equal(hosts.length, 3, 'ScyllaDB RF3 metrics must include all three fixture members');
  assert.equal(new Set(hosts).size, hosts.length, 'ScyllaDB metric hosts must be distinct');
  assert.ok(hosts.every(isIPv4), 'ScyllaDB metric hosts must be fixture IP addresses');
  return Promise.all(hosts.map(async host => {
    const response = await fetch(`http://${host}:9180/metrics`, { signal: AbortSignal.timeout(5000), redirect: 'error' });
    assert.equal(response.status, 200, 'Read the ScyllaDB coordinator metrics');
    const lines = (await response.text()).split('\n');
    return Object.fromEntries(Object.entries(scyllaCoordinatorMetrics).map(([key, metric]) => {
      const pattern = new RegExp(`^${metric}(?:\\{[^}]*\\})?\\s+(\\S+)$`);
      const values = lines.flatMap(line => {
        const match = pattern.exec(line);
        return match ? [Number(match[1])] : [];
      });
      assert.ok(values.every(value => Number.isSafeInteger(value) && value >= 0), `Invalid ${metric}`);
      return [key, values.length ? values.reduce((total, value) => total + value, 0) : undefined];
    }));
  }));
}

function scyllaCoordinatorDeltas(before, after) {
  const totals = { observed_nodes: before.length };
  for (const key of Object.keys(scyllaCoordinatorMetrics)) {
    // A coordinator may have no histogram sample at the start of a run.
    // Require the series in the cluster and detect loss of a known series.
    assert.ok(after.some(sample => sample[key] !== undefined), `Missing ScyllaDB ${key} counter on all coordinators`);
    const deltas = before.map((start, index) => {
      const end = after[index][key];
      assert.ok(start[key] === undefined || end !== undefined, `ScyllaDB ${key} counter disappeared`);
      return (end ?? 0) - (start[key] ?? 0);
    });
    assert.ok(deltas.every(delta => Number.isSafeInteger(delta) && delta >= 0), `ScyllaDB ${key} counter changed discontinuously`);
    totals[key] = deltas.reduce((total, delta) => total + delta, 0);
  }
  return totals;
}

async function verifyScyllaWriterTakeover() {
  const { project, a } = await newProject('writer-takeover');
  const path = '/tasks/create-batch';
  const pending = { project, request_id: 'takeover-original', tasks: [{ ref: 'original', title: 'Original task' }] };
  const original = await dropCommittedResponse(path, a.token, pending);
  const [source] = processes;
  assert.ok(source.child.kill('SIGKILL'), 'The source Hub must be running before termination');
  assert.equal((await source.exit).signal, 'SIGKILL');
  source.expectedSignal = 'SIGKILL';
  const peer = at(1, a.token);
  const replay = await peer(path, pending);
  assert.deepEqual(replay, original);
  const next = await peer(path, { project, request_id: 'takeover-next', tasks: [{ ref: 'next', title: 'Next task' }] });
  const taskIDs = [original.tasks[0].task.id, next.tasks[0].task.id];
  assert.equal(new Set(taskIDs).size, 2);
  const events = await at(1)(`/projects/${project}/events?after=0`);
  assert.deepEqual(events.items.filter(event => event.kind === 'task_created').map(event => event.task_id), taskIDs);
  writerTakeover = { source_exit: 'SIGKILL', original_response_recovered: true, created_events: taskIDs.length };
}

async function verifyScyllaQuorum(gateDir) {
  const { project, a } = await newProject('replica-outage');
  const path = '/tasks/create-batch';
  const input = key => ({ project, request_id: key, tasks: [{ ref: key, title: key }] });
  const baseline = await at(0, a.token)(path, input('before-outage'));
  const baselineID = baseline.tasks[0].task.id;
  const eventPath = `/projects/${project}/events?after=0`;
  const taskPath = `/projects/${project}/tasks`;
  const advance = async (completed, observed, expected) => {
    await writeFile(join(gateDir, completed), '', { flag: 'wx' });
    // Leave time for the host to stop or restart containers and observe gossip
    // convergence. The HTTP request deadline below is measured separately.
    const deadline = performance.now() + 120_000;
    while (performance.now() < deadline) {
      try {
        const raw = await readFile(join(gateDir, observed), 'utf8');
        // The host publishes its verified member count by atomic rename.
        assert.equal(Number(raw.trim()), expected, 'The observed ScyllaDB member count did not match the fault phase');
        return;
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
      }
      await delay(100);
    }
    throw new Error(`ScyllaDB quorum fault phase ${observed} did not become ready`);
  };

  await advance('baseline-committed', 'two-members', 2);
  const oneReplicaDown = input('one-replica-down');
  const committed = await at(0, a.token)(path, oneReplicaDown);
  const committedID = committed.tasks[0].task.id;
  assert.deepEqual(await at(1, a.token)(path, oneReplicaDown), committed, 'Peer replay changed the committed quorum receipt');

  await advance('quorum-committed', 'one-member', 1);
  const minority = input('minority-attempt');
  const began = performance.now();
  const response = await request(endpoints[1], path, a.token, minority);
  const minorityElapsed = Math.round(performance.now() - began);
  const failure = await response.json();
  assert.equal(response.status, 503, `Minority write returned ${failure.code ?? response.status}`);
  assert.ok(['STORAGE_UNAVAILABLE', 'COMMIT_UNKNOWN'].includes(failure.code), 'Minority write must return a retryable storage failure');

  await advance('minority-rejected', 'three-members', 3);
  assert.deepEqual((await at(0)(taskPath)).map(task => task.id).sort(), [baselineID, committedID].sort(),
    'The minority request appeared before retry');
  assert.deepEqual(await at(0, a.token)(path, oneReplicaDown), committed, 'Recovery changed the committed quorum receipt');
  const recovered = await at(0, a.token)(path, minority);
  const recoveredID = recovered.tasks[0].task.id;
  assert.deepEqual(await at(1, a.token)(path, minority), recovered, 'Peer replay changed the recovered result');
  const conflict = await at(1, a.token)(path, { ...minority, tasks: [{ ...minority.tasks[0], title: 'changed' }] }, 409);
  assert.equal(conflict.code, 'CONFLICT');
  const events = (await at(1)(eventPath)).items.filter(event => event.kind === 'task_created');
  assert.deepEqual(events.map(event => event.task_id), [baselineID, committedID, recoveredID], 'Each request must publish one task event');
  scyllaQuorum = {
    active_members: [3, 2, 1, 3], minority_http_status: response.status, minority_code: failure.code,
    minority_elapsed_ms: minorityElapsed, minority_task_count_before_retry: 0,
    original_receipts_replayed: 2, created_events: events.length,
  };
}

async function measureScyllaHotspot(metricsHosts = process.env.MANTIS_SCYLLADB_METRICS_HOSTS?.split(',').filter(Boolean) ?? []) {
  const singleWriter = process.env.MANTIS_SCYLLADB_HTTP_SINGLE_WRITER === "1";
  const firstWriter = process.env.MANTIS_SCYLLADB_HTTP_FIRST_WRITER;
  const tenantLayout = process.env.MANTIS_SCYLLADB_HTTP_TENANT_LAYOUT || '';
  assert.ok(firstWriter === undefined || (!singleWriter && !tenantLayout && /^[01]$/.test(firstWriter)),
    'Writer start-order diagnostics require two Hubs');
  const writerLeadMs = 20;
  const agents = 20;
  const writes = 4;
  const projectCount = process.env.MANTIS_SCYLLADB_HTTP_PROJECTS ?? '1';
  assert.ok(projectCount === '1' || (projectCount === '2' && !singleWriter && firstWriter === undefined),
    'Project split diagnostics require two Hubs with simultaneous writes');
  let servingHubs = endpoints;
  if (tenantLayout) {
    assert.ok(['shared', 'split'].includes(tenantLayout) && startScyllaTenantPeers && !singleWriter && projectCount === '1',
      'Tenant-head comparison requires the managed fixture with four simultaneous Hubs');
    servingHubs = [...endpoints, ...await startScyllaTenantPeers(tenantLayout)];
  }
  const writerHubs = singleWriter ? [0] : servingHubs.map((_, hub) => hub);
  const onHub = (node, token) => atEndpoint(servingHubs[node], token);
  const projects = Array.from({ length: tenantLayout ? 2 : Number(projectCount) }, (_, index) => ({
    id: 'contract-' + fixture + '-write-capacity' + (index === 0 ? '' : '-' + index),
    firstHub: tenantLayout ? 2 * index : 0,
  }));
  const path = '/tasks/create-batch';
  for (const { id, firstHub } of projects) await onHub(firstHub)('/projects', { id });
  let projectVisibility;
  if (tenantLayout) {
    projectVisibility = await Promise.all(writerHubs.map(async hub => {
      const visible = await onHub(hub)('/projects');
      return projects.map(({ id }) => visible.some(project => project.id === id));
    }));
    const expected = writerHubs.map(hub => projects.map(({ firstHub }) =>
      tenantLayout === 'shared' || Math.floor(hub / 2) === firstHub / 2));
    assert.deepEqual(projectVisibility, expected, 'Tenant project visibility did not match the requested head layout');
  }
  const workers = [];
  for (let index = 0; index < agents; index++) {
    const node = writerHubs[index % writerHubs.length];
    const projectIndex = tenantLayout ? Math.floor(node / 2) : Math.floor(index / endpoints.length) % projects.length;
    const project = projects[projectIndex].id;
    const agent = await onHub(index % servingHubs.length)('/agents', { project, name: 'Capacity ' + index, scope: 'write' });
    workers.push({ project, token: agent.token, node });
  }
  const before = metricsHosts.length ? await scyllaCoordinatorCounters(metricsHosts) : null;
  const phases = ['admission', 'pin', 'plan', 'stage', 'witness', 'head', 'cleanup', 'other'];
  const pinParts = ['pin_initial_read', 'pin_register', 'pin_confirm', 'pin_wait', 'pin_other'];
  const samples = [];
  await Promise.all(workers.map(async ({ project, token, node }, index) => {
    if (firstWriter !== undefined && node !== Number(firstWriter)) await delay(writerLeadMs);
    for (let round = 0; round < writes; round++) {
      const ref = `worker-${index}-${round}`;
      const input = { project, request_id: ref, tasks: [{ ref, title: ref }] };
      const begin = performance.now();
      let id, fault, auth, queue, publication, batchStart, pinAttempts, system, phaseDurations, pinDurations;
      try {
        const response = await request(servingHubs[node], path, token, input);
        {
          const entries = (response.headers.get('Server-Timing') ?? '').split(/,\s*/);
          const duration = name => Number(entries.find(entry => entry.startsWith(name + ';dur='))?.split('=')[1]);
          auth = duration('hub_auth');
          system = duration('hub_system');
          queue = duration('scylla_queue');
          publication = duration('scylla_publication');
          phaseDurations = phases.map(phase => duration('scylla_phase_' + phase));
          pinDurations = pinParts.map(part => duration('scylla_phase_' + part));
          const batch = entries.find(entry => entry.startsWith('scylla_batch_start;'))?.match(/^scylla_batch_start;dur=(\d+(?:\.\d+)?);desc=(\d+)$/);
          batchStart = Number(batch?.[1]);
          pinAttempts = Number(batch?.[2]);
        }
        const body = await response.json();
        id = response.ok ? body.tasks?.[0]?.task?.id : undefined;
        if (!id) fault = body.code ?? `HTTP_${response.status}`;
      } catch (error) {
        fault = error.name;
      }
      samples.push({ index, node, input, id, fault, auth, queue, publication, batchStart, pinAttempts, system, phaseDurations, pinDurations, elapsed: performance.now() - begin });
    }
  }));
  const afterWrites = before ? await scyllaCoordinatorCounters(metricsHosts) : null;
  const counts = samples.reduce((out, sample) => {
    if (sample.fault) out.set(sample.fault, (out.get(sample.fault) ?? 0) + 1);
    return out;
  }, new Map());
  function writeLatency(rows, field = 'elapsed') {
    const durations = rows.filter(({ id }) => id).map(row => row[field]).sort((a, b) => a - b);
    const p95 = durations[Math.ceil(durations.length * 0.95) - 1];
    return { attempted: rows.length, acknowledged: durations.length, p95_ms: p95 === undefined ? null : Number(p95.toFixed(2)) };
  }
  const byHub = writerHubs.map(hub => ({ hub, ...writeLatency(samples.filter(sample => sample.node === hub)) }));
  writeCapacity = {
    agents, hub_processes: servingHubs.length, expected: agents * writes, ...writeLatency(samples),
    by_hub: byHub, gate_ms: 100,
    project_attempts_by_hub: projects.map(({ id }) => writerHubs.map(hub =>
      samples.filter(sample => sample.node === hub && sample.input.project === id).length)),
    ...(tenantLayout ? { diagnostic_tenant_heads: { layout: tenantLayout, project_visibility_by_hub: projectVisibility } } : {}),
    ...(!tenantLayout && projects.length > 1 ? { diagnostic_project_split: true } : {}),
    ...(singleWriter ? { diagnostic_single_writer: true } : {}),
    ...(firstWriter === undefined ? {} : { diagnostic_start_order: { first_hub: Number(firstWriter), lead_ms: writerLeadMs } }),
    faults: Object.fromEntries(counts), committed: 0, replayed: 0, passed: false,
  };
  {
    writeCapacity.request_timing = writerHubs.map(hub => {
      const rows = samples.filter(row => row.node === hub && row.id);
      assert.ok(rows.length && rows.every(({ auth, queue, publication, batchStart, pinAttempts, system, elapsed }) =>
        Number.isSafeInteger(pinAttempts) && pinAttempts >= 1 && [auth, queue, publication, batchStart, system].every(value => Number.isFinite(value) && value >= 0) && auth + queue + publication <= system + 0.002 && system <= elapsed + 0.002),
        'Missing or invalid Hub request timing');
      // Diagnose the same service-side tail used by the capacity gate.
      rows.sort((a, b) => b.system - a.system);
      const tail = rows.slice(0, Math.ceil(rows.length * 0.1));
      const mean = values => Number((values.reduce((sum, value) => sum + value, 0) / values.length).toFixed(2));
      const byBatch = new Map();
      for (const row of rows) {
        const batch = byBatch.get(row.batchStart);
        // A request admitted after publication started has a shorter
        // measured interval. Use the original member for batch phases.
        if (!batch || row.publication > batch.publication) {
          byBatch.set(row.batchStart, { ...row, size: (batch?.size ?? 0) + 1 });
        } else {
          batch.size++;
        }
      }
      const batches = [...byBatch.values()].sort((a, b) => a.batchStart - b.batchStart);
      // A comparison baseline may predate the per-phase timing headers.
      const hasPhaseTiming = batches.some(({ phaseDurations }) => phaseDurations.some(Number.isFinite));
      assert.ok(!hasPhaseTiming || batches.every(({ phaseDurations, publication }) =>
        phaseDurations.every(value => Number.isFinite(value) && value >= 0) &&
        Math.abs(phaseDurations.reduce((sum, value) => sum + value, 0) - publication) <= 0.005),
      'ScyllaDB phase durations do not reconcile with publication time');
      const hasPinTiming = rows.some(({ pinDurations }) => pinDurations.some(Number.isFinite));
      assert.ok(!hasPinTiming || rows.every(({ pinDurations, phaseDurations }) =>
        pinDurations.every(value => Number.isFinite(value) && value >= 0) &&
        Math.abs(pinDurations.reduce((sum, value) => sum + value, 0) - phaseDurations[phases.indexOf('pin')]) <= 0.004),
      'ScyllaDB pin durations do not reconcile with pin time');
      const retried = batches.filter(batch => batch.pinAttempts > 1);
      const phaseMeans = cohort => cohort.length ? Object.fromEntries(phases.map((phase, index) =>
        [phase, mean(cohort.map(batch => batch.phaseDurations[index]))])) : null;
      const pinMeans = cohort => cohort.length ? Object.fromEntries(pinParts.map((part, index) =>
        [part, mean(cohort.map(batch => batch.pinDurations[index]))])) : null;
      const precedingWork = (row, predicate) => {
        const admitted = row.batchStart + byBatch.get(row.batchStart).publication - row.publication;
        return batches
          .filter(batch => batch.batchStart < row.batchStart && predicate(batch))
          .reduce((total, batch) => total + Math.max(0, Math.min(admitted, batch.batchStart + batch.publication) -
            Math.max(admitted - row.queue, batch.batchStart)), 0);
      };
      return { hub, samples: rows.length, tail_samples: tail.length,
        sampled_batches: batches.length,
        batch_sizes: batches.map(batch => batch.size),
        multiple_pin_batches: retried.length,
        ...(hasPhaseTiming ? { batch_mean_phase_ms: phaseMeans(batches),
          retried_batch_mean_phase_ms: phaseMeans(retried) } : {}),
        ...(hasPinTiming ? { batch_mean_pin_ms: pinMeans(batches),
          retried_batch_mean_pin_ms: pinMeans(retried), tail_mean_pin_ms: pinMeans(tail) } : {}),
        tail_mean_preceding_publication_ms: mean(tail.map(row => precedingWork(row, () => true))),
        tail_mean_preceding_multi_pin_publication_ms: mean(tail.map(row => precedingWork(row, batch => batch.pinAttempts > 1))),
        tail_mean_auth_ms: mean(tail.map(row => row.auth)),
        tail_mean_queue_ms: mean(tail.map(row => row.queue)),
        tail_mean_publication_ms: mean(tail.map(row => row.publication)),
        tail_mean_other_ms: mean(tail.map(row => Math.max(0, row.elapsed - row.auth - row.queue - row.publication))) };
    });
    writeCapacity.service_samples = samples.filter(row => row.id).map(({ node, system }) => ({ hub: node, duration_ms: Number(system.toFixed(2)) }));
    writeCapacity.system = {
      ...writeLatency(samples, 'system'),
      by_hub: writerHubs.map(hub => ({ hub, ...writeLatency(samples.filter(row => row.node === hub), 'system') })),
    };
  }
  if (process.env.MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS) {
    writeCapacity.requested_node_resources = {
      shards: Number(process.env.MANTIS_SCYLLADB_FIXTURE_NODE_SHARDS),
      memory_mib: Number(process.env.MANTIS_SCYLLADB_FIXTURE_NODE_MEMORY_MIB),
    };
  }
  if (process.env.MANTIS_SCYLLADB_FIXTURE_MEMBER_CPUS) {
    const members = process.env.MANTIS_SCYLLADB_FIXTURE_MEMBER_CPUS.split(';');
    const hubAndClient = (await readFile('/proc/self/status', 'utf8')).match(/^Cpus_allowed_list:[\t ]+(\S+)$/m)?.[1];
    assert.ok(members.length === 3 && [...members, hubAndClient].every(set => /^[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*$/.test(set)),
      'Missing CPU affinity evidence from the fixture');
    writeCapacity.fixture_cpu_availability = { members, hub_and_client: hubAndClient };
  }
  if (before) writeCapacity.coordinator_cas = scyllaCoordinatorDeltas(before, afterWrites);

  // Capture the published state before any replay can affect an uncommitted request.
  for (const { id: project, firstHub } of projects) {
    const [board, events] = await Promise.all([
      onHub(firstHub + 1)(`/projects/${project}/tasks`), onHub(firstHub)(`/projects/${project}/events?after=0`),
    ]);
    const byTitle = new Map(board.map(task => [task.title, task.id]));
    const eventIDs = events.items.filter(item => item.kind === 'task_created').map(item => item.task_id);
    writeCapacity.committed += board.length;
    assert.equal(byTitle.size, board.length, 'a request published more than one task');
    assert.equal(eventIDs.length, board.length, 'each durable task must have one event');
    assert.deepEqual(new Set(eventIDs), new Set(byTitle.values()), 'task events did not identify the durable tasks');
    for (const { index, node, input, id } of samples.filter(sample => sample.input.project === project)) {
      const committed = byTitle.get(input.request_id);
      if (id) assert.equal(committed, id, 'an acknowledged task was missing on its peer');
      if (!committed) continue;
      const peer = firstHub + 1 - (node - firstHub);
      const response = await onHub(peer, workers[index].token)(path, input);
      assert.equal(response.tasks[0].task.id, committed, 'replay must return the task originally committed');
      writeCapacity.replayed++;
    }
    const after = await onHub(firstHub + 1)(`/projects/${project}/events?after=${events.next_cursor}`);
    assert.deepEqual(after, { items: [], next_cursor: events.next_cursor }, 'receipt replay advanced the project cursor');
  }
  assert.equal(writeCapacity.replayed, writeCapacity.committed, 'every durable task must match its originating request');
  const withinGate = sample => sample.acknowledged === sample.attempted &&
    sample.p95_ms !== null && sample.p95_ms < writeCapacity.gate_ms;
  writeCapacity.passed = projects.length === 1 && !singleWriter && firstWriter === undefined &&
    writeCapacity.attempted === writeCapacity.expected && Boolean(writeCapacity.system) &&
    withinGate(writeCapacity.system) && writeCapacity.system.by_hub.every(withinGate) && writeCapacity.committed === writeCapacity.expected && writeCapacity.replayed === writeCapacity.expected &&
    writeCapacity.coordinator_cas?.observed_nodes === 3;
  if (!writeCapacity.passed) process.exitCode = 1;
}

try {
  if (process.env.GITHUB_ACTIONS === 'true') {
    const { GITHUB_SHA: source_sha, GITHUB_RUN_ID: run_id } = process.env;
    assert.ok(/^[a-f0-9]{40}$/.test(source_sha ?? '') && /^[1-9][0-9]*$/.test(run_id ?? ''),
      'GitHub Actions storage evidence requires the source SHA and run ID');
    ciIdentity = { source_sha, run_id };
  }
  const args = process.argv.slice(2);
  const scyllaThreeHostQuorum = args[0] === '--scylladb-three-hosts-quorum';
  const scyllaThreeHosts = args[0] === '--scylladb-three-hosts' || scyllaThreeHostQuorum;
  let inspectPlacement;
  let initialPlacement;
  if (args[0] === '--endpoints') {
    assert.equal(args.length, 3, 'Supply two independent Hub endpoint URLs');
    endpoints = args.slice(1).map(raw => {
      const url = new URL(raw);
      assert.ok(!url.username && !url.password && !url.search && !url.hash && url.pathname === '/', 'Expected a bare Hub endpoint URL');
      assert.ok(url.protocol === 'https:' || (url.protocol === 'http:' && url.hostname === '127.0.0.1'), 'Use HTTPS or loopback for contract endpoints');
      return url.origin;
    });
    assert.notEqual(endpoints[0], endpoints[1], 'Contract requires two distinct Hub endpoints');
    owner = process.env.MANTIS_CONTRACT_OWNER_TOKEN;
    assert.ok(owner?.length >= 32, 'Set the Owner credential for the isolated contract environment');
    expectedEngine = process.env.MANTIS_CONTRACT_ENGINE;
    topology = process.env.MANTIS_CONTRACT_TOPOLOGY;
    assert.ok(/^[a-z][a-z0-9-]*$/.test(expectedEngine ?? '') && /^[a-z][a-z0-9-]*$/.test(topology ?? ''),
      'Set the expected backend in MANTIS_CONTRACT_ENGINE and the test topology in MANTIS_CONTRACT_TOPOLOGY');
    binarySHA256 = process.env.MANTIS_CONTRACT_BINARY_SHA256;
    assert.ok(binarySHA256 === undefined || /^[a-f0-9]{64}$/.test(binarySHA256), 'Invalid Hub binary SHA-256');
  } else {
    const scyllaTeam = args[0] === '--scylladb-team' || scyllaThreeHosts;
    const onScylla = args[0] === '--scylladb' || scyllaTeam;
    assert.equal(args.length, onScylla ? 2 : 1, 'Supply a Hub binary or two URLs using --endpoints');
    const binary = resolve(args[onScylla ? 1 : 0]);
    expectedEngine = onScylla ? 'scylladb' : 'sqlite';
    topology = 'sqlite-two-process-one-host';
    if (onScylla) {
      topology = scyllaTeam ? 'scylladb-three-rack-tls-rf3-two-process-one-host' : 'scylladb-single-node-two-process-one-host';
      if (scyllaThreeHosts) topology = 'scylladb-three-database-hosts-tls-rf3-two-hub-processes';
    }
    binarySHA256 = createHash('sha256').update(await readFile(binary)).digest('hex');
    owner = randomBytes(32).toString('hex');
    temporary = await mkdtemp(join(tmpdir(), 'mantis-storage-contract-'));
    const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith('MANTIS_')));
    env.MANTIS_OWNER_TOKEN = owner;
    if (onScylla) {
      if (scyllaThreeHosts) {
        assert.equal(Boolean(process.env.MANTIS_SCYLLADB_QUORUM_GATE), scyllaThreeHostQuorum,
          'Use the three-host quorum option with the member-state gate');
        assert.ok(process.env.MANTIS_SCYLLADB_DEV_MODE === '0' &&
          (process.env.MANTIS_SCYLLADB_PORT ?? '9042') === '9042' &&
          /^mantis_test_[a-z0-9_]+$/.test(process.env.MANTIS_SCYLLADB_KEYSPACE ?? '') &&
          process.env.MANTIS_SCYLLADB_TLS_SERVER_NAME && process.env.MANTIS_SCYLLADB_CA_FILE,
        'Set verified TLS on port 9042 and a pre-initialized mantis_test_* keyspace');
        assert.ok(process.env.MANTIS_SCYLLADB_HOST_BINDINGS, 'Supply MANTIS_SCYLLADB_HOST_BINDINGS');
        const bindings = JSON.parse(process.env.MANTIS_SCYLLADB_HOST_BINDINGS);
        const { inspectScyllaHostPlacement } = await import('./scylladb-host-placement.mjs');
        inspectPlacement = () => inspectScyllaHostPlacement(bindings, process.env.MANTIS_SCYLLADB_DATACENTER, fixture);
        initialPlacement = await inspectPlacement();
      } else if (scyllaTeam) {
        assert.ok(process.env.MANTIS_SCYLLADB_DEV_MODE === '0' && process.env.MANTIS_SCYLLADB_DATACENTER === 'mantis_dc' &&
          process.env.MANTIS_SCYLLADB_TLS_SERVER_NAME === 'mantis-scylla-fixture' &&
          process.env.MANTIS_SCYLLADB_CA_FILE === '/fixture/ca.crt' &&
          /^mantis_test_team_\d+$/.test(process.env.MANTIS_SCYLLADB_KEYSPACE), 'Use the managed ScyllaDB TLS team fixture');
      } else {
        assert.ok(process.env.MANTIS_SCYLLADB_HOSTS === '127.0.0.1' && process.env.MANTIS_SCYLLADB_DEV_MODE === '1' &&
          /^mantis_test_service_\d+$/.test(process.env.MANTIS_SCYLLADB_KEYSPACE), 'Use the managed ScyllaDB fixture');
      }
      const configKeys = ['HOSTS', 'PORT', 'DATACENTER', 'DEV_MODE', 'KEYSPACE'];
      if (scyllaTeam) configKeys.push('CA_FILE', 'TLS_SERVER_NAME');
      for (const key of configKeys) {
        const name = 'MANTIS_SCYLLADB_' + key;
        env[name] = process.env[name];
      }
      if (scyllaThreeHosts) {
        env.MANTIS_SCYLLADB_HOSTS = initialPlacement.addresses.join(',');
        env.MANTIS_SCYLLADB_PORT = '9042';
        env.MANTIS_SCYLLADB_SCHEMA_MODE = 'audit';
        for (const name of ['MANTIS_SCYLLADB_USERNAME', 'MANTIS_SCYLLADB_PASSWORD']) {
          if (process.env[name] !== undefined) env[name] = process.env[name];
        }
      }
      env.MANTIS_TENANT_ID = 'contract-' + fixture;
      env.MANTIS_CONTENT_KEY_FILE = join(temporary, 'content-keys.json');
      await writeFile(env.MANTIS_CONTENT_KEY_FILE, JSON.stringify({
        active: 'fixture', keys: { fixture: randomBytes(32).toString('base64') },
      }), { mode: 0o600, flag: 'wx' });
      if (scyllaThreeHosts || (scyllaTeam && process.env.MANTIS_SCYLLADB_HTTP_HOTSPOT === '1')) env.MANTIS_HUB_TASK_CREATE_AUTH_TIMING = '1';
      const storageArgs = ['-driver', 'scylladb'];
      // Only the first managed RF3 Hub builds the CQL catalog on a fresh ring.
      const bootstrapTimeout = scyllaTeam && !scyllaThreeHosts ? 60_000 : 15_000;
      const first = await startHub(binary, storageArgs, env, bootstrapTimeout);
      const second = await startHub(binary, storageArgs, { ...env, MANTIS_SCYLLADB_SCHEMA_MODE: 'audit' });
      endpoints = [first, second];
      if (scyllaTeam && !scyllaThreeHosts) {
        startScyllaTenantPeers = layout => {
          const peerEnv = { ...env, MANTIS_SCYLLADB_SCHEMA_MODE: 'audit' };
          if (layout === 'split') peerEnv.MANTIS_TENANT_ID += '-second';
          return Promise.all([startHub(binary, storageArgs, peerEnv), startHub(binary, storageArgs, peerEnv)]);
        };
      }
      if (scyllaTeam) {
        const { stdout } = await execute(binary, ['db-probe', '-driver', 'scylladb'], { env, timeout: 15_000 });
        storageTopology = JSON.parse(stdout);
        assert.deepEqual(
          [storageTopology.reported_members, storageTopology.reported_racks, storageTopology.replication_factor],
          [3, 3, 3], 'The shared contract requires three racks and an RF3 keyspace');
        assert.ok(storageTopology.tls_verified && storageTopology.schema_agreement && storageTopology.keyspace_replication_verified,
          'The shared contract requires verified TLS and matching keyspace replication');
      }
    } else {
      const storageArgs = ['-db', join(temporary, 'contract.sqlite')];
      endpoints = await Promise.all([startHub(binary, storageArgs, env), startHub(binary, storageArgs, env)]);
    }
  }
  await readiness();

  await runCase('same-task contention and lease-generation fencing', async () => {
    const { project, a, b, task } = await newProject('claim');
    const target = await task('exclusive');
    const attempts = await Promise.all(Array.from({ length: 20 }, async (_, index) => {
      const token = index % 2 ? b.token : a.token;
      const body = { project, task_id: target.id, request_id: 'compete-' + index };
      const response = await request(endpoints[index % 2], '/tasks/claim', token, body);
      return { status: response.status, claim: await response.json(), token, body };
    }));
    const winners = attempts.filter(({ status }) => status === 200);
    assert.equal(winners.length, 1, 'exactly one claim must commit');
    const unexpected = attempts.filter(({ status, claim }) =>
      status !== 200 && (status !== 409 || claim.code !== 'NOT_CLAIMABLE'));
    assert.equal(unexpected.length, 0, 'the losing requests must identify busy work: ' +
      JSON.stringify(unexpected.map(({ status, claim }) => [status, claim.code, claim.message])));
    const winner = winners[0];
    const oldLease = { project, task_id: target.id, claim_token: winner.claim.claim_token,
      lease_generation: winner.claim.lease_generation };
    const worker = at(1, winner.token);
    const prepareRoute = '/tasks/resume/prepare';
    const prepare = { project, task_id: target.id, lease_generation: oldLease.lease_generation, request_id: 'prepare-lost' };
    const original = await dropCommittedResponse(prepareRoute, winner.token, prepare);
    const ticket = await worker(prepareRoute, prepare);
    assert.ok(ticket.recovery_token === original.recovery_token, 'replay changed the committed recovery token');
    assert.equal(ticket.expires_at, original.expires_at, 'replay changed the original expiry');
    const conflict = await worker(prepareRoute, { ...prepare, lease_generation: prepare.lease_generation + 1 }, 409);
    assert.equal(conflict.code, 'CONFLICT');
    const other = await at(0, winner.token)(prepareRoute, { ...prepare, request_id: 'prepare-new' });
    assert.ok(other.recovery_token !== ticket.recovery_token, 'new request did not replace the ticket');
    assert.equal((await worker(prepareRoute, prepare, 409)).code, 'LEASE_LOST');
    const resumed = await at(0, winner.token)('/tasks/resume', { project, task_id: target.id, recovery_token: other.recovery_token });
    assert.equal((await worker(prepareRoute, { ...prepare, request_id: 'prepare-new' }, 409)).code, 'LEASE_LOST');
    const events = await at(1)(`/projects/${project}/events?after=0`);
    assert.equal(events.items.filter(event => event.kind === 'task_recovery_prepared').length, 2,
      'only the two successful ticket issuances should publish events');
    assert.equal(resumed.attempt, winner.claim.attempt);
    assert.equal(resumed.lease_generation, winner.claim.lease_generation + 1);
    const old = await worker('/tasks/heartbeat', oldLease, 409);
    assert.equal(old.code, 'LEASE_LOST');
    const staleReceipt = await worker('/tasks/claim', winner.body, 409);
    assert.equal(staleReceipt.code, 'LEASE_LOST');
  });

  await runCase('authoritative dependency and stable queue order', async () => {
    const { project, a, b, batch } = await newProject('order');
    const { tasks } = await batch('seed', [
      { ref: 'base', title: 'Base', priority: 5 },
      { ref: 'peer', title: 'Peer', priority: 5 },
      { ref: 'blocked', title: 'Blocked', priority: 100, depends_on_refs: ['base'] },
    ]);
    const blocked = await at(1, b.token)('/tasks/claim', { project, task_id: tasks[2].task.id }, 409);
    assert.equal(blocked.code, 'DEPS_UNMET');
    const first = await at(1, a.token)('/tasks/next', { project, request_id: 'first' });
    const second = await at(0, b.token)('/tasks/next', { project, request_id: 'second' });
    assert.equal(first.id, tasks[0].task.id);
    assert.equal(second.id, tasks[1].task.id);
    assert.equal(await at(1, a.token)('/tasks/next', { project, request_id: 'empty' }), null);
    await batch('later-work', [{ ref: 'later', title: 'Later' }]);
    assert.equal(await at(0, a.token)('/tasks/next', { project, request_id: 'empty' }), null, 'empty receipt was not replayed');
  });

  await runCase('commit survives response disconnect, stable key rejects different input', async () => {
    const { project, a, task } = await newProject('receipt');
    const target = await task('replay');
    const input = { project, task_id: target.id, request_id: 'lost-response' };
    const committed = await dropCommittedResponse('/tasks/claim', a.token, input);
    assert.ok(committed?.claim_token, 'the upstream must commit before the relay drops the response');
    const replay = await at(1, a.token)('/tasks/claim', input);
    assert.equal(replay.id, committed.id);
    assert.equal(replay.lease_generation, committed.lease_generation);
    assert.ok(replay.claim_token === committed.claim_token, 'the original lease token was not replayed');
    const conflict = await at(1, a.token)('/tasks/claim', { ...input, task_id: 'different' }, 409);
    assert.equal(conflict.code, 'CONFLICT');
    const page = await at(1)('/projects/' + project + '/events?after=0');
    assert.equal(page.items.filter(item => item.kind === 'task_claimed').length, 1);

    const presence = { machine: 'contract-original', model: 'first-model', request_id: 'original-presence' };
    const published = await dropCommittedResponse('/whoami', a.token, presence);
    assert.equal(published.presence_receipt?.request_id, presence.request_id);
    assert.equal(published.presence_receipt.machine, presence.machine);
    assert.ok(Number.isFinite(Date.parse(published.presence_receipt.reported_at)));
    await at(1, a.token)('/whoami', { machine: 'contract-newer', model: 'newer-model', request_id: 'newer-presence' });
    const recovered = await at(0, a.token)('/whoami', presence);
    assert.deepEqual(recovered.presence_receipt, published.presence_receipt);
    assert.equal((await at(0, a.token)('/whoami', { ...presence, model: 'different' }, 409)).code, 'CONFLICT');
    const current = (await at(1)('/projects/' + project + '/agents')).find(agent => agent.agent_id === a.agent_id);
    assert.equal(current.machine, 'contract-newer');
    assert.equal(current.model, 'newer-model');
    await at(0)('/agents/' + a.agent_id, undefined, 200, 'DELETE');
    const revoked = await at(1, a.token)('/tasks/claim', input, 401);
    assert.equal(revoked.code, 'UNAUTHORIZED');
    assert.equal((await at(1, a.token)('/whoami', presence, 401)).code, 'UNAUTHORIZED');
  });

  await runCase('read-only and cross-project authorization', async () => {
    const one = await newProject('visible');
    const other = await newProject('hidden');
    const target = await one.task('shared');
    const input = { project: one.project, task_id: target.id, request_id: 'denied' };
    assert.equal((await at(1, one.reader.token)('/tasks/claim', input, 403)).code, 'FORBIDDEN');
    assert.equal((await at(1, other.a.token)('/tasks/claim', input, 403)).code, 'FORBIDDEN');
    assert.equal((await at(1, other.reader.token)('/projects/' + one.project + '/events', undefined, 403)).code, 'FORBIDDEN');
    assert.equal((await at(1, one.reader.token)('/projects/' + one.project + '/tasks/' + target.id)).status, 'todo');
    const agentsPath = '/projects/' + one.project + '/agents';
    const agents = await at(1, one.reader.token)(agentsPath);
    assert.deepEqual(new Set(agents.map(agent => agent.agent_id)), new Set([one.a.agent_id, one.b.agent_id, one.reader.agent_id]));
    assert.equal((await at(1, other.reader.token)(agentsPath, undefined, 403)).code, 'FORBIDDEN');
    await at(0, one.a.token)('/tasks/claim', { ...input, request_id: 'presence-claim' });
    const presence = (await at(1, one.reader.token)(agentsPath)).find(agent => agent.agent_id === one.a.agent_id);
    assert.equal(presence.state, 'doing');
    assert.equal(presence.task_id, target.id);

    const credentials = `/agents/${one.a.agent_id}/credentials`;
    const issue = { label: 'Shared role fixture', channel: 'rest', lifetime_seconds: 3600, request_id: 'shared-issue' };
    const issued = await at(0)(credentials, issue);
    const replay = await at(1)(credentials, issue);
    assert.ok(issued.token_id === replay.token_id && issued.token === replay.token, 'Shared issuance did not recover the original receipt');
    const listed = await at(1)(credentials);
    const credentialMetadata = async () => (await at(1)(credentials)).items.find(entry => entry.token_id === issued.token_id);
    const unused = listed.items.find(entry => entry.token_id === issued.token_id);
    assert.equal(unused.state, 'active');
    assert.equal(unused.last_used_at, undefined);
    await at(0, issued.token)('/whoami');
    const observed = await credentialMetadata();
    assert.ok(Number.isFinite(Date.parse(observed.last_used_at)), 'whoami did not record this token activity');
    await at(1, issued.token)('/whoami');
    assert.equal((await credentialMetadata()).last_used_at, observed.last_used_at);
    assert.equal((await at(1, one.reader.token)(credentials, undefined, 403)).code, 'FORBIDDEN');
    await at(1)(`${credentials}/${issued.token_id}`, undefined, 200, 'DELETE');
    assert.equal((await at(0, issued.token)('/whoami', undefined, 401)).code, 'UNAUTHORIZED');
    assert.equal((await credentialMetadata()).last_used_at, observed.last_used_at);
    assert.equal((await at(0, one.a.token)('/whoami')).agent_id, one.a.agent_id);

    const rotate = { lifetime_seconds: 3600, request_id: 'shared-primary-rotation' };
    const primary = await at(0)(`${credentials}/rotate`, rotate);
    const primaryReplay = await at(1)(`${credentials}/rotate`, rotate);
    assert.ok(primary.token_id === primaryReplay.token_id && primary.token === primaryReplay.token,
      'Shared rotation did not recover the original primary credential');
    assert.equal((await at(1, one.a.token)('/whoami', undefined, 401)).code, 'UNAUTHORIZED');
    assert.equal((await at(1, primary.token)('/whoami')).agent_id, one.a.agent_id);
    const renewal = { lifetime_seconds: 7200, request_id: 'shared-primary-renewal' };
    const renewed = await at(0)(`${credentials}/renew`, renewal);
    assert.equal(renewed.token_id, primary.token_id);
    assert.equal(renewed.token, undefined);
    assert.ok(Date.parse(renewed.expires_at) > Date.parse(primary.expires_at));
    assert.deepEqual(await at(1)(`${credentials}/renew`, renewal), renewed);

    const legacyRoot = `/agents/${one.b.agent_id}`;
    const legacyRequest = 'shared-legacy-primary-rotation';
    const legacyRoute = `${legacyRoot}/rotate?request_id=${legacyRequest}`;
    const legacy = await dropCommittedResponse(legacyRoute, owner, {});
    assert.ok(legacy.token, 'Legacy rotation did not issue the replacement');
    const current = await at(1)(`${legacyRoot}/credentials/rotate`, { request_id: legacyRequest });
    assert.ok(legacy.token === current.token, 'The explicit route did not recover the legacy rotation');
    assert.equal(legacy.expires_at, current.expires_at);
    assert.equal(current.generation, 2);
    assert.equal((await at(1, one.b.token)('/whoami', undefined, 401)).code, 'UNAUTHORIZED');
    assert.equal((await at(1, one.reader.token)(legacyRoute, {}, 403)).code, 'FORBIDDEN');
    assert.equal((await at(1)(`${legacyRoot}/credentials/rotate`, { request_id: legacyRequest, grace_seconds: 1 }, 409)).code, 'CONFLICT');

    const projectGrants = `/agents/${one.a.agent_id}/project-grants`;
    const secondaryGrant = `${projectGrants}/${other.project}`;
    const otherEvents = `/projects/${other.project}/events`;
    assert.equal((await at(1, one.reader.token)(projectGrants, undefined, 403)).code, 'FORBIDDEN');
    assert.equal((await at(0)(secondaryGrant, { scope: 'read', expected_version: 0 }, 200, 'PUT')).version, 1);
    const otherCredential = { ...issue, project: other.project, request_id: 'shared-secondary' };
    const otherToken = (await at(1)(credentials, otherCredential)).token;
    await at(1, otherToken)(otherEvents);
    assert.equal((await at(1, primary.token)(otherEvents, undefined, 403)).code, 'FORBIDDEN');

    const branch = 'feature/shared-contract';
    const repo = await at(0)('/repositories', { project: other.project, remote: 'https://fixture.invalid/shared/permissions.git' });
    const ref = { project: other.project, repository_id: repo.id };
    const repoPath = `/projects/${other.project}/repositories/${repo.id}`;
    await at(0)('/repositories/branches/sync', { ...ref, expected_version: 0, default_branch: branch,
      branches: [{ name: branch, commit: 'a'.repeat(40) }] });
    const refAccess = { ...ref, expected_version: 0, mode: 'restricted', grants: { [one.a.agent_id]: [branch] } };
    await at(1)('/repositories/ref-access', refAccess);
    assert.deepEqual((await at(1, otherToken)(`${repoPath}/branches`)).branches.map(item => item.name), [branch]);

    const revoked = await at(0)(secondaryGrant, { expected_version: 1 }, 200, 'DELETE');
    assert.equal(revoked.enabled, false);
    assert.equal(revoked.version, 2);
    assert.deepEqual((await at(1)(projectGrants)).items.find(item => item.project === other.project), revoked);
    assert.equal((await at(1, otherToken)(otherEvents, undefined, 401)).code, 'UNAUTHORIZED');
    assert.equal((await at(1, primary.token)('/whoami')).agent_id, one.a.agent_id);
    assert.equal((await at(1)(secondaryGrant, { scope: 'read', expected_version: 2 }, 200, 'PUT')).version, 3);
    assert.equal((await at(0, otherToken)(otherEvents, undefined, 401)).code, 'UNAUTHORIZED');
    const fresh = await at(0)(credentials, { ...otherCredential, request_id: 'shared-secondary-regrant' });
    await at(1, fresh.token)(otherEvents);
    const hidden = await at(1, fresh.token)(`${repoPath}/branches`);
    assert.deepEqual(hidden.branches, [], 'A new project credential cannot inherit a formerly granted branch');
    assert.equal(hidden.default_branch, '');
    const refPolicy = await at(1)(`${repoPath}/ref-access`);
    assert.equal(refPolicy.version, 2);
    assert.equal(refPolicy.mode, 'restricted');
    assert.deepEqual(refPolicy.grants, {});

    const invitationRoute = '/agents/enrollment';
    const signup = { project: one.project, scope: 'write', request_id: 'shared-direct-invitation' };
    const invite = await dropCommittedResponse(invitationRoute, owner, signup);
    const inviteReplay = await at(1)(invitationRoute, signup);
    assert.ok(invite.code === inviteReplay.code, 'Invitation retry changed the original code');
    assert.equal(invite.expires_at, inviteReplay.expires_at);
    assert.equal((await at(1, one.reader.token)(invitationRoute, signup, 403)).code, 'FORBIDDEN');
    const enroll = { code: invite.code, name: 'Recoverable workstation', request_id: 'shared-direct-enrollment',
      proof: randomBytes(32).toString('hex') };
    const lost = await dropCommittedResponse('/agents/enroll', '', enroll);
    const enrolled = await at(1, '')('/agents/enroll', enroll);
    assert.ok(enrolled.token && enrolled.token === lost.token, 'Enrollment retry changed the original credential');
    assert.equal(enrolled.agent_id, lost.agent_id);
    assert.equal(enrolled.expires_at, lost.expires_at);
    assert.equal((await at(1, '')('/agents/enroll', { ...enroll, proof: randomBytes(32).toString('hex') }, 401)).code, 'UNAUTHORIZED');
    assert.equal((await at(1)(invitationRoute, signup, 409)).code, 'CONFLICT');
    const transferred = await one.task('enrolled-task');
    const work = { project: one.project, task_id: transferred.id };
    const lease = await at(1, enrolled.token)('/tasks/claim', { ...work, request_id: 'enrolled-claim' });
    const handoff = await at(1, enrolled.token)('/tasks/handoff', { ...work, claim_token: lease.claim_token,
      lease_generation: lease.lease_generation, to_status: 'todo', note: 'Continue with the saved workspace.', request_id: 'enrolled-handoff' });
    assert.equal(handoff.task.status, 'todo');
    const accepted = await at(0, current.token)('/tasks/claim', { ...work, request_id: 'peer-enrolled-claim' });
    assert.equal(accepted.id, transferred.id);
    assert.ok(accepted.lease_generation > lease.lease_generation);
    const events = await at(1)(`/projects/${one.project}/events`);
    assert.equal(events.items.filter(event => event.kind === 'agent_enrolled' && event.actor === enrolled.agent_id).length, 1);

    const approvalRoute = '/agents/enrollment/approval';
    const apply = { ...signup, scope: 'read', request_id: 'shared-approval-invitation' };
    const approvalInvite = await dropCommittedResponse(approvalRoute, owner, apply);
    const approvalReplay = await at(1)(approvalRoute, apply);
    assert.ok(approvalInvite.code === approvalReplay.code, 'Approval invitation changed after a lost response');
    assert.equal((await at(1, '')('/agents/enroll', { code: approvalInvite.code, name: 'Bypass' }, 401)).code, 'UNAUTHORIZED');
    const applications = '/agents/registrations';
    const submit = { code: approvalInvite.code, proof: randomBytes(32).toString('hex'), name: 'Approved workstation',
      request_id: 'shared-approval-submission' };
    const applied = await dropCommittedResponse(applications, '', submit);
    assert.deepEqual(await at(1, '')(applications, submit), applied);
    assert.equal((await at(1, '')(applications, { ...submit, name: 'Different workstation' }, 409)).code, 'CONFLICT');
    const getCredential = { ...applied, proof: submit.proof, request_id: 'shared-approval-claim' };
    assert.equal((await at(1, '')(`${applications}/claim`, getCredential, 409)).code, 'CONFLICT');

    const inbox = `/projects/${one.project}/registrations`;
    const approveRoute = `${inbox}/${applied.registration_id}/decision`;
    const approve = { decision: 'approve', request_id: 'shared-approval-decision' };
    assert.equal((await at(1, primary.token)(approveRoute, approve, 403)).code, 'FORBIDDEN');
    const decision = await dropCommittedResponse(approveRoute, owner, approve);
    assert.equal(decision.state, 'approved');
    assert.equal((await at(1, '')(`${applications}/claim`, { ...getCredential, proof: randomBytes(32).toString('hex') }, 401)).code, 'UNAUTHORIZED');
    const activation = await dropCommittedResponse(`${applications}/claim`, '', getCredential);
    const recovered = await at(1, '')(`${applications}/claim`, getCredential);
    assert.ok(activation.token && activation.token === recovered.token, 'Approval claim changed after a lost response');
    assert.equal(recovered.expires_at, activation.expires_at);
    assert.equal(recovered.agent_id, applied.registration_id);
    const identity = await at(0, recovered.token)('/whoami');
    assert.equal(identity.agent_id, applied.registration_id);
    assert.equal(identity.scope, 'read');
    assert.deepEqual(await at(1)(approveRoute, approve), decision);
    assert.equal((await at(1)(approveRoute, { ...approve, decision: 'reject' }, 409)).code, 'CONFLICT');
    const approvalEvents = await at(1)(`/projects/${one.project}/events`);
    for (const kind of ['registration_pending', 'registration_approved', 'registration_claimed']) {
      assert.equal(approvalEvents.items.filter(event => event.kind === kind && event.actor === applied.registration_id).length, 1, kind);
    }
  });

  await runCase('versioned document receipt survives peers and fences stale leases', async () => {
    const { project, a, reader, task } = await newProject('document');
    const body = { project, name: 'repair-notes', media_type: 'text/plain',
      content: Buffer.from('Restart verification notes').toString('base64'), request_id: 'document-1' };
    const [first, duplicate] = await Promise.all([
      at(0, a.token)('/documents', body), at(1, a.token)('/documents', body),
    ]);
    assert.equal(first.version, 1);
    assert.deepEqual(duplicate, first, 'a duplicate request must return the original document version');
    const conflict = await at(1, a.token)('/documents', { ...body, media_type: 'text/markdown' }, 409);
    assert.equal(conflict.code, 'CONFLICT');
    assert.equal((await at(1, reader.token)('/documents', body, 403)).code, 'FORBIDDEN');
    assert.equal((await at(0, a.token)('/documents', { ...body, request_id: 'document-2' })).version, 2);
    assert.deepEqual(await at(1, a.token)('/documents', body), first, 'replay must stay pinned to the original version');

    const target = await task('write-evidence');
    const lease = await at(0, a.token)('/tasks/claim', { project, task_id: target.id, request_id: 'claim-evidence' });
    const evidence = { ...body, task_id: target.id, claim_token: lease.claim_token, request_id: 'task-document' };
    const saved = await at(0, a.token)('/documents', evidence);
    assert.deepEqual(await at(1, a.token)('/documents', evidence), saved);
    const ticket = await at(1, a.token)('/tasks/resume/prepare', { project, task_id: target.id,
      lease_generation: lease.lease_generation });
    await at(0, a.token)('/tasks/resume', { project, task_id: target.id, recovery_token: ticket.recovery_token });
    assert.equal((await at(1, a.token)('/documents', evidence, 409)).code, 'LEASE_LOST');

    const page = await at(1)('/projects/' + project + '/events?after=0');
    assert.equal(page.items.filter(item => item.kind === 'document_saved').length, 3);
    await at(0)('/agents/' + a.agent_id, undefined, 200, 'DELETE');
    assert.equal((await at(1, a.token)('/documents', body, 401)).code, 'UNAUTHORIZED');
  });

  await runCase('memory receipt recovers the original version and respects deletion', async () => {
    const { project, a, reader, task } = await newProject('memory');
    const body = { project, scope: 'project', key: 'bugfix/retry', expected_version: 0,
      body: 'Original repair guidance', request_id: 'memory-1' };
    const [first, duplicate] = await Promise.all([
      at(0, a.token)('/memory', body), at(1, a.token)('/memory', body),
    ]);
    assert.equal(first.version, 1);
    assert.deepEqual(duplicate, first);
    assert.equal((await at(1, a.token)('/memory', { ...body, body: 'Changed guidance' }, 409)).code, 'CONFLICT');
    assert.equal((await at(1, reader.token)('/memory', body, 403)).code, 'FORBIDDEN');
    const rebuild = { project, request_id: 'memory-search-rebuild-1' };
    const indexRoute = '/memory/search/rebuild';
    const rebuilt = await dropCommittedResponse(indexRoute, owner, rebuild);
    assert.equal(rebuilt.project, project);
    assert.equal(rebuilt.indexed, 1);
    assert.equal((await at(1, a.token)(indexRoute, rebuild, 403)).code, 'FORBIDDEN');
    await at(1, a.token)('/memory', { ...body, key: 'bugfix/another', request_id: 'distinct-key' });
    const recoveredIndex = await at(1)(indexRoute, rebuild);
    assert.deepEqual(recoveredIndex, rebuilt, 'a rebuild retry must return the completed original report');
    const nextIndex = await at(1)(indexRoute, { ...rebuild, request_id: 'memory-search-rebuild-2' });
    assert.equal(nextIndex.indexed, 2, 'a fresh rebuild must observe the new memory');
    const rebuildEvents = await at(1)(`/projects/${project}/events`);
    assert.equal(rebuildEvents.items.filter(event => event.kind === 'memory_search_rebuilt').length, 2);
    const newer = { ...body, expected_version: 1, body: 'Updated repair guidance', request_id: 'memory-2' };
    assert.equal((await at(1, a.token)('/memory', newer)).version, 2);
    assert.deepEqual(await at(0, a.token)('/memory', body), first);
    const tombstone = await at(0, a.token)('/memory/delete', { project, scope: body.scope, key: body.key,
      expected_version: 2, request_id: 'memory-delete' });
    assert.equal(tombstone.deleted_through_version, 2);
    const retired = await at(1, a.token)('/memory', body, 404);
    assert.equal(retired.code, 'NOT_FOUND');
    assert.ok(!JSON.stringify(retired).includes(first.body));
    assert.equal((await at(1, a.token)('/memory', { ...newer, expected_version: 2, request_id: 'memory-3' })).version, 3);
    assert.equal((await at(0, a.token)('/memory', body, 404)).code, 'NOT_FOUND');

    const target = await task('save-memory');
    const lease = await at(0, a.token)('/tasks/claim', { project, task_id: target.id, request_id: 'claim-memory' });
    const taskMemory = { ...body, scope: 'task', task_id: target.id, claim_token: lease.claim_token, request_id: 'task-memory' };
    const saved = await at(0, a.token)('/memory', taskMemory);
    assert.deepEqual(await at(1, a.token)('/memory', taskMemory), saved);
    const ticket = await at(1, a.token)('/tasks/resume/prepare', { project, task_id: target.id,
      lease_generation: lease.lease_generation });
    await at(0, a.token)('/tasks/resume', { project, task_id: target.id, recovery_token: ticket.recovery_token });
    assert.equal((await at(1, a.token)('/memory', taskMemory, 409)).code, 'LEASE_LOST');
    const events = await at(1)('/projects/' + project + '/events?after=0');
    assert.equal(events.items.filter(event => event.kind === 'memory_saved').length, 5);
    await at(0)('/agents/' + a.agent_id, undefined, 200, 'DELETE');
    assert.equal((await at(1, a.token)('/memory', newer, 401)).code, 'UNAUTHORIZED');

    const file = { project, machine: 'workspace', logical_path: 'AGENTS.md' };
    const fileSync = { ...file, content: 'Protected workspace history', expected_version: 0, request_id: 'save-pin-fixture' };
    const initialSync = await dropCommittedResponse('/memory/files/sync', owner, fileSync);
    assert.equal(initialSync.head.version, 1);
    const syncReceiptPath = '/memory/files/sync/receipt';
    const syncReceipt = { project, request_id: fileSync.request_id,
      input_sha256: createHash('sha256').update(JSON.stringify(fileSync)).digest('hex') };
    const pinPath = '/memory/files/pin';
    const unpin = { ...file, version: 1, pinned: false, request_id: 'unpin-lost' };
    const committed = await dropCommittedResponse(pinPath, owner, unpin);
    assert.deepEqual(committed, { ...file, version: 1, pinned: false });
    await at(1)(pinPath, { ...unpin, pinned: true, request_id: 'newer-pin' });
    assert.deepEqual(await at(1)(pinPath, unpin), committed);
    assert.equal((await at(1)(pinPath, { ...unpin, pinned: true }, 409)).code, 'CONFLICT');
    assert.equal((await at(0, reader.token)(pinPath, unpin, 403)).code, 'FORBIDDEN');
    const pinEvents = await at(0)(`/projects/${project}/events?after=${events.next_cursor}`);
    assert.deepEqual(pinEvents.items.filter(event => event.kind === 'memory_file_pin_changed').map(event => event.status),
      ['unpinned', 'pinned']);

    const backupPath = '/memory/files';
    const backup = { ...file, content: 'Workspace receipt version', expected_version: 1, request_id: 'backup-lost' };
    const originalBackup = await dropCommittedResponse(backupPath, owner, backup);
    assert.equal(originalBackup.version, 2);
    assert.equal((await at(0)(backupPath, { ...file, content: 'Later workspace backup' })).version, 3);
    const beforeReceipt = await at(0)(`/projects/${project}/events?after=0`);
    assert.deepEqual(await at(1)(syncReceiptPath, syncReceipt), { result: initialSync });
    assert.equal((await at(1)(syncReceiptPath, { ...syncReceipt, input_sha256: '3'.repeat(64) }, 409)).code, 'CONFLICT');
    assert.deepEqual(await at(1)(syncReceiptPath, { ...syncReceipt, request_id: 'never-sent' }), {});
    assert.equal((await at(1, reader.token)(syncReceiptPath, syncReceipt, 403)).code, 'FORBIDDEN');
    assert.deepEqual(await at(0)(`/projects/${project}/events?after=${beforeReceipt.next_cursor}`),
      { items: [], next_cursor: beforeReceipt.next_cursor });
    assert.deepEqual(await at(1)(backupPath, backup), originalBackup);
    assert.equal((await at(1)(backupPath, { ...backup, content: 'Changed workspace content' }, 409)).code, 'CONFLICT');
    assert.equal((await at(0, reader.token)(backupPath, backup, 403)).code, 'FORBIDDEN');

    const candidate = await at(0)('/memory/files/sync', { ...file, content: 'Proposed workspace edit',
      expected_version: 2, request_id: 'review-candidate' });
    assert.equal(candidate.state, 'conflict');
    const resolutionPath = '/memory/files/conflicts/resolve';
    const resolutionReceiptPath = `${resolutionPath}/receipt`;
    const decision = { project, conflict_id: candidate.conflict_id, expected_version: 3,
      request_id: syncReceipt.request_id, resolution: 'merged', content: 'Reviewed workspace edit' };
    const decisionReceipt = { project, request_id: decision.request_id,
      input_sha256: createHash('sha256').update(JSON.stringify(decision)).digest('hex') };
    assert.deepEqual(await at(1)(resolutionReceiptPath, decisionReceipt), {});
    const reviewed = await dropCommittedResponse(resolutionPath, owner, decision);
    assert.deepEqual([reviewed.state, reviewed.head.version, reviewed.conflict_id], ['resolved', 4, candidate.conflict_id]);
    assert.equal((await at(0)(backupPath, { ...file, content: 'Workspace updated after review' })).version, 5);
    const beforeReviewLookup = await at(0)(`/projects/${project}/events?after=0`);
    assert.deepEqual(await at(1)(resolutionReceiptPath, decisionReceipt), { result: reviewed });
    assert.deepEqual(await at(1)(syncReceiptPath, syncReceipt), { result: initialSync });
    assert.equal((await at(1)(resolutionReceiptPath, syncReceipt, 409)).code, 'CONFLICT');
    assert.equal((await at(1, reader.token)(resolutionReceiptPath, decisionReceipt, 403)).code, 'FORBIDDEN');
    assert.equal((await at(0)('/memory/files/head', file)).version, 5);
    assert.deepEqual(await at(0)(`/projects/${project}/events?after=${beforeReviewLookup.next_cursor}`),
      { items: [], next_cursor: beforeReviewLookup.next_cursor });

    const cleanupPath = '/memory/files/retention';
    const cleanup = { project, apply: true, request_id: 'cleanup-lost' };
    const originalCleanup = await dropCommittedResponse(cleanupPath, owner, cleanup);
    assert.deepEqual(originalCleanup, { project, applied: true, file_versions: 0 });
    assert.deepEqual(await at(1)(cleanupPath, { ...cleanup, file_keep_versions: 50, file_max_age_hours: 4320, limit: 100 }), originalCleanup);
    assert.equal((await at(0)(cleanupPath, { ...cleanup, limit: 1 }, 409)).code, 'CONFLICT');
    assert.equal((await at(0, reader.token)(cleanupPath, cleanup, 403)).code, 'FORBIDDEN');
  });

  await runCase('project-scoped cursor and rejected mutations publish no partial effects', async () => {
    const { project, batch, reader } = await newProject('events');
    const other = await newProject('other-events');
    await batch('first', Array.from({ length: 125 }, (_, i) => ({ ref: 'first-' + i, title: 'First ' + i })));
    await other.task('unrelated');
    await batch('second', Array.from({ length: 80 }, (_, i) => ({ ref: 'second-' + i, title: 'Second ' + i })));
    const prefix = '/projects/' + project + '/events?after=';
    const first = await at(1, reader.token)(prefix + 0);
    const second = await at(0, reader.token)(prefix + first.next_cursor);
    const observed = first.items.concat(second.items);
    const board = await at(1)('/projects/' + project + '/tasks');
    const known = new Set(board.map(task => task.id));
    assert.deepEqual([first.items.length, second.items.length], [200, 5]);
    assert.ok(observed.every((item, i) => known.has(item.task_id) && (!i || item.cursor > observed[i - 1].cursor)));
    const rejected = await batch('cyclic', [
      { ref: 'left', title: 'Left', depends_on_refs: ['right'] },
      { ref: 'right', title: 'Right', depends_on_refs: ['left'] },
    ], 409);
    assert.equal(rejected.code, 'DEPENDENCY_CYCLE');
    const after = await at(1, reader.token)(prefix + second.next_cursor);
    assert.deepEqual(after, { items: [], next_cursor: second.next_cursor });
    assert.equal((await at(1)('/projects/' + project + '/tasks')).length, known.size);
  });
  if (scyllaThreeHosts && !scyllaThreeHostQuorum) {
    await measureScyllaHotspot(initialPlacement.addresses);
    assert.deepEqual(await inspectPlacement(), initialPlacement, 'ScyllaDB host placement changed during the capacity run');
    scyllaPlacement = initialPlacement.evidence;
  } else if (process.env.MANTIS_SCYLLADB_HTTP_HOTSPOT === '1') {
    assert.equal(topology, 'scylladb-three-rack-tls-rf3-two-process-one-host');
    await measureScyllaHotspot();
  }
  if (process.env.MANTIS_SCYLLADB_HTTP_WRITER_TAKEOVER === "1") {
    assert.equal(topology, "scylladb-three-rack-tls-rf3-two-process-one-host");
    await verifyScyllaWriterTakeover();
  }
  if (process.env.MANTIS_SCYLLADB_QUORUM_GATE) {
    assert.ok(scyllaThreeHostQuorum || topology === 'scylladb-three-rack-tls-rf3-two-process-one-host');
    assert.ok(!writeCapacity && !writerTakeover, 'Run the quorum fault fixture separately from capacity or Hub termination');
    await verifyScyllaQuorum(process.env.MANTIS_SCYLLADB_QUORUM_GATE);
    if (scyllaThreeHostQuorum) {
      assert.deepEqual(await inspectPlacement(), initialPlacement, 'ScyllaDB members must return to their original hosts after recovery');
      scyllaPlacement = initialPlacement.evidence;
    }
  }
} catch (error) {
  results.push({ name: 'fixture setup', status: 'failed', reason: error.name + ': ' + String(error.message).split('\n')[0] });
  process.exitCode = 1;
} finally {
  for (const { child, exit, lines, expectedSignal } of processes) {
    child.stdin.end();
    lines.close();
    const stopped = await Promise.race([exit, delay(5_000, null, { ref: false })]);
    if (!stopped) {
      child.kill('SIGKILL');
      await exit;
    }
    if (expectedSignal ? stopped?.signal !== expectedSignal : stopped?.code !== 0) {
      results.push({ name: 'fixture shutdown', status: 'failed' });
      process.exitCode = 1;
    }
  }
  if (temporary) await rm(temporary, { recursive: true });
  const passed = results.filter(({ status }) => status === 'passed').length;
  const failed = results.length - passed;
  if (passed !== expectedCaseCount || failed > 0) process.exitCode = 1;
  const report = JSON.stringify({
    schema: 1, fixture, topology, storage: storageIdentity, storage_topology: storageTopology,
    binary_sha256: binarySHA256, ci: ciIdentity, passed, failed, skipped: 0, cases: results,
    hub_startup: hubStartup,
    write_capacity: writeCapacity, writer_takeover: writerTakeover, scylladb_placement: scyllaPlacement, scylladb_quorum: scyllaQuorum,
  }, null, 2);
  console.log(report);
  if (process.env.MANTIS_CONTRACT_REPORT) {
    await writeFile(process.env.MANTIS_CONTRACT_REPORT, report + '\n', { flag: 'wx', mode: 0o600 });
  }
}
