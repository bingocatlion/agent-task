// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createHash, randomBytes } from 'node:crypto';
import { execFileSync, spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { arch, cpus, hostname, platform, release, tmpdir, totalmem } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { chromium } from 'playwright';
import { startCapacityPeer } from './capacity-ssh-peer.mjs';
import { startDockerCapacityPeer } from './capacity-docker-peer.mjs';
import { samplePostgresWaits } from './capacity-postgres-waits.mjs';

const args = process.argv.slice(2);
const scyllaBoard = args[0] === '--scylla-board';
const mongoCapacity = args[0] === '--mongodb';
const [binary, web, reportPath] = scyllaBoard || mongoCapacity ? args.slice(1) : args;
assert.ok(binary && web && reportPath, 'Usage: hub-capacity.mjs [--scylla-board | --mongodb] HUB_BINARY WEB_DIST REPORT.json');
const dsn = process.env.MANTIS_CAPACITY_POSTGRES_DSN;
const sampleWaits = process.env.MANTIS_CAPACITY_SAMPLE_POSTGRES_WAITS === '1';
if (sampleWaits) assert.ok(dsn, 'PostgreSQL wait sampling requires the PostgreSQL capacity fixture');
const sampleHeartbeat = process.env.MANTIS_CAPACITY_POSTGRES_HEARTBEAT_TIMING === '1';
if (sampleHeartbeat) assert.ok(dsn, 'PostgreSQL heartbeat sampling requires the PostgreSQL capacity fixture');
const sampleClaim = process.env.MANTIS_CAPACITY_POSTGRES_CLAIM_TIMING === '1';
if (sampleClaim) assert.ok(dsn, 'PostgreSQL claim sampling requires the PostgreSQL capacity fixture');
const samplePool = process.env.MANTIS_CAPACITY_POSTGRES_POOL_TIMING === '1';
if (samplePool) assert.ok(dsn, 'PostgreSQL pool sampling requires the PostgreSQL capacity fixture');
const schemaMode = process.env.MANTIS_POSTGRES_SCHEMA_MODE || 'auto';
const sshPeer = process.env.MANTIS_CAPACITY_SSH_PEER;
const firstSSHPeer = process.env.MANTIS_CAPACITY_FIRST_SSH_PEER;
const dockerPeer = process.env.MANTIS_CAPACITY_DOCKER_PEER;
const databaseDelaySetting = process.env.MANTIS_CAPACITY_DOCKER_DB_DELAY_MS ?? '0';
const peerDatabaseDelay = Number(databaseDelaySetting);
assert.ok(databaseDelaySetting === '0' || (dockerPeer && /^[1-9]\d{0,2}$/.test(databaseDelaySetting) &&
  peerDatabaseDelay <= 100), 'Use an integer PostgreSQL Docker diagnostic delay from 1 to 100 ms');
const directDSN = process.env.MANTIS_CAPACITY_PEER_DSN;
const poolMax = dsn && new URL(dsn).searchParams.get('pool_max_conns');
assert.ok(!sshPeer || !dockerPeer, 'Select one distinct peer fixture');
if (firstSSHPeer) {
  assert.ok(sshPeer && firstSSHPeer !== sshPeer && directDSN && !dockerPeer,
    'Three-host PostgreSQL capacity requires two distinct SSH Hubs and direct database TLS');
}
if (sshPeer || dockerPeer) assert.ok(dsn && schemaMode === 'audit', 'Networked capacity requires the PostgreSQL runtime-role fixture');
if (dsn && directDSN) {
  assert.equal(new URL(directDSN).searchParams.get('pool_max_conns'), poolMax,
    'Both Hub processes must use the same configured PostgreSQL pool limit');
}
if (dsn) {
  const target = new URL(dsn);
  assert.equal(target.hostname, '127.0.0.1');
  assert.equal(target.pathname, '/mantis_test_capacity');
}
const engine = mongoCapacity ? 'mongodb' : dsn ? 'postgres' : 'sqlite';
const project = 'capacity';
const owner = mongoCapacity ? process.env.MANTIS_CAPACITY_MONGO_OWNER : randomBytes(32).toString('hex');
let mongoFixture;
if (mongoCapacity) {
  assert.ok(!dsn && !sshPeer && owner?.length >= 32, 'MongoDB capacity requires the isolated loopback fixture');
  const {endpoints, probe, fault, journal, contract, admin, addresses} = JSON.parse(process.env.MANTIS_CAPACITY_MONGO_FIXTURE ?? 'null') ?? {};
  assert.equal(endpoints?.length, 2);
  assert.notEqual(endpoints[0], endpoints[1]);
  for (const endpoint of endpoints) {
    const url = new URL(endpoint);
    assert.equal(url.origin, endpoint);
    assert.equal(url.hostname, '127.0.0.1');
    assert.equal(url.protocol, 'http:');
    assert.ok(url.port);
  }
  assert.deepEqual([probe?.engine, probe?.replica_set, probe?.reported_data_members, probe?.reported_arbiters,
    probe?.tls_verified, probe?.snapshot_read], ['mongodb', 'mantis-native', 3, 0, true, true]);
  assert.ok([0, 1, 2].includes(fault?.stopped_primary) && [0, 1, 2].includes(fault?.replacement_primary));
  assert.notEqual(fault.stopped_primary, fault.replacement_primary);
  assert.equal(fault.termination, 'SIGKILL');
  assert.ok(admin && addresses?.length === 3);
  mongoFixture = {endpoints, probe, fault, journal, contract, admin, addresses};
}
const directory = await mkdtemp(join(tmpdir(), 'mantis-capacity-'));
const children = [];
const activeAgents = 20;
const iterations = 64;
const taskCount = 10_000;
const archivedTasks = 8000;
const boardSamples = 5;
const ceilings = { writeP95: 100, boardP95: 500 };
const writeTimingContract = 'hub-processing-v1';
const digest = input => createHash('sha256').update(input).digest('hex');
let firstPeerHub, peerHub;

async function start(instance) {
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
  const args = ['serve', '-driver', engine, '-listen', '127.0.0.1:0', '-print-address', '-web-dir', resolve(web)];
  if (!dsn) args.push('-db', join(directory, 'capacity.sqlite'));
  const child = spawn(resolve(binary), args, { env: { ...env, MANTIS_OWNER_TOKEN: owner, MANTIS_POSTGRES_DSN: dsn ?? '',
    MANTIS_POSTGRES_SCHEMA_MODE: schemaMode, MANTIS_HUB_LEASE_WRITE_TIMING: "1",
    MANTIS_HUB_POSTGRES_HEARTBEAT_TIMING: sampleHeartbeat ? '1' : '0',
    MANTIS_HUB_POSTGRES_CLAIM_TIMING: sampleClaim ? '1' : '0',
    MANTIS_HUB_POSTGRES_POOL_TIMING: samplePool ? '1' : '0',
    MANTIS_TENANT_ID: 'capacity-fixture', MANTIS_INSTANCE_ID: instance }, stdio: ['ignore', 'pipe', 'pipe'] });
  children.push(child);
  const out = createInterface({ input: child.stdout });
  let diagnostic = '';
  child.stderr.on('data', data => { diagnostic = (diagnostic + data).slice(-1024); });
  const [address] = await Promise.race([once(out, 'line', { signal: AbortSignal.timeout(15000) }), once(child, 'exit')]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/, diagnostic);
  return 'http://' + address;
}

async function call(root, path, input, token = owner, timeout = 15000, inspect) {
  const method = input === undefined ? 'GET' : 'POST';
  let r;
  try {
    r = await fetch(root + '/api/hub/v1' + path, {
      method,
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: input === undefined ? undefined : JSON.stringify(input),
      signal: AbortSignal.timeout(timeout),
    });
  } catch (error) {
    throw new Error(`${method} ${path} failed with ${error.name}`, { cause: error });
  }
  assert.equal(r.status, 200, path + ' returned HTTP ' + r.status);
  inspect?.(r);
  return r.json();
}

async function seed(root, credential = owner) {
  await call(root, '/projects', { id: project }, credential);
  // The large ScyllaDB setup writes are outside the measured browser samples.
  const seedTimeout = scyllaBoard || mongoCapacity ? 45000 : 15000;
  for (let start = 0; start < archivedTasks; start += 1000) {
    const entries = Array.from({ length: 1000 }, (_, index) => ({
      key: '1.' + (start + index + 1), title: 'Capacity archived task ' + (start + index + 1),
      fingerprint: digest('archived-' + (start + index)), done: true,
    }));
    await call(root, '/openspec/import', { project, change: 'archive-' + start, entries }, credential, seedTimeout);
  }
  const active = [];
  for (let start = 0; start < taskCount - archivedTasks; start += 500) {
    const tasks = Array.from({ length: 500 }, (_, index) => ({
      ref: 'item-' + index, title: 'Capacity ready task ' + (start + index + 1),
    }));
    const page = await call(root, '/tasks/create-batch', { project, request_id: 'capacity-' + start, tasks }, credential, seedTimeout);
    active.push(...page.tasks.map(item => item.task.id));
  }
  return active;
}

function mean(values) {
  return values.length ? Number((values.reduce((sum, value) => sum + value, 0) / values.length).toFixed(2)) : null;
}

function latency(values, precision = 10) {
  const sorted = [...values].sort((a, b) => a - b);
  const pct = n => Math.round(sorted[Math.ceil(n * sorted.length) - 1] * precision) / precision;
  return { p50_ms: pct(0.5), p95_ms: pct(0.95), max_ms: pct(1) };
}

function readHubTiming(headers) {
  const metrics = {
    system: 'hub_system',
    auth: 'hub_auth',
    bodyRead: 'hub_request_body_read',
    encode: 'hub_response_encode',
  };
  const result = Object.fromEntries(Object.entries(metrics).map(([key, metric]) => {
    const matches = headers.filter(header => header.startsWith(metric + ';'));
    assert.equal(matches.length, 1, 'Expected one measurement for ' + metric);
    const parsed = /^\w+;dur=(\d+\.\d{3})$/.exec(matches[0]);
    assert.ok(parsed && Number.isFinite(Number(parsed[1])), 'Invalid measurement for ' + metric);
    return [key, Number(parsed[1])];
  }));
  assert.ok(result.system > 0 && result.auth + result.encode <= result.system + 0.002,
    'Authentication and JSON encoding must fit inside Hub processing time');
  return result;
}

function readHeartbeatTiming(headers, duration) {
  const phases = ['auth', 'lease', 'rules', 'lease_lock', 'rules_lock'];
  const timing = Object.fromEntries(phases.map(phase => {
    const name = `pg_heartbeat_${phase};dur=`;
    const field = headers.find(header => header.startsWith(name));
    return [`${phase}_ms`, phase === 'rules_lock' && !field ? null : Number(field?.slice(name.length))];
  }));
  const conflicts = headers.find(header => header.startsWith('pg_heartbeat_rule_serialization;'))
    ?.match(/^pg_heartbeat_rule_serialization;desc=(\d+)$/);
  timing.rule_serialization_conflicts = Number(conflicts?.[1]);
  assert.ok(Object.entries(timing).every(([phase, value]) => (phase === 'rules_lock_ms' && value === null) ||
    (Number.isFinite(value) && value >= 0)) && Number.isSafeInteger(timing.rule_serialization_conflicts) &&
    timing.auth_ms + timing.lease_ms + timing.rules_ms <= duration + 0.003 &&
    timing.lease_lock_ms <= timing.lease_ms + 0.002 && (timing.rules_lock_ms === null || timing.rules_lock_ms <= timing.rules_ms + 0.002),
  `Missing or invalid PostgreSQL heartbeat timing ${JSON.stringify({ duration, timing })}`);
  return timing;
}

function readClaimTiming(headers, duration) {
  const phases = ['auth', 'transaction', 'detail', 'mutation', 'receipt_commit', 'project_lock'];
  const timing = Object.fromEntries(phases.map(phase => {
    const prefix = `pg_claim_${phase};dur=`;
    const header = headers.find(value => value.startsWith(prefix));
    return [`${phase}_ms`, Number(header?.slice(prefix.length))];
  }));
  assert.ok(Object.values(timing).every(value => Number.isFinite(value) && value >= 0) &&
    timing.auth_ms + timing.transaction_ms + timing.detail_ms <= duration + 0.003 &&
    timing.mutation_ms + timing.receipt_commit_ms <= timing.transaction_ms + 0.002 &&
    timing.project_lock_ms <= timing.mutation_ms + 0.002,
  `Missing or invalid PostgreSQL claim timing ${JSON.stringify({ duration, timing })}`);
  return timing;
}

async function measureWrites(roots, tasks) {
  const ids = await Promise.all(Array.from({ length: activeAgents }, (_, agent) =>
    call(roots[agent % roots.length], '/agents', { project, name: 'Capacity Agent ' + agent, scope: 'write' })));
  const measurements = [];
  const receipts = [];
  const retryPhases = ['admission', 'mutation', 'commit'];
  const started = performance.now();
  await Promise.all(ids.map(async (agent, index) => {
    const instance = index % roots.length;
    const root = roots[instance];
    async function write(command, path, body) {
      const begin = performance.now();
      try {
        let hub, backoff, retries, retryPhaseSamples, batchTiming, heartbeatTiming, claimTiming, poolTiming;
        const result = await call(root, path, body, agent.token, undefined, response => {
          const timings = response.headers.get('Server-Timing')?.split(/,\s*/) ?? [];
          hub = readHubTiming(timings);
          if (sampleHeartbeat && command === 'heartbeat') heartbeatTiming = readHeartbeatTiming(timings, hub.system);
          if (sampleClaim && command === 'claim') claimTiming = readClaimTiming(timings, hub.system);
          if (samplePool) {
            const header = timings.find(value => value.startsWith('pg_pool_acquire;'));
            const entry = header?.match(/^pg_pool_acquire;dur=(\d+(?:\.\d+)?);desc=([1-9]\d*)$/);
            assert.ok(entry, 'Missing PostgreSQL pool acquisition timing');
            poolTiming = { duration_ms: Number(entry[1]), acquisitions: Number(entry[2]) };
          }
          if (mongoFixture) {
            const entry = timings.find(value => value.startsWith('mongo_backoff;'))?.match(/^mongo_backoff;dur=(\d+(?:\.\d+)?);desc=(\d+)$/);
            backoff = Number(entry?.[1]);
            retries = Number(entry?.[2]);
            const samples = retryPhases.map(phase => {
              const header = timings.find(value => value.startsWith('mongo_backoff_' + phase + ';'));
              const match = header?.match(/;dur=(\d+(?:\.\d+)?);desc=(\d+)$/);
              return header === undefined ? null : { duration: Number(match?.[1]), retries: Number(match?.[2]) };
            });
            if (samples.some(Boolean)) {
              assert.ok(samples.every(sample => sample && Number.isFinite(sample.duration) && sample.duration >= 0 &&
                Number.isSafeInteger(sample.retries) && sample.retries >= 0), 'Invalid MongoDB retry phase timing');
              assert.equal(samples.reduce((sum, sample) => sum + sample.retries, 0), retries, 'MongoDB phase retry counts must match total');
              assert.ok(Math.abs(samples.reduce((sum, sample) => sum + sample.duration, 0) - backoff) <= 0.003,
                'MongoDB phase backoff durations must match total');
              retryPhaseSamples = samples;
            }
            const gatherHeader = timings.find(value => value.startsWith('mongo_batch_gather;'));
            const queueHeader = timings.find(value => value.startsWith('mongo_batch_queue;'));
            if (gatherHeader !== undefined || queueHeader !== undefined) {
              const gather = gatherHeader?.match(/^mongo_batch_gather;dur=(\d+(?:\.\d+)?);desc=(\d+)$/);
              const queue = queueHeader?.match(/^mongo_batch_queue;dur=(\d+(?:\.\d+)?)$/);
              const width = Number(gather?.[2]);
              assert.ok(gather && queue && Number.isSafeInteger(width) && width > 0 &&
                Number(gather[1]) + Number(queue[1]) + backoff <= hub.system + 0.003, 'Invalid MongoDB project batch timing');
              batchTiming = { gather: Number(gather[1]), queue: Number(queue[1]), width };
            }
          }
        });
        if (heartbeatTiming) {
          heartbeatTiming.rules_error = result.rules_error?.code ?? '';
          assert.ok(heartbeatTiming.rules_lock_ms !== null || heartbeatTiming.rules_error,
            'Successful rule reads must include the database-clock interval');
        }
        const postgresRulesDigest = dsn && command === 'heartbeat'
          ? (!result.rules_error && result.rules_target === 'codex' && /^[a-f0-9]{64}$/.test(result.rules_digest) ? result.rules_digest : null)
          : undefined;
        const elapsed = performance.now() - begin;
        assert.ok(hub.system + hub.bodyRead <= elapsed + 0.001,
          'Hub processing and body reads must fit inside the same request round trip');
        assert.ok(!mongoFixture || (Number.isFinite(backoff) && backoff >= 0 && backoff <= hub.system + 0.001 &&
          Number.isSafeInteger(retries) && retries >= 0), 'Missing or invalid MongoDB backoff sample');
        measurements.push({ instance, command, elapsed, ...hub, backoff, retries, retryPhaseSamples, batchTiming, heartbeatTiming, claimTiming, poolTiming, postgresRulesDigest, ok: true });
        return result;
      } catch (error) {
        measurements.push({ instance, command, elapsed: performance.now() - begin, ok: false, error: error.message.split('\n')[0] });
        return undefined;
      }
    }
    for (let round = 0; round < iterations / 4; round++) {
      const ref = { project, task_id: tasks[round * activeAgents + index] };
      const lease = await write('claim', '/tasks/claim', { ...ref, request_id: 'capacity-claim-' + round });
      if (!lease) continue;
      const params = { ...ref, claim_token: lease.claim_token, lease_generation: lease.lease_generation };
      await write('heartbeat', '/tasks/heartbeat', params);
      await write('snapshot', '/tasks/snapshot', { ...params, snapshot: { next_step: 'Check fixture evidence', branch: 'dev' } });
      const handoff = { ...params, to_status: 'review', note: 'Fixture submitted', request_id: 'capacity-handoff-' + round };
      const receipt = await write('handoff', '/tasks/handoff', handoff);
      if (receipt) receipts.push({ instance, handoff, receipt, token: agent.token });
    }
  }));
  const elapsed_ms = Math.round(performance.now() - started);
  function summarize(rows, field = "elapsed") {
    const passed = rows.filter(item => item.ok);
    return { attempted: rows.length, passed: passed.length, ...latency(passed.map(item => item[field]), field === 'system' ? 1000 : 10) };
  }
  const summarizeCommands = (rows, field) => Object.fromEntries(['claim', 'heartbeat', 'snapshot', 'handoff']
    .map(command => [command, summarize(rows.filter(item => item.command === command), field)]));
  function summarizeWrites(field) {
    return { ...summarize(measurements, field), commands: summarizeCommands(measurements, field),
      by_instance: roots.map((_, instance) => {
        const rows = measurements.filter(item => item.instance === instance);
        return { ...summarize(rows, field), commands: summarizeCommands(rows, field) };
      }),
    };
  }
  const mongoBackoff = mongoFixture && Object.fromEntries(['claim', 'heartbeat', 'snapshot', 'handoff'].map(command => {
    const rows = measurements.filter(row => row.ok && row.command === command).sort((a, b) => b.system - a.system);
    const tail = rows.slice(0, Math.ceil(rows.length / 10));
    const hasPhases = rows.some(row => row.retryPhaseSamples);
    assert.ok(!hasPhases || rows.every(row => row.retryPhaseSamples), 'Missing MongoDB retry phases in part of the workload');
    const phases = hasPhases ? Object.fromEntries(retryPhases.map((phase, index) => [phase, {
      retries: rows.reduce((total, row) => total + row.retryPhaseSamples[index].retries, 0),
      tail_mean_backoff_ms: mean(tail.map(row => row.retryPhaseSamples[index].duration)),
    }])) : null;
    return [command, { samples: rows.length, tail_samples: tail.length,
      writes_with_backoff: rows.filter(row => row.retries > 0).length,
      tail_mean_system_ms: mean(tail.map(row => row.system)),
      tail_mean_backoff_ms: mean(tail.map(row => row.backoff)),
      tail_mean_retries: mean(tail.map(row => row.retries)), ...(phases ? { phases } : {}) }];
  }));
  const mongoProjectBatch = mongoFixture && measurements.some(row => row.batchTiming) &&
    roots.map((_, instance) => Object.fromEntries(['claim', 'heartbeat', 'snapshot', 'handoff'].map(command => {
      const rows = measurements.filter(row => row.instance === instance && row.command === command && row.batchTiming)
        .sort((a, b) => b.system - a.system);
      const tail = rows.slice(0, Math.ceil(rows.length / 10));
      return [command, { samples: rows.length, max_admitted_width: Math.max(0, ...rows.map(row => row.batchTiming.width)),
        tail_samples: tail.length, tail_mean_system_ms: mean(tail.map(row => row.system)),
        tail_mean_gather_ms: mean(tail.map(row => row.batchTiming.gather)),
        tail_mean_queue_ms: mean(tail.map(row => row.batchTiming.queue)),
        tail_mean_backoff_ms: mean(tail.map(row => row.backoff)) }];
    })));
  const writes = { ...summarizeWrites('elapsed'), system: summarizeWrites('system'),
    service_samples: measurements.filter(row => row.ok).map(({ instance, command, system, elapsed, auth, bodyRead, encode, heartbeatTiming, claimTiming, poolTiming, postgresRulesDigest }) =>
      ({ instance, command, duration_ms: system, round_trip_ms: elapsed, auth_ms: auth, request_body_read_ms: bodyRead,
        response_encode_ms: encode, postgres_rules_digest: postgresRulesDigest,
        postgres_heartbeat: heartbeatTiming, postgres_claim: claimTiming, postgres_pool_acquire: poolTiming })),
    ...(mongoBackoff ? { mongo_backoff: mongoBackoff } : {}),
    ...(mongoProjectBatch ? { mongo_project_batch: mongoProjectBatch } : {}),
    expected: activeAgents * iterations, elapsed_ms, failures: measurements.filter(item => !item.ok) };
  return { writes, receipts };
}

async function verifyHandoffReceipts(roots, receipts) {
  const counts = roots.map(() => 0);
  for (const { instance, handoff, receipt, token } of receipts) {
    const replayed = await call(roots[1 - instance], '/tasks/handoff', handoff, token);
    assert.deepEqual(replayed, receipt, 'Peer must return the original durable handoff receipt');
    counts[instance]++;
  }
  return { verified: receipts.length, by_origin_instance: counts };
}

// Check the committed history independently of the write responses and timing.
async function verifyWriteEffects(root, taskIDs, head) {
  const expected = [['task_claimed', 'doing'], ['snapshot_saved', 'doing'], ['task_handoff', 'review']];
  const counts = Object.fromEntries(expected.map(([kind]) => [kind, 0]));
  const history = new Map(taskIDs.map(id => [id, []]));
  let cursor = 0;
  while (cursor < head) {
    const page = await call(root, `/projects/${project}/events?after=${cursor}`);
    assert.ok(page.next_cursor > cursor, 'The write evidence page must advance toward the snapshot cursor');
    for (const event of page.items) {
      if (event.cursor > head) break;
      const taskEvents = history.get(event.task_id);
      if (taskEvents && Object.hasOwn(counts, event.kind)) {
        taskEvents.push(event);
        counts[event.kind]++;
      }
    }
    cursor = page.next_cursor;
  }
  for (const [id, events] of history) {
    assert.deepEqual(events.map(({ kind, status }) => [kind, status]), expected,
      `Task ${id} must commit one claim, checkpoint and handoff in that order`);
    assert.ok(events[0].actor && events.every(event => event.actor === events[0].actor),
      `Task ${id} must keep the same Agent across the measured writes`);
  }
  return { verified_tasks: history.size, project_events: counts };
}

async function measureBoard(root, token, verifyHistory = false) {
  const spki = process.env.MANTIS_CAPACITY_TLS_SPKI;
  const tlsBoard = scyllaBoard || (dockerPeer && new URL(root).protocol === 'https:');
  if (tlsBoard) assert.match(spki ?? '', /^[A-Za-z0-9+/]{43}=$/, 'Expected the dedicated fixture certificate hash');
  const browser = await chromium.launch({ headless: true,
    ...(tlsBoard ? { args: [`--ignore-certificate-errors-spki-list=${spki}`] } : {}) });
  const samples = [];
  const requests = [];
  try {
    for (let sample = 0; sample < boardSamples; sample++) {
      const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
      try {
        const failures = [];
        let fullTaskReads = 0;
        let fullTaskReadsAtCatchup;
        const isCatchup = response => {
          const uri = new URL(response.url());
          return response.ok() && uri.pathname === `/api/hub/v1/projects/${project}/events` &&
            Number(uri.searchParams.get('after')) > 0;
        };
        page.on('request', request => {
          if (new URL(request.url()).pathname === `/api/hub/v1/projects/${project}/tasks`) fullTaskReads++;
        });
        page.on('response', response => {
          if (response.status() >= 400) failures.push(`${response.status()} ${new URL(response.url()).pathname}`);
          if (fullTaskReadsAtCatchup === undefined && isCatchup(response)) fullTaskReadsAtCatchup = fullTaskReads;
        });
        page.on('requestfailed', request => {
          failures.push(`${request.failure()?.errorText} ${new URL(request.url()).pathname}`);
        });
        await page.goto(root);
        await page.getByLabel('访问 Token').fill(token);
        const connect = page.getByRole('button', { name: '连接', exact: true });
        await connect.evaluate(button => button.addEventListener('click', () => performance.mark('capacity-login'), { once: true }));
        await connect.click();
        try {
          await page.waitForFunction(() => {
            const article = document.querySelector('section[aria-label="待办"] article');
            if (!article) return false;
            const { top, height } = article.getBoundingClientRect();
            return top < innerHeight && height > 0;
          }, undefined, { timeout: 20000 });
        } catch (error) {
          const alerts = await page.getByRole('alert').allTextContents();
          throw new Error(`Board sample ${sample + 1} did not render. Alerts: ${JSON.stringify(alerts)}. Requests: ${JSON.stringify(failures)}.`, { cause: error });
        }
        samples.push(await page.evaluate(async () => {
          await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
          return Math.round(performance.now() - performance.getEntriesByName('capacity-login')[0].startTime);
        }));
        requests.push(await page.evaluate(() => {
          const login = performance.getEntriesByName('capacity-login')[0].startTime;
          return performance.getEntriesByType('resource')
            .filter(entry => entry.name.includes('/api/hub/v1/') && entry.startTime >= login && entry.responseEnd > 0)
            .map(entry => ({
              api: new URL(entry.name).pathname,
              elapsed_ms: Math.round(entry.duration),
              first_byte_ms: Math.round(entry.responseStart - entry.startTime),
              download_ms: Math.round(entry.responseEnd - entry.responseStart),
              encoded_bytes: entry.encodedBodySize,
              decoded_bytes: entry.decodedBodySize,
            }));
        }));
        if (sample === boardSamples - 1) {
          if (verifyHistory) {
            if (fullTaskReadsAtCatchup === undefined) await page.waitForResponse(isCatchup);
            assert.equal(fullTaskReadsAtCatchup, 0, 'replaying historical events must reuse the initial task snapshot');
          }
          await page.getByRole('combobox', { name: '计划筛选' }).waitFor({ state: 'visible' });
          const done = page.getByRole('region', { name: '已完成', exact: true });
          const cards = await done.getByRole('article').count();
          const before = await done.getByRole('article').first().getAttribute('aria-label');
          assert.ok(before, 'the first archived card must be identifiable');
          const original = done.getByRole('article', { name: before, exact: true });
          await done.getByRole('button', { name: '已完成下一页', exact: true }).click();
          await original.waitFor({ state: 'hidden' });
          const after = await done.getByRole('article').first().getAttribute('aria-label');
          assert.notEqual(after, before);
          await done.getByRole('button', { name: '已完成上一页', exact: true }).click();
          await original.waitFor({ state: 'visible' });
          assert.equal(await done.getByRole('article').first().getAttribute('aria-label'), before);
          const search = page.getByRole('textbox', { name: '搜索任务' });
          const [refresh] = await Promise.all([
            page.waitForResponse(response => response.ok() &&
              new URL(response.url()).pathname === `/api/hub/v1/projects/${project}/tasks`),
            search.fill('Capacity archived task 8000'),
          ]);
          await done.getByRole('article', { name: /Capacity archived task 8000/ }).waitFor({ state: 'visible' });
          assert.equal(await refresh.headerValue('content-encoding'), 'gzip', 'board refresh must negotiate gzip');
          assert.equal((await refresh.json()).length, taskCount, 'compressed board refresh must return every task');
          const timing = await page.waitForFunction(url => {
            const entry = performance.getEntriesByName(url).at(-1);
            if (entry?.decodedBodySize > 0) {
              return { encoded_bytes: entry.encodedBodySize, decoded_bytes: entry.decodedBodySize };
            }
            return false;
          }, refresh.url());
          const taskRefresh = await timing.jsonValue();
          await timing.dispose();
          assert.ok(taskRefresh.encoded_bytes > 0 && taskRefresh.encoded_bytes < taskRefresh.decoded_bytes,
            'compressed board refresh must transfer less than the decoded response');
          return { samples, ...latency(samples), first_render_done_cards: cards, paging_verified: true, full_search_verified: true,
            first_render_requests: requests, full_task_reads_by_second_history_page: fullTaskReadsAtCatchup, task_refresh: taskRefresh };
        }
      } finally {
        await page.close();
      }
    }
  } finally {
    await browser.close();
  }
}

async function verifyScyllaBoard() {
  const endpoint = new URL(process.env.MANTIS_CAPACITY_SCYLLA_ENDPOINT);
  assert.equal(endpoint.href, endpoint.origin + '/');
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.protocol, 'https:');
  const root = endpoint.origin;
  const credential = process.env.MANTIS_CAPACITY_SCYLLA_OWNER;
  assert.ok(credential?.length >= 32, 'Supply the isolated fixture Owner credential');
  const topology = JSON.parse(await readFile(process.env.MANTIS_CAPACITY_SCYLLA_TOPOLOGY, 'utf8'));
  assert.ok(topology.tls_verified && topology.schema_agreement && topology.keyspace_replication_verified);
  assert.deepEqual([topology.reported_members, topology.reported_racks, topology.replication_factor], [3, 3, 3]);
  const identity = await call(root, '/storage/identity', undefined, credential);
  assert.equal(identity.engine, 'scylladb');
  assert.equal(identity.engine_version, topology.engine_version);
  assert.equal(identity.schema_version, identity.target_version);
  await seed(root, credential);
  const snapshot = await call(root, `/projects/${project}/snapshot`, undefined, credential);
  assert.equal(snapshot.tasks.length, taskCount);
  assert.equal(snapshot.tasks.filter(task => task.status === 'done').length, archivedTasks);
  assert.equal(snapshot.tasks.filter(task => task.status === 'todo').length, taskCount - archivedTasks);
  const reader = await call(root, '/agents', { project, name: 'Capacity board reader', scope: 'read' }, credential);
  const credentials = `/agents/${reader.agent_id}/credentials`;
  const unused = (await call(root, credentials, undefined, credential)).items.find(row => !row.independent);
  assert.equal(unused.last_used_at, undefined, 'The browser fixture must start with an unused reader credential');
  const board = await measureBoard(root, reader.token);
  const observed = (await call(root, credentials, undefined, credential)).items.find(row => row.token_id === unused.token_id);
  assert.ok(Number.isFinite(Date.parse(observed.last_used_at)), 'Connecting the real browser did not record credential activity');
  board.reader_activity_recorded = true;
  const report = {
    engine: identity.engine, engine_version: identity.engine_version, schema_version: identity.schema_version,
    binary_sha256: digest(await readFile(resolve(binary))),
    topology: 'scylladb-three-rack-tls-rf3-browser-one-host', storage_topology: topology,
    machine: { platform: platform(), release: release(), cpu: cpus()[0].model, cores: cpus().length, memory_bytes: totalmem() },
    fixture: { tasks: taskCount, done: archivedTasks, todo: taskCount - archivedTasks },
    thresholds_ms: { boardP95: ceilings.boardP95 }, board,
  };
  await writeFile(reportPath, JSON.stringify(report, null, 2) + '\n', { flag: 'wx', mode: 0o600 });
  console.log(JSON.stringify(report));
  assert.ok(board.first_render_done_cards <= 24, 'The completed column must paginate');
  assert.ok(board.p95_ms < ceilings.boardP95, 'Visible task board must have p95 below 500 ms');
}

function readMongoWriteCounters() {
  return JSON.parse(execFileSync(mongoFixture.admin, ['capacity-write-counters', ...mongoFixture.addresses], {
    encoding: 'utf8', timeout: 10_000,
  }));
}

async function verifyHubCapacity() {
  // Start serially so SQLite's first initializer completes before its peer opens the file.
  const binarySHA = digest(await readFile(resolve(binary)));
  const hostFingerprint = digest(hostname().toLowerCase());
  const sshOptions = {binary, web, dsn, directDSN, owner, digest, ownHostFingerprint: hostFingerprint, binarySHA,
    sampleHeartbeat, sampleClaim, samplePool};
  if (firstSSHPeer) {
    firstPeerHub = await startCapacityPeer({...sshOptions, peer: firstSSHPeer,
      controlPath: process.env.MANTIS_CAPACITY_FIRST_SSH_CONTROL_PATH, instance: 'capacity-a',
      databasePeerAddress: process.env.MANTIS_CAPACITY_POSTGRES_FIRST_PEER_IP});
  }
  const a = mongoFixture?.endpoints[0] ?? firstPeerHub?.url ?? await start('capacity-a');
  if (sshPeer) {
    peerHub = await startCapacityPeer({...sshOptions, peer: sshPeer, controlPath: process.env.MANTIS_CAPACITY_SSH_CONTROL_PATH});
  } else if (dockerPeer) {
    peerHub = await startDockerCapacityPeer({ container: dockerPeer, binary, web, dsn, directDSN, owner, binarySHA, sampleHeartbeat, sampleClaim, samplePool });
  }
  if (firstPeerHub) assert.notEqual(firstPeerHub.host_fingerprint, peerHub.host_fingerprint, 'The two Hub hosts must be distinct');
  const b = mongoFixture?.endpoints[1] ?? peerHub?.url ?? await start('capacity-b');
  const identity = await call(a, '/storage/identity');
  assert.deepEqual(await call(b, '/storage/identity'), identity);
  assert.equal(identity.engine, engine);
  const tasks = await seed(a);
  const readPeerDelay = peerDatabaseDelay ? await peerHub.shapeDatabase(peerDatabaseDelay) : undefined;
  const before = mongoFixture && readMongoWriteCounters();
  const measure = () => measureWrites([a, b], tasks);
  const { result: { writes, receipts }, waitSampling } = sampleWaits
    ? await samplePostgresWaits(dsn, measure)
    : { result: await measure() };
  if (waitSampling) {
    await writeFile(reportPath + '.postgres-waits.json', JSON.stringify(waitSampling) + '\n', { mode: 0o600 });
  }
  const peerDelayEvidence = await readPeerDelay?.();
  const counters = mongoFixture && Object.fromEntries(Object.entries(readMongoWriteCounters()).map(([key, value]) => {
    assert.ok(Number.isSafeInteger(value) && Number.isSafeInteger(before[key]) && value >= before[key], `Invalid MongoDB counter ${key}`);
    return [key, value - before[key]];
  }));
  const handoffReplays = await verifyHandoffReceipts([a, b], receipts);
  const snapshot = await call(b, `/projects/${project}/snapshot`);
  assert.equal(snapshot.tasks.length, taskCount);
  const reviewedTasks = activeAgents * (iterations / 4);
  const measuredTasks = tasks.slice(0, reviewedTasks);
  assert.equal(new Set(measuredTasks).size, reviewedTasks, 'Every measured task must be distinct');
  const statuses = Object.fromEntries(['todo', 'doing', 'review', 'done', 'blocked'].map(status =>
    [status, snapshot.tasks.filter(task => task.status === status).length]));
  const reader = await call(a, '/agents', { project, name: 'Capacity board reader', scope: 'read' });
  const board = await measureBoard(a, reader.token, true);
  const peerBoard = dsn || mongoFixture ? await measureBoard(b, reader.token, true) : undefined;
  const writeEffects = await verifyWriteEffects(b, measuredTasks, snapshot.event_cursor);
  const mongoTopology = mongoFixture?.contract
    ? mongoFixture.contract.topology + '-capacity'
    : 'mongodb-two-hub-processes-one-host-three-member-tls-after-primary-loss';
  const hubNode = ({host_fingerprint, platform, architecture}) => ({host_fingerprint, platform, architecture});
  const report = {
    engine, engine_version: identity.engine_version, schema_version: identity.schema_version,
    binary_sha256: binarySHA,
    topology: mongoFixture ? mongoTopology :
      firstPeerHub ? 'three-hosts-postgres-two-hubs-direct-tls' : dockerPeer ? 'two-hub-network-namespaces-one-host'
        : peerHub ? 'two-hub-hosts-ssh-forwarded' : 'two-hub-processes-one-host',
    machine: { platform: platform(), release: release(), cpu: cpus()[0].model, cores: cpus().length, memory_bytes: totalmem() },
    ...(dockerPeer ? { peer_database_route: 'direct-docker-bridge-tls', peer_database_tls_evidence: peerHub.databaseTLS,
      docker_peer: peerHub.placement } : peerHub ? { peer_database_route: directDSN ? 'direct-lan-tls' : 'ssh-tunnel-tls', peer_database_tls_evidence: peerHub.databaseTLS,
      nodes: [firstPeerHub ? hubNode(firstPeerHub) : { host_fingerprint: hostFingerprint, platform: platform(), architecture: arch() },
        hubNode(peerHub)],
      ...(firstPeerHub ? {database_host_fingerprint: hostFingerprint, first_database_tls_evidence: firstPeerHub.databaseTLS} : {}),
    } : {}),
    ...(peerBoard ? { peer_board: peerBoard } : {}),
    ...(peerDelayEvidence ? { diagnostic_postgres_peer_delay: peerDelayEvidence } : {}),
    ...(samplePool ? { diagnostic_postgres_pool_timing: true } : {}),
    ...(mongoFixture ? { storage_topology: mongoFixture.probe, mongodb_fault: mongoFixture.fault,
      mongodb_journal: mongoFixture.journal, mongodb_write_counters: counters,
      ...(mongoFixture.contract ? { mongodb_auth_contract: mongoFixture.contract } : {}) } :
      dsn ? { database_tls: new URL(dsn).searchParams.get('sslmode'), database_role: new URL(dsn).username, database_schema_mode: schemaMode,
      database_synchronous_commit: process.env.MANTIS_CAPACITY_POSTGRES_SYNCHRONOUS_COMMIT,
      pool_max_connections_per_hub: Number(poolMax) }
      : { journal: 'WAL' }),
    fixture: { tasks: taskCount, statuses, agents: activeAgents, operations_per_agent: iterations },
    thresholds_ms: ceilings,
    write_timing_contract: writeTimingContract,
    writes, write_effects: { ...writeEffects, handoff_replays: handoffReplays }, board,
  };
  await writeFile(reportPath, JSON.stringify(report, null, 2) + '\n', { mode: 0o600 });
  console.log(JSON.stringify(report));
  assert.equal(writes.passed, writes.expected, 'Every Agent write must succeed');
  assert.equal(handoffReplays.verified, reviewedTasks, 'Every measured handoff must replay on the peer');
  if (dsn) {
    const notices = writes.service_samples.filter(sample => sample.command === 'heartbeat');
    assert.equal(notices.filter(sample => sample.postgres_rules_digest).length, activeAgents * iterations / 4,
      'Every PostgreSQL heartbeat must return an authorized rules digest');
  }
  assert.deepEqual(statuses, { todo: taskCount - archivedTasks - reviewedTasks, doing: 0, review: reviewedTasks, done: archivedTasks, blocked: 0 });
  if (peerDelayEvidence) return;
  const writeGate = writes.system;
  assert.ok(writeGate.p95_ms < ceilings.writeP95, `Agent writes must have p95 below ${ceilings.writeP95} ms`);
  assert.ok(board.p95_ms < ceilings.boardP95, 'Visible task board must have p95 below 500 ms');
  assert.ok(board.first_render_done_cards <= 24, 'The completed column must paginate');
  if (peerBoard) {
    assert.ok(writeGate.by_instance.every(node => node.p95_ms < ceilings.writeP95), 'Each Hub must meet the write latency target');
    assert.ok(peerBoard.p95_ms < ceilings.boardP95, 'Peer task board must meet the same latency target');
    assert.ok(peerBoard.first_render_done_cards <= 24, 'The peer completed column must paginate');
  }
}

try {
  if (scyllaBoard) await verifyScyllaBoard();
  else await verifyHubCapacity();
} finally {
  try {
    const closed = await Promise.allSettled([firstPeerHub?.close(), peerHub?.close()]);
    const failures = closed.filter(result => result.status === 'rejected');
    if (failures.length) throw new AggregateError(failures.map(result => result.reason), 'Failed to close capacity peers');
  } finally {
    await Promise.all(children.map(child => {
      if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
      const done = once(child, 'exit');
      child.kill('SIGTERM');
      const timer = setTimeout(() => child.kill('SIGKILL'), 6000);
      return done.finally(() => clearTimeout(timer));
    }));
    await rm(directory, { recursive: true });
  }
}
