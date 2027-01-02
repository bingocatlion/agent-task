// SPDX-License-Identifier: GPL-3.0-only

import { closeSync, fsyncSync, mkdirSync, mkdtempSync, openSync, readFileSync, realpathSync, rmSync, statSync, writeSync } from 'node:fs';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';

const blockBytes = 4096;
const warmupCount = 24;
const measuredCount = 120;
const scope = 'mantis_scylladb_storage_path_diagnostic';

function writeBlocks(path, workers) {
  const fd = openSync(path, 'wx', 0o600);
  try {
    const block = Buffer.alloc(blockBytes);
    const warmups = warmupCount / workers;
    const measured = measuredCount / workers;
    const samples = [];
    for (let i = 0; i < warmups + measured; i++) {
      block.writeUInt32LE(i + 1);
      const started = process.hrtime.bigint();
      if (writeSync(fd, block, 0, blockBytes, i * blockBytes) !== blockBytes) {
        throw new Error('short storage probe write');
      }
      const wrote = process.hrtime.bigint();
      fsyncSync(fd);
      const flushed = process.hrtime.bigint();
      if (i >= warmups) {
        samples.push({ started, wrote, flushed });
      }
    }
    return samples;
  } finally {
    closeSync(fd);
  }
}

function summarize(samples) {
  samples.sort((a, b) => a - b);
  const percentile = (p) => Number(samples[Math.ceil(samples.length * p) - 1].toFixed(3));
  return { p50: percentile(0.50), p95: percentile(0.95), p99: percentile(0.99), max: percentile(1) };
}

function peakInFlight(samples) {
  const edges = samples.flatMap(({ started, flushed }) => [[started, 1], [flushed, -1]]);
  edges.sort(([a, da], [b, db]) => (a < b ? -1 : a > b ? 1 : da - db));
  let active = 0;
  let peak = 0;
  for (const [, delta] of edges) {
    active += delta;
    peak = Math.max(peak, active);
  }
  return peak;
}

function runWorker(directory, workers, index) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(new URL(import.meta.url), { workerData: { path: join(directory, `writer-${index}`), workers } });
    let samples;
    worker.on('message', (result) => { samples = result; });
    worker.once('error', reject);
    worker.once('exit', (code) => {
      if (code !== 0 || samples?.length !== measuredCount / workers) {
        reject(new Error('storage probe worker did not complete'));
      } else {
        resolve(samples);
      }
    });
  });
}

async function measure(directory, workers) {
  const results = await Promise.allSettled(
    Array.from({ length: workers }, (_, index) => runWorker(directory, workers, index)),
  );
  const failure = results.find((result) => result.status === 'rejected');
  if (failure) throw failure.reason;
  const samples = results.flatMap((result) => result.value);
  const ms = (ns) => Number(ns) / 1e6;
  return {
    workers,
    peak_write_and_flush_operations: peakInFlight(samples),
    warmup_count: warmupCount,
    measured_count: samples.length,
    write_ms: summarize(samples.map(({ started, wrote }) => ms(wrote - started))),
    flush_ms: summarize(samples.map(({ wrote, flushed }) => ms(flushed - wrote))),
    write_and_flush_ms: summarize(samples.map(({ started, flushed }) => ms(flushed - started))),
  };
}

async function main() {
  const { values } = parseArgs({ options: { target: { type: 'string' }, layer: { type: 'string' } } });
  const target = values.target && realpathSync(values.target);
  const layer = values.layer;
  const validLayer = layer === 'native_volume'
    || layer === 'windows_volume' && process.platform === 'win32'
    || layer === 'docker_linux_volume' && process.platform === 'linux';
  if (!target || !statSync(target).isDirectory() || !validLayer) {
    throw new Error('provide an existing --target directory and a matching --layer');
  }
  if (layer === 'windows_volume' && !/^H:\\/i.test(target)) {
    throw new Error('the Windows comparison must run on H:');
  }
  if (layer === 'docker_linux_volume') {
    // Require the directory itself to be mounted. A typo must not measure the container root.
    const encodedTarget = target.replace(/[ \t\n\\]/g, (char) => `\\${char.charCodeAt(0).toString(8).padStart(3, '0')}`);
    const mounts = readFileSync('/proc/self/mountinfo', 'utf8').split('\n');
    if (!mounts.some((row) => row.split(' ')[4] === encodedTarget)) {
      throw new Error('the Docker target must be a mount point');
    }
  }
  const working = mkdtempSync(join(target, '.mantis-storage-probe-'));
  let serial, parallel;
  try {
    const serialDirectory = join(working, 'serial');
    const parallelDirectory = join(working, 'parallel');
    mkdirSync(serialDirectory);
    mkdirSync(parallelDirectory);
    serial = await measure(serialDirectory, 1);
    parallel = await measure(parallelDirectory, 3);
  } finally {
    rmSync(working, { recursive: true });
  }
  console.log(JSON.stringify({
    scope, formal_release_evidence: false, layer, platform: process.platform,
    block_bytes: blockBytes, sync: 'fsync_after_each_write', rounds: [serial, parallel], cleanup: 'verified_by_removal',
  }, null, 2));
}

if (isMainThread) {
  await main().catch((error) => {
    console.error(error.message);
    process.exitCode = 1;
  });
} else {
  parentPort.postMessage(writeBlocks(workerData.path, workerData.workers));
}
