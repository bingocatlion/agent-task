import assert from 'node:assert/strict';
import { randomFillSync } from 'node:crypto';
import { open, readFile, statfs, unlink } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';

const samples = 400;
const laneCount = 3;
const blockBytes = 16 * 1024;
const intervalMs = 8;
const block = randomFillSync(Buffer.alloc(blockBytes));
const tmpfsType = 0x01021994;
const mounts = (await readFile('/proc/self/mountinfo', 'utf8')).split('\n');
const volumeLanes = Array.from({ length: laneCount }, (_, i) => `/probe/volume${i + 1}`);
const memoryDirectory = '/probe/memory';
const pressurePath = '/proc/pressure/io';

async function ioPressure() {
  const lines = (await readFile(pressurePath, 'utf8')).trim().split('\n');
  const full = lines.find(line => line.startsWith('full '));
  const match = full?.match(/\btotal=(\d+)$/);
  assert(match, 'Missing full I/O pressure total');
  return Number(match[1]);
}

function mountAt(directory) {
  const records = mounts.filter(line => line.split(' ')[4] === directory);
  assert.equal(records.length, 1, `Expected one dedicated mount at ${directory}`);
  return records[0].split(' ');
}

const volumeRoots = volumeLanes.map(directory => mountAt(directory)[3]);
assert.equal(new Set(volumeRoots).size, laneCount, 'Named volume mount roots overlap');
const volumeFilesystems = await Promise.all(volumeLanes.map(async directory => (await statfs(directory)).type));
assert(volumeFilesystems.every(type => type !== tmpfsType), 'Named volumes must be backed by a filesystem');
mountAt(memoryDirectory);
assert.equal((await statfs(memoryDirectory)).type, tmpfsType);

async function measureLane(file, startMs) {
  const measured = [];
  const payload = Buffer.from(block);
  for (let i = 0; i < samples; i++) {
    payload.writeUInt32LE(i + 1);
    const due = startMs + i * intervalMs;
    const wait = due - performance.now();
    if (wait > 0) await delay(wait);
    const started = performance.now();
    const { bytesWritten } = await file.write(payload, 0, blockBytes, (i % 64) * blockBytes);
    assert.equal(bytesWritten, blockBytes);
    const written = performance.now();
    await file.datasync();
    const synced = performance.now();
    measured.push([
      Math.round((written - started) * 1000),
      Math.round((synced - written) * 1000),
      Math.round(Math.max(0, started - due) * 1000),
    ]);
  }
  return measured;
}

const rounds = [];
for (const [i, kind] of ['tmpfs', 'volume', 'volume', 'tmpfs'].entries()) {
  const lanes = kind === 'volume' ? volumeLanes : Array(laneCount).fill(memoryDirectory);
  const opened = [];
  try {
    for (const [lane, directory] of lanes.entries()) {
      const path = `${directory}/mantis-volume-screen-${i + 1}-${lane + 1}.bin`;
      const file = await open(path, 'wx+');
      opened.push({ file, path });
      for (let index = 0; index < 64; index++) {
        const { bytesWritten } = await file.write(block, 0, blockBytes, index * blockBytes);
        assert.equal(bytesWritten, blockBytes);
      }
      await file.datasync();
    }
    const pressureBefore = await ioPressure();
    const startMs = performance.now() + 50;
    const results = await Promise.allSettled(opened.map(({ file }) => measureLane(file, startMs)));
    const failed = results.find(result => result.status === 'rejected');
    if (failed) throw failed.reason;
    const pressureAfter = await ioPressure();
    assert(pressureAfter >= pressureBefore, 'I/O pressure total reset during measurement');
    rounds.push({ kind, io_full_stall_delta_us: pressureAfter - pressureBefore,
      lanes: results.map(result => result.value) });
  } finally {
    for (const { file, path } of opened) {
      await file.close();
      await unlink(path);
    }
  }
}

console.log(JSON.stringify({
  scope: 'three_dedicated_docker_named_volumes_sync_screen',
  formal_release_evidence: false,
  node: process.version,
  architecture: process.arch,
  block_bytes: blockBytes,
  interval_ms: intervalMs,
  samples_per_lane: samples,
  volume_filesystem_types: volumeFilesystems,
  sample_columns_us: ['write', 'fdatasync', 'start_lateness'],
  rounds,
}));
