// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { inspectScyllaHostCapacity, inspectScyllaHostPlacement } from './scylladb-host-placement.mjs';

const bindings = [1, 2, 3].map(index => ({ ssh: 'fixture-' + index, address: '10.0.0.' + index }));
const nodeId = index => 'aaaaaaaa-0000-4000-a000-00000000000' + index;
const bootId = index => 'bbbbbbbb-0000-4000-a000-00000000000' + index;
const status = rows => ['Datacenter: mantis_dc', ...rows.map(({ address }, index) =>
  `UN ${address} 192.88 KB 256 ? ${nodeId(index + 1)} rack-${index + 1}`),
].join('\n');
const probe = async (ssh, command) => {
  if (command === 'nodetool status') return status(bindings);
  const index = bindings.findIndex(binding => binding.ssh === ssh);
  return `Linux\n${bootId(index + 1)}\n2: eth0    inet ${bindings[index].address}/24 scope global eth0\n`;
};
const inspect = read => inspectScyllaHostPlacement(bindings, 'mantis_dc', 'fixture', read);

test('binds each distinct Linux boot and rack to a measured member', async () => {
  const result = await inspect(probe);
  assert.deepEqual(result.addresses, bindings.map(binding => binding.address));
  assert.deepEqual(result.evidence.members.map(member => member.rack), ['rack-1', 'rack-2', 'rack-3']);
  const serialized = JSON.stringify(result.evidence);
  assert.ok(!bindings.some(binding => serialized.includes(binding.address) || serialized.includes(binding.ssh)));
  assert.ok(!serialized.includes(bootId(1)));
});

test('rejects SSH aliases of the same OS before consulting the ring', async () => {
  const sharedBoot = async (ssh, command) => {
    assert.notEqual(command, 'nodetool status');
    return (await probe(ssh, command)).replace(/bbbbbbbb-0000-4000-a000-00000000000[1-3]/, bootId(1));
  };
  await assert.rejects(inspect(sharedBoot), /share a Linux boot identity/);
});

test('rejects addresses the identified hosts do not own', async () => {
  const wrongAddress = async (ssh, command) => (await probe(ssh, command)).replace(/10\.0\.0\.\d+\//, '10.0.0.99/');
  await assert.rejects(inspect(wrongAddress), /missing from its assigned Linux host/);
});

test('rejects member loss and mismatched observations', async () => {
  const unavailable = (ssh, command) => command === 'nodetool status'
    ? Promise.resolve(status(bindings).replace('UN 10.0.0.3', 'DN 10.0.0.3')) : probe(ssh, command);
  await assert.rejects(inspect(unavailable), /unavailable member/);
  const disagreement = (ssh, command) => command === 'nodetool status' && ssh === bindings[2].ssh
    ? Promise.resolve(status(bindings).replace(nodeId(3), nodeId(4))) : probe(ssh, command);
  await assert.rejects(inspect(disagreement), /disagree/);
});

const hosts = [1, 2, 3].map(index => `fixture-${index}-wg`);
const limits = { minMemKiB: 11534336, minFreeAioSlots: 4118 };
const readback = (index, mem = 11534336, max = 168600, used = 164482) =>
  `Linux\n${bootId(index)}\nMemAvailable:   ${mem} kB\n${max}\n${used}\n`;

test('admits the fixture at the explicit reserves on all three Linux hosts', async () => {
  const seen = [];
  const result = await inspectScyllaHostCapacity(hosts, limits, async (host, command) => {
    seen.push(host);
    assert.match(command, /\/proc\/sys\/kernel\/random\/boot_id/);
    assert.match(command, /\/proc\/meminfo/);
    assert.match(command, /\/proc\/sys\/fs\/aio-max-nr \/proc\/sys\/fs\/aio-nr/);
    return readback(hosts.indexOf(host) + 1);
  });
  assert.deepEqual(seen, hosts);
  assert.equal(result.admissible, true);
  assert.equal(result.distinct_linux_boot_ids, true);
  assert.deepEqual(result.thresholds, { min_mem_kib: 11534336, min_free_aio_slots: 4118 });
  assert.deepEqual(result.members.map(member => member.free_aio_slots), [4118, 4118, 4118]);
  assert.ok(result.members.every(member => /^[a-f0-9]{64}$/.test(member.host_fingerprint)));
  const serialized = JSON.stringify(result);
  assert.ok(!hosts.some((host, index) => serialized.includes(host) || serialized.includes(bootId(index + 1))));
});

test('denies partial admission and reports each host’s limiting resource', async () => {
  const samples = [readback(1), readback(2, 9000000), readback(3, 12684752, 168600, 167574)];
  const result = await inspectScyllaHostCapacity(hosts, limits, host => samples[hosts.indexOf(host)]);
  assert.equal(result.admissible, false);
  assert.equal(result.distinct_linux_boot_ids, true);
  assert.deepEqual(result.members.map(member => member.issues), [[], ['insufficient_mem_available'], ['insufficient_aio_slots']]);
  assert.equal(result.members[1].mem_available_kib, 9000000);
  assert.equal(result.members[2].free_aio_slots, 1026);
});

test('reports all hosts when one probe fails and another has malformed readbacks', async () => {
  const result = await inspectScyllaHostCapacity(hosts, limits, host => {
    const index = hosts.indexOf(host);
    if (index === 1) throw new Error('private probe diagnostic');
    if (index === 2) return readback(3, '11534336.5', '9007199254740993', 'no-counter');
    return readback(1);
  });
  assert.equal(result.admissible, false);
  assert.equal(result.distinct_linux_boot_ids, false);
  assert.deepEqual(result.members.map(member => member.issues), [[], ['ssh_probe_failed'],
    ['invalid_mem_available', 'invalid_aio_counters']]);
  assert.ok(!JSON.stringify(result).includes('private probe diagnostic'));
});

test('denies missing rows and duplicate Linux boots despite sufficient resource readbacks', async () => {
  const duplicate = await inspectScyllaHostCapacity(hosts, limits, () => readback(1));
  assert.equal(duplicate.admissible, false);
  assert.equal(duplicate.distinct_linux_boot_ids, false);
  const truncated = await inspectScyllaHostCapacity(hosts, limits,
    host => readback(hosts.indexOf(host) + 1).replace(/^MemAvailable:[^\n]*\n/m, ''));
  assert.equal(truncated.admissible, false);
  assert.ok(truncated.members.every(member => member.issues.includes('invalid_readback')));
});

test('denies when a lowered Linux AIO limit leaves zero slots', async () => {
  const result = await inspectScyllaHostCapacity(hosts, limits,
    host => readback(hosts.indexOf(host) + 1, 11534336, 168600, 170000));
  assert.equal(result.admissible, false);
  assert.ok(result.members.every(member => member.free_aio_slots === 0));
});

test('requires explicit positive thresholds and three WireGuard aliases before probing', async () => {
  const unexpectedProbe = () => assert.fail('invalid options must never initiate an SSH probe');
  await assert.rejects(inspectScyllaHostCapacity(hosts, {}, unexpectedProbe), /min-mem-kib/);
  await assert.rejects(inspectScyllaHostCapacity(hosts, { minMemKiB: 1, minFreeAioSlots: 0 }, unexpectedProbe),
    /min-free-aio-slots/);
  await assert.rejects(inspectScyllaHostCapacity([hosts[0], hosts[0], hosts[1]], limits, unexpectedProbe), /three distinct/);
  await assert.rejects(inspectScyllaHostCapacity([hosts[0], hosts[1], 'fixture-public'], limits, unexpectedProbe), /WireGuard/);
});

test('CLI validates the WireGuard jump and preserves configured SSH transport options', () => {
  const directory = mkdtempSync(join(tmpdir(), 'mantis-scylla-preflight-test-'));
  try {
    writeFileSync(join(directory, 'ssh'), String.raw`#!/bin/sh
if [ "$1" = -G ]; then
  case "$2" in
    fixture-[1-3]-wg) printf 'hostname 10.0.0.2\nproxyjump fixture-jump-wg\n';;
    fixture-jump-wg) printf 'hostname %s\n' "$CAPACITY_TEST_JUMP_ADDRESS";;
    *) exit 1;;
  esac
  exit 0
fi
for argument do
  case "$argument" in
    HostName=*|ProxyCommand=*|ProxyJump=*|ControlPath=*|ControlMaster=*|ControlPersist=*) exit 1;;
    fixture-1-wg) index=1;;
    fixture-2-wg) index=2;;
    fixture-3-wg) index=3;;
  esac
done
touch "worker-$index-probed"
printf 'Linux\nbbbbbbbb-0000-4000-a000-00000000000%s\nMemAvailable: 11534336 kB\n168600\n164482\n' "$index"
`, { mode: 0o700 });
    const script = fileURLToPath(new URL('./scylladb-host-placement.mjs', import.meta.url));
    const run = jumpAddress => {
      const env = { ...process.env, PATH: `${directory}:${process.env.PATH}`, CAPACITY_TEST_JUMP_ADDRESS: jumpAddress };
      delete env.MANTIS_SCYLLADB_SSH_CONFIG;
      const result = spawnSync(process.execPath, [script, '--host', hosts[0], '--host', hosts[1], '--host', hosts[2],
        '--min-mem-kib', '11534336', '--min-free-aio-slots', '4118'], { cwd: directory, env, encoding: 'utf8' });
      assert.equal(result.stderr, '');
      return { status: result.status, evidence: JSON.parse(result.stdout) };
    };

    const publicJump = run('203.0.113.8');
    assert.equal(publicJump.status, 1);
    assert.ok(publicJump.evidence.members.every(member => member.issues.includes('ssh_probe_failed')));
    const probeMarkers = hosts.map((_, index) => join(directory, `worker-${index + 1}-probed`));
    assert.ok(probeMarkers.every(marker => !existsSync(marker)));

    const privateJump = run('10.0.0.1');
    assert.equal(privateJump.status, 0);
    assert.equal(privateJump.evidence.admissible, true);
    assert.ok(probeMarkers.every(marker => existsSync(marker)));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
