// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { isIPv4 } from 'node:net';
import { pathToFileURL } from 'node:url';
import { parseArgs, promisify } from 'node:util';

const execute = promisify(execFile);
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
const name = /^[a-z0-9][a-z0-9_.-]*$/i;
const target = /^(?:[a-z0-9_][a-z0-9_.-]*@)?[a-z0-9][a-z0-9_.-]*$/i;
const wireGuardAlias = /^(?:[a-z0-9_][a-z0-9_.-]*@)?[a-z0-9][a-z0-9_.-]*-wg$/i;
const linuxBootIdentity = 'uname -s && cat /proc/sys/kernel/random/boot_id';
const hostIdentity = `${linuxBootIdentity} && ip -o -4 addr show scope global`;
const hostCapacity = `${linuxBootIdentity} && awk '/^MemAvailable:/ { print }' /proc/meminfo && ` +
  'cat /proc/sys/fs/aio-max-nr /proc/sys/fs/aio-nr';

function privateAddress(address) {
  if (typeof address !== 'string' || !isIPv4(address)) return false;
  const [first, second] = address.split('.').map(Number);
  return first === 10 || (first === 172 && second >= 16 && second <= 31) || (first === 192 && second === 168);
}

function sshConfigArgs() {
  const config = process.env.MANTIS_SCYLLADB_SSH_CONFIG;
  return config ? ['-F', config] : [];
}

async function sshProbe(destination, command, options = []) {
  const args = [...sshConfigArgs(), ...options,
    '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=5', destination, command];
  try {
    const { stdout } = await execute('ssh', args, { timeout: 15_000, maxBuffer: 128 * 1024 });
    return stdout;
  } catch {
    throw new Error('ScyllaDB placement SSH probe failed. Verify the SSH host key, access and fixture utilities.');
  }
}

async function readWireGuardRoute(destination) {
  const { stdout } = await execute('ssh', [...sshConfigArgs(), '-G', destination],
    { timeout: 5000, maxBuffer: 128 * 1024 });
  const address = /^hostname (\S+)$/m.exec(stdout)?.[1];
  const [first, second] = (address ?? '').split('.').map(Number);
  const overlayAddress = isIPv4(address ?? '') && first === 100 && second >= 64 && second <= 127;
  assert.ok(privateAddress(address) || overlayAddress, 'The WireGuard alias must have a numeric private HostName');
  const proxyCommand = /^proxycommand (.+)$/m.exec(stdout)?.[1];
  assert.ok(!proxyCommand || proxyCommand === 'none', 'Use a configured WireGuard ProxyJump alias');
  const jump = /^proxyjump (\S+)$/m.exec(stdout)?.[1];
  return jump === 'none' ? undefined : jump;
}

async function capacityProbe(destination, command) {
  // Validate the configured private path, then keep the alias so OpenSSH
  // uses its existing ProxyJump and multiplexed session settings.
  const jump = await readWireGuardRoute(destination);
  if (jump) {
    assert.ok(wireGuardAlias.test(jump), 'The ProxyJump must be a WireGuard alias ending in -wg');
    assert.ok(!await readWireGuardRoute(jump), 'Use a single WireGuard jump host');
  }
  return sshProbe(destination, command, ['-o', 'ClearAllForwardings=yes', '-o', 'PermitLocalCommand=no', '-T']);
}

function readNonnegativeInteger(text) {
  if (!/^[0-9]+$/.test(text ?? '')) return null;
  const value = Number(text);
  return Number.isSafeInteger(value) ? value : null;
}

function readCapacity(output) {
  const lines = output.trimEnd().split(/\r?\n/);
  const [platform, boot, memory, aioLimit, aioUsed] = lines;
  const host_fingerprint = platform === 'Linux' && uuid.test(boot ?? '')
    ? createHash('sha256').update(boot.toLowerCase()).digest('hex') : null;
  const mem_available_kib = readNonnegativeInteger(/^MemAvailable:[ \t]+([0-9]+)[ \t]+kB$/.exec(memory ?? '')?.[1]);
  const aio_max_nr = readNonnegativeInteger(aioLimit);
  const aio_nr = readNonnegativeInteger(aioUsed);
  const issues = [];
  if (lines.length !== 5) issues.push('invalid_readback');
  if (host_fingerprint === null) issues.push('invalid_linux_boot_id');
  if (mem_available_kib === null) issues.push('invalid_mem_available');
  let free_aio_slots = null;
  if (aio_max_nr === null || aio_nr === null) {
    issues.push('invalid_aio_counters');
  } else {
    // Linux allows lowering aio-max-nr below the number already reserved.
    free_aio_slots = Math.max(0, aio_max_nr - aio_nr);
  }
  return { host_fingerprint, mem_available_kib, aio_max_nr, aio_nr, free_aio_slots, issues };
}

export async function inspectScyllaHostCapacity(hosts, { minMemKiB, minFreeAioSlots } = {}, probe = capacityProbe) {
  assert.ok(Array.isArray(hosts) && hosts.length === 3 && hosts.every(host =>
    typeof host === 'string' && wireGuardAlias.test(host)) &&
    new Set(hosts.map(host => host.toLowerCase())).size === 3, 'Supply three distinct WireGuard SSH aliases ending in -wg');
  assert.ok(Number.isSafeInteger(minMemKiB) && minMemKiB > 0, 'Supply a positive --min-mem-kib');
  assert.ok(Number.isSafeInteger(minFreeAioSlots) && minFreeAioSlots > 0, 'Supply a positive --min-free-aio-slots');

  const observations = await Promise.allSettled(hosts.map(async host => probe(host, hostCapacity)));
  const members = observations.map((observation, index) => {
    const host_index = index + 1;
    if (observation.status === 'rejected' || typeof observation.value !== 'string') {
      return { host_index, issues: ['ssh_probe_failed'] };
    }
    const evidence = readCapacity(observation.value);
    const { mem_available_kib, free_aio_slots, issues } = evidence;
    if (mem_available_kib !== null && mem_available_kib < minMemKiB) issues.push('insufficient_mem_available');
    if (free_aio_slots !== null && free_aio_slots < minFreeAioSlots) issues.push('insufficient_aio_slots');
    return { host_index, ...evidence };
  });
  const bootIDs = members.map(({ host_fingerprint }) => host_fingerprint);
  const distinct_linux_boot_ids = bootIDs.every(Boolean) && new Set(bootIDs).size === 3;
  return {
    method: 'ssh-linux-boot-memavailable-aio',
    admissible: distinct_linux_boot_ids && members.every(member => member.issues.length === 0),
    distinct_linux_boot_ids,
    thresholds: { min_mem_kib: minMemKiB, min_free_aio_slots: minFreeAioSlots },
    members,
  };
}

// Bind each measured private IP to an independently booted Linux system and an
// Up/Normal member observed identically from all three systems.
export async function inspectScyllaHostPlacement(bindings, dataCenter, fixture, probe = sshProbe) {
  assert.ok(Array.isArray(bindings) && bindings.length === 3 && bindings.every(binding =>
    binding && typeof binding.ssh === 'string' && target.test(binding.ssh) && privateAddress(binding.address)),
  'Supply three SSH targets and private IPv4 member addresses');
  const addresses = bindings.map(binding => binding.address);
  assert.equal(new Set(addresses).size, 3, 'ScyllaDB member addresses must be distinct');
  assert.equal(new Set(bindings.map(binding => binding.ssh)).size, 3, 'ScyllaDB placement requires three SSH targets');
  assert.ok(name.test(dataCenter ?? ''), 'Supply a valid ScyllaDB write data center');

  const observations = await Promise.all(bindings.map(async binding => {
    const [platform, boot, ...interfaces] = (await probe(binding.ssh, hostIdentity)).trim().split(/\r?\n/);
    assert.ok(platform === 'Linux' && uuid.test(boot ?? ''), 'ScyllaDB host identity must be a Linux kernel boot ID');
    return { boot, interfaces };
  }));
  assert.equal(new Set(observations.map(({ boot }) => boot.toLowerCase())).size, 3,
    'ScyllaDB member targets share a Linux boot identity');
  for (const [index, { interfaces }] of observations.entries()) {
    assert.ok(interfaces.some(line => line.trim().split(/\s+/)[3]?.split('/')[0] === addresses[index]),
      'A ScyllaDB member address is missing from its assigned Linux host');
  }

  const rings = await Promise.all(bindings.map(async binding =>
    readRing(await probe(binding.ssh, 'nodetool status'), addresses, dataCenter)));
  for (const ring of rings.slice(1)) {
    assert.deepEqual(ring, rings[0], 'ScyllaDB members disagree on the three-node ring');
  }
  const fingerprint = id => createHash('sha256').update(fixture + '\0' + id.toLowerCase()).digest('hex');
  return {
    addresses,
    evidence: {
      method: 'ssh-linux-boot-and-nodetool',
      data_center: dataCenter,
      hub_placement: 'two-processes-one-host',
      members: rings[0].map(({ id, rack }, index) => ({
        node_fingerprint: fingerprint(id), host_fingerprint: fingerprint(observations[index].boot), rack,
      })),
    },
  };
}

function readRing(output, addresses, dataCenter) {
  let dc;
  const members = new Map();
  for (const line of output.split(/\r?\n/)) {
    const heading = /^Datacenter:\s+(.+)$/.exec(line.trim());
    if (heading) dc = heading[1];
    const [status, address, ...values] = line.trim().split(/\s+/);
    if (dc !== dataCenter || !/^[UD][NLJM]$/.test(status)) continue;
    const rack = values.at(-1);
    const id = values.at(-2);
    assert.ok(status === 'UN' && addresses.includes(address) && !members.has(address) && uuid.test(id ?? '') && name.test(rack ?? ''),
      'ScyllaDB ring contains an unknown or unavailable member');
    members.set(address, { id: id.toLowerCase(), rack });
  }
  const ordered = addresses.map(address => members.get(address));
  assert.ok(ordered.every(Boolean) && new Set(ordered.map(({ id }) => id)).size === 3 &&
    new Set(ordered.map(({ rack }) => rack)).size === 3, 'ScyllaDB placement requires three distinct members and racks');
  return ordered;
}

async function main() {
  const { values } = parseArgs({ options: {
    help: { type: 'boolean' }, host: { type: 'string', multiple: true },
    'min-mem-kib': { type: 'string' }, 'min-free-aio-slots': { type: 'string' },
  } });
  if (values.help) {
    console.log(`Usage: node e2e/mantis/scylladb-host-placement.mjs
  --host HOST1-wg --host HOST2-wg --host HOST3-wg
  --min-mem-kib KIB --min-free-aio-slots COUNT

Run immediately before starting the physical ScyllaDB fixture. The alias
configuration may be supplied via MANTIS_SCYLLADB_SSH_CONFIG. Exit status 0
requires all three hosts to pass. Evidence is a point-in-time JSON readback.`);
    return;
  }
  const evidence = await inspectScyllaHostCapacity(values.host, {
    minMemKiB: readNonnegativeInteger(values['min-mem-kib']),
    minFreeAioSlots: readNonnegativeInteger(values['min-free-aio-slots']),
  });
  console.log(JSON.stringify(evidence, null, 2));
  if (!evidence.admissible) process.exitCode = 1;
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
