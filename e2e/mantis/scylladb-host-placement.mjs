// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { isIPv4 } from 'node:net';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
const name = /^[a-z0-9][a-z0-9_.-]*$/i;
const target = /^(?:[a-z0-9_][a-z0-9_.-]*@)?[a-z0-9][a-z0-9_.-]*$/i;
const hostIdentity = 'uname -s && cat /proc/sys/kernel/random/boot_id && ip -o -4 addr show scope global';

function privateAddress(address) {
  if (typeof address !== 'string' || !isIPv4(address)) return false;
  const [first, second] = address.split('.').map(Number);
  return first === 10 || (first === 172 && second >= 16 && second <= 31) || (first === 192 && second === 168);
}

async function sshProbe(destination, command) {
  const config = process.env.MANTIS_SCYLLADB_SSH_CONFIG;
  const args = config ? ['-F', config] : [];
  args.push('-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=5', destination, command);
  try {
    const { stdout } = await execute('ssh', args, { timeout: 15_000, maxBuffer: 128 * 1024 });
    return stdout;
  } catch {
    throw new Error('ScyllaDB placement SSH probe failed. Verify the SSH host key, access and fixture utilities.');
  }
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
