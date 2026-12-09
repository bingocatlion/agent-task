// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import test from 'node:test';
import { inspectScyllaHostPlacement } from './scylladb-host-placement.mjs';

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
