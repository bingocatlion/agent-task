// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { readlink } from 'node:fs/promises';
import { isIPv4 } from 'node:net';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { peerTLS } from './capacity-ssh-peer.mjs';

const exec = promisify(execFile);
const docker = (...args) => exec('docker', args, { timeout: 30_000 });

export async function startDockerCapacityPeer({ container, binary, web, dsn, directDSN, owner, binarySHA }) {
  assert.match(container, /^[a-f0-9]{64}$/, 'Use the isolated fixture container ID');
  const source = new URL(dsn);
  const target = new URL(directDSN);
  const [instance] = JSON.parse((await docker('inspect', container)).stdout);
  const networks = Object.values(instance.NetworkSettings.Networks);
  assert.equal(networks.length, 1, 'The fixture peer must have only one network');
  const { IPAddress: address, Gateway: gateway, NetworkID: networkID } = networks[0];
  const [network] = JSON.parse((await docker('network', 'inspect', networkID)).stdout);
  assert.equal(network.Driver, 'bridge');
  assert.equal(network.Internal, true);
  // Docker may leave Gateway empty on internal networks. IPAM still knows the
  // host bridge address to which the PostgreSQL fixture is bound.
  const host = gateway || network.IPAM.Config.find(entry => isIPv4(entry.Gateway))?.Gateway;
  assert.ok(isIPv4(address) && isIPv4(host) && address !== host);
  assert.equal(target.hostname, host);
  assert.equal(target.port, source.port);
  assert.equal(target.pathname, source.pathname);
  assert.equal(target.username, source.username);
  assert.equal(target.searchParams.get('sslmode'), 'verify-full');
  assert.ok(target.password);
  const [hostNamespace, peerNamespace] = await Promise.all([
    readlink('/proc/self/ns/net'),
    docker('exec', container, 'readlink', '/proc/self/ns/net').then(output => output.stdout.trim()),
  ]);
  assert.match(hostNamespace, /^net:\[\d+\]$/);
  assert.match(peerNamespace, /^net:\[\d+\]$/);
  assert.notEqual(hostNamespace, peerNamespace);

  const dir = '/mantis-capacity';
  const tlsDir = process.env.MANTIS_CAPACITY_DOCKER_TLS_DIR;
  assert.ok(tlsDir?.startsWith('/'), 'Use the isolated peer certificate');
  await docker('exec', container, 'mkdir', '-m', '700', '-p', dir + '/web');
  await Promise.all([
    docker('cp', resolve(binary), container + ':' + dir + '/mantis-hub'),
    docker('cp', source.searchParams.get('sslrootcert'), container + ':' + dir + '/server.crt'),
    docker('cp', resolve(web) + '/.', container + ':' + dir + '/web'),
    docker('cp', join(tlsDir, 'hub.crt'), container + ':' + dir + '/hub.crt'),
    docker('cp', join(tlsDir, 'hub.key'), container + ':' + dir + '/hub.key'),
  ]);
  const checksum = (await docker('exec', container, 'sha256sum', dir + '/mantis-hub')).stdout.split(/\s+/)[0];
  assert.equal(checksum, binarySHA, 'Both Hub processes must run the same build');
  target.searchParams.set('sslrootcert', dir + '/server.crt');
  const launch = `set -eu
IFS= read -r MANTIS_OWNER_TOKEN
IFS= read -r MANTIS_POSTGRES_DSN
export MANTIS_OWNER_TOKEN MANTIS_POSTGRES_DSN
export MANTIS_HUB_LEASE_WRITE_TIMING=1 MANTIS_POSTGRES_SCHEMA_MODE=audit MANTIS_TENANT_ID=capacity-fixture MANTIS_INSTANCE_ID=capacity-b
exec ${dir}/mantis-hub serve -driver postgres -listen ${address}:0 -print-address -parent-stdin -web-dir ${dir}/web  \\
  -tls-cert ${dir}/hub.crt -tls-key ${dir}/hub.key`;
  const child = spawn('docker', ['exec', '-i', container, 'sh', '-c', launch], { stdio: ['pipe', 'pipe', 'pipe'] });
  const ended = once(child, 'exit');
  const output = createInterface({ input: child.stdout });
  child.stdin.on('error', () => {});
  const close = async () => {
    child.stdin.end();
    const timer = setTimeout(() => child.kill('SIGKILL'), 6000);
    try { await ended; } finally { clearTimeout(timer); output.close(); }
  };
  let diagnostic = '';
  child.stderr.on('data', chunk => { diagnostic = (diagnostic + chunk).slice(-1500); });
  try {
    const ready = once(output, 'line', { signal: AbortSignal.timeout(15_000) });
    child.stdin.write(`${owner}\n${target.href}\n`);
    const [listen] = await Promise.race([ready, ended]);
    const [ip, port] = String(listen).split(':');
    assert.equal(ip, address, diagnostic);
    assert.match(port, /^\d{1,5}$/);
    assert.ok(Number(port) > 0 && Number(port) <= 65535, diagnostic);
    return { url: 'https://' + listen, close, databaseTLS: await peerTLS(source, address), placement: {
      container_id: container, network_id: networkID, isolated_bridge: true,
      host_namespace: hostNamespace, peer_namespace: peerNamespace,
    } };
  } catch (error) {
    await close();
    throw error;
  }
}
