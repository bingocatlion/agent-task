// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { isAbsolute, resolve } from 'node:path';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const quote = value => "'" + value.replaceAll("'", "'\\''") + "'";

function portFrom(output) {
  assert.match(output.trim(), /^\d{1,5}$/);
  const port = Number(output.trim());
  assert.ok(port > 0 && port <= 65535);
  return port;
}

async function availableLocalPort() {
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = server.address().port;
  await new Promise((ok, fail) => server.close(error => error ? fail(error) : ok()));
  return port;
}

export async function peerTLS(source, address) {
  const command = `SELECT coalesce(json_agg(json_build_object('address',host(a.client_addr),'tls',s.ssl,'protocol',s.version)), '[]')
    FROM pg_stat_activity a JOIN pg_stat_ssl s USING (pid)
    WHERE a.datname=current_database() AND a.usename=current_user AND a.client_addr IS NOT NULL`;
  const {stdout} = await exec('psql', ['-XAt', '-h', source.hostname, '-p', source.port, '-U', source.username,
    '-d', source.pathname.slice(1), '-v', 'ON_ERROR_STOP=1', '-c', command], {
    env: { ...process.env, PGSSLMODE: 'verify-full', PGSSLROOTCERT: source.searchParams.get('sslrootcert') }, timeout: 10_000,
  });
  const sessions = JSON.parse(stdout).filter(item => item.address === address);
  assert.ok(sessions.length > 0 && sessions.every(item => item.tls), 'PostgreSQL did not observe TLS sessions from the configured capacity peer');
  return { tls: true, protocols: [...new Set(sessions.map(item => item.protocol))] };
}

export async function startCapacityPeer({ peer, controlPath, binary, web, dsn, directDSN, owner, digest, ownHostFingerprint, binarySHA, sampleHeartbeat, sampleClaim, samplePool,
  instance = 'capacity-b', databasePeerAddress = process.env.MANTIS_CAPACITY_POSTGRES_PEER_IP }) {
  assert.match(peer, /^(?:[A-Za-z0-9_.-]+@)?[A-Za-z0-9][A-Za-z0-9_.-]*$/);
  assert.ok(instance === 'capacity-a' || instance === 'capacity-b');
  assert.ok(controlPath?.startsWith('/'), 'Use an existing SSH control connection to the authorized test peer');
  const options = ['-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', `ControlPath=${controlPath}`];
  const sshControl = (...args) => exec('ssh', [...options, ...args, peer], { timeout: 10_000 });
  const remote = command => exec('ssh', [...options, '-T', peer, command], { timeout: 15_000 });
  const cleanup = [];
  async function close() {
    const errors = [];
    for (const release of cleanup.reverse()) {
      try { await release(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, 'Failed to remove temporary capacity peer resources');
  }

  await sshControl('-O', 'check');
  const host = (await remote('hostname')).stdout.trim();
  const hostFingerprint = digest(host.toLowerCase());
  assert.ok(host && hostFingerprint !== ownHostFingerprint, 'Cross-host acceptance needs a distinct SSH peer');
  const platform = (await remote('uname -s; uname -m')).stdout.trim().split('\n');
  const directory = (await remote('umask 077; mktemp -d /tmp/mantis-capacity-peer.XXXXXX')).stdout.trim();
  assert.match(directory, /^\/tmp\/mantis-capacity-peer\.[A-Za-z0-9]{6}$/);
  cleanup.push(() => remote(`rm -rf -- ${directory}`));
  try {
    const source = new URL(dsn);
    assert.equal(source.hostname, '127.0.0.1');
    assert.equal(source.pathname, '/mantis_test_capacity');
    assert.equal(source.searchParams.get('sslmode'), 'verify-full');
    const rootCert = source.searchParams.get('sslrootcert');
    assert.ok(rootCert?.startsWith('/'), 'Cross-host capacity uses the TLS test CA');
    const copy = (from, name, recursive = false) => exec('scp', [...options, ...(recursive ? ['-r'] : []),
      resolve(from), `${peer}:${directory}/${name}`], {timeout: 120_000});
    const uploadedBinary = process.env.MANTIS_SSH_FIXTURE_BINARY;
    if (uploadedBinary) assert.ok(isAbsolute(uploadedBinary), 'Use an absolute path for the uploaded fixture binary');
    const placeBinary = uploadedBinary ?
      remote(`cp -p ${quote(uploadedBinary)} ${directory}/mantis-hub`) : copy(binary, 'mantis-hub');
    await Promise.all([placeBinary, copy(rootCert, 'server.crt'), copy(web, 'web', true)]);
    const remoteSHA = (await remote(`shasum -a 256 ${directory}/mantis-hub`)).stdout.split(/\s+/)[0];
    assert.equal(remoteSHA, binarySHA, 'The two Hubs must use the same binary');

    const peerDatabase = new URL(directDSN || dsn);
    if (directDSN) {
      assert.equal(peerDatabase.port, source.port);
      assert.equal(peerDatabase.pathname, source.pathname);
      assert.equal(peerDatabase.username, source.username);
      assert.equal(peerDatabase.searchParams.get('sslmode'), 'verify-full');
      assert.ok(peerDatabase.password && peerDatabase.hostname !== source.hostname, 'Direct capacity requires a password and LAN address');
    } else {
      const reverse = `127.0.0.1:0:127.0.0.1:${portFrom(source.port)}`;
      const forwarded = await sshControl('-O', 'forward', '-R', reverse);
      cleanup.push(() => sshControl('-O', 'cancel', '-R', reverse));
      peerDatabase.port = String(portFrom(forwarded.stdout));
    }
    peerDatabase.searchParams.set('sslrootcert', directory + '/server.crt');
    // Credentials travel over the existing SSH session's stdin, not command arguments.
    const launch = `set -eu
IFS= read -r MANTIS_OWNER_TOKEN
IFS= read -r MANTIS_POSTGRES_DSN
export MANTIS_OWNER_TOKEN MANTIS_POSTGRES_DSN
export MANTIS_HUB_LEASE_WRITE_TIMING=1 MANTIS_POSTGRES_SCHEMA_MODE=audit MANTIS_TENANT_ID=capacity-fixture MANTIS_INSTANCE_ID=${instance}
export MANTIS_HUB_POSTGRES_HEARTBEAT_TIMING=${sampleHeartbeat ? 1 : 0}
export MANTIS_HUB_POSTGRES_CLAIM_TIMING=${sampleClaim ? 1 : 0}
export MANTIS_HUB_POSTGRES_POOL_TIMING=${samplePool ? 1 : 0}
exec ${directory}/mantis-hub serve -driver postgres -listen 127.0.0.1:0 -print-address -parent-stdin -web-dir ${directory}/web`;
    const child = spawn('ssh', [...options, '-T', peer, launch], {stdio: ['pipe', 'pipe', 'pipe']});
    const ended = once(child, 'exit');
    child.stdin.on('error', () => {});
    const out = createInterface({input: child.stdout});
    cleanup.push(async () => {
      child.stdin.end();
      const timer = setTimeout(() => child.kill('SIGKILL'), 6000);
      try { await ended; } finally { clearTimeout(timer); out.close(); }
    });
    let diagnostic = '';
    child.stderr.on('data', chunk => { diagnostic = (diagnostic + chunk).slice(-1500); });
    const ready = once(out, 'line', {signal: AbortSignal.timeout(15_000)});
    child.stdin.write(`${owner}\n${peerDatabase.href}\n`);
    const [address] = await Promise.race([ready, ended]);
    assert.match(String(address), /^127\.0\.0\.1:\d+$/, diagnostic);
    const localPort = await availableLocalPort();
    const forward = `127.0.0.1:${localPort}:${address}`;
    await sshControl('-O', 'forward', '-L', forward);
    cleanup.push(() => sshControl('-O', 'cancel', '-L', forward));
    const databaseTLS = directDSN ? await peerTLS(source, databasePeerAddress) : undefined;
    return { url: `http://127.0.0.1:${localPort}`, close, host_fingerprint: hostFingerprint, platform: platform[0], architecture: platform[1], databaseTLS };
  } catch (error) {
    try { await close(); } catch (cleanupError) { throw new AggregateError([error, cleanupError], 'Capacity peer setup failed'); }
    throw error;
  }
}
