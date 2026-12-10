// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import {execFileSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import test from 'node:test'
import {createSSHMembers, sshFixtureOptions} from './mongodb-ssh-members.mjs'

const peers = ['fixture-local-platform', 'fixture-other-platform']
const localPlatform = execFileSync('uname', ['-sm'], {encoding: 'utf8'}).trim().replace(/\s+/g, ' ')
const otherPlatform = localPlatform.startsWith('Darwin ') ? 'Linux x86_64' : 'Darwin arm64'

test('validates SSH socket and platform mappings', () => {
  const legacy = sshFixtureOptions([peers[0]], {MANTIS_MONGO_SSH_CONTROL_SOCKET: '/tmp/fixture-socket'})
  assert.equal(legacy.controlSockets.get(peers[0]), '/tmp/fixture-socket')
  assert.throws(() => sshFixtureOptions(peers, {MANTIS_MONGO_SSH_CONTROL_SOCKET: '/tmp/fixture-socket'}), /one SSH target/)
  assert.throws(() => sshFixtureOptions(peers, {MANTIS_MONGO_SSH_CONTROL_SOCKETS: '{"unlisted":"/tmp/socket"}'}), /match an SSH target/)
  assert.throws(() => sshFixtureOptions(peers, {MANTIS_MONGO_SSH_BINARIES: '{"Linux x86_64":false}'}), /must be paths/)
  assert.throws(() => sshFixtureOptions(peers, {MANTIS_MONGO_SSH_REMOTE_BINARIES: '{"unlisted":{"path":"/tmp/mongod","sha256":"invalid"}}'}),
    /must match an SSH target/)
  assert.throws(() => sshFixtureOptions(peers, {
    MANTIS_MONGO_SSH_REMOTE_BINARIES: JSON.stringify({[peers[0]]: {path: 'relative/mongod', sha256: 'a'.repeat(64)}}),
  }), /requires an absolute path and SHA-256/)
})

test('limits direct membership to isolated private endpoints', () => {
  const config = {MANTIS_MONGO_PRIVATE_HOSTS: '172.17.1.10,172.17.1.11,172.17.1.12', MANTIS_MONGO_PRIVATE_PORT: '27183'}
  assert.equal(sshFixtureOptions(peers, config).privatePort, 27183)
  assert.throws(() => sshFixtureOptions(peers.slice(0, 1), config), /two distinct SSH peers/)
  for (const addresses of ['172.17.1.10,172.17.1.10,172.17.1.12', '172.17.1.10,192.0.2.11,172.17.1.12']) {
    assert.throws(() => sshFixtureOptions(peers, {...config, MANTIS_MONGO_PRIVATE_HOSTS: addresses}), /distinct private IPv4/)
  }
  assert.throws(() => sshFixtureOptions(peers, {...config, MANTIS_MONGO_PRIVATE_PORT: '0'}), /isolated TCP port/)
})

function setup(t, testVersion) {
  const dir = mkdtempSync(join(tmpdir(), 'mantis-mongo-ssh-test.'))
  const log = join(dir, 'ssh.log')
  const savedPath = process.env.PATH
  const savedLog = process.env.SSH_FIXTURE_LOG
  t.after(() => {
    if (savedPath === undefined) delete process.env.PATH
    else process.env.PATH = savedPath
    if (savedLog === undefined) delete process.env.SSH_FIXTURE_LOG
    else process.env.SSH_FIXTURE_LOG = savedLog
    rmSync(dir, {recursive: true, force: true})
  })
  const localBinary = join(dir, 'local mongod')
  const otherBinary = join(dir, 'other mongod')
  const certificate = join(dir, 'fixture.pem')
  writeFileSync(localBinary, '#!/bin/sh\nprintf "db version v8.0.32\\n"\n', {mode: 0o700})
  writeFileSync(otherBinary, '#!/bin/sh\nprintf "db version v' + testVersion + '\\n"\n', {mode: 0o700})
  writeFileSync(certificate, 'fixture')
  writeFileSync(join(dir, 'ssh'), `#!/usr/bin/env node
const {appendFileSync} = require('node:fs');
const {spawnSync} = require('node:child_process');
const args = process.argv.slice(2);
appendFileSync(process.env.SSH_FIXTURE_LOG, JSON.stringify(args) + '\\n');
const remote = args.indexOf('-T');
if (remote < 0) process.exit(0);
const target = args[remote + 1];
const command = args[remote + 2];
if (command === 'uname -sm') {
  process.stdout.write(target === ${JSON.stringify(peers[0])} ? ${JSON.stringify(localPlatform)} : ${JSON.stringify(otherPlatform)});
} else if (command.includes('IOPlatformUUID')) {
  process.stdout.write(target);
} else {
  const run = spawnSync('/bin/sh', ['-c', command], {stdio: 'inherit'});
  process.exit(run.status ?? 1);
}
`, {mode: 0o700})
  process.env.SSH_FIXTURE_LOG = log
  process.env.PATH = dir + ':' + savedPath
  const options = sshFixtureOptions(peers, {
    MANTIS_MONGO_SSH_BINARIES: JSON.stringify({[otherPlatform]: otherBinary}),
    MANTIS_MONGO_SSH_CONTROL_SOCKETS: JSON.stringify({[peers[0]]: '/tmp/borrowed-fixture-socket'}),
  })
  return {localBinary, otherBinary, certificate, options, log}
}

test('stages each platform artifact and keeps a borrowed SSH connection open', t => {
  const {localBinary, certificate, options, log} = setup(t, '8.0.32')
  const fixture = createSSHMembers(peers, options)
  try {
    fixture.prepare([29001, 29002, 29003], localBinary, certificate, [certificate, certificate, certificate])
    const placement = fixture.placement()
    assert.deepEqual(placement.member_hosts, ['A', 'B', 'C'])
    assert.deepEqual(placement.member_platforms, [localPlatform, localPlatform, otherPlatform])
    assert.equal(placement.mongod_version, '8.0.32')
    assert.equal(new Set(Object.values(placement.host_fingerprints)).size, 3)
  } finally {
    fixture.close()
  }
  const calls = readFileSync(log, 'utf8').trim().split('\n').map(line => JSON.parse(line))
  assert.ok(calls.some(args => args.includes('check') && args.includes(peers[0])))
  assert.ok(calls.some(args => args.includes('exit') && args.includes(peers[1])))
  assert.ok(!calls.some(args => args.includes('exit') && args.includes(peers[0])))
})

test('rejects a different MongoDB release even when its transferred hash matches', t => {
  const {localBinary, certificate, options} = setup(t, '8.0.31')
  const fixture = createSSHMembers(peers, options)
  try {
    assert.throws(() => fixture.prepare([29001, 29002, 29003], localBinary, certificate, [certificate, certificate, certificate]),
      /must use the same release version/)
  } finally {
    fixture.close()
  }
})

test('copies a pinned remote MongoDB binary and rejects bytes that differ', t => {
  const {localBinary, otherBinary, certificate, options, log} = setup(t, '8.0.32')
  const correctHash = createHash('sha256').update(readFileSync(otherBinary)).digest('hex')
  for (const hash of [correctHash, '0'.repeat(64)]) {
    const remoteOptions = sshFixtureOptions(peers, {
      MANTIS_MONGO_SSH_REMOTE_BINARIES: JSON.stringify({[peers[1]]: {path: otherBinary, sha256: hash}}),
    })
    const fixture = createSSHMembers(peers, {...options, binaries: new Map(), remoteBinaries: remoteOptions.remoteBinaries})
    try {
      const prepare = () => fixture.prepare([29001, 29002, 29003], localBinary, certificate, [certificate, certificate, certificate])
      if (hash === correctHash) {
        prepare()
        assert.equal(fixture.placement().mongod_version, '8.0.32')
      } else {
        assert.throws(prepare, /staged MongoDB binary hash did not match/)
      }
    } finally {
      fixture.close()
    }
  }
  const calls = readFileSync(log, 'utf8').trim().split('\n').map(line => JSON.parse(line))
  const commands = calls.filter(args => args.includes('-T') && args.includes(peers[1])).map(args => args.at(-1))
  assert.ok(commands.some(command => command.includes('cp ') && command.includes(otherBinary)))
  assert.ok(commands.every(command => !command.includes('gzip -dc')))
})
