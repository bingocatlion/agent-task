// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHmac, randomBytes } from 'node:crypto'
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs'
import { isIPv4 } from 'node:net'
import { join, posix, resolve } from 'node:path'

function shellQuote(value) {
  return "'" + String(value).replaceAll("'", "'\\''") + "'"
}

const identifyHost = `case "$(uname -s)" in
  Darwin) ioreg -rd1 -c IOPlatformExpertDevice | awk -F '"' '/IOPlatformUUID/ {print $4; exit}' ;;
  Linux) cat /etc/machine-id ;;
  *) exit 1 ;;
esac`

const superviseMember = `
  ulimit -Sn 4096 || exit 1
  # Keep mongod independent of the command channel used to signal it.
  "$@" </dev/null &
  member=$!
  (
    while IFS= read -r signal; do
      case "$signal" in
        STOP|CONT) kill -"$signal" "$member" || break ;;
        *) break ;;
      esac
    done
    kill -CONT "$member" 2>/dev/null || :
    kill -TERM "$member" 2>/dev/null || :
  ) <&3 &
  controller=$!
  wait "$member"
  status=$?
  kill -TERM "$controller" 2>/dev/null || :
  wait "$controller" 2>/dev/null || :
  exit "$status"`

function parsePaths(raw, label) {
  if (raw === undefined) return new Map()
  const decoded = JSON.parse(raw)
  assert.ok(decoded && typeof decoded === 'object' && !Array.isArray(decoded), label + ' must be a JSON object')
  return new Map(Object.entries(decoded).map(([key, value]) => {
    assert.ok(typeof value === 'string' && value.trim() !== '', label + ' values must be paths')
    return [key, resolve(value)]
  }))
}

function platformName(value) {
  const normalized = value.trim().replace(/\s+/g, ' ')
  assert.match(normalized, /^(?:Darwin|Linux) [A-Za-z0-9_]+$/)
  return normalized
}

function mongoVersion(output) {
  const version = output.match(/^db version v([0-9]+\.[0-9]+\.[0-9]+)\r?$/m)?.[1]
  assert.ok(version, 'Expected the release version from mongod --version')
  return version
}

export function sshFixtureOptions(targets, env) {
  const controlSockets = parsePaths(env.MANTIS_MONGO_SSH_CONTROL_SOCKETS, 'SSH control sockets')
  const bins = parsePaths(env.MANTIS_MONGO_SSH_BINARIES, 'SSH platform binaries')
  const remoteBinaries = new Map()
  if (env.MANTIS_MONGO_SSH_REMOTE_BINARIES !== undefined) {
    const configured = JSON.parse(env.MANTIS_MONGO_SSH_REMOTE_BINARIES)
    assert.ok(configured && typeof configured === 'object' && !Array.isArray(configured),
      'SSH remote binaries must map targets to paths and hashes')
    for (const [target, binary] of Object.entries(configured)) {
      assert.ok(targets.includes(target), 'A remote binary must match an SSH target')
      assert.ok(binary && typeof binary.path === 'string' && posix.isAbsolute(binary.path) &&
        typeof binary.sha256 === 'string' && /^[a-f0-9]{64}$/.test(binary.sha256),
      'A remote binary requires an absolute path and SHA-256')
      remoteBinaries.set(target, binary)
    }
  }
  const legacy = env.MANTIS_MONGO_SSH_CONTROL_SOCKET
  if (legacy) {
    assert.equal(targets.length, 1, 'A single preconnected socket requires one SSH target')
    assert.equal(controlSockets.size, 0, 'Use either the single socket or the mapping')
    controlSockets.set(targets[0], resolve(legacy))
  }
  for (const target of controlSockets.keys()) {
    assert.ok(targets.includes(target), 'A configured socket must match an SSH target')
  }
  assert.ok(targets.length || bins.size === 0, 'SSH platform binaries require at least one SSH target')
  const binaries = new Map()
  for (const [platform, path] of bins) {
    const key = platformName(platform)
    assert.ok(!binaries.has(key), 'Platform binary mappings must be unique')
    binaries.set(key, path)
  }
  const privateHosts = env.MANTIS_MONGO_PRIVATE_HOSTS?.split(',') ?? []
  if (privateHosts.length) {
    assert.equal(targets.length, 2, 'Private placement requires two distinct SSH peers')
    assert.ok(privateHosts.length === 3 && new Set(privateHosts).size === 3 && privateHosts.every(host => {
      if (!isIPv4(host)) return false
      const [first, second] = host.split('.').map(Number)
      return first === 10 || (first === 172 && second >= 16 && second <= 31) || (first === 192 && second === 168)
    }), 'Supply three distinct private IPv4 addresses in host order')
  }
  const privatePort = env.MANTIS_MONGO_PRIVATE_PORT
  assert.ok(Boolean(privatePort) === Boolean(privateHosts.length) && (!privatePort || (/^\d+$/.test(privatePort) &&
    Number(privatePort) >= 1024 && Number(privatePort) <= 65535)), 'Private placement requires an isolated TCP port')
  return { controlSockets, binaries, remoteBinaries, privateHosts, privatePort: privatePort ? Number(privatePort) : undefined }
}

export function createSSHMembers(targets, {controlSockets, binaries, remoteBinaries = new Map(), privateHosts = []}) {
  assert.ok(targets.length === 1 || targets.length === 2, 'Provide one or two SSH targets')
  assert.equal(new Set(targets).size, targets.length, 'SSH targets must be distinct')
  for (const target of targets) {
    assert.match(target, /^(?:[\w.-]+@)?[a-zA-Z0-9][\w.-]*$/, 'Use an SSH hostname or configured alias')
  }
  const sockets = mkdtempSync('/tmp/mantis-mongo-ssh-')
  const hosts = ['A', 'B', targets.length === 1 ? 'B' : 'C']
  const fingerprintKey = randomBytes(32)
  const fingerprints = new Map()
  function recordHost(label, rawIdentity) {
    const identity = rawIdentity.trim().toLowerCase()
    assert.ok(identity, 'Host identity is unavailable')
    const fingerprint = createHmac('sha256', fingerprintKey).update(identity).digest('hex')
    assert.ok(![...fingerprints.values()].includes(fingerprint), 'SSH peers must be distinct hosts')
    fingerprints.set(label, fingerprint)
  }
  const peers = targets.map((target, index) => ({
    label: hosts[index + 1], target,
    socket: controlSockets.get(target) ?? join(sockets, String(index)),
  }))
  const interfaceAddresses = 'ip -o -4 addr show scope global'
  const verifyAddress = (network, expected, platform) => {
    assert.ok(platform.startsWith('Linux ') && network.trim().split('\n').some(line => line.trim().split(/\s+/)[3]?.split('/')[0] === expected),
      'The expected private IPv4 address is missing from the MongoDB host')
  }
  const platforms = new Map()
  let version
  const forwards = []
  const ssh = (peer, args, options) => execFileSync('ssh', ['-S', peer.socket, '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes', ...args, peer.target], { encoding: 'utf8', timeout: 10_000, ...options })
  const remoteArgs = (peer, command) => ['-S', peer.socket, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ProxyCommand=false',
    '-T', peer.target, command]
  const remote = (peer, command, options) => execFileSync('ssh', remoteArgs(peer, command),
    { encoding: 'utf8', timeout: 10_000, ...options })
  const forward = (peer, kind, port) => {
    const spec = `127.0.0.1:${port}:127.0.0.1:${port}`
    ssh(peer, ['-O', 'forward', '-o', 'ExitOnForwardFailure=yes', kind, spec])
    forwards.push({peer, kind, spec})
  }
  return {
    placement() {
      assert.equal(fingerprints.size, peers.length + 1, 'Host identities must be verified before reporting placement')
      return {
        member_hosts: hosts,
        hub_hosts: ['A', 'A'],
        host_fingerprints: Object.fromEntries(fingerprints),
        member_platforms: hosts.map(host => platforms.get(host)),
        mongod_version: version,
        interhost_transport: privateHosts.length ? 'direct-private-mongodb-tls' : 'ssh-loopback-and-mongodb-tls',
      }
    },
    prepare(ports, mongod, ca, certificates) {
      const localPlatform = platformName(execFileSync('uname', ['-sm'], {encoding: 'utf8'}))
      version = mongoVersion(execFileSync(mongod, ['--version'], {encoding: 'utf8', timeout: 10_000}))
      platforms.set('A', localPlatform)
      recordHost('A', execFileSync('sh', ['-c', identifyHost], {encoding: 'utf8'}))
      if (privateHosts.length) verifyAddress(execFileSync('sh', ['-c', interfaceAddresses], {encoding: 'utf8'}), privateHosts[0], localPlatform)
      const checksum = 'if command -v shasum >/dev/null 2>&1; then shasum -a 256; else sha256sum; fi'
      const artifacts = new Map()
      function artifactFor(platform) {
        if (artifacts.has(platform)) return artifacts.get(platform)
        const source = platform === localPlatform ? mongod : binaries.get(platform)
        assert.ok(source, 'Configure a mongod binary for ' + platform)
        const hash = execFileSync('sh', ['-c', '(' + checksum + ') < "$1"', 'checksum', source],
          {encoding: 'utf8', timeout: 15_000}).trim().split(/\s+/)[0]
        assert.match(hash, /^[a-f0-9]{64}$/)
        const compressed = join(sockets, 'mongod-' + artifacts.size + '.gz')
        const output = openSync(compressed, 'wx', 0o600)
        try {
          execFileSync('gzip', ['-6', '-c', source], {stdio: ['ignore', output, 'inherit'], timeout: 60_000})
        } finally {
          closeSync(output)
        }
        const artifact = {compressed, hash}
        artifacts.set(platform, artifact)
        return artifact
      }
      for (const [index, peer] of peers.entries()) {
        if (controlSockets.has(peer.target)) {
          ssh(peer, ['-O', 'check'], {stdio: 'ignore'})
        } else {
          ssh(peer, ['-M', '-fNT', '-o', 'ControlPersist=no', '-o', 'ConnectTimeout=5'])
          peer.ownsSocket = true
        }
        const platform = platformName(remote(peer, 'uname -sm'))
        platforms.set(peer.label, platform)
        recordHost(peer.label, remote(peer, identifyHost))
        if (privateHosts.length) verifyAddress(remote(peer, interfaceAddresses), privateHosts[index + 1], platform)
        const directory = remote(peer, 'mktemp -d /tmp/mantis-mongo-peer.XXXXXX').trim()
        assert.match(directory, /^\/tmp\/mantis-mongo-peer\.[a-zA-Z0-9]+$/)
        peer.directory = directory
        const stagedBinary = directory + '/mongod'
        const existing = remoteBinaries.get(peer.target)
        let expectedHash
        if (existing) {
          remote(peer, `umask 077; cp ${shellQuote(existing.path)} ${stagedBinary}`)
          expectedHash = existing.sha256
        } else {
          const artifact = artifactFor(platform)
          const fd = openSync(artifact.compressed, 'r')
          try {
            remote(peer, `umask 077; gzip -dc > ${stagedBinary}`,
              { stdio: [fd, 'pipe', 'pipe'], timeout: 240_000 })
          } finally {
            closeSync(fd)
          }
          expectedHash = artifact.hash
        }
        const remoteHash = remote(peer, `(${checksum}) < ${stagedBinary}`).trim().split(/\s+/)[0]
        assert.equal(remoteHash, expectedHash, 'The staged MongoDB binary hash did not match')
        assert.equal(mongoVersion(remote(peer, `chmod 700 ${stagedBinary} && ${stagedBinary} --version`)), version,
          'The MongoDB members must use the same release version')
        remote(peer, `umask 077; cat > ${directory}/ca.pem`, { input: readFileSync(ca) })
        for (const [id, label] of hosts.entries()) {
          if (label !== peer.label) continue
          remote(peer, `umask 077; mkdir ${directory}/member-${id} && cat > ${directory}/member-${id}.pem`,
            { input: readFileSync(certificates[id]) })
          if (!privateHosts.length) forward(peer, '-L', ports[id])
        }
      }
      if (privateHosts.length) return
      for (const peer of peers) {
        for (const [id, label] of hosts.entries()) {
          if (label !== peer.label) forward(peer, '-R', ports[id])
        }
      }
    },
    start(id, args, paths, startProcess) {
      const peer = peers.find(item => item.label === hosts[id])
      const directory = peer.directory
      const member = `${directory}/member-${id}`
      const mapped = new Map([[paths.member, member], [paths.member + '/mongod.log', member + '/mongod.log'],
        [paths.ca, directory + '/ca.pem'], [paths.certificate, member + '.pem']])
      const command = 'sh -c ' + [superviseMember, 'mantis-member', directory + '/mongod',
        ...args.map(arg => mapped.get(arg) ?? arg)].map(shellQuote).join(' ') + ' 3<&0'
      const process = startProcess('ssh', remoteArgs(peer, command), { stdio: ['pipe', 'inherit', 'inherit'] })
      return {...process, signal: signal => process.child.stdin.write(signal.slice(3) + '\n')}
    },
    close() {
      const failures = []
      function cleanup(action) {
        try { action() } catch (error) { failures.push(error) }
      }
      for (const {peer, kind, spec} of forwards.reverse()) cleanup(() => ssh(peer, ['-O', 'cancel', kind, spec]))
      for (const peer of peers) {
        if (peer.directory) cleanup(() => remote(peer, 'rm -rf -- ' + shellQuote(peer.directory)))
        if (peer.ownsSocket) cleanup(() => ssh(peer, ['-O', 'exit']))
      }
      rmSync(sockets, { recursive: true, force: true })
      if (failures.length) throw new AggregateError(failures, 'MongoDB SSH fixture cleanup failed')
    },
  }
}
