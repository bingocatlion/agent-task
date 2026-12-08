// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync } from 'node:fs'
import { join } from 'node:path'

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

export function createSSHMembers(targets, controlSocket) {
  assert.ok(targets.length === 1 || targets.length === 2, 'Provide one or two SSH targets')
  assert.equal(new Set(targets).size, targets.length, 'SSH targets must be distinct')
  assert.ok(!controlSocket || targets.length === 1, 'A preconnected socket requires one SSH target')
  for (const target of targets) {
    assert.match(target, /^(?:[\w.-]+@)?[a-zA-Z0-9][\w.-]*$/, 'Use an SSH hostname or configured alias')
  }
  const sockets = mkdtempSync('/tmp/mantis-mongo-ssh-')
  const hosts = ['A', 'B', targets.length === 1 ? 'B' : 'C']
  const peers = targets.map((target, index) => ({
    label: hosts[index + 1], target, socket: controlSocket || join(sockets, String(index)),
  }))
  const forwards = []
  const ssh = (peer, args, options) => execFileSync('ssh', ['-S', peer.socket, '-o', 'BatchMode=yes',
    '-o', 'StrictHostKeyChecking=yes', ...args, peer.target], { encoding: 'utf8', timeout: 10_000, ...options })
  const remoteArgs = (peer, command) => ['-S', peer.socket, '-o', 'BatchMode=yes', '-o', 'ProxyCommand=false',
    '-T', peer.target, command]
  const remote = (peer, command, options) => execFileSync('ssh', remoteArgs(peer, command),
    { encoding: 'utf8', timeout: 10_000, ...options })
  const forward = (peer, kind, port) => {
    const spec = `127.0.0.1:${port}:127.0.0.1:${port}`
    ssh(peer, ['-O', 'forward', '-o', 'ExitOnForwardFailure=yes', kind, spec])
    forwards.push({peer, kind, spec})
  }
  return {
    hosts,
    prepare(ports, mongod, ca, certificates) {
      const platform = execFileSync('uname', ['-sm'], { encoding: 'utf8' }).trim()
      const identities = new Set([execFileSync('sh', ['-c', identifyHost], { encoding: 'utf8' }).trim()])
      assert.ok(!identities.has(''), 'Local host identity is unavailable')
      for (const peer of peers) {
        if (!controlSocket) {
          ssh(peer, ['-M', '-fNT', '-o', 'ControlPersist=no', '-o', 'ConnectTimeout=5'])
          peer.ownsSocket = true
        }
        assert.equal(remote(peer, 'uname -sm').trim(), platform, 'All members must run on the same platform')
        const identity = remote(peer, identifyHost).trim()
        assert.ok(identity && !identities.has(identity), 'SSH peers must be distinct hosts')
        identities.add(identity)
        const directory = remote(peer, 'mktemp -d /tmp/mantis-mongo-peer.XXXXXX').trim()
        assert.match(directory, /^\/tmp\/mantis-mongo-peer\.[a-zA-Z0-9]+$/)
        peer.directory = directory
        const fd = openSync(mongod, 'r')
        try {
          remote(peer, `umask 077; cat > ${directory}/mongod && chmod 700 ${directory}/mongod`,
            { stdio: [fd, 'pipe', 'pipe'], timeout: 90_000 })
        } finally {
          closeSync(fd)
        }
        remote(peer, `umask 077; cat > ${directory}/ca.pem`, { input: readFileSync(ca) })
        for (const [id, label] of hosts.entries()) {
          if (label !== peer.label) continue
          remote(peer, `umask 077; mkdir ${directory}/member-${id} && cat > ${directory}/member-${id}.pem`,
            { input: readFileSync(certificates[id]) })
          forward(peer, '-L', ports[id])
        }
      }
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
