// SPDX-License-Identifier: GPL-3.0-only

import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { constants } from 'node:fs';
import { access, lstat, mkdir, readFile, readdir, realpath, rename, symlink, unlink, writeFile } from 'node:fs/promises';
import { basename, dirname, join, relative, resolve, sep } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';

const help = `Usage: node e2e/mantis/execution-scylladb-capacity-fixture.mjs \\
  --api http://127.0.0.1:PORT_A [--observer http://127.0.0.1:PORT_B] \\
  --runner /path/to/agentflow-runner --state-dir /tmp/private-fixture-directory \\
  [--profile scylladb-macos|scylladb-linux|mysql-linux|mongodb-macos|mongodb-linux]

Use a dedicated API with authentication required and signup enabled. Leave this
command running to keep the native Runner online. fixture.json is private and
contains a temporary bearer token. Copy only public receipts to evidence.`;

export function nativeRunnerProfile(name, platform = process.platform) {
  if ((name === 'scylladb-macos' && platform === 'darwin') ||
      (name === 'scylladb-linux' && platform === 'linux')) {
    const executable = platform === 'linux' ? 'bwrap' : 'sandbox-exec';
    return { executable, executablePath: `/usr/bin/${executable}`,
      prefix: 'capacity-rf3', projectName: 'ScyllaDB RF3 capacity fixture', proof: 'scylladb-capacity-runner-proof' };
  }
  if (name === 'mysql-linux' && platform === 'linux') {
    return { executable: 'bwrap', executablePath: '/usr/bin/bwrap',
      prefix: 'capacity-mysql', projectName: 'MySQL capacity fixture', proof: 'mysql-capacity-runner-proof' };
  }
  if ((name === 'mongodb-macos' && platform === 'darwin') ||
      (name === 'mongodb-linux' && platform === 'linux')) {
    const executable = platform === 'linux' ? 'bwrap' : 'sandbox-exec';
    return { executable, executablePath: `/usr/bin/${executable}`,
      prefix: 'capacity-mongodb', projectName: 'MongoDB RF3 capacity fixture', proof: 'mongodb-capacity-runner-proof' };
  }
  throw new Error('The native Runner profile must match its host (scylladb-macos, scylladb-linux, mysql-linux, mongodb-macos or mongodb-linux)');
}

function loopbackOrigin(text, flag) {
  const url = URL.parse(text ?? '');
  if (!url || !['http:', 'https:'].includes(url.protocol) ||
      !['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname) ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash) {
    throw new Error(`${flag} requires a loopback origin`);
  }
  return url.origin;
}

async function privateDirectory(path) {
  const resolved = resolve(path);
  const root = join(await realpath(dirname(resolved)), basename(resolved));
  const repo = await realpath(fileURLToPath(new URL('../../', import.meta.url)));
  const repoRelative = relative(repo, root);
  if (repoRelative !== '..' && !repoRelative.startsWith(`..${sep}`)) {
    throw new Error('Put fixture state outside the repository');
  }
  await mkdir(root, { mode: 0o700 }).catch(error => {
    if (error.code !== 'EEXIST') throw error;
  });
  const info = await lstat(root);
  if (!info.isDirectory() || info.uid !== process.getuid() || (info.mode & 0o077) !== 0 || (await readdir(root)).length !== 0) {
    throw new Error('Fixture state must use a new or empty owner-only directory');
  }
  return root;
}

async function apiCall(origin, method, path, { body, auth, signal, status = 200 } = {}) {
  const headers = { Origin: origin, Accept: 'application/json', ...auth };
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const timeout = AbortSignal.timeout(5000);
  let response;
  try {
    response = await fetch(origin + path, { method, headers, body: JSON.stringify(body), redirect: 'error',
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout });
  } catch {
    throw new Error(`${method} ${path} did not receive an API response`);
  }
  if (response.status !== status) {
    await response.body?.cancel();
    throw new Error(`${method} ${path} returned HTTP ${response.status}, expected ${status}`);
  }
  try {
    return { data: await response.json(), cookies: response.headers.getSetCookie() };
  } catch {
    throw new Error(`${method} ${path} did not return a JSON receipt`);
  }
}

export async function revokeFixtureToken(origins, tokenID, auth, {
  signal = AbortSignal.timeout(20_000), call = apiCall,
} = {}) {
  for (;;) {
    for (const origin of new Set(origins)) {
      if (signal.aborted) return false;
      try {
        await call(origin, 'DELETE', `/api/auth/tokens/${tokenID}`, { auth, signal });
        return true;
      } catch {
        // The API may still be regaining quorum. Never record a revocation
        // before receiving the authenticated DELETE receipt.
      }
    }
    try {
      await delay(500, undefined, { signal });
    } catch (error) {
      if (!signal.aborted) throw error;
      return false;
    }
  }
}

function launchRunner({ binary, root, bin, api, bindingCode, name }) {
  const statePath = join(root, 'runner.json');
  const child = spawn(binary, ['-parent-stdin', '-server', api, '-name', name, '-state', statePath,
    '-workspace', join(root, 'workspace'), '-heartbeat', '1s', '-long-poll', '2s', '-auto-update=false'], {
    cwd: root,
    env: { PATH: bin, HOME: join(root, 'home'), TMPDIR: join(root, 'tmp'), AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN: bindingCode },
    stdio: ['pipe', 'ignore', 'ignore'],
  });
  child.stdin.on('error', () => {});
  let result;
  let spawnFailed = false;
  child.once('error', () => { spawnFailed = true; });
  const closed = new Promise(resolveClose => child.once('close', (code, signal) => {
    result = spawnFailed ? 'failed to start' : `exited (${signal ?? code})`;
    resolveClose(result);
  }));
  return { statePath, closed, get result() { return result; }, async stop() {
    if (result) return;
    child.stdin.end();
    const fallback = setTimeout(() => child.kill('SIGKILL'), 5000);
    try { await closed; } finally { clearTimeout(fallback); }
  } };
}

async function waitForRunner(runner, call, ownerID, signal) {
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(60_000)]);
  while (!deadline.aborted) {
    if (runner.result) throw new Error(`Native Runner ${runner.result}`);
    let state;
    try {
      state = JSON.parse(await readFile(runner.statePath, 'utf8'));
    } catch (error) {
      if (error.code !== 'ENOENT') throw new Error('Could not read native Runner state');
    }
    if (/^[a-zA-Z0-9_-]{1,128}$/.test(state?.runnerId ?? '')) {
      const list = await call('GET', '/api/runners?mine=1');
      const ready = list.find(entry => entry.id === state.runnerId && entry.ownerUserId === ownerID &&
        entry.status === 'online' && entry.nativeSandboxAvailable);
      if (ready) return ready.id;
    }
    await delay(250, undefined, { signal: deadline }).catch(error => {
      if (!deadline.aborted) throw error;
    });
  }
  throw new Error('Native Runner did not become ready with its isolated sandbox');
}

async function main() {
  const { values } = parseArgs({ options: {
    help: { type: 'boolean' }, api: { type: 'string' }, observer: { type: 'string' },
    runner: { type: 'string' }, 'state-dir': { type: 'string' },
    profile: { type: 'string', default: 'scylladb-macos' },
  } });
  if (values.help) {
    console.log(help);
    return;
  }
  if (!values.runner || !values['state-dir']) {
    throw new Error(`A native Runner binary and private state directory are required.\n${help}`);
  }
  const profile = nativeRunnerProfile(values.profile);
  const api = loopbackOrigin(values.api, '--api');
  const observer = values.observer ? loopbackOrigin(values.observer, '--observer') : api;
  const binary = await realpath(values.runner);
  const executables = { sh: '/bin/sh', [profile.executable]: profile.executablePath };
  await Promise.all([binary, ...Object.values(executables)].map(path => access(path, constants.X_OK)));
  const root = await privateDirectory(values['state-dir']);
  const bin = join(root, 'bin');
  await Promise.all([bin, join(root, 'home'), join(root, 'tmp')].map(path => mkdir(path, { mode: 0o700 })));
  await Promise.all(Object.entries(executables).map(([name, path]) => symlink(path, join(bin, name))));

  const shutdown = new AbortController();
  const stop = () => shutdown.abort();
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  const signal = shutdown.signal;
  const suffix = randomBytes(8).toString('hex');
  const project = `${profile.prefix}-${suffix}`;
  const { proof } = profile;
  const workflow = `${project}-flow`;
  const sandbox = `${project}-native`;
  const config = join(root, 'fixture.json');
  const pending = join(root, '.fixture.json');
  let runner, tokenID, auth;
  try {
    await apiCall(api, 'GET', '/api/runs', { signal, status: 401 });
    const register = login => apiCall(api, 'POST', '/api/auth/register', {
      body: { login, password: randomBytes(24).toString('hex') }, signal,
    });
    let signup = await register(`${project}-owner`);
    // A fresh keyspace can grant the first registered account platform administration.
    if (signup.data.user?.isPlatformAdmin) signup = await register(`${project}-project-owner`);
    const ownerID = signup.data.user?.id;
    const cookie = signup.cookies.find(value => value.startsWith('agentflow_user='))?.split(';', 1)[0];
    if (!Number.isSafeInteger(ownerID) || ownerID <= 0 || !cookie || signup.data.user?.isPlatformAdmin) {
      throw new Error('Registration did not issue a regular project owner session');
    }
    auth = { Cookie: cookie };
    const call = async (method, path, body) => (await apiCall(api, method, path, { body, auth, signal })).data;
    await call('PUT', '/api/projects', { id: project, name: profile.projectName, ownerId: ownerID });
    await call('PUT', '/api/sandboxes', { id: sandbox, name: 'Native capacity sandbox', projectId: project, driver: 'native' });
    await call('PUT', '/api/workflows', { id: workflow, name: 'Native capacity proof', projectId: project, sandboxProfileId: sandbox,
      nodes: [{ id: 'proof', name: 'Print proof', type: 'script', scriptLanguage: 'shell', maxAttempts: 1,
        script: `printf '%s\\n' '${proof}'` }], edges: [] });
    await call('POST', `/api/workflows/${workflow}/publish`);
    const binding = await call('POST', '/api/runners/bind-codes', {});
    if (typeof binding.code !== 'string' || !binding.code) throw new Error('The API did not issue a Runner binding code');
    runner = launchRunner({ binary, root, bin, api, bindingCode: binding.code, name: project });
    const runnerID = await waitForRunner(runner, call, ownerID, signal);
    await call('PUT', `/api/runners/${runnerID}/shared-projects`, { projectIds: [project] });
    const issued = await apiCall(api, 'POST', '/api/auth/tokens', { body: { name: project, expiresInDays: 1 }, auth, signal, status: 201 });
    tokenID = issued.data.metadata?.id;
    const token = issued.data.token;
    if (!/^tok-[a-zA-Z0-9_-]+$/.test(tokenID ?? '') || !/^afp_[a-zA-Z0-9_-]+$/.test(token ?? '')) {
      throw new Error('The API did not issue a fixture bearer token');
    }
    const visible = await apiCall(observer, 'GET', `/api/runners?projectId=${project}`, { auth: { Authorization: `Bearer ${token}` }, signal });
    if (!visible.data.some(entry => entry.id === runnerID && entry.status === 'online' && entry.sharedProjectIds?.includes(project))) {
      throw new Error('The observer did not read the original Runner project grant');
    }

    const coordinates = { api, observer, project, workflow, runner: runnerID, proof };
    await writeFile(pending, JSON.stringify({ ...coordinates, token }) + '\n', { flag: 'wx', mode: 0o600 });
    await rename(pending, config);
    console.log(JSON.stringify({ ...coordinates, config }));
    if (!signal.aborted) {
      const unexpectedExit = await Promise.race([runner.closed, once(signal, 'abort').then(() => null)]);
      if (unexpectedExit) throw new Error(`Native Runner ${unexpectedExit}`);
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  } finally {
    const removeSecret = path => unlink(path).catch(error => {
      if (error.code !== 'ENOENT') console.error(`Could not remove private ${basename(path)} before exit`);
    });
    await Promise.all([removeSecret(config), removeSecret(pending)]);
    await runner?.stop();
    if (runner) await removeSecret(runner.statePath);
    const hasToken = /^tok-[a-zA-Z0-9_-]+$/.test(tokenID ?? '');
    const credentialRevoked = hasToken && await revokeFixtureToken([observer, api], tokenID, auth);
    if (values.profile === 'mysql-linux' || values.profile === 'scylladb-linux' || values.profile.startsWith('mongodb-')) {
      await writeFile(join(root, 'cleanup.json'), JSON.stringify({
        runnerExit: runner?.result ?? null, credentialRevoked,
      }) + '\n', { flag: 'wx', mode: 0o600 });
    }
    process.removeListener('SIGTERM', stop);
    process.removeListener('SIGINT', stop);
    if (hasToken && !credentialRevoked) {
      console.error('Could not revoke the fixture bearer token before exit');
      process.exitCode = 1;
    }
  }
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  await main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
