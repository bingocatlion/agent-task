// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { request } from 'node:https';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { promisify } from 'node:util';

assert.ok(process.argv[2], 'Pass a built mantis-hub binary');
const binary = resolve(process.argv[2]);
const api = '/api/hub/v1';
const token = () => randomBytes(32).toString('hex');
const postgresDSN = process.env.MANTIS_INGRESS_POSTGRES_DSN;
const exec = promisify(execFile);
if (postgresDSN) {
  const target = new URL(postgresDSN);
  assert.equal(target.hostname, '127.0.0.1');
  assert.equal(target.pathname, '/mantis_test_ingress');
  assert.equal(target.searchParams.get('sslmode'), 'verify-full');
}

async function hub(t, policy, { certificate, privateKey } = {}) {
  const folder = await mkdtemp(join(tmpdir(), 'mantis-ingress-'));
  const owner = token();
  const tenant = 'ingress-' + randomBytes(8).toString('hex');
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
  const database = postgresDSN ? ['-driver', 'postgres'] : ['-db', join(folder, 'hub.sqlite')];
  const tls = certificate ? ['-tls-cert', certificate, '-tls-key', privateKey] : [];
  const child = spawn(binary, ['serve', ...database, ...tls, '-listen', '127.0.0.1:0', '-print-address', '-parent-stdin'], {
    env: {
      ...env, MANTIS_OWNER_TOKEN: owner, MANTIS_HUB_POLICY: JSON.stringify(policy),
      ...(postgresDSN && { MANTIS_POSTGRES_DSN: postgresDSN, MANTIS_TENANT_ID: tenant }),
    },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  const exited = once(child, 'exit');
  const stdout = createInterface({ input: child.stdout });
  let logs = '';
  child.stderr.on('data', part => { logs += part.toString(); });
  t.after(async () => {
    child.stdin.end();
    stdout.close();
    const force = setTimeout(() => child.kill(), 5000);
    await exited;
    clearTimeout(force);
    await rm(folder, { recursive: true });
    assert.ok(!logs.includes(owner), 'server logs expose the Owner credential');
  });
  const [address] = await Promise.race([once(stdout, 'line', { signal: AbortSignal.timeout(10_000) }), exited]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/);
  const base = (certificate ? 'https://' : 'http://') + address;
  const call = (path, options = {}) => {
    const { bearer = owner, headers, ...rest } = options;
    return fetch(base + path, {
      ...rest,
      headers: { Connection: 'close', ...(bearer && { Authorization: 'Bearer ' + bearer }), ...headers },
    });
  };
  return { call, base, owner, logs: () => logs };
}

const payload = data => ({ method: 'POST', body: JSON.stringify(data), headers: { 'Content-Type': 'application/json' } });

async function expect429(response) {
  assert.equal(response.status, 429);
  assert.match(response.headers.get('Retry-After') || '', /^[1-9]\d*$/);
  assert.equal(response.headers.get('Cache-Control'), 'no-store');
  assert.equal((await response.json()).code, 'RATE_LIMITED');
}

test('Origin policy, media limits and secret-free request logs', async t => {
  const allowed = 'https://mantis-ui.example';
  const { call, base, logs } = await hub(t, { allowed_origins: [allowed] });
  const ping = payload({ jsonrpc: '2.0', id: 1, method: 'ping' });
  const rejected = await call('/mcp', {
    ...ping,
    headers: { ...ping.headers, Accept: 'application/json, text/event-stream', Origin: 'https://unlisted.example' },
  });
  assert.equal(rejected.status, 403, 'MCP accepted an unlisted origin');
  assert.equal(rejected.headers.get('Access-Control-Allow-Origin'), null);
  const preflight = await call(api + '/projects/demo/events/stream', {
    method: 'OPTIONS', bearer: '', headers: {
      Origin: allowed,
      'Access-Control-Request-Method': 'GET',
      'Access-Control-Request-Headers': 'authorization, last-event-id',
    },
  });
  assert.equal(preflight.status, 204);
  assert.equal(preflight.headers.get('Access-Control-Allow-Origin'), allowed);
  assert.match(preflight.headers.get('Vary'), /\bOrigin\b/);
  const allowedRequest = await call(api + '/whoami', { headers: { Origin: allowed } });
  assert.equal(allowedRequest.status, 200);
  assert.match(allowedRequest.headers.get('Access-Control-Expose-Headers'), /Retry-After/i);
  assert.equal(allowedRequest.headers.get('X-Content-Type-Options'), 'nosniff');
  const sameOrigin = await call(api + '/whoami', { headers: { Origin: base } });
  assert.equal(sameOrigin.status, 200);
  assert.equal(sameOrigin.headers.get('Access-Control-Allow-Origin'), base);
  assert.equal((await call(api + '/whoami', { headers: { Origin: 'null' } })).status, 403);
  const submitted = token();
  const unsupported = await call(api + '/projects', {
    method: 'POST', body: JSON.stringify({ id: submitted }), headers: {
      'Content-Type': 'text/plain',
      Cookie: 'session=' + submitted,
    },
  });
  assert.equal(unsupported.status, 415);
  const tooLarge = await call('/mcp', {
    method: 'POST',
    body: Readable.from([Buffer.alloc((4 << 20) + 1)]),
    duplex: 'half',
    headers: { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' },
  });
  assert.equal(tooLarge.status, 413);
  const oversizedRegistration = await call(api + '/agents/enroll', {
    ...payload({ code: submitted, name: 'x'.repeat(4 << 10) }),
    bearer: '',
  });
  assert.equal(oversizedRegistration.status, 413);
  assert.ok(!logs().includes(submitted), 'server logs include request content');
});

test('Shared Token budget limits REST and MCP and recovers with Retry-After', async t => {
  const { call } = await hub(t, { token: { rate: 1, burst: 1 } });
  assert.equal((await call(api + '/whoami')).status, 200);
  await expect429(await call('/mcp', {
    method: 'POST',
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'ping' }),
    headers: { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' },
  }));
  await delay(1100);
  assert.equal((await call(api + '/whoami')).status, 200);
});

test('Tenant and IP budgets cover anonymous registration and ignore forwarded IP claims', async t => {
  for (const dimension of ['tenant', 'ip']) {
    await t.test(dimension, async t => {
      const { call } = await hub(t, { [dimension]: { rate: 1, burst: 1 } });
      const first = await call(api + '/agents/registrations', {
        ...payload({ code: token(), proof: token(), name: 'Registration candidate' }),
        bearer: '',
        headers: { 'Content-Type': 'application/json', 'X-Forwarded-For': '192.0.2.4' },
      });
      assert.equal(first.status, 401);
      await expect429(await call(api + '/whoami', { headers: { 'X-Forwarded-For': '192.0.2.5' } }));
      assert.equal((await call('/healthz', { bearer: '' })).status, 200);
    });
  }
});

test('SSE quota releases on disconnect and keeps ordinary Hub requests available', async t => {
  const { call } = await hub(t, { token: { streams: 1 } });
  assert.equal((await call(api + '/projects', payload({ id: 'demo' }))).status, 200);
  const streamPath = api + '/projects/demo/events/stream';
  const abort = new AbortController();
  t.after(() => abort.abort());
  const open = await call(streamPath, { signal: abort.signal });
  assert.equal(open.status, 200);
  assert.match(open.headers.get('Content-Type'), /^text\/event-stream/);
  await expect429(await call(streamPath, { signal: AbortSignal.timeout(2000) }));
  assert.equal((await call(api + '/whoami')).status, 200);
  abort.abort();
  let reopened = false;
  for (let attempt = 0; attempt < 20; attempt++) {
    const retry = await call(streamPath, { signal: AbortSignal.timeout(2000) });
    if (retry.status === 200) {
      reopened = true;
      await retry.body.cancel();
      break;
    }
    await expect429(retry);
    await delay(50);
  }
  assert.ok(reopened, 'closed event stream kept its concurrent permit');
});

if (postgresDSN) {
  test('Quota for one PostgreSQL tenant leaves a second tenant in the same database available', async t => {
    const first = await hub(t, { tenant: { rate: 1, burst: 1 } });
    const second = await hub(t, { tenant: { rate: 1, burst: 1 } });
    assert.equal((await first.call(api + '/whoami')).status, 200);
    await expect429(await first.call(api + '/whoami'));
    assert.equal((await second.call(api + '/whoami')).status, 200);
  });
}

if (process.env.MANTIS_VERIFY_INGRESS_BROWSER === '1') {
  test('Chromium preflights an allowed UI origin and blocks an unlisted one', async t => {
    const createOrigin = async () => {
      const server = createServer((_, response) => {
        response.setHeader('Content-Type', 'text/html');
        response.end('<!doctype html><title>Hub Origin Fixture</title>');
      });
      t.after(() => server.close());
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      return 'http://127.0.0.1:' + server.address().port;
    };
    const allowlisted = await createOrigin();
    const unlisted = await createOrigin();
    const live = await hub(t, { allowed_origins: [allowlisted] });
    const { chromium } = await import('@playwright/test');
    const browser = await chromium.launch();
    t.after(() => browser.close());
    const page = await browser.newPage();
    for (const [origin, expected] of [[allowlisted, 200], [unlisted, 0]]) {
      await page.goto(origin);
      const status = await page.evaluate(async ({ target, owner }) => {
        try {
          const response = await fetch(target, { headers: { Authorization: 'Bearer ' + owner } });
          return response.status;
        } catch {
          return 0;
        }
      }, { target: live.base + api + '/whoami', owner: live.owner });
      assert.equal(status, expected);
    }
  });
}

test('Hub requires TLS on wildcard listeners and responds over verified TLS', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'mantis-ingress-tls-'));
  t.after(() => rm(folder, { recursive: true }));
  const db = join(folder, 'unused.sqlite');
  const owner = token();
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
  await assert.rejects(exec(binary, ['serve', '-db', db, '-listen', '0.0.0.0:0', '-print-address'], {
    env: { ...env, MANTIS_OWNER_TOKEN: owner }, timeout: 2000,
  }), error => error.code === 1 && error.stdout === '' && error.stderr.includes('require -tls-cert and -tls-key'));

  const config = join(folder, 'openssl.conf');
  const certificate = join(folder, 'test.crt');
  const privateKey = join(folder, 'test.key');
  await writeFile(config, '[req]\ndistinguished_name=subject\nx509_extensions=san\nprompt=no\n' +
    '[subject]\nCN=localhost\n[san]\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n');
  await exec('openssl', ['req', '-config', config, '-newkey', 'rsa:2048', '-nodes', '-x509',
    '-days', '1', '-keyout', privateKey, '-out', certificate], { timeout: 10000 });
  const live = await hub(t, {}, { certificate, privateKey });
  const ca = await readFile(certificate);
  const verified = await new Promise((resolve, reject) => {
    const req = request(live.base + api + '/whoami', {
      ca, minVersion: 'TLSv1.2', headers: { Origin: live.base, Authorization: 'Bearer ' + live.owner },
    }, response => {
      response.resume();
      resolve({ status: response.statusCode, headers: response.headers, protocol: response.socket.getProtocol() });
    });
    req.on('error', reject);
    req.end();
  });
  assert.equal(verified.status, 200);
  assert.equal(verified.headers['access-control-allow-origin'], live.base);
  assert.match(verified.protocol, /^TLSv1\.[23]$/);
});
