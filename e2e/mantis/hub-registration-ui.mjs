// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { chromium, expect } from '@playwright/test';
import { verifyKnowledgeCredentialUI } from './hub-resource-permission-ui.mjs';

const [binary, web] = process.argv.slice(2).map(path => resolve(path));
assert.ok(binary && web, 'Pass the Hub binary and Hub Web build paths');
const run = promisify(execFile);
const location = await mkdtemp(join(tmpdir(), 'mantis-registration-ui-'));
const owner = randomBytes(32).toString('hex');
const proof = randomBytes(32).toString('hex');
const keyFile = join(location, 'content-keys.json');
await writeFile(keyFile, JSON.stringify({ active: 'browser-fixture', keys: { 'browser-fixture': randomBytes(32).toString('base64') } }),
  { flag: 'wx', mode: 0o600 });
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('MANTIS_')));
const postgresDSN = process.env.MANTIS_REGISTRATION_POSTGRES_DSN;
if (postgresDSN) {
  const target = new URL(postgresDSN);
  assert.equal(target.hostname, '127.0.0.1');
  assert.equal(target.pathname, '/mantis_test_registration_web');
  assert.equal(target.searchParams.get('sslmode'), 'verify-full');
}
const databaseArgs = postgresDSN ? ['-driver', 'postgres'] : ['-db', join(location, 'hub.sqlite')];
const hub = spawn(binary, ['serve', ...databaseArgs, '-listen', '127.0.0.1:0',
  '-print-address', '-web-dir', web, '-parent-stdin'], {
  env: { ...env, MANTIS_OWNER_TOKEN: owner, MANTIS_CONTENT_KEY_FILE: keyFile, ...(postgresDSN && {
    MANTIS_POSTGRES_DSN: postgresDSN, MANTIS_TENANT_ID: 'registration-web',
  }) },
  stdio: ['pipe', 'pipe', 'ignore'],
});
const ended = once(hub, 'exit');
const lines = createInterface({ input: hub.stdout });
let browser;
try {
  const [address] = await Promise.race([once(lines, 'line', { signal: AbortSignal.timeout(10_000) }), ended]);
  assert.match(String(address), /^127\.0\.0\.1:\d+$/);
  const base = 'http://' + address;
  async function command(argv, variables = {}) {
    const { stdout } = await run(binary, [...argv, '-url', base], { env: { ...env, ...variables }, timeout: 8000 });
    return JSON.parse(stdout);
  }
  await command(['project', '-project', 'demo'], { MANTIS_OWNER_TOKEN: owner });
  await command(['project', '-project', 'team-review'], { MANTIS_OWNER_TOKEN: owner });
  const observer = await command(['agent', '-project', 'demo', '-scope', 'read', '-name', 'Observer'], { MANTIS_OWNER_TOKEN: owner });
  browser = await chromium.launch();
  const admin = await browser.newPage();
  const reader = await browser.newPage({ viewport: { width: 390, height: 844 } });
  for (const [page, credential] of [[admin, owner], [reader, observer.token]]) {
    await page.goto(base + '/#/hub/agents');
    await page.getByLabel('访问 Token').fill(credential);
    await page.getByRole('button', { name: '连接', exact: true }).click();
    await expect(page.getByRole('tab', { name: 'Agent', exact: true })).toBeVisible();
  }
  await expect(reader.getByRole('button', { name: '注册审批' })).toHaveCount(0);
  const openRegistration = () => admin.getByRole('button', { name: '注册审批', exact: true }).click({ timeout: 5000 });
  const connectAdminPage = async credential => {
    await admin.getByLabel('访问 Token').fill(credential);
    await admin.getByRole('button', { name: '连接', exact: true }).click();
    await expect(admin.getByRole('tab', { name: 'Agent', exact: true })).toBeVisible();
  };
  const selectProject = async project => {
    await admin.getByRole('combobox', { name: '项目', exact: true }).click();
    await admin.getByRole('option', { name: project, exact: true }).click();
  };
  const journal = () => admin.evaluate(() => Object.keys(sessionStorage)
    .filter(key => key.startsWith('mantis.hub.registration-write.v1:'))
    .map(key => JSON.parse(sessionStorage.getItem(key))));
  const events = async kind => {
    const response = await fetch(base + '/api/hub/v1/projects/demo/events?after=0', { headers: { Authorization: 'Bearer ' + owner } });
    assert.equal(response.status, 200);
    return (await response.json()).items.filter(event => event.kind === kind);
  };
  await openRegistration();
  const dialog = admin.getByRole('dialog', { name: 'Agent 注册审批' });
  const retryInvite = dialog.getByRole('button', { name: '取回原注册码', exact: true });
  const retryDecision = dialog.getByRole('button', { name: '重试原审批', exact: true });
  const issuanceURL = base + '/api/hub/v1/agents/enrollment/approval';
  const beforeInvites = (await events('enrollment_issued')).length;
  const issuanceKeys = [];
  let committedInvite;
  await admin.route(issuanceURL, async route => {
    issuanceKeys.push(route.request().postDataJSON().request_id);
    if (issuanceKeys.length === 1) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      committedInvite = await committed.json();
      await route.abort('failed');
    } else if (issuanceKeys.length === 2) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      await route.fulfill({ response: committed, json: {} });
    } else {
      await route.continue();
    }
  });
  await dialog.getByRole('button', { name: '生成注册码', exact: true }).click();
  await expect(dialog.getByText('The connection to the API failed.', { exact: true })).toBeVisible();
  await admin.reload();
  await connectAdminPage(observer.token);
  await expect(admin.getByRole('button', { name: '注册审批', exact: true })).toHaveCount(0);
  await admin.getByRole('button', { name: '退出', exact: true }).click();
  await connectAdminPage(owner);
  await selectProject('team-review');
  await openRegistration();
  await expect(retryInvite).toHaveCount(0);
  await dialog.getByRole('button', { name: '关闭', exact: true }).click();
  await selectProject('demo');
  await openRegistration();
  await expect(retryInvite).toBeEnabled();
  assert.equal(issuanceKeys.length, 1, 'Reload, reconnect or project change resubmitted an invitation');
  assert.deepEqual(await journal(), [{ kind: 'invite', requestId: issuanceKeys[0], scope: 'write' }]);
  await retryInvite.click();
  await expect(dialog.getByText('注册码应答不完整。', { exact: true })).toBeVisible();
  await retryInvite.click();
  await expect(dialog.getByLabel('一次性注册码')).toBeVisible();
  assert.match(issuanceKeys[0], /^registration-[a-f0-9]{32}$/);
  assert.deepEqual(issuanceKeys, [issuanceKeys[0], issuanceKeys[0], issuanceKeys[0]]);
  assert.deepEqual(await journal(), []);
  assert.equal((await events('enrollment_issued')).length, beforeInvites + 1);
  assert.ok((await dialog.getByLabel('一次性注册码').inputValue()) === committedInvite.code);
  const cliInvitation = await command(['enrollment', '-project', 'demo', '-require-approval',
    '-registration-request-id', issuanceKeys[0]], { MANTIS_OWNER_TOKEN: owner });
  assert.ok(cliInvitation.code === committedInvite.code && cliInvitation.expires_at === committedInvite.expires_at,
    'CLI recovered a different invitation after the browser lost its response');
  await admin.unroute(issuanceURL);
  let previousCode = committedInvite.code;
  const invite = async () => {
    await dialog.getByRole('button', { name: '生成注册码', exact: true }).click();
    const code = dialog.getByLabel('一次性注册码');
    await expect(code).toHaveValue(/^enroll_/);
    await expect(code).not.toHaveValue(previousCode);
    previousCode = await code.inputValue();
    return previousCode;
  };
  const begin = async name => {
    const requestId = randomBytes(16).toString('hex');
    const args = ['register', '-name', name, '-registration-request-id', requestId];
    const variables = { MANTIS_ENROLL_CODE: await invite(), MANTIS_REGISTRATION_PROOF: proof };
    const registration = await command(args, variables);
    assert.deepEqual(Object.keys(registration), ['registration_id']);
    assert.deepEqual(await command(args, variables), registration);
    return registration.registration_id;
  };
  const id = await begin('CLI applicant');
  const row = dialog.getByRole('article', { name: 'CLI applicant' });
  await expect(row.getByText('待批准', { exact: true })).toBeVisible();
  const inboxURL = base + '/api/hub/v1/projects/demo/registrations';
  const decisionURL = inboxURL + '/' + id + '/decision';
  const sentKeys = [];
  const claimArgs = ['registration-claim', '-id', id, '-registration-request-id', randomBytes(16).toString('hex')];
  await admin.route(decisionURL, async route => {
    sentKeys.push(route.request().postDataJSON().request_id);
    if (sentKeys.length === 1) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      assert.equal((await committed.json()).state, 'approved');
      await route.abort('failed');
    } else {
      await route.continue();
    }
  });
  await row.getByRole('button', { name: '批准', exact: true }).click();
  await expect(dialog.getByText('The connection to the API failed.', { exact: true })).toBeVisible();
  if (process.env.MANTIS_REGISTRATION_EVIDENCE_DIR) {
    await dialog.screenshot({ path: join(process.env.MANTIS_REGISTRATION_EVIDENCE_DIR, 'approval-connection-lost.png'), mask: [dialog.getByLabel('一次性注册码')] });
  }
  const agent = await command(claimArgs, { MANTIS_REGISTRATION_PROOF: proof });
  await admin.reload();
  await connectAdminPage(owner);
  await openRegistration();
  await expect(row.getByText('已领取凭证', { exact: true })).toBeVisible();
  await expect(retryDecision).toBeEnabled();
  assert.equal(sentKeys.length, 1, 'Reload resubmitted a decision');
  assert.deepEqual(await journal(), [{ kind: 'decision', requestId: sentKeys[0], registration: id, decision: 'approve' }]);
  await retryDecision.click();
  await expect(retryDecision).toHaveCount(0);
  await expect(row.getByText('已领取凭证', { exact: true })).toBeVisible();
  assert.equal(sentKeys.length, 2);
  assert.match(sentKeys[0], /^registration-[a-f0-9]{32}$/);
  assert.equal(sentKeys[0], sentKeys[1]);
  assert.deepEqual(await journal(), []);
  assert.equal((await events('registration_approved')).length, 1);
  if (process.env.MANTIS_REGISTRATION_EVIDENCE_DIR) {
    await dialog.screenshot({ path: join(process.env.MANTIS_REGISTRATION_EVIDENCE_DIR, 'approval-replayed.png'), mask: [dialog.getByLabel('一次性注册码')] });
  }
  await admin.unroute(decisionURL);
  const repeatedClaim = await command(claimArgs, { MANTIS_REGISTRATION_PROOF: proof });
  assert.equal(agent.agent_id, id);
  assert.ok(repeatedClaim.token === agent.token && repeatedClaim.expires_at === agent.expires_at,
    'replaying a claim should preserve its original credential and expiry');
  await expect(row.getByText('已领取凭证', { exact: true })).toBeVisible();
  const replayedByCLI = await command(['registration-decide', '-project', 'demo', '-id', id,
    '-verdict', 'approve', '-registration-request-id', sentKeys[0]], { MANTIS_OWNER_TOKEN: owner });
  assert.equal(replayedByCLI.state, 'approved');
  await expect(row.getByText('已领取凭证', { exact: true })).toBeVisible();
  const identity = await fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + agent.token } });
  assert.equal(identity.status, 200);
  assert.equal((await identity.json()).agent_id, id);
  const rejected = await begin('Rejected applicant');
  const rejectedRow = dialog.getByRole('article', { name: 'Rejected applicant' });
  await rejectedRow.getByRole('button', { name: '拒绝', exact: true }).click();
  await expect(rejectedRow.getByText('已拒绝', { exact: true })).toBeVisible();
  await assert.rejects(command(['registration-claim', '-id', rejected], { MANTIS_REGISTRATION_PROOF: proof }), /CONFLICT/);
  await dialog.getByRole('button', { name: '关闭', exact: true }).click();
  await admin.getByRole('tab', { name: '审计', exact: true }).click();
  await admin.getByRole('combobox', { name: '操作类别' }).click();
  await admin.getByRole('option', { name: '权限与凭证' }).click();
  await expect(admin.getByRole('region', { name: '项目审计' }).getByText('拒绝 Agent 注册', { exact: true })).toBeVisible();
  await admin.getByRole('tab', { name: 'Agent', exact: true }).click();
  const retryCredential = admin.getByRole('button', { name: '重试原凭证操作', exact: true });
  const waitForCredentialDisconnect = () => expect.poll(() => admin.getByRole('alert')
    .getByText('The connection to the API failed.', { exact: true }).count()).toBeGreaterThan(0);
  const credentialJournal = () => admin.evaluate(() => Object.keys(sessionStorage)
    .filter(key => key.startsWith('mantis.hub.credential-write.v1:'))
    .map(key => JSON.parse(sessionStorage.getItem(key))));
  const reconnectOwner = async () => { await admin.reload(); await connectAdminPage(owner); };
  const credential = admin.getByRole('dialog', { name: '保存访问 Token' });
  const issueURL = base + '/api/hub/v1/agents';
  const issueAttempts = [];
  let committedIssue;
  await admin.route(issueURL, async route => {
    if (route.request().method() !== 'POST') return route.continue();
    issueAttempts.push(route.request().postDataJSON());
    const response = await route.fetch();
    assert.equal(response.status(), 200);
    if (issueAttempts.length === 1) {
      committedIssue = await response.json();
      await route.abort('failed');
    } else await route.fulfill({ response });
  });
  await admin.getByRole('button', { name: '签发凭证', exact: true }).click();
  const issue = admin.getByRole('dialog', { name: '签发 Agent 凭证' });
  await issue.getByLabel('Agent 名称').fill('Browser issued worker');
  await issue.getByRole('button', { name: '签发', exact: true }).click();
  await waitForCredentialDisconnect();
  await reconnectOwner();
  await expect(retryCredential).toBeEnabled();
  assert.equal(issueAttempts.length, 1);
  assert.match(issueAttempts[0].request_id, /^credential-[a-f0-9]{32}$/);
  assert.deepEqual(await credentialJournal(), [{ action: 'issue', name: 'Browser issued worker', scope: 'write', requestId: issueAttempts[0].request_id }]);
  await retryCredential.click();
  await expect(credential).toBeVisible();
  assert.ok((await credential.getByLabel('访问 Token').inputValue()) === committedIssue.token, 'Issuance must return the original credential');
  assert.deepEqual(issueAttempts, [issueAttempts[0], issueAttempts[0]]);
  assert.deepEqual(await credentialJournal(), []);
  assert.equal((await events('agent_created')).filter(({ actor }) => actor === committedIssue.agent_id).length, 1);
  await credential.getByRole('button', { name: '关闭' }).click();
  await admin.unroute(issueURL);

  const card = admin.getByRole('article', { name: 'CLI applicant' });
  await card.getByRole('button', { name: '轮换', exact: true }).click();
  const rotation = admin.getByRole('dialog', { name: '轮换凭证' });
  await expect(rotation.getByLabel('宽限期（分钟）')).toBeVisible();
  await rotation.getByLabel('宽限期（分钟）').fill('1');
  await rotation.getByLabel('新有效期（天）').fill('1');
  const rotationURL = base + '/api/hub/v1/agents/' + id + '/credentials/rotate';
  const rotationAttempts = [];
  let committedRotation;
  await admin.route(rotationURL, async route => {
    rotationAttempts.push(route.request().postDataJSON());
    if (rotationAttempts.length === 1) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      committedRotation = await committed.json();
      await route.abort('failed');
    } else if (rotationAttempts.length === 2) {
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      await route.fulfill({ response, json: { ...await response.json(), agent_id: 'incorrect-agent' } });
    } else {
      await route.continue();
    }
  });
  await rotation.getByRole('button', { name: '确认轮换' }).click();
  await waitForCredentialDisconnect();
  await admin.reload();
  await connectAdminPage(observer.token);
  await expect(retryCredential).toHaveCount(0);
  await admin.getByRole('button', { name: '退出', exact: true }).click();
  await connectAdminPage(owner);
  await selectProject('team-review');
  await expect(admin.getByRole('combobox', { name: '项目', exact: true })).toContainText('team-review');
  await expect(retryCredential).toHaveCount(0);
  await selectProject('demo');
  await expect(retryCredential).toBeEnabled();
  assert.equal(rotationAttempts.length, 1, 'Reload or switching identity or project must not resubmit a rotation');
  const rotationRequestId = rotationAttempts[0].request_id;
  assert.match(rotationRequestId, /^credential-[a-f0-9]{32}$/);
  assert.deepEqual(await credentialJournal(), [{ action: 'rotate', agent: id, grace: 60, lifetime: 86400, requestId: rotationRequestId }]);
  await retryCredential.click();
  await expect(admin.getByText('凭证应答与原请求不一致。', { exact: true })).toBeVisible();
  await expect(credential).toHaveCount(0);
  await retryCredential.click();
  await expect(credential).toBeVisible();
  const replacement = await credential.getByLabel('访问 Token').inputValue();
  assert.deepEqual(rotationAttempts, [rotationAttempts[0], rotationAttempts[0], rotationAttempts[0]]);
  assert.deepEqual(await credentialJournal(), []);
  assert.equal((await events('agent_credential_rotated')).filter(({ actor }) => actor === id).length, 1);
  assert.ok(replacement && replacement !== agent.token && replacement === committedRotation.token,
    'rotation recovery did not preserve the replacement token');
  await expect(credential.getByText('上一代凭证有效至', { exact: false })).toBeVisible();
  await credential.getByRole('button', { name: '关闭' }).click();
  await admin.unroute(rotationURL);
  const rotationArgs = ['rotate', '-id', id, '-grace-seconds', '60', '-lifetime-seconds', '86400',
    '-credential-request-id', rotationRequestId];
  const originalRotation = await command(rotationArgs, { MANTIS_OWNER_TOKEN: owner });
  assert.ok(originalRotation.token === replacement && originalRotation.token_id === committedRotation.token_id &&
    originalRotation.expires_at === committedRotation.expires_at && originalRotation.generation === committedRotation.generation,
    'CLI did not recover the browser rotation result');
  const stillActive = await fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + agent.token } });
  assert.equal(stillActive.status, 200);
  await assert.rejects(command(claimArgs, { MANTIS_REGISTRATION_PROOF: proof }), /CONFLICT/);
  await card.getByRole('button', { name: '续期', exact: true }).click();
  const renewal = admin.getByRole('dialog', { name: '续期凭证' });
  await renewal.getByLabel('新有效期（天）').fill('2');
  const renewalURL = base + '/api/hub/v1/agents/' + id + '/credentials/renew';
  const renewalKeys = [];
  let committedRenewal;
  await admin.route(renewalURL, async route => {
    renewalKeys.push(route.request().postDataJSON().request_id);
    if (renewalKeys.length === 1) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      committedRenewal = await committed.json();
      assert.equal(committedRenewal.token, undefined);
      await route.abort('failed');
    } else {
      await route.continue();
    }
  });
  await renewal.getByRole('button', { name: '确认续期' }).click();
  await waitForCredentialDisconnect();
  await reconnectOwner();
  await expect(retryCredential).toBeEnabled();
  assert.equal(renewalKeys.length, 1);
  assert.deepEqual(await credentialJournal(), [{ action: 'renew', agent: id, lifetime: 172800, requestId: renewalKeys[0] }]);
  await retryCredential.click();
  await expect(admin.getByText('凭证到期时间已更新', { exact: true })).toBeVisible();
  assert.equal(renewalKeys.length, 2);
  assert.match(renewalKeys[0], /^credential-[a-f0-9]{32}$/);
  assert.equal(renewalKeys[0], renewalKeys[1]);
  assert.deepEqual(await credentialJournal(), []);
  assert.equal((await events('agent_credential_renewed')).filter(({ actor }) => actor === id).length, 1);
  await admin.unroute(renewalURL);
  const originalRenewal = await command(['credential-renew', '-id', id, '-lifetime-seconds', '172800',
    '-credential-request-id', renewalKeys[0]], { MANTIS_OWNER_TOKEN: owner });
  assert.deepEqual(originalRenewal, committedRenewal);
  const sameAgent = await fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + replacement } });
  assert.equal((await sameAgent.json()).agent_id, id);
  const rotatedByCLI = await command(['rotate', '-id', id, '-grace-seconds', '10', '-lifetime-seconds', '3600'],
    { MANTIS_OWNER_TOKEN: owner });
  assert.equal(rotatedByCLI.agent_id, id);
  await assert.rejects(command(rotationArgs, { MANTIS_OWNER_TOKEN: owner }), /CONFLICT/);
  const renewedByCLI = await command(['credential-renew', '-id', id, '-lifetime-seconds', '7200'],
    { MANTIS_OWNER_TOKEN: owner });
  assert.equal(renewedByCLI.generation, rotatedByCLI.generation);
  assert.equal(renewedByCLI.token, undefined);

  const immediate = await command(['rotate', '-id', id], { MANTIS_OWNER_TOKEN: owner });
  for (const previous of [replacement, rotatedByCLI.token]) {
    const revoked = await fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + previous } });
    assert.equal(revoked.status, 401);
  }
  const active = await fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + immediate.token } });
  assert.equal((await active.json()).agent_id, id);
  await expect(reader.getByRole('button', { name: '管理 Token', exact: true })).toHaveCount(0);
  await admin.setViewportSize({ width: 390, height: 844 });
  const manage = card.getByRole('button', { name: '管理 Token', exact: true });
  await manage.click();
  const inventory = admin.getByRole('dialog', { name: '管理 Agent Token' });
  await inventory.getByLabel('Token 名称').fill('Laptop workspace');
  await inventory.getByLabel('有效期（天）').fill('2');
  await inventory.getByRole('combobox', { name: '访问通道', exact: true }).click();
  await admin.getByRole('option', { name: '仅 REST', exact: true }).click();
  await inventory.getByRole('button', { name: '签发独立 Token', exact: true }).click();
  await expect(credential).toBeVisible();
  const independent = await credential.getByLabel('访问 Token').inputValue();
  assert.notEqual(independent, immediate.token);
  await credential.getByRole('button', { name: '关闭', exact: true }).click();
  const identify = token => fetch(base + '/api/hub/v1/whoami', { headers: { Authorization: 'Bearer ' + token } });
  assert.equal((await (await identify(independent)).json()).agent_id, id);
  const wrongChannel = await fetch(base + '/mcp', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + independent, 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
  });
  assert.equal(wrongChannel.status, 403);
  await manage.click();
  const workplace = inventory.getByRole('article', { name: 'Laptop workspace', exact: true });
  await expect(workplace.getByText('有效', { exact: true })).toBeVisible();
  await expect(workplace.getByText('仅 REST', { exact: true })).toBeVisible();
  assert.ok(!(await inventory.innerText()).includes(independent));
  const revocationRequests = [];
  await admin.route(`**/api/hub/v1/agents/${id}/credentials/*?request_id=*`, async route => {
    const url = new URL(route.request().url());
    revocationRequests.push(url.searchParams.get('request_id'));
    if (revocationRequests.length === 1) {
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      await route.abort();
      return;
    }
    await route.continue();
  });
  await workplace.getByRole('button', { name: '撤销此 Token', exact: true }).click();
  const confirmRevocation = inventory.getByRole('button', { name: '确认撤销此 Token', exact: true });
  await confirmRevocation.click();
  await expect(confirmRevocation).toBeEnabled();
  assert.equal((await identify(independent)).status, 401);
  if (process.env.MANTIS_HUB_CREDENTIAL_RETRY_SCREENSHOT) {
    await inventory.screenshot({ path: process.env.MANTIS_HUB_CREDENTIAL_RETRY_SCREENSHOT });
  }
  await confirmRevocation.click();
  await expect(workplace.getByText('已撤销', { exact: true })).toBeVisible();
  assert.match(revocationRequests[0], /^[a-f0-9-]{36}$/);
  assert.deepEqual(revocationRequests, [revocationRequests[0], revocationRequests[0]]);
  assert.equal((await identify(independent)).status, 401);
  assert.equal((await identify(immediate.token)).status, 200);
  const createTask = async (title, key) => {
    const response = await fetch(base + '/api/hub/v1/tasks/create', { method: 'POST',
      headers: { Authorization: 'Bearer ' + owner, 'Content-Type': 'application/json' },
      body: JSON.stringify({ project: 'demo', title, request_id: key }),
    });
    assert.equal(response.status, 200);
    return response.json();
  };
  const exactTask = await createTask('Exact token task', 'browser-exact-task');
  const otherTask = await createTask('Other token task', 'browser-other-task');
  await inventory.getByLabel('Token 名称').fill('One task only');
  await inventory.getByRole('checkbox', { name: '限制到指定资源' }).check({ timeout: 5000 });
  await expect(inventory.getByRole('button', { name: '签发独立 Token' })).toBeDisabled();
  await inventory.getByRole('combobox', { name: '目标任务' }).fill('Exact token task');
  await admin.getByRole('option', { name: /Exact token task/ }).click();
  await inventory.getByRole('combobox', { name: '权限通道' }).click();
  await admin.getByRole('option', { name: '仅 REST', exact: true }).click();
  await inventory.getByRole('button', { name: '添加权限' }).click();
  await inventory.getByRole('combobox', { name: '任务动作' }).click();
  await admin.getByRole('option', { name: '编辑任务', exact: true }).click();
  await inventory.getByRole('combobox', { name: '权限通道' }).click();
  await admin.getByRole('option', { name: '仅 MCP（含 stdio）', exact: true }).click();
  await inventory.getByRole('button', { name: '添加权限' }).click();
  if (process.env.MANTIS_HUB_PERMISSION_SCREENSHOT) {
    await inventory.screenshot({ path: process.env.MANTIS_HUB_PERMISSION_SCREENSHOT });
  }
  await inventory.getByRole('button', { name: '签发独立 Token' }).click();
  await expect(credential).toBeVisible();
  const exactToken = await credential.getByLabel('访问 Token').inputValue();
  await credential.getByRole('button', { name: '关闭', exact: true }).click();
  const readTask = task => fetch(base + '/api/hub/v1/projects/demo/tasks/' + task.id,
    { headers: { Authorization: 'Bearer ' + exactToken } });
  assert.equal((await readTask(exactTask)).status, 200);
  assert.equal((await readTask(otherTask)).status, 403);
  const edit = { project: 'demo', task_id: exactTask.id, expected_version: exactTask.version, title: 'Edited by scoped Token' };
  const updateHeaders = { Authorization: 'Bearer ' + exactToken, 'Content-Type': 'application/json' };
  assert.equal((await fetch(base + '/api/hub/v1/tasks/update', { method: 'POST', headers: updateHeaders, body: JSON.stringify(edit) })).status, 403);
  const updated = await fetch(base + '/mcp', { method: 'POST', headers: { ...updateHeaders, Accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'update_task', arguments: edit } }) });
  assert.equal((await updated.json()).result.structuredContent.data.title, edit.title);
  await manage.click();
  await expect(inventory.getByRole('article', { name: 'One task only' }).getByText('资源权限（2）')).toBeVisible();
  await expect(reader.getByRole('checkbox', { name: '限制到指定资源' })).toHaveCount(0);
  await verifyKnowledgeCredentialUI({ base, admin, inventory, credential, manage, owner,
    worker: immediate.token, agent: id, task: otherTask });
  const grants = inventory.getByRole('region', { name: '项目授权' });
  await grants.getByRole('combobox', { name: '授权项目' }).click();
  await admin.getByRole('option', { name: 'team-review', exact: true }).click();
  await grants.getByRole('combobox', { name: '项目角色' }).click();
  await admin.getByRole('option', { name: '审核', exact: true }).click();
  await grants.getByRole('button', { name: '保存项目授权', exact: true }).click();
  await expect(grants.getByText('team-review · 审核', { exact: true })).toBeVisible();
  await inventory.getByRole('combobox', { name: 'Token 所属项目' }).click();
  await admin.getByRole('option', { name: 'team-review', exact: true }).click();
  await inventory.getByLabel('Token 名称').fill('Review workspace');
  await inventory.getByRole('button', { name: '签发独立 Token', exact: true }).click();
  await expect(credential).toBeVisible();
  const reviewCredential = await credential.getByLabel('访问 Token').inputValue();
  await credential.getByRole('button', { name: '关闭', exact: true }).click();
  const reviewer = await (await identify(reviewCredential)).json();
  assert.equal(reviewer.agent_id, id);
  assert.equal(reviewer.project, 'team-review');
  assert.equal(reviewer.reviewer, true);
  await manage.click();
  await grants.getByRole('combobox', { name: '授权项目' }).click();
  await admin.getByRole('option', { name: 'team-review', exact: true }).click();
  await grants.getByRole('button', { name: '撤销项目授权', exact: true }).click();
  await grants.getByRole('button', { name: '确认撤销项目授权', exact: true }).click();
  await expect(grants.getByText('team-review · 已撤销', { exact: true })).toBeVisible();
  assert.equal((await identify(reviewCredential)).status, 401);
  assert.equal((await identify(immediate.token)).status, 200);
  await inventory.getByRole('button', { name: '关闭', exact: true }).click();
  await admin.setViewportSize({ width: 1280, height: 720 });
  await card.getByRole('button', { name: '撤销', exact: true }).click();
  const deactivate = admin.getByRole('dialog', { name: '撤销凭证' });
  const deactivateURL = base + '/api/hub/v1/agents/' + id + '?request_id=*';
  const deactivateKeys = [];
  await admin.route(deactivateURL, async route => {
    deactivateKeys.push(new URL(route.request().url()).searchParams.get('request_id'));
    if (deactivateKeys.length === 1) {
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      await route.abort('failed');
    } else {
      await route.continue();
    }
  });
  const deactivateButton = deactivate.getByRole('button', { name: '确认撤销', exact: true });
  await deactivateButton.click();
  await waitForCredentialDisconnect();
  assert.equal((await identify(immediate.token)).status, 401);
  const restoredAgent = await command(['rotate', '-id', id], { MANTIS_OWNER_TOKEN: owner });
  await reconnectOwner();
  await expect(retryCredential).toBeEnabled();
  assert.equal(deactivateKeys.length, 1);
  assert.deepEqual(await credentialJournal(), [{ action: 'revoke', agent: id, requestId: deactivateKeys[0] }]);
  await retryCredential.click();
  await expect(admin.getByText('已确认原凭证撤销结果', { exact: true })).toBeVisible();
  assert.match(deactivateKeys[0], /^credential-[a-f0-9]{32}$/);
  assert.deepEqual(deactivateKeys, [deactivateKeys[0], deactivateKeys[0]]);
  assert.deepEqual(await credentialJournal(), []);
  assert.equal((await events('agent_revoked')).filter(({ actor }) => actor === id).length, 1);
  await admin.unroute(deactivateURL);
  assert.deepEqual(await command(['revoke', '-id', id, '-agent-request-id', deactivateKeys[0]],
    { MANTIS_OWNER_TOKEN: owner }), {});
  assert.equal((await identify(restoredAgent.token)).status, 200);
  assert.equal((await identify(immediate.token)).status, 401);
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') + ' MUI and CLI replayed Agent deactivation without revoking its replacement');
  await admin.getByRole('button', { name: '新建项目', exact: true }).click();
  const newProject = admin.getByRole('dialog', { name: '新建项目' });
  await newProject.getByLabel('项目 ID').fill('browser-provisioning');
  const projectURL = base + '/api/hub/v1/projects';
  const projectKeys = [];
  let committedProject;
  await admin.route(projectURL, async route => {
    if (route.request().method() !== 'POST') return route.continue();
    projectKeys.push(route.request().postDataJSON().request_id);
    if (projectKeys.length === 1) {
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      committedProject = await response.json();
      await route.abort('failed');
    } else {
      await route.continue();
    }
  });
  await newProject.getByRole('button', { name: '创建', exact: true }).click();
  await expect(newProject).toBeHidden();
  await admin.getByRole('button', { name: '重试原创建', exact: true }).click();
  await expect(admin.getByRole('combobox', { name: '项目', exact: true })).toContainText('browser-provisioning');
  assert.match(projectKeys[0], /^project-[a-f0-9]{32}$/);
  assert.deepEqual(projectKeys, [projectKeys[0], projectKeys[0]]);
  await admin.unroute(projectURL);
  const replayedProject = await command(['project', '-project', 'browser-provisioning', '-unblock-on', 'done',
    '-project-request-id', projectKeys[0]], { MANTIS_OWNER_TOKEN: owner });
  assert.deepEqual(replayedProject, committedProject);
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') + ' MUI and CLI recovered original project and enrollment after response loss');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') + ' MUI exact-task, action and channel credential issuance');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') + ' MUI project grant, project-scoped issuance, and selective revocation');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') +
    ' MUI independent issuance, one-time secret, historical roster, and single-token revocation');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') +
    ' MUI and CLI credential controls including overlap, renewal and legacy immediate rotation');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') +
    ' approval inbox, live updates, read-only visibility, CLI registration, approval and rejection audit');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') +
    ' Owner recovered the original invitation and registration decision after reload, with one event each and no stored secrets');
  console.log('PASS ' + (postgresDSN ? 'PostgreSQL' : 'SQLite') +
    ' Owner recovered issue, rotation, renewal and deactivation after reload without exposing secrets or revoking the replacement');
} finally {
  if (browser) await browser.close();
  hub.stdin.end();
  lines.close();
  const stop = setTimeout(() => hub.kill(), 4000);
  await ended.finally(() => clearTimeout(stop));
  await rm(location, { recursive: true });
}
