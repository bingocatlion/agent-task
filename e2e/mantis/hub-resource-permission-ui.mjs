// SPDX-License-Identifier: GPL-3.0-only
import assert from 'node:assert/strict';
import { expect } from '@playwright/test';
import { createMantisClient, MantisSdkError } from '../../packages/mantis-sdk/dist/index.js';

export async function verifyKnowledgeCredentialUI({ base, admin, inventory, credential, manage, owner, worker, agent, task }) {
  async function post(path, token, body, status = 200) {
    const response = await fetch(base + '/api/hub/v1' + path, {
      method: 'POST', headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: JSON.stringify(body), signal: AbortSignal.timeout(8000),
    });
    assert.equal(response.status, status, path);
    return response.json();
  }
  async function mcp(token, name, args) {
    const response = await fetch(base + '/mcp', {
      method: 'POST', headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json',
        Accept: 'application/json, text/event-stream' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }),
      signal: AbortSignal.timeout(8000),
    });
    assert.equal(response.status, 200);
    const result = (await response.json()).result;
    return result.isError ? JSON.parse(result.content[0].text) : result.structuredContent;
  }
  async function select(label, option) {
    await inventory.getByRole('combobox', { name: label, exact: true }).click();
    await admin.getByRole('option', { name: option, exact: true }).click();
  }

  const project = 'demo';
  const doc = { project, name: 'onboarding.md' };
  const planDoc = { project, change: 'credential-evidence', name: 'plan.md' };
  const memory = { project, scope: 'project', key: 'bugfix/retry' };
  const privateMemory = { project, scope: 'agent', key: 'notes/resume' };
  const oldMemory = { project, scope: 'project', key: 'bugfix/obsolete' };
  const body = text => Buffer.from(text).toString('base64');
  await post('/openspec/import', owner, { project, change: planDoc.change, entries: [
    { key: '1.1', title: 'Verify exact grants', fingerprint: 'a'.repeat(64) },
  ] });
  await post('/documents', owner, { ...planDoc, media_type: 'text/markdown', content: body('Release evidence') });
  await post('/memory', worker, { ...oldMemory, body: 'Obsolete' });
  for (const revision of [1, 2]) {
    await post('/documents', owner, { ...doc, media_type: 'text/markdown', content: body('Manual ' + revision) });
    await post('/memory', owner, { ...memory, body: 'Fix ' + revision });
  }
  await post('/memory', worker, { ...privateMemory, body: 'Private context' });
  const lease = await post('/tasks/claim', worker, { project, task_id: task.id, request_id: 'knowledge-doc-lease' });

  await inventory.getByLabel('Token 名称').fill('Exact knowledge');
  await inventory.getByRole('checkbox', { name: '限制到指定资源' }).check();
  const add = inventory.getByRole('button', { name: '添加权限' });
  await select('资源类型', '文档');
  await inventory.getByLabel('文档名称').fill('onboarding.md');
  await inventory.getByLabel('读取版本').fill('0');
  await expect(add).toBeDisabled();
  await inventory.getByLabel('读取版本').fill('1');
  await select('权限通道', '仅 REST');
  await add.click();
  await expect(add).toBeDisabled();

  await select('文档范围', '变更文档');
  await inventory.getByLabel('变更键').fill(planDoc.change);
  await inventory.getByLabel('文档名称').fill(planDoc.name);
  await select('权限通道', '仅 MCP（含 stdio）');
  await add.click();

  await select('文档范围', '任务文档');
  await inventory.getByRole('combobox', { name: '目标任务' }).fill(task.title);
  await admin.getByRole('option', { name: new RegExp(task.title) }).click();
  await inventory.getByLabel('文档名称').fill('result.md');
  await select('文档动作', '写入文档');
  await expect(inventory.getByLabel('读取版本')).toHaveCount(0);
  await select('权限通道', '仅 MCP（含 stdio）');
  await add.click();

  await select('资源类型', '记忆');
  await inventory.getByLabel('记忆键').fill('bugfix/../retry');
  await expect(add).toBeDisabled();
  await inventory.getByLabel('记忆键').fill(memory.key);
  await inventory.getByLabel('读取版本').fill('2');
  await select('权限通道', '仅 MCP（含 stdio）');
  await add.click();

  await select('记忆范围', '该 Agent 的私有记忆');
  await inventory.getByLabel('记忆键').fill(privateMemory.key);
  await inventory.getByLabel('读取版本').clear();
  await select('权限通道', 'REST 与 MCP');
  await add.click();

  await select('记忆范围', '项目记忆');
  await inventory.getByLabel('记忆键').fill(oldMemory.key);
  await select('记忆动作', '删除记忆');
  await select('权限通道', '仅 REST');
  await add.click();

  if (process.env.MANTIS_HUB_RESOURCE_PERMISSION_SCREENSHOT) {
    await inventory.getByRole('region', { name: '指定资源权限' })
      .evaluate(element => element.scrollIntoView({ block: 'start' }));
    await inventory.screenshot({ path: process.env.MANTIS_HUB_RESOURCE_PERMISSION_SCREENSHOT });
  }
  const issueURL = '**/api/hub/v1/agents/*/credentials';
  const issueRequests = [];
  let firstReceipt;
  const loseFirstIssueResponse = async route => {
    if (route.request().method() !== 'POST') return route.continue();
    issueRequests.push(route.request().postDataJSON());
    const response = await route.fetch();
    assert.equal(response.status(), 200);
    if (issueRequests.length === 1) {
      firstReceipt = await response.json();
      return route.abort('connectionclosed');
    }
    return route.fulfill({ response });
  };
  await admin.route(issueURL, loseFirstIssueResponse);
  let token;
  try {
    const issue = inventory.getByRole('button', { name: '签发独立 Token' });
    await issue.click();
    await expect(inventory.getByRole('alert')).toBeVisible();
    await issue.click();
    await expect(credential).toBeVisible();
    token = await credential.getByLabel('访问 Token').inputValue();
    assert.equal(issueRequests.length, 2);
    assert.ok(issueRequests[0].request_id);
    assert.deepEqual(issueRequests[1], issueRequests[0]);
    assert.ok(firstReceipt?.token === token, 'retry displayed a different token from the committed request');
  } finally {
    await admin.unroute(issueURL, loseFirstIssueResponse);
  }
  await credential.getByRole('button', { name: '关闭', exact: true }).click();

  const scoped = createMantisClient({ baseUrl: base, credentials: { mode: 'bearer', getToken: () => token } }).hub;
  const author = createMantisClient({ baseUrl: base, credentials: { mode: 'bearer', getToken: () => worker } }).hub;
  const authority = createMantisClient({ baseUrl: base, credentials: { mode: 'bearer', getToken: () => owner } }).hub;
  assert.equal((await post('/documents/get', token, { ...doc, version: 1 })).content, body('Manual 1'));
  assert.equal((await post('/documents/get', token, { ...doc, version: 2 }, 403)).code, 'FORBIDDEN');
  assert.equal((await post('/documents/get', token, doc, 403)).code, 'FORBIDDEN');
  assert.equal((await mcp(token, 'get_document', { ...doc, version: 1 })).code, 'FORBIDDEN');
  assert.equal((await mcp(token, 'get_document', planDoc)).data.content, body('Release evidence'));
  const taskRef = { project, name: 'result.md', task_id: task.id };
  const taskDoc = { ...taskRef, content: body('Task evidence'), media_type: 'text/markdown' };
  assert.equal((await mcp(token, 'put_document', taskDoc)).code, 'LEASE_LOST');
  assert.equal((await mcp(token, 'put_document', { ...taskDoc, claim_token: lease.claim_token })).data.version, 1);
  assert.equal((await post('/documents/get', owner, taskRef)).content, body('Task evidence'));
  assert.equal((await mcp(token, 'memory_get', { ...memory, version: 2 })).data.body, 'Fix 2');
  assert.equal((await mcp(token, 'memory_get', { ...memory, version: 1 })).code, 'FORBIDDEN');
  assert.equal((await mcp(token, 'memory_get', { ...memory, key: 'bugfix/other', version: 2 })).code, 'FORBIDDEN'); // gitleaks:allow (test project memory path)
  assert.equal((await post('/memory/get', token, { ...memory, version: 2 }, 403)).code, 'FORBIDDEN');
  assert.equal((await scoped.memory(privateMemory)).owner, agent);
  assert.equal((await post('/memory/get', token, { ...privateMemory, owner: 'someone-else' }, 403)).code, 'FORBIDDEN');
  assert.equal((await author.putMemory({ ...oldMemory, body: 'Superseded', expected_version: 1 })).version, 2);
  const deletion = { ...oldMemory, expected_version: 2, request_id: 'browser-memory-delete' };
  await assert.rejects(scoped.deleteMemory({ ...deletion, key: memory.key }),
    error => error instanceof MantisSdkError && error.code === 'FORBIDDEN');
  const receipt = await scoped.deleteMemory(deletion);
  assert.equal(receipt.deleted_through_version, 2);
  assert.deepEqual(await scoped.deleteMemory(deletion), receipt);
  await assert.rejects(authority.memory(oldMemory), error => error instanceof MantisSdkError && error.code === 'NOT_FOUND');

  await manage.click();
  const record = inventory.getByRole('article', { name: 'Exact knowledge', exact: true });
  await record.getByText('资源权限（6）', { exact: true }).click();
  await expect(record.getByText(/onboarding.md.*版本 1/)).toBeVisible();
  await expect(record.getByText(/bugfix\/retry.*版本 2/)).toBeVisible();
  await expect(record.getByText(/任务文档 · Other token task \/ result.md/)).toBeVisible();
  await expect(record.getByText(/私有记忆 · notes\/resume/)).toBeVisible();
  assert.ok(!(await record.innerText()).includes(token));
  await record.getByRole('button', { name: '撤销此 Token', exact: true }).click();
  await inventory.getByRole('button', { name: '确认撤销此 Token', exact: true }).click();
  await expect(record.getByText('已撤销', { exact: true })).toBeVisible();
  assert.equal((await post('/documents/get', token, { ...doc, version: 1 }, 401)).code, 'UNAUTHORIZED');
  console.log('PASS MUI exact document and memory grants, including pinned revisions, lease fences, SDK delete replay and revocation');
}
