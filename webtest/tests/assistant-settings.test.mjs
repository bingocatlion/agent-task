import assert from 'node:assert/strict';
import test from 'node:test';
import { chooseOption, loadApp, settle } from '../lib/load-app.mjs';

const preferencesPath = '/api/assistant/preferences';
const modelsPath = '/api/assistant/models';
const probePath = '/api/assistant/approval-review/probe';
const preferences = {
  proactiveRoles: false,
  proactiveSops: false,
  steerOnSend: false,
  workspaceDriver: '',
  approvalReviewMode: 'follow',
  approvalReviewModel: '',
  instructions: '',
};
const catalog = {
  engines: [
    { id: 'codebuddy', name: 'CodeBuddy', personal: true },
    { id: 'codex', name: 'Codex', personal: true },
    { id: 'cursor', name: 'Cursor', personal: true },
    { id: 'claude-code', name: 'Claude Code', configured: true, personal: false },
  ],
  models: [
    { id: 'glm-review', name: 'GLM Review', credits: '1', engine: 'codebuddy' },
    { id: 'codex:gpt-mini', name: 'GPT Mini', engine: 'codex' },
    { id: 'codex:gpt-review', name: 'GPT Review', engine: 'codex' },
    { id: 'claude-code:claude-haiku', name: 'Claude Haiku', engine: 'claude-code' },
  ],
};

async function settings(t, { saved = preferences, models = catalog, open = true } = {}) {
  const app = await loadApp();
  t.after(app.close);

  // Browsers expose named form controls on the form itself. jsdom only exposes
  // them on form.elements, so provide the missing accessors in this DOM realm.
  const formPrototype = app.window.HTMLFormElement.prototype;
  for (const name of [
    'proactiveRoles', 'proactiveSops', 'messageDuringGeneration', 'workspaceDriver',
    'approvalReviewMode', 'approvalReviewModel', 'approvalReviewApiProtocol',
    'approvalReviewApiBaseUrl', 'approvalReviewApiModel', 'approvalReviewApiKey',
    'approvalReviewApiKeyClear', 'instructions',
  ]) {
    if (name in formPrototype) continue;
    Object.defineProperty(formPrototype, name, {
      get() { return this.elements.namedItem(name) ?? undefined; },
    });
  }

  app.router.get(preferencesPath, saved);
  app.router.get(modelsPath, models);
  app.router.put(preferencesPath, ({ body }) => body);
  const query = selector => app.document.querySelector(selector);
  const field = name => query(`#assistantPrefsForm [name="${name}"]`);
  const input = (element, value) => {
    element.value = value;
    element.dispatchEvent(new app.window.Event('input', { bubbles: true }));
  };
  const requests = (method, path) => app.router.calls.filter(call => call.method === method && call.path === path);
  const nav = () => query('[data-view="assistant"]').click();
  if (open) {
    nav();
    await settle();
  }
  return { app, query, field, input, requests, nav };
}

test('assistant settings retry loading and retain unsaved preferences after a failed save', async t => {
  const { app, query, field, input, requests, nav } = await settings(t, { open: false });
  const firstLoad = Promise.withResolvers();
  app.router.get(preferencesPath, () => firstLoad.promise);
  nav();
  await settle();
  assert.match(query('#assistantContent').textContent, /正在读取设置/);
  nav();
  await settle();
  assert.equal(requests('GET', preferencesPath).length, 1);
  firstLoad.resolve({ status: 503, body: { error: 'Preferences temporarily unavailable' } });
  await settle();
  assert.match(query('#assistantContent').textContent, /Preferences temporarily unavailable/);

  const saved = { ...preferences, proactiveRoles: true, instructions: 'Before editing' };
  app.router.get(preferencesPath, saved);
  query('[data-assistant-prefs-retry]').click();
  await settle();
  assert.equal(query('#assistantPrefsSave').disabled, true);
  assert.equal(field('proactiveRoles').checked, true);
  assert.equal(field('instructions').value, 'Before editing');

  chooseOption(field('messageDuringGeneration'), 'steer');
  chooseOption(field('workspaceDriver'), 'docker');
  field('proactiveRoles').click();
  field('proactiveSops').click();
  input(field('instructions'), '  Review changes  ');
  assert.equal(query('#assistantPrefsCount').textContent, '18 / 4000');
  assert.equal(query('#assistantPrefsSave').disabled, false);
  nav();
  await settle();
  assert.equal(requests('GET', preferencesPath).length, 2, 'navigation preserves the unsaved draft');
  assert.equal(field('instructions').value, '  Review changes  ');

  const want = { ...preferences, steerOnSend: true, workspaceDriver: 'docker', proactiveSops: true, instructions: 'Review changes' };
  const firstSave = Promise.withResolvers();
  app.router.put(preferencesPath, () => firstSave.promise);
  query('#assistantPrefsSave').click();
  assert.equal(query('#assistantPrefsSave').disabled, true);
  assert.equal(query('#assistantPrefsSave').textContent, '保存中…');
  query('#assistantPrefsSave').click();
  assert.deepEqual(requests('PUT', preferencesPath).map(call => call.body), [want]);
  firstSave.resolve({ status: 503, body: { error: 'Try saving again' } });
  await settle();
  assert.match(query('#toastContainer').textContent, /Try saving again/);
  assert.equal(field('instructions').value, '  Review changes  ');
  assert.equal(query('#assistantPrefsSave').disabled, false);

  app.router.put(preferencesPath, ({ body }) => body);
  query('#assistantPrefsSave').click();
  await settle();
  assert.deepEqual(requests('PUT', preferencesPath).map(call => call.body), [want, want]);
  assert.equal(field('instructions').value, 'Review changes');
  assert.equal(query('#assistantPrefsSave').disabled, true);
  assert.match(query('#toastContainer').textContent, /AI 助手设置已保存/);
});

test('assistant approval review selects a configured CLI model by keyboard or accepts a custom ID', async t => {
  const { app, query, field, input, requests } = await settings(t);
  chooseOption(field('approvalReviewMode'), 'cli');
  assert.equal(query('#assistantPrefsReviewCliBox').hidden, false);
  assert.equal(query('#assistantPrefsReviewApiBox').hidden, true);
  assert.equal(field('approvalReviewModel').value, 'glm-review');

  const cli = query('#assistantPrefsReviewCliBtn');
  const model = query('#assistantPrefsReviewModelBtn');
  cli.click();
  assert.equal(cli.getAttribute('aria-expanded'), 'true');
  assert.equal(query('[data-pick-cli="claude-code"]'), null, 'only personal credentials qualify');
  query('[data-pick-cli="codex"]').click();
  assert.equal(cli.getAttribute('aria-expanded'), 'false');
  assert.equal(field('approvalReviewModel').value, 'codex:gpt-mini');

  model.click();
  const search = query('#assistantPrefsReviewModelSearch');
  assert.equal(app.document.activeElement, search);
  input(search, 'missing-model');
  assert.equal(query('#assistantPrefsReviewModelNoMatch').hidden, false);
  input(search, ' GPT REVIEW ');
  assert.equal(query('#assistantPrefsReviewModelNoMatch').hidden, true);
  assert.equal(query('[data-pick-model="codex:gpt-mini"]').hidden, true);
  search.dispatchEvent(new app.window.KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
  assert.equal(model.getAttribute('aria-expanded'), 'false');
  assert.equal(field('approvalReviewModel').value, 'codex:gpt-review');

  model.click();
  app.document.body.dispatchEvent(new app.window.Event('pointerdown', { bubbles: true }));
  assert.equal(model.getAttribute('aria-expanded'), 'false');
  model.click();
  app.document.activeElement.dispatchEvent(new app.window.KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  assert.equal(model.getAttribute('aria-expanded'), 'false');
  model.click();
  query('[data-pick-model="__custom__"]').click();
  assert.equal(app.document.activeElement, field('approvalReviewModelCustom'));

  cli.click();
  query('[data-pick-cli="cursor"]').click();
  const custom = field('approvalReviewModelCustom');
  assert.equal(app.document.activeElement, custom);
  assert.equal(query('#assistantPrefsReviewCustomWrap').hidden, false);
  query('#assistantPrefsSave').click();
  assert.equal(requests('PUT', preferencesPath).length, 0);
  assert.match(query('#toastContainer').textContent, /请选择或填写自定义审查模型 ID/);

  input(custom, ' cursor:company-reviewer ');
  query('#assistantPrefsSave').click();
  await settle();
  assert.deepEqual(requests('PUT', preferencesPath).map(call => call.body), [
    { ...preferences, approvalReviewMode: 'cli', approvalReviewModel: 'cursor:company-reviewer' },
  ]);
  assert.equal(query('#assistantPrefsReviewModelCustom').value, 'company-reviewer');
  assert.equal(query('#assistantPrefsSave').disabled, true);
});

test('assistant CLI refresh replaces the catalog while preserving an unsaved draft', async t => {
  const saved = { ...preferences, approvalReviewMode: '', approvalReviewModel: 'codex:legacy-review' };
  const initial = { ...catalog, engines: catalog.engines.filter(engine => engine.id !== 'codex') };
  const { app, query, field, input, requests } = await settings(t, { saved, models: initial });
  assert.equal(field('approvalReviewMode').value, 'cli', 'a legacy saved model implies CLI mode');
  assert.match(query('#assistantPrefsReviewCliBtn').textContent, /未配置凭证/);
  assert.equal(query('#assistantPrefsReviewModelBtn').disabled, true);
  assert.equal(query('#assistantPrefsSave').disabled, true);

  const refresh = Promise.withResolvers();
  app.router.get(`${modelsPath}?refresh=1`, () => refresh.promise);
  input(field('instructions'), 'Keep this draft');
  query('#assistantPrefsRefreshCli').click();
  assert.equal(query('#assistantPrefsRefreshCli').disabled, true);
  assert.equal(requests('GET', modelsPath).at(-1).search, '?refresh=1');
  refresh.resolve(catalog);
  await settle();
  assert.equal(query('#assistantPrefsReviewModelBtn').disabled, false);
  assert.equal(field('approvalReviewModel').value, 'codex:legacy-review');
  assert.equal(field('instructions').value, 'Keep this draft');
  assert.equal(query('#assistantPrefsSave').disabled, false);
});

test('assistant approval review with no personal CLI points to credential settings', async t => {
  const { query, field, requests } = await settings(t, { models: { engines: [], models: [] } });
  chooseOption(field('approvalReviewMode'), 'cli');
  assert.match(query('#assistantPrefsReviewCliBox').textContent, /尚未在「个人配置」中配置任何 CLI 凭证/);
  assert.equal(query('#assistantPrefsReviewCliBtn'), null);
  query('#assistantPrefsGoSettings').click();
  await settle();
  assert.equal(query('#settingsView').classList.contains('active'), true);
  assert.equal(requests('PUT', preferencesPath).length, 0);
});

test('assistant review API requires a replacement key across origins and keeps stored keys out of the form', async t => {
  const saved = {
    ...preferences,
    approvalReviewMode: 'api',
    approvalReviewApi: { protocol: 'chat', baseUrl: '', model: 'gpt-mini', apiKeyConfigured: true },
  };
  const { app, query, field, input, requests } = await settings(t, { saved });
  const key = field('approvalReviewApiKey');
  const base = field('approvalReviewApiBaseUrl');
  const model = field('approvalReviewApiModel');
  assert.equal(key.type, 'password');
  assert.equal(key.value, '');
  assert.match(key.placeholder, /已配置/);
  assert.equal(query('#assistantPrefsReviewApiBox').hidden, false);

  input(model, '');
  query('#assistantPrefsSave').click();
  assert.equal(app.document.activeElement, model);
  assert.equal(requests('PUT', preferencesPath).length, 0);
  input(model, 'gateway-reviewer');
  input(base, 'file:///tmp/models');
  query('#assistantPrefsSave').click();
  assert.equal(app.document.activeElement, base);
  assert.equal(requests('PUT', preferencesPath).length, 0);

  input(base, 'https://api.openai.com:443/custom');
  assert.match(key.placeholder, /已配置/);
  chooseOption(field('approvalReviewApiProtocol'), 'responses');
  assert.match(key.placeholder, /已配置/);
  input(base, '');
  chooseOption(field('approvalReviewApiProtocol'), 'messages');
  assert.match(model.placeholder, /claude-haiku/);
  assert.match(key.placeholder, /地址已变更/);
  query('#assistantPrefsSave').click();
  query('#assistantPrefsApiProbeBtn').click();
  assert.equal(app.document.activeElement, key);
  assert.match(query('#toastContainer').textContent, /API 地址已跨源变更/);
  assert.equal(requests('PUT', preferencesPath).length, 0);
  assert.equal(requests('POST', probePath).length, 0);

  const clear = query('#assistantPrefsApiKeyClearBtn');
  clear.click();
  assert.equal(clear.textContent, '撤销清除');
  assert.match(key.placeholder, /保存后将清除/);
  clear.click();
  assert.equal(clear.textContent, '清除已存 Key');
  clear.click();
  input(key, '  fixture-replacement-key  ');
  assert.equal(clear.textContent, '清除已存 Key');
  app.router.put(preferencesPath, ({ body }) => ({
    ...body,
    approvalReviewApi: { protocol: 'messages', baseUrl: '', model: 'gateway-reviewer', apiKeyConfigured: true },
  }));
  query('#assistantPrefsSave').click();
  await settle();
  assert.deepEqual(requests('PUT', preferencesPath).map(call => call.body.approvalReviewApi), [
    { protocol: 'messages', baseUrl: '', model: 'gateway-reviewer', apiKey: 'fixture-replacement-key' },
  ]);
  assert.equal(field('approvalReviewApiKey').value, '');
  assert.equal(query('#assistantPrefsSave').disabled, true);
});

test('assistant review API model discovery retries errors, filters choices, and discards stale results', async t => {
  const saved = {
    ...preferences,
    approvalReviewMode: 'api',
    approvalReviewApi: { protocol: 'gemini', baseUrl: '', model: 'gemini-review', apiKeyConfigured: true },
  };
  const { app, query, field, input, requests } = await settings(t, { saved });
  const panel = query('#assistantPrefsApiProbePanel');
  const probe = query('#assistantPrefsApiProbeBtn');
  app.router.post(probePath, { error: 'Model service temporarily busy' }, 503);
  probe.click();
  assert.equal(probe.disabled, true);
  assert.match(panel.querySelector('[role="status"]').textContent, /正在获取可用模型/);
  await settle();
  assert.equal(probe.disabled, false);
  assert.equal(panel.querySelector('[role="alert"]').textContent, 'Model service temporarily busy');

  const models = [{ id: 'gemini-review', name: 'Current' }, { id: 'gemini-fast', name: 'Fast Review' }];
  app.router.post(probePath, { models });
  query('[data-api-probe-retry]').click();
  await settle();
  const search = query('#assistantPrefsApiProbeSearch');
  assert.equal(app.document.activeElement, search);
  assert.match(query('#assistantPrefsApiProbeCount').textContent, /共 2/);
  assert.equal(query('[data-api-model="gemini-review"]').classList.contains('is-selected'), true);

  input(search, 'unknown');
  assert.equal(query('#assistantPrefsApiProbeNoMatch').hidden, false);
  input(search, ' Fast Review ');
  assert.equal(query('#assistantPrefsApiProbeNoMatch').hidden, true);
  assert.match(query('#assistantPrefsApiProbeCount').textContent, /匹配 1 \/ 2/);
  const newModel = query('[data-api-model="gemini-fast"]');
  assert.equal(query('[data-api-model="gemini-review"]').hidden, true);
  newModel.click();
  assert.equal(field('approvalReviewApiModel').value, 'gemini-fast');
  assert.equal(newModel.classList.contains('is-selected'), true);
  assert.equal(query('[data-api-model="gemini-review"] .asst-picker-check'), null);
  assert.equal(query('#assistantPrefsSave').disabled, false);
  query('[data-api-probe-close]').click();
  assert.equal(panel.hidden, true);

  const pending = Promise.withResolvers();
  app.router.post(probePath, () => pending.promise);
  probe.click();
  const base = field('approvalReviewApiBaseUrl');
  input(base, 'https://generativelanguage.googleapis.com/v1beta');
  base.dispatchEvent(new app.window.Event('change', { bubbles: true }));
  pending.resolve({ models });
  await settle();
  assert.equal(probe.disabled, false);
  assert.equal(panel.hidden, true);
  assert.equal(panel.childElementCount, 0);
  assert.deepEqual(requests('POST', probePath).map(call => call.body), Array.from({ length: 3 }, () => ({
    protocol: 'gemini', baseUrl: '', apiKey: '', apiKeyClear: false,
  })));

  app.router.put(preferencesPath, ({ body }) => ({
    ...body,
    approvalReviewApi: { ...body.approvalReviewApi, apiKeyConfigured: true },
  }));
  query('#assistantPrefsSave').click();
  await settle();
  assert.deepEqual(requests('PUT', preferencesPath).map(call => call.body.approvalReviewApi), [
    { protocol: 'gemini', baseUrl: 'https://generativelanguage.googleapis.com/v1beta', model: 'gemini-fast' },
  ]);
});
