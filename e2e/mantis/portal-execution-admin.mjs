// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const base = env.PORTAL_BASE;
const origin = new URL(base).origin;
const runner = env.PORTAL_CHAT_RUNNER;
const project = "portal-first";
const accounts = JSON.parse(env.PORTAL_ADMIN_ACCOUNTS);
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });
const urls = new URLSearchParams({ hubProject: project, project, site: env.PORTAL_EXECUTION_ADDRESS });
const link = menu => base + "#/execution/admin/" + menu + "?" + urls;

async function signIn(account) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(20_000);
  const login = await page.request.post(base + "api/auth/password", {
    headers: { Origin: origin }, data: { login: account.login, password: account.password },
  });
  assert.equal(login.status(), 200, await login.text());
  return page;
}

async function read(page, path) {
  const result = await page.request.get(base + "api/" + path);
  assert.equal(result.status(), 200, await result.text());
  return result.json();
}

const button = (container, name) => container.getByRole("button", { name, exact: true });
const row = (page, name) => page.getByRole("row").filter({ has: page.getByRole("cell", { name, exact: true }) });
const save = (page, method, path, dialog, label = "保存") =>
  Promise.all([
    page.waitForResponse(response => response.url() === base + "api/" + path && response.request().method() === method),
    button(dialog, label).click(),
  ]).then(([response]) => response);

async function create(page, kind, title, name, field, value, path = kind) {
  await page.goto(link(kind));
  await button(page, "新建").click();
  const dialog = page.getByRole("dialog", { name: "新建 · " + title });
  await dialog.getByRole("textbox", { name: "名称", exact: true }).fill(name);
  await dialog.getByRole("textbox", { name: field, exact: true }).fill(value);
  const stored = await save(page, "PUT", path, dialog);
  assert.equal(stored.status(), 200, await stored.text());
  await row(page, name).waitFor();
  return stored;
}


async function callBinding(page, operation, call) {
  return page.evaluate(async ({ base, operation, call }) => {
    const binding = performance.getEntriesByType("resource").find(entry => /\/mantis_execution-[^/]+\.js$/.test(entry.name));
    if (!binding) throw new Error("Missing execution WASM adapter");
    const sdk = await import(binding.name);
    const response = await sdk.fetchExecutionOperation(base, JSON.stringify({ operation, call }), new AbortController().signal);
    return response.status;
  }, { base, operation, call });
}

async function verifyAccess(owner, member, viewer) {
  await owner.goto(link("credentials"));
  await button(owner, "新建凭证").click();
  const credentialName = "SDK isolated project credential";
  const projectPath = "projects/" + project + "/credentials";
  const credentialDialog = owner.getByRole("dialog", { name: "新建凭证" });
  await credentialDialog.getByLabel("凭证名称").fill(credentialName);
  const fixtureValue = "mantis-local-test-project-value";
  await credentialDialog.getByLabel("凭证值").fill(fixtureValue);
  const created = await save(owner, "POST", projectPath, credentialDialog);
  assert.equal(created.status(), 201);
  const metadata = await created.json();
  assert.ok(!JSON.stringify(metadata).includes(fixtureValue));
  const credentialId = metadata.id;
  await button(row(owner, credentialName), "编辑").click();
  const edit = owner.getByRole("dialog", { name: "编辑凭证" });
  assert.equal(await edit.getByLabel("凭证值").inputValue(), "");
  await edit.getByLabel("变量名").fill("RENAMED_SERVICE_TOKEN");
  const updated = await save(owner, "PUT", projectPath + "/" + credentialId, edit);
  assert.equal(updated.status(), 200);
  assert.deepEqual(updated.request().postDataJSON().fields, [{ name: "RENAMED_SERVICE_TOKEN", previousName: "SERVICE_TOKEN" }]);
  assert.deepEqual((await updated.json()).variables, ["RENAMED_SERVICE_TOKEN"]);

  await member.goto(link("credentials"));
  await row(member, credentialName).waitFor();
  assert.equal(await button(member, "新建凭证").count(), 0);
  const memberMetadata = await read(member, projectPath);
  assert.equal(memberMetadata.canManage, false);
  assert.ok(!JSON.stringify(memberMetadata).includes(fixtureValue));
  const memberDenied = await callBinding(member, "access", { action: "deleteProjectCredential", projectId: project, credentialId });
  assert.equal(memberDenied, 403);
  await viewer.goto(link("credentials"));
  await viewer.getByRole("heading", { name: "项目凭证", exact: true }).waitFor();
  const viewerDenied = await callBinding(viewer, "access", { action: "listProjectCredentials", projectId: project });
  assert.equal(viewerDenied, 403);

  await owner.goto(link("tokens"));
  await button(owner, "创建令牌").click();
  const tokenName = "SDK one-time personal token";
  const tokenDialog = owner.getByRole("dialog", { name: "创建令牌" });
  await tokenDialog.getByLabel("名称").fill(tokenName);
  const issued = await save(owner, "POST", "auth/tokens", tokenDialog);
  assert.equal(issued.status(), 201);
  assert.equal(issued.headers()["cache-control"], "no-store");
  const { token, metadata: tokenMetadata } = await issued.json();
  assert.ok(token.startsWith("afp_"));
  const revealed = owner.getByRole("dialog", { name: "个人 API 令牌", exact: true });
  assert.ok(await revealed.getByLabel("一次性值").inputValue() === token);
  await button(revealed, "完成").click();
  assert.ok(!JSON.stringify(await read(owner, "auth/tokens")).includes(token));
  const otherRevocation = await callBinding(member, "access", { action: "revokePersonalToken", tokenId: tokenMetadata.id });
  assert.equal(otherRevocation, 404);
  const service = await browser.newContext();
  try {
    const headers = { Authorization: "Bearer " + token };
    assert.equal((await service.request.get(base + "api/projects", { headers })).status(), 200);
    assert.equal((await service.request.get(base + "api/auth/tokens", { headers })).status(), 401);
    await button(row(owner, tokenName), "撤销").click();
    const revoke = await save(owner, "DELETE", "auth/tokens/" + tokenMetadata.id,
      owner.getByRole("dialog", { name: "撤销令牌", exact: true }), "确认");
    assert.equal(revoke.status(), 200);
    assert.equal((await service.request.get(base + "api/projects", { headers })).status(), 401);
  } finally {
    await service.close();
  }

  await member.goto(link("models"));
  await button(row(member, "cursor"), "配置").click();
  const model = member.getByRole("dialog", { name: "cursor", exact: true });
  await model.getByLabel("服务地址").fill("https://example.invalid/v1");
  await model.getByLabel("模型 ID（每行一个）").fill("mantis-test-model");
  const modelSecret = "mantis-local-test-model-key";
  await model.getByLabel("新的 API 密钥").fill(modelSecret);
  const modelPath = "users/" + accounts.member.id + "/credentials";
  const modelUpdated = await save(member, "PUT", modelPath, model);
  assert.equal(modelUpdated.status(), 200);
  const cursor = (await modelUpdated.json()).agentCliCredentials.cursor;
  assert.equal(cursor.apiKeyConfigured, true);
  assert.deepEqual(cursor.models.map(item => item.id), ["mantis-test-model"]);
  assert.ok(!JSON.stringify(cursor).includes(modelSecret));
  await button(row(member, "cursor"), "配置").click();
  await model.getByLabel("清除已保存的密钥").check();
  const modelCleared = await save(member, "PUT", modelPath, model);
  assert.equal(modelCleared.status(), 200);
  assert.equal((await modelCleared.json()).agentCliCredentials?.cursor?.apiKeyConfigured === true, false);

  assert.equal(await callBinding(viewer, "access", { action: "setPlatformAdmin", loginName: accounts.viewer.login, enabled: true }), 403);
  await owner.goto(link("platform-access"));
  await button(owner, "添加管理员").click();
  const grant = owner.getByRole("dialog", { name: "添加管理员", exact: true });
  await grant.getByLabel("账号").fill(accounts.viewer.login);
  const granted = await save(owner, "PUT", "platform/admins", grant);
  assert.equal(granted.status(), 200);
  assert.ok((await granted.json()).some(admin => admin.loginName === accounts.viewer.login));
  assert.equal(await callBinding(viewer, "access", { action: "listPlatformAdmins" }), 200);
  await button(row(owner, accounts.viewer.login), "撤销管理员").click();
  const revokedAdmin = await save(owner, "PUT", "platform/admins",
    owner.getByRole("dialog", { name: "撤销管理员", exact: true }), "确认");
  assert.equal(revokedAdmin.status(), 200);
  assert.equal(await callBinding(viewer, "access", { action: "listPlatformAdmins" }), 403);

  await owner.goto(link("credentials"));
  await button(row(owner, credentialName), "删除").click();
  const removed = await save(owner, "DELETE", projectPath + "/" + credentialId,
    owner.getByRole("dialog", { name: "删除凭证" }), "确认");
  assert.equal(removed.status(), 204);
  assert.ok(!(await read(owner, projectPath)).credentials.some(item => item.id === credentialId));
  return { credential: credentialId, memberDenied, viewerDenied, tokenRevoked: true, otherRevocation,
    modelKeyCleared: true, adminGrantAndRevoke: true };
}


async function verifyOperations(owner, member, viewer) {
  await owner.goto(link("settings"));
  await button(owner, "编辑偏好").click();
  const preferences = owner.getByRole("dialog", { name: "编辑偏好" });
  const instructions = "Keep this disposable project review concise.";
  await preferences.getByLabel("自定义指令").fill(instructions);
  const preferencesSaved = await save(owner, "PUT", "assistant/preferences", preferences);
  assert.equal(preferencesSaved.status(), 200, await preferencesSaved.text());
  assert.equal((await read(owner, "assistant/preferences")).instructions, instructions);

  await member.goto(link("collaboration"));
  await button(member, "新建协作空间").click();
  const collab = member.getByRole("dialog", { name: "新建协作空间" });
  const spaceName = "SDK schedule coordination";
  await collab.getByLabel("标题").fill(spaceName);
  await collab.getByLabel("说明").fill("Review results together.");
  const spaceCreated = await save(member, "POST", "spaces", collab);
  assert.equal(spaceCreated.status(), 201, await spaceCreated.text());
  await row(member, spaceName).waitFor();
  const spaces = await read(member, "spaces?projectId=" + project);
  const space = spaces.find(item => item.title === spaceName);
  assert.ok(space?.id);
  await viewer.goto(link("collaboration"));
  await row(viewer, spaceName).waitFor();
  assert.equal(await button(viewer, "新建协作空间").count(), 0);
  assert.equal(await callBinding(viewer, "operations", {
    action: "createSpace", input: { projectId: project, title: "Rejected write", summary: "" },
  }), 403);

  await owner.goto(link("schedules"));
  const schedule = owner.getByRole("dialog", { name: "调度配置" });
  await button(owner, "新建调度").click();
  const triggerName = "SDK trigger fallback";
  await schedule.getByLabel("名称").fill(triggerName);
  await schedule.getByRole("combobox", { name: "默认 LOOP" }).click();
  await owner.getByRole("option", { name: project + " workflow", exact: true }).click();
  await schedule.getByLabel("优先使用需求绑定的 LOOP").check();
  const triggerSaved = await save(owner, "PUT", "schedule-jobs", schedule);
  assert.equal(triggerSaved.status(), 200, await triggerSaved.text());
  const trigger = await triggerSaved.json();
  assert.equal(trigger.workflowId, project + "-gate");
  assert.equal(trigger.useIssueWorkflow, true);
  await button(row(owner, triggerName), "删除").click();
  assert.equal((await save(owner, "DELETE", "schedule-jobs/" + trigger.id,
    owner.getByRole("dialog", { name: "删除调度" }), "确认")).status(), 200);

  await button(owner, "新建调度").click();
  const name = "SDK Codex schedule";
  const prompt = "Reply exactly MANTIS_SCHEDULE_OK. Do not open or edit any files.";
  await schedule.getByLabel("名称").fill(name);
  await schedule.getByRole("combobox", { name: "任务类别" }).click();
  await owner.getByRole("option", { name: "AI 定时任务", exact: true }).click();
  await schedule.getByLabel("提示词").fill(prompt);
  await schedule.getByLabel("模型", { exact: true }).fill("codex:default");
  await schedule.getByRole("spinbutton", { name: "间隔（秒）" }).fill("86400");
  const saved = await save(owner, "PUT", "schedule-jobs", schedule);
  assert.equal(saved.status(), 200, await saved.text());
  const job = await saved.json();
  assert.equal(job.enabled, false);
  const task = row(owner, name);
  await button(task, "立即运行").click();
  const started = await save(owner, "POST", "schedule-jobs/" + job.id + "/run",
    owner.getByRole("dialog", { name: "立即运行", exact: true }), "确认");
  assert.equal(started.status(), 202, await started.text());
  await button(task, "历史").click();
  const history = owner.getByRole("table", { name: "调度历史" });
  await history.getByRole("cell", { name: "success", exact: true }).waitFor({ timeout: 75_000 }).catch(async error => {
    const executions = await read(owner, "schedule-job-executions?projectId=" + project + "&jobId=" + job.id);
    throw new Error("Scheduled Codex run failed: " + JSON.stringify(executions.map(({status, error}) => ({status, error}))), { cause: error });
  });
  const [run, ...others] = await read(owner, "schedule-job-executions?projectId=" + project + "&jobId=" + job.id);
  assert.deepEqual(others, []);
  assert.equal(run.status, "success");
  assert.equal(run.triggerOrigin, "manual_run");
  assert.ok(run.sessionId && run.traceId);
  assert.match(run.assistantMessage, /MANTIS_SCHEDULE_OK/);
  const session = await read(owner, "assistant/sessions/" + run.sessionId + "?projectId=" + project);
  assert.equal(session.executionTarget?.runnerId, runner);

  for (const enabled of [true, false]) {
    await button(task, enabled ? "启用" : "停用").click();
    const switched = await save(owner, "POST", "schedule-jobs/" + job.id + "/enabled",
      owner.getByRole("dialog", { name: "更改调度状态" }), "确认");
    assert.equal(switched.status(), 200, await switched.text());
    const state = await switched.json();
    assert.equal(state.enabled, enabled);
    assert.equal(state.assistantPrompt, prompt);
    assert.equal(state.runAsUserId, job.runAsUserId);
  }
  await viewer.goto(link("schedules"));
  const viewerJob = row(viewer, name);
  await button(viewerJob, "历史").click();
  await viewer.getByRole("table", { name: "调度历史" }).getByRole("cell", { name: "success", exact: true }).waitFor();
  assert.equal(await button(viewerJob, "立即运行").count(), 0);
  const viewerStatuses = await Promise.all([
    callBinding(viewer, "operations", { action: "setScheduleEnabled", jobId: job.id, enabled: true }),
    callBinding(viewer, "operations", { action: "runSchedule", jobId: job.id }),
  ]);
  assert.deepEqual(viewerStatuses, [403, 403]);

  await owner.goto(link("evolution"));
  await owner.getByText(/待审核 · /).waitFor();
  assert.equal((await read(owner, "evolution/overview?projectId=" + project)).projectId, project);
  await owner.goto(link("usage"));
  await owner.getByRole("combobox", { name: "来源" }).click();
  const analytics = owner.waitForResponse(response => response.url() ===
    base + "api/analytics?projectId=" + project + "&origin=external");
  await owner.getByRole("option", { name: "外部", exact: true }).click();
  const metrics = await analytics;
  assert.equal(metrics.status(), 200, await metrics.text());
  assert.ok((await metrics.json()).summary);
  return { preferencesUpdated: true, collaborationSpace: space.id, trigger: trigger.id, job: job.id, session: run.sessionId,
    trace: run.traceId, scheduler: run.status, viewerStatuses, evolution: 200, analytics: metrics.status() };
}


async function verifyConnections(owner, member, viewer) {
  await owner.goto(link("bots"));
  await button(owner, "新建机器人").click();
  const botName = "SDK disabled WeCom";
  const botDialog = owner.getByRole("dialog", { name: "新建机器人" });
  await botDialog.getByLabel("名称").fill(botName);
  await botDialog.getByLabel("应用 ID").fill("mantis-wecom-fixture");
  const botSecret = "sdk-disposable-wecom-fixture";
  await botDialog.getByLabel("Secret").fill(botSecret);
  const created = await save(owner, "POST", "notification-bots", botDialog);
  assert.equal(created.status(), 200);
  const bot = await created.json();
  assert.equal(bot.enabled, false);
  assert.ok(bot.secretConfigured && !JSON.stringify(bot).includes(botSecret));
  await button(row(owner, botName), "编辑").click();
  const renamed = "SDK disabled WeCom renamed";
  const botEdit = owner.getByRole("dialog", { name: "编辑机器人" });
  await botEdit.getByLabel("名称").fill(renamed);
  assert.equal(await botEdit.getByLabel("Secret", { exact: true }).inputValue(), "");
  const changed = await save(owner, "PUT", "notification-bots/" + bot.id, botEdit);
  assert.equal(changed.status(), 200);
  assert.equal(changed.request().postDataJSON().configVersion, bot.configVersion);
  assert.equal((await changed.json()).secretConfigured, true);
  await member.goto(link("bots"));
  await row(member, renamed).waitFor();
  assert.equal(await button(row(member, renamed), "编辑").count(), 0);
  const memberBotDenied = await callBinding(member, "connections", { action: "deleteBot", id: bot.id });
  assert.equal(memberBotDenied, 403);
  await viewer.goto(link("bots"));
  await row(viewer, renamed).waitFor();
  assert.equal(await button(viewer, "新建机器人").count(), 0);
  const viewerSessionsDenied = await callBinding(viewer, "connections", { action: "listBotSessions", id: bot.id });
  assert.equal(viewerSessionsDenied, 403);
  await button(row(owner, renamed), "删除").click();
  assert.equal((await save(owner, "DELETE", "notification-bots/" + bot.id,
    owner.getByRole("dialog", { name: "删除机器人" }), "确认")).status(), 200);

  await owner.goto(link("knowledge"));
  await button(owner, "添加知识源").click();
  const knowledge = owner.getByRole("dialog", { name: "添加知识源" });
  await knowledge.getByRole("combobox", { name: "类型" }).click();
  await owner.getByRole("option", { name: /Obsidian/ }).click();
  const vaultName = "SDK vault fixture";
  await knowledge.getByLabel("名称").fill(vaultName);
  await knowledge.getByLabel("服务地址").fill(env.PORTAL_KNOWLEDGE_ADDRESS);
  await knowledge.getByLabel("新的令牌").fill(env.PORTAL_KNOWLEDGE_FIXTURE_TOKEN);
  const vault = await save(owner, "POST", "knowledge/connectors", knowledge);
  assert.equal(vault.status(), 201);
  const connector = await vault.json();
  assert.ok(!JSON.stringify(connector).includes(env.PORTAL_KNOWLEDGE_FIXTURE_TOKEN));
  const knowledgePath = "knowledge/connectors/" + connector.id;
  await button(row(owner, vaultName), "检查连接").click();
  const checked = await save(owner, "POST", knowledgePath + "/check",
    owner.getByRole("dialog", { name: "检查连接" }), "确认");
  assert.equal(checked.status(), 200);
  const check = await checked.json();
  assert.equal(check.ok, true, check.error);
  assert.equal(check.sources[0].name, "notes");
  const foreignVaultDenied = await callBinding(viewer, "connections", { action: "deleteConnector", id: connector.id });
  assert.equal(foreignVaultDenied, 404);
  await button(row(owner, vaultName), "删除").click();
  assert.equal((await save(owner, "DELETE", knowledgePath,
    owner.getByRole("dialog", { name: "删除知识源" }), "确认")).status(), 200);

  await owner.goto(link("integrations"));
  const gongfengStatus = await read(owner, "auth/gongfeng");
  assert.equal(gongfengStatus.enabled, true, JSON.stringify(gongfengStatus));
  const gongfeng = owner.locator("a").filter({ hasText: "授权工蜂" });
  const gongfengUrl = await gongfeng.getAttribute("href").catch(async error => {
    throw new Error((await owner.locator("body").innerText()).slice(-700), { cause: error });
  });
  assert.equal(gongfengUrl, base + "api/auth/gongfeng/start");
  const begin = await owner.request.get(gongfengUrl, { maxRedirects: 0 });
  assert.equal(begin.status(), 302);
  assert.equal(new URL(begin.headers().location).host, "gongfeng.example.test");
  const callback = await owner.request.get(base + "api/knowledge/oauth/callback", { maxRedirects: 0 });
  assert.equal(callback.status(), 303);
  const completion = await owner.request.get(new URL(callback.headers().location, base).href);
  assert.equal(completion.status(), 200);
  assert.match(await completion.text(), /src="\.\/knowledge-oauth-done\.js"/);
  assert.equal((await owner.request.get(base + "knowledge-oauth-done.js")).status(), 200);

  await button(owner, "配置 GitHub OAuth").click();
  const gitHub = owner.getByRole("dialog", { name: "配置 GitHub OAuth" });
  const fixtureClientId = "mantis_test_client_fixture";
  await gitHub.getByLabel("Client ID").fill(fixtureClientId);
  const config = await save(owner, "PUT", "auth/github/config", gitHub);
  assert.equal(config.status(), 200);
  assert.equal((await config.json()).clientId, fixtureClientId);
  assert.equal(await callBinding(viewer, "connections", { action: "configureGitHub", clientId: fixtureClientId }), 403);

  await button(owner, "配置同步").click();
  const sync = owner.getByRole("dialog", { name: "配置同步" });
  await sync.getByRole("spinbutton", { name: "同步间隔（秒）" }).fill("600");
  const syncSaved = await save(owner, "PUT", "sync/config", sync);
  assert.equal(syncSaved.status(), 200);
  const syncStatus = await read(owner, "sync/status");
  assert.equal(syncStatus.config.autoSyncEnabled, false);
  assert.equal(syncStatus.config.autoSyncIntervalSec, 600);

  await owner.goto(link("platform"));
  await button(owner, "编辑地址").click();
  const address = owner.getByRole("dialog", { name: "编辑地址" });
  await address.getByLabel("对外地址").fill("https://mantis.example.invalid");
  const changedAddress = await save(owner, "PUT", "platform/public-url", address);
  assert.equal(changedAddress.status(), 200);
  assert.equal((await changedAddress.json()).stored, "https://mantis.example.invalid");
  await button(owner, "清除保存的地址").click();
  const clearedAddress = await save(owner, "DELETE", "platform/public-url",
    owner.getByRole("dialog", { name: "清除保存的地址" }), "确认");
  assert.equal(clearedAddress.status(), 200);
  assert.ok(!(await clearedAddress.json()).stored);
  assert.equal(await callBinding(viewer, "connections", { action: "getPublicAddress" }), 403);

  await button(owner, "创建账号").click();
  const accountName = "mantis-fixture-managed";
  const pass = "isolated-fixture-password-" + Date.now();
  const account = owner.getByRole("dialog", { name: "创建账号" });
  await account.getByLabel("账号").fill(accountName);
  await account.getByLabel("新密码").fill(pass);
  const createdAccount = await save(owner, "POST", "platform/accounts", account);
  assert.equal(createdAccount.status(), 201);
  const { userId } = await createdAccount.json();
  assert.ok(!JSON.stringify(await read(owner, "platform/accounts")).includes(pass));
  const replacement = pass + "-rotated";
  await button(row(owner, accountName), "重置密码").click();
  const rotation = owner.getByRole("dialog", { name: "重置密码" });
  await rotation.getByLabel("新密码").fill(replacement);
  const reset = await save(owner, "PUT", "platform/accounts/" + userId + "/password", rotation);
  assert.equal(reset.status(), 200);
  const context = await browser.newContext();
  try {
    const signInManaged = password => context.request.post(base + "api/auth/password", {
      headers: { Origin: origin }, data: { login: accountName, password },
    });
    assert.equal((await signInManaged(pass)).status(), 401);
    assert.equal((await signInManaged(replacement)).status(), 200);
  } finally {
    await context.close();
  }
  return { bot: bot.id, memberBotDenied, viewerSessionsDenied, connector: connector.id, connectorCheck: check.ok,
    foreignVaultDenied, gongfengStart: begin.status(), knowledgeCallbackPage: completion.status(),
    syncInterval: syncStatus.config.autoSyncIntervalSec, account: userId, accountPasswordReset: true, publicAddressCleared: true };
}

try {
  const owner = await signIn({ login: "portal-execution-user", password: env.PORTAL_EXECUTION_PASSWORD });
  const errors = [];
  owner.on("pageerror", error => errors.push(error.message));
  await owner.goto(link("runners"));
  const machine = row(owner, "Team Chat Codex");
  await machine.getByRole("cell", { name: "online", exact: true }).waitFor();
  await button(machine, "并发上限").click();
  const limit = owner.getByRole("dialog", { name: "并发上限" });
  await limit.getByRole("spinbutton", { name: "任务数" }).fill("0");
  const updated = await save(owner, "PUT", "runners/" + runner + "/run-limit", limit);
  assert.equal(updated.status(), 200, await updated.text());
  assert.equal((await updated.json()).runLimit, 0);

  await button(owner, "设置默认机器").click();
  const preferences = owner.getByRole("dialog", { name: "设置默认机器" });
  await preferences.getByRole("combobox", { name: "执行目标" }).click();
  await owner.getByRole("option", { name: "自动选择" }).waitFor();
  assert.equal(await owner.getByRole("option", { name: "Team Chat Codex", exact: true }).count(), 0);
  await owner.keyboard.press("Escape");
  await button(preferences, "取消").click();

  await button(machine, "共享项目").click();
  const shares = owner.getByRole("dialog", { name: "共享项目" });
  await shares.getByRole("combobox", { name: "项目" }).click();
  await owner.getByRole("option", { name: project, exact: true }).click();
  await owner.keyboard.press("Escape");
  const shared = await save(owner, "PUT", "runners/" + runner + "/shared-projects", shares);
  assert.equal(shared.status(), 200, await shared.text());

  await button(owner, "设置默认机器").click();
  await preferences.getByRole("combobox", { name: "执行目标" }).click();
  await owner.getByRole("option", { name: "Team Chat Codex", exact: true }).click();
  const assigned = await save(owner, "PUT", "runners/default?projectId=" + project, preferences);
  assert.equal(assigned.status(), 200, await assigned.text());
  assert.equal((await read(owner, "runners/default?projectId=" + project)).projectRunnerId, runner);

  await button(machine, "特权沙箱").click();
  const privileged = await save(owner, "PUT", "runners/" + runner + "/privileged-sandbox",
    owner.getByRole("dialog", { name: "特权沙箱" }));
  assert.equal(privileged.status(), 204, await privileged.text());
  assert.equal(privileged.request().postDataJSON().allowed, false);

  await button(machine, "详情").click();
  const runtime = row(owner, "codex");
  await button(runtime, "配置运行环境").click();
  const runtimeForm = owner.getByRole("dialog", { name: "codex" });
  await runtimeForm.getByLabel("保存后检查运行环境").check();
  const testing = owner.waitForResponse(response => response.url() === base + "api/runners/runtimes/test" &&
    response.request().method() === "POST", { timeout: 40_000 });
  const runtimeUpdate = await save(owner, "PUT", "runners/runtimes", runtimeForm);
  assert.equal(runtimeUpdate.status(), 200, await runtimeUpdate.text());
  const tested = await testing;
  assert.equal(tested.status(), 200, await tested.text());
  await owner.getByText("检查通过", { exact: true }).waitFor();

  const sandbox = await create(owner, "sandboxes", "沙箱", "SDK native sandbox", "描述", "Native admin proof");
  const sandboxId = sandbox.request().postDataJSON().id;
  const member = await signIn(accounts.member);
  const role = await create(member, "agents", "Agent 角色", "SDK reviewer", "角色提示词", "Review version one");
  const agentId = (await role.json()).id;
  await button(row(member, "SDK reviewer"), "编辑").click();
  const editor = member.getByRole("dialog", { name: "编辑 · Agent 角色" });
  await editor.getByRole("textbox", { name: "角色提示词", exact: true }).fill("Review version two");
  const edited = await save(member, "PUT", "agents", editor);
  assert.equal(edited.status(), 200, await edited.text());
  assert.equal((await edited.json()).prompt, "Review version two");
  const revisions = await read(member, "agents/" + agentId + "/revisions");
  const prior = revisions.find(item => item.payload.prompt === "Review version one");
  assert.ok(prior?.id, "The previous role definition must be restorable");
  await button(row(member, "SDK reviewer"), "版本").click();
  await button(row(member, String(prior.version || prior.revision || prior.id)), "恢复").click();
  const restored = await save(member, "POST", "agents/" + agentId + "/revisions/" + prior.id + "/restore",
    member.getByRole("dialog", { name: "恢复角色版本" }), "确认");
  assert.equal(restored.status(), 200, await restored.text());
  assert.equal((await restored.json()).prompt, "Review version one");

  const viewer = await signIn(accounts.viewer);
  await viewer.goto(link("agents"));
  const viewedRole = row(viewer, "SDK reviewer");
  await button(viewedRole, "查看").waitFor();
  assert.equal(await button(viewer, "新建").count(), 0);
  assert.equal(await button(viewedRole, "删除").count(), 0);
  const denied = await viewer.evaluate(async ({ base, project, agentId, runner }) => {
    const binding = performance.getEntriesByType("resource").find(entry => /\/mantis_execution-[^/]+\.js$/.test(entry.name));
    if (!binding) throw new Error("Missing Rust WASM adapter");
    const sdk = await import(binding.name);
    const operations = [
      { action: "saveCatalog", kind: "agents", input: { id: agentId, projectId: project, name: "Denied update" } },
      { action: "setRunnerRunLimit", runnerId: runner, runLimit: 2 },
    ];
    return Promise.all(operations.map(async call => {
      const response = await sdk.fetchExecutionOperation(base, JSON.stringify({ operation: "admin", call }), new AbortController().signal);
      return response.status;
    }));
  }, { base, project, agentId, runner });
  assert.deepEqual(denied, [403, 403]);

  await owner.goto(link("sandboxes"));
  await button(row(owner, "SDK native sandbox"), "删除").click();
  const removed = await save(owner, "DELETE", "sandboxes?id=" + sandboxId, owner.getByRole("dialog", { name: "删除资产" }), "确认");
  assert.ok([200, 204].includes(removed.status()), await removed.text());
  await row(owner, "SDK native sandbox").waitFor({ state: "detached" });
  const catalogs = {};
  for (const { kind, title, field, value, path = kind } of [
    { kind: "rules", title: "规则", field: "规则正文", value: "Review changes before approving." },
    { kind: "skills", title: "Skills", field: "SKILL.md", value: "# Review checklist" },
    { kind: "mcp", title: "MCP 服务", field: "URL", value: "http://127.0.0.1:1/mcp", path: "mcp-servers" },
  ]) {
    const name = "SDK proof " + kind;
    const created = await create(owner, kind, title, name, field, value, path);
    const id = created.request().postDataJSON().id;
    await button(row(owner, name), "删除").click();
    const deleted = await save(owner, "DELETE", path + "?id=" + id, owner.getByRole("dialog", { name: "删除资产" }), "确认");
    assert.ok([200, 204].includes(deleted.status()), await deleted.text());
    await row(owner, name).waitFor({ state: "detached" });
    catalogs[kind] = id;
  }
  const access = await verifyAccess(owner, member, viewer);
  const operations = await verifyOperations(owner, member, viewer);
  const connections = await verifyConnections(owner, member, viewer);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ runner, runLimit: 0, sharedProject: project, projectDefault: runner, codexRuntime: 200,
    privilegedSandbox: privileged.status(), sandbox: sandboxId, agent: agentId, restoredRevision: prior.id,
    viewerWrite: denied, catalogs, access, operations, connections }));
} finally {
  await browser.close();
}
