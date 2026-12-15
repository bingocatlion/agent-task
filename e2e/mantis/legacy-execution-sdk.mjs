// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { executionRouteAudit } from "./execution-route-audit.mjs";

const { origin, project, run, runner, owner, viewer, member, maintainer, expired, password, rollout, initialFrame, evaluation, canary, clarificationFixture, trackerFixture, notificationFixture, previewFixture, conversationFixture, knowledgeFixture, legacyKnowledgeFixture, metricsTemplateSeed, gitCredentialFixture, modelFixture, mcpUploadZip } =
  JSON.parse(process.env.MANTIS_LEGACY_SDK_FIXTURE);
const { chromium } = await import(pathToFileURL(process.env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: process.env.MANTIS_EXECUTION_CHROMIUM ?? "chrome", headless: true });
const runPath = "/api/runs/" + run;
const streamPath = runPath + "/stream";
const approvalPath = runPath + "/approve";
const legacy = "/?projectId=" + project + "#/runs/" + run;
const explicit = legacy.replace("/?", "/?mantisLegacy=1&");
const routeAudit = executionRouteAudit(origin);

async function pageAs(cookie) {
  const context = await browser.newContext({ viewport: { width: 1350, height: 900 }, acceptDownloads: true });
  routeAudit.watch(context);
  if (cookie) await context.addCookies([{ name: "agentflow_user", value: cookie, url: origin, httpOnly: true }]);
  await context.addInitScript(() => {
    globalThis.capturedRequests = [];
    const fetch = window.fetch;
    window.fetch = function(input, options) {
      const address = new URL(input instanceof Request ? input.url : input, location.href);
      if (address.pathname.startsWith("/api/") || address.pathname === "/mcp") {
        const request = { path: address.pathname, search: address.search, method: input instanceof Request ? input.method : options?.method || "GET",
          rust: input instanceof Request && input.credentials === "same-origin" && input.redirect === "error", aborted: false };
        if (input instanceof Request) {
          request.cache = input.cache;
          request.prefer = input.headers.get("prefer");
          request.chatSession = input.headers.get("x-agentflow-chat-session");
          input.signal.addEventListener("abort", () => { request.aborted = true; }, { once: true });
        }
        capturedRequests.push(request);
      }
      return fetch.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(14000);
  return page;
}

async function verifyTransport(page, method, path) {
  await page.waitForFunction(({ method, path }) =>
    capturedRequests.some(item => item.method === method && item.path === path), { method, path })
    .catch(error => { throw new Error(`No request recorded for ${method} ${path}`, { cause: error }); });
  const matches = await page.evaluate(({ method, path }) =>
    capturedRequests.filter(item => item.method === method && item.path === path), { method, path });
  assert.ok(matches.every(item => item.rust), `${method} ${path} bypassed the SDK`);
  return matches.length;
}

const call = (page, path, method = "GET", body) => page.evaluate(async ({ path, method, body }) => {
  try {
    return { ok: true, body: await api(path, { method, body: body === undefined ? undefined : JSON.stringify(body) }) };
  } catch (error) {
    return { ok: false, status: error.status, error: error.message };
  }
}, { path, method, body });

async function waitForProof(read, accepts, label) {
  const until = Date.now() + 12000;
  let latest;
  do {
    latest = await read();
    if (accepts(latest)) return latest;
    await delay(150);
  } while (Date.now() < until);
  throw new Error(label + (latest?.status ? ": " + latest.status : ""));
}

async function verifyWorkbenchUtilities(lead, reader) {
  async function check(page, path, method = "GET", body, status) {
    const result = await call(page, path, method, body);
    const detail = method + " " + path + " " + result.error;
    if (status) assert.equal(result.status, status, detail);
    else assert.equal(result.ok, true, detail);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  const id = "legacy-sdk-import-asset";
  const importPath = "/api/mcp-servers/import";
  const asset = { id, name: "SDK bulk import fixture", projectId: project, scope: "project",
    transport: "http", url: "https://mcp-fixture.invalid/tools", headers: { Authorization: "Bearer fixture-import" } };
  const load = { mcpServers: { [id]: asset } };
  await check(reader, importPath, "POST", load, 403);
  const imported = await check(lead, importPath, "POST", load);
  assert.equal(imported.imported, 1);
  assert.equal(imported.servers[0].id, id);
  assert.ok(!JSON.stringify(imported).includes("fixture-import"));
  await check(lead, importPath, "POST",
    [{ ...asset, name: "Not persisted" }, { ...asset, id: id.toUpperCase() }], 400);
  const assets = await check(lead, "/api/mcp-servers?projectId=" + project);
  assert.equal(assets.find(item => item.id === id).name, asset.name);

  const keyPath = "/api/platform/codebuddy-key";
  const keyInput = { apiKey: "ck_browser_shared_fixture", internetEnvironment: "internal", models: ["glm-5.1", "kimi-k2.6"] };
  await check(reader, keyPath, "GET", undefined, 403);
  await check(reader, keyPath, "PUT", keyInput, 403);
  const saved = await check(lead, keyPath, "PUT", keyInput);
  assert.equal(saved.configured, true);
  assert.deepEqual(saved.models, keyInput.models);
  assert.ok(!JSON.stringify(saved).includes(keyInput.apiKey));
  const status = await check(lead, keyPath + "?environment=");
  assert.equal(status.configured, true);
  assert.equal(status.internetEnvironment, "internal");
  assert.ok(!JSON.stringify(status).includes(keyInput.apiKey));
  const explicitQuery = await lead.evaluate(path => capturedRequests.some(item => item.path === path && item.search === "?environment="), keyPath);
  assert.ok(explicitQuery);
  await check(reader, keyPath, "DELETE", undefined, 403);
  assert.equal((await check(lead, keyPath, "DELETE")).configured, false);

  const previewPath = runPath + "/preview";
  assert.equal((await check(reader, previewPath)).status, "ready");
  const session = await check(lead, previewPath + "/session", "POST", {});
  assert.equal(session.previewId, "legacy-sdk-preview");
  assert.equal(new URL(session.url, origin).origin, origin);
  assert.ok(new URL(session.url, origin).pathname.startsWith("/preview/"));
  await check(reader, previewPath + "/backend", "PUT", { backendUrl: "" }, 403);
  const update = await check(lead, previewPath + "/backend", "PUT", { backendUrl: "https://fixture.invalid/api" });
  assert.equal(update.preview.backendUrl, "https://fixture.invalid/api");
  assert.equal(update.session.backendUrl, update.preview.backendUrl);
  assert.equal((await check(lead, previewPath + "/backend", "PUT", { backendUrl: "" })).preview.backendUrl, "");

  const started = reader.waitForEvent("download");
  await reader.evaluate(id => downloadRunPreview(id), run);
  const archive = await started;
  assert.equal(archive.suggestedFilename(), "preview-" + run + ".zip");
  await verifyTransport(reader, "GET", previewPath + "/download");
  await archive.saveAs(previewFixture.zipPath);
  return { mcpImport: { persisted: id, conflictStatus: 400, viewerStatus: 403 },
    sharedKey: { administratorOnly: true, secretWriteOnly: true, emptyEnvironmentPreserved: true, cleared: true },
    archive: { sessionSameOrigin: true, memberSettingsRequired: true, filename: archive.suggestedFilename(),
      sha256: createHash("sha256").update(await readFile(previewFixture.zipPath)).digest("hex") } };
}

async function verifyNotifications() {
  const lead = await pageAs(owner);
  const contributor = await pageAs(member);
  const reader = await pageAs(viewer);
  const bindingPage = await pageAs(owner);
  const guest = await pageAs();
  const target = evaluation.project;
  const entry = origin + "/?mantisLegacy=1&projectId=" + target + "#/issues";
  const bots = "/api/notification-bots";
  const query = "?projectId=" + target;
  const botPath = bots + "/" + notificationFixture.bot;
  const listDeliveries = "/api/notification-deliveries" + query;
  const listPending = "/api/bot-interactions/pending" + query;
  const interaction = "/api/bot-interactions/" + notificationFixture.interaction;
  const deliveries = "/api/notification-deliveries/" + notificationFixture.delivery;
  const confirmDelivery = deliveries + "/confirm" + query + "&requestId=sdk-delivery-confirm&expectedGeneration=0";

  async function check(page, path, method = "GET", body, status) {
    const result = await call(page, path, method, body);
    const detail = method + " " + path + " " + result.error;
    if (status) assert.equal(result.status, status, detail);
    else assert.equal(result.ok, true, detail);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  async function openDraft(page, id, status) {
    const requestPath = "/api/bot-drafts/" + id;
    await page.goto("about:blank");
    const [result, response] = await Promise.all([
      page.goto(origin + "/bot-approve.html#draft=" + id),
      page.waitForResponse(value => new URL(value.url()).pathname === requestPath),
    ]);
    assert.equal(result.headers()["cache-control"], "no-store");
    assert.match(result.headers()["content-security-policy"], /'wasm-unsafe-eval'/);
    assert.ok(!result.headers()["content-security-policy"].includes("'unsafe-eval'"));
    assert.equal(response.status(), status);
    assert.equal(response.headers()["cache-control"], "no-store");
    await verifyTransport(page, "GET", requestPath);
    await verifyTransport(page, "GET", "/api/auth/current");
    assert.equal(new URL(page.url()).hash, "");
  }

  try {
    await Promise.all([lead, contributor, reader].map(page => page.goto(entry)));
    const botInput = { projectId: target, name: "Browser SDK test bot", botId: "browser-sdk-wecom",
      secret: "browser-sdk-fixture-secret", channel: "wecom", enabled: false, interactionEnabled: false,
      writeApproval: "confirm", model: "codex:gpt-5" };
    await check(reader, bots, "POST", botInput, 403);
    const created = await check(lead, bots, "POST", botInput);
    assert.equal(created.enabled, false);
    assert.equal(created.writeApproval, "confirm");
    assert.equal(created.model, botInput.model);
    const update = { ...botInput, secret: "", name: "Browser SDK test bot updated", configVersion: created.configVersion };
    const createdPath = bots + "/" + created.id;
    await check(contributor, createdPath, "PUT", update, 403);
    const updated = await check(lead, createdPath, "PUT", update);
    assert.equal(updated.name, update.name);
    assert.equal(updated.secretConfigured, true);
    const listed = await check(reader, bots + query);
    assert.equal(listed.find(item => item.id === updated.id).name, update.name);
    assert.ok(!JSON.stringify(listed).includes(botInput.secret));
    await check(reader, createdPath + "/sessions?q=fixture", "GET", undefined, 403);
    await check(lead, createdPath + "/tenant", "GET", undefined, 409);
    await check(lead, createdPath + "/tenant/confirm", "POST", { configVersion: updated.configVersion, tenantKey: "unused" }, 409);
    await check(lead, createdPath + "/test?requestId=sdk-no-target", "POST", undefined, 400);
    await check(lead, createdPath + "/targets/verify?requestId=sdk-no-target", "POST", { targetId: "unused" }, 409);
    assert.equal((await check(lead, createdPath, "DELETE")).ok, true);
    assert.ok(!(await check(reader, bots + query)).some(item => item.id === created.id));

    const preview = await check(reader, "/api/notification-preview", "POST",
      { projectId: target, sourceType: "run", binding: { botId: notificationFixture.bot, scope: "run",
        events: ["succeeded"], template: "{{project}} · {{status}}" } });
    assert.match(preview.content, /LOOP 已完成/);
    await check(contributor, "/api/notification-deliveries?projectId=" + project, "GET", undefined, 403);
    const original = await check(reader, listDeliveries);
    assert.equal(original.find(item => item.id === notificationFixture.delivery).status, "send_unknown");
    assert.ok(!JSON.stringify(original).includes("fixture-private-content"));
    for (const user of [contributor, reader]) await check(user, confirmDelivery, "POST", undefined, 403);
    await check(lead, confirmDelivery.replace("Generation=0", "Generation=1"), "POST", undefined, 409);
    for (let count = 0; count < 2; count++) assert.equal((await check(lead, confirmDelivery, "POST")).ok, true);
    await check(lead, deliveries + "/retry" + query + "&requestId=sdk-delivery-retry&expectedGeneration=0", "POST", undefined, 409);
    const receipt = (await check(reader, listDeliveries)).find(item => item.id === notificationFixture.delivery);
    assert.equal(receipt.status, "sent");
    assert.equal(receipt.receiptSource, "manual");
    assert.ok(receipt.confirmedAt);

    const inbox = await check(lead, listPending);
    assert.ok(inbox.some(item => item.id === notificationFixture.interaction));
    await check(reader, listPending, "GET", undefined, 403);
    const notes = await check(lead, botPath + "/interactions");
    assert.equal(notes.messages.find(item => item.id === notificationFixture.interaction).status, "reply_unknown");
    const action = { actionKey: "sdk-confirm-interaction" };
    await check(contributor, interaction + "/confirm", "POST", action, 403);
    await check(lead, interaction + "/push-resend", "POST", { actionKey: "sdk-not-dingtalk" }, 409);
    for (let count = 0; count < 2; count++) {
      const confirmed = await check(lead, interaction + "/confirm", "POST", action);
      assert.equal(confirmed.status, "replied");
      assert.equal(confirmed.receiptSource, "manual");
    }
    await check(lead, interaction + "/resend", "POST", { actionKey: "sdk-already-confirmed" }, 409);
    assert.ok(!(await check(lead, listPending)).some(item => item.id === notificationFixture.interaction));

    const [cancelledDraft, invalidatedDraft] = notificationFixture.drafts;
    const draftPath = id => "/api/bot-drafts/" + id;
    await openDraft(reader, cancelledDraft, 404);
    await reader.getByText(/确认链接无效或不属于当前账号/).waitFor();
    await openDraft(lead, cancelledDraft, 200);
    await lead.locator("#cancel").click();
    await lead.getByText("已取消", { exact: true }).waitFor();
    await verifyTransport(lead, "POST", draftPath(cancelledDraft) + "/cancel");
    await openDraft(lead, invalidatedDraft, 200);
    const invalidation = lead.waitForResponse(response => new URL(response.url()).pathname === draftPath(invalidatedDraft) + "/confirm");
    await lead.locator("#confirm").click();
    assert.equal((await invalidation).status(), 409);
    await lead.getByText(/操作已失效/).waitFor();
    await verifyTransport(lead, "POST", draftPath(invalidatedDraft) + "/confirm");

    const identity = "/api/bot-bindings";
    const link = origin + "/bot-bind.html#request=" + notificationFixture.bindingToken;
    const setup = await bindingPage.goto(link);
    assert.equal(setup.headers()["cache-control"], "no-store");
    const guestResponse = await guest.goto(link);
    assert.equal(guestResponse.headers()["cache-control"], "no-store");
    await verifyTransport(guest, "GET", "/api/auth/local");
    const localAttempt = await guest.evaluate(async () => (
      await window.MantisLegacyExecution.response("/api/auth/local", { method: "POST" })
    ).status);
    assert.equal(localAttempt, 403);
    await verifyTransport(guest, "POST", "/api/auth/local");
    await verifyTransport(bindingPage, "POST", identity + "/status");
    await bindingPage.locator("#claim").click();
    await bindingPage.locator("#command").waitFor();
    assert.match(await bindingPage.locator("#command").textContent(), new RegExp("^/bind [A-F0-9]{20}$"));
    await verifyTransport(bindingPage, "POST", identity + "/claim");
    assert.equal(new URL(bindingPage.url()).hash, "");
    const bindingQueries = await bindingPage.evaluate(() => capturedRequests.filter(request => request.path.startsWith("/api/bot-bindings/")));
    assert.ok(bindingQueries.every(request => request.search === ""));

    await contributor.goto(entry);
    await check(contributor, identity + "/status", "POST", { token: notificationFixture.bindingToken }, 400);
    await check(contributor, identity + "/" + notificationFixture.revokeBinding, "DELETE", undefined, 404);
    await lead.goto(entry);
    const before = await check(lead, identity);
    assert.ok(before.some(item => item.id === notificationFixture.revokeBinding));
    const revocation = await lead.evaluate(path => window.MantisLegacyExecution.response(path, { method: "DELETE" })
      .then(response => response.status), identity + "/" + notificationFixture.revokeBinding);
    assert.equal(revocation, 204);
    await verifyTransport(lead, "DELETE", identity + "/" + notificationFixture.revokeBinding);
    assert.ok(!(await check(lead, identity)).some(item => item.id === notificationFixture.revokeBinding));
    return { disabledBotCrud: true, noSecretInList: true, readOnlyPreview: true, memberAndViewerWriteDenied: true,
      delivery: { staleGenerationStatus: 409, generation: 0, idempotentReceipt: "manual" },
      interaction: { idempotentReceipt: "manual", pendingCleared: true }, draft: { foreignStatus: 404,
        ownCancellation: true, disabledBotInvalidation: 409 }, binding: { disabledLocalSignIn: 403,
        claimRequiresSenderConfirmation: true, fragmentCleared: true, ownRevocation: 204 }, outboundProviderCalls: 0 };
  } finally {
    await Promise.all([lead, contributor, reader, bindingPage, guest].map(page => page.context().close()));
  }
}

async function verifyNoLegacySDKFallback(page, path) {
  const unsupported = path + "?unsupported_sdk_fixture=1";
  const rejected = await page.evaluate(async address => {
    try {
      await executionResponse(address);
      return false;
    } catch (error) {
      return /Unsupported execution request|不支持此请求/.test(error.message) &&
        !capturedRequests.some(row => row.search.includes("unsupported_sdk_fixture"));
    }
  }, unsupported);
  assert.equal(rejected, true, path + " accepted an unsupported request or sent it over raw HTTP");
}

async function verifyPersonalKnowledge() {
  const lead = await pageAs(owner);
  const peer = await pageAs(viewer);
  const collection = "/api/knowledge/connectors";
  const types = "/api/knowledge/connector-types";
  const name = "SDK browser vault";

  async function check(page, path, method = "GET", input, status) {
    const result = await call(page, path, method, input);
    if (status) assert.equal(result.status, status);
    else assert.equal(result.ok, true, method + " " + path + " " + result.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  try {
    await Promise.all([lead, peer].map(page => page.goto(origin + explicit)));
    await lead.evaluate(() => switchView("knowledge"));
    await verifyTransport(lead, "GET", types);
    await verifyTransport(lead, "GET", collection);
    await verifyTransport(lead, "GET", "/api/knowledge/usage");
    await verifyNoLegacySDKFallback(lead, types);
    await lead.locator("#kbAddConnectorBtn").click();
    await lead.locator("#kbConnType").selectOption("obsidian");
    await lead.locator("#kbConnName").fill(name);
    await lead.locator('#kbDynamicFields [data-field-key="endpoint"]').fill(knowledgeFixture.endpoint);
    await lead.locator('#kbDynamicFields [data-field-key="token"]').fill(knowledgeFixture.token);
    await lead.locator("#kbConnTimeout").fill("7");
    const probe = lead.waitForResponse(response => response.request().method() === "POST" &&
      new URL(response.url()).pathname === collection + "/check");
    await lead.locator("#kbConnDrawerCheckBtn").click();
    const checked = await (await probe).json();
    assert.equal(checked.ok, true);
    assert.deepEqual(checked.sources.map(source => source.id), ["notes"]);
    await verifyTransport(lead, "POST", collection + "/check");
    assert.ok(!(await check(lead, collection)).some(connector => connector.name === name));

    const create = lead.waitForResponse(response => response.request().method() === "POST" &&
      new URL(response.url()).pathname === collection);
    await lead.locator("#kbConnDrawerSaveBtn").click();
    const createdResponse = await create;
    assert.equal(createdResponse.status(), 201);
    const created = await createdResponse.json();
    await verifyTransport(lead, "POST", collection);
    assert.equal(created.config.timeoutSec, 7);
    assert.equal(created.secretConfigured, true);
    assert.ok(!JSON.stringify(created).includes(knowledgeFixture.token));
    const id = created.id;
    const endpoint = collection + "/" + id;
    assert.equal((await check(lead, endpoint)).name, name);
    assert.equal((await check(lead, endpoint + "/check", "POST", {})).ok, true);
    assert.equal((await check(lead, endpoint + "/check", "POST", {token: "wrong-fixture-key", authType: "bearer"})).ok, false);
    assert.equal((await check(lead, endpoint + "/check", "POST", {})).ok, true);
    assert.ok(!(await check(peer, collection)).some(connector => connector.id === id));
    await check(peer, endpoint, "GET", undefined, 404);
    await check(peer, endpoint, "PUT", {enabled: false}, 404);
    await check(peer, endpoint + "/sources", "GET", undefined, 404);

    await lead.evaluate(({project}) => {
      window.savedKnowledgeReferences = null;
      void window.editKnowledgeRefs(project, [], refs => { window.savedKnowledgeReferences = refs; });
    }, {project});
    const dialog = lead.locator("dialog.knowledge-ref-dialog");
    const card = dialog.locator(".kr-service").filter({hasText: name});
    await card.locator(".kr-service-title input").check();
    await card.locator("select").selectOption("allowlist");
    await card.locator('[data-source-id="notes"] input').check();
    await dialog.getByRole("button", {name: "保存", exact: true}).click();
    await dialog.waitFor({state: "detached"});
    assert.deepEqual(await lead.evaluate(() => window.savedKnowledgeReferences), [
      {connectorId: id, mode: "allowlist", sources: ["notes"]},
    ]);
    await verifyTransport(lead, "GET", "/api/knowledge/reference-options");
    await verifyTransport(lead, "GET", endpoint + "/sources");
    await verifyTransport(lead, "POST", "/api/knowledge/reference-check");
    const usagePath = "/api/knowledge/usage";
    const eventPath = usagePath + "/events";
    const events = await check(lead, eventPath + "?connectorId=" + encodeURIComponent(id) + "&query=note%2Btest&limit=50&offset=0");
    assert.equal(events.total, 0);
    assert.equal((await check(lead, usagePath + "?connectorId=" + encodeURIComponent(id), "DELETE")).ok, true);
    const disabled = await check(lead, endpoint, "PUT", {enabled: false});
    assert.equal(disabled.enabled, false);
    assert.equal(disabled.secretConfigured, true);
    assert.equal(disabled.config.timeoutSec, 7);
    assert.ok(!(await check(lead, "/api/knowledge/reference-options")).some(ref => ref.id === id));
    assert.equal((await check(lead, endpoint, "DELETE")).ok, true);
    await check(lead, endpoint, "GET", undefined, 404);
    return {connectorId: id, draftProbe: true, savedProbe: true, unsavedCredentialOverride: true,
      source: "notes", credentialRedacted: true, peerReadWriteAndSourcesStatus: 404, disabledHidden: true,
      partialUpdatePreservedConfig: true, usageFilterAndReset: true, deleted: true};
  } finally {
    await Promise.all([lead, peer].map(page => page.context().close()));
  }
}

async function verifyRequirementAndConversationControls() {
  const lead = await pageAs(owner);
  const editor = await pageAs(member);
  const reader = await pageAs(viewer);
  const target = evaluation.project;
  const bridgeRoot = "/__sdk-fixture/";
  const chatEntry = bridgeRoot + "chatbot/src/assistant-sdk.js";
  const chatSource = new URL("../../chatbot/src/", import.meta.url);
  const route = origin + "/?mantisLegacy=1&projectId=" + target + "#/issues";
  const session = "/api/assistant/sessions/legacy-sdk-requirement-conversation";
  const live = "/api/assistant/sessions/" + conversationFixture.sessionId;

  async function issueApi(page, path, method = "GET", body, status) {
    const result = await call(page, path, method, body);
    const detail = method + " " + path + " " + result.error;
    if (status) assert.equal(result.status, status, detail);
    else assert.equal(result.ok, true, detail);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  async function prepareChatBinding(page) {
    const asset = await page.locator('meta[name="mantis-legacy-sdk"]').getAttribute("content");
    assert.match(asset, /^[/]execution-sdk[/]/);
    await page.route(origin + bridgeRoot + "**", async intercepted => {
      const pathname = new URL(intercepted.request().url()).pathname;
      if (pathname === chatEntry || pathname === bridgeRoot + "chatbot/src/chat-location.js") {
        const file = pathname.split("/").at(-1);
        await intercepted.fulfill({ contentType: "text/javascript", body: await readFile(new URL(file, chatSource), "utf8") });
        return;
      }
      if (pathname === bridgeRoot + "mantis/web/src/execution/generated/mantis_execution.js" ||
          pathname === bridgeRoot + "mantis/web/src/execution/generated/mantis_execution_bg.wasm") {
        const file = pathname.split("/").at(-1);
        const response = await intercepted.fetch({ url: new URL(file, origin + asset).href });
        assert.equal(response.status(), 200);
        await intercepted.fulfill({ response });
        return;
      }
      await intercepted.abort("blockedbyclient");
    });
  }

  async function chatApi(page, path, method = "GET", input, status = 200, headers) {
    const result = await page.evaluate(async ({ path, method, input, chatEntry, headers }) => {
      const { fetchAssistantOperation } = await import(chatEntry);
      const operation = fetchAssistantOperation(path, {
        method, headers, body: input === undefined ? undefined : JSON.stringify(input),
      });
      if (!operation) throw new Error("No chat SDK binding for " + method + " " + path);
      const response = await operation;
      return { status: response.status, body: response.status === 204 ? null : await response.json() };
    }, { path, method, input, chatEntry, headers });
    assert.equal(result.status, status, method + " " + path + ": " + result.body?.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  try {
    await Promise.all([lead, editor, reader].map(page => page.goto(route)));
    await Promise.all([lead, editor, reader].map(prepareChatBinding));
    const cliPath = "/api/assistant/cli-install";
    assert.equal((await chatApi(lead, cliPath + "?engine=codex")).status, "installed");
    assert.equal((await chatApi(lead, cliPath, "POST", {engine: "codex"}, 200,
      {Prefer: "respond-async"})).status, "installed");
    assert.ok(await lead.evaluate(path => capturedRequests.some(request =>
      request.path === path && request.method === "POST" && request.prefer === "respond-async"), cliPath));

    const browserPath = "/api/runs/" + evaluation.run + "/browser";
    const readBrowser = await chatApi(reader, browserPath, "POST", { operation: "status", after: 0 });
    assert.equal(typeof readBrowser.available, "boolean");
    await chatApi(editor, "/api/runs/" + run + "/browser", "POST", { operation: "status" }, 403);
    await chatApi(reader, browserPath, "POST", { operation: "start", ensure: true }, 403);
    const boundStream = await reader.evaluate(async ({chatEntry, run}) => {
      const {openRunBrowserStream} = await import(chatEntry);
      const stream = await openRunBrowserStream(run);
      try {
        return await new Promise((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("Run browser state timed out")), 6000);
          stream.onmessage = event => {
            if (typeof event.data !== "string") return;
            const message = JSON.parse(event.data);
            if (message.type !== "state") return;
            clearTimeout(timer);
            resolve({path: new URL(stream.url).pathname, available: message.state.available});
          };
          stream.onerror = () => { clearTimeout(timer); reject(new Error("Run browser stream failed")); };
        });
      } finally { stream.close(); }
    }, {chatEntry, run: evaluation.run});
    assert.equal(boundStream.path, browserPath + "/stream");
    assert.equal(typeof boundStream.available, "boolean");

    const toolSessionId = "legacy-sdk-confirmed-tool";
    const toolSession = "/api/assistant/sessions/" + toolSessionId;
    await chatApi(lead, toolSession, "PUT", { projectId: target, title: "Confirmed SDK tool fixture",
      executor: "codex", model: "gpt-5", messages: [] });
    const waiting = await issueApi(lead, "/api/issues", "POST", { projectId: target, kind: "requirement",
      title: "SDK reviewed operation", workflowId: target + "-gate" });
    const command = {jsonrpc: "2.0", id: 41, method: "tools/call", params: {
      name: "issues_dispatch", arguments: {path: {id: waiting.id}, body: {workflowId: target + "-gate"}},
    }};
    const chatHeader = {"x-agentflow-chat-session": toolSessionId};
    const blocked = await chatApi(reader, "/mcp", "POST", command, 200, chatHeader);
    assert.equal(blocked.result?.isError, true);
    const handled = await chatApi(lead, "/mcp", "POST", command, 200, chatHeader);
    assert.equal(handled.id, 41);
    assert.equal(handled.result?.isError ?? false, false, handled.error?.message);
    assert.equal((await chatApi(lead, toolSession)).issueId, waiting.id);
    assert.ok(await lead.evaluate(sessionId => capturedRequests.some(request =>
      request.path === "/mcp" && request.chatSession === sessionId && request.rust), toolSessionId));

    const requirement = await issueApi(lead, "/api/issues", "POST", { projectId: target, kind: "requirement",
      title: "Rust SDK multi-stage requirement", description: "Two ordered steps and one project conversation",
      workflowId: target + "-gate" });
    const foreign = await issueApi(lead, "/api/issues", "POST", { projectId: project, kind: "requirement",
      title: "A different project requirement", workflowId: project + "-gate" });
    const base = "/api/issues/" + requirement.id;
    const second = "sdk-requirement-review";
    await issueApi(lead, "/api/workflows", "PUT", { id: second, projectId: target, name: "SDK review step",
      sandboxProfileId: target + "-native", nodes: [{id:"review", type:"approval", name:"Review"}], edges: [] });
    await issueApi(lead, "/api/workflows/" + second + "/publish", "POST", {});
    const binding = { bindings: [
      { id: "sdk-prepare", workflowId: target + "-gate", order: 1 },
      { id: "sdk-review", workflowId: second, order: 2, dependsOn: ["sdk-prepare"], handoff: ["review.md"] },
    ] };
    await issueApi(reader, base + "/sops", "PUT", binding, 403);
    await issueApi(editor, base + "/sops", "PUT", { bindings: [{ workflowId: project + "-gate" }] }, 400);
    await issueApi(editor, base + "/sops", "PUT", binding);
    const chosen = await issueApi(reader, base + "/sops");
    assert.deepEqual(chosen.bindings, binding.bindings);
    const snapshot = await issueApi(reader, base + "/requirement");
    assert.equal(snapshot.issue.id, requirement.id);
    assert.deepEqual(snapshot.lanes.map(lane => lane.workflowId), [target + "-gate", second]);
    assert.equal((await issueApi(reader, base + "/conversations")).length, 0);

    const draft = { tool: "issues_dispatch", path: { id: requirement.id }, body: {},
      proposal: { reason: "Review the requirements", timing: "start" } };
    await chatApi(lead, session, "PUT", { projectId: target, title: "SDK requirement conversation",
      executor: "codex", model: "gpt-5", messages: [
        { role: "user", content: "Check this requirement" },
        { role: "assistant", content: JSON.stringify({ message: "A proposed LOOP", drafts: [draft] }) },
      ] });
    const original = await chatApi(lead, session);
    await chatApi(lead, session + "/issue", "PUT", { issueId: foreign.id, updatedAt: original.updatedAt }, 403);
    let linked = await chatApi(lead, session + "/issue", "PUT", { issueId: requirement.id, updatedAt: original.updatedAt });
    assert.equal(linked.issueId, requirement.id);
    let references = await issueApi(reader, base + "/conversations");
    assert.ok(references.some(item => item.id === linked.id));
    await chatApi(editor, "/api/issues/" + foreign.id + "/conversations", "GET", undefined, 403);

    const connectorId = conversationFixture.connectorId;
    const referenceOptions = "/api/knowledge/reference-options?projectId=" + encodeURIComponent(target);
    assert.ok((await chatApi(lead, referenceOptions)).some(item => item.id === connectorId));
    assert.ok(!(await chatApi(reader, referenceOptions)).some(item => item.id === connectorId));
    await chatApi(reader, "/api/knowledge/connectors/" + connectorId + "/sources", "GET", undefined, 404);
    await chatApi(lead, "/api/knowledge/reference-check?projectId=" + encodeURIComponent(target),
      "POST", { knowledgeRefs: [] }, 204);
    const personalRef = { knowledgeRefs: [{ mcpServerId: connectorId, mode: "allowlist", sources: ["docs/fixture"] }] };
    await chatApi(reader, session + "/knowledge", "PUT", personalRef, 403);
    linked = await chatApi(lead, session + "/knowledge", "PUT", personalRef);
    assert.deepEqual(linked.knowledgeRefs, [{ connectorId, mode: "allowlist", sources: ["docs/fixture"] }]);
    references = await issueApi(reader, base + "/conversations");
    assert.ok(references.some(item => item.id === linked.id));
    assert.ok(!JSON.stringify(references).includes(connectorId));
    assert.equal((await chatApi(lead, session + "/knowledge", "PUT", { knowledgeRefs: [] })).knowledgeRefs?.length ?? 0, 0);

    const decision = { messageIndex: 1, draftIndex: 0, decision: "declined" };
    const answered = await chatApi(lead, session + "/proposals", "POST", decision);
    assert.equal(JSON.parse(answered.session.messages[1].content).drafts[0].decision, "declined");
    assert.ok(answered.followUp?.text);
    await chatApi(lead, session + "/proposals", "POST", { ...decision, decision: "accepted" }, 409);
    await chatApi(lead, session + "/archive", "POST", { archived: true });
    assert.equal((await chatApi(lead, session)).archived, true);
    await chatApi(lead, session + "/archive", "POST", { archived: false });
    const unarchived = await chatApi(lead, session);
    assert.equal(Boolean(unarchived.archived), false);
    const edit = { messageIndex: 0, content: "Edited in the same project conversation", updatedAt: unarchived.updatedAt };
    const edited = await chatApi(lead, session + "/edit", "POST", edit);
    assert.deepEqual(edited.messages.map(message => message.content), [edit.content]);
    await chatApi(lead, session + "/edit", "POST", { ...edit, content: "Stale edit" }, 409);
    assert.equal((await chatApi(lead, session)).messages[0].content, edit.content);
    const detached = await chatApi(lead, session + "/issue", "PUT", { issueId: "", updatedAt: edited.updatedAt });
    assert.ok(!detached.issueId);
    assert.ok(!(await issueApi(reader, base + "/conversations")).some(item => item.id === edited.id));

    await chatApi(lead, live, "PUT", { projectId: target, title: "SDK active generation fixture", model: "gpt-5",
      executor: "codex", messages: [{ role: "user", content: "An isolated generation snapshot" }] });
    await writeFile(conversationFixture.begin, "start", { mode: 0o600 });
    await waitForProof(() => readFile(conversationFixture.active, "utf8").catch(() => ""), value => value === "ready",
      "Assistant control fixture did not record its generation");
    const endpoint = live + "/native-approvals";
    const approvals = await chatApi(lead, endpoint);
    assert.deepEqual(approvals.map(item => item.id), ["sdk-owner-approval"]);
    assert.equal(approvals[0].input.apiKey, "[redacted]");
    assert.deepEqual((await chatApi(editor, endpoint)).map(item => item.id), ["sdk-member-approval"]);
    await chatApi(editor, endpoint + "/sdk-owner-approval", "POST", { decision: "deny" }, 409);
    for (let attempt = 0; attempt < 2; attempt++) {
      assert.equal((await chatApi(lead, endpoint + "/sdk-owner-approval", "POST", { decision: "deny" })).decision, "deny");
    }
    await chatApi(lead, endpoint + "/sdk-owner-approval", "POST", { decision: "allow" }, 409);
    assert.deepEqual(await chatApi(lead, endpoint), []);

    const steering = { content: "Use the same generation coordinate", model: "codex:gpt-5",
      approvalUserId: conversationFixture.ownerId, approvalMode: "confirm", requireExactModel: true, references: [] };
    const steer = live + "/generation/steer?generationId=";
    await chatApi(lead, steer + "stale", "POST", steering, 409);
    assert.equal((await chatApi(lead, steer + conversationFixture.generationId, "POST", steering)).ok, true);
    const state = await chatApi(lead, live + "/generation");
    assert.equal(state.id, conversationFixture.generationId);
    assert.equal(state.cancelRequested, true);
    await chatApi(lead, steer + conversationFixture.generationId, "POST", steering, 409);

    return { issue: requirement.id, workflows: [target + "-gate", second], crossProjectLinkStatus: 403,
      viewerSopWriteStatus: 403, conversationLinkedAndDetached: true, foreignKnowledgeHidden: true,
      personalKnowledgeUpdatedAndCleared: true, chatKnowledgePickerTransport: true, chatCliInstallTransport: true, archiveAndRestore: true, staleEditStatus: 409,
      runBrowser: { stream: boundStream.path, viewerRead: true, viewerControlDenied: true, outsiderReadDenied: true },
      confirmedMcp: { requestId: handled.id, session: toolSessionId, linkedIssue: waiting.id, viewerDenied: true },
      proposalReplayStatus: 409, nativeApprovals: { actorScoped: true, replaysOriginalDenial: true, conflictStatus: 409 },
      steer: { generationId: conversationFixture.generationId, staleStatus: 409, acceptedOnce: true } };
  } finally {
    await Promise.all([lead, editor, reader].map(page => page.context().close()));
  }
}

async function verifyTrackerIntegration() {
  const lead = await pageAs(owner);
  const editor = await pageAs(member);
  const reader = await pageAs(viewer);
  const target = evaluation.project;
  const route = projectId => origin + "/?mantisLegacy=1&projectId=" + projectId + "#/issues";
  const configPath = "/api/sync/config";
  const statusPath = "/api/sync/status";
  const logsPath = "/api/sync/logs";
  const start = "/api/sync/now";
  const importPath = "/api/issues/import-tapd";
  const push = "/api/sync/create";
  const story = trackerFixture.story;
  const workflow = target + "-gate";
  const link = "https://tapd.example.com/tapd_fe/10000000/story/detail/" + story;
  const repos = ["tapd-acceptance-api", "tapd-acceptance-web"];
  const foreignRepo = "tapd-acceptance-foreign";

  async function check(page, path, method = "GET", body, denied) {
    const result = await call(page, path, method, body);
    const detail = method + " " + path + ": " + result.error;
    if (denied) assert.equal(result.status, denied, detail);
    else assert.equal(result.ok, true, detail);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }
  async function projectAsset(kind, id, projectId) {
    const entry = await check(lead, "/api/mcp-servers", "PUT", {
      id, name: kind + " fixture", transport: "http", scope: "project", projectId,
      url: trackerFixture.origin + "/" + kind,
      headers: { Authorization: "Bearer " + trackerFixture.token }, timeoutSec: 10,
    });
    assert.equal(entry.id, id);
    assert.ok(!JSON.stringify(entry).includes(trackerFixture.token));
  }

  try {
    await Promise.all([lead, editor, reader].map(page => page.goto(route(target))));
    const config = { autoSyncEnabled: false, autoSyncIntervalSec: 300 };
    await check(editor, configPath, "PUT", config, 403);
    await check(reader, start, "POST", {}, 403);
    assert.equal((await check(lead, configPath, "POST", { autoSyncEnabled: false })).autoSyncIntervalSec, 300);
    assert.equal((await check(lead, configPath, "PUT", { ...config, autoSyncIntervalSec: -1 })).autoSyncIntervalSec, 300);
    assert.equal((await check(lead, configPath, "PUT", { ...config, autoSyncIntervalSec: 310 })).autoSyncIntervalSec, 310);
    assert.equal((await check(lead, configPath)).autoSyncIntervalSec, 310);
    // The first sync runs before repository or tracker configuration, so its
    // platform-wide scan has no external destinations.
    assert.equal((await check(lead, start, "POST", {})).syncing, true);
    await waitForProof(() => check(lead, statusPath), value => !value.syncing && value.config.lastSyncStatus === "success",
      "Empty platform sync did not complete");

    await projectAsset("tapd", "tapd-delivery", target);
    await projectAsset("gongfeng", "gongfeng-delivery", target);
    await projectAsset("tapd", "tapd", project);
    const settings = await check(lead, "/api/projects/" + target);
    await check(lead, "/api/projects", "PUT", { id: target, name: settings.name,
      tapdWorkspaceId: "10000000", tapdIterationId: "10000001" });
    for (const id of [...repos, foreignRepo]) {
      const repo = await check(lead, "/api/repositories", "PUT", { id, name: id,
        projectId: id === foreignRepo ? project : target, provider: "gongfeng",
        gongfengProjectId: "fixture/" + id, webUrl: "https://git.example.invalid/fixture/" + id,
        defaultBranch: "main" });
      assert.equal(repo.id, id);
    }

    const input = { projectId: target, url: "Requirement share " + link, workflowId: workflow,
      repositoryIds: repos, repositoryBranches: { [repos[0]]: "feature/api", [repos[1]]: "feature/web" } };
    await check(reader, importPath, "POST", input, 403);
    await check(editor, importPath, "POST", { ...input, projectId: project, repositoryIds: [foreignRepo] }, 403);
    await check(editor, importPath, "POST", { ...input, workflowId: "missing-tracker-flow" }, 400);
    await check(editor, importPath, "POST", { ...input, workflowId: project + "-gate" }, 400);
    assert.ok(!(await check(lead, "/api/issues")).some(issue => issue.externalRef?.externalId === story));
    const added = await check(editor, importPath, "POST", input);
    assert.equal(added.title, "Tracker revision 1");
    assert.equal(added.externalRef.externalId, story);
    assert.equal(added.workflowId, workflow);
    assert.deepEqual(added.repositoryIds, repos);
    assert.deepEqual(added.repositoryBranches, input.repositoryBranches);
    await check(lead, importPath, "POST", { projectId: project, url: link, repositoryIds: [foreignRepo] }, 409);

    const issuePath = "/api/issues/" + added.id;
    const resync = issuePath + "/resync-tapd";
    const saved = await check(editor, issuePath + "/clarification", "POST", {
      ready: true, summary: "Verify the imported requirement",
      history: [{role: "user", content: "Keep the selected branches"}], questions: [],
    });
    assert.equal(saved.clarification.writeBackStatus, "pending");
    const retry = { ready: true, retry: true };
    await check(reader, issuePath + "/clarification", "POST", retry, 403);
    for (let attempt = 0; attempt < 2; attempt++) {
      const written = await check(editor, issuePath + "/clarification", "POST", retry);
      assert.equal(written.clarification.writeBackStatus, "succeeded");
    }
    await check(reader, resync, "POST", undefined, 403);
    await editor.evaluate(id => openIssueDetail(id, "overview"), added.id);
    await editor.evaluate(id => resyncTAPDIssueById(id), added.id);
    await verifyTransport(editor, "POST", resync);
    const refreshed = (await check(editor, issuePath)).issue;
    assert.equal(refreshed.title, "Tracker revision 2");
    assert.equal(refreshed.clarification.summary, "Verify the imported requirement");
    assert.equal(refreshed.clarification.writeBackStatus, "succeeded");
    assert.deepEqual(refreshed.repositoryBranches, input.repositoryBranches);
    assert.equal(refreshed.assigneeUserId, added.assigneeUserId);

    const { repositoryBranches, ...unchanged } = input;
    const importedAgain = await check(editor, importPath, "POST", unchanged);
    assert.equal(importedAgain.id, added.id);
    assert.equal(importedAgain.title, "Tracker revision 3");
    assert.deepEqual(importedAgain.repositoryBranches, repositoryBranches);

    const ids = {};
    for (const provider of ["tapd", "gongfeng"]) {
      const local = await check(editor, "/api/issues", "POST", {
        title: "Local " + provider + " fixture", description: "Body remains intact",
        projectId: target, repositoryId: repos[0],
      });
      const payload = { issueId: local.id, target: provider };
      await check(reader, push, "POST", payload, 403);
      const linked = await check(editor, push, "POST", payload);
      assert.equal(linked.source, provider);
      assert.equal(linked.description, local.description);
      assert.equal(linked.externalRef.externalId, provider === "tapd" ? trackerFixture.pushed : "9155");
      await check(editor, "/api/issues/" + linked.id);
      ids[provider] = linked.id;
    }

    await check(lead, importPath, "POST", { projectId: project, repositoryIds: [foreignRepo],
      url: link.replace(story, trackerFixture.foreign) });
    // The member cannot see project-one logs, while a viewer in both
    // projects can see logs for both projects they can read.
    const logs = await check(editor, logsPath);
    const status = await check(reader, statusPath);
    assert.ok(logs.some(entry => entry.action === "resync"));
    assert.ok(logs.some(entry => entry.action === "create_story"));
    assert.ok(logs.some(entry => entry.action === "create_issue"));
    assert.ok(logs.every(entry => entry.projectId === target));
    assert.ok(status.logs.some(entry => entry.projectId === project && entry.action === "import_story"));
    assert.ok(status.logs.some(entry => entry.projectId === target && entry.action === "resync"));
    assert.ok(!JSON.stringify(status).includes(trackerFixture.token));
    assert.ok(!(await check(editor, "/api/tasks")).some(task => task.issueId === added.id));
    return { issue: added.id, tapd: ids.tapd, gongfeng: ids.gongfeng, retainedBranches: true, writeBack: "one fixture comment",
      viewerWriteStatus: 403, wrongProjectStatus: 409, permissionsScopedLogs: true, platformSyncStatus: "success" };
  } finally {
    await Promise.all([lead, editor, reader].map(page => page.context().close()));
  }
}

async function verifyClarification() {
  const lead = await pageAs(owner);
  const reader = await pageAs(viewer);
  const resumed = await pageAs(owner);
  const target = origin + "/?mantisLegacy=1&projectId=" + evaluation.project + "#/issues";
  const marker = name => clarificationFixture + "/clarification-" + name;
  const waitForModel = name => waitForProof(
    () => readFile(marker(name)).then(() => true, error => {
      if (error.code === "ENOENT") return false;
      throw error;
    }),
    Boolean, "The clarification model fixture did not start",
  );
  const readAssessment = async (page, issue) => {
    const result = await call(page, "/api/issues/" + issue);
    assert.equal(result.ok, true, result.error);
    return result.body.issue.clarification;
  };

  try {
    await Promise.all([lead, reader, resumed].map(page => page.goto(target)));
    const created = await call(lead, "/api/issues", "POST", {
      title: "SDK clarification acceptance", description: "Provide a repeatable check.",
      projectId: evaluation.project, kind: "requirement",
    });
    assert.equal(created.ok, true, created.error);
    const issue = created.body.id;
    const base = "/api/issues/" + issue;
    const stream = base + "/chat-clarify";
    const cancel = stream + "/cancel";
    const save = base + "/clarification";
    const models = base + "/clarify-models";
    const kickoff = { message: "Clarify the acceptance criteria", model: "codex:gpt-5",
      history: [{ role: "user", content: "Clarify the acceptance criteria" }] };
    assert.equal((await call(reader, models)).status, 403);
    assert.equal((await call(reader, stream, "POST", kickoff)).status, 403);
    assert.equal((await call(reader, cancel, "POST", {})).status, 403);
    assert.equal((await call(reader, save, "POST", { summary: "Unauthorized", ready: true })).status, 403);
    for (const [method, path] of [["GET", models], ["POST", stream], ["POST", cancel], ["POST", save]]) {
      await verifyTransport(reader, method, path);
    }

    await lead.evaluate(id => openIssueDetail(id, "overview"), issue);
    await lead.locator("[data-start-clarify]").click();
    await verifyTransport(lead, "GET", models);
    await verifyTransport(lead, "POST", stream);
    await waitForModel("started");
    await lead.context().close();

    await resumed.reload();
    await resumed.locator("#issuesView.active").waitFor();
    assert.equal((await readAssessment(resumed, issue)).status, "analyzing");
    await resumed.evaluate(id => openIssueDetail(id, "clarify"), issue);
    await verifyTransport(resumed, "GET", stream);
    await resumed.getByText("正在分析需求…", { exact: true }).waitFor();
    const attached = await reader.evaluate(async path => {
      const response = await executionResponse(path, {headers: {Accept: "text/event-stream"}});
      if (!response.body || !response.ok) return {status: response.status};
      globalThis.clarificationReader = response.body.getReader();
      const value = await globalThis.clarificationReader.read();
      return {status: response.status, type: response.headers.get("Content-Type"),
        first: new TextDecoder().decode(value.value)};
    }, stream + "?after=1");
    assert.equal(attached.status, 200);
    assert.match(attached.type, /^text\/event-stream/);
    assert.ok(!attached.first.includes("正在准备分析"));
    await verifyTransport(reader, "GET", stream);
    assert.ok(await reader.evaluate(path => capturedRequests.some(item => item.path === path && item.search === "?after=1"), stream));

    const projectPath = "/api/projects/" + evaluation.project;
    const roster = (await call(resumed, projectPath)).body;
    const updated = await call(resumed, "/api/projects", "PUT", { id: evaluation.project, name: roster.name,
      membersVersion: roster.membersVersion, members: roster.members.filter(item => item.role !== "viewer") });
    assert.equal(updated.ok, true, updated.error);
    await writeFile(marker("release"), "done", { mode: 0o600 });
    const remaining = await reader.evaluate(async () => {
      const decoder = new TextDecoder();
      let output = "";
      for (;;) {
        const {value, done} = await globalThis.clarificationReader.read();
        if (done) return output + decoder.decode();
        output += decoder.decode(value, {stream: true});
      }
    });
    assert.ok(!remaining.includes("event: done"));
    assert.equal((await reader.evaluate(async path => (
      await executionResponse(path, {headers: {Accept: "text/event-stream"}})
    ).status, stream)), 403);
    await resumed.getByText("1. 如何验收？", { exact: true }).waitFor();
    const saved = await readAssessment(resumed, issue);
    assert.equal(saved.status, "in_progress");
    assert.equal(saved.questions[0].freeText, true);

    await resumed.evaluate(() => { void sendIssueClarification("SDK cancel clarification"); });
    await waitForModel("cancel-started");
    const cancelReceipt = resumed.waitForResponse(response => new URL(response.url()).pathname === cancel);
    await resumed.locator("[data-stop-clarify]").click();
    assert.equal((await (await cancelReceipt).json()).cancelled, true);
    await verifyTransport(resumed, "POST", stream);
    await verifyTransport(resumed, "POST", cancel);
    await resumed.waitForFunction(path => capturedRequests.some(item => item.path === path && item.method === "POST" && item.aborted), stream);
    const cancelled = await waitForProof(() => readAssessment(resumed, issue),
      assessment => assessment.status === "in_progress", "The cancelled turn did not restore the previous clarification");
    assert.equal(cancelled.questions[0].question, "如何验收？");

    const finished = await call(resumed, save, "POST", { summary: "Verify with an API test and a browser check.",
      ready: true, history: cancelled.history, questions: cancelled.questions });
    assert.equal(finished.ok, true, finished.error);
    assert.equal(finished.body.clarification.status, "ready");
    assert.equal(finished.body.clarification.writeBackStatus, "skipped");
    assert.equal(finished.body.clarification.questions[0].freeText, true);
    await verifyTransport(resumed, "POST", save);
    assert.ok(!(await call(resumed, "/api/tasks")).body.some(task => task.issueId === issue));
    const jsonIssue = await call(resumed, "/api/issues", "POST", {
      title: "JSON clarification acceptance", projectId: evaluation.project, kind: "requirement",
    });
    assert.equal(jsonIssue.ok, true, jsonIssue.error);
    const jsonPath = "/api/issues/" + jsonIssue.body.id + "/chat-clarify";
    const jsonTurn = await call(resumed, jsonPath, "POST", kickoff);
    assert.equal(jsonTurn.ok, true, jsonTurn.error);
    assert.equal(jsonTurn.body.parsed.questions[0].question, "如何验收？");
    await verifyTransport(resumed, "POST", jsonPath);
    return { issue, model: "local Codex protocol fixture", reopenedStream: true, cursorForwarded: true, jsonResponse: true,
      cancelledServerJob: true, browserAbortedStream: true, revokedReaderStatus: 403,
      revokedReaderReceivedCompletion: false, viewerDeniedWrites: 403, savedStatus: "ready",
      trackerWriteBack: "skipped", dispatched: false };
  } finally {
    await Promise.all([lead, reader, resumed].map(page => page.context().close()));
  }
}

async function verifyRoleAndTaskCatalog() {
  const lead = await pageAs(owner);
  const reader = await pageAs(viewer);
  const outsider = await pageAs(member);
  const role = "legacy-sdk-private-role";
  const agents = "/api/agents";
  const rolePath = agents + "/" + role;
  const tasks = "/api/tasks";
  const models = "/api/executor-models";
  const suffix = "/?mantisLegacy=1&projectId=";
  async function check(page, path, method = "GET", body, denied) {
    const result = await call(page, path, method, body);
    if (denied) assert.equal(result.status, denied, method + " " + path + ": " + result.error);
    else assert.equal(result.ok, true, method + " " + path + ": " + result.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  async function waitForState(page, path, accepts) {
    const until = Date.now() + 14000;
    let latest;
    do {
      latest = await check(page, path);
      if (accepts(latest)) return latest;
      await delay(250);
    } while (Date.now() < until);
    throw new Error(`Did not reach the expected state at ${path}: ${latest?.status}`);
  }

  try {
    await Promise.all([
      lead.goto(origin + suffix + project + "#/agents"),
      reader.goto(origin + suffix + project + "#/agents"),
      outsider.goto(origin + suffix + evaluation.project + "#/agents"),
    ]);
    const initial = { id: role, name: "SDK role catalog fixture", projectId: project, prompt: "Review the baseline.", version: 1 };
    await check(lead, agents, "PUT", initial);
    const edited = await check(lead, agents, "PUT", { ...initial, prompt: "Review the promoted revision.", version: 2 });
    assert.equal(edited.version, 2);
    await reader.goto(origin + suffix + project + "#/agents/" + role);
    await verifyTransport(reader, "GET", rolePath);
    assert.equal((await check(reader, rolePath)).prompt, edited.prompt);
    const history = await check(reader, rolePath + "/revisions");
    const prior = history.find(item => item.version === 1);
    assert.ok(prior);
    const revision = rolePath + "/revisions/" + encodeURIComponent(prior.id);
    assert.equal((await check(reader, revision)).payload.prompt, initial.prompt);
    await check(outsider, rolePath, "GET", undefined, 403);
    await check(outsider, rolePath + "/revisions", "GET", undefined, 403);
    await check(outsider, revision, "GET", undefined, 403);
    assert.ok(!(await check(outsider, agents + "?projectId=" + project)).some(item => item.id === role));
    assert.ok(!(await check(outsider, "/api/bootstrap")).agents.some(item => item.id === role));

    const copyPath = rolePath + "/clone";
    const copy = { id: "legacy-sdk-copy", name: "Role copy", projectId: evaluation.project };
    await check(outsider, copyPath, "POST", copy, 403);
    await check(reader, copyPath, "POST", { ...copy, projectId: project }, 403);
    await check(lead, agents, "PUT", { ...edited, shared: true });
    assert.equal((await check(outsider, rolePath)).prompt, edited.prompt);
    const copied = await check(outsider, copyPath, "POST", copy);
    assert.equal(copied.projectId, evaluation.project);
    assert.equal(copied.prompt, edited.prompt);
    assert.ok(!copied.shared);
    assert.equal(copied.version, 1);

    const builtin = await check(lead, models + "?builtin=1");
    const personal = await check(lead, models + "?projectId=" + project);
    assert.ok(builtin.codex.models.length > 0);
    assert.ok(!builtin.codex.personal);
    assert.equal(personal.codex.personal, true);
    assert.ok(personal.codex.models.some(model => model.name === "Schedule fixture"));
    const modelQueries = await lead.evaluate(path => capturedRequests.filter(item => item.path === path).map(item => item.search), models);
    assert.ok(modelQueries.includes("?builtin=1") && modelQueries.includes("?projectId=" + project));

    const wf = "legacy-sdk-task-catalog-gate";
    await check(lead, "/api/workflows", "PUT", { id: wf, projectId: project, name: "SDK task approval",
      sandboxProfileId: project + "-native",
      nodes: [{ id: "gate", name: "Approve task", type: "approval", maxAttempts: 1 }], edges: [] });
    await check(lead, "/api/workflows/" + wf + "/publish", "POST", {});
    const issue = await check(lead, "/api/issues", "POST", { title: "Execution task catalog fixture", projectId: project, workflowId: wf });
    const dispatched = await check(lead, "/api/issues/" + issue.id + "/dispatch", "POST", { workflowId: wf });
    assert.ok(dispatched.id && dispatched.runId);
    const taskPath = tasks + "/" + encodeURIComponent(dispatched.id);
    assert.ok((await check(reader, tasks)).some(item => item.id === dispatched.id));
    assert.ok(!(await check(outsider, tasks)).some(item => item.id === dispatched.id));
    await check(outsider, taskPath, "GET", undefined, 403);
    assert.equal((await check(reader, taskPath)).runId, dispatched.runId);
    const approval = "/api/runs/" + dispatched.runId + "/approve";
    await waitForState(lead, "/api/runs/" + dispatched.runId, run => run.nodes?.gate?.status === "waiting_approval");
    await check(lead, approval, "POST", { nodeId: "gate" });
    const terminal = await waitForState(reader, taskPath, task => task.status === "completed");
    assert.equal(terminal.issueId, issue.id);
    assert.equal(terminal.workflowId, wf);

    return { role, revision: prior.id, copiedRole: copied.id, privateRoleStatus: 403, privateTaskStatus: 403, cloneDeniedStatus: 403,
      roleUsableWhenShared: true, catalogModes: ["builtin", "project"], task: terminal.id,
      taskRun: terminal.runId, taskStatus: terminal.status };
  } finally {
    await Promise.all([lead, reader, outsider].map(page => page.context().close()));
  }
}

async function verifyMarkets() {
  const lead = await pageAs(owner);
  const editor = await pageAs(member);
  const reader = await pageAs(viewer);
  const target = "/?mantisLegacy=1&projectId=" + evaluation.project + "#/skills";
  const market = "/api/skillhub";
  const skill = market + "/skills/release-checklist";
  const namespace = "?namespace=fixture";
  const fileName = "ref/版本 +100%.md";
  const skillId = "release-checklist";
  const schedules = "/api/schedule-jobs";
  const shared = "/api/shared-schedule-tasks";
  const routes = [];
  async function exercise(page, path, method = "GET", body, expected) {
    const result = await call(page, path, method, body);
    await verifyTransport(page, method, path.split("?")[0]);
    routes.push(method + " " + path.split("?")[0]);
    if (expected === undefined) assert.equal(result.ok, true, result.error);
    else assert.equal(result.status, expected, result.error);
    return result.body;
  }

  try {
    await Promise.all([lead, editor, reader].map(page => page.goto(origin + target)));
    await editor.locator('[data-asset-scope="skillhub"]').click();
    await editor.locator("[data-skillhub-open]").filter({ hasText: "Release checklist" }).click();
    await editor.locator('[data-skillhub-tab="files"]').click();
    await editor.locator(".skillhub-frow").filter({ hasText: "版本 +100%.md" }).click();
    await editor.getByText("Preview from 2.0.0", { exact: true }).waitFor();
    for (const path of [market + "/skills", market + "/categories", skill, skill + "/versions",
      skill + "/files", skill + "/file", skill + "/evaluation"]) {
      await verifyTransport(editor, "GET", path);
      routes.push("GET " + path);
    }
    const preview = await exercise(reader, skill + "/file?" + new URLSearchParams({
      namespace: "fixture", version: "1.0.0", path: fileName,
    }));
    assert.deepEqual(preview, { path: fileName, size: 19, previewable: true, content: "Preview from 1.0.0\n" });
    await exercise(reader, skill + "/file" + namespace, "GET", undefined, 400);

    const install = { slug: skillId, namespace: "fixture", version: "1.0.0", projectId: evaluation.project };
    await exercise(reader, market + "/install", "POST", install, 403);
    const installed = await exercise(editor, market + "/install", "POST", install);
    assert.equal(installed.id, skillId);
    assert.equal(installed.source.version, "1.0.0");
    await exercise(editor, market + "/install", "POST", install, 409);
    const update = { skillId, version: "2.0.0" };
    await exercise(reader, market + "/update", "POST", update, 403);
    const updated = await exercise(editor, market + "/update", "POST", update);
    assert.equal(updated.source.version, "2.0.0");
    assert.equal(updated.source.installedAt, installed.source.installedAt);
    await exercise(editor, market + "/update", "POST", { skillId, version: "3.0.0" }, 422);
    const assetPath = "/api/skills/" + skillId + "/files/" + fileName.split("/").map(encodeURIComponent).join("/");
    const stored = await reader.evaluate(async path => (await executionResponse(path)).text(), assetPath);
    assert.equal(stored, "Preview from 2.0.0\n");
    await verifyTransport(reader, "GET", assetPath.replace("%2B", "+"));
    await verifyNoLegacySDKFallback(reader, assetPath);
    await reader.reload();
    await reader.locator(`#assetList [data-asset-id="${skillId}"]`).click();
    const link = reader.locator(`[data-skill-file-download="${fileName}"]`);
    await link.waitFor();
    const boundHref = await link.getAttribute("href");
    assert.ok(boundHref, await link.getAttribute("title"));
    assert.equal(new URL(boundHref).origin, origin);
    assert.equal(decodeURIComponent(new URL(boundHref).pathname), decodeURIComponent(assetPath));
    const downloading = reader.waitForEvent("download");
    await link.click();
    const download = await downloading;
    assert.equal(download.suggestedFilename(), fileName.split("/").at(-1));
    assert.equal(await readFile(await download.path(), "utf8"), "Preview from 2.0.0\n");

    const input = { name: "Release check", projectId: evaluation.project, assistantPrompt: "Review releases",
      enabled: false, skipDispatch: true, cron: "0 3 * * *" };
    await exercise(reader, schedules, "POST", input, 403);
    const job = await exercise(editor, schedules, "POST", input);
    assert.ok(job.id);
    const saved = await exercise(editor, schedules, "PUT", { ...input, id: job.id, name: "Release check updated" });
    assert.equal(saved.id, job.id);
    assert.equal(saved.name, "Release check updated");
    assert.equal((await exercise(editor, schedules + "/" + job.id + "/enabled", "POST", { enabled: false })).enabled, false);
    await exercise(reader, schedules + "/" + job.id + "/run", "POST", {}, 403);
    const publish = schedules + "/" + job.id + "/publish";
    const publication = { baseVersion: 0, prompt: "Review {{params.days}} days",
      parameters: [{ name: "days", label: "Days", type: "integer", required: true, default: "7" }] };
    await exercise(reader, publish, "POST", publication, 403);
    const v1 = await exercise(lead, publish, "POST", publication);
    assert.equal(v1.version, 1);
    assert.equal(v1.parameters[0].default, "7");
    await exercise(editor, publish, "POST", publication, 409);

    const binding = { name: "Subscribed directly", projectId: project, skipDispatch: true, enabled: false,
      sharedTaskId: v1.id, sharedTaskVersion: 1, parameterValues: { days: "5" }, assistantPrompt: "Ignored copy" };
    await exercise(editor, schedules, "POST", binding, 403);
    const subscriber = await exercise(lead, schedules, "POST", binding);
    assert.ok(subscriber.id);
    assert.equal(subscriber.projectId, project);
    assert.equal(subscriber.sharedTaskVersion, 1);
    assert.equal(subscriber.parameterValues.days, "5");
    assert.ok(!subscriber.assistantPrompt);
    const v2 = await exercise(editor, publish, "POST", { ...publication, baseVersion: 1, prompt: "Review last {{params.days}} days" });
    assert.equal(v2.version, 2);
    const versions = await exercise(reader, shared + "/" + v1.id + "/versions");
    assert.deepEqual(versions.map(item => item.version), [2, 1]);
    assert.equal(versions[1].prompt, publication.prompt);
    const current = (await exercise(reader, shared)).find(item => item.id === v1.id);
    assert.equal(current.version, 2);
    for (const field of ["ownerUserId", "credentialId", "notifyTargets"]) assert.ok(!(field in current));
    const subscribedJobs = await exercise(lead, schedules);
    assert.equal(subscribedJobs.find(item => item.id === subscriber.id)?.sharedTaskVersion, 1);
    await exercise(reader, schedules + "/" + subscriber.id, "DELETE", undefined, 403);
    await exercise(lead, schedules + "/" + subscriber.id, "DELETE");
    assert.ok(!(await exercise(lead, schedules)).some(item => item.id === subscriber.id));
    return { catalog: "isolated loopback fixture", routes: [...new Set(routes)].length,
      skillVersion: updated.source.version, encodedPreview: fileName, generatedFileTreeDownload: true,
      rejectedUnboundDownload: true, failedUpdatePreservedFiles: true, viewerWritesStatus: 403,
      publicationVersions: versions.map(item => item.version), pinnedSubscriptionVersion: subscriber.sharedTaskVersion,
      stalePublicationStatus: 409 };
  } finally {
    await Promise.all([lead, editor, reader].map(page => page.context().close()));
  }
}

async function verifyEvolution(artifact) {
  const lead = await pageAs(owner);
  const editor = await pageAs(member);
  const reader = await pageAs(viewer);
  const base = "/api/evolution";
  const projectId = evaluation.project;
  const source = "/api/runs/" + evaluation.run;
  const scope = new URLSearchParams({ projectId });
  const options = "?" + scope;
  const budgetPath = base + "/budget";
  const listPath = base + "/samples";
  const pin = source + "/pin-sample";
  try {
    for (const page of [lead, editor, reader]) {
      await page.goto(origin + "/?mantisLegacy=1&" + scope + "#/evolution");
      await page.locator("#evolutionView.active").waitFor();
      await verifyTransport(page, "GET", base + "/overview");
    }
    assert.equal((await call(reader, base + "/overview?projectId=" + project)).status, 403);
    await lead.locator("[data-evo-budget-open]").first().click();
    await lead.locator("#evoBudgetDaily").fill("10000");
    await lead.locator("#evoBudgetMonthly").fill("200000");
    const budgetReply = lead.waitForResponse(response => response.url() === origin + budgetPath + options);
    await lead.locator("#evoBudgetSave").click();
    assert.equal((await budgetReply).status(), 200);
    await verifyTransport(lead, "PUT", budgetPath);
    const storedBudget = (await call(lead, base + "/overview?" + new URLSearchParams({ projectId, days: "7" }))).body;
    assert.equal(storedBudget.windowDays, 7);
    assert.deepEqual([storedBudget.budget.dailyTokenLimit, storedBudget.budget.monthlyTokenLimit], [10000, 200000]);
    const overwrittenBudget = { projectId, dailyTokenLimit: 20000, monthlyTokenLimit: 200000 };
    assert.equal((await call(editor, budgetPath + options, "PUT", overwrittenBudget)).status, 403);
    assert.equal((await call(reader, budgetPath + options, "PUT", overwrittenBudget)).status, 403);
    for (const page of [editor, reader]) await verifyTransport(page, "PUT", budgetPath);

    const workflow = (await call(lead, source)).body.workflowId;
    const sop = base + "/sops/" + encodeURIComponent(workflow);
    await lead.locator(`[data-evo-sop-open="${workflow}"]`).first().click();
    await lead.locator("#evoSopDetailPage").waitFor();
    await verifyTransport(lead, "GET", sop);
    const policy = await call(editor, sop + "/policy" + options, "PUT", {
      enabled: false, preferences: ["tokens"], batchSize: 12, model: "",
    });
    assert.equal(policy.body?.enabled, false, policy.error);
    assert.equal(policy.body?.batchSize, 12, policy.error);
    await verifyTransport(editor, "PUT", sop + "/policy");
    const assertions = { assertions: [{ kind: "artifact_exists", name: "Evidence file", path: "evolution-evidence.json", enabled: true }] };
    const stored = await call(editor, sop + "/assertions" + options, "PUT", assertions);
    assert.equal(stored.body?.assertionCount, 1, stored.error);
    assert.equal((await call(reader, sop + "/assertions" + options, "PUT", { assertions: [] })).status, 403);
    const details = await call(lead, sop + options);
    assert.equal(details.body?.assertionCount, 1, details.error);
    for (const page of [editor, reader]) await verifyTransport(page, "PUT", sop + "/assertions");

    const proposal = base + "/proposals/" + canary.proposal;
    const compare = proposal + "/replays/" + canary.replay + "/compare";
    const compared = await call(reader, compare);
    assert.equal(compared.body?.sourceRunId, evaluation.run, compared.error);
    assert.equal(compared.body.runId, canary.comparison);
    const gate = compared.body.nodes.find(node => node.id === "gate");
    assert.equal(gate?.source.status, "succeeded");
    assert.equal(gate?.replay.status, "succeeded");
    await verifyTransport(reader, "GET", compare);
    const trial = await call(lead, proposal + "/approve", "POST", { mode: "canary", percent: 20, minRuns: 5 });
    assert.equal(trial.body?.status, "canary", trial.error);
    assert.equal(trial.body.canary.percent, 20);
    const traffic = proposal + "/canary/traffic";
    assert.equal((await call(reader, traffic, "POST", { percent: 35 })).status, 403);
    const adjusted = await call(editor, traffic, "POST", { percent: 35 });
    assert.equal(adjusted.body?.canary?.percent, 35, adjusted.error);
    assert.equal((await call(lead, proposal + "/approve", "POST", { mode: "release" })).status, 409);
    const stopped = await call(lead, proposal + "/reject", "POST", { note: "Stop test trial" });
    assert.equal(stopped.body?.status, "rejected", stopped.error);
    assert.equal(stopped.body.canary.status, "aborted");
    assert.equal((await call(reader, base + "/assets/rule/" + canary.rule + "/versions")).body.liveContent, canary.liveContent);
    for (const [page, path] of [[lead, proposal + "/approve"], [reader, traffic], [editor, traffic],
      [lead, proposal + "/reject"]]) await verifyTransport(page, "POST", path);

    const ruleId = "legacy-sdk-evolution-rule";
    const rule = { id: ruleId, projectId, name: "Regression rule" };
    for (const content of ["- Report evidence", "- Report verified evidence"]) {
      assert.equal((await call(lead, "/api/rules", "PUT", { ...rule, content })).ok, true);
    }
    const asset = base + "/assets/rule/" + ruleId;
    const versions = await call(reader, asset + "/versions");
    assert.equal(versions.body?.currentVersion, 2, versions.error);
    assert.equal((await call(reader, asset + "/rollback", "POST", { version: 1 })).status, 403);
    const rolled = await call(editor, asset + "/rollback", "POST", { version: 1, note: "E2E rollback" });
    assert.equal(rolled.body?.version, 3, rolled.error);
    assert.equal((await call(reader, asset + "/versions")).body.liveContent, "- Report evidence");
    await verifyTransport(reader, "GET", asset + "/versions");
    await verifyTransport(editor, "POST", asset + "/rollback");
    await verifyTransport(reader, "POST", asset + "/rollback");

    assert.equal((await call(reader, pin, "POST", { note: "Denied for viewer" })).status, 403);
    assert.equal((await call(editor, pin, "POST", { note: "Approved run" })).body.runId, evaluation.run);
    assert.ok((await call(reader, listPath + options)).body.some(item => item.runId === evaluation.run));
    assert.equal((await call(editor, pin, "DELETE")).body.status, "deleted");
    assert.ok(!(await call(reader, listPath + options)).body.some(item => item.runId === evaluation.run));
    for (const [page, method, path] of [[reader, "POST", pin], [editor, "POST", pin],
      [reader, "GET", listPath], [editor, "DELETE", pin]]) await verifyTransport(page, method, path);

    const text = await lead.evaluate(({ run, artifact }) => evoStoryReadArtifact(run, artifact), { run, artifact });
    assert.deepEqual(JSON.parse(text), { decision: "approved", scope: "legacy-sdk" });
    assert.equal(createHash("sha256").update(text).digest("hex"), artifact.sha256);
    await verifyTransport(lead, "GET", runPath + "/artifacts/" + artifact.id);
    return { project: projectId, workflow, dailyTokenLimit: 10000, monthlyTokenLimit: 200000,
      memberBudgetStatus: 403, viewerWriteStatus: 403, crossProjectStatus: 403,
      assertionCount: 1, assetVersion: 3, memberPinnedAndRemoved: true, artifactSha256: artifact.sha256,
      canary: { proposal: canary.proposal, replay: canary.replay, comparisonRun: canary.comparison,
        initialPercent: 20, adjustedPercent: 35, earlyPromotionStatus: 409, stopped: true } };
  } finally {
    await Promise.all([lead, editor, reader].map(page => page.context().close()));
  }
}

async function verifyProjectCatalog(page, reader) {
  const id = "legacy-sdk-catalog";
  const projectsPath = "/api/projects";
  const projectPath = projectsPath + "/" + id;
  const repositories = "/api/repositories";
  const requests = "/api/project-join-requests";
  const { ownerId } = (await call(page, projectsPath + "/" + project)).body;
  const create = await call(page, projectsPath, "POST", {
    id, name: "Legacy SDK project catalog", ownerId,
  });
  assert.equal(create.body?.id, id, create.error);
  assert.equal(create.body.ownerId, ownerId);
  const payload = { projectId: id, repoUrl: "git@example.invalid:fixture/widgets.git", defaultBranch: "main" };
  const repo = await call(page, repositories, "POST", payload);
  assert.ok(repo.body?.id, repo.error);
  const repoPath = repositories + "/" + encodeURIComponent(repo.body.id);
  const deleteRepo = repositories + "?" + new URLSearchParams({ id: repo.body.id });
  const updated = await call(page, repositories, "PUT", { ...payload, id: repo.body.id, defaultBranch: "release" });
  assert.equal(updated.body?.defaultBranch, "release", updated.error);
  assert.equal((await call(page, repoPath)).body.cloneUrl, payload.repoUrl);
  assert.ok((await call(page, repositories)).body.some(item => item.id === repo.body.id));
  assert.ok(!(await call(reader, repositories)).body.some(item => item.id === repo.body.id));
  assert.equal((await call(reader, deleteRepo, "DELETE")).status, 403);
  await verifyTransport(reader, "GET", repositories);
  await verifyTransport(reader, "DELETE", repositories);
  for (const path of ["/api/git-http-hosts", "/api/git-https-hosts"]) {
    assert.ok(Array.isArray((await call(page, path)).body));
    await verifyTransport(page, "GET", path);
  }

  await reader.goto(origin + "/?mantisLegacy=1#/projects");
  await reader.locator("#projectsView.active").waitFor();
  await reader.locator('[data-project-filter="all"]').click();
  const apply = reader.locator(`[data-project-join="${id}"]`);
  async function applyInProjectDirectory(reason) {
    await apply.click();
    await reader.locator("#confirmPromptMultiline").fill(reason);
    const pending = reader.waitForResponse(response =>
      response.url() === origin + projectPath + "/join-requests" && response.request().method() === "POST");
    await reader.locator("#confirmOkBtn").click();
    const response = await pending;
    assert.equal(response.status(), 200);
    const body = await response.json();
    assert.equal(body.reason, reason);
    await reader.locator(`[data-project-join-withdraw="${body.id}"]`).waitFor();
    return body;
  }
  const first = await applyInProjectDirectory("First application");
  const forbiddenApproval = requests + "/" + first.id + "/approve";
  assert.equal((await call(reader, forbiddenApproval, "POST", { role: "viewer" })).status, 403);
  await verifyTransport(reader, "POST", forbiddenApproval);
  const withdrawal = requests + "/" + first.id + "/withdraw";
  const withdrawn = reader.waitForResponse(response => response.url() === origin + withdrawal);
  await reader.locator(`[data-project-join-withdraw="${first.id}"]`).click();
  assert.equal((await (await withdrawn).json()).status, "withdrawn");
  await verifyTransport(reader, "POST", withdrawal);

  const second = await applyInProjectDirectory("Withdraw and reapply");
  const rejection = requests + "/" + second.id + "/reject";
  assert.equal((await call(page, rejection, "POST", {})).body.status, "rejected");
  await reader.reload();
  await reader.locator('[data-project-filter="all"]').click();
  const third = await applyInProjectDirectory("Read-only access");
  const filteredPath = requests + "?" + new URLSearchParams({ projectId: id, status: "pending" });
  assert.deepEqual((await call(page, filteredPath)).body.map(item => item.id), [third.id]);
  const approval = requests + "/" + third.id + "/approve";
  const approved = await call(page, approval, "POST", { role: "viewer" });
  assert.equal(approved.body?.status, "approved", approved.error);
  assert.equal(approved.body.role, "viewer");
  assert.equal((await call(page, approval, "POST", {})).status, 409);
  const roster = await call(reader, projectPath);
  assert.ok(roster.body.members.some(member => member.userId === third.userId && member.role === "viewer"));
  assert.equal((await call(reader, deleteRepo, "DELETE")).status, 403);
  assert.equal((await call(page, deleteRepo, "DELETE")).body.status, "deleted");
  assert.equal((await call(page, repoPath)).status, 404);
  assert.ok((await call(page, projectPath, "DELETE")).body.archivedAt);

  for (const [client, method, path] of [
    [page, "POST", projectsPath], [page, "DELETE", projectPath], [reader, "GET", projectPath],
    [page, "POST", repositories], [page, "PUT", repositories], [page, "GET", repositories],
    [page, "DELETE", repositories], [reader, "DELETE", repositories], [page, "GET", repoPath],
    [reader, "POST", projectPath + "/join-requests"], [reader, "GET", requests],
    [page, "GET", requests], [page, "POST", rejection], [page, "POST", approval],
  ]) await verifyTransport(client, method, path);
  const search = await page.evaluate(path => capturedRequests.find(item =>
    item.method === "GET" && item.path === path && item.search.includes("status=pending"))?.search, requests);
  assert.deepEqual(Object.fromEntries(new URLSearchParams(search)), { projectId: id, status: "pending" });
  return { project: id, repository: repo.body.id, branch: "release", viewerWriteStatus: 403,
    withdrawal: first.id, rejection: second.id, approval: third.id, role: approved.body.role,
    duplicateApprovalStatus: 409, archived: true };
}

async function verifyObservabilityAndWorkflows(lead, reader) {
  const manager = await pageAs(maintainer);
  const peer = await pageAs(member);
  const sources = "/api/insights/v1/sources";
  const metrics = "/api/workflow-metrics";
  const analytics = "/api/analytics";
  const {secondProject} = legacyKnowledgeFixture;
  const scoped = (path, filters) => path + "?" + new URLSearchParams(filters);
  const sourceList = scoped(sources, {projectId: project});
  async function check(page, path, method = "GET", body, failure) {
    const response = await call(page, path, method, body);
    if (failure) assert.equal(response.status, failure, method + " " + path);
    else assert.equal(response.ok, true, method + " " + path + " " + response.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return response.body;
  }
  function nextResponse(page, path, method) {
    return page.waitForResponse(response => new URL(response.url()).pathname === path && response.request().method() === method);
  }
  try {
    await Promise.all([manager, peer].map(page => page.goto(origin + explicit)));
    await Promise.all([manager, peer].map(page => page.waitForFunction(() => state.currentUser?.id)));
    const fixtureInput = {projectId: project, name: "External metrics SDK fixture", expiresInDays: 7, userMappings: {}};
    await check(reader, sourceList, "GET", undefined, 403);
    await check(reader, sources, "POST", fixtureInput, 403);
    await check(peer, sources, "POST", {...fixtureInput, projectId: secondProject}, 403);
    await check(manager, scoped(sources, {projectId: secondProject}), "GET", undefined, 403);
    await manager.evaluate(() => { state.obsScope = "project"; state.obsTab = "overview"; switchView("observability"); });
    const sourcesButton = manager.locator("#obsManageSources");
    const listing = nextResponse(manager, sources, "GET");
    await sourcesButton.click();
    assert.equal((await listing).status(), 200);
    const dialog = manager.locator("dialog.obs-source-dialog");
    await dialog.locator('[name="name"]').fill(fixtureInput.name);
    await dialog.locator('[name="days"]').fill("7");
    const createdResponse = nextResponse(manager, sources, "POST");
    await dialog.locator('button[type="submit"]').click();
    const created = await createdResponse;
    assert.equal(created.status(), 201);
    assert.equal(created.headers()["cache-control"], "no-store");
    const {source, token} = await created.json();
    assert.equal(source.projectId, project);
    assert.ok(token.startsWith("afi_") && token.startsWith(source.tokenPrefix));
    await dialog.locator("[data-token]").waitFor();
    assert.equal(await dialog.locator("[data-token]").inputValue(), token);
    await verifyTransport(manager, "POST", sources);
    const listed = await check(lead, sourceList);
    assert.equal(listed.filter(row => row.id === source.id).length, 1);
    assert.ok(!JSON.stringify(listed).includes(token));
    const ingest = await dialog.locator("[data-created] code").innerText();
    assert.equal(new URL(ingest).href, origin + "/api/insights/v1/ingest");
    const event = {id: "sdk-external-event", type: "workflow_execution", externalExecutionId: "sdk-external-1",
      workflow: {id: "sdk-reported-workflow", name: "Reported from isolated test"},
      status: "failed", startedAt: new Date(Date.now() - 60000).toISOString(), finishedAt: new Date().toISOString(),
      usage: [{provider: "fixture", model: "fixture-model", inputTokens: 10, outputTokens: 5, costStatus: "unknown"}]};
    const report = data => manager.request.post(ingest, {headers: {Authorization: "Bearer " + token}, data});
    const accepted = await report(event);
    assert.equal(accepted.status(), 201);
    const replayed = await report(event);
    assert.equal(replayed.status(), 200);
    assert.equal((await replayed.json()).status, "duplicate");
    assert.equal((await report({...event, status: "succeeded"})).status(), 409);
    const filter = {projectId: project, origin: "external", scope: "overview", dashboard: "1", grain: "week", tz: "Asia/Shanghai"};
    const snapshot = await check(reader, scoped(analytics, filter));
    assert.equal(snapshot.summary.totalTokens, 15);
    assert.equal(snapshot.summary.failedRuns, 1);
    assert.ok(snapshot.dashboard);
    await check(peer, scoped(analytics, filter), "GET", undefined, 403);
    await check(reader, scoped(analytics, {...filter, from: "invalid"}), "GET", undefined, 400);
    await reader.evaluate(() => {
      state.obsScope = "project"; state.obsTab = "overview"; state.obsOriginFilter = "external"; state.obsTrendGrain = "week";
      switchView("observability");
    });
    await reader.waitForFunction(() => state.analytics?.summary?.totalTokens === 15 && !state.obsAnalyticsLoading);
    assert.ok(await reader.evaluate(p => capturedRequests.some(item => {
      const query = new URLSearchParams(item.search);
      return item.path === "/api/analytics" && item.rust && query.get("projectId") === p &&
        query.get("dashboard") === "1" && query.get("grain") === "week" && query.get("origin") === "external";
    }), project));

    const revokePath = sources + "/" + source.id;
    await check(reader, revokePath, "DELETE", undefined, 403);
    const revoked = nextResponse(manager, revokePath, "DELETE");
    await dialog.locator('[data-revoke="' + source.id + '"]').click();
    assert.equal((await revoked).status(), 200);
    await dialog.locator("[data-created]").waitFor({state: "hidden"});
    assert.equal(await dialog.locator("[data-token]").inputValue(), "");
    await verifyTransport(manager, "DELETE", revokePath);
    assert.equal((await report(event)).status(), 401);
    assert.ok((await check(lead, sourceList)).find(row => row.id === source.id).revokedAt);
    assert.equal((await check(reader, scoped(analytics, filter))).summary.totalTokens, 15);

    const readMetrics = nextResponse(reader, metrics, "GET");
    await reader.evaluate(() => switchView("sops"));
    const listedMetrics = await readMetrics;
    assert.equal(listedMetrics.status(), 200);
    assert.equal(new URL(listedMetrics.url()).searchParams.get("projectId"), project);
    assert.ok((await listedMetrics.json()).some(row => row.workflowId === project + "-gate" && row.totalRuns >= 1));
    await verifyTransport(reader, "GET", metrics);
    await check(peer, scoped(metrics, {projectId: project}), "GET", undefined, 403);

    await writeFile(metricsTemplateSeed, "ready");
    const template = await waitForProof(async () => {
      const workflows = await check(lead, "/api/workflows");
      return workflows.find(row => row.generic && row.id === "generic-backend-delivery");
    }, Boolean, "Generic test template was not loaded");
    const workflow = "/api/workflows/" + template.id;
    const executorPath = workflow + "/executor-requirements";
    const requirement = nextResponse(reader, executorPath, "GET");
    const requirementPath = scoped(executorPath, {projectId: project});
    assert.ok(Array.isArray(await check(reader, requirementPath)));
    assert.equal((await requirement).headers()["cache-control"], "private, no-store");
    assert.ok(await reader.evaluate(path => capturedRequests.some(item => item.path === path && item.cache === "no-store"), executorPath));
    await check(peer, requirementPath, "GET", undefined, 403);
    const agents = workflow + "/agents";
    const roles = await check(reader, agents);
    assert.ok(roles.length > 0);
    const [role] = roles;
    const update = {...role, description: "Updated by isolated SDK test"};
    await check(manager, agents, "PUT", update, 409);
    const savedRole = await check(lead, agents, "PUT", update);
    assert.equal(savedRole.description, update.description);
    assert.equal(savedRole.version, role.version + 1);
    await check(lead, agents, "PUT", update, 400);
    assert.equal((await check(reader, agents)).find(item => item.id === role.id).description, update.description);
    await check(lead, agents, "PUT", {...role, version: savedRole.version});
    return {sourceId: source.id, maintainerManagedSource: true, tokenOneTime: true, replayStatus: 200,
      changedReplayStatus: 409, revokedIngressStatus: 401, historicalTokens: 15, viewerManagementStatus: 403,
      workflowMetricsProject: project, templateId: template.id, templateRoleId: role.id,
      templateWritesAdminOnly: true, executorRequirementsNoStore: true, wrongProjectStatus: 403};
  } finally {
    await Promise.all([manager, peer].map(page => page.context().close()));
  }
}

async function verifyLegacyKnowledge(lead, reader) {
  const guest = await pageAs(member);
  const path = "/api/knowledge/";
  const queue = path + "submissions";
  const { endpoint, token, documentPath, secondProject } = legacyKnowledgeFixture;
  const scoped = (route, filters) => route + "?" + new URLSearchParams(filters);
  async function check(page, route, method = "GET", body, failure) {
    const result = await call(page, route, method, body);
    if (failure) assert.equal(result.status, failure, method + " " + route + " " + result.error);
    else assert.equal(result.ok, true, method + " " + route + " " + result.error);
    await verifyTransport(page, method, route.split("?")[0]);
    return result.body;
  }

  try {
    await guest.goto(origin + "/?mantisLegacy=1&projectId=" + secondProject);
    await guest.waitForFunction(() => state.currentUser?.id);
    const initial = await check(lead, path + "settings");
    assert.equal(initial.ready, false);
    await check(reader, scoped(path + "sources", {projectId: project}), "GET", undefined, 503);
    const input = {enabled: true, url: endpoint, token, writeEnabled: false, defaultSources: ["first-source"],
      projectSources: {[project]: ["first-source"], [secondProject]: ["second-source"]}};
    await check(reader, path + "settings", "PUT", input, 403);
    await check(reader, path + "check", "POST", {url: endpoint, token}, 403);
    const configured = await check(lead, path + "settings", "PUT", input);
    assert.equal(configured.ready && configured.tokenConfigured, true);
    assert.ok(!Object.hasOwn(configured, "token") && !JSON.stringify(configured).includes(token));
    const viewerConfig = await check(reader, path + "settings");
    assert.equal(viewerConfig.canManage, false);
    const outsiderConfig = await check(guest, path + "settings");
    assert.ok(!Object.hasOwn(outsiderConfig.projectSources, project));
    const probe = await check(lead, path + "check", "POST");
    assert.ok(probe.ok && probe.tools.includes("kb_fetch"));

    const sources = await check(reader, scoped(path + "sources", {projectId: project}));
    assert.deepEqual(sources.filter(row => row.allowed).map(row => row.id), ["first-source"]);
    await check(guest, scoped(path + "sources", {projectId: project}), "GET", undefined, 403);
    const query = {query: "handbook + 当前项目", projectId: project};
    const results = await check(reader, path + "search", "POST", query);
    assert.deepEqual(results.sources, ["first-source"]);
    assert.equal(results.result.results[0].path, documentPath);
    await check(reader, path + "search", "POST", {...query, sources: ["second-source"]}, 400);
    await check(guest, path + "search", "POST", query, 403);
    const document = {projectId: project, source: "first-source", path: documentPath, start: "2", end: "2"};
    const selected = await check(reader, scoped(path + "document", document));
    assert.deepEqual(selected.lines, [{number: 2, text: "Reviewed handbook line"}]);
    assert.equal(selected.path, documentPath);
    await check(guest, scoped(path + "document", document), "GET", undefined, 403);
    await check(reader, scoped(path + "document", {...document, source: "second-source"}), "GET", undefined, 403);

    const candidatePath = scoped(path + "candidates", {projectId: project});
    const candidates = await check(reader, candidatePath);
    const candidate = candidates.find(row => row.artifact.runId === run && row.artifact.name === "knowledge.md");
    assert.ok(candidate?.artifact.id, "The run's knowledge.md should be available to its project viewer");
    await check(guest, candidatePath, "GET", undefined, 403);
    assert.ok(!(await check(guest, path + "candidates")).some(row => row.artifact.id === candidate.artifact.id));
    const artifactInput = {runId: run, artifactId: candidate.artifact.id};
    await check(reader, queue, "POST", artifactInput, 403);
    await check(guest, queue, "POST", {...artifactInput, projectId: secondProject}, 403);
    const pending = await check(lead, queue, "POST", artifactInput);
    assert.equal(pending.projectId, project);
    assert.equal(pending.status, "pending");
    assert.match(pending.content, /Retained knowledge fixture/);
    assert.equal((await check(lead, candidatePath)).find(row => row.artifact.id === candidate.artifact.id).submissionId, pending.id);
    await check(lead, queue, "POST", artifactInput, 409);
    const itemPath = queue + "/" + pending.id;
    assert.equal((await check(reader, itemPath)).id, pending.id);
    await check(guest, itemPath, "GET", undefined, 403);
    await check(guest, scoped(queue, {projectId: project}), "GET", undefined, 403);
    assert.ok(!(await check(guest, queue)).some(row => row.id === pending.id));

    const draft = {title: "Reviewed document", path: "guides/reviewed.md", source: "first-source",
      content: "Ready to share", reviewNote: "Checked by owner"};
    const edited = await check(lead, itemPath, "PUT", draft);
    assert.equal(edited.reviewNote, draft.reviewNote);
    await check(reader, itemPath + "/publish", "POST", undefined, 403);
    await check(lead, itemPath + "/publish", "POST", undefined, 403);
    await check(lead, path + "settings", "PUT", {...input, token: "", writeEnabled: true});
    const published = await check(lead, itemPath + "/publish", "POST");
    assert.equal(published.status, "published");
    assert.equal(published.commit, "fixture-reviewed-revision");
    await check(lead, itemPath + "/publish", "POST", undefined, 409);
    await check(lead, itemPath, "PUT", draft, 409);
    assert.ok((await check(reader, scoped(queue, {projectId: project, status: "published"}))).some(row =>
      row.id === pending.id && !Object.hasOwn(row, "content")));

    const other = await check(guest, queue, "POST", {projectId: secondProject, title: "Draft to reject", content: "Draft"});
    const otherPath = queue + "/" + other.id;
    await check(reader, otherPath + "/reject", "POST", {reviewNote: "forbidden"}, 403);
    const rejected = await check(lead, otherPath + "/reject", "POST", {reviewNote: "Needs evidence"});
    assert.equal(rejected.status, "rejected");
    assert.equal(rejected.reviewNote, "Needs evidence");
    await check(lead, otherPath, "DELETE");
    await check(lead, otherPath, "GET", undefined, 404);
    const cleared = await check(lead, path + "settings", "PUT", {enabled: false, clearToken: true});
    assert.equal(cleared.ready || cleared.tokenConfigured, false);
    return {configured: true, credentialMasked: true, roleChecks: true, isolatedProjectReads: true,
      encodedDocumentPath: selected.path, line: selected.lines[0].number, run: candidate.artifact.runId,
      artifact: candidate.artifact.id, submission: pending.id, writeback: published.commit,
      publishedConflict: 409, rejectionAndDelete: true, cleared: true};
  } finally {
    await guest.context().close();
  }
}

async function verifyMcpMarketAndUploadRecovery() {
  const lead = await pageAs(owner);
  const peer = await pageAs(viewer);
  const catalog = "/api/mcp-market";
  const install = catalog + "/install";
  const servers = "/api/mcp-servers";
  const custom = servers + "/custom";

  async function check(page, path, method = "GET", input, failure) {
    const result = await call(page, path, method, input);
    if (failure) assert.equal(result.status, failure, method + " " + path + ": " + result.error);
    else assert.equal(result.ok, true, method + " " + path + " " + result.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  function responseOn(page, method, accepts) {
    return page.waitForResponse(response => response.request().method() === method &&
      accepts(new URL(response.url()).pathname));
  }

  try {
    await Promise.all([lead, peer].map(page => page.goto(origin + explicit)));
    await Promise.all([lead, peer].map(page => page.waitForFunction(() => state.currentUser?.id)));
    await lead.evaluate(() => switchView("mcp"));
    const matched = await check(lead, catalog + "?q=GitHub");
    assert.ok(matched.items.some(entry => entry.id === "github"));
    const missing = await check(lead, catalog + "?q=nonexistent+catalog+entry");
    assert.equal(missing.total, matched.total);
    assert.equal(missing.items.length, 0);
    const catalogInput = {marketId: "github", scope: "project", projectId: project};
    await check(peer, install, "POST", catalogInput, 403);
    await check(lead, install, "POST", {...catalogInput, marketId: "invalid-sdk-catalog-item"}, 404);
    const createdMarket = responseOn(lead, "POST", path => path === install);
    await lead.locator('#mcpMarketGrid [data-mcp-install="github"]').click();
    const installedResponse = await createdMarket;
    assert.equal(installedResponse.status(), 201);
    const installed = await installedResponse.json();
    assert.equal(installed.projectId, project);
    assert.equal(installed.scope, "project");
    assert.equal(installed.marketId, "github");
    assert.equal(installed.authType, "github-token");
    await verifyTransport(lead, "POST", install);
    await check(lead, install, "POST", catalogInput, 409);
    const listed = await check(lead, servers);
    assert.equal(listed.filter(row => row.id === installed.id).length, 1);

    const personalRequest = {scope: "personal", projectId: project,
      server: {id: "private-sdk-mcp", name: "Private SDK MCP", transport: "http", url: "https://sdk-mcp.invalid/mcp",
        ownerUserId: 4294967295, headers: {Authorization: "Bearer sdk-mcp-placeholder"}}};
    await check(peer, custom, "POST", {...personalRequest, scope: "project"}, 403);
    const privateMcp = await check(lead, custom, "POST", personalRequest);
    assert.equal(privateMcp.scope, "personal");
    assert.equal(privateMcp.projectId ?? "", "");
    assert.notEqual(privateMcp.ownerUserId, personalRequest.server.ownerUserId);
    assert.ok(!JSON.stringify(privateMcp).includes("sdk-mcp-placeholder"));
    assert.ok(!(await check(peer, servers)).some(entry => entry.id === privateMcp.id));

    await lead.evaluate(() => openCustomMCPModal());
    const form = lead.locator("#customMcpForm");
    await form.locator('[name="id"]').fill("recover-sdk-mcp");
    await form.locator('[name="name"]').fill("Recoverable MCP upload");
    await form.locator('[name="transport"]').selectOption("stdio");
    await form.locator('[name="command"]').fill("node");
    await form.locator('[name="args"]').fill("server.txt");
    await form.locator("#mcpZipPick").setInputFiles({
      name: "broken.zip", mimeType: "application/zip", buffer: Buffer.from("not a ZIP archive"),
    });
    const create = responseOn(lead, "POST", path => path === custom);
    const invalidUpload = responseOn(lead, "POST", path => path.startsWith(servers + "/") && path.endsWith("/files"));
    await form.locator("#customMcpSubmit").click();
    const created = await create;
    assert.equal(created.status(), 201);
    const saved = await created.json();
    const assetPath = servers + "/" + saved.id;
    assert.equal((await invalidUpload).status(), 400);
    await verifyTransport(lead, "POST", assetPath + "/files");
    await lead.waitForFunction(id => state.editingMCPId === id, saved.id);
    assert.equal(await form.locator('[name="id"]').inputValue(), saved.id);
    assert.ok(await form.locator('[name="id"]').isDisabled());
    assert.match(await form.locator("#customMcpSubmit").innerText(), /保存/);
    assert.match(await form.getByRole("alert").innerText(), /配置已保存，文件未上传/);
    assert.equal((await check(lead, servers)).find(entry => entry.id === saved.id).fileRefs?.length ?? 0, 0);

    await form.locator("#mcpZipPick").setInputFiles(mcpUploadZip);
    const corrected = responseOn(lead, "POST", path => path === assetPath + "/files").catch(error => error);
    const update = responseOn(lead, "PUT", path => path === servers).catch(error => error);
    await form.locator("#customMcpSubmit").click();
    const updated = await update;
    if (updated instanceof Error) {
      const editor = await form.evaluate(form => ({
        invalid: [...form.elements].filter(control => control.validity && !control.validity.valid).map(control => control.name),
        editing: form.mcpEditing?.id,
        requests: capturedRequests.filter(item => item.path.startsWith("/api/mcp-servers")).map(({method, path}) => [method, path]),
      }));
      throw new Error(`Custom MCP update did not reach the service: ${JSON.stringify(editor)}`, {cause: updated});
    }
    assert.equal(updated.status(), 200, await updated.text());
    const uploaded = await corrected;
    if (uploaded instanceof Error) throw uploaded;
    assert.equal(uploaded.status(), 200);
    const uploadedAsset = await uploaded.json();
    assert.equal(uploadedAsset.id, saved.id);
    const source = uploadedAsset.fileRefs.find(item => item.path.endsWith("server.txt"));
    assert.ok(source);
    const binaryPath = assetPath + "/files/" + source.path.split("/").map(encodeURIComponent).join("/");
    const bytes = await lead.evaluate(async path => [...new Uint8Array(await (await executionResponse(path)).arrayBuffer())], binaryPath);
    await verifyTransport(lead, "GET", binaryPath);
    assert.equal(Buffer.from(bytes).toString(), "Mantis SDK sample MCP content\n");
    assert.equal(createHash("sha256").update(Buffer.from(bytes)).digest("hex"), source.sha256);
    await verifyTransport(lead, "PUT", servers);
    const latest = await check(lead, servers);
    assert.equal(latest.filter(entry => entry.name === "Recoverable MCP upload").length, 1);
    assert.equal(latest.find(entry => entry.id === saved.id).fileRefs.length, 1);

    for (const id of [installed.id, privateMcp.id, saved.id]) {
      await check(lead, servers + "?id=" + encodeURIComponent(id), "DELETE");
    }
    return {marketId: installed.marketId, projectId: project, duplicateStatus: 409, missingStatus: 404,
      viewerWriteStatus: 403, privateScopeIsolated: true, maskedAuthentication: true,
      customUpload: {invalidZipStatus: 400, sameAssetId: true, duplicateCount: 1, sha256: source.sha256}};
  } finally {
    await Promise.all([lead, peer].map(page => page.context().close()));
  }
}

async function verifyRunControlAndRetry() {
  const lead = await pageAs(owner);
  const readOnly = await pageAs(viewer);
  const workflow = "legacy-sdk-control-run";
  const nodes = [{
    id: "work", name: "Checkpoint and retry on Runner", type: "script", scriptLanguage: "shell", maxAttempts: 1,
    script: [
      "set -eu",
      "if [ ! -f checkpoint.txt ]; then",
      "  printf '%s\n' 'saved-before-pause' > checkpoint.txt",
      "  printf '%s\n' 'sdk-control-checkpoint-ready'",
      "  sleep 45",
      "fi",
      "if [ ! -f failed-once.txt ]; then",
      "  printf '%s\n' 'saved-before-retry' > failed-once.txt",
      "  exit 17",
      "fi",
      "cat checkpoint.txt failed-once.txt > control-evidence.txt",
    ].join("\n"),
    artifactOutputs: [{name: "control-evidence.txt", path: "control-evidence.txt", mediaType: "text/plain", required: true}],
  }];

  async function check(page, path, method = "GET", input, failure) {
    const result = await call(page, path, method, input);
    if (failure) assert.equal(result.status, failure, method + " " + path + ": " + result.error);
    else assert.equal(result.ok, true, method + " " + path + " " + result.error);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  try {
    await Promise.all([lead, readOnly].map(page => page.goto(origin + explicit)));
    await Promise.all([lead, readOnly].map(page => page.waitForFunction(() => state.currentUser?.id)));
    await check(lead, "/api/runners/" + runner + "/shared-projects", "PUT", {projectIds: [project]});
    await check(lead, "/api/workflows", "PUT", {id: workflow, projectId: project, name: "Run control SDK acceptance",
      sandboxProfileId: project + "-native", nodes, edges: []});
    await check(lead, "/api/workflows/" + workflow + "/publish", "POST", {});
    const created = await check(lead, "/api/runs", "POST", {projectId: project, workflowId: workflow, runnerId: runner,
      input: "Verify pause, resume and retry with the same Runner workspace"});
    const base = "/api/runs/" + created.id;
    assert.equal(created.executionContext.executionRunnerId, runner);
    const logPath = base + "/logs?nodeId=work";
    await waitForProof(() => check(lead, logPath), response =>
      JSON.stringify(response.logs ?? []).includes("sdk-control-checkpoint-ready"), "Runner did not enter the original script");
    const running = await check(lead, base + "/wait?timeoutSec=0");
    assert.deepEqual([running.status, running.terminal, running.timedOut], ["running", false, true]);
    await check(lead, base + "/wait?timeoutSec=-1", "GET", undefined, 400);
    await check(readOnly, base + "/pause", "POST", {}, 403);
    await check(lead, base + "/pause", "POST");
    const paused = await waitForProof(() => check(lead, base + "/control"), response => {
      if (response.runnerStopping) assert.ok(!response.allowedActions.includes("runs_resume"));
      return response.pauseRequested && response.allowedActions.includes("runs_resume");
    }, "Run did not settle at its pause point");
    assert.equal(paused.mode, "sop");
    assert.equal(paused.status, "waiting");
    assert.equal(paused.runnerStopping, false);
    assert.ok(paused.allowedActions.includes("runs_resume"));
    assert.equal((await check(readOnly, base + "/control")).runId, created.id);
    const pausedWait = await check(lead, base + "/wait?timeoutSec=0");
    assert.deepEqual([pausedWait.status, pausedWait.terminal, pausedWait.timedOut], ["waiting", false, false]);
    await check(readOnly, base + "/resume", "POST", {}, 403);
    await check(lead, base + "/resume", "POST", undefined, 400);

    const resumed = await lead.evaluate(id => requestRunActivation(id, "resume", {context: "Resume the saved workspace"}), created.id);
    assert.equal(resumed.ok, true);
    await verifyTransport(lead, "POST", base + "/resume");
    const failed = await waitForProof(() => check(lead, base), response =>
      response.status === "failed", "Resumed Runner did not report the deliberate failure");
    assert.equal(failed.executionContext.executionRunnerId, runner);
    assert.equal(failed.nodes.work.status, "failed");
    const failedWait = await check(lead, base + "/wait?timeoutSec=0");
    assert.equal(failedWait.terminal, true);
    const expected = {status: failed.nodes.work.status, attempt: failed.nodes.work.attempt,
      reworkCount: failed.nodes.work.reworkCount || 0};
    await check(readOnly, base + "/retry", "POST", {nodeId: "work", expected}, 403);
    await check(lead, base + "/retry", "POST", {nodeId: "work", expected: {...expected, attempt: expected.attempt + 1}}, 409);
    assert.equal((await check(lead, base)).nodes.work.attempt, expected.attempt);
    const retried = await lead.evaluate(({id, expected}) => requestRunActivation(id, "retry",
      {nodeId: "work", expected, reason: "Retry the isolated Runner script"}), {id: created.id, expected});
    assert.equal(retried.ok, true);
    await verifyTransport(lead, "POST", base + "/retry");
    const complete = await waitForProof(() => check(lead, base), response =>
      response.status === "succeeded", "Retried Runner did not succeed from its workspace");
    assert.equal(complete.executionContext.executionRunnerId, runner);
    const artifact = complete.artifacts.find(item => item.path === "control-evidence.txt");
    assert.ok(artifact, "Runner did not publish the recovered file");
    const artifactPath = base + "/artifacts/" + artifact.id;
    const evidence = await lead.evaluate(async path => (await executionResponse(path)).text(), artifactPath);
    await verifyTransport(lead, "GET", artifactPath);
    assert.equal(evidence, "saved-before-pause\nsaved-before-retry\n");
    const observed = await lead.evaluate(path => capturedRequests.filter(item => item.method === "POST" &&
      (item.path === path + "/retry" || item.path === path + "/resume")), base);
    assert.deepEqual(observed.filter(item => item.prefer === "respond-async").map(item => item.path), [base + "/resume", base + "/retry"]);
    assert.equal(observed.filter(item => !item.prefer).length, 2);
    return {run: created.id, runner, pausedStatus: paused.status, zeroWaitOnRunningTimedOut: running.timedOut,
      malformedActivationWithoutBodyStatus: 400, viewerControlsStatus: 403, synchronousStaleRetryStatus: 409,
      asyncResume: true, asyncRetry: true, finalStatus: complete.status, evidenceSha256: artifact.sha256};
  } finally {
    await Promise.all([lead, readOnly].map(page => page.context().close()));
  }
}

async function verifyModelConfiguration() {
  const { userId, cookie, endpoint, key, otherEndpoint, release } = modelFixture;
  const lead = await pageAs(cookie);
  const peer = await pageAs(viewer);
  const legacyPage = origin + "/?mantisLegacy=1";
  const user = "/api/users/" + userId;
  const models = user + "/cli-models/probe";
  const review = "/api/assistant/approval-review/probe";
  const prefs = "/api/assistant/preferences";
  const install = "/api/assistant/cli-install";
  let reopened;

  async function check(page, path, method = "GET", input, status) {
    const result = await call(page, path, method, input);
    if (status) assert.equal(result.status, status, method + " " + path);
    else assert.equal(result.ok, true, method + " " + path + " " + result.error);
    await verifyTransport(page, method, path);
    assert.ok(!JSON.stringify(result.body ?? null).includes(key));
    return result.body;
  }

  async function cliRequest(page, method, engine, prefer = false) {
    const result = await page.evaluate(async ({install, method, engine, prefer}) => {
      const url = method === "GET" ? install + "?engine=" + encodeURIComponent(engine) : install;
      const response = await executionResponse(url, {
        method, headers: prefer ? {Prefer: "respond-async"} : {},
        body: method === "POST" ? JSON.stringify({engine}) : undefined,
      });
      return {status: response.status, body: await response.json(), applied: response.headers.get("Preference-Applied")};
    }, {install, method, engine, prefer});
    await verifyTransport(page, method, install);
    return result;
  }

  function checkRemote(result) {
    assert.equal(result.source, "remote");
    assert.deepEqual(result.models.map(model => model.id), ["gpt-sdk-fixture"]);
  }

  try {
    await Promise.all([lead, peer].map(page => page.goto(legacyPage)));
    await Promise.all([lead, peer].map(page => page.waitForFunction(() => state.currentUser?.id)));
    const form = {engine: "codex", baseUrl: endpoint, apiKey: key};
    await check(peer, models, "POST", form, 403);
    const draftModel = await check(lead, models, "POST", form);
    checkRemote(draftModel);
    assert.equal(draftModel.connected, true);
    const unconfigured = await check(lead, models, "POST", {engine: "codex", baseUrl: endpoint});
    assert.ok(unconfigured.error);
    const savedUser = await check(lead, user + "/credentials", "PUT", {
      codexApiKey: key, codexBaseUrl: endpoint, codexModels: [{id: "gpt-sdk-fixture", name: "SDK Fixture Model"}],
    });
    assert.equal(savedUser.codexApiKeyConfigured, true);
    checkRemote(await check(lead, models, "POST", {engine: "codex"}));

    checkRemote(await check(lead, review, "POST", {protocol: "chat", baseUrl: endpoint, apiKey: key}));
    assert.ok((await check(lead, review, "POST", {protocol: "chat", baseUrl: endpoint})).error);
    const savedPrefs = await check(lead, prefs, "PUT", {workspaceDriver: "native", approvalReviewMode: "api",
      approvalReviewApi: {protocol: "chat", baseUrl: endpoint, model: "gpt-sdk-fixture", apiKey: key}});
    assert.equal(savedPrefs.approvalReviewApi.apiKeyConfigured, true);
    assert.ok(!Object.hasOwn(savedPrefs.approvalReviewApi, "apiKey"));
    assert.equal((await check(lead, prefs)).approvalReviewApi.model, "gpt-sdk-fixture");
    checkRemote(await check(lead, review, "POST", {protocol: "chat", apiKey: ""}));
    const crossOrigin = await check(lead, review, "POST", {protocol: "chat", baseUrl: otherEndpoint, apiKey: ""});
    assert.match(crossOrigin.error, /跨源/);
    const cleared = await check(lead, review, "POST", {protocol: "chat", apiKey: "", apiKeyClear: true});
    assert.match(cleared.error, /API Key/);

    const zcode = await cliRequest(lead, "GET", "zcode");
    assert.equal(zcode.status, 200);
    assert.equal(zcode.body.engine, "zcode");
    assert.equal((await cliRequest(lead, "POST", "zcode", true)).status, 400);

    let engine;
    for (const candidate of ["pi", "opencode", "kimi"]) {
      if ((await cliRequest(lead, "GET", candidate)).body.status === "missing") {
        engine = candidate;
        break;
      }
    }
    assert.ok(engine, "The install environment must have a missing supported fixture CLI");
    const started = await cliRequest(lead, "POST", engine, true);
    assert.equal(started.status, 202);
    assert.equal(started.applied, "respond-async");
    assert.equal(started.body.status, "installing");
    await lead.context().close();

    reopened = await pageAs(cookie);
    await reopened.goto(legacyPage);
    await reopened.waitForFunction(() => state.currentUser?.id);
    const resumed = await cliRequest(reopened, "GET", engine);
    assert.equal(resumed.body.status, "installing");
    assert.equal(resumed.body.startedAt, started.body.startedAt);
    const duplicate = await cliRequest(reopened, "POST", engine, true);
    assert.equal(duplicate.status, 202);
    assert.equal(duplicate.body.startedAt, started.body.startedAt);
    await writeFile(release, "continue\n", {mode: 0o600});
    const completed = await waitForProof(async () => {
      const current = await cliRequest(reopened, "GET", engine);
      if (current.body.status === "failed") throw new Error(current.body.error || "CLI install failed");
      return current;
    }, result => result.body.status === "installed", "CLI install did not finish after reopening");
    assert.equal(completed.body.startedAt, started.body.startedAt);
    const polling = await reopened.evaluate(path => capturedRequests.filter(item => item.path === path), install);
    assert.ok(polling.some(item => item.method === "GET" && item.cache === "no-store"));
    assert.ok(polling.some(item => item.method === "POST" && item.prefer === "respond-async"));
    const blocking = await cliRequest(reopened, "POST", engine);
    assert.equal(blocking.status, 200);
    assert.equal(blocking.body.installed, true);

    return {model: "gpt-sdk-fixture", crossAccountStatus: 403, savedReviewOriginEnforced: true,
      blankReviewKeyPreserved: true, clearKeyRespected: true, credentialResponsesRedacted: true,
      cli: {engine, unsupportedInstallStatus: 400, startStatus: 202, sameAttemptAfterReopen: true,
        noStore: true, installed: true, blockingCompatibility: true}};
  } finally {
    await Promise.all([lead, peer, reopened].filter(Boolean).map(page => page.context().close()));
  }
}

async function verifyPersonalGitCredentials() {
  const lead = await pageAs(owner);
  const peer = await pageAs(viewer);
  const { endpoint, token, privateKey } = gitCredentialFixture;
  const sshHost = "git-credential-fixture.invalid:2222";
  const sshName = "Local credential acceptance";

  async function check(page, path, method = "GET", input, status) {
    const result = await call(page, path, method, input);
    const detail = method + " " + path + " " + result.error;
    if (status) assert.equal(result.status, status, detail);
    else assert.equal(result.ok, true, detail);
    await verifyTransport(page, method, path.split("?")[0]);
    return result.body;
  }

  function responseOn(page, method, path) {
    return page.waitForResponse(response => response.request().method() === method &&
      new URL(response.url()).pathname === path);
  }

  async function saveDialog(page, dialog, path, secret) {
    const saved = responseOn(page, "PUT", path);
    await dialog.locator('form.git-ssh-key-form:not([data-http-repo-check]) button[type="submit"]').click();
    const response = await saved;
    assert.equal(response.status(), 200);
    assert.equal(response.headers()["cache-control"], "no-store");
    const text = await response.text();
    assert.ok(!text.includes(secret), "Credential text must never be returned");
    await verifyTransport(page, "PUT", path);
    return JSON.parse(text);
  }

  try {
    await Promise.all([lead, peer].map(page => page.goto(origin + explicit)));
    await Promise.all([lead, peer].map(page => page.waitForFunction(() => state.currentUser?.id)));
    const ownerId = await lead.evaluate(() => state.currentUser.id);
    const peerId = await peer.evaluate(() => state.currentUser.id);
    const base = "/api/users/" + ownerId;
    const ssh = base + "/git-ssh-keys";
    const http = base + "/git-http-credentials";
    const tokenPath = base + "/git-token/verify";
    assert.equal((await check(lead, tokenPath)).valid, false);
    assert.equal((await check(lead, tokenPath, "POST", {token: ""})).valid, false);

    await lead.evaluate(() => openGitSSHKeys());
    const sshDialog = lead.locator("#gitSSHKeyDialog");
    await sshDialog.locator("[data-ssh-key-add]").click();
    await sshDialog.locator('[name="host"]').fill(sshHost);
    await sshDialog.locator('[name="name"]').fill(sshName);
    await sshDialog.locator('[name="privateKey"]').fill(privateKey);
    const sshRows = await saveDialog(lead, sshDialog, ssh, "PRIVATE KEY");
    const key = sshRows.find(item => item.name === sshName);
    assert.ok(key);
    assert.equal(key.host, sshHost);
    assert.equal(Object.hasOwn(key, "privateKey"), false);
    assert.ok((await check(lead, ssh)).some(item => item.id === key.id));
    await check(lead, ssh, "PUT", {host: sshHost, name: sshName, privateKey}, 409);
    await check(peer, ssh, "GET", undefined, 403);
    await check(peer, ssh, "PUT", {id: key.id, host: sshHost, name: "Cross account"}, 403);
    await check(peer, ssh + "/" + key.id, "DELETE", undefined, 403);
    await sshDialog.locator('[data-ssh-key-edit="' + key.id + '"]').click();
    assert.equal(await sshDialog.locator('[name="privateKey"]').inputValue(), "");
    await sshDialog.locator('[name="name"]').fill(sshName + " renamed");
    const afterEdit = await saveDialog(lead, sshDialog, ssh, "PRIVATE KEY");
    assert.equal(afterEdit.find(item => item.id === key.id).name, sshName + " renamed");
    await sshDialog.locator('[data-ssh-key-delete="' + key.id + '"]').click();
    const removedKey = responseOn(lead, "DELETE", ssh + "/" + key.id);
    await sshDialog.locator('[data-ssh-key-remove="' + key.id + '"]').click();
    assert.ok(!(await (await removedKey).json()).some(item => item.id === key.id));
    await verifyTransport(lead, "DELETE", ssh + "/" + key.id);
    await sshDialog.locator("[data-ssh-key-close]").click();

    await lead.evaluate(() => openGitHTTPCredentials());
    const httpDialog = lead.locator("#gitHTTPCredentialDialog");
    await httpDialog.locator("[data-http-cred-add]").click();
    await httpDialog.locator('[name="instance"]').selectOption(endpoint);
    await httpDialog.locator('[name="token"]').fill(token);
    const httpRows = await saveDialog(lead, httpDialog, http, token);
    const credential = httpRows.find(item => item.host === endpoint);
    assert.ok(credential);
    const item = http + "/" + credential.id;
    const verify = item + "/verify";
    const repository = endpoint + "/team/app.git";
    assert.ok((await check(lead, http)).some(item => item.id === credential.id));
    await check(peer, http, "GET", undefined, 403);
    await check(peer, verify, "POST", {repoUrl: repository}, 403);
    await check(peer, item, "DELETE", undefined, 403);
    await check(peer, tokenPath, "POST", {token: ""}, 403);
    assert.ok(!(await check(peer, "/api/users/" + peerId + "/git-http-credentials")).some(item => item.id === credential.id));

    await httpDialog.locator('[data-http-cred-verify="' + credential.id + '"]').click();
    const probe = responseOn(lead, "POST", verify);
    const repoForm = httpDialog.locator("[data-http-repo-check]");
    await repoForm.locator('[name="repoUrl"]').fill(repository);
    await repoForm.locator('button[type="submit"]').click();
    assert.equal((await (await probe).json()).repositoryReadable, true);
    await verifyTransport(lead, "POST", verify);
    await httpDialog.locator('[data-http-cred-edit="' + credential.id + '"]').click();
    assert.equal(await httpDialog.locator('[name="token"]').inputValue(), "");
    await httpDialog.locator('[name="name"]').fill("Renamed local Git credential");
    const updated = await saveDialog(lead, httpDialog, http, token);
    assert.equal(updated.find(item => item.id === credential.id).name, "Renamed local Git credential");
    assert.equal((await check(lead, verify, "POST", {repoUrl: repository})).repositoryReadable, true);
    await httpDialog.locator('[data-http-cred-delete="' + credential.id + '"]').click();
    const removedToken = responseOn(lead, "DELETE", item);
    await httpDialog.locator('[data-http-cred-remove="' + credential.id + '"]').click();
    assert.ok(!(await (await removedToken).json()).some(item => item.id === credential.id));
    await verifyTransport(lead, "DELETE", item);
    await check(lead, verify, "POST", {repoUrl: repository}, 404);

    const github = "/api/auth/github";
    assert.equal(typeof (await check(lead, github)).enabled, "boolean");
    await check(lead, github + "/repositories?page=2", "GET", undefined, 400);
    await check(lead, github + "/poll", "POST", {flowId: "missing-fixture"}, 400);
    return {sshKeyId: key.id, httpCredentialId: credential.id, sshDuplicateStatus: 409, crossAccountStatus: 403,
      publicResponsesRedacted: true, metadataEditsPreservedCredential: true, authenticatedGitProbes: 2,
      repositoryReadsAfterDeletionStatus: 404, githubCatalogUnlinkedStatus: 400, staleGitHubGrantStatus: 400};
  } finally {
    await Promise.all([lead, peer].map(page => page.context().close()));
  }
}

async function verifyChatProjectSetup(page) {
  const { ownerId } = (await call(page, "/api/projects/" + project)).body;
  const credential = await call(page, "/api/users/" + ownerId + "/git-http-credentials", "PUT", {
    name: "Isolated test fixture", host: "github.com", platform: "github",
    username: "x-access-token", token: "unused-portal-test-fixture",
  });
  assert.equal(credential.ok, true, credential.error);
  const chat = await pageAs(owner);
  const failed = [];
  chat.on("response", response => {
    const { pathname } = new URL(response.url());
    if (pathname.startsWith("/api/") && response.status() >= 400) {
      failed.push([response.request().method(), pathname, response.status()]);
    }
  });
  try {
    await chat.goto(origin + "/chatbot/?quickAccess=1&projectId=" + encodeURIComponent(project));
    const wizard = chat.getByRole("dialog");
    await wizard.waitFor();
    await verifyTransport(chat, "GET", "/api/projects");
    await verifyTransport(chat, "GET", "/api/repositories");
    await verifyTransport(chat, "GET", "/api/users/" + ownerId + "/git-ssh-keys");
    await verifyTransport(chat, "GET", "/api/users/" + ownerId + "/git-http-credentials");
    const next = wizard.getByRole("button", { name: "下一步" });
    await next.click();
    await wizard.getByRole("heading", { name: "项目与仓库" }).waitFor();
    await wizard.getByRole("tab", { name: "新建项目" }).click();
    const created = "legacy-sdk-wizard";
    await wizard.getByPlaceholder("例如：智能网关").fill("SDK Wizard");
    await wizard.getByPlaceholder("gateway-service").fill(created);
    const input = wizard.getByPlaceholder(/https:\/\/github\.com\/owner\/repo/);
    if (!(await input.isVisible())) {
      await wizard.getByRole("switch", { name: "添加或绑定代码仓库" }).click();
    }
    await input.fill("git@example.invalid:fixture/wizard.git");
    await next.click();
    await wizard.getByRole("heading", { name: "默认角色与 LOOP" }).waitFor();
    await wizard.getByRole("button", { name: "完成接入" }).click();
    await wizard.getByText("快速接入已完成", { exact: true }).waitFor().catch(async error => {
      throw new Error(`Quick setup did not complete: ${JSON.stringify(failed)}\n${await wizard.innerText()}`, { cause: error });
    });
    await verifyTransport(chat, "POST", "/api/projects");
    await verifyTransport(chat, "POST", "/api/repositories");
    await verifyTransport(chat, "PUT", "/api/projects");
    await verifyTransport(chat, "PUT", "/api/sandboxes");
    await verifyTransport(chat, "PUT", "/api/agents");
    await verifyTransport(chat, "PUT", "/api/workflows");
    const configured = (await call(page, "/api/projects/" + created)).body;
    assert.ok(configured?.defaultRepositoryId);
    const saved = await call(page, "/api/repositories/" + configured.defaultRepositoryId);
    assert.equal(saved.body?.projectId, created, saved.error);
    assert.equal(saved.body.provider, "ssh");
    assert.equal(saved.body.cloneUrl, "git@example.invalid:fixture/wizard.git");
    await verifyTransport(chat, "POST", "/api/workflows/" + configured.workflowId + "/publish");
    const workflow = (await call(page, "/api/workflows/" + configured.workflowId)).body;
    assert.equal(workflow.status, "published");
    assert.equal(workflow.nodes.length, 7);
    const sandboxes = (await call(page, "/api/sandboxes?projectId=" + created)).body;
    assert.equal(sandboxes.find(item => item.id === workflow.sandboxProfileId)?.driver, "native");
    return { project: created, repository: configured.defaultRepositoryId, workflow: configured.workflowId,
      publishedNodes: workflow.nodes.length, sandboxDriver: "native" };
  } finally {
    await chat.context().close();
  }
}

async function verifyRunStream(page) {
  const sample = JSON.parse(initialFrame.split("\n").find(line => line.startsWith("data: ")).slice(6));
  const after = Math.max(...sample.telemetryDelta.map(row => row.sequence));
  const logsAfter = Math.max(...sample.logDelta.map(row => row.sequence));
  const isStream = url => url.pathname === streamPath;
  const requests = [];
  const relay = async route => {
    requests.push(new URL(route.request().url()));
    if (requests.length === 1) {
      // Replay the exact frame from the Go service twice, then close this connection.
      await route.fulfill({ status: 200, contentType: "text/event-stream", body: initialFrame + initialFrame });
    } else {
      await route.continue();
    }
  };
  await page.route(isStream, relay);
  const resumed = page.waitForResponse(response => {
    const url = new URL(response.url());
    return requests.length >= 2 && isStream(url) && Number(url.searchParams.get("logsAfter")) === logsAfter;
  });
  await page.evaluate(run => {
    state.activeRun = { ...state.activeRun, telemetrySequence: 0, telemetry: [] };
    state.runLogs = { runId: run, nodeId: "", items: [], maxSeq: 0 };
    state.runTelemetry = { runId: run, nodeId: "", items: [], maxSeq: 0 };
    startLiveRun(run);
  }, run);
  assert.equal((await resumed).status(), 200);
  assert.deepEqual(["after", "logsAfter"].map(name => requests[0].searchParams.get(name)), ["0", "0"]);
  assert.deepEqual(["after", "logsAfter"].map(name => Number(requests[1].searchParams.get(name))), [after, logsAfter]);
  const displayed = await page.evaluate(() => ({
    telemetry: state.activeRun.telemetry.map(row => row.sequence),
    logs: state.runLogs.items.map(row => row.sequence),
  }));
  assert.deepEqual(displayed.telemetry, sample.telemetryDelta.map(row => row.sequence));
  assert.deepEqual(displayed.logs, sample.logDelta.map(row => row.sequence));
  await verifyTransport(page, "GET", streamPath);
  await page.evaluate(() => switchView("projects"));
  await page.waitForFunction(streamPath => !state.runStream && capturedRequests
    .filter(request => request.path === streamPath).at(-1)?.aborted, streamPath);
  await page.unroute(isStream, relay);
  return { after, logsAfter, duplicateFramesFiltered: true, navigationCancelledStream: true };
}

async function verifyMissingStreamBinding() {
  const page = await pageAs(owner);
  try {
    await page.context().addInitScript(() => {
      globalThis.rawEventStreams = [];
      window.EventSource = class extends window.EventSource {
        constructor(url, options) {
          rawEventStreams.push(new URL(url, location.href).pathname);
          super(url, options);
        }
      };
    });
    await page.route(url => url.pathname === "/" && url.searchParams.has("mantisLegacy"), async route => {
      const response = await route.fetch();
      const html = await response.text();
      const withoutStream = html.replace(/\sdata-stream="[^"]*"/, "");
      assert.notEqual(withoutStream, html, "The fixture must remove an existing SDK stream asset");
      await route.fulfill({ response, body: withoutStream });
    });
    await page.goto(origin + explicit);
    await page.waitForFunction(run => state.activeRun?.id === run && !!state.poll && !state.runStream, run);
    await page.waitForFunction(path => capturedRequests.filter(request => request.path === path).length >= 2, runPath);
    await verifyTransport(page, "GET", runPath);
    await assert.rejects(page.evaluate(async run => {
      const reader = window.mantisEntryEvents("evaluation", run, { signal: new AbortController().signal });
      await reader.next();
    }, evaluation.run), /缺少 SDK 事件流/);
    assert.deepEqual(await page.evaluate(() => rawEventStreams), []);
    return { runPollingViaRust: true, evaluationMissingBindingReported: true, rawStreamRequests: 0 };
  } finally {
    await page.context().close();
  }
}

async function verifyGongfengNavigation() {
  const page = await pageAs(owner);
  try {
    await page.goto(origin + "/?mantisLegacy=1&projectId=" + project + "#/settings");
    await page.locator("#credentialPanel").waitFor();
    const capability = await call(page, "/api/auth/gongfeng");
    assert.equal(capability.ok, true, capability.error);
    assert.equal(capability.body.enabled, true, "The isolated OAuth application must be enabled");
    const sdkHref = await page.evaluate(() => window.mantisEntryGongfengHref());
    assert.equal(sdkHref, origin + "/api/auth/gongfeng/start");
    await page.waitForFunction(href => state.gongfengOAuthHref === href, sdkHref);
    await page.evaluate(() => openCredentialWizard("gitToken"));
    const link = page.locator('[data-gongfeng-oauth]:not([hidden]) a[href]');
    await link.waitFor({ state: "attached" }).catch(async error => {
      const details = await page.evaluate(() => ({ wizardStep: credentialWizard?.step,
        wizardKind: credentialWizard?.kind, githubConfigured: credentialUser().gitHubCredentialConfigured,
        gongfengLinks: document.querySelectorAll("[data-gongfeng-oauth]").length }));
      throw new Error("Missing Gongfeng shortcut " + JSON.stringify(details), { cause: error });
    });
    const href = await link.getAttribute("href");
    assert.equal(href, sdkHref);
    await verifyTransport(page, "GET", "/api/auth/gongfeng");
    const response = await page.request.get(href, { maxRedirects: 0 });
    assert.equal(response.status(), 302);
    const destination = new URL(response.headers().location);
    assert.equal(destination.origin, "https://gongfeng.example.test");
    assert.equal(destination.pathname, "/oauth/authorize");
    const state = destination.searchParams.get("state");
    assert.match(state, /^[A-Za-z0-9_-]+\.[0-9a-f]{64}$/);
    const callback = await page.request.get(origin + "/api/auth/gongfeng/callback", { params: { state } });
    assert.equal(callback.status(), 400);
    assert.match(await callback.text(), /授权没有返回码/);
    return { capabilityViaRust: true, status: response.status(), signedState: true };
  } finally {
    await page.context().close();
  }
}

async function verifyCancelledAssetUpload(page, path, relative, persisted) {
  const url = origin + path;
  const release = Promise.withResolvers();
  const pause = async route => {
    await release.promise;
    await route.abort().catch(() => undefined);
  };
  await page.route(url, pause, { times: 1 });
  try {
    const posted = page.waitForRequest(request => request.url() === url && request.method() === "POST");
    const result = page.evaluate(async ({ path, relative }) => {
      const abort = new AbortController();
      window.abortLegacyUpload = () => abort.abort();
      const form = new FormData();
      form.append("paths", relative);
      form.append("files", new File(["replacement"], relative.split("/").at(-1)));
      try {
        await skillFileResponse(path, { method: "POST", body: form, signal: abort.signal });
        return "completed";
      } catch (error) {
        return error.name;
      } finally {
        delete window.abortLegacyUpload;
      }
    }, { path, relative });
    await posted;
    await page.evaluate(() => window.abortLegacyUpload());
    assert.equal(await result, "AbortError");
  } finally {
    release.resolve();
    await page.unroute(url, pause);
  }
  const preserved = await page.evaluate(async path => {
    const response = await skillFileResponse(path);
    return [...new Uint8Array(await response.arrayBuffer())];
  }, path + "/" + relative.split("/").map(encodeURIComponent).join("/"));
  assert.deepEqual(preserved, persisted);
}

async function verifyRunnerAndCatalog(page, reader) {
  const runnerPath = "/api/runners/" + runner;
  const personal = await call(page, "/api/runners?mine=1");
  assert.ok(personal.body.some(item => item.id === runner));
  await verifyTransport(page, "GET", "/api/runners");
  assert.ok(await page.evaluate(() => capturedRequests.some(item => item.path === "/api/runners" && item.search === "?mine=1")));
  const shared = await call(page, runnerPath + "/shared-projects", "PUT", { projectIds: [project] });
  assert.equal(shared.ok, true, shared.error);
  const configured = await call(page, runnerPath + "/run-limit", "PUT", { runLimit: 0 });
  assert.equal(configured.body.runLimit, 0);
  const runnerPreference = "/api/runners/default?" + new URLSearchParams({ projectId: project });
  const automatic = await call(page, runnerPreference, "PUT", { mode: "auto" });
  assert.equal(automatic.ok, true, automatic.error);
  assert.equal(automatic.body.projectRunnerMode, "auto");
  const selected = await call(page, runnerPreference);
  assert.equal(selected.body.projectRunnerMode, "auto");
  const probe = await call(page, runnerPath + "/models/probe", "POST", { provider: "fixture-disabled" });
  assert.equal(probe.status, 409, probe.error);
  const denied = await call(reader, runnerPath + "/run-limit", "PUT", { runLimit: 7 });
  assert.equal(denied.status, 403, denied.error);
  const runtimeTest = await call(reader, "/api/runners/runtimes/test", "POST", { runnerId: runner, provider: "codex" });
  assert.equal(runtimeTest.status, 403, runtimeTest.error);
  await verifyTransport(page, "PUT", runnerPath + "/shared-projects");
  await verifyTransport(page, "PUT", runnerPath + "/run-limit");
  await verifyTransport(page, "PUT", "/api/runners/default");
  await verifyTransport(page, "GET", "/api/runners/default");
  await verifyTransport(page, "POST", runnerPath + "/models/probe");
  await verifyTransport(reader, "PUT", runnerPath + "/run-limit");
  await verifyTransport(reader, "POST", "/api/runners/runtimes/test");

  const artifacts = [];
  for (const resource of ["skills", "mcp-servers"]) {
    const id = "legacy-sdk-" + resource;
    const asset = { id, name: id, projectId: project };
    const path = "/api/" + resource;
    const saved = await call(page, path, "PUT", resource === "skills" ? { ...asset, content: "# Legacy skill" }
      : { ...asset, scope: "project", transport: "stdio", command: "true" });
    assert.equal(saved.ok, true, saved.error);
    const catalog = await call(page, path + "?" + new URLSearchParams({ projectId: project }));
    assert.ok(catalog.body.some(item => item.id === id));
    const files = path + "/" + id + "/files";
    const relative = "reference/验收 #100%.bin";
    const filePath = files + "/" + relative.split("/").map(encodeURIComponent).join("/");
    const proof = await page.evaluate(async ({ relative, files, filePath, resource }) => {
      const request = resource === "skills" ? skillFileResponse : (path, options) => window.MantisLegacyExecution.response(path, options);
      const blob = new File([new Uint8Array([0, 19, 23, 42, 255])], relative.split("/").at(-1));
      const form = new FormData();
      form.append("paths", relative);
      form.append("files", blob);
      form.append("paths", "empty.bin");
      form.append("files", new File([], "empty.bin"));
      const uploaded = await request(files, { method: "POST", body: form });
      const manifest = await uploaded.json();
      const downloaded = await request(filePath);
      const bytes = [...new Uint8Array(await downloaded.arrayBuffer())];
      const href = await window.MantisLegacyExecution.downloadHref(filePath);
      return { uploadStatus: uploaded.status, sha256: manifest.fileRefs?.find(file => file.path === relative)?.sha256,
        emptyFile: manifest.fileRefs?.find(file => file.path === "empty.bin")?.size,
        error: manifest.error, downloadStatus: downloaded.status, href, bytes };
    }, { relative, files, filePath, resource });
    assert.equal(proof.uploadStatus, 200, proof.error);
    assert.equal(proof.downloadStatus, 200, resource);
    assert.equal(proof.emptyFile, 0);
    assert.equal(proof.href, origin + filePath);
    assert.deepEqual(proof.bytes, [0, 19, 23, 42, 255]);
    assert.equal(proof.sha256, createHash("sha256").update(Buffer.from(proof.bytes)).digest("hex"));
    const cancelled = resource === "skills";
    if (cancelled) await verifyCancelledAssetUpload(page, files, relative, proof.bytes);
    const deniedDelete = await call(reader, filePath, "DELETE");
    assert.equal(deniedDelete.status, 403, deniedDelete.error);
    const removed = await call(page, filePath, "DELETE");
    assert.equal(removed.ok, true, removed.error);
    await verifyTransport(page, "PUT", path);
    await verifyTransport(page, "GET", path);
    await verifyTransport(page, "POST", files);
    await verifyTransport(page, "GET", filePath);
    await verifyTransport(page, "DELETE", filePath);
    await verifyTransport(reader, "DELETE", filePath);
    artifacts.push({ resource, relative, sha256: proof.sha256, viewerStatus: deniedDelete.status, ...(cancelled ? { replacementCancelled: true } : {}) });
  }
  return { runner, mine: true, runLimit: 0, defaultMode: "auto", viewerStatus: denied.status,
    modelProbeStatus: probe.status, artifacts };
}

async function verifyCatalogEditorAndRunnerRoutes() {
  const page = await pageAs(owner);
  const id = "sdk-legacy-rule-editor";
  const endpoint = "/api/rules";
  const request = (path, method, scoped = false) => page.waitForResponse(response => {
    const url = new URL(response.url());
    return url.pathname === path && response.request().method() === method &&
      (!scoped || url.searchParams.get("projectId") === project);
  });
  try {
    await page.goto(origin + explicit);
    await page.waitForFunction(project => state.currentUser?.id && state.projectFilter === project, project);
    const runnerList = request("/api/runners", "GET", true);
    const runnerSettings = request("/api/runners/default", "GET", true);
    await page.evaluate(() => switchView("runners"));
    for (const response of await Promise.all([runnerList, runnerSettings])) {
      assert.equal(response.status(), 200);
      assert.equal(new URL(response.url()).searchParams.get("projectId"), project);
    }
    await verifyTransport(page, "GET", "/api/runners");
    await verifyTransport(page, "GET", "/api/runners/default");
    await page.evaluate(() => { switchView("rules"); openAssetDetail("__new__"); });
    const form = page.locator("#assetForm");
    await form.locator('[name="id"]').fill(id);
    await form.locator('[name="name"]').fill("Rule editor SDK fixture");
    await form.locator('[name="content"]').fill("Retain the documented interface.");
    const saved = request(endpoint, "PUT");
    await page.locator("[data-asset-save]").click();
    assert.equal((await saved).status(), 200);
    await page.waitForFunction(id => state.selectedAsset === id, id);
    for (const enabled of [true, false]) {
      const shared = request(endpoint, "PUT");
      await page.locator("[data-asset-share]").click();
      const response = await shared;
      assert.equal(response.status(), 200);
      assert.equal(response.request().postDataJSON().shared, enabled);
      await page.waitForFunction(({id, shared}) => Boolean(state.data.rules.find(rule => rule.id === id)?.shared) === shared,
        {id, shared: enabled});
    }
    await page.locator("#assetMoreBtn").click();
    await page.locator("[data-asset-delete]").click();
    const removed = request(endpoint, "DELETE");
    await page.getByRole("button", {name: "确认删除", exact: true}).click();
    const deleted = await removed;
    assert.equal(deleted.status(), 204);
    assert.equal(new URL(deleted.url()).searchParams.get("id"), id);
    await verifyTransport(page, "PUT", endpoint);
    await verifyTransport(page, "DELETE", endpoint);
    const rows = await call(page, endpoint);
    assert.ok(rows.ok && !rows.body.some(row => row.id === id));
    return { scopedRunnerList: project, ruleEditor: { id, saved: true, sharedAndUnshared: true, deleted: true } };
  } finally {
    await page.context().close();
  }
}

async function submitLegacyCredentials(page, pathname, attempts) {
  const url = origin + pathname;
  const release = Promise.withResolvers();
  await page.route(url, async route => {
    await release.promise;
    await route.continue();
  }, { times: 1 });
  const accepted = page.waitForResponse(response => response.url() === url && response.request().method() === "POST");
  try {
    await page.locator("#loginSubmit").click();
    await page.waitForFunction(({ pathname, attempts }) => capturedRequests.filter(request =>
      request.path === pathname && request.method === "POST").length === attempts, { pathname, attempts });
    assert.equal(await verifyTransport(page, "POST", pathname), attempts);
  } finally {
    release.resolve();
  }
  const response = await accepted;
  assert.ok(response.ok(), `Legacy login page rejected valid credentials with HTTP ${response.status()}`);
  await page.waitForURL(url => url.pathname === "/" || url.pathname === "/execution/");
  const cookie = (await page.context().cookies()).find(item => item.name === "agentflow_user");
  assert.ok(cookie?.httpOnly && cookie.path === "/");
}

async function verifyLegacySignIn(page) {
  await page.locator("#loginForm").waitFor();
  await verifyTransport(page, "GET", "/api/auth/setup");
  assert.match(await page.locator('meta[name="mantis-legacy-sdk"]').getAttribute("content"), /\/execution-sdk\/[a-f0-9]+\//);
  await page.evaluate(async () => {
    const path = "/api/auth/setup?unsupported_fixture=1";
    try {
      await window.mantisEntryResponse(path);
      throw new Error("The bundled SDK accepted an operation with unsupported parameters");
    } catch (error) {
      if (!error.message.includes("不支持此请求")) throw error;
    }
    if (capturedRequests.some(request => request.path === "/api/auth/setup" &&
        request.search.includes("unsupported_fixture"))) {
      throw new Error("The login bridge sent a raw request after the SDK declined it");
    }
  });
  await page.locator('input[name="login"]').fill("portal-execution-user");
  await page.locator('input[name="password"]').fill("incorrect-password");
  const auth = origin + "/api/auth/password";
  const rejected = page.waitForResponse(response => response.url() === auth && response.status() === 401);
  await page.locator("#loginSubmit").click();
  await rejected;
  await page.locator("#loginError").filter({ hasText: "用户名或密码错误" }).waitFor();
  await verifyTransport(page, "POST", "/api/auth/password");
  await page.locator('input[name="password"]').fill(password);
  await submitLegacyCredentials(page, "/api/auth/password", 2);

  const visitor = await pageAs();
  await visitor.goto(origin + "/login.html#register");
  await visitor.locator('input[name="confirm"]').waitFor();
  await verifyTransport(visitor, "GET", "/api/auth/setup");
  await visitor.locator('input[name="login"]').fill("legacy-sdk-registration");
  await visitor.locator('input[name="password"]').fill(password);
  await visitor.locator('input[name="confirm"]').fill(password);
  await submitLegacyCredentials(visitor, "/api/auth/register", 1);
  const current = await visitor.request.get(origin + "/api/auth/current");
  assert.equal((await current.json()).user.loginName, "legacy-sdk-registration");
  await visitor.context().close();
  const callback = await pageAs();
  const code = "fixture-invalid + callback";
  const release = Promise.withResolvers();
  try {
    await callback.route(origin + "/api/auth/exchange", async route => {
      await release.promise;
      await route.continue();
    }, {times: 1});
    const response = callback.waitForResponse(reply => new URL(reply.url()).pathname === "/api/auth/exchange");
    const address = new URL(origin + explicit);
    address.searchParams.set("code", code);
    await callback.goto(address.href, {waitUntil: "domcontentloaded"});
    await verifyTransport(callback, "POST", "/api/auth/exchange");
    release.resolve();
    const exchanged = await response;
    assert.equal(exchanged.request().method(), "POST");
    assert.equal(new URL(exchanged.url()).search, "");
    assert.equal(exchanged.request().postDataJSON().code, code);
    assert.equal((await exchanged.json()).user.isGuest, true);
    await callback.waitForURL(url => !url.searchParams.has("code"));
  } finally {
    release.resolve();
    await callback.context().close();
  }
  return { signupCheck: true, refusedRawFallback: true, incorrectPassword: 401, authenticatedHttpOnly: true, registration: true,
    callbackPost: true, callbackCodeRemoved: true, unconfiguredProviderReturnedGuest: true };
}

async function verifyLegacyAvatars(page) {
  const missing = "/api/auth/photo/48/avatar-missing.png";
  await page.route(origin + missing, route => route.fulfill({
    status: 404, contentType: "application/json", body: "{}",
  }));
  const missingResponse = page.waitForResponse(response => response.url() === origin + missing);
  await page.evaluate(() => {
    const host = document.createElement("div");
    host.id = "avatar-sdk-fixture";
    host.innerHTML = userAvatarHTML({ loginName: "portal-execution-user", chineseName: "验收" }, 150)
      + userAvatarHTML({ loginName: "avatar-missing", chineseName: "缺失" }, 48);
    document.body.prepend(host);
  });
  const avatar = page.locator('#avatar-sdk-fixture img[src$="/api/auth/photo/150/portal-execution-user.png"]');
  assert.ok(await avatar.evaluate(async image => { await image.decode(); return image.naturalWidth > 0; }));
  assert.equal((await missingResponse).status(), 404);
  await page.locator("#avatar-sdk-fixture img").nth(1).waitFor({ state: "detached" });
  assert.equal(await page.locator("#avatar-sdk-fixture .user-avatar-text").last().textContent(), "缺");
  await page.locator("#avatar-sdk-fixture").evaluate(node => node.remove());
  return { decoded: true, size: 150, missingStatus: 404, initials: true, missingProvider: "isolated response fixture" };
}

try {
  const page = await pageAs(owner);
  const wasm = page.waitForResponse(response => /\/execution-sdk\/[a-f0-9]+\/mantis_execution_bg\.wasm$/.test(new URL(response.url()).pathname));
  await page.goto(origin + explicit);
  assert.equal((await wasm).status(), 200);
  assert.ok((await wasm).headers()["content-type"].startsWith("application/wasm"));
  await page.locator("#runsView.active").waitFor();
  const avatar = await verifyLegacyAvatars(page);
  for (const path of ["/api/auth/current", "/api/bootstrap", runPath]) await verifyTransport(page, "GET", path);
  await verifyNoLegacySDKFallback(page, "/api/bootstrap");
  await page.waitForFunction(run => state.activeRun?.id === run && !!state.runStream, run);
  const stream = await verifyRunStream(page);
  const missingStreamBinding = await verifyMissingStreamBinding();
  const gongfengNavigation = await verifyGongfengNavigation();
  assert.match(await page.locator('meta[name="mantis-legacy-sdk"]').getAttribute("content"), /\/execution-sdk\/[a-f0-9]+\//);
  assert.ok(!(await page.evaluate(() => document.cookie)).includes("agentflow_user"));

  const visibleProject = await call(page, "/api/projects/" + project);
  assert.equal(visibleProject.body.id, project);
  const projects = await call(page, "/api/projects?scope=all");
  assert.ok(projects.body.some(item => item.id === project));
  const issueInput = { title: "Legacy SDK requirement", projectId: project, priority: "high" };
  const requirement = await call(page, "/api/issues", "POST", issueInput);
  assert.ok(requirement.ok);
  const issuePath = "/api/issues/" + requirement.body.id;
  const editedIssue = await call(page, "/api/issues", "PUT", { ...requirement.body, description: "Kept by the Rust binding." });
  assert.equal(editedIssue.body.description, "Kept by the Rust binding.");
  const issues = await call(page, "/api/issues?" + new URLSearchParams({ projectId: project, q: issueInput.title, limit: "1" }));
  assert.equal(issues.body.items[0].id, requirement.body.id);
  const refsPath = "/api/assistant/references";
  const references = await call(page, refsPath + "?" + new URLSearchParams({ scope: "all", type: "issue", q: issueInput.title, offset: "0" }));
  assert.equal(references.body.items[0].id, requirement.body.id);
  assert.equal(references.body.nextOffset, 0);
  const foreignReference = await call(page, refsPath + "?" + new URLSearchParams({ projectId: project, runId: evaluation.run }));
  assert.equal(foreignReference.status, 403);
  await verifyTransport(page, "GET", refsPath);
  assert.equal((await call(page, issuePath + "/close", "POST")).body.status, "closed");
  assert.equal((await call(page, issuePath + "/reopen", "POST")).ok, true);
  assert.equal((await call(page, issuePath, "DELETE")).ok, true);
  await verifyTransport(page, "POST", "/api/issues");
  await verifyTransport(page, "PUT", "/api/issues");
  await verifyTransport(page, "GET", "/api/issues");
  await verifyTransport(page, "DELETE", issuePath);
  const filteredRuns = await call(page, "/api/runs?" + new URLSearchParams({ projectId: project, responsible: "me" }));
  assert.ok(filteredRuns.body.every(item => item.executionContext.projectId === project));
  const logs = await call(page, runPath + "/logs?limit=7&after=0&nodeId=gate");
  const telemetry = await call(page, runPath + "/telemetry?limit=6&adapter=live&nodeId=gate&expanded=true");
  assert.equal(logs.ok && telemetry.ok, true);
  await verifyTransport(page, "GET", runPath + "/logs");
  await verifyTransport(page, "GET", runPath + "/telemetry");
  assert.ok(await page.evaluate(path => capturedRequests.some(item => item.path === path &&
    new URLSearchParams(item.search).get("expanded") === "true"), runPath + "/telemetry"));
  const workspacePath = runPath + "/workspace";
  const fileName = "context +100%.txt";
  const workspace = await call(page, workspacePath);
  assert.equal(workspace.body?.available, true, workspace.error);
  assert.ok(workspace.body.changes.some(item => item.path === fileName));
  const patch = await call(page, workspacePath + "/diff");
  assert.match(patch.body.diff, /\+workspace change/);
  const file = await call(page, workspacePath + "/diff?" + new URLSearchParams({ path: fileName }));
  assert.equal(file.body.original, "baseline\n");
  assert.equal(file.body.modified, "baseline\nworkspace change\n");
  await verifyTransport(page, "GET", workspacePath);
  await verifyTransport(page, "GET", workspacePath + "/diff");
  const models = await page.evaluate(() => window.AgentFlowAssistantModels.load({ refresh: true }));
  assert.ok(Array.isArray(models.models));
  await verifyTransport(page, "GET", "/api/assistant/models");
  assert.ok(await page.evaluate(() => capturedRequests.some(item =>
    item.path === "/api/assistant/models" && new URLSearchParams(item.search).get("refresh") === "1")));

  const workflowId = "legacy-sdk-test";
  const nodes = [{ id: "gate", name: "Legacy SDK gate", type: "approval", taskPrompt: "Keep the original node metadata." }];
  const save = await call(page, "/api/workflows", "PUT", {
    id: workflowId, projectId: project, name: "Legacy SDK workflow", sandboxProfileId: project + "-native", nodes, edges: [],
  });
  assert.equal(save.body.nodes[0].taskPrompt, nodes[0].taskPrompt);
  assert.equal((await call(page, "/api/workflows/" + workflowId + "/publish", "POST", {})).ok, true);
  assert.equal((await call(page, "/api/workflows/" + workflowId + "/revisions")).ok, true);
  assert.equal((await call(page, "/api/workflows/" + workflowId, "DELETE")).ok, true);
  await verifyTransport(page, "PUT", "/api/workflows");
  await verifyTransport(page, "POST", "/api/workflows/" + workflowId + "/publish");
  await verifyTransport(page, "DELETE", "/api/workflows/" + workflowId);

  const reader = await pageAs(viewer);
  await reader.goto(origin + explicit);
  await reader.locator("#runsView.active").waitFor();
  const runLifecycle = await verifyRunControlAndRetry();
  const administration = await verifyRunnerAndCatalog(page, reader);
  const compatibilityRoutes = await verifyCatalogEditorAndRunnerRoutes();
  const mcpMarket = await verifyMcpMarketAndUploadRecovery();
  const legacyKnowledge = await verifyLegacyKnowledge(page, reader);
  const utilities = await verifyWorkbenchUtilities(page, reader);
  const catalogReader = await pageAs(viewer);
  await catalogReader.goto(origin + explicit);
  await catalogReader.locator("#runsView.active").waitFor();
  const projectCatalog = await verifyProjectCatalog(page, catalogReader);
  await catalogReader.context().close();
  const trackers = await verifyTrackerIntegration();
  const modelConfiguration = await verifyModelConfiguration();
  const personalGitCredentials = await verifyPersonalGitCredentials();
  const chatProjectSetup = await verifyChatProjectSetup(page);
  const observabilityAndWorkflows = await verifyObservabilityAndWorkflows(page, reader);
  await reader.goto(origin + explicit);
  await reader.locator("#runsView.active").waitFor();
  const roleTaskCatalog = await verifyRoleAndTaskCatalog();
  const denied = reader.waitForResponse(response => new URL(response.url()).pathname === approvalPath);
  assert.equal((await call(reader, approvalPath, "POST", { nodeId: "gate" })).ok, false);
  assert.equal((await denied).status(), 403);
  await verifyTransport(reader, "POST", approvalPath);
  await verifyTransport(reader, "GET", streamPath);
  const revoked = reader.waitForResponse(response => new URL(response.url()).pathname === streamPath && response.status() === 403);
  const roster = await call(page, "/api/projects/" + project);
  const membershipUpdate = await call(page, "/api/projects", "PUT", {
    id: project, name: roster.body.name, members: [], membersVersion: roster.body.membersVersion,
  });
  assert.equal(membershipUpdate.ok, true);
  assert.equal((await revoked).status(), 403);
  await reader.waitForFunction(() => !state.runStream && !state.poll);

  await writeFile(rollout, "legacy\n", { mode: 0o600 });
  await page.goto(origin + legacy);
  await page.locator("#runsView.active").waitFor();
  const approve = page.locator('#runDetail [data-approve="gate"]:visible').first();
  await approve.waitFor();
  const blockApproval = route => route.abort();
  await page.route(origin + approvalPath, blockApproval);
  assert.equal((await call(page, approvalPath, "POST", { nodeId: "gate" })).ok, false);
  assert.equal(await verifyTransport(page, "POST", approvalPath), 1);
  await page.unroute(origin + approvalPath, blockApproval);
  const accepted = page.waitForResponse(response => new URL(response.url()).pathname === approvalPath);
  await approve.click();
  assert.equal((await accepted).status(), 200);
  assert.equal(await verifyTransport(page, "POST", approvalPath), 2);
  await verifyTransport(page, "GET", "/api/auth/current");
  const approved = await call(page, runPath);
  const decision = approved.body.artifacts.find(item => item.path === "decision.md");
  assert.ok(decision);
  const binaryReads = await page.evaluate(async ({ runPath, artifactId }) => {
    const artifact = runPath + "/artifacts/" + artifactId;
    const response = await window.MantisLegacyExecution.response(artifact);
    const logs = await window.MantisLegacyExecution.response(runPath + "/logs.txt");
    return { href: await window.MantisLegacyExecution.downloadHref(artifact), artifactStatus: response.status,
      bytes: [...new Uint8Array(await response.arrayBuffer())], logsStatus: logs.status };
  }, { runPath, artifactId: decision.id });
  const artifactPath = runPath + "/artifacts/" + decision.id;
  assert.equal(binaryReads.href, origin + artifactPath);
  assert.equal(binaryReads.artifactStatus, 200);
  assert.equal(binaryReads.logsStatus, 200);
  assert.equal(createHash("sha256").update(Buffer.from(binaryReads.bytes)).digest("hex"), decision.sha256);
  await verifyTransport(page, "GET", artifactPath);
  await verifyTransport(page, "GET", runPath + "/logs.txt");
  await page.evaluate(({ run, id }) => previewArtifact(run, id), { run: approved.body, id: decision.id });
  assert.equal(await page.locator("#artifactPreviewHeading a").getAttribute("href"), origin + artifactPath);
  const download = page.waitForEvent("download");
  await page.locator("#artifactPreview [data-download-artifact]").click();
  const saved = await download;
  assert.equal(saved.suggestedFilename(), "decision.md");
  assert.equal(createHash("sha256").update(await readFile(await saved.path())).digest("hex"), decision.sha256);
  await page.evaluate(() => document.querySelector("#artifactModal").close());
  const structured = approved.body.artifacts.find(item => item.path === "evolution-evidence.json");
  assert.ok(structured, "The execution fixture must keep a structured artifact for evolution evidence");
  const evolution = await verifyEvolution(structured);
  const markets = await verifyMarkets();
  const notifications = await verifyNotifications();
  const personalKnowledge = await verifyPersonalKnowledge();
  const conversationControls = await verifyRequirementAndConversationControls();
  const clarification = await verifyClarification();

  const evalPath = "/api/runs/" + evaluation.run + "/eval";
  await page.goto(origin + "/?mantisLegacy=1&projectId=" + evaluation.project + "#/runs/" + evaluation.run);
  await page.locator('#runDetail [data-run-tab="eval"]').click();
  await page.getByText("正在重新连接评测…", { exact: true }).waitFor();
  await writeFile(evaluation.finish, "done\n", { mode: 0o600 });
  await page.waitForFunction(expected => state.runEval?.id === expected.id &&
    state.runEval.status === "succeeded" && state.runEval.result?.summary === expected.summary, evaluation);
  await verifyTransport(page, "GET", evalPath);
  assert.ok((await verifyTransport(page, "GET", evalPath + "/stream")) >= 2);

  const signOut = await call(page, "/api/auth/logout", "POST");
  assert.equal(signOut.ok, true);
  await verifyTransport(page, "POST", "/api/auth/logout");
  const loggedOut = page.waitForResponse(response => new URL(response.url()).pathname === runPath);
  assert.equal((await call(page, runPath)).ok, false);
  assert.equal((await loggedOut).status(), 401);

  const stale = await pageAs(expired);
  await stale.goto(origin + explicit);
  await stale.waitForURL(url => url.pathname === "/login.html");
  const legacySignIn = await verifyLegacySignIn(stale);
  console.log(JSON.stringify({ project, run, engine: "Chromium", database: "SQLite", transport: "Rust WASM",
    routeAudit: routeAudit.receipt(),
    manualApproval: true, artifactSha256: decision.sha256, noRetryOnNetworkError: true, viewerStatus: 403, logoutStatus: 401,
    expiredRedirect: "/login.html", legacyBookmark: true, flagRollback: true,
    stream: { ...stream, revokedStatus: 403 }, missingStreamBinding, gongfengNavigation,
    evaluation: { run: evaluation.run, resumedPersistedResult: true },
    requirementLifecycle: true, rejectedUnboundBootstrapQuery: true, legacySignIn, avatar, runLifecycle, administration, compatibilityRoutes, mcpMarket, legacyKnowledge, observabilityAndWorkflows, utilities, projectCatalog, modelConfiguration, personalGitCredentials, chatProjectSetup, trackers, roleTaskCatalog, evolution, markets, notifications, personalKnowledge, conversationControls, clarification, context: { references: requirement.body.id,
      referencePagination: true, mismatchedRunStatus: 403, expandedTelemetry: true, file: fileName } }));
} finally {
  await browser.close();
}
