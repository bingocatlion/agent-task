// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { chromium } from "playwright";
import { verifyHubBoard, verifyManualDispatchRecovery, verifyProjectCreationRecovery, verifyReviewerQueue, verifyRunnerControlRecovery, verifySingleReviewRecovery } from "./hub-board-ui.mjs";
import { verifyMCPConnection } from "./hub-mcp-connection.mjs";
import { startRunnerCutoverPlatform } from "./mongo-runner-cutover.mjs";

const [binary, web, mode] = process.argv.slice(2);
const rulesOnly = mode === "--rules-only";
const postgresDSN = process.env.MANTIS_RULE_UI_POSTGRES_DSN;
if (postgresDSN) {
  const database = new URL(postgresDSN);
  assert.equal(database.hostname, "127.0.0.1");
  assert.equal(database.pathname, "/mantis_test_rules_ui");
  assert.equal(database.searchParams.get("sslmode"), "verify-full");
}
assert.ok(binary && web, "Usage: node e2e/mantis/hub-realtime-ui.mjs HUB_BINARY WEB_DIST");
const token = randomBytes(32).toString("hex");
const directory = await mkdtemp(join(tmpdir(), "mantis-live-"));
const processes = [];
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("MANTIS_")));
const execute = promisify(execFile);

async function startHub(withWeb, runnerPlatform) {
  const storage = postgresDSN ? ["-driver", "postgres"] : ["-db", join(directory, "hub.sqlite")];
  const args = ["serve", ...storage, "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin"];
  if (withWeb) args.push("-web-dir", resolve(web));
  const child = spawn(resolve(binary), args, { env: {
    ...env, MANTIS_OWNER_TOKEN: token,
    ...(postgresDSN && { MANTIS_POSTGRES_DSN: postgresDSN, MANTIS_TENANT_ID: "rule-ui" }),
    ...(runnerPlatform && { MANTIS_LOOPFORGE_URL: runnerPlatform.url, MANTIS_LOOPFORGE_TOKEN: token }),
  }, stdio: ["pipe", "pipe", "inherit"] });
  child.stdin.on("error", () => {});
  const exit = new Promise((finish) => {
    child.once("error", (error) => finish({ error }));
    child.once("exit", (code, signal) => finish({ code, signal }));
  });
  const lines = createInterface({ input: child.stdout });
  processes.push({ child, exit, lines });
  const announced = await Promise.race([
    lines[Symbol.asyncIterator]().next(),
    exit,
    delay(10_000, undefined, { ref: false }),
  ]);
  assert.match(announced?.value ?? "", /^127\.0\.0\.1:\d+$/u, "Hub did not announce a local address");
  return "http://" + announced.value;
}

async function api(base, path, method, body, bearer = token) {
  const response = await fetch(base + "/api/hub/v1" + path, {
    method,
    headers: { Authorization: "Bearer " + bearer, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(5_000),
  });
  assert.equal(response.status, 200, method + " " + path);
  return response.json();
}

async function verifyRulesOverview(browser, readerPage, read, write) {
  const worker = await api(write, "/agents", "POST", { project: "demo", name: "Rule sync operator", scope: "write" });
  const project = "demo";
  const rule_set = "release-checklist";
  const machine = "rules-workstation";
  const workspace = await mkdtemp(join(directory, "rules-workspace-"));
  const peerWorkspace = await mkdtemp(join(directory, "rules-workspace-peer-"));
  await api(write, "/rule-sets", "POST", { slug: rule_set, name: "Release checklist" });
  async function publish(release, body) {
    await api(write, "/rule-sets/files", "PUT", { rule_set, logical_path: "release.md", body, expected_version: release });
    await api(write, "/rule-sets/releases", "POST", { rule_set, expected_release: release, request_id: "publish-" + release });
  }
  async function sync(workspace, expectedBody) {
    await execute(resolve(binary), ["rules-sync", "-url", write, "-project", project, "-target", "codex", "-machine", machine,
      "-dir", workspace], { env: { ...env, MANTIS_TOKEN: worker.token }, timeout: 8_000 });
    assert.ok((await readFile(join(workspace, "AGENTS.md"), "utf8")).includes(expectedBody));
  }
  await publish(0, "Use the first release checklist.");
  await api(write, "/rule-sets/bindings", "PUT", { project, rule_set });
  await sync(workspace, "Use the first release checklist.");
  await sync(peerWorkspace, "Use the first release checklist.");
  await readerPage.getByRole("tab", { name: "规则", exact: true }).click();
  await readerPage.getByText("此客户端暂无工作区同步回执。", { exact: true }).waitFor();
  assert.equal(await readerPage.getByText(machine, { exact: true }).count(), 0);
  const admin = await browser.newContext();
  try {
    const page = await admin.newPage();
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("tab", { name: "规则", exact: true }).click();
    await page.getByText(machine, { exact: true }).nth(1).waitFor();
    await page.getByText("已同步", { exact: true }).nth(1).waitFor();
    await publish(1, "Use the new release checklist.");
    const bothStale = page.getByRole("alert").filter({ hasText: "2 个工作区的规则已过期" });
    const oneStale = page.getByRole("alert").filter({ hasText: "1 个工作区的规则已过期" });
    await bothStale.waitFor({ timeout: 8_000 });
    await page.getByText("Use the new release checklist.", { exact: false }).waitFor();
    await sync(workspace, "Use the new release checklist.");
    await oneStale.waitFor({ timeout: 8_000 });
    assert.match(await readFile(join(peerWorkspace, "AGENTS.md"), "utf8"), /Use the first release checklist\./u);
    await sync(peerWorkspace, "Use the new release checklist.");
    await oneStale.waitFor({ state: "hidden", timeout: 8_000 });
    await page.getByText("已同步", { exact: true }).nth(1).waitFor();
    assert.equal(await readerPage.getByText(machine, { exact: true }).count(), 0);
    console.log("MUI rules displayed two stale workspaces, cleared each warning after real CLI sync, and hid both receipts from another identity.");
  } finally {
    await admin.close();
    await readerPage.getByRole("tab", { name: "任务看板", exact: true }).click();
  }
}

async function verifyRuleManagement(browser, readerPage, read, write) {
  const admin = await browser.newContext();
  const plannerBrowser = await browser.newContext();
  const label = "规则库与项目配置";
  async function connectRules(context, bearer) {
    const page = await context.newPage();
    page.setDefaultTimeout(7_000);
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(bearer);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("tab", { name: "规则", exact: true }).click();
    await page.getByRole("button", { name: label, exact: true }).click();
    return page;
  }
  async function choose(page, field, option) {
    await page.getByRole("combobox", { name: field, exact: true }).click();
    await page.getByRole("option", { name: option, exact: true }).click();
  }
  async function retrySetting(page, route, method, dialogName, label) {
    const requests = [];
    const pattern = "**/api/hub/v1" + route;
    await page.route(pattern, async request => {
      if (request.request().method() !== method) return request.continue();
      requests.push(request.request().postDataJSON().request_id);
      if (requests.length === 1) {
        assert.equal((await request.fetch()).status(), 200);
        await request.abort("failed");
      } else {
        await request.continue();
      }
    });
    try {
      const dialog = page.getByRole("dialog", {name: dialogName, exact: true});
      const submit = dialog.getByRole("button", {name: label, exact: true});
      await submit.click();
      await dialog.getByRole("alert").waitFor();
      await submit.click();
      await dialog.waitFor({state: "hidden"});
      assert.match(requests[0], /^[a-f0-9-]{36}$/);
      assert.deepEqual(requests, [requests[0], requests[0]]);
    } finally {
      await page.unroute(pattern);
    }
  }
  try {
    const repository = await api(write, "/repositories", "POST", { project: "demo", remote: "https://git.example.com/team/browser-rules.git" });
    const page = await connectRules(admin, token);
    await page.getByRole("button", { name: "新建规则集", exact: true }).click();
    await page.getByLabel("标识").fill("browser-rules");
    await page.getByLabel("规则集名称").fill("Browser rules");
    await retrySetting(page, "/rule-sets", "POST", "新建规则集", "创建");
    await page.getByRole("button", { name: "新建规则文件", exact: true }).click();
    await page.getByLabel("规则路径").fill("quality/checklist.md");
    await page.getByLabel("Markdown 正文").fill("Review the baseline draft.");
    await retrySetting(page, "/rule-sets/files", "PUT", "新建规则文件", "保存草稿");
    await page.getByRole("button", { name: "发布规则集", exact: true }).click();
    await page.getByRole("button", { name: "确认发布", exact: true }).click();
    await page.getByText("已发布版本 1", { exact: true }).waitFor();
    await page.getByRole("tab", { name: "项目配置", exact: true }).click();
    await page.getByRole("button", { name: "引用规则集", exact: true }).click();
    await choose(page, "引用规则集", "Browser rules");
    await page.getByLabel("固定发布版本").fill("1");
    await page.getByLabel("规则优先级").fill("12");
    await retrySetting(page, "/rule-sets/bindings", "PUT", "引用规则集", "保存引用");
    await page.getByText("固定 v1 · 优先级 12", { exact: true }).waitFor();

    await page.getByRole("button", { name: "编辑变量", exact: true }).click();
    await page.getByLabel("项目变量 JSON").fill('{"owner_team":"Release Engineering"}');
    await retrySetting(page, "/rule-variables", "PUT", "编辑项目模板变量", "保存变量");
    await page.getByRole("button", { name: "新建规则覆盖", exact: true }).click();
    await page.getByLabel("规则路径").fill("quality/checklist.md");
    await page.getByLabel("启用模板变量").check();
    await page.getByLabel("Markdown 正文").fill("Ask {{ owner_team }} to approve.");
    await retrySetting(page, "/rule-overrides", "PUT", "新建规则覆盖", "保存覆盖");
    await page.getByRole("button", { name: "编辑覆盖 quality/checklist.md all", exact: true }).waitFor();
    const resolved = await api(write, "/rules/resolve", "POST", { project: "demo", target: "codex" });
    assert.match(resolved.content, /Ask Release Engineering to approve\./u);

    const planner = await api(write, "/agents", "POST", { project: "demo", name: "Browser Planner", scope: "write" });
    await api(write, "/rule-grants", "PUT", { project: "demo", agent_id: planner.agent_id, resource: "rule_set", resource_id: "browser-rules",
      action: "edit_draft", channel: "rest", enabled: true, expected_version: 0 });
    const plannerPage = await connectRules(plannerBrowser, planner.token);
    await choose(plannerPage, "规则集", "Browser rules");
    await plannerPage.getByRole("button", { name: "quality/checklist.md", exact: false }).click();
    await plannerPage.getByRole("button", { name: "编辑规则文件", exact: true }).click();
    await plannerPage.getByLabel("Markdown 正文").fill("Review the Planner revision.");
    await retrySetting(plannerPage, "/rule-sets/files", "PUT", "编辑规则文件", "保存草稿");
    await plannerPage.getByText("Review the Planner revision.", { exact: true }).waitFor();
    assert.equal(await plannerPage.getByRole("button", { name: "发布规则集", exact: true }).count(), 0);

    await page.getByRole("tab", { name: "规则集", exact: true }).click();
    await choose(page, "规则集", "Browser rules");
    await page.getByRole("button", { name: "对比版本", exact: true }).click();
    const compare = page.getByRole("dialog", { name: "对比规则版本" });
    await compare.getByText("Review the baseline draft.", { exact: true }).waitFor();
    await compare.getByText("Review the Planner revision.", { exact: true }).waitFor();
    await compare.getByRole("button", { name: "关闭", exact: true }).click();

    await readerPage.getByRole("tab", { name: "规则", exact: true }).click();
    await readerPage.getByRole("button", { name: label, exact: true }).click();
    await choose(readerPage, "规则集", "Browser rules");
    await readerPage.getByRole("button", { name: "quality/checklist.md", exact: false }).click();
    await readerPage.getByText("Review the baseline draft.", { exact: true }).waitFor();
    assert.equal(await readerPage.getByText("Review the Planner revision.", { exact: true }).count(), 0);
    assert.equal(await readerPage.getByRole("button", { name: "编辑规则文件", exact: true }).count(), 0);
    await readerPage.getByRole("dialog", { name: label }).getByRole("button", { name: "关闭", exact: true }).click();
    await readerPage.getByRole("tab", { name: "任务看板", exact: true }).click();

    await api(write, "/rule-grants", "PUT", { project: "demo", agent_id: planner.agent_id, resource: "rule_set", resource_id: "browser-rules",
      action: "edit_draft", channel: "rest", enabled: false, expected_version: 1 });
    await plannerPage.getByText("Review the Planner revision.", { exact: true }).waitFor({ state: "hidden" });
    assert.equal(await plannerPage.getByRole("button", { name: "编辑规则文件", exact: true }).count(), 0);

    await page.getByRole("tab", { name: "项目配置", exact: true }).click();
    await page.getByRole("button", { name: "编辑引用 Browser rules", exact: true }).click();
    const editBinding = page.getByRole("dialog", { name: "编辑规则集引用" });
    assert.match(await editBinding.getByRole("combobox", { name: "引用规则集" }).innerText(), /Browser rules/u);
    await editBinding.getByLabel("固定发布版本").fill("");
    await editBinding.getByRole("button", { name: "保存引用", exact: true }).click();
    await page.getByText("跟随最新 · 优先级 12", { exact: true }).waitFor();
    await page.getByRole("button", { name: "编辑引用 Browser rules", exact: true }).click();
    await editBinding.getByRole("button", { name: "移除引用", exact: true }).click();
    await retrySetting(page, "/rule-sets/bindings", "DELETE", "移除规则集引用", "确认移除");
    await page.getByRole("button", { name: "编辑引用 Browser rules", exact: true }).waitFor({ state: "hidden" });
    assert.ok(!(await api(write, "/projects/demo/rule-management", "GET")).bindings.some((item) => item.rule_set === "browser-rules"));

    await choose(page, "规则作用域", "git.example.com/team/browser-rules");
    await page.getByRole("button", { name: "新建规则覆盖", exact: true }).click();
    await page.getByLabel("规则路径").fill("quality/repository.md");
    await page.getByLabel("Markdown 正文").fill("Repository-specific rule.");
    await page.getByRole("button", { name: "保存覆盖", exact: true }).click();
    await page.getByRole("button", { name: "编辑覆盖 quality/repository.md all", exact: true }).waitFor();
    const scoped = await api(write, "/rules/resolve", "POST", { project: "demo", repository_id: repository.id, target: "codex" });
    const global = await api(write, "/rules/resolve", "POST", { project: "demo", target: "codex" });
    assert.match(scoped.content, /Repository-specific rule\./u);
    assert.doesNotMatch(global.content, /Repository-specific rule\./u);
    console.log("MUI rule management verified draft editing, publication, project pinning and following, repository overrides, version comparison, Reader access and live Planner revocation.");
    console.log("MUI recovered rule creation, Owner and Planner drafts, and project rule edits with their original request IDs.");
  } finally {
    await plannerBrowser.close();
    await admin.close();
  }
}

async function verifyOfflineOwner(browser, read, write) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(8_000);
  try {
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    const create = page.getByRole("button", { name: "新建项目", exact: true });
    await create.waitFor();
    await page.getByText("Before snapshot", { exact: true }).waitFor();
    await create.click();
    const createDialog = page.getByRole("dialog", { name: "新建项目" });
    await createDialog.waitFor();
    await context.setOffline(true);
    const cache = page.getByRole("region", { name: "只读任务缓存" });
    await cache.getByText("Before snapshot", { exact: true }).waitFor();
    await createDialog.waitFor({ state: "hidden" });
    assert.equal(await create.count(), 0);
    const restore = "Created during Owner offline";
    await api(write, "/tasks/create", "POST", { project: "demo", title: restore, request_id: "offline-owner-proof" });
    assert.equal(await cache.getByText(restore, { exact: true }).count(), 0);
    await context.setOffline(false);
    await page.getByText(restore, { exact: true }).waitFor();
    await create.waitFor();
    assert.equal(await cache.count(), 0);
    assert.equal(await createDialog.count(), 0);
    console.log("Offline Owner saw only the last task snapshot, lost write controls, and recovered after reconnect.");
  } finally {
    await context.close();
  }
}

let browser, runnerPlatform;
try {
  if (!rulesOnly) runnerPlatform = await startRunnerCutoverPlatform();
  const read = await startHub(true, runnerPlatform);
  const write = await startHub(false, runnerPlatform);
  await api(write, "/projects", "POST", { id: "demo" });
  const reader = await api(write, "/agents", "POST", { project: "demo", name: "Observer", scope: "read" });
  const add = (title, request_id) => api(write, "/tasks/create", "POST", { project: "demo", title, request_id });
  await add("Before snapshot", "before");
  browser = await chromium.launch({ headless: true });
  const session = await browser.newContext();
  const page = await session.newPage();
  await page.addInitScript(() => {
    const fetchFromPage = window.fetch.bind(window);
    window.fetch = (url, init) => {
      if (typeof url !== "string" || !new URL(url).pathname.endsWith("/events/stream")) return fetchFromPage(url, init);
      const disconnect = new AbortController();
      window.disconnectHubStream = () => disconnect.abort();
      const signal = init?.signal ? AbortSignal.any([init.signal, disconnect.signal]) : disconnect.signal;
      return fetchFromPage(url, { ...init, signal });
    };
  });
  const isStream = (url) => new URL(url).pathname.endsWith("/events/stream");
  const streamResponse = (response) => isStream(response.url()) && response.status() === 200;
  const plansRoute = "**/api/hub/v1/projects/demo/plans";
  const detailsGate = Promise.withResolvers();
  await page.route(plansRoute, async (route) => {
    await detailsGate.promise;
    await route.continue();
  });
  const firstStream = page.waitForResponse(streamResponse, { timeout: 10_000 });
  const screenshots = process.env.MANTIS_HUB_UI_SCREENSHOT_DIR;
  try {
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(reader.token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByText("Before snapshot", { exact: true }).waitFor({ timeout: 5_000 });
    if (screenshots) await page.screenshot({ path: join(screenshots, "board-loading-details.png") });
    await page.getByRole("tab", { name: "计划", exact: true }).click();
    await page.getByRole("progressbar", { name: "正在加载" }).waitFor();
    assert.equal(await page.getByText("尚未导入计划", { exact: true }).count(), 0);
    await add("Arrived during details loading", "during-details");
  } finally {
    detailsGate.resolve();
  }
  await page.getByText("尚未导入计划", { exact: true }).waitFor();
  await page.getByRole("tab", { name: "任务看板", exact: true }).click();
  await page.getByText("Before snapshot", { exact: true }).waitFor();
  await page.getByText("Arrived during details loading", { exact: true }).waitFor({ timeout: 10_000 });
  if (screenshots) await page.screenshot({ path: join(screenshots, "board-ready.png") });
  const first = await firstStream;
  assert.equal(first.headers()["content-type"], "text/event-stream");
  const initialCursor = Number(first.request().headers()["last-event-id"]);
  assert.ok(initialCursor > 0, "Browser did not start from the snapshot watermark");

  if (rulesOnly) {
    await verifyRulesOverview(browser, page, read, write);
    await verifyRuleManagement(browser, page, read, write);
  } else {
    await add("Peer delivers live update", "live");
    await page.getByText("Peer delivers live update", { exact: true }).waitFor();
    let confirmBlocked;
    const blocked = new Promise((finish) => { confirmBlocked = finish; });
    await page.route(isStream, async (route) => {
      await route.abort("connectionreset");
      confirmBlocked(true);
    });
    await session.setOffline(true);
    await page.evaluate(() => window.disconnectHubStream());
    await add("Peer delivers while offline", "offline");
    await session.setOffline(false);
    await page.getByText("Peer delivers while offline", { exact: true }).waitFor({ timeout: 12_000 });
    assert.equal(await page.getByText("Peer delivers while offline", { exact: true }).count(), 1);
    assert.equal(await Promise.race([blocked, delay(12_000, false, { ref: false })]), true,
      "Polling proof did not interrupt an SSE reconnect");
    const reconnect = page.waitForResponse(streamResponse, { timeout: 12_000 });
    await page.unroute(isStream);
    const reconnected = await reconnect;
    assert.ok(Number(reconnected.request().headers()["last-event-id"]) >= initialCursor);

    await verifyMCPConnection(browser, read, write, api, token, page, binary);
    await verifyProjectCreationRecovery(browser, read, write, api, token);
    await verifyReviewerQueue(browser, read, write, api);
    await verifySingleReviewRecovery(browser, read, write, api);
    await verifyManualDispatchRecovery(browser, read, write, api, token, runnerPlatform);
    await verifyRunnerControlRecovery(browser, read, write, api, token, runnerPlatform);
    await verifyHubBoard(browser, read, write, api, token, page);
    await verifyRulesOverview(browser, page, read, write);
    await verifyRuleManagement(browser, page, read, write);
    await verifyOfflineOwner(browser, read, write);

    await api(write, "/agents/" + reader.agent_id, "DELETE");
    await add("Hidden after revocation", "hidden");
    await page.getByRole("alert").filter({ hasText: "同步中断" }).waitFor({ timeout: 10_000 });
    assert.equal(await page.getByText("Before snapshot", { exact: true }).count(), 0);
    assert.equal(await page.getByText("Hidden after revocation", { exact: true }).count(), 0);
    const snapshot = await api(write, "/projects/demo/snapshot", "GET");
    const controller = new AbortController();
    try {
      const open = await fetch(write + "/api/hub/v1/projects/demo/events/stream?after=" + snapshot.event_cursor, {
        headers: { Authorization: "Bearer " + token },
        signal: controller.signal,
      });
      assert.equal(open.headers.get("content-type"), "text/event-stream");
      const writer = processes[1];
      writer.child.stdin.end();
      const shutdown = await Promise.race([writer.exit, delay(7_000, undefined, { ref: false })]);
      assert.equal(shutdown?.code, 0, "Hub must shut down cleanly with a live stream");
    } finally {
      controller.abort();
    }
    console.log("Two Hub processes and Chromium passed snapshot, live update, offline polling, SSE reconnect, revocation and shutdown.");
  }
} finally {
  await browser?.close();
  for (const { child } of processes) child.stdin.end();
  for (const { child, exit, lines } of processes) {
    if (await Promise.race([exit.then(() => true), delay(8_000, false, { ref: false })]) === false) {
      child.kill();
      await exit;
    }
    lines.close();
  }
  runnerPlatform?.close();
  await rm(directory, { recursive: true, force: true });
}
