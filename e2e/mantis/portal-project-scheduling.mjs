// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";

const {
  PORTAL_BASE: base, PORTAL_EXECUTION_ADDRESS: executionAddress, MANTIS_EXECUTION_PLAYWRIGHT: playwright,
  PORTAL_PROJECT_SCHEDULE_FIXTURE: config,
} = process.env;
assert.ok(base && executionAddress && playwright && config, "An isolated MongoDB v21 portal fixture is required.");
const {
  projectId, workflowId, workflowName, runnerId, runnerName, owner, viewer,
  historyId, historyName, wasmAsset, wasmSha256,
} = JSON.parse(config);
assert.ok(projectId && workflowId && workflowName && runnerId && runnerName && owner?.login && viewer?.login);
assert.ok(historyId && historyName && wasmAsset && /^[a-f0-9]{64}$/.test(wasmSha256));
// This fixture has no deletion endpoint. Leave only a disabled definition.
const name = "Native smoke " + Date.now();
const projectRoot = "api/projects/" + encodeURIComponent(projectId) + "/schedule-jobs";
const urls = new URLSearchParams({ hubProject: projectId, project: projectId, site: executionAddress });
const portal = base.endsWith("/") ? base : base + "/";
const origin = new URL(portal).origin;
const pageURL = new URL("#/execution/admin/schedules?" + urls, portal).href;
const { chromium } = await import(pathToFileURL(playwright).href);
const browser = await chromium.launch({ channel: "chrome" });

async function signIn(user) {
  const context = await browser.newContext({ locale: "zh-CN" });
  const page = await context.newPage();
  page.setDefaultTimeout(20_000);
  const login = await page.request.post(new URL("api/auth/password", portal).href, {
    headers: { Origin: origin }, data: { login: user.login, password: user.password },
  });
  assert.equal(login.status(), 200, "The execution API must issue a Portal login cookie.");
  const team = await page.request.get(new URL("api/mantis-portal/session", portal).href);
  assert.equal(team.status(), 200, "The Go Portal must resolve a team login.");
  const session = await team.json();
  assert.equal(session.authenticated, true);
  assert.equal(session.login, user.login);
  assert.deepEqual(session.projects.map(project => project.id), [projectId]);
  return page;
}

const button = (parent, title) => parent.getByRole("button", { name: title, exact: true });
const row = (page, label) => page.getByRole("row").filter({ has: page.getByRole("cell", { name: label, exact: true }) });

async function openHistory(page, scheduleId, scheduleName) {
  const path = projectRoot + "/" + encodeURIComponent(scheduleId) + "/occurrences";
  const [history] = await Promise.all([
    page.waitForResponse(response => response.request().method() === "GET" && response.url() === new URL(path, portal).href),
    button(row(page, scheduleName), "历史").click(),
  ]);
  assert.equal(history.status(), 200);
  return history.json();
}

function attemptSave(page, scheduleId, input) {
  return page.evaluate(async ({ portal, projectId, scheduleId, input }) => {
    const asset = performance.getEntriesByType("resource").find(entry => /\/mantis_execution-[^/]+\.js$/.test(entry.name));
    if (!asset) throw new Error("Missing the loaded execution WASM adapter");
    const sdk = await import(asset.name);
    const response = await sdk.fetchExecutionOperation(portal, JSON.stringify({
      operation: "operations", call: { action: "saveNativeProjectSchedule", projectId, scheduleId, input },
    }), new AbortController().signal);
    return response.status;
  }, { portal, projectId, scheduleId, input });
}

try {
  const writer = await signIn(owner);
  const reader = await signIn(viewer);
  const legacyCalls = [];
  for (const page of [writer, reader]) {
    page.on("request", request => {
      const { pathname } = new URL(request.url());
      if (pathname.endsWith("/api/schedule-jobs")) legacyCalls.push(pathname);
    });
  }
  const [wasm, bootstrapReply] = await Promise.all([
    writer.waitForResponse(response => response.url() === new URL("assets/" + wasmAsset, portal).href),
    writer.waitForResponse(response => response.request().method() === "GET" &&
      response.url() === new URL("api/bootstrap", portal).href),
    writer.goto(pageURL),
  ]);
  assert.equal(bootstrapReply.status(), 200);
  const capabilities = await bootstrapReply.json();
  assert.equal(capabilities.projectSchedulesEnabled, true);
  assert.equal(capabilities.issueCalendarEnabled, true);
  assert.equal(capabilities.schedulerEnabled, false);
  assert.equal(wasm.status(), 200);
  assert.match(wasm.headers()["content-type"], /^application\/wasm\b/);
  const observedWASM = createHash("sha256").update(await wasm.body()).digest("hex");
  assert.equal(observedWASM, wasmSha256, "Chromium must load the specified Portal build's WASM.");
  await writer.getByRole("heading", { name: "项目定时触发", exact: true }).waitFor();
  const dialog = writer.getByRole("dialog", { name: "项目调度配置", exact: true });
  const targetPath = new URL(projectRoot + "/", portal).pathname;
  const optionRoutes = new Map([
    [new URL("api/workflows", portal).pathname, "workflows"],
    [new URL("api/runners", portal).pathname, "runners"],
  ]);
  const editorResponses = new Map();
  const observeEditor = response => {
    const url = new URL(response.url());
    if (url.origin !== origin) return;
    const method = response.request().method();
    const route = method === "GET" ? optionRoutes.get(url.pathname)
      : method === "PUT" && url.pathname.startsWith(targetPath) ? "project schedule save" : undefined;
    if (route) editorResponses.set(route, response.status());
  };
  writer.on("response", observeEditor);
  let editorStep = "open schedule dialog";
  let save;
  try {
    await button(writer, "新建调度").click();
    await dialog.waitFor({ state: "visible" });
    // Use accessible names without depending on MUI's required-field asterisk.
    editorStep = "fill schedule name";
    await dialog.getByRole("textbox", { name: /^名称(?:\s*\*)?$/u }).fill(name);
    editorStep = "open published LOOP selector";
    await dialog.getByRole("combobox", { name: /^已发布 LOOP(?:\s*\*)?$/u }).click();
    editorStep = "select published LOOP";
    await writer.getByRole("listbox").getByRole("option", { name: workflowName, exact: true }).click();
    editorStep = "open shared Runner selector";
    await dialog.getByRole("combobox", { name: /^共享 Runner(?:\s*\*)?$/u }).click();
    editorStep = "select shared Runner";
    await writer.getByRole("listbox").getByRole("option", { name: runnerName, exact: true }).click();
    editorStep = "fill Beijing Cron";
    await dialog.getByRole("textbox", { name: /^Cron（北京时间）(?:\s*\*)?$/u }).fill("15 8 * * 1");
    editorStep = "submit and receive project schedule save";
    [save] = await Promise.all([
      writer.waitForResponse(response => response.request().method() === "PUT" &&
        new URL(response.url()).origin === origin && new URL(response.url()).pathname.startsWith(targetPath)),
      button(dialog, "保存").click(),
    ]);
  } catch {
    const [dialogs, textboxes, comboboxes, menus] = await Promise.all([
      writer.getByRole("dialog").count(),
      dialog.getByRole("textbox").count(),
      dialog.getByRole("combobox").count(),
      writer.getByRole("listbox").count(),
    ]);
    throw new Error(`Schedule editor failed at "${editorStep}" (${JSON.stringify({
      dialogs, textboxes, comboboxes, menus, responses: Object.fromEntries(editorResponses),
    })}).`);
  } finally {
    writer.off("response", observeEditor);
  }
  assert.equal(save.status(), 200);
  const input = { name, workflowId, runnerId, cron: "15 8 * * 1", enabled: false, version: 0 };
  assert.deepEqual(save.request().postDataJSON(), input);
  const saved = await save.json();
  assert.equal(saved.version, 1);
  assert.equal(saved.projectId, projectId);
  assert.equal(saved.enabled, false);

  await reader.goto(pageURL);
  const scheduleRow = row(reader, name);
  await scheduleRow.waitFor();
  assert.equal(await button(reader, "新建调度").count(), 0);
  for (const unavailable of ["编辑", "立即运行", "删除", "启用"]) {
    assert.equal(await button(scheduleRow, unavailable).count(), 0, unavailable);
  }
  const viewerStatus = await attemptSave(reader, saved.id, { ...input, name: "Viewer denied", version: saved.version });
  assert.equal(viewerStatus, 403);
  assert.deepEqual(await openHistory(reader, saved.id, name), []);
  await reader.getByText("没有触发记录", { exact: true }).waitFor();
  await button(reader, "关闭").click();

  const history = await openHistory(reader, historyId, historyName);
  assert.equal(history.length, 2);
  for (const item of history) {
    assert.deepEqual(item.id.schedule, { projectId, scheduleId: historyId });
  }
  const skipped = history.find(item => item.status === "skipped");
  assert.equal(skipped?.reason, "no_eligible_issue");
  assert.ok(!skipped.issueId && !skipped.taskId && !skipped.runId);
  const dispatched = history.find(item => item.status === "succeeded");
  assert.ok(dispatched?.issueId && dispatched.taskId && dispatched.runId);
  await reader.getByText("已跳过", { exact: true }).waitFor();
  await reader.getByText("没有符合条件的待办需求", { exact: true }).waitFor();
  assert.deepEqual(legacyCalls, []);
  console.log(JSON.stringify({
    projectId, scheduleId: saved.id, version: saved.version, scopedHistory: true, skipped: true,
    viewerStatus, wasmSha256: observedWASM,
  }));
} finally {
  await browser.close();
}
