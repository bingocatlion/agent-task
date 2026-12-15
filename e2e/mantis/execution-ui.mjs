// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { legacyRunHref, muiRunHref } from "../../mantis/web/src/execution/routes.ts";
import { verifyWorkbench } from "./workbench-ui.mjs";
import { verifyAdministration } from "./admin-ui.mjs";
import { verifyCutover } from "./execution-cutover.mjs";

const env = process.env;
const base = env.MANTIS_TEST_PLATFORM;
const proof = env.MANTIS_EXECUTION_EVIDENCE;
const project = "mui-proof";
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM ?? "chrome", headless: true });
if (proof) await mkdir(proof, { recursive: true });
const errors = [];
const urls = [];
const runResponses = [];
let administrationSandbox;
async function newPage(cookie) {
  const context = await browser.newContext({ viewport: { width: 1350, height: 900 }, acceptDownloads: true, colorScheme: "light" });
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: base }]);
  await context.addInitScript(() => {
    if (!localStorage.getItem("loopforge.lang")) localStorage.setItem("loopforge.lang", "en");
    if (!localStorage.getItem("agentflow.theme.v3")) localStorage.setItem("agentflow.theme.v3", "light");
    const send = window.fetch;
    window.executionRequests = [];
    window.fetch = function (input, init) {
      if (input instanceof Request) {
        window.executionRequests.push({
          path: new URL(input.url).pathname, method: input.method,
          bound: input.credentials === "same-origin" && input.redirect === "error",
        });
      } else {
        window.executionRequests.push({
          path: new URL(input, location.href).pathname, method: init?.method ?? "GET", bound: false,
        });
      }
      return send.call(this, input, init);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => {
    errors.push(error.message);
    console.error("Browser error", error.message);
  });
  return page;
}
const go = (page, hash) => page.goto(base + "/execution/" + hash, { waitUntil: "domcontentloaded" });
async function assertMantis(page) {
  assert.match(await page.title(), /Mantis/);
  assert.doesNotMatch(await page.locator("body").innerText(), /Tencent LoopForge|\bLoopForge\b/i);
  const icon = await page.locator('link[rel="icon"]').first().getAttribute("href");
  assert.ok(icon);
  assert.equal((await page.request.get(new URL(icon, page.url()).href)).status(), 200);
}
const wait = locator => locator.waitFor({ state: "visible", timeout: 16000 });
const capture = (page, name) => proof ? page.screenshot({ path: join(proof, name + ".png"), animations: "disabled" }) : undefined;
async function select(page, box, item) {
  await page.getByRole("combobox", { name: box }).click();
  await page.getByRole("option", { name: item, exact: true }).click();
}
async function confirm(page, title, keyboard = false) {
  const dialog = page.getByRole("dialog");
  await wait(dialog.getByRole("heading", { name: title, exact: true }));
  const button = dialog.getByRole("button", { name: "Confirm", exact: true });
  if (keyboard) await button.press("Enter");
  else await button.click();
}
async function verifyBound(page, method, path) {
  await page.waitForFunction(({ method, path }) => window.executionRequests
    .some(request => request.method === method && request.path === path), { method, path });
  assert.ok(await page.evaluate(({ method, path }) => window.executionRequests
    .filter(request => request.method === method && request.path === path).every(request => request.bound), { method, path }),
  `${method} ${path} bypassed the execution SDK`);
}
async function start(page, workflow) {
  await go(page, "#/runs?project=" + project);
  await page.getByRole("button", { name: "Start run", exact: true }).click();
  await select(page, "LOOP", workflow);
  await select(page, "Runner", "mui-real-runner");
  await verifyBound(page, "GET", "/api/runners");
  await page.getByLabel("Run input").fill("acceptance via Material UI");
  const response = page.waitForResponse(r => r.request().method() === "POST" && new URL(r.url()).pathname === "/api/runs");
  await page.getByRole("button", { name: "Start execution" }).click();
  const result = await response;
  assert.equal(result.status(), 201);
  const run = await result.json();
  assert.equal(run.executionContext.projectId, project);
  assert.equal(run.executionContext.executionRunnerId, env.MANTIS_TEST_RUNNER);
  if (administrationSandbox && workflow === "MUI gated workflow") {
    assert.equal(run.workflowSnapshot.sandboxProfileId, administrationSandbox);
  }
  runResponses.push(run.id);
  await wait(page.getByRole("heading", { name: workflow, exact: true }));
  return run.id;
}

try {
  const owner = await newPage(env.MANTIS_TEST_OWNER);
  const reader = await newPage(env.MANTIS_TEST_VIEWER);
  const member = await newPage(env.MANTIS_TEST_MEMBER);
  const admin = await newPage(env.MANTIS_TEST_ADMIN);
  const expired = await newPage(env.MANTIS_TEST_EXPIRED);
  if (env.MANTIS_TEST_ADMIN_UI) {
    administrationSandbox = await verifyAdministration({ owner, admin, member, reader, base, project, env, go, wait, confirm, select, capture });
  }
  if (env.MANTIS_TEST_WORKBENCH) {
    runResponses.push(await verifyWorkbench({ owner, reader, base, project, env, go, wait, select, confirm, capture }));
  }
  await owner.goto(base + "/#/projects", { waitUntil: "domcontentloaded" });
  await wait(owner.getByRole("link", { name: "Mantis 执行平台" }));
  await assertMantis(owner);
  await capture(owner, "01-legacy-projects");
  await owner.getByRole("link", { name: "Mantis 执行平台" }).click();
  await owner.getByRole("searchbox", { name: "Search projects" }).fill("rollout");
  await owner.getByRole("link", { name: "MUI rollout project" }).click();
  await wait(owner.getByRole("heading", { name: "Members" }));
  await wait(owner.getByRole("button", { name: "Manage members" }));
  await owner.getByRole("button", { name: "Edit project" }).click();
  await owner.getByRole("dialog").getByLabel("Description").fill("Execution workspace maintained in MUI");
  await owner.getByRole("dialog").getByRole("button", { name: "Save", exact: true }).click();
  await wait(owner.getByText("Execution workspace maintained in MUI", { exact: true }));
  await owner.getByRole("button", { name: "Manage members" }).click();
  await owner.getByRole("dialog").getByLabel("User ID").fill(env.MANTIS_TEST_ADMIN_ID);
  await owner.getByRole("dialog").getByRole("button", { name: "Add", exact: true }).click();
  await owner.getByRole("dialog").getByRole("button", { name: "Save members", exact: true }).click();
  await wait(owner.getByRole("table", { name: "Members" }).getByRole("cell", { name: env.MANTIS_TEST_ADMIN_ID, exact: true }));
  await assertMantis(owner);
  await capture(owner, "02-mui-projects");
  await owner.getByRole("link", { name: "Project requirements" }).click();
  await owner.getByRole("searchbox", { name: "Search requirements" }).fill("fixture");
  await owner.getByRole("link", { name: /MUI fixture requirement/ }).click();
  await wait(owner.getByText("Trace the work in the execution workspace"));
  assert.match(await owner.getByRole("link", { name: "Legacy view" }).getAttribute("href"), /issueId=mui-requirement/);
  assert.match(await owner.getByRole("link", { name: "Legacy view" }).getAttribute("href"), /projectId=mui-proof/);
  await owner.getByRole("button", { name: "Edit requirement" }).click();
  await owner.getByRole("dialog").getByLabel("Description").fill("Requirement saved through the MUI form");
  await owner.getByRole("dialog").getByRole("button", { name: "Save requirement" }).click();
  await wait(owner.getByText("Requirement saved through the MUI form", { exact: true }));
  await verifyBound(owner, "GET", "/api/issues");
  await verifyBound(owner, "GET", "/api/issues/mui-requirement");
  await verifyBound(owner, "GET", "/api/issues/mui-requirement/runs");
  await verifyBound(owner, "PUT", "/api/issues");
  await owner.getByRole("button", { name: "Close requirement" }).click();
  await confirm(owner, "Close requirement");
  await wait(owner.getByRole("button", { name: "Reopen" }));
  await verifyBound(owner, "POST", "/api/issues/mui-requirement/close");
  await owner.getByRole("button", { name: "Reopen" }).click();
  await confirm(owner, "Reopen");
  await wait(owner.getByRole("button", { name: "Close requirement" }));
  await verifyBound(owner, "POST", "/api/issues/mui-requirement/reopen");

  await owner.getByRole("link", { name: "Back to requirements" }).click();
  await owner.getByRole("button", { name: "New requirement" }).click();
  const issueEditor = owner.getByRole("dialog");
  await issueEditor.getByLabel("Title").fill("Temporary SDK requirement");
  const created = owner.waitForResponse(response =>
    response.request().method() === "POST" && new URL(response.url()).pathname === "/api/issues");
  await issueEditor.getByRole("button", { name: "Save requirement" }).click();
  const createdResponse = await created;
  assert.equal(createdResponse.status(), 200);
  const disposable = await createdResponse.json();
  await verifyBound(owner, "POST", "/api/issues");
  await owner.getByRole("button", { name: "Delete requirement" }).click();
  const removed = owner.waitForResponse(response =>
    response.request().method() === "DELETE" && new URL(response.url()).pathname === "/api/issues/" + disposable.id);
  await confirm(owner, "Delete requirement");
  assert.equal((await removed).status(), 204);
  await verifyBound(owner, "DELETE", "/api/issues/" + disposable.id);

  const run = await start(owner, "MUI gated workflow");
  const linkFromHub = new URL(muiRunHref(base + "/#/runs/" + run, run, project));
  assert.equal(linkFromHub.pathname, "/execution/");
  const rollbackFromHub = new URL(legacyRunHref(base + "/#/runs/" + run, run, project));
  assert.equal(rollbackFromHub.searchParams.get("mantisLegacy"), "1");
  assert.equal(rollbackFromHub.searchParams.get("projectId"), project);
  assert.equal(rollbackFromHub.hash, "#/runs/" + run);
  const runURL = linkFromHub.hash;
  try {
    await wait(owner.getByText("Awaiting approval", { exact: true }));
  } catch (error) {
    const detail = await (await owner.request.get(base + "/api/runs/" + run)).json();
    console.error("Runner did not reach the cutover checkpoint:", detail.status,
      Object.entries(detail.nodes ?? {}).map(([id, node]) => ({ id, status: node.status, error: node.error })));
    throw error;
  }
  if (env.MANTIS_EXECUTION_ROLLOUT_FILE) {
    await verifyCutover({ owner, reader, base, project, run, config: env.MANTIS_EXECUTION_ROLLOUT_FILE, capture });
  }
  await owner.getByRole("link", { name: "Legacy view" }).click();
  await owner.waitForURL(url => url.pathname === "/" && url.hash.endsWith("/" + run));
  await owner.goBack({ waitUntil: "domcontentloaded" });
  await wait(owner.getByText("Awaiting approval", { exact: true }));
  await go(member, runURL);
  await wait(member.getByRole("button", { name: "Approve node" }));
  await go(admin, "#/projects/mui-proof");
  await wait(admin.getByRole("button", { name: "Manage members" }));
  await reader.goto(base + "/execution/" + runURL, { waitUntil: "domcontentloaded" });
  await wait(reader.getByRole("heading", { name: "Release gate" }));
  assert.equal(await reader.getByRole("button", { name: "Approve node" }).count(), 0);
  const refused = await reader.request.post(base + "/api/runs/" + run + "/approve", { data: { nodeId: "gate" } });
  assert.equal(refused.status(), 403);

  // Drop one reconnection after history has already advanced its cursor.
  let cut = false;
  await owner.route("**/api/runs/" + run + "/stream?*", async (route) => {
    const cursor = Number(new URL(route.request().url()).searchParams.get("logsAfter"));
    urls.push(cursor);
    if (!cut && cursor > 0) {
      cut = true;
      await route.abort("failed");
    } else {
      await route.continue();
    }
  });
  await owner.reload({ waitUntil: "domcontentloaded" });
  await owner.getByRole("tab", { name: "Logs", exact: true }).click();
  await wait(owner.getByText("mui-runner-evidence", { exact: true }).first());
  const logsLink = owner.getByRole("link", { name: "Download all logs" });
  await wait(logsLink);
  const logsResponse = await owner.request.get(new URL(await logsLink.getAttribute("href"), base).href);
  assert.equal(logsResponse.status(), 200);
  assert.match(await logsResponse.text(), /^# Mantis worker logs/);
  const deadline = Date.now() + 12000;
  while (urls.filter(cursor => cursor > 0).length < 2 && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  assert.ok(cut && urls[0] > 0 && urls[1] >= urls[0], "log cursor must survive stream failure: " + urls.join(","));
  assert.equal(await owner.getByText("mui-runner-evidence", { exact: true }).count(), 1);
  await capture(owner, "03-mui-run-logs");
  await owner.getByRole("tab", { name: "Telemetry", exact: true }).click();
  await wait(owner.getByRole("searchbox", { name: "Filter loaded records" }));
  await owner.getByRole("tab", { name: "Artifacts", exact: true }).click();
  const downloadLink = owner.getByRole("link", { name: "Download", exact: true }).first();
  await wait(downloadLink);
  const artifactPath = await downloadLink.getAttribute("href");
  const download = owner.waitForEvent("download");
  await downloadLink.click();
  const downloaded = await download;
  assert.match(await readFile(await downloaded.path(), "utf8"), /mui-runner-evidence/);

  await go(owner, "#/approvals?project=" + project);
  await wait(owner.getByText("Workflow gates are handled here.", { exact: false }));
  await wait(owner.getByText("Release gate", { exact: true }));
  await capture(owner, "04-mui-approvals");
  await owner.getByRole("link", { name: "MUI gated workflow" }).click();
  const beforeReject = await (await owner.request.get(base + "/api/runs/" + run)).json();
  await owner.getByRole("button", { name: "Reject node" }).click();
  await owner.getByLabel("Rejection reason").fill("Regenerate the evidence");
  const rejected = owner.waitForResponse(response =>
    response.request().method() === "POST" && new URL(response.url()).pathname === "/api/runs/" + run + "/reject");
  await confirm(owner, "Reject node");
  assert.equal((await rejected).status(), 200);
  await wait(owner.locator("article").filter({ hasText: "Release gate" })
    .getByText(`Attempt ${beforeReject.nodes.gate.attempt + 1}`, { exact: true }));
  // Approval deep links focus one gate. Inspect the producer on the full run page.
  await go(owner, runURL);
  const produce = owner.locator("article").filter({ hasText: "Produce evidence" });
  try {
    await wait(produce.getByText(`Attempt ${beforeReject.nodes.produce.attempt + 1}`, { exact: true }));
  } catch (error) {
    const latest = await (await owner.request.get(base + "/api/runs/" + run)).json();
    console.error("Rework run evidence", {
      saved: { revision: latest.revision, status: latest.status, produce: latest.nodes?.produce, gate: latest.nodes?.gate },
      displayed: await produce.allTextContents(),
    });
    await capture(owner, "04a-mui-rework-diagnostic");
    throw error;
  }
  await owner.getByRole("button", { name: "Approve node" }).click();
  await confirm(owner, "Approve node", true);
  const active = owner.locator("article").filter({ hasText: "Complete execution" });
  await wait(active.getByText("mui-runner-approved", { exact: true }));
  const apiRun = await owner.request.get(base + "/api/runs/" + run);
  assert.equal((await apiRun.json()).status, "succeeded");

  const failedRun = await start(owner, "MUI failing workflow");
  const failed = owner.locator("article").filter({ hasText: "Fail intentionally" });
  await wait(failed.getByText("Failed", { exact: true }));
  await wait(failed.getByRole("button", { name: "Retry node" }));
  const failAPI = await owner.request.get(base + "/api/runs/" + failedRun);
  assert.equal((await failAPI.json()).status, "failed");
  await failed.getByRole("button", { name: "Retry node" }).click();
  await owner.getByLabel("Notes").fill("Retry the intentional failure");
  const retryResponse = owner.waitForResponse(response =>
    response.request().method() === "POST" && new URL(response.url()).pathname === "/api/runs/" + failedRun + "/retry");
  await confirm(owner, "Retry node", true);
  assert.ok([200, 202].includes((await retryResponse).status()));
  await wait(failed.getByText("Attempt 2", { exact: true }));
  await wait(failed.getByText("Failed", { exact: true }));

  const controlledRun = await start(owner, "MUI control workflow");
  await wait(owner.locator("article").filter({ hasText: "Hold for controls" }).getByText("Running", { exact: true }));
  await owner.getByRole("button", { name: "Pause run" }).click();
  await confirm(owner, "Pause run");
  await owner.getByRole("button", { name: "Resume run" }).click();
  const resumeResponse = owner.waitForResponse(response => response.request().method() === "POST" &&
    new URL(response.url()).pathname === "/api/runs/" + controlledRun + "/resume");
  await confirm(owner, "Resume run");
  const resumed = await resumeResponse;
  assert.ok(resumed.ok(), `Resume returned ${resumed.status()}: ${await resumed.text()}`);
  await wait(owner.getByRole("button", { name: "Pause run" }));
  await owner.getByRole("button", { name: "Cancel run" }).click();
  await confirm(owner, "Cancel run");
  await wait(owner.getByText("Cancelled", { exact: true }).first());

  const revoke = await reader.request.post(env.MANTIS_TEST_REVOKE);
  assert.equal(revoke.status(), 204);
  await wait(reader.getByRole("alert").filter({ hasText: "This run is no longer available to your account." }));
  assert.equal(await reader.getByRole("heading", { name: "Release gate" }).count(), 0);
  assert.equal((await reader.request.get(new URL(artifactPath, base).href)).status(), 403);

  await go(expired, runURL);
  await wait(expired.getByRole("heading", { name: "Sign in to Execution" }));
  assert.equal(await expired.getByRole("heading", { name: "Release gate" }).count(), 0);

  const secondTab = await owner.context().newPage();
  await go(secondTab, "#/projects");
  await wait(secondTab.getByRole("searchbox", { name: "Search projects" }));
  const expectSkin = (page, id, mode) => page.waitForFunction(
    ([id, mode]) => document.documentElement.dataset.mantisSkin === id && document.documentElement.style.colorScheme === mode,
    [id, mode],
  );
  await expectSkin(owner, "green", "light");
  const openAppearance = owner.getByRole("button", { name: "Appearance", exact: true });
  await openAppearance.press("Enter");
  const appearance = owner.getByRole("dialog", { name: "Appearance settings" });
  const skin = name => appearance.getByRole("button", { name, exact: true });
  assert.equal(await skin("Mantis Green").getAttribute("aria-pressed"), "true");
  await skin("Ocean").press("Enter");
  await expectSkin(owner, "ocean", "light");
  await expectSkin(secondTab, "ocean", "light");
  assert.equal(await skin("Ocean").getAttribute("aria-pressed"), "true");
  await skin("Dark").click();
  await skin("Plum").click();
  await expectSkin(owner, "plum", "dark");
  await expectSkin(secondTab, "plum", "dark");
  await capture(owner, "08-mantis-skins-dark");
  await skin("System").click();
  await expectSkin(owner, "ocean", "light");
  await owner.emulateMedia({ colorScheme: "dark" });
  await expectSkin(owner, "plum", "dark");
  await skin("Done").click();
  await owner.reload({ waitUntil: "domcontentloaded" });
  await expectSkin(owner, "plum", "dark");
  await openAppearance.click();
  await skin("Reset to default").click();
  await expectSkin(owner, "green", "dark");
  await expectSkin(secondTab, "green", "light");
  await skin("Done").click();
  await secondTab.evaluate(() => localStorage.setItem("mantis.skins.v1", "{broken"));
  await secondTab.reload({ waitUntil: "domcontentloaded" });
  await expectSkin(secondTab, "green", "light");
  await secondTab.close();
  await select(owner, "Language", "中文");
  await wait(owner.getByRole("heading", { name: "运行", exact: true }));
  await capture(owner, "05-mui-dark-zh");
  await owner.setViewportSize({ width: 390, height: 844 });
  assert.ok(await owner.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await owner.getByRole("button", { name: "外观", exact: true }).click();
  await wait(owner.getByRole("dialog", { name: "外观设置" }));
  assert.ok(await owner.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await capture(owner, "09-mantis-skins-mobile");
  await owner.keyboard.press("Escape");
  await expired.getByRole("link", { name: "Sign in with an account" }).click();
  await wait(expired.getByRole("heading", { name: "Mantis" }));
  await assertMantis(expired);
  await capture(expired, "06-mantis-login");
  const chat = await newPage(env.MANTIS_TEST_OWNER);
  await chat.goto(base + "/chatbot/", { waitUntil: "domcontentloaded" });
  await wait(chat.getByRole("button", { name: "Mantis 首页" }));
  await assertMantis(chat);
  await chat.waitForFunction(() => getComputedStyle(document.querySelector(".home-logo-stroke")).d?.includes("M 32 76"));
  await capture(chat, "07-mantis-chat");
  assert.deepEqual(errors, []);
  const finalRuns = await owner.request.get(base + "/api/runs?projectId=" + project);
  assert.deepEqual((await finalRuns.json()).map(run => run.id).sort(), runResponses.sort());
  console.log(JSON.stringify({ project, runner: env.MANTIS_TEST_RUNNER, run, failedRun, controlledRun, administrationSandbox,
    cursors: urls.slice(0, 3), artifact: new URL(artifactPath, base).pathname, requirementLifecycle: true }));
} finally {
  await browser.close();
}
