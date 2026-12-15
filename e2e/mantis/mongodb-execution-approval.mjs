// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const address = env.MANTIS_TEST_EXECUTION_URL;
const runID = env.MANTIS_TEST_EXECUTION_RUN;
const parentID = env.MANTIS_TEST_EXECUTION_PARENT;
const target = id => `${address}/execution/#/runs/${encodeURIComponent(id)}?project=${encodeURIComponent(env.MANTIS_TEST_EXECUTION_PROJECT)}`;
const errors = [];

async function openRun(cookie) {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: address }]);
  await context.addInitScript(() => {
    localStorage.setItem("loopforge.lang", "en");
    window.testApprovalRequests = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && input.method === "POST" &&
          (new URL(input.url).pathname.endsWith("/approve") || new URL(input.url).pathname === "/api/runs")) {
        window.testApprovalRequests.push({ method: input.method, credentials: input.credentials, redirect: input.redirect });
      }
      return send.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(target(parentID || runID), { waitUntil: "domcontentloaded" });
  if (parentID) {
    const child = page.getByRole("link", { name: "Open child workflow run" });
    await child.click();
    await page.waitForURL(url => url.hash.startsWith(`#/runs/${encodeURIComponent(runID)}?`));
    await page.getByRole("link", { name: "Back to parent workflow node" }).click();
    await page.waitForURL(url => url.hash.startsWith(`#/runs/${encodeURIComponent(parentID)}?`) &&
      new URLSearchParams(url.hash.split("?")[1]).get("node") === "delegate");
    await child.click();
    await page.waitForURL(url => url.hash.startsWith(`#/runs/${encodeURIComponent(runID)}?`));
  }
  assert.match(await page.title(), /Mantis/);
  const gate = page.locator("article").filter({ has: page.getByRole("heading", { name: "Review", exact: true }) });
  await gate.getByText("Awaiting approval", { exact: true }).waitFor();
  return { page, gate };
}

async function checkFixedDispatchReplay(page) {
  await page.goto(`${address}/execution/#/runs?project=${encodeURIComponent(env.MANTIS_TEST_EXECUTION_PROJECT)}`);
  async function openStart() {
    await page.getByRole("button", { name: "Start run", exact: true }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByRole("combobox", { name: "LOOP" }).click();
    await page.getByRole("option", { name: "Startup flow", exact: true }).click();
    await dialog.getByRole("combobox", { name: "Runner" }).click();
    assert.equal(await page.getByRole("option", { name: "Automatic assignment", exact: true }).count(), 0);
    await page.getByRole("option", { name: "startup-runner", exact: true }).click();
    await dialog.getByLabel("Run input").fill("verify the same dispatch after a missing response");
    return dialog;
  }
  let committed;
  let firstKey;
  await page.route("**/api/runs", async route => {
    if (route.request().method() !== "POST" || committed) return route.continue();
    const reply = await route.fetch();
    assert.equal(reply.status(), 201);
    committed = await reply.json();
    firstKey = route.request().postDataJSON().dispatchKey;
    await route.abort("failed");
  });
  const first = await openStart();
  await first.getByRole("button", { name: "Start execution", exact: true }).click();
  await first.getByRole("alert").waitFor();
  assert.ok(committed?.id && committed.id !== runID);
  assert.match(firstKey, /^web_[a-f0-9]{32}$/);
  await page.reload({ waitUntil: "domcontentloaded" });
  const second = await openStart();
  const replay = page.waitForResponse(res => new URL(res.url()).pathname === "/api/runs" && res.request().method() === "POST");
  await second.getByRole("button", { name: "Start execution", exact: true }).click();
  const reply = await replay;
  assert.equal(reply.status(), 201);
  assert.equal(reply.request().postDataJSON().dispatchKey, firstKey);
  assert.equal((await reply.json()).id, committed.id);
  assert.deepEqual(await page.evaluate(() => window.testApprovalRequests), [
    { method: "POST", credentials: "same-origin", redirect: "error" },
  ]);
}

try {
  const viewer = await openRun(env.MANTIS_TEST_EXECUTION_VIEWER);
  assert.equal(await viewer.gate.getByRole("button", { name: "Approve node" }).count(), 0);
  const reviewer = await openRun(env.MANTIS_TEST_EXECUTION_REVIEWER);
  await reviewer.gate.getByRole("button", { name: "Approve node" }).click();
  const dialog = reviewer.page.getByRole("dialog");
  await dialog.getByLabel("Notes").fill("reviewed across execution processes");
  const response = reviewer.page.waitForResponse(res => new URL(res.url()).pathname === `/api/runs/${runID}/approve` && res.request().method() === "POST");
  await dialog.getByRole("button", { name: "Confirm", exact: true }).click();
  const approved = await response;
  assert.equal(approved.status(), 200);
  assert.equal(approved.request().postDataJSON().nodeId, "gate");
  await reviewer.gate.getByText("Approved by startup-reviewer", { exact: true }).waitFor();
  assert.deepEqual(await reviewer.page.evaluate(() => window.testApprovalRequests), [
    { method: "POST", credentials: "same-origin", redirect: "error" },
  ]);
  const directDispatchReplay = env.MANTIS_TEST_EXECUTION_SKIP_REPLAY !== "1";
  if (directDispatchReplay) await checkFixedDispatchReplay(reviewer.page);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ run: runID, approval: 200, viewerCanApprove: false, sdkRequest: true, directDispatchReplay,
    ...(parentID ? { parent: parentID, childNavigation: true } : {}) }));
} finally {
  await browser.close();
}
