// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
try {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: env.MANTIS_TEST_EXECUTION_OWNER, url: env.MANTIS_TEST_EXECUTION_URL }]);
  await context.addInitScript(() => {
    localStorage.setItem("loopforge.lang", "en");
    window.autoDispatch = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && input.method === "POST" && new URL(input.url).pathname === "/api/runs") {
        window.autoDispatch.push({ credentials: input.credentials, redirect: input.redirect });
      }
      return send.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const address = env.MANTIS_TEST_EXECUTION_URL;
  await page.goto(`${address}/execution/#/runs?project=${encodeURIComponent(env.MANTIS_TEST_EXECUTION_PROJECT)}`, { waitUntil: "domcontentloaded" });
  async function openDispatch() {
    await page.getByRole("button", { name: "Start run", exact: true }).click();
    const dialog = page.getByRole("dialog");
    await dialog.getByRole("combobox", { name: "LOOP" }).click();
    await page.getByRole("option", { name: "Automatic flow", exact: true }).click();
    await dialog.getByRole("combobox", { name: "Runner" }).click();
    await page.getByRole("option", { name: "Project automatic assignment", exact: true }).click();
    await dialog.getByLabel("Run input").fill("auto dispatch from MUI");
    return dialog;
  }
  let committed;
  let key;
  await page.route("**/api/runs", async route => {
    if (route.request().method() !== "POST" || committed) return route.continue();
    const request = route.request().postDataJSON();
    assert.equal(request.assignment, "auto");
    assert.equal(request.runnerId, undefined);
    assert.match(request.dispatchKey, /^web_[a-f0-9]{32}$/);
    const response = await route.fetch();
    assert.equal(response.status(), 201);
    committed = await response.json();
    key = request.dispatchKey;
    await route.abort("failed");
  });
  const first = await openDispatch();
  await first.getByRole("button", { name: "Start execution", exact: true }).click();
  await first.getByRole("alert").waitFor();
  assert.ok(committed?.id);
  await page.reload({ waitUntil: "domcontentloaded" });
  const retry = await openDispatch();
  const replay = page.waitForResponse(res => new URL(res.url()).pathname === "/api/runs" && res.request().method() === "POST");
  await retry.getByRole("button", { name: "Start execution", exact: true }).click();
  const reply = await replay;
  assert.equal(reply.status(), 201);
  assert.equal(reply.request().postDataJSON().dispatchKey, key);
  assert.equal((await reply.json()).id, committed.id);
  assert.deepEqual(await page.evaluate(() => window.autoDispatch), [{ credentials: "same-origin", redirect: "error" }]);
  console.log(JSON.stringify({ run: committed.id, dispatchKey: key, sdkRequest: true }));
} finally {
  await browser.close();
}
