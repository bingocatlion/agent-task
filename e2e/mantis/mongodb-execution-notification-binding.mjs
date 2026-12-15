// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });

async function claim() {
  const page = await browser.newPage();
  page.setDefaultTimeout(10000);
  await page.goto(env.MANTIS_TEST_BINDING_PAGE, { waitUntil: "domcontentloaded" });
  await page.locator("#login").click();
  await page.waitForURL("**/login.html?*");
  await page.locator("#loginForm input[name=login]").fill(env.MANTIS_TEST_BINDING_LOGIN);
  await page.locator("#loginForm input[name=password]").fill(env.MANTIS_TEST_BINDING_PASSWORD);
  await page.locator("#loginSubmit").click();
  await page.waitForURL("**/bot-bind.html");
  await page.locator("#account").getByText(env.MANTIS_TEST_BINDING_LOGIN, { exact: false }).waitFor();
  await page.locator("#claim").click();
  const command = await page.locator("#command").textContent();
  assert.match(command ?? "", /^\/bind [A-Za-z0-9_-]+$/);
  assert.equal(new URL(page.url()).hash, "");
  console.log(JSON.stringify({ status: "claimed", command }));
}

async function trial() {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: env.MANTIS_TEST_BINDING_OWNER, url: new URL(env.MANTIS_TEST_BINDING_TRIAL_PAGE).origin }]);
  await context.addInitScript(() => {
    localStorage.setItem("loopforge.lang", "en");
    window.testTrialRequests = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && new URL(input.url).pathname.endsWith("/targets/verify")) {
        window.testTrialRequests.push({ credentials: input.credentials, redirect: input.redirect });
      }
      return send.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  await page.goto(env.MANTIS_TEST_BINDING_TRIAL_PAGE, { waitUntil: "domcontentloaded" });
  await page.getByRole("button", { name: "Sessions", exact: true }).click();
  const table = page.getByRole("table", { name: "Sessions", exact: true });
  await table.getByRole("button", { name: "Send test notification", exact: true }).click();
  const response = page.waitForResponse(value => new URL(value.url()).pathname.endsWith("/targets/verify"));
  await page.getByRole("dialog").getByRole("button", { name: "Confirm", exact: true }).click();
  const reply = await response;
  assert.equal(reply.status(), 200);
  const target = await reply.json();
  assert.ok(target.verifiedAt);
  await table.getByRole("cell", { name: "Verified", exact: true }).waitFor();
  assert.deepEqual(await page.evaluate(() => window.testTrialRequests), [{ credentials: "same-origin", redirect: "error" }]);
  console.log(JSON.stringify({ requestId: new URL(reply.url()).searchParams.get("requestId"), target }));
}

try {
  if (env.MANTIS_TEST_BINDING_TRIAL_PAGE) await trial();
  else await claim();
} finally {
  await browser.close();
}
