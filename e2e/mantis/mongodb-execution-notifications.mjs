// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const address = env.MANTIS_TEST_EXECUTION_URL;
const runID = env.MANTIS_TEST_EXECUTION_RUN;
const query = `?project=${encodeURIComponent(env.MANTIS_TEST_EXECUTION_PROJECT)}`;
const errors = [];

async function open(cookie, route) {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: address }]);
  await context.addInitScript(() => {
    localStorage.setItem("loopforge.lang", "en");
    window.notificationListRequests = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && new URL(input.url).pathname.endsWith("/api/notification-deliveries")) {
        window.notificationListRequests.push({
          method: input.method, credentials: input.credentials, redirect: input.redirect,
        });
      }
      return send.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(`${address}/execution/#/${route}${query}`, { waitUntil: "domcontentloaded" });
  return page;
}

try {
  const viewer = await open(env.MANTIS_TEST_EXECUTION_VIEWER, "admin/bots");
  const table = viewer.getByRole("table", { name: "Workflow notifications" });
  await table.getByRole("row").filter({ hasText: "waiting" }).getByText("sent", { exact: true }).waitFor();
  await table.getByRole("row").filter({ hasText: "succeeded" }).getByText("sent", { exact: true }).waitFor();
  assert.equal(await table.getByRole("row").count(), 3);
  assert.equal(await viewer.getByRole("button", { name: "Create bot" }).count(), 0);
  assert.equal(await table.getByRole("button", { name: /Retry|Confirm receipt/ }).count(), 0);
  const href = await table.getByRole("link", { name: "Run", exact: true }).first().getAttribute("href");
  assert.equal(href, `#/runs/${encodeURIComponent(runID)}${query}`);
  assert.deepEqual((await viewer.evaluate(() => window.notificationListRequests))[0], {
    method: "GET", credentials: "same-origin", redirect: "error",
  });
  const owner = await open(env.MANTIS_TEST_EXECUTION_OWNER, `workflows/${encodeURIComponent(env.MANTIS_TEST_EXECUTION_WORKFLOW)}`);
  await owner.getByRole("combobox", { name: "Workflow notification" }).getByText("Fixture DingTalk", { exact: true }).waitFor();
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ run: runID, historyRows: 2, viewerActions: 0, sdkRequest: true, workflowBot: "Fixture DingTalk" }));
} finally {
  await browser.close();
}
