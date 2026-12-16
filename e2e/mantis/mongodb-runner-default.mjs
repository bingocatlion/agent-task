// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome", headless: true });
const base = env.MANTIS_TEST_EXECUTION_URL;
const project = encodeURIComponent(env.MANTIS_TEST_EXECUTION_PROJECT);
const runner = "Standalone fixture runner";
try {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: env.MANTIS_TEST_EXECUTION_OWNER, url: base }]);
  await context.addInitScript(() => localStorage.setItem("loopforge.lang", "en"));
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  const admin = base + "/execution/#/admin/runners?project=" + project;
  await page.goto(admin);
  const runnerCell = () => page.getByRole("cell", { name: runner, exact: true });
  await runnerCell().waitFor();
  await page.getByRole("button", { name: "Set default machine", exact: true }).waitFor();

  await page.goto(base + "/execution/#/runs?project=" + project);
  await page.getByRole("button", { name: "Start run", exact: true }).click();
  const start = page.getByRole("dialog");
  const runnerSelect = start.getByRole("combobox", { name: "Runner", exact: true });
  await runnerSelect.filter({ hasText: runner }).waitFor();
  await runnerSelect.click();
  await page.getByRole("option", { name: "Project automatic assignment", exact: true }).click();
  await runnerSelect.filter({ hasText: "Project automatic assignment" }).waitFor();

  await page.route(url => url.pathname === "/api/runners/default", async route => {
    await route.fulfill({ status: 501, json: { error: "unsupported fixture route", code: "fixed_execution_unsupported" } });
  });
  await page.goto(admin);
  await runnerCell().waitFor();
  assert.equal(await page.getByRole("button", { name: "Set default machine", exact: true }).count(), 0);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ savedRunnerPreselected: true, explicitOverridePreserved: true, inventoryWorksWithoutPreferenceApi: true }));
} finally {
  await browser.close();
}
