// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const base = env.PORTAL_BASE;
const mount = new URL(base).pathname;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });

try {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(14000);
  const pageErrors = [];
  const paths = new Set();
  page.on("pageerror", error => pageErrors.push(error.message));
  page.on("request", request => {
    const url = new URL(request.url());
    if (url.origin === new URL(base).origin) paths.add(url.pathname);
  });
  const connectHub = async () => {
    await page.getByLabel("访问 Token").fill(env.PORTAL_HUB_TOKEN);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("combobox", { name: "项目", exact: true }).waitFor();
  };
  const goExecution = () => page.getByRole("navigation").getByRole("link", { name: "Execution", exact: true }).click();
  const selectProject = async id => {
    await page.getByRole("combobox", { name: "项目", exact: true }).click();
    await page.getByRole("option", { name: id, exact: true }).click();
  };
  const openRun = async (id, name) => {
    await page.getByRole("link", { name: `${name} workflow`, exact: true }).click();
    await page.getByRole("heading", { name: `${name} manual gate`, exact: true }).waitFor();
    assert.equal(new URL(page.url()).pathname, mount);
    assert.match(new URL(page.url()).hash, new RegExp("/runs/" + id + "\\?"));
    assert.equal(new URLSearchParams(new URL(page.url()).hash.split("?")[1]).get("site"), env.PORTAL_EXECUTION_ADDRESS);
  };
  const expectTheme = () => page.waitForFunction(() =>
    document.documentElement.lang === "en" && document.documentElement.dataset.mantisSkin === "ocean" &&
    document.documentElement.style.colorScheme === "dark");

  await page.goto(base);
  await connectHub();
  await page.getByRole("combobox", { name: "语言" }).click();
  await page.getByRole("option", { name: "English" }).click();
  await page.getByRole("button", { name: "Appearance" }).click();
  await page.getByRole("button", { name: "Dark", exact: true }).click();
  await page.getByRole("button", { name: "Ocean", exact: true }).click();
  await page.getByRole("button", { name: "Done" }).click();
  await expectTheme();
  await page.getByText("portal-first Hub task", { exact: true }).waitFor();
  await goExecution();
  await page.getByLabel("Execution account").fill("portal-execution-user");
  await page.getByLabel("Password").fill(env.PORTAL_EXECUTION_PASSWORD);
  const login = page.waitForResponse(reply => reply.url() === base + "api/auth/password" && reply.request().method() === "POST");
  await page.getByRole("button", { name: "Sign in", exact: true }).click();
  const signedIn = await login;
  assert.equal(signedIn.status(), 200, await signedIn.text());
  await openRun(env.PORTAL_FIRST_RUN, "portal-first");
  await expectTheme();
  assert.equal(await page.getByRole("navigation", { name: "Product navigation" }).count(), 1);
  const cookie = (await context.cookies()).find(cookie => cookie.name === "agentflow_user");
  assert.ok(cookie?.httpOnly);
  assert.equal(cookie.path, mount);

  const firstDeepLink = page.url();
  await page.getByRole("tab", { name: "Logs", exact: true }).click();
  const logs = page.getByRole("link", { name: "Download all logs" });
  const logsURL = new URL(await logs.getAttribute("href"), base);
  assert.equal(logsURL.pathname, mount + "api/runs/" + env.PORTAL_FIRST_RUN + "/logs.txt");
  const downloaded = await page.request.get(logsURL.href);
  assert.equal(downloaded.status(), 200);
  assert.match(await downloaded.text(), /^# Mantis worker logs/);
  await selectProject("portal-second");
  await openRun(env.PORTAL_SECOND_RUN, "portal-second");
  await expectTheme();
  await page.reload({ waitUntil: "domcontentloaded" });
  await connectHub();
  await page.getByRole("heading", { name: "portal-second manual gate", exact: true }).waitFor();
  await expectTheme();
  assert.equal(await page.getByRole("combobox", { name: "项目", exact: true }).innerText(), "portal-second");
  await page.getByRole("button", { name: "Hub task board", exact: true }).click();
  await page.getByText("portal-second Hub task", { exact: true }).waitFor();
  await page.goBack();
  await page.getByRole("heading", { name: "portal-second manual gate", exact: true }).waitFor();
  await page.goto(firstDeepLink);
  await page.getByRole("heading", { name: "portal-first manual gate", exact: true }).waitFor();
  assert.equal(await page.getByRole("combobox", { name: "项目", exact: true }).innerText(), "portal-first");

  assert.ok(paths.has(mount + "api/hub/v1/board-bootstrap"));
  assert.ok(paths.has(mount + "api/auth/password"));
  assert.ok(paths.has(mount + "api/runs/" + env.PORTAL_SECOND_RUN));
  assert.ok(paths.has(mount + "api/runs/" + env.PORTAL_SECOND_RUN + "/stream"));
  assert.equal([...paths].filter(path => !path.startsWith(mount)).length, 0);
  assert.deepEqual(pageErrors, []);
  console.log(JSON.stringify({ mount, firstRun: env.PORTAL_FIRST_RUN, secondRun: env.PORTAL_SECOND_RUN,
    sharedTheme: "dark/ocean/en", refreshedProject: "portal-second", backRestoredRun: true,
    executionCookiePath: cookie.path, sseAndDownloadUsePrefix: true, allRequestsScoped: true }));
} finally {
  await browser.close();
}
