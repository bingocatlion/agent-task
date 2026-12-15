// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const address = new URL(env.MANTIS_TEST_EXECUTION_URL);
assert.ok(["http:", "https:"].includes(address.protocol) && ["localhost", "127.0.0.1", "[::1]"].includes(address.hostname),
  "The MongoDB issue closure check requires an isolated loopback execution API");
const issue = env.MANTIS_TEST_EXECUTION_ISSUE;
const title = env.MANTIS_TEST_EXECUTION_ISSUE_TITLE;
const project = env.MANTIS_TEST_EXECUTION_PROJECT;
const run = env.MANTIS_TEST_EXECUTION_RUN;
const task = env.MANTIS_TEST_EXECUTION_TASK;
const runner = env.MANTIS_TEST_EXECUTION_RUNNER;
const proof = env.MANTIS_TEST_EXECUTION_PROOF;
assert.ok(issue && title && project && run && task && runner && proof && env.MANTIS_TEST_EXECUTION_WRITER && env.MANTIS_TEST_EXECUTION_VIEWER,
  "Provide the settled native issue execution and writer/viewer sessions");
const issuePath = `/api/issues/${encodeURIComponent(issue)}`;
const runPath = `/api/runs/${encodeURIComponent(run)}`;
const projectQuery = `?project=${encodeURIComponent(project)}`;
const issuePage = `${address.origin}/execution/#/issues/${encodeURIComponent(issue)}${projectQuery}`;
const runHash = `#/runs/${encodeURIComponent(run)}${projectQuery}`;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const errors = [];

async function openIssue(cookie) {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: address.origin }]);
  await context.addInitScript(paths => {
    localStorage.setItem("loopforge.lang", "en");
    window.issueClosureRequests = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && input.method === "POST" && paths.includes(new URL(input.url).pathname)) {
        window.issueClosureRequests.push({ path: new URL(input.url).pathname, credentials: input.credentials, redirect: input.redirect });
      }
      return send.call(this, input, options);
    };
  }, [issuePath + "/close", issuePath + "/reopen"]);
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(issuePage, { waitUntil: "domcontentloaded" });
  await issueHeading(page).waitFor();
  await originalRunLink(page).waitFor();
  return page;
}

const issueHeading = page => page.getByRole("heading", { name: title, exact: true });
const originalRunLink = page => page.getByRole("table", { name: "Related runs", exact: true }).locator(`a[href="${runHash}"]`);
const closeLabel = "Close requirement";
const reopenLabel = "Reopen";
const actionButton = (page, name) => page.getByRole("button", { name, exact: true });

async function get(page, path) {
  const response = await page.request.get(address.origin + path);
  assert.equal(response.status(), 200);
  return response.json();
}

async function changeIssue(page, action, label) {
  await actionButton(page, label).click();
  const dialog = page.getByRole("dialog", { name: label, exact: true });
  const path = `${issuePath}/${action}`;
  const response = page.waitForResponse(reply => new URL(reply.url()).pathname === path && reply.request().method() === "POST");
  await dialog.getByRole("button", { name: "Confirm", exact: true }).click();
  const reply = await response;
  assert.equal(reply.status(), 200);
  const result = await reply.json();
  assert.equal(result.id, issue);
  assert.equal(result.latestTaskId, task);
  return result;
}

async function verifyViewer(page, status) {
  await page.reload({ waitUntil: "domcontentloaded" });
  await issueHeading(page).waitFor();
  await originalRunLink(page).waitFor();
  assert.equal((await get(page, issuePath)).issue.status, status);
  for (const action of [closeLabel, reopenLabel, "Delete requirement", "Start LOOP"]) {
    assert.equal(await actionButton(page, action).count(), 0);
  }
}

try {
  const writer = await openIssue(env.MANTIS_TEST_EXECUTION_WRITER);
  const viewer = await openIssue(env.MANTIS_TEST_EXECUTION_VIEWER);
  const session = await get(writer, "/api/auth/current");
  assert.equal(session.issueClosureEnabled, true);
  assert.ok(session.user?.id > 0);
  const before = await get(viewer, runPath);
  assert.equal(before.id, run);
  assert.equal(before.status, "succeeded");
  assert.equal(before.executionContext?.taskId, task);
  assert.equal(before.executionContext?.executionRunnerId, runner);
  assert.equal(before.nodes?.gate?.approval?.userId, session.user.id);
  assert.ok(before.nodes?.proof?.output?.includes(proof));
  await verifyViewer(viewer, "in_review");
  assert.equal(await actionButton(writer, "Delete requirement").count(), session.issueDeletionEnabled ? 1 : 0);
  assert.equal(await actionButton(writer, reopenLabel).count(), 0);
  const denied = await viewer.request.post(address.origin + issuePath + "/close", { headers: { Origin: address.origin } });
  assert.equal(denied.status(), 403);

  const closed = await changeIssue(writer, "close", closeLabel);
  assert.equal(closed.status, "closed");
  assert.equal(closed.closeSource, "manual");
  assert.equal(closed.automationState, "ignored");
  assert.equal(closed.closureAllowed, false);
  assert.equal(closed.reopenAllowed, true);
  await actionButton(writer, reopenLabel).waitFor();
  assert.equal(await actionButton(writer, closeLabel).count(), 0);
  assert.equal(await actionButton(writer, "Start LOOP").count(), 0);
  await originalRunLink(writer).waitFor();
  await verifyViewer(viewer, "closed");

  const reopened = await changeIssue(writer, "reopen", reopenLabel);
  assert.equal(reopened.status, "todo");
  assert.ok(!reopened.closeSource);
  assert.equal(reopened.automationState, "eligible");
  assert.equal(reopened.closureAllowed, true);
  assert.ok(!reopened.reopenAllowed);
  await actionButton(writer, closeLabel).waitFor();
  assert.equal(await actionButton(writer, reopenLabel).count(), 0);
  await originalRunLink(writer).waitFor();
  await verifyViewer(viewer, "todo");
  const visible = (await get(viewer, issuePath)).issue;
  assert.equal(visible.id, issue);
  assert.equal(visible.latestTaskId, task);
  assert.deepEqual(visible.operations.filter(entry => ["close", "reopen"].includes(entry.action))
    .map(({ action, actorUserId }) => ({ action, actorUserId })), [
    { action: "close", actorUserId: session.user.id }, { action: "reopen", actorUserId: session.user.id },
  ]);
  assert.deepEqual(await writer.evaluate(() => window.issueClosureRequests), [
    { path: issuePath + "/close", credentials: "same-origin", redirect: "error" },
    { path: issuePath + "/reopen", credentials: "same-origin", redirect: "error" },
  ]);
  const after = await get(viewer, runPath);
  assert.equal(after.id, before.id);
  assert.equal(after.status, before.status);
  assert.deepEqual(after.executionContext, before.executionContext);
  assert.deepEqual(after.nodes?.gate?.approval, before.nodes?.gate?.approval);
  assert.equal(after.nodes?.proof?.output, before.nodes?.proof?.output);
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ issue, runId: run, taskId: task, closed: 200, reopened: 200,
    viewerClose: denied.status(), viewerActionsHidden: true, originalRunPreserved: true, sdkRequests: true }));
} finally {
  await browser.close();
}
