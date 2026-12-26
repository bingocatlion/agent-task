// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";

function loopback(value) {
  const url = new URL(value);
  assert.ok(["http:", "https:"].includes(url.protocol) && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname));
  return url.origin;
}
const env = process.env;
const api = loopback(env.MANTIS_TEST_EXECUTION_URL);
const peer = loopback(env.MANTIS_TEST_EXECUTION_PEER_URL);
assert.notEqual(api, peer);
const issue = env.MANTIS_TEST_EXECUTION_ISSUE;
const title = env.MANTIS_TEST_EXECUTION_ISSUE_TITLE;
const project = env.MANTIS_TEST_EXECUTION_PROJECT;
const runner = env.MANTIS_TEST_EXECUTION_RUNNER;
const proof = env.MANTIS_TEST_EXECUTION_PROOF;
assert.ok(issue && title && project && runner && proof && env.MANTIS_TEST_EXECUTION_WRITER && env.MANTIS_TEST_EXECUTION_VIEWER);
const issuePath = "/api/issues/" + encodeURIComponent(issue);
const dispatchPath = issuePath + "/dispatch";
const projectQuery = "?project=" + encodeURIComponent(project);
const issueHash = "#/issues/" + encodeURIComponent(issue) + projectQuery;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const pageErrors = [];
const button = (page, name) => page.getByRole("button", { name, exact: true });
const deleteLabel = "Delete requirement";
const resumeLabel = "Continue deletion";
let stage = "open-issue";

async function openIssue(page, origin) {
  await page.goto(origin + "/execution/" + issueHash, { waitUntil: "domcontentloaded" });
  await page.getByRole("heading", { name: title, exact: true }).waitFor();
}

async function newPage(cookie) {
  const context = await browser.newContext();
  await context.addCookies([api, peer].map(url => ({ name: "agentflow_user", value: cookie, url })));
  await context.addInitScript(path => {
    localStorage.setItem("loopforge.lang", "en");
    window.issueDeletionRequests = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && input.method === "DELETE") {
        const url = new URL(input.url);
        if (url.pathname === path) {
          window.issueDeletionRequests.push({ force: url.searchParams.get("force"), credentials: input.credentials, redirect: input.redirect });
        }
      }
      return send.call(this, input, options);
    };
  }, issuePath);
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => pageErrors.push(error.message));
  await openIssue(page, api);
  return page;
}

function responseFor(page, path, method) {
  return page.waitForResponse(reply => new URL(reply.url()).pathname === path && reply.request().method() === method);
}

function directDelete(page, origin, force) {
  return page.request.delete(origin + issuePath + (force ? "?force=true" : ""), { headers: { Origin: origin } });
}

async function waitForDeletionConfirmation(page) {
  const deadline = Date.now() + 12000;
  let busyReplies = 0;
  do {
    const reply = await directDelete(page, api, false);
    assert.equal(reply.status(), 409);
    const body = await reply.json();
    if (body.deletionRequiresForce === true) return busyReplies;
    // Approval and the Issue status can be visible before the Worker has
    // settled the exact Run and its non-cleanup Runner work.
    assert.equal(body.code, "issue_delete_busy");
    busyReplies++;
    await delay(250);
  } while (Date.now() < deadline);
  assert.fail("The original Run was still busy before deletion confirmation");
}

async function confirmDeletion(page, label, warning) {
  await button(page, label).click();
  const dialog = page.getByRole("dialog", { name: label, exact: true });
  await dialog.getByText(warning, { exact: true }).waitFor();
  const request = responseFor(page, issuePath, "DELETE");
  await button(dialog, "Confirm").click();
  const reply = await request;
  assert.equal(new URL(reply.url()).searchParams.get("force"), "true");
  assert.ok((await page.evaluate(() => window.issueDeletionRequests)).some(entry =>
    entry.force === "true" && entry.credentials === "same-origin" && entry.redirect === "error"),
  "The packaged frontend must issue the confirmed deletion through the Rust request binding");
  if (reply.status() === 202) {
    assert.deepEqual(await reply.json(), { deleting: true });
    await button(page, resumeLabel).waitFor();
    assert.equal(new URL(page.url()).hash, issueHash);
  } else {
    assert.equal(reply.status(), 204);
    await page.waitForURL(url => url.hash === "#/issues" + projectQuery);
  }
  return reply.status();
}

try {
  const [writer, viewer] = await Promise.all([
    newPage(env.MANTIS_TEST_EXECUTION_WRITER),
    newPage(env.MANTIS_TEST_EXECUTION_VIEWER),
  ]);
  stage = "authorize";
  const session = await writer.request.get(api + "/api/auth/current");
  assert.equal(session.status(), 200);
  assert.equal((await session.json()).issueDeletionEnabled, true);
  await viewer.getByText("No linked runs", { exact: true }).waitFor();
  assert.equal(await button(viewer, deleteLabel).count(), 0);
  assert.equal(await button(viewer, resumeLabel).count(), 0);
  assert.equal((await directDelete(viewer, api, true)).status(), 403);

  stage = "dispatch";
  await button(writer, "Start LOOP").click();
  const dispatch = writer.getByRole("dialog", { name: "Start LOOP", exact: true });
  await dispatch.getByRole("combobox", { name: "Runner", exact: true }).click();
  await writer.getByRole("option", { name: "startup-runner", exact: true }).click();
  const dispatched = responseFor(writer, dispatchPath, "POST");
  await button(dispatch, "Confirm").click();
  const receiptReply = await dispatched;
  assert.equal(receiptReply.status(), 201);
  const original = await receiptReply.json();
  const intent = receiptReply.request().postDataJSON();
  assert.ok(original.id && original.runId && original.issueId === issue);
  assert.deepEqual(intent, { runnerId: runner, rerun: false, dispatchKey: intent.dispatchKey });
  assert.match(intent.dispatchKey, /^web_[a-f0-9]{32}$/);
  const runPath = "/api/runs/" + encodeURIComponent(original.runId);
  const runHash = "#/runs/" + encodeURIComponent(original.runId) + projectQuery;
  await writer.waitForURL(url => url.hash === runHash);
  const node = name => writer.locator("article").filter({ has: writer.getByRole("heading", { name, exact: true }) });
  await node("Proof").getByText(proof, { exact: true }).waitFor();
  await node("Review").getByText("Awaiting approval", { exact: true }).waitFor();
  stage = "active-guard";
  const active = await directDelete(writer, api, true);
  assert.equal(active.status(), 409);
  assert.equal((await active.json()).code, "issue_delete_busy");

  stage = "approve";
  await button(node("Review"), "Approve node").click();
  const approval = writer.getByRole("dialog", { name: "Approve node", exact: true });
  await approval.getByLabel("Notes").fill("Reviewed the original native execution before confirming deletion");
  const approved = responseFor(writer, runPath + "/approve", "POST");
  await button(approval, "Confirm").click();
  assert.equal((await approved).status(), 200);
  await node("Review").getByText("Approved by startup-reviewer", { exact: true }).waitFor();
  stage = "settlement";
  await writer.waitForFunction(async path => {
    const response = await fetch(path);
    return response.ok && (await response.json()).issue?.status === "in_review";
  }, issuePath);
  await writer.waitForFunction(async ({ path, runID, taskID }) => {
    const response = await fetch(path);
    if (!response.ok) return false;
    const run = await response.json();
    return run.id === runID && run.status === "succeeded" && run.executionContext?.taskId === taskID;
  }, { path: runPath, runID: original.runId, taskID: original.id });
  await openIssue(writer, api);
  await writer.getByRole("table", { name: "Related runs", exact: true }).locator('a[href="' + runHash + '"]').waitFor();
  stage = "confirmation-guard";
  const confirmationBusyReplies = await waitForDeletionConfirmation(writer);

  stage = "confirm-delete";
  const firstStatus = await confirmDeletion(writer, deleteLabel, "This requirement and its settled run history will be permanently deleted.");
  let status = firstStatus;
  if (status === 202) {
    stage = "peer-authorization";
    await openIssue(writer, peer);
    await button(writer, resumeLabel).waitFor();
    await openIssue(viewer, peer);
    assert.equal(await button(viewer, resumeLabel).count(), 0);
    assert.equal((await directDelete(viewer, peer, true)).status(), 403);
    stage = "continue-delete";
    const deadline = Date.now() + 22000;
    while (status === 202 && Date.now() < deadline) {
      status = await confirmDeletion(writer, resumeLabel, "Continue the previously confirmed deletion.");
      if (status === 202) await delay(750);
    }
  }
  stage = "verify-deleted";
  assert.equal(status, 204, "The original Runner cleanup must complete before the Issue disappears");
  for (const path of [issuePath, runPath]) {
    assert.equal((await viewer.request.get(peer + path)).status(), 404);
  }
  assert.equal((await writer.request.post(peer + dispatchPath, { data: intent, headers: { Origin: peer } })).status(), 404);
  assert.equal((await directDelete(writer, peer, true)).status(), 204);
  assert.equal((await directDelete(viewer, peer, true)).status(), 403);
  stage = "check-page-errors";
  assert.deepEqual(pageErrors, []);
  console.log(JSON.stringify({ issue, taskId: original.id, runId: original.runId, active: 409, confirmation: 409,
    confirmationBusyReplies, firstStatus, deleted: status, viewerDelete: 403, sdkDelete: true, nativeProof: true }));
} catch (error) {
  const failure = error?.name === "TimeoutError" ? "timeout" :
    error?.name === "AssertionError" ? "assertion" : "other";
  console.error("issue_deletion_browser_stage=" + stage + ":" + failure);
  throw error;
} finally {
  await browser.close();
}
