// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const address = new URL(env.MANTIS_TEST_EXECUTION_URL);
assert.ok(["http:", "https:"].includes(address.protocol) && ["localhost", "127.0.0.1", "[::1]"].includes(address.hostname),
  "The MongoDB issue dispatch check requires an isolated loopback execution API");
const issue = env.MANTIS_TEST_EXECUTION_ISSUE;
const title = env.MANTIS_TEST_EXECUTION_ISSUE_TITLE;
const project = env.MANTIS_TEST_EXECUTION_PROJECT;
const workflow = env.MANTIS_TEST_EXECUTION_WORKFLOW;
const runner = env.MANTIS_TEST_EXECUTION_RUNNER;
const proof = env.MANTIS_TEST_EXECUTION_PROOF;
assert.ok(issue && title && project && workflow && runner && proof && env.MANTIS_TEST_EXECUTION_WRITER && env.MANTIS_TEST_EXECUTION_VIEWER,
  "Provide the isolated issue, workflow, native Runner, script proof and writer/viewer sessions");
const api = `/api/issues/${encodeURIComponent(issue)}`;
const dispatchPath = `${api}/dispatch`;
const listPath = `${api}/runs`;
const issueHash = `#/issues/${encodeURIComponent(issue)}?project=${encodeURIComponent(project)}`;
const issuePage = `${address.origin}/execution/${issueHash}`;
const runHash = run => `#/runs/${encodeURIComponent(run)}?project=${encodeURIComponent(project)}`;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const errors = [];

async function openPage(cookie) {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: address.origin }]);
  await context.addInitScript(({ dispatchPath, listPath }) => {
    localStorage.setItem("loopforge.lang", "en");
    window.issueBindings = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request) {
        const path = new URL(input.url).pathname;
        if (path === dispatchPath || path === listPath) {
          window.issueBindings.push({ path, method: input.method, credentials: input.credentials, redirect: input.redirect });
        }
      }
      return send.call(this, input, options);
    };
  }, { dispatchPath, listPath });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(issuePage, { waitUntil: "domcontentloaded" });
  await page.getByRole("heading", { name: title, exact: true }).waitFor();
  return page;
}

const startLoop = page => page.getByRole("button", { name: "Start LOOP", exact: true });
const associated = page => page.getByRole("table", { name: "Related runs", exact: true });
const sdkSent = (requests, path, method) => requests.some(entry => entry.path === path && entry.method === method &&
  entry.credentials === "same-origin" && entry.redirect === "error");

try {
  const viewer = await openPage(env.MANTIS_TEST_EXECUTION_VIEWER);
  await viewer.getByText("No linked runs", { exact: true }).waitFor();
  assert.equal(await startLoop(viewer).count(), 0);
  const writer = await openPage(env.MANTIS_TEST_EXECUTION_WRITER);
  await writer.getByText("No linked runs", { exact: true }).waitFor();
  assert.match(await writer.title(), /Mantis/);
  let committed;
  let initial;
  const loseFirstReply = async route => {
    if (route.request().method() !== "POST") return route.continue();
    const reply = await route.fetch({ maxRetries: 0 });
    assert.equal(reply.status(), 201);
    committed = await reply.json();
    initial = route.request().postDataJSON();
    await route.abort("failed");
  };
  await writer.route("**" + dispatchPath, loseFirstReply);
  await startLoop(writer).click();
  const first = writer.getByRole("dialog", { name: "Start LOOP", exact: true });
  await first.getByRole("combobox", { name: "Runner", exact: true }).click();
  await writer.getByRole("option", { name: "startup-runner", exact: true }).click();
  await first.getByRole("button", { name: "Confirm", exact: true }).click();
  await first.getByRole("alert").waitFor();
  assert.ok(committed?.id && committed.runId && committed.issueId === issue && committed.workflowId === workflow);
  assert.equal(committed.dispatchMode, "primary");
  assert.match(initial.dispatchKey, /^web_[a-f0-9]{32}$/);
  assert.deepEqual(initial, { runnerId: runner, rerun: false, dispatchKey: initial.dispatchKey });
  assert.ok(sdkSent(await writer.evaluate(() => window.issueBindings), dispatchPath, "POST"));
  await writer.unroute("**" + dispatchPath, loseFirstReply);

  await writer.reload({ waitUntil: "domcontentloaded" });
  // The active original run is already visible on reload. The stored intent
  // must still resubmit primary even though the requirement now has history.
  await associated(writer).locator(`a[href="${runHash(committed.runId)}"]`).waitFor();
  await startLoop(writer).click();
  const second = writer.getByRole("dialog", { name: "Start LOOP", exact: true });
  await second.getByText("Recover the previous dispatch receipt.", { exact: true }).waitFor();
  const replay = writer.waitForResponse(reply => new URL(reply.url()).pathname === dispatchPath && reply.request().method() === "POST");
  await second.getByRole("button", { name: "Confirm", exact: true }).click();
  const reply = await replay;
  assert.equal(reply.status(), 201);
  assert.deepEqual(reply.request().postDataJSON(), initial);
  const recovered = await reply.json();
  assert.equal(recovered.id, committed.id);
  assert.equal(recovered.runId, committed.runId);
  assert.equal(recovered.dispatchMode, "primary");
  const bindings = await writer.evaluate(() => window.issueBindings);
  assert.ok(sdkSent(bindings, dispatchPath, "POST") && sdkSent(bindings, listPath, "GET"));
  await writer.waitForURL(url => url.hash === runHash(committed.runId));

  await viewer.reload({ waitUntil: "domcontentloaded" });
  const link = associated(viewer).locator(`a[href="${runHash(committed.runId)}"]`);
  await link.waitFor();
  assert.equal(await associated(viewer).getByRole("link").count(), 1);
  assert.equal(await startLoop(viewer).count(), 0);
  await link.click();
  await viewer.waitForURL(url => url.hash === runHash(committed.runId));
  const script = viewer.locator("article").filter({ has: viewer.getByRole("heading", { name: "Proof", exact: true }) });
  await script.getByText(proof, { exact: true }).waitFor({ timeout: 20000 });
  await script.getByText("Attempt 1", { exact: true }).waitFor();
  const gate = page => page.locator("article").filter({ has: page.getByRole("heading", { name: "Review", exact: true }) });
  await gate(viewer).getByText("Awaiting approval", { exact: true }).waitFor();
  assert.equal(await gate(viewer).getByRole("button", { name: "Approve node", exact: true }).count(), 0);
  await viewer.getByRole("link", { name: "Related requirement", exact: true }).click();
  await viewer.waitForURL(url => url.hash === issueHash);
  await viewer.getByRole("heading", { name: title, exact: true }).waitFor();

  await gate(writer).getByRole("button", { name: "Approve node", exact: true }).click();
  const approval = writer.getByRole("dialog", { name: "Approve node", exact: true });
  const notes = "Reviewed the original requirement execution on its chosen Runner";
  await approval.getByLabel("Notes").fill(notes);
  const approvalPath = `/api/runs/${encodeURIComponent(committed.runId)}/approve`;
  const approvalReply = writer.waitForResponse(response => new URL(response.url()).pathname === approvalPath && response.request().method() === "POST");
  await approval.getByRole("button", { name: "Confirm", exact: true }).click();
  const approved = await approvalReply;
  assert.equal(approved.status(), 200);
  const decision = approved.request().postDataJSON();
  assert.equal(decision.nodeId, "gate");
  assert.equal(decision.context, notes);
  assert.equal(decision.expected.attempt, 1);
  await gate(writer).getByText("Approved by startup-reviewer", { exact: true }).waitFor();
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ issue, taskId: committed.id, runId: committed.runId, runner, firstStatus: 201,
    replayStatus: reply.status(), approvalStatus: approved.status(), originalMode: initial.rerun ? "rerun" : "primary", matchingKey: true,
    viewerCanDispatch: false, viewerCanApprove: false, associatedRunNavigation: true, nativeProof: true, sdkRequest: true }));
} finally {
  await browser.close();
}
