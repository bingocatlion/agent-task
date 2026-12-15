// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const address = new URL(env.MANTIS_TEST_EXECUTION_URL);
assert.ok(["http:", "https:"].includes(address.protocol) && ["localhost", "127.0.0.1", "[::1]"].includes(address.hostname),
  "The MongoDB rework check requires an isolated loopback execution API");
const runID = env.MANTIS_TEST_EXECUTION_RUN;
const project = env.MANTIS_TEST_EXECUTION_PROJECT;
const gateID = env.MANTIS_TEST_EXECUTION_GATE || "gate";
assert.ok(runID && project && env.MANTIS_TEST_EXECUTION_REVIEWER && env.MANTIS_TEST_EXECUTION_VIEWER,
  "Provide the original waiting run, project, reviewer session and viewer session");
const api = `/api/runs/${encodeURIComponent(runID)}`;
const runPage = `${address.origin}/execution/#/runs/${encodeURIComponent(runID)}?project=${encodeURIComponent(project)}`;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const errors = [];

async function openPage(cookie) {
  const context = await browser.newContext();
  await context.addCookies([{ name: "agentflow_user", value: cookie, url: address.origin }]);
  await context.addInitScript(() => {
    localStorage.setItem("loopforge.lang", "en");
    window.reworkTestBindings = [];
    const send = window.fetch;
    window.fetch = function (input, options) {
      if (input instanceof Request && /\/api\/runs\/[^/]+\/(control|reject)$/.test(new URL(input.url).pathname)) {
        window.reworkTestBindings.push({ method: input.method, credentials: input.credentials, redirect: input.redirect });
      }
      return send.call(this, input, options);
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", error => errors.push(error.message));
  return page;
}

async function currentRun(page) {
  const response = await page.request.get(address.origin + api);
  assert.equal(response.status(), 200);
  return response.json();
}

try {
  const reviewer = await openPage(env.MANTIS_TEST_EXECUTION_REVIEWER);
  const original = await currentRun(reviewer);
  assert.equal(original.status, "waiting");
  assert.equal(original.admissionState, "held");
  assert.ok(!original.executionContext.parentRunId && !original.executionContext.workspaceRunId,
    "Fixture must own its Runner admission and workspace");
  const currentGate = original.nodes[gateID];
  const definition = original.workflowSnapshot.nodes.find(node => node.id === gateID);
  const target = definition?.rejectTo;
  assert.ok(target && definition.type === "approval" && currentGate?.status === "waiting_approval");
  assert.ok(original.executionContext.executionRunnerId, "Fixture must have an original Runner");
  assert.match(original.nodes[target].output, /rework-original-workspace=seeded/);
  const gate = page => page.locator("article").filter({ has: page.getByRole("heading", { name: definition.name || gateID, exact: true }) });
  const reject = page => gate(page).getByRole("button", { name: "Reject node", exact: true });

  const viewer = await openPage(env.MANTIS_TEST_EXECUTION_VIEWER);
  await viewer.goto(runPage, { waitUntil: "domcontentloaded" });
  await gate(viewer).getByText("Awaiting approval", { exact: true }).waitFor();
  assert.equal(await reject(viewer).count(), 0);

  const controlPath = api + "/control";
  const controls = reply => new URL(reply.url()).pathname === controlPath && reply.request().method() === "GET";
  const withoutRework = async route => {
    const response = await route.fetch();
    assert.equal(response.status(), 200);
    const control = await response.json();
    assert.ok(control.allowedActions.includes("runs_reject"), "Fixture must advertise real MongoDB rework");
    await route.fulfill({ response, json: { ...control, allowedActions: control.allowedActions.filter(action => action !== "runs_reject") } });
  };
  await reviewer.route("**" + controlPath, withoutRework);
  const disabled = reviewer.waitForResponse(controls);
  await reviewer.goto(runPage, { waitUntil: "domcontentloaded" });
  await disabled;
  await gate(reviewer).getByRole("button", { name: "Approve node", exact: true }).waitFor();
  assert.equal(await reject(reviewer).count(), 0);
  await reviewer.unroute("**" + controlPath, withoutRework);

  const enabled = reviewer.waitForResponse(controls);
  await reviewer.reload({ waitUntil: "domcontentloaded" });
  assert.ok((await (await enabled).json()).allowedActions.includes("runs_reject"));
  await reject(reviewer).click();
  const dialog = reviewer.getByRole("dialog", { name: "Reject node" });
  const reason = "Rework on the original Runner workspace";
  await dialog.getByLabel("Rejection reason").fill(reason);
  const response = reviewer.waitForResponse(reply =>
    new URL(reply.url()).pathname === api + "/reject" && reply.request().method() === "POST");
  await dialog.getByRole("button", { name: "Confirm", exact: true }).click();
  const rejected = await response;
  assert.equal(rejected.status(), 200);
  assert.deepEqual(rejected.request().postDataJSON(), {
    nodeId: gateID, targetId: target, reason,
    expected: { status: currentGate.status, attempt: currentGate.attempt, reworkCount: currentGate.reworkCount ?? 0 },
  });
  const bindings = await reviewer.evaluate(() => window.reworkTestBindings);
  for (const method of ["GET", "POST"]) {
    assert.ok(bindings.some(binding => binding.method === method && binding.credentials === "same-origin" && binding.redirect === "error"));
  }

  await gate(reviewer).getByText(`Attempt ${currentGate.attempt + 1}`, { exact: true }).waitFor({ timeout: 30000 });
  await gate(reviewer).getByText("Awaiting approval", { exact: true }).waitFor();
  const updated = await currentRun(reviewer);
  assert.equal(updated.id, original.id);
  for (const field of ["executionRunnerId", "workspaceRunId", "runnerWorkspaceLayout"]) {
    assert.equal(updated.executionContext[field], original.executionContext[field]);
  }
  assert.equal(updated.nodes[target].reworkCount, (original.nodes[target].reworkCount ?? 0) + 1);
  assert.match(updated.nodes[target].output, /rework-original-workspace=yes/);
  const decisions = (updated.artifacts ?? []).filter(artifact =>
    artifact.nodeId === gateID && artifact.attempt === currentGate.attempt && artifact.name === "decision");
  assert.equal(decisions.length, 1);
  const artifact = await reviewer.request.get(address.origin + api + "/artifacts/" + encodeURIComponent(decisions[0].id));
  assert.equal(artifact.status(), 200);
  assert.ok((await artifact.text()).includes(reason), "The original attempt's rejection artifact retained the submitted reason");
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ run: runID, rework: 200, originalAttempt: currentGate.attempt, resumedAttempt: updated.nodes[gateID].attempt,
    viewerCanReject: false, absentCapabilityHidesAction: true, sdkRequest: true }));
} finally {
  await browser.close();
}
