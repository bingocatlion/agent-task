// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";

const proof = JSON.parse(process.env.PORTAL_CODEX_FIXTURE);
const { base, foreignBase, project, task, runner, accounts, reviewer, desktopTask, offline, gateName, title, worker, revoke } = proof;
const origin = new URL(base).origin;
const hub = entry => entry + "api/mantis-portal/hub/" + project + "/api/hub/v1/";
const taskPath = hub(base) + "projects/" + project + "/tasks/" + task;
const board = "#/hub/tasks?" + new URLSearchParams({ hubProject: project });
const { chromium } = await import(pathToFileURL(process.env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });

async function json(response, status = 200) {
  assert.equal(response.status(), status, `${response.url()} returned ${response.status()}: ${await response.text()}`);
  return response.json();
}

const browserErrors = [];
async function signIn(role, entry = base) {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(18000);
  page.on("pageerror", error => browserErrors.push(error.message));
  await page.goto(entry + board);
  await page.getByLabel("执行账号").fill(accounts[role].login);
  await page.getByLabel("密码").fill(accounts[role].password);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByRole("button", { name: "退出", exact: true }).waitFor();
  assert.ok((await context.cookies()).some(cookie => cookie.name === "agentflow_user" && cookie.httpOnly));
  return page;
}

const execute = (page, route, data) => page.request.post(route, { headers: { Origin: origin }, data });

try {
  const member = await signIn("member");
  assert.equal((await json(await member.request.get(hub(base) + "whoami"))).scope, "write");
  const plans = await json(await member.request.get(hub(base) + "projects/" + project + "/plans"));
  assert.ok(plans.some(plan => plan.change === "team-codex" && plan.task_count === 2));
  const overview = "#/execution/runs?" + new URLSearchParams({ hubProject: project, project, site: proof.execution });
  await member.goto(base + overview);
  await member.getByRole("button", { name: "Hub 任务看板" }).click().catch(async error => {
    const bindings = await member.request.get(hub(base) + "projects/" + project + "/execution-projects");
    throw new Error(`Execution workspace at ${member.url()} (bindings ${bindings.status()}): ${(await member.locator("body").innerText()).slice(0, 2000)}. ${browserErrors.join(" | ")}`, { cause: error });
  });
  await member.getByRole("button", { name: /查看 .*Verify 19 \+ 23/ }).click();
  const submitted = member.waitForResponse(response => response.url() === hub(base) + "dispatches/submit");
  await member.getByRole("button", { name: "派发此任务" }).click();
  const submitReply = await submitted;
  const dispatch = await json(submitReply);
  assert.equal(dispatch.task_id, task);
  const request = submitReply.request().postDataJSON().request_id;
  assert.ok(request && dispatch.run_id);
  const runPath = base + "api/runs/" + dispatch.run_id;
  await member.getByRole("button", { name: "查看运行 " + dispatch.run_id }).click();
  const runLink = member.url();
  assert.equal(new URLSearchParams(new URL(runLink).hash.split("?")[1]).get("receipt"), request);

  const gate = member.getByRole("article").filter({ has: member.getByRole("heading", { name: gateName }) });
  try {
    await gate.getByRole("button", { name: "批准节点", exact: true }).waitFor({ timeout: 125000 });
  } catch (error) {
    const stopped = await json(await member.request.get(runPath));
    throw new Error(`Runner workflow did not reach the gate (worker: ${worker}, work status: ${stopped.nodes?.work?.status ?? "missing"})`, { cause: error });
  }
  const waiting = await json(await member.request.get(runPath));
  assert.equal(waiting.executionContext.executionRunnerId, runner);
  assert.equal(waiting.nodes.work.status, "succeeded");
  assert.match(JSON.stringify(waiting.nodes.work), /\b42\b/);
  assert.equal(waiting.nodes.gate.status, "waiting_approval");
  await member.getByRole("tab", { name: "日志", exact: true }).click();
  await member.getByText(/\b42\b/).first().waitFor();

  const viewer = await signIn("viewer");
  assert.equal((await json(await viewer.request.get(hub(base) + "whoami"))).scope, "read");
  await viewer.goto(runLink);
  await viewer.getByRole("heading", { name: gateName, exact: true }).waitFor();
  assert.equal(await viewer.getByRole("button", { name: "批准节点", exact: true }).count(), 0);
  const viewerApprove = await execute(viewer, runPath + "/approve", { nodeId: "gate" });
  const viewerDispatch = await execute(viewer, hub(base) + "dispatches/submit", submitReply.request().postDataJSON());
  assert.equal(viewerApprove.status(), 403);
  assert.equal(viewerDispatch.status(), 403);

  const otherTeam = await signIn("foreign", foreignBase);
  await otherTeam.getByText("Other team own task", { exact: true }).waitFor();
  assert.equal((await otherTeam.request.get(hub(foreignBase) + "projects/" + project + "/tasks/" + task)).status(), 404);
  const outsider = await signIn("foreign");
  await outsider.getByText("当前账号没有该项目的访问权限。", { exact: true }).waitFor();
  const foreignHubStatus = (await outsider.request.get(taskPath)).status();
  const foreignRunStatus = (await outsider.request.get(runPath)).status();
  assert.equal(foreignHubStatus, 403);
  assert.equal(foreignRunStatus, 403);
  assert.equal((await execute(outsider, runPath + "/approve", { nodeId: "gate" })).status(), 403);
  assert.equal((await json(await member.request.get(runPath))).nodes.gate.status, "waiting_approval");

  const admin = await signIn("admin");
  assert.equal((await json(await admin.request.get(base + "api/auth/current"))).user.isPlatformAdmin, true);
  const identity = await json(await admin.request.get(hub(base) + "whoami"));
  assert.equal(identity.reviewer, true);
  assert.equal(identity.agent_id, reviewer);
  const desktop = process.env.MANTIS_PORTAL_NATIVE_DESKTOP;
  let remoteDesktop;
  let desktopDispatch;
  if (desktop) {
    const directory = await mkdtemp(join(tmpdir(), "mantis-wk-team-data-"));
    try {
      const { stderr } = await promisify(execFile)(desktop, [], {
        cwd: directory, timeout: 180000,
        env: { ...process.env, MANTIS_DESKTOP_DATA_DIR: directory,
          MANTIS_OWNER_TOKEN: randomBytes(32).toString("hex"),
          MANTIS_PORTAL_NATIVE_FIXTURE: JSON.stringify({ base, foreignBase, accounts, runLink, runId: dispatch.run_id, runner, project, offline, gateName, revoke }) },
      });
      remoteDesktop = stderr.split("\n").filter(line => line.startsWith("Mantis WKWebView acceptance: "));
      assert.equal(remoteDesktop.length, 10 + (offline ? 4 : 0) + (revoke ? 3 : 0));
    } catch (error) {
      const observed = await json(await admin.request.get(runPath));
      throw new Error("Real team WKWebView did not complete (" + observed.nodes.gate.status + "): " + (error.stderr ?? error.message));
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
    await admin.goto(runLink);
    const afterDesktop = await json(await admin.request.get(runPath));
    assert.equal(afterDesktop.id, waiting.id);
    assert.equal(afterDesktop.nodes.gate.status, "succeeded");
    assert.equal(afterDesktop.nodes.gate.attempt, waiting.nodes.gate.attempt);
    await admin.getByText("审批人 " + accounts.admin.login, { exact: true }).waitFor();
    assert.ok(desktopTask);
    const desktopReceipt = await json(await member.request.get(hub(base) + "projects/" + project + "/tasks/" + desktopTask + "/dispatch"));
    const { run_id, request_id, runner_id, platform_project } = desktopReceipt.dispatch;
    assert.ok(run_id && request_id);
    assert.equal(runner_id, runner);
    assert.equal(platform_project, project);
    assert.notEqual(run_id, dispatch.run_id);
    const link = await json(await member.request.get(
      hub(base) + "projects/" + project + "/dispatches/" + encodeURIComponent(request_id)));
    assert.equal(link.task_id, desktopTask);
    assert.equal(link.run_id, run_id);
    const desktopRunLink = "#/execution/runs/" + encodeURIComponent(run_id) + "?" +
      new URLSearchParams({ hubProject: project, project, site: proof.execution, receipt: request_id });
    await member.goto(base + desktopRunLink);
    const desktopGate = member.getByRole("article").filter({ has: member.getByRole("heading", { name: gateName }) });
    await desktopGate.getByRole("button", { name: "批准节点", exact: true }).waitFor({ timeout: 125000 });
    const desktopRun = await json(await member.request.get(base + "api/runs/" + run_id));
    assert.equal(desktopRun.executionContext.executionRunnerId, runner);
    assert.equal(desktopRun.nodes.work.status, "succeeded");
    assert.match(JSON.stringify(desktopRun.nodes.work), /\b42\b/);
    desktopDispatch = { task: desktopTask, run: run_id, request: request_id, runner: runner_id, status: desktopRun.nodes.gate.status };
  } else {
    await admin.goto(runLink);
    await admin.getByRole("button", { name: "批准节点", exact: true }).click();
    await admin.getByRole("dialog").getByRole("button", { name: "确认", exact: true }).click();
  }
  await admin.getByRole("button", { name: "返回 Hub 任务" }).click();
  const dialog = admin.getByRole("dialog").filter({ hasText: title });
  await dialog.getByText("待审核", { exact: true }).waitFor();
  const awaiting = await json(await admin.request.get(taskPath));
  assert.equal(awaiting.status, "review");
  const decision = { project, task_id: task, verdict: "approve", expected_submission_revision: awaiting.submission_revision };
  assert.equal((await execute(member, hub(base) + "tasks/review", { ...decision, review_request_id: "member-review-attempt" })).status(), 403);
  assert.equal((await execute(viewer, hub(base) + "tasks/review", { ...decision, review_request_id: "viewer-review-attempt" })).status(), 403);
  assert.equal((await execute(outsider, hub(base) + "tasks/review", { ...decision, review_request_id: "foreign-review-attempt" })).status(), 403);
  const reviewURL = hub(base) + "tasks/review";
  const dropReviewReply = process.env.MANTIS_PORTAL_DROP_HUB_REVIEW_REPLY === "1";
  let firstDecision;
  if (dropReviewReply) {
    await admin.route(reviewURL, async route => {
      firstDecision = route.request().postDataJSON();
      const committed = await route.fetch();
      assert.equal(committed.status(), 200, await committed.text());
      await route.abort("failed");
    }, { times: 1 });
    await dialog.getByRole("button", { name: "审核通过", exact: true }).click();
    await dialog.getByRole("button", { name: "重试原审核", exact: true }).waitFor();
  }
  const reviewed = admin.waitForResponse(response => response.url() === reviewURL);
  await dialog.getByRole("button", { name: dropReviewReply ? "重试原审核" : "审核通过", exact: true }).click();
  const reply = await reviewed;
  const settled = await json(reply);
  if (dropReviewReply) {
    assert.ok(firstDecision?.review_request_id);
    assert.deepEqual(reply.request().postDataJSON(), firstDecision);
  }
  assert.equal(settled.id, task);
  assert.equal(settled.status, "done");
  assert.equal(settled.notes.filter(note => note.kind === "review_approve" && note.author === reviewer).length, 1);
  const run = await json(await admin.request.get(runPath));
  assert.equal(run.status, "succeeded");
  assert.equal(run.nodes.gate.status, "succeeded");
  assert.deepEqual(run.nodes.gate.approval, {
    userId: accounts.admin.id, login: accounts.admin.login,
    attempt: waiting.nodes.gate.attempt, reworkCount: waiting.nodes.gate.reworkCount,
  });
  const receipt = await json(await admin.request.get(taskPath + "/dispatch"));
  assert.equal(receipt.dispatch.run_id, run.id);
  assert.equal(receipt.dispatch.request_id, request);
  assert.deepEqual(browserErrors, []);
  console.log(JSON.stringify({
    project, task, run: run.id, runner, request, reviewer, adminUser: accounts.admin.id, node: "gate",
    worker, result: 42, runStatus: run.status, hubStatus: settled.status, remoteDesktop, desktopDispatch, nodeApproval: run.nodes.gate.approval,
    ...(dropReviewReply ? { hubReviewReplay: firstDecision.review_request_id } : {}),
    roles: { member: "dispatch granted, Hub review denied", viewer: "read granted, dispatch and both reviews denied",
      foreignHubStatus, foreignRunStatus, admin: "node approval and Hub review granted" },
  }));
} finally {
  await browser.close();
}
