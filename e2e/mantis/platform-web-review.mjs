// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const platform = env.WEB_REVIEW_PLATFORM;
const task = env.WEB_REVIEW_TASK;
const { chromium } = await import(
  pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT)
);
const browser = await chromium.launch({ channel: "chrome" });
const context = await browser.newContext();
await context.addCookies([
  { name: "agentflow_user", value: env.WEB_REVIEW_COOKIE, url: platform },
]);
await context.addInitScript(() => localStorage.setItem("loopforge.lang", "en"));
const page = await context.newPage();
page.setDefaultTimeout(15000);
const api = async (path) => {
  const res = await context.request.get(
    env.WEB_REVIEW_HUB + "/api/hub/v1/projects/demo/" + path,
    { headers: { Authorization: "Bearer " + env.WEB_REVIEW_OWNER } },
  );
  assert.equal(res.status(), 200);
  return res.json();
};
const original = () => api("tasks/" + task);
const connect = async (frame, credential) => {
  await frame.getByLabel("访问 Token").fill(credential);
  await frame.getByRole("button", { name: "连接", exact: true }).click();
};
const openTask = async (frame) => {
  const record = await original();
  const title = record.title.replace(record.spec_key + " ", "");
  await frame.getByRole("textbox", { name: "搜索任务" }).fill(title);
  await frame
    .getByRole("article", { name: title, exact: true })
    .getByRole("button", { name: title })
    .click();
  return frame.getByRole("dialog", { name: title });
};
try {
  assert.equal((await original()).status, "todo");
  await page.goto(
    platform + "/execution/#/runs?project=mantis-platform-acceptance",
  );
  await page.getByRole("button", { name: "Dispatch Hub task" }).click();
  const board = page.frameLocator("iframe");
  await connect(board, env.WEB_REVIEW_DISPATCHER);
  const selected = await openTask(board);
  await selected.getByRole("button", { name: "派发此任务" }).click();
  const link = selected.getByRole("link", { name: /^查看运行 / });
  await link.waitFor();
  const target = await link.getAttribute("href");
  const runID = decodeURIComponent(
    new URL(target, platform).hash.split("/")[2].split("?")[0],
  );
  const [run] = await Promise.all([context.waitForEvent("page"), link.click()]);
  await run.waitForURL(new URL(target, platform).href);
  const getRun = async () =>
    (await context.request.get(platform + "/api/runs/" + runID)).json();
  for (let i = 0; i < 100; i++) {
    const state = await getRun();
    if (state.nodes.gate?.status === "waiting_approval") break;
    assert.notEqual(
      state.nodes.work?.status,
      "waiting_approval",
      "Codex did not submit its own gate result",
    );
    assert.ok(
      !["failed", "cancelled", "succeeded"].includes(state.status),
      "unexpected run state " + state.status,
    );
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  assert.equal((await original()).status, "doing");
  await run
    .locator("article")
    .filter({ hasText: "Human review" })
    .getByRole("button", { name: "Approve node" })
    .click();
  const [approval] = await Promise.all([
    run.waitForResponse(
      (response) =>
        new URL(response.url()).pathname ===
          "/api/runs/" + runID + "/approve" &&
        response.request().method() === "POST",
    ),
    run
      .getByRole("dialog")
      .getByRole("button", { name: "Confirm", exact: true })
      .click(),
  ]);
  assert.equal(approval.status(), 200);
  assert.equal(approval.request().postDataJSON().nodeId, "gate");
  await run.getByRole("dialog").waitFor({ state: "hidden" });
  for (let i = 0; i < 30 && (await original()).status !== "review"; i++)
    await new Promise((resolve) => setTimeout(resolve, 1000));
  assert.equal((await original()).status, "review");
  const receipt = await api("tasks/" + task + "/dispatch");
  assert.equal(receipt.dispatch.run_id, runID);
  const reviewer = await context.newPage();
  await reviewer.goto(env.WEB_REVIEW_HUB);
  await connect(reviewer, env.WEB_REVIEW_OWNER);
  const detail = await openTask(reviewer);
  await detail
    .getByLabel("审核意见")
    .fill("Verified the Codex result and the approved workflow gate.");
  await detail.getByRole("button", { name: "审核通过", exact: true }).click();
  await detail.waitFor({ state: "hidden" });
  const completed = await openTask(reviewer);
  await completed.getByText("已完成", { exact: true }).first().waitFor();
  assert.equal((await original()).status, "done");
  const agents = await api("agents");
  const instances = agents.filter(
    (a) => a.instance?.definition_id === "web-review-codex",
  );
  assert.equal(instances.length, 1);
  const agent = instances[0];
  assert.equal(agent.instance.source, "platform");
  assert.equal(agent.instance.owner_user_id, "workbench-owner");
  assert.ok(agent.instance.exited_at);
  console.log(
    JSON.stringify({
      task,
      run: runID,
      instance: agent.agent_id,
      session: agent.instance.session_id,
      owner: agent.instance.owner_user_id,
      exited: agent.instance.exited_at,
      states: ["todo", "doing", "review", "done"],
    }),
  );
} finally {
  await browser.close();
}
