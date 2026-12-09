// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { expect } from "@playwright/test";

export async function verifyHubBoard(browser, read, write, api, ownerToken, readerPage) {
  await api(write, "/openspec/import", "POST", {
    project: "demo", change: "planned-release",
    entries: [{ key: "1.1", title: "Planned work item", fingerprint: "a".repeat(64) }],
  });
  const board = await api(write, "/tasks/create-batch", "POST", {
    project: "demo", request_id: "board-ui-items",
    tasks: [
      { ref: "alpha", title: "Board Alpha", labels: ["board-fixture"] },
      { ref: "beta", title: "Board Beta", depends_on_refs: ["alpha"] },
      { ref: "gamma", title: "Board Gamma" },
    ],
  });
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  try {
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(ownerToken);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    const search = page.getByRole("textbox", { name: "搜索任务" });
    const todo = page.getByRole("region", { name: "待办", exact: true });
    await expect(page.getByRole("combobox", { name: "分组方式" })).toContainText("按计划分组");
    await expect(todo.getByText("planned-release", { exact: true })).toBeVisible();
    await expect(todo.getByText("独立任务", { exact: true })).toBeVisible();
    const planFilter = page.getByRole("combobox", { name: "计划筛选" });
    await planFilter.click();
    await page.getByRole("option", { name: "planned-release", exact: true }).click();
    await expect(todo.getByRole("article", { name: "Planned work item" })).toBeVisible();
    await expect(todo.getByRole("article", { name: "Board Alpha" })).toHaveCount(0);
    await planFilter.click();
    await page.getByRole("option", { name: "全部计划", exact: true }).click();
    await search.fill("Board");
    const task = (title) => todo.getByRole("article", { name: title, exact: true });
    const order = () => todo.getByRole("article", { name: /^Board / }).evaluateAll(
      (cards) => cards.map((card) => card.getAttribute("aria-label")),
    );
    await expect.poll(order).toEqual(["Board Alpha", "Board Beta", "Board Gamma"]);
    await task("Board Gamma").getByRole("button", { name: "将 Board Gamma 上移" }).press("Enter");
    await expect.poll(order).toEqual(["Board Alpha", "Board Gamma", "Board Beta"]);
    await task("Board Alpha").dragTo(task("Board Beta"));
    await expect.poll(order).toEqual(["Board Gamma", "Board Beta", "Board Alpha"]);
    const saved = await api(write, "/projects/demo/tasks", "GET");
    assert.deepEqual(saved.filter((row) => board.tasks.some((item) => item.task.id === row.id)).map((row) => row.title),
      ["Board Gamma", "Board Beta", "Board Alpha"]);

    await task("Board Beta").getByRole("button", { name: /Board Beta/ }).filter({ hasText: "Board Beta" }).click();
    await expect(page.getByText("任务时间线", { exact: true })).toBeVisible();
    const graph = page.getByRole("region", { name: "任务依赖图" });
    await expect(graph.getByRole("button", { name: /Board Alpha/ })).toBeVisible();
    const { task: runnerTask } = board.tasks.find((entry) => entry.task.title === "Board Alpha");
    const dispatch = { request_id: "board-runner-dispatch", status: "running", attempt: 1 };
    const controls = [];
    await page.route(`**/api/hub/v1/projects/demo/tasks/${runnerTask.id}/dispatch`, (route) =>
      route.fulfill({ json: { dispatch, targets: [] } }),
    );
    await page.route("**/api/hub/v1/dispatches/reconcile", async (route) => {
      controls.push(route.request().postDataJSON());
      if (controls.length === 1) {
        await route.abort("failed");
      } else {
        await route.fulfill({ json: dispatch });
      }
    });
    await graph.getByRole("button", { name: /Board Alpha/ }).click();
    const dialog = page.getByRole("dialog", { name: "Board Alpha" });
    await expect(dialog).toBeVisible();
    const cancelRunner = dialog.getByRole("button", { name: "取消运行", exact: true });
    await cancelRunner.click();
    await expect(dialog.getByRole("alert")).toContainText("The connection to the API failed.");
    await dialog.getByRole("button", { name: "检查平台状态", exact: true }).click();
    await expect(cancelRunner).toBeEnabled();
    await cancelRunner.click();
    await expect.poll(() => controls.length).toBe(3);
    assert.deepEqual(controls.map(({ action }) => action), ["cancel", "inspect", "cancel"]);
    assert.match(controls[0].control_request_id ?? "", /^runner-control-[a-f0-9]{32}$/);
    assert.equal(controls[1].control_request_id, undefined);
    assert.deepEqual(controls[2], controls[0]);
    await page.getByRole("button", { name: "关闭", exact: true }).click();

    await task("Board Alpha").getByRole("button", { name: "阻塞 Board Alpha" }).click();
    const blocked = page.getByRole("region", { name: "已阻塞", exact: true });
    await expect(blocked.getByRole("article", { name: "Board Alpha" })).toBeVisible();
    await blocked.getByRole("button", { name: "恢复待办 Board Alpha" }).click();
    await expect(task("Board Alpha")).toBeVisible();

    await expect(readerPage.getByRole("article", { name: "Board Alpha" })).toBeVisible();
    await expect(readerPage.getByRole("button", { name: "阻塞 Board Alpha" })).toHaveCount(0);
    await expect(readerPage.getByRole("button", { name: "将 Board Gamma 上移" })).toHaveCount(0);
    await expect(readerPage.getByRole("tab", { name: "审计" })).toHaveCount(0);
    await expect(readerPage.getByRole("tab", { name: "审核队列" })).toHaveCount(0);

    await page.getByRole("tab", { name: "审计" }).click();
    await expect(page.getByText("任务排序", { exact: true }).first()).toBeVisible();
    await expect(page.getByText("任务更新", { exact: true }).first()).toBeVisible();
    await page.getByRole("tab", { name: "Agent", exact: true }).click();
    const presence = page.getByRole("article", { name: "Batch worker", exact: true });
    await expect(presence).toContainText("board-machine · fixture-model");
    await expect(presence).toContainText("Presence work");
    console.log("MUI board passed grouping, search, keyboard, drag order, dependencies, workflow guards, Agent Presence and project audit access.");
  } finally {
    await page.close();
  }
}

export async function verifyReviewerQueue(browser, read, write, api) {
  const worker = await api(write, "/agents", "POST", { project: "demo", name: "Batch worker", scope: "write" });
  await api(write, "/whoami", "POST", { machine: "board-machine", model: "fixture-model" }, worker.token);
  const reviewer = await api(write, "/reviewers", "POST", { project: "demo", name: "Independent reviewer" });
  const batch = await api(write, "/tasks/create-batch", "POST", {
    project: "demo", request_id: "ui-review-fixtures",
    tasks: [
      { ref: "valid", title: "Review retained item" },
      { ref: "stale", title: "Review obsolete item" },
    ],
  });
  const submitted = [];
  for (const { task } of batch.tasks) {
    const claim = await api(write, "/tasks/claim", "POST", {
      project: "demo", task_id: task.id, request_id: "claim-" + task.id,
    }, worker.token);
    await api(write, "/tasks/handoff", "POST", {
      project: "demo", task_id: task.id, claim_token: claim.claim_token,
      to_status: "review", note: "Evidence ready for inspection.", request_id: "submit-" + task.id,
    }, worker.token);
    submitted.push(claim);
  }

  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  try {
    await page.goto(read);
    await page.getByLabel("访问 Token").fill(reviewer.token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("tab", { name: "审核队列", exact: true }).click();
    await expect(page.getByRole("tab", { name: "审计", exact: true })).toHaveCount(0);
    await page.getByRole("checkbox", { name: "选择 Review retained item" }).check();
    await page.getByRole("checkbox", { name: "选择 Review obsolete item" }).check();
    await page.getByRole("button", { name: "查看并审核 2 项" }).click();
    const decision = page.getByRole("dialog", { name: "批量审核" });
    await expect(decision.getByText("Evidence ready for inspection.", { exact: true })).toHaveCount(2);

    const stale = submitted[1];
    await api(write, "/tasks/review", "POST", {
      project: "demo", task_id: stale.id, verdict: "reject", note: "A later independent decision",
      expected_submission_revision: stale.attempt, review_request_id: "owner-rejected-first",
    });
    await decision.getByRole("button", { name: "确认全部通过", exact: true }).click();
    const outcome = page.getByRole("region", { name: "批量审核结果" });
    await expect(outcome.getByRole("article", { name: "Review retained item" })).toContainText("审核通过");
    await expect(outcome.getByRole("article", { name: "Review obsolete item" })).toContainText("CONFLICT");
    const presence = await api(write, "/tasks/create", "POST", { project: "demo", request_id: "presence-fixture", title: "Presence work" });
    await api(write, "/tasks/claim", "POST", { project: "demo", task_id: presence.id, request_id: "presence-claim" }, worker.token);
    const tasks = await api(write, "/projects/demo/tasks", "GET");
    assert.equal(tasks.find((task) => task.id === submitted[0].id)?.status, "done");
    assert.equal(tasks.find((task) => task.id === stale.id)?.status, "todo");
    console.log("A real Reviewer batch accepted the inspected task and reported the independent stale item.");
  } finally {
    await page.close();
  }
}
