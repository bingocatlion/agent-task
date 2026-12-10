// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { expect } from "@playwright/test";

export async function verifyProjectCreationRecovery(browser, read, write, api, ownerToken) {
  const project = "zz-project-create-replay";
  const agent = await api(write, "/agents", "POST", { project: "demo", name: "Project-scoped administrator", scope: "admin" });
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  const path = "**/api/hub/v1/projects";
  const journalKeys = () => page.evaluate(() => Object.keys(sessionStorage).filter((key) => key.startsWith("mantis.hub.project-create.v1:")));
  const create = page.getByRole("button", { name: "新建项目", exact: true });
  const retry = page.getByRole("button", { name: "重试原创建", exact: true });
  const attempts = [];
  async function connect(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await expect(page.getByRole("button", { name: "退出", exact: true })).toBeVisible();
  }
  try {
    await page.goto(read);
    await connect(ownerToken);
    await page.route(path, async (route) => {
      if (route.request().method() !== "POST") return route.continue();
      const input = route.request().postDataJSON();
      const saved = await page.evaluate(() => {
        const key = Object.keys(sessionStorage).find((entry) => entry.startsWith("mantis.hub.project-create.v1:"));
        return key && JSON.parse(sessionStorage.getItem(key));
      });
      attempts.push({ input, saved });
      const response = await route.fetch();
      if (attempts.length === 1) await route.abort("failed");
      else if (attempts.length === 2) await route.fulfill({ response, json: { id: project, deps_unblock_on: "done" } });
      else await route.fulfill({ response });
    });
    await create.click();
    const dialog = page.getByRole("dialog", { name: "新建项目" });
    await dialog.getByLabel("项目 ID").fill(project);
    await dialog.getByRole("combobox", { name: "下游任务解锁时机" }).click();
    await page.getByRole("option", { name: "提交审核后" }).click();
    await dialog.getByRole("button", { name: "创建", exact: true }).click();
    await expect.poll(async () => (await api(write, "/projects", "GET")).find(({ id }) => id === project))
      .toEqual({ id: project, deps_unblock_on: "review" });

    await page.reload();
    await connect(agent.token);
    await expect(create).toHaveCount(0);
    await expect(retry).toHaveCount(0);
    await expect(page.getByText(`项目 ${project} 的创建结果待核对。`, { exact: true })).toHaveCount(0);
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(ownerToken);
    await expect(retry).toBeEnabled();
    await expect(create).toBeDisabled();
    assert.equal(attempts.length, 1, "A reload or login must not resend the original creation");
    await retry.click();
    await expect(page.getByText("项目创建应答与原请求不一致。", { exact: true })).toBeVisible();
    await expect(retry).toBeEnabled();
    await retry.click();
    await expect(page.getByRole("combobox", { name: "项目", exact: true })).toContainText(project);
    await expect(retry).toHaveCount(0);
    assert.deepEqual(await journalKeys(), []);

    const first = attempts[0];
    assert.match(first.input.request_id, /^project-[a-f0-9]{32}$/);
    assert.deepEqual(first.saved, { project: { id: project, deps_unblock_on: "review" }, requestId: first.input.request_id });
    assert.deepEqual(attempts, [first, first, first]);
    const { items } = await api(write, `/projects/${project}/events?after=0`, "GET");
    assert.equal(items.filter(({ kind }) => kind === "project_created").length, 1);

    await page.reload();
    await connect(ownerToken);
    await expect(retry).toHaveCount(0);
    await create.click();
    await dialog.getByLabel("项目 ID").fill(project);
    await dialog.getByRole("button", { name: "创建", exact: true }).click();
    await expect(dialog.getByRole("alert")).toBeVisible();
    assert.equal(attempts.length, 4);
    assert.notEqual(attempts[3].input.request_id, first.input.request_id);
    assert.deepEqual(await journalKeys(), []);
    console.log("Project creation recovered one original project and one event after reload, isolated the Owner command, and retained it after a mismatched receipt.");
  } finally {
    await page.close();
  }
}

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
  const { task: alpha } = board.tasks.find((entry) => entry.task.title === "Board Alpha");
  const planned = await api(write, "/tasks/create-batch", "POST", {
    project: "demo", change: "planned-release", request_id: "board-ui-planned-dependency",
    tasks: [{ ref: "follow-up", title: "Planned follow-up", depends_on: [alpha.id] }],
  });
  const filtered = await api(write, "/projects/demo/tasks?change=planned-release", "GET");
  assert.deepEqual(filtered.map(({ change }) => change), ["planned-release", "planned-release"]);
  assert.deepEqual(filtered.find(({ id }) => id === planned.tasks[0].task.id)?.dependencies?.map(({ id }) => id), [alpha.id]);
  const isolated = await api(write, "/projects", "POST", { id: "zz-board-peer", request_id: "board-ui-peer-project" });
  const editor = await api(write, "/agents", "POST", { project: "demo", name: "Board replay editor", scope: "write" });
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  const retryOriginal = page.getByRole("button", { name: "重试原操作", exact: true });
  async function connect(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
  }
  try {
    await page.goto(read);
    await connect(ownerToken);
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
    const gamma = board.tasks.find((item) => item.task.title === "Board Gamma").task.id;
    const { next_cursor: beforeMove } = await api(write, "/projects/demo/events?after=0", "GET");
    const reorderPath = "**/api/hub/v1/tasks/reorder";
    const moves = [];
    const moveReceipts = [];
    await page.route(reorderPath, async (route) => {
      moves.push(route.request().postDataJSON());
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      moveReceipts.push(await response.json());
      if (moves.length === 1) await route.abort("failed");
      else await route.fulfill({ response });
    });
    const raiseGamma = task("Board Gamma").getByRole("button", { name: "将 Board Gamma 上移" });
    await raiseGamma.press("Enter");
    await expect.poll(order).toEqual(["Board Alpha", "Board Gamma", "Board Beta"]);
    await expect(raiseGamma).toBeDisabled();
    await page.getByRole("tab", { name: "审计", exact: true }).click();
    await page.getByRole("tab", { name: "任务看板", exact: true }).click();
    await search.fill("Board");
    await expect(raiseGamma).toBeDisabled();

    await page.reload();
    await connect(editor.token);
    await expect(raiseGamma).toBeEnabled();
    await expect(retryOriginal).toHaveCount(0);
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(ownerToken);
    await expect(retryOriginal).toBeVisible();
    const project = page.getByRole("combobox", { name: "项目", exact: true });
    await project.click();
    await page.getByRole("option", { name: isolated.id, exact: true }).click();
    await expect(project).toContainText(isolated.id);
    await expect(retryOriginal).toHaveCount(0);
    await project.click();
    await page.getByRole("option", { name: "demo", exact: true }).click();
    await search.fill("Board");
    await expect(raiseGamma).toBeDisabled();
    assert.equal(moves.length, 1, "Changing identities or projects replayed the pending request automatically");
    await retryOriginal.click();
    await expect.poll(() => moves.length).toBe(2);
    assert.match(moves[0].request_id, /^board-[a-f0-9]{32}$/);
    assert.deepEqual(moves[1], moves[0]);
    await expect(page.getByText("任务顺序已保存", { exact: true })).toBeVisible();
    assert.deepEqual(moveReceipts[1], moveReceipts[0]);
    await expect.poll(order).toEqual(["Board Alpha", "Board Gamma", "Board Beta"]);
    const { items: moveEvents } = await api(write, `/projects/demo/events?after=${beforeMove}`, "GET");
    assert.equal(moveEvents.filter((event) => event.kind === "task_reordered" && event.task_id === gamma).length, 1);
    await page.unroute(reorderPath);
    await page.reload();
    await connect(ownerToken);
    await search.fill("Board");
    await expect(raiseGamma).toBeEnabled();
    await expect(retryOriginal).toHaveCount(0);
    await expect(task("Board Alpha")).toHaveAttribute("draggable", "true");
    await task("Board Alpha").dragTo(task("Board Beta"), {
      sourcePosition: { x: 1, y: 24 }, targetPosition: { x: 12, y: 24 },
    });
    await expect.poll(order).toEqual(["Board Gamma", "Board Beta", "Board Alpha"]);
    const saved = await api(write, "/projects/demo/tasks", "GET");
    assert.deepEqual(saved.filter((row) => board.tasks.some((item) => item.task.id === row.id)).map((row) => row.title),
      ["Board Gamma", "Board Beta", "Board Alpha"]);
    assert.deepEqual(saved.find(({ title }) => title === "Board Beta")?.dependencies?.map(({ id }) => id), [alpha.id]);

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
        dispatch.cancel_requested = true;
        await route.abort("failed");
      } else {
        await route.fulfill({ json: { task_id: runnerTask.id, ...dispatch } });
      }
    });
    await graph.getByRole("button", { name: /Board Alpha/ }).click();
    const dialog = page.getByRole("dialog", { name: "Board Alpha" });
    await expect(dialog).toBeVisible();
    const cancelRunner = dialog.getByRole("button", { name: "取消运行", exact: true });
    await cancelRunner.click();
    await expect(dialog.getByText("The connection to the API failed.", { exact: true })).toBeVisible();
    await dialog.getByRole("button", { name: "检查平台状态", exact: true }).click();
    await expect(cancelRunner).toHaveCount(0);
    await dialog.getByRole("button", { name: "重试原控制", exact: true }).click();
    await expect.poll(() => controls.length).toBe(3);
    assert.deepEqual(controls.map(({ action }) => action), ["cancel", "inspect", "cancel"]);
    assert.match(controls[0].control_request_id ?? "", /^runner-control-[a-f0-9]{32}$/);
    assert.equal(controls[1].control_request_id, undefined);
    assert.deepEqual(controls[2], controls[0]);
    await page.getByRole("button", { name: "关闭", exact: true }).click();

    const { next_cursor: beforeBlock } = await api(write, "/projects/demo/events?after=0", "GET");
    const updatePath = "**/api/hub/v1/tasks/update";
    const updates = [];
    const updateReceipts = [];
    await page.route(updatePath, async (route) => {
      updates.push(route.request().postDataJSON());
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      updateReceipts.push(await response.json());
      if (updates.length === 1) {
        await route.fulfill({ status: 503, json: { code: "COMMIT_UNKNOWN", error: "Unknown commit" } });
      } else {
        await route.fulfill({ response });
      }
    });
    await task("Board Alpha").getByRole("button", { name: "阻塞 Board Alpha" }).click();
    const blocked = page.getByRole("region", { name: "已阻塞", exact: true });
    await expect(blocked.getByRole("article", { name: "Board Alpha" })).toBeVisible();
    const restore = blocked.getByRole("button", { name: "恢复待办 Board Alpha" });
    await expect(restore).toBeDisabled();
    await page.reload();
    await connect(ownerToken);
    await expect(restore).toBeDisabled();
    assert.equal(updates.length, 1, "Reload replayed the pending status update automatically");
    await retryOriginal.click();
    await expect(restore).toBeEnabled();
    assert.equal(updates.length, 2);
    assert.deepEqual(updates[1], updates[0]);
    assert.deepEqual(updateReceipts[1], updateReceipts[0]);
    const { items: blockEvents } = await api(write, `/projects/demo/events?after=${beforeBlock}`, "GET");
    assert.equal(blockEvents.filter((event) => event.kind === "task_updated" && event.task_id === runnerTask.id).length, 1);
    await page.unroute(updatePath);
    await restore.click();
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
    console.log("MUI board restored pending writes after reload, isolated them by identity and project, and replayed the original requests with one event per change.");
    console.log("MUI board passed grouping, search, keyboard, drag order, dependencies, workflow guards, Agent Presence and project audit access.");
  } finally {
    await page.close();
  }
}

export async function verifyReviewerQueue(browser, read, write, api) {
  const worker = await api(write, "/agents", "POST", { project: "demo", name: "Batch worker", scope: "write" });
  await api(write, "/whoami", "POST", { machine: "board-machine", model: "fixture-model" }, worker.token);
  const reviewer = await api(write, "/reviewers", "POST", { project: "demo", name: "Independent reviewer" });
  const peerReviewer = await api(write, "/reviewers", "POST", { project: "demo", name: "Another independent reviewer" });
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
  async function openQueue(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("tab", { name: "审核队列", exact: true }).click();
    await expect(page.getByRole("tab", { name: "审核队列", exact: true })).toHaveAttribute("aria-selected", "true");
  }
  try {
    await page.goto(read);
    await openQueue(reviewer.token);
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
    const { next_cursor: beforeReview } = await api(write, "/projects/demo/events?after=0", "GET");
    const attempts = [];
    const replies = [];
    let recordedBeforeWrite;
    await page.route("**/api/hub/v1/tasks/review-batch", async (route) => {
      attempts.push(route.request().postDataJSON());
      if (attempts.length === 1) {
        recordedBeforeWrite = await page.evaluate(() => Object.keys(sessionStorage)
          .filter((key) => key.startsWith("mantis.hub.review-write.v1:"))
          .map((key) => JSON.parse(sessionStorage.getItem(key)).items.map(({ input }) => input)));
      }
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      const body = await response.json();
      replies.push(body);
      if (attempts.length === 1) {
        await route.fulfill({ json: { results: body.results.map((item) => item.task_id === submitted[0].id
          ? { task_id: item.task_id, error: { code: "COMMIT_UNKNOWN", message: "Unknown commit" } }
          : item) } });
      } else if (attempts.length === 2) {
        await route.fulfill({ status: 200, contentType: "application/json", body: "null" });
      } else if (attempts.length === 3) {
        await route.abort("failed");
      } else {
        await route.fulfill({ response });
      }
    });
    await decision.getByRole("button", { name: "确认全部通过", exact: true }).click();
    const outcome = page.getByRole("region", { name: "批量审核结果" });
    await expect(outcome.getByRole("article", { name: "Review obsolete item" })).toContainText("CONFLICT");
    assert.deepEqual(recordedBeforeWrite, [attempts[0].items], "All original items must be recorded before the first HTTP write");
    const retry = page.getByRole("button", { name: "重试原审核", exact: true });
    await expect(retry).toBeEnabled();
    await page.reload();
    await openQueue(peerReviewer.token);
    await expect(page.getByText("暂无待审核任务", { exact: true })).toBeVisible();
    await expect(retry).toHaveCount(0);
    await expect(outcome).toHaveCount(0);
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await openQueue(reviewer.token);
    await expect(outcome.getByRole("article", { name: "Review obsolete item" })).toContainText("CONFLICT");
    await expect(retry).toBeEnabled();
    assert.equal(attempts.length, 1, "Reloading or changing reviewers replayed the batch automatically");
    await retry.click();
    await expect.poll(() => attempts.length).toBe(2);
    await expect(page.getByText("审核应答与原请求不一致。", { exact: true })).toBeVisible();
    await retry.click();
    await expect.poll(() => attempts.length).toBe(3);
    await expect(retry).toBeEnabled();
    await page.getByRole("tab", { name: "任务看板", exact: true }).click();
    await page.getByRole("tab", { name: "审核队列", exact: true }).click();
    await expect(outcome.getByRole("article", { name: "Review obsolete item" })).toContainText("CONFLICT");
    await retry.click();
    await expect(outcome.getByRole("article", { name: "Review retained item" })).toContainText("审核通过");
    assert.equal(attempts.length, 4);
    const firstItem = attempts[0].items.find(({ task_id }) => task_id === submitted[0].id);
    assert.deepEqual(attempts[1], { project: "demo", items: [firstItem] });
    assert.deepEqual(attempts[2], attempts[1]);
    assert.deepEqual(attempts[3], attempts[1]);
    assert.deepEqual(replies[3].results[0], replies[0].results.find(({ task_id }) => task_id === submitted[0].id));
    const { items: reviewEvents } = await api(write, `/projects/demo/events?after=${beforeReview}`, "GET");
    assert.equal(reviewEvents.filter((event) => event.kind === "review_approve" && event.task_id === submitted[0].id).length, 1);
    const presence = await api(write, "/tasks/create", "POST", { project: "demo", request_id: "presence-fixture", title: "Presence work" });
    await api(write, "/tasks/claim", "POST", { project: "demo", task_id: presence.id, request_id: "presence-claim" }, worker.token);
    const tasks = await api(write, "/projects/demo/tasks", "GET");
    assert.equal(tasks.find((task) => task.id === submitted[0].id)?.status, "done");
    assert.equal(tasks.find((task) => task.id === stale.id)?.status, "todo");
    await page.reload();
    await openQueue(reviewer.token);
    await expect(page.getByText("暂无待审核任务", { exact: true })).toBeVisible();
    await expect(retry).toHaveCount(0);
    console.log("A real Reviewer batch restored only the unconfirmed original item across reloads and tab changes, isolated it from a different reviewer, preserved the stale conflict, and published one review event.");
  } finally {
    await page.close();
  }
}

export async function verifySingleReviewRecovery(browser, read, write, api) {
  const project = "demo";
  const change = "single-review-recovery";
  const title = "Single review recovery";
  await api(write, "/openspec/import", "POST", {
    project, change, entries: [{ key: "1.1", title, fingerprint: "a".repeat(64) }],
  });
  const [{ id }] = await api(write, `/projects/${project}/tasks?change=${change}`, "GET");
  const worker = await api(write, "/agents", "POST", { project, name: "Review recovery worker", scope: "write" });
  const reviewer = await api(write, "/reviewers", "POST", { project, name: "Single review owner" });
  const peer = await api(write, "/reviewers", "POST", { project, name: "Single review peer" });
  const claim = await api(write, "/tasks/claim", "POST", { project, task_id: id, request_id: "single-review-claim" }, worker.token);
  await api(write, "/tasks/handoff", "POST", {
    project, task_id: id, claim_token: claim.claim_token, to_status: "review", note: "Inspect the original evidence",
    request_id: "single-review-handoff",
  }, worker.token);
  const { next_cursor: before } = await api(write, `/projects/${project}/events?after=0`, "GET");
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  const dialog = page.getByRole("dialog", { name: title });
  const retry = dialog.getByRole("button", { name: "重试原审核", exact: true });
  async function connect(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
  }
  async function openTask() {
    await page.getByRole("textbox", { name: "搜索任务" }).fill(title);
    await page.getByRole("article", { name: title, exact: true }).getByRole("button", { name: title }).filter({ hasText: title }).click();
    await expect(dialog).toBeVisible();
  }
  try {
    await page.goto(read);
    await connect(reviewer.token);
    await openTask();
    await dialog.getByLabel("审核意见").fill("Approve this exact revision");
    const attempts = [];
    const receipts = [];
    let recordedBeforeWrite;
    await page.route("**/api/hub/v1/tasks/review", async (route) => {
      attempts.push(route.request().postDataJSON());
      if (attempts.length === 1) {
        recordedBeforeWrite = await page.evaluate(() => Object.keys(sessionStorage)
          .filter((key) => key.startsWith("mantis.hub.task-review-write.v1:"))
          .map((key) => JSON.parse(sessionStorage.getItem(key))));
      }
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      receipts.push(await response.json());
      if (attempts.length === 1) await route.abort("failed");
      else if (attempts.length === 2) await route.fulfill({ status: 200, contentType: "application/json", body: "null" });
      else await route.fulfill({ response });
    });
    await dialog.getByRole("button", { name: "审核通过", exact: true }).click();
    await expect(retry).toBeEnabled();
    assert.deepEqual(recordedBeforeWrite, [attempts[0]], "The decision must be recorded before the first HTTP write");
    await expect.poll(async () => (await api(write, `/projects/${project}/tasks/${id}`, "GET")).status).toBe("done");
    await expect(dialog.getByText("已完成", { exact: true })).toBeVisible();
    await expect(dialog.getByRole("button", { name: "审核通过", exact: true })).toHaveCount(0);

    await page.reload();
    await connect(peer.token);
    await openTask();
    await expect(retry).toHaveCount(0);
    await dialog.getByRole("button", { name: "关闭", exact: true }).click();
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(reviewer.token);
    await openTask();
    await expect(retry).toBeEnabled();
    assert.equal(attempts.length, 1, "Reload or login must not replay an unconfirmed review automatically");
    await retry.click();
    await expect(dialog.getByText("审核应答与原请求不一致。", { exact: true })).toBeVisible();
    await retry.click();
    await expect(dialog).toHaveCount(0);
    assert.equal(attempts.length, 3);
    assert.match(attempts[0].review_request_id, /^review-[a-f0-9]{32}$/);
    assert.equal(attempts[0].note, "Approve this exact revision");
    for (let index = 1; index < attempts.length; index++) {
      assert.deepEqual(attempts[index], attempts[0]);
      assert.deepEqual(receipts[index], receipts[0]);
    }
    const { items: events } = await api(write, `/projects/${project}/events?after=${before}`, "GET");
    assert.equal(events.filter((event) => event.kind === "review_approve" && event.task_id === id).length, 1);
    const pending = await api(write, `/projects/${project}/changes/${change}/pending`, "GET");
    assert.equal(pending.length, 1);
    await page.reload();
    await connect(reviewer.token);
    await openTask();
    await expect(retry).toHaveCount(0);
    console.log("A single review recovered the original decision and one writeback entry after a committed response was lost, with reviewer isolation and reload recovery.");
  } finally {
    await page.close();
  }
}

export async function verifyRunnerControlRecovery(browser, read, write, api, ownerToken, platform) {
  const project = "demo";
  const title = "Runner control recovery";
  const worker = await api(write, "/agents", "POST", { project, name: "Runner control worker", scope: "write" });
  const observer = await api(write, "/agents", "POST", { project, name: "Runner control observer", scope: "read" });
  const task = await api(write, "/tasks/create", "POST", { project, title, request_id: "runner-control-ui-task" });
  const taskPath = `/projects/${project}/tasks/${task.id}`;
  async function run(workflow_id, request_id, taskStatus) {
    const binding = await api(write, "/dispatches/bindings", "POST", {
      project, base_url: platform.url, platform_project: "fixture-platform", workflow_id, runner_id: "source-runner", enabled: true,
    });
    await api(write, "/dispatches/submit", "POST", {
      project, task_id: task.id, request_id, base_url: binding.base_url, platform_project: binding.platform_project,
      workflow_id: binding.workflow_id, binding_id: binding.id, binding_version: binding.version,
    }, worker.token);
    await expect.poll(async () => (await api(write, taskPath, "GET")).status).toBe(taskStatus);
    const { dispatch } = await api(write, taskPath + "/dispatch", "GET");
    assert.equal(dispatch.request_id, request_id);
    return dispatch;
  }

  const first = await run("verify-failed", "runner-control-ui-first", "blocked");
  const { next_cursor: before } = await api(write, `/projects/${project}/events?after=0`, "GET");
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  const dialog = page.getByRole("dialog", { name: title });
  const retry = dialog.getByRole("button", { name: "重试原控制", exact: true });
  async function connect(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("textbox", { name: "搜索任务" }).fill(title);
    await page.getByRole("article", { name: title, exact: true }).getByRole("button", { name: title }).filter({ hasText: title }).click();
    await expect(dialog).toBeVisible();
  }

  try {
    await page.goto(read);
    await connect(ownerToken);
    const attempts = [];
    const receipts = [];
    await page.route("**/api/hub/v1/dispatches/reconcile", async (route) => {
      attempts.push(route.request().postDataJSON());
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      receipts.push(await response.json());
      if (attempts.length === 1) await route.abort("failed");
      else if (attempts.length === 2) await route.fulfill({ status: 200, contentType: "application/json", body: "null" });
      else await route.fulfill({ response });
    });
    await dialog.getByRole("button", { name: "恢复待领", exact: true }).click();
    await expect.poll(async () => (await api(write, taskPath, "GET")).status).toBe("todo");
    await expect(retry).toBeEnabled();

    const second = await run("verify", "runner-control-ui-second", "review");
    assert.equal(second.attempt, first.attempt + 1);
    assert.equal(second.status, "succeeded");
    await page.reload();
    await connect(observer.token);
    await expect(retry).toHaveCount(0);
    await dialog.getByRole("button", { name: "关闭", exact: true }).click();
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(ownerToken);
    await expect(dialog.getByText("运行成功", { exact: true })).toBeVisible();
    await expect(retry).toBeEnabled();
    assert.equal(attempts.length, 1, "Reload and login must not replay an unconfirmed Runner control");
    await retry.click();
    await expect(dialog.getByText("执行控制应答与原请求不一致。", { exact: true })).toBeVisible();
    await retry.click();
    await expect(retry).toHaveCount(0);
    await expect(dialog.getByText("运行成功", { exact: true })).toBeVisible();

    assert.equal(attempts.length, 3);
    assert.equal(attempts[0].action, "retry");
    assert.equal(attempts[0].request_id, first.request_id);
    assert.match(attempts[0].control_request_id, /^runner-control-[a-f0-9]{32}$/);
    assert.equal(receipts[0].attempt, first.attempt);
    for (let index = 1; index < attempts.length; index++) {
      assert.deepEqual(attempts[index], attempts[0]);
      assert.deepEqual(receipts[index], receipts[0]);
    }
    assert.equal((await api(write, taskPath, "GET")).status, "review");
    const { items: events } = await api(write, `/projects/${project}/events?after=${before}`, "GET");
    assert.equal(events.filter((event) => event.kind === "dispatch_retry_enabled" && event.task_id === task.id).length, 1);
    await page.reload();
    await connect(ownerToken);
    await expect(retry).toHaveCount(0);
    console.log("Runner retry recovered the original control receipt after reload and a newer run, with Owner isolation and one retry event.");
  } finally {
    await page.close();
  }
}

export async function verifyManualDispatchRecovery(browser, read, write, api, ownerToken, platform) {
  const project = "demo";
  const title = "Manual Runner dispatch recovery";
  const workflow_id = "manual-ui-success";
  const firstWorker = await api(write, "/agents", "POST", { project, name: "Manual dispatch Agent", scope: "write" });
  const secondWorker = await api(write, "/agents", "POST", { project, name: "Peer dispatch Agent", scope: "write" });
  const task = await api(write, "/tasks/create", "POST", { project, title, request_id: "runner-manual-ui-task" });
  const taskPath = `/projects/${project}/tasks/${task.id}`;
  const bind = (runner_id, enabled) => api(write, "/dispatches/bindings", "POST", {
    project, base_url: platform.url, platform_project: "fixture-platform", workflow_id, runner_id, enabled,
  });
  const original = await bind("source-runner", true);
  const starts = platform.starts();
  const { next_cursor: before } = await api(write, `/projects/${project}/events?after=0`, "GET");
  const page = await browser.newPage();
  page.setDefaultTimeout(8_000);
  const dialog = page.getByRole("dialog", { name: title });
  const dispatchTask = dialog.getByRole("button", { name: "派发此任务", exact: true });
  const retry = dialog.getByRole("button", { name: "重试原派发", exact: true });
  const closeTask = () => dialog.getByRole("button", { name: "关闭", exact: true }).click();
  async function connect(token) {
    await page.getByLabel("访问 Token").fill(token);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("textbox", { name: "搜索任务" }).fill(title);
    await page.getByRole("article", { name: title, exact: true }).getByRole("button", { name: title }).filter({ hasText: title }).click();
    await expect(dialog).toBeVisible();
  }

  try {
    await page.goto(read);
    await connect(firstWorker.token);
    await dialog.getByRole("combobox", { name: "工作流与 Runner", exact: true }).click();
    await page.getByRole("option", { name: "manual-ui-success · source-runner", exact: true }).click();
    const attempts = [];
    const receipts = [];
    await page.route("**/api/hub/v1/dispatches/submit", async route => {
      const input = route.request().postDataJSON();
      if (input.resume) return route.continue();
      attempts.push(input);
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      const receipt = await response.json();
      receipts.push(receipt);
      if (attempts.length === 1) await route.abort("failed");
      else if (attempts.length === 2) {
        await route.fulfill({ json: { ...receipt, target: { ...receipt.target, version: receipt.target.version + 1 } } });
      } else await route.fulfill({ response });
    });
    await dispatchTask.click();
    await expect(dialog.getByText("The connection to the API failed.", { exact: true })).toBeVisible();
    await expect.poll(async () => (await api(write, taskPath, "GET")).status).toBe("review");
    const { dispatch: settled } = await api(write, taskPath + "/dispatch", "GET");
    assert.equal(settled.status, "succeeded");
    assert.equal(settled.request_id, attempts[0].request_id);
    assert.ok(settled.run_id);
    const replaced = await bind("updated-runner", false);
    assert.equal(replaced.id, original.id);
    assert.equal(replaced.version, original.version + 1);

    await page.reload();
    await connect(secondWorker.token);
    await expect(retry).toHaveCount(0);
    await closeTask();
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(firstWorker.token);
    await expect(dialog.getByText("运行成功", { exact: true })).toBeVisible();
    await expect(retry).toBeEnabled();
    assert.equal(attempts.length, 1, "Reload and a different Agent must not submit the original dispatch automatically");
    await retry.click();
    await expect(dialog.getByText("执行派发应答与原请求不一致。", { exact: true })).toBeVisible();
    await retry.click();
    await expect(retry).toHaveCount(0);
    await expect(dialog.getByText("运行成功", { exact: true })).toBeVisible();

    assert.equal(attempts.length, 3);
    assert.match(attempts[0].request_id, /^runner-dispatch-[a-f0-9]{32}$/);
    assert.equal(attempts[0].binding_id, original.id);
    assert.equal(attempts[0].binding_version, original.version);
    const identity = ({ task_id, attempt, dispatch_key, target, input_digest }) => ({ task_id, attempt, dispatch_key, target, input_digest });
    assert.ok(receipts[0].dispatch_key);
    for (let index = 1; index < attempts.length; index++) {
      assert.deepEqual(attempts[index], attempts[0]);
      assert.deepEqual(identity(receipts[index]), identity(receipts[0]));
      assert.equal(receipts[index].run_id, settled.run_id);
      assert.equal(receipts[index].status, "succeeded");
    }
    assert.equal(receipts[0].target.runner_id, "source-runner");
    assert.equal(platform.starts() - starts, 1);
    const { items: events } = await api(write, `/projects/${project}/events?after=${before}`, "GET");
    assert.deepEqual(events.filter(event => event.task_id === task.id &&
      ["task_claimed", "task_handoff"].includes(event.kind)).map(event => event.kind), ["task_claimed", "task_handoff"]);
    await page.reload();
    await connect(firstWorker.token);
    await expect(retry).toHaveCount(0);
    assert.equal((await api(write, taskPath, "GET", undefined, ownerToken)).status, "review");
    console.log("Manual Runner dispatch recovered the original binding and settled run after reload and binding replacement, with one platform start and one handoff event.");
  } finally {
    await page.close();
  }
}
