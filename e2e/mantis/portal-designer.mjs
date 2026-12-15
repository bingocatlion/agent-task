// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const { PORTAL_BASE: base, PORTAL_EXECUTION_PASSWORD: password, PORTAL_CHAT_RUNNER: runner,
  MANTIS_EXECUTION_PLAYWRIGHT } = process.env;
const { chromium } = await import(pathToFileURL(MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });
const origin = new URL(base).origin;
const mount = new URL(base).pathname;
const project = "portal-first";
const workflow = project + "-gate";
const expected = "Mantis AI 复核";
const description = "现有未保存说明，编排助手必须保留。";
const prompt = "保留当前流程和说明。请只在 gate 节点之后添加一个人工审批节点，id 使用 assisted-review，" +
  "名称为「" + expected + "」，并添加 gate 到 assisted-review 的成功连线。提交一份增量流程草稿。";

try {
  const context = await browser.newContext();
  const page = await context.newPage();
  page.setDefaultTimeout(20_000);
  const login = await page.request.post(base + "api/auth/password", {
    headers: { Origin: origin }, data: { login: "portal-execution-user", password },
  });
  assert.equal(login.status(), 200, await login.text());
  const api = async path => {
    const response = await page.request.get(base + "api/" + path);
    assert.equal(response.status(), 200, await response.text());
    return response.json();
  };
  const before = await api("workflows/" + workflow);
  const events = [];
  const errors = [];
  page.on("response", response => events.push({
    url: new URL(response.url()), status: response.status(), contentType: response.headers()["content-type"],
  }));
  page.on("pageerror", error => errors.push(error.message));

  await page.goto(base);
  await page.getByRole("link", { name: "执行平台", exact: true }).click();
  await page.getByRole("tab", { name: "LOOP 工作流", exact: true }).click();
  await page.getByRole("link", { name: project + " workflow", exact: true }).click();
  await page.getByLabel("描述", { exact: true }).fill(description);
  await page.getByRole("button", { name: "AI 编排", exact: true }).click();
  const frame = page.frameLocator('iframe[title="AI 编排对话"]');
  await frame.getByRole("button", { name: "CLI", exact: true }).click();
  await frame.getByText("Codex", { exact: true }).last().click();
  await frame.getByLabel("描述要编排的流程").fill(prompt);
  const starting = page.waitForResponse(response => response.url() === base + "api/assistant/generations" &&
    response.request().method() === "POST");
  await frame.getByLabel("发送编排要求").click();
  const started = await starting;
  assert.equal(started.status(), 202, await started.text());
  const { id, sessionId, executionTarget } = await started.json();
  const input = started.request().postDataJSON();
  assert.equal(executionTarget.runnerId, runner);
  assert.equal(input.surface, "sop-designer");
  assert.equal(input.workflowId, workflow);
  assert.equal(input.projectId, project);
  assert.equal(input.canvas.description, description);
  assert.equal(input.canvas.nodes[0].id, "gate");

  const apply = page.getByRole("button", { name: "替换画布草稿", exact: true });
  await apply.waitFor({ timeout: 95_000 });
  assert.equal((await api("workflows/" + workflow)).revision, before.revision);
  await apply.click();
  assert.equal((await api("workflows/" + workflow)).revision, before.revision);
  const saving = page.waitForResponse(response => response.url() === base + "api/workflows" &&
    response.request().method() === "PUT");
  await page.getByRole("button", { name: "保存草稿", exact: true }).click();
  const savedResponse = await saving;
  assert.equal(savedResponse.status(), 200, await savedResponse.text());
  const saved = await api("workflows/" + workflow);
  assert.ok(saved.revision > before.revision);
  assert.equal(saved.description, description);
  assert.ok(saved.nodes.some(node => node.id === "gate" && node.name === before.nodes[0].name));
  assert.ok(saved.nodes.some(node => node.id === "assisted-review" && node.name === expected && node.type === "approval"));
  assert.ok(saved.edges.some(edge => edge.source === "gate" && edge.target === "assisted-review"));
  const record = await api("assistant/sessions/" + sessionId + "/generation");
  assert.equal(record.status, "completed");
  assert.ok(events.some(event => event.url.pathname === mount + "api/assistant/sessions/" + sessionId + "/generation" &&
    event.url.searchParams.get("stream") === "1" && event.contentType?.startsWith("text/event-stream")));
  const wrongCanvas = await page.request.post(base + "api/assistant/generations", {
    headers: { Origin: origin }, data: { ...input, sessionId, workflowId: project + "-other",
      messages: [{ role: "user", content: "继续修改当前 LOOP。" }] },
  });
  assert.equal(wrongCanvas.status(), 409);
  const publication = page.waitForResponse(response => response.url() === base + "api/workflows/" + workflow + "/publish");
  await page.getByRole("button", { name: "发布 LOOP", exact: true }).click();
  const publishedResponse = await publication;
  assert.equal(publishedResponse.status(), 200, await publishedResponse.text());
  const published = await api("workflows/" + workflow);
  assert.equal(published.revision, published.publishedRevision);
  assert.ok(published.nodes.some(node => node.id === "assisted-review"));

  await page.reload();
  await page.getByRole("button", { name: "AI 编排", exact: true }).click();
  await frame.getByText(prompt, { exact: true }).waitFor();
  await frame.getByRole("button", { name: "重新放到画布", exact: true }).waitFor();
  assert.equal(await apply.count(), 0);
  const ready = await api("assistant/sessions?surface=sop-designer&projectId=" + project + "&workflowId=" + workflow);
  assert.ok(ready.some(item => item.id === sessionId));
  const other = await api("assistant/sessions?surface=sop-designer&projectId=portal-second&workflowId=portal-second-gate");
  assert.ok(!other.some(item => item.id === sessionId));
  assert.deepEqual(errors, []);
  console.log(JSON.stringify({ mount, runner, project, workflow, generation: id, session: sessionId,
    acceptedRevision: saved.revision, publishedRevision: published.revision, originalNode: "gate",
    newNode: "assisted-review", mismatchedWorkflowStatus: 409, reopened: true }));
} finally {
  await browser.close();
}
