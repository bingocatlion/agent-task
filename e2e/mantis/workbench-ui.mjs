// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

export async function verifyWorkbench({ owner, reader, base, project, env, go, wait, select, confirm, capture }) {
  const click = (page, name) => page.getByRole("button", { name, exact: true }).click();
  await go(owner, "#/projects?project=" + project);
  await wait(owner.getByRole("tab", { name: "LOOPs", exact: true }));
  await owner.getByRole("tab", { name: "LOOPs", exact: true }).click();
  await owner.getByRole("searchbox", { name: "Search LOOPs" }).fill("gated");
  await select(owner, "Source", "Built-in templates");
  const row = owner.getByRole("row").filter({ hasText: "MUI gated template" });
  await click(row, "Copy to project");
  const copy = owner.getByRole("dialog", { name: "Copy LOOP" });
  await copy.getByLabel("LOOP name").fill("MUI published LOOP");
  const clonedResponse = owner.waitForResponse(resp => new URL(resp.url()).pathname === "/api/workflows/mui-gated-template/clone");
  await click(copy, "Copy LOOP");
  const cloned = await clonedResponse;
  assert.equal(cloned.status(), 201);
  const original = await cloned.json();
  const flowPath = "/api/workflows/" + original.id;
  await wait(owner.getByRole("region", { name: "Workflow canvas" }));
  await select(owner, "Source node", "Complete execution");
  await select(owner, "Target node", "Produce evidence");
  await click(owner, "Add connection");
  await wait(owner.getByText("Remove the cycle in the workflow before publishing.", { exact: true }));
  assert.equal(await owner.getByRole("button", { name: "Publish LOOP", exact: true }).isEnabled(), false);
  await click(owner, "Discard changes");
  await click(owner, "AI design");
  const assistant = owner.getByRole("dialog", { name: "AI workflow assistant" });
  await assistant.frameLocator("iframe").getByRole("textbox", { name: "描述要编排的流程" }).waitFor({ state: "visible" });
  await click(assistant, "Close");
  await owner.getByRole("region", { name: "Workflow canvas" }).getByRole("button", { name: /Produce evidence/ }).click();
  const program = "printf 'mui-designer-evidence\\n'";
  await owner.getByRole("textbox", { name: "Script", exact: true }).fill(program);
  await wait(owner.getByText("Unsaved changes", { exact: true }));
  await owner.reload({ waitUntil: "domcontentloaded" });
  await wait(owner.getByText("Unsaved changes", { exact: true }));
  assert.equal(await owner.getByRole("textbox", { name: "Script", exact: true }).inputValue(), program);
  await capture(owner, "03-mui-workflow-draft");
  const save = owner.waitForResponse(resp => resp.request().method() === "PUT" && new URL(resp.url()).pathname === "/api/workflows");
  await click(owner, "Save draft");
  assert.equal((await save).status(), 200);
  const publish = owner.waitForResponse(resp => new URL(resp.url()).pathname === flowPath + "/publish");
  await click(owner, "Publish LOOP");
  const published = await publish;
  assert.equal(published.status(), 200);
  const definition = await published.json();
  assert.equal(definition.nodes.find(node => node.id === "produce").script, program);
  assert.deepEqual(definition.edges, original.edges, "editing one property preserves older workflow connections");

  const route = "#/workflows/" + original.id + "?project=" + project;
  await go(reader, route);
  await wait(reader.getByRole("region", { name: "Workflow canvas" }));
  assert.equal(await reader.getByRole("button", { name: "Save draft" }).count(), 0);
  const refused = await reader.request.put(base + "/api/workflows", { data: { ...definition, name: "Unauthorised overwrite" } });
  assert.equal(refused.status(), 403);

  await click(owner, "Run this LOOP");
  await select(owner, "Runner", "mui-real-runner");
  const start = owner.waitForResponse(resp => resp.request().method() === "POST" && new URL(resp.url()).pathname === "/api/runs");
  await click(owner, "Start execution");
  const started = await start;
  assert.equal(started.status(), 201);
  const run = await started.json();
  assert.equal(run.workflowId, original.id);
  assert.equal(run.workflowSnapshot.revision, definition.revision);
  assert.equal(run.executionContext.executionRunnerId, env.MANTIS_TEST_RUNNER);
  await wait(owner.getByText("Awaiting approval", { exact: true }));
  await click(owner, "Approve node");
  await confirm(owner, "Approve node", true);
  await wait(owner.locator("article").filter({ hasText: "Complete execution" }).getByText("mui-runner-approved", { exact: true }));
  const final = await (await owner.request.get(base + "/api/runs/" + run.id)).json();
  assert.equal(final.status, "succeeded");
  assert.ok(final.artifacts.length > 0);
  const artifact = final.artifacts.find(item => item.nodeId === "produce") ?? final.artifacts[0];
  const artifactPath = "/api/runs/" + run.id + "/artifacts/" + artifact.id;
  assert.match(await (await owner.request.get(base + artifactPath)).text(), /mui-designer-evidence/);

  await go(owner, route);
  await click(owner, "Revision history");
  await owner.getByRole("combobox", { name: "Revision" }).click();
  await owner.getByRole("option", { name: /r1 ·/ }).click();
  await click(owner, "Restore as draft");
  const restore = owner.waitForResponse(resp => new URL(resp.url()).pathname.endsWith("/restore"));
  await click(owner, "Confirm restore");
  assert.equal((await restore).status(), 200);
  await wait(owner.getByText("Draft", { exact: true }));
  const restored = await (await owner.request.get(base + flowPath)).json();
  assert.ok(restored.revision > definition.revision);
  assert.equal(restored.nodes.find(node => node.id === "produce").script, original.nodes.find(node => node.id === "produce").script);
  await capture(owner, "04-mui-workflow-restored");

  await click(owner, "Appearance");
  let appearance = owner.getByRole("dialog", { name: "Appearance settings" });
  await click(appearance, "Ocean");
  await click(appearance, "Done");
  const stored = await owner.request.post(env.MANTIS_TEST_CONVERSATION + "?run=" + run.id);
  assert.equal(stored.status(), 204);
  await owner.goto(base + "/chatbot/?session=mui-workbench-proof", { waitUntil: "domcontentloaded" });
  await wait(owner.getByText("The approved workflow produced evidence.", { exact: true }));
  assert.equal(await owner.locator("[data-workbench-skin]").getAttribute("data-workbench-skin"), "ocean");
  await wait(owner.locator(".composer.MuiPaper-root"));
  await capture(owner, "05-mui-chat-workbench");
  const composer = owner.getByRole("textbox", { name: "消息", exact: true });
  await composer.fill("Read the marker for this browser check.");
  await owner.reload({ waitUntil: "domcontentloaded" });
  await wait(owner.getByText("The approved workflow produced evidence.", { exact: true }));
  assert.equal(await composer.inputValue(), "Read the marker for this browser check.");
  let streamCut = false;
  await owner.route("**/api/assistant/sessions/mui-workbench-proof/generation?stream=1", async route => {
    if (!streamCut) {
      streamCut = true;
      await route.abort("failed");
    } else await route.continue();
  });
  await click(owner, "发送消息");
  await wait(owner.getByRole("button", { name: "停止生成", exact: true }));
  await composer.fill("A queued browser message.");
  await wait(owner.getByRole("button", { name: "排队发送", exact: true }));
  await click(owner, "排队发送");
  const queue = owner.getByRole("region", { name: "排队中的消息" });
  await wait(queue.getByText("A queued browser message.", { exact: true }));
  await click(queue, "删除");
  await wait(owner.getByText("workbench-live-proof", { exact: true }));
  assert.ok(streamCut, "browser reconnected after the chat event stream was interrupted");
  const history = await (await owner.request.get(base + "/api/assistant/sessions/mui-workbench-proof")).json();
  const response = history.messages.at(-1);
  assert.match(response.content, /workbench-live-proof/);
  assert.ok(response.activity.some(item => item.tool === "Bash"), "persisted assistant tool evidence");

  await click(owner, "查看会话产物");
  const artifacts = owner.getByRole("complementary", { name: "会话产物" });
  await wait(artifacts);
  await wait(artifacts.getByText("MUI published LOOP", { exact: true }));
  await capture(owner, "06-mui-chat-artifacts");
  await artifacts.getByRole("button", { name: /MUI published LOOP/ }).click();
  const nodePanel = artifacts.getByRole("region", { name: "LOOP 运行过程" });
  await nodePanel.getByRole("button", { name: /Produce evidence/ }).click();
  const preview = nodePanel.getByRole("button", { name: "预览 " + (artifact.path || artifact.name), exact: true });
  await preview.click();
  await wait(nodePanel.getByText(/mui-designer-evidence/));
  const [download] = await Promise.all([
    owner.waitForEvent("download"),
    click(nodePanel.getByRole("group", { name: "产物操作", exact: true }), "下载文件"),
  ]);
  assert.match(await readFile(await download.path(), "utf8"), /mui-designer-evidence/);
  await owner.setViewportSize({ width: 390, height: 844 });
  await owner.locator(".artifact-panel[data-compact]").waitFor({ state: "visible" });
  await capture(owner, "07-mui-chat-mobile");
  const measured = await owner.evaluate(() => ({
    viewport: innerWidth, content: document.documentElement.scrollWidth,
    outside: [...document.querySelectorAll("body *")].filter(node => {
      const rect = node.getBoundingClientRect();
      return rect.width > 0 && rect.right > innerWidth + 2;
    }).slice(0, 8).map(node => node.getAttribute("class") || node.tagName),
  }));
  assert.ok(measured.content <= measured.viewport, "chat fits a 390 px viewport: " + JSON.stringify(measured));
  await owner.setViewportSize({ width: 1350, height: 900 });
  await owner.reload({ waitUntil: "domcontentloaded" });
  await wait(owner.getByText("The approved workflow produced evidence.", { exact: true }));
  const header = owner.getByRole("banner").filter({ hasText: "Execution" });
  await click(header, "Appearance");
  appearance = owner.getByRole("dialog", { name: "Appearance settings" });
  await click(appearance, "Reset to default");
  await click(appearance, "Done");
  console.log(JSON.stringify({ workbench: { workflow: original.id, publishedRevision: definition.revision,
    restoredRevision: restored.revision, run: run.id, artifact: artifactPath, chatSession: "mui-workbench-proof" } }));
  return run.id;
}
