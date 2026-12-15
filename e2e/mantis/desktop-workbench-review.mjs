// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const hub = env.WEB_REVIEW_HUB;
const platform = env.WEB_REVIEW_PLATFORM;
const task = env.WEB_REVIEW_TASK;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT));
const browser = await chromium.launch({ channel: "chrome" });
const page = await browser.newPage();
page.setDefaultTimeout(15000);
const owner = env.WEB_REVIEW_OWNER;
const executionToken = env.WEB_REVIEW_PLATFORM_TOKEN;
const viewerToken = env.WEB_REVIEW_VIEWER;
const dispatchToken = env.WEB_REVIEW_DISPATCHER;
const headers = (token) => ({ Authorization: "Bearer " + token });
async function read(base, path, token) {
  const response = await fetch(base + path, { headers: headers(token) });
  assert.equal(response.status, 200, path);
  return response.json();
}
const original = () => read(hub, "/api/hub/v1/projects/demo/tasks/" + task, owner);
const dispatcher = await read(hub, "/api/hub/v1/whoami", dispatchToken);
let credential;
let activeProject = "demo";
let address;
let token;
let session = 0;
const requests = [];
let discardedReceipt;
let replayedReceipt;

// Model the Tauri IPC boundary. The requests below go to the real Go
// services. WKWebView and native credential storage have separate tests.
await page.exposeFunction("desktopTestInvoke", async (command, args) => {
  switch (command) {
    case "local_connection_info": return { address: hub, data_dir: "desktop-acceptance" };
    case "desktop_selected_project": return activeProject;
    case "select_desktop_project": activeProject = args.project; return null;
    case "desktop_dispatch_credential": return credential?.id ?? null;
    case "save_desktop_dispatch_credential":
      assert.equal(args.token, dispatchToken);
      assert.equal(args.project, "demo");
      credential = { id: dispatcher.agent_id };
      return credential.id;
    case "desktop_dispatch_request": assert.equal(args.agent, dispatcher.agent_id); break;
    case "execution_connection": return { address, session: token ? session : null };
    case "connect_execution":
      assert.equal(args.address, platform);
      address = args.address;
      await read(address, "/api/auth/current", args.token);
      token = args.token;
      return { address, session: ++session };
    case "disconnect_execution": token = undefined; return null;
    case "local_request": break;
    default:
      if (command !== "execution_request") return null;
  }
  const execution = command === "execution_request";
  const request = execution ? args.request : args;
  const secret = execution ? token : command === "desktop_dispatch_request" ? dispatchToken : owner;
  if (execution) {
    assert.equal(request.session, session);
    requests.push(request.path);
    if (request.accept === "text/event-stream") return { status: 204 };
  }
  const response = await fetch((execution ? platform : hub) + request.path, {
    method: request.method,
    headers: { ...headers(secret), ...(request.body ? { "Content-Type": "application/json" } : {}) },
    body: request.body ?? undefined,
  });
  if (command === "desktop_dispatch_request" && request.method === "POST" && !JSON.parse(request.body).resume) {
    assert.equal(response.status, 200);
    const input = JSON.parse(request.body);
    const data = await response.json();
    if (!discardedReceipt) {
      discardedReceipt = { request: input.request_id, run: data.run_id };
      return { status: 502, body: '{"error":"fixture lost the committed dispatch reply"}' };
    }
    replayedReceipt = data;
    assert.equal(input.request_id, discardedReceipt.request);
    assert.equal(data.run_id, discardedReceipt.run);
    return { status: 200, body: JSON.stringify(data) };
  }
  return {
    status: response.status,
    content_type: response.headers.get("content-type"),
    body: execution ? Buffer.from(await response.arrayBuffer()).toString("base64") : await response.text(),
  };
});
await page.addInitScript(() => {
  window.isTauri = true;
  localStorage.setItem("loopforge.lang", "en");
  const callbacks = new Map();
  let callbackId = 0;
  window.__TAURI_INTERNALS__ = {
    metadata: { currentWindow: { label: "main" } },
    transformCallback(callback) { callbacks.set(++callbackId, callback); return callbackId; },
    unregisterCallback(id) { callbacks.delete(id); },
    async invoke(command, args = {}) {
      if (command !== "execution_request") return window.desktopTestInvoke(command, args);
      const id = Number(args.frames.toJSON().split("__CHANNEL__:")[1]);
      const callback = callbacks.get(id);
      const result = await window.desktopTestInvoke(command, { request: args.request });
      const { status, content_type, body } = result;
      const frames = [{ kind: "head", status, content_type }, ...(body ? [{ kind: "chunk", value: body }] : []), { kind: "end" }];
      frames.forEach((message, index) => callback({ index, message }));
      callback({ index: frames.length, end: true });
    },
  };
});
const connect = async (key) => {
  await page.getByLabel("执行平台地址").fill(platform);
  await page.getByLabel("执行平台个人访问 Token").fill(key);
  await page.getByRole("button", { name: "连接", exact: true }).click();
};
const sleep = () => new Promise(resolve => setTimeout(resolve, 1000));
try {
  await page.goto(hub);
  const record = await original();
  const title = record.title.replace(record.spec_key + " ", "");
  const openTask = () => page.getByRole("article", { name: title, exact: true }).getByRole("button", { name: "查看 " + title, exact: true }).click();
  await openTask();
  const detail = page.getByRole("dialog", { name: title });
  await detail.getByRole("button", { name: "配置项目派发凭证" }).click();
  await detail.getByLabel("项目可写 Agent Token").fill(dispatchToken);
  await detail.getByRole("button", { name: "保存", exact: true }).click();
  await detail.getByRole("button", { name: "派发此任务" }).click();
  await detail.getByText(/fixture lost the committed dispatch reply/).waitFor();
  await page.reload();
  await openTask();
  await detail.getByRole("button", { name: "重试原派发" }).click();
  await detail.getByRole("button", { name: "重试原派发" }).waitFor({ state: "hidden" });
  assert.ok(replayedReceipt);

  await detail.getByRole("button", { name: /^查看运行 / }).click();
  await connect(viewerToken);
  await page.getByRole("heading", { name: "Runs", exact: true }).waitFor();
  await page.getByRole("button", { name: "Back to Hub task" }).waitFor();

  const runId = new URL(page.url()).hash.split("/")[3].split("?")[0];
  const getRun = () => read(platform, "/api/runs/" + runId, executionToken);
  for (let i = 0; i < 120; i++) {
    const run = await getRun();
    if (run.nodes.gate?.status === "waiting_approval") break;
    assert.ok(!["failed", "succeeded", "cancelled"].includes(run.status), run.status);
    await sleep();
  }
  assert.equal((await getRun()).nodes.gate.status, "waiting_approval");
  const gate = page.locator("article").filter({ hasText: "Human review" });
  await gate.waitFor();
  assert.equal(await gate.getByRole("button", { name: "Approve node" }).count(), 0);
  const denied = await fetch(platform + "/api/runs/" + runId + "/approve", {
    method: "POST", headers: { ...headers(viewerToken), "Content-Type": "application/json" },
    body: JSON.stringify({ nodeId: "gate" }),
  });
  assert.equal(denied.status, 403);

  await page.getByRole("button", { name: "更换执行连接" }).click();
  await connect(executionToken);
  await gate.getByRole("button", { name: "Approve node" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Confirm", exact: true }).click();
  for (let i = 0; i < 30 && (await original()).status !== "review"; i++) await sleep();
  assert.equal((await original()).status, "review");
  await page.getByRole("button", { name: "Back to Hub task" }).click();
  await detail.getByRole("button", { name: "审核通过", exact: true }).click();
  await detail.waitFor({ state: "hidden" });
  assert.equal((await original()).status, "done");

  await page.getByRole("link", { name: "Execution", exact: true }).click();
  const project = page.getByRole("combobox", { name: "项目", exact: true });
  await project.click();
  await page.getByRole("option", { name: "second", exact: true }).click();
  await page.waitForURL(/hubProject=second/);
  await page.reload();
  await page.getByText("No matching runs", { exact: true }).waitFor();
  assert.match(new URL(page.url()).hash, /project=second-execution/);
  assert.ok(requests.some(path => path.startsWith("/api/runs?projectId=second-execution")));
  assert.equal(await page.getByRole("button", { name: "Back to Hub task" }).count(), 0);
  assert.equal(page.context().pages().length, 1);

  const agents = await read(hub, "/api/hub/v1/projects/demo/agents", owner);
  const instance = agents.find(item => item.instance?.definition_id === "web-review-codex");
  assert.ok(instance?.instance?.exited_at);
  console.log(JSON.stringify({ run: runId, instance: instance.agent_id, task, projects: ["demo", "second"], viewerApproval: denied.status }));
} finally {
  await browser.close();
}
