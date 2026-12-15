// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const fixture = JSON.parse(process.env.MANTIS_WORKSPACE_SDK_FIXTURE);
const { chromium } = await import(pathToFileURL(process.env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: process.env.MANTIS_EXECUTION_CHROMIUM ?? "chrome", headless: true });
const workspace = "/api/runs/" + fixture.run + "/workspace";
const filename = fixture.file;

async function pageWithSession(origin, base, cookie) {
  const context = await browser.newContext({ viewport: { width: 1340, height: 870 } });
  await context.addCookies([{ name: "agentflow_user", value: cookie, domain: new URL(origin).hostname, path: base + "/", httpOnly: true }]);
  await context.addInitScript(() => {
    window.sdkRequests = [];
    window.workspaceChannels = [];
    const open = window.fetch;
    window.fetch = (input, options) => {
      const { pathname: path, search } = new URL(input instanceof Request ? input.url : input, location.href);
      if (path.includes("/api/runs/") && path.includes("/workspace")) {
        const row = {
          path, search, method: input instanceof Request ? input.method : options?.method ?? "GET",
          wasm: input instanceof Request && input.mode === "same-origin" &&
            input.credentials === "same-origin" && input.redirect === "error",
          keepalive: input instanceof Request && input.keepalive,
        };
        window.sdkRequests.push(row);
        if (path.endsWith("/release") && row.method === "POST") {
          sessionStorage.setItem("workspace-release", JSON.stringify(row));
        }
      }
      return open.call(window, input, options);
    };
    const Channel = window.BroadcastChannel;
    window.BroadcastChannel = class extends Channel {
      constructor(name) {
        super(name);
        if (name.startsWith("mantis-workspace-")) window.workspaceChannels.push(name);
      }
    };
  });
  const page = await context.newPage();
  const recentErrors = [];
  page.on("pageerror", error => recentErrors.push(error.message));
  page.on("console", msg => {
    if (msg.type() === "error") recentErrors.push(msg.text());
  });
  page.on("response", async response => {
    const url = new URL(response.url());
    if (response.status() >= 400 && url.pathname.includes("/workspace/")) {
      recentErrors.push(response.status() + " " + url.pathname + url.search + " " + await response.text().catch(() => ""));
    }
  });
  page.diagnostics = recentErrors;
  page.setDefaultTimeout(20000);
  return page;
}

async function waitForCall(page, method, path) {
  await page.waitForFunction(({ method, path }) => sdkRequests.some(item => item.path === path && item.method === method), { method, path });
  const seen = await page.evaluate(({ method, path }) => sdkRequests.filter(item => item.path === path && item.method === method), { method, path });
  assert.ok(seen.every(item => item.wasm), method + " " + path + " must use Rust WASM");
}

async function requestBridge(page, path, method = "GET", input) {
  return page.evaluate(({ path, method, input }) => new Promise((resolve, reject) => {
    const channel = new BroadcastChannel(workspaceChannels[0]);
    const id = Math.floor(Math.random() * 1e9) + 1e9;
    const deadline = setTimeout(() => {
      channel.close();
      reject(new Error(method + " " + path + " did not receive a bridge result"));
    }, 12000);
    channel.onmessage = ({ data }) => {
      if (data?.kind !== "response" || data.id !== id) return;
      clearTimeout(deadline);
      channel.close();
      resolve({ status: data.status, body: data.body });
    };
    channel.postMessage({ kind: "request", id, path, method, ...(input === undefined ? {} : { body: JSON.stringify(input) }) });
  }), { path, method, input });
}

async function verifyDeployment(origin, base, label, expectedStart) {
  const lead = await pageWithSession(origin, base, fixture.owner);
  const reader = await pageWithSession(origin, base, fixture.viewer);
  const entry = origin + base + "/vscode.html?run=" + encodeURIComponent(fixture.run);
  const target = base + workspace;
  const fileURL = workspace + "/file?" + new URLSearchParams({ path: filename });
  const uiText = "saved by the " + label + " VS Code editor";
  try {
    for (const page of [lead, reader]) {
      const doc = await page.goto(entry);
      assert.equal(doc.status(), 200);
      const meta = await page.locator('meta[name="mantis-legacy-sdk"]').getAttribute("content");
      assert.equal(new URL(meta, entry).pathname.startsWith(base + "/execution-sdk/"), true);
      await page.waitForFunction(() => window.agentflowIDEWorkbench && workspaceChannels.length === 1);
      await page.locator(".monaco-workbench").waitFor();
      await waitForCall(page, "GET", target);
      await waitForCall(page, "POST", target + "/use");
      const original = await requestBridge(page, fileURL);
      assert.equal(original.status, 200, JSON.stringify(original.body));
      await page.locator(".explorer-folders-view").getByText(filename, { exact: true }).click();
      await waitForCall(page, "GET", target + "/file");
      await page.locator(".view-line").filter({ hasText: expectedStart }).first().waitFor();
    }
    assert.equal(await reader.locator('button[aria-label="新建终端"]').isDisabled(), true);

    const list = await requestBridge(lead, workspace + "/log");
    assert.equal(list.status, 200);
    const commit = list.body.commits.find(row => row.message === "baseline");
    assert.ok(commit);
    const files = await requestBridge(lead, workspace + "/commit?id=" + encodeURIComponent(commit.id));
    assert.equal(files.status, 200);
    assert.ok(files.body.files.some(row => row.path === filename));
    const historic = await requestBridge(lead, fileURL + "&ref=" + encodeURIComponent(commit.id));
    assert.equal(historic.status, 200);
    assert.equal(historic.body.content, "baseline\n");
    await waitForCall(lead, "GET", target + "/log");
    await waitForCall(lead, "GET", target + "/commit");
    const crossRun = await requestBridge(lead, "/api/runs/other-run/workspace/file?path=blocked");
    assert.equal(crossRun.status, 403);
    assert.equal(await lead.evaluate(() => sdkRequests.some(item => item.path.includes("other-run"))), false);
    const unsupported = await requestBridge(lead, fileURL + "&unsupported_sdk_fixture=1");
    assert.equal(unsupported.status, 503);
    assert.equal(await lead.evaluate(() => sdkRequests.some(item => item.search.includes("unsupported_sdk_fixture"))), false);

    const before = await requestBridge(lead, fileURL);
    assert.equal(before.status, 200);
    const write = { path: filename, content: uiText, expectedSha256: before.body.sha256 };
    assert.equal((await requestBridge(reader, workspace + "/file", "PUT", write)).status, 403);
    const saved = lead.waitForResponse(response =>
      new URL(response.url()).pathname === target + "/file" && response.request().method() === "PUT");
    await lead.evaluate(async text => {
      const cmd = window.agentflowIDEWorkbench.commands;
      await cmd.executeCommand("editor.action.selectAll");
      await cmd.executeCommand("type", { text });
      await cmd.executeCommand("workbench.action.files.save");
    }, uiText);
    assert.equal((await saved).status(), 200);
    await waitForCall(lead, "PUT", target + "/file");
    const current = await requestBridge(lead, fileURL);
    assert.equal(current.body.content.trim(), uiText);
    assert.equal((await requestBridge(lead, workspace + "/file", "PUT", write)).status, 409);
    assert.equal((await requestBridge(lead, fileURL)).body.sha256, current.body.sha256);
    const search = await requestBridge(lead, workspace + "/search?" + new URLSearchParams({ q: uiText }));
    assert.equal(search.status, 200);
    assert.ok(search.body.results.some(match => match.path === filename));
    await waitForCall(lead, "GET", target + "/search");

    const terminal = workspace + "/terminal";
    assert.equal((await requestBridge(reader, terminal, "POST", { operation: "open" })).status, 403);
    const open = lead.waitForResponse(response => {
      const request = response.request();
      return new URL(response.url()).pathname === target + "/terminal" && request.method() === "POST" &&
        request.postDataJSON()?.operation === "open";
    });
    await lead.locator('button[aria-label="新建终端"]').click();
    const opened = await open;
    assert.equal(opened.status(), 200, await opened.text());
    const terminalId = (await opened.json()).id;
    await lead.locator(".xterm-helper-textarea").last().waitFor({ state: "attached" });
    const marker = "MANTIS_" + label.toUpperCase() + "_PTY";
    let terminalOutput = "";
    const output = lead.waitForResponse(async response => {
      const request = response.request();
      if (new URL(response.url()).pathname !== target + "/terminal" || request.method() !== "POST" ||
          request.postDataJSON()?.operation !== "read" || !response.ok()) return false;
      const { data } = await response.json();
      // The shell receives the marker as separate arguments. It occurs as
      // one token only in the output, including if a read splits the token.
      terminalOutput = (terminalOutput + Buffer.from(data || "", "base64").toString("utf8")).slice(-4096);
      return terminalOutput.includes(marker);
    });
    await lead.locator(".xterm-screen").last().click();
    await lead.keyboard.type("printf '%s%s\\n' MANTIS_ " + marker.slice("MANTIS_".length));
    await lead.keyboard.press("Enter");
    assert.equal((await output).status(), 200);
    await waitForCall(lead, "POST", target + "/terminal");
    const closed = lead.waitForResponse(response => {
      const request = response.request();
      const close = new URL(response.url()).pathname === target + "/terminal" && request.method() === "POST";
      return close && request.postDataJSON()?.operation === "close" && request.postDataJSON()?.id === terminalId;
    });
    await lead.evaluate(() => window.agentflowIDEWorkbench.commands.executeCommand("workbench.action.terminal.kill"));
    assert.equal((await closed).status(), 200);

    await lead.evaluate(() => addEventListener("pagehide", () => sessionStorage.setItem("workspace-pagehide", "yes"), { once: true }));
    await lead.goto(origin + base + "/vscode.html");
    const released = await lead.evaluate(() => {
      const pagehide = sessionStorage.getItem("workspace-pagehide");
      if (pagehide !== "yes") throw new Error("Browser did not dispatch pagehide");
      return JSON.parse(sessionStorage.getItem("workspace-release"));
    });
    assert.ok(released, "Pagehide did not issue a release request");
    assert.equal(released.wasm, true);
    assert.equal(released.keepalive, true);
    return { prefix: base || "/", readWrite: true, viewerWriteStatus: 403, viewerTerminalStatus: 403,
      staleSaveStatus: 409, gitCommit: commit.id, terminalResponded: true, terminalClosed: true,
      crossRunStatus: 403, unregisteredQueryStatus: 503, releasedOnClose: true, digest: current.body.sha256 };
  } catch (error) {
    for (const page of [lead, reader]) {
      console.error(label, page.diagnostics.slice(-6));
      console.error(await page.evaluate(() => ({
        requests: window.sdkRequests?.slice(-18),
        visible: document.body?.innerText?.slice(-1800),
      })).catch(() => null));
    }
    throw error;
  } finally {
    await Promise.all([lead.context().close(), reader.context().close()]);
  }
}

async function verifyWithoutWasm() {
  const base = fixture.mount;
  const page = await pageWithSession(fixture.portal, base, fixture.viewer);
  const entry = fixture.portal + base + "/vscode.html?run=" + encodeURIComponent(fixture.run);
  try {
    await page.route(entry, async route => {
      const response = await route.fetch();
      const html = await response.text();
      const source = html.replace(/<meta name="mantis-legacy-sdk"[^>]*>/, "");
      assert.notEqual(source, html);
      await route.fulfill({ response, body: source });
    });
    await page.goto(entry);
    await page.waitForFunction(() => window.agentflowIDEWorkbench && workspaceChannels.length === 1);
    await page.locator(".explorer-folders-view").getByText(filename, { exact: true }).click();
    const file = target => target.path === base + workspace + "/file" && target.method === "GET";
    await page.waitForFunction(({apiPath}) => sdkRequests.some(row => row.path === apiPath && row.method === "GET"),
      {apiPath: base + workspace + "/file"});
    const traces = await page.evaluate(() => sdkRequests);
    assert.ok(traces.some(row => file(row) && !row.wasm));
    assert.ok(traces.every(row => row.path.startsWith(base + workspace)));
    assert.equal(await page.locator('meta[name="mantis-legacy-sdk"]').count(), 0);
    return { prefix: base, workerBridge: true, rawRequestsFromParent: true, readOnly: true };
  } finally {
    await page.context().close();
  }
}

try {
  const local = await verifyDeployment(fixture.execution, "", "local", "workspace change");
  const team = await verifyDeployment(fixture.portal, fixture.mount, "team", "saved by the local VS Code editor");
  const unbundled = await verifyWithoutWasm();
  console.log(JSON.stringify({ run: fixture.run, runner: fixture.runner, file: filename, engine: "Chromium", database: "SQLite",
    transport: "Rust WASM over the VS Code extension bridge", local, team, unbundled }));
} finally {
  await browser.close();
}
