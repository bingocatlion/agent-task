// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile, rename, writeFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { executionRouteAudit } from "./execution-route-audit.mjs";

const env = process.env;
const base = env.PORTAL_BASE;
const origin = new URL(base).origin;
const site = env.PORTAL_EXECUTION_ADDRESS;
const team = "api/mantis-portal/";
const hub = project => base + team + "hub/" + project + "/api/hub/v1/";
const first = "portal-first";
const second = "portal-second";
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });
const routeAudit = executionRouteAudit(base);

async function verifyAssetUploads(page, link) {
  const uploads = [];
  for (const { kind, route, menu, size } of [
    { kind: "skill", route: "skills", menu: "skills", size: 8 * 1024 * 1024 },
    { kind: "mcp", route: "mcp-servers", menu: "mcp", size: 768 * 1024 },
  ]) {
    const id = "portal-upload-" + kind;
    const baseAsset = { id, name: id, projectId: first };
    const seed = await page.request.put(base + "api/" + route, {
      headers: { Origin: origin },
      data: kind === "skill" ? { ...baseAsset, content: "# Upload fixture" }
        : { ...baseAsset, scope: "project", transport: "stdio", command: "true" },
    });
    assert.equal(seed.status(), 200, await seed.text());
    const path = base + "api/" + route + "/" + id + "/files";
    const fixture = Buffer.alloc(size);
    fixture.write("MANTIS-UPLOAD", 128 * 1024 - 5);
    const payload = (buffer, name = "fixture.bin") => ({ name, mimeType: "application/octet-stream", buffer });
    await page.goto(link("admin", menu));
    const files = page.getByRole("row").filter({ hasText: id }).getByRole("button", { name: "文件", exact: true });
    const open = async () => {
      await files.click();
      await page.getByRole("button", { name: "替换文件", exact: true }).click();
      return page.getByRole("dialog", { name: "替换文件" });
    };
    const nestedName = "验收 #100%.bin";
    const nestedPath = "references/" + nestedName;
    const nestedBytes = Buffer.from([0, 255, 3, 128, 11]);
    let dialog = await open();
    const field = dialog.locator('input[type="file"]');
    await field.setInputFiles([payload(fixture), payload(Buffer.alloc(0), "empty.bin")]);
    await field.evaluate((input, { nestedName, nestedPath, bytes }) => {
      const transfer = new DataTransfer();
      for (const file of input.files) transfer.items.add(file);
      const nested = new File([new Uint8Array(bytes)], nestedName);
      Object.defineProperty(nested, "webkitRelativePath", { value: nestedPath });
      transfer.items.add(nested);
      input.files = transfer.files;
      input.dispatchEvent(new Event("change", { bubbles: true }));
    }, { nestedName, nestedPath, bytes: [...nestedBytes] });
    const [posted] = await Promise.all([
      page.waitForResponse(reply => reply.url() === path && reply.request().method() === "POST"),
      dialog.getByRole("button", { name: "上传", exact: true }).click(),
    ]);
    assert.equal(posted.status(), 200, await posted.text());
    assert.match(posted.request().headers()["content-type"], /^multipart\/form-data; boundary=/);
    const manifest = await posted.json();
    const sha256 = createHash("sha256").update(fixture).digest("hex");
    assert.equal(manifest.fileRefs.find(file => file.path === "fixture.bin").sha256, sha256);
    assert.equal(manifest.fileRefs.find(file => file.path === "empty.bin").size, 0);
    const nestedDigest = createHash("sha256").update(nestedBytes).digest("hex");
    assert.equal(manifest.fileRefs.find(file => file.path === nestedPath).sha256, nestedDigest);
    await dialog.waitFor({ state: "hidden" });
    const inspect = async () => {
      const downloaded = await page.request.get(path + "/fixture.bin");
      assert.equal(downloaded.status(), 200, await downloaded.text());
      assert.deepEqual(await downloaded.body(), fixture);
    };
    await inspect();
    let cancelled = false;
    if (kind === "skill") {
      dialog = await open();
      const arrived = Promise.withResolvers();
      const release = Promise.withResolvers();
      await page.route(path, async route => {
        arrived.resolve();
        await release.promise;
        await route.abort("aborted").catch(() => undefined);
      }, { times: 1 });
      try {
        await dialog.locator('input[type="file"]').setInputFiles(payload(Buffer.alloc(size)));
        await dialog.getByRole("button", { name: "上传", exact: true }).click();
        await arrived.promise;
        await dialog.getByRole("button", { name: "取消上传", exact: true }).click();
        await dialog.getByRole("button", { name: "取消", exact: true }).waitFor();
        cancelled = true;
      } finally {
        release.resolve();
      }
      await dialog.getByRole("button", { name: "取消", exact: true }).click();
      await inspect();
    }
    const encodedNestedPath = path + "/references/" + encodeURIComponent(nestedName);
    const nestedRow = page.getByRole("row").filter({ has: page.getByRole("cell", { name: nestedPath, exact: true }) });
    await files.click();
    const nestedDownload = nestedRow.getByRole("button", { name: "下载", exact: true });
    const [saved] = await Promise.all([page.waitForEvent("download"), nestedDownload.click()]);
    assert.equal(saved.suggestedFilename(), nestedName);
    assert.deepEqual(await readFile(await saved.path()), nestedBytes);

    let downloadCancelled = false;
    if (kind === "skill") {
      const arrived = Promise.withResolvers();
      const release = Promise.withResolvers();
      await page.route(encodedNestedPath, async route => {
        arrived.resolve();
        await release.promise;
        await route.abort("aborted").catch(() => undefined);
      }, { times: 1 });
      try {
        await nestedDownload.click();
        await arrived.promise;
        await page.getByRole("button", { name: "取消下载", exact: true }).click();
        await page.getByRole("button", { name: "取消下载", exact: true }).waitFor({ state: "detached" });
        downloadCancelled = true;
      } finally {
        release.resolve();
      }
    }
    await nestedRow.getByRole("button", { name: "删除", exact: true }).click();
    const [deleted] = await Promise.all([
      page.waitForResponse(reply => reply.url() === encodedNestedPath && reply.request().method() === "DELETE"),
      page.getByRole("dialog", { name: "删除文件", exact: true }).getByRole("button", { name: "确认", exact: true }).click(),
    ]);
    assert.equal(deleted.status(), 200, await deleted.text());
    assert.ok(!(await deleted.json()).fileRefs.some(file => file.path === nestedPath));
    assert.equal((await page.request.get(encodedNestedPath)).status(), 404);
    await inspect();
    uploads.push({ kind, bytes: size, sha256, cancelled, nestedPath, nestedDigest, downloadCancelled, deleted: 404 });
  }
  return uploads;
}

async function verifyExecutionRevocation(owner, runId, artifactId, account, approval, testUploads, binding) {
  assert.ok(binding, "Missing Rust WASM adapter");
  const context = await browser.newContext();
  routeAudit.watch(context);
  try {
    const viewer = await context.newPage();
    await viewer.goto(approval.href);
    await viewer.getByLabel("执行账号").fill(account.login);
    await viewer.getByLabel("密码").fill(account.password);
    await viewer.getByRole("button", { name: "登录", exact: true }).click();
    const review = viewer.getByRole("heading", { name: "Other approval", exact: true });
    await review.waitFor();
    await viewer.reload();
    await review.waitFor();
    const approve = viewer.getByRole("button", { name: "批准节点", exact: true });
    assert.equal(await approve.count(), 0);
    const approvalPath = base + "api/runs/" + approval.run + "/approve";
    const denyApproval = async () => (await viewer.request.post(approvalPath, {
      headers: { Origin: origin },
      data: { nodeId: "other-gate", expected: { status: "waiting_approval", attempt: 1, reworkCount: 0 } },
    })).status();
    assert.equal(await denyApproval(), 403);
    const unchangedGate = await viewer.request.get(base + "api/runs/" + approval.run);
    assert.equal((await unchangedGate.json()).nodes["other-gate"].status, "waiting_approval");

    const original = await viewer.evaluate(async ({ binding, base, runId, artifactId, testUploads }) => {
      const sdk = await import(binding);
      await sdk.default();
      const call = (value, signal = AbortSignal.timeout(10000)) =>
        sdk.fetchExecutionOperation(base, JSON.stringify(value), signal);
      const stream = { operation: "streamRun", runId, after: 0, logsAfter: 0 };
      const artifact = { operation: "getRunArtifact", runId, artifactId, range: { start: 0, end: 1 } };
      const entry = await call(stream, AbortSignal.timeout(15000));
      if (entry.status !== 200) throw new Error("Viewer stream rejected: " + entry.status);
      const reader = entry.body.getReader();
      const decoder = new TextDecoder();
      let first = "";
      while (!first.includes("\n\n")) {
        const chunk = await reader.read();
        if (chunk.done) throw new Error("Viewer stream closed before its first event");
        first += decoder.decode(chunk.value, { stream: true });
      }
      globalThis.mantisTransferViewer = { call, stream, artifact, reader };
      const range = await call(artifact);
      await range.arrayBuffer();
      const forbidden = {};
      if (testUploads) {
        for (const asset of ["skill", "mcp"]) {
          const file = new File(["read-only"], "replacement.bin");
          const upload = { asset, assetId: "portal-upload-" + asset, files: [{ name: file.name, path: file.name, size: file.size }] };
          const response = await sdk.uploadExecutionAssetFiles(base, JSON.stringify(upload), [file], AbortSignal.timeout(10000));
          forbidden[asset] = response.status;
        }
      }
      return { firstEvent: first.includes("event: run\n"), range: range.status, forbidden };
    }, { binding, base, runId, artifactId, testUploads });
    assert.deepEqual(original, { firstEvent: true, range: 206, forbidden: testUploads ? { skill: 403, mcp: 403 } : {} });
    const project = await (await owner.request.get(base + "api/projects/" + first)).json();
    const saved = await owner.request.put(base + "api/projects", {
      headers: { Origin: origin }, data: { ...project, members: project.members.filter(member => member.userId !== account.id) },
    });
    assert.equal(saved.status(), 200, await saved.text());
    const revoked = await viewer.evaluate(async () => {
      const { call, stream, artifact, reader } = globalThis.mantisTransferViewer;
      while (!(await reader.read()).done) { /* Drain any bytes already in flight. */ }
      const [next, file] = await Promise.all([call(stream), call(artifact)]);
      return { closed: true, reconnect: next.status, range: file.status };
    });
    assert.deepEqual(revoked, { closed: true, reconnect: 403, range: 403 });
    await viewer.reload();
    await viewer.getByText("当前账号没有该项目的访问权限。", { exact: true }).waitFor();
    assert.equal(await review.count(), 0);
    assert.equal(await approve.count(), 0);
    assert.equal((await viewer.request.get(base + "api/runs/" + approval.run)).status(), 403);
    assert.equal(await denyApproval(), 403);
    return { ...revoked, approval: { run: approval.run, viewer: 403, revoked: 403, refreshedDeepLinkDenied: true },
      ...(testUploads ? { uploadForbidden: original.forbidden } : {}) };
  } finally {
    await context.close();
  }
}

async function verifyReplayedLogs(page, runId) {
  const path = base + "api/runs/" + runId;
  const run = await (await page.request.get(path)).json();
  const { logs } = await (await page.request.get(path + "/logs?limit=200")).json();
  const original = logs.find(log => log.body?.trim() === "mantis-portal-receipt");
  assert.ok(original?.sequence);
  const next = Math.max(...logs.map(log => log.sequence)) + 1;
  const probe = "accepted new log once";
  const replay = "old replay must not replace this log";
  const frame = `id: ${run.revision}\nevent: run\ndata: ${JSON.stringify({
    run, telemetryDelta: [],
    logDelta: [{ ...original, body: replay }, { ...original, id: "probe", sequence: next, body: probe }],
  })}\n\n`;
  await page.route(url => url.href.startsWith(path + "/stream?"), route => route.fulfill({
    status: 200, contentType: "text/event-stream", body: frame + frame,
  }), { times: 1 });
  await page.reload();
  await page.getByRole("tab", { name: "日志", exact: true }).click();
  await page.getByText(probe, { exact: true }).waitFor();
  assert.equal(await page.getByText(probe, { exact: true }).count(), 1);
  assert.equal(await page.getByText(replay, { exact: true }).count(), 0);
  await page.getByText("mantis-portal-receipt", { exact: true }).first().waitFor();
  await page.reload();
  return true;
}

async function verifyLoopDesigner(page, link, sourceRun, binding) {
  const run = await (await page.request.get(base + "api/runs/" + sourceRun)).json();
  const id = run.workflowId;
  const path = base + "api/workflows/" + id;
  const original = await (await page.request.get(path)).json();
  await page.goto(link("workflows", id));
  await page.getByRole("heading", { name: original.name, exact: true }).waitFor();
  const description = page.getByRole("textbox", { name: "描述", exact: true });
  const updated = "Edited in the Rust LOOP designer";

  async function clickRequest(name, url, method, status = 200) {
    const [response] = await Promise.all([
      page.waitForResponse(reply => reply.url() === url && reply.request().method() === method),
      page.getByRole("button", { name, exact: true }).click(),
    ]);
    assert.equal(response.status(), status, await response.text());
    return response.json();
  }
  async function save() {
    await description.fill(updated);
    const draft = await clickRequest("保存草稿", base + "api/workflows", "PUT");
    assert.equal(draft.description, updated);
    assert.deepEqual(draft.nodes, original.nodes);
    assert.deepEqual(draft.edges, original.edges);
    return draft;
  }
  const draft = await save();
  assert.ok(draft.revision > original.revision);
  assert.ok(binding, "Missing Rust WASM adapter");
  const stale = await page.evaluate(async ({ base, original, binding }) => {
    const sdk = await import(binding);
    await sdk.default();
    const call = { operation: "workflow", call: { action: "save", input: original } };
    return (await sdk.fetchExecutionOperation(base, JSON.stringify(call), AbortSignal.timeout(5000))).status;
  }, { base, original, binding });
  assert.equal(stale, 409);

  await page.getByRole("button", { name: "版本历史", exact: true }).click();
  const history = page.getByRole("dialog", { name: "版本历史" });
  const revisions = await (await page.request.get(path + "/revisions")).json();
  const initialRevision = revisions.find(item => item.revision === original.revision);
  assert.ok(initialRevision?.id);
  await history.getByRole("combobox", { name: "修订", exact: true }).click();
  await page.getByRole("option", { name: `v${initialRevision.version} · r${initialRevision.revision} · ${initialRevision.name}`, exact: true }).click();
  await history.locator("pre").waitFor();
  assert.equal(JSON.parse(await history.locator("pre").innerText()).revision, original.revision);
  await history.getByRole("button", { name: "恢复为草稿", exact: true }).click();
  await clickRequest("确认恢复", path + "/revisions/" + initialRevision.id + "/restore", "POST");
  const restored = await (await page.request.get(path)).json();
  assert.equal(restored.description ?? "", original.description ?? "");
  assert.ok(restored.revision > draft.revision);
  await description.waitFor();
  await page.waitForFunction(expected =>
    [...document.querySelectorAll("input")].some(input => input.labels?.[0]?.textContent?.trim() === "描述" && input.value === expected),
  original.description ?? "");
  await save();
  const published = await clickRequest("发布 LOOP", path + "/publish", "POST");
  assert.equal(published.publishedRevision, published.revision);
  assert.equal(published.description, updated);
  assert.equal(published.status, "published");
  await page.getByText("已发布", { exact: true }).waitFor();

  await page.getByRole("button", { name: "复制到项目", exact: true }).click();
  const cloneDialog = page.getByRole("dialog", { name: "复制 LOOP" });
  const cloneName = "Portal Rust LOOP copy";
  await cloneDialog.getByRole("textbox", { name: "LOOP 名称" }).fill(cloneName);
  const copy = await clickRequest("复制 LOOP", path + "/clone", "POST", 201);
  assert.notEqual(copy.id, id);
  assert.equal(copy.name, cloneName);
  assert.equal(copy.projectId, first);
  await page.getByRole("heading", { name: cloneName, exact: true }).waitFor();
  return {
    workflow: id, version: published.version, revision: published.revision,
    restoredFrom: initialRevision.revision, clone: copy.id, staleSave: stale,
  };
}

async function verifyBrowserDispatch(page, proof, link, binding) {
  const taskPath = hub(first) + "projects/" + first + "/tasks/" + proof.webTask;
  const submit = hub(first) + "dispatches/submit";
  const title = "Portal browser dispatch task";
  const listRuns = async () => {
    const response = await page.request.get(base + "api/runs?projectId=" + first);
    assert.equal(response.status(), 200);
    return (await response.json()).map(run => run.id);
  };
  const previousRuns = new Set(await listRuns());
  await page.goto(link("runs", ""));
  await page.getByRole("button", { name: "Hub 任务看板" }).click();
  const board = new URL(page.url()).hash;
  await page.getByRole("button", { name: "查看 " + title }).click();
  let timedOutRequest;
  if (env.MANTIS_PORTAL_VERIFY_SDK_TIMEOUT === "1") {
    await page.clock.install();
    const release = Promise.withResolvers();
    await page.route(submit, async route => {
      await release.promise;
      await route.abort().catch(() => undefined);
    }, { times: 1 });
    try {
      const firstAttempt = page.waitForRequest(request => request.url() === submit && request.method() === "POST");
      await page.getByRole("button", { name: "派发此任务" }).click();
      timedOutRequest = (await firstAttempt).postDataJSON();
      await page.clock.fastForward(31000);
      await page.getByRole("alert").filter({ hasText: "The request timed out." }).waitFor();
      assert.deepEqual(new Set(await listRuns()), previousRuns);
    } finally {
      release.resolve();
    }
  }
  let original;
  let initialRequest;
  await page.route(submit, async route => {
    initialRequest = route.request().postDataJSON();
    const response = await route.fetch();
    assert.equal(response.status(), 200, await response.text());
    original = await response.json();
    await route.abort("failed");
  }, { times: 1 });
  await page.getByRole("button", { name: timedOutRequest ? "重试原派发" : "派发此任务" }).click();
  const resent = page.waitForRequest(request => request.url() === submit && request.method() === "POST");
  await page.getByRole("button", { name: "重试原派发" }).click();
  assert.deepEqual((await resent).postDataJSON(), initialRequest);
  if (timedOutRequest) assert.deepEqual(initialRequest, timedOutRequest);
  assert.equal(original.task_id, proof.webTask);
  const id = original.run_id;
  let droppedStream;
  const streamPath = base + "api/runs/" + id + "/stream";
  const streamReplay = env.MANTIS_PORTAL_VERIFY_RUN_STREAM === "1" ? page.waitForResponse(response =>
    response.url().startsWith(streamPath + "?") && response.ok()) : undefined;
  if (streamReplay) await page.route(url => url.href.startsWith(streamPath + "?"), async route => {
    droppedStream = route.request().url();
    await route.abort("failed");
  }, { times: 1 });
  await page.getByRole("button", { name: "查看运行 " + id }).click();
  const runLink = new URL(page.url()).hash;
  assert.equal(new URLSearchParams(runLink.split("?")[1]).get("receipt"), initialRequest.request_id);
  await page.getByRole("heading", { name: "Portal receipt workflow" }).waitFor();
  let streamCursors;
  if (streamReplay) {
    const resumed = await streamReplay;
    assert.equal(resumed.url(), droppedStream);
    assert.match(resumed.headers()["content-type"], /^text\/event-stream/);
    const cursor = new URL(resumed.url()).searchParams;
    assert.ok(cursor.has("after") && cursor.has("logsAfter"));
    streamCursors = Object.fromEntries(cursor);
  }
  await page.goBack();
  assert.equal(new URL(page.url()).hash, board);
  await page.getByRole("button", { name: "查看 " + title }).waitFor();
  await page.goForward();
  assert.equal(new URL(page.url()).hash, runLink);
  await page.getByRole("heading", { name: "Portal receipt workflow" }).waitFor();

  await page.getByRole("tab", { name: "日志", exact: true }).click();
  await page.getByText("mantis-portal-receipt", { exact: true }).first().waitFor();
  const replayedLogs = env.MANTIS_PORTAL_VERIFY_DUPLICATE_STREAM === "1" ? await verifyReplayedLogs(page, id) : undefined;
  await page.getByRole("tab", { name: "产物", exact: true }).click();
  const artifact = page.getByRole("row").filter({ has: page.getByRole("button", { name: "receipt.txt", exact: true }) });
  const downloaded = page.waitForEvent("download");
  await artifact.getByRole("link", { name: "下载", exact: true }).click();
  const file = await readFile(await (await downloaded).path());
  assert.equal(file.toString(), "mantis-portal-receipt\n");
  let binaryArtifact, binaryArtifactId;
  if (env.MANTIS_PORTAL_VERIFY_ARTIFACT_RANGE === "1") {
    const row = page.getByRole("row").filter({ has: page.getByRole("button", { name: "receipt.bin", exact: true }) });
    const download = row.getByRole("link", { name: "下载", exact: true });
    const href = await download.getAttribute("href");
    const artifactId = decodeURIComponent(new URL(href).pathname.split("/").at(-1));
    binaryArtifactId = artifactId;
    const haveBinary = page.waitForEvent("download");
    await download.click();
    const binary = await readFile(await (await haveBinary).path());
    const fixture = Buffer.alloc(8 * 1024 * 1024);
    fixture.write("MANTIS42", 4 * 1024 * 1024 - 4);
    assert.deepEqual(binary, fixture);
    assert.ok(binding, "Missing Rust WASM adapter");
    const part = await page.evaluate(async ({ base, artifactId, runId, binding }) => {
      const sdk = await import(binding);
      await sdk.default();
      const call = { operation: "getRunArtifact", runId, artifactId, range: { start: 4194300, end: 4194307 } };
      const reply = await sdk.fetchExecutionOperation(base, JSON.stringify(call), new AbortController().signal);
      return { status: reply.status, range: reply.headers.get("content-range"), text: await reply.text() };
    }, { base, artifactId, runId: id, binding });
    assert.deepEqual(part, { status: 206, range: "bytes 4194300-4194307/8388608", text: "MANTIS42" });
    binaryArtifact = { bytes: binary.length, sha256: createHash("sha256").update(binary).digest("hex"), contentRange: part.range };
  }

  await page.getByRole("tab", { name: "节点时间线", exact: true }).click();
  for (const node of ["Receipt approval", "Other approval"]) {
    const gate = page.getByRole("article").filter({ has: page.getByRole("heading", { name: node, exact: true }) });
    await gate.getByRole("button", { name: "批准节点" }).click();
    await page.getByRole("dialog").getByRole("button", { name: "确认", exact: true }).click();
    await gate.getByText("已成功", { exact: true }).waitFor();
  }
  await page.getByRole("button", { name: "返回 Hub 任务" }).click();
  await page.getByRole("dialog").getByText(title, { exact: true }).waitFor();
  await page.getByRole("dialog").getByText("待审核", { exact: true }).waitFor();
  const task = await (await page.request.get(taskPath)).json();
  const receipt = await (await page.request.get(taskPath + "/dispatch")).json();
  assert.equal(task.status, "review");
  assert.equal(receipt.dispatch.run_id, id);
  assert.equal(receipt.dispatch.request_id, initialRequest.request_id);
  assert.equal(receipt.dispatch.attempt, 1);
  assert.deepEqual((await listRuns()).filter(run => !previousRuns.has(run)), [id]);
  await page.keyboard.press("Escape");
  const uploads = env.MANTIS_PORTAL_VERIFY_ASSET_UPLOAD === "1" ? await verifyAssetUploads(page, link) : undefined;
  const viewer = JSON.parse(env.PORTAL_TRANSFER_VIEWER || "null");
  let revocation;
  if (viewer) {
    assert.ok(binaryArtifactId, "Revocation acceptance requires the Runner binary artifact fixture");
    const approval = { run: proof.latestRun,
      href: link("approvals", proof.latestRun, { receipt: proof.latest, node: "other-gate" }) };
    revocation = await verifyExecutionRevocation(page, id, binaryArtifactId, viewer, approval, Boolean(uploads), binding);
  }
  return { task: task.id, run: id, request: initialRequest.request_id, originalAttempt: receipt.dispatch.attempt,
    taskStatus: task.status, artifactSHA256: createHash("sha256").update(file).digest("hex"),
    ...(streamCursors ? { streamCursors } : {}), ...(binaryArtifact ? { binaryArtifact } : {}),
    ...(uploads ? { uploads } : {}), ...(revocation ? { revocation } : {}), ...(replayedLogs ? { replayedLogs } : {}),
    ...(timedOutRequest ? { sdkTimeout: { displayed: true, recoveredOriginal: true, deadlineMs: 30000 } } : {}) };
}

try {
  const context = await browser.newContext();
  routeAudit.watch(context);
  await context.addInitScript(captureBoard => {
      const fetch = window.fetch;
      window.mantisHubBoardRequests = [];
      window.mantisPortalRequests = [];
      window.fetch = function (input, init) {
        const request = input instanceof Request ? input : null;
        const path = new URL(request?.url ?? input, location.href).pathname;
        if (captureBoard && path.includes("/api/hub/v1/")) {
          window.mantisHubBoardRequests.push({
            path,
            method: request?.method ?? init?.method ?? "GET",
            bound: request?.credentials === "same-origin" && request.redirect === "error",
          });
        }
        if (/\/api\/mantis-portal(?:\/session)?$/.test(path)) {
          window.mantisPortalRequests.push({ path, cache: request?.cache,
            bound: request?.credentials === "same-origin" && request.redirect === "error" });
        }
        return fetch.call(this, input, init);
      };
  }, env.MANTIS_PORTAL_EXPECT_RUST_HUB_BOARD === "1");
  const page = await context.newPage();
  const wasm = [];
  const executionRequests = [];
  let binding;
  page.on("response", reply => {
    const path = new URL(reply.url()).pathname;
    if (reply.ok() && reply.url().startsWith(base) && /\/mantis_execution-[^/]+\.js$/.test(path)) binding = reply.url();
    if (path.endsWith(".wasm")) wasm.push(reply);
    if (path.includes("/api/runs")) executionRequests.push([reply.status(), path]);
  });
  page.setDefaultTimeout(16000);
  const authHeaders = [];
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  page.on("request", req => {
    if (req.url().startsWith(base + team + "hub/")) authHeaders.push(req.headers().authorization);
  });
  const portalSession = async () => (await page.request.get(base + team + "session")).json();
  const readHub = (id, path) => page.request.get(hub(id) + path);
  const dispatchLinks = JSON.parse(env.PORTAL_DISPATCH_LINKS || "{}");
  const transferViewer = JSON.parse(env.PORTAL_TRANSFER_VIEWER || "null");
  let browserDispatch;
  let loopDesigner;
  let projectSettings;
  let switchProof;
  const choose = async project => {
    await page.getByRole("combobox", { name: "项目", exact: true }).click();
    await page.getByRole("option", { name: project, exact: true }).click();
  };
  const signIn = async (account = { login: "portal-execution-user", password: env.PORTAL_EXECUTION_PASSWORD }) => {
    await page.getByLabel("执行账号").fill(account.login);
    await page.getByLabel("密码").fill(account.password);
    await page.getByRole("button", { name: "登录", exact: true }).click();
  };
  const logout = async () => {
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await page.getByRole("heading", { name: "登录执行平台" }).waitFor();
    assert.equal((await portalSession()).authenticated, false);
    assert.equal((await readHub(first, "whoami")).status(), 401);
    assert.equal((await context.cookies()).some(cookie => cookie.name === "agentflow_user"), false);
  };

  const preflightPath = base + "api/mantis-portal";
  const unexpected = [];
  const auditPreflight = request => {
    if (request.url().startsWith(base + "api/") && request.url() !== preflightPath) {
      unexpected.push(new URL(request.url()).pathname);
    }
  };
  page.on("request", auditPreflight);
  for (const protocol_version of [undefined, 2]) {
    await page.route(preflightPath, async route => {
      const response = await route.fetch();
      assert.ok(response.ok());
      const metadata = await response.json();
      assert.equal(metadata.protocol_version, 1);
      await route.fulfill({ response, json: { ...metadata, protocol_version } });
    }, { times: 1 });
    await page.goto(base);
    await page.getByRole("alert").filter({ hasText: "团队工作台协议版本不兼容" }).waitFor();
    assert.equal(await page.getByLabel("执行账号").count(), 0);
    assert.deepEqual(unexpected, [], "An incompatible portal made a business API request");
  }
  page.off("request", auditPreflight);
  await page.getByRole("button", { name: "重试", exact: true }).click();
  assert.equal((await readHub(first, "whoami")).status(), 401);
  let rejectedPassword;
  if (env.MANTIS_PORTAL_EXPECT_RUST_IDENTITY_PROJECTS === "1") {
    const [rejected] = await Promise.all([
      page.waitForResponse(reply => reply.url() === base + "api/auth/password"),
      signIn({ login: "portal-execution-user", password: "deliberately-invalid-test-password" }),
    ]);
    assert.equal(rejected.status(), 401);
    await page.getByRole("alert").filter({ hasText: "Invalid username or password" }).waitFor();
    assert.equal((await portalSession()).authenticated, false);
    rejectedPassword = rejected.status();
  }
  await Promise.all([
    page.waitForRequest(request => request.url() === base + "api/auth/password" && request.method() === "POST"),
    signIn(),
  ]).catch(async error => {
    throw new Error(`Portal sign-in did not run: ${JSON.stringify({
      url: page.url(), alerts: await page.getByRole("alert").allTextContents(), errors,
      wasm: wasm.map(reply => ({ path: new URL(reply.url()).pathname, status: reply.status() })),
      headings: await page.getByRole("heading").allTextContents(),
    })}`, { cause: error });
  });
  if (env.MANTIS_PORTAL_EXPECT_RUST_IDENTITY_PROJECTS === "1") {
    assert.ok(wasm.some(reply => reply.ok()), "The password request ran before the Rust WASM loaded");
  }
  await page.getByText("portal-first Hub task", { exact: true }).waitFor();
  assert.deepEqual((await portalSession()).projects.map(project => project.id), [first, second]);
  const portalPaths = [preflightPath, base + team + "session"].map(url => new URL(url).pathname);
  const portalRequests = await page.evaluate(() => window.mantisPortalRequests);
  for (const path of portalPaths) {
    const calls = portalRequests.filter(call => call.path === path);
    assert.ok(calls.length > 0 && calls.every(call => call.bound && call.cache === "no-store"),
      "Portal bootstrap bypassed the Rust no-store transport: " + path);
  }
  assert.ok(binding, "The team browser and MCP tests require the compiled SDK");
  const portalChat = await page.evaluate(async ({binding, base, run}) => {
    const sdk = await import(binding);
    await sdk.default();
    const signal = AbortSignal.timeout(8000);
    const result = await sdk.fetchExecutionOperation(base, JSON.stringify({
      operation: "executeReviewedChatTool", teamPortal: true, sessionId: "portal-sdk-tool-read",
      input: { id: 22, name: "projects_list", arguments: {} },
    }), signal);
    const reply = await result.json();
    const socket = new WebSocket(sdk.runBrowserStreamHref(base, run));
    try {
      const state = await new Promise((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error("Prefixed browser stream timed out")), 7000);
        socket.onmessage = event => {
          if (typeof event.data !== "string") return;
          const message = JSON.parse(event.data);
          if (message.type !== "state") return;
          clearTimeout(timeout);
          resolve(message.state);
        };
        socket.onerror = () => { clearTimeout(timeout); reject(new Error("Prefixed browser stream failed")); };
      });
      return { mcp: new URL(result.url).pathname, mcpStatus: result.status, rpcId: reply.id,
        toolError: Boolean(reply.error || reply.result?.isError),
        stream: new URL(socket.url).pathname, browserState: typeof state.available === "boolean" };
    } finally { socket.close(); }
  }, {binding, base, run: env.PORTAL_FIRST_RUN});
  assert.equal(portalChat.mcp, new URL(base + "execution/mcp").pathname);
  assert.equal(portalChat.mcpStatus, 200);
  assert.equal(portalChat.rpcId, 22);
  assert.equal(portalChat.toolError, false);
  assert.equal(portalChat.stream, new URL(base + "api/runs/" + env.PORTAL_FIRST_RUN + "/browser/stream").pathname);
  assert.ok(portalChat.browserState);
  let rustHubBoard;
  if (env.MANTIS_PORTAL_EXPECT_RUST_HUB_BOARD === "1") {
    const requestBase = new URL(hub(first)).pathname;
    await page.getByRole("button", { name: "查看 portal-first Hub task" }).click();
    await page.getByRole("dialog").getByText("portal-first Hub task", { exact: true }).waitFor();
    const routes = [/^board-bootstrap$/, /^projects\/portal-first\/tasks\/[^/]+$/];
    await page.waitForFunction(({ requestBase, routes }) => routes.every(route => window.mantisHubBoardRequests.some(
      request => request.method === "GET" && request.path.startsWith(requestBase) &&
        new RegExp(route).test(request.path.slice(requestBase.length)))),
    { requestBase, routes: routes.map(route => route.source) });
    const attempts = await page.evaluate(() => window.mantisHubBoardRequests);
    rustHubBoard = routes.map(route => {
      const observed = attempts.filter(request => request.method === "GET" && request.path.startsWith(requestBase) &&
        route.test(request.path.slice(requestBase.length)));
      assert.ok(observed.length > 0 && observed.every(request => request.bound), String(route));
      return observed[0].path;
    });
    await page.getByRole("dialog").getByRole("button", { name: "关闭", exact: true }).click();
  }

  const cookie = (await context.cookies()).find(cookie => cookie.name === "agentflow_user");
  assert.ok(cookie?.httpOnly);
  assert.equal(cookie.path, new URL(base).pathname);
  assert.equal(await page.getByLabel("访问 Token").count(), 0);
  assert.equal((await readHub(first, "whoami")).status(), 200);
  const deniedCrossSite = await page.request.post(hub(first) + "tasks/create", {
    headers: { Origin: "http://other.invalid" }, data: { project: first, title: "cross-site", request_id: "portal-proof-cross-site" },
  });
  assert.equal(deniedCrossSite.status(), 403);
  const updated = await page.request.post(hub(first) + "tasks/create", {
    headers: { Origin: origin }, data: { project: first, title: "portal session created task", request_id: "portal-proof-portal-created" },
  });
  assert.equal(updated.status(), 200, await updated.text());
  const crossProject = await page.request.post(hub(first) + "tasks/create", {
    headers: { Origin: origin }, data: { project: second, title: "cross-project", request_id: "portal-proof-cross-project" },
  });
  assert.equal(crossProject.status(), 403);

  if (env.MANTIS_PORTAL_EXPECT_RUST_IDENTITY_PROJECTS === "1") {
    const parameters = new URLSearchParams({ hubProject: first, project: first, site });
    const projectAPI = base + "api/projects/" + first;
    const projectRead = page.waitForResponse(reply => reply.url() === projectAPI && reply.request().method() === "GET");
    await page.goto(base + "#/execution/projects/" + first + "?" + parameters);
    const original = await (await projectRead).json();
    assert.equal(original.id, first);
    const description = "Project settings saved through the Rust SDK";
    await page.getByRole("button", { name: "编辑项目", exact: true }).click();
    await page.getByLabel("项目描述").fill(description);
    const save = page.waitForResponse(reply => reply.url() === base + "api/projects" && reply.request().method() === "PUT");
    await page.getByRole("dialog").getByRole("button", { name: "保存", exact: true }).click();
    const saved = await save;
    assert.equal(saved.status(), 200, await saved.text());
    assert.equal(Object.hasOwn(saved.request().postDataJSON(), "members"), false);
    await page.getByText(description, { exact: true }).waitFor();
    await page.getByRole("button", { name: "管理成员", exact: true }).click();
    const membersDialog = page.getByRole("dialog", { name: "管理项目成员" });
    await page.route(base + "api/projects", async route => {
      const request = route.request();
      if (request.method() !== "PUT") return route.fallback();
      return route.continue({ postData: JSON.stringify({ ...request.postDataJSON(), membersVersion: "stale-fixture-version" }) });
    });
    try {
      const [stale] = await Promise.all([
        page.waitForResponse(reply => reply.url() === base + "api/projects" && reply.request().method() === "PUT"),
        membersDialog.getByRole("button", { name: "保存成员", exact: true }).click(),
      ]);
      assert.equal(stale.status(), 409, await stale.text());
      await membersDialog.getByRole("alert").filter({ hasText: (await stale.json()).error }).waitFor();
    } finally {
      await page.unroute(base + "api/projects");
    }
    await membersDialog.getByRole("button", { name: "取消", exact: true }).click();
    const stored = await (await page.request.get(projectAPI)).json();
    assert.equal(stored.description, description);
    assert.deepEqual(stored.members, original.members);
    await page.goto(base);
    await page.getByText("portal-first Hub task", { exact: true }).waitFor();
    projectSettings = { project: stored.id, description: "saved", roster: "preserved", staleMembership: 409 };
  }

  if (dispatchLinks.originalRun) {
    const proof = dispatchLinks;
    const projectPath = "projects/" + first + "/dispatches";
    const original = await readHub(first, projectPath + "/" + proof.original);
    assert.equal(original.status(), 200);
    const receipt = await original.json();
    assert.equal(receipt.request_id, proof.original);
    assert.equal(receipt.task_id, proof.task);
    assert.equal(receipt.run_id, proof.originalRun);
    assert.equal(receipt.platform_project, first);
    assert.equal(receipt.execution_input, undefined);
    assert.equal(receipt.dispatch_key, undefined);
    const latest = await (await readHub(first, projectPath)).json();
    assert.equal(latest.find(row => row.task_id === proof.task)?.run_id, proof.latestRun);
    assert.equal((await readHub(second, projectPath + "/" + proof.original)).status(), 403);
    assert.equal((await readHub(second, "projects/" + second + "/dispatches/" + proof.original)).status(), 404);

    const link = (section, run, fields = {}) => {
      const query = new URLSearchParams({ hubProject: first, project: first, site, ...fields });
      return base + "#/execution/" + section + (run ? "/" + run : "") + "?" + query;
    };
    const historyLink = link("approvals", proof.originalRun, { receipt: proof.original, node: "gate" });
    await page.goto(historyLink);
    await page.getByRole("heading", { name: "Receipt approval", exact: true }).waitFor().catch(async error => {
      const alerts = await page.getByRole("alert").allTextContents();
      throw new Error(`Run history request failed: ${JSON.stringify({ alerts, executionRequests, errors,
        wasm: wasm.map(reply => ({ path: new URL(reply.url()).pathname, status: reply.status() })) })}`, { cause: error });
    });
    assert.equal(await page.getByRole("heading", { name: "Other approval", exact: true }).count(), 0);
    await page.getByText(proof.originalRun, { exact: false }).first().waitFor();
    await page.reload();
    await page.getByRole("heading", { name: "Receipt approval", exact: true }).waitFor();
    await page.getByRole("button", { name: "返回 Hub 任务" }).click();
    await page.getByRole("dialog").getByText("portal-first Hub task", { exact: true }).waitFor();

    await page.keyboard.press("Escape");
    await page.goto(link("approvals", ""));
    await page.getByRole("link", { name: "Other approval", exact: true }).click().catch(async error => {
      throw new Error(`Approval queue at ${page.url()}: ${(await page.locator("body").innerText()).slice(-3000)}`, { cause: error });
    });
    const approval = new URLSearchParams(new URL(page.url()).hash.split("?")[1]);
    assert.equal(approval.get("receipt"), proof.latest);
    assert.equal(approval.get("node"), "other-gate");
    await page.getByRole("heading", { name: "Other approval", exact: true }).waitFor();
    assert.equal(await page.getByRole("heading", { name: "Receipt approval", exact: true }).count(), 0);

    const wrongLink = "此链接不属于当前 Hub 项目或执行实例。";
    for (const url of [
      link("approvals", proof.latestRun, { receipt: proof.original, node: "gate" }),
      link("approvals", proof.originalRun, { receipt: proof.original, site: "http://127.0.0.1:1", node: "gate" }),
      link("approvals", proof.originalRun, { receipt: proof.original, project: second, node: "gate" }),
    ]) {
      await page.goto(url);
      await page.getByText(wrongLink, { exact: true }).waitFor();
      assert.equal(await page.getByRole("heading", { name: "Receipt approval", exact: true }).count(), 0);
    }
    await page.goto(link("approvals", proof.originalRun, { receipt: proof.original, node: "wrong-gate" }));
    await page.getByText("审批节点不属于当前运行。", { exact: true }).waitFor();
    await page.goto(link("runs", env.PORTAL_SECOND_RUN));
    await page.getByText("运行不属于当前项目。", { exact: true }).waitFor();
    assert.equal(await page.getByRole("heading", { name: "portal-second manual gate", exact: true }).count(), 0);
    if (proof.webTask) {
      if (env.MANTIS_PORTAL_VERIFY_RUST_WORKFLOWS === "1") loopDesigner = await verifyLoopDesigner(page, link, proof.latestRun, binding);
      browserDispatch = await verifyBrowserDispatch(page, proof, link, binding);
      if (loopDesigner) {
        const detail = await (await page.request.get(base + "api/runs/" + browserDispatch.run)).json();
        assert.equal(detail.workflowSnapshot.revision, loopDesigner.revision);
        assert.equal(detail.workflowSnapshot.description, "Edited in the Rust LOOP designer");
        loopDesigner.executedRun = browserDispatch.run;
        loopDesigner.approval = detail.nodes.gate.status;
      }
    }
    await page.goto(base);
    await page.getByText("portal-first Hub task", { exact: true }).waitFor();
  }

  await choose(second);
  await page.getByText("portal-second Hub task", { exact: true }).waitFor();
  const forbiddenViewerWrite = await page.request.post(hub(second) + "tasks/create", {
    headers: { Origin: origin }, data: { project: second, title: "viewers cannot write", request_id: "portal-proof-viewer-forbidden" },
  });
  assert.equal(forbiddenViewerWrite.status(), 403);
  await page.reload();
  await page.getByText("portal-second Hub task", { exact: true }).waitFor();
  assert.equal(await page.getByRole("combobox", { name: "项目", exact: true }).innerText(), second);

  const members = JSON.parse(await readFile(env.PORTAL_MEMBER_FILE, "utf8"));
  const next = structuredClone(members);
  next.members[0].projects = next.members[0].projects.filter(project => project.hub_project !== second);
  const temp = env.PORTAL_MEMBER_FILE + ".new";
  await writeFile(temp, JSON.stringify(next), { mode: 0o600 });
  await rename(temp, env.PORTAL_MEMBER_FILE);
  assert.equal((await readHub(second, "whoami")).status(), 403);
  await page.getByText("当前账号没有该项目的访问权限。", { exact: true }).waitFor();
  assert.equal(await page.getByText("portal-second Hub task", { exact: true }).count(), 0);
  await page.getByRole("button", { name: "打开任务看板" }).click();
  await page.getByText("portal-first Hub task", { exact: true }).waitFor();

  if (env.MANTIS_PORTAL_VERIFY_DUPLICATE_STREAM === "1" && browserDispatch && transferViewer) {
    const oldRunPath = base + "api/runs/" + browserDispatch.run;
    const oldRunLink = base + "#/execution/runs/" + browserDispatch.run + "?" + new URLSearchParams({
      hubProject: first, project: first, site, receipt: browserDispatch.request,
    });
    const active = page.waitForResponse(response => response.url().startsWith(oldRunPath + "/stream?") && response.ok());
    await page.goto(oldRunLink);
    const oldRequest = (await active).request();
    await Promise.all([page.waitForEvent("requestfailed", { predicate: request => request === oldRequest }), logout()]);
    switchProof = { oldStream: "cancelled", oldRunLink, oldRunPath };
  } else {
    await logout();
  }
  assert.equal((await page.request.get(base + team + "sso/callback?state=wrong&code=invalid")).status(), 400);
  assert.equal((await page.request.get(base + "api/auth/exchange?code=invalid")).status(), 404);
  const query = new URLSearchParams({ hubProject: first, project: first, site });
  const runLink = "#/execution/runs/" + env.PORTAL_FIRST_RUN + "?" + query;
  await page.goto(base + runLink);
  const enterpriseLink = page.getByRole("link", { name: "企业单点登录", exact: true });
  const signInStart = base + team + "sso/start";
  const href = new URL(await enterpriseLink.getAttribute("href"), base);
  assert.equal(href.origin + href.pathname, signInStart);
  assert.equal(href.searchParams.get("return"), runLink);
  const start = page.waitForResponse(reply => reply.url() === href.href);
  const callback = page.waitForResponse(reply => reply.url().startsWith(base + team + "sso/callback?"));
  await enterpriseLink.click();
  const startResponse = await start;
  assert.equal(startResponse.status(), 302);
  const callbackResponse = await callback;
  assert.equal(callbackResponse.status(), 303,
    callbackResponse.status() === 303 ? undefined : await callbackResponse.text());
  await page.getByRole("heading", { name: "portal-first manual gate", exact: true }).waitFor();
  assert.equal(new URL(page.url()).hash, runLink);
  const callbackURL = new URL(callbackResponse.url());
  assert.equal((await page.request.get(callbackURL.href)).status(), 400);
  assert.ok((await portalSession()).authenticated);
  assert.ok(authHeaders.every(value => !value), "A browser request carried a Hub credential");

  const revoked = await page.request.delete(env.PORTAL_DIRECT_HUB + "/api/hub/v1/agents/" + env.PORTAL_REVOKE_AGENT, {
    headers: { Authorization: "Bearer " + env.PORTAL_HUB_TOKEN },
  });
  assert.equal(revoked.status(), 200, await revoked.text());
  assert.equal((await readHub(first, "whoami")).status(), 403);
  await page.getByText("当前账号没有该项目的访问权限。", { exact: true }).waitFor();
  assert.equal(await page.getByRole("heading", { name: "portal-first manual gate", exact: true }).count(), 0);
  await logout();
  if (switchProof) {
    await page.goto(switchProof.oldRunLink);
    await Promise.all([
      page.waitForResponse(response => response.url() === base + "api/auth/password" && response.ok()),
      signIn(transferViewer),
    ]);
    const current = await (await page.request.get(base + "api/auth/current")).json();
    assert.equal(current.user.loginName, transferViewer.login);
    assert.equal((await page.request.get(switchProof.oldRunPath)).status(), 403);
    assert.equal(await page.getByRole("heading", { name: "Portal receipt workflow", exact: true }).count(), 0);
    switchProof = { oldStream: switchProof.oldStream, oldRun: 403 };
  }
  assert.deepEqual(errors, []);
  if (env.MANTIS_PORTAL_EXPECT_RUST_SDK === "1") {
    assert.ok(wasm.some(reply => reply.ok() && reply.url().startsWith(base) &&
      reply.headers()["content-type"]?.startsWith("application/wasm")), "The browser did not load the Rust SDK under the deployment prefix");
  }
  console.log(JSON.stringify({ mount: new URL(base).pathname, login: "cookie", logout: "cleared", oauthReturn: env.PORTAL_FIRST_RUN,
    routeAudit: routeAudit.receipt(),
    portalBootstrap: { path: portalPaths[0], session: portalPaths[1], noStore: true, wasm: true },
    portalChat,
    protocolPreflight: { supported: 1, rejected: ["missing", 2], businessRequestsWhileBlocked: 0, retry: "signed-in" },
    ...(rejectedPassword ? { rejectedPassword } : {}),
    ...(rustHubBoard ? { rustHubBoard } : {}),
    rejectedCallbackReplay: true, viewerWrite: 403, crossProjectWrite: 403, revokedProject: 403, revokedHubCredential: 403,
    ...(wasm.length ? { rustWasmAssets: [...new Set(wasm.map(reply => new URL(reply.url()).pathname))] } : {}),
    ...(projectSettings ? { projectSettings } : {}), ...(switchProof ? { identitySwitch: switchProof } : {}),
    ...(loopDesigner ? { loopDesigner } : {}),
    ...(dispatchLinks.originalRun ? { dispatchLinks, browserDispatch } : {}) }));
} finally {
  await browser.close();
}
