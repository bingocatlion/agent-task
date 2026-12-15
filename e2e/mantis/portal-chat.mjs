// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
import { executionRouteAudit } from "./execution-route-audit.mjs";

const { PORTAL_BASE: base, PORTAL_EXECUTION_ADDRESS: execution, PORTAL_EXECUTION_PASSWORD: password, PORTAL_CHAT_RUNNER: runner,
  MANTIS_EXECUTION_PLAYWRIGHT } = process.env;
const { chromium } = await import(pathToFileURL(MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: "chrome" });
const origin = new URL(base).origin;
const mount = new URL(base).pathname;
const routeAudit = executionRouteAudit(base);
const standaloneRoutes = executionRouteAudit(execution);
const first = "portal-first";
const second = "portal-second";
const marker = "MANTIS_TEAM_CHAT_OK";
const textFile = {
  name: "mantis-chat-proof.txt", mimeType: "text/plain",
  buffer: Buffer.from("Mantis attachment proof 文本\n"),
};
const referenceTitle = "Mantis reference 中文 +100%";
const imageFile = {
  name: "mantis-chat-proof.png", mimeType: "image/png",
  buffer: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGMQjPf5DwAC/QG8nOuaZgAAAABJRU5ErkJggg==", "base64"),
};

const startupPaths = ["auth/current", "projects", "users", "sandboxes", "assistant/preferences", "runners", "runners/default"];

async function watchChatRequests(context) {
  await context.addInitScript(() => {
    const fetch = window.fetch;
    window.observedChatRequests = [];
    window.fetch = function (input, options) {
      const url = new URL(input instanceof Request ? input.url : input, location.href);
      if (url.pathname.includes("/api/")) {
        window.observedChatRequests.push({ url: url.href, rust: input instanceof Request &&
          input.redirect === "error" && input.credentials === "same-origin" });
      }
      return fetch.call(this, input, options);
    };
  });
}

async function verifyStartupRequests(frame, prefix, project) {
  const observations = () => frame.locator("body").evaluate(element => element.ownerDocument.defaultView.observedChatRequests ?? []);
  const found = (requests, endpoint) => requests.filter(row => {
    const url = new URL(row.url);
    return url.pathname === prefix + "api/" + endpoint &&
      (!endpoint.startsWith("runners") || url.searchParams.get("projectId") === project);
  });
  const deadline = Date.now() + 10_000;
  let captured;
  do {
    captured = await observations();
    if (startupPaths.every(endpoint => found(captured, endpoint).length)) break;
    await new Promise(resolve => setTimeout(resolve, 125));
  } while (Date.now() < deadline);
  for (const endpoint of startupPaths) {
    const matching = found(captured, endpoint);
    assert.ok(matching.length && matching.every(row => row.rust), `${project} ${endpoint} bypassed the Rust SDK`);
  }
  assert.ok(found(captured, "runners/default").every(row => new URL(row.url).searchParams.get("conversation") === "1"));
}

async function readIssueReference(page, frame, prefix, issueId) {
  await frame.getByRole("button", { name: "添加", exact: true }).click();
  await frame.getByRole("menuitem", { name: "引用项目资产" }).click();
  const picker = frame.getByRole("dialog", { name: "引用平台对象" });
  const referenceResponse = page.waitForResponse(response => {
    const target = new URL(response.url());
    return target.pathname === prefix + "api/assistant/references" && target.searchParams.get("q") === referenceTitle;
  });
  await picker.getByRole("textbox", { name: "搜索引用对象" }).fill(referenceTitle);
  const found = await referenceResponse;
  assert.equal(found.status(), 200, await found.text());
  assert.ok((await found.json()).some(item => item.id === issueId));
  await picker.getByRole("option").filter({ hasText: referenceTitle }).waitFor();
  const seen = await picker.evaluate(element => element.ownerDocument.defaultView.observedChatRequests);
  assert.ok(seen.some(row => row.rust && new URL(row.url).pathname === prefix + "api/assistant/references" && new URL(row.url).searchParams.get("projectId") === first &&
    new URL(row.url).searchParams.get("q") === referenceTitle));
  await picker.getByRole("button", { name: "关闭", exact: true }).click();
}

async function chooseChatProject(page, frame, project) {
  await page.getByRole("combobox", { name: "项目", exact: true }).click();
  await page.getByRole("option", { name: project, exact: true }).click();
  await page.getByRole("tab", { name: "聊天工作台", exact: true }).click();
  await frame.getByText(project, { exact: true }).first().waitFor();
  await verifyStartupRequests(frame, mount, project);
  const where = await page.locator('iframe[title="聊天工作台"]').getAttribute("src");
  assert.equal(new URL(where, base).searchParams.get("projectId"), project);
}

async function verifyStandalone(issueId) {
  const standalone = await browser.newContext();
  standaloneRoutes.watch(standalone);
  try {
    await watchChatRequests(standalone);
    const signedIn = await standalone.request.post(execution + "/api/auth/password", {
      headers: { Origin: new URL(execution).origin }, data: { login: "portal-execution-user", password },
    });
    assert.equal(signedIn.status(), 200, await signedIn.text());
    const direct = await standalone.newPage();
    await direct.goto(execution + "/chatbot/?" + new URLSearchParams({ embedded: "1", projectId: first }));
    await verifyStartupRequests(direct, "/", first);
    await readIssueReference(direct, direct, "/", issueId);
  } finally {
    await standalone.request.dispose();
    await standalone.close();
  }
}

async function verifyChat(context) {
  await watchChatRequests(context);
  const page = await context.newPage();
  page.setDefaultTimeout(18_000);
  const login = await page.request.post(base + "api/auth/password", {
    headers: { Origin: origin }, data: { login: "portal-execution-user", password },
  });
  assert.equal(login.status(), 200, await login.text());
  const cookie = (await context.cookies(base)).find(cookie => cookie.name === "agentflow_user");
  assert.ok(cookie?.httpOnly);
  assert.equal(cookie.path, mount);
  const fixture = await page.request.post(base + "api/issues", {
    headers: { Origin: origin }, data: { title: referenceTitle, projectId: first },
  });
  assert.equal(fixture.status(), 200, await fixture.text());
  const reference = await fixture.json();

  const records = [];
  const errors = [];
  page.on("response", response => records.push({
    url: new URL(response.url()), status: response.status(), type: response.headers()["content-type"],
  }));
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(base);
  await page.getByRole("link", { name: "执行平台", exact: true }).click();
  await page.getByRole("tab", { name: "聊天工作台", exact: true }).click();
  const frame = page.frameLocator('iframe[title="聊天工作台"]');
  await frame.getByText(first, { exact: true }).first().waitFor();
  assert.equal(await frame.getByRole("button", { name: "选择项目", exact: true }).count(), 0);
  await verifyStartupRequests(frame, mount, first);
  await readIssueReference(page, frame, mount, reference.id);
  const bootstrap = { endpoints: startupPaths, conversationDefaults: true, projectSwitch: true, reload: true, standalone: true };
  if (process.env.PORTAL_CHAT_BOOTSTRAP_ONLY === "1") {
    await page.reload();
    await verifyStartupRequests(frame, mount, first);
    await chooseChatProject(page, frame, second);
    await verifyStandalone(reference.id);
    assert.deepEqual(errors, []);
    console.log(JSON.stringify({ mount, runner, bootstrap, reference: reference.id,
      routeAudit: routeAudit.receipt(), standaloneRouteAudit: standaloneRoutes.receipt() }));
    return;
  }
  await frame.getByRole("button", { name: "CLI", exact: true }).click();
  await frame.getByText("Codex", { exact: true }).last().click();
  await frame.locator('input[type="file"]').setInputFiles([textFile, imageFile]);
  await frame.getByLabel("查看图片 " + imageFile.name).waitFor();
  await frame.getByPlaceholder("聊聊你的想法，或交给我一件事").fill(
    "请仅回答固定文本 " + marker + "，无需工具或其他说明。",
  );
  const queued = page.waitForResponse(response => response.url().endsWith("/api/assistant/generations") &&
    response.request().method() === "POST");
  await frame.getByRole("button", { name: "发送消息", exact: true }).click();
  const accepted = await queued;
  assert.equal(accepted.status(), 202, await accepted.text());
  const { id, sessionId, executionTarget } = await accepted.json();
  assert.equal(executionTarget.runnerId, runner);
  const attachments = accepted.request().postDataJSON().messages.at(-1).attachments;
  const textAttachment = attachments.find(file => file.name === textFile.name);
  const imageAttachment = attachments.find(file => file.name === imageFile.name);
  assert.equal(textAttachment.size, textFile.buffer.length);
  assert.equal(imageAttachment.size, imageFile.buffer.length);
  await frame.getByText(marker, { exact: true }).last().waitFor({ timeout: 90_000 });
  const generationPath = "api/assistant/sessions/" + sessionId + "/generation";
  let status = "running";
  for (let attempt = 0; status === "running" && attempt < 40; attempt++) {
    const snapshot = await page.request.get(base + generationPath);
    status = (await snapshot.json()).status;
    if (status === "running") await new Promise(resolve => setTimeout(resolve, 250));
  }
  assert.equal(status, "completed");
  assert.ok(records.some(row => row.url.pathname === mount + generationPath &&
    row.url.searchParams.get("stream") === "1" && row.type?.startsWith("text/event-stream")));
  assert.ok(records.some(row => row.url.pathname.startsWith(mount + "chatbot/assets/") &&
    row.url.pathname.endsWith(".wasm") && row.type === "application/wasm"));
  assert.match(new URL(page.url()).hash, new RegExp("/chat/" + sessionId + "\\?"));
  const attachmentPath = id => "api/assistant/attachments/" + id + "?sessionId=" + sessionId;
  const transcriptURL = url => url.origin === origin && url.pathname === mount + "api/assistant/sessions/" + sessionId;
  // Fix the Markdown input while using the actual transcript and file services.
  await page.route(transcriptURL, async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch();
    const transcript = await response.json();
    if (!Array.isArray(transcript.messages)) return route.fulfill({ response });
    transcript.messages.push({
      role: "assistant",
      content: [
        `[下载已保存附件](${base + attachmentPath(textAttachment.id)})`,
        `[不支持的接口](${base}%61pi/unbound-download-fixture)`,
      ].join("\n\n"),
    });
    await route.fulfill({ response, json: transcript });
  });
  const deepLink = page.url();
  await page.reload();
  await frame.getByText(marker, { exact: true }).last().waitFor();
  await verifyStartupRequests(frame, mount, first);
  const authorPhotoPath = mount + "api/auth/photo/100/portal-execution-user.png";
  const avatar = frame.locator(`.human-avatar img[src$="${authorPhotoPath}"]`).first();
  assert.equal(await avatar.evaluate(async img => { await img.decode(); return img.naturalWidth; }), 1);
  assert.equal(await avatar.getAttribute("loading"), "lazy");
  assert.ok(records.some(row => row.url.pathname === authorPhotoPath && row.status === 200 && row.type === "image/png"));
  const thumbnail = frame.locator('img[src^="blob:"]').and(frame.getByAltText(imageFile.name, { exact: true })).first();
  assert.equal(await thumbnail.evaluate(async img => { await img.decode(); return img.naturalWidth; }), 1);
  await thumbnail.click();
  const lightbox = frame.getByRole("dialog", { name: "查看大图 " + imageFile.name });
  await lightbox.locator('img[src^="blob:"]').and(lightbox.getByAltText(imageFile.name)).evaluate(img => img.decode());
  const imageRequests = await lightbox.evaluate(element => element.ownerDocument.defaultView.observedChatRequests);
  const reads = imageRequests.filter(row => new URL(row.url).pathname ===
    mount + "api/assistant/attachments/" + imageAttachment.id);
  assert.ok(reads.some(row => new URL(row.url).searchParams.get("view") === "thumbnail"));
  assert.ok(reads.some(row => !new URL(row.url).searchParams.has("view")));
  assert.ok(reads.every(row => row.rust && new URL(row.url).searchParams.get("sessionId") === sessionId));
  await lightbox.getByRole("button", { name: "关闭大图" }).click();
  await frame.getByRole("button", { name: textFile.name, exact: true }).first().click();
  await frame.getByText(textFile.buffer.toString().trim(), { exact: true }).waitFor();
  const saving = page.waitForEvent("download");
  await frame.getByRole("button", { name: "下载文件", exact: true }).click();
  const saved = await saving;
  assert.equal(saved.suggestedFilename(), textFile.name);
  assert.deepEqual(await readFile(await saved.path()), textFile.buffer);
  const markdownDownload = page.waitForEvent("download");
  await frame.getByRole("button", { name: "下载已保存附件", exact: true }).click();
  const markdownFile = await markdownDownload;
  assert.deepEqual(await readFile(await markdownFile.path()), textFile.buffer);
  const unsupported = frame.getByText("不支持的接口", { exact: true });
  assert.equal(await unsupported.evaluate(element => element.tagName), "SPAN");
  assert.equal(await frame.getByRole("link", { name: "不支持的接口" }).count(), 0);
  assert.ok(!records.some(row => row.url.pathname.includes("unbound-download-fixture")));
  await page.unroute(transcriptURL);
  const image = await page.request.get(base + attachmentPath(imageAttachment.id));
  assert.equal(image.status(), 200);
  assert.deepEqual(await image.body(), imageFile.buffer);

  const outsider = JSON.parse(process.env.PORTAL_CHAT_OUTSIDER);
  const stranger = await browser.newContext();
  try {
    const credential = await stranger.request.post(base + "api/auth/password", {
      headers: { Origin: origin }, data: { login: outsider.login, password: outsider.password },
    });
    assert.equal(credential.status(), 200, await credential.text());
    const importIntoProject = await stranger.request.post(base + "api/assistant/attachments", {
      headers: { Origin: origin }, multipart: { projectId: first, file: textFile },
    });
    assert.equal(importIntoProject.status(), 403);
    const unscoped = await stranger.request.get(base + "api/assistant/attachments/" + textAttachment.id);
    assert.equal(unscoped.status(), 404);
    // A direct conversation link grants the existing read-only transcript view.
    const linked = await stranger.request.get(base + "api/assistant/sessions/" + sessionId);
    assert.equal(linked.status(), 200);
    assert.equal((await linked.json()).readOnly, true);
    const crossProject = await stranger.request.get(base + attachmentPath(textAttachment.id));
    assert.equal(crossProject.status(), 200);
    assert.deepEqual(await crossProject.body(), textFile.buffer);
    const draftOnly = await page.request.post(base + "api/assistant/attachments", {
      headers: { Origin: origin }, multipart: { projectId: first, file: textFile },
    });
    assert.equal(draftOnly.status(), 201);
    const draftId = (await draftOnly.json()).id;
    const outsideTranscript = await stranger.request.get(base + attachmentPath(draftId));
    assert.equal(outsideTranscript.status(), 404);
  } finally {
    await stranger.request.dispose();
    await stranger.close();
  }

  await chooseChatProject(page, frame, second);
  assert.equal(await frame.getByText(marker, { exact: true }).count(), 0);
  const scoped = await page.request.get(base + "api/assistant/sessions?projectId=" + second);
  assert.ok(!(await scoped.json()).some(row => row.id === sessionId));
  const wrongProject = await page.request.get(base + "api/assistant/sessions/" + sessionId + "?projectId=" + second);
  assert.equal(wrongProject.status(), 404);
  await page.goto(deepLink);
  await frame.getByText(marker, { exact: true }).last().waitFor();
  const logout = await page.request.post(base + "api/auth/logout", { headers: { Origin: origin } });
  assert.ok(logout.ok());
  await page.reload();
  assert.equal(await page.locator('iframe[title="聊天工作台"]').count(), 0);
  assert.equal((await page.request.get(base + generationPath)).status(), 401);
  assert.equal((await page.request.get(base + attachmentPath(textAttachment.id))).status(), 401);
  assert.deepEqual([...new Set(records.filter(row => ["http:", "https:"].includes(row.url.protocol) &&
    row.url.origin === origin && !row.url.pathname.startsWith(mount))
    .map(row => row.url.pathname))], []);
  assert.deepEqual(errors, []);
  await verifyStandalone(reference.id);
  console.log(JSON.stringify({ mount, runner, generation: id, session: sessionId, projects: [first, second],
    routeAudit: routeAudit.receipt(), standaloneRouteAudit: standaloneRoutes.receipt(),
    reload: true, scopedHistory: true, logout: true, attachment: textAttachment.id,
    downloadedSHA256: createHash("sha256").update(textFile.buffer).digest("hex"),
    thumbnail: imageAttachment.id, rustPreview: true, authorPhoto: { size: 100, prefix: true, decodedWidth: 1 }, outsiderUploadStatus: 403, outsiderDraftStatus: 404,
    readOnlyTranscriptLink: true, references: { issue: reference.id, project: first, rust: true, standalone: true },
    markdownAttachmentDownload: true, unboundMarkdownLinkInert: true, bootstrap }));
}

const context = await browser.newContext({ acceptDownloads: true });
routeAudit.watch(context);
try {
  await verifyChat(context);
} finally {
  try {
    await context.request.dispose();
    await context.close();
  } finally {
    await browser.close();
  }
}
