// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir } from "node:fs/promises";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { expect } from "@playwright/test";

async function verifyGeneratedStdio(binary, args, token, expectedAgent, revoke) {
  const processEnv = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("MANTIS_")));
  const child = spawn(resolve(binary), args, {
    stdio: ["pipe", "pipe", "ignore"],
    env: { ...processEnv, MANTIS_TOKEN: token },
  });
  child.stdin.on("error", () => {});
  const exited = once(child, "exit");
  void exited.catch(() => {});
  const output = createInterface({ input: child.stdout });
  const lines = output[Symbol.asyncIterator]();
  let seq = 0;
  function send(method, params = {}, notification = false) {
    const id = ++seq;
    child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...(notification ? {} : { id }), method, params })}\n`);
    return id;
  }
  async function responseFor(id) {
    const signal = AbortSignal.timeout(5_000);
    while (!signal.aborted) {
      const item = await Promise.race([
        lines.next(),
        exited.then(() => ({ done: true })),
        delay(5_000, { done: true }, { ref: false }),
      ]);
      assert.ok(!item.done, "real stdio process did not return a response");
      const response = JSON.parse(item.value);
      if (response.id === id) return response;
    }
    throw new Error("real stdio process did not answer the requested id");
  }
  async function resultFor(id) {
    const response = await responseFor(id);
    assert.ok(!response.error, "stdio rejected the read-only request");
    return response.result;
  }
  try {
    const initialized = await resultFor(
      send("initialize", {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "mantis-generated-config-e2e", version: "1.0.0" },
      }),
    );
    assert.ok(initialized.protocolVersion);
    send("notifications/initialized", {}, true);
    const tools = await resultFor(send("tools/list"));
    assert.ok(tools.tools.some((tool) => tool.name === "whoami"));
    assert.ok(!tools.tools.some((tool) => tool.name === "claim_task"), "read token exposed a claim tool");
    const identity = await resultFor(send("tools/call", { name: "whoami", arguments: {} }));
    assert.equal(identity.structuredContent.data.agent_id, expectedAgent);
    assert.equal(identity.structuredContent.data.scope, "read");
    await revoke();
    const [discovery, cachedCall] = [
      await responseFor(send("tools/list")),
      await responseFor(send("tools/call", { name: "whoami", arguments: {} })),
    ];
    for (const response of [discovery, cachedCall]) {
      assert.equal(response.result, undefined, "revoked stdio session returned an authorized result");
      assert.match(response.error?.message ?? "", /401|UNAUTHORIZED|invalid|revoked/i);
    }
  } finally {
    child.stdin.end();
    output.close();
    const status = await Promise.race([exited.catch(() => []), delay(2_000, undefined, { ref: false })]);
    if (status === undefined) child.kill();
  }
}

export async function verifyMCPConnection(browser, read, write, api, ownerToken, readerPage, binary) {
  await api(write, "/projects", "POST", { id: "other-connection-project" });
  const existing = await api(write, "/agents", "POST", {
    project: "demo",
    name: "MCP read-only fixture",
    scope: "read",
  });
  const other = await api(write, "/agents", "POST", {
    project: "other-connection-project",
    name: "Other project fixture",
    scope: "write",
  });
  const context = await browser.newContext({ permissions: ["clipboard-read", "clipboard-write"] });
  const page = await context.newPage();
  page.setDefaultTimeout(8_000);
  try {
    await readerPage.getByRole("tab", { name: "Agent", exact: true }).click();
    await expect(readerPage.getByRole("button", { name: "MCP 接入向导", exact: true })).toHaveCount(0);
    await readerPage.getByRole("tab", { name: "任务看板", exact: true }).click();

    await page.goto(`${read}/#/hub/agents`);
    await page.getByLabel("访问 Token").fill(ownerToken);
    await page.getByRole("button", { name: "连接", exact: true }).click();
    await page.getByRole("button", { name: "MCP 接入向导", exact: true }).press("Enter");
    const wizard = page.getByRole("dialog", { name: "MCP 接入向导" });
    await expect(wizard.getByRole("textbox", { name: "接入项目" })).toHaveValue("demo");
    const choose = async (field, option) => {
      await wizard.getByRole("combobox", { name: field, exact: true }).click();
      await page.getByRole("option", { name: option, exact: true }).click();
    };
    await choose("选择身份", "MCP read-only fixture");
    await expect(page.getByRole("listbox")).toBeHidden();
    await expect(wizard.getByRole("textbox", { name: "当前权限" })).toHaveValue("只读");
    const screenshots = process.env.MANTIS_MCP_UI_EVIDENCE;
    if (screenshots) {
      await mkdir(screenshots, { recursive: true });
      await page.screenshot({ path: join(screenshots, "mcp-identity.png") });
    }
    await wizard.getByRole("button", { name: "生成配置", exact: true }).click();
    const preview = wizard.getByRole("textbox", { name: "MCP 配置片段" });
    const client = wizard.getByRole("combobox", { name: "客户端" });
    assert.match(await preview.inputValue(), /bearer_token_env_var = "MANTIS_TOKEN"/u);
    await wizard.getByRole("button", { name: "复制配置", exact: true }).click();
    await expect(wizard.getByText("配置已复制", { exact: true })).toBeVisible();
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), await preview.inputValue());

    const supplied = wizard.getByLabel("测试用 Agent Token");
    await supplied.fill(other.token);
    await wizard.getByRole("button", { name: "测试 Hub 连接", exact: true }).click();
    await expect(wizard.getByRole("alert").filter({ hasText: "凭证与所选项目或身份不一致" })).toBeVisible();
    await supplied.fill(existing.token);
    await wizard.getByRole("button", { name: "测试 Hub 连接", exact: true }).click();
    await expect(wizard.getByRole("status").filter({ hasText: "HTTP MCP 已连通" })).toContainText("只读");
    assert.ok(!(await preview.inputValue()).includes(existing.token), "configuration contained an Agent credential");

    await choose("连接方式", "stdio");
    assert.match(await preview.inputValue(), /env_vars = \["MANTIS_TOKEN"\]/u);
    await expect(client).toContainText("Codex");
    await choose("客户端", "Claude Code");
    const claude = JSON.parse(await preview.inputValue()).mcpServers.mantis;
    assert.deepEqual(claude.args, ["stdio", "-url", read]);
    assert.equal(claude.env.MANTIS_TOKEN, `\${MANTIS_TOKEN}`);
    const stdioAgent = await api(write, "/agents", "POST", { project: "demo", name: "stdio revocation fixture", scope: "read" });
    await verifyGeneratedStdio(binary, claude.args, stdioAgent.token, stdioAgent.agent_id,
      () => api(write, `/agents/${stdioAgent.agent_id}`, "DELETE"));
    await choose("客户端", "Cursor");
    const cursor = JSON.parse(await preview.inputValue()).mcpServers.mantis;
    assert.equal(cursor.env.MANTIS_TOKEN, `\${env:MANTIS_TOKEN}`);
    await choose("连接方式", "HTTP");
    const remote = JSON.parse(await preview.inputValue()).mcpServers.mantis;
    assert.equal(remote.url, `${read}/mcp`);
    assert.equal(remote.headers.Authorization, `Bearer \${env:MANTIS_TOKEN}`);
    await choose("客户端", "Claude Code");
    const claudeRemote = JSON.parse(await preview.inputValue()).mcpServers.mantis;
    assert.equal(claudeRemote.url, `${read}/mcp`);
    assert.equal(claudeRemote.headers.Authorization, `Bearer \${MANTIS_TOKEN}`);
    await choose("客户端", "Cursor");

    await page.setViewportSize({ width: 390, height: 844 });
    await expect(wizard.getByRole("button", { name: "关闭", exact: true })).toBeInViewport();
    if (screenshots) await page.screenshot({ path: join(screenshots, "mcp-config-mobile.png") });
    await api(write, `/agents/${existing.agent_id}`, "DELETE");
    await wizard.getByRole("button", { name: "测试 Hub 连接", exact: true }).click();
    await expect(wizard.getByRole("alert").filter({ hasText: "凭证无效、已过期或已撤销" })).toBeVisible();
    await expect(wizard.getByRole("button", { name: "测试 Hub 连接", exact: true })).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(wizard).toBeHidden();

    await page.getByRole("button", { name: "MCP 接入向导", exact: true }).click();
    await choose("选择身份", "新建身份");
    await choose("角色", "Reviewer");
    await wizard.getByRole("textbox", { name: "身份名称" }).fill("MCP guided reviewer");
    const { next_cursor: before } = await api(write, "/projects/demo/events?after=0", "GET");
    const requests = [];
    const receipts = [];
    const reviewerRoute = "**/api/hub/v1/reviewers";
    await page.route(reviewerRoute, async route => {
      requests.push(route.request().postDataJSON());
      const committed = await route.fetch();
      assert.equal(committed.status(), 200);
      receipts.push(await committed.json());
      if (requests.length === 1) await route.abort("failed");
      else if (requests.length === 2) await route.fulfill({ status: 200, contentType: "application/json", body: "null" });
      else await route.fulfill({ response: committed });
    });
    await wizard.getByRole("button", { name: "签发并生成配置", exact: true }).click();
    await expect(wizard.getByText(/凭证签发失败|凭证签发结果待确认/)).toBeVisible();
    await expect.poll(() => receipts.length).toBe(1);
    const firstCreation = receipts[0];
    const openWizard = () => page.getByRole("button", { name: "MCP 接入向导", exact: true }).click();
    const closeWizard = () => wizard.getByRole("button", { name: "关闭", exact: true }).click();
    const retry = wizard.getByRole("button", { name: "重试原签发请求", exact: true });
    async function connect(credential) {
      await page.getByLabel("访问 Token").fill(credential);
      await page.getByRole("button", { name: "连接", exact: true }).click();
      await expect(page.getByRole("tab", { name: "Agent", exact: true })).toBeVisible();
    }
    async function selectProject(project) {
      await page.getByRole("combobox", { name: "项目", exact: true }).click();
      await page.getByRole("option", { name: project, exact: true }).click();
    }

    await page.reload();
    await connect(other.token);
    await expect(page.getByRole("button", { name: "MCP 接入向导", exact: true })).toHaveCount(0);
    await page.getByRole("button", { name: "退出", exact: true }).click();
    await connect(ownerToken);
    await selectProject("other-connection-project");
    await openWizard();
    await expect(retry).toHaveCount(0);
    await closeWizard();
    await selectProject("demo");
    await openWizard();
    await expect(retry).toBeEnabled();
    assert.equal(requests.length, 1, "Reload and project switching must leave recovery under Owner control");
    assert.match(requests[0].request_id, /^mcp-identity-[a-f0-9]{32}$/);
    await retry.click();
    await expect(wizard.getByRole("alert").filter({ hasText: "凭证签发结果待确认" })).toBeVisible();
    await expect(wizard.getByLabel("新 Agent Token")).toHaveCount(0);
    await retry.click();
    await expect(wizard.getByText("新 Token 仅在此处显示", { exact: true })).toBeVisible();
    await page.reload();
    await connect(ownerToken);
    await openWizard();
    await expect(retry).toBeEnabled();
    assert.equal(requests.length, 3, "A credential lost during reload must only be recovered when requested");
    await retry.click();
    await expect(wizard.getByText("新 Token 仅在此处显示", { exact: true })).toBeVisible();
    const issued = await wizard.getByLabel("新 Agent Token").inputValue();
    assert.ok(issued.length >= 32 && issued === firstCreation.token, "wizard did not recover the first credential");
    assert.equal(receipts.length, 4);
    for (let index = 1; index < requests.length; index++) {
      assert.deepEqual(requests[index], requests[0]);
      assert.ok(receipts[index].agent_id === firstCreation.agent_id && receipts[index].token === firstCreation.token &&
        receipts[index].expires_at === firstCreation.expires_at, "creation replay returned a different receipt");
    }
    const projectAgents = await api(write, "/projects/demo/agents", "GET");
    assert.deepEqual(projectAgents.filter(agent => agent.name === "MCP guided reviewer").map(agent => agent.agent_id),
      [firstCreation.agent_id]);
    const { items: events } = await api(write, `/projects/demo/events?after=${before}`, "GET");
    assert.equal(events.filter(event => event.kind === "agent_created" && event.actor === firstCreation.agent_id).length, 1);
    await page.unroute(reviewerRoute);
    assert.ok(!(await preview.inputValue()).includes(issued), "configuration contained an issued credential");
    assert.equal(await page.evaluate(credential => [...Object.values(localStorage), ...Object.values(sessionStorage)]
      .some(value => value.includes(credential)), issued), false, "browser storage contained an issued credential");
    await wizard.getByRole("button", { name: "测试 Hub 连接", exact: true }).click();
    await expect(wizard.getByRole("status").filter({ hasText: "HTTP MCP 已连通" })).toContainText("Reviewer");
    await closeWizard();
    await expect(page.getByLabel("新 Agent Token")).toHaveCount(0);
    await openWizard();
    await expect(retry).toHaveCount(0);

    const revokedName = "MCP guided Agent revoked before recovery";
    const agentRoute = "**/api/hub/v1/agents";
    const ordinaryRequests = [];
    let revokedAgentID;
    await page.route(agentRoute, async route => {
      ordinaryRequests.push(route.request().postDataJSON());
      if (ordinaryRequests.length === 1) {
        const committed = await route.fetch();
        assert.equal(committed.status(), 200);
        revokedAgentID = (await committed.json()).agent_id;
        await route.abort("failed");
      } else {
        await route.continue();
      }
    });
    await wizard.getByRole("textbox", { name: "身份名称" }).fill(revokedName);
    await wizard.getByRole("button", { name: "签发并生成配置", exact: true }).click();
    await expect(wizard.getByText(/凭证签发结果待确认/)).toBeVisible();
    assert.ok(revokedAgentID);
    await api(write, `/agents/${revokedAgentID}`, "DELETE");
    await closeWizard();
    await openWizard();
    await retry.click();
    await expect(wizard.getByText("The originally issued primary credential is no longer active.", { exact: true })).toBeVisible();
    await expect(retry).toHaveCount(0);
    await expect(wizard.getByLabel("新 Agent Token")).toHaveCount(0);
    assert.deepEqual(ordinaryRequests, [ordinaryRequests[0], ordinaryRequests[0]]);
    await page.unroute(agentRoute);
    const afterRevocation = await api(write, "/projects/demo/agents", "GET");
    assert.deepEqual(afterRevocation.filter(agent => agent.name === revokedName).map(agent => agent.agent_id), [revokedAgentID]);

    console.log(
      "MUI MCP wizard recovered the original Reviewer credential after reload and an empty reply, verified isolation and one creation event, and rejected the revoked Agent credential.",
    );
  } finally {
    await context.close();
  }
}
