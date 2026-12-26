// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

export async function verifyAdministration({ owner, admin, member, reader, base, project, env, go, wait, confirm, select, capture }) {
  const open = (page, key) => go(page, "#/admin/" + key + "?project=" + project);
  const button = (page, name) => page.getByRole("button", { name, exact: true });
  const row = (page, label) => page.getByRole("row").filter({ has: page.getByRole("cell", { name: label, exact: true }) });
  const dialog = page => page.getByRole("dialog");
  const runnerName = "mui-real-runner";
  const runnerPath = base + "/api/runners/" + env.MANTIS_TEST_RUNNER;

  await go(owner, "#/projects?project=" + project);
  await wait(owner.getByRole("tab", { name: "Projects", exact: true }));
  assert.equal(await owner.getByRole("tab", { name: "Administration", exact: true }).count(), 1);
  await owner.getByRole("tab", { name: "Administration", exact: true }).click();
  await owner.waitForURL(url => url.hash.startsWith("#/admin"));
  await wait(row(owner, runnerName).getByRole("cell", { name: "online", exact: true }));
  await button(row(owner, runnerName), "Run limit").click();
  await dialog(owner).getByLabel("Maximum runs").fill("2");
  await button(dialog(owner), "Save").click();
  await wait(row(owner, runnerName).getByRole("cell", { name: "2", exact: true }));
  await button(row(owner, runnerName), "Share projects").click();
  await wait(dialog(owner).getByText("MUI rollout project", { exact: true }));
  await button(dialog(owner), "Save").click();
  await dialog(owner).waitFor({ state: "hidden" });
  await button(owner, "Set default machine").click();
  await wait(dialog(owner).getByText(runnerName, { exact: true }));
  await button(dialog(owner), "Save").click();
  await dialog(owner).waitFor({ state: "hidden" });
  await button(owner, "Bind Runner").click();
  await button(dialog(owner), "Generate code").click();
  const code = dialog(owner).getByLabel("One-time value");
  await wait(code);
  assert.equal(await code.getAttribute("type"), "password");
  assert.ok(await code.inputValue());
  await button(dialog(owner), "Done").click();
  assert.equal(await owner.getByLabel("One-time value").count(), 0);
  await capture(owner, "02-mui-runner-operations");

  await open(admin, "runners");
  await wait(button(admin, "Platform run limit"));
  await open(member, "runners");
  await wait(row(member, runnerName));
  assert.equal(await button(row(member, runnerName), "Share projects").count(), 0);
  assert.equal(await button(member, "Platform run limit").count(), 0);
  for (const page of [admin, member, reader]) {
    assert.equal((await page.request.put(runnerPath + "/run-limit", { data: { runLimit: 9 } })).status(), 403);
  }
  assert.equal((await member.request.put(runnerPath + "/shared-projects", { data: { projectIds: [] } })).status(), 403);

  async function create(page, key, name, path, fields, status = 200) {
    await open(page, key);
    await button(page, "Create").click();
    await wait(dialog(page));
    await dialog(page).getByLabel(/^Name/).fill(name);
    for (const [label, value] of fields) await dialog(page).getByLabel(label).fill(value);
    const response = page.waitForResponse(response => new URL(response.url()).pathname === path && response.request().method() === "PUT");
    await button(dialog(page), "Save").click();
    const saved = await response;
    assert.equal(saved.status(), status, key + " save");
    await wait(row(page, name));
  }

  await create(owner, "sandboxes", "Admin proof native sandbox", "/api/sandboxes", []);
  const sandboxes = await (await owner.request.get(base + "/api/sandboxes?projectId=" + project)).json();
  const sandbox = sandboxes.find(item => item.name === "Admin proof native sandbox");
  const target = await (await owner.request.get(base + "/api/workflows/mui-gated")).json();
  const configured = await owner.request.put(base + "/api/workflows", {
    data: { ...target, sandboxProfileId: sandbox.id, autoSelectSandbox: false },
  });
  assert.equal(configured.status(), 200);
  assert.equal((await configured.json()).sandboxProfileId, sandbox.id);
  await create(member, "rules", "Member proof rule", "/api/rules", [["Rule content", "Return smoke test artifacts."]]);
  await open(reader, "rules");
  await wait(row(reader, "Member proof rule"));
  assert.equal(await button(reader, "Create").count(), 0);
  assert.equal(await button(row(reader, "Member proof rule"), "Edit").count(), 0);
  assert.equal((await reader.request.put(base + "/api/rules", {
    data: { id: "admin-ui-denied", projectId: project, name: "denied", content: "fixture" },
  })).status(), 403);
  await capture(reader, "03-mui-viewer-rules");

  await create(owner, "skills", "Admin proof skill", "/api/skills", []);
  await button(row(owner, "Admin proof skill"), "Files").click();
  await button(owner, "Replace files").click();
  const replaceFiles = owner.getByRole("dialog", { name: "Replace files", exact: true });
  await replaceFiles.locator('input[type="file"]').setInputFiles({
    name: "SKILL.md", mimeType: "text/markdown", buffer: Buffer.from("---\nname: admin-proof-skill\ndescription: Fixture\n---\nFixture.\n"),
  });
  await button(replaceFiles, "Upload").click();
  await replaceFiles.waitFor({ state: "hidden" });
  await button(row(owner, "Admin proof skill"), "Files").click();
  const downloadEvent = owner.waitForEvent("download");
  await button(owner, "Download").click();
  const download = await downloadEvent;
  assert.equal(download.suggestedFilename(), "SKILL.md");
  assert.match(await readFile(await download.path(), "utf8"), /Fixture/);
  await button(owner, "Close").click();

  await open(owner, "mcp");
  await button(owner, "Create").click();
  await dialog(owner).getByLabel(/^Name/).fill("Admin proof MCP");
  await dialog(owner).getByLabel("URL").fill("http://127.0.0.1:9/mcp");
  await button(dialog(owner), "Add").click();
  await dialog(owner).getByLabel("Key").fill("Authorization");
  const dummy = "Bearer mantis-ui-fixture-secret";
  await dialog(owner).getByLabel("Value").fill(dummy);
  const putMCP = owner.waitForResponse(response => new URL(response.url()).pathname === "/api/mcp-servers" && response.request().method() === "PUT");
  await button(dialog(owner), "Save").click();
  const mcpResponse = await putMCP;
  assert.equal(mcpResponse.status(), 200);
  assert.ok(!(await mcpResponse.text()).includes(dummy));
  await wait(row(owner, "Admin proof MCP"));
  const mcp = (await (await owner.request.get(base + "/api/mcp-servers")).json()).find(item => item.name === "Admin proof MCP");
  assert.equal(mcp.headers.Authorization, "******");
  await button(row(owner, "Admin proof MCP"), "Edit").click();
  assert.equal(await dialog(owner).getByLabel("Value").inputValue(), "******");
  await button(dialog(owner), "Cancel").click();

  await create(admin, "agents", "Admin proof role", "/api/agents", [["Role prompt", "Write a fixture report."]]);
  await button(row(admin, "Admin proof role"), "Edit").click();
  // The three selectors use the existing asset IDs and assign the same project-scoped assets.
  for (const [label, option] of [["Bound rules", "Member proof rule"], ["Bound Skills", "Admin proof skill"], ["Bound MCP", "Admin proof MCP"]]) {
    await select(admin, label, option);
    await admin.keyboard.press("Escape");
  }
  await button(dialog(admin), "Save").click();
  await dialog(admin).waitFor({ state: "hidden" });
  const role = (await (await admin.request.get(base + "/api/agents?projectId=" + project)).json()).find(item => item.name === "Admin proof role");
  assert.equal(role.rules.length, 1);
  assert.equal(role.skills.length, 1);
  assert.deepEqual(role.mcpServers, [mcp.id]);
  await capture(admin, "04-mui-agent-catalog");

  const credentialsPath = base + "/api/projects/" + project + "/credentials";
  await open(admin, "credentials");
  await button(admin, "Create credential").click();
  await dialog(admin).getByLabel("Credential name").fill("Acceptance credential");
  await dialog(admin).getByLabel("Credential value").fill(dummy);
  const credentialWrite = admin.waitForResponse(response => response.url() === credentialsPath && response.request().method() === "POST");
  await button(dialog(admin), "Save").click();
  const stored = await credentialWrite;
  assert.equal(stored.status(), 201);
  assert.ok(!(await stored.text()).includes(dummy));
  await wait(row(admin, "Acceptance credential"));
  await capture(admin, "05-mui-project-credentials");

  await open(member, "credentials");
  await wait(row(member, "Acceptance credential"));
  assert.equal(await button(member, "Create credential").count(), 0);
  const meta = await member.request.get(credentialsPath);
  assert.equal(meta.status(), 200);
  assert.equal((await meta.json()).canManage, false);
  assert.ok(!(await meta.text()).includes(dummy));
  assert.equal((await member.request.post(credentialsPath, { data: {} })).status(), 403);
  await open(reader, "credentials");
  assert.equal((await reader.request.get(credentialsPath)).status(), 403);
  await wait(reader.getByRole("alert"));
  assert.equal(await button(reader, "Create credential").count(), 0);

  await open(owner, "tokens");
  await button(owner, "Create token").click();
  await dialog(owner).getByLabel("Name").fill("Acceptance token");
  await button(dialog(owner), "Save").click();
  const token = dialog(owner).getByLabel("One-time value");
  await wait(token);
  assert.equal(await token.getAttribute("type"), "password");
  const once = await token.inputValue();
  assert.ok(once);
  await button(dialog(owner), "Done").click();
  assert.ok(!(await (await owner.request.get(base + "/api/auth/tokens")).text()).includes(once));
  await button(row(owner, "Acceptance token"), "Revoke").click();
  await confirm(owner, "Revoke token", true);
  await dialog(owner).waitFor({ state: "hidden" });
  assert.equal((await owner.request.get(base + "/api/projects/" + project + "/credentials", { headers: { Authorization: "Bearer " + once } })).status(), 401);

  await open(admin, "platform-access");
  await wait(row(admin, "mui-admin"));
  for (const page of [member, reader]) {
    await open(page, "platform-access");
    await wait(page.getByText("Only platform administrators can access this page."));
    assert.equal((await page.request.get(base + "/api/platform/admins")).status(), 403);
  }
  await open(admin, "platform");
  await button(admin, "Edit address").click();
  await dialog(admin).getByLabel("Public address").fill("https://mantis.example.invalid");
  await button(dialog(admin), "Save").click();
  await wait(admin.getByRole("cell", { name: "https://mantis.example.invalid" }));
  await wait(admin.getByRole("cell", { name: "mui-admin", exact: true }).first());
  await button(admin, "Clear saved address").click();
  await confirm(admin, "Clear saved address");
  await admin.getByRole("cell", { name: "https://mantis.example.invalid" }).waitFor({ state: "hidden" });
  await capture(admin, "06-mui-platform-settings");

  const views = [
    ["settings", "Conversation preferences"], ["models", "Models and personal credentials"], ["access", "Project access"],
    ["bots", "Notification bots"], ["knowledge", "Personal knowledge sources"], ["collaboration", "Collaboration spaces"],
    ["integrations", "Authentication providers"], ["schedules", "Scheduled jobs"], ["evolution", "Pending proposals"],
    ["observability", "Execution observability"], ["usage", "Usage"],
  ];
  for (const [key, table] of views) {
    await open(owner, key);
    await wait(owner.getByRole("table", { name: table }));
    assert.equal(await owner.getByRole("alert").count(), 0, key + " should complete without an error");
  }
  await open(owner, "settings");
  await button(owner, "Edit preferences").click();
  await dialog(owner).getByLabel("Custom instructions").fill("Use local test fixtures.");
  const savedPrefs = owner.waitForResponse(response => new URL(response.url()).pathname === "/api/assistant/preferences" && response.request().method() === "PUT");
  await button(dialog(owner), "Save").click();
  assert.equal((await savedPrefs).status(), 200);
  await dialog(owner).waitFor({ state: "hidden" });
  await button(owner, "Edit preferences").click();
  assert.equal(await dialog(owner).getByLabel("Custom instructions").inputValue(), "Use local test fixtures.");
  await button(dialog(owner), "Cancel").click();

  await open(member, "collaboration");
  await button(member, "Create space").click();
  await dialog(member).getByLabel("Title").fill("Admin batch coordination");
  await button(dialog(member), "Save").click();
  await wait(row(member, "Admin batch coordination"));
  await open(reader, "collaboration");
  await wait(row(reader, "Admin batch coordination"));
  assert.equal(await button(reader, "Create space").count(), 0);

  await open(owner, "schedules");
  await button(owner, "Create schedule").click();
  await dialog(owner).getByLabel(/^Name/).fill("Admin batch trigger");
  await select(owner, "LOOP", "MUI gated workflow");
  await button(dialog(owner), "Save").click();
  await wait(row(owner, "Admin batch trigger"));
  await open(reader, "schedules");
  await wait(row(reader, "Admin batch trigger"));
  assert.equal(await button(row(reader, "Admin batch trigger"), "Enable").count(), 0);
  await button(row(owner, "Admin batch trigger"), "Enable").click();
  await confirm(owner, "Change schedule status");
  await wait(button(row(owner, "Admin batch trigger"), "Disable"));
  await button(row(owner, "Admin batch trigger"), "Disable").click();
  await confirm(owner, "Change schedule status");
  await wait(button(row(owner, "Admin batch trigger"), "Enable"));
  await capture(owner, "08-mui-scheduling");

  await open(owner, "runners");
  await owner.setViewportSize({ width: 390, height: 844 });
  await button(owner, "Appearance").click();
  const appearance = owner.getByRole("dialog", { name: "Appearance settings" });
  await button(appearance, "Dark").click();
  await button(appearance, "Ocean").click();
  await button(appearance, "Done").click();
  await owner.waitForFunction(() => document.documentElement.dataset.mantisSkin === "ocean" && document.documentElement.style.colorScheme === "dark");
  await select(owner, "Administration page", "Rules");
  await wait(row(owner, "Member proof rule"));
  assert.ok(await owner.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await capture(owner, "07-mui-admin-mobile-skin");
  await button(owner, "Appearance").click();
  await button(appearance, "Reset to default").click();
  await button(appearance, "Done").click();
  await owner.setViewportSize({ width: 1350, height: 900 });
  console.log("Mantis administration: Runner settings, catalog and asset bindings, credential masking, token revocation, admin audit metadata, role gates, mobile navigation, and 11 other entry points passed");
  return sandbox.id;
}
