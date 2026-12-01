// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { rename, writeFile } from "node:fs/promises";

export async function verifyCutover({ owner, reader, base, project, run, config, capture }) {
  async function activate(stages) {
    const next = config + ".next";
    await writeFile(next, stages + "\n", { mode: 0o600 });
    await rename(next, config);
  }
  const legacy = "/?projectId=" + project + "#/runs/" + run;
  const migrated = "/execution/#/runs/" + run + "?project=" + project;
  const snapshot = async () => {
    const response = await owner.request.get(base + "/api/runs/" + run);
    assert.equal(response.status(), 200);
    const { status, nodes, executionContext } = await response.json();
    return { status, nodes, executionContext };
  };
  const ids = async () => {
    const result = await owner.request.get(base + "/api/runs?projectId=" + project);
    assert.equal(result.status(), 200);
    return (await result.json()).map(item => item.id).sort();
  };
  const atGate = owner.getByText("Awaiting approval", { exact: true });
  const beforeIds = await ids();
  const beforeRun = await snapshot();
  assert.equal(beforeRun.nodes.gate.status, "waiting_approval");

  try {
    await activate("core");
    const entry = await owner.request.get(base + "/");
    assert.equal(entry.status(), 200);
    const entrySource = await entry.text();
    assert.match(entrySource, /execution-entry\.js/);
    assert.doesNotMatch(entrySource, /\/app\.js|\/styles\.css/);
    for (const callback of ["/login.html", "/bot-bind.html", "/bot-approve.html",
      "/gongfeng-oauth-done.html", "/knowledge-oauth-done.html", "/vscode.html"]) {
      const response = await owner.request.get(base + callback);
      assert.equal(response.status(), 200, callback);
      assert.match(response.headers()["content-type"], /^text\/html/, callback);
    }
    await owner.goto(base + "/execution/#/projects");
    await owner.getByRole("heading", { name: "Projects", exact: true }).waitFor();
    await owner.goto(base + legacy);
    await owner.waitForURL(base + migrated);
    await atGate.waitFor();
    await owner.goBack();
    await owner.getByRole("heading", { name: "Projects", exact: true }).waitFor();
    await owner.goForward();
    await owner.waitForURL(base + migrated);
    await owner.reload();
    await atGate.waitFor();
    await capture(owner, "cutover-01-core-active");

    await reader.goto(base + legacy);
    await reader.waitForURL(base + migrated);
    await reader.getByRole("heading", { name: "Release gate" }).waitFor();
    assert.equal(await reader.getByRole("button", { name: "Approve node" }).count(), 0);
    await owner.goto(base + "/#/projects/" + project + "/repos");
    await owner.waitForURL(url => url.pathname === "/" && url.searchParams.get("mantisLegacy") === "1" &&
      url.hash === "#/projects/" + project + "/repos");

    await activate("core,workbench,admin");
    await owner.goto(base + "/?projectId=" + project + "#/flow/mui-gated");
    await owner.waitForURL(base + "/execution/#/workflows/mui-gated?project=" + project);
    await owner.getByText("MUI gated workflow", { exact: true }).first().waitFor();
    await owner.goto(base + "/?projectId=" + project + "#/runners");
    await owner.waitForURL(base + "/execution/#/admin/runners?project=" + project);
    await owner.getByRole("heading", { name: "Execution machines", exact: true }).waitFor();
    await capture(owner, "cutover-02-administration");
    await reader.goto(base + "/#/platform");
    await reader.waitForURL(url => url.pathname === "/execution/" && url.hash.split("?")[0] === "#/admin/platform");
    await reader.getByRole("alert").getByText("Only platform administrators can access this page.").waitFor();

    await activate("legacy");
    await owner.goto(base + legacy);
    await owner.waitForURL(base + legacy);
    await owner.locator("#runsView.active").waitFor();
    await capture(owner, "cutover-03-legacy-rollback");
    assert.deepEqual(await ids(), beforeIds);
    assert.deepEqual(await snapshot(), beforeRun);

    await activate("core,workbench,admin");
    await owner.reload();
    await owner.waitForURL(base + migrated);
    await atGate.waitFor();
    assert.deepEqual(await ids(), beforeIds);
    assert.deepEqual(await snapshot(), beforeRun);
    await capture(owner, "cutover-04-enabled-again");
    console.log(JSON.stringify({ cutover: "passed", stages: ["core", "workbench", "admin"], run,
      status: beforeRun.status, gate: beforeRun.nodes.gate.status, distinctRuns: beforeIds.length,
      rollbackPreservedRun: true, migratedBookmarks: 3 }));
  } finally {
    await activate("legacy");
  }
}
