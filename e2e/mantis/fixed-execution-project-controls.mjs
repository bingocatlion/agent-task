// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const env = process.env;
const base = env.MANTIS_TEST_CONTROLS_URL;
const { chromium } = await import(pathToFileURL(env.MANTIS_EXECUTION_PLAYWRIGHT).href);
const browser = await chromium.launch({ channel: env.MANTIS_EXECUTION_CHROMIUM || "chrome" });
const observed = [];
try {
  async function open(actor, hash) {
    const context = await browser.newContext();
    await context.addCookies([{ name: "agentflow_user", value: env["MANTIS_TEST_CONTROLS_" + actor], url: base }]);
    await context.addInitScript(() => localStorage.setItem("loopforge.lang", "en"));
    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    page.on("response", response => {
      const path = new URL(response.url()).pathname;
      if (path.startsWith("/api/")) observed.push([response.request().method(), path, response.status()]);
    });
    await page.goto(base + "/execution/#/" + hash, { waitUntil: "domcontentloaded" });
    return page;
  }

  const project = encodeURIComponent(env.MANTIS_TEST_CONTROLS_PROJECT);
  switch (env.MANTIS_TEST_CONTROLS_CASE) {
    case "business-domains": {
      const admin = await open("ADMIN", "admin/business-domains?project=" + project);
      await admin.getByRole("button", { name: "New business domain", exact: true }).click();
      const create = admin.getByRole("dialog");
      await create.getByRole("textbox", { name: /^ID\b/ }).fill("browser-domain");
      await create.getByRole("textbox", { name: /^Name\b/ }).fill("Browser domain");
      await create.getByRole("button", { name: "Save", exact: true }).click();
      await admin.getByRole("table", { name: "Business domains" }).getByText("Browser domain", { exact: true }).waitFor();
      const projectPath = "projects/" + project + "?project=" + project;
      const owner = await open("OWNER", projectPath);
      await owner.getByRole("button", { name: "Change assignment", exact: true }).click();
      const assign = owner.getByRole("dialog");
      await assign.getByRole("combobox", { name: /^Business domain\b/ }).click();
      await owner.getByRole("option", { name: "Browser domain", exact: true }).click();
      await assign.getByLabel("Reason", { exact: true }).fill("Business domain browser proof");
      await assign.getByRole("button", { name: "Save", exact: true }).click();
      await owner.getByText("Business domain · Browser domain", { exact: true }).waitFor();
      await owner.getByRole("button", { name: "Assignment history", exact: true }).click();
      await owner.getByRole("table", { name: "Business domain assignment history" })
        .getByText("Business domain browser proof", { exact: true }).waitFor();
      const viewer = await open("VIEWER", projectPath);
      await viewer.getByText("Business domain · Browser domain", { exact: true }).waitFor();
      assert.equal(await viewer.getByRole("button", { name: "Change assignment", exact: true }).count(), 0);
      assert.equal(await viewer.getByRole("button", { name: "Assignment history", exact: true }).count(), 0);
      for (const [method, path] of [
        ["GET", "/api/business-domains"], ["PUT", "/api/business-domains"],
        ["PUT", "/api/projects/" + project + "/business-domain"],
        ["GET", "/api/projects/" + project + "/business-domain/history"],
      ]) {
        assert.ok(observed.some(([verb, uri, status]) => verb === method && uri === path && status === 200));
      }
      break;
    }
    case "queued-cancel": {
      const runID = encodeURIComponent(env.MANTIS_TEST_CONTROLS_RUN);
      const runPath = "runs/" + runID + "?project=" + project;
      const viewer = await open("VIEWER", runPath);
      await viewer.getByText("Queued", { exact: true }).waitFor();
      assert.equal(await viewer.getByRole("button", { name: "Cancel queued run", exact: true }).count(), 0);
      const member = await open("OWNER", runPath);
      await member.getByRole("button", { name: "Cancel queued run", exact: true }).click();
      await member.getByRole("dialog").getByRole("button", { name: "Confirm", exact: true }).click();
      await member.getByText("Cancelled", { exact: true }).waitFor();
      assert.ok(observed.some(([method, path, status]) => method === "GET" && path === "/api/runs/" + runID + "/control" && status === 200));
      assert.ok(observed.some(([method, path, status]) => method === "POST" && path === "/api/runs/" + runID + "/cancel" && status === 200));
      break;
    }
    case "active-cancel-controls": {
      const runID = encodeURIComponent(env.MANTIS_TEST_CONTROLS_RUN);
      const runPath = "runs/" + runID + "?project=" + project;
      const viewer = await open("VIEWER", runPath);
      await viewer.getByRole("heading", { name: "Cancel a live Runner script", exact: true }).waitFor();
      assert.equal(await viewer.getByRole("button", { name: "Cancel run", exact: true }).count(), 0);
      const member = await open("OWNER", runPath);
      await member.getByRole("button", { name: "Cancel run", exact: true }).waitFor();
      assert.ok(observed.some(([method, path, status]) => method === "GET" && path === "/api/runs/" + runID + "/control" && status === 200));
      break;
    }
    case "active-cancel-pending": {
      const runID = encodeURIComponent(env.MANTIS_TEST_CONTROLS_RUN);
      const member = await open("OWNER", "runs/" + runID + "?project=" + project);
      await member.getByText("Cancellation requested", { exact: true }).waitFor();
      assert.equal(await member.getByRole("button", { name: "Cancel run", exact: true }).count(), 0);
      break;
    }
    default:
      throw new Error("Missing fixed execution browser case");
  }
  console.log("Mantis MUI fixed execution verified " + env.MANTIS_TEST_CONTROLS_CASE);
} finally {
  if (observed.length) console.log(JSON.stringify(observed));
  await browser.close();
}
