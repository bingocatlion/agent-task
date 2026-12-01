// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { copyFile, mkdir, realpath, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export async function verifyZYMIConsole({
  root,
  component,
  consoleScript,
  browserExecutable,
  upstream,
  origin,
  org,
  project,
  runId,
}) {
  const resolver = createRequire(pathToFileURL(consoleScript));
  const fromTenant = createRequire(
    new URL("../apps/tenant/package.json", pathToFileURL(consoleScript)),
  );
  const load = (name) => import(pathToFileURL(resolver.resolve(name)).href);
  const [{ createServer }, { default: vuePlugin }] = await Promise.all([
    load("vite"),
    load("@vitejs/plugin-vue"),
  ]);
  const { chromium } = resolver("playwright");
  const staging = join(root, "console-view");
  await mkdir(staging);
  const site = await realpath(staging);
  await Promise.all([
    copyFile(component, join(site, "workspace-runs.vue")),
    copyFile(
      join(dirname(component), "workspace-mantis-run.vue"),
      join(site, "workspace-mantis-run.vue"),
    ),
    copyFile(join(dirname(component), "api.ts"), join(site, "api.ts")),
  ]);
  const store = join(site, "store.mjs");
  await writeFile(
    store,
    `
    export const useAuthStore = () => ({ async restoreSession() {} });
    export const useSessionStore = () => ({
      context: { csrf_token: 'pilot-csrf', tenant: { tenant_id: 'pilot', app_id: '1' }, account: { user_id: '4' } },
    });
  `,
  );
  await writeFile(
    join(site, "index.html"),
    `
    <!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1"></head>
    <body><main id="app"></main><script type="module" src="/entry.mjs"></script></body></html>
  `,
  );
  await writeFile(
    join(site, "entry.mjs"),
    `
    import { createApp } from 'vue';
    import { ElConfigProvider } from 'element-plus';
    import '#element-style';
    import WorkspaceRuns from '#workspace-runs';
    createApp(WorkspaceRuns, ${JSON.stringify({
      orgId: org,
      project: {
        id: project,
        visibility: "organization",
        role: "lead",
        name: "ZYMI 验收项目",
      },
    })}).component('ElConfigProvider', ElConfigProvider).mount('#app');
  `,
  );

  const element = dirname(fromTenant.resolve("element-plus/package.json"));
  const vue = dirname(fromTenant.resolve("vue/package.json"));
  const modules = fileURLToPath(
    new URL("../node_modules", pathToFileURL(consoleScript)),
  );
  const vite = await createServer({
    configFile: false,
    root: site,
    logLevel: "error",
    plugins: [vuePlugin()],
    resolve: {
      alias: {
        "#/store": store,
        "#workspace-runs": join(site, "workspace-runs.vue"),
        "#element-style": join(element, "dist", "index.css"),
        "element-plus": join(element, "es", "index.mjs"),
        vue: join(vue, "dist", "vue.esm-bundler.js"),
      },
    },
    optimizeDeps: { noDiscovery: true, include: ["vue", "element-plus"] },
    server: {
      host: "127.0.0.1",
      port: 0,
      fs: { allow: [site, modules, dirname(modules)] },
      proxy: {
        "/api/v1/workspace": {
          target: upstream,
          configure(proxy) {
            proxy.on("proxyReq", (request) =>
              request.setHeader("origin", origin),
            );
          },
        },
      },
    },
  });
  let browser;
  try {
    await vite.listen();
    const url = vite.resolvedUrls.local[0];
    browser = await chromium.launch({
      headless: true,
      ...(browserExecutable ? { executablePath: browserExecutable } : {}),
    });
    const context = await browser.newContext({
      viewport: { width: 1120, height: 900 },
    });
    await context.addCookies([
      { name: "zymi_console_tenant", value: "reviewer", url },
    ]);
    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    const pageErrors = [];
    page.on("pageerror", (error) => pageErrors.push(error.message));
    await page.goto(url);
    const rows = page
      .getByRole("row")
      .filter({ hasText: "workspace-web-smoke-v1" });
    assert.ok((await rows.count()) <= 1);
    await rows.getByRole("button", { name: "运行与证据" }).click();
    const view = page.getByRole("region", { name: "Mantis 工作流" });
    await view.getByRole("row", { name: "Mantis 工作流 成功" }).waitFor();
    await view.getByRole("row", { name: "ZYMI 正式测试 失败" }).waitFor();
    await view.getByRole("row", { name: "ZYMI 验收审批 待审批" }).waitFor();
    await view.getByRole("link", { name: "result" }).waitFor();
    await view.getByLabel("审批说明").fill("Formal assertion failed");
    assert.equal(
      await view.getByRole("button", { name: "批准验收" }).isDisabled(),
      true,
    );
    const verdict = page.waitForResponse(
      (response) =>
        response.url().endsWith(`/runs/${runId}/mantis/acceptance`) &&
        response.request().method() === "POST",
    );
    await view.getByRole("button", { name: "驳回验收" }).click();
    assert.equal((await verdict).status(), 201);
    await view.getByRole("row", { name: "ZYMI 验收审批 已驳回" }).waitFor();
    await page.screenshot({
      path: process.env.ZYMI_PILOT_SCREENSHOT || join(root, "review.png"),
    });
    assert.deepEqual(pageErrors, []);
  } finally {
    await browser?.close();
    await vite.close();
  }
}
