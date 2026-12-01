// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { spawn, execFile, execFileSync } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import { createHash, randomUUID } from "node:crypto";
const root = process.env.ZYMI_PILOT_ROOT;
const binary = process.env.ZYMI_PILOT_BIN;
const db = process.env.ZYMI_PILOT_DATABASE;
const external = process.env.ZYMI_PILOT_PLATFORM;
const platformToken = process.env.ZYMI_PILOT_PLATFORM_TOKEN;
const hub = process.env.ZYMI_PILOT_HUB;
const hubOwner = process.env.ZYMI_PILOT_HUB_OWNER;
const formalRunner = process.env.ZYMI_PILOT_TEST_RUNNER;
const smokeScript = process.env.ZYMI_PILOT_SMOKE_SCRIPT;
const chromiumExecutable = process.env.ZYMI_PILOT_CHROMIUM;
const consoleComponent = process.env.ZYMI_PILOT_CONSOLE_COMPONENT;
assert.equal(Boolean(formalRunner), Boolean(smokeScript));
assert.ok(
  !consoleComponent || formalRunner,
  "the Console check needs the formal Runner fixture",
);
const runCommand = promisify(execFile);
const hubProject = "zymi-collaboration";
const hubChange = "candidate-handoff";
assert.ok(
  root && binary && external && platformToken && hub && hubOwner,
  "the disposable ZYMI and Mantis fixtures must be provided",
);
const dbUrl = new URL(db);
assert.equal(dbUrl.protocol, "postgresql:");
assert.ok(["127.0.0.1", "localhost", "[::1]"].includes(dbUrl.hostname));
assert.match(dbUrl.pathname, /^\/mantis_pilot_[a-z0-9_]+$/);
const localOrigin = "https://testing-console.example.test";
async function hubCall(path, { token = hubOwner, body, status = 200 } = {}) {
  const response = await fetch(`${hub}/api/hub/v1${path}`, {
    method: body === undefined ? "GET" : "POST",
    headers: {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  assert.equal(response.status, status, `Hub ${path}`);
  return response.json();
}

async function createHubTask(project) {
  await hubCall("/projects", { body: { id: project } });
  const [task] = await hubCall("/openspec/import", {
    body: {
      project,
      change: hubChange,
      entries: [
        {
          key: "1.1",
          title: "Handoff candidate notes",
          fingerprint: "a".repeat(64),
        },
      ],
    },
  });
  return task;
}

const hubTask = await createHubTask(hubProject);
const otherHubTask = await createHubTask("zymi-other-hub-project");
const hubAgent = async (name, scope) =>
  hubCall("/agents", { body: { project: hubProject, name, scope } });
const hubReader = await hubAgent("ZYMI integration reader", "read");
const firstAgent = await hubAgent("ZYMI first agent", "write");
const secondAgent = await hubAgent("ZYMI next agent", "write");
const org = randomUUID(),
  project = randomUUID(),
  otherProject = randomUUID();
const editor = randomUUID(),
  reader = randomUUID(),
  reviewer = randomUUID(),
  stranger = randomUUID();
const task = randomUUID(),
  foreignTask = randomUUID(),
  op = randomUUID();
const checkout = join(root, "candidate");
const page =
  '<!doctype html><title>Candidate</title><button data-testid="workspace-smoke-open">Open</button><p data-testid="workspace-smoke-status">blocked</p>';
const hash = (contents) => createHash("sha256").update(contents).digest("hex");
await mkdir(checkout);
await writeFile(join(checkout, "index.html"), page);
const git = (...args) =>
  execFileSync(
    "git",
    [
      "-C",
      checkout,
      "-c",
      "core.hooksPath=/dev/null",
      "-c",
      "commit.gpgSign=false",
      ...args,
    ],
    { encoding: "utf8" },
  ).trim();
git("init", "--quiet");
git("add", "index.html");
git(
  "-c",
  "user.name=Mantis fixture",
  "-c",
  "user.email=fixture@example.test",
  "commit",
  "--quiet",
  "-m",
  "Freeze test candidate",
);
const commit = git("rev-parse", "HEAD");
const digest = hash(page);
const serverURL = async (server) => {
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return "http://127.0.0.1:" + server.address().port;
};
const consoleServer = createServer((req, res) => {
  const user = {
    "zymi_console_tenant=editor": "1",
    "zymi_console_tenant=reader": "2",
    "zymi_console_tenant=stranger": "3",
    "zymi_console_tenant=reviewer": "4",
  }[req.headers.cookie];
  if (!user || req.url !== "/api/v1/console/tenant/session") {
    res.writeHead(401).end();
    return;
  }
  res.writeHead(200, { "content-type": "application/json" }).end(
    JSON.stringify({
      session: {
        kind: "tenant",
        account: { user_id: user, display_name: "Pilot test" },
        tenant: { tenant_id: "pilot", app_id: "1" },
        csrf_token: "pilot-csrf",
        expires_at: Date.now() + 60000,
      },
    }),
  );
});
const consoleURL = await serverURL(consoleServer);
let dropped = false,
  writes = 0,
  sentInput;
const gateway = createServer(async (req, res) => {
  try {
    assert.equal(req.headers.authorization, "Bearer " + platformToken);
    const parts = [];
    for await (const data of req) parts.push(data);
    const requestBody = Buffer.concat(parts);
    if (req.method === "POST" && req.url === "/api/runs/dispatch") {
      writes++;
      sentInput = JSON.parse(requestBody);
    }
    const answer = await fetch(external + req.url, {
      method: req.method,
      headers: {
        Authorization: req.headers.authorization,
        "Content-Type": "application/json",
      },
      ...(req.method === "POST" ? { body: requestBody } : {}),
    });
    const data = Buffer.from(await answer.arrayBuffer());
    if (
      req.method === "POST" &&
      req.url === "/api/runs/dispatch" &&
      answer.status === 201 &&
      !dropped
    ) {
      dropped = true;
      await delay(9000);
      if (!res.destroyed) res.destroy();
      return;
    }
    res
      .writeHead(answer.status, {
        "content-type":
          answer.headers.get("content-type") || "application/octet-stream",
      })
      .end(data);
  } catch (_) {
    res.writeHead(502).end();
  }
});
const gatewayURL = await serverURL(gateway);
const config = root + "/bindings-" + project + ".json";
await writeFile(
  config,
  JSON.stringify([
    {
      org_id: org,
      project_id: project,
      origin: gatewayURL,
      platform_project: process.env.ZYMI_PILOT_PLATFORM_PROJECT,
      workflow: process.env.ZYMI_PILOT_WORKFLOW,
      runner: process.env.ZYMI_PILOT_RUNNER,
      revision: 1,
      credential_env: "TEST_ZYMI_MANTIS_CREDENTIAL",
      hub: {
        origin: hub,
        project: hubProject,
        credential_env: "TEST_ZYMI_HUB_CREDENTIAL",
      },
    },
  ]),
  { mode: 0o600 },
);
const listener = createServer();
const address = new URL(await serverURL(listener));
await new Promise((resolve) => listener.close(resolve));
let child;
let serviceLog = "";
const start = async () => {
  child = spawn(binary, [], {
    env: {
      PATH: process.env.PATH,
      WORKSPACE_DATABASE_URL: db,
      WORKSPACE_CONSOLE_ORIGIN: consoleURL,
      WORKSPACE_BROWSER_ORIGIN: localOrigin,
      WORKSPACE_IDENTITY_ISSUER: "mantis-pilot-fixture",
      WORKSPACE_BIND: address.host,
      WORKSPACE_MANTIS_CONFIG: config,
      TEST_ZYMI_MANTIS_CREDENTIAL: platformToken,
      TEST_ZYMI_HUB_CREDENTIAL: hubReader.token,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stderr.on("data", (c) => (serviceLog += c));
  for (let i = 0; i < 60; i++) {
    if (child.exitCode !== null)
      throw new Error("ZYMI service exited: " + serviceLog);
    try {
      await fetch(address);
      return;
    } catch (_) {
      await delay(50);
    }
  }
  throw new Error("ZYMI service did not start");
};
const stop = async () => {
  if (!child || child.exitCode !== null) return;
  await new Promise((resolve) => {
    child.once("exit", resolve);
    child.kill("SIGTERM");
  });
};
const sql = (command) =>
  execFileSync("psql", [db, "-v", "ON_ERROR_STOP=1", "-Atc", command], {
    encoding: "utf8",
  }).trim();
const route =
  "/api/v1/workspace/organizations/" +
  org +
  "/projects/" +
  project +
  "/runs/" +
  task +
  "/mantis";
const hubRoute = route + "/hub-task";
const approvalRoute = route + "/acceptance";
const api = async (
  url,
  kind = "editor",
  body,
  method = body === undefined ? "GET" : "POST",
) => {
  const res = await fetch(address.origin + url, {
    method,
    headers: {
      cookie: "zymi_console_tenant=" + kind,
      origin: localOrigin,
      "x-zymi-csrf": "pilot-csrf",
      "content-type": "application/json",
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return res;
};
try {
  await start();
  assert.equal(
    sql("SELECT count(*) FROM workspace.organizations"),
    "0",
    "start with an empty disposable database",
  );
  sql(`
    INSERT INTO workspace.accounts VALUES
      ('${editor}','mantis-pilot-fixture','pilot','1','1','Editor'),
      ('${reader}','mantis-pilot-fixture','pilot','1','2','Reader'),
      ('${stranger}','mantis-pilot-fixture','pilot','1','3','Stranger'),
      ('${reviewer}','mantis-pilot-fixture','pilot','1','4','Reviewer');
    INSERT INTO workspace.organizations(id,name) VALUES ('${org}','Pilot');
    INSERT INTO workspace.org_members VALUES ('${org}','${editor}','owner'), ('${org}','${reader}','member'), ('${org}','${stranger}','member'), ('${org}','${reviewer}','member');
    INSERT INTO workspace.projects VALUES ('${project}','${org}','Private pilot','organization'), ('${otherProject}','${org}','Other project','private');
    INSERT INTO workspace.project_members VALUES ('${org}','${project}','${editor}','qa'), ('${org}','${project}','${reader}','viewer'), ('${org}','${project}','${reviewer}','lead');
    INSERT INTO workspace.web_profiles VALUES ('${org}','${project}','pilot-repo','${commit}','${digest}');
    INSERT INTO workspace.runs(id,org_id,project_id,requested_by,idempotency_key,repository,commit_sha,artifact_sha256,case_version)
      VALUES ('${task}','${org}','${project}','${editor}','${randomUUID()}','pilot-repo','${commit}','${digest}','workspace-web-smoke-v1'),
             ('${foreignTask}','${org}','${otherProject}','${editor}','${randomUUID()}','pilot-repo','${commit}','${digest}','workspace-web-smoke-v1');
  `);
  const unstarted = await api(route, "reader");
  assert.equal(unstarted.status, 200);
  assert.equal((await unstarted.json()).workflow_status, "not_started");
  assert.equal(
    (await api(hubRoute, "reader", { hub_task_id: hubTask.id })).status,
    403,
  );
  assert.equal(
    (await api(hubRoute, "editor", { hub_task_id: otherHubTask.id })).status,
    404,
  );
  const attachment = await api(hubRoute, "editor", { hub_task_id: hubTask.id });
  assert.equal(attachment.status, 201);
  const initial = await attachment.json();
  assert.equal(initial.task_id, task);
  assert.equal(initial.hub_task_id, hubTask.id);
  assert.equal(initial.hub_project, hubProject);
  assert.equal(initial.hub_status, "todo");
  assert.equal(
    (await api(hubRoute, "editor", { hub_task_id: hubTask.id })).status,
    200,
  );
  sql(
    `UPDATE workspace.web_profiles SET commit_sha='${"c".repeat(40)}' WHERE project_id='${project}'`,
  );
  assert.equal((await api(route, "editor", { operation_id: op })).status, 409);
  assert.equal(writes, 0);
  sql(
    `UPDATE workspace.web_profiles SET commit_sha='${commit}' WHERE project_id='${project}'`,
  );
  const startedAt = Date.now();
  const attempt = await api(route, "editor", { operation_id: op });
  assert.ok(
    Date.now() - startedAt >= 7900,
    "the committed response must be withheld until the HTTP client times out",
  );
  assert.equal(
    attempt.status,
    202,
    "authorized request must persist and report pending after loss of the committed Mantis reply",
  );
  assert.equal((await attempt.json()).workflow_status, "pending");
  assert.ok(dropped);
  assert.ok(sentInput);
  const input = JSON.parse(sentInput.input);
  assert.equal(input.task_id, task);
  assert.equal(input.commit_sha, commit);
  assert.equal(input.artifact_sha256, digest);
  let count = sql(
    `SELECT count(*) FROM workspace.mantis_dispatches WHERE test_run_id='${task}' AND external_run_id IS NULL`,
  );
  assert.equal(count, "1");
  sql(
    `UPDATE workspace.web_profiles SET commit_sha='${"c".repeat(40)}' WHERE project_id='${project}'`,
  );
  await stop();
  await start();
  const linked = await api(hubRoute, "reader");
  assert.equal(linked.status, 200);
  assert.equal((await linked.json()).hub_task_id, hubTask.id);
  assert.equal(
    sql(
      `SELECT hub_task_id FROM workspace.mantis_hub_tasks WHERE test_run_id='${task}'`,
    ),
    hubTask.id,
  );
  const claim = (token) =>
    hubCall("/tasks/next", {
      token,
      body: { project: hubProject, change: hubChange },
    });
  const first = await claim(firstAgent.token);
  assert.equal(first.id, hubTask.id);
  const firstLease = {
    project: hubProject,
    task_id: first.id,
    claim_token: first.claim_token,
  };
  await hubCall("/tasks/handoff", {
    token: firstAgent.token,
    body: {
      ...firstLease,
      to_status: "todo",
      request_id: "zy-first-handoff",
      note: "Continue the frozen candidate",
      snapshot: { next_step: "Continue the approved candidate" },
    },
  });
  const second = await claim(secondAgent.token);
  assert.equal(second.id, first.id);
  assert.equal(second.attempt, first.attempt + 1);
  assert.equal(second.snapshot.next_step, "Continue the approved candidate");
  const active = await (await api(hubRoute, "reader")).json();
  assert.equal(active.hub_status, "doing");
  assert.equal(active.hub_attempt, second.attempt);
  const stale = await hubCall("/tasks/snapshot", {
    token: firstAgent.token,
    status: 409,
    body: { ...firstLease, snapshot: { next_step: "stale result" } },
  });
  assert.equal(stale.code, "LEASE_LOST");
  await hubCall("/tasks/handoff", {
    token: secondAgent.token,
    body: {
      project: hubProject,
      task_id: second.id,
      claim_token: second.claim_token,
      to_status: "review",
      request_id: "zy-second-review",
      note: "Ready for review",
    },
  });
  const review = await (await api(hubRoute, "reader")).json();
  assert.equal(review.hub_status, "review");
  assert.equal(review.hub_attempt, second.attempt);
  const afterReview = await hubCall(
    `/projects/${hubProject}/tasks/${hubTask.id}`,
    { token: hubReader.token },
  );
  assert.equal(
    afterReview.snapshot.next_step,
    "Continue the approved candidate",
  );
  let result;
  for (let i = 0; i < 40; i++) {
    const reply = await api(route, "reader");
    assert.equal(reply.status, 200);
    result = await reply.json();
    if (result.workflow_status === "succeeded") break;
    await delay(150);
  }
  assert.equal(result.workflow_status, "succeeded");
  assert.equal(result.test_status, "queued");
  assert.equal(result.task_id, task);
  assert.ok(result.external_run_id);
  assert.equal(
    sql(
      `SELECT external_run_id FROM workspace.mantis_dispatches WHERE test_run_id='${task}'`,
    ),
    result.external_run_id,
  );
  assert.equal((await api(route, "editor", { operation_id: op })).status, 200);
  assert.equal(writes, 1);
  const versions = sql(
    "SELECT string_agg(value::text, chr(44) ORDER BY value) FROM workspace.migrations",
  ).split(",");
  assert.ok(
    ["1", "2", "4", "5", "6"].every((version) => versions.includes(version)),
  );
  assert.equal(
    (await api(route, "editor", { operation_id: randomUUID() })).status,
    409,
  );
  assert.equal((await api(route, "reader", { operation_id: op })).status, 403);
  assert.equal((await api(route, "stranger")).status, 403);
  assert.equal(
    (await api(route.replace(task, foreignTask), "editor")).status,
    404,
  );
  const artifact = result.artifacts.find((item) => item.name === "result");
  assert.ok(artifact, "the reconciled run must include the Runner artifact");
  const download = route + "/artifacts/" + encodeURIComponent(artifact.id);
  const evidence = await api(download, "reader");
  assert.equal(evidence.status, 200);
  assert.match(await evidence.text(), /mantis-actual-terminal-runner-output/);
  let formalEvidence;
  if (formalRunner) {
    const runnerCredentialFile = join(root, "zymi-formal-runner.token");
    await runCommand(
      binary,
      [
        "register-runner",
        org,
        project,
        "Chromium acceptance fixture",
        runnerCredentialFile,
      ],
      {
        env: { PATH: process.env.PATH, WORKSPACE_DATABASE_URL: db },
      },
    );
    await runCommand(formalRunner, ["--once"], {
      timeout: 30_000,
      env: {
        PATH: process.env.PATH,
        HOME: process.env.HOME,
        WORKSPACE_RUNNER_ORIGIN: address.origin,
        WORKSPACE_RUNNER_TOKEN_FILE: runnerCredentialFile,
        WORKSPACE_RUNNER_REPOSITORY: "pilot-repo",
        WORKSPACE_RUNNER_CHECKOUT: checkout,
        WORKSPACE_PLAYWRIGHT_SCRIPT: smokeScript,
        ...(chromiumExecutable
          ? { WORKSPACE_CHROMIUM_EXECUTABLE: chromiumExecutable }
          : {}),
      },
    });
    const updated = await (await api(route, "reader")).json();
    assert.equal(updated.workflow_status, "succeeded");
    assert.equal(updated.test_status, "failed");
    assert.equal(updated.acceptance_status, "pending");
    const formalRoute = route.slice(0, -"/mantis".length);
    const response = await api(formalRoute + "/evidence/report.json", "reader");
    assert.equal(response.status, 200);
    const reportBytes = Buffer.from(await response.arrayBuffer());
    const report = JSON.parse(reportBytes);
    assert.equal(report.commit_sha, commit);
    assert.equal(report.artifact_sha256, digest);
    assert.equal(report.target, "chromium");
    assert.equal(report.outcome, "failed");
    assert.match(report.message, /expected to be ready/);
    const detail = await (await api(formalRoute, "reader")).json();
    for (const name of ["report.json", "screenshot.png", "trace.zip"]) {
      const metadata = detail.evidence.find((item) => item.name === name);
      assert.ok(metadata, `missing ${name} in the evidence manifest`);
      const downloadEvidence = await api(
        `${formalRoute}/evidence/${name}`,
        "reader",
      );
      assert.equal(downloadEvidence.status, 200);
      const bytes = Buffer.from(await downloadEvidence.arrayBuffer());
      assert.equal(hash(bytes), metadata.sha256);
      assert.equal(bytes.length, metadata.size);
    }
    assert.equal(
      detail.evidence.find((item) => item.name === "report.json").sha256,
      hash(reportBytes),
    );
    assert.equal(
      (
        await api(approvalRoute, "editor", {
          verdict: "rejected",
          note: "Formal assertion failed",
        })
      ).status,
      403,
    );
    assert.equal(
      (
        await api(approvalRoute, "reviewer", {
          verdict: "approved",
          note: "Unexpected approval",
        })
      ).status,
      409,
    );
    const skippedSignoff = await (await api(approvalRoute, "reader")).json();
    assert.equal(skippedSignoff.status, "pending");
    if (consoleComponent) {
      const { verifyZYMIConsole } = await import("./zymi-console.mjs");
      await verifyZYMIConsole({
        root,
        component: consoleComponent,
        consoleScript: smokeScript,
        browserExecutable: chromiumExecutable,
        upstream: address.origin,
        origin: localOrigin,
        org,
        project,
        runId: task,
      });
    } else {
      const decision = await api(approvalRoute, "reviewer", {
        verdict: "rejected",
        note: "Formal assertion failed",
      });
      assert.equal(decision.status, 201);
      assert.equal((await decision.json()).status, "rejected");
    }
    assert.equal(
      (
        await api(approvalRoute, "reviewer", {
          verdict: "rejected",
          note: "Formal assertion failed",
        })
      ).status,
      200,
    );
    assert.equal(
      (
        await api(approvalRoute, "reviewer", {
          verdict: "rejected",
          note: "Overwriting the decision",
        })
      ).status,
      409,
    );
    assert.equal(
      sql(
        `SELECT count(*) FROM workspace.mantis_acceptance_decisions WHERE test_run_id='${task}'`,
      ),
      "1",
    );
    const reviewed = await (await api(route, "reader")).json();
    assert.equal(reviewed.external_run_id, result.external_run_id);
    assert.equal(reviewed.workflow_status, "succeeded");
    assert.equal(reviewed.test_status, "failed");
    assert.equal(reviewed.acceptance_status, "rejected");
    formalEvidence = {
      commit,
      candidate_digest: digest,
      browser: report.browser,
      report_sha256: hash(reportBytes),
      artifacts: detail.evidence,
      test_status: reviewed.test_status,
      acceptance_status: reviewed.acceptance_status,
    };
  }
  sql(
    `DELETE FROM workspace.project_members WHERE project_id='${project}' AND account_id='${reader}'`,
  );
  assert.equal((await api(download, "reader")).status, 403);
  assert.equal((await api(hubRoute, "reader")).status, 403);
  assert.equal((await api(approvalRoute, "reader")).status, 403);
  console.log(
    JSON.stringify({
      task,
      external_run: result.external_run_id,
      workflow_status: result.workflow_status,
      test_status: formalEvidence?.test_status ?? result.test_status,
      acceptance_status: formalEvidence?.acceptance_status ?? result.acceptance_status,
      created_at_platform: writes,
      hub_task_id: hubTask.id,
      hub_status: review.hub_status,
      hub_attempt: review.hub_attempt,
      stale_lease: stale.code,
      formal_evidence: formalEvidence,
      console_verified: Boolean(consoleComponent),
    }),
  );
} catch (error) {
  if (serviceLog) console.error(serviceLog);
  throw error;
} finally {
  await stop();
  await Promise.all([
    new Promise((r) => consoleServer.close(r)),
    new Promise((r) => gateway.close(r)),
  ]);
}
