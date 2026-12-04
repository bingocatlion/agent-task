// SPDX-License-Identifier: GPL-3.0-only
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { createHash, randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const [binary] = process.argv.slice(2);
assert.ok(binary, "Usage: node e2e/mantis/hub-lease-timing.mjs HUB_BINARY");
const bin = resolve(binary);
const dir = mkdtempSync(join(tmpdir(), "mantis-lease-timing-"));
const owner = randomBytes(32).toString("hex");
const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !name.startsWith("MANTIS_")));
env.MANTIS_OWNER_TOKEN = owner;
const binaryDigest = createHash("sha256").update(readFileSync(bin)).digest("hex");
const db = join(dir, "mantis.sqlite");
const file = join(dir, "tasks.md");
const children = new Set();
const log = (message, fields = {}) => console.log(JSON.stringify({ at: new Date().toISOString(), message, ...fields }));
const checkInterval = 100;
const scaledMinuteMS = 500;

async function waitChild(proc) {
  if (proc.exitCode === null && proc.signalCode === null) await once(proc, "exit");
}
function startProxy(url, token) {
  const proxyEnv = { ...env, MANTIS_TOKEN: token };
  delete proxyEnv.MANTIS_OWNER_TOKEN;
  const proc = spawn(bin, ["stdio", "-url", url, "-heartbeat", "5s"], {
    env: proxyEnv,
    stdio: ["pipe", "pipe", "inherit"],
  });
  children.add(proc);
  const pending = new Map();
  let id = 0;
  const output = createInterface({ input: proc.stdout });
  output.on("line", (line) => {
    try {
      const msg = JSON.parse(line);
      const done = pending.get(msg.id);
      if (done) {
        pending.delete(msg.id);
        done(msg);
      }
    } catch {
      log("Proxy emitted an invalid JSON-RPC line");
    }
  });
  function send(content) {
    proc.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...content })}\n`);
  }
  async function call(method, params) {
    assert.equal(proc.exitCode, null);
    const current = ++id;
    const response = new Promise((resolve) => pending.set(current, resolve));
    send({ id: current, method, params });
    const msg = await Promise.race([response, delay(15000, null, { ref: false })]);
    assert.ok(msg?.result, `MCP request failed: ${method}`);
    return msg.result;
  }
  return {
    proc,
    call,
    async init() {
      await call("initialize", {
        protocolVersion: "2025-11-25",
        capabilities: {},
        clientInfo: { name: "mantis-default-acceptance", version: "1" },
      });
      send({ method: "notifications/initialized" });
    },
    async tool(name, args) {
      const result = await call("tools/call", { name, arguments: args });
      assert.ok(!result.isError, `MCP tool failed: ${name}`);
      return result.structuredContent.data;
    },
  };
}
async function verify() {
  writeFileSync(file, "## 1. Acceptance\n- [ ] 1.1 Validate the task lease\n");
  const hub = spawn(
    bin,
    [
      "serve",
      "-db",
      db,
      "-listen",
      "127.0.0.1:0",
      "-parent-stdin",
      "-print-address",
      "-lease",
      "15s",
      "-reap-interval",
      "250ms",
    ],
    { env, stdio: ["pipe", "pipe", "inherit"] },
  );
  children.add(hub);
  const [data] = await Promise.race([once(hub.stdout, "data"), delay(10000, [], { ref: false })]);
  assert.ok(data, "Hub did not start");
  const address = String(data).trim();
  assert.match(address, /^127\.0\.0\.1:\d+$/u);
  const url = `http://${address}`;
  log("Hub ready at 1:120 time scale", { binarySHA256: binaryDigest, leaseMs: 15000, scanMs: 250, heartbeatMs: 5000 });
  const cli = (args) =>
    JSON.parse(execFileSync(bin, [...args, "-url", url], { env, encoding: "utf8", timeout: 10000 }));
  async function req(token, path, payload) {
    const response = await fetch(`${url}/api/hub/v1${path}`, {
      method: payload === undefined ? "GET" : "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      signal: AbortSignal.timeout(5000),
      ...(payload === undefined ? {} : { body: JSON.stringify(payload) }),
    });
    if (!response.ok) throw new Error(`REST ${path} failed: ${response.status}`);
    return response.json();
  }
  function fixture(project, channel) {
    cli(["project", "-project", project]);
    cli(["import", "-project", project, "-change", "actual-time", "-file", file]);
    const initial = cli(["agent", "-project", project, "-name", project]);
    return channel
      ? cli(["credential-issue", "-id", initial.agent_id, "-label", project, "-channel", channel]).token
      : initial.token;
  }
  const direct = "lease-default";
  const bridged = "stdio-default";
  const directToken = fixture(direct);
  const bridgedToken = fixture(bridged, "mcp");
  const proxy = startProxy(url, bridgedToken);
  await proxy.init();
  const [directTask, proxyTask] = await Promise.all([
    req(directToken, "/tasks/next", { project: direct }),
    proxy.tool("next_task", { project: bridged }),
  ]);
  const readTask = (project, task) => req(owner, `/projects/${project}/tasks/${task.id}`);
  const readEvents = (project) => req(owner, `/projects/${project}/events`);
  const timings = async (project, task) => {
    const { items } = await readEvents(project);
    const claim = items.find((e) => e.kind === "task_claimed" && e.task_id === task.id);
    assert.ok(claim);
    const claimedAt = Date.parse(claim.at);
    const leaseUntil = Date.parse(task.lease_until);
    assert.equal(leaseUntil - claimedAt, 30 * scaledMinuteMS);
    log("Task claimed with 15-second scaled lease", {
      project,
      task: task.id,
      claimedAt: claim.at,
      until: task.lease_until,
    });
    return { claimedAt, leaseUntil };
  };
  const results = await Promise.allSettled([
    (async () => {
      const { claimedAt } = await timings(direct, directTask);
      while (true) {
        const current = await readTask(direct, directTask);
        if (current.status === "todo") {
          const { items } = await readEvents(direct);
          const event = items.find((e) => e.kind === "lease_expired" && e.task_id === current.id);
          assert.ok(event);
          const elapsed = Date.parse(event.at) - claimedAt;
          assert.ok(elapsed >= 30 * scaledMinuteMS && elapsed <= 31 * scaledMinuteMS);
          assert.ok(current.notes.some((note) => note.author === "system" && note.kind === "lease_expired"));
          log("PASS scaled lease expiry", {
            elapsedMs: elapsed,
            reclaimedAt: event.at,
            status: current.status,
            systemNote: true,
          });
          return;
        }
        assert.equal(current.status, "doing");
        assert.ok(Date.now() - claimedAt <= 31 * scaledMinuteMS + checkInterval, "31-minute deadline passed");
        await delay(checkInterval);
      }
    })(),
    (async () => {
      const { claimedAt, leaseUntil } = await timings(bridged, proxyTask);
      const start = performance.now();
      let until = leaseUntil;
      let activeAt = start;
      let renewals = 0;
      while (true) {
        const current = await readTask(bridged, proxyTask);
        assert.equal(current.status, "doing");
        assert.equal(current.claimed_by, proxyTask.claimed_by);
        assert.equal(current.attempt, proxyTask.attempt);
        assert.equal(current.lease_generation, proxyTask.lease_generation);
        const next = Date.parse(current.lease_until);
        assert.ok(next >= until);
        if (next > until) {
          renewals++;
          log("Observed automatic stdio renewal", {
            renewals,
            until: current.lease_until,
            elapsedMs: Date.now() - claimedAt,
          });
          until = next;
        }
        const now = performance.now();
        if (now - start >= 120 * scaledMinuteMS) break;
        if (now - activeAt >= 5 * scaledMinuteMS) {
          const tasks = await proxy.tool("list_tasks", { project: bridged });
          assert.ok(tasks.some((task) => task.id === current.id && task.status === "doing"));
          activeAt = now;
        }
        await delay(checkInterval);
      }
      assert.ok(renewals >= 12, "Expected at least 12 renewals");
      const elapsed = performance.now() - start;
      const { items } = await readEvents(bridged);
      assert.ok(!items.some((e) => e.task_id === proxyTask.id && e.kind === "lease_expired"));
      log("PASS continuous scaled stdio renewal", {
        elapsedMs: Math.round(elapsed),
        renewals,
        claimedAt: new Date(claimedAt).toISOString(),
        status: "doing",
      });
    })(),
  ]);
  for (const result of results) {
    if (result.status === "rejected") {
      log("FAIL", { error: String(result.reason) });
      process.exitCode = 1;
    }
  }
  if (!process.exitCode) log("PASS scaled duration acceptance");
}
try {
  await verify();
} finally {
  try {
    for (const child of children) child.stdin.end();
    await Promise.all(
      [...children].map(async (child) => {
        const exited = await Promise.race([waitChild(child).then(() => true), delay(2500, false, { ref: false })]);
        if (!exited) {
          child.kill();
          await waitChild(child);
        }
      }),
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
