// SPDX-License-Identifier: GPL-3.0-only
// Import this fixture in the acceptance-only desktop build.
import { Channel, invoke } from "@tauri-apps/api/core";
import { MantisSdkError } from "@mantis/sdk";
import { executionStreamOperation, executionTransferSignal, setExecutionSession } from "./execution/desktop";
import type { DesktopConnection } from "./execution/desktop";
import { parseRoute, workbenchHref } from "./execution/navigation";
import { executionBlob, executionEvents } from "./execution/sdk";

const project = "wk-credential-proof";
type Config = {
  type: "config"; first: string; second: string; local: string; run: string;
  firstToken: string; secondToken: string; localPassword: string; artifact: string; viewerToken: string;
};
type Rotation = { type: "rotation"; token: string };
type Task = { id: string; notes?: { body: string }[] };
type Frame = { kind: "head"; status: number } | { kind: "chunk"; value: string } | { kind: "end" };

async function hub<T>(path: string, payload?: object): Promise<T> {
  const reply = await invoke<{ status: number; body: string }>("local_request", {
    method: payload ? "POST" : "GET", path: "/api/hub/v1" + path,
    body: payload ? JSON.stringify(payload) : null,
  });
  if (reply.status !== 200) throw new Error(`Test Hub ${path} returned ${reply.status}`);
  return JSON.parse(reply.body);
}

async function wait<T>(probe: () => T | undefined | Promise<T | undefined>, label: string): Promise<T> {
  for (const until = Date.now() + 42_000; Date.now() < until;) {
    const value = await probe();
    if (value) return value;
    await new Promise(resolve => setTimeout(resolve, 120));
  }
  throw new Error(`Timed out waiting for ${label}`);
}

async function control(text: string) {
  return wait(() => Array.from(document.querySelectorAll<HTMLButtonElement>("button"))
    .find(button => !button.disabled && button.textContent?.trim() === text && button.getClientRects().length), text);
}

async function fill(label: string, input: string) {
  const field = await wait(() => Array.from(document.querySelectorAll<HTMLLabelElement>("label"))
    .find(node => node.textContent?.trim().startsWith(label))?.control as HTMLInputElement | undefined, label);
  const setValue = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set;
  if (!setValue) throw new Error("Test input setter missing");
  field.focus();
  setValue.call(field, input);
  field.dispatchEvent(new Event("input", { bubbles: true }));
  field.blur();
}

const connection = () => invoke<DesktopConnection>("execution_connection");
const connect = (address: string, token: string) => invoke<DesktopConnection>("connect_execution", { address, token });
const loginLocal = (password: string) => invoke<DesktopConnection>("connect_local_execution", {
  login: "native-test-user", password, register: false,
});

async function transferConnection(address: string, token: string) {
  const current = await connect(address, token);
  const session = requireSession(current, address);
  setExecutionSession(session, current.address);
  return session;
}

function transferFault(promise: Promise<unknown>) {
  return promise.then(() => undefined, error => error instanceof MantisSdkError ? error : undefined);
}

function streamFault(stream: ReturnType<typeof executionEvents>) {
  return transferFault((async () => {
    for await (const _ of stream) {
      // Finish reading any frames already buffered before the identity changes.
    }
  })());
}

function nativeRead(session: number, path: string) {
  const frames = new Channel<Frame>();
  return new Promise<{ status: number; text: string }>((resolve, reject) => {
    let status = 0;
    let text = "";
    frames.onmessage = frame => {
      if (frame.kind === "head") status = frame.status;
      if (frame.kind === "chunk") text += atob(frame.value);
      if (frame.kind === "end") resolve({ status, text });
    };
    void invoke("execution_request", {
      frames, request: { session, path, method: "GET", body: null, accept: null, prefer: null },
    }).catch(reject);
  });
}

function requireSession(current: DesktopConnection, address: string) {
  if (current.address !== address + "/" || !current.session) throw new Error("Native session is not bound to the expected site");
  return current.session;
}

async function expectIdentity(session: number, login: string, projectName: string) {
  const who = await nativeRead(session, "/api/auth/current");
  if (who.status !== 200 || JSON.parse(who.text).user.loginName !== login) throw new Error("Execution identity mismatch");
  const list = await nativeRead(session, "/api/projects");
  const match = list.status === 200 && JSON.parse(list.text).find((item: { id: string }) => item.id === project);
  if (!match || match.name !== projectName) throw new Error("Same-ID project was read from the wrong execution site");
}

async function expectStaleSession(session: number) {
  try {
    await nativeRead(session, "/api/projects");
  } catch (error) {
    if (String(error).includes("执行连接已过期")) return;
    throw new Error("Unexpected rejection of an old native session");
  }
  throw new Error("An old native session could read the execution API");
}

async function note(task: string, result: string) {
  await hub("/tasks/notes", { project, task_id: task, kind: "decision", body: "credential-test-result:" + result });
}

function input<T extends Config | Rotation>(task: Task, type: T["type"]): T | undefined {
  for (const entry of task.notes ?? []) {
    if (entry.body.startsWith("{")) {
      const parsed = JSON.parse(entry.body);
      if (parsed.type === type) return parsed;
    }
  }
}

function taskDetail(task: string) {
  return hub<Task>(`/projects/${project}/tasks/${task}`);
}

async function rotate(task: Task, config: Config) {
  const local = requireSession(await loginLocal(config.localPassword), config.local);
  await expectIdentity(local, "native-test-user", "Project on this Mac");
  await invoke("disconnect_execution");
  if ((await connection()).session) throw new Error("Local sign-out retained its native session");
  await expectStaleSession(local);

  const range = { operation: "getRunArtifact" as const, runId: config.run, artifactId: config.artifact, range: { start: 0, end: 5 } };
  const siteA = await transferConnection(config.first, config.firstToken);
  await expectIdentity(siteA, "site-a-user", "Project on site A");
  const events = executionEvents(config.run, { signal: AbortSignal.timeout(30000) });
  const first = await events.next();
  if (first.done || !first.value.logDelta.length || !first.value.telemetryDelta.length) throw new Error("Missing first native SSE frame");
  const next = events.next();
  await note(task.id, "awaiting-reconnect");
  const resumed = await next;
  if (resumed.done || Number(resumed.value.id) <= Number(first.value.id)) throw new Error("Native stream delivered a replayed revision");
  for (const [previous, current] of [[first.value.logDelta, resumed.value.logDelta],
    [first.value.telemetryDelta, resumed.value.telemetryDelta]]) {
    const seen = new Set(previous.map(row => row.sequence));
    if (current.some(row => seen.has(row.sequence))) throw new Error("Native stream delivered replayed history");
  }
  const revoked = streamFault(events);
  await note(task.id, "before-rotation");
  const replacement = await wait(async () => input<Rotation>(await taskDetail(task.id), "rotation"), "PAT rotation on site A");
  const tokenStreamFault = await revoked;
  const tokenRangeFault = await transferFault(executionBlob(range));
  if (tokenStreamFault?.status !== 401 || tokenRangeFault?.status !== 401) {
    throw new Error(`Revoked token results: stream ${tokenStreamFault?.status ?? tokenStreamFault?.kind}, artifact ${tokenRangeFault?.status ?? tokenRangeFault?.kind}`);
  }
  if ((await nativeRead(siteA, "/api/auth/current")).status !== 401) throw new Error("The revoked token was still accepted");
  const newA = await transferConnection(config.first, replacement.token);
  await expectStaleSession(siteA);
  await expectIdentity(newA, "site-a-user", "Project on site A");

  await transferConnection(config.first, config.viewerToken);
  if (await (await executionBlob(range)).text() !== "MANTIS") throw new Error("Viewer could not read the authorized binary range");
  const viewer = executionEvents(config.run, { signal: AbortSignal.timeout(30000) });
  if ((await viewer.next()).done) throw new Error("Viewer stream did not open");
  const removed = streamFault(viewer);
  await note(task.id, "viewer-stream-open");
  const memberStreamFault = await removed;
  const memberRangeFault = await transferFault(executionBlob(range));
  if (memberStreamFault?.status !== 403 || memberRangeFault?.status !== 403) {
    throw new Error(`Removed member results: stream ${memberStreamFault?.status ?? memberStreamFault?.kind}, artifact ${memberRangeFault?.status ?? memberRangeFault?.kind}`);
  }
  await transferConnection(config.first, replacement.token);
  await note(task.id, "rotated");
}

async function switchSite(task: Task, config: Config) {
  document.documentElement.dataset.credentialAcceptance = "restore-session-a";
  const saved = await connection();
  const siteA = requireSession(saved, config.first);
  setExecutionSession(siteA, saved.address);
  await expectIdentity(siteA, "site-a-user", "Project on site A");
  document.documentElement.dataset.credentialAcceptance = "open-site-a-run";
  const fromA = workbenchHref(project, project, "runs", config.run, "", config.first);
  location.hash = fromA;
  await wait(() => document.body.textContent?.includes("Check original site") || undefined, "original run under site A");
  const stream = executionEvents(config.run, { signal: AbortSignal.timeout(39000) });
  if ((await stream.next()).done) throw new Error("Site A stream did not open");
  const oldStream = streamFault(stream);
  const asset = await executionStreamOperation({ operation: "getRunArtifact", runId: config.run, artifactId: config.artifact },
    executionTransferSignal(AbortSignal.timeout(39000)));
  const reader = asset.body?.getReader();
  if (asset.status !== 200 || !reader || new TextDecoder().decode((await reader.read()).value) !== "MA") {
    throw new Error("Site A binary transfer did not deliver its first bytes");
  }
  const oldDownload = reader.read().then(() => false, error =>
    (error instanceof DOMException && error.name === "AbortError") ||
    error === "执行流已关闭" || error === "执行连接已过期");
  document.documentElement.dataset.credentialAcceptance = "select-site-b";
  (await control("更换执行连接")).click();
  await fill("执行平台地址", config.second);
  await fill("执行平台个人访问 Token", config.secondToken);
  (await control("连接")).click();
  const siteB = await wait(async () => {
    const current = await connection();
    return current.address === config.second + "/" ? current.session : undefined;
  }, "site B connection");
  if ((await oldStream)?.kind !== "cancelled") throw new Error("Old stream did not cancel after the connection changed");
  if (!await oldDownload) throw new Error("Old download did not cancel after the connection changed");
  document.documentElement.dataset.credentialAcceptance = "check-stale-route";
  await expectStaleSession(siteA);
  await expectIdentity(siteB, "site-b-user", "Project on site B");
  await wait(() => document.body.textContent?.includes("此链接不属于当前 Hub 项目或执行连接") || undefined, "stale site A link blocked");
  if (parseRoute(location.hash).site !== config.first) throw new Error("The old run route was silently pointed at site B");
  if (document.body.textContent?.includes("Check original site")) throw new Error("Site A content remained loaded under site B");
  (await control("打开当前连接的运行")).click();
  await wait(() => parseRoute(location.hash).site === config.second || undefined, "current-site run list");
  if (parseRoute(location.hash).id) throw new Error("Site A run ID was forwarded to site B");
  (await control("退出执行账号")).click();
  await wait(async () => !(await connection()).session || undefined, "site B sign-out");
  await expectStaleSession(siteB);
  await note(task.id, "switched-and-signed-out");
}

async function verify() {
  document.documentElement.dataset.credentialAcceptance = "load-fixture";
  let taskId = "";
  try {
    const task = await wait(async () => {
      try {
        const projects = await hub<{ id: string }[]>("/projects");
        document.documentElement.dataset.credentialAcceptance = "wait-project";
        if (!projects?.some(item => item.id === project)) return undefined;
        const entries = await hub<Task[]>(`/projects/${project}/tasks`);
        document.documentElement.dataset.credentialAcceptance = "wait-task";
        if (!entries?.[0]) return undefined;
        const current = await taskDetail(entries[0].id);
        document.documentElement.dataset.credentialAcceptance = "wait-config";
        return input<Config>(current, "config") ? current : undefined;
      } catch {
        document.documentElement.dataset.credentialAcceptance = "wait-hub-api";
        return undefined;
      }
    }, "disposable fixture");
    taskId = task.id;
    document.documentElement.dataset.credentialAcceptance = "loaded-fixture";
    const config = input<Config>(task, "config")!;
    const phases = new Set(task.notes?.map(entry => entry.body));
    if (phases.has("credential-test-result:switched-and-signed-out")) {
      if ((await connection()).session) throw new Error("Signed-out credential was restored after restarting");
      const local = requireSession(await loginLocal(config.localPassword), config.local);
      await expectIdentity(local, "native-test-user", "Project on this Mac");
      await invoke("disconnect_execution");
      await note(task.id, "complete");
    } else if (phases.has("credential-test-result:rotated")) {
      await switchSite(task, config);
    } else {
      await rotate(task, config);
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : "Native acceptance command failed";
    document.documentElement.dataset.credentialAcceptance = "failed: " + message;
    if (taskId) await note(taskId, "error:" + message);
    throw new Error(message);
  }
}

if (document.readyState === "loading") {
  window.addEventListener("DOMContentLoaded", () => { void verify(); }, { once: true });
} else {
  void verify();
}
