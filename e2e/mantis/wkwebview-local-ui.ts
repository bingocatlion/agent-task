// SPDX-License-Identifier: GPL-3.0-only
// Copy beside src/main.tsx and import from an acceptance-only desktop build.
import { invoke } from "@tauri-apps/api/core";
import { executionApi } from "./execution/api";
import { adminJson } from "./execution/admin/sdk";
import type { DesktopConnection } from "./execution/desktop";
import { executionBlob, uploadExecutionAssetFiles } from "./execution/sdk";
import { workflows } from "./execution/workflow-api";
import { parseRoute, workbenchHref } from "./execution/routes";

const project = "wk-desktop-proof";
const title = "Verify Codex execution and return 19 + 23 as evidence without modifying files";
const projectDescription = "Native Rust SDK project settings";
const workflowDescription = "Native editor saved this LOOP through the Rust SDK";
const prefix = "/api/hub/v1";
const recoveryNote = "WKWebView recovery: local account, execution project and approved run restored";

async function wait<T>(probe: () => T | undefined, label: string, timeout = 16000): Promise<T> {
  for (const end = Date.now() + timeout; Date.now() < end;) {
    const value = probe();
    if (value) return value;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const feedback = [...document.querySelectorAll("[role=alert]")].map(node => node.textContent?.trim()).filter(Boolean);
  const headings = [...document.querySelectorAll("main h1, main h2, [role=dialog] h2")]
    .map(node => node.textContent?.trim()).filter(Boolean);
  throw new Error(`WKWebView · ${label} · ${location.hash} · ${headings.join(" | ")} · ${feedback.join(" | ")}`);
}

function control(label: string | RegExp, selector = "button, a, [role=tab]", timeout?: number) {
  return wait(() => [...document.querySelectorAll<HTMLElement>(selector)].find(node => {
    if (!node.getClientRects().length || node.matches(":disabled,[aria-disabled=true]")) return false;
    const name = node.getAttribute("aria-label") || node.textContent?.trim() || "";
    return typeof label === "string" ? name === label : label.test(name);
  }), String(label), timeout);
}

async function click(label: string | RegExp, selector?: string, timeout?: number) {
  (await control(label, selector, timeout)).click();
}

async function fill(label: string, value: string) {
  const field = await wait(() => [...document.querySelectorAll<HTMLLabelElement>("label")].flatMap(node =>
    node.textContent?.trim().startsWith(label) &&
    (node.control instanceof HTMLInputElement || node.control instanceof HTMLTextAreaElement) ? [node.control] : []
  ).find(node => node.getClientRects().length > 0), label);
  const prototype = field instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(prototype, "value")?.set;
  if (!setter) throw new Error("cannot type into the test window");
  field.focus();
  setter.call(field, value);
  field.dispatchEvent(new Event("input", { bubbles: true }));
  field.blur();
}

async function hub<T>(path: string, method = "GET", data?: unknown): Promise<T> {
  const reply = await invoke<{ status: number; body: string }>("local_request", {
    path: prefix + path, method, body: data === undefined ? null : JSON.stringify(data),
  });
  if (reply.status !== 200) throw new Error(`Hub API ${method} ${path} returned ${reply.status}`);
  return JSON.parse(reply.body);
}

type Task = { id: string; status: string };
type Project = { id: string; deps_unblock_on: string };

async function createHubProject() {
  await click("新建项目");
  await fill("项目 ID", project);
  const choice = await wait(() => document.querySelector<HTMLElement>("[role=dialog] [role=combobox]") ?? undefined,
    "下游任务解锁时机");
  choice.dispatchEvent(new MouseEvent("mousedown", { bubbles: true }));
  await click("提交审核后", "[role=option]");
  await click("创建", "[role=dialog] button");
}

async function report(task: Task, body: string) {
  await hub("/tasks/notes", "POST", { project, task_id: task.id, kind: "progress", body });
}

async function addBinaryFixture() {
  const exported = (await workflows.list(project)).find(flow => flow.name === "本机 Codex 与人工审批");
  if (!exported) throw new Error("missing bundled Codex workflow");
  const flow = await workflows.get(exported.id);
  const blob = {
    id: "binary", name: "Binary transfer fixture", type: "script" as const, scriptLanguage: "shell" as const, maxAttempts: 1,
    script: "dd if=/dev/zero of=receipt.bin bs=1048576 count=8 2>/dev/null && printf MANTIS42 | dd of=receipt.bin bs=1 seek=4194300 conv=notrunc 2>/dev/null",
    artifactOutputs: [{ name: "receipt.bin", path: "receipt.bin", mediaType: "application/octet-stream", required: true }],
  };
  await workflows.save({ ...flow, nodes: [...flow.nodes, blob], edges: [
    { id: "collect-binary", source: "work", target: "binary", when: "success" },
    { id: "approval", source: "binary", target: "review", when: "success" },
  ] });
  await workflows.publish(flow.id);
  return flow.id;
}

async function verifyLocalWorkflow(workflowId: string) {
  const [flow, sandboxes, roles] = await Promise.all([
    workflows.get(workflowId),
    adminJson<{ id: string; driver?: string; projectId?: string }[]>({ action: "listCatalog", kind: "sandboxes", projectId: project }),
    adminJson<{ id: string; executorId?: string; projectId?: string }[]>({ action: "listCatalog", kind: "agents", projectId: project }),
  ]);
  const work = flow.nodes.find(node => node.id === "work");
  const sandbox = sandboxes.find(item => item.id === flow.sandboxProfileId);
  const role = roles.find(item => item.id === work?.agentId);
  if (flow.projectId !== project || flow.status !== "published" || flow.revision !== flow.publishedRevision ||
      sandbox?.driver !== "native" || sandbox.projectId !== project ||
      role?.executorId !== "codex" || role.projectId !== project ||
      !flow.nodes.some(node => node.id === "review" && node.type === "approval")) {
    throw new Error("local workflow initialization did not persist the sandbox, Codex role and approval");
  }
  return { workflow: workflowId, sandbox: sandbox.id, role: role.id, revision: flow.revision };
}

async function verifyLoopDesigner(workflowId: string) {
  const connection = await invoke<DesktopConnection>("execution_connection");
  const previous = location.hash;
  location.hash = workbenchHref(project, project, "workflows", workflowId, "", connection.address);
  await control("本机 Codex 与人工审批", "h2");
  await fill("描述", workflowDescription);
  await click("保存草稿");
  await click("发布 LOOP");
  await control("已发布", "span");
  const published = await workflows.get(workflowId);
  if (published.description !== workflowDescription || published.publishedRevision !== published.revision) {
    throw new Error("native LOOP editor did not publish the saved revision");
  }

  const copy = await workflows.clone(workflowId, project, "Native Rust LOOP copy");
  const edited = await workflows.save({ ...copy, description: "temporary copy change" });
  const signal = AbortSignal.timeout(10000);
  const previousRevision = (await workflows.revisions(copy.id, signal)).find(item => item.revision === copy.revision);
  if (!previousRevision) throw new Error("native workflow history omitted the previous revision");
  const history = await workflows.revision(copy.id, previousRevision.id, signal);
  await workflows.restore(copy.id, history.id);
  const restored = await workflows.get(copy.id);
  if (restored.description !== copy.description || !(restored.revision! > edited.revision!) ||
      JSON.stringify(restored.nodes) !== JSON.stringify(copy.nodes)) {
    throw new Error("native workflow restore did not recover the cloned graph");
  }
  location.hash = previous;
  return { workflow: workflowId, version: published.version, revision: published.revision, clone: copy.id, restoredFrom: history.revision };
}

async function verifyBinary(runId: string) {
  const run = await executionApi.runs.get(runId);
  const result = run.artifacts?.find(item => item.name === "receipt.bin");
  if (!result || run.nodes?.work?.status !== "succeeded") throw new Error("missing native Runner binary fixture");
  const call = { operation: "getRunArtifact" as const, runId, artifactId: result.id };
  const bytes = await (await executionBlob(call)).arrayBuffer();
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  const hex = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
  if (bytes.byteLength !== 8388608 || hex !== "45ed7ee7c7cb0955ad4f3392129b2e71fa9b67e95fcd0b69f95319780adc2ab4") {
    throw new Error("native binary transfer changed file bytes");
  }
  const partial = await executionBlob({ ...call, range: { start: 4194300, end: 4194307 } });
  if (await partial.text() !== "MANTIS42") throw new Error("native range transfer changed chunk-boundary bytes");
}

async function verifyAssetUploads(task: Task) {
  const proof = [];
  for (const { kind, size } of [
    { kind: "skill", size: 8 * 1024 * 1024 },
    { kind: "mcp", size: 768 * 1024 },
  ] as const) {
    const id = "wk-upload-" + kind;
    const asset = { id, name: id, projectId: project };
    await adminJson({ action: "saveCatalog", kind: kind === "skill" ? "skills" : "mcp", input: kind === "skill"
      ? { ...asset, content: "# Upload fixture" }
      : { ...asset, scope: "project", transport: "stdio", command: "true" } });
    const bytes = new Uint8Array(size);
    bytes.set(new TextEncoder().encode("MANTIS-UPLOAD"), 128 * 1024 - 5);
    const sha256 = async (buffer: BufferSource) => {
      const digest = await crypto.subtle.digest("SHA-256", buffer);
      return Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
    };
    const expected = await sha256(bytes);
    const files = [new File([bytes], "fixture.bin"), new File([], "empty.bin")];
    const saved = await uploadExecutionAssetFiles(kind, id, files) as {
      fileRefs?: { path: string; size: number; sha256: string }[];
    };
    if (saved.fileRefs?.find(file => file.path === "fixture.bin")?.sha256 !== expected ||
        saved.fileRefs?.find(file => file.path === "empty.bin")?.size !== 0) {
      throw new Error("native upload manifest changed " + kind + " files · " + JSON.stringify(saved.fileRefs));
    }
    const retrieve = () => executionBlob({ operation: "downloadAssetFile",
      file: { asset: kind, assetId: id, path: "fixture.bin" } }).then(blob => blob.arrayBuffer());
    const returned = await retrieve();
    if (returned.byteLength !== size || await sha256(returned) !== expected) {
      throw new Error("native uploaded bytes changed for " + kind);
    }
    if (kind === "skill") {
      const cancel = new AbortController();
      class CancelOnSecondChunk extends File {
        override slice(start?: number, end?: number, contentType?: string) {
          if (start === 128 * 1024) cancel.abort();
          return super.slice(start, end, contentType);
        }
      }
      const replacement = new CancelOnSecondChunk([new Uint8Array(size)], "fixture.bin");
      const cancelled = await uploadExecutionAssetFiles(kind, id, [replacement], { signal: cancel.signal })
        .then(() => false, () => cancel.signal.aborted);
      if (!cancelled || await sha256(await retrieve()) !== expected) {
        throw new Error("cancelled native upload changed the stored attachment");
      }
    }
    proof.push({ kind, bytes: size, sha256: expected });
  }
  await report(task, "WKWebView asset uploads: " + JSON.stringify(proof));
}

async function verifyRecovery(task: Task) {
  await click("查看 " + title);
  await control("已同步 tasks.md", "p");
  await click(/^查看运行 /);
  await click("返回 Hub 任务");
  await click(/^查看运行 /);
  const route = parseRoute(location.hash);
  if (!route.receipt || route.hubProject !== project || route.project !== project || !route.site) {
    throw new Error("restored run link lost its Hub dispatch context");
  }
  location.hash = workbenchHref(project, project, "approvals", route.id, route.receipt, route.site, "not-the-gate");
  await control("审批节点不属于当前运行。", "[role=alert]");
  location.hash = workbenchHref(project, project, "approvals", route.id, route.receipt, route.site, "review");
  await control("人工审批", "h2, h3, h4, h5, h6");
  await control("返回 Hub 任务");
  const connection = await invoke<DesktopConnection>("execution_connection");
  if (!connection.session || !connection.address) throw new Error("saved execution connection is missing");
  const session = await executionApi.session();
  if (session.user?.loginName !== "wk-test") throw new Error("saved local execution account is missing");
  const savedProject = await executionApi.projects.get(project);
  if (savedProject.description !== projectDescription) throw new Error("execution project settings did not survive reopening");
  const receipt = await hub<{ run_id: string; task_id: string }>(`/projects/${project}/dispatches/${route.receipt}`);
  if (receipt.task_id !== task.id || receipt.run_id !== route.id) throw new Error("wrong saved dispatch receipt");
  const run = await executionApi.runs.get(receipt.run_id);
  if (run.id !== receipt.run_id || run.status !== "succeeded" ||
      run.executionContext?.projectId !== project || run.nodes?.review?.status !== "succeeded") {
    throw new Error("execution project or approved node did not survive reopening");
  }
  await report(task, recoveryNote);
}

async function verify() {
  let task: Task | undefined;
  try {
    await wait(() => document.querySelector<HTMLElement>("main") ?? undefined, "connected Hub board", 30000);
    // The board and the connection dialog can load the native Hub concurrently.
    const reads = await Promise.all(Array.from({ length: 16 }, () => hub<Project[]>("/projects")));
    const available = reads[0];
    if (!available?.some(item => item.id === project)) await createHubProject();
    await wait(() => document.querySelector<HTMLElement>("[role=tab]") ?? undefined, "Hub project tabs");
    await wait(() => document.querySelector<HTMLElement>(`[aria-label="查看 ${title}"]`) ?? undefined,
      "imported task in the project board", 35000);
    task = (await hub<Task[]>(`/projects/${project}/tasks`))[0];
    if (!task) throw new Error("missing imported fixture");
    if (task.status === "done") {
      // The project and task were restored after closing the application.
      await verifyRecovery(task);
      return;
    }
    await click("执行平台", "[role=tab]");
    await click("创建本机账号");
    await fill("用户名", "wk-test");
    await fill("密码", crypto.randomUUID());
    await click("创建并登录");
    await click("配置本机派发");
    await click("创建同名执行项目");
    await click("创建项目");
    await click("创建本机 Codex 工作流");
    await control("保存绑定");
    const installed = (await workflows.list(project)).find(flow => flow.name === "本机 Codex 与人工审批");
    if (!installed) throw new Error("missing initialized local workflow");
    const initialization = await verifyLocalWorkflow(installed.id);
    await report(task, "WKWebView local workflow: " + JSON.stringify(initialization));
    const workflowId = await addBinaryFixture();
    await click("保存绑定");
    await click("项目", "[role=tab]");
    await click("编辑项目");
    await fill("项目描述", projectDescription);
    await click("保存", "[role=dialog] button");
    await control(projectDescription, "p");
    const loop = await verifyLoopDesigner(workflowId);
    await verifyAssetUploads(task);
    await click("Hub 任务看板");
    await click("查看 " + title);
    await click("派发此任务");
    await click(/^查看运行 /);
    await wait(() => parseRoute(location.hash).receipt || undefined, "run linked to the dispatch receipt");
    await control("返回 Hub 任务");
    const currentRun = parseRoute(location.hash).id;
    const abortStream = new AbortController();
    const events = executionApi.runs.events(currentRun, { signal: abortStream.signal, maxReconnects: 0 });
    try {
      const first = await events.next();
      if (first.done || first.value.run.id !== currentRun) throw new Error("native execution stream returned the wrong run");
    } finally {
      abortStream.abort();
      await events.return(undefined);
    }
    await click("批准节点", "button", 155000);
    await verifyBinary(currentRun);
    const executed = await executionApi.runs.get(currentRun);
    if (executed.workflowSnapshot?.revision !== loop.revision || executed.workflowSnapshot?.description !== workflowDescription) {
      throw new Error("native Runner did not execute the revision published in the designer");
    }
    await report(task, "WKWebView LOOP designer: " + JSON.stringify({ ...loop, run: currentRun }));
    await click("确认", "[role=dialog] button");
    await click("返回 Hub 任务");
    await click("审核通过", "button", 45000);
    await wait(() => !document.querySelector('[role="dialog"]') || undefined, "Hub review dialog closed");
    await click("查看 " + title);
    await click("回写 tasks.md");
    const { data_dir: directory } = await invoke<{ data_dir: string }>("local_connection_info");
    const submitChecklist = async (checkout: string) => {
      await fill("本地 tasks.md 路径", `${directory}/../${checkout}/openspec/changes/wk-proof/tasks.md`);
      await click("确认回写");
    };
    await submitChecklist("wrong-checkout");
    await control(/different Git repository/, "[role=alert]");
    await submitChecklist("edited-checkout");
    await control(/source changed for 1\.1/, "[role=alert]");
    await control(/tasks\.md 与已批准的任务不匹配/, "[role=alert]");
    await submitChecklist("checkout");
    await control("已同步 tasks.md", "p");
    await report(task, "WKWebView checklist writeback: synced");
  } catch (error) {
    const detail = `WKWebView · ${String(error)}`;
    document.documentElement.dataset.credentialAcceptance = detail;
    if (task) await report(task, detail).catch(() => undefined);
    throw new Error(detail);
  }
}

if (document.readyState === "loading") {
  window.addEventListener("DOMContentLoaded", () => { void verify(); }, { once: true });
} else {
  void verify();
}
