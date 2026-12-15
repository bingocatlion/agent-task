// SPDX-License-Identifier: GPL-3.0-only
import { chatAPIBase, nativeChatTransport, teamChat } from "./chat-location.js";

let bindings;

function loadBindings() {
  bindings ??= import("../../mantis/web/src/execution/generated/mantis_execution.js")
    .then(async (wasm) => {
      await wasm.default();
      return wasm;
    })
    .catch((error) => {
      bindings = undefined;
      throw error;
    });
  return bindings;
}

const rootRoutes = {
  "GET /api/assistant/models": ["models", ["executor", "schedule", "refresh", "surface", "projectId"]],
  "GET /api/assistant/references": ["references", ["projectId", "runId", "scope", "q", "type", "offset"]],
  "GET /api/assistant/sessions": ["sessions", ["surface", "workflowId", "projectId"]],
  "POST /api/assistant/generations": ["startGeneration", []],
};

const sessionRoutes = {
  "GET ": ["session", ["view", "index", "ref", "projectId"]],
  "PUT ": ["saveSession", []],
  "DELETE ": ["deleteSession", []],
  "POST /read": ["readSession", []],
  "PUT /title": ["renameSession", []],
  "PUT /sandbox": ["setSandbox", []],
  "POST /fork": ["forkSession", []],
  "POST /archive": ["archiveSession", []],
  "POST /edit": ["editSession", []],
  "PUT /issue": ["setSessionIssue", []],
  "PUT /knowledge": ["setSessionKnowledge", []],
  "POST /proposals": ["decideProposal", []],
  "GET /native-approvals": ["nativeApprovals", []],
  "POST /generation/steer": ["steerGeneration", ["generationId"]],
  "GET /generation": ["generation", ["after", "savedReply"]],
  "POST /generation/cancel": ["cancelGeneration", ["generationId"]],
};

const numericFields = new Set(["after", "index", "offset", "refresh", "schedule"]);

const bootstrapReads = new Map([
  ["/api/users", { operation: "access", call: { action: "listUsers" } }],
  ["/api/auth/gongfeng", { operation: "connections", call: { action: "gongfengStatus" } }],
  ["/api/assistant/preferences", { operation: "operations", call: { action: "getPreferences" } }],
  ["/api/schedule-jobs", { operation: "operations", call: { action: "listSchedules" } }],
]);

const catalogReads = new Map([["/api/sandboxes", "sandboxes"], ["/api/agents", "agents"]]);

const projectCatalogRoutes = new Map([
  ["GET /api/repositories", "listRepositories"],
  ["POST /api/repositories", "createRepository"],
  ["PUT /api/repositories", "updateRepository"],
  ["GET /api/git-http-hosts", "listHttpHosts"],
]);

function gitCredentialOperation(pathname, method, input) {
  const credential = /^\/api\/users\/([^/]+)\/(git-ssh-keys|git-http-credentials|git-token)(?:\/([^/]+))?(?:\/(verify))?$/.exec(pathname);
  if (!credential) return null;
  const [, rawUser, kind, rawCredential, verify] = credential;
  const userId = decodeURIComponent(rawUser);
  const access = (action, fields = {}) => ({operation: "access", call: {action, userId, ...fields}});
  if (kind === "git-token") {
    if (rawCredential !== "verify" || verify) return null;
    if (method === "GET") return access("verifyStoredGitHubToken");
    const draft = method === "POST" ? input() : null;
    return draft ? access("verifyDraftGitHubToken", {token: draft.token}) : null;
  }
  const http = kind === "git-http-credentials";
  if (!rawCredential) {
    if (method === "GET") return access(http ? "listOwnGitHttpCredentials" : "listOwnGitSshKeys");
    return method === "PUT" ? access(http ? "saveOwnGitHttpCredential" : "saveOwnGitSshKey", {input: input() ?? {}}) : null;
  }
  const credentialId = decodeURIComponent(rawCredential);
  if (verify) {
    return http && method === "POST" ? access("verifyOwnGitHttpCredential", {credentialId, repoUrl: input()?.repoUrl}) : null;
  }
  return method === "DELETE" ? access(http ? "deleteOwnGitHttpCredential" : "deleteOwnGitSshKey", {credentialId}) : null;
}

function projectSetupOperation(pathname, params, method, body) {
  if (params.size) return;
  const route = `${method} ${pathname}`;
  const action = projectCatalogRoutes.get(route);
  const input = () => body ? JSON.parse(body) : undefined;
  if (pathname.startsWith("/api/users/")) {
    const credential = gitCredentialOperation(pathname, method, input);
    if (credential) return credential;
  }
  if (action) return { operation: "projectCatalog", call: { action, input: input() } };
  switch (route) {
    case "POST /api/projects":
      return { operation: "createProject", input: input() };
    case "PUT /api/projects":
      return { operation: "updateProject", input: input() };
    case "PUT /api/agents":
    case "PUT /api/sandboxes":
      return { operation: "admin", call: { action: "saveCatalog", kind: catalogReads.get(pathname), input: input() } };
    case "PUT /api/workflows":
      return { operation: "workflow", call: { action: "save", input: input() } };
    default:
      break;
  }
  const workflow = /^\/api\/workflows\/([^/]+)\/(agents|clone|publish)$/.exec(pathname);
  if (!workflow) return;
  const workflowId = decodeURIComponent(workflow[1]);
  if (method === "GET" && workflow[2] === "agents") {
    return { operation: "workflow", call: { action: "listTemplateAgents", workflowId } };
  }
  if (method === "POST" && workflow[2] !== "agents") {
    return { operation: "workflow", call: { action: workflow[2], workflowId, input: input() } };
  }
}

function executionContextOperation(pathname, params) {
  const accepts = (...fields) => [...params.keys()].every(key => fields.includes(key) && params.getAll(key).length === 1);
  if (!params.size && bootstrapReads.has(pathname)) return bootstrapReads.get(pathname);
  const kind = catalogReads.get(pathname);
  if (kind && accepts("projectId")) {
    return { operation: "admin", call: { action: "listCatalog", kind, projectId: params.get("projectId") } };
  }
  switch (pathname) {
    case "/api/auth/current":
      if (accepts("return_url")) return { operation: "getSession", returnUrl: params.get("return_url") };
      break;
    case "/api/projects":
      if (accepts("scope")) return { operation: "listProjects", scope: params.get("scope") };
      break;
    case "/api/runners":
      if (accepts("projectId", "mine")) return { operation: "admin", call: { action: "listRunners",
        projectId: params.get("projectId"), mine: params.get("mine")?.trim() === "1" } };
      break;
    case "/api/runners/default":
      if (accepts("projectId", "conversation")) return { operation: "admin", call: { action: "getRunnerDefault",
        projectId: params.get("projectId"), conversation: params.get("conversation") === "1" } };
      break;
    case "/api/runs":
      if (accepts("projectId", "responsible")) return { operation: "listRuns",
        projectId: params.get("projectId"), responsible: params.get("responsible") };
      break;
    case "/api/workflows":
      if (accepts("projectId", "q")) return { operation: "workflow", call: { action: "list",
        projectId: params.get("projectId"), search: params.get("q") } };
      break;
    default:
      break;
  }
  const definition = /^\/api\/(agents|workflows)\/([^/]+)$/.exec(pathname);
  if (definition && !params.size) {
    const id = decodeURIComponent(definition[2]);
    return definition[1] === "agents"
      ? { operation: "admin", call: { action: "getAgent", agentId: id } }
      : { operation: "workflow", call: { action: "get", workflowId: id } };
  }
  const readIssue = /^\/api\/issues\/([^/]+)(?:\/(requirement|conversations|sops))?$/.exec(pathname);
  if (readIssue && !params.size) {
    return { operation: "issue", call: { action: readIssue[2] ?? "get", issueId: decodeURIComponent(readIssue[1]) } };
  }
  const run = /^\/api\/runs\/([^/]+)(\/.*)?$/.exec(pathname);
  if (!run) return;
  const runId = decodeURIComponent(run[1]);
  switch (run[2] ?? "") {
    case "":
      if (accepts()) return { operation: "getRun", runId };
      break;
    case "/workspace":
      if (accepts()) return { operation: "getRunWorkspace", runId };
      break;
    case "/workspace/diff":
      if (accepts("path")) return { operation: "getRunWorkspaceDiff", runId, path: params.get("path") };
      break;
    case "/telemetry": {
      if (!accepts("after", "before", "limit", "nodeId", "adapter", "expanded")) break;
      const filters = {};
      for (const key of ["after", "before", "limit"]) {
        if (!params.has(key)) continue;
        const raw = params.get(key);
        const value = Number(raw);
        if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || (key === "limit" && value > 0xffffffff)) return;
        filters[key] = value;
      }
      if (params.has("nodeId")) filters.nodeId = params.get("nodeId");
      return { operation: "runTelemetry", runId, filters, adapter: params.get("adapter"), expanded: params.get("expanded") === "true" };
    }
    default:
      break;
  }
}

function knowledgeOperation(pathname, method, params, body) {
  const accepts = (...fields) =>
    [...params.keys()].every(name => fields.includes(name) && params.getAll(name).length === 1);
  const call = (action, fields) => ({ operation: "connections", call: { action, ...fields } });
  if (pathname === "/api/knowledge/reference-options" && method === "GET" && accepts("projectId", "connectorId", "sources")) {
    return call("listKnowledgeReferenceOptions", Object.fromEntries(params));
  }
  if (pathname === "/api/knowledge/reference-check" && method === "POST" && accepts("projectId") && body) {
    return call("checkKnowledgeReferences", { projectId: params.get("projectId"), input: JSON.parse(body) });
  }
  const sources = /^\/api\/knowledge\/connectors\/([^/]+)\/sources$/.exec(pathname);
  if (sources && method === "GET" && accepts()) {
    return call("listConnectorSources", { id: decodeURIComponent(sources[1]) });
  }
}

// Map the legacy workbench's supported requests to schema-bound Rust operations.
function assistantOperation(path, options) {
  const [pathname, query = ""] = path.split("?", 2);
  const method = options.method ?? "GET";
  const params = new URLSearchParams(query);
  if (pathname === "/mcp") {
    const sessionId = new Headers(options.headers).get("x-agentflow-chat-session");
    const input = options.body ? JSON.parse(options.body) : null;
    if (params.size || method !== "POST" || !sessionId || input?.jsonrpc !== "2.0" || input?.method !== "tools/call") {
      throw new Error("需要在对话中确认执行操作。");
    }
    return { operation: "executeReviewedChatTool", sessionId, teamPortal: teamChat,
      input: { id: input.id, name: input.params?.name, arguments: input.params?.arguments ?? {} } };
  }
  if (method === "POST" && !params.size && typeof options.body === "string") {
    const run = /^\/api\/runs\/([^/]+)\/(browser|retry)$/.exec(pathname);
    if (run) {
      const runId = decodeURIComponent(run[1]);
      const input = JSON.parse(options.body);
      if (run[2] === "browser") return { operation: "interactWithRunBrowser", runId, input };
      return { operation: "runDecision", action: "retry", runId, input, preferAsync: false };
    }
    if (pathname === "/api/issues") {
      return { operation: "issue", call: { action: "create", input: JSON.parse(options.body) } };
    }
    const dispatch = /^\/api\/issues\/([^/]+)\/dispatch$/.exec(pathname);
    if (dispatch) {
      return { operation: "issue", call: {
        action: "dispatch", issueId: decodeURIComponent(dispatch[1]), input: JSON.parse(options.body),
      } };
    }
    const probe = /^\/api\/runners\/([^/]+)\/models\/probe$/.exec(pathname);
    if (probe) {
      return { operation: "admin", call: {
        action: "probeRunnerLoginModels", runnerId: decodeURIComponent(probe[1]), input: JSON.parse(options.body),
      } };
    }
  }
  if (pathname === "/api/assistant/cli-install") {
    if (method === "GET" && [...params].every(([key]) => key === "engine") && params.getAll("engine").length <= 1) {
      return { operation: "assistant", call: { action: "cliInstallStatus", engine: params.get("engine") } };
    }
    if (method === "POST" && !params.size && options.body) {
      const preferAsync = new Headers(options.headers).get("prefer")?.trim().toLowerCase() === "respond-async";
      const { engine = "" } = JSON.parse(options.body);
      return { operation: "assistant", call: { action: "startCliInstall", engine, preferAsync } };
    }
    return;
  }
  if (pathname.startsWith("/api/knowledge/")) return knowledgeOperation(pathname, method, params, options.body);
  const session = /^\/api\/assistant\/sessions\/([^/]+)(\/.*)?$/.exec(pathname);
  const diagnostic = session && /^\/generations\/([^/]+)\/diagnostics$/.exec(session[2]);
  if (diagnostic) {
    if (method !== "GET" || options.body || (params.size && (params.size !== 1 || params.get("download") !== "1"))) {
      throw new Error("诊断请求无效。");
    }
    return { operation: "assistant", call: { action: "generationDiagnostics",
      sessionId: decodeURIComponent(session[1]), generationId: decodeURIComponent(diagnostic[1]),
      download: params.has("download") } };
  }
  const approval = session && /^\/native-approvals\/([^/]+)$/.exec(session[2]);
  if (approval && method === "POST" && !params.size && options.body) {
    return { operation: "assistant", call: { action: "decideNativeApproval",
      sessionId: decodeURIComponent(session[1]), approvalId: decodeURIComponent(approval[1]), input: JSON.parse(options.body) } };
  }
  const route = session
    ? sessionRoutes[method + " " + (session[2] ?? "")]
    : rootRoutes[method + " " + pathname];
  if (!route) {
    const schedule = /^\/api\/schedule-jobs\/([^/]+)\/run$/.exec(pathname);
    if (schedule && method === "POST" && !params.size) {
      return { operation: "operations", call: { action: "runSchedule", jobId: decodeURIComponent(schedule[1]) } };
    }
    return projectSetupOperation(pathname, params, method, options.body) ??
      (method === "GET" && !options.body ? executionContextOperation(pathname, params) : undefined);
  }

  const [action, fields] = route;
  const call = { action };
  for (const field of fields) {
    if (params.has(field)) {
      const value = params.get(field);
      call[field] = numericFields.has(field) ? Number(value) : value;
    }
  }
  if (session) call.sessionId = decodeURIComponent(session[1]);
  if (options.body) call.input = JSON.parse(options.body);
  return { operation: "assistant", call };
}

export function fetchAssistantOperation(path, options, transport) {
  if (path === "/api/assistant/attachments" && options.method === "POST" && options.body instanceof FormData) {
    const file = options.body.get("file");
    const projectId = options.body.get("projectId");
    if (!(file instanceof File) || typeof projectId !== "string") {
      throw new Error("请提供聊天附件和所属项目。");
    }
    const signal = options.signal ?? new AbortController().signal;
    const call = { projectId, file: { name: file.name, size: file.size } };
    return normalizeBindingError(transport
      ? transport.uploadAttachment(projectId, file, signal)
      : loadBindings().then(wasm =>
          wasm.uploadExecutionAssetFiles(chatAPIBase, JSON.stringify(call), [file], signal)));
  }
  const operation = assistantOperation(path, options);
  if (!operation) return;
  const signal = options.signal ?? new AbortController().signal;
  if (transport) return transport.operation(operation, signal);
  return normalizeBindingError(loadBindings().then(wasm =>
    wasm.fetchExecutionOperation(chatAPIBase, JSON.stringify(operation), signal)));
}

export function fetchDiagnosticDownload(path, signal) {
  const request = fetchAssistantOperation(path, { signal }, nativeChatTransport());
  if (!request) throw new Error("诊断文件地址无效。");
  return request;
}

export function fetchKnowledgeResponse(path, options = {}) {
  const request = fetchAssistantOperation(path, options, nativeChatTransport());
  if (!request) throw new Error("不支持该知识库操作。");
  return request;
}

export async function openRunBrowserStream(runId) {
  const binding = await loadBindings();
  return new WebSocket(binding.runBrowserStreamHref(chatAPIBase, runId));
}

function normalizeBindingError(request) {
  return request.catch((error) => {
    throw typeof error === "string" ? new Error(error) : error;
  });
}

export async function loadEmployeePhoto(loginName, size, signal) {
  const transport = nativeChatTransport();
  if (!transport) {
    const wasm = await loadBindings();
    signal.throwIfAborted();
    return wasm.employeePhotoHref(chatAPIBase, size, loginName);
  }
  const response = await transport.readFile({ operation: "getEmployeePhoto", loginName, size }, signal);
  if (!response.ok || !response.headers.get("content-type")?.startsWith("image/")) {
    await response.body?.cancel();
    return;
  }
  const blob = await response.blob();
  signal.throwIfAborted();
  return URL.createObjectURL(blob);
}

export function isAssistantAttachment(path) {
  return typeof path === "string" && /^\/api\/assistant\/attachments\/[^/?#]+(?:\?[^#]*)?$/.test(path);
}

function attachmentOperation(path) {
  if (!isAssistantAttachment(path)) throw new Error("聊天附件地址无效。");
  const [pathname, query] = path.split("?", 2);
  const params = new URLSearchParams(query);
  return {
    action: "attachment",
    attachmentId: decodeURIComponent(pathname.slice("/api/assistant/attachments/".length)),
    sessionId: params.get("sessionId") || undefined,
    thumbnail: params.get("view") === "thumbnail",
  };
}

export function fetchAssistantAttachment(path, signal) {
  const call = { operation: "assistant", call: attachmentOperation(path) };
  const transport = nativeChatTransport();
  return normalizeBindingError(transport
    ? transport.readFile(call, signal)
    : loadBindings().then(wasm => wasm.fetchExecutionOperation(chatAPIBase, JSON.stringify(call), signal)));
}

const runArtifactPattern = /^\/api\/runs\/([^/?#]+)\/artifacts\/([^/?#]+)$/;

export function isRunArtifact(path) {
  return typeof path === "string" && runArtifactPattern.test(path);
}

function runArtifactCall(path) {
  const match = runArtifactPattern.exec(path);
  if (!match) throw new Error("运行产物地址无效。");
  return { operation: "getRunArtifact", runId: decodeURIComponent(match[1]), artifactId: decodeURIComponent(match[2]) };
}

export function fetchRunArtifact(path, signal) {
  const call = runArtifactCall(path);
  const transport = nativeChatTransport();
  return normalizeBindingError(transport
    ? transport.readFile(call, signal)
    : loadBindings().then(binding => binding.fetchExecutionOperation(chatAPIBase, JSON.stringify(call), signal)));
}

export async function saveRunArtifact(path, filename, signal) {
  const call = runArtifactCall(path);
  const transport = nativeChatTransport();
  if (transport) return normalizeBindingError(transport.saveRunArtifact(call, filename, signal));
  const binding = await loadBindings();
  signal.throwIfAborted();
  const link = document.createElement("a");
  link.href = binding.executionDownloadHref(chatAPIBase, JSON.stringify(call));
  link.download = filename;
  link.click();
}

export function saveNativeAssistantAttachment(path, filename, signal) {
  const transport = nativeChatTransport();
  if (!transport) return;
  const { attachmentId, sessionId } = attachmentOperation(path);
  return normalizeBindingError(transport.saveAttachment(attachmentId, sessionId, filename, signal));
}

export function watchAssistantGeneration(sessionId) {
  const events = new EventTarget();
  const transport = nativeChatTransport();
  const controller = new AbortController();
  let source;
  let closed = false;
  events.close = () => {
    closed = true;
    controller.abort();
    source?.close();
  };
  const onError = () => {
    if (!closed) events.onerror?.();
  };
  const receive = (data) => {
    if (!closed) events.dispatchEvent(new MessageEvent("generation", { data }));
  };
  if (transport) {
    void transport.watch(sessionId, receive, controller.signal).then(onError, onError);
    return events;
  }
  void loadBindings().then((wasm) => {
    if (closed) return;
    const href = wasm.assistantGenerationHref(chatAPIBase, sessionId);
    source = new EventSource(href);
    source.addEventListener("generation", (event) => receive(event.data));
    source.onerror = onError;
  }).catch(onError);
  return events;
}
