// SPDX-License-Identifier: GPL-3.0-only
(() => {
  const config = document.querySelector('meta[name="mantis-legacy-sdk"]');

  window.mantisEntryResponse = async (path, request, legacyBase) => {
    if (!config?.content) {
      const target = legacyBase ? new URL(path.slice(1), legacyBase) : path;
      return fetch(target, request);
    }
    const pending = window.MantisLegacyExecution?.response(path, request);
    if (!pending) throw new Error("当前版本不支持此请求，请刷新页面后重试。");
    return pending;
  };

  window.mantisEntryDownloadHref = async path => {
    if (!config?.content) return path;
    const pending = window.MantisLegacyExecution?.downloadHref(path);
    if (!pending) throw new Error("当前版本不支持此下载，请刷新页面后重试。");
    return pending;
  };

  window.mantisEntryGongfengHref = async () => {
    if (!config?.content) return "/api/auth/gongfeng/start";
    const sdk = await getBinding();
    return sdk.gongfengAuthorizationHref(base);
  };

  window.mantisEntryEvents = (kind, runId, options) => {
    if (!config?.content) return null;
    return kind === "evaluation" ? readEvaluationEvents(runId, options) : readRunEvents(runId, options);
  };

  window.mantisDebugEventSource = path => {
    if (config?.content) throw new Error("当前版本需要使用 SDK 事件流。");
    return new EventSource(path);
  };

  if (!config?.content) return;
  const source = new URL(config.content, location.href).href;
  const base = config.dataset.base ? new URL(config.dataset.base, location.href).href : location.origin;

  let binding;
  let loadedBinding;
  function getBinding() {
    if (!binding) {
      binding = import(source).then(async module => {
        await module.default();
        loadedBinding = module;
        return module;
      }).catch(error => {
        binding = undefined;
        throw error;
      });
    }
    return binding;
  }

  async function* readRunEvents(runId, options) {
    if (!config.dataset.stream) throw new Error("当前版本缺少 SDK 事件流，请刷新页面后重试。");
    const [transport, sdk] = await Promise.all([import(config.dataset.stream), getBinding()]);
    options.signal.throwIfAborted();
    yield* transport.streamRunWith((after, logsAfter) =>
      transport.openBoundResponse(signal => sdk.fetchExecutionOperation(base,
        JSON.stringify({operation: "streamRun", runId, after, logsAfter}), signal), options), options);
  }

  async function* readEvaluationEvents(runId, options) {
    if (!config.dataset.stream) throw new Error("当前版本缺少 SDK 事件流，请刷新页面后重试。");
    const [transport, sdk] = await Promise.all([import(config.dataset.stream), getBinding()]);
    options.signal.throwIfAborted();
    const call = JSON.stringify({operation: "runEvaluation", runId, action: "stream"});
    yield* transport.streamRunEvaluationWith(() =>
      transport.openBoundResponse(signal => sdk.fetchExecutionOperation(base, call, signal), options), options);
  }

  const workflow = (action, fields = {}) => ({operation: "workflow", call: {action, ...fields}});
  const issue = (action, fields = {}) => ({operation: "issue", call: {action, ...fields}});
  const projectCatalog = (action, fields = {}) => ({operation: "projectCatalog", call: {action, ...fields}});
  const connections = (action, fields = {}) => ({operation: "connections", call: {action, ...fields}});
  const operations = (action, fields = {}) => ({operation: "operations", call: {action, ...fields}});
  const skillhub = (action, fields = {}) => ({operation: "skillhub", call: {action, ...fields}});
  const admin = (action, fields = {}) => ({operation: "admin", call: {action, ...fields}});
  const catalog = new Map([["agents", "agents"], ["sandboxes", "sandboxes"], ["rules", "rules"],
    ["skills", "skills"], ["mcp-servers", "mcp"]]);
  const assetFiles = new Map([["skills", "skill"], ["mcp-servers", "mcp"]]);
  const runActions = new Set(["approve", "reject", "cancel", "pause", "resume", "retry", "decline-retry", "pass", "refresh-sop"]);

  const evolutionRoutes = [
    ["GET", "/evolution/overview", "overview", ["projectId", "days"]],
    ["POST", "/evolution/diagnose", "diagnose", [], true],
    ["GET", "/evolution/findings", "findings", ["projectId", "status"]],
    ["GET", "/evolution/findings/:findingId/runs", "findingRuns", ["cluster"]],
    ["POST", "/evolution/findings/:findingId/dismiss", "dismissFinding", [], true],
    ["POST", "/evolution/findings/:findingId/snooze", "snoozeFinding", [], true],
    ["GET", "/evolution/proposals", "proposals", ["projectId", "status"]],
    ["POST", "/evolution/proposals", "createProposal", [], true],
    ["GET", "/evolution/proposals/:proposalId", "proposal"],
    ["GET", "/evolution/proposals/:proposalId/replays/:replayId/compare", "compareReplay"],
    ["POST", "/evolution/proposals/:proposalId/approve", "approveProposal", [], true],
    ["POST", "/evolution/proposals/:proposalId/reject", "rejectProposal", [], true],
    ["POST", "/evolution/proposals/:proposalId/canary/traffic", "adjustTraffic", [], true],
    ["POST", "/evolution/queue/:queueId/start", "startQueue"],
    ["POST", "/evolution/queue/:queueId/reject", "rejectQueue"],
    ["GET", "/evolution/policies", "policies", ["projectId"]],
    ["PUT", "/evolution/policies/:assetKind/:assetId", "updatePolicy", [], true],
    ["GET", "/evolution/assets/:assetKind/:assetId/versions", "versions"],
    ["POST", "/evolution/assets/:assetKind/:assetId/rollback", "rollback", [], true],
    ["GET", "/evolution/samples", "samples", ["projectId"]],
    ["POST", "/runs/:runId/feedback", "feedback", [], true],
    ["POST", "/runs/:runId/pin-sample", "pinSample", [], true],
    ["DELETE", "/runs/:runId/pin-sample", "unpinSample"],
    ["GET", "/runs/:runId/asset-pins", "assetPins"],
    ["PUT", "/evolution/sop-detection", "updateDetection", ["projectId"], true],
    ["PUT", "/evolution/budget", "updateBudget", ["projectId"], true],
    ["GET", "/evolution/sops", "sops", ["projectId", "days"]],
    ["GET", "/evolution/sops/:workflowId", "sop", ["projectId", "days"]],
    ["PUT", "/evolution/sops/:workflowId/policy", "updateSopPolicy", ["projectId"], true],
    ["POST", "/evolution/sops/:workflowId/assertions/generate", "generateAssertions", ["projectId"], true],
    ["POST", "/evolution/sops/:workflowId/assertions/suggest", "suggestAssertions", ["projectId"], true],
    ["PUT", "/evolution/sops/:workflowId/assertions", "updateAssertions", ["projectId"], true],
    ["POST", "/evolution/sops/:workflowId/baseline/reset", "resetBaseline", ["projectId"], true],
    ["POST", "/evolution/sops/:workflowId/wake", "wakeSop", ["projectId"], true],
    ["POST", "/evolution/sops/:workflowId/optimize", "optimizeSop", ["projectId"], true],
  ].map(([method, path, action, params = [], body = false]) => {
    const captures = [];
    const pattern = path.replace(/:([A-Za-z]+)/g, (_, key) => {
      captures.push(key);
      return "([^/]+)";
    });
    return {method, action, params, body, captures, path: new RegExp("^/api" + pattern + "$")};
  });

  function evolutionOperation(pathname, method, query, accepts, input) {
    for (const route of evolutionRoutes) {
      if (method !== route.method) continue;
      const parts = route.path.exec(pathname);
      if (!parts || !accepts(...route.params)) continue;
      const call = {action: route.action, ...Object.fromEntries(query)};
      route.captures.forEach((key, index) => { call[key] = decodeURIComponent(parts[index + 1]); });
      if (route.body) call.input = input();
      return {operation: "evolution", call};
    }
    return null;
  }

  function filtersFrom(query) {
    const filters = {};
    for (const key of ["limit", "before", "after"]) {
      if (!query.has(key)) continue;
      const raw = query.get(key);
      const value = Number(raw);
      if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || (key === "limit" && value > 0xffffffff)) {
        return null;
      }
      filters[key] = value;
    }
    if (query.has("nodeId")) filters.nodeId = query.get("nodeId");
    return filters;
  }

  const notification = (action, fields = {}) => ({operation: "notifications", call: {action, ...fields}});

  function notificationOperation(path, method, query, accepts, input) {
    const projectId = query.get("projectId") ?? "";
    const requestId = query.get("requestId");
    switch (path) {
      case "/api/notification-bots":
        if (method === "GET" && accepts("projectId")) return connections("listBots", {projectId});
        if (method === "POST" && accepts()) return connections("createBot", {input: input()});
        return null;
      case "/api/notification-deliveries":
        return method === "GET" && accepts("projectId") ? notification("listDeliveries", {projectId}) : null;
      case "/api/notification-preview":
        return method === "POST" && accepts() ? notification("preview", {input: input()}) : null;
      case "/api/bot-interactions/pending":
        return method === "GET" && accepts("projectId") ? notification("listPending", {projectId}) : null;
      case "/api/bot-bindings":
        return method === "GET" && accepts() ? notification("listBindings") : null;
      case "/api/bot-bindings/claim":
      case "/api/bot-bindings/status":
        return method === "POST" && accepts()
          ? notification(path.endsWith("/claim") ? "claimBinding" : "bindingStatus", {token: input().token}) : null;
    }
    const bot = /^\/api\/notification-bots\/([^/]+)(?:\/(.+))?$/.exec(path);
    if (bot) {
      const id = decodeURIComponent(bot[1]), action = bot[2];
      if (!action && method === "PUT" && accepts("requestId")) return connections("updateBot", {id, requestId, input: input()});
      if (!action && method === "DELETE" && accepts()) return connections("deleteBot", {id});
      if (method === "GET" && action === "sessions" && accepts("q")) return connections("listBotSessions", {id, q: query.get("q")});
      if (method === "GET" && action === "interactions" && accepts()) return notification("inspect", {id});
      if (method === "GET" && action === "tenant" && accepts()) return notification("tenant", {id});
      if (method === "POST" && action === "tenant/confirm" && accepts()) return notification("confirmTenant", {id, input: input()});
      if (method === "POST" && action === "test" && accepts("requestId")) return notification("testBot", {id, requestId});
      if (method === "POST" && action === "targets/verify" && accepts("requestId")) {
        return notification("verifyTarget", {id, requestId, targetId: input().targetId ?? ""});
      }
      return null;
    }
    const delivery = /^\/api\/notification-deliveries\/([^/]+)\/(confirm|retry)$/.exec(path);
    if (delivery && method === "POST" && accepts("projectId", "requestId", "expectedGeneration")) {
      return notification("deliveryAction", {deliveryId: decodeURIComponent(delivery[1]), kind: delivery[2], projectId,
        requestId, expectedGeneration: query.get("expectedGeneration")});
    }
    const interaction = /^\/api\/bot-interactions\/([^/]+)\/(confirm|resend|push-resend)$/.exec(path);
    if (interaction && method === "POST" && accepts()) {
      return notification("interactionAction", {interactionId: decodeURIComponent(interaction[1]), kind: interaction[2], input: input()});
    }
    const draft = /^\/api\/bot-drafts\/([^/]+)(?:\/(confirm|cancel))?$/.exec(path);
    if (draft && accepts()) {
      const id = decodeURIComponent(draft[1]);
      if (!draft[2] && method === "GET") return notification("getDraft", {id});
      if (draft[2] === "confirm" && method === "POST") return notification("confirmDraft", {id, input: input()});
      if (draft[2] === "cancel" && method === "POST") return notification("cancelDraft", {id});
    }
    const binding = /^\/api\/bot-bindings\/([^/]+)$/.exec(path);
    if (binding && method === "DELETE" && accepts()) return notification("revokeBinding", {id: decodeURIComponent(binding[1])});
    return null;
  }

  const workspace = (runId, action, fields = {}) => ({operation: "workspace", runId, call: {action, ...fields}});

  function workspaceOperation(runId, endpoint, method, query, accepts, input, prefer, hasBody) {
    switch (endpoint) {
      case "workspace":
        return method === "GET" && accepts() ? {operation: "getRunWorkspace", runId} : null;
      case "workspace/tree":
        return method === "GET" && accepts("path") ? workspace(runId, "tree", {path: query.get("path")}) : null;
      case "workspace/file":
        if (method === "GET" && accepts("path", "ref")) {
          return workspace(runId, "file", {path: query.get("path") ?? "", gitRef: query.get("ref")});
        }
        return method === "PUT" && accepts() ? workspace(runId, "write", {input: input()}) : null;
      case "workspace/diff":
        return method === "GET" && accepts("path")
          ? {operation: "getRunWorkspaceDiff", runId, path: query.get("path")} : null;
      case "workspace/commit":
        return method === "GET" && accepts("id", "repository")
          ? workspace(runId, "commit", {id: query.get("id") ?? "", repository: query.get("repository")}) : null;
      case "workspace/log":
        return method === "GET" && accepts("repository")
          ? workspace(runId, "log", {repository: query.get("repository")}) : null;
      case "workspace/search":
        return method === "GET" && accepts("q") ? workspace(runId, "search", {q: query.get("q") ?? ""}) : null;
      case "workspace/checkpoint":
        if (!accepts() || hasBody || prefer !== null) return null;
        if (method === "GET") return workspace(runId, "checkpointStatus");
        return method === "POST" ? workspace(runId, "captureCheckpoint") : null;
      case "workspace/restore":
        if (!accepts()) return null;
        if (method === "GET") return {operation: "workspaceRestoreStatus", runId};
        return method === "POST" ? workspace(runId, "restore", {preferAsync: prefer === "respond-async"}) : null;
      case "workspace/preparation":
        if (!accepts()) return null;
        if (method === "GET") return workspace(runId, "preparation");
        return method === "POST" ? workspace(runId, "prepare") : null;
      case "workspace/use":
        return method === "POST" && accepts() ? workspace(runId, "use") : null;
      case "workspace/release":
        return method === "POST" && accepts() ? workspace(runId, "release") : null;
      case "workspace/terminal":
        return method === "POST" && accepts() ? workspace(runId, "terminal", {input: input()}) : null;
      default:
        return null;
    }
  }

  function legacyKnowledgeOperation(path, method, query, accepts, input, hasBody) {
    const legacy = (action, fields = {}) => ({operation: "legacyKnowledge", call: {action, ...fields}});
    const project = () => ({projectId: query.get("projectId")});
    switch (path) {
      case "/api/knowledge/settings":
        if (method === "GET" && accepts()) return legacy("settings");
        return method === "PUT" && accepts() && hasBody ? legacy("updateSettings", {input: input()}) : null;
      case "/api/knowledge/check":
        return method === "POST" && accepts() ? legacy("check", {input: hasBody ? input() : null}) : null;
      case "/api/knowledge/sources":
        return method === "GET" && accepts("projectId") ? legacy("sources", project()) : null;
      case "/api/knowledge/search":
        return method === "POST" && accepts() && hasBody ? legacy("search", {input: input()}) : null;
      case "/api/knowledge/document":
        return method === "GET" && accepts("projectId", "source", "path", "start", "end")
          ? legacy("document", {filters: Object.fromEntries(query)}) : null;
      case "/api/knowledge/candidates":
        return method === "GET" && accepts("projectId") ? legacy("candidates", project()) : null;
      case "/api/knowledge/submissions":
        if (method === "GET" && accepts("projectId", "status")) {
          return legacy("listSubmissions", Object.fromEntries(query));
        }
        return method === "POST" && accepts() && hasBody ? legacy("createSubmission", {input: input()}) : null;
    }
    const submission = /^\/api\/knowledge\/submissions\/([^/]+)(?:\/(publish|reject))?$/.exec(path);
    if (!submission || !accepts()) return null;
    const id = decodeURIComponent(submission[1]);
    switch (method + " " + (submission[2] ?? "")) {
      case "GET ": return legacy("getSubmission", {id});
      case "PUT ": return hasBody ? legacy("updateSubmission", {id, input: input()}) : null;
      case "DELETE ": return legacy("deleteSubmission", {id});
      case "POST publish": return legacy("publishSubmission", {id});
      case "POST reject": return legacy("rejectSubmission", {id, input: hasBody ? input() : null});
      default: return null;
    }
  }

  function knowledgeOperation(path, method, query, accepts, input, hasBody) {
    switch (path) {
      case "/api/knowledge/connector-types":
        return method === "GET" && accepts() ? connections("listConnectorTypes") : null;
      case "/api/knowledge/connectors":
        if (method === "GET" && accepts()) return connections("listConnectors");
        return method === "POST" && accepts() ? connections("createConnector", {input: input()}) : null;
      case "/api/knowledge/connectors/check":
        if (method === "POST" && accepts()) return connections("checkConnectorDraft", {input: input()});
        break;
      case "/api/knowledge/reference-options":
        return method === "GET" && accepts("projectId", "connectorId", "sources")
          ? connections("listKnowledgeReferenceOptions", Object.fromEntries(query)) : null;
      case "/api/knowledge/reference-check":
        return method === "POST" && accepts("projectId")
          ? connections("checkKnowledgeReferences", {projectId: query.get("projectId"), input: input()}) : null;
      case "/api/knowledge/usage":
        if (method === "GET" && accepts("connectorId", "limit", "projectId")) {
          return connections("knowledgeUsage", {view: "summary", filters: Object.fromEntries(query)});
        }
        return method === "DELETE" && accepts("connectorId")
          ? connections("knowledgeUsage", {view: "reset", filters: Object.fromEntries(query)}) : null;
      case "/api/knowledge/usage/events":
        return method === "GET" && accepts("connectorId", "documentId", "callerKind", "query", "limit", "offset")
          ? connections("knowledgeUsage", {view: "events", filters: Object.fromEntries(query)}) : null;
    }
    const connector = /^\/api\/knowledge\/connectors\/([^/]+)(?:\/(sources|check))?$/.exec(path);
    if (connector && accepts()) {
      const id = decodeURIComponent(connector[1]);
      switch (method + " " + (connector[2] ?? "")) {
        case "GET ": return connections("getConnector", {id});
        case "PUT ": return connections("updateConnector", {id, input: input()});
        case "DELETE ": return connections("deleteConnector", {id});
        case "GET sources": return connections("listConnectorSources", {id});
        case "POST check": return connections("checkConnector", {id, input: input()});
      }
    }
    return legacyKnowledgeOperation(path, method, query, accepts, input, hasBody);
  }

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

  const access = (action, fields = {}) => ({operation: "access", call: {action, ...fields}});
  const gitHostPath = /^\/api\/platform\/git-(http|https|ssh)-hosts(?:\/([^/]+))?$/;

  function gitHostOperation(match, method, query, accepts, input, headers) {
    const [, protocol, rawHost] = match;
    const call = (action, fields = {}) => connections("gitHostTrust", {change: {action, ...fields}});
    if (!rawHost && method === "GET" && accepts()) return call("list", {protocol});
    if (method === "POST" && accepts()) {
      if (rawHost === "preview" && protocol === "ssh") return call("previewSsh", {input: input()});
      if (rawHost === "preview" && protocol === "https") return call("previewHttps", {input: input()});
      if (rawHost) return null;
      if (protocol === "http") return call("registerHttp", {host: input().host});
      if (protocol === "https") return call("registerHttps", {input: input()});
      const {host, publicKeys} = input();
      return call("registerSsh", {host, publicKeys});
    }
    const ifMatch = headers.get("If-Match");
    const revision = ifMatch?.startsWith('"') ? JSON.parse(ifMatch) : null;
    if (typeof revision !== "string") return null;
    if (!rawHost && protocol === "ssh" && method === "DELETE" && accepts("host") && query.has("host")) {
      return call("removeInvalidSsh", {host: query.get("host"), revision});
    }
    if (!rawHost || !accepts()) return null;
    const host = decodeURIComponent(rawHost);
    if (method === "DELETE") return call("remove", {protocol, host, revision});
    if (method === "PUT" && protocol === "https") return call("updateHttps", {host, revision, input: input()});
    if (method === "PUT" && protocol === "ssh") return call("updateSsh", {host, revision, publicKeys: input().publicKeys});
    return null;
  }

  function operationFor(url, request, streaming = false, headers = new Headers(request.headers)) {
    const method = (request.method || "GET").toUpperCase();
    const query = url.searchParams;
    const accepts = (...keys) => [...query.keys()].every(key => keys.includes(key) && query.getAll(key).length === 1);
    const input = () => request.body ? JSON.parse(request.body) : {};

    const gitHost = gitHostPath.exec(url.pathname);
    if (gitHost) return gitHostOperation(gitHost, method, query, accepts, input, headers);
    if (url.pathname.startsWith("/api/users/") && accepts()) {
      const credential = gitCredentialOperation(url.pathname, method, () => request.body ? input() : null);
      if (credential) return credential;
      const personal = /^\/api\/users\/([^/]+)\/(cli-models\/probe|credentials)$/.exec(url.pathname);
      if (personal && request.body) {
        const userId = decodeURIComponent(personal[1]);
        if (personal[2] === "cli-models/probe" && method === "POST") {
          return {operation: "access", call: {action: "probeOwnCliModels", userId, input: input()}};
        }
        if (personal[2] === "credentials" && method === "PUT") {
          return {operation: "access", call: {action: "updateOwnCredentials", userId, input: input()}};
        }
      }
    }
    if (/^\/api\/(?:notification-|bot-)/.test(url.pathname)) {
      return notificationOperation(url.pathname, method, query, accepts, input);
    }
    if (url.pathname.startsWith("/api/knowledge/")) {
      return knowledgeOperation(url.pathname, method, query, accepts, input, request.body != null);
    }
    if (url.pathname.startsWith("/api/evolution/")) return evolutionOperation(url.pathname, method, query, accepts, input);
    if (method === "GET") {
      const market = /^\/api\/skillhub\/skills\/([^/]+)(?:\/(versions|files|file|evaluation))?$/.exec(url.pathname);
      if (market) {
        const view = market[2] ?? "detail";
        const fields = view === "file" ? ["namespace", "version", "path"]
          : view === "files" ? ["namespace", "version"] : ["namespace"];
        if (!accepts(...fields)) return null;
        return skillhub("skill", {view, slug: decodeURIComponent(market[1]), ...Object.fromEntries(query)});
      }
    }

    switch (url.pathname) {
      case "/api/auth/github":
        return method === "GET" && accepts() ? connections("gitHubStatus") : null;
      case "/api/auth/gongfeng":
        return method === "GET" && accepts() ? connections("gongfengStatus") : null;
      case "/api/auth/github/device":
        return method === "POST" && accepts() ? connections("startGitHubDeviceGrant") : null;
      case "/api/auth/github/poll":
        return method === "POST" && accepts() ? connections("pollGitHubDeviceGrant", {flowId: input().flowId ?? ""}) : null;
      case "/api/auth/github/repositories":
        return method === "GET" && accepts("page") ? connections("listGitHubRepositories", {page: query.get("page")}) : null;
      case "/api/auth/setup":
        return method === "GET" && accepts() ? {operation: "getSignupStatus"} : null;
      case "/api/auth/password":
      case "/api/auth/register":
        if (method !== "POST" || !accepts()) return null;
        return {operation: url.pathname === "/api/auth/register" ? "registerAccount" : "passwordSignIn", input: input()};
      case "/api/auth/current":
        if (method === "GET" && accepts("return_url")) {
          return {operation: "getSession", returnUrl: query.get("return_url")};
        }
        return null;
      case "/api/platform/public-url":
        if (!accepts()) return null;
        if (method === "GET") return connections("getPublicAddress");
        if (method === "PUT") return connections("setPublicAddress", {value: input().value});
        if (method === "DELETE") return connections("clearPublicAddress");
        return null;
      case "/api/platform/codebuddy-key":
        if (method === "GET" && accepts("environment")) return admin("getPlatformCodeBuddyKey", {environment: query.get("environment")});
        if (method === "PUT" && accepts()) return admin("savePlatformCodeBuddyKey", {input: input()});
        if (method === "DELETE" && accepts()) return admin("clearPlatformCodeBuddyKey");
        return null;
      case "/api/mcp-market":
        return method === "GET" && accepts("q") ? admin("listMcpMarket", {q: query.get("q")}) : null;
      case "/api/mcp-market/install":
        return method === "POST" && accepts() && request.body ? admin("installMcpMarketItem", {input: input()}) : null;
      case "/api/mcp-servers/custom":
        return method === "POST" && accepts() && request.body ? admin("createCustomMcpServer", {input: input()}) : null;
      case "/api/mcp-servers/import":
        return method === "POST" && accepts() ? admin("importMcpServers", {input: input()}) : null;
      case "/api/analytics":
        return method === "GET" && accepts("projectId", "origin", "workflowId", "from", "to", "scope",
          "dashboard", "userId", "issueSource", "requirementsOnly", "grain", "tz")
          ? operations("getAnalytics", Object.fromEntries(query)) : null;
      case "/api/workflow-metrics":
        return method === "GET" && accepts("projectId")
          ? operations("listWorkflowMetrics", {projectId: query.get("projectId")}) : null;
      case "/api/insights/v1/sources":
        if (method === "GET" && accepts("projectId")) return operations("listInsightSources", {projectId: query.get("projectId")});
        return method === "POST" && accepts() && request.body ? operations("createInsightSource", {input: input()}) : null;
      case "/api/auth/local":
        if (method === "GET" && accepts()) return {operation: "getLocalSignInStatus"};
        if (method === "POST" && accepts()) return {operation: "localSignIn"};
        return null;
      case "/api/auth/exchange":
        return method === "POST" && accepts() && request.body ? {operation: "exchangeCode", code: input().code} : null;
      case "/api/auth/logout":
        return method === "POST" && accepts() ? {operation: "signOut"} : null;
      case "/api/users":
        return method === "GET" && accepts() ? {operation: "access", call: {action: "listUsers"}} : null;
      case "/api/assistant/preferences":
        if (method === "GET" && accepts()) return operations("getPreferences");
        return method === "PUT" && accepts() && request.body ? operations("savePreferences", {input: input()}) : null;
      case "/api/assistant/approval-review/probe":
        return method === "POST" && accepts() && request.body
          ? {operation: "assistant", call: {action: "probeApprovalReviewModels", input: input()}} : null;
      case "/api/assistant/cli-install":
        if (method === "GET" && accepts("engine")) {
          return {operation: "assistant", call: {action: "cliInstallStatus", engine: query.get("engine")}};
        }
        if (method === "POST" && accepts() && request.body) {
          const preferAsync = new Headers(request.headers).get("prefer")?.trim().toLowerCase() === "respond-async";
          return {operation: "assistant", call: {action: "startCliInstall", engine: input().engine ?? "", preferAsync}};
        }
        return null;
      case "/api/schedule-job-executions/dashboard": {
        if (method !== "GET" || !query.has("projectId") || !accepts("projectId", "jobId", "status", "since", "q", "offset", "limit")) {
          return null;
        }
        const filters = Object.fromEntries(query);
        for (const key of ["offset", "limit"]) {
          if (!query.has(key)) continue;
          const raw = query.get(key);
          const value = Number(raw);
          if (!/^\d+$/.test(raw) || value > 0xffffffff) return null;
          filters[key] = value;
        }
        return operations("scheduleDashboard", filters);
      }
      case "/api/schedule-jobs":
        if (!accepts()) return null;
        if (method === "GET") return operations("listSchedules");
        if (method === "POST") return operations("createSchedule", {input: input()});
        if (method === "PUT") return operations("saveSchedule", {input: input()});
        return null;
      case "/api/shared-schedule-tasks":
        return method === "GET" && accepts() ? operations("listSharedSchedules") : null;
      case "/api/skillhub/skills":
        return method === "GET" && accepts("keyword", "category", "sortBy", "page", "pageSize")
          ? skillhub("list", {filters: Object.fromEntries(query)}) : null;
      case "/api/skillhub/categories":
        return method === "GET" && accepts() ? skillhub("categories") : null;
      case "/api/skillhub/install":
      case "/api/skillhub/update":
        return method === "POST" && accepts() ? skillhub(url.pathname.endsWith("/install") ? "install" : "update", {input: input()}) : null;
      case "/api/bootstrap":
        return method === "GET" && accepts() ? {operation: "operations", call: {action: "schedulerBootstrap"}} : null;
      case "/api/assistant/models": {
        if (method !== "GET" || !accepts("executor", "schedule", "refresh", "surface", "projectId")) return null;
        const schedule = query.get("schedule");
        const refresh = query.get("refresh");
        if ((schedule !== null && schedule !== "1") || (refresh !== null && refresh !== "1")) return null;
        return {operation: "assistant", call: {action: "models", executor: query.get("executor"),
          schedule: schedule === "1" ? 1 : undefined, refresh: refresh === "1" ? 1 : undefined,
          surface: query.get("surface"), projectId: query.get("projectId")}};
      }
      case "/api/assistant/references": {
        if (method !== "GET" || !accepts("projectId", "runId", "scope", "q", "type", "offset")) return null;
        const call = {...Object.fromEntries(query), action: "references"};
        if (query.has("offset")) {
          const offset = Number(query.get("offset"));
          if (!/^\d+$/.test(query.get("offset")) || !Number.isSafeInteger(offset)) return null;
          call.offset = offset;
        }
        return {operation: "assistant", call};
      }
      case "/api/runners":
        if (method === "GET" && accepts("projectId", "mine")) {
          return admin("listRunners", {projectId: query.get("projectId"), mine: query.get("mine")?.trim() === "1"});
        }
        return null;
      case "/api/runners/default":
        if (method === "GET" && accepts("projectId", "conversation")) return admin("getRunnerDefault", {
          projectId: query.get("projectId"), conversation: query.get("conversation") === "1"});
        if (method === "PUT" && accepts("projectId")) return admin("setRunnerDefault", {projectId: query.get("projectId"), input: input()});
        return null;
      case "/api/runners/bind-codes":
        return method === "POST" && accepts() ? admin("issueRunnerBindCode") : null;
      case "/api/runners/runtimes":
        return method === "PUT" && accepts() ? admin("setRunnerRuntime", {input: input()}) : null;
      case "/api/runners/runtimes/test": {
        if (method !== "POST" || !accepts()) return null;
        const {runnerId, provider} = input();
        return admin("testRunnerRuntime", {runnerId, provider});
      }
      case "/api/issues/import-tapd":
        return method === "POST" && accepts() ? issue("importTapd", {input: input()}) : null;
      case "/api/sync/create":
        return method === "POST" && accepts() ? issue("createExternalIssue", {input: input()}) : null;
      case "/api/sync/config":
        if (!accepts()) return null;
        if (method === "GET") return connections("getSyncSettings");
        if (method === "POST") return connections("createSyncSettings", {input: input()});
        if (method === "PUT") return connections("saveSyncSettings", {input: input()});
        return null;
      case "/api/sync/status":
        return method === "GET" && accepts() ? connections("syncStatus") : null;
      case "/api/sync/logs":
        return method === "GET" && accepts() ? connections("listSyncLogs") : null;
      case "/api/sync/now":
        return method === "POST" && accepts() ? connections("startSync") : null;
      case "/api/tasks":
        return method === "GET" && accepts() ? operations("listTasks") : null;
      case "/api/executor-models":
        return method === "GET" && accepts("projectId", "builtin") ? admin("listExecutorModels", {
          projectId: query.get("projectId"), builtin: query.get("builtin") === "1"}) : null;
      case "/api/executors":
        return method === "GET" && accepts() ? admin("listExecutors") : null;
      case "/api/projects":
        if (method === "GET" && accepts("scope")) return {operation: "listProjects", scope: query.get("scope")};
        if (method === "POST" && accepts()) return {operation: "createProject", input: input()};
        if (method === "PUT" && accepts()) return {operation: "updateProject", input: input()};
        return null;
      case "/api/business-domains":
        if (method === "GET" && accepts()) return projectCatalog("listBusinessDomains");
        if (method === "PUT" && accepts("createOnly")) {
          const createOnly = query.get("createOnly");
          if (createOnly !== null && createOnly !== "true" && createOnly !== "false") return null;
          return projectCatalog("saveBusinessDomain", {input: input(), createOnly: createOnly === null ? undefined : createOnly === "true"});
        }
        return null;
      case "/api/repositories":
        if (method === "GET" && accepts()) return projectCatalog("listRepositories");
        if (method === "POST" && accepts()) return projectCatalog("createRepository", {input: input()});
        if (method === "PUT" && accepts()) return projectCatalog("updateRepository", {input: input()});
        if (method === "DELETE" && accepts("id") && query.has("id")) {
          return projectCatalog("deleteRepository", {repositoryId: query.get("id")});
        }
        return null;
      case "/api/git-http-hosts":
        return method === "GET" && accepts() ? projectCatalog("listHttpHosts") : null;
      case "/api/git-https-hosts":
        return method === "GET" && accepts() ? projectCatalog("listHttpsHosts") : null;
      case "/api/project-join-requests":
        if (method === "GET" && accepts("projectId", "status")) {
          return projectCatalog("listJoinRequests", {projectId: query.get("projectId"), status: query.get("status")});
        }
        return null;
      case "/api/runs":
        if (method === "GET" && accepts("projectId", "responsible")) {
          return {operation: "listRuns", projectId: query.get("projectId"), responsible: query.get("responsible")};
        }
        if (method === "POST" && accepts()) return {operation: "startRun", input: input()};
        return null;
      case "/api/issues": {
        if (method === "GET" && accepts("projectId", "status", "source", "assignee", "q", "limit", "offset")) {
          const filters = Object.fromEntries(query);
          for (const key of ["limit", "offset"]) {
            if (!query.has(key)) continue;
            const raw = query.get(key);
            const value = Number(raw);
            if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value)) return null;
            filters[key] = value;
          }
          return issue("list", {filters});
        }
        if ((method === "POST" || method === "PUT") && accepts()) {
          const change = input();
          if (typeof change?.title !== "string") return null;
          return issue(method === "POST" ? "create" : "save", {input: change});
        }
        return null;
      }
      case "/api/workflows":
        if (method === "GET" && accepts("projectId", "q")) {
          return workflow("list", {projectId: query.get("projectId"), search: query.get("q")});
        }
        if (method === "PUT" && accepts()) {
          const change = input();
          return workflow("save", {input: {...change, nodes: change.nodes ?? [], edges: change.edges ?? []}});
        }
        return null;
    }

    const [, api, resource, encodedId, ...parts] = url.pathname.split("/");
    if (api !== "api") return null;
    const id = encodedId ? decodeURIComponent(encodedId) : "";
    const suffix = parts.join("/");
    const kind = catalog.get(resource);
    if (resource === "insights" && id === "v1" && parts.length === 2 && parts[0] === "sources" && method === "DELETE" && accepts()) {
      return operations("revokeInsightSource", {id: decodeURIComponent(parts[1])});
    }
    if (kind && encodedId === undefined) {
      if (method === "GET" && accepts("projectId")) return admin("listCatalog", {kind, projectId: query.get("projectId")});
      if (method === "PUT" && accepts()) return admin("saveCatalog", {kind, input: input()});
      if (resource !== "agents" && method === "DELETE" && accepts("id") && query.get("id")) {
        return admin("deleteCatalog", {kind, assetId: query.get("id")});
      }
    }
    if (!id) return null;
    if (resource === "tasks" && method === "GET" && !parts.length && accepts()) {
      return operations("getTask", {taskId: id});
    }
    if (resource === "agents" && accepts()) {
      if (method === "GET" && !parts.length) return admin("getAgent", {agentId: id});
      if (method === "POST" && suffix === "clone") return admin("cloneAgent", {agentId: id, input: input()});
      if (method === "GET" && parts.length === 2 && parts[0] === "revisions") {
        return admin("getAgentRevision", {agentId: id, revisionId: decodeURIComponent(parts[1])});
      }
      if (method === "DELETE" && parts.length === 0) return admin("deleteCatalog", {kind: "agents", assetId: id});
      if (method === "GET" && suffix === "revisions") return admin("listAgentRevisions", {agentId: id});
      if (method === "POST" && parts.length === 3 && parts[0] === "revisions" && parts[2] === "restore") {
        return admin("restoreAgentRevision", {agentId: id, revisionId: decodeURIComponent(parts[1])});
      }
    }
    if (resource === "runners") {
      const runnerId = id;
      if (method === "DELETE" && !parts.length && accepts()) return admin("removeRunner", {runnerId});
      if (suffix === "maintenance" && accepts("provider", "status")) {
        const provider = query.get("provider");
        const statusOnly = query.get("status") === "1";
        if (method === "GET") return admin("getRunnerMaintenance", {runnerId, provider, statusOnly});
        if (method === "POST" && !query.has("status")) return admin("applyRunnerMaintenance", {runnerId, provider});
      }
      if (method === "PUT" && suffix === "run-limit" && accepts("projectId")) {
        return admin("setRunnerRunLimit", {runnerId, runLimit: input().runLimit, projectId: query.get("projectId")});
      }
      if (method === "PUT" && suffix === "privileged-sandbox" && accepts()) {
        return admin("setRunnerPrivilegedSandbox", {runnerId, allowed: input().allowed});
      }
      if (method === "PUT" && suffix === "shared-projects" && accepts()) {
        return admin("setRunnerSharedProjects", {runnerId, projectIds: input().projectIds});
      }
      if (method === "PUT" && suffix === "models" && accepts()) return admin("saveRunnerLoginModels", {runnerId, input: input()});
      if (method === "POST" && suffix === "models/probe" && accepts()) return admin("probeRunnerLoginModels", {runnerId, input: input()});
      return null;
    }
    const asset = assetFiles.get(resource);
    if (asset && parts[0] === "files" && parts.length >= 2 && accepts() && (method === "GET" || method === "DELETE")) {
      return {operation: method === "GET" ? "downloadAssetFile" : "deleteAssetFile",
        file: {asset, assetId: id, path: parts.slice(1).map(decodeURIComponent).join("/")}};
    }
    if (resource === "projects" && accepts()) {
      if (!parts.length && method === "GET") return {operation: "getProject", projectId: id};
      if (!parts.length && method === "DELETE") return {operation: "deleteProject", projectId: id};
      if (parts[0] === "credentials") {
        const projectId = id;
        if (parts.length === 1) {
          if (method === "GET") return access("listProjectCredentials", {projectId});
          if (method === "POST") return access("createProjectCredential", {projectId, input: input()});
        }
        if (parts.length === 2 && parts[1]) {
          const credentialId = decodeURIComponent(parts[1]);
          if (method === "PUT") return access("updateProjectCredential", {projectId, credentialId, input: input()});
          if (method === "DELETE") return access("deleteProjectCredential", {projectId, credentialId});
        }
        return null;
      }
      if (suffix === "business-domain" && method === "PUT") {
        return projectCatalog("assignProjectBusinessDomain", {projectId: id, input: input()});
      }
      if (suffix === "business-domain/history" && method === "GET") {
        return projectCatalog("getProjectBusinessDomainHistory", {projectId: id});
      }
      if (suffix === "join-requests" && method === "POST") {
        return projectCatalog("requestJoin", {projectId: id, input: input()});
      }
    }
    if (resource === "repositories" && method === "GET" && !parts.length && accepts()) {
      return projectCatalog("getRepository", {repositoryId: id});
    }
    if (resource === "shared-schedule-tasks" && method === "GET" && suffix === "versions" && accepts()) {
      return operations("sharedScheduleVersions", {sharedTaskId: id});
    }
    if (resource === "schedule-jobs" && accepts()) {
      const jobId = id;
      if (method === "DELETE" && !parts.length) return operations("deleteSchedule", {jobId});
      if (method === "POST" && suffix === "run") return operations("runSchedule", {jobId});
      if (method === "POST" && suffix === "enabled") return operations("setScheduleEnabled", {jobId, enabled: input().enabled});
      if (method === "POST" && suffix === "publish") return operations("publishSharedSchedule", {jobId, input: input()});
    }
    if (resource === "project-join-requests" && method === "POST" && accepts()) {
      if (suffix === "withdraw") return projectCatalog("withdrawJoinRequest", {requestId: id});
      if (suffix === "approve" || suffix === "reject") {
        return projectCatalog("reviewJoinRequest", {requestId: id, approve: suffix === "approve",
          input: request.body ? input() : undefined});
      }
    }
    if (resource === "issues") {
      if (suffix === "chat-clarify" && accepts("after")) {
        const after = query.get("after");
        if (method === "GET") return issue("attachClarification", {issueId: id, after});
        if (method === "POST") return issue("startClarification", {issueId: id, after, stream: streaming, input: input()});
      }
      if (method === "GET" && suffix === "clarify-models" && accepts()) return issue("listClarificationModels", {issueId: id});
      if (method === "POST" && suffix === "chat-clarify/cancel" && accepts()) return issue("cancelClarification", {issueId: id});
      if (method === "POST" && suffix === "clarification" && accepts()) return issue("saveClarification", {issueId: id, input: input()});
    }
    if (resource === "issues" && method === "DELETE" && !parts.length && accepts("force")) {
      const force = query.get("force");
      if (force === null || force === "true" || force === "false") return issue("delete", {issueId: id, force: force === "true"});
      return null;
    }
    if (resource === "issues" && accepts()) {
      if (method === "POST" && suffix === "resync-tapd") return issue("resyncTapd", {issueId: id});
      const issueId = id;
      if (method === "GET" && parts.length === 0) return issue("get", {issueId});
      if (method === "GET" && suffix === "runs") return issue("runs", {issueId});
      if (method === "GET" && ["requirement", "conversations", "sops"].includes(suffix)) return issue(suffix, {issueId});
      if (method === "PUT" && suffix === "sops") return issue("setSops", {issueId, input: input()});
      if (method === "POST" && (suffix === "close" || suffix === "reopen")) return issue(suffix, {issueId});
      if (method === "POST" && suffix === "dispatch") return issue("dispatch", {issueId, input: input()});
    }
    if (resource === "runs") {
      const runId = id;
      if (suffix === "workspace" || suffix.startsWith("workspace/")) {
        return workspaceOperation(runId, suffix, method, query, accepts, input, headers.get("Prefer"), request.body != null);
      }
      if (accepts()) {
        if (method === "GET" && suffix === "preview") return {operation: "runPreview", runId, view: {kind: "get"}};
        if (method === "GET" && suffix === "preview/download") return {operation: "runPreview", runId, view: {kind: "download"}};
        if (method === "POST" && suffix === "preview/session") {
          return {operation: "runPreview", runId, view: {kind: "createSession", backendUrl: input().backendUrl}};
        }
        if (method === "PUT" && suffix === "preview/backend") {
          return {operation: "runPreview", runId, view: {kind: "updateBackend", backendUrl: input().backendUrl ?? ""}};
        }
      }
      if (["feedback", "pin-sample", "asset-pins"].includes(suffix)) {
        return evolutionOperation(url.pathname, method, query, accepts, input);
      }
      if (method === "GET") {
        if (parts.length === 0 && accepts()) return {operation: "getRun", runId};
        if (suffix === "control" && accepts()) return {operation: "getRunControl", runId};
        if (suffix === "wait" && accepts("timeoutSec")) {
          return {operation: "waitForRun", runId, timeoutSec: query.get("timeoutSec")};
        }
        if ((suffix === "eval" || suffix === "evals") && accepts()) {
          return {operation: "runEvaluation", runId, action: suffix === "eval" ? "get" : "list"};
        }
        if (suffix === "logs.txt" && accepts()) return {operation: "downloadRunLogs", runId};
        if (parts[0] === "artifacts" && parts.length === 2 && parts[1] && accepts()) {
          return {operation: "getRunArtifact", runId, artifactId: decodeURIComponent(parts[1])};
        }
        if (suffix === "logs" || suffix === "telemetry") {
          if (!accepts("limit", "before", "after", "nodeId", ...(suffix === "telemetry" ? ["adapter", "expanded"] : []))) return null;
          const filters = filtersFrom(query);
          if (!filters) return null;
          return suffix === "logs" ? {operation: "runLogs", runId, filters}
            : {operation: "runTelemetry", runId, filters, adapter: query.get("adapter"), expanded: query.get("expanded") === "true"};
        }
      }
      if (method === "DELETE" && parts.length === 0 && accepts()) {
        return {operation: "runDecision", runId, action: "delete", input: {}};
      }
      if (method === "POST" && runActions.has(suffix) && accepts()) {
        const preferAsync = new Headers(request.headers).get("Prefer")?.includes("respond-async") ?? false;
        return {operation: "runDecision", runId, action: suffix, input: request.body ? input() : null, preferAsync};
      }
      if (method === "POST" && suffix === "eval" && accepts()) {
        return {operation: "runEvaluation", runId, action: "start", model: input().model};
      }
      if (method === "POST" && suffix === "eval/apply" && accepts()) {
        const decision = input();
        return {operation: "runEvaluation", runId, action: "apply",
          evalId: decision.evalId, recommendationIds: decision.recommendationIds ?? []};
      }
      return null;
    }
    if (resource === "workflows") {
      const workflowId = id;
      if (method === "GET" && suffix === "executor-requirements" && accepts("projectId")) {
        return workflow("executorRequirements", {workflowId, projectId: query.get("projectId")});
      }
      if (!accepts()) return null;
      if (method === "GET" && parts.length === 0) return workflow("get", {workflowId});
      if (method === "DELETE" && parts.length === 0) return workflow("delete", {workflowId});
      if (method === "GET" && suffix === "agents") return workflow("listTemplateAgents", {workflowId});
      if (method === "PUT" && suffix === "agents" && request.body) return workflow("saveTemplateAgent", {workflowId, input: input()});
      if (method === "POST" && suffix === "clone") return workflow("clone", {workflowId, input: input()});
      if (method === "POST" && suffix === "publish") return workflow("publish", {workflowId});
      if (parts[0] === "revisions") {
        if (method === "GET" && parts.length === 1) return workflow("listRevisions", {workflowId});
        if (!parts[1]) return null;
        const revisionId = decodeURIComponent(parts[1]);
        if (method === "GET" && parts.length === 2) return workflow("getRevision", {workflowId, revisionId});
        if (method === "POST" && parts.length === 3 && parts[2] === "restore") {
          return workflow("restoreRevision", {workflowId, revisionId});
        }
      }
    }
    return null;
  }

  function assetUpload(url, request) {
    const match = /^\/api\/(skills|mcp-servers)\/([^/]+)\/files$/.exec(url.pathname);
    if (!match || url.search || request.method !== "POST") return null;
    const files = request.body.getAll("files");
    const paths = request.body.getAll("paths");
    if (!files.length || files.length !== paths.length || files.some(file => !(file instanceof File)) ||
        paths.some(path => typeof path !== "string") || [...request.body.keys()].some(key => !["files", "paths"].includes(key))) {
      return null;
    }
    const call = {asset: assetFiles.get(match[1]), assetId: decodeURIComponent(match[2]),
      files: files.map((file, index) => ({name: file.name, size: file.size, path: paths[index]}))};
    const signal = request.signal ?? new AbortController().signal;
    return getBinding().then(module => module.uploadExecutionAssetFiles(location.origin, JSON.stringify(call), files, signal));
  }

  function executionError(error) {
    throw error instanceof Error ? error : new Error(String(error));
  }

  window.MantisLegacyExecution = {
    employeePhotoHref(loginName, size) {
      return getBinding().then(module => module.employeePhotoHref(base, size, loginName)).catch(executionError);
    },
    response(path, request = {}) {
      if (typeof path !== "string" || !path.startsWith("/api/")) return null;
      const headers = new Headers(request.headers);
      const url = new URL(path, location.origin);
      const trust = gitHostPath.test(url.pathname);
      const requiresSDK = trust || url.pathname.startsWith("/api/knowledge/") ||
        /^\/api\/(skills|mcp-servers)\/[^/]+\/files(?:\/|$)/.test(url.pathname) ||
        /^\/api\/runs\/[^/]+\/workspace\/checkpoint$/.test(url.pathname) ||
        url.pathname === "/api/platform/public-url" ||
        url.pathname === "/api/schedule-job-executions/dashboard" ||
        /^\/api\/projects\/[^/]+\/credentials(?:\/[^/]+)?$/.test(url.pathname) ||
        (request.method?.toUpperCase() === "DELETE" && /^\/api\/issues\/[^/]+$/.test(url.pathname));
      const unsupported = () => requiresSDK ? Promise.reject(new Error("Unsupported execution request")) : null;
      if ([...headers.keys()].some(name => !["accept", "content-type", "prefer"].includes(name) && !(trust && name === "if-match"))) {
        return unsupported();
      }
      const accept = headers.get("Accept");
      const streaming = accept === "text/event-stream" && /^\/api\/issues\/[^/]+\/chat-clarify$/.test(url.pathname);
      if (accept && accept !== "application/json" && !streaming) return unsupported();
      if (request.body instanceof FormData) return assetUpload(url, request)?.catch(executionError) ?? unsupported();
      if (request.body != null && typeof request.body !== "string") return unsupported();
      const call = operationFor(url, request, streaming, headers);
      if (!call) return unsupported();
      const signal = request.signal ?? new AbortController().signal;
      const serialized = JSON.stringify(call);
      if (request.keepalive && call.operation === "workspace" && call.call.action === "release" && loadedBinding) {
        return loadedBinding.releaseExecutionWorkspace(base, call.runId, signal).catch(executionError);
      }
      return getBinding()
        .then(module => module.fetchExecutionOperation(base, serialized, signal))
        .catch(executionError);
    },
    downloadHref(path) {
      if (typeof path !== "string" || !path.startsWith("/api/")) return null;
      const call = operationFor(new URL(path, location.origin), {});
      if (!["getRunArtifact", "downloadRunLogs", "downloadAssetFile"].includes(call?.operation)) return null;
      return getBinding()
        .then(module => module.executionDownloadHref(base, JSON.stringify(call)))
        .catch(executionError);
    },
  };
})();
