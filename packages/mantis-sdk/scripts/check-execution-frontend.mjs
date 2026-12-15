// SPDX-License-Identifier: GPL-3.0-only
import { spawnSync } from "node:child_process";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { constants as vmConstants, runInNewContext } from "node:vm";
import { load } from "js-yaml";
import ts from "typescript";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const manifest = join(root, "openspec/changes/port-execution-storage-and-sdk/frontend-api-inventory.json");
const methods = ["get", "post", "put", "patch", "delete"];
const apiPath = /\/(?:api\/|mcp(?:\/|$))/;
const sourceFile = /\.(?:[cm]?[jt]s|[jt]sx|html)$/;
const omittedDir = new Set(["node_modules", "assets", "generated", "__tests__", "__snapshots__", "fixtures"]);
const printer = ts.createPrinter({ removeComments: true });
const requestFunctions = new Set(["api", "kbAPI", "knowledgeResponse", "fetch", "executionFetch", "executionResponse", "fetchCatalog", "request", "sendBeacon", "openEventStream", "skillFileResponse", "mantisEntryDownloadHref", "mantisDebugEventSource", "loginResponse", "fetchDiagnosticDownload"]);
const constructors = new Set(["EventSource", "WebSocket", "XMLHttpRequest", "Request"]);
const httpMethods = new Set(["json", "open", "openEventStream", "get", "post", "put", "patch", "delete"]);
const fullyBoundViews = new Set(["chatbot/src/AgentBrowser.jsx", "chatbot/src/cli-install.jsx", "chatbot/src/SopDesigner.jsx", "web/app/skillhub.js", "web/app/shared-schedules.js",
  "web/app/mcp.js", "web/knowledge.js", "web/app/observability.js", "web/app/runners.js",
  "web/app/run-activation.js", "web/app/bots.js", "web/app/notification-editor.js",
  "web/app/git-http-credentials.js", "web/app/git-ssh-keys.js", "web/app/github-connect.js",
  "web/evolution.js", "web/app/evolution-simple.js", "web/app/evolution-review.js",
  "web/app/evolution-story.js", "web/app/evolution-home.js", "web/app/evolution-sop.js"]);
const sdkCompatibilityViews = new Set([
  "web/app/platform-https-hosts.js", "web/app/platform-ssh-hosts.js", "web/app/platform-public-url.js",
  "web/app/project-credentials.js", "web/app/schedule-executions.js", "web/app/issue-bulk-delete.js",
  "web/app/issue-drawer.js", "chatbot/src/GenerationDiagnostics.jsx", "web/app/runs.js",
]);
const boundViews = new Set(["chatbot/src/IssueContext.jsx", "chatbot/src/MentionPicker.jsx",
  "chatbot/src/QuickAccessWizard.jsx", "chatbot/src/RichContent.jsx", "chatbot/src/SopRunPanel.jsx", "chatbot/src/useWorkspaceChanges.js",
  "web/app/project-wizard.js", "web/app/projects.js", "web/app/repo_drawer.js", "web/app/sync-schedule.js",
  ...Array.from(sdkCompatibilityViews).filter(file => file !== "web/app/runs.js"), ...fullyBoundViews]);
const knowledgeWrappers = new Map([
  ["web/app/knowledge.js", "kbAPI"],
  ["web/app/knowledge-refs.js", "knowledgeResponse"],
]);
const botEntryPages = new Set(["web/bot-approve.js", "web/bot-bind.js"]);
const sdkEntryPages = new Set([...botEntryPages, "web/login.js", "web/app/assistant-models.js"]);
const resolvePathVariables = new Set([...sdkCompatibilityViews, "chatbot/src/useChat.js", "web/app/assistant-models.js", "web/app/runners.js"]);
const workspaceSources = new Set(["web/vscode.js", "web/extensions/agentflow-workspace/extension.js"]);
const workspaceWrappers = new Set(["vscodeResponse", "workspaceJSON", "workspaceResponse", "fetchJSON", "_api"]);
const nonOperationCalls = new Map([
  [["chatbot/src/api.js", "api", "?", "path"], "Dispatches chat operations through the Rust chat binding."],
  [["chatbot/src/attachment-files.js", "fetch", "GET", "path"], "Reads public files with redirects disabled after classifying same-origin API URLs."],
  [["mantis/web/src/mcpConnection.ts", "fetch", "POST", "endpoint"], "Probes a Hub MCP connection with a selected Agent credential."],
  [["web/app.js", "executionResponse", "?", "path"], "Forwards legacy application requests to the SDK entry bridge."],
  [["web/app/legacy-execution-sdk.js", "EventSource", "GET", "path"], "Supports local debug sessions that have no published SDK metadata."],
  [["web/app/legacy-execution-sdk.js", "fetch", "?", "target"], "Supports local debug sessions that have no published SDK metadata."],
  [["web/app/runs.js", "fetch", "HEAD", "httpsCandidate"], "Checks the preview page HTTPS URL without credentials or redirects."],
].map(([call, explanation]) => [JSON.stringify(call), explanation]));
const chatFileBindings = new Map([
  ["fetchAssistantAttachment", "/api/assistant/attachments/{}"],
  ["saveNativeAssistantAttachment", "/api/assistant/attachments/{}"],
  ["fetchRunArtifact", "/api/runs/{}/artifacts/{}"],
  ["saveRunArtifact", "/api/runs/{}/artifacts/{}"],
]);
const boundLegacyOperations = new Set([
  "interactWithRunBrowser", "getAssistantGenerationDiagnostics", "clearPlatformPublicAddress", "getPlatformPublicAddress", "setPlatformPublicAddress",
  "createPlatformGitHTTPHost", "createPlatformGitHTTPSHost", "createPlatformGitSSHHost",
  "deletePlatformGitHTTPHost", "deletePlatformGitHTTPSHost", "deletePlatformGitSSHHost", "deleteStoredPlatformGitSSHHost",
  "listPlatformGitHTTPHosts", "listPlatformGitHTTPSHosts", "listPlatformGitSSHHosts",
  "previewPlatformGitHTTPSHost", "previewPlatformGitSSHHost", "updatePlatformGitHTTPSHost", "updatePlatformGitSSHHost",
  "createProjectCredential", "deleteProjectCredential", "listProjectCredentials", "updateProjectCredential",
  "deleteIssue", "scheduleJobExecutionDashboard",
  "exchangeExecutionCode", "getRunnerDefault", "listRunners", "setRunnerDefault", "setRunnerRunLimit",
  "createInsightSource", "getAnalytics", "getWorkflowExecutorRequirements", "listInsightSources", "listWorkflowMetrics",
  "revokeInsightSource", "saveWorkflowTemplateAgent",
  "checkLegacyKnowledge", "createLegacyKnowledgeSubmission", "deleteLegacyKnowledgeSubmission",
  "getLegacyKnowledgeDocument", "getLegacyKnowledgeSettings", "getLegacyKnowledgeSubmission", "listLegacyKnowledgeCandidates",
  "listLegacyKnowledgeSources", "listLegacyKnowledgeSubmissions", "publishLegacyKnowledgeSubmission",
  "rejectLegacyKnowledgeSubmission", "searchLegacyKnowledge", "updateLegacyKnowledgeSettings", "updateLegacyKnowledgeSubmission",
  "createCustomMcpServer", "installMcpMarketItem", "listMcpMarket",
  "approveRunNode", "cancelRun", "declineRunRetry", "deleteRun", "getRunControl", "getRunWorkspaceRestoreStatus",
  "passFailedRunNode", "pauseRun", "refreshPausedRunSOP", "rejectRunNode", "restoreRunWorkspace", "resumePausedRun",
  "retryRunNode", "waitForRun",
  "getAssistantCliInstallStatus", "probeApprovalReviewModels", "probeOwnCliModels", "startAssistantCliInstall",
  "updateAssistantPreferences", "updateOwnCredentials",
  "deleteOwnGitHTTPCredential", "deleteOwnGitSSHKey", "getGitHubAuthorizationStatus", "listGitHubRepositories",
  "listOwnGitHTTPCredentials", "listOwnGitSSHKeys", "pollGitHubDeviceGrant", "saveOwnGitHTTPCredential",
  "saveOwnGitSSHKey", "startGitHubDeviceGrant", "verifyDraftGitHubToken", "verifyOwnGitHTTPCredential", "verifyStoredGitHubToken",
  "checkKnowledgeConnector", "checkKnowledgeConnectorDraft", "checkKnowledgeReferences", "createKnowledgeConnector",
  "deleteKnowledgeConnector", "getKnowledgeConnector", "getKnowledgeUsage", "listKnowledgeConnectorSources",
  "listKnowledgeConnectorTypes", "listKnowledgeConnectors", "listKnowledgeReferenceOptions", "listKnowledgeUsageEvents",
  "resetKnowledgeUsage", "updateKnowledgeConnector",
  "archiveAssistantSession", "decideAssistantNativeApproval", "decideAssistantProposal", "editAssistantSession",
  "getIssueRequirement", "listAssistantNativeApprovals", "listIssueConversations", "listIssueSops",
  "setAssistantSessionIssue", "setAssistantSessionKnowledge", "setIssueSops", "steerAssistantGeneration",
  "controlRunWorkspaceTerminal", "getRunWorkspaceCommit", "getRunWorkspaceFile", "getRunWorkspacePreparation",
  "listRunWorkspaceGitHistory", "listRunWorkspaceTree", "prepareRunWorkspace", "recordRunWorkspaceUse",
  "releaseRunWorkspace", "restoreRunWorkspace", "searchRunWorkspace", "writeRunWorkspaceFile",
  "clearPlatformCodeBuddyKey", "createRunPreviewSession", "downloadRunPreview", "getPlatformCodeBuddyKey",
  "getRunPreview", "importMcpServers", "savePlatformCodeBuddyKey", "updateRunPreviewBackend",
  "botUserBindingStatus", "cancelBotDraft", "claimBotUserBinding", "confirmBotDraft", "confirmBotInteraction",
  "confirmNotificationBotTenant", "confirmNotificationDelivery", "createNotificationBot", "deleteNotificationBot",
  "getBotDraft", "getLocalSignInStatus", "getNotificationBotTenant", "inspectBotInteractions",
  "listBotUserBindings", "listNotificationBotSessions", "listNotificationBots", "listNotificationDeliveries",
  "listPendingBotInteractions", "localSignIn", "previewNotification", "pushResendBotInteraction", "resendBotInteraction",
  "retryNotificationDelivery", "revokeBotUserBinding", "testNotificationBot", "updateNotificationBot", "verifyBotPushTarget",
  "cloneAgent", "getAgent", "getAgentRevision", "getTask", "listExecutorModels", "listTasks",
  "attachIssueClarify", "cancelIssueClarify", "chatClarifyIssue", "listIssueClarificationModels", "saveIssueClarification",
  "createExternalIssue", "createSyncConfig", "getSyncConfig", "getSyncStatus", "importTAPDIssue", "listSyncLogs",
  "resyncTAPDIssue", "startSync", "updateSyncConfig",
]);
const legacyEmbeds = await readFile(join(root, "web/embed.go"), "utf8");
const pathConstructors = new Map();
for (const [file, name] of [["chatbot/src/api.js", "sessionPath"], ["chatbot/src/useWorkspaceChanges.js", "workspacePath"],
  ["web/app/runners.js", "runnerMaintenancePath"],
  ["web/app/issue-model.js", "issueDeletePath"],
  ["web/app/project-credentials.js", "projectCredentialsPath"],
  ["web/app/schedule-executions.js", "scheduleExecDashboardPath"], ["web/app/assets.js", "skillFilePath"]]) {
  const source = ts.createSourceFile(file, await readFile(join(root, file), "utf8"), ts.ScriptTarget.Latest, true);
  const helper = source.statements.filter(ts.isVariableStatement)
    .flatMap(statement => [...statement.declarationList.declarations]).find(declaration => declaration.name.getText(source) === name);
  const declaration = source.statements.find(statement => ts.isFunctionDeclaration(statement) && statement.name?.text === name);
  const result = declaration?.body?.statements.find(ts.isReturnStatement)?.expression;
  const expression = result ?? (helper?.initializer && ts.isArrowFunction(helper.initializer) && helper.initializer.body);
  const paths = [...new Set(routeAlternatives(expression, true))];
  if (!paths.length || paths.some(path => !path || !apiPath.test(path))) {
    throw new Error(`Could not resolve the registered path helper ${file}:${name}`);
  }
  pathConstructors.set(name, paths);
}

async function* sources(directory) {
  for (const entry of (await readdir(join(root, directory), { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
    const path = directory + "/" + entry.name;
    if (entry.isDirectory() && !omittedDir.has(entry.name)) yield* sources(path);
    else if (entry.isFile() && sourceFile.test(entry.name) && !/\.(test|spec|d)\.[jt]sx?$/.test(entry.name)) yield path;
  }
}

function printed(node, source) {
  return node ? printer.printNode(ts.EmitHint.Expression, node, source) : "";
}

function member(node) {
  if (ts.isIdentifier(node)) return node.text;
  if (ts.isPropertyAccessExpression(node)) return node.name.text;
  if (ts.isElementAccessExpression(node) && ts.isStringLiteralLike(node.argumentExpression)) {
    return node.argumentExpression.text;
  }
  return "";
}

function symbolicPath(node) {
  if (!node) return "";
  if (ts.isStringLiteralLike(node)) return node.text;
  if (ts.isTemplateExpression(node)) {
    return node.head.text + node.templateSpans.map(span => (symbolicPath(span.expression) || "{}") + span.literal.text).join("");
  }
  if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.PlusToken) {
    return (symbolicPath(node.left) || "{}") + (symbolicPath(node.right) || "{}");
  }
  if (ts.isParenthesizedExpression(node)) return symbolicPath(node.expression);
  if (ts.isCallExpression(node)) {
    const name = member(node.expression);
    if (["chatPath", "projectChatPath", "publicPath"].includes(name)) return symbolicPath(node.arguments[0]);
    return pathConstructors.get(name)?.[0] ?? "";
  }
  return "";
}

function constInitializer(identifier) {
  for (let scope = identifier.parent; scope; scope = scope.parent) {
    if (!ts.isBlock(scope) && !ts.isSourceFile(scope)) continue;
    for (const statement of scope.statements) {
      if (!ts.isVariableStatement(statement) || !(statement.declarationList.flags & ts.NodeFlags.Const)) continue;
      for (const declaration of statement.declarationList.declarations) {
        if (ts.isIdentifier(declaration.name) && declaration.name.text === identifier.text && declaration.end < identifier.pos) {
          return declaration.initializer;
        }
      }
    }
  }
  return undefined;
}

function routeAlternatives(node, resolveConstants = false) {
  if (!node) return [undefined];
  const alternatives = child => routeAlternatives(child, resolveConstants);
  if (ts.isParenthesizedExpression(node)) return alternatives(node.expression);
  if (resolveConstants && ts.isIdentifier(node)) return alternatives(constInitializer(node));
  if (ts.isConditionalExpression(node)) {
    return [...alternatives(node.whenTrue), ...alternatives(node.whenFalse)];
  }
  if (ts.isTemplateExpression(node)) {
    return node.templateSpans.reduce((prefixes, span) =>
      prefixes.flatMap(prefix => alternatives(span.expression)
        .map(value => prefix + (value ?? "{}") + span.literal.text)), [node.head.text]);
  }
  if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.PlusToken) {
    return alternatives(node.left).flatMap(left =>
      alternatives(node.right).map(right => (left ?? "{}") + (right ?? "{}")));
  }
  if (ts.isCallExpression(node)) {
    const helper = member(node.expression);
    if (["chatPath", "projectChatPath", "publicPath"].includes(helper)) return alternatives(node.arguments[0]);
    if (pathConstructors.has(helper)) return pathConstructors.get(helper);
  }
  return [ts.isStringLiteralLike(node) ? node.text : symbolicPath(node) || undefined];
}

function verbFor(options, source) {
  if (!options) return "GET";
  if (!ts.isObjectLiteralExpression(options)) return "?";
  const method = options.properties.find(property => property.name && member(property.name) === "method");
  if (!method) return options.properties.some(ts.isSpreadAssignment) ? "?" : "GET";
  if (!ts.isPropertyAssignment(method)) return "?";
  return ts.isStringLiteralLike(method.initializer)
    ? method.initializer.text.toUpperCase()
    : printed(method.initializer, source);
}

const spec = load(await readFile(join(root, "docs/api/openapi.yaml"), "utf8"));
const registry = Object.entries(spec.paths).map(([route, entry]) => ({
  route,
  shape: new RegExp("^" + route.split(/(\{[^}]+\})/).map(part =>
    part.startsWith("{") ? "[^/]+" : part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("") + "$"),
  operations: methods.flatMap(method => entry[method]?.operationId ? [[method.toUpperCase(), entry[method].operationId]] : []),
}));
const generated = await readFile(join(root, "sdk/rust/src/execution_routes.rs"), "utf8");
const generatedIds = [...generated.matchAll(/^    ([A-Z]\w+),$/gm)].map(match =>
  match[1].slice(0, 1).toLowerCase() + match[1].slice(1));
const generatedOperations = new Set(generatedIds);

function dereference(node) {
  if (!node?.$ref?.startsWith("#/")) return node;
  const target = node.$ref.slice(2).split("/").reduce((parent, key) => parent?.[key], spec);
  return target;
}

function contentTypes(block) {
  return Object.keys(dereference(block)?.content ?? {}).sort();
}

function responseHeaders(block) {
  return Object.keys(dereference(block)?.headers ?? {}).map(header => header.toLowerCase()).sort();
}

function classifyOperation(route, method, operation) {
  const responses = Object.entries(operation.responses ?? {}).filter(([status]) => status.startsWith("2"));
  const responseContent = [...new Set(responses.flatMap(([, response]) => contentTypes(response)))].sort();
  const cookies = responses.some(([, response]) => responseHeaders(response).includes("set-cookie"));
  const security = operation.security ?? spec.security ?? [];
  return [operation.operationId, method.toUpperCase() + " " + route, contentTypes(operation.requestBody),
    responseContent, security.length ? security.map(group => Object.keys(group).join("+") || "anonymous") : ["anonymous"],
    cookies ? "sets-session-cookie" : ""];
}

function describeTransport(item, operation) {
  const requestTypes = contentTypes(operation.requestBody);
  const responses = Object.entries(operation.responses ?? {})
    .map(([status, block]) => [status, contentTypes(block), responseHeaders(block)])
    .sort(([left], [right]) => left.localeCompare(right));
  const usesSpecialTransport = requestTypes.some(type => type !== "application/json") ||
    responses.some(([status, types, headers]) => status === "101" || status.startsWith("3") ||
      (status.startsWith("2") && headers.length) ||
      types.some(type => type !== "application/json"));
  if (!usesSpecialTransport) return [];
  const parameters = new Map();
  for (const node of [...(item.parameters ?? []), ...(operation.parameters ?? [])]) {
    const field = dereference(node);
    if (!field?.in || !field.name) throw new Error(`Invalid parameter for ${operation.operationId}`);
    const key = field.in + ":" + field.name;
    parameters.set(key, [field.in, field.name, field.required === true]);
  }
  return [[operation.operationId, requestTypes, [...parameters.values()].sort(), responses]];
}

function findOperations(path, verb) {
  if (!path || !apiPath.test(path)) return [];
  const offset = path.indexOf("/api/") >= 0 ? path.indexOf("/api/")
    : path.indexOf("/execution/mcp") >= 0 ? path.indexOf("/execution/mcp") : path.indexOf("/mcp");
  const resource = path.slice(offset).split(/[?#]/, 1)[0];
  const exact = registry.find(entry => entry.route === resource);
  const matches = exact ? [exact] : registry.filter(entry => entry.shape.test(resource));
  return [...new Set(matches.flatMap(entry => entry.operations
    .filter(([method]) => !/^[A-Z]+$/.test(verb) || method === verb)
    .map(([, id]) => id)))].sort();
}

function fixtureSelectors({ transport, input }) {
  if (transport === "portalSignIn") return ["startTeamPortalSignIn"];
  if (transport === "upload") {
    return [input.asset ? `uploadExecutionAssetFiles/${input.asset}` : "uploadAssistantAttachment"];
  }
  const { operation, call, action, file } = input;
  const selector = call?.action || action ? `${operation}/${call?.action ?? action}` : operation;
  if (selector === "assistant/attachment") return ["getAssistantAttachment"];
  if (selector === "connections/startGongfengAuthorization") return ["startGongfengAuthorization"];
  if (selector === "downloadAssetFile") return [selector, `downloadExecutionAssetFile/${file.asset}`];
  return [selector];
}

async function legacyFixtureCalls(fixtures) {
  const legacy = await readFile(join(root, "web/app/legacy-execution-sdk.js"), "utf8");
  const location = new URL("https://example.invalid/team/mantis/");
  const content = "data:text/javascript," + encodeURIComponent(
    "export default async () => {}; export const fetchExecutionOperation = (_, call) => JSON.parse(call);",
  );
  const window = {};
  const document = { querySelector: () => ({ content, dataset: { base: location.href } }) };
  runInNewContext(legacy, { document, window, location, URL, URLSearchParams, Headers, AbortController, FormData },
    { filename: "web/app/legacy-execution-sdk.js", importModuleDynamically: vmConstants.USE_MAIN_CONTEXT_DEFAULT_LOADER });
  return Promise.all(fixtures.map(async ([operation, { path, method, body }]) => {
    const input = await window.MantisLegacyExecution.response(path, {
      method, body: body === undefined ? undefined : JSON.stringify(body),
    });
    if (!input) throw new Error(`Legacy compatibility bridge has no binding for ${method} ${path}`);
    return [`legacy/${operation}`, { transport: "call", input }];
  }));
}

async function resolveSDKOperations(selectors) {
  const fixtureFile = join(root, "sdk/rust/tests/fixtures/typed-execution-calls.json");
  const fixtures = JSON.parse(await readFile(fixtureFile, "utf8"));
  const bindings = new Map([...selectors].sort().map(selector => [selector, new Set()]));
  for (const [selector, fixture] of fixtures) {
    if (!bindings.has(selector) || !fixtureSelectors(fixture).includes(selector)) {
      throw new Error(`Typed execution route fixture does not match a frontend call: ${selector}`);
    }
  }
  const legacyFile = join(root, "sdk/rust/tests/fixtures/legacy-execution-routes.json");
  const legacy = await legacyFixtureCalls(JSON.parse(await readFile(legacyFile, "utf8")));
  const result = spawnSync("cargo", [
    "run", "--quiet", "--locked", "--manifest-path", "sdk/rust/Cargo.toml",
    "--example", "execution_route_inventory",
  ], { input: JSON.stringify([...fixtures, ...legacy]), encoding: "utf8", cwd: root });
  if (result.error || result.status !== 0) {
    throw new Error(`Rust execution route fixtures failed: ${result.error ?? result.stderr.trim()}`);
  }
  const legacyOperations = new Set();
  for (const { selector, method, path } of JSON.parse(result.stdout)) {
    const operations = findOperations(path, method);
    if (operations.length !== 1 || !generatedOperations.has(operations[0])) {
      throw new Error(`${selector} resolves to ${method} ${path}, expected one generated OpenAPI operation. Found: ${operations.join(", ")}`);
    }
    if (selector.startsWith("legacy/")) {
      if (selector !== "legacy/" + operations[0]) {
        throw new Error(`${selector} resolved to ${operations[0]} through the published bridge`);
      }
      legacyOperations.add(operations[0]);
    } else {
      bindings.get(selector).add(operations[0]);
    }
  }
  for (const selector of selectors) {
    if (!bindings.get(selector).size) throw new Error(`No Rust request example for typed execution selector: ${selector}`);
  }
  return {
    typed: [...bindings].map(([selector, operations]) => [selector, [...operations].sort()]),
    legacy: [...legacyOperations].sort(),
  };
}

const files = [];
for (const directory of ["mantis/web/src", "chatbot/src", "web/app", "web/extensions/agentflow-workspace"]) {
  for await (const file of sources(directory)) files.push(file);
}
for (const line of legacyEmbeds.matchAll(/^\/\/go:embed (.+)$/gm)) {
  for (const file of line[1].split(" ").filter(file => sourceFile.test(file) && !file.includes("*"))) {
    files.push("web/" + file);
  }
}

const webConfigPath = join(root, "mantis/web/tsconfig.json");
const webConfig = ts.readConfigFile(webConfigPath, ts.sys.readFile);
if (webConfig.error) throw new Error(ts.flattenDiagnosticMessageText(webConfig.error.messageText, "\n"));
const webProject = ts.parseJsonConfigFileContent(webConfig.config, ts.sys, join(root, "mantis/web"));
if (webProject.errors.length) throw new Error(webProject.errors
  .map(error => ts.flattenDiagnosticMessageText(error.messageText, "\n")).join("\n"));
const webProgram = ts.createProgram(webProject.fileNames, webProject.options);
const webTypes = webProgram.getTypeChecker();
const groupedWebCalls = new Map([
  ["accessJson", "access"],
  ["adminJson", "admin"],
  ["connectionsJson", "connections"],
  ["operationsJson", "operations"],
]);
const workbenchFunctions = new Set(["executionJson", "executionBlob", "executionDownloadHref", "executionStreamOperation",
  "executionSaveOpenFile", "executionStream"]);
const typedRows = new Map();

function variants(type) {
  return type.isUnion() ? type.types : [type];
}

function webField(type, field, location) {
  const property = webTypes.getPropertyOfType(type, field);
  return property && webTypes.getTypeOfSymbolAtLocation(property, location);
}

function webLiterals(type) {
  if (!type) return [];
  return variants(type).map(value => value.isStringLiteral() ? value.value : undefined);
}

function webCallNames(type, location, group) {
  const result = [];
  for (const variant of variants(type)) {
    const operations = group ? [group] : webLiterals(webField(variant, "operation", location));
    const nested = group ? variant : webField(variant, "call", location) ?? variant;
    const actions = variants(nested).flatMap(value => webLiterals(webField(value, "action", location)));
    for (const operation of operations) {
      if (!operation || actions.includes(undefined)) return [];
      if (actions.length) result.push(...actions.map(action => operation + "/" + action));
      else result.push(operation);
    }
  }
  return [...new Set(result)].sort();
}

function collectWebCall(file, source, node, name) {
  if (!ts.isIdentifier(node.expression)) return;
  const group = groupedWebCalls.get(name) ??
    (name === "execute" && file === "mantis/web/src/execution/workflow-api.ts" ? "workflow" : undefined);
  const first = node.arguments[0];
  const line = source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1;
  let selections;
  if (group || workbenchFunctions.has(name)) {
    // This relay receives calls from the separately inventoried chat iframe.
    if (file === "mantis/web/src/execution/desktop-chat.ts" && first && ts.isIdentifier(first) && first.text === "call") return;
    selections = first ? webCallNames(webTypes.getTypeAtLocation(first), first, group) : [];
  } else if (name === "uploadExecutionAssetFiles" || name === "downloadExecutionAssetFile") {
    const type = first && webTypes.getTypeAtLocation(first);
    const assets = name === "uploadExecutionAssetFiles" ? type : type && webField(type, "asset", first);
    selections = webLiterals(assets);
    if (selections.every(asset => asset === "skill" || asset === "mcp")) {
      selections = [...new Set(selections)].sort().map(asset => `${name}/${asset}`);
    } else {
      selections = [];
    }
  } else if (name === "gongfengAuthorizationHref") {
    selections = ["startGongfengAuthorization"];
  } else if (name === "portalSignInHref" && file === "mantis/web/src/PortalSession.tsx") {
    selections = ["startTeamPortalSignIn"];
  } else if (name === "executionSaveAttachment" && file === "mantis/web/src/execution/desktop-chat.ts") {
    selections = ["getAssistantAttachment"];
  } else if (name === "executionAssetUpload" && file === "mantis/web/src/execution/desktop-chat.ts") {
    selections = ["uploadAssistantAttachment"];
  } else {
    return;
  }
  if (!selections.length) {
    rejected.push(`${file}:${line} ${name} has no finite typed SDK operation`);
    return;
  }
  const key = JSON.stringify([file, name, selections]);
  typedRows.set(key, (typedRows.get(key) ?? 0) + 1);
}

const rows = new Map();
const rejected = [];
const observedNonOperationCalls = new Set();
function record(file, sink, verb, expression, route, line) {
  const confirmedChatTool = file === "chatbot/src/useChat.js" && sink === "api" &&
    verb === "POST" && expression === "/mcp";
  const operations = confirmedChatTool
    ? [...new Set([...findOperations(route, verb), ...findOperations("/execution/mcp", verb)])].sort()
    : findOperations(route, verb);
  const key = JSON.stringify([file, sink, verb, expression, operations]);
  rows.set(key, (rows.get(key) ?? 0) + 1);
  if (!operations.length) {
    const exception = JSON.stringify([file, sink, verb, expression]);
    if (!nonOperationCalls.has(exception) || observedNonOperationCalls.has(exception)) {
      rejected.push(`${file}:${line} ${sink} ${expression} has no execution operation or inventory explanation`);
    }
    observedNonOperationCalls.add(exception);
  } else if (operations.some(id => !generatedOperations.has(id))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has an operation without a generated Rust route`);
  }
  if ((file.startsWith("mantis/web/src/execution/") || file === "mantis/web/src/portal.ts") &&
      sink !== "teamPortalSignInHref") {
    rejected.push(`${file}:${line} ${sink} ${expression}`);
  }
  if (operations.includes("startTeamPortalSignIn") && sink !== "teamPortalSignInHref") {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the portal sign-in SDK link`);
  }
  if (file === "web/app/workbench.js" && operations.includes("startGongfengAuthorization") &&
      sink !== "mantisEntryGongfengHref") {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the authorization SDK link`);
  }
  if (operations.includes("getEmployeePhoto") && sink !== "employeePhotoHref") {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the generated avatar route`);
  }
  if (operations.some(id => id === "getTeamPortalConfig" || id === "getTeamPortalSession")) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use a generated team portal operation`);
  }
  if (operations.some(id => id === "invokeExecutionMcp" || id === "invokeTeamExecutionMcp") &&
      !confirmedChatTool) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the confirmed chat tool binding`);
  }
  if (operations.includes("streamRunBrowser") &&
      (file !== "chatbot/src/assistant-sdk.js" || sink !== "WebSocket" || rows.get(key) !== 1)) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the generated run browser stream`);
  }
  if (sdkEntryPages.has(file) && (sink === "fetch" || sink === "transport alias" || constructors.has(sink))) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the SDK entry bridge`);
  }
  if (file === "web/app.js" && (sink === "transport alias" || constructors.has(sink) || sink === "fetch")) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the SDK entry bridge`);
  }
  const debugEntryTransport = file === "web/app/legacy-execution-sdk.js" &&
    ((sink === "EventSource" && expression === "path") || (sink === "fetch" && expression === "target")) &&
    rows.get(key) === 1;
  const previewProbe = file === "web/app/runs.js" && sink === "fetch" && verb === "HEAD" &&
    expression === "httpsCandidate" && rows.get(key) === 1;
  if (file.startsWith("web/") && (constructors.has(sink) || ["fetch", "transport alias", "sendBeacon"].includes(sink)) &&
      !debugEntryTransport && !previewProbe) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use a generated SDK operation`);
  }
  if (file === "web/app/assets.js" && (sink === "transport alias" || sink === "fetch" ||
      constructors.has(sink) || sink === "executionResponse")) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the asset SDK bridge`);
  }
  if (file === "web/app/assets.js" && ["skillFileResponse", "mantisEntryDownloadHref"].includes(sink) &&
      (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has no generated SDK operation`);
  }
  if (boundViews.has(file) && (sink === "transport alias" || sink === "fetch" || constructors.has(sink))) {
    rejected.push(`${file}:${line} ${sink} ${expression}`);
  }
  const workspaceView = workspaceSources.has(file);
  const workspaceBound = workspaceView && workspaceWrappers.has(sink);
  if (workspaceView && (sink === "transport alias" || constructors.has(sink) || sink === "fetch" ||
      sink === "executionResponse" || sink === "executionFetch")) {
    rejected.push(`${file}:${line} ${sink} ${expression}`);
  }
  if (workspaceBound && apiPath.test(route) &&
      (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has no generated SDK operation`);
  }
  const knowledgeView = knowledgeWrappers.has(file);
  const knowledgeCall = knowledgeWrappers.get(file) === sink;
  if (knowledgeView && (sink === "transport alias" || constructors.has(sink) || sink === "fetch" || sink === "executionResponse")) {
    rejected.push(`${file}:${line} ${sink} ${expression}`);
  }
  if (knowledgeCall && (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has no generated SDK operation`);
  }
  if (file.startsWith("chatbot/src/") && file !== "chatbot/src/attachment-files.js" &&
      (sink === "fetch" || sink === "executionFetch" || sink === "transport alias")) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use the Rust chat SDK`);
  }
  if (file === "chatbot/src/attachment-files.js" && (sink === "transport alias" || constructors.has(sink) ||
      (sink === "fetch" && (verb !== "GET" || expression !== "path" || rows.get(key) !== 1)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use a generated SDK operation`);
  }
  const boundLegacy = operations.some(id => boundLegacyOperations.has(id));
  const catalogPicker = sink === "fetchCatalog" && operations.length === 1 && operations[0] === "listIssueClarificationModels";
  const botEntryRequest = botEntryPages.has(file) && sink === "request";
  const diagnosticDownload = file === "chatbot/src/GenerationDiagnostics.jsx" && sink === "fetchDiagnosticDownload" &&
    operations.length === 1 && operations[0] === "getAssistantGenerationDiagnostics";
  const chatWrite = file.startsWith("chatbot/src/") && sink === "write";
  if (boundLegacy && ((!["api", "executionResponse"].includes(sink) && !catalogPicker && !botEntryRequest && !workspaceBound && !chatWrite && !knowledgeCall && !diagnosticDownload) ||
      operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use a generated SDK operation`);
  }
  if (botEntryRequest && apiPath.test(route) && (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has no generated SDK operation`);
  }
  const boundScheduleRoute = file === "web/app/sync-schedule.js" && /^\/api\/schedule-jobs(?:[/?#]|$)/.test(route);
  const boundAssetCall = file === "web/app/assets.js" && sink === "api";
  const dynamicSdkView = sdkCompatibilityViews.has(file) &&
    (!["web/app/issue-bulk-delete.js", "web/app/issue-drawer.js", "web/app/runs.js"].includes(file) || verb === "DELETE");
  if (file === "web/app/runs.js" && sink === "executionResponse" &&
      (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} must use a generated SDK operation`);
  }
  if ((fullyBoundViews.has(file) || boundScheduleRoute || boundAssetCall || dynamicSdkView) && ["api", "executionResponse"].includes(sink) &&
      (!operations.length || operations.some(id => !generatedOperations.has(id)))) {
    rejected.push(`${file}:${line} ${sink} ${expression} has no generated SDK operation`);
  }
}

for (const file of [...new Set(files)].sort()) {
  const webSource = file.startsWith("mantis/web/src/") ? webProgram.getSourceFile(join(root, file)) : undefined;
  const text = webSource?.text ?? await readFile(join(root, file), "utf8");
  if (file.endsWith(".html")) {
    for (const match of text.matchAll(/\b(href|src|action)=(["'])(.*?)\2/g)) {
      if (apiPath.test(match[3])) record(file, match[1], "GET", match[3], match[3], 1);
    }
    continue;
  }
  const source = webSource ?? ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
  function register(node, sink, verb, routeNode) {
    for (const route of new Set(routeAlternatives(routeNode, resolvePathVariables.has(file)))) {
      record(file, sink, verb, route || printed(routeNode, source) || "(dynamic)", route ?? "",
        source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
    }
  }
  function visit(node) {
    if (ts.isNewExpression(node) && constructors.has(member(node.expression))) {
      const transport = member(node.expression);
      const address = node.arguments?.[0];
      if (transport === "WebSocket" && file === "chatbot/src/assistant-sdk.js" &&
          printed(address, source) === "binding.runBrowserStreamHref(chatAPIBase, runId)") {
        record(file, transport, "GET", "/api/runs/{}/browser/stream", "/api/runs/{}/browser/stream",
          source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (transport === "EventSource" && file === "chatbot/src/assistant-sdk.js" &&
          address && ts.isIdentifier(address) &&
          printed(constInitializer(address), source) === "wasm.assistantGenerationHref(chatAPIBase, sessionId)") {
        record(file, transport, "GET", "/api/assistant/sessions/{}/generation?stream=1", "/api/assistant/sessions/{}/generation",
          source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else {
        if (file === "chatbot/src/assistant-sdk.js" && ["WebSocket", "EventSource"].includes(transport)) {
          rejected.push(`${file}: ${transport} address must come from Rust`);
        }
        register(node, transport, transport === "WebSocket" ? "GET" : verbFor(node.arguments?.[1], source), address);
      }
    } else if (ts.isCallExpression(node)) {
      const name = member(node.expression);
      if (webSource) collectWebCall(file, source, node, name);
      const path = node.arguments[0];
      const route = symbolicPath(path);
      const receiver = ts.isPropertyAccessExpression(node.expression) || ts.isElementAccessExpression(node.expression)
        ? printed(node.expression.expression, source) : "";
      if (name === "teamPortalSignInHref" && file === "mantis/web/src/portal.ts") {
        const address = "/api/mantis-portal/sso/start";
        record(file, name, "GET", address, address, source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (name === "mantisEntryGongfengHref" && file === "web/app/workbench.js") {
        record(file, name, "GET", "/api/auth/gongfeng/start", "/api/auth/gongfeng/start",
          source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (name === "mantisEntryEvents" && file === "web/app/runs.js") {
        const address = path && ts.isStringLiteralLike(path) && ({run: "/api/runs/{}/stream", evaluation: "/api/runs/{}/eval/stream"})[path.text];
        if (!address) throw new Error("Unknown SDK run stream");
        record(file, name, "GET", address, address, source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (chatFileBindings.has(name) && ["chatbot/src/attachment-files.js", "chatbot/src/RichContent.jsx"].includes(file)) {
        const address = chatFileBindings.get(name);
        record(file, name, "GET", address, address, source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (name === "employeePhotoHref" && ["chatbot/src/assistant-sdk.js", "web/app/legacy-execution-sdk.js"].includes(file)) {
        record(file, name, "GET", "/api/auth/photo/{}/{}", "/api/auth/photo/{}/{}",
          source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      } else if (file.startsWith("chatbot/src/") && ts.isIdentifier(node.expression) && name === "write") {
        const method = node.arguments[2];
        register(node, name, !method ? "POST" : ts.isStringLiteralLike(method) ? method.text.toUpperCase() : "?", path);
      } else if (workspaceSources.has(file) && workspaceWrappers.has(name) && apiPath.test(route)) {
        const method = node.arguments[1];
        const verb = method && ts.isStringLiteralLike(method) ? method.text.toUpperCase() : verbFor(method, source);
        register(node, name, verb, path);
      } else if (requestFunctions.has(name) && (node.arguments.length || name === "openEventStream")) {
        const options = node.arguments[1];
        let verb = name === "sendBeacon" ? "POST" : verbFor(options, source);
        if (name === "fetchDiagnosticDownload") verb = "GET";
        if (name === "request" && botEntryPages.has(file) && options) {
          verb = file === "web/bot-bind.js" ? "POST" : ts.isStringLiteralLike(options) ? options.text.toUpperCase() : "?";
        }
        register(node, name, verb, path);
      } else if ((httpMethods.has(name) && (apiPath.test(route) || /(?:^|\.)http(?:\b|\[)/.test(receiver))) ||
          (["createHttpClient", "createMantisClient"].includes(name) && file.startsWith("mantis/web/src/execution/"))) {
        register(node, name, methods.includes(name) ? name.toUpperCase() : verbFor(node.arguments[1], source), path);
      } else if (apiPath.test(route) && ["open", "assign", "replace", "setAttribute"].includes(name)) {
        register(node, name, "GET", path);
      }
    } else if (ts.isJsxAttribute(node) && ts.isIdentifier(node.name) &&
        ["href", "src", "action", "enterpriseHref"].includes(node.name.text) && node.initializer) {
      const value = ts.isJsxExpression(node.initializer) ? node.initializer.expression : node.initializer;
      for (const route of new Set(routeAlternatives(value, true))) {
        if (apiPath.test(route?.split(/[?#]/, 1)[0])) record(file, node.name.text, "GET", route, route,
          source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
      }
    } else if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.EqualsToken &&
        ["href", "src", "action"].includes(member(node.left)) && apiPath.test(symbolicPath(node.right))) {
      register(node, member(node.left), "GET", node.right);
    } else if (file === "web/app/workbench.js" &&
        (ts.isTemplateExpression(node) || ts.isStringLiteralLike(node))) {
      const link = /\bhref\s*=\s*(["'])(\/api\/auth\/gongfeng\/start(?:\?[^"']*)?)\1/.exec(symbolicPath(node));
      if (link) record(file, "href", "GET", link[2], link[2],
        source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1);
    } else if (ts.isVariableDeclaration(node) && node.initializer &&
        (ts.isIdentifier(node.initializer) || ts.isPropertyAccessExpression(node.initializer) || ts.isElementAccessExpression(node.initializer)) &&
        ["fetch", "executionFetch", ...constructors].includes(member(node.initializer))) {
      register(node, "transport alias", "?", node.initializer);
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
}

const entries = [...rows].sort(([a], [b]) => a < b ? -1 : a === b ? 0 : 1);
const coveredOperations = new Set([...generatedIds, ...entries.flatMap(([key]) => JSON.parse(key)[4])]);
// The callback is navigated by the identity provider, so it has a contract
// but no user-invoked SDK request.
coveredOperations.add("finishTeamPortalSignIn");
const byOperation = ([left], [right]) => left < right ? -1 : left === right ? 0 : 1;
const coveredRoutes = Object.entries(spec.paths).flatMap(([route, item]) => methods
  .filter(method => coveredOperations.has(item[method]?.operationId))
  .map(method => ({ route, item, method, operation: item[method] })));
const contracts = coveredRoutes.map(({ route, method, operation }) => classifyOperation(route, method, operation))
  .sort(byOperation);
const transportContracts = coveredRoutes.flatMap(({ item, operation }) => describeTransport(item, operation))
  .sort(byOperation);
for (const key of nonOperationCalls.keys()) {
  if (!observedNonOperationCalls.has(key)) rejected.push(`Unused transport inventory explanation: ${key}`);
}
const typedWebCalls = [...typedRows].sort(byOperation).map(([key, count]) => [...JSON.parse(key), count]);
const typedSelectors = new Set(typedWebCalls.flatMap(([, , selectors]) => selectors));
const sdkBindings = rejected.length ? { typed: [], legacy: [] } : await resolveSDKOperations(typedSelectors);
const inventory = {
  schema: ["file", "sink", "method", "route-or-expression", "OpenAPI operations", "count"],
  contractSchema: ["operation", "method and route", "request MIME", "successful response MIME", "security", "session update"],
  transportContractSchema: ["operation", "request MIME", "parameters [location, name, required]", "responses [status, MIME, headers]"],
  typedWebCallSchema: ["file", "SDK function", "SDK operation selectors", "count"],
  typedOperationBindingSchema: ["SDK operation selector", "OpenAPI operations"],
  generatedRustOperations: generatedIds,
  contracts,
  transportContracts,
  calls: entries.map(([key, count]) => [...JSON.parse(key), count]),
  typedWebCalls,
  typedOperationBindings: sdkBindings.typed,
  legacyCompatibilityOperations: sdkBindings.legacy,
  nonOperationCalls: [...nonOperationCalls].map(([key, explanation]) => [...JSON.parse(key), explanation]),
};
const rowSections = new Set(["contracts", "transportContracts", "calls", "typedWebCalls", "typedOperationBindings", "nonOperationCalls"]);
const serialize = value => "{\n" + Object.entries(value).map(([section, entries]) => {
  const body = rowSections.has(section)
    ? "[\n" + entries.map(row => "    " + JSON.stringify(row)).join(",\n") + "\n  ]"
    : JSON.stringify(entries);
  return `  "${section}": ${body}`;
}).join(",\n") + "\n}\n";
if (rejected.length) {
  console.error("Execution SDK required for these frontend calls:\n" + rejected.join("\n"));
  process.exitCode = 1;
} else if (process.argv.includes("--write")) {
  await writeFile(manifest, serialize(inventory));
} else {
  const baseline = await readFile(manifest, "utf8");
  if (baseline !== serialize(inventory)) {
    const previous = JSON.parse(baseline);
    const old = new Map(previous.calls.map(row => [JSON.stringify(row.slice(0, -1)), row.at(-1)]));
    const changed = entries.filter(([key, count]) => old.get(key) !== count)
      .map(([key, count]) => `${key} ×${count}`);
    const beforeTyped = new Set((previous.typedWebCalls ?? []).map(row => JSON.stringify(row)));
    const afterTyped = new Set(inventory.typedWebCalls.map(row => JSON.stringify(row)));
    for (const key of new Set([...beforeTyped, ...afterTyped])) {
      if (beforeTyped.has(key) !== afterTyped.has(key)) changed.push(`typedWebCalls: ${key}`);
    }
    for (const key of ["contracts", "transportContracts", "typedOperationBindings"]) {
      const before = new Map((previous[key] ?? []).map(row => [row[0], JSON.stringify(row)]));
      const after = new Map(inventory[key].map(row => [row[0], JSON.stringify(row)]));
      for (const operation of new Set([...before.keys(), ...after.keys()])) {
        if (before.get(operation) !== after.get(operation)) changed.push(`${key}: ${operation}`);
      }
    }
    console.error("Execution frontend inventory changed. Review the route and SDK binding before refreshing the inventory.\n" +
      changed.slice(0, 30).join("\n"));
    process.exitCode = 1;
  }
}
if (!process.exitCode) {
  console.log(`Execution frontend inventory: ${inventory.calls.length} route call patterns, ${inventory.typedWebCalls.length} typed Web call patterns, ${typedSelectors.size} resolved selectors, ${generatedIds.length} generated Rust operations`);
}
