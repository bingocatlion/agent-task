// SPDX-License-Identifier: GPL-3.0-only
import { readFile, writeFile } from "node:fs/promises";
import { load } from "js-yaml";

const specFile = new URL("../../../docs/api/openapi.yaml", import.meta.url);
const outputFile = new URL("../../../sdk/rust/src/execution_routes.rs", import.meta.url);
const spec = load(await readFile(specFile, "utf8"));

const supported = new Set([
  "interactWithRunBrowser", "invokeExecutionMcp", "invokeTeamExecutionMcp", "streamRunBrowser",
  "getTeamPortalConfig", "getTeamPortalSession", "getEmployeePhoto", "startTeamPortalSignIn",
  "listPlatformGitHTTPHosts", "createPlatformGitHTTPHost", "deletePlatformGitHTTPHost",
  "listPlatformGitHTTPSHosts", "createPlatformGitHTTPSHost", "previewPlatformGitHTTPSHost",
  "updatePlatformGitHTTPSHost", "deletePlatformGitHTTPSHost",
  "listPlatformGitSSHHosts", "createPlatformGitSSHHost", "previewPlatformGitSSHHost",
  "updatePlatformGitSSHHost", "deletePlatformGitSSHHost", "deleteStoredPlatformGitSSHHost",
  "scheduleJobExecutionDashboard",
  "listNativeProjectSchedules", "saveNativeProjectSchedule", "listNativeProjectScheduleOccurrences",
  "createInsightSource", "getWorkflowExecutorRequirements", "listInsightSources", "listWorkflowMetrics",
  "revokeInsightSource", "saveWorkflowTemplateAgent",
  "cancelBotDraft", "claimBotUserBinding", "confirmBotDraft", "confirmBotInteraction", "confirmNotificationBotTenant",
  "confirmNotificationDelivery", "getBotDraft", "getNotificationBotTenant", "inspectBotInteractions",
  "listBotUserBindings", "listNotificationDeliveries", "listPendingBotInteractions", "botUserBindingStatus",
  "previewNotification", "pushResendBotInteraction", "resendBotInteraction", "retryNotificationDelivery",
  "revokeBotUserBinding", "testNotificationBot", "verifyBotPushTarget",
  "createExternalIssue", "createSyncConfig", "getSyncConfig", "importTAPDIssue", "listSyncLogs", "resyncTAPDIssue",
  "attachIssueClarify", "cancelIssueClarify", "chatClarifyIssue", "listIssueClarificationModels", "saveIssueClarification",
  "cloneAgent", "getAgent", "getAgentRevision", "getTask", "listExecutorModels", "listTasks",
  "createScheduleJob", "listSharedScheduleTasks", "listSharedScheduleVersions", "publishSharedScheduleVersion",
  "getSkillhubSkill", "getSkillhubSkillEvaluation", "installSkillhubSkill", "listSkillhubCategories",
  "listSkillhubSkillFiles", "listSkillhubSkillVersions", "listSkillhubSkills", "previewSkillhubSkillFile", "updateSkillhubSkill",
  "adjustEvolutionTraffic", "approveEvolutionProposal", "compareEvolutionReplay", "createEvolutionFeedback",
  "createEvolutionProposal", "diagnoseEvolution", "dismissEvolutionFinding", "generateEvolutionSOPAssertions",
  "getEvolutionAssetVersions", "getEvolutionFindingRuns", "getEvolutionProposal", "getEvolutionSOP",
  "getRunAssetPins", "listEvolutionFindings", "listEvolutionPolicies", "listEvolutionProposals",
  "listEvolutionSOPs", "listEvolutionSamples", "optimizeEvolutionSOP", "pinEvolutionSample",
  "putEvolutionPolicy", "rejectEvolutionProposal", "rejectEvolutionQueueItem", "resetEvolutionSOPBaseline",
  "rollbackEvolutionAsset", "snoozeEvolutionFinding", "startEvolutionQueueItem", "suggestEvolutionSOPAssertions",
  "unpinEvolutionSample", "updateEvolutionBudget", "updateEvolutionSOPAssertions", "updateEvolutionSOPDetection",
  "updateEvolutionSOPPolicy", "wakeEvolutionSOP",
  "listBusinessDomains", "saveBusinessDomain", "assignProjectBusinessDomain", "getProjectBusinessDomainHistory",
  "approveProjectJoinRequest", "createProjectJoinRequest", "createRepository", "deleteProject", "deleteRepository",
  "getRepository", "listGitHTTPHostChoices", "listGitHTTPSHostChoices", "listProjectJoinRequests", "listRepositories",
  "rejectProjectJoinRequest", "upsertRepository", "withdrawProjectJoinRequest",
  "checkKnowledgeConnectorDraft", "checkKnowledgeReferences", "getKnowledgeConnector", "getKnowledgeUsage",
  "checkLegacyKnowledge", "createLegacyKnowledgeSubmission", "deleteLegacyKnowledgeSubmission",
  "getLegacyKnowledgeDocument", "getLegacyKnowledgeSettings", "getLegacyKnowledgeSubmission", "listLegacyKnowledgeCandidates",
  "listLegacyKnowledgeSources", "listLegacyKnowledgeSubmissions", "publishLegacyKnowledgeSubmission",
  "rejectLegacyKnowledgeSubmission", "searchLegacyKnowledge", "updateLegacyKnowledgeSettings", "updateLegacyKnowledgeSubmission",
  "listKnowledgeConnectorSources", "listKnowledgeReferenceOptions", "listKnowledgeUsageEvents", "resetKnowledgeUsage",
  "authorizeKnowledgeConnector", "checkKnowledgeConnector", "clearPlatformPublicAddress", "configureGitHubAuthorization",
  "createKnowledgeConnector", "createNotificationBot", "createPlatformAccount", "deleteKnowledgeConnector", "deleteNotificationBot",
  "getGitHubAuthorizationStatus", "getGongfengAuthorizationStatus", "getPlatformPublicAddress", "getSyncStatus",
  "listKnowledgeConnectorTypes", "listKnowledgeConnectors", "listNotificationBots", "listNotificationBotSessions", "listPlatformAccounts",
  "pollGitHubDeviceGrant", "resetPlatformAccountPassword", "setPlatformPublicAddress", "startGitHubDeviceGrant",
  "startGongfengAuthorization", "startSync", "updateKnowledgeConnector", "updateNotificationBot", "updateSyncConfig",
  "createCollaborationSpace", "deleteScheduleJob", "getAnalytics", "getAssistantPreferences", "getBootstrap",
  "getEvolutionOverview", "listCollaborationSpaces", "listScheduleJobExecutions", "listScheduleJobs",
  "runScheduleJob", "setScheduleJobEnabled", "updateAssistantPreferences", "upsertScheduleJob",
  "deleteOwnGitHTTPCredential", "deleteOwnGitSSHKey", "listGitHubRepositories", "listOwnGitHTTPCredentials", "listOwnGitSSHKeys",
  "saveOwnGitHTTPCredential", "saveOwnGitSSHKey", "verifyDraftGitHubToken", "verifyOwnGitHTTPCredential", "verifyStoredGitHubToken",
  "createPersonalToken", "createProjectCredential", "deleteProjectCredential", "listPersonalTokens",
  "listPlatformAdmins", "listProjectCredentials", "listUsers", "revokePersonalToken",
  "setPlatformAdmin", "updateOwnCredentials", "updateProjectCredential",
  "createCustomMcpServer", "installMcpMarketItem", "listMcpMarket",
  "deleteMcpFile", "deleteSkillFile", "downloadMcpFile", "downloadSkillFile",
  "applyRunnerMaintenance", "deleteAgent", "deleteMcpServer", "deleteRule", "deleteSandbox", "deleteSkill",
  "getRunnerDefault", "getRunnerMaintenance", "issueRunnerBindCode", "listAgentRevisions", "listExecutors",
  "probeRunnerLoginModels", "saveRunnerLoginModels",
  "listMcpServers", "listRules", "listRunners", "listSkills", "removeRunner", "restoreAgentRevision",
  "setPlatformRunnerPrivilegedSandbox", "setPlatformRunnerRunLimit", "setRunnerDefault",
  "setRunnerPrivilegedSandbox", "setRunnerRunLimit", "setRunnerRuntime", "setRunnerSharedProjects",
  "testRunnerRuntime", "upsertAgent", "upsertMcpServer", "upsertRule", "upsertSandboxProfile", "upsertSkill",
  "cancelAssistantGeneration", "deleteAssistantSession", "forkAssistantSession", "getAssistantGeneration", "getAssistantGenerationDiagnostics",
  "getAssistantSession", "listAssistantModels", "listAssistantReferences", "listAssistantSessions", "markAssistantSessionRead",
  "getAssistantAttachment", "uploadAssistantAttachment",
  "putAssistantSession", "renameAssistantSession", "setAssistantSessionSandbox", "startAssistantGeneration",
  "getRunControl", "waitForRun",
  "approveRunNode", "cancelRun", "cloneWorkflow", "createProject", "declineRunRetry", "deleteRun", "deleteWorkflow", "dispatchRun", "downloadRunLogs",
  "archiveAssistantSession", "decideAssistantNativeApproval", "decideAssistantProposal", "editAssistantSession",
  "getAssistantCliInstallStatus", "probeApprovalReviewModels", "probeOwnCliModels", "startAssistantCliInstall",
  "getIssueRequirement", "listAssistantNativeApprovals", "listIssueConversations", "listIssueSops",
  "setAssistantSessionIssue", "setAssistantSessionKnowledge", "setIssueSops", "steerAssistantGeneration",
  "captureRunWorkspaceCheckpoint", "controlRunWorkspaceTerminal", "getRunWorkspaceCheckpointStatus", "getRunWorkspaceCommit", "getRunWorkspaceFile", "getRunWorkspacePreparation",
  "listRunWorkspaceGitHistory", "listRunWorkspaceTree", "prepareRunWorkspace", "recordRunWorkspaceUse",
  "releaseRunWorkspace", "restoreRunWorkspace", "searchRunWorkspace", "writeRunWorkspaceFile",
  "clearPlatformCodeBuddyKey", "createRunPreviewSession", "downloadRunPreview",
  "getPlatformCodeBuddyKey", "getRunPreview", "importMcpServers", "savePlatformCodeBuddyKey", "updateRunPreviewBackend",
  "getExecutionSession", "getExecutionSignupStatus", "getLocalSignInStatus", "localSignIn", "getProject", "getRun", "getRunArtifact", "getRunByDispatchKey", "getRunWorkspace", "getRunWorkspaceDiff", "getRunWorkspaceRestoreStatus", "getWorkflow", "getWorkflowRevision",
  "listAgents", "listProjects", "listRunLogs", "listRunTelemetry", "listRuns", "listSandboxProfiles", "listWorkflowRevisions", "listWorkflows",
  "listWorkflowTemplateAgents", "passFailedRunNode", "pauseRun", "publishWorkflow", "refreshPausedRunSOP", "registerExecutionAccount",
  "rejectRunNode", "restoreWorkflowRevision", "resumePausedRun", "retryRunNode", "sealRunDispatchKey", "signInExecutionWithPassword",
  "signOutExecution", "startRun", "streamRun", "uploadMcpFiles", "uploadSkillFiles", "upsertProject", "upsertWorkflow",
  "applyRunEval", "getRunEval", "listRunEvals", "startRunEval", "streamRunEval",
  "abandonIssueTaskDispatch", "closeIssue", "createIssue", "deleteIssue", "dispatchIssue", "exchangeExecutionCode", "getIssue",
  "listIssueRuns", "listIssues", "recoverIssueTaskDispatch", "reopenIssue", "upsertIssue",
]);
const operations = new Map();
for (const [path, item] of Object.entries(spec.paths)) {
  for (const method of ["get", "post", "delete", "put", "patch"]) {
    const id = item[method]?.operationId;
    if (!supported.has(id)) continue;
    if (operations.has(id)) throw new Error(`Duplicate execution operation ${id}`);
    const fileRoute = /^\/api\/(?:skills|mcp-servers)\/\{id\}\/files\/\{path\}$/.test(path);
    const executionMcpRoute = method === "post" && (path === "/mcp" || path === "/execution/mcp");
    if (!fileRoute && !executionMcpRoute && !/^\/api(?:\/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)?|\/\{(?:agentId|approvalId|artifactId|connectorType|credentialId|deliveryId|generationId|host|id|interactionId|issueId|jobId|key|kind|projectId|repositoryId|requestId|revisionId|rid|runId|runnerId|scheduleId|slug|spec|taskId|tokenId|username|workflowId)\})+$/.test(path)) {
      throw new Error(`Unsupported execution route ${path}`);
    }
    operations.set(id, { method: method.toUpperCase(), segments: path.slice(1).split("/") });
  }
}
const ids = [...supported].sort();
if (operations.size !== ids.length) {
  throw new Error(`Missing execution operations ${ids.filter(id => !operations.has(id)).join(", ")}`);
}
const variant = id => id[0].toUpperCase() + id.slice(1);
const lines = ids.map(id => {
  const { method, segments } = operations.get(id);
  return `            Self::${variant(id)} => ("${method}", &[${segments.map(JSON.stringify).join(", ")}]),`;
});
const generated = `// SPDX-License-Identifier: GPL-3.0-only
// Generated from docs/api/openapi.yaml by generate-execution.mjs.

#[derive(Clone, Copy)]
pub(crate) enum Operation {
${ids.map(id => `    ${variant(id)},`).join("\n")}
}

impl Operation {
    #[rustfmt::skip]
    pub(crate) fn route(self) -> (&'static str, &'static [&'static str]) {
        match self {
${lines.join("\n")}
        }
    }
}
`;
if (process.argv.includes("--check")) {
  if ((await readFile(outputFile, "utf8")) !== generated) throw new Error("Execution routes are out of date.");
} else {
  await writeFile(outputFile, generated);
}
