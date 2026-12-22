// SPDX-License-Identifier: GPL-3.0-only
//! Schema-derived operation routes for the execution workbench.

use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use url::Url;

pub mod access;
pub mod action_inbox;
pub mod admin;
mod asset_files;
pub mod assistant;
mod chat_interactions;
pub mod connections;
pub mod evolution;
mod git_hosts;
pub mod issues;
pub mod knowledge_legacy;
mod notifications;
pub mod operations;
pub mod project_catalog;
pub mod skillhub;
mod uploads;
pub mod workflow;
pub mod workspace;
use access::AccessCall;
use action_inbox::{RunActionInboxFilters, RunActionInboxItem};
use admin::AdminCall;
pub use asset_files::AssetFile;
use assistant::AssistantCall;
use chat_interactions::{BrowserInput, ReviewedMcpInput};
use connections::ConnectionsCall;
use evolution::EvolutionCall;
use issues::IssueCall;
use knowledge_legacy::LegacyKnowledgeCall;
use notifications::NotificationCall;
use operations::OperationsCall;
use project_catalog::ProjectCatalogCall;
use skillhub::SkillhubCall;
pub use uploads::{AssetFilesUpload, AssetUploadFile, ExecutionFileUpload, UploadAsset};
use workflow::WorkflowCall;
use workspace::WorkspaceCall;

#[derive(Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum WorkbenchCall {
    InteractWithRunBrowser {
        run_id: String,
        input: BrowserInput,
    },
    ExecuteReviewedChatTool {
        team_portal: bool,
        session_id: String,
        input: ReviewedMcpInput,
    },
    GetTeamPortalConfig,
    GetTeamPortalSession,
    IssuePortalConsoleSession {
        project_id: String,
        request_id: String,
    },
    ListPortalConsoleSessions {
        project_id: String,
        after: Option<String>,
    },
    RevokePortalConsoleSession {
        project_id: String,
        instance_id: String,
    },
    GetSignupStatus,
    GetSession {
        return_url: Option<String>,
    },
    PasswordSignIn {
        input: ExecutionPassword,
    },
    RegisterAccount {
        input: ExecutionPassword,
    },
    ExchangeCode {
        code: String,
    },
    SignOut,
    GetLocalSignInStatus,
    LocalSignIn,
    GetEmployeePhoto {
        size: u16,
        login_name: String,
    },
    ListProjects {
        scope: Option<String>,
    },
    GetProject {
        project_id: String,
    },
    CreateProject {
        input: ProjectInput,
    },
    UpdateProject {
        input: ProjectInput,
    },
    DeleteProject {
        project_id: String,
    },
    ProjectCatalog {
        call: ProjectCatalogCall,
    },
    LegacyKnowledge {
        call: LegacyKnowledgeCall,
    },
    Skillhub {
        call: SkillhubCall,
    },
    ListRuns {
        project_id: Option<String>,
        responsible: Option<String>,
    },
    ListRunActionInbox {
        project_id: String,
        #[serde(default)]
        filters: RunActionInboxFilters,
    },
    AcknowledgeRunFailure {
        item: RunActionInboxItem,
    },
    StartRun {
        input: StartRun,
    },
    GetRun {
        run_id: String,
    },
    RunLogs {
        run_id: String,
        filters: RunHistoryFilters,
    },
    RunTelemetry {
        run_id: String,
        filters: RunHistoryFilters,
        adapter: Option<String>,
        #[serde(default)]
        expanded: bool,
    },
    StreamRun {
        run_id: String,
        after: u64,
        logs_after: u64,
    },
    RunEvaluation {
        run_id: String,
        #[serde(flatten)]
        action: RunEvaluationAction,
    },
    DownloadAssetFile {
        file: AssetFile,
    },
    DeleteAssetFile {
        file: AssetFile,
    },
    RunPreview {
        run_id: String,
        view: RunPreviewView,
    },
    DownloadRunLogs {
        run_id: String,
    },
    GetRunArtifact {
        run_id: String,
        artifact_id: String,
        range: Option<ArtifactRange>,
    },
    GetRunControl {
        run_id: String,
    },
    WaitForRun {
        run_id: String,
        timeout_sec: Option<String>,
    },
    RunDecision {
        run_id: String,
        action: RunAction,
        input: Option<NodeDecision>,
        prefer_async: Option<bool>,
    },
    WorkspaceRestoreStatus {
        run_id: String,
    },
    Workspace {
        run_id: String,
        call: WorkspaceCall,
    },
    GetRunWorkspace {
        run_id: String,
    },
    GetRunWorkspaceDiff {
        run_id: String,
        path: Option<String>,
    },
    Workflow {
        call: WorkflowCall,
    },
    Issue {
        call: IssueCall,
    },
    Admin {
        call: AdminCall,
    },
    Access {
        call: AccessCall,
    },
    Operations {
        call: OperationsCall,
    },
    Evolution {
        call: EvolutionCall,
    },
    Connections {
        call: ConnectionsCall,
    },
    Notifications {
        call: NotificationCall,
    },
    Assistant {
        call: AssistantCall,
    },
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunHistoryFilters {
    pub after: Option<u64>,
    pub before: Option<u64>,
    pub limit: Option<u32>,
    pub node_id: Option<String>,
}

#[derive(Deserialize)]
pub struct ArtifactRange {
    start: u64,
    end: Option<u64>,
}

#[derive(Deserialize, Serialize)]
pub struct ExecutionPassword {
    pub login: String,
    pub password: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectInput {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<ProjectMember>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub members_version: Option<String>,
    // Older project payloads also carry workflow, repository and integration settings.
    #[serde(flatten)]
    pub settings: serde_json::Map<String, serde_json::Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectMember {
    pub user_id: i64,
    pub role: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartRun {
    pub workflow_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assignment: Option<RunnerAssignment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dispatch_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    knowledge_refs: Option<Vec<RunKnowledgeRef>>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RunnerAssignment {
    Auto,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct RunKnowledgeRef {
    #[serde(skip_serializing_if = "Option::is_none")]
    connector_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mcp_server_id: Option<String>,
    mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    sources: Option<Vec<String>>,
}

#[derive(Debug, Copy, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunAction {
    Approve,
    Reject,
    Pause,
    Resume,
    Cancel,
    Retry,
    DeclineRetry,
    Pass,
    RefreshSop,
    Delete,
}

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RunEvaluationAction {
    Get,
    List,
    Start {
        model: Option<String>,
    },
    Apply {
        eval_id: Option<String>,
        recommendation_ids: Vec<String>,
    },
    Stream,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeDecision {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected: Option<NodeDecisionExpectation>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeDecisionExpectation {
    pub status: String,
    pub attempt: i64,
    pub rework_count: i64,
}

pub const CHAT_SESSION_HEADER: &str = "x-agentflow-chat-session";

/// Prepare browser navigation to the team's sign-in provider through the portal.
pub fn team_portal_sign_in_url(base: &Url, destination: &str) -> Result<Url, Error> {
    Operation::StartTeamPortalSignIn
        .bind(base, None, Some(("return", destination)))
        .map(|(_, url)| url)
}

/// A request prepared by the SDK before a host attaches its own session.
pub struct ExecutionRequest {
    pub method: &'static str,
    pub url: Url,
    pub prefer_async: bool,
    pub no_store: bool,
    pub body: Option<String>,
    pub accept: &'static str,
    pub streaming: bool,
    pub range: Option<String>,
    pub chat_session: Option<String>,
    if_match: Option<String>,
}

impl ExecutionRequest {
    pub fn operation_headers(&self) -> impl Iterator<Item = (&'static str, &str)> {
        [
            (CHAT_SESSION_HEADER, self.chat_session.as_deref()),
            ("If-Match", self.if_match.as_deref()),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.map(|value| (name, value)))
    }
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RunPreviewView {
    Get,
    CreateSession { backend_url: Option<String> },
    UpdateBackend { backend_url: String },
    Download { range: Option<ArtifactRange> },
}

impl ArtifactRange {
    fn header(&self) -> Result<String, Error> {
        if self.end.is_some_and(|end| end < self.start) {
            return Err(Error::Configuration("invalid download byte range"));
        }
        Ok(format!(
            "bytes={}-{}",
            self.start,
            self.end.map(|end| end.to_string()).unwrap_or_default()
        ))
    }
}

impl WorkbenchCall {
    /// Resolve the operation below the configured deployment prefix.
    pub fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, id, query, body, prefer_async) = match self {
            Self::InteractWithRunBrowser { run_id, input } => {
                return chat_interactions::browser_request(base, run_id, input);
            }
            Self::ExecuteReviewedChatTool {
                team_portal,
                session_id,
                input,
            } => {
                return chat_interactions::reviewed_mcp_request(
                    base,
                    *team_portal,
                    session_id,
                    input,
                );
            }
            Self::Workflow { call } => return call.request(base),
            Self::Workspace { run_id, call } => return call.request(base, run_id),
            Self::Issue { call } => return call.request(base),
            Self::ProjectCatalog { call } => return call.request(base),
            Self::Skillhub { call } => return call.request(base),
            Self::RunEvaluation { run_id, action } => {
                let (operation, body) = match action {
                    RunEvaluationAction::Get => (Operation::GetRunEval, None),
                    RunEvaluationAction::List => (Operation::ListRunEvals, None),
                    RunEvaluationAction::Start { model } => (
                        Operation::StartRunEval,
                        model.as_ref().map(|model| serde_json::json!({ "model": model }).to_string()),
                    ),
                    RunEvaluationAction::Apply { eval_id, recommendation_ids } => (
                        Operation::ApplyRunEval,
                        Some(serde_json::json!({ "evalId": eval_id, "recommendationIds": recommendation_ids }).to_string()),
                    ),
                    RunEvaluationAction::Stream => {
                        return read_request(Operation::StreamRunEval, base, &[run_id], "text/event-stream", true);
                    }
                };
                let mut request =
                    read_request(operation, base, &[run_id], "application/json", false)?;
                request.body = body;
                return Ok(request);
            }
            Self::Assistant { call } => return call.request(base),
            Self::Admin { call } => return call.request(base),
            Self::Access { call } => return call.request(base),
            Self::Operations { call } => return call.request(base),
            Self::Evolution { call } => return call.request(base),
            Self::Connections { call } => return call.request(base),
            Self::LegacyKnowledge { call } => return call.request(base),
            Self::Notifications { call } => return call.request(base),
            Self::DownloadAssetFile { file } => return file.request(base, true),
            Self::DeleteAssetFile { file } => return file.request(base, false),
            Self::RunLogs { run_id, filters }
            | Self::RunTelemetry {
                run_id, filters, ..
            } => {
                let operation = if matches!(self, Self::RunLogs { .. }) {
                    Operation::ListRunLogs
                } else {
                    Operation::ListRunTelemetry
                };
                let mut request =
                    read_request(operation, base, &[run_id], "application/json", false)?;
                let mut query = request.url.query_pairs_mut();
                for (name, value) in [
                    ("after", filters.after),
                    ("before", filters.before),
                    ("limit", filters.limit.map(u64::from)),
                ] {
                    if let Some(value) = value {
                        query.append_pair(name, &value.to_string());
                    }
                }
                if let Some(node) = filters.node_id.as_deref() {
                    query.append_pair("nodeId", node);
                }
                if let Self::RunTelemetry {
                    adapter, expanded, ..
                } = self
                {
                    if let Some(adapter) = adapter {
                        query.append_pair("adapter", adapter);
                    }
                    if *expanded {
                        query.append_pair("expanded", "true");
                    }
                }
                drop(query);
                return Ok(request);
            }
            Self::StreamRun {
                run_id,
                after,
                logs_after,
            } => {
                let mut request = read_request(
                    Operation::StreamRun,
                    base,
                    &[run_id],
                    "text/event-stream",
                    true,
                )?;
                request
                    .url
                    .query_pairs_mut()
                    .append_pair("after", &after.to_string())
                    .append_pair("logsAfter", &logs_after.to_string());
                return Ok(request);
            }
            Self::RunPreview { run_id, view } => {
                let (operation, body) = match view {
                    RunPreviewView::Get => (Operation::GetRunPreview, None),
                    RunPreviewView::CreateSession { backend_url } => (
                        Operation::CreateRunPreviewSession,
                        Some(match backend_url {
                            Some(url) => encode_body(&serde_json::json!({"backendUrl": url}))?,
                            None => "{}".into(),
                        }),
                    ),
                    RunPreviewView::UpdateBackend { backend_url } => (
                        Operation::UpdateRunPreviewBackend,
                        Some(encode_body(
                            &serde_json::json!({"backendUrl": backend_url}),
                        )?),
                    ),
                    RunPreviewView::Download { range } => {
                        let mut request = read_request(
                            Operation::DownloadRunPreview,
                            base,
                            &[run_id],
                            "application/zip",
                            true,
                        )?;
                        request.range = range.as_ref().map(ArtifactRange::header).transpose()?;
                        return Ok(request);
                    }
                };
                let mut request =
                    read_request(operation, base, &[run_id], "application/json", false)?;
                request.body = body;
                return Ok(request);
            }
            Self::DownloadRunLogs { run_id } => {
                return read_request(
                    Operation::DownloadRunLogs,
                    base,
                    &[run_id],
                    "text/plain",
                    true,
                );
            }
            Self::GetRunArtifact {
                run_id,
                artifact_id,
                range,
            } => {
                let mut request = read_request(
                    Operation::GetRunArtifact,
                    base,
                    &[run_id, artifact_id],
                    "*/*",
                    true,
                )?;
                request.range = range.as_ref().map(ArtifactRange::header).transpose()?;
                return Ok(request);
            }
            Self::GetTeamPortalConfig => (Operation::GetTeamPortalConfig, None, None, None, false),
            Self::GetTeamPortalSession => {
                (Operation::GetTeamPortalSession, None, None, None, false)
            }
            Self::IssuePortalConsoleSession {
                project_id,
                request_id,
            } => (
                Operation::IssuePortalConsoleSession,
                Some(project_id.as_str()),
                None,
                Some(encode_body(&serde_json::json!({"request_id": request_id}))?),
                false,
            ),
            Self::ListPortalConsoleSessions { project_id, after } => (
                Operation::ListPortalConsoleSessions,
                Some(project_id.as_str()),
                None,
                Some(encode_body(&after.as_ref().map_or_else(
                    || serde_json::json!({}),
                    |cursor| serde_json::json!({"after": cursor}),
                ))?),
                false,
            ),
            Self::RevokePortalConsoleSession {
                project_id,
                instance_id,
            } => (
                Operation::RevokePortalConsoleSession,
                Some(project_id.as_str()),
                None,
                Some(encode_body(
                    &serde_json::json!({"instance_id": instance_id}),
                )?),
                false,
            ),
            Self::GetSignupStatus => (Operation::GetExecutionSignupStatus, None, None, None, false),
            Self::GetSession { return_url } => (
                Operation::GetExecutionSession,
                None,
                return_url.as_deref().map(|url| ("return_url", url)),
                None,
                false,
            ),
            Self::PasswordSignIn { input } | Self::RegisterAccount { input } => (
                if matches!(self, Self::RegisterAccount { .. }) {
                    Operation::RegisterExecutionAccount
                } else {
                    Operation::SignInExecutionWithPassword
                },
                None,
                None,
                Some(encode_body(input)?),
                false,
            ),
            Self::SignOut => (Operation::SignOutExecution, None, None, None, false),
            Self::GetLocalSignInStatus => {
                (Operation::GetLocalSignInStatus, None, None, None, false)
            }
            Self::LocalSignIn => (Operation::LocalSignIn, None, None, None, false),
            Self::ExchangeCode { code } => (
                Operation::ExchangeExecutionCode,
                None,
                None,
                Some(serde_json::json!({ "code": code }).to_string()),
                false,
            ),
            Self::GetEmployeePhoto { size, login_name } => {
                if !matches!(size, 48 | 100 | 150 | 500) || login_name.trim().is_empty() {
                    return Err(Error::Configuration("invalid execution avatar"));
                }
                let filename = format!("{login_name}.png");
                return read_request(
                    Operation::GetEmployeePhoto,
                    base,
                    &[&size.to_string(), &filename],
                    "image/*",
                    true,
                );
            }
            Self::ListProjects { scope } => (
                Operation::ListProjects,
                None,
                scope.as_deref().map(|scope| ("scope", scope)),
                None,
                false,
            ),
            Self::GetProject { project_id } => (
                Operation::GetProject,
                Some(project_id.as_str()),
                None,
                None,
                false,
            ),
            Self::DeleteProject { project_id } => (
                Operation::DeleteProject,
                Some(project_id.as_str()),
                None,
                None,
                false,
            ),
            Self::CreateProject { input } | Self::UpdateProject { input } => (
                if matches!(self, Self::CreateProject { .. }) {
                    Operation::CreateProject
                } else {
                    Operation::UpsertProject
                },
                None,
                None,
                Some(encode_body(input)?),
                false,
            ),
            Self::ListRuns {
                project_id,
                responsible,
            } => {
                let mut request =
                    read_request(Operation::ListRuns, base, &[], "application/json", false)?;
                if let Some(project_id) = project_id {
                    request
                        .url
                        .query_pairs_mut()
                        .append_pair("projectId", project_id);
                }
                if let Some(responsible) = responsible {
                    request
                        .url
                        .query_pairs_mut()
                        .append_pair("responsible", responsible);
                }
                return Ok(request);
            }
            Self::ListRunActionInbox {
                project_id,
                filters,
            } => {
                return action_inbox::inbox_request(base, project_id, filters);
            }
            Self::AcknowledgeRunFailure { item } => {
                return action_inbox::acknowledgement_request(base, item);
            }
            Self::StartRun { input } => (
                Operation::StartRun,
                None,
                None,
                Some(encode_body(input)?),
                false,
            ),
            Self::GetRun { run_id } => {
                (Operation::GetRun, Some(run_id.as_str()), None, None, false)
            }
            Self::WorkspaceRestoreStatus { run_id } => (
                Operation::GetRunWorkspaceRestoreStatus,
                Some(run_id.as_str()),
                None,
                None,
                false,
            ),
            Self::GetRunWorkspace { run_id } => (
                Operation::GetRunWorkspace,
                Some(run_id.as_str()),
                None,
                None,
                false,
            ),
            Self::GetRunWorkspaceDiff { run_id, path } => (
                Operation::GetRunWorkspaceDiff,
                Some(run_id.as_str()),
                path.as_deref().map(|path| ("path", path)),
                None,
                false,
            ),
            Self::GetRunControl { run_id } => (
                Operation::GetRunControl,
                Some(run_id.as_str()),
                None,
                None,
                false,
            ),
            Self::WaitForRun {
                run_id,
                timeout_sec,
            } => (
                Operation::WaitForRun,
                Some(run_id.as_str()),
                timeout_sec.as_deref().map(|value| ("timeoutSec", value)),
                None,
                false,
            ),
            Self::RunDecision {
                run_id,
                action,
                input,
                prefer_async,
            } => {
                let operation = match action {
                    RunAction::Approve => Operation::ApproveRunNode,
                    RunAction::Reject => Operation::RejectRunNode,
                    RunAction::Pause => Operation::PauseRun,
                    RunAction::Resume => Operation::ResumePausedRun,
                    RunAction::Cancel => Operation::CancelRun,
                    RunAction::Retry => Operation::RetryRunNode,
                    RunAction::DeclineRetry => Operation::DeclineRunRetry,
                    RunAction::Pass => Operation::PassFailedRunNode,
                    RunAction::RefreshSop => Operation::RefreshPausedRunSOP,
                    RunAction::Delete => Operation::DeleteRun,
                };
                let body = match action {
                    RunAction::Delete => None,
                    _ => input.as_ref().map(encode_body).transpose()?,
                };
                let prefer = matches!(action, RunAction::Resume | RunAction::Retry)
                    && prefer_async.unwrap_or(true);
                (operation, Some(run_id.as_str()), None, body, prefer)
            }
        };
        let (method, url) = operation.bind(base, id, query)?;
        Ok(ExecutionRequest {
            method,
            url,
            body,
            prefer_async,
            no_store: matches!(
                self,
                Self::GetTeamPortalConfig
                    | Self::GetTeamPortalSession
                    | Self::IssuePortalConsoleSession { .. }
                    | Self::ListPortalConsoleSessions { .. }
                    | Self::RevokePortalConsoleSession { .. }
            ),
            accept: "application/json",
            streaming: false,
            range: None,
            chat_session: None,
            if_match: None,
        })
    }
}

fn read_request(
    operation: Operation,
    base: &Url,
    resources: &[&str],
    accept: &'static str,
    streaming: bool,
) -> Result<ExecutionRequest, Error> {
    let (method, url) = operation.bind_resources(base, resources.iter().copied())?;
    Ok(ExecutionRequest {
        method,
        url,
        accept,
        streaming,
        prefer_async: false,
        no_store: false,
        body: None,
        range: None,
        chat_session: None,
        if_match: None,
    })
}

fn encode_body<T: Serialize>(input: &T) -> Result<String, Error> {
    serde_json::to_string(input).map_err(|_| Error::Configuration("invalid execution request body"))
}

impl Operation {
    pub(crate) fn bind(
        self,
        base: &Url,
        resource: Option<&str>,
        query: Option<(&str, &str)>,
    ) -> Result<(&'static str, Url), Error> {
        let (method, mut url) = self.bind_resources(base, resource.into_iter())?;
        if let Some((name, value)) = query.filter(|(_, value)| !value.is_empty()) {
            url.query_pairs_mut().append_pair(name, value);
        }
        Ok((method, url))
    }

    fn bind_resources<'a>(
        self,
        base: &Url,
        mut resources: impl Iterator<Item = &'a str>,
    ) -> Result<(&'static str, Url), Error> {
        let (method, template) = self.route();
        let mut url = base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| Error::Configuration("invalid execution base URL"))?;
            path.pop_if_empty();
            for segment in template {
                if *segment == "{path}" {
                    let filename = resources
                        .next()
                        .ok_or(Error::Configuration("missing execution file path"))?;
                    // A catch-all file route uses one escaped URL segment per folder or filename.
                    if filename.contains(['\\', ':']) || filename.chars().any(char::is_control) {
                        return Err(Error::Configuration("invalid execution file path"));
                    }
                    for part in filename.split('/') {
                        if part.trim().is_empty() || matches!(part.trim(), "." | "..") {
                            return Err(Error::Configuration("invalid execution file path"));
                        }
                        path.push(part);
                    }
                    continue;
                }
                let value = if segment.starts_with('{') {
                    resources
                        .next()
                        .filter(|value| !value.trim().is_empty() && !matches!(*value, "." | ".."))
                        .ok_or(Error::Configuration("invalid execution resource ID"))?
                } else {
                    segment
                };
                path.push(value);
            }
        }
        Ok((method, url))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(input: &str) -> ExecutionRequest {
        serde_json::from_str::<WorkbenchCall>(input)
            .unwrap()
            .request(&Url::parse("https://workbench.example/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn avatar_keeps_deployment_prefix_and_binary_transport() {
        let compiled =
            request(r#"{"operation":"getEmployeePhoto","size":150,"loginName":"dev-team.qa"}"#);
        assert_eq!(
            compiled.url.path(),
            "/team/mantis/api/auth/photo/150/dev-team.qa.png"
        );
        assert_eq!(compiled.method, "GET");
        assert_eq!(compiled.accept, "image/*");
        assert!(compiled.streaming && compiled.body.is_none());
        let invalid: WorkbenchCall =
            serde_json::from_str(r#"{"operation":"getEmployeePhoto","size":60,"loginName":"qa"}"#)
                .unwrap();
        assert!(
            invalid
                .request(&Url::parse("https://workbench.example").unwrap())
                .is_err()
        );
    }

    #[test]
    fn preserves_the_notification_confirmation_generation_and_idempotency_key() {
        let call = request(
            r#"{"operation":"notifications","call":{"action":"deliveryAction","kind":"confirm","deliveryId":"delivery-1","projectId":"project-1","requestId":"same-key","expectedGeneration":"0"}}"#,
        );
        assert_eq!(call.method, "POST");
        assert_eq!(
            call.url.path(),
            "/team/mantis/api/notification-deliveries/delivery-1/confirm"
        );
        assert_eq!(
            call.url.query(),
            Some("projectId=project-1&requestId=same-key&expectedGeneration=0")
        );
        assert!(call.body.is_none());
    }

    #[test]
    fn preserves_unset_and_default_repositories_and_keeps_binding_tokens_out_of_urls() {
        let call = request(
            r#"{"operation":"notifications","call":{"action":"confirmDraft","id":"draft-1","input":{"choices":[{"index":0,"workflowId":"a","repositoryId":"","start":false},{"index":1,"workflowId":"b","start":true}]}}}"#,
        );
        assert_eq!(
            call.url.path(),
            "/team/mantis/api/bot-drafts/draft-1/confirm"
        );
        let body: serde_json::Value = serde_json::from_str(&call.body.unwrap()).unwrap();
        assert_eq!(body["choices"][0]["repositoryId"], "");
        assert_eq!(body["choices"][0]["start"], false);
        assert!(body["choices"][1].get("repositoryId").is_none());

        let binding = request(
            r#"{"operation":"notifications","call":{"action":"claimBinding","token":"fixture-only"}}"#,
        );
        assert_eq!(binding.url.path(), "/team/mantis/api/bot-bindings/claim");
        assert!(binding.url.query().is_none());
        assert_eq!(binding.body.as_deref(), Some(r#"{"token":"fixture-only"}"#));
    }

    #[test]
    fn binds_the_supported_asset_upload_routes_and_validates_the_batch() {
        let base = Url::parse("https://workbench.example/team/mantis/").unwrap();
        let mut upload: AssetFilesUpload = serde_json::from_str(
            r#"{"asset":"skill","assetId":"kit #1","files":[{"name":"data.bin","path":"folder/data.bin","size":0}]}"#,
        ).unwrap();
        let (method, url) = upload.request(&base).unwrap();
        assert_eq!(method, "POST");
        assert_eq!(url.path(), "/team/mantis/api/skills/kit%20%231/files");
        upload.asset = UploadAsset::Mcp;
        assert_eq!(
            upload.request(&base).unwrap().1.path(),
            "/team/mantis/api/mcp-servers/kit%20%231/files"
        );
        upload.files[0].size = 65 << 20;
        assert!(upload.request(&base).is_err());
        upload.files.clear();
        assert!(upload.request(&base).is_err());
    }

    #[test]
    fn preserves_separate_stream_cursors_and_binary_range() {
        let stream =
            request(r#"{"operation":"streamRun","runId":"run","after":48,"logsAfter":17}"#);
        assert_eq!(
            stream.url.as_str(),
            "https://workbench.example/team/mantis/api/runs/run/stream?after=48&logsAfter=17"
        );
        assert!(stream.streaming);
        assert_eq!(stream.accept, "text/event-stream");
        let logs = request(
            r#"{"operation":"runLogs","runId":"run","filters":{"before":100,"limit":30,"nodeId":"build source"}}"#,
        );
        assert_eq!(
            logs.url.query(),
            Some("before=100&limit=30&nodeId=build+source")
        );
        assert!(!logs.streaming);
        let artifact = request(
            r#"{"operation":"getRunArtifact","runId":"run#1","artifactId":"output/file.bin","range":{"start":12,"end":27}}"#,
        );
        assert!(artifact.streaming);
        assert_eq!(
            artifact.url.path(),
            "/team/mantis/api/runs/run%231/artifacts/output%2Ffile.bin"
        );
        assert_eq!(artifact.range.as_deref(), Some("bytes=12-27"));
    }

    #[test]
    fn preserves_reference_pagination_workspace_paths_and_expanded_telemetry() {
        let refs = request(
            r#"{"operation":"assistant","call":{"action":"references","projectId":"team","runId":"run-1","scope":"all","q":"中文 +%","type":"issue","offset":30}}"#,
        );
        assert_eq!(refs.url.path(), "/team/mantis/api/assistant/references");
        assert_eq!(
            refs.url
                .query_pairs()
                .collect::<std::collections::BTreeMap<_, _>>()["q"],
            "中文 +%"
        );
        assert!(
            refs.url
                .query_pairs()
                .any(|(key, value)| key == "offset" && value == "30")
        );
        let diff = request(
            r#"{"operation":"getRunWorkspaceDiff","runId":"run/1","path":"docs/working +#%.md"}"#,
        );
        assert_eq!(
            diff.url.path(),
            "/team/mantis/api/runs/run%2F1/workspace/diff"
        );
        assert_eq!(
            diff.url.query_pairs().next().unwrap().1,
            "docs/working +#%.md"
        );
        let telemetry = request(
            r#"{"operation":"runTelemetry","runId":"run","filters":{"after":11,"nodeId":"code"},"expanded":true}"#,
        );
        assert_eq!(
            telemetry.url.query(),
            Some("after=11&nodeId=code&expanded=true")
        );
    }

    #[test]
    fn preserves_evaluation_actions_and_stream_transport() {
        let stream = request(r#"{"operation":"runEvaluation","runId":"run #1","action":"stream"}"#);
        assert_eq!(stream.method, "GET");
        assert_eq!(
            stream.url.path(),
            "/team/mantis/api/runs/run%20%231/eval/stream"
        );
        assert!(stream.streaming);
        assert_eq!(stream.accept, "text/event-stream");
        let apply = request(
            r#"{"operation":"runEvaluation","runId":"run #1","action":"apply","evalId":"eval-1","recommendationIds":["r1","r2"]}"#,
        );
        assert_eq!(apply.method, "POST");
        assert_eq!(
            apply.url.path(),
            "/team/mantis/api/runs/run%20%231/eval/apply"
        );
        assert!(!apply.streaming);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(apply.body.as_deref().unwrap()).unwrap(),
            serde_json::json!({"evalId": "eval-1", "recommendationIds": ["r1", "r2"]})
        );
    }

    #[test]
    fn prepares_session_routes_without_moving_credentials_into_the_url() {
        let current = request(
            r#"{"operation":"getSession","returnUrl":"https://workbench.example/team/mantis/#/runs/demo?x=one&y=two"}"#,
        );
        assert_eq!(current.method, "GET");
        let exchange = request(r#"{"operation":"exchangeCode","code":"one-time code+&"}"#);
        assert_eq!(exchange.method, "POST");
        assert_eq!(exchange.url.path(), "/team/mantis/api/auth/exchange");
        assert!(exchange.url.query().is_none());
        assert_eq!(
            exchange.body.as_deref(),
            Some(r#"{"code":"one-time code+&"}"#)
        );
        assert_eq!(current.url.path(), "/team/mantis/api/auth/current");
        assert_eq!(
            current.url.query_pairs().collect::<Vec<_>>(),
            vec![(
                "return_url".into(),
                "https://workbench.example/team/mantis/#/runs/demo?x=one&y=two".into(),
            )]
        );
        assert!(
            request(r#"{"operation":"getSession"}"#)
                .url
                .query()
                .is_none()
        );
        for (operation, endpoint) in [
            ("passwordSignIn", "password"),
            ("registerAccount", "register"),
        ] {
            let input = serde_json::json!({"login":"member", "password":"example fixture"});
            let call =
                request(&serde_json::json!({ "operation":operation, "input":input }).to_string());
            assert_eq!(call.method, "POST");
            assert_eq!(call.url.path(), format!("/team/mantis/api/auth/{endpoint}"));
            assert!(call.url.query().is_none());
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&call.body.unwrap()).unwrap(),
                input
            );
        }
        let sign_out = request(r#"{"operation":"signOut"}"#);
        assert_eq!(sign_out.method, "POST");
        assert_eq!(sign_out.url.path(), "/team/mantis/api/auth/logout");
        assert!(sign_out.body.is_none());
    }

    #[test]
    fn portal_console_operations_are_project_scoped_and_never_cached() {
        for (input, suffix, body) in [
            (
                r#"{"operation":"issuePortalConsoleSession","projectId":"alpha","requestId":"issue-1"}"#,
                "",
                r#"{"request_id":"issue-1"}"#,
            ),
            (
                r#"{"operation":"listPortalConsoleSessions","projectId":"alpha"}"#,
                "/list",
                "{}",
            ),
            (
                r#"{"operation":"listPortalConsoleSessions","projectId":"alpha","after":"cursor"}"#,
                "/list",
                r#"{"after":"cursor"}"#,
            ),
            (
                r#"{"operation":"revokePortalConsoleSession","projectId":"alpha","instanceId":"instance-1"}"#,
                "/revoke",
                r#"{"instance_id":"instance-1"}"#,
            ),
        ] {
            let call = request(input);
            assert_eq!(call.method, "POST");
            assert_eq!(
                call.url.path(),
                format!("/team/mantis/api/mantis-portal/console/alpha/sessions{suffix}")
            );
            assert!(call.url.query().is_none());
            assert_eq!(call.body.as_deref(), Some(body));
            assert!(call.no_store);
        }
    }

    #[test]
    fn distinguishes_roster_replacement_from_project_settings_edits() {
        let detail = request(r#"{"operation":"getProject","projectId":"历史项目?#"}"#);
        assert_eq!(
            detail.url.path(),
            "/team/mantis/api/projects/%E5%8E%86%E5%8F%B2%E9%A1%B9%E7%9B%AE%3F%23"
        );
        let create =
            request(r#"{"operation":"createProject","input":{"id":"demo","name":"Demo"}}"#);
        assert_eq!(
            (create.method, create.url.path()),
            ("POST", "/team/mantis/api/projects")
        );
        for input in [
            serde_json::json!({ "id":"demo", "name":"Demo", "membersVersion":"v1", "sopPlaybooks": [{ "name":"main" }], "tapdClear": true }),
            serde_json::json!({ "id":"demo", "name":"Demo", "membersVersion":"v1", "members": [] }),
            serde_json::json!({ "id":"demo", "name":"Demo", "membersVersion":"v1", "members": [{ "userId":42, "role":"viewer" }] }),
        ] {
            let update = request(
                &serde_json::json!({ "operation":"updateProject", "input":input }).to_string(),
            );
            assert_eq!(
                (update.method, update.url.path()),
                ("PUT", "/team/mantis/api/projects")
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&update.body.unwrap()).unwrap(),
                input
            );
        }
    }

    #[test]
    fn binds_project_filters_and_encodes_run_identifiers() {
        let list = request(r#"{"operation":"listRuns","projectId":"demo & sub"}"#);
        assert_eq!(list.method, "GET");
        assert_eq!(
            list.url.as_str(),
            "https://workbench.example/team/mantis/api/runs?projectId=demo+%26+sub"
        );
        let detail = request(r#"{"operation":"getRun","runId":"run/one?#"}"#);
        assert_eq!(
            detail.url.as_str(),
            "https://workbench.example/team/mantis/api/runs/run%2Fone%3F%23"
        );
        let traversal = WorkbenchCall::GetRun {
            run_id: "..".to_owned(),
        };
        assert!(traversal.request(&list.url).is_err());
    }

    #[test]
    fn sends_runner_binding_and_approval_expectation() {
        let create = request(
            r#"{"operation":"startRun","input":{"projectId":"demo","workflowId":"flow","runnerId":"runner-1"}}"#,
        );
        assert_eq!(create.method, "POST");
        assert_eq!(create.url.path(), "/team/mantis/api/runs");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&create.body.unwrap()).unwrap(),
            serde_json::json!({"projectId":"demo", "workflowId":"flow", "runnerId":"runner-1"})
        );
        let call = request(
            r#"{"operation":"runDecision","runId":"original","action":"approve","input":{"nodeId":"review","context":"checked","expected":{"status":"waiting","attempt":2,"reworkCount":1}}}"#,
        );
        assert_eq!(call.url.path(), "/team/mantis/api/runs/original/approve");
        assert!(!call.prefer_async);
        let body = serde_json::from_str::<serde_json::Value>(&call.body.unwrap()).unwrap();
        assert_eq!(
            body["expected"],
            serde_json::json!({"status":"waiting","attempt":2,"reworkCount":1})
        );
        assert_eq!(body["nodeId"], "review");
    }

    #[test]
    fn run_activation_preserves_legacy_blocking_and_absent_input() {
        let retry = request(
            r#"{"operation":"runDecision","runId":"original","action":"retry","input":{"nodeId":"work"},"preferAsync":false}"#,
        );
        assert_eq!(retry.method, "POST");
        assert_eq!(retry.url.path(), "/team/mantis/api/runs/original/retry");
        assert!(!retry.prefer_async);
        assert_eq!(retry.body.as_deref(), Some(r#"{"nodeId":"work"}"#));

        let resume = request(
            r#"{"operation":"runDecision","runId":"original","action":"resume","preferAsync":false}"#,
        );
        assert_eq!(resume.url.path(), "/team/mantis/api/runs/original/resume");
        assert!(resume.body.is_none());
    }

    #[test]
    fn reads_run_control_and_zero_timeout_using_the_portal_prefix() {
        let control = request(r#"{"operation":"getRunControl","runId":"id+100%"}"#);
        assert_eq!(
            control.url.path(),
            "/team/mantis/api/runs/id+100%25/control"
        );
        assert_eq!(control.method, "GET");
        let wait = request(r#"{"operation":"waitForRun","runId":"id","timeoutSec":"0"}"#);
        assert_eq!(wait.url.path(), "/team/mantis/api/runs/id/wait");
        assert_eq!(wait.url.query(), Some("timeoutSec=0"));
        assert!(wait.body.is_none());
    }

    #[test]
    fn retries_poll_restoration_and_delete_has_no_body() {
        let retry = request(
            r#"{"operation":"runDecision","runId":"original","action":"retry","input":{"nodeId":"work"}}"#,
        );
        assert_eq!(retry.url.path(), "/team/mantis/api/runs/original/retry");
        assert!(retry.prefer_async);
        let poll = request(r#"{"operation":"workspaceRestoreStatus","runId":"original"}"#);
        assert_eq!(
            poll.url.path(),
            "/team/mantis/api/runs/original/workspace/restore"
        );
        assert_eq!(poll.method, "GET");
        let delete = request(
            r#"{"operation":"runDecision","runId":"original","action":"delete","input":{}}"#,
        );
        assert_eq!(delete.method, "DELETE");
        assert_eq!(delete.url.path(), "/team/mantis/api/runs/original");
        assert!(delete.body.is_none());
    }
}
