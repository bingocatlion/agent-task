// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum AssistantCall {
    References {
        project_id: Option<String>,
        run_id: Option<String>,
        scope: Option<String>,
        #[serde(rename = "q")]
        search: Option<String>,
        #[serde(rename = "type")]
        kind: Option<String>,
        offset: Option<u64>,
    },
    Models {
        executor: Option<String>,
        schedule: Option<u8>,
        refresh: Option<u8>,
        surface: Option<String>,
        project_id: Option<String>,
    },
    CliInstallStatus {
        engine: Option<String>,
    },
    StartCliInstall {
        engine: String,
        #[serde(default)]
        prefer_async: bool,
    },
    ProbeApprovalReviewModels {
        input: ApprovalReviewProbeInput,
    },
    Sessions {
        surface: Option<String>,
        workflow_id: Option<String>,
        project_id: Option<String>,
    },
    Session {
        session_id: String,
        view: Option<String>,
        index: Option<u64>,
        #[serde(rename = "ref")]
        activity_ref: Option<String>,
        project_id: Option<String>,
    },
    SaveSession {
        session_id: String,
        input: Map<String, Value>,
    },
    DeleteSession {
        session_id: String,
    },
    ReadSession {
        session_id: String,
        input: Map<String, Value>,
    },
    RenameSession {
        session_id: String,
        input: Map<String, Value>,
    },
    SetSandbox {
        session_id: String,
        input: Map<String, Value>,
    },
    ForkSession {
        session_id: String,
        input: Map<String, Value>,
    },
    ArchiveSession {
        session_id: String,
        input: ArchiveInput,
    },
    EditSession {
        session_id: String,
        input: EditInput,
    },
    SetSessionIssue {
        session_id: String,
        input: SessionIssueInput,
    },
    SetSessionKnowledge {
        session_id: String,
        input: SessionKnowledgeInput,
    },
    DecideProposal {
        session_id: String,
        input: ProposalInput,
    },
    NativeApprovals {
        session_id: String,
    },
    DecideNativeApproval {
        session_id: String,
        approval_id: String,
        input: NativeApprovalInput,
    },
    SteerGeneration {
        session_id: String,
        generation_id: Option<String>,
        input: SteerInput,
    },
    StartGeneration {
        input: GenerationInput,
    },
    Generation {
        session_id: String,
        after: Option<u64>,
        saved_reply: Option<String>,
    },
    GenerationDiagnostics {
        session_id: String,
        generation_id: String,
        #[serde(default)]
        download: bool,
    },
    WatchGeneration {
        session_id: String,
    },
    CancelGeneration {
        session_id: String,
        generation_id: Option<String>,
    },
    Attachment {
        attachment_id: String,
        session_id: Option<String>,
        thumbnail: bool,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalReviewProbeInput {
    protocol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key_clear: Option<bool>,
}

#[derive(Deserialize, Serialize)]
pub struct ArchiveInput {
    archived: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EditInput {
    message_index: u64,
    content: String,
    updated_at: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIssueInput {
    issue_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionKnowledgeInput {
    knowledge_refs: Vec<KnowledgeReference>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct KnowledgeReference {
    #[serde(skip_serializing_if = "Option::is_none")]
    connector_id: Option<String>,
    // Preserve the historical field until the server resolves the canonical ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    mcp_server_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sources: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProposalInput {
    message_index: u64,
    draft_index: u64,
    decision: ProposalDecision,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum ProposalDecision {
    Accepted,
    Declined,
    Muted,
}

#[derive(Deserialize, Serialize)]
pub struct NativeApprovalInput {
    decision: NativeDecision,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum NativeDecision {
    Allow,
    Deny,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerInput {
    #[serde(default)]
    content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    attachments: Option<Vec<Map<String, Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    references: Option<Vec<Map<String, Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    require_exact_model: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval_user_id: Option<i64>,
}

#[derive(Deserialize, Serialize)]
pub struct GenerationInput {
    messages: Vec<TurnMessage>,
    // Carry execution target, retry ID and older client turn settings through unchanged.
    #[serde(flatten)]
    options: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
struct TurnMessage {
    role: TurnRole,
    content: String,
    #[serde(flatten)]
    context: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum TurnRole {
    User,
    Assistant,
}

impl AssistantCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        use Operation::*;
        let (operation, id, body) = match self {
            Self::References { .. } => (ListAssistantReferences, None, None),
            Self::Models { .. } => (ListAssistantModels, None, None),
            Self::CliInstallStatus { .. } => (GetAssistantCliInstallStatus, None, None),
            Self::StartCliInstall { engine, .. } => (
                StartAssistantCliInstall,
                None,
                Some(encode_body(&json!({"engine":engine}))?),
            ),
            Self::ProbeApprovalReviewModels { input } => {
                (ProbeApprovalReviewModels, None, Some(encode_body(input)?))
            }
            Self::Sessions { .. } => (ListAssistantSessions, None, None),
            Self::Session { session_id, .. } => (GetAssistantSession, Some(session_id), None),
            Self::SaveSession { session_id, input } => (
                PutAssistantSession,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::DeleteSession { session_id } => (DeleteAssistantSession, Some(session_id), None),
            Self::ReadSession { session_id, input } => (
                MarkAssistantSessionRead,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::RenameSession { session_id, input } => (
                RenameAssistantSession,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::SetSandbox { session_id, input } => (
                SetAssistantSessionSandbox,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::ForkSession { session_id, input } => (
                ForkAssistantSession,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::ArchiveSession { session_id, input } => (
                ArchiveAssistantSession,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::EditSession { session_id, input } => (
                EditAssistantSession,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::SetSessionIssue { session_id, input } => (
                SetAssistantSessionIssue,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::SetSessionKnowledge { session_id, input } => (
                SetAssistantSessionKnowledge,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::DecideProposal { session_id, input } => (
                DecideAssistantProposal,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::NativeApprovals { session_id } => {
                (ListAssistantNativeApprovals, Some(session_id), None)
            }
            Self::DecideNativeApproval {
                session_id, input, ..
            } => (
                DecideAssistantNativeApproval,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::SteerGeneration {
                session_id, input, ..
            } => (
                SteerAssistantGeneration,
                Some(session_id),
                Some(encode_body(input)?),
            ),
            Self::StartGeneration { input } => {
                (StartAssistantGeneration, None, Some(encode_body(input)?))
            }
            Self::Generation { session_id, .. } | Self::WatchGeneration { session_id } => {
                (GetAssistantGeneration, Some(session_id), None)
            }
            Self::GenerationDiagnostics { session_id, .. } => {
                (GetAssistantGenerationDiagnostics, Some(session_id), None)
            }
            Self::CancelGeneration { session_id, .. } => (
                CancelAssistantGeneration,
                Some(session_id),
                Some("{}".into()),
            ),
            Self::Attachment { attachment_id, .. } => {
                (GetAssistantAttachment, Some(attachment_id), None)
            }
        };
        let (accept, streaming) = match self {
            Self::WatchGeneration { .. } => ("text/event-stream", true),
            Self::Attachment { .. } => ("*/*", true),
            _ => ("application/json", false),
        };
        let mut resources = id.map(String::as_str).into_iter().collect::<Vec<_>>();
        match self {
            Self::DecideNativeApproval { approval_id, .. } => resources.push(approval_id),
            Self::GenerationDiagnostics { generation_id, .. } => resources.push(generation_id),
            _ => {}
        }
        let mut request = read_request(operation, base, &resources, accept, streaming)?;
        request.body = body;
        let mut parameters = Vec::new();
        match self {
            Self::CliInstallStatus { engine } => {
                request.no_store = true;
                parameters.extend(engine.iter().map(|value| ("engine", value.clone())));
            }
            Self::StartCliInstall { prefer_async, .. } => {
                request.prefer_async = *prefer_async;
            }
            Self::References {
                project_id,
                run_id,
                scope,
                search,
                kind,
                offset,
            } => {
                for (name, value) in [
                    ("projectId", project_id),
                    ("runId", run_id),
                    ("scope", scope),
                    ("q", search),
                    ("type", kind),
                ] {
                    parameters.extend(value.iter().map(|value| (name, value.clone())));
                }
                parameters.extend(offset.iter().map(|n| ("offset", n.to_string())));
            }
            Self::Models {
                executor,
                schedule,
                refresh,
                surface,
                project_id,
            } => {
                parameters.extend(executor.iter().map(|value| ("executor", value.clone())));
                parameters.extend(schedule.iter().map(|n| ("schedule", n.to_string())));
                parameters.extend(refresh.iter().map(|n| ("refresh", n.to_string())));
                parameters.extend(surface.iter().map(|value| ("surface", value.clone())));
                parameters.extend(project_id.iter().map(|value| ("projectId", value.clone())));
            }
            Self::Sessions {
                surface,
                workflow_id,
                project_id,
            } => {
                parameters.extend(surface.iter().map(|value| ("surface", value.clone())));
                parameters.extend(
                    workflow_id
                        .iter()
                        .map(|value| ("workflowId", value.clone())),
                );
                parameters.extend(project_id.iter().map(|value| ("projectId", value.clone())));
            }
            Self::Session {
                view,
                index,
                activity_ref,
                project_id,
                ..
            } => {
                parameters.extend(view.iter().map(|value| ("view", value.clone())));
                parameters.extend(index.iter().map(|n| ("index", n.to_string())));
                parameters.extend(activity_ref.iter().map(|value| ("ref", value.clone())));
                parameters.extend(project_id.iter().map(|value| ("projectId", value.clone())));
            }
            Self::Generation {
                after, saved_reply, ..
            } => {
                parameters.extend(after.iter().map(|n| ("after", n.to_string())));
                parameters.extend(
                    saved_reply
                        .iter()
                        .map(|value| ("savedReply", value.clone())),
                );
            }
            Self::WatchGeneration { .. } => parameters.push(("stream", "1".into())),
            Self::GenerationDiagnostics { download, .. } => {
                request.no_store = true;
                if *download {
                    parameters.push(("download", "1".into()));
                }
            }
            Self::Attachment {
                session_id,
                thumbnail,
                ..
            } => {
                parameters.extend(session_id.iter().map(|value| ("sessionId", value.clone())));
                if *thumbnail {
                    parameters.push(("view", "thumbnail".into()));
                }
            }
            Self::CancelGeneration { generation_id, .. }
            | Self::SteerGeneration { generation_id, .. } => {
                parameters.extend(
                    generation_id
                        .iter()
                        .map(|value| ("generationId", value.clone())),
                );
            }
            _ => {}
        }
        if !parameters.is_empty() {
            request.url.query_pairs_mut().extend_pairs(parameters);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::{AssistantCall, ExecutionRequest};
    use crate::execution::WorkbenchCall;
    use serde_json::{Value, json};
    use url::Url;

    #[test]
    fn preserves_the_assistant_turn_context_and_replay_id() {
        let base = Url::parse("https://mantis.example/team/mantis/execution/").unwrap();
        let input = json!({
            "sessionId": "chat-17",
            "clientRequestId": "send-once",
            "executionTarget": {"pool": "runner", "runnerId": "runner-7"},
            "messages": [
                {"role": "assistant", "content": "Previous reply", "activityRef": "ref-1"},
                {"role": "user", "content": "Continue", "attachments": [{"id": "image-1"}]}
            ],
            "surface": "sop-designer"
        });
        let call: WorkbenchCall = serde_json::from_value(json!({
            "operation": "assistant",
            "call": {"action": "startGeneration", "input": input}
        }))
        .unwrap();
        let request = call.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url.path(),
            "/team/mantis/execution/api/assistant/generations"
        );
        let body: Value = serde_json::from_str(request.body.as_deref().unwrap()).unwrap();
        assert_eq!(body, input);
    }

    #[test]
    fn binds_generation_polling_and_event_stream_separately() {
        let base = Url::parse("https://mantis.example/").unwrap();
        let poll: WorkbenchCall = serde_json::from_value(json!({
            "operation": "assistant",
            "call": {"action": "generation", "sessionId": "chat#7", "after": 31, "savedReply": "g & 2"}
        })).unwrap();
        let watch: WorkbenchCall = serde_json::from_value(json!({
            "operation": "assistant",
            "call": {"action": "watchGeneration", "sessionId": "chat#7"}
        }))
        .unwrap();
        let poll = poll.request(&base).unwrap();
        let watch = watch.request(&base).unwrap();
        assert_eq!(
            poll.url.path(),
            "/api/assistant/sessions/chat%237/generation"
        );
        assert_eq!(watch.url.path(), poll.url.path());
        assert_eq!(poll.url.query(), Some("after=31&savedReply=g+%26+2"));
        assert_eq!(watch.url.query(), Some("stream=1"));
        assert_eq!(poll.accept, "application/json");
        assert_eq!(watch.accept, "text/event-stream");
        assert!(!poll.streaming);
        assert!(watch.streaming);
    }

    fn request(input: Value) -> ExecutionRequest {
        let base = Url::parse("https://mantis.example/team/mantis/").unwrap();
        serde_json::from_value::<AssistantCall>(input)
            .unwrap()
            .request(&base)
            .unwrap()
    }

    #[test]
    fn cli_install_keeps_async_start_and_disables_polling_cache() {
        let status = request(json!({"action":"cliInstallStatus","engine":"name+extra"}));
        assert_eq!(status.url.path(), "/team/mantis/api/assistant/cli-install");
        assert_eq!(status.url.query(), Some("engine=name%2Bextra"));
        assert_eq!(status.method, "GET");
        assert!(status.no_store);

        let start = request(json!({"action":"startCliInstall","engine":"pi","preferAsync":true}));
        assert_eq!(start.method, "POST");
        assert_eq!(start.body.as_deref(), Some(r#"{"engine":"pi"}"#));
        assert!(start.prefer_async);
        let blocking = request(json!({"action":"startCliInstall","engine":"pi"}));
        assert!(!blocking.prefer_async);
    }

    #[test]
    fn approval_model_probe_distinguishes_saved_and_official_endpoints() {
        let saved =
            request(json!({"action":"probeApprovalReviewModels","input":{"protocol":"chat"}}));
        assert_eq!(
            saved.url.path(),
            "/team/mantis/api/assistant/approval-review/probe"
        );
        assert_eq!(saved.body.as_deref(), Some(r#"{"protocol":"chat"}"#));
        let official = json!({"protocol":"chat","baseUrl":"","apiKey":"","apiKeyClear":false});
        let probe = request(json!({"action":"probeApprovalReviewModels","input":official}));
        assert_eq!(
            serde_json::from_str::<Value>(&probe.body.unwrap()).unwrap(),
            official
        );
    }

    #[test]
    fn carries_both_approval_resource_ids_and_the_exact_decision() {
        let call = request(
            json!({"action":"decideNativeApproval","sessionId":"chat #1",
            "approvalId":"write/1","input":{"decision":"deny"}}),
        );
        assert_eq!(call.method, "POST");
        assert_eq!(
            call.url.path(),
            "/team/mantis/api/assistant/sessions/chat%20%231/native-approvals/write%2F1"
        );
        assert_eq!(call.body.as_deref(), Some(r#"{"decision":"deny"}"#));
    }

    #[test]
    fn preserves_generation_fences_and_legacy_knowledge_references() {
        let input = json!({"content":"next", "requireExactModel": false, "approvalUserId": 0,
            "references": [{"type":"issue","id":"original"}], "attachments": []});
        let steer = request(json!({"action":"steerGeneration","sessionId":"chat-1",
            "generationId":"generation+1","input":input}));
        assert_eq!(steer.url.query(), Some("generationId=generation%2B1"));
        assert_eq!(
            serde_json::from_str::<Value>(steer.body.as_deref().unwrap()).unwrap(),
            input
        );

        let input = json!({"knowledgeRefs":[{"mcpServerId":"legacy","mode":"allowlist","sources":["one"]}]});
        let knowledge =
            request(json!({"action":"setSessionKnowledge","sessionId":"chat-1","input":input}));
        assert_eq!(knowledge.method, "PUT");
        assert_eq!(
            serde_json::from_str::<Value>(knowledge.body.as_deref().unwrap()).unwrap(),
            input
        );
    }
}
