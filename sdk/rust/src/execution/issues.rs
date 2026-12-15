// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum IssueCall {
    List {
        filters: IssueFilters,
    },
    Get {
        issue_id: String,
    },
    Requirement {
        issue_id: String,
    },
    Conversations {
        issue_id: String,
    },
    Sops {
        issue_id: String,
    },
    SetSops {
        issue_id: String,
        input: IssueSopsInput,
    },
    ImportTapd {
        input: TapdImportInput,
    },
    ResyncTapd {
        issue_id: String,
    },
    CreateExternalIssue {
        input: ExternalIssueInput,
    },
    Runs {
        issue_id: String,
    },
    ListClarificationModels {
        issue_id: String,
    },
    AttachClarification {
        issue_id: String,
        after: Option<String>,
    },
    StartClarification {
        issue_id: String,
        #[serde(default)]
        stream: bool,
        after: Option<String>,
        input: ClarificationTurn,
    },
    CancelClarification {
        issue_id: String,
    },
    SaveClarification {
        issue_id: String,
        input: ClarificationSubmission,
    },
    Create {
        input: IssueInput,
    },
    Save {
        input: IssueInput,
    },
    Close {
        issue_id: String,
    },
    Reopen {
        issue_id: String,
    },
    Delete {
        issue_id: String,
        #[serde(default)]
        force: bool,
    },
    Dispatch {
        issue_id: String,
        input: IssueDispatch,
    },
    RecoverDispatch {
        issue_id: String,
        task_id: String,
    },
    AbandonDispatch {
        issue_id: String,
        task_id: String,
        input: IssueDispatchAbandonInput,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueSopsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    playbook_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bindings: Option<Vec<IssueSopBinding>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct IssueSopBinding {
    workflow_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    order: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assignee_user_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    depends_on: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    handoff: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueFilters {
    project_id: Option<String>,
    status: Option<String>,
    source: Option<String>,
    assignee: Option<String>,
    q: Option<String>,
    limit: Option<u64>,
    offset: Option<u64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    // Keep workflow, repository and tracker metadata supplied by an editor.
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TapdImportInput {
    project_id: String,
    url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repository_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repository_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repository_branches: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalIssueInput {
    issue_id: String,
    target: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueDispatch {
    #[serde(skip_serializing_if = "Option::is_none")]
    rerun: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runner_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dispatch_key: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueDispatchAbandonInput {
    expected_generation: i64,
    reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    legacy_writers_drained: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClarificationTurn {
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<Vec<ClarificationMessage>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct ClarificationMessage {
    role: String,
    content: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClarificationSubmission {
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<Vec<ClarificationMessage>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    questions: Option<Vec<ClarificationQuestion>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClarificationQuestion {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    question: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    options: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    multi_select: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    free_text: Option<bool>,
}

impl IssueCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, id, body) = match self {
            Self::List { .. } => (Operation::ListIssues, None, None),
            Self::Get { issue_id } => (Operation::GetIssue, Some(issue_id), None),
            Self::Requirement { issue_id } => {
                (Operation::GetIssueRequirement, Some(issue_id), None)
            }
            Self::Conversations { issue_id } => {
                (Operation::ListIssueConversations, Some(issue_id), None)
            }
            Self::Sops { issue_id } => (Operation::ListIssueSops, Some(issue_id), None),
            Self::SetSops { issue_id, input } => (
                Operation::SetIssueSops,
                Some(issue_id),
                Some(encode_body(input)?),
            ),
            Self::ImportTapd { input } => {
                (Operation::ImportTAPDIssue, None, Some(encode_body(input)?))
            }
            Self::ResyncTapd { issue_id } => (Operation::ResyncTAPDIssue, Some(issue_id), None),
            Self::CreateExternalIssue { input } => (
                Operation::CreateExternalIssue,
                None,
                Some(encode_body(input)?),
            ),
            Self::Runs { issue_id } => (Operation::ListIssueRuns, Some(issue_id), None),
            Self::ListClarificationModels { issue_id } => (
                Operation::ListIssueClarificationModels,
                Some(issue_id),
                None,
            ),
            Self::AttachClarification { issue_id, .. } => {
                (Operation::AttachIssueClarify, Some(issue_id), None)
            }
            Self::StartClarification {
                issue_id, input, ..
            } => (
                Operation::ChatClarifyIssue,
                Some(issue_id),
                Some(encode_body(input)?),
            ),
            Self::CancelClarification { issue_id } => (
                Operation::CancelIssueClarify,
                Some(issue_id),
                Some("{}".into()),
            ),
            Self::SaveClarification { issue_id, input } => (
                Operation::SaveIssueClarification,
                Some(issue_id),
                Some(encode_body(input)?),
            ),
            Self::Create { input } => (Operation::CreateIssue, None, Some(encode_body(input)?)),
            Self::Save { input } => (Operation::UpsertIssue, None, Some(encode_body(input)?)),
            Self::Close { issue_id } => (Operation::CloseIssue, Some(issue_id), None),
            Self::Reopen { issue_id } => (Operation::ReopenIssue, Some(issue_id), None),
            Self::Delete { issue_id, .. } => (Operation::DeleteIssue, Some(issue_id), None),
            Self::Dispatch { issue_id, input } => (
                Operation::DispatchIssue,
                Some(issue_id),
                Some(encode_body(input)?),
            ),
            Self::RecoverDispatch { issue_id, task_id } => {
                return read_request(
                    Operation::RecoverIssueTaskDispatch,
                    base,
                    &[issue_id, task_id],
                    "application/json",
                    false,
                );
            }
            Self::AbandonDispatch {
                issue_id,
                task_id,
                input,
            } => {
                let mut request = read_request(
                    Operation::AbandonIssueTaskDispatch,
                    base,
                    &[issue_id, task_id],
                    "application/json",
                    false,
                )?;
                request.body = Some(encode_body(input)?);
                return Ok(request);
            }
        };
        let resources: Vec<_> = id.into_iter().map(String::as_str).collect();
        let streaming = matches!(
            self,
            Self::AttachClarification { .. } | Self::StartClarification { stream: true, .. }
        );
        let accept = if streaming {
            "text/event-stream"
        } else {
            "application/json"
        };
        let mut request = read_request(operation, base, &resources, accept, streaming)?;
        if let Self::AttachClarification {
            after: Some(after), ..
        }
        | Self::StartClarification {
            after: Some(after), ..
        } = self
        {
            request.url.query_pairs_mut().append_pair("after", after);
        }
        request.body = body;
        if let Self::Delete { force: true, .. } = self {
            request.url.query_pairs_mut().append_pair("force", "true");
        }
        if let Self::List { filters } = self {
            let limit = filters.limit.map(|n| n.to_string());
            let offset = filters.offset.map(|n| n.to_string());
            for (name, value) in [
                ("projectId", filters.project_id.as_deref()),
                ("status", filters.status.as_deref()),
                ("source", filters.source.as_deref()),
                ("assignee", filters.assignee.as_deref()),
                ("q", filters.q.as_deref()),
                ("limit", limit.as_deref()),
                ("offset", offset.as_deref()),
            ] {
                if let Some(value) = value {
                    request.url.query_pairs_mut().append_pair(name, value);
                }
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn distinguishes_empty_loop_bindings_from_inheriting_a_playbook() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        for input in [
            json!({"playbookId":"standard"}),
            json!({"playbookId":"standard","bindings":[]}),
        ] {
            let request = serde_json::from_value::<IssueCall>(
                json!({"action":"setSops","issueId":"req #1","input":input}),
            )
            .unwrap()
            .request(&base)
            .unwrap();
            assert_eq!(request.method, "PUT");
            assert_eq!(
                request.url.path(),
                "/team/mantis/api/issues/req%20%231/sops"
            );
            assert_eq!(
                serde_json::from_str::<Value>(request.body.as_deref().unwrap()).unwrap(),
                input
            );
        }
    }

    #[test]
    fn keeps_tapd_branch_reset_distinct_from_preserving_old_selections() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let build = |input| {
            serde_json::from_value::<IssueCall>(input)
                .unwrap()
                .request(&base)
                .unwrap()
        };
        let input = json!({"projectId":"one", "url":"分享 https://tapd.example/story/1",
                          "repositoryIds":["api","web"], "repositoryBranches":{}, "baseBranch":""});
        let reset = build(json!({"action":"importTapd","input":input}));
        assert_eq!(reset.method, "POST");
        assert_eq!(reset.url.path(), "/team/mantis/api/issues/import-tapd");
        assert_eq!(
            serde_json::from_str::<Value>(&reset.body.unwrap()).unwrap(),
            input
        );

        let input =
            json!({"projectId":"one", "url":"https://tapd.example/story/1", "repositoryId":"api"});
        let preserve = build(json!({"action":"importTapd","input":input}));
        assert_eq!(
            serde_json::from_str::<Value>(&preserve.body.unwrap()).unwrap(),
            input
        );

        let resync = build(json!({"action":"resyncTapd","issueId":"task/a #1"}));
        assert_eq!(
            resync.url.path(),
            "/team/mantis/api/issues/task%2Fa%20%231/resync-tapd"
        );
        assert_eq!(resync.method, "POST");
        assert_eq!(resync.body, None);
    }

    #[test]
    fn binds_clarification_stream_cursors_and_preserves_submission_choices() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let build = |input| {
            serde_json::from_value::<IssueCall>(input)
                .unwrap()
                .request(&base)
                .unwrap()
        };
        let attach = build(json!({
            "action":"attachClarification", "issueId":"issue #1", "after":"9"
        }));
        assert_eq!(attach.method, "GET");
        assert_eq!(attach.accept, "text/event-stream");
        assert!(attach.streaming);
        assert_eq!(
            attach.url.as_str(),
            "https://execution.example/team/mantis/api/issues/issue%20%231/chat-clarify?after=9"
        );

        let input = json!({"message":"继续澄清", "history":[{"role":"user", "content":"历史"}],"model":"codex:gpt-5"});
        let turn = build(json!({
            "action":"startClarification", "issueId":"issue #1", "stream":true, "input":input
        }));
        assert_eq!(turn.method, "POST");
        assert_eq!(turn.accept, "text/event-stream");
        assert_eq!(
            serde_json::from_str::<Value>(&turn.body.unwrap()).unwrap(),
            input
        );
        let json_turn =
            build(json!({"action":"startClarification", "issueId":"issue #1", "input":input}));
        assert_eq!(json_turn.accept, "application/json");
        assert!(!json_turn.streaming);

        let input = json!({"ready":false, "questions":[{"id":"q1", "question":"如何验收？", "freeText":true, "multiSelect":false}]});
        let saved =
            build(json!({"action":"saveClarification", "issueId":"issue #1", "input":input}));
        assert_eq!(
            saved.url.path(),
            "/team/mantis/api/issues/issue%20%231/clarification"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&saved.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn preserves_requirement_scope_filters_and_dispatch_input() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let list: IssueCall = serde_json::from_value(json!({
            "action": "list",
            "filters": {"projectId": "team #1", "assignee": "me", "status": "todo,blocked", "limit": 7, "offset": 0}
        })).unwrap();
        let list = list.request(&base).unwrap();
        assert_eq!(list.url.path(), "/team/mantis/api/issues");
        assert_eq!(
            list.url.query(),
            Some("projectId=team+%231&status=todo%2Cblocked&assignee=me&limit=7&offset=0")
        );
        let dispatch: IssueCall = serde_json::from_value(json!({
            "action": "dispatch", "issueId": "requirement #7",
            "input": {"rerun": false, "workflowId": "chosen-loop"}
        }))
        .unwrap();
        let dispatch = dispatch.request(&base).unwrap();
        assert_eq!(
            dispatch.url.path(),
            "/team/mantis/api/issues/requirement%20%237/dispatch"
        );
        assert_eq!(dispatch.method, "POST");
        assert_eq!(
            serde_json::from_str::<Value>(dispatch.body.as_deref().unwrap()).unwrap(),
            json!({"rerun": false, "workflowId": "chosen-loop"})
        );
    }

    #[test]
    fn preserves_fixed_runner_issue_dispatch_key() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let input = json!({
            "rerun": true, "runnerId": "runner-1", "dispatchKey": "issue-rerun-exact-1"
        });
        let dispatch: IssueCall = serde_json::from_value(json!({
            "action": "dispatch", "issueId": "requirement #7", "input": input
        }))
        .unwrap();
        let request = dispatch.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/issues/requirement%20%237/dispatch"
        );
        assert_eq!(
            serde_json::from_str::<Value>(request.body.as_deref().unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn recovers_issue_dispatch_without_a_request_body() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let call: crate::execution::WorkbenchCall = serde_json::from_value(json!({
            "operation": "issue",
            "call": {"action": "recoverDispatch", "issueId": "requirement/#7", "taskId": "task/8?"}
        }))
        .unwrap();
        let request = call.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/issues/requirement%2F%237/tasks/task%2F8%3F/recover-dispatch"
        );
        assert_eq!(request.url.query(), None);
        assert_eq!(request.accept, "application/json");
        assert!(request.body.is_none());
        assert!(!request.streaming);
    }

    #[test]
    fn abandons_issue_dispatch_with_the_expected_generation() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        for input in [
            json!({"expectedGeneration": 2, "reason": "Run did not commit"}),
            json!({"expectedGeneration": 0, "reason": "Old writers drained", "legacyWritersDrained": true}),
        ] {
            let call: crate::execution::WorkbenchCall = serde_json::from_value(json!({
                "operation": "issue",
                "call": {"action": "abandonDispatch", "issueId": "requirement/#7", "taskId": "task/8?", "input": input}
            }))
            .unwrap();
            let request = call.request(&base).unwrap();
            assert_eq!(request.method, "POST");
            assert_eq!(
                request.url.path(),
                "/team/mantis/api/issues/requirement%2F%237/tasks/task%2F8%3F/abandon-dispatch"
            );
            assert_eq!(request.url.query(), None);
            assert_eq!(request.accept, "application/json");
            assert!(!request.streaming);
            assert_eq!(
                serde_json::from_str::<Value>(request.body.as_deref().unwrap()).unwrap(),
                input
            );
        }
    }
}
