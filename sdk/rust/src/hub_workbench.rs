// SPDX-License-Identifier: GPL-3.0-only
//! Typed Hub operations used by the execution workbench.

use crate::{API, Error};
use serde::{Deserialize, Serialize};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HubWorkbenchCall {
    Whoami,
    ListProjects,
    BoardBootstrap,
    CreateProject {
        input: CreateProject,
    },
    Task {
        project: String,
        task_id: String,
    },
    TaskLinkActivity {
        project: String,
        peer_project: Option<String>,
        after: Option<String>,
        limit: Option<u32>,
    },
    ResolveTaskLink {
        project: String,
        task_id: String,
        link_id: String,
        peer_project: Option<String>,
    },
    TaskDispatch {
        project: String,
        task_id: String,
    },
    ExecutionProjects {
        project: String,
    },
    ProjectDispatches {
        project: String,
    },
    DispatchLink {
        project: String,
        request_id: String,
    },
    SubmitDispatch {
        input: SubmitDispatch,
    },
    ResumeDispatch {
        project: String,
        request_id: String,
    },
    ControlDispatch {
        input: DispatchControl,
    },
    ListOpenTaskQuestions {
        input: ListOpenTaskQuestions,
    },
    ListTaskQuestions {
        input: ListTaskQuestions,
    },
    AnswerTaskQuestion {
        input: AnswerTaskQuestion,
    },
    PendingReviews {
        project: String,
        cursor: Option<String>,
        limit: Option<u32>,
    },
    Review {
        project: String,
        #[serde(flatten)]
        input: ReviewDecision,
    },
    ReviewBatch {
        project: String,
        items: Vec<ReviewDecision>,
    },
}

#[derive(Deserialize, Serialize)]
pub struct CreateProject {
    id: String,
    deps_unblock_on: ProjectUnblocksOn,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum ProjectUnblocksOn {
    Review,
    Done,
}

#[derive(Deserialize, Serialize)]
pub struct SubmitDispatch {
    pub project: String,
    pub task_id: String,
    pub request_id: String,
    pub binding_id: String,
    pub binding_version: u64,
    pub base_url: String,
    pub platform_project: String,
    pub workflow_id: String,
}

#[derive(Deserialize, Serialize)]
pub struct DispatchControl {
    pub project: String,
    pub request_id: String,
    pub action: DispatchAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub control_request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DispatchAction {
    Inspect,
    Cancel,
    Release,
    Retry,
}

#[derive(Deserialize, Serialize)]
struct QuestionPage {
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit: Option<u32>,
}

#[derive(Deserialize, Serialize)]
pub struct ListOpenTaskQuestions {
    project: String,
    #[serde(flatten)]
    page: QuestionPage,
}

#[derive(Deserialize, Serialize)]
pub struct ListTaskQuestions {
    project: String,
    task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    question_id: Option<String>,
    #[serde(flatten)]
    page: QuestionPage,
}

#[derive(Deserialize, Serialize)]
pub struct AnswerTaskQuestion {
    project: String,
    task_id: String,
    attempt: u64,
    lease_generation: u64,
    question_id: String,
    expected_version: u64,
    body: String,
    request_id: String,
}

#[derive(Deserialize, Serialize)]
pub struct ReviewDecision {
    pub task_id: String,
    pub verdict: Verdict,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_submission_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Verdict {
    Approve,
    Reject,
}

pub struct HubRequest {
    pub method: &'static str,
    pub url: Url,
    pub body: Option<String>,
}

impl HubWorkbenchCall {
    pub fn project(&self) -> Option<&str> {
        Some(match self {
            Self::Whoami | Self::ListProjects | Self::BoardBootstrap => return None,
            Self::CreateProject { input } => &input.id,
            Self::Task { project, .. }
            | Self::TaskLinkActivity { project, .. }
            | Self::ResolveTaskLink { project, .. }
            | Self::TaskDispatch { project, .. }
            | Self::ExecutionProjects { project }
            | Self::ProjectDispatches { project }
            | Self::DispatchLink { project, .. }
            | Self::ResumeDispatch { project, .. }
            | Self::PendingReviews { project, .. }
            | Self::Review { project, .. }
            | Self::ReviewBatch { project, .. } => project,
            Self::SubmitDispatch { input } => &input.project,
            Self::ControlDispatch { input } => &input.project,
            Self::ListOpenTaskQuestions { input } => &input.project,
            Self::ListTaskQuestions { input } => &input.project,
            Self::AnswerTaskQuestion { input } => &input.project,
        })
    }

    /// The desktop may attach a delegated dispatcher credential only to these operations.
    pub fn permits_dispatch_credential(&self) -> bool {
        match self {
            Self::TaskDispatch { task_id, .. } => {
                !task_id.is_empty()
                    && task_id.len() <= 160
                    && task_id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            }
            Self::SubmitDispatch { .. } | Self::ResumeDispatch { .. } => true,
            _ => false,
        }
    }

    pub fn request(&self, base: &Url) -> Result<HubRequest, Error> {
        let scope = self.project();
        if scope.is_some_and(|project| project.trim().is_empty() || matches!(project, "." | "..")) {
            return Err(Error::Configuration("invalid Hub project ID"));
        }
        let project = scope.unwrap_or_default();
        let read = |fields: &[&str]| {
            Ok(HubRequest {
                method: "GET",
                url: endpoint(base, fields)?,
                body: None,
            })
        };
        match self {
            Self::Whoami => read(&["whoami"]),
            Self::ListProjects => read(&["projects"]),
            Self::BoardBootstrap => read(&["board-bootstrap"]),
            Self::CreateProject { input } => write(base, &["projects"], input),
            Self::Task { task_id, .. } => read(&["projects", project, "tasks", task_id]),
            Self::TaskLinkActivity {
                peer_project,
                after,
                limit,
                ..
            } => {
                let request = write(
                    base,
                    &["projects", "task-link-activity"],
                    &serde_json::json!({ "project": project, "after": after, "limit": limit }),
                )?;
                Ok(with_task_link_peer(request, peer_project.as_deref()))
            }
            Self::ResolveTaskLink {
                task_id,
                link_id,
                peer_project,
                ..
            } => {
                let request = read(&["projects", project, "tasks", task_id, "links", link_id])?;
                Ok(with_task_link_peer(request, peer_project.as_deref()))
            }
            Self::TaskDispatch { task_id, .. } => {
                read(&["projects", project, "tasks", task_id, "dispatch"])
            }
            Self::ExecutionProjects { .. } => read(&["projects", project, "execution-projects"]),
            Self::ProjectDispatches { .. } => read(&["projects", project, "dispatches"]),
            Self::DispatchLink { request_id, .. } => {
                read(&["projects", project, "dispatches", request_id])
            }
            Self::SubmitDispatch { input } => write(base, &["dispatches", "submit"], input),
            Self::ResumeDispatch { request_id, .. } => write(
                base,
                &["dispatches", "submit"],
                &serde_json::json!({ "project":project, "request_id":request_id, "resume":true }),
            ),
            Self::ControlDispatch { input } => write(base, &["dispatches", "reconcile"], input),
            Self::ListOpenTaskQuestions { input } => {
                write(base, &["tasks", "questions", "open"], input)
            }
            Self::ListTaskQuestions { input } => {
                write(base, &["tasks", "questions", "list"], input)
            }
            Self::AnswerTaskQuestion { input } => {
                write(base, &["tasks", "questions", "answer"], input)
            }
            Self::PendingReviews { cursor, limit, .. } => {
                let mut request = read(&["projects", project, "pending-reviews"])?;
                if cursor.is_some() || limit.is_some() {
                    let mut query = request.url.query_pairs_mut();
                    if let Some(cursor) = cursor {
                        query.append_pair("cursor", cursor);
                    }
                    if let Some(limit) = limit {
                        query.append_pair("limit", &limit.to_string());
                    }
                }
                Ok(request)
            }
            Self::Review { input, .. } => {
                #[derive(Serialize)]
                struct Request<'a> {
                    project: &'a str,
                    #[serde(flatten)]
                    input: &'a ReviewDecision,
                }
                write(base, &["tasks", "review"], &Request { project, input })
            }
            Self::ReviewBatch { items, .. } => write(
                base,
                &["tasks", "review-batch"],
                &serde_json::json!({ "project":project, "items":items }),
            ),
        }
    }
}

// This is a project selector. The scoped Portal resolves any peer credential itself.
fn with_task_link_peer(mut request: HubRequest, project: Option<&str>) -> HubRequest {
    if let Some(project) = project {
        request
            .url
            .query_pairs_mut()
            .append_pair("peer_project", project);
    }
    request
}

fn write<T: Serialize>(base: &Url, fields: &[&str], value: &T) -> Result<HubRequest, Error> {
    let body = serde_json::to_string(value)
        .map_err(|_| Error::Configuration("invalid Hub request body"))?;
    Ok(HubRequest {
        method: "POST",
        url: endpoint(base, fields)?,
        body: Some(body),
    })
}

fn endpoint(base: &Url, fields: &[&str]) -> Result<Url, Error> {
    let mut url = base.clone();
    let mut path = url
        .path_segments_mut()
        .map_err(|_| Error::Configuration("URL has no path"))?;
    path.pop_if_empty().extend(API);
    for field in fields {
        if field.is_empty() || matches!(*field, "." | "..") {
            return Err(Error::Configuration("invalid Hub resource ID"));
        }
        path.push(field);
    }
    drop(path);
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(value: serde_json::Value) -> HubWorkbenchCall {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn task_link_queries_keep_the_anchor_scope_and_encode_only_a_peer_selector() {
        let base = Url::parse("https://mantis.example/team/api/mantis-portal/hub/source").unwrap();
        let discovery = call(serde_json::json!({
            "operation": "taskLinkActivity", "project": "source", "peerProject": "peer",
            "after": "cursor", "limit": 20
        }));
        assert_eq!(discovery.project(), Some("source"));
        assert!(!discovery.permits_dispatch_credential());
        let request = discovery.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert!(
            request
                .url
                .path()
                .ends_with("/api/hub/v1/projects/task-link-activity")
        );
        assert_eq!(request.url.query(), Some("peer_project=peer"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(request.body.as_deref().unwrap()).unwrap(),
            serde_json::json!({"project": "source", "after": "cursor", "limit": 20})
        );

        let resolve = call(serde_json::json!({
            "operation": "resolveTaskLink", "project": "source", "taskId": "anchor", "linkId": "link"
        }));
        assert_eq!(resolve.project(), Some("source"));
        assert!(!resolve.permits_dispatch_credential());
        let request = resolve.request(&base).unwrap();
        assert_eq!(request.method, "GET");
        assert!(
            request
                .url
                .path()
                .ends_with("/api/hub/v1/projects/source/tasks/anchor/links/link")
        );
        assert_eq!(request.url.query(), None);
        assert!(request.body.is_none());
    }

    #[test]
    fn shares_identity_projects_and_board_between_both_transports() {
        let base =
            Url::parse("https://mantis.example/team/mantis/api/mantis-portal/hub/demo/").unwrap();
        for (value, path, scope) in [
            (serde_json::json!({"operation":"whoami"}), "whoami", None),
            (
                serde_json::json!({"operation":"listProjects"}),
                "projects",
                None,
            ),
            (
                serde_json::json!({"operation":"boardBootstrap"}),
                "board-bootstrap",
                None,
            ),
            (
                serde_json::json!({"operation":"task","project":"demo","taskId":"reviewed"}),
                "projects/demo/tasks/reviewed",
                Some("demo"),
            ),
        ] {
            let call = call(value);
            assert_eq!(call.project(), scope);
            assert!(!call.permits_dispatch_credential());
            let request = call.request(&base).unwrap();
            assert_eq!(request.method, "GET");
            assert_eq!(
                request.url.path(),
                format!("/team/mantis/api/mantis-portal/hub/demo/api/hub/v1/{path}")
            );
            assert!(request.body.is_none());
        }

        let input =
            serde_json::json!({"id":"demo","deps_unblock_on":"review","request_id":"new-project"});
        let create = call(serde_json::json!({"operation":"createProject","input":input}));
        assert_eq!(create.project(), Some("demo"));
        assert!(!create.permits_dispatch_credential());
        let request = create.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert!(request.url.path().ends_with("/api/hub/v1/projects"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn retains_frozen_dispatch_and_review_inputs_at_the_portal_prefix() {
        let base =
            Url::parse("https://portal.example/team/mantis/api/mantis-portal/hub/demo/").unwrap();
        let pinned = serde_json::json!({ "project":"demo", "task_id":"task", "request_id":"original", "binding_id":"binding", "binding_version":3, "base_url":"https://runner.example", "platform_project":"execution", "workflow_id":"workflow" });
        let submit = call(serde_json::json!({ "operation":"submitDispatch", "input":pinned }));
        assert!(submit.permits_dispatch_credential());
        let request = submit.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/mantis-portal/hub/demo/api/hub/v1/dispatches/submit"
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&request.body.unwrap()).unwrap(),
            pinned
        );
        let resume = call(serde_json::json!({ "operation":"resumeDispatch", "project":"demo", "requestId":"original" })).request(&base).unwrap();
        assert_eq!(resume.url, request.url);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&resume.body.unwrap()).unwrap(),
            serde_json::json!({ "project":"demo", "request_id":"original", "resume":true })
        );
        let decision = call(
            serde_json::json!({ "operation":"review", "project":"demo", "task_id":"task", "verdict":"approve", "expected_submission_revision":7, "review_request_id":"approve-original" }),
        );
        assert!(!decision.permits_dispatch_credential());
        let decision = decision.request(&base).unwrap();
        assert!(decision.url.path().ends_with("/tasks/review"));
        let payload = serde_json::from_str::<serde_json::Value>(&decision.body.unwrap()).unwrap();
        assert_eq!(
            payload,
            serde_json::json!({ "project":"demo", "task_id":"task", "verdict":"approve", "expected_submission_revision":7, "review_request_id":"approve-original" })
        );
    }

    #[test]
    fn encodes_receipt_coordinates_and_rejects_delegating_other_project_operations() {
        let base = Url::parse("http://127.0.0.1:7410").unwrap();
        let link = call(
            serde_json::json!({ "operation":"dispatchLink", "project":"demo", "requestId":"receipt/1?#" }),
        );
        assert!(!link.permits_dispatch_credential());
        assert_eq!(
            link.request(&base).unwrap().url.path(),
            "/api/hub/v1/projects/demo/dispatches/receipt%2F1%3F%23"
        );
        let outside = call(
            serde_json::json!({ "operation":"taskDispatch", "project":"demo", "taskId":".." }),
        );
        assert!(!outside.permits_dispatch_credential());
        assert!(outside.request(&base).is_err());
    }

    #[test]
    fn routes_personal_task_questions_to_the_hub_with_the_inspected_coordinates() {
        let base =
            Url::parse("https://portal.example/team/mantis/api/mantis-portal/hub/demo/").unwrap();
        for (operation, path, input) in [
            (
                "listOpenTaskQuestions",
                "open",
                serde_json::json!({ "project":"demo", "after":"q-2", "limit":20 }),
            ),
            (
                "listTaskQuestions",
                "list",
                serde_json::json!({ "project":"demo", "task_id":"task-1", "question_id":"q-3" }),
            ),
            (
                "answerTaskQuestion",
                "answer",
                serde_json::json!({
                    "project":"demo", "task_id":"task-1", "question_id":"q-3", "attempt":2,
                    "lease_generation":9, "expected_version":1, "body":"Yes", "request_id":"answer-1"
                }),
            ),
        ] {
            let call = call(serde_json::json!({ "operation":operation, "input":input }));
            assert_eq!(call.project(), Some("demo"));
            assert!(!call.permits_dispatch_credential());
            let request = call.request(&base).unwrap();
            assert_eq!(request.method, "POST");
            assert_eq!(
                request.url.path(),
                format!(
                    "/team/mantis/api/mantis-portal/hub/demo/api/hub/v1/tasks/questions/{path}"
                )
            );
            assert!(request.url.query().is_none());
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&request.body.unwrap()).unwrap(),
                input
            );
        }
    }

    #[test]
    fn scopes_pending_reviews_and_encodes_the_opaque_cursor() {
        let base = Url::parse("http://127.0.0.1:7410").unwrap();
        let first_page = call(serde_json::json!({"operation":"pendingReviews","project":"demo"}));
        let cursor = "first&limit=1?#/% +";
        let later_page = call(serde_json::json!({
            "operation":"pendingReviews", "project":"demo", "cursor":cursor, "limit":20
        }));
        for call in [&first_page, &later_page] {
            assert_eq!(call.project(), Some("demo"));
            assert!(!call.permits_dispatch_credential());
            let request = call.request(&base).unwrap();
            assert_eq!(request.method, "GET");
            assert_eq!(
                request.url.path(),
                "/api/hub/v1/projects/demo/pending-reviews"
            );
            assert!(request.body.is_none());
            assert!(request.url.fragment().is_none());
        }
        assert!(first_page.request(&base).unwrap().url.query().is_none());
        let url = later_page.request(&base).unwrap().url;
        assert_eq!(
            url.query_pairs().into_owned().collect::<Vec<_>>(),
            vec![
                ("cursor".to_owned(), cursor.to_owned()),
                ("limit".to_owned(), "20".to_owned()),
            ]
        );
    }

    #[test]
    fn rejects_unscoped_inbox_operations_and_leaves_agent_question_writes_inaccessible() {
        let base = Url::parse("http://127.0.0.1:7410").unwrap();
        for input in [
            serde_json::json!({"operation":"listOpenTaskQuestions","input":{"project":" "}}),
            serde_json::json!({"operation":"listTaskQuestions","input":{"project":"..","task_id":"task"}}),
            serde_json::json!({"operation":"pendingReviews","project":"."}),
        ] {
            assert!(call(input).request(&base).is_err());
        }
        for value in [
            serde_json::json!({"operation":"pendingReviews"}),
            serde_json::json!({"operation":"listOpenTaskQuestions","project":"demo","input":{}}),
            serde_json::json!({"operation":"askTaskQuestion","input":{"project":"demo"}}),
            serde_json::json!({
                "operation": "answerTaskQuestion", "input":{
                    "project":"demo", "task_id":"task", "question_id":"q", "attempt":1,
                    "lease_generation":1, "body":"answer"
                }
            }),
        ] {
            assert!(serde_json::from_value::<HubWorkbenchCall>(value).is_err());
        }
    }
}
