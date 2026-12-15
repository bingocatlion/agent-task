// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, admin::CatalogInput, encode_body, read_request};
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
pub enum WorkflowCall {
    List {
        project_id: Option<String>,
        search: Option<String>,
    },
    Get {
        workflow_id: String,
    },
    Delete {
        workflow_id: String,
    },
    Save {
        input: WorkflowInput,
    },
    Clone {
        workflow_id: String,
        input: WorkflowClone,
    },
    Publish {
        workflow_id: String,
    },
    ListRevisions {
        workflow_id: String,
    },
    GetRevision {
        workflow_id: String,
        revision_id: String,
    },
    RestoreRevision {
        workflow_id: String,
        revision_id: String,
    },
    ListAgents {
        project_id: Option<String>,
    },
    ListSandboxes {
        project_id: Option<String>,
    },
    ListTemplateAgents {
        workflow_id: String,
    },
    SaveTemplateAgent {
        workflow_id: String,
        input: CatalogInput,
    },
    ExecutorRequirements {
        workflow_id: String,
        project_id: Option<String>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowInput {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<i64>,
    nodes: Vec<WorkflowNode>,
    edges: Vec<WorkflowEdge>,
    // Settings and extensions from older editors must survive a save.
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
struct WorkflowNode {
    id: String,
    name: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
struct WorkflowEdge {
    id: String,
    source: String,
    target: String,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowClone {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sandbox_profile_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_select_sandbox: Option<bool>,
}

impl WorkflowCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resources, body): (_, Vec<&str>, _) = match self {
            Self::List { .. } => (Operation::ListWorkflows, vec![], None),
            Self::Get { workflow_id } => (Operation::GetWorkflow, vec![workflow_id], None),
            Self::Delete { workflow_id } => (Operation::DeleteWorkflow, vec![workflow_id], None),
            Self::Save { input } => (Operation::UpsertWorkflow, vec![], Some(encode_body(input)?)),
            Self::Clone { workflow_id, input } => (
                Operation::CloneWorkflow,
                vec![workflow_id],
                Some(encode_body(input)?),
            ),
            Self::Publish { workflow_id } => (
                Operation::PublishWorkflow,
                vec![workflow_id],
                Some("{}".into()),
            ),
            Self::ListRevisions { workflow_id } => {
                (Operation::ListWorkflowRevisions, vec![workflow_id], None)
            }
            Self::GetRevision {
                workflow_id,
                revision_id,
            } => (
                Operation::GetWorkflowRevision,
                vec![workflow_id, revision_id],
                None,
            ),
            Self::RestoreRevision {
                workflow_id,
                revision_id,
            } => (
                Operation::RestoreWorkflowRevision,
                vec![workflow_id, revision_id],
                Some("{}".into()),
            ),
            Self::ListAgents { .. } => (Operation::ListAgents, vec![], None),
            Self::ListSandboxes { .. } => (Operation::ListSandboxProfiles, vec![], None),
            Self::ListTemplateAgents { workflow_id } => (
                Operation::ListWorkflowTemplateAgents,
                vec![workflow_id],
                None,
            ),
            Self::SaveTemplateAgent { workflow_id, input } => (
                Operation::SaveWorkflowTemplateAgent,
                vec![workflow_id],
                Some(encode_body(input)?),
            ),
            Self::ExecutorRequirements { workflow_id, .. } => (
                Operation::GetWorkflowExecutorRequirements,
                vec![workflow_id],
                None,
            ),
        };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.no_store = matches!(self, Self::ExecutorRequirements { .. });
        request.body = body;
        match self {
            Self::List { project_id, .. }
            | Self::ListAgents { project_id }
            | Self::ListSandboxes { project_id }
            | Self::ExecutorRequirements { project_id, .. } => {
                if let Some(project) = project_id.as_deref().filter(|value| !value.is_empty()) {
                    request
                        .url
                        .query_pairs_mut()
                        .append_pair("projectId", project);
                }
            }
            _ => {}
        }
        if let Self::List {
            search: Some(search),
            ..
        } = self
        {
            request.url.query_pairs_mut().append_pair("q", search);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn saves_workflow_metadata_and_nested_node_fields_losslessly() {
        let input = json!({
            "id":"loop-a", "name":"Delivery", "projectId": "team", "revision":7,
            "publishedRevision":6, "collaborationMode":"group", "notifications":[{"botId":"ops","events":["failed"]}],
            "nodes":[{"id":"script", "name":"Check","type":"script","script":"echo ok","position":{"x":12,"y":48},
                "artifactOutputs":[{"name":"result","path":"out.txt","required":true}]}],
            "edges":[{"id":"next","source":"script","target":"approve","when":"success","condition":{"enabled":true}}]
        });
        let call: WorkflowCall =
            serde_json::from_value(json!({"action":"save", "input":input})).unwrap();
        let request = call
            .request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap();
        assert_eq!(request.method, "PUT");
        assert_eq!(request.url.path(), "/team/mantis/api/workflows");
        assert_eq!(
            serde_json::from_str::<Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn encodes_the_workflow_and_revision_as_separate_resources() {
        let call: WorkflowCall = serde_json::from_value(json!({
            "action":"restoreRevision", "workflowId":"team#flow", "revisionId":"frozen/2"
        }))
        .unwrap();
        let request = call
            .request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/workflows/team%23flow/revisions/frozen%2F2/restore"
        );
        assert_eq!(request.body.as_deref(), Some("{}"));
    }

    #[test]
    fn executor_requirements_use_private_lookup_without_client_caching() {
        let call: WorkflowCall = serde_json::from_value(json!({
            "action": "executorRequirements", "workflowId": "template + 1", "projectId": "project#2"
        }))
        .unwrap();
        let request = call
            .request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap();
        assert_eq!(request.method, "GET");
        assert!(request.no_store);
        assert!(!request.streaming);
        assert_eq!(
            request.url.as_str(),
            "https://example.test/team/mantis/api/workflows/template%20+%201/executor-requirements?projectId=project%232"
        );
    }
}
