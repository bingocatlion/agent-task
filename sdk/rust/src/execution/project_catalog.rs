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
pub enum ProjectCatalogCall {
    ListBusinessDomains,
    SaveBusinessDomain {
        create_only: Option<bool>,
        input: BusinessDomainInput,
    },
    AssignProjectBusinessDomain {
        project_id: String,
        input: BusinessDomainAssignmentInput,
    },
    GetProjectBusinessDomainHistory {
        project_id: String,
    },
    ListRepositories,
    GetRepository {
        repository_id: String,
    },
    CreateRepository {
        input: RepositoryInput,
    },
    UpdateRepository {
        input: RepositoryInput,
    },
    DeleteRepository {
        repository_id: String,
    },
    ListHttpHosts,
    ListHttpsHosts,
    ListJoinRequests {
        project_id: Option<String>,
        status: Option<String>,
    },
    RequestJoin {
        project_id: String,
        input: JoinRequestInput,
    },
    ReviewJoinRequest {
        request_id: String,
        approve: bool,
        input: Option<JoinReviewInput>,
    },
    WithdrawJoinRequest {
        request_id: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BusinessDomainInput {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    active: bool,
    // Preserve null versus [] when a manager round-trips the protected roster.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    manager_ids: Option<Vec<i64>>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    viewer_ids: Option<Vec<i64>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BusinessDomainAssignmentInput {
    business_domain_id: String,
    expected_domain_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepositoryInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repo_url: Option<String>,
    // Preserve branch, hosting and workspace settings from existing forms.
    #[serde(flatten)]
    settings: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
pub struct JoinRequestInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct JoinReviewInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
}

impl ProjectCatalogCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resource, body) = match self {
            Self::ListBusinessDomains => (Operation::ListBusinessDomains, None, None),
            Self::SaveBusinessDomain { input, .. } => (
                Operation::SaveBusinessDomain,
                None,
                Some(encode_body(input)?),
            ),
            Self::AssignProjectBusinessDomain { project_id, input } => (
                Operation::AssignProjectBusinessDomain,
                Some(project_id.as_str()),
                Some(encode_body(input)?),
            ),
            Self::GetProjectBusinessDomainHistory { project_id } => (
                Operation::GetProjectBusinessDomainHistory,
                Some(project_id.as_str()),
                None,
            ),
            Self::ListRepositories => (Operation::ListRepositories, None, None),
            Self::GetRepository { repository_id } => {
                (Operation::GetRepository, Some(repository_id.as_str()), None)
            }
            Self::CreateRepository { input } => {
                (Operation::CreateRepository, None, Some(encode_body(input)?))
            }
            Self::UpdateRepository { input } => {
                (Operation::UpsertRepository, None, Some(encode_body(input)?))
            }
            Self::DeleteRepository { .. } => (Operation::DeleteRepository, None, None),
            Self::ListHttpHosts => (Operation::ListGitHTTPHostChoices, None, None),
            Self::ListHttpsHosts => (Operation::ListGitHTTPSHostChoices, None, None),
            Self::ListJoinRequests { .. } => (Operation::ListProjectJoinRequests, None, None),
            Self::RequestJoin { project_id, input } => (
                Operation::CreateProjectJoinRequest,
                Some(project_id.as_str()),
                Some(encode_body(input)?),
            ),
            Self::ReviewJoinRequest {
                request_id,
                approve,
                input,
            } => (
                if *approve {
                    Operation::ApproveProjectJoinRequest
                } else {
                    Operation::RejectProjectJoinRequest
                },
                Some(request_id.as_str()),
                input.as_ref().map(encode_body).transpose()?,
            ),
            Self::WithdrawJoinRequest { request_id } => (
                Operation::WithdrawProjectJoinRequest,
                Some(request_id.as_str()),
                None,
            ),
        };
        let mut request = read_request(
            operation,
            base,
            resource.as_slice(),
            "application/json",
            false,
        )?;
        request.body = body;
        match self {
            Self::SaveBusinessDomain {
                create_only: Some(value),
                ..
            } => {
                request
                    .url
                    .query_pairs_mut()
                    .append_pair("createOnly", if *value { "true" } else { "false" });
            }
            Self::DeleteRepository { repository_id } => {
                request
                    .url
                    .query_pairs_mut()
                    .append_pair("id", repository_id);
            }
            Self::ListJoinRequests { project_id, status } => {
                for (name, value) in [("projectId", project_id), ("status", status)] {
                    if let Some(value) = value {
                        request.url.query_pairs_mut().append_pair(name, value);
                    }
                }
            }
            _ => {}
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn business_domains_preserve_create_only_rosters_and_expected_assignment() {
        let compile = |call: Value| {
            let workbench: crate::execution::WorkbenchCall =
                serde_json::from_value(json!({"operation":"projectCatalog","call":call})).unwrap();
            workbench
                .request(&Url::parse("https://example.test/team/mantis/").unwrap())
                .unwrap()
        };
        let list = compile(json!({"action":"listBusinessDomains"}));
        assert_eq!(list.method, "GET");
        assert_eq!(list.url.path(), "/team/mantis/api/business-domains");
        assert!(list.body.is_none() && list.url.query().is_none());
        let domain = json!({"id":"ops","name":"Operations","active":false,"managerIds":[7],"viewerIds":null});
        let save = compile(json!({"action":"saveBusinessDomain","createOnly":true,"input":domain}));
        assert_eq!(save.method, "PUT");
        assert_eq!(save.url.path(), list.url.path());
        assert_eq!(save.url.query(), Some("createOnly=true"));
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            domain
        );
        let edit = compile(json!({"action":"saveBusinessDomain","input":domain}));
        assert!(edit.url.query().is_none());
        let change = json!({"businessDomainId":"","expectedDomainId":"ops","reason":"Clear"});
        let assign = compile(
            json!({"action":"assignProjectBusinessDomain","projectId":"team / test","input":change}),
        );
        assert_eq!(assign.method, "PUT");
        assert_eq!(
            assign.url.path(),
            "/team/mantis/api/projects/team%20%2F%20test/business-domain"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&assign.body.unwrap()).unwrap(),
            change
        );
        let history =
            compile(json!({"action":"getProjectBusinessDomainHistory","projectId":"team / test"}));
        assert_eq!(history.method, "GET");
        assert_eq!(history.url.path(), format!("{}/history", assign.url.path()));
        assert!(history.body.is_none() && history.url.query().is_none());
        for invalid in [
            json!({"action":"assignProjectBusinessDomain","projectId":"team","input":{"businessDomainId":"ops"}}),
            json!({"action":"saveBusinessDomain","input":{"id":"ops","name":"Ops","active":true,"viewerIds":[]}}),
        ] {
            assert!(serde_json::from_value::<ProjectCatalogCall>(invalid).is_err());
        }
    }

    #[test]
    fn preserves_catalog_filters_and_legacy_repository_fields() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let request = |call| {
            serde_json::from_value::<ProjectCatalogCall>(call)
                .unwrap()
                .request(&base)
                .unwrap()
        };
        let deleted = request(json!({"action": "deleteRepository", "repositoryId": "repo + #1"}));
        assert_eq!(deleted.method, "DELETE");
        assert_eq!(deleted.url.path(), "/team/mantis/api/repositories");
        assert_eq!(deleted.url.query(), Some("id=repo+%2B+%231"));
        let updated = request(json!({
            "action": "updateRepository",
            "input": {"id": "repo-1", "projectId": "team", "repoUrl": "git@example.com:team/repo.git",
                "workBranchNaming": {"mode": "prefix", "prefix": "feature/"}}
        }));
        assert_eq!(updated.method, "PUT");
        assert_eq!(
            serde_json::from_str::<Value>(updated.body.as_deref().unwrap()).unwrap(),
            json!({"id": "repo-1", "projectId": "team", "repoUrl": "git@example.com:team/repo.git",
                "workBranchNaming": {"mode": "prefix", "prefix": "feature/"}})
        );
        let pending = request(
            json!({"action": "listJoinRequests", "projectId": "team #1", "status": "pending"}),
        );
        assert_eq!(
            pending.url.query(),
            Some("projectId=team+%231&status=pending")
        );
        let approved = request(json!({
            "action": "reviewJoinRequest", "requestId": "9007199254740993", "approve": true,
            "input": {"role": "viewer"}
        }));
        assert_eq!(
            approved.url.path(),
            "/team/mantis/api/project-join-requests/9007199254740993/approve"
        );
        assert_eq!(approved.body.as_deref(), Some(r#"{"role":"viewer"}"#));
        let rejected =
            request(json!({"action": "reviewJoinRequest", "requestId": "1", "approve": false}));
        assert_eq!(
            rejected.url.path(),
            "/team/mantis/api/project-join-requests/1/reject"
        );
        assert!(rejected.body.is_none());
    }
}
