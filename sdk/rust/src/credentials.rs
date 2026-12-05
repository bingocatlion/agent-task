//! Owner operations for credentials attached to an existing Agent.

use super::{Error, HubClient, Identity};
use reqwest::Method;
use serde::{Deserialize, Serialize};

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

    #[tokio::test]
    async fn sends_issuance_request_ids_for_plain_and_scoped_credentials() {
        for scoped in [false, true] {
            let (base, server) = serve_once(
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"agent_id":"worker","name":"Test","owner":false,"token":"fixture-issued","token_id":"token_test","generation":2,"label":"Workstation","expires_at":"2030-01-01T00:00:00Z"}"#,
                ),
                move |line, _, body| {
                    assert_eq!(line, "POST /api/hub/v1/agents/worker/credentials HTTP/1.1");
                    let draft: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(draft["request_id"], "fixture-issue");
                    assert_eq!(draft["project"], "demo");
                    assert_eq!(draft["channel"], "mcp");
                    assert_eq!(draft["lifetime_seconds"], 600);
                    assert_eq!(draft.get("permissions").is_some(), scoped);
                },
            );
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            let issued = if scoped {
                let permissions = [CredentialPermission {
                    resource: "task".into(),
                    resource_id: "task-a".into(),
                    action: "read".into(),
                    channel: CredentialChannel::Mcp,
                }];
                let draft = ResourceCredentialDraft {
                    label: "Workstation",
                    lifetime_seconds: Some(600),
                    channel: Some(CredentialChannel::Mcp),
                    project: Some("demo"),
                    permissions: &permissions,
                };
                hub.issue_agent_resource_credential_with_request_id(
                    "worker",
                    &draft,
                    "fixture-issue",
                )
                .await
            } else {
                hub.issue_agent_credential_with_request_id(
                    "worker",
                    "Workstation",
                    Some(600),
                    Some(CredentialChannel::Mcp),
                    Some("demo"),
                    "fixture-issue",
                )
                .await
            }
            .unwrap();
            assert_eq!(issued.token_id, "token_test");
            server.join().unwrap();
        }
    }

    #[tokio::test]
    async fn sends_the_same_revocation_request_id_on_each_attempt() {
        for _ in 0..2 {
            let (base, server) = serve_once(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
                |line, _, body| {
                    assert_eq!(
                        line,
                        "DELETE /api/hub/v1/agents/worker/credentials/token-a?request_id=fixture-revoke HTTP/1.1"
                    );
                    assert!(body.is_empty());
                },
            );
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            hub.revoke_agent_credential_with_request_id("worker", "token-a", "fixture-revoke")
                .await
                .unwrap();
            server.join().unwrap();
        }
    }

    #[tokio::test]
    async fn sends_the_same_agent_deactivation_id_on_retry() {
        for _ in 0..2 {
            let (base, server) = serve_once(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
                |line, _, body| {
                    assert_eq!(
                        line,
                        "DELETE /api/hub/v1/agents/worker?request_id=fixture-deactivate HTTP/1.1"
                    );
                    assert!(body.is_empty());
                },
            );
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            hub.revoke_agent("worker", Some("fixture-deactivate"))
                .await
                .unwrap();
            server.join().unwrap();
        }
    }

    #[tokio::test]
    async fn sends_agent_and_reviewer_creation_request_ids() {
        for (route, scope) in [("agents", Some("write")), ("reviewers", None)] {
            let (base, server) = serve_once(
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"agent_id":"worker","name":"Worker","owner":false,"reviewer":true,"token":"fixture-issued","expires_at":"2030-01-01T00:00:00Z"}"#,
                ),
                move |line, _, body| {
                    assert_eq!(line, format!("POST /api/hub/v1/{route} HTTP/1.1"));
                    let draft: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(draft["request_id"], "fixture-create");
                    assert_eq!(draft["project"], "demo");
                    assert_eq!(draft["name"], "Worker");
                    assert_eq!(
                        draft.get("scope").and_then(serde_json::Value::as_str),
                        scope
                    );
                },
            );
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            let created = if let Some(scope) = scope {
                hub.create_agent("demo", "Worker", scope, Some("fixture-create"))
                    .await
            } else {
                hub.create_reviewer("demo", "Worker", Some("fixture-create"))
                    .await
            }
            .unwrap();
            assert_eq!(created.identity.agent_id, "worker");
            assert!(created.reviewer);
            server.join().unwrap();
        }
    }

    #[tokio::test]
    async fn sends_project_grant_revisions_and_request_ids_as_flat_json() {
        for method in ["PUT", "DELETE", "DELETE"] {
            let (base, server) = serve_once(
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"project":"demo","scope":"read","reviewer":true,"enabled":true,"primary":false,"version":2}"#,
                ),
                move |line, _, body| {
                    assert_eq!(
                        line,
                        format!("{method} /api/hub/v1/agents/worker/project-grants/demo HTTP/1.1")
                    );
                    let draft: serde_json::Value = serde_json::from_slice(body).unwrap();
                    let expected = if method == "PUT" {
                        serde_json::json!({"scope":"read", "reviewer":true, "expected_version":1, "request_id":"grant-demo"})
                    } else {
                        serde_json::json!({"expected_version":2, "request_id":"revoke-demo"})
                    };
                    assert_eq!(draft, expected);
                },
            );
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            let saved = if method == "PUT" {
                let draft = ProjectGrantDraft {
                    scope: "read",
                    reviewer: true,
                    expected_version: 1,
                };
                hub.put_agent_project_grant_with_request(
                    "worker",
                    "demo",
                    &draft,
                    Some("grant-demo"),
                )
                .await
            } else {
                hub.revoke_agent_project_grant_with_request(
                    "worker",
                    "demo",
                    2,
                    Some("revoke-demo"),
                )
                .await
            }
            .unwrap();
            assert_eq!(saved.version, 2);
            server.join().unwrap();
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CredentialState {
    Active,
    Expired,
    Revoked,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CredentialChannel {
    Both,
    Rest,
    Mcp,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CredentialPermission {
    pub resource: String,
    pub resource_id: String,
    pub action: String,
    pub channel: CredentialChannel,
}

#[derive(Debug, Serialize)]
pub struct ResourceCredentialDraft<'a> {
    pub label: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifetime_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<CredentialChannel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<&'a str>,
    pub permissions: &'a [CredentialPermission],
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct CredentialRecord {
    pub token_id: String,
    pub generation: u64,
    pub label: String,
    pub channel: Option<CredentialChannel>,
    pub project: Option<String>,
    #[serde(default)]
    pub permissions: Vec<CredentialPermission>,
    pub independent: bool,
    pub expires_at: String,
    pub revoked_at: Option<String>,
    pub last_used_at: Option<String>,
    pub state: CredentialState,
}

#[derive(Debug, Deserialize)]
pub struct CredentialPage {
    pub items: Vec<CredentialRecord>,
    pub next_before_generation: Option<u64>,
}

/// The secret returned only at issuance. This type omits Debug deliberately.
#[derive(Deserialize)]
pub struct IssuedCredential {
    #[serde(flatten)]
    pub identity: Identity,
    pub token: String,
    pub token_id: String,
    pub generation: u64,
    pub label: String,
    pub channel: Option<CredentialChannel>,
    pub expires_at: String,
}

/// A newly created Agent and its primary credential. This type omits Debug deliberately.
#[derive(Deserialize)]
pub struct CreatedAgent {
    #[serde(flatten)]
    pub identity: Identity,
    pub token: String,
    pub expires_at: String,
    #[serde(default)]
    pub reviewer: bool,
}

#[derive(Serialize)]
struct AgentCreationDraft<'a> {
    project: &'a str,
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
}

#[derive(Serialize)]
struct CredentialDraft<'a> {
    label: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    lifetime_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<CredentialChannel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct AgentProjectGrant {
    pub project: String,
    pub scope: String,
    pub reviewer: bool,
    pub enabled: bool,
    pub primary: bool,
    pub version: u64,
}

#[derive(Debug, Deserialize)]
pub struct AgentProjectGrants {
    pub items: Vec<AgentProjectGrant>,
}

#[derive(Debug, Serialize)]
pub struct ProjectGrantDraft<'a> {
    pub scope: &'a str,
    pub reviewer: bool,
    pub expected_version: u64,
}

impl HubClient {
    pub async fn create_agent(
        &self,
        project: &str,
        name: &str,
        scope: &str,
        request_id: Option<&str>,
    ) -> Result<CreatedAgent, Error> {
        let endpoint = self.endpoint(&["agents"])?;
        let draft = AgentCreationDraft {
            project,
            name,
            scope: Some(scope),
            request_id,
        };
        self.transport
            .json(Method::POST, endpoint, Some(&draft))
            .await
    }

    pub async fn create_reviewer(
        &self,
        project: &str,
        name: &str,
        request_id: Option<&str>,
    ) -> Result<CreatedAgent, Error> {
        let endpoint = self.endpoint(&["reviewers"])?;
        let draft = AgentCreationDraft {
            project,
            name,
            scope: None,
            request_id,
        };
        self.transport
            .json(Method::POST, endpoint, Some(&draft))
            .await
    }

    /// Issues a credential with a nonempty, explicit allowlist for named resources.
    pub async fn issue_agent_resource_credential(
        &self,
        agent: &str,
        input: &ResourceCredentialDraft<'_>,
    ) -> Result<IssuedCredential, Error> {
        self.post(&["agents", agent, "credentials"], input).await
    }

    /// Reuses a caller-provided request ID to recover a scoped token after an interrupted response.
    pub async fn issue_agent_resource_credential_with_request_id(
        &self,
        agent: &str,
        input: &ResourceCredentialDraft<'_>,
        request_id: &str,
    ) -> Result<IssuedCredential, Error> {
        #[derive(Serialize)]
        struct RecoverableDraft<'a> {
            #[serde(flatten)]
            input: &'a ResourceCredentialDraft<'a>,
            request_id: &'a str,
        }
        self.post(
            &["agents", agent, "credentials"],
            &RecoverableDraft { input, request_id },
        )
        .await
    }

    /// Lists a page of credential metadata. Pass its cursor to read older generations.
    pub async fn agent_credentials(
        &self,
        agent: &str,
        before_generation: Option<u64>,
    ) -> Result<CredentialPage, Error> {
        let mut endpoint = self.endpoint(&["agents", agent, "credentials"])?;
        if let Some(before) = before_generation {
            endpoint
                .query_pairs_mut()
                .append_pair("before_generation", &before.to_string());
        }
        self.transport
            .json(Method::GET, endpoint, None::<&()>)
            .await
    }

    /// Issues a new independent credential with the Agent's existing project role.
    pub async fn issue_agent_credential(
        &self,
        agent: &str,
        label: &str,
        lifetime_seconds: Option<u64>,
    ) -> Result<IssuedCredential, Error> {
        self.issue_credential(agent, label, lifetime_seconds, None, None, None)
            .await
    }

    /// Issues an independent credential restricted to the selected channel.
    pub async fn issue_agent_credential_for_channel(
        &self,
        agent: &str,
        label: &str,
        lifetime_seconds: Option<u64>,
        channel: CredentialChannel,
    ) -> Result<IssuedCredential, Error> {
        self.issue_credential(agent, label, lifetime_seconds, Some(channel), None, None)
            .await
    }

    /// Issues an independent credential pinned to an existing project grant.
    pub async fn issue_agent_credential_for_project(
        &self,
        agent: &str,
        project: &str,
        label: &str,
        lifetime_seconds: Option<u64>,
        channel: Option<CredentialChannel>,
    ) -> Result<IssuedCredential, Error> {
        self.issue_credential(agent, label, lifetime_seconds, channel, Some(project), None)
            .await
    }

    /// Recovers independent issuance for the same project, channel and lifetime using a stable ID.
    pub async fn issue_agent_credential_with_request_id(
        &self,
        agent: &str,
        label: &str,
        lifetime_seconds: Option<u64>,
        channel: Option<CredentialChannel>,
        project: Option<&str>,
        request_id: &str,
    ) -> Result<IssuedCredential, Error> {
        self.issue_credential(
            agent,
            label,
            lifetime_seconds,
            channel,
            project,
            Some(request_id),
        )
        .await
    }

    async fn issue_credential(
        &self,
        agent: &str,
        label: &str,
        lifetime_seconds: Option<u64>,
        channel: Option<CredentialChannel>,
        project: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<IssuedCredential, Error> {
        self.post(
            &["agents", agent, "credentials"],
            &CredentialDraft {
                label,
                lifetime_seconds,
                channel,
                project,
                request_id,
            },
        )
        .await
    }

    /// Disables an Agent. Reuse the request ID to recover the original acknowledgment.
    pub async fn revoke_agent(&self, agent: &str, request_id: Option<&str>) -> Result<(), Error> {
        let mut endpoint = self.endpoint(&["agents", agent])?;
        if let Some(request_id) = request_id {
            endpoint
                .query_pairs_mut()
                .append_pair("request_id", request_id);
        }
        let _: serde_json::Value = self
            .transport
            .json(Method::DELETE, endpoint, None::<&()>)
            .await?;
        Ok(())
    }

    /// Revokes one credential by its catalog ID.
    pub async fn revoke_agent_credential(&self, agent: &str, token_id: &str) -> Result<(), Error> {
        self.revoke_credential(agent, token_id, None).await
    }

    /// Revokes one credential. Reuse the same request ID and arguments after a lost response.
    pub async fn revoke_agent_credential_with_request_id(
        &self,
        agent: &str,
        token_id: &str,
        request_id: &str,
    ) -> Result<(), Error> {
        self.revoke_credential(agent, token_id, Some(request_id))
            .await
    }

    async fn revoke_credential(
        &self,
        agent: &str,
        token_id: &str,
        request_id: Option<&str>,
    ) -> Result<(), Error> {
        let mut endpoint = self.endpoint(&["agents", agent, "credentials", token_id])?;
        if let Some(request_id) = request_id {
            endpoint
                .query_pairs_mut()
                .append_pair("request_id", request_id);
        }
        let _: serde_json::Value = self
            .transport
            .json(Method::DELETE, endpoint, None::<&()>)
            .await?;
        Ok(())
    }

    pub async fn agent_project_grants(&self, agent: &str) -> Result<AgentProjectGrants, Error> {
        let endpoint = self.endpoint(&["agents", agent, "project-grants"])?;
        self.transport
            .json(Method::GET, endpoint, None::<&()>)
            .await
    }

    pub async fn put_agent_project_grant(
        &self,
        agent: &str,
        project: &str,
        grant: &ProjectGrantDraft<'_>,
    ) -> Result<AgentProjectGrant, Error> {
        self.put_agent_project_grant_with_request(agent, project, grant, None)
            .await
    }

    pub async fn put_agent_project_grant_with_request(
        &self,
        agent: &str,
        project: &str,
        grant: &ProjectGrantDraft<'_>,
        request_id: Option<&str>,
    ) -> Result<AgentProjectGrant, Error> {
        #[derive(Serialize)]
        struct Command<'a> {
            #[serde(flatten)]
            grant: &'a ProjectGrantDraft<'a>,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        let endpoint = self.endpoint(&["agents", agent, "project-grants", project])?;
        self.transport
            .json(Method::PUT, endpoint, Some(&Command { grant, request_id }))
            .await
    }

    pub async fn revoke_agent_project_grant(
        &self,
        agent: &str,
        project: &str,
        expected_version: u64,
    ) -> Result<AgentProjectGrant, Error> {
        self.revoke_agent_project_grant_with_request(agent, project, expected_version, None)
            .await
    }

    pub async fn revoke_agent_project_grant_with_request(
        &self,
        agent: &str,
        project: &str,
        expected_version: u64,
        request_id: Option<&str>,
    ) -> Result<AgentProjectGrant, Error> {
        #[derive(Serialize)]
        struct Command<'a> {
            expected_version: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        let endpoint = self.endpoint(&["agents", agent, "project-grants", project])?;
        self.transport
            .json(
                Method::DELETE,
                endpoint,
                Some(&Command {
                    expected_version,
                    request_id,
                }),
            )
            .await
    }
}
