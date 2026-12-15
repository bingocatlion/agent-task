//! Typed REST clients for Mantis Hub and the execution platform.

pub mod checklists;
pub mod credentials;
pub mod documents;
pub mod execution;
mod execution_routes;
pub mod hub_workbench;
pub mod leases;
pub mod memory;
pub mod platform;
pub mod project_rules;
pub mod repositories;
pub mod task_commands;

#[cfg(target_arch = "wasm32")]
mod execution_web;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod test_support;

use reqwest::Method;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;
use url::{Host, Url};

const API: &[&str] = &["api", "hub", "v1"];

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid Mantis endpoint: {0}")]
    Endpoint(#[from] url::ParseError),
    #[error("invalid Mantis client configuration: {0}")]
    Configuration(&'static str),
    #[error("Mantis transport failed")]
    Transport(#[source] reqwest::Error),
    #[error("Mantis {code}, HTTP {status}: {message}")]
    Api {
        status: u16,
        code: String,
        message: String,
        request_id: Option<String>,
    },
    #[error("the execution platform returned a run outside the expected project")]
    ProjectMismatch,
    #[error("the execution platform returned different run coordinates")]
    RunMismatch,
    #[error("the artifact is not listed on the selected run")]
    ArtifactNotFound,
    #[error("Hub returned different checklist confirmation coordinates")]
    ChecklistConfirmationMismatch,
}

#[derive(Debug, Default, Deserialize)]
struct Fault {
    code: Option<serde_json::Value>,
    error: Option<serde_json::Value>,
    message: Option<serde_json::Value>,
    #[serde(rename = "requestId")]
    camel_request_id: Option<serde_json::Value>,
    request_id: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Identity {
    pub agent_id: String,
    pub project: Option<String>,
    pub name: String,
    pub owner: bool,
    pub scope: Option<String>,
}

/// The authenticated Hub API negotiation response.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Capabilities {
    pub api_version: String,
    pub mcp_path: String,
    pub mcp_transports: Vec<String>,
    pub mcp_tools: Vec<String>,
    #[serde(default)]
    pub independent_credentials: bool,
    #[serde(default)]
    pub credential_channels: bool,
    #[serde(default)]
    pub agent_project_grants: bool,
    #[serde(default)]
    pub credential_permissions: bool,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Project {
    pub id: String,
    pub deps_unblock_on: String,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
pub struct EnrollmentCode {
    pub code: String,
    pub expires_at: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Task {
    pub id: String,
    pub project: String,
    pub change: String,
    pub spec_key: String,
    pub title: String,
    pub status: String,
    pub attempt: u64,
    pub priority: i32,
    pub claimed_by: Option<String>,
    pub lease_until: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Snapshot {
    pub next_step: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub branch: String,
    #[serde(default)]
    pub commit: String,
    #[serde(default)]
    pub artifacts: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Note {
    pub author: String,
    pub kind: String,
    pub body: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct DocumentMeta {
    pub project: String,
    pub change: Option<String>,
    pub task_id: Option<String>,
    pub name: String,
    pub version: u32,
    pub media_type: String,
    pub author: String,
    pub created_at: String,
    pub size: usize,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TaskDetail {
    #[serde(flatten)]
    pub task: Task,
    pub snapshot: Option<Snapshot>,
    pub snapshot_author: Option<String>,
    #[serde(default)]
    pub documents: Vec<DocumentMeta>,
    pub notes: Vec<Note>,
    pub review_feedback: Option<String>,
}

#[derive(Clone, Deserialize)]
pub struct Claim {
    #[serde(flatten)]
    pub detail: TaskDetail,
    claim_token: String,
    lease_generation: Option<u64>,
}

impl Claim {
    /// Returns the generation when the connected Hub supports lease recovery.
    pub fn lease_generation(&self) -> Option<u64> {
        self.lease_generation
    }

    /// Returns a lease reference for use by this Agent.
    pub fn lease(&self) -> Lease<'_> {
        Lease {
            project: &self.detail.task.project,
            task_id: &self.detail.task.id,
            claim_token: &self.claim_token,
        }
    }
}

#[derive(Clone, Copy, Serialize)]
pub struct Lease<'a> {
    pub project: &'a str,
    pub task_id: &'a str,
    pub claim_token: &'a str,
}

#[derive(Serialize)]
pub struct Handoff<'a> {
    #[serde(flatten)]
    pub lease: Lease<'a>,
    pub to_status: &'a str,
    pub note: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<&'a Snapshot>,
    pub claim_next: bool,
    pub request_id: &'a str,
}

#[derive(Clone, Deserialize)]
pub struct HandoffResult {
    pub task: TaskDetail,
    pub next: Option<Claim>,
}

/// A verdict tied to the exact task submission the reviewer inspected.
#[derive(Debug, Clone, Serialize)]
pub struct ReviewSubmission<'a> {
    pub project: &'a str,
    pub task_id: &'a str,
    pub verdict: &'a str,
    pub note: &'a str,
    pub expected_submission_revision: u64,
    pub review_request_id: &'a str,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Event {
    pub cursor: u64,
    pub task_id: Option<String>,
    pub actor: String,
    pub kind: String,
    pub status: Option<String>,
    pub at: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct EventPage {
    pub items: Vec<Event>,
    pub next_cursor: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Plan {
    pub change: String,
    pub goal: String,
    pub updated_at: String,
    pub task_count: u32,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct MemoryQuery<'a> {
    pub project: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<&'a str>,
}

#[derive(Clone, Serialize)]
pub struct SaveMemory<'a> {
    #[serde(flatten)]
    pub query: MemoryQuery<'a>,
    pub body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claim_token: Option<&'a str>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Memory {
    pub project: String,
    pub scope: String,
    pub key: String,
    pub body: String,
    pub author: String,
    pub version: u32,
}

#[derive(Clone)]
struct Transport {
    base: Url,
    token: String,
    http: reqwest::Client,
}

impl Transport {
    fn new(base: &str, token: impl Into<String>) -> Result<Self, Error> {
        let base = Url::parse(base)?;
        let loopback = match base.host() {
            Some(Host::Domain(name)) => name == "localhost",
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        };
        if (base.scheme() != "https" && !(base.scheme() == "http" && loopback))
            || base.host().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(Error::Configuration("use HTTPS for remote Mantis URLs"));
        }
        let token = token.into();
        if token.is_empty() || token.chars().any(char::is_whitespace) {
            return Err(Error::Configuration("a bearer token is required"));
        }
        let http = reqwest::Client::builder();
        #[cfg(not(target_arch = "wasm32"))]
        let http = http
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(30));
        #[cfg(not(target_arch = "wasm32"))]
        let http = if base.scheme() == "http" {
            http.no_proxy()
        } else {
            http
        };
        let http = http.build().map_err(Error::Transport)?;
        Ok(Self { base, token, http })
    }

    fn endpoint(&self, root: &[&str], fields: &[&str]) -> Result<Url, Error> {
        let mut url = self.base.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| Error::Configuration("URL has no path"))?;
            path.pop_if_empty().extend(root);
            for field in fields {
                if field.is_empty() || *field == "." || *field == ".." {
                    return Err(Error::Configuration("invalid path segment"));
                }
                path.push(field);
            }
        }
        Ok(url)
    }

    async fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<&impl Serialize>,
    ) -> Result<reqwest::Response, Error> {
        let mut request = self.http.request(method, url).bearer_auth(&self.token);
        if let Some(body) = body {
            request = request.json(body);
        }
        self.send(request).await
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response, Error> {
        let response = request.send().await.map_err(Error::Transport)?;
        let status = response.status();
        if !status.is_success() {
            let request_id = response
                .headers()
                .get("x-request-id")
                .and_then(|header| header.to_str().ok())
                .map(str::to_owned);
            let fault = response.json::<Fault>().await.unwrap_or_default();
            let code = match fault.code {
                Some(serde_json::Value::String(code)) => code,
                Some(serde_json::Value::Number(code)) => code.to_string(),
                _ => "HTTP_ERROR".into(),
            };
            let message = fault
                .error
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .or_else(|| fault.message.as_ref().and_then(serde_json::Value::as_str))
                .filter(|message| !message.is_empty())
                .unwrap_or("Mantis returned an unexpected response.")
                .into();
            let request_id = request_id.or_else(|| {
                [fault.camel_request_id, fault.request_id]
                    .iter()
                    .find_map(|value| {
                        value
                            .as_ref()
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned)
                    })
            });
            return Err(Error::Api {
                status: status.as_u16(),
                code,
                message,
                request_id,
            });
        }
        Ok(response)
    }

    async fn json<T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        body: Option<&impl Serialize>,
    ) -> Result<T, Error> {
        self.request(method, url, body)
            .await?
            .json()
            .await
            .map_err(Error::Transport)
    }
}

pub struct HubClient {
    transport: Transport,
}

impl HubClient {
    /// Creates one client for an HTTP loopback or HTTPS Hub endpoint.
    pub fn new(base: &str, token: impl Into<String>) -> Result<Self, Error> {
        Ok(Self {
            transport: Transport::new(base, token)?,
        })
    }

    fn endpoint(&self, fields: &[&str]) -> Result<Url, Error> {
        self.transport.endpoint(API, fields)
    }

    async fn get<T: DeserializeOwned>(&self, path: &[&str]) -> Result<T, Error> {
        self.transport
            .json(Method::GET, self.endpoint(path)?, None::<&()>)
            .await
    }

    async fn post<T: DeserializeOwned>(
        &self,
        path: &[&str],
        body: &impl Serialize,
    ) -> Result<T, Error> {
        self.transport
            .json(Method::POST, self.endpoint(path)?, Some(body))
            .await
    }

    /// Reads the API version, advertised transports and caller-visible tools.
    pub async fn capabilities(&self) -> Result<Capabilities, Error> {
        self.get(&["capabilities"]).await
    }

    /// Claims an exact task ID within a project.
    pub async fn claim_task(&self, project: &str, task_id: &str) -> Result<Claim, Error> {
        self.claim_task_request(project, task_id, None).await
    }

    /// Reuse the same task and request ID to recover an uncertain claim.
    pub async fn claim_task_with_request_id(
        &self,
        project: &str,
        task_id: &str,
        request_id: &str,
    ) -> Result<Claim, Error> {
        self.claim_task_request(project, task_id, Some(request_id))
            .await
    }

    async fn claim_task_request(
        &self,
        project: &str,
        task_id: &str,
        request_id: Option<&str>,
    ) -> Result<Claim, Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            project: &'a str,
            task_id: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        self.post(
            &["tasks", "claim"],
            &Input {
                project,
                task_id,
                request_id,
            },
        )
        .await
    }

    pub async fn whoami(&self) -> Result<Identity, Error> {
        self.get(&["whoami"]).await
    }

    pub async fn identify(&self, machine: &str, model: &str) -> Result<Identity, Error> {
        self.post(
            &["whoami"],
            &serde_json::json!({ "machine": machine, "model": model }),
        )
        .await
    }

    pub async fn projects(&self) -> Result<Vec<Project>, Error> {
        self.get(&["projects"]).await
    }

    /// Reuse the request ID and policy to recover the project after a lost response.
    pub async fn create_project(
        &self,
        id: &str,
        deps_unblock_on: &str,
        request_id: Option<&str>,
    ) -> Result<Project, Error> {
        self.post(
            &["projects"],
            &serde_json::json!({ "id": id, "deps_unblock_on": deps_unblock_on, "request_id": request_id }),
        )
        .await
    }

    /// Reuse the request ID to recover the original unused, unexpired code.
    pub async fn create_enrollment(
        &self,
        project: &str,
        scope: &str,
        require_approval: bool,
        request_id: Option<&str>,
    ) -> Result<EnrollmentCode, Error> {
        let path: &[&str] = if require_approval {
            &["agents", "enrollment", "approval"]
        } else {
            &["agents", "enrollment"]
        };
        self.post(
            path,
            &serde_json::json!({ "project": project, "scope": scope, "request_id": request_id }),
        )
        .await
    }

    pub async fn tasks(&self, project: &str) -> Result<Vec<Task>, Error> {
        self.get(&["projects", project, "tasks"]).await
    }

    pub async fn task(&self, project: &str, id: &str) -> Result<TaskDetail, Error> {
        self.get(&["projects", project, "tasks", id]).await
    }

    pub async fn next_task(
        &self,
        project: &str,
        change: Option<&str>,
    ) -> Result<Option<Claim>, Error> {
        self.post(
            &["tasks", "next"],
            &serde_json::json!({ "project": project, "change": change.unwrap_or("") }),
        )
        .await
    }

    pub async fn heartbeat(&self, lease: Lease<'_>) -> Result<TaskDetail, Error> {
        self.post(&["tasks", "heartbeat"], &lease).await
    }

    pub async fn save_snapshot(
        &self,
        lease: Lease<'_>,
        snapshot: &Snapshot,
    ) -> Result<TaskDetail, Error> {
        self.save_snapshot_request(lease, snapshot, None, None)
            .await
    }

    /// Saves a checkpoint with a stable ID and lease generation for safe retry.
    pub async fn save_snapshot_with_request_id(
        &self,
        lease: Lease<'_>,
        lease_generation: u64,
        snapshot: &Snapshot,
        request_id: &str,
    ) -> Result<TaskDetail, Error> {
        self.save_snapshot_request(lease, snapshot, Some(lease_generation), Some(request_id))
            .await
    }

    async fn save_snapshot_request(
        &self,
        lease: Lease<'_>,
        snapshot: &Snapshot,
        lease_generation: Option<u64>,
        request_id: Option<&str>,
    ) -> Result<TaskDetail, Error> {
        #[derive(Serialize)]
        struct Input<'a> {
            #[serde(flatten)]
            lease: Lease<'a>,
            snapshot: &'a Snapshot,
            #[serde(skip_serializing_if = "Option::is_none")]
            lease_generation: Option<u64>,
            #[serde(skip_serializing_if = "Option::is_none")]
            request_id: Option<&'a str>,
        }
        self.post(
            &["tasks", "snapshot"],
            &Input {
                lease,
                snapshot,
                lease_generation,
                request_id,
            },
        )
        .await
    }

    pub async fn handoff(&self, handoff: &Handoff<'_>) -> Result<HandoffResult, Error> {
        self.post(&["tasks", "handoff"], handoff).await
    }

    pub async fn review(
        &self,
        project: &str,
        id: &str,
        verdict: &str,
        note: &str,
    ) -> Result<TaskDetail, Error> {
        self.post(
            &["tasks", "review"],
            &serde_json::json!({
                "project": project, "task_id": id, "verdict": verdict, "note": note
            }),
        )
        .await
    }

    /// Submits or safely retries an independent review of a known task attempt.
    pub async fn review_submission(
        &self,
        input: &ReviewSubmission<'_>,
    ) -> Result<TaskDetail, Error> {
        self.post(&["tasks", "review"], input).await
    }

    pub async fn events(&self, project: &str, after: u64) -> Result<EventPage, Error> {
        let mut endpoint = self.endpoint(&["projects", project, "events"])?;
        endpoint
            .query_pairs_mut()
            .append_pair("after", &after.to_string());
        self.transport
            .json(Method::GET, endpoint, None::<&()>)
            .await
    }

    pub async fn plans(&self, project: &str) -> Result<Vec<Plan>, Error> {
        self.get(&["projects", project, "plans"]).await
    }

    pub async fn save_memory(&self, input: &SaveMemory<'_>) -> Result<Memory, Error> {
        self.post(&["memory"], input).await
    }

    pub async fn search_memory(&self, query: &MemoryQuery<'_>) -> Result<Vec<Memory>, Error> {
        self.post(&["memory", "search"], query).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn project_and_approval_enrollment_use_stable_request_ids() {
        use crate::test_support::serve_once;

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"demo","deps_unblock_on":"done"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /mantis/api/hub/v1/projects HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"id": "demo", "deps_unblock_on": "done", "request_id": "original-project"}),
                );
            },
        );
        let hub = HubClient::new(&format!("{base}/mantis"), "hub-fixture-token").unwrap();
        assert_eq!(
            hub.create_project("demo", "done", Some("original-project"))
                .await
                .unwrap()
                .id,
            "demo"
        );
        server.join().unwrap();

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"code":"enroll_fixture","expires_at":"2030-01-01T00:00:00Z"}"#,
            ),
            |line, _, body| {
                assert_eq!(
                    line,
                    "POST /mantis/api/hub/v1/agents/enrollment/approval HTTP/1.1"
                );
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"project": "demo", "scope": "read", "request_id": "original-invite"}),
                );
            },
        );
        let hub = HubClient::new(&format!("{base}/mantis"), "hub-fixture-token").unwrap();
        let invite = hub
            .create_enrollment("demo", "read", true, Some("original-invite"))
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(invite.code, "enroll_fixture");
        assert_eq!(invite.expires_at, "2030-01-01T00:00:00Z");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn should_discover_capabilities_and_claim_the_selected_task() {
        use crate::test_support::serve_once;

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"api_version":"v1","mcp_path":"/mcp","mcp_transports":["streamable-http","stdio"],"mcp_tools":["claim_task"]}"#,
            ),
            |line, headers, _| {
                assert_eq!(line, "GET /mantis/api/hub/v1/capabilities HTTP/1.1");
                assert!(headers.contains("authorization: Bearer hub-fixture-token\r\n"));
            },
        );
        let hub = HubClient::new(&format!("{base}/mantis"), "hub-fixture-token").unwrap();
        let capabilities = hub.capabilities().await.unwrap();
        server.join().unwrap();
        assert_eq!(capabilities.api_version, "v1");
        assert_eq!(capabilities.mcp_path, "/mcp");
        assert_eq!(capabilities.mcp_tools, ["claim_task"]);

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":1,"priority":0,"notes":[],"claim_token":"fixture-lease"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /mantis/api/hub/v1/tasks/claim HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"project": "demo", "task_id": "t_2"}),
                );
            },
        );
        let hub = HubClient::new(&format!("{base}/mantis"), "hub-fixture-token").unwrap();
        let claim = hub.claim_task("demo", "t_2").await.unwrap();
        server.join().unwrap();
        assert_eq!(claim.lease().task_id, "t_2");
        assert_eq!(claim.lease().claim_token, "fixture-lease");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn exact_claim_can_reuse_a_request_id() {
        use crate::test_support::serve_once;

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"t_2","project":"demo","change":"feature","spec_key":"1.2","title":"Task","status":"doing","attempt":1,"priority":0,"notes":[],"claim_token":"fixture-lease"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/tasks/claim HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({"project": "demo", "task_id": "t_2", "request_id": "claim-7"}),
                );
            },
        );
        let hub = HubClient::new(&base, "hub-fixture-token").unwrap();
        let claim = hub
            .claim_task_with_request_id("demo", "t_2", "claim-7")
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(claim.lease().claim_token, "fixture-lease");
    }

    #[test]
    fn should_encode_path_segments_when_using_a_deployment_prefix() {
        let client = HubClient::new("https://mantis.example/one/", "a-token").unwrap();
        let endpoint = client.endpoint(&["projects", "ops/sre", "tasks"]).unwrap();
        assert_eq!(
            endpoint.as_str(),
            "https://mantis.example/one/api/hub/v1/projects/ops%2Fsre/tasks"
        );
    }

    #[test]
    fn should_reject_remote_plaintext_and_unsafe_tokens() {
        assert!(HubClient::new("http://mantis.example", "token").is_err());
        assert!(HubClient::new("http://127.0.0.1:7420", "not a token").is_err());
    }
}
