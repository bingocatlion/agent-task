use crate::{
    Error, Transport,
    execution::{
        RunHistoryFilters, WorkbenchCall,
        action_inbox::{
            RunActionInboxFilters, RunActionInboxItem, RunActionInboxPage, RunFailureReceipt,
        },
    },
    execution_routes::Operation,
};
use reqwest::Method;
use serde::{Deserialize, Serialize};

/// Operates on one server-configured execution project with a dedicated credential.
pub struct PlatformClient {
    transport: Transport,
    project: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchRequest<'a> {
    pub dispatch_key: &'a str,
    pub workflow_id: &'a str,
    pub runner_id: &'a str,
    pub input: &'a str,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformRun {
    pub id: String,
    pub workflow_id: String,
    pub status: String,
    pub execution_context: ExecutionContext,
    pub dispatch_settled: Option<bool>,
    #[serde(default)]
    pub artifacts: Vec<ArtifactMetadata>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionContext {
    pub project_id: String,
    pub execution_runner_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactMetadata {
    pub id: String,
    pub name: String,
    pub media_type: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunLogPage {
    pub run_id: String,
    pub sequence: u64,
    pub logs: Vec<RunLog>,
    pub next_after: Option<u64>,
    pub next_before: Option<u64>,
    pub has_more: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunLog {
    pub id: String,
    pub sequence: u64,
    pub timestamp: String,
    pub level: Option<String>,
    pub stream: String,
    pub body: String,
    #[serde(flatten)]
    pub details: serde_json::Map<String, serde_json::Value>,
}

impl PlatformClient {
    pub fn new(
        origin: &str,
        token: impl Into<String>,
        project: impl Into<String>,
    ) -> Result<Self, Error> {
        let project = project.into();
        if project.trim().is_empty() {
            return Err(Error::Configuration("an execution project is required"));
        }
        Ok(Self {
            transport: Transport::new(origin, token)?,
            project,
        })
    }

    /// Start or replay an operation using a key persisted before making the request.
    pub async fn dispatch(&self, request: &DispatchRequest<'_>) -> Result<PlatformRun, Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct ScopedRequest<'a> {
            project_id: &'a str,
            #[serde(flatten)]
            run: &'a DispatchRequest<'a>,
        }
        let payload = ScopedRequest {
            project_id: &self.project,
            run: request,
        };
        let (_, url) = Operation::DispatchRun.bind(&self.transport.base, None, None)?;
        let run = self
            .transport
            .json(Method::POST, url, Some(&payload))
            .await?;
        let run = self.check_project(run)?;
        if run.workflow_id != request.workflow_id
            || run.execution_context.execution_runner_id.as_deref() != Some(request.runner_id)
        {
            return Err(Error::RunMismatch);
        }
        Ok(run)
    }

    /// Resolve a previously submitted operation without attempting to start it again.
    pub async fn lookup_dispatch(&self, key: &str) -> Result<PlatformRun, Error> {
        let (_, url) = Operation::GetRunByDispatchKey.bind(
            &self.transport.base,
            Some(key),
            Some(("projectId", self.project.as_str())),
        )?;
        let run = self.transport.json(Method::GET, url, None::<&()>).await?;
        self.check_project(run)
    }

    /// Seal a key against late submission. If the run was already committed,
    /// the execution service returns it without changing its state.
    pub async fn seal_dispatch(&self, key: &str) -> Result<PlatformRun, Error> {
        let (_, url) = Operation::SealRunDispatchKey.bind(
            &self.transport.base,
            Some(key),
            Some(("projectId", self.project.as_str())),
        )?;
        let run = self.transport.json(Method::POST, url, None::<&()>).await?;
        self.check_project(run)
    }

    /// Read a bounded inbox page for this client's execution project.
    pub async fn run_action_inbox(
        &self,
        filters: RunActionInboxFilters,
    ) -> Result<RunActionInboxPage, Error> {
        let page: RunActionInboxPage = self
            .open_workbench_request(WorkbenchCall::ListRunActionInbox {
                project_id: self.project.clone(),
                filters,
            })
            .await?
            .json()
            .await
            .map_err(Error::Transport)?;
        if page
            .items
            .iter()
            .any(|item| item.project_id != self.project)
        {
            return Err(Error::ProjectMismatch);
        }
        Ok(page)
    }

    /// Confirm a failure only when its source advertised the action for this project.
    pub async fn acknowledge_run_failure(
        &self,
        item: &RunActionInboxItem,
    ) -> Result<RunFailureReceipt, Error> {
        if item.project_id != self.project {
            return Err(Error::ProjectMismatch);
        }
        let receipt: RunFailureReceipt = self
            .open_workbench_request(WorkbenchCall::AcknowledgeRunFailure { item: item.clone() })
            .await?
            .json()
            .await
            .map_err(Error::Transport)?;
        if item.failure_id.as_deref() != Some(receipt.failure_id.as_str()) {
            return Err(Error::RunMismatch);
        }
        Ok(receipt)
    }

    /// Read one run and check that it belongs to the configured project.
    pub async fn get_run(&self, id: &str) -> Result<PlatformRun, Error> {
        let run = self
            .open_workbench_request(WorkbenchCall::GetRun { run_id: id.into() })
            .await?
            .json()
            .await
            .map_err(Error::Transport)?;
        let run = self.check_project(run)?;
        if run.id != id {
            return Err(Error::RunMismatch);
        }
        Ok(run)
    }

    /// Read a cursor-paged slice of logs for a run in the configured project.
    pub async fn run_logs(
        &self,
        run_id: &str,
        filters: RunHistoryFilters,
    ) -> Result<RunLogPage, Error> {
        self.get_run(run_id).await?;
        let page: RunLogPage = self
            .open_workbench_request(WorkbenchCall::RunLogs {
                run_id: run_id.into(),
                filters,
            })
            .await?
            .json()
            .await
            .map_err(Error::Transport)?;
        if page.run_id != run_id {
            return Err(Error::RunMismatch);
        }
        Ok(page)
    }

    /// Open an artifact on a checked run. The caller can stream the response body.
    pub async fn artifact(
        &self,
        run_id: &str,
        artifact_id: &str,
    ) -> Result<reqwest::Response, Error> {
        let run = self.get_run(run_id).await?;
        if !run
            .artifacts
            .iter()
            .any(|artifact| artifact.id == artifact_id)
        {
            return Err(Error::ArtifactNotFound);
        }
        self.open_workbench_request(WorkbenchCall::GetRunArtifact {
            run_id: run_id.into(),
            artifact_id: artifact_id.into(),
            range: None,
        })
        .await
    }

    async fn open_workbench_request(
        &self,
        call: WorkbenchCall,
    ) -> Result<reqwest::Response, Error> {
        let request = call.request(&self.transport.base)?;
        let method = Method::from_bytes(request.method.as_bytes())
            .map_err(|_| Error::Configuration("invalid execution request method"))?;
        let mut upstream = self
            .transport
            .http
            .request(method, request.url)
            .bearer_auth(&self.transport.token)
            .header("Accept", request.accept);
        if request.no_store {
            upstream = upstream.header("Cache-Control", "no-store");
        }
        if let Some(body) = request.body {
            upstream = upstream
                .header("Content-Type", "application/json")
                .body(body);
        }
        self.transport.send(upstream).await
    }

    fn check_project(&self, run: PlatformRun) -> Result<PlatformRun, Error> {
        if run.execution_context.project_id != self.project {
            return Err(Error::ProjectMismatch);
        }
        if run.id.is_empty() {
            return Err(Error::RunMismatch);
        }
        Ok(run)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::{serve_once, serve_replies};

    #[tokio::test]
    async fn action_inbox_preserves_null_page_cursor_and_unavailable_counts() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"items":null,"nextCursor":"opaque+/=?","pageCount":0,"countStatus":"unavailable","total":null,"counts":null}"#,
            ),
            |line, headers, body| {
                assert_eq!(
                    line,
                    "GET /mantis/api/runs/action-inbox?projectId=stage%2Fwest&kind=failed_run&limit=1&cursor=opaque%2B%2F%3D%3F HTTP/1.1"
                );
                assert!(headers.contains("authorization: Bearer platform-credential\r\n"));
                assert!(headers.contains("cache-control: no-store\r\n"));
                assert!(body.is_empty());
            },
        );
        let client = PlatformClient::new(
            &format!("{base}/mantis"),
            "platform-credential",
            "stage/west",
        )
        .unwrap();
        let page = client
            .run_action_inbox(RunActionInboxFilters {
                kind: Some(crate::execution::action_inbox::RunActionInboxKind::FailedRun),
                limit: Some(1),
                cursor: Some("opaque+/=?".into()),
            })
            .await
            .unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.next_cursor, "opaque+/=?");
        assert!(page.total.is_none() && page.counts.is_none());
        server.join().unwrap();
    }

    #[tokio::test]
    async fn failure_acknowledgement_requires_advertised_exact_identity_and_posts_only_that_identity()
     {
        const FAILURE: &str = "0123456789abcdef0123456789abcdef";
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"failureId":"0123456789abcdef0123456789abcdef","acknowledgedAt":"2026-12-16T01:00:00Z"}"#,
            ),
            |line, headers, body| {
                assert_eq!(
                    line,
                    "POST /mantis/api/runs/run%2Ffailed/acknowledge-failure HTTP/1.1"
                );
                assert!(headers.contains("content-type: application/json\r\n"));
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({
                        "projectId": "stage", "failureId": FAILURE, "runRevision": 12, "executionGeneration": 0,
                        "nodeId": "test", "expected": {"status": "failed", "attempt": 3, "reworkCount": 1},
                    })
                );
            },
        );
        let client =
            PlatformClient::new(&format!("{base}/mantis"), "platform-credential", "stage").unwrap();
        let mut item: RunActionInboxItem = serde_json::from_value(serde_json::json!({
            "kind": "failed_run", "projectId": "stage", "runId": "run/failed", "failureId": FAILURE,
            "runRevision": 12, "executionGeneration": 0, "nodeId": "test",
            "expected": {"status": "failed", "attempt": 3, "reworkCount": 1},
            "createdAt": "2026-12-15T01:00:00Z", "updatedAt": "2026-12-16T01:00:00Z",
            "summary": "Failed", "allowedActions": ["open"],
        }))
        .unwrap();
        assert!(matches!(
            client.acknowledge_run_failure(&item).await,
            Err(Error::Configuration(_))
        ));
        item.allowed_actions.push("acknowledge_failure".into());
        assert_eq!(
            client
                .acknowledge_run_failure(&item)
                .await
                .unwrap()
                .failure_id,
            FAILURE
        );
        server.join().unwrap();
    }

    #[tokio::test]
    async fn dispatch_sends_a_stable_key_and_the_bound_project() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"run-first","workflowId":"smoke","status":"queued","executionContext":{"projectId":"staging","executionRunnerId":"test-runner"}}"#,
            ),
            |line, headers, body| {
                assert_eq!(line, "POST /mantis/api/runs/dispatch HTTP/1.1");
                assert!(headers.contains("authorization: Bearer platform-credential\r\n"));
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({
                        "dispatchKey": "d_operation_1", "projectId": "staging", "workflowId": "smoke",
                        "runnerId": "test-runner", "input": "candidate sha256:fixture",
                    })
                );
            },
        );
        let client =
            PlatformClient::new(&format!("{base}/mantis"), "platform-credential", "staging")
                .unwrap();
        let run = client
            .dispatch(&DispatchRequest {
                dispatch_key: "d_operation_1",
                workflow_id: "smoke",
                runner_id: "test-runner",
                input: "candidate sha256:fixture",
            })
            .await
            .unwrap();
        assert_eq!(run.id, "run-first");
        assert_eq!(run.status, "queued");
        server.join().unwrap();
    }

    #[tokio::test]
    async fn lookup_preserves_status_and_reconciliation_state() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"run-existing","workflowId":"smoke","status":"succeeded","dispatchSettled":true,"executionContext":{"projectId":"staging/scope"}}"#,
            ),
            |line, _, _| {
                assert_eq!(
                    line,
                    "GET /api/runs/by-dispatch-key/d_operation_1?projectId=staging%2Fscope HTTP/1.1"
                )
            },
        );
        let client = PlatformClient::new(&base, "platform-credential", "staging/scope").unwrap();
        let run = client.lookup_dispatch("d_operation_1").await.unwrap();
        assert_eq!(run.id, "run-existing");
        assert_eq!(run.status, "succeeded");
        assert_eq!(run.dispatch_settled, Some(true));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn rejects_a_run_from_another_project_even_if_the_credential_can_read_it() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"run-outside","workflowId":"smoke","status":"succeeded","executionContext":{"projectId":"other"}}"#,
            ),
            |line, _, _| assert_eq!(line, "GET /api/runs/run-outside HTTP/1.1"),
        );
        let client = PlatformClient::new(&base, "platform-credential", "staging").unwrap();
        assert!(matches!(
            client.get_run("run-outside").await,
            Err(Error::ProjectMismatch)
        ));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn artifact_read_denies_a_foreign_run_before_requesting_the_artifact() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"run-outside","workflowId":"smoke","status":"succeeded","executionContext":{"projectId":"other"},"artifacts":[{"id":"artifact-proof","name":"result","mediaType":"text/plain","size":5,"sha256":"abc"}]}"#,
            ),
            |line, _, _| assert_eq!(line, "GET /api/runs/run-outside HTTP/1.1"),
        );
        let client = PlatformClient::new(&base, "platform-credential", "staging").unwrap();
        assert!(matches!(
            client.artifact("run-outside", "artifact-proof").await,
            Err(Error::ProjectMismatch)
        ));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn artifact_read_uses_the_bound_route_after_checking_the_run() {
        let mut requests = [
            "GET /mantis/api/runs/accepted%2Frun HTTP/1.1",
            "GET /mantis/api/runs/accepted%2Frun/artifacts/proof%20%231 HTTP/1.1",
        ]
        .into_iter();
        let (base, server) = serve_replies(
            [
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"id":"accepted/run","workflowId":"smoke","status":"succeeded","executionContext":{"projectId":"staging"},"artifacts":[{"id":"proof #1","name":"result","mediaType":"text/plain","size":5,"sha256":"fixture"}]}"#,
                ),
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nproof",
            ],
            move |line, headers, _| {
                assert_eq!(line, requests.next().unwrap());
                assert!(headers.contains("authorization: Bearer platform-credential\r\n"));
            },
        );
        let client =
            PlatformClient::new(&format!("{base}/mantis/"), "platform-credential", "staging")
                .unwrap();
        let response = client.artifact("accepted/run", "proof #1").await.unwrap();
        assert_eq!(response.text().await.unwrap(), "proof");
        server.join().unwrap();
    }

    #[tokio::test]
    async fn paged_logs_use_the_shared_run_history_contract() {
        let mut requests = [
            "GET /mantis/api/runs/run-fixture HTTP/1.1",
            "GET /mantis/api/runs/run-fixture/logs?after=18&limit=1&nodeId=verify+%2F+A HTTP/1.1",
        ]
        .into_iter();
        let (base, server) = serve_replies(
            [
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"id":"run-fixture","workflowId":"smoke","status":"running","executionContext":{"projectId":"staging"}}"#,
                ),
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"runId":"run-fixture","sequence":23,"logs":[{"id":"log-19","sequence":19,"timestamp":"2026-12-13T00:01:00Z","stream":"stdout","body":"ready","context":{"nodeId":"verify / A"}}],"nextAfter":19,"nextBefore":19,"hasMore":true}"#,
                ),
            ],
            move |line, headers, _| {
                assert_eq!(line, requests.next().unwrap());
                assert!(headers.contains("authorization: Bearer platform-credential\r\n"));
                assert!(headers.contains("accept: application/json\r\n"));
            },
        );
        let client =
            PlatformClient::new(&format!("{base}/mantis"), "platform-credential", "staging")
                .unwrap();
        let page = client
            .run_logs(
                "run-fixture",
                RunHistoryFilters {
                    after: Some(18),
                    limit: Some(1),
                    node_id: Some("verify / A".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(page.has_more);
        assert_eq!(page.next_after, Some(19));
        assert_eq!(page.sequence, 23);
        assert_eq!(page.logs[0].details["context"]["nodeId"], "verify / A");
        assert_eq!(page.logs[0].body, "ready");
        server.join().unwrap();
    }

    #[tokio::test]
    async fn execution_faults_preserve_http_coordinates_and_request_ids() {
        let (base, server) = serve_replies(
            [
                concat!(
                    "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nX-Request-Id: request-header\r\nConnection: close\r\n\r\n",
                    r#"{"error":"版本已变更","message":"legacy message","code":910,"requestId":"request-body"}"#
                ),
                concat!(
                    "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"message":"access denied","code":"forbidden","request_id":"legacy-body"}"#
                ),
                "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain\r\nX-Request-Id: opaque-fault\r\nConnection: close\r\n\r\nupstream failure",
            ],
            |line, _, _| assert_eq!(line, "GET /api/runs/run-fixture HTTP/1.1"),
        );
        let client = PlatformClient::new(&base, "platform-credential", "staging").unwrap();
        for (expected_status, expected_code, expected_message, expected_id) in [
            (409, "910", "版本已变更", "request-header"),
            (403, "forbidden", "access denied", "legacy-body"),
            (
                502,
                "HTTP_ERROR",
                "Mantis returned an unexpected response.",
                "opaque-fault",
            ),
        ] {
            let Error::Api {
                status,
                code,
                message,
                request_id,
            } = client.get_run("run-fixture").await.unwrap_err()
            else {
                panic!("expected a structured HTTP error");
            };
            assert_eq!(
                (status, code.as_str(), message.as_str()),
                (expected_status, expected_code, expected_message)
            );
            assert_eq!(request_id.as_deref(), Some(expected_id));
        }
        server.join().unwrap();
    }
}
