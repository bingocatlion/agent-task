use crate::{Error, Transport};
use reqwest::Method;
use serde::{Deserialize, Serialize};

const RUNS_API: &[&str] = &["api", "runs"];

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
        let url = self.transport.endpoint(RUNS_API, &["dispatch"])?;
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
        let mut url = self
            .transport
            .endpoint(RUNS_API, &["by-dispatch-key", key])?;
        url.query_pairs_mut()
            .append_pair("projectId", &self.project);
        let run = self.transport.json(Method::GET, url, None::<&()>).await?;
        self.check_project(run)
    }

    /// Read one run and check that it belongs to the configured project.
    pub async fn get_run(&self, id: &str) -> Result<PlatformRun, Error> {
        let url = self.transport.endpoint(RUNS_API, &[id])?;
        let run = self.transport.json(Method::GET, url, None::<&()>).await?;
        let run = self.check_project(run)?;
        if run.id != id {
            return Err(Error::RunMismatch);
        }
        Ok(run)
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
        let url = self
            .transport
            .endpoint(RUNS_API, &[run_id, "artifacts", artifact_id])?;
        self.transport.request(Method::GET, url, None::<&()>).await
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
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    fn serve_once(
        reply: &'static str,
        check: impl FnOnce(&str, &str, &[u8]) + Send + 'static,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut headers = String::new();
            loop {
                let mut next = String::new();
                reader.read_line(&mut next).unwrap();
                if next == "\r\n" || next.is_empty() {
                    break;
                }
                headers.push_str(&next);
            }
            let size = headers
                .lines()
                .find_map(|value| {
                    let (name, content) = value.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| content.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            let mut body = vec![0; size];
            reader.read_exact(&mut body).unwrap();
            check(line.trim(), &headers, &body);
            stream.write_all(reply.as_bytes()).unwrap();
        });
        (base, handle)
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
}
