use super::{Error, HubClient, Memory, SaveMemory};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryScope {
    Project,
    Task,
    Agent,
    File,
}

#[derive(Clone, Copy, Serialize)]
pub struct MemoryKey<'a> {
    pub project: &'a str,
    pub key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<MemoryScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<&'a str>,
}

#[derive(Clone, Copy, Serialize)]
pub struct MemoryRef<'a> {
    #[serde(flatten)]
    pub key: MemoryKey<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
}

#[derive(Serialize)]
pub struct MemoryDelete<'a> {
    #[serde(flatten)]
    pub key: MemoryKey<'a>,
    pub expected_version: u32,
    pub request_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claim_token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_generation: Option<u64>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct MemoryDeletion {
    pub project: String,
    pub scope: MemoryScope,
    pub task_id: Option<String>,
    pub key: String,
    pub owner: Option<String>,
    pub deleted_through_version: u32,
    pub deleted_at: String,
}

#[derive(Clone, Copy, Serialize)]
pub struct MemoryFileSync<'a> {
    pub project: &'a str,
    pub machine: &'a str,
    pub logical_path: &'a str,
    pub content: &'a str,
    pub expected_version: u32,
    pub request_id: &'a str,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryFileReceiptQuery {
    pub project: String,
    pub request_id: String,
    pub input_sha256: String,
}
pub type MemoryFileSyncReceiptQuery = MemoryFileReceiptQuery;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct MemoryFileHead {
    pub version: u32,
    pub digest: Option<String>,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFileSyncState {
    Applied,
    Unchanged,
    Conflict,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct MemoryFileSyncResult {
    pub state: MemoryFileSyncState,
    pub head: MemoryFileHead,
    pub conflict_id: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct MemoryFileSyncReceipt {
    pub result: Option<MemoryFileSyncResult>,
}

#[derive(Clone, Copy, Serialize)]
pub struct MemoryFileResolution<'a> {
    pub project: &'a str,
    pub conflict_id: &'a str,
    pub expected_version: u32,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub expected_deleted: bool,
    pub request_id: &'a str,
    #[serde(flatten)]
    pub decision: MemoryFileDecision<'a>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "resolution", rename_all = "snake_case")]
pub enum MemoryFileDecision<'a> {
    Current,
    Incoming,
    Merged { content: &'a str },
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MemoryFileResolutionState {
    Resolved,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct MemoryFileResolutionResult {
    pub state: MemoryFileResolutionState,
    pub head: MemoryFileHead,
    pub conflict_id: String,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct MemoryFileResolutionReceipt {
    pub result: Option<MemoryFileResolutionResult>,
}

impl MemoryFileSync<'_> {
    /// Prepares the content-free coordinates of this exact request for later receipt lookup.
    pub fn receipt_query(&self) -> Result<MemoryFileSyncReceiptQuery, Error> {
        memory_file_receipt_coordinates(self.project, self.request_id, self)
    }
}

impl MemoryFileResolution<'_> {
    /// Prepares the exact decision's receipt coordinates before sending it.
    pub fn receipt_query(&self) -> Result<MemoryFileReceiptQuery, Error> {
        memory_file_receipt_coordinates(self.project, self.request_id, self)
    }
}

fn memory_file_receipt_coordinates(
    project: &str,
    request_id: &str,
    payload: &impl Serialize,
) -> Result<MemoryFileReceiptQuery, Error> {
    // Match the Go structs' field order and encoding/json's default HTML escaping.
    let json = serde_json::to_string(payload)
        .map_err(|_| Error::Configuration("could not encode workspace file command"))?
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    Ok(MemoryFileReceiptQuery {
        project: project.to_owned(),
        request_id: request_id.to_owned(),
        input_sha256: format!("{:x}", Sha256::digest(json.as_bytes())),
    })
}

impl HubClient {
    /// Synchronizes one Owner workspace file against the originally observed version.
    pub async fn sync_memory_file(
        &self,
        input: &MemoryFileSync<'_>,
    ) -> Result<MemoryFileSyncResult, Error> {
        self.post(&["memory", "files", "sync"], input).await
    }

    /// Reads the original workspace synchronization result without resending file contents.
    pub async fn memory_file_sync_receipt(
        &self,
        query: &MemoryFileSyncReceiptQuery,
    ) -> Result<MemoryFileSyncReceipt, Error> {
        self.post(&["memory", "files", "sync", "receipt"], query)
            .await
    }

    /// Records an Owner decision against the version and deletion state shown during review.
    pub async fn resolve_memory_file_conflict(
        &self,
        decision: &MemoryFileResolution<'_>,
    ) -> Result<MemoryFileResolutionResult, Error> {
        self.post(&["memory", "files", "conflicts", "resolve"], decision)
            .await
    }

    /// Retrieves the first committed decision without resending merged contents.
    pub async fn memory_file_resolution_receipt(
        &self,
        query: &MemoryFileReceiptQuery,
    ) -> Result<MemoryFileResolutionReceipt, Error> {
        self.post(
            &["memory", "files", "conflicts", "resolve", "receipt"],
            query,
        )
        .await
    }

    /// Saves a revision with a stable ID. Reuse the original input to recover a lost reply.
    pub async fn save_memory_with_request_id(
        &self,
        input: &SaveMemory<'_>,
        request_id: &str,
    ) -> Result<Memory, Error> {
        #[derive(Serialize)]
        struct KeyedMemory<'request, 'input> {
            request_id: &'request str,
            #[serde(flatten)]
            input: &'request SaveMemory<'input>,
        }
        self.post(&["memory"], &KeyedMemory { request_id, input })
            .await
    }

    /// Reads one visible memory revision or the latest revision of its key.
    pub async fn memory(&self, reference: &MemoryRef<'_>) -> Result<Memory, Error> {
        self.post(&["memory", "get"], reference).await
    }

    /// Records a tombstone against the current revision using a stable request ID.
    pub async fn delete_memory(&self, input: &MemoryDelete<'_>) -> Result<MemoryDeletion, Error> {
        self.post(&["memory", "delete"], input).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;
    use serde_json::{Value, from_slice, json};

    #[tokio::test]
    async fn keeps_the_request_id_when_saving_memory() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","scope":"task","key":"repair","version":1,"author":"fixture","body":"Recovery notes"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/memory HTTP/1.1");
                assert_eq!(
                    from_slice::<Value>(body).unwrap(),
                    json!({
                        "project":"demo", "scope":"task", "task_id":"task-1", "key":"repair", "body":"Recovery notes",
                        "expected_version":0, "claim_token":"fixture-claim", "request_id":"retry-memory"
                    })
                );
            },
        );
        let hub = HubClient::new(&base, "scoped-token").unwrap();
        let draft = SaveMemory {
            query: crate::MemoryQuery {
                project: "demo",
                scope: Some("task"),
                task_id: Some("task-1"),
                key: Some("repair"),
                ..Default::default()
            },
            body: "Recovery notes",
            expected_version: Some(0),
            claim_token: Some("fixture-claim"),
        };
        let saved = hub
            .save_memory_with_request_id(&draft, "retry-memory")
            .await
            .unwrap();
        assert_eq!(saved.version, 1);
        server.join().unwrap();
    }

    #[test]
    fn workspace_receipt_digest_matches_hub_canonical_json() {
        let input = MemoryFileSync {
            project: "demo",
            machine: "shared",
            logical_path: "AGENTS.md",
            content: "修复 <script> & 👋\u{2028}line\u{2029}next\r\n\"",
            expected_version: 0,
            request_id: "sync-edge",
        };
        let query = input.receipt_query().unwrap();
        assert_eq!(query.project, "demo");
        assert_eq!(query.request_id, "sync-edge");
        assert_eq!(
            query.input_sha256,
            "678b6d4d3374baef979c3999515434d4a71e4679ce1348004d1372aa4cf29184"
        );
    }

    fn task_memory() -> MemoryKey<'static> {
        MemoryKey {
            project: "demo",
            scope: Some(MemoryScope::Task),
            task_id: Some("t_a"),
            key: "bugfix/retry",
            owner: None,
        }
    }

    #[tokio::test]
    async fn reads_memory_when_an_exact_revision_is_granted() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","scope":"task","task_id":"t_a","key":"bugfix/retry","version":2,"author":"fixture","body":"Before fix"}"#,
            ),
            |line, headers, body| {
                assert_eq!(line, "POST /team/api/hub/v1/memory/get HTTP/1.1");
                assert!(headers.contains("authorization: Bearer scoped-token\r\n"));
                assert_eq!(
                    from_slice::<Value>(body).unwrap(),
                    json!({"project":"demo","scope":"task","task_id":"t_a","key":"bugfix/retry","version":2}),
                );
            },
        );
        let hub = HubClient::new(&format!("{base}/team"), "scoped-token").unwrap();
        let entry = hub
            .memory(&MemoryRef {
                key: task_memory(),
                version: Some(2),
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(entry.version, 2);
        assert_eq!(entry.body, "Before fix");
    }

    #[tokio::test]
    async fn deletes_memory_when_the_request_preserves_the_version_and_lease() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","scope":"task","task_id":"t_a","key":"bugfix/retry","deleted_through_version":3,"deleted_at":"2026-12-02T00:00:00Z"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/memory/delete HTTP/1.1");
                assert_eq!(
                    from_slice::<Value>(body).unwrap(),
                    json!({"project":"demo","scope":"task","task_id":"t_a","key":"bugfix/retry",
                        "expected_version":3,"request_id":"delete-retry","claim_token":"lease","lease_generation":7}),
                );
            },
        );
        let hub = HubClient::new(&base, "scoped-token").unwrap();
        let receipt = hub
            .delete_memory(&MemoryDelete {
                key: task_memory(),
                expected_version: 3,
                request_id: "delete-retry",
                claim_token: Some("lease"),
                lease_generation: Some(7),
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(receipt.deleted_through_version, 3);
        assert_eq!(receipt.task_id.as_deref(), Some("t_a"));
    }
}
