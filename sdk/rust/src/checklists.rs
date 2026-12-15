//! Publish a parsed OpenSpec tasks.md checklist to the Hub.

use super::{Error, HubClient, Task};
use reqwest::Method;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct ChecklistEntry<'a> {
    pub key: &'a str,
    pub title: &'a str,
    pub fingerprint: &'a str,
    pub done: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<&'a [&'a str]>,
}

#[derive(Debug, Serialize)]
pub struct ChecklistImport<'a> {
    pub project: &'a str,
    pub change: &'a str,
    pub entries: &'a [ChecklistEntry<'a>],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub goal: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_sha256: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PendingChecklistTask {
    pub task_id: String,
    pub key: String,
    pub fingerprint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submission_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<ChecklistSource>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ChecklistSource {
    pub repository_id: String,
    pub remote: String,
    pub path: String,
    pub source_sha256: String,
}

#[derive(Debug, Serialize)]
pub struct ChecklistWriteback<'a> {
    pub project: &'a str,
    pub change: &'a str,
    pub tasks: &'a [PendingChecklistTask],
    pub confirmation_id: &'a str,
    pub file_sha256: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_path: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mismatches: Option<&'a [ChecklistMismatch<'a>]>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ChecklistMismatch<'a> {
    pub task_id: &'a str,
    pub reason: ChecklistConflictReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_fingerprint: Option<&'a str>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChecklistConflictReason {
    Missing,
    Edited,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ChecklistWritebackReceipt {
    pub acknowledged: usize,
    pub confirmation_id: String,
    pub file_sha256: String,
}

impl HubClient {
    /// Reuse the same request ID and input to recover an interrupted import.
    pub async fn import_checklist(&self, input: &ChecklistImport<'_>) -> Result<Vec<Task>, Error> {
        let endpoint = self.endpoint(&["openspec", "import"])?;
        self.transport
            .json(Method::POST, endpoint, Some(input))
            .await
    }

    /// Read the approved checklist entries and original source identity for writeback.
    pub async fn pending_checklist_writeback(
        &self,
        project: &str,
        change: &str,
    ) -> Result<Vec<PendingChecklistTask>, Error> {
        let pending = self
            .get::<Option<Vec<_>>>(&["projects", project, "changes", change, "pending"])
            .await?;
        Ok(pending.unwrap_or_default())
    }

    /// Report the file after the caller has written it or found conflicts.
    /// An ambiguous result is retried once with the original confirmation and file coordinates.
    pub async fn report_checklist_writeback(
        &self,
        input: &ChecklistWriteback<'_>,
    ) -> Result<ChecklistWritebackReceipt, Error> {
        let operation = if input.mismatches.is_some() {
            "conflict"
        } else {
            "ack"
        };
        let path = ["openspec", operation];
        let mut response = self.post(&path, input).await;
        if !input.confirmation_id.is_empty()
            && (matches!(&response, Err(Error::Transport(_)))
                || matches!(&response, Err(Error::Api { code, .. }) if code == "COMMIT_UNKNOWN"))
        {
            response = self.post(&path, input).await;
        }
        let receipt: ChecklistWritebackReceipt = response?;
        if receipt.acknowledged != input.tasks.len()
            || receipt.confirmation_id != input.confirmation_id
            || receipt.file_sha256 != input.file_sha256
        {
            return Err(Error::ChecklistConfirmationMismatch);
        }
        Ok(receipt)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::{serve_once, serve_replies};

    #[tokio::test]
    async fn replays_identical_checklist_confirmation_when_the_reply_is_lost() {
        let receipt = concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            r#"{"acknowledged":1,"confirmation_id":"original","file_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"#,
            r#"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#,
        );
        let mut original = None;
        let (base, server) = serve_replies(["", receipt], move |line, _, body| {
            assert_eq!(line, "POST /api/hub/v1/openspec/ack HTTP/1.1");
            match original.as_deref() {
                None => original = Some(body.to_vec()),
                Some(previous) => assert_eq!(body, previous),
            }
        });
        let client = HubClient::new(&base, "fixture-owner").unwrap();
        let pending = [PendingChecklistTask {
            task_id: "task".into(),
            key: "1.1".into(),
            fingerprint: "b".repeat(64),
            submission_revision: Some(4),
            source: None,
        }];
        let received = client
            .report_checklist_writeback(&ChecklistWriteback {
                project: "demo",
                change: "deploy",
                tasks: &pending,
                confirmation_id: "original",
                file_sha256: &"a".repeat(64),
                repository_id: None,
                source_path: None,
                mismatches: None,
            })
            .await
            .unwrap();
        assert_eq!(received.confirmation_id, "original");
        server.join().unwrap();
    }

    #[tokio::test]
    async fn rejects_a_confirmation_for_different_file_bytes() {
        let response = concat!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
            r#"{"acknowledged":1,"confirmation_id":"original","file_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"#,
            r#"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#,
        );
        let (base, server) = serve_once(response, |line, _, bytes| {
            assert_eq!(line, "POST /api/hub/v1/openspec/ack HTTP/1.1");
            let body: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            assert_eq!(body["confirmation_id"], "original");
            assert_eq!(body["file_sha256"], "a".repeat(64));
            assert_eq!(body["tasks"][0]["submission_revision"], 4);
        });
        let client = HubClient::new(&base, "fixture-owner").unwrap();
        let pending = [PendingChecklistTask {
            task_id: "task".into(),
            key: "1.1".into(),
            fingerprint: "c".repeat(64),
            submission_revision: Some(4),
            source: None,
        }];
        let result = client
            .report_checklist_writeback(&ChecklistWriteback {
                project: "demo",
                change: "deploy",
                tasks: &pending,
                confirmation_id: "original",
                file_sha256: &"a".repeat(64),
                repository_id: None,
                source_path: None,
                mismatches: None,
            })
            .await;
        assert!(matches!(result, Err(Error::ChecklistConfirmationMismatch)));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn sends_the_original_checklist_coordinates_and_request_id() {
        let fingerprint = "a".repeat(64);
        let (base, server) = serve_once(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n[]",
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/openspec/import HTTP/1.1");
                let input: serde_json::Value = serde_json::from_slice(body).unwrap();
                assert_eq!(input["project"], "demo");
                assert_eq!(input["change"], "deploy");
                assert_eq!(input["request_id"], "import-original");
                assert_eq!(input["repository_id"], "repo-demo");
                assert_eq!(input["source_sha256"], "a".repeat(64));
                assert_eq!(input["entries"][0]["done"], true);
                assert_eq!(
                    input["entries"][1]["depends_on"],
                    serde_json::json!(["1.1"])
                );
            },
        );
        let hub = HubClient::new(&base, "fixture-owner").unwrap();
        let entries = [
            ChecklistEntry {
                key: "1.1",
                title: "Build",
                fingerprint: &fingerprint,
                done: true,
                priority: None,
                depends_on: None,
            },
            ChecklistEntry {
                key: "1.2",
                title: "Deploy",
                fingerprint: &fingerprint,
                done: false,
                priority: Some(1),
                depends_on: Some(&["1.1"]),
            },
        ];
        let input = ChecklistImport {
            project: "demo",
            change: "deploy",
            entries: &entries,
            goal: None,
            repository_id: Some("repo-demo"),
            source_sha256: Some(&fingerprint),
            request_id: Some("import-original"),
        };
        assert!(hub.import_checklist(&input).await.unwrap().is_empty());
        server.join().unwrap();
    }
}
