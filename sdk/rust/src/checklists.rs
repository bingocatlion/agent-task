//! Publish a parsed OpenSpec tasks.md checklist to the Hub.

use super::{Error, HubClient, Task};
use reqwest::Method;
use serde::Serialize;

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

impl HubClient {
    /// Reuse the same request ID and input to recover an interrupted import.
    pub async fn import_checklist(&self, input: &ChecklistImport<'_>) -> Result<Vec<Task>, Error> {
        let endpoint = self.endpoint(&["openspec", "import"])?;
        self.transport
            .json(Method::POST, endpoint, Some(input))
            .await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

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
