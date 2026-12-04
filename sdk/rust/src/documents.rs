use super::{DocumentMeta, Error, HubClient};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Serialize)]
pub struct DocumentScope<'a> {
    pub project: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<&'a str>,
}

#[derive(Clone, Copy, Serialize)]
pub struct DocumentRef<'a> {
    #[serde(flatten)]
    pub scope: DocumentScope<'a>,
    pub name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
}

#[derive(Serialize)]
pub struct DocumentWrite<'a> {
    #[serde(flatten)]
    pub scope: DocumentScope<'a>,
    pub name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<&'a str>,
    pub content: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claim_token: Option<&'a str>,
}

#[derive(Deserialize)]
pub struct Document {
    #[serde(flatten)]
    pub meta: DocumentMeta,
    pub content: String,
}

impl HubClient {
    /// Appends a revision. Content is sent as standard base64.
    pub async fn put_document(&self, input: &DocumentWrite<'_>) -> Result<DocumentMeta, Error> {
        self.post(&["documents"], input).await
    }

    /// Appends a revision once. Reuse the same request ID and input to recover a lost reply.
    pub async fn put_document_with_request_id(
        &self,
        input: &DocumentWrite<'_>,
        request_id: &str,
    ) -> Result<DocumentMeta, Error> {
        #[derive(Serialize)]
        struct KeyedDocument<'request, 'input> {
            request_id: &'request str,
            #[serde(flatten)]
            input: &'request DocumentWrite<'input>,
        }
        self.post(&["documents"], &KeyedDocument { request_id, input })
            .await
    }

    /// Reads the exact requested version, or the latest when no version is specified.
    pub async fn document(&self, reference: &DocumentRef<'_>) -> Result<Document, Error> {
        self.post(&["documents", "get"], reference).await
    }

    /// Lists visible metadata within one explicit scope.
    pub async fn documents(&self, scope: &DocumentScope<'_>) -> Result<Vec<DocumentMeta>, Error> {
        self.post(&["documents", "list"], scope).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;
    use serde_json::{Value, json};

    #[tokio::test]
    async fn keyed_upload_sends_a_flat_document_and_original_request_id() {
        let (base, server) = serve_once(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n\
             {\"project\":\"demo\",\"name\":\"handbook\",\"version\":1,\"media_type\":\"text/plain\",\"author\":\"worker\",\"created_at\":\"2030-01-01T00:00:00Z\",\"size\":4}",
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/documents HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<Value>(body).unwrap(),
                    json!({
                        "project": "demo", "task_id": "task-1", "name": "handbook", "media_type": "text/plain",
                        "claim_token": "fixture-claim", "content": "dGVzdA==", "request_id": "write-doc-1"
                    })
                );
            },
        );
        let client = HubClient::new(&base, "worker-fixture").unwrap();
        let draft = DocumentWrite {
            scope: DocumentScope {
                project: "demo",
                change: None,
                task_id: Some("task-1"),
            },
            name: "handbook",
            media_type: Some("text/plain"),
            claim_token: Some("fixture-claim"),
            content: "dGVzdA==",
        };
        let saved = client
            .put_document_with_request_id(&draft, "write-doc-1")
            .await
            .unwrap();
        assert_eq!(saved.version, 1);
        server.join().unwrap();
    }
}
