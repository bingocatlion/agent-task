//! Immutable project-scoped Git repository bindings.

use super::{Error, HubClient};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct RepositoryLink<'a> {
    pub project: &'a str,
    pub remote: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub openspec_root: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct RepositoryBinding {
    pub id: String,
    pub project: String,
    pub remote: String,
    pub openspec_root: String,
}

impl HubClient {
    /// Links a Git repository. Reuse the request ID and coordinates when retrying.
    pub async fn link_repository(
        &self,
        input: &RepositoryLink<'_>,
    ) -> Result<RepositoryBinding, Error> {
        self.post(&["repositories"], input).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

    #[tokio::test]
    async fn sends_the_request_id_and_repository_coordinates() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"id":"repo-fixture","project":"demo","remote":"fixture.invalid/team/project","openspec_root":"openspec"}"#,
            ),
            |line, _, body| {
                assert_eq!(line, "POST /api/hub/v1/repositories HTTP/1.1");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(body).unwrap(),
                    serde_json::json!({
                        "project": "demo", "remote": "git@fixture.invalid:team/project.git", "request_id": "link-demo"
                    })
                );
            },
        );
        let client = HubClient::new(&base, "fixture-owner").unwrap();
        let linked = client
            .link_repository(&RepositoryLink {
                project: "demo",
                remote: "git@fixture.invalid:team/project.git",
                openspec_root: None,
                request_id: Some("link-demo"),
            })
            .await
            .unwrap();
        assert_eq!(linked.id, "repo-fixture");
        assert_eq!(linked.openspec_root, "openspec");
        server.join().unwrap();
    }
}
