// SPDX-License-Identifier: GPL-3.0-only
//! Project rule settings and their retryable Owner commands.

use super::{Error, HubClient};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuleBinding {
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_id: Option<String>,
    pub rule_set: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinned_release: Option<u32>,
    #[serde(default)]
    pub priority: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleBindingExpectation {
    pub exists: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned_release: Option<u32>,
    pub priority: i64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleVariables {
    pub project: String,
    pub name: String,
    pub variables: Map<String, Value>,
    pub revision: u64,
}

#[derive(Serialize)]
struct BindingCommand<'a> {
    #[serde(flatten)]
    binding: &'a RuleBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_binding: Option<&'a RuleBindingExpectation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleVariablesEdit<'a> {
    pub project: &'a str,
    pub name: &'a str,
    pub variables: &'a Map<String, Value>,
    pub expected_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

impl HubClient {
    pub async fn bind_rule_set(
        &self,
        binding: &RuleBinding,
        expected_binding: Option<&RuleBindingExpectation>,
        request_id: Option<&str>,
    ) -> Result<RuleBinding, Error> {
        let endpoint = self.endpoint(&["rule-sets", "bindings"])?;
        let command = BindingCommand {
            binding,
            expected_binding,
            request_id,
        };
        self.transport
            .json(Method::PUT, endpoint, Some(&command))
            .await
    }

    pub async fn unbind_rule_set(
        &self,
        binding: &RuleBinding,
        request_id: Option<&str>,
    ) -> Result<(), Error> {
        let endpoint = self.endpoint(&["rule-sets", "bindings"])?;
        let command = BindingCommand {
            binding,
            expected_binding: None,
            request_id,
        };
        let _: Value = self
            .transport
            .json(Method::DELETE, endpoint, Some(&command))
            .await?;
        Ok(())
    }

    pub async fn set_project_rule_variables(
        &self,
        edit: &RuleVariablesEdit<'_>,
    ) -> Result<RuleVariables, Error> {
        let endpoint = self.endpoint(&["rule-variables"])?;
        self.transport.json(Method::PUT, endpoint, Some(edit)).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::test_support::serve_once;

    #[tokio::test]
    async fn project_rule_edits_keep_the_client_request_id() {
        let binding = RuleBinding {
            project: "demo".into(),
            repository_id: Some("repo".into()),
            rule_set: "checklist".into(),
            pinned_release: Some(1),
            priority: 4,
        };
        for (method, reply) in [
            (
                "PUT",
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    r#"{"project":"demo","repository_id":"repo","rule_set":"checklist","pinned_release":1,"priority":4}"#
                ),
            ),
            (
                "DELETE",
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
            ),
        ] {
            let (base, server) = serve_once(reply, move |line, _, body| {
                assert_eq!(
                    line,
                    format!("{method} /api/hub/v1/rule-sets/bindings HTTP/1.1")
                );
                let input: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(input["request_id"], "fixture-binding");
                assert_eq!(input["repository_id"], "repo");
            });
            let hub = HubClient::new(&base, "fixture-owner").unwrap();
            if method == "PUT" {
                assert_eq!(
                    hub.bind_rule_set(&binding, None, Some("fixture-binding"))
                        .await
                        .unwrap(),
                    binding
                );
            } else {
                hub.unbind_rule_set(&binding, Some("fixture-binding"))
                    .await
                    .unwrap();
            }
            server.join().unwrap();
        }

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","name":"QA","variables":{"suite":"contract"},"revision":2}"#
            ),
            |line, _, body| {
                assert_eq!(line, "PUT /api/hub/v1/rule-variables HTTP/1.1");
                let input: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(input["request_id"], "fixture-variables");
                assert_eq!(input["expected_revision"], 1);
                assert_eq!(input["variables"]["suite"], "contract");
            },
        );
        let hub = HubClient::new(&base, "fixture-owner").unwrap();
        let variables = Map::from_iter([("suite".into(), Value::String("contract".into()))]);
        let result = hub
            .set_project_rule_variables(&RuleVariablesEdit {
                project: "demo",
                name: "QA",
                variables: &variables,
                expected_revision: 1,
                request_id: Some("fixture-variables"),
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(result.revision, 2);
        assert_eq!(result.variables, variables);
    }
}
