// SPDX-License-Identifier: GPL-3.0-only
//! Project rule settings and retryable Owner and delegated writes.

use super::{Error, HubClient};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Serialize)]
pub struct LegacyRuleWrite<'a> {
    pub slug: &'a str,
    pub body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct LegacyRule {
    pub slug: String,
    pub body: String,
    pub version: u64,
    pub author: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LegacyRuleBinding {
    pub project: String,
    pub slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(default)]
    pub priority: i64,
}

#[derive(Serialize)]
struct LegacyRuleBind<'a> {
    #[serde(flatten)]
    binding: &'a LegacyRuleBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
}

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

#[derive(Debug, Clone, Serialize)]
pub struct RuleSetCreation<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    pub global: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_vars: Option<&'a Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleSet {
    pub slug: String,
    pub name: String,
    #[serde(default)]
    pub global: bool,
    #[serde(default)]
    pub default_vars: Map<String, Value>,
    pub latest_release: u64,
    pub author: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuleDraftBlock {
    pub rule_set: String,
    pub logical_path: String,
    pub target: String,
    pub merge_mode: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applies_to_labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub globs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleDraftEdit<'a> {
    #[serde(flatten)]
    pub block: &'a RuleDraftBlock,
    pub expected_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleDraftVersion {
    #[serde(flatten)]
    pub block: RuleDraftBlock,
    pub version: u64,
    pub template: bool,
    pub author: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleOverrideBlock {
    pub project: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository_id: Option<String>,
    pub logical_path: String,
    pub target: String,
    pub merge_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub globs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleOverride {
    #[serde(flatten)]
    pub block: RuleOverrideBlock,
    pub expected_version: u64,
    pub version: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleOverrideEdit<'a> {
    #[serde(flatten)]
    pub block: &'a RuleOverrideBlock,
    pub expected_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuleGrantSubject {
    pub project: String,
    pub agent_id: String,
    pub resource: String,
    pub resource_id: String,
    pub action: String,
    pub channel: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleGrant {
    #[serde(flatten)]
    pub subject: RuleGrantSubject,
    pub enabled: bool,
    pub version: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleGrantEdit<'a> {
    #[serde(flatten)]
    pub subject: &'a RuleGrantSubject,
    pub enabled: bool,
    pub expected_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<&'a str>,
}

impl HubClient {
    pub async fn publish_legacy_rule(
        &self,
        input: &LegacyRuleWrite<'_>,
    ) -> Result<LegacyRule, Error> {
        let endpoint = self.endpoint(&["rules"])?;
        self.transport
            .json(Method::POST, endpoint, Some(input))
            .await
    }

    pub async fn bind_legacy_rule(
        &self,
        binding: &LegacyRuleBinding,
        request_id: Option<&str>,
    ) -> Result<LegacyRuleBinding, Error> {
        let endpoint = self.endpoint(&["rules", "bind"])?;
        let input = LegacyRuleBind {
            binding,
            request_id,
        };
        self.transport
            .json(Method::POST, endpoint, Some(&input))
            .await
    }

    pub async fn create_rule_set(&self, input: &RuleSetCreation<'_>) -> Result<RuleSet, Error> {
        let endpoint = self.endpoint(&["rule-sets"])?;
        self.transport
            .json(Method::POST, endpoint, Some(input))
            .await
    }

    pub async fn put_rule_file(&self, edit: &RuleDraftEdit<'_>) -> Result<RuleDraftVersion, Error> {
        let endpoint = self.endpoint(&["rule-sets", "files"])?;
        self.transport.json(Method::PUT, endpoint, Some(edit)).await
    }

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

    pub async fn put_rule_grant(&self, edit: &RuleGrantEdit<'_>) -> Result<RuleGrant, Error> {
        let endpoint = self.endpoint(&["rule-grants"])?;
        self.transport.json(Method::PUT, endpoint, Some(edit)).await
    }

    pub async fn put_project_rule_override(
        &self,
        edit: &RuleOverrideEdit<'_>,
    ) -> Result<RuleOverride, Error> {
        let endpoint = self.endpoint(&["rule-overrides"])?;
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

    #[tokio::test]
    async fn delegated_rule_writes_keep_the_client_request_id() {
        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","agent_id":"agent","resource":"project_rules","resource_id":"demo","action":"edit_override","channel":"rest","enabled":true,"version":1}"#
            ),
            |line, _, body| {
                assert_eq!(line, "PUT /api/hub/v1/rule-grants HTTP/1.1");
                let input: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(input["request_id"], "fixture-grant");
                assert_eq!(input["expected_version"], 0);
                assert_eq!(input["agent_id"], "agent");
            },
        );
        let grant = HubClient::new(&base, "fixture-owner")
            .unwrap()
            .put_rule_grant(&RuleGrantEdit {
                subject: &RuleGrantSubject {
                    project: "demo".into(),
                    agent_id: "agent".into(),
                    resource: "project_rules".into(),
                    resource_id: "demo".into(),
                    action: "edit_override".into(),
                    channel: "rest".into(),
                },
                enabled: true,
                expected_version: 0,
                request_id: Some("fixture-grant"),
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert!(grant.enabled);
        assert_eq!(grant.version, 1);

        let (base, server) = serve_once(
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                r#"{"project":"demo","repository_id":"repo","logical_path":"AGENTS.md","target":"all","merge_mode":"replace","body":"Review the change.","expected_version":1,"version":2}"#
            ),
            |line, _, body| {
                assert_eq!(line, "PUT /api/hub/v1/rule-overrides HTTP/1.1");
                let input: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(input["request_id"], "fixture-override");
                assert_eq!(input["expected_version"], 1);
                assert_eq!(input["repository_id"], "repo");
            },
        );
        let block = RuleOverrideBlock {
            project: "demo".into(),
            repository_id: Some("repo".into()),
            logical_path: "AGENTS.md".into(),
            target: "all".into(),
            merge_mode: "replace".into(),
            body: Some("Review the change.".into()),
            template: None,
            apply_mode: None,
            globs: Vec::new(),
            description: None,
        };
        let saved = HubClient::new(&base, "fixture-agent")
            .unwrap()
            .put_project_rule_override(&RuleOverrideEdit {
                block: &block,
                expected_version: 1,
                request_id: Some("fixture-override"),
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(saved.version, 2);
        assert_eq!(saved.block, block);
    }
}
