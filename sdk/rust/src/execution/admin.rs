// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum AdminCall {
    GetPlatformCodeBuddyKey {
        environment: Option<String>,
    },
    SavePlatformCodeBuddyKey {
        input: PlatformCodeBuddyKeyInput,
    },
    ClearPlatformCodeBuddyKey,
    ListMcpMarket {
        q: Option<String>,
    },
    InstallMcpMarketItem {
        input: McpMarketInstall,
    },
    CreateCustomMcpServer {
        input: CustomMcpInput,
    },
    ImportMcpServers {
        input: Value,
    },
    ListRunners {
        project_id: Option<String>,
        #[serde(default)]
        mine: bool,
    },
    GetRunnerDefault {
        project_id: Option<String>,
        #[serde(default)]
        conversation: bool,
    },
    SetRunnerDefault {
        project_id: Option<String>,
        input: RunnerDefault,
    },
    IssueRunnerBindCode,
    RemoveRunner {
        runner_id: String,
    },
    SetRunnerRunLimit {
        runner_id: String,
        run_limit: u64,
        project_id: Option<String>,
    },
    SetRunnerPrivilegedSandbox {
        runner_id: String,
        allowed: bool,
    },
    SetRunnerSharedProjects {
        runner_id: String,
        project_ids: Vec<String>,
    },
    GetRunnerMaintenance {
        runner_id: String,
        status_only: bool,
        provider: Option<String>,
    },
    ApplyRunnerMaintenance {
        runner_id: String,
        provider: Option<String>,
    },
    SetRunnerRuntime {
        input: RunnerRuntime,
    },
    TestRunnerRuntime {
        runner_id: String,
        provider: String,
    },
    SaveRunnerLoginModels {
        runner_id: String,
        input: RunnerLoginModels,
    },
    ProbeRunnerLoginModels {
        runner_id: String,
        input: RunnerModelProbe,
    },
    ListCatalog {
        kind: CatalogKind,
        project_id: Option<String>,
    },
    SaveCatalog {
        kind: CatalogKind,
        input: CatalogInput,
    },
    DeleteCatalog {
        kind: CatalogKind,
        asset_id: String,
    },
    GetAgent {
        agent_id: String,
    },
    CloneAgent {
        agent_id: String,
        input: AgentCloneInput,
    },
    GetAgentRevision {
        agent_id: String,
        revision_id: String,
    },
    ListAgentRevisions {
        agent_id: String,
    },
    RestoreAgentRevision {
        agent_id: String,
        revision_id: String,
    },
    ListExecutors,
    ListExecutorModels {
        project_id: Option<String>,
        #[serde(default)]
        builtin: bool,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CatalogKind {
    Sandboxes,
    Agents,
    Rules,
    Skills,
    Mcp,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogInput {
    id: String,
    name: String,
    // Preserve fields for older definitions and extensions of the catalog.
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpMarketInstall {
    market_id: String,
    scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMcpInput {
    server: CatalogInput,
    scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCloneInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerDefault {
    #[serde(skip_serializing_if = "Option::is_none")]
    runner_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerRuntime {
    runner_id: String,
    provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_mode: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct RunnerLoginModels {
    provider: String,
    models: Vec<RunnerLoginModel>,
}

#[derive(Deserialize, Serialize)]
struct RunnerLoginModel {
    id: String,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerModelProbe {
    provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    use_saved: Option<bool>,
}

impl CatalogKind {
    fn list(&self) -> Operation {
        match self {
            Self::Sandboxes => Operation::ListSandboxProfiles,
            Self::Agents => Operation::ListAgents,
            Self::Rules => Operation::ListRules,
            Self::Skills => Operation::ListSkills,
            Self::Mcp => Operation::ListMcpServers,
        }
    }

    fn save(&self) -> Operation {
        match self {
            Self::Sandboxes => Operation::UpsertSandboxProfile,
            Self::Agents => Operation::UpsertAgent,
            Self::Rules => Operation::UpsertRule,
            Self::Skills => Operation::UpsertSkill,
            Self::Mcp => Operation::UpsertMcpServer,
        }
    }

    fn delete(&self) -> Operation {
        match self {
            Self::Sandboxes => Operation::DeleteSandbox,
            Self::Agents => Operation::DeleteAgent,
            Self::Rules => Operation::DeleteRule,
            Self::Skills => Operation::DeleteSkill,
            Self::Mcp => Operation::DeleteMcpServer,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformCodeBuddyKeyInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    internet_environment: Option<String>,
    models: Vec<String>,
}

impl AdminCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        use serde_json::json;

        let (operation, resources, body): (_, Vec<&str>, _) = match self {
            Self::GetPlatformCodeBuddyKey { .. } => {
                (Operation::GetPlatformCodeBuddyKey, vec![], None)
            }
            Self::SavePlatformCodeBuddyKey { input } => (
                Operation::SavePlatformCodeBuddyKey,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ClearPlatformCodeBuddyKey => (Operation::ClearPlatformCodeBuddyKey, vec![], None),
            Self::ListMcpMarket { .. } => (Operation::ListMcpMarket, vec![], None),
            Self::InstallMcpMarketItem { input } => (
                Operation::InstallMcpMarketItem,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::CreateCustomMcpServer { input } => (
                Operation::CreateCustomMcpServer,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ImportMcpServers { input } => (
                Operation::ImportMcpServers,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ListRunners { .. } => (Operation::ListRunners, vec![], None),
            Self::GetRunnerDefault { .. } => (Operation::GetRunnerDefault, vec![], None),
            Self::SetRunnerDefault { input, .. } => (
                Operation::SetRunnerDefault,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::IssueRunnerBindCode => {
                (Operation::IssueRunnerBindCode, vec![], Some("{}".into()))
            }
            Self::RemoveRunner { runner_id } => (Operation::RemoveRunner, vec![runner_id], None),
            Self::SetRunnerRunLimit {
                runner_id,
                run_limit,
                ..
            } => {
                let (operation, resources) = runner_target(
                    runner_id,
                    Operation::SetRunnerRunLimit,
                    Operation::SetPlatformRunnerRunLimit,
                );
                (
                    operation,
                    resources,
                    Some(encode_body(&json!({"runLimit": run_limit}))?),
                )
            }
            Self::SetRunnerPrivilegedSandbox { runner_id, allowed } => {
                let (operation, resources) = runner_target(
                    runner_id,
                    Operation::SetRunnerPrivilegedSandbox,
                    Operation::SetPlatformRunnerPrivilegedSandbox,
                );
                (
                    operation,
                    resources,
                    Some(encode_body(&json!({"allowed": allowed}))?),
                )
            }
            Self::SetRunnerSharedProjects {
                runner_id,
                project_ids,
            } => (
                Operation::SetRunnerSharedProjects,
                vec![runner_id],
                Some(encode_body(&json!({"projectIds": project_ids}))?),
            ),
            Self::GetRunnerMaintenance { runner_id, .. } => {
                (Operation::GetRunnerMaintenance, vec![runner_id], None)
            }
            Self::ApplyRunnerMaintenance { runner_id, .. } => {
                (Operation::ApplyRunnerMaintenance, vec![runner_id], None)
            }
            Self::SetRunnerRuntime { input } => (
                Operation::SetRunnerRuntime,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::TestRunnerRuntime {
                runner_id,
                provider,
            } => (
                Operation::TestRunnerRuntime,
                vec![],
                Some(encode_body(
                    &json!({"runnerId": runner_id, "provider": provider}),
                )?),
            ),
            Self::SaveRunnerLoginModels { runner_id, input } => (
                Operation::SaveRunnerLoginModels,
                vec![runner_id],
                Some(encode_body(input)?),
            ),
            Self::ProbeRunnerLoginModels { runner_id, input } => (
                Operation::ProbeRunnerLoginModels,
                vec![runner_id],
                Some(encode_body(input)?),
            ),
            Self::ListCatalog { kind, .. } => (kind.list(), vec![], None),
            Self::SaveCatalog { kind, input } => (kind.save(), vec![], Some(encode_body(input)?)),
            Self::DeleteCatalog {
                kind: CatalogKind::Agents,
                asset_id,
            } => (Operation::DeleteAgent, vec![asset_id], None),
            Self::DeleteCatalog { kind, .. } => (kind.delete(), vec![], None),
            Self::GetAgent { agent_id } => (Operation::GetAgent, vec![agent_id], None),
            Self::CloneAgent { agent_id, input } => (
                Operation::CloneAgent,
                vec![agent_id],
                Some(encode_body(input)?),
            ),
            Self::GetAgentRevision {
                agent_id,
                revision_id,
            } => (
                Operation::GetAgentRevision,
                vec![agent_id, revision_id],
                None,
            ),
            Self::ListAgentRevisions { agent_id } => {
                (Operation::ListAgentRevisions, vec![agent_id], None)
            }
            Self::RestoreAgentRevision {
                agent_id,
                revision_id,
            } => (
                Operation::RestoreAgentRevision,
                vec![agent_id, revision_id],
                Some("{}".into()),
            ),
            Self::ListExecutors => (Operation::ListExecutors, vec![], None),
            Self::ListExecutorModels { .. } => (Operation::ListExecutorModels, vec![], None),
        };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        let query = match self {
            Self::GetPlatformCodeBuddyKey { environment } => {
                environment.as_deref().map(|value| ("environment", value))
            }
            Self::ListRunners { project_id, .. }
            | Self::GetRunnerDefault { project_id, .. }
            | Self::SetRunnerDefault { project_id, .. }
            | Self::SetRunnerRunLimit { project_id, .. }
            | Self::ListCatalog { project_id, .. }
            | Self::ListExecutorModels { project_id, .. } => project_id
                .as_deref()
                .filter(|value| !value.is_empty())
                .map(|value| ("projectId", value)),
            Self::DeleteCatalog { kind, asset_id } if !matches!(kind, CatalogKind::Agents) => {
                Some(("id", asset_id.as_str()))
            }
            Self::ListMcpMarket { q: Some(q) } => Some(("q", q.as_str())),
            _ => None,
        };
        if let Some((name, value)) = query {
            request.url.query_pairs_mut().append_pair(name, value);
        }
        match self {
            Self::ListExecutorModels { builtin: true, .. } => {
                request.url.query_pairs_mut().append_pair("builtin", "1");
            }
            Self::ListRunners { mine: true, .. } => {
                request.url.query_pairs_mut().append_pair("mine", "1");
            }
            Self::GetRunnerDefault {
                conversation: true, ..
            } => {
                request
                    .url
                    .query_pairs_mut()
                    .append_pair("conversation", "1");
            }
            Self::GetRunnerMaintenance { provider, .. }
            | Self::ApplyRunnerMaintenance { provider, .. } => {
                if let Some(provider) = provider {
                    request
                        .url
                        .query_pairs_mut()
                        .append_pair("provider", provider);
                }
                if matches!(
                    self,
                    Self::GetRunnerMaintenance {
                        status_only: true,
                        ..
                    }
                ) {
                    request.url.query_pairs_mut().append_pair("status", "1");
                }
            }
            _ => {}
        }
        Ok(request)
    }
}

fn runner_target(id: &str, personal: Operation, platform: Operation) -> (Operation, Vec<&str>) {
    if id == "platform" {
        (platform, vec![])
    } else {
        (personal, vec![id])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(input: Value) -> ExecutionRequest {
        let call: AdminCall = serde_json::from_value(input).unwrap();
        call.request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn mcp_market_and_custom_bindings_keep_queries_and_scope() {
        let list = request(json!({"action":"listMcpMarket","q":"GitHub + team"}));
        assert_eq!(list.url.path(), "/team/mantis/api/mcp-market");
        assert_eq!(list.url.query(), Some("q=GitHub+%2B+team"));
        assert_eq!(list.method, "GET");

        let install = json!({"marketId":"github","scope":"project","projectId":"team-a"});
        let mutation = request(json!({"action":"installMcpMarketItem","input":install}));
        assert_eq!(mutation.url.path(), "/team/mantis/api/mcp-market/install");
        assert_eq!(mutation.method, "POST");
        assert_eq!(
            serde_json::from_str::<Value>(&mutation.body.unwrap()).unwrap(),
            install
        );

        let custom = json!({"scope":"personal","projectId":"","server":{
            "id":"local","name":"Local MCP","transport":"stdio","args":["server.js","--stdio"],
            "environment":{"GATEWAY_TOKEN":"${secret:fixture-key}"}, "timeoutSec":0,
            "workingDirectory":"","pathEntries":["tools/bin"]}});
        let mutation = request(json!({"action":"createCustomMcpServer","input":custom}));
        assert_eq!(mutation.url.path(), "/team/mantis/api/mcp-servers/custom");
        assert_eq!(
            serde_json::from_str::<Value>(&mutation.body.unwrap()).unwrap(),
            custom
        );
    }

    #[test]
    fn keeps_agent_history_and_model_catalog_scoped_to_the_portal() {
        let revision = request(json!({
            "action": "getAgentRevision", "agentId": "role#1", "revisionId": "version/1"
        }));
        assert_eq!(revision.method, "GET");
        assert_eq!(
            revision.url.path(),
            "/team/mantis/api/agents/role%231/revisions/version%2F1"
        );
        assert_eq!(revision.body, None);

        let catalog = request(json!({
            "action": "listExecutorModels", "projectId": "Team + 1", "builtin": true
        }));
        assert_eq!(catalog.url.path(), "/team/mantis/api/executor-models");
        assert_eq!(catalog.url.query(), Some("projectId=Team+%2B+1&builtin=1"));
        assert_eq!(
            request(json!({"action": "listExecutorModels"})).url.query(),
            None
        );

        let copy = request(json!({
            "action": "cloneAgent", "agentId": "role#1",
            "input": {"id": "new-role", "name": "Role copy", "projectId": "team-two"}
        }));
        assert_eq!(copy.method, "POST");
        assert_eq!(copy.url.path(), "/team/mantis/api/agents/role%231/clone");
        assert_eq!(
            serde_json::from_str::<Value>(&copy.body.unwrap()).unwrap(),
            json!({"id": "new-role", "name": "Role copy", "projectId": "team-two"})
        );
    }

    #[test]
    fn distinguishes_personal_and_platform_runner_and_preserves_zero_and_false() {
        let limit =
            request(json!({"action":"setRunnerRunLimit", "runnerId":"my-runner", "runLimit":0}));
        assert_eq!(limit.method, "PUT");
        assert_eq!(
            limit.url.path(),
            "/team/mantis/api/runners/my-runner/run-limit"
        );
        assert_eq!(limit.body.as_deref(), Some(r#"{"runLimit":0}"#));
        let privileged = request(
            json!({"action":"setRunnerPrivilegedSandbox", "runnerId":"platform", "allowed":false}),
        );
        assert_eq!(
            privileged.url.path(),
            "/team/mantis/api/runners/platform/privileged-sandbox"
        );
        assert_eq!(privileged.body.as_deref(), Some(r#"{"allowed":false}"#));
        let default = request(
            json!({"action":"setRunnerDefault","projectId":"team & project",
            "input":{"runnerId":"","mode":"auto"}}),
        );
        assert_eq!(
            default.url.query_pairs().next().unwrap().1,
            "team & project"
        );
        assert_eq!(
            default.body.as_deref(),
            Some(r#"{"runnerId":"","mode":"auto"}"#)
        );
    }

    #[test]
    fn preserves_legacy_runner_filters_and_partial_updates() {
        let personal = request(json!({"action":"listRunners", "mine":true}));
        assert_eq!(personal.url.query(), Some("mine=1"));
        let conversation = request(
            json!({"action":"getRunnerDefault", "projectId":"team + 1", "conversation":true}),
        );
        assert_eq!(
            conversation.url.query(),
            Some("projectId=team+%2B+1&conversation=1")
        );
        let provider = request(json!({"action":"getRunnerMaintenance", "runnerId":"mine",
            "provider":"local CLI", "statusOnly":true}));
        assert_eq!(provider.url.query(), Some("provider=local+CLI&status=1"));
        let start = request(
            json!({"action":"applyRunnerMaintenance", "runnerId":"mine", "provider":"codex"}),
        );
        assert_eq!(start.url.query(), Some("provider=codex"));
        let default = request(
            json!({"action":"setRunnerDefault", "projectId":"team", "input":{"mode":"auto"}}),
        );
        assert_eq!(default.body.as_deref(), Some(r#"{"mode":"auto"}"#));
        let runtime = request(
            json!({"action":"setRunnerRuntime", "input":{"runnerId":"mine", "provider":"codex", "authMode":"local"}}),
        );
        assert_eq!(
            runtime.body.as_deref(),
            Some(r#"{"runnerId":"mine","provider":"codex","authMode":"local"}"#)
        );
        let models =
            json!({"provider":"codex", "models":[{"id":"example", "reasoningEfforts":[]}]});
        let catalog =
            request(json!({"action":"saveRunnerLoginModels", "runnerId":"mine", "input": models}));
        assert_eq!(catalog.url.path(), "/team/mantis/api/runners/mine/models");
        assert_eq!(
            serde_json::from_str::<Value>(&catalog.body.unwrap()).unwrap(),
            models
        );
    }

    #[test]
    fn preserves_catalog_fields_and_uses_catalog_specific_delete_routes() {
        let input = json!({"id":"agent-one", "name":"Reviewer", "rules":["project-rule"], "loop":{"model":"codex"}, "shared":false});
        let save = request(json!({"action":"saveCatalog", "kind":"agents", "input":input}));
        assert_eq!(save.method, "PUT");
        assert_eq!(save.url.path(), "/team/mantis/api/agents");
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            input
        );
        let role =
            request(json!({"action":"deleteCatalog", "kind":"agents", "assetId":"agent-one"}));
        assert_eq!(role.url.path(), "/team/mantis/api/agents/agent-one");
        assert_eq!(role.url.query(), None);
        let sandbox = request(
            json!({"action":"deleteCatalog", "kind":"sandboxes", "assetId":"my & sandbox"}),
        );
        assert_eq!(sandbox.method, "DELETE");
        assert_eq!(sandbox.url.path(), "/team/mantis/api/sandboxes");
        assert_eq!(sandbox.url.query_pairs().next().unwrap().1, "my & sandbox");
    }
}
