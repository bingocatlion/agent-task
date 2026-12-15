// SPDX-License-Identifier: GPL-3.0-only
use super::{
    ExecutionRequest, assistant::KnowledgeReference, encode_body, git_hosts::GitHostTrustCall,
    read_request,
};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ConnectionsCall {
    ListBots {
        project_id: String,
    },
    CreateBot {
        input: BotInput,
    },
    UpdateBot {
        id: String,
        input: BotInput,
        request_id: Option<String>,
    },
    DeleteBot {
        id: String,
    },
    ListBotSessions {
        id: String,
        q: Option<String>,
    },
    ListConnectorTypes,
    ListConnectors,
    GetConnector {
        id: String,
    },
    ListConnectorSources {
        id: String,
    },
    CreateConnector {
        input: ConnectorInput,
    },
    UpdateConnector {
        id: String,
        input: ConnectorInput,
    },
    CheckConnector {
        id: String,
        input: Option<ConnectorInput>,
    },
    CheckConnectorDraft {
        input: Option<ConnectorInput>,
    },
    ListKnowledgeReferenceOptions {
        project_id: Option<String>,
        connector_id: Option<String>,
        sources: Option<String>,
    },
    CheckKnowledgeReferences {
        project_id: Option<String>,
        input: KnowledgeReferenceInput,
    },
    KnowledgeUsage {
        view: KnowledgeUsageView,
        filters: KnowledgeUsageFilters,
    },
    DeleteConnector {
        id: String,
    },
    AuthorizeConnector {
        kind: String,
        id: String,
    },
    GitHubStatus,
    #[serde(rename = "listGitHubRepositories")]
    ListGitHubRepositories {
        page: Option<String>,
    },
    ConfigureGitHub {
        client_id: String,
    },
    StartGitHubDeviceGrant,
    PollGitHubDeviceGrant {
        flow_id: String,
    },
    GongfengStatus,
    StartGongfengAuthorization,
    SyncStatus,
    GetSyncSettings,
    ListSyncLogs,
    CreateSyncSettings {
        input: SyncInput,
    },
    SaveSyncSettings {
        input: SyncInput,
    },
    StartSync,
    GitHostTrust {
        change: GitHostTrustCall,
    },
    GetPublicAddress,
    SetPublicAddress {
        value: String,
    },
    ClearPublicAddress,
    ListPlatformAccounts,
    CreatePlatformAccount {
        input: AccountInput,
    },
    ResetPlatformAccountPassword {
        user_id: u64,
        password: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BotInput {
    project_id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<String>,
    bot_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<String>,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    interaction_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_approval: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    card_template_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending_target_action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    config_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant_key: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connector_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clear_secret: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    config: Option<ConnectorConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<ConnectorSecret>,
    // The server merges the legacy top-level credential fields into the secret.
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ConnectorConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout_sec: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_sources: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_tools: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extra: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ConnectorSecret {
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    headers: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refresh_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_client_secret: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_token_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_token_auth_method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oauth_resource: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KnowledgeReferenceInput {
    knowledge_refs: Option<Vec<KnowledgeReference>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum KnowledgeUsageView {
    Summary,
    Events,
    Reset,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KnowledgeUsageFilters {
    project_id: Option<String>,
    connector_id: Option<String>,
    document_id: Option<String>,
    caller_kind: Option<String>,
    query: Option<String>,
    limit: Option<String>,
    offset: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_sync_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_sync_interval_sec: Option<i64>,
    #[serde(flatten)]
    extensions: Map<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountInput {
    login_name: String,
    password: String,
    admin: bool,
}

impl ConnectionsCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resources, body): (_, Vec<&str>, _) = match self {
            Self::ListBots { .. } => (Operation::ListNotificationBots, vec![], None),
            Self::CreateBot { input } => (
                Operation::CreateNotificationBot,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::UpdateBot { id, input, .. } => (
                Operation::UpdateNotificationBot,
                vec![id],
                Some(encode_body(input)?),
            ),
            Self::DeleteBot { id } => (Operation::DeleteNotificationBot, vec![id], None),
            Self::ListBotSessions { id, .. } => {
                (Operation::ListNotificationBotSessions, vec![id], None)
            }
            Self::ListConnectorTypes => (Operation::ListKnowledgeConnectorTypes, vec![], None),
            Self::ListConnectors => (Operation::ListKnowledgeConnectors, vec![], None),
            Self::GetConnector { id } => (Operation::GetKnowledgeConnector, vec![id], None),
            Self::ListConnectorSources { id } => {
                (Operation::ListKnowledgeConnectorSources, vec![id], None)
            }
            Self::ListKnowledgeReferenceOptions { .. } => {
                (Operation::ListKnowledgeReferenceOptions, vec![], None)
            }
            Self::CheckKnowledgeReferences { input, .. } => (
                Operation::CheckKnowledgeReferences,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::KnowledgeUsage { view, .. } => (
                match view {
                    KnowledgeUsageView::Summary => Operation::GetKnowledgeUsage,
                    KnowledgeUsageView::Events => Operation::ListKnowledgeUsageEvents,
                    KnowledgeUsageView::Reset => Operation::ResetKnowledgeUsage,
                },
                vec![],
                None,
            ),
            Self::CreateConnector { input } => (
                Operation::CreateKnowledgeConnector,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::UpdateConnector { id, input } => (
                Operation::UpdateKnowledgeConnector,
                vec![id],
                Some(encode_body(input)?),
            ),
            Self::CheckConnector { id, input } => (
                Operation::CheckKnowledgeConnector,
                vec![id],
                Some(
                    input
                        .as_ref()
                        .map_or_else(|| Ok("{}".into()), encode_body)?,
                ),
            ),
            Self::CheckConnectorDraft { input } => (
                Operation::CheckKnowledgeConnectorDraft,
                vec![],
                Some(
                    input
                        .as_ref()
                        .map_or_else(|| Ok("{}".into()), encode_body)?,
                ),
            ),
            Self::DeleteConnector { id } => (Operation::DeleteKnowledgeConnector, vec![id], None),
            Self::AuthorizeConnector { kind, id } => (
                Operation::AuthorizeKnowledgeConnector,
                vec![kind],
                Some(encode_body(&json!({"connectorId":id}))?),
            ),
            Self::GitHubStatus => (Operation::GetGitHubAuthorizationStatus, vec![], None),
            Self::ListGitHubRepositories { .. } => {
                (Operation::ListGitHubRepositories, vec![], None)
            }
            Self::ConfigureGitHub { client_id } => (
                Operation::ConfigureGitHubAuthorization,
                vec![],
                Some(encode_body(&json!({"clientId":client_id}))?),
            ),
            Self::StartGitHubDeviceGrant => {
                (Operation::StartGitHubDeviceGrant, vec![], Some("{}".into()))
            }
            Self::PollGitHubDeviceGrant { flow_id } => (
                Operation::PollGitHubDeviceGrant,
                vec![],
                Some(encode_body(&json!({"flowId":flow_id}))?),
            ),
            Self::GongfengStatus => (Operation::GetGongfengAuthorizationStatus, vec![], None),
            Self::StartGongfengAuthorization => {
                (Operation::StartGongfengAuthorization, vec![], None)
            }
            Self::SyncStatus => (Operation::GetSyncStatus, vec![], None),
            Self::GetSyncSettings => (Operation::GetSyncConfig, vec![], None),
            Self::ListSyncLogs => (Operation::ListSyncLogs, vec![], None),
            Self::CreateSyncSettings { input } => (
                Operation::CreateSyncConfig,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::SaveSyncSettings { input } => (
                Operation::UpdateSyncConfig,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::StartSync => (Operation::StartSync, vec![], Some("{}".into())),
            Self::GitHostTrust { change } => return change.request(base),
            Self::GetPublicAddress => (Operation::GetPlatformPublicAddress, vec![], None),
            Self::SetPublicAddress { value } => (
                Operation::SetPlatformPublicAddress,
                vec![],
                Some(encode_body(&json!({"value":value}))?),
            ),
            Self::ClearPublicAddress => (Operation::ClearPlatformPublicAddress, vec![], None),
            Self::ListPlatformAccounts => (Operation::ListPlatformAccounts, vec![], None),
            Self::CreatePlatformAccount { input } => (
                Operation::CreatePlatformAccount,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::ResetPlatformAccountPassword { user_id, password } => {
                let mut request = read_request(
                    Operation::ResetPlatformAccountPassword,
                    base,
                    &[&user_id.to_string()],
                    "application/json",
                    false,
                )?;
                request.body = Some(encode_body(&json!({"password":password}))?);
                return Ok(request);
            }
        };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        let knowledge_query = match self {
            Self::ListKnowledgeReferenceOptions {
                project_id,
                connector_id,
                sources,
            } => vec![
                ("projectId", project_id.as_deref()),
                ("connectorId", connector_id.as_deref()),
                ("sources", sources.as_deref()),
            ],
            Self::CheckKnowledgeReferences { project_id, .. } => {
                vec![("projectId", project_id.as_deref())]
            }
            Self::KnowledgeUsage { filters, .. } => vec![
                ("projectId", filters.project_id.as_deref()),
                ("connectorId", filters.connector_id.as_deref()),
                ("documentId", filters.document_id.as_deref()),
                ("callerKind", filters.caller_kind.as_deref()),
                ("query", filters.query.as_deref()),
                ("limit", filters.limit.as_deref()),
                ("offset", filters.offset.as_deref()),
            ],
            _ => Vec::new(),
        };
        for (key, value) in knowledge_query {
            if let Some(value) = value {
                request.url.query_pairs_mut().append_pair(key, value);
            }
        }
        let query = match self {
            Self::ListBots { project_id } => Some(("projectId", project_id.as_str())),
            Self::UpdateBot {
                request_id: Some(id),
                ..
            } => Some(("requestId", id.as_str())),
            Self::ListBotSessions { q: Some(q), .. } => Some(("q", q.as_str())),
            Self::ListGitHubRepositories { page: Some(page) } => Some(("page", page.as_str())),
            _ => None,
        };
        if let Some((name, value)) = query {
            request.url.query_pairs_mut().append_pair(name, value);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(input: Value) -> ExecutionRequest {
        let call: ConnectionsCall = serde_json::from_value(input).unwrap();
        call.request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn connector_probes_keep_legacy_credentials_and_unsaved_fields() {
        let fields = json!({"connectorId":"saved-a","enabled":false,"config":{"timeoutSec":0,
            "headers":{"X-App":"Mantis"},"defaultSources":[],"allowedTools":["kb_list_sources"]},
            "secret":{"headers":{"X-Key":"fixture-secret"}},"token":"old-client-token"});
        let draft = compile(json!({"action":"checkConnectorDraft","input":fields}));
        assert_eq!(
            draft.url.path(),
            "/team/mantis/api/knowledge/connectors/check"
        );
        assert_eq!(draft.method, "POST");
        assert_eq!(
            serde_json::from_str::<Value>(&draft.body.unwrap()).unwrap(),
            fields
        );

        let saved = compile(json!({"action":"checkConnector","id":"id +%"}));
        assert_eq!(
            saved.url.path(),
            "/team/mantis/api/knowledge/connectors/id%20+%25/check"
        );
        assert_eq!(saved.body.as_deref(), Some("{}"));

        let fields = json!({"enabled": false});
        let update = compile(json!({"action":"updateConnector","id":"saved-a","input":fields}));
        assert_eq!(
            serde_json::from_str::<Value>(&update.body.unwrap()).unwrap(),
            fields
        );
    }

    #[test]
    fn personal_knowledge_queries_round_trip_project_scope_and_usage_filters() {
        let options = compile(
            json!({"action":"listKnowledgeReferenceOptions","projectId":"p+1",
            "connectorId":"vault","sources":"true"}),
        );
        assert_eq!(
            options.url.path(),
            "/team/mantis/api/knowledge/reference-options"
        );
        assert_eq!(
            options.url.query(),
            Some("projectId=p%2B1&connectorId=vault&sources=true")
        );

        let events = compile(json!({"action":"knowledgeUsage","view":"events",
            "filters":{"connectorId":"vault","callerKind":"chat","query":"search + 0","limit":"50","offset":"0"}}));
        assert_eq!(events.url.path(), "/team/mantis/api/knowledge/usage/events");
        assert_eq!(
            events.url.query(),
            Some("connectorId=vault&callerKind=chat&query=search+%2B+0&limit=50&offset=0")
        );

        let reset = compile(json!({"action":"knowledgeUsage","view":"reset","filters":{}}));
        assert_eq!(reset.method, "DELETE");
        assert_eq!(reset.url.query(), None);
    }

    #[test]
    fn github_repository_page_is_forwarded_to_the_linked_account_route() {
        let request = compile(json!({"action":"listGitHubRepositories","page":"2"}));
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/auth/github/repositories"
        );
        assert_eq!(request.url.query(), Some("page=2"));
        assert_eq!(request.method, "GET");
    }

    #[test]
    fn bot_updates_send_the_original_config_version_and_keep_disabled_fields() {
        let input = json!({"projectId":"project-a","name":"Review","channel":"dingtalk","botId":"bot-a",
            "secret":"","enabled":false,"interactionEnabled":false,"configVersion":8});
        let request = compile(json!({"action":"updateBot","id":"notify-a","input":input}));
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/notification-bots/notify-a"
        );
        assert_eq!(request.method, "PUT");
        assert_eq!(
            serde_json::from_str::<Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn auxiliary_authorization_paths_and_identifiers_are_bound_below_the_portal() {
        let status = compile(json!({"action":"gitHubStatus"}));
        assert_eq!(status.url.path(), "/team/mantis/api/auth/github");
        let start = compile(json!({"action":"startGongfengAuthorization"}));
        assert_eq!(start.url.path(), "/team/mantis/api/auth/gongfeng/start");
        let check = compile(json!({"action":"authorizeConnector","kind":"mcp","id":"source-a"}));
        assert_eq!(
            check.url.path(),
            "/team/mantis/api/knowledge/oauth/mcp/authorize"
        );
        assert_eq!(check.body.as_deref(), Some(r#"{"connectorId":"source-a"}"#));
        let reset = compile(
            json!({"action":"resetPlatformAccountPassword","userId":12,"password":"test-password"}),
        );
        assert_eq!(
            reset.url.path(),
            "/team/mantis/api/platform/accounts/12/password"
        );
        assert!(reset.url.query().is_none());
    }
}
