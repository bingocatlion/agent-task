// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum AccessCall {
    ListProjectCredentials {
        project_id: String,
    },
    CreateProjectCredential {
        project_id: String,
        input: ProjectCredential,
    },
    UpdateProjectCredential {
        project_id: String,
        credential_id: String,
        input: ProjectCredential,
    },
    DeleteProjectCredential {
        project_id: String,
        credential_id: String,
    },
    ListPersonalTokens,
    CreatePersonalToken {
        input: PersonalToken,
    },
    RevokePersonalToken {
        token_id: String,
    },
    ListUsers,
    ListOwnGitSshKeys {
        user_id: String,
    },
    SaveOwnGitSshKey {
        user_id: String,
        input: GitSshCredentialInput,
    },
    DeleteOwnGitSshKey {
        user_id: String,
        credential_id: String,
    },
    ListOwnGitHttpCredentials {
        user_id: String,
    },
    SaveOwnGitHttpCredential {
        user_id: String,
        input: GitHttpCredentialInput,
    },
    DeleteOwnGitHttpCredential {
        user_id: String,
        credential_id: String,
    },
    VerifyOwnGitHttpCredential {
        user_id: String,
        credential_id: String,
        repo_url: Option<String>,
    },
    #[serde(rename = "verifyStoredGitHubToken")]
    VerifyStoredGitHubToken {
        user_id: String,
    },
    #[serde(rename = "verifyDraftGitHubToken")]
    VerifyDraftGitHubToken {
        user_id: String,
        token: Option<String>,
    },
    ProbeOwnCliModels {
        user_id: String,
        input: CliModelProbeInput,
    },
    UpdateOwnCredentials {
        user_id: String,
        input: Map<String, Value>,
    },
    UpdateModelCredential {
        user_id: u64,
        provider: String,
        input: ModelCredential,
    },
    ListPlatformAdmins,
    SetPlatformAdmin {
        login_name: String,
        enabled: bool,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectCredential {
    name: String,
    kind: ProjectCredentialKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    disabled: Option<bool>,
    fields: Vec<CredentialField>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ProjectCredentialKind {
    Token,
    UsernamePassword,
    Aksk,
    Custom,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CredentialField {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    previous_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PersonalToken {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_in_days: Option<u32>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GitSshCredentialInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    host: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    private_key: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHttpCredentialInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    host: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CliModelProbeInput {
    engine: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    environment: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCredential {
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    api_key_clear: bool,
    base_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    models: Option<Vec<CredentialModel>>,
}

#[derive(Deserialize, Serialize)]
struct CredentialModel {
    id: String,
    #[serde(flatten)]
    attributes: Map<String, Value>,
}

impl AccessCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resources, body): (_, Vec<&str>, _) = match self {
            Self::ListProjectCredentials { project_id } => {
                (Operation::ListProjectCredentials, vec![project_id], None)
            }
            Self::CreateProjectCredential { project_id, input } => (
                Operation::CreateProjectCredential,
                vec![project_id],
                Some(encode_body(input)?),
            ),
            Self::UpdateProjectCredential {
                project_id,
                credential_id,
                input,
            } => (
                Operation::UpdateProjectCredential,
                vec![project_id, credential_id],
                Some(encode_body(input)?),
            ),
            Self::DeleteProjectCredential {
                project_id,
                credential_id,
            } => (
                Operation::DeleteProjectCredential,
                vec![project_id, credential_id],
                None,
            ),
            Self::ListPersonalTokens => (Operation::ListPersonalTokens, vec![], None),
            Self::CreatePersonalToken { input } => (
                Operation::CreatePersonalToken,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::RevokePersonalToken { token_id } => {
                (Operation::RevokePersonalToken, vec![token_id], None)
            }
            Self::ListUsers => (Operation::ListUsers, vec![], None),
            Self::ListOwnGitSshKeys { user_id } => {
                (Operation::ListOwnGitSSHKeys, vec![user_id], None)
            }
            Self::SaveOwnGitSshKey { user_id, input } => (
                Operation::SaveOwnGitSSHKey,
                vec![user_id],
                Some(encode_body(input)?),
            ),
            Self::DeleteOwnGitSshKey {
                user_id,
                credential_id,
            } => (
                Operation::DeleteOwnGitSSHKey,
                vec![user_id, credential_id],
                None,
            ),
            Self::ListOwnGitHttpCredentials { user_id } => {
                (Operation::ListOwnGitHTTPCredentials, vec![user_id], None)
            }
            Self::SaveOwnGitHttpCredential { user_id, input } => (
                Operation::SaveOwnGitHTTPCredential,
                vec![user_id],
                Some(encode_body(input)?),
            ),
            Self::DeleteOwnGitHttpCredential {
                user_id,
                credential_id,
            } => (
                Operation::DeleteOwnGitHTTPCredential,
                vec![user_id, credential_id],
                None,
            ),
            Self::VerifyOwnGitHttpCredential {
                user_id,
                credential_id,
                repo_url,
            } => (
                Operation::VerifyOwnGitHTTPCredential,
                vec![user_id, credential_id],
                repo_url
                    .as_ref()
                    .map(|url| encode_body(&json!({"repoUrl":url})))
                    .transpose()?,
            ),
            Self::VerifyStoredGitHubToken { user_id } => {
                (Operation::VerifyStoredGitHubToken, vec![user_id], None)
            }
            Self::VerifyDraftGitHubToken { user_id, token } => (
                Operation::VerifyDraftGitHubToken,
                vec![user_id],
                Some(encode_body(&json!({"token":token}))?),
            ),
            Self::ProbeOwnCliModels { user_id, input } => (
                Operation::ProbeOwnCliModels,
                vec![user_id],
                Some(encode_body(input)?),
            ),
            Self::UpdateOwnCredentials { user_id, input } => (
                Operation::UpdateOwnCredentials,
                vec![user_id],
                Some(encode_body(input)?),
            ),
            Self::UpdateModelCredential {
                user_id,
                provider,
                input,
            } => {
                let mut request = read_request(
                    Operation::UpdateOwnCredentials,
                    base,
                    &[&user_id.to_string()],
                    "application/json",
                    false,
                )?;
                request.body = Some(input.encode(provider)?);
                return Ok(request);
            }
            Self::ListPlatformAdmins => (Operation::ListPlatformAdmins, vec![], None),
            Self::SetPlatformAdmin {
                login_name,
                enabled,
            } => (
                Operation::SetPlatformAdmin,
                vec![],
                Some(encode_body(
                    &json!({"loginName":login_name,"role":if *enabled {"admin"} else {""}}),
                )?),
            ),
        };
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        Ok(request)
    }
}

impl ModelCredential {
    fn encode(&self, provider: &str) -> Result<String, Error> {
        let prefix = match provider {
            "codex" => "codex",
            "claude-code" => "claudeCode",
            "codebuddy" => "codeBuddy",
            _ => return encode_body(&json!({"agentCliCredentials": {provider: self}})),
        };
        let mut body = Map::from_iter([
            (
                format!("{prefix}ApiKeyClear"),
                Value::Bool(self.api_key_clear),
            ),
            (
                format!("{prefix}BaseUrl"),
                Value::String(self.base_url.clone()),
            ),
        ]);
        if let Some(key) = &self.api_key {
            body.insert(format!("{prefix}ApiKey"), Value::String(key.clone()));
        }
        if let Some(models) = &self.models {
            let models = serde_json::to_value(models)
                .map_err(|_| Error::Configuration("invalid model credentials payload"))?;
            body.insert(format!("{prefix}Models"), models);
        }
        encode_body(&body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(input: Value) -> ExecutionRequest {
        let call: AccessCall = serde_json::from_value(input).unwrap();
        call.request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn model_probe_and_settings_preserve_explicit_form_values() {
        let input = json!({"engine":"codebuddy","environment":"","baseUrl":"","apiKey":""});
        let probe = compile(json!({"action":"probeOwnCliModels","userId":"3","input":input}));
        assert_eq!(
            probe.url.path(),
            "/team/mantis/api/users/3/cli-models/probe"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&probe.body.unwrap()).unwrap(),
            input
        );

        let patch = json!({"codexModels":[],"codexApiKeyClear":false,"assistantDefaults":{"projectId":"one"},
            "agentCliCredentials":{"zcode":{"baseUrl":"","protocol":"messages"}}});
        let save = compile(json!({"action":"updateOwnCredentials","userId":"3","input":patch}));
        assert_eq!(save.url.path(), "/team/mantis/api/users/3/credentials");
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            patch
        );
    }

    #[test]
    fn personal_git_writes_keep_optional_credentials_and_exact_account_scope() {
        let input = json!({"id":"existing","host":"git.example.test:2222","name":"Key",
            "privateKey":"fixture
with newline
"});
        let save =
            compile(json!({"action":"saveOwnGitSshKey","userId":"9007199254740993","input":input}));
        assert_eq!(
            save.url.path(),
            "/team/mantis/api/users/9007199254740993/git-ssh-keys"
        );
        assert_eq!(save.method, "PUT");
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            input
        );

        let input = json!({"id":"existing","host":"git.example.test","name":"Edited","token":""});
        let edit = compile(json!({"action":"saveOwnGitHttpCredential","userId":"2","input":input}));
        assert_eq!(
            serde_json::from_str::<Value>(&edit.body.unwrap()).unwrap(),
            input
        );
        let delete = compile(
            json!({"action":"deleteOwnGitHttpCredential","userId":"2","credentialId":"a/b +%"}),
        );
        assert_eq!(
            delete.url.path(),
            "/team/mantis/api/users/2/git-http-credentials/a%2Fb%20+%25"
        );
        assert_eq!(delete.method, "DELETE");
        assert_eq!(delete.body, None);
    }

    #[test]
    fn personal_git_verification_sends_a_body_only_when_needed() {
        let plain = compile(json!({"action":"verifyOwnGitHttpCredential","userId":"3",
            "credentialId":"host","repoUrl":"http://git.example.test/repository.git"}));
        assert_eq!(
            plain.url.path(),
            "/team/mantis/api/users/3/git-http-credentials/host/verify"
        );
        assert_eq!(
            plain.body.as_deref(),
            Some(r#"{"repoUrl":"http://git.example.test/repository.git"}"#)
        );
        let secure = compile(
            json!({"action":"verifyOwnGitHttpCredential","userId":"3","credentialId":"host"}),
        );
        assert!(secure.body.is_none());
        let stored = compile(json!({"action":"verifyStoredGitHubToken","userId":"3"}));
        let draft = compile(json!({"action":"verifyDraftGitHubToken","userId":"3","token":"test"}));
        assert_eq!(stored.url, draft.url);
        assert_eq!(stored.method, "GET");
        assert!(stored.body.is_none());
        assert_eq!(draft.method, "POST");
        assert_eq!(draft.body.as_deref(), Some(r#"{"token":"test"}"#));
    }

    #[test]
    fn updating_project_credentials_keeps_omitted_fields_and_explicit_empty_values_distinct() {
        let input = json!({"name":"Integration", "kind":"custom", "disabled":false,"fields":[
            {"name":"RENAMED","previousName":"OLD"},
            {"name":"EMPTY","value":""}
        ]});
        let request = compile(
            json!({"action":"updateProjectCredential","projectId":"project-a",
            "credentialId":"cred-1","input":input}),
        );
        assert_eq!(request.method, "PUT");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/projects/project-a/credentials/cred-1"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn creating_project_credentials_allows_the_server_default_for_disabled() {
        let input = json!({"name":"Integration","kind":"token","fields":[{"name":"INTEGRATION_TOKEN","value":"fixture"}]});
        let request = compile(
            json!({"action":"createProjectCredential","projectId":"project-a","input":input}),
        );
        assert_eq!(request.method, "POST");
        assert_eq!(
            serde_json::from_str::<Value>(&request.body.unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn model_settings_keep_empty_replacement_separate_from_omitted_model_lists() {
        let native = compile(
            json!({"action":"updateModelCredential","userId":3,"provider":"claude-code",
            "input":{"apiKeyClear":true,"baseUrl":"","models":[]}}),
        );
        assert_eq!(native.url.path(), "/team/mantis/api/users/3/credentials");
        assert_eq!(
            serde_json::from_str::<Value>(&native.body.unwrap()).unwrap(),
            json!({"claudeCodeApiKeyClear":true,"claudeCodeBaseUrl":"","claudeCodeModels":[]})
        );
        let external = compile(
            json!({"action":"updateModelCredential","userId":3,"provider":"cursor",
            "input":{"apiKeyClear":false,"baseUrl":""}}),
        );
        assert_eq!(
            serde_json::from_str::<Value>(&external.body.unwrap()).unwrap(),
            json!({"agentCliCredentials":{"cursor":{"apiKeyClear":false,"baseUrl":""}}})
        );
    }
}
