// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::Url;

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Http,
    Https,
    Ssh,
}

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum GitHostTrustCall {
    List {
        protocol: Protocol,
    },
    RegisterHttp {
        host: String,
    },
    PreviewHttps {
        input: HttpsHost,
    },
    RegisterHttps {
        input: HttpsHost,
    },
    UpdateHttps {
        host: String,
        revision: String,
        input: HttpsHost,
    },
    PreviewSsh {
        input: SshPreview,
    },
    RegisterSsh {
        host: String,
        public_keys: String,
    },
    UpdateSsh {
        host: String,
        revision: String,
        public_keys: String,
    },
    Remove {
        protocol: Protocol,
        host: String,
        revision: String,
    },
    RemoveInvalidSsh {
        host: String,
        revision: String,
    },
}

#[derive(Deserialize, Serialize)]
pub struct HttpsHost {
    #[serde(skip_serializing_if = "Option::is_none")]
    host: Option<String>,
    platform: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    addresses: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SshPreview {
    host: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    public_keys: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    probe: Option<SshProbe>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SshProbe {
    #[serde(skip_serializing_if = "Option::is_none")]
    runner_id: Option<String>,
}

impl GitHostTrustCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, resource, revision, body) = match self {
            Self::List { protocol } => {
                let operation = match protocol {
                    Protocol::Http => Operation::ListPlatformGitHTTPHosts,
                    Protocol::Https => Operation::ListPlatformGitHTTPSHosts,
                    Protocol::Ssh => Operation::ListPlatformGitSSHHosts,
                };
                (operation, None, None, None)
            }
            Self::RegisterHttp { host } => (
                Operation::CreatePlatformGitHTTPHost,
                None,
                None,
                Some(encode_body(&json!({"host": host}))?),
            ),
            Self::PreviewHttps { input } => (
                Operation::PreviewPlatformGitHTTPSHost,
                None,
                None,
                Some(encode_body(input)?),
            ),
            Self::RegisterHttps { input } => (
                Operation::CreatePlatformGitHTTPSHost,
                None,
                None,
                Some(encode_body(input)?),
            ),
            Self::UpdateHttps {
                host,
                revision,
                input,
            } => (
                Operation::UpdatePlatformGitHTTPSHost,
                Some(host),
                Some(revision),
                Some(encode_body(input)?),
            ),
            Self::PreviewSsh { input } => (
                Operation::PreviewPlatformGitSSHHost,
                None,
                None,
                Some(encode_body(input)?),
            ),
            Self::RegisterSsh { host, public_keys } => (
                Operation::CreatePlatformGitSSHHost,
                None,
                None,
                Some(encode_body(
                    &json!({"host": host, "publicKeys": public_keys}),
                )?),
            ),
            Self::UpdateSsh {
                host,
                revision,
                public_keys,
            } => (
                Operation::UpdatePlatformGitSSHHost,
                Some(host),
                Some(revision),
                Some(encode_body(&json!({"publicKeys": public_keys}))?),
            ),
            Self::Remove {
                protocol,
                host,
                revision,
            } => {
                let operation = match protocol {
                    Protocol::Http => Operation::DeletePlatformGitHTTPHost,
                    Protocol::Https => Operation::DeletePlatformGitHTTPSHost,
                    Protocol::Ssh => Operation::DeletePlatformGitSSHHost,
                };
                (operation, Some(host), Some(revision), None)
            }
            Self::RemoveInvalidSsh { revision, .. } => (
                Operation::DeleteStoredPlatformGitSSHHost,
                None,
                Some(revision),
                None,
            ),
        };
        let resources: Vec<_> = resource.into_iter().map(String::as_str).collect();
        let mut request = read_request(operation, base, &resources, "application/json", false)?;
        request.body = body;
        request.if_match = revision.map(encode_body).transpose()?;
        if let Self::RemoveInvalidSsh { host, .. } = self {
            request.url.query_pairs_mut().append_pair("host", host);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::WorkbenchCall;

    #[test]
    fn legacy_ssh_cleanup_preserves_an_empty_stored_host_and_its_quoted_revision() {
        let base = Url::parse("https://example.org/team/mantis/").unwrap();
        let call: WorkbenchCall = serde_json::from_value(json!({
            "operation": "connections",
            "call": {"action":"gitHostTrust","change":{"action":"removeInvalidSsh","host":"","revision":"stored-revision"}}
        })).unwrap();
        let request = call.request(&base).unwrap();
        assert_eq!(request.method, "DELETE");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/platform/git-ssh-hosts"
        );
        assert_eq!(request.url.query(), Some("host="));
        assert_eq!(
            request.operation_headers().collect::<Vec<_>>(),
            [("If-Match", "\"stored-revision\"")]
        );
    }
}
