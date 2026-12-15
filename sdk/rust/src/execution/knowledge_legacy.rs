// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum LegacyKnowledgeCall {
    Settings,
    UpdateSettings {
        input: SettingsInput,
    },
    Check {
        input: Option<CheckInput>,
    },
    Sources {
        project_id: Option<String>,
    },
    Search {
        input: SearchInput,
    },
    Document {
        filters: DocumentFilters,
    },
    Candidates {
        project_id: Option<String>,
    },
    ListSubmissions {
        project_id: Option<String>,
        status: Option<String>,
    },
    CreateSubmission {
        input: SubmissionInput,
    },
    GetSubmission {
        id: String,
    },
    UpdateSubmission {
        id: String,
        input: SubmissionEdit,
    },
    DeleteSubmission {
        id: String,
    },
    PublishSubmission {
        id: String,
    },
    RejectSubmission {
        id: String,
        input: Option<ReviewNote>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SettingsInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    clear_token: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_sources: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_sources: Option<BTreeMap<String, Vec<String>>>,
}

#[derive(Deserialize, Serialize)]
pub struct CheckInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sources: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentFilters {
    project_id: Option<String>,
    source: Option<String>,
    path: Option<String>,
    start: Option<String>,
    end: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct Draft {
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionInput {
    #[serde(flatten)]
    draft: Draft,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    artifact_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub struct SubmissionEdit {
    #[serde(flatten)]
    draft: Draft,
    #[serde(flatten)]
    review: ReviewNote,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewNote {
    #[serde(skip_serializing_if = "Option::is_none")]
    review_note: Option<String>,
}

impl LegacyKnowledgeCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        use Operation::*;
        let (operation, resource, body) = match self {
            Self::Settings => (GetLegacyKnowledgeSettings, None, None),
            Self::UpdateSettings { input } => (
                UpdateLegacyKnowledgeSettings,
                None,
                Some(encode_body(input)?),
            ),
            Self::Check { input } => (
                CheckLegacyKnowledge,
                None,
                input.as_ref().map(encode_body).transpose()?,
            ),
            Self::Sources { .. } => (ListLegacyKnowledgeSources, None, None),
            Self::Search { input } => (SearchLegacyKnowledge, None, Some(encode_body(input)?)),
            Self::Document { .. } => (GetLegacyKnowledgeDocument, None, None),
            Self::Candidates { .. } => (ListLegacyKnowledgeCandidates, None, None),
            Self::ListSubmissions { .. } => (ListLegacyKnowledgeSubmissions, None, None),
            Self::CreateSubmission { input } => (
                CreateLegacyKnowledgeSubmission,
                None,
                Some(encode_body(input)?),
            ),
            Self::GetSubmission { id } => (GetLegacyKnowledgeSubmission, Some(id.as_str()), None),
            Self::UpdateSubmission { id, input } => (
                UpdateLegacyKnowledgeSubmission,
                Some(id.as_str()),
                Some(encode_body(input)?),
            ),
            Self::DeleteSubmission { id } => {
                (DeleteLegacyKnowledgeSubmission, Some(id.as_str()), None)
            }
            Self::PublishSubmission { id } => {
                (PublishLegacyKnowledgeSubmission, Some(id.as_str()), None)
            }
            Self::RejectSubmission { id, input } => (
                RejectLegacyKnowledgeSubmission,
                Some(id.as_str()),
                input.as_ref().map(encode_body).transpose()?,
            ),
        };
        let mut request = read_request(
            operation,
            base,
            resource.as_slice(),
            "application/json",
            false,
        )?;
        request.body = body;
        let filters: &[(&str, Option<&str>)] = match self {
            Self::Sources { project_id } | Self::Candidates { project_id } => {
                &[("projectId", project_id.as_deref())]
            }
            Self::ListSubmissions { project_id, status } => &[
                ("projectId", project_id.as_deref()),
                ("status", status.as_deref()),
            ],
            Self::Document { filters } => &[
                ("projectId", filters.project_id.as_deref()),
                ("source", filters.source.as_deref()),
                ("path", filters.path.as_deref()),
                ("start", filters.start.as_deref()),
                ("end", filters.end.as_deref()),
            ],
            _ => &[],
        };
        for (name, value) in filters {
            if let Some(value) = value {
                request.url.query_pairs_mut().append_pair(name, value);
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn compile(input: Value) -> ExecutionRequest {
        let call: LegacyKnowledgeCall = serde_json::from_value(input).unwrap();
        call.request(&Url::parse("https://example.test/team/mantis/").unwrap())
            .unwrap()
    }

    #[test]
    fn forwards_document_range_and_decoded_names_under_the_portal_prefix() {
        let request = compile(json!({"action":"document", "filters":{
            "projectId":"project + A", "source":"研发", "path":"notes/验收 +100% #1.md", "start":"0", "end":"2"
        }}));
        assert_eq!(request.url.path(), "/team/mantis/api/knowledge/document");
        assert_eq!(request.method, "GET");
        let pairs: Vec<_> = request.url.query_pairs().collect();
        assert_eq!(
            pairs,
            vec![
                ("projectId".into(), "project + A".into()),
                ("source".into(), "研发".into()),
                ("path".into(), "notes/验收 +100% #1.md".into()),
                ("start".into(), "0".into()),
                ("end".into(), "2".into()),
            ]
        );
    }

    #[test]
    fn separates_preserved_and_explicitly_empty_settings_and_review_inputs() {
        let fields = json!({"enabled":false,"clearToken":false,"token":"", "defaultSources":[], "projectSources":{"team":[]}});
        let settings = compile(json!({"action":"updateSettings","input":fields}));
        assert_eq!(
            serde_json::from_str::<Value>(&settings.body.unwrap()).unwrap(),
            fields
        );
        let rejected = compile(json!({"action":"rejectSubmission","id":"review #1"}));
        assert_eq!(rejected.method, "POST");
        assert_eq!(
            rejected.url.path(),
            "/team/mantis/api/knowledge/submissions/review%20%231/reject"
        );
        assert!(rejected.body.is_none());
    }
}
