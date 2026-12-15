// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use url::Url;

#[derive(Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SkillhubCall {
    List {
        filters: MarketFilters,
    },
    Categories,
    Skill {
        slug: String,
        namespace: Option<String>,
        #[serde(flatten)]
        view: SkillView,
    },
    Install {
        input: InstallInput,
    },
    Update {
        input: UpdateInput,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketFilters {
    keyword: Option<String>,
    category: Option<String>,
    sort_by: Option<String>,
    page: Option<String>,
    page_size: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "view", rename_all = "camelCase")]
pub enum SkillView {
    Detail,
    Versions,
    Files {
        version: Option<String>,
    },
    File {
        version: Option<String>,
        path: Option<String>,
    },
    Evaluation,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstallInput {
    slug: String,
    project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateInput {
    skill_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
}

impl SkillhubCall {
    pub(super) fn request(&self, base: &Url) -> Result<ExecutionRequest, Error> {
        let (operation, slug, query, body) = match self {
            Self::List { filters } => (
                Operation::ListSkillhubSkills,
                None,
                vec![
                    ("keyword", filters.keyword.as_deref()),
                    ("category", filters.category.as_deref()),
                    ("sortBy", filters.sort_by.as_deref()),
                    ("page", filters.page.as_deref()),
                    ("pageSize", filters.page_size.as_deref()),
                ],
                None,
            ),
            Self::Categories => (Operation::ListSkillhubCategories, None, vec![], None),
            Self::Skill {
                slug,
                namespace,
                view,
            } => {
                let mut query = vec![("namespace", namespace.as_deref())];
                let operation = match view {
                    SkillView::Detail => Operation::GetSkillhubSkill,
                    SkillView::Versions => Operation::ListSkillhubSkillVersions,
                    SkillView::Files { version } => {
                        query.push(("version", version.as_deref()));
                        Operation::ListSkillhubSkillFiles
                    }
                    SkillView::File { version, path } => {
                        query.push(("version", version.as_deref()));
                        query.push(("path", path.as_deref()));
                        Operation::PreviewSkillhubSkillFile
                    }
                    SkillView::Evaluation => Operation::GetSkillhubSkillEvaluation,
                };
                (operation, Some(slug.as_str()), query, None)
            }
            Self::Install { input } => (
                Operation::InstallSkillhubSkill,
                None,
                vec![],
                Some(encode_body(input)?),
            ),
            Self::Update { input } => (
                Operation::UpdateSkillhubSkill,
                None,
                vec![],
                Some(encode_body(input)?),
            ),
        };
        let mut request =
            read_request(operation, base, slug.as_slice(), "application/json", false)?;
        request.body = body;
        for (key, value) in query {
            if let Some(value) = value {
                request.url.query_pairs_mut().append_pair(key, value);
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn preserves_market_namespace_version_and_encoded_preview_path() {
        let base = Url::parse("https://execution.example/team/mantis/").unwrap();
        let bind = |call| {
            serde_json::from_value::<SkillhubCall>(call)
                .unwrap()
                .request(&base)
                .unwrap()
        };
        let preview = bind(json!({
            "action":"skill","view":"file","slug":"release-checklist",
            "namespace":"tools","version":"1.2.3+4","path":"ref/版本 +100%.md"
        }));
        assert_eq!(
            preview.url.path(),
            "/team/mantis/api/skillhub/skills/release-checklist/file"
        );
        assert_eq!(
            preview.url.query_pairs().collect::<Vec<_>>(),
            vec![
                ("namespace".into(), "tools".into()),
                ("version".into(), "1.2.3+4".into()),
                ("path".into(), "ref/版本 +100%.md".into())
            ]
        );
        let install = bind(
            json!({"action":"install","input":{"projectId":"project-a","slug":"release-checklist"}}),
        );
        assert_eq!(install.method, "POST");
        assert_eq!(
            serde_json::from_str::<Value>(install.body.as_deref().unwrap()).unwrap(),
            json!({"projectId":"project-a","slug":"release-checklist"})
        );
    }
}
