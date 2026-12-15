// SPDX-License-Identifier: GPL-3.0-only
use crate::{Error, execution_routes::Operation};
use serde::Deserialize;
use url::Url;

#[derive(Deserialize)]
#[serde(untagged)]
pub enum ExecutionFileUpload {
    Asset(AssetFilesUpload),
    Assistant(AssistantAttachmentUpload),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssetFilesUpload {
    pub asset: UploadAsset,
    pub asset_id: String,
    pub files: Vec<AssetUploadFile>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UploadAsset {
    Skill,
    Mcp,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssetUploadFile {
    pub name: String,
    pub path: String,
    pub size: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssistantAttachmentUpload {
    project_id: String,
    file: AttachmentFile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachmentFile {
    name: String,
    size: u64,
}

pub struct MultipartFile<'a> {
    pub field: &'static str,
    pub name: &'a str,
    pub size: u64,
    pub path: Option<&'a str>,
}

pub struct MultipartRequest<'a> {
    pub method: &'static str,
    pub url: Url,
    pub files: Vec<MultipartFile<'a>>,
    pub project: Option<&'a str>,
}

fn valid_part(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 4096 && !value.contains(['\r', '\n', '\0'])
}

impl AssetFilesUpload {
    pub fn request(&self, base: &Url) -> Result<(&'static str, Url), Error> {
        if self.files.is_empty() || self.files.len() > 500 {
            return Err(Error::Configuration("select between 1 and 500 asset files"));
        }
        let mut total = 0u64;
        for file in &self.files {
            if !valid_part(&file.name) || !valid_part(&file.path) {
                return Err(Error::Configuration("invalid asset filename or path"));
            }
            total = total.saturating_add(file.size);
        }
        if total >= 65 << 20 {
            return Err(Error::Configuration(
                "asset upload exceeds the 65 MiB request limit",
            ));
        }
        let operation = match self.asset {
            UploadAsset::Skill => Operation::UploadSkillFiles,
            UploadAsset::Mcp => Operation::UploadMcpFiles,
        };
        operation.bind(base, Some(&self.asset_id), None)
    }
}

impl ExecutionFileUpload {
    pub fn request(&self, base: &Url) -> Result<MultipartRequest<'_>, Error> {
        match self {
            Self::Asset(upload) => {
                let (method, url) = upload.request(base)?;
                let files = upload
                    .files
                    .iter()
                    .map(|file| MultipartFile {
                        field: "files",
                        name: &file.name,
                        size: file.size,
                        path: Some(&file.path),
                    })
                    .collect();
                Ok(MultipartRequest {
                    method,
                    url,
                    files,
                    project: None,
                })
            }
            Self::Assistant(upload) => {
                let file = &upload.file;
                if file.size > 10 << 20 {
                    return Err(Error::Configuration("assistant attachment exceeds 10 MiB"));
                }
                if !valid_part(&file.name)
                    || (!upload.project_id.is_empty() && !valid_part(&upload.project_id))
                {
                    return Err(Error::Configuration(
                        "invalid assistant attachment filename or project",
                    ));
                }
                let (method, url) = Operation::UploadAssistantAttachment.bind(base, None, None)?;
                Ok(MultipartRequest {
                    method,
                    url,
                    files: vec![MultipartFile {
                        field: "file",
                        name: &file.name,
                        size: file.size,
                        path: None,
                    }],
                    project: Some(&upload.project_id),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assistant_form_keeps_its_project_and_single_file_field() {
        let base = Url::parse("https://mantis.example/team/").unwrap();
        let upload: ExecutionFileUpload = serde_json::from_str(
            r#"{"projectId":"docs","file":{"name":"设计.png","size":262145}}"#,
        )
        .unwrap();
        let request = upload.request(&base).unwrap();
        assert_eq!(request.method, "POST");
        assert_eq!(request.url.path(), "/team/api/assistant/attachments");
        assert_eq!(request.project, Some("docs"));
        let [file] = request.files.as_slice() else {
            panic!("expected one attachment")
        };
        assert_eq!(
            (file.field, file.name, file.size, file.path),
            ("file", "设计.png", 262145, None)
        );

        let oversized: ExecutionFileUpload =
            serde_json::from_str(r#"{"projectId":"","file":{"name":"large.zip","size":10485761}}"#)
                .unwrap();
        assert!(oversized.request(&base).is_err());
    }
}
