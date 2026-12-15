// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, UploadAsset, read_request};
use crate::{Error, execution_routes::Operation};
use serde::Deserialize;
use url::Url;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AssetFile {
    asset: UploadAsset,
    asset_id: String,
    path: String,
}

impl AssetFile {
    pub fn filename(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or_default()
    }

    pub(super) fn request(&self, base: &Url, download: bool) -> Result<ExecutionRequest, Error> {
        let operation = match (&self.asset, download) {
            (UploadAsset::Skill, true) => Operation::DownloadSkillFile,
            (UploadAsset::Skill, false) => Operation::DeleteSkillFile,
            (UploadAsset::Mcp, true) => Operation::DownloadMcpFile,
            (UploadAsset::Mcp, false) => Operation::DeleteMcpFile,
        };
        let accept = if download {
            "application/octet-stream"
        } else {
            "application/json"
        };
        read_request(
            operation,
            base,
            &[&self.asset_id, &self.path],
            accept,
            download,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolves_nested_asset_paths_under_the_deployment_prefix() {
        let base = Url::parse("https://example.test/team/mantis/").unwrap();
        let input = json!({"asset":"skill","assetId":"role-notes","path":"assets/验收 #100%.bin"});
        let file: AssetFile = serde_json::from_value(input).unwrap();
        assert_eq!(file.filename(), "验收 #100%.bin");
        let request = file.request(&base, true).unwrap();
        assert_eq!(request.method, "GET");
        assert_eq!(
            request.url.as_str(),
            "https://example.test/team/mantis/api/skills/role-notes/files/assets/%E9%AA%8C%E6%94%B6%20%23100%25.bin"
        );
        assert_eq!(request.accept, "application/octet-stream");
        assert!(request.streaming);
        let input = json!({"asset":"mcp","assetId":"custom","path":"assets/file.bin"});
        let file: AssetFile = serde_json::from_value(input).unwrap();
        let request = file.request(&base, false).unwrap();
        assert_eq!(request.method, "DELETE");
        assert_eq!(
            request.url.path(),
            "/team/mantis/api/mcp-servers/custom/files/assets/file.bin"
        );
        assert!(!request.streaming);
        assert!(request.body.is_none());
    }

    #[test]
    fn rejects_non_relative_file_coordinates() {
        let base = Url::parse("https://example.test/").unwrap();
        for path in [
            "",
            "/assets/file",
            "assets//file",
            "assets/../file",
            "assets/./file",
            "assets/.. /file",
            "assets\\file",
            "assets/file\0",
        ] {
            let file: AssetFile =
                serde_json::from_value(json!({"asset":"skill","assetId":"custom","path":path}))
                    .unwrap();
            assert!(file.request(&base, true).is_err(), "{path:?}");
            assert!(file.request(&base, false).is_err(), "{path:?}");
        }
    }
}
