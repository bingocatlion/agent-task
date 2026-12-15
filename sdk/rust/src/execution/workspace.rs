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
pub enum WorkspaceCall {
    Tree {
        path: Option<String>,
    },
    File {
        path: String,
        git_ref: Option<String>,
    },
    Log {
        repository: Option<String>,
    },
    Commit {
        repository: Option<String>,
        id: String,
    },
    Search {
        q: String,
    },
    Write {
        input: WorkspaceWrite,
    },
    Terminal {
        input: TerminalRequest,
    },
    Preparation,
    Prepare,
    Use,
    CaptureCheckpoint,
    CheckpointStatus,
    Restore {
        prefer_async: bool,
    },
    Release,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceWrite {
    path: String,
    content: String,
    expected_sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum TerminalOperation {
    Open,
    Read,
    Input,
    Resize,
    Close,
}

#[derive(Deserialize, Serialize)]
pub struct TerminalRequest {
    operation: TerminalOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cols: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<i64>,
}

impl WorkspaceCall {
    pub(super) fn request(&self, base: &Url, run_id: &str) -> Result<ExecutionRequest, Error> {
        let (operation, body, filters) = match self {
            Self::Tree { path } => (
                Operation::ListRunWorkspaceTree,
                None,
                [path.as_deref().map(|value| ("path", value)), None],
            ),
            Self::File { path, git_ref } => (
                Operation::GetRunWorkspaceFile,
                None,
                [
                    Some(("path", path.as_str())),
                    git_ref.as_deref().map(|value| ("ref", value)),
                ],
            ),
            Self::Log { repository } => (
                Operation::ListRunWorkspaceGitHistory,
                None,
                [
                    repository.as_deref().map(|value| ("repository", value)),
                    None,
                ],
            ),
            Self::Commit { repository, id } => (
                Operation::GetRunWorkspaceCommit,
                None,
                [
                    repository.as_deref().map(|value| ("repository", value)),
                    Some(("id", id.as_str())),
                ],
            ),
            Self::Search { q } => (
                Operation::SearchRunWorkspace,
                None,
                [Some(("q", q.as_str())), None],
            ),
            Self::Write { input } => (
                Operation::WriteRunWorkspaceFile,
                Some(encode_body(input)?),
                [None; 2],
            ),
            Self::Terminal { input } => (
                Operation::ControlRunWorkspaceTerminal,
                Some(encode_body(input)?),
                [None; 2],
            ),
            Self::Preparation => (Operation::GetRunWorkspacePreparation, None, [None; 2]),
            Self::Prepare => (Operation::PrepareRunWorkspace, None, [None; 2]),
            Self::Use => (Operation::RecordRunWorkspaceUse, None, [None; 2]),
            Self::CaptureCheckpoint => (Operation::CaptureRunWorkspaceCheckpoint, None, [None; 2]),
            Self::CheckpointStatus => (Operation::GetRunWorkspaceCheckpointStatus, None, [None; 2]),
            Self::Restore { .. } => (Operation::RestoreRunWorkspace, None, [None; 2]),
            Self::Release => (Operation::ReleaseRunWorkspace, None, [None; 2]),
        };
        let mut request = read_request(operation, base, &[run_id], "application/json", false)?;
        request.body = body;
        request.prefer_async = matches!(self, Self::Restore { prefer_async: true });
        for (name, value) in filters.into_iter().flatten() {
            request.url.query_pairs_mut().append_pair(name, value);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn request(input: Value) -> ExecutionRequest {
        let call: WorkspaceCall = serde_json::from_value(input).unwrap();
        let base = Url::parse("https://mantis.example/team/mantis/").unwrap();
        call.request(&base, "run #1").unwrap()
    }

    #[test]
    fn binds_git_file_access_to_the_instance_and_encodes_both_query_values() {
        let file =
            request(json!({"action":"file", "path":"assets/文档 +100%.txt", "gitRef":"HEAD~1"}));
        assert_eq!(
            file.url.path(),
            "/team/mantis/api/runs/run%20%231/workspace/file"
        );
        assert_eq!(
            file.url.query_pairs().into_owned().collect::<Vec<_>>(),
            vec![
                ("path".into(), "assets/文档 +100%.txt".into()),
                ("ref".into(), "HEAD~1".into())
            ]
        );
    }

    #[test]
    fn preserves_an_empty_save_and_replays_only_the_selected_restore_contract() {
        let input = json!({"path":"empty.txt", "content":"", "expectedSha256":"missing"});
        let save = request(json!({"action":"write","input":input}));
        assert_eq!(save.method, "PUT");
        assert_eq!(
            serde_json::from_str::<Value>(&save.body.unwrap()).unwrap(),
            input
        );
        let terminal = request(
            json!({"action":"terminal","input":{"operation":"input","id":"terminal-1","data":"a\r"}}),
        );
        assert_eq!(
            serde_json::from_str::<Value>(&terminal.body.unwrap()).unwrap()["data"],
            "a\r"
        );
        let restore = request(json!({"action":"restore","preferAsync":true}));
        assert!(restore.prefer_async);
        assert_eq!(restore.method, "POST");
        assert!(!request(json!({"action":"restore","preferAsync":false})).prefer_async);
    }

    #[test]
    fn binds_checkpoint_capture_and_status_without_body_or_async_preference() {
        for (action, method) in [("captureCheckpoint", "POST"), ("checkpointStatus", "GET")] {
            let checkpoint = request(json!({"action": action}));
            assert_eq!(checkpoint.method, method);
            assert_eq!(
                checkpoint.url.as_str(),
                "https://mantis.example/team/mantis/api/runs/run%20%231/workspace/checkpoint"
            );
            assert!(checkpoint.body.is_none());
            assert!(!checkpoint.prefer_async);
        }
    }
}
