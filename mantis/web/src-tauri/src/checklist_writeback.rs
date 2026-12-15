// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    desktop_monitor::valid_project, local_hub::LocalHub, new_command, sidecar_path,
    team::require_local_window,
};
use mantis_sdk::{
    HubClient,
    checklists::{
        ChecklistMismatch, ChecklistWriteback, ChecklistWritebackReceipt, PendingChecklistTask,
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io::Write, path::PathBuf, process::Stdio};
use tauri::{State, WebviewWindow};

#[derive(Deserialize)]
struct FileResult<'a> {
    written: usize,
    file_sha256: Option<&'a str>,
    #[serde(borrow)]
    conflict: Option<FileConflict<'a>>,
    message: Option<String>,
}

#[derive(Deserialize)]
struct FileConflict<'a> {
    file_sha256: &'a str,
    #[serde(borrow, default)]
    mismatches: Vec<ChecklistMismatch<'a>>,
}

#[derive(Serialize)]
pub(crate) struct WritebackResult {
    written: usize,
    conflict: Option<String>,
    receipt: ChecklistWritebackReceipt,
}

#[tauri::command]
pub(crate) async fn write_desktop_checklist(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    project: String,
    change: String,
    task_id: String,
    file: PathBuf,
) -> Result<WritebackResult, String> {
    require_local_window(&window)?;
    if !valid_project(&project) || !valid_project(&change) || !valid_project(&task_id) {
        return Err("项目、变更或任务 ID 无效".into());
    }
    if !file.is_absolute() || !file.file_name().is_some_and(|name| name == "tasks.md") {
        return Err("请输入本地 tasks.md 的完整路径".into());
    }
    let hub = hub.running()?;
    let client = HubClient::new(&format!("http://{}", hub.address), &hub.token)
        .map_err(|error| error.to_string())?;
    let pending = client
        .pending_checklist_writeback(&project, &change)
        .await
        .map_err(|error| error.to_string())?;
    let approved = pending
        .into_iter()
        .find(|task| task.task_id == task_id)
        .ok_or("此任务没有待回写的获批条目，请刷新任务状态")?;
    let input = serde_json::to_vec(&serde_json::json!({"file": file, "task": &approved}))
        .map_err(|_| "无法读取回写文件坐标")?;
    let output = tauri::async_runtime::spawn_blocking(move || apply_local_file(&input))
        .await
        .map_err(|_| "本地清单回写进程中断")??;
    finish_writeback(&client, &project, &change, approved, &output).await
}

fn apply_local_file(input: &[u8]) -> Result<Vec<u8>, String> {
    let binary = sidecar_path("mantis-hub").map_err(|_| "无法定位本地清单工具")?;
    let mut command = new_command(&binary);
    for (name, _) in
        std::env::vars_os().filter(|(name, _)| name.to_string_lossy().starts_with("MANTIS_"))
    {
        command.env_remove(name);
    }
    let mut child = command
        .arg("apply-checklist-file")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| "无法启动本地清单工具")?;
    let sent = child
        .stdin
        .take()
        .ok_or("无法打开清单回写管道")?
        .write_all(input);
    let output = child
        .wait_with_output()
        .map_err(|_| "无法读取清单回写结果")?;
    if sent.is_err() || !output.status.success() {
        return Err("本地清单工具执行失败".into());
    }
    Ok(output.stdout)
}

async fn finish_writeback(
    client: &HubClient,
    project: &str,
    change: &str,
    approved: PendingChecklistTask,
    output: &[u8],
) -> Result<WritebackResult, String> {
    let file: FileResult<'_> = serde_json::from_slice(output).map_err(|_| "清单工具的回执无效")?;
    let (digest, mismatches) = match &file.conflict {
        Some(conflict) => (
            Some(conflict.file_sha256),
            Some(conflict.mismatches.as_slice()),
        ),
        None => (file.file_sha256, None),
    };
    let file_sha256 = digest.ok_or_else(|| {
        file.message
            .clone()
            .unwrap_or_else(|| "清单工具未返回文件摘要".into())
    })?;
    let source = approved.source.as_ref();
    let mut report = ChecklistWriteback {
        project,
        change,
        tasks: std::slice::from_ref(&approved),
        confirmation_id: "",
        file_sha256,
        repository_id: source.map(|value| value.repository_id.as_str()),
        source_path: source.map(|value| value.path.as_str()),
        mismatches,
    };
    let coordinates = serde_json::to_vec(&report).map_err(|_| "无法编码回写确认")?;
    let digest: String = Sha256::digest(coordinates)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let confirmation = format!("writeback-{digest}");
    report.confirmation_id = &confirmation;
    let receipt = client
        .report_checklist_writeback(&report)
        .await
        .map_err(|error| error.to_string())?;
    Ok(WritebackResult {
        written: file.written,
        conflict: file.message,
        receipt,
    })
}
