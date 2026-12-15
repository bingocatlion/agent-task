// SPDX-License-Identifier: GPL-3.0-only
use super::{
    StreamDownload, Workbench, active_session, close_execution_stream, response_header,
    send_execution,
};
use crate::{local_execution::LocalExecutionState, team::require_local_window};
use mantis_sdk::execution::{WorkbenchCall, assistant::AssistantCall};
use std::{
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};
use tauri::{Manager, State, WebviewWindow};
use tempfile::NamedTempFile;
use tokio::sync::watch;

#[tauri::command]
pub(crate) async fn execution_save_attachment(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    session: u64,
    attachment_id: String,
    session_id: Option<String>,
    filename: String,
) -> Result<String, String> {
    require_local_window(&window)?;
    let active = active_session(&workbench, session)?;
    let name = download_name(&filename)?;
    let call = WorkbenchCall::Assistant {
        call: AssistantCall::Attachment {
            attachment_id,
            session_id,
            thumbnail: false,
        },
    };
    let request = call
        .request(&active.base)
        .map_err(|error| error.to_string())?;
    let response = send_execution(
        &execution,
        &active,
        workbench.stream_client.get(request.url),
    )
    .await?;
    save_download(&window, &workbench, session, response, &name, None).await
}

#[tauri::command]
pub(crate) async fn execution_save_open_file(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    session: u64,
    id: String,
    filename: Option<String>,
) -> Result<String, String> {
    require_local_window(&window)?;
    active_session(&workbench, session)?;
    let entry = workbench
        .streams
        .lock()
        .map_err(|_| "无法读取文件下载")?
        .get(&id)
        .filter(|entry| entry.session == session)
        .cloned()
        .ok_or_else(|| "文件下载已关闭".to_owned())?;
    let (filename, is_asset) = match (&entry.download, filename.as_deref()) {
        (Some(StreamDownload::Asset(name)), None) => (name.as_str(), true),
        (Some(StreamDownload::RunArtifact), Some(name)) => (name, false),
        _ => return Err("此执行流不支持保存文件".into()),
    };
    let name = download_name(filename)?;
    let closed = entry.closed.subscribe();
    let (response, _) = entry
        .body
        .lock()
        .await
        .take()
        .ok_or_else(|| "文件下载已关闭".to_owned())?;
    let result = if is_asset
        && response.status().is_success()
        && response_header(&response, "content-type").as_deref() != Some("application/octet-stream")
    {
        Err("执行平台返回的资产文件格式无效".into())
    } else {
        save_download(&window, &workbench, session, response, &name, Some(closed)).await
    };
    close_execution_stream(&workbench, &id, session)?;
    result
}

async fn save_download(
    window: &WebviewWindow,
    workbench: &Workbench,
    session: u64,
    mut response: reqwest::Response,
    name: &str,
    mut closed: Option<watch::Receiver<bool>>,
) -> Result<String, String> {
    if !response.status().is_success() {
        return Err(format!("文件下载失败（{}）", response.status().as_u16()));
    }
    let directory = window
        .path()
        .download_dir()
        .map_err(|_| "无法打开系统下载目录")?;
    let mut pending = NamedTempFile::new_in(&directory).map_err(|_| "无法写入系统下载目录")?;
    loop {
        let chunk = if let Some(closed) = closed.as_mut() {
            tokio::select! {
                biased;
                _ = closed.wait_for(|value| *value) => return Err("文件下载已关闭".into()),
                chunk = response.chunk() => chunk,
            }
        } else {
            response.chunk().await
        };
        let Some(chunk) = chunk.map_err(|_| "文件下载中断")? else {
            break;
        };
        active_session(workbench, session)?;
        pending.write_all(&chunk).map_err(|_| "写入附件失败")?;
    }
    pending.as_file().sync_all().map_err(|_| "写入附件失败")?;
    let current = workbench.session.lock().map_err(|_| "无法读取执行连接")?;
    if current
        .1
        .as_ref()
        .is_none_or(|connection| connection.id != session)
    {
        return Err("执行连接已过期".into());
    }
    if closed.is_some_and(|entry| *entry.borrow()) {
        return Err("文件下载已关闭".into());
    }
    commit_download(pending, &directory, name)
}

fn download_name(filename: &str) -> Result<String, String> {
    let name = filename.rsplit(['/', '\\']).next().unwrap_or_default();
    let safe = name
        .chars()
        .map(|ch| {
            if ch.is_control() || ":*?\"<>|".contains(ch) {
                '_'
            } else {
                ch
            }
        })
        .collect::<String>();
    let safe = safe.trim().trim_end_matches(['.', ' ']);
    if safe.is_empty() || safe.len() > 240 {
        return Err("附件文件名无效".into());
    }
    Ok(safe.into())
}

fn increment_name(name: &str, attempt: u16) -> PathBuf {
    let path = Path::new(name);
    let stem = path
        .file_stem()
        .and_then(|part| part.to_str())
        .unwrap_or(name);
    let number = format!("{stem} ({attempt})");
    match path.extension().and_then(|part| part.to_str()) {
        Some(extension) => PathBuf::from(format!("{number}.{extension}")),
        None => PathBuf::from(number),
    }
}

fn commit_download(
    mut pending: NamedTempFile,
    directory: &Path,
    name: &str,
) -> Result<String, String> {
    let mut target = PathBuf::from(name);
    for attempt in 1..=999 {
        match pending.persist_noclobber(directory.join(&target)) {
            Ok(_) => {
                return target
                    .into_os_string()
                    .into_string()
                    .map_err(|_| "附件文件名无效".into());
            }
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                pending = error.file;
                target = increment_name(name, attempt);
            }
            Err(_) => return Err("保存附件失败".into()),
        }
    }
    Err("下载目录中存在过多同名附件".into())
}
