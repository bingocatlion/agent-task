// SPDX-License-Identifier: GPL-3.0-only
use super::{OperationReply, Workbench, active_session, operation_reply, send_execution};
use crate::{local_execution::LocalExecutionState, team::require_local_window};
use bytes::Bytes;
use mantis_sdk::execution::ExecutionFileUpload;
use reqwest::{Body, Method, multipart};
use std::{collections::VecDeque, convert::Infallible, sync::Arc, time::Duration};
use tauri::{
    State, WebviewWindow,
    ipc::{Channel, InvokeBody, Request},
};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

const CHUNK_BYTES: usize = 128 * 1024;
type Piece = (Bytes, oneshot::Sender<()>);

struct Part {
    index: usize,
    size: u64,
    offset: u64,
    sender: mpsc::Sender<Piece>,
}

pub(super) struct Upload {
    session: u64,
    closed: watch::Sender<bool>,
    parts: Mutex<VecDeque<Part>>,
}

pub(super) fn close_uploads(workbench: &Workbench) {
    if let Ok(mut uploads) = workbench.uploads.lock() {
        for (_, entry) in uploads.drain() {
            entry.closed.send_replace(true);
        }
    }
}

#[tauri::command]
pub(crate) async fn execution_asset_upload(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    session: u64,
    id: String,
    call: ExecutionFileUpload,
    ready: Channel<()>,
) -> Result<OperationReply, String> {
    require_local_window(&window)?;
    if id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("上传编号无效".into());
    }
    let active = active_session(&workbench, session)?;
    let upload = call
        .request(&active.base)
        .map_err(|error| error.to_string())?;
    let method = Method::from_bytes(upload.method.as_bytes()).map_err(|_| "上传方法无效")?;
    let mut form = multipart::Form::new();
    if let Some(project) = upload.project {
        form = form.text("projectId", project.to_owned());
    }
    let mut parts = VecDeque::new();
    for (index, file) in upload.files.into_iter().enumerate() {
        let (sender, receiver) = mpsc::channel::<Piece>(1);
        if file.size != 0 {
            parts.push_back(Part {
                index,
                size: file.size,
                offset: 0,
                sender,
            });
        }
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async {
            let (bytes, handoff) = receiver.recv().await?;
            let _ = handoff.send(());
            Some((Ok::<_, Infallible>(bytes), receiver))
        });
        let part = multipart::Part::stream_with_length(Body::wrap_stream(stream), file.size)
            .file_name(file.name.to_owned());
        form = form.part(file.field, part);
        if let Some(path) = file.path {
            form = form.text("paths", path.to_owned());
        }
    }

    let entry = Arc::new(Upload {
        session,
        closed: watch::channel(false).0,
        parts: Mutex::new(parts),
    });
    {
        let mut uploads = workbench.uploads.lock().map_err(|_| "无法打开上传")?;
        if uploads.contains_key(&id) {
            return Err("上传编号已存在".into());
        }
        uploads.insert(id.clone(), entry.clone());
    }
    let mut closed = entry.closed.subscribe();
    let result = async {
        active_session(&workbench, session)?;
        ready.send(()).map_err(|_| "上传窗口已关闭")?;
        let request = workbench
            .client
            .request(method, upload.url)
            .timeout(Duration::from_secs(150))
            .header("Accept", "application/json")
            .multipart(form);
        tokio::select! {
            biased;
            _ = closed.wait_for(|value| *value) => Err("上传已取消".into()),
            result = async {
                let response = send_execution(&execution, &active, request).await?;
                let reply = operation_reply(response).await?;
                active_session(&workbench, session)?;
                Ok(reply)
            } => result,
        }
    }
    .await;
    entry.closed.send_replace(true);
    let mut uploads = workbench.uploads.lock().map_err(|_| "无法关闭上传")?;
    if uploads
        .get(&id)
        .is_some_and(|current| Arc::ptr_eq(current, &entry))
    {
        uploads.remove(&id);
    }
    result
}

#[tauri::command]
pub(crate) async fn execution_asset_upload_chunk(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    request: Request<'_>,
) -> Result<bool, String> {
    require_local_window(&window)?;
    let header = |name| {
        request
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| "上传分块缺少有效坐标".to_owned())
    };
    let parse_error = |_| "上传分块坐标无效".to_owned();
    let session = header("x-mantis-session")?
        .parse::<u64>()
        .map_err(parse_error)?;
    let index = header("x-mantis-file")?
        .parse::<usize>()
        .map_err(parse_error)?;
    let offset = header("x-mantis-offset")?
        .parse::<u64>()
        .map_err(parse_error)?;
    active_session(&workbench, session)?;
    let entry = workbench
        .uploads
        .lock()
        .map_err(|_| "无法读取上传状态")?
        .get(header("x-mantis-upload")?)
        .filter(|entry| entry.session == session)
        .cloned();
    let Some(entry) = entry else { return Ok(false) };
    let InvokeBody::Raw(chunk) = request.body() else {
        return Err("需要二进制上传分块".into());
    };
    if chunk.is_empty() || chunk.len() > CHUNK_BYTES {
        return Err("上传分块大小无效".into());
    }
    let chunk_size = chunk.len() as u64;
    let mut closed = entry.closed.subscribe();
    let mut parts = entry.parts.lock().await;
    let part = parts
        .front_mut()
        .filter(|part| {
            part.index == index && part.offset == offset && part.size - part.offset >= chunk_size
        })
        .ok_or_else(|| "上传分块顺序或大小无效".to_owned())?;
    let (handoff, consumed) = oneshot::channel();
    let delivered = tokio::select! {
        biased;
        _ = closed.wait_for(|value| *value) => false,
        result = async {
            part.sender.send((Bytes::copy_from_slice(chunk), handoff)).await.is_ok() && consumed.await.is_ok()
        } => result,
    };
    if delivered {
        part.offset += chunk_size;
        if part.offset == part.size {
            parts.pop_front();
        }
    }
    Ok(delivered)
}

#[tauri::command]
pub(crate) fn execution_asset_upload_close(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    session: u64,
    id: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    let uploads = workbench.uploads.lock().map_err(|_| "无法关闭上传")?;
    if let Some(entry) = uploads.get(&id).filter(|entry| entry.session == session) {
        entry.closed.send_replace(true);
    }
    Ok(())
}
