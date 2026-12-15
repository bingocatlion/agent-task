// SPDX-License-Identifier: GPL-3.0-only
use crate::desktop_credentials;
use crate::local_execution::{LocalExecutionState, running_address};
use crate::team::{TeamSettings, require_local_window, team_url};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use mantis_sdk::execution::{ExecutionPassword, WorkbenchCall};
use reqwest::{Client, Method, RequestBuilder, Response};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tauri::{State, Url, WebviewWindow, ipc::Channel};
use tokio::sync::{Mutex as AsyncMutex, watch};

pub(crate) mod asset_upload;
pub(crate) mod attachment_download;

#[derive(Clone)]
struct Session {
    base: Url,
    credential: Credential,
    id: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Credential {
    Bearer(String),
    LocalCookie(String),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredCredentials {
    Current((String, Credential)),
    Previous((String, String)),
}

pub(crate) struct Workbench {
    settings: TeamSettings,
    dir: PathBuf,
    client: Client,
    stream_client: Client,
    session: Mutex<(u64, Option<Session>)>,
    operations: Mutex<HashMap<String, Arc<ExecutionOperation>>>,
    streams: Mutex<HashMap<String, Arc<ExecutionStream>>>,
    uploads: Mutex<HashMap<String, Arc<asset_upload::Upload>>>,
}

impl Workbench {
    pub(crate) fn new(dir: &Path) -> Result<Self, reqwest::Error> {
        Ok(Self {
            dir: dir.to_owned(),
            settings: TeamSettings::named(dir, "execution-workbench.json"),
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(8))
                .timeout(Duration::from_secs(30))
                .build()?,
            stream_client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(8))
                .read_timeout(Duration::from_secs(35))
                .build()?,
            session: Mutex::new((0, None)),
            operations: Mutex::new(HashMap::new()),
            streams: Mutex::new(HashMap::new()),
            uploads: Mutex::new(HashMap::new()),
        })
    }

    pub(crate) fn http_client(&self) -> &Client {
        &self.client
    }
}

fn execution_base(value: &str) -> Result<Url, String> {
    let mut url = team_url(value)?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err("执行平台地址不能包含查询参数或锚点".into());
    }
    let path = format!("{}/", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

fn api_url(base: &Url, path: &str) -> Result<Url, String> {
    let invalid = || "执行平台 API 路径无效".to_owned();
    if !path.starts_with("/api/") || path.contains(['\\', '#', '\r', '\n']) {
        return Err(invalid());
    }
    let suffix = path.split('?').next().unwrap_or_default();
    let url = base.join(&path[1..]).map_err(|_| invalid())?;
    if url.origin() != base.origin() || url.path() != format!("{}{}", base.path(), &suffix[1..]) {
        return Err(invalid());
    }
    Ok(url)
}

#[derive(Serialize)]
pub(crate) struct Connection {
    address: Option<String>,
    session: Option<u64>,
}

#[tauri::command]
pub(crate) fn execution_connection(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
) -> Result<Connection, String> {
    require_local_window(&window)?;
    let mut saved = workbench.session.lock().map_err(|_| "无法读取执行连接")?;
    let address = workbench.settings.load()?;
    if saved.0 == 0
        && let Some(address) = &address
    {
        if let Some(secret) =
            desktop_credentials::read_secret(&workbench.dir, "execution-workbench")?
        {
            let persisted: StoredCredentials =
                serde_json::from_str(&secret).map_err(|_| "执行凭证格式无效")?;
            let (saved_address, credential) = match persisted {
                StoredCredentials::Current(parts) => parts,
                StoredCredentials::Previous((address, token)) => {
                    (address, Credential::Bearer(token))
                }
            };
            if &saved_address == address {
                saved.0 = 1;
                saved.1 = Some(Session {
                    base: execution_base(address)?,
                    credential,
                    id: 1,
                });
            }
        }
    }
    Ok(match saved.1.as_ref() {
        Some(active) => Connection {
            address: Some(active.base.to_string()),
            session: Some(active.id),
        },
        None => Connection {
            address,
            session: None,
        },
    })
}

#[tauri::command]
pub(crate) async fn connect_execution(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    address: String,
    token: String,
) -> Result<Connection, String> {
    require_local_window(&window)?;
    let base = execution_base(&address)?;
    let token = token.trim().to_owned();
    if token.is_empty() && !matches!(base.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")) {
        return Err("连接远程执行平台需要个人访问 Token".into());
    }
    if token.len() > 512 || !token.bytes().all(|byte| (b'!'..=b'~').contains(&byte)) {
        return Err("执行平台 Token 格式无效".into());
    }
    let revision = workbench.session.lock().map_err(|_| "无法读取执行连接")?.0;
    let probe = WorkbenchCall::GetSession { return_url: None }
        .request(&base)
        .map_err(|error| error.to_string())?;
    let mut request = workbench.client.get(probe.url);
    if !token.is_empty() {
        request = request.bearer_auth(&token);
    }
    let response = request.send().await.map_err(|_| "无法连接执行平台")?;
    if !response.status().is_success() {
        return Err("执行平台拒绝了连接，请核对个人访问 Token".into());
    }
    let value: serde_json::Value = response
        .json()
        .await
        .map_err(|_| "执行平台返回了无效的身份")?;
    let signed_in = value["user"]["isGuest"].as_bool() == Some(false);
    if (!token.is_empty() && !signed_in)
        || (token.is_empty() && value["authRequired"].as_bool() != Some(false))
    {
        return Err("执行平台要求有效的个人访问 Token".into());
    }

    save_session(&workbench, revision, base, Credential::Bearer(token))
}

pub(crate) fn local_cookie(
    workbench: &Workbench,
    session_id: u64,
    address: &str,
) -> Result<String, String> {
    let base = execution_base(address)?;
    let saved = workbench.session.lock().map_err(|_| "无法读取执行连接")?;
    match saved.1.as_ref() {
        Some(Session {
            id,
            base: connected,
            credential: Credential::LocalCookie(cookie),
        }) if *id == session_id && *connected == base => Ok(cookie.clone()),
        _ => Err("请用本机账号登录执行服务后配置派发".into()),
    }
}

fn save_session(
    workbench: &Workbench,
    revision: u64,
    base: Url,
    credential: Credential,
) -> Result<Connection, String> {
    let mut saved = workbench.session.lock().map_err(|_| "无法更新执行连接")?;
    if saved.0 != revision {
        return Err("执行连接已更改，请重试".into());
    }
    workbench.settings.save(&base)?;
    let address = base.to_string();
    let secret = serde_json::to_string(&(&address, &credential)).map_err(|_| "无法保存执行凭证")?;
    desktop_credentials::write_secret(&workbench.dir, "execution-workbench", Some(&secret))?;
    close_execution_transfers(workbench);
    saved.0 += 1;
    let id = saved.0;
    saved.1 = Some(Session {
        base,
        credential,
        id,
    });
    Ok(Connection {
        address: Some(address),
        session: Some(id),
    })
}

#[tauri::command]
pub(crate) async fn connect_local_execution(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    login: String,
    password: String,
    register: bool,
) -> Result<Connection, String> {
    require_local_window(&window)?;
    let address = running_address(&execution)?;
    let base = execution_base(&address)?;
    let revision = workbench.session.lock().map_err(|_| "无法读取执行连接")?.0;
    let input = ExecutionPassword {
        login: login.trim().to_owned(),
        password,
    };
    let call = if register {
        WorkbenchCall::RegisterAccount { input }
    } else {
        WorkbenchCall::PasswordSignIn { input }
    };
    let request = call.request(&base).map_err(|error| error.to_string())?;
    let response = workbench
        .client
        .post(request.url)
        .header("Origin", &address)
        .header("Content-Type", "application/json")
        .body(request.body.unwrap_or_default())
        .send()
        .await
        .map_err(|_| "无法连接本地执行服务")?;
    if !response.status().is_success() {
        let status = response.status();
        return Err(response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| body["error"].as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("本地执行登录失败 · {status}")));
    }
    let cookie = response
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|header| header.to_str().ok())
        .filter_map(|header| header.split(';').next())
        .find(|pair| {
            pair.strip_prefix("agentflow_user=")
                .is_some_and(|value| !value.is_empty())
        })
        .ok_or("本地执行服务未返回会话")?;
    save_session(
        &workbench,
        revision,
        base,
        Credential::LocalCookie(cookie.to_owned()),
    )
}

#[tauri::command]
pub(crate) fn disconnect_execution(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
) -> Result<(), String> {
    require_local_window(&window)?;
    let mut saved = workbench.session.lock().map_err(|_| "无法退出执行平台")?;
    desktop_credentials::write_secret(&workbench.dir, "execution-workbench", None)?;
    close_execution_transfers(&workbench);
    saved.0 += 1;
    saved.1 = None;
    Ok(())
}

#[derive(Deserialize)]
pub(crate) struct Request {
    session: u64,
    path: String,
    method: String,
    body: Option<String>,
    accept: Option<String>,
    prefer: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum Frame {
    Head {
        status: u16,
        content_type: Option<String>,
        request_id: Option<String>,
    },
    Chunk {
        value: String,
    },
    End,
}

fn send_execution_frame(
    workbench: &Workbench,
    session_id: u64,
    frames: &Channel<Frame>,
    frame: Frame,
) -> Result<(), String> {
    let saved = workbench.session.lock().map_err(|_| "无法读取执行连接")?;
    if saved
        .1
        .as_ref()
        .is_none_or(|active| active.id != session_id)
    {
        return Err("执行连接已过期".into());
    }
    frames
        .send(frame)
        .map_err(|_| "执行平台接收通道已关闭".into())
}

#[tauri::command]
pub(crate) async fn execution_request(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    request: Request,
    frames: Channel<Frame>,
) -> Result<(), String> {
    require_local_window(&window)?;
    let session = active_session(&workbench, request.session)?;
    let method = match request.method.as_str() {
        "GET" => Method::GET,
        "POST" => Method::POST,
        "PUT" => Method::PUT,
        "PATCH" => Method::PATCH,
        "DELETE" => Method::DELETE,
        _ => return Err("执行平台 API 方法无效".into()),
    };
    let mut upstream = workbench
        .client
        .request(method, api_url(&session.base, &request.path)?);
    for (name, value) in [("Accept", request.accept), ("Prefer", request.prefer)] {
        if let Some(value) = value {
            upstream = upstream.header(name, value);
        }
    }
    if let Some(body) = request.body {
        upstream = upstream
            .header("Content-Type", "application/json")
            .body(body);
    }
    relay_execution(&workbench, &execution, session, upstream, frames).await
}

#[tauri::command]
pub(crate) async fn execution_operation(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    session: u64,
    id: String,
    ready: Channel<()>,
    call: WorkbenchCall,
) -> Result<OperationReply, String> {
    require_local_window(&window)?;
    run_execution_operation(&workbench, &execution, session, id, call, || {
        ready.send(()).map_err(|_| "执行请求窗口已关闭".into())
    })
    .await
}

async fn run_execution_operation(
    workbench: &Workbench,
    execution: &LocalExecutionState,
    session: u64,
    id: String,
    call: WorkbenchCall,
    ready: impl FnOnce() -> Result<(), String>,
) -> Result<OperationReply, String> {
    if id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("执行请求编号无效".into());
    }
    let session = active_session(workbench, session)?;
    let compiled = call
        .request(&session.base)
        .map_err(|error| error.to_string())?;
    if compiled.streaming {
        return Err("此操作需要流式读取".into());
    }
    let method =
        Method::from_bytes(compiled.method.as_bytes()).map_err(|_| "执行平台 API 方法无效")?;
    let mut upstream = workbench
        .client
        .request(method, compiled.url.clone())
        .header("Accept", compiled.accept);
    if compiled.no_store {
        upstream = upstream.header("Cache-Control", "no-store");
    }
    if compiled.prefer_async {
        upstream = upstream.header("Prefer", "respond-async");
    }
    for (name, value) in compiled.operation_headers() {
        upstream = upstream.header(name, value);
    }
    if let Some(body) = compiled.body {
        upstream = upstream
            .header("Content-Type", "application/json")
            .body(body);
    }
    let entry = Arc::new(ExecutionOperation {
        session: session.id,
        closed: watch::channel(false).0,
    });
    {
        use std::collections::hash_map::Entry;
        let mut operations = workbench
            .operations
            .lock()
            .map_err(|_| "无法打开执行请求")?;
        match operations.entry(id.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(entry.clone());
            }
            Entry::Occupied(_) => return Err("执行请求编号已存在".into()),
        }
    }
    let mut cancelled = entry.closed.subscribe();
    let result = tokio::select! {
        biased;
        _ = cancelled.wait_for(|closed| *closed) => Err("执行请求已取消".into()),
        result = async {
            active_session(workbench, session.id)?;
            ready()?;
            let response = send_execution(execution, &session, upstream).await?;
            let reply = operation_reply(response).await?;
            active_session(workbench, session.id)?;
            Ok(reply)
        } => result,
    };
    let mut operations = workbench
        .operations
        .lock()
        .map_err(|_| "无法关闭执行请求")?;
    if operations
        .get(&id)
        .is_some_and(|current| Arc::ptr_eq(current, &entry))
    {
        operations.remove(&id);
    }
    result
}

struct ExecutionOperation {
    session: u64,
    closed: watch::Sender<bool>,
}

#[tauri::command]
pub(crate) fn execution_operation_close(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    session: u64,
    id: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    cancel_execution_operation(&workbench, session, &id)
}

fn cancel_execution_operation(workbench: &Workbench, session: u64, id: &str) -> Result<(), String> {
    let operations = workbench
        .operations
        .lock()
        .map_err(|_| "无法关闭执行请求")?;
    if let Some(operation) = operations.get(id).filter(|entry| entry.session == session) {
        operation.closed.send_replace(true);
    }
    Ok(())
}

async fn operation_reply(response: Response) -> Result<OperationReply, String> {
    let status = response.status().as_u16();
    let content_type = response_header(&response, "content-type");
    let request_id = response_header(&response, "x-request-id");
    let body = response.text().await.map_err(|_| "执行平台响应中断")?;
    Ok(OperationReply {
        status,
        content_type,
        request_id,
        body,
    })
}

#[derive(Serialize)]
pub(crate) struct OperationReply {
    status: u16,
    content_type: Option<String>,
    request_id: Option<String>,
    body: String,
}

struct ExecutionStream {
    session: u64,
    download: Option<StreamDownload>,
    closed: watch::Sender<bool>,
    body: AsyncMutex<Option<(Response, Bytes)>>,
}

enum StreamDownload {
    Asset(String),
    RunArtifact,
}

#[derive(Serialize)]
pub(crate) struct StreamReply {
    status: u16,
    headers: Vec<(&'static str, String)>,
}

fn close_execution_transfers(workbench: &Workbench) {
    asset_upload::close_uploads(workbench);
    if let Ok(mut operations) = workbench.operations.lock() {
        for (_, entry) in operations.drain() {
            entry.closed.send_replace(true);
        }
    }
    if let Ok(mut streams) = workbench.streams.lock() {
        for (_, entry) in streams.drain() {
            entry.closed.send_replace(true);
        }
    }
}

fn close_execution_stream(workbench: &Workbench, id: &str, session: u64) -> Result<(), String> {
    let mut streams = workbench.streams.lock().map_err(|_| "无法关闭执行流")?;
    if streams
        .get(id)
        .is_some_and(|entry| entry.session == session)
        && let Some(entry) = streams.remove(id)
    {
        entry.closed.send_replace(true);
    }
    Ok(())
}

#[tauri::command]
pub(crate) async fn execution_stream_open(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    execution: State<'_, LocalExecutionState>,
    session: u64,
    id: String,
    ready: Channel<()>,
    call: WorkbenchCall,
) -> Result<StreamReply, String> {
    require_local_window(&window)?;
    if id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("执行流编号无效".into());
    }
    let active = active_session(&workbench, session)?;
    let request = call
        .request(&active.base)
        .map_err(|error| error.to_string())?;
    if !request.streaming || request.method != "GET" || request.body.is_some() {
        return Err("此操作不支持流式读取".into());
    }
    let download = match &call {
        WorkbenchCall::DownloadAssetFile { file } => {
            Some(StreamDownload::Asset(file.filename().to_owned()))
        }
        WorkbenchCall::GetRunArtifact { range: None, .. } => Some(StreamDownload::RunArtifact),
        _ => None,
    };
    let entry = Arc::new(ExecutionStream {
        session,
        download,
        closed: watch::channel(false).0,
        body: AsyncMutex::new(None),
    });
    {
        let mut streams = workbench.streams.lock().map_err(|_| "无法打开执行流")?;
        if streams.contains_key(&id) {
            return Err("执行流编号已存在".into());
        }
        streams.insert(id.clone(), entry.clone());
    }
    let mut closed = entry.closed.subscribe();
    let result = async {
        active_session(&workbench, session)?;
        ready.send(()).map_err(|_| "执行流窗口已关闭")?;
        let mut upstream = workbench
            .stream_client
            .get(request.url)
            .header("Accept", request.accept);
        if let Some(range) = request.range {
            upstream = upstream.header("Range", range);
        }
        let response = tokio::select! {
            biased;
            _ = closed.wait_for(|value| *value) => return Err("执行流已关闭".into()),
            response = send_execution(&execution, &active, upstream) => response?,
        };
        let status = response.status().as_u16();
        let headers = [
            "content-type",
            "content-length",
            "content-disposition",
            "content-range",
            "accept-ranges",
            "etag",
            "x-request-id",
        ]
        .into_iter()
        .filter_map(|name| response_header(&response, name).map(|value| (name, value)))
        .collect();
        active_session(&workbench, session)?;
        *entry.body.lock().await = Some((response, Bytes::new()));
        Ok(StreamReply { status, headers })
    }
    .await;
    if result.is_err() {
        close_execution_stream(&workbench, &id, session)?;
    }
    result
}

#[tauri::command]
pub(crate) async fn execution_stream_read(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    session: u64,
    id: String,
) -> Result<Option<String>, String> {
    require_local_window(&window)?;
    active_session(&workbench, session)?;
    let entry = workbench
        .streams
        .lock()
        .map_err(|_| "无法读取执行流")?
        .get(&id)
        .filter(|entry| entry.session == session)
        .cloned();
    let entry = entry.ok_or_else(|| "执行流已关闭".to_owned())?;
    let mut closed = entry.closed.subscribe();
    let mut body = entry.body.lock().await;
    let Some((response, pending)) = body.as_mut() else {
        return Err("执行流尚未就绪".into());
    };
    if pending.is_empty() {
        let chunk = tokio::select! {
            biased;
            _ = closed.wait_for(|value| *value) => return Err("执行流已关闭".into()),
            chunk = response.chunk() => chunk,
        };
        match chunk {
            Ok(Some(chunk)) => *pending = chunk,
            result => {
                close_execution_stream(&workbench, &id, session)?;
                return result.map(|_| None).map_err(|_| "执行流响应中断".into());
            }
        }
    }
    active_session(&workbench, session)?;
    if *closed.borrow() {
        return Err("执行流已关闭".into());
    }
    let part = pending.split_to(pending.len().min(128 * 1024));
    Ok(Some(STANDARD.encode(part)))
}

#[tauri::command]
pub(crate) fn execution_stream_close(
    window: WebviewWindow,
    workbench: State<'_, Workbench>,
    session: u64,
    id: String,
) -> Result<(), String> {
    require_local_window(&window)?;
    close_execution_stream(&workbench, &id, session)
}

fn active_session(workbench: &Workbench, id: u64) -> Result<Session, String> {
    workbench
        .session
        .lock()
        .map_err(|_| "无法读取执行连接")?
        .1
        .clone()
        .filter(|session| session.id == id)
        .ok_or_else(|| "执行连接已过期".into())
}

async fn relay_execution(
    workbench: &Workbench,
    execution: &LocalExecutionState,
    session: Session,
    upstream: RequestBuilder,
    frames: Channel<Frame>,
) -> Result<(), String> {
    let mut response = send_execution(execution, &session, upstream).await?;
    send_execution_frame(
        &workbench,
        session.id,
        &frames,
        Frame::Head {
            status: response.status().as_u16(),
            content_type: response_header(&response, "content-type"),
            request_id: response_header(&response, "x-request-id"),
        },
    )?;
    while let Some(chunk) = response.chunk().await.map_err(|_| "执行平台响应中断")? {
        // Limit each IPC frame independently of the upstream HTTP chunk size.
        for slice in chunk.chunks(128 * 1024) {
            send_execution_frame(
                &workbench,
                session.id,
                &frames,
                Frame::Chunk {
                    value: STANDARD.encode(slice),
                },
            )?;
        }
    }
    send_execution_frame(&workbench, session.id, &frames, Frame::End)?;
    Ok(())
}

async fn send_execution(
    execution: &LocalExecutionState,
    session: &Session,
    mut upstream: RequestBuilder,
) -> Result<Response, String> {
    match &session.credential {
        Credential::Bearer(token) if !token.is_empty() => upstream = upstream.bearer_auth(token),
        Credential::LocalCookie(cookie) => {
            let origin = running_address(execution)?;
            if execution_base(&origin)? != session.base {
                return Err("本地执行会话已失效，请重新登录".into());
            }
            upstream = upstream.header("Cookie", cookie).header("Origin", origin);
        }
        Credential::Bearer(_) => {}
    }
    upstream.send().await.map_err(|_| "执行平台请求失败".into())
}

fn response_header(response: &Response, name: &str) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    #[test]
    fn credentials_cannot_be_redirected_by_a_request_path() {
        let base = execution_base("https://example.test/platform").unwrap();
        assert_eq!(
            api_url(&base, "/api/runs?projectId=A").unwrap().as_str(),
            "https://example.test/platform/api/runs?projectId=A"
        );
        for path in [
            "//example.net/api/runs",
            "/api/../private",
            "/api/%2e%2e/private",
            "/api/\\private",
            "/api/runs#x",
        ] {
            assert!(api_url(&base, path).is_err(), "{path}");
        }
        assert!(execution_base("https://a:b@example.test").is_err());
        assert!(execution_base("http://example.test").is_err());
    }

    #[tokio::test]
    async fn native_project_schedule_calls_use_the_authenticated_execution_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = Url::parse(&format!(
            "http://{}/team/mantis/",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let upstream = std::thread::spawn(move || {
            for (path, method) in [
                ("/team/mantis/api/projects/alpha/schedule-jobs", "GET"),
                (
                    "/team/mantis/api/projects/alpha/schedule-jobs/monday",
                    "PUT",
                ),
                (
                    "/team/mantis/api/projects/alpha/schedule-jobs/monday/occurrences",
                    "GET",
                ),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(line.trim_end(), format!("{method} {path} HTTP/1.1"));
                let mut length = 0;
                let mut authenticated = false;
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    let header = line.trim_end().to_ascii_lowercase();
                    if let Some(value) = header.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    authenticated |= header == "authorization: bearer fixture-session";
                }
                assert!(authenticated);
                let mut request = vec![0; length];
                reader.read_exact(&mut request).unwrap();
                let body = if method == "PUT" {
                    assert_eq!(
                        serde_json::from_slice::<serde_json::Value>(&request).unwrap(),
                        serde_json::json!({"name":"Weekly check","workflowId":"loop","runnerId":"runner",
                            "cron":"0 8 * * 1","enabled":false,"version":0})
                    );
                    r#"{"id":"monday","projectId":"alpha","name":"Weekly check","workflowId":"loop","runnerId":"runner","cron":"0 8 * * 1","enabled":false,"version":1}"#
                } else {
                    assert!(request.is_empty());
                    "[]"
                };
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let workbench = Workbench::new(Path::new(".")).unwrap();
        *workbench.session.lock().unwrap() = (
            1,
            Some(Session {
                base,
                credential: Credential::Bearer("fixture-session".into()),
                id: 1,
            }),
        );
        let local = Mutex::new(Err("the fixture uses a remote bearer session".into()));
        for (index, call) in [
            serde_json::json!({"action":"listNativeProjectSchedules","projectId":"alpha"}),
            serde_json::json!({"action":"saveNativeProjectSchedule","projectId":"alpha","scheduleId":"monday",
                "input":{"name":"Weekly check","workflowId":"loop","runnerId":"runner","cron":"0 8 * * 1","enabled":false,"version":0}}),
            serde_json::json!({"action":"listNativeProjectScheduleOccurrences","projectId":"alpha","scheduleId":"monday"}),
        ].into_iter().enumerate() {
            let operation = serde_json::from_value(serde_json::json!({"operation":"operations","call":call})).unwrap();
            let reply = tokio::time::timeout(Duration::from_secs(5), run_execution_operation(
                &workbench, &local, 1, format!("{index:032x}"), operation, || Ok(()),
            )).await.unwrap().unwrap();
            assert_eq!(reply.status, 200);
            if index == 1 {
                let schedule: mantis_sdk::execution::operations::NativeProjectSchedule =
                    serde_json::from_str(&reply.body).unwrap();
                assert_eq!(schedule.version, 1);
                assert_eq!(schedule.id, "monday");
            } else {
                assert_eq!(reply.body, "[]");
            }
        }
        upstream.join().unwrap();
    }

    #[tokio::test]
    async fn cancelling_a_json_operation_disconnects_the_unread_response() {
        const ID: &str = "1234567890abcdef1234567890abcdef";
        for switch_session in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base = Url::parse(&format!(
                "http://{}/team/mantis/",
                listener.local_addr().unwrap()
            ))
            .unwrap();
            let (headers_sent, received) = tokio::sync::oneshot::channel();
            let (socket_closed, disconnected) = tokio::sync::oneshot::channel();
            let upstream = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(
                    line.trim_end(),
                    "GET /team/mantis/api/runs/run-proof HTTP/1.1"
                );
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 120\r\n\r\n{").unwrap();
                headers_sent.send(()).unwrap();
                let mut next = [0];
                socket_closed.send(stream.read(&mut next)).unwrap();
            });
            let workbench = Workbench::new(Path::new(".")).unwrap();
            *workbench.session.lock().unwrap() = (
                1,
                Some(Session {
                    base,
                    credential: Credential::Bearer("fixture-session".into()),
                    id: 1,
                }),
            );
            let local = Mutex::new(Err("the fixture uses a remote bearer session".into()));
            let call = run_execution_operation(
                &workbench,
                &local,
                1,
                ID.into(),
                WorkbenchCall::GetRun {
                    run_id: "run-proof".into(),
                },
                || Ok(()),
            );
            let cancel = async {
                received.await.unwrap();
                cancel_execution_operation(&workbench, 2, ID).unwrap();
                assert!(!*workbench.operations.lock().unwrap()[ID].closed.borrow());
                if switch_session {
                    let mut current = workbench.session.lock().unwrap();
                    close_execution_transfers(&workbench);
                    *current = (2, None);
                } else {
                    cancel_execution_operation(&workbench, 1, ID).unwrap();
                }
            };
            let (reply, _) =
                tokio::time::timeout(Duration::from_secs(4), async { tokio::join!(call, cancel) })
                    .await
                    .unwrap();
            assert_eq!(reply.err().as_deref(), Some("执行请求已取消"));
            assert!(workbench.operations.lock().unwrap().is_empty());
            let read = tokio::time::timeout(Duration::from_secs(4), disconnected)
                .await
                .expect("the native HTTP response stayed open after cancellation")
                .unwrap();
            assert!(
                matches!(read, Ok(0))
                    || read
                        .as_ref()
                        .is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset),
                "expected the upstream socket to close, got {read:?}"
            );
            upstream.join().unwrap();
        }
    }
}
