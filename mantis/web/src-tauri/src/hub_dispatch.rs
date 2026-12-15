// SPDX-License-Identifier: GPL-3.0-only
use crate::{
    Reply, desktop_credentials,
    desktop_monitor::valid_project,
    execution::{Workbench, local_cookie},
    local_execution::{LocalExecutionState, running_address},
    local_hub::{Hub, LocalHub},
    team::require_local_window,
};
use mantis_sdk::hub_workbench::HubWorkbenchCall;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Mutex};
use tauri::{State, WebviewWindow};

#[derive(Clone, Deserialize, Serialize)]
struct Credential {
    id: String,
    token: String,
}

#[derive(Default)]
pub(crate) struct Credentials(Mutex<HashMap<String, Option<Credential>>>);

fn scope(project: &str) -> String {
    format!("runner-dispatch:{project}")
}

fn credential(hub: &Hub, project: &str) -> Result<Option<Credential>, String> {
    if !valid_project(project) {
        return Err("Hub 项目 ID 无效".into());
    }
    let mut current = hub
        .dispatch_credentials
        .0
        .lock()
        .map_err(|_| "无法读取派发凭证")?;
    if let Some(saved) = current.get(project) {
        return Ok(saved.clone());
    }
    let saved = desktop_credentials::read_secret(&hub.data_dir, &scope(project))?
        .map(|raw| serde_json::from_str(&raw).map_err(|_| "派发凭证格式无效"))
        .transpose()?;
    current.insert(project.to_owned(), saved.clone());
    Ok(saved)
}

#[tauri::command]
pub(crate) fn desktop_dispatch_credential(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    project: String,
) -> Result<Option<String>, String> {
    require_local_window(&window)?;
    let hub = hub.running()?;
    Ok(credential(&hub, &project)?.map(|value| value.id))
}

#[derive(Deserialize)]
struct Identity {
    agent_id: String,
    project: Option<String>,
    owner: bool,
    reviewer: Option<bool>,
    scope: Option<String>,
}

#[tauri::command]
pub(crate) async fn save_desktop_dispatch_credential(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    project: String,
    token: String,
) -> Result<Option<String>, String> {
    require_local_window(&window)?;
    let hub = hub.running()?;
    if !valid_project(&project) {
        return Err("Hub 项目 ID 无效".into());
    }
    let token = token.trim().to_owned();
    let saved = if token.is_empty() {
        None
    } else {
        if !(32..=512).contains(&token.len())
            || !token.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
        {
            return Err("Hub 派发 Token 格式无效".into());
        }
        let response = hub
            .client
            .get(format!("http://{}/api/hub/v1/whoami", hub.address))
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|_| "无法验证派发凭证")?;
        if !response.status().is_success() {
            return Err("Hub 拒绝了派发凭证".into());
        }
        let identity = response
            .json::<Identity>()
            .await
            .map_err(|_| "Hub 返回了无效的派发身份")?;
        if identity.owner
            || identity.reviewer == Some(true)
            || identity.project.as_deref() != Some(&project)
            || !matches!(identity.scope.as_deref(), Some("write" | "admin"))
            || identity.agent_id.is_empty()
        {
            return Err("请选择当前项目内可写的 Agent Token".into());
        }
        Some(Credential {
            id: identity.agent_id,
            token,
        })
    };
    persist_credential(&hub, project, saved)
}

fn persist_credential(
    hub: &Hub,
    project: String,
    saved: Option<Credential>,
) -> Result<Option<String>, String> {
    let mut current = hub
        .dispatch_credentials
        .0
        .lock()
        .map_err(|_| "无法保存派发凭证")?;
    let serialized = saved
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|_| "无法保存派发凭证")?;
    desktop_credentials::write_secret(&hub.data_dir, &scope(&project), serialized.as_deref())?;
    let id = saved.as_ref().map(|value| value.id.clone());
    current.insert(project, saved);
    Ok(id)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LocalBinding {
    hub_project: String,
    platform_project: String,
    workflow_id: String,
    request_id: String,
    session_id: u64,
}

#[derive(Deserialize)]
struct HubProject {
    id: String,
}

#[derive(Deserialize)]
struct LocalRunner {
    #[serde(rename = "runnerId")]
    id: String,
}

async fn check_response(response: reqwest::Response) -> Result<reqwest::Response, String> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let error = response
        .json::<serde_json::Value>()
        .await
        .ok()
        .and_then(|body| {
            body["error"]
                .as_str()
                .or_else(|| body["message"].as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| format!("服务拒绝配置 · HTTP {status}"));
    Err(error)
}

#[tauri::command]
pub(crate) async fn bind_local_execution(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    execution: State<'_, LocalExecutionState>,
    workbench: State<'_, Workbench>,
    binding: LocalBinding,
) -> Result<(), String> {
    require_local_window(&window)?;
    let hub = hub.running()?;
    if !valid_project(&binding.hub_project)
        || !valid_project(&binding.platform_project)
        || !valid_project(&binding.workflow_id)
        || !valid_project(&binding.request_id)
        || binding.request_id.len() > 80
    {
        return Err("派发项目、工作流或请求 ID 无效".into());
    }
    let address = running_address(&execution)?;
    if hub
        .local_execution
        .map(|value| format!("http://{value}"))
        .as_deref()
        != Some(&address)
    {
        return Err("本地 Hub 未配置此执行目标，请重启 Mantis".into());
    }
    let cookie = local_cookie(&workbench, binding.session_id, &address)?;
    let base = format!("http://{}/api/hub/v1", hub.address);
    let projects: Vec<HubProject> = check_response(
        hub.client
            .get(format!("{base}/projects"))
            .bearer_auth(&hub.token)
            .send()
            .await
            .map_err(|_| "无法读取本地 Hub 项目")?,
    )
    .await?
    .json()
    .await
    .map_err(|_| "Hub 项目响应格式无效")?;
    if !projects
        .iter()
        .any(|project| project.id == binding.hub_project)
    {
        return Err("当前 Hub 项目已不存在".into());
    }
    let raw = std::fs::read(hub.data_dir.join("execution/runner/state.json"))
        .map_err(|_| "等待本机 Runner 注册后重试")?;
    let runner: LocalRunner =
        serde_json::from_slice(&raw).map_err(|_| "本机 Runner 的注册状态无效")?;
    if !valid_project(&runner.id) {
        return Err("本机 Runner ID 无效".into());
    }
    check_response(
        hub.client
            .post(format!(
                "{address}/api/projects/{}/desktop-runner",
                binding.platform_project
            ))
            .header("Cookie", cookie)
            .header("Origin", &address)
            .json(&serde_json::json!({"runnerId": runner.id, "workflowId": binding.workflow_id}))
            .send()
            .await
            .map_err(|_| "无法授权本机 Runner")?,
    )
    .await?;

    check_response(
        hub.client
            .post(format!("{base}/dispatches/bindings"))
            .bearer_auth(&hub.token)
            .json(&serde_json::json!({
                "project": binding.hub_project,
                "base_url": address,
                "platform_project": binding.platform_project,
                "workflow_id": binding.workflow_id,
                "runner_id": runner.id,
                "enabled": true,
                "request_id": format!("local-binding-{}", binding.request_id),
            }))
            .send()
            .await
            .map_err(|_| "无法保存 Hub 派发绑定，请重试原请求")?,
    )
    .await?;

    if credential(&hub, &binding.hub_project)?.is_none() {
        #[derive(Deserialize)]
        struct Issued {
            agent_id: String,
            token: String,
        }
        let issued: Issued = check_response(
            hub.client
                .post(format!("{base}/agents"))
                .bearer_auth(&hub.token)
                .json(&serde_json::json!({
                    "project": binding.hub_project,
                    "name": "Mantis 桌面派发",
                    "scope": "write",
                    "request_id": format!("local-agent-{}", binding.request_id),
                }))
                .send()
                .await
                .map_err(|_| "无法签发本机派发凭证，请重试原请求")?,
        )
        .await?
        .json()
        .await
        .map_err(|_| "Hub 派发凭证响应格式无效")?;
        persist_credential(
            &hub,
            binding.hub_project,
            Some(Credential {
                id: issued.agent_id,
                token: issued.token,
            }),
        )?;
    }
    Ok(())
}

fn dispatch_method(
    project: &str,
    path: &str,
    method: &str,
    body: Option<&str>,
) -> Result<Method, String> {
    if method == "GET"
        && body.is_none()
        && let Some(suffix) = path.strip_prefix(&format!("/api/hub/v1/projects/{project}/tasks/"))
        && let Some(task) = suffix.strip_suffix("/dispatch")
        && !task.is_empty()
        && task.len() <= 160
        && task
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Ok(Method::GET);
    }
    if method == "POST"
        && path == "/api/hub/v1/dispatches/submit"
        && let Some(body) = body
        && let Ok(payload) = serde_json::from_str::<serde_json::Value>(body)
        && payload["project"].as_str() == Some(project)
    {
        return Ok(Method::POST);
    }
    Err("此凭证仅用于当前项目的派发和恢复".into())
}

#[tauri::command]
pub(crate) async fn desktop_dispatch_request(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    project: String,
    agent: String,
    path: String,
    method: String,
    body: Option<String>,
) -> Result<Reply, String> {
    require_local_window(&window)?;
    let hub = hub.running()?;
    let credential = credential(&hub, &project)?
        .filter(|value| value.id == agent)
        .ok_or("派发凭证已更改")?;
    let method = dispatch_method(&project, &path, &method, body.as_deref())?;
    let mut request = hub
        .client
        .request(method, format!("http://{}{path}", hub.address))
        .bearer_auth(credential.token);
    if let Some(body) = body {
        request = request
            .header("Content-Type", "application/json")
            .body(body);
    }
    let reply = request.send().await.map_err(|_| "Hub 派发请求中断")?;
    let status = reply.status().as_u16();
    let body = reply.text().await.map_err(|_| "Hub 派发应答中断")?;
    Ok(Reply { status, body })
}

#[derive(Deserialize)]
pub(crate) struct DispatcherScope {
    project: String,
    agent: String,
}

#[derive(Serialize)]
pub(crate) struct HubWorkbenchReply {
    status: u16,
    request_id: Option<String>,
    body: String,
}

#[tauri::command]
pub(crate) async fn hub_workbench_request(
    window: WebviewWindow,
    hub: State<'_, LocalHub>,
    call: HubWorkbenchCall,
    dispatcher: Option<DispatcherScope>,
) -> Result<HubWorkbenchReply, String> {
    require_local_window(&window)?;
    let hub = hub.running()?;
    let request = call
        .request(
            &format!("http://{}", hub.address)
                .parse::<reqwest::Url>()
                .map_err(|_| "无效的 Hub 地址")?,
        )
        .map_err(|error| error.to_string())?;
    let token = if let Some(scope) = dispatcher {
        if !call.permits_dispatch_credential() || Some(scope.project.as_str()) != call.project() {
            return Err("此凭证仅用于当前项目的派发和恢复".into());
        }
        credential(&hub, &scope.project)?
            .filter(|value| value.id == scope.agent)
            .ok_or("派发凭证已更改")?
            .token
    } else {
        hub.token.clone()
    };
    let method =
        Method::from_bytes(request.method.as_bytes()).map_err(|_| "无效的 Hub API 方法")?;
    let mut upstream = hub.client.request(method, request.url).bearer_auth(token);
    if let Some(body) = request.body {
        upstream = upstream
            .header("Content-Type", "application/json")
            .body(body);
    }
    let response = upstream.send().await.map_err(|_| "Hub 请求中断")?;
    let status = response.status().as_u16();
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = response.text().await.map_err(|_| "Hub 应答中断")?;
    Ok(HubWorkbenchReply {
        status,
        request_id,
        body,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constrains_the_worker_to_its_project_and_dispatch_endpoints() {
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/projects/demo/tasks/task-1/dispatch",
                "GET",
                None
            )
            .is_ok()
        );
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/projects/other/tasks/task-1/dispatch",
                "GET",
                None
            )
            .is_err()
        );
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/projects/demo/tasks/%2e%2e/dispatch",
                "GET",
                None
            )
            .is_err()
        );
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/dispatches/submit",
                "POST",
                Some(r#"{"project":"demo","resume":true}"#)
            )
            .is_ok()
        );
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/dispatches/submit",
                "POST",
                Some(r#"{"project":"other"}"#)
            )
            .is_err()
        );
        assert!(
            dispatch_method(
                "demo",
                "/api/hub/v1/tasks/claim",
                "POST",
                Some(r#"{"project":"demo"}"#)
            )
            .is_err()
        );
    }
}
