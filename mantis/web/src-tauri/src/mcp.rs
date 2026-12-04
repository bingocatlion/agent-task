// SPDX-License-Identifier: GPL-3.0-only
use crate::{Hub, sidecar_path, team};
use serde_json::Value;
use tauri::{State, WebviewWindow};

#[derive(serde::Serialize)]
pub(crate) struct MCPReply {
    status: u16,
    body: String,
    session: Option<String>,
}

#[tauri::command]
pub(crate) fn local_cli_path(window: WebviewWindow) -> Result<String, String> {
    team::require_local_window(&window)?;
    sidecar_path()
        .ok()
        .and_then(|path| path.into_os_string().into_string().ok())
        .ok_or_else(|| "无法读取 Mantis Hub 命令路径".to_owned())
}

fn allowed_probe(body: &str) -> bool {
    if body.len() > 4096 {
        return false;
    }
    let Ok(message) = serde_json::from_str::<Value>(body) else {
        return false;
    };
    match message["method"].as_str() {
        Some("initialize" | "notifications/initialized" | "tools/list") => true,
        Some("tools/call") => {
            matches!(
                message["params"]["name"].as_str(),
                Some("whoami" | "list_projects")
            ) && message["params"]["arguments"]
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
        }
        _ => false,
    }
}

#[tauri::command]
pub(crate) async fn local_mcp_probe(
    window: WebviewWindow,
    hub: State<'_, Result<Hub, String>>,
    body: String,
    token: String,
    protocol: String,
    session: String,
) -> Result<MCPReply, String> {
    team::require_local_window(&window)?;
    let hub = hub.inner().as_ref().map_err(Clone::clone)?;
    if !allowed_probe(&body)
        || token.len() > 512
        || token.bytes().any(|byte| !(b'!'..=b'~').contains(&byte))
        || token.is_empty()
        || protocol.len() > 40
        || session.len() > 512
    {
        return Err("无效的 MCP 只读请求".into());
    }
    let mut request = hub
        .client
        .post(format!("http://{}/mcp", hub.address))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", protocol)
        .bearer_auth(token)
        .body(body);
    if !session.is_empty() {
        request = request.header("Mcp-Session-Id", session);
    }
    let response = request
        .send()
        .await
        .map_err(|_| "无法连接本地 Hub MCP".to_owned())?;
    let status = response.status().as_u16();
    let session = response
        .headers()
        .get("Mcp-Session-Id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = response
        .text()
        .await
        .map_err(|_| "无法读取本地 Hub MCP 响应".to_owned())?;
    Ok(MCPReply {
        status,
        body,
        session,
    })
}

#[cfg(test)]
mod tests {
    use super::allowed_probe;

    #[test]
    fn desktop_probe_only_exposes_discovery_and_parameterless_reads() {
        assert!(allowed_probe(r#"{"method":"initialize"}"#));
        assert!(allowed_probe(
            r#"{"method":"tools/list","params":{"cursor":"next"}}"#
        ));
        assert!(allowed_probe(
            r#"{"method":"tools/call","params":{"name":"whoami","arguments":{}}}"#
        ));
        assert!(allowed_probe(
            r#"{"method":"tools/call","params":{"name":"list_projects","arguments":{}}}"#
        ));
        assert!(!allowed_probe(
            r#"{"method":"tools/call","params":{"name":"claim_task","arguments":{}}}"#
        ));
        assert!(!allowed_probe(
            r#"{"method":"tools/call","params":{"name":"whoami","arguments":{"machine":"edited"}}}"#
        ));
        assert!(!allowed_probe(r#"[{"method":"tools/list"}]"#));
        assert!(!allowed_probe(&"x".repeat(4097)));
    }
}
