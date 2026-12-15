// SPDX-License-Identifier: GPL-3.0-only
use super::{ExecutionRequest, encode_body, read_request};
use crate::{Error, execution_routes::Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::Url;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
enum BrowserOperation {
    Status,
    Frame,
    Inspect,
    Start,
    Navigate,
    Back,
    Forward,
    Reload,
    Activate,
    CloseTab,
    Resize,
    Input,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BrowserInput {
    operation: BrowserOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wait_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    height: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    frame_width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    events: Option<Vec<Map<String, Value>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ensure: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    point: Option<BrowserPoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<bool>,
}

#[derive(Deserialize, Serialize)]
struct BrowserPoint {
    x: f64,
    y: f64,
}

#[derive(Deserialize, Serialize)]
pub struct ReviewedMcpInput {
    id: u64,
    name: String,
    arguments: Map<String, Value>,
}

pub(super) fn browser_request(
    base: &Url,
    run_id: &str,
    input: &BrowserInput,
) -> Result<ExecutionRequest, Error> {
    let mut request = read_request(
        Operation::InteractWithRunBrowser,
        base,
        &[run_id],
        "application/json",
        false,
    )?;
    request.no_store = true;
    request.body = Some(encode_body(input)?);
    Ok(request)
}

pub(super) fn reviewed_mcp_request(
    base: &Url,
    team_portal: bool,
    session_id: &str,
    input: &ReviewedMcpInput,
) -> Result<ExecutionRequest, Error> {
    if session_id.is_empty()
        || session_id.len() > 256
        || session_id.bytes().any(|b| !(0x21..=0x7e).contains(&b))
    {
        return Err(Error::Configuration(
            "invalid chat session for MCP operation",
        ));
    }
    let operation = if team_portal {
        Operation::InvokeTeamExecutionMcp
    } else {
        Operation::InvokeExecutionMcp
    };
    let mut request = read_request(operation, base, &[], "application/json", false)?;
    request.chat_session = Some(session_id.to_owned());
    request.body = Some(encode_body(&json!({
        "jsonrpc": "2.0", "id": input.id, "method": "tools/call",
        "params": {"name": input.name, "arguments": input.arguments}
    }))?);
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::WorkbenchCall;

    fn compile(input: Value) -> Result<ExecutionRequest, Error> {
        serde_json::from_value::<WorkbenchCall>(input)
            .unwrap()
            .request(&Url::parse("https://example.test/team/mantis/").unwrap())
    }

    #[test]
    fn team_tool_call_targets_execution_mcp_and_passes_only_the_conversation_header() {
        let input = json!({"id":22,"name":"projects_list","arguments":{"query":{"scope":"owned"}}});
        let team = compile(
            json!({"operation":"executeReviewedChatTool", "sessionId":"fixture-chat",
            "teamPortal":true,"input":input}),
        )
        .unwrap();
        assert_eq!(team.method, "POST");
        assert_eq!(team.url.path(), "/team/mantis/execution/mcp");
        assert_eq!(team.chat_session.as_deref(), Some("fixture-chat"));
        assert_eq!(
            serde_json::from_str::<Value>(&team.body.unwrap()).unwrap(),
            json!({"jsonrpc":"2.0","id":22,"method":"tools/call",
                "params":{"name":"projects_list","arguments":{"query":{"scope":"owned"}}}})
        );
        let local = compile(
            json!({"operation":"executeReviewedChatTool", "sessionId":"fixture-chat",
            "teamPortal":false,"input":input}),
        )
        .unwrap();
        assert_eq!(local.url.path(), "/team/mantis/mcp");
        assert!(
            compile(
                json!({"operation":"executeReviewedChatTool", "sessionId":"",
            "teamPortal":false,"input":input})
            )
            .is_err()
        );
    }

    #[test]
    fn browser_panel_keeps_boolean_and_zero_values_and_rejects_non_panel_operations() {
        let input =
            json!({"operation":"inspect","point":{"x":0.0,"y":0.25},"detail":false,"after":0});
        let browser = compile(json!({"operation":"interactWithRunBrowser",
            "runId":"fixture+ run#1","input":input}))
        .unwrap();
        assert_eq!(browser.method, "POST");
        assert!(browser.no_store);
        assert_eq!(
            browser.url.path(),
            "/team/mantis/api/runs/fixture+%20run%231/browser"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&browser.body.unwrap()).unwrap(),
            input
        );
        for operation in ["file", "http"] {
            let blocked = json!({"operation":"interactWithRunBrowser",
                "runId":"fixture","input":{"operation":operation}});
            assert!(serde_json::from_value::<WorkbenchCall>(blocked).is_err());
        }
    }
}
