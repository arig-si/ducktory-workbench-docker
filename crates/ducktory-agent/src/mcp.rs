//! Discover MCP tools over the same ACP connection. Credentials stay with Runtime.
use agent_client_protocol::{
    Client,
    v1::{
        ConnectionTo,
        schema::{McpRequestId, McpServerAcpId, MessageMcpRequest, MessageMcpResponse},
    },
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use strands::{FunctionTool, ToolError};

use crate::tools::RESERVED;

static NEXT: AtomicU64 = AtomicU64::new(1);
const MAX_PAGES: usize = 100;

async fn request(
    cx: &ConnectionTo<Client>,
    server: &McpServerAcpId,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let id = McpRequestId::new(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
    let mut params = params.as_object().cloned().unwrap_or_default();
    params.insert(
        "_meta".into(),
        json!({
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        }),
    );
    let reply = cx
        .send_request(MessageMcpRequest::new(server.clone(), id, method).params(params))
        .block_task()
        .await;
    match reply {
        Ok(MessageMcpResponse::Result { result, .. }) => Ok(result),
        Ok(MessageMcpResponse::Error { error, .. }) => {
            Err(format!("MCP {method} failed: {}", error.message))
        }
        Ok(_) => Err(format!("MCP {method} answered in an unknown way")),
        Err(e) => Err(format!("MCP {method} failed: {e}")),
    }
}

async fn discover(
    cx: &ConnectionTo<Client>,
    server: &McpServerAcpId,
) -> Result<Vec<Value>, String> {
    let mut specs = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let params = match &cursor {
            Some(cursor) => json!({"cursor": cursor}),
            None => json!({}),
        };
        let page = request(cx, server, "tools/list", params).await?;
        specs.extend(
            page["tools"]
                .as_array()
                .ok_or("MCP tools/list answered without tools")?
                .iter()
                .cloned(),
        );
        match page["nextCursor"].as_str() {
            Some(next) if !next.is_empty() => cursor = Some(next.to_owned()),
            _ => return Ok(specs),
        }
    }
    Err("MCP tools/list has too many pages".into())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub async fn install(
    agent: &mut strands::Agent,
    cx: ConnectionTo<Client>,
    servers: &[McpServerAcpId],
) -> Result<(), String> {
    let mut found = Vec::new();
    let mut names = BTreeSet::new();
    for server in servers {
        for spec in discover(&cx, server).await? {
            let name = spec["name"]
                .as_str()
                .filter(|name| valid_name(name))
                .ok_or("an MCP tool has no usable name")?
                .to_owned();
            if RESERVED.contains(&name.as_str()) {
                return Err(format!(
                    "the MCP tool {name} has the name of one of the agent's own tools ({})",
                    RESERVED.join(", ")
                ));
            }
            if !names.insert(name.clone()) {
                return Err(format!("the MCP tool {name} is offered twice"));
            }
            found.push((server.clone(), name, spec));
        }
    }
    for (server, name, spec) in found {
        let cx = cx.clone();
        let tool_name = name.clone();
        let tool = FunctionTool::builder(name, spec["description"].as_str().unwrap_or(""))
            .input_schema(spec["inputSchema"].clone())
            .callback(move |args, context| {
                let cancel = context.cancel_signal().clone();
                let cx = cx.clone();
                let server = server.clone();
                let params = json!({"name": tool_name, "arguments": args});
                async move {
                    let response = tokio::select! {
                        response = request(&cx, &server, "tools/call", params) => {
                            response.map_err(ToolError::msg)?
                        }
                        _ = cancel.cancelled() => return Err(ToolError::msg("cancelled")),
                    };
                    let content = response["content"]
                        .as_array()
                        .ok_or_else(|| ToolError::msg("missing tool output"))?;
                    let text = content
                        .iter()
                        .filter_map(|part| part["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n");
                    if response["isError"] == true {
                        return Err(ToolError::msg(text));
                    }
                    Ok(Value::String(text))
                }
            });
        agent
            .tool_registry_mut()
            .add(tool)
            .map_err(|e| format!("the MCP tool cannot be used: {e}"))?;
    }
    Ok(())
}
