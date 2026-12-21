//! Discover MCP tools over the same ACP connection. Credentials stay with Runtime.
use agent_client_protocol::{
    Client,
    v1::{
        ConnectionTo,
        schema::{McpRequestId, McpServerAcpId, MessageMcpRequest, MessageMcpResponse},
    },
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
use strands::{FunctionTool, ToolError};
static NEXT: AtomicU64 = AtomicU64::new(1);

async fn request(
    cx: &ConnectionTo<Client>,
    server: &McpServerAcpId,
    method: &str,
    params: Value,
) -> Result<Value, ToolError> {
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
        _ => Err(ToolError::msg("MCP request failed")),
    }
}

pub async fn install(
    agent: &mut strands::Agent,
    cx: ConnectionTo<Client>,
    server: McpServerAcpId,
) -> Result<(), ToolError> {
    let result = request(&cx, &server, "tools/list", json!({})).await?;
    for spec in result["tools"]
        .as_array()
        .ok_or_else(|| ToolError::msg("missing tools"))?
    {
        let name = spec["name"]
            .as_str()
            .ok_or_else(|| ToolError::msg("missing name"))?
            .to_owned();
        let cx = cx.clone();
        let server = server.clone();
        let tool = FunctionTool::builder(name.clone(), spec["description"].as_str().unwrap_or(""))
            .input_schema(spec["inputSchema"].clone())
            .callback(move |args, _| {
                let cx = cx.clone();
                let server = server.clone();
                let params = json!({"name":name,"arguments":args});
                async move {
                    let response = request(&cx, &server, "tools/call", params).await?;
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
            .map_err(|_| ToolError::msg("invalid MCP tool"))?;
    }
    Ok(())
}
