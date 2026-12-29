//! Stdio MCP skeleton for Carton (P0).

use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub api_url: String,
    pub api_key: String,
}

pub fn tool_catalog() -> Value {
    json!({
        "tools": [
            {"name": "carton_create_instance", "description": "POST /v1/instances"},
            {"name": "carton_wait_ready", "description": "Poll instance until ready"},
            {"name": "carton_get_upstream_url", "description": "Primary internal endpoint"},
            {"name": "carton_destroy_instance", "description": "DELETE /v1/instances/{id}"},
            {"name": "carton_create_session", "description": "POST /v1/sessions"},
            {"name": "carton_invoke_run", "description": "POST /v1/runs"},
            {"name": "carton_deploy_webapp", "description": "Opinionated instance + labels"},
        ]
    })
}

pub fn handle_list_tools() -> Value {
    tool_catalog()
}

pub fn handle_stub_call(tool: &str, _args: Value) -> Value {
    json!({
        "content": [{
            "type": "text",
            "text": format!("P0 scaffold: `{tool}` delegates to CARTON_API_URL REST client (not wired)")
        }]
    })
}

pub fn run_stdio_skeleton() -> anyhow::Result<()> {
    tracing::info!("carton-mcp stdio skeleton started (implement JSON-RPC loop in P1)");
    let catalog = tool_catalog();
    tracing::debug!(%catalog, "tool catalog");
    Ok(())
}
