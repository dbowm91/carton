//! Real stdio MCP server for Carton.
//!
//! Newline-delimited JSON-RPC 2.0 over stdin/stdout delegating tool calls
//! to the controller REST API via `carton-cli`'s `CartonApiClient` (same
//! `CARTON_API_URL` / `CARTON_CONTROLLER_KEY` conventions as the CLI).
//! Stdout carries only protocol messages; all logging goes to stderr
//! (callers must configure tracing accordingly).

use std::collections::BTreeMap;
use std::time::Duration;

use carton_cli::client::{API_KEY_ENV, BASE_URL_ENV, CONTROLLER_KEY_ENV, DEFAULT_BASE_URL};
use carton_cli::{CartonApiClient, ClientError, DEFAULT_POLL_INTERVAL};
use carton_wire::{CreateInstanceRequest, CreateRunRequest, CreateSessionRequest, EndpointScope};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

pub const PROTOCOL_VERSION: &str = "2024-11-05";
pub const SERVER_NAME: &str = "carton-mcp";
pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 120;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;

#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub api_url: String,
    pub api_key: String,
}

impl McpServerConfig {
    /// Build from `CARTON_API_URL` (default `http://127.0.0.1:7443`) and
    /// `CARTON_CONTROLLER_KEY`, falling back to `CARTON_API_KEY`.
    pub fn from_env() -> Self {
        let api_url = std::env::var(BASE_URL_ENV).unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
        let api_key = std::env::var(CONTROLLER_KEY_ENV)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| std::env::var(API_KEY_ENV).ok())
            .unwrap_or_default();
        Self { api_url, api_key }
    }

    pub fn client(&self) -> Result<CartonApiClient, ClientError> {
        CartonApiClient::new(self.api_url.clone(), self.api_key.clone())
    }
}

/// JSON-RPC level error (e.g. unknown method), distinct from tool-level
/// errors which are reported as `tools/call` results with `isError: true`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
}

impl std::fmt::Display for JsonRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for JsonRpcError {}

pub fn tool_catalog() -> Value {
    json!({
        "tools": [
            {
                "name": "carton_create_instance",
                "description": "POST /v1/instances (CreateInstanceRequest; missing name/tenant/artifact_id/provider fall back to the CLI deploy defaults: demo/default/art_demo/process-local)",
                "inputSchema": {
                    "type": "object",
                    "properties": create_instance_properties(),
                    "required": ["name", "tenant", "artifact_id", "provider"]
                }
            },
            {
                "name": "carton_wait_ready",
                "description": "Poll GET /v1/instances/{id} until ready/failed/stopped (bounded by timeout_seconds, default 120)",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "instance_id": {"type": "string", "description": "Instance id (alias: id)"},
                        "id": {"type": "string", "description": "Alias for instance_id"},
                        "timeout_seconds": {"type": "integer", "minimum": 0, "default": 120},
                        "poll_interval_ms": {"type": "integer", "minimum": 1, "default": 250}
                    },
                    "required": ["instance_id"]
                }
            },
            {
                "name": "carton_get_upstream_url",
                "description": "GET /v1/instances/{id} and return the primary internal endpoint URL (first internal endpoint, else first endpoint)",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "instance_id": {"type": "string", "description": "Instance id (alias: id)"},
                        "id": {"type": "string", "description": "Alias for instance_id"}
                    },
                    "required": ["instance_id"]
                }
            },
            {
                "name": "carton_destroy_instance",
                "description": "DELETE /v1/instances/{id}",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "instance_id": {"type": "string", "description": "Instance id (alias: id)"},
                        "id": {"type": "string", "description": "Alias for instance_id"}
                    },
                    "required": ["instance_id"]
                }
            },
            {
                "name": "carton_create_session",
                "description": "POST /v1/sessions (CreateSessionRequest)",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "string"},
                        "repo_url": {"type": "string"},
                        "base_branch": {"type": "string", "default": ""},
                        "resources": resources_schema(),
                        "provider": provider_schema(),
                        "labels": labels_schema(),
                        "idle_timeout_seconds": {"type": "integer", "default": 900},
                        "max_duration_seconds": {"type": "integer", "default": 86400}
                    },
                    "required": ["tenant", "repo_url", "provider"]
                }
            },
            {
                "name": "carton_invoke_run",
                "description": "POST /v1/runs (CreateRunRequest); set wait=true to poll GET /v1/runs/{id} until succeeded/failed/expired",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "artifact_id": {"type": "string"},
                        "handler": {"type": "string", "default": "http"},
                        "timeout_seconds": {"type": "integer", "default": 60},
                        "provider": provider_schema(),
                        "wait": {"type": "boolean", "default": false, "description": "Poll until the run reaches a terminal state"},
                        "poll_timeout_seconds": {"type": "integer", "minimum": 0, "default": 120},
                        "poll_interval_ms": {"type": "integer", "minimum": 1, "default": 250}
                    },
                    "required": ["artifact_id", "provider"]
                }
            },
            {
                "name": "carton_deploy_webapp",
                "description": "Opinionated POST /v1/instances with webapp defaults (name=webapp, expose_port=8080, process-local) and labels merged with carton.tool=deploy_webapp, carton.kind=webapp",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "default": "webapp"},
                        "tenant": {"type": "string", "default": "default"},
                        "artifact_id": {"type": "string", "default": "art_demo"},
                        "kernel_artifact_id": {"type": "string", "default": ""},
                        "resources": resources_schema(),
                        "network": {
                            "type": "object",
                            "properties": {"expose_port": {"type": "integer", "default": 8080}}
                        },
                        "expose_port": {"type": "integer", "default": 8080, "description": "Top-level alias for network.expose_port"},
                        "env": labels_schema(),
                        "provider": provider_schema(),
                        "labels": labels_schema(),
                        "wait_ready": {"type": "boolean", "default": false},
                        "timeout_seconds": {"type": "integer", "minimum": 0, "default": 120},
                        "poll_interval_ms": {"type": "integer", "minimum": 1, "default": 250}
                    }
                }
            }
        ]
    })
}

fn resources_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "vcpu": {"type": "integer"},
            "memory_mb": {"type": "integer"}
        }
    })
}

fn provider_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "type": {"type": "string"},
            "preferences": {}
        },
        "required": ["type"]
    })
}

fn labels_schema() -> Value {
    json!({"type": "object", "additionalProperties": {"type": "string"}})
}

fn create_instance_properties() -> Value {
    json!({
        "name": {"type": "string"},
        "tenant": {"type": "string"},
        "artifact_id": {"type": "string"},
        "kernel_artifact_id": {"type": "string", "default": ""},
        "resources": resources_schema(),
        "network": {
            "type": "object",
            "properties": {"expose_port": {"type": "integer", "default": 8080}}
        },
        "env": labels_schema(),
        "provider": provider_schema(),
        "labels": labels_schema()
    })
}

pub fn handle_list_tools() -> Value {
    tool_catalog()
}

// ---------- tool result helpers ----------

fn ok_result(value: &Value) -> Value {
    let text = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
    json!({"content": [{"type": "text", "text": text}]})
}

fn error_result(message: impl std::fmt::Display) -> Value {
    json!({
        "content": [{"type": "text", "text": message.to_string()}],
        "isError": true
    })
}

fn value_to_result<T: serde::Serialize>(value: &T) -> Value {
    match serde_json::to_value(value) {
        Ok(v) => ok_result(&v),
        Err(e) => error_result(format!("response could not be serialized: {e}")),
    }
}

// ---------- argument parsing ----------

type ToolResult<T> = Result<T, String>;

fn args_object(args: &Value) -> ToolResult<Map<String, Value>> {
    match args {
        Value::Null => Ok(Map::new()),
        Value::Object(map) => Ok(map.clone()),
        other => Err(format!(
            "tool arguments must be a JSON object, got {}",
            type_name(other)
        )),
    }
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn required_instance_id(args: &Map<String, Value>) -> ToolResult<String> {
    for key in ["instance_id", "id"] {
        if let Some(value) = args.get(key) {
            return match value.as_str() {
                Some(s) if !s.trim().is_empty() => Ok(s.to_string()),
                _ => Err(format!("argument `{key}` must be a non-empty string")),
            };
        }
    }
    Err("missing required argument `instance_id`".to_string())
}

fn optional_u64(args: &Map<String, Value>, key: &str, default: u64) -> ToolResult<u64> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) => value
            .as_u64()
            .ok_or_else(|| format!("argument `{key}` must be a non-negative integer")),
    }
}

fn optional_bool(args: &Map<String, Value>, key: &str, default: bool) -> ToolResult<bool> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(format!("argument `{key}` must be a boolean")),
    }
}

fn poll_interval(args: &Map<String, Value>) -> ToolResult<Duration> {
    let millis = optional_u64(
        args,
        "poll_interval_ms",
        DEFAULT_POLL_INTERVAL.as_millis() as u64,
    )?;
    if millis == 0 {
        return Err("argument `poll_interval_ms` must be at least 1".to_string());
    }
    Ok(Duration::from_millis(millis))
}

fn insert_default(map: &mut Map<String, Value>, key: &str, value: Value) {
    map.entry(key.to_string()).or_insert(value);
}

fn default_provider() -> Value {
    json!({"type": "process-local"})
}

fn create_instance_request_from(args: &Value) -> ToolResult<CreateInstanceRequest> {
    let mut map = args_object(args)?;
    // Defaults matching CLI deploy (see carton-cli deploy args).
    insert_default(&mut map, "name", json!("demo"));
    insert_default(&mut map, "tenant", json!("default"));
    insert_default(&mut map, "artifact_id", json!("art_demo"));
    insert_default(&mut map, "provider", default_provider());
    let value = Value::Object(map);
    serde_json::from_value(value)
        .map_err(|e| format!("invalid carton_create_instance arguments: {e}"))
}

fn create_session_request_from(args: &Value) -> ToolResult<CreateSessionRequest> {
    let mut map = args_object(args)?;
    insert_default(&mut map, "tenant", json!("default"));
    insert_default(&mut map, "provider", default_provider());
    let value = Value::Object(map);
    serde_json::from_value(value)
        .map_err(|e| format!("invalid carton_create_session arguments: {e}"))
}

struct RunArgs {
    request: CreateRunRequest,
    wait: bool,
    poll_timeout: Duration,
    poll_interval: Duration,
}

fn create_run_args_from(args: &Value) -> ToolResult<RunArgs> {
    let mut map = args_object(args)?;
    let wait = optional_bool(&map, "wait", false)?;
    let poll_timeout_secs = {
        let from_poll = optional_u64(&map, "poll_timeout_seconds", DEFAULT_WAIT_TIMEOUT_SECS)?;
        // Accept wait_timeout_seconds as an alias when poll_timeout_seconds absent.
        if map.contains_key("poll_timeout_seconds") {
            from_poll
        } else {
            optional_u64(&map, "wait_timeout_seconds", from_poll)?
        }
    };
    let interval = poll_interval(&map)?;
    for key in [
        "wait",
        "poll_timeout_seconds",
        "wait_timeout_seconds",
        "poll_interval_ms",
        "wait_for_completion",
    ] {
        map.remove(key);
    }
    insert_default(&mut map, "provider", default_provider());
    let request: CreateRunRequest = serde_json::from_value(Value::Object(map))
        .map_err(|e| format!("invalid carton_invoke_run arguments: {e}"))?;
    Ok(RunArgs {
        request,
        wait,
        poll_timeout: Duration::from_secs(poll_timeout_secs),
        poll_interval: interval,
    })
}

struct DeployWebappArgs {
    request: CreateInstanceRequest,
    wait_ready: bool,
    timeout: Duration,
    poll_interval: Duration,
}

fn deploy_webapp_args_from(args: &Value) -> ToolResult<DeployWebappArgs> {
    let mut map = args_object(args)?;
    let wait_ready = optional_bool(&map, "wait_ready", false)?;
    let timeout_secs = optional_u64(&map, "timeout_seconds", DEFAULT_WAIT_TIMEOUT_SECS)?;
    let interval = poll_interval(&map)?;
    map.remove("wait_ready");
    map.remove("timeout_seconds");
    map.remove("poll_interval_ms");

    if let Some(expose_port) = map.remove("expose_port") {
        let network = map
            .entry("network".to_string())
            .or_insert_with(|| json!({"expose_port": 8080}));
        if let Value::Object(network_map) = network {
            network_map
                .entry("expose_port".to_string())
                .or_insert(expose_port);
        }
    }

    insert_default(&mut map, "name", json!("webapp"));
    insert_default(&mut map, "tenant", json!("default"));
    insert_default(&mut map, "artifact_id", json!("art_demo"));
    insert_default(&mut map, "provider", default_provider());
    insert_default(&mut map, "network", json!({"expose_port": 8080}));

    let mut labels: BTreeMap<String, String> = BTreeMap::new();
    labels.insert("carton.kind".to_string(), "webapp".to_string());
    labels.insert("carton.tool".to_string(), "deploy_webapp".to_string());
    if let Some(Value::Object(user_labels)) = map.get("labels").cloned() {
        for (key, value) in user_labels {
            match value.as_str() {
                Some(s) => {
                    labels.insert(key, s.to_string());
                }
                None => {
                    return Err(format!(
                        "invalid carton_deploy_webapp arguments: label `{key}` must be a string"
                    ))
                }
            }
        }
    }
    map.insert(
        "labels".to_string(),
        serde_json::to_value(&labels)
            .map_err(|e| format!("invalid carton_deploy_webapp arguments: {e}"))?,
    );

    let request: CreateInstanceRequest = serde_json::from_value(Value::Object(map))
        .map_err(|e| format!("invalid carton_deploy_webapp arguments: {e}"))?;
    Ok(DeployWebappArgs {
        request,
        wait_ready,
        timeout: Duration::from_secs(timeout_secs),
        poll_interval: interval,
    })
}

// ---------- tool dispatch ----------

/// Execute one `tools/call`. API/client/argument failures become
/// `isError: true` results; this never panics on bad input.
pub async fn dispatch_tool_call(client: &CartonApiClient, name: &str, args: &Value) -> Value {
    match name {
        "carton_create_instance" => match create_instance_request_from(args) {
            Ok(request) => match client.create_instance(&request).await {
                Ok(resp) => value_to_result(&resp),
                Err(e) => error_result(e),
            },
            Err(e) => error_result(e),
        },
        "carton_wait_ready" => {
            let map = match args_object(args) {
                Ok(m) => m,
                Err(e) => return error_result(e),
            };
            let instance_id = match required_instance_id(&map) {
                Ok(id) => id,
                Err(e) => return error_result(e),
            };
            let (timeout_secs, interval) = match (
                optional_u64(&map, "timeout_seconds", DEFAULT_WAIT_TIMEOUT_SECS),
                poll_interval(&map),
            ) {
                (Ok(t), Ok(i)) => (t, i),
                (Err(e), _) | (_, Err(e)) => return error_result(e),
            };
            match client
                .wait_for_instance_terminal(
                    &instance_id,
                    Duration::from_secs(timeout_secs),
                    interval,
                )
                .await
            {
                Ok(resp) => value_to_result(&resp),
                Err(e) => error_result(e),
            }
        }
        "carton_get_upstream_url" => {
            let map = match args_object(args) {
                Ok(m) => m,
                Err(e) => return error_result(e),
            };
            let instance_id = match required_instance_id(&map) {
                Ok(id) => id,
                Err(e) => return error_result(e),
            };
            match client.get_instance(&instance_id).await {
                Ok(resp) => {
                    let endpoint = resp
                        .endpoints
                        .iter()
                        .find(|ep| ep.scope == EndpointScope::Internal)
                        .or_else(|| resp.endpoints.first());
                    match endpoint {
                        Some(ep) => ok_result(&json!({
                            "instance_id": resp.id.as_str(),
                            "url": ep.url,
                            "endpoint": ep,
                        })),
                        None => error_result(format!("instance {instance_id} has no endpoints")),
                    }
                }
                Err(e) => error_result(e),
            }
        }
        "carton_destroy_instance" => {
            let map = match args_object(args) {
                Ok(m) => m,
                Err(e) => return error_result(e),
            };
            let instance_id = match required_instance_id(&map) {
                Ok(id) => id,
                Err(e) => return error_result(e),
            };
            match client.delete_instance(&instance_id).await {
                Ok(()) => ok_result(&json!({
                    "deleted": true,
                    "instance_id": instance_id,
                })),
                Err(e) => error_result(e),
            }
        }
        "carton_create_session" => match create_session_request_from(args) {
            Ok(request) => match client.create_session(&request).await {
                Ok(resp) => value_to_result(&resp),
                Err(e) => error_result(e),
            },
            Err(e) => error_result(e),
        },
        "carton_invoke_run" => match create_run_args_from(args) {
            Ok(run_args) => match client.create_run(&run_args.request).await {
                Ok(created) => {
                    if !run_args.wait {
                        value_to_result(&created)
                    } else {
                        let run_id = created.id.as_str().to_string();
                        match client
                            .wait_for_run_terminal(
                                &run_id,
                                run_args.poll_timeout,
                                run_args.poll_interval,
                            )
                            .await
                        {
                            Ok(resp) => value_to_result(&resp),
                            Err(e) => error_result(e),
                        }
                    }
                }
                Err(e) => error_result(e),
            },
            Err(e) => error_result(e),
        },
        "carton_deploy_webapp" => match deploy_webapp_args_from(args) {
            Ok(deploy) => match client.create_instance(&deploy.request).await {
                Ok(created) => {
                    if !deploy.wait_ready {
                        value_to_result(&created)
                    } else {
                        let instance_id = created.id.as_str().to_string();
                        match client
                            .wait_for_instance_terminal(
                                &instance_id,
                                deploy.timeout,
                                deploy.poll_interval,
                            )
                            .await
                        {
                            Ok(resp) => value_to_result(&resp),
                            Err(e) => error_result(e),
                        }
                    }
                }
                Err(e) => error_result(e),
            },
            Err(e) => error_result(e),
        },
        other => error_result(format!("unknown tool `{other}`")),
    }
}

// ---------- JSON-RPC / MCP dispatch ----------

fn initialize_result(params: &Value) -> Value {
    let requested = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": requested,
        "capabilities": {
            "tools": {"listChanged": false}
        },
        "serverInfo": {
            "name": SERVER_NAME,
            "version": env!("CARGO_PKG_VERSION")
        }
    })
}

async fn dispatch_inner(
    client: Option<CartonApiClient>,
    client_error: Option<String>,
    method: &str,
    params: &Value,
) -> Result<Option<Value>, JsonRpcError> {
    if method.starts_with("notifications/") {
        return Ok(None);
    }
    match method {
        "initialize" => Ok(Some(initialize_result(params))),
        "ping" => Ok(Some(json!({}))),
        "tools/list" => Ok(Some(tool_catalog())),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str);
            let Some(name) = name else {
                return Ok(Some(error_result(
                    "tools/call requires a string `name`".to_string(),
                )));
            };
            let args = params.get("arguments").cloned().unwrap_or(Value::Null);
            let Some(client) = client else {
                return Ok(Some(error_result(client_error.unwrap_or_else(|| {
                    "controller client is not configured".to_string()
                }))));
            };
            Ok(Some(dispatch_tool_call(&client, name, &args).await))
        }
        other => Err(JsonRpcError {
            code: METHOD_NOT_FOUND,
            message: format!("method not found: {other}"),
        }),
    }
}

/// Dispatch a JSON-RPC method over `params`.
///
/// Returns `Ok(Some(result))` for requests, `Ok(None)` for notifications
/// (no response), and `Err` for unknown methods.
pub async fn dispatch(
    config: &McpServerConfig,
    method: &str,
    params: &Value,
) -> Result<Option<Value>, JsonRpcError> {
    if method.starts_with("notifications/") {
        return dispatch_inner(None, None, method, params).await;
    }
    if method == "tools/call" {
        return match config.client() {
            Ok(client) => dispatch_inner(Some(client), None, method, params).await,
            Err(e) => dispatch_inner(None, Some(e.to_string()), method, params).await,
        };
    }
    dispatch_inner(None, None, method, params).await
}

/// Like [`dispatch`] but with an already-built controller client.
pub async fn dispatch_with_client(
    client: &CartonApiClient,
    method: &str,
    params: &Value,
) -> Result<Option<Value>, JsonRpcError> {
    dispatch_inner(Some(client.clone()), None, method, params).await
}

fn error_envelope(id: Value, error: &JsonRpcError) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": error.code, "message": error.message}
    })
}

/// Handle one raw JSON-RPC message value. Returns the response envelope,
/// or `None` when no response should be written (notifications).
pub async fn handle_message(config: &McpServerConfig, message: &Value) -> Option<Value> {
    let Some(obj) = message.as_object() else {
        return Some(error_envelope(
            Value::Null,
            &JsonRpcError {
                code: INVALID_REQUEST,
                message: "request must be a JSON object".to_string(),
            },
        ));
    };
    let id = obj.get("id").cloned().unwrap_or(Value::Null);
    let is_notification = !obj.contains_key("id");
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        if is_notification {
            return None;
        }
        return Some(error_envelope(
            id,
            &JsonRpcError {
                code: INVALID_REQUEST,
                message: "request missing string `method`".to_string(),
            },
        ));
    };
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    match dispatch(config, method, &params).await {
        Ok(None) => None,
        Ok(Some(result)) => {
            if is_notification {
                None
            } else {
                Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
            }
        }
        Err(error) => {
            if is_notification {
                None
            } else {
                Some(error_envelope(id, &error))
            }
        }
    }
}

// ---------- serve loop ----------

/// Serve newline-delimited JSON-RPC over arbitrary in/out streams.
/// Generic over streams so tests can drive it in memory.
pub async fn serve<R, W>(config: &McpServerConfig, reader: R, mut writer: W) -> anyhow::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut lines = reader.lines();
    while let Some(line) = lines.next_line().await? {
        // `lines()` strips the trailing newline; also tolerate blank lines.
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let response = match serde_json::from_str::<Value>(trimmed) {
            Ok(message) => handle_message(config, &message).await,
            Err(e) => Some(error_envelope(
                Value::Null,
                &JsonRpcError {
                    code: PARSE_ERROR,
                    message: format!("parse error: {e}"),
                },
            )),
        };
        if let Some(response) = response {
            let mut text = serde_json::to_string(&response)?;
            text.push('\n');
            writer.write_all(text.as_bytes()).await?;
            writer.flush().await?;
        }
    }
    Ok(())
}

/// Run the MCP server on stdin/stdout. Stdout carries only protocol
/// messages; callers must send logs to stderr.
pub async fn run_stdio(config: &McpServerConfig) -> anyhow::Result<()> {
    tracing::info!(
        api_url = %config.api_url,
        "carton-mcp stdio server started"
    );
    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    serve(config, BufReader::new(stdin), stdout).await
}
