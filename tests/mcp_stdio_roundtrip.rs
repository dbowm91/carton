//! Real MCP stdio server against the real controller router over TCP,
//! driven through in-memory duplex streams (no subprocess).

use std::sync::Arc;
use std::time::Duration;

use carton_config::{NodeWsSection, RuntimeSection};
use carton_controller_api::{build_router, ControllerState, SharedObjectStorage};
use carton_mcp::{serve, McpServerConfig};
use carton_object_store::FileObjectStorage;
use carton_provider::ProviderRegistry;
use carton_provider_process::ProcessLocalProvider;
use carton_store::{InMemoryStore, SharedStore};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{
    duplex, split, AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf,
};
use tokio::net::TcpListener;

fn test_state() -> (TempDir, ControllerState) {
    let dir = TempDir::new().expect("tempdir");
    let object_store: SharedObjectStorage =
        Arc::new(FileObjectStorage::open(dir.path()).expect("object store"));
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(ProcessLocalProvider));
    let state = ControllerState::new(
        Arc::new(InMemoryStore::default()) as SharedStore,
        object_store,
        Arc::new(registry),
        "test-key".into(),
        "binder-key".into(),
        true,
        true,
        20,
        RuntimeSection::default(),
        NodeWsSection::default(),
    );
    (dir, state)
}

async fn serve_controller(state: ControllerState) -> (String, tokio::task::JoinHandle<()>) {
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{addr}"), server)
}

struct Rpc {
    writer: WriteHalf<DuplexStream>,
    reader: BufReader<ReadHalf<DuplexStream>>,
}

impl Rpc {
    async fn request(&mut self, value: &Value) -> Value {
        let mut line = serde_json::to_string(value).expect("serialize request");
        line.push('\n');
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write request");
        self.writer.flush().await.expect("flush request");
        let mut response_line = String::new();
        tokio::time::timeout(
            Duration::from_secs(15),
            self.reader.read_line(&mut response_line),
        )
        .await
        .expect("response timed out")
        .expect("read response");
        assert!(!response_line.is_empty(), "mcp server closed stream");
        serde_json::from_str(&response_line).expect("parse response")
    }

    async fn notify(&mut self, value: &Value) {
        let mut line = serde_json::to_string(value).expect("serialize notification");
        line.push('\n');
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write notification");
        self.writer.flush().await.expect("flush notification");
    }
}

fn tool_text(result: &Value) -> Value {
    let text = result["content"][0]["text"]
        .as_str()
        .expect("tool result text");
    serde_json::from_str(text).expect("tool result JSON")
}

#[tokio::test]
async fn mcp_stdio_roundtrip_against_controller() {
    let (_dir, state) = test_state();
    let (base, server) = serve_controller(state).await;

    let config = McpServerConfig {
        api_url: base,
        api_key: "test-key".into(),
    };
    let (client_io, server_io) = duplex(64 * 1024);
    let (server_read, server_write) = split(server_io);
    let mcp_server = tokio::spawn(async move {
        serve(&config, BufReader::new(server_read), server_write)
            .await
            .expect("mcp serve");
    });
    let (client_read, client_write) = split(client_io);
    let mut rpc = Rpc {
        writer: client_write,
        reader: BufReader::new(client_read),
    };

    // initialize
    let init = rpc
        .request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}
        }))
        .await;
    assert_eq!(init["id"], 1);
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
    assert!(init["result"]["capabilities"]["tools"].is_object());
    assert_eq!(init["result"]["serverInfo"]["name"], "carton-mcp");

    // notifications/initialized produces no response: the next line read
    // must be the ping response.
    rpc.notify(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    }))
    .await;
    let ping = rpc
        .request(&json!({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}}))
        .await;
    assert_eq!(ping["id"], 2);
    assert!(ping["result"].is_object(), "ping result: {ping}");

    // tools/list
    let list = rpc
        .request(&json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}))
        .await;
    let tools = list["result"]["tools"].as_array().expect("tools array");
    let names: Vec<&str> = tools
        .iter()
        .map(|t| t["name"].as_str().expect("tool name"))
        .collect();
    for expected in [
        "carton_create_instance",
        "carton_wait_ready",
        "carton_get_upstream_url",
        "carton_destroy_instance",
        "carton_create_session",
        "carton_invoke_run",
        "carton_deploy_webapp",
    ] {
        assert!(
            names.contains(&expected),
            "missing tool {expected}: {names:?}"
        );
    }
    let create_tool = tools
        .iter()
        .find(|t| t["name"] == "carton_create_instance")
        .expect("create tool");
    assert_eq!(create_tool["inputSchema"]["type"], "object");
    assert!(create_tool["inputSchema"]["properties"]["artifact_id"].is_object());
    assert!(create_tool["inputSchema"]["properties"]["provider"].is_object());

    // unknown method -> JSON-RPC error
    let unknown_method = rpc
        .request(&json!({"jsonrpc": "2.0", "id": 4, "method": "no/such/method", "params": {}}))
        .await;
    assert_eq!(unknown_method["error"]["code"], -32601, "{unknown_method}");

    // carton_create_instance
    let created_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {
                "name": "carton_create_instance",
                "arguments": {
                    "name": "demo",
                    "tenant": "agent-1",
                    "artifact_id": "art_x",
                    "provider": {"type": "process-local"}
                }
            }
        }))
        .await;
    assert_ne!(
        created_resp["result"]["isError"], true,
        "create failed: {created_resp}"
    );
    let created = tool_text(&created_resp["result"]);
    let instance_id = created["id"].as_str().expect("instance id").to_string();
    assert_eq!(created["status"], "ready");

    // carton_wait_ready
    let waited_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": {
                "name": "carton_wait_ready",
                "arguments": {"instance_id": instance_id, "timeout_seconds": 5}
            }
        }))
        .await;
    let waited = tool_text(&waited_resp["result"]);
    assert_eq!(waited["status"], "ready");
    assert_eq!(waited["id"], instance_id);

    // carton_get_upstream_url
    let upstream_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {
                "name": "carton_get_upstream_url",
                "arguments": {"instance_id": instance_id}
            }
        }))
        .await;
    assert_ne!(
        upstream_resp["result"]["isError"], true,
        "upstream failed: {upstream_resp}"
    );
    let upstream = tool_text(&upstream_resp["result"]);
    let url = upstream["url"].as_str().expect("upstream url");
    assert!(!url.is_empty(), "upstream: {upstream}");
    assert_eq!(upstream["endpoint"]["scope"], "internal");
    assert_eq!(upstream["endpoint"]["url"], url);

    // carton_create_session backed by the real API
    let session_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {
                "name": "carton_create_session",
                "arguments": {
                    "tenant": "agent-1",
                    "repo_url": "https://example.com/repo.git",
                    "provider": {"type": "process-local"}
                }
            }
        }))
        .await;
    let session = tool_text(&session_resp["result"]);
    assert!(!session["id"].as_str().expect("session id").is_empty());

    // carton_invoke_run backed by the real API
    let run_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 81, "method": "tools/call",
            "params": {
                "name": "carton_invoke_run",
                "arguments": {
                    "artifact_id": "art_x",
                    "provider": {"type": "process-local"}
                }
            }
        }))
        .await;
    assert_ne!(
        run_resp["result"]["isError"], true,
        "invoke_run failed: {run_resp}"
    );
    let run = tool_text(&run_resp["result"]);
    assert!(!run["id"].as_str().expect("run id").is_empty());
    assert_eq!(run["status"], "pending");

    // carton_deploy_webapp merges opinionated labels
    let deploy_resp = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": {
                "name": "carton_deploy_webapp",
                "arguments": {
                    "name": "webby",
                    "tenant": "agent-1",
                    "artifact_id": "art_x",
                    "provider": {"type": "process-local"},
                    "labels": {"team": "dx"}
                }
            }
        }))
        .await;
    assert_ne!(
        deploy_resp["result"]["isError"], true,
        "deploy_webapp failed: {deploy_resp}"
    );
    let deployed = tool_text(&deploy_resp["result"]);
    assert_eq!(deployed["labels"]["carton.tool"], "deploy_webapp");
    assert_eq!(deployed["labels"]["carton.kind"], "webapp");
    assert_eq!(deployed["labels"]["team"], "dx");
    let deployed_id = deployed["id"].as_str().expect("deployed id").to_string();

    // unknown tool -> isError result (server loop survives)
    let unknown_tool = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {"name": "carton_nope", "arguments": {}}
        }))
        .await;
    assert_eq!(unknown_tool["result"]["isError"], true, "{unknown_tool}");
    assert!(
        unknown_tool["result"]["content"][0]["text"]
            .as_str()
            .expect("error text")
            .contains("unknown tool"),
        "{unknown_tool}"
    );

    // bad args -> isError result
    let bad_args = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 11, "method": "tools/call",
            "params": {"name": "carton_destroy_instance", "arguments": {}}
        }))
        .await;
    assert_eq!(bad_args["result"]["isError"], true, "{bad_args}");

    let bad_create = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 12, "method": "tools/call",
            "params": {
                "name": "carton_create_instance",
                "arguments": {"provider": "not-an-object", "tenant": 42}
            }
        }))
        .await;
    assert_eq!(bad_create["result"]["isError"], true, "{bad_create}");

    // carton_destroy_instance
    for (id, target) in [(13, instance_id.as_str()), (14, deployed_id.as_str())] {
        let destroyed = rpc
            .request(&json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {
                    "name": "carton_destroy_instance",
                    "arguments": {"instance_id": target}
                }
            }))
            .await;
        assert_ne!(
            destroyed["result"]["isError"], true,
            "destroy failed: {destroyed}"
        );
        let body = tool_text(&destroyed["result"]);
        assert_eq!(body["deleted"], true);
        assert_eq!(body["instance_id"], target);
    }

    // Controller delete is a tombstone (stopped), so wait_ready now
    // reports `stopped` rather than `ready`.
    let gone = rpc
        .request(&json!({
            "jsonrpc": "2.0", "id": 15, "method": "tools/call",
            "params": {
                "name": "carton_wait_ready",
                "arguments": {"instance_id": instance_id, "timeout_seconds": 5}
            }
        }))
        .await;
    let gone_body = tool_text(&gone["result"]);
    assert_eq!(gone_body["status"], "stopped", "{gone}");

    drop(rpc);
    let _ = tokio::time::timeout(Duration::from_secs(5), mcp_server).await;
    server.abort();
}
