#[tokio::main]
async fn main() {
    // Stdout is the MCP protocol channel: logs must go to stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let config = carton_mcp::McpServerConfig::from_env();
    if let Err(e) = carton_mcp::run_stdio(&config).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
