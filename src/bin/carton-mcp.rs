fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    if let Err(e) = carton_mcp::run_stdio_skeleton() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
