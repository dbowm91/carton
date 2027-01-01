use carton::commands::{execute, plan, runtime_launch};
use carton_cli::{CartonCli, Commands};
use clap::Parser;

#[tokio::main]
async fn main() {
    let cli = CartonCli::parse();
    // `mcp-serve` stdout is the JSON-RPC channel: logs must go to stderr.
    if matches!(cli.command, Commands::McpServe) {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }
    let config_path = cli.config_path.clone();
    let configtest = cli.configtest;

    let result = async {
        let action = plan::plan(cli)?;
        if configtest {
            return execute::execute(action, config_path.as_deref()).await;
        }
        match action {
            plan::PlannedAction::ServeController
            | plan::PlannedAction::ServeNode
            | plan::PlannedAction::ServeBinder => {
                runtime_launch::launch(action, config_path.as_deref()).await
            }
            other => execute::execute(other, config_path.as_deref()).await,
        }
    }
    .await;

    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(err.exit_code());
    }
}
