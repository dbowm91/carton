use carton_cli::{CartonCli, Commands};
use carton_core::AppResult;

#[derive(Debug)]
pub enum PlannedAction {
    ConfigTest {
        role: String,
    },
    ServeController,
    ServeNode,
    ServeBinder,
    McpServe,
    ExportOpenapi,
    Deploy {
        provider: String,
        name: String,
        tenant: String,
        artifact_id: String,
        kernel_artifact_id: String,
        expose_port: u16,
        wait_ready: bool,
        wait_timeout_secs: u64,
    },
    SessionStart {
        repo_url: String,
        tenant: String,
        provider: String,
    },
}

pub fn plan(cli: CartonCli) -> AppResult<PlannedAction> {
    if cli.configtest {
        let role = match cli.command {
            Commands::ServeController => "controller".into(),
            Commands::ServeNode => "node".into(),
            Commands::ServeBinder => "binder".into(),
            _ => "unknown".into(),
        };
        return Ok(PlannedAction::ConfigTest { role });
    }

    match cli.command {
        Commands::ServeController => Ok(PlannedAction::ServeController),
        Commands::ServeNode => Ok(PlannedAction::ServeNode),
        Commands::ServeBinder => Ok(PlannedAction::ServeBinder),
        Commands::McpServe => Ok(PlannedAction::McpServe),
        Commands::ExportOpenapi => Ok(PlannedAction::ExportOpenapi),
        Commands::Deploy {
            provider,
            name,
            tenant,
            artifact_id,
            kernel_artifact_id,
            expose_port,
            wait_ready,
            wait_timeout_secs,
        } => Ok(PlannedAction::Deploy {
            provider,
            name,
            tenant,
            artifact_id,
            kernel_artifact_id,
            expose_port,
            wait_ready,
            wait_timeout_secs,
        }),
        Commands::Session(session) => match session {
            carton_cli::SessionCommands::Start {
                repo_url,
                tenant,
                provider,
            } => Ok(PlannedAction::SessionStart {
                repo_url,
                tenant,
                provider,
            }),
        },
    }
}
