use carton_cli::{CartonCli, Commands};
use carton_core::AppResult;

#[derive(Debug)]
pub enum PlannedAction {
    ConfigTest { role: String },
    ServeController,
    ServeNode,
    ServeBinder,
    McpServe,
    ExportOpenapi,
    Deploy { provider: Option<String> },
    SessionStart { repo_url: String },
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
        Commands::Deploy { provider } => Ok(PlannedAction::Deploy { provider }),
        Commands::Session(session) => match session {
            carton_cli::SessionCommands::Start { repo_url } => {
                Ok(PlannedAction::SessionStart { repo_url })
            }
        },
    }
}
