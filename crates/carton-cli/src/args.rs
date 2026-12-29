use clap::{Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(name = "carton", version, about = "Carton microVM control plane")]
pub struct CartonCli {
    #[arg(long, global = true)]
    pub config_path: Option<String>,

    #[arg(long, global = true)]
    pub configtest: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    ServeController,
    ServeNode,
    ServeBinder,
    McpServe,
    Deploy {
        #[arg(long)]
        provider: Option<String>,
    },
    ExportOpenapi,
    #[command(subcommand)]
    Session(SessionCommands),
}

#[derive(Debug, Subcommand)]
pub enum SessionCommands {
    Start {
        #[arg(long)]
        repo_url: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ServeRole {
    Controller,
    Node,
    Binder,
}
