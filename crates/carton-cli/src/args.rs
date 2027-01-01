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
        /// Provider type (`provider.type`), e.g. `process-local` or `local-firecracker`.
        #[arg(long, default_value = "process-local")]
        provider: String,
        #[arg(long, default_value = "demo")]
        name: String,
        #[arg(long, default_value = "default")]
        tenant: String,
        /// Rootfs artifact id.
        #[arg(long, default_value = "art_demo")]
        artifact_id: String,
        /// Kernel artifact id (required by the controller for `local-firecracker`).
        #[arg(long, default_value = "")]
        kernel_artifact_id: String,
        #[arg(long, default_value_t = 8080)]
        expose_port: u16,
        /// Poll the instance until it is ready, failed, or stopped.
        #[arg(long)]
        wait_ready: bool,
        /// Bound for `--wait-ready` polling, in seconds.
        #[arg(long, default_value_t = 120)]
        wait_timeout_secs: u64,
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
        #[arg(long, default_value = "default")]
        tenant: String,
        /// Provider type (`provider.type`), e.g. `process-local` or `local-firecracker`.
        #[arg(long, default_value = "process-local")]
        provider: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum ServeRole {
    Controller,
    Node,
    Binder,
}
