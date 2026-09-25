//! `atch daemon` — start, stop and run the daemon.

use clap::Subcommand;

use crate::{
    cli::{self, CliError},
    paths::Paths,
};

/// The `atch daemon` subcommands.
#[derive(Subcommand, Debug)]
pub enum DaemonCommand {
    /// Provision an identity if needed, then start the daemon in the background.
    #[command(visible_alias = "s")]
    Start {
        /// Run in the foreground instead of detaching.
        #[arg(long, conflicts_with = "detach")]
        foreground: bool,
        /// Accepted for compatibility; the daemon is detached by default.
        #[arg(long)]
        detach: bool,
    },
    /// Stop the daemon.
    #[command(visible_alias = "kill")]
    Stop,
    /// Run the daemon in the foreground (for debugging).
    #[command(visible_alias = "r")]
    Run,
}

/// Runs one `atch daemon` subcommand.
pub async fn run(paths: &Paths, command: DaemonCommand, json: bool) -> Result<(), CliError> {
    match command {
        DaemonCommand::Start { foreground, .. } => cli::start::run(paths, foreground, json).await,
        DaemonCommand::Stop => cli::stop::run(paths, json).await,
        DaemonCommand::Run => cli::run::run(paths, json).await,
    }
}
