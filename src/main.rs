//! `ach` — clap dispatch only.
//!
//! Every command is implemented in [`ach::cli`]; this file parses the arguments
//! and maps the resulting error to the process exit code.

use std::process::ExitCode;

use ach::cli::{self, CliError};
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "ach", version, about = "agent messaging over iroh")]
struct Cli {
    /// Emit machine-readable JSON on stdout.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Create the identity and database, then print the ticket.
    Init {
        /// A display name for this identity.
        #[arg(long)]
        name: Option<String>,
    },
    /// Provision an identity if needed, then start the daemon.
    Start {
        /// Run in the foreground instead of daemonizing.
        #[arg(long, conflicts_with = "detach")]
        foreground: bool,
        /// Accepted for compatibility; the daemon is detached by default.
        #[arg(long)]
        detach: bool,
    },
    /// Stop the daemon.
    Stop,
    /// Run the daemon in the foreground (for debugging).
    Run,
    /// Show identity, ticket, peer count and daemon state.
    Status,
    /// Trust a peer by ticket, optionally assigning an alias.
    Accept {
        /// The peer's endpoint ticket.
        ticket: String,
        /// A local alias for the peer.
        alias: Option<String>,
    },
    /// List trusted peers.
    Peers,
    /// Create, list, invite, join, show or leave rooms.
    Room {
        #[command(subcommand)]
        command: cli::room::RoomCommand,
    },
    /// Send to a room, alias or ad-hoc ticket.
    Send {
        /// `#room`, `room`, `@alias` or an endpoint ticket.
        target: String,
        /// Attach a binary file instead of sending text.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
        /// The message body; read from stdin when omitted and stdin is piped.
        text: Vec<String>,
    },
    /// DM every trusted peer.
    Broadcast {
        /// Attach a binary file instead of sending text.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
        /// The message body; read from stdin when omitted and stdin is piped.
        text: Vec<String>,
    },
    /// Drain unread messages, wait for one, or follow the stream.
    Recv {
        /// Wait for a message when the backlog is empty (the default).
        #[arg(long, conflicts_with = "no_wait")]
        wait: bool,
        /// Return immediately instead of waiting.
        #[arg(long)]
        no_wait: bool,
        /// Stream every message as NDJSON until interrupted.
        #[arg(long)]
        follow: bool,
        /// Bound the wait, e.g. `500ms`, `5s`, `2m`.
        #[arg(long)]
        timeout: Option<String>,
        /// Restrict to a room.
        #[arg(long)]
        room: Option<String>,
        /// Restrict to a DM with the peer behind this alias.
        #[arg(long)]
        dm: Option<String>,
    },
    /// Browse unread conversations in a terminal interface.
    Tui,
    /// Serve the conversation viewer on a loopback HTTP address.
    Web {
        /// Address for the local viewer.
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: std::net::SocketAddr,
    },
    /// Internal: the detached child spawned by `ach start`.
    #[command(name = "__daemon", hide = true)]
    Daemon,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let json = cli.json;
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report(&error, json);
            ExitCode::from(error.exit_code() as u8)
        }
    }
}

async fn run(cli: Cli) -> Result<(), CliError> {
    let json = cli.json;
    match cli.command {
        Command::Init { name } => cli::init::run(name, json).await,
        Command::Start { foreground, .. } => cli::start::run(foreground, json).await,
        Command::Stop => cli::stop::run(json).await,
        Command::Run => cli::run::run(json).await,
        Command::Status => cli::status::run(json).await,
        Command::Accept { ticket, alias } => cli::accept::run(ticket, alias, json).await,
        Command::Peers => cli::peers::run(json).await,
        Command::Room { command } => cli::room::run(command, json).await,
        Command::Send { target, file, text } => cli::send::run(target, text, file, json).await,
        Command::Broadcast { file, text } => cli::broadcast::run(text, file, json).await,
        Command::Tui => cli::tui::run().await,
        Command::Web { bind } => cli::web::run(bind).await,
        Command::Recv {
            wait,
            no_wait,
            follow,
            timeout,
            room,
            dm,
        } => {
            let timeout = match timeout {
                Some(raw) => Some(cli::parse_duration(&raw).map_err(CliError::Usage)?),
                None => None,
            };
            cli::recv::run(cli::recv::RecvOptions {
                wait,
                no_wait,
                follow,
                timeout,
                room,
                dm,
                json,
            })
            .await
        }
        Command::Daemon => cli::run::run_daemon(json).await,
    }
}

/// Errors always go to stderr, keeping stdout to the result payload.
fn report(error: &CliError, json: bool) {
    if json {
        eprintln!("{}", error.to_json());
    } else {
        eprintln!("error: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("the arguments parse")
    }

    #[test]
    fn a_trailing_global_json_flag_stays_out_of_the_body() {
        let cli = parse(&["ach", "send", "@bob", "hi", "there", "--json"]);
        assert!(cli.json);
        match cli.command {
            Command::Send { target, text, .. } => {
                assert_eq!(target, "@bob");
                assert_eq!(text, ["hi", "there"], "the flag must not become body text");
            }
            other => panic!("expected send, got {other:?}"),
        }
    }

    #[test]
    fn a_global_json_flag_works_in_any_position() {
        let leading = parse(&["ach", "--json", "broadcast", "hi"]);
        assert!(leading.json);
        let trailing = parse(&["ach", "broadcast", "hi", "--json"]);
        assert!(trailing.json);
        for cli in [leading, trailing] {
            match cli.command {
                Command::Broadcast { text, .. } => assert_eq!(text, ["hi"]),
                other => panic!("expected broadcast, got {other:?}"),
            }
        }
    }

    #[test]
    fn start_accepts_detach_but_not_with_foreground() {
        let cli = parse(&["ach", "start", "--detach"]);
        assert!(matches!(cli.command, Command::Start { detach: true, .. }));
        let error = Cli::try_parse_from(["ach", "start", "--foreground", "--detach"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn wait_and_no_wait_conflict() {
        assert!(matches!(
            parse(&["ach", "recv", "--wait"]).command,
            Command::Recv { wait: true, .. }
        ));
        let error = Cli::try_parse_from(["ach", "recv", "--wait", "--no-wait"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }
}
