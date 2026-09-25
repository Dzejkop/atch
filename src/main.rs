//! `atch` — clap dispatch only.
//!
//! Every command is implemented in [`atch::cli`]; this file parses the arguments,
//! resolves the [`Paths`] the command will run against, and maps the resulting
//! error to the process exit code.

use std::{path::PathBuf, process::ExitCode};

use atch::{
    cli::{self, CliError},
    model::PeerFormat,
    paths::Paths,
};
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "atch", version, about = "agent messaging over iroh")]
struct Cli {
    /// Emit machine-readable JSON on stdout (also enabled by `ATCH_JSON`).
    #[arg(long, global = true, env = "ATCH_JSON")]
    json: bool,
    /// How peers are shown: `alias` (alias, else a unique id prefix), `short`, `full`.
    #[arg(
        long,
        global = true,
        value_name = "MODE",
        env = "ATCH_PEER_FORMAT",
        default_value = "alias"
    )]
    peer_format: String,
    /// Use this data directory instead of the platform default.
    ///
    /// A data directory is one daemon instance, so distinct directories let
    /// several daemons run side by side. Overrides `ATCH_DATA_DIR`.
    #[arg(long, global = true, value_name = "DIR")]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Create the identity and database, then print the ticket.
    #[command(visible_alias = "i")]
    Init {
        /// A display name for this identity.
        #[arg(long)]
        name: Option<String>,
    },
    /// Show identity, ticket, peer count and daemon state.
    #[command(visible_alias = "s", alias = "st")]
    Status,
    /// Trust peers by ticket, rename them, and list the trusted ones.
    #[command(visible_alias = "p")]
    Peer {
        #[command(subcommand)]
        command: cli::peer::PeerCommand,
    },
    /// Send, broadcast, receive and list messages.
    #[command(visible_alias = "m")]
    Msg {
        #[command(subcommand)]
        command: cli::msg::MsgCommand,
    },
    /// Start, stop and run the daemon.
    #[command(visible_alias = "d")]
    Daemon {
        #[command(subcommand)]
        command: cli::daemon::DaemonCommand,
    },
    /// Create, list, invite, join, show or leave rooms.
    #[command(visible_alias = "r")]
    Room {
        #[command(subcommand)]
        command: cli::room::RoomCommand,
    },
    /// Browse unread conversations in a terminal interface.
    #[command(visible_alias = "t")]
    Tui,
    /// Serve the conversation viewer on a loopback HTTP address.
    #[command(visible_alias = "w")]
    Web {
        /// Address for the local viewer.
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: std::net::SocketAddr,
    },
    /// Internal: the detached child spawned by `atch daemon start`.
    #[command(name = "__daemon", hide = true)]
    DaemonChild,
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
    let peer_format =
        PeerFormat::parse(&cli.peer_format).map_err(|error| CliError::Usage(error.to_string()))?;
    let paths = match &cli.data_dir {
        Some(dir) => Paths::with_data_dir(dir)?,
        None => Paths::resolve()?,
    };
    match cli.command {
        Command::Init { name } => cli::init::run(&paths, name, json).await,
        Command::Status => cli::status::run(&paths, json).await,
        Command::Peer { command } => cli::peer::run(&paths, command, json, peer_format).await,
        Command::Msg { command } => cli::msg::run(&paths, command, json, peer_format).await,
        Command::Daemon { command } => cli::daemon::run(&paths, command, json).await,
        Command::Room { command } => cli::room::run(&paths, command, json).await,
        Command::Tui => cli::tui::run(&paths, peer_format).await,
        Command::Web { bind } => cli::web::run(&paths, bind, peer_format).await,
        Command::DaemonChild => cli::run::run_daemon(&paths, json).await,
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
    use atch::cli::{daemon::DaemonCommand, msg::MsgCommand};

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).expect("the arguments parse")
    }

    #[test]
    fn a_trailing_global_json_flag_stays_out_of_the_body() {
        let cli = parse(&["atch", "msg", "send", "@bob", "hi", "there", "--json"]);
        assert!(cli.json);
        match cli.command {
            Command::Msg {
                command: MsgCommand::Send { target, text, .. },
            } => {
                assert_eq!(target, "@bob");
                assert_eq!(text, ["hi", "there"], "the flag must not become body text");
            }
            other => panic!("expected send, got {other:?}"),
        }
    }

    #[test]
    fn a_global_json_flag_works_in_any_position() {
        let leading = parse(&["atch", "--json", "msg", "broadcast", "hi"]);
        assert!(leading.json);
        let trailing = parse(&["atch", "msg", "broadcast", "hi", "--json"]);
        assert!(trailing.json);
        for cli in [leading, trailing] {
            match cli.command {
                Command::Msg {
                    command: MsgCommand::Broadcast { text, .. },
                } => assert_eq!(text, ["hi"]),
                other => panic!("expected broadcast, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_group_short_name_is_an_alias() {
        let peer = parse(&["atch", "p", "list"]);
        assert!(matches!(peer.command, Command::Peer { .. }));
        let msg = parse(&["atch", "m", "l"]);
        assert!(matches!(msg.command, Command::Msg { .. }));
        let daemon = parse(&["atch", "d", "r"]);
        assert!(matches!(daemon.command, Command::Daemon { .. }));
        let room = parse(&["atch", "r", "ls"]);
        assert!(matches!(room.command, Command::Room { .. }));
    }

    #[test]
    fn a_data_dir_flag_is_global_and_parsed_anywhere() {
        let leading = parse(&["atch", "--data-dir", "/tmp/atch-a", "status"]);
        assert_eq!(
            leading.data_dir.as_deref(),
            Some(std::path::Path::new("/tmp/atch-a"))
        );
        let trailing = parse(&["atch", "status", "--data-dir", "/tmp/atch-b"]);
        assert_eq!(
            trailing.data_dir.as_deref(),
            Some(std::path::Path::new("/tmp/atch-b"))
        );
    }

    #[test]
    fn start_accepts_detach_but_not_with_foreground() {
        let cli = parse(&["atch", "daemon", "start", "--detach"]);
        assert!(matches!(
            cli.command,
            Command::Daemon {
                command: DaemonCommand::Start { detach: true, .. },
            }
        ));
        let error = Cli::try_parse_from(["atch", "daemon", "start", "--foreground", "--detach"])
            .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn wait_and_no_wait_conflict() {
        assert!(matches!(
            parse(&["atch", "msg", "recv", "--wait"]).command,
            Command::Msg {
                command: MsgCommand::Recv { wait: true, .. },
            }
        ));
        let error =
            Cli::try_parse_from(["atch", "msg", "recv", "--wait", "--no-wait"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }
}
