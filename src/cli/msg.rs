//! `atch msg` — send, broadcast, receive and list messages.

use clap::Subcommand;

use crate::{
    cli::{self, CliError, broadcast, list, recv, send},
    model::PeerFormat,
    paths::Paths,
};

/// The `atch msg` subcommands.
#[derive(Subcommand, Debug)]
pub enum MsgCommand {
    /// Send to a room, alias or ad-hoc ticket.
    #[command(visible_alias = "s")]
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
    #[command(visible_alias = "b")]
    Broadcast {
        /// Attach a binary file instead of sending text.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
        /// The message body; read from stdin when omitted and stdin is piped.
        text: Vec<String>,
    },
    /// Drain unread messages, wait for one, or follow the stream.
    #[command(visible_alias = "r")]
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
    /// List recent messages without consuming them.
    ///
    /// Unlike `recv`, this never advances a read cursor, so the same messages
    /// are still unread.
    #[command(visible_alias = "ls", alias = "l", alias = "history")]
    List {
        /// Restrict to a room.
        #[arg(long)]
        room: Option<String>,
        /// Restrict to a DM with the peer behind this alias.
        #[arg(long)]
        dm: Option<String>,
        /// How many of the newest messages to return.
        #[arg(long, default_value_t = list::DEFAULT_LIMIT)]
        limit: u32,
        /// Return only messages that are still unread.
        #[arg(long)]
        unread: bool,
    },
}

/// Runs one `atch msg` subcommand.
pub async fn run(
    paths: &Paths,
    command: MsgCommand,
    json: bool,
    format: PeerFormat,
) -> Result<(), CliError> {
    match command {
        MsgCommand::Send { target, file, text } => send::run(paths, target, text, file, json).await,
        MsgCommand::Broadcast { file, text } => broadcast::run(paths, text, file, json).await,
        MsgCommand::Recv {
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
            recv::run(
                paths,
                recv::RecvOptions {
                    wait,
                    no_wait,
                    follow,
                    timeout,
                    room,
                    dm,
                    json,
                    format,
                },
            )
            .await
        }
        MsgCommand::List {
            room,
            dm,
            limit,
            unread,
        } => {
            list::run(
                paths,
                list::ListOptions {
                    room,
                    dm,
                    limit,
                    unread,
                    json,
                    format,
                },
            )
            .await
        }
    }
}
