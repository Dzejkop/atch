//! `atch msg list` — read recent messages without consuming them.

use crate::{
    cli::{CliError, connect_to, recv},
    ipc::{HistoryParams, Method, RecvResult},
    model::PeerFormat,
    paths::Paths,
};

/// The newest messages `list` returns when `--limit` is not given.
pub const DEFAULT_LIMIT: u32 = 50;

/// The `atch msg list` flags.
#[derive(Debug, Clone)]
pub struct ListOptions {
    /// Restrict to a room.
    pub room: Option<String>,
    /// Restrict to a DM with the peer behind this alias.
    pub dm: Option<String>,
    /// How many of the newest messages to return.
    pub limit: u32,
    /// Return only messages that are still unread.
    pub unread: bool,
    /// Emit JSON.
    pub json: bool,
    /// How peers are labelled.
    pub format: PeerFormat,
}

/// Lists messages, oldest first, leaving every read cursor untouched.
pub async fn run(paths: &Paths, options: ListOptions) -> Result<(), CliError> {
    let mut client = connect_to(paths).await?;
    let params = HistoryParams {
        room: recv::parse_room(options.room)?,
        dm: recv::parse_alias(options.dm)?,
        limit: Some(options.limit),
        unread: options.unread,
    };
    let result: RecvResult = client.call(Method::History, params).await?;
    let peers = recv::known_peers(&mut client).await?;
    recv::print_messages(&result.messages, &peers, options.format, options.json)
}
