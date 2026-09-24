//! Rendering: human text, `--json` payloads and spinner helpers.
//!
//! `--json` writes exactly one result object per line to stdout. Everything a
//! human reads — spinners, progress, error text — is on stderr, so a caller can
//! pipe stdout into `jq` without noise. Spinners are cleared before any human
//! output is printed.

use std::time::Duration;

use indicatif::{ProgressBar, ProgressStyle};
use serde::Serialize;

use crate::{
    attachment::Attachment,
    cli::CliError,
    model::{Message, MessageKind, Peer},
};

/// Starts a spinner that draws to stderr (indicatif's default target).
pub fn spinner(message: impl Into<String>) -> ProgressBar {
    let bar = ProgressBar::new_spinner();
    bar.set_style(
        ProgressStyle::with_template("{spinner} {msg}")
            .unwrap_or_else(|_| ProgressStyle::default_spinner()),
    );
    bar.set_message(message.into());
    bar.enable_steady_tick(Duration::from_millis(100));
    bar
}

/// Prints one JSON value on its own line.
pub fn print_json<T: Serialize>(value: &T) -> Result<(), CliError> {
    let line = serde_json::to_string(value)
        .map_err(|error| CliError::message(format!("could not encode JSON: {error}")))?;
    println!("{line}");
    Ok(())
}

/// A one-line human rendering of a peer.
pub fn peer_line(peer: &Peer) -> String {
    let alias = peer
        .alias
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "(no alias)".to_owned());
    let seen = peer
        .last_seen_at
        .map(|ts| ts.to_rfc3339())
        .unwrap_or_else(|| "never".to_owned());
    format!("{}  {}  last seen {}", peer.id, alias, seen)
}

/// A one-line human rendering of a message.
pub fn message_line(message: &Message) -> String {
    let body = match message.kind {
        MessageKind::File => serde_json::from_str::<Attachment>(&message.body)
            .map(|attachment| {
                format!(
                    "[file: {}] ({} bytes, {})",
                    attachment.name,
                    attachment.decode().map_or(0, |bytes| bytes.len()),
                    message.blob_hash.as_deref().unwrap_or("unhashed")
                )
            })
            .unwrap_or_else(|_| "[invalid file attachment]".to_owned()),
        MessageKind::Text | MessageKind::RoomInvite | MessageKind::PeerAccept => {
            message.body.clone()
        }
    };
    format!(
        "[{}] {}: {}",
        message.ts.to_rfc3339(),
        message.sender_id,
        body
    )
}
