//! Rendering results: one JSON document per result with `--json`, terse text otherwise.
//! Only results go to stdout; diagnostics go to stderr.

use std::io::{self, Write};

use serde::Serialize;

use super::{CliError, Exit};
use crate::model::{Member, Message, Room, Status};

/// Where and how results are printed.
#[derive(Clone, Copy)]
pub struct Output {
    pub json: bool,
}

impl Output {
    /// Prints `value` as one JSON line, or as `human(value)` text. Fails if stdout does
    /// (e.g. a closed pipe), so callers know the result was not delivered.
    pub fn emit<T: Serialize>(
        &self,
        value: &T,
        human: impl FnOnce(&T) -> String,
    ) -> io::Result<()> {
        let text = if self.json {
            serde_json::to_string(value).map_err(io::Error::other)?
        } else {
            human(value)
        };
        let mut stdout = io::stdout().lock();
        if !text.is_empty() {
            writeln!(stdout, "{text}")?;
        }
        stdout.flush()
    }

    /// [`Self::emit`] for results that can simply fail the command.
    pub fn show<T: Serialize>(
        &self,
        value: &T,
        human: impl FnOnce(&T) -> String,
    ) -> Result<(), CliError> {
        self.emit(value, human).map_err(stdout_error)
    }
}

/// A failed write to stdout.
pub fn stdout_error(err: io::Error) -> CliError {
    CliError::new(Exit::Error, format!("cannot write to stdout: {err}"))
}

pub fn room_line(room: &Room) -> String {
    let access = room.access.map(|a| a.as_str()).unwrap_or("-");
    format!(
        "{}\t{}\t{}\t{access}\t{} members\t{} unread",
        room.name,
        room.id,
        room.state.as_str(),
        room.members,
        room.unread
    )
}

pub fn rooms(rooms: &[Room]) -> String {
    rooms.iter().map(room_line).collect::<Vec<_>>().join("\n")
}

pub fn members(members: &[Member]) -> String {
    members
        .iter()
        .map(|m| {
            format!(
                "{}\t{}\t{}\t{}{}",
                m.name.as_deref().unwrap_or("-"),
                m.id,
                m.state.as_str(),
                m.access.map(|a| a.as_str()).unwrap_or("-"),
                if m.me { "\t(you)" } else { "" }
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn message_line(message: &Message) -> String {
    let author = match &message.author.name {
        Some(name) => format!("{name} ({})", message.author.id.short()),
        None => message.author.id.short(),
    };
    let mut body = String::new();
    if let Some(file) = &message.file {
        body.push_str(&format!(
            "[file {} {} bytes, {}] ",
            file.name,
            file.size,
            file.status.as_str()
        ));
    }
    if let Some(text) = &message.text {
        body.push_str(text);
    }
    format!(
        "{} [{}] {author}: {}",
        message.id.short(),
        message.room.name,
        body.trim_end()
    )
}

pub fn messages(messages: &[Message]) -> String {
    messages
        .iter()
        .map(message_line)
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn status(status: &Status) -> String {
    let daemon = &status.daemon;
    let mut lines = vec![
        format!("id:      {}", status.id),
        format!("name:    {}", status.name),
        format!("home:    {}", status.home),
    ];
    match (&daemon.pid, &daemon.version) {
        (Some(pid), Some(version)) if daemon.running => {
            lines.push(format!("daemon:  running (pid {pid}, v{version})"));
        }
        _ => lines.push("daemon:  stopped".into()),
    }
    if let Some(network) = &daemon.network {
        let relays = if network.relays.is_empty() {
            "none".to_owned()
        } else {
            network.relays.join(",")
        };
        lines.push(format!(
            "network: relays={relays} mdns={} peers_synced={}",
            if network.mdns { "on" } else { "off" },
            network.peers_synced
        ));
    }
    for room in &status.rooms {
        lines.push(format!("room:    {}", room_line(room)));
    }
    lines.join("\n")
}
