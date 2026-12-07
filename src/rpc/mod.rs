//! The daemon's RPC protocol over its Unix socket.
//!
//! One request per connection, newline-delimited JSON:
//!
//! ```text
//! -> {"method":"send","params":{"room":"ops","text":"hi","file":null}}
//! <- {"ok":{...result...}}            or   {"error":{"kind":"not_found","message":"..."}}
//! ```
//!
//! `subscribe` is the exception: after `{"ok":null}` the daemon keeps writing one
//! [`crate::model::Event`] per line until the client disconnects.
//!
//! `recv` (unless `peek`) adds one step: after reading the answer the client sends
//! [`RECV_ACK`] on its own line. Only then do the returned messages stay marked read; if the
//! client hangs up or dies first, the daemon marks them unread again.
//!
//! Both sides only talk to a peer running as the same user (checked with `SO_PEERCRED`).
//!
//! Use [`Client`] rather than speaking the protocol by hand.

mod client;

use std::io;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::net::UnixStream;

use crate::ids::MessageId;
use crate::model::{FileInfo, Invite, Room};

pub use client::{Client, ClientError};

/// The line a client sends after reading a `recv` answer, confirming it received the messages.
pub const RECV_ACK: &str = "ack";

/// A request. Targets (`room`, `member`, `message`) are names or (prefixes of) hex ids.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "snake_case")]
pub enum Request {
    Status,
    Shutdown,
    /// Change our display name and re-announce it in every joined room.
    SetName {
        name: String,
    },
    RoomCreate {
        name: String,
    },
    RoomInvite {
        room: String,
        ttl_secs: u64,
        uses: u32,
    },
    /// Subscribe to the room in the code and wait (up to `timeout_ms`) to be admitted.
    RoomJoin {
        code: String,
        timeout_ms: Option<u64>,
    },
    RoomList,
    RoomMembers {
        room: String,
    },
    RoomPending {
        room: String,
    },
    RoomAdmit {
        room: String,
        member: String,
    },
    RoomRemove {
        room: String,
        member: String,
    },
    RoomLeave {
        room: String,
    },
    /// `file` must be an absolute path readable by the daemon.
    Send {
        room: String,
        text: Option<String>,
        file: Option<PathBuf>,
    },
    /// Unread messages from others, oldest arrival first, at most `limit`. With `wait`,
    /// blocks until at least one exists or `timeout_ms` passes (then fails with
    /// [`ErrorKind::Timeout`]). Unless `peek`, see [`RECV_ACK`].
    Recv {
        room: Option<String>,
        wait: bool,
        timeout_ms: Option<u64>,
        peek: bool,
        limit: Option<u32>,
    },
    /// Hands messages back: they become unread again (e.g. a client could not show them).
    MarkUnread {
        messages: Vec<MessageId>,
    },
    MsgList {
        room: String,
        limit: u32,
        before: Option<String>,
    },
    /// Decrypt a file to `out` (an absolute file path, or a directory to put it in). If its
    /// content is not here yet, fetch it first, waiting up to `timeout_ms`.
    FileSave {
        message: String,
        out: PathBuf,
        timeout_ms: Option<u64>,
    },
    Subscribe,
}

/// Result of [`Request::RoomCreate`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomCreated {
    pub room: Room,
    pub invite: Invite,
}

/// Result of [`Request::FileSave`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSaved {
    pub path: PathBuf,
    pub file: FileInfo,
}

/// One response line.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Response {
    Ok(serde_json::Value),
    Error(RpcError),
}

/// Error categories; each maps to a CLI exit code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// Malformed input (bad invite code, empty message, …).
    InvalidArgument,
    /// The target matches more than one thing.
    Ambiguous,
    NotFound,
    /// Not allowed: not the owner, not (yet) a member, ejected, …
    NotPermitted,
    /// A bounded wait expired.
    Timeout,
    /// A peer this needs cannot be reached (e.g. the sender of a file is offline).
    Unavailable,
    Internal,
}

/// An error reported by the daemon.
#[derive(Clone, Debug, PartialEq, Eq, Error, Serialize, Deserialize)]
#[error("{message}")]
pub struct RpcError {
    pub kind: ErrorKind,
    pub message: String,
}

impl RpcError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// Fails unless the process at the other end of `stream` runs as our user.
pub fn check_peer(stream: &UnixStream) -> io::Result<()> {
    let peer = stream.peer_cred()?.uid();
    let me = crate::home::current_uid();
    if peer == me {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("peer runs as uid {peer}, not {me}"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_have_a_stable_json_shape() {
        let json = serde_json::to_value(Request::RoomLeave { room: "ops".into() }).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"method": "room_leave", "params": {"room": "ops"}})
        );
        let json = serde_json::to_value(Request::Status).unwrap();
        assert_eq!(json, serde_json::json!({"method": "status"}));
    }

    #[tokio::test]
    async fn peers_of_the_same_user_are_accepted() {
        let (a, b) = UnixStream::pair().unwrap();
        check_peer(&a).unwrap();
        check_peer(&b).unwrap();
    }

    #[test]
    fn responses_have_a_stable_json_shape() {
        let ok = serde_json::to_value(Response::Ok(serde_json::json!(1))).unwrap();
        assert_eq!(ok, serde_json::json!({"ok": 1}));
        let err = serde_json::to_value(Response::Error(RpcError::new(ErrorKind::NotFound, "nope")))
            .unwrap();
        assert_eq!(
            err,
            serde_json::json!({"error": {"kind": "not_found", "message": "nope"}})
        );
    }
}
