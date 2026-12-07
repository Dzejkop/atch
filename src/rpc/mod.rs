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
//! Use [`Client`] rather than speaking the protocol by hand.

mod client;

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::model::{FileInfo, Invite, Room};

pub use client::{Client, ClientError};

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
    /// Unread messages from others. With `wait`, blocks until at least one exists or
    /// `timeout_ms` passes (then fails with [`ErrorKind::Timeout`]).
    Recv {
        room: Option<String>,
        wait: bool,
        timeout_ms: Option<u64>,
        peek: bool,
    },
    MsgList {
        room: String,
        limit: u32,
        before: Option<String>,
    },
    /// Copy a received file to `out` (an absolute file path, or a directory to put it in).
    FileSave {
        message: String,
        out: PathBuf,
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
    /// Not allowed: not a manager, not (yet) a member, ejected, …
    NotPermitted,
    /// A bounded wait expired.
    Timeout,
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
