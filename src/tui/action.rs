//! The reducer's vocabulary: [`Action`]s in, [`Effect`]s out.

use std::path::PathBuf;

use crate::ids::{MessageId, RoomId};
use crate::model::{Event, Invite, Member, MemberRef, Message, Room, Status};
use crate::rpc::{FileSaved, RoomCreated};

use super::input::Edit;

/// Input to the reducer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Edit the input line.
    Edit(Edit),
    /// Enter: send the input line, run a command, or close the popup.
    Submit,
    /// Focus the next room in the sidebar.
    NextRoom,
    /// Focus the previous room in the sidebar.
    PrevRoom,
    /// Scroll the history up (older).
    ScrollUp,
    /// Scroll the history down (newer).
    ScrollDown,
    /// Jump to the newest message and stay pinned there.
    ScrollBottom,
    /// Esc: close the popup, else clear the notice.
    Dismiss,
    /// Leave the TUI.
    Quit,
    /// Periodic clock tick.
    Tick {
        /// Current time, ms since the UNIX epoch.
        now_ms: u64,
    },
    /// The event stream is (re)connected; a fresh snapshot.
    Connected(Status),
    /// The event stream dropped; the worker retries.
    Disconnected(String),
    /// A periodic `status` result.
    Status(Status),
    /// A live event from the daemon.
    Event(Event),
    /// A `msg list` result.
    History {
        /// The room it was requested for.
        room: RoomId,
        /// The `before` cursor it was requested with.
        before: Option<MessageId>,
        /// The page (oldest first) or an error message.
        result: Result<Vec<Message>, String>,
    },
    /// A command finished.
    Done(Outcome),
    /// A command failed.
    Failed(String),
}

/// A successful command result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A message was sent.
    Sent(Message),
    /// A join finished (admitted).
    Joined(Room),
    /// A room was created.
    Created(RoomCreated),
    /// A fresh invite code.
    Invite(Invite),
    /// `room members` for the named room.
    Members(String, Vec<Member>),
    /// `room pending` for the named room.
    Pending(String, Vec<Member>),
    /// A member was admitted.
    Admitted(MemberRef),
    /// A member was removed.
    Removed(MemberRef),
    /// A file was saved.
    Saved(FileSaved),
}

/// An RPC the worker should run; its result comes back as an [`Action`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    /// Fetch `status` (identity, network, rooms).
    Refresh,
    /// Fetch a page of history (`msg list`; never marks anything read).
    LoadHistory {
        /// Room to load.
        room: RoomId,
        /// Only messages before this one.
        before: Option<MessageId>,
    },
    /// Send text.
    Send {
        /// Target room.
        room: RoomId,
        /// Message text.
        text: String,
    },
    /// Send a file (path relative to the TUI's working directory).
    SendFile {
        /// Target room.
        room: RoomId,
        /// File to send.
        path: PathBuf,
    },
    /// Join with an invite code.
    Join(String),
    /// Create a room.
    Create(String),
    /// Mint an invite code.
    Invite(RoomId),
    /// List members.
    Members(RoomId),
    /// List join requests.
    Pending(RoomId),
    /// Admit a member.
    Admit {
        /// Room.
        room: RoomId,
        /// Member name or id.
        member: String,
    },
    /// Remove a member.
    Remove {
        /// Room.
        room: RoomId,
        /// Member name or id.
        member: String,
    },
    /// Put text on the system clipboard (terminal OSC 52); handled by the UI, not an RPC.
    Copy(String),
    /// Fetch a received file from its sender.
    Save {
        /// Message id (prefix).
        message: String,
        /// Target file or directory (relative to the TUI's working directory).
        path: PathBuf,
    },
}
