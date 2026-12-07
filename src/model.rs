//! Domain types shared by the daemon, the RPC protocol and the CLI.
//!
//! These are the JSON shapes clients see, so field names are part of the public interface
//! (documented in `.agents/skills/atch/SKILL.md`). Timestamps are milliseconds since the UNIX
//! epoch.

use serde::{Deserialize, Serialize};

use crate::ids::{MemberId, MessageId, RoomId};

/// Longest room or display name, in characters.
pub const MAX_NAME_CHARS: usize = 48;

/// Names this long or longer that consist only of hex digits are refused: they could pass for
/// (a prefix of) someone else's id.
pub const MIN_ID_LIKE_CHARS: usize = 8;

/// Normalises a room or display name: trimmed, control characters removed, at most
/// [`MAX_NAME_CHARS`]. Returns `None` if nothing usable is left or if the result looks like a
/// hex id (see [`MIN_ID_LIKE_CHARS`]). Display names come from untrusted peers, so this also
/// keeps them from breaking line-oriented output or impersonating ids in targets.
pub fn clean_name(name: &str) -> Option<String> {
    let cleaned: String = name
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_NAME_CHARS)
        .collect();
    let cleaned = cleaned.trim();
    let id_like =
        cleaned.len() >= MIN_ID_LIKE_CHARS && cleaned.chars().all(|c| c.is_ascii_hexdigit());
    (!cleaned.is_empty() && !id_like).then(|| cleaned.to_owned())
}

/// Lifecycle of a room from this node's point of view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomState {
    /// Subscribed and waiting for the owner to admit us.
    Joining,
    /// A member: we read and send.
    Joined,
    /// The owner removed us; we can no longer read new messages.
    Ejected,
    /// We left (`room leave`); others stop encrypting to us.
    Left,
}

impl RoomState {
    /// Stable string used in the database and JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Joining => "joining",
            Self::Joined => "joined",
            Self::Ejected => "ejected",
            Self::Left => "left",
        }
    }

    /// Inverse of [`Self::as_str`].
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "joining" => Self::Joining,
            "joined" => Self::Joined,
            "ejected" => Self::Ejected,
            "left" => Self::Left,
            _ => return None,
        })
    }

    /// Whether the daemon keeps a live subscription for rooms in this state.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Joining | Self::Joined)
    }
}

/// A member's role in a room.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    /// Reads and sends.
    Member,
    /// The room's creator: also the only one who invites, admits and removes members.
    Owner,
}

impl Access {
    /// Stable string used in the database and JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Owner => "owner",
        }
    }

    /// Inverse of [`Self::as_str`].
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "member" => Self::Member,
            "owner" => Self::Owner,
            _ => return None,
        })
    }
}

/// A member's standing in a room.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    /// Knocked but has not been admitted (see `room pending`).
    Pending,
    /// Current member.
    Member,
    /// Was a member and has been removed by the owner.
    Removed,
    /// Was a member and left.
    Left,
}

impl MemberState {
    /// Stable string used in the database and JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Member => "member",
            Self::Removed => "removed",
            Self::Left => "left",
        }
    }

    /// Inverse of [`Self::as_str`].
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "pending" => Self::Pending,
            "member" => Self::Member,
            "removed" => Self::Removed,
            "left" => Self::Left,
            _ => return None,
        })
    }
}

/// A short reference to a room embedded in other objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomRef {
    pub id: RoomId,
    /// Local name (unique on this node; may differ from the inviter's name on collisions).
    pub name: String,
}

/// A room as listed by `room list`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Room {
    pub id: RoomId,
    pub name: String,
    pub state: RoomState,
    /// Our own role, while we are a member.
    pub access: Option<Access>,
    /// Number of current members (including us).
    pub members: u32,
    /// Unread messages from others.
    pub unread: u32,
}

impl Room {
    /// The short reference form.
    pub fn to_ref(&self) -> RoomRef {
        RoomRef {
            id: self.id,
            name: self.name.clone(),
        }
    }
}

/// A short reference to a member: the id is the truth, the name is a self-announced hint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRef {
    pub id: MemberId,
    pub name: Option<String>,
}

/// A member of a room as listed by `room members` / `room pending`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: MemberId,
    /// Self-announced display name; untrusted, may collide.
    pub name: Option<String>,
    pub state: MemberState,
    pub access: Option<Access>,
    /// Whether this is our own identity.
    pub me: bool,
}

/// Whether a file's content is here yet. A message offering a file is delivered at once; its
/// (encrypted) content is fetched from the sender separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileStatus {
    /// Offered, not fetched yet (larger files are only fetched by `file save`).
    Offered,
    /// Being fetched, or waiting to retry.
    Fetching,
    /// Here: `file save` works without the sender.
    Ready,
    /// The last attempt failed (typically: the sender is offline). It is retried a few times
    /// while the daemon runs, and again on `file save` or a daemon restart.
    Failed,
}

impl FileStatus {
    /// Stable string used in the database and JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offered => "offered",
            Self::Fetching => "fetching",
            Self::Ready => "ready",
            Self::Failed => "failed",
        }
    }

    /// Inverse of [`Self::as_str`].
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "offered" => Self::Offered,
            "fetching" => Self::Fetching,
            "ready" => Self::Ready,
            "failed" => Self::Failed,
            _ => return None,
        })
    }
}

/// Metadata of a file carried by a message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileInfo {
    /// File name as given by the sender (sanitised to a single path component).
    pub name: String,
    pub size: u64,
    pub status: FileStatus,
}

/// A delivered message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub id: MessageId,
    pub room: RoomRef,
    pub author: MemberRef,
    /// Whether we sent it.
    pub mine: bool,
    /// Sender's clock; not trustworthy for ordering.
    pub sent_at_ms: u64,
    /// Local arrival time.
    pub received_at_ms: u64,
    /// Message text (or file caption).
    pub text: Option<String>,
    pub file: Option<FileInfo>,
}

/// An invite code and its local admission policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invite {
    /// The pasteable `atch1…` code.
    pub code: String,
    pub room: RoomRef,
    pub expires_at_ms: u64,
    /// How many joiners this daemon will still auto-admit with it.
    pub uses: u32,
}

/// Something that happened, pushed to `subscribe` clients.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// A message was delivered (ours or someone else's).
    Message { message: Message },
    /// The status of a message's file changed; `message` is the whole updated message.
    FileUpdated { message: Message },
    /// We were admitted to a room we were joining.
    RoomJoined { room: RoomRef },
    /// The owner removed us from a room.
    RoomEjected { room: RoomRef },
    /// A room's member list or names changed.
    MembersChanged { room: RoomRef },
    /// Someone asked to join and was not auto-admitted.
    JoinRequest { room: RoomRef, member: MemberId },
}

/// Output of `status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub id: MemberId,
    pub name: String,
    pub home: String,
    pub daemon: DaemonStatus,
    pub rooms: Vec<Room>,
}

/// Daemon details reported by `status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus {
    pub running: bool,
    pub pid: Option<u32>,
    pub version: Option<String>,
    pub network: Option<NetworkStatus>,
}

/// Network configuration and observed connectivity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkStatus {
    pub relays: Vec<String>,
    pub mdns: bool,
    /// Distinct peers we completed a sync session with since the daemon started.
    pub peers_synced: u32,
    /// When the last sync session with any peer ended.
    pub last_sync_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_cleaned() {
        assert_eq!(clean_name("  ops  ").as_deref(), Some("ops"));
        assert_eq!(clean_name("a\nb\u{1b}[31m").as_deref(), Some("ab[31m"));
        assert_eq!(clean_name(" \t "), None);
        assert_eq!(clean_name(&"x".repeat(100)).unwrap().len(), MAX_NAME_CHARS);
    }

    #[test]
    fn id_like_names_are_refused() {
        assert_eq!(clean_name("deadbeef"), None);
        assert_eq!(clean_name(" DEADBEEF01 "), None);
        assert_eq!(clean_name(&"ab".repeat(32)), None);
        assert_eq!(
            clean_name("deadbee").as_deref(),
            Some("deadbee"),
            "too short to matter"
        );
        assert_eq!(clean_name("deadbeef-bot").as_deref(), Some("deadbeef-bot"));
        assert_eq!(clean_name("12345678 x").as_deref(), Some("12345678 x"));
    }

    #[test]
    fn states_round_trip_through_strings() {
        for state in [
            RoomState::Joining,
            RoomState::Joined,
            RoomState::Ejected,
            RoomState::Left,
        ] {
            assert_eq!(RoomState::parse(state.as_str()), Some(state));
        }
        for state in [
            MemberState::Pending,
            MemberState::Member,
            MemberState::Removed,
            MemberState::Left,
        ] {
            assert_eq!(MemberState::parse(state.as_str()), Some(state));
        }
        for access in [Access::Member, Access::Owner] {
            assert_eq!(Access::parse(access.as_str()), Some(access));
        }
        for status in [
            FileStatus::Offered,
            FileStatus::Fetching,
            FileStatus::Ready,
            FileStatus::Failed,
        ] {
            assert_eq!(FileStatus::parse(status.as_str()), Some(status));
        }
    }
}
