//! Conversions between atch ids and p2panda types.

use p2panda::{Topic, VerifyingKey};

use crate::ids::{InviteId, MemberId, RoomId};
use crate::node::NodeError;

/// Domain separation for deriving a room's topic from its id (BLAKE3 `derive_key`).
const ROOM_TOPIC_CONTEXT: &str = "atch 2026-12 room topic v1";

pub fn member_from_key(key: VerifyingKey) -> MemberId {
    MemberId::from_bytes(*key.as_bytes())
}

pub fn key_from_member(id: MemberId) -> Result<VerifyingKey, NodeError> {
    VerifyingKey::from_bytes(id.as_bytes()).map_err(|_| NodeError::InvalidMember(id))
}

/// The topic a room's operations are published and synced on.
pub fn room_topic(room: RoomId) -> Topic {
    Topic::from(blake3::derive_key(ROOM_TOPIC_CONTEXT, room.as_bytes()))
}

/// The topic knocks on an invite are published on (the invite id is already derived from its
/// secret, see [`crate::invite::InviteSecret::id`]).
pub fn knock_topic(invite: InviteId) -> Topic {
    Topic::from(*invite.as_bytes())
}
