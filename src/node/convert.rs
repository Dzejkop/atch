//! Conversions between atch ids and p2panda types.

use p2panda::{AccessLevel, Hash, VerifyingKey};

use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::Access;
use crate::node::NodeError;

pub fn room_from_space(id: Hash) -> RoomId {
    RoomId::from_bytes(*id.as_bytes())
}

pub fn space_from_room(id: RoomId) -> Hash {
    Hash::from(*id.as_bytes())
}

pub fn member_from_key(key: VerifyingKey) -> MemberId {
    MemberId::from_bytes(*key.as_bytes())
}

pub fn key_from_member(id: MemberId) -> Result<VerifyingKey, NodeError> {
    VerifyingKey::from_bytes(id.as_bytes()).map_err(|_| NodeError::InvalidMember(id))
}

pub fn message_from_hash(hash: Hash) -> MessageId {
    MessageId::from_bytes(*hash.as_bytes())
}

pub fn access_from_level(level: AccessLevel) -> Access {
    match level {
        AccessLevel::Pull => Access::Pull,
        AccessLevel::Read => Access::Read,
        AccessLevel::Write => Access::Write,
        AccessLevel::Manage => Access::Manage,
    }
}
