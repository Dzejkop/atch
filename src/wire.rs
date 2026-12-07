//! What atch puts on the network.
//!
//! A room is an append-only log per author on one p2panda topic. Every operation in it carries
//! one [`RoomOp`]: plaintext membership changes (signed by p2panda's operation signature, valid
//! only as [`crate::membership`] says) and [`Envelope`]s, atch's own end-to-end encrypted
//! messages (see [`crate::crypto`]). Inside an envelope is one [`Wire`] value, CBOR-encoded.
//! This is atch's application protocol, kept separate from p2panda types so it can be reasoned
//! about (and versioned) on its own.
//!
//! Files are sent as a [`Wire::FileStart`] followed by [`Wire::FileChunk`]s that reference the
//! start's envelope id; see [`crate::files`] for the chunking rules. Keeping file content inside
//! the room means files get the same end-to-end encryption and offline catch-up as text.
//!
//! [`Knock`] is the only thing atch publishes outside a room: on an invite's knock topic.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_bytes::{ByteArray, ByteBuf};
use thiserror::Error;

/// One operation in a room's log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoomOp {
    /// The owner's first operation: the room exists and the owner is its first member.
    Create { keys: MemberKeys },
    /// The owner admits `member`, asserting its encryption keys (taken from its signed knock).
    Add {
        member: ByteArray<32>,
        keys: MemberKeys,
    },
    /// The owner removes `member`.
    Remove { member: ByteArray<32> },
    /// The author leaves the room.
    Leave,
    /// An end-to-end encrypted application message.
    Message(Envelope),
}

/// A member's public Olm keys: its long-term Curve25519 identity key and the fallback key others
/// use to start sessions with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MemberKeys {
    pub identity: ByteArray<32>,
    pub fallback: ByteArray<32>,
}

/// An encrypted message: the body is encrypted once under a fresh content key, which is wrapped
/// for each recipient through the pairwise Olm session between the author and that recipient.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Chosen at random by the author; [`crate::ids::MessageId::derive`] turns it into the
    /// message id.
    pub id: ByteArray<32>,
    /// `None` for a "nudge", which only moves the recipients' Olm sessions along.
    pub body: Option<Sealed>,
    pub recipients: Vec<Wrapped>,
}

/// A body encrypted with XChaCha20-Poly1305 under the envelope's content key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sealed {
    pub nonce: ByteArray<24>,
    pub ciphertext: ByteBuf,
}

/// The content key, Olm-encrypted for one recipient.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wrapped {
    pub member: ByteArray<32>,
    /// Olm message type (0: pre-key, 1: normal).
    pub kind: u8,
    pub ciphertext: ByteBuf,
}

/// One application message in a room (the plaintext of an [`Envelope`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Wire {
    /// The author announces its display name. Names are hints, never identity.
    Profile { name: String },
    /// A text message.
    Text { body: String },
    /// First part of a file: metadata plus the first chunk of content.
    FileStart {
        name: String,
        size: u64,
        blake3: ByteArray<32>,
        chunks: u32,
        caption: Option<String>,
        data: ByteBuf,
    },
    /// A further chunk of the file whose start had envelope id `file`.
    FileChunk {
        file: ByteArray<32>,
        index: u32,
        data: ByteBuf,
    },
}

/// Published (signed, unencrypted) on an invite's knock topic by someone who holds the invite
/// code and wants to be admitted. The operation's author is who gets admitted, with `keys`;
/// `room` only guards against a knock meant for another room.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Knock {
    pub room: ByteArray<32>,
    pub keys: MemberKeys,
}

/// A value could not be encoded or decoded.
#[derive(Debug, Error)]
#[error("cbor: {0}")]
pub struct WireError(String);

/// Encodes a value as CBOR (the same encoding p2panda uses for operation bodies).
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, WireError> {
    cbor_core::Value::serialized(value)
        .map(|value| value.encode())
        .map_err(|err| WireError(err.to_string()))
}

/// Decodes a CBOR value produced by [`encode`].
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, WireError> {
    let value = cbor_core::Value::decode(bytes).map_err(|err| WireError(err.to_string()))?;
    value
        .deserialized()
        .map_err(|err| WireError(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cbor_round_trip() {
        let wire = Wire::FileChunk {
            file: ByteArray::new([3; 32]),
            index: 2,
            data: ByteBuf::from(vec![1, 2, 3]),
        };
        let bytes = encode(&wire).unwrap();
        assert_eq!(decode::<Wire>(&bytes).unwrap(), wire);
        assert!(decode::<Wire>(&bytes[..bytes.len() - 1]).is_err());
    }
}
