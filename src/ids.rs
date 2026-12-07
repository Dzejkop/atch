//! Identifiers for atch's domain objects.
//!
//! All are 32-byte values rendered as lowercase hex. They are deliberately atch's own
//! types (not p2panda's) so the RPC surface, the database and the CLI never depend on the
//! networking library; conversion happens only inside [`crate::node`].

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// A hex string could not be parsed into a 32-byte identifier.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("expected 64 hex characters, got `{0}`")]
pub struct ParseIdError(pub String);

macro_rules! id_type {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name([u8; 32]);

        impl $name {
            /// Wraps raw bytes.
            pub const fn from_bytes(bytes: [u8; 32]) -> Self {
                Self(bytes)
            }

            /// The raw bytes.
            pub const fn as_bytes(&self) -> &[u8; 32] {
                &self.0
            }

            /// Full lowercase hex form (64 characters).
            pub fn to_hex(&self) -> String {
                data_encoding::HEXLOWER.encode(&self.0)
            }

            /// First 8 hex characters, for human-facing output only.
            pub fn short(&self) -> String {
                let mut hex = self.to_hex();
                hex.truncate(8);
                hex
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.to_hex())
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.short())
            }
        }

        impl FromStr for $name {
            type Err = ParseIdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let bytes = data_encoding::HEXLOWER_PERMISSIVE
                    .decode(s.as_bytes())
                    .ok()
                    .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                    .ok_or_else(|| ParseIdError(s.to_owned()))?;
                Ok(Self(bytes))
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.to_hex())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let s = String::deserialize(deserializer)?;
                s.parse().map_err(serde::de::Error::custom)
            }
        }
    };
}

id_type!(
    /// A room; derived from its owner and a random nonce ([`RoomId::derive`]), so a room id
    /// commits to exactly one owner.
    RoomId
);
id_type!(
    /// A participant; equal to its node's public signing key. One per data dir.
    MemberId
);
id_type!(
    /// A message; derived from its room, its author and the random id the author put in the
    /// envelope ([`MessageId::derive`]), so no member can claim another member's message id.
    MessageId
);
id_type!(
    /// An invite; equal to the topic its knocks are published on, which is derived from the
    /// invite's secret (see [`crate::invite::InviteSecret`]).
    InviteId
);
id_type!(
    /// A file's encrypted content in the blob store: the BLAKE3 hash of the ciphertext (see
    /// [`crate::blobs`]).
    BlobId
);

/// Domain separation for [`RoomId::derive`] (BLAKE3 `derive_key`).
const ROOM_ID_CONTEXT: &str = "atch 2026-12 room id v1";

/// Domain separation for [`MessageId::derive`] (BLAKE3 `derive_key`).
const MESSAGE_ID_CONTEXT: &str = "atch 2026-12 message id v1";

impl RoomId {
    /// The id of the room `owner` created with `nonce`.
    pub fn derive(owner: MemberId, nonce: &[u8; 32]) -> Self {
        let mut input = [0; 64];
        input[..32].copy_from_slice(owner.as_bytes());
        input[32..].copy_from_slice(nonce);
        Self(blake3::derive_key(ROOM_ID_CONTEXT, &input))
    }
}

impl MessageId {
    /// The id of the message `author` sent in `room` with envelope id `envelope`.
    pub fn derive(room: RoomId, author: MemberId, envelope: &[u8; 32]) -> Self {
        let mut input = [0; 96];
        input[..32].copy_from_slice(room.as_bytes());
        input[32..64].copy_from_slice(author.as_bytes());
        input[64..].copy_from_slice(envelope);
        Self(blake3::derive_key(MESSAGE_ID_CONTEXT, &input))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip_and_short_form() {
        let id = RoomId::from_bytes([0xab; 32]);
        let hex = id.to_hex();
        assert_eq!(hex.len(), 64);
        assert_eq!(hex.parse::<RoomId>().unwrap(), id);
        assert_eq!(hex.to_uppercase().parse::<RoomId>().unwrap(), id);
        assert_eq!(id.short(), "abababab");
    }

    #[test]
    fn rejects_wrong_lengths_and_garbage() {
        assert!("abcd".parse::<MemberId>().is_err());
        assert!("zz".repeat(32).parse::<MemberId>().is_err());
    }

    #[test]
    fn serializes_as_a_hex_string() {
        let id = MessageId::from_bytes([1; 32]);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{}\"", "01".repeat(32)));
        assert_eq!(serde_json::from_str::<MessageId>(&json).unwrap(), id);
    }

    #[test]
    fn derived_ids_bind_their_inputs() {
        let (a, b) = (MemberId::from_bytes([1; 32]), MemberId::from_bytes([2; 32]));
        assert_ne!(RoomId::derive(a, &[0; 32]), RoomId::derive(b, &[0; 32]));
        let room = RoomId::derive(a, &[0; 32]);
        assert_eq!(
            MessageId::derive(room, a, &[5; 32]),
            MessageId::derive(room, a, &[5; 32])
        );
        assert_ne!(
            MessageId::derive(room, a, &[5; 32]),
            MessageId::derive(room, b, &[5; 32])
        );
    }
}
