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
    /// A room; equal to the id of the underlying encrypted space.
    RoomId
);
id_type!(
    /// A participant; equal to its node's public signing key. One per data dir.
    MemberId
);
id_type!(
    /// A message; equal to the hash of the (first) operation that carried it.
    MessageId
);
id_type!(
    /// An invite; equal to the topic its knocks are published on, which is derived from the
    /// invite's secret (see [`crate::invite::InviteSecret`]).
    InviteId
);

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
}
