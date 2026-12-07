//! The pasteable invite code.
//!
//! An invite code carries everything a joiner needs to find the room and to be admitted: the
//! room's owner and nonce (the room id is derived from both, so a code cannot name a different
//! owner for an existing room), a random per-invite **secret**, the inviter's room name, the
//! node ids of the inviter (first) and a few other members to use as bootstrap peers, and the
//! relay URLs they use.
//!
//! Admission is bound to the secret: the joiner repeatedly gossips a signed *knock* (carrying
//! its encryption keys) on a topic derived from it ([`InviteSecret::id`]), and the inviter's daemon,
//! which listens on that topic until the invite expires (both must be online together), admits the knock's author while the
//! invite has uses left (later knocks become join requests for `room admit`). Only someone who
//! holds the code can derive the topic, so the code is a bearer capability *until it expires or
//! is used up*. The room id it reveals stays useful metadata after that (see the README).
//!
//! Format: `atch1` followed by unpadded lowercase base32 of
//!
//! ```text
//! owner[32] | nonce[32] | secret[32] | n_peers u8 | peer[32]* | name_len u8 | name | n_relays u8 |
//! (len u16be | url)* | blake3(..)[0..4]
//! ```
//!
//! The trailing 4-byte checksum catches truncated or mistyped codes.

use std::fmt;

use thiserror::Error;

use crate::ids::{InviteId, MemberId, RoomId};

/// Human-recognisable prefix; the digit is the format version.
pub const PREFIX: &str = "atch1";

/// Longest room name an invite can carry, in bytes (its length is encoded as one byte).
pub const MAX_NAME_LEN: usize = 255;

/// Most bootstrap peers an invite carries (keeps codes pasteable).
pub const MAX_PEERS: usize = 4;

const MAX_RELAYS: usize = 4;
const CHECKSUM_LEN: usize = 4;

/// Domain separation for deriving the knock topic from a secret (BLAKE3 `derive_key`).
const KNOCK_TOPIC_CONTEXT: &str = "atch 2026-12 invite knock topic v1";

/// The random secret of one invite. Whoever knows it can knock (ask to be admitted).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct InviteSecret([u8; 32]);

impl InviteSecret {
    /// A fresh secret from the OS random number generator.
    pub fn generate() -> Result<Self, InviteError> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|err| InviteError::Random(err.to_string()))?;
        Ok(Self(bytes))
    }

    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The invite's id, which is also the topic knocks are published on. It is derived only
    /// from the secret (never from the room id), so knowing the room does not reveal it.
    pub fn id(&self) -> InviteId {
        InviteId::from_bytes(blake3::derive_key(KNOCK_TOPIC_CONTEXT, &self.0))
    }
}

impl fmt::Debug for InviteSecret {
    /// Never prints the secret itself.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InviteSecret(for {:?})", self.id())
    }
}

/// Decoded invite contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InviteCode {
    /// The room's owner (and only admin).
    pub owner: MemberId,
    /// The owner's random nonce for the room; see [`RoomId::derive`].
    pub nonce: [u8; 32],
    pub secret: InviteSecret,
    /// The room's name on the inviter's side; used as the default local name.
    pub name: String,
    /// Inviter first, then other members, used as bootstrap peers.
    pub peers: Vec<MemberId>,
    /// Relay URLs the peers can be reached through; empty for LAN-only setups.
    pub relays: Vec<String>,
}

/// An invite code could not be decoded (or a secret could not be generated).
#[derive(Debug, Error, PartialEq, Eq)]
pub enum InviteError {
    #[error("not an atch invite code (expected the prefix `{PREFIX}`)")]
    Prefix,
    #[error("invite code is not valid base32")]
    Encoding,
    #[error("invite code is truncated or corrupted")]
    Malformed,
    #[error("invite code checksum mismatch (was it copied completely?)")]
    Checksum,
    #[error("invite code field too long: {0}")]
    TooLong(&'static str),
    #[error("cannot generate an invite secret: {0}")]
    Random(String),
}

impl InviteCode {
    /// The room this code is for.
    pub fn room(&self) -> RoomId {
        RoomId::derive(self.owner, &self.nonce)
    }

    /// Renders the pasteable code.
    pub fn encode(&self) -> Result<String, InviteError> {
        if self.name.len() > MAX_NAME_LEN {
            return Err(InviteError::TooLong("name"));
        }
        if self.peers.is_empty() || self.peers.len() > MAX_PEERS {
            return Err(InviteError::TooLong("peers"));
        }
        if self.relays.len() > MAX_RELAYS {
            return Err(InviteError::TooLong("relays"));
        }

        let mut bytes = Vec::with_capacity(200);
        bytes.extend_from_slice(self.owner.as_bytes());
        bytes.extend_from_slice(&self.nonce);
        bytes.extend_from_slice(&self.secret.0);
        bytes.push(self.peers.len() as u8);
        for peer in &self.peers {
            bytes.extend_from_slice(peer.as_bytes());
        }
        bytes.push(self.name.len() as u8);
        bytes.extend_from_slice(self.name.as_bytes());
        bytes.push(self.relays.len() as u8);
        for relay in &self.relays {
            let len = u16::try_from(relay.len()).map_err(|_| InviteError::TooLong("relay"))?;
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(relay.as_bytes());
        }
        let checksum = blake3::hash(&bytes);
        bytes.extend_from_slice(&checksum.as_bytes()[..CHECKSUM_LEN]);

        let body = data_encoding::BASE32_NOPAD
            .encode(&bytes)
            .to_ascii_lowercase();
        Ok(format!("{PREFIX}{body}"))
    }

    /// Parses a pasted code; surrounding whitespace is ignored.
    pub fn decode(code: &str) -> Result<Self, InviteError> {
        let body = code
            .trim()
            .strip_prefix(PREFIX)
            .ok_or(InviteError::Prefix)?;
        let bytes = data_encoding::BASE32_NOPAD
            .decode(body.to_ascii_uppercase().as_bytes())
            .map_err(|_| InviteError::Encoding)?;
        if bytes.len() < CHECKSUM_LEN {
            return Err(InviteError::Malformed);
        }
        let (payload, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
        if blake3::hash(payload).as_bytes()[..CHECKSUM_LEN] != *checksum {
            return Err(InviteError::Checksum);
        }

        let mut reader = Reader(payload);
        let owner = MemberId::from_bytes(reader.array()?);
        let nonce = reader.array()?;
        let secret = InviteSecret(reader.array()?);
        let n_peers = reader.byte()? as usize;
        let peers = (0..n_peers)
            .map(|_| reader.array().map(MemberId::from_bytes))
            .collect::<Result<Vec<_>, _>>()?;
        let name_len = reader.byte()? as usize;
        let name = reader.string(name_len)?;
        let n_relays = reader.byte()? as usize;
        let relays = (0..n_relays)
            .map(|_| {
                let len = u16::from_be_bytes(reader.array()?) as usize;
                reader.string(len)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !reader.0.is_empty() || peers.is_empty() {
            return Err(InviteError::Malformed);
        }

        Ok(Self {
            owner,
            nonce,
            secret,
            name,
            peers,
            relays,
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], InviteError> {
        if self.0.len() < n {
            return Err(InviteError::Malformed);
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8, InviteError> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], InviteError> {
        self.take(N)?.try_into().map_err(|_| InviteError::Malformed)
    }

    fn string(&mut self, n: usize) -> Result<String, InviteError> {
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| InviteError::Malformed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> InviteCode {
        InviteCode {
            owner: MemberId::from_bytes([1; 32]),
            nonce: [7; 32],
            secret: InviteSecret::from_bytes([5; 32]),
            name: "ops-room".into(),
            peers: vec![MemberId::from_bytes([1; 32]), MemberId::from_bytes([2; 32])],
            relays: vec!["https://euc1-1.relay.n0.iroh.link./".into()],
        }
    }

    #[test]
    fn round_trips() {
        let invite = sample();
        let code = invite.encode().unwrap();
        assert!(code.starts_with("atch1"));
        assert!(
            code.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        );
        assert_eq!(InviteCode::decode(&code).unwrap(), invite);
        assert_eq!(InviteCode::decode(&format!("  {code}\n")).unwrap(), invite);
        assert_eq!(invite.room(), RoomId::derive(invite.owner, &invite.nonce));
    }

    #[test]
    fn round_trips_without_relays() {
        let invite = InviteCode {
            relays: vec![],
            ..sample()
        };
        let code = invite.encode().unwrap();
        assert_eq!(InviteCode::decode(&code).unwrap(), invite);
    }

    #[test]
    fn knock_topic_depends_only_on_the_secret() {
        let a = InviteSecret::generate().unwrap();
        let b = InviteSecret::generate().unwrap();
        assert_ne!(a, b);
        assert_ne!(a.id(), b.id());
        assert_eq!(a.id(), InviteSecret::from_bytes(a.0).id());
        // Not the room id, not the raw secret.
        let room = RoomId::from_bytes([5; 32]);
        let secret = InviteSecret::from_bytes([5; 32]);
        assert_ne!(secret.id().as_bytes(), room.as_bytes());
        assert!(!format!("{secret:?}").contains(&"05".repeat(4)));
    }

    #[test]
    fn rejects_wrong_prefix_and_encoding() {
        assert_eq!(InviteCode::decode("nope"), Err(InviteError::Prefix));
        assert_eq!(InviteCode::decode("atch1!!!"), Err(InviteError::Encoding));
    }

    #[test]
    fn detects_truncation_and_corruption() {
        let code = sample().encode().unwrap();
        let truncated = &code[..code.len() - 8];
        assert!(InviteCode::decode(truncated).is_err());

        // Flip one character in the middle of the payload.
        let mut chars: Vec<char> = code.chars().collect();
        let mid = chars.len() / 2;
        chars[mid] = if chars[mid] == 'a' { 'b' } else { 'a' };
        let corrupted: String = chars.into_iter().collect();
        assert!(matches!(
            InviteCode::decode(&corrupted),
            Err(InviteError::Checksum | InviteError::Encoding | InviteError::Malformed)
        ));
    }

    #[test]
    fn enforces_limits() {
        let long_name = InviteCode {
            name: "x".repeat(MAX_NAME_LEN + 1),
            ..sample()
        };
        assert_eq!(long_name.encode(), Err(InviteError::TooLong("name")));
        let no_peers = InviteCode {
            peers: vec![],
            ..sample()
        };
        assert_eq!(no_peers.encode(), Err(InviteError::TooLong("peers")));
    }
}
