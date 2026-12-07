//! The pasteable invite code.
//!
//! An invite code carries everything a joiner needs to find the room: the room id, the
//! inviter's room name, the node ids of the inviter (first) and a few other members to use
//! as bootstrap peers, and the relay URLs they use. It carries **no secret**: admission is
//! decided by the inviter's daemon, which auto-admits whoever subscribes to the room while it
//! has an unexpired invite with uses left. Anyone holding the code during that window can get
//! in, so the code is a bearer capability and must be shared privately.
//!
//! Format: `atch1` followed by unpadded lowercase base32 of
//!
//! ```text
//! room_id[32] | n_peers u8 | peer[32]* | name_len u8 | name | n_relays u8 | (len u16be | url)* | blake3(..)[0..4]
//! ```
//!
//! The trailing 4-byte checksum catches truncated or mistyped codes.

use thiserror::Error;

use crate::ids::{MemberId, RoomId};

/// Human-recognisable prefix; the digit is the format version.
pub const PREFIX: &str = "atch1";

/// Longest room name an invite can carry, in bytes (its length is encoded as one byte).
pub const MAX_NAME_LEN: usize = 255;

/// Most bootstrap peers an invite carries (keeps codes pasteable).
pub const MAX_PEERS: usize = 4;

const MAX_RELAYS: usize = 4;
const CHECKSUM_LEN: usize = 4;

/// Decoded invite contents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InviteCode {
    pub room: RoomId,
    /// The room's name on the inviter's side; used as the default local name.
    pub name: String,
    /// Inviter first, then other members, used as bootstrap peers.
    pub peers: Vec<MemberId>,
    /// Relay URLs the peers can be reached through; empty for LAN-only setups.
    pub relays: Vec<String>,
}

/// An invite code could not be decoded.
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
}

impl InviteCode {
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

        let mut bytes = Vec::with_capacity(128);
        bytes.extend_from_slice(self.room.as_bytes());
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
        let room = RoomId::from_bytes(reader.array()?);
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
            room,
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
            room: RoomId::from_bytes([7; 32]),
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
