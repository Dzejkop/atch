//! The room ticket: everything a peer needs to join a room.
//!
//! A [`RoomTicket`] carries the room id, its name, the room secret **and** the
//! inviter's endpoint address. It is therefore secret material: anyone who sees
//! its string form can read and write the room's messages. Share it only over an
//! authenticated channel (`ach room invite` ships it in a signed DM) and never
//! paste it somewhere public. [`RoomTicket`]'s [`Debug`] output redacts the
//! secret.
//!
//! The string form is the ecosystem ticket format — the `room` kind prefix
//! followed by base32 of [`RoomTicket::encode_bytes`], via
//! [`iroh_tickets::Ticket`] — so it round-trips through the same tooling as
//! `endpoint` tickets.

use std::{fmt, str::FromStr};

use iroh_tickets::{ParseError, Ticket, endpoint::EndpointTicket};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    crypto::RoomSecret,
    model::{PeerId, RoomId, RoomName},
};

/// The ticket format version this build writes and accepts.
const VERSION: u8 = 1;

/// A room ticket.
#[derive(Clone, PartialEq, Eq)]
pub struct RoomTicket {
    room_id: RoomId,
    name: RoomName,
    secret: RoomSecret,
    inviter: EndpointTicket,
}

impl RoomTicket {
    /// Builds a ticket for `room_id`/`name` holding `secret`, advertising the
    /// inviter's endpoint.
    pub const fn new(
        room_id: RoomId,
        name: RoomName,
        secret: RoomSecret,
        inviter: EndpointTicket,
    ) -> Self {
        Self {
            room_id,
            name,
            secret,
            inviter,
        }
    }

    /// The room's opaque id.
    pub const fn room_id(&self) -> RoomId {
        self.room_id
    }

    /// The room's name.
    pub fn name(&self) -> &RoomName {
        &self.name
    }

    /// The room secret.
    pub const fn secret(&self) -> RoomSecret {
        self.secret
    }

    /// The inviter's endpoint ticket, which carries a usable direct address.
    pub const fn inviter(&self) -> &EndpointTicket {
        &self.inviter
    }

    /// The inviter's peer id.
    pub fn inviter_id(&self) -> PeerId {
        PeerId::from_public_key(self.inviter.endpoint_addr().id)
    }
}

impl Ticket for RoomTicket {
    const KIND: &'static str = "room";

    fn encode_bytes(&self) -> Vec<u8> {
        let inviter = Ticket::encode_bytes(&self.inviter);
        let name = self.name.as_str().as_bytes();
        let mut out = Vec::with_capacity(1 + 32 + 2 + name.len() + 32 + 4 + inviter.len());
        out.push(VERSION);
        out.extend_from_slice(self.room_id.as_bytes());
        // `RoomName` caps its length at `u16::MAX` bytes (see
        // `model::MAX_NAME_BYTES`), so this cast cannot truncate.
        out.extend_from_slice(&(name.len() as u16).to_be_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(self.secret.as_bytes());
        out.extend_from_slice(&(inviter.len() as u32).to_be_bytes());
        out.extend_from_slice(&inviter);
        out
    }

    fn decode_bytes(bytes: &[u8]) -> Result<Self, ParseError> {
        let mut cursor = Reader::new(bytes);
        let version = cursor.byte()?;
        if version != VERSION {
            return Err(ParseError::verification_failed(
                "unsupported room ticket version",
            ));
        }
        let room_id = RoomId::from_bytes(cursor.array32()?);
        let name_len = cursor.u16()? as usize;
        let name = cursor.take(name_len)?;
        let name = std::str::from_utf8(name)
            .map_err(|_| ParseError::verification_failed("room name is not UTF-8"))?;
        let name = RoomName::parse(name)
            .map_err(|_| ParseError::verification_failed("invalid room name"))?;
        let secret = RoomSecret::from_bytes(cursor.array32()?);
        let inviter_len = cursor.u32()? as usize;
        let inviter = EndpointTicket::decode_bytes(cursor.take(inviter_len)?)?;
        Ok(Self {
            room_id,
            name,
            secret,
            inviter,
        })
    }
}

impl fmt::Display for RoomTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&Ticket::encode_string(self))
    }
}

impl fmt::Debug for RoomTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The secret is redacted: the readable fields are enough to debug with.
        f.debug_struct("RoomTicket")
            .field("room_id", &self.room_id)
            .field("name", &self.name)
            .field("secret", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl FromStr for RoomTicket {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ticket::decode_string(s)
    }
}

impl Serialize for RoomTicket {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for RoomTicket {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// A bounds-checked byte reader; every field of the ticket is length-checked so
/// a hostile ticket cannot panic the parser.
struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], ParseError> {
        let end = self
            .offset
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| ParseError::verification_failed("room ticket is truncated"))?;
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    fn byte(&mut self) -> Result<u8, ParseError> {
        Ok(self.take(1)?[0])
    }

    fn array32(&mut self) -> Result<[u8; 32], ParseError> {
        let mut array = [0u8; 32];
        array.copy_from_slice(self.take(32)?);
        Ok(array)
    }

    fn u16(&mut self) -> Result<u16, ParseError> {
        let mut raw = [0u8; 2];
        raw.copy_from_slice(self.take(2)?);
        Ok(u16::from_be_bytes(raw))
    }

    fn u32(&mut self) -> Result<u32, ParseError> {
        let mut raw = [0u8; 4];
        raw.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::{EndpointAddr, TransportAddr};

    fn ticket() -> RoomTicket {
        let key = iroh::SecretKey::generate();
        let addr = EndpointAddr::from_parts(
            key.public(),
            [TransportAddr::Ip("127.0.0.1:40404".parse().unwrap())],
        );
        RoomTicket::new(
            RoomId::from_bytes([5u8; 32]),
            RoomName::parse("general").unwrap(),
            RoomSecret::from_bytes([9u8; 32]),
            EndpointTicket::new(addr),
        )
    }

    #[test]
    fn a_ticket_round_trips_through_its_string_form() {
        let original = ticket();
        let text = original.to_string();
        assert!(text.starts_with("room"), "unexpected prefix: {text}");

        let parsed: RoomTicket = text.parse().unwrap();
        assert_eq!(parsed.room_id(), original.room_id());
        assert_eq!(parsed.name(), original.name());
        assert_eq!(parsed.secret(), original.secret());
        assert_eq!(parsed.inviter_id(), original.inviter_id());
        assert_eq!(parsed, original);
        assert_eq!(parsed.to_string(), text);
    }

    #[test]
    fn a_maximum_length_name_round_trips_without_truncation() {
        let name = RoomName::parse(&"a".repeat(crate::model::MAX_NAME_BYTES)).unwrap();
        let key = iroh::SecretKey::generate();
        let addr = EndpointAddr::from_parts(
            key.public(),
            [TransportAddr::Ip("127.0.0.1:40405".parse().unwrap())],
        );
        let original = RoomTicket::new(
            RoomId::from_bytes([7u8; 32]),
            name.clone(),
            RoomSecret::from_bytes([3u8; 32]),
            EndpointTicket::new(addr),
        );
        let parsed: RoomTicket = original.to_string().parse().unwrap();
        assert_eq!(parsed.name(), &name, "the name must not be truncated");
        assert_eq!(parsed, original);
    }

    #[test]
    fn a_truncated_or_foreign_ticket_is_an_error_not_a_panic() {
        assert!("endpointwhatever".parse::<RoomTicket>().is_err());
        assert!("room".parse::<RoomTicket>().is_err());
        assert!("not-a-ticket".parse::<RoomTicket>().is_err());

        let mut bytes = Ticket::encode_bytes(&ticket());
        bytes.truncate(bytes.len() - 1);
        assert!(RoomTicket::decode_bytes(&bytes).is_err());
        assert!(RoomTicket::decode_bytes(&[]).is_err());
        // A corrupted length header must not over-read.
        let mut lying = Ticket::encode_bytes(&ticket());
        lying[33..35].copy_from_slice(&u16::MAX.to_be_bytes());
        assert!(RoomTicket::decode_bytes(&lying).is_err());
    }

    #[test]
    fn debug_does_not_print_the_secret() {
        let rendered = format!("{:?}", ticket());
        assert!(rendered.contains("general"));
        assert!(!rendered.contains(&crate::model::encode_hex(&[9u8; 32])));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn serde_uses_the_string_form() {
        let original = ticket();
        let json = serde_json::to_string(&original).unwrap();
        let parsed: RoomTicket = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, original);
    }
}
