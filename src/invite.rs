//! The peer invite ticket and the join handshake it authorizes.
//!
//! A [`InviteTicket`] carries the inviter's endpoint address plus a fresh random
//! [`InviteToken`]. The inviter stores the token; an invited peer redeems the
//! ticket with `atch peer accept`, which sends back an [`AcceptHandshake`] —
//! the token plus the joiner's own endpoint ticket. Because only the inviter
//! issued the token, a valid handshake proves the joiner is redeeming an invite
//! the inviter created, so the inviter can trust it without trusting an
//! unsolicited handshake.
//!
//! The string form is the ecosystem ticket format — the `invite` kind prefix
//! followed by base32 of [`InviteTicket::encode_bytes`], via
//! [`iroh_tickets::Ticket`] — so it round-trips through the same tooling as
//! `endpoint` and `room` tickets.

use std::{fmt, str::FromStr};

use iroh_tickets::{ParseError, Ticket, endpoint::EndpointTicket};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{model::InviteToken, ticket::Reader};

/// The ticket format version this build writes and accepts.
const VERSION: u8 = 1;

/// A ticket that invites a peer to connect and be trusted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InviteTicket {
    inviter: EndpointTicket,
    token: InviteToken,
}

impl InviteTicket {
    /// Builds a ticket inviting a peer to `inviter`, redeeming `token`.
    pub const fn new(inviter: EndpointTicket, token: InviteToken) -> Self {
        Self { inviter, token }
    }

    /// The inviter's endpoint ticket, which carries a usable direct address.
    pub const fn inviter(&self) -> &EndpointTicket {
        &self.inviter
    }

    /// The secret the inviter stored to authorize the join.
    pub const fn token(&self) -> InviteToken {
        self.token
    }

    /// The inviter's peer id.
    pub fn inviter_id(&self) -> crate::model::PeerId {
        crate::model::PeerId::from_public_key(self.inviter.endpoint_addr().id)
    }
}

impl Ticket for InviteTicket {
    const KIND: &'static str = "invite";

    fn encode_bytes(&self) -> Vec<u8> {
        let inviter = Ticket::encode_bytes(&self.inviter);
        let mut out = Vec::with_capacity(1 + 32 + 4 + inviter.len());
        out.push(VERSION);
        out.extend_from_slice(self.token.as_bytes());
        out.extend_from_slice(&(inviter.len() as u32).to_be_bytes());
        out.extend_from_slice(&inviter);
        out
    }

    fn decode_bytes(bytes: &[u8]) -> Result<Self, ParseError> {
        let mut cursor = Reader::new(bytes);
        let version = cursor.byte()?;
        if version != VERSION {
            return Err(ParseError::verification_failed(
                "unsupported invite ticket version",
            ));
        }
        let token = InviteToken::from_bytes(cursor.array32()?);
        let inviter_len = cursor.u32()? as usize;
        let inviter = EndpointTicket::decode_bytes(cursor.take(inviter_len)?)?;
        cursor.finish()?;
        Ok(Self { inviter, token })
    }
}

impl fmt::Display for InviteTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&Ticket::encode_string(self))
    }
}

impl FromStr for InviteTicket {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ticket::decode_string(s)
    }
}

impl Serialize for InviteTicket {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for InviteTicket {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        raw.parse().map_err(serde::de::Error::custom)
    }
}

/// The body of a `peer_accept` DM: proof that the sender redeemed an invite.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptHandshake {
    /// The token from the invite ticket the sender redeemed.
    pub token: InviteToken,
    /// The sender's own endpoint ticket, so the inviter can dial back.
    pub ticket: EndpointTicket,
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::{EndpointAddr, TransportAddr};

    fn ticket() -> InviteTicket {
        let key = iroh::SecretKey::generate();
        let addr = EndpointAddr::from_parts(
            key.public(),
            [TransportAddr::Ip("127.0.0.1:40404".parse().unwrap())],
        );
        InviteTicket::new(
            EndpointTicket::new(addr),
            InviteToken::from_bytes([9u8; 32]),
        )
    }

    #[test]
    fn a_ticket_round_trips_through_its_string_form() {
        let original = ticket();
        let text = original.to_string();
        assert!(text.starts_with("invite"), "unexpected prefix: {text}");

        let parsed: InviteTicket = text.parse().unwrap();
        assert_eq!(parsed.inviter_id(), original.inviter_id());
        assert_eq!(parsed.token(), original.token());
        assert_eq!(parsed, original);
        assert_eq!(parsed.to_string(), text);
    }

    #[test]
    fn a_truncated_or_foreign_ticket_is_an_error_not_a_panic() {
        assert!("endpointwhatever".parse::<InviteTicket>().is_err());
        assert!("room".parse::<InviteTicket>().is_err());
        assert!("not-a-ticket".parse::<InviteTicket>().is_err());

        let mut bytes = Ticket::encode_bytes(&ticket());
        bytes.truncate(bytes.len() - 1);
        assert!(InviteTicket::decode_bytes(&bytes).is_err());
        assert!(InviteTicket::decode_bytes(&[]).is_err());
    }

    #[test]
    fn a_ticket_with_trailing_data_is_rejected() {
        let mut bytes = Ticket::encode_bytes(&ticket());
        bytes.push(0);
        assert!(InviteTicket::decode_bytes(&bytes).is_err());
    }

    #[test]
    fn serde_uses_the_string_form() {
        let original = ticket();
        let json = serde_json::to_string(&original).unwrap();
        let parsed: InviteTicket = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, original);
    }

    #[test]
    fn a_handshake_round_trips_through_json() {
        let handshake = AcceptHandshake {
            token: InviteToken::from_bytes([3u8; 32]),
            ticket: EndpointTicket::new(EndpointAddr::new(iroh::SecretKey::generate().public())),
        };
        let json = serde_json::to_string(&handshake).unwrap();
        let parsed: AcceptHandshake = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, handshake);
    }
}
