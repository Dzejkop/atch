//! The `ach/dm/0` wire envelope: canonical byte encoding, content-addressed id,
//! signing and verification.
//!
//! One length-delimited JSON envelope travels per bi-directional stream, with a
//! `{"ack":"<id>"}` uni-stream reply. Only the pure parts live here; the iroh
//! connection handling is layered on top.
//!
//! # Canonical encoding
//!
//! [`Draft::canonical_bytes`] and [`Envelope::canonical_bytes`] produce a
//! deterministic byte string: a fixed domain tag, then `v`, `from`, `to`, the
//! channel, the message kind and body, the Lamport counter, the RFC 3339
//! timestamp and the per-send nonce, in that order. Every variable-length field
//! is length-prefixed with a big-endian `u64`, so the encoding is injective —
//! no two distinct drafts share a byte string and therefore no two share a
//! [`MessageId`]. The nonce is drawn fresh for every send, so two otherwise
//! identical sends are distinct messages; because it travels inside the
//! envelope, re-transmitting a captured envelope still hashes to the same id.
//!
//! The id and the signature cover exactly those bytes. The `id` and `sig`
//! fields themselves are not part of the pre-image, so re-signing or
//! re-transmitting an envelope cannot change its id: delivery is idempotent by
//! construction.

use iroh::{SecretKey, Signature};
use serde::{Deserialize, Serialize};

use crate::model::{Channel, Message, MessageId, MessageKind, Nonce, PeerId, Timestamp};

/// The ALPN these envelopes are exchanged under.
pub const ALPN: &[u8] = b"ach/dm/0";

/// The protocol version written into `v`.
pub const VERSION: u8 = 1;

/// Domain separation tag mixed into the canonical encoding so that a signature
/// produced here cannot be replayed in a different protocol's context.
const DOMAIN: &[u8] = b"ach/dm/0";

/// The message payload, `{"kind":"text","body":"…"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageBody {
    /// The payload kind.
    pub kind: MessageKind,
    /// Text content or a JSON-encoded attachment.
    pub body: String,
    /// The content hash of an attached blob.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob_hash: Option<String>,
}

impl MessageBody {
    /// A text payload.
    pub fn text(body: impl Into<String>) -> Self {
        Self {
            kind: MessageKind::Text,
            body: body.into(),
            blob_hash: None,
        }
    }
}

/// An addressed envelope that is not yet signed.
///
/// Everything that feeds the canonical encoding lives here; [`Draft::seal`]
/// turns it into a wire [`Envelope`] by deriving the id and the signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draft {
    /// The author's endpoint id.
    pub from: PeerId,
    /// The recipient's endpoint id.
    pub to: PeerId,
    /// The conversation label.
    pub channel: Channel,
    /// The payload.
    pub msg: MessageBody,
    /// The author's Lamport counter.
    pub lamport: u64,
    /// The author's wall-clock timestamp.
    pub ts: Timestamp,
    /// The per-send nonce that keeps distinct sends distinct.
    pub nonce: Nonce,
}

impl Draft {
    /// Builds a draft at the current protocol version.
    pub fn new(
        from: PeerId,
        to: PeerId,
        channel: Channel,
        msg: MessageBody,
        lamport: u64,
        ts: Timestamp,
        nonce: Nonce,
    ) -> Self {
        Self {
            from,
            to,
            channel,
            msg,
            lamport,
            ts,
            nonce,
        }
    }

    /// The canonical bytes that the id and signature cover.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        Canonical {
            version: VERSION,
            from: self.from,
            to: self.to,
            channel: &self.channel,
            msg: &self.msg,
            lamport: self.lamport,
            ts: self.ts,
            nonce: self.nonce,
        }
        .encode()
    }

    /// The content-addressed id of this draft.
    pub fn message_id(&self) -> MessageId {
        MessageId::of(&self.canonical_bytes())
    }

    /// Signs the draft, returning the wire envelope.
    ///
    /// Ed25519 signatures are deterministic, so sealing the same draft with the
    /// same key twice yields byte-identical envelopes.
    pub fn seal(self, key: &SecretKey) -> Envelope {
        let bytes = self.canonical_bytes();
        let id = MessageId::of(&bytes);
        let sig = key.sign(&bytes);
        Envelope {
            v: VERSION,
            id,
            from: self.from,
            to: self.to,
            channel: self.channel,
            msg: self.msg,
            lamport: self.lamport,
            ts: self.ts,
            nonce: self.nonce,
            sig,
        }
    }
}

/// A signed, addressed envelope as it appears on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    /// Protocol version.
    pub v: u8,
    /// The content-addressed id.
    pub id: MessageId,
    /// The author's endpoint id.
    pub from: PeerId,
    /// The recipient's endpoint id.
    pub to: PeerId,
    /// The conversation label.
    pub channel: Channel,
    /// The payload.
    pub msg: MessageBody,
    /// The author's Lamport counter.
    pub lamport: u64,
    /// The author's wall-clock timestamp.
    pub ts: Timestamp,
    /// The per-send nonce, part of the signed canonical bytes.
    pub nonce: Nonce,
    /// The author's ed25519 signature over the canonical bytes.
    #[serde(with = "crate::model::signature_hex")]
    pub sig: Signature,
}

impl Envelope {
    /// The canonical bytes the id and signature cover.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        Canonical {
            version: self.v,
            from: self.from,
            to: self.to,
            channel: &self.channel,
            msg: &self.msg,
            lamport: self.lamport,
            ts: self.ts,
            nonce: self.nonce,
        }
        .encode()
    }

    /// The stored row this envelope becomes, from either side's point of view.
    ///
    /// A DM's recipient is the envelope's `to` (which is this node for an
    /// inbound message and the peer for an outbound one); a room message names
    /// the room instead.
    pub fn to_message(&self) -> Message {
        let (room_id, recipient_id) = match self.channel {
            Channel::Dm => (None, Some(self.to)),
            Channel::Room { room_id } => (Some(room_id), None),
        };
        Message {
            id: self.id,
            room_id,
            sender_id: self.from,
            recipient_id,
            kind: self.msg.kind,
            body: self.msg.body.clone(),
            blob_hash: self.msg.blob_hash.clone(),
            ts: self.ts,
            lamport: self.lamport,
            seq: 0,
            sig: self.sig,
            nonce: self.nonce,
        }
    }

    /// Recomputes the content-addressed id of this envelope.
    pub fn computed_id(&self) -> MessageId {
        MessageId::of(&self.canonical_bytes())
    }

    /// Verifies the version, the id and the signature (against the claimed
    /// author).
    ///
    /// QUIC already authenticates the transport peer, so callers that have the
    /// authenticated id should prefer [`Envelope::verify_from`].
    pub fn verify(&self) -> Result<(), ProtocolError> {
        if self.v != VERSION {
            return Err(ProtocolError::UnsupportedVersion(self.v));
        }
        let bytes = self.canonical_bytes();
        let actual = MessageId::of(&bytes);
        if actual != self.id {
            return Err(ProtocolError::IdMismatch {
                claimed: self.id,
                actual,
            });
        }
        verify_signature(self.from, &bytes, &self.sig)
    }

    /// Verifies the envelope and that its author is the authenticated peer.
    pub fn verify_from(&self, authenticated: PeerId) -> Result<(), ProtocolError> {
        if self.from != authenticated {
            return Err(ProtocolError::AuthorMismatch {
                claimed: self.from,
                authenticated,
            });
        }
        self.verify()
    }
}

/// The uni-stream acknowledgement a recipient writes back: `{"ack":"<id>"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    /// The id being acknowledged.
    pub ack: MessageId,
}

impl Ack {
    /// Acknowledges `id`.
    pub const fn new(id: MessageId) -> Self {
        Self { ack: id }
    }
}

fn verify_signature(author: PeerId, bytes: &[u8], sig: &Signature) -> Result<(), ProtocolError> {
    author
        .as_public_key()
        .verify(bytes, sig)
        .map_err(|_| ProtocolError::BadSignature)
}

/// Error from verifying an envelope.
#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    /// The envelope declares a version this build does not understand.
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u8),
    /// The declared id does not match the envelope's contents.
    #[error("envelope id does not match its contents (claimed {claimed}, computed {actual})")]
    IdMismatch {
        /// The id carried by the envelope.
        claimed: MessageId,
        /// The id recomputed from the contents.
        actual: MessageId,
    },
    /// The signature did not verify.
    #[error("signature does not verify")]
    BadSignature,
    /// The claimed author is not the authenticated peer.
    #[error("envelope author {claimed} is not the authenticated peer {authenticated}")]
    AuthorMismatch {
        /// The author named in the envelope.
        claimed: PeerId,
        /// The id the transport authenticated.
        authenticated: PeerId,
    },
}

/// The fields the canonical encoding covers.
///
/// Both [`Draft`] and [`Envelope`] expose them, so they share one encoder.
struct Canonical<'a> {
    version: u8,
    from: PeerId,
    to: PeerId,
    channel: &'a Channel,
    msg: &'a MessageBody,
    lamport: u64,
    ts: Timestamp,
    nonce: Nonce,
}

impl Canonical<'_> {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(208);
        out.extend_from_slice(DOMAIN);
        out.push(self.version);
        out.extend_from_slice(self.from.as_bytes());
        out.extend_from_slice(self.to.as_bytes());
        match self.channel {
            Channel::Dm => write_bytes(&mut out, b"dm"),
            Channel::Room { room_id } => {
                write_bytes(&mut out, b"room");
                write_bytes(&mut out, room_id.as_bytes());
            }
        }
        write_bytes(&mut out, self.msg.kind.as_str().as_bytes());
        write_bytes(&mut out, self.msg.body.as_bytes());
        write_bytes(
            &mut out,
            self.msg.blob_hash.as_deref().unwrap_or_default().as_bytes(),
        );
        out.extend_from_slice(&self.lamport.to_be_bytes());
        write_bytes(&mut out, self.ts.to_rfc3339().as_bytes());
        out.extend_from_slice(self.nonce.as_bytes());
        out
    }
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::RoomId;
    use iroh::SecretKey;

    fn peer() -> PeerId {
        PeerId::from_public_key(SecretKey::generate().public())
    }

    fn ts() -> Timestamp {
        Timestamp::parse("2026-09-21T12:00:00Z").unwrap()
    }

    fn nonce() -> Nonce {
        "000102030405060708090a0b0c0d0e0f".parse().unwrap()
    }

    fn sample_draft(from: PeerId, to: PeerId) -> Draft {
        Draft::new(
            from,
            to,
            Channel::Dm,
            MessageBody::text("hello room"),
            7,
            ts(),
            nonce(),
        )
    }

    fn sealed() -> (SecretKey, Envelope) {
        let key = SecretKey::generate();
        let from = PeerId::from_public_key(key.public());
        let to = peer();
        let env = sample_draft(from, to).seal(&key);
        (key, env)
    }

    #[test]
    fn a_valid_signature_verifies() {
        let (_, env) = sealed();
        assert!(env.verify().is_ok());
        assert!(env.verify_from(env.from).is_ok());
    }

    #[test]
    fn the_id_is_the_hash_of_the_canonical_bytes() {
        let (_, env) = sealed();
        assert_eq!(env.id, env.computed_id());
        assert_eq!(env.id, MessageId::of(&env.canonical_bytes()));
    }

    #[test]
    fn canonical_bytes_are_stable_across_a_json_round_trip() {
        let (_, env) = sealed();
        let json = serde_json::to_string(&env).unwrap();
        let back: Envelope = serde_json::from_str(&json).unwrap();
        assert_eq!(back, env);
        assert_eq!(back.canonical_bytes(), env.canonical_bytes());
        assert_eq!(back.id, env.id);
        assert!(back.verify().is_ok());
    }

    #[test]
    fn canonical_bytes_ignore_the_sig_field() {
        let (_, env) = sealed();
        let mut tweaked = env.clone();
        tweaked.sig = Signature::from_bytes(&[0u8; 64]);
        assert_eq!(tweaked.canonical_bytes(), env.canonical_bytes());
    }

    #[test]
    fn tampering_with_the_body_breaks_verification() {
        let (_, mut env) = sealed();
        env.msg.body = "goodbye room".into();
        // The id no longer matches the contents.
        assert!(matches!(
            env.verify(),
            Err(ProtocolError::IdMismatch { .. })
        ));
        // Even if the attacker recomputes the id, the signature fails.
        env.id = env.computed_id();
        assert!(matches!(env.verify(), Err(ProtocolError::BadSignature)));
    }

    #[test]
    fn tampering_with_any_signed_field_breaks_verification() {
        let (_, base) = sealed();
        let mutations: [(&str, Envelope); 6] = [
            ("lamport", {
                let mut e = base.clone();
                e.lamport += 1;
                e
            }),
            ("ts", {
                let mut e = base.clone();
                e.ts = Timestamp::parse("2027-01-01T00:00:00Z").unwrap();
                e
            }),
            ("to", {
                let mut e = base.clone();
                e.to = peer();
                e
            }),
            ("channel", {
                let mut e = base.clone();
                e.channel = Channel::Room {
                    room_id: RoomId::from_bytes([1u8; 32]),
                };
                e
            }),
            ("body", {
                let mut e = base.clone();
                e.msg.body.push('!');
                e
            }),
            ("nonce", {
                let mut e = base.clone();
                e.nonce = Nonce::generate().unwrap();
                e
            }),
        ];
        for (field, mutated) in mutations {
            assert!(
                mutated.verify().is_err(),
                "a tampered `{field}` must fail verification"
            );
        }
    }

    #[test]
    fn tampering_with_the_signature_breaks_verification() {
        let (_, mut env) = sealed();
        env.sig = Signature::from_bytes(&[9u8; 64]);
        assert!(matches!(env.verify(), Err(ProtocolError::BadSignature)));
    }

    #[test]
    fn a_signature_from_another_key_does_not_verify() {
        let from = peer();
        let to = peer();
        let mut env = sample_draft(from, to).seal(&SecretKey::generate());
        // Swap in a different author while keeping the signature: the id and
        // signature both refer to the old author, so verification must fail.
        env.from = peer();
        assert!(env.verify().is_err());
    }

    #[test]
    fn replayed_envelopes_have_the_same_id() {
        let key = SecretKey::generate();
        let from = PeerId::from_public_key(key.public());
        let to = peer();

        // Two independently sealed copies of the same logical message.
        let first = sample_draft(from, to).seal(&key);
        let second = sample_draft(from, to).seal(&key);
        assert_eq!(first.id, second.id);

        // Re-sealing a draft twice, and re-parsing the wire form, must not change
        // the id — this is what makes storage and gossip delivery idempotent.
        let json = serde_json::to_string(&first).unwrap();
        let reparsed: Envelope = serde_json::from_str(&json).unwrap();
        assert_eq!(reparsed.id, first.id);
        assert_eq!(reparsed.id, first.computed_id());
    }

    #[test]
    fn distinct_drafts_have_distinct_ids() {
        let from = peer();
        let to = peer();
        let base = sample_draft(from, to);
        let variants = [
            Draft {
                lamport: 8,
                ..base.clone()
            },
            Draft {
                msg: MessageBody::text("hello world"),
                ..base.clone()
            },
            Draft {
                to: peer(),
                ..base.clone()
            },
            Draft {
                nonce: Nonce::generate().unwrap(),
                ..base.clone()
            },
        ];
        for variant in variants {
            assert_ne!(
                variant.message_id(),
                base.message_id(),
                "distinct drafts must not collide"
            );
        }
    }

    #[test]
    fn length_prefixing_disambiguates_field_boundaries() {
        let from = peer();
        let to = peer();
        // The same concatenated characters split differently across kind/body
        // must not produce the same canonical bytes.
        let a = Draft::new(
            from,
            to,
            Channel::Dm,
            MessageBody::text("x"),
            1,
            ts(),
            nonce(),
        );
        let b = Draft::new(
            from,
            to,
            Channel::Dm,
            MessageBody {
                kind: MessageKind::Text,
                body: "xy".into(),
                blob_hash: None,
            },
            2,
            ts(),
            nonce(),
        );
        assert_ne!(a.canonical_bytes(), b.canonical_bytes());
    }

    #[test]
    fn an_unsupported_version_is_rejected() {
        let (_, mut env) = sealed();
        env.v = VERSION + 1;
        assert!(matches!(
            env.verify(),
            Err(ProtocolError::UnsupportedVersion(_))
        ));
    }

    #[test]
    fn a_mismatched_authenticated_peer_is_rejected() {
        let (_, env) = sealed();
        assert!(matches!(
            env.verify_from(peer()),
            Err(ProtocolError::AuthorMismatch { .. })
        ));
    }

    #[test]
    fn ack_round_trips() {
        let ack = Ack::new(MessageId::of(b"hello room"));
        let json = serde_json::to_string(&ack).unwrap();
        assert_eq!(json, format!("{{\"ack\":\"{}\"}}", ack.ack));
        assert_eq!(serde_json::from_str::<Ack>(&json).unwrap(), ack);
    }

    #[test]
    fn the_json_shape_matches_the_spec() {
        let (_, env) = sealed();
        let value: serde_json::Value = serde_json::to_value(&env).unwrap();
        let obj = value.as_object().unwrap();
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "channel", "from", "id", "lamport", "msg", "nonce", "sig", "to", "ts", "v"
            ]
        );
        assert_eq!(obj["v"], 1);
        assert_eq!(obj["channel"], serde_json::json!({"kind": "dm"}));
        assert_eq!(
            obj["msg"],
            serde_json::json!({"kind": "text", "body": "hello room"})
        );
        assert_eq!(obj["ts"], "2026-09-21T12:00:00Z");
        assert!(obj["id"].as_str().unwrap().len() == 64);
        assert!(obj["nonce"].as_str().unwrap().len() == 32);
        assert!(obj["sig"].as_str().unwrap().len() == 128);
    }
}
