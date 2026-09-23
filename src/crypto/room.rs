//! The room key, the gossip topic id derived from it, and the AEAD that seals
//! room message bodies.
//!
//! # Derivations
//!
//! Everything a room needs is derived from one 32-byte secret with the blake3
//! key-derivation mode, each use under its own context string, so the derived
//! values are independent:
//!
//! * the gossip topic id is `blake3::derive_key("ach room topic id v1", secret)`;
//! * the AEAD key is `blake3::derive_key("ach room message key v1", secret)`.
//!
//! The topic id is **not** secret: anyone who learns it can subscribe to the
//! gossip topic. Confidentiality rests on the ciphertext, never on the topic.
//!
//! # Associated data
//!
//! Every sealed body is bound to `(room_id, sender_id, lamport)` through
//! [`message_aad`], so a ciphertext cannot be replayed into another room,
//! re-attributed to another sender, or moved to another position in the log.
//! The nonce is drawn fresh per message and prepended to the ciphertext.

use aes_gcm::{
    Aes256Gcm, Key, Nonce as GcmNonce,
    aead::{Aead, KeyInit, Payload},
};
use iroh_gossip::TopicId;

use crate::model::{Message, PeerId, RoomId, decode_hex, encode_hex};

/// Number of bytes in a room secret.
pub const SECRET_LEN: usize = 32;

/// Number of bytes in the AEAD nonce.
const NONCE_LEN: usize = 12;

/// Domain separation for the gossip topic derivation.
const TOPIC_CONTEXT: &str = "ach room topic id v1";

/// Domain separation for the message key derivation.
const KEY_CONTEXT: &str = "ach room message key v1";

/// Domain separation prefix for the associated data.
const AAD_DOMAIN: &[u8] = b"ach room message aad v1";

/// A room's 32-byte symmetric key.
///
/// This is the only secret a P1 room has. Its [`Debug`] output is redacted so
/// that a stray `tracing` call or `dbg!` cannot print it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RoomSecret([u8; SECRET_LEN]);

impl RoomSecret {
    /// Draws a fresh secret from the operating system's randomness source.
    pub fn generate() -> Result<Self, CryptoError> {
        let mut bytes = [0u8; SECRET_LEN];
        getrandom::fill(&mut bytes).map_err(|error| CryptoError::Randomness(error.to_string()))?;
        Ok(Self(bytes))
    }

    /// Wraps an already-known secret.
    pub const fn from_bytes(bytes: [u8; SECRET_LEN]) -> Self {
        Self(bytes)
    }

    /// Parses a secret from a byte slice of exactly [`SECRET_LEN`] bytes.
    pub fn try_from_slice(bytes: &[u8]) -> Result<Self, CryptoError> {
        let array: [u8; SECRET_LEN] = bytes.try_into().map_err(|_| CryptoError::InvalidLength {
            expected: SECRET_LEN,
            found: bytes.len(),
        })?;
        Ok(Self(array))
    }

    /// The raw secret bytes.
    pub const fn as_bytes(&self) -> &[u8; SECRET_LEN] {
        &self.0
    }

    /// The gossip topic this room subscribes to.
    ///
    /// Derived, domain-separated and stable; see the module docs. The returned
    /// [`TopicId`] is not a secret.
    pub fn topic_id(&self) -> TopicId {
        TopicId::from_bytes(blake3::derive_key(TOPIC_CONTEXT, &self.0))
    }

    /// Seals `plaintext` under this room key, returning `nonce || ciphertext ||
    /// tag` (a fresh random nonce each call).
    pub fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|error| CryptoError::Randomness(error.to_string()))?;
        let ciphertext = self
            .cipher()
            .encrypt(
                GcmNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| CryptoError::Seal)?;
        let mut sealed = Vec::with_capacity(NONCE_LEN + ciphertext.len());
        sealed.extend_from_slice(&nonce);
        sealed.extend_from_slice(&ciphertext);
        Ok(sealed)
    }

    /// Opens a body produced by [`RoomSecret::seal`], rejecting a body that is
    /// too short, tampered with, or sealed under different associated data.
    pub fn open(&self, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if sealed.len() <= NONCE_LEN {
            return Err(CryptoError::Malformed);
        }
        let (nonce, ciphertext) = sealed.split_at(NONCE_LEN);
        self.cipher()
            .decrypt(
                GcmNonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|_| CryptoError::Open)
    }

    /// Seals a UTF-8 body and renders it as lowercase hex for the log row.
    pub fn seal_body(
        &self,
        room_id: RoomId,
        sender_id: PeerId,
        lamport: u64,
        body: &str,
    ) -> Result<String, CryptoError> {
        let sealed = self.seal(&message_aad(room_id, sender_id, lamport), body.as_bytes())?;
        Ok(encode_hex(&sealed))
    }

    /// Opens a hex-encoded log body, reversing [`RoomSecret::seal_body`].
    pub fn open_body(
        &self,
        room_id: RoomId,
        sender_id: PeerId,
        lamport: u64,
        body: &str,
    ) -> Result<String, CryptoError> {
        let sealed = decode_hex(body).map_err(|_| CryptoError::Malformed)?;
        let plaintext = self.open(&message_aad(room_id, sender_id, lamport), &sealed)?;
        String::from_utf8(plaintext).map_err(|_| CryptoError::NotUtf8)
    }

    fn cipher(&self) -> Aes256Gcm {
        let key = blake3::derive_key(KEY_CONTEXT, &self.0);
        Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key))
    }
}

impl std::fmt::Debug for RoomSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Deliberately opaque: a room secret must never reach a log.
        f.write_str("RoomSecret(<redacted>)")
    }
}

/// The associated data binding a sealed body to its log position.
///
/// Committing to the room, the sender and the Lamport counter means a body
/// cannot be replayed into another room, re-attributed, or re-ordered.
pub fn message_aad(room_id: RoomId, sender_id: PeerId, lamport: u64) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_DOMAIN.len() + 32 + 32 + 8);
    aad.extend_from_slice(AAD_DOMAIN);
    aad.extend_from_slice(room_id.as_bytes());
    aad.extend_from_slice(sender_id.as_bytes());
    aad.extend_from_slice(&lamport.to_be_bytes());
    aad
}

/// Opens a stored room entry, returning a copy whose `body` is the plaintext.
///
/// The stored row keeps the sealed body; this is the only place ciphertext
/// becomes readable, and it fails closed on a wrong key or a tampered body.
pub fn open_message(secret: &RoomSecret, message: &Message) -> Result<Message, CryptoError> {
    let room_id = message.room_id.ok_or(CryptoError::Open)?;
    let body = secret.open_body(room_id, message.sender_id, message.lamport, &message.body)?;
    let mut plaintext = message.clone();
    plaintext.body = body;
    Ok(plaintext)
}

/// Error from room key derivation or the AEAD.
#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    /// The operating system's randomness source failed.
    #[error("could not obtain randomness: {0}")]
    Randomness(String),
    /// A byte string had the wrong length for its type.
    #[error("expected {expected} bytes, found {found}")]
    InvalidLength {
        /// The required length.
        expected: usize,
        /// The length that was found.
        found: usize,
    },
    /// A ciphertext was structurally invalid (too short or not hex).
    #[error("malformed ciphertext")]
    Malformed,
    /// Encryption failed.
    #[error("encryption failed")]
    Seal,
    /// Decryption failed: wrong key, tampered ciphertext or wrong associated data.
    #[error("decryption failed")]
    Open,
    /// The decrypted body was not valid UTF-8.
    #[error("decrypted body is not valid UTF-8")]
    NotUtf8,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids() -> (RoomId, PeerId, PeerId) {
        let key = iroh::SecretKey::generate();
        (
            RoomId::from_bytes([7u8; 32]),
            PeerId::from_public_key(key.public()),
            PeerId::from_public_key(iroh::SecretKey::generate().public()),
        )
    }

    #[test]
    fn a_sealed_body_round_trips_and_is_bound_to_its_position() {
        let (room, alice, bob) = ids();
        let secret = RoomSecret::from_bytes([3u8; 32]);
        let aad = message_aad(room, alice, 5);

        let sealed = secret.seal(&aad, b"hello").unwrap();
        assert_eq!(secret.open(&aad, &sealed).unwrap(), b"hello");

        // A different room, sender or lamport must not open.
        assert!(secret.open(&message_aad(room, alice, 6), &sealed).is_err());
        assert!(secret.open(&message_aad(room, bob, 5), &sealed).is_err());
        assert!(
            secret
                .open(
                    &message_aad(RoomId::from_bytes([8u8; 32]), alice, 5),
                    &sealed
                )
                .is_err()
        );
    }

    #[test]
    fn tampering_with_a_ciphertext_is_rejected() {
        let (room, alice, _) = ids();
        let secret = RoomSecret::from_bytes([4u8; 32]);
        let aad = message_aad(room, alice, 1);

        let mut sealed = secret.seal(&aad, b"secret").unwrap();
        let last = sealed.len() - 1;
        sealed[last] ^= 0x01;
        assert!(secret.open(&aad, &sealed).is_err());

        // Truncated bodies are rejected without panicking.
        assert!(secret.open(&aad, &sealed[..4]).is_err());
        assert!(secret.open(&aad, &[]).is_err());
    }

    #[test]
    fn a_wrong_key_cannot_open() {
        let (room, alice, _) = ids();
        let aad = message_aad(room, alice, 1);
        let sealed = RoomSecret::from_bytes([1u8; 32]).seal(&aad, b"x").unwrap();
        assert!(
            RoomSecret::from_bytes([2u8; 32])
                .open(&aad, &sealed)
                .is_err()
        );
    }

    #[test]
    fn nonces_are_fresh_so_bodies_differ() {
        let (room, alice, _) = ids();
        let secret = RoomSecret::from_bytes([5u8; 32]);
        let aad = message_aad(room, alice, 1);

        let first = secret.seal(&aad, b"same").unwrap();
        let second = secret.seal(&aad, b"same").unwrap();
        assert_ne!(first, second, "a fresh nonce must make the bodies distinct");
        assert_eq!(first.len(), second.len());
    }

    #[test]
    fn the_hex_body_helpers_round_trip() {
        let (room, alice, _) = ids();
        let secret = RoomSecret::from_bytes([9u8; 32]);
        let body = secret.seal_body(room, alice, 2, "hi there").unwrap();
        assert!(body.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(secret.open_body(room, alice, 2, &body).unwrap(), "hi there");
        assert!(secret.open_body(room, alice, 3, &body).is_err());
        assert!(secret.open_body(room, alice, 2, "nothex").is_err());
    }

    #[test]
    fn the_topic_id_is_domain_separated_and_stable() {
        let secret = RoomSecret::from_bytes([6u8; 32]);
        let topic = secret.topic_id();

        // Stable across calls and across a round-trip through bytes.
        assert_eq!(topic, secret.topic_id());
        assert_eq!(topic, RoomSecret::from_bytes([6u8; 32]).topic_id());

        // Independent of the key derivation: a different secret differs, and the
        // topic is not the secret or the message key.
        assert_ne!(topic.as_bytes(), secret.as_bytes());
        assert_ne!(topic, RoomSecret::from_bytes([7u8; 32]).topic_id());
        assert_ne!(
            topic.as_bytes(),
            &blake3::derive_key(KEY_CONTEXT, secret.as_bytes())
        );
    }

    #[test]
    fn a_secret_never_prints_its_bytes() {
        let secret = RoomSecret::from_bytes([0xab; 32]);
        let rendered = format!("{secret:?}");
        assert!(
            !rendered.contains("ab") && !rendered.to_lowercase().contains("171"),
            "the secret leaked through Debug: {rendered}"
        );
    }

    #[test]
    fn a_secret_must_be_exactly_thirty_two_bytes() {
        assert!(RoomSecret::try_from_slice(&[0u8; 32]).is_ok());
        assert!(RoomSecret::try_from_slice(&[0u8; 31]).is_err());
        assert!(RoomSecret::try_from_slice(&[0u8; 33]).is_err());
    }
}
