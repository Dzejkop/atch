//! Sealing and opening [`Envelope`]s.
//!
//! What each recipient's Olm message carries is not just the content key but the key bound to
//! the envelope it opens: content key ‖ room id ‖ envelope id ‖ body-or-nudge. Opening checks all
//! of it, so an Olm message copied into another room's or another envelope's recipient list (or
//! a nudge turned into a message, or back) is [`Opened::Tampered`], also for a body-less nudge,
//! which has no body whose associated data would catch it.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use serde_bytes::{ByteArray, ByteBuf};
use vodozemac::Curve25519PublicKey;
use vodozemac::olm::{OlmMessage, SessionConfig};

use super::{Account, CryptoError, Sessions, random};
use crate::ids::{MemberId, RoomId};
use crate::wire::{Envelope, MemberKeys, Sealed, Wrapped};

/// Domain separation prefix of the body's associated data.
const AAD_CONTEXT: &[u8] = b"atch 2026-12 envelope v1";

/// Length of a wrap's plaintext: content key, room id, envelope id, body-or-nudge flag.
const WRAP_LEN: usize = 32 + 32 + 32 + 1;

/// One member an envelope is sealed for, with our sessions with it in this room.
pub struct Recipient {
    pub member: MemberId,
    pub keys: MemberKeys,
    pub sessions: Sessions,
}

/// What opening an envelope from a peer produced.
#[derive(Debug, PartialEq, Eq)]
pub enum Opened {
    /// The decrypted body.
    Body(Vec<u8>),
    /// A body-less envelope: it only moved our session with the author along.
    Nudge,
    /// The author did not seal it for us (e.g. it was sent before we joined).
    NotForUs,
    /// Our sessions with the author cannot decrypt the key meant for us: they are out of step
    /// (wedged) or the author misbehaves.
    Undecryptable(String),
    /// The key decrypted, but it was wrapped for another envelope (room, id, or body vs nudge),
    /// or the body does not authenticate under it (wrong room, author or id, or tampered
    /// ciphertext). The caller must not keep the session state opening it changed.
    Tampered,
}

impl Account {
    /// Seals `body` (or a nudge, if `None`) as envelope `id` from `author` (in its membership
    /// `generation`) in `room` for every recipient, advancing (or starting) the session with
    /// each. Returns the envelope and the recipients that had to be skipped because their
    /// published keys are unusable.
    pub fn seal(
        &self,
        room: RoomId,
        author: MemberId,
        generation: u64,
        id: [u8; 32],
        body: Option<&[u8]>,
        recipients: &mut [Recipient],
    ) -> Result<(Envelope, Vec<MemberId>), CryptoError> {
        let content_key = random::<32>()?;
        let body = match body {
            Some(plaintext) => {
                let nonce = random::<24>()?;
                let ciphertext = cipher(&content_key)
                    .encrypt(
                        &XNonce::from(nonce),
                        Payload {
                            msg: plaintext,
                            aad: &aad(room, author, &id),
                        },
                    )
                    .map_err(|err| CryptoError::Encrypt(err.to_string()))?;
                Some(Sealed {
                    nonce: ByteArray::new(nonce),
                    ciphertext: ByteBuf::from(ciphertext),
                })
            }
            None => None,
        };

        let wrap = wrap(&content_key, room, &id, body.is_some());
        let mut wrapped = Vec::with_capacity(recipients.len());
        let mut skipped = Vec::new();
        for recipient in recipients.iter_mut() {
            if recipient.sessions.is_empty()
                && self
                    .restart(recipient.member, &recipient.keys, &mut recipient.sessions)
                    .is_err()
            {
                skipped.push(recipient.member);
                continue;
            }
            let Some(session) = recipient.sessions.preferred() else {
                skipped.push(recipient.member);
                continue;
            };
            let message = session
                .encrypt(&wrap)
                .map_err(|err| CryptoError::Encrypt(err.to_string()))?;
            let (kind, ciphertext) = message.to_parts();
            wrapped.push(Wrapped {
                member: ByteArray::new(*recipient.member.as_bytes()),
                kind: kind as u8,
                ciphertext: ByteBuf::from(ciphertext),
            });
        }
        let envelope = Envelope {
            id: ByteArray::new(id),
            generation,
            body,
            recipients: wrapped,
        };
        Ok((envelope, skipped))
    }

    /// Opens an envelope `author` (whose keys are `author_keys`) published in `room`, for us
    /// (`me`), with our sessions with the author in that room. Sessions are only changed by a
    /// successful decryption of the key meant for us.
    pub fn open(
        &mut self,
        room: RoomId,
        author: MemberId,
        author_keys: &MemberKeys,
        me: MemberId,
        envelope: &Envelope,
        sessions: &mut Sessions,
    ) -> Opened {
        let Some(wrapped) = envelope
            .recipients
            .iter()
            .find(|w| w.member.into_array() == *me.as_bytes())
        else {
            return Opened::NotForUs;
        };
        let message = match OlmMessage::from_parts(usize::from(wrapped.kind), &wrapped.ciphertext) {
            Ok(message) => message,
            Err(err) => return Opened::Undecryptable(format!("malformed Olm message: {err}")),
        };
        let wrap = match self.decrypt_key(author, author_keys, &message, sessions) {
            Ok(wrap) => wrap,
            Err(reason) => return Opened::Undecryptable(reason),
        };
        let id = envelope.id.into_array();
        let Some(key) = unwrap(&wrap, room, &id, envelope.body.is_some()) else {
            return Opened::Tampered;
        };
        let Some(sealed) = &envelope.body else {
            return Opened::Nudge;
        };
        cipher(&key)
            .decrypt(
                &XNonce::from(sealed.nonce.into_array()),
                Payload {
                    msg: &sealed.ciphertext,
                    aad: &aad(room, author, &id),
                },
            )
            .map_or(Opened::Tampered, Opened::Body)
    }

    /// Decrypts with the first session that can, else starts an inbound session from a
    /// pre-key message that none of ours belongs to (if the author signed `author_keys`).
    fn decrypt_key(
        &mut self,
        author: MemberId,
        author_keys: &MemberKeys,
        message: &OlmMessage,
        sessions: &mut Sessions,
    ) -> Result<Vec<u8>, String> {
        let found = sessions
            .iter_mut()
            .enumerate()
            .find_map(|(index, session)| session.decrypt(message).ok().map(|key| (index, key)));
        if let Some((index, key)) = found {
            sessions.prefer(index);
            return Ok(key);
        }
        let OlmMessage::PreKey(pre_key) = message else {
            return Err("no session decrypts it".into());
        };
        if sessions.contains_session(&pre_key.session_id()) {
            return Err("its session no longer decrypts it".into());
        }
        author_keys.verify(author).map_err(|err| err.to_string())?;
        let identity = Curve25519PublicKey::from_bytes(author_keys.identity.into_array());
        let created = self
            .inner
            .create_inbound_session(SessionConfig::version_2(), identity, pre_key)
            .map_err(|err| err.to_string())?;
        sessions.prefer_new(created.session);
        Ok(created.plaintext)
    }
}

fn cipher(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(&Key::from(*key))
}

/// The plaintext of each recipient's Olm message: the content key bound to its envelope.
fn wrap(key: &[u8; 32], room: RoomId, id: &[u8; 32], has_body: bool) -> Vec<u8> {
    [
        key.as_slice(),
        room.as_bytes(),
        id.as_slice(),
        &[u8::from(has_body)],
    ]
    .concat()
}

/// The content key in `wrap`, if it was wrapped for this envelope.
fn unwrap(wrap: &[u8], room: RoomId, id: &[u8; 32], has_body: bool) -> Option<[u8; 32]> {
    if wrap.len() != WRAP_LEN {
        return None;
    }
    let (key, context) = wrap.split_at(32);
    let expected = &self::wrap(&[0; 32], room, id, has_body)[32..];
    if context != expected {
        return None;
    }
    key.try_into().ok()
}

fn aad(room: RoomId, author: MemberId, id: &[u8; 32]) -> Vec<u8> {
    [
        AAD_CONTEXT,
        room.as_bytes(),
        author.as_bytes(),
        id.as_slice(),
    ]
    .concat()
}
