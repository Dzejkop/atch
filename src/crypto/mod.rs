//! Room key material and the authenticated encryption that guards room messages.
//!
//! P1 holds a single symmetric room key ([`RoomSecret`]); P2 replaces it with MLS
//! group state without changing the log or sync layers (see `plan.md` §7.3). The
//! AEAD is AES-256-GCM, chosen because `aes-gcm` is already in the dependency
//! tree via iroh's TLS stack, so no new cryptographic primitive is introduced.

pub mod room;

pub use room::{CryptoError, RoomSecret, message_aad, open_message};
