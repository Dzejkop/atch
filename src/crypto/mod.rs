//! atch's end-to-end encryption: pure functions over keys, sessions and envelopes, with no
//! network, database or p2panda in sight. This is the only module that touches `vodozemac`.
//!
//! - [`Account`]: one Olm account per identity (Curve25519 identity key plus one fallback key,
//!   never rotated), persisted as an [`AccountSecret`] inside `identity.json`. Its public keys
//!   are published signed by the member key (see `keys.rs`); keys are only used once verified.
//!   Sessions use Olm's version 2 configuration (full 32-byte message MACs; version 1 truncates
//!   them to 8 bytes for compatibility with libolm, which atch does not need).
//! - [`Sessions`]: the Olm double-ratchet sessions with one peer *in one room*. Sessions are
//!   per (room, peer) rather than per peer because each room is its own set of p2panda logs:
//!   everything A encrypts for B in a room then travels in A's single log of that room, which
//!   is delivered in order, so the ratchet never sees messages of two rooms interleaved.
//! - [`Account::seal`] / [`Account::open`]: an [`Envelope`] carries a body encrypted once with
//!   a fresh random content key (XChaCha20-Poly1305, AAD binding room, author and envelope id),
//!   and that key wrapped for every recipient through the pairwise session.
//!
//! Sessions start from the recipient's fallback key (there is no server handing out one-time
//! keys), so the first messages of a session, until the peer replies, have weaker forward
//! secrecy than the ratchet gives afterwards.

mod account;
mod envelope;
mod keys;
mod sessions;

use thiserror::Error;

pub use account::{Account, AccountSecret};
pub use envelope::{Opened, Recipient};
pub use keys::KeySignatureError;
pub use sessions::Sessions;

/// Most sessions kept per (room, peer); the least recently used one is dropped beyond this.
pub const MAX_SESSIONS: usize = 4;

/// Failures that are bugs or corrupted local state, never a peer's doing (a peer's bad input
/// shows up as an [`Opened`] outcome instead).
#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("cannot get random bytes: {0}")]
    Random(String),
    #[error("cannot restore an encryption key or session: {0}")]
    Pickle(String),
    #[error("cannot encrypt: {0}")]
    Encrypt(String),
    #[error("cannot start a session: {0}")]
    Session(String),
    /// Our own records hold keys their member did not sign (they are verified on entry).
    #[error(transparent)]
    UnsignedKeys(#[from] KeySignatureError),
}

/// A fresh random 32-byte id: an envelope id (see [`crate::wire::Envelope::id`]) or a room's
/// nonce (see [`crate::ids::RoomId::derive`]).
pub fn random_id() -> Result<[u8; 32], CryptoError> {
    random()
}

/// A fresh random 32-byte secret key (a file's content key, see [`crate::files`]).
pub fn random_key() -> Result<[u8; 32], CryptoError> {
    random()
}

/// Fresh random bytes from the OS.
fn random<const N: usize>() -> Result<[u8; N], CryptoError> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|err| CryptoError::Random(err.to_string()))?;
    Ok(bytes)
}

#[cfg(test)]
mod tests;
