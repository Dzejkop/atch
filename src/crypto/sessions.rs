//! The Olm sessions with one peer in one room.
//!
//! Kept Matrix-style as a short list, most preferred first: a session that decrypts something
//! (or that we just created) moves to the front, and we always encrypt with the front one. When
//! both sides start a session at the same time, each ends up with both, and they converge on
//! whichever one the other side last used successfully. Beyond [`MAX_SESSIONS`] the least
//! recently used session is dropped.

use vodozemac::olm::{Session, SessionPickle};

use super::{CryptoError, MAX_SESSIONS};

pub struct Sessions {
    list: Vec<Session>,
}

impl Sessions {
    pub fn new() -> Self {
        Self { list: Vec::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.list.len()
    }

    pub(super) fn from_pickles(pickles: &[String], key: &[u8; 32]) -> Result<Self, CryptoError> {
        let list = pickles
            .iter()
            .map(|pickle| {
                SessionPickle::from_encrypted(pickle, key)
                    .map(Session::from_pickle)
                    .map_err(|err| CryptoError::Pickle(err.to_string()))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { list })
    }

    pub(super) fn to_pickles(&self, key: &[u8; 32]) -> Vec<String> {
        self.list
            .iter()
            .map(|session| session.pickle().encrypt(key))
            .collect()
    }

    /// The session to encrypt with.
    pub(super) fn preferred(&mut self) -> Option<&mut Session> {
        self.list.first_mut()
    }

    /// Adds a session as the preferred one.
    pub(super) fn prefer_new(&mut self, session: Session) {
        self.list.insert(0, session);
        self.list.truncate(MAX_SESSIONS);
    }

    /// Makes the session at `index` the preferred one.
    pub(super) fn prefer(&mut self, index: usize) {
        let session = self.list.remove(index);
        self.list.insert(0, session);
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut Session> {
        self.list.iter_mut()
    }

    pub(super) fn contains_session(&self, session_id: &str) -> bool {
        self.list.iter().any(|s| s.session_id() == session_id)
    }
}

impl Default for Sessions {
    fn default() -> Self {
        Self::new()
    }
}
