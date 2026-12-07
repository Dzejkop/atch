//! The Olm account of one identity and how it is persisted.

use serde::{Deserialize, Serialize};
use serde_bytes::ByteArray;
use vodozemac::Curve25519PublicKey;
use vodozemac::olm::{self, AccountPickle, SessionConfig};

use super::{CryptoError, Sessions, keys, random};
use crate::ids::MemberId;
use crate::node::NodeKey;
use crate::wire::MemberKeys;

/// The persisted form of an [`Account`]: the account's pickle, encrypted with `pickle_key`,
/// which also encrypts this identity's session pickles in `atch.db`. Both live in
/// `identity.json` next to the signing key, so that file stays the one root secret.
#[derive(Clone, Serialize, Deserialize)]
pub struct AccountSecret {
    account: String,
    pickle_key: ByteArray<32>,
    /// Public half of the account's fallback key, the one we publish.
    fallback: ByteArray<32>,
}

impl std::fmt::Debug for AccountSecret {
    /// Never prints key material.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccountSecret(..)")
    }
}

impl AccountSecret {
    /// A new account with fresh identity and fallback keys.
    pub fn generate() -> Result<Self, CryptoError> {
        let mut account = olm::Account::new();
        account.generate_fallback_key();
        let fallback = account
            .fallback_key()
            .into_values()
            .next()
            .ok_or_else(|| CryptoError::Session("no fallback key generated".into()))?;
        let pickle_key = random::<32>()?;
        Ok(Self {
            account: account.pickle().encrypt(&pickle_key),
            pickle_key: ByteArray::new(pickle_key),
            fallback: ByteArray::new(fallback.to_bytes()),
        })
    }
}

/// An identity's Olm account, ready to seal and open envelopes.
///
/// The account itself never changes after creation (no one-time keys, the fallback key is not
/// rotated), so it is never written back; only [`Sessions`] are.
pub struct Account {
    pub(super) inner: olm::Account,
    pickle_key: [u8; 32],
    keys: MemberKeys,
}

impl Account {
    /// Restores the account; its published keys are signed with `member_key`.
    pub fn load(secret: &AccountSecret, member_key: &NodeKey) -> Result<Self, CryptoError> {
        let pickle_key = secret.pickle_key.into_array();
        let pickle = AccountPickle::from_encrypted(&secret.account, &pickle_key)
            .map_err(|err| CryptoError::Pickle(err.to_string()))?;
        let inner = olm::Account::from_pickle(pickle);
        let keys = keys::sign(
            member_key,
            inner.curve25519_key().to_bytes(),
            secret.fallback.into_array(),
        );
        Ok(Self {
            inner,
            pickle_key,
            keys,
        })
    }

    /// Our signed public keys, as published in knocks and relayed by the owner's `Add`.
    pub fn keys(&self) -> MemberKeys {
        self.keys
    }

    /// Restores the sessions with one peer from their encrypted pickles.
    pub fn load_sessions(&self, pickles: &[String]) -> Result<Sessions, CryptoError> {
        Sessions::from_pickles(pickles, &self.pickle_key)
    }

    /// Encrypted pickles of `sessions`, most preferred first.
    pub fn pickle_sessions(&self, sessions: &Sessions) -> Vec<String> {
        sessions.to_pickles(&self.pickle_key)
    }

    /// Starts a fresh outbound session to `peer` (whose signed keys are `keys`) and makes it the
    /// preferred one, e.g. when the existing ones are wedged. The peer switches to it once it
    /// receives a message on it.
    pub fn restart(
        &self,
        peer: MemberId,
        keys: &MemberKeys,
        sessions: &mut Sessions,
    ) -> Result<(), CryptoError> {
        keys.verify(peer)?;
        let session = self
            .inner
            .create_outbound_session(
                SessionConfig::version_2(),
                Curve25519PublicKey::from_bytes(keys.identity.into_array()),
                Curve25519PublicKey::from_bytes(keys.fallback.into_array()),
            )
            .map_err(|err| CryptoError::Session(err.to_string()))?;
        sessions.prefer_new(session);
        Ok(())
    }
}
