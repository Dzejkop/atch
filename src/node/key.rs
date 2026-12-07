//! The node's secret signing key: its member id, the signature on every operation it publishes,
//! and the signature that vouches for its published encryption keys
//! (see [`crate::wire::MemberKeys::verify`]).

use p2panda::Credentials;
use p2panda_core::Signature;
use p2panda_core::identity::Signer;
use serde::{Deserialize, Serialize};

use crate::ids::MemberId;
use crate::node::convert;

/// A node's secret credentials, persisted as part of [`crate::identity::Identity`].
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeKey(Credentials);

impl NodeKey {
    pub fn generate() -> Self {
        Self(Credentials::generate())
    }

    /// The member id (public signing key).
    pub fn id(&self) -> MemberId {
        convert::member_from_key(self.0.verifying_key())
    }

    /// An Ed25519 signature of `message` under our member key.
    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        Signer::sign(&self.0, message).to_bytes()
    }

    pub(super) fn credentials(&self) -> Credentials {
        self.0.clone()
    }
}

impl std::fmt::Debug for NodeKey {
    /// Never prints the secret.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeKey({})", self.id().short())
    }
}

/// Whether `signature` is `member`'s (strict) Ed25519 signature of `message`. An id that is not a
/// valid public key verifies nothing.
pub fn verify(member: MemberId, message: &[u8], signature: &[u8; 64]) -> bool {
    convert::key_from_member(member)
        .is_ok_and(|key| key.verify(message, &Signature::from_bytes(signature)))
}
