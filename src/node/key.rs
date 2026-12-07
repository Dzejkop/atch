//! The node's secret signing key: its member id, and the signature on every operation it
//! publishes.

use p2panda::Credentials;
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
