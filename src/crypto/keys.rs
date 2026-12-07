//! Self-signed member keys.
//!
//! A member's Olm identity and fallback keys travel in its knock and in the owner's `Add`. The
//! member signs them with its member key (the Ed25519 key that is its member id), so nobody
//! relaying them, in particular the room owner, can substitute keys of its own and read what
//! others encrypt "to" that member. Keys are checked wherever they enter: on a knock, when
//! folding `Create`/`Add` ([`crate::membership`]), and before a session is started with them.

use serde_bytes::ByteArray;
use thiserror::Error;

use crate::ids::MemberId;
use crate::node::{self, NodeKey};
use crate::wire::MemberKeys;

/// Domain separation prefix of the signed message.
const CONTEXT: &[u8] = b"atch 2026-12 member keys v1";

/// The keys are not signed by the member they are claimed for.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("keys are not signed by member {0}")]
pub struct KeySignatureError(pub MemberId);

impl MemberKeys {
    /// Checks that `member` signed these keys.
    pub fn verify(&self, member: MemberId) -> Result<(), KeySignatureError> {
        let message = signed_message(member, &self.identity, &self.fallback);
        if node::verify(member, &message, &self.signature) {
            Ok(())
        } else {
            Err(KeySignatureError(member))
        }
    }
}

/// Our keys, signed by our member key.
pub(super) fn sign(key: &NodeKey, identity: [u8; 32], fallback: [u8; 32]) -> MemberKeys {
    let message = signed_message(key.id(), &identity, &fallback);
    MemberKeys {
        identity: ByteArray::new(identity),
        fallback: ByteArray::new(fallback),
        signature: ByteArray::new(key.sign(&message)),
    }
}

/// context ‖ member id ‖ identity key ‖ fallback key: binding the keys to the member, so a
/// signature cannot be replayed for someone else.
fn signed_message(member: MemberId, identity: &[u8; 32], fallback: &[u8; 32]) -> Vec<u8> {
    [CONTEXT, member.as_bytes(), identity, fallback].concat()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_keys_verify_for_their_member_only() {
        let (alice, bob) = (NodeKey::generate(), NodeKey::generate());
        let keys = sign(&alice, [1; 32], [2; 32]);
        assert_eq!(keys.verify(alice.id()), Ok(()));
        assert_eq!(
            keys.verify(bob.id()),
            Err(KeySignatureError(bob.id())),
            "wrong member"
        );
        let not_a_key = MemberId::from_bytes([0xff; 32]);
        assert!(keys.verify(not_a_key).is_err());
    }

    #[test]
    fn tampered_keys_do_not_verify() {
        let alice = NodeKey::generate();
        let keys = sign(&alice, [1; 32], [2; 32]);
        let mut identity = keys;
        identity.identity = ByteArray::new([3; 32]);
        assert!(identity.verify(alice.id()).is_err());
        let mut fallback = keys;
        fallback.fallback = ByteArray::new([3; 32]);
        assert!(fallback.verify(alice.id()).is_err());
        let mut signature = keys;
        signature.signature[0] ^= 1;
        assert!(signature.verify(alice.id()).is_err());

        // A signature by someone else (say, the owner) over the same keys does not do either.
        let owner = NodeKey::generate();
        let mut resigned = keys;
        resigned.signature = sign(&owner, [1; 32], [2; 32]).signature;
        assert!(resigned.verify(alice.id()).is_err());
    }
}
