//! The persisted identity of one data dir.
//!
//! An identity is the node's signing key (its member id; it signs every operation) plus the Olm
//! account that encrypts messages to and from it. Both are secret and belong together: losing
//! either locks the identity out of its rooms. They live in `identity.json` (mode 0600) next to
//! the display name; this file is the data dir's root secret.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::crypto::{AccountSecret, CryptoError};
use crate::ids::MemberId;
use crate::node::NodeKey;

/// Problems reading or writing `identity.json`.
#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("cannot read {path}: {source}")]
    Read { path: PathBuf, source: io::Error },
    #[error("cannot write {path}: {source}")]
    Write { path: PathBuf, source: io::Error },
    #[error("{path} is corrupted: {source}")]
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error(transparent)]
    Crypto(#[from] CryptoError),
}

/// Secret keys plus the display name we announce in rooms.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Identity {
    node: NodeKey,
    olm: AccountSecret,
    name: String,
}

impl Identity {
    /// Creates fresh keys.
    pub fn generate(name: String) -> Result<Self, IdentityError> {
        Ok(Self {
            node: NodeKey::generate(),
            olm: AccountSecret::generate()?,
            name,
        })
    }

    /// Loads the identity, or `None` if `path` does not exist (not initialised yet).
    pub fn load(path: &Path) -> Result<Option<Self>, IdentityError> {
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(source) => {
                return Err(IdentityError::Read {
                    path: path.to_owned(),
                    source,
                });
            }
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|source| IdentityError::Parse {
                path: path.to_owned(),
                source,
            })
    }

    /// Atomically writes the identity with owner-only permissions.
    pub fn save(&self, path: &Path) -> Result<(), IdentityError> {
        let write_err = |source| IdentityError::Write {
            path: path.to_owned(),
            source,
        };
        let json = serde_json::to_vec_pretty(self).map_err(|e| write_err(e.into()))?;
        let tmp = path.with_extension("json.tmp");
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .map_err(write_err)?;
        file.write_all(&json).map_err(write_err)?;
        file.sync_all().map_err(write_err)?;
        fs::rename(&tmp, path).map_err(write_err)
    }

    /// Our member id (public signing key).
    pub fn id(&self) -> MemberId {
        self.node.id()
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn set_name(&mut self, name: String) {
        self.name = name;
    }

    pub fn node_key(&self) -> &NodeKey {
        &self.node
    }

    pub fn olm(&self) -> &AccountSecret {
        &self.olm
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::crypto::Account;

    #[test]
    fn save_and_load_preserve_all_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.json");
        assert!(Identity::load(&path).unwrap().is_none());

        let identity = Identity::generate("alice".into()).unwrap();
        identity.save(&path).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let loaded = Identity::load(&path).unwrap().unwrap();
        assert_eq!(loaded.id(), identity.id());
        assert_eq!(loaded.name(), "alice");
        assert_eq!(
            Account::load(loaded.olm(), loaded.node_key())
                .unwrap()
                .keys(),
            Account::load(identity.olm(), identity.node_key())
                .unwrap()
                .keys()
        );
    }
}
