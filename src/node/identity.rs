//! The persisted identity of one data dir.
//!
//! p2panda credentials are two key pairs: an Ed25519 signing key (node id, operation
//! signatures) and an X25519 identity key (key agreement for encrypted spaces). They must
//! always be stored and rotated together: losing either one locks the identity out of every
//! room it is in. Both live in `identity.json` (mode 0600) next to the display name.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use p2panda::Credentials;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::MemberId;
use crate::node::convert;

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
}

/// Secret credentials plus the display name we announce in rooms.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Identity {
    credentials: Credentials,
    name: String,
}

impl Identity {
    /// Creates fresh credentials.
    pub fn generate(name: String) -> Self {
        Self {
            credentials: Credentials::generate(),
            name,
        }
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
        convert::member_from_key(self.credentials.verifying_key())
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn set_name(&mut self, name: String) {
        self.name = name;
    }

    pub(super) fn credentials(&self) -> Credentials {
        self.credentials.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn save_and_load_preserve_both_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("identity.json");
        assert!(Identity::load(&path).unwrap().is_none());

        let identity = Identity::generate("alice".into());
        identity.save(&path).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let loaded = Identity::load(&path).unwrap().unwrap();
        assert_eq!(loaded.id(), identity.id());
        assert_eq!(loaded.name(), "alice");
        assert_eq!(
            loaded.credentials.identity_key().unwrap(),
            identity.credentials.identity_key().unwrap()
        );
    }
}
