//! The blobs endpoint's persisted secret key.
//!
//! File offers name the endpoint by its id, so the key must survive restarts: otherwise files
//! offered before a restart could no longer be fetched from us. It is not part of the identity
//! (losing it only breaks fetching of files offered so far) and is not the member key: a second
//! endpoint with the node's id would confuse relays and discovery.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use iroh::SecretKey;

use super::BlobsError;

/// Loads the key at `path`, creating it (mode 0600) if it does not exist yet.
pub(super) fn load_or_create(path: &Path) -> Result<SecretKey, BlobsError> {
    let key_err = |source| BlobsError::Key {
        path: path.to_owned(),
        source,
    };
    match fs::read(path) {
        Ok(bytes) => {
            let bytes = <[u8; 32]>::try_from(bytes).map_err(|_| {
                key_err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "not a 32-byte key",
                ))
            })?;
            Ok(SecretKey::from_bytes(&bytes))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let key = SecretKey::generate();
            let tmp = path.with_extension("tmp");
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&tmp)
                .map_err(key_err)?;
            file.write_all(&key.to_bytes()).map_err(key_err)?;
            file.sync_all().map_err(key_err)?;
            fs::rename(&tmp, path).map_err(key_err)?;
            Ok(key)
        }
        Err(err) => Err(key_err(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_is_created_once_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blobs.key");
        let first = load_or_create(&path).unwrap();
        assert_eq!(load_or_create(&path).unwrap().public(), first.public());
        fs::write(&path, b"short").unwrap();
        assert!(load_or_create(&path).is_err());
    }
}
