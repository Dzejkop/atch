//! The data directory ("home") of one atch identity.
//!
//! Everything an instance owns lives under one directory so several agents can run side by
//! side on one machine, each with its own `--home` / `ATCH_HOME`:
//!
//! ```text
//! identity.json   secret keys + display name (0600)
//! atch.db         atch's messages, rooms, members, invites (plaintext SQLite)
//! p2panda.db      p2panda's operations, group/encryption state and key secrets
//! files/          received and sent file contents, by message id
//! daemon.sock     RPC socket (0600)
//! daemon.lock     held by the running daemon
//! daemon.log      stderr of a detached daemon
//! ```
//!
//! Unix socket paths are limited to ~104 bytes (macOS) / 108 (Linux). When `daemon.sock`
//! inside a deep home would exceed that, the socket goes to `$XDG_RUNTIME_DIR` (or `/tmp`)
//! as `atch-<hash of home>.sock` instead; it is still mode 0600.

use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use thiserror::Error;

/// Unix socket paths are limited to ~104 bytes on macOS and 108 on Linux (including NUL).
const MAX_SOCKET_PATH: usize = 100;

/// Problems locating or creating the data directory.
#[derive(Debug, Error)]
pub enum HomeError {
    #[error("cannot determine a default data directory; pass --home or set ATCH_HOME")]
    NoDefault,
    #[error("cannot find a short enough path for the daemon socket; use a shorter --home")]
    SocketPathTooLong,
    #[error("cannot create {path}: {source}")]
    Create { path: PathBuf, source: io::Error },
}

/// Resolved locations inside one data directory.
#[derive(Clone, Debug)]
pub struct Home {
    root: PathBuf,
    socket: PathBuf,
}

impl Home {
    /// Uses `explicit` if given, else the platform data dir (e.g. `~/.local/share/atch`).
    pub fn resolve(explicit: Option<PathBuf>) -> Result<Self, HomeError> {
        let root = match explicit {
            Some(path) => path,
            None => directories::ProjectDirs::from("", "", "atch")
                .ok_or(HomeError::NoDefault)?
                .data_dir()
                .to_path_buf(),
        };
        let root = std::path::absolute(&root).unwrap_or(root);
        let socket = socket_path(&root)?;
        Ok(Self { root, socket })
    }

    /// Creates the directory tree with owner-only permissions.
    pub fn ensure(&self) -> Result<(), HomeError> {
        for dir in [self.root.clone(), self.files_dir()] {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&dir)
                .and_then(|()| fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)))
                .map_err(|source| HomeError::Create { path: dir, source })?;
        }
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn identity_file(&self) -> PathBuf {
        self.root.join("identity.json")
    }

    pub fn atch_db(&self) -> PathBuf {
        self.root.join("atch.db")
    }

    pub fn p2panda_db(&self) -> PathBuf {
        self.root.join("p2panda.db")
    }

    pub fn files_dir(&self) -> PathBuf {
        self.root.join("files")
    }

    pub fn socket(&self) -> PathBuf {
        self.socket.clone()
    }

    pub fn lock_file(&self) -> PathBuf {
        self.root.join("daemon.lock")
    }

    pub fn log_file(&self) -> PathBuf {
        self.root.join("daemon.log")
    }
}

fn socket_path(root: &Path) -> Result<PathBuf, HomeError> {
    let inside = root.join("daemon.sock");
    if inside.as_os_str().len() <= MAX_SOCKET_PATH {
        return Ok(inside);
    }
    let digest = blake3::hash(root.as_os_str().as_encoded_bytes());
    let name = format!("atch-{}.sock", &digest.to_hex()[..16]);
    let dirs = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .into_iter()
        .chain([PathBuf::from("/tmp")]);
    dirs.map(|dir| dir.join(&name))
        .find(|path| path.as_os_str().len() <= MAX_SOCKET_PATH)
        .ok_or(HomeError::SocketPathTooLong)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_homes_keep_the_socket_inside() {
        let home = Home::resolve(Some("/tmp/a".into())).unwrap();
        assert_eq!(home.socket(), Path::new("/tmp/a/daemon.sock"));
    }

    #[test]
    fn deep_homes_get_a_short_distinct_socket() {
        let deep = PathBuf::from("/x").join("y".repeat(120));
        let a = Home::resolve(Some(deep.join("a"))).unwrap();
        let b = Home::resolve(Some(deep.join("b"))).unwrap();
        assert!(a.socket().as_os_str().len() <= MAX_SOCKET_PATH);
        assert_ne!(a.socket(), b.socket());
    }
}
