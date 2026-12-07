//! The data directory ("home") of one atch identity.
//!
//! Everything an instance owns lives under one directory so several agents can run side by
//! side on one machine, each with its own `--home` / `ATCH_HOME`:
//!
//! ```text
//! identity.json   secret keys (node key, Olm account) + display name (0600)
//! atch.db         messages, rooms, members, invites (plaintext SQLite); Olm sessions (encrypted
//!                 under a key in identity.json)
//! p2panda.db      p2panda's operations (encrypted message bodies, plaintext membership)
//! blobs/          iroh-blobs store of the files we offered: their paths and hash trees, never
//!                 their content (created by the first offer)
//! blobs.key       secret key of the endpoint that serves and fetches blobs (0600)
//! blobs.port      UDP ports that endpoint rebinds after a restart
//! daemon.sock     RPC socket (0600)
//! daemon.lock     held by the running daemon
//! daemon.start.lock  held by a CLI while it starts the daemon
//! daemon.log      stderr of a detached daemon
//! ```
//!
//! Unix socket paths are limited to ~104 bytes (macOS) / 108 (Linux). When `daemon.sock`
//! inside a deep home would exceed that, the socket goes to a private per-user directory
//! instead, `$XDG_RUNTIME_DIR/atch/` or else `/tmp/atch-<uid>/`, as `atch-<hash of home>.sock`.
//! That directory must be ours, mode 0700 and not a symlink, so nobody else can put a socket
//! where our CLI will look for the daemon; both the daemon and the client check this (and the
//! RPC layer also checks the peer's uid on every connection).

use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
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
    #[error("{path} is not a private directory: {reason}")]
    NotPrivate { path: PathBuf, reason: String },
}

/// Resolved locations inside one data directory.
#[derive(Clone, Debug)]
pub struct Home {
    root: PathBuf,
    socket: PathBuf,
    /// The private directory holding the socket, when it is not inside `root`.
    socket_dir: Option<PathBuf>,
}

/// The current process's user id.
pub fn current_uid() -> u32 {
    rustix::process::getuid().as_raw()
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
        let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from);
        let (socket, socket_dir) = socket_path(&root, runtime_dir, current_uid())?;
        Ok(Self {
            root,
            socket,
            socket_dir,
        })
    }

    /// Creates the socket's private directory if the socket lives outside the data dir, and
    /// checks it is ours alone. For the daemon, before binding.
    pub fn prepare_socket_dir(&self) -> Result<(), HomeError> {
        let Some(dir) = &self.socket_dir else {
            return Ok(());
        };
        match DirBuilder::new().mode(0o700).create(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(source) => {
                return Err(HomeError::Create {
                    path: dir.clone(),
                    source,
                });
            }
        }
        verify_private_dir(dir, current_uid())
    }

    /// Checks the socket's private directory, if it exists. For clients, before connecting
    /// (a missing directory just means no daemon is running).
    pub fn check_socket_dir(&self) -> Result<(), HomeError> {
        match &self.socket_dir {
            Some(dir) if fs::symlink_metadata(dir).is_ok() => {
                verify_private_dir(dir, current_uid())
            }
            _ => Ok(()),
        }
    }

    /// Creates the directory tree with owner-only permissions.
    pub fn ensure(&self) -> Result<(), HomeError> {
        let dir = &self.root;
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .and_then(|()| fs::set_permissions(dir, fs::Permissions::from_mode(0o700)))
            .map_err(|source| HomeError::Create {
                path: dir.clone(),
                source,
            })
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

    pub fn blobs_dir(&self) -> PathBuf {
        self.root.join("blobs")
    }

    pub fn blobs_key(&self) -> PathBuf {
        self.root.join("blobs.key")
    }

    pub fn socket(&self) -> PathBuf {
        self.socket.clone()
    }

    pub fn lock_file(&self) -> PathBuf {
        self.root.join("daemon.lock")
    }

    /// Taken by a CLI while it starts the daemon, so parallel CLIs do not race.
    pub fn start_lock_file(&self) -> PathBuf {
        self.root.join("daemon.start.lock")
    }

    pub fn log_file(&self) -> PathBuf {
        self.root.join("daemon.log")
    }
}

/// The socket path for `root`, and the private directory it is in if that is not `root`.
fn socket_path(
    root: &Path,
    runtime_dir: Option<PathBuf>,
    uid: u32,
) -> Result<(PathBuf, Option<PathBuf>), HomeError> {
    let inside = root.join("daemon.sock");
    if inside.as_os_str().len() <= MAX_SOCKET_PATH {
        return Ok((inside, None));
    }
    let digest = blake3::hash(root.as_os_str().as_encoded_bytes());
    let name = format!("atch-{}.sock", &digest.to_hex()[..16]);
    let dirs = runtime_dir
        .map(|dir| dir.join("atch"))
        .into_iter()
        .chain([PathBuf::from(format!("/tmp/atch-{uid}"))]);
    dirs.map(|dir| (dir.join(&name), Some(dir)))
        .find(|(path, _)| path.as_os_str().len() <= MAX_SOCKET_PATH)
        .ok_or(HomeError::SocketPathTooLong)
}

/// Checks that `dir` is a real directory (not a symlink) owned by `uid` that nobody else can
/// enter or write to.
fn verify_private_dir(dir: &Path, uid: u32) -> Result<(), HomeError> {
    let not_private = |reason: String| HomeError::NotPrivate {
        path: dir.to_owned(),
        reason,
    };
    let meta = fs::symlink_metadata(dir).map_err(|err| not_private(err.to_string()))?;
    if meta.file_type().is_symlink() {
        return Err(not_private("it is a symlink".into()));
    }
    if !meta.is_dir() {
        return Err(not_private("it is not a directory".into()));
    }
    if meta.uid() != uid {
        return Err(not_private(format!(
            "owned by uid {}, not {uid}",
            meta.uid()
        )));
    }
    if meta.mode() & 0o077 != 0 {
        return Err(not_private(format!(
            "mode {:o} lets others in",
            meta.mode() & 0o777
        )));
    }
    Ok(())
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
    fn deep_homes_get_a_short_distinct_socket_in_a_per_user_dir() {
        let deep = PathBuf::from("/x").join("y".repeat(120));
        let (a, dir_a) = socket_path(&deep.join("a"), None, 1234).unwrap();
        let (b, dir_b) = socket_path(&deep.join("b"), None, 1234).unwrap();
        assert!(a.as_os_str().len() <= MAX_SOCKET_PATH);
        assert_ne!(a, b);
        assert_eq!(dir_a.as_deref(), Some(Path::new("/tmp/atch-1234")));
        assert_eq!(dir_a, dir_b);
        assert_eq!(a.parent(), dir_a.as_deref());

        let (c, dir_c) = socket_path(&deep.join("a"), Some("/run/user/1234".into()), 1234).unwrap();
        assert_eq!(dir_c.as_deref(), Some(Path::new("/run/user/1234/atch")));
        assert_eq!(c.parent(), dir_c.as_deref());
        // A runtime dir too deep to fit falls back to /tmp.
        let too_deep = PathBuf::from("/r").join("z".repeat(100));
        let (_, dir_d) = socket_path(&deep.join("a"), Some(too_deep), 1234).unwrap();
        assert_eq!(dir_d.as_deref(), Some(Path::new("/tmp/atch-1234")));
    }

    #[test]
    fn only_private_directories_are_trusted() {
        let base = tempfile::tempdir().unwrap();
        let uid = current_uid();

        let good = base.path().join("good");
        DirBuilder::new().mode(0o700).create(&good).unwrap();
        verify_private_dir(&good, uid).unwrap();
        assert!(
            verify_private_dir(&good, uid + 1).is_err(),
            "someone else's"
        );

        let open = base.path().join("open");
        DirBuilder::new().mode(0o755).create(&open).unwrap();
        fs::set_permissions(&open, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(verify_private_dir(&open, uid).is_err());

        let link = base.path().join("link");
        std::os::unix::fs::symlink(&good, &link).unwrap();
        assert!(verify_private_dir(&link, uid).is_err());

        let file = base.path().join("file");
        fs::write(&file, b"").unwrap();
        assert!(verify_private_dir(&file, uid).is_err());
    }

    #[test]
    fn the_daemon_creates_the_socket_dir_private_and_refuses_a_planted_one() {
        let base = tempfile::tempdir().unwrap();
        let dir = base.path().join("atch");
        let home = Home {
            root: base.path().join("home"),
            socket: dir.join("atch-0123.sock"),
            socket_dir: Some(dir.clone()),
        };
        home.check_socket_dir().unwrap();
        home.prepare_socket_dir().unwrap();
        let mode = fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        home.check_socket_dir().unwrap();

        // Someone pre-created it world-writable (or as a symlink): refuse it.
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o777)).unwrap();
        assert!(home.prepare_socket_dir().is_err());
        assert!(home.check_socket_dir().is_err());
        fs::remove_dir(&dir).unwrap();
        let elsewhere = base.path().join("elsewhere");
        DirBuilder::new().mode(0o700).create(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, &dir).unwrap();
        assert!(home.prepare_socket_dir().is_err());
    }
}
