//! Resolved on-disk locations for the daemon.
//!
//! The base directory is `ATCH_DATA_DIR` when set, otherwise the platform data
//! directory from the [`directories`] crate (`~/.local/share/atch` on Linux,
//! `~/Library/Application Support/atch` on macOS).
//!
//! The Unix socket lives inside the data directory rather than in an
//! `XDG_RUNTIME_DIR`, because macOS has no such directory. That makes the
//! socket path length a real constraint: `sockaddr_un.sun_path` is 104 bytes on
//! macOS and 108 on Linux, *including* the terminating NUL, so the usable limit
//! is [`MAX_SOCKET_PATH`]. [`Paths::with_data_dir`] rejects a base that would
//! exceed it, and `ATCH_DATA_DIR` is the escape hatch.

use std::{
    fs::{self, DirBuilder, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use directories::ProjectDirs;

/// Environment variable that overrides the data directory.
pub const DATA_DIR_ENV: &str = "ATCH_DATA_DIR";

/// Longest socket path we allow, in bytes.
///
/// Conservative across platforms: macOS `sun_path` is 104 bytes including the
/// NUL, so 103 is the largest usable path.
pub const MAX_SOCKET_PATH: usize = 103;

const DB_NAME: &str = "atch.db";
const SOCKET_NAME: &str = "daemon.sock";
const PID_NAME: &str = "daemon.pid";
const PORT_NAME: &str = "endpoint.port";

const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;

/// The resolved set of paths a daemon instance uses.
#[derive(Debug, Clone)]
pub struct Paths {
    data_dir: PathBuf,
    db_file: PathBuf,
    socket_file: PathBuf,
    pid_file: PathBuf,
    port_file: PathBuf,
}

impl Paths {
    /// Resolves paths from the environment, honouring [`DATA_DIR_ENV`].
    pub fn resolve() -> Result<Self, PathError> {
        match std::env::var_os(DATA_DIR_ENV) {
            Some(base) => Self::with_data_dir(base),
            None => {
                let dirs = ProjectDirs::from("", "", "atch").ok_or(PathError::NoDataDir)?;
                Self::with_data_dir(dirs.data_dir())
            }
        }
    }

    /// Resolves paths under an explicit base directory.
    pub fn with_data_dir(base: impl Into<PathBuf>) -> Result<Self, PathError> {
        let data_dir = base.into();
        let socket_file = data_dir.join(SOCKET_NAME);
        let socket_len = socket_file.as_os_str().as_encoded_bytes().len();
        if socket_len > MAX_SOCKET_PATH {
            return Err(PathError::SocketPathTooLong {
                path: socket_file,
                len: socket_len,
                max: MAX_SOCKET_PATH,
            });
        }
        Ok(Self {
            db_file: data_dir.join(DB_NAME),
            pid_file: data_dir.join(PID_NAME),
            port_file: data_dir.join(PORT_NAME),
            socket_file,
            data_dir,
        })
    }

    /// The base directory holding the database, pid and lock files.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The SQLite database file.
    pub fn db_file(&self) -> &Path {
        &self.db_file
    }

    /// The Unix domain socket the daemon listens on.
    pub fn socket_file(&self) -> &Path {
        &self.socket_file
    }

    /// The pidfile used for daemon liveness checks.
    pub fn pid_file(&self) -> &Path {
        &self.pid_file
    }

    /// The file recording the endpoint's UDP port, so the ticket printed by
    /// `atch init` still points at the daemon once it starts.
    pub fn port_file(&self) -> &Path {
        &self.port_file
    }

    /// Creates the data directory (mode 0700) if needed and tightens an existing
    /// one. Parent directories are left at the platform default.
    pub fn ensure_data_dir(&self) -> Result<(), PathError> {
        DirBuilder::new()
            .recursive(true)
            .mode(DIR_MODE)
            .create(&self.data_dir)
            .map_err(|e| PathError::io(&self.data_dir, e))?;
        fs::set_permissions(&self.data_dir, fs::Permissions::from_mode(DIR_MODE))
            .map_err(|e| PathError::io(&self.data_dir, e))
    }

    /// Creates the database file (mode 0600) if needed and tightens an existing
    /// one. The file is left empty; [`crate::db`] initialises the schema.
    pub fn ensure_db_file(&self) -> Result<(), PathError> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .mode(FILE_MODE)
            .open(&self.db_file)
            .map_err(|e| PathError::io(&self.db_file, e))?;
        fs::set_permissions(&self.db_file, fs::Permissions::from_mode(FILE_MODE))
            .map_err(|e| PathError::io(&self.db_file, e))
    }
}

/// Error from resolving or preparing on-disk locations.
#[derive(Debug, thiserror::Error)]
pub enum PathError {
    /// No home/data directory could be determined.
    #[error("could not determine a data directory; set {DATA_DIR_ENV}")]
    NoDataDir,
    /// The data directory is too deep for a Unix socket.
    #[error(
        "socket path is {len} bytes, over the {max}-byte Unix socket limit; \
         set {DATA_DIR_ENV} to a shorter directory (offending path: {})",
        path.display()
    )]
    SocketPathTooLong {
        /// The path that was too long.
        path: PathBuf,
        /// Its length in bytes.
        len: usize,
        /// The maximum allowed length.
        max: usize,
    },
    /// A filesystem operation failed.
    #[error("filesystem error for {}", path.display())]
    Io {
        /// The path being operated on.
        path: PathBuf,
        /// The underlying cause.
        #[source]
        source: io::Error,
    },
}

impl PathError {
    fn io(path: &Path, source: io::Error) -> Self {
        Self::Io {
            path: path.to_path_buf(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    fn mode_of(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn paths_are_nested_under_the_base() {
        let tmp = TempDir::new("paths-nested").unwrap();
        let paths = Paths::with_data_dir(tmp.path()).unwrap();
        assert_eq!(paths.data_dir(), tmp.path());
        assert_eq!(paths.db_file(), tmp.join("atch.db"));
        assert_eq!(paths.socket_file(), tmp.join("daemon.sock"));
        assert_eq!(paths.pid_file(), tmp.join("daemon.pid"));
        assert_eq!(paths.port_file(), tmp.join("endpoint.port"));
    }

    #[test]
    fn default_resolution_succeeds_on_this_platform() {
        // Exercises the non-override branch; the override branch is covered by
        // `with_data_dir` above (mutating the environment in a test is unsafe).
        assert!(Paths::resolve().is_ok());
    }

    #[test]
    fn an_over_long_socket_path_is_rejected() {
        let tmp = TempDir::new("paths-long").unwrap();
        let deep = tmp.join("a".repeat(80)).join("b".repeat(80));
        let err = Paths::with_data_dir(deep).unwrap_err();
        assert!(matches!(err, PathError::SocketPathTooLong { .. }));
    }

    #[test]
    fn ensure_data_dir_creates_a_private_directory() {
        let tmp = TempDir::new("paths-dir").unwrap();
        let base = tmp.join("state");
        let paths = Paths::with_data_dir(&base).unwrap();

        paths.ensure_data_dir().unwrap();
        assert!(base.is_dir());
        assert_eq!(mode_of(&base), DIR_MODE);

        // Idempotent, and it tightens a directory that was created loosely.
        fs::set_permissions(&base, fs::Permissions::from_mode(0o755)).unwrap();
        paths.ensure_data_dir().unwrap();
        assert_eq!(mode_of(&base), DIR_MODE);
    }

    #[test]
    fn ensure_db_file_creates_a_private_file() {
        let tmp = TempDir::new("paths-db").unwrap();
        let paths = Paths::with_data_dir(tmp.path()).unwrap();
        paths.ensure_data_dir().unwrap();

        paths.ensure_db_file().unwrap();
        assert_eq!(mode_of(paths.db_file()), FILE_MODE);

        // Idempotent, and it tightens a file that was created loosely.
        fs::set_permissions(paths.db_file(), fs::Permissions::from_mode(0o644)).unwrap();
        paths.ensure_db_file().unwrap();
        assert_eq!(mode_of(paths.db_file()), FILE_MODE);
        assert!(fs::metadata(paths.db_file()).unwrap().len() == 0);
    }
}
