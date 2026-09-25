//! Test-only helpers.
//!
//! Kept deliberately dependency-free: a [`TempDir`] is a uniquely named
//! directory under the platform temp dir that removes itself on drop, which is
//! all the hermetic filesystem isolation the unit tests need.

use std::{
    fs,
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicU64, Ordering},
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A unique temporary directory that is deleted when dropped.
pub(crate) struct TempDir {
    path: PathBuf,
}

impl TempDir {
    /// Creates a fresh directory whose name includes `tag`.
    ///
    /// The name is kept short on purpose: the daemon socket lives under this
    /// directory and macOS caps a Unix socket path at 103 bytes.
    pub(crate) fn new(tag: &str) -> std::io::Result<Self> {
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("atch-{}-{unique}-{tag}", process::id()));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    /// The absolute path of the directory.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Joins a relative path onto this directory.
    pub(crate) fn join(&self, rel: impl AsRef<Path>) -> PathBuf {
        self.path.join(rel)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}
