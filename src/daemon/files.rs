//! Files: offering ours, and saving others' straight from their sender to where the caller says.
//!
//! Sending makes the file fetchable by its hash where it is (see [`crate::blobs`]: by
//! reference, nothing is copied) and publishes a [`Wire::File`] offer, sealed like any message,
//! carrying the file's name, size, hash and our blobs endpoint's address. Receivers store the
//! offer as a message (see `receive.rs`) and fetch nothing until asked.
//!
//! `file save` streams the content from the sender, which must be online with the file still
//! unchanged at the path it was sent from, into a new temporary file (mode 0600) next to the
//! target, verified against the hash as it arrives, and links it into place only once all of it
//! arrived, never replacing anything at the target; the temporary file is removed whatever
//! happens. Nothing is written under the data dir. Saving a file we sent ourselves is refused:
//! atch has no copy of it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_bytes::ByteArray;
use tokio::time::Instant;

use super::Daemon;
use super::errors::{internal, invalid};
use crate::blobs::BlobsError;
use crate::crypto;
use crate::files;
use crate::ids::{MessageId, RoomId};
use crate::model::Message;
use crate::rpc::{ErrorKind, FileSaved, RpcError};
use crate::store::{NewMessage, StoredFile, now_ms};
use crate::wire::{self, Wire};

/// How long `file save` waits for the content unless the request says otherwise.
const SAVE_TIMEOUT: Duration = Duration::from_secs(60);

impl Daemon {
    /// Offers the file at `path` in `room`, serving it from there.
    pub(super) async fn send_file(
        &self,
        room: RoomId,
        path: &Path,
        caption: Option<String>,
    ) -> Result<Message, RpcError> {
        if !path.is_absolute() {
            return Err(invalid("file path must be absolute"));
        }
        let metadata = tokio::fs::metadata(path)
            .await
            .map_err(|err| invalid(format!("cannot read {}: {err}", path.display())))?;
        if !metadata.is_file() {
            return Err(invalid(format!("{} is not a regular file", path.display())));
        }
        let (blob, size) = self.blobs.offer(path).await?;
        let name = files::sanitize_name(&path.file_name().unwrap_or_default().to_string_lossy());
        let provider = self.blobs.provider();
        let offer = Wire::File {
            name: name.clone(),
            size,
            blob: ByteArray::new(*blob.as_bytes()),
            provider: provider.clone(),
            caption: caption.clone(),
        };
        let envelope = crypto::random_id()?;
        let new = NewMessage {
            id: MessageId::derive(room, self.me(), &envelope),
            room,
            author: self.me(),
            sent_at_ms: now_ms(),
            text: caption,
            file: Some(StoredFile {
                name,
                size,
                blob,
                provider,
            }),
        };
        self.send_message(room, envelope, wire::encode(&offer)?, new)
            .await?
            .ok_or_else(|| internal("sent message vanished"))
    }

    /// Fetches a message's file from its sender into `out` (an absolute file path, or a
    /// directory to put it in under its offered name), waiting up to `timeout_ms` (default
    /// [`SAVE_TIMEOUT`]).
    pub(super) async fn file_save(
        &self,
        id: MessageId,
        out: &Path,
        timeout_ms: Option<u64>,
    ) -> Result<FileSaved, RpcError> {
        let deadline = Instant::now() + timeout_ms.map_or(SAVE_TIMEOUT, Duration::from_millis);
        let message = self
            .store
            .message(id)
            .await?
            .ok_or_else(|| RpcError::new(ErrorKind::NotFound, "message not found"))?;
        let (Some(info), Some(file)) = (message.file, self.store.file(id).await?) else {
            return Err(invalid(format!("message {} has no file", id.short())));
        };
        if message.mine {
            return Err(invalid(format!(
                "you sent `{}` yourself; atch keeps no copy of it (it is served from the path \
                 you sent it from)",
                file.name
            )));
        }
        if !out.is_absolute() {
            return Err(invalid("output path must be absolute"));
        }
        let target = if out.is_dir() {
            out.join(&file.name)
        } else {
            out.to_owned()
        };
        if std::fs::symlink_metadata(&target).is_ok() {
            return Err(already_exists(&target));
        }
        write_new(&target, async |output| {
            self.blobs
                .fetch(file.blob, file.size, &file.provider, output, deadline)
                .await
                .map_err(|err| fetch_error(&file, &target, err))
        })
        .await?;
        Ok(FileSaved {
            path: target,
            file: info,
        })
    }
}

/// What a failed fetch means for the caller.
fn fetch_error(file: &StoredFile, target: &Path, err: BlobsError) -> RpcError {
    match err {
        BlobsError::InvalidProvider(_)
        | BlobsError::Unreachable(_)
        | BlobsError::Transfer(_)
        | BlobsError::WrongSize { .. } => RpcError::new(
            ErrorKind::Unavailable,
            format!(
                "cannot fetch `{}` from its sender: {err}. The sender must be online, with the \
                 file unchanged where it sent it from; try again later",
                file.name
            ),
        ),
        BlobsError::TimedOut => RpcError::new(
            ErrorKind::Timeout,
            format!(
                "`{}` did not arrive in time; nothing was saved (try a longer --timeout)",
                file.name
            ),
        ),
        err => internal(format!("cannot save {}: {err}", target.display())),
    }
}

/// Creates `target` with the content `write` produces, all or nothing: `write` fills a new
/// temporary file in the same directory, which is then hard-linked to `target`. Neither step
/// follows or replaces anything already there (`O_CREAT | O_EXCL`, and `link` fails if the
/// target name exists, even as a dangling symlink).
async fn write_new(
    target: &Path,
    write: impl AsyncFnOnce(&mut tokio::fs::File) -> Result<(), RpcError>,
) -> Result<(), RpcError> {
    let tmp = Temporary(temporary_sibling(target)?);
    let cannot_write =
        |err: std::io::Error| internal(format!("cannot write {}: {err}", target.display()));
    let mut output = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp.0)
        .await
        .map_err(cannot_write)?;
    write(&mut output).await?;
    output.sync_all().await.map_err(cannot_write)?;
    drop(output);
    tokio::fs::hard_link(&tmp.0, target)
        .await
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::AlreadyExists => already_exists(target),
            _ => cannot_write(err),
        })
}

/// A temporary file, removed when this is dropped: on success (after it was linked into
/// place), on failure, and if the request is abandoned half way.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A fresh hidden name next to `target`.
fn temporary_sibling(target: &Path) -> Result<PathBuf, RpcError> {
    let name = target
        .file_name()
        .ok_or_else(|| invalid(format!("{} is not a file path", target.display())))?;
    let suffix = data_encoding::HEXLOWER.encode(&crypto::random_id()?[..8]);
    Ok(target.with_file_name(format!(".{}.{suffix}.part", name.to_string_lossy())))
}

fn already_exists(target: &Path) -> RpcError {
    invalid(format!(
        "{} already exists; refusing to overwrite",
        target.display()
    ))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// The temporary file is private from the start and gone afterwards, whether writing
    /// succeeds or fails.
    #[tokio::test]
    async fn saving_goes_through_a_private_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        let listing = || std::fs::read_dir(dir.path()).unwrap().count();
        for fail in [false, true] {
            let target = dir.path().join(format!("out-{fail}"));
            let before = listing();
            let result = write_new(&target, async |file| {
                let mode = file.metadata().await.unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o600);
                assert_eq!(listing(), before + 1, "the temporary file");
                match fail {
                    true => Err(internal("the content did not verify")),
                    false => Ok(()),
                }
            })
            .await;
            assert_eq!(result.is_ok(), !fail);
            assert_eq!(target.exists(), !fail);
        }
        assert_eq!(listing(), 1, "the saved file, no leftovers");
    }
}
