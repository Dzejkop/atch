//! Files: offering ours, fetching others', and saving either to disk.
//!
//! Sending encrypts the file under a fresh key straight into the blob store (streaming, see
//! [`crate::files`]) and publishes a [`Wire::File`] offer, sealed like any message, carrying the
//! blob's hash, the key and our blobs endpoint's address. Our copy is `ready` at once.
//!
//! Receiving stores the offer as a message right away (status `offered`, see `receive.rs`) and,
//! if the file is at most the auto-fetch limit, queues it for the fetcher, which fetches the
//! ciphertext directly from the sender: `fetching` while an attempt runs, `ready` once it is
//! here, `failed` after an attempt failed (retried after [`RETRY_DELAYS`], then left until asked
//! again). Files are queued again on start and whenever
//! `file save` asks for one that is not here; a request for a file that is waiting to retry
//! retries it at once. At most [`MAX_CONCURRENT_FETCHES`] transfers run at a time. Offers name
//! only the sender's endpoint, so the sender must be online for the transfer.
//!
//! Saving decrypts from the blob store into a new temporary file (mode 0600: it holds plaintext
//! before all of it authenticated) next to the target, and links it into place only once all of
//! it authenticated, never replacing anything at the target; the temporary file is removed
//! whatever happens.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use serde_bytes::ByteArray;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio::task::JoinSet;
use tracing::{info, warn};

use super::Daemon;
use super::errors::{internal, invalid};
use super::handlers::{deadline, sleep_until};
use crate::crypto;
use crate::files::{self, FileError};
use crate::ids::{MessageId, RoomId};
use crate::model::{Event, FileStatus, Message};
use crate::rpc::{ErrorKind, FileSaved, RpcError};
use crate::store::{NewMessage, StoredFile, now_ms};
use crate::wire::{self, Wire};

/// Waits between fetch attempts while the daemon runs; after the last attempt the file is
/// `failed` (about four minutes in all).
const RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(60),
    Duration::from_secs(180),
];

/// Most files fetched at the same time; the others wait for a slot.
pub(super) const MAX_CONCURRENT_FETCHES: usize = 4;

/// How long `file save` waits for a fetch unless the request says otherwise.
const SAVE_TIMEOUT: Duration = Duration::from_secs(60);

/// The outcome of one fetch attempt of a file, for `file save` waiting on it.
pub(super) type Fetched = (MessageId, Result<(), String>);

impl Daemon {
    /// Encrypts the file at `path` into the blob store and offers it in `room`.
    pub(super) async fn send_file(
        &self,
        room: RoomId,
        path: &Path,
        caption: Option<String>,
    ) -> Result<Message, RpcError> {
        if !path.is_absolute() {
            return Err(invalid("file path must be absolute"));
        }
        let unreadable =
            |err: std::io::Error| invalid(format!("cannot read {}: {err}", path.display()));
        let file = tokio::fs::File::open(path).await.map_err(unreadable)?;
        let metadata = file.metadata().await.map_err(unreadable)?;
        if !metadata.is_file() {
            return Err(invalid(format!("{} is not a regular file", path.display())));
        }
        let size = metadata.len();
        let key = crypto::random_key()?;
        let blob = self
            .blobs
            .add(files::encrypt(key, size, file)?)
            .await
            .map_err(|err| internal(format!("cannot store {}: {err}", path.display())))?;
        let name = files::sanitize_name(&path.file_name().unwrap_or_default().to_string_lossy());
        let provider = self.blobs.provider();
        let offer = Wire::File {
            name: name.clone(),
            size,
            blob: ByteArray::new(*blob.as_bytes()),
            key: ByteArray::new(key),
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
                key,
                provider,
                status: FileStatus::Ready,
            }),
        };
        self.send_message(room, envelope, wire::encode(&offer)?, new)
            .await?
            .ok_or_else(|| internal("sent message vanished"))
    }

    /// Queues a just received file for fetching if it is small enough to fetch unasked.
    pub(super) fn auto_fetch(&self, message: &Message) {
        if let Some(file) = &message.file
            && !message.mine
            && file.size <= self.auto_fetch_max
        {
            let _ = self.fetch_queue.send(message.id);
        }
    }

    /// Queues every file from others that is not here yet and small enough (after a start).
    pub(super) async fn resume_fetches(&self) {
        match self.store.files_to_fetch(self.auto_fetch_max).await {
            Ok(ids) => {
                for id in ids {
                    let _ = self.fetch_queue.send(id);
                }
            }
            Err(err) => warn!("cannot list files to fetch: {err}"),
        }
    }

    /// Runs one fetch task per queued file; a request for a file whose task is waiting to retry
    /// wakes it instead.
    pub(super) async fn fetcher(self: Arc<Self>, mut queue: mpsc::UnboundedReceiver<MessageId>) {
        let mut running: HashMap<MessageId, (Arc<Notify>, tokio::task::Id)> = HashMap::new();
        let mut tasks = JoinSet::new();
        let spawn = |id, tasks: &mut JoinSet<()>, this: &Arc<Self>| {
            let wake = Arc::new(Notify::new());
            let task = tasks.spawn(this.clone().fetch_file(id, wake.clone())).id();
            (wake, task)
        };
        loop {
            tokio::select! {
                Some(id) = queue.recv() => match running.get(&id) {
                    Some((wake, _)) => wake.notify_one(),
                    None => {
                        let entry = spawn(id, &mut tasks, &self);
                        running.insert(id, entry);
                    }
                },
                Some(joined) = tasks.join_next_with_id() => {
                    let task = match joined {
                        Ok((task, ())) => task,
                        Err(err) => {
                            warn!("a file fetch task failed: {err}");
                            err.id()
                        }
                    };
                    let Some(id) = running.iter().find(|(_, (_, t))| *t == task).map(|(id, _)| *id)
                    else {
                        continue;
                    };
                    // A request that came in after the task's last attempt asks for another one.
                    if let Some((wake, _)) = running.remove(&id)
                        && wake.notified().now_or_never().is_some()
                    {
                        let entry = spawn(id, &mut tasks, &self);
                        running.insert(id, entry);
                    }
                }
                else => return,
            }
        }
    }

    /// Fetches one file, marking it `failed` after each failed attempt and retrying after
    /// [`RETRY_DELAYS`] (or when woken).
    async fn fetch_file(self: Arc<Self>, id: MessageId, wake: Arc<Notify>) {
        let mut delays = RETRY_DELAYS.iter();
        loop {
            let reason = match self.fetch_once(id).await {
                Ok(()) => return,
                Err(reason) => reason,
            };
            warn!(file = %id.short(), "cannot fetch file: {reason}");
            if let Err(err) = self.set_file_status(id, FileStatus::Failed).await {
                warn!(file = %id.short(), "cannot record a failed fetch: {err}");
            }
            let _ = self.fetched.send((id, Err(reason)));
            let Some(delay) = delays.next() else {
                return;
            };
            tokio::select! {
                () = tokio::time::sleep(*delay) => {}
                () = wake.notified() => {}
            }
        }
    }

    /// One attempt; Ok also if the file is here already (or gone).
    async fn fetch_once(&self, id: MessageId) -> Result<(), String> {
        let Some(file) = self.store.file(id).await.map_err(|err| err.to_string())? else {
            return Ok(());
        };
        if file.status != FileStatus::Ready {
            let ciphertext_len = files::ciphertext_len(file.size).map_err(|err| err.to_string())?;
            let _slot = self
                .fetch_slots
                .acquire()
                .await
                .map_err(|err| err.to_string())?;
            if file.status != FileStatus::Fetching {
                self.set_file_status(id, FileStatus::Fetching)
                    .await
                    .map_err(|err| err.to_string())?;
            }
            let started = std::time::Instant::now();
            self.blobs
                .fetch(file.blob, ciphertext_len, &file.provider)
                .await
                .map_err(|err| err.to_string())?;
            info!(file = %id.short(), size = file.size, "fetched file in {:.2?}", started.elapsed());
            self.set_file_status(id, FileStatus::Ready)
                .await
                .map_err(|err| err.to_string())?;
        }
        let _ = self.fetched.send((id, Ok(())));
        Ok(())
    }

    async fn set_file_status(
        &self,
        id: MessageId,
        status: FileStatus,
    ) -> Result<(), crate::store::StoreError> {
        self.store.set_file_status(id, status).await?;
        if let Some(message) = self.store.message(id).await? {
            self.publish_event(Event::FileUpdated { message });
        }
        Ok(())
    }

    /// Decrypts a message's file to `out` (a file path, or a directory to put it in), fetching
    /// it first if it is not here, waiting up to `timeout_ms` (default [`SAVE_TIMEOUT`]).
    pub(super) async fn file_save(
        &self,
        id: MessageId,
        out: &Path,
        timeout_ms: Option<u64>,
    ) -> Result<FileSaved, RpcError> {
        let file = self
            .store
            .file(id)
            .await?
            .ok_or_else(|| invalid(format!("message {} has no file", id.short())))?;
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
        let timeout = timeout_ms.map_or(SAVE_TIMEOUT, Duration::from_millis);
        self.wait_fetched(id, &file, timeout).await?;
        let reader = self.blobs.reader(file.blob);
        write_new(&target, async |output| {
            files::decrypt(file.key, file.size, reader, output).await
        })
        .await?;
        let message = self
            .store
            .message(id)
            .await?
            .ok_or_else(|| internal("message vanished"))?;
        Ok(FileSaved {
            path: target,
            file: message.file.ok_or_else(|| internal("file vanished"))?,
        })
    }

    /// Returns once the file's blob is here: right away, or after asking the fetcher for it and
    /// waiting for an attempt to succeed. Fails with the reason of the first attempt that
    /// fails, or once `timeout` passed.
    async fn wait_fetched(
        &self,
        id: MessageId,
        file: &StoredFile,
        timeout: Duration,
    ) -> Result<(), RpcError> {
        // Subscribe before asking, so the outcome cannot slip past us.
        let mut outcomes = self.fetched.subscribe();
        if self.blobs.has(file.blob).await? {
            return Ok(());
        }
        let _ = self.fetch_queue.send(id);
        let deadline = deadline(Some(u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX)));
        loop {
            tokio::select! {
                outcome = outcomes.recv() => match outcome {
                    Ok((fetched, result)) if fetched == id => {
                        return result.map_err(|reason| RpcError::new(
                            ErrorKind::Unavailable,
                            format!(
                                "cannot fetch `{}` from its sender: {reason}. Only the sender \
                                 serves the file, so it must be online; try again later",
                                file.name
                            ),
                        ));
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if self.blobs.has(file.blob).await? {
                            return Ok(());
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return Err(internal("daemon is shutting down"));
                    }
                },
                () = sleep_until(deadline) => {
                    return Err(RpcError::new(
                        ErrorKind::Timeout,
                        format!(
                            "`{}` is still being fetched; it continues in the background, \
                             run `file save` again later",
                            file.name
                        ),
                    ));
                }
            }
        }
    }
}

/// Creates `target` with the content `write` produces, all or nothing: `write` fills a new
/// temporary file in the same directory, which is then hard-linked to `target`. Neither step
/// follows or replaces anything already there (`O_CREAT | O_EXCL`, and `link` fails if the
/// target name exists, even as a dangling symlink).
async fn write_new(
    target: &Path,
    write: impl AsyncFnOnce(&mut tokio::fs::File) -> Result<(), FileError>,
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
                let mode = file.metadata().await?.permissions().mode();
                assert_eq!(mode & 0o777, 0o600);
                assert_eq!(listing(), before + 1, "the temporary file");
                match fail {
                    true => Err(FileError::Corrupt),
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
