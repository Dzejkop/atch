//! Reassembling files from their parts, and storing finished files.
//!
//! Every part is checked on arrival against [`crate::files`] (the announcement is consistent
//! and within limits; a chunk has the exact length its index implies and comes from the start's
//! author) and staged under per-sender caps; anything else is dropped with a warning (and
//! acknowledged, as it can never become valid). Everything happens inside the transaction that
//! processes the carrying operation (see `receive.rs`); a delivered file's message is returned
//! for the caller to announce once that transaction committed.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::warn;

use super::Daemon;
use super::events::EventError;
use crate::files::{self, Announced, INCOMPLETE_TTL_MS};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::{FileInfo, Message};
use crate::store::{IncomingFile, NewChunk, NewMessage, Staged, StoreError, Tx, now_ms};

/// A received [`crate::wire::Wire::FileStart`].
pub(super) struct Start<'a> {
    pub id: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub sent_at_ms: u64,
    pub name: &'a str,
    pub size: u64,
    pub chunks: u32,
    pub blake3: [u8; 32],
    pub caption: Option<&'a str>,
    pub data: &'a [u8],
}

impl Daemon {
    /// Returns the file's message if this completed it.
    pub(super) async fn on_file_start(
        &self,
        tx: &mut Tx,
        start: &Start<'_>,
    ) -> Result<Option<Message>, EventError> {
        let announced = Announced {
            size: start.size,
            chunks: start.chunks,
            blake3: start.blake3,
        };
        if let Err(err) = announced
            .check()
            .and_then(|()| announced.check_chunk(0, start.data.len()))
        {
            warn!(file = %start.id.short(), "dropping invalid file start: {err}");
            return Ok(None);
        }
        let file = IncomingFile {
            id: start.id,
            room: start.room,
            author: start.author,
            sent_at_ms: start.sent_at_ms,
            name: files::sanitize_name(start.name),
            announced,
            caption: start.caption.map(str::to_owned),
        };
        if tx.begin_file(&file, start.data, now_ms()).await? == Staged::OverLimit {
            warn!(file = %start.id.short(), author = %start.author.short(),
                "dropping file: sender has too many unfinished files in this room");
            return Ok(None);
        }
        self.complete_file(tx, start.id).await
    }

    /// Returns the file's message if this completed it.
    pub(super) async fn on_file_chunk(
        &self,
        tx: &mut Tx,
        room: RoomId,
        author: MemberId,
        file: MessageId,
        index: u32,
        data: &[u8],
    ) -> Result<Option<Message>, EventError> {
        let valid = match tx.incoming_file(file).await? {
            Some(meta) if meta.room != room || meta.author != author => {
                Err("not from the file's author".to_owned())
            }
            Some(_) if index == 0 => Err("index 0 travels with the start".to_owned()),
            Some(meta) => meta
                .announced
                .check_chunk(index, data.len())
                .map_err(|err| err.to_string()),
            // The start is not here yet: stage it under the author's name; the start decides.
            None => files::check_continuation(index, data.len()).map_err(|err| err.to_string()),
        };
        if let Err(reason) = valid {
            warn!(file = %file.short(), author = %author.short(), "dropping chunk: {reason}");
            return Ok(None);
        }
        let chunk = NewChunk {
            file,
            room,
            author,
            index,
            data,
        };
        if tx.stage_chunk(&chunk, now_ms()).await? == Staged::OverLimit {
            warn!(file = %file.short(), author = %author.short(),
                "dropping chunk: sender buffers too much in this room");
            return Ok(None);
        }
        self.complete_file(tx, file).await
    }

    /// Delivers a file once all chunks are present and verified (returning its message); drops
    /// it if verification fails.
    async fn complete_file(
        &self,
        tx: &mut Tx,
        id: MessageId,
    ) -> Result<Option<Message>, EventError> {
        let Some(meta) = tx.incoming_file(id).await? else {
            return Ok(None);
        };
        if tx.chunk_count(id).await? < meta.announced.chunks {
            return Ok(None);
        }
        let chunks = tx.chunks(id).await?;
        let delivered = match files::assemble(&meta.announced, chunks) {
            Ok(data) => {
                self.store_file(id, &data).await?;
                let new = NewMessage {
                    id,
                    room: meta.room,
                    author: meta.author,
                    sent_at_ms: meta.sent_at_ms,
                    text: meta.caption,
                    file: Some(file_info(meta.name, &data)),
                };
                tx.insert_message(&new).await?
            }
            Err(err) => {
                warn!(file = %id.short(), "dropping invalid file: {err}");
                None
            }
        };
        tx.delete_incoming(id).await?;
        Ok(delivered)
    }

    /// Writes a file's content where `file save` finds it.
    pub(super) async fn store_file(&self, id: MessageId, data: &[u8]) -> io::Result<()> {
        write_file(&self.home.files_dir().join(id.to_hex()), data).await
    }

    /// Drops partial files nobody has added to for [`INCOMPLETE_TTL_MS`].
    pub(super) async fn expire_incomplete_files(&self) -> Result<(), StoreError> {
        let dropped = self
            .store
            .expire_incomplete_files(now_ms().saturating_sub(INCOMPLETE_TTL_MS))
            .await?;
        if dropped > 0 {
            warn!("dropped {dropped} stale parts of unfinished files");
        }
        Ok(())
    }
}

/// What a message says about the file `data` named `name`.
pub(super) fn file_info(name: String, data: &[u8]) -> FileInfo {
    FileInfo {
        name,
        size: data.len() as u64,
        blake3: blake3::hash(data).to_hex().to_string(),
    }
}

/// Writes via a temporary file so a crash never leaves a truncated file behind. Concurrent
/// writers of the same file each use their own temporary file; the content is identical, so
/// whichever rename wins is fine.
async fn write_file(path: &Path, data: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let tmp = path.with_extension(format!("part{}", NEXT.fetch_add(1, Ordering::Relaxed)));
    tokio::fs::write(&tmp, data).await?;
    tokio::fs::rename(&tmp, path).await
}
