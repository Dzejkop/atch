//! Reassembling files from their parts, and storing finished files.
//!
//! Every part is checked on arrival against [`crate::files`] (the announcement is consistent
//! and within limits; a chunk has the exact length its index implies and comes from the start's
//! author) and staged under per-sender caps; anything else is dropped with a warning (and
//! acknowledged, as it can never become valid). Our own file operations take the same path as
//! everyone else's, and [`Daemon::deliver_file`] is idempotent, so `send` and the echo of its
//! operations can both deliver the same file.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::warn;

use super::Daemon;
use super::events::EventError;
use crate::files::{self, Announced, INCOMPLETE_TTL_MS};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::{Event, FileInfo, Message};
use crate::store::{IncomingFile, NewChunk, NewMessage, Staged, StoreError, now_ms};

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

/// A complete, verified file to store as a message.
pub(super) struct Finished<'a> {
    pub id: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub sent_at_ms: u64,
    pub name: String,
    pub caption: Option<String>,
    pub data: &'a [u8],
}

impl Daemon {
    pub(super) async fn on_file_start(&self, start: &Start<'_>) -> Result<(), EventError> {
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
            return Ok(());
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
        if self.store.begin_file(&file, start.data, now_ms()).await? == Staged::OverLimit {
            warn!(file = %start.id.short(), author = %start.author.short(),
                "dropping file: sender has too many unfinished files in this room");
            return Ok(());
        }
        self.complete_file(start.id).await
    }

    pub(super) async fn on_file_chunk(
        &self,
        room: RoomId,
        author: MemberId,
        file: MessageId,
        index: u32,
        data: &[u8],
    ) -> Result<(), EventError> {
        let valid = match self.store.incoming_file(file).await? {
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
            return Ok(());
        }
        let chunk = NewChunk {
            file,
            room,
            author,
            index,
            data,
        };
        if self.store.stage_chunk(&chunk, now_ms()).await? == Staged::OverLimit {
            warn!(file = %file.short(), author = %author.short(),
                "dropping chunk: sender buffers too much in this room");
            return Ok(());
        }
        self.complete_file(file).await
    }

    /// Delivers a file once all chunks are present and verified; drops it if verification
    /// fails.
    async fn complete_file(&self, id: MessageId) -> Result<(), EventError> {
        let Some(meta) = self.store.incoming_file(id).await? else {
            return Ok(());
        };
        if self.store.chunk_count(id).await? < meta.announced.chunks {
            return Ok(());
        }
        let chunks = self.store.chunks(id).await?;
        match files::assemble(&meta.announced, chunks) {
            Ok(data) => {
                let finished = Finished {
                    id,
                    room: meta.room,
                    author: meta.author,
                    sent_at_ms: meta.sent_at_ms,
                    name: meta.name,
                    caption: meta.caption,
                    data: &data,
                };
                self.deliver_file(&finished).await?;
            }
            Err(err) => warn!(file = %id.short(), "dropping invalid file: {err}"),
        }
        self.store.delete_incoming(id).await?;
        Ok(())
    }

    /// Stores a finished file and its message (idempotent); returns the stored message.
    pub(super) async fn deliver_file(&self, file: &Finished<'_>) -> Result<Message, EventError> {
        write_file(&self.home.files_dir().join(file.id.to_hex()), file.data).await?;
        let new = NewMessage {
            id: file.id,
            room: file.room,
            author: file.author,
            sent_at_ms: file.sent_at_ms,
            text: file.caption.clone(),
            file: Some(FileInfo {
                name: file.name.clone(),
                size: file.data.len() as u64,
                blake3: blake3::hash(file.data).to_hex().to_string(),
            }),
        };
        if let Some(message) = self.store.insert_message(&new).await? {
            self.publish_event(Event::Message {
                message: message.clone(),
            });
            return Ok(message);
        }
        self.store
            .message(file.id)
            .await?
            .ok_or_else(|| StoreError::Corrupt {
                column: "messages.id",
                value: format!("{} vanished after insert", file.id),
            })
            .map_err(EventError::from)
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

/// Writes via a temporary file so a crash never leaves a truncated file behind. Concurrent
/// writers of the same file (a sender and the echo of its operations) each use their own
/// temporary file; the content is identical, so whichever rename wins is fine.
async fn write_file(path: &Path, data: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let tmp = path.with_extension(format!("part{}", NEXT.fetch_add(1, Ordering::Relaxed)));
    tokio::fs::write(&tmp, data).await?;
    tokio::fs::rename(&tmp, path).await
}
