//! Partially received files: the start's metadata plus the chunks seen so far.
//!
//! Chunks are stored with their author and room, so chunks that arrive before their file's
//! start (and so cannot be checked yet) are attributable: when the start arrives, everything
//! staged for the file that is not from the start's author, or does not fit the announcement,
//! is discarded. What one sender may buffer per room is capped (see [`crate::files`]), and
//! stale parts expire ([`Store::expire_incomplete_files`]).
//!
//! Callers validate shapes (lengths, indexes) with [`crate::files`] before staging; this module
//! enforces the per-sender caps and the author binding.

use sqlx::sqlite::SqliteConnection;
use sqlx::{Connection, Row};

use super::{Store, StoreError, Tx, parse};
use crate::files::{Announced, MAX_PENDING_BYTES, MAX_PENDING_TRANSFERS};
use crate::ids::{MemberId, MessageId, RoomId};

/// A file whose start has arrived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncomingFile {
    /// Id of the start operation, which becomes the message id.
    pub id: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub sent_at_ms: u64,
    pub name: String,
    pub announced: Announced,
    pub caption: Option<String>,
}

/// One chunk to stage.
#[derive(Clone, Copy, Debug)]
pub struct NewChunk<'a> {
    pub file: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub index: u32,
    pub data: &'a [u8],
}

/// Outcome of staging a file part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Staged {
    /// Stored (or already known).
    Stored,
    /// Refused: the sender already buffers too many unfinished files or bytes in this room.
    OverLimit,
}

impl Tx {
    /// Records a file's start and its first chunk, and discards staged chunks of this file
    /// that are not from `file.author` or do not fit the announcement. `file.announced` must
    /// have been checked already.
    pub async fn begin_file(
        &mut self,
        file: &IncomingFile,
        first_chunk: &[u8],
        now_ms: u64,
    ) -> Result<Staged, StoreError> {
        let mut tx = self.tx.begin().await?;
        let known: Option<i64> = sqlx::query_scalar("SELECT 1 FROM incoming_files WHERE id = ?")
            .bind(file.id.to_hex())
            .fetch_optional(&mut *tx)
            .await?;
        if known.is_some() {
            return Ok(Staged::Stored);
        }
        discard_unfit_chunks(&mut tx, file).await?;
        let usage = sender_usage(&mut tx, file.room, file.author, Some(file.id)).await?;
        if usage.transfers >= u64::from(MAX_PENDING_TRANSFERS)
            || usage.bytes + first_chunk.len() as u64 > MAX_PENDING_BYTES
        {
            tx.rollback().await?;
            return Ok(Staged::OverLimit);
        }
        sqlx::query(
            "INSERT INTO incoming_files
                (id, room_id, author, sent_at, received_at, name, size, hash, chunks, caption)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(file.id.to_hex())
        .bind(file.room.to_hex())
        .bind(file.author.to_hex())
        .bind(file.sent_at_ms as i64)
        .bind(now_ms as i64)
        .bind(&file.name)
        .bind(file.announced.size as i64)
        .bind(data_encoding::HEXLOWER.encode(&file.announced.blake3))
        .bind(i64::from(file.announced.chunks))
        .bind(&file.caption)
        .execute(&mut *tx)
        .await?;
        let chunk = NewChunk {
            file: file.id,
            room: file.room,
            author: file.author,
            index: 0,
            data: first_chunk,
        };
        insert_chunk(&mut tx, &chunk, now_ms).await?;
        tx.commit().await?;
        Ok(Staged::Stored)
    }

    /// Stages a continuation chunk (idempotent). If its file is not known yet, it counts as a
    /// pending transfer of its author.
    pub async fn stage_chunk(
        &mut self,
        chunk: &NewChunk<'_>,
        now_ms: u64,
    ) -> Result<Staged, StoreError> {
        let mut tx = self.tx.begin().await?;
        let known: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM file_chunks WHERE file_id = ? AND author = ? AND idx = ?",
        )
        .bind(chunk.file.to_hex())
        .bind(chunk.author.to_hex())
        .bind(i64::from(chunk.index))
        .fetch_optional(&mut *tx)
        .await?;
        if known.is_some() {
            return Ok(Staged::Stored);
        }
        let usage = sender_usage(&mut tx, chunk.room, chunk.author, None).await?;
        let new_transfer = !usage.files.contains(&chunk.file.to_hex());
        if (new_transfer && usage.transfers >= u64::from(MAX_PENDING_TRANSFERS))
            || usage.bytes + chunk.data.len() as u64 > MAX_PENDING_BYTES
        {
            tx.rollback().await?;
            return Ok(Staged::OverLimit);
        }
        insert_chunk(&mut tx, chunk, now_ms).await?;
        tx.commit().await?;
        Ok(Staged::Stored)
    }

    pub async fn incoming_file(
        &mut self,
        id: MessageId,
    ) -> Result<Option<IncomingFile>, StoreError> {
        let Some(row) = sqlx::query("SELECT * FROM incoming_files WHERE id = ?")
            .bind(id.to_hex())
            .fetch_optional(&mut *self.tx)
            .await?
        else {
            return Ok(None);
        };
        let hash: String = row.try_get("hash")?;
        let blake3 = data_encoding::HEXLOWER
            .decode(hash.as_bytes())
            .ok()
            .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
            .ok_or(StoreError::Corrupt {
                column: "incoming_files.hash",
                value: hash,
            })?;
        Ok(Some(IncomingFile {
            id,
            room: parse("incoming_files.room_id", row.try_get("room_id")?)?,
            author: parse("incoming_files.author", row.try_get("author")?)?,
            sent_at_ms: row.try_get::<i64, _>("sent_at")? as u64,
            name: row.try_get("name")?,
            announced: Announced {
                size: row.try_get::<i64, _>("size")? as u64,
                chunks: row.try_get::<i64, _>("chunks")? as u32,
                blake3,
            },
            caption: row.try_get("caption")?,
        }))
    }

    /// Number of chunks of a started file stored from its author.
    pub async fn chunk_count(&mut self, file: MessageId) -> Result<u32, StoreError> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM file_chunks c JOIN incoming_files f
               ON f.id = c.file_id AND f.author = c.author
             WHERE c.file_id = ?",
        )
        .bind(file.to_hex())
        .fetch_one(&mut *self.tx)
        .await?;
        Ok(count as u32)
    }

    /// A started file's chunks from its author, ordered by index.
    pub async fn chunks(&mut self, file: MessageId) -> Result<Vec<Vec<u8>>, StoreError> {
        let rows = sqlx::query(
            "SELECT c.data FROM file_chunks c JOIN incoming_files f
               ON f.id = c.file_id AND f.author = c.author
             WHERE c.file_id = ? ORDER BY c.idx",
        )
        .bind(file.to_hex())
        .fetch_all(&mut *self.tx)
        .await?;
        rows.into_iter()
            .map(|row| row.try_get("data").map_err(StoreError::from))
            .collect()
    }

    /// Drops a file's partial state (after completion or rejection).
    pub async fn delete_incoming(&mut self, file: MessageId) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM file_chunks WHERE file_id = ?")
            .bind(file.to_hex())
            .execute(&mut *self.tx)
            .await?;
        sqlx::query("DELETE FROM incoming_files WHERE id = ?")
            .bind(file.to_hex())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }
}

impl Store {
    /// Drops unfinished files and chunks without a start whose last part arrived before
    /// `cutoff_ms`. Returns how many files and chunks were dropped.
    pub async fn expire_incomplete_files(&self, cutoff_ms: u64) -> Result<u64, StoreError> {
        let mut tx = self.pool.begin().await?;
        let files = sqlx::query(
            "DELETE FROM incoming_files WHERE received_at < ?1
               AND id NOT IN (SELECT file_id FROM file_chunks WHERE received_at >= ?1)",
        )
        .bind(cutoff_ms as i64)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        let chunks = sqlx::query(
            "DELETE FROM file_chunks WHERE file_id NOT IN (SELECT id FROM incoming_files)
               AND file_id NOT IN (SELECT file_id FROM file_chunks WHERE received_at >= ?1)",
        )
        .bind(cutoff_ms as i64)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(files + chunks)
    }
}

/// What one sender buffers in one room.
struct Usage {
    /// Unfinished files (started, or chunks without a start), excluding the one being started.
    transfers: u64,
    files: Vec<String>,
    bytes: u64,
}

async fn sender_usage(
    conn: &mut SqliteConnection,
    room: RoomId,
    author: MemberId,
    starting: Option<MessageId>,
) -> Result<Usage, StoreError> {
    let files: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM incoming_files WHERE room_id = ?1 AND author = ?2
         UNION
         SELECT file_id FROM file_chunks WHERE room_id = ?1 AND author = ?2",
    )
    .bind(room.to_hex())
    .bind(author.to_hex())
    .fetch_all(&mut *conn)
    .await?;
    let bytes: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(LENGTH(data)), 0) FROM file_chunks WHERE room_id = ? AND author = ?",
    )
    .bind(room.to_hex())
    .bind(author.to_hex())
    .fetch_one(&mut *conn)
    .await?;
    let starting = starting.map(|id| id.to_hex());
    let transfers = files
        .iter()
        .filter(|f| starting.as_ref() != Some(*f))
        .count() as u64;
    Ok(Usage {
        transfers,
        files,
        bytes: bytes as u64,
    })
}

/// Deletes staged chunks of `file` that the start rules out: other authors, index 0 (which
/// only travels inside the start), or a length that does not fit the announcement.
async fn discard_unfit_chunks(
    conn: &mut SqliteConnection,
    file: &IncomingFile,
) -> Result<(), StoreError> {
    let rows =
        sqlx::query("SELECT author, idx, LENGTH(data) AS len FROM file_chunks WHERE file_id = ?")
            .bind(file.id.to_hex())
            .fetch_all(&mut *conn)
            .await?;
    for row in rows {
        let author: String = row.try_get("author")?;
        let index: i64 = row.try_get("idx")?;
        let len: i64 = row.try_get("len")?;
        let fits = author == file.author.to_hex()
            && index > 0
            && u32::try_from(index)
                .ok()
                .zip(usize::try_from(len).ok())
                .is_some_and(|(index, len)| file.announced.check_chunk(index, len).is_ok());
        if !fits {
            sqlx::query("DELETE FROM file_chunks WHERE file_id = ? AND author = ? AND idx = ?")
                .bind(file.id.to_hex())
                .bind(&author)
                .bind(index)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
}

async fn insert_chunk(
    conn: &mut SqliteConnection,
    chunk: &NewChunk<'_>,
    now_ms: u64,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO file_chunks (file_id, author, idx, room_id, received_at, data)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT (file_id, author, idx) DO NOTHING",
    )
    .bind(chunk.file.to_hex())
    .bind(chunk.author.to_hex())
    .bind(i64::from(chunk.index))
    .bind(chunk.room.to_hex())
    .bind(now_ms as i64)
    .bind(chunk.data)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::files::{CHUNK_SIZE, MAX_FILE_SIZE};

    const ALICE: MemberId = MemberId::from_bytes([1; 32]);
    const MALLORY: MemberId = MemberId::from_bytes([2; 32]);

    fn start(id: u8, room: RoomId, author: MemberId, size: u64) -> IncomingFile {
        IncomingFile {
            id: MessageId::from_bytes([id; 32]),
            room,
            author,
            sent_at_ms: 1,
            name: "f".into(),
            announced: Announced {
                size,
                chunks: crate::files::chunk_count(size) as u32,
                blake3: [0; 32],
            },
            caption: None,
        }
    }

    fn chunk<'a>(
        file: &IncomingFile,
        author: MemberId,
        index: u32,
        data: &'a [u8],
    ) -> NewChunk<'a> {
        NewChunk {
            file: file.id,
            room: file.room,
            author,
            index,
            data,
        }
    }

    #[tokio::test]
    async fn early_chunks_from_others_cannot_poison_a_file() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let file = start(7, room, ALICE, CHUNK_SIZE as u64 + 3);
        let full = vec![1u8; CHUNK_SIZE];
        let tail = [2u8; 3];

        // Before the start: mallory stages a chunk with the real index, and a wrong-length one.
        let staged = with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&file, MALLORY, 1, &[9; 3]), 10).await
        })
        .await;
        assert_eq!(staged, Staged::Stored);
        let staged = with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&file, ALICE, 1, &tail), 10).await
        })
        .await;
        assert_eq!(staged, Staged::Stored, "same index, other author");

        assert_eq!(
            with_tx(&store, async |tx| tx.begin_file(&file, &full, 20).await).await,
            Staged::Stored
        );
        assert_eq!(
            with_tx(&store, async |tx| tx.chunk_count(file.id).await).await,
            2
        );
        assert_eq!(
            with_tx(&store, async |tx| tx.chunks(file.id).await).await,
            vec![full, tail.to_vec()]
        );
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM file_chunks")
            .fetch_one(&store.pool)
            .await
            .unwrap();
        assert_eq!(left, 2, "mallory's chunk was discarded");
    }

    #[tokio::test]
    async fn chunks_that_do_not_fit_the_start_are_discarded() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let file = start(7, room, ALICE, CHUNK_SIZE as u64 + 3);
        with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&file, ALICE, 1, &[2; 4]), 10).await
        })
        .await;
        with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&file, ALICE, 5, &[2; 3]), 10).await
        })
        .await;
        with_tx(&store, async |tx| {
            tx.begin_file(&file, &vec![1; CHUNK_SIZE], 20).await
        })
        .await;
        assert_eq!(
            with_tx(&store, async |tx| tx.chunk_count(file.id).await).await,
            1,
            "only the start's chunk"
        );
    }

    #[tokio::test]
    async fn pending_transfers_per_sender_are_capped() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let other_room = super::super::test_support::room(&store, 2, "other").await;
        let big = MAX_FILE_SIZE;
        for id in 0..MAX_PENDING_TRANSFERS as u8 {
            let file = start(id, room, MALLORY, big);
            assert_eq!(
                with_tx(&store, async |tx| tx.begin_file(&file, &[0; 1], 1).await).await,
                Staged::Stored
            );
        }
        let one_more = start(100, room, MALLORY, big);
        assert_eq!(
            with_tx(&store, async |tx| tx
                .begin_file(&one_more, &[0; 1], 1)
                .await)
            .await,
            Staged::OverLimit
        );
        let orphan = chunk(&one_more, MALLORY, 1, &[0; 10]);
        assert_eq!(
            with_tx(&store, async |tx| tx.stage_chunk(&orphan, 1).await).await,
            Staged::OverLimit
        );
        // Chunks of an already started transfer, other senders and other rooms are unaffected.
        let first = start(0, room, MALLORY, big);
        let more = chunk(&first, MALLORY, 1, &[0; 10]);
        assert_eq!(
            with_tx(&store, async |tx| tx.stage_chunk(&more, 1).await).await,
            Staged::Stored
        );
        let theirs = start(101, room, ALICE, big);
        assert_eq!(
            with_tx(&store, async |tx| tx.begin_file(&theirs, &[0; 1], 1).await).await,
            Staged::Stored
        );
        let elsewhere = start(102, other_room, MALLORY, big);
        assert_eq!(
            with_tx(&store, async |tx| tx
                .begin_file(&elsewhere, &[0; 1], 1)
                .await)
            .await,
            Staged::Stored
        );
        // Finishing (or dropping) a transfer frees a slot.
        with_tx(&store, async |tx| tx.delete_incoming(first.id).await).await;
        assert_eq!(
            with_tx(&store, async |tx| tx
                .begin_file(&one_more, &[0; 1], 1)
                .await)
            .await,
            Staged::Stored
        );
    }

    #[tokio::test]
    async fn pending_bytes_per_sender_are_capped() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let file = start(1, room, MALLORY, MAX_FILE_SIZE);
        let full = vec![0u8; CHUNK_SIZE];
        let per_transfer = MAX_PENDING_BYTES / u64::from(MAX_PENDING_TRANSFERS);
        // Fill the byte budget with chunks of a single transfer (a real sender cannot, as
        // lengths are checked; the cap does not rely on that).
        let mut stored = 0u64;
        let mut index = 0u32;
        while stored + CHUNK_SIZE as u64 <= MAX_PENDING_BYTES {
            let part = chunk(&file, MALLORY, index, &full);
            assert_eq!(
                with_tx(&store, async |tx| tx.stage_chunk(&part, 1).await).await,
                Staged::Stored
            );
            stored += CHUNK_SIZE as u64;
            index += 1;
        }
        assert!(stored > per_transfer);
        let part = chunk(&file, MALLORY, index, &full);
        assert_eq!(
            with_tx(&store, async |tx| tx.stage_chunk(&part, 1).await).await,
            Staged::OverLimit
        );
    }

    #[tokio::test]
    async fn incomplete_files_and_orphans_expire() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let old = start(1, room, ALICE, CHUNK_SIZE as u64 + 1);
        let fresh = start(2, room, ALICE, CHUNK_SIZE as u64 + 1);
        let orphan_old = start(3, room, MALLORY, 0);
        let orphan_fresh = start(4, room, MALLORY, 0);
        with_tx(&store, async |tx| {
            tx.begin_file(&old, &vec![0; CHUNK_SIZE], 100).await
        })
        .await;
        with_tx(&store, async |tx| {
            tx.begin_file(&fresh, &vec![0; CHUNK_SIZE], 1_000).await
        })
        .await;
        with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&orphan_old, MALLORY, 1, &[0; 1]), 100)
                .await
        })
        .await;
        with_tx(&store, async |tx| {
            tx.stage_chunk(&chunk(&orphan_fresh, MALLORY, 1, &[0; 1]), 1_000)
                .await
        })
        .await;

        assert_eq!(store.expire_incomplete_files(500).await.unwrap(), 3);
        assert!(
            with_tx(&store, async |tx| tx.incoming_file(old.id).await)
                .await
                .is_none()
        );
        assert!(
            with_tx(&store, async |tx| tx.incoming_file(fresh.id).await)
                .await
                .is_some()
        );
        assert_eq!(
            with_tx(&store, async |tx| tx.chunk_count(fresh.id).await).await,
            1
        );
        let left: Vec<String> =
            sqlx::query_scalar("SELECT file_id FROM file_chunks ORDER BY file_id")
                .fetch_all(&store.pool)
                .await
                .unwrap();
        assert_eq!(left, vec![fresh.id.to_hex(), orphan_fresh.id.to_hex()]);
    }
}
