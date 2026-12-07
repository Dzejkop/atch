//! Partially received files: metadata from the first chunk plus the chunks seen so far.

use sqlx::Row;

use super::{Store, StoreError, parse};
use crate::files::Announced;
use crate::ids::{MemberId, MessageId, RoomId};

/// A file whose first chunk has arrived.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncomingFile {
    /// Id of the first chunk's operation, which becomes the message id.
    pub id: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub sent_at_ms: u64,
    pub name: String,
    pub announced: Announced,
    pub caption: Option<String>,
}

impl Store {
    pub async fn insert_incoming_file(&self, file: &IncomingFile) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO incoming_files
                (id, room_id, author, sent_at, name, size, hash, chunks, caption)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(file.id.to_hex())
        .bind(file.room.to_hex())
        .bind(file.author.to_hex())
        .bind(file.sent_at_ms as i64)
        .bind(&file.name)
        .bind(file.announced.size as i64)
        .bind(data_encoding::HEXLOWER.encode(&file.announced.blake3))
        .bind(i64::from(file.announced.chunks))
        .bind(&file.caption)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn incoming_file(&self, id: MessageId) -> Result<Option<IncomingFile>, StoreError> {
        let Some(row) = sqlx::query("SELECT * FROM incoming_files WHERE id = ?")
            .bind(id.to_hex())
            .fetch_optional(&self.pool)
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

    /// Stores one chunk (idempotent).
    pub async fn insert_chunk(
        &self,
        file: MessageId,
        index: u32,
        data: &[u8],
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO file_chunks (file_id, idx, data) VALUES (?, ?, ?)
             ON CONFLICT (file_id, idx) DO NOTHING",
        )
        .bind(file.to_hex())
        .bind(i64::from(index))
        .bind(data)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn chunk_count(&self, file: MessageId) -> Result<u32, StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM file_chunks WHERE file_id = ?")
            .bind(file.to_hex())
            .fetch_one(&self.pool)
            .await?;
        Ok(count as u32)
    }

    /// All stored chunks, ordered by index.
    pub async fn chunks(&self, file: MessageId) -> Result<Vec<Vec<u8>>, StoreError> {
        let rows = sqlx::query("SELECT data FROM file_chunks WHERE file_id = ? ORDER BY idx")
            .bind(file.to_hex())
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| row.try_get("data").map_err(StoreError::from))
            .collect()
    }

    /// Drops a file's partial state (after completion or rejection).
    pub async fn delete_incoming(&self, file: MessageId) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM file_chunks WHERE file_id = ?")
            .bind(file.to_hex())
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM incoming_files WHERE id = ?")
            .bind(file.to_hex())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }
}
