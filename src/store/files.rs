//! Files offered in messages (ours and others'): where the encrypted content is, how to get it
//! and decrypt it, and how far fetching it got.
//!
//! A file row is written together with its message ([`super::Tx::insert_message`]); afterwards
//! only its status changes.

use sqlx::sqlite::SqliteConnection;
use sqlx::{Row, sqlite::SqliteRow};

use super::{Store, StoreError, parse};
use crate::ids::{BlobId, MessageId};
use crate::model::FileStatus;
use crate::wire::{self, BlobProvider};

/// A file as stored with its message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredFile {
    /// Name as offered (already sanitised).
    pub name: String,
    /// Plaintext size.
    pub size: u64,
    /// The ciphertext in the blob store.
    pub blob: BlobId,
    /// The file's content key.
    pub key: [u8; 32],
    /// Where to fetch the blob from.
    pub provider: BlobProvider,
    pub status: FileStatus,
}

/// Stores `file` for message `id` (inside the message's transaction).
pub(super) async fn insert(
    conn: &mut SqliteConnection,
    id: MessageId,
    file: &StoredFile,
) -> Result<(), StoreError> {
    let provider = wire::encode(&file.provider).map_err(|err| StoreError::Corrupt {
        column: "files.provider",
        value: err.to_string(),
    })?;
    sqlx::query(
        "INSERT INTO files (message_id, name, size, blob, key, provider, status)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(id.to_hex())
    .bind(&file.name)
    .bind(file.size as i64)
    .bind(file.blob.to_hex())
    .bind(file.key.as_slice())
    .bind(provider)
    .bind(file.status.as_str())
    .execute(&mut *conn)
    .await?;
    Ok(())
}

impl Store {
    pub async fn file(&self, id: MessageId) -> Result<Option<StoredFile>, StoreError> {
        let row = sqlx::query("SELECT * FROM files WHERE message_id = ?")
            .bind(id.to_hex())
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| to_file(&row)).transpose()
    }

    /// Files from others that are not fetched yet and are at most `max_size` bytes.
    pub async fn files_to_fetch(&self, max_size: u64) -> Result<Vec<MessageId>, StoreError> {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT f.message_id FROM files f JOIN messages m ON m.id = f.message_id
             WHERE f.status != 'ready' AND f.size <= ? AND m.author != ?
             ORDER BY m.seq",
        )
        .bind(i64::try_from(max_size).unwrap_or(i64::MAX))
        .bind(self.me.to_hex())
        .fetch_all(&self.pool)
        .await?;
        ids.into_iter()
            .map(|id| parse("files.message_id", id))
            .collect()
    }

    pub async fn set_file_status(
        &self,
        id: MessageId,
        status: FileStatus,
    ) -> Result<(), StoreError> {
        sqlx::query("UPDATE files SET status = ? WHERE message_id = ?")
            .bind(status.as_str())
            .bind(id.to_hex())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

fn to_file(row: &SqliteRow) -> Result<StoredFile, StoreError> {
    let key: Vec<u8> = row.try_get("key")?;
    let key = <[u8; 32]>::try_from(key).map_err(|key| StoreError::Corrupt {
        column: "files.key",
        value: format!("{} bytes", key.len()),
    })?;
    let provider: Vec<u8> = row.try_get("provider")?;
    let provider = wire::decode(&provider).map_err(|err| StoreError::Corrupt {
        column: "files.provider",
        value: err.to_string(),
    })?;
    Ok(StoredFile {
        name: row.try_get("name")?,
        size: row.try_get::<i64, _>("size")? as u64,
        blob: parse("files.blob", row.try_get("blob")?)?,
        key,
        provider,
        status: status(row.try_get("status")?)?,
    })
}

pub(super) fn status(value: String) -> Result<FileStatus, StoreError> {
    FileStatus::parse(&value).ok_or(StoreError::Corrupt {
        column: "files.status",
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::ids::{MemberId, RoomId};
    use crate::store::NewMessage;
    use serde_bytes::ByteArray;

    fn file(size: u64, status: FileStatus) -> StoredFile {
        StoredFile {
            name: "report.pdf".into(),
            size,
            blob: BlobId::from_bytes([3; 32]),
            key: [4; 32],
            provider: BlobProvider {
                endpoint: ByteArray::new([5; 32]),
                relays: vec!["https://relay.example./".into()],
                addrs: vec!["127.0.0.1:1".into()],
            },
            status,
        }
    }

    async fn insert_file(store: &Store, id: u8, room: RoomId, author: MemberId, file: StoredFile) {
        let new = NewMessage {
            id: MessageId::from_bytes([id; 32]),
            room,
            author,
            sent_at_ms: 1,
            text: None,
            file: Some(file),
        };
        with_tx(store, async |tx| tx.insert_message(&new).await).await;
    }

    #[tokio::test]
    async fn files_are_stored_with_their_message_and_track_their_status() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let other = MemberId::from_bytes([1; 32]);
        insert_file(&store, 1, room, other, file(10, FileStatus::Offered)).await;
        insert_file(&store, 2, room, other, file(1_000, FileStatus::Failed)).await;
        insert_file(&store, 3, room, other, file(10, FileStatus::Ready)).await;
        insert_file(&store, 4, room, store.me(), file(10, FileStatus::Ready)).await;

        let id = MessageId::from_bytes([1; 32]);
        assert_eq!(
            store.file(id).await.unwrap(),
            Some(file(10, FileStatus::Offered))
        );
        let message = store.message(id).await.unwrap().unwrap();
        let info = message.file.unwrap();
        assert_eq!((info.name.as_str(), info.size), ("report.pdf", 10));
        assert_eq!(info.status, FileStatus::Offered);

        // Not ready, from others, within the size limit.
        let failed = MessageId::from_bytes([2; 32]);
        assert_eq!(store.files_to_fetch(100).await.unwrap(), [id]);
        assert_eq!(store.files_to_fetch(1_000).await.unwrap(), [id, failed]);

        store.set_file_status(id, FileStatus::Ready).await.unwrap();
        assert_eq!(store.files_to_fetch(1_000).await.unwrap(), [failed]);
    }
}
