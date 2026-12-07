//! Files offered in messages (ours and others'): what their content is and where to fetch it.
//!
//! A file row is written together with its message ([`super::Tx::insert_message`]) and never
//! changes.

use sqlx::sqlite::SqliteConnection;
use sqlx::{Row, sqlite::SqliteRow};

use super::{Store, StoreError, parse};
use crate::ids::{BlobId, MessageId};
use crate::wire::{self, BlobProvider};

/// A file as stored with its message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredFile {
    /// Name as offered (already sanitised).
    pub name: String,
    pub size: u64,
    /// The content's hash.
    pub blob: BlobId,
    /// Where to fetch the content from.
    pub provider: BlobProvider,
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
        "INSERT INTO files (message_id, name, size, blob, provider) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(id.to_hex())
    .bind(&file.name)
    .bind(file.size as i64)
    .bind(file.blob.to_hex())
    .bind(provider)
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
}

fn to_file(row: &SqliteRow) -> Result<StoredFile, StoreError> {
    let provider: Vec<u8> = row.try_get("provider")?;
    let provider = wire::decode(&provider).map_err(|err| StoreError::Corrupt {
        column: "files.provider",
        value: err.to_string(),
    })?;
    Ok(StoredFile {
        name: row.try_get("name")?,
        size: row.try_get::<i64, _>("size")? as u64,
        blob: parse("files.blob", row.try_get("blob")?)?,
        provider,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::ids::MemberId;
    use crate::store::NewMessage;
    use serde_bytes::ByteArray;

    #[tokio::test]
    async fn files_are_stored_with_their_message() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let file = StoredFile {
            name: "report.pdf".into(),
            size: 10,
            blob: BlobId::from_bytes([3; 32]),
            provider: BlobProvider {
                endpoint: ByteArray::new([5; 32]),
                relays: vec!["https://relay.example./".into()],
                addrs: vec!["127.0.0.1:1".into()],
            },
        };
        let id = MessageId::from_bytes([1; 32]);
        let new = NewMessage {
            id,
            room,
            author: MemberId::from_bytes([1; 32]),
            sent_at_ms: 1,
            text: None,
            file: Some(file.clone()),
        };
        with_tx(&store, async |tx| tx.insert_message(&new).await).await;

        assert_eq!(store.file(id).await.unwrap(), Some(file));
        let info = store.message(id).await.unwrap().unwrap().file.unwrap();
        assert_eq!((info.name.as_str(), info.size), ("report.pdf", 10));
        assert_eq!(
            store.file(MessageId::from_bytes([2; 32])).await.unwrap(),
            None
        );
    }
}
