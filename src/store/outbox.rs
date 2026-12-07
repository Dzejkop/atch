//! Our own messages between sealing and publishing.
//!
//! A message is queued here in the same transaction that stores the sessions its sealing
//! advanced, and removed once it is published. Whatever is still here on start was perhaps
//! never published: it is sealed again (advancing the sessions again, never reusing a message
//! key) and published under the same envelope id, which receivers deduplicate.

use sqlx::Row;

use super::{Store, StoreError, Tx, parse};
use crate::ids::RoomId;

/// A queued message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outgoing {
    /// Queue position.
    pub seq: i64,
    pub room: RoomId,
    pub envelope_id: [u8; 32],
    /// CBOR-encoded [`crate::wire::Wire`].
    pub body: Vec<u8>,
}

impl Tx {
    /// Queues a message; returns its queue position.
    pub async fn queue_outgoing(
        &mut self,
        room: RoomId,
        envelope_id: [u8; 32],
        body: &[u8],
    ) -> Result<i64, StoreError> {
        let result =
            sqlx::query("INSERT INTO outbox (room_id, envelope_id, body) VALUES (?, ?, ?)")
                .bind(room.to_hex())
                .bind(data_encoding::HEXLOWER.encode(&envelope_id))
                .bind(body)
                .execute(&mut *self.tx)
                .await?;
        Ok(result.last_insert_rowid())
    }
}

impl Store {
    /// Everything still queued, oldest first.
    pub async fn outgoing(&self) -> Result<Vec<Outgoing>, StoreError> {
        let rows = sqlx::query("SELECT seq, room_id, envelope_id, body FROM outbox ORDER BY seq")
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                let id: String = row.try_get("envelope_id")?;
                let envelope_id = data_encoding::HEXLOWER
                    .decode(id.as_bytes())
                    .ok()
                    .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                    .ok_or(StoreError::Corrupt {
                        column: "outbox.envelope_id",
                        value: id,
                    })?;
                Ok(Outgoing {
                    seq: row.try_get("seq")?,
                    room: parse("outbox.room_id", row.try_get("room_id")?)?,
                    envelope_id,
                    body: row.try_get("body")?,
                })
            })
            .collect()
    }

    /// Removes a published message from the queue.
    pub async fn sent(&self, seq: i64) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM outbox WHERE seq = ?")
            .bind(seq)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Drops everything queued for `room` (we are no longer a member).
    pub async fn drop_outgoing(&self, room: RoomId) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM outbox WHERE room_id = ?")
            .bind(room.to_hex())
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
