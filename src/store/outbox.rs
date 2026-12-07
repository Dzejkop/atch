//! Our own messages between sending and publishing.
//!
//! A message is queued here together with the members it is for (each at its membership
//! generation): the room's members in our view when it was sent. It is sealed (advancing the
//! sessions) and published from here, and removed once published. Whatever is still here, after
//! a failed publish or a crash, may never have been published: it is sealed again (advancing the
//! sessions again, never reusing a message key), for those of its recipients that are still
//! members in the same generation, and published under the same envelope id, which receivers
//! deduplicate.

use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::{Store, StoreError, Tx, parse};
use crate::ids::{MemberId, RoomId};

/// A queued message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outgoing {
    /// Queue position.
    pub seq: i64,
    pub envelope_id: [u8; 32],
    /// CBOR-encoded [`crate::wire::Wire`].
    pub body: Vec<u8>,
    /// The members it is for, each with its membership generation at the time it was sent.
    pub recipients: Vec<(MemberId, u64)>,
}

impl Tx {
    /// Queues a message for `recipients`; returns its queue position.
    pub async fn queue_outgoing(
        &mut self,
        room: RoomId,
        envelope_id: [u8; 32],
        body: &[u8],
        recipients: &[(MemberId, u64)],
    ) -> Result<i64, StoreError> {
        let recipients: Vec<(String, u64)> = recipients
            .iter()
            .map(|(member, generation)| (member.to_hex(), *generation))
            .collect();
        let recipients = serde_json::to_string(&recipients).map_err(|err| StoreError::Corrupt {
            column: "outbox.recipients",
            value: err.to_string(),
        })?;
        let result = sqlx::query(
            "INSERT INTO outbox (room_id, envelope_id, body, recipients) VALUES (?, ?, ?, ?)",
        )
        .bind(room.to_hex())
        .bind(data_encoding::HEXLOWER.encode(&envelope_id))
        .bind(body)
        .bind(recipients)
        .execute(&mut *self.tx)
        .await?;
        Ok(result.last_insert_rowid())
    }

    /// The oldest message queued in `room`.
    pub async fn next_outgoing(&mut self, room: RoomId) -> Result<Option<Outgoing>, StoreError> {
        sqlx::query(
            "SELECT seq, envelope_id, body, recipients FROM outbox WHERE room_id = ?
             ORDER BY seq LIMIT 1",
        )
        .bind(room.to_hex())
        .fetch_optional(&mut *self.tx)
        .await?
        .map(outgoing)
        .transpose()
    }

    /// Removes a message from the queue (published, or not to be published).
    pub async fn unqueue(&mut self, seq: i64) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM outbox WHERE seq = ?")
            .bind(seq)
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Drops everything queued for `room` (we are no longer a member).
    pub async fn drop_outgoing(&mut self, room: RoomId) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM outbox WHERE room_id = ?")
            .bind(room.to_hex())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }
}

impl Store {
    /// Rooms with queued messages.
    pub async fn outbox_rooms(&self) -> Result<Vec<RoomId>, StoreError> {
        let rooms: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT room_id FROM outbox ORDER BY room_id")
                .fetch_all(&self.pool)
                .await?;
        rooms
            .into_iter()
            .map(|room| parse("outbox.room_id", room))
            .collect()
    }

    /// Removes a published message from the queue.
    pub async fn sent(&self, seq: i64) -> Result<(), StoreError> {
        let mut tx = self.begin().await?;
        tx.unqueue(seq).await?;
        tx.commit().await
    }
}

fn outgoing(row: SqliteRow) -> Result<Outgoing, StoreError> {
    let id: String = row.try_get("envelope_id")?;
    let envelope_id = data_encoding::HEXLOWER
        .decode(id.as_bytes())
        .ok()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .ok_or(StoreError::Corrupt {
            column: "outbox.envelope_id",
            value: id,
        })?;
    let json: String = row.try_get("recipients")?;
    let corrupt = |value: String| StoreError::Corrupt {
        column: "outbox.recipients",
        value,
    };
    let recipients: Vec<(String, u64)> =
        serde_json::from_str(&json).map_err(|_| corrupt(json.clone()))?;
    let recipients = recipients
        .into_iter()
        .map(|(member, generation)| {
            let member = member.parse().map_err(|_| corrupt(member))?;
            Ok((member, generation))
        })
        .collect::<Result<_, StoreError>>()?;
    Ok(Outgoing {
        seq: row.try_get("seq")?,
        envelope_id,
        body: row.try_get("body")?,
        recipients,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    #[tokio::test]
    async fn messages_queue_per_room_in_order_with_their_recipients() {
        let (_dir, store) = store().await;
        let (r1, r2) = (room(&store, 1, "one").await, room(&store, 2, "two").await);
        let to = [(MemberId::from_bytes([5; 32]), 3)];
        let (first, _) = with_tx(&store, async |tx| {
            let first = tx.queue_outgoing(r1, [1; 32], b"a", &to).await?;
            let second = tx.queue_outgoing(r1, [2; 32], b"b", &[]).await?;
            tx.queue_outgoing(r2, [3; 32], b"c", &[]).await?;
            Ok((first, second))
        })
        .await;
        assert_eq!(store.outbox_rooms().await.unwrap(), [r1, r2]);
        let next = with_tx(&store, async |tx| tx.next_outgoing(r1).await).await;
        assert_eq!(
            next,
            Some(Outgoing {
                seq: first,
                envelope_id: [1; 32],
                body: b"a".to_vec(),
                recipients: to.to_vec(),
            })
        );
        store.sent(first).await.unwrap();
        let next = with_tx(&store, async |tx| tx.next_outgoing(r1).await).await;
        assert_eq!(next.unwrap().envelope_id, [2; 32]);
        with_tx(&store, async |tx| tx.drop_outgoing(r1).await).await;
        assert_eq!(store.outbox_rooms().await.unwrap(), [r2]);
    }
}
