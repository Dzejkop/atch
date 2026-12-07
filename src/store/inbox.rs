//! Bookkeeping for incoming room operations: which ones were processed, and messages parked
//! until their author's membership is known.
//!
//! p2panda delivers each author's operations in log order but at least once (again after a
//! restart, until acknowledged). Olm decryption consumes keys, so an operation must not be
//! applied twice: its effect is stored in the same transaction that raises the (room, author)
//! high-water mark, and anything at or below the mark is skipped.
//!
//! Logs of different authors sync independently, so a member's message (or `Leave`) can arrive
//! before the owner's `Add` of that member's generation. Such operations are parked, and so is
//! everything after them in the author's log, and applied in arrival order once that `Add`
//! arrived (see `daemon/receive.rs`). Parked messages are bounded per author and per room, the
//! oldest dropped first; parked `Leave`s count towards the bounds but are never dropped, since a
//! lost one would leave us listing a member that left.
//!
//! The node only syncs rooms with peers we allowed (members, former members, the inviter), so
//! operations by authors that were never members can reach the inbox only if an allowed peer
//! relays them; the bounds are what limits that.

use sqlx::Row;

use super::{Store, StoreError, Tx, parse};
use crate::ids::{MemberId, RoomId};

/// Most messages parked per (room, author).
pub const MAX_PARKED_PER_AUTHOR: i64 = 256;

/// Most messages parked per room.
pub const MAX_PARKED_PER_ROOM: i64 = 1024;

/// A parked operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parked {
    /// Queue position (arrival order).
    pub seq: i64,
    pub sent_at_ms: u64,
    /// CBOR-encoded [`crate::wire::RoomOp`]: a message or a `Leave`.
    pub op: Vec<u8>,
}

impl Tx {
    /// The highest log position of `author` in `room` that was processed.
    pub async fn processed(
        &mut self,
        room: RoomId,
        author: MemberId,
    ) -> Result<Option<u64>, StoreError> {
        let seq: Option<i64> =
            sqlx::query_scalar("SELECT seq FROM processed WHERE room_id = ? AND author = ?")
                .bind(room.to_hex())
                .bind(author.to_hex())
                .fetch_optional(&mut *self.tx)
                .await?;
        Ok(seq.map(|seq| seq as u64))
    }

    /// Records that `author`'s operations in `room` up to `seq` are processed.
    pub async fn mark_processed(
        &mut self,
        room: RoomId,
        author: MemberId,
        seq: u64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO processed (room_id, author, seq) VALUES (?1, ?2, ?3)
             ON CONFLICT (room_id, author) DO UPDATE SET seq = MAX(seq, excluded.seq)",
        )
        .bind(room.to_hex())
        .bind(author.to_hex())
        .bind(seq as i64)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    /// Parks an operation (`leave`: a `Leave`, else a message), dropping the oldest messages of
    /// the author and of the room beyond the bounds. Returns how many were dropped.
    pub async fn park(
        &mut self,
        room: RoomId,
        author: MemberId,
        sent_at_ms: u64,
        op: &[u8],
        leave: bool,
    ) -> Result<u64, StoreError> {
        sqlx::query(
            "INSERT INTO parked (room_id, author, sent_at, op, leave) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(room.to_hex())
        .bind(author.to_hex())
        .bind(sent_at_ms as i64)
        .bind(op)
        .bind(leave)
        .execute(&mut *self.tx)
        .await?;
        let by_author = sqlx::query(
            "DELETE FROM parked WHERE leave = 0 AND seq IN (
                SELECT seq FROM parked WHERE room_id = ?1 AND author = ?2
                ORDER BY seq DESC LIMIT -1 OFFSET ?3)",
        )
        .bind(room.to_hex())
        .bind(author.to_hex())
        .bind(MAX_PARKED_PER_AUTHOR)
        .execute(&mut *self.tx)
        .await?
        .rows_affected();
        let by_room = sqlx::query(
            "DELETE FROM parked WHERE leave = 0 AND seq IN (
                SELECT seq FROM parked WHERE room_id = ?1
                ORDER BY seq DESC LIMIT -1 OFFSET ?2)",
        )
        .bind(room.to_hex())
        .bind(MAX_PARKED_PER_ROOM)
        .execute(&mut *self.tx)
        .await?
        .rows_affected();
        Ok(by_author + by_room)
    }

    pub async fn unpark(&mut self, seq: i64) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM parked WHERE seq = ?")
            .bind(seq)
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Whether `author` has operations parked in `room`.
    pub async fn has_parked(&mut self, room: RoomId, author: MemberId) -> Result<bool, StoreError> {
        Ok(self.next_parked(room, author).await?.is_some())
    }

    /// `author`'s oldest parked operation in `room`.
    pub async fn next_parked(
        &mut self,
        room: RoomId,
        author: MemberId,
    ) -> Result<Option<Parked>, StoreError> {
        let row = sqlx::query(
            "SELECT seq, sent_at, op FROM parked WHERE room_id = ? AND author = ?
             ORDER BY seq LIMIT 1",
        )
        .bind(room.to_hex())
        .bind(author.to_hex())
        .fetch_optional(&mut *self.tx)
        .await?;
        row.map(|row| {
            Ok(Parked {
                seq: row.try_get("seq")?,
                sent_at_ms: row.try_get::<i64, _>("sent_at")? as u64,
                op: row.try_get("op")?,
            })
        })
        .transpose()
    }
}

impl Store {
    /// See [`Tx::processed`].
    pub async fn processed(
        &self,
        room: RoomId,
        author: MemberId,
    ) -> Result<Option<u64>, StoreError> {
        let mut tx = self.begin().await?;
        let seq = tx.processed(room, author).await?;
        tx.commit().await?;
        Ok(seq)
    }

    /// Authors with parked operations in `room`.
    pub async fn parked_authors(&self, room: RoomId) -> Result<Vec<MemberId>, StoreError> {
        let authors: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT author FROM parked WHERE room_id = ?")
                .bind(room.to_hex())
                .fetch_all(&self.pool)
                .await?;
        authors
            .into_iter()
            .map(|author| parse("parked.author", author))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    #[tokio::test]
    async fn processed_marks_only_move_forward() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let author = MemberId::from_bytes([2; 32]);
        assert_eq!(
            with_tx(&store, async |tx| tx.processed(room, author).await).await,
            None
        );
        with_tx(&store, async |tx| tx.mark_processed(room, author, 5).await).await;
        with_tx(&store, async |tx| tx.mark_processed(room, author, 3).await).await;
        assert_eq!(
            with_tx(&store, async |tx| tx.processed(room, author).await).await,
            Some(5)
        );
    }

    #[tokio::test]
    async fn parking_is_bounded_and_ordered() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let (a, b) = (MemberId::from_bytes([2; 32]), MemberId::from_bytes([3; 32]));
        // A leave first: it is the oldest, but never dropped.
        with_tx(&store, async |tx| tx.park(room, a, 0, &[9], true).await).await;
        let total = MAX_PARKED_PER_AUTHOR + 2;
        for i in 1..total {
            let op = [0];
            with_tx(&store, async |tx| {
                tx.park(room, a, i as u64, &op, false).await
            })
            .await;
        }
        with_tx(&store, async |tx| tx.park(room, b, 0, &[1], false).await).await;

        // The oldest message beyond the bound was dropped (the leave stays, above the bound);
        // what is left comes back oldest first.
        let next = async |store: &Store| {
            with_tx(store, async |tx| tx.next_parked(room, a).await)
                .await
                .unwrap()
        };
        let first = next(&store).await;
        assert_eq!((first.sent_at_ms, first.op), (0, vec![9]));
        with_tx(&store, async |tx| tx.unpark(first.seq).await).await;
        assert_eq!(next(&store).await.sent_at_ms, 2);
        let mut authors = store.parked_authors(room).await.unwrap();
        authors.sort();
        assert_eq!(authors, [a, b]);
        assert!(with_tx(&store, async |tx| tx.has_parked(room, b).await).await);
    }
}
