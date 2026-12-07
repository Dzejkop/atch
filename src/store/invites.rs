//! Invites minted by this node: the local admission policy behind invite codes.
//!
//! The code itself carries no secret (see [`crate::invite`]); what makes a join request
//! acceptable is an unexpired invite with uses left for that room in *this* table.

use super::{Store, StoreError, now_ms};
use crate::ids::RoomId;

impl Store {
    pub async fn insert_invite(
        &self,
        room: RoomId,
        expires_at_ms: u64,
        uses: u32,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO invites (room_id, created_at, expires_at, uses_left) VALUES (?, ?, ?, ?)",
        )
        .bind(room.to_hex())
        .bind(now_ms() as i64)
        .bind(expires_at_ms as i64)
        .bind(i64::from(uses))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Spends one use of a valid invite for `room` (the one expiring soonest). Returns whether
    /// one was available.
    pub async fn consume_invite(&self, room: RoomId, now_ms: u64) -> Result<bool, StoreError> {
        let result = sqlx::query(
            "UPDATE invites SET uses_left = uses_left - 1
             WHERE id = (SELECT id FROM invites
                         WHERE room_id = ?1 AND expires_at > ?2 AND uses_left > 0
                         ORDER BY expires_at LIMIT 1)",
        )
        .bind(room.to_hex())
        .bind(now_ms as i64)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;

    #[tokio::test]
    async fn invites_expire_and_run_out() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        assert!(!store.consume_invite(room, 100).await.unwrap());

        store.insert_invite(room, 1_000, 2).await.unwrap();
        assert!(store.consume_invite(room, 100).await.unwrap());
        assert!(!store.consume_invite(room, 1_000).await.unwrap(), "expired");
        assert!(store.consume_invite(room, 200).await.unwrap());
        assert!(!store.consume_invite(room, 300).await.unwrap(), "used up");
    }
}
