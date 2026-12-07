//! Olm sessions per (room, peer), as encrypted pickles (see [`crate::crypto`]).

use super::{StoreError, Tx};
use crate::ids::{MemberId, RoomId};

impl Tx {
    /// Our sessions with `peer` in `room`, most preferred first.
    pub async fn sessions(
        &mut self,
        room: RoomId,
        peer: MemberId,
    ) -> Result<Vec<String>, StoreError> {
        let json: Option<String> =
            sqlx::query_scalar("SELECT pickles FROM sessions WHERE room_id = ? AND peer = ?")
                .bind(room.to_hex())
                .bind(peer.to_hex())
                .fetch_optional(&mut *self.tx)
                .await?;
        match json {
            Some(json) => serde_json::from_str(&json).map_err(|_| StoreError::Corrupt {
                column: "sessions.pickles",
                value: json,
            }),
            None => Ok(Vec::new()),
        }
    }

    pub async fn save_sessions(
        &mut self,
        room: RoomId,
        peer: MemberId,
        pickles: &[String],
    ) -> Result<(), StoreError> {
        let json = serde_json::to_string(pickles).map_err(|err| StoreError::Corrupt {
            column: "sessions.pickles",
            value: err.to_string(),
        })?;
        sqlx::query(
            "INSERT INTO sessions (room_id, peer, pickles) VALUES (?, ?, ?)
             ON CONFLICT (room_id, peer) DO UPDATE SET pickles = excluded.pickles",
        )
        .bind(room.to_hex())
        .bind(peer.to_hex())
        .bind(json)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    /// Forgets our sessions with everyone in `room` (our own membership started or ended).
    pub async fn drop_room_sessions(&mut self, room: RoomId) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM sessions WHERE room_id = ?")
            .bind(room.to_hex())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }

    /// Forgets our sessions with `peer` in `room` (its membership started or ended).
    pub async fn drop_sessions(&mut self, room: RoomId, peer: MemberId) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM sessions WHERE room_id = ? AND peer = ?")
            .bind(room.to_hex())
            .bind(peer.to_hex())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    #[tokio::test]
    async fn sessions_are_kept_per_room_and_peer() {
        let (_dir, store) = store().await;
        let (r1, r2) = (room(&store, 1, "one").await, room(&store, 2, "two").await);
        let peer = MemberId::from_bytes([5; 32]);
        let pickles = vec!["a".to_owned(), "b".to_owned()];
        with_tx(&store, async |tx| {
            tx.save_sessions(r1, peer, &pickles).await
        })
        .await;
        assert_eq!(
            with_tx(&store, async |tx| tx.sessions(r1, peer).await).await,
            pickles
        );
        assert!(
            with_tx(&store, async |tx| tx.sessions(r2, peer).await)
                .await
                .is_empty()
        );
        with_tx(&store, async |tx| tx.drop_sessions(r1, peer).await).await;
        assert!(
            with_tx(&store, async |tx| tx.sessions(r1, peer).await)
                .await
                .is_empty()
        );
        with_tx(&store, async |tx| {
            tx.save_sessions(r2, peer, &pickles).await
        })
        .await;
        with_tx(&store, async |tx| tx.drop_room_sessions(r2).await).await;
        assert!(
            with_tx(&store, async |tx| tx.sessions(r2, peer).await)
                .await
                .is_empty()
        );
    }
}
