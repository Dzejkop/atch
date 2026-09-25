//! The `outbox` table: per-recipient delivery state for a stored message.
//!
//! The outbox worker is the only writer, so [`claim_due`] being a plain read is
//! a safe claim.

use rusqlite::{Connection, Row, params};

use super::{Db, DbResult, decode, decode_timestamp};
use crate::model::{MessageId, PeerId, Timestamp};

/// A queued delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    /// The message to deliver.
    pub message_id: MessageId,
    /// The recipient.
    pub peer_id: PeerId,
    /// How many attempts have been made.
    pub attempts: i64,
    /// When the next attempt is due.
    pub next_attempt_at: Timestamp,
    /// When the recipient acknowledged, if it did.
    pub acked_at: Option<Timestamp>,
}

const COLUMNS: &str = "message_id, peer_id, attempts, next_attempt_at, acked_at";

/// Queues a delivery unless one is already queued.
pub fn enqueue(
    conn: &Connection,
    message_id: MessageId,
    peer_id: PeerId,
    next_attempt_at: Timestamp,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO outbox (message_id, peer_id, attempts, next_attempt_at, acked_at)
         VALUES (?1, ?2, 0, ?3, NULL)
         ON CONFLICT(message_id, peer_id) DO NOTHING",
        params![
            message_id.to_string(),
            peer_id.to_string(),
            next_attempt_at.unix_seconds(),
        ],
    )?;
    Ok(())
}

/// Entries that are unacknowledged and due at `now`, oldest first.
pub fn claim_due(conn: &Connection, now: Timestamp, limit: u32) -> DbResult<Vec<OutboxEntry>> {
    let sql = format!(
        "SELECT {COLUMNS} FROM outbox
         WHERE acked_at IS NULL AND next_attempt_at <= ?1
         ORDER BY next_attempt_at ASC, message_id ASC LIMIT ?2"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    collect(&mut stmt.query(params![now.unix_seconds(), limit])?)
}

/// Every unacknowledged entry, oldest first.
pub fn list_pending(conn: &Connection, limit: u32) -> DbResult<Vec<OutboxEntry>> {
    let sql = format!(
        "SELECT {COLUMNS} FROM outbox
         WHERE acked_at IS NULL
         ORDER BY next_attempt_at ASC, message_id ASC LIMIT ?1"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    collect(&mut stmt.query(params![limit])?)
}

/// How many deliveries are still unacknowledged.
pub fn count_pending(conn: &Connection) -> DbResult<i64> {
    let count = conn.query_row(
        "SELECT COUNT(*) FROM outbox WHERE acked_at IS NULL",
        [],
        |row| row.get(0),
    )?;
    Ok(count)
}

/// Records that the recipient acknowledged the message.
///
/// Idempotent: only an unacknowledged entry is updated, so a repeat call
/// reports no change.
pub fn mark_delivered(
    conn: &Connection,
    message_id: MessageId,
    peer_id: PeerId,
    at: Timestamp,
) -> DbResult<bool> {
    let changed = conn.execute(
        "UPDATE outbox SET acked_at = ?3
         WHERE message_id = ?1 AND peer_id = ?2 AND acked_at IS NULL",
        params![
            message_id.to_string(),
            peer_id.to_string(),
            at.unix_seconds(),
        ],
    )?;
    Ok(changed == 1)
}

/// Records a failed attempt and schedules the next one, returning the total
/// number of attempts so far.
pub fn bump_attempt(
    conn: &Connection,
    message_id: MessageId,
    peer_id: PeerId,
    next_attempt_at: Timestamp,
) -> DbResult<i64> {
    let attempts = conn.query_row(
        "UPDATE outbox SET attempts = attempts + 1, next_attempt_at = ?3
         WHERE message_id = ?1 AND peer_id = ?2
         RETURNING attempts",
        params![
            message_id.to_string(),
            peer_id.to_string(),
            next_attempt_at.unix_seconds(),
        ],
        |row| row.get(0),
    )?;
    Ok(attempts)
}

fn collect(rows: &mut rusqlite::Rows<'_>) -> DbResult<Vec<OutboxEntry>> {
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        entries.push(row_to_entry(row)?);
    }
    Ok(entries)
}

fn row_to_entry(row: &Row<'_>) -> DbResult<OutboxEntry> {
    let message_id: String = row.get(0)?;
    let peer_id: String = row.get(1)?;
    let attempts: i64 = row.get(2)?;
    let next_attempt_at: i64 = row.get(3)?;
    let acked_at: Option<i64> = row.get(4)?;

    Ok(OutboxEntry {
        message_id: decode("outbox.message_id", &message_id)?,
        peer_id: decode("outbox.peer_id", &peer_id)?,
        attempts,
        next_attempt_at: decode_timestamp("outbox.next_attempt_at", next_attempt_at)?,
        acked_at: acked_at
            .map(|t| decode_timestamp("outbox.acked_at", t))
            .transpose()?,
    })
}

impl Db {
    /// Queues a delivery.
    pub async fn enqueue_outbox(
        &self,
        message_id: MessageId,
        peer_id: PeerId,
        next_attempt_at: Timestamp,
    ) -> DbResult<()> {
        self.call(move |conn| enqueue(conn, message_id, peer_id, next_attempt_at))
            .await
    }

    /// Entries that are unacknowledged and due now.
    pub async fn claim_due_outbox(&self, now: Timestamp, limit: u32) -> DbResult<Vec<OutboxEntry>> {
        self.call(move |conn| claim_due(conn, now, limit)).await
    }

    /// Every unacknowledged entry.
    pub async fn pending_outbox(&self, limit: u32) -> DbResult<Vec<OutboxEntry>> {
        self.call(move |conn| list_pending(conn, limit)).await
    }

    /// How many deliveries are still unacknowledged.
    pub async fn pending_outbox_count(&self) -> DbResult<i64> {
        self.call(|conn| count_pending(conn)).await
    }

    /// Records an acknowledgement.
    pub async fn mark_delivered(
        &self,
        message_id: MessageId,
        peer_id: PeerId,
        at: Timestamp,
    ) -> DbResult<bool> {
        self.call(move |conn| mark_delivered(conn, message_id, peer_id, at))
            .await
    }

    /// Records a failed attempt and reschedules.
    pub async fn bump_outbox_attempt(
        &self,
        message_id: MessageId,
        peer_id: PeerId,
        next_attempt_at: Timestamp,
    ) -> DbResult<i64> {
        self.call(move |conn| bump_attempt(conn, message_id, peer_id, next_attempt_at))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ChannelKey, Message, MessageKind, Nonce};
    use crate::testutil::TempDir;
    use iroh::SecretKey;
    use iroh::Signature;

    fn peer() -> PeerId {
        PeerId::from_public_key(SecretKey::generate().public())
    }

    /// Creates a peer and a message so the outbox's foreign keys hold.
    async fn seed(db: &Db) -> (PeerId, MessageId) {
        let bob = peer();
        db.accept_peer(bob, None, None).await.unwrap();

        let me = peer();
        let message = Message {
            id: MessageId::of(b"payload"),
            room_id: None,
            sender_id: me,
            recipient_id: Some(bob),
            kind: MessageKind::Text,
            body: "payload".into(),
            blob_hash: None,
            ts: Timestamp::now(),
            lamport: 1,
            seq: 0,
            sig: Signature::from_bytes(&[0u8; 64]),
            nonce: Nonce::generate().unwrap(),
        };
        let channel = ChannelKey::dm(me, bob);
        db.insert_message(&message, channel).await.unwrap();
        (bob, message.id)
    }

    #[tokio::test]
    async fn claim_and_ack_lifecycle() {
        let tmp = TempDir::new("db-outbox").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();
        let (bob, message_id) = seed(&db).await;

        let now = Timestamp::now();
        db.enqueue_outbox(message_id, bob, now).await.unwrap();
        // Enqueuing again is a no-op.
        db.enqueue_outbox(message_id, bob, now).await.unwrap();

        let due = db.claim_due_outbox(now, 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].message_id, message_id);
        assert_eq!(due[0].peer_id, bob);
        assert_eq!(due[0].attempts, 0);

        // A future schedule time is not yet due.
        let later = Timestamp::from_unix_seconds(now.unix_seconds() + 60).unwrap();
        assert!(db.claim_due_outbox(now, 10).await.unwrap().len() == 1);
        db.bump_outbox_attempt(message_id, bob, later)
            .await
            .unwrap();
        assert!(db.claim_due_outbox(now, 10).await.unwrap().is_empty());
        assert_eq!(db.claim_due_outbox(later, 10).await.unwrap()[0].attempts, 1);
        assert_eq!(
            db.bump_outbox_attempt(message_id, bob, later)
                .await
                .unwrap(),
            2
        );

        assert!(db.mark_delivered(message_id, bob, now).await.unwrap());
        assert!(db.claim_due_outbox(later, 10).await.unwrap().is_empty());
        assert!(db.pending_outbox(10).await.unwrap().is_empty());
        // Acking an already-acked entry reports no change.
        assert!(!db.mark_delivered(message_id, bob, now).await.unwrap());

        db.shutdown().await;
    }

    #[test]
    fn the_outbox_foreign_key_requires_an_existing_message() {
        let tmp = TempDir::new("db-outbox-fk").unwrap();
        let mut conn = Connection::open(tmp.join("atch.db")).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        super::super::migrations()
            .to_latest(&mut conn)
            .expect("migrations apply");

        let result = enqueue(&conn, MessageId::of(b"missing"), peer(), Timestamp::now());
        assert!(
            matches!(result, Err(super::super::DbError::Sqlite(_))),
            "an outbox row for a missing message must be rejected"
        );
    }
}
