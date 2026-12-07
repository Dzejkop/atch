//! Messages table and the read cursor.
//!
//! Arrival order (`seq`) is the order agents consume messages in: sync can deliver an old
//! message late, and it must still be seen. "Read" is a per-message flag rather than a single
//! position for the same reason. Our own messages are stored already read.

use sqlx::Row;
use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::files::{self, StoredFile};
use super::{Store, StoreError, Tx, now_ms, parse};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::{FileInfo, MemberRef, Message, RoomRef};

/// A message to persist.
#[derive(Clone, Debug)]
pub struct NewMessage {
    pub id: MessageId,
    pub room: RoomId,
    pub author: MemberId,
    pub sent_at_ms: u64,
    pub text: Option<String>,
    pub file: Option<StoredFile>,
}

/// Message query with room and author names joined in; `$tail` adds WHERE/ORDER clauses.
/// A macro (not `format!`) so the SQL stays a static string.
macro_rules! select_messages {
    ($tail:literal) => {
        concat!(
            "SELECT g.seq, g.id, g.room_id, r.name AS room_name, g.author,
                m.name AS author_name, g.sent_at, g.received_at, g.text,
                f.name AS file_name, f.size AS file_size, f.status AS file_status
             FROM messages g
             JOIN rooms r ON r.id = g.room_id
             LEFT JOIN members m ON m.room_id = g.room_id AND m.member_id = g.author
             LEFT JOIN files f ON f.message_id = g.id ",
            $tail
        )
    };
}

impl Tx {
    /// Stores a message (and its file) unless it is already known; returns it only if it was
    /// new.
    pub async fn insert_message(
        &mut self,
        new: &NewMessage,
    ) -> Result<Option<Message>, StoreError> {
        let result = sqlx::query(
            "INSERT INTO messages (id, room_id, author, sent_at, received_at, text, read)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(new.id.to_hex())
        .bind(new.room.to_hex())
        .bind(new.author.to_hex())
        .bind(new.sent_at_ms as i64)
        .bind(now_ms() as i64)
        .bind(&new.text)
        .bind(new.author == self.me)
        .execute(&mut *self.tx)
        .await?;
        if result.rows_affected() == 0 {
            return Ok(None);
        }
        if let Some(file) = &new.file {
            files::insert(&mut self.tx, new.id, file).await?;
        }
        message(&mut self.tx, self.me, new.id).await
    }
}

impl Store {
    pub async fn message(&self, id: MessageId) -> Result<Option<Message>, StoreError> {
        let mut conn = self.pool.acquire().await?;
        message(&mut conn, self.me, id).await
    }

    /// Unread messages from others (optionally in one room), oldest arrival first, at most
    /// `limit` of them.
    ///
    /// Unless `peek`, they are marked read in the same transaction that selects them, so
    /// concurrent callers each get a disjoint batch, each in arrival order.
    pub async fn take_unread(
        &self,
        room: Option<RoomId>,
        peek: bool,
        limit: Option<u32>,
    ) -> Result<Vec<Message>, StoreError> {
        let limit = limit.map_or(-1, i64::from);
        let room = room.map(|r| r.to_hex());
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(select_messages!(
            "WHERE g.read = 0 AND (?1 IS NULL OR g.room_id = ?1) ORDER BY g.seq LIMIT ?2"
        ))
        .bind(&room)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        let messages = rows
            .into_iter()
            .map(|row| to_message(row, self.me))
            .collect::<Result<Vec<_>, _>>()?;
        if !peek {
            for message in &messages {
                sqlx::query("UPDATE messages SET read = 1 WHERE id = ?")
                    .bind(message.id.to_hex())
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(messages)
    }

    /// Undoes [`Self::take_unread`] for messages that could not be handed to the client.
    pub async fn mark_unread(&self, ids: &[MessageId]) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        for id in ids {
            sqlx::query("UPDATE messages SET read = 0 WHERE id = ? AND author != ?")
                .bind(id.to_hex())
                .bind(self.me.to_hex())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// History of a room (ours and others'), the `limit` most recent before `before`,
    /// returned oldest first. Does not touch read flags.
    pub async fn list_messages(
        &self,
        room: RoomId,
        limit: u32,
        before: Option<MessageId>,
    ) -> Result<Vec<Message>, StoreError> {
        let rows = sqlx::query(select_messages!(
            "WHERE g.room_id = ?1
               AND (?2 IS NULL OR g.seq < (SELECT seq FROM messages WHERE id = ?2))
             ORDER BY g.seq DESC LIMIT ?3"
        ))
        .bind(room.to_hex())
        .bind(before.map(|id| id.to_hex()))
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let mut messages = rows
            .into_iter()
            .map(|row| to_message(row, self.me))
            .collect::<Result<Vec<_>, _>>()?;
        messages.reverse();
        Ok(messages)
    }

    /// All message ids, for id-prefix resolution.
    pub async fn message_ids(&self) -> Result<Vec<MessageId>, StoreError> {
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM messages")
            .fetch_all(&self.pool)
            .await?;
        ids.into_iter().map(|id| parse("messages.id", id)).collect()
    }
}

async fn message(
    conn: &mut SqliteConnection,
    me: MemberId,
    id: MessageId,
) -> Result<Option<Message>, StoreError> {
    let row = sqlx::query(select_messages!("WHERE g.id = ?"))
        .bind(id.to_hex())
        .fetch_optional(&mut *conn)
        .await?;
    row.map(|row| to_message(row, me)).transpose()
}

fn to_message(row: SqliteRow, me: MemberId) -> Result<Message, StoreError> {
    let author: MemberId = parse("messages.author", row.try_get("author")?)?;
    let file_name: Option<String> = row.try_get("file_name")?;
    let file = match file_name {
        Some(name) => Some(FileInfo {
            name,
            size: row.try_get::<i64, _>("file_size")? as u64,
            status: files::status(row.try_get("file_status")?)?,
        }),
        None => None,
    };
    Ok(Message {
        id: parse("messages.id", row.try_get("id")?)?,
        room: RoomRef {
            id: parse("messages.room_id", row.try_get("room_id")?)?,
            name: row.try_get("room_name")?,
        },
        author: MemberRef {
            id: author,
            name: row.try_get("author_name")?,
        },
        mine: author == me,
        sent_at_ms: row.try_get::<i64, _>("sent_at")? as u64,
        received_at_ms: row.try_get::<i64, _>("received_at")? as u64,
        text: row.try_get("text")?,
        file,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    async fn insert(store: &Store, new: NewMessage) -> Option<Message> {
        with_tx(store, async |tx| tx.insert_message(&new).await).await
    }

    fn text(id: u8, room: RoomId, author: MemberId) -> NewMessage {
        sent_at(id, room, author, 1_000 * u64::from(id))
    }

    fn sent_at(id: u8, room: RoomId, author: MemberId, sent_at_ms: u64) -> NewMessage {
        NewMessage {
            id: MessageId::from_bytes([id; 32]),
            room,
            author,
            sent_at_ms,
            text: Some(format!("m{id}")),
            file: None,
        }
    }

    #[tokio::test]
    async fn inserts_are_idempotent() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let other = MemberId::from_bytes([1; 32]);
        assert!(insert(&store, text(1, room, other)).await.is_some());
        assert!(insert(&store, text(1, room, other)).await.is_none());
        assert_eq!(store.list_messages(room, 10, None).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn read_cursor_skips_own_messages_and_supports_peek() {
        let (_dir, store) = store().await;
        let r1 = room(&store, 1, "one").await;
        let r2 = room(&store, 2, "two").await;
        let other = MemberId::from_bytes([1; 32]);
        let me = store.me();

        insert(&store, text(1, r1, other)).await;
        insert(&store, text(2, r1, me)).await;
        insert(&store, text(3, r2, other)).await;

        let peeked = store.take_unread(None, true, None).await.unwrap();
        assert_eq!(peeked.len(), 2, "own messages are never unread");

        let only_r2 = store.take_unread(Some(r2), false, None).await.unwrap();
        assert_eq!(only_r2.len(), 1);
        assert_eq!(only_r2[0].text.as_deref(), Some("m3"));

        let rest = store.take_unread(None, false, None).await.unwrap();
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].room.name, "one");
        assert!(
            store
                .take_unread(None, false, None)
                .await
                .unwrap()
                .is_empty()
        );

        // A late-arriving message that was *sent* long before everything read so far is still
        // delivered: the cursor is about arrival, not the sender's clock.
        insert(&store, sent_at(4, r1, other, 1)).await;
        let late = store.take_unread(None, false, None).await.unwrap();
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].text.as_deref(), Some("m4"));
        assert!(late[0].sent_at_ms < rest[0].sent_at_ms);
    }

    #[tokio::test]
    async fn concurrent_takers_get_disjoint_ordered_batches() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let other = MemberId::from_bytes([1; 32]);
        for id in 1..=40 {
            // Sent in reverse, so arrival order differs from the sender's clock.
            let message = sent_at(id, room, other, 100 - u64::from(id));
            insert(&store, message).await;
        }
        let takers = (0..8).map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                let mut got = Vec::new();
                loop {
                    let batch = store.take_unread(None, false, Some(3)).await.unwrap();
                    if batch.is_empty() {
                        return got;
                    }
                    assert!(batch.len() <= 3);
                    let ids: Vec<u8> = batch.iter().map(|m| m.id.as_bytes()[0]).collect();
                    assert!(
                        ids.windows(2).all(|w| w[0] < w[1]),
                        "arrival order: {ids:?}"
                    );
                    got.extend(ids);
                }
            })
        });
        let mut all: Vec<u8> = Vec::new();
        for taker in takers {
            all.extend(taker.await.unwrap());
        }
        all.sort_unstable();
        assert_eq!(
            all,
            (1..=40).collect::<Vec<u8>>(),
            "every message exactly once"
        );

        let ids: Vec<_> = (1..=2).map(|id| MessageId::from_bytes([id; 32])).collect();
        store.mark_unread(&ids).await.unwrap();
        let again = store.take_unread(None, false, None).await.unwrap();
        assert_eq!(again.iter().map(|m| m.id).collect::<Vec<_>>(), ids);
    }

    #[tokio::test]
    async fn history_pages_backwards() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let other = MemberId::from_bytes([1; 32]);
        for id in 1..=5 {
            insert(&store, text(id, room, other)).await;
        }
        let last_two = store.list_messages(room, 2, None).await.unwrap();
        assert_eq!(
            last_two
                .iter()
                .map(|m| m.text.clone().unwrap())
                .collect::<Vec<_>>(),
            ["m4", "m5"]
        );
        let before = store
            .list_messages(room, 2, Some(last_two[0].id))
            .await
            .unwrap();
        assert_eq!(
            before
                .iter()
                .map(|m| m.text.clone().unwrap())
                .collect::<Vec<_>>(),
            ["m2", "m3"]
        );
    }
}
