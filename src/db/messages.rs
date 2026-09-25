//! The `messages` table and the `read_cursor` that tracks what `atch msg recv` has
//! already delivered.
//!
//! `seq` is assigned per [`ChannelKey`] by this module, never by the caller, so
//! the cursor arithmetic is monotonic regardless of how messages arrive.

use rusqlite::{Connection, OptionalExtension, Row, named_params, params};

use super::{Db, DbError, DbResult, decode, decode_timestamp};
use crate::model::{
    ChannelKey, Message, MessageId, PeerId, RoomId, signature_from_hex, signature_to_hex,
};

const COLUMNS: &str =
    "id, room_id, sender_id, recipient_id, kind, body, blob_hash, ts, lamport, seq, sig, nonce";

const DM_PREDICATE: &str = "room_id IS NULL AND \
    ((sender_id = :me AND recipient_id = :peer) OR (sender_id = :peer AND recipient_id = :me))";
const ROOM_PREDICATE: &str = "room_id = :room";

fn predicate_sql(channel: &ChannelKey) -> &'static str {
    match channel {
        ChannelKey::Dm { .. } => DM_PREDICATE,
        ChannelKey::Room { .. } => ROOM_PREDICATE,
    }
}

/// Inserts `message` unless a row with the same content-addressed id exists.
///
/// Returns the per-channel sequence number assigned on insert, or `None` when
/// the message was already present. The `seq` field carried by `message` is
/// ignored. `local`-relative channel bookkeeping uses `channel`.
pub fn insert_if_absent(
    conn: &Connection,
    message: &Message,
    channel: &ChannelKey,
) -> DbResult<Option<i64>> {
    let seq = max_seq(conn, channel)? + 1;
    let lamport = i64::try_from(message.lamport)
        .map_err(|source| DbError::column("messages.lamport", source))?;

    let changed = conn.execute(
        "INSERT INTO messages
             (id, room_id, sender_id, recipient_id, kind, body, blob_hash, ts, lamport, seq, sig, nonce)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(id) DO NOTHING",
        params![
            message.id.to_string(),
            message.room_id.map(|id| id.to_string()),
            message.sender_id.to_string(),
            message.recipient_id.map(|id| id.to_string()),
            message.kind.as_str(),
            message.body,
            message.blob_hash,
            message.ts.unix_seconds(),
            lamport,
            seq,
            signature_to_hex(&message.sig),
            message.nonce.to_string(),
        ],
    )?;

    Ok((changed == 1).then_some(seq))
}

/// Reads a message by id.
pub fn get(conn: &Connection, id: MessageId) -> DbResult<Option<Message>> {
    let sql = format!("SELECT {COLUMNS} FROM messages WHERE id = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![id.to_string()])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_message(row)?)),
        None => Ok(None),
    }
}

/// Returns the highest sequence number used in `channel`, or `0`.
pub fn max_seq(conn: &Connection, channel: &ChannelKey) -> DbResult<i64> {
    let sql = format!(
        "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE {}",
        predicate_sql(channel)
    );
    let seq = match channel {
        ChannelKey::Dm { local, peer } => conn.query_row(
            &sql,
            named_params! { ":me": local.to_string(), ":peer": peer.to_string() },
            |row| row.get(0),
        )?,
        ChannelKey::Room { room_id } => conn.query_row(
            &sql,
            named_params! { ":room": room_id.to_string() },
            |row| row.get(0),
        )?,
    };
    Ok(seq)
}

/// The stored read cursor for `channel`, or `0` when it has never advanced.
pub fn read_cursor(conn: &Connection, channel: &ChannelKey) -> DbResult<i64> {
    let cursor: Option<i64> = conn
        .query_row(
            "SELECT last_seq FROM read_cursor WHERE channel = ?1",
            params![channel.to_string()],
            |row| row.get(0),
        )
        .optional()?;
    Ok(cursor.unwrap_or(0))
}

/// Advances the read cursor to at least `up_to`, never backwards.
///
/// Returns the resulting cursor.
pub fn advance_read_cursor(conn: &Connection, channel: &ChannelKey, up_to: i64) -> DbResult<i64> {
    let cursor: i64 = conn.query_row(
        "INSERT INTO read_cursor (channel, last_seq) VALUES (?1, ?2)
         ON CONFLICT(channel) DO UPDATE SET last_seq = MAX(read_cursor.last_seq, excluded.last_seq)
         RETURNING last_seq",
        params![channel.to_string(), up_to.max(0)],
        |row| row.get(0),
    )?;
    Ok(cursor)
}

/// Lists messages in `channel` past the read cursor, oldest first, excluding
/// messages authored by `local`.
///
/// `local` must be the same peer the `channel` key was built around. DMs keep
/// their arrival order (`seq`); a room is ordered by the total order plan §7.2
/// defines, `(lamport, sender_id)`, so every member renders it identically.
pub fn list_unread(
    conn: &Connection,
    channel: &ChannelKey,
    local: PeerId,
    limit: u32,
) -> DbResult<Vec<Message>> {
    let cursor = read_cursor(conn, channel)?;
    let order = match channel {
        ChannelKey::Dm { .. } => "seq ASC",
        ChannelKey::Room { .. } => "lamport ASC, sender_id ASC",
    };
    let sql = format!(
        "SELECT {COLUMNS} FROM messages
         WHERE {} AND seq > :cursor AND sender_id <> :me AND kind NOT IN ('room_invite', 'peer_accept')
         ORDER BY {order} LIMIT :limit",
        predicate_sql(channel)
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = match channel {
        ChannelKey::Dm { peer, .. } => stmt.query(named_params! {
            ":me": local.to_string(),
            ":peer": peer.to_string(),
            ":cursor": cursor,
            ":limit": limit,
        })?,
        ChannelKey::Room { room_id } => stmt.query(named_params! {
            ":me": local.to_string(),
            ":room": room_id.to_string(),
            ":cursor": cursor,
            ":limit": limit,
        })?,
    };

    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(row_to_message(row)?);
    }
    Ok(messages)
}

/// Lists unread messages across every channel, oldest first, excluding messages
/// authored by `local`.
///
/// This is what `atch msg recv` with no channel filter drains: a message counts as
/// unread when its per-channel `seq` is past that channel's read cursor. The
/// channel is reconstructed from the row, so a DM the caller did not know about
/// is still accounted for.
pub fn list_unread_any(conn: &Connection, local: PeerId, limit: u32) -> DbResult<Vec<Message>> {
    let sql = format!(
        "WITH unread AS (
             SELECT rowid AS rowid, id, room_id, sender_id, recipient_id, kind, body, blob_hash,
                    ts, lamport, seq, sig, nonce,
                    CASE
                        WHEN room_id IS NOT NULL THEN 'room:' || room_id
                        WHEN sender_id = :me THEN 'dm:' || :me || ':' || recipient_id
                        ELSE 'dm:' || :me || ':' || sender_id
                    END AS channel
             FROM messages
             WHERE sender_id <> :me AND kind NOT IN ('room_invite', 'peer_accept')
         )
         SELECT {COLUMNS} FROM unread
         WHERE seq > COALESCE(
             (SELECT last_seq FROM read_cursor WHERE read_cursor.channel = unread.channel), 0)
         ORDER BY rowid ASC
         LIMIT :limit"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(named_params! {
        ":me": local.to_string(),
        ":limit": limit,
    })?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(row_to_message(row)?);
    }
    Ok(messages)
}

/// Lists a channel's messages, oldest first, keeping only the newest `limit`.
///
/// Unlike [`list_unread`], this includes messages authored by `local` and reads
/// nothing from the read cursor. Room invites are protocol traffic, so they are
/// hidden here exactly as they are in [`list_recent`] and [`list_unread`].
pub fn list_channel(conn: &Connection, channel: &ChannelKey, limit: u32) -> DbResult<Vec<Message>> {
    let order = match channel {
        ChannelKey::Dm { .. } => "seq",
        ChannelKey::Room { .. } => "lamport, sender_id",
    };
    let sql = format!(
        "SELECT {COLUMNS} FROM (
             SELECT {COLUMNS} FROM messages
             WHERE {} AND kind NOT IN ('room_invite', 'peer_accept')
             ORDER BY {order} DESC LIMIT :limit
         ) ORDER BY {order} ASC",
        predicate_sql(channel)
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = match channel {
        ChannelKey::Dm { local, peer } => stmt.query(named_params! {
            ":me": local.to_string(),
            ":peer": peer.to_string(),
            ":limit": limit,
        })?,
        ChannelKey::Room { room_id } => stmt.query(named_params! {
            ":room": room_id.to_string(),
            ":limit": limit,
        })?,
    };

    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(row_to_message(row)?);
    }
    Ok(messages)
}

/// Lists the newest messages across every channel, oldest first, keeping only
/// the newest `limit`; room invites are protocol traffic and stay hidden.
pub fn list_recent(conn: &Connection, limit: u32) -> DbResult<Vec<Message>> {
    let sql = format!(
        "SELECT {COLUMNS} FROM messages
         WHERE kind NOT IN ('room_invite', 'peer_accept')
         ORDER BY rowid DESC LIMIT ?1"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![limit])?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(row_to_message(row)?);
    }
    messages.reverse();
    Ok(messages)
}

pub fn max_lamport(conn: &Connection) -> DbResult<u64> {
    let max: i64 = conn.query_row(
        "SELECT COALESCE(MAX(lamport), 0) FROM messages",
        [],
        |row| row.get(0),
    )?;
    Ok(u64::try_from(max).unwrap_or(0))
}

// ---------------------------------------------------------------------------
// Room log queries
// ---------------------------------------------------------------------------

/// The next Lamport counter an author should use for a room entry.
///
/// Room entries are numbered per `(room, author)`, not globally, so each author's
/// counters form a contiguous run from `1` — which is what makes the sync
/// watermarks meaningful.
pub fn next_room_lamport(conn: &Connection, room_id: RoomId, sender_id: PeerId) -> DbResult<u64> {
    let max: i64 = conn.query_row(
        "SELECT COALESCE(MAX(lamport), 0) FROM messages WHERE room_id = ?1 AND sender_id = ?2",
        params![room_id.to_string(), sender_id.to_string()],
        |row| row.get(0),
    )?;
    Ok(u64::try_from(max).unwrap_or(0).saturating_add(1))
}

/// The distinct authors with entries in a room.
pub fn room_senders(conn: &Connection, room_id: RoomId) -> DbResult<Vec<PeerId>> {
    let mut stmt =
        conn.prepare_cached("SELECT DISTINCT sender_id FROM messages WHERE room_id = ?1")?;
    let mut rows = stmt.query(params![room_id.to_string()])?;
    let mut senders = Vec::new();
    while let Some(row) = rows.next()? {
        let sender: String = row.get(0)?;
        senders.push(decode("messages.sender_id", &sender)?);
    }
    Ok(senders)
}

/// One author's room entries with a Lamport counter above `above`, ascending.
pub fn room_entries_above(
    conn: &Connection,
    room_id: RoomId,
    sender_id: PeerId,
    above: u64,
) -> DbResult<Vec<Message>> {
    let sql = format!(
        "SELECT {COLUMNS} FROM messages
         WHERE room_id = ?1 AND sender_id = ?2 AND lamport > ?3
         ORDER BY lamport ASC"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![
        room_id.to_string(),
        sender_id.to_string(),
        above as i64,
    ])?;
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        messages.push(row_to_message(row)?);
    }
    Ok(messages)
}

/// How many entries a room holds.
pub fn room_entry_count(conn: &Connection, room_id: RoomId) -> DbResult<i64> {
    let count = conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE room_id = ?1",
        params![room_id.to_string()],
        |row| row.get(0),
    )?;
    Ok(count)
}

fn row_to_message(row: &Row<'_>) -> DbResult<Message> {
    let id: String = row.get(0)?;
    let room_id: Option<String> = row.get(1)?;
    let sender_id: String = row.get(2)?;
    let recipient_id: Option<String> = row.get(3)?;
    let kind: String = row.get(4)?;
    let body: Option<String> = row.get(5)?;
    let blob_hash: Option<String> = row.get(6)?;
    let ts: i64 = row.get(7)?;
    let lamport: i64 = row.get(8)?;
    let seq: i64 = row.get(9)?;
    let sig: String = row.get(10)?;
    let nonce: String = row.get(11)?;

    Ok(Message {
        id: decode("messages.id", &id)?,
        room_id: room_id
            .as_deref()
            .map(|raw| decode("messages.room_id", raw))
            .transpose()?,
        sender_id: decode("messages.sender_id", &sender_id)?,
        recipient_id: recipient_id
            .as_deref()
            .map(|raw| decode("messages.recipient_id", raw))
            .transpose()?,
        kind: decode("messages.kind", &kind)?,
        body: body.ok_or_else(|| {
            DbError::Internal("message row has a NULL messages.body value".to_owned())
        })?,
        blob_hash,
        ts: decode_timestamp("messages.ts", ts)?,
        lamport: u64::try_from(lamport)
            .map_err(|source| DbError::column("messages.lamport", source))?,
        seq,
        sig: signature_from_hex(&sig).map_err(|source| DbError::column("messages.sig", source))?,
        nonce: decode("messages.nonce", &nonce)?,
    })
}

impl Db {
    /// Stores a message if its content-addressed id is new.
    pub async fn insert_message(
        &self,
        message: &Message,
        channel: ChannelKey,
    ) -> DbResult<Option<i64>> {
        let message = message.clone();
        self.call(move |conn| insert_if_absent(conn, &message, &channel))
            .await
    }

    /// Reads a message by id.
    pub async fn message(&self, id: MessageId) -> DbResult<Option<Message>> {
        self.call(move |conn| get(conn, id)).await
    }

    /// Lists unread messages in a channel.
    pub async fn list_unread(
        &self,
        channel: ChannelKey,
        local: PeerId,
        limit: u32,
    ) -> DbResult<Vec<Message>> {
        self.call(move |conn| list_unread(conn, &channel, local, limit))
            .await
    }

    /// Lists unread messages across every channel.
    pub async fn list_unread_any(&self, local: PeerId, limit: u32) -> DbResult<Vec<Message>> {
        self.call(move |conn| list_unread_any(conn, local, limit))
            .await
    }

    /// Lists a channel's messages, oldest first, keeping only the newest `limit`.
    pub async fn list_channel(&self, channel: ChannelKey, limit: u32) -> DbResult<Vec<Message>> {
        self.call(move |conn| list_channel(conn, &channel, limit))
            .await
    }

    /// Lists the newest messages across every channel.
    pub async fn list_recent_messages(&self, limit: u32) -> DbResult<Vec<Message>> {
        self.call(move |conn| list_recent(conn, limit)).await
    }

    /// The highest Lamport counter across all stored messages.
    pub async fn max_lamport(&self) -> DbResult<u64> {
        self.call(|conn| max_lamport(conn)).await
    }

    /// The next Lamport counter for an author's room entries.
    pub async fn next_room_lamport(&self, room_id: RoomId, sender_id: PeerId) -> DbResult<u64> {
        self.call(move |conn| next_room_lamport(conn, room_id, sender_id))
            .await
    }

    /// The distinct authors with entries in a room.
    pub async fn room_senders(&self, room_id: RoomId) -> DbResult<Vec<PeerId>> {
        self.call(move |conn| room_senders(conn, room_id)).await
    }

    /// One author's room entries above a Lamport watermark, ascending.
    pub async fn room_entries_above(
        &self,
        room_id: RoomId,
        sender_id: PeerId,
        above: u64,
    ) -> DbResult<Vec<Message>> {
        self.call(move |conn| room_entries_above(conn, room_id, sender_id, above))
            .await
    }

    /// How many entries a room holds.
    pub async fn room_entry_count(&self, room_id: RoomId) -> DbResult<i64> {
        self.call(move |conn| room_entry_count(conn, room_id)).await
    }

    /// Reads a channel's read cursor.
    pub async fn read_cursor(&self, channel: ChannelKey) -> DbResult<i64> {
        self.call(move |conn| read_cursor(conn, &channel)).await
    }

    /// Advances a channel's read cursor, never backwards.
    pub async fn advance_read_cursor(&self, channel: ChannelKey, up_to: i64) -> DbResult<i64> {
        self.call(move |conn| advance_read_cursor(conn, &channel, up_to))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{MessageKind, Nonce, PeerId, RoomId, Timestamp};
    use crate::testutil::TempDir;
    use iroh::SecretKey;
    use iroh::Signature;

    fn peer() -> PeerId {
        PeerId::from_public_key(SecretKey::generate().public())
    }

    fn message(from: PeerId, to: Option<PeerId>, body: &str) -> Message {
        Message {
            id: MessageId::of(body.as_bytes()),
            room_id: None,
            sender_id: from,
            recipient_id: to,
            kind: MessageKind::Text,
            body: body.to_owned(),
            blob_hash: None,
            ts: Timestamp::now(),
            lamport: 1,
            seq: 0,
            sig: Signature::from_bytes(&[0u8; 64]),
            nonce: Nonce::generate().unwrap(),
        }
    }

    #[tokio::test]
    async fn insert_if_absent_is_idempotent_on_the_content_hash() {
        let tmp = TempDir::new("db-messages-idem").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = peer();
        let bob = peer();
        let channel = ChannelKey::dm(me, bob);
        let msg = message(bob, Some(me), "hello");

        assert_eq!(db.insert_message(&msg, channel).await.unwrap(), Some(1));
        assert_eq!(db.insert_message(&msg, channel).await.unwrap(), None);
        assert_eq!(db.insert_message(&msg, channel).await.unwrap(), None);

        assert!(db.message(msg.id).await.unwrap().is_some());
        assert_eq!(
            db.list_unread(channel, me, 10).await.unwrap().len(),
            1,
            "a duplicate must not create a second row"
        );

        db.shutdown().await;
    }

    #[tokio::test]
    async fn message_rejects_null_body_from_the_database() {
        let tmp = TempDir::new("db-messages-null-body").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();
        let me = peer();
        let bob = peer();
        let msg = message(bob, Some(me), "hello");
        let message_id = msg.id.to_string();

        db.insert_message(&msg, ChannelKey::dm(me, bob))
            .await
            .unwrap();
        db.call(move |conn| {
            conn.execute(
                "UPDATE messages SET body = NULL WHERE id = ?1",
                params![message_id],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        let error = db.message(msg.id).await.unwrap_err();
        assert!(
            matches!(error, DbError::Internal(message) if message == "message row has a NULL messages.body value")
        );

        db.shutdown().await;
    }

    #[tokio::test]
    async fn unread_excludes_own_messages_and_advances_with_the_cursor() {
        let tmp = TempDir::new("db-messages-cursor").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = peer();
        let bob = peer();
        let channel = ChannelKey::dm(me, bob);

        let first = message(bob, Some(me), "one");
        let own = message(me, Some(bob), "from me");
        let second = message(bob, Some(me), "two");
        let seq_first = db.insert_message(&first, channel).await.unwrap().unwrap();
        db.insert_message(&own, channel).await.unwrap();
        let seq_second = db.insert_message(&second, channel).await.unwrap().unwrap();
        assert!(seq_second > seq_first);

        let unread = db.list_unread(channel, me, 10).await.unwrap();
        assert_eq!(
            unread.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
            ["one", "two"],
            "own messages are not unread"
        );

        // Advance over the first message only.
        let cursor = db.advance_read_cursor(channel, seq_first).await.unwrap();
        assert_eq!(cursor, seq_first);
        let unread = db.list_unread(channel, me, 10).await.unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].body, "two");

        // A lower value must not move the cursor backwards.
        assert_eq!(db.advance_read_cursor(channel, 1).await.unwrap(), seq_first);
        assert_eq!(db.read_cursor(channel).await.unwrap(), seq_first);

        db.shutdown().await;
    }

    #[tokio::test]
    async fn list_channel_keeps_own_messages_and_the_newest_limit() {
        let tmp = TempDir::new("db-messages-list").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = peer();
        let bob = peer();
        let channel = ChannelKey::dm(me, bob);

        db.insert_message(&message(bob, Some(me), "one"), channel)
            .await
            .unwrap();
        db.insert_message(&message(me, Some(bob), "two"), channel)
            .await
            .unwrap();
        db.insert_message(&message(bob, Some(me), "three"), channel)
            .await
            .unwrap();

        let all = db.list_channel(channel, 10).await.unwrap();
        assert_eq!(
            all.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
            ["one", "two", "three"],
            "oldest first, own messages included"
        );

        let newest = db.list_channel(channel, 2).await.unwrap();
        assert_eq!(
            newest.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
            ["two", "three"],
            "only the newest `limit` are kept"
        );

        assert_eq!(
            db.read_cursor(channel).await.unwrap(),
            0,
            "listing history never moves the cursor"
        );

        db.shutdown().await;
    }

    #[tokio::test]
    async fn unread_any_spans_channels_and_respects_each_cursor() {
        let tmp = TempDir::new("db-messages-any").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = peer();
        let bob = peer();
        let carol = peer();
        let to_bob = ChannelKey::dm(me, bob);
        let to_carol = ChannelKey::dm(me, carol);

        let from_bob = message(bob, Some(me), "from bob");
        let from_carol = message(carol, Some(me), "from carol");
        let own = message(me, Some(bob), "from me");
        db.insert_message(&from_bob, to_bob).await.unwrap();
        db.insert_message(&from_carol, to_carol).await.unwrap();
        db.insert_message(&own, to_bob).await.unwrap();

        let all = db.list_unread_any(me, 10).await.unwrap();
        assert_eq!(
            all.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
            ["from bob", "from carol"],
            "own messages are excluded and channels are merged"
        );
        assert_eq!(all[0].channel_key(me), Some(to_bob));
        assert_eq!(all[1].channel_key(me), Some(to_carol));

        // Advancing one channel's cursor hides only that channel's message.
        db.advance_read_cursor(to_bob, from_bob.seq.max(1))
            .await
            .unwrap();
        let remaining = db.list_unread_any(me, 10).await.unwrap();
        assert_eq!(
            remaining
                .iter()
                .map(|m| m.body.as_str())
                .collect::<Vec<_>>(),
            ["from carol"]
        );

        db.shutdown().await;
    }

    #[tokio::test]
    async fn max_lamport_tracks_the_highest_stored_counter() {
        let tmp = TempDir::new("db-messages-lamport").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();
        let me = peer();
        let bob = peer();
        let channel = ChannelKey::dm(me, bob);

        assert_eq!(db.max_lamport().await.unwrap(), 0);
        let mut msg = message(bob, Some(me), "hi");
        msg.lamport = 7;
        db.insert_message(&msg, channel).await.unwrap();
        assert_eq!(db.max_lamport().await.unwrap(), 7);
        db.shutdown().await;
    }

    #[tokio::test]
    async fn channels_keep_separate_cursors() {
        let tmp = TempDir::new("db-messages-channels").unwrap();
        let db = Db::open(tmp.join("atch.db")).await.unwrap();

        let me = peer();
        let bob = peer();
        let carol = peer();
        let to_bob = ChannelKey::dm(me, bob);
        let to_carol = ChannelKey::dm(me, carol);
        let room = ChannelKey::room(RoomId::from_bytes([4u8; 32]));

        db.insert_message(&message(bob, Some(me), "bob"), to_bob)
            .await
            .unwrap();
        db.insert_message(&message(carol, Some(me), "carol"), to_carol)
            .await
            .unwrap();

        assert_eq!(db.read_cursor(to_bob).await.unwrap(), 0);
        db.advance_read_cursor(to_bob, 5).await.unwrap();
        assert_eq!(db.read_cursor(to_bob).await.unwrap(), 5);
        assert_eq!(
            db.read_cursor(to_carol).await.unwrap(),
            0,
            "cursors are per channel"
        );
        assert_eq!(db.read_cursor(room).await.unwrap(), 0);

        db.shutdown().await;
    }
}
