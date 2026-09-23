//! The `rooms`, `room_members` and `room_watermarks` tables.
//!
//! Rooms exist in the schema from P0; P1 adds the symmetric key, membership and
//! the per-author Lamport watermarks the log sync uses. The sealed message
//! bodies themselves live in `messages` (see that module) so that the log never
//! needed a separate table.

use rusqlite::{Connection, OptionalExtension, Row, params};

use super::{Db, DbError, DbResult, decode, decode_timestamp};
use crate::{
    crypto::RoomSecret,
    model::{ChannelKey, Message, PeerId, Room, RoomId, RoomName, Timestamp},
    sync::Watermark,
};

const ROOM_COLUMNS: &str = "room_id, name, secret, created_at";

/// Inserts a room, or fails if its id or name is already taken.
pub fn insert(conn: &Connection, room: &Room) -> DbResult<()> {
    conn.execute(
        "INSERT INTO rooms (room_id, name, secret, created_at)
         VALUES (:room_id, :name, :secret, :created_at)",
        params![
            room.id.to_string(),
            room.name.as_str(),
            room.secret
                .as_ref()
                .map(|secret| secret.as_bytes().as_slice()),
            room.created_at.unix_seconds(),
        ],
    )?;
    Ok(())
}

/// Looks a room up by name.
pub fn get_by_name(conn: &Connection, name: &RoomName) -> DbResult<Option<Room>> {
    let sql = format!("SELECT {ROOM_COLUMNS} FROM rooms WHERE name = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![name.as_str()])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_room(row)?)),
        None => Ok(None),
    }
}

/// Looks a room up by id.
pub fn get_by_id(conn: &Connection, id: RoomId) -> DbResult<Option<Room>> {
    let sql = format!("SELECT {ROOM_COLUMNS} FROM rooms WHERE room_id = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![id.to_string()])?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_room(row)?)),
        None => Ok(None),
    }
}

/// Lists every room, ordered by name.
pub fn list(conn: &Connection) -> DbResult<Vec<Room>> {
    let sql = format!("SELECT {ROOM_COLUMNS} FROM rooms ORDER BY name ASC");
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query([])?;
    let mut rooms = Vec::new();
    while let Some(row) = rows.next()? {
        rooms.push(row_to_room(row)?);
    }
    Ok(rooms)
}

/// Stores the room key, once one exists.
pub fn set_secret(conn: &Connection, id: RoomId, secret: &RoomSecret) -> DbResult<()> {
    conn.execute(
        "UPDATE rooms SET secret = ?2 WHERE room_id = ?1",
        params![id.to_string(), secret.as_bytes().as_slice()],
    )?;
    Ok(())
}

/// Adds a member, or clears a previous removal.
pub fn add_member(
    conn: &Connection,
    room_id: RoomId,
    peer_id: PeerId,
    at: Timestamp,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO room_members (room_id, peer_id, added_at, left_at)
         VALUES (?1, ?2, ?3, NULL)
         ON CONFLICT(room_id, peer_id) DO UPDATE SET left_at = NULL",
        params![room_id.to_string(), peer_id.to_string(), at.unix_seconds(),],
    )?;
    Ok(())
}

/// Marks a member as having left.
pub fn remove_member(
    conn: &Connection,
    room_id: RoomId,
    peer_id: PeerId,
    at: Timestamp,
) -> DbResult<bool> {
    let changed = conn.execute(
        "UPDATE room_members SET left_at = ?3
         WHERE room_id = ?1 AND peer_id = ?2 AND left_at IS NULL",
        params![room_id.to_string(), peer_id.to_string(), at.unix_seconds(),],
    )?;
    Ok(changed == 1)
}

/// Lists the current members of a room.
pub fn list_members(conn: &Connection, room_id: RoomId) -> DbResult<Vec<PeerId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT peer_id FROM room_members
         WHERE room_id = ?1 AND left_at IS NULL
         ORDER BY peer_id ASC",
    )?;
    let mut rows = stmt.query(params![room_id.to_string()])?;
    let mut peers = Vec::new();
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        peers.push(decode("room_members.peer_id", &raw)?);
    }
    Ok(peers)
}

fn row_to_room(row: &Row<'_>) -> DbResult<Room> {
    let room_id: String = row.get(0)?;
    let name: String = row.get(1)?;
    let secret: Option<Vec<u8>> = row.get(2)?;
    let created_at: i64 = row.get(3)?;

    Ok(Room {
        id: decode("rooms.room_id", &room_id)?,
        name: decode("rooms.name", &name)?,
        secret: secret
            .map(|raw| {
                RoomSecret::try_from_slice(&raw).map_err(|e| DbError::column("rooms.secret", e))
            })
            .transpose()?,
        created_at: decode_timestamp("rooms.created_at", created_at)?,
    })
}

// ---------------------------------------------------------------------------
// Room log watermarks
// ---------------------------------------------------------------------------

/// The watermark recorded for one author in a room.
pub fn watermark(conn: &Connection, room_id: RoomId, peer_id: PeerId) -> DbResult<Watermark> {
    let row = conn
        .query_row(
            "SELECT contiguous, observed_max FROM room_watermarks
             WHERE room_id = ?1 AND peer_id = ?2",
            params![room_id.to_string(), peer_id.to_string()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?;
    let Some((contiguous, observed_max)) = row else {
        return Ok(Watermark::default());
    };
    Ok(Watermark {
        contiguous: u64::try_from(contiguous).unwrap_or(0),
        observed_max: u64::try_from(observed_max).unwrap_or(0),
    })
}

/// Every author's watermark in a room, for a sync version vector.
pub fn watermarks(conn: &Connection, room_id: RoomId) -> DbResult<Vec<(PeerId, Watermark)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT peer_id, contiguous, observed_max FROM room_watermarks WHERE room_id = ?1",
    )?;
    let mut rows = stmt.query(params![room_id.to_string()])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let peer: String = row.get(0)?;
        out.push((
            decode("room_watermarks.peer_id", &peer)?,
            Watermark {
                contiguous: u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0),
                observed_max: u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0),
            },
        ));
    }
    Ok(out)
}

/// Recomputes and stores the watermark for one author after an entry landed.
///
/// The contiguous run can only advance past a stored entry, so an interior gap
/// stalls it while `observed_max` keeps growing; callers can then re-request the
/// gap on the next sync.
pub fn note_entry(
    conn: &Connection,
    room_id: RoomId,
    peer_id: PeerId,
    lamport: u64,
) -> DbResult<Watermark> {
    let mut stmt =
        conn.prepare_cached("SELECT lamport FROM messages WHERE room_id = ?1 AND sender_id = ?2")?;
    let mut rows = stmt.query(params![room_id.to_string(), peer_id.to_string()])?;
    let mut present = Vec::new();
    while let Some(row) = rows.next()? {
        present.push(u64::try_from(row.get::<_, i64>(0)?).unwrap_or(0));
    }
    let previous = watermark(conn, room_id, peer_id)?;
    let next = Watermark::after(&present, previous.observed_max.max(lamport));
    store_watermark(conn, room_id, peer_id, next)?;
    Ok(next)
}

fn store_watermark(
    conn: &Connection,
    room_id: RoomId,
    peer_id: PeerId,
    watermark: Watermark,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO room_watermarks (room_id, peer_id, contiguous, observed_max)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(room_id, peer_id) DO UPDATE SET
             contiguous = excluded.contiguous,
             observed_max = excluded.observed_max",
        params![
            room_id.to_string(),
            peer_id.to_string(),
            watermark.contiguous as i64,
            watermark.observed_max as i64,
        ],
    )?;
    Ok(())
}

/// Inserts a room entry idempotently and advances its author's watermark.
///
/// Returns the assigned sequence number, or `None` when the entry was already
/// present. The insert and the watermark update share one transaction so the
/// watermark can never claim an entry that was not stored.
pub fn store_entry(conn: &Connection, message: &Message) -> DbResult<Option<i64>> {
    let room_id = message
        .room_id
        .ok_or_else(|| DbError::Internal("a room entry needs a room".to_owned()))?;
    let seq = crate::db::messages::insert_if_absent(conn, message, &ChannelKey::room(room_id))?;
    note_entry(conn, room_id, message.sender_id, message.lamport)?;
    Ok(seq)
}

impl Db {
    /// Creates a room.
    pub async fn insert_room(&self, room: Room) -> DbResult<()> {
        self.call(move |conn| insert(conn, &room)).await
    }

    /// Looks a room up by name.
    pub async fn room_by_name(&self, name: RoomName) -> DbResult<Option<Room>> {
        self.call(move |conn| get_by_name(conn, &name)).await
    }

    /// Looks a room up by id.
    pub async fn room(&self, id: RoomId) -> DbResult<Option<Room>> {
        self.call(move |conn| get_by_id(conn, id)).await
    }

    /// Lists every room.
    pub async fn rooms(&self) -> DbResult<Vec<Room>> {
        self.call(|conn| list(conn)).await
    }

    /// Stores a room key.
    pub async fn set_room_secret(&self, id: RoomId, secret: RoomSecret) -> DbResult<()> {
        self.call(move |conn| set_secret(conn, id, &secret)).await
    }

    /// The watermark recorded for one author in a room.
    pub async fn room_watermark(&self, room_id: RoomId, peer_id: PeerId) -> DbResult<Watermark> {
        self.call(move |conn| watermark(conn, room_id, peer_id))
            .await
    }

    /// Every author's watermark in a room.
    pub async fn room_watermarks(&self, room_id: RoomId) -> DbResult<Vec<(PeerId, Watermark)>> {
        self.call(move |conn| watermarks(conn, room_id)).await
    }

    /// Stores a room entry idempotently and advances its author's watermark.
    pub async fn store_room_entry(&self, message: &Message) -> DbResult<Option<i64>> {
        let message = message.clone();
        self.transaction(move |conn| store_entry(conn, &message))
            .await
    }

    /// Adds a member to a room.
    pub async fn add_room_member(
        &self,
        room_id: RoomId,
        peer_id: PeerId,
        at: Timestamp,
    ) -> DbResult<()> {
        self.call(move |conn| add_member(conn, room_id, peer_id, at))
            .await
    }

    /// Marks a member as having left a room.
    pub async fn remove_room_member(
        &self,
        room_id: RoomId,
        peer_id: PeerId,
        at: Timestamp,
    ) -> DbResult<bool> {
        self.call(move |conn| remove_member(conn, room_id, peer_id, at))
            .await
    }

    /// Lists a room's current members.
    pub async fn room_members(&self, room_id: RoomId) -> DbResult<Vec<PeerId>> {
        self.call(move |conn| list_members(conn, room_id)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;
    use iroh::SecretKey;

    fn peer() -> PeerId {
        PeerId::from_public_key(SecretKey::generate().public())
    }

    #[tokio::test]
    async fn rooms_and_membership_round_trip() {
        let tmp = TempDir::new("db-rooms").unwrap();
        let db = Db::open(tmp.join("ach.db")).await.unwrap();

        let name = RoomName::parse("general").unwrap();
        let room = Room {
            id: RoomId::from_bytes([1u8; 32]),
            name: name.clone(),
            secret: None,
            created_at: Timestamp::now(),
        };
        db.insert_room(room.clone()).await.unwrap();

        assert_eq!(db.room_by_name(name).await.unwrap().unwrap(), room);
        assert_eq!(db.room(room.id).await.unwrap().unwrap(), room);
        assert_eq!(db.rooms().await.unwrap().len(), 1);

        // The name is unique.
        let duplicate = Room {
            id: RoomId::from_bytes([2u8; 32]),
            ..room.clone()
        };
        assert!(db.insert_room(duplicate).await.is_err());

        let bob = peer();
        db.accept_peer(bob, None, None).await.unwrap();
        db.add_room_member(room.id, bob, Timestamp::now())
            .await
            .unwrap();
        assert_eq!(db.room_members(room.id).await.unwrap(), vec![bob]);
        assert!(
            db.remove_room_member(room.id, bob, Timestamp::now())
                .await
                .unwrap()
        );
        assert!(db.room_members(room.id).await.unwrap().is_empty());
        // Removing again reports no change.
        assert!(
            !db.remove_room_member(room.id, bob, Timestamp::now())
                .await
                .unwrap()
        );
        // Re-adding clears the removal.
        db.add_room_member(room.id, bob, Timestamp::now())
            .await
            .unwrap();
        assert_eq!(db.room_members(room.id).await.unwrap(), vec![bob]);

        db.shutdown().await;
    }
}
