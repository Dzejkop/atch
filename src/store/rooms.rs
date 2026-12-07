//! Rooms table.

use sqlx::Row;
use sqlx::sqlite::SqliteConnection;

use super::{Store, StoreError, Tx, now_ms, parse};
use crate::ids::{InviteId, MemberId, RoomId};
use crate::model::{Access, Room, RoomState};

/// A room's local bookkeeping row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomRow {
    pub id: RoomId,
    pub name: String,
    /// The room's owner, the only one whose membership operations count.
    pub owner: MemberId,
    /// The owner's nonce the room id is derived from (invites carry it).
    pub nonce: [u8; 32],
    pub state: RoomState,
    /// Display name we last announced to the room's current members, if any.
    pub announced_name: Option<String>,
    /// While joining: the invite we knock on (re-knocked after a restart).
    pub join_invite: Option<InviteId>,
}

impl Store {
    /// Inserts a room, picking a free local name based on `name` (`name`, `name-2`, …).
    /// Returns the stored row; an existing room is returned unchanged.
    pub async fn insert_room(
        &self,
        id: RoomId,
        name: &str,
        owner: MemberId,
        nonce: [u8; 32],
        state: RoomState,
    ) -> Result<RoomRow, StoreError> {
        if let Some(existing) = self.room(id).await? {
            return Ok(existing);
        }
        let mut candidate = name.to_owned();
        let mut suffix = 2;
        while self.room_by_name(&candidate).await?.is_some() {
            candidate = format!("{name}-{suffix}");
            suffix += 1;
        }
        sqlx::query(
            "INSERT INTO rooms (id, name, owner, nonce, state, created_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(id.to_hex())
        .bind(&candidate)
        .bind(owner.to_hex())
        .bind(nonce.as_slice())
        .bind(state.as_str())
        .bind(now_ms() as i64)
        .execute(&self.pool)
        .await?;
        Ok(RoomRow {
            id,
            name: candidate,
            owner,
            nonce,
            state,
            announced_name: None,
            join_invite: None,
        })
    }

    pub async fn room(&self, id: RoomId) -> Result<Option<RoomRow>, StoreError> {
        let mut conn = self.pool.acquire().await?;
        room(&mut conn, id).await
    }

    async fn room_by_name(&self, name: &str) -> Result<Option<RoomRow>, StoreError> {
        let row = sqlx::query(
            "SELECT id, name, owner, nonce, state, announced_name, join_invite FROM rooms WHERE name = ?",
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(room_row).transpose()
    }

    /// All rooms, oldest first.
    pub async fn room_rows(&self) -> Result<Vec<RoomRow>, StoreError> {
        sqlx::query(
            "SELECT id, name, owner, nonce, state, announced_name, join_invite FROM rooms
             ORDER BY created_at",
        )
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(room_row)
        .collect()
    }

    pub async fn set_room_state(&self, id: RoomId, state: RoomState) -> Result<(), StoreError> {
        let mut conn = self.pool.acquire().await?;
        set_room_state(&mut conn, id, state).await
    }

    /// Sets (or clears) the invite we knock on while joining `id`.
    pub async fn set_join_invite(
        &self,
        id: RoomId,
        invite: Option<InviteId>,
    ) -> Result<(), StoreError> {
        let mut conn = self.pool.acquire().await?;
        set_join_invite(&mut conn, id, invite).await
    }

    pub async fn set_announced_name(
        &self,
        id: RoomId,
        name: Option<&str>,
    ) -> Result<(), StoreError> {
        sqlx::query("UPDATE rooms SET announced_name = ? WHERE id = ?")
            .bind(name)
            .bind(id.to_hex())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Rooms with member counts, our role and unread counts.
    pub async fn rooms(&self) -> Result<Vec<Room>, StoreError> {
        let rows = sqlx::query(
            "SELECT r.id, r.name, r.state,
                (SELECT access FROM members m
                   WHERE m.room_id = r.id AND m.member_id = ? AND m.state = 'member') AS access,
                (SELECT COUNT(*) FROM members m
                   WHERE m.room_id = r.id AND m.state = 'member') AS members,
                (SELECT COUNT(*) FROM messages g
                   WHERE g.room_id = r.id AND g.read = 0) AS unread
             FROM rooms r ORDER BY r.created_at",
        )
        .bind(self.me.to_hex())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let access: Option<String> = row.try_get("access")?;
                Ok(Room {
                    id: parse("rooms.id", row.try_get("id")?)?,
                    name: row.try_get("name")?,
                    state: room_state(row.try_get("state")?)?,
                    access: access.map(access_level).transpose()?,
                    members: row.try_get::<i64, _>("members")? as u32,
                    unread: row.try_get::<i64, _>("unread")? as u32,
                })
            })
            .collect()
    }
}

impl Tx {
    pub async fn room(&mut self, id: RoomId) -> Result<Option<RoomRow>, StoreError> {
        room(&mut self.tx, id).await
    }

    pub async fn set_room_state(&mut self, id: RoomId, state: RoomState) -> Result<(), StoreError> {
        set_room_state(&mut self.tx, id, state).await
    }

    /// See [`Store::set_join_invite`].
    pub async fn set_join_invite(
        &mut self,
        id: RoomId,
        invite: Option<InviteId>,
    ) -> Result<(), StoreError> {
        set_join_invite(&mut self.tx, id, invite).await
    }

    /// Forgets which name we announced in `room`, so it is announced again (to a new member).
    pub async fn clear_announced_name(&mut self, id: RoomId) -> Result<(), StoreError> {
        sqlx::query("UPDATE rooms SET announced_name = NULL WHERE id = ?")
            .bind(id.to_hex())
            .execute(&mut *self.tx)
            .await?;
        Ok(())
    }
}

async fn room(conn: &mut SqliteConnection, id: RoomId) -> Result<Option<RoomRow>, StoreError> {
    let row = sqlx::query(
        "SELECT id, name, owner, nonce, state, announced_name, join_invite FROM rooms WHERE id = ?",
    )
    .bind(id.to_hex())
    .fetch_optional(&mut *conn)
    .await?;
    row.map(room_row).transpose()
}

async fn set_room_state(
    conn: &mut SqliteConnection,
    id: RoomId,
    state: RoomState,
) -> Result<(), StoreError> {
    sqlx::query("UPDATE rooms SET state = ? WHERE id = ?")
        .bind(state.as_str())
        .bind(id.to_hex())
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn set_join_invite(
    conn: &mut SqliteConnection,
    id: RoomId,
    invite: Option<InviteId>,
) -> Result<(), StoreError> {
    sqlx::query("UPDATE rooms SET join_invite = ? WHERE id = ?")
        .bind(invite.map(|i| i.to_hex()))
        .bind(id.to_hex())
        .execute(&mut *conn)
        .await?;
    Ok(())
}

fn room_row(row: sqlx::sqlite::SqliteRow) -> Result<RoomRow, StoreError> {
    Ok(RoomRow {
        id: parse("rooms.id", row.try_get("id")?)?,
        name: row.try_get("name")?,
        owner: parse("rooms.owner", row.try_get("owner")?)?,
        nonce: <[u8; 32]>::try_from(row.try_get::<Vec<u8>, _>("nonce")?).map_err(|bytes| {
            StoreError::Corrupt {
                column: "rooms.nonce",
                value: format!("{} bytes", bytes.len()),
            }
        })?,
        state: room_state(row.try_get("state")?)?,
        announced_name: row.try_get("announced_name")?,
        join_invite: row
            .try_get::<Option<String>, _>("join_invite")?
            .map(|id| parse("rooms.join_invite", id))
            .transpose()?,
    })
}

fn room_state(value: String) -> Result<RoomState, StoreError> {
    RoomState::parse(&value).ok_or(StoreError::Corrupt {
        column: "rooms.state",
        value,
    })
}

pub(super) fn access_level(value: String) -> Result<Access, StoreError> {
    Access::parse(&value).ok_or(StoreError::Corrupt {
        column: "members.access",
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    #[tokio::test]
    async fn local_names_are_made_unique() {
        let (_dir, store) = store().await;
        let a = RoomId::from_bytes([1; 32]);
        let b = RoomId::from_bytes([2; 32]);
        let c = RoomId::from_bytes([3; 32]);
        assert_eq!(
            store
                .insert_room(a, "ops", store.me(), [0; 32], RoomState::Joined)
                .await
                .unwrap()
                .name,
            "ops"
        );
        assert_eq!(
            store
                .insert_room(b, "ops", store.me(), [0; 32], RoomState::Joining)
                .await
                .unwrap()
                .name,
            "ops-2"
        );
        assert_eq!(
            store
                .insert_room(c, "ops", store.me(), [0; 32], RoomState::Joining)
                .await
                .unwrap()
                .name,
            "ops-3"
        );
        // Re-inserting a known room keeps it unchanged.
        assert_eq!(
            store
                .insert_room(b, "x", store.me(), [0; 32], RoomState::Joined)
                .await
                .unwrap()
                .name,
            "ops-2"
        );
        assert_eq!(store.room_rows().await.unwrap().len(), 3);
    }
}
