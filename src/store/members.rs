//! Members table: who is in (or asked to join, or was removed from, or left) each room, with
//! their encryption keys.

use serde_bytes::ByteArray;
use sqlx::Row;
use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::rooms::access_level;
use super::{Store, StoreError, Tx, now_ms, parse};
use crate::ids::{MemberId, RoomId};
use crate::membership::{Change, Entry, Roster};
use crate::model::{Access, Member, MemberState};
use crate::wire::MemberKeys;

impl Store {
    /// Records that `member` knocked with `keys`: a new join request is stored as
    /// [`MemberState::Pending`]; a former member's keys are updated (they are only used once
    /// the owner adds it again). Returns the member's previous state.
    pub async fn note_knocker(
        &self,
        room: RoomId,
        member: MemberId,
        keys: MemberKeys,
    ) -> Result<Option<MemberState>, StoreError> {
        let mut tx = self.begin().await?;
        let existing = member_state(&mut tx.tx, room, member).await?;
        match existing {
            None => {
                sqlx::query(
                    "INSERT INTO members
                        (room_id, member_id, state, identity_key, fallback_key, key_signature,
                         updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(room.to_hex())
                .bind(member.to_hex())
                .bind(MemberState::Pending.as_str())
                .bind(keys.identity.as_slice())
                .bind(keys.fallback.as_slice())
                .bind(keys.signature.as_slice())
                .bind(now_ms() as i64)
                .execute(&mut *tx.tx)
                .await?;
            }
            Some(MemberState::Member) => {}
            Some(_) => {
                sqlx::query(
                    "UPDATE members SET identity_key = ?, fallback_key = ?, key_signature = ?
                     WHERE room_id = ? AND member_id = ?",
                )
                .bind(keys.identity.as_slice())
                .bind(keys.fallback.as_slice())
                .bind(keys.signature.as_slice())
                .bind(room.to_hex())
                .bind(member.to_hex())
                .execute(&mut *tx.tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(existing)
    }

    pub async fn member_state(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<Option<MemberState>, StoreError> {
        let mut conn = self.pool.acquire().await?;
        member_state(&mut conn, room, member).await
    }

    /// The keys we know for `member` (from an `Add`, or from its knock).
    pub async fn member_keys(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<Option<MemberKeys>, StoreError> {
        let row = sqlx::query(
            "SELECT identity_key, fallback_key, key_signature FROM members
             WHERE room_id = ? AND member_id = ?",
        )
        .bind(room.to_hex())
        .bind(member.to_hex())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|row| keys(&row)).transpose()?.flatten())
    }

    /// Stores a member's self-announced display name.
    pub async fn set_member_name(
        &self,
        room: RoomId,
        member: MemberId,
        name: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.pool.acquire().await?;
        set_member_name(&mut conn, room, member, name).await
    }

    /// Members of a room in the given states, ordered by name then id.
    pub async fn members(
        &self,
        room: RoomId,
        states: &[MemberState],
    ) -> Result<Vec<Member>, StoreError> {
        let rows = sqlx::query(
            "SELECT member_id, state, access, name FROM members
             WHERE room_id = ? ORDER BY name IS NULL, name, member_id",
        )
        .bind(room.to_hex())
        .fetch_all(&self.pool)
        .await?;
        let mut members = Vec::new();
        for row in rows {
            let state = state(row.try_get("state")?)?;
            if !states.contains(&state) {
                continue;
            }
            let id: MemberId = parse("members.member_id", row.try_get("member_id")?)?;
            let access: Option<String> = row.try_get("access")?;
            members.push(Member {
                id,
                name: row.try_get("name")?,
                state,
                access: access.map(access_level).transpose()?,
                me: id == self.me,
            });
        }
        Ok(members)
    }

    /// Everyone ever added to `room` (members, and those removed or gone since), not people
    /// who only knocked.
    pub async fn admitted(&self, room: RoomId) -> Result<Vec<MemberId>, StoreError> {
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT member_id FROM members WHERE room_id = ? AND generation IS NOT NULL",
        )
        .bind(room.to_hex())
        .fetch_all(&self.pool)
        .await?;
        ids.into_iter()
            .map(|id| parse("members.member_id", id))
            .collect()
    }
}

impl Tx {
    pub async fn member_state(
        &mut self,
        room: RoomId,
        member: MemberId,
    ) -> Result<Option<MemberState>, StoreError> {
        member_state(&mut self.tx, room, member).await
    }

    pub async fn roster(&mut self, room: RoomId) -> Result<Option<Roster>, StoreError> {
        roster(&mut self.tx, room).await
    }

    /// Stores a membership change; `at_ms` is the author's clock (kept for a leave).
    pub async fn apply_change(
        &mut self,
        room: RoomId,
        owner: MemberId,
        change: &Change,
        at_ms: u64,
    ) -> Result<(), StoreError> {
        let now = now_ms() as i64;
        match change {
            Change::Added {
                member,
                generation,
                keys,
            } => {
                let access = if *member == owner {
                    Access::Owner
                } else {
                    Access::Member
                };
                sqlx::query(
                    "INSERT INTO members
                        (room_id, member_id, state, access, generation, identity_key,
                         fallback_key, key_signature, updated_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                     ON CONFLICT (room_id, member_id) DO UPDATE SET
                        state = excluded.state, access = excluded.access,
                        generation = excluded.generation,
                        identity_key = excluded.identity_key,
                        fallback_key = excluded.fallback_key,
                        key_signature = excluded.key_signature, left_at = NULL,
                        updated_at = excluded.updated_at",
                )
                .bind(room.to_hex())
                .bind(member.to_hex())
                .bind(MemberState::Member.as_str())
                .bind(access.as_str())
                .bind(*generation as i64)
                .bind(keys.identity.as_slice())
                .bind(keys.fallback.as_slice())
                .bind(keys.signature.as_slice())
                .bind(now)
                .execute(&mut *self.tx)
                .await?;
            }
            Change::Removed { member } | Change::Left { member } => {
                let (state, left_at) = match change {
                    Change::Left { .. } => (MemberState::Left, Some(at_ms as i64)),
                    _ => (MemberState::Removed, None),
                };
                sqlx::query(
                    "UPDATE members SET state = ?, access = NULL, left_at = ?, updated_at = ?
                     WHERE room_id = ? AND member_id = ?",
                )
                .bind(state.as_str())
                .bind(left_at)
                .bind(now)
                .bind(room.to_hex())
                .bind(member.to_hex())
                .execute(&mut *self.tx)
                .await?;
            }
        }
        Ok(())
    }

    pub async fn set_member_name(
        &mut self,
        room: RoomId,
        member: MemberId,
        name: &str,
    ) -> Result<(), StoreError> {
        set_member_name(&mut self.tx, room, member, name).await
    }
}

async fn member_state(
    conn: &mut SqliteConnection,
    room: RoomId,
    member: MemberId,
) -> Result<Option<MemberState>, StoreError> {
    let value: Option<String> =
        sqlx::query_scalar("SELECT state FROM members WHERE room_id = ? AND member_id = ?")
            .bind(room.to_hex())
            .bind(member.to_hex())
            .fetch_optional(&mut *conn)
            .await?;
    value.map(state).transpose()
}

async fn set_member_name(
    conn: &mut SqliteConnection,
    room: RoomId,
    member: MemberId,
    name: &str,
) -> Result<(), StoreError> {
    sqlx::query("UPDATE members SET name = ? WHERE room_id = ? AND member_id = ?")
        .bind(name)
        .bind(room.to_hex())
        .bind(member.to_hex())
        .execute(&mut *conn)
        .await?;
    Ok(())
}

async fn roster(conn: &mut SqliteConnection, room: RoomId) -> Result<Option<Roster>, StoreError> {
    let owner: Option<String> = sqlx::query_scalar("SELECT owner FROM rooms WHERE id = ?")
        .bind(room.to_hex())
        .fetch_optional(&mut *conn)
        .await?;
    let Some(owner) = owner else {
        return Ok(None);
    };
    let mut roster = Roster::new(parse("rooms.owner", owner)?);
    // Everyone ever added has a generation (knockers that never were do not).
    let rows = sqlx::query(
        "SELECT member_id, state, generation, identity_key, fallback_key, key_signature
         FROM members WHERE room_id = ? AND generation IS NOT NULL",
    )
    .bind(room.to_hex())
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let member: MemberId = parse("members.member_id", row.try_get("member_id")?)?;
        let keys = keys(&row)?.ok_or(StoreError::Corrupt {
            column: "members.identity_key",
            value: format!("member {member} without keys"),
        })?;
        let entry = Entry {
            generation: row.try_get::<i64, _>("generation")? as u64,
            keys,
            current: state(row.try_get("state")?)? == MemberState::Member,
        };
        roster.entries.insert(member, entry);
    }
    Ok(Some(roster))
}

fn keys(row: &SqliteRow) -> Result<Option<MemberKeys>, StoreError> {
    let identity: Option<Vec<u8>> = row.try_get("identity_key")?;
    let fallback: Option<Vec<u8>> = row.try_get("fallback_key")?;
    let signature: Option<Vec<u8>> = row.try_get("key_signature")?;
    let (Some(identity), Some(fallback), Some(signature)) = (identity, fallback, signature) else {
        return Ok(None);
    };
    Ok(Some(MemberKeys {
        identity: array("members.identity_key", identity)?,
        fallback: array("members.fallback_key", fallback)?,
        signature: array("members.key_signature", signature)?,
    }))
}

fn array<const N: usize>(column: &'static str, bytes: Vec<u8>) -> Result<ByteArray<N>, StoreError> {
    <[u8; N]>::try_from(bytes)
        .map(ByteArray::new)
        .map_err(|bytes| StoreError::Corrupt {
            column,
            value: format!("{} bytes", bytes.len()),
        })
}

fn state(value: String) -> Result<MemberState, StoreError> {
    MemberState::parse(&value).ok_or(StoreError::Corrupt {
        column: "members.state",
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    fn keys(byte: u8) -> MemberKeys {
        MemberKeys {
            identity: ByteArray::new([byte; 32]),
            fallback: ByteArray::new([byte; 32]),
            // The store keeps keys as given; signatures are checked before they get here.
            signature: ByteArray::new([byte; 64]),
        }
    }

    #[tokio::test]
    async fn knocks_then_membership_then_removal_and_leave() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let owner = store.me();
        let bob = MemberId::from_bytes([2; 32]);
        let carol = MemberId::from_bytes([3; 32]);

        assert_eq!(store.note_knocker(room, bob, keys(2)).await.unwrap(), None);
        assert_eq!(
            store.note_knocker(room, bob, keys(2)).await.unwrap(),
            Some(MemberState::Pending)
        );
        assert_eq!(store.member_keys(room, bob).await.unwrap(), Some(keys(2)));
        let roster = with_tx(&store, async |tx| tx.roster(room).await)
            .await
            .unwrap();
        assert!(
            !roster.created() && roster.entries.is_empty(),
            "pending is no member"
        );

        with_tx(&store, async |tx| {
            let added = |member, byte| Change::Added {
                member,
                generation: 0,
                keys: keys(byte),
            };
            tx.apply_change(room, owner, &added(owner, 9), 0).await?;
            tx.apply_change(room, owner, &added(bob, 2), 0).await?;
            tx.apply_change(room, owner, &added(carol, 3), 0).await
        })
        .await;
        let roster = with_tx(&store, async |tx| tx.roster(room).await)
            .await
            .unwrap();
        assert!(roster.created());
        assert_eq!(roster.members().count(), 3);
        let members = store.members(room, &[MemberState::Member]).await.unwrap();
        let access = |id| members.iter().find(|m| m.id == id).unwrap().access;
        assert_eq!(access(owner), Some(Access::Owner));
        assert_eq!(access(bob), Some(Access::Member));

        store.set_member_name(room, bob, "bob").await.unwrap();
        with_tx(&store, async |tx| {
            tx.apply_change(room, owner, &Change::Removed { member: bob }, 0)
                .await?;
            tx.apply_change(room, owner, &Change::Left { member: carol }, 77)
                .await
        })
        .await;
        let removed = store.members(room, &[MemberState::Removed]).await.unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].name.as_deref(), Some("bob"));
        let left_at: Vec<Option<i64>> = sqlx::query_scalar(
            "SELECT left_at FROM members WHERE member_id IN (?, ?) ORDER BY member_id",
        )
        .bind(bob.to_hex())
        .bind(carol.to_hex())
        .fetch_all(&store.pool)
        .await
        .unwrap();
        assert_eq!(
            left_at,
            [None, Some(77)],
            "the leaver's clock, only for a leave"
        );
        assert_eq!(
            store.note_knocker(room, bob, keys(5)).await.unwrap(),
            Some(MemberState::Removed)
        );
        assert_eq!(store.member_keys(room, bob).await.unwrap(), Some(keys(5)));
        assert_eq!(
            with_tx(&store, async |tx| tx.roster(room).await)
                .await
                .unwrap()
                .members()
                .count(),
            1
        );
    }
}
