//! Members table: who is in (or asked to join, or was removed from) each room.

use sqlx::Row;

use super::rooms::access_level;
use super::{Store, StoreError, now_ms, parse};
use crate::ids::{MemberId, RoomId};
use crate::model::{Access, Member, MemberState};

impl Store {
    /// Records that `member` published a key bundle in `room` (a join request).
    ///
    /// Returns the member's previous state; `None` means this is a new request, which is
    /// stored as [`MemberState::Pending`].
    pub async fn note_join_request(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<Option<MemberState>, StoreError> {
        let existing = self.member_state(room, member).await?;
        if existing.is_none() {
            sqlx::query(
                "INSERT INTO members (room_id, member_id, state, updated_at) VALUES (?, ?, ?, ?)",
            )
            .bind(room.to_hex())
            .bind(member.to_hex())
            .bind(MemberState::Pending.as_str())
            .bind(now_ms() as i64)
            .execute(&self.pool)
            .await?;
        }
        Ok(existing)
    }

    pub async fn member_state(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<Option<MemberState>, StoreError> {
        let state: Option<String> =
            sqlx::query_scalar("SELECT state FROM members WHERE room_id = ? AND member_id = ?")
                .bind(room.to_hex())
                .bind(member.to_hex())
                .fetch_optional(&self.pool)
                .await?;
        state.map(member_state).transpose()
    }

    /// Replaces the room's member set with p2panda's current view: listed members become
    /// members, previous members that are no longer listed become removed.
    pub async fn apply_members(
        &self,
        room: RoomId,
        members: &[(MemberId, Access)],
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        let now = now_ms() as i64;
        sqlx::query("UPDATE members SET state = ?, updated_at = ? WHERE room_id = ? AND state = ?")
            .bind(MemberState::Removed.as_str())
            .bind(now)
            .bind(room.to_hex())
            .bind(MemberState::Member.as_str())
            .execute(&mut *tx)
            .await?;
        for (member, access) in members {
            sqlx::query(
                "INSERT INTO members (room_id, member_id, state, access, updated_at)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT (room_id, member_id)
                 DO UPDATE SET state = excluded.state, access = excluded.access,
                               updated_at = excluded.updated_at",
            )
            .bind(room.to_hex())
            .bind(member.to_hex())
            .bind(MemberState::Member.as_str())
            .bind(access.as_str())
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Stores a member's self-announced display name.
    pub async fn set_member_name(
        &self,
        room: RoomId,
        member: MemberId,
        name: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO members (room_id, member_id, state, name, updated_at) VALUES (?, ?, ?, ?, ?)
             ON CONFLICT (room_id, member_id) DO UPDATE SET name = excluded.name",
        )
        .bind(room.to_hex())
        .bind(member.to_hex())
        .bind(MemberState::Member.as_str())
        .bind(name)
        .bind(now_ms() as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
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
            let state = member_state(row.try_get("state")?)?;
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
}

fn member_state(value: String) -> Result<MemberState, StoreError> {
    MemberState::parse(&value).ok_or(StoreError::Corrupt {
        column: "members.state",
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;

    #[tokio::test]
    async fn join_requests_then_membership_then_removal() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let alice = MemberId::from_bytes([1; 32]);
        let bob = MemberId::from_bytes([2; 32]);

        assert_eq!(store.note_join_request(room, bob).await.unwrap(), None);
        assert_eq!(
            store.note_join_request(room, bob).await.unwrap(),
            Some(MemberState::Pending)
        );

        store
            .apply_members(room, &[(alice, Access::Manage), (bob, Access::Write)])
            .await
            .unwrap();
        assert_eq!(
            store.member_state(room, bob).await.unwrap(),
            Some(MemberState::Member)
        );

        store.set_member_name(room, bob, "bob").await.unwrap();
        store
            .apply_members(room, &[(alice, Access::Manage)])
            .await
            .unwrap();
        let removed = store.members(room, &[MemberState::Removed]).await.unwrap();
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].id, bob);
        assert_eq!(removed[0].name.as_deref(), Some("bob"));
        assert_eq!(
            store.note_join_request(room, bob).await.unwrap(),
            Some(MemberState::Removed)
        );
    }
}
