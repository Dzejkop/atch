//! Invites minted by this node and the knocks received on them: the local admission policy
//! behind invite codes.
//!
//! An invite admits the *authors of knocks* on its topic (see [`crate::invite`]), at most
//! `uses` of them, until it expires. Knocks are recorded per (invite, member), so a knock that
//! p2panda delivers again (replay, restart, a re-sent knock) never counts twice. A use is
//! reserved for a (invite, member) ([`Store::reserve`]) before the owner publishes the `Add`, so
//! a crash in between cannot hand it out twice, and the knock is settled ([`Tx::settle_knocks`])
//! when an `Add` of the member is applied; until then the reservation is retried without
//! spending another use. A member that left and knocks again (later, by its own clock, than it
//! left) on the invite that admitted it is re-admitted without spending another use.
//!
//! The knocks not settled by an `Add` (and those of members that left and knocked again since)
//! are the room's join requests ([`Store::waiting_knocks`]), whatever the knocker's state.

use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::{Store, StoreError, Tx, now_ms, parse};
use crate::ids::{InviteId, MemberId, RoomId};

/// One invite and how many of its uses are spent (reserved for a member).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InviteRow {
    pub id: InviteId,
    pub room: RoomId,
    pub expires_at_ms: u64,
    pub uses: u32,
    pub reserved: u32,
}

/// A knock that may lead to an admission; see [`Store::waiting_knocks`].
#[derive(Debug)]
pub struct WaitingKnock {
    /// The invite knocked on.
    pub invite: InviteRow,
    pub member: MemberId,
    /// A use of this invite is reserved for the member already: adding it (again) does not
    /// spend another. Either its `Add` has not been applied yet, or it was admitted on this
    /// invite before and left since.
    pub reserved: bool,
}

/// Invites with their spent uses; `$tail` adds WHERE clauses.
macro_rules! select_invites {
    ($tail:literal) => {
        concat!(
            "SELECT i.id, i.room_id, i.expires_at, i.uses,
                (SELECT COUNT(*) FROM knocks k
                   WHERE k.invite_id = i.id AND k.reserved_at IS NOT NULL) AS reserved
             FROM invites i ",
            $tail
        )
    };
}

impl Store {
    pub async fn insert_invite(
        &self,
        id: InviteId,
        room: RoomId,
        expires_at_ms: u64,
        uses: u32,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO invites (id, room_id, created_at, expires_at, uses) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(id.to_hex())
        .bind(room.to_hex())
        .bind(now_ms() as i64)
        .bind(expires_at_ms as i64)
        .bind(i64::from(uses))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn invite(&self, id: InviteId) -> Result<Option<InviteRow>, StoreError> {
        sqlx::query(select_invites!("WHERE i.id = ?"))
            .bind(id.to_hex())
            .fetch_optional(&self.pool)
            .await?
            .map(invite_row)
            .transpose()
    }

    /// Invites that have not expired, i.e. the ones to listen for knocks on (a used-up one
    /// still turns knocks into join requests).
    pub async fn unexpired_invites(&self, now_ms: u64) -> Result<Vec<InviteRow>, StoreError> {
        let rows = sqlx::query(select_invites!("WHERE i.expires_at > ?"))
            .bind(now_ms as i64)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(invite_row).collect()
    }

    /// Records that `member` knocked on `invite` in a request it started at `knocked_at_ms` by
    /// its clock (idempotent; the latest request's time is kept). Returns whether this is a
    /// request we had not recorded yet (none before, or a later one).
    pub async fn record_knock(
        &self,
        invite: InviteId,
        member: MemberId,
        knocked_at_ms: u64,
    ) -> Result<bool, StoreError> {
        let changed = sqlx::query(
            "INSERT INTO knocks (invite_id, member_id, knocked_at) VALUES (?1, ?2, ?3)
             ON CONFLICT (invite_id, member_id)
             DO UPDATE SET knocked_at = excluded.knocked_at WHERE knocked_at < excluded.knocked_at",
        )
        .bind(invite.to_hex())
        .bind(member.to_hex())
        .bind(knocked_at_ms as i64)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(changed > 0)
    }

    /// Join requests: knocks on `room`'s invites not settled by an `Add` of their member yet,
    /// or whose member left since and knocked again afterwards (optionally only `member`'s),
    /// those with a reserved use first, then oldest first.
    pub async fn waiting_knocks(
        &self,
        room: RoomId,
        member: Option<MemberId>,
    ) -> Result<Vec<WaitingKnock>, StoreError> {
        let rows = sqlx::query(
            "SELECT k.invite_id, k.member_id, k.reserved_at IS NOT NULL AS reserved
             FROM knocks k
             JOIN invites i ON i.id = k.invite_id
             LEFT JOIN members m ON m.room_id = i.room_id AND m.member_id = k.member_id
             WHERE i.room_id = ?1
               AND (k.admitted_at IS NULL OR (m.state = 'left' AND k.knocked_at > m.left_at))
               AND (?2 IS NULL OR k.member_id = ?2)
             ORDER BY k.reserved_at IS NULL, k.knocked_at",
        )
        .bind(room.to_hex())
        .bind(member.map(|m| m.to_hex()))
        .fetch_all(&self.pool)
        .await?;
        let mut knocks = Vec::with_capacity(rows.len());
        for row in rows {
            let invite: InviteId = parse("knocks.invite_id", row.try_get("invite_id")?)?;
            let member: MemberId = parse("knocks.member_id", row.try_get("member_id")?)?;
            let reserved: bool = row.try_get("reserved")?;
            if let Some(invite) = self.invite(invite).await? {
                knocks.push(WaitingKnock {
                    invite,
                    member,
                    reserved,
                });
            }
        }
        Ok(knocks)
    }

    /// Spends a use of `invite` on `member`'s knock, if the invite is unexpired at `now_ms` and
    /// has a use left. Returns whether it did (a second call for the same pair does nothing).
    pub async fn reserve(
        &self,
        invite: InviteId,
        member: MemberId,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        let result = sqlx::query(
            "UPDATE knocks SET reserved_at = ?3
             WHERE invite_id = ?1 AND member_id = ?2 AND reserved_at IS NULL
               AND (SELECT expires_at FROM invites WHERE id = ?1) > ?3
               AND (SELECT COUNT(*) FROM knocks WHERE invite_id = ?1 AND reserved_at IS NOT NULL)
                   < (SELECT uses FROM invites WHERE id = ?1)",
        )
        .bind(invite.to_hex())
        .bind(member.to_hex())
        .bind(now_ms as i64)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

impl Tx {
    /// An `Add` of `member` to `room` was applied: its knocks on the room's invites are no
    /// longer join requests (idempotent).
    pub async fn settle_knocks(
        &mut self,
        room: RoomId,
        member: MemberId,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE knocks SET admitted_at = COALESCE(admitted_at, ?1)
             WHERE member_id = ?2 AND invite_id IN (SELECT id FROM invites WHERE room_id = ?3)",
        )
        .bind(now_ms() as i64)
        .bind(member.to_hex())
        .bind(room.to_hex())
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }
}

fn invite_row(row: SqliteRow) -> Result<InviteRow, StoreError> {
    Ok(InviteRow {
        id: parse("invites.id", row.try_get("id")?)?,
        room: parse("invites.room_id", row.try_get("room_id")?)?,
        expires_at_ms: row.try_get::<i64, _>("expires_at")? as u64,
        uses: row.try_get::<i64, _>("uses")? as u32,
        reserved: row.try_get::<i64, _>("reserved")? as u32,
    })
}

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::membership::Change;
    use crate::wire::MemberKeys;

    async fn settle(store: &Store, room: RoomId, member: MemberId) {
        with_tx(store, async |tx| tx.settle_knocks(room, member).await).await;
    }

    #[tokio::test]
    async fn invites_expire_and_run_out() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let invite = InviteId::from_bytes([1; 32]);
        let (bob, carol) = (MemberId::from_bytes([2; 32]), MemberId::from_bytes([3; 32]));
        store.insert_invite(invite, room, 1_000, 1).await.unwrap();

        assert_eq!(store.unexpired_invites(100).await.unwrap().len(), 1);
        assert!(
            store.unexpired_invites(1_000).await.unwrap().is_empty(),
            "expired"
        );

        store.record_knock(invite, bob, 150).await.unwrap();
        assert!(!store.reserve(invite, bob, 1_000).await.unwrap(), "expired");
        assert!(store.reserve(invite, bob, 200).await.unwrap());
        let row = store.unexpired_invites(300).await.unwrap().remove(0);
        assert_eq!((row.uses, row.reserved), (1, 1), "used up");

        // Knocks are still recorded on a used-up invite, but no use is left for them.
        store.record_knock(invite, carol, 400).await.unwrap();
        assert!(!store.reserve(invite, carol, 400).await.unwrap());
        let waiting = store.waiting_knocks(room, None).await.unwrap();
        let waiting: Vec<_> = waiting.iter().map(|k| (k.member, k.reserved)).collect();
        assert_eq!(waiting, [(bob, true), (carol, false)], "reserved first");
    }

    /// A reserved use stays spent until the `Add` settles it, also across a crash in between
    /// (it is in the database before the `Add` is published), and is never spent twice.
    #[tokio::test]
    async fn replayed_knocks_and_reservations_count_once() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let invite = InviteId::from_bytes([1; 32]);
        let bob = MemberId::from_bytes([2; 32]);
        store.insert_invite(invite, room, 10_000, 2).await.unwrap();

        assert!(store.record_knock(invite, bob, 100).await.unwrap());
        assert!(store.record_knock(invite, bob, 200).await.unwrap());
        assert!(
            !store.record_knock(invite, bob, 200).await.unwrap(),
            "a repeat of the same request is not new"
        );
        assert!(!store.record_knock(invite, bob, 150).await.unwrap());
        let waiting = store.waiting_knocks(room, Some(bob)).await.unwrap();
        assert_eq!(waiting.len(), 1, "one knock per (invite, member)");
        assert_eq!(waiting[0].invite.id, invite);
        assert!(!waiting[0].reserved);

        assert!(store.reserve(invite, bob, 300).await.unwrap());
        assert!(!store.reserve(invite, bob, 400).await.unwrap());
        // Not settled yet: still waiting, with its use reserved.
        let waiting = store.waiting_knocks(room, Some(bob)).await.unwrap();
        assert!(waiting[0].reserved);
        settle(&store, room, bob).await;
        store.record_knock(invite, bob, 500).await.unwrap();
        assert!(store.waiting_knocks(room, None).await.unwrap().is_empty());

        let row = store.invite(invite).await.unwrap().unwrap();
        assert_eq!((row.uses, row.reserved), (2, 1), "one use left");
    }

    #[tokio::test]
    async fn knocks_only_count_for_their_own_room() {
        let (_dir, store) = store().await;
        let r1 = room(&store, 1, "one").await;
        let r2 = room(&store, 2, "two").await;
        let bob = MemberId::from_bytes([2; 32]);
        let (i1, i2) = (InviteId::from_bytes([1; 32]), InviteId::from_bytes([2; 32]));
        store.insert_invite(i1, r1, 10_000, 1).await.unwrap();
        store.insert_invite(i2, r2, 10_000, 1).await.unwrap();
        store.record_knock(i2, bob, 100).await.unwrap();
        assert!(
            store
                .waiting_knocks(r1, Some(bob))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.waiting_knocks(r2, Some(bob)).await.unwrap().len(), 1);
        settle(&store, r1, bob).await;
        assert_eq!(store.waiting_knocks(r2, Some(bob)).await.unwrap().len(), 1);
    }

    /// A member that left waits again once it knocks after leaving, as a re-admission.
    #[tokio::test]
    async fn members_that_left_can_come_back_on_their_invite() {
        let (_dir, store) = store().await;
        let room = room(&store, 1, "r").await;
        let invite = InviteId::from_bytes([1; 32]);
        let bob = MemberId::from_bytes([2; 32]);
        let keys = MemberKeys {
            identity: [1; 32].into(),
            fallback: [2; 32].into(),
            // The store keeps keys as given; signatures are checked before they get here.
            signature: [3; 64].into(),
        };
        store.insert_invite(invite, room, 10_000, 1).await.unwrap();
        store.record_knock(invite, bob, 100).await.unwrap();
        store.note_knocker(room, bob, keys).await.unwrap();
        assert!(store.reserve(invite, bob, 150).await.unwrap());
        let added = Change::Added {
            member: bob,
            generation: 0,
            keys,
        };
        with_tx(&store, async |tx| {
            tx.apply_change(room, store.me(), &added, 200).await?;
            tx.settle_knocks(room, bob).await
        })
        .await;
        assert!(store.waiting_knocks(room, None).await.unwrap().is_empty());

        let left = Change::Left { member: bob };
        with_tx(&store, async |tx| {
            tx.apply_change(room, store.me(), &left, 300).await
        })
        .await;
        // A knock older than the leave (replayed) does not count.
        store.record_knock(invite, bob, 250).await.unwrap();
        assert!(store.waiting_knocks(room, None).await.unwrap().is_empty());
        store.record_knock(invite, bob, 400).await.unwrap();
        let waiting = store.waiting_knocks(room, Some(bob)).await.unwrap();
        assert_eq!(waiting.len(), 1);
        assert!(waiting[0].reserved);
        assert_eq!(waiting[0].invite.reserved, 1, "the only use is spent");
    }
}
