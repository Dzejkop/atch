//! Who gets added to rooms we own: invites and knocks.
//!
//! A joiner broadcasts a knock, signed by its identity and carrying its encryption keys (which
//! it signed too), on the topic of a live invite (proof it holds the code), again and again
//! until it is admitted; a repeat of a request already recorded is ignored. The owner checks the
//! keys' signature and adds it with an `Add` operation that embeds those keys, so every member
//! can encrypt to it as soon as it sees the `Add`. The
//! owner's room may not be ready yet when a knock arrives (right after a restart), so the room
//! becoming ready re-checks the knocks that are still waiting ([`Daemon::admit_waiting`]).
//!
//! A use of an invite is counted per (invite, member), so replayed or repeated knocks never
//! count twice, and it is reserved in the database before the `Add` is published: a crash in
//! between cannot hand the same use to someone else. Until the `Add` is applied (which settles
//! the member's knocks), the reservation is retried without spending another use: on the next
//! knock, room event or start. One pass admits a member at most once, however many invites it
//! knocked on (the one with a reserved use first). Members we removed are never re-admitted
//! automatically: their knock is reported as a join request instead. A member that left comes
//! back with a knock made after it left, without spending another use.
//!
//! We keep listening on an invite until it expires: a knock on a used-up invite is a join
//! request for `room admit` (`room pending` lists every knock not settled by an `Add`). A knock
//! with an expired code never reaches us.

use std::collections::HashSet;
use std::time::Duration;

use tracing::{info, warn};

use super::Daemon;
use super::errors::{invalid, not_permitted};
use super::events::EventError;
use crate::ids::{InviteId, MemberId, RoomId};
use crate::invite::{self, InviteCode, InviteSecret};
use crate::model::{Event, Invite, MemberState, RoomRef, RoomState};
use crate::rpc::RpcError;
use crate::store::{RoomRow, StoreError, now_ms};
use crate::wire::{MemberKeys, RoomOp};

impl Daemon {
    /// Creates an invite for `row`'s room and starts listening for its knocks.
    pub(super) async fn mint_invite(
        &self,
        row: &RoomRow,
        ttl: Duration,
        uses: u32,
    ) -> Result<Invite, RpcError> {
        if uses == 0 || ttl.is_zero() {
            return Err(invalid(
                "an invite needs a positive ttl and at least one use",
            ));
        }
        if row.state != RoomState::Joined || !self.is_owner(row.id).await? {
            return Err(not_permitted(
                "only the room's owner (its creator) can invite",
            ));
        }
        let secret = InviteSecret::generate()?;
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        let expires_at_ms = now_ms().saturating_add(ttl_ms);
        self.store
            .insert_invite(secret.id(), row.id, expires_at_ms, uses)
            .await?;
        self.node.listen_for_knocks(secret.id()).await?;

        let others = self
            .store
            .members(row.id, &[MemberState::Member])
            .await?
            .into_iter()
            .filter(|m| !m.me)
            .map(|m| m.id);
        let peers = std::iter::once(self.me())
            .chain(others)
            .take(invite::MAX_PEERS)
            .collect();
        let code = InviteCode {
            owner: row.owner,
            nonce: row.nonce,
            secret,
            name: row.name.clone(),
            peers,
            relays: self.network.relays.iter().take(4).cloned().collect(),
        }
        .encode()?;
        Ok(Invite {
            code,
            room: RoomRef {
                id: row.id,
                name: row.name.clone(),
            },
            expires_at_ms,
            uses,
        })
    }

    /// Listens for knocks on every invite that has not expired (after a restart).
    pub(super) async fn listen_for_unexpired_invites(&self) -> Result<(), super::DaemonError> {
        for invite in self.store.unexpired_invites(now_ms()).await? {
            self.node.listen_for_knocks(invite.id).await?;
        }
        Ok(())
    }

    /// Stops listening on invites that expired; their knocks are never honoured anyway
    /// ([`Self::admit_waiting`] checks again).
    pub(super) async fn stop_listening_on_expired_invites(&self) -> Result<(), StoreError> {
        let now = now_ms();
        for invite in self.node.listening().await {
            let unexpired = self
                .store
                .invite(invite)
                .await?
                .is_some_and(|row| now < row.expires_at_ms);
            if !unexpired {
                self.node.stop_listening(invite).await;
            }
        }
        Ok(())
    }

    /// `member` knocked on one of our invites with `keys`, in a request it started at
    /// `asked_at_ms` by its clock. Repeats of a request we have seen are ignored.
    pub(super) async fn on_knock(
        &self,
        invite: InviteId,
        member: MemberId,
        room: RoomId,
        keys: MemberKeys,
        asked_at_ms: u64,
    ) -> Result<(), EventError> {
        let Some(row) = self.store.invite(invite).await? else {
            return Ok(());
        };
        if row.room != room {
            warn!(invite = %invite.short(), member = %member.short(),
                "ignoring a knock that names another room");
            return Ok(());
        }
        if member == self.me() {
            return Ok(());
        }
        if let Err(err) = keys.verify(member) {
            warn!(invite = %invite.short(), "ignoring a knock: {err}");
            return Ok(());
        }
        // Keys first: if we stop in between, the knock still counts as new next time.
        let previous = self.store.note_knocker(room, member, keys).await?;
        if !self.store.record_knock(invite, member, asked_at_ms).await?
            || previous == Some(MemberState::Member)
        {
            return Ok(());
        }
        let admitted = self.admit_waiting(room, Some(member)).await?;
        if !admitted {
            if previous == Some(MemberState::Removed) {
                info!(room = %room.short(), member = %member.short(),
                    "removed member knocked; not admitting automatically (use `room admit`)");
            }
            self.publish_event(Event::JoinRequest {
                room: self.room_ref(room).await?,
                member,
            });
        }
        Ok(())
    }

    /// Adds the authors of waiting knocks on `room`'s invites (only `member`'s, if given), if we
    /// own the room: on a reserved use, or on one reserved now. Returns whether anyone was
    /// added. Failures to add are logged and retried on the next event about the room or
    /// member.
    ///
    /// Called from the event loop, so it does not wait for its `Add` to be applied; a second
    /// `Add` of the same generation before that is harmless (it changes nothing).
    pub(super) async fn admit_waiting(
        &self,
        room: RoomId,
        member: Option<MemberId>,
    ) -> Result<bool, EventError> {
        if !self.is_owner(room).await? {
            return Ok(false);
        }
        // Members decided on in this pass: one use each, even if publishing fails.
        let mut decided = HashSet::new();
        let mut admitted = false;
        for knock in self.store.waiting_knocks(room, member).await? {
            let (invite, member) = (knock.invite.id, knock.member);
            if decided.contains(&member) {
                continue;
            }
            let state = self.store.member_state(room, member).await?;
            let now = now_ms();
            let usable = match state {
                // Already a member, or removed by us.
                Some(MemberState::Member | MemberState::Removed) | None => false,
                // Reserved, but its `Add` was not applied (yet): finish what was decided.
                Some(MemberState::Pending) if knock.reserved => true,
                // Left and knocked again on the invite that admitted it.
                Some(MemberState::Left) if knock.reserved => now < knock.invite.expires_at_ms,
                Some(MemberState::Pending | MemberState::Left) => {
                    self.store.member_keys(room, member).await?.is_some()
                        && self.store.reserve(invite, member, now).await?
                }
            };
            if !usable {
                continue;
            }
            decided.insert(member);
            let Some(keys) = self.store.member_keys(room, member).await? else {
                continue;
            };
            let add = RoomOp::Add {
                member: serde_bytes::ByteArray::new(*member.as_bytes()),
                keys,
                generation: self.next_generation(room, member).await?,
            };
            if let Err(err) = self.publish_membership(room, add, false).await {
                warn!(room = %room.short(), member = %member.short(),
                    "cannot add invited member yet: {err}");
                continue;
            }
            admitted = true;
            info!(room = %room.short(), member = %member.short(),
                invite = %invite.short(), "admitted by invite");
        }
        Ok(admitted)
    }
}
