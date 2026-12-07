//! Who gets added to our rooms: invites, knocks and key bundles.
//!
//! A joiner needs two things before we add it: its key bundle in the room (p2panda cannot add
//! a member without one; it arrives when the joiner subscribes) and a knock, signed by the
//! same identity, on a live invite of that room (proof it holds the code). They can arrive in
//! either order, and the room's handle may not be ready yet (right after a restart), so every
//! one of these events re-checks the knocks that are still waiting ([`Daemon::admit_waiting`]).
//!
//! A use of an invite is counted only after the member was added, and per (invite, member), so
//! replayed or repeated knocks never count twice. (If the daemon dies in the instant between
//! adding a member and recording it, that one admission is not counted.) Members we removed are
//! never re-admitted automatically: their knock is reported as a join request instead.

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
        if row.state != RoomState::Joined || !self.can_manage(row.id).await? {
            return Err(not_permitted(
                "only room managers can invite (the room creator is a manager)",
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
            room: row.id,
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

    /// Listens for knocks on every invite that can still admit someone (after a restart).
    pub(super) async fn listen_for_live_invites(&self) -> Result<(), super::DaemonError> {
        for invite in self.store.live_invites(now_ms()).await? {
            self.node.listen_for_knocks(invite.id).await?;
        }
        Ok(())
    }

    /// Stops listening on invites that expired or were used up; their knocks are never
    /// honoured anyway ([`Self::admit_waiting`] checks again).
    pub(super) async fn stop_listening_on_dead_invites(&self) -> Result<(), StoreError> {
        let now = now_ms();
        for invite in self.node.listening().await {
            let live = self
                .store
                .invite(invite)
                .await?
                .is_some_and(|row| row.is_live(now));
            if !live {
                self.node.stop_listening(invite).await;
            }
        }
        Ok(())
    }

    /// A key bundle arrived: the member can be added now if it knocked; otherwise it is listed
    /// as a pending join request.
    pub(super) async fn on_key_bundle(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<(), EventError> {
        if member == self.me() || !self.can_manage(room).await? {
            return Ok(());
        }
        let previous = self.store.note_join_request(room, member).await?;
        let admitted = self.admit_waiting(room, Some(member)).await?;
        if !admitted && previous.is_none() {
            self.publish_event(Event::JoinRequest {
                room: self.room_ref(room).await?,
                member,
            });
        }
        Ok(())
    }

    /// `member` knocked on one of our invites.
    pub(super) async fn on_knock(
        &self,
        invite: InviteId,
        member: MemberId,
        room: RoomId,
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
        self.store.record_knock(invite, member, now_ms()).await?;
        let admitted = self.admit_waiting(room, Some(member)).await?;
        if !admitted && self.store.member_state(room, member).await? == Some(MemberState::Removed) {
            info!(room = %room.short(), member = %member.short(),
                "removed member knocked; not admitting automatically (use `room admit`)");
            self.publish_event(Event::JoinRequest {
                room: self.room_ref(room).await?,
                member,
            });
        }
        Ok(())
    }

    /// Adds the authors of waiting knocks on `room`'s live invites (only `member`'s, if given)
    /// whose key bundle we have. Returns whether anyone was added. Failures to add are logged
    /// and retried on the next event about the room or member.
    pub(super) async fn admit_waiting(
        &self,
        room: RoomId,
        member: Option<MemberId>,
    ) -> Result<bool, EventError> {
        if !self.can_manage(room).await? {
            return Ok(false);
        }
        let mut admitted = false;
        for (invite, member) in self.store.waiting_knocks(room, member).await? {
            let now = now_ms();
            if !invite.is_live(now)
                || self.store.member_state(room, member).await? != Some(MemberState::Pending)
            {
                // Expired or used up; no key bundle yet; already a member; or removed by us.
                continue;
            }
            // A previous knock in this loop may have used the invite up.
            let fresh = self.store.invite(invite.id).await?;
            if !fresh.as_ref().is_some_and(|row| row.is_live(now)) {
                continue;
            }
            if let Err(err) = self.node.add_member(room, member).await {
                warn!(room = %room.short(), member = %member.short(),
                    "cannot add invited member yet: {err}");
                continue;
            }
            self.store.record_admission(invite.id, member, now).await?;
            admitted = true;
            info!(room = %room.short(), member = %member.short(),
                invite = %invite.id.short(), "admitted by invite");
            let used_up = !self
                .store
                .invite(invite.id)
                .await?
                .is_some_and(|row| row.is_live(now));
            if used_up {
                self.node.stop_listening(invite.id).await;
            }
        }
        Ok(admitted)
    }
}
