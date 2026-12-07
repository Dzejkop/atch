//! Dispatching node events, resuming after a start, leaving a room locally, and announcing
//! our name.
//!
//! Every handler is idempotent: p2panda replays unacknowledged operations after a restart and
//! may deliver an operation more than once. An operation is acknowledged only after it was
//! applied (see [`super::Daemon::process_node_events`]), so a crash in between means a replay,
//! never a loss. Handlers return an error only for failures that must stop the daemon (the
//! database, the file store, corrupted keys); network-side failures are logged and retried: queued
//! messages by the outbox retrier, admissions by later events.

use std::sync::PoisonError;
use std::time::Duration;

use thiserror::Error;
use tracing::warn;

use super::{Daemon, DaemonError, receive};
use crate::crypto::CryptoError;
use crate::ids::{MemberId, RoomId};
use crate::model::{MemberState, RoomRef, RoomState};
use crate::node::{Ack, NodeError, NodeEvent};
use crate::rpc::{ErrorKind, RpcError};
use crate::store::{RoomRow, StoreError, now_ms};
use crate::wire::{Wire, WireError};

/// How long the announcer waits for more membership changes before announcing.
const ANNOUNCE_DEBOUNCE: Duration = Duration::from_millis(300);

/// Failures while applying a node event, or while sending.
#[derive(Debug, Error)]
pub(super) enum EventError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Node(#[from] NodeError),
    #[error(transparent)]
    Crypto(#[from] CryptoError),
    #[error(transparent)]
    Wire(#[from] WireError),
    #[error("not permitted: {0}")]
    NotPermitted(String),
    #[error("timed out waiting for our own operation to be processed")]
    Stalled,
}

impl From<EventError> for RpcError {
    fn from(err: EventError) -> Self {
        match err {
            EventError::Store(err) => err.into(),
            EventError::Node(err) => err.into(),
            EventError::NotPermitted(message) => RpcError::new(ErrorKind::NotPermitted, message),
            other => RpcError::new(ErrorKind::Internal, other.to_string()),
        }
    }
}

/// The acknowledgement of an event that carries one, once it has been applied.
pub(super) fn into_ack(event: NodeEvent) -> Option<Ack> {
    match event {
        NodeEvent::Operation { ack, .. } => Some(ack),
        NodeEvent::Knock { .. } | NodeEvent::Synced { .. } => None,
    }
}

impl Daemon {
    /// Re-subscribes to every room we are in or waiting to join, letting everyone who ever
    /// was a member (and the owner) sync it with us, and knocks again on the invites of rooms
    /// we are joining: the node's subscriptions follow the committed room states (whatever a
    /// crash interrupted after a commit).
    pub(super) async fn open_rooms(&self) -> Result<(), DaemonError> {
        let rows = self.store.room_rows().await?;
        let keys = self.olm.lock().await.keys();
        for row in rows.into_iter().filter(|row| row.state.is_active()) {
            let mut peers = self.store.admitted(row.id).await?;
            peers.push(row.owner);
            self.node.allow(row.id, &peers).await?;
            self.node.open_room(row.id).await?;
            if row.state == RoomState::Joining
                && let Some(invite) = row.join_invite
                && let Err(err) = self.node.knock(invite, row.id, keys).await
            {
                warn!(room = %row.id.short(), "cannot knock again: {err}");
            }
        }
        Ok(())
    }

    /// Picks up work a previous run left unfinished: our unpublished messages, our name where
    /// it was not announced, and knocks on rooms we own that were not acted on. (Parked
    /// operations are the event processor's, see [`Daemon::process_node_events`].) Failures are
    /// logged; the work stays queued.
    pub(super) async fn resume(&self) {
        if !self.flush_outbox().await {
            self.outbox_retry.notify_one();
        }
        self.announce.notify_one();
        match self.store.room_rows().await {
            Ok(rows) => {
                for row in rows.iter().filter(|row| row.state == RoomState::Joined) {
                    if let Err(err) = self.admit_waiting(row.id, None).await {
                        warn!(room = %row.id.short(), "cannot admit waiting knocks: {err}");
                    }
                }
            }
            Err(err) => warn!("cannot list rooms: {err}"),
        }
    }

    /// Applies one event. Safe to repeat.
    pub(super) async fn apply(&self, event: &NodeEvent) -> Result<(), EventError> {
        match event {
            NodeEvent::Operation {
                room,
                author,
                seq,
                sent_at_ms,
                op,
                ..
            } => {
                let result = self
                    .on_operation(*room, *author, *seq, *sent_at_ms, op)
                    .await;
                self.progress.send_replace(());
                result
            }
            NodeEvent::Knock {
                invite,
                member,
                room,
                keys,
                asked_at_ms,
            } => {
                self.on_knock(*invite, *member, *room, *keys, *asked_at_ms)
                    .await
            }
            NodeEvent::Synced { peer, .. } => {
                let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
                sync.peers.insert(*peer);
                sync.last_ms = Some(now_ms());
                Ok(())
            }
        }
    }

    /// Ends our membership of `room` locally (we left, or give up joining): see
    /// [`receive::end_membership`].
    pub(super) async fn leave_locally(&self, room: RoomId) -> Result<(), EventError> {
        let _lifecycle = self.lifecycle.lock().await;
        let mut tx = self.store.begin().await?;
        let Some(row) = tx.room(room).await? else {
            return Ok(());
        };
        let transition = receive::end_membership(&mut tx, &row, false).await?;
        tx.commit().await?;
        match transition {
            Some(transition) => self.after_transition(room, transition).await,
            None => Ok(()),
        }
    }

    /// Announces our display name in every room where the current members have not seen it
    /// yet, waking up whenever that may have changed.
    pub(super) async fn announcer(self: std::sync::Arc<Self>) {
        loop {
            self.announce.notified().await;
            tokio::time::sleep(ANNOUNCE_DEBOUNCE).await;
            if let Err(err) = self.announce_rooms().await {
                warn!("cannot announce our name: {err}");
            }
        }
    }

    /// See [`Self::announcer`]. A room where publishing fails is tried again on the next
    /// wake-up.
    pub(super) async fn announce_rooms(&self) -> Result<(), EventError> {
        for row in self.store.room_rows().await? {
            if let Err(err) = self.announce_room(&row).await {
                warn!(room = %row.id.short(), "cannot announce our name: {err}");
            }
        }
        Ok(())
    }

    /// Announces our display name in one room, unless its current members have seen it.
    pub(super) async fn announce_room(&self, row: &RoomRow) -> Result<(), EventError> {
        let name = self.identity().name().to_owned();
        if row.state != RoomState::Joined || row.announced_name.as_deref() == Some(&name) {
            return Ok(());
        }
        let others = self
            .store
            .members(row.id, &[MemberState::Member])
            .await?
            .iter()
            .any(|m| !m.me);
        if others {
            let body = crate::wire::encode(&Wire::Profile { name: name.clone() })?;
            let bodies = vec![(crate::crypto::random_id()?, body)];
            self.send_bodies(row.id, bodies, None).await?;
        }
        self.store.set_member_name(row.id, self.me(), &name).await?;
        self.store.set_announced_name(row.id, Some(&name)).await?;
        Ok(())
    }

    /// Whether we own `room` and are still in it (owners alone change membership).
    pub(super) async fn is_owner(&self, room: RoomId) -> Result<bool, StoreError> {
        let owner = self
            .store
            .room(room)
            .await?
            .is_some_and(|row| row.owner == self.me());
        Ok(owner && self.store.member_state(room, self.me()).await? == Some(MemberState::Member))
    }

    /// The generation `member` gets when we add it to `room` next.
    pub(super) async fn next_generation(
        &self,
        room: RoomId,
        member: MemberId,
    ) -> Result<u64, StoreError> {
        let mut tx = self.store.begin().await?;
        let roster = tx.roster(room).await?;
        tx.commit().await?;
        Ok(roster.map_or(0, |roster| roster.next_generation(member)))
    }

    pub(super) async fn room_ref(&self, room: RoomId) -> Result<RoomRef, StoreError> {
        let name = self
            .store
            .room(room)
            .await?
            .map(|row| row.name)
            .unwrap_or_else(|| room.short());
        Ok(RoomRef { id: room, name })
    }
}
