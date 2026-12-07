//! Dispatching node events, and room lifecycle: joining, being removed, leaving, announcing
//! our name.
//!
//! Every handler is idempotent: p2panda replays unacknowledged operations after a restart and
//! may deliver an operation more than once. An operation is acknowledged only after it was
//! applied (see [`super::Daemon::process_node_events`]), so a crash in between means a replay,
//! never a loss. Handlers return an error only for failures that must stop the daemon (the
//! database, the file store, corrupted keys); network-side failures (publishing, admitting) are
//! logged and retried by later events.

use std::sync::PoisonError;
use std::time::Duration;

use thiserror::Error;
use tracing::{info, warn};

use super::{Daemon, DaemonError};
use crate::crypto::CryptoError;
use crate::ids::RoomId;
use crate::model::{Event, MemberState, RoomRef, RoomState};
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
        NodeEvent::Operation { ack, .. } | NodeEvent::Knock { ack, .. } => Some(ack),
        NodeEvent::Synced { .. } => None,
    }
}

impl Daemon {
    /// Re-subscribes to every room we are in or waiting to join, and knocks again on the
    /// invites of rooms we are joining.
    pub(super) async fn open_rooms(&self) -> Result<(), DaemonError> {
        let rows = self.store.room_rows().await?;
        let keys = self.olm.lock().await.keys();
        for row in rows.into_iter().filter(|row| row.state.is_active()) {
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

    /// Picks up work a previous run left unfinished: our unpublished messages, parked
    /// messages whose authors are members by now, and files not fetched yet. Failures are
    /// logged; the work stays queued.
    pub(super) async fn resume(&self) {
        self.resume_fetches().await;
        if let Err(err) = self.flush_outbox().await {
            warn!("cannot publish queued messages: {err}");
        }
        match self.store.room_rows().await {
            Ok(rows) => {
                for row in rows {
                    if let Err(err) = self.drain_parked(row.id).await {
                        warn!(room = %row.id.short(), "cannot process parked messages: {err}");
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
                sent_at_ms,
                ..
            } => {
                self.on_knock(*invite, *member, *room, *keys, *sent_at_ms)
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

    /// We became a member of `room` (the owner's `Add` of us, or our own `Create`).
    pub(super) async fn on_admitted(&self, room: RoomId) -> Result<(), EventError> {
        {
            let _lifecycle = self.lifecycle.lock().await;
            let Some(row) = self.store.room(room).await? else {
                return Ok(());
            };
            if row.state == RoomState::Joining {
                self.store.set_room_state(room, RoomState::Joined).await?;
                self.publish_event(Event::RoomJoined {
                    room: RoomRef {
                        id: room,
                        name: row.name.clone(),
                    },
                });
            }
            if let Some(invite) = row.join_invite {
                self.node.stop_knocking(invite).await;
                self.store.set_join_invite(room, None).await?;
            }
        }
        let name = self.identity().name().to_owned();
        self.store.set_member_name(room, self.me(), &name).await?;
        self.announce.notify_one();
        // In a room we own: admit knockers that were waiting for the room to exist.
        self.admit_waiting(room, None).await?;
        Ok(())
    }

    /// We are no longer a member of `room`: removed by the owner, or we left.
    pub(super) async fn on_gone(&self, room: RoomId, removed: bool) -> Result<(), EventError> {
        let _lifecycle = self.lifecycle.lock().await;
        let Some(row) = self.store.room(room).await? else {
            return Ok(());
        };
        if !row.state.is_active() {
            return Ok(());
        }
        let state = if removed {
            RoomState::Ejected
        } else {
            RoomState::Left
        };
        self.store.set_room_state(room, state).await?;
        self.store.drop_outgoing(room).await?;
        if let Some(invite) = row.join_invite {
            self.node.stop_knocking(invite).await;
            self.store.set_join_invite(room, None).await?;
        }
        self.node.close_room(room).await;
        if removed && row.state == RoomState::Joined {
            info!(room = %room.short(), "we were removed from the room");
            self.publish_event(Event::RoomEjected {
                room: self.room_ref(room).await?,
            });
        }
        Ok(())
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
