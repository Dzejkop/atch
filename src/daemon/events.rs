//! Turning node events into database state.
//!
//! Every handler is idempotent: p2panda replays unacknowledged operations after a restart
//! and may deliver an operation more than once. An operation is acknowledged only after it was
//! applied (see [`super::Daemon::process_node_events`]), so a crash in between means a replay,
//! never a loss. Handlers return an error only for failures that must stop the daemon (the
//! database or the file store); network-side failures (publishing, admitting) are logged and
//! retried by later events.

use std::io;

use thiserror::Error;
use tracing::{info, warn};

use super::{Daemon, DaemonError};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::{Access, Event, MemberState, RoomRef, RoomState, clean_name};
use crate::node::{Ack, NodeError, NodeEvent};
use crate::rpc::{ErrorKind, RpcError};
use crate::store::{NewMessage, StoreError, now_ms};
use crate::wire::Wire;

/// Failures while applying a node event or announcing our name.
#[derive(Debug, Error)]
pub(super) enum EventError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Node(#[from] NodeError),
    #[error("cannot store file: {0}")]
    Io(#[from] io::Error),
}

impl From<EventError> for RpcError {
    fn from(err: EventError) -> Self {
        match err {
            EventError::Store(err) => err.into(),
            EventError::Node(err) => err.into(),
            EventError::Io(err) => RpcError::new(ErrorKind::Internal, err.to_string()),
        }
    }
}

/// The acknowledgement of an event that carries one, once it has been applied.
pub(super) fn into_ack(event: NodeEvent) -> Option<Ack> {
    match event {
        NodeEvent::Message { ack, .. } | NodeEvent::Knock { ack, .. } => Some(ack),
        NodeEvent::KeyBundle { .. }
        | NodeEvent::Joined { .. }
        | NodeEvent::Members { .. }
        | NodeEvent::Ejected { .. }
        | NodeEvent::Synced { .. } => None,
    }
}

impl Daemon {
    /// Re-subscribes to every room we are in or waiting to join, and knocks again on the
    /// invites of rooms we are joining.
    pub(super) async fn open_rooms(&self) -> Result<(), DaemonError> {
        let rows = self.store.room_rows().await?;
        for row in rows.into_iter().filter(|row| row.state.is_active()) {
            self.node.open_room(row.id).await?;
            if row.state == RoomState::Joining
                && let Some(invite) = row.join_invite
                && let Err(err) = self.node.knock(invite, row.id).await
            {
                warn!(room = %row.id.short(), "cannot knock again: {err}");
            }
        }
        Ok(())
    }

    /// Applies one event to the database (and, for admission, to the node). Safe to repeat.
    pub(super) async fn apply(&self, event: &NodeEvent) -> Result<(), EventError> {
        match event {
            NodeEvent::Message {
                room,
                id,
                author,
                sent_at_ms,
                wire,
                ..
            } => {
                self.on_message(*room, *id, *author, *sent_at_ms, wire)
                    .await
            }
            NodeEvent::KeyBundle { room, member } => self.on_key_bundle(*room, *member).await,
            NodeEvent::Knock {
                invite,
                member,
                room,
                ..
            } => self.on_knock(*invite, *member, *room).await,
            NodeEvent::Joined { room } => self.on_joined(*room).await,
            NodeEvent::Members { room, members } => self.on_members(*room, members).await,
            NodeEvent::Ejected { room } => self.on_ejected(*room).await,
            NodeEvent::Synced { peer, .. } => {
                let mut sync = self
                    .sync
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                sync.peers.insert(*peer);
                sync.last_ms = Some(now_ms());
                Ok(())
            }
        }
    }

    /// Publishes our display name into `room` (members learn names this way).
    pub(super) async fn announce(&self, room: RoomId) -> Result<(), EventError> {
        let name = self.identity().name().to_owned();
        self.node
            .publish(room, Wire::Profile { name: name.clone() })
            .await?;
        self.store.set_member_name(room, self.me(), &name).await?;
        self.store.set_announced_name(room, &name).await?;
        Ok(())
    }

    async fn on_message(
        &self,
        room: RoomId,
        id: MessageId,
        author: MemberId,
        sent_at_ms: u64,
        wire: &Wire,
    ) -> Result<(), EventError> {
        match wire {
            Wire::Profile { name } => {
                if let Some(name) = clean_name(name) {
                    self.store.set_member_name(room, author, &name).await?;
                    self.publish_event(Event::MembersChanged {
                        room: self.room_ref(room).await?,
                    });
                }
            }
            Wire::Text { body } => {
                let new = NewMessage {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    text: Some(body.clone()),
                    file: None,
                };
                if let Some(message) = self.store.insert_message(&new).await? {
                    self.publish_event(Event::Message { message });
                }
            }
            // Our own file operations go through the same path: what `send` already stored is
            // stored again idempotently, and what it did not (crash) is recovered from here.
            Wire::FileStart {
                name,
                size,
                blake3,
                chunks,
                caption,
                data,
            } => {
                let start = super::files::Start {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    name,
                    size: *size,
                    chunks: *chunks,
                    blake3: blake3.into_array(),
                    caption: caption.as_deref(),
                    data,
                };
                self.on_file_start(&start).await?;
            }
            Wire::FileChunk { file, index, data } => {
                let file = MessageId::from_bytes(file.into_array());
                self.on_file_chunk(room, author, file, *index, data).await?;
            }
        }
        Ok(())
    }

    async fn on_joined(&self, room: RoomId) -> Result<(), EventError> {
        let _lifecycle = self.lifecycle.lock().await;
        let Some(row) = self.store.room(room).await? else {
            return Ok(());
        };
        if !row.state.is_active() {
            // Left or ejected meanwhile; a late event of an earlier subscription.
            return Ok(());
        }
        // Announce first, so that by the time `room join` returns, our name is on its way.
        if row.announced_name.as_deref() != Some(self.identity().name())
            && let Err(err) = self.announce(room).await
        {
            match err {
                EventError::Node(err) => warn!(room = %room.short(), "cannot announce name: {err}"),
                other => return Err(other),
            }
        }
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
        // The room's handle is ready now: admit knockers that were waiting for it.
        self.admit_waiting(room, None).await?;
        Ok(())
    }

    async fn on_members(
        &self,
        room: RoomId,
        members: &[(MemberId, Access)],
    ) -> Result<(), EventError> {
        self.store.apply_members(room, members).await?;
        self.publish_event(Event::MembersChanged {
            room: self.room_ref(room).await?,
        });
        Ok(())
    }

    async fn on_ejected(&self, room: RoomId) -> Result<(), EventError> {
        let _lifecycle = self.lifecycle.lock().await;
        let joined = self
            .store
            .room(room)
            .await?
            .is_some_and(|row| row.state == RoomState::Joined);
        if !joined {
            return Ok(());
        }
        self.node.close_room(room).await;
        self.store.set_room_state(room, RoomState::Ejected).await?;
        info!(room = %room.short(), "we were removed from the room");
        self.publish_event(Event::RoomEjected {
            room: self.room_ref(room).await?,
        });
        Ok(())
    }

    pub(super) async fn can_manage(&self, room: RoomId) -> Result<bool, StoreError> {
        let members = self.store.members(room, &[MemberState::Member]).await?;
        Ok(members
            .iter()
            .any(|m| m.me && m.access == Some(Access::Manage)))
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
