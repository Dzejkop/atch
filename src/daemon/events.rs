//! Turning node events into database state.
//!
//! Every handler is idempotent: p2panda replays unacknowledged operations after a restart
//! and may deliver an operation more than once. A message is acknowledged only after it was
//! persisted, so a crash in between means a replay, never a loss.

use std::io;

use thiserror::Error;
use tracing::{info, warn};

use super::{Daemon, DaemonError};
use crate::files::{self, Announced};
use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::{Access, Event, FileInfo, MemberState, RoomRef, RoomState, clean_name};
use crate::node::{NodeError, NodeEvent};
use crate::rpc::{ErrorKind, RpcError};
use crate::store::{IncomingFile, NewMessage, StoreError, now_ms};
use crate::wire::Wire;

/// Failures while applying a node event (logged; the event is then not acknowledged).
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

impl Daemon {
    /// Re-subscribes to every room we are in or waiting to join.
    pub(super) async fn open_rooms(&self) -> Result<(), DaemonError> {
        let rows = self.store.room_rows().await?;
        for row in rows.into_iter().filter(|row| row.state.is_active()) {
            self.node.open_room(row.id).await?;
        }
        Ok(())
    }

    pub(super) async fn handle_node_event(&self, event: NodeEvent) {
        let result = match event {
            NodeEvent::Message {
                room,
                id,
                author,
                sent_at_ms,
                wire,
                ack,
            } => match self.on_message(room, id, author, sent_at_ms, wire).await {
                Ok(()) => ack.ack().await.map_err(EventError::from),
                Err(err) => Err(err),
            },
            NodeEvent::KeyBundle { room, member } => self.on_join_request(room, member).await,
            NodeEvent::Joined { room } => self.on_joined(room).await,
            NodeEvent::Members { room, members } => self.on_members(room, &members).await,
            NodeEvent::Ejected { room } => self.on_ejected(room).await,
            NodeEvent::Synced { peer, .. } => {
                let mut sync = self
                    .sync
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                sync.peers.insert(peer);
                sync.last_ms = Some(now_ms());
                Ok(())
            }
        };
        if let Err(err) = result {
            warn!("failed to apply node event: {err}");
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
        wire: Wire,
    ) -> Result<(), EventError> {
        let mine = author == self.me();
        match wire {
            Wire::Profile { name } => {
                if let Some(name) = clean_name(&name) {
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
                    text: Some(body),
                    file: None,
                };
                if let Some(message) = self.store.insert_message(&new).await? {
                    self.publish_event(Event::Message { message });
                }
            }
            // Our own file operations echo back; `send` already stored the file.
            Wire::FileStart { .. } | Wire::FileChunk { .. } if mine => {}
            Wire::FileStart {
                name,
                size,
                blake3,
                chunks,
                caption,
                data,
            } => {
                let file = IncomingFile {
                    id,
                    room,
                    author,
                    sent_at_ms,
                    name: files::sanitize_name(&name),
                    announced: Announced {
                        size,
                        chunks,
                        blake3: blake3.into_array(),
                    },
                    caption,
                };
                self.store.insert_incoming_file(&file).await?;
                self.store.insert_chunk(id, 0, &data).await?;
                self.complete_file(id).await?;
            }
            Wire::FileChunk { file, index, data } => {
                let file = MessageId::from_bytes(file.into_array());
                if let Some(meta) = self.store.incoming_file(file).await? {
                    // Only the file's author may contribute chunks, within the announced range.
                    if meta.author != author || index >= meta.announced.chunks {
                        warn!(file = %file.short(), "ignoring foreign or out-of-range chunk");
                        return Ok(());
                    }
                }
                self.store.insert_chunk(file, index, &data).await?;
                self.complete_file(file).await?;
            }
        }
        Ok(())
    }

    /// Delivers a file once all chunks are present and verified; drops it if verification
    /// fails.
    async fn complete_file(&self, id: MessageId) -> Result<(), EventError> {
        let Some(meta) = self.store.incoming_file(id).await? else {
            return Ok(());
        };
        if self.store.chunk_count(id).await? < meta.announced.chunks {
            return Ok(());
        }
        let chunks = self.store.chunks(id).await?;
        match files::assemble(&meta.announced, chunks) {
            Ok(data) => {
                write_file(&self.home.files_dir().join(id.to_hex()), &data).await?;
                let new = NewMessage {
                    id,
                    room: meta.room,
                    author: meta.author,
                    sent_at_ms: meta.sent_at_ms,
                    text: meta.caption,
                    file: Some(FileInfo {
                        name: meta.name,
                        size: meta.announced.size,
                        blake3: data_encoding::HEXLOWER.encode(&meta.announced.blake3),
                    }),
                };
                if let Some(message) = self.store.insert_message(&new).await? {
                    self.publish_event(Event::Message { message });
                }
            }
            Err(err) => warn!(file = %id.short(), "dropping invalid file: {err}"),
        }
        self.store.delete_incoming(id).await?;
        Ok(())
    }

    /// A key bundle arrived: admit the sender if an invite allows it, else list it as pending.
    async fn on_join_request(&self, room: RoomId, member: MemberId) -> Result<(), EventError> {
        if member == self.me() || !self.can_manage(room).await? {
            return Ok(());
        }
        match self.store.note_join_request(room, member).await? {
            Some(MemberState::Member) => {}
            Some(MemberState::Removed) => {
                info!(room = %room.short(), member = %member.short(),
                    "removed member asked to rejoin; not auto-admitting (use `room admit`)");
            }
            previous @ (None | Some(MemberState::Pending)) => {
                if self.store.consume_invite(room, now_ms()).await? {
                    self.node.add_member(room, member).await?;
                    info!(room = %room.short(), member = %member.short(), "auto-admitted");
                } else if previous.is_none() {
                    self.publish_event(Event::JoinRequest {
                        room: self.room_ref(room).await?,
                        member,
                    });
                }
            }
        }
        Ok(())
    }

    async fn on_joined(&self, room: RoomId) -> Result<(), EventError> {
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
        if row.state.is_active() && row.announced_name.as_deref() != Some(self.identity().name()) {
            self.announce(room).await?;
        }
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
        self.node.close_room(room);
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

    async fn room_ref(&self, room: RoomId) -> Result<RoomRef, StoreError> {
        let name = self
            .store
            .room(room)
            .await?
            .map(|row| row.name)
            .unwrap_or_else(|| room.short());
        Ok(RoomRef { id: room, name })
    }
}

/// Writes via a temporary file so a crash never leaves a truncated file behind.
pub(super) async fn write_file(path: &std::path::Path, data: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("part");
    tokio::fs::write(&tmp, data).await?;
    tokio::fs::rename(&tmp, path).await
}
