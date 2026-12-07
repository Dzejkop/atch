//! Background tasks of one open room.

use std::sync::{Arc, OnceLock};

use futures::StreamExt;
use p2panda::SpaceEvent;
use p2panda::spaces::{PendingSpace, Space, SpaceSubscription};
use p2panda::streams::StreamEvent;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::ids::RoomId;
use crate::node::{Ack, NodeEvent, convert};
use crate::wire::Wire;

/// An open room: the space handle (set once we are a member) and its tasks.
pub(super) struct RoomSlot {
    pub space: Arc<OnceLock<Space<Wire>>>,
    pub tasks: Vec<JoinHandle<()>>,
}

impl Drop for RoomSlot {
    /// Closing a room (or dropping the node) stops its tasks, which drops the subscription and
    /// with it p2panda's sync sessions for the room.
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Forwards the space's stream as [`NodeEvent`]s until the stream or the receiver ends.
pub(super) fn spawn_drain(
    room: RoomId,
    mut subscription: SpaceSubscription<Wire>,
    events: UnboundedSender<NodeEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(event) = subscription.next().await {
            let Some(event) = translate(room, event) else {
                continue;
            };
            if events.send(event).is_err() {
                break;
            }
        }
        debug!(room = %room.short(), "room stream ended");
    })
}

/// Waits until we are admitted, then publishes the space handle and announces the join.
pub(super) fn spawn_join(
    room: RoomId,
    pending: PendingSpace<Wire>,
    cell: Arc<OnceLock<Space<Wire>>>,
    events: UnboundedSender<NodeEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let space = match pending.joined().await {
            Ok(space) => space,
            Err(err) => {
                warn!(room = %room.short(), "waiting for admission failed: {err}");
                return;
            }
        };
        let members = space.members().await;
        let _ = cell.set(space);
        match members {
            Ok(members) => {
                let members = members
                    .into_iter()
                    .map(|(id, level)| {
                        (
                            convert::member_from_key(id),
                            convert::access_from_level(level),
                        )
                    })
                    .collect();
                let _ = events.send(NodeEvent::Members { room, members });
            }
            Err(err) => warn!(room = %room.short(), "reading members failed: {err}"),
        }
        let _ = events.send(NodeEvent::Joined { room });
    })
}

fn translate(room: RoomId, event: StreamEvent<Wire>) -> Option<NodeEvent> {
    match event {
        StreamEvent::Processed { operation, .. } => Some(NodeEvent::Message {
            room,
            id: convert::message_from_hash(operation.id()),
            author: convert::member_from_key(operation.author()),
            sent_at_ms: operation.timestamp() / 1000,
            wire: operation.message().clone(),
            ack: Ack(Box::new(operation)),
        }),
        StreamEvent::Member(key) => Some(NodeEvent::KeyBundle {
            room,
            member: convert::member_from_key(key),
        }),
        StreamEvent::Space {
            inner: SpaceEvent::Ejected { .. },
            ..
        } => Some(NodeEvent::Ejected { room }),
        StreamEvent::Space { members, .. } => Some(NodeEvent::Members {
            room,
            members: members
                .into_iter()
                .map(|(id, level)| {
                    (
                        convert::member_from_key(id),
                        convert::access_from_level(level),
                    )
                })
                .collect(),
        }),
        StreamEvent::SyncEnded {
            remote_node_id,
            error: None,
            ..
        } => Some(NodeEvent::Synced {
            room,
            peer: convert::member_from_key(remote_node_id),
        }),
        StreamEvent::DecodeFailed { error, .. } => {
            warn!(room = %room.short(), "undecodable message: {error}");
            None
        }
        StreamEvent::ProcessingFailed { error, .. } => {
            warn!(room = %room.short(), "operation failed processing: {error}");
            None
        }
        StreamEvent::ReplayFailed { error } => {
            warn!(room = %room.short(), "replay failed: {error}");
            None
        }
        StreamEvent::AckFailed { error, .. } => {
            warn!(room = %room.short(), "ack failed: {error}");
            None
        }
        _ => None,
    }
}
