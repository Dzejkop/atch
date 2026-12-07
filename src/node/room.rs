//! One open room: its topic stream's publisher and the task that turns the stream into
//! [`NodeEvent`]s.
//!
//! The node does not interpret room operations: it delivers every operation published on the
//! room's topic (ours included), in each author's log order, and leaves membership and
//! encryption to the daemon. It only drops operations that do not belong to this room's log
//! (p2panda's topic sync would ingest an operation of another topic that someone re-sends
//! here) and bodies that do not decode as a [`RoomOp`].

use futures::StreamExt;
use p2panda::operation::LogId;
use p2panda::streams::{ProcessedOperation, StreamEvent, StreamPublisher, StreamSubscription};
use p2panda::{Topic, VerifyingKey};
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::ids::RoomId;
use crate::node::{Ack, AckInner, NodeError, NodeEvent, Published, convert, p2panda_err};
use crate::wire::RoomOp;

/// An open room stream.
pub(super) struct RoomSlot {
    publisher: StreamPublisher<RoomOp>,
    task: JoinHandle<()>,
}

impl RoomSlot {
    pub async fn open(
        node: &p2panda::Node,
        room: RoomId,
        events: UnboundedSender<NodeEvent>,
    ) -> Result<Self, NodeError> {
        let topic = convert::room_topic(room);
        let (publisher, subscription) = node.stream::<RoomOp>(topic).await.map_err(p2panda_err)?;
        let task = tokio::spawn(drain(room, topic, subscription, events));
        Ok(Self { publisher, task })
    }

    /// Publishes an operation and waits until it is stored locally and went through the
    /// pipeline (delivery to peers happens in the background, now or whenever they sync).
    pub async fn publish(&self, op: RoomOp) -> Result<Published, NodeError> {
        let event = self
            .publisher
            .publish(op)
            .await
            .map_err(p2panda_err)?
            .await
            .map_err(p2panda_err)?;
        if let Some(reason) = event.failure_reason() {
            return Err(NodeError::P2panda(reason.to_string()));
        }
        Ok(Published {
            seq: u64::from(event.header().seq_num),
        })
    }

    /// Stops the task and closes the stream. When this returns, the subscription and the
    /// publishing handle are gone, so the room can be opened again right away.
    pub async fn close(mut self) {
        self.task.abort();
        // Awaiting the aborted task means its future (holding the subscription) was dropped.
        let _ = (&mut self.task).await;
        if let Err(err) = self.publisher.clone().close().await {
            debug!("closing room stream: {err}");
        }
    }
}

impl Drop for RoomSlot {
    /// Safety net when the node itself is dropped: [`Self::close`] is the orderly way.
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn drain(
    room: RoomId,
    topic: Topic,
    mut subscription: StreamSubscription<RoomOp>,
    events: UnboundedSender<NodeEvent>,
) {
    let log = LogId::from_topic(topic);
    while let Some(event) = subscription.next().await {
        let event = match event {
            StreamEvent::Processed { operation, .. } => {
                if operation.processed().header().extensions.log_id() != log {
                    warn!(room = %room.short(), author = %operation.author(),
                        "dropping an operation of another log re-sent on this room's topic");
                    ack_quietly(room, &operation).await;
                    continue;
                }
                operation_event(room, operation)
            }
            StreamEvent::SyncEnded {
                remote_node_id,
                error: None,
                ..
            } => NodeEvent::Synced {
                room,
                peer: convert::member_from_key(remote_node_id),
            },
            StreamEvent::DecodeFailed { error, .. } => {
                warn!(room = %room.short(), "undecodable room operation: {error}");
                continue;
            }
            StreamEvent::ProcessingFailed { error, .. } => {
                warn!(room = %room.short(), "operation failed processing: {error}");
                continue;
            }
            StreamEvent::ReplayFailed { error } => {
                warn!(room = %room.short(), "replay failed: {error}");
                continue;
            }
            StreamEvent::AckFailed { error, .. } => {
                warn!(room = %room.short(), "ack failed: {error}");
                continue;
            }
            _ => continue,
        };
        if events.send(event).is_err() {
            break;
        }
    }
    debug!(room = %room.short(), "room stream ended");
}

fn operation_event(room: RoomId, operation: ProcessedOperation<RoomOp>) -> NodeEvent {
    let author: VerifyingKey = operation.author();
    NodeEvent::Operation {
        room,
        author: convert::member_from_key(author),
        seq: u64::from(operation.processed().header().seq_num),
        sent_at_ms: operation.timestamp() / 1000,
        op: operation.message().clone(),
        ack: Ack(AckInner::Room(Box::new(operation))),
    }
}

async fn ack_quietly(room: RoomId, operation: &ProcessedOperation<RoomOp>) {
    if let Err(err) = operation.ack().await {
        warn!(room = %room.short(), "ack failed: {err}");
    }
}
