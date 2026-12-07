//! Knock streams: plain (signed, unencrypted) p2panda topic streams on an invite's knock topic.
//! A knock carries the joiner's public encryption keys, so its signature binds them to the
//! joiner's member id.
//!
//! An inviter *listens* on the topics of its live invites and forwards every knock as a
//! [`NodeEvent::Knock`]; p2panda's discovery only brings together nodes that know a topic, and
//! the topic is derived from the invite's secret, so knocks come from code holders. A joiner
//! *knocks*: it publishes one [`Knock`] and keeps the stream open so the knock is synced to the
//! inviter whenever both are online; it ignores what others publish there.

use futures::StreamExt;
use p2panda::operation::LogId;
use p2panda::streams::{StreamEvent, StreamPublisher, StreamSubscription};
use serde_bytes::ByteArray;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::ids::{InviteId, RoomId};
use crate::node::{Ack, AckInner, NodeError, NodeEvent, convert, p2panda_err};
use crate::wire::{Knock, MemberKeys};

/// What we do on a knock topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    /// We minted the invite and admit knockers.
    Listen,
    /// We hold the code and ask to be admitted.
    Knock,
}

/// An open knock topic stream.
pub(super) struct KnockSlot {
    pub role: Role,
    publisher: StreamPublisher<Knock>,
    task: JoinHandle<()>,
}

impl KnockSlot {
    pub async fn open(
        node: &p2panda::Node,
        invite: InviteId,
        role: Role,
        events: UnboundedSender<NodeEvent>,
    ) -> Result<Self, NodeError> {
        let (publisher, subscription) = node
            .stream::<Knock>(convert::knock_topic(invite))
            .await
            .map_err(p2panda_err)?;
        let task = tokio::spawn(drain(invite, role, subscription, events));
        Ok(Self {
            role,
            publisher,
            task,
        })
    }

    /// Publishes a knock for `room` with our `keys` and waits until it is stored locally (it
    /// reaches the inviter whenever the two nodes sync this topic).
    pub async fn knock(&self, room: RoomId, keys: MemberKeys) -> Result<(), NodeError> {
        let knock = Knock {
            room: ByteArray::new(*room.as_bytes()),
            keys,
        };
        let event = self
            .publisher
            .publish(knock)
            .await
            .map_err(p2panda_err)?
            .await
            .map_err(p2panda_err)?;
        match event.failure_reason() {
            Some(reason) => Err(NodeError::P2panda(reason.to_string())),
            None => Ok(()),
        }
    }

    /// Stops the stream; when this returns the topic can be opened again.
    pub async fn close(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
        if let Err(err) = self.publisher.close().await {
            debug!("closing knock stream: {err}");
        }
    }
}

async fn drain(
    invite: InviteId,
    role: Role,
    mut subscription: StreamSubscription<Knock>,
    events: UnboundedSender<NodeEvent>,
) {
    let log = LogId::from_topic(convert::knock_topic(invite));
    while let Some(event) = subscription.next().await {
        match event {
            StreamEvent::Processed { operation, .. } => {
                let ours = operation.processed().header().extensions.log_id() == log;
                if role == Role::Listen && ours {
                    let knock = operation.message();
                    let event = NodeEvent::Knock {
                        invite,
                        member: convert::member_from_key(operation.author()),
                        room: RoomId::from_bytes(knock.room.into_array()),
                        keys: knock.keys,
                        sent_at_ms: operation.timestamp() / 1000,
                        ack: Ack(AckInner::Knock(Box::new(operation))),
                    };
                    if events.send(event).is_err() {
                        break;
                    }
                } else if let Err(err) = operation.ack().await {
                    // Our own knock, a fellow joiner's, or one re-sent from another topic: nothing
                    // to do with it.
                    warn!(invite = %invite.short(), "ack failed: {err}");
                }
            }
            StreamEvent::DecodeFailed { error, .. } => {
                warn!(invite = %invite.short(), "undecodable knock: {error}");
            }
            StreamEvent::ProcessingFailed { error, .. } => {
                warn!(invite = %invite.short(), "knock failed processing: {error}");
            }
            _ => {}
        }
    }
    debug!(invite = %invite.short(), "knock stream ended");
}
