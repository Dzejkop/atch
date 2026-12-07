//! Knocks: signed, unencrypted, *ephemeral* messages on an invite's knock topic. A knock
//! carries the joiner's public encryption keys, so its signature binds them to the joiner's
//! member id.
//!
//! Knocks go over p2panda's ephemeral (gossip) streams, not over a synced log: the node refuses
//! log sync with anyone it was not told about (see the module docs of [`crate::node`]), and the
//! inviter cannot know a joiner before it knocks. Gossip is not subject to that rule, and nothing
//! sent on it is stored. So a knock reaches the inviter only while both are online: the joiner
//! *knocks* by publishing the same [`Knock`] again every [`KNOCK_INTERVAL`] until it stops
//! (admitted, gave up, or shut down; it knocks again on the next start while still joining). An
//! inviter *listens* on the topics of its live invites and forwards every knock as a
//! [`NodeEvent::Knock`], repeats included; [`Knock::asked_at_ms`] tells repeats of one request
//! apart from a new one. p2panda's discovery only brings together nodes that know a topic, and
//! the topic is derived from the invite's secret, so knocks come from code holders.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use p2panda::streams::{EphemeralStreamPublisher, EphemeralStreamSubscription};
use serde_bytes::ByteArray;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::ids::{InviteId, RoomId};
use crate::node::{NodeError, NodeEvent, convert, p2panda_err};
use crate::wire::{Knock, MemberKeys};

/// How often a joiner repeats its knock.
const KNOCK_INTERVAL: Duration = Duration::from_secs(1);

/// How often a listener polls its subscription even if it was not woken: p2panda 0.8.2's
/// ephemeral subscription returns `Pending` without arranging a wake-up when it drops an invalid
/// message, so one garbage message would otherwise stall it until the next valid one.
const LISTEN_POLL: Duration = Duration::from_secs(1);

/// What we do on a knock topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    /// We minted the invite and admit knockers.
    Listen,
    /// We hold the code and ask to be admitted.
    Knock,
}

/// An open knock topic: one task owning its ephemeral stream.
pub(super) struct KnockSlot {
    pub role: Role,
    task: JoinHandle<()>,
}

impl KnockSlot {
    /// Listens for knocks on `invite`.
    pub async fn listen(
        node: &p2panda::Node,
        invite: InviteId,
        events: UnboundedSender<NodeEvent>,
    ) -> Result<Self, NodeError> {
        let (publisher, subscription) = stream(node, invite).await?;
        let task = tokio::spawn(listen(invite, publisher, subscription, events));
        Ok(Self {
            role: Role::Listen,
            task,
        })
    }

    /// Knocks on `invite`, asking to be admitted to `room` with `keys`, until closed.
    pub async fn knock(
        node: &p2panda::Node,
        invite: InviteId,
        room: RoomId,
        keys: MemberKeys,
    ) -> Result<Self, NodeError> {
        let (publisher, subscription) = stream(node, invite).await?;
        let knock = Knock {
            room: ByteArray::new(*room.as_bytes()),
            keys,
            asked_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_millis() as u64),
        };
        let task = tokio::spawn(knock_repeatedly(invite, knock, publisher, subscription));
        Ok(Self {
            role: Role::Knock,
            task,
        })
    }

    /// Stops the task; when this returns its stream is gone and the topic can be opened again.
    pub async fn close(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for KnockSlot {
    /// Safety net when the node itself is dropped: [`Self::close`] is the orderly way.
    fn drop(&mut self) {
        self.task.abort();
    }
}

type KnockStream = (
    EphemeralStreamPublisher<Knock>,
    EphemeralStreamSubscription<Knock>,
);

async fn stream(node: &p2panda::Node, invite: InviteId) -> Result<KnockStream, NodeError> {
    node.ephemeral_stream::<Knock>(convert::knock_topic(invite))
        .await
        .map_err(p2panda_err)
}

async fn listen(
    invite: InviteId,
    // Held so the gossip topic stays joined.
    _publisher: EphemeralStreamPublisher<Knock>,
    mut subscription: EphemeralStreamSubscription<Knock>,
    events: UnboundedSender<NodeEvent>,
) {
    let mut poll = tokio::time::interval(LISTEN_POLL);
    loop {
        let message = tokio::select! {
            message = subscription.next() => message,
            _ = poll.tick() => continue,
        };
        let Some(message) = message else { break };
        let knock = message.body();
        let event = NodeEvent::Knock {
            invite,
            member: convert::member_from_key(message.author()),
            room: RoomId::from_bytes(knock.room.into_array()),
            keys: knock.keys,
            asked_at_ms: knock.asked_at_ms,
        };
        if events.send(event).is_err() {
            break;
        }
    }
    debug!(invite = %invite.short(), "knock stream ended");
}

async fn knock_repeatedly(
    invite: InviteId,
    knock: Knock,
    publisher: EphemeralStreamPublisher<Knock>,
    // Held so the gossip topic stays joined; others' knocks are of no interest.
    mut subscription: EphemeralStreamSubscription<Knock>,
) {
    let mut repeat = tokio::time::interval(KNOCK_INTERVAL);
    loop {
        tokio::select! {
            _ = repeat.tick() => {
                if let Err(err) = publisher.publish(knock.clone()).await {
                    warn!(invite = %invite.short(), "cannot knock: {err}");
                }
            }
            message = subscription.next() => if message.is_none() { break },
        }
    }
    debug!(invite = %invite.short(), "knock stream ended");
}
