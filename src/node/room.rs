//! One open room: its space handle and the task that turns the space's stream into
//! [`NodeEvent`]s.
//!
//! The task is the single, ordered source of every event about the room. It waits for
//! admission and drains the stream in one `select!` loop, so the "we joined" snapshot can
//! never be overtaken by (or overtake) a later membership event, and every member list it
//! emits is read from the space's current state at the time it is emitted.

use std::sync::{Arc, OnceLock};

use futures::StreamExt;
use futures::future::OptionFuture;
use p2panda::SpaceEvent;
use p2panda::VerifyingKey;
use p2panda::processor::ProcessorStatus;
use p2panda::spaces::{PendingSpace, Space, SpaceSubscription};
use p2panda::streams::{ProcessedOperation, StreamEvent};
use p2panda_stream::spaces::SpacesResult;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::ids::{MemberId, RoomId};
use crate::model::Access;
use crate::node::{Ack, AckInner, NodeEvent, convert};
use crate::wire::Wire;

/// An open room: the space handle (set once we are a member) and its task.
pub(super) struct RoomSlot {
    pub space: Arc<OnceLock<Space<Wire>>>,
    task: JoinHandle<()>,
}

impl RoomSlot {
    /// A room we just created (and so are a member of).
    pub fn created(
        room: RoomId,
        me: VerifyingKey,
        space: Space<Wire>,
        subscription: SpaceSubscription<Wire>,
        events: UnboundedSender<NodeEvent>,
    ) -> Self {
        let cell = Arc::new(OnceLock::from(space));
        let task = tokio::spawn(run(room, me, None, subscription, cell.clone(), events));
        Self { space: cell, task }
    }

    /// A room we subscribed to; [`NodeEvent::Joined`] follows once we are (or are found to
    /// be) a member.
    pub fn subscribed(
        room: RoomId,
        me: VerifyingKey,
        pending: PendingSpace<Wire>,
        subscription: SpaceSubscription<Wire>,
        events: UnboundedSender<NodeEvent>,
    ) -> Self {
        let cell = Arc::new(OnceLock::new());
        let task = tokio::spawn(run(
            room,
            me,
            Some(pending),
            subscription,
            cell.clone(),
            events,
        ));
        Self { space: cell, task }
    }

    /// Stops the task and closes the space's stream. When this returns, the subscription and
    /// the publishing handle are gone, so the room can be opened again right away.
    pub async fn close(mut self) {
        self.task.abort();
        // Awaiting the aborted task means its future (holding the subscription and, while
        // joining, the pending handle) has been dropped.
        let _ = (&mut self.task).await;
        let cell = std::mem::replace(&mut self.space, Arc::new(OnceLock::new()));
        if let Some(space) = Arc::into_inner(cell).and_then(OnceLock::into_inner)
            && let Err(err) = space.close().await
        {
            debug!("closing space stream: {err}");
        }
    }
}

impl Drop for RoomSlot {
    /// Safety net when the node itself is dropped: [`Self::close`] is the orderly way.
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run(
    room: RoomId,
    me: VerifyingKey,
    pending: Option<PendingSpace<Wire>>,
    mut subscription: SpaceSubscription<Wire>,
    cell: Arc<OnceLock<Space<Wire>>>,
    events: UnboundedSender<NodeEvent>,
) {
    let mut joining = pending.map(|pending| Box::pin(pending.joined()));
    loop {
        tokio::select! {
            biased;
            Some(joined) = OptionFuture::from(joining.as_mut()), if joining.is_some() => {
                joining = None;
                match joined {
                    Ok(space) => {
                        let space = cell.get_or_init(|| space);
                        if let Some(members) = members(room, space).await {
                            let _ = events.send(NodeEvent::Members { room, members });
                        }
                        let _ = events.send(NodeEvent::Joined { room });
                    }
                    Err(err) => warn!(room = %room.short(), "waiting for admission failed: {err}"),
                }
            }
            event = subscription.next() => {
                let Some(event) = event else { break };
                let Some(event) = translate(room, me, event, cell.get()).await else {
                    continue;
                };
                if events.send(event).is_err() {
                    break;
                }
            }
        }
    }
    debug!(room = %room.short(), "room stream ended");
}

async fn translate(
    room: RoomId,
    me: VerifyingKey,
    event: StreamEvent<Wire>,
    space: Option<&Space<Wire>>,
) -> Option<NodeEvent> {
    match event {
        StreamEvent::Processed { operation, .. } => {
            if !is_decrypted_space_message(room, &operation) {
                // p2panda forwards the body of *any* plain operation on the space's topic, and
                // anyone who knows the room id can publish one. It is not a room message.
                warn!(room = %room.short(), author = %operation.author(),
                    "dropping an operation that is not an encrypted room message");
                if let Err(err) = operation.ack().await {
                    warn!(room = %room.short(), "ack failed: {err}");
                }
                return None;
            }
            Some(NodeEvent::Message {
                room,
                id: convert::message_from_hash(operation.id()),
                author: convert::member_from_key(operation.author()),
                sent_at_ms: operation.timestamp() / 1000,
                wire: operation.message().clone(),
                ack: Ack(AckInner::Room(Box::new(operation))),
            })
        }
        StreamEvent::Member(key) => Some(NodeEvent::KeyBundle {
            room,
            member: convert::member_from_key(key),
        }),
        StreamEvent::Space {
            inner: SpaceEvent::Ejected { .. },
            ..
        } => {
            // Only an ejection from the membership this subscription joined counts, and only
            // if it still holds: the removal may be replayed after we were re-admitted.
            let space = space?;
            let still_member = space
                .members()
                .await
                .is_ok_and(|members| members.iter().any(|(id, _)| *id == me));
            (!still_member).then_some(NodeEvent::Ejected { room })
        }
        StreamEvent::Space { .. } => {
            // The event's own member list may be older than one already emitted; read the
            // current state instead. Before we joined there is nothing to track.
            let members = members(room, space?).await?;
            Some(NodeEvent::Members { room, members })
        }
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

/// Whether `operation` is an application message the spaces processor decrypted for this
/// room, as opposed to a plain operation that only shares the room's topic.
fn is_decrypted_space_message(room: RoomId, operation: &ProcessedOperation<Wire>) -> bool {
    let event = operation.processed();
    if !event.header().extensions.is_space() {
        return false;
    }
    let ProcessorStatus::Completed(SpacesResult::Processed { events }) = &event.spaces else {
        return false;
    };
    let space = convert::space_from_room(room);
    events.iter().any(|event| {
        matches!(
            event,
            p2panda_spaces::Event::Application { space_id, operation_id, .. }
                if *space_id == space && *operation_id == operation.id()
        )
    })
}

/// The space's current members.
async fn members(room: RoomId, space: &Space<Wire>) -> Option<Vec<(MemberId, Access)>> {
    match space.members().await {
        Ok(members) => Some(
            members
                .into_iter()
                .map(|(id, level)| {
                    (
                        convert::member_from_key(id),
                        convert::access_from_level(level),
                    )
                })
                .collect(),
        ),
        Err(err) => {
            warn!(room = %room.short(), "reading members failed: {err}");
            None
        }
    }
}
