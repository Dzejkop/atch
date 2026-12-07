//! The p2panda boundary.
//!
//! Every p2panda type stays inside this module tree. The rest of atch talks to a [`Node`] in
//! terms of rooms, members, invites and [`Wire`] messages, and receives [`NodeEvent`]s.
//! Swapping or upgrading the networking/encryption library should only touch this directory.
//!
//! Each open room has one background task (see `room.rs`) that waits for admission and drains
//! the space's event stream into the node's event channel; each open knock topic (see
//! `knock.rs`) has one that drains its stream. Opening and closing a room or knock topic is
//! serialized per key (see `slots.rs`), and closing waits until p2panda's stream is gone.
//!
//! The event channel is unbounded on purpose: p2panda only completes a local publish or a
//! membership change after the resulting operation went through its pipeline, whose output
//! must be drained; a bounded channel back-pressured by the daemon's event handler (which
//! itself admits members) could deadlock.

mod convert;
mod identity;
mod knock;
mod room;
mod slots;

use p2panda::node::AckPolicy;
use p2panda::spaces::Space;
use p2panda::streams::ProcessedOperation;
use p2panda::{AccessLevel, Hash, RelayUrl};
use p2panda_core::traits::Digest;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::ids::{InviteId, MemberId, MessageId, RoomId};
use crate::model::Access;
use crate::wire::{Knock, Wire};
use knock::{KnockSlot, Role};
use room::RoomSlot;
use slots::Slots;

pub use identity::{Identity, IdentityError};

/// How the node reaches other nodes.
#[derive(Clone, Debug)]
pub struct NetworkConfig {
    /// Nodes only talk to nodes with the same network name (hashed into p2panda's network id).
    pub network: String,
    /// iroh relay URLs; empty disables relaying (LAN/mDNS only).
    pub relays: Vec<String>,
    /// Advertise and discover peers on the local network via mDNS.
    pub mdns: bool,
}

/// Failures at the p2panda boundary. Library errors are flattened to strings so their
/// (large, generic) types do not leak into the rest of atch.
#[derive(Debug, Error)]
pub enum NodeError {
    #[error("failed to start p2panda node: {0}")]
    Spawn(String),
    #[error("invalid relay URL `{0}`")]
    InvalidRelay(String),
    #[error("`{0}` is not a valid member id")]
    InvalidMember(MemberId),
    #[error("room {0} is not open on this node")]
    NotOpen(RoomId),
    #[error("not yet admitted to room {0}")]
    NotJoined(RoomId),
    #[error("not permitted: {0}")]
    NotPermitted(String),
    #[error("p2panda error: {0}")]
    P2panda(String),
}

/// Something that happened in an open room or on a knock topic.
#[derive(Debug)]
pub enum NodeEvent {
    /// A decrypted application message of the room (including our own, echoed back after
    /// publishing). It is re-delivered after a restart until [`Ack::ack`] is called.
    Message {
        room: RoomId,
        id: MessageId,
        author: MemberId,
        sent_at_ms: u64,
        wire: Wire,
        ack: Ack,
    },
    /// A node subscribed to the room and published its key bundle, i.e. it may be added now.
    /// Also emitted for existing members whose bundle is (re)processed.
    KeyBundle { room: RoomId, member: MemberId },
    /// `member` knocked on one of our invites (signed by them), naming `room`. Re-delivered
    /// after a restart until acknowledged.
    Knock {
        invite: InviteId,
        member: MemberId,
        room: RoomId,
        ack: Ack,
    },
    /// We are a member now (emitted once per open, also for rooms joined earlier).
    Joined { room: RoomId },
    /// The full current member list, read when the event was emitted. Only emitted while we
    /// are a member.
    Members {
        room: RoomId,
        members: Vec<(MemberId, Access)>,
    },
    /// We were removed from the room (checked against the current membership).
    Ejected { room: RoomId },
    /// A sync session with a peer finished successfully.
    Synced { room: RoomId, peer: MemberId },
}

/// Acknowledges a delivered operation so p2panda will not replay it on the next start.
///
/// p2panda's acknowledgement is a per-author, per-log high-water mark: acking an operation also
/// stops the replay of every earlier operation of the same author in that log.
#[derive(Debug)]
pub struct Ack(AckInner);

#[derive(Debug)]
enum AckInner {
    Room(Box<ProcessedOperation<Wire>>),
    Knock(Box<ProcessedOperation<Knock>>),
}

impl Ack {
    /// Call only after the operation (and everything before it) has been durably processed.
    pub async fn ack(self) -> Result<(), NodeError> {
        match self.0 {
            AckInner::Room(operation) => operation.ack().await,
            AckInner::Knock(operation) => operation.ack().await,
        }
        .map_err(p2panda_err)
    }
}

/// The running p2panda node and the rooms and knock topics it has open.
pub struct Node {
    inner: p2panda::Node,
    rooms: Slots<RoomId, RoomSlot>,
    knocks: Slots<InviteId, KnockSlot>,
    events: mpsc::UnboundedSender<NodeEvent>,
}

impl Node {
    /// Starts the node with explicit acknowledgements and a persistent store at `db_path`.
    pub async fn spawn(
        identity: &Identity,
        db_path: &std::path::Path,
        config: &NetworkConfig,
    ) -> Result<(Self, mpsc::UnboundedReceiver<NodeEvent>), NodeError> {
        let mut builder = p2panda::builder()
            .credentials(identity.credentials())
            .database_url(&format!("sqlite://{}?mode=rwc", db_path.display()))
            .ack_policy(AckPolicy::Explicit)
            .network_id(*Hash::digest(config.network.as_bytes()).as_bytes());
        for relay in &config.relays {
            builder = builder.relay_url(parse_relay(relay)?);
        }
        if !config.mdns {
            builder = builder.mdns_mode(p2panda::network::MdnsDiscoveryMode::Disabled);
        }
        let inner = builder
            .spawn()
            .await
            .map_err(|err| NodeError::Spawn(err.to_string()))?;

        let (events, events_rx) = mpsc::unbounded_channel();
        let node = Self {
            inner,
            rooms: Slots::new(),
            knocks: Slots::new(),
            events,
        };
        Ok((node, events_rx))
    }

    /// Our member id.
    pub fn id(&self) -> MemberId {
        convert::member_from_key(self.inner.id())
    }

    /// Creates a new room with us as its only (managing) member and opens it.
    pub async fn create_room(&self) -> Result<RoomId, NodeError> {
        let (space, subscription) = self
            .inner
            .create_space::<Wire>()
            .await
            .map_err(p2panda_err)?;
        let id = convert::room_from_space(space.id());
        let mut slot = self.rooms.write(id).await;
        *slot = Some(RoomSlot::created(
            id,
            self.inner.id(),
            space,
            subscription,
            self.events.clone(),
        ));
        Ok(id)
    }

    /// Subscribes to a room (no-op if already open). If we are not a member yet this publishes
    /// our key bundle, which a manager needs before it can add us; a [`NodeEvent::Joined`]
    /// follows once we are a member.
    pub async fn open_room(&self, id: RoomId) -> Result<(), NodeError> {
        let mut slot = self.rooms.write(id).await;
        if slot.is_some() {
            return Ok(());
        }
        let (pending, subscription) = self
            .inner
            .space::<Wire>(convert::space_from_room(id))
            .await
            .map_err(p2panda_err)?;
        *slot = Some(RoomSlot::subscribed(
            id,
            self.inner.id(),
            pending,
            subscription,
            self.events.clone(),
        ));
        Ok(())
    }

    /// Stops syncing a room locally (no-op if not open). p2panda has no "leave": other members
    /// keep us listed. Returns once the subscription is gone.
    pub async fn close_room(&self, id: RoomId) {
        let mut slot = self.rooms.write(id).await;
        if let Some(room) = slot.take() {
            room.close().await;
        }
    }

    /// Encrypts and publishes a message; returns once it is stored locally (delivery to peers
    /// happens in the background, now or whenever they sync).
    pub async fn publish(&self, room: RoomId, wire: Wire) -> Result<MessageId, NodeError> {
        let slot = self.rooms.read(room).await;
        let space = joined_space(room, slot.as_ref())?;
        let processing = space.publish(wire).await.map_err(|err| match err {
            p2panda::spaces::PublishSpaceError::Validation { err, .. } => {
                NodeError::NotPermitted(err.to_string())
            }
            other => p2panda_err(other),
        })?;
        let event = processing
            .processed
            .await
            .map_err(p2panda_err)?
            .ok_or_else(|| NodeError::P2panda("published operation was not processed".into()))?;
        if let Some(reason) = event.failure_reason() {
            return Err(NodeError::P2panda(reason.to_string()));
        }
        Ok(convert::message_from_hash(event.hash()))
    }

    /// Admits a member with write access. Requires manage access.
    pub async fn add_member(&self, room: RoomId, member: MemberId) -> Result<(), NodeError> {
        let key = convert::key_from_member(member)?;
        let slot = self.rooms.read(room).await;
        let space = joined_space(room, slot.as_ref())?;
        space
            .add(key, AccessLevel::Write)
            .await
            .map_err(|err| match err {
                p2panda::spaces::AddSpaceMemberError::Validation { err, .. } => {
                    NodeError::NotPermitted(err.to_string())
                }
                other => p2panda_err(other),
            })
    }

    /// Removes a member; p2panda rotates the room key so they cannot read later messages.
    pub async fn remove_member(&self, room: RoomId, member: MemberId) -> Result<(), NodeError> {
        let key = convert::key_from_member(member)?;
        let slot = self.rooms.read(room).await;
        let space = joined_space(room, slot.as_ref())?;
        space.remove(key).await.map_err(|err| match err {
            p2panda::spaces::RemoveSpaceMemberError::Validation { err, .. } => {
                NodeError::NotPermitted(err.to_string())
            }
            other => p2panda_err(other),
        })
    }

    /// Starts listening for knocks on one of our invites (no-op if already listening).
    pub async fn listen_for_knocks(&self, invite: InviteId) -> Result<(), NodeError> {
        let mut slot = self.knocks.write(invite).await;
        if slot.is_none() {
            *slot = Some(
                KnockSlot::open(&self.inner, invite, Role::Listen, self.events.clone()).await?,
            );
        }
        Ok(())
    }

    /// Stops listening for knocks on `invite` (no-op if not listening).
    pub async fn stop_listening(&self, invite: InviteId) {
        self.close_knock_topic(invite, Role::Listen).await;
    }

    /// The invites we currently listen for knocks on.
    pub async fn listening(&self) -> Vec<InviteId> {
        self.knocks
            .open_keys(|slot| slot.role == Role::Listen)
            .await
    }

    /// Knocks on `invite`, asking to be admitted to `room`: publishes a signed knock and keeps
    /// the topic open so it reaches the inviter (until [`Self::stop_knocking`]).
    pub async fn knock(&self, invite: InviteId, room: RoomId) -> Result<(), NodeError> {
        let mut slot = self.knocks.write(invite).await;
        if slot.is_none() {
            *slot =
                Some(KnockSlot::open(&self.inner, invite, Role::Knock, self.events.clone()).await?);
        }
        match slot.as_ref() {
            Some(knock) => knock.knock(room).await,
            None => Err(NodeError::P2panda("knock topic did not open".into())),
        }
    }

    /// Stops knocking on `invite` (no-op if not knocking).
    pub async fn stop_knocking(&self, invite: InviteId) {
        self.close_knock_topic(invite, Role::Knock).await;
    }

    /// Adds peers to the address book as discovery bootstraps (reachable via `relay`).
    pub async fn add_bootstraps(&self, peers: &[MemberId], relay: &str) -> Result<(), NodeError> {
        let relay = parse_relay(relay)?;
        for peer in peers {
            let key = convert::key_from_member(*peer)?;
            if key == self.inner.id() {
                continue;
            }
            self.inner
                .insert_bootstrap(key, relay.clone())
                .await
                .map_err(p2panda_err)?;
        }
        Ok(())
    }

    async fn close_knock_topic(&self, invite: InviteId, role: Role) {
        let mut slot = self.knocks.write(invite).await;
        if slot.as_ref().is_some_and(|knock| knock.role == role)
            && let Some(knock) = slot.take()
        {
            knock.close().await;
        }
    }
}

fn joined_space(room: RoomId, slot: Option<&RoomSlot>) -> Result<&Space<Wire>, NodeError> {
    slot.ok_or(NodeError::NotOpen(room))?
        .space
        .get()
        .ok_or(NodeError::NotJoined(room))
}

fn parse_relay(relay: &str) -> Result<RelayUrl, NodeError> {
    relay
        .parse()
        .map_err(|_| NodeError::InvalidRelay(relay.to_owned()))
}

fn p2panda_err(err: impl std::fmt::Display) -> NodeError {
    NodeError::P2panda(err.to_string())
}

#[cfg(test)]
mod tests;
