//! The p2panda boundary.
//!
//! Every p2panda type stays inside this module tree. The rest of atch talks to a [`Node`] in
//! terms of rooms, members and [`Wire`] messages, and receives [`NodeEvent`]s. Swapping or
//! upgrading the networking/encryption library should only touch this directory.
//!
//! Each open room has two background tasks (see `room.rs`): one drains the space's event
//! stream into the node's event channel, the other (only while joining) waits for admission.
//! The event channel is unbounded on purpose: p2panda only completes a local publish or a
//! membership change after the resulting operation went through its pipeline, whose output
//! must be drained; a bounded channel back-pressured by the daemon's event handler (which
//! itself admits members) could deadlock.

mod convert;
mod identity;
mod room;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use p2panda::node::AckPolicy;
use p2panda::spaces::Space;
use p2panda::streams::ProcessedOperation;
use p2panda::{AccessLevel, Hash, RelayUrl};
use p2panda_core::traits::Digest;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::ids::{MemberId, MessageId, RoomId};
use crate::model::Access;
use crate::wire::Wire;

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

/// Something that happened in an open room.
#[derive(Debug)]
pub enum NodeEvent {
    /// A decrypted application message (including our own, echoed back after publishing).
    /// It is re-delivered after a restart until [`Ack::ack`] is called.
    Message {
        room: RoomId,
        id: MessageId,
        author: MemberId,
        sent_at_ms: u64,
        wire: Wire,
        ack: Ack,
    },
    /// A node subscribed to the room and published its key bundle, i.e. it asks to join.
    /// Also emitted for existing members whose bundle is (re)processed.
    KeyBundle { room: RoomId, member: MemberId },
    /// We are a member now (emitted once per open, also for rooms joined earlier).
    Joined { room: RoomId },
    /// The full current member list after a membership change.
    Members {
        room: RoomId,
        members: Vec<(MemberId, Access)>,
    },
    /// We were removed from the room.
    Ejected { room: RoomId },
    /// A sync session with a peer finished successfully.
    Synced { room: RoomId, peer: MemberId },
}

/// Acknowledges a delivered message so p2panda will not replay it on the next start.
#[derive(Debug)]
pub struct Ack(Box<ProcessedOperation<Wire>>);

impl Ack {
    /// Call only after the message has been durably processed.
    pub async fn ack(self) -> Result<(), NodeError> {
        self.0
            .ack()
            .await
            .map_err(|err| NodeError::P2panda(err.to_string()))
    }
}

/// The running p2panda node and the rooms it has open.
pub struct Node {
    inner: p2panda::Node,
    rooms: Mutex<HashMap<RoomId, room::RoomSlot>>,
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
            rooms: Mutex::new(HashMap::new()),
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
        let cell = Arc::new(OnceLock::new());
        let _ = cell.set(space);
        let tasks = vec![room::spawn_drain(id, subscription, self.events.clone())];
        self.insert_slot(id, room::RoomSlot { space: cell, tasks });
        Ok(id)
    }

    /// Subscribes to a room (no-op if already open). If we are not a member yet this publishes
    /// our key bundle, which is how a join request reaches the room's managers; a
    /// [`NodeEvent::Joined`] follows once a manager admits us.
    pub async fn open_room(&self, id: RoomId) -> Result<(), NodeError> {
        if self.lock_rooms().contains_key(&id) {
            return Ok(());
        }
        let (pending, subscription) = self
            .inner
            .space::<Wire>(convert::space_from_room(id))
            .await
            .map_err(p2panda_err)?;
        let cell = Arc::new(OnceLock::new());
        let tasks = vec![
            room::spawn_drain(id, subscription, self.events.clone()),
            room::spawn_join(id, pending, cell.clone(), self.events.clone()),
        ];
        self.insert_slot(id, room::RoomSlot { space: cell, tasks });
        Ok(())
    }

    /// Stops syncing a room locally. p2panda has no "leave": other members keep us listed.
    pub fn close_room(&self, id: RoomId) {
        self.lock_rooms().remove(&id);
    }

    /// Encrypts and publishes a message; returns once it is stored locally (delivery to peers
    /// happens in the background, now or whenever they sync).
    pub async fn publish(&self, room: RoomId, wire: Wire) -> Result<MessageId, NodeError> {
        let space = self.space(room)?;
        let space = space.get().ok_or(NodeError::NotJoined(room))?;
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
        let space = self.space(room)?;
        let space = space.get().ok_or(NodeError::NotJoined(room))?;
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
        let space = self.space(room)?;
        let space = space.get().ok_or(NodeError::NotJoined(room))?;
        space.remove(key).await.map_err(|err| match err {
            p2panda::spaces::RemoveSpaceMemberError::Validation { err, .. } => {
                NodeError::NotPermitted(err.to_string())
            }
            other => p2panda_err(other),
        })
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

    fn space(&self, room: RoomId) -> Result<Arc<OnceLock<Space<Wire>>>, NodeError> {
        self.lock_rooms()
            .get(&room)
            .map(|slot| slot.space.clone())
            .ok_or(NodeError::NotOpen(room))
    }

    fn insert_slot(&self, id: RoomId, slot: room::RoomSlot) {
        self.lock_rooms().insert(id, slot);
    }

    fn lock_rooms(&self) -> std::sync::MutexGuard<'_, HashMap<RoomId, room::RoomSlot>> {
        // A poisoned lock only means another thread panicked mid-insert; the map is still valid.
        self.rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn parse_relay(relay: &str) -> Result<RelayUrl, NodeError> {
    relay
        .parse()
        .map_err(|_| NodeError::InvalidRelay(relay.to_owned()))
}

fn p2panda_err(err: impl std::fmt::Display) -> NodeError {
    NodeError::P2panda(err.to_string())
}
