//! The p2panda boundary: a plain transport.
//!
//! Every p2panda type stays inside this module tree. A room is one p2panda topic stream (topic
//! derived from the room id) carrying opaque [`RoomOp`]s; the node knows nothing about
//! membership or encryption. It delivers every operation of an open room, ours and others', with
//! author, log sequence number and timestamp, in each author's log order, at least once, until
//! the daemon acknowledges it. Swapping or upgrading the networking library should only touch
//! this directory.
//!
//! **Who may sync a room.** The node runs p2panda's sync block list in restrictive mode: a log
//! sync session on a room's topic, incoming or outgoing, is refused unless the daemon allowed
//! the other node for that room ([`Node::allow`]). That is checked once, right after the topic
//! handshake of each session, and covers everything p2panda exchanges about a room (the initial
//! sync and the live mode after it; gossip only finds peers, it carries no operations). Anyone
//! else who knows the room id can neither fetch the room's logs from us nor get operations into
//! our store. It is a filter by *peer*, not by author: an allowed peer's node can still hand us
//! other authors' logs of the room (whatever it accepted itself), and p2panda stores them before
//! the daemon sees them, since it has no hook to refuse an operation by author. Allowing is
//! permanent for the node's lifetime and never revoked; a session in progress is not cut when
//! the daemon's view changes.
//!
//! Knock topics are the exception, since an inviter cannot know a joiner in advance: knocks go
//! over ephemeral gossip, which the block list does not cover (see `knock.rs`).
//!
//! Each open room has one background task (see `room.rs`) that drains its stream into the node's
//! event channel; each open knock topic (see `knock.rs`) has one too. Opening and closing a room
//! or knock topic is serialized per key (see `slots.rs`), and closing waits until p2panda's
//! stream is gone.
//!
//! The event channel is unbounded on purpose: p2panda only completes a local publish after the
//! resulting operation went through its pipeline, whose output must be drained; a bounded
//! channel back-pressured by the daemon's event handler (which itself publishes) could deadlock.

mod convert;
mod key;
mod knock;
mod room;
mod slots;

use p2panda::node::AckPolicy;
use p2panda::streams::ProcessedOperation;
use p2panda::{Hash, RelayUrl};
use thiserror::Error;
use tokio::sync::mpsc;

use crate::ids::{InviteId, MemberId, RoomId};
use crate::wire::{MemberKeys, RoomOp};
use knock::{KnockSlot, Role};
use room::RoomSlot;
use slots::Slots;

pub use key::{NodeKey, verify};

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
    #[error("p2panda error: {0}")]
    P2panda(String),
}

/// Something that happened in an open room or on a knock topic.
#[derive(Debug)]
pub enum NodeEvent {
    /// An operation in a room's log (including our own). Operations of one author arrive in
    /// log order (`seq`), possibly more than once, and are re-delivered after a restart until
    /// [`Ack::ack`] is called.
    Operation {
        room: RoomId,
        author: MemberId,
        /// Position in the author's log of this room, counting from 0.
        seq: u64,
        /// The author's clock.
        sent_at_ms: u64,
        op: RoomOp,
        ack: Ack,
    },
    /// `member` knocked on one of our invites (signed by them), naming `room` and its keys.
    /// A joiner repeats its knock while it waits, so the same knock arrives again and again.
    Knock {
        invite: InviteId,
        member: MemberId,
        room: RoomId,
        keys: MemberKeys,
        /// The knocker's clock when it started asking (the same in all repeats of one request).
        asked_at_ms: u64,
    },
    /// A sync session with a peer finished successfully.
    Synced { room: RoomId, peer: MemberId },
}

/// Acknowledges a delivered operation so p2panda will not replay it on the next start.
///
/// p2panda's acknowledgement is a per-author, per-log high-water mark: acking an operation also
/// stops the replay of every earlier operation of the same author in that log.
#[derive(Debug)]
pub struct Ack(Box<ProcessedOperation<RoomOp>>);

impl Ack {
    /// Call only after the operation (and everything before it) has been durably processed.
    pub async fn ack(self) -> Result<(), NodeError> {
        self.0.ack().await.map_err(p2panda_err)
    }
}

/// Where a published operation landed in our log of the room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Published {
    pub seq: u64,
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
        key: &NodeKey,
        db_path: &std::path::Path,
        config: &NetworkConfig,
    ) -> Result<(Self, mpsc::UnboundedReceiver<NodeEvent>), NodeError> {
        let mut builder = p2panda::builder()
            .credentials(key.credentials())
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
        // Nobody syncs anything with us unless allowed (see the module docs).
        inner.sync_block_list().restrictive().await;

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

    /// Subscribes to a room's topic (no-op if already open). Unacknowledged operations are
    /// replayed first, then everything new arrives as peers sync.
    pub async fn open_room(&self, id: RoomId) -> Result<(), NodeError> {
        let mut slot = self.rooms.write(id).await;
        if slot.is_none() {
            *slot = Some(RoomSlot::open(&self.inner, id, self.events.clone()).await?);
        }
        Ok(())
    }

    /// Lets `peers` sync `room` with us from now on (see the module docs); everyone not allowed
    /// is refused. Takes effect for sync sessions that start afterwards: a refused peer that
    /// initiated the session retries on its own (every few seconds while it keeps us as a sync
    /// peer), but a session *we* refused to start is not retried until gossip offers the peer
    /// again.
    pub async fn allow(&self, room: RoomId, peers: &[MemberId]) -> Result<(), NodeError> {
        let topic = convert::room_topic(room);
        for peer in peers {
            let key = convert::key_from_member(*peer)?;
            self.inner.sync_block_list().allow_topic(key, topic).await;
        }
        Ok(())
    }

    /// Stops syncing a room (no-op if not open). Returns once the subscription is gone.
    pub async fn close_room(&self, id: RoomId) {
        let mut slot = self.rooms.write(id).await;
        if let Some(room) = slot.take() {
            room.close().await;
        }
    }

    /// Appends an operation to our log of `room`; returns once it is stored locally (delivery
    /// to peers happens in the background, now or whenever they sync). It is also delivered
    /// back as a [`NodeEvent::Operation`].
    pub async fn publish(&self, room: RoomId, op: RoomOp) -> Result<Published, NodeError> {
        let slot = self.rooms.read(room).await;
        slot.as_ref()
            .ok_or(NodeError::NotOpen(room))?
            .publish(op)
            .await
    }

    /// Starts listening for knocks on one of our invites (no-op if already listening).
    pub async fn listen_for_knocks(&self, invite: InviteId) -> Result<(), NodeError> {
        let mut slot = self.knocks.write(invite).await;
        if slot.is_none() {
            *slot = Some(KnockSlot::listen(&self.inner, invite, self.events.clone()).await?);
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

    /// Knocks on `invite`, asking to be admitted to `room` with `keys`: publishes a signed
    /// knock, again and again so it reaches the inviter whenever both are online, until
    /// [`Self::stop_knocking`]. A new request replaces whatever we did on that topic before.
    pub async fn knock(
        &self,
        invite: InviteId,
        room: RoomId,
        keys: MemberKeys,
    ) -> Result<(), NodeError> {
        let mut slot = self.knocks.write(invite).await;
        if let Some(previous) = slot.take() {
            previous.close().await;
        }
        *slot = Some(KnockSlot::knock(&self.inner, invite, room, keys).await?);
        Ok(())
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
