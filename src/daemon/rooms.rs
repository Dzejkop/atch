//! Room messaging over one iroh-gossip topic per room.
//!
//! A room id is a 32-byte identifier, so it doubles as the gossip [`TopicId`].
//! A room entry is a signed [`Envelope`] broadcast on that topic; every member
//! subscribes with the other members as bootstrap peers. Receivers verify the
//! signature and the author's membership before storing the entry idempotently,
//! so a relaying neighbour can neither forge nor mutate an entry.
//!
//! Gossip is at-least-once and unordered: duplicates collapse on the
//! content-addressed message id, and nothing depends on arrival order.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::StreamExt;
use iroh::{Endpoint, SecretKey, address_lookup::memory::MemoryLookup};
use iroh_gossip::{
    TopicId,
    api::{Event as GossipEvent, GossipReceiver, GossipSender},
    net::Gossip,
};
use iroh_tickets::endpoint::EndpointTicket;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::{
    bus::EventBus,
    daemon::{net::envelope_from_message, protocol::{Draft, Envelope, MessageBody}},
    db::{Db, messages, peers, rooms as room_db},
    ipc::Event,
    model::{
        Channel, ChannelKey, Message, MessageId, MessageKind, Nonce, PeerId, Room, RoomId,
        Timestamp,
    },
    room::RoomTicket,
};

/// The gossip message size limit, in bytes.
///
/// This bounds a single gossip frame's payload, not a message: larger messages
/// are chunked. It must be identical on every peer in a swarm.
pub const MAX_MESSAGE_SIZE: usize = 64 * 1024;

/// The shared room service.
///
/// Created once per daemon; the RPC handlers and the DM handler all hold an
/// `Arc` of it.
pub struct Rooms {
    db: Arc<Db>,
    bus: Arc<EventBus<Event>>,
    endpoint: Endpoint,
    gossip: Gossip,
    lookup: MemoryLookup,
    local: PeerId,
    secret: SecretKey,
    topics: Mutex<HashMap<RoomId, Topic>>,
}

/// A subscription to one room's gossip topic.
struct Topic {
    sender: GossipSender,
    task: JoinHandle<()>,
}

impl Rooms {
    /// Builds the service and adds the peer address lookup to the endpoint.
    ///
    /// The lookup is what lets gossip resolve a bootstrap member's endpoint id
    /// to the direct addresses carried in its ticket.
    pub fn new(
        db: Arc<Db>,
        bus: Arc<EventBus<Event>>,
        endpoint: Endpoint,
        gossip: Gossip,
        secret: SecretKey,
    ) -> Arc<Self> {
        let lookup = MemoryLookup::new();
        if let Ok(services) = endpoint.address_lookup() {
            services.add(lookup.clone());
        }
        Arc::new(Self {
            db,
            bus,
            endpoint,
            gossip,
            lookup,
            local: PeerId::from_public_key(secret.public()),
            secret,
            topics: Mutex::new(HashMap::new()),
        })
    }

    /// Subscribes to every held room's topic and refreshes the address lookup.
    pub async fn start_all(self: &Arc<Self>) -> Result<()> {
        self.refresh_lookup().await;
        for room in self.db.rooms().await.context("listing rooms")? {
            if !self.is_member(room.id, self.local).await {
                continue;
            }
            if let Err(error) = self.subscribe(room.id).await {
                warn!(room = %room.id, error = %format!("{error:#}"), "could not join a room topic");
            }
        }
        Ok(())
    }

    /// Leaves every room topic.
    pub async fn shutdown(&self) {
        let topics = std::mem::take(&mut *self.lock_topics());
        for (_, topic) in topics {
            topic.task.abort();
        }
    }

    /// The local peer id.
    pub const fn local(&self) -> PeerId {
        self.local
    }

    // -----------------------------------------------------------------------
    // Topics
    // -----------------------------------------------------------------------

    /// Subscribes to `room_id`'s topic, or returns the existing subscription.
    ///
    /// Gossip forms the swarm lazily, so this returns as soon as the topic is
    /// registered rather than waiting for a neighbour.
    async fn subscribe(self: &Arc<Self>, room_id: RoomId) -> Result<GossipSender> {
        if let Some(sender) = self.topic_sender(room_id) {
            return Ok(sender);
        }
        let bootstrap = self
            .room_members(room_id)
            .await?
            .into_iter()
            .filter(|peer| *peer != self.local)
            .map(|peer| peer.as_public_key())
            .collect();
        let topic = self
            .gossip
            .subscribe(topic_id(room_id), bootstrap)
            .await
            .with_context(|| format!("subscribing to room {room_id}"))?;
        let (sender, receiver) = topic.split();
        let rooms = self.clone();
        let task = tokio::spawn(async move { rooms.run_topic(room_id, receiver).await });

        let mut topics = self.lock_topics();
        if let Some(existing) = topics.get(&room_id) {
            // Another caller subscribed while we awaited; keep theirs.
            task.abort();
            return Ok(existing.sender.clone());
        }
        topics.insert(
            room_id,
            Topic {
                sender: sender.clone(),
                task,
            },
        );
        Ok(sender)
    }

    /// Drops a room's subscription, which makes gossip leave its topic.
    fn unsubscribe(&self, room_id: RoomId) {
        if let Some(topic) = self.lock_topics().remove(&room_id) {
            topic.task.abort();
        }
    }

    /// A clone of the room's sender, if we hold a subscription.
    fn topic_sender(&self, room_id: RoomId) -> Option<GossipSender> {
        self.lock_topics().get(&room_id).map(|t| t.sender.clone())
    }

    fn lock_topics(&self) -> std::sync::MutexGuard<'_, HashMap<RoomId, Topic>> {
        self.topics.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Reads one room's topic until the subscription ends.
    async fn run_topic(self: Arc<Self>, room_id: RoomId, mut receiver: GossipReceiver) {
        while let Some(event) = receiver.next().await {
            match event {
                Ok(GossipEvent::Received(message)) => {
                    if let Err(error) = self.ingest_room(room_id, &message.content).await {
                        debug!(room = %room_id, error = %format!("{error:#}"), "dropped a room message");
                    }
                }
                Ok(GossipEvent::NeighborUp(peer)) => {
                    debug!(room = %room_id, peer = %peer, "room gossip neighbour up");
                }
                Ok(GossipEvent::NeighborDown(peer)) => {
                    debug!(room = %room_id, peer = %peer, "room gossip neighbour down");
                }
                Ok(GossipEvent::Lagged) => {
                    warn!(room = %room_id, "the room gossip stream lagged and dropped messages");
                }
                Err(error) => {
                    debug!(room = %room_id, error = %format!("{error:#}"), "room gossip stream ended");
                    break;
                }
            }
        }
    }

    /// Verifies and stores one gossip message for `room_id`.
    async fn ingest_room(&self, room_id: RoomId, content: &[u8]) -> Result<()> {
        let envelope: Envelope =
            serde_json::from_slice(content).context("decoding a room envelope")?;
        self.authenticate_entry(room_id, &envelope).await?;
        self.store_entry(&envelope.to_message()).await
    }

    // -----------------------------------------------------------------------
    // Rooms and membership
    // -----------------------------------------------------------------------

    /// Stores a room and adds the local node and `members`.
    ///
    /// Every database write shares one transaction, and a member's `peers` row
    /// is created before its `room_members` row (which references it), so a join
    /// that cannot record a member leaves no half-installed room behind.
    pub async fn install(
        self: &Arc<Self>,
        room: Room,
        members: Vec<(PeerId, Option<EndpointTicket>)>,
    ) -> Result<()> {
        let local = self.local;
        let local_ticket = EndpointTicket::new(self.endpoint.addr());
        let now = Timestamp::now();
        let room_id = room.id;
        let stored_room = room.clone();
        // Tickets to seed the offline address lookup once the commit lands.
        let lookup_tickets: Vec<EndpointTicket> = members
            .iter()
            .filter(|(peer, _)| *peer != local)
            .filter_map(|(_, ticket)| ticket.clone())
            .collect();

        self.db
            .transaction(move |conn| {
                if room_db::get_by_id(conn, room_id)?.is_none() {
                    room_db::insert(conn, &stored_room)?;
                }
                // `room_members` references `peers`, so the local node needs a
                // row of its own even though it is not a trusted remote.
                peers::record_ticket(conn, local, &local_ticket)?;
                room_db::add_member(conn, room_id, local, now)?;
                for (peer, ticket) in &members {
                    if *peer == local {
                        continue;
                    }
                    match ticket {
                        Some(ticket) => peers::record_ticket(conn, *peer, ticket)?,
                        None => peers::ensure_row(conn, *peer)?,
                    }
                    room_db::add_member(conn, room_id, *peer, now)?;
                }
                Ok(())
            })
            .await
            .context("installing the room")?;

        for ticket in lookup_tickets {
            self.lookup
                .add_endpoint_info(ticket.endpoint_addr().clone());
        }
        if let Err(error) = self.subscribe(room_id).await {
            warn!(room = %room_id, error = %format!("{error:#}"), "could not join the room topic");
        }
        Ok(())
    }

    /// Adds a peer's ticket to the offline address lookup.
    pub fn remember_ticket(&self, ticket: &EndpointTicket) {
        self.lookup
            .add_endpoint_info(ticket.endpoint_addr().clone());
    }

    /// Records a newly invited member and dials its endpoint.
    pub async fn invite(
        self: &Arc<Self>,
        room_id: RoomId,
        peer: PeerId,
        ticket: Option<&EndpointTicket>,
    ) -> Result<()> {
        self.db
            .add_room_member(room_id, peer, Timestamp::now())
            .await
            .context("adding an invited member")?;
        if let Some(ticket) = ticket {
            self.db
                .record_ticket(peer, ticket.clone())
                .await
                .context("recording an invited member's ticket")?;
            self.lookup
                .add_endpoint_info(ticket.endpoint_addr().clone());
        }
        let sender = self
            .subscribe(room_id)
            .await
            .context("joining the room topic")?;
        if let Err(error) = sender.join_peers(vec![peer.as_public_key()]).await {
            warn!(room = %room_id, peer = %peer, error = %error, "could not dial an invited member");
        }
        Ok(())
    }

    /// Installs a room handed over in an authenticated DM.
    ///
    /// Idempotent: a repeated invite only refreshes membership. A name clash
    /// with a different room is refused rather than renamed.
    pub async fn accept_invite(self: &Arc<Self>, ticket: RoomTicket, from: PeerId) -> Result<()> {
        let room = Room {
            id: ticket.room_id(),
            name: ticket.name().clone(),
            created_at: Timestamp::now(),
        };
        if let Some(existing) = self
            .db
            .room_by_name(room.name.clone())
            .await
            .context("checking the room name")?
            && existing.id != room.id
        {
            bail!("a different room already uses the name `{}`", room.name);
        }
        if let Some(existing) = self
            .db
            .room(room.id)
            .await
            .context("checking the room id")?
            && existing.name != room.name
        {
            bail!("room {} already exists with a different name", room.id);
        }
        // The ticket names the inviter; the authenticated `from` is added too in
        // case the two ever diverge.
        let inviter = ticket.inviter_id();
        let mut members = vec![(inviter, Some(ticket.inviter().clone()))];
        if from != inviter {
            members.push((from, None));
        }
        self.install(room, members)
            .await
            .context("installing an invited room")?;
        Ok(())
    }

    /// Removes the local node from a room's membership and leaves its topic.
    pub async fn leave(&self, room_id: RoomId) -> Result<bool> {
        let left = self
            .db
            .remove_room_member(room_id, self.local, Timestamp::now())
            .await
            .context("marking ourselves as left")?;
        self.unsubscribe(room_id);
        Ok(left)
    }

    /// A room's current members.
    async fn room_members(&self, room_id: RoomId) -> Result<Vec<PeerId>> {
        self.db
            .room_members(room_id)
            .await
            .context("room members")
    }

    /// The trusted members of a room, excluding the local node.
    pub async fn peers(&self, room_id: RoomId) -> Result<Vec<PeerId>> {
        let mut peers = Vec::new();
        for peer in self.room_members(room_id).await? {
            if peer != self.local && self.is_trusted(peer).await {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// Whether `peer` is a current member of `room_id`.
    pub async fn is_member(&self, room_id: RoomId, peer: PeerId) -> bool {
        self.room_members(room_id)
            .await
            .map(|members| members.contains(&peer))
            .unwrap_or(false)
    }

    /// Whether a peer has been accepted into the trust set.
    pub async fn is_trusted(&self, peer: PeerId) -> bool {
        self.db.is_trusted(peer).await.unwrap_or(false)
    }

    /// Adds every trusted peer's ticket to the offline address lookup.
    pub async fn refresh_lookup(&self) {
        let Ok(peers) = self.db.trusted_peers().await else {
            return;
        };
        for peer in peers {
            if let Some(ticket) = peer.ticket {
                self.lookup
                    .add_endpoint_info(ticket.endpoint_addr().clone());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Sending
    // -----------------------------------------------------------------------

    /// Signs and stores one plaintext room message, then broadcasts it.
    ///
    /// Returns the content-addressed id and the trusted members the broadcast
    /// targets.
    pub async fn send_room(
        self: &Arc<Self>,
        room: &Room,
        kind: MessageKind,
        body: &str,
        blob_hash: Option<String>,
    ) -> Result<(MessageId, Vec<PeerId>)> {
        let room_id = room.id;
        let local = self.local;
        if !self.is_member(room_id, local).await {
            bail!("we have left {room_id}; refusing to send to its members");
        }
        let key = self.secret.clone();
        let body = body.to_owned();

        let message = self
            .db
            .transaction(move |conn| {
                let lamport = messages::next_room_lamport(conn, room_id, local)?;
                let nonce = Nonce::generate()
                    .map_err(|error| crate::db::DbError::Internal(error.to_string()))?;
                let envelope = Draft::new(
                    local,
                    local,
                    Channel::Room { room_id },
                    MessageBody {
                        kind,
                        body,
                        blob_hash,
                    },
                    lamport,
                    Timestamp::now(),
                    nonce,
                )
                .seal(&key);
                let message = envelope.to_message();
                let seq = messages::insert_if_absent(conn, &message, &ChannelKey::room(room_id))?;
                let mut stored = message;
                stored.seq = seq.unwrap_or(0);
                Ok(stored)
            })
            .await
            .context("storing the room message")?;

        if let Ok(event) = Event::message(&message) {
            self.bus.publish(event);
        }

        let envelope = envelope_from_message(&message).context("rebuilding the room envelope")?;
        let bytes = serde_json::to_vec(&envelope).context("encoding the room envelope")?;
        let sender = self
            .subscribe(room_id)
            .await
            .context("joining the room topic")?;
        if let Err(error) = sender.broadcast(Bytes::from(bytes)).await {
            warn!(room = %room_id, error = %error, "could not broadcast the room message");
        }
        let delivered_to = self.peers(room_id).await.unwrap_or_default();
        Ok((message.id, delivered_to))
    }

    /// Verifies an entry's signed envelope and that its author is a member.
    async fn authenticate_entry(&self, room_id: RoomId, envelope: &Envelope) -> Result<()> {
        envelope.verify().context("the room entry did not verify")?;
        if envelope.channel != (Channel::Room { room_id }) {
            bail!("room entry is for a different room");
        }
        if !self.is_member(room_id, envelope.from).await {
            bail!("sender {} is not a member of this room", envelope.from);
        }
        Ok(())
    }

    /// Stores a verified room entry after validating attachments, then publishes it.
    async fn store_entry(&self, message: &Message) -> Result<()> {
        if message.kind == MessageKind::File {
            crate::attachment::Attachment::validate(&message.body, message.blob_hash.as_deref())
                .context("validating the attachment")?;
        }
        let seq = self
            .db
            .store_room_entry(message)
            .await
            .context("storing a room entry")?;
        if let Some(seq) = seq {
            let mut stored = message.clone();
            stored.seq = seq;
            if let Ok(event) = Event::message(&stored) {
                self.bus.publish(event);
            }
        }
        Ok(())
    }
}

impl std::fmt::Debug for Rooms {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rooms")
            .field("local", &self.local)
            .finish_non_exhaustive()
    }
}

/// The gossip topic a room publishes on.
fn topic_id(room_id: RoomId) -> TopicId {
    TopicId::from_bytes(*room_id.as_bytes())
}
