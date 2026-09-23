//! Room messaging: `iroh-gossip` for latency and a per-room log for durability.
//!
//! Three pieces live here:
//!
//! * [`GossipGuard`] and [`SyncHandler`] are the `ProtocolHandler`s registered on
//!   the [`Router`] under the gossip ALPN and [`crate::sync::ALPN`]. Both gate on
//!   the trusted-peers set first.
//! * [`Rooms`] owns the [`Gossip`] instance, one topic subscriber per held room,
//!   and the address lookup that lets gossip bootstrap offline.
//! * The sync dialer and responder implement §7.3's anti-entropy pull.
//!
//! A room entry is an [`Envelope`] on [`Channel::Room`] whose body is the
//! hex-encoded sealed payload; the log row is that ciphertext, and plaintext is
//! produced only at the bus/RPC edge by [`crate::crypto::room::open_message`].
//!
//! # What the trust gate buys
//!
//! Rejecting an untrusted `remote_id` keeps strangers out of a topic's neighbor
//! set, but gossip relays for its neighbors and enforces no access control, so a
//! member can leak the ciphertext to anyone. The ciphertext — never this gate —
//! is the confidentiality boundary.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::StreamExt;
use iroh::{
    Endpoint, SecretKey,
    address_lookup::memory::MemoryLookup,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler, RouterBuilder},
};
use iroh_gossip::{
    Gossip,
    api::{Event as GossipEvent, GossipReceiver, GossipSender},
};
use iroh_tickets::endpoint::EndpointTicket;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::{
    bus::EventBus,
    crypto::RoomSecret,
    daemon::{
        Shutdown,
        net::{MAX_FRAME, envelope_from_message, read_frame},
        protocol::{Draft, Envelope, MessageBody},
    },
    db::{Db, messages, peers, rooms as room_db},
    ipc::Event,
    model::{
        Channel, ChannelKey, Message, MessageId, MessageKind, Nonce, PeerId, Room, RoomId,
        Timestamp,
    },
    room::RoomTicket,
    sync::{self, SyncFrame, VersionVector},
};

/// How long one sync exchange may take before it is abandoned.
const SYNC_TIMEOUT: Duration = Duration::from_secs(10);

/// How many times a sync exchange is retried before giving up for this round.
const SYNC_ATTEMPTS: u32 = 3;

/// How often every held room is synced with its members.
const SYNC_INTERVAL: Duration = Duration::from_secs(15);

/// Byte budget for one `Entries` frame, comfortably under the reader's
/// [`MAX_FRAME`], so a large suffix is split into several frames instead of
/// producing one frame the peer will reject forever.
const SYNC_FRAME_BUDGET: usize = 2 * 1024 * 1024;

/// A second, independent bound on entries per `Entries` frame.
const SYNC_ENTRIES_PER_FRAME: usize = 256;

/// Most entries one exchange may store, so a trusted-but-hostile member cannot
/// stream unbounded data into our database.
pub const SYNC_MAX_ENTRIES: usize = 1024;

/// Most body bytes one exchange may store, a second bound on the same exchange.
const SYNC_MAX_BYTES: usize = 64 * 1024 * 1024;

/// The shared room service.
///
/// Created once per daemon; the RPC handlers, the DM handler and the sync
/// handler all hold an `Arc` of it.
pub struct Rooms {
    db: Arc<Db>,
    bus: Arc<EventBus<Event>>,
    endpoint: Endpoint,
    gossip: Gossip,
    lookup: MemoryLookup,
    local: PeerId,
    secret: SecretKey,
    shutdown: Shutdown,
    active: Mutex<HashMap<RoomId, ActiveRoom>>,
    sync_task: Mutex<Option<JoinHandle<()>>>,
}

/// A room whose gossip topic is joined.
struct ActiveRoom {
    sender: GossipSender,
    task: JoinHandle<()>,
}

impl Rooms {
    /// Builds the service: adds the peer address lookup to the endpoint and
    /// spawns the gossip actor.
    pub fn new(
        db: Arc<Db>,
        bus: Arc<EventBus<Event>>,
        endpoint: Endpoint,
        secret: SecretKey,
        shutdown: Shutdown,
    ) -> Arc<Self> {
        let lookup = MemoryLookup::new();
        if let Ok(services) = endpoint.address_lookup() {
            services.add(lookup.clone());
        }
        let gossip = Gossip::builder().spawn(endpoint.clone());
        Arc::new(Self {
            db,
            bus,
            endpoint,
            gossip,
            lookup,
            local: PeerId::from_public_key(secret.public()),
            secret,
            shutdown,
            active: Mutex::new(HashMap::new()),
            sync_task: Mutex::new(None),
        })
    }

    /// The gossip guard to register under the gossip ALPN.
    pub fn gossip_guard(self: &Arc<Self>) -> GossipGuard {
        GossipGuard {
            rooms: self.clone(),
        }
    }

    /// The log-sync handler to register under [`crate::sync::ALPN`].
    pub fn sync_handler(self: &Arc<Self>) -> SyncHandler {
        SyncHandler {
            rooms: self.clone(),
        }
    }

    /// Registers the services on the router builder.
    pub fn register(self: &Arc<Self>, router: RouterBuilder) -> RouterBuilder {
        router
            .accept(sync::ALPN, self.sync_handler())
            .accept(iroh_gossip::ALPN, self.gossip_guard())
    }

    /// Starts a topic subscriber for every held room and the periodic sync timer.
    ///
    /// A room the local node has left (`left_at` set) is skipped: leaving gives
    /// no forward secrecy, but this node stops reading and syncing it.
    pub async fn start_all(self: &Arc<Self>) -> Result<()> {
        self.refresh_lookup().await;
        for room in self.db.rooms().await.context("listing rooms")? {
            if room.secret.is_none() || !self.is_member(room.id, self.local).await {
                continue;
            }
            if let Err(error) = self.start_room(room.clone()).await {
                warn!(room = %room.name, error = %format!("{error:#}"), "could not join a room topic");
            }
        }
        let rooms = self.clone();
        let handle = tokio::spawn(async move { rooms.sync_loop().await });
        *self.sync_task.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
        Ok(())
    }

    /// Stops every topic, the gossip actor and the sync timer.
    pub async fn shutdown(&self) {
        if let Some(handle) = self
            .sync_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
        let active: Vec<ActiveRoom> = {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            active.drain().map(|(_, room)| room).collect()
        };
        for room in active {
            room.task.abort();
            let _ = room.task.await;
        }
        if let Err(error) = self.gossip.shutdown().await {
            warn!(error = %error, "the gossip actor did not shut down cleanly");
        }
    }

    /// The local peer id.
    pub const fn local(&self) -> PeerId {
        self.local
    }

    // -----------------------------------------------------------------------
    // Rooms and membership
    // -----------------------------------------------------------------------

    /// Stores a room and starts its topic, adding the local node and `members`.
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
                } else if let Some(secret) = stored_room.secret {
                    room_db::set_secret(conn, room_id, &secret)?;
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
        self.start_room(room).await?;
        // A join is a natural point to pull whatever the log holds for us.
        let rooms = self.clone();
        tokio::spawn(async move { rooms.sync_room(room_id).await });
        Ok(())
    }

    /// Adds a peer's ticket to the offline address lookup.
    pub fn remember_ticket(&self, ticket: &EndpointTicket) {
        self.lookup
            .add_endpoint_info(ticket.endpoint_addr().clone());
    }

    /// Records a newly invited member and nudges the topic to connect to it.
    pub async fn invite(
        &self,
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
        self.wake(room_id).await;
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
            secret: Some(ticket.secret()),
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
        {
            if existing.name != room.name {
                bail!("room {} already exists with a different name", room.id);
            }
            if existing
                .secret
                .is_some_and(|secret| secret != ticket.secret())
            {
                bail!("room {} already exists with a different key", room.id);
            }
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

    /// Removes the local node from a room's membership and stops its topic.
    ///
    /// The key is deliberately not rotated: leaving gives no forward secrecy
    /// until MLS lands in P2.
    pub async fn leave(&self, room_id: RoomId) -> Result<bool> {
        let left = self
            .db
            .remove_room_member(room_id, self.local, Timestamp::now())
            .await
            .context("marking ourselves as left")?;
        let active = self
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&room_id);
        if let Some(room) = active {
            room.task.abort();
            let _ = room.task.await;
        }
        Ok(left)
    }

    /// The trusted members of a room, excluding the local node.
    pub async fn peers(&self, room_id: RoomId) -> Result<Vec<PeerId>> {
        let members = self
            .db
            .room_members(room_id)
            .await
            .context("room members")?;
        let mut peers = Vec::new();
        for peer in members {
            if peer != self.local && self.is_trusted(peer).await {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// Whether `peer` is a current member of `room_id`.
    pub async fn is_member(&self, room_id: RoomId, peer: PeerId) -> bool {
        self.db
            .room_members(room_id)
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

    /// Seals, signs, stores and gossips one room message.
    ///
    /// Returns the content-addressed id and the members it was queued for.
    pub async fn send_room(
        &self,
        room: &Room,
        kind: MessageKind,
        body: &str,
        blob_hash: Option<String>,
    ) -> Result<(MessageId, Vec<PeerId>)> {
        let secret = room
            .secret
            .context("this room has no key yet; ask a member to invite you")?;
        let room_id = room.id;
        let local = self.local;
        let key = self.secret.clone();
        let plaintext = body.to_owned();
        let event_body = plaintext.clone();
        let event_blob_hash = blob_hash.clone();

        let (message, envelope_bytes) = self
            .db
            .transaction(move |conn| {
                let lamport = messages::next_room_lamport(conn, room_id, local)?;
                let sealed = secret
                    .seal_body(room_id, local, lamport, &plaintext)
                    .map_err(|error| crate::db::DbError::Internal(error.to_string()))?;
                let nonce = Nonce::generate()
                    .map_err(|error| crate::db::DbError::Internal(error.to_string()))?;
                let envelope = Draft::new(
                    local,
                    local,
                    Channel::Room { room_id },
                    MessageBody {
                        kind,
                        body: sealed,
                        blob_hash,
                    },
                    lamport,
                    Timestamp::now(),
                    nonce,
                )
                .seal(&key);
                let message = envelope.to_message();
                let seq = messages::insert_if_absent(conn, &message, &ChannelKey::room(room_id))?;
                room_db::note_entry(conn, room_id, local, lamport)?;
                let mut stored = message;
                stored.seq = seq.unwrap_or(0);
                let bytes = serde_json::to_vec(&envelope)
                    .map_err(|error| crate::db::DbError::Internal(error.to_string()))?;
                Ok((stored, bytes))
            })
            .await
            .context("storing the room message")?;

        // The local plaintext is known, so publish it directly rather than reopening.
        let mut event_message = message.clone();
        event_message.body = event_body;
        event_message.blob_hash = event_blob_hash;
        if let Ok(event) = Event::message(&event_message) {
            self.bus.publish(event);
        }
        if let Some(sender) = self.sender_for(room_id) {
            let content = Bytes::from(envelope_bytes);
            if let Err(error) = sender.broadcast(content).await {
                debug!(room = %room.name, error = %error, "gossip broadcast failed");
            }
        }
        let delivered_to = self.peers(room_id).await.unwrap_or_default();
        Ok((message.id, delivered_to))
    }

    // -----------------------------------------------------------------------
    // Gossip topic management
    // -----------------------------------------------------------------------

    /// Joins the room's gossip topic, or nudges it toward newly known members.
    async fn start_room(self: &Arc<Self>, room: Room) -> Result<()> {
        let Some(secret) = room.secret else {
            return Ok(());
        };
        if self.sender_for(room.id).is_some() {
            self.wake(room.id).await;
            return Ok(());
        }
        let bootstrap = self.bootstrap_peers(room.id).await;
        let topic = self
            .gossip
            .subscribe(secret.topic_id(), bootstrap)
            .await
            .context("subscribing to the room topic")?;
        let (sender, receiver) = topic.split();
        let rooms = self.clone();
        let room_id = room.id;
        let task = tokio::spawn(async move { rooms.run_room(room_id, secret, receiver).await });
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(room.id, ActiveRoom { sender, task });
        Ok(())
    }

    /// Asks a room's topic to connect to any members it is not yet a neighbor of.
    async fn wake(&self, room_id: RoomId) {
        let sender = self.sender_for(room_id);
        let Some(sender) = sender else { return };
        let bootstrap = self.bootstrap_peers(room_id).await;
        if !bootstrap.is_empty()
            && let Err(error) = sender.join_peers(bootstrap).await
        {
            debug!(error = %error, "joining gossip peers failed");
        }
    }

    fn sender_for(&self, room_id: RoomId) -> Option<GossipSender> {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&room_id)
            .map(|room| room.sender.clone())
    }

    async fn bootstrap_peers(&self, room_id: RoomId) -> Vec<iroh::PublicKey> {
        self.peers(room_id)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(PeerId::as_public_key)
            .collect()
    }

    /// The gossip event loop for one room.
    async fn run_room(
        self: Arc<Self>,
        room_id: RoomId,
        secret: RoomSecret,
        mut receiver: GossipReceiver,
    ) {
        loop {
            let event = tokio::select! {
                _ = self.shutdown.wait() => break,
                event = receiver.next() => event,
            };
            match event {
                Some(Ok(GossipEvent::NeighborUp(id))) => {
                    let peer = PeerId::from_public_key(id);
                    let rooms = self.clone();
                    tokio::spawn(async move { rooms.sync_peer(room_id, peer).await });
                }
                Some(Ok(GossipEvent::Received(message))) => {
                    if let Err(error) = self.ingest_gossip(room_id, &secret, &message.content).await
                    {
                        debug!(room = %room_id, error = %format!("{error:#}"), "rejected a gossip message");
                    }
                }
                Some(Ok(GossipEvent::Lagged)) => {
                    warn!(room = %room_id, "gossip lagged; pulling the log");
                    let rooms = self.clone();
                    tokio::spawn(async move { rooms.sync_room(room_id).await });
                }
                Some(Ok(GossipEvent::NeighborDown(_))) => {}
                Some(Err(error)) => {
                    debug!(room = %room_id, error = %error, "gossip stream ended");
                    break;
                }
                None => break,
            }
        }
    }

    /// Decrypts, verifies, stores and publishes one gossip message.
    async fn ingest_gossip(
        &self,
        room_id: RoomId,
        secret: &RoomSecret,
        content: &[u8],
    ) -> Result<()> {
        let envelope: Envelope =
            serde_json::from_slice(content).context("decoding a gossip envelope")?;
        if envelope.from == self.local {
            // Our own broadcast echoed back by a relay.
            return Ok(());
        }
        self.authenticate_entry(room_id, &envelope).await?;
        self.store_entry(secret, &envelope.to_message()).await
    }

    /// Verifies an entry's signed envelope and that its author is a member.
    ///
    /// The room key is symmetric, so a member could otherwise seal a body under
    /// another author's `(room_id, sender_id, lamport)` associated data and have
    /// it accepted. Every ingress path — gossip and both directions of sync —
    /// calls this before storing.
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

    /// Stores a verified room entry if its plaintext opens, then publishes it.
    async fn store_entry(&self, secret: &RoomSecret, message: &Message) -> Result<()> {
        let plaintext = crate::crypto::room::open_message(secret, message)
            .context("could not decrypt a room entry")?;
        if plaintext.kind == MessageKind::File {
            crate::attachment::Attachment::validate(
                &plaintext.body,
                plaintext.blob_hash.as_deref(),
            )
            .context("validating the attachment")?;
        }
        let seq = self
            .db
            .store_room_entry(message)
            .await
            .context("storing a room entry")?;
        if let Some(seq) = seq {
            let mut stored = plaintext;
            stored.seq = seq;
            if let Ok(event) = Event::message(&stored) {
                self.bus.publish(event);
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Log sync
    // -----------------------------------------------------------------------

    /// Syncs every held room with every member, forever.
    async fn sync_loop(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(SYNC_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.shutdown.wait() => break,
                _ = ticker.tick() => {}
            }
            self.sync_all().await;
        }
    }

    /// Syncs every held room with its members.
    ///
    /// Rooms the local node has left are skipped, so a departed member neither
    /// dials nor is served for them.
    async fn sync_all(&self) {
        let rooms = match self.db.rooms().await {
            Ok(rooms) => rooms,
            Err(error) => {
                warn!(error = %error, "could not list rooms for sync");
                return;
            }
        };
        for room in rooms {
            if self.is_member(room.id, self.local).await {
                self.sync_room(room.id).await;
            }
        }
    }

    /// Syncs one room with each of its members.
    pub async fn sync_room(&self, room_id: RoomId) {
        if !self.is_member(room_id, self.local).await {
            return;
        }
        for peer in self.peers(room_id).await.unwrap_or_default() {
            self.sync_peer(room_id, peer).await;
        }
    }

    /// Syncs one room with one peer, retrying a bounded number of times.
    pub async fn sync_peer(&self, room_id: RoomId, peer: PeerId) {
        let ticket = match self.db.peer(peer).await {
            Ok(Some(stored)) => stored.ticket,
            Ok(None) => None,
            Err(error) => {
                debug!(error = %error, "could not read a peer for sync");
                return;
            }
        };
        let Some(ticket) = ticket else {
            debug!(peer = %peer, "no ticket is stored; cannot sync");
            return;
        };
        for attempt in 1..=SYNC_ATTEMPTS {
            match tokio::time::timeout(SYNC_TIMEOUT, self.sync_once(room_id, peer, &ticket)).await {
                Ok(Ok(())) => return,
                Ok(Err(error)) => {
                    debug!(peer = %peer, error = %format!("{error:#}"), "sync failed")
                }
                Err(_) => debug!(peer = %peer, "sync timed out"),
            }
            if attempt < SYNC_ATTEMPTS {
                tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt))).await;
            }
        }
    }

    /// One sync exchange as the dialer.
    async fn sync_once(
        &self,
        room_id: RoomId,
        peer: PeerId,
        ticket: &EndpointTicket,
    ) -> Result<()> {
        let connection = self
            .endpoint
            .connect(ticket.clone(), sync::ALPN)
            .await
            .with_context(|| format!("dialing {peer} for sync failed"))?;
        let (mut send, mut recv) = connection
            .open_bi()
            .await
            .context("opening a sync stream")?;

        let vector = self.room_vector(room_id).await?;
        write_json_frame(
            &mut send,
            &SyncFrame::Hello {
                v: sync::VERSION,
                room_id,
                vector,
            },
        )
        .await?;
        let peer_vector = match read_json_frame(&mut recv).await? {
            SyncFrame::Vector {
                v,
                room_id: rid,
                vector,
            } if v == sync::VERSION && rid == room_id => vector,
            other => bail!("unexpected sync reply: {other:?}"),
        };

        let secret = self.room_secret(room_id).await?;
        // Sequential, not concurrent: we stream our entries and only then read
        // the responder's, and the responder does the mirror image. That way
        // each side has read every frame before either drops the connection, so
        // a chunk cannot be discarded by an early close.
        self.stream_entries(room_id, peer_vector, send).await?;
        self.receive_entries(room_id, &secret, recv).await?;
        Ok(())
    }

    /// One sync exchange as the responder.
    async fn serve_sync(&self, connection: Connection, remote: PeerId) -> Result<()> {
        let (mut send, mut recv) = connection
            .accept_bi()
            .await
            .context("accepting a sync stream")?;
        let (room_id, peer_vector) = match read_json_frame(&mut recv).await? {
            SyncFrame::Hello { v, room_id, vector } if v == sync::VERSION => (room_id, vector),
            other => bail!("unexpected sync hello: {other:?}"),
        };
        if !self.is_member(room_id, remote).await {
            bail!("{remote} is not a member of {room_id}");
        }
        if !self.is_member(room_id, self.local).await {
            bail!("we have left {room_id}; refusing to serve its log");
        }
        let secret = self.room_secret(room_id).await?;
        let vector = self.room_vector(room_id).await?;
        write_json_frame(
            &mut send,
            &SyncFrame::Vector {
                v: sync::VERSION,
                room_id,
                vector,
            },
        )
        .await?;

        // Mirror of the dialer: read its entries fully first, then send ours,
        // then wait for it to close so it has read every frame before we drop
        // the connection. The dialer does not wait in return, so no deadlock.
        self.receive_entries(room_id, &secret, recv).await?;
        self.stream_entries(room_id, peer_vector, send).await?;
        let _ = connection.closed().await;
        Ok(())
    }

    /// Streams our entries the peer lacks, then `Done`.
    ///
    /// One author's suffix is split across as many `Entries` frames as the byte
    /// budget and entry count require, so a large suffix never produces a single
    /// frame the peer's reader would reject.
    async fn stream_entries(
        &self,
        room_id: RoomId,
        peer_vector: VersionVector,
        mut send: iroh::endpoint::SendStream,
    ) -> Result<()> {
        for sender in self
            .db
            .room_senders(room_id)
            .await
            .context("room senders")?
        {
            let watermark = peer_vector.get(sender);
            let entries = self
                .db
                .room_entries_above(room_id, sender, watermark.contiguous)
                .await
                .context("reading room entries")?;
            // `wants` drops the entry the peer reports as its observed maximum:
            // re-sending it is what made a gap re-transfer the suffix forever.
            let entries: Vec<Message> = entries
                .into_iter()
                .filter(|entry| watermark.wants(entry.lamport))
                .collect();
            if entries.is_empty() {
                continue;
            }
            write_entries(&mut send, sender, entries).await?;
        }
        write_json_frame(&mut send, &SyncFrame::Done).await?;
        let _ = send.finish();
        Ok(())
    }

    /// Reads entries until `Done`, authenticating and storing each idempotently.
    async fn receive_entries(
        &self,
        room_id: RoomId,
        secret: &RoomSecret,
        mut recv: iroh::endpoint::RecvStream,
    ) -> Result<()> {
        let mut stored = 0usize;
        let mut bytes = 0usize;
        loop {
            match read_json_frame(&mut recv).await? {
                SyncFrame::Entries { sender, entries } => {
                    for entry in entries {
                        if entry.room_id != Some(room_id) || entry.sender_id != sender {
                            bail!("a sync entry did not match its frame");
                        }
                        if stored >= SYNC_MAX_ENTRIES || bytes >= SYNC_MAX_BYTES {
                            bail!("a sync exchange exceeded the accepted entry or byte budget");
                        }
                        // A synced entry is authenticated exactly like a gossip
                        // one: the signature must verify against the claimed
                        // author and that author must be a current member.
                        let envelope = envelope_from_message(&entry)
                            .context("rebuilding a synced entry's envelope")?;
                        self.authenticate_entry(room_id, &envelope)
                            .await
                            .context("authenticating a synced entry")?;
                        bytes += entry.body.len();
                        stored += 1;
                        self.store_entry(secret, &entry)
                            .await
                            .context("storing a synced entry")?;
                    }
                }
                SyncFrame::Done => return Ok(()),
                other => bail!("unexpected sync frame: {other:?}"),
            }
        }
    }

    /// The local watermarks for a room.
    async fn room_vector(&self, room_id: RoomId) -> Result<VersionVector> {
        let watermarks = self
            .db
            .room_watermarks(room_id)
            .await
            .context("reading watermarks")?;
        let mut vector = VersionVector::new();
        for (peer, watermark) in watermarks {
            vector.set(peer, watermark);
        }
        Ok(vector)
    }

    async fn room_secret(&self, room_id: RoomId) -> Result<RoomSecret> {
        self.db
            .room(room_id)
            .await
            .context("reading the room")?
            .context("no such room")?
            .secret
            .context("this room has no key")
    }
}

/// The `ach/log/0` handler: gates on trust, then serves one sync exchange.
#[derive(Debug)]
pub struct SyncHandler {
    rooms: Arc<Rooms>,
}

impl ProtocolHandler for SyncHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let remote = PeerId::from_public_key(connection.remote_id());
        if !self.rooms.is_trusted(remote).await {
            debug!(peer = %remote, "refusing a sync connection from an untrusted peer");
            return Ok(());
        }
        let rooms = self.rooms.clone();
        tokio::spawn(async move {
            match tokio::time::timeout(SYNC_TIMEOUT, rooms.serve_sync(connection, remote)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    debug!(peer = %remote, error = %format!("{error:#}"), "sync exchange failed")
                }
                Err(_) => debug!(peer = %remote, "sync exchange timed out"),
            }
        });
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

/// The gossip handler wrapper: rejects untrusted peers before delegating.
///
/// This is a nuisance filter only — gossip relays for its neighbors and has no
/// access control, so the ciphertext, not this check, keeps non-members out.
#[derive(Debug)]
pub struct GossipGuard {
    rooms: Arc<Rooms>,
}

impl ProtocolHandler for GossipGuard {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let remote = PeerId::from_public_key(connection.remote_id());
        if !self.rooms.is_trusted(remote).await {
            debug!(peer = %remote, "refusing a gossip connection from an untrusted peer");
            return Ok(());
        }
        ProtocolHandler::accept(&self.rooms.gossip, connection).await
    }
}

/// Writes one author's entries as one or more bounded `Entries` frames.
///
/// The byte budget is checked against each entry's encoded length so a frame is
/// never larger than [`SYNC_FRAME_BUDGET`], comfortably below the reader's
/// [`MAX_FRAME`]. A single entry that alone exceeds the budget is still written
/// on its own (entries cannot be split), and `write_json_frame` refuses a frame
/// over the reader's limit rather than emitting one the peer must reject.
async fn write_entries(
    send: &mut iroh::endpoint::SendStream,
    sender: PeerId,
    entries: Vec<Message>,
) -> Result<()> {
    let mut batch: Vec<Message> = Vec::new();
    let mut bytes = 0usize;
    for entry in entries {
        let len = serde_json::to_vec(&entry)
            .context("encoding a sync entry")?
            .len();
        if !batch.is_empty()
            && (batch.len() >= SYNC_ENTRIES_PER_FRAME || bytes + len > SYNC_FRAME_BUDGET)
        {
            write_json_frame(
                send,
                &SyncFrame::Entries {
                    sender,
                    entries: std::mem::take(&mut batch),
                },
            )
            .await?;
            bytes = 0;
        }
        bytes += len;
        batch.push(entry);
    }
    if !batch.is_empty() {
        write_json_frame(
            send,
            &SyncFrame::Entries {
                sender,
                entries: batch,
            },
        )
        .await?;
    }
    Ok(())
}

/// Writes one length-delimited JSON frame without closing the stream.
///
/// Unlike the DM framing helper, a sync exchange writes several frames on one
/// stream, so closing the send side is left to the caller. A frame larger than
/// the reader's [`MAX_FRAME`] is refused here rather than sent to be dropped.
async fn write_json_frame<T: serde::Serialize>(
    send: &mut iroh::endpoint::SendStream,
    frame: &T,
) -> Result<()> {
    let bytes = serde_json::to_vec(frame).context("encoding a sync frame")?;
    if bytes.len() > MAX_FRAME {
        bail!("sync frame exceeds the size limit");
    }
    let len = u32::try_from(bytes.len()).context("sync frame exceeds the size limit")?;
    send.write_all(&len.to_be_bytes())
        .await
        .context("writing a frame header")?;
    send.write_all(&bytes).await.context("writing a frame")?;
    Ok(())
}

/// Reads one length-delimited JSON frame.
async fn read_json_frame<T: serde::de::DeserializeOwned>(
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<T> {
    let bytes = read_frame(recv).await.context("reading a frame")?;
    serde_json::from_slice(&bytes).context("decoding a sync frame")
}
