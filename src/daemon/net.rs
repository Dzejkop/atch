//! The iroh endpoint, the request router and the DM delivery tasks.
//!
//! Two directions meet here:
//!
//! * **Inbound** — [`DmHandler`] accepts a connection, gates it on the trusted
//!   set, then binds each envelope's authorship to the authenticated peer with
//!   [`Envelope::verify_from`]. Accepted messages are stored idempotently and
//!   published on the bus before the ack is written. An untrusted peer may only
//!   deliver an accept handshake ([`MessageKind::PeerAccept`]) that redeems an
//!   invite we issued; that is what authorizes trusting it.
//! * **Outbound** — [`spawn_outbox`] drains the outbox, dials each peer by its
//!   stored ticket, waits for the ack and either marks the message delivered or
//!   reschedules it with bounded exponential backoff.
//!
//! Hermetic operation is selected with [`RelaySetting`]: `disabled` binds with
//! the `Minimal` preset, no relays and no address lookup, so peers connect only
//! through the direct addresses carried in their tickets.

use std::{
    fmt, io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use iroh::{
    Endpoint, RelayMode, SecretKey,
    endpoint::{Connection, NetReportConfig, RecvStream, SendStream, VarInt, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use iroh_tickets::endpoint::EndpointTicket;
use iroh_gossip::net::Gossip;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    task::JoinHandle,
    time::MissedTickBehavior,
};
use tracing::{debug, warn};

use crate::{
    bus::EventBus,
    daemon::{
        Shutdown,
        protocol::{ALPN, Ack, Envelope, MessageBody, VERSION},
        rooms::Rooms,
    },
    db::{Db, outbox::OutboxEntry},
    invite::AcceptHandshake,
    ipc::Event,
    model::{Channel, ChannelKey, Message, MessageId, MessageKind, PeerId, Timestamp},
    room::RoomTicket,
};

/// Environment variable selecting the iroh preset.
pub const RELAY_ENV: &str = "ATCH_RELAY";

/// How long to wait for a home relay before giving up, when relays are enabled.
const ONLINE_TIMEOUT: Duration = Duration::from_secs(10);

/// Largest frame we will accept, in bytes.
pub(crate) const MAX_FRAME: usize = 16 * 1024 * 1024;

/// How long a single inbound frame may take to arrive, covering the header and
/// the body, so a peer that sends only a length header cannot pin the handler.
const FRAME_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Largest chunk read at once while assembling a frame.
const FRAME_CHUNK: usize = 16 * 1024;

/// How often the outbox worker looks for due entries.
const OUTBOX_TICK: Duration = Duration::from_millis(250);

/// How many outbox entries one tick will attempt.
const OUTBOX_BATCH: u32 = 32;

/// Upper bound on a single delivery, covering dial, write and ack.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(3);

/// First backoff delay after a failed attempt, in seconds.
const BACKOFF_BASE_SECS: u64 = 1;

/// Largest backoff delay, in seconds.
const BACKOFF_CAP_SECS: u64 = 60;

/// Attempts after which a message is left undelivered rather than retried.
const MAX_ATTEMPTS: i64 = 12;

/// How far into the future a given-up entry is scheduled, so it stops being claimed.
const GIVE_UP_SECONDS: i64 = 10 * 365 * 24 * 60 * 60;

// ---------------------------------------------------------------------------
// Endpoint construction
// ---------------------------------------------------------------------------

/// Which set of iroh defaults to bind with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RelaySetting {
    /// No relays, no discovery and no probes: direct addresses only.
    Disabled,
    /// The n0 defaults: DNS/pkarr discovery plus n0 relays.
    #[default]
    N0,
}

impl RelaySetting {
    /// Parses an [`RELAY_ENV`] value.
    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "disabled" => Ok(RelaySetting::Disabled),
            "n0" => Ok(RelaySetting::N0),
            other => bail!("unknown {RELAY_ENV} value `{other}`; expected `disabled` or `n0`"),
        }
    }

    /// Reads [`RELAY_ENV`], defaulting to [`RelaySetting::N0`].
    pub fn from_env() -> Result<Self> {
        match std::env::var(RELAY_ENV) {
            Ok(raw) => Self::parse(&raw),
            Err(_) => Ok(RelaySetting::default()),
        }
    }

    /// Whether relays and discovery are off.
    pub const fn is_disabled(self) -> bool {
        matches!(self, RelaySetting::Disabled)
    }
}

/// Binds an endpoint with `secret`'s identity under the chosen preset.
///
/// `bind_addr` restricts the endpoint to a single IPv4 socket; that is what
/// makes a ticket's direct addresses reproducible across an `atch init` and a
/// later `atch daemon start`. When absent, the platform defaults are used.
pub async fn build_endpoint(
    secret: &SecretKey,
    relay: RelaySetting,
    bind_addr: Option<SocketAddr>,
) -> Result<Endpoint> {
    let mut builder = match relay {
        RelaySetting::N0 => Endpoint::builder(presets::N0),
        RelaySetting::Disabled => Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .net_report_config(NetReportConfig::minimal()),
    };
    builder = builder.secret_key(secret.clone());
    if let Some(addr) = bind_addr {
        builder = builder
            .clear_ip_transports()
            .bind_addr(addr)
            .map_err(|error| anyhow!("invalid bind address {addr}: {error}"))?;
    }
    builder
        .bind()
        .await
        .map_err(|error| anyhow!("failed to bind the iroh endpoint: {error}"))
}

/// The UDP port an endpoint actually bound for IPv4, if any.
pub fn bound_ipv4_port(endpoint: &Endpoint) -> Option<u16> {
    endpoint
        .bound_sockets()
        .into_iter()
        .find(SocketAddr::is_ipv4)
        .map(|addr| addr.port())
}

/// Reads the persisted endpoint port, if one was recorded.
pub fn read_port(path: &Path) -> Option<u16> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Records the endpoint port with 0600 permissions.
pub fn write_port(path: &Path, port: u16) -> io::Result<()> {
    std::fs::write(path, port.to_string())?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

/// Binds an endpoint, preferring the port recorded in `port_file`.
///
/// An explicit `bind_addr` (tests) wins. When neither is set, an ephemeral IPv4
/// socket is used. If the recorded port is taken, the endpoint falls back to an
/// ephemeral one. Unless `bind_addr` was explicit, the bound IPv4 port is
/// written back, so a ticket printed by `atch init` keeps pointing at the daemon.
pub async fn bind_endpoint(
    secret: &SecretKey,
    relay: RelaySetting,
    bind_addr: Option<SocketAddr>,
    port_file: &Path,
) -> Result<Endpoint> {
    let recorded = bind_addr.or_else(|| {
        read_port(port_file).map(|port| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port))
    });
    let requested =
        recorded.unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0));
    let endpoint = match build_endpoint(secret, relay, Some(requested)).await {
        Ok(endpoint) => endpoint,
        Err(error) if recorded.is_some() => {
            warn!(error = %error, "could not bind the recorded endpoint port; using an ephemeral one");
            build_endpoint(
                secret,
                relay,
                Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)),
            )
            .await
            .context("binding the endpoint")?
        }
        Err(error) => return Err(error).context("binding the endpoint"),
    };
    if bind_addr.is_none()
        && let Some(port) = bound_ipv4_port(&endpoint)
        && let Err(error) = write_port(port_file, port)
    {
        warn!(error = %error, "could not record the endpoint port");
    }
    Ok(endpoint)
}

/// Waits for a home relay, but only when relays are enabled.
///
/// With [`RelaySetting::Disabled`] there is never a relay to wait for, so this
/// returns immediately instead of hanging.
pub async fn wait_online(endpoint: &Endpoint, relay: RelaySetting) {
    if relay.is_disabled() {
        return;
    }
    let _ = tokio::time::timeout(ONLINE_TIMEOUT, endpoint.online()).await;
}

// ---------------------------------------------------------------------------
// Wire framing
// ---------------------------------------------------------------------------

/// Writes one length-delimited frame and closes the send side.
///
/// Frames larger than [`MAX_FRAME`] are rejected before writing to the stream.
pub(crate) async fn write_frame(stream: &mut SendStream, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame exceeds the size limit",
        ));
    }
    let len = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame exceeds the size limit"))?;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(io::Error::other)?;
    stream.write_all(bytes).await.map_err(io::Error::other)?;
    stream.finish().map_err(io::Error::other)?;
    Ok(())
}

/// Reads one length-delimited frame, growing the buffer only as bytes arrive.
///
/// The whole read is bounded by [`FRAME_READ_TIMEOUT`]: a peer that sends a
/// length header and then stalls is dropped rather than pinning the task and
/// the allocation its header claimed.
pub(crate) async fn read_frame<R: AsyncRead + Unpin>(stream: &mut R) -> io::Result<Vec<u8>> {
    read_frame_with_timeout(stream, FRAME_READ_TIMEOUT).await
}

async fn read_frame_with_timeout<R: AsyncRead + Unpin>(
    stream: &mut R,
    limit: Duration,
) -> io::Result<Vec<u8>> {
    match tokio::time::timeout(limit, read_frame_body(stream)).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "reading a frame timed out",
        )),
    }
}

async fn read_frame_body<R: AsyncRead + Unpin>(stream: &mut R) -> io::Result<Vec<u8>> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds the size limit",
        ));
    }
    let mut body = Vec::with_capacity(len.min(FRAME_CHUNK));
    let mut chunk = [0u8; FRAME_CHUNK];
    while body.len() < len {
        let want = (len - body.len()).min(FRAME_CHUNK);
        let read = stream.read(&mut chunk[..want]).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the frame ended before its length was reached",
            ));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Ok(body)
}

// ---------------------------------------------------------------------------
// Envelope <-> message
// ---------------------------------------------------------------------------

/// Rebuilds the wire envelope for a stored message so it can be (re)delivered.
///
/// The stored signature covers exactly these fields, so the rebuilt envelope
/// verifies on the far side without re-signing. A room entry is addressed to its
/// own author (`to = from`): the `to` field carries no routing meaning for a
/// room, but keeping it deterministic preserves the canonical encoding that the
/// id and signature cover (see `daemon::protocol`).
pub fn envelope_from_message(message: &Message) -> Result<Envelope> {
    let (channel, to) = match message.room_id {
        Some(room_id) => (Channel::Room { room_id }, message.sender_id),
        None => (
            Channel::Dm,
            message
                .recipient_id
                .context("a DM envelope needs a recipient")?,
        ),
    };
    Ok(Envelope {
        v: VERSION,
        id: message.id,
        from: message.sender_id,
        to,
        channel,
        msg: MessageBody {
            kind: message.kind,
            body: message.body.clone(),
            blob_hash: message.blob_hash.clone(),
        },
        lamport: message.lamport,
        ts: message.ts,
        nonce: message.nonce,
        sig: message.sig,
    })
}

/// Validates an inbound envelope and builds the row we store.
fn message_for_local(envelope: &Envelope, local: PeerId) -> Result<Message> {
    if envelope.to != local {
        bail!("envelope is addressed to {}, not us", envelope.to);
    }
    if !matches!(envelope.channel, Channel::Dm) {
        bail!("a room envelope is not accepted on the DM channel");
    }
    Ok(envelope.to_message())
}

// ---------------------------------------------------------------------------
// Outbound delivery
// ---------------------------------------------------------------------------

/// Dials `ticket`, sends `envelope` and waits for the recipient's ack.
///
/// The caller is responsible for bounding this with a timeout.
pub async fn deliver(
    endpoint: &Endpoint,
    ticket: &EndpointTicket,
    envelope: &Envelope,
) -> Result<()> {
    let remote = ticket.endpoint_addr().id;
    let connection = endpoint
        .connect(ticket.clone(), ALPN)
        .await
        .with_context(|| format!("dialing {remote} failed"))?;

    let (mut send, _recv) = connection
        .open_bi()
        .await
        .context("opening a stream to the peer")?;
    let bytes = serde_json::to_vec(envelope).context("encoding the envelope")?;
    write_frame(&mut send, &bytes)
        .await
        .context("sending the envelope")?;

    let mut ack_stream = connection
        .accept_uni()
        .await
        .context("the peer never acknowledged the message")?;
    let ack_bytes = read_frame(&mut ack_stream)
        .await
        .context("reading the ack")?;
    let ack: Ack = serde_json::from_slice(&ack_bytes).context("decoding the ack")?;
    if ack.ack != envelope.id {
        bail!(
            "the peer acknowledged {} but we sent {}",
            ack.ack,
            envelope.id
        );
    }
    connection.close(VarInt::from_u32(0), b"ok");
    Ok(())
}

/// The delay before attempt number `attempts` (1-based), doubling up to a cap.
pub fn backoff_delay(attempts: i64) -> Duration {
    Duration::from_secs(backoff_seconds(attempts))
}

fn backoff_seconds(attempts: i64) -> u64 {
    let shift = (attempts.max(1) - 1).min(20) as u32;
    BACKOFF_BASE_SECS
        .saturating_mul(1u64 << shift)
        .min(BACKOFF_CAP_SECS)
}

/// When attempt number `attempts` should next run.
///
/// [`Timestamp`] is whole-second, so the schedule is in seconds and always at
/// least one, which keeps a failed delivery from being retried immediately.
fn next_attempt_at(attempts: i64, now: Timestamp) -> Timestamp {
    let seconds = if attempts >= MAX_ATTEMPTS {
        GIVE_UP_SECONDS
    } else {
        backoff_seconds(attempts) as i64
    };
    Timestamp::from_unix_seconds(now.unix_seconds() + seconds).unwrap_or(now)
}

/// Spawns the outbox worker.
pub fn spawn_outbox(db: Arc<Db>, endpoint: Endpoint, shutdown: Shutdown) -> JoinHandle<()> {
    tokio::spawn(async move {
        OutboxWorker {
            db,
            endpoint,
            shutdown,
        }
        .run()
        .await
    })
}

struct OutboxWorker {
    db: Arc<Db>,
    endpoint: Endpoint,
    shutdown: Shutdown,
}

impl OutboxWorker {
    async fn run(self) {
        let mut ticker = tokio::time::interval(OUTBOX_TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.shutdown.wait() => break,
                _ = ticker.tick() => {}
            }
            let due = match self
                .db
                .claim_due_outbox(Timestamp::now(), OUTBOX_BATCH)
                .await
            {
                Ok(due) => due,
                Err(error) => {
                    warn!(error = %error, "could not read the outbox");
                    continue;
                }
            };
            for entry in due {
                if self.shutdown.is_triggered() {
                    return;
                }
                self.attempt(&entry).await;
            }
        }
    }

    async fn attempt(&self, entry: &OutboxEntry) {
        match tokio::time::timeout(DELIVERY_TIMEOUT, self.deliver(entry)).await {
            Ok(Ok(())) => {
                let now = Timestamp::now();
                if let Err(error) = self
                    .db
                    .mark_delivered(entry.message_id, entry.peer_id, now)
                    .await
                {
                    warn!(error = %error, "could not record an acknowledgement");
                }
            }
            Ok(Err(error)) => {
                debug!(peer = %entry.peer_id, error = %format!("{error:#}"), "delivery failed");
                self.reschedule(entry).await;
            }
            Err(_elapsed) => {
                debug!(peer = %entry.peer_id, "delivery timed out");
                self.reschedule(entry).await;
            }
        }
    }

    async fn deliver(&self, entry: &OutboxEntry) -> Result<()> {
        let message = self
            .db
            .message(entry.message_id)
            .await
            .context("loading the message")?
            .context("the queued message is gone")?;
        let peer = self
            .db
            .peer(entry.peer_id)
            .await
            .context("loading the peer")?
            .context("the queued peer is gone")?;
        let ticket = peer.ticket.context("no ticket is stored for this peer")?;
        let envelope = envelope_from_message(&message)?;
        deliver(&self.endpoint, &ticket, &envelope).await
    }

    async fn reschedule(&self, entry: &OutboxEntry) {
        let attempts = entry.attempts + 1;
        let now = Timestamp::now();
        if attempts >= MAX_ATTEMPTS {
            warn!(
                message = %entry.message_id,
                peer = %entry.peer_id,
                "giving up on a message after {attempts} attempts"
            );
        }
        let next = next_attempt_at(attempts, now);
        if let Err(error) = self
            .db
            .bump_outbox_attempt(entry.message_id, entry.peer_id, next)
            .await
        {
            warn!(error = %error, "could not reschedule a delivery");
        }
    }
}

// ---------------------------------------------------------------------------
// Inbound handler
// ---------------------------------------------------------------------------

/// Spawns the router that accepts direct messages and room gossip.
pub fn spawn_router(
    endpoint: Endpoint,
    db: Arc<Db>,
    bus: Arc<EventBus<Event>>,
    local: PeerId,
    shutdown: Shutdown,
    rooms: Arc<Rooms>,
    gossip: Gossip,
) -> Router {
    let handler = DmHandler {
        db,
        bus,
        local,
        shutdown,
        rooms,
    };
    Router::builder(endpoint)
        .accept(ALPN, handler)
        .accept(iroh_gossip::ALPN, gossip)
        .spawn()
}

struct DmHandler {
    db: Arc<Db>,
    bus: Arc<EventBus<Event>>,
    local: PeerId,
    shutdown: Shutdown,
    rooms: Arc<Rooms>,
}

impl fmt::Debug for DmHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DmHandler")
            .field("local", &self.local)
            .finish_non_exhaustive()
    }
}

impl ProtocolHandler for DmHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        // `incoming_filter` cannot see the peer id, so the trust gate lives here.
        let remote = PeerId::from_public_key(connection.remote_id());
        if !self.is_trusted(remote).await {
            // An untrusted peer gets exactly one frame, and only an accept
            // handshake that redeems one of our invites is honoured; anything
            // else is dropped.
            self.accept_handshake(&connection, remote).await;
            return Ok(());
        }
        let _ = self.db.set_peer_last_seen(remote, Timestamp::now()).await;

        loop {
            tokio::select! {
                _ = self.shutdown.wait() => break,
                closed = connection.closed() => {
                    let _ = closed;
                    break;
                }
                accepted = connection.accept_bi() => {
                    let Ok((_send, mut recv)) = accepted else { break };
                    match self.ingest(&mut recv, remote, true).await {
                        Ok(id) => self.ack(&connection, id).await,
                        Err(error) => {
                            warn!(peer = %remote, error = %format!("{error:#}"), "rejected an inbound envelope");
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

impl DmHandler {
    /// Reads one frame from an untrusted peer and trusts it if it is a valid
    /// accept handshake.
    ///
    /// Runs outside the main loop and never stores a user message: an untrusted
    /// peer can only ever deliver its own [`MessageKind::PeerAccept`].
    async fn accept_handshake(&self, connection: &Connection, remote: PeerId) {
        let Ok(Ok((_send, mut recv))) =
            tokio::time::timeout(FRAME_READ_TIMEOUT, connection.accept_bi()).await
        else {
            return;
        };
        match self.ingest(&mut recv, remote, false).await {
            Ok(id) => {
                self.ack(connection, id).await;
                // Hold the connection until the caller closes it, so the ack is
                // not discarded by an immediate close on our side.
                let _ = connection.closed().await;
            }
            Err(error) => {
                debug!(peer = %remote, error = %format!("{error:#}"), "dropped an untrusted peer's frame");
            }
        }
    }

    async fn is_trusted(&self, peer: PeerId) -> bool {
        match self.db.is_trusted(peer).await {
            Ok(trusted) => trusted,
            Err(error) => {
                warn!(error = %error, "could not read the trust state");
                false
            }
        }
    }

    /// Verifies and stores one envelope, returning its id for the ack.
    ///
    /// With `trusted` false the only kind that may pass is a
    /// [`MessageKind::PeerAccept`] handshake, which trusts the sender.
    async fn ingest(
        &self,
        recv: &mut RecvStream,
        remote: PeerId,
        trusted: bool,
    ) -> Result<MessageId> {
        let bytes = read_frame(recv)
            .await
            .context("reading the envelope frame")?;
        let envelope: Envelope = serde_json::from_slice(&bytes).context("decoding the envelope")?;
        envelope
            .verify_from(remote)
            .context("the envelope did not verify")?;
        let message = message_for_local(&envelope, self.local)?;
        if !trusted && message.kind != MessageKind::PeerAccept {
            bail!("refusing a message from an untrusted peer");
        }
        match message.kind {
            MessageKind::File => {
                crate::attachment::Attachment::validate(
                    &message.body,
                    message.blob_hash.as_deref(),
                )
                .context("validating the attachment")?;
            }
            MessageKind::PeerAccept => self.trust_handshake(&message.body, remote).await?,
            MessageKind::Text | MessageKind::RoomInvite => {}
        }
        let channel = ChannelKey::dm(self.local, remote);
        let inserted = self
            .db
            .insert_message(&message, channel)
            .await
            .context("storing the message")?;
        match message.kind {
            // The body is a room ticket; installing the room is idempotent, so a
            // replayed invite is handled the same as a new one. Invites and
            // handshakes are never published, so they do not appear in `recv` or
            // subscriptions.
            MessageKind::RoomInvite => self.install_invite(&message.body, remote).await,
            MessageKind::PeerAccept => {}
            MessageKind::Text | MessageKind::File => {
                if let Some(seq) = inserted {
                    let mut stored = message;
                    stored.seq = seq;
                    if let Ok(event) = Event::message(&stored) {
                        self.bus.publish(event);
                    }
                }
            }
        }
        Ok(envelope.id)
    }

    /// Trusts the sender of an accept handshake that redeemed one of our invites.
    ///
    /// The handshake carries the invite token and the sender's own endpoint
    /// ticket, so we only trust a peer that proves it redeemed an invite we
    /// issued; the ticket is authenticated by the connection's peer id.
    async fn trust_handshake(&self, body: &str, from: PeerId) -> Result<()> {
        let handshake: AcceptHandshake =
            serde_json::from_str(body).context("an accept handshake did not decode")?;
        if PeerId::from_public_key(handshake.ticket.endpoint_addr().id) != from {
            bail!("an accept handshake carried a ticket for a different peer");
        }
        let invite = self
            .db
            .invite(handshake.token)
            .await
            .context("looking up the redeemed invite")?
            .context("the accept handshake did not redeem a known invite")?;
        if !invite.is_live(Timestamp::now()) {
            bail!("the redeemed invite has expired");
        }
        // An invite names nobody; the peer is named later with `peer rename`.
        self.db
            .accept_peer(from, None, Some(handshake.ticket.clone()))
            .await
            .context("trusting the invited peer")?;
        self.rooms.remember_ticket(&handshake.ticket);
        Ok(())
    }

    /// Parses a room invite and installs the room, logging rather than failing
    /// the ack when the ticket is unusable.
    async fn install_invite(&self, body: &str, from: PeerId) {
        match body.parse::<RoomTicket>() {
            Ok(ticket) => {
                if let Err(error) = self.rooms.accept_invite(ticket, from).await {
                    warn!(error = %format!("{error:#}"), "could not install an invited room");
                }
            }
            Err(error) => warn!(error = %error, "a room invite did not parse"),
        }
    }

    async fn ack(&self, connection: &Connection, id: MessageId) {
        let Ok(mut stream) = connection.open_uni().await else {
            return;
        };
        let Ok(bytes) = serde_json::to_vec(&Ack::new(id)) else {
            return;
        };
        if let Err(error) = write_frame(&mut stream, &bytes).await {
            warn!(error = %error, "could not send an ack");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{MessageKind, Nonce};
    use iroh::{EndpointAddr, SecretKey, TransportAddr};

    fn peer() -> PeerId {
        PeerId::from_public_key(SecretKey::generate().public())
    }

    fn stored_dm() -> (Message, PeerId) {
        let key = SecretKey::generate();
        let from = PeerId::from_public_key(key.public());
        let to = peer();
        let envelope = crate::daemon::protocol::Draft::new(
            from,
            to,
            Channel::Dm,
            MessageBody::text("hello"),
            3,
            Timestamp::parse("2026-09-21T12:00:00Z").unwrap(),
            Nonce::generate().unwrap(),
        )
        .seal(&key);
        (message_for_local(&envelope, to).unwrap(), to)
    }

    #[test]
    fn a_rebuilt_envelope_keeps_the_id_and_verifies() {
        let (message, _) = stored_dm();
        let envelope = envelope_from_message(&message).unwrap();
        assert_eq!(envelope.id, message.id);
        assert_eq!(envelope.from, message.sender_id);
        assert_eq!(envelope.to, message.recipient_id.unwrap());
        assert!(envelope.verify().is_ok());
    }

    #[test]
    fn a_room_message_rebuilds_a_room_envelope() {
        let key = SecretKey::generate();
        let from = PeerId::from_public_key(key.public());
        let room_id = crate::model::RoomId::from_bytes([1u8; 32]);
        let envelope = crate::daemon::protocol::Draft::new(
            from,
            from,
            Channel::Room { room_id },
            MessageBody::text("sealed"),
            4,
            Timestamp::now(),
            Nonce::generate().unwrap(),
        )
        .seal(&key);

        let rebuilt = envelope_from_message(&envelope.to_message()).unwrap();
        assert_eq!(rebuilt.channel, Channel::Room { room_id });
        // A room entry is self-addressed, so the canonical bytes round-trip.
        assert_eq!(rebuilt.to, from);
        assert_eq!(rebuilt, envelope);
        assert!(rebuilt.verify().is_ok());
    }

    #[test]
    fn an_envelope_for_someone_else_is_not_stored() {
        let key = SecretKey::generate();
        let from = PeerId::from_public_key(key.public());
        let envelope = crate::daemon::protocol::Draft::new(
            from,
            peer(),
            Channel::Dm,
            MessageBody::text("hi"),
            1,
            Timestamp::now(),
            Nonce::generate().unwrap(),
        )
        .seal(&key);
        assert!(message_for_local(&envelope, peer()).is_err());
    }

    #[test]
    fn an_inbound_dm_is_addressed_to_us() {
        let (message, local) = stored_dm();
        assert_eq!(message.kind, MessageKind::Text);
        assert_eq!(message.recipient_id, Some(local));
        assert_eq!(
            message.channel_key(local),
            Some(ChannelKey::dm(local, message.sender_id))
        );
    }

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(backoff_delay(1), Duration::from_secs(1));
        assert_eq!(backoff_delay(2), Duration::from_secs(2));
        assert_eq!(backoff_delay(3), Duration::from_secs(4));
        assert_eq!(backoff_delay(0), Duration::from_secs(1));
        assert_eq!(backoff_delay(100), Duration::from_secs(BACKOFF_CAP_SECS));
        // Monotonic until the cap.
        let mut previous = Duration::ZERO;
        for attempts in 1..=12 {
            let delay = backoff_delay(attempts);
            assert!(delay >= previous);
            previous = delay;
        }
    }

    #[test]
    fn the_next_attempt_is_never_immediate() {
        let now = Timestamp::parse("2026-09-21T12:00:00Z").unwrap();
        let at = |attempts| next_attempt_at(attempts, now).unix_seconds() - now.unix_seconds();
        assert_eq!(at(1), 1, "the first retry must not be immediate");
        assert_eq!(at(2), 2);
        assert_eq!(at(3), 4);
        assert_eq!(
            at(MAX_ATTEMPTS),
            GIVE_UP_SECONDS,
            "a given-up entry stops being due"
        );
    }

    #[test]
    fn relay_setting_parses_known_values() {
        assert_eq!(
            RelaySetting::parse("disabled").unwrap(),
            RelaySetting::Disabled
        );
        assert_eq!(RelaySetting::parse("n0").unwrap(), RelaySetting::N0);
        assert!(RelaySetting::parse("sneaky").is_err());
        assert!(!RelaySetting::default().is_disabled());
    }

    #[test]
    fn the_recorded_port_round_trips() {
        let tmp = crate::testutil::TempDir::new("net-port").unwrap();
        let path = tmp.join("endpoint.port");
        assert_eq!(read_port(&path), None);
        write_port(&path, 40404).unwrap();
        assert_eq!(read_port(&path), Some(40404));
        // A corrupt file reads as "no port recorded" rather than panicking.
        std::fs::write(&path, "not a port").unwrap();
        assert_eq!(read_port(&path), None);
    }

    #[tokio::test]
    async fn a_frame_shorter_than_its_header_fails_without_allocating() {
        // A header claiming the maximum frame, then end of stream.
        let mut input: &[u8] = &(MAX_FRAME as u32).to_be_bytes();
        let error = read_frame(&mut input).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn an_over_long_frame_header_is_rejected() {
        let mut input: &[u8] = &(u32::MAX).to_be_bytes();
        let error = read_frame(&mut input).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn a_header_only_peer_times_out_instead_of_pinning_the_reader() {
        // Write the header and hold the stream open without sending the body.
        let (mut writer, mut reader) = tokio::io::duplex(64);
        tokio::io::AsyncWriteExt::write_all(&mut writer, &(MAX_FRAME as u32).to_be_bytes())
            .await
            .unwrap();

        let started = std::time::Instant::now();
        let error = read_frame_with_timeout(&mut reader, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the read must not block on the claimed length"
        );
    }

    async fn connected_endpoints() -> (Endpoint, Endpoint, Connection, Connection) {
        let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let server = build_endpoint(
            &SecretKey::generate(),
            RelaySetting::Disabled,
            Some(bind_addr),
        )
        .await
        .unwrap();
        server.set_alpns(vec![ALPN.to_vec()]);
        let client = build_endpoint(
            &SecretKey::generate(),
            RelaySetting::Disabled,
            Some(bind_addr),
        )
        .await
        .unwrap();
        let server_addr = EndpointAddr::from_parts(
            server.id(),
            server.bound_sockets().into_iter().map(TransportAddr::Ip),
        );

        let (client_connection, server_connection) =
            tokio::join!(client.connect(server_addr, ALPN), async {
                server
                    .accept()
                    .await
                    .unwrap()
                    .await
                    .map_err(anyhow::Error::from)
            });
        (
            client,
            server,
            client_connection.unwrap(),
            server_connection.unwrap(),
        )
    }

    #[tokio::test]
    async fn writing_a_maximum_size_frame_writes_its_prefix_and_body() {
        let (client, server, client_connection, server_connection) = connected_endpoints().await;
        let payload = vec![7u8; MAX_FRAME];
        let mut send = client_connection.open_uni().await.unwrap();
        let (written, framed) = tokio::join!(write_frame(&mut send, &payload), async {
            let mut receive = server_connection.accept_uni().await.unwrap();
            receive.read_to_end(MAX_FRAME + 4).await.unwrap()
        });
        written.unwrap();
        assert_eq!(&framed[..4], &(MAX_FRAME as u32).to_be_bytes());
        assert_eq!(&framed[4..], payload);

        client.close().await;
        server.close().await;
    }

    #[tokio::test]
    async fn writing_a_frame_over_the_limit_writes_nothing() {
        let (client, server, client_connection, server_connection) = connected_endpoints().await;
        let payload = vec![7u8; MAX_FRAME + 1];
        let mut send = client_connection.open_uni().await.unwrap();

        let error = write_frame(&mut send, &payload).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        send.finish().unwrap();

        let mut receive = server_connection.accept_uni().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), receive.read_to_end(MAX_FRAME))
                .await
                .unwrap()
                .unwrap()
                .is_empty()
        );

        client.close().await;
        server.close().await;
    }

    #[tokio::test]
    async fn a_frame_round_trips_in_chunks() {
        let payload = vec![7u8; FRAME_CHUNK + 5];
        let mut framed = Vec::new();
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&payload);

        let mut input: &[u8] = &framed;
        assert_eq!(read_frame(&mut input).await.unwrap(), payload);
    }
}
