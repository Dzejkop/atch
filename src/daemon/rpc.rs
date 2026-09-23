//! The daemon's Unix-socket RPC server.
//!
//! One NDJSON line per message, over [`tokio_util::codec::LinesCodec`]. Each
//! connection is handled concurrently: a request produces a [`Response`], while
//! `recv --wait` and `subscribe` keep the connection open and push [`Event`]
//! frames from the bus. A malformed line yields an error response rather than a
//! dropped or hung connection.
//!
//! Stale sockets are reclaimed by probing with `connect()`: a live daemon
//! refuses to be displaced, a refused connection means the file is a leftover
//! and only then is it removed.

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use iroh::Endpoint;
use iroh_tickets::endpoint::EndpointTicket;
use serde::Serialize;
use serde_json::Value;
use tokio::{
    net::{UnixListener, UnixStream},
    sync::broadcast::error::RecvError,
    task::JoinHandle,
};
use tokio_util::codec::{Framed, LinesCodec};
use tracing::{debug, warn};

use crate::{
    attachment::Attachment,
    bus::EventBus,
    crypto::{RoomSecret, open_message},
    daemon::{
        Shutdown,
        protocol::{Draft, MessageBody},
        rooms::Rooms,
    },
    db::{Db, identity::Identity, messages, outbox},
    ipc::{
        AcceptParams, AcceptResult, BroadcastFileParams, BroadcastParams, BroadcastResult,
        DaemonState, ErrorKind, Event, EventKind, Frame, IdentityResult, MAX_LINE, Method,
        PeersResult, RecvParams, RecvResult, Request, Response, RoomCreateParams, RoomInviteParams,
        RoomInviteResult, RoomJoinParams, RoomLeaveResult, RoomListResult, RoomNameParams,
        RoomResult, RoomSummary, RpcError, SendFileParams, SendParams, SendResult, StatusResult,
        SubscribeParams,
    },
    model::{
        Channel, ChannelKey, Message, MessageId, MessageKind, Nonce, PeerAlias, PeerId, Room,
        RoomId, RoomName, Target, Timestamp, TrustState,
    },
    room::RoomTicket,
};

/// Messages one `recv` will drain before returning.
const RECV_LIMIT: u32 = 1024;

/// The shared state every connection reads from.
pub struct RpcState {
    /// The store.
    pub db: Arc<Db>,
    /// The event fan-out.
    pub bus: Arc<EventBus<Event>>,
    /// This node's identity.
    pub identity: Identity,
    /// The bound endpoint, used to build the advertised ticket.
    pub endpoint: Endpoint,
    /// The room service: gossip topics, the log sync and room installation.
    pub rooms: Arc<Rooms>,
    /// When the daemon started.
    pub started: Instant,
    /// The shutdown signal, triggered by the `stop` method.
    pub shutdown: Shutdown,
}

type Sink = SplitSink<Framed<UnixStream, LinesCodec>, String>;
type Frames = SplitStream<Framed<UnixStream, LinesCodec>>;

// ---------------------------------------------------------------------------
// Socket lifecycle
// ---------------------------------------------------------------------------

/// What a socket file's `connect()` probe implies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SocketProbe {
    /// No socket file is present.
    Missing,
    /// Something is listening: do not disturb it.
    Live,
    /// The file is a leftover from a crashed daemon.
    Stale,
    /// The probe was inconclusive; treat the socket as live to be safe.
    Unknown,
}

/// Classifies a `connect()` probe against an existing socket file.
pub fn classify_probe(exists: bool, connect: Result<(), io::ErrorKind>) -> SocketProbe {
    if !exists {
        return SocketProbe::Missing;
    }
    match connect {
        Ok(()) => SocketProbe::Live,
        Err(io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset) => {
            SocketProbe::Stale
        }
        Err(io::ErrorKind::NotFound) => SocketProbe::Missing,
        Err(_) => SocketProbe::Unknown,
    }
}

/// Binds the RPC socket, reclaiming a stale one but never a live daemon's.
pub async fn bind_socket(path: &Path) -> Result<UnixListener> {
    if path.exists() {
        let probe = classify_probe(
            true,
            UnixStream::connect(path)
                .await
                .map(|_| ())
                .map_err(|error| error.kind()),
        );
        match probe {
            SocketProbe::Live => bail!("another daemon is already listening on {}", path.display()),
            SocketProbe::Unknown => bail!(
                "cannot tell whether {} belongs to a live daemon",
                path.display()
            ),
            SocketProbe::Stale => {
                fs::remove_file(path)
                    .with_context(|| format!("removing the stale socket {}", path.display()))?;
            }
            SocketProbe::Missing => {}
        }
    }
    let listener = UnixListener::bind(path)
        .with_context(|| format!("binding the RPC socket {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
        .with_context(|| format!("tightening the RPC socket {}", path.display()))?;
    Ok(listener)
}

/// Spawns the accept loop; it stops when the shutdown signal fires.
pub fn spawn(listener: UnixListener, state: Arc<RpcState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = state.shutdown.wait() => break,
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        let state = state.clone();
                        tokio::spawn(handle_connection(stream, state));
                    }
                    Err(error) => warn!(error = %error, "accepting an RPC connection failed"),
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Connection handling
// ---------------------------------------------------------------------------

async fn handle_connection(stream: UnixStream, state: Arc<RpcState>) {
    let framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_LINE));
    let (mut sink, mut frames) = framed.split();

    loop {
        let line = tokio::select! {
            _ = state.shutdown.wait() => break,
            next = frames.next() => match next {
                None => break,
                Some(Err(error)) => {
                    debug!(error = %error, "the RPC client sent an unreadable line");
                    break;
                }
                Some(Ok(line)) => line,
            }
        };
        if line.trim().is_empty() {
            continue;
        }

        let request: Request = match serde_json::from_str(&line) {
            Ok(request) => request,
            Err(error) => {
                let response = Response::error(
                    None,
                    RpcError::invalid_request(format!("malformed request: {error}")),
                );
                if write_value(&mut sink, &response).await.is_err() {
                    break;
                }
                continue;
            }
        };

        if let Err(error) = dispatch(&state, request, &mut sink, &mut frames).await {
            debug!(error = %error, "an RPC connection ended");
            break;
        }
    }
}

async fn write_value(sink: &mut Sink, value: &impl Serialize) -> io::Result<()> {
    let line = serde_json::to_string(value).map_err(io::Error::other)?;
    sink.send(line).await.map_err(io::Error::other)
}

async fn dispatch(
    state: &RpcState,
    request: Request,
    sink: &mut Sink,
    frames: &mut Frames,
) -> io::Result<()> {
    let id = request.id;
    let method = request.method.clone();
    let result: Result<Value, RpcError> = match method {
        Method::Identity => identity(state).await,
        Method::Status => status(state).await,
        Method::Peers => peers(state).await,
        Method::Accept => accept(state, &request).await,
        Method::Send => send(state, &request).await,
        Method::SendFile => send_file(state, &request).await,
        Method::Broadcast => broadcast(state, &request).await,
        Method::BroadcastFile => broadcast_file(state, &request).await,
        Method::RoomCreate => room_create(state, &request).await,
        Method::RoomList => room_list(state).await,
        Method::RoomInvite => room_invite(state, &request).await,
        Method::RoomJoin => room_join(state, &request).await,
        Method::RoomShow => room_show(state, &request).await,
        Method::RoomLeave => room_leave(state, &request).await,
        Method::Ping => Ok(Value::Null),
        Method::Stop => {
            state.shutdown.trigger();
            Ok(Value::Null)
        }
        Method::Recv => return recv(state, request, sink, frames).await,
        Method::Subscribe => return subscribe(state, request, sink, frames).await,
        Method::History => history(state).await,
        Method::Other(name) => Err(RpcError::not_implemented(format!(
            "method `{name}` is not implemented by this daemon"
        ))),
    };
    let response = match result {
        Ok(value) => Response::ok(id, value),
        Err(error) => Response::error(id, error),
    };
    write_value(sink, &response).await
}

// ---------------------------------------------------------------------------
// Simple methods
// ---------------------------------------------------------------------------

fn internal(error: impl std::fmt::Display) -> RpcError {
    RpcError::internal(error.to_string())
}

fn to_value<T: Serialize>(value: T) -> Result<Value, RpcError> {
    serde_json::to_value(value)
        .map_err(|error| RpcError::internal(format!("encoding a result failed: {error}")))
}

fn params<T: serde::de::DeserializeOwned>(request: &Request, method: &str) -> Result<T, RpcError> {
    request
        .params()
        .map_err(|error| RpcError::invalid_request(format!("invalid `{method}` params: {error}")))
}

async fn identity(state: &RpcState) -> Result<Value, RpcError> {
    let name = match state.db.identity().await {
        Ok(Some(identity)) => identity.name,
        Ok(None) => state.identity.name.clone(),
        Err(error) => return Err(internal(error)),
    };
    to_value(IdentityResult {
        peer_id: state.identity.peer_id,
        name,
        ticket: EndpointTicket::new(state.endpoint.addr()),
    })
}

async fn history(state: &RpcState) -> Result<Value, RpcError> {
    let messages = state
        .db
        .list_recent_messages(RECV_LIMIT)
        .await
        .map_err(internal)?;
    to_value(RecvResult {
        messages: open_rooms(state, messages).await,
    })
}

async fn status(state: &RpcState) -> Result<Value, RpcError> {
    let trusted = state.db.trusted_peer_count().await.map_err(internal)?;
    let pending = state.db.pending_outbox_count().await.map_err(internal)?;
    to_value(StatusResult {
        peer_id: state.identity.peer_id,
        name: state.identity.name.clone(),
        ticket: Some(EndpointTicket::new(state.endpoint.addr())),
        trusted_peers: trusted.max(0) as u64,
        pending_outbox: pending.max(0) as u64,
        uptime_seconds: state.started.elapsed().as_secs(),
        daemon: DaemonState::Running,
    })
}

async fn peers(state: &RpcState) -> Result<Value, RpcError> {
    let peers = state.db.trusted_peers().await.map_err(internal)?;
    to_value(PeersResult { peers })
}

async fn accept(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: AcceptParams = params(request, "accept")?;
    let peer_id = PeerId::from_public_key(params.ticket.endpoint_addr().id);
    let peer = state
        .db
        .accept_peer(peer_id, params.alias, Some(params.ticket.clone()))
        .await
        .map_err(internal)?;
    // Make the peer addressable for gossip's id-based bootstrap, offline.
    state.rooms.remember_ticket(&params.ticket);
    to_value(AcceptResult { peer })
}

async fn send(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: SendParams = params(request, "send")?;
    send_payload(state, params.target, MessageKind::Text, params.body, None).await
}

async fn send_file(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: SendFileParams = params(request, "send_file")?;
    let body = serde_json::to_string(&params.attachment).map_err(internal)?;
    Attachment::validate(&body, Some(&params.blob_hash))
        .map_err(|error| RpcError::invalid_request(error.to_string()))?;
    send_payload(
        state,
        params.target,
        MessageKind::File,
        body,
        Some(params.blob_hash),
    )
    .await
}

async fn send_payload(
    state: &RpcState,
    target: Target,
    kind: MessageKind,
    body: String,
    blob_hash: Option<String>,
) -> Result<Value, RpcError> {
    match target {
        Target::Room(name) => {
            let room = lookup_room(state, &name).await?;
            let (message_id, delivered_to) = state
                .rooms
                .send_room(&room, kind, &body, blob_hash)
                .await
                .map_err(internal)?;
            to_value(SendResult {
                message_id,
                delivered_to,
            })
        }
        Target::Alias(alias) => {
            let peer = state
                .db
                .peer_by_alias(alias.to_string())
                .await
                .map_err(internal)?
                .ok_or_else(|| {
                    RpcError::new(
                        ErrorKind::UnknownPeer,
                        format!("no peer is known by the alias `{alias}`"),
                    )
                })?;
            if peer.trust != TrustState::Trusted {
                return Err(RpcError::new(
                    ErrorKind::NotTrusted,
                    format!("peer `{alias}` has not been accepted; run `ach accept`"),
                ));
            }
            let message_ids =
                store_and_queue_many(state, vec![peer.id], kind, body, blob_hash.clone()).await?;
            to_value(SendResult {
                message_id: message_ids[0],
                delivered_to: vec![peer.id],
            })
        }
        Target::Ticket(ticket) => {
            let peer_id = PeerId::from_public_key(ticket.endpoint_addr().id);
            ensure_peer_ticket(state, peer_id, &ticket).await?;
            let message_ids =
                store_and_queue_many(state, vec![peer_id], kind, body, blob_hash.clone()).await?;
            to_value(SendResult {
                message_id: message_ids[0],
                delivered_to: vec![peer_id],
            })
        }
    }
}

async fn broadcast(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: BroadcastParams = params(request, "broadcast")?;
    broadcast_payload(state, MessageKind::Text, params.body, None).await
}

async fn broadcast_file(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: BroadcastFileParams = params(request, "broadcast_file")?;
    let body = serde_json::to_string(&params.attachment).map_err(internal)?;
    Attachment::validate(&body, Some(&params.blob_hash))
        .map_err(|error| RpcError::invalid_request(error.to_string()))?;
    broadcast_payload(state, MessageKind::File, body, Some(params.blob_hash)).await
}

async fn broadcast_payload(
    state: &RpcState,
    kind: MessageKind,
    body: String,
    blob_hash: Option<String>,
) -> Result<Value, RpcError> {
    let peers = state.db.trusted_peers().await.map_err(internal)?;
    let delivered_to: Vec<PeerId> = peers.iter().map(|peer| peer.id).collect();
    let message_ids =
        store_and_queue_many(state, delivered_to.clone(), kind, body, blob_hash).await?;
    to_value(BroadcastResult {
        message_ids,
        delivered_to,
    })
}

// ---------------------------------------------------------------------------
// Rooms
// ---------------------------------------------------------------------------

/// Looks a room up by name, or reports a clear error.
async fn lookup_room(state: &RpcState, name: &RoomName) -> Result<Room, RpcError> {
    state
        .db
        .room_by_name(name.clone())
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            RpcError::new(
                ErrorKind::NotFound,
                format!("no room is named `{name}`; create or join it first"),
            )
        })
}

/// A redacted room view; the secret is never included.
async fn summarize(state: &RpcState, room: &Room) -> Result<RoomSummary, RpcError> {
    let members = state
        .db
        .room_members(room.id)
        .await
        .map_err(internal)?
        .len() as u64;
    let messages = state.db.room_entry_count(room.id).await.map_err(internal)?;
    Ok(RoomSummary {
        id: room.id,
        name: room.name.clone(),
        members,
        messages: messages.max(0) as u64,
        has_key: room.secret.is_some(),
    })
}

async fn room_create(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: RoomCreateParams = params(request, "room_create")?;
    if state
        .db
        .room_by_name(params.name.clone())
        .await
        .map_err(internal)?
        .is_some()
    {
        return Err(RpcError::new(
            ErrorKind::InvalidRequest,
            format!("a room named `{}` already exists", params.name),
        ));
    }
    let secret = RoomSecret::generate().map_err(internal)?;
    let mut id = [0u8; 32];
    getrandom::fill(&mut id).map_err(|error| internal(error.to_string()))?;
    let room = Room {
        id: RoomId::from_bytes(id),
        name: params.name,
        secret: Some(secret),
        created_at: Timestamp::now(),
    };
    state
        .rooms
        .install(room.clone(), Vec::new())
        .await
        .map_err(internal)?;
    to_value(RoomResult {
        room: summarize(state, &room).await?,
    })
}

async fn room_list(state: &RpcState) -> Result<Value, RpcError> {
    let rooms = state.db.rooms().await.map_err(internal)?;
    let mut summaries = Vec::with_capacity(rooms.len());
    for room in &rooms {
        summaries.push(summarize(state, room).await?);
    }
    to_value(RoomListResult { rooms: summaries })
}

async fn room_show(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: RoomNameParams = params(request, "room_show")?;
    let room = lookup_room(state, &params.room).await?;
    to_value(RoomResult {
        room: summarize(state, &room).await?,
    })
}

async fn room_invite(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: RoomInviteParams = params(request, "room_invite")?;
    let room = lookup_room(state, &params.room).await?;
    let peer = state
        .db
        .peer_by_alias(params.alias.to_string())
        .await
        .map_err(internal)?
        .ok_or_else(|| {
            RpcError::new(
                ErrorKind::UnknownPeer,
                format!("no peer is known by the alias `{}`", params.alias),
            )
        })?;
    if peer.trust != TrustState::Trusted {
        return Err(RpcError::new(
            ErrorKind::NotTrusted,
            format!("peer `{}` has not been accepted", params.alias),
        ));
    }
    let secret = room.secret.ok_or_else(|| {
        RpcError::new(
            ErrorKind::InvalidRequest,
            format!("room `{}` has no key to share", room.name),
        )
    })?;
    let ticket = RoomTicket::new(
        room.id,
        room.name.clone(),
        secret,
        EndpointTicket::new(state.endpoint.addr()),
    );
    state
        .rooms
        .invite(room.id, peer.id, peer.ticket.as_ref())
        .await
        .map_err(internal)?;
    store_invite_dm(state, peer.id, &ticket).await?;
    to_value(RoomInviteResult {
        room: summarize(state, &room).await?,
        peer: peer.id,
    })
}

/// Signs, stores and queues one DM per peer, so the per-recipient writes either
/// all land or none does.
///
/// Each peer gets its own Lamport counter, assigned and stored in the same
/// transaction, so `(lamport, sender_id)` stays a total order even under
/// concurrent sends. Newly stored messages are published on the bus after the
/// transaction commits when `publish` is set; a room invite carries a secret and
/// is never published.
async fn store_and_queue(
    state: &RpcState,
    peers: Vec<PeerId>,
    kind: MessageKind,
    body: String,
    blob_hash: Option<String>,
    publish: bool,
) -> Result<Vec<MessageId>, RpcError> {
    if peers.is_empty() {
        return Ok(Vec::new());
    }
    let local = state.identity.peer_id;
    let secret = state.identity.secret_key.clone();
    let nonces: Vec<Nonce> = peers
        .iter()
        .map(|_| Nonce::generate())
        .collect::<Result<_, _>>()
        .map_err(internal)?;

    let stored = state
        .db
        .transaction(move |conn| {
            let mut stored: Vec<(Message, bool)> = Vec::with_capacity(peers.len());
            for (peer, nonce) in peers.into_iter().zip(nonces) {
                let lamport = messages::max_lamport(conn)? + 1;
                let envelope = Draft::new(
                    local,
                    peer,
                    Channel::Dm,
                    MessageBody {
                        kind,
                        body: body.clone(),
                        blob_hash: blob_hash.clone(),
                    },
                    lamport,
                    Timestamp::now(),
                    nonce,
                )
                .seal(&secret);
                let mut message = envelope.to_message();
                let seq = messages::insert_if_absent(conn, &message, &ChannelKey::dm(local, peer))?;
                let inserted = seq.is_some();
                if inserted {
                    outbox::enqueue(conn, message.id, peer, Timestamp::now())?;
                }
                message.seq = seq.unwrap_or(0);
                stored.push((message, inserted));
            }
            Ok(stored)
        })
        .await
        .map_err(internal)?;

    let ids = stored.iter().map(|(message, _)| message.id).collect();
    if publish {
        for (message, inserted) in &stored {
            if *inserted && let Ok(event) = Event::message(message) {
                state.bus.publish(event);
            }
        }
    }
    Ok(ids)
}

/// Stores a room invite as a DM and queues it for delivery.
///
/// The ticket carries the room secret, so the message is never published on the
/// bus (and `list_unread` never returns it), keeping the secret out of `recv`.
async fn store_invite_dm(
    state: &RpcState,
    peer: PeerId,
    ticket: &RoomTicket,
) -> Result<(), RpcError> {
    store_and_queue(
        state,
        vec![peer],
        MessageKind::RoomInvite,
        ticket.to_string(),
        None,
        false,
    )
    .await
    .map(|_| ())
}

async fn room_join(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: RoomJoinParams = params(request, "room_join")?;
    let ticket = params.ticket;
    let room_id = ticket.room_id();
    let inviter = ticket.inviter_id();
    state
        .rooms
        .accept_invite(ticket, inviter)
        .await
        .map_err(|error| RpcError::internal(format!("{error:#}")))?;
    let room = state
        .db
        .room(room_id)
        .await
        .map_err(internal)?
        .ok_or_else(|| RpcError::internal("the joined room vanished"))?;
    to_value(RoomResult {
        room: summarize(state, &room).await?,
    })
}

async fn room_leave(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: RoomNameParams = params(request, "room_leave")?;
    let room = lookup_room(state, &params.room).await?;
    let left = state.rooms.leave(room.id).await.map_err(internal)?;
    to_value(RoomLeaveResult { left })
}

/// Signs, stores and queues one DM per peer, publishing each on the bus.
async fn store_and_queue_many(
    state: &RpcState,
    peers: Vec<PeerId>,
    kind: MessageKind,
    body: String,
    blob_hash: Option<String>,
) -> Result<Vec<MessageId>, RpcError> {
    store_and_queue(state, peers, kind, body, blob_hash, true).await
}

/// Records a ticket for a peer without changing its trust state.
async fn ensure_peer_ticket(
    state: &RpcState,
    peer_id: PeerId,
    ticket: &EndpointTicket,
) -> Result<(), RpcError> {
    state
        .db
        .record_ticket(peer_id, ticket.clone())
        .await
        .map_err(internal)
}

// ---------------------------------------------------------------------------
// recv and subscribe
// ---------------------------------------------------------------------------

/// Which messages a reader is interested in.
enum Filter {
    All,
    Dm(PeerId),
    Room(RoomId),
}

impl Filter {
    async fn list_unread(&self, state: &RpcState, local: PeerId) -> Result<Vec<Message>, RpcError> {
        let messages = match self {
            Filter::All => state.db.list_unread_any(local, RECV_LIMIT).await,
            Filter::Dm(peer) => {
                state
                    .db
                    .list_unread(ChannelKey::dm(local, *peer), local, RECV_LIMIT)
                    .await
            }
            Filter::Room(room_id) => {
                state
                    .db
                    .list_unread(ChannelKey::room(*room_id), local, RECV_LIMIT)
                    .await
            }
        }
        .map_err(internal)?;
        Ok(open_rooms(state, messages).await)
    }

    fn accepts(&self, local: PeerId, message: &Message, include_own: bool) -> bool {
        if !include_own && message.is_from(local) {
            return false;
        }
        match self {
            Filter::All => true,
            Filter::Dm(peer) => message.channel_key(local) == Some(ChannelKey::dm(local, *peer)),
            Filter::Room(room_id) => message.channel_key(local) == Some(ChannelKey::room(*room_id)),
        }
    }
}

/// Replaces each room entry's sealed body with its plaintext for display.
async fn open_rooms(state: &RpcState, messages: Vec<Message>) -> Vec<Message> {
    let mut opened = Vec::with_capacity(messages.len());
    for message in messages {
        opened.push(open_room(state, message).await);
    }
    opened
}

/// Opens one message if it belongs to a room we hold a key for.
async fn open_room(state: &RpcState, message: Message) -> Message {
    let Some(room_id) = message.room_id else {
        return message;
    };
    let Ok(Some(room)) = state.db.room(room_id).await else {
        return message;
    };
    let Some(secret) = room.secret else {
        return message;
    };
    open_message(&secret, &message).unwrap_or(message)
}

async fn resolve_filter(
    state: &RpcState,
    room: Option<&RoomName>,
    dm: Option<&PeerAlias>,
) -> Result<Filter, RpcError> {
    if let Some(name) = room {
        let room = lookup_room(state, name).await?;
        return Ok(Filter::Room(room.id));
    }
    match dm {
        Some(alias) => {
            let peer = state
                .db
                .peer_by_alias(alias.to_string())
                .await
                .map_err(internal)?
                .ok_or_else(|| {
                    RpcError::new(
                        ErrorKind::UnknownPeer,
                        format!("no peer is known by the alias `{alias}`"),
                    )
                })?;
            Ok(Filter::Dm(peer.id))
        }
        None => Ok(Filter::All),
    }
}

fn event_message(event: &Event) -> Option<Message> {
    if event.event != EventKind::Message {
        return None;
    }
    serde_json::from_value(event.data.clone()).ok()
}

async fn advance(state: &RpcState, local: PeerId, messages: &[Message]) {
    for message in messages {
        if let Some(channel) = message.channel_key(local)
            && let Err(error) = state.db.advance_read_cursor(channel, message.seq).await
        {
            warn!(error = %error, "could not advance the read cursor");
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
        None => std::future::pending().await,
    }
}

async fn recv(
    state: &RpcState,
    request: Request,
    sink: &mut Sink,
    frames: &mut Frames,
) -> io::Result<()> {
    let id = request.id;
    let params: RecvParams = match request.params() {
        Ok(params) => params,
        Err(error) => {
            let error = RpcError::invalid_request(format!("invalid `recv` params: {error}"));
            return write_value(sink, &Response::error(id, error)).await;
        }
    };
    let local = state.identity.peer_id;
    let filter = match resolve_filter(state, params.room.as_ref(), params.dm.as_ref()).await {
        Ok(filter) => filter,
        Err(error) => return write_value(sink, &Response::error(id, error)).await,
    };

    // Subscribe before reading the backlog so nothing published in between is lost.
    let mut events = state.bus.subscribe();
    let unread = match filter.list_unread(state, local).await {
        Ok(unread) => unread,
        Err(error) => return write_value(sink, &Response::error(id, error)).await,
    };

    if !unread.is_empty() || !params.wait {
        let response = match to_value(RecvResult {
            messages: unread.clone(),
        }) {
            Ok(value) => Response::ok(id, value),
            Err(error) => Response::error(id, error),
        };
        write_value(sink, &response).await?;
        advance(state, local, &unread).await;
        return Ok(());
    }

    let deadline = params
        .timeout_ms
        .map(|ms| Instant::now() + Duration::from_millis(ms));
    loop {
        tokio::select! {
            biased;
            _ = state.shutdown.wait() => return Ok(()),
            next = frames.next() => {
                if next.is_none() {
                    return Ok(());
                }
            }
            received = events.recv() => match received {
                Ok(event) => {
                    let Some(message) = event_message(&event) else { continue };
                    let message = open_room(state, message).await;
                    if !filter.accepts(local, &message, false) {
                        continue;
                    }
                    let Ok(event) = Event::message(&message) else { continue };
                    write_value(sink, &Frame::Event(event)).await?;
                    advance(state, local, std::slice::from_ref(&message)).await;
                    let response = match to_value(RecvResult { messages: Vec::new() }) {
                        Ok(value) => Response::ok(id, value),
                        Err(error) => Response::error(id, error),
                    };
                    return write_value(sink, &response).await;
                }
                Err(RecvError::Lagged(missed)) => {
                    write_value(sink, &Frame::Event(Event::gap(missed))).await?;
                }
                Err(RecvError::Closed) => return Ok(()),
            },
            _ = sleep_until(deadline) => {
                let error = RpcError::new(
                    ErrorKind::Timeout,
                    "no message arrived before the timeout",
                );
                return write_value(sink, &Response::error(id, error)).await;
            }
        }
    }
}

async fn subscribe(
    state: &RpcState,
    request: Request,
    sink: &mut Sink,
    frames: &mut Frames,
) -> io::Result<()> {
    let id = request.id;
    let params: SubscribeParams = match request.params() {
        Ok(params) => params,
        Err(error) => {
            let error = RpcError::invalid_request(format!("invalid `subscribe` params: {error}"));
            return write_value(sink, &Response::error(id, error)).await;
        }
    };
    let local = state.identity.peer_id;
    let filter = match resolve_filter(state, params.room.as_ref(), params.dm.as_ref()).await {
        Ok(filter) => filter,
        Err(error) => return write_value(sink, &Response::error(id, error)).await,
    };

    let mut events = state.bus.subscribe();
    loop {
        tokio::select! {
            biased;
            _ = state.shutdown.wait() => return Ok(()),
            next = frames.next() => {
                if next.is_none() {
                    return Ok(());
                }
            }
            received = events.recv() => match received {
                Ok(event) => {
                    let Some(message) = event_message(&event) else { continue };
                    let message = open_room(state, message).await;
                    if !filter.accepts(local, &message, true) {
                        continue;
                    }
                    let Ok(event) = Event::message(&message) else { continue };
                    write_value(sink, &Frame::Event(event)).await?;
                }
                Err(RecvError::Lagged(missed)) => {
                    write_value(sink, &Frame::Event(Event::gap(missed))).await?;
                }
                Err(RecvError::Closed) => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_classification_covers_the_lifecycle() {
        assert_eq!(classify_probe(false, Ok(())), SocketProbe::Missing);
        assert_eq!(classify_probe(true, Ok(())), SocketProbe::Live);
        assert_eq!(
            classify_probe(true, Err(io::ErrorKind::ConnectionRefused)),
            SocketProbe::Stale
        );
        assert_eq!(
            classify_probe(true, Err(io::ErrorKind::ConnectionReset)),
            SocketProbe::Stale
        );
        assert_eq!(
            classify_probe(true, Err(io::ErrorKind::NotFound)),
            SocketProbe::Missing
        );
        // Anything we do not understand must not lead to unlinking a live socket.
        assert_eq!(
            classify_probe(true, Err(io::ErrorKind::PermissionDenied)),
            SocketProbe::Unknown
        );
    }
}
