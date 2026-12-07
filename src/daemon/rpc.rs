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
    daemon::{
        Shutdown,
        protocol::{Draft, MessageBody},
        rooms::Rooms,
    },
    db::{Db, identity::Identity, messages, outbox},
    invite::{AcceptHandshake, InviteTicket},
    ipc::{
        AcceptParams, AcceptResult, BroadcastFileParams, BroadcastParams, BroadcastResult,
        DaemonState, ErrorKind, Event, EventKind, Frame, HistoryParams, IdentityResult, MAX_LINE,
        Method, PeerInviteParams, PeerInviteResult, PeerRenameParams, PeerRenameResult,
        PeersResult, RecvParams, RecvResult, Request, Response, RoomCreateParams, RoomInviteParams,
        RoomInviteResult, RoomJoinParams, RoomLeaveResult, RoomListResult, RoomNameParams,
        RoomResult, RoomSummary, RpcError, SendFileParams, SendParams, SendResult, StatusResult,
        SubscribeParams,
    },
    model::{
        Channel, ChannelKey, InviteToken, Message, MessageId, MessageKind, Nonce, Peer, PeerAlias,
        PeerId, PeerRef, Room, RoomId, RoomName, Target, Timestamp, TrustState,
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
    /// The room service: gossip topics and room installation.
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
        Method::PeerRename => peer_rename(state, &request).await,
        Method::Accept => accept(state, &request).await,
        Method::PeerInvite => peer_invite(state, &request).await,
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
        Method::History => history(state, &request).await,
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

async fn history(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: HistoryParams = params(request, "history")?;
    let local = state.identity.peer_id;
    let filter = resolve_filter(state, params.room.as_ref(), params.dm.as_ref()).await?;
    let limit = params.limit.unwrap_or(RECV_LIMIT).min(RECV_LIMIT);
    let messages = filter.messages(state, local, limit, params.unread).await?;
    to_value(RecvResult { messages })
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

async fn peer_rename(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: PeerRenameParams = params(request, "peer_rename")?;
    let peer = resolve_peer(state, &params.peer).await?;
    // `peers.alias` is unique; refuse to steal an alias from another peer with a
    // clear message rather than letting SQLite raise a constraint error.
    if let Some(existing) = state
        .db
        .peer_by_alias(params.alias.to_string())
        .await
        .map_err(internal)?
        && existing.id != peer.id
    {
        return Err(RpcError::new(
            ErrorKind::InvalidRequest,
            format!(
                "alias `{}` is already used by {}",
                params.alias, existing.id
            ),
        ));
    }
    if !state
        .db
        .set_peer_alias(peer.id, params.alias)
        .await
        .map_err(internal)?
    {
        return Err(RpcError::new(
            ErrorKind::UnknownPeer,
            "the peer vanished before it could be renamed",
        ));
    }
    let peer = state
        .db
        .peer(peer.id)
        .await
        .map_err(internal)?
        .ok_or_else(|| RpcError::new(ErrorKind::UnknownPeer, "the peer vanished after renaming"))?;
    to_value(PeerRenameResult { peer })
}

/// Resolves a peer reference: `@alias`, or a unique endpoint-id prefix.
async fn resolve_peer(state: &RpcState, peer: &PeerRef) -> Result<Peer, RpcError> {
    match peer {
        PeerRef::Alias(alias) => state
            .db
            .peer_by_alias(alias.to_string())
            .await
            .map_err(internal)?
            .ok_or_else(|| {
                RpcError::new(
                    ErrorKind::UnknownPeer,
                    format!("no peer is known by the alias `{alias}`"),
                )
            }),
        PeerRef::Prefix(prefix) => {
            let matches: Vec<Peer> = state
                .db
                .peers()
                .await
                .map_err(internal)?
                .into_iter()
                .filter(|known| known.id.to_string().starts_with(prefix.as_str()))
                .collect();
            match matches.len() {
                0 => Err(RpcError::new(
                    ErrorKind::UnknownPeer,
                    format!("no peer's id starts with `{prefix}`"),
                )),
                1 => Ok(matches.into_iter().next().expect("one match")),
                _ => Err(RpcError::new(
                    ErrorKind::InvalidRequest,
                    format!(
                        "`{prefix}` matches {} peers; use a longer prefix",
                        matches.len()
                    ),
                )),
            }
        }
    }
}

async fn peer_invite(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: PeerInviteParams = params(request, "peer_invite")?;
    let token = InviteToken::generate().map_err(|error| internal(error.to_string()))?;
    let ttl = i64::try_from(params.ttl_ms / 1000).unwrap_or(i64::MAX);
    let now = Timestamp::now();
    let expires_at = Timestamp::from_unix_seconds(now.unix_seconds().saturating_add(ttl))
        .map_err(|error| internal(error.to_string()))?;
    state
        .db
        .create_invite(token, expires_at)
        .await
        .map_err(internal)?;
    // Best effort: drop anything already past its expiry so the table stays small.
    let _ = state.db.purge_expired_invites().await;
    let ticket = InviteTicket::new(EndpointTicket::new(state.endpoint.addr()), token);
    to_value(PeerInviteResult { ticket, expires_at })
}

async fn accept(state: &RpcState, request: &Request) -> Result<Value, RpcError> {
    let params: AcceptParams = params(request, "accept")?;
    let inviter = params.ticket.inviter().clone();
    let peer_id = params.ticket.inviter_id();
    // An invite names nobody: the inviter is trusted here, and either side can
    // name the other later with `peer rename`.
    let peer = state
        .db
        .accept_peer(peer_id, None, Some(inviter.clone()))
        .await
        .map_err(internal)?;
    // Keep the peer addressable so gossip can bootstrap the room topic offline.
    state.rooms.remember_ticket(&inviter);
    // Prove we redeemed the invite, and hand back our own ticket so the inviter
    // can trust us and dial us: the token authorizes the trust, so the inviter
    // never has to trust an unsolicited handshake.
    let handshake = AcceptHandshake {
        token: params.ticket.token(),
        ticket: EndpointTicket::new(state.endpoint.addr()),
    };
    store_accept_dm(state, peer_id, handshake).await?;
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
                    format!("peer `{alias}` has not been accepted; run `atch peer accept`"),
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

/// A room view: identity and counts, never message contents.
///
/// Access is gated by membership and by the inviter's direct endpoint, so there
/// is no per-room secret to withhold.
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
    })
}

/// Creates a room owned by the local node.
///
/// A room's confidentiality comes from membership and the inviter's direct
/// endpoint, not from a shared key, so creating one only needs an id.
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
    let mut id = [0u8; 32];
    getrandom::fill(&mut id).map_err(|error| internal(error.to_string()))?;
    let room = Room {
        id: RoomId::from_bytes(id),
        name: params.name,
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
    // The ticket carries no secret: it names the room and the inviter's direct
    // endpoint, and the peer joins by being added to the room's membership.
    let ticket = RoomTicket::new(
        room.id,
        room.name.clone(),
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
/// transaction commits when `publish` is set; a room invite is delivered only to
/// its recipient and is never published.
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
/// The invite is a point-to-point handshake, so it is never published on the bus
/// (and `list_unread` never returns it); it reaches its recipient only.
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

/// Stores an accept handshake as a DM and queues it for delivery.
///
/// The body is the invite token plus our own endpoint ticket, so the inviter can
/// verify we redeemed its invite and dial us back. Like a room invite it is a
/// point-to-point control message and is never published on the bus.
async fn store_accept_dm(
    state: &RpcState,
    peer: PeerId,
    handshake: AcceptHandshake,
) -> Result<(), RpcError> {
    let body = serde_json::to_string(&handshake).map_err(internal)?;
    store_and_queue(
        state,
        vec![peer],
        MessageKind::PeerAccept,
        body,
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
    /// The messages this filter selects, oldest first, newest `limit` kept.
    ///
    /// With `unread_only`, only messages past the channel's read cursor come
    /// back and messages authored by `local` are dropped; otherwise the full
    /// history is read and no cursor moves.
    async fn messages(
        &self,
        state: &RpcState,
        local: PeerId,
        limit: u32,
        unread_only: bool,
    ) -> Result<Vec<Message>, RpcError> {
        let result = match (self.channel(local), unread_only) {
            (Some(channel), true) => state.db.list_unread(channel, local, limit).await,
            (Some(channel), false) => state.db.list_channel(channel, limit).await,
            (None, true) => state.db.list_unread_any(local, limit).await,
            (None, false) => state.db.list_recent_messages(limit).await,
        };
        result.map_err(internal)
    }

    /// The concrete channel this filter selects, or `None` for every channel.
    fn channel(&self, local: PeerId) -> Option<ChannelKey> {
        match self {
            Filter::All => None,
            Filter::Dm(peer) => Some(ChannelKey::dm(local, *peer)),
            Filter::Room(room_id) => Some(ChannelKey::room(*room_id)),
        }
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
    let unread = match filter.messages(state, local, RECV_LIMIT, true).await {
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
