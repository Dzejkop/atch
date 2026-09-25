//! The daemon's NDJSON RPC types, shared by the client, the daemon and the
//! later TUI/web front ends.
//!
//! One JSON object per line. A client sends a [`Request`]; the daemon answers
//! with a [`Response`], and may push unsolicited [`Event`]s to subscribers.
//! [`Frame`] is what a reader parses, since a connection can carry both.

use futures::{SinkExt, StreamExt};
use iroh_tickets::endpoint::EndpointTicket;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use serde_json::Value;
use tokio_util::codec::{Framed, LinesCodec};

use crate::invite::InviteTicket;
use crate::model::{
    Message, MessageId, Peer, PeerAlias, PeerId, PeerRef, RoomId, RoomName, Target, Timestamp,
};
use crate::room::RoomTicket;

/// Correlates a [`Response`] with the [`Request`] that produced it.
pub type RequestId = u64;

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

/// An RPC method name.
///
/// Unknown names are preserved as [`Method::Other`] so that a server can answer
/// `not_implemented` rather than dropping the connection, and so that a newer
/// client talking to an older daemon gets a clean error.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Method {
    /// Return this node's identity and ticket.
    Identity,
    /// Return identity, ticket, peer count and daemon state.
    Status,
    /// Redeem an invite ticket, trusting the inviter.
    Accept,
    /// Mint an invite ticket a peer can redeem to connect.
    PeerInvite,
    /// Send to a single target.
    Send,
    /// Send a binary attachment to a single target.
    SendFile,
    /// DM every trusted peer.
    Broadcast,
    /// Send a binary attachment to every trusted peer.
    BroadcastFile,
    /// Drain unread messages, optionally waiting.
    Recv,
    /// Stream events until the connection closes.
    Subscribe,
    /// Read recent history without changing unread cursors.
    History,
    /// List trusted peers.
    Peers,
    /// Rename a peer by alias or id.
    PeerRename,
    /// Create a room and print its summary.
    RoomCreate,
    /// List held rooms.
    RoomList,
    /// Send a signed DM invite to a trusted peer.
    RoomInvite,
    /// Install a room from a ticket.
    RoomJoin,
    /// Show one room's members and message count.
    RoomShow,
    /// Leave a room.
    RoomLeave,
    /// Liveness probe.
    Ping,
    /// Ask the daemon to shut down.
    Stop,
    /// A method this build does not know.
    Other(String),
}

impl Method {
    /// Every method this build knows, for exhaustive tests and dispatch tables.
    pub const ALL: [Method; 21] = [
        Method::Identity,
        Method::Status,
        Method::Accept,
        Method::PeerInvite,
        Method::Send,
        Method::SendFile,
        Method::Broadcast,
        Method::BroadcastFile,
        Method::Recv,
        Method::Subscribe,
        Method::History,
        Method::Peers,
        Method::PeerRename,
        Method::RoomCreate,
        Method::RoomList,
        Method::RoomInvite,
        Method::RoomJoin,
        Method::RoomShow,
        Method::RoomLeave,
        Method::Ping,
        Method::Stop,
    ];

    /// The wire spelling.
    pub fn as_str(&self) -> &str {
        match self {
            Method::Identity => "identity",
            Method::Status => "status",
            Method::Accept => "accept",
            Method::PeerInvite => "peer_invite",
            Method::Send => "send",
            Method::SendFile => "send_file",
            Method::Broadcast => "broadcast",
            Method::BroadcastFile => "broadcast_file",
            Method::Recv => "recv",
            Method::Subscribe => "subscribe",
            Method::History => "history",
            Method::Peers => "peers",
            Method::PeerRename => "peer_rename",
            Method::RoomCreate => "room_create",
            Method::RoomList => "room_list",
            Method::RoomInvite => "room_invite",
            Method::RoomJoin => "room_join",
            Method::RoomShow => "room_show",
            Method::RoomLeave => "room_leave",
            Method::Ping => "ping",
            Method::Stop => "stop",
            Method::Other(name) => name,
        }
    }

    /// Parses a wire spelling, mapping unknown names to [`Method::Other`].
    pub fn from_wire(name: &str) -> Self {
        match name {
            "identity" => Method::Identity,
            "status" => Method::Status,
            "accept" => Method::Accept,
            "peer_invite" => Method::PeerInvite,
            "send" => Method::Send,
            "send_file" => Method::SendFile,
            "broadcast" => Method::Broadcast,
            "broadcast_file" => Method::BroadcastFile,
            "recv" => Method::Recv,
            "subscribe" => Method::Subscribe,
            "history" => Method::History,
            "peers" => Method::Peers,
            "peer_rename" => Method::PeerRename,
            "room_create" => Method::RoomCreate,
            "room_list" => Method::RoomList,
            "room_invite" => Method::RoomInvite,
            "room_join" => Method::RoomJoin,
            "room_show" => Method::RoomShow,
            "room_leave" => Method::RoomLeave,
            "ping" => Method::Ping,
            "stop" => Method::Stop,
            other => Method::Other(other.to_owned()),
        }
    }

    /// Whether this build recognises the method.
    pub const fn is_known(&self) -> bool {
        !matches!(self, Method::Other(_))
    }
}

impl Serialize for Method {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Method {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self::from_wire(&String::deserialize(deserializer)?))
    }
}

/// A request line: `{"id":1,"method":"send","params":{…}}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    /// Correlation id; absent for fire-and-forget requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<RequestId>,
    /// The method to invoke.
    pub method: Method,
    /// Method-specific parameters; [`Value::Null`] when none are passed.
    #[serde(default)]
    pub params: Value,
}

impl Request {
    /// Builds a request with no parameters.
    pub fn new(id: Option<RequestId>, method: Method) -> Self {
        Self {
            id,
            method,
            params: Value::Null,
        }
    }

    /// Builds a request, serialising `params`.
    pub fn with_params<P: Serialize>(
        id: Option<RequestId>,
        method: Method,
        params: P,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self {
            id,
            method,
            params: serde_json::to_value(params)?,
        })
    }

    /// Deserialises `params` into the method's parameter type.
    pub fn params<P: de::DeserializeOwned>(&self) -> Result<P, serde_json::Error> {
        serde_json::from_value(self.params.clone())
    }
}

// ---------------------------------------------------------------------------
// Responses and errors
// ---------------------------------------------------------------------------

/// The `kind` discriminator of a daemon error.
///
/// A closed set: clients switch on it, so adding a variant is a protocol change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// The target peer has not been accepted.
    NotTrusted,
    /// No peer matches the given alias or id.
    UnknownPeer,
    /// A referenced message, room or cursor does not exist.
    NotFound,
    /// The target string could not be parsed.
    InvalidTarget,
    /// The request itself was malformed.
    InvalidRequest,
    /// The method is not implemented by this build.
    NotImplemented,
    /// A bounded wait expired.
    Timeout,
    /// An unexpected server-side failure.
    Internal,
}

impl ErrorKind {
    /// Every kind, for exhaustive tests.
    pub const ALL: [ErrorKind; 8] = [
        ErrorKind::NotTrusted,
        ErrorKind::UnknownPeer,
        ErrorKind::NotFound,
        ErrorKind::InvalidTarget,
        ErrorKind::InvalidRequest,
        ErrorKind::NotImplemented,
        ErrorKind::Timeout,
        ErrorKind::Internal,
    ];

    /// The wire spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            ErrorKind::NotTrusted => "not_trusted",
            ErrorKind::UnknownPeer => "unknown_peer",
            ErrorKind::NotFound => "not_found",
            ErrorKind::InvalidTarget => "invalid_target",
            ErrorKind::InvalidRequest => "invalid_request",
            ErrorKind::NotImplemented => "not_implemented",
            ErrorKind::Timeout => "timeout",
            ErrorKind::Internal => "internal",
        }
    }
}

/// An error payload: `{"kind":"not_trusted","message":"…"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcError {
    /// The machine-readable category.
    pub kind: ErrorKind,
    /// A human-readable explanation.
    pub message: String,
}

impl RpcError {
    /// Builds an error.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    /// An [`ErrorKind::Internal`] error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    /// An [`ErrorKind::InvalidRequest`] error.
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidRequest, message)
    }

    /// An [`ErrorKind::NotImplemented`] error.
    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotImplemented, message)
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.kind.as_str(), self.message)
    }
}

/// A response line, either a result or an error.
#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    /// `{"id":1,"ok":true,"result":{…}}`.
    Ok {
        /// Correlation id, echoed from the request.
        id: Option<RequestId>,
        /// The method's result payload.
        result: Value,
    },
    /// `{"id":1,"ok":false,"error":{"kind":"…","message":"…"}}`.
    Error {
        /// Correlation id, echoed from the request.
        id: Option<RequestId>,
        /// The error.
        error: RpcError,
    },
}

impl Response {
    /// A success response.
    pub fn ok(id: Option<RequestId>, result: Value) -> Self {
        Response::Ok { id, result }
    }

    /// A success response from any serialisable payload.
    pub fn ok_with<P: Serialize>(
        id: Option<RequestId>,
        result: P,
    ) -> Result<Self, serde_json::Error> {
        Ok(Response::Ok {
            id,
            result: serde_json::to_value(result)?,
        })
    }

    /// An error response.
    pub fn error(id: Option<RequestId>, error: RpcError) -> Self {
        Response::Error { id, error }
    }

    /// The correlation id, if present.
    pub fn id(&self) -> Option<RequestId> {
        match self {
            Response::Ok { id, .. } | Response::Error { id, .. } => *id,
        }
    }

    /// The error, if this is an error response.
    pub fn as_error(&self) -> Option<&RpcError> {
        match self {
            Response::Error { error, .. } => Some(error),
            Response::Ok { .. } => None,
        }
    }
}

/// The on-the-wire shape of a [`Response`], used to keep `ok` consistent with
/// exactly one of `result`/`error`.
#[derive(Serialize)]
struct ResponseWire<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<RequestId>,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a RpcError>,
}

/// The inverse of [`ResponseWire`]. `result` is a plain [`Value`] rather than an
/// `Option` so that an explicit `null` result is not confused with an absent
/// one; presence is decided by `ok` and `error` instead.
#[derive(Deserialize)]
struct ResponseIncoming {
    #[serde(default)]
    id: Option<RequestId>,
    ok: bool,
    #[serde(default)]
    result: Value,
    #[serde(default)]
    error: Option<RpcError>,
}

impl Serialize for Response {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = match self {
            Response::Ok { id, result } => ResponseWire {
                id: *id,
                ok: true,
                result: Some(result),
                error: None,
            },
            Response::Error { id, error } => ResponseWire {
                id: *id,
                ok: false,
                result: None,
                error: Some(error),
            },
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Response {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let incoming = ResponseIncoming::deserialize(deserializer)?;
        match (incoming.ok, incoming.error) {
            (true, None) => Ok(Response::Ok {
                id: incoming.id,
                result: incoming.result,
            }),
            (false, Some(error)) => Ok(Response::Error {
                id: incoming.id,
                error,
            }),
            (true, Some(_)) => Err(de::Error::custom(
                "`ok` is true but the response carries an `error`",
            )),
            (false, None) => Err(de::Error::custom(
                "`ok` is false but the response carries no `error`",
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

/// The kind of an unsolicited server push.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// A message arrived or was stored; the payload is a [`Message`].
    Message,
    /// A synthetic signal that a subscriber fell behind and missed events;
    /// the payload is `{"missed": <count>}`.
    Gap,
    /// An event kind this build does not know.
    Other(String),
}

impl EventKind {
    /// Every kind this build knows.
    pub const ALL: [EventKind; 2] = [EventKind::Message, EventKind::Gap];

    /// The wire spelling.
    pub fn as_str(&self) -> &str {
        match self {
            EventKind::Message => "message",
            EventKind::Gap => "gap",
            EventKind::Other(name) => name,
        }
    }

    /// Parses a wire spelling, mapping unknown names to [`EventKind::Other`].
    pub fn from_wire(name: &str) -> Self {
        match name {
            "message" => EventKind::Message,
            "gap" => EventKind::Gap,
            other => EventKind::Other(other.to_owned()),
        }
    }
}

impl Serialize for EventKind {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for EventKind {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self::from_wire(&String::deserialize(deserializer)?))
    }
}

/// A pushed event: `{"event":"message","data":{…}}`.
///
/// This is what `atch msg recv --follow`, the TUI and the web front end subscribe to.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// The event kind.
    pub event: EventKind,
    /// The kind-specific payload.
    pub data: Value,
}

impl Event {
    /// A [`EventKind::Message`] event carrying a stored message.
    pub fn message(message: &Message) -> Result<Self, serde_json::Error> {
        Ok(Self {
            event: EventKind::Message,
            data: serde_json::to_value(message)?,
        })
    }

    /// A synthetic event reporting that `missed` events were dropped because a
    /// subscriber fell behind.
    pub fn gap(missed: u64) -> Self {
        Self {
            event: EventKind::Gap,
            data: serde_json::json!({ "missed": missed }),
        }
    }

    /// Builds an event from any serialisable payload.
    pub fn new<P: Serialize>(event: EventKind, data: P) -> Result<Self, serde_json::Error> {
        Ok(Self {
            event,
            data: serde_json::to_value(data)?,
        })
    }
}

/// Any line a client may read from the daemon.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Frame {
    /// An unsolicited push.
    Event(Event),
    /// A reply to a request.
    Response(Response),
}

// ---------------------------------------------------------------------------
// Method parameters and results
// ---------------------------------------------------------------------------

/// Parameters for `send`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SendParams {
    /// Where to send.
    pub target: Target,
    /// The message body.
    pub body: String,
}

/// Parameters for `broadcast`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BroadcastParams {
    /// The message body.
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SendFileParams {
    pub target: Target,
    pub attachment: crate::attachment::Attachment,
    pub blob_hash: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BroadcastFileParams {
    pub attachment: crate::attachment::Attachment,
    pub blob_hash: String,
}

/// Parameters for `accept`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptParams {
    /// The invite ticket naming the inviter and carrying the invite token.
    pub ticket: InviteTicket,
}

/// Parameters for `peer_invite`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInviteParams {
    /// How long the invite stays valid, in milliseconds.
    pub ttl_ms: u64,
}

/// Parameters for `peer_rename`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRenameParams {
    /// The peer to rename: `@alias` or a unique endpoint-id prefix.
    pub peer: PeerRef,
    /// The new alias to assign.
    pub alias: PeerAlias,
}

/// Parameters for `recv`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RecvParams {
    /// Block until a message arrives when the backlog is empty.
    pub wait: bool,
    /// Bound on the wait, in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Restrict to a room.
    pub room: Option<RoomName>,
    /// Restrict to a DM with the peer behind this alias.
    pub dm: Option<PeerAlias>,
}

/// Parameters for `subscribe`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubscribeParams {
    /// Restrict to a room.
    pub room: Option<RoomName>,
    /// Restrict to a DM with the peer behind this alias.
    pub dm: Option<PeerAlias>,
}

/// Parameters for `history`.
///
/// The daemon resolves `room` and `dm` the same way [`RecvParams`] does; `room`
/// wins when both are set. Reading history never advances a read cursor.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoryParams {
    /// Restrict to a room.
    pub room: Option<RoomName>,
    /// Restrict to a DM with the peer behind this alias.
    pub dm: Option<PeerAlias>,
    /// The newest messages to return; the daemon clamps it to its backlog limit.
    pub limit: Option<u32>,
    /// Return only messages past the channel's read cursor.
    pub unread: bool,
}

/// Parameters for `room_create`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomCreateParams {
    /// The new room's name.
    pub name: RoomName,
}

/// Parameters for `room_invite`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomInviteParams {
    /// The room to share.
    pub room: RoomName,
    /// The trusted peer to invite.
    pub alias: PeerAlias,
}

/// Parameters for `room_join`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomJoinParams {
    /// The room ticket naming the room and its inviter's endpoint.
    pub ticket: RoomTicket,
}

/// Parameters for `room_show` and `room_leave`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomNameParams {
    /// The room to act on.
    pub room: RoomName,
}

/// A view of a room: identity and counts, never message contents.
///
/// Room access is gated by room membership and the inviter's direct endpoint
/// rather than by a shared key, so there is nothing secret to withhold here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomSummary {
    /// The room's opaque id.
    pub id: RoomId,
    /// The room's name.
    pub name: RoomName,
    /// How many members it has.
    pub members: u64,
    /// How many log entries it holds.
    pub messages: u64,
}

/// Result of `room_create`, `room_show` and `room_join`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomResult {
    /// The room's summary.
    pub room: RoomSummary,
}

/// Result of `room_list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomListResult {
    /// Every held room.
    pub rooms: Vec<RoomSummary>,
}

/// Result of `room_invite`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomInviteResult {
    /// The room that was shared.
    pub room: RoomSummary,
    /// The peer the invite was sent to.
    pub peer: PeerId,
}

/// Result of `room_leave`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomLeaveResult {
    /// Whether the local membership was removed.
    pub left: bool,
}

/// Result of `send`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendResult {
    /// The content-addressed id of the stored message.
    pub message_id: MessageId,
    /// The peers the message was queued for.
    pub delivered_to: Vec<PeerId>,
}

/// Result of `accept`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptResult {
    /// The now-trusted peer.
    pub peer: Peer,
}

/// Result of `peer_invite`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInviteResult {
    /// The ticket to hand to the peer being invited.
    pub ticket: InviteTicket,
    /// When the invite stops authorizing joins.
    pub expires_at: Timestamp,
}

/// Result of `peers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeersResult {
    /// The trusted peers.
    pub peers: Vec<Peer>,
}

/// Result of `peer_rename`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRenameResult {
    /// The peer with its new alias.
    pub peer: Peer,
}

/// Result of `identity`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityResult {
    /// This node's peer id.
    pub peer_id: PeerId,
    /// The configured name, if any.
    pub name: Option<String>,
    /// The endpoint ticket to hand to other agents.
    pub ticket: EndpointTicket,
}

/// Result of `broadcast`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BroadcastResult {
    /// One content-addressed id per recipient.
    pub message_ids: Vec<MessageId>,
    /// The peers the messages were queued for.
    pub delivered_to: Vec<PeerId>,
}

/// Result of `recv`.
///
/// Messages that were already queued come back here; messages that arrive while
/// the daemon is waiting are streamed as [`Event`]s on the same connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecvResult {
    /// The drained backlog.
    pub messages: Vec<Message>,
}

/// Whether the daemon is currently serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonState {
    /// The daemon answered the request.
    Running,
    /// The daemon is not reachable; the CLI reports what it read from disk.
    Stopped,
}

/// Result of `status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResult {
    /// This node's peer id.
    pub peer_id: PeerId,
    /// The configured name, if any.
    pub name: Option<String>,
    /// The endpoint ticket, absent when the daemon is not running.
    pub ticket: Option<EndpointTicket>,
    /// How many peers have been accepted.
    pub trusted_peers: u64,
    /// How many deliveries are still unacknowledged.
    pub pending_outbox: u64,
    /// How long the daemon has been up, in seconds.
    pub uptime_seconds: u64,
    /// Whether the daemon is running.
    pub daemon: DaemonState,
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// Longest line the client accepts, in bytes.
pub const MAX_LINE: usize = 16 * 1024 * 1024;

/// A failure talking to the daemon.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The socket could not be reached or the exchange failed.
    #[error("transport error")]
    Io(#[from] std::io::Error),
    /// A line was not valid JSON, or a result had the wrong shape.
    #[error("protocol error")]
    Protocol(#[from] serde_json::Error),
    /// The daemon answered with an error.
    #[error("{0}")]
    Rpc(RpcError),
    /// The daemon closed the connection before answering.
    #[error("the daemon closed the connection")]
    Closed,
}

impl ClientError {
    /// The RPC error, if the daemon produced one.
    pub fn as_rpc(&self) -> Option<&RpcError> {
        match self {
            ClientError::Rpc(error) => Some(error),
            _ => None,
        }
    }
}

impl From<tokio_util::codec::LinesCodecError> for ClientError {
    fn from(error: tokio_util::codec::LinesCodecError) -> Self {
        ClientError::Io(std::io::Error::other(error))
    }
}

/// An NDJSON client for the daemon socket.
///
/// Requests are written one line at a time; [`Client::next_frame`] yields whatever
/// the daemon sends back, so a caller can interleave responses with pushed
/// [`Event`]s (which is what `recv --wait` and `recv --follow` do).
pub struct Client {
    sink: futures::stream::SplitSink<Framed<tokio::net::UnixStream, LinesCodec>, String>,
    stream: futures::stream::SplitStream<Framed<tokio::net::UnixStream, LinesCodec>>,
    next_id: RequestId,
}

impl Client {
    /// Connects to the daemon listening on `path`.
    pub async fn connect(path: impl AsRef<std::path::Path>) -> Result<Self, ClientError> {
        let stream = tokio::net::UnixStream::connect(path).await?;
        let framed = Framed::new(stream, LinesCodec::new_with_max_length(MAX_LINE));
        let (sink, stream) = framed.split();
        Ok(Self {
            sink,
            stream,
            next_id: 1,
        })
    }

    /// Sends a request and returns its correlation id, without reading the reply.
    pub async fn send<P: Serialize>(
        &mut self,
        method: Method,
        params: P,
    ) -> Result<RequestId, ClientError> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::with_params(Some(id), method, params)?;
        let line = serde_json::to_string(&request)?;
        self.sink.send(line).await?;
        Ok(id)
    }

    /// Reads the next frame, or `None` when the daemon closes the connection.
    pub async fn next_frame(&mut self) -> Result<Option<Frame>, ClientError> {
        loop {
            match self.stream.next().await {
                None => return Ok(None),
                Some(Err(error)) => return Err(error.into()),
                Some(Ok(line)) if line.trim().is_empty() => continue,
                Some(Ok(line)) => return Ok(Some(serde_json::from_str(&line)?)),
            }
        }
    }

    /// Sends a request and reads frames until its response arrives, forwarding
    /// any interleaved events to `on_event`.
    ///
    /// Returns [`ClientError::Closed`] when the daemon closes the connection
    /// before answering. This is the streaming-aware core of [`Client::call`];
    /// `recv --wait`, `recv --follow` and the later TUI/web fronts reuse it.
    pub async fn call_streaming<P, R, F>(
        &mut self,
        method: Method,
        params: P,
        mut on_event: F,
    ) -> Result<R, ClientError>
    where
        P: Serialize,
        R: de::DeserializeOwned,
        F: FnMut(&Event),
    {
        let id = self.send(method, params).await?;
        loop {
            match self.next_frame().await? {
                None => return Err(ClientError::Closed),
                Some(Frame::Event(event)) => on_event(&event),
                Some(Frame::Response(response)) => {
                    if response.id() != Some(id) {
                        continue;
                    }
                    return match response {
                        Response::Ok { result, .. } => Ok(serde_json::from_value(result)?),
                        Response::Error { error, .. } => Err(ClientError::Rpc(error)),
                    };
                }
            }
        }
    }

    /// Sends a request and reads frames until its response arrives, dropping any
    /// interleaved events.
    pub async fn call<P: Serialize, R: de::DeserializeOwned>(
        &mut self,
        method: Method,
        params: P,
    ) -> Result<R, ClientError> {
        self.call_streaming(method, params, |_| {}).await
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("next_id", &self.next_id)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_round_trips() {
        let params = SendParams {
            target: Target::parse("@bob").unwrap(),
            body: "hi".into(),
        };
        let request = Request::with_params(Some(1), Method::Send, params.clone()).unwrap();
        let json = serde_json::to_string(&request).unwrap();
        // serde_json orders object keys, so compare as a value rather than a string.
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap(),
            serde_json::json!({
                "id": 1,
                "method": "send",
                "params": {"target": "@bob", "body": "hi"},
            })
        );
        let back: Request = serde_json::from_str(&json).unwrap();
        assert_eq!(back, request);
        assert_eq!(back.params::<SendParams>().unwrap(), params);
    }

    #[test]
    fn request_without_id_or_params_round_trips() {
        let request = Request::new(None, Method::Ping);
        let json = serde_json::to_string(&request).unwrap();
        assert_eq!(json, "{\"method\":\"ping\",\"params\":null}");
        assert_eq!(serde_json::from_str::<Request>(&json).unwrap(), request);
    }

    #[test]
    fn success_response_matches_the_wire_shape() {
        let result = SendResult {
            message_id: MessageId::of(b"hi"),
            delivered_to: vec![PeerId::from_public_key(
                iroh::SecretKey::generate().public(),
            )],
        };
        let response = Response::ok_with(Some(1), &result).unwrap();
        let json = serde_json::to_string(&response).unwrap();
        assert!(json.starts_with("{\"id\":1,\"ok\":true,\"result\":{"));
        assert_eq!(serde_json::from_str::<Response>(&json).unwrap(), response);
    }

    #[test]
    fn error_response_matches_the_wire_shape() {
        let response = Response::error(
            Some(7),
            RpcError::new(ErrorKind::NotTrusted, "peer is not trusted"),
        );
        let json = serde_json::to_string(&response).unwrap();
        assert_eq!(
            json,
            "{\"id\":7,\"ok\":false,\"error\":{\"kind\":\"not_trusted\",\"message\":\"peer is not trusted\"}}"
        );
        assert_eq!(serde_json::from_str::<Response>(&json).unwrap(), response);
    }

    #[test]
    fn inconsistent_responses_are_rejected() {
        for bad in [
            r#"{"id":1,"ok":true,"error":{"kind":"internal","message":"x"}}"#,
            r#"{"id":1,"ok":false,"result":null}"#,
            r#"{"id":1,"ok":false}"#,
        ] {
            assert!(
                serde_json::from_str::<Response>(bad).is_err(),
                "should reject {bad}"
            );
        }
        // `ok: true` with no result is a legitimate null result (e.g. `ping`).
        assert_eq!(
            serde_json::from_str::<Response>(r#"{"id":1,"ok":true}"#).unwrap(),
            Response::Ok {
                id: Some(1),
                result: serde_json::Value::Null,
            }
        );
    }

    #[test]
    fn event_round_trips() {
        let event = Event::new(EventKind::Message, serde_json::json!({"body": "hi"})).unwrap();
        let json = serde_json::to_string(&event).unwrap();
        assert_eq!(json, "{\"event\":\"message\",\"data\":{\"body\":\"hi\"}}");
        assert_eq!(serde_json::from_str::<Event>(&json).unwrap(), event);
    }

    #[test]
    fn frame_distinguishes_events_from_responses() {
        let event = r#"{"event":"message","data":{}}"#;
        let response = r#"{"id":1,"ok":true,"result":null}"#;
        assert!(matches!(
            serde_json::from_str::<Frame>(event).unwrap(),
            Frame::Event(_)
        ));
        assert!(matches!(
            serde_json::from_str::<Frame>(response).unwrap(),
            Frame::Response(_)
        ));
    }

    #[test]
    fn method_taxonomy_is_exhaustive() {
        for method in Method::ALL {
            assert!(method.is_known());
            let json = serde_json::to_string(&method).unwrap();
            assert_eq!(json, format!("\"{}\"", method.as_str()));
            assert_eq!(serde_json::from_str::<Method>(&json).unwrap(), method);
        }
        // Exhaustive match: adding a variant without updating this fails to compile.
        for method in Method::ALL {
            match method {
                Method::Identity
                | Method::Status
                | Method::Accept
                | Method::PeerInvite
                | Method::Send
                | Method::SendFile
                | Method::Broadcast
                | Method::BroadcastFile
                | Method::Recv
                | Method::Subscribe
                | Method::History
                | Method::Peers
                | Method::PeerRename
                | Method::RoomCreate
                | Method::RoomList
                | Method::RoomInvite
                | Method::RoomJoin
                | Method::RoomShow
                | Method::RoomLeave
                | Method::Ping
                | Method::Stop => {}
                Method::Other(name) => panic!("unexpected unknown method {name}"),
            }
        }
    }

    #[test]
    fn unknown_methods_are_preserved() {
        let json = "\"frobnicate\"";
        let method = serde_json::from_str::<Method>(json).unwrap();
        assert_eq!(method, Method::Other("frobnicate".into()));
        assert!(!method.is_known());
        assert_eq!(serde_json::to_string(&method).unwrap(), json);
    }

    #[test]
    fn error_kind_taxonomy_is_exhaustive() {
        for kind in ErrorKind::ALL {
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(json, format!("\"{}\"", kind.as_str()));
            assert_eq!(serde_json::from_str::<ErrorKind>(&json).unwrap(), kind);
        }
        // Exhaustive match: adding a variant without updating this fails to compile.
        for kind in ErrorKind::ALL {
            match kind {
                ErrorKind::NotTrusted
                | ErrorKind::UnknownPeer
                | ErrorKind::NotFound
                | ErrorKind::InvalidTarget
                | ErrorKind::InvalidRequest
                | ErrorKind::NotImplemented
                | ErrorKind::Timeout
                | ErrorKind::Internal => {}
            }
        }
        assert!(serde_json::from_str::<ErrorKind>("\"no_such_kind\"").is_err());
    }

    #[test]
    fn event_kind_taxonomy_is_exhaustive() {
        for kind in EventKind::ALL {
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(json, format!("\"{}\"", kind.as_str()));
            assert_eq!(serde_json::from_str::<EventKind>(&json).unwrap(), kind);
        }
        assert_eq!(
            EventKind::from_wire("future"),
            EventKind::Other("future".into())
        );
    }

    #[test]
    fn all_known_method_names_are_unique() {
        let mut names: Vec<&str> = Method::ALL.iter().map(Method::as_str).collect();
        names.sort_unstable();
        let before = names.len();
        names.dedup();
        assert_eq!(before, names.len(), "duplicate method names");

        let mut kinds: Vec<&str> = ErrorKind::ALL.iter().map(|k| k.as_str()).collect();
        kinds.sort_unstable();
        let before = kinds.len();
        kinds.dedup();
        assert_eq!(before, kinds.len(), "duplicate error kinds");
    }
}
