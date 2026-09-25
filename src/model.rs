//! Domain types shared by the daemon, the CLI and the wire protocol.
//!
//! Identifiers are derived, not invented, so they are stable across runs and
//! across nodes: [`PeerId`] is an ed25519 public key, [`MessageId`] is the
//! blake3 hash of the canonical message body, and [`RoomId`] is an opaque
//! 32-byte identifier.
//!
//! Following "parse, don't validate", the fallible constructors here ([`Target::parse`],
//! [`RoomName::parse`], [`Timestamp::parse`], …) return types whose invariants
//! downstream code may rely on without re-checking.

use std::{fmt, str::FromStr};

use iroh::{PublicKey, Signature};
use iroh_tickets::{Ticket, endpoint::EndpointTicket};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

// ---------------------------------------------------------------------------
// Identifiers
// ---------------------------------------------------------------------------

/// A peer's stable network identity: the ed25519 public key of its iroh
/// endpoint.
///
/// Renders as 64 lowercase hex characters. Parsing also accepts the z-base-32
/// form that iroh uses elsewhere.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PeerId(PublicKey);

impl PeerId {
    /// Wraps an already-validated public key.
    pub const fn from_public_key(key: PublicKey) -> Self {
        Self(key)
    }

    /// The underlying iroh public key.
    pub const fn as_public_key(self) -> PublicKey {
        self.0
    }

    /// The raw 32-byte key.
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId({self})")
    }
}

impl FromStr for PeerId {
    type Err = iroh::KeyParsingError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.parse()?))
    }
}

impl From<PublicKey> for PeerId {
    fn from(key: PublicKey) -> Self {
        Self(key)
    }
}

impl From<PeerId> for PublicKey {
    fn from(id: PeerId) -> Self {
        id.0
    }
}

/// The content-addressed id of a message: the blake3 hash of its canonical
/// encoding (see [`crate::daemon::protocol`]).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct MessageId(blake3::Hash);

impl MessageId {
    /// Hashes `bytes`, which must be the canonical encoding of a message body.
    pub fn of(bytes: &[u8]) -> Self {
        Self(blake3::hash(bytes))
    }

    /// The raw 32-byte digest.
    pub fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.to_hex())
    }
}

impl fmt::Debug for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MessageId({self})")
    }
}

impl FromStr for MessageId {
    type Err = blake3::HexError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.parse()?))
    }
}

/// The number of random bytes in a [`Nonce`].
const NONCE_LEN: usize = 16;

/// A per-send random nonce.
///
/// It makes two otherwise identical sends distinct messages, while travelling
/// inside the envelope so that a replayed envelope still hashes to the same
/// [`MessageId`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Nonce([u8; NONCE_LEN]);

impl Nonce {
    /// Draws a fresh nonce from the operating system's randomness source.
    pub fn generate() -> Result<Self, NonceError> {
        let mut bytes = [0u8; NONCE_LEN];
        getrandom::fill(&mut bytes).map_err(|error| NonceError(error.to_string()))?;
        Ok(Self(bytes))
    }

    /// The raw nonce bytes.
    pub const fn as_bytes(&self) -> &[u8; NONCE_LEN] {
        &self.0
    }
}

impl fmt::Display for Nonce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&encode_hex(&self.0))
    }
}

impl fmt::Debug for Nonce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Nonce({self})")
    }
}

impl FromStr for Nonce {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = decode_hex_exact(s, NONCE_LEN)?;
        let mut nonce = [0u8; NONCE_LEN];
        nonce.copy_from_slice(&bytes);
        Ok(Self(nonce))
    }
}

/// Error from generating a [`Nonce`].
#[derive(Debug, thiserror::Error)]
#[error("could not obtain randomness for a message nonce: {0}")]
pub struct NonceError(String);

/// The number of random bytes in an [`InviteToken`].
const INVITE_TOKEN_LEN: usize = 32;

/// The secret carried by a peer invite ticket.
///
/// The inviter stores it alongside the ticket it hands out, so a join handshake
/// that presents the token is provably redeeming an invite the inviter issued —
/// which is what lets the inviter trust the joiner without trusting an
/// unsolicited handshake.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct InviteToken([u8; INVITE_TOKEN_LEN]);

impl InviteToken {
    /// Wraps raw token bytes.
    pub const fn from_bytes(bytes: [u8; INVITE_TOKEN_LEN]) -> Self {
        Self(bytes)
    }

    /// Draws a fresh token from the operating system's randomness source.
    pub fn generate() -> Result<Self, InviteTokenError> {
        let mut bytes = [0u8; INVITE_TOKEN_LEN];
        getrandom::fill(&mut bytes).map_err(|error| InviteTokenError(error.to_string()))?;
        Ok(Self(bytes))
    }

    /// The raw token bytes.
    pub const fn as_bytes(&self) -> &[u8; INVITE_TOKEN_LEN] {
        &self.0
    }
}

impl fmt::Display for InviteToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&encode_hex(&self.0))
    }
}

impl fmt::Debug for InviteToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InviteToken({self})")
    }
}

impl FromStr for InviteToken {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = decode_hex_exact(s, INVITE_TOKEN_LEN)?;
        let mut token = [0u8; INVITE_TOKEN_LEN];
        token.copy_from_slice(&bytes);
        Ok(Self(token))
    }
}

/// Error from generating an [`InviteToken`].
#[derive(Debug, thiserror::Error)]
#[error("could not obtain randomness for an invite token: {0}")]
pub struct InviteTokenError(String);

/// The opaque identifier of a room. Rooms are logical: this id is what a message
/// carries, while membership and keys live with the members.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct RoomId([u8; 32]);

impl RoomId {
    /// Wraps a raw 32-byte room identifier.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// The raw 32-byte identifier.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&encode_hex(&self.0))
    }
}

impl fmt::Debug for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RoomId({self})")
    }
}

impl FromStr for RoomId {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bytes = decode_hex_exact(s, 32)?;
        let mut id = [0u8; 32];
        id.copy_from_slice(&bytes);
        Ok(Self(id))
    }
}

/// Error from parsing a fixed-width hex identifier.
#[derive(Debug, thiserror::Error)]
pub enum IdError {
    /// The input was not the expected number of hex characters.
    #[error("expected {expected} hex characters, found {found}")]
    Length {
        /// The number of characters expected.
        expected: usize,
        /// The number of characters found.
        found: usize,
    },
    /// The input contained a character that is not hex.
    #[error("invalid hex character `{0}`")]
    Hex(char),
}

// ---------------------------------------------------------------------------
// Time
// ---------------------------------------------------------------------------

/// A UTC instant truncated to whole seconds.
///
/// Truncation is what makes the RFC 3339 rendering canonical, which the wire
/// protocol depends on: one instant always encodes to one string, hence to one
/// set of signed bytes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(OffsetDateTime);

impl Timestamp {
    /// The current instant.
    pub fn now() -> Self {
        Self::truncate(OffsetDateTime::now_utc())
    }

    /// Builds a timestamp from whole seconds since the Unix epoch.
    pub fn from_unix_seconds(seconds: i64) -> Result<Self, TimestampError> {
        Ok(Self::truncate(OffsetDateTime::from_unix_timestamp(
            seconds,
        )?))
    }

    /// Whole seconds since the Unix epoch.
    pub fn unix_seconds(&self) -> i64 {
        self.0.unix_timestamp()
    }

    /// Parses an RFC 3339 instant, discarding any sub-second component.
    pub fn parse(s: &str) -> Result<Self, TimestampError> {
        Ok(Self::truncate(OffsetDateTime::parse(s, &Rfc3339)?))
    }

    /// Renders the canonical RFC 3339 form: UTC, whole seconds, `Z` suffix.
    pub fn to_rfc3339(&self) -> String {
        self.0
            .format(&Rfc3339)
            .unwrap_or_else(|_| String::from("1970-01-01T00:00:00Z"))
    }

    fn truncate(instant: OffsetDateTime) -> Self {
        Self(OffsetDateTime::from_unix_timestamp(instant.unix_timestamp()).unwrap_or(instant))
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

impl fmt::Debug for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Timestamp({self})")
    }
}

impl FromStr for Timestamp {
    type Err = TimestampError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Error from building or parsing a [`Timestamp`].
#[derive(Debug, thiserror::Error)]
pub enum TimestampError {
    /// The string was not a valid RFC 3339 instant.
    #[error("not a valid RFC 3339 timestamp")]
    Parse(#[from] time::error::Parse),
    /// The instant is outside the representable range.
    #[error("timestamp is out of range")]
    Range(#[from] time::error::ComponentRange),
}

// ---------------------------------------------------------------------------
// Enumerations
// ---------------------------------------------------------------------------

/// The kind of payload a message carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    /// A UTF-8 text body.
    Text,
    /// A named binary attachment encoded in the message body.
    File,
    /// A room invite handed to a peer over an authenticated DM.
    ///
    /// The body is a [`crate::room::RoomTicket`] string; it never reaches
    /// `atch msg recv` (see `db::messages`).
    RoomInvite,
    /// An accept handshake handed to a peer over an authenticated DM.
    ///
    /// The body is an [`crate::invite::AcceptHandshake`]: the invite token plus
    /// the sender's own [`EndpointTicket`]. Receiving one redeems an invite we
    /// issued, so it authorizes the trust and records the sender's ticket. Like
    /// a room invite it is a point-to-point control message and never reaches
    /// `atch msg recv` (see `db::messages`).
    PeerAccept,
}

impl MessageKind {
    /// Every known kind, for exhaustive tests and iteration.
    pub const ALL: [MessageKind; 4] = [
        MessageKind::Text,
        MessageKind::File,
        MessageKind::RoomInvite,
        MessageKind::PeerAccept,
    ];

    /// The wire/database spelling of this kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            MessageKind::Text => "text",
            MessageKind::File => "file",
            MessageKind::RoomInvite => "room_invite",
            MessageKind::PeerAccept => "peer_accept",
        }
    }

    /// Parses the wire/database spelling.
    pub fn parse(s: &str) -> Result<Self, UnknownMessageKind> {
        match s {
            "text" => Ok(MessageKind::Text),
            "file" => Ok(MessageKind::File),
            "room_invite" => Ok(MessageKind::RoomInvite),
            "peer_accept" => Ok(MessageKind::PeerAccept),
            other => Err(UnknownMessageKind(other.to_owned())),
        }
    }
}

impl fmt::Display for MessageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MessageKind {
    type Err = UnknownMessageKind;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Error from parsing an unrecognised message kind.
#[derive(Debug, thiserror::Error)]
#[error("unknown message kind `{0}`")]
pub struct UnknownMessageKind(pub String);

/// Whether a peer has been accepted into our trust set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustState {
    /// Accepted by an explicit `atch peer accept`; DMs to this peer are allowed.
    Trusted,
    /// Known but not accepted; sending is refused.
    Untrusted,
}

impl TrustState {
    /// Every trust state.
    pub const ALL: [TrustState; 2] = [TrustState::Trusted, TrustState::Untrusted];

    /// The database representation (`1`/`0`).
    pub const fn as_bool(self) -> bool {
        matches!(self, TrustState::Trusted)
    }

    /// Rebuilds a state from its database representation.
    pub const fn from_bool(trusted: bool) -> Self {
        if trusted {
            TrustState::Trusted
        } else {
            TrustState::Untrusted
        }
    }
}

// ---------------------------------------------------------------------------
// Channels
// ---------------------------------------------------------------------------

/// The wire-level label of a conversation.
///
/// A DM is identified by its recipient (`to`), so the channel itself carries no
/// peer. A room carries its id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Channel {
    /// A direct message.
    Dm,
    /// A room message.
    Room {
        /// The room the message belongs to.
        room_id: RoomId,
    },
}

/// The local identity of a conversation, used for read cursors and outbox
/// bookkeeping.
///
/// Unlike [`Channel`], a DM channel is bound to a specific remote peer from
/// *this* node's point of view, which is what `atch msg recv --dm <alias>` and
/// per-peer read cursors need.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChannelKey {
    /// A DM between `local` and `peer`.
    Dm {
        /// This node's peer id.
        local: PeerId,
        /// The remote peer's id.
        peer: PeerId,
    },
    /// A room channel.
    Room {
        /// The room identifier.
        room_id: RoomId,
    },
}

impl ChannelKey {
    /// The DM channel between two peers.
    pub const fn dm(local: PeerId, peer: PeerId) -> Self {
        ChannelKey::Dm { local, peer }
    }

    /// The channel of a room.
    pub const fn room(room_id: RoomId) -> Self {
        ChannelKey::Room { room_id }
    }
}

impl fmt::Display for ChannelKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChannelKey::Dm { local, peer } => write!(f, "dm:{local}:{peer}"),
            ChannelKey::Room { room_id } => write!(f, "room:{room_id}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Names
// ---------------------------------------------------------------------------

/// A validated room name: non-empty and free of whitespace and control
/// characters. Unicode is allowed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RoomName(String);

impl RoomName {
    /// Validates `s` as a room name.
    pub fn parse(s: &str) -> Result<Self, NameError> {
        validate_name(s).map(Self)
    }

    /// The name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RoomName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RoomName {
    type Err = NameError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl From<RoomName> for String {
    fn from(name: RoomName) -> Self {
        name.0
    }
}

/// A validated peer alias: the same character rules as a [`RoomName`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PeerAlias(String);

impl PeerAlias {
    /// Validates `s` as a peer alias.
    pub fn parse(s: &str) -> Result<Self, NameError> {
        validate_name(s).map(Self)
    }

    /// The alias as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PeerAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for PeerAlias {
    type Err = NameError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl From<PeerAlias> for String {
    fn from(alias: PeerAlias) -> Self {
        alias.0
    }
}

/// A way to name a known peer on the command line.
///
/// Grammar:
///
/// - `@name` is a local alias,
/// - a bare string is an endpoint id, or any prefix of one that is unique among
///   the known peers.
///
/// The sigil is what disambiguates, so a peer whose alias looks like hex is
/// still reachable as `@that-name`, and a short prefix like `a3f9` reaches a
/// peer whose full id starts with it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PeerRef {
    /// A local alias, written `@name`.
    Alias(PeerAlias),
    /// A (possibly partial) endpoint id, written bare.
    Prefix(String),
}

/// Longest endpoint id prefix a [`PeerRef`] will accept.
const PEER_ID_HEX_LEN: usize = 64;

impl PeerRef {
    /// Parses `@alias` or a bare endpoint-id prefix.
    pub fn parse(input: &str) -> Result<Self, PeerRefError> {
        let input = input.trim();
        if input.is_empty() {
            return Err(PeerRefError::Empty);
        }
        if let Some(rest) = input.strip_prefix('@') {
            return match PeerAlias::parse(rest) {
                Ok(alias) => Ok(PeerRef::Alias(alias)),
                Err(NameError::Empty) => Err(PeerRefError::MissingName),
                Err(source) => Err(PeerRefError::InvalidAlias { source }),
            };
        }
        if input.len() > PEER_ID_HEX_LEN || !input.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(PeerRefError::NotAnIdPrefix(input.to_owned()));
        }
        Ok(PeerRef::Prefix(input.to_ascii_lowercase()))
    }

    /// The prefix, lowercased, when this is a bare id reference.
    pub fn prefix(&self) -> Option<&str> {
        match self {
            PeerRef::Alias(_) => None,
            PeerRef::Prefix(prefix) => Some(prefix),
        }
    }
}

impl fmt::Display for PeerRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PeerRef::Alias(alias) => write!(f, "@{alias}"),
            PeerRef::Prefix(prefix) => f.write_str(prefix),
        }
    }
}

impl FromStr for PeerRef {
    type Err = PeerRefError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Error from parsing a [`PeerRef`].
#[derive(Debug, thiserror::Error)]
pub enum PeerRefError {
    /// The reference was empty or only whitespace.
    #[error("peer reference is empty")]
    Empty,
    /// A `@` sigil was not followed by a name.
    #[error("`@` must be followed by an alias")]
    MissingName,
    /// The alias was invalid.
    #[error("invalid alias: {source}")]
    InvalidAlias {
        /// The cause.
        #[source]
        source: NameError,
    },
    /// A bare reference was not a plausible endpoint-id prefix.
    #[error("`{0}` is not an endpoint id prefix; write `@{0}` for an alias")]
    NotAnIdPrefix(String),
}

#[derive(Debug, thiserror::Error)]
pub enum NameError {
    /// The name was empty.
    #[error("name is empty")]
    Empty,
    /// The name contained whitespace or a control character.
    #[error("name must not contain whitespace or control characters")]
    NotPrintable,
    /// The name was too long to encode in a room ticket's `u16` length field.
    #[error("name is too long (at most {max} bytes)")]
    TooLong {
        /// The largest accepted length, in bytes.
        max: usize,
    },
}

/// Largest name a [`RoomName`] may have, matching a room ticket's `u16` length
/// field so encoding can never truncate it.
pub const MAX_NAME_BYTES: usize = u16::MAX as usize;

fn validate_name(s: &str) -> Result<String, NameError> {
    if s.is_empty() {
        return Err(NameError::Empty);
    }
    if s.len() > MAX_NAME_BYTES {
        return Err(NameError::TooLong {
            max: MAX_NAME_BYTES,
        });
    }
    if s.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(NameError::NotPrintable);
    }
    Ok(s.to_owned())
}

// ---------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------

/// A parsed destination for `atch msg send` / `atch msg recv`.
///
/// Grammar (per the command surface):
///
/// - a bare word is a room,
/// - `#name` is an explicit room,
/// - `@name` is a DM to a trusted peer's alias,
/// - an endpoint ticket string is an ad-hoc peer.
///
/// The whole input is trimmed; the name inside a sigil may not contain
/// whitespace. A word that starts with the ticket prefix but does not decode is
/// an error rather than a room, so that a mistyped ticket is never silently
/// treated as a room name (spell such a room as `#endpoint…`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A room, addressed by name.
    Room(RoomName),
    /// A DM addressed by a trusted peer's alias.
    Alias(PeerAlias),
    /// A peer addressed directly by its endpoint ticket.
    Ticket(Box<EndpointTicket>),
}

/// The string prefix every [`EndpointTicket`] starts with.
const TICKET_PREFIX: &str = <EndpointTicket as Ticket>::KIND;

impl Target {
    /// Parses a target string.
    pub fn parse(input: &str) -> Result<Self, TargetError> {
        let input = input.trim();
        if input.is_empty() {
            return Err(TargetError::Empty);
        }
        if let Some(rest) = input.strip_prefix('#') {
            return RoomName::parse(rest)
                .map(Target::Room)
                .map_err(|source| name_error('#', source));
        }
        if let Some(rest) = input.strip_prefix('@') {
            return PeerAlias::parse(rest)
                .map(Target::Alias)
                .map_err(|source| name_error('@', source));
        }
        if input.starts_with(TICKET_PREFIX) {
            let ticket = input
                .parse::<EndpointTicket>()
                .map_err(|source| TargetError::InvalidTicket { source })?;
            return Ok(Target::Ticket(Box::new(ticket)));
        }
        RoomName::parse(input)
            .map(Target::Room)
            .map_err(|source| TargetError::InvalidName { source })
    }
}

fn name_error(sigil: char, source: NameError) -> TargetError {
    match source {
        NameError::Empty => TargetError::MissingName { sigil },
        other => TargetError::InvalidName { source: other },
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Target::Room(name) => write!(f, "#{name}"),
            Target::Alias(alias) => write!(f, "@{alias}"),
            Target::Ticket(ticket) => write!(f, "{ticket}"),
        }
    }
}

impl FromStr for Target {
    type Err = TargetError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<String> for Target {
    type Error = TargetError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<Target> for String {
    fn from(target: Target) -> Self {
        target.to_string()
    }
}

/// Error from parsing a [`Target`].
#[derive(Debug, thiserror::Error)]
pub enum TargetError {
    /// The target was empty or only whitespace.
    #[error("target is empty")]
    Empty,
    /// A sigil was not followed by a name.
    #[error("`{sigil}` must be followed by a name")]
    MissingName {
        /// The sigil (`#` or `@`).
        sigil: char,
    },
    /// The name after a bare word or sigil was invalid.
    #[error("invalid name: {source}")]
    InvalidName {
        /// The cause.
        #[source]
        source: NameError,
    },
    /// The input looked like a ticket but did not decode.
    #[error("invalid endpoint ticket")]
    InvalidTicket {
        /// The cause.
        #[source]
        source: iroh_tickets::ParseError,
    },
}

// ---------------------------------------------------------------------------
// Records
// ---------------------------------------------------------------------------

/// A known peer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Peer {
    /// The peer's endpoint id.
    pub id: PeerId,
    /// The local alias, if one was assigned.
    pub alias: Option<PeerAlias>,
    /// The ticket last seen for this peer, if any.
    pub ticket: Option<EndpointTicket>,
    /// Whether DMs to this peer are allowed.
    pub trust: TrustState,
    /// When the peer was accepted.
    pub accepted_at: Option<Timestamp>,
    /// When the peer was last seen online.
    pub last_seen_at: Option<Timestamp>,
}

/// How a peer is rendered when it is displayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PeerFormat {
    /// The alias when one is set, otherwise the shortest unique id prefix.
    #[default]
    Alias,
    /// Always the shortest unique id prefix.
    Short,
    /// Always the full endpoint id.
    Full,
}

impl PeerFormat {
    /// Parses a `--peer-format` value.
    pub fn parse(raw: &str) -> Result<Self, PeerFormatError> {
        match raw {
            "alias" => Ok(PeerFormat::Alias),
            "short" => Ok(PeerFormat::Short),
            "full" => Ok(PeerFormat::Full),
            other => Err(PeerFormatError(other.to_owned())),
        }
    }
}

impl fmt::Display for PeerFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            PeerFormat::Alias => "alias",
            PeerFormat::Short => "short",
            PeerFormat::Full => "full",
        })
    }
}

impl FromStr for PeerFormat {
    type Err = PeerFormatError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Error from parsing a [`PeerFormat`].
#[derive(Debug, thiserror::Error)]
#[error("unknown peer format `{0}`; expected `alias`, `short` or `full`")]
pub struct PeerFormatError(String);

/// Shortest id prefix used when shortening, so a short prefix stays readable.
const MIN_ID_PREFIX: usize = 4;

impl Peer {
    /// The label to show for this peer under `format`.
    ///
    /// `all` is the set the peer is displayed alongside; shortening lengthens the
    /// prefix until it is unique within it, so two peers never render alike.
    pub fn label(&self, all: &[Peer], format: PeerFormat) -> String {
        match format {
            PeerFormat::Full => self.id.to_string(),
            PeerFormat::Short => self.short_id(all),
            PeerFormat::Alias => self
                .alias
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| self.short_id(all)),
        }
    }

    /// The shortest prefix of this peer's id that is unique within `all`.
    pub fn short_id(&self, all: &[Peer]) -> String {
        let full = self.id.to_string();
        for len in MIN_ID_PREFIX..full.len() {
            let prefix = &full[..len];
            let matches = all
                .iter()
                .filter(|peer| peer.id.to_string().starts_with(prefix))
                .count();
            if matches == 1 {
                return prefix.to_owned();
            }
        }
        full
    }
}

/// A room.
///
/// Not `Serialize`: the RPC surface exposes only a redacted summary (see
/// `ipc::RoomSummary`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Room {
    /// The room's opaque identifier.
    pub id: RoomId,
    /// The human-facing, locally unique name.
    pub name: RoomName,
    /// When the room was created locally.
    pub created_at: Timestamp,
}

/// A stored message.
///
/// The `seq` field is assigned by the store (see
/// [`crate::db::messages::insert_if_absent`]); a value carried by an incoming,
/// not-yet-stored message is ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// The content-addressed message id.
    pub id: MessageId,
    /// The room, or `None` for a DM.
    pub room_id: Option<RoomId>,
    /// The author's endpoint id.
    pub sender_id: PeerId,
    /// The recipient's endpoint id, or `None` for a room message.
    pub recipient_id: Option<PeerId>,
    /// The payload kind.
    pub kind: MessageKind,
    /// The text body.
    pub body: String,
    /// The blake3 hash (hex) of an attached blob, if any.
    pub blob_hash: Option<String>,
    /// The author's wall-clock timestamp.
    pub ts: Timestamp,
    /// The author's Lamport counter.
    pub lamport: u64,
    /// This node's per-channel sequence number.
    pub seq: i64,
    /// The author's ed25519 signature over the canonical body.
    #[serde(with = "signature_hex")]
    pub sig: Signature,
    /// The per-send nonce that keeps distinct sends distinct.
    pub nonce: Nonce,
}

impl Message {
    /// The local channel this message belongs to, from `local`'s point of view.
    ///
    /// Returns `None` for a DM that names no counterparty relative to `local`.
    pub fn channel_key(&self, local: PeerId) -> Option<ChannelKey> {
        if let Some(room_id) = self.room_id {
            return Some(ChannelKey::room(room_id));
        }
        let peer = if self.sender_id == local {
            self.recipient_id?
        } else {
            self.sender_id
        };
        Some(ChannelKey::dm(local, peer))
    }

    /// Whether this message was authored by `local`.
    pub fn is_from(&self, local: PeerId) -> bool {
        self.sender_id == local
    }
}

// ---------------------------------------------------------------------------
// Hex helpers and serde adapters
// ---------------------------------------------------------------------------

pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    const TABLE: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(char::from(TABLE[(byte >> 4) as usize]));
        out.push(char::from(TABLE[(byte & 0x0f) as usize]));
    }
    out
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn decode_hex_exact(s: &str, bytes: usize) -> Result<Vec<u8>, IdError> {
    if s.len() != bytes * 2 {
        return Err(IdError::Length {
            expected: bytes * 2,
            found: s.len(),
        });
    }
    let raw = s.as_bytes();
    let mut out = Vec::with_capacity(bytes);
    for i in (0..raw.len()).step_by(2) {
        let hi = hex_val(raw[i]).ok_or(IdError::Hex(char::from(raw[i])))?;
        let lo = hex_val(raw[i + 1]).ok_or(IdError::Hex(char::from(raw[i + 1])))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

/// Renders a signature as 128 lowercase hex characters.
pub fn signature_to_hex(sig: &Signature) -> String {
    encode_hex(&sig.to_bytes())
}

/// Parses a signature from its 128-character hex encoding.
pub fn signature_from_hex(raw: &str) -> Result<Signature, IdError> {
    let bytes = decode_hex_exact(raw, Signature::LENGTH)?;
    let mut arr = [0u8; Signature::LENGTH];
    arr.copy_from_slice(&bytes);
    Ok(Signature::from_bytes(&arr))
}

/// Serde adapter that renders an [`iroh::Signature`] as 128 lowercase hex
/// characters rather than the 64-element byte array serde would otherwise pick.
pub mod signature_hex {
    use super::{Signature, signature_from_hex, signature_to_hex};
    use serde::{Deserialize, Deserializer, Serializer, de};

    /// Encodes a signature as a hex string.
    pub fn serialize<S: Serializer>(sig: &Signature, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&signature_to_hex(sig))
    }

    /// Decodes a signature from a hex string.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Signature, D::Error> {
        let raw = String::deserialize(deserializer)?;
        signature_from_hex(&raw).map_err(de::Error::custom)
    }
}

// ---------------------------------------------------------------------------
// Serde for derived string newtypes
// ---------------------------------------------------------------------------

macro_rules! string_newtype_serde {
    ($ty:ty, $err:ty) => {
        impl Serialize for $ty {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(self)
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let raw = String::deserialize(deserializer)?;
                raw.parse::<$ty>()
                    .map_err(|e: $err| serde::de::Error::custom(e))
            }
        }
    };
}

string_newtype_serde!(PeerId, iroh::KeyParsingError);
string_newtype_serde!(MessageId, blake3::HexError);
string_newtype_serde!(Nonce, IdError);
string_newtype_serde!(InviteToken, IdError);
string_newtype_serde!(RoomId, IdError);
string_newtype_serde!(RoomName, NameError);
string_newtype_serde!(PeerAlias, NameError);
string_newtype_serde!(PeerRef, PeerRefError);
string_newtype_serde!(Timestamp, TimestampError);
string_newtype_serde!(Target, TargetError);

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(input: &str) -> Result<Target, TargetError> {
        Target::parse(input)
    }

    #[test]
    fn bare_word_is_a_room() {
        assert_eq!(
            parse("general").unwrap(),
            Target::Room(RoomName::parse("general").unwrap())
        );
    }

    #[test]
    fn hash_sigil_is_a_room() {
        assert_eq!(
            parse("#general").unwrap(),
            Target::Room(RoomName::parse("general").unwrap())
        );
    }

    #[test]
    fn at_sigil_is_a_dm() {
        assert_eq!(
            parse("@bob").unwrap(),
            Target::Alias(PeerAlias::parse("bob").unwrap())
        );
    }

    #[test]
    fn surrounding_whitespace_is_trimmed() {
        assert_eq!(
            parse("  @bob\t\n").unwrap(),
            Target::Alias(PeerAlias::parse("bob").unwrap())
        );
        assert_eq!(
            parse(" general ").unwrap(),
            Target::Room(RoomName::parse("general").unwrap())
        );
    }

    #[test]
    fn internal_whitespace_in_a_name_is_rejected() {
        assert!(matches!(
            parse("@bob smith"),
            Err(TargetError::InvalidName { .. })
        ));
        assert!(matches!(
            parse("two words"),
            Err(TargetError::InvalidName { .. })
        ));
    }

    #[test]
    fn a_name_longer_than_a_ticket_can_encode_is_rejected() {
        let longest = "a".repeat(MAX_NAME_BYTES);
        assert!(RoomName::parse(&longest).is_ok());
        let too_long = "a".repeat(MAX_NAME_BYTES + 1);
        assert!(matches!(
            RoomName::parse(&too_long),
            Err(NameError::TooLong { .. })
        ));
    }

    #[test]
    fn empty_and_whitespace_only_targets_are_rejected() {
        assert!(matches!(parse(""), Err(TargetError::Empty)));
        assert!(matches!(parse("   \n "), Err(TargetError::Empty)));
    }

    #[test]
    fn dangling_sigils_are_rejected() {
        assert!(matches!(
            parse("@"),
            Err(TargetError::MissingName { sigil: '@' })
        ));
        assert!(matches!(
            parse("#"),
            Err(TargetError::MissingName { sigil: '#' })
        ));
    }

    #[test]
    fn a_room_name_may_coexist_with_an_alias_of_the_same_name() {
        // The sigil, not the string, decides the mode.
        assert_eq!(
            parse("bob").unwrap(),
            Target::Room(RoomName::parse("bob").unwrap())
        );
        assert_eq!(
            parse("@bob").unwrap(),
            Target::Alias(PeerAlias::parse("bob").unwrap())
        );
        assert_ne!(
            parse("bob").unwrap(),
            parse("@bob").unwrap(),
            "the two interpretations must not collapse"
        );
    }

    #[test]
    fn unicode_names_round_trip() {
        for name in ["pokój", "会議", "rо́żowy", "naïve-42", "日本語-チャット"] {
            let target = parse(&format!("#{name}")).unwrap();
            assert_eq!(target, Target::Room(RoomName::parse(name).unwrap()));
            assert_eq!(target.to_string(), format!("#{name}"));
            assert_eq!(target.to_string().parse::<Target>().unwrap(), target);
        }
        let alias = parse("@żółć").unwrap();
        assert_eq!(alias.to_string(), "@żółć");
        assert_eq!(alias.to_string().parse::<Target>().unwrap(), alias);
    }

    #[test]
    fn control_characters_in_names_are_rejected() {
        assert!(parse("@bob\u{7}").is_err());
        assert!(parse("#a\u{0}b").is_err());
    }

    #[test]
    fn a_mistyped_ticket_is_an_error_not_a_room() {
        // Starts with the ticket prefix, so it must decode or fail loudly.
        let err = parse("endpointnot-base32!!!").unwrap_err();
        assert!(matches!(err, TargetError::InvalidTicket { .. }));
        // A bare word that does not look like a ticket is still a room.
        assert!(parse("endpointless-chat").is_err());
        // …and the room spelling works.
        assert_eq!(
            parse("#endpointless-chat").unwrap(),
            Target::Room(RoomName::parse("endpointless-chat").unwrap())
        );
    }

    #[test]
    fn a_valid_ticket_parses_and_round_trips() {
        use iroh::EndpointAddr;
        let key = iroh::SecretKey::generate();
        let ticket = EndpointTicket::new(EndpointAddr::new(key.public()));
        let text = ticket.to_string();
        let target = parse(&text).unwrap();
        assert!(matches!(target, Target::Ticket(_)));
        assert_eq!(target.to_string(), text);
        assert_eq!(target.to_string().parse::<Target>().unwrap(), target);
    }

    #[test]
    fn target_serde_is_the_canonical_string() {
        let target = Target::Alias(PeerAlias::parse("bob").unwrap());
        let json = serde_json::to_string(&target).unwrap();
        assert_eq!(json, "\"@bob\"");
        assert_eq!(serde_json::from_str::<Target>(&json).unwrap(), target);
        assert!(serde_json::from_str::<Target>("\"\"").is_err());
    }

    #[test]
    fn a_peer_ref_is_a_sigil_alias_or_a_bare_id_prefix() {
        let alias = PeerRef::parse("@bob").unwrap();
        assert_eq!(alias, PeerRef::Alias(PeerAlias::parse("bob").unwrap()));
        assert_eq!(alias.to_string(), "@bob");

        // A bare token is always an id prefix, never an alias.
        assert_eq!(
            PeerRef::parse("a3f9").unwrap(),
            PeerRef::Prefix("a3f9".into())
        );
        assert_eq!(
            PeerRef::parse("A3F9").unwrap(),
            PeerRef::Prefix("a3f9".into())
        );

        let key = iroh::SecretKey::generate();
        let id = PeerId::from_public_key(key.public());
        assert_eq!(
            PeerRef::parse(&id.to_string()).unwrap(),
            PeerRef::Prefix(id.to_string())
        );

        // `@` still forces the alias reading, even for hex-looking text.
        assert_eq!(
            PeerRef::parse(&format!("@{id}")).unwrap(),
            PeerRef::Alias(PeerAlias::parse(&id.to_string()).unwrap())
        );

        assert!(PeerRef::parse("").is_err());
        assert!(PeerRef::parse("@").is_err());
        assert!(
            PeerRef::parse("not-hex").is_err(),
            "a bare word is not an id"
        );
    }

    #[test]
    fn peer_ref_serde_is_the_canonical_string() {
        let reference = PeerRef::Prefix("a3f9".into());
        let json = serde_json::to_string(&reference).unwrap();
        assert_eq!(json, "\"a3f9\"");
        assert_eq!(serde_json::from_str::<PeerRef>(&json).unwrap(), reference);
    }

    #[test]
    fn timestamps_truncate_and_round_trip() {
        let ts = Timestamp::parse("2026-09-21T12:00:00.987Z").unwrap();
        assert_eq!(ts.to_rfc3339(), "2026-09-21T12:00:00Z");
        assert_eq!(ts, Timestamp::from_unix_seconds(ts.unix_seconds()).unwrap());
        let json = serde_json::to_string(&ts).unwrap();
        assert_eq!(json, "\"2026-09-21T12:00:00Z\"");
        assert_eq!(serde_json::from_str::<Timestamp>(&json).unwrap(), ts);
    }

    #[test]
    fn timestamp_offsets_are_normalised_to_utc() {
        let ts = Timestamp::parse("2026-09-21T14:00:00+02:00").unwrap();
        assert_eq!(ts.to_rfc3339(), "2026-09-21T12:00:00Z");
    }

    #[test]
    fn ids_round_trip_through_hex() {
        let id = MessageId::of(b"hello");
        assert_eq!(id.to_string().parse::<MessageId>().unwrap(), id);

        let room = RoomId::from_bytes([7u8; 32]);
        assert_eq!(room.to_string().parse::<RoomId>().unwrap(), room);
        assert!(room.to_string().chars().all(|c| c.is_ascii_hexdigit()));
        assert!(room.to_string().len() == 64);

        assert!(matches!(
            "nothex".parse::<RoomId>(),
            Err(IdError::Length { .. })
        ));
        assert!(matches!(
            "zz".repeat(32).parse::<RoomId>(),
            Err(IdError::Hex('z'))
        ));
    }

    #[test]
    fn peer_id_round_trips_through_hex() {
        let key = iroh::SecretKey::generate();
        let peer = PeerId::from_public_key(key.public());
        assert_eq!(peer.to_string().parse::<PeerId>().unwrap(), peer);
        assert_eq!(peer.to_string(), key.public().to_string());
    }

    #[test]
    fn nonces_are_distinct_and_round_trip_through_hex() {
        let first = Nonce::generate().unwrap();
        let second = Nonce::generate().unwrap();
        assert_ne!(first, second, "two draws must differ");
        assert_eq!(first.to_string().parse::<Nonce>().unwrap(), first);
        assert_eq!(first.to_string().len(), NONCE_LEN * 2);
        let json = serde_json::to_string(&first).unwrap();
        assert_eq!(serde_json::from_str::<Nonce>(&json).unwrap(), first);
        assert!("too-short".parse::<Nonce>().is_err());
    }

    #[test]
    fn message_id_is_content_addressed() {
        // Same body, same id; different body, different id.
        assert_eq!(MessageId::of(b"abc"), MessageId::of(b"abc"));
        assert_ne!(MessageId::of(b"abc"), MessageId::of(b"abd"));
    }

    #[test]
    fn channel_serde_matches_the_wire_shape() {
        assert_eq!(
            serde_json::to_string(&Channel::Dm).unwrap(),
            "{\"kind\":\"dm\"}"
        );
        let room = Channel::Room {
            room_id: RoomId::from_bytes([3u8; 32]),
        };
        let json = serde_json::to_string(&room).unwrap();
        assert!(json.starts_with("{\"kind\":\"room\",\"room_id\":\""));
        assert_eq!(serde_json::from_str::<Channel>(&json).unwrap(), room);
    }

    #[test]
    fn message_kind_taxonomy_is_exhaustive() {
        for kind in MessageKind::ALL {
            assert_eq!(MessageKind::parse(kind.as_str()).unwrap(), kind);
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(serde_json::from_str::<MessageKind>(&json).unwrap(), kind);
        }
        assert!(MessageKind::parse("nope").is_err());
    }

    #[test]
    fn trust_state_round_trips_through_bool() {
        for state in TrustState::ALL {
            assert_eq!(TrustState::from_bool(state.as_bool()), state);
        }
        assert!(TrustState::Trusted.as_bool());
        assert!(!TrustState::Untrusted.as_bool());
    }

    #[test]
    fn channel_key_is_symmetric_for_a_dm() {
        let a = PeerId::from_public_key(iroh::SecretKey::generate().public());
        let b = PeerId::from_public_key(iroh::SecretKey::generate().public());

        let outgoing = Message {
            id: MessageId::of(b"x"),
            room_id: None,
            sender_id: a,
            recipient_id: Some(b),
            kind: MessageKind::Text,
            body: "x".into(),
            blob_hash: None,
            ts: Timestamp::now(),
            lamport: 1,
            seq: 0,
            sig: Signature::from_bytes(&[0u8; 64]),
            nonce: Nonce::generate().unwrap(),
        };
        let inbound = Message {
            sender_id: b,
            recipient_id: Some(a),
            ..outgoing.clone()
        };

        // Both sides of the same conversation agree on the channel.
        assert_eq!(outgoing.channel_key(a), Some(ChannelKey::dm(a, b)),);
        assert_eq!(inbound.channel_key(a), Some(ChannelKey::dm(a, b)));
        assert_eq!(ChannelKey::dm(a, b).to_string(), format!("dm:{a}:{b}"));

        let room = Message {
            room_id: Some(RoomId::from_bytes([9u8; 32])),
            ..outgoing
        };
        assert_eq!(
            room.channel_key(a),
            Some(ChannelKey::room(RoomId::from_bytes([9u8; 32])))
        );
    }

    #[test]
    fn a_dm_without_a_counterparty_has_no_channel() {
        let a = PeerId::from_public_key(iroh::SecretKey::generate().public());
        let orphan = Message {
            id: MessageId::of(b"x"),
            room_id: None,
            sender_id: a,
            recipient_id: None,
            kind: MessageKind::Text,
            body: "x".into(),
            blob_hash: None,
            ts: Timestamp::now(),
            lamport: 1,
            seq: 0,
            sig: Signature::from_bytes(&[0u8; 64]),
            nonce: Nonce::generate().unwrap(),
        };
        assert_eq!(orphan.channel_key(a), None);
    }

    #[test]
    fn signature_hex_serde_round_trips() {
        let key = iroh::SecretKey::generate();
        let sig = key.sign(b"payload");
        let json = serde_json::to_string(&Wrap(sig)).unwrap();
        assert_eq!(json.len(), 2 + Signature::LENGTH * 2);
        let back = serde_json::from_str::<Wrap>(&json).unwrap();
        assert_eq!(back.0, sig);
        assert!(serde_json::from_str::<Wrap>("\"zz\"").is_err());
    }

    #[derive(Serialize, Deserialize)]
    struct Wrap(#[serde(with = "signature_hex")] Signature);
}
