//! Hermetic end-to-end tests: two daemons in two temp data directories.
//!
//! Both daemons bind loopback with the offline preset ([`RelaySetting::Disabled`]),
//! so there is no DNS discovery and no relay: peers connect only through the
//! direct addresses carried in their tickets. Nothing here touches the network.

use std::{
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use atch::invite::{AcceptHandshake, InviteTicket};
use atch::{
    attachment::Attachment,
    daemon::{
        Daemon, DaemonConfig,
        net::{RelaySetting, deliver},
        protocol::{Draft, MessageBody},
        rooms::SYNC_MAX_ENTRIES,
        rpc::bind_socket,
    },
    db::Db,
    ipc::{
        AcceptParams, AcceptResult, Client, ErrorKind, Frame, HistoryParams, IdentityResult,
        Method, PeerInviteParams, PeerInviteResult, PeerRenameParams, PeerRenameResult,
        PeersResult, RecvParams, RecvResult, Response, RoomCreateParams, RoomInviteParams,
        RoomJoinParams, RoomLeaveResult, RoomListResult, RoomNameParams, RoomResult, RoomSummary,
        SendFileParams, SendParams, SendResult, SubscribeParams,
    },
    model::{
        Channel, InviteToken, Message, MessageKind, Nonce, PeerAlias, PeerRef, RoomName, Target,
        Timestamp,
    },
    paths::Paths,
    room::RoomTicket,
    sync::{SyncFrame, VersionVector, Watermark},
};
use iroh_tickets::endpoint::EndpointTicket;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A uniquely named temp directory, removed on drop.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("atch-it-{}-{unique}-{tag}", std::process::id()));
        std::fs::create_dir_all(&path).expect("temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A node's data directory with an initialised identity.
struct Node {
    _dir: TempDir,
    paths: Paths,
}

async fn make_node(tag: &str) -> Node {
    let dir = TempDir::new(tag);
    let paths = Paths::with_data_dir(dir.path()).expect("paths fit in the socket limit");
    paths.ensure_data_dir().expect("data dir");
    paths.ensure_db_file().expect("db file");
    let db = Db::open(paths.db_file()).await.expect("open db");
    db.ensure_identity(Some(tag.to_owned()))
        .await
        .expect("identity");
    db.shutdown().await;
    Node { _dir: dir, paths }
}

fn loopback() -> Option<SocketAddr> {
    Some("127.0.0.1:0".parse().expect("loopback addr"))
}

async fn start(node: &Node, bind: Option<SocketAddr>) -> Daemon {
    Daemon::start(DaemonConfig {
        paths: node.paths.clone(),
        relay: RelaySetting::Disabled,
        bind_addr: bind,
    })
    .await
    .expect("the daemon starts")
}

async fn start_on(node: &Node, port: u16) -> Daemon {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("fixed addr");
    start(node, Some(addr)).await
}

async fn client(node: &Node) -> Client {
    Client::connect(node.paths.socket_file())
        .await
        .expect("connect to the daemon")
}

/// The IPv4 loopback port advertised in a ticket.
fn loopback_port(ticket: &EndpointTicket) -> u16 {
    ticket
        .endpoint_addr()
        .ip_addrs()
        .find(|addr| addr.is_ipv4() && addr.ip().is_loopback())
        .map(SocketAddr::port)
        .expect("the ticket carries a loopback address")
}

async fn identity(client: &mut Client) -> IdentityResult {
    client.call(Method::Identity, ()).await.expect("identity")
}

/// Seals a `peer_accept` envelope carrying `handshake`, as B would send it to A.
fn handshake_message(
    daemon: &Daemon,
    to: atch::model::PeerId,
    handshake: &AcceptHandshake,
) -> atch::daemon::protocol::Envelope {
    let body = serde_json::to_string(handshake).expect("encode handshake");
    Draft::new(
        daemon.identity().peer_id,
        to,
        Channel::Dm,
        MessageBody {
            kind: MessageKind::PeerAccept,
            body,
            blob_hash: None,
        },
        1,
        Timestamp::now(),
        Nonce::generate().unwrap(),
    )
    .seal(&daemon.identity().secret_key)
}

/// Connects two peers: `inviter` mints an invite, `joiner` redeems it.
///
/// Redemption is a round trip — the joiner trusts the inviter at once, but the
/// inviter only trusts the joiner once its handshake lands — so wait for that
/// before returning. Names are applied afterwards with `peer rename`, since an
/// invite names nobody: `aliases.0` labels the joiner on the inviter's side and
/// `aliases.1` labels the inviter on the joiner's side.
async fn connect(inviter: &mut Client, joiner: &mut Client, aliases: (Option<&str>, Option<&str>)) {
    let inviter_id = identity(inviter).await.peer_id;
    let joiner_id = identity(joiner).await.peer_id;
    let invite: PeerInviteResult = inviter
        .call(Method::PeerInvite, PeerInviteParams { ttl_ms: 3_600_000 })
        .await
        .expect("invite");
    accept(joiner, &invite.ticket).await;
    wait_for_trusted(inviter, joiner_id).await;
    if let Some(alias) = aliases.0 {
        rename(inviter, joiner_id, alias).await;
    }
    if let Some(alias) = aliases.1 {
        rename(joiner, inviter_id, alias).await;
    }
}

/// Renames `peer` on `client`, addressing it by a full-id prefix.
async fn rename(client: &mut Client, peer: atch::model::PeerId, alias: &str) {
    let _: PeerRenameResult = client
        .call(
            Method::PeerRename,
            PeerRenameParams {
                peer: PeerRef::parse(&peer.to_string()).expect("peer ref"),
                alias: PeerAlias::parse(alias).expect("alias"),
            },
        )
        .await
        .expect("rename");
}

/// Waits until `client` trusts `peer`.
async fn wait_for_trusted(client: &mut Client, peer: atch::model::PeerId) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let peers: PeersResult = client.call(Method::Peers, ()).await.expect("peers");
        if peers.peers.iter().any(|known| known.id == peer) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the join handshake never made us trust {peer}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Redeems an invite ticket, trusting the inviter.
async fn accept(client: &mut Client, ticket: &InviteTicket) {
    let _: AcceptResult = client
        .call(
            Method::Accept,
            AcceptParams {
                ticket: ticket.clone(),
            },
        )
        .await
        .expect("accept");
}

/// Drains the backlog without waiting.
async fn recv_now(client: &mut Client) -> Vec<Message> {
    let result: RecvResult = client
        .call(
            Method::Recv,
            RecvParams {
                wait: false,
                ..RecvParams::default()
            },
        )
        .await
        .expect("recv");
    result.messages
}

/// Waits for the next message, collecting any streamed events plus the terminal
/// response. Panics on an error response so a failure is loud.
async fn recv_wait(client: &mut Client, timeout: Duration) -> Vec<Message> {
    let id = client
        .send(
            Method::Recv,
            RecvParams {
                wait: true,
                timeout_ms: Some(timeout.as_millis().min(u128::from(u64::MAX)) as u64),
                room: None,
                dm: None,
            },
        )
        .await
        .expect("send recv");
    let mut messages = Vec::new();
    loop {
        match client.next_frame().await.expect("read a frame") {
            None => panic!("the daemon closed the connection while waiting"),
            Some(Frame::Event(event)) => {
                messages.push(serde_json::from_value(event.data).expect("a message event"));
            }
            Some(Frame::Response(Response::Ok { result, id: rid })) if rid == Some(id) => {
                let result: RecvResult = serde_json::from_value(result).expect("recv result");
                messages.extend(result.messages);
                return messages;
            }
            Some(Frame::Response(Response::Error { error, .. })) => {
                panic!("recv failed: {error:?}");
            }
            Some(Frame::Response(_)) => continue,
        }
    }
}

/// Reads history with the given filters, without touching any read cursor.
async fn history(client: &mut Client, params: HistoryParams) -> Vec<Message> {
    let result: RecvResult = client.call(Method::History, params).await.expect("history");
    result.messages
}

/// Polls [`history`] until the filter matches something, or panics on timeout.
async fn wait_for_history(
    client: &mut Client,
    params: HistoryParams,
    timeout: Duration,
) -> Vec<Message> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let messages = history(client, params.clone()).await;
        if !messages.is_empty() {
            return messages;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "history never matched within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dm_round_trip_is_delivered_exactly_once() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;

    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;
    let sent: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                body: "hello".into(),
            },
        )
        .await
        .expect("send");
    assert_eq!(sent.delivered_to, vec![b_id.peer_id]);

    let received = recv_wait(&mut cb, Duration::from_secs(10)).await;
    assert_eq!(received.len(), 1, "exactly one delivery");
    assert_eq!(received[0].body, "hello");
    assert_eq!(received[0].sender_id, a_id.peer_id);
    assert_eq!(received[0].recipient_id, Some(b_id.peer_id));

    assert!(
        recv_now(&mut cb).await.is_empty(),
        "the read cursor means a second recv returns nothing"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replayed_envelope_is_stored_once() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (None, None)).await;
    connect(&mut cb, &mut ca, (None, None)).await;

    // Deliver the same content-addressed envelope twice over the real wire.
    let envelope = Draft::new(
        a_id.peer_id,
        b_id.peer_id,
        Channel::Dm,
        MessageBody::text("dup"),
        1,
        Timestamp::now(),
        Nonce::generate().unwrap(),
    )
    .seal(&a_daemon.identity().secret_key);

    deliver(a_daemon.endpoint(), &b_id.ticket, &envelope)
        .await
        .expect("first delivery");
    deliver(a_daemon.endpoint(), &b_id.ticket, &envelope)
        .await
        .expect("replayed delivery is acknowledged, not rejected");

    let received = recv_wait(&mut cb, Duration::from_secs(5)).await;
    assert_eq!(
        received.len(),
        1,
        "a duplicate must not create a second row"
    );
    assert_eq!(received[0].body, "dup");
    assert!(recv_now(&mut cb).await.is_empty());

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_untrusted_peers_envelope_is_rejected() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;

    // A has invited nobody, so B holds no token A issued. B cannot redeem its
    // way into A's trust set, and a plain message is refused outright.
    let handshake = AcceptHandshake {
        token: InviteToken::generate().expect("token"),
        ticket: EndpointTicket::new(b_daemon.endpoint().addr()),
    };
    let forged = handshake_message(&b_daemon, a_id.peer_id, &handshake);

    let outcome = deliver(b_daemon.endpoint(), &a_id.ticket, &forged).await;
    assert!(
        outcome.is_err(),
        "a handshake redeeming an unknown invite must not be acknowledged"
    );

    let envelope = Draft::new(
        b_id.peer_id,
        a_id.peer_id,
        Channel::Dm,
        MessageBody::text("sneaky"),
        1,
        Timestamp::now(),
        Nonce::generate().unwrap(),
    )
    .seal(&b_daemon.identity().secret_key);

    let outcome = deliver(b_daemon.endpoint(), &a_id.ticket, &envelope).await;
    assert!(
        outcome.is_err(),
        "an envelope from an untrusted peer must not be acknowledged"
    );
    assert!(
        recv_now(&mut ca).await.is_empty(),
        "nothing from the untrusted peer may be stored"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Redeeming an invite is one action: both sides end up trusting each other, so
/// messages flow both ways after a single `peer accept`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepting_an_invite_lets_both_sides_send() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;

    // Only B mints the invite; A only redeems it. B labels A `bob`, A labels B
    // `alice` (via `peer rename`, since the invite itself names nobody).
    connect(&mut cb, &mut ca, (Some("bob"), Some("alice"))).await;

    // Both sides trust each other: the inviter when the handshake lands...
    let b_peers: PeersResult = cb.call(Method::Peers, ()).await.expect("peers");
    assert!(
        b_peers.peers.iter().any(|peer| peer.id == a_id.peer_id),
        "the invite handshake must add the joiner to the inviter's trusted set"
    );
    // ...and the joiner the moment it redeems.
    let a_peers: PeersResult = ca.call(Method::Peers, ()).await.expect("peers");
    assert!(
        a_peers.peers.iter().any(|peer| peer.id == b_id.peer_id),
        "redeeming an invite must trust the inviter"
    );

    // So A can address B by the alias it chose, without another accept.
    let sent: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("alice").unwrap()),
                body: "hello".into(),
            },
        )
        .await
        .expect("send");
    assert_eq!(sent.delivered_to, vec![b_id.peer_id]);

    let received = recv_wait(&mut cb, Duration::from_secs(10)).await;
    assert_eq!(received.len(), 1, "exactly one delivery");
    assert_eq!(received[0].body, "hello");
    assert_eq!(received[0].sender_id, a_id.peer_id);

    // And B can send back to A, which it named `bob`.
    let back: SendResult = cb
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                body: "hi back".into(),
            },
        )
        .await
        .expect("send back");
    assert_eq!(back.delivered_to, vec![a_id.peer_id]);

    let received = recv_wait(&mut ca, Duration::from_secs(10)).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body, "hi back");
    assert_eq!(received[0].sender_id, b_id.peer_id);

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Renaming a peer swaps how it is addressed: the new alias resolves, the old
/// one stops, and a peer can still be reached by its id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renaming_a_peer_swaps_its_alias() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;

    // Rename by the current alias.
    let renamed: PeerRenameResult = ca
        .call(
            Method::PeerRename,
            PeerRenameParams {
                peer: PeerRef::parse("@bob").unwrap(),
                alias: PeerAlias::parse("robert").unwrap(),
            },
        )
        .await
        .expect("rename");
    assert_eq!(renamed.peer.id, b_id.peer_id);
    assert_eq!(
        renamed.peer.alias,
        Some(PeerAlias::parse("robert").unwrap())
    );

    // The new alias sends; the old one no longer resolves.
    let sent: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("robert").unwrap()),
                body: "hi robert".into(),
            },
        )
        .await
        .expect("send to the new alias");
    assert_eq!(sent.delivered_to, vec![b_id.peer_id]);
    let received = recv_wait(&mut cb, Duration::from_secs(10)).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body, "hi robert");

    let error = ca
        .call::<_, SendResult>(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                body: "gone".into(),
            },
        )
        .await
        .expect_err("the old alias must not resolve");
    assert_eq!(
        error.as_rpc().expect("an RPC error").kind,
        ErrorKind::UnknownPeer
    );

    // Renaming by a unique id prefix works too.
    let prefix = &b_id.peer_id.to_string()[..8];
    let by_id: PeerRenameResult = ca
        .call(
            Method::PeerRename,
            PeerRenameParams {
                peer: PeerRef::parse(prefix).unwrap(),
                alias: PeerAlias::parse("bobby").unwrap(),
            },
        )
        .await
        .expect("rename by id prefix");
    assert_eq!(by_id.peer.alias, Some(PeerAlias::parse("bobby").unwrap()));

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outbox_entry_survives_the_peer_being_down() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let port = loopback_port(&a_id.ticket);
    let a_ticket = a_id.ticket.clone();

    // A goes down; B queues a DM it cannot deliver yet.
    a_daemon.shutdown().await;
    let sent: SendResult = cb
        .call(
            Method::Send,
            SendParams {
                target: Target::Ticket(Box::new(a_ticket)),
                body: "offline hello".into(),
            },
        )
        .await
        .expect("queue while the peer is down");
    assert_eq!(sent.delivered_to, vec![a_id.peer_id]);

    // Wait for B to have actually tried and failed, rather than sleeping blindly.
    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let mut attempted = false;
    for _ in 0..300 {
        let pending = b_db.pending_outbox(10).await.expect("pending outbox");
        if pending.iter().any(|entry| entry.attempts > 0) {
            attempted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    b_db.shutdown().await;
    assert!(
        attempted,
        "the outbox should have attempted delivery while the peer was down"
    );

    // A returns on the same port; B's retry lands without a manual nudge.
    let a_daemon = start_on(&a, port).await;
    let received = recv_wait(&mut client(&a).await, Duration::from_secs(30)).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body, "offline hello");

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sending_to_an_unknown_room_reports_not_found() {
    let a = make_node("a").await;
    let a_daemon = start(&a, loopback()).await;
    let mut ca = client(&a).await;

    let error = ca
        .call::<_, SendResult>(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "hi".into(),
            },
        )
        .await
        .expect_err("a room we do not hold cannot be sent to");
    let rpc = error.as_rpc().expect("an RPC error");
    assert_eq!(rpc.kind, ErrorKind::NotFound);

    a_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recv_wait_streams_an_event_over_the_socket() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;
    let pb: PeersResult = cb.call(Method::Peers, ()).await.unwrap();
    let pa: PeersResult = ca.call(Method::Peers, ()).await.unwrap();
    eprintln!(
        "A: {:?}",
        pa.peers.iter().map(|p| p.alias.clone()).collect::<Vec<_>>()
    );
    eprintln!(
        "B: {:?}",
        pb.peers
            .iter()
            .map(|p| (p.alias.clone(), p.trust))
            .collect::<Vec<_>>()
    );

    // A starts waiting before B sends anything.
    let id = ca
        .send(
            Method::Recv,
            RecvParams {
                wait: true,
                timeout_ms: Some(10_000),
                room: None,
                dm: None,
            },
        )
        .await
        .expect("send recv");

    let _: SendResult = cb
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("alice").unwrap()),
                body: "streamed".into(),
            },
        )
        .await
        .expect("send");

    let mut streamed = None;
    loop {
        match ca.next_frame().await.expect("read a frame").expect("open") {
            Frame::Event(event) => {
                streamed = Some(serde_json::from_value::<Message>(event.data).expect("message"));
            }
            Frame::Response(Response::Ok { id: rid, .. }) if rid == Some(id) => break,
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert_eq!(streamed.expect("an event was streamed").body, "streamed");

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc_request_response_over_a_real_socket() {
    let a = make_node("a").await;
    let a_daemon = start(&a, loopback()).await;
    let mut ca = client(&a).await;

    let pong: serde_json::Value = ca.call(Method::Ping, ()).await.expect("ping");
    assert!(pong.is_null());

    let who = identity(&mut ca).await;
    assert_eq!(who.peer_id, a_daemon.local_peer());

    let peers: PeersResult = ca.call(Method::Peers, ()).await.expect("peers");
    assert!(peers.peers.is_empty());

    // An unknown method is answered, not dropped.
    let error = ca
        .call::<_, serde_json::Value>(Method::Other("frobnicate".into()), ())
        .await
        .expect_err("unknown method");
    assert_eq!(error.as_rpc().unwrap().kind, ErrorKind::NotImplemented);

    // The connection still works afterwards.
    let _: serde_json::Value = ca.call(Method::Ping, ()).await.expect("ping again");

    a_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribe_streams_events() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    ca.send(
        Method::Subscribe,
        SubscribeParams {
            room: None,
            dm: None,
        },
    )
    .await
    .expect("subscribe");

    let _: SendResult = cb
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("alice").unwrap()),
                body: "sub".into(),
            },
        )
        .await
        .expect("send");

    let frame = ca.next_frame().await.expect("read a frame").expect("open");
    match frame {
        Frame::Event(event) => {
            let message: Message = serde_json::from_value(event.data).expect("message");
            assert_eq!(message.body, "sub");
        }
        other => panic!("expected an event, got {other:?}"),
    }

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rpc_socket_is_private() {
    let a = make_node("a").await;
    let a_daemon = start(&a, loopback()).await;

    let mode = std::fs::metadata(a_daemon.socket_path())
        .expect("socket metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "the socket must not be world-readable");

    a_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_rpc_line_is_answered_with_an_error() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let a = make_node("a").await;
    let a_daemon = start(&a, loopback()).await;

    let stream = tokio::net::UnixStream::connect(a_daemon.socket_path())
        .await
        .expect("connect");
    let (read, mut write) = stream.into_split();
    let mut reader = BufReader::new(read);

    // Garbage that is not a request.
    write.write_all(b"this is not json\n").await.expect("write");
    // A well-formed request right after it must still be served.
    write
        .write_all(b"{\"id\":9,\"method\":\"ping\",\"params\":null}\n")
        .await
        .expect("write");

    let mut line = String::new();
    reader.read_line(&mut line).await.expect("read");
    let response: Response = serde_json::from_str(&line).expect("a response line");
    assert_eq!(
        response.as_error().expect("an error").kind,
        ErrorKind::InvalidRequest
    );

    line.clear();
    reader.read_line(&mut line).await.expect("read");
    let response: Response = serde_json::from_str(&line).expect("a response line");
    assert!(
        matches!(response, Response::Ok { id: Some(9), .. }),
        "the connection must survive a malformed line, got {response:?}"
    );

    a_daemon.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_socket_is_reclaimed_but_a_live_one_is_not() {
    let dir = TempDir::new("sock");
    let path = dir.path().join("daemon.sock");

    // A leftover socket file: bind then drop leaves the file behind.
    {
        let _listener = tokio::net::UnixListener::bind(&path).expect("bind a stale socket");
    }

    let listener = bind_socket(&path)
        .await
        .expect("the stale socket is reclaimed");

    let error = bind_socket(&path)
        .await
        .expect_err("a live daemon must not be displaced");
    assert!(
        error.to_string().contains("already listening"),
        "unexpected error: {error}"
    );

    drop(listener);
}

// ---------------------------------------------------------------------------
// Concurrency and the CLI binary
// ---------------------------------------------------------------------------

/// The `atch` binary built alongside these tests.
fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_atch")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_identical_sends_are_distinct_messages() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;

    // Every send is byte-identical except for the nonce, and they all race.
    const SENDS: usize = 40;
    let socket = a.paths.socket_file().to_path_buf();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..SENDS {
        let socket = socket.clone();
        tasks.spawn(async move {
            let mut client = Client::connect(&socket).await.expect("connect");
            let sent: SendResult = client
                .call(
                    Method::Send,
                    SendParams {
                        target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                        body: "SAME-BODY".into(),
                    },
                )
                .await
                .expect("send");
            sent.message_id
        });
    }
    let mut ids = Vec::with_capacity(SENDS);
    while let Some(result) = tasks.join_next().await {
        ids.push(result.expect("the send task panicked"));
    }
    assert_eq!(ids.len(), SENDS);

    let unique: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(
        unique.len(),
        SENDS,
        "every concurrent send must have its own id"
    );

    // Every send must be both stored and queued; a dropped insert would leave a
    // queued-outbox row missing here. The accept handshake A sent to B is queued
    // too, so assert on the sends rather than the exact row count.
    let db = Db::open(a.paths.db_file()).await.expect("open A's db");
    let pending = db.pending_outbox(u32::MAX).await.expect("pending outbox");
    assert!(
        pending.len() >= SENDS,
        "every send must be stored and queued"
    );
    for id in &ids {
        assert!(
            pending.iter().any(|entry| entry.message_id == *id),
            "send {id} was not queued"
        );
    }
    db.shutdown().await;

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cli_keeps_a_trailing_json_flag_out_of_the_stored_body() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;

    let output = tokio::process::Command::new(cli_bin())
        .args(["msg", "send", "@bob", "hi", "there", "--json"])
        .env("ATCH_DATA_DIR", a.paths.data_dir())
        .output()
        .await
        .expect("run the CLI");
    assert!(
        output.status.success(),
        "the CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf-8 stdout");
    let sent: SendResult = serde_json::from_str(stdout.trim()).expect("a JSON send result");

    let db = Db::open(a.paths.db_file()).await.expect("open A's db");
    let stored = db
        .message(sent.message_id)
        .await
        .expect("read")
        .expect("stored");
    assert_eq!(
        stored.body, "hi there",
        "the global `--json` flag must not become body text"
    );
    db.shutdown().await;

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cli_follow_exits_on_a_rejected_filter() {
    let a = make_node("a").await;
    let a_daemon = start(&a, loopback()).await;

    let mut child = tokio::process::Command::new(cli_bin())
        .args(["msg", "recv", "--follow", "--dm", "nobody"])
        .env("ATCH_DATA_DIR", a.paths.data_dir())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn the CLI");

    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("`recv --follow` must not hang on a rejected filter")
        .expect("wait for the CLI");
    assert!(
        !status.success(),
        "a rejected filter must make `recv --follow` exit non-zero"
    );

    a_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_lists_and_filters_without_consuming() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let sent: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                body: "persisted".into(),
            },
        )
        .await
        .expect("send");

    let alice = PeerAlias::parse("alice").unwrap();
    let dm = HistoryParams {
        dm: Some(alice.clone()),
        ..HistoryParams::default()
    };
    let messages = wait_for_history(&mut cb, dm, Duration::from_secs(10)).await;
    assert_eq!(messages.len(), 1, "one DM in the channel");
    assert_eq!(messages[0].id, sent.message_id);

    // Reading history must not move the cursor: the message is still unread.
    let unread = history(
        &mut cb,
        HistoryParams {
            unread: true,
            ..HistoryParams::default()
        },
    )
    .await;
    assert_eq!(unread.len(), 1, "history is non-consuming");
    assert_eq!(recv_now(&mut cb).await.len(), 1, "recv still drains it");

    // Once drained, `--unread` is empty but the plain history remains.
    assert!(
        history(
            &mut cb,
            HistoryParams {
                unread: true,
                ..HistoryParams::default()
            },
        )
        .await
        .is_empty()
    );
    assert_eq!(history(&mut cb, HistoryParams::default()).await.len(), 1);

    // A filter that names nobody is an error, not an empty list.
    let result: Result<RecvResult, _> = cb
        .call(
            Method::History,
            HistoryParams {
                dm: Some(PeerAlias::parse("nobody").unwrap()),
                ..HistoryParams::default()
            },
        )
        .await;
    let error = result.expect_err("an unknown alias must be rejected");
    assert_eq!(
        error.as_rpc().expect("an rpc error").kind,
        ErrorKind::UnknownPeer
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cli_lists_messages_via_a_data_dir_override() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let _: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                body: "overridden".into(),
            },
        )
        .await
        .expect("send");
    wait_for_history(
        &mut cb,
        HistoryParams {
            dm: Some(PeerAlias::parse("alice").unwrap()),
            ..HistoryParams::default()
        },
        Duration::from_secs(10),
    )
    .await;

    let dir = b.paths.data_dir().to_string_lossy().into_owned();
    let output = tokio::process::Command::new(cli_bin())
        .args(["--data-dir", &dir, "msg", "list", "--json"])
        .output()
        .await
        .expect("run the CLI");
    assert!(
        output.status.success(),
        "the CLI failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).expect("utf-8 stdout");
    let listed: Vec<Message> = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON message line"))
        .collect();
    assert!(
        listed.iter().any(|message| message.body == "overridden"),
        "`msg list` must show the stored message: {stdout}"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// Rooms
// ---------------------------------------------------------------------------

async fn create_room(client: &mut Client, name: &str) -> RoomSummary {
    let result: RoomResult = client
        .call(
            Method::RoomCreate,
            RoomCreateParams {
                name: RoomName::parse(name).unwrap(),
            },
        )
        .await
        .expect("create room");
    result.room
}

async fn room_list(client: &mut Client) -> Vec<RoomSummary> {
    let result: RoomListResult = client.call(Method::RoomList, ()).await.expect("list rooms");
    result.rooms
}

/// Waits for a room to appear locally (an invite arriving is asynchronous).
async fn wait_for_room(client: &mut Client, name: &str, timeout: Duration) -> RoomSummary {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if let Some(room) = room_list(client)
            .await
            .into_iter()
            .find(|room| room.name.as_str() == name)
        {
            return room;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "room `{name}` never appeared"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn invite(client: &mut Client, room: &str, alias: &str) {
    let _: atch::ipc::RoomInviteResult = client
        .call(
            Method::RoomInvite,
            RoomInviteParams {
                room: RoomName::parse(room).unwrap(),
                alias: PeerAlias::parse(alias).unwrap(),
            },
        )
        .await
        .expect("invite");
}

/// One `recv --room` round: drained backlog plus anything streamed while waiting.
/// Returns whatever arrived before the timeout expires.
async fn recv_room_once(client: &mut Client, room: &str, timeout: Duration) -> Vec<Message> {
    let id = client
        .send(
            Method::Recv,
            RecvParams {
                wait: true,
                timeout_ms: Some(timeout.as_millis().min(u128::from(u64::MAX)) as u64),
                room: Some(RoomName::parse(room).unwrap()),
                dm: None,
            },
        )
        .await
        .expect("send recv");
    let mut messages = Vec::new();
    loop {
        match client.next_frame().await.expect("read a frame") {
            None => return messages,
            Some(Frame::Event(event)) => {
                messages.push(serde_json::from_value(event.data).expect("a room message"));
            }
            Some(Frame::Response(Response::Ok { result, id: rid })) if rid == Some(id) => {
                let result: RecvResult = serde_json::from_value(result).expect("recv result");
                messages.extend(result.messages);
                return messages;
            }
            // A timeout is an ordinary empty result for our purposes.
            Some(Frame::Response(Response::Error { .. })) => return messages,
            Some(Frame::Response(_)) => continue,
        }
    }
}

/// Collects at least `count` room messages, or whatever arrives before `timeout`.
async fn recv_room_until(
    client: &mut Client,
    room: &str,
    count: usize,
    timeout: Duration,
) -> Vec<Message> {
    let deadline = std::time::Instant::now() + timeout;
    let mut all = Vec::new();
    while all.len() < count {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let batch = recv_room_once(client, room, remaining).await;
        if batch.is_empty() {
            break;
        }
        all.extend(batch);
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_message_reaches_both_members_over_direct_sync() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    assert_eq!(room.members, 1, "the creator is the only member so far");

    invite(&mut ca, "general", "bob").await;

    // The invite arrives over DM and installs the room on the invitee.
    let b_room = wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;
    assert_eq!(b_room.id, room.id, "both sides agree on the room");

    let sent: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "hello room".into(),
            },
        )
        .await
        .expect("send to the room");
    assert_eq!(sent.delivered_to, vec![b_id.peer_id]);

    let received = recv_room_until(&mut cb, "general", 1, Duration::from_secs(20)).await;
    assert_eq!(received.len(), 1, "the member receives exactly once");
    assert_eq!(
        received[0].body, "hello room",
        "the body is readable by a member"
    );
    assert_eq!(received[0].sender_id, a_id.peer_id);

    // Replaying an entry from direct sync must not duplicate the stored log.
    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let entries = b_db
        .room_entries_above(room.id, a_id.peer_id, 0)
        .await
        .expect("entries");
    assert_eq!(entries.len(), 1, "delivered once, stored once");
    assert_eq!(entries[0].body, "hello room", "the log stores plaintext");
    assert!(
        b_db.store_room_entry(&entries[0])
            .await
            .expect("replay")
            .is_none(),
        "a replayed entry must not store a second row"
    );
    b_db.shutdown().await;

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_member_catches_up_over_the_log() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let _room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    // B goes away entirely: no direct sync.
    let b_port = loopback_port(&b_id.ticket);
    b_daemon.shutdown().await;

    // A keeps writing into the log while B is offline.
    for body in ["while you were away", "still here"] {
        let _: SendResult = ca
            .call(
                Method::Send,
                SendParams {
                    target: Target::Room(RoomName::parse("general").unwrap()),
                    body: body.into(),
                },
            )
            .await
            .expect("send while offline");
    }

    // B returns on the same port; the log sync pulls both entries.
    let b_daemon = start_on(&b, b_port).await;
    let mut cb = client(&b).await;
    let received = recv_room_until(&mut cb, "general", 2, Duration::from_secs(30)).await;
    let bodies: Vec<&str> = received.iter().map(|m| m.body.as_str()).collect();
    assert_eq!(
        bodies.len(),
        2,
        "the offline member must catch up from the log: {bodies:?}"
    );
    assert!(bodies.contains(&"while you were away"));
    assert!(bodies.contains(&"still here"));

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_member_cannot_read_the_room() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let c = make_node("c").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;
    let c_daemon = start(&c, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let mut cc = client(&c).await;
    let a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    let _c_id = identity(&mut cc).await;
    connect(&mut ca, &mut cb, (Some("bob"), Some("alice"))).await;
    connect(&mut ca, &mut cc, (Some("carol"), Some("alice"))).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    let _: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "members only".into(),
            },
        )
        .await
        .expect("send");

    // C never installed the room, so it cannot even address it.
    let error = cc
        .call::<_, RoomResult>(
            Method::RoomShow,
            RoomNameParams {
                room: RoomName::parse("general").unwrap(),
            },
        )
        .await
        .expect_err("a non-member has no such room");
    assert_eq!(error.as_rpc().unwrap().kind, ErrorKind::NotFound);

    // Even as a trusted peer, C cannot pull the room's log: the sync handler
    // refuses a non-member.
    let connection = c_daemon
        .endpoint()
        .connect(a_id.ticket.clone(), atch::sync::ALPN)
        .await
        .expect("dial the sync ALPN");
    let (mut send, mut recv) = connection.open_bi().await.expect("open a stream");
    let hello = serde_json::to_vec(&SyncFrame::Hello {
        v: 1,
        room_id: room.id,
        vector: VersionVector::new(),
    })
    .unwrap();
    let mut framed = (hello.len() as u32).to_be_bytes().to_vec();
    framed.extend_from_slice(&hello);
    send.write_all(&framed).await.expect("write hello");
    let _ = send.finish();

    let mut header = [0u8; 4];
    match tokio::time::timeout(Duration::from_secs(5), recv.read_exact(&mut header)).await {
        // A closed the stream without answering: nothing leaked.
        Ok(Err(_)) => {}
        Err(_) => panic!("the sync handler neither answered nor closed"),
        Ok(Ok(_)) => {
            let len = u32::from_be_bytes(header) as usize;
            let mut body = vec![0u8; len];
            recv.read_exact(&mut body).await.expect("read the frame");
            let frame: SyncFrame = serde_json::from_slice(&body).expect("a sync frame");
            assert!(
                !matches!(frame, SyncFrame::Entries { .. }),
                "a non-member must never receive log entries: {frame:?}"
            );
        }
    }

    // Plaintext entries are protected by membership checks on the sync path,
    // not by a shared decryption key.
    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
    c_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_show_and_list_only_expose_local_rooms() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;
    let mut ca = client(&a).await;
    let mut cb = client(&b).await;

    let room = create_room(&mut ca, "general").await;
    let listed = room_list(&mut ca).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, room.id);
    let shown: RoomResult = ca
        .call(
            Method::RoomShow,
            RoomNameParams {
                room: room.name.clone(),
            },
        )
        .await
        .expect("show a local room");
    assert_eq!(shown.room.id, room.id);
    assert_eq!(shown.room.name, room.name);

    assert!(
        room_list(&mut cb).await.is_empty(),
        "other nodes do not list this room"
    );
    let error = cb
        .call::<_, RoomResult>(
            Method::RoomShow,
            RoomNameParams {
                room: room.name.clone(),
            },
        )
        .await
        .expect_err("other nodes cannot show this room");
    assert_eq!(error.as_rpc().unwrap().kind, ErrorKind::NotFound);

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interior_gap_in_the_log_is_detected_and_backfilled() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    let b_port = loopback_port(&b_id.ticket);
    b_daemon.shutdown().await;

    // A writes three entries, numbered 1..3 for the author.
    for body in ["one", "two", "three"] {
        let _: SendResult = ca
            .call(
                Method::Send,
                SendParams {
                    target: Target::Room(RoomName::parse("general").unwrap()),
                    body: body.into(),
                },
            )
            .await
            .expect("send");
    }

    // Give B only entries 1 and 3: the interior gap at 2 must stall the watermark
    // while the observed maximum still records 3.
    let a_db = Db::open(a.paths.db_file()).await.expect("open A's db");
    let entries = a_db
        .room_entries_above(room.id, a_id.peer_id, 0)
        .await
        .expect("A's entries");
    assert_eq!(entries.len(), 3);
    a_db.shutdown().await;

    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    b_db.store_room_entry(&entries[0]).await.expect("store 1");
    assert!(
        b_db.store_room_entry(&entries[2])
            .await
            .expect("store 3")
            .is_some()
    );
    let watermark = b_db
        .room_watermark(room.id, a_id.peer_id)
        .await
        .expect("watermark");
    assert_eq!(
        watermark.contiguous, 1,
        "the gap at 2 must stall the watermark"
    );
    assert_eq!(
        watermark.observed_max, 3,
        "but the high-water mark is visible"
    );
    b_db.shutdown().await;

    // B returns; the next sync sees watermark 1, asks for entries above it, and
    // fills the gap.
    let b_daemon = start_on(&b, b_port).await;

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let filled = loop {
        let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
        let watermark = b_db
            .room_watermark(room.id, a_id.peer_id)
            .await
            .expect("watermark");
        let count = b_db
            .room_entries_above(room.id, a_id.peer_id, 0)
            .await
            .expect("entries")
            .len();
        b_db.shutdown().await;
        if watermark.contiguous == 3 && count == 3 {
            break watermark;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the gap was never backfilled: {watermark:?}, {count} entries"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(filled.observed_max, 3);

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

// ---------------------------------------------------------------------------
// Sync wire helpers
// ---------------------------------------------------------------------------

/// Writes one length-delimited JSON frame on an iroh stream, best effort.
async fn write_sync_frame(send: &mut iroh::endpoint::SendStream, frame: &SyncFrame) {
    let bytes = serde_json::to_vec(frame).expect("encode a sync frame");
    let mut framed = (bytes.len() as u32).to_be_bytes().to_vec();
    framed.extend_from_slice(&bytes);
    let _ = send.write_all(&framed).await;
}

/// Reads one length-delimited JSON frame from an iroh stream.
async fn read_sync_frame(recv: &mut iroh::endpoint::RecvStream) -> SyncFrame {
    let mut header = [0u8; 4];
    recv.read_exact(&mut header)
        .await
        .expect("read a frame header");
    let len = u32::from_be_bytes(header) as usize;
    let mut body = vec![0u8; len];
    recv.read_exact(&mut body).await.expect("read a frame");
    serde_json::from_slice(&body).expect("decode a sync frame")
}

/// Reads frames until `Done`, returning every entry an `Entries` frame carried.
async fn collect_sync_entries(recv: &mut iroh::endpoint::RecvStream) -> Vec<Message> {
    let mut entries = Vec::new();
    loop {
        match read_sync_frame(recv).await {
            SyncFrame::Vector { .. } => {}
            SyncFrame::Entries { entries: frame, .. } => entries.extend(frame),
            SyncFrame::Done => return entries,
            other => panic!("unexpected sync frame: {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Regression tests for the adversarial review
// ---------------------------------------------------------------------------

/// Finding 1: a member cannot forge an entry attributed to another author on
/// the sync path, even though room entries are plaintext.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_sync_entry_is_rejected_and_leaves_the_log_unchanged() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    // B signs a plaintext entry with its own key while claiming A as author.
    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let b_secret = b_db.identity().await.unwrap().unwrap().secret_key;
    let lamport = 999u64;
    let forged = Draft::new(
        a_id.peer_id,
        a_id.peer_id,
        Channel::Room { room_id: room.id },
        MessageBody {
            kind: MessageKind::Text,
            body: "forged".into(),
            blob_hash: None,
        },
        lamport,
        Timestamp::now(),
        Nonce::generate().unwrap(),
    )
    .seal(&b_secret)
    .to_message();
    b_db.shutdown().await;

    let a_db = Db::open(a.paths.db_file()).await.expect("open A's db");
    let before = a_db
        .room_entries_above(room.id, a_id.peer_id, 0)
        .await
        .unwrap()
        .len();
    a_db.shutdown().await;

    // Push the forgery into A's sync responder as B (a trusted member).
    let connection = b_daemon
        .endpoint()
        .connect(a_id.ticket.clone(), atch::sync::ALPN)
        .await
        .expect("dial the sync ALPN");
    let (mut send, _recv) = connection.open_bi().await.expect("open a stream");
    write_sync_frame(
        &mut send,
        &SyncFrame::Hello {
            v: 1,
            room_id: room.id,
            vector: VersionVector::new(),
        },
    )
    .await;
    write_sync_frame(
        &mut send,
        &SyncFrame::Entries {
            sender: a_id.peer_id,
            entries: vec![forged],
        },
    )
    .await;
    write_sync_frame(&mut send, &SyncFrame::Done).await;
    let _ = send.finish();

    tokio::time::sleep(Duration::from_millis(500)).await;

    let a_db = Db::open(a.paths.db_file()).await.expect("reopen A's db");
    let after = a_db
        .room_entries_above(room.id, a_id.peer_id, 0)
        .await
        .unwrap();
    a_db.shutdown().await;
    assert_eq!(before, after.len(), "a forged entry must not be stored");
    assert!(
        !after.iter().any(|entry| entry.lamport == lamport),
        "the forged entry must not be in the log"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_dm_round_trip_preserves_binary_data() {
    let a = make_node("file-a").await;
    let b = make_node("file-b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let bytes = vec![0, 255, 1, 2, 0, 128];
    let attachment = Attachment {
        name: "payload.bin".into(),
        bytes: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes),
    };
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let _: SendResult = ca
        .call(
            Method::SendFile,
            SendFileParams {
                target: Target::Alias(PeerAlias::parse("bob").unwrap()),
                attachment: attachment.clone(),
                blob_hash: hash.clone(),
            },
        )
        .await
        .unwrap();

    let messages = recv_wait(&mut cb, Duration::from_secs(10)).await;
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].kind, MessageKind::File);
    assert_eq!(messages[0].blob_hash.as_deref(), Some(hash.as_str()));
    let received: Attachment = serde_json::from_str(&messages[0].body).unwrap();
    assert_eq!(received, attachment);
    assert_eq!(received.decode().unwrap(), bytes);

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_reinvite_cannot_rename_an_existing_room() {
    let node = make_node("room-name").await;
    let daemon = start(&node, loopback()).await;
    let mut c = client(&node).await;
    let room = create_room(&mut c, "general").await;
    let db = Db::open(node.paths.db_file()).await.unwrap();
    let original = db.room(room.id).await.unwrap().unwrap();
    let attacker = iroh::SecretKey::generate();
    let inviter = EndpointTicket::new(iroh::EndpointAddr::new(attacker.public()));
    let ticket = RoomTicket::new(room.id, RoomName::parse("renamed").unwrap(), inviter);

    let error = c
        .call::<_, RoomResult>(Method::RoomJoin, RoomJoinParams { ticket })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("different name"));
    let stored = db.room(room.id).await.unwrap().unwrap();
    assert_eq!(stored.name, original.name);

    db.shutdown().await;
    daemon.shutdown().await;
}

/// Finding 2: joining a room does not require the inviter to have been accepted
/// first, and the install is atomic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_join_does_not_require_the_inviter_to_be_accepted() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    // B deliberately never runs `accept` for A.

    let room = create_room(&mut ca, "general").await;

    let ticket = RoomTicket::new(room.id, room.name.clone(), a_id.ticket.clone());

    let joined: RoomResult = cb
        .call(Method::RoomJoin, RoomJoinParams { ticket })
        .await
        .expect("a join must not require the inviter to be accepted");
    assert_eq!(joined.room.id, room.id);
    assert!(
        joined.room.members >= 2,
        "the inviter must be recorded as a member"
    );

    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let members = b_db.room_members(room.id).await.expect("members");
    b_db.shutdown().await;
    assert!(
        members.contains(&a_id.peer_id),
        "the inviter is a member on the joiner's side"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Finding 3: a node that leaves a room stops serving and syncing it, so it
/// receives nothing further.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaving_a_room_stops_serving_and_syncing_it() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    let _: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "before leaving".into(),
            },
        )
        .await
        .expect("send");
    let received = recv_room_until(&mut cb, "general", 1, Duration::from_secs(20)).await;
    assert_eq!(received.len(), 1, "B is a member before leaving");

    let left: RoomLeaveResult = cb
        .call(
            Method::RoomLeave,
            RoomNameParams {
                room: RoomName::parse("general").unwrap(),
            },
        )
        .await
        .expect("leave");
    assert!(left.left);
    let rejected = cb
        .call::<_, SendResult>(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "from a departed member".into(),
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "a departed member cannot send to the room"
    );

    let _: SendResult = ca
        .call(
            Method::Send,
            SendParams {
                target: Target::Room(RoomName::parse("general").unwrap()),
                body: "after leaving".into(),
            },
        )
        .await
        .expect("send");

    // Read A's entries and push them into B's responder as A would.
    let a_db = Db::open(a.paths.db_file()).await.expect("open A's db");
    let entries = a_db
        .room_entries_above(room.id, a_id.peer_id, 0)
        .await
        .expect("A's entries");
    assert_eq!(entries.len(), 2);
    a_db.shutdown().await;

    let connection = a_daemon
        .endpoint()
        .connect(b_id.ticket.clone(), atch::sync::ALPN)
        .await
        .expect("dial the sync ALPN");
    let (mut send, _recv) = connection.open_bi().await.expect("open a stream");
    write_sync_frame(
        &mut send,
        &SyncFrame::Hello {
            v: 1,
            room_id: room.id,
            vector: VersionVector::new(),
        },
    )
    .await;
    write_sync_frame(
        &mut send,
        &SyncFrame::Entries {
            sender: a_id.peer_id,
            entries,
        },
    )
    .await;
    write_sync_frame(&mut send, &SyncFrame::Done).await;
    let _ = send.finish();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let count = b_db.room_entry_count(room.id).await.expect("count");
    b_db.shutdown().await;
    assert_eq!(
        count, 1,
        "a node that left must not store further room entries"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Finding 4: an author's suffix larger than one frame is chunked, so a
/// returning member still catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_log_suffix_is_chunked_and_still_catches_up() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let _a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let _room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    let b_port = loopback_port(&b_id.ticket);
    b_daemon.shutdown().await;

    // Three large plaintext bodies exceed the sync frame budget together,
    // so the responder must split them across frames.
    let mut expected = Vec::new();
    for index in 0..3 {
        let body = format!("{index}:{}", "x".repeat(400_000));
        let _: SendResult = ca
            .call(
                Method::Send,
                SendParams {
                    target: Target::Room(RoomName::parse("general").unwrap()),
                    body: body.clone(),
                },
            )
            .await
            .expect("send a large body");
        expected.push(body);
    }
    expected.sort();

    let b_daemon = start_on(&b, b_port).await;
    let mut cb = client(&b).await;

    // Wait over RPC (not by reopening the daemon's database, which contends
    // with its writes) for every chunked entry to arrive.
    let received =
        recv_room_until(&mut cb, "general", expected.len(), Duration::from_secs(60)).await;
    let mut bodies: Vec<String> = received
        .iter()
        .map(|message| message.body.clone())
        .collect();
    bodies.sort();
    assert_eq!(bodies, expected, "every chunked entry arrived intact");

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Finding 5: the responder caps how much one exchange may store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_flood_is_capped() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    let b_db = Db::open(b.paths.db_file()).await.expect("open B's db");
    let b_secret = b_db.identity().await.unwrap().unwrap().secret_key;
    b_db.shutdown().await;

    // B signs one entry per Lamport counter, more than the cap allows.
    let total = SYNC_MAX_ENTRIES + 200;
    let entries: Vec<Message> = (1..=total as u64)
        .map(|lamport| {
            Draft::new(
                b_id.peer_id,
                b_id.peer_id,
                Channel::Room { room_id: room.id },
                MessageBody {
                    kind: MessageKind::Text,
                    body: "flood".into(),
                    blob_hash: None,
                },
                lamport,
                Timestamp::now(),
                Nonce::generate().unwrap(),
            )
            .seal(&b_secret)
            .to_message()
        })
        .collect();

    let connection = b_daemon
        .endpoint()
        .connect(a_id.ticket.clone(), atch::sync::ALPN)
        .await
        .expect("dial the sync ALPN");
    let (mut send, _recv) = connection.open_bi().await.expect("open a stream");
    write_sync_frame(
        &mut send,
        &SyncFrame::Hello {
            v: 1,
            room_id: room.id,
            vector: VersionVector::new(),
        },
    )
    .await;
    for chunk in entries.chunks(256) {
        write_sync_frame(
            &mut send,
            &SyncFrame::Entries {
                sender: b_id.peer_id,
                entries: chunk.to_vec(),
            },
        )
        .await;
    }
    write_sync_frame(&mut send, &SyncFrame::Done).await;
    let _ = send.finish();

    // Poll until the responder has stopped (it bails at the cap).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let a_db = Db::open(a.paths.db_file()).await.expect("open A's db");
        let count = a_db.room_entry_count(room.id).await.expect("count");
        a_db.shutdown().await;
        if count >= SYNC_MAX_ENTRIES as i64 {
            assert_eq!(
                count, SYNC_MAX_ENTRIES as i64,
                "a flood must be bounded by the per-exchange cap"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the flood never reached the cap: {count} stored"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}

/// Finding 6: a peer with a gap is sent the hole but not the entry it reports
/// as already held, so the suffix is not re-transferred forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_with_a_gap_is_not_re_sent_the_entry_it_holds() {
    let a = make_node("a").await;
    let b = make_node("b").await;
    let a_daemon = start(&a, loopback()).await;
    let b_daemon = start(&b, loopback()).await;

    let mut ca = client(&a).await;
    let mut cb = client(&b).await;
    let a_id = identity(&mut ca).await;
    let _b_id = identity(&mut cb).await;
    connect(&mut ca, &mut cb, (Some("bob"), None)).await;
    connect(&mut cb, &mut ca, (Some("alice"), None)).await;

    let room = create_room(&mut ca, "general").await;
    invite(&mut ca, "general", "bob").await;
    wait_for_room(&mut cb, "general", Duration::from_secs(20)).await;

    for body in ["one", "two", "three"] {
        let _: SendResult = ca
            .call(
                Method::Send,
                SendParams {
                    target: Target::Room(RoomName::parse("general").unwrap()),
                    body: body.into(),
                },
            )
            .await
            .expect("send");
    }

    // As B, claim contiguous = 1 and observed_max = 3: B holds 1 and 3, with a
    // hole at 2. Only the hole (2) may be sent back, never the held 3.
    let mut vector = VersionVector::new();
    vector.set(
        a_id.peer_id,
        Watermark {
            contiguous: 1,
            observed_max: 3,
        },
    );
    let connection = b_daemon
        .endpoint()
        .connect(a_id.ticket.clone(), atch::sync::ALPN)
        .await
        .expect("dial the sync ALPN");
    let (mut send, mut recv) = connection.open_bi().await.expect("open a stream");
    write_sync_frame(
        &mut send,
        &SyncFrame::Hello {
            v: 1,
            room_id: room.id,
            vector,
        },
    )
    .await;
    // We have no entries of our own: send `Done` so the responder can move on
    // to streaming its entries to us.
    write_sync_frame(&mut send, &SyncFrame::Done).await;
    let _ = send.finish();

    let sent = collect_sync_entries(&mut recv).await;
    let lamports: Vec<u64> = sent.iter().map(|entry| entry.lamport).collect();
    assert_eq!(
        lamports,
        vec![2],
        "only the hole is sent, not the observed maximum the peer holds"
    );

    a_daemon.shutdown().await;
    b_daemon.shutdown().await;
}
