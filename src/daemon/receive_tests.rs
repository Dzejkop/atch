//! The daemon with room operations fed in directly, in orders and at moments that real daemons
//! produce only by chance: one member's operations arriving before the owner's `Add` of it,
//! leaves crossing readmissions, replays, messages from removed members, a crash between a
//! commit and what follows it, publishes that fail. The other members are simulated with bare
//! Olm accounts; what the daemon publishes is read back from its node's event stream.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_bytes::ByteArray;
use tokio::sync::mpsc::UnboundedReceiver;

use super::{Config, Daemon};
use crate::blobs::Blobs;
use crate::crypto::{self, Account, AccountSecret, Opened, Recipient, Sessions};
use crate::home::Home;
use crate::identity::Identity;
use crate::ids::{InviteId, MemberId, RoomId};
use crate::model::{MemberState, RoomState};
use crate::node::{NetworkConfig, Node, NodeEvent, NodeKey};
use crate::store::{NewMessage, Store, now_ms};
use crate::wire::{self, Envelope, MemberKeys, RoomOp, Wire};

/// A member of the room other than the daemon under test.
struct Remote {
    id: MemberId,
    olm: Account,
    sessions: HashMap<MemberId, Sessions>,
    seq: u64,
    /// Its membership generation, as it believes.
    generation: u64,
}

impl Remote {
    fn new() -> Self {
        let key = NodeKey::generate();
        Remote {
            id: key.id(),
            olm: Account::load(&AccountSecret::generate().unwrap(), &key).unwrap(),
            sessions: HashMap::new(),
            seq: 0,
            generation: 0,
        }
    }

    fn keys(&self) -> MemberKeys {
        self.olm.keys()
    }

    fn me(&self) -> (MemberId, MemberKeys) {
        (self.id, self.keys())
    }

    /// The next operation of this member's log: `op` and its position.
    fn next(&mut self, op: RoomOp) -> (MemberId, u64, RoomOp) {
        self.seq += 1;
        (self.id, self.seq - 1, op)
    }

    /// A text message sealed for `to`.
    fn text(&mut self, room: RoomId, to: &[(MemberId, MemberKeys)], text: &str) -> RoomOp {
        let mut recipients: Vec<_> = to
            .iter()
            .map(|(member, keys)| Recipient {
                member: *member,
                keys: *keys,
                sessions: self.sessions.remove(member).unwrap_or_default(),
            })
            .collect();
        let body = wire::encode(&Wire::Text {
            body: text.to_owned(),
        })
        .unwrap();
        let (envelope, skipped) = self
            .olm
            .seal(
                room,
                self.id,
                self.generation,
                crypto::random_id().unwrap(),
                Some(&body),
                &mut recipients,
            )
            .unwrap();
        assert!(skipped.is_empty());
        for recipient in recipients {
            self.sessions.insert(recipient.member, recipient.sessions);
        }
        RoomOp::Message(envelope)
    }

    /// Opens an envelope `from` sent; the text, if it is one.
    fn open(&mut self, room: RoomId, from: (MemberId, MemberKeys), envelope: &Envelope) -> Opened {
        let sessions = self.sessions.entry(from.0).or_default();
        self.olm
            .open(room, from.0, &from.1, self.id, envelope, sessions)
    }

    fn leave(&mut self) -> (MemberId, u64, RoomOp) {
        let generation = self.generation;
        self.next(RoomOp::Leave { generation })
    }
}

fn add(member: MemberId, keys: MemberKeys) -> RoomOp {
    add_at(member, keys, 0)
}

fn add_at(member: MemberId, keys: MemberKeys, generation: u64) -> RoomOp {
    RoomOp::Add {
        member: ByteArray::new(*member.as_bytes()),
        keys,
        generation,
    }
}

fn remove(member: MemberId) -> RoomOp {
    RoomOp::Remove {
        member: ByteArray::new(*member.as_bytes()),
    }
}

fn text_of(opened: Opened) -> String {
    match opened {
        Opened::Body(bytes) => match wire::decode(&bytes).unwrap() {
            Wire::Text { body } => body,
            other => panic!("not a text: {other:?}"),
        },
        other => panic!("not opened: {other:?}"),
    }
}

/// A daemon for "bob" whose node never meets anyone; it is driven through `on_operation`.
async fn daemon(dir: &tempfile::TempDir) -> (Arc<Daemon>, UnboundedReceiver<NodeEvent>) {
    let home = Home::resolve(Some(dir.path().to_owned())).unwrap();
    home.ensure().unwrap();
    let identity = Identity::generate("bob".into()).unwrap();
    let store = Store::open(&home.atch_db(), identity.id()).await.unwrap();
    let olm = Account::load(identity.olm(), identity.node_key()).unwrap();
    let network = NetworkConfig {
        network: format!("atch-receive-test-{}", identity.id()),
        relays: Vec::new(),
        mdns: false,
    };
    let (node, events) = Node::spawn(identity.node_key(), &home.p2panda_db(), &network)
        .await
        .unwrap();
    let blobs = Blobs::spawn(&home.blobs_dir(), &home.blobs_key(), &[])
        .await
        .unwrap();
    let config = Config {
        network,
        auto_fetch_max: 0,
    };
    // Nothing is fetched here: the fetcher's queue is dropped.
    let (daemon, _) = Daemon::new(home, store, node, blobs, config, identity, olm);
    (Arc::new(daemon), events)
}

struct Room {
    daemon: Arc<Daemon>,
    events: UnboundedReceiver<NodeEvent>,
    _dir: tempfile::TempDir,
    id: RoomId,
    owner: Remote,
    bob: (MemberId, MemberKeys),
    /// Our own log's next position (for operations we feed as if we had published them).
    own_seq: u64,
}

impl Room {
    /// A room owned by a simulated owner that has created it and added bob, the daemon. The
    /// node does not subscribe to it, so publishing in it fails until [`Self::open`].
    async fn new() -> Room {
        let dir = tempfile::tempdir().unwrap();
        let (daemon, events) = daemon(&dir).await;
        let mut owner = Remote::new();
        let id = joined(&daemon, &mut owner, [7; 32]).await;
        let bob = (daemon.me(), daemon.olm.lock().await.keys());
        Room {
            daemon,
            events,
            _dir: dir,
            id,
            bob,
            owner,
            own_seq: 0,
        }
    }

    /// A room the daemon created (and so owns), subscribed to.
    async fn owned() -> Room {
        let dir = tempfile::tempdir().unwrap();
        let (daemon, events) = daemon(&dir).await;
        let id = RoomId::derive(daemon.me(), &[8; 32]);
        daemon
            .store
            .insert_room(id, "mine", daemon.me(), [8; 32], RoomState::Joined)
            .await
            .unwrap();
        daemon.node.open_room(id).await.unwrap();
        let bob = (daemon.me(), daemon.olm.lock().await.keys());
        let mut room = Room {
            daemon,
            events,
            _dir: dir,
            id,
            bob,
            owner: Remote::new(),
            own_seq: 0,
        };
        room.feed_own(RoomOp::Create { keys: bob.1 }).await;
        room
    }

    async fn feed(&self, (author, seq, op): (MemberId, u64, RoomOp)) {
        self.daemon
            .on_operation(self.id, author, seq, 1_000 + seq, &op)
            .await
            .unwrap();
    }

    /// Applies `op` as the daemon's own next operation (as if it had published it).
    async fn feed_own(&mut self, op: RoomOp) {
        let seq = self.own_seq;
        self.own_seq += 1;
        self.feed((self.bob.0, seq, op)).await;
    }

    async fn open(&self) {
        self.daemon.node.open_room(self.id).await.unwrap();
    }

    /// The next `count` operations the daemon published in this room (in its log order).
    async fn published(&mut self, count: usize) -> Vec<RoomOp> {
        let mut ops = Vec::new();
        while ops.len() < count {
            let event = tokio::time::timeout(Duration::from_secs(10), self.events.recv())
                .await
                .expect("nothing published")
                .unwrap();
            if let NodeEvent::Operation {
                room,
                author,
                op,
                ack,
                ..
            } = event
            {
                // Acknowledged, as the daemon does, or reopening the room replays it.
                ack.ack().await.unwrap();
                if room == self.id && author == self.bob.0 {
                    ops.push(op);
                }
            }
        }
        ops
    }

    async fn published_envelopes(&mut self, count: usize) -> Vec<Envelope> {
        let ops = self.published(count).await;
        ops.into_iter()
            .map(|op| match op {
                RoomOp::Message(envelope) => envelope,
                other => panic!("not a message: {other:?}"),
            })
            .collect()
    }

    /// Sends a text as the daemon (as `atch send` does).
    async fn send(&self, text: &str) {
        let envelope = crypto::random_id().unwrap();
        let new = NewMessage {
            id: crate::ids::MessageId::derive(self.id, self.bob.0, &envelope),
            room: self.id,
            author: self.bob.0,
            sent_at_ms: now_ms(),
            text: Some(text.to_owned()),
            file: None,
        };
        let body = wire::encode(&Wire::Text { body: text.into() }).unwrap();
        self.daemon
            .send_bodies(self.id, vec![(envelope, body)], Some(new))
            .await
            .unwrap();
    }

    async fn state(&self) -> RoomState {
        self.daemon
            .store
            .room(self.id)
            .await
            .unwrap()
            .unwrap()
            .state
    }

    async fn member_state(&self, member: MemberId) -> Option<MemberState> {
        self.daemon
            .store
            .member_state(self.id, member)
            .await
            .unwrap()
    }

    /// Texts from others, in arrival order.
    async fn texts(&self) -> Vec<String> {
        let messages = self.daemon.store.list_messages(self.id, 100, None).await;
        messages
            .unwrap()
            .into_iter()
            .filter(|m| !m.mine)
            .filter_map(|m| m.text)
            .collect()
    }

    async fn parked(&self, author: MemberId) -> bool {
        let mut tx = self.daemon.store.begin().await.unwrap();
        tx.has_parked(self.id, author).await.unwrap()
    }

    async fn queued(&self) -> bool {
        let rooms = self.daemon.store.outbox_rooms().await.unwrap();
        rooms.contains(&self.id)
    }

    fn recipients(envelope: &Envelope) -> Vec<MemberId> {
        envelope
            .recipients
            .iter()
            .map(|w| MemberId::from_bytes(w.member.into_array()))
            .collect()
    }
}

/// Inserts a room of `owner`'s that the daemon joins, and feeds the owner's `Create` and `Add` of
/// the daemon.
async fn joined(daemon: &Daemon, owner: &mut Remote, nonce: [u8; 32]) -> RoomId {
    let id = RoomId::derive(owner.id, &nonce);
    daemon
        .store
        .insert_room(id, "ops", owner.id, nonce, RoomState::Joining)
        .await
        .unwrap();
    let me = (daemon.me(), daemon.olm.lock().await.keys());
    for (author, seq, op) in [
        owner.next(RoomOp::Create { keys: owner.keys() }),
        owner.next(add(me.0, me.1)),
    ] {
        daemon
            .on_operation(id, author, seq, 1_000, &op)
            .await
            .unwrap();
    }
    let state = daemon.store.room(id).await.unwrap().unwrap().state;
    assert_eq!(state, RoomState::Joined);
    id
}

/// Carol's log syncs before the owner's `Add` of her: her messages wait, then arrive in order.
#[tokio::test(flavor = "multi_thread")]
async fn messages_before_the_add_are_parked_then_delivered_in_order() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let to = [room.owner.me(), room.bob];
    let first = carol.text(room.id, &to, "first");
    let second = carol.text(room.id, &to, "second");
    room.feed(carol.next(first)).await;
    room.feed(carol.next(second)).await;
    assert!(room.texts().await.is_empty());
    assert!(room.parked(carol.id).await);

    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    assert_eq!(room.texts().await, ["first", "second"]);
    assert!(!room.parked(carol.id).await);

    // Later messages flow directly; a replay of an old one changes nothing.
    let third = carol.text(room.id, &to, "third");
    room.feed(carol.next(third)).await;
    let replayed = carol.text(room.id, &to, "never stored");
    room.feed((carol.id, 0, replayed)).await;
    assert_eq!(room.texts().await, ["first", "second", "third"]);
}

/// Parked operations a previous run did not get to (it stopped between the `Add` and draining)
/// still come first: a newer message of their author waits behind them, and draining twice at
/// once applies each of them once.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_message_never_overtakes_parked_ones() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    let to = [room.owner.me(), room.bob];
    let mut tx = room.daemon.store.begin().await.unwrap();
    for text in ["1", "2"] {
        let op = wire::encode(&carol.text(room.id, &to, text)).unwrap();
        tx.park(room.id, carol.id, 1, &op, false).await.unwrap();
        carol.seq += 1;
    }
    tx.commit().await.unwrap();

    let (a, b) = tokio::join!(
        room.daemon.drain_parked(room.id, carol.id),
        room.daemon.drain_parked(room.id, carol.id)
    );
    a.unwrap();
    b.unwrap();
    assert_eq!(room.texts().await, ["1", "2"]);

    let mut tx = room.daemon.store.begin().await.unwrap();
    let op = wire::encode(&carol.text(room.id, &to, "3")).unwrap();
    tx.park(room.id, carol.id, 1, &op, false).await.unwrap();
    tx.commit().await.unwrap();
    carol.seq += 1;
    let live = carol.text(room.id, &to, "4");
    room.feed(carol.next(live)).await;
    assert_eq!(room.texts().await, ["1", "2", "3", "4"]);
    assert!(!room.parked(carol.id).await);
}

/// Messages of a removed member are dropped, not parked, and nothing we send after the removal
/// is sealed for it.
#[tokio::test(flavor = "multi_thread")]
async fn removed_members_are_not_heard_and_get_nothing() {
    let mut room = Room::new().await;
    room.open().await;
    let mut carol = Remote::new();
    let to = [room.owner.me(), room.bob];
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    let hello = carol.text(room.id, &to, "hello");
    room.feed(carol.next(hello)).await;
    room.send("before").await;
    let before = &room.published_envelopes(1).await[0];
    assert!(Room::recipients(before).contains(&carol.id));

    let remove_carol = room.owner.next(remove(carol.id));
    room.feed(remove_carol).await;
    let late = carol.text(room.id, &to, "after removal");
    room.feed(carol.next(late)).await;
    assert_eq!(room.texts().await, ["hello"]);
    assert!(!room.parked(carol.id).await);
    assert_eq!(
        room.member_state(carol.id).await,
        Some(MemberState::Removed)
    );

    room.send("after").await;
    let after = &room.published_envelopes(1).await[0];
    assert_eq!(Room::recipients(after), [room.owner.id]);
}

/// Only the owner changes membership: an `Add` or `Remove` from anyone else is ignored.
#[tokio::test(flavor = "multi_thread")]
async fn membership_operations_from_members_are_ignored() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let dave = Remote::new();
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;

    let add_dave = carol.next(add(dave.id, dave.keys()));
    room.feed(add_dave).await;
    let remove_bob = carol.next(remove(room.bob.0));
    room.feed(remove_bob).await;

    assert_eq!(room.member_state(dave.id).await, None);
    assert_eq!(room.state().await, RoomState::Joined);
}

/// Our own removal turns the room into `ejected` and drops what we had queued, in the
/// transaction that records the removal: nothing after the commit is needed for it (the daemon
/// may stop right there; the next start opens rooms from the committed state).
#[tokio::test(flavor = "multi_thread")]
async fn our_removal_is_committed_with_the_room_state() {
    let room = Room::new().await;
    room.send("queued, the room is not open").await;
    assert!(room.queued().await);

    let mut roster = {
        let mut tx = room.daemon.store.begin().await.unwrap();
        tx.roster(room.id).await.unwrap().unwrap()
    };
    let change = roster.apply(room.owner.id, &remove(room.bob.0)).unwrap();
    let mut tx = room.daemon.store.begin().await.unwrap();
    let transition = room
        .daemon
        .record_change(&mut tx, room.id, &change, 1)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    // As if the daemon stopped here, before acting on `transition`.
    assert!(transition.is_some());
    assert_eq!(room.state().await, RoomState::Ejected);
    assert!(!room.queued().await);

    // The real thing, end to end.
    let mut room = Room::new().await;
    let remove_bob = room.owner.next(remove(room.bob.0));
    room.feed(remove_bob).await;
    assert_eq!(room.state().await, RoomState::Ejected);
}

/// Our admission, likewise, is committed with the room becoming `joined` and the join request
/// ending.
#[tokio::test(flavor = "multi_thread")]
async fn our_admission_is_committed_with_the_room_state() {
    let dir = tempfile::tempdir().unwrap();
    let (daemon, _events) = daemon(&dir).await;
    let mut owner = Remote::new();
    let id = RoomId::derive(owner.id, &[7; 32]);
    daemon
        .store
        .insert_room(id, "ops", owner.id, [7; 32], RoomState::Joining)
        .await
        .unwrap();
    let invite = InviteId::from_bytes([3; 32]);
    daemon
        .store
        .set_join_invite(id, Some(invite))
        .await
        .unwrap();
    let (_, seq, create) = owner.next(RoomOp::Create { keys: owner.keys() });
    daemon
        .on_operation(id, owner.id, seq, 1, &create)
        .await
        .unwrap();

    let mut roster = {
        let mut tx = daemon.store.begin().await.unwrap();
        tx.roster(id).await.unwrap().unwrap()
    };
    let keys = daemon.olm.lock().await.keys();
    let change = roster.apply(owner.id, &add(daemon.me(), keys)).unwrap();
    let mut tx = daemon.store.begin().await.unwrap();
    daemon.record_change(&mut tx, id, &change, 1).await.unwrap();
    tx.commit().await.unwrap();
    let row = daemon.store.room(id).await.unwrap().unwrap();
    assert_eq!((row.state, row.join_invite), (RoomState::Joined, None));
}

/// A message that was queued (its publish failed, or the daemon stopped) is sealed again only
/// for the members it was sent to: one added in the meantime gets nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_queued_message_is_not_disclosed_to_a_member_added_later() {
    let mut room = Room::new().await;
    room.send("for the owner only").await;
    assert!(room.queued().await, "the room is not open: queued");

    let carol = Remote::new();
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    room.open().await;
    assert!(room.daemon.flush_outbox().await);
    let envelope = &room.published_envelopes(1).await[0];
    assert_eq!(Room::recipients(envelope), [room.owner.id]);

    // The owner reads it; a message sent now reaches carol too.
    let opened = room.owner.open(room.id, room.bob, envelope);
    assert_eq!(text_of(opened), "for the owner only");
    room.send("for both").await;
    let envelope = &room.published_envelopes(1).await[0];
    let mut recipients = Room::recipients(envelope);
    recipients.sort();
    let mut expected = vec![room.owner.id, carol.id];
    expected.sort();
    assert_eq!(recipients, expected);
}

/// A message queued before a member left and was readmitted is not sealed for its new
/// membership either.
#[tokio::test(flavor = "multi_thread")]
async fn a_queued_message_skips_a_member_readmitted_since() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    room.send("before carol left").await;
    let leave = carol.leave();
    room.feed(leave).await;
    let readd = room.owner.next(add_at(carol.id, carol.keys(), 1));
    room.feed(readd).await;
    assert_eq!(room.member_state(carol.id).await, Some(MemberState::Member));

    room.open().await;
    assert!(room.daemon.flush_outbox().await);
    let envelope = &room.published_envelopes(1).await[0];
    assert_eq!(Room::recipients(envelope), [room.owner.id]);
}

/// A failed publish is retried without a restart, in order: a later message waits for the
/// earlier one, and a room that cannot publish does not hold up another.
#[tokio::test(flavor = "multi_thread")]
async fn queued_messages_are_retried_in_order() {
    let mut room = Room::new().await;
    let mut other_owner = Remote::new();
    let other = joined(&room.daemon, &mut other_owner, [9; 32]).await;
    room.daemon.node.open_room(other).await.unwrap();
    let retrier = tokio::spawn(room.daemon.clone().outbox_retrier());

    room.send("one").await;
    room.send("two").await;
    assert!(room.queued().await);
    room.daemon
        .send_bodies(
            other,
            vec![(
                [5; 32],
                wire::encode(&Wire::Text { body: "x".into() }).unwrap(),
            )],
            None,
        )
        .await
        .unwrap();
    // Published, while this room's queue is stuck.
    let queued = room.daemon.store.outbox_rooms().await.unwrap();
    assert!(!queued.contains(&other));

    room.open().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while room.queued().await {
        assert!(tokio::time::Instant::now() < deadline, "never retried");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    room.send("three").await;
    let texts: Vec<_> = room
        .published_envelopes(3)
        .await
        .iter()
        .map(|envelope| text_of(room.owner.open(room.id, room.bob, envelope)))
        .collect();
    assert_eq!(texts, ["one", "two", "three"]);
    retrier.abort();
}

/// Carol sees the owner's re-`Add` of dave before dave's `Leave` of his first membership: the
/// leave is stale and dave stays a member. Whatever order dave's own log comes in relative to
/// the owner's, parked operations are applied in dave's log order.
#[tokio::test(flavor = "multi_thread")]
async fn leave_and_readmission_in_either_order() {
    let mut room = Room::new().await;
    let mut dave = Remote::new();
    let add_dave = room.owner.next(add(dave.id, dave.keys()));
    room.feed(add_dave).await;
    let readd = room.owner.next(add_at(dave.id, dave.keys(), 1));
    room.feed(readd).await;
    let leave = dave.leave();
    room.feed(leave).await;
    assert_eq!(room.member_state(dave.id).await, Some(MemberState::Member));

    // Everything of erin's arrives before the owner's `Add`s: a leave, a message from her
    // next membership, and her leave of that one.
    let mut room = Room::new().await;
    let mut erin = Remote::new();
    let to = [room.owner.me(), room.bob];
    let leave = erin.leave();
    room.feed(leave).await;
    erin.generation = 1;
    let hello = erin.text(room.id, &to, "back again");
    room.feed(erin.next(hello)).await;
    let leave = erin.leave();
    room.feed(leave).await;
    assert!(room.parked(erin.id).await);

    let add_erin = room.owner.next(add(erin.id, erin.keys()));
    room.feed(add_erin).await;
    assert_eq!(room.member_state(erin.id).await, Some(MemberState::Left));
    assert!(
        room.parked(erin.id).await,
        "the rest waits for generation 1"
    );
    let readd = room.owner.next(add_at(erin.id, erin.keys(), 1));
    room.feed(readd).await;
    assert_eq!(room.texts().await, ["back again"]);
    assert_eq!(room.member_state(erin.id).await, Some(MemberState::Left));
    assert!(!room.parked(erin.id).await);
}

/// Bob (the daemon) leaves and is readmitted, and speaks first: carol, who dropped her
/// sessions with him when he left, reads it (he started fresh sessions too).
#[tokio::test(flavor = "multi_thread")]
async fn a_readmitted_member_speaking_first_is_read() {
    let mut room = Room::new().await;
    room.open().await;
    let mut carol = Remote::new();
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    // Sessions both ways, past their first (pre-key) messages.
    for round in 0..2 {
        let hi = carol.text(room.id, &[room.bob], &format!("hi {round}"));
        room.feed(carol.next(hi)).await;
        room.send(&format!("hello {round}")).await;
        let envelope = &room.published_envelopes(1).await[0];
        let opened = carol.open(room.id, room.bob, envelope);
        assert_eq!(text_of(opened), format!("hello {round}"));
    }

    room.feed_own(RoomOp::Leave { generation: 0 }).await;
    assert_eq!(room.state().await, RoomState::Left);
    carol.sessions.remove(&room.bob.0);
    // `room join` again, and the owner readmits bob.
    room.daemon
        .store
        .set_room_state(room.id, RoomState::Joining)
        .await
        .unwrap();
    let readd = room.owner.next(add_at(room.bob.0, room.bob.1, 1));
    room.feed(readd).await;
    assert_eq!(room.state().await, RoomState::Joined);
    room.open().await;

    room.send("bob is back").await;
    let envelope = &room.published_envelopes(1).await[0];
    assert_eq!(envelope.generation, 1);
    let opened = carol.open(room.id, room.bob, envelope);
    assert_eq!(text_of(opened), "bob is back");
}

/// A member that knocks on two invites is admitted on one: one use is reserved before its `Add`
/// is published (also when publishing fails), and its `Add` settles both knocks.
#[tokio::test(flavor = "multi_thread")]
async fn a_knocker_spends_one_use_however_often_it_knocks() {
    let mut room = Room::owned().await;
    let carol = Remote::new();
    let (first, second) = (InviteId::from_bytes([1; 32]), InviteId::from_bytes([2; 32]));
    for invite in [first, second] {
        room.daemon
            .store
            .insert_invite(invite, room.id, now_ms() + 60_000, 1)
            .await
            .unwrap();
    }
    let reserved = async |room: &Room, invite| {
        let row = room.daemon.store.invite(invite).await.unwrap().unwrap();
        row.reserved
    };

    // The `Add` cannot be published: the use is reserved all the same.
    room.daemon.node.close_room(room.id).await;
    let knock = async |room: &Room, invite| {
        room.daemon
            .on_knock(invite, carol.id, room.id, carol.keys(), now_ms())
            .await
            .unwrap();
    };
    knock(&room, first).await;
    assert_eq!(reserved(&room, first).await, 1);

    // Knocking on the second invite retries the first's reservation instead of spending one.
    room.open().await;
    knock(&room, second).await;
    assert_eq!(
        (reserved(&room, first).await, reserved(&room, second).await),
        (1, 0)
    );
    let published = room.published(1).await;
    assert!(matches!(published[0], RoomOp::Add { generation: 0, .. }));
    room.feed_own(published[0].clone()).await;
    assert_eq!(room.member_state(carol.id).await, Some(MemberState::Member));
    assert!(
        room.daemon
            .store
            .waiting_knocks(room.id, None)
            .await
            .unwrap()
            .is_empty(),
        "both knocks settled"
    );
}

/// A member we removed that knocks again is a join request (`room pending`), not admitted.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_member_knocking_again_is_a_join_request() {
    let mut room = Room::owned().await;
    let carol = Remote::new();
    let invite = InviteId::from_bytes([1; 32]);
    room.daemon
        .store
        .insert_invite(invite, room.id, now_ms() + 60_000, 5)
        .await
        .unwrap();
    room.daemon
        .on_knock(invite, carol.id, room.id, carol.keys(), now_ms())
        .await
        .unwrap();
    let add_carol = room.published(1).await.remove(0);
    room.feed_own(add_carol).await;
    room.feed_own(remove(carol.id)).await;
    assert_eq!(
        room.member_state(carol.id).await,
        Some(MemberState::Removed)
    );

    let fresh = InviteId::from_bytes([2; 32]);
    room.daemon
        .store
        .insert_invite(fresh, room.id, now_ms() + 60_000, 1)
        .await
        .unwrap();
    room.daemon
        .on_knock(fresh, carol.id, room.id, carol.keys(), now_ms())
        .await
        .unwrap();
    let pending = room.daemon.join_requests(&room.id.to_hex()).await.unwrap();
    let pending: Vec<_> = pending.iter().map(|m| m.id).collect();
    assert_eq!(pending, [carol.id]);
    assert_eq!(
        room.member_state(carol.id).await,
        Some(MemberState::Removed)
    );
}
