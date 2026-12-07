//! The receive path with room operations fed in directly, in orders that real daemons produce
//! only by chance: one member's messages arriving before the owner's `Add` of it, replays, and
//! messages from removed members. The other members are simulated with bare Olm accounts.

use std::collections::HashMap;
use std::sync::Arc;

use serde_bytes::ByteArray;
use tokio::sync::mpsc::UnboundedReceiver;

use super::{Config, Daemon};
use crate::blobs::Blobs;
use crate::crypto::{self, Account, AccountSecret, Recipient, Sessions};
use crate::home::Home;
use crate::identity::Identity;
use crate::ids::{MemberId, RoomId};
use crate::model::{MemberState, RoomState};
use crate::node::{NetworkConfig, Node, NodeEvent, NodeKey};
use crate::store::Store;
use crate::wire::{self, MemberKeys, RoomOp, Wire};

/// A member of the room other than the daemon under test.
struct Remote {
    id: MemberId,
    olm: Account,
    sessions: HashMap<MemberId, Sessions>,
    seq: u64,
}

impl Remote {
    fn new() -> Self {
        let key = NodeKey::generate();
        Remote {
            id: key.id(),
            olm: Account::load(&AccountSecret::generate().unwrap(), &key).unwrap(),
            sessions: HashMap::new(),
            seq: 0,
        }
    }

    fn keys(&self) -> MemberKeys {
        self.olm.keys()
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
}

fn add(member: MemberId, keys: MemberKeys) -> RoomOp {
    RoomOp::Add {
        member: ByteArray::new(*member.as_bytes()),
        keys,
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
    _events: UnboundedReceiver<NodeEvent>,
    _dir: tempfile::TempDir,
    id: RoomId,
    owner: Remote,
    bob: (MemberId, MemberKeys),
}

impl Room {
    /// A room owned by a simulated owner that has created it and added bob, the daemon.
    async fn new() -> Room {
        let dir = tempfile::tempdir().unwrap();
        let (daemon, events) = daemon(&dir).await;
        let mut owner = Remote::new();
        let nonce = [7; 32];
        let id = RoomId::derive(owner.id, &nonce);
        daemon
            .store
            .insert_room(id, "ops", owner.id, nonce, RoomState::Joining)
            .await
            .unwrap();
        let bob = (daemon.me(), daemon.olm.lock().await.keys());
        let create = owner.next(RoomOp::Create { keys: owner.keys() });
        let add_bob = owner.next(add(bob.0, bob.1));
        let room = Room {
            daemon,
            _events: events,
            _dir: dir,
            id,
            bob,
            owner,
        };
        room.feed(create).await;
        room.feed(add_bob).await;
        assert_eq!(room.state().await, RoomState::Joined);
        room
    }

    async fn feed(&self, (author, seq, op): (MemberId, u64, RoomOp)) {
        self.daemon
            .on_operation(self.id, author, seq, 1_000 + seq, &op)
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

    async fn texts(&self) -> Vec<String> {
        let messages = self.daemon.store.list_messages(self.id, 100, None).await;
        messages
            .unwrap()
            .into_iter()
            .filter_map(|m| m.text)
            .collect()
    }

    async fn parked(&self, author: MemberId) -> bool {
        let next = self.daemon.store.next_parked(self.id, author).await;
        next.unwrap().is_some()
    }
}

/// Carol's log syncs before the owner's `Add` of her: her messages wait, then arrive in order.
#[tokio::test(flavor = "multi_thread")]
async fn messages_before_the_add_are_parked_then_delivered_in_order() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let to = [(room.owner.id, room.owner.keys()), room.bob];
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

/// Messages of a removed member are dropped, not parked.
#[tokio::test(flavor = "multi_thread")]
async fn removed_members_are_not_heard() {
    let mut room = Room::new().await;
    let mut carol = Remote::new();
    let to = [(room.owner.id, room.owner.keys()), room.bob];
    let add_carol = room.owner.next(add(carol.id, carol.keys()));
    room.feed(add_carol).await;
    let hello = carol.text(room.id, &to, "hello");
    room.feed(carol.next(hello)).await;

    let remove_carol = room.owner.next(RoomOp::Remove {
        member: ByteArray::new(*carol.id.as_bytes()),
    });
    room.feed(remove_carol).await;
    let late = carol.text(room.id, &to, "after removal");
    room.feed(carol.next(late)).await;
    assert_eq!(room.texts().await, ["hello"]);
    assert!(!room.parked(carol.id).await);
    let state = room.daemon.store.member_state(room.id, carol.id).await;
    assert_eq!(state.unwrap(), Some(MemberState::Removed));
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
    let remove_bob = carol.next(RoomOp::Remove {
        member: ByteArray::new(*room.bob.0.as_bytes()),
    });
    room.feed(remove_bob).await;

    let store = &room.daemon.store;
    assert_eq!(store.member_state(room.id, dave.id).await.unwrap(), None);
    assert_eq!(room.state().await, RoomState::Joined);
}

/// Our own removal turns the room into `ejected` (also when learnt late, on catch-up).
#[tokio::test(flavor = "multi_thread")]
async fn our_removal_ejects_us() {
    let mut room = Room::new().await;
    let remove_bob = room.owner.next(RoomOp::Remove {
        member: ByteArray::new(*room.bob.0.as_bytes()),
    });
    room.feed(remove_bob).await;
    assert_eq!(room.state().await, RoomState::Ejected);
}
