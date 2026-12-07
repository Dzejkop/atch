//! Node-level tests: the transport delivers room operations as the daemon expects.

use std::time::Duration;

use futures::StreamExt;
use p2panda::node::AckPolicy;
use p2panda::streams::SystemEvent;
use p2panda::{Credentials, Hash};
use p2panda_net::sync::authoriser::SyncBlockListEvent;
use p2panda_store::operations::OperationStore;
use serde_bytes::ByteArray;
use tokio::sync::mpsc::UnboundedReceiver;

use super::*;

const TIMEOUT: Duration = Duration::from_secs(60);

fn config(network: &str) -> NetworkConfig {
    NetworkConfig {
        network: network.to_owned(),
        relays: Vec::new(),
        mdns: true,
    }
}

fn network() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("atch-node-test-{nanos}")
}

async fn atch_node(dir: &tempfile::TempDir, network: &str) -> (Node, UnboundedReceiver<NodeEvent>) {
    Node::spawn(
        &NodeKey::generate(),
        &dir.path().join("p2panda.db"),
        &config(network),
    )
    .await
    .unwrap()
}

/// A plain p2panda node (not an atch member) on the same network.
async fn raw_node(network: &str) -> p2panda::Node {
    p2panda::builder()
        .credentials(Credentials::generate())
        .ack_policy(AckPolicy::Automatic)
        .network_id(*Hash::digest(network.as_bytes()).as_bytes())
        .spawn()
        .await
        .unwrap()
}

async fn has_operation(node: &p2panda::Node, id: Hash) -> bool {
    let found: Option<p2panda::operation::Operation> =
        OperationStore::<_, _>::get_operation(&node.store(), &id)
            .await
            .unwrap();
    found.is_some()
}

async fn wait_for_operation(node: &p2panda::Node, id: Hash) {
    tokio::time::timeout(TIMEOUT, async {
        while !has_operation(node, id).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("operation never reached the node");
}

/// The hash of the next room operation a node delivers.
async fn next_operation_hash(events: &mut UnboundedReceiver<NodeEvent>) -> Hash {
    loop {
        if let Some(NodeEvent::Operation { ack, .. }) = events.recv().await {
            return ack.0.id();
        }
    }
}

fn remove(byte: u8) -> RoomOp {
    RoomOp::Remove {
        member: ByteArray::new([byte; 32]),
    }
}

/// Every operation of a room arrives, ours included, with its author and in log order.
#[tokio::test(flavor = "multi_thread")]
async fn operations_arrive_in_log_order() {
    let network = network();
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (alice, mut alice_events) = atch_node(&dir_a, &network).await;
    let (bob, mut bob_events) = atch_node(&dir_b, &network).await;
    let room = RoomId::from_bytes([3; 32]);
    alice.allow(room, &[bob.id()]).await.unwrap();
    bob.allow(room, &[alice.id()]).await.unwrap();
    alice.open_room(room).await.unwrap();
    bob.open_room(room).await.unwrap();

    for i in 0..20 {
        let published = alice.publish(room, remove(i)).await.unwrap();
        assert_eq!(published.seq, u64::from(i));
    }

    for (events, who) in [(&mut alice_events, "alice"), (&mut bob_events, "bob")] {
        let mut next = 0;
        tokio::time::timeout(TIMEOUT, async {
            while next < 20 {
                let Some(event) = events.recv().await else {
                    panic!("{who}'s event stream ended");
                };
                if let NodeEvent::Operation {
                    author,
                    seq,
                    op,
                    ack,
                    ..
                } = event
                {
                    assert_eq!(author, alice.id());
                    if seq < next {
                        continue; // Delivered again: at least once.
                    }
                    assert_eq!(seq, next, "{who} got an operation out of log order");
                    assert_eq!(op, remove(seq as u8));
                    ack.ack().await.unwrap();
                    next += 1;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{who} got only {next} operations"));
    }
}

/// Something that is not a room operation, published on the room's topic by a node allowed to
/// sync the room, never reaches the daemon.
#[tokio::test(flavor = "multi_thread")]
async fn undecodable_operations_are_not_delivered() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let (alice, mut events) = atch_node(&dir, &network).await;
    let room = RoomId::from_bytes([4; 32]);
    alice.open_room(room).await.unwrap();

    let rogue = raw_node(&network).await;
    alice
        .allow(room, &[convert::member_from_key(rogue.id())])
        .await
        .unwrap();
    let (publisher, _subscription) = rogue
        .stream::<String>(convert::room_topic(room))
        .await
        .unwrap();
    let injected = publisher
        .publish("not a room operation".to_owned())
        .await
        .unwrap()
        .hash();

    // The rogue operation reached alice's node and went through its pipeline before the marker,
    // which alice publishes afterwards into the same, sequential pipeline.
    wait_for_operation(&alice.inner, injected).await;
    alice
        .publish(room, RoomOp::Leave { generation: 0 })
        .await
        .unwrap();

    tokio::time::timeout(TIMEOUT, async {
        while let Some(event) = events.recv().await {
            if let NodeEvent::Operation { author, op, .. } = event {
                assert_eq!(author, alice.id(), "the rogue operation was delivered");
                if op == (RoomOp::Leave { generation: 0 }) {
                    return;
                }
            }
        }
        panic!("node event stream ended");
    })
    .await
    .expect("marker never arrived");
}

/// A node that knows the room id but was never allowed can neither fetch the room's operations
/// from a member nor get its own into the member's store; once allowed, both directions work.
#[tokio::test(flavor = "multi_thread")]
async fn only_allowed_peers_sync_a_room() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let (alice, mut events) = atch_node(&dir, &network).await;
    let mut verdicts = alice.inner.event_stream().await.unwrap();
    let room = RoomId::from_bytes([5; 32]);
    alice.open_room(room).await.unwrap();
    alice.publish(room, remove(1)).await.unwrap();
    let ours = next_operation_hash(&mut events).await;

    // A plain p2panda node that accepts anyone, publishing on the room's topic.
    let rogue = raw_node(&network).await;
    let (publisher, _subscription) = rogue
        .stream::<RoomOp>(convert::room_topic(room))
        .await
        .unwrap();
    let theirs = publisher.publish(remove(2)).await.unwrap().hash();
    let rogue_id = rogue.id();

    tokio::time::timeout(TIMEOUT, async {
        while let Some(event) = verdicts.next().await {
            if let SystemEvent::SyncAuthoriser(SyncBlockListEvent::Blocked {
                remote_node_id,
                topic,
            }) = event
                && remote_node_id == rogue_id
                && topic == convert::room_topic(room)
            {
                return;
            }
        }
    })
    .await
    .expect("the rogue never tried to sync");
    assert!(!has_operation(&alice.inner, theirs).await);
    assert!(!has_operation(&rogue, ours).await);

    // The block list was all that kept them apart.
    alice
        .allow(room, &[convert::member_from_key(rogue_id)])
        .await
        .unwrap();
    wait_for_operation(&alice.inner, theirs).await;
    wait_for_operation(&rogue, ours).await;
}
