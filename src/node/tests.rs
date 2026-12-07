//! Node-level tests: the transport delivers room operations as the daemon expects.

use std::time::Duration;

use p2panda::node::AckPolicy;
use p2panda::{Credentials, Hash};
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

async fn wait_for_operation(node: &Node, id: Hash) {
    let store = node.inner.store();
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let found: Option<p2panda::operation::Operation> =
                OperationStore::<_, _>::get_operation(&store, &id)
                    .await
                    .unwrap();
            if found.is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("operation never reached the node");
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

/// Something that is not a room operation, published on the room's topic by anyone who knows
/// the room id, never reaches the daemon.
#[tokio::test(flavor = "multi_thread")]
async fn undecodable_operations_are_not_delivered() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let (alice, mut events) = atch_node(&dir, &network).await;
    let room = RoomId::from_bytes([4; 32]);
    alice.open_room(room).await.unwrap();

    let rogue = raw_node(&network).await;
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
    wait_for_operation(&alice, injected).await;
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
