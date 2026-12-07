//! Node-level tests that need a raw p2panda node next to an atch [`Node`].

use std::time::Duration;

use p2panda::node::AckPolicy;
use p2panda::{Credentials, Hash, Topic};
use p2panda_store::operations::OperationStore;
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
    let identity = Identity::generate("alice".into());
    Node::spawn(&identity, &dir.path().join("p2panda.db"), &config(network))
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

/// Finding A: p2panda forwards the body of any non-space operation on a space's topic as an
/// application message. Someone who only knows the room id must not be able to inject one.
#[tokio::test(flavor = "multi_thread")]
async fn plain_topic_operations_are_not_room_messages() {
    let network = network();
    let dir = tempfile::tempdir().unwrap();
    let (alice, mut events) = atch_node(&dir, &network).await;
    let room = alice.create_room().await.unwrap();

    let rogue = raw_node(&network).await;
    let (publisher, _subscription) = rogue
        .stream::<Wire>(Topic::from(*room.as_bytes()))
        .await
        .unwrap();
    let injected = publisher
        .publish(Wire::Text {
            body: "injected".into(),
        })
        .await
        .unwrap()
        .hash();

    // The rogue operation reached alice's node and went through its pipeline before the marker,
    // which alice publishes afterwards into the same, sequential pipeline.
    wait_for_operation(&alice, injected).await;
    let marker = alice
        .publish(
            room,
            Wire::Text {
                body: "marker".into(),
            },
        )
        .await
        .unwrap();

    tokio::time::timeout(TIMEOUT, async {
        while let Some(event) = events.recv().await {
            if let NodeEvent::Message { id, author, .. } = event {
                assert_ne!(
                    id,
                    convert::message_from_hash(injected),
                    "a plain topic operation was delivered as a room message"
                );
                assert_eq!(author, alice.id());
                if id == marker {
                    return;
                }
            }
        }
        panic!("node event stream ended");
    })
    .await
    .expect("marker never arrived");
}
