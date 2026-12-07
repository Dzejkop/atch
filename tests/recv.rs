//! `recv` hands each message out once, and only once it reached the reader.

mod common;

use atch::home::Home;
use atch::rpc::Request;
use common::{NET_TIMEOUT, Peer, network, texts};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// Alice and bob share a room and `text` is waiting unread at bob's.
async fn unread_at_bob(text: &str) -> (Peer, Peer) {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    alice.send("ops", text).await;
    let timeout = format!("{}s", NET_TIMEOUT.as_secs());
    let peeked = bob.ok(&["recv", "--peek", "--timeout", &timeout]).await;
    assert_eq!(texts(&peeked), [text]);
    (alice, bob)
}

/// A `recv` whose stdout is gone fails, and the message is still there for the next one.
#[tokio::test(flavor = "multi_thread")]
async fn recv_into_a_closed_stdout_leaves_the_message_unread() {
    let (_alice, bob) = unread_at_bob("hello").await;

    let output = bob
        .run_with_closed_stdout(&["recv", "--timeout", "5s"])
        .await;
    assert_eq!(
        output.status.code(),
        Some(1),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("left unread"));

    assert_eq!(bob.recv_texts().await, ["hello"]);
}

/// The daemon marks messages read only after the client confirmed it got them: a client
/// that reads the reply and hangs up without confirming leaves them unread.
#[tokio::test(flavor = "multi_thread")]
async fn recv_without_confirmation_leaves_the_message_unread() {
    let (_alice, bob) = unread_at_bob("hello").await;

    let home = Home::resolve(Some(bob.home().to_owned())).unwrap();
    let stream = UnixStream::connect(home.socket()).await.unwrap();
    let (read, mut write) = stream.into_split();
    let request = Request::Recv {
        room: None,
        wait: false,
        timeout_ms: None,
        peek: false,
        limit: None,
    };
    let mut line = serde_json::to_vec(&request).unwrap();
    line.push(b'\n');
    write.write_all(&line).await.unwrap();
    let reply = BufReader::new(read).lines().next_line().await.unwrap();
    assert!(reply.unwrap().contains("hello"));
    drop(write);

    assert_eq!(bob.recv_texts().await, ["hello"]);
}
