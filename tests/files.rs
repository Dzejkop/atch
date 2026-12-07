//! Files: offers in the room, content fetched from the sender's blobs endpoint, `file save`.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{NET_TIMEOUT, Peer, network, timed};
use serde_json::Value;

/// Deterministic, incompressible test content.
fn content(len: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(len);
    let mut state = blake3::hash(b"atch-test-file");
    while data.len() < len {
        data.extend_from_slice(state.as_bytes());
        state = blake3::hash(state.as_bytes());
    }
    data.truncate(len);
    data
}

/// Writes `data` to `name` in `peer`'s data dir and sends it to `room`; returns the message.
async fn send_file(peer: &Peer, room: &str, name: &str, data: &[u8], caption: &str) -> Value {
    let path = peer.home().join(name);
    std::fs::write(&path, data).unwrap();
    peer.ok(&["send", room, caption, "--file", path.to_str().unwrap()])
        .await
}

/// Receives until the message with a file arrives.
async fn recv_file(peer: &Peer) -> Value {
    loop {
        let messages = peer
            .ok(&["recv", "--timeout", &format!("{}s", NET_TIMEOUT.as_secs())])
            .await;
        if let Some(file) = messages
            .as_array()
            .unwrap()
            .iter()
            .find(|m| !m["file"].is_null())
        {
            return file.clone();
        }
    }
}

/// The message `id` in `room`'s history.
async fn listed(peer: &Peer, room: &str, id: &str) -> Option<Value> {
    let history = peer.ok(&["msg", "list", room]).await;
    history
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == id)
        .cloned()
}

/// Waits until the file of message `id` has `status`.
async fn wait_file_status(peer: &Peer, room: &str, id: &str, status: &str) {
    let deadline = Instant::now() + NET_TIMEOUT;
    loop {
        let current = listed(peer, room, id)
            .await
            .map(|m| m["file"]["status"].clone());
        if current.as_ref().and_then(Value::as_str) == Some(status) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "file {id} stayed {current:?} for {}, never {status}",
            peer.name
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Saves message `id`'s file into a fresh directory; returns the saved content.
async fn save(peer: &Peer, id: &str, dir: &str) -> Vec<u8> {
    let out = peer.home().join(dir);
    std::fs::create_dir(&out).unwrap();
    let saved = peer
        .ok(&["file", "save", id, "--out", out.to_str().unwrap()])
        .await;
    std::fs::read(saved["path"].as_str().unwrap()).unwrap()
}

/// Whether any file under `dir` contains `needle`.
fn contains_bytes(dir: &Path, needle: &[u8]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            contains_bytes(&path, needle)
        } else {
            std::fs::read(&path)
                .map(|data| data.windows(needle.len()).any(|w| w == needle))
                .unwrap_or(false)
        }
    })
}

/// Two members fetch a small file automatically; everyone, the sender included, can save it,
/// and saving never overwrites or follows a symlink.
#[tokio::test(flavor = "multi_thread")]
async fn members_fetch_and_save_a_file() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    carol.join(&alice.invite("files", &[]).await).await;

    // 600 KiB: several cipher segments, the last one partial.
    let data = content(600 * 1024);
    let started = Instant::now();
    let sent = send_file(&alice, "files", "report.bin", &data, "quarterly numbers").await;
    timed("send 600 KiB file", started);
    assert_eq!(sent["file"]["name"], "report.bin");
    assert_eq!(sent["file"]["size"], data.len());
    assert_eq!(sent["file"]["status"], "ready");
    assert_eq!(sent["text"], "quarterly numbers");
    let id = sent["id"].as_str().unwrap();

    for peer in [&bob, &carol] {
        let message = recv_file(peer).await;
        assert_eq!(message["id"], id);
        assert_eq!(message["text"], "quarterly numbers");
        assert_eq!(message["file"]["name"], "report.bin");
        wait_file_status(peer, "files", id, "ready").await;
        timed("send -> 600 KiB file fetched", started);
        assert_eq!(save(peer, &id[..12], "out").await, data);
    }
    assert_eq!(
        save(&alice, id, "out").await,
        data,
        "the sender saves its own file"
    );

    // Never overwrite.
    let out = bob.home().join("out");
    bob.fails(&["file", "save", id, "--out", out.to_str().unwrap()], 2)
        .await;

    // Never write through a symlink planted at the target name, dangling or not.
    let victim = bob.home().join("victim");
    std::fs::write(&victim, b"keep me").unwrap();
    let trap = bob.home().join("trap");
    std::fs::create_dir(&trap).unwrap();
    std::os::unix::fs::symlink(&victim, trap.join("report.bin")).unwrap();
    bob.fails(&["file", "save", id, "--out", trap.to_str().unwrap()], 2)
        .await;
    assert_eq!(std::fs::read(&victim).unwrap(), b"keep me");
    let dangling = bob.home().join("dangling");
    std::fs::create_dir(&dangling).unwrap();
    std::os::unix::fs::symlink(bob.home().join("nowhere"), dangling.join("report.bin")).unwrap();
    bob.fails(
        &["file", "save", id, "--out", dangling.to_str().unwrap()],
        2,
    )
    .await;
    assert!(!bob.home().join("nowhere").exists());
}

/// The offer is a message like any other: it is delivered (status `offered`) whether or not
/// the content is fetched, here not at all until `file save`, which also works for files
/// above the auto-fetch limit. While the sender is offline, saving fails clearly (exit 8);
/// once it is back, saving succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn offers_arrive_without_content_and_save_needs_the_sender_online() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::with_env(&net, "bob", &[("ATCH_AUTO_FETCH_MAX", "0")]).await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;

    let data = content(100 * 1024);
    let sent = send_file(&alice, "files", "notes.bin", &data, "").await;
    let id = sent["id"].as_str().unwrap();
    let message = recv_file(&bob).await;
    assert_eq!(message["id"], id);
    assert_eq!(message["file"]["status"], "offered");
    assert_eq!(message["file"]["size"], data.len());
    // Not fetched in the background.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let listed = listed(&bob, "files", id).await.unwrap();
    assert_eq!(listed["file"]["status"], "offered");

    alice.stop().await;
    let started = Instant::now();
    let out = bob.home().join("out");
    std::fs::create_dir(&out).unwrap();
    let err = bob
        .fails(
            &[
                "file",
                "save",
                id,
                "--out",
                out.to_str().unwrap(),
                "--timeout",
                "40s",
            ],
            8,
        )
        .await;
    timed("save with the sender offline fails", started);
    assert_eq!(err["error"]["kind"], "unavailable", "{err}");
    let text = err["error"]["message"].as_str().unwrap();
    assert!(text.contains("online"), "{text}");
    assert!(
        std::fs::read_dir(&out).unwrap().next().is_none(),
        "nothing written"
    );
    wait_file_status(&bob, "files", id, "failed").await;

    alice.start().await;
    let started = Instant::now();
    assert_eq!(save(&bob, id, "later").await, data);
    timed("save once the sender is back", started);
    wait_file_status(&bob, "files", id, "ready").await;
}

/// A receiver that was offline gets the offer on restart and fetches it then; once fetched,
/// the content is its own (it survives another restart and needs no sender).
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_receiver_fetches_and_keeps_the_file() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;

    bob.stop().await;
    let data = content(300 * 1024);
    let sent = send_file(&alice, "files", "photo.bin", &data, "while you were out").await;
    let id = sent["id"].as_str().unwrap();

    let started = Instant::now();
    bob.start().await;
    assert_eq!(recv_file(&bob).await["id"], id);
    wait_file_status(&bob, "files", id, "ready").await;
    timed("restart -> offer received and fetched", started);

    alice.stop().await;
    bob.stop().await;
    bob.start().await;
    assert_eq!(save(&bob, id, "out").await, data);
}

/// Only members get the offer: a removed member never sees it and cannot save it, and the
/// sender's blob store holds only ciphertext.
#[tokio::test(flavor = "multi_thread")]
async fn non_members_cannot_read_the_offer() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    carol.join(&alice.invite("files", &[]).await).await;
    alice
        .ok(&["room", "remove", "files", &carol.id().await])
        .await;
    carol.wait_room_state("files", "ejected").await;

    let data = content(200 * 1024);
    let sent = send_file(&alice, "files", "secret.bin", &data, "members only").await;
    let id = sent["id"].as_str().unwrap();
    assert_eq!(recv_file(&bob).await["id"], id);
    wait_file_status(&bob, "files", id, "ready").await;

    assert!(listed(&carol, "files", id).await.is_none());
    carol.fails(&["recv", "--timeout", "3s"], 3).await;
    carol.fails(&["file", "save", id], 4).await;

    // The content at rest (and on the wire) is encrypted.
    let needle = &data[100 * 1024..100 * 1024 + 64];
    assert!(!contains_bytes(&alice.home().join("blobs"), needle));
    assert!(!contains_bytes(&bob.home().join("blobs"), needle));
}

/// 20 MiB end to end (slow in debug builds; run explicitly with --ignored --nocapture).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn measure_large_file_transfer() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;

    let data = content(20 * 1024 * 1024);
    let started = Instant::now();
    let sent = send_file(&alice, "files", "big.bin", &data, "").await;
    timed("send 20 MiB (encrypt + store + offer)", started);
    let id = sent["id"].as_str().unwrap();
    recv_file(&bob).await;
    timed("send -> 20 MiB offer received", started);
    wait_file_status(&bob, "files", id, "ready").await;
    timed("send -> 20 MiB fetched", started);
    let saving = Instant::now();
    assert!(save(&bob, id, "out").await == data);
    timed("save 20 MiB (decrypt + write)", saving);
}
