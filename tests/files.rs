//! Files: offers in the room, content streamed from the sender's own file to the receiver's
//! chosen destination by `file save`, nothing stored under either data dir.

mod common;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use common::{NET_TIMEOUT, Peer, network, timed};
use serde_json::Value;
use tempfile::TempDir;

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

/// Writes `data` to `name` in `dir` (outside any data dir) and sends it to `room`; returns the
/// message and the file's path.
async fn send_file(
    peer: &Peer,
    room: &str,
    dir: &TempDir,
    name: &str,
    data: &[u8],
    caption: &str,
) -> (Value, PathBuf) {
    let path = dir.path().join(name);
    std::fs::write(&path, data).unwrap();
    let sent = peer
        .ok(&["send", room, caption, "--file", path.to_str().unwrap()])
        .await;
    (sent, path)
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

/// Saves message `id`'s file to `dest`; returns the saved content.
async fn save(peer: &Peer, id: &str, dest: &Path) -> Vec<u8> {
    let saved = peer.ok(&["file", "save", id, dest.to_str().unwrap()]).await;
    std::fs::read(saved["path"].as_str().unwrap()).unwrap()
}

/// Pieces of `data` from its start, middle and end: whatever stored any part of it shows.
fn markers(data: &[u8]) -> [&[u8]; 3] {
    let middle = data.len() / 2;
    [
        &data[..64],
        &data[middle..middle + 64],
        &data[data.len() - 64..],
    ]
}

/// Whether any file under `dir` contains any of `needles`.
fn contains_any(dir: &Path, needles: &[&[u8]]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            return contains_any(&path, needles);
        }
        let data = std::fs::read(&path).unwrap_or_default();
        needles
            .iter()
            .any(|needle| data.windows(needle.len()).any(|w| w == *needle))
    })
}

fn is_empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().next().is_none()
}

/// Members save a small and a multi-MiB file straight from the sender to where they say; no
/// data dir holds any of the content and the receivers have no blob store. The sender cannot
/// "save" its own file, and saving never overwrites or follows a symlink.
#[tokio::test(flavor = "multi_thread")]
async fn members_save_a_file_straight_from_the_sender() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    carol.join(&alice.invite("files", &[]).await).await;
    let (sources, dests) = (TempDir::new().unwrap(), TempDir::new().unwrap());

    let mut ids = Vec::new();
    for (len, name) in [(600 * 1024, "report.bin"), (5 * 1024 * 1024, "dump.bin")] {
        let data = content(len);
        let started = Instant::now();
        let (sent, _) = send_file(&alice, "files", &sources, name, &data, "numbers").await;
        timed(&format!("send {len} bytes"), started);
        assert_eq!(sent["file"], serde_json::json!({"name": name, "size": len}));
        assert_eq!(sent["text"], "numbers");
        let id = sent["id"].as_str().unwrap();
        ids.push(id.to_owned());

        for peer in [&bob, &carol] {
            let message = recv_file(peer).await;
            assert_eq!(message["id"], id);
            assert_eq!(message["file"], sent["file"]);
            // Into a directory, under the offered name; and to an explicit file path.
            let dir = dests.path().join(format!("{}-{len}", peer.name));
            std::fs::create_dir(&dir).unwrap();
            let saving = Instant::now();
            assert!(save(peer, &id[..12], &dir).await == data);
            timed(&format!("file save {len} bytes"), saving);
            assert!(dir.join(name).exists());
            assert!(save(peer, id, &dir.join("copy")).await == data);
        }

        let err = alice
            .fails(&["file", "save", id, dests.path().to_str().unwrap()], 2)
            .await;
        let text = err["error"]["message"].as_str().unwrap();
        assert!(text.contains("yourself"), "{text}");

        for peer in [&alice, &bob, &carol] {
            assert!(
                !contains_any(peer.home(), &markers(&data)),
                "{}'s data dir holds file content",
                peer.name
            );
        }
        assert!(!bob.home().join("blobs").exists());
        assert!(!carol.home().join("blobs").exists());
    }

    let id = &ids[0];
    // Never overwrite.
    let taken = dests.path().join("bob-614400");
    bob.fails(&["file", "save", id, taken.to_str().unwrap()], 2)
        .await;
    bob.fails(
        &["file", "save", id, taken.join("copy").to_str().unwrap()],
        2,
    )
    .await;

    // Never write through a symlink planted at the target name, dangling or not.
    let victim = dests.path().join("victim");
    std::fs::write(&victim, b"keep me").unwrap();
    let trap = dests.path().join("trap");
    std::fs::create_dir(&trap).unwrap();
    std::os::unix::fs::symlink(&victim, trap.join("report.bin")).unwrap();
    bob.fails(&["file", "save", id, trap.to_str().unwrap()], 2)
        .await;
    assert_eq!(std::fs::read(&victim).unwrap(), b"keep me");
    let dangling = dests.path().join("dangling");
    std::fs::create_dir(&dangling).unwrap();
    std::os::unix::fs::symlink(dests.path().join("nowhere"), dangling.join("report.bin")).unwrap();
    bob.fails(&["file", "save", id, dangling.to_str().unwrap()], 2)
        .await;
    assert!(!dests.path().join("nowhere").exists());
}

/// The offer arrives without content. While the sender is offline, saving fails clearly
/// (exit 8, within `--timeout`) and writes nothing; once it is back (restarted), saving works.
/// After the sender changed the file, saving fails the same way and leaves nothing behind.
#[tokio::test(flavor = "multi_thread")]
async fn saving_needs_the_sender_online_with_the_file_unchanged() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    let (sources, dests) = (TempDir::new().unwrap(), TempDir::new().unwrap());

    let data = content(300 * 1024);
    let (sent, path) = send_file(&alice, "files", &sources, "notes.bin", &data, "").await;
    let id = sent["id"].as_str().unwrap();
    let message = recv_file(&bob).await;
    assert_eq!(message["id"], id);
    assert_eq!(message["file"]["size"], data.len());

    alice.stop().await;
    let target = dests.path().join("notes.bin");
    let started = Instant::now();
    let err = bob
        .fails(
            &[
                "file",
                "save",
                id,
                target.to_str().unwrap(),
                "--timeout",
                "3s",
            ],
            8,
        )
        .await;
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "within --timeout"
    );
    timed("save with the sender offline fails", started);
    assert_eq!(err["error"]["kind"], "unavailable", "{err}");
    let text = err["error"]["message"].as_str().unwrap();
    assert!(text.contains("online"), "{text}");
    assert!(is_empty(dests.path()), "nothing written");

    alice.start().await;
    let started = Instant::now();
    assert!(save(&bob, id, &target).await == data);
    timed("save once the sender is back", started);

    let mut changed = data.clone();
    changed[200 * 1024] ^= 1;
    std::fs::write(&path, &changed).unwrap();
    let later = dests.path().join("later");
    std::fs::create_dir(&later).unwrap();
    let err = bob
        .fails(&["file", "save", id, later.to_str().unwrap()], 8)
        .await;
    assert_eq!(err["error"]["kind"], "unavailable", "{err}");
    assert!(is_empty(&later), "no partial file");
}

/// Only members get the offer: a removed member never sees it and cannot save it.
#[tokio::test(flavor = "multi_thread")]
async fn removed_members_cannot_see_the_offer() {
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
    let (sources, dests) = (TempDir::new().unwrap(), TempDir::new().unwrap());

    let data = content(200 * 1024);
    let (sent, _) = send_file(
        &alice,
        "files",
        &sources,
        "secret.bin",
        &data,
        "members only",
    )
    .await;
    let id = sent["id"].as_str().unwrap();
    assert_eq!(recv_file(&bob).await["id"], id);

    assert!(listed(&carol, "files", id).await.is_none());
    carol.fails(&["recv", "--timeout", "3s"], 3).await;
    carol
        .fails(&["file", "save", id, dests.path().to_str().unwrap()], 4)
        .await;
    assert!(is_empty(dests.path()));
}

/// 20 MiB end to end (run explicitly with --ignored --nocapture).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn measure_large_file_transfer() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    let (sources, dests) = (TempDir::new().unwrap(), TempDir::new().unwrap());

    let data = content(20 * 1024 * 1024);
    let started = Instant::now();
    let (sent, _) = send_file(&alice, "files", &sources, "big.bin", &data, "").await;
    timed("send 20 MiB (hash + offer)", started);
    let id = sent["id"].as_str().unwrap();
    recv_file(&bob).await;
    timed("send -> 20 MiB offer received", started);
    let saving = Instant::now();
    assert!(save(&bob, id, dests.path()).await == data);
    timed("file save 20 MiB (fetch + verify + write)", saving);
}
