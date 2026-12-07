//! File transfer inside rooms: chunking, integrity, offline catch-up and export.

mod common;

use std::time::Instant;

use common::{NET_TIMEOUT, Peer, network, timed};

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

async fn recv_file(peer: &Peer) -> serde_json::Value {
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

#[tokio::test(flavor = "multi_thread")]
async fn file_transfer_with_offline_receiver() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;

    // 600 KiB: three chunks, the last one partial.
    let data = content(600 * 1024);
    let path = alice.home().join("report.bin");
    std::fs::write(&path, &data).unwrap();

    bob.stop().await;
    let sent = alice
        .ok(&[
            "send",
            "files",
            "quarterly numbers",
            "--file",
            path.to_str().unwrap(),
        ])
        .await;
    assert_eq!(sent["file"]["name"], "report.bin");
    assert_eq!(sent["file"]["size"], data.len());
    assert_eq!(sent["text"], "quarterly numbers");

    let started = Instant::now();
    bob.start().await;
    let message = recv_file(&bob).await;
    timed("restart -> 600 KiB file received", started);
    assert_eq!(message["id"], sent["id"]);
    assert_eq!(message["text"], "quarterly numbers");
    assert_eq!(
        message["file"]["blake3"].as_str().unwrap(),
        blake3::hash(&data).to_hex().as_str()
    );

    let out_dir = bob.home().join("out");
    std::fs::create_dir(&out_dir).unwrap();
    let id = message["id"].as_str().unwrap();
    let saved = bob
        .ok(&[
            "file",
            "save",
            &id[..12],
            "--out",
            out_dir.to_str().unwrap(),
        ])
        .await;
    let saved_path = saved["path"].as_str().unwrap();
    assert!(saved_path.ends_with("out/report.bin"));
    assert_eq!(std::fs::read(saved_path).unwrap(), data);

    // Never overwrite.
    bob.fails(&["file", "save", id, "--out", out_dir.to_str().unwrap()], 2)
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

#[tokio::test(flavor = "multi_thread")]
async fn oversized_files_are_rejected_before_sending() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;
    let path = alice.home().join("big.bin");
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(atch::files::MAX_FILE_SIZE + 1).unwrap();
    let err = alice
        .fails(&["send", "files", "--file", path.to_str().unwrap()], 2)
        .await;
    assert!(err["error"]["message"].as_str().unwrap().contains("limit"));

    // Nothing was stored or published: bob gets alice's next message and nothing before it.
    let history = alice.ok(&["msg", "list", "files"]).await;
    assert_eq!(history.as_array().unwrap().len(), 0, "{history}");
    alice.send("files", "after").await;
    let got = bob.recv_until(&["after"]).await;
    assert_eq!(got, ["after"]);
    let history = bob.ok(&["msg", "list", "files"]).await;
    assert_eq!(history.as_array().unwrap().len(), 1, "{history}");
    let stored = std::fs::read_dir(alice.home().join("files"))
        .map(|dir| dir.count())
        .unwrap_or(0);
    assert_eq!(stored, 0);
}

/// Spike Q7 measurement (slow; run explicitly): largest allowed file end to end.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn measure_max_file_transfer() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("files").await;
    bob.join(&code).await;

    let data = content(atch::files::MAX_FILE_SIZE as usize);
    let path = alice.home().join("max.bin");
    std::fs::write(&path, &data).unwrap();
    let started = Instant::now();
    alice
        .ok(&["send", "files", "--file", path.to_str().unwrap()])
        .await;
    timed("publish max-size file", started);
    let message = recv_file(&bob).await;
    timed("send -> max-size file received", started);
    assert_eq!(message["file"]["size"], data.len());
}
