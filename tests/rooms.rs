//! End-to-end tests with real daemons: invites, messaging, restarts, catch-up and removal.
//!
//! Run with `--nocapture` to see `TIMING` lines.

mod common;

use std::time::Instant;

use atch::model::Event;
use common::{NET_TIMEOUT, Peer, network, texts, timed, wait_event};

#[tokio::test(flavor = "multi_thread")]
async fn invite_join_send_recv() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;

    let created = alice.ok(&["room", "create", "ops"]).await;
    assert_eq!(created["room"]["name"], "ops");
    assert_eq!(created["room"]["access"], "owner");
    let code = created["invite"]["code"].as_str().unwrap();
    assert!(code.starts_with("atch1"));

    let started = Instant::now();
    let room = bob.join(code).await;
    timed("join until admitted", started);
    assert_eq!(room["name"], "ops");
    assert_eq!(room["state"], "joined");
    assert_eq!(room["access"], "member");

    // Nothing unread yet: --no-wait returns an empty list, a bounded wait times out (exit 3).
    assert_eq!(bob.ok(&["recv", "--no-wait"]).await, serde_json::json!([]));
    let err = bob.fails(&["recv", "--timeout", "200ms"], 3).await;
    assert_eq!(err["error"]["kind"], "timeout");

    let started = Instant::now();
    alice.send("ops", "hello bob").await;
    let messages = bob
        .ok(&["recv", "--timeout", &format!("{}s", NET_TIMEOUT.as_secs())])
        .await;
    timed("send -> recv", started);
    let message = &messages[0];
    assert_eq!(message["text"], "hello bob");
    assert_eq!(message["room"]["name"], "ops");
    assert_eq!(message["author"]["name"], "alice");
    assert_eq!(message["author"]["id"].as_str().unwrap(), alice.id().await);
    assert_eq!(message["mine"], false);

    // Reading advanced the cursor; peek does not.
    assert_eq!(bob.ok(&["recv", "--no-wait"]).await, serde_json::json!([]));
    let output = bob.run_with_stdin(&["send", "ops"], b"from stdin\n").await;
    assert!(output.status.success());
    assert_eq!(alice.recv_until(&["from stdin"]).await, ["from stdin"]);
    alice.send("ops", "peek me").await;
    let peeked = loop {
        let peeked = bob.ok(&["recv", "--peek", "--timeout", "60s"]).await;
        if texts(&peeked).contains(&"peek me".to_owned()) {
            break peeked;
        }
    };
    assert_eq!(texts(&peeked), ["peek me"]);
    assert_eq!(texts(&bob.ok(&["recv", "--no-wait"]).await), ["peek me"]);

    // History contains both sides, in order; own messages are marked.
    let history = alice.ok(&["msg", "list", "ops"]).await;
    assert_eq!(texts(&history), ["hello bob", "from stdin", "peek me"]);
    assert_eq!(history[0]["mine"], true);

    // Members know each other's names; targets resolve by name or id prefix.
    let members = alice.ok(&["room", "members", "ops"]).await;
    let names: Vec<_> = members
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["name"].as_str().unwrap_or("?").to_owned())
        .collect();
    assert!(names.contains(&"alice".to_owned()) && names.contains(&"bob".to_owned()));
    let room_id = room["id"].as_str().unwrap();
    alice.send(&room_id[..8], "by id prefix").await;

    // Error exit codes.
    alice.fails(&["send", "nope", "x"], 4).await;
    alice.fails(&["room", "join", "atch1garbage"], 2).await;
    bob.fails(&["room", "invite", "ops"], 5).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn uninitialised_home_is_reported() {
    let dir = tempfile::Builder::new().prefix("atch").tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_atch"))
        .arg("--home")
        .arg(dir.path())
        .args(["--json", "room", "list"])
        .env("ATCH_RELAY", "none")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(7));
}

/// Membership and Olm sessions survive restarts of both daemons in mid-conversation (both
/// ratchets have advanced).
#[tokio::test(flavor = "multi_thread")]
async fn state_survives_restart() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    alice.send("ops", "before restart").await;
    assert_eq!(bob.recv_texts().await, ["before restart"]);
    bob.send("ops", "bob before restart").await;
    assert_eq!(alice.recv_texts().await, ["bob before restart"]);

    alice.stop().await;
    bob.stop().await;
    let started = Instant::now();
    alice.start().await;
    bob.start().await;

    assert_eq!(bob.room_state("ops").await, "joined");
    alice.send("ops", "after restart").await;
    bob.send("ops", "bob after restart").await;
    assert_eq!(bob.recv_texts().await, ["after restart"]);
    assert_eq!(alice.recv_texts().await, ["bob after restart"]);
    timed("restart both -> messages flow again", started);

    // Nothing was replayed as unread.
    assert_eq!(bob.ok(&["recv", "--no-wait"]).await, serde_json::json!([]));
    assert_eq!(texts(&bob.ok(&["msg", "list", "ops"]).await).len(), 4);
}

/// A member that was offline receives what was sent meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn offline_member_catches_up() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;

    bob.stop().await;
    for text in ["one", "two", "three"] {
        alice.send("ops", text).await;
    }
    let started = Instant::now();
    bob.start().await;
    let got = bob.recv_until(&["one", "two", "three"]).await;
    timed("restart -> 3 missed messages received", started);
    assert_eq!(got, ["one", "two", "three"]);
}

/// C catches up on A's message from B while A is offline.
#[tokio::test(flavor = "multi_thread")]
async fn catch_up_via_another_member() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    let code = alice.ok(&["room", "invite", "ops"]).await["code"]
        .as_str()
        .unwrap()
        .to_owned();
    carol.join(&code).await;

    carol.stop().await;
    alice.send("ops", "relayed by bob").await;
    assert_eq!(bob.recv_texts().await, ["relayed by bob"]);
    alice.stop().await;

    let started = Instant::now();
    carol.start().await;
    let got = carol.recv_until(&["relayed by bob"]).await;
    timed("C restart -> A's message via B", started);
    assert!(got.contains(&"relayed by bob".to_owned()));
}

/// A removed member learns it was ejected and cannot read later messages.
#[tokio::test(flavor = "multi_thread")]
async fn removed_member_cannot_read() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.ok(&["room", "create", "ops"]).await["invite"]["code"]
        .as_str()
        .unwrap()
        .to_owned();
    bob.join(&code).await;
    let code = alice.ok(&["room", "invite", "ops"]).await["code"]
        .as_str()
        .unwrap()
        .to_owned();
    carol.join(&code).await;
    alice.send("ops", "everyone").await;
    assert_eq!(carol.recv_texts().await, ["everyone"]);

    let mut carol_events = carol.client().subscribe().await.unwrap();
    let started = Instant::now();
    // By id: carol's name announcement may still be on its way to alice.
    alice
        .ok(&["room", "remove", "ops", &carol.id().await])
        .await;
    wait_event(&mut carol_events, |e| {
        matches!(e, Event::RoomEjected { .. })
    })
    .await;
    timed("remove -> removed member sees ejection", started);
    assert_eq!(carol.room_state("ops").await, "ejected");

    alice.send("ops", "secret after removal").await;
    assert!(
        bob.recv_until(&["secret after removal"])
            .await
            .contains(&"secret after removal".to_owned())
    );
    carol.fails(&["recv", "--timeout", "3s"], 3).await;
    carol.fails(&["send", "ops", "let me in"], 5).await;
    let history = texts(&carol.ok(&["msg", "list", "ops"]).await);
    assert!(!history.contains(&"secret after removal".to_owned()));

    let members = alice.ok(&["room", "members", "ops"]).await;
    assert_eq!(members.as_array().unwrap().len(), 2);
}

/// Removal while the member is offline: on catch-up it learns it was removed (the owner's
/// `Remove` precedes the later message in the owner's log) and cannot read what followed.
#[tokio::test(flavor = "multi_thread")]
async fn member_removed_while_offline_learns_it_and_cannot_read() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    carol.join(&alice.invite("ops", &[]).await).await;
    // By id: carol's name announcement may not have reached alice before she went offline.
    let carol_id = carol.id().await;

    carol.stop().await;
    alice.ok(&["room", "remove", "ops", &carol_id]).await;
    alice.send("ops", "secret after removal").await;
    assert!(
        bob.recv_until(&["secret after removal"])
            .await
            .contains(&"secret after removal".to_owned())
    );
    // Alice is gone too: carol catches up from bob alone.
    alice.stop().await;
    let started = Instant::now();
    carol.start().await;
    carol.wait_room_state("ops", "ejected").await;
    timed("offline-removed member learns of its removal", started);
    let history = texts(&carol.ok(&["msg", "list", "ops"]).await);
    assert!(!history.contains(&"secret after removal".to_owned()));
    carol.fails(&["send", "ops", "let me in"], 5).await;
}

/// A new member reads only what was sent after it was added.
#[tokio::test(flavor = "multi_thread")]
async fn new_member_reads_only_messages_after_joining() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    alice.send("ops", "before carol").await;
    bob.send("ops", "bob before carol").await;
    assert!(
        alice
            .recv_until(&["bob before carol"])
            .await
            .contains(&"bob before carol".to_owned())
    );

    carol.join(&alice.invite("ops", &[]).await).await;
    alice.send("ops", "after carol").await;
    bob.send("ops", "bob after carol").await;
    let got = carol.recv_until(&["after carol", "bob after carol"]).await;
    assert!(!got.contains(&"before carol".to_owned()), "{got:?}");
    let history = texts(&carol.ok(&["msg", "list", "ops"]).await);
    assert!(!history.contains(&"before carol".to_owned()), "{history:?}");
    assert!(
        !history.contains(&"bob before carol".to_owned()),
        "{history:?}"
    );
}

/// `room leave` publishes a `Leave`: the others drop the member, which can come back with a
/// code (without spending another use).
#[tokio::test(flavor = "multi_thread")]
async fn leaving_removes_us_from_the_room() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await; // single use
    bob.join(&code).await;
    let bob_id = bob.id().await;
    alice.wait_listed("members", "ops", &bob_id).await;

    let left = bob.ok(&["room", "leave", "ops"]).await;
    assert_eq!(left["state"], "left");
    let deadline = Instant::now() + NET_TIMEOUT;
    while alice.member_ids("members", "ops").await.contains(&bob_id) {
        assert!(Instant::now() < deadline, "alice never saw bob leave");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    alice.send("ops", "bob is gone").await;

    assert_eq!(bob.join(&code).await["state"], "joined");
    alice.send("ops", "bob is back").await;
    let got = bob.recv_until(&["bob is back"]).await;
    assert!(!got.contains(&"bob is gone".to_owned()), "{got:?}");
}

/// Sanity check on latency: a burst of messages each way, measured end to end.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn measure_message_latency() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    for round in 0..10 {
        let text = format!("ping {round}");
        let started = Instant::now();
        alice.send("ops", &text).await;
        bob.recv_until(&[text.as_str()]).await;
        timed("send -> recv", started);
    }
}

/// Send latency must not grow with room history (it did with p2panda spaces: linearly).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn send_latency_does_not_grow_with_history() {
    const MESSAGES: usize = 1500;
    const WINDOW: usize = 150;
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;

    let client = alice.client();
    let body = "x".repeat(1024);
    let mut took = Vec::with_capacity(MESSAGES);
    for _ in 0..MESSAGES {
        let started = Instant::now();
        client.send("ops", Some(body.clone()), None).await.unwrap();
        took.push(started.elapsed());
    }
    let median = |window: &[std::time::Duration]| {
        let mut sorted = window.to_vec();
        sorted.sort();
        sorted[sorted.len() / 2]
    };
    let first = median(&took[..WINDOW]);
    let last = median(&took[MESSAGES - WINDOW..]);
    eprintln!("median send: first {WINDOW}: {first:?}, last {WINDOW} of {MESSAGES}: {last:?}");
    assert!(last < first * 2, "send got slower: {first:?} -> {last:?}");
}

/// Join requests beyond an invite's uses wait in `room pending` until admitted manually.
#[tokio::test(flavor = "multi_thread")]
async fn pending_join_requests_need_manual_admit() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    let code = alice.create_room("ops").await; // single use
    bob.join(&code).await;

    let mut alice_events = alice.client().subscribe().await.unwrap();
    let err = carol
        .fails(&["room", "join", &code, "--timeout", "1s"], 3)
        .await;
    assert_eq!(err["error"]["kind"], "timeout");
    let carol_id = carol.id().await;
    wait_event(
        &mut alice_events,
        |e| matches!(e, Event::JoinRequest { member, .. } if member.to_hex() == carol_id),
    )
    .await;
    let pending = alice.ok(&["room", "pending", "ops"]).await;
    assert_eq!(pending[0]["id"].as_str().unwrap(), carol_id);
    assert_eq!(carol.room_state("ops").await, "joining");

    let mut carol_events = carol.client().subscribe().await.unwrap();
    alice.ok(&["room", "admit", "ops", &carol_id[..10]]).await;
    wait_event(&mut carol_events, |e| matches!(e, Event::RoomJoined { .. })).await;
    assert_eq!(carol.room_state("ops").await, "joined");
    alice.send("ops", "welcome carol").await;
    assert!(
        carol
            .recv_until(&["welcome carol"])
            .await
            .contains(&"welcome carol".to_owned())
    );
}

/// A removed member can come back: joining with a new code knocks, the owner sees a join
/// request (removed members are never re-admitted automatically) and admits it by hand.
#[tokio::test(flavor = "multi_thread")]
async fn ejected_member_rejoins_after_manual_admit() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    bob.join(&code).await;
    let bob_id = bob.id().await;

    let mut bob_events = bob.client().subscribe().await.unwrap();
    alice.ok(&["room", "remove", "ops", &bob_id]).await;
    wait_event(&mut bob_events, |e| matches!(e, Event::RoomEjected { .. })).await;
    assert_eq!(bob.room_state("ops").await, "ejected");

    let fresh = alice.invite("ops", &[]).await;
    let mut alice_events = alice.client().subscribe().await.unwrap();
    let (joined, ()) = tokio::join!(bob.join(&fresh), async {
        wait_event(
            &mut alice_events,
            |e| matches!(e, Event::JoinRequest { member, .. } if member.to_hex() == bob_id),
        )
        .await;
        alice.ok(&["room", "admit", "ops", &bob_id]).await;
    });
    assert_eq!(joined["state"], "joined");
    alice.send("ops", "welcome back").await;
    assert!(
        bob.recv_until(&["welcome back"])
            .await
            .contains(&"welcome back".to_owned())
    );
}

/// Two `room join`s with the same code at once (e.g. an agent retrying) both end up joined.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_joins_of_one_code_both_succeed() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    let (first, second) = tokio::join!(bob.join(&code), bob.join(&code));
    assert_eq!(first["state"], "joined");
    assert_eq!(second["state"], "joined");
    alice.send("ops", "hi").await;
    assert_eq!(bob.recv_until(&["hi"]).await, ["hi"]);
}

/// Several commands starting the daemon at once all get through: one starts it, the others
/// wait for it instead of failing.
#[tokio::test(flavor = "multi_thread")]
async fn parallel_commands_share_one_auto_started_daemon() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    alice.stop().await;
    let outputs = futures::future::join_all((0..6).map(|_| alice.run(&["room", "list"]))).await;
    for output in outputs {
        assert!(
            output.status.success(),
            "{:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
