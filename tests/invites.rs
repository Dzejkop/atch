//! Admission is bound to a specific invite: knocks on its secret topic, counted per member.

mod common;

use std::time::Duration;

use common::{Peer, network};

/// A code that expired is worthless, even while a fresh invite (meant for someone else) for
/// the same room has uses left: the old holder is listed as pending and the fresh invite still
/// admits its intended joiner.
#[tokio::test(flavor = "multi_thread")]
async fn expired_code_neither_admits_nor_spends_a_fresh_invite() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let carol = Peer::new(&net, "carol").await;
    let dave = Peer::new(&net, "dave").await;
    alice.create_room("ops").await;
    let old = alice.invite("ops", &["--ttl", "1s"]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let fresh = alice.invite("ops", &["--uses", "1"]).await;

    let err = carol
        .fails(&["room", "join", &old, "--timeout", "5s"], 3)
        .await;
    assert_eq!(err["error"]["kind"], "timeout");
    // Carol's key bundle did reach alice: before invites were bound to a secret, this was
    // enough to spend the fresh invite on her.
    let carol_id = carol.id().await;
    alice.wait_listed("pending", "ops", &carol_id).await;

    let room = dave.join(&fresh).await;
    assert_eq!(room["state"], "joined");
    alice.wait_listed("members", "ops", &dave.id().await).await;
    let members = alice.member_ids("members", "ops").await;
    assert_eq!(members.len(), 2, "alice and dave");
    assert!(!members.contains(&carol_id));
    assert_eq!(carol.room_state("ops").await, "joining");
}

/// `--uses 1` admits exactly one of two joiners presenting the same code at once.
#[tokio::test(flavor = "multi_thread")]
async fn single_use_invite_admits_exactly_one_of_two_joiners() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    alice.create_room("ops").await;
    let code = alice.invite("ops", &["--uses", "1"]).await;

    let join = ["room", "join", code.as_str(), "--timeout", "25s"];
    let (b, c) = tokio::join!(bob.run(&join), carol.run(&join));
    let codes = [b.status.code(), c.status.code()];
    assert!(
        codes == [Some(0), Some(3)] || codes == [Some(3), Some(0)],
        "exactly one joiner admitted, the other timed out: {codes:?}"
    );
    let winner = if codes[0] == Some(0) { &bob } else { &carol };
    alice
        .wait_listed("members", "ops", &winner.id().await)
        .await;
    assert_eq!(alice.member_ids("members", "ops").await.len(), 2);
}

/// The inviter's daemon re-listens on live invites after a restart: a joiner that knocked
/// while it was down is admitted once it is back.
#[tokio::test(flavor = "multi_thread")]
async fn joiner_is_admitted_across_an_inviter_restart() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let code = alice.create_room("ops").await;
    alice.stop().await;

    let (room, ()) = tokio::join!(bob.join(&code), async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        alice.start().await;
    });
    assert_eq!(room["state"], "joined");
    alice.send("ops", "welcome").await;
    assert!(
        bob.recv_until(&["welcome"])
            .await
            .contains(&"welcome".to_owned())
    );
}

/// Knocking again with a code (here: after leaving and rejoining, across an inviter restart)
/// does not use the invite up a second time. (Whether the second knock reaches the inviter
/// before the rejoin completes is up to timing; that a delivered or replayed knock never counts
/// twice is pinned down in `store::invites`.)
#[tokio::test(flavor = "multi_thread")]
async fn rejoining_with_a_code_keeps_its_remaining_use() {
    let net = network();
    let alice = Peer::new(&net, "alice").await;
    let bob = Peer::new(&net, "bob").await;
    let carol = Peer::new(&net, "carol").await;
    alice.create_room("ops").await;
    let code = alice.invite("ops", &["--uses", "2"]).await;

    bob.join(&code).await;
    bob.ok(&["room", "leave", "ops"]).await;
    alice.stop().await;
    alice.start().await;
    assert_eq!(bob.join(&code).await["state"], "joined");

    // One use is left for carol.
    assert_eq!(carol.join(&code).await["state"], "joined");
    alice.wait_listed("members", "ops", &carol.id().await).await;
    assert_eq!(alice.member_ids("members", "ops").await.len(), 3);
}
