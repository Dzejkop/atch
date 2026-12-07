//! Envelopes between in-memory accounts: no network, no database.

use std::collections::HashMap;

use super::*;
use crate::ids::{MemberId, RoomId};
use crate::node::NodeKey;
use crate::wire::Envelope;

const ROOM: RoomId = RoomId::from_bytes([7; 32]);

/// One identity with its sessions (in [`ROOM`]) per peer.
struct Party {
    id: MemberId,
    key: NodeKey,
    account: Account,
    sessions: HashMap<MemberId, Sessions>,
}

impl Party {
    fn new() -> Self {
        let secret = AccountSecret::generate().unwrap();
        let key = NodeKey::generate();
        Self {
            id: key.id(),
            account: Account::load(&secret, &key).unwrap(),
            key,
            sessions: HashMap::new(),
        }
    }

    fn seal(&mut self, to: &[&Party], body: Option<&str>) -> Envelope {
        let mut recipients: Vec<Recipient> = to
            .iter()
            .map(|peer| Recipient {
                member: peer.id,
                keys: peer.account.keys(),
                sessions: self.sessions.remove(&peer.id).unwrap_or_default(),
            })
            .collect();
        let id = random::<32>().unwrap();
        let (envelope, skipped) = self
            .account
            .seal(
                ROOM,
                self.id,
                0,
                id,
                body.map(str::as_bytes),
                &mut recipients,
            )
            .unwrap();
        assert!(skipped.is_empty());
        for recipient in recipients {
            self.sessions.insert(recipient.member, recipient.sessions);
        }
        envelope
    }

    fn open(&mut self, from: &Party, envelope: &Envelope) -> Opened {
        self.open_in(ROOM, from, envelope)
    }

    fn open_in(&mut self, room: RoomId, from: &Party, envelope: &Envelope) -> Opened {
        let sessions = self.sessions.entry(from.id).or_default();
        self.account.open(
            room,
            from.id,
            &from.account.keys(),
            self.id,
            envelope,
            sessions,
        )
    }

    fn sessions_with(&self, peer: &Party) -> usize {
        self.sessions.get(&peer.id).map_or(0, Sessions::len)
    }
}

fn body(text: &str) -> Opened {
    Opened::Body(text.as_bytes().to_vec())
}

#[test]
fn round_trip_to_several_recipients_and_back() {
    let (mut a, mut b, mut c) = (Party::new(), Party::new(), Party::new());
    let envelope = a.seal(&[&b, &c], Some("hello"));
    assert_eq!(b.open(&a, &envelope), body("hello"));
    assert_eq!(c.open(&a, &envelope), body("hello"));

    // The reply uses the session b now holds; afterwards both sides are fully established.
    let reply = b.seal(&[&a], Some("hi a"));
    assert_eq!(a.open(&b, &reply), body("hi a"));
    let again = a.seal(&[&b], Some("again"));
    assert_eq!(
        again.recipients[0].kind, 1,
        "a normal (not pre-key) message"
    );
    assert_eq!(b.open(&a, &again), body("again"));
    assert_eq!((a.sessions_with(&b), b.sessions_with(&a)), (1, 1));
}

#[test]
fn both_sides_initiating_at_once_converge() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let from_a = a.seal(&[&b], Some("a first"));
    let from_b = b.seal(&[&a], Some("b first"));
    assert_eq!(a.open(&b, &from_b), body("b first"));
    assert_eq!(b.open(&a, &from_a), body("a first"));
    assert_eq!((a.sessions_with(&b), b.sessions_with(&a)), (2, 2));

    for round in 0..3 {
        let text = format!("a {round}");
        let envelope = a.seal(&[&b], Some(&text));
        assert_eq!(b.open(&a, &envelope), body(&text));
        let text = format!("b {round}");
        let envelope = b.seal(&[&a], Some(&text));
        assert_eq!(a.open(&b, &envelope), body(&text));
    }
    assert_eq!(
        (a.sessions_with(&b), b.sessions_with(&a)),
        (2, 2),
        "no new sessions"
    );
}

#[test]
fn out_of_order_messages_within_the_window_decrypt() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let first = a.seal(&[&b], Some("1"));
    assert_eq!(b.open(&a, &first), body("1"));
    let reply = b.seal(&[&a], Some("ok"));
    assert_eq!(a.open(&b, &reply), body("ok"));

    let later: Vec<_> = (2..=5)
        .map(|i| a.seal(&[&b], Some(&i.to_string())))
        .collect();
    for i in [3, 1, 0, 2] {
        assert_eq!(b.open(&a, &later[i]), body(&(i + 2).to_string()));
    }
    assert!(
        matches!(b.open(&a, &later[1]), Opened::Undecryptable(_)),
        "a message key is used only once"
    );
}

#[test]
fn only_recipients_can_open() {
    let (mut a, mut b, mut c) = (Party::new(), Party::new(), Party::new());
    let envelope = a.seal(&[&b], Some("for b"));
    assert_eq!(c.open(&a, &envelope), Opened::NotForUs);

    // c claims b's entry: it is not encrypted for c's keys.
    let mut stolen = envelope.clone();
    stolen.recipients[0].member = serde_bytes::ByteArray::new(*c.id.as_bytes());
    assert!(matches!(c.open(&a, &stolen), Opened::Undecryptable(_)));
    assert_eq!(c.sessions_with(&a), 0, "a failed attempt keeps no session");
    assert_eq!(b.open(&a, &envelope), body("for b"));
}

#[test]
fn bodies_are_bound_to_room_author_and_id() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let envelope = a.seal(&[&b], Some("bound"));
    let mut moved = envelope.clone();
    moved.id = serde_bytes::ByteArray::new([0; 32]);

    // The key decrypts (and is used up) every time, so each attempt starts from b's pristine
    // state: the pre-key message starts the session afresh.
    let other_room = RoomId::from_bytes([8; 32]);
    let pristine = |b: &mut Party| b.sessions.clear();
    assert_eq!(b.open_in(other_room, &a, &envelope), Opened::Tampered);
    pristine(&mut b);
    assert_eq!(b.open(&a, &moved), Opened::Tampered);
    pristine(&mut b);
    let mut flipped = envelope.clone();
    if let Some(sealed) = &mut flipped.body {
        sealed.ciphertext[0] ^= 1;
    }
    assert_eq!(b.open(&a, &flipped), Opened::Tampered);
    pristine(&mut b);
    assert_eq!(b.open(&a, &envelope), body("bound"));
}

/// The content key is wrapped for one envelope: the same Olm message in an envelope of another
/// room or with another id, or with a body added to a nudge (or taken from a message), opens
/// nothing, also when there is no body whose associated data would catch it.
#[test]
fn wraps_are_bound_to_their_envelope() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let nudge = a.seal(&[&b], None);
    let message = a.seal(&[&b], Some("x"));
    let other_room = RoomId::from_bytes([8; 32]);
    let mut moved = nudge.clone();
    moved.id = serde_bytes::ByteArray::new([0; 32]);
    let mut with_body = nudge.clone();
    with_body.body = message.body.clone();
    let mut without_body = message.clone();
    without_body.body = None;

    // As in `bodies_are_bound_to_room_author_and_id`, every attempt starts from b's pristine
    // state (the daemon does not keep sessions a tampered envelope changed).
    assert_eq!(b.open_in(other_room, &a, &nudge), Opened::Tampered);
    b.sessions.clear();
    assert_eq!(b.open(&a, &moved), Opened::Tampered);
    b.sessions.clear();
    assert_eq!(b.open(&a, &with_body), Opened::Tampered);
    b.sessions.clear();
    assert_eq!(b.open(&a, &nudge), Opened::Nudge);
    assert_eq!(b.open(&a, &without_body), Opened::Tampered);
    b.sessions.clear();
    assert_eq!(b.open(&a, &nudge), Opened::Nudge);
    assert_eq!(b.open(&a, &message), body("x"));
}

#[test]
fn sessions_survive_pickling() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let first = a.seal(&[&b], Some("before"));
    assert_eq!(b.open(&a, &first), body("before"));

    // Both sides "restart": the account from its secret, sessions from their pickles.
    for party in [&mut a, &mut b] {
        let pickled: HashMap<_, _> = party
            .sessions
            .iter()
            .map(|(peer, sessions)| (*peer, party.account.pickle_sessions(sessions)))
            .collect();
        party.sessions = pickled
            .into_iter()
            .map(|(peer, pickles)| (peer, party.account.load_sessions(&pickles).unwrap()))
            .collect();
    }
    let reply = b.seal(&[&a], Some("after"));
    assert_eq!(a.open(&b, &reply), body("after"));
    let next = a.seal(&[&b], Some("next"));
    assert_eq!(b.open(&a, &next), body("next"));

    let secret = AccountSecret::generate().unwrap();
    let json = serde_json::to_string(&secret).unwrap();
    let restored: AccountSecret = serde_json::from_str(&json).unwrap();
    assert_eq!(
        Account::load(&restored, &a.key).unwrap().keys(),
        Account::load(&secret, &a.key).unwrap().keys()
    );
    assert!(account_load_rejects_a_wrong_key(&secret, &a.key));
}

fn account_load_rejects_a_wrong_key(secret: &AccountSecret, key: &NodeKey) -> bool {
    let mut json: serde_json::Value = serde_json::to_value(secret).unwrap();
    json["pickle_key"] = serde_json::to_value(serde_bytes::ByteArray::new([0u8; 32])).unwrap();
    let wrong: AccountSecret = serde_json::from_value(json).unwrap();
    Account::load(&wrong, key).is_err()
}

#[test]
fn a_wedged_session_recovers_with_a_nudge() {
    let (mut a, mut b) = (Party::new(), Party::new());
    let first = a.seal(&[&b], Some("1"));
    assert_eq!(b.open(&a, &first), body("1"));
    let reply = b.seal(&[&a], Some("2"));
    assert_eq!(a.open(&b, &reply), body("2"));

    // b loses its session state (say, a restored backup); a keeps sending normal messages.
    b.sessions.clear();
    let lost = a.seal(&[&b], Some("lost"));
    assert!(matches!(b.open(&a, &lost), Opened::Undecryptable(_)));

    // b starts a fresh session and nudges a with it; a switches over.
    let mut sessions = b.sessions.remove(&a.id).unwrap_or_default();
    b.account
        .restart(a.id, &a.account.keys(), &mut sessions)
        .unwrap();
    b.sessions.insert(a.id, sessions);
    let nudge = b.seal(&[&a], None);
    assert_eq!(a.open(&b, &nudge), Opened::Nudge);
    let recovered = a.seal(&[&b], Some("recovered"));
    assert_eq!(b.open(&a, &recovered), body("recovered"));
    assert_eq!(a.sessions_with(&b), 2);
}

#[test]
fn unusable_recipient_keys_are_skipped() {
    let (a, b) = (Party::new(), Party::new());
    let mut recipients = vec![
        Recipient {
            member: MemberId::from_bytes([9; 32]),
            keys: crate::wire::MemberKeys {
                identity: serde_bytes::ByteArray::new([0; 32]),
                fallback: serde_bytes::ByteArray::new([0; 32]),
                signature: serde_bytes::ByteArray::new([0; 64]),
            },
            sessions: Sessions::new(),
        },
        Recipient {
            member: b.id,
            keys: b.account.keys(),
            sessions: Sessions::new(),
        },
    ];
    let (envelope, skipped) = a
        .account
        .seal(ROOM, a.id, 0, [1; 32], Some(b"x"), &mut recipients)
        .unwrap();
    assert_eq!(skipped, [MemberId::from_bytes([9; 32])]);
    assert_eq!(envelope.recipients.len(), 1);
}

/// Sessions are only started with keys their member signed: an owner substituting its own keys
/// for a member's gets nothing sealed for them, and a pre-key message claimed to come from keys
/// the author did not sign is not opened.
#[test]
fn sessions_need_keys_signed_by_their_member() {
    let (mut a, b, mut owner) = (Party::new(), Party::new(), Party::new());
    let mut substituted = vec![Recipient {
        member: b.id,
        keys: owner.account.keys(),
        sessions: Sessions::new(),
    }];
    let (envelope, skipped) = a
        .account
        .seal(ROOM, a.id, 0, [1; 32], Some(b"x"), &mut substituted)
        .unwrap();
    assert_eq!(skipped, [b.id]);
    assert!(envelope.recipients.is_empty());

    let envelope = a.seal(&[&owner], Some("for the owner"));
    let sessions = owner.sessions.entry(a.id).or_default();
    let opened = owner
        .account
        .open(ROOM, a.id, &b.account.keys(), owner.id, &envelope, sessions);
    assert!(matches!(opened, Opened::Undecryptable(_)), "{opened:?}");
    assert_eq!(owner.open(&a, &envelope), body("for the owner"));
}
