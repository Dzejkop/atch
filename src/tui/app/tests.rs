//! Reducer tests; the helpers are shared with the view tests.

use super::*;
use crate::ids::MemberId;
use crate::model::{Access, DaemonStatus, RoomRef};
use crate::tui::input::Edit;

pub(crate) fn id_bytes(n: u8) -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes[0] = n;
    bytes[31] = 0xaa;
    bytes
}

pub(crate) fn room(n: u8, name: &str) -> Room {
    Room {
        id: RoomId::from_bytes(id_bytes(n)),
        name: name.into(),
        state: RoomState::Joined,
        access: Some(Access::Manage),
        members: 2,
        unread: 7,
    }
}

pub(crate) fn message(room: &Room, n: u8, mine: bool, text: &str) -> Message {
    Message {
        id: MessageId::from_bytes(id_bytes(n)),
        room: room.to_ref(),
        author: MemberRef {
            id: MemberId::from_bytes(id_bytes(if mine { 1 } else { 2 })),
            name: Some(if mine { "me" } else { "bob" }.into()),
        },
        mine,
        sent_at_ms: 1_700_000_000_000,
        received_at_ms: 1_700_000_000_000,
        text: Some(text.into()),
        file: None,
    }
}

pub(crate) fn status(rooms: Vec<Room>) -> Status {
    Status {
        id: MemberId::from_bytes(id_bytes(1)),
        name: "me".into(),
        home: "/tmp/x".into(),
        daemon: DaemonStatus {
            running: true,
            pid: Some(1),
            version: None,
            network: Some(NetworkStatus {
                relays: Vec::new(),
                mdns: true,
                peers_synced: 1,
                last_sync_ms: None,
            }),
        },
        rooms,
    }
}

/// An app connected with rooms `ops` (focused, history loaded empty) and `dev`.
pub(crate) fn connected() -> (App, Room, Room) {
    let (ops, dev) = (room(10, "ops"), room(11, "dev"));
    let mut app = App::new();
    let effects = app.update(Action::Connected(status(vec![ops.clone(), dev.clone()])));
    assert_eq!(
        effects,
        vec![Effect::LoadHistory {
            room: ops.id,
            before: None
        }]
    );
    app.update(Action::History {
        room: ops.id,
        before: None,
        result: Ok(Vec::new()),
    });
    (app, ops, dev)
}

fn view<'a>(app: &'a App, room: &Room) -> &'a RoomView {
    app.rooms.iter().find(|v| v.room.id == room.id).unwrap()
}

#[test]
fn unfocused_messages_count_as_unread_until_focused() {
    let (mut app, ops, dev) = connected();
    // The daemon's (agent's) unread count is not ours.
    assert_eq!(view(&app, &dev).unread, 0);
    app.update(Action::Event(Event::Message {
        message: message(&dev, 50, false, "hi"),
    }));
    app.update(Action::Event(Event::Message {
        message: message(&dev, 51, true, "my own"),
    }));
    app.update(Action::Event(Event::Message {
        message: message(&ops, 52, false, "focused room"),
    }));
    assert_eq!(view(&app, &dev).unread, 1);
    assert_eq!(view(&app, &ops).unread, 0);
    // Duplicate delivery does not count twice.
    app.update(Action::Event(Event::Message {
        message: message(&dev, 50, false, "hi"),
    }));
    assert_eq!(view(&app, &dev).unread, 1);

    let effects = app.update(Action::NextRoom);
    assert_eq!(app.selected, Some(dev.id));
    assert_eq!(view(&app, &dev).unread, 0);
    assert_eq!(
        effects,
        vec![Effect::LoadHistory {
            room: dev.id,
            before: None
        }]
    );
}

#[test]
fn scrolled_view_stays_put_and_pinned_view_follows() {
    let (mut app, ops, _) = connected();
    for n in 0..20 {
        app.update(Action::Event(Event::Message {
            message: message(&ops, 100 + n, false, "x"),
        }));
    }
    assert_eq!(view(&app, &ops).scroll, 0);
    app.update(Action::ScrollUp);
    assert_eq!(view(&app, &ops).scroll, SCROLL_STEP);
    app.update(Action::Event(Event::Message {
        message: message(&ops, 200, false, "new"),
    }));
    assert_eq!(view(&app, &ops).scroll, SCROLL_STEP + 1);
    app.update(Action::ScrollDown);
    app.update(Action::ScrollDown);
    assert_eq!(view(&app, &ops).scroll, 0);
    app.update(Action::Event(Event::Message {
        message: message(&ops, 201, false, "newer"),
    }));
    assert_eq!(view(&app, &ops).scroll, 0);
    // Sending repins.
    app.update(Action::ScrollUp);
    app.update(Action::Done(Outcome::Sent(message(
        &ops, 202, true, "mine",
    ))));
    assert_eq!(view(&app, &ops).scroll, 0);
}

#[test]
fn paging_merges_without_duplicates() {
    let (mut app, ops, _) = connected();
    // A full first page (so older history may exist), plus one live message that is
    // also in the page.
    let page: Vec<Message> = (0..PAGE_SIZE as u8)
        .map(|n| message(&ops, 100 + n, false, "p"))
        .collect();
    app.update(Action::Event(Event::Message {
        message: page[PAGE_SIZE as usize - 1].clone(),
    }));
    app.update(Action::Event(Event::Message {
        message: message(&ops, 250, false, "live"),
    }));
    app.update(Action::Connected(status(vec![ops.clone()])));
    app.update(Action::Event(Event::Message {
        message: message(&ops, 250, false, "live"),
    }));
    app.update(Action::History {
        room: ops.id,
        before: None,
        result: Ok(page.clone()),
    });
    let v = view(&app, &ops);
    assert_eq!(v.messages.len(), PAGE_SIZE as usize + 1);
    assert_eq!(
        v.messages.last().unwrap().id,
        message(&ops, 250, false, "").id
    );
    assert_eq!(v.history, History::Partial);

    // Scrolling near the top requests the next older page, once.
    let mut requested = Vec::new();
    for _ in 0..30 {
        requested.extend(app.update(Action::ScrollUp));
    }
    assert_eq!(
        requested,
        vec![Effect::LoadHistory {
            room: ops.id,
            before: Some(page[0].id)
        }]
    );
    let scroll = view(&app, &ops).scroll;
    // The older page overlaps the loaded one by two messages.
    let older: Vec<Message> = (0..10)
        .map(|n| message(&ops, 90 + n, false, "old"))
        .chain(page[..2].iter().cloned())
        .collect();
    app.update(Action::History {
        room: ops.id,
        before: Some(page[0].id),
        result: Ok(older),
    });
    let v = view(&app, &ops);
    assert_eq!(v.messages.len(), PAGE_SIZE as usize + 11);
    assert_eq!(v.messages[0].id, message(&ops, 90, false, "").id);
    assert_eq!(v.messages[10].id, page[0].id);
    assert_eq!(v.history, History::Complete);
    assert_eq!(v.scroll, scroll, "viewport stays on the same messages");
}

#[test]
fn submit_sends_text_and_parses_commands() {
    let (mut app, ops, _) = connected();
    app.update(Action::Edit(Edit::Insert("hello".into())));
    assert_eq!(
        app.update(Action::Submit),
        vec![Effect::Send {
            room: ops.id,
            text: "hello".into()
        }]
    );
    assert_eq!(app.input.text(), "");

    app.update(Action::Edit(Edit::Insert("/admit bob".into())));
    assert_eq!(
        app.update(Action::Submit),
        vec![Effect::Admit {
            room: ops.id,
            member: "bob".into()
        }]
    );

    app.update(Action::Edit(Edit::Insert("/bogus".into())));
    assert_eq!(app.update(Action::Submit), Vec::new());
    assert!(app.notice.as_ref().unwrap().error);
    assert_eq!(app.input.text(), "/bogus", "a bad command stays editable");

    app.update(Action::Edit(Edit::ClearToStart));
    app.update(Action::Edit(Edit::Insert("/help".into())));
    assert_eq!(app.update(Action::Submit), Vec::new());
    assert!(app.popup.is_some());
    assert_eq!(app.input.text(), "");
    app.update(Action::Dismiss);
    assert!(app.popup.is_none());

    app.update(Action::Edit(Edit::Insert("/quit".into())));
    app.update(Action::Submit);
    assert!(app.quit);
}

#[test]
fn cannot_send_without_a_joined_room() {
    let mut app = App::new();
    app.update(Action::Edit(Edit::Insert("hi".into())));
    assert_eq!(app.update(Action::Submit), Vec::new());
    assert!(app.notice.as_ref().unwrap().error);
    assert_eq!(app.input.text(), "hi");

    let mut joining = room(12, "new");
    joining.state = RoomState::Joining;
    let effects = app.update(Action::Connected(status(vec![joining.clone()])));
    assert_eq!(effects, Vec::new(), "no history while joining");
    assert_eq!(app.update(Action::Submit), Vec::new());
    assert_eq!(app.input.text(), "hi");
    // Admission loads the history.
    let effects = app.update(Action::Event(Event::RoomJoined {
        room: RoomRef {
            id: joining.id,
            name: "new".into(),
        },
    }));
    assert_eq!(
        effects,
        vec![
            Effect::LoadHistory {
                room: joining.id,
                before: None
            },
            Effect::Refresh
        ]
    );
}

#[test]
fn ejection_and_disconnects_are_shown() {
    let (mut app, ops, _) = connected();
    app.update(Action::Event(Event::RoomEjected { room: ops.to_ref() }));
    assert_eq!(view(&app, &ops).room.state, RoomState::Ejected);
    app.update(Action::Disconnected("gone".into()));
    assert_eq!(app.link, Link::Disconnected("gone".into()));
    assert_eq!(app.update(Action::Tick { now_ms: 99_999 }), Vec::new());
    app.update(Action::Connected(status(vec![ops.clone()])));
    assert_eq!(app.link, Link::Connected);
    assert_eq!(
        app.update(Action::Tick { now_ms: 99_999 }),
        vec![Effect::Refresh]
    );
}

#[test]
fn invites_open_a_popup_and_are_copied() {
    let (mut app, ops, _) = connected();
    let invite = Invite {
        code: "atch1code".into(),
        room: ops.to_ref(),
        expires_at_ms: 3_600_000,
        uses: 1,
    };
    let effects = app.update(Action::Done(Outcome::Invite(invite)));
    assert_eq!(effects, vec![Effect::Copy("atch1code".into())]);
    let popup = app.popup.as_ref().unwrap();
    assert!(popup.lines.iter().any(|l| l == "atch1code"));
    assert_eq!(app.invites, vec!["atch1code".to_owned()]);
    // Enter closes the popup without sending the (empty) line.
    assert_eq!(app.update(Action::Submit), Vec::new());
    assert!(app.popup.is_none());
}
