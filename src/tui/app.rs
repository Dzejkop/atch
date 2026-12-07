//! TUI state and its reducer.
//!
//! [`App::update`] is pure: it applies an [`Action`] (a key press, a tick, or a result from
//! the worker) and returns the [`Effect`]s (RPC calls) the worker should run. It never does
//! I/O, which keeps it unit-testable.
//!
//! Unread counts are this TUI's own: messages that arrived (via events) in a room while it
//! was not focused. The daemon's read flags belong to the agent and are never touched.

use crate::ids::{MessageId, RoomId};
use crate::model::{
    Event, Invite, Member, MemberRef, Message, NetworkStatus, Room, RoomState, Status,
};

pub use super::action::{Action, Effect, Outcome};
use super::command::{self, Command, HELP, Input};
use super::input::LineEditor;

/// Messages fetched per `msg list` call.
pub const PAGE_SIZE: u32 = 100;
/// Load older history once fewer than this many messages are left above the viewport bottom.
const PREFETCH: usize = 30;
/// Messages moved per PgUp/PgDn.
const SCROLL_STEP: usize = 5;
/// How often to re-fetch `status` (connectivity, room list).
const REFRESH_MS: u64 = 5_000;

/// State of the connection to the daemon's event stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Link {
    /// Not connected yet.
    Connecting,
    /// Receiving live events.
    Connected,
    /// Lost; retrying. Holds the reason.
    Disconnected(String),
}

/// How much of a room's history is loaded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum History {
    /// Nothing requested yet.
    Unloaded,
    /// A page is in flight.
    Loading,
    /// Older messages may exist.
    Partial,
    /// The oldest message is loaded.
    Complete,
}

/// One room in the sidebar with what the TUI knows about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomView {
    /// The room as last reported by the daemon.
    pub room: Room,
    /// Loaded messages, oldest first, unique by id.
    pub messages: Vec<Message>,
    /// Messages from others seen while the room was not focused (TUI-local).
    pub unread: u32,
    /// Messages hidden below the viewport; 0 means pinned to the newest.
    pub scroll: usize,
    /// History loading state.
    pub history: History,
}

impl RoomView {
    fn new(room: Room) -> Self {
        Self {
            room,
            messages: Vec::new(),
            unread: 0,
            scroll: 0,
            history: History::Unloaded,
        }
    }

    /// Adds a message unless already present; returns whether it was new.
    fn insert(&mut self, message: Message) -> bool {
        if self.messages.iter().any(|m| m.id == message.id) {
            return false;
        }
        self.messages.push(message);
        true
    }
}

/// A modal box over the main view, closed with Esc or Enter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Popup {
    /// Box title.
    pub title: String,
    /// Content lines.
    pub lines: Vec<String>,
}

/// A one-line message in the status bar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    /// The text.
    pub text: String,
    /// Shown as an error.
    pub error: bool,
}

/// The whole TUI state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct App {
    /// Our identity, once known.
    pub me: Option<MemberRef>,
    /// Event stream state.
    pub link: Link,
    /// Network status from the last `status`.
    pub network: Option<NetworkStatus>,
    /// Rooms in daemon order.
    pub rooms: Vec<RoomView>,
    /// The focused room.
    pub selected: Option<RoomId>,
    /// The input line.
    pub input: LineEditor,
    /// The open popup.
    pub popup: Option<Popup>,
    /// The status-bar notice.
    pub notice: Option<Notice>,
    /// Invite codes shown this session, printed again on exit for easy copying.
    pub invites: Vec<String>,
    /// Current time (from the last tick).
    pub now_ms: u64,
    last_refresh_ms: u64,
    /// Set when the user asked to leave.
    pub quit: bool,
}

impl Default for App {
    fn default() -> Self {
        Self::new()
    }
}

impl App {
    /// An empty, not yet connected state.
    pub fn new() -> Self {
        Self {
            me: None,
            link: Link::Connecting,
            network: None,
            rooms: Vec::new(),
            selected: None,
            input: LineEditor::default(),
            popup: None,
            notice: None,
            invites: Vec::new(),
            now_ms: 0,
            last_refresh_ms: 0,
            quit: false,
        }
    }

    /// The focused room's view.
    pub fn current(&self) -> Option<&RoomView> {
        let id = self.selected?;
        self.rooms.iter().find(|r| r.room.id == id)
    }

    fn view_mut(&mut self, id: RoomId) -> Option<&mut RoomView> {
        self.rooms.iter_mut().find(|r| r.room.id == id)
    }

    /// Applies one action; returns the RPCs to run.
    pub fn update(&mut self, action: Action) -> Vec<Effect> {
        match action {
            Action::Edit(edit) => {
                self.input.apply(edit);
                Vec::new()
            }
            Action::Submit => self.submit(),
            Action::NextRoom => self.cycle(1),
            Action::PrevRoom => self.cycle(-1),
            Action::ScrollUp => self.scroll_up(),
            Action::ScrollDown => {
                if let Some(view) = self.selected.and_then(|id| self.view_mut(id)) {
                    view.scroll = view.scroll.saturating_sub(SCROLL_STEP);
                }
                Vec::new()
            }
            Action::ScrollBottom => {
                if let Some(view) = self.selected.and_then(|id| self.view_mut(id)) {
                    view.scroll = 0;
                }
                Vec::new()
            }
            Action::Dismiss => {
                if self.popup.take().is_none() {
                    self.notice = None;
                }
                Vec::new()
            }
            Action::Quit => {
                self.quit = true;
                Vec::new()
            }
            Action::Tick { now_ms } => {
                self.now_ms = now_ms;
                if self.link == Link::Connected
                    && now_ms.saturating_sub(self.last_refresh_ms) >= REFRESH_MS
                {
                    self.last_refresh_ms = now_ms;
                    vec![Effect::Refresh]
                } else {
                    Vec::new()
                }
            }
            Action::Connected(status) => {
                if matches!(self.link, Link::Disconnected(_)) {
                    self.info("reconnected to the daemon");
                }
                self.link = Link::Connected;
                // Events may have been missed while disconnected: reload from scratch.
                for view in &mut self.rooms {
                    view.messages.clear();
                    view.scroll = 0;
                    view.history = History::Unloaded;
                }
                self.apply_status(status)
            }
            Action::Disconnected(reason) => {
                self.link = Link::Disconnected(reason);
                Vec::new()
            }
            Action::Status(status) => self.apply_status(status),
            Action::Event(event) => self.on_event(event),
            Action::History {
                room,
                before,
                result,
            } => self.on_history(room, before, result),
            Action::Done(outcome) => self.on_outcome(outcome),
            Action::Failed(message) => {
                self.error(message);
                Vec::new()
            }
        }
    }

    fn info(&mut self, text: impl Into<String>) {
        self.notice = Some(Notice {
            text: text.into(),
            error: false,
        });
    }

    fn error(&mut self, text: impl Into<String>) {
        self.notice = Some(Notice {
            text: text.into(),
            error: true,
        });
    }

    /// Focuses a room: clears its unread count and loads history if needed.
    fn focus(&mut self, id: RoomId) -> Vec<Effect> {
        self.selected = Some(id);
        let Some(view) = self.view_mut(id) else {
            return Vec::new();
        };
        view.unread = 0;
        if view.history == History::Unloaded && view.room.state != RoomState::Joining {
            view.history = History::Loading;
            return vec![Effect::LoadHistory {
                room: id,
                before: None,
            }];
        }
        Vec::new()
    }

    fn cycle(&mut self, step: isize) -> Vec<Effect> {
        let len = self.rooms.len();
        if len == 0 {
            return Vec::new();
        }
        let current = self
            .selected
            .and_then(|id| self.rooms.iter().position(|r| r.room.id == id))
            .unwrap_or(0);
        let next = (current as isize + step).rem_euclid(len as isize) as usize;
        let id = self.rooms[next].room.id;
        self.focus(id)
    }

    fn scroll_up(&mut self) -> Vec<Effect> {
        let Some(view) = self.selected.and_then(|id| self.view_mut(id)) else {
            return Vec::new();
        };
        view.scroll = (view.scroll + SCROLL_STEP).min(view.messages.len().saturating_sub(1));
        let above = view.messages.len() - view.scroll;
        match (view.history, view.messages.first()) {
            (History::Partial, Some(oldest)) if above < PREFETCH => {
                view.history = History::Loading;
                vec![Effect::LoadHistory {
                    room: view.room.id,
                    before: Some(oldest.id),
                }]
            }
            _ => Vec::new(),
        }
    }

    /// Replaces the room list (keeping per-room TUI state) and our identity/network.
    fn apply_status(&mut self, status: Status) -> Vec<Effect> {
        self.me = Some(MemberRef {
            id: status.id,
            name: Some(status.name),
        });
        self.network = status.daemon.network;
        let mut old = std::mem::take(&mut self.rooms);
        self.rooms = status
            .rooms
            .into_iter()
            .map(|room| match old.iter().position(|v| v.room.id == room.id) {
                Some(i) => {
                    let mut view = old.swap_remove(i);
                    view.room = room;
                    view
                }
                None => RoomView::new(room),
            })
            .collect();
        self.ensure_selection()
    }

    /// Adds or updates one room (e.g. from a create/join result) and focuses it.
    fn upsert_and_focus(&mut self, room: Room) -> Vec<Effect> {
        let id = room.id;
        match self.view_mut(id) {
            Some(view) => view.room = room,
            None => self.rooms.push(RoomView::new(room)),
        }
        let mut effects = self.focus(id);
        effects.push(Effect::Refresh);
        effects
    }

    /// Keeps a valid room focused; (re)loads the focused room's history if needed.
    fn ensure_selection(&mut self) -> Vec<Effect> {
        let valid = self
            .selected
            .filter(|id| self.rooms.iter().any(|r| r.room.id == *id));
        match valid.or_else(|| self.rooms.first().map(|r| r.room.id)) {
            Some(id) => self.focus(id),
            None => {
                self.selected = None;
                Vec::new()
            }
        }
    }

    fn on_event(&mut self, event: Event) -> Vec<Effect> {
        match event {
            Event::Message { message } => self.on_message(message, false),
            Event::RoomJoined { room } => {
                self.info(format!("admitted to {}", room.name));
                if let Some(view) = self.view_mut(room.id) {
                    view.room.state = RoomState::Joined;
                }
                let mut effects = self.focus_if_selected(room.id);
                effects.push(Effect::Refresh);
                effects
            }
            Event::RoomEjected { room } => {
                self.error(format!("you were removed from {}", room.name));
                if let Some(view) = self.view_mut(room.id) {
                    view.room.state = RoomState::Ejected;
                }
                vec![Effect::Refresh]
            }
            Event::FileUpdated { message } => {
                if let Some(view) = self.view_mut(message.room.id)
                    && let Some(shown) = view.messages.iter_mut().find(|m| m.id == message.id)
                {
                    *shown = message;
                }
                Vec::new()
            }
            Event::MembersChanged { .. } => vec![Effect::Refresh],
            Event::JoinRequest { room, member } => {
                self.info(format!(
                    "{} asks to join {}: /admit {} (in that room)",
                    member.short(),
                    room.name,
                    member.short()
                ));
                vec![Effect::Refresh]
            }
        }
    }

    /// Re-runs [`Self::focus`] for the selected room (e.g. once a joining room is joined).
    fn focus_if_selected(&mut self, id: RoomId) -> Vec<Effect> {
        if self.selected == Some(id) {
            self.focus(id)
        } else {
            Vec::new()
        }
    }

    fn on_message(&mut self, message: Message, sent_here: bool) -> Vec<Effect> {
        let room = message.room.id;
        let selected = self.selected == Some(room);
        let Some(view) = self.view_mut(room) else {
            // A room we do not know yet; its history loads when it is focused.
            return vec![Effect::Refresh];
        };
        let mine = message.mine;
        if !view.insert(message) {
            return Vec::new();
        }
        if sent_here {
            view.scroll = 0;
        } else if selected {
            // Keep the viewport still if the user scrolled up; else stay pinned.
            if view.scroll > 0 {
                view.scroll += 1;
            }
        } else if !mine {
            view.unread += 1;
        }
        Vec::new()
    }

    fn on_history(
        &mut self,
        room: RoomId,
        before: Option<MessageId>,
        result: Result<Vec<Message>, String>,
    ) -> Vec<Effect> {
        let page = match result {
            Ok(page) => page,
            Err(err) => {
                if let Some(view) = self.view_mut(room) {
                    view.history = if view.messages.is_empty() {
                        History::Unloaded
                    } else {
                        History::Partial
                    };
                }
                self.error(format!("cannot load history: {err}"));
                return Vec::new();
            }
        };
        let Some(view) = self.view_mut(room) else {
            return Vec::new();
        };
        let complete = page.len() < PAGE_SIZE as usize;
        if before.is_none() {
            // Newest page: it goes first; messages that arrived meanwhile stay after it.
            let rest: Vec<Message> = std::mem::take(&mut view.messages)
                .into_iter()
                .filter(|m| !page.iter().any(|p| p.id == m.id))
                .collect();
            view.messages = page;
            view.messages.extend(rest);
        } else {
            let older: Vec<Message> = page
                .into_iter()
                .filter(|p| !view.messages.iter().any(|m| m.id == p.id))
                .collect();
            view.messages.splice(0..0, older);
        }
        view.history = if complete {
            History::Complete
        } else {
            History::Partial
        };
        Vec::new()
    }

    fn on_outcome(&mut self, outcome: Outcome) -> Vec<Effect> {
        match outcome {
            Outcome::Sent(message) => self.on_message(message, true),
            Outcome::Joined(room) => {
                self.info(format!("joined {}", room.name));
                self.upsert_and_focus(room)
            }
            Outcome::Created(created) => {
                let mut effects = self.upsert_and_focus(created.room);
                effects.push(self.show_invite(created.invite));
                effects
            }
            Outcome::Invite(invite) => vec![self.show_invite(invite)],
            Outcome::Members(room, members) => {
                self.popup = Some(member_popup(format!("members of {room}"), &members));
                Vec::new()
            }
            Outcome::Pending(room, members) => {
                let mut popup = member_popup(format!("join requests for {room}"), &members);
                if members.is_empty() {
                    popup.lines = vec!["no pending join requests".into()];
                } else {
                    popup.lines.push(String::new());
                    popup.lines.push("/admit <name or id> to let one in".into());
                }
                self.popup = Some(popup);
                Vec::new()
            }
            Outcome::Admitted(member) => {
                self.info(format!("admitted {}", member_label(&member)));
                vec![Effect::Refresh]
            }
            Outcome::Removed(member) => {
                self.info(format!("removed {}", member_label(&member)));
                vec![Effect::Refresh]
            }
            Outcome::Saved(saved) => {
                self.info(format!("saved {}", saved.path.display()));
                Vec::new()
            }
        }
    }

    /// Opens the invite popup; returns the effect copying the code to the clipboard.
    fn show_invite(&mut self, invite: Invite) -> Effect {
        let ttl_min = invite.expires_at_ms.saturating_sub(self.now_ms) / 60_000;
        self.popup = Some(Popup {
            title: format!("invite to {}", invite.room.name),
            lines: vec![
                "Share privately: whoever presents it is admitted.".into(),
                String::new(),
                invite.code.clone(),
                String::new(),
                format!("{} use(s), expires in ~{ttl_min} min.", invite.uses),
                "Sent to your clipboard if the terminal allows (OSC 52);".into(),
                "printed again when you quit.".into(),
            ],
        });
        self.invites.push(invite.code.clone());
        Effect::Copy(invite.code)
    }

    fn submit(&mut self) -> Vec<Effect> {
        if self.popup.take().is_some() {
            return Vec::new();
        }
        let parsed = match command::parse(self.input.text()) {
            Ok(parsed) => parsed,
            Err(err) => {
                self.error(err.to_string());
                return Vec::new();
            }
        };
        let room = self.current().map(|v| (v.room.id, v.room.state));
        // On error the line stays in the input so it can be fixed and retried.
        let effect = match parsed {
            Input::Empty => return Vec::new(),
            Input::Text(text) => match room {
                Some((id, RoomState::Joined)) => Some(Effect::Send { room: id, text }),
                Some((_, state)) => {
                    self.error(format!("cannot send: room is {}", state.as_str()));
                    return Vec::new();
                }
                None => {
                    self.error("no room selected; /create <name> or /join <code>");
                    return Vec::new();
                }
            },
            Input::Command(command) => match self.command(command, room.map(|(id, _)| id)) {
                Ok(effect) => effect,
                Err(message) => {
                    self.error(message);
                    return Vec::new();
                }
            },
        };
        self.input.take();
        effect.into_iter().collect()
    }

    /// Runs a slash command: local ones directly, others as an effect.
    fn command(
        &mut self,
        command: Command,
        room: Option<RoomId>,
    ) -> Result<Option<Effect>, &'static str> {
        let room = || room.ok_or("no room selected");
        Ok(match command {
            Command::Help => {
                self.popup = Some(help_popup());
                None
            }
            Command::Quit => {
                self.quit = true;
                None
            }
            Command::Join(code) => {
                self.info("joining; waiting to be admitted…");
                Some(Effect::Join(code))
            }
            Command::Create(name) => Some(Effect::Create(name)),
            Command::Save { message, path } => Some(Effect::Save { message, path }),
            Command::Invite => Some(Effect::Invite(room()?)),
            Command::Members => Some(Effect::Members(room()?)),
            Command::Pending => Some(Effect::Pending(room()?)),
            Command::Admit(member) => Some(Effect::Admit {
                room: room()?,
                member,
            }),
            Command::Remove(member) => Some(Effect::Remove {
                room: room()?,
                member,
            }),
            Command::File(path) => {
                let room = room()?;
                self.info(format!("sending {}…", path.display()));
                Some(Effect::SendFile { room, path })
            }
        })
    }
}

fn member_label(member: &MemberRef) -> String {
    match &member.name {
        Some(name) => format!("{name} ({})", member.id.short()),
        None => member.id.short(),
    }
}

fn member_popup(title: String, members: &[Member]) -> Popup {
    let lines = members
        .iter()
        .map(|m| {
            format!(
                "{:<20} {}  {:<7} {}{}",
                m.name.as_deref().unwrap_or("?"),
                m.id.short(),
                m.access.map_or("-", |a| a.as_str()),
                m.state.as_str(),
                if m.me { "  (you)" } else { "" }
            )
        })
        .collect();
    Popup { title, lines }
}

fn help_popup() -> Popup {
    let mut lines: Vec<String> = HELP.iter().map(|l| (*l).to_owned()).collect();
    lines.extend([
        String::new(),
        "Tab/Shift-Tab, Ctrl-N/P  switch room    PgUp/PgDn  scroll".into(),
        "Ctrl-End  jump to newest   Esc  close / clear   Ctrl-C  quit".into(),
        String::new(),
        "Watching never marks messages read: your agents' `atch recv`".into(),
        "still gets everything. Unread counts here are this TUI's own.".into(),
    ]);
    Popup {
        title: "help".into(),
        lines,
    }
}

#[cfg(test)]
pub(crate) mod tests;
