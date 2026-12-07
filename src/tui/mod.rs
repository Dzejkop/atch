//! `atch tui`: a terminal UI for humans watching their agents' rooms and chipping in.
//!
//! It is just another RPC client of the daemon, like the CLI. It never calls `recv`: the
//! daemon's read flags are the agents' consumption cursor, so history comes from `msg list`
//! and live updates from `subscribe`, and unread counts are kept in memory here.
//!
//! - [`app`]: state and the pure reducer (`App::update(Action) -> Vec<Effect>`);
//!   [`action`]: those two types.
//! - [`view`]: pure rendering of the state.
//! - [`input`]: line editor and key mapping; [`command`]: slash-command parsing.
//! - [`worker`]: runs effects as RPC calls and feeds the event stream, as actions.
//!
//! The event loop below `select!`s over terminal input, worker actions and a clock tick.

pub mod action;
pub mod app;
pub mod command;
pub mod input;
pub mod view;
pub mod worker;

use std::io::{self, Stdout, stdout};
use std::time::Duration;

use crossterm::clipboard::CopyToClipboard;
use crossterm::event::{DisableBracketedPaste, EnableBracketedPaste, EventStream};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use futures::StreamExt;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::rpc::Client;
use crate::store::now_ms;
use app::{Action, App, Effect};

/// How often the clock ticks (status-bar ages, periodic `status` refresh).
const TICK: Duration = Duration::from_secs(1);

/// Failures that end the TUI.
#[derive(Debug, Error)]
pub enum TuiError {
    /// The terminal could not be set up, read or drawn to.
    #[error("terminal error: {0}")]
    Terminal(#[from] io::Error),
}

/// What the session leaves behind for the caller to print after the terminal is restored.
#[derive(Debug, Default)]
pub struct Summary {
    /// Invite codes shown during the session (easier to copy from the normal screen).
    pub invites: Vec<String>,
}

/// Runs the TUI against a running daemon until the user quits.
pub async fn run(client: Client) -> Result<Summary, TuiError> {
    install_panic_hook();
    let (_guard, mut terminal) = TerminalGuard::enter()?;
    let (actions, mut results) = mpsc::unbounded_channel();
    let events = tokio::spawn(worker::events(client.clone(), actions.clone()));

    let mut app = App::new();
    let mut keys = EventStream::new();
    let mut tick = tokio::time::interval(TICK);
    let result = loop {
        if let Err(err) = terminal.draw(|frame| view::render(frame, &app)) {
            break Err(err);
        }
        let action = tokio::select! {
            key = keys.next() => match key {
                Some(Ok(event)) => input::map_event(event),
                Some(Err(err)) => break Err(err),
                None => break Ok(()),
            },
            Some(action) = results.recv() => Some(action),
            _ = tick.tick() => Some(Action::Tick { now_ms: now_ms() }),
        };
        if let Some(action) = action {
            for effect in app.update(action) {
                match effect {
                    // Best effort: terminals without OSC 52 ignore it.
                    Effect::Copy(text) => {
                        let _ = execute!(stdout(), CopyToClipboard::to_clipboard_from(text));
                    }
                    effect => worker::spawn(&client, effect, &actions),
                }
            }
        }
        if app.quit {
            break Ok(());
        }
    };
    events.abort();
    result?;
    Ok(Summary {
        invites: app.invites,
    })
}

/// Raw mode + alternate screen + bracketed paste for its lifetime; restores on drop, so
/// the terminal is left usable on every exit path (including `?` and panics).
struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> io::Result<(Self, Terminal<CrosstermBackend<Stdout>>)> {
        enable_raw_mode()?;
        // From here on, dropping the guard undoes whatever succeeded.
        let guard = TerminalGuard;
        execute!(stdout(), EnterAlternateScreen, EnableBracketedPaste)?;
        let terminal = Terminal::new(CrosstermBackend::new(stdout()))?;
        Ok((guard, terminal))
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        restore_terminal();
    }
}

fn restore_terminal() {
    let _ = disable_raw_mode();
    let _ = execute!(
        stdout(),
        DisableBracketedPaste,
        LeaveAlternateScreen,
        crossterm::cursor::Show
    );
}

/// Restores the terminal before the panic message is printed, so it is readable.
fn install_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal();
        previous(info);
    }));
}
