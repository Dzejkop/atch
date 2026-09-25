use std::{io, time::Duration};

use crossterm::{
    event::{self, Event as TerminalEvent, KeyCode, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    text::Line,
    widgets::{Block, Borders, List, ListItem, Paragraph},
};

use crate::{
    cli::{CliError, connect_to, output},
    ipc::{HistoryParams, Method, PeersResult, RecvResult},
    model::{Message, Peer, PeerFormat},
    paths::Paths,
};

pub async fn run(paths: &Paths, format: PeerFormat) -> Result<(), CliError> {
    let mut client = connect_to(paths).await?;
    let result: RecvResult = client
        .call(Method::History, HistoryParams::default())
        .await?;
    let peers: PeersResult = client.call(Method::Peers, ()).await?;

    TerminalSession::start()?.run(&result.messages, &peers.peers, format)
}

struct TerminalSession {
    terminal: Terminal<CrosstermBackend<io::Stdout>>,
}

impl TerminalSession {
    fn start() -> Result<Self, CliError> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        if let Err(error) = execute!(stdout, EnterAlternateScreen) {
            let _ = disable_raw_mode();
            return Err(error.into());
        }
        match Terminal::new(CrosstermBackend::new(stdout)) {
            Ok(terminal) => Ok(Self { terminal }),
            Err(error) => {
                let _ = disable_raw_mode();
                Err(error.into())
            }
        }
    }

    fn run(
        mut self,
        messages: &[Message],
        peers: &[Peer],
        format: PeerFormat,
    ) -> Result<(), CliError> {
        draw_loop(&mut self.terminal, messages, peers, format)
    }
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

fn draw_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    messages: &[Message],
    peers: &[Peer],
    format: PeerFormat,
) -> Result<(), CliError> {
    loop {
        terminal.draw(|frame| {
            let [header, content, footer] = Layout::vertical([
                Constraint::Length(3),
                Constraint::Min(3),
                Constraint::Length(2),
            ])
            .areas(frame.area());
            frame.render_widget(
                Paragraph::new("atch / agent conversation history")
                    .style(
                        Style::default()
                            .fg(Color::Cyan)
                            .add_modifier(Modifier::BOLD),
                    )
                    .block(Block::default().borders(Borders::BOTTOM)),
                header,
            );
            let items: Vec<ListItem> = messages
                .iter()
                .map(|message| {
                    ListItem::new(Line::raw(output::message_line(message, peers, format)))
                })
                .collect();
            frame.render_widget(
                List::new(items).block(Block::bordered().title(format!(
                    " {} recent message{} ",
                    messages.len(),
                    if messages.len() == 1 { "" } else { "s" }
                ))),
                content,
            );
            frame.render_widget(
                Paragraph::new(
                    "q / Esc: close   Use `atch msg recv --follow` for a live agent feed",
                )
                .style(Style::default().fg(Color::DarkGray)),
                footer,
            );
        })?;

        if event::poll(Duration::from_millis(250))?
            && let TerminalEvent::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
            && matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
        {
            return Ok(());
        }
    }
}
