//! Rendering: a pure function of [`App`] onto a ratatui frame.

use chrono::{Local, TimeZone};
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Position, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};

use crate::model::{FileStatus, Message, RoomState};

use super::app::{App, History, Link, RoomView};

const DIM: Style = Style::new().fg(Color::DarkGray);
const PROMPT: &str = "> ";

/// Draws the whole UI.
pub fn render(frame: &mut Frame, app: &App) {
    let [main, status, input] = Layout::vertical([
        Constraint::Min(1),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    let sidebar_width = if main.width >= 70 { 24 } else { 14 };
    let [sidebar, history] =
        Layout::horizontal([Constraint::Length(sidebar_width), Constraint::Min(1)]).areas(main);

    render_sidebar(frame, app, sidebar);
    render_history(frame, app, history);
    render_status(frame, app, status);
    render_input(frame, app, input);
    if let Some(popup) = &app.popup {
        render_popup(frame, &popup.title, &popup.lines);
    }
}

fn render_sidebar(frame: &mut Frame, app: &App, area: Rect) {
    let block = Block::new()
        .borders(Borders::RIGHT)
        .border_style(DIM)
        .title(" rooms ");
    let inner = block.inner(area);
    frame.render_widget(block, area);
    // One column of margin before the border.
    let width = usize::from(inner.width).saturating_sub(1);
    let lines: Vec<Line> = app
        .rooms
        .iter()
        .map(|view| {
            let selected = app.selected == Some(view.room.id);
            let suffix = match view.room.state {
                RoomState::Joined if view.unread > 0 => format!(" {}", view.unread),
                RoomState::Joined => String::new(),
                state => format!(" ({})", state.as_str()),
            };
            let name_width = width.saturating_sub(suffix.chars().count() + 1);
            let name = truncate(&view.room.name, name_width);
            let pad = width.saturating_sub(1 + name.chars().count() + suffix.chars().count());
            let mut style = Style::new();
            if view.unread > 0 {
                style = style.add_modifier(Modifier::BOLD);
            }
            if view.room.state != RoomState::Joined {
                style = style.fg(Color::DarkGray);
            }
            if selected {
                style = style.add_modifier(Modifier::REVERSED);
            }
            let suffix_style = if view.unread > 0 {
                Style::new().fg(Color::Yellow)
            } else {
                Style::new()
            };
            Line::from(vec![
                Span::raw(format!("#{name}{}", " ".repeat(pad))),
                Span::styled(suffix, suffix_style),
            ])
            .style(style)
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), inner);
}

fn render_history(frame: &mut Frame, app: &App, area: Rect) {
    let Some(view) = app.current() else {
        let hint = Paragraph::new(vec![
            Line::from("No rooms yet."),
            Line::from("/create <name> to start one, /join <code> to join one."),
        ])
        .style(DIM)
        .wrap(Wrap { trim: false });
        frame.render_widget(hint, area.inner(ratatui::layout::Margin::new(1, 0)));
        return;
    };
    let [title, body] = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).areas(area);
    frame.render_widget(Paragraph::new(room_title(view)).style(DIM), title);

    let body = body.inner(ratatui::layout::Margin::new(1, 0));
    let width = usize::from(body.width);
    let height = usize::from(body.height);
    if width == 0 || height == 0 {
        return;
    }
    let visible = &view.messages[..view.messages.len() - view.scroll.min(view.messages.len())];
    // Bottom-anchored: lay out messages from the newest visible one upwards.
    let mut lines: Vec<Line> = Vec::new();
    for message in visible.iter().rev() {
        let mut block = message_lines(message, width);
        block.append(&mut lines);
        lines = block;
        if lines.len() >= height {
            break;
        }
    }
    if lines.len() < height {
        let note = match (view.room.state, view.history) {
            (RoomState::Joining, _) => Some("waiting to be admitted…"),
            (_, History::Loading) => Some("loading…"),
            (_, History::Complete) if view.messages.is_empty() => Some("no messages yet"),
            (_, History::Complete) => Some("— start of history —"),
            _ => None,
        };
        if let Some(note) = note {
            lines.insert(0, Line::styled(note, DIM));
        }
    }
    let skip = lines.len().saturating_sub(height);
    let lines: Vec<Line> = lines.into_iter().skip(skip).collect();
    let top = height - lines.len();
    let area = Rect {
        y: body.y + top as u16,
        height: lines.len() as u16,
        ..body
    };
    frame.render_widget(Paragraph::new(lines), area);
}

fn room_title(view: &RoomView) -> String {
    let room = &view.room;
    let mut title = format!(
        " #{} · {} members · {}",
        room.name,
        room.members,
        room.state.as_str()
    );
    if let Some(access) = room.access {
        title.push_str(&format!(" · {}", access.as_str()));
    }
    if view.scroll > 0 {
        title.push_str(&format!(" · ↓{} newer (PgDn)", view.scroll));
    }
    title
}

/// One message as wrapped lines of at most `width` columns.
fn message_lines(message: &Message, width: usize) -> Vec<Line<'static>> {
    let author = match &message.author.name {
        Some(name) => format!("{}·{}", clean(name), message.author.id.short()),
        None => message.author.id.short(),
    };
    let author_style = if message.mine {
        Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD)
    } else {
        Style::new().fg(Color::Green).add_modifier(Modifier::BOLD)
    };
    let mut segments = vec![
        (format!("{} ", time(message.sent_at_ms)), DIM),
        (author, author_style),
        (": ".to_owned(), Style::new()),
    ];
    if let Some(file) = &message.file {
        segments.push((
            format!(
                "[file {}, {}{}] id {}",
                clean(&file.name),
                size(file.size),
                match file.status {
                    FileStatus::Ready => String::new(),
                    status => format!(", {}", status.as_str()),
                },
                message.id.short()
            ),
            Style::new().fg(Color::Magenta),
        ));
        if message.text.is_some() {
            segments.push((" ".to_owned(), Style::new()));
        }
    }
    if let Some(text) = &message.text {
        segments.push((text.clone(), Style::new()));
    }
    wrap(&segments, width)
}

/// Hard-wraps styled text at `width` columns; `\n` breaks lines, continuation lines are
/// indented by two spaces, other control characters become spaces.
fn wrap(segments: &[(String, Style)], width: usize) -> Vec<Line<'static>> {
    const INDENT: &str = "  ";
    let mut lines = Vec::new();
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut used = 0;
    let mut buf = String::new();
    for (text, style) in segments {
        for c in text.chars() {
            let c = if c.is_control() && c != '\n' { ' ' } else { c };
            let w = if c == '\n' { 0 } else { char_width(c) };
            if c == '\n' || (used + w > width && used > INDENT.len()) {
                spans.push(Span::styled(std::mem::take(&mut buf), *style));
                lines.push(Line::from(std::mem::take(&mut spans)));
                spans.push(Span::raw(INDENT));
                used = INDENT.len();
                if c == '\n' {
                    continue;
                }
            }
            buf.push(c);
            used += w;
        }
        spans.push(Span::styled(std::mem::take(&mut buf), *style));
    }
    lines.push(Line::from(spans));
    lines
}

fn char_width(c: char) -> usize {
    Span::raw(c.to_string()).width()
}

fn render_status(frame: &mut Frame, app: &App, area: Rect) {
    let me = match &app.me {
        Some(me) => format!(
            "{}·{}",
            clean(me.name.as_deref().unwrap_or("?")),
            me.id.short()
        ),
        None => "…".to_owned(),
    };
    let (link, link_style) = match &app.link {
        Link::Connecting => ("connecting…".to_owned(), Style::new().fg(Color::Yellow)),
        Link::Connected => {
            let mut text = "daemon ok".to_owned();
            if let Some(network) = &app.network {
                text.push_str(&format!(" · {} peers", network.peers_synced));
                if let Some(last) = network.last_sync_ms {
                    let ago = app.now_ms.saturating_sub(last) / 1000;
                    text.push_str(&format!(", synced {}", ago_label(ago)));
                }
            }
            (text, Style::new().fg(Color::Green))
        }
        Link::Disconnected(reason) => (
            format!("daemon down ({reason}); retrying, or run `atch daemon start`"),
            Style::new().fg(Color::Red),
        ),
    };
    let mut spans = vec![
        Span::styled(format!(" {me} "), Style::new().add_modifier(Modifier::BOLD)),
        Span::styled(link, link_style),
        Span::raw(" │ "),
    ];
    match &app.notice {
        Some(notice) => {
            let style = if notice.error {
                Style::new().fg(Color::Red).add_modifier(Modifier::BOLD)
            } else {
                Style::new().fg(Color::Yellow)
            };
            spans.push(Span::styled(clean(&notice.text), style));
            spans.push(Span::styled("  (Esc)", DIM));
        }
        None => spans.push(Span::styled(
            "Tab room · PgUp/PgDn scroll · /help · Ctrl-C quit",
            DIM,
        )),
    }
    frame.render_widget(
        Paragraph::new(Line::from(spans)).style(Style::new().bg(Color::Black)),
        area,
    );
}

fn render_input(frame: &mut Frame, app: &App, area: Rect) {
    let available = usize::from(area.width).saturating_sub(PROMPT.len() + 1);
    let chars: Vec<char> = app.input.text().chars().collect();
    let cursor = app.input.cursor().min(chars.len());
    // Scroll horizontally so the cursor stays visible.
    let start = cursor.saturating_sub(available);
    let visible: String = chars[start..].iter().collect();
    let before: String = chars[start..cursor].iter().collect();
    let line = Line::from(vec![Span::styled(PROMPT, DIM), Span::raw(visible)]);
    frame.render_widget(Paragraph::new(line), area);
    if app.popup.is_none() {
        let x = area.x + (PROMPT.len() + Span::raw(before).width()) as u16;
        frame.set_cursor_position(Position::new(x.min(area.right().saturating_sub(1)), area.y));
    }
}

fn render_popup(frame: &mut Frame, title: &str, lines: &[String]) {
    let area = frame.area();
    let content_width = lines
        .iter()
        .map(|l| Span::raw(l.as_str()).width())
        .max()
        .unwrap_or(0)
        .max(title.len() + 4);
    let width = (content_width as u16 + 4).min(area.width);
    let inner_width = usize::from(width.saturating_sub(4)).max(1);
    let wrapped: usize = lines
        .iter()
        .map(|l| Span::raw(l.as_str()).width().max(1).div_ceil(inner_width))
        .sum();
    let height = (wrapped as u16 + 2).min(area.height);
    let popup = Rect {
        x: area.x + (area.width - width) / 2,
        y: area.y + (area.height - height) / 2,
        width,
        height,
    };
    let block = Block::bordered()
        .title(format!(" {title} "))
        .title_bottom(Line::styled(" Esc ", DIM).right_aligned())
        .padding(ratatui::widgets::Padding::horizontal(1));
    let text: Vec<Line> = lines.iter().map(|l| Line::raw(clean(l))).collect();
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(text).block(block).wrap(Wrap { trim: false }),
        popup,
    );
}

/// Strips control characters (peer-provided names and texts must not reach the terminal raw).
fn clean(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).collect()
}

fn truncate(text: &str, max: usize) -> String {
    let text = clean(text);
    if text.chars().count() <= max {
        return text;
    }
    let mut out: String = text.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

fn time(ms: u64) -> String {
    match i64::try_from(ms)
        .ok()
        .and_then(|ms| Local.timestamp_millis_opt(ms).single())
    {
        Some(time) => time.format("%H:%M").to_string(),
        None => "--:--".to_owned(),
    }
}

fn size(bytes: u64) -> String {
    match bytes {
        0..1024 => format!("{bytes} B"),
        1024..1_048_576 => format!("{:.1} KiB", bytes as f64 / 1024.0),
        _ => format!("{:.1} MiB", bytes as f64 / 1_048_576.0),
    }
}

fn ago_label(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s ago"),
        60..3600 => format!("{}m ago", secs / 60),
        _ => format!("{}h ago", secs / 3600),
    }
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    use super::*;
    use crate::model::{Event, FileInfo};
    use crate::tui::app::Action;
    use crate::tui::app::tests::{connected, message};
    use crate::tui::input::Edit;

    fn draw(app: &App, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| render(frame, app)).unwrap();
        let buffer = terminal.backend().buffer();
        (0..height)
            .map(|y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_owned()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn sample() -> App {
        let (mut app, ops, dev) = connected();
        app.update(Action::Event(Event::Message {
            message: message(&ops, 50, false, "build is green"),
        }));
        let mut file = message(&ops, 51, true, "see attached");
        file.file = Some(FileInfo {
            name: "report.pdf".into(),
            size: 2048,
            status: FileStatus::Ready,
        });
        app.update(Action::Event(Event::Message { message: file }));
        app.update(Action::Event(Event::Message {
            message: message(&dev, 52, false, "psst"),
        }));
        app.update(Action::Edit(Edit::Insert("draft".into())));
        app
    }

    #[test]
    fn normal_size_shows_rooms_messages_status_and_input() {
        let screen = draw(&sample(), 100, 20);
        assert!(screen.contains("#ops"), "{screen}");
        assert!(
            screen.contains("#dev  ") && screen.contains(" 1"),
            "{screen}"
        );
        assert!(
            screen.contains("#ops · 2 members · joined · owner"),
            "{screen}"
        );
        assert!(screen.contains("bob·02000000: build is green"), "{screen}");
        assert!(
            screen.contains("me·01000000: [file report.pdf, 2.0 KiB] id 33000000 see attached"),
            "{screen}"
        );
        assert!(
            !screen.contains("psst"),
            "other room's message leaked:\n{screen}"
        );
        assert!(screen.contains("daemon ok · 1 peers"), "{screen}");
        assert!(screen.contains("/help"), "{screen}");
        assert!(
            screen.lines().last().unwrap().starts_with("> draft"),
            "{screen}"
        );
    }

    #[test]
    fn small_size_wraps_and_keeps_the_newest_message_visible() {
        let mut app = sample();
        let ops = app.rooms[0].room.clone();
        app.update(Action::Event(Event::Message {
            message: message(&ops, 53, false, "a fairly long line that has to wrap"),
        }));
        let screen = draw(&app, 40, 8);
        assert!(screen.contains("#ops"), "{screen}");
        assert!(screen.contains("to wrap"), "{screen}");
        assert!(
            screen.lines().last().unwrap().starts_with("> draft"),
            "{screen}"
        );
        assert_eq!(screen.lines().count(), 8);
    }

    #[test]
    fn popups_and_disconnects_render() {
        let mut app = sample();
        app.update(Action::Edit(Edit::ClearToStart));
        app.update(Action::Edit(Edit::End));
        app.update(Action::Edit(Edit::Insert("/help".into())));
        app.update(Action::Submit);
        app.update(Action::Disconnected("socket closed".into()));
        let screen = draw(&app, 100, 24);
        assert!(screen.contains(" help "), "{screen}");
        assert!(screen.contains("/join <code>"), "{screen}");
        assert!(screen.contains("daemon down (socket closed)"), "{screen}");
    }

    #[test]
    fn wrapping_handles_newlines_and_controls() {
        let lines = wrap(&[("ab\ncd\u{1b}e".to_owned(), Style::new())], 10);
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["ab", "  cd e"]);
        let lines = wrap(&[("abcdefgh".to_owned(), Style::new())], 4);
        let text: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
        assert_eq!(text, vec!["abcd", "  ef", "  gh"]);
    }
}
