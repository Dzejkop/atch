//! Terminal input: the line editor and the mapping from crossterm events to [`Action`]s.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use super::app::Action;

/// A single-line text editor; the cursor is a char index into `text`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineEditor {
    text: String,
    cursor: usize,
}

/// One editing operation on the input line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edit {
    /// Insert text at the cursor (newlines become spaces).
    Insert(String),
    /// Delete the char before the cursor.
    Backspace,
    /// Delete the char under the cursor.
    Delete,
    /// Move one char left.
    Left,
    /// Move one char right.
    Right,
    /// Move to the start.
    Home,
    /// Move to the end.
    End,
    /// Delete everything before the cursor.
    ClearToStart,
}

impl LineEditor {
    /// The current text.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The cursor position in chars.
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Applies one edit.
    pub fn apply(&mut self, edit: Edit) {
        let len = self.text.chars().count();
        match edit {
            Edit::Insert(text) => {
                let text: String = text
                    .chars()
                    .map(|c| if c == '\n' || c == '\t' { ' ' } else { c })
                    .filter(|c| !c.is_control())
                    .collect();
                let at = self.byte_index(self.cursor);
                self.text.insert_str(at, &text);
                self.cursor += text.chars().count();
            }
            Edit::Backspace if self.cursor > 0 => {
                self.cursor -= 1;
                let at = self.byte_index(self.cursor);
                self.text.remove(at);
            }
            Edit::Delete if self.cursor < len => {
                let at = self.byte_index(self.cursor);
                self.text.remove(at);
            }
            Edit::Left => self.cursor = self.cursor.saturating_sub(1),
            Edit::Right => self.cursor = (self.cursor + 1).min(len),
            Edit::Home => self.cursor = 0,
            Edit::End => self.cursor = len,
            Edit::ClearToStart => {
                let at = self.byte_index(self.cursor);
                self.text.replace_range(..at, "");
                self.cursor = 0;
            }
            Edit::Backspace | Edit::Delete => {}
        }
    }

    /// Takes the text out, leaving the editor empty.
    pub fn take(&mut self) -> String {
        self.cursor = 0;
        std::mem::take(&mut self.text)
    }

    fn byte_index(&self, chars: usize) -> usize {
        self.text
            .char_indices()
            .nth(chars)
            .map_or(self.text.len(), |(i, _)| i)
    }
}

/// Maps a terminal event to an action; `None` for events that only need a redraw.
pub fn map_event(event: Event) -> Option<Action> {
    match event {
        Event::Key(key) => map_key(key),
        Event::Paste(text) => Some(Action::Edit(Edit::Insert(text))),
        _ => None,
    }
}

/// Maps a key press to an action.
pub fn map_key(key: KeyEvent) -> Option<Action> {
    if key.kind == KeyEventKind::Release {
        return None;
    }
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    Some(match key.code {
        KeyCode::Char('c') if ctrl => Action::Quit,
        KeyCode::Char('n') if ctrl => Action::NextRoom,
        KeyCode::Char('p') if ctrl => Action::PrevRoom,
        KeyCode::Char('a') if ctrl => Action::Edit(Edit::Home),
        KeyCode::Char('e') if ctrl => Action::Edit(Edit::End),
        KeyCode::Char('u') if ctrl => Action::Edit(Edit::ClearToStart),
        KeyCode::Char(_) if ctrl => return None,
        KeyCode::Char(c) => Action::Edit(Edit::Insert(c.to_string())),
        KeyCode::Tab => Action::NextRoom,
        KeyCode::BackTab => Action::PrevRoom,
        KeyCode::PageUp => Action::ScrollUp,
        KeyCode::PageDown => Action::ScrollDown,
        KeyCode::End if ctrl => Action::ScrollBottom,
        KeyCode::Enter => Action::Submit,
        KeyCode::Esc => Action::Dismiss,
        KeyCode::Backspace => Action::Edit(Edit::Backspace),
        KeyCode::Delete => Action::Edit(Edit::Delete),
        KeyCode::Left => Action::Edit(Edit::Left),
        KeyCode::Right => Action::Edit(Edit::Right),
        KeyCode::Home => Action::Edit(Edit::Home),
        KeyCode::End => Action::Edit(Edit::End),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn editor(ops: impl IntoIterator<Item = Edit>) -> LineEditor {
        let mut editor = LineEditor::default();
        for op in ops {
            editor.apply(op);
        }
        editor
    }

    #[test]
    fn editing_handles_multibyte_chars() {
        let e = editor([
            Edit::Insert("héllo".into()),
            Edit::Left,
            Edit::Left,
            Edit::Backspace,
            Edit::Insert("L".into()),
        ]);
        assert_eq!(e.text(), "héLlo");
        assert_eq!(e.cursor(), 3);
        let e = editor([Edit::Insert("ab".into()), Edit::Home, Edit::Delete]);
        assert_eq!(e.text(), "b");
        let e = editor([Edit::Insert("abc".into()), Edit::Left, Edit::ClearToStart]);
        assert_eq!((e.text(), e.cursor()), ("c", 0));
        let e = editor([Edit::Backspace, Edit::Delete, Edit::Left, Edit::Right]);
        assert_eq!((e.text(), e.cursor()), ("", 0));
    }

    #[test]
    fn pasted_newlines_become_spaces() {
        let mut e = editor([Edit::Insert("a\nb\tc\u{1b}".into())]);
        assert_eq!(e.text(), "a b c");
        assert_eq!(e.take(), "a b c");
        assert_eq!((e.text(), e.cursor()), ("", 0));
    }

    #[test]
    fn keys_map_to_actions() {
        let key = |code, modifiers| map_key(KeyEvent::new(code, modifiers));
        assert_eq!(
            key(KeyCode::Char('c'), KeyModifiers::CONTROL),
            Some(Action::Quit)
        );
        assert_eq!(
            key(KeyCode::Tab, KeyModifiers::NONE),
            Some(Action::NextRoom)
        );
        assert_eq!(
            key(KeyCode::BackTab, KeyModifiers::SHIFT),
            Some(Action::PrevRoom)
        );
        assert_eq!(
            key(KeyCode::Char('x'), KeyModifiers::SHIFT),
            Some(Action::Edit(Edit::Insert("x".into())))
        );
        assert_eq!(key(KeyCode::Char('z'), KeyModifiers::CONTROL), None);
    }
}
