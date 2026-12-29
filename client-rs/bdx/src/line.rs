//! One-line text input with a caret (shared with bdx-music).

use ratatui::crossterm::event::{KeyCode, KeyModifiers};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};

#[derive(Default)]
pub struct Input {
    s: Vec<char>,
    /// Caret: index of the character it stands on.
    at: usize,
    /// The whole text is selected: typing replaces it, moving the caret keeps it.
    sel: bool,
}

impl Input {
    /// Starts editing `s`, all of it selected.
    pub fn open(&mut self, s: &str) {
        self.s = s.chars().collect();
        self.at = self.s.len();
        self.sel = !self.s.is_empty();
    }

    pub fn text(&self) -> String {
        self.s.iter().collect::<String>().trim().to_string()
    }

    fn word_left(&self) -> usize {
        let mut i = self.at;
        while i > 0 && !self.s[i - 1].is_alphanumeric() { i -= 1; }
        while i > 0 && self.s[i - 1].is_alphanumeric() { i -= 1; }
        i
    }

    fn word_right(&self) -> usize {
        let (mut i, n) = (self.at, self.s.len());
        while i < n && !self.s[i].is_alphanumeric() { i += 1; }
        while i < n && self.s[i].is_alphanumeric() { i += 1; }
        i
    }

    fn cut(&mut self, from: usize, to: usize) {
        self.s.drain(from..to);
        self.at = from;
    }

    pub fn key(&mut self, code: KeyCode, mods: KeyModifiers) {
        let (ctrl, alt) = (mods.contains(KeyModifiers::CONTROL), mods.contains(KeyModifiers::ALT));
        let n = self.s.len();
        let sel = std::mem::take(&mut self.sel);
        match code {
            KeyCode::Left if ctrl || alt => self.at = self.word_left(),
            KeyCode::Right if ctrl || alt => self.at = self.word_right(),
            KeyCode::Left => self.at = self.at.saturating_sub(1),
            KeyCode::Right => self.at = (self.at + 1).min(n),
            KeyCode::Home => self.at = 0,
            KeyCode::End => self.at = n,
            KeyCode::Backspace | KeyCode::Delete if sel => self.cut(0, n),
            KeyCode::Backspace if ctrl || alt => self.cut(self.word_left(), self.at),
            KeyCode::Backspace if self.at > 0 => self.cut(self.at - 1, self.at),
            KeyCode::Delete if self.at < n => self.cut(self.at, self.at + 1),
            KeyCode::Char(c) if ctrl != alt => match c {
                'a' if ctrl => self.at = 0,
                'e' if ctrl => self.at = n,
                'b' if alt => self.at = self.word_left(),
                'f' if alt => self.at = self.word_right(),
                'u' if ctrl => self.cut(0, n),
                'k' if ctrl => { self.s.truncate(self.at); }
                // many terminals send Ctrl+Backspace as Ctrl+H
                'w' | 'h' if ctrl => self.cut(self.word_left(), self.at),
                _ => self.sel = sel,
            },
            KeyCode::Char(c) => {
                if sel { self.cut(0, n); }
                self.s.insert(self.at, c);
                self.at += 1;
            }
            _ => self.sel = sel,
        }
    }

    /// The text with its caret, scrolled so that the caret is within `width` columns.
    pub fn view(&self, width: usize) -> Line<'static> {
        let base = Style::default().add_modifier(Modifier::UNDERLINED);
        let rev = base.add_modifier(Modifier::REVERSED);
        let str = |a: usize, b: usize| self.s[a..b].iter().collect::<String>();
        let mut from = 0;
        while from < self.at && Span::raw(str(from, self.at)).width() + 2 > width { from += 1; }
        let end = (self.at + 1).min(self.s.len());
        Line::from(vec![
            Span::styled(str(from, self.at), if self.sel { rev } else { base }),
            Span::styled(if self.at < end { str(self.at, end) } else { " ".into() }, rev),
            Span::styled(str(end, self.s.len()), base),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn editing() {
        let mut e = Input::default();
        let none = KeyModifiers::NONE;
        for c in "гарри потер".chars() { e.key(KeyCode::Char(c), none); }
        for _ in 0..2 { e.key(KeyCode::Left, none); }
        e.key(KeyCode::Char('т'), none);
        assert_eq!(e.text(), "гарри поттер");
        e.key(KeyCode::Left, KeyModifiers::CONTROL);
        e.key(KeyCode::Char('w'), KeyModifiers::CONTROL);
        assert_eq!(e.text(), "поттер");
        e.key(KeyCode::Delete, none);
        e.key(KeyCode::End, none);
        e.key(KeyCode::Backspace, none);
        assert_eq!(e.text(), "отте");
        // reopened: typing replaces, a move keeps
        e.open("abc");
        e.key(KeyCode::Home, none);
        e.key(KeyCode::Char('"'), none);
        assert_eq!(e.text(), "\"abc");
        e.open("abc");
        e.key(KeyCode::Char('x'), none);
        assert_eq!(e.text(), "x");
        e.open("a long query that does not fit");
        assert!(e.view(12).width() <= 12);
    }
}
