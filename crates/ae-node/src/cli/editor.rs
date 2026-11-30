// Rust adaptation of ecli_edlin/ecli_history, ecli d9f871e3.
// Copyright (c) 2019, 2022 Sean Hinde. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded history/lines, extended graphemes, persistent escape state,
// safe empty yank and ordinary closing brackets. Rendering is separate.
use super::MAX_LINE_BYTES;
use std::collections::VecDeque;
use unicode_segmentation::UnicodeSegmentation;

const HISTORY_ENTRIES: usize = 64;
const HISTORY_BYTES: usize = 256 << 10;

#[derive(Default)]
pub(super) struct History {
    lines: VecDeque<String>,
    bytes: usize,
}
impl History {
    pub fn push(&mut self, line: String) {
        if line.is_empty() || line.len() > MAX_LINE_BYTES {
            return;
        }
        while self.lines.len() >= HISTORY_ENTRIES || self.bytes + line.len() > HISTORY_BYTES {
            self.bytes -= self.lines.pop_back().unwrap().len();
        }
        self.bytes += line.len();
        self.lines.push_front(line);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Event {
    More,
    Beep,
    Redraw,
    Complete,
    Line(String),
    Rejected,
    Cancel,
    Stop,
}

#[derive(Default)]
pub(super) struct Editor {
    line: String,
    cursor: usize,
    // All prefixes are fixed strings from key(); never accumulate input.
    prefix: &'static str,
    kill: String,
    before: VecDeque<String>,
    after: Vec<String>,
    rejected: bool,
}
impl Editor {
    pub fn reset(&mut self, history: &History) {
        self.line.clear();
        self.cursor = 0;
        self.prefix = "";
        self.rejected = false;
        self.before = history.lines.clone();
        self.after.clear();
    }
    pub fn line(&self) -> &str {
        &self.line
    }
    pub fn cursor(&self) -> usize {
        self.cursor
    }
    pub fn text_before(&self) -> &str {
        &self.line[..self.cursor]
    }
    pub fn insert(&mut self, text: &str) -> Event {
        if text.len() > MAX_LINE_BYTES - self.line.len() {
            // Never execute a silently truncated command, even after editing.
            self.rejected = true;
            return Event::Beep;
        }
        self.line.insert_str(self.cursor, text);
        self.cursor += text.len();
        self.boundary();
        Event::More
    }
    fn boundary(&mut self) {
        self.cursor = self
            .line
            .grapheme_indices(true)
            .map(|(i, _)| i)
            .find(|i| *i >= self.cursor)
            .unwrap_or(self.line.len());
    }
    fn previous(&self) -> usize {
        self.text_before()
            .grapheme_indices(true)
            .next_back()
            .map_or(0, |(i, _)| i)
    }
    fn next(&self) -> usize {
        self.cursor
            + self.line[self.cursor..]
                .graphemes(true)
                .next()
                .map_or(0, str::len)
    }
    fn word(&self, back: bool) -> usize {
        let clusters: Vec<_> = if back {
            self.text_before().graphemes(true).rev().collect()
        } else {
            self.line[self.cursor..].graphemes(true).collect()
        };
        let nonword = clusters.iter().take_while(|g| !word_char(g)).count();
        let rest = &clusters[nonword..];
        let quotes = rest.iter().filter(|g| **g == "'").count();
        let word = if quotes % 2 == 1 {
            rest.iter()
                .position(|g| *g == "'")
                .map_or(rest.len(), |i| i + 1)
        } else if rest.first() == Some(&"'") {
            1 + rest[1..]
                .iter()
                .position(|g| *g == "'")
                .map_or(rest.len() - 1, |i| i + 1)
        } else {
            rest.iter().take_while(|g| word_char(g)).count()
        };
        let bytes: usize = clusters[..nonword + word].iter().map(|g| g.len()).sum();
        if back {
            self.cursor - bytes
        } else {
            self.cursor + bytes
        }
    }
    fn cut(&mut self, start: usize, end: usize, kill: bool) {
        if kill {
            self.kill = self.line[start..end].to_owned();
        }
        self.line.replace_range(start..end, "");
        self.cursor = start;
        self.boundary();
    }
    fn history(&mut self, previous: bool) {
        let next = if previous {
            self.before.pop_front()
        } else {
            self.after.pop()
        };
        if let Some(next) = next {
            let current = std::mem::replace(&mut self.line, next);
            // At most 65 drafts of at most MAX_LINE_BYTES, independent of
            // navigation/edit count. Original history is retained separately.
            if previous {
                self.after.push(current);
            } else {
                self.before.push_front(current);
            }
            self.cursor = self.line.len();
        }
    }
    pub fn finish(&mut self) -> Event {
        self.prefix = "";
        if self.rejected {
            Event::Rejected
        } else {
            Event::Line(std::mem::take(&mut self.line))
        }
    }
    pub fn input(&mut self, c: char) -> Event {
        use Key::*;
        let key = key(c, self.prefix);
        self.prefix = "";
        match key {
            Prefix(p) => self.prefix = p,
            Insert(c) => return self.insert(c.encode_utf8(&mut [0; 4])),
            Home => self.cursor = 0,
            End => self.cursor = self.line.len(),
            Left => {
                if self.cursor == 0 {
                    return Event::Beep;
                }
                self.cursor = self.previous();
            }
            Right => {
                if self.cursor == self.line.len() {
                    return Event::Beep;
                }
                self.cursor = self.next();
            }
            BackWord => self.cursor = self.word(true),
            ForwardWord => self.cursor = self.word(false),
            Backspace => {
                if self.cursor == 0 {
                    return Event::Beep;
                }
                self.cut(self.previous(), self.cursor, false);
            }
            Eof if self.line.is_empty() => return Event::Stop,
            Delete | Eof => {
                if self.cursor == self.line.len() {
                    return Event::Beep;
                }
                self.cut(self.cursor, self.next(), false);
            }
            KillAfter => self.cut(self.cursor, self.line.len(), true),
            KillBefore => self.cut(0, self.cursor, true),
            KillBackWord => self.cut(self.word(true), self.cursor, true),
            KillWord => self.cut(self.cursor, self.word(false), true),
            Yank => return self.insert(&self.kill.clone()),
            Transpose => {
                let end = if self.cursor == self.line.len() {
                    self.cursor
                } else {
                    self.next()
                };
                let clusters: Vec<_> = self.line[..end]
                    .grapheme_indices(true)
                    .rev()
                    .take(2)
                    .collect();
                if clusters.len() != 2 || self.cursor == 0 {
                    return Event::Beep;
                }
                let start = clusters[1].0;
                let replacement = format!("{}{}", clusters[0].1, clusters[1].1);
                self.line.replace_range(start..end, &replacement);
                self.cursor = end;
                self.boundary();
            }
            Previous => self.history(true),
            Next => self.history(false),
            Enter => return self.finish(),
            Cancel => return Event::Cancel,
            Complete => return Event::Complete,
            Redraw => return Event::Redraw,
            Beep => return Event::Beep,
            Ignore => (),
        }
        Event::More
    }
}

// Preserve the original command editor's word selection (including quoted
// spans). This is deliberately separate from Unicode grapheme boundaries.
fn word_char(grapheme: &str) -> bool {
    let mut chars = grapheme.chars();
    let c = chars.next().unwrap();
    chars.next().is_some()
        || c.is_ascii_alphanumeric()
        || c == '_'
        || ('À'..='Þ').contains(&c) && c != '×'
        || ('ß'..='ÿ').contains(&c) && c != '÷'
}

enum Key {
    Prefix(&'static str),
    Insert(char),
    Home,
    End,
    Left,
    Right,
    BackWord,
    ForwardWord,
    Backspace,
    Eof,
    Delete,
    KillAfter,
    KillBefore,
    KillBackWord,
    KillWord,
    Yank,
    Transpose,
    Previous,
    Next,
    Enter,
    Cancel,
    Complete,
    Redraw,
    Beep,
    Ignore,
}
fn key(c: char, prefix: &str) -> Key {
    use Key::*;
    match (prefix, c) {
        ("", '\x01') | ("O" | "[", 'H') => Home,
        ("", '\x02') | ("[", 'D') => Left,
        ("", '\x04') => Eof,
        ("", '\x05') | ("O" | "[", 'F') => End,
        ("", '\x06') | ("[", 'C') => Right,
        ("", '\x08' | '\x7f') => Backspace,
        ("", '\t') => Complete,
        ("", '\x0c') => Redraw,
        ("", '\n' | '\r') => Enter,
        ("", '\x0b') => KillAfter,
        ("", '\x14') => Transpose,
        ("", '\x15') => KillBefore,
        ("", '\x19') => Yank,
        ("", '\x17') | ("esc", '\x7f') => KillBackWord,
        ("", '\x10') | ("[", 'A') => Previous,
        ("", '\x0e') | ("[", 'B') => Next,
        ("", '\x03') => Cancel,
        ("", '\x18' | '\x1d') | ("esc", 't' | 'T' | 'y' | 'Y') => Beep,
        ("", '\x1b') => Prefix("esc"),
        ("esc", 'b' | 'B') | ("word" | "5" | "1;5", 'D') => BackWord,
        ("esc", 'f' | 'F') | ("word" | "5" | "1;5", 'C') => ForwardWord,
        ("esc", 'd' | 'D') => KillWord,
        ("esc", 'O') => Prefix("O"),
        ("esc", '[') => Prefix("["),
        ("esc", '\x1b') => Prefix("double"),
        ("double", '[') => Prefix("word"),
        ("[", '1') => Prefix("1"),
        ("[", '3') => Prefix("3"),
        ("[", '5') => Prefix("5"),
        ("1", ';') => Prefix("1;"),
        ("1;", '5') => Prefix("1;5"),
        ("3", '~') => Delete,
        ("", c) if !c.is_control() => Insert(c),
        _ => Ignore,
    }
}

#[cfg(test)]
mod tests;
