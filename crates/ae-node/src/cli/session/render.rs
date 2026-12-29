use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

// A single physical row avoids fragile terminal wrap state after resize or
// wide/combining input. Leave the final cell unused to prevent autowrap.
pub(super) fn line(prompt: &str, line: &str, cursor: usize, columns: u16) -> String {
    let columns = usize::from(columns).clamp(2, 4096);
    let mut out = String::from("\r\x1b[2K");
    let mut used = 0;
    for g in prompt.graphemes(true) {
        let width = g.width();
        if used + width > columns.saturating_sub(3) {
            break;
        }
        out.push_str(g);
        used += width;
    }
    let available = columns - used - 1;
    let before = &line[..cursor];
    // When scrolling, keep the character selected by forward delete visible.
    // A wide grapheme needs both of its cells on the right of the cursor.
    let mut after = line[cursor..].graphemes(true).peekable();
    let focus = after.peek().map_or(0, |g| g.width());
    let left = available.checked_sub(focus).unwrap_or(available);
    let mut width = 0;
    let mut start = before.len();
    for (offset, g) in before.grapheme_indices(true).rev() {
        let w = g.width();
        if width + w > left {
            break;
        }
        start = offset;
        width += w;
    }
    out.push_str(&before[start..]);
    let position = used + width;
    for g in after {
        let w = g.width();
        if width + w > available {
            break;
        }
        out.push_str(g);
        width += w;
    }
    out.push('\r');
    if position != 0 {
        use std::fmt::Write;
        write!(out, "\x1b[{position}C").unwrap();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scrolled_input_shows_the_character_at_the_cursor() {
        // Moving left from the end must put the cursor on the last letter.
        assert_eq!(
            line("node> ", "show status", 10, 14),
            "\r\x1b[2Knode>  status\r\x1b[12C"
        );
        assert_eq!(
            line("node> ", "show status", 11, 14),
            "\r\x1b[2Knode>  status\r\x1b[13C"
        );
        assert_eq!(
            line("ae> ", "show forks depth 100", 18, 11),
            "\r\x1b[2Kae> pth 10\r\x1b[9C"
        );
    }

    #[test]
    fn scrolled_cursor_reserves_whole_graphemes_without_wrapping() {
        for (focus, expected) in [
            ("界", "\r\x1b[2Kn> 45界\r\x1b[5C"),
            ("e\u{301}", "\r\x1b[2Kn> 345e\u{301}\r\x1b[6C"),
            ("👩‍👩‍👧‍👦", "\r\x1b[2Kn> 45👩‍👩‍👧‍👦\r\x1b[5C"),
        ] {
            assert_eq!(line("n> ", &format!("12345{focus}6"), 5, 8), expected);
        }
        // At two columns even dropping the prompt cannot fit a wide glyph.
        assert_eq!(line("n> ", "a界", 1, 2), "\r\x1b[2Ka\r\x1b[1C");
    }

    #[test]
    fn display_uses_grapheme_width_and_never_wraps_at_the_margin() {
        assert_eq!(line("node> ", "ab", 1, 80), "\r\x1b[2Knode> ab\r\x1b[7C");
        assert_eq!(
            line("n> ", "界e\u{301}", 3, 8),
            "\r\x1b[2Kn> 界e\u{301}\r\x1b[5C"
        );
        assert_eq!(line("n> ", "123456789", 9, 8), "\r\x1b[2Kn> 6789\r\x1b[7C");
        assert_eq!(line("long-host> ", "界", 3, 2), "\r\x1b[2K\r");
        for cols in [0, 1, 2, 8, 80, u16::MAX] {
            for text in ["a".repeat(8192), "👩‍👩‍👧‍👦".repeat(100)] {
                let display = line("node> ", &text, text.len(), cols);
                let body = display
                    .strip_prefix("\r\x1b[2K")
                    .unwrap()
                    .split('\r')
                    .next()
                    .unwrap();
                assert!(body.width() < usize::from(cols).clamp(2, 4096));
                assert!(display.len() < 33_000);
            }
        }
    }
}
