use super::*;
use serde_json::{Value, json};

#[test]
fn captured_native_editor_history_and_eof_cases_with_explicit_bug_corrections() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_interactive_editor.json"
    ))
    .unwrap();
    let rows = cases["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 151);
    let mut corrections = 0;
    for row in rows {
        let mut history = History::default();
        for line in row["history"].as_array().unwrap().iter().rev() {
            history.push(line.as_str().unwrap().into());
        }
        let mut editor = Editor::default();
        editor.reset(&history);
        let mut observed = json!({"kind":"more"});
        'chunks: for chunk in row["chunks"].as_array().unwrap() {
            let text = chunk.as_str().unwrap();
            let mut input = text.chars();
            loop {
                let event = if text == "EOF" {
                    editor.finish()
                } else if let Some(c) = input.next() {
                    editor.input(c)
                } else {
                    break;
                };
                match event {
                    Event::Line(line) => {
                        observed = json!({"kind":"done","line":line});
                        break 'chunks;
                    }
                    Event::Cancel => {
                        observed = json!({"kind":"cancel"});
                        break 'chunks;
                    }
                    Event::Complete => {
                        observed = json!({"kind":"expand"});
                        break 'chunks;
                    }
                    Event::Stop => {
                        observed = json!({"kind":"stop"});
                        break 'chunks;
                    }
                    Event::Rejected => panic!("small native input rejected: {}", row["name"]),
                    _ => (),
                }
            }
        }
        if matches!(observed["kind"].as_str(), Some("more" | "expand")) {
            observed["before"] = json!(editor.text_before());
            observed["after"] = json!(&editor.line()[editor.cursor()..]);
            observed["history_before"] = json!(editor.before);
            observed["history_after"] = json!(editor.after.iter().rev().collect::<Vec<_>>());
        }
        let expected = row.get("correction").unwrap_or(&row["native"]);
        if row.get("correction").is_some() {
            corrections += 1;
        }
        for (key, value) in expected.as_object().unwrap() {
            if key != "reason" {
                assert_eq!(&observed[key], value, "{}: {key}", row["name"]);
            }
        }
    }
    assert_eq!(corrections, 6);
}

#[test]
fn oversized_lines_never_execute_a_truncated_prefix_and_history_is_bounded() {
    let mut history = History::default();
    for i in 0..200 {
        history.push(format!("{i:04}{}", "a".repeat(MAX_LINE_BYTES - 4)));
    }
    assert_eq!(history.lines.len(), 32);
    assert_eq!(history.bytes, HISTORY_BYTES);
    let mut editor = Editor::default();
    editor.reset(&history);
    assert_eq!(editor.insert(&"a".repeat(MAX_LINE_BYTES)), Event::More);
    assert_eq!(editor.insert("é"), Event::Beep);
    editor.input('\x7f');
    editor.input('\x15');
    assert!(editor.line().is_empty());
    assert_eq!(editor.finish(), Event::Rejected);
    editor.reset(&history);
    for _ in 0..500 {
        editor.input('\x10');
        editor.input('\x15');
        editor.insert(&"b".repeat(MAX_LINE_BYTES));
        editor.input('\x0e');
    }
    assert!(editor.before.len() + editor.after.len() <= HISTORY_ENTRIES);
    assert!(
        editor
            .before
            .iter()
            .chain(&editor.after)
            .all(|l| l.len() <= MAX_LINE_BYTES)
    );
    editor.insert("valid");
    assert_eq!(editor.finish(), Event::Line("valid".into()));
    let mut short = History::default();
    for i in 0..100 {
        short.push(i.to_string());
    }
    assert_eq!(short.lines.len(), HISTORY_ENTRIES);
    assert_eq!(short.lines.back().unwrap(), "36");
}

#[test]
fn graphemes_survive_history_middle_insert_transpose_and_all_escape_splits() {
    for sequence in ["\x1b[D", "\x1b[1;5D", "\x1b\x1b[D", "\x1bOH"] {
        for split in 0..=sequence.len() {
            let mut e = Editor::default();
            e.insert("one two");
            for part in [&sequence[..split], &sequence[split..]] {
                for c in part.chars() {
                    e.input(c);
                }
            }
            assert_eq!(
                e.cursor(),
                if sequence == "\x1b[D" {
                    6
                } else if sequence == "\x1bOH" {
                    0
                } else {
                    4
                }
            );
        }
    }
    for cluster in ["e\u{301}", "👩‍👩‍👧‍👦", "🇹🇳", "क्‍ष"] {
        let mut history = History::default();
        history.push(format!("{cluster}x"));
        let mut e = Editor::default();
        e.reset(&history);
        e.input('\x10');
        e.input('\x02');
        e.input('\x7f');
        assert_eq!(e.line(), "x");
        assert_eq!(e.cursor(), 0);
        e.insert(cluster);
        e.input('\x14');
        assert_eq!(e.line(), format!("x{cluster}"));
        e.input('\x7f');
        assert_eq!(e.line(), "x");
    }
    let mut e = Editor::default();
    e.insert("ab");
    e.input('\x02');
    e.insert("\u{301}");
    assert_eq!(e.text_before(), "a\u{301}");
    e.input('\x7f');
    assert_eq!(e.line(), "b");
}
