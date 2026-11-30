// Pointer decoding adapted from Jesse. Copyright 2012- Klarna AB;
// Copyright 2015- AUTHORS. Apache-2.0: LICENSE-APACHE-2.0.
// Modified: bounded Rust patterns and explicit unsupported dialects.
use super::{Evaluator, Failure, Result};
use serde_json::Value;

impl Evaluator<'_> {
    pub(super) fn pattern(&mut self, text: &str, pattern: &Value) -> Result<bool> {
        let pattern = native_text(pattern, &mut self.remaining)?;
        self.matches(text, &pattern)
    }
    pub(super) fn matches(&mut self, text: &str, pattern: &str) -> Result<bool> {
        // Charge the entire backtracking allowance as well as the input scan;
        // many cheap-looking matches cannot multiply this bound indefinitely.
        self.charge(
            10_000usize
                .saturating_add(text.len())
                .saturating_add(pattern.len()),
        )?;
        if !self.patterns.contains_key(pattern) {
            if self.patterns.len() >= 64 || pattern.len() > 16_384 {
                return Err(Failure::Limit("schema patterns"));
            }
            self.pattern_bytes = self
                .pattern_bytes
                .checked_add(pattern.len())
                .filter(|n| *n <= 65_536)
                .ok_or(Failure::Limit("schema pattern bytes"))?;
            let adapted = pcre(pattern)?;
            let regex = fancy_regex::RegexBuilder::new(&adapted)
                .backtrack_limit(10_000)
                .delegate_size_limit(256 << 10)
                .delegate_dfa_size_limit(256 << 10)
                .build()
                .map_err(|_| Failure::Unsupported("custom schema pattern dialect or size"))?;
            self.patterns.insert(pattern.into(), regex);
        }
        self.patterns[pattern]
            .is_match(text)
            .map_err(|_| Failure::Limit("schema pattern execution"))
    }
}

fn pcre(pattern: &str) -> Result<String> {
    let mut out = String::new();
    let mut chars = pattern.chars();
    let mut class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let escaped = chars.next().ok_or(Failure::Crash)?;
                match escaped {
                    'b' if class => out.push_str(r"\x08"),
                    'b' | 'B' => {
                        let boundary = r"(?:(?<![\p{L}\p{N}_])(?=[\p{L}\p{N}_])|(?<=[\p{L}\p{N}_])(?![\p{L}\p{N}_]))";
                        if escaped == 'B' {
                            out.push_str("(?!");
                        }
                        out.push_str(boundary);
                        if escaped == 'B' {
                            out.push(')');
                        }
                    }
                    'h' | 'H' | 'v' | 'V' | 'w' | 'W' => {
                        if !class || escaped.is_ascii_uppercase() {
                            out.push('[');
                            if escaped.is_ascii_uppercase() {
                                out.push('^');
                            }
                        }
                        out.push_str(match escaped.to_ascii_lowercase() {
                            'h' => r"\t \u{00a0}\u{1680}\u{180e}\u{2000}-\u{200a}\u{202f}\u{205f}\u{3000}",
                            'v' => r"\x0a-\x0d\u{0085}\u{2028}\u{2029}",
                            _ => r"\p{L}\p{N}_",
                        });
                        if !class || escaped.is_ascii_uppercase() {
                            out.push(']');
                        }
                    }
                    _ => {
                        out.push('\\');
                        out.push(escaped);
                    }
                }
            }
            '[' => {
                class = true;
                out.push(c);
            }
            ']' => {
                class = false;
                out.push(c);
            }
            // The original anchor retains any scoped multiline flag; add
            // PCRE's final-newline position without consuming that newline.
            '$' if !class => out.push_str(r"(?=$|\n\z)"),
            _ => out.push(c),
        }
    }
    Ok(out)
}

pub(super) fn pointer_token(token: &str) -> Result<String> {
    let bytes = token.as_bytes();
    let mut decoded = String::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let a = (bytes[i + 1] as char).to_digit(16).ok_or(Failure::Crash)?;
            let b = (bytes[i + 2] as char).to_digit(16).ok_or(Failure::Crash)?;
            // Native hex_decode yields a Unicode character list, not UTF-8.
            decoded.push(char::from((a * 16 + b) as u8));
            i += 3;
        } else {
            decoded.push(bytes[i] as char);
            i += 1;
        }
    }
    // Native binary:replace/3 replaces only the first occurrence, in this order.
    Ok(decoded.replacen("~0", "~", 1).replacen("~1", "/", 1))
}

pub(super) fn native_text(value: &Value, remaining: &mut usize) -> Result<String> {
    fn append(value: &Value, text: &mut String, nested: bool, remaining: &mut usize) -> Result {
        *remaining = remaining
            .checked_sub(1)
            .ok_or(Failure::Limit("schema work"))?;
        match value {
            Value::String(s) => {
                *remaining = remaining
                    .checked_sub(s.len())
                    .ok_or(Failure::Limit("schema work"))?;
                if s.len() > 16_384 - text.len() {
                    return Err(Failure::Limit("schema textual term"));
                }
                text.push_str(s);
            }
            Value::Array(a) => {
                for v in a {
                    append(v, text, true, remaining)?;
                }
            }
            Value::Number(n) if nested => {
                let codepoint = n
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .and_then(char::from_u32)
                    .ok_or(Failure::Crash)?;
                text.push(codepoint);
            }
            _ => return Err(Failure::Crash),
        }
        if text.len() > 16_384 {
            return Err(Failure::Limit("schema textual term"));
        }
        Ok(())
    }
    let mut text = String::new();
    append(value, &mut text, false, remaining)?;
    Ok(text)
}
