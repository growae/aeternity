// Rust adaptation of ecli_tokenise.erl (2019/2022 Sean Hinde).
// Modified for bounded UTF-8 slices. Apache-2.0: LICENSE-APACHE-2.0.
use super::*;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Token<'a> {
    Word(&'a str),
    Space,
    Quoted(&'a str),
    Partial(&'a str),
}
pub(super) fn tokens(line: &str) -> Result<Option<Vec<Token<'_>>>, Error> {
    if line.len() > MAX_LINE_BYTES {
        return Err(Error::Limit);
    }
    let line = line.trim_start_matches([' ', '\t']);
    let bytes = line.as_bytes();
    let (mut start, mut cursor) = (0, 0);
    let mut out = Vec::new();
    let mut push = |token| {
        if out.len() == MAX_TOKENS {
            return Err(Error::Limit);
        }
        out.push(token);
        Ok(())
    };
    while cursor < bytes.len() {
        match bytes[cursor] {
            b' ' => {
                push(Token::Word(&line[start..cursor]))?;
                push(Token::Space)?;
                cursor += 1;
                start = cursor;
                if cursor == bytes.len() {
                    return Ok(Some(out));
                }
            }
            b'"' if start == cursor => {
                cursor += 1;
                start = cursor;
                while cursor < bytes.len() && bytes[cursor] != b'"' {
                    cursor += 1;
                }
                if cursor == bytes.len() {
                    push(Token::Partial(&line[start..]))?;
                    return Ok(Some(out));
                }
                push(Token::Quoted(&line[start..cursor]))?;
                cursor += 1;
                start = cursor;
            }
            b'"' => return Ok(None),
            _ => cursor += 1,
        }
    }
    push(Token::Word(&line[start..]))?;
    Ok(Some(out))
}
