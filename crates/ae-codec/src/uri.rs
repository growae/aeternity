// aeu_uri.erl at fa2a6d7, Copyright (c) 2018 Aeternity Anstalt.
// ISC notice in repository LICENSE.
use std::collections::TryReserveError;

const RESERVED: &[u8] = b";:@&=+,/?#[]<>\"{}|\\'^% ";
const HEX: &[u8] = b"0123456789ABCDEF";

// Encode a path part, preserving binary bytes (u8) or list codepoints (u32).
// The original leaves every element outside its explicit set untouched.
pub fn encode<T: Copy + From<u8> + Into<u32>>(part: &[T]) -> Result<Vec<T>, TryReserveError> {
    let reserved = |c: T| u8::try_from(c.into()).ok().filter(|b| RESERVED.contains(b));
    let escapes = part.iter().filter(|&&c| reserved(c).is_some()).count();
    let mut out = Vec::new();
    out.try_reserve_exact(part.len().saturating_add(escapes.saturating_mul(2)))?;
    for &c in part {
        if let Some(b) = reserved(c) {
            out.extend([b'%', HEX[(b >> 4) as usize], HEX[(b & 15) as usize]].map(T::from));
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

// OTP string:lowercase preserves the representation. lists:member then
// distinguishes a character list from a UTF-8 binary with the same text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme<'a> {
    List(&'a str),
    Binary(&'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BadScheme<'a>(pub Scheme<'a>);

pub fn scheme_validation_fun<'a>(
    allowed: &'a [Scheme<'a>],
) -> impl for<'s> Fn(Scheme<'s>) -> Result<(), BadScheme<'s>> + 'a {
    move |scheme| {
        let text = match scheme {
            Scheme::List(s) | Scheme::Binary(s) => s,
        };
        let mut lower = String::with_capacity(text.len());
        for c in text.chars() {
            // OTP 26 maps individual scalars with Unicode 15. These 55
            // letters gained lowercase mappings in Unicode 16 or 17.
            match c as u32 {
                0x1c89
                | 0xa7cb
                | 0xa7cc
                | 0xa7ce
                | 0xa7d2
                | 0xa7d4
                | 0xa7da
                | 0xa7dc
                | 0x10d50..=0x10d65
                | 0x16ea0..=0x16eb8 => lower.push(c),
                _ => lower.extend(c.to_lowercase()),
            }
        }
        let key = match scheme {
            Scheme::List(_) => Scheme::List(&lower),
            Scheme::Binary(_) => Scheme::Binary(&lower),
        };
        if allowed.contains(&key) {
            Ok(())
        } else {
            Err(BadScheme(scheme))
        }
    }
}
