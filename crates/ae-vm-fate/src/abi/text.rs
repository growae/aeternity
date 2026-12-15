// aeb_fate_asm:function_call/1 and aeb_fate_asm_scan.template, aebytecode 009e036.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use super::{Error, Limits, Value, create_calldata};
use crate::{
    Budget,
    value::{ObjectKind, ObjectPayload},
};
use ae_codec::api::{self, ApiType};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::collections::BTreeMap;

/// Encode a textual FATE assembler call (for example, foo(1, [true, false])).
/// Accepts decimal and unsigned hex integers, booleans, literal UTF-8 strings,
/// bits, five API object kinds, tuples, lists, maps and variants. Syntax errors
/// map to InvalidValue. Encoding errors retain their normal ABI categories.
///
/// Caller budgets apply separately to parsing and encoding. The text frontend
/// additionally caps input at 64 KiB, integer tokens at 4096 digits and depth
/// at 64 including the ABI envelope. These are local limits on text input.
pub fn function_call(input: &str, limits: Limits) -> Result<Vec<u8>, Error> {
    if input.len() > limits.max_bytes.min(64 * 1024) {
        return Err(Error::ResourceLimit);
    }
    let mut parser = Parser {
        rest: input.as_bytes(),
        budget: Budget::new(Limits {
            max_depth: limits.max_depth.min(64),
            ..limits
        }),
    };
    parser.budget.visit(0)?; // Outer tuple.
    parser.budget.visit(1)?; // Symbol identifier.
    parser.budget.visit(1)?; // Argument tuple.
    parser.skip();
    let name = parser.word();
    // Longer identifiers win over registers and reserved words in leex.
    if !matches!(name.first().copied(), Some(b'a'..=b'z' | b'_'))
        || matches!(name, b"a" | b"true" | b"false")
        || name
            .strip_prefix(b"arg")
            .or_else(|| name.strip_prefix(b"var"))
            .is_some_and(|s| !s.is_empty() && s.iter().all(u8::is_ascii_digit))
    {
        return Err(Error::InvalidValue);
    }
    parser.expect(b"(")?;
    let args = parser.sequence(b")", 2)?;
    parser.skip();
    if !parser.rest.is_empty() {
        return Err(Error::InvalidValue);
    }
    create_calldata(name, args, limits)
}

struct Parser<'a> {
    rest: &'a [u8],
    budget: Budget,
}

impl<'a> Parser<'a> {
    fn span(&mut self, predicate: impl Fn(u8) -> bool) -> &'a [u8] {
        let n = self.rest.iter().take_while(|&&c| predicate(c)).count();
        let (part, rest) = self.rest.split_at(n);
        self.rest = rest;
        part
    }

    fn word(&mut self) -> &'a [u8] {
        self.span(|c| c.is_ascii_alphanumeric() || c == b'_')
    }

    fn skip(&mut self) {
        // The scanner drops dots as tokens, even in the middle of a call.
        self.span(|c| c <= b' ' || c == b'.');
    }

    fn take(&mut self, token: &[u8]) -> bool {
        self.skip();
        if let Some(rest) = self.rest.strip_prefix(token) {
            self.rest = rest;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, token: &[u8]) -> Result<(), Error> {
        self.take(token).then_some(()).ok_or(Error::InvalidValue)
    }

    fn sequence(&mut self, end: &[u8], depth: usize) -> Result<Vec<Value>, Error> {
        let mut items = Vec::new();
        while !self.take(end) {
            items.push(self.value(depth)?);
            if !self.take(b",") {
                self.expect(end)?;
                break;
            }
        }
        Ok(items)
    }

    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        self.budget.visit(depth)?;
        if self.take(b"true") {
            Ok(Value::Boolean(true))
        } else if self.take(b"false") {
            Ok(Value::Boolean(false))
        } else if self.take(b"\"") {
            // No backslash escapes. The next quote terminates the string.
            let bytes = self.span(|c| c != b'"');
            self.expect(b"\"")?;
            Ok(Value::String(bytes.to_vec()))
        } else if self.take(b"!<") {
            self.bits(true)
        } else if self.take(b"<") {
            self.bits(false)
        } else if self.take(b"@") {
            self.object()
        } else if self.take(b"(|") {
            self.variant(depth + 1)
        } else if self.take(b"(") {
            Ok(Value::Tuple(self.sequence(b")", depth + 1)?))
        } else if self.take(b"[") {
            Ok(Value::List(self.sequence(b"]", depth + 1)?))
        } else if self.take(b"{") {
            self.map(depth + 1)
        } else {
            self.integer().map(Value::Integer)
        }
    }

    fn integer(&mut self) -> Result<BigInt, Error> {
        let hex = self.take(b"0x");
        let negative = !hex && self.take(b"-");
        let digits = self.span(|c| {
            if hex {
                c.is_ascii_hexdigit()
            } else {
                c.is_ascii_digit()
            }
        });
        if digits.is_empty() {
            return Err(Error::InvalidValue);
        }
        if digits.len() > 4096 {
            return Err(Error::ResourceLimit);
        }
        let n =
            BigInt::parse_bytes(digits, if hex { 16 } else { 10 }).ok_or(Error::InvalidValue)?;
        Ok(if negative { -n } else { n })
    }

    fn bits(&mut self, negative: bool) -> Result<Value, Error> {
        let mut digits = vec![b'0'];
        for byte in self.span(|c| matches!(c, b'0' | b'1' | b' ')) {
            if *byte != b' ' {
                digits.push(*byte);
            }
        }
        // Only spaces are allowed inside a bits token. Do not skip dots or tabs.
        self.rest = self.rest.strip_prefix(b">").ok_or(Error::InvalidValue)?;
        let mut n = BigInt::parse_bytes(&digits, 2).ok_or(Error::InvalidValue)?;
        if negative {
            // The original shifts in each digit starting at -1.
            n -= BigInt::from(1) << (digits.len() - 1);
        }
        Ok(Value::Bits(n))
    }

    fn object(&mut self) -> Result<Value, Error> {
        let word = self.word();
        // Three prefix bytes plus at most 50 base58 digits for a checked 32-byte ID.
        if word.len() > 53 {
            return Err(Error::InvalidValue);
        }
        let text = std::str::from_utf8(word).map_err(|_| Error::InvalidValue)?;
        let (kind, bytes) = api::decode(text).map_err(|_| Error::InvalidValue)?;
        let kind = match kind {
            ApiType::AccountPubkey => ObjectKind::Address,
            ApiType::ContractPubkey => ObjectKind::Contract,
            ApiType::OraclePubkey => ObjectKind::Oracle,
            ApiType::OracleQueryId => ObjectKind::OracleQuery,
            ApiType::Channel => ObjectKind::Channel,
            _ => return Err(Error::InvalidValue),
        };
        Ok(Value::Object(kind, ObjectPayload::Bytes(bytes)))
    }

    fn map(&mut self, depth: usize) -> Result<Value, Error> {
        let mut pairs = BTreeMap::new();
        while !self.take(b"}") {
            let key = self.value(depth)?;
            self.expect(b"=>")?;
            let value = self.value(depth)?;
            // Erlang inserts the head into the recursively parsed tail.
            // The first duplicate wins. The ABI encoder applies FATE key order.
            pairs.entry(key).or_insert(value);
            if !self.take(b",") {
                self.expect(b"}")?;
                break;
            }
        }
        Ok(Value::Map(pairs))
    }

    fn variant(&mut self, depth: usize) -> Result<Value, Error> {
        self.expect(b"[")?;
        let mut arities = Vec::new();
        for arg in self.sequence(b"]", depth)? {
            match arg {
                Value::Integer(n) if n < BigInt::from(256) => arities.push(n),
                _ => return Err(Error::InvalidValue),
            }
        }
        self.expect(b"|")?;
        let tag = self.integer()?.to_usize().ok_or(Error::InvalidValue)?;
        self.expect(b"|")?;
        self.expect(b"(")?;
        let values = self.sequence(b")", depth)?;
        self.expect(b"|)")?;
        if arities.get(tag) != Some(&BigInt::from(values.len())) {
            return Err(Error::InvalidValue);
        }
        Ok(Value::Variant {
            arities,
            tag,
            values,
        })
    }
}
