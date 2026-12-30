use super::super::{
    model,
    response::{self, Response},
};
use super::{Budget, Error, Limits, Location, SignedTransaction, Transaction, list_with};
use serde_json::Value;
use std::{borrow::Borrow, cell::Cell};

#[derive(Debug, PartialEq)]
pub struct PendingPage {
    pub body: Value,
    output_limit: usize,
}

pub fn pending_list<T: Borrow<SignedTransaction<Transaction>>>(
    txs: &[T],
    limits: Limits,
) -> Result<PendingPage, Error> {
    // Both endpoints reserve at least 2 * json_bytes + work_bytes. Charge
    // twice the tree estimate for growth and one fixed output buffer. JSON
    // escapes occupy space only in that buffer, never in the Value strings.
    let available = |work| limits.json_bytes.saturating_mul(2).saturating_add(work);
    let ceiling = limits.json_bytes.max(available(limits.work_bytes) / 3);
    let budget = Budget {
        escape_bytes: Some(Cell::new(0)),
        ..Budget::strict(ceiling, limits.work_bytes)
    };
    let body = list_with(txs, Location::Pending, limits, &budget)?;
    let tree = ceiling - budget.json.get();
    let extra = budget.escape_bytes.unwrap().get();
    let output_limit = tree.checked_add(extra).ok_or(Error::ResourceLimit)?;
    // Keep the original JSON allowance even when work is exhausted. For
    // larger pages deduct actual work before allocating the response.
    if output_limit > limits.json_bytes
        && tree
            .checked_mul(2)
            .and_then(|n| n.checked_add(output_limit))
            .is_none_or(|cost| cost > available(budget.work.get()))
    {
        return Err(Error::ResourceLimit);
    }
    Ok(PendingPage { body, output_limit })
}

impl PendingPage {
    pub fn finish(mut self, operation: &str, v3: bool, strings: bool) -> Response {
        if strings {
            response::integers_as_strings(&mut self.body);
        }
        if !model::valid(operation, &self.body, v3) {
            return Response::invalid_response();
        }
        match encode(&self.body, self.output_limit) {
            Some(bytes) => Response::raw_json(200, bytes),
            None => Response::unavailable(true),
        }
    }
}

// A slice writer cannot grow or expose a partial response. Write serde's
// compact representation once, then expand JSX separators from the end so
// even an input containing both kinds never needs a second output buffer.
fn encode(value: &Value, limit: usize) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(limit).ok()?;
    bytes.resize(limit, 0);
    let mut rest = bytes.as_mut_slice();
    serde_json::to_writer(&mut rest, value).ok()?;
    let mut read = limit - rest.len();
    if bytes[..read].is_ascii() {
        bytes.truncate(read);
        return Some(bytes);
    }
    let text = std::str::from_utf8(&bytes[..read]).ok()?;
    let separators = text.matches(['\u{2028}', '\u{2029}']).count();
    let size = read.checked_add(separators.checked_mul(3)?)?;
    if size > limit {
        return None;
    }
    let mut write = size;
    while write > read {
        let escape = match bytes[..read].last_chunk::<3>() {
            Some([0xe2, 0x80, 0xa8]) => br"\u2028",
            Some([0xe2, 0x80, 0xa9]) => br"\u2029",
            _ => {
                read -= 1;
                write -= 1;
                bytes[write] = bytes[read];
                continue;
            }
        };
        write -= escape.len();
        read -= 3;
        bytes[write..write + escape.len()].copy_from_slice(escape);
    }
    bytes.truncate(size);
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_oracle_output_checks_both_serde_and_separator_limits() {
        for text in [
            "ascii\r\n\0",
            "é𐀀",
            "\u{2028}\u{2029}\\u2028",
            "前\u{2029}𐀀\0\u{2028}\u{2028}後",
        ] {
            let value = serde_json::json!({"tx": [text, 123]});
            let expected = response::escape_separators(value.to_string()).into_bytes();
            let required = expected.len();
            assert_eq!(encode(&value, required).unwrap(), expected);
            assert_eq!(encode(&value, required - 1), None);
            assert_eq!(encode(&value, usize::MAX), None);
        }
    }
}
