use super::super::{
    model,
    response::{self, Response},
};
use super::{
    Budget, Error, Limits, Location, PendingBudget, SignedTransaction, Transaction, list_with,
};
use serde_json::Value;
use std::{
    borrow::Borrow,
    cell::Cell,
    io::{self, Write},
};

#[derive(Debug, PartialEq)]
pub struct PendingPage {
    pub body: Value,
    output_limit: usize,
}

pub fn pending_list<T: Borrow<SignedTransaction<Transaction>>>(
    txs: &[T],
    limits: Limits,
) -> Result<PendingPage, Error> {
    // Both endpoints reserve at least this amount. During construction
    // charge the full cumulative work plus twice the growing Value tree.
    let reserved = limits
        .json_bytes
        .saturating_mul(2)
        .saturating_add(limits.work_bytes);
    let ceiling = limits.json_bytes.max(reserved / 3);
    let budget = Budget {
        pending: Some(PendingBudget {
            remaining: Cell::new(reserved),
            ..Default::default()
        }),
        ..Budget::strict(ceiling, limits.work_bytes)
    };
    let body = list_with(txs, Location::Pending, limits, &budget)?;
    let tree = ceiling - budget.json.get();
    let pending = budget.pending.unwrap();
    let work = limits.work_bytes - budget.work.get();
    let output_limit = output_limit(&pending, tree, work, limits.json_bytes)?;
    Ok(PendingPage { body, output_limit })
}

fn output_limit(
    pending: &PendingBudget,
    tree: usize,
    work: usize,
    base: usize,
) -> Result<usize, Error> {
    let output_limit = tree
        .checked_add(pending.escape_bytes.get())
        .ok_or(Error::ResourceLimit)?;

    // Preserve the ordinary page bound with a full row of scratch and
    // twice the tree charge. Escape expansion is needed only after every
    // row has been built. At that point all wire temporaries are gone and
    // immutable strings retain only their actual capacities. These credits
    // never increase the renderer's cumulative work or tree allowances.
    let ordinary = pending
        .remaining
        .get()
        .saturating_add(work - pending.peak_row_work.get());
    let expanded = pending
        .remaining
        .get()
        .saturating_add(work)
        .saturating_add(pending.unused_growth.get());
    if tree > base.max(ordinary) || output_limit > base.max(expanded) {
        return Err(Error::ResourceLimit);
    }
    Ok(output_limit)
}

impl PendingPage {
    pub fn finish(mut self, operation: &str, v3: bool, strings: bool) -> Response {
        if strings {
            response::integers_as_strings(&mut self.body);
        }
        if !model::valid(operation, &self.body, v3) {
            return Response::invalid_response();
        }
        match encode(self.body, self.output_limit) {
            Some(bytes) => Response::raw_json(200, bytes),
            None => Response::unavailable(true),
        }
    }
}

// Reserve once. Append only initialized bytes, without zeroing an entire
// large response up front or allowing serde to grow the allocation.
struct Output {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for Output {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if buf.is_ascii() {
            self.bytes.extend_from_slice(buf);
            return Ok(buf.len());
        }
        // Escape JSX line and paragraph separators while writing. Inspect
        // the output suffix so a UTF-8 character can span several writes.
        // Already escaped ASCII (including literal backslashes) is unchanged.
        for (i, &byte) in buf.iter().enumerate() {
            let separator = matches!(byte, 0xa8 | 0xa9) && self.bytes.ends_with(&[0xe2, 0x80]);
            let required = if separator { 4 } else { 1 };
            if required > self.limit - self.bytes.len() {
                return if i == 0 {
                    Err(io::ErrorKind::WriteZero.into())
                } else {
                    Ok(i)
                };
            }
            if separator {
                self.bytes.truncate(self.bytes.len() - 2);
                self.bytes
                    .extend_from_slice(if byte == 0xa8 { br"\u2028" } else { br"\u2029" });
            } else {
                self.bytes.push(byte);
            }
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(value: Value, limit: usize) -> Option<Vec<u8>> {
    let Value::Object(mut page) = value else {
        return None;
    };
    let Value::Array(rows) = page.remove("transactions")? else {
        return None;
    };
    if !page.is_empty() {
        return None;
    }
    let mut output = Output {
        bytes: Vec::new(),
        limit,
    };
    output.bytes.try_reserve_exact(limit).ok()?;
    output.write_all(br#"{"transactions":["#).ok()?;
    // Validate the complete page before encoding. Release each row once
    // written, and only publish a response after the final delimiter fits.
    for (index, row) in rows.into_iter().enumerate() {
        if index > 0 {
            output.write_all(b",").ok()?;
        }
        serde_json::to_writer(&mut output, &row).ok()?;
    }
    output.write_all(b"]}").ok()?;
    Some(output.bytes)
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
            let value =
                serde_json::json!({"transactions":[{"tx": [text, 123]}, {"tx": [456, text]}]});
            let expected = response::escape_separators(value.to_string()).into_bytes();
            let required = expected.len();
            assert_eq!(encode(value.clone(), required).unwrap(), expected);
            assert_eq!(encode(value.clone(), required - 1), None);
            assert_eq!(encode(value, usize::MAX), None);
        }
    }

    #[test]
    fn pending_list_charges_cumulative_construction_and_peak_output() {
        use ae_tx::{Spend, TransactionLeaf};
        use ae_types::{AccountPublicKey, Id, IdTag, Signature};

        let make = |length| {
            let mut spend =
                Spend::new(AccountPublicKey([1; 32]), Id::new(IdTag::Account, [2; 32])).unwrap();
            spend.set_payload(vec![b'Q'; length]);
            SignedTransaction::new(
                Transaction::new(TransactionLeaf::Spend(spend)),
                (1..=4).map(|i| Signature([i; 64])).collect(),
            )
        };
        // Signature conversions dominate the first page. On the second,
        // the widest transaction is neither the first nor the last.
        for size in [0, 64 << 10] {
            let txs = [make(0), make(size), make(7)];
            let limits = Limits::default();
            let strict = || Budget::strict(limits.json_bytes, limits.work_bytes);
            let budget = strict();
            let expected = list_with(&txs, Location::Pending, limits, &budget).unwrap();
            let tree = limits.json_bytes - budget.json.get();
            let work = limits.work_bytes - budget.work.get();
            let peak = txs
                .iter()
                .map(|tx| {
                    let row = strict();
                    list_with(std::slice::from_ref(tx), Location::Pending, limits, &row).unwrap();
                    limits.work_bytes - row.work.get()
                })
                .max()
                .unwrap();
            assert_eq!(work > peak + tree, size == 0);
            let reserved = 2 * tree + work.max(peak + tree);
            let base = tree - 1;
            let exact = Limits {
                json_bytes: base,
                work_bytes: reserved - 2 * base,
                ..limits
            };
            assert_eq!(pending_list(&txs, exact).unwrap().body, expected);
            for short in [
                Limits {
                    work_bytes: exact.work_bytes - 1,
                    ..exact
                },
                Limits {
                    work_bytes: work - 1,
                    ..limits
                },
            ] {
                assert_eq!(pending_list(&txs, short), Err(Error::ResourceLimit));
            }
        }
    }

    #[test]
    fn pending_list_encoding_preserves_empty_pages_and_rejects_extra_fields() {
        let empty = serde_json::json!({"transactions":[]});
        let wire = empty.to_string().into_bytes();
        assert_eq!(encode(empty.clone(), wire.len()).unwrap(), wire);
        assert_eq!(encode(empty, wire.len() - 1), None);
        let extra = serde_json::json!({"transactions":[], "extra":true});
        assert_eq!(encode(extra, 256), None);
    }

    #[test]
    fn pending_list_escape_credit_counts_only_unused_string_growth() {
        let budget = Budget {
            pending: Some(PendingBudget::default()),
            ..Budget::strict(200, 400)
        };
        let pending = budget.pending.as_ref().unwrap();
        let mut text = String::with_capacity(100);
        text.push_str(&"x".repeat(80));
        let unused = (2 * text.len()).saturating_sub(text.capacity());
        // Surplus field credit is metadata. Only the string counts here.
        let value = budget.finalized(text, 144);
        assert_eq!(pending.unused_growth.get(), unused);
        assert_eq!(value.as_str().unwrap().len(), 80);
        // Exactly 200 tree + 400 work units, no unspent construction
        // capacity, with one quarter of the work in the largest row.
        pending.peak_row_work.set(100);
        pending.escape_bytes.set(200 + unused);
        assert_eq!(output_limit(pending, 200, 400, 1), Ok(400 + unused));
        pending.escape_bytes.set(201 + unused);
        assert_eq!(
            output_limit(pending, 200, 400, 1),
            Err(Error::ResourceLimit)
        );
        // Retain the ordinary bound even if the expansion check alone fits.
        pending.escape_bytes.set(0);
        pending.peak_row_work.set(201);
        assert_eq!(
            output_limit(pending, 200, 400, 1),
            Err(Error::ResourceLimit)
        );
    }

    #[test]
    fn pending_oracle_separator_escapes_survive_each_writer_split() {
        let raw = "α\\u2028x\u{2028}\u{2029}\u{2028}尾";
        let expected = response::escape_separators(raw.to_owned()).into_bytes();
        for split in 0..=raw.len() {
            let (a, b) = raw.as_bytes().split_at(split);
            for limit in [expected.len(), expected.len() - 1] {
                let mut out = Output {
                    bytes: Vec::with_capacity(limit),
                    limit,
                };
                let result = out.write_all(a).and_then(|_| out.write_all(b));
                if limit == expected.len() {
                    result.unwrap();
                    assert_eq!(out.bytes, expected);
                } else {
                    assert!(result.is_err());
                    assert!(out.bytes.len() <= limit);
                }
            }
        }
    }
}
