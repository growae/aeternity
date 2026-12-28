use super::Rlp;
use std::convert::Infallible;

fn prefix_len(size: usize) -> usize {
    if size <= 55 {
        1
    } else {
        1 + (usize::BITS - size.leading_zeros()).div_ceil(8) as usize
    }
}

fn prefix(out: &mut Vec<u8>, offset: u8, size: usize) {
    if size <= 55 {
        out.push(offset + size as u8);
    } else {
        let length = size.to_be_bytes();
        let n = prefix_len(size) - 1;
        out.push(offset + 55 + n as u8);
        out.extend_from_slice(&length[length.len() - n..]);
    }
}

// Measure before writing so large values only have to be copied once.
// Nested list lengths are recorded in encounter order. A flat envelope
// (including trie nodes with byte values) needs no scratch allocation.
#[derive(Default)]
pub(crate) struct Encoder {
    len: usize,
    // The sizing pass appends slots before visiting each list's contents.
    // Reverse once so the write pass can consume them in the same order.
    lists: Vec<usize>,
    output: Option<Vec<u8>>,
}
impl Encoder {
    pub(crate) fn bytes(&mut self, data: &[u8]) {
        let literal = matches!(data, [b] if *b < 0x80);
        if let Some(out) = &mut self.output {
            if !literal {
                prefix(out, 0x80, data.len());
            }
            out.extend_from_slice(data);
        } else {
            self.len += data.len();
            if !literal {
                self.len += prefix_len(data.len());
            }
        }
    }

    pub(crate) fn list<E>(
        &mut self,
        fields: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some(out) = &mut self.output {
            prefix(out, 0xc0, self.lists.pop().expect("measured list"));
            return fields(self);
        }
        let slot = self.lists.len();
        self.lists.push(0);
        let start = self.len;
        fields(self)?;
        let payload = self.len - start;
        self.lists[slot] = payload;
        self.len += prefix_len(payload);
        Ok(())
    }
    fn items(&mut self, items: &[Rlp<'_>]) -> Result<(), Infallible> {
        for item in items {
            match item {
                Rlp::Bytes(b) => self.bytes(b),
                Rlp::List(nested) => self.list(|e| e.items(nested))?,
            }
        }
        Ok(())
    }
}

// Both passes visit the same immutable inputs. Field validation errors
// are returned in wire order before allocating the result.
pub(crate) fn encode_with<E>(
    outer_list: bool,
    fields: impl Fn(&mut Encoder) -> Result<(), E>,
) -> Result<Vec<u8>, E> {
    let mut plan = Encoder::default();
    fields(&mut plan)?;
    let size = if outer_list {
        prefix_len(plan.len) + plan.len
    } else {
        plan.len
    };
    let mut out = Vec::with_capacity(size);
    if outer_list {
        prefix(&mut out, 0xc0, plan.len);
    }
    plan.lists.reverse();
    plan.output = Some(out);
    fields(&mut plan)?;
    let out = plan.output.expect("initialized output");
    debug_assert!(plan.lists.is_empty());
    debug_assert_eq!(out.len(), size);
    Ok(out)
}

/// Encode one list directly from its borrowed fields.
pub fn encode_list(items: &[Rlp<'_>]) -> Vec<u8> {
    encode_with(true, |e| e.items(items)).unwrap()
}

pub fn encode(value: &Rlp<'_>) -> Vec<u8> {
    match value {
        Rlp::Bytes(bytes) => encode_with(false, |e| {
            e.bytes(bytes);
            Ok::<(), Infallible>(())
        })
        .unwrap(),
        Rlp::List(items) => encode_list(items),
    }
}
