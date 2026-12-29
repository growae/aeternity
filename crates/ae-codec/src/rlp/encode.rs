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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimit;

/// Append a list incrementally, without retaining an RLP object per field.
/// The byte limit includes the outer prefix and every nested prefix.
pub struct ListWriter {
    bytes: Vec<u8>,
    limit: usize,
}
impl ListWriter {
    pub fn encode<E: From<OutputLimit>>(
        limit: usize,
        fields: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<Vec<u8>, E> {
        let mut writer = Self {
            bytes: vec![],
            limit,
        };
        writer.list(fields)?;
        Ok(writer.bytes)
    }
    fn reserve(&mut self, additional: usize) -> Result<(), OutputLimit> {
        let size = self
            .bytes
            .len()
            .checked_add(additional)
            .ok_or(OutputLimit)?;
        if size > self.limit {
            return Err(OutputLimit);
        }
        if size > self.bytes.capacity() {
            let target = size
                .max(self.bytes.capacity().saturating_mul(2))
                .min(self.limit);
            self.bytes
                .try_reserve_exact(target - self.bytes.len())
                .map_err(|_| OutputLimit)?;
        }
        Ok(())
    }
    pub fn bytes(&mut self, data: &[u8]) -> Result<(), OutputLimit> {
        let literal = matches!(data, [b] if *b < 0x80);
        let header = if literal { 0 } else { prefix_len(data.len()) };
        self.reserve(data.len() + header)?;
        if !literal {
            prefix(&mut self.bytes, 0x80, data.len());
        }
        self.bytes.extend_from_slice(data);
        Ok(())
    }
    pub fn list<E: From<OutputLimit>>(
        &mut self,
        fields: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<(), E> {
        let start = self.bytes.len();
        let result = (|| {
            fields(self)?;
            let len = self.bytes.len() - start;
            let n = prefix_len(len);
            self.reserve(n)?;
            prefix(&mut self.bytes, 0xc0, len);
            self.bytes[start..].rotate_right(n);
            Ok(())
        })();
        if result.is_err() {
            self.bytes.truncate(start);
        }
        result
    }
}

#[cfg(test)]
mod writer_tests {
    use super::*;
    #[test]
    fn nested_output_includes_prefixes_and_rolls_back_failed_lists() {
        for n in [0, 1, 53, 55, 56, 255, 256, 65535, 65536] {
            let data = vec![0x80; n];
            let expected = encode_list(&[Rlp::Bytes(&[1]), Rlp::List(vec![Rlp::Bytes(&data)])]);
            let run = |limit| {
                ListWriter::encode(limit, |out| {
                    out.bytes(&[1])?;
                    let failed = out.list(|child| {
                        child.bytes(&[])?;
                        Err(OutputLimit)
                    });
                    assert_eq!(failed, Err(OutputLimit));
                    out.list(|child| child.bytes(&data))
                })
            };
            assert_eq!(run(expected.len() - 1), Err(OutputLimit));
            assert_eq!(run(expected.len()).unwrap(), expected);
        }
    }
}
