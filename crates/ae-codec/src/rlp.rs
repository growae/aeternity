// Behavioral reference: aeserialization a1204df, aeser_rlp.erl.
// Copyright (c) 2017, aeternity developers. ISC notice in the repository LICENSE.
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rlp<'a> {
    Bytes(&'a [u8]),
    List(Vec<Rlp<'a>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    EmptyInput,
    Truncated,
    LeadingZeroLength,
    LengthOverflow,
    TrailingBytes,
    ResourceLimit,
}
impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for DecodeError {}

// These are caller resource budgets, not consensus validity rules.
#[derive(Debug, Clone, Copy)]
pub struct DecodeLimits {
    pub max_input_bytes: usize,
    pub max_items: usize,
    pub max_depth: usize,
}
impl Default for DecodeLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 16 * 1024 * 1024,
            max_items: 1_000_000,
            max_depth: 256,
        }
    }
}

pub fn decode(bytes: &[u8]) -> Result<Rlp<'_>, DecodeError> {
    decode_with_limits(bytes, DecodeLimits::default())
}

pub fn decode_with_limits(bytes: &[u8], limits: DecodeLimits) -> Result<Rlp<'_>, DecodeError> {
    let (value, tail) = decode_one_with_limits(bytes, limits)?;
    if !tail.is_empty() {
        return Err(DecodeError::TrailingBytes);
    }
    Ok(value)
}

pub fn decode_one(bytes: &[u8]) -> Result<(Rlp<'_>, &[u8]), DecodeError> {
    decode_one_with_limits(bytes, DecodeLimits::default())
}

// Retain the exact binary rejected by the original RLP pattern match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeFailure<'a> {
    pub error: DecodeError,
    pub remainder: Option<&'a [u8]>,
}
impl<'a> DecodeFailure<'a> {
    fn new(error: DecodeError, remainder: Option<&'a [u8]>) -> Self {
        Self { error, remainder }
    }
}
pub struct Decoded<'a> {
    pub value: Rlp<'a>,
    pub tail: &'a [u8],
    pub items: usize,
}

pub fn decode_one_with_limits(
    bytes: &[u8],
    limits: DecodeLimits,
) -> Result<(Rlp<'_>, &[u8]), DecodeError> {
    decode_one_detailed(bytes, limits)
        .map(|v| (v.value, v.tail))
        .map_err(|e| e.error)
}

pub fn decode_one_detailed(
    bytes: &[u8],
    limits: DecodeLimits,
) -> Result<Decoded<'_>, DecodeFailure<'_>> {
    if bytes.is_empty() {
        return Err(DecodeFailure::new(DecodeError::EmptyInput, None));
    }
    if bytes.len() > limits.max_input_bytes {
        return Err(DecodeFailure::new(DecodeError::ResourceLimit, None));
    }
    struct Frame<'a> {
        end: usize,
        items: Vec<Rlp<'a>>,
    }
    // Flat trie nodes need only one list frame. Allocate the ancestor
    // stack only when a nonempty list actually nests inside another.
    let mut active: Option<Frame<'_>> = None;
    let mut parents = Vec::new();
    let mut position = 0usize;
    let mut items = 0usize;
    loop {
        items = items
            .checked_add(1)
            .ok_or_else(|| DecodeFailure::new(DecodeError::ResourceLimit, None))?;
        if items > limits.max_items {
            return Err(DecodeFailure::new(DecodeError::ResourceLimit, None));
        }
        let boundary = active.as_ref().map_or(bytes.len(), |f| f.end);
        let prefix = *bytes.get(position).ok_or_else(|| {
            DecodeFailure::new(DecodeError::Truncated, Some(&bytes[position..boundary]))
        })?;
        let (list, start, length) = match prefix {
            0..=0x7f => (false, position, 1),
            0x80..=0xb7 => (false, position + 1, usize::from(prefix - 0x80)),
            0xc0..=0xf7 => (true, position + 1, usize::from(prefix - 0xc0)),
            _ => {
                let list = prefix >= 0xf8;
                let length_bytes = usize::from(prefix - if list { 0xf7 } else { 0xb7 });
                let start = position.checked_add(1 + length_bytes).ok_or_else(|| {
                    DecodeFailure::new(
                        DecodeError::LengthOverflow,
                        Some(&bytes[position + 1..boundary]),
                    )
                })?;
                if bytes.get(position + 1).filter(|_| position + 1 < boundary) == Some(&0) {
                    return Err(DecodeFailure::new(DecodeError::LeadingZeroLength, None));
                }
                if start > boundary {
                    return Err(DecodeFailure::new(
                        DecodeError::Truncated,
                        Some(&bytes[position + 1..boundary]),
                    ));
                }
                let raw = &bytes[position + 1..start];
                let length = raw.iter().try_fold(0usize, |n, b| {
                    n.checked_mul(256)
                        .and_then(|n| n.checked_add(usize::from(*b)))
                        .ok_or_else(|| {
                            DecodeFailure::new(
                                DecodeError::LengthOverflow,
                                Some(&bytes[start..boundary]),
                            )
                        })
                })?;
                (list, start, length)
            }
        };
        let end = start.checked_add(length).ok_or_else(|| {
            DecodeFailure::new(DecodeError::LengthOverflow, Some(&bytes[start..boundary]))
        })?;
        if end > boundary {
            return Err(DecodeFailure::new(
                DecodeError::Truncated,
                Some(&bytes[start..boundary]),
            ));
        }
        if list && length != 0 {
            if parents.len() + usize::from(active.is_some()) >= limits.max_depth {
                return Err(DecodeFailure::new(DecodeError::ResourceLimit, None));
            }
            if let Some(parent) = active.replace(Frame {
                end,
                items: Vec::new(),
            }) {
                parents.push(parent);
            }
            position = start;
            continue;
        }
        position = end;
        let mut value = if list {
            Rlp::List(Vec::new())
        } else {
            Rlp::Bytes(&bytes[start..end])
        };
        loop {
            let Some(frame) = active.as_mut() else {
                return Ok(Decoded {
                    value,
                    tail: &bytes[position..],
                    items,
                });
            };
            frame.items.push(value);
            if position != frame.end {
                break;
            }
            value = Rlp::List(std::mem::take(&mut frame.items));
            active = parents.pop();
        }
    }
}

mod encode;
pub(crate) use encode::{Encoder, encode_with};
pub use encode::{ListWriter, OutputLimit};
pub use encode::{encode, encode_list};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reference_vectors() {
        let cases: &[(&[u8], Rlp<'_>)] = &[
            (&[0x80], Rlp::Bytes(b"")),
            (&[0], Rlp::Bytes(&[0])),
            (&[0x81, 0x80], Rlp::Bytes(&[0x80])),
            (&[0x83, b'c', b'a', b't'], Rlp::Bytes(b"cat")),
            (
                &[0xc8, 0x83, b'c', b'a', b't', 0x83, b'd', b'o', b'g'],
                Rlp::List(vec![Rlp::Bytes(b"cat"), Rlp::Bytes(b"dog")]),
            ),
            (&[0xc0], Rlp::List(vec![])),
            (
                &[0xc4, 0xc0, 0xc2, 0xc0, 0xc0],
                Rlp::List(vec![
                    Rlp::List(vec![]),
                    Rlp::List(vec![Rlp::List(vec![]), Rlp::List(vec![])]),
                ]),
            ),
        ];
        for (raw, value) in cases {
            assert_eq!(encode(value), *raw);
            assert_eq!(decode(raw), Ok(value.clone()));
        }
    }
    // aeser_rlp output for three sibling lists. The middle one changes
    // length class independently of the outer envelope.
    #[test]
    fn nested_list_prefixes_match_erlang_across_length_boundaries() {
        for (n, prefix) in [
            (0, "c8c0c0"),
            (1, "c9c0c1"),
            (55, "f83fc0f7"),
            (56, "f841c0f838"),
            (255, "f90108c0f8ff"),
            (256, "f9010ac0f90100"),
            (65535, "fa010009c0f9ffff"),
            (65536, "fa01000bc0fa010000"),
        ] {
            let items = [
                Rlp::List(vec![]),
                Rlp::List(vec![Rlp::Bytes(&[0]); n]),
                Rlp::List(vec![
                    Rlp::Bytes(&[127]),
                    Rlp::Bytes(&[128]),
                    Rlp::Bytes(&[]),
                    Rlp::List(vec![]),
                ]),
            ];
            let mut expected = hex::decode(prefix).unwrap();
            expected.resize(expected.len() + n, 0);
            expected.extend([0xc5, 0x7f, 0x81, 0x80, 0x80, 0xc0]);
            assert_eq!(encode_list(&items), expected);
            assert_eq!(encode(&Rlp::List(items.into())), expected);
        }
    }
    #[test]
    fn length_boundaries() {
        for size in [0, 1, 55, 56, 255, 256, 65535, 65536] {
            let bytes = vec![42; size];
            let raw = encode(&Rlp::Bytes(&bytes));
            assert_eq!(decode(&raw), Ok(Rlp::Bytes(&bytes)));
            if size == 55 {
                assert_eq!(raw[0], 0xb7);
            }
            if size == 56 {
                assert_eq!(&raw[..2], &[0xb8, 56]);
            }
            if size == 256 {
                assert_eq!(&raw[..3], &[0xb9, 1, 0]);
            }
        }
    }
    #[test]
    fn reference_decoder_is_deliberately_not_strict_ethereum_rlp() {
        for raw in [&[0x81, 0x01][..], &[0xb8, 0x01, 0x01][..]] {
            assert_eq!(decode(raw), Ok(Rlp::Bytes(&[1])));
        }
        assert_eq!(decode(&[0xf8, 1, 1]), Ok(Rlp::List(vec![Rlp::Bytes(&[1])])));
        assert_eq!(
            decode(&[0xb9, 0, 1, 1]),
            Err(DecodeError::LeadingZeroLength)
        );
        assert_eq!(
            decode(&[0xf9, 0, 1, 1]),
            Err(DecodeError::LeadingZeroLength)
        );
    }
    #[test]
    fn nested_siblings_restore_list_bounds_and_count_only_nonempty_depth() {
        // [1, [2, [3]], [4], []] followed by a separate item.
        let raw = [0xc8, 1, 0xc3, 2, 0xc1, 3, 0xc1, 4, 0xc0, 5];
        let limits = DecodeLimits {
            max_input_bytes: raw.len(),
            max_items: 9,
            max_depth: 3,
        };
        let decoded = decode_one_detailed(&raw, limits).unwrap();
        assert_eq!(decoded.items, 9);
        assert_eq!(decoded.tail, &[5]);
        assert_eq!(encode(&decoded.value), raw[..9]);
        for smaller in [
            DecodeLimits {
                max_items: 8,
                ..limits
            },
            DecodeLimits {
                max_depth: 2,
                ..limits
            },
        ] {
            assert_eq!(
                decode_one_with_limits(&raw, smaller),
                Err(DecodeError::ResourceLimit)
            );
        }
        let shallow = DecodeLimits {
            max_depth: 1,
            ..limits
        };
        assert_eq!(
            decode_with_limits(&[0xc1, 0xc0], shallow),
            Ok(Rlp::List(vec![Rlp::List(vec![])]))
        );
    }

    #[test]
    fn malformed_and_bounded_inputs() {
        for raw in [
            &[][..],
            &[0x81][..],
            &[0xc1, 0x81][..],
            &[0xb8][..],
            &[0xc2, 0x82, 1][..],
        ] {
            assert!(decode(raw).is_err());
        }
        assert_eq!(decode(&[1, 2]), Err(DecodeError::TrailingBytes));
        assert_eq!(decode_one(&[1, 2]), Ok((Rlp::Bytes(&[1]), &[2][..])));
        let limits = DecodeLimits {
            max_items: 1,
            ..DecodeLimits::default()
        };
        assert_eq!(
            decode_with_limits(&[0xc1, 1], limits),
            Err(DecodeError::ResourceLimit)
        );
        let limits = DecodeLimits {
            max_depth: 0,
            ..DecodeLimits::default()
        };
        assert_eq!(
            decode_with_limits(&[0xc1, 1], limits),
            Err(DecodeError::ResourceLimit)
        );
    }
}
