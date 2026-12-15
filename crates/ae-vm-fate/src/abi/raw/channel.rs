// aefa_fate_code:make_channel/1 matches [$c,$h,$_ | Tail]. Nothing in
// Tail is processed by encode_arg, even when it looks like a tagged argument.
use super::{CodeError, ConvertedArgument, Converter, Error, Limits, Raw, Traversal};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::{borrow::Cow, cmp::Ordering};

/// Native list retained by the caller helper until wire conversion. Inner
/// maps use term-sorted keys and adjacent cons segments share one spine.
#[derive(Clone, Debug)]
pub struct ChannelPayload(Box<Raw<'static>>);

impl ChannelPayload {
    pub fn as_term(&self) -> &Raw<'static> {
        &self.0
    }

    // aeb_fate_encoding:valid_key_type/1 walks raw lists and tuples before
    // encoding the key. lists:all stops at the first improper tail.
    pub(super) fn check_key(&self) -> Result<(), Error> {
        fn visit(value: &Raw<'_>) -> Result<(), Error> {
            match value {
                Raw::Map(_) => Err(Error::InvalidMapKey),
                Raw::List(xs) | Raw::Tuple(xs) => xs.iter().try_for_each(visit),
                Raw::Improper(xs, _) => {
                    xs.iter().try_for_each(visit)?;
                    Err(Error::InvalidValue)
                }
                _ => Ok(()),
            }
        }
        visit(&self.0)
    }
}

impl Converter<'_> {
    pub(super) fn channel_list(
        &mut self,
        value: &Raw<'_>,
        depth: usize,
    ) -> Result<ConvertedArgument, CodeError> {
        // Count the complete retained native term, including hidden map
        // values. The input walk has already bounded recursion and bit tails.
        let left = value.check_input(Limits {
            max_depth: self
                .limits
                .max_depth
                .checked_sub(depth)
                .ok_or(Error::ResourceLimit)?,
            ..self.output
        })?;
        self.output.max_nodes = left.max_nodes;
        self.output.max_bytes = left.max_bytes;

        fn prefix(items: &[Raw<'_>]) -> bool {
            items.len() >= 3
                && items
                    .iter()
                    .zip(b"ch_")
                    .all(|(v, b)| matches!(v,Raw::Integer(n) if n.to_u8()==Some(*b)))
        }
        fn integers(items: &[Raw<'_>]) -> Option<Vec<BigInt>> {
            items
                .iter()
                .map(|x| match x {
                    Raw::Integer(n) => Some(n.as_ref().clone()),
                    _ => None,
                })
                .collect()
        }

        // Keep the usual all-integer case compact, without first boxing
        // a second list of raw values.
        if let Raw::List(items) = value {
            if !prefix(items) {
                return Err(Error::InvalidValue.into());
            }
            if let Some(chars) = integers(items) {
                return Ok(ConvertedArgument::ChannelList(chars));
            }
        }
        let list = self.opaque(value)?;
        if matches!(value, Raw::Improper(..)) {
            match &list {
                Raw::List(items) if prefix(items) => {
                    // A segmented raw cons chain can end in a proper list.
                    if let Some(chars) = integers(items) {
                        return Ok(ConvertedArgument::ChannelList(chars));
                    }
                }
                Raw::Improper(items, _) if prefix(items) => {}
                _ => return Err(Error::InvalidValue.into()),
            }
        }
        Ok(ConvertedArgument::ChannelTerm(ChannelPayload(Box::new(
            list,
        ))))
    }

    fn opaque(&mut self, value: &Raw<'_>) -> Result<Raw<'static>, CodeError> {
        Ok(match value {
            Raw::Atom(name) => Raw::Atom(Cow::Owned(name.to_string())),
            Raw::Integer(n) => Raw::Integer(Cow::Owned(n.as_ref().clone())),
            Raw::FloatBits(bits) => {
                if !f64::from_bits(*bits).is_finite() {
                    return Err(Error::InvalidValue.into());
                }
                Raw::FloatBits(*bits)
            }
            Raw::Binary(bytes) => Raw::Binary(Cow::Owned(bytes.to_vec())),
            Raw::Bitstring { bytes, tail_bits } => Raw::Bitstring {
                bytes: Cow::Owned(bytes.to_vec()),
                tail_bits: *tail_bits,
            },
            Raw::Tuple(xs) => Raw::Tuple(
                xs.iter()
                    .map(|x| self.opaque(x))
                    .collect::<Result<_, _>>()?,
            ),
            Raw::List(_) | Raw::Improper(..) => {
                let mut rest = value;
                let mut items = Vec::new();
                while let Raw::Improper(heads, tail) = rest {
                    for item in heads {
                        items.push(self.opaque(item)?);
                    }
                    rest = tail;
                }
                match rest {
                    Raw::List(xs) => {
                        for item in xs {
                            items.push(self.opaque(item)?);
                        }
                        Raw::List(items)
                    }
                    _ if items.is_empty() => self.opaque(rest)?,
                    _ => Raw::Improper(items, Box::new(self.opaque(rest)?)),
                }
            }
            Raw::Map(entries) => {
                let keys: Vec<_> = entries.iter().map(|(k, _)| k).collect();
                let (order, left) =
                    self.profile
                        .indices(&keys, Traversal::TermSorted, self.remaining)?;
                self.remaining = left;
                let mut result = Vec::with_capacity(entries.len());
                for i in order {
                    let (k, v) = &entries[i];
                    result.push((self.opaque(k)?, self.opaque(v)?));
                }
                Raw::Map(result)
            }
        })
    }
}

// This order provides identity for the converted argument's BTreeMap only.
// Native traversal on input keys still runs through the selected OTP profile.
// Channel payloads retain the original float bits, while OTP 26 compares
// -0.0 and +0.0 as equal. Integers and floats remain distinct map keys.
fn compare(a: &Raw<'_>, b: &Raw<'_>) -> Ordering {
    use Raw::*;
    fn rank(t: &Raw<'_>) -> u8 {
        match t {
            Integer(_) => 0,
            FloatBits(_) => 1,
            Atom(_) => 2,
            Binary(_) => 3,
            Bitstring { .. } => 4,
            Tuple(_) => 5,
            List(_) => 6,
            Improper(..) => 7,
            Map(_) => 8,
        }
    }
    fn sequence(a: &[Raw<'_>], b: &[Raw<'_>]) -> Ordering {
        a.len().cmp(&b.len()).then_with(|| {
            a.iter()
                .zip(b)
                .map(|(x, y)| compare(x, y))
                .find(|c| !c.is_eq())
                .unwrap_or(Ordering::Equal)
        })
    }
    match (a, b) {
        (Integer(x), Integer(y)) => x.cmp(y),
        (FloatBits(x), FloatBits(y)) => {
            let bits = |n: u64| if n == (-0.0f64).to_bits() { 0 } else { n };
            bits(*x).cmp(&bits(*y))
        }
        (Atom(x), Atom(y)) => x.cmp(y),
        (Binary(x), Binary(y)) => x.cmp(y),
        (
            Bitstring {
                bytes: x,
                tail_bits: w,
            },
            Bitstring {
                bytes: y,
                tail_bits: z,
            },
        ) => x.cmp(y).then(w.cmp(z)),
        (Tuple(x), Tuple(y)) | (List(x), List(y)) => sequence(x, y),
        (Improper(x, s), Improper(y, t)) => sequence(x, y).then_with(|| compare(s, t)),
        (Map(x), Map(y)) => x.len().cmp(&y.len()).then_with(|| {
            x.iter()
                .zip(y)
                .map(|((k, v), (l, w))| compare(k, l).then_with(|| compare(v, w)))
                .find(|c| !c.is_eq())
                .unwrap_or(Ordering::Equal)
        }),
        _ => rank(a).cmp(&rank(b)),
    }
}
impl Ord for ChannelPayload {
    fn cmp(&self, other: &Self) -> Ordering {
        compare(&self.0, &other.0)
    }
}
impl PartialOrd for ChannelPayload {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for ChannelPayload {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for ChannelPayload {}
