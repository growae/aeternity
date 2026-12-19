// aefa_fate_code:encode_arg/1 converts maps in the order of maps:to_list/1.
// The order is defined on the unconverted keys, before distinct spellings
// can collapse to the same FATE key.
use super::{CodeError, Error, Limits, Value, encode_arg};
use crate::{
    diagnostic::Term as Raw,
    maps::{Traversal, order::raw::Profile},
    native::Term,
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::collections::BTreeMap;
mod channel;
pub use channel::ChannelPayload;

/// A converted argument before the wire encoder is invoked. Native channel
/// character lists survive conversion, although only binaries can be serialized.
/// Keeping map entries here also lets a later alias replace such a value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConvertedArgument {
    /// Scalar produced by the native argument grammar.
    Data(Value),
    ChannelList(Vec<BigInt>),
    /// An opaque prefixed list with a noninteger element or an improper tail.
    ChannelTerm(ChannelPayload),
    Map(BTreeMap<Self, Self>),
    List(Vec<Self>),
    Tuple(Vec<Self>),
    Variant {
        arities: Vec<BigInt>,
        tag: usize,
        values: Vec<Self>,
    },
}

impl ConvertedArgument {
    pub fn into_value(self) -> Result<Value, CodeError> {
        self.materialize(false)
    }

    fn materialize(self, map_key: bool) -> Result<Value, CodeError> {
        match self {
            Self::Data(value) => Ok(value),
            Self::ChannelList(_) => Err(Error::InvalidValue.into()),
            Self::ChannelTerm(payload) => {
                if map_key {
                    payload.check_key()?;
                }
                Err(Error::InvalidValue.into())
            }
            Self::List(items) => Ok(Value::List(Self::values(items, map_key)?)),
            Self::Tuple(items) => Ok(Value::Tuple(Self::values(items, map_key)?)),
            Self::Variant {
                arities,
                tag,
                values,
            } => Ok(Value::Variant {
                arities,
                tag,
                values: Self::values(values, map_key)?,
            }),
            Self::Map(pairs) => {
                let mut out = BTreeMap::new();
                for (key, value) in pairs {
                    out.insert(key.materialize(true)?, value.into_value()?);
                }
                Ok(Value::Map(out))
            }
        }
    }

    fn values(items: Vec<Self>, map_key: bool) -> Result<Vec<Value>, CodeError> {
        items.into_iter().map(|v| v.materialize(map_key)).collect()
    }
}

/// Interpret a caller's raw Erlang term, including unconverted maps. A map
/// supplies one entry per distinct native key in any order. For large maps
/// the caller must select the OTP profile that produced the input.
pub fn encode_raw_arg(
    input: &Raw<'_>,
    profile: &Profile,
    limits: Limits,
) -> Result<ConvertedArgument, CodeError> {
    let mut converter = Converter {
        profile,
        remaining: input.check_input(limits)?,
        output: limits,
        limits,
    };
    converter.convert(input, 0)
}

struct Converter<'a> {
    profile: &'a Profile,
    remaining: Limits,
    output: Limits,
    limits: Limits,
}

impl Converter<'_> {
    fn convert(&mut self, input: &Raw<'_>, depth: usize) -> Result<ConvertedArgument, CodeError> {
        match input {
            Raw::Map(entries) => self.map(entries, depth),
            Raw::List(fields) => {
                self.header(&[], depth)?;
                Ok(ConvertedArgument::List(
                    self.convert_all(fields, depth + 1)?,
                ))
            }
            Raw::Tuple(fields) => self.tuple(fields, depth),
            Raw::Atom(name) if name.as_ref() == "none" => {
                self.variant(vec![0.into(), 1.into()], 0, &[], depth)
            }
            _ => self.ordinary(&lower(input)?, depth),
        }
    }

    fn ordinary(&mut self, term: &Term, depth: usize) -> Result<ConvertedArgument, CodeError> {
        let data = encode_arg(term, self.limits)?;
        let remaining = crate::value::check_limits(
            &data,
            Limits {
                max_depth: self
                    .limits
                    .max_depth
                    .checked_sub(depth)
                    .ok_or(Error::ResourceLimit)?,
                ..self.output
            },
        )?;
        self.output.max_bytes = remaining.max_bytes;
        self.output.max_nodes = remaining.max_nodes;
        Ok(ConvertedArgument::Data(data))
    }

    // Charge each container once. Variant arities and channel character
    // integers are metadata, so they are not visited as ordinary children.
    fn header(&mut self, numbers: &[BigInt], depth: usize) -> Result<(), CodeError> {
        if depth > self.limits.max_depth || (!numbers.is_empty() && depth == self.limits.max_depth)
        {
            return Err(Error::ResourceLimit.into());
        }
        self.output.max_nodes = self
            .output
            .max_nodes
            .checked_sub(1 + numbers.len())
            .ok_or(Error::ResourceLimit)?;
        for n in numbers {
            let size = usize::try_from(n.bits().div_ceil(8)).map_err(|_| Error::ResourceLimit)?;
            self.output.max_bytes = self
                .output
                .max_bytes
                .checked_sub(size)
                .ok_or(Error::ResourceLimit)?;
        }
        Ok(())
    }

    fn convert_all(
        &mut self,
        fields: &[Raw<'_>],
        depth: usize,
    ) -> Result<Vec<ConvertedArgument>, CodeError> {
        fields.iter().map(|v| self.convert(v, depth)).collect()
    }

    // The shorthand options and the explicit variant syntax must produce
    // equal keys before a map applies its last-entry-wins rule.
    fn variant(
        &mut self,
        arities: Vec<BigInt>,
        tag: usize,
        fields: &[Raw<'_>],
        depth: usize,
    ) -> Result<ConvertedArgument, CodeError> {
        if arities.get(tag).and_then(ToPrimitive::to_usize) != Some(fields.len()) {
            return Err(Error::InvalidValue.into());
        }
        self.header(&arities, depth)?;
        Ok(ConvertedArgument::Variant {
            arities,
            tag,
            values: self.convert_all(fields, depth + 1)?,
        })
    }

    fn tuple(&mut self, fields: &[Raw<'_>], depth: usize) -> Result<ConvertedArgument, CodeError> {
        match fields {
            [tag, v] => self.pair(tag, v, depth),
            [
                Raw::Atom(name),
                Raw::List(arities),
                Raw::Integer(tag),
                Raw::Tuple(values),
            ] if name.as_ref() == "variant" => {
                let arities = arities
                    .iter()
                    .map(|t| match t {
                        Raw::Integer(n) if n.as_ref() < &BigInt::from(256) => {
                            Ok(n.as_ref().clone())
                        }
                        _ => Err(Error::InvalidValue),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.variant(
                    arities,
                    tag.to_usize().ok_or(Error::InvalidValue)?,
                    values,
                    depth,
                )
            }
            _ => {
                self.header(&[], depth)?;
                Ok(ConvertedArgument::Tuple(
                    self.convert_all(fields, depth + 1)?,
                ))
            }
        }
    }

    fn pair(
        &mut self,
        tag: &Raw<'_>,
        value: &Raw<'_>,
        depth: usize,
    ) -> Result<ConvertedArgument, CodeError> {
        if matches!(tag,Raw::Atom(name) if name.as_ref()=="channel")
            && matches!(value, Raw::List(_) | Raw::Improper(..))
        {
            return self.channel_list(value, depth);
        }
        if matches!(tag, Raw::Atom(name) if name.as_ref() == "some") {
            return self.variant(
                vec![0.into(), 1.into()],
                1,
                std::slice::from_ref(value),
                depth,
            );
        }
        if let (Raw::Tuple(spec), Raw::Tuple(values)) = (tag, value)
            && let [Raw::Atom(name), Raw::List(types)] = spec.as_slice()
            && name.as_ref() == "tuple"
        {
            if types.len() != values.len() {
                return Err(CodeError::WrongArity);
            }
            self.header(&[], depth)?;
            let fields = types
                .iter()
                .zip(values)
                .map(|(t, v)| self.pair(t, v, depth + 1))
                .collect::<Result<_, _>>()?;
            return Ok(ConvertedArgument::Tuple(fields));
        }
        // All remaining atom tags except native values, and fixed-size byte
        // specifications, go through the existing scalar grammar unchanged.
        if matches!(tag, Raw::Atom(name) if !matches!(name.as_ref(), "true" | "false" | "none"))
            || matches!(tag,Raw::Tuple(spec) if matches!(spec.as_slice(), [Raw::Atom(name), Raw::Integer(_)] if name.as_ref() == "bytes"))
        {
            let value = match (tag, value) {
                (Raw::Atom(name), Raw::List(_) | Raw::Improper(..))
                    if matches!(name.as_ref(), "contract" | "oracle" | "oracle_query") =>
                {
                    object_list(value)?
                }
                _ => lower(value)?,
            };
            let term = Term::Tuple(vec![lower(tag)?, value]);
            return self.ordinary(&term, depth);
        }
        self.header(&[], depth)?;
        Ok(ConvertedArgument::Tuple(vec![
            self.convert(tag, depth + 1)?,
            self.convert(value, depth + 1)?,
        ]))
    }

    fn map(
        &mut self,
        entries: &[(Raw<'_>, Raw<'_>)],
        depth: usize,
    ) -> Result<ConvertedArgument, CodeError> {
        self.header(&[], depth)?;
        let keys: Vec<_> = entries.iter().map(|(k, _)| k).collect();
        let (order, remaining) = self
            .profile
            .indices(&keys, Traversal::ToList, self.remaining)?;
        self.remaining = remaining;
        let mut result = BTreeMap::new();
        for index in order {
            let (k, v) = &entries[index];
            // Convert even overwritten values. Native errors in them precede
            // the maps:from_list call that resolves equal converted keys.
            let key = self.convert(k, depth + 1)?;
            let value = self.convert(v, depth + 1)?;
            // OTP 26 retains the last key representation too. BTreeMap::insert
            // alone would keep the first sign of equal +0.0 and -0.0 payloads.
            if !matches!(
                key,
                ConvertedArgument::Data(_) | ConvertedArgument::ChannelList(_)
            ) {
                result.remove(&key);
            }
            result.insert(key, value);
        }
        Ok(ConvertedArgument::Map(result))
    }
}

// A binary tail in an Erlang iolist is equivalent to a final binary chunk.
// Join adjacent cons segments while keeping nested lists as individual items
// so the scalar helper can still distinguish a literal prefix.
fn object_list(mut input: &Raw<'_>) -> Result<Term, CodeError> {
    let mut items = Vec::new();
    loop {
        let (head, tail) = match input {
            Raw::List(xs) => (xs, None),
            Raw::Improper(xs, tail) if !xs.is_empty() => (xs, Some(tail.as_ref())),
            Raw::Binary(_) => {
                items.push(lower(input)?);
                break;
            }
            _ => return Err(Error::InvalidValue.into()),
        };
        for x in head {
            items.push(match x {
                Raw::List(_) | Raw::Improper(..) => object_list(x)?,
                Raw::Integer(_) | Raw::Binary(_) => lower(x)?,
                _ => return Err(Error::InvalidValue.into()),
            });
        }
        let Some(next) = tail else { break };
        input = next;
    }
    Ok(Term::List(items))
}

// These terms only occur in scalar arguments, like tagged IDs or signatures.
// Actual maps and recursive constructor fields are converted above.
fn lower(term: &Raw<'_>) -> Result<Term, CodeError> {
    Ok(match term {
        Raw::Atom(name) => Term::Atom(atom(name)?),
        Raw::Integer(n) => Term::Integer(n.as_ref().clone()),
        Raw::Binary(bytes) => Term::Binary(bytes.to_vec()),
        Raw::Tuple(fields) => Term::Tuple(fields.iter().map(lower).collect::<Result<_, _>>()?),
        Raw::List(fields) => Term::List(fields.iter().map(lower).collect::<Result<_, _>>()?),
        Raw::Map(_) | Raw::FloatBits(_) | Raw::Bitstring { .. } | Raw::Improper(..) => {
            return Err(Error::InvalidValue.into());
        }
    })
}

// Native tagged terms contain static atom names. Accept only the caller
// vocabulary and avoid interning user-supplied strings.
fn atom(name: &str) -> Result<&'static str, CodeError> {
    [
        "true",
        "false",
        "none",
        "some",
        "variant",
        "bool",
        "hash",
        "bytes",
        "signature",
        "integer",
        "string",
        "bits",
        "address",
        "contract",
        "oracle",
        "oracle_query",
        "channel",
        "tuple",
        "id",
        "account",
    ]
    .into_iter()
    .find(|&s| s == name)
    .ok_or_else(|| Error::InvalidValue.into())
}
