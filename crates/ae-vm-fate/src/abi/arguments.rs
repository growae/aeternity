// aefa_fate_code.erl, Aeternity fa2a6d7. The convenience argument grammar
// differs from both VM type checking and the lower-level aeb_fate_abi API.
use super::{
    Code, CodeError, Error, Limits, Type, Value, create_calldata, encoding, symbol_identifier,
};
use crate::{
    native::Term,
    value::{self, ObjectKind, ObjectPayload},
};
use ae_codec::api::{self, ApiType};
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;

impl Code {
    fn named_types(&self, name: &[u8], limits: Limits) -> Result<(&[Type], &Type), CodeError> {
        if name.len() > limits.max_bytes {
            return Err(Error::ResourceLimit.into());
        }
        self.function_types(&symbol_identifier(name))
            .ok_or(CodeError::InvalidFunctionId)
    }

    /// Encode caller terms using the function's actual argument signature.
    /// Symbol names and annotations are optional on a deserialized contract.
    pub fn encode_calldata(
        &self,
        name: &[u8],
        arguments: &[Term],
        limits: Limits,
    ) -> Result<Vec<u8>, CodeError> {
        let (types, _) = self.named_types(name, limits)?;
        if types.len() != arguments.len() {
            return Err(CodeError::WrongArity);
        }
        let mut remaining = limits;
        for arg in arguments {
            remaining = arg.check_limits(remaining)?;
        }
        let mut result = Vec::new();
        let mut output = limits;
        for (ty, arg) in types.iter().zip(arguments) {
            let item = typed(ty, arg)?;
            output = value::check_limits(&item, output)?;
            result.push(item);
        }
        Ok(create_calldata(name, result, limits)?)
    }

    /// Return the declared type alongside the decoded value. The original
    /// helper does not check the value against the declaration.
    pub fn decode_result(
        &self,
        name: &[u8],
        bytes: &[u8],
        limits: Limits,
    ) -> Result<(&Type, Value), CodeError> {
        let (_, returns) = self.named_types(name, limits)?;
        Ok((returns, encoding::decode(bytes, limits)?))
    }
}

/// Convert a native caller argument to FATE data. Bare binaries are strings.
/// Use tagged tuples for bytes, bits, objects, options and variants. A map
/// can be supplied as a Data term whose keys and values are already encoded.
pub fn encode_arg(term: &Term, limits: Limits) -> Result<Value, CodeError> {
    term.check_limits(limits)?;
    let value = argument(term)?;
    value::check_limits(&value, limits)?;
    Ok(value)
}

fn typed(ty: &Type, arg: &Term) -> Result<Value, CodeError> {
    match (ty, arg) {
        (Type::Integer, Term::Integer(v)) => Ok(Value::Integer(v.clone())),
        (Type::Bits, Term::Integer(v)) => Ok(Value::Bits(v.clone())),
        (Type::String, Term::Binary(v)) => Ok(Value::String(v.clone())),
        (Type::Bytes(Some(n)), Term::Binary(v)) if n.to_usize() == Some(v.len()) => {
            Ok(Value::Bytes(v.clone()))
        }
        (Type::Object(kind), _) => object(*kind, arg),
        (Type::Tuple(types), Term::Tuple(items)) => {
            if types.len() != items.len() {
                return Err(CodeError::WrongArity);
            }
            Ok(Value::Tuple(
                types
                    .iter()
                    .zip(items)
                    .map(|(t, v)| typed(t, v))
                    .collect::<Result<_, _>>()?,
            ))
        }
        // Native clauses match 'bool' and 'bytes'. Serialized signatures
        // contain 'boolean' and {bytes,any}, which do not match either tag.
        _ => Err(Error::InvalidValue.into()),
    }
}

fn argument(arg: &Term) -> Result<Value, CodeError> {
    match arg {
        Term::Integer(v) => Ok(Value::Integer(v.clone())),
        Term::Binary(v) => Ok(Value::String(v.clone())),
        Term::Atom("true") => Ok(Value::Boolean(true)),
        Term::Atom("false") => Ok(Value::Boolean(false)),
        Term::Atom("none") => Ok(Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 0,
            values: vec![],
        }),
        Term::List(items) => Ok(Value::List(arguments(items)?)),
        Term::Tuple(items) => match items.as_slice() {
            [
                Term::Atom("variant"),
                Term::List(arities),
                Term::Integer(tag),
                Term::Tuple(vals),
            ] => {
                let tag = tag.to_usize().ok_or(Error::InvalidValue)?;
                let arities = arities
                    .iter()
                    .map(|term| match term {
                        Term::Integer(n) if n < &BigInt::from(256) => Ok(n.clone()),
                        _ => Err(Error::InvalidValue),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if arities.get(tag).and_then(ToPrimitive::to_usize) != Some(vals.len()) {
                    return Err(Error::InvalidValue.into());
                }
                Ok(Value::Variant {
                    arities,
                    tag,
                    values: arguments(vals)?,
                })
            }
            [tag, v] => tagged(tag, v),
            _ => Ok(Value::Tuple(arguments(items)?)),
        },
        Term::Data(v) if matches!(v.as_ref(), Value::Map(_)) => Ok(v.as_ref().clone()),
        _ => Err(Error::InvalidValue.into()),
    }
}

fn tagged(tag: &Term, input: &Term) -> Result<Value, CodeError> {
    match (tag, input) {
        (Term::Atom("some"), v) => Ok(Value::Variant {
            arities: vec![0.into(), 1.into()],
            tag: 1,
            values: vec![argument(v)?],
        }),
        (Term::Type(ty), v) => typed(ty, v),
        (Term::Atom("bool"), v @ Term::Atom("true" | "false")) => argument(v),
        (Term::Atom("hash" | "bytes"), Term::Binary(v)) => Ok(Value::Bytes(v.clone())),
        (Term::Atom("signature"), v) => signature(v),
        (Term::Atom("integer"), v) => typed(&Type::Integer, v),
        (Term::Atom("string"), v) => typed(&Type::String, v),
        (Term::Atom("bits"), v) => typed(&Type::Bits, v),
        (Term::Atom("address"), v) => object(ObjectKind::Address, v),
        (Term::Atom("contract"), v) => object(ObjectKind::Contract, v),
        (Term::Atom("oracle"), v) => object(ObjectKind::Oracle, v),
        (Term::Atom("oracle_query"), v) => object(ObjectKind::OracleQuery, v),
        (Term::Atom("channel"), v) => object(ObjectKind::Channel, v),
        (Term::Tuple(spec), Term::Binary(v)) if matches!(spec.as_slice(), [Term::Atom("bytes"), Term::Integer(n)] if n.to_usize() == Some(v.len())) => {
            Ok(Value::Bytes(v.clone()))
        }
        (Term::Tuple(spec), Term::Tuple(items)) => {
            if let [Term::Atom("tuple"), Term::List(types)] = spec.as_slice() {
                if types.len() != items.len() {
                    return Err(CodeError::WrongArity);
                }
                return Ok(Value::Tuple(
                    types
                        .iter()
                        .zip(items)
                        .map(|(t, v)| tagged(t, v))
                        .collect::<Result<_, _>>()?,
                ));
            }
            Ok(Value::Tuple(vec![argument(tag)?, argument(input)?]))
        }
        _ => Ok(Value::Tuple(vec![argument(tag)?, argument(input)?])),
    }
}

fn arguments(items: &[Term]) -> Result<Vec<Value>, CodeError> {
    items.iter().map(argument).collect()
}

// <<I:256>> retains the low 256 bits even for negative or oversized inputs.
fn word(n: &BigInt) -> Vec<u8> {
    let bytes = n.to_signed_bytes_be();
    let tail = &bytes[bytes.len().saturating_sub(32)..];
    let mut result = vec![if n.sign() == Sign::Minus { 255 } else { 0 }; 32];
    result[32 - tail.len()..].copy_from_slice(tail);
    result
}

fn text(items: &[Term]) -> Result<Vec<u8>, CodeError> {
    items
        .iter()
        .map(|item| match item {
            Term::Integer(n) => n.to_u8().ok_or_else(|| Error::InvalidValue.into()),
            _ => Err(Error::InvalidValue.into()),
        })
        .collect()
}

// The original matches a literal list prefix before calling iolist_to_binary.
// Only the suffix may contain binary chunks or nested lists. The input walk
// in encode_arg / encode_calldata has already bounded the complete term.
fn object_text(items: &[Term], prefix: &[u8]) -> Result<Vec<u8>, CodeError> {
    fn append(items: &[Term], out: &mut Vec<u8>) -> Result<(), CodeError> {
        for item in items {
            match item {
                Term::Integer(n) => out.push(n.to_u8().ok_or(Error::InvalidValue)?),
                Term::Binary(bytes) => out.extend_from_slice(bytes),
                Term::List(list) => append(list, out)?,
                _ => return Err(Error::InvalidValue.into()),
            }
        }
        Ok(())
    }

    let (head, tail) = items
        .split_at_checked(prefix.len())
        .ok_or(Error::InvalidValue)?;
    let mut out = text(head)?;
    if out != prefix {
        return Err(Error::InvalidValue.into());
    }
    append(tail, &mut out)?;
    Ok(out)
}

fn decode(kind: ApiType, v: &[u8]) -> Result<Vec<u8>, CodeError> {
    let input = std::str::from_utf8(v).map_err(|_| Error::InvalidValue)?;
    api::decode_as(kind, input).map_err(|_| Error::InvalidValue.into())
}

fn signature(term: &Term) -> Result<Value, CodeError> {
    let bytes = match term {
        Term::Binary(v) if v.starts_with(b"sg_") => decode(ApiType::Signature, v)?,
        Term::List(v) => decode(ApiType::Signature, &text(v)?)?,
        Term::Binary(v) if v.len() == 64 => v.clone(),
        _ => return Err(Error::InvalidValue.into()),
    };
    Ok(Value::Bytes(bytes))
}

fn object(kind: ObjectKind, arg: &Term) -> Result<Value, CodeError> {
    use ObjectKind::*;
    let (prefix, api_kind) = match kind {
        Address => (b"ak_", ApiType::AccountPubkey),
        Contract => (b"ct_", ApiType::ContractPubkey),
        Oracle => (b"ok_", ApiType::OraclePubkey),
        OracleQuery => (b"ov_", ApiType::OracleQuery),
        Channel => (b"ch_", ApiType::Channel),
    };
    let bytes = match arg {
        Term::Integer(n) => word(n),
        // Native channel binaries are retained literally, unlike other IDs.
        Term::Binary(v) if kind == Channel && v.starts_with(prefix) => v.clone(),
        Term::Binary(v) if v.starts_with(prefix) => decode(api_kind, v)?,
        Term::Binary(v) if kind == Oracle || (kind != Channel && v.len() == 32) => v.clone(),
        Term::List(v) if matches!(kind, Contract | Oracle | OracleQuery) => {
            decode(api_kind, &object_text(v, prefix)?)?
        }
        Term::Tuple(parts) => match parts.as_slice() {
            [Term::Atom("id"), Term::Atom(tag), Term::Binary(v)]
                if matches!(
                    (kind, *tag),
                    (Address, "account") | (Oracle, "oracle") | (Channel, "channel")
                ) =>
            {
                v.clone()
            }
            _ => return Err(Error::InvalidValue.into()),
        },
        _ => return Err(Error::InvalidValue.into()),
    };
    Ok(Value::Object(kind, ObjectPayload::Bytes(bytes)))
}
