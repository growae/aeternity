// aeser_contract_code:deserialize/1, aeserialization:decode_fields/2 and
// aeser_rlp:decode/1 at a1204df. The AEVM exposes their exception payloads.
use super::*;
use crate::rlp::{self, DecodeLimits, Rlp};
use ae_types::Unsigned;

/// Owned RLP terms for exceptions that outlive the contract tree read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Term {
    Binary(Vec<u8>),
    List(Vec<Term>),
}

fn terms(values: &[Rlp<'_>]) -> Vec<Term> {
    values.iter().map(term).collect()
}

fn term(value: &Rlp<'_>) -> Term {
    match value {
        Rlp::Bytes(b) => Term::Binary(b.to_vec()),
        Rlp::List(items) => Term::List(terms(items)),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exception {
    Atom(&'static str),
    BadMatch(Term),
    Trailing {
        decoded: Term,
        input: Vec<u8>,
        tail: Vec<u8>,
    },
    IllegalCodeObject {
        tag: ObjectTag,
        version: Unsigned,
        fields: Vec<Term>,
    },
    IllegalTemplateOrValues {
        template: Vec<Field>,
        values: Vec<Term>,
    },
    IllegalField {
        field: Field,
        value: Term,
        offending_type: FieldType,
        offending_value: Term,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    Exception(Box<Exception>),
    Codec(ObjectError),
}

impl From<Exception> for DecodeError {
    fn from(e: Exception) -> Self {
        Self::Exception(Box::new(e))
    }
}

fn rlp_failure(failure: rlp::DecodeFailure<'_>) -> DecodeError {
    use rlp::DecodeError::*;
    match (failure.error, failure.remainder) {
        (EmptyInput, _) => Exception::Atom("function_clause").into(),
        (LeadingZeroLength, _) => Exception::Atom("leading_zeroes_in_size").into(),
        (Truncated | LengthOverflow, Some(bytes)) => {
            Exception::BadMatch(Term::Binary(bytes.to_vec())).into()
        }
        _ => DecodeError::Codec(ObjectError::Rlp(failure.error)),
    }
}

// The outer field and the innermost failing type/value both appear in the
// exception. Follow the same list and tuple traversal as the schema decoder.
fn offending(kind: &FieldType, value: &Rlp<'_>) -> Option<(FieldType, Term)> {
    match (kind, value) {
        (FieldType::List(item), Rlp::List(vs)) => vs.iter().find_map(|v| offending(item, v)),
        (FieldType::Tuple(types), Rlp::List(vs)) if types.len() == vs.len() => {
            types.iter().zip(vs).find_map(|(t, v)| offending(t, v))
        }
        _ => object::decode_field(kind, value)
            .is_err()
            .then(|| (kind.clone(), term(value))),
    }
}

fn decode(field: &Field, raw: &Rlp<'_>) -> Result<Value, DecodeError> {
    object::decode_field(&field.kind, raw).map_err(|error| {
        let Some((offending_type, offending_value)) = offending(&field.kind, raw) else {
            return DecodeError::Codec(error);
        };
        Exception::IllegalField {
            field: field.clone(),
            value: term(raw),
            offending_type,
            offending_value,
        }
        .into()
    })
}

fn number(name: &str, raw: &Rlp<'_>) -> Result<Unsigned, DecodeError> {
    match decode(
        &Field {
            name: name.into(),
            kind: FieldType::Integer,
        },
        raw,
    )? {
        Value::Integer(i) => Ok(i),
        _ => Err(DecodeError::Codec(ObjectError::WrongType)),
    }
}

impl SophiaCode {
    /// Decode a wrapper for a caller that observes native errors. The ordinary
    /// object decoder can reject counts first. Here field order is observable.
    pub fn decode_detailed(bytes: &[u8], limits: DecodeLimits) -> Result<Self, DecodeError> {
        let decoded = rlp::decode_one_detailed(bytes, limits).map_err(rlp_failure)?;
        if !decoded.tail.is_empty() {
            return Err(Exception::Trailing {
                decoded: term(&decoded.value),
                input: bytes.to_vec(),
                tail: decoded.tail.to_vec(),
            }
            .into());
        }
        let Rlp::List(ref all) = decoded.value else {
            return Err(Exception::BadMatch(term(&decoded.value)).into());
        };
        let [tag, vsn, rest @ ..] = all.as_slice() else {
            return Err(Exception::BadMatch(term(&decoded.value)).into());
        };
        // deserialize_tag_and_vsn decodes both integers before rev_tag.
        let tag = number("tag", tag)?;
        let vsn = number("vsn", vsn)?;
        let tag = tag
            .to_u64()
            .ok()
            .and_then(|n| ObjectTag::try_from(n).ok())
            .ok_or(Exception::Atom("function_clause"))?;
        let version = match (tag, vsn.to_u64()) {
            (ObjectTag::CompilerSophia, Ok(v @ 1..=3)) => v as u8,
            _ => {
                return Err(Exception::IllegalCodeObject {
                    tag,
                    version: vsn,
                    fields: terms(rest),
                }
                .into());
            }
        };
        let template = schema(version).map_err(DecodeError::Codec)?;
        let mut fields = Vec::with_capacity(template.len());
        for (field, raw) in template.iter().zip(rest) {
            fields.push((field.name.clone(), decode(field, raw)?));
        }
        if template.len() != rest.len() {
            let n = fields.len();
            return Err(Exception::IllegalTemplateOrValues {
                template: template[n..].to_vec(),
                values: terms(&rest[n..]),
            }
            .into());
        }
        Self::from_fields(version, fields).map_err(DecodeError::Codec)
    }
}
