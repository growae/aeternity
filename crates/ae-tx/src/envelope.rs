// aetx_sign:deserialize_from_binary uses aeserialization:decode_fields
// before checking the object identifier, version and signature lengths.
use super::signed::decode_parts;
use crate::Error;
use ae_codec::rlp::{self, DecodeLimits, Rlp};
use ae_types::Unsigned;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Integer,
    Binaries,
    Binary,
}

pub type Field = (&'static str, Kind);
pub const TEMPLATE: &[Field] = &[
    ("tag", Kind::Integer),
    ("vsn", Kind::Integer),
    ("signatures", Kind::Binaries),
    ("transaction", Kind::Binary),
];

// Borrow the binaries in the exact signed frame. In particular a nested
// template mismatch concerns the remaining fields of that frame alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure<'a> {
    IllegalTemplateOrValues {
        remaining: &'static [Field],
        values: Rlp<'a>,
    },
    IllegalField {
        field: Field,
        value: Rlp<'a>,
        expected: Kind,
        offending: Rlp<'a>,
    },
    IllegalSerialization {
        tag: Unsigned,
        version: Unsigned,
        decoded: Vec<Rlp<'a>>,
        input: &'a [u8],
    },
}

// Return the normal decoder's failure together with the corresponding OTP
// term, when the failure came from this envelope. Never descend into the
// transaction or use this diagnostic as a substitute for admission.
pub fn diagnose(bytes: &[u8], limits: DecodeLimits) -> Option<(Error, Failure<'_>)> {
    let error = decode_parts(bytes, limits).err()?;
    let decoded = rlp::decode_with_limits(bytes, limits).ok()?;
    Some((error, reason(bytes, decoded)?))
}

fn reason<'a>(input: &'a [u8], decoded: Rlp<'a>) -> Option<Failure<'a>> {
    use Failure::*;
    use Rlp::{Bytes, List};
    let List(mut fields) = decoded else {
        return Some(IllegalTemplateOrValues {
            remaining: TEMPLATE,
            values: decoded,
        });
    };
    for (pos, (&field, value)) in TEMPLATE.iter().zip(&fields).enumerate() {
        let (expected, offending) = match (field.1, value) {
            (Kind::Integer, Bytes(b)) if b.len() <= 1 || b[0] != 0 => continue,
            (Kind::Binaries, List(signatures)) => {
                let Some(bad) = signatures.iter().find(|x| !matches!(x, Bytes(_))) else {
                    continue;
                };
                (Kind::Binary, bad)
            }
            (Kind::Binary, Bytes(_)) => continue,
            _ => (field.1, value),
        };
        let offending = offending.clone();
        return Some(IllegalField {
            field,
            value: fields.swap_remove(pos),
            expected,
            offending,
        });
    }
    if fields.len() != TEMPLATE.len() {
        let split = fields.len().min(TEMPLATE.len());
        return Some(IllegalTemplateOrValues {
            remaining: &TEMPLATE[split..],
            values: List(fields.split_off(split)),
        });
    }
    let [Bytes(tag), Bytes(version), _, _] = fields.as_slice() else {
        return None;
    };
    let tag = Unsigned::from_field_bytes(tag).ok()?;
    let version = Unsigned::from_field_bytes(version).ok()?;
    if tag == Unsigned::from(ae_codec::object::ObjectTag::SignedTx as u64) && version == 1.into() {
        return None;
    }
    Some(IllegalSerialization {
        tag,
        version,
        decoded: fields,
        input,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn envelope_diagnostics_stop_at_the_transaction_and_respect_decode_limits() {
        let version = &[0xc4, 11, 2, 0xc0, 3];
        let opts = DecodeLimits::default();
        let (cause, term) = diagnose(version, opts).unwrap();
        assert_eq!(
            cause,
            Error::Object(ae_codec::object::ObjectError::WrongVersion)
        );
        assert!(matches!(term,Failure::IllegalSerialization{input,..} if input==version));
        for limits in [
            DecodeLimits {
                max_input_bytes: 4,
                ..opts
            },
            DecodeLimits {
                max_items: 2,
                ..opts
            },
            DecodeLimits {
                max_depth: 0,
                ..opts
            },
        ] {
            assert!(diagnose(version, limits).is_none());
        }
        assert!(diagnose(&[0xc4, 11, 1, 0xc0, 3], opts).is_none());
        // Valid schema, wrong signature length. The size check has its own reason.
        assert!(diagnose(&[0xc5, 11, 1, 0xc1, 2, 3], opts).is_none());
        assert!(diagnose(&[0xc5, 11, 1, 0xc0], opts).is_none());
    }
}
