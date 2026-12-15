use ae_vm_fate::{
    Error, Limits,
    abi::{ConvertedArgument, encode_raw_arg},
    code::CodeError,
    diagnostic::Term,
    encoding,
    maps::order::{Mixing, WordSize, raw::Profile},
    value::Value,
};
use serde_json::Value as Json;
use std::{borrow::Cow, collections::BTreeMap, sync::LazyLock};

#[path = "support/raw_argument.rs"]
mod raw_argument;
use raw_argument::raw;

static ORIGINAL: LazyLock<Json> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_fate_channel_terms.json")).unwrap()
});

fn rows() -> &'static [Json] {
    ORIGINAL["rows"].as_array().unwrap()
}

fn row(name: &str) -> &'static Json {
    rows().iter().find(|r| r["name"] == name).unwrap()
}

fn convert(input: &Term<'_>, limits: Limits) -> Result<ConvertedArgument, CodeError> {
    let p = Profile::new(WordSize::Bits64, Mixing::Jenkins, BTreeMap::new()).unwrap();
    encode_raw_arg(input, &p, limits)
}

fn atom(s: &'static str) -> Term<'static> {
    Term::Atom(Cow::Borrowed(s))
}

fn integer(n: impl Into<num_bigint::BigInt>) -> Term<'static> {
    Term::Integer(Cow::Owned(n.into()))
}

// Expose converted terms as OTP data for exact, bit-preserving comparisons.
// The fixture already contains the original winners and the expanded variants.
fn native(data: &ConvertedArgument) -> Term<'static> {
    use ConvertedArgument::*;
    let fields = |values: &[ConvertedArgument]| values.iter().map(native).collect::<Vec<_>>();
    match data {
        Data(Value::Integer(n)) => integer(n.clone()),
        Data(other) => panic!("unexpected converted scalar {other:?}"),
        ChannelList(chars) => Term::Tuple(vec![
            atom("channel"),
            Term::List(chars.iter().cloned().map(integer).collect()),
        ]),
        ChannelTerm(payload) => Term::Tuple(vec![atom("channel"), payload.as_term().clone()]),
        Tuple(values) => Term::Tuple(vec![atom("tuple"), Term::Tuple(fields(values))]),
        List(values) => Term::List(fields(values)),
        Map(pairs) => Term::Map(pairs.iter().map(|(k, v)| (native(k), native(v))).collect()),
        Variant {
            arities,
            tag,
            values,
        } => Term::Tuple(vec![
            atom("variant"),
            Term::List(arities.iter().cloned().map(integer).collect()),
            integer(*tag),
            Term::Tuple(fields(values)),
        ]),
    }
}

fn check_converted(data: &ConvertedArgument, row: &Json) {
    let actual = native(data);
    let expected = raw(&row["converted"], false);
    if let (Term::Map(x), Term::Map(y)) = (&actual, &expected) {
        // Rust uses an identity order internally. Compare entire native
        // key/value pairs, including the sign of any floating-point zero.
        assert_eq!(x.len(), y.len(), "{}", row["name"]);
        for pair in y {
            assert!(x.contains(pair), "{} missing {pair:?}", row["name"]);
        }
    } else {
        assert_eq!(actual, expected, "{}", row["name"]);
    }
}

#[test]
fn opaque_channel_payloads_match_native_terms_through_wire_rejection() {
    let mut invalid = 0;
    let mut map_keys = 0;
    for item in rows().iter().filter(|r| r["wire_error"].is_string()) {
        let error = match item["wire_error"].as_str().unwrap() {
            "function_clause" => {
                invalid += 1;
                Error::InvalidValue
            }
            "map_as_key_in_map" => {
                map_keys += 1;
                Error::InvalidMapKey
            }
            other => panic!("unrecognized native failure {other}"),
        };
        for reverse in [false, true] {
            let converted = convert(&raw(&item["input"], reverse), Limits::default()).unwrap();
            check_converted(&converted, item);
            assert_eq!(
                converted.into_value().unwrap_err(),
                CodeError::Data(error),
                "{}",
                item["name"]
            );
        }
    }
    assert_eq!((invalid, map_keys), (34, 3));
}

#[test]
fn replacing_an_opaque_channel_before_serialization_matches_native_bytes() {
    let mut count = 0;
    let limits = Limits::default();
    for item in rows().iter().filter(|r| r["wire"].is_string()) {
        let wire = hex::decode(item["wire"].as_str().unwrap()).unwrap();
        for reverse in [false, true] {
            let converted = convert(&raw(&item["input"], reverse), limits).unwrap();
            let value = converted.into_value().unwrap();
            assert_eq!(
                encoding::encode(&value, limits).unwrap(),
                wire,
                "{}",
                item["name"]
            );
        }
        count += 1;
    }
    assert_eq!(count, 9);
}

#[test]
fn prefix_and_outer_constructor_errors_still_reject_before_alias_collapse() {
    let mut count = 0;
    for item in rows().iter().filter(|r| r["conversion_error"].is_string()) {
        for reverse in [false, true] {
            let result = convert(&raw(&item["input"], reverse), Limits::default());
            assert_eq!(
                result,
                Err(CodeError::Data(Error::InvalidValue)),
                "{}",
                item["name"]
            );
        }
        count += 1;
    }
    assert_eq!(count, 9);
    assert_eq!(rows().len(), 55);
}

#[test]
fn segmented_cons_cells_normalize_to_native_list_and_tail_identity() {
    for name in [
        "proper_control",
        "atom_element",
        "integer_tail",
        "nested_improper",
    ] {
        let item = row(name);
        let Term::Tuple(mut fields) = raw(&item["input"], false) else {
            panic!()
        };
        let (mut heads, tail) = match fields.pop().unwrap() {
            Term::List(heads) => (heads, Box::new(Term::List(vec![]))),
            Term::Improper(heads, tail) => (heads, tail),
            _ => panic!(),
        };
        let rest = heads.split_off(1);
        fields.push(Term::Improper(heads, Box::new(Term::Improper(rest, tail))));
        let converted = convert(&Term::Tuple(fields), Limits::default()).unwrap();
        check_converted(&converted, item);
    }
}

#[test]
fn opaque_channels_share_map_validation_and_retryable_input_limits() {
    let limits = Limits::default();
    let input = raw(&row("opaque_children")["input"], true);
    for tight in [
        Limits {
            max_nodes: 8,
            ..limits
        },
        Limits {
            max_bytes: 16,
            ..limits
        },
        Limits {
            max_depth: 2,
            ..limits
        },
    ] {
        assert_eq!(
            convert(&input, tight),
            Err(CodeError::Data(Error::ResourceLimit))
        );
    }
    check_converted(&convert(&input, limits).unwrap(), row("opaque_children"));
    let channel = |x| {
        Term::Tuple(vec![
            atom("channel"),
            Term::List(vec![integer(99), integer(104), integer(95), x]),
        ])
    };
    let duplicate = Term::Map(vec![(integer(1), integer(2)), (integer(1), integer(3))]);
    assert_eq!(
        convert(&channel(duplicate), limits),
        Err(CodeError::Data(Error::InvalidMapKey))
    );
    for malformed in [
        Term::FloatBits(f64::NAN.to_bits()),
        Term::FloatBits(f64::INFINITY.to_bits()),
        Term::Bitstring {
            bytes: Cow::Borrowed(&[1u8][..]),
            tail_bits: 1,
        },
    ] {
        assert_eq!(
            convert(&channel(malformed), limits),
            Err(CodeError::Data(Error::InvalidValue))
        );
    }
}
