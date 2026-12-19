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

static ORIGINAL: LazyLock<Json> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_fate_nested_arguments.json")).unwrap()
});

fn rows() -> &'static [Json] {
    ORIGINAL["rows"].as_array().unwrap()
}

fn row(name: &str) -> &'static Json {
    rows().iter().find(|r| r["name"] == name).unwrap()
}

#[path = "support/raw_argument.rs"]
mod raw_argument;
use raw_argument::raw;

fn profile() -> Profile {
    // The native inputs only contain small flat maps, below the OTP HAMT threshold.
    Profile::new(WordSize::Bits64, Mixing::Jenkins, BTreeMap::new()).unwrap()
}

fn convert(item: &Json, reverse: bool) -> Result<ConvertedArgument, CodeError> {
    encode_raw_arg(&raw(&item["input"], reverse), &profile(), Limits::default())
}

// Read the original *converted* term, without repeating the input grammar or
// deciding which spelling of an aliased key wins.
fn expected(j: &Json) -> ConvertedArgument {
    use ConvertedArgument::*;
    let fields = |v: &Json| {
        v[1].as_array()
            .unwrap()
            .iter()
            .map(expected)
            .collect::<Vec<_>>()
    };
    let integers = |v: &Json| {
        v[1].as_array()
            .unwrap()
            .iter()
            .map(|n| {
                assert_eq!(n[0], "i");
                n[1].as_str()
                    .unwrap()
                    .parse::<num_bigint::BigInt>()
                    .unwrap()
            })
            .collect::<Vec<_>>()
    };
    match j[0].as_str().unwrap() {
        "i" => Data(Value::Integer(j[1].as_str().unwrap().parse().unwrap())),
        "l" => List(fields(j)),
        "m" => Map(j[1]
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| (expected(&pair[0]), expected(&pair[1])))
            .collect()),
        "t" => {
            let t = &j[1];
            match t[0][1].as_str().unwrap() {
                "channel" => {
                    assert_eq!(t[1][0], "l");
                    ChannelList(integers(&t[1]))
                }
                "tuple" => Tuple(fields(&t[1])),
                "variant" => Variant {
                    arities: integers(&t[1]),
                    tag: t[2][1].as_str().unwrap().parse().unwrap(),
                    values: fields(&t[3]),
                },
                other => panic!("unrecognized converted tuple {other}"),
            }
        }
        other => panic!("unrecognized converted term {other}"),
    }
}

#[test]
fn nested_channel_lists_retain_converted_shape_and_native_key_winners() {
    let mut count = 0;
    for item in rows()
        .iter()
        .filter(|r| r["wire_error"] == "function_clause")
    {
        let native = expected(&item["converted"]);
        for reverse in [false, true] {
            let converted = convert(item, reverse).unwrap();
            assert_eq!(converted, native, "{}", item["name"]);
            assert_eq!(
                converted.into_value(),
                Err(CodeError::Data(Error::InvalidValue))
            );
        }
        count += 1;
    }
    assert_eq!(count, 14);
}

#[test]
fn overwritten_nested_channels_and_mixed_controls_match_original_wire() {
    let mut count = 0;
    for item in rows().iter().filter(|r| r["wire"].is_string()) {
        let wire = hex::decode(item["wire"].as_str().unwrap()).unwrap();
        for reverse in [false, true] {
            let value = convert(item, reverse).unwrap().into_value().unwrap();
            assert_eq!(
                encoding::encode(&value, Limits::default()).unwrap(),
                wire,
                "{}",
                item["name"]
            );
        }
        count += 1;
    }
    assert_eq!(count, 11);
    let control = convert(row("mixed_control"), false).unwrap();
    for name in ["mixed_binary", "mixed_sibling"] {
        let ConvertedArgument::Tuple(fields) = convert(row(name), true).unwrap() else {
            panic!()
        };
        assert_eq!(fields[0], control);
    }
}

#[test]
fn constructor_errors_precede_alias_collapse_and_invalid_map_keys_follow_it() {
    let mut count = 0;
    for item in rows().iter().filter(|r| r["conversion_error"].is_string()) {
        let error = if item["name"] == "wrong_tuple" {
            CodeError::WrongArity
        } else {
            CodeError::Data(Error::InvalidValue)
        };
        for reverse in [false, true] {
            assert_eq!(
                convert(item, reverse).unwrap_err(),
                error,
                "{}",
                item["name"]
            );
        }
        count += 1;
    }
    assert_eq!(count, 5);
    let item = row("alias_after_inner_replaced");
    assert_eq!(item["wire_error"], "map_as_key_in_map");
    let converted = convert(item, true).unwrap();
    assert_eq!(converted, expected(&item["converted"]));
    let value = converted.into_value().unwrap();
    assert_eq!(
        encoding::encode(&value, Limits::default()),
        Err(Error::InvalidMapKey)
    );
    assert_eq!(rows().len(), 31);
}

#[test]
fn aggregate_output_budget_includes_option_metadata_and_remains_retryable() {
    let p = profile();
    let none = || Term::Atom(Cow::Borrowed("none"));
    let input = Term::List(vec![none(), none()]);
    // The input has three nodes. The two normalized options each have
    // two extra arities, one level deeper than the original atoms.
    let exact = Limits {
        max_depth: 2,
        max_nodes: 7,
        max_bytes: 8,
    };
    for tight in [
        Limits {
            max_depth: 1,
            ..exact
        },
        Limits {
            max_nodes: 6,
            ..exact
        },
    ] {
        assert_eq!(
            encode_raw_arg(&input, &p, tight),
            Err(CodeError::Data(Error::ResourceLimit))
        );
    }
    assert!(encode_raw_arg(&input, &p, exact).is_ok());
    let nested = raw(&row("nested_option")["input"], false);
    assert_eq!(
        encode_raw_arg(
            &nested,
            &p,
            Limits {
                max_depth: 2,
                ..Limits::default()
            }
        ),
        Err(CodeError::Data(Error::ResourceLimit))
    );
    assert_eq!(
        encode_raw_arg(&nested, &p, Limits::default()).unwrap(),
        expected(&row("nested_option")["converted"])
    );
}

#[test]
fn raw_option_fields_in_typed_tuples_match_original_bytes() {
    let atom = |s: &'static str| Term::Atom(Cow::Borrowed(s));
    let spec = |fields| Term::Tuple(vec![atom("tuple"), Term::List(fields)]);
    let zipped = Term::Tuple(vec![
        spec(vec![atom("some"), atom("integer")]),
        Term::Tuple(vec![
            Term::Tuple(vec![atom("some"), atom("none")]),
            Term::Integer(Cow::Owned(42.into())),
        ]),
    ]);
    let nested = Term::Tuple(vec![
        spec(vec![atom("bool"), spec(vec![atom("some")])]),
        Term::Tuple(vec![atom("false"), Term::Tuple(vec![atom("none")])]),
    ]);
    let limits = Limits::default();
    for (input, wire) in [
        (zipped, "2BAF820001011BAF820001011BAF820001003F54"),
        (nested, "2B7F1BAF820001011BAF820001003F"),
    ] {
        let value = encode_raw_arg(&input, &profile(), limits)
            .unwrap()
            .into_value()
            .unwrap();
        assert_eq!(
            encoding::encode(&value, limits).unwrap(),
            hex::decode(wire).unwrap()
        );
    }
    let unpaired = Term::Tuple(vec![
        spec(vec![atom("some")]),
        Term::Tuple(vec![atom("none"), Term::Integer(Cow::Owned(42.into()))]),
    ]);
    assert_eq!(
        encode_raw_arg(&unpaired, &profile(), limits),
        Err(CodeError::WrongArity)
    );
    assert_eq!(
        encode_raw_arg(&atom("some"), &profile(), limits),
        Err(CodeError::Data(Error::InvalidValue))
    );
}
