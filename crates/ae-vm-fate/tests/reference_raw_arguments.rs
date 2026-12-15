use ae_vm_fate::{
    Error, Limits,
    abi::{ConvertedArgument, encode_raw_arg},
    code::CodeError,
    diagnostic::Term,
    encoding,
    maps::{
        Traversal,
        order::{Mixing, WordSize, raw::Profile},
    },
    value::Value,
};
use serde_json::Value as Json;
use std::{borrow::Cow, collections::BTreeMap, sync::LazyLock};

static ORIGINAL: LazyLock<Json> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_fate_raw_arguments.json")).unwrap()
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

fn profile(with_atom: bool) -> Profile {
    let p = &ORIGINAL["profile"];
    assert_eq!(p["word_size"], 64);
    let atoms = if with_atom {
        BTreeMap::from([(
            "integer".into(),
            p["integer_index"].as_u64().unwrap() as u32,
        )])
    } else {
        BTreeMap::new()
    };
    let zero = Term::Integer(Cow::Owned(0.into()));
    let candidates: Vec<_> = [Mixing::Crc32c, Mixing::Jenkins]
        .into_iter()
        .map(|m| Profile::new(WordSize::Bits64, m, atoms.clone()).unwrap())
        .filter(|q| {
            u64::from(q.hash(&zero, Limits::default()).unwrap()) == p["hash_zero"].as_u64().unwrap()
        })
        .collect();
    assert_eq!(candidates.len(), 1);
    candidates.into_iter().next().unwrap()
}

fn encode(
    case: &Json,
    reverse: bool,
    p: &Profile,
    limits: Limits,
) -> Result<ConvertedArgument, CodeError> {
    encode_raw_arg(&raw(&case["input"], reverse), p, limits)
}

#[test]
fn original_map_values_and_wire_bytes_survive_reversed_raw_entries() {
    let p = profile(true);
    let limits = Limits::default();
    let mut count = 0;
    for item in rows().iter().filter(|q| q["wire"].is_string()) {
        let expected = hex::decode(item["wire"].as_str().unwrap()).unwrap();
        for reverse in [false, true] {
            let converted = encode(item, reverse, &p, limits).unwrap();
            let value = converted.into_value().unwrap();
            assert_eq!(
                encoding::encode(&value, limits).unwrap(),
                expected,
                "{}",
                item["name"]
            );
            assert_eq!(encoding::decode(&expected, limits).unwrap(), value);
        }
        count += 1;
    }
    assert_eq!(count, 22);
}

#[test]
fn raw_otp_traversal_selects_the_final_alias_across_the_flat_map_boundary() {
    let p = profile(true);
    let limits = Limits::default();
    for size in [30, 31, 32, 33, 34, 40, 64, 65] {
        let case = row(&format!("pairs_{size}"));
        let Term::Map(entries) = raw(&case["input"], true) else {
            panic!()
        };
        let keys: Vec<_> = entries.iter().map(|(k, _)| k).collect();
        let (order, _) = p.indices(&keys, Traversal::ToList, limits).unwrap();
        // The fixture contains the exact sequence emitted by maps:to_list.
        assert_eq!(order, (0..entries.len()).rev().collect::<Vec<_>>());
        let Value::Map(values) = encode(case, true, &p, limits)
            .unwrap()
            .into_value()
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(values.len(), (size as usize).div_ceil(2));
        let winner = if size <= 32 { 4 } else { 3 };
        assert_eq!(
            values[&Value::Integer(1.into())],
            Value::Integer(winner.into())
        );
    }
    let missing = profile(false);
    assert!(encode(row("pairs_32"), true, &missing, limits).is_ok());
    assert_eq!(
        encode(row("pairs_33"), true, &missing, limits),
        Err(CodeError::Data(Error::InvalidOrderProfile))
    );
}

fn channel_text(term: &Json) -> ConvertedArgument {
    assert_eq!(term[1][0][1], "channel");
    let chars = term[1][1][1]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c[1].as_str().unwrap().parse().unwrap())
        .collect();
    ConvertedArgument::ChannelList(chars)
}

#[test]
fn list_channels_survive_conversion_until_the_wire_or_an_overwriting_alias() {
    let p = profile(true);
    for name in [
        "channel_list",
        "channel_unicode",
        "channel_list_map",
        "retained_channel",
    ] {
        let case = row(name);
        assert_eq!(case["wire_error"], "function_clause");
        let expected = &case["converted"];
        let expected = if expected[0] == "m" {
            ConvertedArgument::Map(BTreeMap::from([(
                ConvertedArgument::Data(Value::Integer(1.into())),
                channel_text(&expected[1][0][1]),
            )]))
        } else {
            channel_text(expected)
        };
        let converted = encode(case, true, &p, Limits::default()).unwrap();
        assert_eq!(converted, expected, "{name}");
        assert_eq!(
            converted.into_value(),
            Err(CodeError::Data(Error::InvalidValue))
        );
    }
    let ok = encode(row("overwritten_channel"), true, &p, Limits::default()).unwrap();
    assert_eq!(
        ok.into_value().unwrap(),
        Value::Map(BTreeMap::from([(
            Value::Integer(1.into()),
            Value::Integer(0.into())
        )]))
    );
}

#[test]
fn invalid_inputs_fail_before_collapse_but_map_keys_fail_at_serialization() {
    let p = profile(true);
    let limits = Limits::default();
    for name in ["invalid_hidden", "invalid_nested", "channel_bad"] {
        let case = row(name);
        assert!(case["conversion_error"].is_string());
        assert_eq!(
            encode(case, true, &p, limits),
            Err(CodeError::Data(Error::InvalidValue))
        );
    }
    for name in ["empty_map_key", "nested_alias"] {
        let case = row(name);
        assert_eq!(case["wire_error"], "map_as_key_in_map");
        let v = encode(case, true, &p, limits)
            .unwrap()
            .into_value()
            .unwrap();
        let Value::Map(entries) = &v else { panic!() };
        assert_eq!(entries.len(), 1);
        if name == "nested_alias" {
            assert_eq!(entries.values().next(), Some(&Value::Integer(2.into())));
        }
        assert_eq!(encoding::encode(&v, limits), Err(Error::InvalidMapKey));
    }
}

#[test]
fn duplicate_input_keys_and_exhausted_budgets_are_distinct_and_retryable() {
    let p = profile(true);
    let limits = Limits::default();
    let Term::Map(mut entries) = raw(&row("integer_alias")["input"], true) else {
        panic!()
    };
    entries.push(entries[0].clone());
    assert_eq!(
        encode_raw_arg(&Term::Map(entries), &p, limits),
        Err(CodeError::Data(Error::InvalidMapKey))
    );
    let nested = raw(&row("nested_large")["input"], true);
    for tight in [
        Limits {
            max_nodes: 20,
            ..limits
        },
        Limits {
            max_bytes: 32,
            ..limits
        },
        Limits {
            max_depth: 1,
            ..limits
        },
    ] {
        assert_eq!(
            encode_raw_arg(&nested, &p, tight),
            Err(CodeError::Data(Error::ResourceLimit))
        );
    }
    assert!(encode_raw_arg(&nested, &p, limits).is_ok());
}
