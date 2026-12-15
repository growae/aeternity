use ae_vm_fate::{
    Error, Limits,
    abi::{create_calldata, decode_vm_calldata, function_call},
    code::symbol_identifier,
    value::Value,
};
use std::collections::BTreeMap;

#[test]
fn textual_calls_match_the_original_assembler() {
    let cases: Vec<(String, Option<String>)> =
        serde_json::from_str(include_str!("fixtures/erlang_fate_text.json")).unwrap();
    let limits = Limits::default();
    let mut counts = (0, 0);
    for (source, expected) in cases {
        let result = function_call(&source, limits);
        match expected {
            Some(hex) => {
                let bytes = hex::decode(hex).unwrap();
                assert_eq!(result.as_deref(), Ok(bytes.as_slice()), "{source:?}");
                let (id, values) = decode_vm_calldata(&bytes, limits).unwrap();
                assert_eq!(
                    symbol_identifier(name(&source)).as_slice(),
                    id.as_slice(),
                    "{source:?}"
                );
                assert_eq!(
                    create_calldata(name(&source), values, limits).unwrap(),
                    bytes
                );
                counts.0 += 1;
            }
            None => {
                assert!(
                    matches!(result, Err(Error::InvalidValue | Error::InvalidMapKey)),
                    "{source:?} gave {result:?}"
                );
                counts.1 += 1;
            }
        }
    }
    assert_eq!(counts, (40, 58));
}

fn name(source: &str) -> &[u8] {
    source
        .split_once('(')
        .unwrap()
        .0
        .trim_matches(|c: char| c <= ' ' || c == '.')
        .as_bytes()
}

#[test]
fn duplicate_keys_keep_the_first_value_and_wire_order_comes_from_the_abi() {
    let limits = Limits::default();
    let integer = |n: i32| Value::Integer(n.into());
    let expected = Value::Map(BTreeMap::from([
        (integer(2), integer(10)),
        (integer(1), integer(4)),
        (Value::Boolean(false), integer(-1)),
    ]));
    let bytes = create_calldata(b"foo", vec![expected], limits).unwrap();
    for input in [
        "foo({2=>10,1=>4,0x2=>9,false=>-1,})",
        "foo({false=>-1,0x1=>4, 2=>10})",
    ] {
        assert_eq!(function_call(input, limits).unwrap(), bytes);
    }
    assert_eq!(
        function_call("foo({({})=>1})", limits),
        Err(Error::InvalidMapKey)
    );
}

#[test]
fn textual_input_and_abi_output_obey_limits() {
    let exact = Limits {
        max_depth: 2,
        max_nodes: 4,
        max_bytes: 8,
    };
    let call = "foo(1)";
    for small in [
        Limits {
            max_depth: 1,
            ..exact
        },
        Limits {
            max_nodes: 3,
            ..exact
        },
        Limits {
            max_bytes: 7,
            ..exact
        },
    ] {
        assert_eq!(function_call(call, small), Err(Error::ResourceLimit));
    }
    assert_eq!(function_call("foo(   1)", exact), Err(Error::ResourceLimit));
    assert_eq!(
        hex::encode(function_call(call, exact).unwrap()),
        "2b11b8fe9f7f1b02"
    );
    let limits = Limits::default();
    for over in [
        format!("foo({})", " ".repeat(64 * 1024)),
        format!("foo({})", "9".repeat(4097)),
        format!("foo({}0{})", "[".repeat(100), "]".repeat(100)),
    ] {
        assert_eq!(function_call(&over, limits), Err(Error::ResourceLimit));
    }
    // Even a discarded duplicate must be parsed and charged.
    let budget = Limits {
        max_nodes: 7,
        ..limits
    };
    assert_eq!(
        function_call("foo({1=>1,1=>2})", budget),
        Err(Error::ResourceLimit)
    );
    for invalid in ["", "x(-)", "x(0x)", "x(- 1)", "x(0x 1)", "x(1) trailing"] {
        assert_eq!(function_call(invalid, limits), Err(Error::InvalidValue));
    }
}
