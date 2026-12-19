use ae_codec::api::{self, ApiType};
use ae_vm_fate::{
    Error, Limits,
    abi::{decode_vm_calldata, encode_arg},
    code::{Code, CodeError, Function},
    encoding,
    native::Term::{self, Atom, Binary, List, Tuple},
    types::Type,
    value::{ObjectKind, ObjectPayload, Value},
};
use num_bigint::BigInt;
use serde_json::Value as Json;
use std::sync::LazyLock;

static ORIGINAL: LazyLock<Json> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_fate_arguments.json")).unwrap()
});
fn original(key: &str) -> Vec<u8> {
    hex::decode(ORIGINAL[key]["ok"].as_str().unwrap()).unwrap()
}
fn rejected<T: std::fmt::Debug>(key: &str, value: Result<T, CodeError>, error: CodeError) {
    assert!(ORIGINAL[key]["error"].is_string());
    assert_eq!(value.unwrap_err(), error, "{key}");
}
fn n(i: i32) -> Term {
    Term::number(i)
}
fn tag(name: &'static str, v: Term) -> Term {
    Term::tagged(name, vec![v])
}
fn word(last: u8, width: usize) -> Term {
    let mut bytes = vec![0; width];
    bytes[width - 1] = last;
    Binary(bytes)
}
fn code(arguments: Vec<Type>) -> Code {
    let mut c = Code::default();
    c.insert_function(
        b"probe",
        Function {
            arguments,
            attributes: vec![],
            returns: Type::Integer,
            blocks: Default::default(),
        },
    )
    .unwrap();
    // The function table alone identifies the declared signature.
    c.symbols = Value::Map(Default::default());
    c
}
fn tuple_type(fields: Vec<Term>) -> Term {
    tag("tuple", List(fields))
}
fn fixed(len: i32) -> Term {
    tag("bytes", n(len))
}
fn arg(term: &Term) -> Result<Value, CodeError> {
    encode_arg(term, Limits::default())
}

#[test]
fn caller_terms_match_original_options_variants_tuples_and_objects() {
    let composite = Term::tagged(
        "variant",
        vec![
            List(vec![n(0), n(2)]),
            n(1),
            Tuple(vec![
                tag("some", tag("address", n(-2))),
                List(vec![
                    tag("bits", n(-8)),
                    tag("bytes", Binary(vec![1, 2])),
                    Atom("true"),
                ]),
            ]),
        ],
    );
    let tuple = Tuple(vec![
        tuple_type(vec![Atom("integer"), fixed(3), Atom("string")]),
        Tuple(vec![
            n(-100),
            Binary(vec![1, 0, 3]),
            Binary(b"abc".to_vec()),
        ]),
    ]);
    for (name, input) in [
        ("none", Atom("none")),
        ("some", tag("some", tag("some", Atom("none")))),
        ("composite", composite),
        ("tuple", tuple),
        ("negative", tag("address", n(-9))),
        (
            "over",
            tag(
                "contract",
                Term::Integer((BigInt::from(1) << 260usize) + 17),
            ),
        ),
        ("oracle", tag("oracle", Binary(vec![1, 2, 3]))),
        ("query", tag("oracle_query", n(2))),
        ("channel", tag("channel", Binary(b"ch_any".to_vec()))),
        (
            "channel_id",
            tag(
                "channel",
                Term::tagged("id", vec![Atom("channel"), word(11, 32)]),
            ),
        ),
        ("bool", tag("bool", Atom("true"))),
        ("signature", tag("signature", word(10, 64))),
        ("binary", Binary(vec![2, 3, 4])),
        ("hash", tag("hash", Binary(vec![2, 3, 4]))),
    ] {
        let v = arg(&input).unwrap();
        assert_eq!(
            encoding::encode(&v, Limits::default()).unwrap(),
            original(name),
            "{name}"
        );
    }
}

#[test]
fn zipped_tuple_option_tags_match_original_caller_conversion() {
    let zipped = Tuple(vec![
        tuple_type(vec![Atom("some"), Atom("integer")]),
        Tuple(vec![tag("some", Atom("none")), n(42)]),
    ]);
    let nested = Tuple(vec![
        tuple_type(vec![Atom("bool"), tuple_type(vec![Atom("some")])]),
        Tuple(vec![Atom("false"), Tuple(vec![Atom("none")])]),
    ]);
    for (input, wire) in [
        (zipped, "2BAF820001011BAF820001011BAF820001003F54"),
        (nested, "2B7F1BAF820001011BAF820001003F"),
    ] {
        assert_eq!(
            encoding::encode(&arg(&input).unwrap(), Limits::default()).unwrap(),
            hex::decode(wire).unwrap()
        );
    }

    assert_eq!(
        arg(&Atom("some")),
        Err(CodeError::Data(Error::InvalidValue))
    );
    let unpaired = Tuple(vec![
        tuple_type(vec![Atom("some")]),
        Tuple(vec![Atom("none"), n(42)]),
    ]);
    assert_eq!(arg(&unpaired), Err(CodeError::WrongArity));
}

#[test]
fn native_argument_clause_boundaries_are_preserved() {
    for (name, input) in [
        ("channel_raw", tag("channel", word(11, 32))),
        ("boolean", tag("boolean", Atom("true"))),
        (
            "bytes_any",
            Tuple(vec![tag("bytes", Atom("any")), Binary(vec![1, 2])]),
        ),
        (
            "bad_arity",
            Term::tagged(
                "variant",
                vec![List(vec![n(0), n(2)]), n(1), Tuple(vec![n(0)])],
            ),
        ),
    ] {
        rejected(name, arg(&input), CodeError::Data(Error::InvalidValue));
    }
    let bad = Tuple(vec![
        tuple_type(vec![Atom("integer")]),
        Tuple(vec![n(1), n(2)]),
    ]);
    rejected("tuple_bad", arg(&bad), CodeError::WrongArity);
}

#[test]
fn signature_driven_calldata_matches_original_bytes_and_vm_arguments() {
    use ObjectKind::{Address, Contract};
    let limits = Limits::default();
    for (name, types, args) in [
        ("no_args", vec![], vec![]),
        (
            "regular",
            vec![
                Type::Integer,
                Type::String,
                Type::Bytes(Some(3u8.into())),
                Type::Bits,
            ],
            vec![n(-5), Binary(b"hi".to_vec()), Binary(vec![7, 8, 9]), n(-6)],
        ),
        (
            "typed_tuple",
            vec![Type::Tuple(vec![
                Type::Object(Address),
                Type::Tuple(vec![Type::Integer, Type::Object(Contract)]),
            ])],
            vec![Tuple(vec![n(-1), Tuple(vec![n(19), n(20)])])],
        ),
    ] {
        let wire = code(types)
            .encode_calldata(b"probe", &args, limits)
            .unwrap();
        assert_eq!(wire, original(name), "{name}");
        let (id, decoded) = decode_vm_calldata(&wire, limits).unwrap();
        assert_eq!(id, ae_vm_fate::code::symbol_identifier(b"probe"));
        assert_eq!(decoded.len(), args.len());
    }
}

#[test]
fn signature_lookup_and_result_decoding_follow_the_original_order() {
    let limits = Limits::default();
    let c = code(vec![]);
    for (name, t, v) in [
        ("typed_bool", Type::Boolean, Atom("true")),
        ("typed_any", Type::Bytes(None), Binary(vec![10])),
        (
            "typed_list",
            Type::List(Box::new(Type::Integer)),
            List(vec![n(1), n(2)]),
        ),
        ("wrong_size", Type::Bytes(Some(2u8.into())), Binary(vec![1])),
    ] {
        rejected(
            name,
            code(vec![t]).encode_calldata(b"probe", &[v], limits),
            CodeError::Data(Error::InvalidValue),
        );
    }
    rejected(
        "too_short",
        code(vec![Type::Integer]).encode_calldata(b"probe", &[], limits),
        CodeError::WrongArity,
    );
    rejected(
        "too_long",
        c.encode_calldata(b"probe", &[n(1)], limits),
        CodeError::WrongArity,
    );
    rejected(
        "missing",
        c.encode_calldata(b"other", &[], limits),
        CodeError::InvalidFunctionId,
    );
    assert_eq!(
        c.decode_result(b"probe", &original("mismatched_result"), limits)
            .unwrap(),
        (&Type::Integer, Value::Boolean(true))
    );
    rejected(
        "bad_result",
        c.decode_result(b"probe", &[255, 0], limits),
        CodeError::Data(Error::TrailingBytes),
    );
    assert_eq!(
        c.decode_result(b"other", &[255, 0], limits),
        Err(CodeError::InvalidFunctionId)
    );
}

#[test]
fn api_binary_and_character_list_inputs_preserve_object_rules() {
    for (tag_name, kind, api_kind, size) in [
        ("address", ObjectKind::Address, ApiType::AccountPubkey, 32),
        (
            "contract",
            ObjectKind::Contract,
            ApiType::ContractPubkey,
            32,
        ),
        ("oracle", ObjectKind::Oracle, ApiType::OraclePubkey, 32),
        (
            "oracle_query",
            ObjectKind::OracleQuery,
            ApiType::OracleQuery,
            7,
        ),
    ] {
        let payload = vec![19; size];
        let text = api::encode(api_kind, &payload);
        let expected = Value::Object(kind, ObjectPayload::Bytes(payload));
        assert_eq!(
            arg(&tag(tag_name, Binary(text.as_bytes().to_vec()))).unwrap(),
            expected
        );
        let result = arg(&tag(
            tag_name,
            List(text.bytes().map(Term::number).collect()),
        ));
        if kind == ObjectKind::Address {
            assert!(result.is_err())
        } else {
            assert_eq!(result.unwrap(), expected)
        }
    }
}

#[test]
fn argument_limits_are_retryable_without_altering_the_code() {
    let c = code(vec![Type::Object(ObjectKind::Address)]);
    let args = [n(-1)];
    for limits in [
        Limits {
            max_bytes: 31,
            ..Limits::default()
        },
        Limits {
            max_nodes: 1,
            ..Limits::default()
        },
        Limits {
            max_depth: 0,
            ..Limits::default()
        },
    ] {
        assert_eq!(
            c.encode_calldata(b"probe", &args, limits),
            Err(CodeError::Data(Error::ResourceLimit))
        );
    }
    let wire = c
        .encode_calldata(b"probe", &args, Limits::default())
        .unwrap();
    assert_eq!(
        decode_vm_calldata(&wire, Limits::default()).unwrap().1,
        [Value::Object(
            ObjectKind::Address,
            ObjectPayload::Bytes(vec![255; 32])
        )]
    );
    let nested = tag("some", tag("some", Atom("none")));
    assert_eq!(
        encode_arg(
            &nested,
            Limits {
                max_depth: 1,
                ..Limits::default()
            }
        ),
        Err(CodeError::Data(Error::ResourceLimit))
    );
    assert!(arg(&nested).is_ok());
}

// aefa_fate_code:encode_arg/1 followed by aeb_fate_encoding:serialize/1,
// for the same 32-byte ID ending in 7 in all three object domains.
fn object_suffix(kind: ObjectKind) -> &'static [u8] {
    match kind {
        ObjectKind::OracleQuery => b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAfn8n3G",
        _ => b"1111111111111111111111111111111tjbQD3",
    }
}
const OBJECT_CASES: [(&str, &[u8; 3], ObjectKind, u8); 3] = [
    ("contract", b"ct_", ObjectKind::Contract, 2),
    ("oracle", b"ok_", ObjectKind::Oracle, 3),
    ("oracle_query", b"ov_", ObjectKind::OracleQuery, 4),
];

fn object_wire(tag: u8) -> Vec<u8> {
    let mut wire = vec![0x9f, tag, 0xa0];
    wire.extend([0; 31]);
    wire.push(7);
    wire
}

#[test]
fn object_iodata_matches_original_prefix_chunks_and_typed_calldata() {
    let limits = Limits::default();
    let bytes = |xs: &[u8]| xs.iter().copied().map(Term::number).collect::<Vec<_>>();
    for (name, prefix, kind, wire_tag) in OBJECT_CASES {
        let payload = object_suffix(kind);
        let suffix = || Binary(payload.to_vec());
        let rest = || Binary(payload[2..].to_vec());
        let d = || Term::number(payload[0]);
        let e = || Term::number(payload[1]);
        let chunks = |xs: Vec<Term>| {
            let mut items = bytes(prefix);
            items.extend(xs);
            List(items)
        };
        let nested = chunks(vec![
            List(vec![]),
            List(vec![d(), Binary(vec![payload[1]])]),
            List(vec![List(vec![rest()])]),
        ]);
        assert_eq!(
            encode_arg(
                &tag(name, nested.clone()),
                Limits {
                    max_depth: 2,
                    ..limits
                }
            ),
            Err(CodeError::Data(Error::ResourceLimit))
        );
        let text = [prefix.as_slice(), payload].concat();
        let function = code(vec![Type::Object(kind)]);
        for data in [
            Binary(text.clone()),
            List(bytes(&text)),
            chunks(vec![suffix()]),
            nested,
        ] {
            let value = arg(&tag(name, data.clone())).unwrap();
            assert_eq!(
                encoding::encode(&value, limits).unwrap(),
                object_wire(wire_tag)
            );
            let calldata = function.encode_calldata(b"probe", &[data], limits).unwrap();
            assert_eq!(decode_vm_calldata(&calldata, limits).unwrap().1, [value]);
        }
        for invalid in [
            chunks(vec![Tuple(vec![d(), e()]), rest()]),
            chunks(vec![n(256), d(), e(), rest()]),
            chunks(vec![n(-1), d(), e(), rest()]),
            List(vec![Binary(prefix.to_vec()), suffix()]),
            List(vec![List(bytes(prefix)), suffix()]),
            List(vec![
                Term::number(prefix[0]),
                Term::number(prefix[1]),
                Binary(vec![prefix[2]]),
                suffix(),
            ]),
            List(vec![n(97), n(107), n(95), suffix()]),
            chunks(vec![d(), e()]),
        ] {
            assert_eq!(
                arg(&tag(name, invalid)),
                Err(CodeError::Data(Error::InvalidValue))
            );
        }
    }
}

#[test]
fn raw_object_iodata_accepts_binary_tails_and_rejects_integer_tails() {
    use ae_vm_fate::{
        abi::encode_raw_arg,
        diagnostic::Term as Raw,
        maps::order::{Mixing, WordSize, raw::Profile},
    };
    use std::{borrow::Cow, collections::BTreeMap};

    let profile = Profile::new(WordSize::Bits64, Mixing::Jenkins, BTreeMap::new()).unwrap();
    let limits = Limits::default();
    let integer = |byte: u8| Raw::Integer(Cow::Owned(byte.into()));
    for (name, prefix, kind, wire_tag) in OBJECT_CASES {
        let payload = object_suffix(kind);
        let suffix = || Box::new(Raw::Binary(Cow::Borrowed(payload)));
        let convert = |data: Raw<'static>, budget| {
            let input = Raw::Tuple(vec![Raw::Atom(Cow::Borrowed(name)), data]);
            encode_raw_arg(&input, &profile, budget)?.into_value()
        };
        let head = || prefix.iter().copied().map(integer).collect::<Vec<_>>();
        let first = || {
            payload[..2]
                .iter()
                .copied()
                .map(integer)
                .collect::<Vec<_>>()
        };
        let mut nested = head();
        nested.push(Raw::Improper(
            first(),
            Box::new(Raw::Binary(Cow::Borrowed(&payload[2..]))),
        ));
        let nested = Raw::List(nested);
        assert_eq!(
            convert(
                nested.clone(),
                Limits {
                    max_depth: 2,
                    ..limits
                }
            ),
            Err(CodeError::Data(Error::ResourceLimit))
        );
        let segmented = Raw::Improper(
            vec![integer(prefix[0])],
            Box::new(Raw::Improper(head()[1..].to_vec(), suffix())),
        );
        for data in [Raw::Improper(head(), suffix()), nested, segmented] {
            let value = convert(data, limits).unwrap();
            assert_eq!(
                encoding::encode(&value, limits).unwrap(),
                object_wire(wire_tag)
            );
        }
        let mut invalid = head();
        invalid.extend(first());
        assert_eq!(
            convert(Raw::Improper(invalid, Box::new(integer(42))), limits),
            Err(CodeError::Data(Error::InvalidValue))
        );
    }
}
