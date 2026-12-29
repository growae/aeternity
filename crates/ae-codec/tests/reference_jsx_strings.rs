#[test]
fn original_encoder_string_replacement_groups_match() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/erlang_jsx_strings.json")).unwrap();
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 1500);
    for case in cases {
        let bytes = hex::decode(case["input"].as_str().unwrap()).unwrap();
        let actual = ae_codec::jsx::clean_string(&bytes);
        assert_eq!(actual, case["text"].as_str().unwrap(), "{}", case["input"]);
        assert!(actual.len() <= bytes.len() * 3);
    }
}

#[test]
fn jsx_pairs_keep_repeated_keys_and_apply_the_same_document_limits() {
    use ae_codec::jsx::{Error, Limits, decode, decode_pairs};
    let bytes = br#"/* start */ {"z": 42, "a":-3,"\u007a":5,} /* done */"#;
    let limits = Limits {
        values: 4,
        depth: 1,
        bytes: bytes.len(),
        ..Default::default()
    };
    let pairs = decode_pairs(bytes, limits).unwrap();
    assert_eq!(
        pairs,
        vec![
            ("z".to_owned(), 42.into()),
            ("a".to_owned(), (-3).into()),
            ("z".to_owned(), 5.into())
        ]
    );
    assert_eq!(
        decode(bytes, limits).unwrap(),
        serde_json::json!({"a":-3,"z":5})
    );
    for (tighter, reason) in [
        (
            Limits {
                values: 3,
                ..limits
            },
            "values",
        ),
        (Limits { depth: 0, ..limits }, "depth"),
        (
            Limits {
                bytes: bytes.len() - 1,
                ..limits
            },
            "bytes",
        ),
    ] {
        assert_eq!(decode_pairs(bytes, tighter), Err(Error::Limit(reason)));
        assert_eq!(decode(bytes, tighter), Err(Error::Limit(reason)));
    }
    assert_eq!(decode_pairs(b"[ ]", limits).unwrap(), vec![]);
    for bad in [
        b"{}".as_slice(),
        b"[{}]",
        b"0",
        br#"{"x":1}{}"#,
        br#"{"x":1"#,
    ] {
        assert!(decode_pairs(bad, limits).is_err());
    }
}
