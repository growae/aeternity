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
