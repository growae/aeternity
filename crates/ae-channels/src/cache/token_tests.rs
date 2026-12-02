use super::*;

#[test]
fn original_enacl_secretbox_and_fsm_token_encodings_match() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_cache.json"
    ))
    .unwrap();
    let rows = corpus["crypto"].as_array().unwrap();
    assert_eq!(rows.len(), 168);
    for row in rows {
        let bytes = |name: &str| hex::decode(row[name].as_str().unwrap()).unwrap();
        let key: [u8; 32] = bytes("key").try_into().unwrap();
        let nonce: [u8; 24] = bytes("nonce").try_into().unwrap();
        let token = Token::from_bytes(key);
        let plaintext = bytes("plaintext");
        let expected = bytes("ciphertext");
        assert_eq!(token.seal_with_nonce(&plaintext, &nonce).unwrap(), expected);
        assert_eq!(*token.open(&expected, &nonce).unwrap(), plaintext);
        assert_eq!(token.for_client(), row["client"]);
        assert!(token.matches(&Token::from_client(row["client"].as_str().unwrap()).unwrap()));
        for offset in [0, 15, expected.len() - 1] {
            let mut altered = expected.clone();
            altered[offset] ^= 1;
            assert!(matches!(
                token.open(&altered, &nonce),
                Err(Error::InvalidToken)
            ));
        }
        let mut changed = nonce;
        changed[0] ^= 1;
        assert!(token.open(&expected, &changed).is_err());
        let mut changed = key;
        changed[0] ^= 1;
        let other = Token::from_bytes(changed);
        assert!(!token.matches(&other));
        assert!(other.open(&expected, &nonce).is_err());
    }
}
#[test]
fn token_debug_is_redacted_and_random_values_are_distinct() {
    let token = Token::generate().unwrap();
    assert_eq!(format!("{token:?}"), "Token([REDACTED])");
    assert!(token.matches(&token.clone()));
    assert!(!token.matches(&Token::generate().unwrap()));
    assert!(Token::from_client("ba_invalid").is_err());
    assert!(Token::from_client(&"a".repeat(4096)).is_err());
    let (a, ca) = token.seal(b"state").unwrap();
    let (b, cb) = token.seal(b"state").unwrap();
    assert_ne!(a, b);
    assert_ne!(ca, cb);
    for length in 0..16 {
        assert!(token.open(&vec![0; length], &a).is_err());
    }
}
