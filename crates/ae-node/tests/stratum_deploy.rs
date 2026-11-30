use ae_codec::api;
use ae_crypto::Ed25519SecretKey;
use ae_stratum::deploy::{self, Error};
use ae_tx::CanonicalTransaction;
use ae_types::Unsigned;
use serde_json::Value;

#[test]
fn payout_deployment_matches_original_helper_bytes_signatures_and_addresses() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/erlang_stratum_deploy.json")).unwrap();
    assert_eq!(hex::encode(deploy::CODE), fixture["code"]);
    assert_eq!(hex::encode(deploy::INIT), fixture["call_data"]);
    let mut seed = [0; 32];
    seed[31] = 7;
    let key = Ed25519SecretKey::from_seed(&seed);
    let mut matched = 0;
    for row in fixture["rows"].as_array().unwrap() {
        if row["result"].get("signed").is_none() {
            continue;
        }
        let c = &row["input"];
        let result = deploy::prepare(
            &key,
            &Unsigned::from_decimal(c["nonce"].as_str().unwrap()).unwrap(),
            (c["protocol"].as_u64().unwrap() as u32).try_into().unwrap(),
            &c["price"].as_u64().unwrap().into(),
            c["network"].as_str().unwrap().as_bytes(),
        )
        .unwrap();
        let expected = &row["result"];
        let tx = &result.transaction;
        assert_eq!(hex::encode(tx.transaction().encode()), expected["unsigned"]);
        assert_eq!(hex::encode(tx.encode()), expected["signed"]);
        assert_eq!(hex::encode(tx.signatures()[0].0), expected["signature"]);
        assert_eq!(hex::encode(result.contract.0), expected["contract"]);
        assert_eq!(
            api::encode(api::ApiType::TxHash, tx.hash().as_ref()),
            expected["hash"]
        );
        assert_eq!(hex::encode(key.public_key().0), row["caller"]);
        matched += 1;
    }
    assert_eq!(matched, 72);
}

#[test]
fn payout_deployment_bounds_inputs_before_signing() {
    let key = Ed25519SecretKey::from_seed(&[7; 32]);
    let prepare = |nonce: &Unsigned, price: &Unsigned, network: &[u8]| {
        deploy::prepare(&key, nonce, ae_protocol::Protocol::Fortuna, price, network)
    };
    let huge = Unsigned::from_field_bytes(&vec![0xff; 2048]).unwrap();
    assert_eq!(prepare(&huge, &1.into(), b"local"), Err(Error::Limit));
    assert_eq!(prepare(&0.into(), &huge, b"local"), Err(Error::Limit));
    assert_eq!(prepare(&0.into(), &1.into(), &[0; 1025]), Err(Error::Limit));
    assert!(prepare(&0.into(), &1.into(), &[0; 1024]).is_ok());
}
