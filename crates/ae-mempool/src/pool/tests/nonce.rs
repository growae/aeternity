use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../ae-node/tests/fixtures/erlang_pool_nonce_boundaries.json"
    ))
    .unwrap()
}
fn unsigned(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_number().unwrap().as_str()).unwrap()
}
fn signed(value: &Value) -> BigInt {
    value.to_string().parse().unwrap()
}
fn account(row: &Value) -> Option<AccountInfo> {
    match row["kind"].as_str().unwrap() {
        "missing" | "unavailable" => None,
        kind => Some(AccountInfo {
            nonce: unsigned(&row["account_nonce"]),
            generalized: kind == "generalized",
        }),
    }
}

#[test]
fn signed_nonce_boundaries_match_native_account_types_and_all_events() {
    let data = fixture();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 960);
    for row in rows {
        let config = Config {
            nonce_baseline: signed(&row["baseline"]),
            nonce_offset: signed(&row["offset"]),
            ..Default::default()
        };
        let result = nonce_check(
            account(row).as_ref(),
            &unsigned(&row["nonce"]),
            row["event"] == "tx_created",
            &config,
        );
        let actual = match result {
            Ok(()) => "ok",
            Err(Error::NonceTooHigh) => "nonce_too_high",
            Err(Error::NonceTooLow) => "nonce_too_low",
            Err(Error::GeneralizedAccount) => "generalized_account_cant_sign_non_meta_tx",
            result => panic!("{result:?}"),
        };
        assert_eq!(actual, row["result"], "{row}");
    }
}

#[test]
fn signed_nonce_offsets_preserve_native_residency_and_replay_expiry() {
    let data = fixture();
    let rows = data["expiry"].as_array().unwrap();
    assert_eq!(rows.len(), 60);
    for row in rows {
        let tx =
            Arc::new(Signed::decode(&hex::decode(row["tx"].as_str().unwrap()).unwrap()).unwrap());
        let mut pool = Pool::new(
            Config {
                nonce_offset: signed(&row["offset"]),
                tx_ttl: 20.into(),
                future_nonce_ttl: 3.into(),
                ..Default::default()
            },
            Default::default(),
            10,
        );
        let mut lookup = |_| Ok(account(row));
        assert_eq!(
            pool.residency(&tx, &mut lookup).unwrap(),
            signed(&row["residency"])
        );
        pool.reconcile(
            Reconcile {
                key_top: false,
                requeue: std::slice::from_ref(&tx),
                confirmed: &[],
            },
            lookup,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            pool.inspect(tx.hash(), Location::Pool).unwrap().expires,
            signed(&row["residency"]) + 10,
            "{row}"
        );
    }
}
