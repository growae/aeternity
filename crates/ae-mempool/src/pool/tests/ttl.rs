use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../tests/fixtures/erlang_pool_ttl.json")).unwrap()
}
fn integer(value: &Value) -> BigInt {
    value.to_string().parse().unwrap()
}
fn transaction(value: &Value) -> Arc<Signed> {
    Arc::new(Signed::decode(&hex::decode(value.as_str().unwrap()).unwrap()).unwrap())
}
fn account(_: AccountPublicKey) -> Result<Option<AccountInfo>, Error> {
    Ok(Some(AccountInfo {
        nonce: 0.into(),
        generalized: false,
    }))
}
#[test]
fn arbitrary_signed_ttls_admission_minimum_adjustment_and_collection_match_native() {
    let data = fixture();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 48);
    for row in rows {
        let tx = transaction(&row["tx"]);
        let height = row["height"].as_u64().unwrap();
        let mut pool = Pool::new(
            Config {
                tx_ttl: integer(&row["ttl"]),
                future_nonce_ttl: integer(&row["future"]),
                ..Default::default()
            },
            Default::default(),
            height,
        );
        assert_eq!(
            pool.residency(&tx, &mut account).unwrap(),
            integer(&row["residency"])
        );
        pool.reconcile(
            Reconcile {
                key_top: false,
                requeue: std::slice::from_ref(&tx),
                confirmed: &[],
            },
            account,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            pool.inspect(tx.hash(), Location::Pool).unwrap().expires,
            integer(&row["first"]),
            "{row}"
        );
        assert_eq!(
            pool.shorten_ttl(tx.hash(), integer(&row["offered"]))
                .unwrap(),
            integer(&row["minimum"])
        );
        pool.adjust_ttl(integer(&row["difference"])).unwrap();
        assert_eq!(pool.ttl(tx.hash()).unwrap(), integer(&row["adjusted"]));
        assert_eq!(
            pool.retained_expiry_bytes(),
            integer_bytes(&integer(&row["adjusted"]))
        );
        let removed = pool.collect_at(height, 10, |_| Ok(true)).unwrap();
        assert_eq!(removed.len() as u64, row["removed"].as_u64().unwrap());
        if pool.is_empty() {
            assert_eq!(pool.retained_expiry_bytes(), 0);
        }
    }
}
#[test]
fn arbitrary_signed_invalid_candidate_ttls_match_native() {
    let data = fixture();
    let rows = data["selections"].as_array().unwrap();
    assert_eq!(rows.len(), 14);
    for row in rows {
        let tx = transaction(&row["tx"]);
        let height = row["height"].as_u64().unwrap();
        let mut pool = Pool::new(
            Config {
                tx_ttl: integer(&row["ttl"]),
                invalid_tx_ttl: integer(&row["invalid"]),
                ..Default::default()
            },
            Default::default(),
            height,
        );
        pool.force_push(tx.clone(), Default::default()).unwrap();
        assert_eq!(pool.ttl(tx.hash()).unwrap(), integer(&row["before"]));
        let candidate = pool
            .candidate(
                CandidateRequest {
                    block: Hash256([0; 32]),
                    height,
                    protocol: Protocol::Roma,
                    max_gas: 1_000_000,
                    ignore: &BTreeSet::new(),
                    options: Default::default(),
                },
                account,
                || 0,
            )
            .unwrap();
        assert_eq!(candidate.transactions.len(), 1);
        let inspected = pool.inspect(tx.hash(), Location::Pool).unwrap();
        assert!(inspected.visited);
        assert_eq!(inspected.expires, integer(&row["after_selection"]), "{row}");
    }
}
#[test]
fn expiry_budgets_reject_atomic_mutations_and_release_on_removal() {
    let data = fixture();
    let txs: Vec<_> = data["rows"]
        .as_array()
        .unwrap()
        .iter()
        .take(2)
        .map(|r| transaction(&r["tx"]))
        .collect();
    assert_ne!(txs[0].hash(), txs[1].hash());
    let wide = BigInt::from(1) << 64;
    let mut pool = Pool::new(
        Config {
            tx_ttl: wide,
            ..Default::default()
        },
        Limits {
            expiry_bytes: 64,
            retained_expiry_bytes: 32,
            ..Default::default()
        },
        0,
    );
    for tx in &txs {
        pool.force_push(tx.clone(), Default::default()).unwrap();
    }
    assert_eq!(pool.retained_expiry_bytes(), 32);
    let before: Vec<_> = txs
        .iter()
        .map(|tx| pool.inspect(tx.hash(), Location::Pool).unwrap())
        .collect();
    let negative: BigInt = -(BigInt::from(1) << 256usize);
    assert_eq!(
        pool.shorten_ttl(txs[0].hash(), negative.clone()),
        Err(Error::ResourceLimit)
    );
    assert_eq!(pool.adjust_ttl(negative.clone()), Err(Error::ResourceLimit));
    pool.config.invalid_tx_ttl = negative;
    assert!(matches!(
        pool.candidate(
            CandidateRequest {
                block: Hash256([0; 32]),
                height: 0,
                protocol: Protocol::Roma,
                max_gas: 1_000_000,
                ignore: &BTreeSet::new(),
                options: Default::default(),
            },
            account,
            || 0
        ),
        Err(Error::ResourceLimit)
    ));
    for (tx, expected) in txs.iter().zip(before) {
        assert_eq!(pool.inspect(tx.hash(), Location::Pool).unwrap(), expected);
    }
    pool.config.tx_ttl = -(BigInt::from(1) << 256usize);
    assert_eq!(
        pool.reconcile(
            Reconcile {
                key_top: true,
                requeue: &txs,
                confirmed: &[]
            },
            account,
            Default::default()
        ),
        Err(Error::ResourceLimit)
    );
    assert_eq!(pool.sizes(), (2, 0));
    assert_eq!(pool.retained_expiry_bytes(), 32);
    pool.config.tx_ttl = BigInt::from(1) << 1024;
    let other = transaction(&data["rows"][43]["tx"]);
    assert_eq!(
        pool.force_push(other, Default::default()),
        Err(Error::ResourceLimit)
    );
    for tx in txs {
        pool.delete(tx.hash(), Location::Pool).unwrap();
    }
    assert!(pool.is_empty());
    assert_eq!(pool.retained_expiry_bytes(), 0);
}
