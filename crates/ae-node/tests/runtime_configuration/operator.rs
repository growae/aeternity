use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Input(PathBuf);
impl Input {
    fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-pool-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let result = Self(path);
        result.write(text);
        result
    }
    fn write(&self, text: &str) {
        std::fs::write(self.0.join("pool.config"), text).unwrap();
    }
    fn capture(&self) -> Snapshot {
        Snapshot::capture(&["pool.config".into()], &self.0, &self.0, &BTreeMap::new()).unwrap()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn policy(snapshot: &Snapshot, user: Value) -> Result<ae_mempool::pool::Config, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ae_node::configuration::runtime::pool_policy(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}
fn expected(got: &ae_mempool::pool::Config, row: &Value) {
    for (value, key) in [
        (&got.tx_ttl, "tx_ttl"),
        (&got.invalid_tx_ttl, "invalid_tx_ttl"),
        (&got.future_nonce_ttl, "future_nonce_ttl"),
        (&got.nonce_baseline, "nonce_baseline"),
        (&got.nonce_offset, "nonce_offset"),
    ] {
        assert_eq!(value.to_string(), row[key].to_string(), "{key}");
    }
    assert_eq!(got.allow_reentry, row["allow_reentry"].as_bool().unwrap());
    for (value, key) in [
        (&got.minimum_miner_gas_price, "minimum_miner_gas_price"),
        (&got.maximum_auth_gas, "maximum_auth_gas"),
    ] {
        assert_eq!(
            value,
            &Unsigned::from_decimal(row[key].as_number().unwrap().as_str()).unwrap(),
            "{key}"
        );
    }
    assert_eq!(
        json!([
            got.tx_ttl
                .to_string()
                .parse::<serde_json::Number>()
                .unwrap(),
            got.tx_ttl
                .clone()
                .min(got.future_nonce_ttl.clone().max(0.into()))
                .to_string()
                .parse::<serde_json::Number>()
                .unwrap()
        ]),
        row["effective_ttls"]
    );
}

#[test]
fn captured_pool_policy_matches_all_sixteen_native_states() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_pool_configuration.json")).unwrap();
    let input = Input::new("[].");
    let mut compared = 0;
    for case in fixture["scenarios"].as_array().unwrap() {
        let fields = case["environment"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| {
                assert!(value.is_number() || value.is_boolean());
                format!("{{{key},{value}}}")
            })
            .collect::<Vec<_>>();
        input.write(&format!("[{{aecore,[{}]}}].", fields.join(",")));
        let snapshot = input.capture();
        for row in std::iter::once(&case["initial"])
            .chain(case["rows"].as_array().unwrap().iter().map(|r| &r["state"]))
        {
            expected(&policy(&snapshot, row["cache"].clone()).unwrap(), row);
            compared += 1;
        }
        assert!(snapshot.retained_only().is_empty());
    }
    assert_eq!(compared, 16);
}

#[test]
fn captured_pool_policy_expansion_precedence_and_generation_remain_ordered() {
    let input = Input::new(
        r#"[{setup,[{vars,[{"TTL",{value,7}},{"ALLOW",{value,false}}]}]},{aecore,[{'$setup_vars',[{"TTL",{value,21}},{"ALLOW",{value,true}}]},{future,4},{mempool_tx_ttl,{'$value',"$TTL"}},{mempool_future_nonce_tx_ttl,{'$value',"$env(future)"}},{mempool_allow_reentry,{'$value',"$ALLOW"}}]}]."#,
    );
    let snapshot = input.capture();
    let original = policy(&snapshot, json!({})).unwrap();
    assert_eq!(
        (
            original.tx_ttl.clone(),
            original.future_nonce_ttl.clone(),
            original.allow_reentry
        ),
        (21.into(), 4.into(), true)
    );
    let mut ctx = context();
    ctx.set("aecore".into(), "mempool_tx_ttl".into(), json!(22))
        .unwrap();
    ctx.set(
        "aecore".into(),
        "mempool_allow_reentry".into(),
        json!(false),
    )
    .unwrap();
    snapshot.apply(&mut ctx).unwrap();
    let empty = Configuration::from_value(json!({})).unwrap();
    let embedding =
        ae_node::configuration::runtime::pool_policy(&empty.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(
        (embedding.tx_ttl, embedding.allow_reentry),
        (22.into(), false)
    );
    let user =
        Configuration::from_value(json!({"mempool":{"tx_ttl":23,"allow_reentry_of_txs":true}}))
            .unwrap();
    let selected =
        ae_node::configuration::runtime::pool_policy(&user.resolve(&ctx).unwrap()).unwrap();
    assert_eq!((selected.tx_ttl, selected.allow_reentry), (23.into(), true));
    input.write("[{aecore,[{mempool_tx_ttl,31},{mempool_allow_reentry,false}]}].");
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
    let fresh = policy(&input.capture(), json!({})).unwrap();
    assert_eq!((fresh.tx_ttl, fresh.allow_reentry), (31.into(), false));
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{mempool_tx_ttl,{21,{'$value',"$env(loop)"}}}]}]."#);
    let cycle = input.capture();
    assert!(matches!(
        policy(&cycle, json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert_eq!(
        policy(&cycle, json!({"mempool":{"tx_ttl":9}}))
            .unwrap()
            .tx_ttl,
        9.into()
    );
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
    input.write("invalid");
    assert!(
        Snapshot::capture(
            &["pool.config".into()],
            &input.0,
            &input.0,
            &BTreeMap::new()
        )
        .is_err()
    );
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
}

#[test]
fn captured_pool_policy_preserves_signed_wide_and_strict_boolean_domains() {
    let input = Input::new("[].");
    assert_eq!(
        policy(&input.capture(), json!({})).unwrap(),
        Default::default()
    );
    let signed = [
        "mempool_tx_ttl",
        "mempool_invalid_tx_ttl",
        "mempool_future_nonce_tx_ttl",
        "mempool_nonce_baseline",
        "mempool_nonce_offset",
    ];
    let wide = "1208925819614629174706176";
    input.write(&format!("[{{aecore,[{{mempool_tx_ttl,-{wide}}},{{mempool_invalid_tx_ttl,-3}},{{mempool_future_nonce_tx_ttl,{wide}}},{{mempool_nonce_baseline,-2}},{{mempool_nonce_offset,0}},{{mining_min_miner_gas_price,{wide}}},{{mining_max_auth_fun_gas,0}},{{mempool_allow_reentry,false}}]}}]."));
    let wide_policy = policy(&input.capture(), json!({})).unwrap();
    assert_eq!(wide_policy.tx_ttl.to_string(), format!("-{wide}"));
    assert_eq!(wide_policy.invalid_tx_ttl, (-3).into());
    assert_eq!(wide_policy.future_nonce_ttl.to_string(), wide);
    assert_eq!(wide_policy.nonce_baseline, (-2).into());
    assert_eq!(wide_policy.nonce_offset, 0.into());
    assert_eq!(
        wide_policy.minimum_miner_gas_price,
        Unsigned::from_decimal(wide).unwrap()
    );
    assert_eq!(wide_policy.maximum_auth_gas, 0.into());
    assert!(!wide_policy.allow_reentry);
    for key in signed
        .into_iter()
        .chain(["mining_min_miner_gas_price", "mining_max_auth_fun_gas"])
    {
        for raw in [
            "undefined",
            "infinity",
            "true",
            "1.0",
            "<<\"1\">>",
            "\"1\"",
            "[]",
            "{1,2}",
        ] {
            input.write(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
            assert!(policy(&input.capture(), json!({})).is_err(), "{key} {raw}");
        }
    }
    for key in ["mining_min_miner_gas_price", "mining_max_auth_fun_gas"] {
        input.write(&format!("[{{aecore,[{{{key},-1}}]}}]."));
        assert!(matches!(
            policy(&input.capture(), json!({})),
            Err(Error::Range(_))
        ));
    }
    for raw in [
        "undefined",
        "1",
        "0",
        "\"true\"",
        "<<\"true\">>",
        "[]",
        "{true}",
    ] {
        input.write(&format!("[{{aecore,[{{mempool_allow_reentry,{raw}}}]}}]."));
        assert!(policy(&input.capture(), json!({})).is_err(), "allow {raw}");
    }
    input.write("[{aecore,[{mempool_allow_reentry,true}]}].");
    assert!(policy(&input.capture(), json!({})).unwrap().allow_reentry);
}
