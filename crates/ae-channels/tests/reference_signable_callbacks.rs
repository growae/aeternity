use ae_channels::{unilateral::flow, updates};
use ae_execution::channels::state::Signed;
use ae_tx::{GaMeta, PayingFor, TransactionKind, Wrapper};
use ae_types::AccountPublicKey;
use serde_json::Value;
use std::collections::BTreeSet;

fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn meta(signed: Signed, n: u8) -> Signed {
    let tx = signed.transaction().clone().wrap(
        Wrapper::GaMeta(GaMeta {
            account: key(n),
            auth_data: b"callbacks".to_vec(),
            abi_version: 3.into(),
            gas: 0.into(),
            gas_price: 1.into(),
            fee: 1.into(),
            ttl: None,
        }),
        signed.signatures().to_vec(),
    );
    Signed::new(tx, vec![])
}
fn payer(signed: Signed) -> Signed {
    let tx = signed.transaction().clone().wrap(
        Wrapper::PayingFor(PayingFor {
            payer: key(3),
            nonce: 1.into(),
            fee: 1.into(),
        }),
        signed.signatures().to_vec(),
    );
    Signed::new(tx, vec![])
}
fn wrap(base: Signed, kind: &str) -> Signed {
    match kind {
        "none" => base,
        "ga" => meta(base, 1),
        "two_ga" => meta(meta(base, 2), 1),
        "payer" => payer(base),
        "ga_payer" => meta(payer(meta(base, 1)), 2),
        _ => panic!("native wrapper"),
    }
}

#[test]
fn original_signable_callback_order_and_ga_unwrap_boundaries_reach_real_consumers() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../ae-execution/tests/fixtures/erlang_signable_callbacks.json"
    ))
    .unwrap();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 34);
    let mut comparisons = 0;
    let mut wrappers = BTreeSet::new();
    for row in rows {
        let base = Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
        for wrapper in row["wrappers"].as_array().unwrap() {
            let kind = wrapper["kind"].as_str().unwrap();
            wrappers.insert(kind);
            let signed = wrap(base.clone(), kind);
            let bytes = hex::decode(wrapper["signed"].as_str().unwrap()).unwrap();
            assert_eq!(signed.encode(), bytes, "{} {kind}", row["label"]);
            let decoded = Signed::decode(&bytes);
            assert_eq!(
                decoded.is_ok(),
                wrapper["decode_ok"].as_bool().unwrap(),
                "{} {kind}",
                row["label"]
            );
            match decoded {
                Ok(decoded) => assert_eq!(decoded.encode(), signed.encode()),
                Err(error) => {
                    assert!(matches!(
                        error,
                        ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)
                    ));
                    assert!(matches!(kind, "payer" | "ga_payer"));
                    assert_eq!(
                        base.transaction().leaf().kind(),
                        TransactionKind::ChannelOffchain
                    );
                }
            }
            // The original innermost callback strips GA only; a paying-for
            // wrapper remains a boundary even when its inner leaf is a channel.
            if wrapper["inner_module"] == "aec_paying_for_tx" {
                assert_eq!(flow::inner(&signed).kind(), TransactionKind::PayingFor);
            } else {
                assert_eq!(wrapper["inner_module"], row["module"]);
                assert_eq!(
                    flow::inner(&signed).kind(),
                    base.transaction().leaf().kind()
                );
                assert!(flow::inner(&signed).layer().is_none());
            }
            for check in wrapper["checks"].as_array().unwrap() {
                let old =
                    Signed::decode(&hex::decode(check["old"].as_str().unwrap()).unwrap()).unwrap();
                assert_eq!(
                    updates::expected(&signed, &old).map_or_else(updates::Error::native, |_| "ok"),
                    check["expected"].as_str().unwrap(),
                    "{} {kind} oldv{} mask{}",
                    row["label"],
                    check["old_version"],
                    check["bits"]
                );
                comparisons += 1;
            }
        }
    }
    assert_eq!(
        wrappers,
        BTreeSet::from(["none", "ga", "two_ga", "payer", "ga_payer"])
    );
    assert_eq!(comparisons, 2040);
}
