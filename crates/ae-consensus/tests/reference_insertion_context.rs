use ae_codec::headers::{Header, HeaderMode, KeyHeader};
use ae_consensus::{headers, insertion};
use ae_protocol::ConsensusAlgorithm;
use ae_types::Hash256;
use serde_json::{Value as J, json};
use std::{collections::BTreeMap, sync::LazyLock};

static FIXTURE: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/erlang_insertion_context.json")).unwrap()
});
fn header(row: &J) -> Header {
    let h = Header::decode(
        &hex::decode(row["hex"].as_str().unwrap()).unwrap(),
        HeaderMode::Hyperchain,
    )
    .unwrap();
    assert_eq!(hex::encode(h.hash().unwrap().0), row["hash"]);
    assert_eq!(h.common().height, row["height"].as_u64().unwrap());
    assert_eq!(hex::encode(h.common().previous_hash), row["prev"]);
    assert_eq!(hex::encode(h.common().previous_key_hash), row["prev_key"]);
    h
}
fn algorithm(row: &J) -> ConsensusAlgorithm {
    match row["algorithm"].as_str().unwrap() {
        "ng" => ConsensusAlgorithm::Cuckoo,
        "od" => ConsensusAlgorithm::OnDemand,
        "hc" => ConsensusAlgorithm::Hyperchain,
        _ => panic!(),
    }
}
fn database(row: &J) -> BTreeMap<Hash256, Header> {
    row["database"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let h = header(r);
            (h.hash().unwrap(), h)
        })
        .collect()
}
fn trimmed(k: &KeyHeader, algorithm: ConsensusAlgorithm) -> J {
    if algorithm == ConsensusAlgorithm::Cuckoo {
        json!([k.target, k.time])
    } else {
        json!("ok")
    }
}
fn output(
    value: Result<insertion::Context, insertion::Error<Hash256>>,
    incoming: &Header,
    algorithm: ConsensusAlgorithm,
) -> J {
    match value {
        Ok(c) => json!({
            "previous":hex::encode_upper(c.previous.hash().unwrap().0),
            "previous_key":hex::encode_upper(Header::Key(c.previous_key.clone()).hash().unwrap().0),
            "window":c.recent_keys.len(),
            "recents":c.recent_keys.iter().rev().map(|k|json!([hex::encode_upper(Header::Key(k.clone()).hash().unwrap().0),trimmed(k,algorithm)])).collect::<Vec<_>>(),
            "queries":(0..=c.recent_keys.len()).map(|n|json!([n,c.recent_keys[c.recent_keys.len()-n..].iter().map(|k|trimmed(k,algorithm)).collect::<Vec<_>>()])).collect::<Vec<_>>()
        }),
        Err(insertion::Error::Read(_)) => {
            json!({"error":"illegal_orphan","hash":hex::encode_upper(incoming.hash().unwrap().0)})
        }
        Err(insertion::Error::Linkage(headers::Error::PreviousKeyHash)) => {
            json!({"error":"prev_key_hash_inconsistency"})
        }
        Err(insertion::Error::Linkage(headers::Error::Height)) => {
            json!({"error":if matches!(incoming,Header::Key(_)){"height_inconsistent_for_keyblock_with_previous_hash"}else{"height_inconsistent_for_microblock_with_previous_hash"}})
        }
        Err(e) => panic!("unexpected {e:?}"),
    }
}
#[test]
fn predecessor_and_history_contexts_match_original_cold_warm_and_switch_cases() {
    let mut checked = 0;
    let mut callbacks = 0;
    for row in FIXTURE["cases"].as_array().unwrap() {
        let input = &row["input"];
        // Consensus validation callbacks run after context construction and
        // are deliberately outside this helper's comparison scope.
        if input["callback"] != "ok" {
            callbacks += 1;
            continue;
        }
        let db = database(input);
        let incoming = header(&input["candidate"]);
        let alg = algorithm(input);
        let mut reads = vec![];
        let actual = insertion::build(&incoming, alg, 18, |hash| {
            reads.push(hash);
            db.get(&hash).cloned().ok_or(hash)
        });
        assert_eq!(
            reads.first(),
            Some(&Hash256(incoming.common().previous_key_hash)),
            "{}",
            input["id"]
        );
        assert_eq!(
            output(actual, &incoming, alg),
            row["result"],
            "{}",
            input["id"]
        );
        checked += 1;
    }
    assert_eq!((checked, callbacks), (70, 3));
}
#[test]
fn context_history_limits_and_read_failures_are_retryable() {
    for id in [
        "ng_key_after_micro_cold",
        "od_key_after_micro_cold",
        "hc_key_after_micro_cold",
    ] {
        let input = &FIXTURE["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["input"]["id"] == id)
            .unwrap()["input"];
        let db = database(input);
        let before = db.clone();
        let incoming = header(&input["candidate"]);
        let alg = algorithm(input);
        let needed = if alg == ConsensusAlgorithm::Cuckoo {
            18
        } else {
            1
        };
        for limit in [0, needed - 1] {
            assert!(matches!(
                insertion::build(&incoming, alg, limit, |h| db.get(&h).cloned().ok_or(h)),
                Err(insertion::Error::ResourceLimit)
            ));
        }
        for fail_at in 0..=needed {
            let mut reads = 0;
            let value = insertion::build(&incoming, alg, 18, |h| {
                let fail = reads == fail_at;
                reads += 1;
                if fail {
                    Err(("unavailable", h))
                } else {
                    Ok(db[&h].clone())
                }
            });
            assert!(matches!(
                value,
                Err(insertion::Error::Read(("unavailable", _)))
            ));
            assert!(insertion::build(&incoming, alg, 18, |h| db.get(&h).cloned().ok_or(h)).is_ok());
        }
        assert_eq!(db, before);
    }
}
