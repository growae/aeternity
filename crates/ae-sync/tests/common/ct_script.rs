use super::*;
use ct_commands::Outcome;

fn original_cases() -> Vec<J> {
    let baseline = include_bytes!("../fixtures/erlang_on_demand_commands.json");
    let delta = include_bytes!("../fixtures/erlang_common_test_commands_delta.json");
    for (bytes, digest) in [
        (
            &baseline[..],
            "130e9e61789ffc3e27aec8dead252424836dd8b20d2968a4fd5f3684c70e7786",
        ),
        (
            &delta[..],
            "48638c52ea018a64475caaac1c608611bbf494af8dc6223c0bdf348b13b2fda0",
        ),
    ] {
        assert_eq!(hex::encode(ae_crypto::blake2b_256(bytes).0), digest);
    }
    let mut rows: Vec<J> = serde_json::from_slice(baseline).unwrap();
    let patch: J = serde_json::from_slice(delta).unwrap();
    let replacements = patch["changed"].as_array().unwrap();
    let extra = patch["extra"].as_array().unwrap();
    assert_eq!((rows.len(), replacements.len(), extra.len()), (141, 17, 24));
    let mut previous = None;
    for entry in replacements {
        let index = usize::try_from(entry[0].as_u64().unwrap()).unwrap();
        assert!(previous.is_none_or(|last| last < index));
        previous = Some(index);
        let row = &mut rows[index];
        assert!(matches!(
            row["input"]["command"].as_str(),
            Some("empty" | "until")
        ));
        let mut replacement = entry[1].clone();
        let fields = replacement.as_object().unwrap();
        assert_eq!(fields.len(), 4);
        assert!(
            ["committed", "result", "top", "trace"]
                .iter()
                .all(|k| fields.contains_key(*k))
        );
        replacement["input"] = row["input"].clone();
        assert_ne!(*row, replacement);
        *row = replacement;
    }
    rows.extend_from_slice(extra);
    rows
}

#[test]
fn common_test_commands_match_original_results_and_partial_effects() {
    for row in original_cases() {
        let c = &row["input"];
        let name = &c["name"];
        let mut host = Script::new(c);
        let report = ct_commands::run(command(c), &mut host, Default::default());
        let actual = match report.result {
            Ok(Outcome::MempoolNotEmpty) => {
                json!({"ok":true,"value":tuple(vec![json!("error"),json!("mempool_not_empty")])})
            }
            Ok(Outcome::Value(reply)) => result(Ok(reply)),
            Err(error) => result(Err(error)),
        };
        assert_eq!(json!(host.trace), row["trace"], "trace {name}");
        assert_eq!(json!(host.committed), row["committed"], "committed {name}");
        assert_eq!(report.produced, host.committed, "partial receipt {name}");
        assert_eq!(host.top, row["top"], "top {name}");
        assert_eq!(actual, row["result"], "result {name}");
    }
}

#[test]
fn common_test_limits_charge_raw_targets_and_keep_acknowledged_prefix() {
    let c = json!({"leader":true,"pool":[1,0],"batches":[[1]],"fail_at":0});
    let mut host = Script::new(&c);
    let until = Command::Until {
        hashes: vec![vec![1; 32]],
        maximum: 1,
    };
    for limits in [
        control::Limits {
            hashes: 0,
            ..Default::default()
        },
        control::Limits {
            hash_bytes: 31,
            ..Default::default()
        },
    ] {
        let report = ct_commands::run(until.clone(), &mut host, limits);
        assert!(matches!(report.result, Err(Error::ResourceLimit)));
        assert!(host.trace.is_empty() && report.produced.is_empty());
    }
    let report = ct_commands::run(
        until,
        &mut host,
        control::Limits {
            blocks: 1,
            ..Default::default()
        },
    );
    assert!(matches!(report.result, Err(Error::ResourceLimit)));
    assert_eq!(report.produced, host.committed);
    assert_eq!(report.produced.len(), 1);
    assert_eq!(host.top["kind"], "micro");
}
