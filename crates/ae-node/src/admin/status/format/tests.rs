use super::*;
use serde_json::Value;

#[test]
fn original_status_fields_order_padding_floats_and_binary_output_match() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_admin_status.json"
    ))
    .unwrap();
    for row in native["cases"].as_array().unwrap() {
        if row["input"]["result"] != "ok" {
            continue;
        }
        let fields = row["fields"].as_array().unwrap();
        assert_eq!(fields.len(), LABELS.len());
        let values: [String; 15] = std::array::from_fn(|i| {
            assert_eq!(fields[i][0], LABELS[i]);
            let value = &fields[i][1];
            match i {
                2 => value.as_bool().unwrap().to_string(),
                3 => ae_vm_fate::diagnostic::float(value.as_f64().unwrap().to_bits()).unwrap(),
                1 | 6 | 7 | 8 | 9 | 13 => value["integer"].as_str().unwrap().into(),
                14 => protocol(row["input"]["protocol"].as_u64().unwrap() as u32).unwrap(),
                _ => binary(value.as_str().unwrap().as_bytes()).unwrap(),
            }
        });
        assert_eq!(hex::encode(rows(values).unwrap().text), row["stdout_hex"]);
        assert_eq!(row["exit_code"], 0);
        assert_eq!(row["stderr_hex"], "");
    }
    assert!(protocol(0).is_err());
    assert!(protocol(999).is_err());
    assert_eq!(binary(&[0xff, 0]).unwrap(), "ÿ\0");
    assert!(binary(&[0; 1025]).is_err());
    assert!(rows(std::array::from_fn(|_| "x".repeat(BYTES))).is_err());
    let mut values = std::array::from_fn(|_| String::new());
    let overhead = rows(values.clone()).unwrap().text.len();
    values[0] = "x".repeat(BYTES - overhead);
    assert_eq!(rows(values.clone()).unwrap().text.len(), BYTES);
    values[0].push('x');
    assert!(rows(values).is_err());
}

#[test]
fn status_timeout_options_are_bounded_and_never_mean_erl_distribution_options() {
    for (tail, millis) in [
        (vec![], 5000),
        (vec!["-t", "0"], 0),
        (vec!["-t+60000"], 60000),
        (vec!["-t", "+12"], 12),
    ] {
        let args = std::iter::once("status")
            .chain(tail)
            .map(str::to_owned)
            .collect();
        let request = Request::parse(args).unwrap();
        assert_eq!(request.operation, Operation::Status);
        assert_eq!(request.timeout, Duration::from_millis(millis));
        assert!(!request.operation.mutates());
    }
    for tail in [
        vec!["-t"],
        vec!["-t", "60001"],
        vec!["-t", "-1"],
        vec!["-t", "1", "-t", "2"],
        vec!["-t=1"],
        vec!["--show", "all"],
        vec!["-name", "node"],
        vec!["-setcookie", "secret"],
    ] {
        let args = std::iter::once("status")
            .chain(tail)
            .map(str::to_owned)
            .collect();
        assert!(Request::parse(args).is_err());
    }
    let args = vec!["status".into(), "-t".into(), "0".repeat(100)];
    assert!(Request::parse(args).is_err());
}

#[test]
fn status_uses_original_raw_header_difficulty_for_every_consensus_family() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_http_status.json"
    ))
    .unwrap();
    let mut cases = 0;
    for row in native["math"].as_array().unwrap() {
        let Some(target) = row["input"]["target"]
            .as_u64()
            .and_then(|t| u32::try_from(t).ok())
        else {
            continue;
        };
        let family = match row["input"]["consensus"]
            .as_str()
            .or(row["input"]["family"].as_str())
            .unwrap()
        {
            "aec_consensus_bitcoin_ng" => ConsensusAlgorithm::Cuckoo,
            "aec_consensus_on_demand" => ConsensusAlgorithm::OnDemand,
            "aec_consensus_hc" => ConsensusAlgorithm::Hyperchain,
            _ => panic!(),
        };
        let actual = difficulty(target, family);
        if let Some(expected) = row["header_difficulty"].get("ok") {
            assert_eq!(actual.unwrap(), expected.to_string());
        } else {
            assert!(actual.is_err());
        }
        cases += 1;
    }
    assert_eq!(cases, 504);
}
