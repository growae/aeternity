use super::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn number(value: &Value) -> BigInt {
    value["integer"].as_str().unwrap().parse().unwrap()
}
fn point(value: &Value) -> Part {
    if let Some(atom) = value["atom"].as_str() {
        Part::atom(atom)
    } else if let Some(binary) = value["binary"].as_str() {
        Part::Binary(binary.as_bytes().to_vec())
    } else {
        Part::Integer(number(value))
    }
}
fn points(value: &Value) -> Vec<Part> {
    value["list"]
        .as_array()
        .unwrap()
        .iter()
        .map(point)
        .collect()
}
fn requested(value: &Value) -> Points {
    if value["atom"] == "default" {
        Points::default_points()
    } else {
        Points::Many(points(value))
    }
}
fn point_json(p: &Part) -> Value {
    match p {
        Part::Atom(a) => json!({"atom":a}),
        Part::Integer(n) => json!({"integer":n.to_string()}),
        Part::Binary(b) => json!({"binary":std::str::from_utf8(b).unwrap()}),
        Part::List(_) | Part::Tuple(_) => panic!("fixture has no compound points"),
    }
}
fn data_json(data: &Data) -> Value {
    json!({"list":data.iter().map(|(p,n)|json!({"tuple":[point_json(p),{"integer":n.to_string()}]})).collect::<Vec<_>>()})
}
fn read_json(probe: &mut Probe, value: &Value) -> Value {
    let data = probe
        .read(&requested(value), || panic!("cached read must not sample"))
        .unwrap();
    json!({"tuple":[{"atom":"ok"},data_json(&data)]})
}

#[test]
fn original_probe_callbacks_match_all_captured_state_transitions() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_pool_metrics_probe.json"
    ))
    .unwrap();
    assert_eq!(fixture["schema"], 1);
    assert_eq!(SAMPLE_INTERVAL, Duration::from_millis(5000));
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 39);
    let mut transitions = 0;
    for case in cases {
        let mut probe = Probe::new(&Probe::default_points(), Default::default()).unwrap();
        let mut pending = BTreeMap::<u64, Sample>::new();
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let command = &step["command"];
            let ok = json!({"atom":"ok"});
            let result = if let Some(tuple) = command["tuple"].as_array() {
                match tuple[0]["atom"].as_str().unwrap() {
                    "init" => {
                        probe = Probe::new(&points(&tuple[1]), Default::default()).unwrap();
                        ok
                    }
                    "get" => read_json(&mut probe, &tuple[1]),
                    "setopts" => {
                        probe.set_datapoints(&points(&tuple[1])).unwrap();
                        ok
                    }
                    "sample" => {
                        let id: u64 = tuple[1]["integer"].as_str().unwrap().parse().unwrap();
                        let sample = probe.begin().unwrap();
                        assert_eq!(sample.sequence(), id);
                        assert!(pending.insert(id, sample).is_none());
                        ok
                    }
                    "finish" => {
                        let id: u64 = tuple[1]["integer"].as_str().unwrap().parse().unwrap();
                        let sample = pending.remove(&id).unwrap();
                        let mut values = tuple[2]["list"].as_array().unwrap().iter().map(number);
                        let data = sample.collect(|| Ok(values.next().unwrap())).unwrap();
                        assert!(values.next().is_none());
                        probe.complete(&sample, Ok(data)).unwrap();
                        ok
                    }
                    "fail" => {
                        let id: u64 = tuple[1]["integer"].as_str().unwrap().parse().unwrap();
                        let sample = pending.remove(&id).unwrap();
                        assert_eq!(
                            probe.complete(&sample, Err(Error::Source)),
                            Err(Error::Source)
                        );
                        ok
                    }
                    "lazy" => {
                        probe.data = None;
                        let mut values = tuple[1]["list"].as_array().unwrap().iter().map(number);
                        let data = probe
                            .read(&requested(&tuple[2]), || Ok(values.next().unwrap()))
                            .unwrap();
                        assert!(values.next().is_none());
                        json!({"tuple":[{"atom":"ok"},data_json(&data)]})
                    }
                    other => panic!("unrecognized fixture command {other}"),
                }
            } else {
                match command["atom"].as_str().unwrap() {
                    "reset" => {
                        probe.reset();
                        ok
                    }
                    "datapoints" => {
                        json!({"tuple":[{"atom":"ok"},{"list":probe.datapoints().iter().map(point_json).collect::<Vec<_>>()}]})
                    }
                    "update" => {
                        assert_eq!(probe.update(), Err(Error::UnsupportedUpdate));
                        json!({"tuple":[{"atom":"error"},{"atom":"not_supported"}]})
                    }
                    "unknown" | "code_change" => ok,
                    "stale_down" => {
                        let sample = Sample {
                            owner: probe.owner.clone(),
                            sequence: 0,
                            points: vec![],
                            limits: Default::default(),
                            datapoint: "pending_txs",
                        };
                        assert!(
                            !probe
                                .complete(
                                    &sample,
                                    Ok(vec![(Part::atom("pending_txs"), 999.into())])
                                )
                                .unwrap()
                        );
                        ok
                    }
                    other => panic!("unrecognized fixture command {other}"),
                }
            };
            assert_eq!(result, step["result"], "{} step {index}", case["id"]);
            let snapshot = json!({
                "datapoints":{"list":probe.datapoints.iter().map(point_json).collect::<Vec<_>>()},
                "data":probe.data.as_ref().map(data_json).unwrap_or(json!({"atom":"undefined"})),
                "latest":probe.latest(),
            });
            assert_eq!(snapshot, step["state"], "{} step {index}", case["id"]);
            transitions += 1;
        }
        assert!(pending.is_empty());
    }
    assert_eq!(transitions, 936);
}

#[test]
fn callback_limits_preserve_cached_data_and_newer_sample_ownership() {
    let limits = report::Limits {
        integer_bits: 8,
        parts: 2,
        bytes: 512,
        ..Default::default()
    };
    let mut probe = Probe::new(&Probe::default_points(), limits).unwrap();
    let first = probe.begin().unwrap();
    let data = first.collect(|| Ok(42.into())).unwrap();
    assert!(probe.complete(&first, Ok(data.clone())).unwrap());
    let stale = probe.begin().unwrap();
    let current = probe.begin().unwrap();
    let mut another = Probe::new(&Probe::default_points(), limits).unwrap();
    let _ = another.begin().unwrap();
    let _ = another.begin().unwrap();
    let foreign = another.begin().unwrap();
    assert_eq!(foreign.sequence(), current.sequence());
    assert!(!probe.complete(&foreign, Ok(vec![])).unwrap());
    assert!(!probe.complete(&stale, Err(Error::Source)).unwrap());
    assert_eq!(probe.latest(), Some(current.sequence()));
    assert_eq!(
        probe.set_datapoints(&vec![Part::atom("pending_txs"); 3]),
        Err(Error::Limit)
    );
    assert_eq!(probe.latest(), Some(current.sequence()));
    assert_eq!(current.collect(|| Ok(256.into())), Err(Error::Limit));
    assert_eq!(
        probe.complete(&current, Err(Error::Limit)),
        Err(Error::Limit)
    );
    assert_eq!(probe.latest(), None);
    assert_eq!(
        probe
            .read(&Points::default_points(), || panic!("cached"))
            .unwrap(),
        data
    );
    probe.sequence = u64::MAX;
    assert!(matches!(probe.begin(), Err(Error::Sequence)));
    assert_eq!(probe.latest(), None);
    assert!(probe.retained_bytes() <= limits.bytes);
}
