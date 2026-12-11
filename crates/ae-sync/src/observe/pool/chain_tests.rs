use super::*;
use crate::observe::chain_probe::{self, Event, Intervals, Timestamp};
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

fn timestamp(value: &Value) -> Timestamp {
    let t = value["tuple"].as_array().unwrap();
    Timestamp {
        megaseconds: number(&t[0]),
        seconds: number(&t[1]),
        microseconds: number(&t[2]),
    }
}
fn timestamp_json(value: Option<&Timestamp>) -> Value {
    value.map_or_else(|| json!({"atom":"undefined"}), |t| json!({"tuple":[
        {"integer":t.megaseconds.to_string()}, {"integer":t.seconds.to_string()}, {"integer":t.microseconds.to_string()}
    ]}))
}

#[test]
fn original_chain_callbacks_and_events_match_all_captured_transitions() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_chain_metrics_probe.json"
    ))
    .unwrap();
    assert_eq!(fixture["schema"], 1);
    assert_eq!(SAMPLE_INTERVAL, Duration::from_millis(5000));
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 45);
    let mut transitions = 0;
    for case in cases {
        let mut probe = Probe::for_datapoint(
            chain_probe::DATAPOINT,
            &chain_probe::default_options().datapoints,
            Default::default(),
        )
        .unwrap();
        let mut pending = BTreeMap::<u64, Sample>::new();
        let mut intervals = Intervals::default();
        let mut updates = Vec::<Value>::new();
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let command = &step["command"];
            let ok = json!({"atom":"ok"});
            let result = if let Some(tuple) = command["tuple"].as_array() {
                match tuple[0]["atom"].as_str().unwrap() {
                    "init" => {
                        probe = Probe::for_datapoint(
                            chain_probe::DATAPOINT,
                            &points(&tuple[1]),
                            Default::default(),
                        )
                        .unwrap();
                        ok
                    }
                    "event" => {
                        let event = match tuple[1]["atom"].as_str().unwrap() {
                            "block_created" => Some(Event::BlockCreated),
                            "top_changed" => Some(Event::TopChanged),
                            _ => None,
                        };
                        if let Some(event) = event
                            && let Some(value) = intervals
                                .event(event, timestamp(&tuple[2]), Default::default())
                                .unwrap()
                        {
                            let name = crate::observe::registry::predefined::name(event.suffix());
                            updates.push(json!({"tuple":[{"list":name.iter().map(point_json).collect::<Vec<_>>()},{"integer":value.to_string()}]}));
                        }
                        ok
                    }
                    "fault" => {
                        let id: u64 = tuple[1]["integer"].as_str().unwrap().parse().unwrap();
                        let sample = pending.remove(&id).unwrap();
                        let fault = tuple[2]["atom"].as_str().unwrap();
                        if matches!(fault, "exit" | "throw") {
                            assert_eq!(
                                probe.complete(&sample, Err(Error::Source)),
                                Err(Error::Source)
                            );
                        } else {
                            let value = chain_probe::read_with(|| {
                                Err(ae_chain::repository::Error::Backend(fault.into()))
                            });
                            let data = sample.collect(|| Ok(value.clone())).unwrap();
                            probe.complete(&sample, Ok(data)).unwrap();
                        }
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
                            datapoint: "total_difficulty",
                        };
                        assert!(
                            !probe
                                .complete(
                                    &sample,
                                    Ok(vec![(Part::atom("total_difficulty"), 999.into())])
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
                "mining":timestamp_json(intervals.last(Event::BlockCreated)),
                "top":timestamp_json(intervals.last(Event::TopChanged)),
                "updates":{"list":updates},
            });
            assert_eq!(snapshot, step["state"], "{} step {index}", case["id"]);
            transitions += 1;
        }
        assert!(pending.is_empty());
    }
    assert_eq!(transitions, 1002);
}
