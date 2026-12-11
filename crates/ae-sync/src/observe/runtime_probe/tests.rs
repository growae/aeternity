use super::*;
use serde_json::{Value, json};

fn statistics(n: BigInt) -> Statistics {
    Statistics {
        processes: &n + 1,
        io_in: &n + 2,
        io_out: &n + 3,
        memory_total: &n + 4,
        memory_processes: &n + 5,
        memory_processes_used: &n + 6,
        memory_system: &n + 7,
        memory_atom: &n + 8,
        memory_atom_used: &n + 9,
        memory_binary: &n + 10,
        memory_ets: &n + 11,
    }
}
fn atom(s: &str) -> Value {
    json!({"atom": s})
}
fn integer(n: &BigInt) -> Value {
    json!({"integer": n.to_string()})
}
fn number(v: &Value) -> BigInt {
    v["integer"].as_str().unwrap().parse().unwrap()
}
fn part(v: &Value) -> Part {
    if let Some(s) = v["atom"].as_str() {
        Part::atom(s)
    } else if let Some(s) = v["binary"].as_str() {
        Part::Binary(s.as_bytes().to_vec())
    } else {
        Part::Integer(number(v))
    }
}
fn point(v: &Value) -> Point {
    if let Some(xs) = v["list"].as_array() {
        Point::List(xs.iter().map(part).collect())
    } else if let Some(s) = v["atom"].as_str() {
        Point::Atom(s.into())
    } else if let Some(s) = v["binary"].as_str() {
        Point::Binary(s.as_bytes().to_vec())
    } else {
        Point::Integer(number(v))
    }
}
fn point_json(point: &Point) -> Value {
    match point {
        Point::Atom(a) => atom(a),
        Point::Integer(n) => integer(n),
        Point::Binary(b) => json!({"binary":std::str::from_utf8(b).unwrap()}),
        Point::List(name) => json!({"list":name.iter().map(part_json).collect::<Vec<_>>()}),
    }
}
fn part_json(part: &Part) -> Value {
    match part {
        Part::Atom(a) => atom(a),
        Part::Integer(n) => integer(n),
        Part::Binary(b) => json!({"binary":std::str::from_utf8(b).unwrap()}),
        Part::List(s) => json!({"list":s.iter().map(part_json).collect::<Vec<_>>()}),
        Part::Tuple(s) => json!({"tuple":s.iter().map(part_json).collect::<Vec<_>>()}),
    }
}
fn data_json(data: &Data) -> Value {
    json!({"list":data.iter().map(|(p,n)|json!({"tuple":[point_json(p),integer(n)]})).collect::<Vec<_>>()})
}
fn ok_data(data: &Data) -> Value {
    json!({"tuple":[atom("ok"),data_json(data)]})
}
fn error(error: Error) -> Value {
    let reason = match error {
        Error::Unsupported => atom("not_supported"),
        Error::MissingStatistic(name) => {
            json!({"tuple":[atom("badkey"),point_json(&Point::List(name))]})
        }
        other => panic!("unexpected fixture error {other:?}"),
    };
    json!({"tuple":[atom("error"),reason]})
}
fn state(probe: &Probe) -> Value {
    let stats = probe
        .statistics()
        .iter()
        .map(|(key, n)| (Point::List(key.clone()), n.clone()))
        .collect();
    json!({"updates":integer(probe.updates()),"stats":data_json(&stats)})
}
fn timer(delay: Duration) -> Value {
    json!({"tuple":[atom("timer"),integer(&delay.as_millis().into())]})
}

#[test]
fn native_runtime_probe_maps_events_options_and_reset_match_all_transitions() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_runtime_metrics_probe.json"
    ))
    .unwrap();
    assert_eq!(fixture["schema"], 1);
    assert_eq!(
        fixture["spec"]["list"][2],
        json!({"tuple":[atom("sample_interval"),atom("infinity")]})
    );
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 25);
    let mut transitions = 0;
    for case in cases {
        let mut probe = Probe::new(&statistics(0.into()), Default::default()).unwrap();
        for (index, row) in case["steps"].as_array().unwrap().iter().enumerate() {
            let command = &row["command"];
            let mut effects = Vec::new();
            let result = if let Some(tuple) = command["tuple"].as_array() {
                match tuple[0]["atom"].as_str().unwrap() {
                    "init" => {
                        // Native probe_init does not apply its datapoint option.
                        probe =
                            Probe::new(&statistics(number(&tuple[1])), Default::default()).unwrap();
                        effects.push(timer(FIRST_UPDATE));
                        effects.extend(probe.gauges().map(|key| {
                            json!({"tuple":[atom("ensure"),point_json(&Point::List(key.clone()))]})
                        }));
                        effects.push(json!({"tuple":[atom("triggers"),{"list":TRIGGERS.iter().map(|(tag,n)|n.map_or_else(||atom(tag),|n|json!({"tuple":[atom(tag),integer(&n.into())]}))).collect::<Vec<_>>()}]}));
                        atom("ok")
                    }
                    "tick" => {
                        effects.push(timer(UPDATE_INTERVAL));
                        let output = probe.refresh(&statistics(number(&tuple[1]))).unwrap();
                        effects.extend(output.iter().map(|(key, value)| {
                            json!({"tuple":[atom("emit"),{"tuple":[point_json(key),integer(value)]}]})
                        }));
                        atom("ok")
                    }
                    "monitor" => probe
                        .monitor(tuple[1]["atom"].as_str().unwrap())
                        .map_or_else(error, |_| atom("ok")),
                    "get" => {
                        let points = tuple[1]["list"]
                            .as_array()
                            .map(|v| v.iter().map(point).collect::<Vec<_>>());
                        ok_data(&probe.values(points.as_deref()).unwrap())
                    }
                    "options" => {
                        let points: Vec<_> = tuple[1]["list"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(point)
                            .collect();
                        probe.set_datapoints(Some(&points)).unwrap();
                        atom("ok")
                    }
                    "reset" => {
                        probe.reset(&statistics(number(&tuple[1]))).unwrap();
                        atom("ok")
                    }
                    "seed_counts" => {
                        // Explicit native fixture state setup for large counts.
                        let n = number(&tuple[1]);
                        probe.updates = n.clone();
                        for (tag, _) in TRIGGERS {
                            *probe.stats.get_mut(&name(&["monitor", tag])).unwrap() = n.clone();
                        }
                        probe.retained_bytes().unwrap();
                        atom("ok")
                    }
                    other => panic!("unknown command {other}"),
                }
            } else {
                match command["atom"].as_str().unwrap() {
                    "datapoints" => ok_data(&probe.datapoints()),
                    "options_omitted" => {
                        probe.set_datapoints(None).unwrap();
                        atom("ok")
                    }
                    "sample" => error(probe.sample().unwrap_err()),
                    "update" => error(probe.update().unwrap_err()),
                    // These native callbacks preserve state. This core has no
                    // OTP upgrade, mailbox or termination machinery to claim.
                    "unknown" | "code_change" | "terminate" => atom("ok"),
                    other => panic!("unknown command {other}"),
                }
            };
            assert_eq!(result, row["result"], "{} step {index}", case["id"]);
            assert_eq!(state(&probe), row["state"], "{} step {index}", case["id"]);
            assert_eq!(
                json!({"list":effects}),
                row["effects"],
                "{} step {index}",
                case["id"]
            );
            transitions += 1;
        }
    }
    assert_eq!(transitions, 665);
}

#[test]
fn failed_statistics_and_counter_limits_preserve_prior_state() {
    let limits = report::Limits {
        integer_bits: 8,
        ..Default::default()
    };
    let mut probe = Probe::new(&statistics(0.into()), limits).unwrap();
    probe.monitor("long_gc").unwrap();
    let saved = probe.datapoints();
    let mut wrong = statistics(0.into());
    wrong.memory_total = (-1).into();
    assert_eq!(probe.refresh(&wrong), Err(Error::InvalidStatistic));
    assert_eq!(probe.reset(&wrong), Err(Error::InvalidStatistic));
    assert_eq!(probe.datapoints(), saved);
    wrong.memory_total = BigInt::from(1) << 100;
    assert_eq!(probe.refresh(&wrong), Err(Error::Limit));
    assert_eq!(probe.reset(&wrong), Err(Error::Limit));
    assert_eq!(probe.datapoints(), saved);
    probe.updates = 255.into();
    let saved = probe.datapoints();
    assert_eq!(probe.monitor("long_gc"), Err(Error::Limit));
    assert_eq!(probe.datapoints(), saved);
    assert_eq!(probe.monitor(&"x".repeat(256)), Err(Error::Limit));
    assert_eq!(probe.datapoints(), saved);
    assert!(matches!(
        Probe::new(
            &statistics(0.into()),
            report::Limits {
                bytes: 1024,
                ..Default::default()
            }
        ),
        Err(Error::Limit)
    ));
}

#[test]
fn request_limits_filter_atom_and_binary_keys_without_mutating_on_failure() {
    let mut probe = Probe::new(&statistics(0.into()), Default::default()).unwrap();
    let saved = probe.datapoints();
    let many = vec![Point::updates(); 65];
    assert_eq!(probe.values(Some(&many)), Err(Error::Limit));
    assert_eq!(probe.set_datapoints(Some(&many)), Err(Error::Limit));
    let big = [Point::Binary(vec![0; 65_536])];
    assert_eq!(probe.values(Some(&big)), Err(Error::Limit));
    assert_eq!(probe.set_datapoints(Some(&big)), Err(Error::Limit));
    assert_eq!(probe.datapoints(), saved);
    let same_text = [
        Point::Binary(b"updates".to_vec()),
        Point::updates(),
        Point::updates(),
    ];
    assert_eq!(
        probe.values(Some(&same_text)).unwrap(),
        vec![(Point::updates(), 0.into())]
    );
    probe.set_datapoints(Some(&[Point::updates()])).unwrap();
    assert!(probe.statistics().is_empty());
    assert_eq!(
        probe.values(None).unwrap(),
        vec![(Point::updates(), 0.into())]
    );
    assert!(matches!(
        probe.monitor("busy_port"),
        Err(Error::MissingStatistic(_))
    ));
    assert_eq!(probe.updates(), &BigInt::from(0));
}
