use super::*;
use serde_json::Value;

fn fixture() -> Value {
    let value: Value = serde_json::from_str(include_str!(
        "../../../../test-data/cpu-counter-native.json"
    ))
    .unwrap();
    assert_eq!(value["schema"], 1);
    value
}

fn rows(value: &Value) -> Vec<Counters> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            let mut row = Counters {
                cpu: value["id"].as_u64().unwrap().try_into().unwrap(),
                ..Counters::default()
            };
            let busy = value["busy"].as_array().unwrap();
            let non_busy = value["non_busy"].as_array().unwrap();
            for pair in busy.iter().chain(non_busy) {
                let ticks = pair[1].as_u64().unwrap().try_into().unwrap();
                match pair[0].as_str().unwrap() {
                    "user" => row.user = ticks,
                    "nice_user" => row.nice_user = ticks,
                    "kernel" => row.kernel = ticks,
                    "idle" => row.idle = ticks,
                    "wait" => row.wait = ticks,
                    "hard_irq" => row.hard_irq = ticks,
                    "soft_irq" => row.soft_irq = ticks,
                    "steal" => row.steal = ticks,
                    other => panic!("undeclared native counter state: {other}"),
                }
            }
            row
        })
        .collect()
}

fn compare(actual: &[Utilization], observed: &Value, context: &str) {
    assert_eq!(observed["kind"], "return", "{context}");
    let expected = observed["value"]["list"].as_array().unwrap();
    assert_eq!(actual.len(), expected.len(), "{context}");
    for (actual, expected) in actual.iter().zip(expected) {
        let tuple = expected["tuple"].as_array().unwrap();
        assert_eq!(tuple.len(), 4, "{context}");
        assert_eq!(
            actual.cpu,
            tuple[0]["integer"]
                .as_str()
                .unwrap()
                .parse::<u32>()
                .unwrap(),
            "{context}"
        );
        // Erlang float_to_binary(short) is a round-trip representation. Compare
        // observed binary64 values exactly, including the operation order.
        let busy = tuple[1]["float"].as_str().unwrap().parse::<f64>().unwrap();
        let non_busy = tuple[2]["float"].as_str().unwrap().parse::<f64>().unwrap();
        assert_eq!(actual.busy.to_bits(), busy.to_bits(), "{context}");
        assert_eq!(actual.non_busy.to_bits(), non_busy.to_bits(), "{context}");
        assert_eq!(tuple[3]["list"].as_array().unwrap().len(), 0, "{context}");
    }
}

#[test]
fn native_counter_rows_and_independent_owner_baselines_match() {
    let fixture = fixture();
    let inputs = fixture["input"]["rows"].as_array().unwrap();
    let observed = fixture["rows"].as_array().unwrap();
    assert_eq!(inputs.len(), 8);
    assert_eq!(observed.len(), inputs.len());
    for (input, observed) in inputs.iter().zip(observed) {
        assert_eq!(input["id"], observed["id"]);
        let id = input["id"].as_str().unwrap();
        if input["kind"] == "delta" {
            // The Linux partition row was executed by the Darwin native VM;
            // it has no one-step-back tick, so this compares partition only.
            let platform = if id == "linux_state_partition_without_host_read" {
                Platform::Linux
            } else {
                Platform::Darwin
            };
            let mut reducer = Reducer::new(platform, 4).unwrap();
            reducer.update(&rows(&input["old"])).unwrap();
            let new = rows(&input["new"]);
            compare(&reducer.update(&new).unwrap(), &observed["relative"], id);
            assert_eq!(reducer.baseline(), &new, "{id}");
            if let Some(probes) = observed["val_diff"].as_array() {
                for probe in probes {
                    let args = probe["input"].as_array().unwrap();
                    assert_eq!(probe["result"]["kind"], "return");
                    let expected = probe["result"]["value"]["integer"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap();
                    assert_eq!(
                        difference(
                            Platform::Darwin,
                            args[1].as_u64().unwrap().try_into().unwrap(),
                            args[2].as_u64().unwrap().try_into().unwrap()
                        ),
                        expected,
                        "{id}"
                    );
                }
            }
        } else {
            assert_eq!(input["kind"], "owners");
            let mut owners = [
                Reducer::new(Platform::Darwin, 4).unwrap(),
                Reducer::new(Platform::Darwin, 4).unwrap(),
            ];
            let steps = input["steps"].as_array().unwrap();
            let results = observed["steps"].as_array().unwrap();
            assert_eq!(steps.len(), 5);
            assert_eq!(results.len(), steps.len());
            for (step, result) in steps.iter().zip(results) {
                let owner = step["owner"].as_str().unwrap();
                let index = match owner {
                    "a" => 0,
                    "b" => 1,
                    _ => panic!("undeclared owner"),
                };
                assert_eq!(result["owner"]["atom"], owner);
                let other_before = owners[1 - index].baseline().to_vec();
                if step["reset"].as_bool().unwrap_or(false) {
                    owners[index].reset();
                }
                let snapshot = rows(&step["snapshot"]);
                compare(
                    &owners[index].update(&snapshot).unwrap(),
                    &result["relative"],
                    id,
                );
                assert_eq!(owners[index].baseline(), &snapshot);
                assert_eq!(owners[1 - index].baseline(), &other_before);
            }
        }
    }
}

#[test]
fn local_counter_limits_order_and_owned_baseline_are_transactional() {
    assert!(matches!(
        Reducer::new(Platform::Darwin, 0),
        Err(Error::Limit)
    ));
    assert!(matches!(
        Reducer::new(Platform::Darwin, 257),
        Err(Error::Limit)
    ));
    let mut reducer = Reducer::new(Platform::Darwin, 2).unwrap();
    let mut caller = Vec::with_capacity(4096);
    caller.push(Counters {
        cpu: 0,
        user: 1,
        idle: 1,
        ..Counters::default()
    });
    reducer.update(&caller).unwrap();
    let baseline = reducer.baseline().to_vec();
    caller[0].user = 9;
    assert_eq!(reducer.baseline(), &baseline);
    assert!(reducer.baseline.capacity() <= 2);
    let duplicate = vec![baseline[0], baseline[0]];
    assert_eq!(reducer.update(&duplicate), Err(Error::CpuOrder));
    assert_eq!(reducer.baseline(), &baseline);
    assert_eq!(reducer.update(&[baseline[0]; 3]), Err(Error::Limit));
    assert_eq!(reducer.baseline(), &baseline);
    let empty = reducer.update(&[]).unwrap();
    assert!(empty.is_empty());
    assert!(reducer.baseline().is_empty());
}

#[test]
fn linux_one_step_back_suppression_is_source_derived_and_state_local() {
    // cpu_sup.erl Linux branch, not a Linux-executed native oracle. Darwin
    // capture separately proves its different wrapping branch.
    assert_eq!(difference(Platform::Linux, 99, 100), 0);
    assert_eq!(difference(Platform::Linux, u32::MAX, 0), 0);
    assert_eq!(difference(Platform::Linux, 2, u32::MAX - 2), 5);
    let mut reducer = Reducer::new(Platform::Linux, 1).unwrap();
    reducer
        .update(&[Counters {
            user: 100,
            idle: 100,
            ..Counters::default()
        }])
        .unwrap();
    let got = reducer
        .update(&[Counters {
            user: 99,
            idle: 110,
            ..Counters::default()
        }])
        .unwrap();
    assert_eq!(got[0].busy.to_bits(), 0.0_f64.to_bits());
    assert_eq!(got[0].non_busy.to_bits(), 100.0_f64.to_bits());
    assert_eq!(reducer.baseline()[0].user, 99);
}
