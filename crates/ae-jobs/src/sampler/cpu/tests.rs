use super::super::engine::Callback;
use super::*;
use crate::{Limits, Policy, sampler};
use serde_json::Value as Json;
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering as AtomicOrdering},
    },
    task::Poll,
    time::Duration,
};

fn fixture() -> Json {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_cpu_sampler.json"
    ))
    .unwrap()
}
fn numeric_fixture() -> Json {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_cpu_sampler_numeric.json"
    ))
    .unwrap()
}
fn input_number(value: &Json) -> Number {
    if let Some(n) = value.as_i64() {
        Number::Integer(n.into())
    } else {
        Number::Float(FiniteF64::new(value.as_f64().unwrap()).unwrap())
    }
}
fn reading(value: &Json) -> Reading {
    match value["kind"].as_str().unwrap() {
        "per_cpu" => Reading::PerCpu(
            value["values"]
                .as_array()
                .unwrap()
                .iter()
                .map(input_number)
                .collect(),
        ),
        "nonlist_undefined" => Reading::NonList,
        _ => panic!("fixture reading"),
    }
}
fn observed_value(value: &Json) -> Value {
    if let Some(n) = value.get("integer") {
        Value::Number(Number::Integer(n.as_str().unwrap().parse().unwrap()))
    } else if let Some(n) = value.get("float") {
        Value::Number(Number::Float(
            FiniteF64::new(n.as_str().unwrap().parse().unwrap()).unwrap(),
        ))
    } else {
        assert_eq!(value["atom"], "undefined");
        Value::Undefined
    }
}
fn observed_level(step: &Json) -> BigInt {
    step["calc"]["value"]["tuple"][0]["list"][0]["tuple"][1]["integer"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}
fn settings(capacity: usize) -> Settings {
    Settings::native_fallback(Bounds::default(), capacity).unwrap()
}
fn row_settings(row: &Json) -> Settings {
    let mut s = settings(8);
    if let Some(levels) = row.get("levels") {
        s.levels = Levels::new(
            levels
                .as_array()
                .unwrap()
                .iter()
                .map(|p| (input_number(&p[0]), BigInt::from(p[1].as_i64().unwrap())))
                .collect(),
            s.bounds,
        )
        .unwrap();
    }
    s
}
fn direct_outcome(result: Result<Value, SampleError>, expected: &Json) -> Option<Value> {
    if expected["kind"] == "return" {
        let value = result.unwrap();
        assert_eq!(value, observed_value(&expected["value"]["tuple"][0]));
        Some(value)
    } else {
        assert_eq!(expected["class"], "error");
        assert_eq!(
            expected["reason"],
            serde_json::json!({"tuple":[{"atom":"case_clause"},{"list":[]}]})
        );
        assert_eq!(result, Err(SampleError::EmptyCpuList));
        None
    }
}
fn source(values: Vec<Result<Reading, ReadError>>) -> (impl Source, Arc<AtomicUsize>) {
    let mut values = VecDeque::from(values);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    (
        move || {
            seen.fetch_add(1, AtomicOrdering::SeqCst);
            values.pop_front().expect("bounded CPU script")
        },
        calls,
    )
}
fn cpu(n: i64) -> Result<Reading, ReadError> {
    Ok(Reading::PerCpu(vec![Number::Integer(n.into())]))
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn gate() -> feedback::Owner {
    feedback::Owner::with_indicators(
        Policy {
            counter: Some(2.into()),
            rate: None,
            max_size: Some(4.into()),
            max_time_ms: None,
        },
        Limits {
            active: 4,
            waiting: 4,
        },
        feedback::IndicatorSettings {
            counter_modifiers: vec![
                (Indicator::Cpu, 50.into()),
                (Indicator::Binary(b"mempool.size".to_vec()), 50.into()),
                (Indicator::Binary(b"cpu".to_vec()), 0.into()),
                (Indicator::Binary(b"cpu.level".to_vec()), 0.into()),
            ],
            ..Default::default()
        },
    )
    .unwrap()
}
async fn until(handle: &Handle, ready: impl Fn(&Status) -> bool) {
    for _ in 0..128 {
        if ready(&handle.status()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("CPU barrier: {:?}", handle.status());
}
async fn once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = future;
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

fn assert_native_reduction(
    data: Json,
    row_count: usize,
    step_count: usize,
    comparison_count: usize,
) {
    let rows = data["rows"].as_array().unwrap();
    let inputs = data["input"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), row_count);
    let mut steps = 0;
    let mut comparisons = 0;
    for (row, input) in rows.iter().zip(inputs) {
        assert_eq!(row["id"], input["id"]);
        let s = row_settings(input);
        if let Some(probes) = row.get("numeric_probe") {
            for (probe, sample) in probes
                .as_array()
                .unwrap()
                .iter()
                .zip(input["samples"].as_array().unwrap())
            {
                let Reading::PerCpu(values) = reading(sample) else {
                    panic!("numeric fixture");
                };
                for value in &values {
                    value.check(s.bounds.integer_bits).unwrap();
                }
                let (low, high) = minmax(&values);
                let native = &probe["minmax"]["value"]["tuple"];
                assert_eq!(Value::Number(low.clone()), observed_value(&native[0]));
                assert_eq!(Value::Number(high.clone()), observed_value(&native[1]));
                for comparison in probe["comparisons"]["list"].as_array().unwrap() {
                    let t = &comparison["tuple"];
                    let Value::Number(a) = observed_value(&t[0]) else {
                        panic!("number");
                    };
                    let Value::Number(b) = observed_value(&t[1]) else {
                        panic!("number");
                    };
                    let ordering = a.compare(&b);
                    comparisons += 1;
                    assert_eq!(ordering == Ordering::Less, t[2]["atom"] == "true");
                    assert_eq!(ordering == Ordering::Equal, t[3]["atom"] == "true");
                    assert_eq!(ordering == Ordering::Greater, t[4]["atom"] == "true");
                }
            }
        }
        let mut latest = None;
        for (step, sample) in row["steps"]
            .as_array()
            .unwrap()
            .iter()
            .zip(input["samples"].as_array().unwrap())
        {
            if let Some(value) =
                direct_outcome(reduce(reading(sample), s.bounds), &step["direct_sample"])
            {
                latest = Some(value);
            }
            let level = latest
                .as_ref()
                .map_or_else(|| 0.into(), |value| s.levels.level(value));
            assert_eq!(level, observed_level(step), "{}", row["id"]);
            steps += 1;
        }
    }
    assert_eq!(steps, step_count);
    assert_eq!(comparisons, comparison_count);
}

#[test]
fn original_cpu_reduction_and_ordered_levels_match_native_capture() {
    assert_native_reduction(fixture(), 12, 35, 0);
    assert_native_reduction(numeric_fixture(), 10, 10, 63);
}

#[test]
fn original_cpu_initial_discard_and_successful_history_match_native_capture() {
    let mut calls_total = 0;
    for data in [fixture(), numeric_fixture()] {
        for (row, input) in data["rows"]
            .as_array()
            .unwrap()
            .iter()
            .zip(data["input"]["rows"].as_array().unwrap())
        {
            let mut script = vec![Ok(reading(&input["initial"]))];
            script.extend(
                input["samples"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| Ok(reading(x))),
            );
            let (reader, calls) = source(script);
            let mut callback =
                Cpu::initialize(reader, prepare(row_settings(input)).unwrap()).unwrap();
            assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
            assert!(callback.history.is_empty());
            assert_eq!(
                callback.level(),
                row["initial_calc"]["value"]["tuple"][0]["list"][0]["tuple"][1]["integer"]
                    .as_str()
                    .unwrap()
                    .parse::<BigInt>()
                    .unwrap()
            );
            for step in row["steps"].as_array().unwrap() {
                let before = (callback.history.clone(), callback.level.clone());
                let result = callback.sample();
                if step["direct_sample"]["kind"] == "return" {
                    result.unwrap();
                } else {
                    assert_eq!(result, Err(SampleError::EmptyCpuList));
                }
                let expected: VecDeque<_> = step["history_values"]["list"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(observed_value)
                    .collect();
                assert_eq!(callback.history, expected);
                assert_eq!(callback.level(), observed_level(step));
                if step["complete_sampler_record_unchanged"] == true {
                    assert_eq!((callback.history.clone(), callback.level.clone()), before);
                }
            }
            let samples = row["steps"].as_array().unwrap().len();
            assert_eq!(calls.load(AtomicOrdering::SeqCst), samples + 1);
            assert_eq!(
                row["util_calls"].as_u64().unwrap(),
                (2 * samples + 1) as u64
            );
            let expected: VecDeque<_> = row["final_history_values"]["list"]
                .as_array()
                .unwrap()
                .iter()
                .map(observed_value)
                .collect();
            assert_eq!(callback.history, expected);
            calls_total += calls.load(AtomicOrdering::SeqCst);
        }
    }
    assert_eq!(calls_total, 67); // Native paired direct/history captures had112 reads.
}

#[test]
fn injected_cpu_first_tick_and_reports_preserve_indicator_identity() {
    runtime().block_on(async {
        let gate = gate();
        let (reader, calls) = source(vec![cpu(100), cpu(80)]);
        let owner = Owner::new(reader, gate.handle(), settings(8)).unwrap();
        let handle = owner.handle();
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(handle.status().latest, None);
        tokio::time::advance(Duration::from_millis(9_999)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            (
                calls.load(AtomicOrdering::SeqCst),
                handle.status().samples,
                handle.status().reports
            ),
            (1, 0, 0)
        );
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&handle, |s| s.reports == 1).await;
        let status = handle.status();
        assert_eq!(
            (status.samples, status.successful, status.history_len),
            (1, 1, 1)
        );
        assert_eq!(
            status.latest,
            Some(Value::Number(Number::Integer(80.into())))
        );
        assert_eq!(status.level, 1.into());
        assert!(!status.modified);
        let gate_handle = gate.handle();
        let lease = gate_handle.ask().await.unwrap();
        let mut second = Box::pin(gate_handle.ask());
        assert!(once(second.as_mut()).await.is_pending());
        assert_eq!(
            (gate_handle.status().active, gate_handle.status().waiting),
            (1, 1)
        );
        drop(second);
        drop(lease);
        owner.finish().await.unwrap();
        assert!(handle.status().joined);
        assert!(!gate_handle.status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn cpu_and_mempool_owners_share_gate_without_sharing_history_or_shutdown() {
    runtime().block_on(async {
        let gate = gate();
        let (reader, calls) = source(vec![cpu(100), cpu(80)]);
        let owner = Owner::new(reader, gate.handle(), settings(8)).unwrap();
        let handle = owner.handle();
        let mut pool_values = VecDeque::from([500_usize, 1000]);
        let pool = sampler::Owner::new(
            move || {
                Ok(sampler::Size {
                    not_visited: Some(pool_values.pop_front().unwrap()),
                    visited: None,
                })
            },
            gate.handle(),
            sampler::Settings::native_fallback(Bounds::default(), 8).unwrap(),
        )
        .unwrap();
        let pool_handle = pool.handle();
        handle.trigger().unwrap();
        until(&handle, |s| s.reports == 1).await;
        pool_handle.trigger().unwrap();
        for _ in 0..128 {
            if pool_handle.status().reports == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(pool_handle.status().reports, 1);
        assert_eq!(pool_handle.status().level, 0.into());
        let gate_handle = gate.handle();
        let lease = gate_handle.ask().await.unwrap();
        owner.finish().await.unwrap();
        assert!(
            handle.status().joined && !pool_handle.status().closed && !gate_handle.status().closed
        );
        pool_handle.trigger().unwrap();
        for _ in 0..128 {
            if pool_handle.status().reports == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(pool_handle.status().reports, 2);
        assert_eq!(pool_handle.status().level, 1.into());
        assert_eq!(pool_handle.status().history_len, 2);
        assert_eq!(handle.status().history_len, 1);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
        assert_eq!(gate_handle.status().active, 1);
        drop(lease);
        let mut waiting = Box::pin(gate_handle.ask());
        assert!(once(waiting.as_mut()).await.is_pending()); // CPU1 + mempool1 reduce preset2 to0.
        drop(waiting);
        pool.finish().await.unwrap();
        assert!(pool_handle.status().joined && !gate_handle.status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn cpu_limits_and_read_failures_preserve_history_and_init_custody() {
    let bounds = Bounds {
        entries: 10,
        integer_bits: 7,
        ..Bounds::default()
    };
    let configuration = Settings::native_fallback(bounds, 1).unwrap();
    // Initial success is discarded even if its owned input exceeds sample bounds.
    let (reader, calls) = source(vec![
        Ok(Reading::PerCpu(vec![Number::Integer(
            BigInt::from(1) << 1000,
        )])),
        cpu(80),
        Ok(Reading::PerCpu(
            (0..11).map(|_| Number::Integer(1.into())).collect(),
        )),
        Ok(Reading::PerCpu(vec![Number::Integer(128.into())])),
        Err(ReadError::Read),
        Ok(Reading::PerCpu(vec![])),
        Ok(Reading::NonList),
        Ok(Reading::PerCpu(vec![
            Number::Float(FiniteF64::new(f64::MAX).unwrap()),
            Number::Float(FiniteF64::new(-f64::MAX).unwrap()),
        ])),
    ]);
    configuration.levels.check(bounds).unwrap();
    let mut callback = Cpu::initialize(reader, prepare(configuration).unwrap()).unwrap();
    assert!(callback.history.is_empty());
    callback.sample().unwrap();
    for expected in [
        SampleError::Limit,
        SampleError::Limit,
        SampleError::Read(ReadError::Read),
        SampleError::EmptyCpuList,
    ] {
        let before = (callback.history.clone(), callback.level.clone());
        assert_eq!(callback.sample(), Err(expected));
        assert_eq!((callback.history.clone(), callback.level.clone()), before);
    }
    callback.sample().unwrap();
    assert_eq!(callback.latest(), Some(&Value::Undefined));
    assert_eq!(callback.level(), 3.into());
    let before = (callback.history.clone(), callback.level.clone());
    assert_eq!(callback.sample(), Err(SampleError::NumericDomain));
    assert_eq!((callback.history.clone(), callback.level.clone()), before);
    assert_eq!(calls.load(AtomicOrdering::SeqCst), 8);
    assert_eq!(FiniteF64::new(f64::INFINITY), Err(SampleError::NonFinite));
    assert!(
        Levels::new(
            (0..11)
                .map(|_| (Number::Integer(1.into()), 1.into()))
                .collect(),
            bounds
        )
        .is_err()
    );
    assert!(
        Levels::new(
            (0..10)
                .map(|_| (Number::Integer(1.into()), 1.into()))
                .collect(),
            bounds
        )
        .is_ok()
    );
    for initial in [Reading::PerCpu(vec![]), Reading::NonList] {
        let (reader, calls) = source(vec![Ok(initial)]);
        let callback = Cpu::initialize(
            reader,
            prepare(Settings::native_fallback(bounds, 1).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(callback.history.is_empty());
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
    }
    runtime().block_on(async {
        let gate = gate();
        let (reader, calls) = source(vec![Err(ReadError::Read)]);
        assert!(matches!(
            Owner::new(reader, gate.handle(), settings(1)),
            Err(Error::Initialization(ReadError::Read))
        ));
        tokio::time::advance(Duration::from_secs(20)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        let lease = gate.handle().ask().await.unwrap();
        drop(lease);
        gate.finish().await.unwrap();
    });
}

#[test]
fn cpu_cancelled_finish_retains_tasks_and_report_refusal_is_distinct() {
    runtime().block_on(async {
        let gate = gate();
        let (reader, calls) = source(vec![cpu(100)]);
        let owner = Owner::new(reader, gate.handle(), settings(4)).unwrap();
        let handle = owner.handle();
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        drop(finish);
        owner.finish().await.unwrap();
        assert!(handle.status().joined && handle.status().closed);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert!(!gate.handle().status().closed);
        gate.finish().await.unwrap();
    });
    runtime().block_on(async {
        let gate = gate();
        let holder: Arc<Mutex<Option<Handle>>> = Arc::new(Mutex::new(None));
        let inside = holder.clone();
        let mut initialized = false;
        let source = move || {
            if initialized {
                inside.lock().unwrap().as_ref().unwrap().trigger().unwrap();
            }
            initialized = true;
            cpu(80)
        };
        let owner = Owner::new(source, gate.handle(), settings(1)).unwrap();
        let handle = owner.handle();
        *holder.lock().unwrap() = Some(handle.clone());
        handle.trigger().unwrap();
        assert_eq!(handle.trigger(), Err(super::super::Error::Capacity));
        until(&handle, |s| s.closed).await;
        assert_eq!(owner.finish().await, Err(super::super::Error::Capacity));
        assert_eq!(
            (handle.status().successful, handle.status().reports),
            (1, 0)
        );
        assert!(handle.status().joined && !gate.handle().status().closed);
        gate.finish().await.unwrap();
    });
    runtime().block_on(async {
        let gate = gate();
        gate.finish().await.unwrap();
        let (reader, calls) = source(vec![cpu(100), cpu(80)]);
        let owner = Owner::new(reader, gate.handle(), settings(4)).unwrap();
        let handle = owner.handle();
        handle.trigger().unwrap();
        until(&handle, |s| s.closed).await;
        let expected = super::super::Error::Feedback(feedback::Error::Queue(crate::Error::Closed));
        assert_eq!(owner.finish().await, Err(expected));
        assert_eq!(handle.status().failure, Some(expected));
        assert_eq!(
            (
                handle.status().successful,
                handle.status().sample_errors,
                handle.status().reports
            ),
            (1, 0, 0)
        );
        assert!(handle.status().joined);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
    });
}
