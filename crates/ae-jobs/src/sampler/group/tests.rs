use super::*;
use crate::{Limits, Policy, sampler};
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn settings(cpu: bool) -> Settings {
    let bounds = Bounds::default();
    Settings {
        mempool_thresholds: Thresholds::new(vec![(1.into(), 1.into())], bounds).unwrap(),
        cpu_levels: cpu.then(|| {
            cpu::Levels::new(vec![(cpu::Number::Integer(80.into()), 1.into())], bounds).unwrap()
        }),
        bounds,
        pending_events: 8,
    }
}
fn pool_size(n: usize) -> Result<sampler::Size, sampler::SampleError> {
    Ok(sampler::Size {
        not_visited: Some(n),
        visited: None,
    })
}
fn reading(n: i64) -> Result<cpu::Reading, cpu::ReadError> {
    Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(n.into())]))
}
fn gate(rate: Option<i64>, weight: i64) -> feedback::Owner {
    feedback::Owner::with_indicators(
        Policy {
            counter: Some(5.into()),
            rate: rate.map(BigInt::from),
            max_size: Some(8.into()),
            max_time_ms: None,
        },
        Limits {
            active: 8,
            waiting: 8,
        },
        feedback::IndicatorSettings {
            rate_modifiers: rate.map_or_else(Vec::new, |_| {
                vec![
                    (Indicator::Cpu, weight.into()),
                    (Indicator::Binary(sampler::KEY.to_vec()), weight.into()),
                ]
            }),
            ..Default::default()
        },
    )
    .unwrap()
}
fn scripts(
    pools: Vec<Result<sampler::Size, sampler::SampleError>>,
    cpus: Vec<Result<cpu::Reading, cpu::ReadError>>,
) -> (
    impl sampler::Source,
    CpuFactory,
    Arc<Mutex<Vec<&'static str>>>,
) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let p_events = events.clone();
    let c_events = events.clone();
    let mut pools = VecDeque::from(pools);
    let mut cpus = VecDeque::from(cpus);
    let p = move || {
        p_events.lock().unwrap().push("mempool");
        pools.pop_front().expect("finite mempool script")
    };
    let factory: CpuFactory = Box::new(move || {
        c_events.lock().unwrap().push("factory");
        Ok(Box::new(move || {
            c_events.lock().unwrap().push("cpu");
            cpus.pop_front().expect("finite CPU script")
        }))
    });
    (p, factory, events)
}
async fn until(handle: &Handle, ready: impl Fn(&Status) -> bool) {
    for _ in 0..128 {
        if ready(&handle.status()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("group barrier: {:?}", handle.status());
}
async fn trigger_report(handle: &Handle) {
    let count = handle.status().reports;
    handle.trigger().unwrap();
    until(handle, |s| s.reports == count + 1).await;
}
async fn once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = future;
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
fn expected(cpu: i64, pool: i64) -> Vec<(Indicator, BigInt)> {
    vec![
        (Indicator::Cpu, cpu.into()),
        (Indicator::Binary(sampler::KEY.to_vec()), pool.into()),
    ]
}

#[test]
fn grouped_preflight_bounds_and_factory_presence_precede_source_effects() {
    validate(settings(true)).unwrap(); // no runtime or source required
    let mut boundary = settings(true);
    boundary.bounds.text_bytes = 15;
    validate(boundary).unwrap();
    runtime().block_on(async {
        let gate = gate(None, 0);
        for mutation in 0..8 {
            let (pool, factory, calls) = scripts(vec![], vec![]);
            let mut s = settings(true);
            match mutation {
                0 => s.bounds.text_bytes = 14,
                1 => s.bounds.entries = 1,
                2 => s.bounds.integer_bits = 0,
                3 => s.pending_events = 0,
                4 => s.cpu_levels = None,
                5 => s.bounds.entries = Bounds::default().entries + 1,
                6 => {
                    s.cpu_levels = Some(
                        cpu::Levels::new(
                            vec![(cpu::Number::Integer(0.into()), 2.into())],
                            Bounds::default(),
                        )
                        .unwrap(),
                    );
                    s.bounds.integer_bits = 1;
                }
                7 => {
                    s.mempool_thresholds =
                        Thresholds::new(vec![(0.into(), 2.into())], Bounds::default()).unwrap();
                    s.bounds.integer_bits = 1;
                }
                _ => unreachable!(),
            }
            assert!(Owner::new(pool, gate.handle(), s, Some(factory)).is_err());
            assert!(calls.lock().unwrap().is_empty());
        }
        let (pool, _, calls) = scripts(vec![], vec![]);
        assert!(matches!(
            Owner::new(pool, gate.handle(), settings(true), None),
            Err(Error::Configuration)
        ));
        assert!(calls.lock().unwrap().is_empty());
        let factory: CpuFactory = Box::new(|| Err(cpu::ReadError::Read));
        assert!(matches!(
            Owner::new(
                || pool_size(0),
                gate.handle(),
                settings(true),
                Some(factory)
            ),
            Err(Error::Factory(cpu::ReadError::Read))
        ));
        let (pool, factory, calls) = scripts(vec![], vec![Err(cpu::ReadError::Read)]);
        assert!(matches!(
            Owner::new(pool, gate.handle(), settings(true), Some(factory)),
            Err(Error::Cpu(cpu::Error::Initialization(cpu::ReadError::Read)))
        ));
        assert_eq!(*calls.lock().unwrap(), vec!["factory", "cpu"]);
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_initial_discard_default_off_and_first_deadline_are_explicit() {
    runtime().block_on(async {
        let gate = gate(None, 0);
        // Empty input would fail reduction, but successful initialization is discarded.
        let (pool, factory, calls) = scripts(
            vec![pool_size(1)],
            vec![Ok(cpu::Reading::PerCpu(vec![])), reading(80)],
        );
        let owner = Owner::new(pool, gate.handle(), settings(true), Some(factory)).unwrap();
        let handle = owner.handle();
        assert_eq!(*calls.lock().unwrap(), vec!["factory", "cpu"]);
        assert_eq!(handle.status().cpu.as_ref().unwrap().history_len, 0);
        assert!(handle.status().report.is_empty());
        tokio::time::advance(Duration::from_millis(9_999)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.status().samples, 0);
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&handle, |s| s.reports == 1).await;
        let status = handle.status();
        assert_eq!(
            (
                status.mempool.history_len,
                status.cpu.as_ref().unwrap().history_len
            ),
            (1, 1)
        );
        assert_eq!(status.report, expected(1, 1));
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["factory", "cpu", "mempool", "cpu"]
        );
        owner.finish().await.unwrap();
        let (pool, _, calls) = scripts(vec![pool_size(0)], vec![]);
        let owner = Owner::new(pool, gate.handle(), settings(false), None).unwrap();
        let handle = owner.handle();
        trigger_report(&handle).await;
        assert!(handle.status().cpu.is_none());
        assert_eq!(
            handle.status().report,
            vec![(Indicator::Binary(sampler::KEY.to_vec()), 0.into())]
        );
        assert_eq!(*calls.lock().unwrap(), vec!["mempool"]);
        owner.shutdown().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_atomic_report_swaps_modifiers_without_revoking_a_lease() {
    runtime().block_on(async {
        let gate = gate(Some(10), 100);
        let q = gate.handle();
        let mut ask = Box::pin(q.ask());
        let Poll::Ready(Ok(lease)) = once(ask.as_mut()).await else {
            panic!("initial permit");
        };
        let (pool, factory, _) = scripts(
            vec![pool_size(1), pool_size(0)],
            vec![reading(0), reading(0), reading(80)],
        );
        let owner = Owner::new(pool, q.clone(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        trigger_report(&h).await;
        assert_eq!(h.status().report, expected(0, 1));
        // The same CPU-first single-key update would temporarily produce -10.
        assert_eq!(
            q.set_indicator(&Indicator::Cpu, &1.into()),
            Err(feedback::Error::UnsupportedRate)
        );
        trigger_report(&h).await;
        assert_eq!(h.status().report, expected(1, 0));
        assert_eq!((h.status().reports, h.status().failure), (2, None));
        assert_eq!(q.status().active, 1);
        let mut next = Box::pin(q.ask());
        assert!(once(next.as_mut()).await.is_pending()); // final present-zero rate
        assert_eq!(q.status().waiting, 1);
        drop(next);
        owner.finish().await.unwrap();
        assert_eq!(q.status().active, 1);
        drop(lease);
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_component_errors_preserve_separate_bounded_histories() {
    runtime().block_on(async {
        let gate = gate(None, 0);
        let mut pools = vec![pool_size(1), Err(sampler::SampleError::Read), pool_size(0)];
        pools.extend((1..=11).map(pool_size));
        let mut cpus = vec![
            reading(0),
            reading(80),
            reading(0),
            Err(cpu::ReadError::Read),
        ];
        cpus.extend((1..=11).map(reading));
        let (pool, factory, calls) = scripts(pools, cpus);
        let owner = Owner::new(pool, gate.handle(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        trigger_report(&h).await;
        trigger_report(&h).await;
        let s = h.status();
        assert_eq!(s.mempool.latest, Some(1.into()));
        assert_eq!(s.mempool.history_len, 1);
        assert_eq!(
            s.mempool.last_sample_error,
            Some(sampler::SampleError::Read)
        );
        assert_eq!(s.cpu.as_ref().unwrap().history_len, 2);
        assert_eq!(s.report, expected(0, 1));
        trigger_report(&h).await;
        let s = h.status();
        assert_eq!(s.mempool.latest, Some(0.into()));
        assert_eq!(
            s.cpu.as_ref().unwrap().latest,
            Some(cpu::Value::Number(cpu::Number::Integer(0.into())))
        );
        assert_eq!(
            s.cpu.as_ref().unwrap().last_sample_error,
            Some(cpu::SampleError::Read(cpu::ReadError::Read))
        );
        assert_eq!(s.report, expected(0, 0));
        for _ in 0..11 {
            trigger_report(&h).await;
        }
        let s = h.status();
        let c = s.cpu.as_ref().unwrap();
        assert_eq!(
            (s.samples, s.successful, s.sample_errors, s.reports),
            (14, 12, 2, 14)
        );
        assert_eq!(
            (
                s.mempool.samples,
                s.mempool.successful,
                s.mempool.sample_errors,
                s.mempool.history_len
            ),
            (14, 13, 1, 10)
        );
        assert_eq!(
            (c.samples, c.successful, c.sample_errors, c.history_len),
            (14, 13, 1, 10)
        );
        assert_eq!(s.mempool.latest, Some(11.into()));
        assert_eq!(
            c.latest,
            Some(cpu::Value::Number(cpu::Number::Integer(11.into())))
        );
        let observed = calls.lock().unwrap().clone();
        assert_eq!(observed.len(), 30);
        assert!(
            observed[2..]
                .chunks_exact(2)
                .all(|pair| pair == ["mempool", "cpu"])
        );
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_queued_samples_publish_one_latest_complete_snapshot() {
    runtime().block_on(async {
        let gate = gate(None, 0);
        let (pool, factory, calls) = scripts(
            vec![pool_size(1), pool_size(0)],
            vec![reading(0), reading(0), reading(80)],
        );
        let owner = Owner::new(pool, gate.handle(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        h.trigger().unwrap();
        h.trigger().unwrap();
        // Both Sample events precede the Reports they enqueue in this controlled order.
        until(&h, |s| s.redundant_reports == 1).await;
        let s = h.status();
        assert_eq!(
            (s.samples, s.reports, s.redundant_reports, s.modified),
            (2, 1, 1, false)
        );
        assert_eq!(s.report, expected(1, 0));
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["factory", "cpu", "mempool", "cpu", "mempool", "cpu"]
        );
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_cancelled_finish_retains_both_joins_and_caller_gate() {
    runtime().block_on(async {
        let gate = gate(None, 0);
        let (pool, factory, calls) = scripts(vec![], vec![reading(0)]);
        let owner = Owner::new(pool, gate.handle(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        drop(finish);
        owner.finish().await.unwrap();
        assert!(h.status().closed && h.status().joined);
        assert_eq!(h.trigger(), Err(sampler::Error::Closed));
        tokio::time::advance(Duration::from_secs(30)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(*calls.lock().unwrap(), vec!["factory", "cpu"]);
        assert_eq!(h.status().samples, 0);
        let q = gate.handle();
        assert!(!q.status().closed);
        let lease = q.ask().await.unwrap();
        drop(lease);
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_local_queue_and_report_refusals_remain_explicit() {
    runtime().block_on(async {
        let gate = gate(None, 0);
        let (pool, factory, calls) = scripts(vec![], vec![reading(0)]);
        let mut s = settings(true);
        s.pending_events = 1;
        let owner = Owner::new(pool, gate.handle(), s, Some(factory)).unwrap();
        let h = owner.handle();
        h.trigger().unwrap();
        assert_eq!(h.trigger(), Err(sampler::Error::Capacity));
        owner.finish().await.unwrap();
        assert_eq!(*calls.lock().unwrap(), vec!["factory", "cpu"]);
        gate.finish().await.unwrap();
        let small = feedback::Owner::with_indicators(
            Policy {
                counter: Some(5.into()),
                rate: None,
                max_size: Some(8.into()),
                max_time_ms: None,
            },
            Limits {
                active: 8,
                waiting: 8,
            },
            feedback::IndicatorSettings {
                bounds: Bounds {
                    entries: 1,
                    ..Bounds::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let (pool, factory, _) = scripts(vec![pool_size(0)], vec![reading(0), reading(0)]);
        let owner = Owner::new(pool, small.handle(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        h.trigger().unwrap();
        until(&h, |s| s.closed).await;
        let error = sampler::Error::Feedback(feedback::Error::Scalar(scalar::Error::Limit));
        assert_eq!(
            (h.status().samples, h.status().reports, h.status().failure),
            (1, 0, Some(error))
        );
        assert_eq!(owner.finish().await, Err(error));
        assert!(h.status().joined);
        assert!(!small.handle().status().closed);
        small.finish().await.unwrap();
    });
}

fn observed_field<'a>(value: &'a serde_json::Value, key: &str) -> &'a serde_json::Value {
    &value["map"]
        .as_array()
        .unwrap()
        .iter()
        .find(|pair| pair[0]["atom"] == key)
        .unwrap()[1]
}
fn observed_report(value: &serde_json::Value) -> Vec<(Indicator, BigInt)> {
    value["list"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            let pair = entry["tuple"].as_array().unwrap();
            let key = if pair[0]["atom"] == "cpu" {
                Indicator::Cpu
            } else {
                assert_eq!(pair[0]["binary_hex"], "6d656d706f6f6c2e73697a65");
                Indicator::Binary(sampler::KEY.to_vec())
            };
            (key, pair[1]["integer"].as_str().unwrap().parse().unwrap())
        })
        .collect()
}
#[test]
fn grouped_fixed_callbacks_match_accepted_native_report_projection() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_grouped_sampler.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    let mut full = Vec::new();
    let mut projected = Vec::new();
    for row in rows {
        let id = row["id"].as_str().unwrap();
        // These two rows exercise unsupported callback cardinality/identity.
        if matches!(id, "omitted_prior_keys" | "duplicate_cpu_max") {
            continue;
        }
        let samplers = row["input"]["samplers"].as_array().unwrap();
        assert_eq!(samplers.len(), 2);
        assert_eq!(samplers[0]["kind"], "mempool");
        assert_eq!(samplers[1]["kind"], "cpu");
        let bounds = Bounds::default();
        let s = Settings {
            mempool_thresholds: Thresholds::new(
                samplers[0]["levels"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| (p[0].as_i64().unwrap().into(), p[1].as_i64().unwrap().into()))
                    .collect(),
                bounds,
            )
            .unwrap(),
            cpu_levels: Some(
                cpu::Levels::new(
                    samplers[1]["levels"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| {
                            (
                                cpu::Number::Integer(p[0].as_i64().unwrap().into()),
                                p[1].as_i64().unwrap().into(),
                            )
                        })
                        .collect(),
                    bounds,
                )
                .unwrap(),
            ),
            bounds,
            pending_events: 8,
        };
        let prepared = prepare(s).unwrap();
        let mut pools = VecDeque::from(
            samplers[0]["history"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h[1].as_u64().unwrap() as usize)
                .collect::<Vec<_>>(),
        );
        let count = pools.len();
        let mut cpus = VecDeque::from(
            samplers[1]["history"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h[1].as_i64().unwrap())
                .collect::<Vec<_>>(),
        );
        assert_eq!(cpus.len(), count);
        cpus.push_front(0); // explicit initialization read is discarded
        let cpu_source = BoxedCpu(Box::new(move || reading(cpus.pop_front().unwrap())));
        let mut callback = Group {
            order: Order::MempoolCpu,
            mempool: Mempool {
                source: move || pool_size(pools.pop_front().unwrap()),
                thresholds: prepared.thresholds,
                history: prepared.history,
            },
            cpu: Some(cpu::Cpu::initialize(cpu_source, prepared.cpu.unwrap()).unwrap()),
            components: Components {
                mempool: ComponentStatus::default(),
                cpu: Some(ComponentStatus::default()),
            },
        };
        for _ in 0..count {
            callback.sample().unwrap();
        }
        let result = &row["outcome"]["value"];
        let after = &observed_field(result, "after_state")["tuple"];
        assert_eq!(after[1]["atom"], "true"); // observed native pure calculation flag
        let report = callback.report();
        assert_eq!(
            report,
            observed_report(observed_field(result, "merged_calculators")),
            "{id}"
        );
        if id == "latest_and_typed_order" {
            // Only the two callback outputs are represented here. Native retains
            // foreign prior keys in after_state; this API has no such callback map.
            assert_eq!(after[6]["list"].as_array().unwrap().len(), 4);
            projected.push(id);
        } else {
            assert_eq!(report, observed_report(&after[6]), "{id}");
            full.push(id);
        }
        assert_eq!(callback.components.mempool.history_len, count);
        assert_eq!(callback.components.cpu.as_ref().unwrap().history_len, count);
    }
    assert_eq!(
        full,
        vec![
            "empty_histories",
            "ordinary_two_levels",
            "unchanged_levels",
            "cpu_rises_pool_clears",
            "cpu_clears_pool_rises"
        ]
    );
    assert_eq!(projected, vec!["latest_and_typed_order"]);
    // Pure native calc flags are not mailbox/timing evidence. This runtime check
    // separately proves that equal successive supported reports still publish.
    runtime().block_on(async {
        let gate = gate(None, 0);
        let (pool, factory, _) = scripts(
            vec![pool_size(1), pool_size(1)],
            vec![reading(0), reading(80), reading(80)],
        );
        let owner = Owner::new(pool, gate.handle(), settings(true), Some(factory)).unwrap();
        let h = owner.handle();
        trigger_report(&h).await;
        let first = h.status().report;
        trigger_report(&h).await;
        assert_eq!(h.status().report, first);
        assert_eq!(
            (
                h.status().samples,
                h.status().reports,
                h.status().redundant_reports
            ),
            (2, 2, 0)
        );
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn grouped_explicit_orders_preserve_sibling_failures_and_atomic_notifications() {
    for (order, pass_order) in [
        (Order::MempoolCpu, ["mempool", "cpu"]),
        (Order::CpuMempool, ["cpu", "mempool"]),
    ] {
        runtime().block_on(async {
            let gate = feedback::Owner::with_indicators(
                Policy {
                    counter: Some(5.into()),
                    rate: None,
                    max_size: Some(8.into()),
                    max_time_ms: None,
                },
                Limits {
                    active: 8,
                    waiting: 8,
                },
                feedback::IndicatorSettings {
                    counter_modifiers: vec![
                        (Indicator::Cpu, 20.into()),
                        (Indicator::Binary(sampler::KEY.to_vec()), 20.into()),
                    ],
                    ..Default::default()
                },
            )
            .unwrap();
            let queue = gate.handle();
            let (pool, factory, calls) = scripts(
                vec![Err(sampler::SampleError::Read), pool_size(1)],
                vec![reading(0), reading(90), Err(cpu::ReadError::Read)],
            );
            let owner = Owner::with_timing_and_order(
                pool,
                queue.clone(),
                settings(true),
                Some(factory),
                sampler::Timing::new(10_000, 40).unwrap(),
                order,
            )
            .unwrap();
            let handle = owner.handle();
            let mut reports = handle.subscribe().unwrap();
            assert_eq!(*calls.lock().unwrap(), ["factory", "cpu"]);
            for (pass, pool_level, capacity) in [(1, 0, 4), (2, 1, 3)] {
                handle.trigger().unwrap();
                until(&handle, |status| status.samples == pass).await;
                assert_eq!(handle.status().reports, pass - 1);
                assert_eq!(reports.try_recv().unwrap(), None);
                tokio::time::advance(Duration::from_millis(41)).await;
                until(&handle, |status| status.reports == pass).await;
                assert_eq!(
                    *reports.try_recv().unwrap().unwrap(),
                    expected(1, pool_level)
                );
                assert_eq!(reports.try_recv().unwrap(), None);
                let mut held = Vec::new();
                for _ in 0..capacity {
                    let mut ask = Box::pin(queue.ask());
                    let Poll::Ready(Ok(lease)) = once(ask.as_mut()).await else {
                        panic!("committed report must set the complete counter")
                    };
                    held.push(lease);
                }
                let mut next = Box::pin(queue.ask());
                assert!(once(next.as_mut()).await.is_pending());
                drop(next);
                drop(held);
            }
            let mut expected_calls = vec!["factory", "cpu"];
            expected_calls.extend(pass_order);
            expected_calls.extend(pass_order);
            assert_eq!(*calls.lock().unwrap(), expected_calls);
            let status = handle.status();
            assert_eq!(
                (status.samples, status.successful, status.sample_errors),
                (2, 0, 2)
            );
            assert_eq!(status.mempool.history_len, 1);
            assert_eq!(status.cpu.as_ref().unwrap().history_len, 1);
            assert_eq!(status.mempool.last_sample_error, None);
            assert_eq!(
                status.cpu.unwrap().last_sample_error,
                Some(cpu::SampleError::Read(cpu::ReadError::Read))
            );
            owner.finish().await.unwrap();
            assert!(handle.status().joined && !queue.status().closed);
            assert_eq!(reports.recv().await, Err(sampler::Error::Closed));
            gate.finish().await.unwrap();
        });
    }
}
