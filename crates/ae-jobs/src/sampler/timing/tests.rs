use super::*;
use crate::{
    Limits, Policy, feedback,
    sampler::{self, cpu, engine, group},
    scalar::Bounds,
};
use num_bigint::BigInt;
use serde_json::Value;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn settings(n: usize) -> sampler::Settings {
    sampler::Settings::native_fallback(Bounds::default(), n).unwrap()
}
fn gate() -> feedback::Owner {
    feedback::Owner::new(
        Policy {
            counter: Some(5.into()),
            rate: None,
            max_size: Some(16.into()),
            max_time_ms: None,
        },
        Limits {
            active: 16,
            waiting: 16,
        },
        feedback::Settings {
            counter_modifiers: vec![(sampler::KEY.to_vec(), 15.into())],
            ..Default::default()
        },
    )
    .unwrap()
}
fn source() -> impl sampler::Source {
    let mut n = 0;
    move || {
        n += 1;
        Ok(sampler::Size {
            not_visited: Some(n * 1000),
            visited: None,
        })
    }
}
async fn until(handle: &sampler::Handle, ready: impl Fn(&sampler::Status) -> bool) {
    for _ in 0..128 {
        if ready(&handle.status()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("timed sampler barrier: {:?}", handle.status());
}
async fn once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
fn native(id: &str) -> Value {
    let rows: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_sampler_timing.json"
    ))
    .unwrap();
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == id)
        .unwrap()["semantic"]
        .clone()
}
fn native_reports(row: &Value) -> Vec<BigInt> {
    row["observed"]["reports"]
        .as_array()
        .unwrap()
        .iter()
        .map(|report| {
            let tuple = &report["list"][0]["tuple"];
            assert_eq!(tuple[0]["atom"], "probe");
            assert_eq!(tuple[2]["list"].as_array().unwrap().len(), 0);
            tuple[1]["integer"].as_str().unwrap().parse().unwrap()
        })
        .collect()
}

#[test]
fn additive_timing_defaults_preserve_existing_constructor_and_zero_delay() {
    assert_eq!(Timing::new(0, 0), Err(Error::Configuration));
    assert_eq!(Timing::default(), Timing::new(10_000, 0).unwrap());
    assert_eq!(Timing::default().sample_interval(), Duration::from_secs(10));
    assert_eq!(Timing::default().update_delay(), Duration::ZERO);
    let fixture = native("default_start");
    assert_eq!(fixture["initial"]["sample_interval"], 10_000);
    assert_eq!(fixture["initial"]["update_delay"], 0);
    runtime().block_on(async {
        let gate = gate();
        let old = sampler::Owner::new(source(), gate.handle(), settings(8)).unwrap();
        let timed =
            sampler::Owner::with_timing(source(), gate.handle(), settings(8), Timing::default())
                .unwrap();
        let a = old.handle();
        let b = timed.handle();
        a.trigger().unwrap();
        b.trigger().unwrap();
        until(&a, |s| s.reports == 1).await;
        until(&b, |s| s.reports == 1).await;
        assert_eq!(a.status(), b.status());
        assert_eq!(vec![a.status().level.clone()], native_reports(&fixture));
        tokio::time::advance(Duration::from_millis(9_999)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(a.status().samples, 1);
        assert_eq!(b.status().samples, 1);
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&a, |s| s.reports == 2).await;
        until(&b, |s| s.reports == 2).await;
        assert_eq!(a.status(), b.status());
        old.finish().await.unwrap();
        timed.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn custom_interval_keeps_absolute_cadence_independent_of_manual_trigger() {
    let fixture = native("custom_interval_catchup");
    assert_eq!(fixture["initial"]["sample_interval"], 80);
    assert_eq!(fixture["at_least_two_due_while_callback_held"], true);
    // Native cadence capture stopped after three calculations and observed no
    // report; the report assertions below are separate Rust scheduler coverage.
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::with_timing(
            source(),
            gate.handle(),
            settings(16),
            Timing::new(80, 0).unwrap(),
        )
        .unwrap();
        let h = owner.handle();
        tokio::time::advance(Duration::from_millis(39)).await;
        h.trigger().unwrap();
        until(&h, |s| s.reports == 1).await;
        tokio::time::advance(Duration::from_millis(40)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.status().samples, 1);
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&h, |s| s.reports == 2).await;
        tokio::time::advance(Duration::from_millis(160)).await;
        until(&h, |s| s.samples == 4 && !s.modified).await;
        assert_eq!(h.status().history_len, 4);
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn independent_delayed_updates_publish_latest_once_then_become_redundant() {
    let fixture = native("two_success_latest");
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::with_timing(
            source(),
            gate.handle(),
            settings(8),
            Timing::new(30_000, 80).unwrap(),
        )
        .unwrap();
        let h = owner.handle();
        h.trigger().unwrap();
        until(&h, |s| s.samples == 1).await;
        tokio::time::advance(Duration::from_millis(40)).await;
        h.trigger().unwrap();
        until(&h, |s| s.samples == 2).await;
        assert_eq!((h.status().reports, h.status().redundant_reports), (0, 0));
        tokio::time::advance(Duration::from_millis(39)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.status().reports, 0);
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&h, |s| s.reports == 1).await;
        assert_eq!(vec![h.status().level.clone()], native_reports(&fixture));
        assert_eq!(h.status().level, 2.into());
        assert_eq!(h.status().redundant_reports, 0);
        tokio::time::advance(Duration::from_millis(40)).await;
        until(&h, |s| s.redundant_reports == 1).await;
        assert_eq!(h.status().reports, 1);
        assert_eq!(fixture["observed"]["updates"].as_array().unwrap().len(), 2);
        // Actual gate receives level2: preset5 - round(5*30%) =3.
        let gh = gate.handle();
        let mut leases = Vec::new();
        for _ in 0..3 {
            leases.push(gh.ask().await.unwrap());
        }
        let mut fourth = Box::pin(gh.ask());
        assert!(once(fourth.as_mut()).await.is_pending());
        drop(fourth);
        drop(leases);
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[derive(Clone, Copy)]
enum Calculation {
    Success,
    False,
    Error,
}
struct Controlled {
    script: VecDeque<Calculation>,
    current: Calculation,
    latest: BigInt,
    samples: usize,
    published: Arc<Mutex<Vec<BigInt>>>,
}
impl engine::Callback for Controlled {
    type Value = BigInt;
    type SampleError = sampler::SampleError;
    type Report = BigInt;
    fn sample(&mut self) -> Result<(), Self::SampleError> {
        self.current = self.script.pop_front().expect("finite calculation script");
        self.samples += 1;
        self.latest = self.samples.into();
        Ok(())
    }
    fn latest(&self) -> Option<&BigInt> {
        Some(&self.latest)
    }
    fn history_len(&self) -> usize {
        self.samples
    }
    fn report(&self) -> BigInt {
        self.latest.clone()
    }
    fn calculate(&self) -> Option<BigInt> {
        match self.current {
            Calculation::Success => Some(self.latest.clone()),
            Calculation::False | Calculation::Error => None,
        }
    }
    fn publish(&self, gate: &feedback::Handle, report: &BigInt) -> Result<(), feedback::Error> {
        gate.set_local(sampler::KEY, report)?;
        self.published.lock().unwrap().push(report.clone());
        Ok(())
    }
}
async fn engine_until(
    h: &engine::Handle<BigInt, sampler::SampleError>,
    ready: impl Fn(&engine::Status<BigInt, sampler::SampleError>) -> bool,
) {
    for _ in 0..128 {
        if ready(&h.status()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("private timing barrier: {:?}", h.status());
}

#[test]
fn private_false_and_error_fold_dispositions_suppress_pending_publication() {
    runtime().block_on(async {
        for (id, disposition) in [
            ("success_then_false", Calculation::False),
            ("success_then_error", Calculation::Error),
        ] {
            let fixture = native(id);
            let gate = gate();
            let published = Arc::new(Mutex::new(Vec::new()));
            let callback = Controlled {
                script: VecDeque::from([Calculation::Success, disposition]),
                current: Calculation::Success,
                latest: 0.into(),
                samples: 0,
                published: published.clone(),
            };
            let owner = engine::Owner::start(
                tokio::runtime::Handle::current(),
                callback,
                gate.handle(),
                4,
                Timing::new(30_000, 80).unwrap(),
            )
            .unwrap();
            let h = owner.handle();
            h.trigger().unwrap();
            engine_until(&h, |s| s.samples == 1).await;
            assert!(h.status().modified);
            tokio::time::advance(Duration::from_millis(40)).await;
            h.trigger().unwrap();
            engine_until(&h, |s| s.samples == 2).await;
            assert!(!h.status().modified);
            assert_eq!(h.status().report, 1.into());
            assert_eq!(h.status().latest, Some(2.into()));
            tokio::time::advance(Duration::from_millis(42)).await;
            engine_until(&h, |s| s.redundant_reports == 1).await;
            assert_eq!(*published.lock().unwrap(), native_reports(&fixture));
            assert_eq!(h.status().reports, 0);
            assert_eq!(fixture["final"]["modified"], false);
            assert_eq!(fixture["observed"]["updates"].as_array().unwrap().len(), 1);
            owner.finish().await.unwrap();
            gate.finish().await.unwrap();
        }
    });
}

#[test]
fn delayed_reservations_share_capacity_and_cancelled_finish_releases_them() {
    runtime().block_on(async {
        let gate = gate();
        let gh = gate.handle();
        let lease = gh.ask().await.unwrap();
        let owner = sampler::Owner::with_timing(
            source(),
            gh.clone(),
            settings(2),
            Timing::new(30_000, 1000).unwrap(),
        )
        .unwrap();
        let h = owner.handle();
        h.trigger().unwrap();
        until(&h, |s| s.samples == 1).await;
        h.trigger().unwrap();
        until(&h, |s| s.samples == 2).await;
        // The ordinary mailbox is drained, but the two delayed reservations
        // consume its same two slots; this is not immediate self-report refusal.
        assert_eq!(h.trigger(), Err(Error::Capacity));
        assert!(!h.status().closed);
        assert_eq!(h.status().reports, 0);
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        drop(finish);
        owner.finish().await.unwrap();
        owner.finish().await.unwrap();
        assert!(h.status().closed && h.status().joined);
        assert_eq!(h.trigger(), Err(Error::Closed));
        tokio::time::advance(Duration::from_millis(1002)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.status().reports, 0);
        assert_eq!(h.status().samples, 2);
        assert!(!gh.status().closed);
        assert_eq!(gh.status().active, 1);
        assert!(native_reports(&native("stop_pending_delay")).is_empty());
        drop(lease);
        gate.finish().await.unwrap();
    });
}

#[test]
fn timed_cpu_and_group_initialization_keep_first_read_and_component_order() {
    runtime().block_on(async {
        let gate = gate();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let c = calls.clone();
        let cpu = cpu::Owner::with_timing(
            move || {
                c.lock().unwrap().push("cpu");
                Ok(cpu::Reading::NonList)
            },
            gate.handle(),
            cpu::Settings::native_fallback(Bounds::default(), 4).unwrap(),
            Timing::new(80, 20).unwrap(),
        )
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec!["cpu"]);
        assert_eq!(cpu.handle().status().samples, 0);
        cpu.finish().await.unwrap();
        calls.lock().unwrap().clear();
        let p = calls.clone();
        let c = calls.clone();
        let f = calls.clone();
        let settings = group::Settings {
            mempool_thresholds: settings(4).thresholds,
            cpu_levels: Some(
                cpu::Settings::native_fallback(Bounds::default(), 4)
                    .unwrap()
                    .levels,
            ),
            bounds: Bounds::default(),
            pending_events: 4,
        };
        let factory: group::CpuFactory = Box::new(move || {
            f.lock().unwrap().push("factory");
            Ok(Box::new(move || {
                c.lock().unwrap().push("cpu");
                Ok(cpu::Reading::NonList)
            }))
        });
        let owner = group::Owner::with_timing(
            move || {
                p.lock().unwrap().push("mempool");
                Ok(sampler::Size::default())
            },
            gate.handle(),
            settings,
            Some(factory),
            Timing::new(80, 20).unwrap(),
        )
        .unwrap();
        let h = owner.handle();
        assert_eq!(*calls.lock().unwrap(), vec!["factory", "cpu"]);
        h.trigger().unwrap();
        for _ in 0..128 {
            if h.status().samples == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(h.status().samples, 1);
        assert_eq!(h.status().reports, 0);
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["factory", "cpu", "mempool", "cpu"]
        );
        tokio::time::advance(Duration::from_millis(22)).await;
        for _ in 0..128 {
            if h.status().reports == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(h.status().reports, 1);
        owner.finish().await.unwrap();
        assert!(!gate.handle().status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn timed_finish_retains_both_joins_while_a_synchronous_callback_is_held() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let gate = gate();
            let gh = gate.handle();
            let lease = gh.ask().await.unwrap();
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let mut entered = Some(entered_tx);
            let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
            let mut calls = 0;
            let owner = sampler::Owner::with_timing(
                move || {
                    calls += 1;
                    if calls == 2 {
                        entered.take().expect("one held callback").send(()).unwrap();
                        release_rx
                            .recv_timeout(Duration::from_secs(5))
                            .expect("bounded callback release");
                    }
                    assert!(calls <= 2);
                    Ok(sampler::Size::default())
                },
                gh.clone(),
                settings(2),
                Timing::new(60_000, 30_000).unwrap(),
            )
            .unwrap();
            let h = owner.handle();
            h.trigger().unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while h.status().samples != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            // One delayed permit already exists while the next callback is held.
            h.trigger().unwrap();
            tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .unwrap()
                .unwrap();
            let mut finish = Box::pin(owner.finish());
            assert!(once(finish.as_mut()).await.is_pending());
            drop(finish);
            assert!(h.status().closed);
            assert!(!h.status().joined);
            assert_eq!(h.status().reports, 0);
            release_tx.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), owner.finish())
                .await
                .unwrap()
                .unwrap();
            assert!(h.status().joined);
            assert_eq!(h.status().samples, 2);
            assert_eq!(h.status().reports, 0);
            assert!(!gh.status().closed);
            assert_eq!(gh.status().active, 1);
            drop(lease);
            gate.finish().await.unwrap();
        });
}

#[test]
fn single_delayed_report_and_fresh_owner_reset_match_native_continuations() {
    let single = native("single_delayed_report");
    let restart = native("restart_timing_and_history");
    let reports = native_reports(&restart);
    runtime().block_on(async {
        let gate = feedback::Owner::new(
            Policy {
                counter: Some(5.into()),
                rate: None,
                max_size: Some(16.into()),
                max_time_ms: None,
            },
            Limits {
                active: 16,
                waiting: 16,
            },
            feedback::Settings {
                counter_modifiers: vec![(sampler::KEY.to_vec(), 0.into())],
                ..Default::default()
            },
        )
        .unwrap();
        let gh = gate.handle();
        let lease = gh.ask().await.unwrap();
        for (level, delay, initial, final_state, expected) in [
            (
                1usize,
                80u64,
                &single["initial"],
                &single["final"],
                native_reports(&single)[0].clone(),
            ),
            (
                7,
                80,
                &restart["first_initial"],
                &restart["first_final"],
                reports[0].clone(),
            ),
            (
                9,
                0,
                &restart["second_initial"],
                &restart["second_final"],
                reports[1].clone(),
            ),
        ] {
            let timing = Timing::new(30_000, delay).unwrap();
            assert_eq!(initial["sample_interval"], 30_000);
            assert_eq!(initial["update_delay"], delay);
            assert_eq!(initial["histories"][0]["length"], 0);
            let owner = sampler::Owner::with_timing(
                move || {
                    Ok(sampler::Size {
                        not_visited: Some(level * 1000),
                        visited: None,
                    })
                },
                gh.clone(),
                settings(4),
                timing,
            )
            .unwrap();
            let h = owner.handle();
            let fresh = h.status();
            assert_eq!((fresh.samples, fresh.reports, fresh.history_len), (0, 0, 0));
            assert!(!fresh.modified);
            assert_eq!(fresh.latest, None);
            h.trigger().unwrap();
            until(&h, |s| s.samples == 1).await;
            if delay > 0 {
                tokio::time::advance(Duration::from_millis(79)).await;
                for _ in 0..4 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(h.status().reports, 0);
                tokio::time::advance(Duration::from_millis(3)).await;
            }
            until(&h, |s| s.reports == 1).await;
            assert_eq!(h.status().level, expected);
            assert_eq!(
                h.status().history_len,
                final_state["histories"][0]["length"].as_u64().unwrap() as usize
            );
            assert!(!h.status().modified);
            owner.finish().await.unwrap();
            assert!(h.status().joined);
            assert!(!gh.status().closed);
            assert_eq!(gh.status().active, 1);
        }
        drop(lease);
        gate.finish().await.unwrap();
    });
}
