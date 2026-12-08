use super::*;
use jobs::scalar::Indicator;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn explicit_cpu_profiles_require_a_provider_without_acquiring_it() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    for sampling in [Sampling::Cpu, Sampling::MempoolCpu, Sampling::CpuMempool] {
        let mut config = Config {
            sampling,
            ..Default::default()
        };
        assert_eq!(config.validate(), Err(Error::CpuSourceUnavailable));
        config.cpu = Some(CpuConfig::native_fallback(Arc::new(|| {
            panic!("pure validation must not acquire a source")
        })));
        config.validate().unwrap();
    }
}

#[tokio::test]
async fn cpu_only_retains_history_across_pool_replacement_and_joins_before_lease_drain() {
    let mut node = Node::new();
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    // CPU-only starts without any installed pool; it does not create CurrentPool.
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let config = Config {
        sampling: Sampling::Cpu,
        feedback: feedback::IndicatorSettings {
            counter_modifiers: vec![(Indicator::Cpu, 50.into())],
            ..Default::default()
        },
        cpu: Some(CpuConfig {
            // Unsorted thresholds retain their native declaration order.
            levels: vec![
                (cpu::Number::Integer(80.into()), 1.into()),
                (cpu::Number::Integer(60.into()), 9.into()),
                (cpu::Number::Integer(90.into()), 2.into()),
            ],
            factory: {
                let calls = calls.clone();
                let reads = reads.clone();
                Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let reads = reads.clone();
                    let mut initial = true;
                    Ok(Box::new(move || {
                        reads.fetch_add(1, Ordering::SeqCst);
                        let value = if std::mem::take(&mut initial) { -1 } else { 80 };
                        Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(
                            value.into(),
                        )]))
                    }) as Box<dyn cpu::Source>)
                })
            },
        }),
        ..Default::default()
    };
    let mut owner = Owner::new(binding.clone(), config.clone()).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    owner.start().unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let cpu = owner.cpu.as_ref().unwrap().handle();
    cpu.trigger().unwrap();
    spin(|| cpu.status().reports == 1).await;
    let first = cpu.status();
    assert_eq!(
        (first.samples, first.history_len, first.level),
        (1, 1, 9.into())
    );
    assert_eq!(
        first.latest,
        Some(cpu::Value::Number(cpu::Number::Integer(80.into())))
    );
    assert!(owner.status().sampler.is_none() && owner.status().group.is_none());
    let old = node.client();
    binding_owner.install(bindings::Pool::new(old.clone()), 1);
    node.stop_worker();
    let replacement = ae_storage::pool::worker::Worker::spawn(
        node.db.clone(),
        ae_protocol::NetworkProfile::mainnet(),
        Default::default(),
        ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    binding_owner.install(bindings::Pool::new(replacement.client()), 2);
    assert!(!old.same_worker(&replacement.client()));
    cpu.trigger().unwrap();
    spin(|| cpu.status().reports == 2).await;
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 3)
    );
    assert_eq!(cpu.status().history_len, 2);
    assert_eq!(owner.start(), Err(Error::Started));
    owner.stop_sampling().await.unwrap();
    assert!(cpu.status().joined && !queue.status().closed);
    let mut finish = Box::pin(owner.finish());
    assert!(once(finish.as_mut()).await.is_pending());
    drop(finish);
    assert!(queue.status().closed && queue.status().active == 1);
    drop(held);
    within(owner.finish()).await.unwrap();
    replacement.shutdown().unwrap();
    let mut fresh = Owner::new(binding, config).unwrap();
    fresh.start().unwrap();
    assert_eq!(fresh.status().cpu.unwrap().history_len, 0);
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (2, 4)
    );
    within(fresh.finish()).await.unwrap();
}

#[tokio::test]
async fn explicit_mixed_profile_retries_failed_initialization_and_publishes_one_complete_report() {
    let node = Node::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let config = Config {
        sampling: Sampling::MempoolCpu,
        thresholds: vec![(0.into(), 3.into())],
        cpu: Some(CpuConfig::native_fallback({
            let calls = calls.clone();
            Arc::new(move || {
                let attempt = calls.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    return Err(cpu::ReadError::Read);
                }
                Ok(Box::new(move || {
                    if attempt == 1 {
                        Err(cpu::ReadError::Read)
                    } else {
                        Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(90.into())]))
                    }
                }) as Box<dyn cpu::Source>)
            })
        })),
        ..Default::default()
    };
    let mut owner =
        Owner::new(bindings::Admission::fixed(&node.db, node.client()), config).unwrap();
    for _ in 0..2 {
        assert!(matches!(owner.start(), Err(Error::Group(_))));
        assert!(!owner.started);
        assert!(
            owner.status().cpu.is_none()
                && owner.status().sampler.is_none()
                && owner.status().group.is_none()
        );
        assert!(!owner.handle().status().closed);
    }
    owner.start().unwrap();
    let group = owner.group.as_ref().unwrap().handle();
    let mut reports = group.subscribe().unwrap();
    group.trigger().unwrap();
    let report = within(reports.recv()).await.unwrap();
    assert_eq!(
        *report,
        vec![
            (Indicator::Cpu, 2.into()),
            (b"mempool.size".to_vec().into(), 3.into())
        ]
    );
    assert_eq!(
        (
            group.status().reports,
            group.status().mempool.history_len,
            group.status().cpu.unwrap().history_len
        ),
        (1, 1, 1)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    within(owner.finish()).await.unwrap();
    assert!(group.status().joined);
}

#[tokio::test]
async fn cpu_first_order_survives_pool_replacement_and_cancelled_finish() {
    let mut node = Node::new();
    let first_client = node.client();
    within(first_client.force_push(transaction()).unwrap())
        .await
        .unwrap();
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    let binding_owner = Arc::new(binding_owner);
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let config = Config {
        sampling: Sampling::CpuMempool,
        thresholds: vec![(1.into(), 7.into())],
        cpu: Some(CpuConfig::native_fallback({
            let calls = calls.clone();
            let reads = reads.clone();
            let binding_owner = binding_owner.clone();
            let first_client = first_client.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let reads = reads.clone();
                let binding_owner = binding_owner.clone();
                let first_client = first_client.clone();
                let mut initial = true;
                let mut install = true;
                Ok(Box::new(move || {
                    reads.fetch_add(1, Ordering::SeqCst);
                    if !std::mem::take(&mut initial) && std::mem::take(&mut install) {
                        // The sibling must observe the binding published during
                        // this CPU callback, proving the forwarded read order.
                        binding_owner.install(bindings::Pool::new(first_client.clone()), 1);
                    }
                    Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(90.into())]))
                }) as Box<dyn cpu::Source>)
            })
        })),
        ..Default::default()
    };
    let mut owner = Owner::new(binding, config).unwrap();
    owner.start().unwrap();
    assert_eq!(owner.start(), Err(Error::Started));
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let group = owner.group.as_ref().unwrap().handle();
    let mut reports = group.subscribe().unwrap();
    group.trigger().unwrap();
    assert_eq!(
        *within(reports.recv()).await.unwrap(),
        vec![
            (Indicator::Cpu, 2.into()),
            (b"mempool.size".to_vec().into(), 7.into()),
        ]
    );
    let first = group.status();
    assert_eq!(
        (first.mempool.history_len, first.cpu.unwrap().history_len),
        (1, 1)
    );
    node.stop_worker();
    let replacement = ae_storage::pool::worker::Worker::spawn(
        node.db.clone(),
        ae_protocol::NetworkProfile::mainnet(),
        Default::default(),
        ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!first_client.same_worker(&replacement.client()));
    binding_owner.install(bindings::Pool::new(replacement.client()), 2);
    group.trigger().unwrap();
    let second = within(reports.recv()).await.unwrap();
    assert_eq!(*second, group.status().report);
    let status = group.status();
    assert_eq!(
        (
            status.samples,
            status.mempool.history_len,
            status.cpu.unwrap().history_len
        ),
        (2, 2, 2)
    );
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 3)
    );
    owner.stop_sampling().await.unwrap();
    assert!(group.status().joined && !queue.status().closed);
    let mut finish = Box::pin(owner.finish());
    assert!(once(finish.as_mut()).await.is_pending());
    drop(finish);
    assert!(queue.status().closed && queue.status().active == 1);
    drop(held);
    within(owner.finish()).await.unwrap();
    replacement.shutdown().unwrap();
}

#[tokio::test]
async fn unavailable_cpu_profiles_commit_feedback_and_retain_accepted_lease_custody() {
    let node = Node::new();
    within(node.client().force_push(transaction()).unwrap())
        .await
        .unwrap();
    for reason in [
        cpu::unavailable::Reason::NotStarted,
        cpu::unavailable::Reason::Disabled,
    ] {
        for sampling in [Sampling::Cpu, Sampling::MempoolCpu, Sampling::CpuMempool] {
            let binding = if sampling == Sampling::Cpu {
                // No mempool source exists in this CPU-only branch.
                bindings::Owner::new(&node.db).1
            } else {
                bindings::Admission::fixed(&node.db, node.client())
            };
            let config = Config {
                sampling,
                cpu: Some(CpuConfig::unavailable(reason)),
                thresholds: vec![(1.into(), 7.into())],
                feedback: feedback::IndicatorSettings {
                    counter_modifiers: vec![(Indicator::Cpu, 20.into())],
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut owner = Owner::new(binding, config).unwrap();
            owner.start().unwrap();
            assert_eq!(owner.start(), Err(Error::Started));
            let queue = owner.handle();
            if sampling == Sampling::Cpu {
                let cpu = owner.cpu.as_ref().unwrap().handle();
                assert_eq!(cpu.status().history_len, 0);
                assert_eq!(cpu.status().level, 0.into());
                let mut reports = cpu.subscribe().unwrap();
                cpu.trigger().unwrap();
                assert_eq!(*within(reports.recv()).await.unwrap(), 3.into());
                let status = cpu.status();
                assert_eq!(
                    (
                        status.samples,
                        status.successful,
                        status.sample_errors,
                        status.reports
                    ),
                    (1, 1, 0, 1)
                );
                assert_eq!(status.latest, Some(cpu::Value::Undefined));
                assert!(owner.sampler.is_none() && owner.group.is_none());
            } else {
                let group = owner.group.as_ref().unwrap().handle();
                assert_eq!(group.status().cpu.unwrap().history_len, 0);
                let mut reports = group.subscribe().unwrap();
                group.trigger().unwrap();
                assert_eq!(
                    *within(reports.recv()).await.unwrap(),
                    vec![
                        (Indicator::Cpu, 3.into()),
                        (b"mempool.size".to_vec().into(), 7.into())
                    ]
                );
                let status = group.status();
                assert_eq!(
                    (
                        status.samples,
                        status.successful,
                        status.sample_errors,
                        status.reports
                    ),
                    (1, 1, 0, 1)
                );
                assert_eq!(status.mempool.history_len, 1);
                let cpu = status.cpu.unwrap();
                assert_eq!(cpu.latest, Some(cpu::Value::Undefined));
                assert_eq!(cpu.history_len, 1);
                assert!(owner.sampler.is_none() && owner.cpu.is_none());
            }
            // The notification follows the real modifier commit: 5 - 60% = 2.
            let first = within(queue.ask()).await.unwrap();
            let second = within(queue.ask()).await.unwrap();
            let mut waiting = Box::pin(queue.ask());
            assert!(once(waiting.as_mut()).await.is_pending());
            assert_eq!((queue.status().active, queue.status().waiting), (2, 1));
            drop(waiting);
            spin(|| queue.status().waiting == 0).await;
            owner.stop_sampling().await.unwrap();
            assert!(!queue.status().closed);
            let status = owner.status();
            assert!(
                status.cpu.is_some_and(|cpu| cpu.joined)
                    || status.group.is_some_and(|group| group.joined)
            );
            let mut finish = Box::pin(owner.finish());
            assert!(once(finish.as_mut()).await.is_pending());
            drop(finish);
            assert!(queue.status().closed && queue.status().active == 2);
            drop((first, second));
            within(owner.finish()).await.unwrap();
            assert_eq!((queue.status().active, queue.status().waiting), (0, 0));
        }
    }
}
