use super::super::super::pool_supervision::{replaced, transactions};
use super::*;

#[tokio::test]
async fn optional_admission_and_maintenance_follow_pool_generations_without_owning_the_publisher() {
    let node = Node::new(1);
    let mut c = policy_producer(&node);
    let producer = c.pool_binding();
    let tx = transactions(1).remove(0);
    c.pool()
        .push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    let (config, _resources) = all_services().await;
    let (mut h, service) = optional::create(&mut c, config.clone()).unwrap();
    let task = tokio::spawn(service.run());
    worker_ready(&mut h).await;
    let bindings = h.bindings();
    let old = bindings.admission.current().unwrap().client;
    let maintenance = bindings.pool_gc.as_ref().unwrap().current().unwrap();
    let pending = maintenance.ttl(tx.hash()).unwrap();
    let submitted = maintenance.info().submitted;
    c.request_pool_restart(1).unwrap();
    within(async {
        while h.status().ready || bindings.admission.current().is_some() {
            h.changed().await.unwrap();
        }
    })
    .await;
    assert!(!bindings.admission.is_closed() && h.status().error.is_none());
    assert!(matches!(
        maintenance.ttl(tx.hash()),
        Err(ae_sync::pool_gc::Error::AdmissionUnavailable)
    ));
    assert_eq!(maintenance.info().submitted, submitted);
    replaced(&mut c, 2);
    assert!(within(pending).await.unwrap().value >= 0.into());
    within(async {
        while !h.status().ready || h.status().admission_generation != 2 {
            h.changed().await.unwrap();
        }
    })
    .await;
    assert!(old.info().joined);
    assert!(
        within(maintenance.ttl(tx.hash()).unwrap())
            .await
            .unwrap()
            .value
            >= 0.into()
    );
    assert_eq!(maintenance.info().last_admission_generation, Some(2));
    assert_eq!(h.status().restart_attempts, 1);
    h.shutdown();
    assert!(within(task).await.unwrap().joined);
    assert!(bindings.admission.is_closed() && !producer.is_closed());
    assert!(producer.current().unwrap().client.info().accepting);
    let (mut h, service) = optional::create(&mut c, config).unwrap();
    let task = tokio::spawn(service.run());
    worker_ready(&mut h).await;
    assert_eq!(
        (h.status().admission_generation, h.status().restart_attempts),
        (2, 1)
    );
    c.request_pool_restart(2).unwrap();
    replaced(&mut c, 3);
    within(async {
        while h.status().admission_generation != 3 {
            h.changed().await.unwrap();
        }
    })
    .await;
    h.shutdown();
    assert!(within(task).await.unwrap().joined);
    assert!(shutdown(c).pool.unwrap().joined);
}

#[tokio::test]
async fn ordinary_votes_and_optional_replacements_share_one_terminal_worker_group() {
    for last_pool in [false, true] {
        let node = Node::new(1);
        let mut c = policy_producer(&node);
        let eoe = c.eoe();
        let (config, _resources) = all_services().await;
        let (mut h, service) = optional::create(&mut c, config).unwrap();
        let task = tokio::spawn(service.run());
        worker_ready(&mut h).await;
        for attempt in 1..=6 {
            let kind = if last_pool {
                attempt % 3
            } else {
                (attempt - 1) % 3
            };
            match kind {
                0 => {
                    let generation = c.status().pool.generation;
                    c.request_pool_restart(generation).unwrap();
                    if attempt < 6 {
                        replaced(&mut c, generation + 1);
                    } else {
                        let now = Instant::now();
                        let end = now + Duration::from_secs(5);
                        loop {
                            match c.step(1000, now) {
                                Err(conductor::Error::PoolRestartLimit) => break,
                                other => {
                                    other.unwrap();
                                    c.take_output();
                                }
                            }
                            assert!(Instant::now() < end);
                            tokio::task::yield_now().await;
                        }
                    }
                }
                1 => {
                    let generation = c.status().votes.generation;
                    c.request_vote_restart(generation).unwrap();
                    super::super::super::vote_supervision::replaced(&mut c, generation + 1);
                }
                _ => {
                    let generation = h.status().capabilities_generation;
                    let result = h
                        .restart(Child::Capabilities, generation)
                        .unwrap()
                        .wait()
                        .await;
                    assert_eq!(
                        result,
                        if attempt < 6 {
                            Ok(generation + 1)
                        } else {
                            Err(supervisor::Error::RestartLimit)
                        }
                    );
                }
            }
            assert_eq!(c.status().pool.restart_attempts, attempt);
        }
        assert!(matches!(
            c.step(1000, Instant::now()),
            Err(conductor::Error::PoolRestartLimit
                | conductor::Error::Owner(managed::Error::VoteRestartLimit))
        ));
        let status = within(task).await.unwrap();
        assert!(status.joined && status.error == Some(supervisor::Error::RestartLimit));
        assert_eq!(status.restart_attempts, 6);
        assert!(c.pool_binding().is_closed() && c.vote_binding().is_closed());
        assert!(!c.pool().info().accepting && !c.votes().info().accepting);
        assert!(eoe.same_runtime(&c.eoe()) && !eoe.is_closed());
        assert_eq!(c.status().consensus.attempts, 0);
        drop(shutdown(c));
    }
}

#[tokio::test]
async fn optional_feedback_samples_live_conductor_pool_across_replacement_and_joins_independently()
{
    let node = Node::new(1);
    let mut c = policy_producer(&node);
    let producer = c.pool_binding();
    let txs = transactions(1);
    c.pool()
        .push(txs[0].clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    let feedback = ae_sync::tx_pool_feedback::Config {
        thresholds: vec![(1.into(), 1.into()), (2.into(), 2.into())],
        ..Default::default()
    };
    let config = optional::Config {
        tx_pool_push: Some(feedback),
        gc: None,
        pool_gc: None,
        capabilities: None,
        poll: Duration::from_millis(1),
        ..Default::default()
    };
    let (mut h, service) = optional::create(&mut c, config).unwrap();
    let task = tokio::spawn(service.run());
    // Startup awaits the owned blocking threads. Pause only after readiness
    // so Tokio cannot auto-advance its deadline while they are running.
    worker_ready(&mut h).await;
    tokio::time::pause();
    let queue = h.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    assert_eq!(
        h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .sampler
            .as_ref()
            .unwrap()
            .samples,
        0
    );
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .sampler
            .as_ref()
            .unwrap()
            .reports
            == 1
        {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let first = h.status().tx_pool_push.unwrap().sampler.unwrap();
    assert_eq!(
        (
            first.samples,
            first.reports,
            first.latest,
            first.level,
            first.history_len
        ),
        (1, 1, Some(1.into()), 1.into(), 1)
    );
    c.request_pool_restart(1).unwrap();
    replaced(&mut c, 2);
    c.pool()
        .push(txs[1].clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(
        queue.status().active,
        1,
        "replacement retains the queue lease"
    );
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .sampler
            .as_ref()
            .unwrap()
            .reports
            == 2
        {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let second = h.status().tx_pool_push.unwrap().sampler.unwrap();
    assert_eq!(
        (
            second.samples,
            second.reports,
            second.latest,
            second.level,
            second.history_len
        ),
        (2, 2, Some(2.into()), 2.into(), 2)
    );
    tokio::time::resume();
    drop(held);
    h.shutdown();
    let status = within(task).await.unwrap();
    assert!(status.joined && status.error.is_none());
    assert!(status.tx_pool_push.unwrap().sampler.unwrap().joined);
    assert!(queue.status().closed && !producer.is_closed());
    assert!(producer.current().unwrap().client.info().running);
    assert!(shutdown(c).pool.unwrap().joined);
}

#[tokio::test]
async fn grouped_feedback_uses_direct_conductor_binding_and_retains_cpu_history() {
    use ae_sync::jobs::sampler::cpu;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let node = Node::new(1);
    let mut c = policy_producer(&node);
    let producer = c.pool_binding();
    let txs = transactions(1);
    c.pool()
        .push(txs[0].clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    let feedback = ae_sync::tx_pool_feedback::Config {
        timing: ae_sync::jobs::sampler::Timing::new(10_000, 1_000).unwrap(),
        thresholds: vec![(1.into(), 1.into()), (2.into(), 2.into())],
        cpu: Some(ae_sync::tx_pool_feedback::CpuConfig::native_fallback({
            let calls = calls.clone();
            let reads = reads.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                let reads = reads.clone();
                Ok(Box::new(move || {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
                }) as Box<dyn cpu::Source>)
            })
        })),
        ..Default::default()
    };
    let config = optional::Config {
        tx_pool_push: Some(feedback),
        gc: None,
        pool_gc: None,
        capabilities: None,
        poll: Duration::from_millis(1),
        ..Default::default()
    };
    let (mut h, service) = optional::create(&mut c, config).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let task = tokio::spawn(service.run());
    // Startup awaits the owned blocking threads. Pause only after readiness
    // so Tokio cannot auto-advance its deadline while they are running.
    worker_ready(&mut h).await;
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 1)
    );
    tokio::time::pause();
    let queue = h.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    assert_eq!(
        h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .group
            .as_ref()
            .unwrap()
            .samples,
        0
    );
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if h.status().tx_pool_push.unwrap().group.unwrap().samples == 1 {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let delayed = h.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!((delayed.samples, delayed.reports), (1, 0));
    tokio::time::advance(Duration::from_millis(1_002)).await;
    for _ in 0..256 {
        if h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .group
            .as_ref()
            .unwrap()
            .reports
            == 1
        {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let first = h.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        (
            first.samples,
            first.reports,
            first.mempool.latest,
            first.mempool.level,
            first.mempool.history_len
        ),
        (1, 1, Some(1.into()), 1.into(), 1)
    );
    assert_eq!(first.cpu.as_ref().unwrap().history_len, 1);
    assert_eq!(
        first.cpu.as_ref().unwrap().latest,
        Some(cpu::Value::Number(cpu::Number::Integer(80.into())))
    );
    assert!(h.status().tx_pool_push.unwrap().sampler.is_none());
    c.request_pool_restart(1).unwrap();
    replaced(&mut c, 2);
    c.pool()
        .push(txs[1].clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(
        queue.status().active,
        1,
        "replacement retains the queue lease"
    );
    tokio::time::advance(Duration::from_millis(10_002)).await;
    for _ in 0..256 {
        if h.status().tx_pool_push.unwrap().group.unwrap().samples == 2 {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let delayed = h.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!((delayed.samples, delayed.reports), (2, 1));
    tokio::time::advance(Duration::from_millis(1_002)).await;
    for _ in 0..256 {
        if h.status()
            .tx_pool_push
            .as_ref()
            .unwrap()
            .group
            .as_ref()
            .unwrap()
            .reports
            == 2
        {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    let second = h.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        (
            second.samples,
            second.reports,
            second.mempool.latest,
            second.mempool.level,
            second.mempool.history_len
        ),
        (2, 2, Some(2.into()), 2.into(), 2)
    );
    assert_eq!(second.cpu.as_ref().unwrap().history_len, 2);
    assert_eq!(
        second.cpu.as_ref().unwrap().latest,
        first.cpu.as_ref().unwrap().latest
    );
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (1, 3)
    );
    assert!(h.status().tx_pool_push.unwrap().sampler.is_none());
    tokio::time::resume();
    drop(held);
    h.shutdown();
    let status = within(task).await.unwrap();
    assert!(status.joined && status.error.is_none());
    assert!(status.tx_pool_push.unwrap().group.unwrap().joined);
    assert!(queue.status().closed && !producer.is_closed());
    assert!(producer.current().unwrap().client.info().running);
    assert!(shutdown(c).pool.unwrap().joined);
}
