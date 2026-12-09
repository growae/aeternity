use super::*;
use ae_node::{
    application::{self, Plan},
    configuration::{
        Configuration,
        application_input::Snapshot,
        execution::Specification,
        resolution::{Context, Directories},
    },
};
use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicUsize},
};

fn capture(lab: &Lab) -> Snapshot {
    Snapshot::capture(
        &[lab.0.join("cpu.config")],
        &lab.0,
        &lab.0,
        &BTreeMap::new(),
    )
    .unwrap()
}
fn plan(
    lab: &Lab,
    snapshot: &Snapshot,
    provider: Option<CpuConfig>,
) -> Result<Plan, application::Error> {
    let mut value = lab.config();
    value["system"]["dev_mode"] = json!(false);
    value["system"]["offline_mode"] = json!(true);
    value["mining"]["strictly_follow_top"] = json!(true);
    value["chain"]["persist"] = json!(false);
    let config = Configuration::from_value(value).unwrap();
    let mut context = Context::new(Directories {
        home: lab.0.to_str().unwrap().into(),
        data: lab.0.join("data").to_str().unwrap().into(),
        log: lab.0.join("log").to_str().unwrap().into(),
    })
    .unwrap();
    snapshot.apply(&mut context).unwrap();
    let profile = Specification::from_value(&profile::default_value()).unwrap();
    let mut options = application::Options::new(
        lab.0.clone(),
        lab.0.join("chain"),
        ae_node::http::DryRunConfig::new(
            env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
            lab.0.join("dry-run"),
        ),
    );
    options.cpu_sampler = provider;
    Plan::load(&config, Arc::new(context), &profile, options)
}
fn write(lab: &Lab, level: u64) {
    std::fs::write(lab.0.join("cpu.config"), format!("[{{jobs,[{{samplers,[{{cpu,jobs_sampler_cpu,[{{levels,[{{0,{level}}}]}}]}}]}},{{sample_interval,60000}},{{sample_update_delay,0}}]}}].")).unwrap();
}
fn provider(calls: &Arc<AtomicUsize>, reads: &Arc<AtomicUsize>) -> CpuConfig {
    CpuConfig::native_fallback({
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
    })
}

#[test]
fn operator_cpu_plan_accepts_unavailable_service_and_never_acquires_during_preflight() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let lab = Lab::new("on_demand", false);
    write(&lab, 7);
    let snapshot = capture(&lab);
    let unavailable = plan(&lab, &snapshot, None).unwrap();
    assert!(!unavailable.database().exists());
    let calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut source = provider(&calls, &reads);
    source.levels = vec![
        (cpu::Number::Integer(0.into()), 0.into());
        ae_sync::jobs::scalar::Bounds::default().entries + 1
    ];
    let staged = plan(&lab, &snapshot, Some(source)).unwrap();
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (0, 0)
    );
    for enabled in [false, true] {
        // Retaining an os_mon flag does not create a local provider or suppress
        // an explicitly supplied one. Both decisions remain acquisition-free.
        std::fs::write(lab.0.join("cpu.config"), format!("[{{jobs,[{{samplers,[{{cpu,jobs_sampler_cpu,[]}}]}}]}},{{os_mon,[{{start_cpu_sup,{enabled}}}]}}].")).unwrap();
        let snapshot = capture(&lab);
        assert_eq!(snapshot.retained_only(), vec![("os_mon", "start_cpu_sup")]);
        plan(&lab, &snapshot, None).unwrap();
        plan(&lab, &snapshot, Some(provider(&calls, &reads))).unwrap();
    }
    assert_eq!(
        (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
        (0, 0)
    );
    assert!(!staged.database().exists() && !lab.0.join("keys").exists());
    assert!(!lab.0.join("dry-run").exists());
}

#[tokio::test]
async fn operator_cpu_owner_survives_admission_replacement_and_new_root_uses_new_snapshot_provider()
{
    let lab = Lab::new("on_demand", false);
    write(&lab, 7);
    let original = capture(&lab);
    let first_calls = Arc::new(AtomicUsize::new(0));
    let first_reads = Arc::new(AtomicUsize::new(0));
    let second_calls = Arc::new(AtomicUsize::new(0));
    let second_reads = Arc::new(AtomicUsize::new(0));
    for generation in 0..2 {
        let (snapshot, calls, reads, level) = if generation == 0 {
            (
                original.clone(),
                first_calls.clone(),
                first_reads.clone(),
                7,
            )
        } else {
            (capture(&lab), second_calls.clone(), second_reads.clone(), 4)
        };
        let mut source = provider(&calls, &reads);
        if generation == 0 {
            source.levels = vec![
                (cpu::Number::Integer(0.into()), 0.into());
                ae_sync::jobs::scalar::Bounds::default().entries + 1
            ];
        }
        let staged = plan(&lab, &snapshot, Some(source)).unwrap();
        let prepared = staged.open().unwrap();
        assert_eq!(
            (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
            (0, 0)
        );
        let mut running = prepared.launch().unwrap();
        tokio::time::timeout(Duration::from_secs(10), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let mut handle = running.handle();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !handle.status().ready {
                assert!(handle.status().running && handle.status().failure.is_none());
                handle.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let workers = handle.pow().unwrap().workers().unwrap().clone();
        let status = workers.status().tx_pool_push.unwrap();
        assert!(status.group.is_none() && status.sampler.is_none());
        assert_eq!(status.cpu.unwrap().history_len, 0);
        assert_eq!(
            (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
            (1, 1)
        );
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(60_002)).await;
        for _ in 0..256 {
            if workers.status().tx_pool_push.unwrap().cpu.unwrap().reports == 1 {
                break;
            }
            tokio::time::advance(Duration::from_millis(2)).await;
            tokio::task::yield_now().await;
        }
        let sampled = workers.status().tx_pool_push.unwrap().cpu.unwrap();
        assert_eq!(
            (
                sampled.samples,
                sampled.reports,
                sampled.history_len,
                sampled.level
            ),
            (1, 1, 1, level.into())
        );
        tokio::time::resume();
        let queue = workers.bindings().tx_pool_push.unwrap();
        let held = queue.ask().await.unwrap();
        let binding = workers.bindings().admission;
        let old = binding.current().unwrap().client;
        tokio::time::timeout(
            Duration::from_secs(5),
            workers
                .restart(
                    ae_sync::runtime::workers::Child::Admission,
                    workers.status().admission_generation,
                )
                .unwrap()
                .wait(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!old.same_worker(&binding.current().unwrap().client));
        let retained = workers.status().tx_pool_push.unwrap().cpu.unwrap();
        assert_eq!(
            (retained.samples, retained.history_len, retained.level),
            (1, 1, level.into())
        );
        assert_eq!(
            (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
            (1, 2)
        );
        assert_eq!(queue.status().active, 1);
        if generation == 0 {
            write(&lab, 4);
            assert_eq!(
                original.environment().unwrap().get("jobs", "samplers"),
                snapshot.environment().unwrap().get("jobs", "samplers")
            );
            // A fresh Plan using the retained snapshot does no I/O or acquisition.
            plan(&lab, &original, Some(provider(&first_calls, &first_reads))).unwrap();
        }
        drop(held);
        super::staging::stop(running).await;
        assert!(
            workers.status().joined && workers.status().tx_pool_push.unwrap().cpu.unwrap().joined
        );
        assert!(queue.status().closed && queue.status().active == 0);
    }
    assert_eq!(
        (
            first_calls.load(Ordering::SeqCst),
            first_reads.load(Ordering::SeqCst)
        ),
        (1, 2)
    );
    assert_eq!(
        (
            second_calls.load(Ordering::SeqCst),
            second_reads.load(Ordering::SeqCst)
        ),
        (1, 2)
    );
}

#[tokio::test]
async fn operator_unavailable_cpu_root_retains_history_across_admission_replacement() {
    let lab = Lab::new("on_demand", false);
    write(&lab, 7);
    let snapshot = capture(&lab);
    use ae_node::operational_log::{Limits, Owner, Settings, Sink};
    let settings = |name| Settings {
        root: lab.0.join(name),
        level: None,
        hwm: None,
        history_layout: None,
    };
    let previous = Owner::open(
        settings("previous-log"),
        Limits {
            console: false,
            ..Limits::default()
        },
    )
    .unwrap();
    let logger = Owner::open(
        settings("cpu-log"),
        Limits {
            console: false,
            ..Limits::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    let messages = || {
        std::fs::read_to_string(log.settings().root.join(Sink::General.filename()))
            .unwrap()
            .lines()
            .map(|line| {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(row["level"], "warning");
                row["message"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>()
    };
    let staged = plan(&lab, &snapshot, None).unwrap();
    let mut prepared = staged.open().unwrap();
    prepared.configure_cpu_logging(Some(previous.handle()));
    prepared.configure_cpu_logging(None);
    prepared.configure_cpu_logging(Some(log.clone()));
    assert_eq!(
        (previous.handle().status().accepted, log.status().accepted),
        (0, 0)
    );
    let mut running = prepared.launch().unwrap();
    tokio::time::timeout(Duration::from_secs(10), running.start_http())
        .await
        .unwrap()
        .unwrap();
    let mut handle = running.handle();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !handle.status().ready {
            assert!(handle.status().running && handle.status().failure.is_none());
            handle.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), log.flush())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(messages().len(), 1);
    assert!(messages()[0].contains("owner=1 phase=initialization reason=not_started"));
    let workers = handle.pow().unwrap().workers().unwrap().clone();
    let initial = workers.status().tx_pool_push.unwrap();
    assert!(initial.sampler.is_none() && initial.group.is_none());
    let cpu = initial.cpu.unwrap();
    assert_eq!((cpu.samples, cpu.history_len, cpu.level), (0, 0, 0.into()));
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(60_002)).await;
    for _ in 0..256 {
        if workers.status().tx_pool_push.unwrap().cpu.unwrap().reports == 1 {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    tokio::time::resume();
    let sampled = workers.status().tx_pool_push.unwrap().cpu.unwrap();
    assert_eq!(
        (
            sampled.samples,
            sampled.successful,
            sampled.sample_errors,
            sampled.reports,
            sampled.history_len,
            sampled.level
        ),
        (1, 1, 0, 1, 1, 7.into())
    );
    assert_eq!(sampled.latest, Some(cpu::Value::Undefined));
    let queue = workers.bindings().tx_pool_push.unwrap();
    let held = queue.ask().await.unwrap();
    let binding = workers.bindings().admission;
    let old = binding.current().unwrap().client;
    tokio::time::timeout(
        Duration::from_secs(5),
        workers
            .restart(
                ae_sync::runtime::workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!old.same_worker(&binding.current().unwrap().client));
    let retained = workers.status().tx_pool_push.unwrap().cpu.unwrap();
    assert_eq!(
        (retained.samples, retained.history_len, retained.latest),
        (1, 1, Some(cpu::Value::Undefined))
    );
    assert_eq!(queue.status().active, 1);
    tokio::time::timeout(Duration::from_secs(5), log.flush())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(messages().len(), 2);
    assert!(messages()[1].contains("owner=1 phase=sample reason=not_started"));
    assert_eq!(previous.handle().status().accepted, 0);
    drop(held);
    super::staging::stop(running).await;
    let status = workers.status();
    assert!(status.joined && status.tx_pool_push.unwrap().cpu.unwrap().joined);
    assert!(queue.status().closed && queue.status().active == 0 && queue.status().waiting == 0);

    std::fs::write(lab.0.join("cpu.config"), br#"[{jobs,[{samplers,[{cpu,jobs_sampler_cpu,[{levels,[{0,7}]}]},{<<"mempool.size">>,aec_sampler_tx_pool,[]}]},{sample_interval,60000},{sample_update_delay,0}]}]."#).unwrap();
    let mixed = capture(&lab);
    let mut prepared = plan(&lab, &mixed, None).unwrap().open().unwrap();
    prepared.configure_cpu_logging(Some(log.clone()));
    let mut fresh = prepared.launch().unwrap();
    tokio::time::timeout(Duration::from_secs(10), fresh.start_http())
        .await
        .unwrap()
        .unwrap();
    let mut handle = fresh.handle();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !handle.status().ready {
            assert!(handle.status().running && handle.status().failure.is_none());
            handle.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), log.flush())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(messages().len(), 3);
    assert!(messages()[2].contains("owner=2 phase=initialization reason=not_started"));
    let workers = handle.pow().unwrap().workers().unwrap().clone();
    assert!(workers.status().tx_pool_push.unwrap().cpu.is_none());
    log.close();
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(60_002)).await;
    for _ in 0..256 {
        if workers
            .status()
            .tx_pool_push
            .unwrap()
            .group
            .unwrap()
            .reports
            == 1
        {
            break;
        }
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::task::yield_now().await;
    }
    tokio::time::resume();
    let sampled = workers.status().tx_pool_push.unwrap().group.unwrap();
    assert_eq!(
        (
            sampled.samples,
            sampled.successful,
            sampled.sample_errors,
            sampled.reports
        ),
        (1, 1, 0, 1)
    );
    let cpu = sampled.cpu.unwrap();
    assert_eq!(
        (cpu.history_len, cpu.latest, cpu.level),
        (1, Some(cpu::Value::Undefined), 7.into())
    );
    assert_eq!(log.status().accepted, 3);
    super::staging::stop(fresh).await;
    assert!(workers.status().tx_pool_push.unwrap().group.unwrap().joined);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), logger.shutdown())
            .await
            .unwrap()
            .unwrap()
            .written,
        3
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), previous.shutdown())
            .await
            .unwrap()
            .unwrap()
            .accepted,
        0
    );
}
