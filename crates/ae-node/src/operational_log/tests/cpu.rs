use super::*;
use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};

fn unavailable(log: &Handle, reason: cpu::unavailable::Reason) -> Box<dyn cpu::Source> {
    (log.cpu_factory(CpuConfig::unavailable(reason).factory))().unwrap()
}
fn read(source: &mut dyn cpu::Source) {
    assert!(matches!(source.read(), Ok(cpu::Reading::NonList)));
}

#[tokio::test]
async fn cpu_warning_reasons_initialization_samples_and_owner_exhaustion_are_bounded() {
    let dir = Directory::new();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            console: false,
            ..Limits::default()
        },
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    let mut first = unavailable(&log, cpu::unavailable::Reason::NotStarted);
    let mut second = unavailable(&log, cpu::unavailable::Reason::Disabled);
    assert_eq!(log.status().accepted, 0);
    for _ in 0..13 {
        read(first.as_mut());
        read(second.as_mut());
    }
    within(log.flush()).await.unwrap();
    let rows = dir.records(Sink::General);
    assert_eq!(rows.len(), 26);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["level"], "warning");
        assert_eq!(row["sink"], Sink::General.filename());
        let message = row["message"].as_str().unwrap();
        let (id, reason) = if i % 2 == 0 {
            (1, "not_started")
        } else {
            (2, "disabled")
        };
        let phase = if i < 2 { "initialization" } else { "sample" };
        assert_eq!(
            message,
            format!(
                "CPU service unavailable: service=cpu_sup caller=tx_pool_cpu owner={id} phase={phase} reason={reason}"
            )
        );
    }
    lock(&log.0.state).next_cpu_owner = Some(u64::MAX);
    let mut last = unavailable(&log, cpu::unavailable::Reason::Disabled);
    let mut exhausted = unavailable(&log, cpu::unavailable::Reason::Disabled);
    read(last.as_mut());
    read(exhausted.as_mut());
    within(log.flush()).await.unwrap();
    let rows = dir.records(Sink::General);
    assert!(
        rows[26]["message"]
            .as_str()
            .unwrap()
            .contains(&format!("owner={} ", u64::MAX))
    );
    assert!(
        rows[27]["message"]
            .as_str()
            .unwrap()
            .contains("owner=unassigned ")
    );
    assert!(lock(&log.0.state).next_cpu_owner.is_none());
    drop((first, second, last, exhausted));
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined);
    assert_eq!((done.accepted, done.written), (28, 28));
}

#[tokio::test]
async fn cpu_logging_refusal_and_provider_failures_preserve_read_results() {
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            records: 1,
            ..Limits::default()
        },
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    )
    .unwrap();
    let log = owner.handle();
    let mut source = unavailable(&log, cpu::unavailable::Reason::NotStarted);
    read(source.as_mut());
    within(wait).await.unwrap();
    read(source.as_mut());
    read(source.as_mut());
    assert_eq!((log.status().accepted, log.status().queue_dropped), (2, 1));
    release.send(()).unwrap();
    // The single-slot queue may still contain the accepted second warning.
    within(async {
        while log.status().queued != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    within(log.flush()).await.unwrap();
    let mut settings = dir.settings();
    settings.level = Some(Level::None);
    log.configure(settings).unwrap();
    read(source.as_mut());
    assert_eq!(log.status().filtered, 1);
    let before = log.status().accepted;
    let factory = log.cpu_factory(Arc::new(|| Err(cpu::ReadError::Read)));
    assert!(matches!(factory(), Err(cpu::ReadError::Read)));
    let factory = log.cpu_factory(Arc::new(|| {
        Ok(Box::new(|| Err(cpu::ReadError::Read)) as Box<dyn cpu::Source>)
    }));
    assert!(matches!(
        factory().unwrap().read(),
        Err(cpu::ReadError::Read)
    ));
    let factory = log.cpu_factory(Arc::new(|| {
        Ok(Box::new(|| Ok(cpu::Reading::NonList)) as Box<dyn cpu::Source>)
    }));
    read(factory().unwrap().as_mut());
    struct Declared(bool);
    impl cpu::Source for Declared {
        fn unavailable_reason(&self) -> Option<cpu::unavailable::Reason> {
            Some(cpu::unavailable::Reason::Disabled)
        }
        fn read(&mut self) -> Result<cpu::Reading, cpu::ReadError> {
            if self.0 {
                Err(cpu::ReadError::Read)
            } else {
                Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
            }
        }
    }
    let factory = log.cpu_factory(Arc::new(|| {
        Ok(Box::new(Declared(true)) as Box<dyn cpu::Source>)
    }));
    assert!(matches!(
        factory().unwrap().read(),
        Err(cpu::ReadError::Read)
    ));
    let factory = log.cpu_factory(Arc::new(|| {
        Ok(Box::new(Declared(false)) as Box<dyn cpu::Source>)
    }));
    assert!(matches!(
        factory().unwrap().read(),
        Ok(cpu::Reading::PerCpu(_))
    ));
    assert_eq!(log.status().accepted, before);
    assert_eq!(log.status().filtered, 1);
    log.close();
    read(source.as_mut());
    let done = within(owner.shutdown()).await.unwrap();
    assert_eq!((done.accepted, done.written), (2, 2));
    assert!(done.joined);
    let small = Directory::new();
    let owner = Owner::with_console(
        small.settings(),
        Limits {
            record_bytes: 32,
            console: false,
            ..Limits::default()
        },
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    read(unavailable(&log, cpu::unavailable::Reason::Disabled).as_mut());
    assert_eq!(log.status().accepted, 0);
    assert!(within(owner.shutdown()).await.unwrap().joined);
}
