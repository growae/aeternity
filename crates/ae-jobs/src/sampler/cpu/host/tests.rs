use super::*;
use crate::scalar::Bounds;

fn ticks(user: u32, idle: u32) -> Vec<ae_cpu_host::Ticks> {
    vec![ae_cpu_host::Ticks {
        cpu: 0,
        user,
        nice: 0,
        system: 0,
        idle,
        ..ae_cpu_host::Ticks::default()
    }]
}

#[test]
fn host_outcomes_preserve_or_reset_only_their_own_baseline() {
    let mut source = HostSource::new(2).unwrap();
    let mut other = HostSource::new(2).unwrap();
    source.apply_result(Ok(ticks(10, 90))).unwrap();
    other.apply_result(Ok(ticks(40, 160))).unwrap();
    let other_before = other.reducer.baseline().to_vec();
    let before = source.reducer.baseline().to_vec();
    let unavailable = source
        .apply_result(Err(ae_cpu_host::Error::Unsupported))
        .unwrap();
    assert!(matches!(&unavailable, Reading::NonList));
    assert_eq!(
        super::super::reduce(unavailable, Bounds::default()).unwrap(),
        super::super::Value::Undefined
    );
    assert_eq!(source.reducer.baseline(), &before);
    for error in [
        ae_cpu_host::Error::Acquisition(5),
        ae_cpu_host::Error::HostUnavailable,
    ] {
        source.apply_result(Ok(ticks(10, 90))).unwrap();
        assert!(matches!(
            source.apply_result(Err(error)).unwrap(),
            Reading::NonList
        ));
        assert!(source.reducer.baseline().is_empty());
        assert_eq!(source.last_error(), Some(error));
        assert_eq!(other.reducer.baseline(), &other_before);
        let observed = source.apply_result(Ok(ticks(30, 70))).unwrap();
        let Reading::PerCpu(values) = observed else {
            panic!("expected per-CPU reading after reset");
        };
        assert_eq!(values.len(), 1);
        let Number::Float(busy) = &values[0] else {
            panic!("expected relative float after reset");
        };
        assert_eq!(busy.get().to_bits(), 30.0_f64.to_bits());
        assert_eq!(source.reducer.baseline()[0].user, 30);
        assert_eq!(source.last_error(), None);
    }
}

#[test]
fn host_local_failures_preserve_baseline_and_construction_is_pure() {
    fn source_bound<T: Source>() {}
    source_bound::<HostSource>();
    assert!(matches!(HostSource::new(0), Err(ae_cpu_host::Error::Limit)));
    assert!(matches!(
        HostSource::new(257),
        Err(ae_cpu_host::Error::Limit)
    ));
    let mut source = HostSource::new(1).unwrap();
    assert!(source.reducer.baseline().is_empty());
    assert_eq!(source.last_error(), None);
    source.apply_result(Ok(ticks(10, 90))).unwrap();
    let before = source.reducer.baseline().to_vec();
    for error in [
        ae_cpu_host::Error::Shape,
        ae_cpu_host::Error::Limit,
        ae_cpu_host::Error::Cleanup(11),
    ] {
        assert!(matches!(
            source.apply_result(Err(error)),
            Err(ReadError::Read)
        ));
        assert_eq!(source.reducer.baseline(), &before);
        assert_eq!(source.last_error(), Some(error));
    }
    let too_many = vec![ticks(20, 180)[0]; 2];
    assert!(matches!(
        source.apply_result(Ok(too_many)),
        Err(ReadError::Read)
    ));
    assert_eq!(source.reducer.baseline(), &before);
    source.apply_result(Ok(ticks(20, 180))).unwrap();
    assert_eq!(source.last_error(), None);
    assert_eq!(source.reducer.baseline()[0].user, 20);
}

#[test]
fn host_linux_state_projection_preserves_busy_and_nonbusy_partition() {
    let mut source = HostSource::new(1).unwrap();
    // Exercise the Linux profile without choosing a host OS or reading one.
    source.reducer = counters::Reducer::new(counters::Platform::Linux, 1).unwrap();
    source
        .apply_result(Ok(vec![ae_cpu_host::Ticks {
            cpu: 0,
            user: 10,
            nice: 4,
            system: 3,
            idle: 60,
            wait: 15,
            hard_irq: 2,
            soft_irq: 1,
            steal: 5,
        }]))
        .unwrap();
    let result = source
        .apply_result(Ok(vec![ae_cpu_host::Ticks {
            cpu: 0,
            user: 30,
            nice: 4,
            system: 8,
            idle: 100,
            wait: 35,
            hard_irq: 5,
            soft_irq: 3,
            steal: 15,
        }]))
        .unwrap();
    let Reading::PerCpu(values) = result else {
        panic!("expected per-CPU list");
    };
    let Number::Float(busy) = &values[0] else {
        panic!("expected relative float");
    };
    // Same positive-delta Linux-shaped row as the accepted Darwin helper
    // capture, not an observation of actual Linux acquisition.
    assert_eq!(busy.get().to_bits(), 30.0_f64.to_bits());
    let row = &source.reducer.baseline()[0];
    assert_eq!(
        (row.wait, row.hard_irq, row.soft_irq, row.steal),
        (35, 5, 3, 15)
    );
}

#[cfg(target_os = "macos")]
#[test]
#[ignore = "requires explicit Darwin host access"]
fn actual_darwin_initial_baseline_and_two_reads_have_bounded_finite_shape() {
    let mut source = HostSource::new(Bounds::default().entries).unwrap();
    // Exactly three synchronous calls, no sleep or spawned worker. The first is
    // the normal discarded baseline. No value is a utilization accuracy oracle.
    for _ in 0..3 {
        let Reading::PerCpu(values) = source.read().unwrap() else {
            panic!(
                "real Darwin acquisition unavailable: {:?}",
                source.last_error()
            );
        };
        assert!(!values.is_empty() && values.len() <= Bounds::default().entries);
        assert_eq!(source.last_error(), None);
        for value in values {
            let Number::Float(value) = value else {
                panic!("expected native relative float");
            };
            assert!(value.get().is_finite());
            assert!((0.0..=100.0).contains(&value.get()));
        }
        assert!(!source.reducer.baseline().is_empty());
    }
    // Successful read includes normal VM-array and host-right release results.
}
