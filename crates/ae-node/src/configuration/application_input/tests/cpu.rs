use super::*;
use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::Sampling};

#[test]
fn operator_cpu_profiles_preserve_level_order_and_leave_acquisition_environment_retained() {
    let lab = Lab::new();
    lab.write("sys.config", b"[{jobs,[{samplers,[{cpu,jobs_sampler_cpu,[{levels,[{80,1},{60.5,9},{80,2}]}]}]}]},{os_mon,[{start_cpu_sup,true}]}].");
    let captured = Snapshot::capture(
        &[lab.0.join("sys.config")],
        &lab.0,
        &lab.0,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(captured.projection.sampling, Some(Sampling::Cpu));
    assert_eq!(
        captured.projection.cpu_levels,
        Some(vec![
            (cpu::Number::Integer(80.into()), 1.into()),
            (
                cpu::Number::Float(cpu::FiniteF64::new(60.5).unwrap()),
                9.into()
            ),
            (cpu::Number::Integer(80.into()), 2.into()),
        ])
    );
    assert_eq!(captured.retained_only(), vec![("os_mon", "start_cpu_sup")]);
    assert_eq!(
        captured
            .environment()
            .unwrap()
            .get("os_mon", "start_cpu_sup"),
        Some(&Term::Atom("true".into()))
    );
    lab.write("sys.config", b"[{jobs,[{samplers,[{<<\"mempool.size\">>,aec_sampler_tx_pool,[]},{cpu,jobs_sampler_cpu,[]}]}]}].");
    let mixed = Snapshot::capture(
        &[lab.0.join("sys.config")],
        &lab.0,
        &lab.0,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(mixed.projection.sampling, Some(Sampling::MempoolCpu));
    assert_eq!(
        mixed.projection.cpu_levels.unwrap(),
        vec![
            (cpu::Number::Integer(80.into()), 1.into()),
            (cpu::Number::Integer(90.into()), 2.into()),
            (cpu::Number::Integer(100.into()), 3.into()),
        ]
    );
    lab.write("sys.config", b"[{jobs,[{samplers,[{cpu,jobs_sampler_cpu,[{levels,[{80,1},{60,7}]}]},{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}]}]}].");
    let reversed = Snapshot::capture(
        &[lab.0.join("sys.config")],
        &lab.0,
        &lab.0,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(reversed.projection.sampling, Some(Sampling::CpuMempool));
    assert_eq!(
        reversed.projection.cpu_levels.unwrap(),
        vec![
            (cpu::Number::Integer(80.into()), 1.into()),
            (cpu::Number::Integer(60.into()), 7.into()),
        ]
    );
    // Replacing a file does not mutate the captured raw declaration.
    assert_eq!(captured.projection.sampling, Some(Sampling::Cpu));
    for declaration in [
        "[{cpu,jobs_sampler_cpu,[]},{cpu,jobs_sampler_cpu,[]}]",
        "[{alias,jobs_sampler_cpu,[]}]",
        "[{cpu,custom_cpu,[]}]",
        "[{cpu,jobs_sampler_cpu,[{unknown,1}]}]",
    ] {
        let term = parse_term(&format!("{declaration}.")).unwrap();
        assert!(
            super::super::cpu::selection(Some(&term)).is_err(),
            "{declaration}"
        );
    }
    let empty = parse_term("[{cpu,jobs_sampler_cpu,[{levels,[]}]}].").unwrap();
    assert_eq!(
        super::super::cpu::selection(Some(&empty)).unwrap(),
        (Sampling::Cpu, Some(vec![]))
    );
    assert_eq!(
        super::super::cpu::selection(None).unwrap(),
        (Sampling::Disabled, None)
    );
}
