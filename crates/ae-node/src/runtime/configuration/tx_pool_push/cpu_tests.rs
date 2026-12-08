use super::*;
use crate::{
    configuration::{
        Configuration,
        resolution::{Context, Directories},
    },
    runtime::{Automatic, OnDemand, Settings},
};
use ae_sync::{
    jobs::sampler::cpu,
    tx_pool_feedback::{CpuConfig, Sampling},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[test]
fn raw_cpu_levels_override_provider_levels_identically_in_preflight_and_all_pow_families() {
    assert!(tokio::runtime::Handle::try_current().is_err());
    let mut context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let input = Configuration::from_value(serde_json::json!({})).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let provider = CpuConfig {
        // These unselected levels must not reject a valid operator declaration.
        levels: vec![(cpu::Number::Integer(1.into()), 0.into()); Bounds::default().entries + 1],
        factory: {
            let calls = calls.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(cpu::ReadError::Read)
            })
        },
    };
    assert!(
        Settings::validate_cpu_sampler(&input.resolve(&context).unwrap(), Some(&provider)).is_err()
    );
    let raw = vec![
        (cpu::Number::Integer(80.into()), 1.into()),
        (cpu::Number::Integer(60.into()), 7.into()),
    ];
    context.set_jobs_cpu_levels(raw.clone());
    let automatic = || Automatic {
        config: Default::default(),
        clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
    };
    let target = |settings: &Settings| match settings {
        Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
            s.config.workers.tx_pool_push.as_ref().unwrap().clone()
        }
        Settings::OnDemand(s) => s.config.workers.tx_pool_push.as_ref().unwrap().clone(),
        Settings::Hyperchain(s) => s.config.workers.tx_pool_push.as_ref().unwrap().clone(),
    };
    for sampling in [Sampling::Cpu, Sampling::MempoolCpu, Sampling::CpuMempool] {
        context.set_jobs_sampler_selection(sampling);
        let resolved = input.resolve(&context).unwrap();
        Settings::validate_cpu_sampler(&resolved, Some(&provider)).unwrap();
        Settings::validate_cpu_sampler(&resolved, None).unwrap();
        for mut settings in [
            Settings::Cuckoo(Box::new(automatic())),
            Settings::OnDemandAutomatic(Box::new(automatic())),
            Settings::OnDemand(Box::new(OnDemand {
                config: crate::pow::Config::with_production(crate::pow::Commands::new(None)),
                clock: Arc::new(ae_sync::chain::pow::generator::SystemClock),
            })),
        ] {
            settings.configure_pool_sampler(&resolved, None).unwrap();
            let unavailable = target(&settings);
            assert_eq!(unavailable.sampling, sampling);
            assert_eq!(unavailable.cpu.as_ref().unwrap().levels, raw);
            assert!(matches!(
                (unavailable.cpu.unwrap().factory)().unwrap().read(),
                Ok(cpu::Reading::NonList)
            ));
            settings
                .configure_pool_sampler(&resolved, Some(&provider))
                .unwrap();
            let first = target(&settings);
            assert_eq!(first.sampling, sampling);
            assert_eq!(first.cpu.as_ref().unwrap().levels, raw);
            assert!(Arc::ptr_eq(
                &first.cpu.as_ref().unwrap().factory,
                &provider.factory
            ));
            settings.configure_pool_sampler(&resolved, None).unwrap();
            let unavailable = target(&settings).cpu.unwrap();
            assert!(
                !Arc::ptr_eq(&unavailable.factory, &provider.factory),
                "explicit choices never borrow a hidden prior provider"
            );
            assert!(matches!(
                (unavailable.factory)().unwrap().read(),
                Ok(cpu::Reading::NonList)
            ));
            let replacement = CpuConfig::native_fallback(Arc::new(|| Err(cpu::ReadError::Read)));
            settings
                .configure_pool_sampler(&resolved, Some(&replacement))
                .unwrap();
            let second = target(&settings);
            assert_eq!(second.cpu.as_ref().unwrap().levels, raw);
            assert!(Arc::ptr_eq(
                &second.cpu.unwrap().factory,
                &replacement.factory
            ));
            assert_eq!(first.policy, second.policy);
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
