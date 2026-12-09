use super::*;
use crate::runtime::{Automatic, OnDemand};
use ae_sync::quota::{Selection, Source};
use std::sync::Arc;
#[test]
fn retained_gossip_quota_reader_reaches_all_pow_families_without_reading() {
    let automatic = || Automatic {
        config: Default::default(),
        clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
    };
    let cases = [
        Settings::Cuckoo(Box::new(automatic())),
        Settings::OnDemandAutomatic(Box::new(automatic())),
        Settings::OnDemand(Box::new(OnDemand {
            config: crate::pow::Config::with_production(crate::pow::Commands::new(None)),
            clock: Arc::new(ae_sync::chain::pow::generator::SystemClock),
        })),
    ];
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reads = calls.clone();
    let source: Arc<dyn Source> = Arc::new(move || {
        reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Selection::captured(num_bigint::BigInt::from(1u8) << 256usize)
    });
    for mut settings in cases {
        settings.retain_gossip_quota(source.clone());
        let config = match &settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => &s.config.connections,
            Settings::OnDemand(s) => &s.config.connections,
            Settings::Hyperchain(_) => unreachable!(),
        };
        assert!(Arc::ptr_eq(config.gossip_quota.as_ref().unwrap(), &source));
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(source.read().unwrap().count_for(17), 17);
}
