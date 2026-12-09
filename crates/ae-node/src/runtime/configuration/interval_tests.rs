use super::*;
use crate::runtime::{Automatic, OnDemand};
use ae_sync::pool::interval::{Reader, Selection};
use std::sync::Arc;
#[test]
fn retained_pool_interval_reader_reaches_all_pow_families_without_reading() {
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
    let source = Reader::new(move || {
        reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Selection::legacy(17))
    });
    let mut selected = Vec::new();
    for mut settings in cases {
        settings.retain_pool_interval(source.clone());
        let config = match &settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => &s.config.connections,
            Settings::OnDemand(s) => &s.config.connections,
            Settings::Hyperchain(_) => unreachable!(),
        };
        selected.push(config.network.pool_interval.clone().unwrap());
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    for value in selected {
        assert_eq!(value.read().unwrap().millis(), 17);
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(source.read().unwrap().millis(), 17);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
}
