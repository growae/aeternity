use crate::{
    channels::websocket::jobs::Policy,
    configuration::{resolution::Resolved, schema_default},
};
use ae_sync::{
    jobs::{
        self,
        scalar::{Bounds, Indicator, Thresholds},
    },
    tx_pool_feedback::{Config, Sampling},
};
use num_bigint::{BigInt, Sign};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Configuration,
    UnsupportedModifier,
    Limit,
    Policy(jobs::Error),
    Scalar(jobs::scalar::Error),
    Owner(ae_sync::tx_pool_feedback::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
// aeu_env:parse_key_value_string uses byte-mode \h around each delimiter.
// A trailing 0xa0 can be part of a UTF-8 sequence, leaving a binary label.
fn horizontal(byte: &u8) -> bool {
    matches!(*byte, b' ' | b'\t' | 0xa0)
}
fn split(mut input: &[u8], delimiter: u8) -> Vec<&[u8]> {
    let mut out = Vec::new();
    while let Some(at) = input.iter().position(|b| *b == delimiter) {
        let mut left = &input[..at];
        while left.last().is_some_and(horizontal) {
            left = &left[..left.len() - 1];
        }
        out.push(left);
        input = &input[at + 1..];
        while input.first().is_some_and(horizontal) {
            input = &input[1..];
        }
    }
    out.push(input);
    out
}
fn integer(input: &[u8]) -> Option<BigInt> {
    let digits = if input.first().is_some_and(|b| matches!(b, b'+' | b'-')) {
        &input[1..]
    } else {
        input
    };
    (!digits.is_empty() && digits.iter().all(u8::is_ascii_digit))
        .then(|| BigInt::parse_bytes(input, 10))
        .flatten()
}

#[derive(Debug, PartialEq, Eq)]
enum Label<'a> {
    Binary(&'a [u8]),
    Integer(BigInt),
}

fn modifier_pairs(input: &str, bounds: Bounds) -> Result<Vec<(Label<'_>, BigInt)>, Error> {
    if input.len() > bounds.text_bytes {
        return Err(Error::Limit);
    }
    let mut out = Vec::new();
    for segment in split(input.as_bytes(), b',') {
        let fields = split(segment, b':');
        // The original comprehension skips segments without exactly two fields.
        let &[key, value] = fields.as_slice() else {
            continue;
        };
        let value = integer(value).ok_or(Error::Configuration)?;
        if value.sign() == Sign::Minus {
            return Err(Error::Configuration);
        }
        let label = match integer(key) {
            Some(n) if n.sign() == Sign::Minus => return Err(Error::Configuration),
            Some(n) => Label::Integer(n),
            None => Label::Binary(key),
        };
        if out.len() == bounds.entries || value.bits() > bounds.integer_bits {
            return Err(Error::Limit);
        }
        out.push((label, value));
    }
    Ok(out)
}

fn modifiers(input: &str, bounds: Bounds) -> Result<Vec<(Indicator, BigInt)>, Error> {
    // aec_jobs_queues:parse_mods validates every pair before modifier_name
    // encounters an unsupported integer key. Only cpu.level becomes an atom.
    modifier_pairs(input, bounds)?
        .into_iter()
        .map(|(label, value)| {
            let key = match label {
                Label::Integer(_) => return Err(Error::UnsupportedModifier),
                Label::Binary(b"cpu.level") => Indicator::Cpu,
                Label::Binary(bytes) => Indicator::Binary(bytes.to_vec()),
            };
            Ok((key, value))
        })
        .collect()
}
// Native jobs_sampler reads raw application environment once at startup.
// Each present raw component overrides the typed bootstrap/default component;
// no setup expansion, YAML alias or process-environment read occurs here.
pub(super) fn timing(
    resolved: &Resolved<'_>,
    prior: Option<jobs::sampler::Timing>,
) -> Result<jobs::sampler::Timing, Error> {
    let prior = prior.unwrap_or_default();
    let value = |key, fallback: std::time::Duration| match resolved.raw_application("jobs", key) {
        Some(value) => value.as_u64().ok_or(Error::Configuration),
        None => u64::try_from(fallback.as_millis()).map_err(|_| Error::Limit),
    };
    let interval = value("sample_interval", prior.sample_interval())?;
    let delay = value("sample_update_delay", prior.update_delay())?;
    // Zero interval is native-valid, but outside this positive bridge domain.
    jobs::sampler::Timing::new(interval, delay)
        .map_err(|error| Error::Owner(ae_sync::tx_pool_feedback::Error::Sampler(error)))
}

pub(super) fn resolve(resolved: &Resolved<'_>, prior: Option<&Config>) -> Result<Config, Error> {
    resolve_inner(resolved, prior, None)
}
pub(super) fn resolve_with_cpu(
    resolved: &Resolved<'_>,
    prior: Option<&Config>,
    cpu: &ae_sync::tx_pool_feedback::CpuConfig,
) -> Result<Config, Error> {
    resolve_inner(resolved, prior, Some(cpu))
}
fn resolve_inner(
    resolved: &Resolved<'_>,
    prior: Option<&Config>,
    provider: Option<&ae_sync::tx_pool_feedback::CpuConfig>,
) -> Result<Config, Error> {
    let mut config = Config::default();
    if let Some(prior) = prior {
        config.limits = prior.limits;
        config.feedback.bounds = prior.feedback.bounds;
        config.pending_samples = prior.pending_samples;
    }
    config.policy = Policy::resolve_named(resolved, "tx_pool_push")
        .map_err(Error::Policy)?
        .parameters();
    let bounds = config.feedback.bounds;
    let maximum = Bounds::default();
    if bounds.entries == 0
        || bounds.entries > maximum.entries
        || bounds.text_bytes == 0
        || bounds.text_bytes > maximum.text_bytes
        || bounds.integer_bits == 0
        || bounds.integer_bits > maximum.integer_bits
    {
        return Err(Error::Limit);
    }
    config.sampling = resolved
        .jobs_sampler_selection()
        .or_else(|| prior.map(|prior| prior.sampling))
        .unwrap_or_default();
    // A captured CPU declaration owns levels; a provider contributes acquisition.
    // Validate the selected data before copying any unused provider level list.
    if let Some(cpu) = provider.or_else(|| prior.and_then(|prior| prior.cpu.as_ref())) {
        if matches!(
            config.sampling,
            Sampling::Cpu | Sampling::MempoolCpu | Sampling::CpuMempool
        ) && let Some(levels) = resolved.jobs_cpu_levels()
        {
            if levels.len() > bounds.entries
                || levels.iter().any(|(threshold, level)| {
                    level.bits() > bounds.integer_bits
                        || matches!(threshold, ae_sync::jobs::sampler::cpu::Number::Integer(value)
                            if value.bits() > bounds.integer_bits)
                })
            {
                return Err(Error::Limit);
            }
            config.cpu = Some(ae_sync::tx_pool_feedback::CpuConfig {
                levels: levels.to_vec(),
                factory: cpu.factory.clone(),
            });
        } else {
            cpu.validate(bounds, config.pending_samples)
                .map_err(Error::Owner)?;
            config.cpu = Some(cpu.clone());
        }
    }
    let modifier = |present: bool, name: &str| {
        if !present {
            return Ok(Vec::new());
        }
        let path = ["regulators", "tx_pool_push", name];
        let Some(default) = schema_default(&path) else {
            return Ok(Vec::new());
        };
        let value = resolved
            .get(&path)
            .map_err(|_| Error::Configuration)?
            .unwrap_or(default);
        modifiers(value.as_str().ok_or(Error::Configuration)?, bounds)
    };
    // Native add_mods is called only for the final present regulators, including
    // fallback rate10 when both configured numeric regulators were omitted.
    // regulators/2 evaluates rate before counter when both are present.
    config.feedback.rate_modifiers = modifier(config.policy.rate.is_some(), "rate_modifiers")?;
    config.feedback.counter_modifiers =
        modifier(config.policy.counter.is_some(), "counter_modifiers")?;
    // Only aec_sampler_tx_pool:init/2 reads load_levels.mempool.size.
    // The admission queue and its modifiers are configured independently.
    if !matches!(config.sampling, Sampling::Disabled | Sampling::Cpu) {
        let path = ["load_levels", "mempool", "size"];
        config.thresholds = match resolved
            .get(&path)
            .map_err(|_| Error::Configuration)?
            .or_else(|| schema_default(&path))
        {
            Some(value) => Thresholds::parse_ascii(
                value.as_str().ok_or(Error::Configuration)?.as_bytes(),
                bounds,
            )
            .map_err(Error::Scalar)?
            .pairs()
            .to_vec(),
            None => (1..=10).map(|n| ((n * 1000).into(), n.into())).collect(),
        };
    }
    config.timing = timing(resolved, prior.map(|prior| prior.timing))?;
    config.validate().map_err(Error::Owner)?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    use serde_json::json;
    use std::collections::BTreeMap;
    fn context() -> Context {
        Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap()
    }
    #[test]
    fn application_snapshot_resolves_native_defaults_omission_fallback_and_environment() {
        let context = context();
        let raw = Configuration::from_value(json!({})).unwrap();
        let default = resolve(&raw.resolve(&context).unwrap(), None).unwrap();
        assert_eq!(default.policy.counter, Some(5.into()));
        assert_eq!(default.policy.rate, None);
        assert_eq!(default.policy.max_size, Some(5000.into()));
        assert_eq!(default.policy.max_time_ms, None);
        assert_eq!(
            default.thresholds,
            vec![
                (1000.into(), 1.into()),
                (2000.into(), 2.into()),
                (3000.into(), 3.into()),
                (4000.into(), 4.into())
            ]
        );
        assert_eq!(
            default.feedback.counter_modifiers,
            vec![(b"mempool.size".to_vec().into(), 15.into())]
        );
        assert!(default.feedback.rate_modifiers.is_empty());
        let env = BTreeMap::from([
            ("AE__REGULATORS__TX_POOL_PUSH__COUNTER".into(), "0".into()),
            ("AE__REGULATORS__TX_POOL_PUSH__RATE".into(), "0".into()),
            (
                "AE__REGULATORS__TX_POOL_PUSH__COUNTER_MODIFIERS".into(),
                "cpu.level: 1".into(),
            ),
            (
                "AE__REGULATORS__TX_POOL_PUSH__RATE_MODIFIERS".into(),
                "mempool.size: 7".into(),
            ),
            ("AE__LOAD_LEVELS__MEMPOOL__SIZE".into(), "2:9,1:3".into()),
        ]);
        let configured = raw.with_environment(&env).unwrap();
        let resolved = resolve(&configured.resolve(&context).unwrap(), None).unwrap();
        assert_eq!(resolved.policy.counter, None);
        assert_eq!(resolved.policy.rate, Some(10.into()));
        assert!(
            resolved.feedback.counter_modifiers.is_empty(),
            "omitted regulator never parses its modifier"
        );
        assert_eq!(
            resolved.feedback.rate_modifiers,
            vec![(b"mempool.size".to_vec().into(), 7.into())]
        );
        assert_eq!(
            resolved.thresholds,
            vec![(2.into(), 9.into()), (1.into(), 3.into())]
        );
        assert_eq!(
            resolve(&raw.resolve(&context).unwrap(), None)
                .unwrap()
                .policy
                .counter,
            Some(5.into()),
            "snapshot isolated"
        );
    }
    #[test]
    fn task_free_preflight_preserves_modifier_order_and_rejects_local_limits() {
        let bounds = Bounds::default();
        assert_eq!(
            modifiers("mempool.size:15, other:2, mempool.size:9", bounds).unwrap(),
            vec![
                (b"mempool.size".to_vec().into(), 15.into()),
                (b"other".to_vec().into(), 2.into()),
                (b"mempool.size".to_vec().into(), 9.into())
            ]
        );
        assert_eq!(modifiers("1:2", bounds), Err(Error::UnsupportedModifier));
        assert_eq!(
            modifiers("cpu.level:2", bounds),
            Ok(vec![(Indicator::Cpu, 2.into())])
        );
        assert_eq!(
            modifiers(
                "mempool.size:2",
                Bounds {
                    text_bytes: 3,
                    ..bounds
                }
            ),
            Err(Error::Limit)
        );
        let context = context();
        let raw = Configuration::from_value(json!({})).unwrap();
        let prior = Config {
            pending_samples: 0,
            ..Default::default()
        };
        assert!(matches!(
            resolve(&raw.resolve(&context).unwrap(), Some(&prior)),
            Err(Error::Owner(_))
        ));
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "this preflight has no runtime"
        );
        Config::default().validate().unwrap();
        assert!(tokio::runtime::Handle::try_current().is_err());
    }
    #[test]
    fn resolved_policy_reaches_managed_settings_and_preserves_local_allowances() {
        use crate::runtime::{Automatic, Settings};
        use std::sync::Arc;
        let context = context();
        let input=Configuration::from_value(json!({"regulators":{"tx_pool_push":{"counter":2,"rate":0}},"load_levels":{"mempool":{"size":"1:1"}}})).unwrap();
        for automatic in [false, true] {
            let mut configured = Automatic {
                config: Default::default(),
                clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
            };
            let mut prior = Config::default();
            prior.limits.active = 3;
            prior.limits.waiting = 7;
            configured.config.workers.tx_pool_push = Some(prior);
            let mut settings = if automatic {
                Settings::OnDemandAutomatic(Box::new(configured))
            } else {
                Settings::Cuckoo(Box::new(configured))
            };
            settings
                .configure_pool_push_regulator(&input.resolve(&context).unwrap())
                .unwrap();
            let actual = match settings {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                    s.config.workers.tx_pool_push.unwrap()
                }
                _ => unreachable!(),
            };
            assert_eq!(actual.policy.counter, Some(2.into()));
            assert_eq!(actual.policy.rate, None);
            assert_eq!((actual.limits.active, actual.limits.waiting), (3, 7));
            assert_eq!(actual.thresholds, vec![(1.into(), 1.into())]);
        }
        assert!(
            ae_sync::runtime::workers::Config::default()
                .tx_pool_push
                .is_none()
        );
        assert!(
            ae_sync::runtime::workers::hyperchain::Config::default()
                .tx_pool_push
                .is_none()
        );
    }
    #[test]
    fn cpu_modifier_alias_is_accepted_without_enabling_a_sampler() {
        let context = context();
        let raw = Configuration::from_value(
            json!({"regulators":{"tx_pool_push":{"counter_modifiers":"cpu.level:15, cpu:20"}}}),
        )
        .unwrap();
        let resolved = resolve(&raw.resolve(&context).unwrap(), None).unwrap();
        assert_eq!(
            resolved.feedback.counter_modifiers,
            vec![
                (Indicator::Cpu, 15.into()),
                (Indicator::Binary(b"cpu".to_vec()), 20.into())
            ]
        );
        assert_eq!(resolved.policy.counter, Some(5.into()));
        assert_eq!(resolved.policy.rate, None);
        assert_eq!(resolved.pending_samples, Config::default().pending_samples);
        assert_eq!(
            resolved.thresholds,
            Config::default().thresholds,
            "only mempool thresholds exist in this config"
        );
        let env = BTreeMap::from([
            ("AE__REGULATORS__TX_POOL_PUSH__COUNTER".into(), "0".into()),
            ("AE__REGULATORS__TX_POOL_PUSH__RATE".into(), "0".into()),
            (
                "AE__REGULATORS__TX_POOL_PUSH__RATE_MODIFIERS".into(),
                "cpu.level:7".into(),
            ),
            (
                "AE__REGULATORS__TX_POOL_PUSH__COUNTER_MODIFIERS".into(),
                "1:2".into(),
            ),
        ]);
        let overridden = raw.with_environment(&env).unwrap();
        let resolved = resolve(&overridden.resolve(&context).unwrap(), None).unwrap();
        assert_eq!(resolved.policy.counter, None);
        assert_eq!(resolved.policy.rate, Some(10.into()));
        assert!(resolved.feedback.counter_modifiers.is_empty());
        assert_eq!(
            resolved.feedback.rate_modifiers,
            vec![(Indicator::Cpu, 7.into())]
        );
        assert_eq!(
            modifiers("cpu.level:2, cpu.level:9, Cpu.level:3", Bounds::default()).unwrap(),
            vec![
                (Indicator::Cpu, 2.into()),
                (Indicator::Cpu, 9.into()),
                (Indicator::Binary(b"Cpu.level".to_vec()), 3.into())
            ]
        );
        Config::default().validate().unwrap();
        assert!(tokio::runtime::Handle::try_current().is_err());
    }

    #[test]
    fn explicit_cpu_option_preserves_prior_settings_and_overrides_without_acquisition() {
        use crate::runtime::{Automatic, OnDemand, Settings};
        use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let first = CpuConfig::native_fallback({
            let calls = calls.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(cpu::ReadError::Read)
            })
        });
        let second = CpuConfig {
            levels: vec![(cpu::Number::Integer(70.into()), 4.into())],
            factory: {
                let calls = calls.clone();
                Arc::new(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(cpu::ReadError::Read)
                })
            },
        };
        let context = context();
        let input = Configuration::from_value(
            json!({"regulators":{"tx_pool_push":{"counter":2,"rate":0}}}),
        )
        .unwrap();
        let resolved = input.resolve(&context).unwrap();
        Settings::validate_cpu_sampler(&resolved, Some(&first)).unwrap();
        let target = |settings: &Settings| match settings {
            Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                s.config.workers.tx_pool_push.as_ref().unwrap().clone()
            }
            Settings::OnDemand(s) => s.config.workers.tx_pool_push.as_ref().unwrap().clone(),
            Settings::Hyperchain(s) => s.config.workers.tx_pool_push.as_ref().unwrap().clone(),
        };
        let automatic = || Automatic {
            config: Default::default(),
            clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
        };
        let settings = [
            Settings::Cuckoo(Box::new(automatic())),
            Settings::OnDemandAutomatic(Box::new(automatic())),
            Settings::OnDemand(Box::new(OnDemand {
                config: crate::pow::Config::with_production(crate::pow::Commands::new(None)),
                clock: Arc::new(ae_sync::chain::pow::generator::SystemClock),
            })),
        ];
        for mut settings in settings {
            settings.configure_pool_push_regulator(&resolved).unwrap();
            assert!(target(&settings).cpu.is_none());
            settings.configure_cpu_sampler(Some(&first)).unwrap();
            settings.configure_pool_push_regulator(&resolved).unwrap();
            settings.configure_cpu_sampler(None).unwrap();
            let retained = target(&settings);
            assert_eq!(retained.policy.counter, Some(2.into()));
            assert!(Arc::ptr_eq(
                &retained.cpu.as_ref().unwrap().factory,
                &first.factory
            ));
            assert_eq!(retained.cpu.as_ref().unwrap().levels, first.levels);
            settings.configure_cpu_sampler(Some(&second)).unwrap();
            let replaced = target(&settings);
            assert!(Arc::ptr_eq(
                &replaced.cpu.as_ref().unwrap().factory,
                &second.factory
            ));
            assert_eq!(replaced.cpu.as_ref().unwrap().levels, second.levels);
            assert_eq!(replaced.policy, retained.policy);
            assert_eq!(
                (replaced.limits.active, replaced.limits.waiting),
                (retained.limits.active, retained.limits.waiting)
            );
            assert_eq!(replaced.pending_samples, retained.pending_samples);
            let invalid = CpuConfig {
                levels: vec![
                    (cpu::Number::Integer(0.into()), 1.into());
                    Bounds::default().entries + 1
                ],
                ..first.clone()
            };
            assert!(settings.configure_cpu_sampler(Some(&invalid)).is_err());
            assert!(Arc::ptr_eq(
                &target(&settings).cpu.unwrap().factory,
                &second.factory
            ));
        }
        let prior = Config {
            cpu: Some(first.clone()),
            pending_samples: 7,
            ..Default::default()
        };
        let rebound = resolve(&resolved, Some(&prior)).unwrap();
        assert_eq!(rebound.pending_samples, 7);
        assert!(Arc::ptr_eq(&rebound.cpu.unwrap().factory, &first.factory));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(tokio::runtime::Handle::try_current().is_err());
    }

    #[test]
    fn raw_timing_overrides_components_without_expansion_and_snapshot_is_immutable() {
        use ae_sync::jobs::sampler::Timing;
        use std::{sync::Arc, time::Duration};
        assert!(tokio::runtime::Handle::try_current().is_err());
        let input = Configuration::from_value(json!({})).unwrap();
        let mut context = context();
        let prior = Config {
            timing: Timing::new(700, 33).unwrap(),
            ..Default::default()
        };
        assert_eq!(
            resolve(&input.resolve(&context).unwrap(), None)
                .unwrap()
                .timing,
            Timing::default()
        );
        assert_eq!(
            resolve(&input.resolve(&context).unwrap(), Some(&prior))
                .unwrap()
                .timing,
            prior.timing
        );
        context
            .set("jobs".into(), "sample_interval".into(), json!(900))
            .unwrap();
        let first = input.capture(Arc::new(context.clone())).unwrap();
        assert_eq!(
            resolve(&first.resolved(), Some(&prior)).unwrap().timing,
            Timing::new(900, 33).unwrap()
        );
        context
            .set("jobs".into(), "sample_update_delay".into(), json!(0))
            .unwrap();
        assert_eq!(
            resolve(&input.resolve(&context).unwrap(), Some(&prior))
                .unwrap()
                .timing,
            Timing::new(900, 0).unwrap()
        );
        context.remove("jobs", "sample_interval");
        assert_eq!(
            resolve(&input.resolve(&context).unwrap(), Some(&prior))
                .unwrap()
                .timing,
            Timing::new(700, 0).unwrap()
        );
        assert_eq!(
            resolve(&first.resolved(), Some(&prior)).unwrap().timing,
            Timing::new(900, 33).unwrap()
        );
        for (key, value) in [
            ("sample_interval", json!(0)), // native-valid, unsupported positive bridge
            ("sample_interval", json!(-1)),
            ("sample_interval", json!(1.5)),
            ("sample_interval", json!("$env(INTERVAL)")),
            ("sample_interval", json!(null)),
            ("sample_update_delay", json!(-1)),
            ("sample_update_delay", json!("40")),
        ] {
            let mut invalid = context.clone();
            invalid.set("jobs".into(), key.into(), value).unwrap();
            assert!(resolve(&input.resolve(&invalid).unwrap(), Some(&prior)).is_err());
        }
        assert_eq!(prior.timing.sample_interval(), Duration::from_millis(700));
        assert_eq!(prior.timing.update_delay(), Duration::from_millis(33));
        assert!(tokio::runtime::Handle::try_current().is_err());
    }

    #[test]
    fn timing_reaches_each_pow_family_and_partial_raw_override_retains_typed_delay() {
        use crate::runtime::{Automatic, OnDemand, Settings};
        use ae_sync::jobs::sampler::Timing;
        use std::sync::Arc;
        let input = Configuration::from_value(json!({})).unwrap();
        let mut context = context();
        context
            .set("jobs".into(), "sample_interval".into(), json!(800))
            .unwrap();
        let resolved = input.resolve(&context).unwrap();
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
        for mut settings in cases {
            let target = match &mut settings {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                    &mut s.config.workers.tx_pool_push
                }
                Settings::OnDemand(s) => &mut s.config.workers.tx_pool_push,
                Settings::Hyperchain(_) => unreachable!(),
            };
            *target = Some(Config {
                timing: Timing::new(700, 33).unwrap(),
                pending_samples: 7,
                ..Default::default()
            });
            settings.configure_pool_push_regulator(&resolved).unwrap();
            let actual = match settings {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                    s.config.workers.tx_pool_push.unwrap()
                }
                Settings::OnDemand(s) => s.config.workers.tx_pool_push.unwrap(),
                Settings::Hyperchain(_) => unreachable!(),
            };
            assert_eq!(actual.timing, Timing::new(800, 33).unwrap());
            assert_eq!(actual.pending_samples, 7);
            assert!(actual.cpu.is_none());
        }
        assert!(tokio::runtime::Handle::try_current().is_err());
    }

    #[test]
    fn typed_sampler_selection_retains_snapshot_and_reaches_pow_settings_without_queue_loss() {
        use crate::runtime::{Automatic, OnDemand, Settings};
        use ae_sync::tx_pool_feedback::{CpuConfig, Sampling};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        assert!(tokio::runtime::Handle::try_current().is_err());
        let input = Configuration::from_value(json!({})).unwrap();
        let mut context = context();
        let implicit = input.capture(Arc::new(context.clone())).unwrap();
        assert_eq!(
            resolve(&implicit.resolved(), None).unwrap().sampling,
            Sampling::Configured
        );
        let prior = Config {
            sampling: Sampling::Disabled,
            pending_samples: 7,
            ..Default::default()
        };
        assert_eq!(
            resolve(&implicit.resolved(), Some(&prior))
                .unwrap()
                .sampling,
            Sampling::Disabled
        );
        context.set_jobs_sampler_selection(Sampling::Disabled);
        let captured = input.capture(Arc::new(context.clone())).unwrap();
        context.set_jobs_sampler_selection(Sampling::Mempool);
        let disabled = resolve(&captured.resolved(), None).unwrap();
        let enabled = resolve(&input.resolve(&context).unwrap(), Some(&disabled)).unwrap();
        assert_eq!(disabled.sampling, Sampling::Disabled);
        assert_eq!(enabled.sampling, Sampling::Mempool);
        assert_eq!(disabled.policy, enabled.policy);
        assert_eq!(
            disabled.feedback.counter_modifiers,
            enabled.feedback.counter_modifiers
        );
        assert_eq!(
            disabled.feedback.rate_modifiers,
            enabled.feedback.rate_modifiers
        );
        let bounds = |value: &Config| {
            (
                value.feedback.bounds.entries,
                value.feedback.bounds.text_bytes,
                value.feedback.bounds.integer_bits,
            )
        };
        assert_eq!(bounds(&disabled), bounds(&enabled));
        assert_eq!(disabled.thresholds, enabled.thresholds);
        let calls = Arc::new(AtomicUsize::new(0));
        let cpu = CpuConfig::native_fallback({
            let calls = calls.clone();
            Arc::new(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ae_sync::jobs::sampler::cpu::ReadError::Read)
            })
        });
        let prior_cpu = Config {
            cpu: Some(cpu.clone()),
            ..Default::default()
        };
        let implicit_cpu = resolve(&implicit.resolved(), Some(&prior_cpu)).unwrap();
        assert_eq!(implicit_cpu.sampling, Sampling::Configured);
        assert!(implicit_cpu.cpu.is_some());
        let automatic = || Automatic {
            config: Default::default(),
            clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
        };
        for sampling in [Sampling::Disabled, Sampling::Mempool] {
            context.set_jobs_sampler_selection(sampling);
            let selected = input.resolve(&context).unwrap();
            let retained_cpu = resolve(&selected, Some(&prior_cpu)).unwrap();
            assert_eq!(retained_cpu.sampling, sampling);
            assert!(retained_cpu.cpu.is_some());
            for mut settings in [
                Settings::Cuckoo(Box::new(automatic())),
                Settings::OnDemandAutomatic(Box::new(automatic())),
                Settings::OnDemand(Box::new(OnDemand {
                    config: crate::pow::Config::with_production(crate::pow::Commands::new(None)),
                    clock: Arc::new(ae_sync::chain::pow::generator::SystemClock),
                })),
            ] {
                settings.configure_pool_push_regulator(&selected).unwrap();
                // Plan applies this option after pool settings. It may retain the
                // source configuration, but cannot override an explicit list.
                settings.configure_cpu_sampler(Some(&cpu)).unwrap();
                let actual = match settings {
                    Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => {
                        s.config.workers.tx_pool_push.unwrap()
                    }
                    Settings::OnDemand(s) => s.config.workers.tx_pool_push.unwrap(),
                    Settings::Hyperchain(_) => unreachable!(),
                };
                assert_eq!(actual.sampling, sampling);
                assert!(actual.cpu.is_some());
                assert_eq!(actual.policy, disabled.policy);
                assert_eq!(
                    (actual.limits.active, actual.limits.waiting),
                    (disabled.limits.active, disabled.limits.waiting)
                );
                actual.validate().unwrap();
            }
        }
        assert_eq!(
            resolve(&captured.resolved(), Some(&prior))
                .unwrap()
                .pending_samples,
            7
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(tokio::runtime::Handle::try_current().is_err());
    }
}

#[cfg(test)]
mod cpu_tests;

#[cfg(test)]
mod modifier_tests;
