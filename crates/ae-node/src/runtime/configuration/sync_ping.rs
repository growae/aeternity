use crate::{channels::websocket::jobs::Policy, configuration::resolution::Resolved};
use ae_sync::jobs;

pub(super) fn resolve(resolved: &Resolved<'_>) -> Result<jobs::Policy, jobs::Error> {
    let policy = Policy::resolve_named(resolved, "sync_ping")?.parameters();
    // The static owner checks the same local representation used at startup.
    // It allocates empty queue state and samples an Instant, but spawns nothing.
    jobs::Owner::new(policy.clone(), Default::default())?;
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        configuration::{
            Configuration,
            resolution::{Context, Directories},
        },
        runtime::{Automatic, OnDemand, Settings},
    };
    use serde_json::json;
    use std::{collections::BTreeMap, sync::Arc};

    fn context() -> Context {
        Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap()
    }

    #[test]
    fn ping_policy_defaults_overrides_and_zero_omission_match_native_schema() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let context = context();
        let empty = Configuration::from_value(json!({})).unwrap();
        let default = resolve(&empty.resolve(&context).unwrap()).unwrap();
        assert_eq!(default, ae_sync::peer::default_ping_regulator_policy());
        assert_eq!(
            default,
            jobs::Policy {
                counter: Some(3.into()),
                rate: None,
                max_size: None,
                max_time_ms: None,
            }
        );
        for (value, expected) in [
            (
                json!({"counter":2,"rate":25,"max_size":7,"max_time":40}),
                jobs::Policy {
                    counter: Some(2.into()),
                    rate: Some(25.into()),
                    max_size: Some(7.into()),
                    max_time_ms: Some(40.into()),
                },
            ),
            (
                json!({"counter":0,"rate":0,"max_size":0,"max_time":0}),
                jobs::Policy {
                    counter: None,
                    rate: Some(10.into()),
                    max_size: None,
                    max_time_ms: None,
                },
            ),
            (
                json!({"counter":0,"rate":5}),
                jobs::Policy {
                    counter: None,
                    rate: Some(5.into()),
                    max_size: None,
                    max_time_ms: None,
                },
            ),
            (
                json!({"counter":-1,"rate":-2,"max_size":-3,"max_time":-4}),
                jobs::Policy {
                    counter: Some((-1).into()),
                    rate: Some((-2).into()),
                    max_size: Some((-3).into()),
                    max_time_ms: Some((-4).into()),
                },
            ),
        ] {
            let config =
                Configuration::from_value(json!({"regulators":{"sync_ping":value}})).unwrap();
            assert_eq!(
                resolve(&config.resolve(&context).unwrap()).unwrap(),
                expected
            );
        }
        assert!(tokio::runtime::Handle::try_current().is_err());
    }

    #[test]
    fn ping_policy_uses_captured_object_then_leaf_environment_precedence() {
        let context = Arc::new(context());
        let raw = Configuration::from_value(json!({"regulators":{"sync_ping":{
            "counter":1,"rate":20,"max_size":3,"max_time":7
        }}}))
        .unwrap();
        let environment = BTreeMap::from([
            (
                "AE__REGULATORS__SYNC_PING".into(),
                r#"{"counter":2,"rate":4,"max_size":6,"max_time":9}"#.into(),
            ),
            ("AE__REGULATORS__SYNC_PING__COUNTER".into(), "5".into()),
            ("AE__REGULATORS__SYNC_PING__RATE".into(), "0".into()),
        ]);
        let effective = raw.with_environment(&environment).unwrap();
        let captured = effective.capture(context.clone()).unwrap();
        let replacement = raw
            .with_environment(&BTreeMap::from([(
                "AE__REGULATORS__SYNC_PING__COUNTER".into(),
                "8".into(),
            )]))
            .unwrap();
        assert_eq!(
            resolve(&captured.resolved()).unwrap(),
            jobs::Policy {
                counter: Some(5.into()),
                rate: None,
                max_size: Some(6.into()),
                max_time_ms: Some(9.into()),
            }
        );
        assert_eq!(
            resolve(&replacement.resolve(&context).unwrap())
                .unwrap()
                .counter,
            Some(8.into())
        );
        assert_eq!(
            resolve(&raw.resolve(&context).unwrap()).unwrap().counter,
            Some(1.into())
        );
    }

    #[test]
    fn ping_configuration_preserves_other_policies_limits_and_rejected_candidate() {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let context = context();
        let config = Configuration::from_value(json!({"regulators":{"sync_ping":{
            "counter":2,"rate":4,"max_size":6,"max_time":9
        }}}))
        .unwrap();
        let invalid = Configuration::from_value(json!({"regulators":{"sync_ping":{
            "max_time":9223372036854775807_i64
        }}}))
        .unwrap();
        assert_eq!(
            Settings::validate_ping_regulator(&invalid.resolve(&context).unwrap()),
            Err(jobs::Error::Configuration)
        );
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
        fn connections(s: &mut Settings) -> &mut ae_sync::runtime::connection::Config {
            match s {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => &mut s.config.connections,
                Settings::OnDemand(s) => &mut s.config.connections,
                Settings::Hyperchain(s) => &mut s.config.connections,
            }
        }
        for mut settings in cases {
            let before = connections(&mut settings);
            before.network.commands = 7;
            before.network.command_bytes = 4096;
            before.peer.events = 9;
            before.gossip_regulator.counter = Some(11.into());
            before.tasks_regulator.counter = Some(13.into());
            let gossip = before.gossip_regulator.clone();
            let tasks = before.tasks_regulator.clone();
            settings
                .configure_ping_regulator(&config.resolve(&context).unwrap())
                .unwrap();
            let expected = resolve(&config.resolve(&context).unwrap()).unwrap();
            let after = connections(&mut settings);
            assert_eq!(after.ping_regulator, expected);
            assert_eq!(after.gossip_regulator, gossip);
            assert_eq!(after.tasks_regulator, tasks);
            assert_eq!(
                (
                    after.network.commands,
                    after.network.command_bytes,
                    after.peer.events
                ),
                (7, 4096, 9)
            );
            assert_eq!(
                settings.configure_ping_regulator(&invalid.resolve(&context).unwrap()),
                Err(jobs::Error::Configuration)
            );
            let after = connections(&mut settings);
            assert_eq!(after.ping_regulator, expected);
            assert_eq!(after.gossip_regulator, gossip);
            assert_eq!(after.tasks_regulator, tasks);
            assert_eq!(
                (
                    after.network.commands,
                    after.network.command_bytes,
                    after.peer.events
                ),
                (7, 4096, 9)
            );
        }
        assert!(tokio::runtime::Handle::try_current().is_err());
    }
}
