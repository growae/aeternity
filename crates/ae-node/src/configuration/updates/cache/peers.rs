use super::*;
use crate::configuration::network::registry::Policy;
use ae_p2p::registry::configuration::{Operational, Source, Unavailable};
use serde_json::json;

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Policy, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    Policy::resolve(&resolved).map_err(|e| Error::Publication(PublishError::Network(e)))
}

pub(super) fn file_changes(before: &Policy, after: &Policy, current: &Policy) -> Policy {
    let mut value = (*current.normal).clone();
    let mut limits = current.user_limits.clone();
    macro_rules! changed {
        ($($field:ident),+) => {$(if before.normal.$field != after.normal.$field {
            value.$field = after.normal.$field.clone();
        })+};
    }
    changed!(
        analytics,
        maximum_probes,
        ping_interval,
        unblock_interval,
        single_outbound_per_group,
        resolver_retries,
        resolver_backoff
    );
    if before.normal.maximum_inbound != after.normal.maximum_inbound
        || before.user_limits.inbound != after.user_limits.inbound
    {
        value.maximum_inbound = after.normal.maximum_inbound.clone();
        limits.inbound = after.user_limits.inbound.clone();
    }
    if before.normal.maximum_outbound != after.normal.maximum_outbound
        || before.user_limits.outbound != after.user_limits.outbound
    {
        value.maximum_outbound = after.normal.maximum_outbound.clone();
        limits.outbound = after.user_limits.outbound.clone();
    }
    Policy::new(value, limits)
}

pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &Policy,
) -> Result<Configuration, Error> {
    let before = project(&configuration, context)?;
    if before == *value {
        return Ok(configuration);
    }
    let mut raw = configuration.user_map().clone();
    let sync = raw
        .as_object_mut()
        .expect("configuration object")
        .entry("sync")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .expect("sync object");
    // Preserve absence as well as the numeric value: analytics initialization
    // replaces application defaults, while explicit user values still win.
    for (key, limit) in [
        ("max_inbound", value.user_limits.inbound.clone()),
        ("max_outbound", value.user_limits.outbound.clone()),
    ] {
        match limit {
            Some(n) => {
                sync.insert(key.into(), ae_sync::registry::limit::json(&n));
            }
            None => {
                sync.remove(key);
            }
        }
    }
    macro_rules! changed {
        ($key:literal, $field:ident) => {
            if before.normal.$field != value.normal.$field {
                sync.insert($key.into(), json!(value.normal.$field));
            }
        };
    }
    changed!("ping_interval", ping_interval);
    changed!("peer_analytics", analytics);
    changed!("single_outbound_per_group", single_outbound_per_group);
    changed!("resolver_max_retries", resolver_retries);
    changed!("resolver_backoff_times", resolver_backoff);
    let configuration = Configuration::from_value(raw).map_err(Error::Configuration)?;
    // Raw application probe/unblock/default changes cannot use invented
    // user keys. Refuse an incoherent rebind instead of losing an override.
    if project(&configuration, context)? != *value {
        return Err(Error::Conflict);
    }
    Ok(configuration)
}

impl Source for Client {
    fn read(&self, analytics_defaults: bool) -> Result<Arc<Operational>, Unavailable> {
        let shared = self.0.upgrade().ok_or(Unavailable)?;
        let state = shared.lock().map_err(|_| Unavailable)?;
        Ok(if analytics_defaults {
            state.peers.analytics.clone()
        } else {
            state.peers.normal.clone()
        })
    }
}

impl ae_sync::analytics::activation::Source for Client {
    fn enabled(&self) -> Result<bool, ae_sync::analytics::activation::Unavailable> {
        self.peer_analytics_enabled()
            .map_err(|_| ae_sync::analytics::activation::Unavailable)
    }
}
struct AnalyticsPeers {
    client: Client,
    environment: ae_sync::analytics::Environment,
}
impl Source for AnalyticsPeers {
    fn read(&self, analytics_defaults: bool) -> Result<Arc<Operational>, Unavailable> {
        self.client
            .read(analytics_defaults || self.environment.initialized())
    }
}
impl Client {
    pub(crate) fn analytics_peers(
        &self,
        environment: ae_sync::analytics::Environment,
    ) -> impl Source + 'static {
        AnalyticsPeers {
            client: self.clone(),
            environment,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_analytics_lifecycle_keeps_worker_activation_and_peer_defaults_distinct() {
        use ae_sync::analytics;
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/erlang_analytics_lifecycle.json"
        ))
        .unwrap();
        let mut checked = 0;
        for row in data["rows"].as_array().unwrap() {
            let initial = row["initial"].as_bool().unwrap();
            let mut sync = row["user_limits"].clone();
            sync["peer_analytics"] = json!(initial);
            let configuration = Configuration::from_value(json!({"sync":sync})).unwrap();
            let mut context = resolution::Context::new(resolution::Directories {
                home: "release".into(),
                data: "data".into(),
                log: "log".into(),
            })
            .unwrap();
            for (key, value) in row["application"].as_object().unwrap() {
                context
                    .set("aecore".into(), key.clone(), value.clone())
                    .unwrap();
            }
            let initial_policy = policy(&configuration, &context).unwrap();
            let db = Arc::new(
                ae_storage::Database::open_in_memory(
                    ae_chain::repository::Identity::new(
                        &ae_protocol::NetworkProfile::mainnet(),
                        ae_types::Hash256::ZERO,
                        ae_types::Hash256::ZERO,
                    ),
                    Default::default(),
                    Default::default(),
                )
                .unwrap(),
            );
            let parent = resilience::Parent::new(
                db,
                resilience::Config {
                    initial: initial_policy,
                    ..Default::default()
                },
            )
            .unwrap();
            let cache = Owner::new(configuration, Arc::new(context), parent.source()).unwrap();
            let client = cache.client();
            let analytics = analytics::Owner::configured(Arc::new(client.clone()));
            let peers = client.analytics_peers(analytics.environment());
            let mut worker: Option<analytics::Worker> = None;
            for (index, phase) in row["phases"].as_array().unwrap().iter().enumerate() {
                let enabled = phase["enabled"].as_bool().unwrap();
                match phase["name"].as_str().unwrap() {
                    "initialized" | "restarted" | "restarted_again" => {
                        if let Some(old) = worker.take() {
                            old.shutdown().unwrap();
                        }
                        // A captured static setting must never override the accepted cache.
                        worker = Some(
                            analytics
                                .spawn(analytics::Config {
                                    enabled: !enabled,
                                    ..Default::default()
                                })
                                .unwrap(),
                        );
                    }
                    "updated" | "updated_again" => {
                        client
                            .update(
                                Configuration::from_value(
                                    json!({"sync":{"peer_analytics":enabled}}),
                                )
                                .unwrap(),
                                false,
                                None,
                                || true,
                            )
                            .unwrap();
                    }
                    "before_init" => {}
                    _ => panic!("unknown phase"),
                }
                let (active, count) = if let Some(worker) = &worker {
                    let client = worker.client();
                    client
                        .log(
                            analytics::Announcement {
                                peer: ae_types::PeerPublicKey([index as u8; 32]),
                                host: analytics::Host::Binary(b"lifecycle.peer".to_vec()),
                                port: 3015.into(),
                                genesis: vec![1; 32],
                                top: vec![2; 32],
                                difficulty: 1.into(),
                                temporary: true,
                            },
                            None,
                        )
                        .unwrap()
                        .blocking_wait()
                        .unwrap();
                    (
                        json!(client.enabled()),
                        client
                            .snapshot()
                            .unwrap()
                            .blocking_wait()
                            .unwrap()
                            .stats
                            .len(),
                    )
                } else {
                    (serde_json::Value::Null, 0)
                };
                assert_eq!(active, phase["worker"], "{row} {phase}");
                assert_eq!(json!(count), phase["count"], "{row} {phase}");
                assert_eq!(client.peer_analytics_enabled().unwrap(), enabled);
                let current = peers.read(false).unwrap();
                assert_eq!(current.analytics, enabled);
                assert_eq!(
                    ae_sync::registry::limit::json(&current.maximum_inbound),
                    phase["inbound"],
                    "{row} {phase}"
                );
                assert_eq!(
                    ae_sync::registry::limit::json(&current.maximum_outbound),
                    phase["outbound"],
                    "{row} {phase}"
                );
                checked += 1;
            }
            worker.take().unwrap().shutdown().unwrap();
            drop(cache);
            assert!(matches!(
                analytics.spawn(Default::default()),
                Err(analytics::Error::ConfigurationUnavailable)
            ));
            assert_eq!(peers.read(false), Err(Unavailable));
        }
        assert_eq!(checked, 96);
    }

    #[test]
    fn raw_unblock_context_changes_require_coherent_rebind_and_preserve_live_state() {
        let config = Configuration::from_value(json!({})).unwrap();
        let context = |value| {
            let mut context = resolution::Context::new(resolution::Directories {
                home: "release".into(),
                data: "data".into(),
                log: "log".into(),
            })
            .unwrap();
            context
                .set("aecore".into(), "peer_unblock_interval".into(), value)
                .unwrap();
            context
        };
        let original = context(json!(900000));
        let live = context(json!(-1));
        let changed = context(json!(0.5));
        let before = project(&config, &original).unwrap();
        let current = project(&config, &live).unwrap();
        let after = project(&config, &changed).unwrap();
        let retained = file_changes(&before, &before, &current);
        assert_eq!(retained, current);
        assert!(matches!(
            reflect(config.clone(), &original, &retained),
            Err(Error::Conflict)
        ));
        let coherent = reflect(config.clone(), &live, &retained).unwrap();
        assert_eq!(coherent.user_map(), config.user_map());
        assert_eq!(file_changes(&before, &after, &current), after);
        let coherent = reflect(config.clone(), &changed, &after).unwrap();
        assert_eq!(coherent.user_map(), config.user_map());
    }
}
