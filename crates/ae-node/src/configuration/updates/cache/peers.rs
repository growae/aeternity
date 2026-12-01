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

#[cfg(test)]
mod tests {
    use super::*;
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
