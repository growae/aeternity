use super::*;
use crate::{
    configuration::http::{cache::Policy, internal_debug_endpoints, startup},
    http::Cors,
};

pub(super) struct Policies {
    pub(super) cache: Arc<Policy>,
    request: Arc<RequestPolicy>,
}
pub(crate) struct RequestPolicy {
    pub(crate) cors: Result<Arc<Cors>, resolution::Error>,
    pub(crate) debug: Result<bool, resolution::Error>,
}
fn error(reason: resolution::Error) -> Error {
    Error::Publication(PublishError::Resolution(reason))
}
pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
    cache: Option<Arc<Policy>>,
) -> Result<Policies, Error> {
    let resolved = configuration.resolve(context).map_err(error)?;
    // CORS reads the installed user map. Cache overrides have their own
    // per-field file policy and may already have been reconciled on reload.
    let cache = cache.unwrap_or_else(|| Arc::new(Policy::resolve(&resolved)));
    // Maintenance can retain unused listener settings. Keep lookup failures
    // lazy there while validating a live CORS patch before acceptance.
    let cors = startup::cors(&resolved).and_then(|value| {
        if value.valid() {
            Ok(Arc::new(value))
        } else {
            Err(resolution::Error::Field("cors"))
        }
    });
    // Both getters belong to the same installed revision. A malformed
    // application term is only an error when its getter is used.
    let request = Arc::new(RequestPolicy {
        cors,
        debug: internal_debug_endpoints(&resolved),
    });
    Ok(Policies { cache, request })
}
impl Policies {
    pub(super) fn cors(&self) -> Result<Arc<Cors>, Error> {
        self.request.cors.clone().map_err(error)
    }
}
impl Client {
    pub(crate) fn http_cache_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.http.cache.clone())
    }
    pub(crate) fn http_request_policy(&self) -> Result<Arc<RequestPolicy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.http.request.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resolution::{Context, Definition, Directories, Variable};
    use serde_json::json;
    use std::collections::BTreeMap;

    #[test]
    fn cors_projection_retains_normalized_user_values_and_ignores_application_defaults() {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        context
            .set(
                "aehttp".into(),
                "cors".into(),
                json!([["allow_headers", ["ignored"]], ["max_age", 19]]),
            )
            .unwrap();
        let absent = project(&Configuration::empty(), &context, None)
            .unwrap()
            .cors()
            .unwrap();
        assert_eq!(absent.domains, ["*"]);
        assert!(absent.headers.is_none());
        assert_eq!(absent.max_age.to_string(), "1800");

        let input = Configuration::empty()
            .with_environment(&BTreeMap::from([
                (
                    "AE__HTTP__CORS__ALLOW_DOMAINS".into(),
                    r#"["$ORIGIN"]"#.into(),
                ),
                (
                    "AE__HTTP__CORS__ALLOW_METHODS".into(),
                    r#"["POST","GET","POST"]"#.into(),
                ),
                (
                    "AE__HTTP__CORS__ALLOW_HEADERS".into(),
                    r#"["x-","client"]"#.into(),
                ),
                (
                    "AE__HTTP__CORS__MAX_AGE".into(),
                    "-100000000000000000000".into(),
                ),
            ]))
            .unwrap();
        let replace = |context: &mut Context, name| {
            context
                .set_global_variables(vec![
                    Definition::new("ORIGIN".into(), Variable::Literal(json!(name))).unwrap(),
                ])
                .unwrap();
        };
        replace(&mut context, "https://one.example");
        let first = project(&input, &context, None).unwrap().cors().unwrap();
        replace(&mut context, "https://two.example");
        let second = project(&input, &context, None).unwrap().cors().unwrap();
        assert_eq!(first.domains, ["https://one.example"]);
        assert_eq!(second.domains, ["https://two.example"]);
        assert_eq!(first.methods, "POST, GET, POST");
        assert_eq!(first.headers.as_deref(), Some("x-client"));
        assert_eq!(first.max_age.to_string(), "-100000000000000000000");
        assert_eq!(
            input.user_map()["http"]["cors"]["allow_domains"],
            json!(["$ORIGIN"])
        );
    }

    #[test]
    fn request_policy_pairs_silent_debug_updates_with_the_installed_cors_snapshot() {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        let configuration = Configuration::empty();
        let network = ae_protocol::NetworkProfile::custom(
            b"ae_http_settings".to_vec(),
            vec![ae_protocol::Activation {
                height: 0,
                protocol: ae_protocol::Protocol::Roma,
            }],
        )
        .unwrap();
        let db = ae_storage::Database::open_in_memory(
            ae_chain::repository::Identity::new(
                &network,
                ae_types::Hash256::ZERO,
                ae_types::Hash256::ZERO,
            ),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let parent = resilience::Parent::new(
            Arc::new(db),
            resilience::Config {
                initial: policy(&configuration, &context).unwrap(),
                ..Default::default()
            },
        )
        .unwrap();
        let cache = Owner::new(configuration, Arc::new(context.clone()), parent.source()).unwrap();
        let client = cache.client();
        let current = || client.http_request_policy().unwrap();
        let check = |selected: &RequestPolicy, enabled, domain: &str| {
            assert_eq!(selected.debug, Ok(enabled));
            assert_eq!(selected.cors.as_ref().unwrap().domains, [domain]);
        };
        let patch = |enabled: bool, domain: &str| {
            Configuration::from_value(json!({"http": {
                "debug": !enabled,
                "internal": {"debug_endpoints":enabled},
                "cors": {"allow_domains":[domain]}
            }}))
            .unwrap()
        };

        let first = current();
        check(&first, false, "*");
        let origin = "https://allowed.example";
        client
            .update(patch(true, origin), false, Some(0), || true)
            .unwrap();
        let second = current();
        check(&second, true, origin);
        check(&first, false, "*");

        // A rejected update cannot publish either half of a new pair.
        let rejected = client.update(patch(false, "*"), false, Some(1), || false);
        assert_eq!(rejected, Err(Error::Closed));
        assert!(Arc::ptr_eq(&second, &current()));
        client
            .update(patch(false, "*"), false, Some(1), || true)
            .unwrap();
        check(&current(), false, "*");
        check(&second, true, origin);

        // A replacement without a user value restores the application getter.
        context
            .set(
                "aehttp".into(),
                "internal".into(),
                json!([["debug_endpoints", true]]),
            )
            .unwrap();
        cache
            .install_service_inputs(Configuration::empty(), Arc::new(context))
            .unwrap();
        check(&current(), true, "*");
        drop(cache);
        assert!(matches!(client.http_request_policy(), Err(Error::Closed)));
    }
}
