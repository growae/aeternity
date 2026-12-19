use super::*;
use crate::{
    configuration::http::{cache::Policy, startup},
    http::Cors,
};

pub(super) struct Policies {
    pub(super) cache: Arc<Policy>,
    cors: Result<Arc<Cors>, resolution::Error>,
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
    Ok(Policies { cache, cors })
}
impl Policies {
    pub(super) fn cors(&self) -> Result<Arc<Cors>, Error> {
        self.cors.clone().map_err(error)
    }
}
impl Client {
    pub(crate) fn http_cache_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.http.cache.clone())
    }
    pub(crate) fn http_cors_policy(&self) -> Result<Arc<Cors>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        state.http.cors()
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
}
