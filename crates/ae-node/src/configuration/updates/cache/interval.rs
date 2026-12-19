use super::*;
use crate::configuration::network::interval::Policy;
use ae_sync::pool::interval::{ReadError, Selection, Source};
pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<Policy>, Error> {
    let r = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    Policy::resolve(&r)
        .map(Arc::new)
        .map_err(|e| Error::Publication(PublishError::Network(e)))
}
pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &Policy,
) -> Result<Configuration, Error> {
    if *project(&configuration, context)? == *value {
        return Ok(configuration);
    }
    let n = match value {
        Policy::Legacy(n) => serde_json::Value::from(*n),
        Policy::DeferredUser(n) => serde_json::Value::Number(n.clone()),
        Policy::Captured(_) => {
            return Err(Error::Publication(PublishError::Resolution(
                resolution::Error::Setup("pool interval requires coherent context replacement"),
            )));
        }
    };
    let patch = Configuration::from_value(serde_json::json!({"mempool":{"sync_interval":n}}))
        .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
struct Reader(Client);
impl Source for Reader {
    fn read(&self) -> Result<Selection, ReadError> {
        let policy = {
            let shared = self.0.0.upgrade().ok_or(ReadError::Unavailable)?;
            let state = shared.state.lock().map_err(|_| ReadError::Unavailable)?;
            if state.closed {
                return Err(ReadError::Unavailable);
            }
            state.interval.clone()
        };
        // No configuration lock spans typed expansion or the timer consumer.
        Source::read(&*policy)
    }
}
impl Client {
    pub fn pool_interval(&self) -> ae_sync::pool::interval::Reader {
        ae_sync::pool::interval::Reader::new(Reader(self.clone()))
    }
}

#[test]
fn reflected_interval_retains_the_exact_signed_user_integer() {
    let context = resolution::Context::new(resolution::Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    for text in ["-1", "-18446744073709551617", "18446744073709551616"] {
        let raw: serde_json::Value = serde_json::from_str(text).unwrap();
        let user = Configuration::from_value(serde_json::json!({"mempool":{"sync_interval":raw}}))
            .unwrap();
        let selected = project(&user, &context).unwrap();
        let reflected = reflect(Configuration::empty(), &context, &selected).unwrap();
        assert_eq!(reflected.user_map()["mempool"]["sync_interval"], raw);
        assert_eq!(project(&reflected, &context).unwrap(), selected);
    }
}
