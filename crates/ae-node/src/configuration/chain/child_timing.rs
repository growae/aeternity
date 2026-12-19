use super::{Error, Resolved};

// The native timing callbacks use the expanded user map at literal height
// zero even when the active schedule comes from the application.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Input {
    pub(super) interval: Option<u64>,
    pub(super) production: Option<u64>,
}

impl Input {
    pub(super) fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let config = resolved
            .get(&["chain", "consensus", "0", "config"])
            .map_err(Error::Resolution)?;
        let positive = |field: &str| config?.get(field)?.as_u64().filter(|n| *n > 0);
        Ok(Self {
            interval: positive("child_block_time"),
            production: positive("child_block_production_time"),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::configuration::{
        Configuration,
        chain::Settings,
        resolution::{Context, Directories},
    };
    use serde_json::{Value, json};

    fn settings(config: Value, application: Option<Value>) -> Settings {
        let mut context = Context::new(Directories {
            home: "/release".into(),
            data: "/data".into(),
            log: "/log".into(),
        })
        .unwrap();
        if let Some(value) = application {
            context
                .set(
                    "aecore".into(),
                    "consensus".into(),
                    json!({"0": {"type":"hyperchain", "config":value}}),
                )
                .unwrap();
        }
        let user = Configuration::from_value(json!({
            "fork_management":{"network_id":"private"},
            "chain":{"consensus":{"0":{"type":"hyperchain","config":config}},
                     "hard_forks":{"7":0}}
        }))
        .unwrap();
        Settings::resolve(&user.resolve(&context).unwrap(), None).unwrap()
    }

    #[test]
    fn child_interval_and_production_window_bind_at_separate_stages() {
        let blank = settings(json!({}), None);
        assert_eq!(blank.child_block_time(), Err("child_block_time"));
        let partial = settings(json!({"child_block_time":17}), None);
        assert_eq!(partial.child_block_time(), Ok(17));
        assert_eq!(partial.production_window(), None);
        let complete = settings(
            json!({"child_block_time":17,"child_block_production_time":3}),
            None,
        );
        assert_eq!(complete.child_block_time(), Ok(17));
        assert_eq!(complete.production_window(), Some(3));
        let explicit = settings(
            json!({"child_block_time":3000,"child_block_production_time":500}),
            None,
        );
        assert_eq!(explicit.child_block_time(), Ok(3000));
        assert_eq!(explicit.production_window(), Some(500));
    }

    #[test]
    fn application_schedule_cannot_supply_or_replace_user_timing() {
        let application = json!({"child_block_time":3000,"child_block_production_time":500});
        let blank = settings(json!({}), Some(application.clone()));
        assert_eq!(blank.child_block_time(), Err("child_block_time"));
        assert_eq!(blank.production_window(), None);
        let one = settings(
            json!({"child_block_time":4,"child_block_production_time":1}),
            Some(application.clone()),
        );
        let two = settings(
            json!({"child_block_time":5,"child_block_production_time":2}),
            Some(application.clone()),
        );
        assert_eq!(one.consensus().genesis().config(), &application);
        assert_eq!(one.child_block_time(), Ok(4));
        assert_eq!(one.production_window(), Some(1));
        assert_eq!(two.child_block_time(), Ok(5));
        assert_eq!(two.production_window(), Some(2));
        assert_ne!(one, two);
    }
}
