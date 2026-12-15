// aedevmode_app/post_check and aedevmode_emitter/cfg, aeternity fa2a6d7.
use super::{
    Configuration,
    resolution::{ApplicationMode, Context, Error, Resolved, Strategy},
};
use ae_codec::api::{self, ApiType};
use ae_types::AccountPublicKey;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

// The original development beneficiary is public fixture material. Production
// signs blocks with the owned key worker; no patron signing secret is needed.
pub const PATRON: AccountPublicKey = AccountPublicKey([
    206, 167, 173, 228, 112, 201, 249, 157, 157, 78, 64, 8, 128, 168, 111, 29, 73, 187, 68, 75, 98,
    241, 26, 158, 187, 100, 187, 207, 235, 115, 254, 243,
]);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub keyblock_interval: u64,
    pub microblock_interval: u64,
    pub auto_emit_microblocks: bool,
}
impl Settings {
    pub fn resolve(r: &Resolved<'_>) -> Result<Option<Self>, Error> {
        if r.mode()?.application() != ApplicationMode::Development {
            return Ok(None);
        }
        let read = |field| {
            r.find(
                &["dev_mode", field],
                &[Strategy::User, Strategy::SchemaDefault],
            )?
            .ok_or(Error::Field("dev_mode"))
        };
        let seconds = |field| {
            read(field)?
                .as_u64()
                .ok_or(Error::Field("dev_mode interval"))
        };
        let settings = Self {
            keyblock_interval: seconds("keyblock_interval")?,
            microblock_interval: seconds("microblock_interval")?,
            auto_emit_microblocks: read("auto_emit_microblocks")?
                .as_bool()
                .ok_or(Error::Field("auto_emit_microblocks"))?,
        };
        settings.validate(Instant::now())?;
        Ok(Some(settings))
    }
    pub(crate) fn validate(self, now: Instant) -> Result<(), Error> {
        for seconds in [self.keyblock_interval, self.microblock_interval] {
            now.checked_add(Duration::from_secs(seconds))
                .ok_or(Error::Field("dev_mode interval"))?;
        }
        Ok(())
    }
}

// aecore_env:dev_mode_expand/0 and aedevmode_app:post_check/0 suggest
// independent user keys before capture. Explicit user values always win,
// including false and addresses that still need validation by their consumer.
pub(crate) fn suggest_mining_defaults(
    configuration: &Configuration,
    context: &Arc<Context>,
) -> Result<Configuration, Error> {
    let resolved = configuration.resolve(context)?;
    if !resolved.mode()?.development
        || (configuration
            .get(&["mining", "strictly_follow_top"])
            .is_some()
            && configuration.get(&["mining", "beneficiary"]).is_some())
    {
        return Ok(configuration.clone());
    }
    let mut value = configuration.user_map().clone();
    let mining = value
        .as_object_mut()
        .ok_or(Error::Field("configuration"))?
        .entry("mining")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or(Error::Field("mining"))?;
    mining
        .entry("strictly_follow_top")
        .or_insert(Value::Bool(true));
    mining
        .entry("beneficiary")
        .or_insert_with(|| Value::String(api::encode(ApiType::AccountPubkey, &PATRON.0)));
    Configuration::from_value(value).map_err(|_| Error::Field("development mining defaults"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::resolution::Directories;
    fn context() -> Arc<Context> {
        Arc::new(
            Context::new(Directories {
                home: "release".into(),
                data: "data".into(),
                log: "log".into(),
            })
            .unwrap(),
        )
    }
    #[test]
    fn development_defaults_overrides_and_mode_precedence() {
        let c = context();
        for (mode, enabled) in [
            (json!({"dev_mode":true}), true),
            (json!({"dev_mode":true,"offline_mode":true}), false),
            (json!({"dev_mode":true,"maintenance_mode":true}), false),
            (json!({}), false),
        ] {
            let cfg = Configuration::from_value(json!({"system":mode})).unwrap();
            assert_eq!(
                Settings::resolve(&cfg.resolve(&c).unwrap()).unwrap(),
                enabled.then_some(Settings::default())
            );
        }
        let cfg=Configuration::from_value(json!({"fork_management":{"network_id":"ae_dev"},"dev_mode":{"keyblock_interval":3,"microblock_interval":7,"auto_emit_microblocks":true}})).unwrap();
        assert_eq!(
            Settings::resolve(&cfg.resolve(&c).unwrap()).unwrap(),
            Some(Settings {
                keyblock_interval: 3,
                microblock_interval: 7,
                auto_emit_microblocks: true
            })
        );
    }
    #[test]
    fn suggested_public_beneficiary_is_visible_and_preserves_user_precedence() {
        let c = context();
        let cfg = Configuration::from_value(json!({"system":{"dev_mode":true}})).unwrap();
        let suggested = suggest_mining_defaults(&cfg, &c).unwrap();
        let expected = json!(api::encode(ApiType::AccountPubkey, &PATRON.0));
        assert_eq!(suggested.get(&["mining", "beneficiary"]), Some(&expected));
        assert_eq!(
            suggested
                .capture(c.clone())
                .unwrap()
                .resolved()
                .get(&["mining", "beneficiary"])
                .unwrap(),
            Some(&expected)
        );
        assert_eq!(suggest_mining_defaults(&suggested, &c).unwrap(), suggested);
        let user_beneficiary = api::encode(ApiType::AccountPubkey, &[7; 32]);
        assert_ne!(json!(user_beneficiary), expected);
        let explicit = Configuration::from_value(
            json!({"system":{"dev_mode":true},"mining":{"beneficiary":user_beneficiary}}),
        )
        .unwrap();
        let suggested = suggest_mining_defaults(&explicit, &c).unwrap();
        assert_eq!(
            suggested.get(&["mining", "beneficiary"]),
            Some(&json!(user_beneficiary))
        );
        assert_eq!(
            suggested.get(&["mining", "strictly_follow_top"]),
            Some(&json!(true))
        );
        assert!(matches!(
            Configuration::from_value(
                json!({"system":{"dev_mode":true},"mining":{"beneficiary":"explicit-user-value"}})
            ),
            Err(crate::configuration::Error::Schema { path }) if path == "/mining/beneficiary"
        ));
        // A schema-shaped address still needs checksum/length validation by
        // its consumer. A suggestion must not overwrite this user setting.
        let undecodable = Configuration::from_value(
            json!({"system":{"dev_mode":true},"mining":{"beneficiary":"ak_1"}}),
        )
        .unwrap();
        assert_eq!(
            suggest_mining_defaults(&undecodable, &c)
                .unwrap()
                .get(&["mining", "beneficiary"]),
            Some(&json!("ak_1"))
        );
        assert_eq!(
            api::decode_as(ApiType::AccountPubkey, "ak_1"),
            Err(api::SafeDecodeError::InvalidEncoding)
        );
        let normal = Configuration::empty();
        assert_eq!(suggest_mining_defaults(&normal, &c).unwrap(), normal);
    }
}
