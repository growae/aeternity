// aemon_config, aeternity fa2a6d7. ISC: repository LICENSE.
use super::resolution::{Error, Resolved, Strategy};
use ae_codec::api::{self, ApiType};
use ae_crypto::Ed25519SecretKey;
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

// Secret material deliberately has no Debug/Display implementation.
pub struct Settings {
    pub public_key: AccountPublicKey,
    pub(crate) secret: Option<Arc<Ed25519SecretKey>>,
    pub autostart: bool,
    pub amount: Unsigned,
    pub fee: Unsigned,
    pub ttl: Unsigned,
    pub interval: Duration,
}
const PUBLISHER_FIELDS: [(&str, u64); 4] = [
    ("amount", 20_000),
    ("fee", 0),
    ("ttl", 10),
    ("interval", 10_000),
];

// Only numeric inputs are retained here. Identity and activation still belong
// to the service owner; this policy does not implement dynamic key rotation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Result<Value, Error>; 4],
}
impl Policy {
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Self {
        Self {
            input: std::array::from_fn(|i| {
                let (field, fallback) = PUBLISHER_FIELDS[i];
                value(resolved, field, json!(fallback))
            }),
        }
    }
    pub(crate) fn fixed(settings: &Settings) -> Self {
        let integer = |value: &Unsigned| {
            Value::Number(
                num_bigint::BigUint::from_bytes_be(value.as_bytes())
                    .to_str_radix(10)
                    .parse()
                    .expect("canonical nonnegative integer"),
            )
        };
        Self {
            input: [
                Ok(integer(&settings.amount)),
                Ok(integer(&settings.fee)),
                Ok(integer(&settings.ttl)),
                Ok(Value::Number(
                    settings
                        .interval
                        .as_millis()
                        .to_string()
                        .parse()
                        .expect("duration"),
                )),
            ],
        }
    }
    fn integer(&self, index: usize) -> Result<Unsigned, Error> {
        parse_integer(self.input[index].as_ref().map_err(Clone::clone)?)
    }
    pub(crate) fn amount(&self) -> Result<Unsigned, Error> {
        self.integer(0)
    }
    pub(crate) fn fee(&self) -> Result<Unsigned, Error> {
        self.integer(1)
    }
    pub(crate) fn ttl(&self) -> Result<Unsigned, Error> {
        self.integer(2)
    }
    pub(crate) fn interval(&self) -> Result<Duration, Error> {
        let millis = self
            .integer(3)?
            .to_u64()
            .map_err(|_| Error::Field("monitoring_publisher_interval"))?;
        let duration = Duration::from_millis(millis);
        Instant::now()
            .checked_add(duration)
            .ok_or(Error::Field("monitoring_publisher_interval"))?;
        Ok(duration)
    }
    pub(crate) fn file_changes(before: &Self, after: &Self, current: &Self) -> Self {
        Self {
            input: std::array::from_fn(|i| {
                if before.input[i] != after.input[i] {
                    after.input[i].clone()
                } else {
                    current.input[i].clone()
                }
            }),
        }
    }
    pub(crate) fn reflect(
        &self,
        configuration: super::Configuration,
        context: &super::resolution::Context,
    ) -> Result<super::Configuration, super::updates::CacheError> {
        use super::updates::{CacheError, PublishError};
        let resolved = configuration
            .resolve(context)
            .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
        let before = Self::resolve(&resolved);
        let mut publisher = serde_json::Map::new();
        for (i, (field, _)) in PUBLISHER_FIELDS.iter().enumerate() {
            if before.input[i] != self.input[i] {
                let value = self.input[i]
                    .as_ref()
                    .map_err(|e| CacheError::Publication(PublishError::Resolution(e.clone())))?;
                publisher.insert((*field).into(), value.clone());
            }
        }
        if publisher.is_empty() {
            return Ok(configuration);
        }
        let patch = super::Configuration::from_value(json!({"monitoring":{"publisher":publisher}}))
            .map_err(CacheError::Configuration)?;
        configuration
            .update(patch, false)
            .map(super::updates::Update::into_configuration)
            .map_err(CacheError::Configuration)
    }
}
fn value(resolved: &Resolved<'_>, field: &str, default: Value) -> Result<Value, Error> {
    let path = if field == "active" {
        vec!["monitoring", "active"]
    } else {
        vec!["monitoring", "publisher", field]
    };
    let app_key = match field {
        "active" => "active".into(),
        "amount" => "publisher_spend_amount".into(),
        "ttl" => "publisher_spend_ttl".into(),
        _ => format!("publisher_{field}"),
    };
    resolved
        .find(
            &path,
            &[
                Strategy::User,
                Strategy::Application {
                    app: "aemon",
                    key: &app_key,
                },
                Strategy::Value(&default),
            ],
        )?
        .ok_or(Error::Field("monitoring"))
}
fn integer(resolved: &Resolved<'_>, field: &str, default: u64) -> Result<Unsigned, Error> {
    let v = value(resolved, field, json!(default))?;
    parse_integer(&v)
}
fn parse_integer(v: &Value) -> Result<Unsigned, Error> {
    let n: num_bigint::BigUint = v
        .as_number()
        .ok_or(Error::Field("monitoring_publisher_integer"))?
        .as_str()
        .parse()
        .map_err(|_| Error::Field("monitoring_publisher_integer"))?;
    Unsigned::from_field_bytes(&n.to_bytes_be())
        .map_err(|_| Error::Field("monitoring_publisher_integer"))
}
// Publisher identity is captured once for a dispatched job. Observer identity
// remains in Settings for its owner lifetime. Neither type exposes key material
// through Debug/Display.
pub(crate) struct PublisherIdentity {
    pub public_key: AccountPublicKey,
    pub secret: Option<Arc<Ed25519SecretKey>>,
}
impl PublisherIdentity {
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let public = value(resolved, "pubkey", json!(""))?;
        let public = public
            .as_str()
            .ok_or(Error::Field("monitoring_publisher_pubkey"))?;
        let public_key = AccountPublicKey(
            api::decode_as(ApiType::AccountPubkey, public)
                .map_err(|_| Error::Field("monitoring_publisher_pubkey"))?
                .try_into()
                .map_err(|_| Error::Field("monitoring_publisher_pubkey"))?,
        );
        Self::with_public(resolved, public_key)
    }
    fn with_public(resolved: &Resolved<'_>, public_key: AccountPublicKey) -> Result<Self, Error> {
        let private = value(resolved, "privkey", json!(""))?;
        let private = private
            .as_str()
            .ok_or(Error::Field("monitoring_publisher_privkey"))?;
        let secret = if private.is_empty() {
            None
        } else {
            let bytes = Zeroizing::new(
                api::decode_as(ApiType::Signature, private)
                    .map_err(|_| Error::Field("monitoring_publisher_privkey"))?,
            );
            if bytes.len() != 64 {
                return Err(Error::Field("monitoring_publisher_privkey"));
            }
            let key = Ed25519SecretKey::from_seed(bytes[..32].try_into().expect("checked seed"));
            if key.public_key() != public_key || bytes[32..] != public_key.0 {
                return Err(Error::Field("monitoring_publisher_key_pair"));
            }
            Some(Arc::new(key))
        };
        Ok(Self { public_key, secret })
    }
}
impl Settings {
    pub(crate) fn publisher_identity(&self) -> PublisherIdentity {
        PublisherIdentity {
            public_key: self.public_key,
            secret: self.secret.clone(),
        }
    }
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Option<Self>, Error> {
        let public = value(resolved, "pubkey", json!(""))?;
        let public = public
            .as_str()
            .ok_or(Error::Field("monitoring_publisher_pubkey"))?;
        // Native active/0 short circuits before reading the active setting.
        if public.is_empty() {
            return Ok(None);
        }
        let public_key = AccountPublicKey(
            api::decode_as(ApiType::AccountPubkey, public)
                .map_err(|_| Error::Field("monitoring_publisher_pubkey"))?
                .try_into()
                .map_err(|_| Error::Field("monitoring_publisher_pubkey"))?,
        );
        if !value(resolved, "active", json!(false))?
            .as_bool()
            .ok_or(Error::Field("monitoring_active"))?
        {
            return Ok(None);
        }
        let PublisherIdentity { secret, .. } =
            PublisherIdentity::with_public(resolved, public_key)?;
        let autostart = secret.is_some()
            && value(resolved, "autostart", json!(false))?
                .as_bool()
                .ok_or(Error::Field("monitoring_publisher_autostart"))?;
        let interval = integer(resolved, "interval", 10_000)?
            .to_u64()
            .map_err(|_| Error::Field("monitoring_publisher_interval"))?;
        let interval = Duration::from_millis(interval);
        if Instant::now().checked_add(interval).is_none() {
            return Err(Error::Field("monitoring_publisher_interval"));
        }
        Ok(Some(Self {
            public_key,
            secret,
            autostart,
            amount: integer(resolved, "amount", 20_000)?,
            fee: integer(resolved, "fee", 0)?,
            ttl: integer(resolved, "ttl", 10)?,
            interval,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    fn context() -> Context {
        Context::new(Directories {
            home: "release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap()
    }
    fn public() -> String {
        api::encode(
            ApiType::AccountPubkey,
            &Ed25519SecretKey::from_seed(&[9; 32]).public_key().0,
        )
    }
    fn private() -> String {
        let mut bytes = vec![9; 32];
        bytes.extend(Ed25519SecretKey::from_seed(&[9; 32]).public_key().0);
        api::encode(ApiType::Signature, &bytes)
    }
    #[test]
    fn publisher_identity_is_independent_of_activation_and_numeric_policy() {
        let mut ctx = context();
        ctx.set("aemon".into(), "publisher_pubkey".into(), json!(public()))
            .unwrap();
        ctx.set("aemon".into(), "publisher_privkey".into(), json!(private()))
            .unwrap();
        ctx.set("aemon".into(), "publisher_interval".into(), json!("unused"))
            .unwrap();
        let empty = Configuration::empty();
        let identity = PublisherIdentity::resolve(&empty.resolve(&ctx).unwrap()).unwrap();
        assert_eq!(
            identity.public_key,
            Ed25519SecretKey::from_seed(&[9; 32]).public_key()
        );
        assert!(identity.secret.is_some());
        // User fields win over application fallback. Public-only identity is
        // valid even though it cannot sign a newly dispatched job.
        let user =
            Configuration::from_value(json!({"monitoring":{"publisher":{"privkey":""}}})).unwrap();
        assert!(
            PublisherIdentity::resolve(&user.resolve(&ctx).unwrap())
                .unwrap()
                .secret
                .is_none()
        );
        assert!(
            Settings::resolve(&user.resolve(&ctx).unwrap())
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn numeric_policy_keeps_unused_field_failures_lazy_and_preserves_wide_integers() {
        let mut ctx = context();
        let wide: Value = serde_json::from_str("18446744073709551617").unwrap();
        ctx.set(
            "aemon".into(),
            "publisher_spend_amount".into(),
            wide.clone(),
        )
        .unwrap();
        ctx.set("aemon".into(), "publisher_fee".into(), json!(19))
            .unwrap();
        ctx.set(
            "aemon".into(),
            "publisher_interval".into(),
            json!("not_an_integer"),
        )
        .unwrap();
        let cfg = Configuration::empty();
        let policy = Policy::resolve(&cfg.resolve(&ctx).unwrap());
        assert_eq!(
            policy.amount().unwrap(),
            Unsigned::from_decimal("18446744073709551617").unwrap()
        );
        assert_eq!(policy.fee().unwrap(), 19.into());
        assert_eq!(policy.ttl().unwrap(), 10.into());
        assert_eq!(
            policy.interval(),
            Err(Error::Field("monitoring_publisher_integer"))
        );
        let cfg = Configuration::from_value(json!({"monitoring":{"publisher":{
            "amount":0,"fee":0,"ttl":0,"interval":0
        }}}))
        .unwrap();
        let policy = Policy::resolve(&cfg.resolve(&ctx).unwrap());
        assert_eq!(policy.amount().unwrap(), 0.into());
        assert_eq!(policy.fee().unwrap(), 0.into());
        assert_eq!(policy.ttl().unwrap(), 0.into());
        assert_eq!(policy.interval().unwrap(), Duration::ZERO);
    }
    #[test]
    fn numeric_policy_file_changes_preserve_other_live_overrides_and_reflect_exact_values() {
        let ctx = context();
        let config = |amount, fee, ttl, interval| {
            Configuration::from_value(json!({
                "monitoring":{"publisher":{"amount":amount,"fee":fee,"ttl":ttl,"interval":interval}}
            }))
            .unwrap()
        };
        let before = config(20, 100, 10, 1000);
        let after = config(20, 100, 11, 1000);
        let live = config(21, 200, 30, 2000);
        let before_policy = Policy::resolve(&before.resolve(&ctx).unwrap());
        let after_policy = Policy::resolve(&after.resolve(&ctx).unwrap());
        let live_policy = Policy::resolve(&live.resolve(&ctx).unwrap());
        let selected = Policy::file_changes(&before_policy, &after_policy, &live_policy);
        assert_eq!(selected.amount().unwrap(), 21.into());
        assert_eq!(selected.fee().unwrap(), 200.into());
        assert_eq!(selected.ttl().unwrap(), 11.into());
        assert_eq!(selected.interval().unwrap(), Duration::from_millis(2000));
        let reflected = selected.reflect(after, &ctx).unwrap();
        assert_eq!(Policy::resolve(&reflected.resolve(&ctx).unwrap()), selected);
        assert_eq!(reflected.user_map(), config(21, 200, 11, 2000).user_map());
    }
    #[test]
    fn numeric_policy_fallback_preserves_direct_runtime_settings_without_identity_terms() {
        let ctx = context();
        let cfg = Configuration::from_value(json!({"monitoring":{"active":true,"publisher":{
            "pubkey":public(),"privkey":private(),"amount":37,"fee":73,"ttl":17,"interval":1234
        }}}))
        .unwrap();
        let settings = Settings::resolve(&cfg.resolve(&ctx).unwrap())
            .unwrap()
            .unwrap();
        let policy = Policy::fixed(&settings);
        assert_eq!(policy, Policy::resolve(&cfg.resolve(&ctx).unwrap()));
        assert_eq!(policy.amount().unwrap(), 37.into());
        assert_eq!(policy.interval().unwrap(), Duration::from_millis(1234));
    }
    #[test]
    fn monitoring_is_opt_in_and_public_only_monitoring_does_not_autostart() {
        let ctx = context();
        assert!(
            Settings::resolve(&Configuration::empty().resolve(&ctx).unwrap())
                .unwrap()
                .is_none()
        );
        let cfg = Configuration::from_value(json!({"monitoring":{"active":true}})).unwrap();
        assert!(
            Settings::resolve(&cfg.resolve(&ctx).unwrap())
                .unwrap()
                .is_none()
        );
        let cfg = Configuration::from_value(
            json!({"monitoring":{"active":true,"publisher":{"pubkey":public(),"autostart":true}}}),
        )
        .unwrap();
        let settings = Settings::resolve(&cfg.resolve(&ctx).unwrap())
            .unwrap()
            .unwrap();
        assert!(!settings.autostart);
        assert!(settings.secret.is_none());
        assert_eq!(settings.amount, 20_000.into());
        assert_eq!(settings.fee, 0.into());
        assert_eq!(settings.ttl, 10.into());
        assert_eq!(settings.interval, Duration::from_secs(10));
    }
    #[test]
    fn monitoring_user_settings_override_native_application_values_and_validate_key_pair() {
        let mut ctx = context();
        for (key, value) in [
            ("active", json!(true)),
            ("publisher_pubkey", json!(public())),
            ("publisher_privkey", json!(private())),
            ("publisher_autostart", json!(true)),
            ("publisher_spend_amount", json!(42)),
            ("publisher_spend_ttl", json!(17)),
            ("publisher_interval", json!(321)),
        ] {
            ctx.set("aemon".into(), key.into(), value).unwrap();
        }
        let defaults = Configuration::empty();
        let settings = Settings::resolve(&defaults.resolve(&ctx).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(settings.amount, 42.into());
        assert_eq!(settings.ttl, 17.into());
        let cfg = Configuration::from_value(
            json!({"monitoring":{"publisher":{"amount":7,"fee":88,"ttl":4}}}),
        )
        .unwrap();
        let settings = Settings::resolve(&cfg.resolve(&ctx).unwrap())
            .unwrap()
            .unwrap();
        assert!(settings.autostart && settings.secret.is_some());
        assert_eq!(settings.amount, 7.into());
        assert_eq!(settings.fee, 88.into());
        assert_eq!(settings.ttl, 4.into());
        assert_eq!(settings.interval, Duration::from_millis(321));
        ctx.set(
            "aemon".into(),
            "publisher_pubkey".into(),
            json!(api::encode(ApiType::AccountPubkey, &[0; 32])),
        )
        .unwrap();
        assert!(matches!(
            Settings::resolve(&cfg.resolve(&ctx).unwrap()),
            Err(Error::Field("monitoring_publisher_key_pair"))
        ));
    }
}
