// aemon_config, aeternity fa2a6d7. ISC: repository LICENSE.
use super::resolution::{Error, Resolved};
#[cfg(test)]
use ae_codec::api;
use ae_codec::api::ApiType;
use ae_crypto::Ed25519SecretKey;
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use zeroize::Zeroizing;

mod input;
use input::{Field, Input};

// Secret material deliberately has no Debug/Display implementation.
pub struct Settings {
    pub public_key: AccountPublicKey,
    pub(crate) secret: Option<Arc<Ed25519SecretKey>>,
    pub autostart: bool,
    pub amount: Unsigned,
    pub fee: Unsigned,
    pub ttl: Unsigned,
    pub interval: Duration,
    // Captured numeric inputs stay lazy. The public scalar fields retain their
    // legacy projection/defaults; runtime readers use this owned policy.
    pub(crate) policy: Option<Policy>,
}
const PUBLISHER_FIELDS: [(&str, Field); 4] = [
    ("amount", Field::Amount),
    ("fee", Field::Fee),
    ("ttl", Field::Ttl),
    ("interval", Field::Interval),
];

// Numeric selections preserve origin and deferred getter failures. Identity is
// separately captured per dispatched job and activation belongs to the owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    input: [Input; 4],
}
impl Policy {
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Self {
        Self {
            input: std::array::from_fn(|i| Input::select(resolved, PUBLISHER_FIELDS[i].1)),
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
        let mut fixed = Self {
            input: [
                Input::Legacy(Ok(integer(&settings.amount))),
                Input::Legacy(Ok(integer(&settings.fee))),
                Input::Legacy(Ok(integer(&settings.ttl))),
                Input::Legacy(Ok(Value::Number(
                    settings
                        .interval
                        .as_millis()
                        .to_string()
                        .parse()
                        .expect("duration"),
                ))),
            ],
        };
        if let Some(policy) = &settings.policy {
            for (i, input) in policy.input.iter().enumerate() {
                if input.captured() {
                    fixed.input[i] = input.clone();
                }
            }
        }
        fixed
    }
    fn integer(&self, index: usize) -> Result<Unsigned, Error> {
        self.input[index].integer()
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
                    .legacy()
                    .map_err(|e| CacheError::Publication(PublishError::Resolution(e)))?;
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
// aemon_mon_gen_stats reads only the public filter at init. With no
// account (including an empty value), no transaction origin can match.
pub(crate) fn statistics_account(
    resolved: &Resolved<'_>,
) -> Result<Option<AccountPublicKey>, Error> {
    let bytes = Input::select(resolved, Field::Public)
        .key(ApiType::AccountPubkey, "monitoring_publisher_pubkey")?;
    Ok(bytes.try_into().ok().map(AccountPublicKey))
}

// Replacement publishers consult the active autostart setting without
// evaluating unrelated amounts, fees or timers.
fn publisher_autostart(resolved: &Resolved<'_>) -> Result<bool, Error> {
    Input::select(resolved, Field::Autostart).boolean("monitoring_publisher_autostart")
}

// Native init reads only the signing setting and the autostart flag.
// A later Rust pair check can reject an enabled Start without failing init.
pub(crate) enum Autostart {
    Disabled,
    Enabled,
    RejectedIdentity(Error),
}

// Publisher identity is captured once for a dispatched job.
pub(crate) struct PublisherIdentity {
    pub public_key: AccountPublicKey,
    pub secret: Option<Arc<Ed25519SecretKey>>,
}
impl PublisherIdentity {
    // aemon_config:autostart/0 reads the signing setting first. A missing
    // or decoded-empty value suppresses even an unusable application flag.
    pub(crate) fn autostart(resolved: &Resolved<'_>) -> Result<Autostart, Error> {
        let bytes = Self::private_bytes(resolved)?;
        if bytes.is_empty() || !publisher_autostart(resolved)? {
            return Ok(Autostart::Disabled);
        }
        // Keep pair validation local to an enabled publisher. A disabled
        // observer may have received only the public half of a live update.
        Ok(
            match Self::public_key(resolved).and_then(|key| Self::from_bytes(key, &bytes)) {
                Ok(_) => Autostart::Enabled,
                Err(error) => Autostart::RejectedIdentity(error),
            },
        )
    }
    pub(crate) fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        Self::with_public(resolved, Self::public_key(resolved)?)
    }
    fn public_key(resolved: &Resolved<'_>) -> Result<AccountPublicKey, Error> {
        Ok(AccountPublicKey(
            Input::select(resolved, Field::Public)
                .key(ApiType::AccountPubkey, "monitoring_publisher_pubkey")?
                .try_into()
                .map_err(|_| Error::Field("monitoring_publisher_pubkey"))?,
        ))
    }
    fn private_bytes(resolved: &Resolved<'_>) -> Result<Zeroizing<Vec<u8>>, Error> {
        Input::select(resolved, Field::Private)
            .key(ApiType::Signature, "monitoring_publisher_privkey")
            .map(Zeroizing::new)
    }
    fn with_public(resolved: &Resolved<'_>, public_key: AccountPublicKey) -> Result<Self, Error> {
        Self::from_bytes(public_key, &Self::private_bytes(resolved)?)
    }
    fn from_bytes(public_key: AccountPublicKey, bytes: &[u8]) -> Result<Self, Error> {
        let secret = if bytes.is_empty() {
            None
        } else {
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
        let selected_public = Input::select(resolved, Field::Public);
        let public = selected_public.key(ApiType::AccountPubkey, "monitoring_publisher_pubkey")?;
        // Native active/0 tests decoded bytes, including a nonempty encoding
        // whose payload is empty, before reading active.
        if public.is_empty() {
            return Ok(None);
        }
        let public_key = |bytes: &[u8]| -> Result<AccountPublicKey, Error> {
            Ok(AccountPublicKey(bytes.try_into().map_err(|_| {
                Error::Field("monitoring_publisher_pubkey")
            })?))
        };
        // Preserve the legacy eager size check. A captured native getter can
        // return non-account bytes while inactive; only the active service
        // needs the AccountPublicKey adapter.
        let legacy_public = if selected_public.captured() {
            None
        } else {
            Some(public_key(&public)?)
        };
        if !Input::select(resolved, Field::Active).boolean("monitoring_active")? {
            return Ok(None);
        }
        let public_key = match legacy_public {
            Some(key) => key,
            None => public_key(&public)?,
        };
        let PublisherIdentity { secret, .. } =
            PublisherIdentity::with_public(resolved, public_key)?;
        let autostart = secret.is_some() && publisher_autostart(resolved)?;
        let policy = Policy::resolve(resolved);
        // Keep the established eager JSON/embedding domain, but native captured
        // numeric getters are not consumed by activation. No captured field is
        // expanded, defaulted after error, or range-checked here.
        let interval = if policy.input[3].captured() {
            Duration::from_millis(10_000)
        } else {
            policy.interval()?
        };
        let amount = if policy.input[0].captured() {
            20_000.into()
        } else {
            policy.amount()?
        };
        let fee = if policy.input[1].captured() {
            0.into()
        } else {
            policy.fee()?
        };
        let ttl = if policy.input[2].captured() {
            10.into()
        } else {
            policy.ttl()?
        };
        Ok(Some(Self {
            public_key,
            secret,
            autostart,
            amount,
            fee,
            ttl,
            interval,
            policy: Some(policy),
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
    fn monitoring_activation_matrix_matches_native_supervisor_and_publisher_gates() {
        // None is absent. Some(false) configures an empty identity or a false flag.
        let choices = [None, Some(false), Some(true)];
        let mut layers = Vec::new();
        for public in choices {
            for private in choices {
                for active in choices {
                    for autostart in choices {
                        layers.push([public, private, active, autostart]);
                    }
                }
            }
        }
        let present = [json!(public()), json!(private()), json!(true), json!(true)];
        let disabled = [json!(""), json!(""), json!(false), json!(false)];
        let value = |index: usize, enabled: bool| {
            if enabled {
                present[index].clone()
            } else {
                disabled[index].clone()
            }
        };
        let mut applications = Vec::new();
        for &layer in &layers {
            let mut app = context();
            for (i, key) in [
                "publisher_pubkey",
                "publisher_privkey",
                "active",
                "publisher_autostart",
            ]
            .into_iter()
            .enumerate()
            {
                if let Some(enabled) = layer[i] {
                    app.set("aemon".into(), key.into(), value(i, enabled))
                        .unwrap();
                }
            }
            applications.push((layer, app));
        }

        let mut counts = [0usize; 4];
        for user in layers {
            let mut file = json!({"monitoring":{"publisher":{}}});
            for (i, key) in ["pubkey", "privkey", "active", "autostart"]
                .into_iter()
                .enumerate()
            {
                if let Some(enabled) = user[i] {
                    let monitoring = &mut file["monitoring"];
                    let parent = if key == "active" {
                        monitoring
                    } else {
                        &mut monitoring["publisher"]
                    };
                    parent[key] = value(i, enabled);
                }
            }
            let config = Configuration::from_value(file);
            // Only the application environment permits a literal empty public key.
            if user[0] == Some(false) {
                assert!(config.is_err());
                continue;
            }
            let config = config.unwrap();
            for (app, context) in &applications {
                let selected = |i: usize| user[i].or(app[i]).unwrap_or(false);
                // The supervisor selects its children before publisher init can queue start.
                let expected = (selected(0) && selected(2)).then(|| {
                    let private = selected(1);
                    (private, private && selected(3))
                });
                let actual = Settings::resolve(&config.resolve(context).unwrap())
                    .unwrap()
                    .map(|settings| (settings.secret.is_some(), settings.autostart));
                assert_eq!(actual, expected, "user={user:?}, application={app:?}");
                counts[match actual {
                    None => 0,
                    Some((false, false)) => 1,
                    Some((true, false)) => 2,
                    Some((true, true)) => 3,
                    Some((false, true)) => panic!("missing publisher identity"),
                }] += 1;
            }
        }
        // Inactive, public only, publisher idle, publisher autostart.
        assert_eq!(counts, [3078, 720, 320, 256]);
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
