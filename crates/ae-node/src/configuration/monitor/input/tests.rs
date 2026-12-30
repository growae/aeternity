use super::*;
use crate::configuration::resolution::Directories;
use crate::configuration::{
    Configuration,
    application_input::Snapshot,
    monitor::{Policy, Settings},
};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering},
};

fn context(body: &str) -> (Context, Snapshot) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "ae-monitor-input-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("monitor.config"), body).unwrap();
    let snapshot =
        Snapshot::capture(&["monitor.config".into()], &path, &path, &BTreeMap::new()).unwrap();
    let mut context = Context::new(Directories {
        home: path.to_str().unwrap().into(),
        data: path.to_str().unwrap().into(),
        log: path.to_str().unwrap().into(),
    })
    .unwrap();
    snapshot.apply(&mut context).unwrap();
    // All subsequent reads must work from the owned snapshot.
    std::fs::remove_file(path.join("monitor.config")).unwrap();
    std::fs::remove_dir(path).unwrap();
    (context, snapshot)
}
fn selected(context: &Context, field: Field) -> Input {
    Input::select(&Configuration::empty().resolve(context).unwrap(), field)
}
fn public() -> String {
    api::encode(
        ApiType::AccountPubkey,
        &ae_crypto::Ed25519SecretKey::from_seed(&[19; 32])
            .public_key()
            .0,
    )
}
fn private() -> String {
    let mut bytes = vec![19; 32];
    bytes.extend(
        ae_crypto::Ed25519SecretKey::from_seed(&[19; 32])
            .public_key()
            .0,
    );
    api::encode(ApiType::Signature, &bytes)
}
fn active(extra: &str, signing: bool) -> Context {
    context(&format!("[{{aemon,[{{publisher_pubkey,<<\"{}\">>}},{{publisher_privkey,<<\"{}\">>}},{{active,true}},{{publisher_autostart,false}}{}]}}].", public(), if signing { private() } else { String::new() }, extra)).0
}
fn settings(ctx: &Context) -> Result<Option<Settings>, Error> {
    Settings::resolve(&Configuration::empty().resolve(ctx).unwrap())
}
#[test]
fn captured_monitor_all_eight_fields_preserve_precedence_and_consumed_classification() {
    for field in [
        Field::Public,
        Field::Private,
        Field::Active,
        Field::Autostart,
        Field::Amount,
        Field::Fee,
        Field::Ttl,
        Field::Interval,
    ] {
        let (mut ctx, snapshot) = context(&format!(
            "[{{aemon,[{{{},captured}},{{unrelated,retained}}]}}].",
            field.key()
        ));
        assert_eq!(
            selected(&ctx, field).term().unwrap(),
            Term::Atom("captured".into())
        );
        assert!(!snapshot.retained_only().contains(&("aemon", field.key())));
        assert!(snapshot.retained_only().contains(&("aemon", "unrelated")));
        ctx.set("aemon".into(), field.key().into(), json!("explicit"))
            .unwrap();
        assert_eq!(selected(&ctx, field).legacy().unwrap(), &json!("explicit"));
        let mut value = json!({});
        let mut leaf = &mut value;
        for key in field.path() {
            leaf = &mut leaf[*key];
        }
        let user = match field {
            Field::Public => json!(public()),
            Field::Private => json!(private()),
            Field::Active | Field::Autostart => json!(true),
            _ => json!(99),
        };
        *leaf = user.clone();
        let cfg = Configuration::from_value(value).unwrap();
        assert_eq!(
            Input::select(&cfg.resolve(&ctx).unwrap(), field)
                .legacy()
                .unwrap(),
            &user
        );
        let (empty, _) = context(r#"[]."#);
        assert_eq!(selected(&empty, field).legacy().unwrap(), &field.default());
    }
}
#[test]
fn captured_monitor_empty_keys_keep_native_read_order() {
    let (empty, _) = context(
        r#"[{aemon,[{publisher_pubkey,<<>>},{active,not_boolean},{publisher_privkey,not_binary}]}]."#,
    );
    assert!(settings(&empty).unwrap().is_none());
    let (invalid, _) = context(r#"[{aemon,[{publisher_pubkey,<<"bad">>},{active,false}]}]."#);
    assert!(matches!(
        settings(&invalid),
        Err(Error::Field("monitoring_publisher_pubkey"))
    ));
    let (inactive, _) = context(&format!(
        "[{{aemon,[{{publisher_pubkey,<<\"{}\">>}},{{active,false}},{{publisher_privkey,not_binary}}]}}].",
        public()
    ));
    assert!(settings(&inactive).unwrap().is_none());
    let (public_only, _) = context(&format!(
        "[{{aemon,[{{publisher_pubkey,<<\"{}\">>}},{{active,true}},{{publisher_privkey,<<>>}},{{publisher_autostart,not_boolean}}]}}].",
        public()
    ));
    let value = settings(&public_only).unwrap().unwrap();
    assert!(!value.autostart && value.secret.is_none());
}
#[test]
fn captured_monitor_native_key_bytes_ignore_tag_but_legacy_keeps_tag_checks() {
    let bytes = ae_crypto::Ed25519SecretKey::from_seed(&[19; 32])
        .public_key()
        .0;
    let alternative = api::encode(ApiType::ContractPubkey, &bytes);
    let (mut ctx, _) = context(&format!(
        "[{{aemon,[{{publisher_pubkey,<<\"{}\">>}}]}}].",
        alternative
    ));
    assert_eq!(
        selected(&ctx, Field::Public)
            .key(ApiType::AccountPubkey, "key")
            .unwrap(),
        bytes
    );
    ctx.set(
        "aemon".into(),
        "publisher_pubkey".into(),
        json!(alternative),
    )
    .unwrap();
    assert_eq!(
        selected(&ctx, Field::Public).key(ApiType::AccountPubkey, "key"),
        Err(Error::Field("key"))
    );
    for raw in ["[]", "<<255>>", "<<1:1>>", "not_binary"] {
        let (ctx, _) = context(&format!("[{{aemon,[{{publisher_pubkey,{raw}}}]}}]."));
        assert_eq!(
            selected(&ctx, Field::Public).key(ApiType::AccountPubkey, "key"),
            Err(Error::Field("key"))
        );
    }
    let empty = api::encode(ApiType::Bytearray, &[]);
    let (ctx, _) = context(&format!(
        "[{{aemon,[{{publisher_pubkey,<<\"{}\">>}},{{active,not_boolean}}]}}].",
        empty
    ));
    assert!(settings(&ctx).unwrap().is_none());
    let arbitrary = api::encode(ApiType::Bytearray, &[1]);
    let (ctx, _) = context(&format!(
        r#"[{{aemon,[{{publisher_pubkey,<<"{}">>}},{{active,false}}]}}]."#,
        arbitrary
    ));
    assert!(settings(&ctx).unwrap().is_none());
}
#[test]
fn captured_monitor_numeric_fields_are_lazy_at_activation_and_fixed_runtime_reads() {
    for signing in [false, true] {
        let ctx = active(
            r#", {publisher_spend_amount,unused}, {publisher_fee,1.0}, {publisher_spend_ttl,<<"10">>}, {publisher_interval,unused}"#,
            signing,
        );
        let value = settings(&ctx).unwrap().unwrap();
        assert!(!value.autostart);
        let policy = Policy::fixed(&value);
        assert!(policy.amount().is_err());
        assert!(policy.fee().is_err());
        assert!(policy.ttl().is_err());
        assert!(policy.interval().is_err());
        assert!(format!("{policy:?}").contains("CapturedInput { .. }"));
        assert!(!format!("{policy:?}").contains("unused"));
    }
    let mut ctx = active(", {publisher_interval,unused}", true);
    ctx.set(
        "aemon".into(),
        "publisher_interval".into(),
        json!("legacy_bad"),
    )
    .unwrap();
    assert!(matches!(
        settings(&ctx),
        Err(Error::Field("monitoring_publisher_integer"))
    ));
}
#[test]
fn captured_monitor_numeric_getters_keep_raw_terms_and_bounded_integer_adapter() {
    let (ctx, _) = context(
        r#"[{aemon,[{publisher_spend_amount,18446744073709551617},{publisher_fee,-1},{publisher_spend_ttl,1.0},{publisher_interval,<<"1">>}]}]."#,
    );
    assert_eq!(
        selected(&ctx, Field::Amount).integer().unwrap(),
        Unsigned::from_decimal("18446744073709551617").unwrap()
    );
    assert_eq!(
        selected(&ctx, Field::Fee).term().unwrap(),
        Term::Integer((-1).into())
    );
    assert!(selected(&ctx, Field::Fee).integer().is_err());
    assert!(matches!(
        selected(&ctx, Field::Ttl).term(),
        Ok(Term::Float(_))
    ));
    assert!(selected(&ctx, Field::Ttl).integer().is_err());
    assert!(selected(&ctx, Field::Interval).integer().is_err());
}
#[test]
fn captured_monitor_setup_expands_selected_application_and_keeps_raw_identity() {
    let (a, _) = context(
        r#"[{aemon,[{amount,37},{publisher_spend_amount,{'$value',"$env(amount)"}},{publisher_interval,{'$value',"$env(publisher_interval)"}}]}]."#,
    );
    let (b, _) = context(r#"[{aemon,[{publisher_spend_amount,37}]}]."#);
    let x = selected(&a, Field::Amount);
    let y = selected(&b, Field::Amount);
    assert_eq!(x.integer().unwrap(), 37.into());
    assert_eq!(y.integer().unwrap(), 37.into());
    assert_ne!(x, y);
    let (c, _) =
        context(r#"[{aemon,[{amount,38},{publisher_spend_amount,{'$value',"$env(amount)"}}]}]."#);
    assert_ne!(x, selected(&c, Field::Amount));
    assert!(selected(&a, Field::Interval).integer().is_err());
    let (known, _) =
        context(r#"[{aemon,[{publisher_spend_amount,{'$value',"$env(publisher_fee)"}}]}]."#);
    assert_eq!(
        selected(&known, Field::Amount).term().unwrap(),
        Term::Atom("undefined".into())
    );
}
#[test]
fn captured_monitor_file_merge_keeps_live_overrides_and_refuses_origin_erasure() {
    let (before, _) =
        context(r#"[{aemon,[{publisher_spend_amount,20},{publisher_spend_ttl,10}]}]."#);
    let (after, _) =
        context(r#"[{aemon,[{publisher_spend_amount,20},{publisher_spend_ttl,11}]}]."#);
    let empty = Configuration::empty();
    let live =
        Configuration::from_value(json!({"monitoring":{"publisher":{"amount":21}}})).unwrap();
    let policy = Policy::file_changes(
        &Policy::resolve(&empty.resolve(&before).unwrap()),
        &Policy::resolve(&empty.resolve(&after).unwrap()),
        &Policy::resolve(&live.resolve(&before).unwrap()),
    );
    assert_eq!(policy.amount().unwrap(), 21.into());
    assert_eq!(policy.ttl().unwrap(), 11.into());
    let reflected = policy.reflect(empty.clone(), &after).unwrap();
    assert_eq!(
        reflected.user_map()["monitoring"]["publisher"],
        json!({"amount":21})
    );
    assert_eq!(Policy::resolve(&reflected.resolve(&after).unwrap()), policy);
    assert!(policy.reflect(empty, &before).is_err());
}

#[test]
fn captured_monitor_private_getter_keeps_bytes_and_service_pair_checks() {
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[19; 32]);
    let mut bytes = vec![19; 32];
    bytes.extend(key.public_key().0);
    let alternative = api::encode(ApiType::Bytearray, &bytes);
    let (ctx, _) = context(&format!(
        r#"[{{aemon,[{{publisher_pubkey,<<"{}">>}},{{publisher_privkey,<<"{}">>}},{{active,true}},{{publisher_autostart,true}}]}}]."#,
        public(),
        alternative
    ));
    assert_eq!(
        selected(&ctx, Field::Private)
            .key(ApiType::Signature, "private")
            .unwrap(),
        bytes
    );
    let value = settings(&ctx).unwrap().unwrap();
    assert!(value.autostart && value.secret.is_some());
    let mismatched = api::encode(ApiType::Bytearray, &[0; 64]);
    let (ctx, _) = context(&format!(
        r#"[{{aemon,[{{publisher_pubkey,<<"{}">>}},{{publisher_privkey,<<"{}">>}},{{active,true}}]}}]."#,
        public(),
        mismatched
    ));
    assert!(matches!(
        settings(&ctx),
        Err(Error::Field("monitoring_publisher_key_pair"))
    ));
    let empty = api::encode(ApiType::Bytearray, &[]);
    let (ctx, _) = context(&format!(
        r#"[{{aemon,[{{publisher_pubkey,<<"{}">>}},{{publisher_privkey,<<"{}">>}},{{active,true}},{{publisher_autostart,unused}}]}}]."#,
        public(),
        empty
    ));
    let value = settings(&ctx).unwrap().unwrap();
    assert!(!value.autostart && value.secret.is_none());
    let mut ctx = active("", true);
    ctx.set("aemon".into(), "publisher_pubkey".into(), Value::Null)
        .unwrap();
    assert!(matches!(
        settings(&ctx),
        Err(Error::Field("monitoring_publisher_pubkey"))
    ));
}

#[test]
fn monitor_and_publisher_flags_have_independent_snapshot_precedence() {
    // Compare input selection before either service decides whether to start.
    fn flags(raw: &Configuration, context: &Context) -> (bool, bool) {
        let resolved = raw.resolve(context).unwrap();
        let read = |field: Field| {
            Input::select(&resolved, field)
                .boolean(field.key())
                .unwrap()
        };
        (read(Field::Active), read(Field::Autostart))
    }

    let empty = Configuration::empty();
    let (defaults, _) = context("[{aemon,[]}].");
    let (captured, _) = context("[{aemon,[{active,true},{publisher_autostart,true}]}].");
    assert_eq!(flags(&empty, &defaults), (false, false));
    assert_eq!(flags(&empty, &captured), (true, true));

    for (value, expected) in [
        (json!({"active":false}), (false, true)),
        (json!({"publisher":{"autostart":false}}), (true, false)),
        (
            json!({"active":false,"publisher":{"autostart":false}}),
            (false, false),
        ),
    ] {
        let config = Configuration::from_value(json!({"monitoring":value})).unwrap();
        assert_eq!(flags(&config, &captured), expected);
        let effective = config
            .with_environment(&BTreeMap::from([
                ("AE__MONITORING__ACTIVE".into(), "true".into()),
                (
                    "AE__MONITORING__PUBLISHER__AUTOSTART".into(),
                    "false".into(),
                ),
            ]))
            .unwrap();
        assert_eq!(flags(&effective, &captured), (true, false));
        assert_eq!(flags(&config, &captured), expected);
    }
    assert_eq!(flags(&empty, &captured), (true, true));
}

#[cfg(feature = "test-support")]
fn live_autostart(input: &str) -> Result<bool, crate::configuration::updates::CacheError> {
    let (ctx, _) = context(&format!("[{{aemon,[{input}]}}]."));
    let db = ae_storage::Database::open_in_memory(
        ae_chain::repository::Identity::new(
            &ae_protocol::NetworkProfile::mainnet(),
            ae_types::Hash256::ZERO,
            ae_types::Hash256::ZERO,
        ),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let parent = ae_sync::resilience::Parent::new(Arc::new(db), Default::default()).unwrap();
    let cache = crate::configuration::updates::Owner::new(
        Configuration::empty(),
        Arc::new(ctx),
        parent.source(),
    )
    .unwrap();
    cache.client().monitoring_publisher_autostart()
}

#[cfg(feature = "test-support")]
#[test]
fn live_autostart_skips_unusable_flag_without_a_signing_setting() {
    let empty = api::encode(ApiType::Bytearray, &[]);
    for setting in [
        String::new(),
        ",{publisher_privkey,<<>>}".into(),
        format!(",{{publisher_privkey,<<\"{empty}\">>}}"),
    ] {
        let input = format!(
            "{{active,true}},{{publisher_pubkey,<<\"{}\">>}},{{publisher_autostart,unused}}{setting}",
            public()
        );
        assert_eq!(live_autostart(&input), Ok(false));
    }
}

#[cfg(feature = "test-support")]
#[test]
fn live_autostart_reads_the_signing_setting_before_a_disabled_flag() {
    use crate::configuration::updates::{CacheError, PublishError};

    assert_eq!(
        live_autostart("{publisher_privkey,not_binary},{publisher_autostart,false}"),
        Err(CacheError::Publication(PublishError::Resolution(
            Error::Field("monitoring_publisher_privkey")
        )))
    );
}

#[cfg(feature = "test-support")]
#[test]
fn live_autostart_checks_the_selected_flag_and_only_validates_an_enabled_pair() {
    use crate::configuration::updates::{CacheError, PublishError};
    let check = |account: String, flag: &str| {
        live_autostart(&format!(
            "{{publisher_pubkey,<<\"{account}\">>}},{{publisher_privkey,<<\"{}\">>}},{{publisher_autostart,{flag}}}",
            private()
        ))
    };
    let error = |key| {
        Err(CacheError::Publication(PublishError::Resolution(
            Error::Field(key),
        )))
    };
    assert_eq!(check(public(), "true"), Ok(true));
    assert_eq!(
        check(public(), "unused"),
        error("monitoring_publisher_autostart")
    );
    let other = api::encode(ApiType::AccountPubkey, &[0; 32]);
    assert_eq!(check(other.clone(), "false"), Ok(false));
    assert_eq!(check(other, "true"), error("monitoring_publisher_key_pair"));
}
