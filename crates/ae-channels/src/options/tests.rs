use super::*;
use serde_json::Value as J;

fn term(v: &J) -> Value {
    if let Some(a) = v["atom"].as_str() {
        Value::atom(a)
    } else if let Some(n) = v["integer"].as_str() {
        Value::Integer(n.parse().unwrap())
    } else if let Some(b) = v["binary"].as_str() {
        Value::Binary(hex::decode(b).unwrap())
    } else if let Some(a) = v["list"].as_array() {
        Value::List(a.iter().map(term).collect())
    } else if let Some(a) = v["tuple"].as_array() {
        Value::Tuple(a.iter().map(term).collect())
    } else if let Some(m) = v["map"].as_array() {
        Value::Map(m.iter().map(|p| (term(&p[0]), term(&p[1]))).collect())
    } else {
        panic!("unknown native term: {v}")
    }
}
fn native() -> J {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_cached_options.json"
    ))
    .unwrap()
}

#[test]
fn original_cache_whitelist_handler_expansion_and_recovery_defaults_match() {
    let native = native();
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 108);
    for row in cases {
        let input = map(&term(&row["input"])).unwrap();
        let cached = Cached::from_terms(&input).unwrap();
        assert_eq!(term_map(&cached.terms().unwrap()), term(&row["cached"]));
        assert!(
            !cached
                .terms()
                .unwrap()
                .contains_key("minimum_depth_strategy")
        );
        let encoded = cached.encode().unwrap();
        assert!(encoded.keys().all(|k| CACHED_KEYS.contains(&k.as_str())));
        assert_eq!(Cached::from_cache(&encoded).unwrap(), cached);
        for (key, raw) in &encoded {
            if [
                "role",
                "initiator",
                "responder",
                "connection",
                "minimum_depth",
                "lock_period",
            ]
            .contains(&key.as_str())
            {
                assert_eq!(Value::decode(raw).unwrap(), cached.terms().unwrap()[key]);
            }
        }
        assert_eq!(
            term_map(&expand_cached(&map(&term(&row["expanded_input"])).unwrap()).unwrap()),
            term(&row["expanded"])
        );
        let handler = cached.handler().unwrap();
        let actual = Map::from([
            (
                "role".into(),
                Value::atom(if handler.role == noise::Role::Initiator {
                    "initiator"
                } else {
                    "responder"
                }),
            ),
            (
                "host".into(),
                handler.host.unwrap_or_else(|| Value::atom("undefined")),
            ),
            ("port".into(), handler.port),
        ]);
        assert_eq!(term_map(&actual), term(&row["handler"]));
        let mut depth = Map::new();
        if let Some(value) = cached.restored_depth() {
            depth.insert("minimum_depth".into(), integer(&value.value));
            depth.insert(
                "minimum_depth_strategy".into(),
                Value::atom(match value.strategy {
                    opening::Strategy::Plain => "plain",
                    opening::Strategy::TxFee => "txfee",
                }),
            );
        }
        assert_eq!(term_map(&depth), term(&row["restored_depth"]));
    }
}

#[test]
fn original_connection_precedence_preserves_nested_values_and_ignores_top_noise() {
    let native = native();
    for row in native["connections"].as_array().unwrap() {
        let connection = Connection::normalize(
            &map(&term(&row["top"])).unwrap(),
            &map(&term(&row["options"])).unwrap(),
        )
        .unwrap();
        assert_eq!(term_map(&connection.terms()), term(&row["result"]));
    }
    let policy = Cached::from_terms(&map(&term(&native["cases"][0]["input"])).unwrap()).unwrap();
    assert!(policy.account().is_err()); // initiator=any cannot identify a local initiator account
    let mut policy = policy;
    policy.role = noise::Role::Responder;
    assert_eq!(policy.account().unwrap().0, policy.responder);
    policy.connection.port = None;
    assert_eq!(policy.handler(), Err(Error::Missing("port")));
}

#[test]
fn cached_value_codec_bounds_nested_inputs_and_rejects_noncanonical_records() {
    let native = native();
    let value = term(&native["cases"][107]["cached"]);
    let raw = value.encode().unwrap();
    assert_eq!(Value::decode(&raw).unwrap(), value);
    for end in 0..raw.len() {
        assert!(Value::decode(&raw[..end]).is_err());
    }
    let mut extra = raw.clone();
    extra.push(0);
    assert!(Value::decode(&extra).is_err());
    for tag in [0, 1, 2, 3, 4, 5, 255] {
        let mut raw = b"AEO\x01".to_vec();
        raw.extend([tag, 255, 255, 255, 255]);
        assert!(Value::decode(&raw).is_err());
    }
    let mut deep = Value::atom("end");
    for _ in 0..18 {
        deep = Value::List(vec![deep]);
    }
    assert_eq!(deep.encode(), Err(value::Error::Capacity));
    assert_eq!(
        Value::Binary(vec![0; 65536]).encode(),
        Err(value::Error::Capacity)
    );
    let mut duplicate = Value::Map(BTreeMap::from([(Value::atom("a"), Value::integer(1))]))
        .encode()
        .unwrap();
    let pair = duplicate[9..].to_vec();
    duplicate[8] = 2;
    duplicate.extend(pair);
    assert_eq!(Value::decode(&duplicate), Err(value::Error::Malformed));
    let mut redundant = b"AEO\x01".to_vec();
    redundant.extend([1, 0, 0, 0, 2, 0, 1]);
    assert_eq!(Value::decode(&redundant), Err(value::Error::Malformed));
    let cached = Cached::from_terms(&map(&value).unwrap()).unwrap();
    let mut encoded = cached.encode().unwrap();
    encoded.remove("connection");
    assert_eq!(
        Cached::from_cache(&encoded),
        Err(Error::Missing("connection"))
    );
}

#[test]
fn invalid_timeout_terms_survive_local_cache_without_changing_delayed_failure() {
    let value = Value::Map(BTreeMap::from([(
        Value::atom("nested"),
        Value::List(vec![Value::integer(-2), Value::Binary(vec![0, 255])]),
    )]));
    let policy = timers::Policy::normalize(BTreeMap::from([(
        "open".into(),
        timers::Value::InvalidTerm(value),
    )]))
    .unwrap();
    let mut encoded = cache::Options::new();
    policy.write_cache(&mut encoded);
    assert_eq!(timers::Policy::from_cache(&encoded).unwrap(), policy);
    assert_eq!(policy.action("open"), Err(timers::Error::InvalidValue));
    assert!(policy.action("signed").is_ok());
    let legacy =
        timers::Policy::normalize(BTreeMap::from([("open".into(), timers::Value::Invalid)]))
            .unwrap();
    legacy.write_cache(&mut encoded);
    assert_eq!(timers::Policy::from_cache(&encoded).unwrap(), legacy);
}
