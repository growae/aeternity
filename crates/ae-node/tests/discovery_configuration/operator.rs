use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Input(PathBuf);
impl Input {
    fn new(body: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-peer-pool-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let input = Self(path);
        input.write(body);
        input
    }
    fn write(&self, body: &str) {
        std::fs::write(
            self.0.join("pool.config"),
            format!("[{{aecore,[{body}]}}]."),
        )
        .unwrap();
    }
    fn capture(&self) -> Snapshot {
        Snapshot::capture(&["pool.config".into()], &self.0, &self.0, &BTreeMap::new()).unwrap()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn resolve(snapshot: &Snapshot, user: Value, embedding: Value) -> Result<Discovery, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    for (key, value) in embedding.as_object().unwrap() {
        ctx.set("aecore".into(), key.clone(), value.clone())
            .unwrap();
    }
    Discovery::resolve(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}
fn pool(body: &str, user: Value) -> Result<Discovery, Error> {
    resolve(&Input::new(body).capture(), user, json!({}))
}
fn all_user_defaults() -> Value {
    json!({"sync":{"peer_pool":{"select_verified_peer_probability":0.5,"max_update_lapse":60000,"standby_times":[10,20],"max_rejections":3}}})
}

#[test]
fn captured_pool_matches_existing_native_constructor_projection() {
    let native: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_discovery_runtime_config.json"
    ))
    .unwrap();
    let schema: Value = serde_json::from_str(include_str!(
        "../fixtures/erlang_discovery_runtime_schema.json"
    ))
    .unwrap();
    fn term(value: &Value) -> String {
        match value {
            Value::Number(_) | Value::Bool(_) => value.to_string(),
            Value::Array(values) => format!(
                "[{}]",
                values.iter().map(term).collect::<Vec<_>>().join(",")
            ),
            _ => panic!("finite original fixture value expected"),
        }
    }
    let input = Input::new("{peer_pool,[]}");
    let (mut matched, mut rejected) = (0, 0);
    for (case, validation) in native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .zip(schema["cases"].as_array().unwrap())
    {
        assert_eq!(case["name"], validation["name"]);
        if validation["schema_result"]["status"] == "error" {
            assert!(Configuration::from_value(case["user"].clone()).is_err());
            rejected += 1;
            continue;
        }
        let mut embedding = case["application"].clone();
        let options = embedding.as_object_mut().unwrap().remove("peer_pool");
        let options = match options {
            Some(Value::Object(values)) => values
                .into_iter()
                .map(|(key, value)| format!("{{{key},{}}}", term(&value)))
                .collect::<Vec<_>>(),
            Some(Value::Array(values)) => values
                .iter()
                .map(|pair| format!("{{{},{}}}", pair[0].as_str().unwrap(), term(&pair[1])))
                .collect(),
            None => Vec::new(),
            _ => panic!("fixture options expected"),
        };
        input.write(&format!("{{peer_pool,[{}]}}", options.join(",")));
        // Only peer_pool is moved to captured terms here. The unrelated gossip
        // and depth fixture fields retain their existing embedding route.
        let got = resolve(&input.capture(), case["user"].clone(), embedding).unwrap();
        let p = got.pool();
        assert_eq!(
            json!({"select_verif_prob":p.verified_probability,"max_update_lapse":p.maximum_update_lapse,"standby_times":p.standby_times,"max_rejections":p.maximum_rejections,"verif_group_shard":p.verified_group_shard,"unver_group_shard":p.unverified_group_shard,"unver_source_shard":p.unverified_source_shard/p.unverified_group_shard}),
            case["result"]["effective_pool"],
            "{}",
            case["name"]
        );
        assert_eq!(
            json!({"max_refs":1,"skew":p.eviction_skew,"bucket_count":p.verified_buckets,"bucket_size":p.verified_size}),
            case["result"]["verified_pool"]
        );
        assert_eq!(
            json!({"max_refs":p.maximum_references,"skew":p.eviction_skew,"bucket_count":p.unverified_buckets,"bucket_size":p.unverified_size}),
            case["result"]["unverified_pool"]
        );
        assert_eq!(
            json!(got.maximum_gossip().unwrap()),
            case["result"]["max_gossip"]
        );
        assert_eq!(
            json!(got.gossip_depth().unwrap()),
            case["result"]["gossip_depth"]
        );
        matched += 1;
    }
    assert_eq!((matched, rejected), (37, 3));
}

#[test]
fn captured_pool_keeps_raw_first_match_and_eager_expanded_defaults_distinct() {
    let settings = pool("{prob,0.75},{peer_pool,[{select_verified_peer_probability,{'$value',\"$env(prob)\"}},{select_verif_prob,0.125},{select_verif_prob,0.5},{max_rejections,2},{max_rejections,4}]}", json!({})).unwrap();
    assert_eq!(settings.pool().verified_probability, 0.125);
    assert_eq!(settings.pool().maximum_rejections, 2);
    let settings = pool("{peer_pool,[{max_rejections},{max_rejections,9},{verif_bcount},{verif_bcount,1},{<<\"unver_bsize\">>,1}]}",all_user_defaults()).unwrap();
    assert_eq!(settings.pool().maximum_rejections, 3);
    assert_eq!(
        settings.pool().verified_buckets,
        ae_p2p::discovery::Config::default().verified_buckets
    );
    assert_eq!(
        settings.pool().unverified_size,
        ae_p2p::discovery::Config::default().unverified_size
    );
    assert!(matches!(
        pool(
            "{peer_pool,[{max_rejections},{max_rejections,9}]}",
            json!({})
        ),
        Err(Error::Resolution(resolution::Error::Lookup))
    ));
    assert!(matches!(
        pool("{peer_pool,[max_rejections]}", json!({})),
        Err(Error::Range("max_rejections"))
    ));
    assert!(matches!(
        pool("{peer_pool,[{max_rejections,2}|tail]}", all_user_defaults()),
        Err(Error::Resolution(resolution::Error::Lookup))
    ));
    assert!(matches!(
        pool("{peer_pool,#{max_rejections=>2}}", all_user_defaults()),
        Err(Error::Resolution(resolution::Error::Lookup))
    ));
    assert!(matches!(
        pool("{peer_pool,[secret|tail]}", all_user_defaults()),
        Err(Error::Unsupported("secret"))
    ));
    let cyclic = "{loop,{'$value',\"$env(loop)\"}},{peer_pool,[{unused,{'$value',\"$env(loop)\"}},{select_verif_prob,0.25},{max_rejections,2}]}";
    assert!(matches!(pool(cyclic, json!({})), Err(Error::Resolution(_))));
    let settings = pool(cyclic, all_user_defaults()).unwrap();
    assert_eq!(settings.pool().verified_probability, 0.25);
    assert_eq!(settings.pool().maximum_rejections, 2);
    // A later eager default failure is observed before strict conversion of an
    // earlier raw numeric value. This is not a new native exception fixture.
    assert!(matches!(
        pool(
            "{peer_pool,[{select_verif_prob,not_numeric},{max_rejections}]}",
            json!({})
        ),
        Err(Error::Resolution(resolution::Error::Lookup))
    ));
    assert!(matches!(
        pool(
            "{x,3},{peer_pool,[{max_rejections,{'$value',\"$env(x)\"}}]}",
            json!({})
        ),
        Err(Error::Range("max_rejections"))
    ));
    assert!(matches!(
        pool(
            "{x,4},{peer_pool,[{verif_bsize,{'$value',\"$env(x)\"}}]}",
            json!({})
        ),
        Err(Error::Range("verif_bsize"))
    ));
}

#[test]
fn captured_pool_snapshot_embedding_and_atomic_resource_bounds_are_preserved() {
    let input = Input::new("{peer_pool,[{verif_bsize,4},{max_rejections,2}]}");
    let captured = input.capture();
    assert!(!captured.retained_only().contains(&("aecore", "peer_pool")));
    input.write("{peer_pool,[{verif_bsize,7},{max_rejections,6}]}");
    let old = resolve(&captured, json!({}), json!({})).unwrap();
    let new = resolve(&input.capture(), json!({}), json!({})).unwrap();
    assert_eq!(
        (old.pool().verified_size, old.pool().maximum_rejections),
        (4, 2)
    );
    assert_eq!(
        (new.pool().verified_size, new.pool().maximum_rejections),
        (7, 6)
    );
    let explicit = resolve(
        &captured,
        json!({}),
        json!({"peer_pool":{"verif_bsize":3,"max_rejections":5}}),
    )
    .unwrap();
    assert_eq!(
        (
            explicit.pool().verified_size,
            explicit.pool().maximum_rejections
        ),
        (3, 5)
    );
    let mut config = ae_sync::runtime::connection::Config::default();
    config.network.registry.policy.pool.verified_buckets = 3;
    config.network.registry.policy.pool.maximum_host_bytes = 73;
    config.importer.jobs = 3;
    old.apply(&mut config).unwrap();
    assert_eq!(config.network.registry.policy.pool.verified_size, 4);
    assert_eq!(config.network.registry.policy.pool.verified_buckets, 3);
    assert_eq!(config.network.registry.policy.pool.maximum_host_bytes, 73);
    assert_eq!(config.importer.jobs, 3);
    config.propagation.peer_limit = 0;
    let before = config.network.registry.policy.pool.clone();
    assert_eq!(
        new.apply(&mut config),
        Err(Error::Range("max_gossip capacity"))
    );
    assert_eq!(config.network.registry.policy.pool, before);
    for option in [
        "{verif_bcount,65537}",
        "{unver_max_refs,33}",
        "{max_rejections,0}",
        "{max_update_lapse,18446744073709551616}",
        "{max_rejections,2.0}",
        "{standby_times,[]}",
        "{eviction_skew,0}",
    ] {
        assert!(matches!(
            pool(&format!("{{peer_pool,[{option}]}}"), json!({})),
            Err(Error::Range(_))
        ));
    }
    for (key, value) in [
        ("secret", "<<1>>"),
        ("seed", "{1,2,3}"),
        ("disable_strong_random", "true"),
    ] {
        assert!(matches!(
            pool(&format!("{{peer_pool,[{{{key},{value}}}]}}"), json!({})),
            Err(Error::Unsupported(_))
        ));
    }
    let oversized = format!(
        "{{peer_pool,[{{standby_times,[{}]}}]}}",
        vec!["1"; 1025].join(",")
    );
    assert!(matches!(
        pool(&oversized, json!({})),
        Err(Error::Range("standby_times"))
    ));
}

#[test]
fn captured_pool_values_drive_owned_standby_and_removal() {
    use ae_p2p::discovery::{Effect, Peer, Pool, Selection, Target};
    use ae_types::PeerPublicKey;
    let settings = pool(
        "{peer_pool,[{max_rejections,1},{standby_times,[10]}]}",
        json!({}),
    )
    .unwrap();
    let peer = Peer {
        id: PeerPublicKey([7; 32]),
        address: std::net::Ipv4Addr::LOCALHOST,
        source: std::net::Ipv4Addr::LOCALHOST,
        host: b"127.0.0.1".to_vec(),
        port: 3015,
        trusted: false,
    };
    let mut pool = Pool::with_seed(settings.pool().clone(), b"test secret", [3; 32]).unwrap();
    pool.update(0, peer.clone()).unwrap();
    assert_eq!(
        pool.random_select(0, Target::Both, |_| true).unwrap(),
        Selection::Selected(peer.clone())
    );
    pool.reject(0, peer.id).unwrap();
    assert_eq!(
        pool.random_select(9, Target::Both, |_| true).unwrap(),
        Selection::Wait(1)
    );
    assert_eq!(
        pool.random_select(10, Target::Both, |_| true).unwrap(),
        Selection::Selected(peer.clone())
    );
    assert!(
        pool.reject(10, peer.id)
            .unwrap()
            .effects
            .contains(&Effect::Delete(peer.clone()))
    );
    assert!(pool.find(peer.id).is_none());
}
