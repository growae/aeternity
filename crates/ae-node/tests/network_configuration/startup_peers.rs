use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Input(PathBuf);
impl Input {
    fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-startup-peers-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let input = Self(path);
        input.write("peers.config", text);
        input
    }
    fn write(&self, name: &str, text: &str) {
        std::fs::write(self.0.join(name), text).unwrap();
    }
    fn capture(&self, names: &[&str]) -> Snapshot {
        Snapshot::capture(
            &names.iter().map(|s| (*s).into()).collect::<Vec<_>>(),
            &self.0,
            &self.0,
            &BTreeMap::new(),
        )
        .unwrap()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn resolve(
    snapshot: &Snapshot,
    user: Value,
    network: &[u8],
    extra: &[(&str, Value)],
) -> Result<ae_sync::registry::startup::Configuration, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    for (key, value) in extra {
        ctx.set("aecore".into(), (*key).into(), value.clone())
            .unwrap();
    }
    let config = Configuration::from_value(user).unwrap();
    let policy = Network::resolve_for_network(&config.resolve(&ctx).unwrap(), network)?;
    let mut target = ae_sync::runtime::connection::Config::default();
    policy.apply(&mut target);
    Ok(target.network.startup)
}
fn literal(bytes: &[u8]) -> String {
    format!(
        "<<{}>>",
        bytes
            .iter()
            .map(u8::to_string)
            .collect::<Vec<_>>()
            .join(",")
    )
}
fn literals(rows: &[Vec<u8>]) -> String {
    format!(
        "[{}]",
        rows.iter()
            .map(|b| literal(b))
            .collect::<Vec<_>>()
            .join(",")
    )
}

#[test]
fn captured_peer_lists_select_exact_network_and_preserve_typed_bytes() {
    let input = Input::new(
        r#"[{aecore,[{mainnet_peers,[<<"main">>]},{testnet_peers,["uat"]},{peers,[[99,[117],<<115,116,111,109>>]]},{blocked_peers,[[98|<<108,111,99,107>>]]},{include_default_peers,false}]}]."#,
    );
    let snapshot = input.capture(&["peers.config"]);
    for (network, expected) in [
        (b"ae_mainnet".as_slice(), b"main".as_slice()),
        (b"ae_uat", b"uat"),
        (b"private", b"custom"),
    ] {
        let got = resolve(&snapshot, json!({}), network, &[]).unwrap();
        assert_eq!(got.defaults, Some(vec![expected.to_vec()]));
        assert_eq!(got.blocked_peers, vec![b"block".to_vec()]);
        assert!(got.peers.is_empty());
        // The application term is not an alias for this user/schema setting.
        assert!(got.include_default_peers);
    }
    let configured = format!(
        "aenode://{}@127.0.0.1:3015",
        ae_codec::api::encode(ae_codec::api::ApiType::PeerPubkey, &[79; 32])
    );
    let got = resolve(
        &snapshot,
        json!({"peers":[configured.clone()]}),
        b"private",
        &[],
    )
    .unwrap();
    assert_eq!(got.peers, vec![configured.into_bytes()]);
    assert_eq!(got.defaults, Some(vec![b"custom".to_vec()]));
    input.write("peers.config", r#"[{aecore,[{target,[<<"expanded">>]},{mainnet_peers,{'$value',"$env(target)"}},{testnet_peers,not_a_list},{peers,{'$value',"$env(missing)"}}]}]."#);
    let snapshot = input.capture(&["peers.config"]);
    assert_eq!(
        resolve(&snapshot, json!({}), b"ae_mainnet", &[])
            .unwrap()
            .defaults,
        Some(vec![b"expanded".to_vec()])
    );
    assert!(resolve(&snapshot, json!({}), b"ae_uat", &[]).is_err());
    assert!(resolve(&snapshot, json!({}), b"private", &[]).is_err());
    for network in [b"ae_mainnet".as_slice(), b"ae_uat", b"private"] {
        let got = resolve(
            &snapshot,
            json!({"include_default_peers":false}),
            network,
            &[],
        )
        .unwrap();
        assert!(!got.include_default_peers);
        assert_eq!(got.defaults, None);
    }
}

#[test]
fn captured_peer_layers_keep_missing_packaged_and_explicit_caller_defaults() {
    let input = Input::new("[{aecore,[{unrelated,1}]}].");
    for snapshot in [Snapshot::default(), input.capture(&["peers.config"])] {
        for network in [b"ae_mainnet".as_slice(), b"ae_uat", b"private"] {
            assert_eq!(
                resolve(&snapshot, json!({}), network, &[])
                    .unwrap()
                    .defaults,
                None
            );
        }
    }
    input.write("base.config", r#"[{aecore,[{mainnet_peers,[<<"packaged-main">>]},{testnet_peers,[<<"packaged-uat">>]},{peers,[<<"custom">>]}]}]."#);
    let layered = input.capture(&["base.config", "peers.config"]);
    assert_eq!(
        resolve(&layered, json!({}), b"ae_mainnet", &[])
            .unwrap()
            .defaults,
        Some(vec![b"packaged-main".to_vec()])
    );
    input.write("peers.config", "[{aecore,[{mainnet_peers,[]}]}].");
    let empty = input.capture(&["base.config", "peers.config"]);
    assert_eq!(
        resolve(&empty, json!({}), b"ae_mainnet", &[])
            .unwrap()
            .defaults,
        Some(vec![])
    );
    assert_eq!(
        resolve(&empty, json!({}), b"ae_uat", &[]).unwrap().defaults,
        Some(vec![b"packaged-uat".to_vec()])
    );
    // Existing immutable capture does not observe either file rewrite.
    assert_eq!(
        resolve(&layered, json!({}), b"ae_mainnet", &[])
            .unwrap()
            .defaults,
        Some(vec![b"packaged-main".to_vec()])
    );
    let mut ctx = context();
    empty.apply(&mut ctx).unwrap();
    let config = Configuration::from_value(json!({})).unwrap();
    let policy =
        Network::resolve_for_network(&config.resolve(&ctx).unwrap(), b"ae_mainnet").unwrap();
    let mut target = ae_sync::runtime::connection::Config::default();
    target.network.startup.defaults = Some(vec![b"caller-owned".to_vec()]);
    target.network.startup.addresses.host_bytes = 73;
    policy.apply(&mut target);
    assert_eq!(
        target.network.startup.defaults,
        Some(vec![b"caller-owned".to_vec()])
    );
    assert_eq!(target.network.startup.addresses.host_bytes, 73);
    input.write(
        "peers.config",
        "[{aecore,[{mainnet_peers,bad},{blocked_peers,bad}]}].",
    );
    let snapshot = input.capture(&["peers.config"]);
    let got = resolve(
        &snapshot,
        json!({"blocked_peers":[]}),
        b"ae_mainnet",
        &[("mainnet_peers", json!(["context-main"]))],
    )
    .unwrap();
    assert_eq!(got.defaults, Some(vec![b"context-main".to_vec()]));
    assert!(got.blocked_peers.is_empty());
    let got = resolve(
        &snapshot,
        json!({"include_default_peers":false}),
        b"ae_mainnet",
        &[("blocked_peers", json!([]))],
    )
    .unwrap();
    assert!(got.blocked_peers.is_empty());
    assert_eq!(got.defaults, None);
    // Existing callers with explicit defaults retain the unselected path.
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    let config = Configuration::from_value(json!({"blocked_peers":[]})).unwrap();
    let policy = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
    policy.apply(&mut target);
    assert_eq!(
        target.network.startup.defaults,
        Some(vec![b"caller-owned".to_vec()])
    );
}

#[test]
fn captured_peer_projection_preserves_existing_native_fixture_input_bytes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../ae-sync/tests/fixtures/erlang_peer_startup.json"
    ))
    .unwrap();
    let input = Input::new("[].");
    fn rows(value: &Value) -> Vec<Vec<u8>> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let text = v.as_str().unwrap();
                (0..text.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                    .collect()
            })
            .collect()
    }
    for case in fixture["scenarios"].as_array().unwrap() {
        let network = case["network"].as_str().unwrap().as_bytes();
        let key = match network {
            b"ae_mainnet" => "mainnet_peers",
            b"ae_uat" => "testnet_peers",
            _ => "peers",
        };
        let defaults = rows(&case["defaults"]);
        let blocked = rows(&case["blocked"]);
        input.write(
            "peers.config",
            &format!(
                "[{{aecore,[{{{key},{}}},{{blocked_peers,{}}}]}}].",
                literals(&defaults),
                literals(&blocked)
            ),
        );
        // This compares only the captured address input projection. Existing
        // initializer tests separately compare native outcomes and race repairs;
        // neither these bytes nor this pure resolver cause any DNS or dialing.
        let got = resolve(
            &input.capture(&["peers.config"]),
            json!({"include_default_peers":true}),
            network,
            &[],
        )
        .unwrap();
        assert_eq!(got.defaults, Some(defaults), "{}", case["label"]);
        assert_eq!(got.blocked_peers, blocked, "{}", case["label"]);
        assert!(got.peers.is_empty());
    }
    assert_eq!(fixture["scenarios"].as_array().unwrap().len(), 15);
}

#[test]
fn captured_peer_list_errors_are_atomic_and_address_diagnostics_stay_deferred() {
    let input = Input::new("[].");
    for term in [
        "bad",
        "[256]",
        "[<<1:1>>]",
        "[1.0]",
        "[{}]",
        "[[]|tail]",
        "[[256]]",
        "[[1|tail]]",
    ] {
        input.write("peers.config", &format!("[{{aecore,[{{peers,{term}}}]}}]."));
        assert!(
            resolve(
                &input.capture(&["peers.config"]),
                json!({}),
                b"private",
                &[]
            )
            .is_err(),
            "{term}"
        );
    }
    input.write(
        "peers.config",
        "[{aecore,[{mainnet_peers,[<<255,0>>]},{blocked_peers,[]}]}].",
    );
    let got = resolve(
        &input.capture(&["peers.config"]),
        json!({}),
        b"ae_mainnet",
        &[],
    )
    .unwrap();
    assert_eq!(got.defaults, Some(vec![vec![255, 0]]));
    // No UTF-8 coercion or address pre-parser is introduced by this bridge.
    assert!(ae_p2p::address::parse(&got.defaults.unwrap()[0], Default::default()).is_err());
    input.write("peers.config", "[{aecore,[{loop,{'$value',\"$env(loop)\"}},{peers,{'$value',\"$env(loop)\"}},{blocked_peers,bad}]}].");
    let snapshot = input.capture(&["peers.config"]);
    assert!(matches!(
        resolve(&snapshot, json!({}), b"private", &[]),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert!(matches!(
        resolve(
            &snapshot,
            json!({"include_default_peers":false}),
            b"private",
            &[]
        ),
        Err(Error::Resolution(resolution::Error::Field("peer list")))
    ));
    input.write("peers.config", "[{aecore,[{loop,{'$value',\"$env(loop)\"}},{peers,[<<\"valid-prefix\">>,{'$value',\"$env(loop)\"}]}]}].");
    let snapshot = input.capture(&["peers.config"]);
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    let config = Configuration::from_value(json!({})).unwrap();
    let mut target = ae_sync::runtime::connection::Config::default();
    target.network.startup.peers = vec![b"unchanged".to_vec()];
    let candidate = Network::resolve_for_network(&config.resolve(&ctx).unwrap(), b"private");
    assert!(matches!(
        candidate,
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    if let Ok(policy) = candidate {
        policy.apply(&mut target);
    }
    assert_eq!(target.network.startup.peers, vec![b"unchanged".to_vec()]);
}
