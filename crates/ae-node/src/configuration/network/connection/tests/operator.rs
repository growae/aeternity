use super::*;
use crate::configuration::{Configuration, application_input::Snapshot};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct InputFile(PathBuf);
impl InputFile {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "ae-connection-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn capture(&self, text: &str) -> Snapshot {
        std::fs::write(self.0.join("input.config"), text).unwrap();
        Snapshot::capture(&["input.config".into()], &self.0, &self.0, &BTreeMap::new()).unwrap()
    }
    fn context(&self, text: &str) -> resolution::Context {
        let mut ctx = context();
        self.capture(text).apply(&mut ctx).unwrap();
        ctx
    }
}
impl Drop for InputFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn policy(ctx: &resolution::Context, user: Value) -> Policy {
    let config = Configuration::from_value(user).unwrap();
    let r = config.resolve(ctx).unwrap();
    Network::resolve_live(&r).unwrap();
    Policy::resolve(&r).unwrap()
}

#[test]
fn captured_connection_states_match_native_and_existing_precedence() {
    let input = InputFile::new();
    let fixture = fixture();
    let mut env = BTreeMap::<String, Value>::new();
    let mut config = Configuration::from_value(json!({})).unwrap();
    let mut compared = 0;
    for row in fixture["rows"].as_array().unwrap() {
        match row["op"].as_str().unwrap() {
            "config" => config = Configuration::from_value(row["value"].clone()).unwrap(),
            "env" => {
                env.insert(row["key"].as_str().unwrap().into(), row["value"].clone());
            }
            "patch" => {
                config = config
                    .update(
                        Configuration::from_value(row["value"].clone()).unwrap(),
                        false,
                    )
                    .unwrap()
                    .into_configuration()
            }
            "ping" => (),
            other => panic!("{other}"),
        }
        let fields = env
            .iter()
            .map(|(k, v)| {
                assert!(v.is_number());
                format!("{{{k},{v}}}")
            })
            .collect::<Vec<_>>()
            .join(",");
        let ctx = input.context(&format!("[{{aecore,[{fields}]}}]."));
        let r = config.resolve(&ctx).unwrap();
        let p = Policy::resolve(&r).unwrap();
        assert_eq!(
            json!({"connect":p.timeout(Timeout::Connect).unwrap().as_millis(),"handshake":p.timeout(Timeout::Handshake).unwrap().as_millis(),"first_ping":p.timeout(Timeout::FirstPing).unwrap().as_millis(),"close":p.timeout(Timeout::Close).unwrap().as_millis(),"share":p.share().unwrap().to_u64().unwrap(),"percent":p.percent().unwrap()}),
            row["settings"]
        );
        compared += 1;
    }
    assert_eq!(compared, 21);
    let captured = input.capture(r#"[{aecore,[{delay,25},{sync_connect_timeout,{'$value',"$env(delay)"}},{sync_noise_hs_timeout,26},{sync_first_ping_timeout,27},{sync_close_timeout,28},{gossiped_peers_count,29},{sync_ping_connected_peer_percentage,30},{log_peer_connection_count_interval,31}]}]."#);
    let mut ctx = context();
    captured.apply(&mut ctx).unwrap();
    let got = policy(&ctx, json!({}));
    for (which, value) in [
        (Timeout::Connect, 25),
        (Timeout::Handshake, 26),
        (Timeout::FirstPing, 27),
        (Timeout::Close, 28),
        (Timeout::PeerCount, 31),
    ] {
        assert_eq!(got.timeout(which), Ok(Duration::from_millis(value)));
    }
    assert_eq!(got.share().unwrap(), 29.into());
    assert_eq!(got.percent(), Ok(30));
    let eager = Network::resolve(
        &Configuration::from_value(json!({}))
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        eager.transport().connect_timeout,
        Wait::Finite(Duration::from_millis(25))
    );
    assert_eq!(captured.retained_only(), [("aecore", "delay")]);
    ctx.set("aecore".into(), "sync_connect_timeout".into(), json!(35))
        .unwrap();
    assert_eq!(
        policy(&ctx, json!({})).timeout(Timeout::Connect),
        Ok(Duration::from_millis(35))
    );
    assert_eq!(
        policy(&ctx, json!({"sync":{"connect_timeout":45}})).timeout(Timeout::Connect),
        Ok(Duration::from_millis(45))
    );
    // File replacement cannot mutate the earlier captured generation.
    let fresh = input.context("[{aecore,[{sync_connect_timeout,55}]}].");
    assert_eq!(
        policy(&fresh, json!({})).timeout(Timeout::Connect),
        Ok(Duration::from_millis(55))
    );
    assert_eq!(got.timeout(Timeout::Connect), Ok(Duration::from_millis(25)));
}

#[test]
fn captured_connection_failures_are_deferred_to_each_selected_reader() {
    let input = InputFile::new();
    let fixture = fixture();
    let mut compared = 0;
    for (key, which, rows) in [
        ("sync_close_timeout", Timeout::Close, "close"),
        (
            "sync_noise_hs_timeout",
            Timeout::Handshake,
            "noise_timeouts",
        ),
    ] {
        for row in fixture[rows].as_array().unwrap() {
            let raw = if row["before_patch"] == true {
                "0"
            } else {
                row["value"].as_str().unwrap()
            };
            let ctx = input.context(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
            let p = policy(&ctx, json!({}));
            assert_eq!(
                p.timeout(which).is_err(),
                row["result"].is_object(),
                "{row}"
            );
            assert_eq!(p.share().unwrap(), 32.into());
            compared += 1;
        }
    }
    assert_eq!(compared, 15);
    let maintenance: Value = serde_json::from_str(include_str!(
        "../../../../../../ae-p2p/tests/fixtures/erlang_peer_maintenance.json"
    ))
    .unwrap();
    let mut counts = 0;
    for row in maintenance["logging"].as_array().unwrap() {
        let raw = if row["before_patch"] == "env_zero" {
            "0"
        } else {
            row["input"]["value"].as_str().unwrap()
        };
        let user = if row["before_patch"] == "user_zero" {
            json!({"sync":{"log_peer_connection_count_interval":0}})
        } else {
            row["user"].clone()
        };
        let ctx = input.context(&format!(
            "[{{aecore,[{{log_peer_connection_count_interval,{raw}}}]}}]."
        ));
        let p = policy(&ctx, user);
        assert_eq!(
            p.timeout(Timeout::PeerCount).is_err(),
            row["result"].is_object(),
            "{row}"
        );
        counts += 1;
    }
    assert_eq!(counts, 32);
    for key in FIELDS.map(|(_, key, _)| key) {
        let ctx=input.context(&format!("[{{aecore,[{{loop,{{'$value',\"$env(loop)\"}}}},{{{key},{{'$value',\"$env(loop)\"}}}}]}}]."));
        let p = policy(&ctx, json!({}));
        for (index, which) in [
            Timeout::Connect,
            Timeout::Handshake,
            Timeout::FirstPing,
            Timeout::Close,
            Timeout::PeerCount,
        ]
        .into_iter()
        .enumerate()
        {
            let field = if index == 4 { 6 } else { index };
            assert_eq!(
                p.timeout(which).err(),
                if FIELDS[field].1 == key {
                    Some(ReadError::Expansion)
                } else {
                    None
                }
            );
        }
        assert_eq!(
            p.share().err(),
            if key == FIELDS[4].1 {
                Some(ReadError::Expansion)
            } else {
                None
            }
        );
        assert_eq!(
            p.percent().err(),
            if key == FIELDS[5].1 {
                Some(ReadError::Expansion)
            } else {
                None
            }
        );
    }
    let ctx=input.context(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{sync_close_timeout,{'$value',"$env(loop)"}},{gossiped_peers_count,0},{sync_ping_connected_peer_percentage,{'$value',"$env(loop)"}}]}]."#);
    assert_eq!(
        policy(&ctx, json!({"sync":{"close_timeout":7}})).timeout(Timeout::Close),
        Ok(Duration::from_millis(7))
    );
    for raw in [
        "1.0",
        "<<\"7\">>",
        "\"7\"",
        "undefined",
        "infinity",
        "[1|tail]",
        "{timeout,1}",
    ] {
        let ctx = input.context(&format!("[{{aecore,[{{sync_close_timeout,{raw}}}]}}]."));
        assert_eq!(
            policy(&ctx, json!({})).timeout(Timeout::Close),
            Err(ReadError::Value)
        );
    }
    let ctx = input.context("[{aecore,[{gossiped_peers_count,1208925819614629174706176}]}].");
    assert_eq!(
        policy(&ctx, json!({})).share().unwrap(),
        Unsigned::from_decimal("1208925819614629174706176").unwrap()
    );
    // Existing embedding expansion errors retain their original eager boundary.
    let mut ctx = context();
    ctx.set(
        "aecore".into(),
        "sync_close_timeout".into(),
        json!("$env(sync_close_timeout)"),
    )
    .unwrap();
    let cfg = Configuration::from_value(json!({})).unwrap();
    assert!(Policy::resolve(&cfg.resolve(&ctx).unwrap()).is_err());
}

#[test]
fn captured_connection_identity_reflection_and_file_merge_remain_lossless() {
    let input = InputFile::new();
    let a = input.context("[{aecore,[{sync_close_timeout,bad},{unrelated,1}]}].");
    let same = input.context("[{aecore,[{sync_close_timeout,bad},{unrelated,2}]}].");
    let b = input.context("[{aecore,[{sync_close_timeout,other_bad},{unrelated,2}]}].");
    let pa = policy(&a, json!({}));
    let ps = policy(&same, json!({}));
    let pb = policy(&b, json!({}));
    assert_eq!(pa, ps);
    assert_ne!(pa, pb);
    assert_eq!(pa.timeout(Timeout::Close), pb.timeout(Timeout::Close));
    let current = policy(&a, json!({"sync":{"connect_timeout":99}}));
    let retained = Policy::file_changes(&pa, &ps, &current);
    assert_eq!(retained, current);
    let changed = Policy::file_changes(&pa, &pb, &current);
    assert_eq!(
        changed.timeout(Timeout::Connect),
        Ok(Duration::from_millis(99))
    );
    assert_eq!(changed.input[3], pb.input[3]);
    let config = Configuration::from_value(json!({})).unwrap();
    assert_eq!(
        pa.reflect(config.clone(), &same).unwrap().user_map(),
        config.user_map()
    );
    assert!(pa.reflect(config.clone(), &b).is_err());
    assert_eq!(pa, policy(&a, json!({})));
    assert_eq!(config.user_map(), &json!({}));
    let numeric = input.context("[{aecore,[{sync_close_timeout,7}]}].");
    let reflected = policy(&numeric, json!({})).reflect(config, &a).unwrap();
    assert_eq!(reflected.get(&["sync", "close_timeout"]), Some(&json!(7)));
    assert_eq!(
        policy(&a, reflected.user_map().clone()).timeout(Timeout::Close),
        Ok(Duration::from_millis(7))
    );
}

#[path = "operator/infinity.rs"]
mod infinity;
