use super::{
    Lab, Value, json,
    staging::{stage, stop},
};
use ae_node::{
    configuration::{
        Configuration,
        http::{
            internal_debug_endpoints,
            startup::{self, Startup},
        },
        resolution::{Context, Directories, Resolved},
    },
    http::{ConfiguredLimits, Target},
};
use futures_util::FutureExt;
use std::{collections::BTreeSet, net::SocketAddr, panic::AssertUnwindSafe, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

fn profile(first: bool) -> Value {
    let cors = if first {
        json!({"allow_domains":["https://allowed.example"]})
    } else {
        json!({"allow_domains":["*"],"allow_methods":["GET","POST"],
               "allow_headers":["auth","orization"],"max_age":0})
    };
    json!({
        "protocol_options":{"max_skip_body_length":if first {3} else {4}},
        "internal":{"debug_endpoints":first},
        "endpoints":{"gossip":first,"dev":first,"debug":first,"dry-run":first,"account":!first},
        "debug":!first,"cors":cors
    })
}

fn check_settings(resolved: &Resolved<'_>, first: Option<bool>) {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_http_startup.json")).unwrap();
    assert_eq!(fixture["rows"][0]["name"], "defaults");
    let mut groups: BTreeSet<String> =
        serde_json::from_value(fixture["rows"][0]["output"]["groups"]["value"].clone()).unwrap();
    let limit: u64 = match first {
        None => 1_000_000,
        Some(true) => {
            assert!(groups.remove("account"));
            assert!(groups.insert("dry-run".into()));
            3
        }
        Some(false) => {
            assert!(groups.remove("debug"));
            4
        }
    };
    let startup = Startup::resolve(resolved).unwrap();
    assert_eq!(startup.groups, groups);
    assert_eq!(
        internal_debug_endpoints(resolved).unwrap(),
        first == Some(true)
    );
    let limits = ConfiguredLimits::default();
    let configs = startup.configs(&limits).unwrap();
    assert_eq!(configs.len(), 4);
    for (config, target) in configs.iter().zip([
        Target::External,
        Target::Internal,
        Target::Rosetta,
        Target::RosettaOffline,
    ]) {
        assert_eq!(config.target, target);
        assert_eq!(config.groups, groups);
        assert_eq!(config.protocol.max_skip_body_length, limit.into());
    }
    let channel = startup::channel::Startup::resolve(resolved)
        .unwrap()
        .config(&limits)
        .unwrap();
    assert_eq!(channel.target, Target::Channel);
    assert_eq!(channel.protocol.max_skip_body_length, limit.into());
}

#[test]
fn legacy_http_flags_preserve_registered_groups_and_protocol_defaults() {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    check_settings(&Configuration::empty().resolve(&context).unwrap(), None);
    for enabled in [true, false] {
        for settings in [
            json!({"endpoints":{"gossip":enabled}}),
            json!({"endpoints":{"dev":enabled}}),
            json!({"debug":enabled}),
        ] {
            let user = Configuration::from_value(json!({"http":settings})).unwrap();
            assert_eq!(user.user_map()["http"], settings);
            check_settings(&user.resolve(&context).unwrap(), None);
        }
    }
}

async fn options_response(stream: &mut BufReader<TcpStream>, live: bool) {
    let mut fields = String::new();
    while !fields.ends_with("\r\n\r\n") {
        assert!(stream.read_line(&mut fields).await.unwrap() > 0);
        assert!(fields.len() <= 8192);
    }
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut headers);
    response.parse(fields.as_bytes()).unwrap().unwrap();
    assert_eq!(response.code, Some(200));
    let value = |name: &str| {
        response
            .headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| std::str::from_utf8(h.value).unwrap())
    };
    assert_eq!(value("content-length"), Some("0"));
    assert_eq!(
        value("access-control-allow-origin"),
        Some("https://allowed.example")
    );
    assert_eq!(
        value("access-control-max-age"),
        Some(if live { "0" } else { "1800" })
    );
    assert_eq!(
        value("access-control-allow-headers"),
        Some(if live { "authorization" } else { "x-requested" })
    );
}

// Wait for the response before writing the four body bytes so they are all
// still unread when the server decides whether to keep the connection open.
async fn exchange(address: SocketAddr, live: bool, reuse: bool) {
    let mut stream = BufReader::new(TcpStream::connect(address).await.unwrap());
    let request = "OPTIONS /v3/status HTTP/1.1\r\nHost: localhost\r\nOrigin: https://allowed.example\r\nAccess-Control-Request-Headers: x-requested\r\n";
    stream
        .write_all(format!("{request}Content-Length: 4\r\n\r\n").as_bytes())
        .await
        .unwrap();
    options_response(&mut stream, live).await;
    if reuse {
        // A follower buffered during the final body discard waits for fresh input.
        // Span more than one 8 KiB read even if TCP coalesces the entire exchange.
        let pad = "x".repeat(3000);
        let next = format!(
            "data{request}X-Pad-1: {pad}\r\nX-Pad-2: {pad}\r\nX-Pad-3: {pad}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(next.as_bytes()).await.unwrap();
        options_response(&mut stream, live).await;
    }
    assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
}

#[tokio::test]
async fn protocol_options_remain_bound_while_cors_follows_cached_updates() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    for first in [true, false] {
        let mut settings = profile(first);
        for name in ["external", "internal", "rosetta", "rosetta_offline"] {
            settings[name]["listen_address"] = json!("127.0.0.1");
            settings[name]["port"] = json!(0);
            settings[name]["acceptors"] = json!(1);
        }
        config["http"] = settings;
        lab.write("node.json", &config);
        let plan = stage(&lab).unwrap();
        check_settings(&plan.configuration().resolved(), Some(first));
        let mut running = plan.open().unwrap().launch().unwrap();
        let outcome = AssertUnwindSafe(async {
            let listeners = running.start_http().await.unwrap();
            let addresses: Vec<_> = listeners
                .iter()
                .take(4)
                .map(|l| l.status().address)
                .collect();
            assert_eq!(addresses.len(), 4);
            for &address in &addresses {
                exchange(address, !first, !first).await;
            }
            if first {
                let client = running.storage().configuration();
                let before = client.snapshot().unwrap();
                let next = profile(false);
                let patch = Configuration::from_value(json!({"http":next})).unwrap();
                let accepted = client
                    .update(patch, false, Some(before.revision), || true)
                    .unwrap();
                let after = client.snapshot().unwrap();
                assert_eq!(after.revision, accepted.revision);
                let http = &after.configuration.user_map()["http"];
                assert_eq!(http["protocol_options"], next["protocol_options"]);
                assert_eq!(http["endpoints"], next["endpoints"]);
                assert_eq!(http["internal"]["debug_endpoints"], false);
                for address in addresses {
                    exchange(address, true, false).await;
                }
            }
        })
        .catch_unwind();
        let result = tokio::time::timeout(Duration::from_secs(15), outcome).await;
        stop(running).await;
        if let Err(panic) = result.unwrap() {
            std::panic::resume_unwind(panic);
        }
    }
}
