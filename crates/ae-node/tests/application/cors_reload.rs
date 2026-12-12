use super::{Lab, Value, json, staging::stage};
use ae_node::{application, configuration::http::startup::Startup, http, runtime};
use futures_util::FutureExt;
use std::{
    collections::BTreeMap,
    future::Future,
    net::{SocketAddr, TcpListener},
    panic::AssertUnwindSafe,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}

#[derive(Default)]
struct Active {
    running: Option<application::Running>,
    listeners: Vec<http::Handle>,
    retired: Vec<(runtime::Handle, Vec<http::Handle>)>,
}
impl Active {
    fn launch(&mut self, prepared: application::Prepared) {
        assert!(self.running.is_none());
        self.running = Some(prepared.launch().unwrap());
    }
    fn running(&self) -> &application::Running {
        self.running.as_ref().unwrap()
    }
    async fn ready(&mut self) {
        self.listeners = within(self.running.as_mut().unwrap().start_http())
            .await
            .unwrap();
        // Four ordinary targets, followed by the separately configured channel.
        assert_eq!(self.listeners.len(), 5);
        assert!(self.running().handle().status().ready);
        for listener in &self.listeners {
            let status = listener.status();
            assert!(status.running && !status.joined && status.failure.is_none());
        }
    }
    async fn stop(&mut self) {
        let Some(running) = self.running.take() else {
            return;
        };
        let parent = running.handle();
        let listeners = std::mem::take(&mut self.listeners);
        let exit = within(running.shutdown()).await;
        self.retired.push((parent, listeners));
        let exit = exit.unwrap();
        assert!(exit.status().joined && !exit.status().running);
        self.assert_retired();
        for listener in &self.retired.last().unwrap().1 {
            drop(TcpListener::bind(listener.status().address).unwrap());
        }
    }
    fn assert_retired(&self) {
        for (parent, listeners) in &self.retired {
            assert!(parent.status().joined && !parent.status().running);
            if let Some(group) = parent.http() {
                let status = group.status();
                assert!(status.joined && !status.running, "{status:?}");
                assert_eq!(status.active, 0);
            }
            for listener in listeners {
                let status = listener.status();
                assert!(status.joined && !status.running, "{status:?}");
                assert_eq!(status.active, 0);
            }
        }
    }
    async fn finish(&mut self, outcome: std::thread::Result<()>) {
        self.stop().await;
        self.assert_retired();
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
}

fn old_cors() -> Value {
    json!({"allow_domains":["https://allowed.example"]})
}
fn new_cors() -> Value {
    // The native surface fixture records the already resolved header iolist.
    json!({"allow_domains":["*"], "allow_methods":["GET","POST"], "allow_headers":"authorization", "max_age":0})
}
fn user_cors(native: &Value) -> Value {
    let mut user = native.clone();
    if let Some(header) = native["allow_headers"].as_str() {
        // Public configuration takes a list; native startup concatenates it.
        user["allow_headers"] = json!([header]);
    }
    user
}
fn expected<'a>(fixture: &'a Value, cors: &Value, method: &str, request: &Value) -> &'a Value {
    let rows: Vec<_> = fixture["cors"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["config"] == *cors
                && row["method"] == method
                && row["height"] == 0
                && row["request_headers"] == *request
        })
        .collect();
    assert_eq!(rows.len(), 1, "{cors} {method} {request}");
    rows[0]
}

// Projection assertions are separate from the actual wire checks below.
fn configs(plan: &application::Plan, fixture: &Value, cors: &Value) {
    let startup = Startup::resolve(&plan.configuration().resolved()).unwrap();
    let configs = startup.configs(&http::ConfiguredLimits::default()).unwrap();
    assert_eq!(configs.len(), 4);
    let request = json!({"origin":"https://allowed.example"});
    let headers = &expected(fixture, cors, "OPTIONS", &request)["headers"];
    for (config, target) in configs.iter().zip([
        http::Target::External,
        http::Target::Internal,
        http::Target::Rosetta,
        http::Target::RosettaOffline,
    ]) {
        assert_eq!(config.target, target);
        assert_eq!(json!(config.cors.domains), cors["allow_domains"]);
        assert_eq!(config.cors.methods, headers["access-control-allow-methods"]);
        assert_eq!(
            config.cors.headers.as_deref(),
            cors["allow_headers"].as_str()
        );
        assert_eq!(
            config.cors.max_age.to_string(),
            headers["access-control-max-age"]
        );
    }
}

async fn check_wire(address: SocketAddr, row: &Value) {
    within(async {
        let method = row["method"].as_str().unwrap();
        let path = if method == "OPTIONS" {
            "/not-a-route"
        } else {
            "/v3/key-blocks/current/height"
        };
        let mut request =
            format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
        for (name, value) in row["request_headers"].as_object().unwrap() {
            request.push_str(&format!("{name}: {}\r\n", value.as_str().unwrap()));
        }
        request.push_str("\r\n");
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        (&mut stream)
            .take(8193)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        assert!(bytes.len() <= 8192);
        let mut fields = [httparse::EMPTY_HEADER; 32];
        let mut response = httparse::Response::new(&mut fields);
        let offset = response.parse(&bytes).unwrap().unwrap();
        assert_eq!(response.code, Some(200));
        let headers: BTreeMap<String, String> = response
            .headers
            .iter()
            .map(|header| {
                (
                    header.name.to_ascii_lowercase(),
                    std::str::from_utf8(header.value).unwrap().into(),
                )
            })
            .collect();
        assert_eq!(
            headers.len(),
            response.headers.len(),
            "duplicate response header"
        );
        assert_eq!(headers["server"], "aeternity");
        assert!(headers.contains_key("date"));
        assert_eq!(headers["connection"], "close");
        assert_eq!(
            headers["content-length"].parse::<usize>().unwrap(),
            bytes.len() - offset
        );
        let cors: BTreeMap<_, _> = headers
            .iter()
            .filter(|(name, _)| {
                name.starts_with("access-control-")
                    || name.as_str() == "vary"
                    || name.as_str() == "x-ae-height"
            })
            .collect();
        assert_eq!(json!(cors), row["headers"], "{row}");
        if method == "OPTIONS" {
            assert_eq!(row["action"], "stop");
            assert_eq!(row["status"], 200);
            assert!(bytes[offset..].is_empty());
        } else {
            assert_eq!(row["action"], "continue");
            assert_eq!(headers["content-type"], "application/json");
            assert_eq!(&bytes[offset..], b"{\"height\":0}");
        }
    })
    .await;
}
async fn observe(active: &Active, fixture: &Value, cors: &Value) {
    for origin in ["https://allowed.example", "https://other.example"] {
        let preflight =
            json!({"origin":origin, "access-control-request-headers":"x-token, content-type"});
        let row = expected(fixture, cors, "OPTIONS", &preflight);
        for listener in &active.listeners[..4] {
            check_wire(listener.status().address, row).await;
        }
        // Observe an ordinary chain response on the external listener as well.
        // No requested-header field means no allow-headers, even after reload.
        let request = json!({"origin":origin});
        check_wire(
            active.listeners[0].status().address,
            expected(fixture, cors, "GET", &request),
        )
        .await;
    }
    active.assert_retired();
}

#[tokio::test]
async fn configured_cors_reload_recovers_old_wire_policy_then_publishes_new_policy() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_http_surface.json")).unwrap();
    for persist in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["chain"]["persist"] = json!(persist);
        config["mining"]["strictly_follow_top"] = json!(true);
        config["http"]["cors"] = user_cors(&old_cors());
        for name in ["external", "internal", "rosetta", "rosetta_offline"] {
            config["http"][name]["listen_address"] = json!("127.0.0.1");
            config["http"][name]["acceptors"] = json!(1);
        }
        lab.write("node.json", &config);
        let original = stage(&lab).unwrap();
        configs(&original, &fixture, &old_cors());
        let mut active = Active::default();
        let outcome = AssertUnwindSafe(async {
            active.launch(original.clone().open().unwrap());
            active.ready().await;
            observe(&active, &fixture, &old_cors()).await;
            let storage = active.running().storage().clone();
            let client = storage.configuration();
            let before = client.snapshot().unwrap();
            assert!(!before.transitioning);
            let chain = storage.database().view().unwrap().status();

            let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut changed = config.clone();
            changed["http"]["cors"] = user_cors(&new_cors());
            changed["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
            lab.write("node.json", &changed);
            let rejected = stage(&lab).unwrap();
            configs(&rejected, &fixture, &new_cors());
            let mut transition = client.begin_transition().unwrap();
            let bound = rejected.bind_reload(&storage, &transition).unwrap();
            active.stop().await;
            active.launch(bound.activate().unwrap());
            let error = within(active.running.as_mut().unwrap().start_http())
                .await
                .err()
                .expect("occupied listener must refuse replacement");
            assert_eq!(error.phase, "HTTP bind");
            assert!(error.detail().contains("Io("), "{error:?}");
            assert!(active.running().handle().http().is_none());
            let failed = client.snapshot().unwrap();
            assert!(failed.transitioning);
            assert_eq!(failed.revision, before.revision);
            assert_eq!(
                failed.configuration.user_map(),
                before.configuration.user_map()
            );
            assert_eq!(failed.source, before.source);
            active.stop().await;
            drop(occupied);

            transition.prepare_rollback().unwrap();
            let bound = original.clone().bind_reload(&storage, &transition).unwrap();
            active.launch(bound.activate().unwrap());
            active.ready().await;
            within(active.running().recover_reload(&mut transition))
                .await
                .unwrap();
            transition.commit().unwrap();
            let recovered = client.snapshot().unwrap();
            assert!(!recovered.transitioning);
            assert!(recovered.revision > before.revision);
            assert_eq!(
                recovered.configuration.user_map(),
                before.configuration.user_map()
            );
            assert_eq!(recovered.source, before.source);
            observe(&active, &fixture, &old_cors()).await;

            changed["http"]["external"]["port"] = json!(0);
            lab.write("node.json", &changed);
            let accepted = stage(&lab).unwrap();
            configs(&accepted, &fixture, &new_cors());
            let mut transition = client.begin_transition().unwrap();
            let bound = accepted.clone().bind_reload(&storage, &transition).unwrap();
            active.stop().await;
            active.launch(bound.activate().unwrap());
            active.ready().await;
            let pending = client.snapshot().unwrap();
            assert!(pending.transitioning);
            assert_eq!(
                pending.configuration.user_map(),
                recovered.configuration.user_map()
            );
            within(
                active
                    .running()
                    .apply_reload(&original, &accepted, &mut transition),
            )
            .await
            .unwrap();
            transition.commit().unwrap();
            let published = client.snapshot().unwrap();
            assert!(!published.transitioning);
            assert!(published.revision > recovered.revision);
            assert_eq!(
                published.configuration.user_map()["http"]["cors"],
                user_cors(&new_cors())
            );
            assert_eq!(published.source, recovered.source);
            observe(&active, &fixture, &new_cors()).await;
            assert_eq!(storage.database().view().unwrap().status(), chain);
            active.stop().await;
            assert_eq!(active.retired.len(), 4);
            assert_eq!(lab.0.join("chain").is_dir(), persist);
        })
        .catch_unwind()
        .await;
        active.finish(outcome).await;
    }
}
