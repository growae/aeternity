use super::{
    staging::{stage, stop},
    *,
};
use ae_node::configuration::Configuration;
use futures_util::StreamExt;
use tokio::{
    net::{TcpListener as Listener, TcpStream as Stream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
type Socket = WebSocketStream<Stream>;

fn account(n: u8) -> String {
    ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &[n; 32])
}
fn funded(lab: &Lab) {
    lab.write(
        "alloc.json",
        &json!({account(11):1000000000000000000u64,account(22):1000000000000000000u64}),
    );
}
async fn connect(address: SocketAddr, port: u16) -> Socket {
    let stream = Stream::connect(address).await.unwrap();
    let query = format!(
        "protocol=json-rpc&role=responder&port={port}&initiator_id={}&responder_id={}&lock_period=5&channel_reserve=1&initiator_amount=100&responder_amount=200&push_amount=1&keep_running=false",
        account(11),
        account(22)
    );
    tokio_tungstenite::client_async(format!("ws://{address}/channel?{query}"), stream)
        .await
        .unwrap()
        .0
}
async fn next(socket: &mut Socket) -> Value {
    let message = timeout(Duration::from_secs(10), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Text(text) = message else {
        panic!("unexpected message: {message:?}")
    };
    serde_json::from_str(&text).unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn port() -> u16 {
    Listener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}
fn update(running: &ae_node::application::Running, value: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(value).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
fn rejected(value: &Value) {
    assert_eq!(value["error"]["code"], -32603, "{value}");
}
fn acknowledged(value: &Value) {
    assert_eq!(value["params"]["data"]["event"], "fsm_up", "{value}");
}

#[test]
fn invalid_channel_listener_configuration_fails_before_opening_storage() {
    for listeners in [
        json!([{"port":-1}]),
        json!([{"port":65536}]),
        json!([{"port":0},{"port":0}]),
        json!([{"port":0,"acceptors":4097}]),
    ] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["channels"] = json!({"listeners":listeners});
        lab.write("node.json", &config);
        let error = stage(&lab).err().expect("invalid listener plan");
        assert_eq!(error.phase, "channel listener configuration");
        assert!(!lab.0.join("chain").exists());
    }
}

#[tokio::test]
async fn configured_channel_socket_uses_live_admission_and_node_owned_listener_lifetime() {
    let lab = Lab::new("on_demand", false);
    funded(&lab);
    let (pinned, dynamic) = (port().await, port().await);
    let mut config = lab.config();
    config["channels"] = json!({"max_count":1,"ad_hoc_listen_ports":false,"listeners":[{"port":pinned,"acceptors":2}]});
    config["websocket"]["channel"]["acceptors"] = json!(2);
    lab.write("node.json", &config);
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    let handle = running.handle();
    let state = handle.channels().unwrap();
    assert_eq!(state.listeners.bindings.len(), 1);
    assert_eq!(state.listeners.bindings[0].acceptors, 2);
    assert!(state.listeners.bindings[0].preconfigured);
    let pinned_address = state.listeners.bindings[0].address;
    let servers = running.start_http().await.unwrap();
    assert_eq!(servers.len(), 5);
    let address = servers[4].status().address;
    let mut first = connect(address, pinned).await;
    acknowledged(&next(&mut first).await);
    assert_eq!(handle.channels().unwrap().jobs.active, 0);
    assert_eq!(handle.channels().unwrap().admitted, 1);
    let mut denied = connect(address, pinned).await;
    rejected(&next(&mut denied).await);
    drop(denied);
    update(&running, json!({"channels":{"max_count":2}}));
    let mut denied = connect(address, dynamic).await;
    rejected(&next(&mut denied).await);
    drop(denied);
    assert_eq!(handle.channels().unwrap().admitted, 1);
    update(&running, json!({"channels":{"ad_hoc_listen_ports":true}}));
    let mut second = connect(address, dynamic).await;
    acknowledged(&next(&mut second).await);
    assert_eq!(handle.channels().unwrap().admitted, 2);
    second.close(None).await.unwrap();
    until(|| {
        let s = handle.channels().unwrap();
        s.admitted == 1 && s.listeners.bindings.len() == 1
    })
    .await;
    // Updated allow-list entries authorize dynamic binding, without changing
    // the acceptor count of the already pinned startup socket.
    update(
        &running,
        json!({"channels":{"ad_hoc_listen_ports":false,"listeners":[{"port":pinned,"acceptors":99},{"port":dynamic,"acceptors":3}]}}),
    );
    let mut second = connect(address, dynamic).await;
    acknowledged(&next(&mut second).await);
    let state = handle.channels().unwrap();
    assert_eq!(
        state
            .listeners
            .bindings
            .iter()
            .find(|b| b.address.port() == pinned)
            .unwrap()
            .acceptors,
        2
    );
    assert_eq!(
        state
            .listeners
            .bindings
            .iter()
            .find(|b| b.address.port() == dynamic)
            .unwrap()
            .acceptors,
        1
    );
    handle.http().unwrap().request_shutdown();
    until(|| handle.http().unwrap().status().joined && handle.channels().unwrap().admitted == 0)
        .await;
    let state = handle.channels().unwrap();
    assert!(!state.closed);
    assert_eq!(state.listeners.bindings.len(), 1);
    assert_eq!(
        state.listeners.bindings[0].status,
        ae_channels::listener::manager::Status::Listening
    );
    assert!(Listener::bind(pinned_address).await.is_err());
    drop((first, second));
    stop(running).await;
    assert!(handle.channels().unwrap().joined);
    assert!(handle.status().joined);
    drop(Listener::bind(pinned_address).await.unwrap());
    drop(
        Listener::bind((std::net::Ipv4Addr::UNSPECIFIED, dynamic))
            .await
            .unwrap(),
    );
}

#[tokio::test]
async fn fifth_socket_bind_failure_unwinds_http_and_preserves_node_services_for_retry() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    let pinned = port().await;
    config["channels"] = json!({"listeners":[{"port":pinned}]});
    let occupied = Listener::bind("127.0.0.1:0").await.unwrap();
    config["websocket"]["channel"]["port"] = json!(occupied.local_addr().unwrap().port());
    let mut reservations = Vec::new();
    for target in ["external", "internal", "rosetta", "rosetta_offline"] {
        let socket = Listener::bind("127.0.0.1:0").await.unwrap();
        config["http"][target]["port"] = json!(socket.local_addr().unwrap().port());
        reservations.push(socket);
    }
    let addresses: Vec<_> = reservations
        .iter()
        .map(|s| s.local_addr().unwrap())
        .collect();
    drop(reservations);
    lab.write("node.json", &config);
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    let handle = running.handle();
    assert_eq!(running.start_http().await.err().unwrap().phase, "HTTP bind");
    assert!(handle.http().is_none());
    assert!(!handle.channels().unwrap().closed);
    for address in &addresses {
        drop(Listener::bind(*address).await.unwrap());
    }
    drop(occupied);
    let servers = running.start_http().await.unwrap();
    assert_eq!(servers.len(), 5);
    stop(running).await;
    assert!(servers.iter().all(|h| h.status().joined));
    assert!(handle.channels().unwrap().joined);
    for address in addresses {
        drop(Listener::bind(address).await.unwrap());
    }
    drop(
        Listener::bind((std::net::Ipv4Addr::UNSPECIFIED, pinned))
            .await
            .unwrap(),
    );
}

#[tokio::test]
async fn dropping_node_fences_channel_creation_and_retires_open_sockets() {
    let lab = Lab::new("on_demand", false);
    funded(&lab);
    let pinned = port().await;
    let mut config = lab.config();
    config["channels"] = json!({"listeners":[{"port":pinned}]});
    lab.write("node.json", &config);
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    let servers = running.start_http().await.unwrap();
    let handle = running.handle();
    let mut socket = connect(servers[4].status().address, pinned).await;
    acknowledged(&next(&mut socket).await);
    drop(running);
    assert!(handle.channels().unwrap().closed);
    until(|| handle.status().joined && handle.channels().unwrap().joined).await;
    assert!(servers.iter().all(|h| h.status().joined));
    drop(socket);
    drop(
        Listener::bind((std::net::Ipv4Addr::UNSPECIFIED, pinned))
            .await
            .unwrap(),
    );
}
