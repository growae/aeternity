use super::*;
use ae_node::channels::websocket::{self as ws, Config};
use futures_util::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout_at,
};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
type Client = WebSocketStream<TcpStream>;
#[path = "websocket/idle.rs"]
mod idle;
#[path = "websocket/listener_start.rs"]
mod listener_start;
#[path = "websocket/rejection.rs"]
mod rejection;
#[path = "websocket/returning.rs"]
mod returning;
#[path = "websocket/wait.rs"]
mod wait;

fn query_string(role: &str, port: u16, extra: &str) -> String {
    format!(
        "protocol=json-rpc&role={role}&host=127.0.0.1&port={port}&initiator_id={}&responder_id={}&lock_period=5&channel_reserve=2&initiator_amount=1000000000000000&responder_amount=2000000000000000&push_amount=10&minimum_depth_strategy=plain&minimum_depth=1&fee=100000000000000&gas_price=-1&ttl=-1&log_keep=64{extra}",
        api::encode(ApiType::AccountPubkey, payer().public_key().as_ref()),
        api::encode(ApiType::AccountPubkey, responder().public_key().as_ref())
    )
}
async fn listener(
    parent: node::Handle,
    settings: Arc<Settings>,
    count: Arc<AtomicUsize>,
    config: Config,
) -> (std::net::SocketAddr, JoinHandle<Result<(), ws::Error>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let result = ws::serve_fresh(stream, parent, settings, config, || async move {
            accepted(&count).await
        })
        .await;
        eprintln!("channel socket result: {result:?}");
        result
    });
    (address, task)
}
async fn connect(address: std::net::SocketAddr, query: &str) -> Client {
    let stream = TcpStream::connect(address).await.unwrap();
    upgrade_client(stream, address, query).await
}
async fn upgrade_client(stream: TcpStream, address: std::net::SocketAddr, query: &str) -> Client {
    let (socket, response) =
        tokio_tungstenite::client_async(format!("ws://{address}/channel?{query}"), stream)
            .await
            .unwrap();
    assert_eq!(response.status().as_u16(), 101);
    socket
}
async fn next(socket: &mut Client) -> Value {
    match timeout_at(deadline(), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Message::Text(text) => serde_json::from_str(&text).unwrap(),
        other => panic!("unexpected frame {other:?}"),
    }
}
async fn event(socket: &mut Client, method: &str) -> Value {
    loop {
        let value = next(socket).await;
        if value["method"] == method {
            return value;
        }
    }
}
async fn send(socket: &mut Client, value: Value) {
    socket
        .send(Message::text(serde_json::to_string(&value).unwrap()))
        .await
        .unwrap();
}
async fn sign(
    socket: &mut Client,
    method: &str,
    response: &str,
    profile: &ae_protocol::NetworkProfile,
    both: bool,
) {
    let report = event(socket, method).await;
    sign_report(socket, report, response, profile, both).await;
}
async fn sign_report(
    socket: &mut Client,
    report: Value,
    response: &str,
    profile: &ae_protocol::NetworkProfile,
    both: bool,
) {
    let bytes = api::decode_as(
        ApiType::Transaction,
        report["params"]["data"]["signed_tx"].as_str().unwrap(),
    )
    .unwrap();
    let unsigned: ae_execution::channels::state::Signed =
        ae_tx::SignedTransaction::decode(&bytes).unwrap();
    let tx = unsigned.transaction().clone();
    let mut signing = profile.signing_prefix(false);
    signing.extend(tx.encode());
    let mut signatures = vec![payer().sign(&signing)];
    if both {
        signatures.push(responder().sign(&signing));
    }
    let tx = ae_tx::SignedTransaction::new(tx, signatures);
    send(socket,json!({"jsonrpc":"2.0","method":response,"params":{"signed_tx":api::encode(ApiType::Transaction,&tx.encode())},"id":response})).await;
    // The command reply precedes subsequently queued FSM reports.
    let reply = next(socket).await;
    assert_eq!(reply["id"], response, "{reply}");
    assert_eq!(reply["result"], "ok", "{reply}");
}
async fn finish(task: JoinHandle<Result<(), ws::Error>>) {
    timeout_at(deadline(), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn queued_listener(
    parent: node::Handle,
    settings: Arc<Settings>,
    jobs: ws::jobs::Handle,
) -> (std::net::SocketAddr, JoinHandle<Result<(), ws::Error>>) {
    queued_listener_with_config(parent, settings, jobs, Config::default()).await
}
async fn queued_listener_with_config(
    parent: node::Handle,
    settings: Arc<Settings>,
    jobs: ws::jobs::Handle,
    config: Config,
) -> (std::net::SocketAddr, JoinHandle<Result<(), ws::Error>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        ws::serve_queued(stream, parent, settings, config, jobs).await
    });
    (address, task)
}
async fn waiting(jobs: &ws::jobs::Handle, count: usize) {
    timeout_at(deadline(), async {
        while jobs.status().waiting != count {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn expect_close(socket: &mut Client, expected: u16) {
    let frame = timeout_at(deadline(), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(close)) = frame else {
        panic!("expected WebSocket close {expected}")
    };
    assert_eq!(u16::from(close.code), expected);
    assert!(close.reason.is_empty());
}

#[tokio::test]
async fn existing_channel_role_exception_precedes_job_refusal() {
    use futures_util::FutureExt;

    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    // erlang_channel_startup.json records the same case_clause with
    // successful admission and with admission denied.
    let query = format!(
        "protocol=json-rpc&role=bad&port=3014&existing_channel_id={}&existing_fsm_id={}",
        api::encode(ApiType::Channel, &[3; 32]),
        ae_channels::cache::Token::from_bytes([4; 32]).for_client()
    );
    let check = || async {
        let (address, task) =
            queued_listener(running.handle(), settings.clone(), jobs.clone()).await;
        let mut socket = connect(address, &query).await;
        assert!(matches!(
            timeout_at(deadline(), task).await.unwrap().unwrap(),
            Err(ws::Error::NativeStartup(
                ae_channels::startup::Failure::LookupRole(_)
            ))
        ));
        expect_close(&mut socket, 1011).await;
        assert_eq!(settings.admission.admitted().unwrap(), 0);
    };
    check().await;
    assert_eq!(jobs.status().active, 0);
    let active = jobs.ask().await.unwrap();
    let next_job = jobs.ask();
    tokio::pin!(next_job);
    assert!(next_job.as_mut().now_or_never().is_none());
    assert_eq!(jobs.status().waiting, 1);
    check().await;
    assert_eq!(jobs.status().active, 1);
    assert_eq!(jobs.status().waiting, 1);
    drop(active);
    drop(timeout_at(deadline(), next_job).await.unwrap().unwrap());
    assert_eq!(jobs.status().active, 0);
    assert_eq!(jobs.status().waiting, 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn expired_websocket_job_closes_without_starting_a_channel() {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_time_ms: Some(100.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let occupied = jobs.ask().await.unwrap();
    let (address, task) = queued_listener(running.handle(), settings.clone(), jobs.clone()).await;
    let mut socket = connect(address, &query_string("responder", 0, "")).await;
    assert!(matches!(
        timeout_at(deadline(), task).await.unwrap().unwrap(),
        Err(ws::Error::Startup)
    ));
    expect_close(&mut socket, 1000).await;
    assert_eq!(jobs.status().active, 1);
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    drop(occupied);
    let next_job = timeout_at(deadline(), jobs.ask()).await.unwrap().unwrap();
    drop(next_job);
    assert_eq!(jobs.status().active, 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn websocket_jobs_queue_gates_startup_and_releases_on_ack_rejection_and_cancel() {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let occupied = jobs.ask().await.unwrap();
    let (address, first) = queued_listener(node.clone(), settings.clone(), jobs.clone()).await;
    let mut socket = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    waiting(&jobs, 1).await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);

    let (address, rejected) = queued_listener(node.clone(), settings.clone(), jobs.clone()).await;
    let mut rejected_socket = connect(address, &query_string("responder", 0, "")).await;
    assert!(matches!(
        timeout_at(deadline(), rejected).await.unwrap().unwrap(),
        Err(ws::Error::Startup)
    ));
    expect_close(&mut rejected_socket, 1000).await;
    assert_eq!(jobs.status().active, 1);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    drop(rejected_socket);
    assert_eq!(jobs.status().waiting, 1);
    drop(occupied);
    assert_eq!(next(&mut socket).await["params"]["data"]["event"], "fsm_up");
    assert_eq!(
        jobs.status().active,
        0,
        "FSM acknowledgement releases job while WebSocket remains connected"
    );
    assert_eq!(settings.admission.admitted().unwrap(), 1);

    let occupied = jobs.ask().await.unwrap();
    let (address, cancelled) = queued_listener(node.clone(), settings.clone(), jobs.clone()).await;
    let cancelled_socket = connect(address, &query_string("responder", 0, "")).await;
    waiting(&jobs, 1).await;
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(settings.admission.admitted().unwrap(), 1);
    drop(cancelled_socket);
    drop(occupied);

    let (address, bad) = queued_listener(node.clone(), settings.clone(), jobs.clone()).await;
    let invalid = query_string("responder", 0, "")
        .replace("initiator_amount=1000000000000000", "initiator_amount=-1");
    let bad_socket = connect(address, &invalid).await;
    assert!(matches!(
        timeout_at(deadline(), bad).await.unwrap().unwrap(),
        Err(ws::Error::Fresh(_))
    ));
    drop(bad_socket);
    assert_eq!(jobs.status().active, 0);
    socket.close(None).await.unwrap();
    finish(first).await;
    node.request_shutdown();
    running.wait().await.unwrap();
    manager.shutdown().await;
    owner.shutdown().await;
    assert_eq!(jobs.status().active, 0);
    assert_eq!(jobs.status().waiting, 0);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
}

#[tokio::test]
async fn channel_limit_sends_error_then_normal_close_before_releasing_job() {
    use ae_channels::admission::Error::ChannelCountLimitExceeded;
    use ae_node::channels::startup::fresh::AdmissionError;
    use futures_util::FutureExt;

    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let (manager, mut settings) = settings();
    settings.admission = Admission::new(1, 2);
    let existing = settings.admission.admit_new().unwrap();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let occupied = jobs.ask().await.unwrap();
    let (address, task) = queued_listener(running.handle(), settings.clone(), jobs.clone()).await;
    let mut denied = connect(address, &query_string("initiator", 1, "")).await;
    waiting(&jobs, 1).await;

    // Keep the native stop timer pending while the client reads the error.
    tokio::time::pause();
    drop(occupied);
    let response = tokio::spawn(async move {
        let value = next(&mut denied).await;
        (denied, value)
    });
    let start = std::time::Instant::now();
    while !response.is_finished() {
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::task::yield_now().await;
    }
    let (mut denied, value) = response.await.unwrap();
    assert_eq!(
        value,
        json!({
            "jsonrpc":"2.0", "version":1, "id":null, "channel_id":null,
            "error":{"code":-32603, "message":"Internal error", "request":{}}
        })
    );
    assert_eq!(settings.admission.admitted().unwrap(), 1);
    assert_eq!(jobs.status().active, 1);
    assert!(!task.is_finished());
    let next_job = jobs.ask();
    tokio::pin!(next_job);
    assert!(next_job.as_mut().now_or_never().is_none());
    assert_eq!(jobs.status().waiting, 1);

    // The server sends the close and releases capacity even if the client
    // has not polled the close frame or acknowledged it.
    tokio::time::advance(Duration::from_millis(2)).await;
    tokio::time::resume();
    let result = timeout_at(deadline(), task).await.unwrap().unwrap();
    assert!(
        matches!(result, Err(ws::Error::Fresh(ref error)) if matches!(
            error.as_ref(), StartError::Admission(AdmissionError::Admission(ChannelCountLimitExceeded))
        )),
        "{result:?}"
    );
    let granted = timeout_at(deadline(), next_job).await.unwrap().unwrap();
    assert_eq!(jobs.status().waiting, 0);
    expect_close(&mut denied, 1000).await;
    drop(granted);
    assert_eq!(jobs.status().active, 0);
    assert_eq!(settings.admission.admitted().unwrap(), 1);
    drop(existing);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert!(running.shutdown().await.unwrap().status().joined);
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn websocket_clients_fund_and_update_using_only_jsonrpc_frames() {
    funding_and_update(false).await;
}
#[tokio::test]
async fn configured_websocket_clients_fund_and_update_through_node_owned_services() {
    funding_and_update(true).await;
}
async fn funding_and_update(configured: bool) {
    let lab = Lab::new();
    let (mut running, profile, _) = launch_mode(&lab, configured).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let channel = if configured {
        let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
        reserved.local_addr().unwrap()
    } else {
        manager.pin("127.0.0.1:0".parse().unwrap()).unwrap()
    };
    let servers = if configured {
        Some(
            running
                .listen_configured_http(Default::default(), None)
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let settings = Arc::new(settings);
    let count = Arc::new(AtomicUsize::new(0));
    let (address, task_b) = if let Some(servers) = &servers {
        (servers[4].status().address, None)
    } else {
        let (address, task) = listener(
            node.clone(),
            settings.clone(),
            count.clone(),
            Default::default(),
        )
        .await;
        (address, Some(task))
    };
    let mut b = connect(
        address,
        &query_string("responder", channel.port(), "&keep_running=false"),
    )
    .await;
    let up = next(&mut b).await;
    assert_eq!(up["params"]["data"]["event"], "fsm_up");
    assert_eq!(count.load(Ordering::SeqCst), 0);
    send(
        &mut b,
        json!({"jsonrpc":"2.0","id":1,"method":"channels.get.balances","params":{"accounts":[]}}),
    )
    .await;
    assert_eq!(next(&mut b).await["error"]["data"][0]["code"], 108);
    let (address, task_a) = if let Some(servers) = &servers {
        (servers[4].status().address, None)
    } else {
        let (address, task) = listener(
            node.clone(),
            settings.clone(),
            count.clone(),
            Config {
                output_bytes: 64 << 20,
                ..Default::default()
            },
        )
        .await;
        (address, Some(task))
    };
    let mut a = connect(
        address,
        &query_string("initiator", channel.port(), "&keep_running=false"),
    )
    .await;
    assert_eq!(next(&mut a).await["params"]["data"]["event"], "fsm_up");
    sign(
        &mut a,
        "channels.sign.initiator_sign",
        "channels.initiator_sign",
        &profile,
        false,
    )
    .await;
    sign(
        &mut b,
        "channels.sign.responder_sign",
        "channels.responder_sign",
        &profile,
        true,
    )
    .await;
    event(&mut a, "channels.on_chain_tx").await;
    event(&mut b, "channels.on_chain_tx").await;
    crate::family::http::channels::watcher::mine(&node, Kind::Micro).await;
    crate::family::http::channels::watcher::mine(&node, Kind::Key).await;
    event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    let from = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let to = api::encode(ApiType::AccountPubkey, responder().public_key().as_ref());
    send(&mut a,json!({"jsonrpc":"2.0","id":2,"method":"channels.update.new","params":{"from":from,"to":to,"amount":1}})).await;
    let reply = next(&mut a).await;
    assert_eq!(reply["id"], 2, "{reply}");
    assert_eq!(reply["result"], "ok", "{reply}");
    sign(
        &mut a,
        "channels.sign.update",
        "channels.update",
        &profile,
        false,
    )
    .await;
    sign(
        &mut b,
        "channels.sign.update_ack",
        "channels.update_ack",
        &profile,
        true,
    )
    .await;
    event(&mut a, "channels.update").await;
    event(&mut b, "channels.update").await;
    send(&mut a,json!({"jsonrpc":"2.0","id":3,"method":"channels.get.balances","params":{"accounts":[from,from,to]}})).await;
    let value = next(&mut a).await;
    assert_eq!(
        value["result"].as_array().unwrap().len(),
        5,
        "duplicate-key Cartesian join"
    );
    assert_eq!(value["result"][0]["balance"], 999999999999989u64);
    assert_eq!(value["result"][4]["balance"], 2000000000000011u64);
    send(
        &mut a,
        json!({"jsonrpc":"2.0","id":4,"method":"channels.get.offchain_state","params":{}}),
    )
    .await;
    assert!(next(&mut a).await["result"]["signed_tx"].is_string());
    // A history fetch must survive a mixed batch even when the socket
    // allows more data than the history serializer can retain.
    send(
        &mut a,
        json!([
            {"jsonrpc":"2.0","id":5,"method":"channels.history.fetch","params":{"n":1}},
            {"jsonrpc":"2.0","id":6,"method":"channels.system","params":{"action":"ping"}}
        ]),
    )
    .await;
    let batch = next(&mut a).await;
    assert_eq!(batch.as_array().unwrap().len(), 2);
    assert_eq!(batch[0]["id"], 5);
    assert_eq!(batch[0]["result"].as_array().unwrap().len(), 1);
    assert_eq!(batch[1]["id"], 6);
    assert_eq!(batch[1]["result"]["tag"], "pong");
    a.close(None).await.unwrap();
    b.close(None).await.unwrap();
    if let Some(task) = task_a {
        finish(task).await;
    }
    if let Some(task) = task_b {
        finish(task).await;
    }
    node.request_shutdown();
    running.wait().await.unwrap();
    manager.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(node.channels().unwrap().joined);
    if let Some(servers) = servers {
        assert!(servers.iter().all(|h| h.status().joined));
    }
}

#[tokio::test]
async fn websocket_frames_preserve_silent_decode_batches_ping_and_owned_cancellation() {
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let count = Arc::new(AtomicUsize::new(0));
    let (address, task) = listener(
        node.clone(),
        settings.clone(),
        count.clone(),
        Config {
            idle_timeout: Duration::from_millis(250),
            output_bytes: 1024,
            query_bytes: 1024,
            ..Default::default()
        },
    )
    .await;
    let mut socket = connect(
        address,
        &query_string("responder", 0, "&keep_running=false"),
    )
    .await;
    next(&mut socket).await;
    let pings: Vec<_> = (1..=4)
        .map(|id| json!({"jsonrpc":"2.0","id":id,"method":"channels.system","params":{"action":"ping"}}))
        .collect();
    send(&mut socket, json!(pings)).await;
    let batch = next(&mut socket).await;
    let batch = batch.as_array().unwrap();
    assert_eq!(batch.len(), 4);
    for (index, reply) in batch.iter().enumerate() {
        assert_eq!(reply["id"], index + 1);
        assert_eq!(reply["result"]["tag"], "pong");
    }
    socket.send(Message::text("{")).await.unwrap();
    socket
        .send(Message::binary(b"ignored".to_vec()))
        .await
        .unwrap();
    socket
        .send(Message::Ping(b"ping".to_vec().into()))
        .await
        .unwrap();
    assert_eq!(
        timeout_at(deadline(), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Message::Pong(b"ping".to_vec().into())
    );
    send(
        &mut socket,
        json!([
            {"jsonrpc":"2.0","id":1,"method":"channels.system","params":{"action":"ping"}},
            {"jsonrpc":"2.0","id":2,"method":"channels.get.balances","params":{"accounts":[]}}
        ]),
    )
    .await;
    let replies = next(&mut socket).await;
    assert_eq!(replies[0]["result"]["tag"], "pong");
    assert_eq!(replies[1]["error"]["data"][0]["code"], 108);
    // One masked frame arriving in pieces takes longer than the idle timeout.
    // Each TCP read must reset the clock before a complete message exists.
    use tokio::io::AsyncWriteExt;
    let payload =
        br#"{"jsonrpc":"2.0","id":9,"method":"channels.system","params":{"action":"ping"}}"#;
    assert!(payload.len() < 126);
    let mask = [1, 2, 3, 4];
    let mut raw = vec![0x81, 0x80 | payload.len() as u8];
    raw.extend_from_slice(&mask);
    raw.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    for part in raw.chunks(20) {
        socket.get_mut().write_all(part).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(next(&mut socket).await["id"], 9);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The retained runtime owns cleanup even when the socket task is aborted.
    node.request_shutdown();
    running.wait().await.unwrap();
    manager.shutdown().await;
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert_eq!(count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn websocket_matches_decoded_channel_paths_before_startup() {
    use tokio_tungstenite::tungstenite::Error as SocketError;

    let lab = Lab::new();
    let (mut running, _, _) = launch_mode(&lab, true).await;
    let address = running
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap()[4]
        .status()
        .address;
    let query = query_string("responder", 0, "&keep_running=false&slogan=hello%20world");
    for (path, expected) in [
        ("/ch%61nnel", 101),
        ("/%63hannel/", 101),
        ("/channel/.", 101),
        ("/channel%2F", 404),
        ("/channel//", 404),
        ("/channel%", 400),
        ("/channel", 101),
    ] {
        let stream = TcpStream::connect(address).await.unwrap();
        let url = format!("ws://{address}{path}?{query}");
        let response = timeout_at(deadline(), tokio_tungstenite::client_async(url, stream))
            .await
            .unwrap();
        match response {
            Ok((mut socket, response)) => {
                assert_eq!(response.status().as_u16(), expected, "{path}");
                let up = next(&mut socket).await;
                assert_eq!(up["params"]["data"]["event"], "fsm_up", "{path}");
                send(
                    &mut socket,
                    json!({"jsonrpc":"2.0","id":1,"method":"channels.system","params":{"action":"ping"}}),
                )
                .await;
                assert_eq!(next(&mut socket).await["result"]["tag"], "pong", "{path}");
                socket.close(None).await.unwrap();
            }
            Err(SocketError::Http(response)) => {
                assert_eq!(response.status().as_u16(), expected, "{path}");
                assert!(response.body().as_ref().is_none_or(Vec::is_empty));
            }
            Err(error) => panic!("{path} {error}"),
        }
    }
    let node = running.handle();
    assert!(running.shutdown().await.unwrap().status().joined);
    let status = node.channels().unwrap();
    assert_eq!(
        (status.admitted, status.websockets, status.jobs.active),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn websocket_rejects_wrong_routes_oversized_headers_and_slow_upgrades_before_admission() {
    use tokio::io::AsyncWriteExt;
    let lab = Lab::new();
    let (running, _, _) = launch(&lab).await;
    let node = running.handle();
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let count = Arc::new(AtomicUsize::new(0));
    let (address, task) = listener(
        node.clone(),
        settings.clone(),
        count.clone(),
        Default::default(),
    )
    .await;
    let stream = TcpStream::connect(address).await.unwrap();
    assert!(
        tokio_tungstenite::client_async(format!("ws://{address}/wrong"), stream)
            .await
            .is_err()
    );
    assert!(
        timeout_at(deadline(), task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    for oversized in [false, true] {
        let config = Config {
            header_bytes: 1024,
            handshake_timeout: Duration::from_millis(50),
            ..Default::default()
        };
        let (address, task) = listener(node.clone(), settings.clone(), count.clone(), config).await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        let bytes = if oversized {
            format!(
                "GET /channel HTTP/1.1\r\nHost: localhost\r\nX-Padding: {}",
                "A".repeat(2048)
            )
            .into_bytes()
        } else {
            b"GET /channel HTTP/1.1\r\n".to_vec()
        };
        stream.write_all(&bytes).await.unwrap();
        let outcome = timeout_at(deadline(), task).await.unwrap().unwrap();
        if oversized {
            assert!(matches!(outcome, Err(ws::Error::Transport(error))
                if matches!(*error, tokio_tungstenite::tungstenite::Error::Io(ref io)
                    if io.kind()==std::io::ErrorKind::InvalidData)));
        } else {
            assert!(matches!(outcome, Err(ws::Error::Timeout)));
        }
    }
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    node.request_shutdown();
    running.wait().await.unwrap();
    manager.shutdown().await;
}
