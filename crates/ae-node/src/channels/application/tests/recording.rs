use super::*;
use crate::admin::{Arguments, Listener, Response, execute};
use ae_channels::{
    codec::Message,
    opening::{self, Accepted, Preference, Setup, Terms},
    routing::Initiator,
};
use serde_json::{Value, json};
use std::{ffi::OsString, os::unix::fs::PermissionsExt, path::Path};

mod socket {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/common/admin_socket.rs"
    ));
}

async fn command(path: &Path, args: &[&str]) -> Response {
    let args = [
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("channels"),
        OsString::from("trace"),
    ]
    .into_iter()
    .chain(args.iter().map(OsString::from));
    timeout_at(deadline(), execute(Arguments::parse(args).unwrap()))
        .await
        .unwrap()
        .unwrap()
}
async fn ok(path: &Path, args: &[&str]) -> Value {
    let response = command(path, args).await;
    assert!(response.success, "{}", response.text);
    serde_json::from_str(&response.text).unwrap()
}
async fn pair(settings: &Settings) -> (Accepted, Accepted) {
    let setup = Setup {
        chain_hash: [9; 32],
        minimum_depth: Preference::default(),
        terms: Terms {
            initiator: [11; 32],
            responder: [12; 32],
            initiator_amount: 100.into(),
            responder_amount: 100.into(),
            push_amount: 0.into(),
            channel_reserve: 1.into(),
            lock_period: 5.into(),
        },
    };
    let responder = opening::Responder::listen(
        "127.0.0.1:0".parse().unwrap(),
        Initiator::Exact([11; 32]),
        setup.clone(),
        &settings.admission,
        &settings.listeners,
        &settings.router,
        settings.transport.clone(),
    )
    .unwrap();
    let (a, b) = tokio::join!(
        opening::connect(
            responder.local_addr(),
            [13; 32],
            setup,
            &settings.admission,
            settings.budget.clone(),
            settings.transport.clone(),
            deadline()
        ),
        responder.wait(|_| async { Ok(true) }, deadline())
    );
    (a.unwrap(), b.unwrap())
}
async fn send(a: &Accepted, b: &mut Accepted, byte: u8) {
    let message = Message::Inband {
        channel_id: &[5; 32],
        from: &[11; 32],
        to: &[12; 32],
        info: &[byte; 256],
    };
    timeout_at(
        deadline(),
        a.sender().try_send(&message, deadline()).unwrap().wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        timeout_at(deadline(), b.receive())
            .await
            .unwrap()
            .unwrap()
            .message()
            .unwrap(),
        message
    );
}
fn read(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[tokio::test]
async fn admin_records_existing_and_new_configured_transports_exports_and_closes_with_owner() {
    let node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let settings = &application.0.settings;
    let budget = settings.budget.available();
    let dir = std::env::temp_dir().join(format!("ae-channel-trace-admin-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket_directory = socket::Directory::new();
    let socket = socket_directory.path();
    let server = Listener::bind(&socket).unwrap().start(node.handle.clone());
    let (a, mut b) = pair(settings).await;
    send(&a, &mut b, 30).await;
    assert_eq!(ok(&socket, &["status"]).await["state"], "idle");
    assert!(!command(&socket, &["start", "-t", "0"]).await.success);
    assert_eq!(ok(&socket, &["status"]).await["generation"], 0);
    assert_eq!(ok(&socket, &["start"]).await["generation"], 1);
    ok(&socket, &["marker", "ordinary capture"]).await;
    let (c, mut d) = pair(settings).await;
    send(&a, &mut b, 31).await;
    send(&c, &mut d, 32).await;
    let stopped = ok(&socket, &["stop"]).await;
    assert!(stopped["records"].as_u64().unwrap() > 9);
    assert_eq!(ok(&socket, &["stop"]).await, stopped);
    send(&a, &mut b, 33).await;
    let file = dir.join("first.ndjson");
    let saved = ok(&socket, &["save", file.to_str().unwrap()]).await;
    assert_eq!(saved["complete"], true);
    assert_eq!(saved["bytes"], std::fs::metadata(&file).unwrap().len());
    let bytes = std::fs::read(&file).unwrap();
    assert!(
        !command(&socket, &["save", file.to_str().unwrap()])
            .await
            .success
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert_eq!(ok(&socket, &["status"]).await, stopped);
    let rows = read(&file);
    assert_eq!(rows.len() as u64, stopped["records"].as_u64().unwrap() + 2);
    assert_eq!(rows[0]["records"], stopped["records"]);
    assert_eq!(
        rows.last().unwrap(),
        &json!({"complete":true,"records":stopped["records"]})
    );
    let events = &rows[1..rows.len() - 1];
    assert_eq!(
        events
            .iter()
            .filter(|r| !r["event"]["message"].is_null())
            .count(),
        8
    );
    assert_eq!(
        events
            .iter()
            .filter(|r| !r["event"]["marker"].is_null())
            .count(),
        1
    );
    let sources: std::collections::BTreeSet<_> = events
        .iter()
        .filter(|r| !r["event"]["message"].is_null())
        .filter_map(|r| r["source"].as_u64().filter(|n| *n > 0))
        .collect();
    assert_eq!(sources.len(), 4);
    for (i, r) in events.iter().enumerate() {
        assert_eq!(r["sequence"], i);
    }
    assert!(events.windows(2).all(|pair| {
        pair[0]["elapsed_ns"]
            .as_str()
            .unwrap()
            .parse::<u128>()
            .unwrap()
            <= pair[1]["elapsed_ns"]
                .as_str()
                .unwrap()
                .parse::<u128>()
                .unwrap()
    }));
    let messages: Vec<_> = events
        .iter()
        .filter(|r| r["event"]["message"]["tuple"][0]["atom"] == "inband_msg")
        .collect();
    assert_eq!(messages.len(), 4);
    for (event, byte) in messages.iter().zip([31, 31, 32, 32]) {
        let fields = event["event"]["message"]["tuple"][1]["map"]
            .as_array()
            .unwrap();
        let info = fields.iter().find(|v| v[0]["atom"] == "info").unwrap();
        assert_eq!(info[1]["binary"], hex::encode([byte; 256]));
    }
    let first_source = messages[0]["source"].clone();
    ok(&socket, &["clear"]).await;
    ok(&socket, &["start", "--records", "1"]).await;
    send(&a, &mut b, 34).await;
    assert_eq!(ok(&socket, &["status"]).await["stop"], "record_limit");
    send(&c, &mut d, 35).await;
    ok(&socket, &["stop"]).await;
    let second = dir.join("second.ndjson");
    ok(&socket, &["save", second.to_str().unwrap()]).await;
    let rows = read(&second);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1]["source"], first_source);
    assert_eq!(rows[0]["generation"], 2);
    tokio::join!(a.shutdown(), b.shutdown(), c.shutdown(), d.shutdown());
    assert_eq!(settings.budget.available(), budget);
    ok(&socket, &["clear"]).await;
    ok(&socket, &["start"]).await;
    ok(&socket, &["marker", "before node shutdown"]).await;
    node.stop().await;
    let final_status = application.recording().status();
    assert_eq!(final_status["closed"], true);
    assert_eq!(final_status["records"], 3);
    assert_eq!(final_status["completion"], "joined");
    assert_eq!(final_status["state"], "stopped");
    assert!(!command(&socket, &["start"]).await.success);
    assert_eq!(ok(&socket, &["status"]).await, final_status);
    assert_eq!(ok(&socket, &["stop"]).await, final_status);
    let final_file = dir.join("shutdown.ndjson");
    ok(&socket, &["save", final_file.to_str().unwrap()]).await;
    let final_rows = read(&final_file);
    assert_eq!(final_rows.len(), 5);
    assert_eq!(final_rows[1]["event"]["marker"], "before node shutdown");
    assert_eq!(final_rows[2]["event"]["name"], "closing");
    assert_eq!(final_rows[3]["event"]["fields"]["result"], "joined");
    assert_eq!(final_rows[4], json!({"complete":true,"records":3}));
    timeout_at(deadline(), server.join())
        .await
        .unwrap()
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

fn saved(control: &crate::channels::recording::Control, suffix: &str) -> Vec<Value> {
    let path = std::env::temp_dir().join(format!(
        "channel-completion-{}-{suffix}.ndjson",
        std::process::id()
    ));
    control.save(&path).unwrap();
    let rows = read(&path);
    std::fs::remove_file(path).unwrap();
    rows
}

#[tokio::test]
async fn shutdown_records_pending_frontend_cancellation_before_joined_completion() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let listeners = node
        .running
        .as_mut()
        .unwrap()
        .listen_configured_http(Default::default(), None)
        .await
        .unwrap();
    let frontend = &listeners[4];
    application.recording().start(Default::default()).unwrap();
    // A connected client has not sent its HTTP handshake yet. Shutdown must
    // cancel this owned frontend without waiting for the handshake timeout.
    let stream = TcpStream::connect(frontend.status().address).await.unwrap();
    timeout_at(deadline(), async {
        while application.recording().status()["records"] != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    node.stop().await;
    assert!(frontend.status().joined);
    assert_eq!(frontend.status().active, 0);
    assert!(application.joined());
    assert_eq!(application.recording().status()["completion"], "joined");
    let rows = saved(application.recording(), "frontend");
    let events: Vec<_> = rows[1..rows.len() - 1]
        .iter()
        .filter(|r| r["event"]["component"] == "websocket")
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["event"]["name"], "started");
    assert_eq!(events[1]["event"]["name"], "cancelled");
    assert_eq!(events[0]["source"], events[1]["source"]);
    let closing = rows
        .iter()
        .find(|r| r["event"]["component"] == "application" && r["event"]["name"] == "closing")
        .unwrap();
    assert!(closing["sequence"].as_u64().unwrap() < events[1]["sequence"].as_u64().unwrap());
    assert_eq!(rows[rows.len() - 2]["event"]["fields"]["result"], "joined");
    assert_eq!(rows[rows.len() - 2]["event"]["component"], "application");
    drop(stream);
}

#[tokio::test]
async fn retained_job_keeps_capture_draining_until_take_exit_proves_the_join() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    application.recording().start(Default::default()).unwrap();
    application
        .0
        .manager
        .pin("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let job = application.0.jobs.handle().ask().await.unwrap();
    node.handle.request_shutdown();
    timeout_at(deadline(), async {
        while node.handle.runtime_running() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(application.recording().status()["state"], "draining");
    assert_eq!(application.recording().status()["completion"], Value::Null);
    assert_eq!(application.status().unwrap().jobs.active, 1);
    assert!(!application.joined());
    assert!(node.handle.take_exit().is_none());
    assert_eq!(
        application.recording().marker("after close"),
        Err(crate::channels::recording::Error::Closed)
    );
    drop(job);
    let exit = timeout_at(deadline(), async {
        loop {
            if let Some(exit) = node.handle.take_exit() {
                break exit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(exit.status().joined);
    assert!(application.joined());
    assert_eq!(application.recording().status()["completion"], "joined");
    let before = application.recording().status();
    drop(node.running.take());
    assert_eq!(application.recording().status(), before);
    let rows = saved(application.recording(), "held-job");
    assert!(
        rows.iter()
            .any(|r| r["event"]["component"] == "listener" && r["event"]["name"] == "finished")
    );
    assert_eq!(rows[rows.len() - 2]["event"]["fields"]["result"], "joined");
    drop(exit);
}
