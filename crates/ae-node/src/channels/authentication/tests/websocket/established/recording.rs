use super::*;
use ae_channels::diagnostics::recording::Limits;
use std::collections::{BTreeMap, BTreeSet};
mod restored;

async fn recorded(abi: u64, limits: Limits) -> Established {
    let row = Established::native_row(abi);
    let fixture = Fixture::from_row(&row, false).await;
    fixture
        .node
        .handle
        .information
        .channel_services
        .recording()
        .start(limits)
        .unwrap();
    Established::with_fixture(
        row,
        fixture,
        Duration::from_secs(10),
        false,
        [1000, 2000],
        ("plain", 1),
    )
    .await
}
fn export(control: &crate::channels::recording::Control, suffix: &str) -> Vec<J> {
    control.stop().unwrap();
    let file = std::env::temp_dir().join(format!(
        "channel-lifecycle-{}-{suffix}.ndjson",
        std::process::id()
    ));
    control.save(&file).unwrap();
    let bytes = std::fs::read_to_string(&file).unwrap();
    std::fs::remove_file(file).unwrap();
    bytes
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn configured_ga_channel_records_phases_frontends_and_listener_ownership() {
    for abi in [1, 3] {
        let mut world = recorded(abi, Limits::default()).await;
        let application = world
            .world
            .fixture
            .node
            .handle
            .information
            .channel_services
            .clone();
        let mut owners = [
            world.owner(Role::Initiator).handle().clone(),
            world.owner(Role::Responder).handle().clone(),
        ];
        let owner_ids: BTreeSet<_> = owners.iter().map(|o| o.id().trace_id()).collect();
        ping(&mut world.world.a).await;
        let signed = world.begin().await;
        signature(&mut world.world.a, "channels.update", &signed).await;
        world.complete().await;
        for owner in &owners {
            owner.stop();
        }
        closed(&mut world.world.a).await;
        closed(&mut world.world.b).await;
        timeout_at(deadline(), async {
            for owner in &mut owners {
                while owner.phase() != service::Phase::Finished {
                    owner.changed().await.unwrap();
                }
            }
            while world
                .world
                .fixture
                .node
                .handle
                .channels()
                .unwrap()
                .websockets
                != 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let rows = export(application.recording(), &abi.to_string());
        assert_eq!(rows[0]["version"], 2);
        assert_eq!(rows[0]["stop"], "requested");
        assert_eq!(rows.last().unwrap()["complete"], true);
        let records = &rows[1..rows.len() - 1];
        let mut sources: BTreeMap<u64, (&str, Vec<&J>)> = BTreeMap::new();
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record["sequence"], i);
            let event = &record["event"];
            let component = event["component"].as_str().unwrap_or("peer");
            let source = record["source"].as_u64().unwrap();
            assert!(source > 0);
            let entry = sources.entry(source).or_insert((component, vec![]));
            assert_eq!(entry.0, component, "source reused across components");
            entry.1.push(event);
        }
        assert!(records.windows(2).all(|r| {
            r[0]["elapsed_ns"]
                .as_str()
                .unwrap()
                .parse::<u128>()
                .unwrap()
                <= r[1]["elapsed_ns"]
                    .as_str()
                    .unwrap()
                    .parse::<u128>()
                    .unwrap()
        }));
        let services: Vec<_> = sources
            .values()
            .filter(|(component, _)| *component == "service")
            .collect();
        assert_eq!(services.len(), 2);
        for (_, events) in services {
            let states: Vec<_> = events
                .iter()
                .map(|e| e["fields"]["to"].as_str().unwrap())
                .collect();
            assert_eq!(states, ["funding", "updates", "finished"]);
            let owner = events[0]["fields"]["owner"].as_u64().unwrap();
            assert!(owner_ids.contains(&owner));
            assert!(events.iter().all(|e| e["fields"]["owner"] == owner));
            assert!(events[0]["fields"]["from"].is_null());
            assert_eq!(events[1]["fields"]["from"], "funding");
            assert_eq!(events[2]["fields"]["from"], "updates");
        }
        let frontends: Vec<_> = sources
            .values()
            .filter(|(component, _)| *component == "websocket")
            .collect();
        assert_eq!(frontends.len(), 2);
        let mut signing = BTreeSet::new();
        let mut ping_roundtrip = false;
        for (_, events) in frontends {
            assert_eq!(events[0]["name"], "started");
            assert_eq!(events[1]["name"], "upgraded");
            assert_eq!(events[2]["name"], "attached");
            assert!(owner_ids.contains(&events[2]["fields"]["owner"].as_u64().unwrap()));
            assert_eq!(events.last().unwrap()["name"], "returned");
            let sign = events
                .windows(3)
                .find(|items| {
                    items[0]["name"] == "process_from_fsm" && items[0]["fields"]["kind"] == "sign"
                })
                .unwrap();
            let tag = match sign[0]["fields"]["tag"].as_str().unwrap() {
                "create_tx" => "initiator_sign",
                "funding_created" => "responder_sign",
                other => panic!("unexpected opening tag {other}"),
            };
            assert!(signing.insert(tag));
            assert_eq!(sign[0]["fields"].as_object().unwrap().len(), 3);
            assert_eq!(sign[1]["name"], "notify");
            assert_eq!(sign[1]["fields"], json!({"action":"sign","tag":tag}));
            assert_eq!(sign[2]["name"], "send_admitted");
            let wire: J = serde_json::from_str(sign[2]["fields"].as_str().unwrap()).unwrap();
            assert_eq!(wire["method"], format!("channels.sign.{tag}"));
            let texts: Vec<_> = events
                .iter()
                .filter_map(|e| {
                    e["fields"].as_str().map(|s| {
                        (
                            e["name"].as_str().unwrap(),
                            serde_json::from_str::<J>(s).unwrap(),
                        )
                    })
                })
                .collect();
            if texts
                .iter()
                .any(|(name, value)| *name == "receive" && value["id"] == "ping")
            {
                assert!(texts.iter().any(|(name, value)| *name == "send_admitted"
                    && value["id"] == "ping"
                    && value["result"]["tag"] == "pong"));
                ping_roundtrip = true;
            }
        }
        assert_eq!(signing.len(), 2);
        assert!(ping_roundtrip);
        let listeners: Vec<_> = sources
            .values()
            .filter(|(component, _)| *component == "listener")
            .collect();
        assert_eq!(listeners.len(), 1);
        let events = &listeners[0].1;
        assert_eq!(events[0]["name"], "bound");
        assert_eq!(events[1]["name"], "started");
        assert!(
            events
                .iter()
                .any(|e| e["name"] == "connection_accepted" && e["fields"]["admitted"] == true)
        );
        assert!(
            events
                .iter()
                .any(|e| e["name"] == "connection_released" && e["fields"]["handed_off"] == true)
        );
        assert_eq!(events.last().unwrap()["name"], "finished");
        assert_eq!(events.last().unwrap()["fields"]["pending"], 0);
        assert_eq!(sources.values().filter(|(c, _)| *c == "peer").count(), 2);
        world.stop().await;
    }
}

#[tokio::test]
async fn full_lifecycle_recording_leaves_websocket_requests_and_ga_updates_running() {
    // The fixture reserves the real listener before the responder connects.
    // Fill the recorder both at bind and at WebSocket startup.
    let expected = [
        ("listener", "bound"),
        ("listener", "started"),
        ("websocket", "started"),
    ];
    for records in [1, expected.len()] {
        let mut world = recorded(
            3,
            Limits {
                records,
                ..Default::default()
            },
        )
        .await;
        let application = world
            .world
            .fixture
            .node
            .handle
            .information
            .channel_services
            .clone();
        assert_eq!(application.recording().status()["stop"], "record_limit");
        ping(&mut world.world.a).await;
        let before = world.state().await;
        let signed = world.begin().await;
        signature(&mut world.world.a, "channels.update", &signed).await;
        world.complete().await;
        assert_ne!(world.state().await, before);
        let rows = export(application.recording(), "full");
        assert_eq!(rows.len(), records + 2);
        assert_eq!(rows[0]["stop"], "record_limit");
        for (row, (component, name)) in rows[1..=records].iter().zip(expected) {
            assert_eq!(row["event"]["component"], component);
            assert_eq!(row["event"]["name"], name);
        }
        world.stop().await;
    }
}

#[tokio::test]
async fn established_websocket_records_process_request_in_batch_order_after_unpack() {
    let mut world = Established::new(3).await;
    let control = world
        .world
        .fixture
        .node
        .handle
        .information
        .channel_services
        .recording();
    let socket = &mut world.world.a;
    ping(socket).await;
    control.start(Limits::default()).unwrap();

    let first =
        json!({"jsonrpc":"2.0","id":1,"method":"channels.system","params":{"action":"ping"}});
    // One invalid envelope cancels the entire batch before process_request.
    send(socket, json!([first, {"jsonrpc":"2.0"}])).await;
    let boundary = "é".repeat(32);
    let batch = json!([
        first,
        {"jsonrpc":"2.0","id":null,"method":boundary},
        {"jsonrpc":"2.0","id":3,"method":"channels.history.fetch","params":null},
        {"jsonrpc":"2.0","id":4,"method":format!("{boundary}x")},
        {"jsonrpc":"2.0","id":5,"method":{}},
        {"jsonrpc":"2.0","id":6,"method":"channels.system","params":{"action":"ping"}}
    ]);
    send(socket, batch.clone()).await;
    let response = next(socket).await;
    // The history callback has no reply. Both pings and all three
    // unhandled methods still return their normal responses.
    assert_eq!(response.as_array().unwrap().len(), 5);
    for (n, id) in [(0usize, 1), (4, 6)] {
        assert_eq!(response[n]["id"], id);
        assert_eq!(response[n]["result"]["tag"], "pong");
    }
    for (n, i) in [(1usize, 1usize), (2, 3), (3, 4)] {
        assert_eq!(response[n]["error"]["code"], -32601);
        assert_eq!(response[n]["error"]["request"], batch[i]);
    }
    send(
        socket,
        json!({"jsonrpc":"2.0","method":"channels.system","params":{"action":"ping"}}),
    )
    .await;
    assert_eq!(next(socket).await["method"], "channels.system.pong");

    let rows = export(control, "process-request");
    let events: Vec<_> = rows
        .iter()
        .filter(|row| row["event"]["component"] == "websocket")
        .collect();
    assert_eq!(events.len(), 21);
    assert!(
        events
            .iter()
            .all(|row| row["source"] == events[0]["source"])
    );
    let names: Vec<_> = events
        .iter()
        .map(|row| row["event"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names[..2], ["receive", "receive"]);
    assert!(names[2..8].iter().all(|name| *name == "process_request"));
    assert_eq!(
        names[8..],
        [
            "reply",
            "reply",
            "reply",
            "reply",
            "reply",
            "reply",
            "send_admitted",
            "receive",
            "process_request",
            "reply",
            "reply",
            "notify",
            "send_admitted"
        ]
    );
    let expected = [
        (Some("channels.system"), Some(15)),
        (Some(boundary.as_str()), Some(64)),
        (Some("channels.history.fetch"), Some(22)),
        (None, Some(65)),
        (None, None),
        (Some("channels.system"), Some(15)),
    ];
    for (i, (method, bytes)) in expected.into_iter().enumerate() {
        assert_eq!(
            events[i + 2]["event"]["fields"],
            json!({
                "index":i,"batch_size":6,"method":method,"method_bytes":bytes,"has_id":true
            })
        );
    }
    assert_eq!(
        events[16]["event"]["fields"],
        json!({
            "index":0,"batch_size":1,"method":"channels.system","method_bytes":15,"has_id":false
        })
    );

    assert_eq!(events[8]["event"]["fields"], json!({"kind":"list"}));
    for (offset, (index, kind)) in [
        (0, "item"),
        (1, "error"),
        (3, "error"),
        (4, "error"),
        (5, "item"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            events[9 + offset]["event"]["fields"],
            json!({"kind":kind,"index":index,"has_id":true})
        );
    }
    assert_eq!(events[17]["event"]["fields"], json!({"kind":"list"}));
    assert_eq!(
        events[18]["event"]["fields"],
        json!({"kind":"item","index":0,"has_id":false})
    );
    assert_eq!(
        events[19]["event"]["fields"],
        json!({"action":"system","tag":"pong"})
    );

    // Hitting the limit at the first item must not interrupt the second.
    control.clear().unwrap();
    control
        .start(Limits {
            records: 2,
            ..Default::default()
        })
        .unwrap();
    send(socket, json!([first, batch[5]])).await;
    let reply = next(socket).await;
    assert_eq!(reply[0]["id"], 1);
    assert_eq!(reply[1]["id"], 6);
    let rows = export(control, "process-request-limit");
    assert_eq!(rows[0]["stop"], "record_limit");
    assert_eq!(rows[1]["event"]["name"], "receive");
    assert_eq!(rows[2]["event"]["name"], "process_request");
    assert_eq!(rows[2]["event"]["fields"]["index"], 0);
    world.stop().await;
}

#[tokio::test]
async fn websocket_reply_callbacks_stop_at_formatter_failure_and_preserve_implicit_ids() {
    let mut world = Established::new(3).await;
    let control = world
        .world
        .fixture
        .node
        .handle
        .information
        .channel_services
        .recording();
    let socket = &mut world.world.a;
    ping(socket).await;
    control.start(Limits::default()).unwrap();
    let history = json!({"jsonrpc":"2.0","method":"channels.history.fetch","params":null});
    send(socket, history.clone()).await;
    send(
        socket,
        json!([
            {"jsonrpc":"2.0","method":"channels.history.fetch","params":null,"id":1},
            history,
            {"jsonrpc":"2.0","method":"channels.history.fetch","params":null,"id":null}
        ]),
    )
    .await;
    let ok = next(socket).await;
    assert_eq!(ok.as_array().unwrap().len(), 2);
    assert_eq!(ok[0]["id"], 1);
    assert_eq!(ok[1].get("id"), Some(&J::Null));
    assert_eq!(ok[0]["result"], "ok");
    assert_eq!(ok[1]["result"], "ok");

    // The missing tx_hash error mapping drops the frame, even though the
    // first item already entered notify/2. The following ping still works.
    send(socket,json!([
        {"jsonrpc":"2.0","method":"channels.system","params":{"action":"ping"}},
        {"jsonrpc":"2.0","method":"channels.assume_minimum_depth","params":{"tx_hash":"invalid"}},
        {"jsonrpc":"2.0","id":3,"method":"channels.system","params":{"action":"ping"}}
    ])).await;
    ping(socket).await;
    let rows = export(control, "reply-callbacks");
    let events: Vec<_> = rows
        .iter()
        .map(|row| &row["event"])
        .filter(|e| e["component"] == "websocket")
        .collect();
    let steps: Vec<_> = events
        .iter()
        .map(|e| {
            if e["name"] == "reply" {
                e["fields"]["kind"].as_str().unwrap()
            } else {
                e["name"].as_str().unwrap()
            }
        })
        .collect();
    assert_eq!(
        steps,
        [
            "receive",
            "process_request",
            "no_reply",
            "receive",
            "process_request",
            "process_request",
            "process_request",
            "no_reply",
            "list",
            "item",
            "item",
            "send_admitted",
            "receive",
            "process_request",
            "process_request",
            "process_request",
            "list",
            "item",
            "notify",
            "error",
            "receive",
            "process_request",
            "list",
            "item",
            "send_admitted"
        ]
    );
    assert_eq!(
        events[9]["fields"],
        json!({"kind":"item","index":0,"has_id":true})
    );
    assert_eq!(
        events[10]["fields"],
        json!({"kind":"item","index":2,"has_id":true})
    );
    assert_eq!(
        events[19]["fields"],
        json!({"kind":"error","index":1,"has_id":false})
    );
    world.stop().await;
}
