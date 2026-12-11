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
        let mut ping_roundtrip = false;
        for (_, events) in frontends {
            assert_eq!(events[0]["name"], "started");
            assert_eq!(events[1]["name"], "upgraded");
            assert_eq!(events[2]["name"], "attached");
            assert!(owner_ids.contains(&events[2]["fields"]["owner"].as_u64().unwrap()));
            assert_eq!(events.last().unwrap()["name"], "returned");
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
    let mut world = recorded(
        3,
        Limits {
            records: 1,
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
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["stop"], "record_limit");
    assert_eq!(rows[1]["event"]["component"], "websocket");
    assert_eq!(rows[1]["event"]["name"], "started");
    world.stop().await;
}
