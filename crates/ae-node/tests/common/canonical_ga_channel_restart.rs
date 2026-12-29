// Recover a physical rollback and reimport the original signed tail. Every
// stop is observed by a new process before it accepts another block.
use super::*;

fn cuts(data: &J) -> Vec<usize> {
    let rows = data["blocks"].as_array().unwrap();
    let mut stops: Vec<_> = data["stages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|stage| {
            rows.iter()
                .position(|row| row["hash"] == stage["hash"])
                .unwrap()
                + 1
        })
        .collect();
    assert_eq!(stops, [1, 2, 3, 4, 6, 7, 8, 10, 11, 12, 188, 190, 192]);
    // After mutual close, return to the rejected same-round deposit. Its
    // authorization call survives but its channel event journal is empty.
    stops.splice(9..9, [6, 7, 8, 10, 11]);
    stops
}

async fn interrupt(profile: usize) {
    let (lab, _, chain) = Box::pin(replay_phases(
        fixture(crate::GA_CHANNEL),
        Protocol::Ceres,
        profile,
        None,
        false,
    ))
    .await;
    let data = &chain["ga_channel"];
    let stops = cuts(data);
    let name = format!("{}::open_stage", module_path!().split_once("::").unwrap().1);
    let rows = data["blocks"].as_array().unwrap();
    let mut previous = rows.len();
    let mut revision = chain["blocks"].as_array().unwrap().len() + previous;
    for step in 0..=stops.len() {
        let next = stops.get(step).copied().unwrap_or(previous);
        // Each rollback commits one change, each reattached block another.
        revision += if next < previous { 1 } else { next - previous };
        let status = restart_child::run_stage(&lab, &name, [profile, previous, step], stops.len());
        assert_eq!(status.tip, Some(hash(&rows[next - 1]["hash"])));
        assert_eq!(status.revision, revision as u64);
        previous = next;
    }
}

#[tokio::test]
async fn interrupted_ga_channel_rollback_profile_0() {
    interrupt(0).await;
}
#[tokio::test]
async fn interrupted_ga_channel_rollback_profile_1() {
    interrupt(1).await;
}

#[tokio::test]
#[ignore = "one bounded stage invoked by the GA channel restart controller"]
async fn open_stage() {
    let (lab, [profile, before, step]) = restart_child::open();
    let chain = fixture(crate::GA_CHANNEL);
    let data = &chain["ga_channel"];
    let base = chain["blocks"].as_array().unwrap();
    let mut rows = vec![base.last().unwrap().clone()];
    rows.extend(data["blocks"].as_array().unwrap().iter().cloned());
    let stops = cuts(data);
    assert!(step <= stops.len());
    let start_revision = (base.len() + rows.len() - 1) as u64;
    let spec = profile::specification(&chain["fate_profiles"][profile]);
    let (prepared, settings) = prepared(&lab, Protocol::Ceres, &spec);
    let db = prepared.configured().chain().database().clone();
    let status = db.view().unwrap().status();
    let marker = |i: usize| lab.0.join(format!("checked-{i}"));
    let journal = |index: usize| lab.0.join(format!("changes-{index}"));
    assert!(!marker(step).exists());
    assert_eq!(db.events().info().records, 0);
    let mut changes = Vec::new();
    if step == 0 {
        assert_eq!(status.revision, start_revision);
    } else {
        assert_eq!(status.encode(), std::fs::read(marker(step - 1)).unwrap());
        for index in 0..step {
            let bytes = std::fs::read(journal(index)).unwrap();
            let batch: Vec<String> = serde_json::from_slice(&bytes).unwrap();
            for event in batch {
                let change = repo::Change::decode(&hex::decode(event).unwrap()).unwrap();
                assert_eq!(change.revision, start_revision + changes.len() as u64 + 1);
                changes.push(change);
            }
        }
        assert_eq!(status.revision, start_revision + changes.len() as u64);
    }
    assert!(
        db.view()
            .unwrap()
            .event(status.revision + 1)
            .unwrap()
            .is_none()
    );
    minerva_rollback::check_history(&db, &rows, 1, before, &changes);
    check(&db, &chain, before);

    let running = prepared
        .launch(settings, || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    assert!(handle.connections().is_none());
    assert_eq!(db.events().info().records, 0);
    check(&db, &chain, before);
    if step == stops.len() {
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert_eq!(db.view().unwrap().status(), status);
        std::fs::write(marker(step), status.encode()).unwrap();
        return;
    }
    let mut committed = vec![];
    let last = stops[step];
    if last < before {
        let rollback = minerva_rollback::rollback(&db, &rows[..=before], last);
        committed.push(hex::encode(rollback.encode()));
    } else {
        for row in &rows[before + 1..=last] {
            let change = import(&handle, &db, row).await;
            assert_eq!(change.attached, [hash(&row["hash"])]);
            assert!(change.detached.is_empty() && change.requeue.is_empty());
            committed.push(hex::encode(change.encode()));
        }
    }
    std::fs::write(journal(step), serde_json::to_vec(&committed).unwrap()).unwrap();
    std::fs::write(marker(step), db.view().unwrap().status().encode()).unwrap();
    // Do not shut down the owner or let RocksDB flush on drop.
    std::process::exit(restart_child::EXIT_AFTER_COMMIT)
}
