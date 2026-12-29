use super::*;
use ae_storage::Database;

#[path = "canonical_ga_channel_restart.rs"]
mod interrupted;

fn check(db: &Database, fixture: &J, last: usize) {
    let data = &fixture["ga_channel"];
    let rows = data["blocks"].as_array().unwrap();
    let tip = &rows[last - 1];
    let stage = data["stages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["hash"] == tip["hash"])
        .unwrap();
    ga_nested::stage(db, fixture, stage);
    let view = db.view().unwrap();
    let trees = view.trees(hash(&tip["hash"]), Default::default()).unwrap();
    account(&trees, &stage["responder"]);
    check_state(&trees, fixture, stage);

    // A rejected inner update still records its authorization call and an
    // empty journal. A detached block must have neither a journal nor a lookup.
    let channel = hash(&data["channel_id"]).0;
    let mut live_calls = 0;
    for step in data["steps"].as_array().unwrap() {
        let block = hash(&step["hash"]);
        let tx = hash(&step["transaction_hash"]);
        let attached = rows[..last].iter().any(|r| r["hash"] == step["hash"]);
        let read = |request| queries::read(db.view().unwrap(), request).unwrap();
        let journal = view.channel_events(block).unwrap();
        if attached {
            assert_eq!(
                ga_nested::signed_lookup(read(Request::Hash(tx))),
                step["lookup"]
            );
            assert_eq!(ga_nested::ga_info(read(Request::Info(tx))), step["info"]);
            let events = journal.unwrap();
            if step["label"] == "same_round" {
                assert!(events.is_empty());
            } else {
                let [event] = events.as_slice() else {
                    panic!("expected one channel event")
                };
                assert_eq!(event.transaction, tx);
                assert_eq!(event.channel, channel);
                assert_eq!(
                    event.kind.native_name(),
                    step["channel_events"][0]["transaction_type"]
                );
            }
        } else {
            assert!(journal.is_none(), "detached journal for {}", step["label"]);
            assert_eq!(read(Request::Hash(tx)), queries::Reply::MissingTransaction);
            assert_eq!(read(Request::Info(tx)), queries::Reply::MissingTransaction);
        }
        for layer in step["layers"].as_array().unwrap() {
            let call = &layer["call"];
            let key = hash(&call["id"]).0;
            let prefix = hash(&call["tree_prefix"]).0;
            let actual = trees.calls.lookup(&prefix, key).unwrap();
            let live = attached && call["public"]["height"] == tip["height"];
            live_calls += usize::from(live);
            assert_eq!(
                actual.map(|c| c.serialize().unwrap()),
                live.then(|| bytes(&call["encoded"])),
                "call for {} at {}",
                step["label"],
                stage["label"]
            );
        }
    }
    assert_eq!(entries(trees.calls.tree()).len(), live_calls);
    if last == rows.len() {
        observations(db, fixture);
    }
}

async fn recover(profile: usize) {
    let chain = Box::pin(replay_phases(
        fixture(crate::GA_CHANNEL),
        Protocol::Ceres,
        profile,
        None,
        false,
    ))
    .await;
    let data = &chain.2["ga_channel"];
    // Include the key before the channel history so that the anchor itself
    // can be selected. The anchor has no channel or copied authorization store.
    let mut rows = vec![chain.2["blocks"][416].clone()];
    rows.extend(data["blocks"].as_array().unwrap().iter().cloned());
    let stages = data["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 13);
    assert_eq!(stages.last().unwrap()["hash"], rows.last().unwrap()["hash"]);
    for stage in stages[..stages.len() - 1].iter().rev() {
        let cut = rows
            .iter()
            .position(|r| r["hash"] == stage["hash"])
            .unwrap();
        assert!(cut > 0 && cut < rows.len() - 1);
        Box::pin(minerva_rollback::replay_rows(
            &chain,
            Protocol::Ceres,
            &rows,
            cut,
            0,
            check,
        ))
        .await;
    }
}

#[tokio::test]
async fn ceres_ga_channel_recovery_profile_0() {
    recover(0).await;
}

#[tokio::test]
async fn ceres_ga_channel_recovery_profile_1() {
    recover(1).await;
}
