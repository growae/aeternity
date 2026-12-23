// The same GA registers twice. A query opened by name stays bound to its
// original oracle across a pointer change. Unanswered fees go to the GA.
use super::*;
use ae_chain::oracle::{Kind, Reader, Reply};
use ae_state::oracles::QueryFilter;
use ae_storage::Database;

// Check the top selected by the repository's public query reader. An older
// state can still contain the right bytes while the selected tip is wrong.
fn lists(db: &Database, current: &J) {
    let view = db.view().unwrap();
    let reader = Reader::new(&view, Default::default()).unwrap();
    for oracle in current["oracles"].as_array().unwrap() {
        let public = hash(&oracle["public"]).0;
        for filter in [QueryFilter::All, QueryFilter::Open, QueryFilter::Closed] {
            let mut expected: Vec<_> = current["queries"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|q| q["oracle"] == oracle["public"] && !q["value"].is_null())
                .filter(|q| {
                    let open = q["value"]["public"]["response"] == "or_Xfbg4g==";
                    filter == QueryFilter::All || open == (filter == QueryFilter::Open)
                })
                .map(|q| (hash(&q["id"]).0, bytes(&q["value"]["encoded"])))
                .collect();
            expected.sort_unstable();
            let kind = Kind::Queries {
                after: None,
                filter,
                limit: 6,
            };
            let Reply::Queries(queries) = reader.query(public, kind).unwrap() else {
                panic!("expected a list of queries")
            };
            assert_eq!(
                queries
                    .into_iter()
                    .map(|q| (q.id, q.serialize().unwrap()))
                    .collect::<Vec<_>>(),
                expected,
                "{} {filter:?}",
                current["label"]
            );
        }
    }
}

fn check(db: &Database, fixture: &J, last: usize) {
    use ae_node::http::transaction::{self, Location};
    use ae_sync::chain::query::transactions::{Reply, Request, read};

    let data = &fixture["ga_oracles"];
    let rows = data["blocks"].as_array().unwrap();
    let current = data["stages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["hash"] == rows[last]["hash"])
        .unwrap();
    if last + 1 == rows.len() {
        // Recheck the exact owner refund, unchanged sponsor, authorization
        // receipts, stale expiry entries and delayed fee settlements.
        observations(db, fixture);
    } else {
        stage(db, fixture, current);
    }
    lists(db, current);
    for tx in data["steps"].as_array().unwrap() {
        let id = hash(&tx["transaction_hash"]);
        let index = rows.iter().position(|r| r["hash"] == tx["hash"]).unwrap();
        let lookup = |request| read(db.view().unwrap(), request).unwrap();
        if index > last {
            assert_eq!(lookup(Request::Hash(id)), Reply::MissingTransaction);
            assert_eq!(lookup(Request::Info(id)), Reply::MissingTransaction);
            continue;
        }
        // Expiry removes query and oracle objects while the creating
        // transactions remain available at their original microblocks.
        let Reply::Transaction {
            transaction: signed,
            header: Some(header),
        } = lookup(Request::Hash(id))
        else {
            panic!("missing retained transaction {}", tx["label"])
        };
        let location = Location::Mined {
            height: header.common().height,
            block: header.hash().unwrap(),
        };
        assert_eq!(
            transaction::signed(&signed, location, Default::default()).unwrap(),
            tx["lookup"]["body"]
        );
    }
}

async fn recover(profile: usize) {
    let input = fixture([
        (
            include_str!("../fixtures/fortuna_lima_canonical.json"),
            "0f05d91317110163a0ff56439f8f75a75b3180597840f0a04db2dc7af8266204",
        ),
        (
            include_str!("../fixtures/ga_fate_forks_canonical_tail.json"),
            "fff50820d7a1361d05f68681601bf989a6d42af7310f72e84076441bfe3ebde1",
        ),
        (
            include_str!("../fixtures/ga_oracle_canonical_tail.json"),
            "abe65770a4fcd6207168d3d29b1d8d6ef8ed2e9335e4ca22c20495217d7c0cff",
        ),
    ]);
    let chain = Box::pin(replay_phases(input, Protocol::Ceres, profile, None, false)).await;
    let data = &chain.2["ga_oracles"];
    let rows = data["blocks"].as_array().unwrap();
    let stages = data["stages"].as_array().unwrap();
    // Start on each side of the same-height re-registration, then restore
    // progressively earlier states, including both TTL boundaries.
    for (label, kind, height, counter) in [
        ("register_again", "micro", 400, 15),
        ("height_400", "key", 400, 14),
        ("height_389", "key", 389, 14),
        ("height_387", "key", 387, 14),
        ("sponsored_unanswered", "micro", 385, 13),
        ("ga_named", "micro", 384, 10),
    ] {
        let current = stages.iter().find(|s| s["label"] == label).unwrap();
        let cut = rows
            .iter()
            .position(|r| r["hash"] == current["hash"])
            .unwrap();
        assert_eq!(rows[cut]["kind"], kind);
        assert_eq!(rows[cut]["height"], height);
        assert_eq!(current["counter"], counter);
        Box::pin(minerva_rollback::replay_rows(
            &chain,
            Protocol::Ceres,
            rows,
            cut,
            0,
            check,
        ))
        .await;
    }
}

#[tokio::test]
async fn ceres_ga_oracle_recovery_profile_0() {
    recover(0).await;
}

#[tokio::test]
async fn ceres_ga_oracle_recovery_profile_1() {
    recover(1).await;
}
