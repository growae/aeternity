use super::*;
use repo::retention::Tree;

pub(super) fn window() -> J {
    let data = checked_json(
        "tests/fixtures/mainnet_spend_window_8344.json",
        "69b0ab7dedb907cd1d69c28439fda287606d7c7b084eae1886073ee843c02b68",
    );
    assert_eq!(data["end"], 8344);
    assert_eq!(
        data["digest"],
        "d7e321db93f78c494470870d136cfca34b13456b3323591a39046092ff004844"
    );
    assert_eq!(data["scans"].as_array().unwrap().len(), 171);
    data
}

// A microblock changes the account root. Operator scans must still start
// at the generation key, including after a rollback inside the generation.
pub(super) fn check_scan(view: &repo::View<Snapshot<'_>>, row: &J, w: &J) {
    let h = row["height"].as_u64().unwrap();
    let start = w["scans"][0]["height"].as_u64().unwrap();
    let expected = &w["scans"][(h - start) as usize];
    assert_eq!(expected["height"], h);
    let key = hash(&expected["hash"]);
    let tip = hash(&row["hash"]);
    assert_eq!(view.status().tip, Some(tip));
    assert_eq!(view.canonical_key(h).unwrap(), Some(key));
    assert_eq!(tip == key, row["kind"] == "key");
    let roots = view.require_record(key).unwrap().roots.state;
    if tip != key {
        assert_ne!(roots.accounts, Some(hash(&row["roots"][0])));
    }
    for (index, (tree, root)) in [
        (Tree::Accounts, roots.accounts),
        (Tree::Calls, roots.calls),
        (Tree::Contracts, roots.contracts),
        (Tree::Oracles, roots.oracles),
        (Tree::Channels, roots.channels),
        (Tree::Names, roots.names),
    ]
    .into_iter()
    .enumerate()
    {
        let mut scan = view.scan_key_tree(tree, Default::default()).unwrap();
        assert_eq!(scan.block(), key);
        assert_eq!(scan.revision(), view.status().revision);
        let mut first = None;
        let mut visits = 0;
        let mut size = 0;
        while !scan.is_complete() {
            let page = scan.next_page(Default::default()).unwrap();
            assert!(!page.is_empty());
            first.get_or_insert(page[0].hash);
            visits += page.len() as u64;
            size += page.iter().map(|item| item.bytes.len() as u64).sum::<u64>();
            assert_eq!(scan.progress().bytes, size);
            assert_eq!(scan.progress().nodes, visits);
        }
        assert_eq!(first, root);
        assert_eq!(expected["bytes"][index], size, "tree {tree:?} at {h}");
        assert_eq!(scan.progress().pending, 0);
        // Count repeated references. The seven contracts share stored
        // nodes and the separate expiry caches are outside this walk.
        assert_eq!(expected["counts"][index], visits, "tree {tree:?} at {h}");
    }
}

pub(in super::super) fn extend(
    db: Database,
    directory: &Temp,
    identity: &Identity,
    anchor: bool,
) -> Database {
    let w = window();
    let opening = maturity::window();
    let mut ledger = vec![rows(&opening).pop().unwrap()];
    ledger.extend(rows(&w));
    assert_eq!(ledger.len(), 351);
    assert_eq!(ledger[0]["height"], 8174);
    assert_eq!(ledger[350]["cumulative_work"], "23668962352335118");
    let blocks: Vec<_> = ledger.iter().map(block).collect();
    check_scan(&db.view().unwrap(), &ledger[0], &w);
    let (mut db, balances, revision) = after_mixed::append_observing(
        db,
        directory,
        identity,
        anchor,
        &ledger,
        &blocks,
        |db, row| {
            check_scan(&db.view().unwrap(), row, &w);
        },
    );
    assert_eq!(balances.len(), 2810);
    let verify = |db: &Database| {
        let view = db.view().unwrap();
        view.verify_tip().unwrap();
        check_scan(&view, ledger.last().unwrap(), &w);
        let (same, split, fees, paid) = maturity::payouts(&view, &ledger);
        assert_eq!((same, split), (65, 22));
        assert_eq!(fees, 28_700_000_007_730_892u64.into());
        assert_eq!(
            paid,
            Unsigned::from_decimal("79730000000000000000000").unwrap()
        );
        anchored::verify_window(
            db,
            &ledger,
            &blocks,
            &balances,
            Some((opening["leaf_digest"].as_str().unwrap(), &w)),
        )
    };
    let expected = verify(&db);
    prefixes::check_window(
        &db.view().unwrap(),
        &blocks,
        &w["prefixes"],
        (180, 246, 918),
    );

    // Keep half of the 80 micros at height 8341 on chain, retain all
    // of them off chain by height, then remove them all by key hash.
    for (target, split, budget) in [
        (Target::Micro(hash(&ledger[307]["hash"])), (308, 0, 41), 84),
        (Target::Height(8341), (268, 80, 0), 84),
        (Target::Key(hash(&ledger[267]["hash"])), (268, 0, 84), 84),
        (
            Target::Micro(hash(&ledger[260]["hash"])),
            (261, 0, 140),
            180,
        ),
        (Target::Height(8337), (222, 39, 140), 180),
        (Target::Key(hash(&ledger[221]["hash"])), (222, 0, 180), 180),
        (Target::Key(hash(&ledger[0]["hash"])), (1, 0, 246), 246),
    ] {
        let (rolled, change) = recovery::rollback(
            db, directory, identity, &ledger, &blocks, target, split, budget,
        );
        {
            let view = rolled.view().unwrap();
            let tip = &ledger[split.0 - 1];
            let h = tip["height"].as_u64().unwrap();
            check_scan(&view, tip, &w);
            let supply = after_mixed::supply_at(&view, &w["supply"][(h - 8174) as usize]);
            assert_eq!(supply.height, h);
            if h == 8341 {
                let generation: Vec<_> = ledger
                    .iter()
                    .filter(|r| r["height"] == h && r["kind"] == "micro")
                    .collect();
                assert_eq!(generation.len(), 80);
                for (i, row) in generation.into_iter().enumerate() {
                    let id = hash(&row["hash"]);
                    let canonical = matches!(target, Target::Micro(_)) && i < 40;
                    assert_eq!(view.is_canonical(id).unwrap(), canonical);
                    assert_eq!(
                        view.record(id).unwrap().is_some(),
                        canonical || matches!(target, Target::Height(_))
                    );
                }
            }
        }
        db = recovery::restore(rolled, directory, identity, &ledger, &blocks, &change);
        assert_eq!(verify(&db), expected);
    }
    assert_eq!(db.view().unwrap().status().revision, revision + 1145);
    db
}

pub(super) fn through_8344(w: &J) -> Vec<J> {
    let mut suffix = maturity::through_8174(&maturity::window());
    suffix.extend(rows(w));
    suffix
}
pub(in super::super) fn check_reopened(db: &Database, anchor: bool) {
    let w = window();
    let suffix = through_8344(&w);
    let view = db.view().unwrap();
    view.verify_tip().unwrap();
    assert_eq!(view.status().revision, if anchor { 16380 } else { 40124 });
    assert_eq!(view.status().tip, Some(hash(&w["tip"])));
    check_scan(&view, suffix.last().unwrap(), &w);
    maturity::supply(&view, &w, 8174, 8344, "93162244822397976634367408");
    let windows = windows();
    if anchor {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS[AFTER_7013 - 1..], 6999, suffix),
            (1346, 3641, 51961, 5017)
        );
    } else {
        assert_eq!(
            check_chain(db, &windows, &SEGMENTS, 0, suffix),
            (8345, 7371, 69622, 15707)
        );
    }
}
