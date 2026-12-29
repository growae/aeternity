use super::*;
use ae_state::oracles::Oracles;
use ae_types::Hash256;
use std::collections::BTreeMap;

// Every oracle mutation from key 304329 through 304371 is present. The
// other trees use the parent of each selected microblock as a fresh witness.
// No replacement oracle or expiry nodes are supplied after the first body.
#[test]
fn lima_carries_six_oracles_through_repeated_queries_and_answer_expiry() {
    let data: J =
        serde_json::from_str(include_str!("../../fixtures/lima_answered_queries.json")).unwrap();
    let scenarios = data["blocks"].as_array().unwrap();
    assert_eq!(scenarios.len(), 16);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut blocks = scenarios.iter().peekable();
        let mut deadlines = data["pruning"].as_array().unwrap().iter().peekable();
        let mut carried = None;
        let mut queries = BTreeMap::new();
        let mut removals = Vec::new();
        let mut providers = BTreeMap::new();
        let mut replies = 0;
        for height in 304329_u64..=304371 {
            if let Some(tree) = &mut carried {
                let expected = deadlines.next_if(|v| v["height"] == height);
                prune(tree, height, expected);
                let before = queries.len();
                queries.retain(|&(oracle, id), expires: &mut u64| {
                    let row = tree.query(oracle, id).unwrap();
                    let retain = height <= *expires;
                    assert_eq!(row.is_some(), retain);
                    retain
                });
                if expected.is_some() {
                    removals.push((height, before - queries.len()));
                }
            }
            while let Some(case) = blocks.next_if(|v| v["context"]["height"] == height) {
                let (_, tree) = witness::replay_in(
                    case,
                    profile,
                    carried.take(),
                    |_, _, _| {},
                    fate_queries::check_trace,
                );
                for transaction in case["step"]["trace"].as_array().unwrap() {
                    for change in transaction["changes"].as_array().unwrap() {
                        let oracle = key(&change[0]);
                        let id = key(&change[1]);
                        let q = tree.query(oracle, id).unwrap().unwrap();
                        if change[2].is_null() {
                            *providers.entry(oracle).or_insert(0) += 1;
                            assert!(queries.insert((oracle, id), u64::MAX).is_none());
                            assert!(q.is_open());
                        } else {
                            replies += 1;
                            assert!(!q.is_open());
                            assert_eq!(q.expires_by, (height + 20).into());
                            assert_eq!(queries.insert((oracle, id), height + 20), Some(u64::MAX));
                        }
                    }
                }
                carried = Some(tree);
            }
        }
        assert!(blocks.next().is_none() && deadlines.next().is_none());
        assert_eq!(providers.len(), 6);
        assert!(providers.values().all(|&n| n == 4));
        assert_eq!(replies, 24);
        assert!(queries.is_empty());
        assert_eq!(
            removals,
            [(304331, 0), (304350, 6), (304366, 6), (304370, 12)]
        );
    }
}

fn prune(tree: &mut Oracles, height: u64, change: Option<&J>) {
    let roots = |t: &Oracles| (t.root_hash(), t.cache_root_hash());
    let before = roots(tree);
    // All queries were answered. No account should be read for a refund.
    let mut accounts: Accounts = Accounts::default();
    let events = ae_execution::oracles::prune(&mut accounts, tree, height).unwrap();
    assert!(events.is_empty());
    let expected = change.map_or(before, |v| {
        (
            Some(Hash256(key(&v["oracle"]))),
            Some(Hash256(key(&v["expiry"]))),
        )
    });
    assert_eq!(roots(tree), expected);
    if height == 304331 {
        // An old deadline is popped while the oracle remains active.
        assert_eq!(before.0, expected.0);
        assert_ne!(before.1, expected.1);
    }
}
