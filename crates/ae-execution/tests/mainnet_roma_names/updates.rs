use super::*;
use ae_execution::transactions::{self, batch};
use ae_state::{
    StateRoots, Trees,
    names::{Error, Name, NameResolver},
};
use ae_trie::MemoryStore;
use ae_tx::{Transaction, TransactionKind};

fn apply_updates(trees: &mut Trees, network: &NetworkProfile, height: u64, step: &Value) {
    let body: Vec<_> = step["signed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|wire| {
            let raw = bytes(wire);
            let tx = SignedTransaction::<Transaction>::decode(&raw).unwrap();
            assert_eq!(tx.encode(), raw);
            tx
        })
        .collect();
    let context = Context::transaction(height, network.protocol_at(height).unwrap());
    let receipt = batch::apply_micro(
        &body,
        trees,
        &context,
        &transactions::Config::primitives(network),
        6_000_000.into(),
        step["fees_before"].as_u64().unwrap().into(),
    )
    .unwrap();
    assert_eq!(receipt.fees, step["fees_after"].as_u64().unwrap().into());
    let txs = receipt.transactions;
    assert_eq!(txs.accepted.len(), body.len());
    assert!(txs.rejected.is_empty());
    assert_eq!(txs.events.len(), body.len());
    for (event, tx) in txs.events.iter().zip(body) {
        assert_eq!(event.transaction_hash, tx.hash());
        assert_eq!(event.transaction_type, TransactionKind::NameUpdate);
        assert!(matches!(
            &event.value,
            transactions::Event::Primitive(Event::FeeDebit { amount, account })
                if *amount == 20_000.into() && *account == tx.transaction().view().origin().unwrap()
        ));
    }
}

#[test]
fn repeated_roma_updates_keep_stale_deadlines_until_minerva_prunes_them() {
    // Complete signed bodies from 20,494, 20,496 and 20,508. OTP projected
    // just their two accounts and three names, with no subsequent transactions.
    let case: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_repeated_updates.json")).unwrap();
    let network = NetworkProfile::mainnet();
    let mut trees =
        Trees::from_roots_lazy(&StateRoots::default(), None, None, MemoryStore::default());
    for row in case["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row[0]).try_into().unwrap());
        trees
            .accounts
            .enter(&Account::deserialize(key, &bytes(&row[1])).unwrap())
            .unwrap();
    }
    let mut ids = Vec::new();
    for row in case["names"].as_array().unwrap() {
        let id = bytes(&row[0]).try_into().unwrap();
        trees
            .names
            .enter_name(&Name::deserialize(id, &bytes(&row[1])).unwrap())
            .unwrap();
        ids.push(id);
    }
    assert_eq!(ids.len(), 3);
    let mut last = 20_404;
    let mut deadlines = Vec::new();
    for step in case["steps"].as_array().unwrap() {
        let height = step["height"].as_u64().unwrap();
        let has_body = step.get("signed").is_some();
        let before = (trees.roots(), trees.names.cache_root_hash());
        for h in last + 1..=height {
            let p = network.protocol_at(h).unwrap();
            let events = names::prune(&mut trees.accounts, &mut trees.names, h, p).unwrap();
            assert!(events.is_empty());
            if h < height || has_body {
                assert_eq!(
                    (trees.roots(), trees.names.cache_root_hash()),
                    before,
                    "unexpected expiry at {h}"
                );
            }
        }
        if has_body {
            apply_updates(&mut trees, &network, height, step);
        }
        last = height;
        assert_eq!(
            hex::encode(trees.roots().hash().0),
            step["root"],
            "height {height}"
        );
        assert_eq!(
            trees
                .names
                .cache_root_hash()
                .map(|h| hex::encode(h.0))
                .as_deref(),
            step["cache"].as_str(),
            "height {height}"
        );
        for (i, id) in ids.iter().enumerate() {
            let expected = match step["resolve"][i].as_str().unwrap() {
                "name_not_found" => Err(Error::NameNotFound),
                "name_revoked" => Err(Error::NameRevoked),
                "pointer_id_not_found" => Err(Error::PointerNotFound),
                s => Ok(AccountPublicKey(
                    hex::decode(s).unwrap().try_into().unwrap(),
                )),
            };
            assert_eq!(
                trees.names.resolve_account(*id),
                expected,
                "name {i} at {height}"
            );
        }
        deadlines.push((
            height,
            trees
                .names
                .cache()
                .iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .len(),
        ));
    }
    // Removing the name's original and first update deadlines leaves the
    // second update active through 70,496. Revocation starts protection.
    assert_eq!(
        deadlines,
        [
            (20_404, 3),
            (20_494, 4),
            (20_496, 5),
            (20_508, 7),
            (68_564, 6),
            (70_380, 4),
            (70_495, 3),
            (70_497, 3),
            (70_509, 3),
            (72_513, 2),
            (72_525, 0),
        ]
    );
    assert!(trees.names.root_hash().is_none());
}
