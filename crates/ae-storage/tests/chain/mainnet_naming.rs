use super::{
    mainnet_rewards::{apply, block, verify},
    *,
};
use ae_state::names::{Error as NameError, NameResolver};
use ae_trie::{NodeReader, Trie, Value};
use ae_types::{AccountPublicKey, IdTag};

fn data() -> J {
    serde_json::from_str(include_str!("../fixtures/erlang_mainnet_naming.json")).unwrap()
}

fn api_key(kind: ApiType, text: &str) -> [u8; 32] {
    api::decode_as(kind, text).unwrap().try_into().unwrap()
}

fn entries<S: NodeReader>(tree: &Trie<S>) -> Vec<(String, String)> {
    let mut entries = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("unexpected naming value")
            };
            (hex::encode(key), hex::encode(value))
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

fn expected(value: &J) -> Vec<(String, String)> {
    let mut entries = value
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["key"].as_str().unwrap().to_owned(),
                r["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

fn verify_naming(view: &repo::View<ae_storage::Snapshot<'_>>, row: &J) {
    let trees = view
        .trees(block(row).hash().unwrap(), Default::default())
        .unwrap();
    assert_eq!(
        entries(trees.names.tree()),
        expected(&row["naming"]["tree"])
    );
    assert_eq!(
        entries(trees.names.cache()),
        expected(&row["naming"]["cache"])
    );
    let name_hash = api_key(
        ApiType::Name,
        "nm_toptzHgELi8P7g7DVJhDZtmgJggpnXouAgavpNf5oR41Z3FP6",
    );
    let commitment_hash = api_key(
        ApiType::Commitment,
        "cm_uPjNCSoW1jSUizqyKx6UHV9vwFMgByNYUDpCKEuxNX5xzp9w3",
    );
    let owner = AccountPublicKey(api_key(
        ApiType::AccountPubkey,
        "ak_R7cQfVN15F5ek1wBSYaMRjW2XbMRKx7VDQQmbtwxspjZQvmPM",
    ));
    let height = row["height"].as_u64().unwrap();
    let after = |h| height > h || (height == h && row["kind"] == "micro");
    if !after(194) {
        let commitment = trees.names.commitment(commitment_hash).unwrap().unwrap();
        assert_eq!(commitment.created, 185.into());
        assert_eq!(commitment.expires_by, 485.into());
        assert_eq!(commitment.owner.value, owner.0);
        assert!(trees.names.name(name_hash).unwrap().is_none());
        assert_eq!(
            trees.names.resolve_account(name_hash),
            Err(NameError::NameNotFound)
        );
    } else {
        assert!(trees.names.commitment(commitment_hash).unwrap().is_none());
        let name = trees.names.name(name_hash).unwrap().unwrap();
        assert_eq!(name.owner.tag, IdTag::Account);
        assert_eq!(name.owner.value, owner.0);
        assert_eq!(name.status, b"claimed");
        if after(216) {
            assert_eq!(name.expires_by, 36_216.into());
            assert_eq!(name.client_ttl, 36_000.into());
            assert_eq!(name.pointers.len(), 1);
            assert_eq!(trees.names.resolve_account(name_hash), Ok(owner));
        } else {
            assert_eq!(name.expires_by, 50_194.into());
            assert_eq!(name.client_ttl, 0.into());
            assert!(name.pointers.is_empty());
            assert_eq!(
                trees.names.resolve_account(name_hash),
                Err(NameError::PointerNotFound)
            );
        }
    }
}

fn bootstrap_to_anchor(db: &Database, data: &J) {
    let prefix = super::mainnet_rewards::data();
    let rows = prefix["rows"].as_array().unwrap();
    bootstrap(db, Network::Mainnet);
    for row in &rows[1..] {
        apply(db, row);
    }
    assert_eq!(rows.last().unwrap()["block"], data["anchor"]["block"]);
    verify(db, &data["anchor"]);
    verify_naming(&db.view().unwrap(), &data["anchor"]);
}

fn key(rows: &[J], height: u64) -> &J {
    rows.iter()
        .find(|r| r["kind"] == "key" && r["height"] == height)
        .unwrap()
}

#[test]
fn mainnet_name_claim_update_and_stale_preclaim_expiry_match_original_state() {
    let data = data();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 323);
    assert_eq!(data["restart_equal"], true);
    let directory = Temp::new();
    let id = identity(Network::Mainnet);
    let mut db = Database::open(&directory.0, id.clone()).unwrap();
    bootstrap_to_anchor(&db, &data);
    let mut microblocks = 0;
    let mut transactions = 0;
    for row in rows {
        if let Block::Micro(micro) = block(row) {
            microblocks += 1;
            transactions += micro.transactions.len();
        }
        apply(&db, row);
        verify_naming(&db.view().unwrap(), row);
        if (row["kind"] == "micro" && [194, 216].iter().any(|h| row["height"] == *h))
            || (row["kind"] == "key" && [485, 486, 501].iter().any(|h| row["height"] == *h))
        {
            let status = db.view().unwrap().status();
            drop(db);
            db = Database::open(&directory.0, id.clone()).unwrap();
            assert_eq!(db.view().unwrap().status(), status);
            verify(&db, row);
            verify_naming(&db.view().unwrap(), row);
        }
    }
    assert_eq!((microblocks, transactions), (8, 9));
    let before = key(rows, 485);
    let after = key(rows, 486);
    assert_eq!(before["naming"]["tree"], after["naming"]["tree"]);
    assert_eq!(before["roots"][4], after["roots"][4]);
    assert_ne!(before["roots"][6], after["roots"][6]);
    assert_eq!(before["naming"]["cache"].as_array().unwrap().len(), 3);
    assert_eq!(after["naming"]["cache"].as_array().unwrap().len(), 2);
    let stale = &data["anchor"]["naming"]["cache"][0];
    assert!(
        before["naming"]["cache"]
            .as_array()
            .unwrap()
            .contains(stale)
    );
    assert!(!after["naming"]["cache"].as_array().unwrap().contains(stale));
}

#[test]
fn mainnet_naming_cache_rollback_restores_expiry_without_reverting_updated_name() {
    let data = data();
    let rows = data["rows"].as_array().unwrap();
    let directory = Temp::new();
    let id = identity(Network::Mainnet);
    let db = Database::open(&directory.0, id.clone()).unwrap();
    bootstrap_to_anchor(&db, &data);
    for row in rows {
        apply(&db, row);
    }
    let pinned = db.view().unwrap();
    let final_status = pinned.status();
    let before = key(rows, 485);
    let after = key(rows, 486);
    verify_naming(&pinned, before);
    verify_naming(&pinned, after);
    let removed = rows
        .iter()
        .filter(|r| r["height"].as_u64().unwrap() > 485)
        .collect::<Vec<_>>();
    let rollback = db
        .rollback(
            repo::rollback::Target::Key(block(before).hash().unwrap()),
            Default::default(),
        )
        .unwrap();
    assert_eq!(rollback.change().old_tip, final_status.tip);
    assert_eq!(rollback.change().removed.len(), removed.len());
    assert_eq!(pinned.status(), final_status);
    verify_naming(&pinned, after);
    verify(&db, before);
    verify_naming(&db.view().unwrap(), before);
    assert!(
        db.view()
            .unwrap()
            .record(block(after).hash().unwrap())
            .unwrap()
            .is_none()
    );
    drop(pinned);
    drop(db);
    let db = Database::open(&directory.0, id).unwrap();
    verify_naming(&db.view().unwrap(), before);
    for row in removed {
        apply(&db, row);
        verify_naming(&db.view().unwrap(), row);
    }
    verify(&db, key(rows, 501));
}
