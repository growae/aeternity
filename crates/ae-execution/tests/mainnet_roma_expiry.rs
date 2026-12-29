use ae_execution::{
    Context,
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{StateRoots, Trees};
use ae_trie::{MemoryStore, Nibbles, NodeWriter, Value};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::Value as Json;

fn bytes(v: &Json) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn hash(v: &Json) -> Hash256 {
    Hash256(bytes(v).try_into().unwrap())
}

fn opening(case: &Json, store: MemoryStore) -> Trees {
    let root = |i: usize| {
        let v = &case["input"][i];
        (v != "").then(|| hash(v))
    };
    let roots = StateRoots {
        accounts: root(0),
        calls: root(1),
        channels: root(2),
        contracts: root(3),
        names: root(4),
        oracles: root(5),
    };
    assert_eq!(roots.hash(), hash(&case["opening"]));
    Trees::from_roots_lazy(&roots, root(6), root(7), store)
}

fn witness(bytes_json: &[u8]) -> (Json, MemoryStore) {
    let input: Json = serde_json::from_slice(bytes_json).unwrap();
    let mut store = MemoryStore::default();
    for node in input["nodes"].as_array().unwrap() {
        let raw = bytes(node);
        store.put_node(ae_crypto::blake2b_256(&raw), raw).unwrap();
    }
    (input, store)
}

fn commitments(case: &Json, trees: &Trees, after: bool) {
    let (record, index) = if after {
        ("after", "cache_after")
    } else {
        ("before", "cache_before")
    };
    for target in case["commitments"].as_array().unwrap() {
        let actual = trees.names.commitment(hash(&target["id"]).0).unwrap();
        let expected = target[record].as_u64().map(Unsigned::from);
        assert_eq!(actual.map(|c| c.expires_by), expected);
        let key = Nibbles::from_bytes(&bytes(&target["cache"]));
        assert_eq!(
            trees.names.cache().get(&key).unwrap(),
            target[index]
                .as_bool()
                .unwrap()
                .then(|| Value::Bytes(vec![0]))
        );
    }
}

// Each witness starts at the actual parent of a selected mainnet block.
// At a key boundary only the naming pruner runs. A microblock executes all
// its signed transactions and checks the full state commitment as well.
#[test]
fn older_deadlines_remove_replacements_and_claimed_entries_leave_stale_indexes() {
    let (input, store) = witness(include_bytes!("fixtures/roma_expiring_preclaims.json"));
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut removed_early = Vec::new();
    let mut stale = Vec::new();
    let mut signed_blocks = Vec::new();
    for case in input["cases"].as_array().unwrap() {
        let height = case["height"].as_u64().unwrap();
        let mut trees = opening(case, store.clone());
        commitments(case, &trees, false);
        if let Some(wires) = case["signed"].as_array() {
            let body: Vec<_> = wires
                .iter()
                .map(|v| {
                    let raw = bytes(v);
                    let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
                    assert_eq!(signed.encode(), raw);
                    signed
                })
                .collect();
            let ctx = Context::transaction(height, Protocol::Roma);
            let receipt =
                batch::apply_micro(&body, &mut trees, &ctx, &config, 6_000_000.into(), 0.into())
                    .unwrap();
            assert!(receipt.transactions.rejected.is_empty());
            assert_eq!(receipt.transactions.accepted.len(), body.len());
            assert_eq!(trees.roots().hash(), hash(&case["state"]));
            signed_blocks.push((height, body.len()));
        } else {
            let old = trees.roots();
            let expiry = trees.names.cache_root_hash();
            assert!(
                trees
                    .names
                    .prune(height, Protocol::Roma)
                    .unwrap()
                    .is_empty()
            );
            assert_ne!(expiry, trees.names.cache_root_hash());
            if trees.roots() == old {
                stale.push(height);
            } else {
                for target in case["commitments"].as_array().unwrap() {
                    if target["before"] == 25_001 {
                        assert!(target["after"].is_null());
                        assert_eq!(target["cache_after"], true);
                        removed_early.push(height);
                    }
                }
            }
        }
        commitments(case, &trees, true);
        assert_eq!(trees.names.root_hash(), Some(hash(&case["names"])));
        assert_eq!(trees.names.cache_root_hash(), Some(hash(&case["cache"])));
    }
    assert_eq!(removed_early, [24_992, 24_996, 24_997, 24_997]);
    assert_eq!(stale, [25_002, 25_125]);
    assert_eq!(signed_blocks, [(25_024, 5), (25_071, 4), (25_088, 1)]);
}

// The two pairs of signed updates have identical fields apart from the nonce.
// The TTL is relative to the key height, even when the pointer is unchanged.
#[test]
fn repeated_updates_charge_the_owner_and_only_extend_expiry_at_a_new_height() {
    let (input, store) = witness(include_bytes!("fixtures/roma_update_expiry_roots.json"));
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut results = Vec::new();
    for case in input["cases"].as_array().unwrap() {
        let height = case["height"].as_u64().unwrap();
        let owner = AccountPublicKey(hash(&case["owner"]).0);
        let name = hash(&case["name"]).0;
        let mut trees = opening(case, store.clone());
        let sender = trees.accounts.lookup(owner).unwrap().unwrap();
        let before = trees.names.name(name).unwrap().unwrap();
        let wire = bytes(&case["signed"]);
        let signed = SignedTransaction::<Transaction>::decode(&wire).unwrap();
        assert_eq!(signed.encode(), wire);
        let ctx = Context::transaction(height, Protocol::Roma);
        let start = trees.roots();
        let index = trees.names.cache_root_hash();
        let failed = batch::apply_micro(
            &[signed.clone(), signed.clone()],
            &mut trees,
            &ctx,
            &config,
            6_000_000.into(),
            0.into(),
        )
        .unwrap_err();
        assert_eq!(failed.index, 1);
        let batch::Failure::Transaction(error) = failed.failure else {
            panic!("expected a duplicate nonce")
        };
        assert_eq!(
            transactions::reasons::transaction(&error).unwrap().tag,
            "tx_nonce_already_used_for_account"
        );
        assert_eq!(trees.roots(), start);
        assert_eq!(trees.names.cache_root_hash(), index);

        let out = batch::apply_micro(
            &[signed],
            &mut trees,
            &ctx,
            &config,
            6_000_000.into(),
            0.into(),
        )
        .unwrap();
        assert_eq!(out.transactions.accepted.len(), 1);
        assert_eq!(out.fees, 20_000.into());
        let charged = trees.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(charged.nonce(), &sender.nonce().add(&1.into()));
        assert_eq!(charged.nonce(), &case["nonce"].as_u64().unwrap().into());
        assert_eq!(sender.balance(), &charged.balance().add(&20_000.into()));
        assert_eq!(trees.roots().accounts, Some(hash(&case["accounts"])));
        assert_eq!(trees.roots().hash(), hash(&case["state"]));
        assert_eq!(trees.names.root_hash(), Some(hash(&case["names"])));
        assert_eq!(trees.names.cache_root_hash(), Some(hash(&case["cache"])));
        let after = trees.names.name(name).unwrap().unwrap();
        assert_eq!(after.expires_by, (height + 50_000).into());
        assert_eq!(after.client_ttl, 36_000.into());
        let unchanged = before == after;
        assert_eq!(unchanged, start.names == trees.names.root_hash());
        assert_eq!(unchanged, index == trees.names.cache_root_hash());
        results.push((height, unchanged));
    }
    assert_eq!(
        results,
        [
            (25_129, false),
            (25_130, false),
            (25_264, false),
            (25_264, true)
        ]
    );
}

// Four signed transactions for 51coins.test on mainnet. Only this name is
// replayed. Restore the sender's exact record across unrelated nonce gaps.
#[test]
fn expired_preclaim_can_be_reused_and_claimed_with_stale_expiry_keys() {
    use ae_state::accounts::Account;
    const COMMITMENT: &str = "2440d8d1f1a16d26f18ae139940dc6452337f710687dc44653227755addcabb1";
    const NAME: &str = "59b85fc772de4bcf4b5417b409c0de1928b299ea29b7e15fd0c14c13150f8d1f";
    const FIRST: &str = "10000000030a0000cee21292503b1d1f8e86db26f8e2bc339ca4378d4591cdfef10b45f78946a9c8aef55d6f7357b100080cb0d96dd73afd8edf6db6da6e96db2dbae9730008";
    const SECOND: &str = "10000000030a0000d18c1292503b1d1f8e86db26f8e2bc339ca4378d4591cdfef10b45f78946a9c8aef55d6f7357b100080cb0d96dd73afd8edf6db6da6e96db2dbae9730008";
    const CLAIM: &str = "10000000030a000255d612acee2bfc7b977a97cfa5d522fb484f03bd19946cb33ea94edfc35fe870699138ac3f1b1f00080cb0d96dd73afdbac36db2dcc008";
    const UPDATE: &str = "10000000030a000255f612acee2bfc7b977a97cfa5d522fb484f03bd19946cb33ea94edfc35fe870699138ac3f1b1f00080cb0d96dd73afdbac36db2dcc008";

    let key = |s: &str| Nibbles::from_bytes(&hex::decode(s).unwrap());
    let owner = AccountPublicKey(
        hex::decode("6b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf")
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let network = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let mut trees =
        Trees::from_roots_lazy(&StateRoots::default(), None, None, MemoryStore::default());

    // A claim leaves the second preclaim's cache key behind. The update
    // also leaves the name's original expiry key beside the new one.
    for (height, before, after, wire, id, record, cache) in [
        (
            26_181,
            Some("ce0a01825b50880928ca80b3e3db16"),
            "ce0a01825b51880928ca80b3e38cf6",
            concat!(
                "f8990b01f842b8402ded94b7b929adbaa0dc9760787dc03377d9aed93425dbdae6a2ea9a30486dc7813a52",
                "3012491271188c858c629f662d10c0036c8631e1a4e7617fdc05d8780cb851f84f2101a1016b15fdcd7c1b",
                "a7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf825b51a1032440d8d1f1a16d26f18ae139",
                "940dc6452337f710687dc44653227755addcabb1824e20827530",
            ),
            COMMITMENT,
            "ea1f01a1016b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf826645826771",
            &[FIRST][..],
        ),
        (
            26_522,
            Some("ce0a01825b53880928ca80b3e2f0b6"),
            "ce0a01825b54880928ca80b3e2a296",
            concat!(
                "f8990b01f842b840f8ce7b00f1e3130ce1c818a325117327e823f815cca1b0285b87ad9ad692d03ea51965",
                "b0fb3acba1a7a91e3134c25f557e85e5d1174da7b8ba7bb073724e6f04b851f84f2101a1016b15fdcd7c1b",
                "a7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf825b54a1032440d8d1f1a16d26f18ae139",
                "940dc6452337f710687dc44653227755addcabb1824e20827530",
            ),
            COMMITMENT,
            "ea1f01a1016b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf82679a8268c6",
            &[SECOND][..],
        ),
        (
            26_523,
            None,
            "ce0a01825b55880928ca80b3e25473",
            concat!(
                "f8870b01f842b840f9cb675a987f310b20df3c7ed849aef699abca32177a1701abd52b78228174e5f7af00",
                "42c21067cf344e8b799780c3993ac9bd88aaf3699922757b8dd8811206b83ff83d2001a1016b15fdcd7c1b",
                "a7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf825b558c3531636f696e732e7465737482",
                "0208824e20827530",
            ),
            NAME,
            concat!(
                "f21e01a1016b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf83012aeb8763",
                "6c61696d656400c0",
            ),
            &[SECOND, CLAIM][..],
        ),
        (
            26_539,
            Some("ce0a01825b58880928ca80b3e16a10"),
            "ce0a01825b59880928ca80b3e11bf0",
            concat!(
                "f8d20b01f842b84011476af340329f162c596cbeda9a3463d90ae3cb9ea5265414fc687abcee75237dc087",
                "26c610b0269779f5336ceaa2c6fff7f5a7a3b88d85c2a7cb86a748400fb88af8882201a1016b15fdcd7c1b",
                "a7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf825b59a10259b85fc772de4bcf4b5417b4",
                "09c0de1928b299ea29b7e15fd0c14c13150f8d1f82c350f2f18e6163636f756e745f7075626b6579a10111",
                "53e0150fe542982d9af440900fafd14d31e25c54adb20c1a77efabeaeb1930828ca0824e20827530",
            ),
            NAME,
            concat!(
                "f8661e01a1016b15fdcd7c1ba7549e43bb95af62da98564bffcbcc05d7676b2a32f59fd054bf83012afb87",
                "636c61696d6564828ca0f2f18e6163636f756e745f7075626b6579a1011153e0150fe542982d9af440900f",
                "afd14d31e25c54adb20c1a77efabeaeb1930",
            ),
            &[SECOND, CLAIM, UPDATE][..],
        ),
    ] {
        if let Some(raw) = before {
            let sender = Account::deserialize(owner, &hex::decode(raw).unwrap()).unwrap();
            trees.accounts.enter(&sender).unwrap();
        }
        let raw = hex::decode(wire).unwrap();
        let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
        assert_eq!(signed.encode(), raw);
        let ctx = Context::transaction(height, Protocol::Roma);
        let result = batch::apply_micro(
            &[signed],
            &mut trees,
            &ctx,
            &config,
            6_000_000.into(),
            0.into(),
        )
        .unwrap();
        assert_eq!(result.transactions.accepted.len(), 1);
        assert_eq!(result.fees, 20_000.into());
        let charged = trees.accounts.lookup(owner).unwrap().unwrap();
        assert_eq!(charged.serialize().unwrap(), hex::decode(after).unwrap());

        if height == 26_181 {
            let expired = trees.names.prune(26_481, Protocol::Roma).unwrap();
            assert!(expired.is_empty());
        }
        let names = trees.names.tree();
        assert_eq!(names.iter().count(), 1);
        assert_eq!(
            names.get(&key(id)).unwrap(),
            Some(Value::Bytes(hex::decode(record).unwrap()))
        );
        let index = trees.names.cache();
        assert_eq!(index.iter().count(), cache.len());
        for k in cache {
            assert_eq!(index.get(&key(k)).unwrap(), Some(Value::Bytes(vec![0])));
        }

        // The old ID remains live through 26,481. The next key block
        // removes both entries, allowing the same ID to be preclaimed again.
        if height == 26_181 {
            let expired = trees.names.prune(26_482, Protocol::Roma).unwrap();
            assert!(expired.is_empty());
            assert_eq!(trees.names.root_hash(), None);
            assert_eq!(trees.names.cache_root_hash(), None);
        }
    }
}

// Only the two oracle tries are projected here. The six-root state
// commitment alone cannot distinguish an imported index from a live one.
#[test]
fn roma_contract_oracles_expire_after_their_last_live_height_across_snapshot_restore() {
    use ae_state::{
        oracles::Oracle,
        transport::{Config, ExpiryKeys, Limits},
    };

    let input: Json =
        serde_json::from_str(include_str!("fixtures/roma_contract_oracle_expiry.json")).unwrap();
    let changes = input["changes"].as_array().unwrap();
    let registrations = input["registrations"].as_array().unwrap();
    assert_eq!((registrations.len(), changes.len()), (11, 8));
    let oracle = |row: &Json| {
        let record = Oracle::deserialize(hash(&row["key"]).0, &bytes(&row["value"])).unwrap();
        assert_eq!(
            record.expires_by,
            Unsigned::from(row["height"].as_u64().unwrap() + 200)
        );
        record
    };
    let mut opening: Trees =
        Trees::from_roots_lazy(&StateRoots::default(), None, None, MemoryStore::default());
    let mut keys = Vec::new();
    for row in &registrations[..10] {
        opening.oracles.insert_oracle(&oracle(row)).unwrap();
        keys.push(bytes(&row["index"]));
    }
    keys.sort_unstable();
    let check = |trees: &Trees, row: &Json| {
        assert_eq!(trees.oracles.root_hash(), Some(hash(&row["registry"])));
        assert_eq!(trees.oracles.cache_root_hash(), Some(hash(&row["expiry"])));
    };
    check(&opening, &changes[0]);
    let wire = opening.serialize_to_binary(Limits::default()).unwrap();
    let rebuilt: Trees = Trees::deserialize_from_binary(
        &wire,
        MemoryStore::default(),
        MemoryStore::default(),
        Config::default(),
    )
    .unwrap();
    assert_eq!(rebuilt.roots(), opening.roots());
    assert_eq!(
        rebuilt.oracles.cache_root_hash(),
        Some(hash(&input["rebuilt"]))
    );
    assert_ne!(
        rebuilt.oracles.cache_root_hash(),
        opening.oracles.cache_root_hash()
    );

    let mut trees = Trees::deserialize_with_expiry_indexes(
        &wire,
        &opening.roots(),
        ExpiryKeys {
            root: None,
            keys: &[],
        },
        ExpiryKeys {
            root: opening.oracles.cache_root_hash(),
            keys: &keys,
        },
        Limits::default(),
    )
    .unwrap();
    let mut next = changes.iter().peekable();
    let mut expected = next.next().unwrap();
    check(&trees, expected);
    // The new registration is inside a microblock. Expiry runs once at
    // each key block, including heights with no registry changes.
    for height in 27_649..=27_828 {
        let refunds =
            ae_execution::oracles::prune(&mut trees.accounts, &mut trees.oracles, height).unwrap();
        assert!(refunds.is_empty());
        if height == 27_655 {
            check(&trees, expected);
            let row = &registrations[10];
            assert_eq!(row["height"], height);
            trees.oracles.insert_oracle(&oracle(row)).unwrap();
        }
        if next.peek().is_some_and(|row| row["height"] == height) {
            expected = next.next().unwrap();
        }
        check(&trees, expected);
        for row in registrations {
            let start = row["height"].as_u64().unwrap();
            let live = (start..=start + 200).contains(&height);
            let actual = trees.oracles.oracle(hash(&row["key"]).0).unwrap();
            assert_eq!(actual, live.then(|| oracle(row)));
            let index = Nibbles::from_bytes(&bytes(&row["index"]));
            assert_eq!(
                trees.oracles.cache().get(&index).unwrap(),
                live.then(|| Value::Bytes(vec![0]))
            );
        }
    }
    assert!(next.next().is_none());
    assert_eq!(trees.oracles.tree().iter().count(), 1);
    assert_eq!(trees.oracles.cache().iter().count(), 1);
    assert_eq!(trees.accounts.root_hash(), None);
}
