use ae_codec::headers::{Header, HeaderMode};
use ae_state::{
    Trees,
    accounts::{Account, Accounts},
    calls::Calls,
    contracts::Contracts,
    names::Names,
    oracles::Oracles,
};
use ae_trie::{Nibbles, NodeReader, Trie, Value};
use ae_types::{AccountPublicKey, Hash256};
use serde_json::Value as J;

const TREE_NAMES: [&str; 8] = [
    "accounts",
    "calls",
    "channels",
    "contracts",
    "names",
    "oracles",
    "name_expiry",
    "oracle_expiry",
];

fn bytes(value: &J) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}

fn trie(rows: &J) -> Trie {
    let mut tree = Trie::default();
    let mut previous = None;
    for row in rows.as_array().unwrap() {
        let key = bytes(&row["key"]);
        assert!(previous.as_ref().is_none_or(|p: &Vec<u8>| p < &key));
        tree.put(
            &Nibbles::from_bytes(&key),
            Value::Bytes(bytes(&row["value"])),
        )
        .unwrap();
        previous = Some(key);
    }
    tree
}

fn exact_entries<S: NodeReader>(tree: &Trie<S>, expected: &J) {
    let mut actual: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|pair| (pair[0] << 4) | pair[1])
                .collect();
            let Value::Bytes(value) = value else {
                panic!("expected raw serialized state leaf")
            };
            (key, value)
        })
        .collect();
    actual.sort_by(|a, b| a.0.cmp(&b.0));
    let expected: Vec<_> = expected
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
        .collect();
    assert_eq!(actual, expected);
}

fn root(hash: Option<Hash256>) -> String {
    hash.map(|h| hex::encode(h.0)).unwrap_or_default()
}

#[test]
fn complete_mainnet_key_4051_raw_leaves_rebuild_all_eight_original_roots() {
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/mainnet_key4051_raw_trees.json")).unwrap();
    assert_eq!(fixture["height"], 4051);
    let raw = &fixture["trees"];
    let expected_counts = [909, 0, 1, 0, 2, 0, 4, 0];
    for (name, count) in TREE_NAMES.into_iter().zip(expected_counts) {
        assert_eq!(raw[name].as_array().unwrap().len(), count, "{name}");
    }
    let accounts = trie(&raw["accounts"]);
    let calls = trie(&raw["calls"]);
    let channels = trie(&raw["channels"]);
    let contracts = trie(&raw["contracts"]);
    let names = trie(&raw["names"]);
    let name_expiry = trie(&raw["name_expiry"]);
    let oracles = trie(&raw["oracles"]);
    let oracle_expiry = trie(&raw["oracle_expiry"]);
    // Attach the exact captured auxiliary tries, including retained expiry
    // entries. Rebuilding them from live objects would change this checkpoint.
    let state = Trees {
        accounts: Accounts::from_root(accounts.root_hash(), accounts.into_store()).unwrap(),
        calls: Calls::from_root(calls.root_hash(), calls.into_store()).unwrap(),
        channels: channels.into(),
        contracts: Contracts::from_root(contracts.root_hash(), contracts.into_store()).unwrap(),
        names: Names::from_roots(
            names.root_hash(),
            name_expiry.root_hash(),
            names.into_store(),
            name_expiry.into_store(),
        )
        .unwrap(),
        oracles: Oracles::from_roots(
            oracles.root_hash(),
            oracle_expiry.root_hash(),
            oracles.into_store(),
            oracle_expiry.into_store(),
        )
        .unwrap(),
    };
    for ((name, tree), expected) in TREE_NAMES
        .into_iter()
        .zip([
            state.accounts.tree(),
            state.calls.tree(),
            state.channels.tree(),
            state.contracts.tree(),
            state.names.tree(),
            state.oracles.tree(),
            state.names.cache(),
            state.oracles.cache(),
        ])
        .zip(fixture["roots"].as_array().unwrap())
    {
        assert_eq!(root(tree.root_hash()), expected.as_str().unwrap(), "{name}");
        exact_entries(tree, &raw[name]);
    }
    for row in raw["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row["key"]).try_into().unwrap());
        let encoded = bytes(&row["value"]);
        let account = Account::deserialize(key, &encoded).unwrap();
        assert_eq!(account.serialize().unwrap(), encoded);
        assert_eq!(
            state
                .accounts
                .lookup(key)
                .unwrap()
                .unwrap()
                .serialize()
                .unwrap(),
            encoded
        );
    }
    let header = Header::decode(&bytes(&fixture["header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(hex::encode(header.hash().unwrap().0), fixture["hash"]);
    let Header::Key(key) = header else {
        panic!("expected mainnet closing key")
    };
    assert_eq!(key.common.height, 4051);
    assert_eq!(key.common.version, 1);
    assert_eq!(state.roots().hash().0, key.common.state_hash);
    assert_eq!(hex::encode(state.roots().hash().0), fixture["state"]);
    // This checks exact state materialization. It does not admit a checkpoint,
    // validate cumulative work/history, or execute a successor transaction.
}
