// Roma 18,940-1 consumes a commitment and reuses the same ID four slots
// later. The fixture contains just the prestate nodes needed for this batch.
use super::*;
use ae_execution::{
    names,
    transactions::{self, batch},
};
use ae_protocol::Protocol;
use ae_state::{StateRoots, Trees, names::hashing};
use ae_trie::{MemoryStore, Nibbles, NodeWriter};
use ae_types::Hash256;

const HEIGHT: u64 = 18_940;

pub(super) fn root(v: &Value) -> Option<Hash256> {
    if v == "" {
        None
    } else {
        Some(Hash256(bytes(v).try_into().unwrap()))
    }
}

pub(super) fn prestate(data: &Value, parent: &Header) -> Trees {
    let mut nodes = MemoryStore::default();
    for node in data["nodes"].as_array().unwrap() {
        let raw = bytes(node);
        nodes.put_node(ae_crypto::blake2b_256(&raw), raw).unwrap();
    }
    assert_eq!(nodes.nodes().len(), data["nodes"].as_array().unwrap().len());
    let r = &data["roots"];
    let state = StateRoots {
        accounts: root(&r[0]),
        calls: root(&r[1]),
        channels: root(&r[2]),
        contracts: root(&r[3]),
        names: root(&r[4]),
        oracles: root(&r[5]),
    };
    assert_eq!(state.hash().0, parent.common().state_hash);
    // The two expiry roots are checked separately from the block's state hash.
    Trees::from_roots_lazy(&state, root(&r[6]), root(&r[7]), nodes)
}

fn check_reuse(trees: &Trees, data: &Value, count: usize) {
    let commitment = bytes(&data["commitment"]).try_into().unwrap();
    let current = trees
        .names
        .commitment(commitment)
        .unwrap()
        .map(|c| c.serialize().unwrap());
    let expected = match count {
        0..=1 => Some(bytes(&data["before"])),
        2..=5 => None,
        _ => Some(bytes(&data["after"])),
    };
    assert_eq!(current, expected);
    let name = trees
        .names
        .name(hashing::name_hash(b"liliass.test").0)
        .unwrap();
    assert_eq!(
        name.map(|n| n.serialize().unwrap()),
        (count >= 2).then(|| bytes(&data["name"]))
    );
    // The old commitment slot outlives the claim. The new owner adds
    // another deadline and the original claim keeps its own expiry.
    let slots = data["slots"].as_array().unwrap();
    assert_eq!(slots.len(), 3);
    for (slot, exists) in slots.iter().zip([true, count >= 6, count >= 2]) {
        let key = Nibbles::from_bytes(&bytes(slot));
        let value = trees.names.cache().get(&key).unwrap();
        assert_eq!(value, exists.then(|| ae_trie::Value::Bytes(vec![0])));
    }
}

fn check_prefix(trees: &Trees, data: &Value, count: usize) {
    let expected = &data["prefixes"][count - 1];
    let roots = trees.roots();
    assert_eq!(roots.accounts, root(&expected[0]));
    assert_eq!(roots.names, root(&expected[1]));
    assert_eq!(trees.names.cache_root_hash(), root(&expected[2]));
    assert_eq!(Some(roots.hash()), root(&expected[3]));
    // No transaction here changes any of the remaining trees.
    let unchanged = &data["roots"];
    assert_eq!(roots.calls, root(&unchanged[1]));
    assert_eq!(roots.channels, root(&unchanged[2]));
    assert_eq!(roots.contracts, root(&unchanged[3]));
    assert_eq!(roots.oracles, root(&unchanged[5]));
    assert_eq!(trees.oracles.cache_root_hash(), root(&unchanged[7]));
    check_reuse(trees, data, count);
}

#[test]
fn roma_claim_releases_the_commitment_for_another_owner_in_the_same_microblock() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_reuse.json")).unwrap();
    let block = micro(&data);
    let previous = header(&data["previous"]);
    let leader = key(&data["leader"]);
    let now = block.header.time;
    let net = NetworkProfile::mainnet();
    let ctx = Context {
        previous: &previous,
        previous_key: &leader,
        recent_keys: &[],
    };
    let head = Header::Micro(block.header.clone());
    assert_eq!(
        hex::encode(head.hash().unwrap().0),
        "9679e81069c9ac965f23da18ff9c34e3b2b0fa36deaca30a27efe10f4ca94684"
    );
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&data["block"])
    );
    assert_eq!(leader.common.height, HEIGHT);
    assert_eq!(block.header.common.height, HEIGHT);
    headers::validate_standalone(&Header::Key(leader.clone()), &net, leader.time).unwrap();
    headers::validate_header(&head, &net, now, &ctx, &Checkpoints::new()).unwrap();
    admission::validate_pow_micro(&block, &net, Some(&previous), &rules(now)).unwrap();
    let txs = &block.transactions;
    assert_eq!(txs.len(), 20);
    assert_eq!(data["prefixes"].as_array().unwrap().len(), txs.len());
    let context = ae_execution::Context::transaction(HEIGHT, Protocol::Roma);
    let config = transactions::Config::primitives(&net);
    let limit = rules(now).configured_gas_limit;
    let prior_fees = BigInt::from(3_200_000);
    let mut state = prestate(&data, &previous);
    check_reuse(&state, &data, 0);

    // The original strict executor rejects this ordering at the second
    // transaction. The earlier successful slot must also roll back.
    let mut reversed = txs.clone();
    reversed.swap(1, 5);
    let opening = state.roots();
    let cache = state.names.cache_root_hash();
    let error = batch::apply_micro(
        &reversed,
        &mut state,
        &context,
        &config,
        limit.clone(),
        prior_fees.clone(),
    )
    .unwrap_err();
    assert_eq!(error.index, 1);
    let batch::Failure::Transaction(cause) = error.failure else {
        panic!("expected a transaction failure")
    };
    assert!(matches!(
        *cause,
        transactions::Error::Primitive(ae_execution::Error::Naming(
            names::Failure::CommitmentAlreadyPresent
        ))
    ));
    assert_eq!(state.roots(), opening);
    assert_eq!(state.names.cache_root_hash(), cache);
    check_reuse(&state, &data, 0);

    let mut ordered = state.clone();
    let full = batch::apply_micro(
        txs,
        &mut state,
        &context,
        &config,
        limit.clone(),
        prior_fees.clone(),
    )
    .unwrap();
    assert_eq!(full.fees, BigInt::from(3_600_000));
    assert_eq!(full.transactions.accepted.len(), 20);
    assert!(full.transactions.rejected.is_empty());
    assert_eq!(full.transactions.events.len(), 48);
    assert_eq!(state.roots().hash().0, block.header.common.state_hash);
    check_prefix(&state, &data, 20);

    let mut gas = limit;
    let mut fees = prior_fees;
    let mut events = Vec::new();
    for (i, signed) in txs.iter().enumerate() {
        let step = batch::apply_micro(
            std::slice::from_ref(signed),
            &mut ordered,
            &context,
            &config,
            gas,
            fees,
        )
        .unwrap();
        gas = step.transactions.remaining_gas.unwrap();
        fees = step.fees;
        events.extend(step.transactions.events);
        check_prefix(&ordered, &data, i + 1);
    }
    assert_eq!(fees, full.fees);
    assert_eq!(Some(gas), full.transactions.remaining_gas);
    assert_eq!(events, full.transactions.events);
}
