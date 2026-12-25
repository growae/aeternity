// Four mainnet microblocks from Roma. Only the selected signed transactions
// execute here. The name and expiry roots cover this one name in isolation.
use super::reward_cases::owner;
use super::*;
use ae_execution::{Event, names, transactions};
use ae_protocol::Protocol;
use ae_state::{Trees, accounts::Account, names::hashing};
use ae_trie::MemoryStore;
use ae_tx::TransactionKind;
use ae_types::AccountPublicKey;

fn event(v: &Value) -> Event {
    let account = owner(v);
    let delta = v["amount"].as_i64().unwrap();
    let amount = delta.unsigned_abs().into();
    match v["info"].as_str().unwrap() {
        "Chain.fee" if delta < 0 => Event::FeeDebit { account, amount },
        "Name.lock" if delta < 0 => Event::NameDebit { account, amount },
        "Chain.lock" if delta > 0 => {
            assert_eq!(account, AccountPublicKey::ZERO);
            Event::NameFeeLocked { amount }
        }
        _ => panic!("unexpected name transaction event"),
    }
}

fn apply(
    state: &mut Trees,
    net: &NetworkProfile,
    row: &Value,
    height: u64,
    position: usize,
    kind: TransactionKind,
) {
    let block = micro(row);
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&row["block"])
    );
    let previous = header(&row["previous"]);
    let leader = key(&row["leader"]);
    let current = Header::Micro(block.header.clone());
    let now = block.header.time;
    assert_eq!(leader.common.height, height);
    assert_eq!(block.header.common.height, height);
    headers::validate_standalone(&Header::Key(leader.clone()), net, leader.time).unwrap();
    let ctx = Context {
        previous: &previous,
        previous_key: &leader,
        recent_keys: &[],
    };
    headers::validate_header(&current, net, now, &ctx, &Checkpoints::new()).unwrap();
    admission::validate_pow_micro(&block, net, Some(&previous), &rules(now)).unwrap();
    let signed = &block.transactions[position];
    assert_eq!(signed.transaction().view().kind(), kind);
    let accounts = row["accounts"].as_array().unwrap();
    let claim = kind == TransactionKind::NameClaim;
    assert_eq!(accounts.len(), if claim { 2 } else { 1 });
    for a in accounts {
        let pk = owner(a);
        let expected = Account::deserialize(pk, &bytes(&a["before"])).unwrap();
        assert_eq!(state.accounts.lookup(pk).unwrap(), Some(expected));
    }
    let result = transactions::batch::apply_micro(
        std::slice::from_ref(signed),
        state,
        &ae_execution::Context::transaction(height, Protocol::Roma),
        &transactions::Config::primitives(net),
        rules(now).configured_gas_limit,
        BigInt::ZERO,
    )
    .unwrap();
    assert_eq!(result.fees, BigInt::from(20_000));
    assert_eq!(result.transactions.accepted.len(), 1);
    assert!(result.transactions.rejected.is_empty());
    let expected = row["events"].as_array().unwrap();
    assert_eq!(expected.len(), if claim { 3 } else { 1 });
    assert_eq!(result.transactions.events.len(), expected.len());
    for (actual, e) in result.transactions.events.iter().zip(expected) {
        assert_eq!(actual.transaction_hash, signed.hash());
        assert_eq!(hex::encode(actual.transaction_hash.0), e["hash"]);
        assert_eq!(actual.transaction_type, kind);
        assert_eq!(actual.transaction_type.native_name(), e["type"]);
        assert_eq!(actual.value, transactions::Event::Primitive(event(e)));
    }
    for a in accounts {
        let found = state.accounts.lookup(owner(a)).unwrap().unwrap();
        assert_eq!(found.serialize().unwrap(), bytes(&a["after"]));
    }
}

fn check(state: &Trees, data: &Value, index: usize) {
    let expected = &data["states"][index];
    assert_eq!(
        hex::encode(state.names.root_hash().unwrap().0),
        expected["names"]
    );
    assert_eq!(
        hex::encode(state.names.cache_root_hash().unwrap().0),
        expected["cache"]
    );
    let commitment = bytes(&data["commitment"]).try_into().unwrap();
    let actual = state
        .names
        .commitment(commitment)
        .unwrap()
        .map(|c| hex::encode(c.serialize().unwrap()));
    assert_eq!(actual.is_some(), matches!(index, 0 | 2 | 3 | 5..=7));
    assert_eq!(actual.as_deref(), expected["commitment"].as_str());
    let name = hashing::name_hash(b"zapmeta.test").0;
    assert_eq!(hex::encode(name), data["name_hash"]);
    let value = state.names.name(name).unwrap();
    if index == 0 {
        assert!(value.is_none());
    } else {
        assert_eq!(value.unwrap().serialize().unwrap(), bytes(&data["raw"]));
    }
}

fn prune(state: &mut Trees, height: u64) {
    let accounts = state.accounts.root_hash();
    let events = names::prune(
        &mut state.accounts,
        &mut state.names,
        height,
        Protocol::Roma,
    )
    .unwrap();
    assert!(events.is_empty());
    assert_eq!(state.accounts.root_hash(), accounts);
}

#[test]
fn roma_third_owner_reenters_a_commitment_on_the_key_that_pruned_it() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_third_owner.json")).unwrap();
    assert_eq!(data["name"], "zapmeta.test");
    let blocks = data["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 4);
    assert_eq!(
        header(&blocks[2]["previous"]),
        Header::Micro(micro(&blocks[1]).header)
    );
    assert_eq!(header(&blocks[3]["previous"]), header(&blocks[3]["leader"]));
    let network = NetworkProfile::mainnet();
    let mut state: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    // Only the original owner spends twice. Seed each account once, including
    // the locked-fee account at its observed value before the name claim.
    let mut seen = BTreeSet::new();
    for row in blocks {
        for entry in row["accounts"].as_array().unwrap() {
            if seen.insert(owner(entry).0) {
                let before = Account::deserialize(owner(entry), &bytes(&entry["before"])).unwrap();
                state.accounts.enter(&before).unwrap();
            }
        }
    }
    assert_eq!(seen.len(), 4);
    let preclaim = TransactionKind::NamePreclaim;
    apply(&mut state, &network, &blocks[0], 18_532, 1, preclaim);
    check(&state, &data, 0);
    apply(
        &mut state,
        &network,
        &blocks[1],
        18_618,
        0,
        TransactionKind::NameClaim,
    );
    check(&state, &data, 1);
    apply(&mut state, &network, &blocks[2], 18_618, 0, preclaim);
    check(&state, &data, 2);
    // The first owner's old slot removes the second owner's commitment.
    prune(&mut state, 18_832);
    check(&state, &data, 3);
    prune(&mut state, 18_833);
    check(&state, &data, 4);
    apply(&mut state, &network, &blocks[3], 18_833, 7, preclaim);
    check(&state, &data, 5);
    prune(&mut state, 18_852);
    check(&state, &data, 6);

    // Original-runtime projection beyond the verified window. With no new
    // writes, the second slot removes the third commitment on key 18,919.
    // The last slot later changes only the expiry root.
    for (height, index) in [(18_918, 7), (18_919, 8), (19_133, 9), (19_134, 10)] {
        prune(&mut state, height);
        check(&state, &data, index);
    }
}
