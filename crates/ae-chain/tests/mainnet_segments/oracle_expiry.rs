// The four selected Roma microblocks contain all the oracle writes through
// the two deadlines. Execute every transaction in those blocks on just the
// affected accounts. Only the oracle and expiry roots are global here.
use super::reward_cases::owner;
use super::*;
use ae_execution::{Event, oracles, transactions};
use ae_protocol::Protocol;
use ae_state::{
    Trees,
    accounts::Account,
    oracles::{QueryFilter, query_id},
};
use ae_trie::{MemoryStore, Nibbles, NodeReader, Trie};
use ae_tx::TransactionKind;
use ae_types::AccountPublicKey;

fn check_leaves<S: NodeReader>(tree: &Trie<S>, values: &Value) {
    let expected = values.as_array().unwrap();
    assert_eq!(tree.iter().count(), expected.len());
    for row in expected {
        let key = Nibbles::from_bytes(&bytes(&row["key"]));
        assert_eq!(
            tree.get(&key).unwrap(),
            Some(ae_trie::Value::Bytes(bytes(&row["value"])))
        );
    }
}

fn check(state: &Trees, data: &Value, index: usize) {
    let expected = &data["states"][index];
    let tree = &state.oracles;
    assert_eq!(hex::encode(tree.root_hash().unwrap().0), expected["root"]);
    assert_eq!(
        hex::encode(tree.cache_root_hash().unwrap().0),
        expected["expiry"]
    );
    check_leaves(tree.tree(), &expected["tree"]);
    check_leaves(tree.cache(), &expected["cache"]);
    let operator = bytes(&data["operator"]).try_into().unwrap();
    let oracle = tree.oracle(operator).unwrap().unwrap();
    assert_eq!(
        oracle.expires_by,
        if index == 0 { 19_108u64 } else { 20_108u64 }.into()
    );
    assert_eq!(oracle.public_key, operator);
    assert_eq!(oracle.query_fee, 20_000u64.into());
    let id = query_id(AccountPublicKey(operator), &16_410u64.into(), operator).0;
    assert_eq!(hex::encode(id), data["query_id"]);
    let q = tree.query(operator, id).unwrap();
    assert_eq!(q.is_some(), matches!(index, 2..=4));
    if let Some(query) = &q {
        assert_eq!(query.query.as_slice(), b"Is it raining in Berlin?");
        assert_eq!(query.sender.value, operator);
        assert_eq!(query.oracle.value, operator);
        assert_eq!(query.sender_nonce, 16_410u64.into());
        assert_eq!(query.response_ttl, 1_000u64.into());
        assert_eq!(query.fee, 20_000u64.into());
        assert_eq!(query.is_open(), index == 2);
        assert_eq!(
            query.expires_by,
            if index == 2 { 18_874u64 } else { 18_875u64 }.into()
        );
        assert_eq!(
            query.response.as_deref(),
            (index != 2).then_some(&b"true"[..])
        );
    }
    assert_eq!(
        tree.query_ids(operator).unwrap(),
        q.iter().map(|q| q.id).collect::<Vec<_>>()
    );
    for (filter, visible) in [
        (QueryFilter::Open, index == 2),
        (QueryFilter::Closed, matches!(index, 3 | 4)),
        (QueryFilter::All, q.is_some()),
    ] {
        let results = tree.queries(operator, None, filter, 2).unwrap();
        assert_eq!(results.as_slice(), if visible { q.as_slice() } else { &[] });
    }
}

fn event(v: &Value) -> Event {
    let account = owner(v);
    let delta = v["amount"].as_i64().unwrap();
    let amount = delta.unsigned_abs().into();
    match v["info"].as_str().unwrap() {
        "Chain.fee" if delta < 0 => Event::FeeDebit { account, amount },
        "Oracle.queryfee" if delta > 0 => Event::OracleQueryFee { account, amount },
        "Spend.amount" if delta > 0 => Event::Spend {
            from: account,
            to: AccountPublicKey(bytes(&v["recipient"]).try_into().unwrap()),
            amount,
        },
        _ => panic!("unexpected event"),
    }
}

fn apply(state: &mut Trees, net: &NetworkProfile, row: &Value, kind: TransactionKind, height: u64) {
    let block = micro(row);
    assert_eq!(
        Block::Micro(block.clone()).encode().unwrap(),
        bytes(&row["block"])
    );
    let leader = key(&row["leader"]);
    let previous = header(&row["previous"]);
    let now = block.header.time;
    assert_eq!(leader.common.height, height);
    assert_eq!(block.header.common.height, height);
    headers::validate_standalone(&Header::Key(leader.clone()), net, leader.time).unwrap();
    let ctx = Context {
        previous: &previous,
        previous_key: &leader,
        recent_keys: &[],
    };
    headers::validate_header(
        &Header::Micro(block.header.clone()),
        net,
        now,
        &ctx,
        &Checkpoints::new(),
    )
    .unwrap();
    admission::validate_pow_micro(&block, net, Some(&previous), &rules(now)).unwrap();
    let txs = &block.transactions;
    let response = kind == TransactionKind::OracleResponse;
    assert_eq!(txs.len(), if response { 4 } else { 1 });
    assert_eq!(txs[0].transaction().view().kind(), kind);
    assert!(
        txs[1..]
            .iter()
            .all(|tx| tx.transaction().view().kind() == TransactionKind::Spend)
    );
    let accounts = row["accounts"].as_array().unwrap();
    for r in accounts {
        let expected = r["before"]
            .as_str()
            .map(|_| Account::deserialize(owner(r), &bytes(&r["before"])).unwrap());
        assert_eq!(state.accounts.lookup(owner(r)).unwrap(), expected);
    }
    let result = transactions::batch::apply_micro(
        txs,
        state,
        &ae_execution::Context::transaction(height, Protocol::Roma),
        &transactions::Config::primitives(net),
        rules(now).configured_gas_limit,
        BigInt::ZERO,
    )
    .unwrap();
    assert_eq!(result.transactions.accepted.len(), txs.len());
    assert!(result.transactions.rejected.is_empty());
    // The escrow debit is included in the query's account event, but only
    // the transaction fee contributes to the generation fee pool.
    assert_eq!(result.fees, BigInt::from(20_000 * txs.len()));
    let events = row["events"].as_array().unwrap();
    assert_eq!(events.len(), if response { 8 } else { 1 });
    assert_eq!(result.transactions.events.len(), events.len());
    for (v, actual) in events.iter().zip(&result.transactions.events) {
        assert_eq!(hex::encode(actual.transaction_hash.0), v["hash"]);
        assert_eq!(actual.transaction_type.native_name(), v["type"]);
        assert_eq!(actual.value, transactions::Event::Primitive(event(v)));
    }
    for r in accounts {
        let found = state.accounts.lookup(owner(r)).unwrap().unwrap();
        assert_eq!(found.serialize().unwrap(), bytes(&r["after"]));
    }
}

#[test]
fn roma_answered_query_survives_the_stale_slot_then_expires_without_refund() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_oracle_expiry.json")).unwrap();
    let blocks = data["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 4);
    let net = NetworkProfile::mainnet();
    let mut state: Trees =
        Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
    let mut seen = BTreeSet::new();
    for r in blocks
        .iter()
        .flat_map(|b| b["accounts"].as_array().unwrap())
    {
        let pk = owner(r);
        if seen.insert(pk.0) && !r["before"].is_null() {
            let account = Account::deserialize(pk, &bytes(&r["before"])).unwrap();
            state.accounts.enter(&account).unwrap();
        }
    }
    assert_eq!(seen.len(), 5);
    use TransactionKind::{OracleExtend, OracleQuery, OracleRegister, OracleResponse};
    for (i, kind) in [OracleRegister, OracleExtend, OracleQuery, OracleResponse]
        .into_iter()
        .enumerate()
    {
        apply(
            &mut state,
            &net,
            &blocks[i],
            kind,
            if i == 3 { 17_875 } else { 17_874 },
        );
        check(&state, &data, i);
    }
    let operator = AccountPublicKey(bytes(&data["operator"]).try_into().unwrap());
    let before = state.accounts.lookup(operator).unwrap().unwrap();
    assert_eq!(before.serialize().unwrap(), bytes(&data["expiry_account"]));
    let root = state.accounts.root_hash();
    // No intervening oracle writes. The response moved the query deadline
    // by one key. The stale cache slot must leave the closed query visible.
    let pruning = data["pruning"].as_array().unwrap();
    assert_eq!(pruning.len(), 2);
    for (i, row) in pruning.iter().enumerate() {
        let current = key(&row["key"]);
        let previous = header(&row["previous"]);
        assert_eq!(current.common.height, 18_875 + i as u64);
        assert_eq!(current.common.previous_hash, previous.hash().unwrap().0);
        if i == 1 {
            assert_eq!(
                current.common.previous_key_hash,
                Header::Key(key(&pruning[0]["key"])).hash().unwrap().0
            );
        }
        headers::validate_standalone(&Header::Key(current.clone()), &net, current.time).unwrap();
        let events = oracles::prune(
            &mut state.accounts,
            &mut state.oracles,
            current.common.height,
        )
        .unwrap();
        assert!(events.is_empty());
        assert_eq!(state.accounts.root_hash(), root);
        assert_eq!(
            state.accounts.lookup(operator).unwrap().as_ref(),
            Some(&before)
        );
        check(&state, &data, i + 4);
    }
}
