// The same account registers, extends, asks and answers. The response
// is the first transaction in a microblock with three unrelated spends.
use super::*;
use ae_state::oracles::{Oracles, QueryFilter, query_id};
use ae_tx::{OracleTransaction, TransactionKind};
use ae_types::{Id, IdTag};

pub(super) fn kind(
    history: &J,
    row: usize,
    position: usize,
    tx_hash: Hash256,
    tx: &OracleTransaction,
) -> TransactionKind {
    assert_eq!(position, 0);
    let (index, step) = history["steps"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .find(|(_, s)| s["row"] == row)
        .unwrap();
    assert_eq!(hash(&step["tx"]), tx_hash);
    assert_eq!(tx.account().0, hash(&history["operator"]).0);
    assert_eq!(tx.nonce(), &(16_408 + u64::try_from(index).unwrap()).into());
    assert_eq!(tx.fee(), &20_000u64.into());
    assert_eq!(tx.ttl(), &0u64.into());
    let expected = [OracleRegister, OracleExtend, OracleQuery, OracleResponse][index];
    assert_eq!(tx.operation().kind(), expected);
    expected
}

// Validate the operator, open or closed query and both full tries at
// the canonical tip, at stored events and throughout restored history.
// Extension and response each leave the earlier expiry key in the cache.
pub(super) fn check<S: ae_trie::NodeReader>(history: &J, row: usize, state: &Oracles<S, S>) {
    let steps = history["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 4);
    let stage = steps.partition_point(|event| event["row"].as_u64().unwrap() <= row as u64);
    let operator = hash(&history["operator"]).0;
    let id = hash(&history["query"]).0;
    let oracle = state.oracle(operator).unwrap();
    let query = state.query(operator, id).unwrap();
    if stage == 0 {
        assert!(state.tree().root_hash().is_none());
        assert!(state.cache().root_hash().is_none());
        assert!(oracle.is_none() && query.is_none());
        return;
    }
    let image = &steps[stage - 1];
    let tree = super::super::super::super::continuation::pairs(&image["tree"]);
    let cache = super::super::super::super::continuation::pairs(&image["cache"]);
    assert_eq!(cache.len(), stage);
    assert_eq!(entries(state.tree()), tree);
    assert_eq!(entries(state.cache()), cache);
    let oracle = oracle.unwrap();
    assert_eq!(oracle.serialize().unwrap(), tree[0].1);
    assert_eq!(oracle.query_format, b"string()");
    assert_eq!(oracle.response_format, b"boolean()");
    assert_eq!(oracle.query_fee, 20_000u64.into());
    assert_eq!(oracle.abi_version, 0u64.into());
    assert_eq!(
        oracle.expires_by,
        if stage == 1 {
            19_108u64.into()
        } else {
            20_108u64.into()
        }
    );
    if stage < 3 {
        assert!(query.is_none());
        assert!(state.query_ids(operator).unwrap().is_empty());
        return;
    }
    let query = query.unwrap();
    let open = stage == 3;
    assert_eq!(query.serialize().unwrap(), tree[1].1);
    assert_eq!(
        query_id(AccountPublicKey(operator), &16_410u64.into(), operator).0,
        id
    );
    assert_eq!(query.id, id);
    assert_eq!(query.sender, Id::new(IdTag::Account, operator));
    assert_eq!(query.sender_nonce, 16_410u64.into());
    assert_eq!(query.oracle, Id::new(IdTag::Oracle, operator));
    assert_eq!(query.query, b"Is it raining in Berlin?");
    assert_eq!(
        query.response.as_deref(),
        (!open).then_some(b"true".as_slice())
    );
    assert_eq!(
        query.expires_by,
        if open {
            18_874u64.into()
        } else {
            18_875u64.into()
        }
    );
    assert_eq!(query.response_ttl, 1_000u64.into());
    assert_eq!(query.fee, oracle.query_fee);
    assert_eq!(state.query_ids(operator).unwrap(), [id]);
    for (filter, present) in [
        (QueryFilter::Open, open),
        (QueryFilter::Closed, !open),
        (QueryFilter::All, true),
    ] {
        let visible = state.queries(operator, None, filter, 2).unwrap();
        assert_eq!(
            visible.as_slice(),
            if present {
                std::slice::from_ref(&query)
            } else {
                &[]
            }
        );
    }
}
