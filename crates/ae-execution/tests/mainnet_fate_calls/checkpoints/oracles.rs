use super::*;
use crate::historical_state::{open, roots};
use ae_state::oracles::Query;
use ae_tx::{CanonicalTransaction, OracleOperation, OracleTransaction};
use ae_types::Hash256;
use std::collections::BTreeMap;

type Pending = BTreeMap<([u8; 32], [u8; 32]), Query>;

// The first contract call creates six queries. Later signed responses must
// settle those same queries, including two after the second contract call.
fn remember_queries(state: &Trees, height: &Unsigned, step: &J, pending: &mut Pending) {
    for event in step["events"].as_array().unwrap() {
        if event[2] != "Oracle.query" {
            continue;
        }
        let tx = OracleTransaction::decode(&bytes(&event[3])).unwrap();
        let OracleOperation::Query {
            oracle,
            query,
            query_fee,
            query_ttl,
            response_ttl,
        } = tx.operation()
        else {
            panic!("expected oracle query")
        };
        let entry = Query::new(
            *oracle,
            tx.account(),
            tx.nonce().clone(),
            query.clone(),
            query_fee.clone(),
            height.add(&query_ttl.delta(height).unwrap()),
            response_ttl.clone(),
        )
        .unwrap();
        let k = (oracle.value, entry.id);
        let stored = state.oracles.query(k.0, k.1).unwrap().unwrap();
        assert_eq!(stored, entry);
        assert!(pending.insert(k, entry).is_none());
    }
}

// An unavailable oracle trie must stop candidate selection as well as strict
// block replay. In the extension block a valid spend comes before the error.
pub(super) fn missing_oracle_nodes(
    state: &Trees,
    signed: &[SignedTransaction<Transaction>],
    index: usize,
    context: &Context,
    config: &transactions::Config<'_>,
) {
    let before = roots(state);
    let mut incomplete = state.clone();
    incomplete.oracles = Trees::<ae_trie::MemoryStore, ae_trie::MemoryStore>::from_roots_lazy(
        &before.0,
        before.1,
        before.2,
        ae_trie::MemoryStore::default(),
    )
    .oracles;
    for mode in [batch::Mode::Strict, batch::Mode::SkipInvalid] {
        let options = batch::Options {
            mode,
            ..Default::default()
        };
        let error = batch::apply(signed, &mut incomplete, context, config, &options).unwrap_err();
        assert_eq!(error.index, index);
        assert!(error.failure.is_operational());
        assert_eq!(roots(&incomplete), before);
    }
}

// The intervening microblocks left both oracle roots unchanged. For the
// accounts comparison, OTP also applies only the refunds to the saved state.
fn prune_answers(state: &mut Trees, answers: &[Query], changes: &J, refunds: &J) {
    use ae_execution::{Event, oracles};
    let refund = Event::OracleRefund {
        account: AccountPublicKey(key(&refunds["account"])),
        amount: number(&refunds["each"]),
    };

    assert_eq!(answers.len(), 6);
    let mut expected = (state.oracles.root_hash(), state.oracles.cache_root_hash());
    for height in 283812_u64..=283833 {
        if let Some(roots) = changes.get(height.to_string()) {
            expected = (Some(Hash256(key(&roots[0]))), Some(Hash256(key(&roots[1]))));
        }
        let before = state.roots().accounts;
        let events = oracles::prune(&mut state.accounts, &mut state.oracles, height).unwrap();
        if height == refunds["height"].as_u64().unwrap() {
            // Six older requests went unanswered. The newer six below were paid.
            assert_eq!(events, vec![refund.clone(); 6]);
            assert_eq!(
                state.roots().accounts,
                Some(Hash256(key(&refunds["projected_accounts"])))
            );
        } else {
            assert!(events.is_empty());
            assert_eq!(state.roots().accounts, before);
        }
        assert_eq!(
            (state.oracles.root_hash(), state.oracles.cache_root_hash()),
            expected,
            "oracle state at {height}"
        );
        for answer in answers {
            let result = state.oracles.query(answer.oracle.value, answer.id).unwrap();
            assert_eq!(answer.expires_by, 283831u64.into());
            assert_eq!(result.as_ref(), (height <= 283831).then_some(answer));
        }
    }
}

#[test]
fn lima_contract_oracle_queries_and_signed_responses_match_historical_roots() {
    let data: J = serde_json::from_str(include_str!("../../fixtures/lima_oracles.json")).unwrap();
    for profile in DATA["profiles"].as_array().unwrap() {
        let (mut extended, mut settled, mut blocks) = (0, 0, 0);
        for generation in data.as_array().unwrap() {
            let mut row = generation["context"].clone();
            let height = number(&row["height"]);
            let opening =
                Header::decode(&bytes(&generation["opening_key"]), HeaderMode::ProofOfWork)
                    .unwrap();
            let key_hash = opening.hash().unwrap().0;
            assert_eq!(key_hash, key(&row["key_hash"]));
            let Header::Key(k) = opening else {
                panic!("expected key block")
            };
            assert_eq!(k.common.height, row["height"].as_u64().unwrap());
            assert_eq!(k.common.version, 4);
            assert_eq!(k.beneficiary, key(&row["beneficiary"]));
            let parent =
                Header::decode(&bytes(&generation["parent"]), HeaderMode::ProofOfWork).unwrap();
            assert_eq!(parent.common().previous_key_hash, key_hash);
            let mut previous = parent.hash().unwrap().0;
            let mut state = open(generation, parent.common().state_hash);
            let mut fees = generation["prior_fees"].as_u64().unwrap();
            let mut pending = Pending::new();
            let mut answers = vec![];
            for step in generation["steps"].as_array().unwrap() {
                let block =
                    Header::decode(&bytes(&step["header"]), HeaderMode::ProofOfWork).unwrap();
                let hash = block.hash().unwrap().0;
                let Header::Micro(m) = block else {
                    panic!("expected microblock")
                };
                assert_eq!(m.common.previous_hash, previous);
                assert_eq!(m.common.previous_key_hash, key_hash);
                assert_eq!(m.common.height, k.common.height);
                assert_eq!(m.common.version, k.common.version);
                row["time"] = json!(m.time);
                let signed = decode_body(step, &m);
                let before = state.oracles.clone();
                fees = with_config(&row, profile, |context, config| {
                    if let Some(index) = signed.iter().position(|tx| {
                        matches!(tx.transaction().leaf(), TransactionLeaf::Oracle(_))
                    }) {
                        missing_oracle_nodes(&state, &signed, index, context, &config);
                    } else if step["events"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|e| e[2] == "Oracle.query")
                    {
                        missing_oracle_nodes(&state, &signed, 0, context, &config);
                    }
                    execute_step(&mut state, context, &config, &signed, step, fees, roots)
                });
                let (committed, names, oracles) = roots(&state);
                assert_eq!(committed.hash().0, m.common.state_hash);
                assert_eq!(names, Some(Hash256(key(&step["expiry"][0]))));
                assert_eq!(oracles, Some(Hash256(key(&step["expiry"][1]))));
                remember_queries(&state, &height, step, &mut pending);
                for tx in &signed {
                    let TransactionLeaf::Oracle(op) = tx.transaction().leaf() else {
                        continue;
                    };
                    let oracle = op.account().0;
                    match op.operation() {
                        OracleOperation::Extend { delta } => {
                            let mut expect = before.oracle(oracle).unwrap().unwrap();
                            expect.expires_by = expect.expires_by.add(delta);
                            assert_eq!(state.oracles.oracle(oracle).unwrap(), Some(expect));
                            assert_ne!(before.cache_root_hash(), oracles);
                            extended += 1;
                        }
                        OracleOperation::Response {
                            query_id,
                            response,
                            response_ttl,
                        } => {
                            let id = query_id.as_slice().try_into().unwrap();
                            let mut expect = pending.remove(&(oracle, id)).unwrap();
                            assert_eq!(before.query(oracle, id).unwrap().as_ref(), Some(&expect));
                            assert_eq!(&expect.response_ttl, response_ttl);
                            expect.add_response(&height, Some(response.clone()));
                            assert_eq!(
                                state.oracles.query(oracle, id).unwrap().as_ref(),
                                Some(&expect)
                            );
                            answers.push(expect);
                            settled += 1;
                        }
                        other => panic!("unexpected oracle operation {other:?}"),
                    }
                }
                previous = hash;
                blocks += 1;
            }
            assert!(pending.is_empty());
            if let Some(changes) = generation.get("pruning") {
                assert_eq!(k.common.height, 283811);
                prune_answers(&mut state, &answers, changes, &generation["refunds"]);
            } else {
                assert!(answers.is_empty());
            }
        }
        assert_eq!((extended, settled, blocks), (1, 6, 10));
    }
}
