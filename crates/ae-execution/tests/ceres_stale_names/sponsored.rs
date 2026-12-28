use super::*;
use ae_execution::{
    Context, Error, Event, names,
    transactions::{self, batch},
};
use ae_protocol::{Activation, NetworkProfile};
use ae_state::names::{Error as NameError, NameResolver};
use ae_tx::{SignedTransaction, Transaction, TransactionKind};

const FEE: u64 = 1_000_000_000_000;
const OPEN: u64 = 2_865_700_000_000_000_000;
const RAISE: u64 = 3_008_985_000_000_000_000;
type Signed = SignedTransaction<Transaction>;

fn expected_events(body: &[Signed], labels: &[Json]) -> Vec<batch::Event> {
    let mut expected = Vec::new();
    for (tx, label) in body.iter().zip(labels) {
        let mut push = |event| {
            expected.push(batch::Event {
                transaction_hash: tx.hash(),
                transaction_type: TransactionKind::PayingFor,
                value: transactions::Event::Primitive(event),
            })
        };
        let view = tx.transaction().view();
        let payer = view.origin().unwrap();
        let actor = view.inner().unwrap().origin().unwrap();
        assert_ne!(payer, actor);
        for _ in 0..2 {
            push(Event::FeeDebit {
                account: payer,
                amount: FEE.into(),
            });
        }
        match label.as_str().unwrap() {
            "start" => push(Event::NameDebit {
                account: actor,
                amount: OPEN.into(),
            }),
            "raise" => {
                push(Event::NameDebit {
                    account: actor,
                    amount: RAISE.into(),
                });
                push(Event::NameRefund {
                    account: payer,
                    amount: OPEN.into(),
                });
            }
            "update" | "transfer" => {}
            "spend" => push(Event::Spend {
                from: actor,
                to: payer,
                amount: 317.into(),
            }),
            other => panic!("unexpected accepted transaction {other}"),
        }
    }
    expected
}

fn apply(trees: &mut Trees, network: &NetworkProfile, case: &Json, step: &Json) {
    let labels = step["body"].as_array().unwrap();
    let body: Vec<_> = labels
        .iter()
        .map(|label| {
            let wire = bytes(&case["wires"][label.as_str().unwrap()]);
            let tx = Signed::decode(&wire).unwrap();
            assert_eq!(tx.encode(), wire);
            tx
        })
        .collect();
    let h = step["height"].as_u64().unwrap();
    let ctx = Context::transaction(h, network.protocol_at(h).unwrap());
    let config = transactions::Config::primitives(network);
    let run =
        |t: &mut Trees, gas: u64| batch::apply_micro(&body, t, &ctx, &config, gas.into(), 0.into());
    let before = (trees.roots(), trees.names.cache_root_hash());
    if let Some(reason) = step["error"].as_str() {
        let err = run(trees, 6_000_000).unwrap_err();
        assert_eq!(err.index, body.len() - 1);
        let batch::Failure::Transaction(tx) = err.failure else {
            panic!("expected transaction rejection")
        };
        let expected = match reason {
            "name_fee_increment_too_low" => Error::Naming(names::Failure::NameFeeIncrementTooLow),
            "name_not_owned" => Error::Naming(names::Failure::NameNotOwned),
            "name_revoked" => Error::Name(NameError::NameRevoked),
            "name_does_not_exist" => Error::Name(NameError::NameNotFound),
            _ => panic!("unexpected rejection {reason}"),
        };
        assert!(
            matches!(&*tx,transactions::Error::Primitive(e) if e==&expected),
            "{tx:?}"
        );
        assert_eq!((trees.roots(), trees.names.cache_root_hash()), before);
        return;
    }
    let gas = step["gas"].as_u64().unwrap();
    let short = run(trees, gas - 1).unwrap_err();
    assert_eq!(short.index, body.len() - 1);
    assert!(matches!(short.failure, batch::Failure::GasLimitExceeded));
    assert_eq!((trees.roots(), trees.names.cache_root_hash()), before);
    let receipt = run(trees, gas).unwrap();
    assert_eq!(receipt.fees, (body.len() as u64 * 2 * FEE).into());
    let result = receipt.transactions;
    assert_eq!(result.remaining_gas, Some(0.into()));
    assert_eq!(result.accepted.len(), body.len());
    assert!(result.rejected.is_empty());
    assert_eq!(result.events, expected_events(&body, labels));
}

#[test]
fn sponsored_bidders_switch_roles_then_transfer_and_resolve_in_one_ceres_body() {
    // Continue the canonical on-demand state from key 2,861. Between bodies,
    // isolate name expiry without block rewards or unrelated transactions.
    let (mut trees, _) = source();
    let network = NetworkProfile::custom(
        b"ae_rust_minerva".to_vec(),
        [0, 181, 185, 189, 193, 197]
            .into_iter()
            .zip(NetworkProfile::mainnet().activations())
            .map(|(height, a)| Activation {
                height,
                protocol: a.protocol,
            })
            .collect(),
    )
    .unwrap();
    let case: Json =
        serde_json::from_str(include_str!("../fixtures/ceres_sponsored_auction.json")).unwrap();
    let name = hashing::name_hash(b"auctionentry.chain").0;
    let steps = case["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 24);
    for step in steps {
        let height = step["height"].as_u64().unwrap();
        // Inspect the two successful prefixes separately. The following
        // three-transaction attempts start at the same pre-update roots.
        let mut branch;
        let state = if step["prefix"] == true {
            branch = trees.clone();
            &mut branch
        } else {
            &mut trees
        };
        if step.get("body").is_some() {
            apply(state, &network, &case, step);
        } else {
            let locks = names::prune(
                &mut state.accounts,
                &mut state.names,
                height,
                Protocol::Ceres,
            )
            .unwrap();
            if step["lock"] == true {
                assert_eq!(
                    locks,
                    [Event::NameFeeLocked {
                        amount: RAISE.into()
                    }]
                );
            } else {
                assert!(locks.is_empty());
            }
        }
        assert_eq!(
            state.roots().hash().0,
            hash(&step["root"]),
            "height {height}"
        );
        assert_eq!(
            state
                .names
                .cache_root_hash()
                .map(|h| hex::encode(h.0))
                .unwrap_or_default(),
            step["cache"],
            "height {height}"
        );
        let resolved = match step["resolve"].as_str().unwrap() {
            "name_not_found" => Err(NameError::NameNotFound),
            "name_revoked" => Err(NameError::NameRevoked),
            "pointer_id_not_found" => Err(NameError::PointerNotFound),
            _ => Ok(AccountPublicKey(hash(&step["resolve"]))),
        };
        assert_eq!(state.names.resolve_account(name), resolved);
    }
    assert!(trees.names.root_hash().is_none());
    assert!(trees.names.cache_root_hash().is_none());
}
