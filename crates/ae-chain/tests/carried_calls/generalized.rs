// The signed history runs on a compact synthetic state. Only the first two
// key contexts come from the public chain. The extension supplies a reward
// history, without claiming work, header validation or public state roots.
use super::*;
use ae_tx::{SignedTransaction, Transaction, TransactionKind};
use ae_types::AccountPublicKey;

type Signed = SignedTransaction<Transaction>;

fn decode(row: &J, index: usize, kind: TransactionKind) -> Signed {
    let raw = bytes(&row["signed"][index]);
    let signed = Signed::decode(&raw).unwrap();
    assert_eq!(signed.encode(), raw);
    let outer = signed.transaction().view();
    if kind == TransactionKind::GaAttach {
        assert_eq!(outer.kind(), kind);
    } else {
        let sponsor = outer.inner().unwrap();
        let inner = sponsor.inner().unwrap();
        let operation = inner.inner().unwrap();
        assert_eq!(outer.kind(), TransactionKind::GaMeta);
        assert_eq!(sponsor.kind(), TransactionKind::PayingFor);
        assert_eq!(inner.kind(), TransactionKind::GaMeta);
        assert_eq!(operation.kind(), kind);
        assert_eq!(outer.origin().unwrap(), sponsor.origin().unwrap());
        assert_eq!(inner.origin().unwrap(), operation.origin().unwrap());
        assert_ne!(outer.origin().unwrap(), inner.origin().unwrap());
    }
    signed
}

fn partition(initial: &Trees, rows: &[J], count: usize, profile: &J) -> (Trees, BigInt) {
    let body: Vec<_> = rows
        .iter()
        .enumerate()
        .flat_map(|(i, row)| {
            let kind = match (row["height"].as_u64().unwrap(), i) {
                (941_700, 0) => TransactionKind::GaAttach,
                (941_700, 1) => TransactionKind::ContractCreate,
                _ => TransactionKind::ContractCall,
            };
            [decode(row, 0, kind), decode(row, 1, kind)]
        })
        .take(count)
        .collect();
    assert_eq!(body.len(), count);
    let gas: Vec<_> = rows
        .iter()
        .flat_map(|r| r["gas"].as_array().unwrap())
        .take(count)
        .map(|g| g.as_u64().unwrap())
        .collect();
    let mut events = Vec::new();
    let mut expected_fees = Vec::new();
    let mut total = 0u64;
    for (i, row) in rows.iter().enumerate() {
        // Each native pair charges the same deep fee on both transactions.
        let charge = row["fees"].as_u64().unwrap();
        assert_eq!(
            charge,
            if body[2 * i].transaction().view().kind() == TransactionKind::GaAttach {
                2_000_000_000_000_000
            } else {
                8_000_000_000_000_000
            }
        );
        expected_fees.extend([total + charge / 2, total + charge]);
        total += charge;
        let n = if 2 * i + 1 == count {
            row["prefix_events"].as_u64().unwrap() as usize
        } else {
            row["events"].as_array().unwrap().len()
        };
        events.extend_from_slice(&row["events"].as_array().unwrap()[..n]);
    }
    // Keep the original fee accumulator across microblocks. Compare one
    // transaction at a time, the recorded pairs, and a single strict batch.
    let mut expected = None;
    for size in [1, 2, count] {
        let mut state = initial.clone();
        let mut fees = BigInt::ZERO;
        let mut actual = Vec::new();
        for (j, chunk) in body.chunks(size).enumerate() {
            let start = j * size;
            let end = start + chunk.len();
            let row = &rows[start / 2];
            let budget: u64 = gas[start..end].iter().sum();
            assert!(budget <= 6_000_000);
            if start.is_multiple_of(2) {
                assert_eq!(hex::encode(state.roots().hash().0), row["before"]);
            }
            fees = configured(row, profile, |ctx, config| {
                let before = state.roots();
                let err = batch::apply_micro(
                    chunk,
                    &mut state,
                    ctx,
                    config,
                    (budget - 1).into(),
                    fees.clone(),
                )
                .unwrap_err();
                assert_eq!(err.index, chunk.len() - 1);
                assert!(matches!(err.failure, batch::Failure::GasLimitExceeded));
                assert_eq!(state.roots(), before);
                let result =
                    batch::apply_micro(chunk, &mut state, ctx, config, budget.into(), fees)
                        .unwrap();
                let receipt = result.transactions;
                assert_eq!(receipt.remaining_gas, Some(0.into()));
                assert!(receipt.rejected.is_empty());
                assert_eq!(receipt.accepted.len(), chunk.len());
                for (i, (slot, tx)) in receipt.accepted.iter().enumerate() {
                    assert_eq!(*slot, i);
                    assert_eq!(tx.transaction_hash, Some(chunk[i].hash()));
                    assert_eq!(tx.gas, Unsigned::from(gas[start + i]));
                }
                actual.extend(receipt.events.iter().map(historical_event::event));
                result.fees
            });
            assert_eq!(fees, BigInt::from(expected_fees[end - 1]));
            let last = &rows[(end - 1) / 2];
            let root = if end.is_multiple_of(2) {
                &last["changes"]["state_root"]
            } else {
                &last["prefix"]
            };
            assert_eq!(hex::encode(state.roots().hash().0), *root);
        }
        assert_eq!(actual, events);
        if let Some((other, _)) = &expected {
            assert_eq!(snapshot(&state), snapshot(other));
        } else {
            expected = Some((state, fees));
        }
    }
    expected.unwrap()
}

fn successor(prev: &KeyHeader) -> KeyHeader {
    let mut next = prev.clone();
    let hash = prev.hash().unwrap().0;
    next.common.previous_key_hash = hash;
    next.common.previous_hash = hash;
    next.common.height += 1;
    next.time += 180_000;
    next.common.state_hash = [0; 32];
    next.seal = [0; 42];
    next
}

fn close(
    execution: (Trees, BigInt),
    context: &J,
    calls: usize,
    vm_gas: u64,
    root: &str,
) -> (Trees, Unsigned) {
    let (state, fees) = execution;
    let vm_fees = vm_gas * 1_000_000_000;
    assert_eq!(key::gas_fees(&state.calls, calls).unwrap(), vm_fees.into());
    let network = ae_protocol::NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let closed = u64::try_from(&fees).unwrap() + vm_fees;
    let ready = prepare(&state, context, fees, calls, &config, closed);
    let total = ready.fees().clone();
    let pruned = ready.into_trees();
    assert_eq!(hex::encode(pruned.roots().hash().0), root);
    (pruned, total)
}

fn pay(mut state: Trees, mut keys: Vec<KeyHeader>, fees: [Unsigned; 2]) {
    let beneficiary = AccountPublicKey(keys[0].beneficiary);
    assert!(keys.iter().all(|k| k.beneficiary == beneficiary.0));
    assert!(state.accounts.lookup(beneficiary).unwrap().is_none());
    let policy = rewards::Policy::for_network(&ae_protocol::NetworkProfile::mainnet(), None);
    let mut history = rewards::History::new();
    while keys.last().unwrap().common.height < 941_882 {
        keys.push(successor(keys.last().unwrap()));
    }
    // The two generations share a beneficiary. After Ceres, neither
    // part of the grant should be reduced by the developer allocation.
    let roots = [
        "5e50be5c458205a95add404e0836d4d9fdb71317ac8e12216f3d6ad66a6bd0e1",
        "7746ff92873ba59a646b84b9118bb0852a75ecf06e039ea1eb671a0de55907b4",
    ];
    let mut credited = 0u128;
    for (i, pair) in keys.windows(2).enumerate() {
        let prior = &pair[0];
        let current = &pair[1];
        history.insert(
            prior.hash().unwrap(),
            rewards::Record {
                header: prior.clone(),
                fees: match i {
                    1 | 2 => Some(fees[i - 1].clone()),
                    _ => None,
                },
                reported_fraud: Some(false),
            },
        );
        if i < 180 {
            continue;
        }
        let j = i - 180;
        let schedule = rewards::Schedule {
            history: &history,
            delay: ae_protocol::coinbase::REWARD_DELAY,
            policy: &policy,
            max_history: 181,
            genesis_hash: Hash256([0; 32]),
        };
        let before = state.roots();
        let short = rewards::Schedule {
            max_history: 180,
            ..schedule
        };
        assert!(matches!(
            rewards::grant(&mut state, current, false, &short),
            Err(rewards::Error::ResourceLimit)
        ));
        assert_eq!(state.roots(), before);
        let award = rewards::grant(&mut state, current, false, &schedule)
            .unwrap()
            .unwrap();
        assert_eq!(current.common.height, 941_881 + j as u64);
        assert_eq!(award.first, keys[j].hash().unwrap());
        assert_eq!(award.second, keys[j + 1].hash().unwrap());
        let fee = u128::from(fees[j].to_u64().unwrap());
        let first = fee * 4 / 10;
        let second = 56_000_000_000_000_000_000 + fee - first;
        let amount = |n: u128| Unsigned::from_decimal(&n.to_string()).unwrap();
        assert_eq!(
            award.beneficiaries,
            [(beneficiary, amount(first)), (beneficiary, amount(second))]
        );
        credited += first + second;
        let account = state.accounts.lookup(beneficiary).unwrap().unwrap();
        assert_eq!(account.balance(), &amount(credited));
        assert_eq!(account.nonce(), &Unsigned::from(0));
        assert_eq!(hex::encode(state.roots().hash().0), roots[j]);
    }
}

#[test]
fn nested_ga_remote_fees_close_once_and_mature_after_180_keys() {
    let data: J = serde_json::from_str(include_str!(
        "../../../ae-execution/tests/fixtures/ceres_ga_remote.json"
    ))
    .unwrap();
    let rows = data["history"].as_array().unwrap();
    assert_eq!(rows.len(), 9);
    let (segments, mixed, old, fixture) = fixtures();
    let segment = |h: u64| {
        segments["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["height"] == h)
            .unwrap()
    };
    let first = segment(941_701);
    let keys = [
        key_header(&segment(941_700)["key"]),
        key_header(&first["key"]),
    ];
    for (i, row) in rows.iter().enumerate() {
        let k = &keys[usize::from(i >= 3)];
        assert_eq!(row["height"], k.common.height);
        assert_eq!(row["key_hash"], hex::encode(k.hash().unwrap().0));
        assert_eq!(row["beneficiary"], hex::encode(k.beneficiary));
    }
    let next = successor(&keys[1]);
    let mut recent = first["recent"].as_array().unwrap()[1..].to_vec();
    recent.push(first["key"].clone());
    let second = json!({
        "key":hex::encode(Header::Key(next.clone()).encode().unwrap()),
        "previous":first["key"],
        "recent":recent
    });
    for profile in profiles(&fixture, &mixed, &old) {
        let initial = trees(&data["initial"]);
        let prefix = partition(&initial, &rows[..3], 5, profile);
        // In this alternate generation the first remote call is the last transaction.
        let (_, partial) = close(
            prefix,
            first,
            11,
            58_749,
            "447f52c478b2651c174d74051ba7cd7ac50efb1911677eb9a8fd99b0d08dac37",
        );
        assert_eq!(partial, 14_058_749_000_000_000u64.into());
        let full = partition(&initial, &rows[..3], 6, profile);
        let (state, a) = close(full, first, 14, 94_821, rows[3]["before"].as_str().unwrap());
        let tail = partition(&state, &rows[3..], 12, profile);
        let (state, b) = close(
            tail,
            &second,
            36,
            405_539,
            "404e618fd98cb2724eca3a851184f732ff165c059928ad0925aa79bb6967bfd4",
        );
        assert_eq!(
            [&a, &b],
            [
                &Unsigned::from(18_094_821_000_000_000),
                &Unsigned::from(48_405_539_000_000_000)
            ]
        );
        pay(
            state,
            vec![keys[0].clone(), keys[1].clone(), next.clone()],
            [a, b],
        );
    }
}
