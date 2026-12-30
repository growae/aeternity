use ae_chain::{key, rewards, rosetta};
use ae_codec::headers::{Header, HeaderMode, KeyHeader};
use ae_protocol::{NetworkProfile, coinbase};
use ae_state::{
    Trees,
    accounts::Account,
    calls::{Call, Calls, ReturnType, call_id},
    genesis::{self, Network},
};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::Value;

fn bytes(v: &Value) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn empty() -> Trees {
    Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    }
}

// Mainnet headers are contiguous. The original OTP run supplies the fee
// closures through 30528 and the two later fraud reports needed for payout.
fn headers() -> Vec<KeyHeader> {
    let raw = include_bytes!("fixtures/roma_maturity_headers.bin");
    assert_eq!(raw.len(), 675 * 364);
    let mut keys = Vec::new();
    let mut previous = None;
    for bytes in raw.chunks_exact(364) {
        let header = Header::decode(bytes, HeaderMode::ProofOfWork).unwrap();
        assert_eq!(header.encode().unwrap(), bytes);
        let Header::Key(h) = header else {
            panic!("expected key")
        };
        assert_eq!(h.common.version, 1);
        assert_eq!(h.common.height, 30034 + keys.len() as u64);
        if let Some(hash) = previous {
            assert_eq!(Hash256(h.common.previous_key_hash), hash);
        }
        previous = Some(h.hash().unwrap());
        keys.push(h);
    }
    assert_eq!(keys.len(), 675);
    keys
}

fn close(row: &Value) -> (Unsigned, u64) {
    let mut calls = Calls::default();
    let mut reverted = 0;
    let receipts = row["calls"].as_array().unwrap();
    for value in receipts {
        let wire = bytes(value);
        let mut call = Call::deserialize([0; 32], &wire).unwrap();
        call.id = call_id(call.caller.value, &call.nonce, call.contract).0;
        assert_eq!(call.serialize().unwrap(), wire);
        assert_eq!(call.height.to_u64().unwrap() + 1, row["height"]);
        assert_eq!(call.gas_price, 1.into());
        if call.return_type == ReturnType::Revert {
            reverted += call.gas_used.to_u64().unwrap();
        }
        calls.insert(&call).unwrap();
    }
    assert_eq!(hex::encode(calls.root_hash().unwrap().0), row["call_root"]);
    assert!(matches!(
        key::gas_fees(&calls, receipts.len() - 1),
        Err(key::GasFeesError::ResourceLimit)
    ));
    let gas = key::gas_fees(&calls, receipts.len()).unwrap();
    let fees = gas.add(&row["fees"].as_u64().unwrap().into());
    assert_eq!(fees.to_u64().unwrap(), row["closed"]);
    calls.prune();
    assert_eq!(key::gas_fees(&calls, 0).unwrap(), 0.into());
    assert!(calls.root_hash().is_none());
    (fees, reverted)
}

// The images are the exact predecessor and payment-block beneficiary
// accounts from the archive. Only these accounts are materialized.
fn accounts(row: &Value, phase: &str) -> Trees {
    let mut trees = empty();
    for v in row["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&v["key"]).try_into().unwrap());
        let account = Account::deserialize(key, &bytes(&v[phase])).unwrap();
        trees.accounts.enter(&account).unwrap();
    }
    trees
}

fn expected_events(row: &Value) -> Vec<rosetta::BlockEvent> {
    let mut events = Vec::new();
    for v in row["accounts"].as_array().unwrap() {
        let account = AccountPublicKey(bytes(&v["key"]).try_into().unwrap());
        let first = Account::deserialize(account, &bytes(&v["before"])).unwrap();
        let last = Account::deserialize(account, &bytes(&v["after"])).unwrap();
        assert_eq!(first.nonce(), last.nonce());
        let amount = last.balance().checked_sub(first.balance()).unwrap();
        // A zero first share at 30496 leaves the old account unchanged.
        if amount != 0.into() {
            events.push((account, amount));
        }
    }
    events.sort_by_key(|e| std::cmp::Reverse(e.0));
    events
        .into_iter()
        .map(|(account, amount)| rosetta::BlockEvent::Reward { account, amount })
        .collect()
}

#[test]
fn roma_gas_closures_match_archived_beneficiary_changes_180_keys_later() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_gas_maturities.json")).unwrap();
    assert_eq!(rows.len(), 17);
    let (received, payees, remainder, reversions) = check_awards(&rows);
    assert_eq!((received, payees, remainder), (59, 24, 16));
    assert_eq!(reversions, [(30223, 1327), (30230, 1329), (30289, 248)]);
}

#[test]
fn roma_pays_the_earning_subsidy_across_the_drop_to_438_ae() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_subsidy_boundary.json")).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["paid_at"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [30495, 30496, 30497, 30520, 30527, 30528]
    );
    assert_eq!(rows[1]["closed"], 0);
    assert_eq!(rows[4]["closed"], 1_000_007_730_000u64);
    let (calls, payees, remainder, reverted) = check_awards(&rows);
    assert_eq!((calls, payees, remainder), (2, 8, 1));
    assert!(reverted.is_empty());
}

#[test]
fn roma_delayed_subsidy_changes_at_30676_and_includes_success_and_revert_gas() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_subsidy_maturities.json")).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["paid_at"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [
            30550, 30625, 30626, 30675, 30676, 30677, 30680, 30687, 30708
        ]
    );
    let (calls, payees, remainder, reverted) = check_awards(&rows);
    assert_eq!((calls, payees, remainder), (2, 10, 2));
    assert_eq!(reverted, [(30625, 1421)]);
    // At the delayed subsidy change both closing fee totals are zero.
    // Using the payment height would reduce the first award by one AE.
    for (n, ae) in [(3, 439u64), (4, 438u64)] {
        assert_eq!(rows[n]["closed"], 0);
        let events = expected_events(&rows[n]);
        let [rosetta::BlockEvent::Reward { amount, .. }] = events.as_slice() else {
            panic!("single payout")
        };
        assert_eq!(
            *amount,
            Unsigned::from(ae).mul_u64(1_000_000_000_000_000_000)
        );
    }
}
fn check_awards(rows: &[Value]) -> (usize, usize, usize, Vec<(u64, u64)>) {
    let headers = headers();
    let mut history = rewards::History::new();
    for h in &headers {
        history.insert(
            h.hash().unwrap(),
            rewards::Record {
                header: h.clone(),
                fees: None,
                reported_fraud: (h.common.height <= 30530).then_some(false),
            },
        );
    }
    let policy = rewards::Policy::for_network(&NetworkProfile::mainnet(), None);
    let genesis_hash = genesis::header(Network::Mainnet).unwrap().hash().unwrap();
    let delay = coinbase::REWARD_DELAY;
    assert_eq!(delay, 180);
    let mut reversions = Vec::new();
    let (mut payees, mut received, mut remainder) = (0, 0, 0);
    for row in rows {
        let index = usize::try_from(row["height"].as_u64().unwrap() - 30034).unwrap();
        let closed = headers[index].hash().unwrap();
        let payment = &headers[index + delay as usize];
        assert_eq!(payment.common.height, row["paid_at"]);
        assert_eq!(hex::encode(payment.hash().unwrap().0), row["payment_hash"]);
        assert_eq!(hex::encode(payment.common.previous_hash), row["previous"]);
        let (fees, reverted) = if row["calls"].as_array().unwrap().is_empty() {
            (Unsigned::from(row["closed"].as_u64().unwrap()), 0)
        } else {
            close(row)
        };
        received += row["calls"].as_array().unwrap().len();
        remainder += usize::from(fees.to_u64().unwrap() % 5 != 0);
        let expected = accounts(row, "after").roots();
        let mut before = accounts(row, "before");
        let original = before.roots();
        let grant = |trees: &mut Trees, history: &rewards::History, max_history| {
            rewards::grant(
                trees,
                payment,
                false,
                &rewards::Schedule {
                    history,
                    delay,
                    policy: &policy,
                    max_history,
                    genesis_hash,
                },
            )
        };
        assert!(
            matches!(grant(&mut before,&history,181),Err(rewards::Error::FeesMissing(h)) if h==closed)
        );
        assert_eq!(before.roots(), original);
        if reverted > 0 {
            reversions.push((payment.common.height, reverted));
        }
        if !row["calls"].as_array().unwrap().is_empty() {
            // Removing the entire gas component must change the resulting
            // beneficiary accounts, even when the call returned normally.
            let mut without_gas = before.clone();
            history.get_mut(&closed).unwrap().fees = Some(row["fees"].as_u64().unwrap().into());
            grant(&mut without_gas, &history, 181).unwrap().unwrap();
            assert_ne!(without_gas.roots(), expected);
        }
        if reverted > 0 {
            history.get_mut(&closed).unwrap().fees =
                Some(fees.checked_sub(&reverted.into()).unwrap());
            let mut omitted = before.clone();
            grant(&mut omitted, &history, 181).unwrap().unwrap();
            assert_ne!(omitted.roots(), expected);
        }
        history.get_mut(&closed).unwrap().fees = Some(fees);
        assert!(matches!(
            grant(&mut before, &history, 180),
            Err(rewards::Error::ResourceLimit)
        ));
        assert_eq!(before.roots(), original);
        let award = grant(&mut before, &history, 181).unwrap().unwrap();
        assert_eq!(award.first, headers[index - 1].hash().unwrap());
        assert_eq!(award.second, closed);
        // The new subsidy starts at 30496 and is first paid at 30676.
        let ae = |n: u64| Unsigned::from(n).mul_u64(1_000_000_000_000_000_000);
        assert_eq!(
            coinbase::mining_reward(&payment.common.height.into()),
            ae(if payment.common.height < 30496 {
                439
            } else {
                438
            })
        );
        let total = award.distribution.first.add(&award.distribution.second);
        assert_eq!(
            total,
            ae(if payment.common.height < 30676 {
                439
            } else {
                438
            })
            .add(&Unsigned::from(row["closed"].as_u64().unwrap()))
        );
        assert_eq!(before.roots(), expected);
        let schedule = rewards::Schedule {
            history: &history,
            delay,
            policy: &policy,
            max_history: 181,
            genesis_hash,
        };
        let events = rosetta::reward_events(payment, &schedule, Default::default()).unwrap();
        assert_eq!(events, expected_events(row));
        payees += events.len();
    }
    (received, payees, remainder, reversions)
}
