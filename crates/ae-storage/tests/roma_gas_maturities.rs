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
// closures through 32508 and the two later fraud reports needed for payout.
fn headers() -> Vec<KeyHeader> {
    let raw = include_bytes!("fixtures/roma_maturity_headers.bin");
    assert_eq!(raw.len(), 2655 * 364);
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
    assert_eq!(keys.len(), 2655);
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
#[test]
fn roma_two_calls_close_together_and_the_current_rate_does_not_reduce_delayed_rewards() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_multi_call_maturities.json")).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["paid_at"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [
            31101, 31122, 31123, 31124, 31172, 31174, 31175, 31224, 31227, 31231
        ]
    );
    let (calls, payees, remainder, reverted) = check_awards(&rows);
    assert_eq!((calls, payees, remainder), (7, 12, 6));
    assert!(reverted.is_empty());
    assert_eq!(rows[0]["closed"], 5_000_000_000_000_000u64);
    let pair = &rows[7];
    assert_eq!(pair["calls"].as_array().unwrap().len(), 2);
    assert_eq!(pair["fees"], 7_981_240);
    assert_eq!(pair["closed"], 7_994_938);
    assert_eq!(pair["accounts"].as_array().unwrap().len(), 2);
}

#[test]
fn roma_first_437_ae_payment_uses_the_earning_height_and_retains_gas_fees() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_437_maturities.json")).unwrap();
    let heights: Vec<_> = rows
        .iter()
        .map(|r| r["paid_at"].as_u64().unwrap())
        .collect();
    assert_eq!(
        heights,
        [
            31269, 31273, 31301, 31302, 31303, 31304, 31305, 31306, 31428
        ]
    );
    assert_eq!(check_awards(&rows), (2, 10, 2, Vec::new()));
    for (row, fees) in rows[..2].iter().zip([4_579_709, 6_752_949]) {
        assert_eq!(row["closed"], fees);
        assert_eq!(row["fees"], fees - 6_849);
        assert_eq!(row["accounts"].as_array().unwrap().len(), 1);
    }
    // A fee-bearing block on either side of the switch, followed by an
    // empty generation. The adjacent payments have the same beneficiary.
    for (row, earned, fees) in [
        (&rows[3], 31_122, 989_920),
        (&rows[4], 31_123, 1_357_140),
        (&rows[5], 31_124, 0),
    ] {
        assert_eq!(row["height"], earned);
        assert_eq!(row["closed"], fees);
        assert_eq!(row["accounts"][0]["key"], rows[3]["accounts"][0]["key"]);
    }
    assert_eq!(rows[7]["accounts"].as_array().unwrap().len(), 2);
}

fn large_spend(row: &Value, charge: &Value) -> ([u8; 32], u64) {
    let raw = bytes(&charge["raw"]);
    let tx = ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(&raw).unwrap();
    assert_eq!(tx.encode(), raw);
    assert_eq!(hex::encode(tx.hash().0), charge["hash"]);

    let ae_tx::TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
        panic!("expected a spend")
    };
    let height = row["height"].as_u64().unwrap() - 1;
    tx.verify_signers(
        &[spend.sender()],
        &NetworkProfile::mainnet(),
        ae_protocol::Protocol::Roma,
        false,
    )
    .unwrap();
    let price = tx
        .transaction()
        .view()
        .pricing(&height.into(), ae_protocol::Protocol::Roma);
    let minimum = charge["minimum"].as_u64().unwrap();
    assert_eq!(price.minimum_fee, minimum.into());
    let fee = spend.fee().to_u64().unwrap();
    assert_eq!(fee, charge["fee"]);
    assert!(fee > minimum);
    (tx.hash().0, fee)
}

#[test]
fn roma_pays_435_ae_only_at_32551_and_splits_large_spends_across_beneficiaries() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_subsidy_435.json")).unwrap();
    // Every nonzero fee group for payments 32,149 through 32,688 plus
    // zero-fee controls at the change in rate and its delayed payment.
    assert_eq!(rows.len(), 125);
    let mut fees = Vec::new();
    let mut payments = Vec::new();
    let mut hashes = std::collections::BTreeSet::new();
    for row in &rows {
        let height = row["paid_at"].as_u64().unwrap();
        let total = row["closed"].as_u64().unwrap();
        if total != 0 {
            fees.push(total);
        }
        for charge in row["large"].as_array().unwrap() {
            let (hash, fee) = large_spend(row, charge);
            assert!(hashes.insert(hash));
            let recipients = expected_events(row);
            payments.push((height, fee, total - fee, recipients.len()));
            if height == 32629 {
                let mut amounts = recipients
                    .into_iter()
                    .map(|event| {
                        let rosetta::BlockEvent::Reward { amount, .. } = event else {
                            panic!("expected reward")
                        };
                        amount
                    })
                    .collect::<Vec<_>>();
                amounts.sort_unstable();
                assert_eq!(
                    amounts,
                    [
                        Unsigned::from(2_000_000_000_000_000u64),
                        Unsigned::from(435u64)
                            .mul_u64(1_000_000_000_000_000_000)
                            .add(&Unsigned::from(3_000_000_000_000_000u64))
                    ]
                );
            }
        }
    }
    assert_eq!(fees.len(), 118);
    assert_eq!(fees.into_iter().sum::<u64>(), 10_003_000_058_928_200);
    assert_eq!(
        payments,
        [
            (32_442, 1_000_000_000_000, 140_000, 1),
            (32_464, 1_000_000_000_000, 204_000, 2),
            (32_465, 1_000_000_000_000, 85_000, 2),
            (32_554, 5_000_000_000_000_000, 0, 1),
            (32_629, 5_000_000_000_000_000, 0, 2),
        ]
    );
    for height in [32_370, 32_371, 32_372, 32_550, 32_551, 32_552] {
        let row = rows.iter().find(|r| r["paid_at"] == height).unwrap();
        assert_eq!(row["closed"], 0);
        let events = expected_events(row);
        let [rosetta::BlockEvent::Reward { amount, .. }] = events.as_slice() else {
            panic!("expected one payment")
        };
        let rate = if height < 32_551 { 436u64 } else { 435 };
        assert_eq!(
            *amount,
            Unsigned::from(rate).mul_u64(1_000_000_000_000_000_000)
        );
    }
    assert_eq!(check_awards(&rows), (0, 173, 0, vec![]));
}

#[test]
fn roma_large_spend_fees_merge_both_shares_without_substituting_the_minimum() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_high_fee_maturities.json")).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["paid_at"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [31492, 31493, 31494, 31495, 31501, 31569, 31575, 31608]
    );
    let mut hashes = std::collections::BTreeSet::new();
    let mut payments = Vec::new();
    for row in &rows {
        let large = row["large"].as_array().unwrap();
        if large.is_empty() {
            continue;
        }
        assert_eq!(row["accounts"].as_array().unwrap().len(), 1);
        let mut sum = 0;
        for charge in large {
            let (hash, fee) = large_spend(row, charge);
            assert!(hashes.insert(hash));
            sum += fee;
        }
        payments.push((
            row["paid_at"].as_u64().unwrap(),
            large.len(),
            sum,
            row["closed"].as_u64().unwrap() - sum,
        ));
    }
    assert_eq!(hashes.len(), 5);
    assert_eq!(
        payments,
        [
            (31_493, 2, 2_000_000_000_000, 2_322_000),
            (31_501, 1, 1_000_000_000_000, 1_239_740),
            (31_569, 1, 5_000_000_000_000_000, 0),
            (31_575, 1, 5_000_000_000_000_000, 0),
        ]
    );
    assert_eq!(check_awards(&rows), (0, 9, 0, vec![]));
}

#[test]
fn roma_two_metadata_getters_pay_distinct_beneficiaries_before_the_next_reward_drop() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_getter_maturities.json")).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["paid_at"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [
            31690, 31691, 31692, 31700, 31701, 31702, 31747, 31748, 31749, 31753, 31788
        ]
    );
    assert_eq!(rows[1]["closed"], 210_000_000_000_000u64);
    let getter = &rows[4];
    assert_eq!(getter["height"], 31_521);
    assert_eq!(getter["fees"], 4_745_480);
    assert_eq!(getter["closed"], 4_761_252);
    let receipts = getter["calls"].as_array().unwrap();
    assert_eq!(receipts.len(), 2);
    for (wire, used) in receipts.iter().zip([7751u64, 8021]) {
        let call = Call::deserialize([0; 32], &bytes(wire)).unwrap();
        assert_eq!(call.return_type, ReturnType::Ok);
        assert_eq!(call.gas_used, used.into());
    }
    let payments = expected_events(getter);
    assert_eq!(payments.len(), 2);
    assert_eq!(check_awards(&rows), (2, 13, 1, vec![]));
}

#[test]
fn roma_delays_the_436_ae_subsidy_until_31928_and_pays_every_fee_group() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_subsidy_436.json")).unwrap();
    assert_eq!(rows.len(), 28);
    let fees = rows
        .iter()
        .map(|r| r["closed"].as_u64().unwrap())
        .filter(|fee| *fee != 0)
        .collect::<Vec<_>>();
    assert_eq!(fees.len(), 23);
    assert_eq!(fees.iter().sum::<u64>(), 20_756_110);
    for (height, amount) in [(31_927, 437u64), (31_928, 436), (31_929, 436)] {
        let row = rows.iter().find(|r| r["paid_at"] == height).unwrap();
        assert_eq!(row["closed"], 0);
        let payments = expected_events(row);
        let [rosetta::BlockEvent::Reward { amount: paid, .. }] = payments.as_slice() else {
            panic!("expected one subsidy at {height}");
        };
        assert_eq!(
            *paid,
            Unsigned::from(amount).mul_u64(1_000_000_000_000_000_000)
        );
    }
    assert_eq!(check_awards(&rows), (0, 35, 0, vec![]));
}

#[test]
fn roma_token_receipts_round_each_payment_before_combining_beneficiaries() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/roma_token_maturities.json")).unwrap();
    assert_eq!(rows.len(), 59);
    let mut groups = Vec::new();
    let mut spends = Vec::new();
    let mut sum = 0;
    for row in &rows {
        let paid = row["paid_at"].as_u64().unwrap();
        let closed = row["closed"].as_u64().unwrap();
        sum += closed;
        let recipients = expected_events(row).len();
        if !row["calls"].as_array().unwrap().is_empty() {
            let (amount, reverted) = close(row);
            assert_eq!(reverted, 0);
            let gas = amount.to_u64().unwrap() - row["fees"].as_u64().unwrap();
            groups.push((
                paid,
                gas,
                closed * 2 / 5,
                closed - closed * 2 / 5,
                recipients,
            ));
        }
        for charge in row["large"].as_array().unwrap() {
            let raw = bytes(&charge["raw"]);
            let signed = ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(&raw).unwrap();
            assert_eq!(signed.encode(), raw);
            assert_eq!(hex::encode(signed.hash().0), charge["hash"]);
            let ae_tx::TransactionLeaf::Spend(spend) = signed.transaction().leaf() else {
                panic!("expected a spend")
            };
            let height = row["height"].as_u64().unwrap() - 1;
            signed
                .verify_signers(
                    &[spend.sender()],
                    &NetworkProfile::mainnet(),
                    ae_protocol::Protocol::Roma,
                    false,
                )
                .unwrap();
            let price = signed
                .transaction()
                .view()
                .pricing(&height.into(), ae_protocol::Protocol::Roma);
            let fee = spend.fee().to_u64().unwrap();
            assert_eq!(fee, charge["fee"]);
            assert_eq!(
                price.minimum_fee,
                charge["minimum"].as_u64().unwrap().into()
            );
            spends.push((paid, fee, closed - fee, recipients));
        }
    }
    assert_eq!(
        groups,
        [
            (32_074, 3_020, 739_176, 1_108_764, 1),
            (32_078, 5_859, 2_378_831, 3_568_248, 1),
            (32_088, 11_045, 1_638_782, 2_458_173, 1),
            (32_095, 2_109, 814_195, 1_221_294, 2),
        ]
    );
    assert_eq!(
        spends,
        [
            (31_984, 5_000_000_000_000_000, 0, 1),
            (32_116, 5_000_000_000_000_000, 1_757_870, 1),
            (32_117, 1_000_000_000_000, 0, 2),
        ]
    );
    assert_eq!(sum, 10_001_000_037_758_993);
    assert_eq!(check_awards(&rows), (7, 78, 2, vec![]));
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
                reported_fraud: None,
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
        // The no-fraud reports sit one and two keys after the earning key.
        // Missing reports must be distinguished from a missing fee total.
        for offset in [coinbase::FRAUD_REPORT_DELAY as usize, 1] {
            let report = headers[index + offset].hash().unwrap();
            history.get_mut(&report).unwrap().reported_fraud = None;
            assert!(matches!(
                grant(&mut before, &history, 181),
                Err(rewards::Error::FraudMissing(hash)) if hash == report
            ));
            assert_eq!(before.roots(), original);
            history.get_mut(&report).unwrap().reported_fraud = Some(false);
        }
        assert!(
            matches!(grant(&mut before,&history,181),Err(rewards::Error::FeesMissing(h)) if h==closed)
        );
        assert_eq!(before.roots(), original);
        if let Some(charges) = row["large"].as_array().filter(|v| !v.is_empty()) {
            // Both fees in the first pair have the same value, but their
            // sizes and minimum fees differ. Try each alone and both together.
            for mask in 1..(1 << charges.len()) {
                for substitute_minimum in [false, true] {
                    let mut altered = fees.to_u64().unwrap();
                    for (position, charge) in charges.iter().enumerate() {
                        if mask & (1 << position) != 0 {
                            altered -= charge["fee"].as_u64().unwrap();
                            if substitute_minimum {
                                altered += charge["minimum"].as_u64().unwrap();
                            }
                        }
                    }
                    let mut copy = before.clone();
                    history.get_mut(&closed).unwrap().fees = Some(altered.into());
                    grant(&mut copy, &history, 181).unwrap().unwrap();
                    assert_ne!(copy.roots(), expected);
                }
            }
        }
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
        // The rate drops immediately. The distribution uses the rate at
        // the earning height even when the payment crosses a boundary.
        let subsidy = |height: u64| {
            let rate = match height {
                ..=30_495 => 439u64,
                30_496..=31_122 => 438,
                31_123..=31_747 => 437,
                31_748..=32_370 => 436,
                _ => 435,
            };
            Unsigned::from(rate).mul_u64(1_000_000_000_000_000_000)
        };
        let current = payment.common.height;
        let earned = headers[index].common.height;
        assert_eq!(current - earned, delay);
        assert_eq!(coinbase::mining_reward(&current.into()), subsidy(current));
        let total = award.distribution.first.add(&award.distribution.second);
        let closed_fees = row["closed"].as_u64().unwrap();
        assert_eq!(total, subsidy(earned).add(&Unsigned::from(closed_fees)));
        let first = Unsigned::from(closed_fees)
            .mul_u64(2)
            .div_rem_u64(5)
            .unwrap()
            .0;
        assert_eq!(award.distribution.first, first);
        // A single beneficiary can receive both shares, so matching the
        // account root alone cannot establish the split.
        let second = closed_fees - first.to_u64().unwrap();
        assert_eq!(
            award.distribution.second,
            subsidy(earned).add(&Unsigned::from(second))
        );
        // Omit each individual receipt. A merged beneficiary must still see
        // the sum of every call's gas after both fee shares are rounded.
        let receipts = row["calls"].as_array().unwrap();
        if receipts.len() > 1 {
            for receipt in receipts {
                let call = Call::deserialize([0; 32], &bytes(receipt)).unwrap();
                let mut partial = accounts(row, "before");
                history.get_mut(&closed).unwrap().fees =
                    Some((closed_fees - call.gas_used.to_u64().unwrap()).into());
                grant(&mut partial, &history, 181).unwrap().unwrap();
                assert_ne!(partial.roots(), expected);
            }
            history.get_mut(&closed).unwrap().fees = Some(closed_fees.into());
        }
        if current == 31_701 {
            assert_eq!(award.distribution.first, 1_904_500u64.into());
            assert_eq!(
                award.distribution.second,
                subsidy(earned).add(&2_856_752u64.into())
            );
        }
        if current >= 31_748 {
            let delayed =
                (31_748..31_928).contains(&current) || (32_371..32_551).contains(&current);
            assert_eq!(subsidy(current) != subsidy(earned), delayed);
        }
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
