use super::*;
use ae_chain::{key as transition, repository::Roots, rewards};
use ae_codec::{
    headers::KeyHeader,
    rlp::{self, Rlp},
};
use ae_consensus::headers::Context;
use ae_protocol::MAINNET_GENESIS_HASH;
use ae_trie::Overlay;
use ae_types::Hash256;

#[path = "../../../ae-execution/tests/support/historical_event.rs"]
mod historical_event;

fn items<'a, 'b>(row: &'a Rlp<'b>) -> &'a [Rlp<'b>] {
    let Rlp::List(fields) = row else {
        panic!("expected list")
    };
    fields
}

fn raw<'a>(row: &Rlp<'a>) -> &'a [u8] {
    let Rlp::Bytes(value) = row else {
        panic!("expected bytes")
    };
    value
}

fn amount(row: &Rlp<'_>) -> Unsigned {
    Unsigned::from_field_bytes(raw(row)).unwrap()
}

fn expected_roots(row: &Rlp<'_>) -> Roots {
    let root = |value: &Rlp<'_>| {
        let hash = raw(value);
        (!hash.is_empty()).then(|| Hash256(hash.try_into().unwrap()))
    };
    let [accounts, calls, channels, contracts, names, oracles, nt, ot] = items(row) else {
        panic!("expected eight trie roots")
    };
    Roots {
        state: ae_state::StateRoots {
            accounts: root(accounts),
            calls: root(calls),
            channels: root(channels),
            contracts: root(contracts),
            names: root(names),
            oracles: root(oracles),
        },
        names: root(nt),
        oracles: root(ot),
    }
}

fn ancestors(rows: &Rlp<'_>, start: u64) -> (Vec<KeyHeader>, rewards::History) {
    let mut history = rewards::History::new();
    let mut keys = Vec::new();
    let mut prior = None;
    for entry in items(rows) {
        let [encoded, fees] = items(entry) else {
            panic!("expected key and fees")
        };
        let header = Header::decode(raw(encoded), HeaderMode::ProofOfWork).unwrap();
        let hash = header.hash().unwrap();
        let Header::Key(k) = header else {
            panic!("expected key block")
        };
        assert_eq!(k.common.height, start - 180 + keys.len() as u64);
        if let Some(previous) = prior {
            assert_eq!(Hash256(k.common.previous_key_hash), previous);
        }
        prior = Some(hash);
        history.insert(
            hash,
            rewards::Record {
                header: k.clone(),
                fees: Some(amount(fees)),
                reported_fraud: Some(false),
            },
        );
        keys.push(k);
    }
    assert_eq!(keys.len(), 181);
    (keys, history)
}

struct FeeProbe {
    source: u64,
    original: u64,
    replacement: u64,
}

// Replay from one authenticated state. Only the first 180 payouts can use
// fees supplied with the opening headers.
fn replay(
    encoded: &[u8],
    start: u64,
    stop: u64,
    probe: FeeProbe,
    mut inspect: impl FnMut(u64, &rewards::Award, &rewards::History),
) -> (usize, usize, usize) {
    let data = rlp::decode(encoded).unwrap();
    let [base, opening, preimages, steps] = items(&data) else {
        panic!("incomplete witness")
    };
    let (mut keys, mut history) = ancestors(base, start);
    let mut previous = Header::Key(keys.last().unwrap().clone());
    let mut nodes = MemoryStore::default();
    for entry in items(preimages) {
        let node = raw(entry);
        nodes
            .put_node(ae_crypto::blake2b_256(node), node.to_vec())
            .unwrap();
    }
    let initial = expected_roots(opening);
    assert_eq!(initial.state.hash().0, previous.common().state_hash);
    let mut state = initial
        .load(Overlay::new(nodes, Default::default()))
        .unwrap();

    let network = NetworkProfile::mainnet();
    let rules = transition::Rules::new(
        admission::PowRules {
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            edge_bits: Default::default(),
            body_limits: Default::default(),
        },
        MAINNET_GENESIS_HASH,
    );
    assert_eq!(rules.reward_delay, 180);
    let vm = vm();
    let env = environment();
    let order = otp_order::profile(&DATA["profile"]);
    let overrides = Overrides::from_encoded(
        network.pre_iris_map_ordering().iter().copied(),
        Default::default(),
    )
    .unwrap();
    let fate = fate::Config {
        control: None,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &env,
        history: Arc::default(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let mut config = transactions::Config::primitives(&network);
    config.fate = Some(&fate);
    let legacy = aevm();
    config.aevm = Some(&legacy);

    let mut fees = num_bigint::BigInt::ZERO;
    let (mut micros, mut txs, mut events, mut payouts) = (0, 0, 0, 0u64);
    let mut rejected = false;
    for entry in items(steps) {
        let [image, roots, expected_fees, event_hash] = items(entry) else {
            panic!("invalid step")
        };
        let block = Block::decode(raw(image), DecodeConfig::default()).unwrap();
        assert_eq!(block.encode().unwrap(), raw(image));
        let id = block.hash().unwrap();
        let parent = ex::Parent {
            headers: Context {
                previous: &previous,
                previous_key: keys.last().unwrap(),
                recent_keys: &keys[keys.len() - 18..],
            },
            previous_generation: ex::PreviousGeneration::Found(&keys[keys.len() - 2]),
            fees: fees.clone(),
            reported_fraud: false,
        };
        let expected = amount(expected_fees);
        match &block {
            Block::Micro(m) => {
                let result =
                    ex::pow_micro(m, &mut state, &parent, &config, &rules.admission).unwrap();
                assert_eq!(result.hash(), id);
                assert!(!result.reported_fraud());
                let rows = result
                    .events()
                    .iter()
                    .map(historical_event::event)
                    .collect::<Vec<_>>();
                let encoded = serde_json::to_vec(&rows).unwrap();
                assert_eq!(
                    ae_crypto::blake2b_256(&encoded).0.as_slice(),
                    raw(event_hash)
                );
                fees = result.fees().clone();
                assert_eq!(fees, magnitude(&expected));
                events += rows.len();
                micros += 1;
                txs += m.transactions.len();
            }
            Block::Key(k) => {
                // An incorrect fee record must fail only when it becomes
                // payable, without changing any tree before the retry.
                if k.common.height == probe.source + rules.reward_delay {
                    assert!(!rejected && probe.source > start);
                    let source =
                        Header::Key(keys[keys.len() - rules.reward_delay as usize].clone())
                            .hash()
                            .unwrap();
                    let mut incomplete = history.clone();
                    let record = incomplete.get_mut(&source).unwrap();
                    assert_eq!(record.header.common.height, probe.source);
                    assert_eq!(record.fees, Some(probe.original.into()));
                    record.fees = Some(probe.replacement.into());
                    let before = Roots::of(&state);
                    let err =
                        transition::pow_key(k, &mut state, &parent, &incomplete, &config, &rules)
                            .unwrap_err();
                    assert!(matches!(err, transition::Error::StateHash { .. }));
                    assert_eq!(Roots::of(&state), before);
                    rejected = true;
                }
                let result =
                    transition::pow_key(k, &mut state, &parent, &history, &config, &rules).unwrap();
                assert_eq!(result.hash(), id);
                assert_eq!(result.closed_generation_fees(), &expected);
                let payout = result.reward().unwrap();
                assert_eq!(
                    history[&payout.second].header.common.height + rules.reward_delay,
                    k.common.height
                );
                inspect(k.common.height, payout, &history);
                if history[&payout.second].header.common.height > start {
                    payouts += 1;
                }
                history.insert(
                    id,
                    rewards::Record {
                        header: k.clone(),
                        fees: Some(expected),
                        reported_fraud: Some(false),
                    },
                );
                keys.push(k.clone());
                fees = num_bigint::BigInt::ZERO;
                assert_eq!(state.calls.root_hash(), None);
            }
        }
        previous = block.header();
        assert_eq!(Roots::of(&state), expected_roots(roots));
        assert_eq!(state.roots().hash().0, previous.common().state_hash);
    }
    assert_eq!(previous.common().height, stop);
    assert_eq!(payouts, stop - start - rules.reward_delay);
    assert!(rejected);
    (micros, txs, events)
}

#[test]
fn lima_contract_fees_survive_pruning_and_settle_after_180_generations() {
    // Drop only the gas from the first generation containing calls.
    let counts = replay(
        include_bytes!("../fixtures/lima_178436.rlp"),
        178_436,
        178_800,
        FeeProbe {
            source: 178_617,
            original: 911_045_000_000_000,
            replacement: 904_060_000_000_000,
        },
        |_, _, _| {},
    );
    assert_eq!(counts, (678, 1301, 2597));
}

#[test]
fn fortuna_migration_and_first_developer_payment_use_the_same_chain() {
    let mut payments = Vec::new();
    let counts = replay(
        include_bytes!("../fixtures/fortuna_90798.rlp"),
        90_798,
        90_982,
        FeeProbe {
            source: 90_801,
            original: 100_900_000_005_280,
            replacement: 0,
        },
        |height, award, history| {
            let first = &history[&award.first].header;
            let second = &history[&award.second].header;
            assert_eq!(first.common.height + 181, height);
            // The opening key selects the split. The closing key supplies
            // fees and subsidy, even when it activated a new protocol.
            let eligible = height >= 90_981;
            assert_eq!(first.common.version, if eligible { 3 } else { 2 });
            assert_eq!(award.beneficiaries.len(), if eligible { 3 } else { 2 });
            if (90_980..=90_981).contains(&height) {
                assert_eq!(second.common.version, 3);
                assert_eq!(first.beneficiary, second.beneficiary);
                payments.push(award.beneficiaries.clone());
            }
        },
    );
    assert_eq!(counts, (91, 298, 596));
    let key = |hex: &str| AccountPublicKey(hex::decode(hex).unwrap().try_into().unwrap());
    let miner = key("684175ae31fb1dca45ae93383c96bcf7955596945866bad057654e6fbd059065");
    let developer = key("acf180557468778fc56904c0e0cfc88ae6546f265921ef15c9b7b9d1133c6d88");
    let value = |s| Unsigned::from_decimal(s).unwrap();
    assert_eq!(
        payments,
        [
            vec![(miner, 0.into()), (miner, value("344000000000000000000"))],
            vec![
                (miner, value("35960760001882")),
                (miner, value("306504053941140002823")),
                (developer, value("37496010998100000575")),
            ],
        ]
    );
}

#[test]
fn fortuna_settles_authorization_gas_without_the_failed_inner_spend_fee() {
    // Key 142419 closes a generation with a single GA meta transaction.
    // Authorization consumed 169 gas, but the inner spend failed.
    let earned = 455_060_000_000_000u64 + 169 * 1_000_000_000;
    let mut settled = Vec::new();
    let counts = replay(
        include_bytes!("../fixtures/fortuna_142397.rlp"),
        142_397,
        142_601,
        FeeProbe {
            source: 142_419,
            original: earned,
            replacement: earned + 16_800_000_000_000,
        },
        |height, award, history| {
            let record = &history[&award.second];
            match record.header.common.height {
                // The two attachments close together. The next five keys
                // below close generations containing authorized spends.
                142_399 | 142_410 | 142_411 | 142_412 | 142_416 | 142_419 => {
                    settled.push((height, record.fees.clone().unwrap()));
                }
                _ => {}
            }
            if height == 142_599 {
                let amounts: Vec<_> = award
                    .beneficiaries
                    .iter()
                    .map(|(_, value)| value.clone())
                    .collect();
                assert_eq!(
                    amounts,
                    [
                        162_243_615_600_000u64.into(),
                        Unsigned::from_decimal("249480243365423400000").unwrap(),
                        Unsigned::from_decimal("30520049619961000000").unwrap(),
                    ]
                );
            }
        },
    );
    assert_eq!(counts, (946, 1618, 3258));
    assert_eq!(
        settled,
        [
            (142_579, 5_188_306_000_000_000u64.into()),
            (142_590, 7_532_696_000_000_000u64.into()),
            (142_591, 1_782_414_000_000_000u64.into()),
            (142_592, 841_529_000_000_000u64.into()),
            (142_596, 1_038_152_000_001_760u64.into()),
            (142_599, earned.into()),
        ]
    );
}

#[test]
fn roma_contract_gas_and_fee_remainders_survive_the_subsidy_change() {
    // The first 180 generations earn the fees paid in the next 180.
    // Omitting just the gas at 27167 must fail at 27347, before any
    // beneficiary balance changes. Replay then retries the same key.
    let mut settled = 0;
    let mut rounded = 0;
    let mut total = 0u64;
    let counts = replay(
        include_bytes!("../fixtures/roma_27108.rlp"),
        27_108,
        27_468,
        FeeProbe {
            source: 27_167,
            original: 7_222_958,
            replacement: 7_222_958 - 24_388,
        },
        |height, award, history| {
            if height <= 27_288 {
                return;
            }
            let source = &history[&award.second];
            let fee = u64::try_from(magnitude(source.fees.as_ref().unwrap())).unwrap();
            let first = fee * 2 / 5;
            let remainder = fee - first;
            let ae = |amount: u64| Unsigned::from(amount).mul_u64(1_000_000_000_000_000_000);
            let subsidy = ae(444);
            // At 27323 the new schedule drops to 443 AE. Every payment
            // here still uses the closing key's 444 AE rate.
            assert_eq!(
                ae_protocol::coinbase::mining_reward(&source.header.common.height.into()),
                subsidy
            );
            assert_eq!(
                ae_protocol::coinbase::mining_reward(&height.into()),
                ae(if height < 27_323 { 444 } else { 443 })
            );
            assert_eq!(award.distribution.first, first.into());
            assert_eq!(
                magnitude(&award.distribution.second),
                magnitude(&subsidy) + remainder
            );
            assert_eq!(award.beneficiaries.len(), 2);
            if height == 27_347 {
                assert_eq!((first, remainder), (2_889_183, 4_333_775));
                assert_ne!(award.beneficiaries[0].0, award.beneficiaries[1].0);
            }
            if height == 27_354 {
                assert_eq!((first, remainder), (3_031_767, 4_547_651));
                assert_eq!(award.beneficiaries[0].0, award.beneficiaries[1].0);
            }
            settled += 1;
            rounded += usize::from(fee % 5 != 0);
            total += fee;
        },
    );
    assert_eq!((settled, rounded, total), (180, 12, 64_474_792));
    assert_eq!(counts, (778, 1_438, 2_545));
}

#[test]
fn roma_subsidy_change_uses_the_earning_height_and_includes_call_gas() {
    // Key 28600 closes a generation with a 500000 fee and 13409 gas.
    // Omitting just the gas must reject key 28780 without changing any root.
    let mut paid = Vec::new();
    let counts = replay(
        include_bytes!("../fixtures/roma_28548.rlp"),
        28_548,
        28_781,
        FeeProbe {
            source: 28_600,
            original: 513_409,
            replacement: 500_000,
        },
        |height, award, history| {
            if height >= 28_779 {
                let first = &history[&award.first].header;
                let second = &history[&award.second].header;
                assert_eq!(first.common.height + 181, height);
                assert_eq!(second.common.height + 180, height);
                let [(a, left), (b, right)] = award.beneficiaries.as_slice() else {
                    panic!("expected two Roma shares");
                };
                assert_eq!(a.0, first.beneficiary);
                assert_eq!(b.0, second.beneficiary);
                paid.push((height, a == b, left.clone(), right.clone()));
            }
        },
    );
    assert_eq!(counts, (42, 43, 88));
    // The two shares are still separate when both miners chose the same
    // beneficiary. The second share takes the remainder after rounding.
    let value = |s| Unsigned::from_decimal(s).unwrap();
    assert_eq!(
        paid,
        [
            (28_779, false, 16_000.into(), value("442000000000000024000")),
            (28_780, true, 205_363.into(), value("441000000000000308046")),
            (28_781, true, 0.into(), value("441000000000000000000")),
        ]
    );
}
