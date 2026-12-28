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

fn ancestors(rows: &Rlp<'_>) -> (Vec<KeyHeader>, rewards::History) {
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
        assert_eq!(k.common.height, 178_256 + keys.len() as u64);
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

// The first 180 payouts use captured records. Subsequent payouts must consume
// fees computed inside this run, including gas from calls pruned at the key.
#[test]
fn lima_contract_fees_survive_pruning_and_settle_after_180_generations() {
    let data = rlp::decode(include_bytes!("../fixtures/lima_178436.rlp")).unwrap();
    let [base, opening, preimages, steps] = items(&data) else {
        panic!("incomplete witness")
    };
    let (mut keys, mut history) = ancestors(base);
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

    let mut fees = num_bigint::BigInt::ZERO;
    let (mut micros, mut txs, mut events, mut payouts) = (0, 0, 0, 0);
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
                // Dropping only the gas from the first call generation must
                // fail at settlement and leave every tree ready for retry.
                if k.common.height == 178_797 {
                    let source = Header::Key(keys[keys.len() - 180].clone()).hash().unwrap();
                    let mut incomplete = history.clone();
                    let record = incomplete.get_mut(&source).unwrap();
                    assert_eq!(record.header.common.height, 178_617);
                    assert_eq!(record.fees, Some(911_045_000_000_000u64.into()));
                    record.fees = Some(904_060_000_000_000u64.into());
                    let before = Roots::of(&state);
                    let err =
                        transition::pow_key(k, &mut state, &parent, &incomplete, &config, &rules)
                            .unwrap_err();
                    assert!(matches!(err, transition::Error::StateHash { .. }));
                    assert_eq!(Roots::of(&state), before);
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
                if history[&payout.second].header.common.height > 178_436 {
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
    assert_eq!(previous.common().height, 178_800);
    assert_eq!((micros, txs, events, payouts), (678, 1301, 2597, 184));
}
