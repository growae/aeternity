use ae_chain::{
    block::{Block, DecodeConfig},
    execution::{self, Parent, PreviousGeneration},
    key, rewards,
};
use ae_codec::{
    headers::{Header, HeaderMode},
    rlp::{self, Rlp},
};
use ae_consensus::headers;
use ae_crypto::blake2b_256;
use ae_execution::transactions;
use ae_protocol::NetworkProfile;
use ae_state::{
    StateRoots, Trees,
    genesis::{self, Network},
};
use ae_trie::{MemoryStore, NodeWriter, Overlay};
use ae_types::Hash256;
use num_bigint::BigInt;

fn bytes<'a>(field: &Rlp<'a>) -> &'a [u8] {
    let Rlp::Bytes(data) = field else {
        panic!("expected bytes")
    };
    data
}
fn root(field: &Rlp<'_>) -> Option<Hash256> {
    let data = bytes(field);
    (!data.is_empty()).then(|| Hash256(data.try_into().unwrap()))
}

// The opening witness contains only trie nodes fetched during execution.
// Child references preserve the hashes of untouched parts of mainnet state.
#[test]
fn roma_generation_fees_and_preclaims_preserve_every_state_root() {
    let fixture = include_bytes!("fixtures/roma_32688_32868.rlp");
    assert_eq!(
        hex::encode(blake2b_256(fixture).0),
        "d15decb46d2f8bd9b3b9c28ba0c0e8fb70a64ef2709fb6e88cf2795188982857"
    );
    let Rlp::List(parts) = rlp::decode(fixture).unwrap() else {
        panic!()
    };
    let [
        Rlp::List(roots),
        Rlp::List(nodes),
        Rlp::List(ancestors),
        Rlp::List(blocks),
    ] = parts.as_slice()
    else {
        panic!()
    };
    assert_eq!(roots.len(), 8);
    let opening = StateRoots {
        accounts: root(&roots[0]),
        calls: root(&roots[1]),
        channels: root(&roots[2]),
        contracts: root(&roots[3]),
        names: root(&roots[4]),
        oracles: root(&roots[5]),
    };
    assert_eq!(nodes.len(), 4483);
    let mut store = MemoryStore::default();
    for node in nodes {
        let node = bytes(node);
        store.put_node(blake2b_256(node), node.to_vec()).unwrap();
    }
    assert_eq!(store.nodes().len(), nodes.len());
    let mut trees = Trees::from_roots_lazy(
        &opening,
        root(&roots[6]),
        root(&roots[7]),
        Overlay::new(store, Default::default()),
    );
    let net = NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&net);
    let rules = key::Rules::new(
        execution::Rules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    );
    let mut history = rewards::History::new();
    let mut keys = Vec::new();
    assert_eq!(ancestors.len(), 181);
    for (i, row) in ancestors.iter().enumerate() {
        let Rlp::List(pair) = row else { panic!() };
        let [header, fee] = pair.as_slice() else {
            panic!()
        };
        let Header::Key(k) = Header::decode(bytes(header), HeaderMode::ProofOfWork).unwrap() else {
            panic!()
        };
        assert_eq!(k.common.height, 32_508 + i as u64);
        let total = u64::from_be_bytes(bytes(fee).try_into().unwrap());
        history.insert(
            k.hash().unwrap(),
            rewards::Record {
                header: k.clone(),
                fees: Some(total.into()),
                reported_fraud: Some(false),
            },
        );
        keys.push(k);
    }
    for pair in keys.windows(2) {
        assert_eq!(pair[0].hash().unwrap().0, pair[1].common.previous_key_hash);
    }
    let mut previous = Header::Key(keys.last().unwrap().clone());
    assert_eq!(
        hex::encode(previous.hash().unwrap().0),
        "2b06698bf09ef1f27b4b81f4e5b34d00b66cb1055dca0285f49f456a641df587"
    );
    assert_eq!(previous.common().state_hash, trees.roots().hash().0);
    let mut fees = BigInt::ZERO;
    let mut closed = BigInt::ZERO;
    // The original node emitted one JSON row of [height, limit, gas, TTLs]
    // per microblock, with zero for unlimited TTL. Preserve transaction order.
    let mut budget = Vec::new();
    let mut gas_total = 0u64;
    let mut peak = (0u64, 0u64, 0usize);
    let (mut finite, mut wide, mut high_fee) = (0, 0, 0);
    let (mut micros, mut signed, mut events, mut name_updates) = (0, 0, 0, 0);
    for row in blocks {
        let raw = bytes(row);
        let block = Block::decode(raw, DecodeConfig::default()).unwrap();
        assert_eq!(block.encode().unwrap(), raw);
        let parent = Parent {
            headers: headers::Context {
                previous: &previous,
                previous_key: keys.last().unwrap(),
                recent_keys: &keys[keys.len() - 18..],
            },
            previous_generation: PreviousGeneration::Found(&keys[keys.len() - 2]),
            fees: fees.clone(),
            reported_fraud: false,
        };
        let old_names = trees.roots().names;
        let old_expiry = trees.names.cache_root_hash();
        match &block {
            Block::Key(k) => {
                let effect =
                    key::pow_key(k, &mut trees, &parent, &history, &config, &rules).unwrap();
                assert_eq!(effect.hash(), block.hash().unwrap());
                let amount = effect.closed_generation_fees().clone();
                assert_eq!(BigInt::from(amount.to_u64().unwrap()), fees);
                closed += &fees;
                fees = BigInt::ZERO;
                history.insert(
                    effect.hash(),
                    rewards::Record {
                        header: k.clone(),
                        fees: Some(amount),
                        reported_fraud: Some(false),
                    },
                );
                keys.push(k.clone());
            }
            Block::Micro(m) => {
                let height = m.header.common.height;
                let gas = u64::try_from(ae_chain::admission::gas(m).unwrap()).unwrap();
                let limit = u64::try_from(rules.admission.configured_gas_limit.clone()).unwrap();
                assert!(gas <= limit);
                gas_total += gas;
                peak = peak.max((gas, height, m.transactions.len()));
                let mut expiry = Vec::new();
                let mut charged = 0u64;
                for signed_tx in &m.transactions {
                    let tx = signed_tx.transaction().view();
                    let ttl = tx.ttl().map_or(0, |v| v.to_u64().unwrap());
                    assert!(ttl == 0 || ttl >= height);
                    finite += usize::from(ttl != 0);
                    wide += usize::from(ttl == (1u64 << 53) - 1);
                    expiry.push(ttl);
                    charged += tx.declared_deep_fee().to_u64().unwrap();
                }
                high_fee += usize::from(charged > limit);
                serde_json::to_writer(&mut budget, &(height, limit, gas, expiry)).unwrap();
                budget.push(b'\n');
                let effect =
                    execution::pow_micro(m, &mut trees, &parent, &config, &rules.admission)
                        .unwrap();
                assert_eq!(effect.hash(), block.hash().unwrap());
                assert!(!effect.reported_fraud());
                fees = effect.fees().clone();
                signed += m.transactions.len();
                events += effect.events().len();
                micros += 1;
            }
        }
        previous = block.header();
        assert_eq!(previous.common().state_hash, trees.roots().hash().0);
        let changed = old_names != trees.roots().names;
        assert_eq!(changed, old_expiry != trees.names.cache_root_hash());
        if changed {
            assert_eq!(previous.common().height, 32_867);
            name_updates += 1;
        }
    }
    assert_eq!(
        (keys.len(), micros, signed, events, name_updates),
        (361, 949, 2096, 4187, 5)
    );
    assert_eq!(closed, BigInt::from(5_005_000_043_063_440u64));
    assert_eq!(fees, BigInt::ZERO);
    assert_eq!(peak, (1_378_620, 32_746, 80));
    assert_eq!(gas_total, 36_113_580);
    assert_eq!((finite, wide, high_fee), (243, 2, 6));
    assert_eq!(
        hex::encode(ae_crypto::sha256(&budget).0),
        "3dcd6ca16afd8881c876b74a7a7e7180a04c6b67c39302cf60cebdb38ae4e499"
    );
    assert_eq!(
        hex::encode(trees.names.cache_root_hash().unwrap().0),
        "5101c69b8a10cb504170e36fc37803287def8184ab45b89390db3fdb9e3cee70"
    );
    assert_eq!(
        hex::encode(previous.hash().unwrap().0),
        "7424e90aa6a0a418708550a521ea0de31f879ae1bd1050e7ee616968bd8b1bfa"
    );
}
