use ae_chain::{
    admission::PowRules,
    execution::{Parent, PreviousGeneration},
    forks, key,
    repository::Roots,
    rewards,
};
use ae_codec::headers::{Header, HeaderMode, KeyHeader};
use ae_consensus::headers::Context;
use ae_execution::transactions::Config;
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{
    StateRoots,
    genesis::{self, Network},
};
use ae_trie::{MemoryStore, NodeWriter, Overlay};
use ae_types::{Hash256, Unsigned};
use serde_json::Value;

fn roots(row: &Value) -> Roots {
    let [
        accounts,
        calls,
        channels,
        contracts,
        names,
        oracles,
        name_expiry,
        oracle_expiry,
    ] = row
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            let text = value.as_str().unwrap();
            (!text.is_empty()).then(|| Hash256(hex::decode(text).unwrap().try_into().unwrap()))
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    Roots {
        state: StateRoots {
            accounts,
            calls,
            channels,
            contracts,
            names,
            oracles,
        },
        names: name_expiry,
        oracles: oracle_expiry,
    }
}

fn history(fixture: &Value, network: &NetworkProfile) -> (Vec<KeyHeader>, rewards::History) {
    let mut recent = Vec::new();
    let mut history = rewards::History::new();
    let mut last = None;
    for (offset, row) in fixture["headers"].as_array().unwrap().iter().enumerate() {
        let raw = hex::decode(row.as_str().unwrap()).unwrap();
        let header = Header::decode(&raw, HeaderMode::ProofOfWork).unwrap();
        assert_eq!(header.encode().unwrap(), raw);
        let id = header.hash().unwrap();
        let Header::Key(key) = header else { panic!() };
        let height = 47619 + offset as u64;
        assert_eq!(key.common.height, height);
        assert_eq!(
            key.common.version,
            network.scheduled_protocol_at(height) as u32
        );
        if let Some(parent) = last {
            assert_eq!(Hash256(key.common.previous_key_hash), parent);
            if height >= 47800 {
                assert_eq!(Hash256(key.common.previous_hash), parent);
            }
        }
        last = Some(id);
        // Records at 47,620 and 47,621 close the preceding generations.
        // Only populate the historical fields consumed by these two rewards.
        let fees = match height {
            47620 => Some(6_762_000_000_000_000u64.into()),
            47621 => Some(0u64.into()),
            _ => None,
        };
        let reported_fraud = (47621..=47623).contains(&height).then_some(false);
        assert!(
            history
                .insert(
                    id,
                    rewards::Record {
                        header: key.clone(),
                        fees,
                        reported_fraud
                    }
                )
                .is_none()
        );
        recent.push(key);
    }
    assert_eq!(recent.len(), 183);
    assert_eq!(
        hex::encode(last.unwrap().0),
        "0dc22d58991043319cdf2cd7e69fd52405062610f241b929b78ffb27507cf809"
    );
    (recent, history)
}

// Real mainnet state at 47,799, with only the trie paths needed to execute
// the next two key blocks. Neither generation has intervening microblocks.
// Validate each proof of work and execute each transition against its parent.
#[test]
fn mainnet_minerva_credits_existing_and_new_accounts_once_and_prunes_expiry() {
    let raw = include_bytes!("fixtures/mainnet_minerva.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw).0),
        "5b0a4c5a159096641014e525a9de36c4080613710bd1336178cfbddde37706b8"
    );
    let data: Value = serde_json::from_slice(raw).unwrap();
    let network = NetworkProfile::mainnet();
    let (keys, history) = history(&data, &network);
    let mut store = MemoryStore::default();
    for value in data["nodes"].as_array().unwrap() {
        let raw = hex::decode(value.as_str().unwrap()).unwrap();
        store.put_node(ae_crypto::blake2b_256(&raw), raw).unwrap();
    }
    let initial = roots(&data["roots"][0]);
    assert_eq!(initial.state.hash().0, keys[180].common.state_hash);
    let mut trees = initial
        .load(Overlay::new(store, Default::default()))
        .unwrap();
    let rules = key::Rules::new(
        PowRules {
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            edge_bits: Default::default(),
            body_limits: Default::default(),
        },
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    );
    let config = Config::primitives(&network);
    let allocations = forks::public(&network, Protocol::Minerva)
        .unwrap()
        .allocations
        .accounts;
    assert_eq!(allocations.len(), 325);
    for step in 1..=2 {
        let pos = 180 + step;
        let previous = Header::Key(keys[pos - 1].clone());
        let parent = Parent {
            headers: Context {
                previous: &previous,
                previous_key: &keys[pos - 1],
                recent_keys: &keys[..pos],
            },
            previous_generation: PreviousGeneration::Unavailable,
            fees: 0.into(),
            reported_fraud: false,
        };
        let mut next = trees.clone();
        let executed =
            key::pow_key(&keys[pos], &mut next, &parent, &history, &config, &rules).unwrap();
        assert_eq!(
            executed.hash(),
            Header::Key(keys[pos].clone()).hash().unwrap()
        );
        assert_eq!(executed.closed_generation_fees(), &Unsigned::from(0u64));
        let reward = executed.reward().unwrap();
        assert_eq!(
            reward.first,
            Header::Key(keys[step - 1].clone()).hash().unwrap()
        );
        assert_eq!(
            reward.second,
            Header::Key(keys[step].clone()).hash().unwrap()
        );
        assert_eq!(executed.state_hash().0, keys[pos].common.state_hash);
        let actual = Roots::of(&next);
        assert_eq!(actual, roots(&data["roots"][step]));
        assert_eq!(actual.state.hash().0, keys[pos].common.state_hash);
        assert_eq!(actual.state.names, initial.state.names);
        assert_ne!(actual.names, Roots::of(&trees).names);
        let mut created = 0;
        let mut active = 0;
        let mut zero = 0;
        for (id, grant) in &allocations {
            let before = trees.accounts.lookup(*id).unwrap();
            let after = next.accounts.lookup(*id).unwrap().unwrap();
            if step == 2 {
                assert_eq!(before.as_ref(), Some(&after));
            } else if let Some(old) = before {
                active += usize::from(old.nonce() != &0u64.into());
                assert_eq!(old.nonce(), after.nonce());
                assert_eq!(after.balance(), &old.balance().add(grant));
            } else {
                created += 1;
                zero += usize::from(grant == &0u64.into());
                assert_eq!(after.balance(), grant);
                assert_eq!(after.nonce(), &0u64.into());
            }
        }
        if step == 1 {
            assert_eq!((created, active, zero), (281, 19, 1));
        }
        trees = next;
    }
}
