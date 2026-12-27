// There are no microblocks between keys 19,106 and 19,109. The same
// three transitions exercise two different stale-deadline rules.
use super::reuse::{prestate, root};
use super::*;
use ae_chain::{
    execution::{Parent, PreviousGeneration},
    key as transition, rewards,
};
use ae_execution::transactions::Config;
use ae_state::{
    Trees,
    genesis::{self, Network},
};
use ae_trie::Nibbles;
use ae_types::{Hash256, Unsigned};

fn context(data: &Value) -> (Vec<KeyHeader>, rewards::History) {
    let mut keys = Vec::new();
    let mut history = rewards::History::new();
    let mut last = None;
    for (i, raw) in data["headers"].as_array().unwrap().iter().enumerate() {
        let block = header(raw);
        let id = block.hash().unwrap();
        let Header::Key(k) = block else {
            panic!("expected key")
        };
        let height = 18_926 + i as u64;
        assert_eq!(k.common.height, height);
        if let Some(parent) = last {
            assert_eq!(Hash256(k.common.previous_key_hash), parent);
            if height >= 19_107 {
                assert_eq!(Hash256(k.common.previous_hash), parent);
            }
        }
        last = Some(id);
        // The second key of each reward pair stores the fees for the preceding generation.
        let fees = match height {
            18_927 => Some(7_838_080u64.into()),
            18_928 => Some(4_560_000u64.into()),
            18_929 => Some(2_720_000u64.into()),
            _ => None,
        };
        let reported_fraud = (18_928..=18_931).contains(&height).then_some(false);
        assert!(
            history
                .insert(
                    id,
                    rewards::Record {
                        header: k.clone(),
                        fees,
                        reported_fraud
                    }
                )
                .is_none()
        );
        keys.push(k);
    }
    assert_eq!(keys.len(), 184);
    assert_eq!(
        hex::encode(last.unwrap().0),
        "b2e5842bafdacb3bdd78cfdfe2c9e793f222a7a7419a945698f3f26eccf84c9f"
    );
    (keys, history)
}

fn deadlines(state: &Trees, data: &Value, height: u64) {
    let expired = height >= 19_109;
    let flag = ae_trie::Value::Bytes(vec![0]);
    let replacements = data["replacements"].as_array().unwrap();
    assert_eq!(replacements.len(), 16);
    for row in replacements {
        let hash = bytes(&row["key"]).try_into().unwrap();
        let commitment = state.names.commitment(hash).unwrap();
        // Each earlier slot deletes the current commitment at this ID.
        // Its later slot is independent and remains in the queue.
        assert_eq!(
            commitment.as_ref().map(|c| c.serialize().unwrap()),
            (!expired).then(|| bytes(&row["before"]))
        );
        if let Some(c) = commitment {
            assert!(c.expires_by > Unsigned::from(19_109u64));
        }
        for (slot, exists) in [("earlier", !expired), ("later", true)] {
            let k = Nibbles::from_bytes(&bytes(&row[slot]));
            assert_eq!(
                state.names.cache().get(&k).unwrap(),
                exists.then_some(flag.clone())
            );
        }
    }
    // Oracle pruning compares the object's own expiry with the old slot.
    let operator = bytes(&data["operator"]).try_into().unwrap();
    let oracle = state.oracles.oracle(operator).unwrap().unwrap();
    assert_eq!(oracle.public_key, operator);
    assert_eq!(oracle.expires_by, 20_108u64.into());
    for (i, exists) in [!expired, true].into_iter().enumerate() {
        let k = Nibbles::from_bytes(&bytes(&data["oracle_slots"][i]));
        assert_eq!(
            state.oracles.cache().get(&k).unwrap(),
            exists.then_some(flag.clone())
        );
    }
}

#[test]
fn roma_old_deadlines_remove_replacement_commitments_but_keep_the_extended_oracle() {
    let data: Value =
        serde_json::from_slice(include_bytes!("../fixtures/roma_expiry.json")).unwrap();
    let (keys, history) = context(&data);
    let network = NetworkProfile::mainnet();
    let config = Config::primitives(&network);
    let rule = transition::Rules::new(
        rules(u64::MAX - 600_000),
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    );
    let mut state = prestate(&data, &Header::Key(keys[180].clone()));
    deadlines(&state, &data, 19_106);
    for (step, fee_share) in [3_135_232u64, 1_824_000, 1_088_000].into_iter().enumerate() {
        let pos = 181 + step;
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
        let before = state.roots();
        let old_cache = state.names.cache_root_hash();
        let executed =
            transition::pow_key(&keys[pos], &mut state, &parent, &history, &config, &rule).unwrap();
        assert_eq!(
            executed.hash(),
            Header::Key(keys[pos].clone()).hash().unwrap()
        );
        assert_eq!(executed.closed_generation_fees(), &Unsigned::from(0u64));
        let award = executed.reward().unwrap();
        assert_eq!(award.first, Header::Key(keys[step].clone()).hash().unwrap());
        assert_eq!(
            award.second,
            Header::Key(keys[step + 1].clone()).hash().unwrap()
        );
        assert_eq!(award.distribution.first, Unsigned::from(fee_share));
        let current = state.roots();
        let expected = &data["after"][step];
        assert_eq!(current.hash(), executed.state_hash());
        assert_eq!(current.hash().0, keys[pos].common.state_hash);
        assert_eq!(current.accounts, root(&expected[0]));
        assert_eq!(current.calls, root(&expected[1]));
        assert_eq!(current.channels, root(&expected[2]));
        assert_eq!(current.contracts, root(&expected[3]));
        assert_eq!(current.names, root(&expected[4]));
        assert_eq!(current.oracles, root(&expected[5]));
        assert_eq!(state.names.cache_root_hash(), root(&expected[6]));
        assert_eq!(state.oracles.cache_root_hash(), root(&expected[7]));
        assert_eq!(current.oracles, before.oracles);
        // 11 obsolete slots, a quiet height, then 74 slots including
        // the 16 replacement commitments.
        assert_eq!(current.names != before.names, step == 2);
        assert_eq!(state.names.cache_root_hash() != old_cache, step != 1);
        deadlines(&state, &data, keys[pos].common.height);
    }
}
