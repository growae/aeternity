use ae_chain::{
    admission,
    block::Block,
    execution, interchange, key,
    repository::{ReadConfig, Roots},
    rewards,
};
use ae_codec::headers::Header;
use ae_execution::transactions;
use ae_protocol::{Activation, NetworkProfile, Protocol};
use ae_state::{Trees, genesis};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use num_bigint::BigInt;
use serde_json::Value;

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn roots(trees: &Trees) -> Vec<String> {
    Roots::of(trees)
        .array()
        .into_iter()
        .map(|root| root.map_or_else(String::new, |hash| hex::encode(hash.0)))
        .collect()
}
fn account(trees: &Trees, key: AccountPublicKey, expected: &Value) {
    let actual = trees.accounts.lookup(key).unwrap();
    if expected.is_null() {
        assert!(actual.is_none());
    } else {
        let actual = actual.unwrap();
        assert_eq!(
            actual.balance(),
            &Unsigned::from_decimal(expected["balance"].as_str().unwrap()).unwrap()
        );
        assert_eq!(actual.nonce(), &expected["nonce"].as_u64().unwrap().into());
    }
}

// Direct execution parity only. The explicit test dispatch below does not
// establish durable mixed-schedule identity, node startup or runtime dispatch.
#[test]
fn native_pow_to_on_demand_boundaries_preserve_rewards_spends_and_archive_bytes() {
    let captured: Value =
        serde_json::from_str(include_str!("fixtures/erlang_consensus_switch.json")).unwrap();
    let cases = captured["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2);
    let mut seed = [0; 32];
    seed[31] = 1;
    let miner = ae_crypto::Ed25519SecretKey::from_seed(&seed).public_key();
    let mut recipient = [0; 32];
    recipient[31] = 99;
    let recipient = AccountPublicKey(recipient);
    let mut verified = 0;
    for case in cases {
        let switch = case["switch_height"].as_u64().unwrap();
        assert!([2, 4].contains(&switch));
        assert_eq!(case["restart_equal"], true);
        assert_eq!(case["full_native_admission"], false);
        let network = NetworkProfile::custom(
            case["network"].as_str().unwrap().as_bytes().to_vec(),
            vec![Activation {
                height: 0,
                protocol: Protocol::Roma,
            }],
        )
        .unwrap();
        let config = transactions::Config::primitives(&network);
        let manifest =
            interchange::Manifest::decode(&bytes(&case["manifest"]), Default::default()).unwrap();
        let rows = case["blocks"].as_array().unwrap();
        assert_eq!(rows.len(), 187);
        let read = ReadConfig::default();
        let mut blocks = vec![];
        for (index, encoded) in case["chunks"].as_array().unwrap().iter().enumerate() {
            let raw = bytes(encoded);
            let decoded = interchange::decode_chunk(
                &raw,
                index as u64,
                &manifest.chunks[index],
                &read,
                Default::default(),
            )
            .unwrap();
            assert_eq!(
                interchange::encode_chunk(index as u64, &decoded, &read, Default::default())
                    .unwrap(),
                (manifest.chunks[index].clone(), raw)
            );
            blocks.extend(decoded);
        }
        assert_eq!(blocks.len(), rows.len());
        assert_eq!(manifest.genesis, blocks[0].hash().unwrap());
        assert_eq!(
            blocks[0].header(),
            genesis::header(genesis::Network::Uat).unwrap()
        );
        let mut trees = Trees {
            accounts: genesis::state(genesis::Network::Uat).unwrap().0,
            contracts: Default::default(),
            calls: Default::default(),
            channels: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let rules = key::Rules::new(
            admission::PowRules {
                edge_bits: Default::default(),
                now_ms: u64::MAX - 600_000,
                micro_cycle_ms: 3000,
                configured_gas_limit: 6_000_000.into(),
                body_limits: Default::default(),
            },
            manifest.genesis,
        );
        let mut history = rewards::History::new();
        let mut fees = BigInt::from(0);
        let mut previous_key = None;
        for (index, (block, row)) in blocks.iter().zip(rows).enumerate() {
            assert_eq!(block.encode().unwrap(), bytes(&row["wire"]));
            assert_eq!(block.hash().unwrap().0.as_slice(), bytes(&row["hash"]));
            let height = block.header().common().height;
            let on_demand = height >= switch;
            assert_eq!(
                row["module"],
                if on_demand {
                    "aec_consensus_on_demand"
                } else {
                    "aec_consensus_bitcoin_ng"
                }
            );
            if index > 0 {
                let previous = blocks[index - 1].header();
                let key = previous_key.as_ref().unwrap();
                let parent = execution::Parent {
                    headers: ae_consensus::headers::Context {
                        previous: &previous,
                        previous_key: key,
                        recent_keys: &[],
                    },
                    previous_generation: execution::PreviousGeneration::Unavailable,
                    fees: if matches!(previous, Header::Key(_)) {
                        0.into()
                    } else {
                        fees.clone()
                    },
                    reported_fraud: false,
                };
                let before = roots(&trees);
                match block {
                    Block::Key(header) => {
                        if height == switch || height + 1 == switch {
                            let wrong = if on_demand {
                                key::pow_key
                            } else {
                                key::on_demand_key
                            };
                            assert!(
                                wrong(header, &mut trees, &parent, &history, &config, &rules)
                                    .is_err()
                            );
                            assert_eq!(roots(&trees), before);
                        }
                        let execute = if on_demand {
                            key::on_demand_key
                        } else {
                            key::pow_key
                        };
                        let result =
                            execute(header, &mut trees, &parent, &history, &config, &rules)
                                .unwrap_or_else(|error| {
                                    panic!("switch {switch}, height {height}: {error:?}")
                                });
                        fees = BigInt::from_bytes_be(
                            num_bigint::Sign::Plus,
                            result.closed_generation_fees().as_bytes(),
                        );
                    }
                    Block::Micro(micro) => {
                        assert!(on_demand);
                        assert_eq!(micro.transactions.len(), 1);
                        let wrong_network = NetworkProfile::uat();
                        let wrong = transactions::Config::primitives(&wrong_network);
                        assert!(
                            execution::on_demand_micro(
                                micro,
                                &mut trees,
                                &parent,
                                &wrong,
                                &rules.admission
                            )
                            .is_err()
                        );
                        assert_eq!(roots(&trees), before);
                        let result = execution::on_demand_micro(
                            micro,
                            &mut trees,
                            &parent,
                            &config,
                            &rules.admission,
                        )
                        .unwrap();
                        fees = result.fees().clone();
                        assert_eq!(result.events().len(), 2);
                    }
                }
            }
            assert_eq!(fees.to_string(), row["fees"].as_str().unwrap());
            assert_eq!(
                serde_json::to_value(roots(&trees)).unwrap(),
                row["roots"],
                "switch {switch}, height {height}"
            );
            account(&trees, miner, &row["miner_account"]);
            account(&trees, recipient, &row["recipient_account"]);
            if let Block::Key(header) = block {
                history.insert(
                    block.hash().unwrap(),
                    rewards::Record {
                        header: header.clone(),
                        fees: Some(Unsigned::from_decimal(&fees.to_string()).unwrap()),
                        reported_fraud: Some(false),
                    },
                );
                previous_key = Some(header.clone());
            }
            verified += 1;
        }
        assert_eq!(manifest.anchor, blocks.last().unwrap().hash().unwrap());
        assert_eq!(manifest.roots, Roots::of(&trees));
        assert_eq!(manifest.blocks, 187);
        assert_ne!(manifest.anchor, Hash256::ZERO);
    }
    assert_eq!(verified, 374);
}
