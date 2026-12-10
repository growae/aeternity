use ae_chain::{
    admission::PowRules,
    execution::{Parent, PreviousGeneration},
    key::{Rules, candidate},
};
use ae_codec::headers::{CommonHeader, Header, KeyHeader, MicroHeader};
use ae_consensus::{
    headers::{self, Checkpoints, Context, Error},
    target::{HIGHEST_TARGET, Target},
};
use ae_execution::transactions;
use ae_protocol::{Activation, NetworkProfile, Protocol};
use ae_state::Trees;
use ae_types::AccountPublicKey;
use ae_vm_fate::maps::order::Otp26;

// These are synthetic, unsealed parent chains, never admitted or persisted.
// The retained native retarget row supplies the independent expected target.
// No solver, network, VM contract or full node runs in this test.
#[test]
fn candidates_and_context_agree_across_median_and_retarget_activation() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../ae-consensus/tests/fixtures/erlang_pow.json"
    ))
    .unwrap();
    let row = &native["retarget"][0];
    let samples = row["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 18);
    let initial = Target(samples[0][0].as_u64().unwrap().try_into().unwrap());
    let adjusted: u32 = row["result"].as_str().unwrap().parse().unwrap();
    assert_ne!(initial.0, adjusted);
    let trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let roots = trees.roots();
    let mut checked = 0;
    // Fixed historical versions exercise both serialized info-field forms;
    // this is not a replay of the public fork activation state transitions.
    for version in 1..=6 {
        let network = NetworkProfile::custom(
            b"ae_ng_candidate_context".to_vec(),
            vec![Activation {
                height: 0,
                protocol: Protocol::try_from(version).unwrap(),
            }],
        )
        .unwrap();
        let execution = transactions::Config::<Otp26>::primitives(&network);
        for micro_parent in [false, true] {
            let genesis = KeyHeader {
                common: CommonHeader {
                    version,
                    height: 0,
                    previous_hash: ae_state::genesis::CONTRIBUTORS_MESSAGES_HASH,
                    previous_key_hash: [0; 32],
                    state_hash: roots.hash().0,
                },
                miner: [7; 32],
                beneficiary: [8; 32],
                target: initial.0,
                seal: [0; 42],
                nonce: 0,
                time: 0,
                info: (version > 1).then_some([0; 4]),
                hole: false,
                end_of_epoch: false,
            };
            let genesis_hash = Header::Key(genesis.clone()).hash().unwrap();
            let rules = Rules::new(
                PowRules {
                    edge_bits: Default::default(),
                    now_ms: 200_000_000,
                    micro_cycle_ms: 3000,
                    configured_gas_limit: 6_000_000.into(),
                    body_limits: Default::default(),
                },
                genesis_hash,
            );
            let mut keys = vec![genesis];
            for height in 1..=19usize {
                let key = keys.last().unwrap();
                let key_hash = Header::Key(key.clone()).hash().unwrap();
                let previous = if micro_parent {
                    Header::Micro(MicroHeader {
                        common: CommonHeader {
                            previous_hash: key_hash.0,
                            previous_key_hash: key_hash.0,
                            ..key.common.clone()
                        },
                        transactions_hash: [0; 32],
                        time: key.time + 1,
                        proof_of_fraud: None,
                        signature: [0; 64],
                    })
                } else {
                    Header::Key(key.clone())
                };
                let parent = Parent {
                    headers: Context {
                        previous: &previous,
                        previous_key: key,
                        recent_keys: &keys,
                    },
                    previous_generation: PreviousGeneration::Unavailable,
                    fees: 0.into(),
                    reported_fraud: false,
                };
                let time = if height <= 18 {
                    assert_eq!(samples[height - 1][0], initial.0);
                    samples[height - 1][1].as_u64().unwrap()
                } else {
                    key.time + 180_000
                };
                let candidate = candidate::Candidate::prepare(
                    &trees,
                    &parent,
                    &Default::default(),
                    &execution,
                    &rules,
                    candidate::Input {
                        miner: AccountPublicKey([7; 32]),
                        beneficiary: AccountPublicKey([8; 32]),
                        calculation_time: time - 17,
                        release_info: 23,
                    },
                )
                .unwrap();
                let adjustment = if height > 18 { &keys[1..] } else { &[] };
                let finished = candidate.finish(time, initial, adjustment).unwrap();
                assert_eq!(
                    finished.target,
                    if height <= 18 { initial.0 } else { adjusted }
                );
                assert_eq!(finished.common.state_hash, roots.hash().0);
                assert_eq!(candidate.trees().roots(), roots);
                assert_eq!(candidate.fees(), &0.into());
                assert!(candidate.reward().is_none());
                assert_eq!(finished.seal, [0; 42]);
                assert_eq!(finished.nonce, 0);
                assert_eq!(finished.common.height, height as u64);
                assert_eq!(finished.info, (version > 1).then_some(23u32.to_be_bytes()));
                let header = Header::Key(finished.clone());
                assert_eq!(
                    headers::validate_context(&header, &parent.headers, &Checkpoints::new()),
                    Ok(())
                );
                assert_eq!(
                    headers::validate_standalone(&header, &network, time),
                    Err(Error::IncorrectProofOfWork)
                );

                if [1, 11, 12, 18, 19].contains(&height) {
                    let median = if height <= 11 {
                        0
                    } else {
                        samples[height - 7][1].as_u64().unwrap()
                    };
                    for (timestamp, expected) in
                        [(median, Err(Error::KeyFromPast)), (median + 1, Ok(()))]
                    {
                        let mut boundary = finished.clone();
                        boundary.time = timestamp;
                        assert_eq!(
                            headers::validate_context(
                                &Header::Key(boundary),
                                &parent.headers,
                                &Checkpoints::new()
                            ),
                            expected
                        );
                    }
                    let required = if height > 18 {
                        18
                    } else if height > 11 {
                        11
                    } else {
                        0
                    };
                    let empty = Context {
                        recent_keys: &[],
                        ..parent.headers
                    };
                    assert_eq!(
                        headers::validate_context(&header, &empty, &Checkpoints::new()),
                        if required == 0 {
                            Ok(())
                        } else {
                            Err(Error::MissingHistory {
                                required,
                                actual: 0,
                            })
                        }
                    );
                }
                // Creation takes the configured genesis target; validation
                // independently uses the parent until retargeting begins.
                let other = candidate.finish(time, HIGHEST_TARGET, adjustment).unwrap();
                if height <= 18 {
                    assert_eq!(other.target, HIGHEST_TARGET.0);
                    assert_eq!(
                        headers::validate_context(
                            &Header::Key(other),
                            &parent.headers,
                            &Checkpoints::new()
                        ),
                        Err(Error::WrongTarget {
                            actual: HIGHEST_TARGET,
                            expected: initial
                        })
                    );
                } else {
                    assert_eq!(other, finished);
                    assert!(matches!(
                        candidate.finish(time, initial, &adjustment[1..]),
                        Err(candidate::Error::Adjustment {
                            expected: 18,
                            actual: 17
                        })
                    ));
                    assert_eq!(
                        candidate.finish(time, initial, adjustment).unwrap(),
                        finished
                    );
                }
                assert_eq!(trees.roots(), roots);
                keys.push(finished);
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 228);
}
