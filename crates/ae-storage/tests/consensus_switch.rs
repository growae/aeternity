use ae_chain::{
    block::Block,
    interchange::{self, Manifest},
    repository::{self as repo, Identity, Read, Roots, ledger, pow},
};
use ae_execution::transactions;
use ae_protocol::{Activation, ConsensusAlgorithm as Algorithm, NetworkProfile, Protocol};
use ae_state::{Trees, genesis};
use ae_storage::{
    Database,
    replay::{Failure, Phase, Replay},
};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "ae-consensus-switch-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn bytes(v: &Value) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn captured() -> Value {
    serde_json::from_str(include_str!(
        "../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap()
}
fn network(case: &Value) -> NetworkProfile {
    NetworkProfile::custom(
        case["network"].as_str().unwrap().as_bytes().to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap()
}
fn identity(case: &Value, switch: u64) -> Identity {
    Identity::new(
        &network(case),
        genesis::header(genesis::Network::Uat)
            .unwrap()
            .hash()
            .unwrap(),
        Hash256([42; 32]),
    )
    .with_consensus_schedule(vec![
        (0.into(), Algorithm::Cuckoo),
        (switch.into(), Algorithm::OnDemand),
    ])
    .unwrap()
}
fn blocks(case: &Value) -> (Manifest, Vec<Block>) {
    let manifest = Manifest::decode(&bytes(&case["manifest"]), Default::default()).unwrap();
    let blocks = case["chunks"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .flat_map(|(i, c)| {
            interchange::decode_chunk(
                &bytes(c),
                i as u64,
                &manifest.chunks[i],
                &Default::default(),
                Default::default(),
            )
            .unwrap()
        })
        .collect();
    (manifest, blocks)
}
fn initial() -> Trees {
    Trees {
        accounts: genesis::state(genesis::Network::Uat).unwrap().0,
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    }
}
fn rules(id: &Identity) -> ae_chain::key::Rules {
    ae_chain::key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        id.genesis,
    )
}
fn prepare<S: Read + std::fmt::Debug>(
    view: &repo::View<S>,
    network: &NetworkProfile,
    block: &Block,
) -> Result<repo::Update, Failure> {
    let update = if view.status().tip.is_none() {
        let Block::Key(header) = block else { panic!() };
        ledger::bootstrap(view, network, header, &initial(), Default::default())
    } else {
        ledger::prepare(
            view,
            block,
            &transactions::Config::primitives(network),
            &rules(view.identity()),
            Default::default(),
        )
    };
    update.map_err(|e| Failure::Validation(format!("{e:?}")))
}
// The fixture contains a primitive spend. Accidental map/contract execution
// must fail instead of guessing a native atom-order profile.
#[derive(Clone)]
struct NoMaps;
impl ae_vm_fate::maps::MapOrder for NoMaps {
    fn indices(
        &self,
        _: &[&ae_vm_fate::value::Value],
        _: ae_vm_fate::maps::Traversal,
        _: ae_vm_fate::Limits,
    ) -> Result<Vec<usize>, ae_vm_fate::Error> {
        Err(ae_vm_fate::Error::InvalidOrderProfile)
    }
}
fn micro_config(id: &Identity, network: &NetworkProfile) -> pow::Config<NoMaps> {
    use ae_vm_fate::{machine, maps};
    pow::Config {
        identity: id.clone(),
        profile: std::sync::Arc::new(pow::Profile {
            contracts: ae_hyperchain::consensus_contract::Contracts {
                owner: AccountPublicKey([0; 32]),
                election: [0; 32],
                staking: [0; 32],
                rewards: [0; 32],
            },
            network: network.clone(),
            context: machine::Context {
                current_contract: [0; 32],
                vm_version: ae_vm_fate::types::Version::Three,
                in_auth: false,
                on_chain: true,
                reserved_gas: 0.into(),
                arithmetic_word_size: maps::order::WordSize::Bits64,
                unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
                bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
            },
            order: NoMaps,
            overrides: Default::default(),
            diagnostic: ae_vm_fate::diagnostic::Profile::Test,
            limits: Default::default(),
            maximum_steps: 100_000,
            maximum_history_reads: 1024,
        }),
        execution: Default::default(),
        micro_cycle_ms: 3000,
    }
}
fn check(db: &Database, network: &NetworkProfile, block: &Block, row: &Value) {
    let view = db.view().unwrap();
    let hash = block.hash().unwrap();
    assert_eq!(view.status().tip, Some(hash));
    assert_eq!(
        view.require_block(hash).unwrap().encode().unwrap(),
        bytes(&row["wire"])
    );
    let record = view.require_record(hash).unwrap();
    assert_eq!(
        serde_json::to_value(
            record
                .roots
                .array()
                .map(|r| r.map_or_else(String::new, |h| hex::encode(h.0)))
        )
        .unwrap(),
        row["roots"]
    );
    assert_eq!(
        record.fees,
        Unsigned::from_decimal(row["fees"].as_str().unwrap()).unwrap()
    );
    let snapshot =
        repo::execution::snapshot(view.clone(), view.identity(), network, Default::default())
            .unwrap();
    let selected = snapshot.contract_view(hash).unwrap();
    assert_eq!(
        selected.environment.difficulty.to_string(),
        row["environment_difficulty"].as_str().unwrap()
    );
    let mut seed = [0; 32];
    seed[31] = 1;
    let miner = ae_crypto::Ed25519SecretKey::from_seed(&seed).public_key();
    let mut recipient = [0; 32];
    recipient[31] = 99;
    for (key, name) in [
        (miner, "miner_account"),
        (AccountPublicKey(recipient), "recipient_account"),
    ] {
        let actual = selected.trees.accounts.lookup(key).unwrap();
        if row[name].is_null() {
            assert!(actual.is_none());
        } else {
            let actual = actual.unwrap();
            assert_eq!(
                actual.balance(),
                &Unsigned::from_decimal(row[name]["balance"].as_str().unwrap()).unwrap()
            );
            assert_eq!(actual.nonce(), &row[name]["nonce"].as_u64().unwrap().into());
        }
    }
    view.verify_tip().unwrap();
}

#[test]
fn durable_height_dispatch_candidates_environments_restart_and_boundary_rollback() {
    for case in captured()["cases"].as_array().unwrap() {
        let switch = case["switch_height"].as_u64().unwrap();
        let id = identity(case, switch);
        let network = network(case);
        let (manifest, blocks) = blocks(case);
        let temp = Temp::new();
        let mut db = Database::open(&temp.0, id.clone()).unwrap();
        for (i, block) in blocks.iter().enumerate() {
            if let Block::Key(key) = block
                && key.common.height >= switch
            {
                let view = db.view().unwrap();
                let prepared = pow::key::prepare(
                    &view,
                    &id,
                    &transactions::Config::primitives(&network),
                    &rules(&id),
                    pow::key::Input {
                        parent: Hash256(key.common.previous_hash),
                        production: ae_chain::key::candidate::Input {
                            miner: AccountPublicKey(key.miner),
                            beneficiary: AccountPublicKey(key.beneficiary),
                            calculation_time: key.time,
                            release_info: 0,
                        },
                    },
                    Default::default(),
                )
                .unwrap();
                let mut candidate = prepared.finish(key.time).unwrap();
                candidate.nonce = 1338;
                assert_eq!(&candidate, key);
                assert_eq!(
                    Roots::of(prepared.candidate.trees()).state.hash().0,
                    key.common.state_hash
                );
            }
            if let Block::Micro(micro) = block {
                use ae_chain::hyperchain::candidate::{Packing, Timeout};
                use std::convert::Infallible;
                let view = db.view().unwrap();
                let prepared = pow::micro(
                    &view,
                    &micro_config(&id, &network),
                    pow::Input {
                        parent: Hash256(micro.header.common.previous_hash),
                        now: micro.header.time.into(),
                        limits: Default::default(),
                    },
                )
                .unwrap();
                assert_eq!(prepared.candidate.environment().difficulty, 1338.into());
                let mut packing = Packing::new::<Infallible>(
                    prepared.candidate,
                    0.into(),
                    0,
                    Timeout::Disabled,
                    3000,
                )
                .unwrap();
                assert!(packing.request::<Infallible>(|| 0).unwrap().is_some());
                packing
                    .selected::<Infallible, _, _>(&micro.transactions, false, &prepared.reader)
                    .unwrap();
                if packing.request::<Infallible>(|| 0).unwrap().is_some() {
                    packing
                        .selected::<Infallible, _, _>(&[], false, &prepared.reader)
                        .unwrap();
                }
                let candidate = packing.finish::<Infallible>().unwrap();
                let mut built = candidate.block().clone();
                built.header.signature = micro.header.signature;
                assert_eq!(
                    Block::Micro(built).encode().unwrap(),
                    block.encode().unwrap()
                );
            }
            db.commit(prepare(&db.view().unwrap(), &network, block).unwrap())
                .unwrap();
            check(&db, &network, block, &case["blocks"][i]);
            let height = block.header().common().height;
            if height + 1 == switch || height == switch || i + 1 == blocks.len() {
                let before = db.view().unwrap().status();
                drop(db);
                assert!(matches!(
                    Database::open(&temp.0, identity(case, switch + 1)),
                    Err(repo::Error::Identity)
                ));
                db = Database::open(&temp.0, id.clone()).unwrap();
                assert_eq!(db.view().unwrap().status(), before);
                assert_eq!(
                    db.view()
                        .unwrap()
                        .source()
                        .get(repo::IDENTITY)
                        .unwrap()
                        .unwrap(),
                    id.encode()
                );
                check(&db, &network, block, &case["blocks"][i]);
            }
        }
        assert_eq!(
            db.view()
                .unwrap()
                .require_record(manifest.anchor)
                .unwrap()
                .roots,
            manifest.roots
        );
        // Administrative rollback removes the transition and funded spend;
        // subsequent admissions must still select the persisted height rules.
        db.rollback(
            repo::rollback::Target::Height(switch - 1),
            Default::default(),
        )
        .unwrap();
        drop(db);
        let db = Database::open(&temp.0, id).unwrap();
        for (i, block) in blocks.iter().enumerate().skip(switch as usize) {
            db.commit(prepare(&db.view().unwrap(), &network, block).unwrap())
                .unwrap();
            check(&db, &network, block, &case["blocks"][i]);
        }
        assert_eq!(
            db.view()
                .unwrap()
                .require_record(manifest.anchor)
                .unwrap()
                .roots,
            manifest.roots
        );
    }
}

#[test]
fn mixed_archive_resume_binds_the_complete_schedule_before_and_after_activation() {
    for case in captured()["cases"].as_array().unwrap() {
        let switch = case["switch_height"].as_u64().unwrap();
        let id = identity(case, switch);
        let network = network(case);
        let (manifest, blocks) = blocks(case);
        let chunks: Vec<_> = case["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .map(bytes)
            .collect();
        let temp = Temp::new();
        let open = |id| {
            Replay::open(
                &temp.0,
                id,
                manifest.clone(),
                Default::default(),
                Default::default(),
            )
        };
        let mut replay = open(id.clone()).unwrap();
        while replay.progress().phase == Phase::Replay {
            replay
                .apply_chunk(&chunks[replay.progress().chunk as usize], 1, |v, b| {
                    prepare(v, &network, b)
                })
                .unwrap();
            if [switch, switch + 1, manifest.blocks].contains(&replay.progress().blocks) {
                let progress = replay.progress().clone();
                drop(replay);
                assert!(open(identity(case, switch + 1)).is_err());
                replay = open(id.clone()).unwrap();
                assert_eq!(replay.progress(), &progress);
            }
        }
        while replay.progress().phase == Phase::Verify {
            replay
                .verify_step(Default::default(), Default::default())
                .unwrap();
        }
        let db = replay.into_database().unwrap();
        assert_eq!(
            db.view()
                .unwrap()
                .require_record(manifest.anchor)
                .unwrap()
                .roots,
            manifest.roots
        );
        for block in blocks {
            assert_eq!(
                db.view()
                    .unwrap()
                    .require_block(block.hash().unwrap())
                    .unwrap(),
                block
            );
        }
    }
}

#[test]
fn activation_identity_rejects_ambiguous_encodings_and_preserves_historical_layouts() {
    use ae_trie::Value::{Bytes, List};
    let data = captured();
    let case = &data["cases"][0];
    let id = identity(case, 2);
    assert_eq!(Identity::decode(&id.encode()).unwrap(), id);
    assert_eq!(id.algorithm, Algorithm::Cuckoo);
    assert_eq!(id.algorithm_at(1), Algorithm::Cuckoo);
    assert_eq!(id.algorithm_at(2), Algorithm::OnDemand);
    let List(fields) = ae_trie::Value::decode(&id.encode()).unwrap() else {
        panic!()
    };
    assert_eq!(fields.len(), 8);
    assert_eq!(fields[0], Bytes(vec![27]));
    let mut legacy = fields.clone();
    legacy[0] = Bytes(vec![24]);
    assert_eq!(id.binding(), List(legacy).encode());
    assert_eq!(Identity::decode(&id.binding()).unwrap(), id);
    let List(schedule) = &fields[7] else { panic!() };
    for bad in [
        vec![],
        vec![schedule[0].clone()],
        vec![schedule[1].clone(), schedule[0].clone()],
        vec![schedule[0].clone(), schedule[0].clone()],
        vec![
            List(vec![Bytes(vec![0]), Bytes(vec![1])]),
            schedule[1].clone(),
        ],
        vec![
            schedule[0].clone(),
            List(vec![Bytes(vec![2]), Bytes(vec![9])]),
        ],
        vec![
            schedule[0].clone(),
            List(vec![Bytes(vec![0, 2]), Bytes(vec![1])]),
        ],
        vec![
            schedule[0].clone(),
            List(vec![Bytes(vec![1; 1702]), Bytes(vec![1])]),
        ],
        vec![schedule[0].clone(); 1025],
    ] {
        let mut corrupt = fields.clone();
        corrupt[7] = List(bad);
        assert!(Identity::decode(&List(corrupt).encode()).is_err());
    }
    for (index, value) in [
        (0, Bytes(vec![25])),
        (0, Bytes(vec![26])),
        (0, Bytes(vec![28])),
        (5, Bytes(vec![1])),
        (6, Bytes(vec![1])),
        (1, Bytes(b"ae_mainnet".to_vec())),
        (1, Bytes(b"ae_uat".to_vec())),
    ] {
        let mut corrupt = fields.clone();
        corrupt[index] = value;
        assert!(Identity::decode(&List(corrupt).encode()).is_err());
    }
    let base = Identity::new(&network(case), id.genesis, id.execution_profile);
    let future = base
        .clone()
        .with_consensus_schedule(vec![
            (0.into(), Algorithm::Cuckoo),
            (
                Unsigned::from_decimal("18446744073709551616").unwrap(),
                Algorithm::OnDemand,
            ),
        ])
        .unwrap();
    assert_eq!(future.algorithm_at(u64::MAX), Algorithm::Cuckoo);
    assert_eq!(Identity::decode(&future.encode()).unwrap(), future);
    assert_ne!(future.binding(), base.binding());
    assert_ne!(id.binding(), identity(case, 4).binding());
    for (algorithm, writer, binding) in [
        (Algorithm::Cuckoo, 25, 7),
        (Algorithm::Hyperchain, 25, 10),
        (Algorithm::OnDemand, 26, 22),
    ] {
        let single =
            Identity::for_algorithm(&network(case), id.genesis, id.execution_profile, algorithm);
        for (encoded, version) in [(single.encode(), writer), (single.binding(), binding)] {
            let List(fields) = ae_trie::Value::decode(&encoded).unwrap() else {
                panic!()
            };
            assert_eq!(fields[0], Bytes(vec![version]));
            assert_eq!(Identity::decode(&encoded).unwrap(), single);
        }
    }
}
