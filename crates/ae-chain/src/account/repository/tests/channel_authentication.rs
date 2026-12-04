use super::*;
use crate::channel::authentication::{Error as AuthError, Limits as AuthLimits, Verifier};
use ae_execution::{
    channels::{authentication::CreateSigners, state::Signed},
    contracts::{aevm, fate},
    transactions::{self, owned::Owned},
};
use ae_protocol::Protocol;
use ae_state::Trees;
use ae_trie::Trie;
use ae_tx::{
    CanonicalTransaction, Transaction, TransactionLeaf, Wrapper,
    channels::{ChannelTransaction, CreateDelegates, Operation},
};
use ae_vm_fate::{
    machine,
    maps::{
        listing::Overrides,
        order::{Atom, Mixing, Otp26, WordSize},
    },
};
use serde_json::Value as J;
use std::sync::LazyLock;

#[path = "channel_execution.rs"]
mod execution;

mod environment;

static NATIVE: LazyLock<J> = LazyLock::new(|| {
    fn unpack(v: &J, pool: &[J]) -> J {
        match v {
            J::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            J::Object(m) => J::Object(
                m.iter()
                    .map(|(k, v)| (k.clone(), unpack(v, pool)))
                    .collect(),
            ),
            J::Array(a) => J::Array(a.iter().map(|v| unpack(v, pool)).collect()),
            _ => v.clone(),
        }
    }
    let d: J = serde_json::from_str(include_str!(
        "../../../../../ae-execution/tests/fixtures/erlang_channel_payload_auth.json"
    ))
    .unwrap();
    unpack(&d["root"], d["values"].as_array().unwrap())
});
fn bytes(v: &J) -> Vec<u8> {
    assert_eq!(v[0], "binary");
    hex::decode(v[1].as_str().unwrap()).unwrap()
}
fn field<'a>(v: &'a J, name: &str) -> &'a J {
    &v[1]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r[0][1] == name)
        .unwrap()[1]
}
fn tree(v: &J) -> Trie {
    let mut t = Trie::default();
    for row in v[1].as_array().unwrap() {
        t.put(
            &ae_trie::Nibbles::from_bytes(&bytes(&row[1][0])),
            ae_trie::Value::Bytes(bytes(&row[1][1])),
        )
        .unwrap();
    }
    t
}
fn configured() -> Owned {
    configured_profile(&NATIVE["profile"])
}
fn configured_profile(p: &J) -> Owned {
    let atoms = p["atoms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| {
            (
                Atom::from_name(a[0].as_str().unwrap()).unwrap(),
                a[1].as_u64().unwrap() as u32,
            )
        })
        .collect::<BTreeMap<_, _>>();
    let order = [Mixing::Jenkins, Mixing::Crc32c]
        .into_iter()
        .map(|m| Otp26::new(WordSize::Bits64, m, atoms.clone()).unwrap())
        .find(|o| {
            o.hash(
                &ae_vm_fate::value::Value::Integer(0.into()),
                Default::default(),
            )
            .unwrap() as u64
                == p["hash_zero"].as_u64().unwrap()
        })
        .unwrap();
    let network = NetworkProfile::mainnet();
    let context = machine::Context {
        current_contract: [0; 32],
        vm_version: ae_vm_fate::types::Version::Three,
        in_auth: false,
        on_chain: true,
        reserved_gas: 0.into(),
        arithmetic_word_size: WordSize::Bits64,
        unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
        bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
    };
    // Deliberately stale block fields: Verifier must replace them from the DB.
    let environment = machine::program::remote::context::Environment {
        auth_tx_hash: Some(vec![99; 32]),
        origin: [99; 32],
        gas_price: 0.into(),
        fee: 0.into(),
        beneficiary: [99; 32],
        timestamp: 99.into(),
        difficulty: 99.into(),
        block_gas_limit: 99.into(),
        network_id: vec![99],
        consensus: machine::program::remote::context::Consensus::Pos,
        key_hash: [99; 32],
    };
    let overrides = Overrides::default();
    let fate = fate::Config {
        control: None,
        context: &context,
        order: &order,
        overrides: &overrides,
        environment: &environment,
        history: Arc::default(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let aevm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [99; 32],
            history: Arc::default(),
            beneficiary: AccountPublicKey([99; 32]),
            difficulty: 99.into(),
            timestamp_ms: 99.into(),
            block_gas_limit: 99.into(),
            auth_tx_hash: Some(vec![99; 32]),
        },
        network_id: Arc::from([99]),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    Owned::capture(&transactions::Config {
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..transactions::Config::primitives(&network)
    })
    .unwrap()
}
fn publish(db: &mut Memory, mut block: Block, trees: &Trees) -> Hash256 {
    let record = Record {
        roots: Roots::of(trees),
        difficulty: 1.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    match &mut block {
        Block::Key(k) => k.common.state_hash = record.roots.state.hash().0,
        Block::Micro(m) => m.header.common.state_hash = record.roots.state.hash().0,
    }
    let hash = block.hash().unwrap();
    for t in [
        trees.accounts.tree(),
        trees.contracts.tree(),
        trees.channels.tree(),
    ] {
        db.nodes(t.store());
    }
    db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
    db.put(repo::key(repo::RECORDS, hash.0), record.encode());
    hash
}
fn fixture(protocol: u32, abi: u64) -> (Memory, Hash256, Hash256, Signed) {
    let r = NATIVE["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| {
            r["protocol"] == protocol
                && r["abi"] == abi
                && r["type"] == "onchain"
                && r["mode"] == "normal"
        })
        .unwrap();
    let original = Signed::decode(&bytes(&r["signed"])).unwrap();
    let Wrapper::GaMeta(meta) = original.transaction().layers()[0].wrapper().clone() else {
        panic!()
    };
    let a = tree(field(&r["before"], "accounts"));
    let c = tree(field(&r["before"], "contracts"));
    let mut trees = Trees {
        accounts: Accounts::from_root(a.root_hash(), a.store().clone()).unwrap(),
        contracts: Contracts::from_root(c.root_hash(), c.store().clone()).unwrap(),
        channels: Default::default(),
        calls: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let responder = ae_crypto::Ed25519SecretKey::from_seed(&[17; 32]);
    trees
        .accounts
        .enter(&Account::new(responder.public_key(), 100.into()))
        .unwrap();
    let mut older = trees.clone();
    older
        .accounts
        .enter(&Account::new(meta.account, 100.into()))
        .unwrap();
    let mut db = Memory::default();
    let common = CommonHeader {
        version: protocol,
        height: 0,
        previous_hash: [0; 32],
        previous_key_hash: [0; 32],
        state_hash: [0; 32],
    };
    let genesis = publish(
        &mut db,
        Block::Key(KeyHeader {
            common: common.clone(),
            miner: [0; 32],
            beneficiary: [5; 32],
            target: 0x2100ffff,
            seal: [0; 42],
            nonce: 0,
            time: 12300,
            info: None,
            hole: false,
            end_of_epoch: false,
        }),
        &older,
    );
    let top = publish(
        &mut db,
        Block::Micro(MicroBlock {
            header: MicroHeader {
                common: CommonHeader {
                    version: 1,
                    previous_hash: genesis.0,
                    previous_key_hash: genesis.0,
                    ..common
                },
                transactions_hash: [0; 32],
                time: 12345,
                proof_of_fraud: None,
                signature: [0; 64],
            },
            transactions: vec![],
            proof: None,
        }),
        &trees,
    );
    initialize(&mut db, genesis, top);
    db.put(
        repo::key(repo::KEYS, 0u64.to_be_bytes()),
        genesis.0.to_vec(),
    );
    let delegates = if protocol < 5 {
        CreateDelegates::Shared(vec![])
    } else {
        CreateDelegates::Separate {
            initiator: vec![],
            responder: vec![],
        }
    };
    let tx = Transaction::new(TransactionLeaf::Channel(Box::new(
        ChannelTransaction::new(
            Operation::Create {
                initiator: meta.account,
                initiator_amount: 10.into(),
                responder: responder.public_key(),
                responder_amount: 10.into(),
                reserve: 1.into(),
                lock_period: 10.into(),
                delegates,
                state_hash: [0; 32],
            },
            0.into(),
            1_000_000_000_000u64.into(),
            0.into(),
            Default::default(),
        )
        .unwrap(),
    )));
    let mut input = NetworkProfile::mainnet().signing_prefix(false);
    input.extend(tx.encode());
    let tx = tx.wrap(Wrapper::GaMeta(meta), vec![responder.sign(&input)]);
    (db, genesis, top, Signed::new(tx, vec![]))
}

#[test]
fn current_top_offchain_authorization_uses_channel_authentication_and_saved_stores() {
    use crate::channel::authentication::UpdateSigners;
    let configured = configured();
    let mut cases = 0;
    for row in NATIVE["runs"].as_array().unwrap().iter().filter(|r| {
        r["type"] == "offchain"
            && matches!(
                r["mode"].as_str(),
                Some("normal" | "basic_after_attach" | "saved_store" | "current_store")
            )
    }) {
        let protocol = row["protocol"].as_u64().unwrap() as u32;
        let signed = Signed::decode(&bytes(&row["signed"])).unwrap();
        let channel: [u8; 32] = bytes(&row["channel_key"]).try_into().unwrap();
        let a = tree(field(&row["before"], "accounts"));
        let c = tree(field(&row["before"], "contracts"));
        let ch = tree(field(&row["before"], "channels"));
        let trees = Trees {
            accounts: Accounts::from_root(a.root_hash(), a.store().clone()).unwrap(),
            contracts: Contracts::from_root(c.root_hash(), c.store().clone()).unwrap(),
            channels: ae_state::channels::Channels::from_root(ch.root_hash(), ch.store().clone())
                .unwrap(),
            calls: Default::default(),
            names: Default::default(),
            oracles: Default::default(),
        };
        let mut older = trees.clone();
        older.channels = Default::default();
        let mut db = Memory::default();
        let common = CommonHeader {
            version: protocol,
            height: 0,
            previous_hash: [0; 32],
            previous_key_hash: [0; 32],
            state_hash: [0; 32],
        };
        let genesis = publish(
            &mut db,
            Block::Key(KeyHeader {
                common: common.clone(),
                miner: [0; 32],
                beneficiary: [5; 32],
                target: 0x2100ffff,
                seal: [0; 42],
                nonce: 0,
                time: 12300,
                info: None,
                hole: false,
                end_of_epoch: false,
            }),
            &older,
        );
        let top = publish(
            &mut db,
            Block::Micro(MicroBlock {
                header: MicroHeader {
                    common: CommonHeader {
                        version: 1,
                        previous_hash: genesis.0,
                        previous_key_hash: genesis.0,
                        ..common
                    },
                    transactions_hash: [0; 32],
                    time: 12345,
                    proof_of_fraud: None,
                    signature: [0; 64],
                },
                transactions: vec![],
                proof: None,
            }),
            &trees,
        );
        initialize(&mut db, genesis, top);
        db.put(
            repo::key(repo::KEYS, 0u64.to_be_bytes()),
            genesis.0.to_vec(),
        );
        let view = View::load(db.clone()).unwrap();
        let before = db.data.clone();
        let verifier = Verifier {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        let result = verifier.verify_offchain(&view, &signed, channel, UpdateSigners::Both);
        let participants = trees.channels.lookup(channel).unwrap().unwrap().peers();
        let client_result = verifier.verify_client(
            &view,
            &signed,
            channel,
            crate::channel::authentication::ClientSigners::Both(participants),
            false,
        );
        let native_ok = row["result"]["value"] == serde_json::json!(["atom", "ok"]);
        assert_eq!(
            result.is_ok(),
            native_ok,
            "protocol {protocol}, ABI {}, mode {}, native {}, Rust {result:?}",
            row["abi"],
            row["mode"],
            row["result"]
        );
        assert_eq!(
            client_result.is_ok(),
            native_ok,
            "client saved authorization {protocol} {} {}: {client_result:?}",
            row["abi"],
            row["mode"]
        );
        if let Ok(verified) = result {
            assert_eq!(verified.top, top);
            assert_eq!(verified.protocol, Protocol::try_from(protocol).unwrap());
        }
        assert_eq!(db.data, before);
        assert!(matches!(
            verifier.verify_offchain(
                &view,
                &signed,
                channel,
                UpdateSigners::One(AccountPublicKey([99; 32]))
            ),
            Err(AuthError::NotParticipant)
        ));
        db.top(genesis);
        assert!(matches!(
            verifier.verify_offchain(
                &View::load(db.clone()).unwrap(),
                &signed,
                channel,
                UpdateSigners::Both
            ),
            Err(AuthError::ChannelUnavailable)
        ));
        cases += 1;
    }
    assert_eq!(cases, 64);
}

#[test]
fn client_current_authentication_preserves_snapshot_read_limits_and_backend_failures() {
    use crate::channel::authentication::ClientSigners;
    let configured = configured();
    for (protocol, abi) in [(3, 1), (4, 1), (5, 1), (6, 1), (4, 3), (5, 3), (6, 3)] {
        let (mut db, genesis, top, signed) = fixture(protocol, abi);
        let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
            panic!()
        };
        let Operation::Create {
            initiator,
            responder,
            ..
        } = tx.operation()
        else {
            panic!()
        };
        let keys = ClientSigners::Both([*initiator, *responder]);
        let view = View::load(db.clone()).unwrap();
        let before = db.data.clone();
        let mut verifier = Verifier {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        // A non-offchain transaction uses its own callback signers, regardless
        // of the session channel. GA authorization is still executed fully.
        for onchain in [false, true] {
            assert_eq!(
                verifier
                    .verify_client(&view, &signed, [99; 32], keys, onchain)
                    .unwrap()
                    .top,
                top
            );
        }
        db.trace.borrow_mut().clear();
        db.copied.set(0);
        verifier
            .verify_client(&view, &signed, [99; 32], keys, false)
            .unwrap();
        let reads = db.trace.borrow().len();
        let bytes = db.copied.get();
        let touched = db.trace.borrow().clone();
        assert!(reads > 10 && bytes > 1000);
        for permitted in 0..reads {
            verifier.limits.reads.reads = permitted;
            assert!(
                verifier
                    .verify_client(&view, &signed, [99; 32], keys, false)
                    .unwrap_err()
                    .is_operational()
            );
        }
        verifier.limits = Default::default();
        verifier.limits.reads.read_bytes = bytes - 1;
        assert!(
            verifier
                .verify_client(&view, &signed, [99; 32], keys, false)
                .unwrap_err()
                .is_operational()
        );
        verifier.limits = Default::default();
        for key in touched {
            let mut broken = db.clone();
            broken.fault = Some(key);
            let result = View::load(broken)
                .map_err(AuthError::Repository)
                .and_then(|v| verifier.verify_client(&v, &signed, [99; 32], keys, true));
            assert!(result.unwrap_err().is_operational());
        }
        verifier.limits.vm_steps = 0;
        assert!(
            verifier
                .verify_client(&view, &signed, [99; 32], keys, false)
                .unwrap_err()
                .is_operational()
        );
        verifier.limits = Default::default();
        let control = ae_types::work::Control::new(|| true);
        verifier.control = Some(&control);
        assert!(matches!(
            verifier.verify_client(&view, &signed, [99; 32], keys, false),
            Err(AuthError::Operational)
        ));
        verifier.control = None;
        assert_eq!(db.data, before);
        db.top(genesis);
        verifier
            .verify_client(&view, &signed, [99; 32], keys, true)
            .unwrap();
        assert!(matches!(
            verifier.verify_client(
                &View::load(db.clone()).unwrap(),
                &signed,
                [99; 32],
                keys,
                true
            ),
            Err(AuthError::Rejected(_))
        ));
    }
}

#[test]
fn current_micro_ga_authorization_uses_both_historical_interpreters_without_writes() {
    let configured = configured();
    for (protocol, abi) in [(3, 1), (4, 1), (5, 1), (6, 1), (4, 3), (5, 3), (6, 3)] {
        let (mut db, genesis, top, signed) = fixture(protocol, abi);
        let view = View::load(db.clone()).unwrap();
        let before = db.data.clone();
        let verifier = Verifier {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: AuthLimits::default(),
            control: None,
        };
        let result = verifier
            .verify(&view, &signed, CreateSigners::Both)
            .unwrap();
        assert_eq!(
            (result.top, result.height, result.protocol),
            (top, 0, Protocol::try_from(protocol).unwrap())
        );
        assert_eq!(db.data, before);
        // Changing the live top does not alter the captured snapshot. A new
        // snapshot at the older key sees a basic account and rejects GA auth.
        db.top(genesis);
        verifier
            .verify(&view, &signed, CreateSigners::Both)
            .unwrap();
        assert!(matches!(
            verifier.verify(
                &View::load(db.clone()).unwrap(),
                &signed,
                CreateSigners::Both
            ),
            Err(AuthError::Rejected(_))
        ));
        let mut limited = Verifier {
            limits: AuthLimits {
                vm_steps: 0,
                ..Default::default()
            },
            ..verifier
        };
        assert!(
            limited
                .verify(&view, &signed, CreateSigners::Both)
                .unwrap_err()
                .is_operational(),
            "{protocol}/{abi}"
        );
        limited.limits = AuthLimits::default();
        limited.limits.vm_bytes = 0;
        assert!(
            limited
                .verify(&view, &signed, CreateSigners::Both)
                .unwrap_err()
                .is_operational()
        );
    }
}
#[test]
fn current_authentication_meters_all_reads_and_never_relabels_storage_faults() {
    let configured = configured();
    for abi in [1, 3] {
        let (db, _, _, signed) = fixture(6, abi);
        let view = View::load(db.clone()).unwrap();
        let mut verifier = Verifier {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: AuthLimits::default(),
            control: None,
        };
        db.trace.borrow_mut().clear();
        db.copied.set(0);
        verifier
            .verify(&view, &signed, CreateSigners::Both)
            .unwrap();
        let reads = db.trace.borrow().len();
        let copied = db.copied.get();
        let keys = db.trace.borrow().clone();
        assert!(reads > 10 && copied > 1000);
        for n in 0..reads {
            verifier.limits.reads.reads = n;
            assert!(
                verifier
                    .verify(&view, &signed, CreateSigners::Both)
                    .unwrap_err()
                    .is_operational(),
                "abi {abi} read {n}"
            );
        }
        verifier.limits = AuthLimits::default();
        verifier.limits.reads.read_bytes = copied - 1;
        assert!(
            verifier
                .verify(&view, &signed, CreateSigners::Both)
                .unwrap_err()
                .is_operational()
        );
        verifier.limits = AuthLimits::default();
        for key in keys {
            let mut broken = db.clone();
            broken.fault = Some(key);
            let result = View::load(broken)
                .map_err(AuthError::Repository)
                .and_then(|v| verifier.verify(&v, &signed, CreateSigners::Both));
            assert!(result.unwrap_err().is_operational());
        }
        let control = ae_types::work::Control::new(|| true);
        verifier.control = Some(&control);
        assert!(matches!(
            verifier.verify(&view, &signed, CreateSigners::Both),
            Err(AuthError::Operational)
        ));
    }
}

#[test]
fn original_pin_results_and_short_circuit_lookup_order_match() {
    use crate::channel::pin::{self, Bounds, Error};
    let native: J = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_pin_validation.json"
    ))
    .unwrap();
    let cases = native["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 784);
    for (index, row) in cases.iter().enumerate() {
        let mut db = Memory::default();
        let block = state(&mut db, row["height"].as_u64().unwrap(), false, &[], &[]);
        initialize(&mut db, block, block);
        // Only header and membership are relevant; no retained state record.
        db.remove(&repo::key(repo::RECORDS, block.0));
        if row["kind"] == "valid" {
            db.put(repo::key(repo::CANONICAL, block.0), vec![]);
        }
        let hash = if row["kind"] == "unset" {
            Hash256::ZERO
        } else if row["kind"] == "unknown" {
            Hash256([99; 32])
        } else {
            block
        };
        let view = point::view(&View::load(db.clone()).unwrap(), Default::default()).unwrap();
        db.trace.borrow_mut().clear();
        let result = pin::check(
            &view,
            row["current"].as_u64().unwrap(),
            &hash.0,
            &Bounds {
                not_newer_than: Unsigned::from_decimal(row["newer"].as_str().unwrap()).unwrap(),
                not_older_than: Unsigned::from_decimal(row["older"].as_str().unwrap()).unwrap(),
            },
        );
        let actual = match result {
            Ok(()) => "ok",
            Err(Error::UnknownHash) => "unknown_block_hash",
            Err(Error::TooNew) => "block_hash_too_new",
            Err(Error::TooOld) => "block_hash_too_old",
            Err(Error::InFork) => "block_hash_in_fork",
            Err(e) => panic!("{index}: {e:?}"),
        };
        assert_eq!(actual, row["result"], "case {index}");
        // Current height was already captured by authentication. The native
        // trace's other operations must match exactly and in the same order.
        let expected = row["trace"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| **v != "top")
            .map(|v| v.as_str().unwrap())
            .collect::<Vec<_>>();
        let actual = db
            .trace
            .borrow()
            .iter()
            .map(|key| match key[0] {
                repo::BLOCKS => "header",
                repo::CANONICAL => "canonical",
                _ => panic!("unexpected pin read"),
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "case {index}");
    }
}

#[test]
fn created_authentication_precedes_pin_and_shares_read_credit_with_it() {
    use crate::channel::pin::{Bounds, Error as PinError};
    let configured = configured();
    for abi in [1, 3] {
        let (mut db, genesis, top, signed) = fixture(6, abi);
        // The first funding message has only the initiator's authorization.
        let half = Signed::new(
            Transaction::new(signed.transaction().leaf().clone())
                .wrap(signed.transaction().layers()[0].wrapper().clone(), vec![]),
            vec![],
        );
        for hash in [genesis, top] {
            db.put(repo::key(repo::CANONICAL, hash.0), vec![]);
        }
        db.remove(&repo::key(repo::RECORDS, genesis.0));
        let view = View::load(db.clone()).unwrap();
        let bounds = Bounds {
            not_newer_than: 0.into(),
            not_older_than: 10.into(),
        };
        let mut verifier = Verifier {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        for hash in [genesis, top, Hash256::ZERO] {
            assert_eq!(
                verifier
                    .verify_created(&view, &half, &hash.0, &bounds)
                    .unwrap()
                    .top,
                top
            );
        }
        assert!(matches!(
            verifier.verify_created(&view, &half, &[1], &bounds),
            Err(AuthError::Pin(PinError::MalformedHash))
        ));
        let missing = Hash256([77; 32]);
        assert!(matches!(
            verifier.verify_created(&view, &half, &missing.0, &bounds),
            Err(AuthError::Pin(PinError::UnknownHash))
        ));
        let invalid = Signed::new(Transaction::new(half.transaction().leaf().clone()), vec![]);
        db.trace.borrow_mut().clear();
        assert!(matches!(
            verifier.verify_created(&view, &invalid, &missing.0, &bounds),
            Err(AuthError::Rejected(_))
        ));
        assert!(
            !db.trace
                .borrow()
                .contains(&repo::key(repo::BLOCKS, missing.0))
        );
        db.trace.borrow_mut().clear();
        verifier
            .verify(&view, &half, CreateSigners::Initiator)
            .unwrap();
        let reads = db.trace.borrow().len();
        verifier.limits.reads.reads = reads + 1;
        assert!(matches!(
            verifier.verify_created(&view, &half, &genesis.0, &bounds),
            Err(AuthError::Pin(PinError::Repository(
                repo::Error::ResourceLimit
            )))
        ));
        verifier.limits = AuthLimits::default();
        let mut broken = db.clone();
        broken.fault = Some(repo::key(repo::CANONICAL, genesis.0));
        let broken = View::load(broken).unwrap();
        // A too-new header wins before a faulty canonical-index lookup.
        let newer = Bounds {
            not_newer_than: 1.into(),
            ..bounds.clone()
        };
        assert!(matches!(
            verifier.verify_created(&broken, &half, &genesis.0, &newer),
            Err(AuthError::Pin(PinError::TooNew))
        ));
        assert!(matches!(
            verifier.verify_created(&broken, &half, &genesis.0, &bounds),
            Err(AuthError::Pin(PinError::Repository(_)))
        ));
    }
}
