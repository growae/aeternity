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
    let p = &NATIVE["profile"];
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
