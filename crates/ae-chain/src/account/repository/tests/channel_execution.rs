use super::*;
use crate::channel::execution::{Error, Limits, Runner, Transition};
use ae_execution::channels::state::{Initial, State};
use ae_tx::channels::Update;

static SESSION: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    ))
    .unwrap()
});
fn key(n: u64) -> AccountPublicKey {
    let mut key = [0; 32];
    key[24..].copy_from_slice(&n.to_be_bytes());
    AccountPublicKey(key)
}
fn fixture(protocol: u32) -> (Memory, Hash256) {
    let state = State::new(&Initial {
        initiator: key(1),
        responder: key(2),
        initiator_amount: 100.into(),
        responder_amount: 50.into(),
        push_amount: 7.into(),
    })
    .unwrap();
    let mut trees = state.trees().clone();
    // Unrelated on-chain state must stay in the repository. The read source
    // panics on scans and unmetered node reads.
    for n in 3..1003 {
        trees
            .accounts
            .enter(&Account::new(key(n), 10.into()))
            .unwrap();
    }
    let mut db = Memory::default();
    let hash = publish(
        &mut db,
        Block::Key(KeyHeader {
            common: CommonHeader {
                version: protocol,
                height: 0,
                previous_hash: [0; 32],
                previous_key_hash: [0; 32],
                state_hash: [0; 32],
            },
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
        &trees,
    );
    initialize(&mut db, hash, hash);
    db.put(repo::key(repo::KEYS, 0u64.to_be_bytes()), hash.0.to_vec());
    (db, hash)
}
fn restore(v: &J) -> State {
    State::deserialize(
        &hex::decode(v["bytes"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
}
fn updates(step: &J) -> Vec<Update> {
    step["updates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| Update::decode(&hex::decode(u.as_str().unwrap()).unwrap()).unwrap())
        .collect()
}
fn signed(step: &J) -> Signed {
    Signed::decode(&hex::decode(step["signed"].as_str().unwrap()).unwrap()).unwrap()
}

#[test]
fn pinned_force_progress_reproduces_seven_original_vm_states_without_changing_input() {
    let native: J = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_chain_events.json"
    ))
    .unwrap();
    let configured = configured_profile(&native["profile"]);
    let rows = native["vms"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    for row in rows {
        let protocol = row["protocol"].as_u64().unwrap() as u32;
        let (db, pin) = fixture(protocol);
        let view = View::load(db.clone()).unwrap();
        let state = State::deserialize(
            &hex::decode(row["before"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let before = state.serialize(Default::default()).unwrap();
        let tx = Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
        let update =
            Update::decode(&hex::decode(row["update"].as_str().unwrap()).unwrap()).unwrap();
        let runner = Runner {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        let result = runner
            .apply(
                &view,
                Transition {
                    state: &state,
                    signed: &tx,
                    updates: &[update],
                    block_hash: pin,
                    reserve: &7.into(),
                },
            )
            .unwrap();
        assert_eq!(
            result.state.serialize(Default::default()).unwrap(),
            hex::decode(row["result"]["state"].as_str().unwrap()).unwrap(),
            "protocol {protocol}, vm {}",
            row["vm"]
        );
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
        assert_eq!(result.state.latest_signed().unwrap().0, 3.into());
    }
}

#[test]
fn pinned_prepare_and_check_reproduce_native_contract_updates_without_committing() {
    use crate::channel::execution::{Action, Outcome, Request};
    let configured = configured_profile(&SESSION["profile"]);
    for row in SESSION["vms"].as_array().unwrap() {
        let protocol = row["protocol"].as_u64().unwrap() as u32;
        let (db, pin) = fixture(protocol);
        let view = View::load(db.clone()).unwrap();
        let runner = Runner {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        let mut state = restore(&row["initial"]);
        for step in row["steps"].as_array().unwrap() {
            let before = state.serialize(Default::default()).unwrap();
            let updates = updates(step);
            let signed = signed(step);
            let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                panic!()
            };
            let Operation::Offchain { channel, .. } = tx.operation() else {
                panic!()
            };
            let result = runner
                .execute(
                    &view,
                    Request {
                        state: &state,
                        updates: &updates,
                        block_hash: pin,
                        reserve: &7.into(),
                        action: Action::Prepare { channel: *channel },
                    },
                )
                .unwrap();
            let Outcome::Prepared {
                signed: prepared,
                calls,
            } = result.outcome
            else {
                panic!()
            };
            assert_eq!(
                hex::encode(prepared.transaction().encode()),
                step["candidate"]
            );
            assert_eq!(calls.len() as u64, step["result_count"].as_u64().unwrap());
            let checked = runner
                .execute(
                    &view,
                    Request {
                        state: &state,
                        updates: &updates,
                        block_hash: pin,
                        reserve: &7.into(),
                        action: Action::Check {
                            signed: &signed,
                            channel: *channel,
                        },
                    },
                )
                .unwrap();
            assert!(matches!(checked.outcome, Outcome::Checked));
            assert_eq!(state.serialize(Default::default()).unwrap(), before);
            state = restore(&step["state"]);
        }
    }
}

#[test]
fn pinned_ledger_preserves_original_aevm_fate_state_and_call_history() {
    let configured = configured_profile(&SESSION["profile"]);
    assert_eq!(SESSION["vms"].as_array().unwrap().len(), 7);
    for row in SESSION["vms"].as_array().unwrap() {
        let protocol = row["protocol"].as_u64().unwrap() as u32;
        let (db, pin) = fixture(protocol);
        let before = db.data.clone();
        let view = View::load(db.clone()).unwrap();
        let runner = Runner {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        let mut state = restore(&row["initial"]);
        for step in row["steps"].as_array().unwrap() {
            let bytes = state.serialize(Default::default()).unwrap();
            db.trace.borrow_mut().clear();
            db.copied.set(0);
            let applied = runner
                .apply(
                    &view,
                    Transition {
                        state: &state,
                        signed: &signed(step),
                        updates: &updates(step),
                        block_hash: pin,
                        reserve: &7.into(),
                    },
                )
                .unwrap();
            assert_eq!(
                (applied.block, applied.height, applied.protocol),
                (pin, 0, Protocol::try_from(protocol).unwrap())
            );
            assert_eq!(state.serialize(Default::default()).unwrap(), bytes);
            state = applied.state;
            assert_eq!(
                hex::encode(state.serialize(Default::default()).unwrap()),
                step["state"]["bytes"],
                "protocol {protocol}, VM {}",
                row["vm"]
            );
            assert_eq!(hex::encode(state.hash().0), step["state"]["hash"]);
            assert_eq!(
                serde_json::to_value(state.serialize_for_client(Default::default()).unwrap())
                    .unwrap(),
                step["state"]["client"]
            );
            assert!(db.trace.borrow().len() < 100);
            assert!(db.copied.get() < 64 << 10);
            assert_eq!(db.data, before);
        }
        let contract = hex::decode(row["contract"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        for (i, expected) in row["calls"].as_array().unwrap().iter().enumerate() {
            let call = state
                .contract_call(contract, key(1), &((i + 2) as u64).into())
                .unwrap()
                .unwrap();
            assert_eq!(hex::encode(call.serialize().unwrap()), *expected);
        }
        assert!(state.trees().calls.root_hash().is_none());
        assert!(state.calls().root_hash().is_some());
        state.prune_calls();
        assert_eq!(
            hex::encode(state.serialize(Default::default()).unwrap()),
            row["pruned"]["bytes"]
        );
    }
}

#[test]
fn pinned_setter_preserves_native_default_signature_count_behavior() {
    let configured = configured_profile(&SESSION["profile"]);
    let (db, pin) = fixture(6);
    let view = View::load(db.clone()).unwrap();
    let runner = Runner {
        identity: view.identity(),
        execution: &configured,
        block_gas_limit: &6_000_000.into(),
        limits: Default::default(),
        control: None,
    };
    assert_eq!(SESSION["auth"].as_array().unwrap().len(), 56);
    for row in SESSION["auth"].as_array().unwrap() {
        let state = restore(&row["half"]);
        let result = runner
            .apply(
                &view,
                Transition {
                    state: &state,
                    signed: &signed(row),
                    updates: &[],
                    block_hash: pin,
                    reserve: &7.into(),
                },
            )
            .unwrap();
        assert_eq!(
            hex::encode(result.state.serialize(Default::default()).unwrap()),
            row["set_empty_bytes"]
        );
        assert!(state.latest_half_signed().is_ok());
        assert!(result.state.latest_half_signed().is_err());
    }
}

#[test]
fn pinned_execution_limits_cancellation_and_missing_state_publish_nothing() {
    let configured = configured_profile(&SESSION["profile"]);
    for row in SESSION["vms"].as_array().unwrap() {
        let (mut db, pin) = fixture(row["protocol"].as_u64().unwrap() as u32);
        let view = View::load(db.clone()).unwrap();
        let state = restore(&row["initial"]);
        let bytes = state.serialize(Default::default()).unwrap();
        let step = &row["steps"][0];
        let updates = updates(step);
        let signed = signed(step);
        let reserve = 7.into();
        let request = |block_hash| Transition {
            state: &state,
            signed: &signed,
            updates: &updates,
            block_hash,
            reserve: &reserve,
        };
        let mut runner = Runner {
            identity: view.identity(),
            execution: &configured,
            block_gas_limit: &6_000_000.into(),
            limits: Default::default(),
            control: None,
        };
        let mut limited = [Limits::default(); 5];
        limited[0].environment.reads.reads = 0;
        limited[1].environment.overlays.nodes = 0;
        limited[2].state.max_input_bytes = 0;
        limited[3].environment.vm_steps = 0;
        limited[4].environment.vm_bytes = 0;
        for limits in limited {
            runner.limits = limits;
            assert!(runner.apply(&view, request(pin)).is_err());
            assert_eq!(state.serialize(Default::default()).unwrap(), bytes);
        }
        runner.limits = Default::default();
        let cancel = ae_types::work::Control::new(|| false);
        cancel.cancel();
        runner.control = Some(&cancel);
        assert!(matches!(
            runner.apply(&view, request(pin)),
            Err(Error::Operational)
        ));
        runner.control = None;
        assert!(matches!(
            runner.apply(&view, request(Hash256([88; 32]))),
            Err(Error::Selection(_))
        ));
        // A retained block's roots are required even if its header is present.
        db.remove(&repo::key(repo::RECORDS, pin.0));
        assert!(
            runner
                .apply(&View::load(db.clone()).unwrap(), request(pin))
                .is_err()
        );
        // The existing immutable view still executes successfully and zero
        // selects its captured tip rather than reopening the live database.
        let result = runner.apply(&view, request(Hash256::ZERO)).unwrap();
        assert_eq!(result.block, pin);
        assert_eq!(
            hex::encode(result.state.serialize(Default::default()).unwrap()),
            step["state"]["bytes"]
        );
        assert_eq!(state.serialize(Default::default()).unwrap(), bytes);
    }
}
