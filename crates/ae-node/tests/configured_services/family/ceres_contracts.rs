// Complete configured Ceres publication using the independently captured
// StorageTester operations. The tiny on-demand chain rebases addresses,
// network, height and block context; it is not a public-mainnet root oracle.
use super::*;
use ae_chain::{block::Block, publication, repository as repo};
use ae_execution::contracts::fate::resources::{operation_limits, transaction_limits};
use ae_mempool::pool::{Location, PushOutcome};
use ae_state::{
    calls::{Call, call_id},
    contracts::{Nonce, contract_id},
};
use ae_trie::{Nibbles, NodeReader};
use ae_tx::{
    CanonicalTransaction, ContractOperation, ContractTransaction, SignedTransaction, Transaction,
    TransactionLeaf,
};
use ae_types::{Id, IdTag, Unsigned};
use futures_util::FutureExt;
use std::{collections::BTreeMap, panic::AssertUnwindSafe};

const NATIVE: &str =
    include_str!("../../../../ae-storage/tests/fixtures/erlang_fate3_shared_maps.json");
const INITIAL: u64 = 1_000_000_000_000_000_000;

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn number(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.to_string().trim_matches('"')).unwrap()
}
fn target() -> [u8; 32] {
    contract_id(payer().public_key(), Nonce::Number(&1.into())).0
}
fn prepared(lab: &Lab, fixture: &Value) -> node::Prepared {
    let cfg = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}}
    }))
    .unwrap();
    let ctx = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &cfg.resolve(&ctx).unwrap(),
        None,
        &lab.0,
        &empty(),
        &profile::specification(&fixture["profiles"][0]),
        Resources::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    open.execution().execution().with_config(|c| {
        // Repeated visits count against the transaction budget. One VM
        // operation still has the smaller standalone allowance.
        let work = |l: ae_vm_fate::Limits| (l.max_depth, l.max_nodes, l.max_bytes);
        let total = c.fate_limits;
        let single = operation_limits(total);
        assert_eq!(work(total), work(transaction_limits()));
        assert_eq!(work(single), work(ae_vm_fate::Limits::default()));
        assert!(total.max_nodes > single.max_nodes && total.max_bytes > single.max_bytes);
        assert_eq!(c.maximum_fate_steps, 1_000_000);
        assert_eq!(
            c.network.scheduled_protocol_at(1),
            ae_protocol::Protocol::Ceres
        );
    });
    node::Prepared::new(open, Default::default()).unwrap()
}
fn transaction(
    fixture: &Value,
    native: usize,
    nonce: u64,
    network: &ae_protocol::NetworkProfile,
) -> Arc<SignedTransaction<Transaction>> {
    let original = ContractTransaction::decode(&bytes(
        &fixture["rows"][native]["transactions"][0]["unsigned"],
    ))
    .unwrap();
    assert_eq!(original.amount(), &0.into());
    if let ContractOperation::Create { deposit, .. } = original.operation() {
        assert_eq!(
            deposit,
            &0.into(),
            "balance accounting has no constructor deposit"
        );
    }
    let mut operation = original.operation().clone();
    if let ContractOperation::Call { contract, .. } = &mut operation {
        *contract = Id::new(IdTag::Contract, target());
    }
    let mut tx =
        ContractTransaction::new(Id::new(IdTag::Account, payer().public_key().0), operation)
            .unwrap();
    tx.set_nonce(nonce.into());
    tx.set_fee(original.fee().clone());
    tx.set_ttl(original.ttl().clone());
    tx.set_amount(original.amount().clone());
    tx.set_gas(original.gas().clone());
    tx.set_gas_price(original.gas_price().clone());
    let mut payload = network.signing_prefix(false);
    payload.extend(tx.encode());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Contract(tx)),
        vec![payer().sign(&payload)],
    ))
}
fn contract_store<S: NodeReader + Clone>(
    trees: &Trees<S, S>,
    native: &Value,
) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let (loaded, code) = trees
        .contracts
        .lookup_with_code(target(), Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(loaded.contract.owner, payer().public_key());
    assert_eq!(
        (loaded.contract.version.vm, loaded.contract.version.abi),
        (8, 3)
    );
    assert_eq!(
        code,
        bytes(&native["contract_receipts"][0]["contract"]["code"])
    );
    let contents = loaded.store.unwrap().contents().unwrap();
    let expected: BTreeMap<_, _> = native["contract_receipts"][0]["contract"]["store"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
        .collect();
    // Relative registers, persistent-map IDs, refcounts, aliases and complete
    // raw map prefixes are independent native observations, not Rust output.
    assert_eq!(contents, expected);
    contents
}
fn expected_call(native: &Value, nonce: u64, height: u64) -> Call {
    let receipt = &native["contract_receipts"][0];
    let id: [u8; 32] = bytes(&receipt["call_id"]).try_into().unwrap();
    let mut call = Call::deserialize(id, &bytes(&receipt["encoded"])).unwrap();
    assert!(call.call_target.is_none());
    // Explicit rebase only: original gas, return type/value, log, gas price
    // and encoding remain compared exactly. Absolute native roots cannot be.
    call.caller = Id::new(IdTag::Account, payer().public_key().0);
    call.contract = target();
    call.nonce = nonce.into();
    call.height = height.into();
    call.id = call_id(call.caller.value, &call.nonce, target()).0;
    call
}

#[derive(Debug)]
struct Recorded {
    status: repo::Status,
    block: Vec<u8>,
    record: repo::Record,
    change: repo::Change,
    transaction: Option<Arc<SignedTransaction<Transaction>>>,
    native: Option<usize>,
    call: Option<Call>,
    nonce: u64,
    charged: Unsigned,
}
fn verify_record(db: &ae_storage::Database, fixture: &Value, saved: &Recorded) {
    let view = db.view().unwrap();
    let hash = saved.status.tip.unwrap();
    let block = view.require_block(hash).unwrap();
    assert_eq!(block.encode().unwrap(), saved.block);
    assert_eq!(view.require_record(hash).unwrap(), saved.record);
    assert!(view.is_canonical(hash).unwrap());
    assert_eq!(
        view.event(saved.status.revision).unwrap().as_ref(),
        Some(&saved.change)
    );
    if let Block::Key(key) = &block {
        assert_eq!(view.canonical_key(key.common.height).unwrap(), Some(hash));
    }
    let trees = view.trees(hash, Default::default()).unwrap();
    assert_eq!(repo::Roots::of(&trees), saved.record.roots);
    assert_eq!(trees.roots().hash().0, block.header().common().state_hash);
    let account = trees
        .accounts
        .lookup(payer().public_key())
        .unwrap()
        .unwrap();
    assert_eq!(account.nonce(), &saved.nonce.into());
    assert_eq!(
        account.balance(),
        &Unsigned::from(INITIAL).checked_sub(&saved.charged).unwrap()
    );
    if let Some(native) = saved.native {
        contract_store(&trees, &fixture["rows"][native]);
    }
    if let Some(tx) = &saved.transaction {
        assert_eq!(view.location(tx.hash()).unwrap(), Some(hash));
        assert_eq!(
            view.transaction(tx.hash()).unwrap().as_ref(),
            Some(tx.as_ref())
        );
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            Location::Block(hash)
        );
        assert!(
            !db.pool_view()
                .unwrap()
                .members(32)
                .unwrap()
                .contains(&tx.hash())
        );
        let call = saved.call.as_ref().unwrap();
        let actual_call = trees.calls.lookup(&target(), call.id).unwrap().unwrap();
        assert_eq!(&actual_call, call);
        let encoded = call.serialize().unwrap();
        assert_eq!(actual_call.serialize().unwrap(), encoded);
        let key = Nibbles::from_bytes(&[target().as_slice(), call.id.as_slice()].concat());
        assert_eq!(
            trees.calls.tree().get(&key).unwrap(),
            Some(ae_trie::Value::Bytes(encoded))
        );
    } else {
        assert!(
            trees.calls.tree().root_hash().is_none(),
            "key transformation prunes current calls"
        );
    }
}
async fn block(
    handle: &node::Handle,
    db: &ae_storage::Database,
    kind: Kind,
    transaction: Option<Hash256>,
) -> (repo::Status, Block, repo::Change) {
    let before = db.view().unwrap().status();
    let events = db.events();
    let cursor = events.cursor();
    let receipt = within(
        handle
            .commands()
            .unwrap()
            .client
            .submit(Command::Blocks { count: 1, kind })
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert!(
        receipt.result.as_ref().unwrap().command.result.is_ok(),
        "{receipt:?}"
    );
    let view = db.view().unwrap();
    let after = view.status();
    assert_eq!(after.revision, before.revision + 1);
    let hash = after.tip.unwrap();
    let actual = view.require_block(hash).unwrap();
    assert_eq!(actual.header().common().version, 6);
    assert_eq!(
        actual.header().common().previous_hash,
        before.tip.unwrap().0
    );
    let change = view.event(after.revision).unwrap().unwrap();
    assert_eq!(change.old_tip, before.tip);
    assert_eq!(change.new_tip, hash);
    assert_eq!(change.inserted, Some(hash));
    assert_eq!(
        change.confirm,
        transaction.map(|tx| vec![(tx, hash)]).unwrap_or_default()
    );
    assert!(change.detached.is_empty() && change.requeue.is_empty());
    let batch = events.after(&cursor, 16).unwrap();
    assert_eq!(batch.records.len(), 1);
    let payload = &batch.records[0];
    assert_eq!(payload.change(), &change);
    assert_eq!(payload.context().block.unwrap().hash, hash);
    let effects: Vec<_> = payload.effects().collect();
    // Original on-demand commands insert keys through add_synced_block and
    // micros through post_block, despite being requested by a local caller.
    match &actual {
        Block::Key(_) => {
            assert_eq!(payload.context().origin, publication::Origin::Synced);
            assert!(payload.body().is_none());
            assert!(
                matches!(effects.as_slice(), [publication::Effect::TopChanged(b)] if b.hash == hash)
            );
        }
        Block::Micro(_) => {
            assert_eq!(payload.context().origin, publication::Origin::Received);
            assert!(payload.body().is_some());
            let tail = &effects[effects.len().checked_sub(2).unwrap()..];
            assert!(
                matches!(tail, [publication::Effect::TopChanged(a), publication::Effect::BlockToPublish { block: b, origin: publication::Propagation::Received }] if a.hash == hash && b.hash == hash)
            );
        }
    }
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, publication::Effect::BlockCreated(_)))
            .count(),
        0
    );
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, publication::Effect::TopChanged(_)))
            .count(),
        1
    );
    assert!(events.after(&batch.cursor, 16).unwrap().records.is_empty());
    (after, actual, change)
}
fn record(
    db: &ae_storage::Database,
    status: repo::Status,
    actual: &Block,
    change: repo::Change,
) -> Recorded {
    Recorded {
        status,
        block: actual.encode().unwrap(),
        record: db
            .view()
            .unwrap()
            .require_record(status.tip.unwrap())
            .unwrap(),
        change,
        transaction: None,
        native: None,
        call: None,
        nonce: 0,
        charged: 0.into(),
    }
}

#[tokio::test]
async fn ceres_shared_map_lifecycle_publishes_settles_and_resumes_after_joined_reopens() {
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(NATIVE.as_bytes()).0),
        "6c81c50b3446c0e328b3c657f5bc9189be45913dad944a266de3b80081a8f45c"
    );
    let fixture: Value = serde_json::from_str(NATIVE).unwrap();
    assert_eq!(
        fixture["reference_commit"],
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 7);
    assert_eq!(fixture["rows"][2]["action_result"]["alias_count_two"], true);
    assert_eq!(fixture["rows"][3]["action_result"]["copy_on_write"], true);
    let lab = Lab::new();
    let mut history = Vec::<Recorded>::new();
    let mut charged = Unsigned::from(0u64);
    let mut old_events = None::<(ae_storage::events::Reader, ae_storage::events::Cursor)>;
    let mut identity = None;
    // Signing keys are fresh on owner restart. After the complete first
    // generation, the reopened owner creates a real new key before getState.
    for (phase, indices) in [(0, 1..=5), (1, 6..=6)] {
        let prepared = prepared(&lab, &fixture);
        let db = prepared.configured().chain().database().clone();
        let weak = Arc::downgrade(&db);
        let network = prepared.configured().chain().settings().profile().clone();
        let current_identity = prepared.configured().chain().identity().clone();
        if let Some(expected) = &identity {
            assert_eq!(expected, &current_identity);
        } else {
            identity = Some(current_identity);
        }
        if let Some(last) = history.last() {
            assert_eq!(db.view().unwrap().status(), last.status);
            assert_eq!(
                db.events().info().records,
                0,
                "transient publication payloads are not replayed"
            );
        }
        if let Some((events, cursor)) = &old_events {
            assert!(events.info().closed);
            assert!(matches!(
                db.events().after(cursor, 1),
                Err(ae_storage::events::Error::WrongSource)
            ));
        }
        for saved in &history {
            verify_record(&db, &fixture, saved);
        }
        let running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        let outcome = AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(90), async {
                ready(&mut handle).await;
                assert!(handle.connections().is_none(), "offline application");
                let (status, actual, change) = block(&handle, &db, Kind::Key, None).await;
                let mut opening = record(&db, status, &actual, change);
                if phase == 1 {
                    opening.native = Some(5);
                    opening.nonce = 5;
                    opening.charged = charged.clone();
                    let prior = Block::decode(&history.last().unwrap().block, Default::default()).unwrap();
                    let (Block::Key(old), Block::Key(new)) = (prior, &actual) else { panic!("real old/new generation keys"); };
                    assert_ne!(old.miner, new.miner, "fresh signing owner does not pretend to own the old key");
                    assert_eq!(opening.record.fees, 0.into(), "empty preceding generation");
                }
                verify_record(&db, &fixture, &opening);
                history.push(opening);
                let mut previous = None;
                let pool = handle.pow().unwrap().workers().unwrap().bindings().admission.current().unwrap().client;
                for index in indices {
                    let native = index.min(5);
                    let tx = transaction(&fixture, native, index as u64, &network);
                    let tx_hash = tx.hash();
                    let receipt = within(pool.push(tx.clone(), ae_mempool::pool::Event::Created, false).unwrap()).await.unwrap();
                    assert!(matches!(receipt.outcome, PushOutcome::Accepted { hash, inserted:true, event:ae_mempool::pool::Event::Created } if hash == tx_hash));
                    assert_eq!(db.pool_view().unwrap().location(tx_hash).unwrap(), Location::Pool);
                    assert!(db.pool_view().unwrap().members(32).unwrap().contains(&tx_hash));
                    assert_eq!(db.view().unwrap().location(tx_hash).unwrap(), None);
                    let (status, actual, change) = block(&handle, &db, Kind::Micro, Some(tx_hash)).await;
                    let Block::Micro(micro) = &actual else { panic!("actual micro"); };
                    assert_eq!(micro.transactions, [tx.as_ref().clone()]);
                    let call = expected_call(&fixture["rows"][native], index as u64, micro.header.common.height);
                    let TransactionLeaf::Contract(contract) = tx.transaction().leaf() else { panic!("contract"); };
                    let debit = contract.fee().add(&call.gas_used.mul_u64(contract.gas_price().to_u64().unwrap()));
                    charged = charged.add(&debit);
                    let mut observed = record(&db, status, &actual, change);
                    observed.transaction = Some(tx);
                    observed.native = Some(native);
                    observed.call = Some(call);
                    observed.nonce = index as u64;
                    observed.charged = charged.clone();
                    assert_eq!(observed.record.fees, if index == 6 { number(&fixture["call_fee"]) } else { number(&fixture["rows"][native]["fees"]) });
                    verify_record(&db, &fixture, &observed);
                    history.push(observed);
                    if index == 2 { previous = Some(db.view().unwrap()); }
                    within(async {
                        while !pool.peek(32, None, None).unwrap().await.unwrap().is_empty() {
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    }).await;
                }
                if let Some(previous) = previous {
                    let alias_tip = previous.status().tip.unwrap();
                    assert_eq!(alias_tip, history[2].status.tip.unwrap());
                    contract_store(&previous.trees(alias_tip, Default::default()).unwrap(), &fixture["rows"][2]);
                    assert!(previous.block(history.last().unwrap().status.tip.unwrap()).unwrap().is_none());
                }
                if phase == 0 {
                    let before = db.view().unwrap();
                    let top = before.status().tip.unwrap();
                    let original_store = contract_store(&before.trees(top, Default::default()).unwrap(), &fixture["rows"][5]);
                    let (status, actual, change) = block(&handle, &db, Kind::Key, None).await;
                    let mut closing = record(&db, status, &actual, change);
                    closing.native = Some(5);
                    closing.nonce = 5;
                    closing.charged = charged.clone();
                    assert_eq!(closing.record.fees, number(&fixture["rows"][6]["fees"]));
                    assert_eq!(closing.record.fees, charged, "all zero-amount calls: fee plus actual gas");
                    verify_record(&db, &fixture, &closing);
                    assert_eq!(contract_store(&db.view().unwrap().trees(status.tip.unwrap(), Default::default()).unwrap(), &fixture["rows"][5]), original_store);
                    history.push(closing);
                }
                for saved in &history { verify_record(&db, &fixture, saved); }
                assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
            }).await.expect("bounded complete contract phase");
        }).catch_unwind().await;
        // Every assertion/timeout inside a live phase joins the real owner
        // before rethrowing; no successful acknowledgement is synthesized.
        let exit = within(running.shutdown()).await.unwrap();
        let terminal = exit.status();
        let events = db.events();
        let cursor = events.cursor();
        drop((handle, exit, db));
        assert!(
            terminal.joined && terminal.failure.is_none(),
            "{terminal:?}"
        );
        assert!(
            weak.upgrade().is_none(),
            "all database owners released before reopen"
        );
        assert!(events.info().closed);
        old_events = Some((events, cursor));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }
    assert_eq!(history.len(), 9, "three keys and six actual signed micros");
    // Final unlaunched reopen rechecks every canonical record, durable Change,
    // historical call and pool location after the final post-restart call.
    let final_open = prepared(&lab, &fixture);
    let db = final_open.configured().chain().database();
    assert_eq!(db.view().unwrap().status(), history.last().unwrap().status);
    assert_eq!(db.events().info().records, 0);
    for saved in &history {
        verify_record(db, &fixture, saved);
    }
    assert!(db.pool_view().unwrap().members(32).unwrap().is_empty());
}
