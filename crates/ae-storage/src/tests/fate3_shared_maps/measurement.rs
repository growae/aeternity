// Bounded caller-allowance observation, not physical work or a quota policy.
// Reuses the exact native fixture and candidate-state helpers in the parent.
use super::*;
use ae_execution::{
    contracts,
    contracts::fate::resources::{ResourceUsage, Stage, TerminalKind},
};
use ae_tx::{ContractTransaction, SignedTransaction};
use ae_vm_fate::{Limits, machine::resources::Allowance};
use serde_json::json;

const STAGES: [Stage; 8] = [
    Stage::Entry,
    Stage::PreparedVmEntry,
    Stage::RunStart,
    Stage::SetupComplete,
    Stage::BeforeFinalize,
    Stage::VmTerminal,
    Stage::ReturnEncoded,
    Stage::TreesProjected,
];

#[derive(Default)]
struct Output {
    rows: usize,
    bytes: usize,
    executions: usize,
    successors: usize,
}
impl Output {
    fn execution(&mut self) {
        self.executions += 1;
        assert!(self.executions <= 60);
    }
    fn emit(&mut self, record: J) {
        let line = format!(
            "FATE_RESOURCE_MEASUREMENT {}",
            serde_json::to_string(&record).unwrap()
        );
        let bytes = line.len() + 1;
        assert!(bytes <= 4096);
        self.rows += 1;
        self.bytes += bytes;
        assert!(self.rows <= 20 && self.bytes <= 81920);
        println!("{line}");
    }
}
struct Run<'a> {
    profile: &'a J,
    ordinal: usize,
    nodes: usize,
    index: usize,
    output: &'a mut Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalKind {
    Detailed,
    Limit,
    VmLimit,
    HostLimit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Refusal {
    kind: RefusalKind,
    detail: Option<fate::ResourceFailure>,
}
fn refusal(error: &contracts::Error) -> Refusal {
    let (kind, detail) = match error {
        contracts::Error::FateResourceLimit(detail) => (RefusalKind::Detailed, Some(**detail)),
        contracts::Error::ResourceLimit => (RefusalKind::Limit, None),
        contracts::Error::Vm(machine::Error::Data(ae_vm_fate::Error::ResourceLimit)) => {
            (RefusalKind::VmLimit, None)
        }
        contracts::Error::Host(machine::program::remote::HostFailure::ResourceLimit) => {
            (RefusalKind::HostLimit, None)
        }
        _ => panic!("unexpected non-budget contract failure; no measurement accepted"),
    };
    Refusal { kind, detail }
}
fn allowance(value: Allowance) -> J {
    json!([value.depth, value.nodes, value.bytes])
}
fn detail(value: Option<Refusal>) -> J {
    let Some(value) = value else {
        return J::Null;
    };
    let Some(value_detail) = value.detail else {
        return json!({"kind": match value.kind { RefusalKind::Limit => "ResourceLimit", RefusalKind::VmLimit => "VmDataResourceLimit", RefusalKind::HostLimit => "HostResourceLimit", RefusalKind::Detailed => unreachable!() }});
    };
    assert_eq!(value.kind, RefusalKind::Detailed);
    let value = value_detail;
    let checkpoint = value.checkpoint;
    json!({"kind":"FateResourceLimit", "run_start": allowance(value.allowance_at_run_start),
        "max_advances":value.maximum_advances,"attempts":value.attempted_advances,
        "site":format!("{:?}",checkpoint.site),"phase":format!("{:?}",checkpoint.phase),
        "contract":hex::encode(checkpoint.location.contract),
        "function":checkpoint.location.function.map(hex::encode),"block":checkpoint.location.block,
        "instruction":checkpoint.location.instruction,"opcode":checkpoint.location.opcode.map(|x|x as u8),
        "before":allowance(checkpoint.allowance),"charged_before":value.charged_before_checkpoint,
        "local_walk":checkpoint.value_walk.map(|walk|json!({"dimension":format!("{:?}",walk.dimension),
            "visited_nodes":walk.visited_nodes,"attempted_or_prior_bytes":walk.attempted_bytes,"depth":walk.depth}))})
}
impl Run<'_> {
    fn record(
        &self,
        predecessor: Hash256,
        tx: Hash256,
        state: Hash256,
        usage: ResourceUsage,
        stopped: Option<Refusal>,
        receipt: Option<&contracts::Receipt>,
    ) -> J {
        assert!((1..=5).contains(&self.index));
        json!({"schema":"fate-shared-map-caller-allowance-v1", "fixture_blake2b":DIGEST,
            "profile":self.ordinal, "profile_digest":hex::encode(blake2b_256(&serde_json::to_vec(self.profile).unwrap()).0),
            "budget":[256,self.nodes,64*1024*1024,1_000_000],"row":self.index,
            "action":(["create","copy_alias","write_alias","drop_original","get_state"][self.index-1]),
            "transaction":hex::encode(tx.0),"predecessor":hex::encode(predecessor.0),"state":hex::encode(state.0),
            "outcome":if stopped.is_some(){"operational_refusal"}else{"success"},
            "settled":usage.settled,"attempts":usage.attempted_advances,
            "terminal":usage.vm_terminal.map(|v|match v {TerminalKind::Returned=>"Returned",TerminalKind::Abort=>"Abort",TerminalKind::Revert=>"Revert",TerminalKind::Exception=>"Exception",TerminalKind::Break=>"Break"}),
            "stages":STAGES.map(|stage|json!({"stage":format!("{stage:?}"),"remaining":usage.remaining_at(stage).map(allowance),"charged":usage.charged_at(stage).map(|v|[v.nodes,v.bytes])})),
            "segments":([(Stage::Entry,Stage::PreparedVmEntry),(Stage::RunStart,Stage::SetupComplete),(Stage::SetupComplete,Stage::VmTerminal),(Stage::BeforeFinalize,Stage::VmTerminal),(Stage::ReturnEncoded,Stage::TreesProjected)].map(|(a,b)|json!([format!("{a:?}"),format!("{b:?}"),usage.charged_between(a,b).map(|v|[v.nodes,v.bytes])]))),
            "failure":detail(stopped),"old_api_equal":true,"ledger_projection_equal":true,"all_raw_trees_equal":true,
            "call_digest":receipt.map(|r|hex::encode(blake2b_256(&r.call.serialize().unwrap()).0)),
            "gas":receipt.map(|r|integer(&r.gas).to_string())})
    }
}
fn same_trees<L: NodeReader, R: NodeReader>(left: &Trees<L, L>, right: &Trees<R, R>) {
    assert_eq!(Roots::of(left), Roots::of(right));
    for ((name, left), (other, right)) in collections(left).into_iter().zip(collections(right)) {
        assert_eq!(name, other);
        assert_eq!(entries(left), entries(right), "{name}");
    }
}
fn same_receipt(left: &contracts::Receipt, right: &contracts::Receipt) {
    assert_eq!(left.transaction_hash, right.transaction_hash);
    assert_eq!(left.call.id, right.call.id);
    assert_eq!(
        left.call.serialize().unwrap(),
        right.call.serialize().unwrap()
    );
    assert_eq!(left.gas, right.gas);
    assert_eq!(left.events, right.events);
}
// Exact FATE subset of execution::with_block_environment(_difficulty).
// Only fixed unwrapped VM8 transactions are selected; primary pow_micro still
// binds both engines itself. origin/fee/gas_price are set by contract execution.
fn with_header_environment<R>(
    config: &transactions::Config<'_>,
    micro: &ae_chain::block::MicroBlock,
    parent: &Parent<'_>,
    settings: &execution::Rules,
    f: impl FnOnce(&ae_execution::Context, &fate::Config<'_, Otp26>) -> R,
) -> R {
    assert_eq!(config.consensus, ae_protocol::ConsensusType::Pow);
    assert!(config.control.is_none() && config.name_claim_bid_timeout.is_none());
    let base = config.fate.unwrap();
    assert!(base.control.is_none());
    let key = parent.headers.previous_key;
    assert_eq!(
        micro.header.common.previous_key_hash,
        Header::Key(key.clone()).hash().unwrap().0
    );
    let context = ae_execution::Context::transaction(
        micro.header.common.height,
        ae_protocol::Protocol::try_from(key.common.version).unwrap(),
    );
    assert!(context.payer.is_none() && context.ga_authenticated.is_empty());
    let gas_limit = config
        .network
        .fixed_block_gas_limit()
        .map_or_else(|| settings.configured_gas_limit.clone(), BigInt::from);
    let mut vm = base.context.clone();
    vm.in_auth = false;
    vm.on_chain = true;
    vm.reserved_gas = 0.into();
    let mut environment = base.environment.clone();
    environment.auth_tx_hash = None;
    environment.beneficiary = key.beneficiary;
    environment.timestamp = micro.header.time.into();
    environment.difficulty = integer(&Target(key.target).difficulty().unwrap());
    environment.block_gas_limit = gas_limit;
    environment.network_id = config.network.network_id().to_vec();
    environment.consensus = machine::program::remote::context::Consensus::Pow;
    environment.key_hash = micro.header.common.previous_key_hash;
    let vm = fate::Config {
        control: base.control.clone(),
        context: &vm,
        order: base.order,
        overrides: base.overrides,
        environment: &environment,
        history: base.history.clone(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: base.diagnostic_profile,
    };
    f(&context, &vm)
}

fn measured_transition(
    db: &Database,
    previous: &J,
    row: &J,
    reward_history: &rewards::History,
    vm_history: Arc<chain_history::Snapshot>,
    run: &mut Run<'_>,
) -> Option<repo::Record> {
    let view = db.view().unwrap();
    let old = read_record(db, hash(&previous["hash"]));
    let overlay = Overlay::new(
        view.source().clone(),
        OverlayLimits {
            nodes: 10_000,
            bytes: 16 * 1024 * 1024,
        },
    );
    let mut trees = old.roots.load(overlay).unwrap();
    verify(&trees, previous);
    let previous_header = block(previous).header();
    let previous_key = match &previous_header {
        Header::Key(key) => key.clone(),
        Header::Micro(micro) => reward_history[&Hash256(micro.common.previous_key_hash)]
            .header
            .clone(),
    };
    let mut recent: Vec<_> = reward_history
        .values()
        .map(|record| record.header.clone())
        .collect();
    recent.sort_by_key(|key| key.common.height);
    let parent = Parent {
        headers: ae_consensus::headers::Context {
            previous: &previous_header,
            previous_key: &previous_key,
            recent_keys: &recent,
        },
        previous_generation: PreviousGeneration::Unavailable,
        fees: if matches!(previous_header, Header::Key(_)) {
            0.into()
        } else {
            integer(&old.fees)
        },
        reported_fraud: false,
    };
    let current = block(row);
    let settings = rules();
    assert_eq!(settings.reward_delay, 180);
    check_history(&vm_history, &previous_key);
    let mut measurement = None;
    let fees = configured(run.profile, vm_history, |base| {
        let config = &transactions::Config {
            fate_limits: Limits {
                max_depth: 256,
                max_nodes: run.nodes,
                max_bytes: 64 * 1024 * 1024,
            },
            maximum_fate_steps: 1_000_000,
            ..*base
        };
        match &current {
            Block::Key(header) => {
                // The same production candidate-state path as original native
                // apply_node_transactions; this intentionally does not admit PoW.
                let prepared =
                    key::prepare(&trees, header, &parent, reward_history, config, &settings)
                        .unwrap();
                let gas = key::gas_fees(&trees.calls, settings.max_calls).unwrap();
                assert_eq!(integer(prepared.fees()), &parent.fees + integer(&gas));
                let next = prepared.trees();
                assert!(entries(next.calls.tree()).is_empty());
                assert_eq!(
                    entries(next.contracts.tree()),
                    entries(trees.contracts.tree())
                );
                let award = prepared.reward().unwrap();
                for (key, amount) in &award.beneficiaries {
                    let balance = trees
                        .accounts
                        .lookup(*key)
                        .unwrap()
                        .map_or(0.into(), |account| account.balance().clone());
                    let actual = next
                        .accounts
                        .lookup(*key)
                        .unwrap()
                        .map_or(0.into(), |account| account.balance().clone());
                    assert_eq!(actual, balance.add(amount));
                }
                let fees = prepared.fees().clone();
                trees = prepared.into_trees();
                Some(fees)
            }
            Block::Micro(micro) => {
                let contract = hash(&row["shared_observation"]["contract"]).0;
                let old_contract_leaves = entries(trees.contracts.tree());
                let old_contract = trees
                    .contracts
                    .lookup_with_code(contract, Default::default())
                    .unwrap()
                    .map(|(loaded, code)| (code, loaded.store.unwrap().contents().unwrap()));
                let mut charged: BTreeMap<AccountPublicKey, (Unsigned, BigInt)> = BTreeMap::new();
                for (transaction, expected) in micro
                    .transactions
                    .iter()
                    .zip(row["contract_receipts"].as_array().unwrap())
                {
                    let TransactionLeaf::Contract(tx) = transaction.transaction().leaf() else {
                        panic!("contract transaction")
                    };
                    let (count, cost) = charged.entry(tx.signer()).or_insert((0.into(), 0.into()));
                    *count = count.add(&1.into());
                    *cost += integer(tx.fee())
                        + integer(tx.gas_price())
                            * integer(&number(&expected["public"]["gas_used"]));
                }
                let old_accounts: BTreeMap<_, _> = charged
                    .keys()
                    .map(|key| (*key, trees.accounts.lookup(*key).unwrap().unwrap()))
                    .collect();
                assert_eq!(micro.transactions.len(), 1);
                let wire = &micro.transactions[0];
                assert!(wire.transaction().layers().is_empty());
                let TransactionLeaf::Contract(tx) = wire.transaction().leaf() else {
                    panic!("contract");
                };
                let signed = SignedTransaction::<ContractTransaction>::new(
                    tx.clone(),
                    wire.signatures().to_vec(),
                );
                assert_eq!(signed.encode(), wire.encode());
                assert_eq!(signed.hash(), wire.hash());
                let predecessor = trees.roots().hash();
                let mut ordinary_trees = trees.clone();
                let mut observed_trees = trees.clone();
                let (ordinary, observed) = with_header_environment(
                    config,
                    micro,
                    &parent,
                    &settings.admission,
                    |context, vm| {
                        run.output.execution();
                        let ordinary = match tx.operation() {
                            ContractOperation::Create { .. } => contracts::execute_signed_create(
                                &signed,
                                &mut ordinary_trees,
                                config.network,
                                context,
                                vm,
                                config.fate_limits,
                                config.maximum_fate_steps,
                            ),
                            ContractOperation::Call { .. } => contracts::execute_signed_call(
                                &signed,
                                &mut ordinary_trees,
                                config.network,
                                context,
                                vm,
                                config.fate_limits,
                                config.maximum_fate_steps,
                            ),
                        };
                        run.output.execution();
                        let observed = match tx.operation() {
                            ContractOperation::Create { .. } => {
                                contracts::execute_signed_create_observed(
                                    &signed,
                                    &mut observed_trees,
                                    config.network,
                                    context,
                                    vm,
                                    config.fate_limits,
                                    config.maximum_fate_steps,
                                )
                            }
                            ContractOperation::Call { .. } => {
                                contracts::execute_signed_call_observed(
                                    &signed,
                                    &mut observed_trees,
                                    config.network,
                                    context,
                                    vm,
                                    config.fate_limits,
                                    config.maximum_fate_steps,
                                )
                            }
                        };
                        (ordinary, observed)
                    },
                );
                run.output.execution();
                let primary =
                    execution::pow_micro(micro, &mut trees, &parent, config, &settings.admission);
                let result = match (ordinary, observed.result, primary) {
                    (Ok(ordinary), Ok(observed_receipt), Ok(primary)) => {
                        same_receipt(&ordinary, &observed_receipt);
                        assert_eq!(observed_receipt.transaction_hash, Some(wire.hash()));
                        assert_eq!(observed_receipt.call.return_type, ReturnType::Ok);
                        same_trees(&ordinary_trees, &observed_trees);
                        same_trees(&trees, &observed_trees);
                        let stored = trees
                            .calls
                            .lookup(&observed_receipt.call.contract, observed_receipt.call.id)
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            stored.serialize().unwrap(),
                            observed_receipt.call.serialize().unwrap()
                        );
                        let protocol =
                            ae_protocol::Protocol::try_from(previous_key.common.version).unwrap();
                        let gas = transactions::accounting::used_gas(
                            wire.transaction().view(),
                            &micro.header.common.height.into(),
                            protocol,
                            &trees,
                        )
                        .unwrap();
                        assert_eq!(gas, integer(&observed_receipt.gas));
                        let fee =
                            transactions::accounting::deep_fee(wire.transaction().view(), &trees)
                                .unwrap();
                        assert_eq!(primary.fees(), &(&parent.fees + fee));
                        let events: Vec<_> = observed_receipt
                            .events
                            .iter()
                            .rev()
                            .cloned()
                            .map(|value| transactions::batch::Event {
                                transaction_hash: wire.hash(),
                                transaction_type: wire.transaction().view().kind(),
                                value: transactions::Event::Contract(value),
                            })
                            .collect();
                        assert_eq!(primary.events(), events);
                        assert!(observed.usage.settled);
                        assert_eq!(observed.usage.vm_terminal, Some(TerminalKind::Returned));
                        assert_eq!(observed.usage.initial, Allowance::from(config.fate_limits));
                        assert_eq!(observed.usage.maximum_advances, 1_000_000);
                        assert!(observed.usage.attempted_advances <= 1_000_000);
                        assert!(observed.usage.charged_at(Stage::TreesProjected).is_some());
                        for stage in STAGES {
                            assert!(observed.usage.remaining_at(stage).is_some());
                        }
                        measurement = Some(run.record(
                            predecessor,
                            wire.hash(),
                            trees.roots().hash(),
                            observed.usage,
                            None,
                            Some(&observed_receipt),
                        ));
                        primary
                    }
                    (Err(ordinary), Err(observed_error), Err(primary)) => {
                        let stopped = refusal(&ordinary);
                        assert_eq!(stopped, refusal(&observed_error));
                        assert!(primary.is_operational());
                        let execution::Error::Transactions(batch) = primary else {
                            panic!("non-transaction refusal");
                        };
                        assert_eq!(batch.index, 0);
                        let transactions::batch::Failure::Transaction(transaction) = &batch.failure
                        else {
                            panic!("non-transaction refusal");
                        };
                        let transactions::Error::Contract(error) = transaction.as_ref() else {
                            panic!("non-contract refusal");
                        };
                        assert_eq!(stopped, refusal(error));
                        assert!(!observed.usage.settled);
                        assert_eq!(observed.usage.initial, Allowance::from(config.fate_limits));
                        assert_eq!(observed.usage.maximum_advances, 1_000_000);
                        let before = old.roots.load(view.source().clone()).unwrap();
                        same_trees(&before, &ordinary_trees);
                        same_trees(&before, &observed_trees);
                        same_trees(&before, &trees);
                        verify(&before, previous);
                        receipts(&before, previous);
                        let record = run.record(
                            predecessor,
                            wire.hash(),
                            trees.roots().hash(),
                            observed.usage,
                            Some(stopped),
                            None,
                        );
                        run.output.emit(record);
                        return None;
                    }
                    _ => panic!(
                        "observed, ordinary and primary outcomes differ; no measurement accepted"
                    ),
                };
                assert!(!result.reported_fraud());
                assert_eq!(result.hash(), current.hash().unwrap());
                assert_eq!(result.fees(), &integer(&number(&row["fees"])));
                assert_ne!(result.fees().sign(), Sign::Minus);
                let (loaded, code) = trees
                    .contracts
                    .lookup_with_code(contract, Default::default())
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    (loaded.contract.version.vm, loaded.contract.version.abi),
                    (8, 3)
                );
                let new_store = loaded.store.unwrap().contents().unwrap();
                assert_eq!(micro.transactions.len(), 1);
                if let Some((old_code, old_store)) = old_contract {
                    assert_eq!(code, old_code);
                    let prefix_rows = |store: &BTreeMap<Vec<u8>, Vec<u8>>, prefix: &[u8]| {
                        store
                            .iter()
                            .filter(|(key, _)| key.starts_with(prefix))
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect::<Vec<_>>()
                    };
                    let before = &previous["shared_observation"];
                    let after = &row["shared_observation"];
                    // Existing unrelated branches retain their exact raw entries.
                    for x in [4, 5] {
                        let old = child_for(before, x);
                        assert_eq!(child_for(after, x), old);
                        let prefix = bytes(&old["prefix"]);
                        assert_eq!(
                            prefix_rows(&new_store, &prefix),
                            prefix_rows(&old_store, &prefix)
                        );
                    }
                    let action = &row["action_result"];
                    if action["alias_count_two"] == true {
                        let shared = &action["shared_child"];
                        assert_eq!(shared, child_for(after, 1));
                        assert_eq!(shared, child_for(after, 2));
                        assert_eq!(child_for(before, 2)["logical_id"], shared["logical_id"]);
                        assert_eq!(child_for(before, 2)["refcount"], 1);
                        assert_eq!(shared["refcount"], 2);
                        let prefix = bytes(&shared["prefix"]);
                        assert_eq!(
                            prefix_rows(&new_store, &prefix),
                            prefix_rows(&old_store, &prefix)
                        );
                    }
                    if action["copy_on_write"] == true {
                        let original = &action["original_child"];
                        let new = &action["new_child"];
                        assert_eq!(child_for(before, 1), child_for(before, 2));
                        assert_eq!(child_for(before, 1)["refcount"], 2);
                        assert_eq!(original, child_for(after, 2));
                        assert_eq!(new, child_for(after, 1));
                        assert_eq!(original["refcount"], 1);
                        assert_eq!(new["refcount"], 1);
                        assert_ne!(original["logical_id"], new["logical_id"]);
                        assert_ne!(original["raw_id"], new["raw_id"]);
                        let prefix = bytes(&original["prefix"]);
                        assert_eq!(
                            prefix_rows(&new_store, &prefix),
                            prefix_rows(&old_store, &prefix)
                        );
                        let created_prefix = bytes(&new["prefix"]);
                        assert!(!old_store.keys().any(|key| key.starts_with(&created_prefix)));
                        assert!(new_store.keys().any(|key| key.starts_with(&created_prefix)));
                    }
                    if !action["deleted_child"].is_null() {
                        let removed = &action["deleted_child"];
                        assert_eq!(removed, child_for(before, 2));
                        assert_eq!(removed["refcount"], 1);
                        let prefix = bytes(&removed["prefix"]);
                        assert!(old_store.keys().any(|key| key.starts_with(&prefix)));
                        assert!(!new_store.keys().any(|key| key.starts_with(&prefix)));
                        let metadata = ae_vm_fate::encoding::decode(
                            &new_store[&vec![0, 0]],
                            Default::default(),
                        )
                        .unwrap();
                        let FateValue::Map(metadata) = metadata else {
                            panic!("metadata")
                        };
                        assert!(!metadata.contains_key(&FateValue::Integer(integer(&number(
                            &removed["logical_id"]
                        )))));
                        let raw_id = FateValue::Integer(integer(&number(&removed["raw_id"])));
                        assert!(metadata.values().all(
                            |value| matches!(value, FateValue::Tuple(fields) if fields[0] != raw_id)
                        ));
                        let modified = child_for(before, 1);
                        assert_eq!(child_for(after, 1), modified);
                        let prefix = bytes(&modified["prefix"]);
                        assert_eq!(
                            prefix_rows(&new_store, &prefix),
                            prefix_rows(&old_store, &prefix)
                        );
                        assert_eq!(&action["original_x3_now_shared"], child_for(after, 2));
                        assert_eq!(child_for(after, 2), child_for(after, 3));
                        assert_eq!(
                            child_for(after, 3)["logical_id"],
                            child_for(before, 3)["logical_id"]
                        );
                        assert_eq!(child_for(after, 3)["refcount"], 2);
                        let prefix = bytes(&child_for(before, 3)["prefix"]);
                        assert_eq!(
                            prefix_rows(&new_store, &prefix),
                            prefix_rows(&old_store, &prefix)
                        );
                        for key in [
                            "logical_metadata_absent",
                            "raw_marker_and_entries_absent",
                            "modified_sibling_unchanged",
                        ] {
                            assert_eq!(action[key], true);
                        }
                    }
                    if action["entrypoint"] != "getState" {
                        assert_ne!(
                            new_store, old_store,
                            "copy/write/drop changes carried storage"
                        );
                    } else {
                        assert_eq!(
                            new_store, old_store,
                            "getState does not finalize a changed store"
                        );
                        assert_eq!(entries(trees.contracts.tree()), old_contract_leaves);
                        assert_eq!(after, before);
                    }
                } else {
                    assert!(
                        matches!(micro.transactions[0].transaction().leaf(), TransactionLeaf::Contract(tx) if matches!(tx.operation(), ContractOperation::Create { .. }))
                    );
                }
                // Every prior receipt remains in this single generation until the
                // closing key; querying does not erase earlier calls.
                assert_eq!(
                    entries(trees.calls.tree()).len(),
                    entries(old.roots.load(view.source().clone()).unwrap().calls.tree()).len() + 1
                );
                for (caller, (count, cost)) in charged {
                    let before = &old_accounts[&caller];
                    let after = trees.accounts.lookup(caller).unwrap().unwrap();
                    assert_eq!(after.nonce(), &before.nonce().add(&count));
                    assert_eq!(integer(after.balance()) + cost, integer(before.balance()));
                }
                Some(Unsigned::from_field_bytes(&result.fees().to_bytes_be().1).unwrap())
            }
        }
    })?;
    verify(&trees, row);
    receipts(&trees, row);
    let work = match &current {
        Block::Key(key) => old
            .difficulty
            .add(&Target(key.target).difficulty().unwrap()),
        Block::Micro(_) => old.difficulty,
    };
    let record = repo::Record {
        roots: Roots::of(&trees),
        difficulty: work,
        fees,
        fraud: false,
        fork: old.fork,
    };
    assert_eq!(record.fees, number(&row["fees"]));
    assert_eq!(record.difficulty, number(&row["cumulative_work"]));
    let mut nodes = BTreeMap::new();
    for (_, tree) in collections(&trees) {
        add_nodes(&mut nodes, tree.store().pending());
    }
    write(db, current.hash().unwrap(), record.clone(), nodes);
    // This snapshot was opened before execution and kept through the write.
    // Old roots/calls/store remain readable; it is dropped before owner reopen.
    let old_trees = old.roots.load(view.source().clone()).unwrap();
    verify(&old_trees, previous);
    receipts(&old_trees, previous);
    run.output.successors += 1;
    assert!(run.output.successors <= 24);
    if let Some(record) = measurement {
        run.output.emit(record);
    }
    Some(record)
}

#[test]
fn signed_shared_map_resource_measurements_preserve_carried_ledger_at_1m_and_8m() {
    let defaults = Limits::default();
    assert_eq!(
        (defaults.max_depth, defaults.max_nodes, defaults.max_bytes),
        (256, 1_000_000, 64 * 1024 * 1024)
    );
    assert_eq!(hex::encode(blake2b_256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: J = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "erlang-fate3-shared-maps-v1");
    assert_eq!(fixture["scope"]["executed_fate_version"], 3);
    assert_eq!(fixture["scope"]["executed_transactions"], 5);
    assert_eq!(fixture["scope"]["successor_blocks"], 6);
    for field in [
        "mainnet_global_roots",
        "pow_key_admission",
        "genesis_to_anchor_ancestry",
        "hamt_order_discriminating",
        "physical_database_compaction",
    ] {
        assert_eq!(fixture["scope"][field], false);
    }
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    assert!(matches!(block(&rows[0]), Block::Key(_)));
    assert!(matches!(block(&rows[6]), Block::Key(_)));
    for row in &rows[1..6] {
        let Block::Micro(micro) = block(row) else {
            panic!("micro");
        };
        assert_eq!(micro.transactions.len(), 1);
        assert_eq!(micro.header.common.version, 6);
        assert_eq!(micro.header.common.height, ANCHOR);
        assert_eq!(row["contract_receipts"].as_array().unwrap().len(), 1);
    }
    for pair in rows.windows(2) {
        assert_eq!(
            block(&pair[1]).header().common().previous_hash,
            block(&pair[0]).hash().unwrap().0
        );
    }
    let profiles = fixture["profiles"].as_array().unwrap();
    assert_eq!(profiles.len(), 2);
    assert_ne!(profiles[0], profiles[1]);
    let mut output = Output::default();
    let mut directories = std::collections::BTreeSet::new();
    let mut histories = 0;
    for (ordinal, profile) in profiles.iter().enumerate() {
        for nodes in [1_000_000, 8_000_000] {
            let (mut rewards, mut vm) = history(fixture["context"].as_array().unwrap());
            assert_eq!(rewards.len() + rows.len() - 1, 264);
            let identity = Identity::new(
                &NetworkProfile::mainnet(),
                genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
                blake2b_256(&serde_json::to_vec(profile).unwrap()),
            );
            let directory = Temp::new();
            assert!(directories.insert(directory.0.clone()));
            let mut db = Arc::new(Database::open(&directory.0, identity.clone()).unwrap());
            // Only this funded anchor is seeded. No failed history borrows
            // a higher-budget or expected fixture successor.
            seed(&db, &rows[0]);
            verify_stored(&db, &rows[..1]);
            let mut run = Run {
                profile,
                ordinal,
                nodes,
                index: 0,
                output: &mut output,
            };
            let mut committed = 0;
            let mut reopens = 0;
            let mut stopped = false;
            for index in 1..rows.len() {
                run.index = index;
                let result = measured_transition(
                    &db,
                    &rows[index - 1],
                    &rows[index],
                    &rewards,
                    Arc::new(vm.clone()),
                    &mut run,
                );
                let Some(record) = result else {
                    assert!(index <= 5, "closing key is not a measured contract refusal");
                    assert!(
                        db.db
                            .get(marker(hash(&rows[index]["hash"])))
                            .unwrap()
                            .is_none()
                    );
                    verify_stored(&db, &rows[..=committed]);
                    db = reopen(db, &directory, &identity, &rows[..=committed]);
                    reopens += 1;
                    stopped = true;
                    break;
                };
                committed = index;
                if let Block::Key(key) = block(&rows[index]) {
                    let id = Header::Key(key.clone()).hash().unwrap();
                    vm.selected.insert(key.common.height, id.0);
                    vm.headers.insert(
                        id.0,
                        chain_history::HeaderLink {
                            height: key.common.height,
                            previous_key: key.common.previous_key_hash,
                        },
                    );
                    rewards.insert(
                        id,
                        rewards::Record {
                            header: key,
                            fees: Some(record.fees),
                            reported_fraud: Some(false),
                        },
                    );
                }
                if matches!(index, 1 | 2 | 3 | 4 | 6) {
                    db = reopen(db, &directory, &identity, &rows[..=index]);
                    reopens += 1;
                }
            }
            if nodes == 8_000_000 {
                assert!(!stopped, "reviewed8M history must preserve its result");
            }
            if stopped {
                assert!(committed < 5);
                assert_eq!(reopens, committed + 1);
            } else {
                assert_eq!(committed, 6);
                assert_eq!(reopens, 5);
                check_history(&vm, &key_header(&rows[6]));
            }
            verify_stored(&db, &rows[..=committed]);
            for row in fixture["context"].as_array().unwrap().iter().take(257) {
                assert!(db.db.get(marker(hash(&row["hash"]))).unwrap().is_none());
            }
            let weak = Arc::downgrade(&db);
            drop(db);
            assert!(weak.upgrade().is_none());
            // This proposal must close the observed default-budget refusal, not
            // merely report it. Existing refusal/root/reopen checks run first.
            assert!(
                !stopped,
                "owned local frames did not complete profile {ordinal} with {nodes} nodes; stopped after {committed} successors"
            );
            histories += 1;
        }
    }
    assert_eq!(histories, 4);
    assert_eq!(directories.len(), 4);
    assert_eq!(output.executions, 3 * output.rows);
    assert_eq!(
        (output.rows, output.executions, output.successors),
        (20, 60, 24)
    );
    assert!(
        output.rows <= 20
            && output.executions <= 60
            && output.successors <= 24
            && output.bytes <= 81920
    );
}
