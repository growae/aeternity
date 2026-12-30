use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::{
    Context,
    aevm_chain::EventContext,
    contracts::{Event, aevm},
    transactions::{self, batch},
};
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::Trees;
use ae_tx::{SignedTransaction, Transaction, TransactionKind, TransactionLeaf};
use ae_types::{AccountPublicKey, Unsigned};
use serde_json::Value as J;
use std::sync::Arc;

#[path = "support/historical_event.rs"]
mod historical_event;
#[path = "support/historical_state.rs"]
mod historical_state;

fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}

fn key(v: &J) -> [u8; 32] {
    bytes(v).try_into().unwrap()
}

struct RomaCase {
    row: J,
    tx: SignedTransaction<Transaction>,
    network: NetworkProfile,
    context: Context,
    vm: aevm::Config,
    parent: Trees,
    state_hash: [u8; 32],
}

fn creation() -> RomaCase {
    decode_case(include_str!("fixtures/mainnet_roma_create.json"), 22_885)
}

fn signed(encoded: &J) -> SignedTransaction<Transaction> {
    let raw = api::decode_as(ApiType::Transaction, encoded.as_str().unwrap()).unwrap();
    let tx = SignedTransaction::<Transaction>::decode(&raw).unwrap();
    assert_eq!(tx.encode(), raw);
    tx
}

fn roma_vm(
    network: &NetworkProfile,
    key_hash: [u8; 32],
    beneficiary: AccountPublicKey,
    difficulty: u64,
    time: u64,
) -> aevm::Config {
    aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash,
            history: Arc::default(),
            beneficiary,
            difficulty: difficulty.into(),
            timestamp_ms: time.into(),
            block_gas_limit: network.fixed_block_gas_limit().unwrap().into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    }
}

fn decode_case(fixture: &str, height: u64) -> RomaCase {
    let row: J = serde_json::from_str(fixture).unwrap();
    let header =
        |field: &str| Header::decode(&bytes(&row[field]), HeaderMode::ProofOfWork).unwrap();
    let (leader, parent, micro) = (header("leader"), header("parent"), header("micro"));
    assert_eq!(
        api::encode(ApiType::MicroBlockHash, &micro.hash().unwrap().0),
        row["block_hash"]
    );
    assert_eq!(micro.common().previous_hash, parent.hash().unwrap().0);
    let key_hash = leader.hash().unwrap().0;
    let network = NetworkProfile::mainnet();
    let protocol = network.scheduled_protocol_at(height);
    assert_eq!(protocol, Protocol::Roma);
    for h in [&leader, &parent, &micro] {
        assert_eq!(h.common().height, height);
        assert_eq!(h.common().version, protocol as u32);
    }
    let (Header::Key(leader), Header::Micro(micro)) = (leader, micro) else {
        panic!("expected a key block and a microblock");
    };
    assert_eq!(micro.common.previous_key_hash, key_hash);
    match &parent {
        Header::Micro(previous) => assert_eq!(previous.common.previous_key_hash, key_hash),
        Header::Key(_) => assert_eq!(micro.common.previous_hash, key_hash),
    }
    let tx = signed(&row["signed"]);
    assert_eq!(
        ae_trie::transaction_root([tx.encode().as_slice()])
            .unwrap()
            .0,
        micro.transactions_hash
    );
    assert_eq!(api::encode(ApiType::TxHash, &tx.hash().0), row["hash"]);
    let vm = roma_vm(
        &network,
        key_hash,
        AccountPublicKey(leader.beneficiary),
        row["difficulty"].as_u64().unwrap(),
        micro.time,
    );
    let parent = historical_state::open(&row, parent.common().state_hash);
    RomaCase {
        row,
        tx,
        network,
        context: Context::transaction(micro.common.height, protocol),
        vm,
        parent,
        state_hash: micro.common.state_hash,
    }
}

#[test]
fn signed_roma_create_commits_the_initializer_store_and_an_empty_return() {
    check_contract(
        creation(),
        Expected {
            prior_fees: 20_000,
            fee: 2_148_140,
            gas_used: 9_423,
            charged_gas: 578_483,
            store_entries: 10,
            kind: TransactionKind::ContractCreate,
        },
    );
}

#[test]
fn signed_roma_second_creation_matches_the_receipt_store_and_refund() {
    let case = decode_case(
        include_str!("fixtures/mainnet_roma_create_26093.json"),
        26_093,
    );
    check_contract(
        case,
        Expected {
            prior_fees: 20_000,
            fee: 2_177_420,
            gas_used: 9_608,
            charged_gas: 607_948,
            store_entries: 10,
            kind: TransactionKind::ContractCreate,
        },
    );
}

#[test]
fn signed_roma_creation_keeps_fees_from_the_preceding_microblock() {
    let case = decode_case(
        include_str!("fixtures/mainnet_roma_create_26800.json"),
        26_800,
    );
    check_contract(
        case,
        Expected {
            prior_fees: 17_870,
            fee: 2_145_100,
            gas_used: 3_234,
            charged_gas: 569_254,
            store_entries: 2,
            kind: TransactionKind::ContractCreate,
        },
    );
}

#[test]
fn signed_roma_call_extends_the_store_created_at_26093() {
    use ae_state::contracts::{Nonce, contract_id};
    let case = decode_case(
        include_str!("fixtures/mainnet_roma_call_26801.json"),
        26_801,
    );
    let TransactionLeaf::Contract(tx) = case.tx.transaction().leaf() else {
        panic!("expected contract call");
    };
    // This call uses the owner's second deployment, despite a third at 26,800.
    let prior = contract_id(tx.signer(), Nonce::Number(&2.into())).0;
    let store = case
        .parent
        .contracts
        .read_store(prior)
        .unwrap()
        .contents()
        .unwrap();
    assert_eq!(store.len(), 10);
    check_contract(
        case,
        Expected {
            prior_fees: 0,
            fee: 2_033_380,
            gas_used: 7_130,
            charged_gas: 461_430,
            store_entries: 14,
            kind: TransactionKind::ContractCall,
        },
    );
}

#[test]
fn signed_roma_contracts_pay_out_balances_accumulated_across_generations() {
    use ae_state::accounts::Account;

    let fixture: J =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_internal_spends.json")).unwrap();
    let network = NetworkProfile::mainnet();
    // Replay the caller's contiguous nonces with just its opening account.
    // Each deployment supplies its own code and creates its own initial store.
    let caller = AccountPublicKey(key(&fixture["caller"]));
    let account = Account::deserialize(caller, &bytes(&fixture["initial"])).unwrap();
    let mut trees = Trees::from_roots_lazy(
        &Default::default(),
        None,
        None,
        ae_trie::MemoryStore::default(),
    );
    trees.accounts.enter(&account).unwrap();
    let mut height = 0;
    let mut payouts = Vec::new();
    let operations = fixture["operations"].as_array().unwrap();
    assert_eq!(operations.len(), 20);
    for row in operations {
        let number = |name: &str| row[name].as_u64().unwrap();
        let next = number("height");
        if height != next {
            assert!(next > height);
            height = next;
            trees.calls.prune();
        }
        let vm = roma_vm(
            &network,
            key(&row["key_hash"]),
            AccountPublicKey(key(&row["beneficiary"])),
            number("difficulty"),
            number("time"),
        );
        let mut config = transactions::Config::primitives(&network);
        config.aevm = Some(&vm);
        let protocol = network.scheduled_protocol_at(height);
        assert_eq!(protocol, Protocol::Roma);
        let tx = signed(&row["signed"]);
        let applied = batch::apply_micro(
            std::slice::from_ref(&tx),
            &mut trees,
            &Context::transaction(height, protocol),
            &config,
            vm.environment.block_gas_limit.clone(),
            0.into(),
        )
        .unwrap();
        assert_eq!(applied.fees, number("fee").into());
        let [(0, receipt)] = applied.transactions.accepted.as_slice() else {
            panic!("expected one accepted contract transaction at height {height}")
        };
        assert_eq!(receipt.transaction_hash, Some(tx.hash()));
        assert_eq!(receipt.gas, Unsigned::from(number("charged")));
        let call = receipt.call.as_ref().unwrap();
        assert_eq!(call.gas_used, Unsigned::from(number("gas")));
        assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
        assert_eq!(trees.calls.root_hash().unwrap().0, key(&row["calls_root"]));

        for (address, field) in [
            (caller, "caller"),
            (AccountPublicKey(call.contract), "contract"),
        ] {
            let saved = trees.accounts.lookup(address).unwrap().unwrap();
            assert_eq!(saved.serialize().unwrap(), bytes(&row[field]));
        }
        let contract = trees.contracts.record(call.contract).unwrap().unwrap();
        assert_eq!(
            ae_crypto::blake2b_256(&contract.serialize().unwrap()).0,
            key(&row["record_hash"])
        );
        let store = trees
            .contracts
            .read_store(call.contract)
            .unwrap()
            .contents()
            .unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store[&[0][..]], bytes(&row["store_00"]));
        assert_eq!(store[&[1][..]], bytes(&fixture["store_01"]));

        // An internal spend emits a zero Chain.fee before Spend.amount.
        let events: Vec<_> = applied
            .transactions
            .events
            .iter()
            .map(historical_event::event)
            .collect();
        assert_eq!(
            &events,
            row["events"].as_array().unwrap(),
            "height {height}"
        );
        for event in events {
            if event[2] == "Spend.amount" {
                payouts.push(event[5].as_str().unwrap().parse::<u64>().unwrap());
            }
        }
    }
    assert_eq!(payouts, [3, 1, 1, 1, 7, 11, 1_000_000_000_000_000_002]);
}

#[test]
fn signed_roma_oracle_creations_survive_out_of_gas_calls() {
    use ae_state::calls::ReturnType;

    let fixture: J =
        serde_json::from_str(include_str!("fixtures/mainnet_roma_oracles.json")).unwrap();
    assert_eq!(fixture["blocks"].as_array().unwrap().len(), 25);
    let (mut creates, mut errors, mut successes, mut spends) = (0, 0, 0, 0);
    let mixed = replay_roma_blocks(&fixture, |height, row, tx, call, before, trees| {
        if tx.transaction().leaf().kind() == TransactionKind::Spend {
            assert_eq!(height, 27_534);
            assert!(call.is_none());
            spends += 1;
            return;
        }
        let call = call.unwrap();
        check_oracle_call(row, tx, call, before, trees);
        match (tx.transaction().leaf().kind(), call.return_type) {
            (TransactionKind::ContractCreate, ReturnType::Ok) => creates += 1,
            (TransactionKind::ContractCall, ReturnType::Error) => errors += 1,
            (TransactionKind::ContractCall, ReturnType::Ok) => successes += 1,
            other => panic!("unexpected operation {other:?}"),
        }
    });
    assert_eq!(
        (creates, errors, successes, spends, mixed),
        (10, 17, 1, 1, 3)
    );
}

#[test]
fn signed_roma_calls_forward_value_and_keep_the_contract_store_across_blocks() {
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/roma_forwarded_amounts.json")).unwrap();
    assert_eq!(fixture["blocks"].as_array().unwrap().len(), 40);
    let mut paid = Unsigned::from(0);
    let (mut transfers, mut zero, mut creates, mut spends, mut claims) = (0, 0, 0, 0, 0);
    let mixed = replay_roma_blocks(&fixture, |_, row, tx, call, before, trees| {
        let kind = tx.transaction().leaf().kind();
        let Some(call) = call else {
            match kind {
                TransactionKind::NameClaim => claims += 1,
                TransactionKind::Spend => spends += 1,
                other => panic!("missing call for {other:?}"),
            }
            return;
        };
        let TransactionLeaf::Contract(op) = tx.transaction().leaf() else {
            panic!("unexpected contract receipt");
        };
        assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
        assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
        assert_eq!(call.gas_used, Unsigned::from(row["gas"].as_u64().unwrap()));
        assert_eq!(call.gas_price, Unsigned::from(1));
        let address = AccountPublicKey(call.contract);
        let caller = AccountPublicKey(call.caller.value);
        let account = trees.accounts.lookup(address).unwrap().unwrap();
        let owner = trees.accounts.lookup(caller).unwrap().unwrap();
        assert_eq!(owner.serialize().unwrap(), bytes(&row["caller"]));
        assert_eq!(account.serialize().unwrap(), bytes(&row["contract"]));
        let previous = before.accounts.lookup(caller).unwrap().unwrap();
        let mut debit = op.fee().add(&call.gas_used).add(op.amount());
        assert_eq!(owner.nonce(), &previous.nonce().add(&1.into()));
        assert_ne!(before.contracts.root_hash(), trees.contracts.root_hash());
        if kind == TransactionKind::ContractCreate {
            assert_eq!(call.height, Unsigned::from(28_171));
            assert!(before.accounts.lookup(address).unwrap().is_none());
            assert_eq!(account.nonce(), &Unsigned::from(0));
            assert_eq!(account.balance(), op.amount());
            debit = debit.add(&4.into());
            creates += 1;
        } else {
            assert_eq!(kind, TransactionKind::ContractCall);
            let old = before.accounts.lookup(address).unwrap().unwrap();
            if op.amount() == &Unsigned::from(0) {
                assert_eq!(account, old);
                zero += 1;
            } else {
                // The call forwards the entire amount through an internal spend.
                // The contract's account advances its nonce and keeps its balance.
                assert_eq!(account.balance(), old.balance());
                assert_eq!(account.nonce(), &old.nonce().add(&1.into()));
                let recipient = AccountPublicKey(key(&row["receiver"]));
                let prior = before
                    .accounts
                    .lookup(recipient)
                    .unwrap()
                    .map_or_else(|| Unsigned::from(0), |a| a.balance().clone());
                let credited = trees.accounts.lookup(recipient).unwrap().unwrap();
                assert_eq!(credited.balance(), &prior.add(op.amount()));
                assert_eq!(credited.serialize().unwrap(), bytes(&row["paid"]));
                paid = paid.add(op.amount());
                transfers += 1;
            }
        }
        assert_eq!(owner.balance().add(&debit), *previous.balance());
    });
    assert_eq!(
        (transfers, zero, creates, spends, claims, mixed),
        (21, 21, 1, 13, 4, 5)
    );
    assert_eq!(paid, Unsigned::from(192).mul_u64(1_000_000_000_000_000_000));
}

fn check_retained_payment(
    row: &J,
    tx: &SignedTransaction<Transaction>,
    call: &ae_state::calls::Call,
    before: &Trees,
    trees: &Trees,
) {
    assert_eq!(
        tx.transaction().leaf().kind(),
        TransactionKind::ContractCall
    );
    let TransactionLeaf::Contract(op) = tx.transaction().leaf() else {
        panic!("expected a contract call");
    };
    assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
    assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
    assert_eq!(call.gas_price, Unsigned::from(1));
    assert_eq!(op.amount(), &Unsigned::from(1));
    let contract = AccountPublicKey(call.contract);
    let old = before.accounts.lookup(contract).unwrap().unwrap();
    let new = trees.accounts.lookup(contract).unwrap().unwrap();
    assert_eq!(new.serialize().unwrap(), bytes(&row["contract"]));
    assert_eq!(new.balance(), &old.balance().add(op.amount()));
    assert_eq!(new.nonce(), old.nonce());
    let caller = AccountPublicKey(call.caller.value);
    let previous = before.accounts.lookup(caller).unwrap().unwrap();
    let owner = trees.accounts.lookup(caller).unwrap().unwrap();
    assert_eq!(owner.serialize().unwrap(), bytes(&row["caller"]));
    assert_eq!(owner.nonce(), &previous.nonce().add(&1.into()));
    let debit = op.fee().add(&call.gas_used).add(op.amount());
    assert_eq!(owner.balance().add(&debit), *previous.balance());
}

#[test]
fn signed_roma_call_keeps_a_single_unit_without_writing_contract_storage() {
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/roma_retained_payment.json")).unwrap();
    let mut checked = 0;
    let mixed = replay_roma_blocks(&fixture, |height, row, tx, call, before, trees| {
        assert_eq!(height, 28_191);
        let call = call.unwrap();
        check_retained_payment(row, tx, call, before, trees);
        assert_eq!(call.gas_used, Unsigned::from(5_806));
        assert_eq!(before.contracts.root_hash(), trees.contracts.root_hash());
        checked += 1;
    });
    assert_eq!((checked, mixed), (1, 0));
}

#[test]
fn signed_roma_call_keeps_a_single_unit_and_updates_one_store_entry_after_a_spend() {
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/roma_stored_payment.json")).unwrap();
    let mut kinds = Vec::new();
    let mixed = replay_roma_blocks(&fixture, |height, row, tx, call, before, trees| {
        assert_eq!(height, 28_430);
        assert_eq!(row["rollback"], "tx_nonce_already_used_for_account");
        kinds.push(tx.transaction().leaf().kind());
        let Some(call) = call else {
            assert_eq!(before.contracts.root_hash(), trees.contracts.root_hash());
            return;
        };
        check_retained_payment(row, tx, call, before, trees);
        assert_eq!(call.gas_used, Unsigned::from(2_664));
        assert_ne!(before.contracts.root_hash(), trees.contracts.root_hash());
        // The original store has two entries. Only byte 415 of slot zero changed.
        let store = |state: &Trees| {
            state
                .contracts
                .read_store(call.contract)
                .unwrap()
                .contents()
                .unwrap()
        };
        let mut expected = store(before);
        assert_eq!(expected.len(), 2);
        let slot = expected.get_mut([0].as_slice()).unwrap();
        assert_eq!(slot.len(), 672);
        assert_eq!(slot[415], 0);
        slot[415] = 1;
        assert_eq!(store(trees), expected);
    });
    assert_eq!(
        kinds,
        [TransactionKind::Spend, TransactionKind::ContractCall]
    );
    assert_eq!(mixed, 1);
}

#[test]
fn signed_roma_transfers_keep_the_first_recipient_after_the_call_tree_is_cleared() {
    fn word(value: u64) -> Vec<u8> {
        let mut bytes = vec![0; 32];
        bytes[24..].copy_from_slice(&value.to_be_bytes());
        bytes
    }
    let fixture: J = serde_json::from_str(include_str!("fixtures/roma_double_map.json")).unwrap();
    // Each witness starts immediately before the selected call. The second
    // omits contract nodes written by the first, including its new trie root.
    let mut first = None;
    let mut heights = Vec::new();
    let mixed = replay_roma_blocks(&fixture, |height, row, tx, call, before, trees| {
        let (gas, previous_balance, marker) = match height {
            28_425 => (12_252u64, 760_000_000_000u64, 135u64),
            28_428 => (12_281, 750_000_000_000, 137),
            _ => panic!("unexpected height"),
        };
        heights.push(height);
        assert_eq!(row["rollback"], "tx_nonce_already_used_for_account");
        let TransactionLeaf::Contract(op) = tx.transaction().leaf() else {
            panic!("expected a contract operation");
        };
        assert_eq!(op.operation().kind(), TransactionKind::ContractCall);
        assert_eq!(op.amount(), &Unsigned::from(0));
        let call = call.unwrap();
        assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
        assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
        assert_eq!(call.return_value, word(1));
        assert_eq!(call.gas_price, Unsigned::from(1));
        assert_eq!(call.gas_used, Unsigned::from(gas));
        assert_eq!(before.calls.root_hash(), None);
        assert_eq!(
            trees
                .calls
                .lookup(&call.contract, call.id)
                .unwrap()
                .as_ref(),
            Some(call)
        );
        let caller = AccountPublicKey(call.caller.value);
        let old = before.accounts.lookup(caller).unwrap().unwrap();
        let new = trees.accounts.lookup(caller).unwrap().unwrap();
        assert_eq!(new.serialize().unwrap(), bytes(&row["caller"]));
        assert_eq!(new.nonce(), &old.nonce().add(&1.into()));
        assert_eq!(
            new.balance().add(op.fee()).add(&call.gas_used),
            *old.balance()
        );
        let address = AccountPublicKey(call.contract);
        let account = before.accounts.lookup(address).unwrap().unwrap();
        assert_eq!(account.balance(), &Unsigned::from(3));
        assert_eq!(trees.accounts.lookup(address).unwrap(), Some(account));

        // Two distinct map credits, with no transfer of native currency.
        let store = |state: &Trees| {
            state
                .contracts
                .read_store(call.contract)
                .unwrap()
                .contents()
                .unwrap()
        };
        let mut expected = store(before);
        let actual = store(trees);
        let data = op.operation().call_data();
        assert_eq!(data.len(), 160);
        let amount = 10_000_000_000;
        assert_eq!(&data[128..], word(amount));
        let entry = |account: &[u8]| [word(2).as_slice(), account].concat();
        let recipient = entry(&data[96..128]);
        if let Some((root, previous, owner)) = first.take() {
            assert_eq!(before.contracts.root_hash(), root);
            assert_eq!(old, owner);
            assert_ne!(recipient, previous);
            assert_eq!(expected.get(&previous), Some(&word(amount)));
        } else {
            first = Some((trees.contracts.root_hash(), recipient.clone(), new));
        }
        assert_eq!(
            expected.insert(entry(&caller.0), word(previous_balance - amount)),
            Some(word(previous_balance))
        );
        assert_eq!(expected.insert(recipient, word(amount)), None);
        // The map's metadata is moved, the map ID list is rewritten and
        // the serialized heap grows by five words. All other slots survive.
        let metadata = expected.remove(&word(marker)).unwrap();
        assert_eq!(expected.insert(word(marker + 2), metadata), None);
        let list = |id| [3, 4, 5, id].into_iter().flat_map(word).collect::<Vec<_>>();
        assert_eq!(
            expected.insert(vec![2], list(marker + 2)),
            Some(list(marker))
        );
        let heap = actual.get([0].as_slice()).unwrap();
        let prior = expected.insert(vec![0], heap.clone()).unwrap();
        assert_eq!(heap.len(), prior.len() + 160);
        assert_eq!(actual, expected);
        assert_eq!(
            trees.contracts.root_hash().unwrap().0,
            key(&row["contract_root"])
        );

        let mut cleared = trees.clone();
        cleared.calls.prune();
        assert!(
            cleared
                .calls
                .lookup(&call.contract, call.id)
                .unwrap()
                .is_none()
        );
        assert_eq!(cleared.contracts.root_hash(), trees.contracts.root_hash());
        assert_eq!(store(&cleared), actual);
    });
    assert_eq!(heights, [28_425, 28_428]);
    assert_eq!(mixed, 0);
}

fn replay_roma_blocks(
    fixture: &J,
    mut inspect: impl FnMut(
        u64,
        &J,
        &SignedTransaction<Transaction>,
        Option<&ae_state::calls::Call>,
        &Trees,
        &Trees,
    ),
) -> usize {
    let network = NetworkProfile::mainnet();
    let blocks = fixture["blocks"].as_array().unwrap();
    let mut mixed = 0;
    // Earlier calls supply contract nodes needed by later ones. Each new
    // microblock still selects its own committed parent, including any
    // changes from intervening blocks outside this fixture.
    let mut nodes = historical_state::nodes(fixture);
    for block in blocks {
        let mut trees =
            historical_state::open_with_nodes(&block["roots"], key(&block["parent"]), nodes);
        let number = |field: &str| block[field].as_u64().unwrap();
        let height = number("height");
        let vm = roma_vm(
            &network,
            key(&block["key_hash"]),
            AccountPublicKey(key(&block["beneficiary"])),
            number("difficulty"),
            number("time"),
        );
        let mut config = transactions::Config::primitives(&network);
        config.aevm = Some(&vm);
        let protocol = network.scheduled_protocol_at(height);
        assert_eq!(protocol, Protocol::Roma);
        let context = Context::transaction(height, protocol);
        let steps = block["steps"].as_array().unwrap();
        let txs: Vec<_> = steps.iter().map(|row| signed(&row["signed"])).collect();
        let mut fees = number("prior_fees");
        // A sparse prefix can start after other transactions in the microblock.
        let mut remaining = block["remaining_gas"].as_u64().unwrap_or(6_000_000);
        let mut events = Vec::new();
        let mut whole = trees.clone();
        for (row, tx) in steps.iter().zip(&txs) {
            let before = trees.clone();
            if let Some(reason) = row["rollback"].as_str() {
                // A failing duplicate must undo the entire first application,
                // including any call receipt, account and contract store writes.
                let failed = batch::apply_micro(
                    &[tx.clone(), tx.clone()],
                    &mut trees,
                    &context,
                    &config,
                    remaining.into(),
                    fees.into(),
                )
                .unwrap_err();
                assert_eq!(failed.index, 1);
                let batch::Failure::Transaction(error) = failed.failure else {
                    panic!("expected a duplicate transaction")
                };
                assert_eq!(
                    transactions::reasons::transaction(&error).unwrap().tag,
                    reason
                );
                assert_eq!(
                    historical_state::roots(&trees),
                    historical_state::roots(&before)
                );
            }
            let applied = batch::apply_micro(
                std::slice::from_ref(tx),
                &mut trees,
                &context,
                &config,
                remaining.into(),
                fees.into(),
            )
            .unwrap();
            fees += row["fee"].as_u64().unwrap();
            assert_eq!(applied.fees, fees.into());
            let result = applied.transactions;
            let [(0, receipt)] = result.accepted.as_slice() else {
                panic!("expected accepted transaction at {height}")
            };
            assert!(result.rejected.is_empty());
            assert_eq!(receipt.transaction_hash, Some(tx.hash()));
            let charged = row["charged"].as_u64().unwrap();
            remaining -= charged;
            assert_eq!(receipt.gas, Unsigned::from(charged));
            assert_eq!(result.remaining_gas, Some(remaining.into()));
            assert_eq!(
                trees.roots().hash().0,
                key(&row["state"]),
                "height {height}"
            );
            let observed: Vec<_> = result.events.iter().map(historical_event::event).collect();
            assert_eq!(&observed, row["events"].as_array().unwrap());
            events.extend(result.events);
            inspect(height, row, tx, receipt.call.as_ref(), &before, &trees);
        }
        nodes = trees.contracts.tree().store().clone();
        // Check the same transactions as a single batch with shared gas and fee totals.
        if txs.len() > 1 {
            let batch = batch::apply_micro(
                &txs,
                &mut whole,
                &context,
                &config,
                vm.environment.block_gas_limit.clone(),
                number("prior_fees").into(),
            )
            .unwrap();
            assert_eq!(batch.fees, fees.into());
            let result = batch.transactions;
            assert_eq!(result.accepted.len(), steps.len());
            assert!(result.rejected.is_empty());
            assert_eq!(result.remaining_gas, Some(remaining.into()));
            assert_eq!(result.events, events);
            for (index, (position, receipt)) in result.accepted.iter().enumerate() {
                assert_eq!(*position, index);
                assert_eq!(receipt.transaction_hash, Some(txs[index].hash()));
                let encoded = receipt
                    .call
                    .as_ref()
                    .map(|c| hex::encode(c.serialize().unwrap()));
                assert_eq!(encoded.as_deref(), steps[index]["receipt"].as_str());
            }
            assert_eq!(
                historical_state::roots(&whole),
                historical_state::roots(&trees)
            );
            mixed += 1;
        }
    }
    mixed
}

fn check_oracle_call(
    row: &J,
    tx: &SignedTransaction<Transaction>,
    call: &ae_state::calls::Call,
    before: &Trees,
    trees: &Trees,
) {
    use ae_state::calls::ReturnType;
    let TransactionLeaf::Contract(op) = tx.transaction().leaf() else {
        panic!("expected contract transaction")
    };
    assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
    assert_eq!(call.gas_used, Unsigned::from(row["gas"].as_u64().unwrap()));
    assert_eq!(call.gas_price, Unsigned::from(1));
    assert_eq!(op.amount(), &Unsigned::from(1));
    assert!(call.log.is_empty());
    let caller = AccountPublicKey(call.caller.value);
    let previous = before.accounts.lookup(caller).unwrap().unwrap();
    let next = trees.accounts.lookup(caller).unwrap().unwrap();
    let address = AccountPublicKey(call.contract);
    let contract = trees.accounts.lookup(address).unwrap().unwrap();
    assert_eq!(next.serialize().unwrap(), bytes(&row["caller"]));
    assert_eq!(contract.serialize().unwrap(), bytes(&row["contract"]));
    assert_eq!(next.nonce(), &previous.nonce().add(&1.into()));
    let mut debit = op.fee().add(&call.gas_used);
    if call.return_type == ReturnType::Error {
        assert_eq!(call.return_value, b"out_of_gas");
        assert_eq!(&call.gas_used, op.gas());
        assert_eq!(call.gas_used, Unsigned::from(1_579_000));
        assert_eq!(before.accounts.lookup(address).unwrap().unwrap(), contract);
        // Rebuild the failure from just the caller debit, nonce and receipt.
        // No other account, store, oracle or expiry entry may change.
        let mut expected = before.clone();
        let mut charged = previous.clone();
        charged.spend(&debit, call.nonce.clone()).unwrap();
        expected.accounts.enter(&charged).unwrap();
        expected.calls.insert(call).unwrap();
        assert_eq!(
            historical_state::roots(trees),
            historical_state::roots(&expected)
        );
    } else if tx.transaction().leaf().kind() == TransactionKind::ContractCreate {
        assert!(call.return_value.is_empty());
        assert!(before.accounts.lookup(address).unwrap().is_none());
        assert_eq!(contract.nonce(), &Unsigned::from(1));
        assert_eq!(contract.balance(), op.amount());
        assert!(before.oracles.oracle(call.contract).unwrap().is_none());
        let oracle = trees.oracles.oracle(call.contract).unwrap().unwrap();
        assert_eq!(oracle.serialize().unwrap(), bytes(&row["oracle"]));
        assert_eq!(oracle.expires_by, call.height.add(&200.into()));
        assert_eq!(trees.oracles.root_hash().unwrap().0, key(&row["oracles"]));
        assert_eq!(
            trees.oracles.cache_root_hash().unwrap().0,
            key(&row["expiry"])
        );
        // The owner also pays the one-unit amount and four-unit deposit.
        debit = debit.add(&5.into());
    } else {
        assert_eq!(call.height, Unsigned::from(27_569));
        assert_eq!(call.return_value, [0; 32]);
        debit = debit.add(op.amount());
    }
    assert_eq!(next.balance().add(&debit), *previous.balance());
}

struct Expected {
    prior_fees: u64,
    fee: u64,
    gas_used: u64,
    charged_gas: u64,
    store_entries: usize,
    kind: TransactionKind,
}

fn check_contract(case: RomaCase, expected: Expected) {
    let Expected {
        prior_fees,
        fee,
        gas_used,
        charged_gas,
        store_entries,
        kind,
    } = expected;
    assert_eq!(case.tx.transaction().leaf().kind(), kind);
    let gas_limit = 1_579_000;
    let mut trees = case.parent;
    let (_, names, oracles) = historical_state::roots(&trees);
    let mut config = transactions::Config::primitives(&case.network);
    config.aevm = Some(&case.vm);
    let applied = batch::apply_micro(
        std::slice::from_ref(&case.tx),
        &mut trees,
        &case.context,
        &config,
        case.vm.environment.block_gas_limit.clone(),
        prior_fees.into(),
    )
    .unwrap();
    assert_eq!(trees.roots().hash().0, case.state_hash);
    assert_eq!(trees.names.cache_root_hash(), names);
    assert_eq!(trees.oracles.cache_root_hash(), oracles);
    assert_eq!(applied.fees, (prior_fees + fee).into());
    let result = applied.transactions;
    assert!(result.rejected.is_empty());
    assert_eq!(result.remaining_gas, Some((6_000_000 - charged_gas).into()));
    let [(0, receipt)] = result.accepted.as_slice() else {
        panic!("expected one contract transaction")
    };
    assert_eq!(receipt.transaction_hash, Some(case.tx.hash()));
    assert_eq!(receipt.gas, Unsigned::from(charged_gas));
    let call = receipt.call.as_ref().unwrap();
    assert_eq!(call.id, key(&case.row["call_id"]));
    assert_eq!(call.serialize().unwrap(), bytes(&case.row["receipt"]));
    assert_eq!(call.gas_used, Unsigned::from(gas_used));
    let deposit = match kind {
        TransactionKind::ContractCreate => {
            assert!(call.return_value.is_empty());
            4
        }
        TransactionKind::ContractCall => {
            assert_eq!(call.return_value, [0; 32]);
            0
        }
        _ => unreachable!(),
    };
    let saved = trees.calls.lookup(&call.contract, call.id).unwrap();
    assert_eq!(saved.as_ref(), Some(call));
    let contract = trees.contracts.record(call.contract).unwrap().unwrap();
    assert!(contract.active);
    assert_eq!(contract.deposit, Unsigned::from(4));

    let expected_store = case.row["store"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (hex::decode(k).unwrap(), bytes(v)))
        .collect();
    let store = trees
        .contracts
        .read_store(call.contract)
        .unwrap()
        .contents()
        .unwrap();
    assert_eq!(store.len(), store_entries);
    assert_eq!(store, expected_store);
    // Gas price and amount are both one. Only creation pays a deposit.
    let expected_events = [
        (
            "Contract.amount",
            call.caller.value,
            true,
            fee + gas_limit + 1 + deposit,
        ),
        ("Contract.amount", call.contract, false, 1),
        (
            "Chain.refund",
            call.caller.value,
            false,
            gas_limit - gas_used,
        ),
    ];
    assert_eq!(result.events.len(), expected_events.len());
    for (event, (info, address, debit, amount)) in result.events.iter().zip(expected_events) {
        assert_eq!(event.transaction_hash, case.tx.hash());
        assert_eq!(event.transaction_type, kind);
        assert_eq!(
            event.value,
            transactions::Event::Contract(Event::Delta {
                account: AccountPublicKey(address),
                amount: amount.into(),
                debit,
                info,
            })
        );
    }
    let mut pruned = historical_state::roots(&trees);
    pruned.0.calls = None;
    trees.calls.prune();
    assert_eq!(historical_state::roots(&trees), pruned);
}

#[test]
fn unsigned_roma_create_variants_match_the_initializer_gas_boundary() {
    let case = creation();
    let TransactionLeaf::Contract(create) = case.tx.transaction().leaf() else {
        panic!("expected contract")
    };
    for gas in [9_422, 9_423, 9_424] {
        let mut probe = create.clone();
        probe.set_gas(gas.into());
        let mut trees = case.parent.clone();
        let call = aevm::process_create(
            &probe,
            &mut trees,
            &case.context,
            &case.vm,
            Default::default(),
        )
        .unwrap()
        .call;
        assert_eq!(call.id, key(&case.row["call_id"]));
        if gas == 9_422 {
            let failed = &case.row["out_of_gas"];
            assert_eq!(call.serialize().unwrap(), bytes(&failed["receipt"]));
            assert_eq!(trees.roots().hash().0, key(&failed["state"]));
            assert!(trees.contracts.record(call.contract).unwrap().is_none());
            let account = trees
                .accounts
                .lookup(AccountPublicKey(call.contract))
                .unwrap()
                .unwrap();
            assert_eq!(account.balance(), &Unsigned::from(0));
            let owner = trees.accounts.lookup(create.signer()).unwrap().unwrap();
            assert_eq!(owner.serialize().unwrap(), bytes(&failed["owner"]));
        } else {
            assert_eq!(call.serialize().unwrap(), bytes(&case.row["receipt"]));
            assert_eq!(trees.roots().hash().0, case.state_hash);
        }
    }
}

#[test]
fn signed_roma_token_creation_mint_transfer_and_balance_read_keep_historical_roots() {
    let fixture: J =
        serde_json::from_str(include_str!("fixtures/roma_token_lifecycle.json")).unwrap();
    let mut contracts = Vec::new();
    let mut recipient = None;
    let mut seen = Vec::new();
    let unit = |amount: u64| {
        let mut raw = [0u8; 32];
        raw[24..].copy_from_slice(&amount.to_be_bytes());
        raw
    };
    let mixed = replay_roma_blocks(&fixture, |height, row, tx, call, before, trees| {
        let call = call.unwrap();
        let n = call.nonce.to_u64().unwrap();
        let TransactionLeaf::Contract(op) = tx.transaction().leaf() else {
            panic!("expected a Roma contract transaction")
        };
        let caller = AccountPublicKey(call.caller.value);
        let address = AccountPublicKey(call.contract);
        assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
        assert_eq!(call.serialize().unwrap(), bytes(&row["receipt"]));
        assert_eq!(trees.calls.root_hash().unwrap().0, key(&row["call_root"]));
        assert_eq!(
            trees.contracts.root_hash().unwrap().0,
            key(&row["contract_root"])
        );
        let old = before.accounts.lookup(caller).unwrap().unwrap();
        let new = trees.accounts.lookup(caller).unwrap().unwrap();
        assert_eq!(new.serialize().unwrap(), bytes(&row["caller"]));
        let contract = trees.accounts.lookup(address).unwrap().unwrap();
        assert_eq!(contract.serialize().unwrap(), bytes(&row["contract"]));
        assert_eq!(new.nonce(), &call.nonce);
        assert_eq!(op.amount(), &1.into());
        assert_eq!(call.gas_price, 1.into());
        let deposit = if n <= 29 { 4u64 } else { 0 };
        assert_eq!(
            new.balance()
                .add(op.fee())
                .add(&call.gas_used)
                .add(&(deposit + 1).into()),
            *old.balance()
        );
        seen.push((height, n, call.gas_used.to_u64().unwrap()));
        if n <= 29 {
            assert_eq!(
                tx.transaction().leaf().kind(),
                TransactionKind::ContractCreate
            );
            assert!(call.return_value.is_empty());
            assert!(before.accounts.lookup(address).unwrap().is_none());
            assert_eq!(contract.balance(), &1.into());
            assert!(!contracts.contains(&address));
            contracts.push(address);
            return;
        }
        assert_eq!(address, contracts[1]);
        assert_eq!(contract.balance(), &Unsigned::from(n - 28));
        let data = op.operation().call_data();
        assert_eq!(
            before.contracts.root_hash() == trees.contracts.root_hash(),
            matches!(n, 30 | 31 | 34)
        );
        match n {
            30 | 31 => {
                let value: &[u8] = if n == 30 { b"AE Test tokne" } else { b"AET" };
                let mut expected = [0u8; 96];
                expected[31] = 32;
                expected[63] = value.len() as u8;
                expected[64..64 + value.len()].copy_from_slice(value);
                assert_eq!(call.return_value.as_slice(), expected);
            }
            32..=34 => {
                const MINT: u64 = 10_000_000_000_000_000_000;
                let target: [u8; 32] = data[96..128].try_into().unwrap();
                if n == 32 {
                    assert_eq!(target, caller.0);
                    assert_eq!(&data[128..], unit(MINT));
                } else if n == 33 {
                    assert_ne!(target, caller.0);
                    assert_eq!(&data[128..], unit(1314));
                    recipient = Some(target);
                } else {
                    assert_eq!(Some(target), recipient);
                }
                assert_eq!(call.return_value, unit(if n == 34 { 1314 } else { 1 }));
                let store = trees
                    .contracts
                    .read_store(call.contract)
                    .unwrap()
                    .contents()
                    .unwrap();
                let balance =
                    |account: [u8; 32]| store.get(&[unit(0), account].concat()).unwrap().clone();
                assert_eq!(
                    balance(caller.0),
                    unit(if n == 32 { MINT } else { MINT - 1314 })
                );
                if let Some(other) = recipient {
                    assert_eq!(balance(other), unit(1314));
                }
            }
            _ => panic!("unexpected nonce {n}"),
        }
    });
    assert_eq!(mixed, 0);
    assert_eq!(contracts.len(), 2);
    assert_eq!(
        seen,
        [
            (31893, 28, 3020),
            (31897, 29, 3415),
            (31897, 30, 1207),
            (31897, 31, 1237),
            (31907, 32, 3913),
            (31907, 33, 7132),
            (31914, 34, 2109)
        ]
    );
}
