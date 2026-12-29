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
