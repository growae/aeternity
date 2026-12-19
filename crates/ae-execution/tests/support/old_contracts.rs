use ae_codec::api::{self, ApiType};
use ae_execution::{
    Context,
    contracts::{aevm, fate},
    transactions,
};
use ae_protocol::NetworkProfile;
use ae_state::{Trees, accounts::Accounts, calls::Calls, contracts::Contracts};
use ae_trie::{Nibbles, NodeReader, Trie, Value};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Unsigned};
use ae_vm_fate::{
    machine,
    maps::{listing::Overrides, order::WordSize},
};
use serde_json::{Value as J, json};
use std::sync::Arc;

use ae_execution::contracts::Event as ContractEvent;
use num_bigint::{BigInt, Sign};
use transactions::batch;
#[path = "../../../ae-vm-fate/tests/support/otp_order.rs"]
mod otp_order;

pub(super) fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn key(v: &J) -> [u8; 32] {
    bytes(v).try_into().unwrap()
}
pub(super) fn number(v: &J) -> Unsigned {
    Unsigned::from_decimal(v.to_string().trim_matches('"')).unwrap()
}
fn trie(rows: &J) -> Trie {
    let mut tree = Trie::default();
    for row in rows.as_array().unwrap() {
        tree.put(
            &Nibbles::from_bytes(&bytes(&row["key"])),
            Value::Bytes(bytes(&row["value"])),
        )
        .unwrap();
    }
    tree
}
pub(super) fn trees(row: &J) -> Trees {
    for name in [
        "names",
        "name_expiry",
        "oracles",
        "oracle_expiry",
        "channels",
    ] {
        assert!(row[name].as_array().unwrap().is_empty());
    }
    let a = trie(&row["accounts"]);
    let c = trie(&row["contracts"]);
    let calls = trie(&row["calls"]);
    let trees = Trees {
        accounts: Accounts::from_root(a.root_hash(), a.into_store()).unwrap(),
        contracts: Contracts::from_root(c.root_hash(), c.into_store()).unwrap(),
        calls: Calls::from_root(calls.root_hash(), calls.into_store()).unwrap(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    assert_eq!(snapshot(&trees), sorted_snapshot(row));
    trees
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> J {
    let mut result = tree
        .iter()
        .map(|r| {
            let (k, v) = r.unwrap();
            assert_eq!(k.as_slice().len() % 2, 0);
            let key: Vec<_> = k
                .as_slice()
                .chunks_exact(2)
                .map(|p| p[0] << 4 | p[1])
                .collect();
            let Value::Bytes(value) = v else { panic!() };
            json!({"key":hex::encode(key),"value":hex::encode(value)})
        })
        .collect::<Vec<_>>();
    result.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
    json!(result)
}
pub(super) fn snapshot(t: &Trees) -> J {
    json!({"accounts":entries(t.accounts.tree()),"contracts":entries(t.contracts.tree()),"calls":entries(t.calls.tree()),"channels":entries(t.channels.tree()),"names":entries(t.names.tree()),"name_expiry":entries(t.names.cache()),"oracles":entries(t.oracles.tree()),"oracle_expiry":entries(t.oracles.cache()),"state_root":hex::encode(t.roots().hash().0)})
}
pub(super) fn sorted_snapshot(row: &J) -> J {
    let mut row = row.clone();
    for value in row.as_object_mut().unwrap().values_mut() {
        if let Some(entries) = value.as_array_mut() {
            entries.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        }
    }
    row
}
pub(super) fn configured<T>(
    row: &J,
    profile: &J,
    run: impl FnOnce(&Context, &transactions::Config<'_>) -> T,
) -> T {
    let network = NetworkProfile::mainnet();
    let height = row["height"].as_u64().unwrap();
    let protocol = network.scheduled_protocol_at(height);
    assert_eq!(protocol as u32, row["protocol"].as_u64().unwrap() as u32);
    let context = Context::transaction(height, protocol);
    let vm = machine::Context {
        current_contract: [0; 32],
        vm_version: ae_vm_fate::types::Version::Three,
        in_auth: false,
        on_chain: true,
        reserved_gas: 0.into(),
        arithmetic_word_size: WordSize::Bits64,
        unicode_profile: ae_vm_fate::unicode::Profile::Otp26Unicode15,
        bls_profile: ae_crypto::bls::Profile::Mcl11976beLlvm64VintArm64,
    };
    let order = otp_order::profile(profile);
    let overrides = Overrides::from_encoded(
        network.pre_iris_map_ordering().iter().copied(),
        Default::default(),
    )
    .unwrap();
    let environment = machine::program::remote::context::Environment {
        auth_tx_hash: None,
        origin: [0; 32],
        gas_price: 0.into(),
        fee: 0.into(),
        beneficiary: key(&row["beneficiary"]),
        timestamp: row["time"].as_u64().unwrap().into(),
        difficulty: row["difficulty"].as_str().unwrap().parse().unwrap(),
        block_gas_limit: 6_000_000.into(),
        network_id: network.network_id().to_vec(),
        consensus: machine::program::remote::context::Consensus::Pow,
        key_hash: key(&row["key_hash"]),
    };
    let fate = fate::Config {
        control: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &environment,
        history: Arc::default(),
        auth_tx: None,
        metering_floor: None,
    };
    let aevm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: environment.key_hash,
            history: Arc::default(),
            beneficiary: AccountPublicKey(environment.beneficiary),
            difficulty: environment.difficulty.clone(),
            timestamp_ms: environment.timestamp.clone(),
            block_gas_limit: environment.block_gas_limit.clone(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    let mut config = transactions::Config::primitives(&network);
    config.fate = Some(&fate);
    config.aevm = Some(&aevm);
    run(&context, &config)
}

pub(super) fn decode_signed(step: &J) -> SignedTransaction<Transaction> {
    let signed = SignedTransaction::<Transaction>::decode(&bytes(&step["signed"])).unwrap();
    assert_eq!(
        signed.encode(),
        api::decode_as(
            ApiType::Transaction,
            step["public_signed"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(hex::encode(signed.hash().0), step["hash"]);
    assert_eq!(
        signed.hash().0.as_slice(),
        api::decode_as(ApiType::TxHash, step["public_hash"].as_str().unwrap()).unwrap()
    );
    signed
}

pub(super) fn event(e: &batch::Event) -> J {
    let transactions::Event::Contract(ContractEvent::Delta {
        account,
        amount,
        debit,
        info,
    }) = &e.value
    else {
        panic!("unexpected mixed call event {e:?}")
    };
    let n = BigInt::from_bytes_be(
        if *debit { Sign::Minus } else { Sign::Plus },
        amount.as_bytes(),
    );
    json!([
        hex::encode(e.transaction_hash.0),
        e.transaction_type.native_name(),
        info,
        hex::encode(account.0),
        n.to_string()
    ])
}
