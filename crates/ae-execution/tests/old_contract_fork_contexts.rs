// Actual old signed calls/bytecode and reconstructed compact pre-states placed
// independently under later fork-boundary contexts. Not later mainnet history,
// complete generation execution, or public global state-root reproduction.
use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_execution::{
    Context,
    contracts::{aevm, fate},
    transactions,
};
use ae_protocol::NetworkProfile;
use ae_state::{
    Trees,
    accounts::Accounts,
    calls::{Calls, ReturnType},
    contracts::Contracts,
};
use ae_trie::{Nibbles, NodeReader, Trie, Value};
use ae_tx::{SignedTransaction, Transaction};
use ae_types::{AccountPublicKey, Unsigned};
use ae_vm_fate::{
    machine,
    maps::{listing::Overrides, order::WordSize},
};
use serde_json::{Value as J, json};
use std::sync::{Arc, LazyLock};

#[path = "../../ae-vm-fate/tests/support/otp_order.rs"]
mod otp_order;
static DATA: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!("fixtures/old_contract_fork_contexts.json")).unwrap()
});
fn bytes(v: &J) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn key(v: &J) -> [u8; 32] {
    bytes(v).try_into().unwrap()
}
fn number(v: &J) -> Unsigned {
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
fn trees(row: &J) -> Trees {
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
fn snapshot(t: &Trees) -> J {
    json!({"accounts":entries(t.accounts.tree()),"contracts":entries(t.contracts.tree()),"calls":entries(t.calls.tree()),"channels":entries(t.channels.tree()),"names":entries(t.names.tree()),"name_expiry":entries(t.names.cache()),"oracles":entries(t.oracles.tree()),"oracle_expiry":entries(t.oracles.cache()),"state_root":hex::encode(t.roots().hash().0)})
}
fn sorted_snapshot(row: &J) -> J {
    let mut row = row.clone();
    for value in row.as_object_mut().unwrap().values_mut() {
        if let Some(entries) = value.as_array_mut() {
            entries.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        }
    }
    row
}
fn execute(row: &J, profile: &J, t: &mut Trees, step: &J) {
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
    let receipt = transactions::execute_signed(&signed, t, &context, &config).unwrap();
    assert_eq!(receipt.gas, number(&step["used_gas"]));
    assert_eq!(
        snapshot(t),
        sorted_snapshot(&step["after_state"]),
        "protocol {}",
        row["protocol"]
    );
    if step["call"].is_null() {
        assert!(receipt.call.is_none());
        return;
    }
    let call = receipt.call.unwrap();
    let public = &step["call"]["public"];
    assert_eq!(
        hex::encode(call.serialize().unwrap()),
        step["call"]["encoded"]
    );
    assert_eq!(hex::encode(call.id), step["call"]["id"]);
    assert_eq!(
        call.caller.value.as_slice(),
        api::decode_as(
            ApiType::AccountPubkey,
            public["caller_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(
        call.contract.as_slice(),
        api::decode_as(
            ApiType::ContractPubkey,
            public["contract_id"].as_str().unwrap()
        )
        .unwrap()
    );
    assert_eq!(call.gas_used, number(&public["gas_used"]));
    assert_eq!(call.gas_price, number(&public["gas_price"]));
    assert_eq!(call.nonce, number(&public["caller_nonce"]));
    assert_eq!(call.height, number(&public["height"]));
    assert_eq!(call.return_type, ReturnType::Ok);
    assert_eq!(public["return_type"], "ok");
    assert_eq!(
        call.return_value,
        api::decode_as(
            ApiType::ContractBytearray,
            public["return_value"].as_str().unwrap()
        )
        .unwrap()
    );
    let logs = public["log"].as_array().unwrap();
    assert_eq!(call.log.len(), logs.len());
    for (actual, expected) in call.log.iter().zip(logs) {
        assert_eq!(
            actual.address,
            api::decode_as(
                ApiType::ContractPubkey,
                expected["address"].as_str().unwrap()
            )
            .unwrap()
        );
        assert_eq!(
            actual.data,
            api::decode_as(
                ApiType::ContractBytearray,
                expected["data"].as_str().unwrap()
            )
            .unwrap()
        );
        let topics = expected["topics"].as_array().unwrap();
        assert_eq!(actual.topics.len(), topics.len());
        for (actual, expected) in actual.topics.iter().zip(topics) {
            let number = number(expected);
            let raw = number.as_bytes();
            assert!(raw.len() <= 32);
            let mut word = [0; 32];
            word[32 - raw.len()..].copy_from_slice(raw);
            assert_eq!(actual, &word);
        }
    }
}

fn context(row: &J) {
    let header = Header::decode(&bytes(&row["context_key"]), HeaderMode::ProofOfWork).unwrap();
    let Header::Key(header) = header else {
        panic!("captured fork key context")
    };
    assert_eq!(header.common.height, row["height"].as_u64().unwrap());
    assert_eq!(
        u64::from(header.common.version),
        row["protocol"].as_u64().unwrap()
    );
    assert_eq!(
        hex::encode(Header::Key(header.clone()).hash().unwrap().0),
        row["key_hash"]
    );
    assert_eq!(header.time + 1, row["time"].as_u64().unwrap());
    assert_eq!(hex::encode(header.beneficiary), row["beneficiary"]);
    assert_ne!(
        hex::encode(header.common.state_hash),
        row["initial"]["state_root"],
        "compact state must not be mislabeled as this public global root"
    );
}
#[test]
fn original_old_contracts_match_complete_native_state_and_receipts_across_later_fork_contexts() {
    assert_eq!(DATA["rows"].as_array().unwrap().len(), 21);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut calls = 0;
        let mut logs = 0;
        for row in DATA["rows"].as_array().unwrap() {
            context(row);
            let mut state = trees(&row["initial"]);
            assert_eq!(row["steps"].as_array().unwrap().len(), 1);
            let step = &row["steps"][0];
            assert_eq!(step["hash"], row["source_hash"]);
            let contract_key = api::decode_as(
                ApiType::ContractPubkey,
                step["call"]["public"]["contract_id"].as_str().unwrap(),
            )
            .unwrap()
            .try_into()
            .unwrap();
            let before = state.contracts.record(contract_key).unwrap().unwrap();
            let expected_vm = if row["origin"] == "aevm_vm4_counter" {
                4
            } else {
                5
            };
            assert_eq!(before.version.vm, expected_vm);
            execute(row, profile, &mut state, step);
            let after = state.contracts.record(contract_key).unwrap().unwrap();
            assert_eq!(after.version, before.version);
            assert_eq!(after.code, before.code);
            calls += 1;
            logs += step["call"]["public"]["log"].as_array().unwrap().len();
        }
        assert_eq!((calls, logs), (21, 12));
    }
}
#[test]
fn fork_matrix_preserves_same_old_state_and_signed_call_while_native_iris_gas_changes() {
    let rows = DATA["rows"].as_array().unwrap();
    for (origin, expected_forks) in [
        ("aevm_vm4_counter", vec![161150u64, 441444, 941700]),
        ("fate_vm5_add_poll", vec![441444u64, 941700]),
        ("fate_vm5_delegate", vec![441444u64, 941700]),
    ] {
        let same: Vec<_> = rows.iter().filter(|r| r["origin"] == origin).collect();
        assert_eq!(same.len(), expected_forks.len() * 3);
        for row in &same {
            assert_eq!(
                sorted_snapshot(&row["initial"]),
                sorted_snapshot(&same[0]["initial"])
            );
            assert_eq!(row["steps"][0]["signed"], same[0]["steps"][0]["signed"]);
            assert_eq!(
                row["steps"][0]["transaction"],
                same[0]["steps"][0]["transaction"]
            );
        }
        for fork in expected_forks {
            let window: Vec<_> = same.iter().filter(|r| r["fork_height"] == fork).collect();
            assert_eq!(
                window
                    .iter()
                    .map(|r| r["height"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                vec![fork - 1, fork, fork + 1]
            );
            let gas: Vec<_> = window
                .iter()
                .map(|r| {
                    r["steps"][0]["call"]["public"]["gas_used"]
                        .as_u64()
                        .unwrap()
                })
                .collect();
            let expected = match origin {
                "aevm_vm4_counter" => vec![192, 192, 192],
                "fate_vm5_add_poll" if fork == 441444 => vec![2793, 11744, 11744],
                "fate_vm5_add_poll" => vec![11744, 11744, 11744],
                "fate_vm5_delegate" if fork == 441444 => vec![2812, 4875, 4875],
                "fate_vm5_delegate" => vec![4875, 4875, 4875],
                _ => unreachable!(),
            };
            assert_eq!(gas, expected);
        }
    }
}
