use super::*;
use ae_execution::{
    contracts::{aevm, fate},
    transactions,
};
use ae_types::AccountPublicKey;
use ae_vm_fate::{
    machine,
    maps::{
        listing::Overrides,
        order::{Atom, Mixing, Otp26, WordSize},
    },
    value::Value,
};
use std::sync::Arc;

fn profile() -> J {
    checked_json(
        include_str!("../../../tests/fixtures/mainnet_checkpoint_vm_profile.json"),
        "b54014a993cbf205e18f94275594cea06e478a37bf24970e5230533628fd3214",
    )
}

pub(super) fn fingerprint() -> Hash256 {
    let mut bytes = b"checked-mainnet-4051/OTP26Word64/AEVM-Crc32c/FATE-Test/v1".to_vec();
    bytes.extend(serde_json::to_vec(&profile()).unwrap());
    ae_crypto::blake2b_256(&bytes)
}

pub(super) fn rules() -> ae_chain::key::Rules {
    ae_chain::key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis::header(Network::Mainnet).unwrap().hash().unwrap(),
    )
}

pub(super) fn configured<R>(f: impl FnOnce(&transactions::Config<'_>) -> R) -> R {
    let network = NetworkProfile::mainnet();
    let profile = profile();
    assert_eq!(profile["word_size"], 64);
    let atoms = profile["atoms"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                Atom::from_name(row[0].as_str().unwrap()).unwrap(),
                u32::try_from(row[1].as_u64().unwrap()).unwrap(),
            )
        })
        .collect();
    let order = Otp26::new(WordSize::Bits64, Mixing::Crc32c, atoms).unwrap();
    assert_eq!(
        u64::from(
            order
                .hash(&Value::Integer(0.into()), Default::default())
                .unwrap()
        ),
        profile["hash_zero"].as_u64().unwrap()
    );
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
    let overrides = Overrides::from_encoded(
        network.pre_iris_map_ordering().iter().copied(),
        Default::default(),
    )
    .unwrap();
    // Ledger preparation replaces history and block environment from its
    // captured repository view. These values are only the owned base profile.
    let environment = machine::program::remote::context::Environment {
        auth_tx_hash: None,
        origin: [0; 32],
        gas_price: 0.into(),
        fee: 0.into(),
        beneficiary: [0; 32],
        timestamp: 0.into(),
        difficulty: 0.into(),
        block_gas_limit: 6_000_000.into(),
        network_id: network.network_id().to_vec(),
        consensus: machine::program::remote::context::Consensus::Pow,
        key_hash: [0; 32],
    };
    let fate = fate::Config {
        control: None,
        context: &vm,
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
            key_hash: [0; 32],
            history: Arc::default(),
            beneficiary: AccountPublicKey([0; 32]),
            difficulty: 0.into(),
            timestamp_ms: 0.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    f(&transactions::Config {
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..transactions::Config::primitives(&network)
    })
}
