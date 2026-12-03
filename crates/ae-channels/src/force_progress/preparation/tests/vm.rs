use super::*;
use ae_execution::contracts::{aevm, fate};
use ae_vm_fate::{machine, maps::order::WordSize};
#[path = "../../../../../ae-vm-fate/tests/support/otp_order.rs"]
mod otp_order;

pub(super) fn execute(
    state: &State,
    update: &Update,
    protocol: Protocol,
) -> Result<Signed, state::Error> {
    let network = ae_protocol::NetworkProfile::mainnet();
    let context = Context::transaction(50, protocol);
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
    let environment = machine::program::remote::context::Environment {
        auth_tx_hash: None,
        origin: [0; 32],
        gas_price: 0.into(),
        fee: 0.into(),
        beneficiary: [0; 32],
        timestamp: 0.into(),
        difficulty: 0.into(),
        block_gas_limit: 6_000_000.into(),
        network_id: b"ae_mainnet".to_vec(),
        consensus: machine::program::remote::context::Consensus::Pow,
        key_hash: [0; 32],
    };
    let profile: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    )))
    .unwrap();
    let order = otp_order::profile(&profile["profile"]);
    let overrides = Default::default();
    let fate = fate::Config {
        control: None,
        context: &vm,
        order: &order,
        overrides: &overrides,
        environment: &environment,
        history: Default::default(),
        auth_tx: None,
        metering_floor: None,
        diagnostic_profile: ae_vm_fate::diagnostic::Profile::Test,
    };
    let aevm = aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history: Default::default(),
            beneficiary: key(0),
            difficulty: 0.into(),
            timestamp_ms: 0.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: b"ae_mainnet".as_slice().into(),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Crc32c,
    };
    let config = transactions::Config {
        fate: Some(&fate),
        aevm: Some(&aevm),
        ..transactions::Config::primitives(&network)
    };
    let onchain = ae_state::Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let execution = state::Execution {
        onchain: &onchain,
        context: &context,
        reserve: &7.into(),
        config: &config,
    };
    let (candidate, _) =
        state.make_update(std::slice::from_ref(update), key(9).0, protocol, &execution)?;
    Ok(Signed::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(candidate))),
        vec![],
    ))
}
