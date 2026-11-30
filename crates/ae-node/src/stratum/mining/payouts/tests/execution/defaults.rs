use super::*;
use ae_codec::{
    api,
    headers::{CommonHeader, MicroHeader},
};
use ae_state::{
    contracts::{Code, Nonce},
    transport::Proofs,
};

static PUBLIC: LazyLock<Vec<J>> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/public_stratum_defaults.json"
    )))
    .unwrap()
});
static NATIVE: LazyLock<J> = LazyLock::new(|| {
    let p: J = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_stratum_defaults.json"
    )))
    .unwrap();
    expand(&p["root"], p["values"].as_array().unwrap())
});
fn decoded(value: &J) -> Vec<u8> {
    api::decode(value.as_str().unwrap()).unwrap().1
}
fn profile(network: &str) -> NetworkProfile {
    match network {
        "ae_mainnet" => NetworkProfile::mainnet(),
        "ae_uat" => NetworkProfile::uat(),
        _ => panic!("public network fixture"),
    }
}
fn proof(row: &J) -> Proofs {
    Proofs::deserialize(&decoded(&row["poi"]["poi"]), Default::default()).unwrap()
}
fn key(row: &J) -> [u8; 32] {
    decoded(&row["contract"]["id"]).try_into().unwrap()
}
fn micro(value: &J) -> Header {
    assert_eq!(value["pof_hash"], "no_fraud");
    assert_eq!(decoded(&value["flags"]), vec![0; 4]);
    Header::Micro(MicroHeader {
        common: CommonHeader {
            version: value["version"].as_u64().unwrap() as u32,
            height: value["height"].as_u64().unwrap(),
            previous_hash: decoded(&value["prev_hash"]).try_into().unwrap(),
            previous_key_hash: decoded(&value["prev_key_hash"]).try_into().unwrap(),
            state_hash: decoded(&value["state_hash"]).try_into().unwrap(),
        },
        transactions_hash: decoded(&value["txs_hash"]).try_into().unwrap(),
        time: value["time"].as_u64().unwrap(),
        proof_of_fraud: None,
        signature: decoded(&value["signature"]).try_into().unwrap(),
    })
}

#[test]
fn configured_defaults_match_authenticated_public_contract_objects_and_signed_creations() {
    let temp = Temp::new();
    std::fs::create_dir_all(&temp.0).unwrap();
    let mut seed = [0; 32];
    seed[31] = 7;
    std::fs::write(temp.0.join("sign_key.pub"), secret().public_key().0).unwrap();
    std::fs::write(
        temp.0.join("sign_key"),
        [seed.to_vec(), secret().public_key().0.to_vec()].concat(),
    )
    .unwrap();
    for (row, expected) in PUBLIC.iter().zip(NATIVE.as_array().unwrap()) {
        let network = row["network"].as_str().unwrap();
        let config = crate::configuration::Configuration::from_value(
            json!({"stratum":{"enabled":true,"reward":{"keys":{"dir":temp.0},"beneficiaries":[]}}}),
        )
        .unwrap();
        let context = crate::configuration::resolution::Context::new(
            crate::configuration::resolution::Directories {
                home: "release".into(),
                data: "data".into(),
                log: "log".into(),
            },
        )
        .unwrap();
        let prepared = crate::configuration::stratum::Plan::resolve(
            &config.resolve(&context).unwrap(),
            network.as_bytes(),
            &temp.0,
        )
        .unwrap()
        .unwrap()
        .load()
        .unwrap();
        assert_eq!(prepared.rewards().contract.0, key(row));

        assert_eq!(row["before"], row["after"]);
        let poi = proof(row);
        assert_eq!(
            poi.serialize(Default::default()).unwrap(),
            decoded(&row["poi"]["poi"])
        );
        assert_eq!(poi.hash().as_ref(), decoded(&row["before"]["state_hash"]));
        assert_eq!(hex::encode(poi.hash().0), expected["proof_hash"]);
        let header = micro(&row["before"]);
        assert_eq!(
            header.hash().unwrap().as_ref(),
            decoded(&row["before"]["hash"])
        );
        assert!(ae_crypto::verify_ed25519(
            &AccountPublicKey(decoded(&row["key"]["miner"]).try_into().unwrap()),
            &header.signature_bytes().unwrap(),
            &ae_types::Signature(decoded(&row["before"]["signature"]).try_into().unwrap())
        ));
        assert_eq!(row["key"]["hash"], row["before"]["prev_key_hash"]);

        let (contract, store) = poi
            .lookup_contract(key(row), Default::default())
            .unwrap()
            .unwrap();
        poi.verify_contract(key(row), &contract, &store, Default::default())
            .unwrap();
        // All supplied contract nodes must match their hashes, including the
        // store paths materialized by lookup rather than only the record path.
        for (hash, fields) in poi.contracts.as_ref().unwrap().nodes() {
            let wire = ae_codec::rlp::encode(&ae_codec::rlp::Rlp::List(
                fields
                    .iter()
                    .map(|v| ae_codec::rlp::Rlp::Bytes(v))
                    .collect(),
            ));
            assert_eq!(ae_crypto::blake2b_256(&wire).as_ref(), hash);
        }
        assert_eq!(
            hex::encode(contract.serialize().unwrap()),
            expected["contract_record"]
        );
        assert_eq!(
            u64::from(contract.version.vm),
            row["contract"]["vm_version"].as_u64().unwrap()
        );
        assert_eq!(contract.version.abi, 1);
        assert_eq!(
            contract.owner.0.as_slice(),
            decoded(&row["contract"]["owner_id"])
        );
        let Code::Inline(code) = &contract.code else {
            panic!("deployed inline code")
        };
        assert_eq!(*code, decoded(&row["code"]["bytecode"]));
        assert_eq!(
            ae_codec::sophia::SophiaCode::decode(code).unwrap().version,
            1
        );
        assert_ne!(*code, ae_stratum::deploy::CODE);

        let signed = SignedTransaction::<ContractTransaction>::decode(&decoded(
            &row["deployment"]["encoded_tx"],
        ))
        .unwrap();
        let tx = signed.transaction();
        let protocol = (row["creation-header"]["version"].as_u64().unwrap() as u32)
            .try_into()
            .unwrap();
        signed
            .verify_signers(&[tx.signer()], &profile(network), protocol, false)
            .unwrap();
        assert_eq!(signed.encode(), decoded(&row["deployment"]["encoded_tx"]));
        assert_eq!(signed.hash().as_ref(), decoded(&row["deployment"]["hash"]));
        assert_eq!(
            ae_state::contracts::contract_id(tx.signer(), Nonce::Number(tx.nonce())).0,
            key(row)
        );
        assert_eq!(tx.encode(), bytes(&expected["creation"]["transaction"]));
        assert_eq!(
            micro(&row["creation-header"]).hash().unwrap().as_ref(),
            decoded(&row["deployment"]["block_hash"])
        );
    }
    assert_eq!(PUBLIC.len(), 2);
    assert_eq!(PUBLIC[0]["contract"]["vm_version"], 4);
    assert_eq!(PUBLIC[1]["contract"]["vm_version"], 3);
}

#[test]
fn actual_mainnet_and_uat_creations_reproduce_proven_contract_records_and_stores() {
    for (public, data) in PUBLIC.iter().zip(NATIVE.as_array().unwrap()) {
        let row = &data["creation"];
        let network = public["network"].as_str().unwrap();
        let mut trees = from_snapshot(&row["before"]);
        let signed = SignedTransaction::<ContractTransaction>::decode(&decoded(
            &public["deployment"]["encoded_tx"],
        ))
        .unwrap();
        let receipt = aevm::execute_signed_create(
            &signed,
            &mut trees,
            &profile(network),
            &Context::transaction(row["height"].as_u64().unwrap(), protocol(row)),
            &vm_config(network.as_bytes()),
            corpus_limits(),
        )
        .unwrap();
        assert_state(&trees, &receipt, row);
        assert_eq!(receipt.call.return_type, ReturnType::Ok);
        assert_eq!(
            receipt.call.gas_used,
            public["creation-info"]["call_info"]["gas_used"]
                .as_u64()
                .unwrap()
                .into()
        );
        assert_eq!(
            receipt.call.return_value,
            decoded(&public["creation-info"]["call_info"]["return_value"])
        );
        let (contract, store) = proof(public)
            .lookup_contract(key(public), Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            trees.contracts.record(key(public)).unwrap().unwrap(),
            contract
        );
        assert_eq!(
            trees
                .contracts
                .read_store(key(public))
                .unwrap()
                .contents()
                .unwrap(),
            store
        );
    }
}

#[test]
fn deployed_vm3_and_vm4_payouts_and_preflight_match_original_execution() {
    let mut calls = 0;
    let mut preparations = 0;
    for (public, data) in PUBLIC.iter().zip(NATIVE.as_array().unwrap()) {
        let network = public["network"].as_str().unwrap();
        for row in data["runs"].as_array().unwrap() {
            let before = from_snapshot(&row["before"]);
            let mut trees = before.clone();
            let signed =
                SignedTransaction::<ContractTransaction>::decode(&bytes(&row["signed"])).unwrap();
            let receipt = aevm::execute_signed_call(
                &signed,
                &mut trees,
                &profile(network),
                &context(row),
                &vm_config(network.as_bytes()),
                corpus_limits(),
            )
            .unwrap();
            assert_state(&trees, &receipt, row);
            assert_eq!(receipt.call.return_type, ReturnType::Ok);
            assert!(payout::confirms_total(
                signed.transaction().amount(),
                &receipt.call.return_value
            ));
            assert!(receipt.call.gas_used <= *signed.transaction().gas());
            let mut env = environment(row);
            env.contract = ContractPublicKey(key(public));
            let generated = payout::GasPolicy::default()
                .call(
                    &transfers(row),
                    &env,
                    network.as_bytes(),
                    Default::default(),
                )
                .unwrap();
            assert_eq!(
                generated.transaction().encode(),
                signed.transaction().encode()
            );
            if !row["prepared"].is_null() {
                let plan = payout::prepare_with_generation(
                    &prepared_payment(row),
                    &env,
                    Some(&unsigned("1000000000000000000000000000")),
                    network.as_bytes(),
                    payout::Generation::Bounded(Default::default()),
                    Default::default(),
                )
                .unwrap();
                assert_eq!(
                    plan.call().transaction().encode(),
                    signed.transaction().encode()
                );
                assert_eq!(
                    plan.attach_signature(secret().sign(plan.signing_bytes()))
                        .unwrap()
                        .encode(),
                    signed.encode()
                );
                let checked = crate::stratum::mining::payouts::preflight::evaluate(
                    &plan,
                    &before,
                    &context(row),
                    &vm_config(network.as_bytes()),
                    crate::stratum::mining::payouts::preflight::Limits {
                        vm: corpus_limits(),
                        ..Default::default()
                    },
                )
                .unwrap();
                assert_eq!(checked.after(), &ae_chain::repository::Roots::of(&trees));
                assert_eq!(checked.call(), &receipt.call);
                preparations += 1;
            }
            calls += 1;
        }
    }
    assert_eq!((calls, preparations), (48, 24));
}
