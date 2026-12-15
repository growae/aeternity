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
    names::Commitment,
};
use ae_trie::{Nibbles, NodeReader, Trie, Value};
use ae_tx::{NameOperation, SignedTransaction, Transaction, TransactionLeaf};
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
    serde_json::from_str(include_str!("fixtures/mainnet_contract_create.json")).unwrap()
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
    initial_trees(row, None)
}
fn initial_trees(row: &J, seed: Option<&Commitment>) -> Trees {
    for name in ["oracles", "oracle_expiry", "channels"] {
        assert!(row[name].as_array().unwrap().is_empty());
    }
    let a = trie(&row["accounts"]);
    let c = trie(&row["contracts"]);
    let calls = trie(&row["calls"]);
    let mut trees = Trees {
        accounts: Accounts::from_root(a.root_hash(), a.into_store()).unwrap(),
        contracts: Contracts::from_root(c.root_hash(), c.into_store()).unwrap(),
        calls: Calls::from_root(calls.root_hash(), calls.into_store()).unwrap(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    if let Some(commitment) = seed {
        trees.names.insert_commitment(commitment).unwrap();
    }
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
fn configured<T>(
    row: &J,
    profile: &J,
    f: impl FnOnce(&Context, &transactions::Config<'_>) -> T,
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
    f(&context, &config)
}
fn decode_signed(step: &J) -> SignedTransaction<Transaction> {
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
fn execute(row: &J, profile: &J, t: &mut Trees, step: &J) {
    let signed = decode_signed(step);
    let receipt = configured(row, profile, |context, config| {
        transactions::execute_signed(&signed, t, context, config).unwrap()
    });
    assert_eq!(
        snapshot(t),
        sorted_snapshot(&step["after_state"]),
        "protocol {}",
        row["protocol"]
    );
    check_receipt(&receipt, step);
}
fn check_receipt(receipt: &transactions::Receipt, step: &J) {
    assert_eq!(receipt.gas, number(&step["used_gas"]));
    if step["call"].is_null() {
        assert!(receipt.call.is_none());
        return;
    }
    let call = receipt.call.as_ref().unwrap();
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
    assert!(call.log.is_empty() && public["log"].as_array().unwrap().is_empty());
}
fn public_accounts(row: &J, t: &Trees) {
    for expected in row["public_accounts_after"].as_array().unwrap() {
        let key = AccountPublicKey(
            api::decode_as(ApiType::AccountPubkey, expected["id"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let actual = t.accounts.lookup(key).unwrap().unwrap();
        assert_eq!(actual.balance(), &number(&expected["balance"]));
        assert_eq!(actual.nonce(), &number(&expected["nonce"]));
    }
}
#[test]
fn historical_mainnet_contract_creations_match_public_receipts_and_original_compact_state() {
    let rows = DATA["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut transactions = 0;
        let mut calls = 0;
        for row in rows {
            let header =
                Header::decode(&bytes(&row["public_header"]), HeaderMode::ProofOfWork).unwrap();
            let key = Header::decode(&bytes(&row["public_key"]), HeaderMode::ProofOfWork).unwrap();
            assert_eq!(
                header.hash().unwrap().0.as_slice(),
                api::decode_as(
                    ApiType::MicroBlockHash,
                    row["public_header_hash"].as_str().unwrap()
                )
                .unwrap()
            );
            assert_eq!(
                key.hash().unwrap().0.as_slice(),
                api::decode_as(
                    ApiType::KeyBlockHash,
                    row["public_key_hash"].as_str().unwrap()
                )
                .unwrap()
            );
            let mut state = trees(&row["initial"]);
            for step in row["steps"].as_array().unwrap() {
                execute(row, profile, &mut state, step);
                transactions += 1;
                calls += usize::from(!step["call"].is_null());
            }
            public_accounts(row, &state);
        }
        assert_eq!((transactions, calls), (8, 7));
    }
}
#[test]
fn captured_fortuna_call_reloads_created_contract_storage_and_preserves_sequence_accounting() {
    let row = DATA["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["protocol"] == 3)
        .unwrap();
    let steps = row["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 3);
    for profile in DATA["profiles"].as_array().unwrap() {
        let mut state = trees(&steps[0]["after_state"]);
        execute(row, profile, &mut state, &steps[1]);
        state = trees(&steps[1]["after_state"]);
        execute(row, profile, &mut state, &steps[2]);
        public_accounts(row, &state);
    }
}

fn minerva_preclaim(pre: &J, claim: &SignedTransaction<Transaction>) -> Commitment {
    let decode = |kind, text: &J| api::decode_as(kind, text.as_str().unwrap()).unwrap();
    let raw = decode(ApiType::Transaction, &pre["signed"]);
    let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
    assert_eq!(signed.encode(), raw);
    assert_eq!(
        signed.hash().0.as_slice(),
        decode(ApiType::TxHash, &pre["hash"])
    );
    assert!(signed.transaction().layers().is_empty() && claim.transaction().layers().is_empty());
    let TransactionLeaf::Name(prior) = signed.transaction().leaf() else {
        panic!("preclaim")
    };
    let TransactionLeaf::Name(current) = claim.transaction().leaf() else {
        panic!("claim")
    };
    let NameOperation::Preclaim { commitment } = prior.operation() else {
        panic!()
    };
    // The public client JSON normalizes the claim to v2. Its signed v1
    // payload omits the explicit name fee.
    let NameOperation::Claim {
        name,
        salt,
        name_fee: None,
    } = current.operation()
    else {
        panic!()
    };
    let at = pre["height"].as_u64().unwrap();
    let (label, nonce) = match at {
        50_227 => (b"qfvw.test", 104u64),
        50_229 => (b"ndhv.test", 99),
        _ => panic!("unexpected preclaim height"),
    };
    assert_eq!(name, label);
    assert_eq!(salt, &123.into());
    assert_eq!(prior.account(), current.account());
    assert_eq!(prior.nonce(), &nonce.into());
    assert_eq!(current.nonce(), &(nonce + 1).into());
    assert_eq!(
        ae_state::names::hashing::commitment_hash(name, salt)
            .unwrap()
            .0,
        *commitment
    );
    let network = NetworkProfile::mainnet();
    signed
        .verify_signers(
            &[prior.account()],
            &network,
            network.scheduled_protocol_at(at),
            false,
        )
        .unwrap();
    Commitment::new(
        *commitment,
        prior.account(),
        ae_protocol::names::PRECLAIM_EXPIRATION.into(),
        at.into(),
    )
}

fn event(e: &transactions::batch::Event) -> J {
    use ae_execution::{Event as P, contracts::Event as C, transactions::Event as E};
    use num_bigint::{BigInt, Sign};
    let tx = hex::encode(e.transaction_hash.0);
    let ty = e.transaction_type.native_name();
    let (account, value, debit, info) = match &e.value {
        E::Primitive(P::Spend { from, to, amount }) => {
            let value = BigInt::from_bytes_be(Sign::Plus, amount.as_bytes());
            return json!([
                tx,
                ty,
                "Spend.amount",
                hex::encode(from.0),
                hex::encode(to.0),
                value.to_string()
            ]);
        }
        E::Primitive(P::FeeDebit { account, amount }) => (*account, amount, true, "Chain.fee"),
        E::Primitive(P::NameDebit { account, amount }) => (*account, amount, true, "Name.lock"),
        E::Primitive(P::NameFeeLocked { amount }) => {
            (AccountPublicKey::ZERO, amount, false, "Chain.lock")
        }
        E::Primitive(P::ContractDelta {
            account,
            amount,
            debit,
            info,
        })
        | E::Contract(C::Delta {
            account,
            amount,
            debit,
            info,
        }) => (*account, amount, *debit, *info),
        other => panic!("unexpected body event {other:?}"),
    };
    let n = BigInt::from_bytes_be(
        if debit { Sign::Minus } else { Sign::Plus },
        value.as_bytes(),
    );
    json!([tx, ty, info, hex::encode(account.0), n.to_string()])
}

fn complete_row(base: &J, observed: &J) -> J {
    let mut row = base.clone();
    assert_eq!(row["height"], observed["height"]);
    if let Some(other) = observed.get("neighbor") {
        row["initial"] = observed["initial"].clone();
        for (key, value) in observed["after_create"].as_object().unwrap() {
            row["steps"][0]["after_state"][key] = value.clone();
        }
        row["steps"].as_array_mut().unwrap().push(other.clone());
        row["public_accounts_after"]
            .as_array_mut()
            .unwrap()
            .extend_from_slice(observed["additional_accounts"].as_array().unwrap());
    }

    row
}

fn check_preclaim_link(earlier: &J, later: &J) {
    // The ndhv.test preclaim appears in a separate body four generations earlier.
    // Only its account, commitment and expiry entry carry into the compact seed.
    let steps = earlier["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[1]["public_signed"], later["preclaim"]["signed"]);
    assert_eq!(steps[1]["public_hash"], later["preclaim"]["hash"]);
    let later = &later["initial"];
    let end = &steps[1]["after_state"];
    for field in ["names", "name_expiry"] {
        let [seed] = later[field].as_array().unwrap().as_slice() else {
            panic!("one commitment and one expiry")
        };
        assert!(end[field].as_array().unwrap().contains(seed));
    }
    let claimant = &earlier["public_accounts_after"][0];
    assert_eq!(claimant["nonce"], 99);
    let key = hex::encode(
        api::decode_as(ApiType::AccountPubkey, claimant["id"].as_str().unwrap()).unwrap(),
    );
    let account = later["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["key"] == key)
        .unwrap();
    assert!(end["accounts"].as_array().unwrap().contains(account));
}

fn check_headers(row: &J, body: &[SignedTransaction<Transaction>]) -> [u8; 32] {
    let header = Header::decode(&bytes(&row["public_header"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(
        header.hash().unwrap().0.as_slice(),
        api::decode_as(
            ApiType::MicroBlockHash,
            row["public_header_hash"].as_str().unwrap()
        )
        .unwrap()
    );
    let message = header.signature_bytes().unwrap();
    let Header::Micro(micro) = header else {
        panic!()
    };

    let encoded: Vec<_> = body.iter().map(|tx| tx.encode()).collect();
    let root = ae_trie::transaction_root(encoded.iter().map(Vec::as_slice))
        .unwrap()
        .0;
    let height = row["height"].as_u64().unwrap();
    assert_eq!(micro.common.height, height);
    // Preserve the earlier incomplete captures as negative controls.
    if matches!(height, 50_233 | 164_578) {
        let prefix = ae_trie::transaction_root([encoded[0].as_slice()]).unwrap();
        assert_ne!(prefix.0, micro.transactions_hash);
    }

    assert_eq!(root, micro.transactions_hash);
    let key_header = Header::decode(&bytes(&row["public_key"]), HeaderMode::ProofOfWork).unwrap();
    assert_eq!(key_header.hash().unwrap().0, micro.common.previous_key_hash);
    assert_eq!(
        key_header.hash().unwrap().0.as_slice(),
        api::decode_as(
            ApiType::KeyBlockHash,
            row["public_key_hash"].as_str().unwrap()
        )
        .unwrap()
    );
    let Header::Key(key_header) = key_header else {
        panic!()
    };
    assert_eq!(micro.common.previous_key_hash, key(&row["key_hash"]));
    assert!(ae_crypto::verify_ed25519(
        &AccountPublicKey(key_header.miner),
        &message,
        &ae_types::Signature(micro.signature)
    ));
    assert_eq!(key_header.beneficiary, key(&row["beneficiary"]));
    assert_eq!(key_header.common.height, height);
    assert_eq!(key_header.common.version, micro.common.version);
    assert_eq!(
        u64::from(micro.common.version),
        row["protocol"].as_u64().unwrap()
    );
    assert_eq!(micro.time, row["time"].as_u64().unwrap());

    micro.common.state_hash
}

fn check_body(row: &J, observed: &J, profiles: &[&J]) -> (u64, usize) {
    use transactions::batch::{Failure, apply_micro};
    let height = row["height"].as_u64().unwrap();
    let steps = row["steps"].as_array().unwrap();
    let body: Vec<_> = steps.iter().map(decode_signed).collect();
    let global = check_headers(row, &body);
    let seed=observed.get("preclaim").map(|pre| {
        let claim=body.iter().find(|tx| matches!(tx.transaction().leaf(),TransactionLeaf::Name(n) if matches!(n.operation(), NameOperation::Claim{..}))).unwrap();
        minerva_preclaim(pre,claim)
    });
    // Total used gas and the sum of the unwrapped public transaction fees.
    // Zero starting fees isolate this body from any earlier microblocks.
    let (gas, fees): (u64, u64) = match height {
        4_187 => (98_513, 1_655_760),
        50_229 => (32_860, 42_000_000_000_000),
        50_233 => (114_893, 1_698_500_000_000_000),
        164_578 => (125_471, 125_300_000_000_000),
        94_121 => (570_205, 3_727_840_000_000_000),
        443_232 => (101_132, 111_040_000_000_000),
        943_124 => (138_627, 137_560_000_000_000),
        _ => panic!("unreviewed complete body at {height}"),
    };
    assert_eq!(observed["gas"], gas);
    assert_eq!(observed["fees"], fees);
    for &profile in profiles {
        let mut sequential = initial_trees(&row["initial"], seed.as_ref());
        for step in steps {
            execute(row, profile, &mut sequential, step);
        }
        for limit in [gas, 6_000_000] {
            configured(row, profile, |context, config| {
                let mut state = initial_trees(&row["initial"], seed.as_ref());
                if limit == gas {
                    let before = snapshot(&state);
                    let err = apply_micro(
                        &body,
                        &mut state,
                        context,
                        config,
                        (gas - 1).into(),
                        0.into(),
                    )
                    .unwrap_err();
                    assert_eq!(err.index, body.len() - 1);
                    assert!(matches!(err.failure, Failure::GasLimitExceeded));
                    assert_eq!(snapshot(&state), before);
                }

                let result =
                    apply_micro(&body, &mut state, context, config, limit.into(), 0.into())
                        .unwrap();
                assert_eq!(result.fees, num_bigint::BigInt::from(fees));
                let batch = result.transactions;
                assert_eq!(batch.remaining_gas, Some((limit - gas).into()));
                assert_eq!(
                    J::Array(batch.events.iter().map(event).collect()),
                    observed["events"]
                );
                assert!(batch.rejected.is_empty());
                assert_eq!(batch.accepted.len(), steps.len());
                for (i, (index, receipt)) in batch.accepted.iter().enumerate() {
                    assert_eq!(*index, i);
                    assert_eq!(receipt.transaction_hash, Some(body[i].hash()));
                    check_receipt(receipt, &steps[i]);
                }
                // Only the selected accounts, commitments and contract
                // state were available. The public state root is global.
                assert_eq!(
                    snapshot(&state),
                    sorted_snapshot(&steps.last().unwrap()["after_state"])
                );
                assert_ne!(state.roots().hash().0, global);
                public_accounts(row, &state);
            });
        }
    }
    (height, body.len())
}

#[test]
fn historical_complete_microbodies_match_compact_state_and_roll_back_short_gas() {
    let raw = include_str!("fixtures/mainnet_complete_bodies.json");
    assert_eq!(
        hex::encode(ae_crypto::blake2b_256(raw.as_bytes()).0),
        "758c460065ace078ea2bb19307145ce9134cccfd64168dcd0c1fd240312ec05b"
    );
    let complete: J = serde_json::from_str(raw).unwrap();
    let profiles: Vec<_> = DATA["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .chain(complete["profiles"].as_array().unwrap())
        .collect();
    assert_eq!(profiles.len(), 8);
    for (i, p) in profiles.iter().enumerate() {
        assert!(!profiles[..i].contains(p));
    }
    let observations = complete["rows"].as_array().unwrap();
    assert_eq!(observations.len(), 6);
    let earlier = &complete["earlier"];

    check_preclaim_link(earlier, &observations[1]);
    let mut checked = Vec::new();
    for (base, observed) in DATA["rows"]
        .as_array()
        .unwrap()
        .iter()
        .zip(observations)
        .chain([(earlier, earlier)])
    {
        let row = complete_row(base, observed);
        checked.push(check_body(&row, observed, &profiles));
    }
    assert_eq!(
        checked,
        [
            (4_187, 1),
            (50_233, 2),
            (94_121, 3),
            (164_578, 2),
            (443_232, 1),
            (943_124, 1),
            (50_229, 2)
        ]
    );
}
